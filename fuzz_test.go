package groups_test

import (
	"cmp"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/groups"
	groupsv1 "braid.services/groups/proto/braid/groups/v1"
)

// FuzzScopes runs three nodes, each with a scope that asks the others its
// Membership reports, and, as the input's first byte says, the others by
// Peers, through the operations the rest spells, two bytes each: members
// spawned, joining and leaving groups, and exiting; watchers of a group,
// which watch it once or twice and cancel; partitions, kills, stops and
// restarts; scopes that end and start again; Membership reporting a node
// up, taken by Select or not, gone, or as an older incarnation, and its
// watch ending; waits; and scopes and relays slow to take what reaches
// them, and to send. Then it heals the cluster, has each Membership report
// every node as it is, lets it go quiet, and checks each scope's copy, each
// node's own members, each watcher's view of its group and a later watch's
// start, and each scope's peers, against what the package promises; a
// watcher's changes too, as they come, and none after its last Cancel.
// It checks the copies again after losing one node's relays and withdrawing
// its interest in the others, which still ask it.
// synctest fails a run that leaves a goroutine blocked once the cluster
// stops.
// Guards I01, I02, I03, I04, I05, I06, I07.
func FuzzScopes(f *testing.F) {
	for _, seed := range [][]byte{
		{},                                 // nothing
		{0, 0, 0, 0, 1, 1, 0, 1, 1, 11, 8}, // members on two nodes, in one group
		{0, 4, 2, 0, 0, 1, 0, 2, 0},        // a watcher on b of g0, then a's member joins it and leaves
		{0, 0, 0, 1, 0, 6, 3, 0, 1, 1, 1, 11, 200},            // a partition, then a join on its far side
		{0, 0, 1, 1, 0, 8, 1, 9, 1, 0, 1, 1, 1},               // a kill and a restart
		{0, 12, 5, 4, 4, 0, 2, 1, 0, 10, 2},                   // a watcher on c, whose scope ends and starts again on a slow node: its successor's members, the watch's Down
		{0, 12, 3, 4, 0, 4, 1, 0, 1, 1, 0, 11, 8, 5, 0, 2, 0}, // a slow node, a watcher of two watches, one cancelled
		{0, 0, 0, 4, 2, 1, 0, 3, 0, 1, 16},                    // a member that exits, then is joined
		{0, 0, 1, 1, 0, 8, 1, 9, 1, 1, 16, 2, 0},              // a member of a node's run before its restart
		{0, 0, 1, 1, 0, 13, 21, 11, 2, 13, 3},                 // Membership reports b gone, then up again
		{1, 13, 36, 13, 16, 0, 2, 1, 0, 11, 200},              // a pins the others; its watch ends, and b's Membership does not take c
		{0, 4, 0, 0, 1, 1, 0, 5, 0, 2, 0, 1, 0},               // a watcher that cancels its only watch
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, ops []byte) {
		synctest.Test(t, func(t *testing.T) { newScopesWorld(t, ops).run(ops) })
	})
}

var (
	fuzzNodes  = []string{"a", "b", "c"}
	fuzzGroups = []string{"g0", "g1", "g2"}
)

// The operations, an input's even bytes modulo opCount.
const (
	opSpawn = iota
	opJoin
	opLeave
	opExit
	opWatch
	opCancel
	opPartition
	opHeal
	opKill
	opRestart
	opRestartScope
	opSleep
	opSlow
	opMember
	opCount
)

// scopesWorld is the cluster FuzzScopes drives, and what it saw.
type scopesWorld struct {
	t        *testing.T
	c        *proctest.Cluster
	up       map[string]bool
	incs     map[string]uint64        // each node's latest incarnation
	scopes   map[string]*groups.Scope // each node's running scope
	pinned   map[string]bool          // the nodes whose scopes ask the others by Peers
	lists    map[string][]proc.Member // what each node's Membership reports up
	mems     map[string]*members      // each running scope's Membership
	members  []*fuzzMember
	watchers []*fuzzWatcher

	mu     sync.Mutex
	seed   uint64
	rngs   map[string]*rand.Rand
	slow   map[string]time.Duration // the longest a scope or relay of a node takes over an item
	broken []string
}

// fuzzMember is a process the test joins to groups, as its scope knows them.
type fuzzMember struct {
	node   string
	pid    proc.PID
	alive  bool
	groups map[string]bool // the groups it is in, under its node's running scope
}

// fuzzWatcher is a process that watches one group, once or twice, and
// cancels as told: each command goes on cmds, and a message wakes it to
// run what is there.
type fuzzWatcher struct {
	id    int
	node  string
	group string
	scope proc.PID // the scope it watches
	addr  proc.Addr[proto.Message]
	cmds  chan func(*proc.Process[proto.Message])
	alive bool // its node runs

	// Under scopesWorld.mu.
	watches []groups.Watch
	seen    map[proc.PID]bool // the first watch's Members, and the changes since
	started bool              // a watch began
	stopped bool              // every watch was cancelled
	sealed  bool              // the last Cancel went through the scope: no change comes after
	downs   map[proc.Ref]bool // the watches whose Down came
}

func newScopesWorld(t *testing.T, ops []byte) *scopesWorld {
	h := fnv.New64a()
	h.Write(ops)
	w := &scopesWorld{
		t:      t,
		up:     map[string]bool{},
		incs:   map[string]uint64{},
		scopes: map[string]*groups.Scope{},
		pinned: map[string]bool{},
		lists:  map[string][]proc.Member{},
		mems:   map[string]*members{},
		seed:   h.Sum64(),
		rngs:   map[string]*rand.Rand{},
		slow:   map[string]time.Duration{},
	}
	w.c = proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
		cfg.Hooks = []proc.Hooks{scopesHooks{w: w, node: name}.hooks()}
	})}, fuzzNodes...)
	for _, n := range fuzzNodes {
		w.incs[n] = w.c.Node(n).PID().Incarnation
	}
	for i, n := range fuzzNodes {
		w.up[n] = true
		w.pinned[n] = len(ops) > 0 && ops[0]>>i&1 == 1
		for _, o := range fuzzNodes {
			w.lists[n] = append(w.lists[n], w.listed(o, 0))
		}
	}
	for _, n := range fuzzNodes {
		w.startScope(n)
	}
	return w
}

// listed is node as Membership lists it, taken by Select, older
// incarnations before its own.
func (w *scopesWorld) listed(node string, older uint64) proc.Member {
	mb := selected(node)
	mb.Incarnation = w.incs[node] - older
	return mb
}

// startScope starts node's scope, with a Membership that reports what
// node's lists, and the other nodes as Peers if node pins them.
func (w *scopesWorld) startScope(node string) {
	cfg := groups.Config{Membership: &members{up: slices.Clone(w.lists[node])}, Select: takesSelected}
	if w.pinned[node] {
		cfg.Peers = slices.DeleteFunc(slices.Clone(fuzzNodes), func(n string) bool { return n == node })
	}
	sc, err := groups.Start(w.c.Node(node), cfg)
	if err != nil {
		w.t.Fatalf("start %s's scope: %v", node, err)
	}
	clear(cfg.Peers) // the caller owns the slice again
	w.scopes[node], w.mems[node] = sc, cfg.Membership.(*members)
}

// report has node's Membership report mb up, or gone: to its scope's watch,
// and to those of the scopes it starts later.
func (w *scopesWorld) report(node string, mb proc.Member, up bool) {
	w.lists[node] = slices.DeleteFunc(w.lists[node], func(x proc.Member) bool { return x.Name == mb.Name })
	if up {
		w.lists[node] = append(w.lists[node], mb)
	}
	if m := w.mems[node]; m != nil {
		m.emit(mb, up)
	}
}

// run carries out ops, makes the cluster whole and quiet, and checks it.
func (w *scopesWorld) run(ops []byte) {
	if len(ops) > 0 {
		ops = ops[1:]
	}
	ops = ops[:min(len(ops), 128)]
	for ; len(ops) >= 2; ops = ops[2:] {
		w.do(ops[0], ops[1])
	}
	for i, n := range fuzzNodes {
		for _, o := range fuzzNodes[i+1:] {
			w.c.Heal(n, o)
		}
	}
	for _, n := range fuzzNodes {
		if !w.up[n] {
			continue
		}
		for _, o := range fuzzNodes {
			w.report(n, w.listed(o, 0), w.up[o])
		}
	}
	w.mu.Lock()
	clear(w.slow)
	w.mu.Unlock()
	// Past the longest wait before a node is asked again, or its
	// membership watch started again, twice.
	time.Sleep(2 * time.Minute)
	synctest.Wait()
	for _, n := range fuzzNodes {
		if w.up[n] {
			if err := checkWatchMailboxes(w.t, w.c.Node(n), w.scopes[n]); err != nil {
				w.mu.Lock()
				w.broke("Refused: %v", err)
				w.mu.Unlock()
			}
			break
		}
	}
	w.check()

	for _, n := range fuzzNodes {
		if !w.up[n] || w.pinned[n] {
			continue
		}
		node := w.c.Node(n)
		for _, pid := range relays(node) {
			exit(w.t, node, pid)
		}
		for _, o := range fuzzNodes {
			if o != n && w.up[o] {
				w.report(n, proc.Member{Name: o, Incarnation: w.incs[o]}, true)
			}
		}
		time.Sleep(time.Second)
		synctest.Wait()
		w.check()
		break
	}
}

// do carries out the operation op with arg.
func (w *scopesWorld) do(op, arg byte) {
	n := fuzzNodes[arg%3]
	switch op % opCount {
	case opSpawn:
		if w.up[n] {
			w.members = append(w.members, &fuzzMember{node: n, pid: idle(w.t, w.c.Node(n)), alive: true, groups: map[string]bool{}})
		}
	case opJoin, opLeave:
		if m := w.member(arg & 15); m != nil {
			w.joinOrLeave(m, fuzzGroups[arg>>4%3], op%opCount == opJoin)
		}
	case opExit:
		if m := w.member(arg); m != nil && m.alive && w.up[m.node] {
			if err := w.c.Node(m.node).Exit(w.t.Context(), m.pid, "done"); err != nil {
				w.t.Fatal(err)
			}
			w.waitExit(m.node, m.pid)
			m.alive, m.groups = false, map[string]bool{}
		}
	case opWatch:
		if arg&1 == 0 {
			w.spawnWatcher(fuzzNodes[arg>>1%3], fuzzGroups[arg>>3%3])
		} else if v := w.watcher(arg >> 1); v != nil {
			w.watch(v)
		}
	case opCancel:
		if v := w.watcher(arg); v != nil {
			w.cancel(v)
		}
	case opPartition, opHeal:
		if o := fuzzNodes[arg/3%3]; n != o {
			if op%opCount == opPartition {
				w.c.Partition(n, o)
			} else {
				w.c.Heal(n, o)
			}
		}
	case opKill:
		w.kill(n, arg/3%2 == 1)
	case opRestart:
		if !w.up[n] {
			w.incs[n] = w.c.Restart(n).PID().Incarnation
			w.up[n] = true
			for _, v := range fuzzNodes {
				if w.up[v] {
					w.report(v, w.listed(n, 0), true)
				}
			}
			w.startScope(n)
		}
	case opRestartScope:
		if w.up[n] {
			sc := w.scopes[n]
			delete(w.mems, n)
			if err := w.c.Node(n).Exit(w.t.Context(), sc.PID(), "again"); err != nil {
				w.t.Fatal(err)
			}
			w.waitExit(n, sc.PID())
			w.ended(n)
			w.startScope(n)
		}
	case opSleep:
		d := time.Duration(arg%64+1) * time.Millisecond
		if arg >= 192 {
			d = time.Duration(arg%16+1) * time.Second
		}
		time.Sleep(d)
	case opSlow:
		w.mu.Lock()
		w.slow[n] = time.Duration(arg/3%5) * 4 * time.Millisecond
		w.mu.Unlock()
	case opMember:
		if o := fuzzNodes[arg/3%3]; w.up[n] {
			switch arg / 9 % 5 {
			case 0:
				w.report(n, w.listed(o, 0), true)
			case 1:
				w.report(n, proc.Member{Name: o, Incarnation: w.listed(o, 0).Incarnation}, true)
			case 2:
				w.report(n, w.listed(o, 0), false)
			case 3:
				if older := w.listed(o, 1); older.Incarnation > 0 {
					w.report(n, older, true)
				}
			case 4:
				w.mems[n].end(nil)
			}
		}
	}
}

// member is the member arg picks, or nil when there is none.
func (w *scopesWorld) member(arg byte) *fuzzMember {
	if len(w.members) == 0 {
		return nil
	}
	return w.members[int(arg)%len(w.members)]
}

// watcher is the live watcher arg picks, or nil when there is none.
func (w *scopesWorld) watcher(arg byte) *fuzzWatcher {
	live := slices.DeleteFunc(slices.Clone(w.watchers), func(v *fuzzWatcher) bool { return !v.alive })
	if len(live) == 0 {
		return nil
	}
	return live[int(arg)%len(live)]
}

// waitExit waits until pid, of node, has exited: ErrNoProc says it has.
func (w *scopesWorld) waitExit(node string, pid proc.PID) {
	if _, err := w.c.Node(node).Wait(w.t.Context(), pid); err != nil && !errors.Is(err, proc.ErrNoProc) {
		w.t.Fatalf("wait for %v: %v", pid, err)
	}
}

// joinOrLeave has m join group, or leave it, through its node's scope.
func (w *scopesWorld) joinOrLeave(m *fuzzMember, group string, join bool) {
	if !w.up[m.node] {
		return
	}
	sc, n := w.scopes[m.node], w.c.Node(m.node)
	earlier := m.pid.Incarnation != n.PID().Incarnation // of the node's run before a restart
	if !join {
		err := sc.Leave(w.t.Context(), n, group, m.pid)
		if earlier && errors.Is(err, groups.ErrNotLocal) {
			err = nil
		}
		if err != nil {
			w.mu.Lock()
			w.broke("Refused: Leave of %v from %s: %v", m.pid, group, err)
			w.mu.Unlock()
		}
		m.groups[group] = false
		return
	}
	err := sc.Join(w.t.Context(), n, group, m.pid)
	switch {
	case m.alive && err == nil:
		m.groups[group] = true
	case !m.alive && !earlier && errors.Is(err, proc.ErrNoProc):
	case !m.alive && earlier && errors.Is(err, groups.ErrNotLocal):
	default:
		w.mu.Lock()
		w.broke("Refused: Join of %v, alive %v, to %s: %v", m.pid, m.alive, group, err)
		w.mu.Unlock()
	}
}

// kill kills node, or stops it: its scope, members and watchers go with it.
func (w *scopesWorld) kill(node string, stop bool) {
	if !w.up[node] {
		return
	}
	for _, m := range w.members {
		if m.node == node {
			m.alive, m.groups = false, map[string]bool{}
		}
	}
	for _, v := range w.watchers {
		if v.node == node {
			v.alive = false
		}
	}
	if stop {
		w.c.Stop(node)
	} else {
		w.c.Kill(node)
	}
	w.up[node] = false
	delete(w.scopes, node)
	delete(w.mems, node)
}

// ended records that node's scope ended, its node still up: its members
// are in no group, and its watchers watch nothing.
func (w *scopesWorld) ended(node string) {
	for _, m := range w.members {
		if m.node == node {
			m.groups = map[string]bool{}
		}
	}
}

func (w *scopesWorld) spawnWatcher(node, group string) {
	if !w.up[node] {
		return
	}
	v := &fuzzWatcher{id: len(w.watchers), node: node, group: group, scope: w.scopes[node].PID(), cmds: make(chan func(*proc.Process[proto.Message]), 8), alive: true, downs: map[proc.Ref]bool{}}
	a, err := w.c.Node(node).Spawn(func(p *proc.Process[proto.Message]) error { return w.serve(v, p) })
	if err != nil {
		w.t.Fatal(err)
	}
	v.addr = a
	w.watchers = append(w.watchers, v)
	w.watch(v)
}

// command has v run cmd on its own goroutine, and waits until it has.
func (w *scopesWorld) command(v *fuzzWatcher, cmd func(*proc.Process[proto.Message])) {
	done := make(chan struct{})
	v.cmds <- func(p *proc.Process[proto.Message]) {
		cmd(p)
		close(done)
	}
	if err := v.addr.Send(w.t.Context(), w.c.Node(v.node), &wrapperspb.StringValue{}); err != nil {
		w.t.Fatal(err)
	}
	<-done
}

// watch has v watch its group once more, through the scope it watches.
func (w *scopesWorld) watch(v *fuzzWatcher) {
	w.mu.Lock()
	full := len(v.watches) == 2 || v.stopped || len(v.downs) > 0
	w.mu.Unlock()
	if full || v.scope != w.scopes[v.node].PID() {
		return
	}
	sc := w.scopes[v.node]
	w.command(v, func(p *proc.Process[proto.Message]) {
		got, err := sc.Watch(w.t.Context(), p, v.group)
		w.mu.Lock()
		defer w.mu.Unlock()
		if err != nil {
			w.broke("Refused: watcher %d's Watch of %s: %v", v.id, v.group, err)
			return
		}
		if !v.started {
			v.started, v.seen = true, map[proc.PID]bool{}
			for _, pid := range got.Members {
				v.seen[pid] = true
			}
		}
		v.watches = append(v.watches, got)
	})
}

// watchAgain has v, quiet, watch its group once more and cancel it: the
// watch starts from the members v sees.
func (w *scopesWorld) watchAgain(v *fuzzWatcher) {
	sc := w.scopes[v.node]
	w.command(v, func(p *proc.Process[proto.Message]) {
		got, err := sc.Watch(w.t.Context(), p, v.group)
		w.mu.Lock()
		defer w.mu.Unlock()
		if err != nil {
			w.broke("Refused: watcher %d's later Watch of %s: %v", v.id, v.group, err)
			return
		}
		got.Cancel(p)
		if seen := slices.SortedFunc(maps.Keys(v.seen), comparePIDs); !slices.Equal(got.Members, seen) {
			w.broke("Watched: watcher %d's later watch of %s starts from %v, and it sees %v", v.id, v.group, got.Members, seen)
		}
	})
}

// cancel has v cancel its latest watch.
func (w *scopesWorld) cancel(v *fuzzWatcher) {
	w.command(v, func(p *proc.Process[proto.Message]) {
		w.mu.Lock()
		defer w.mu.Unlock()
		if len(v.watches) == 0 {
			return
		}
		v.watches[len(v.watches)-1].Cancel(p)
		v.watches = v.watches[:len(v.watches)-1]
		v.stopped = len(v.watches) == 0
		if !v.stopped {
			return
		}
		// A call the scope takes after the Unwatch, then a note to itself:
		// what the scope sent before is ahead of the note (proc's I01, I35),
		// and a change behind it came after the Cancel.
		w.mu.Unlock()
		_, _ = proc.AddrOf[proto.Message](v.scope).Call[*emptypb.Empty](w.t.Context(), p, &groupsv1.Join{Group: v.group})
		_ = p.SendTo(p.PID(), &wrapperspb.BoolValue{})
		w.mu.Lock()
	})
}

// serve is a watcher's process: it runs its commands, and keeps up its
// view of the group from the changes.
func (w *scopesWorld) serve(v *fuzzWatcher, p *proc.Process[proto.Message]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		switch b := m.Body.(type) {
		case *wrapperspb.StringValue:
			for len(v.cmds) > 0 {
				(<-v.cmds)(p)
			}
		case *groupsv1.Changed:
			w.changed(v, b)
		case *wrapperspb.BoolValue:
			w.mu.Lock()
			v.sealed = true
			w.mu.Unlock()
		case nil:
			if m.Down != nil {
				w.mu.Lock()
				if v.downs[m.Down.Ref] {
					w.broke("WatchEnd: watcher %d received two Downs of one watch", v.id)
				}
				v.downs[m.Down.Ref] = true
				w.mu.Unlock()
			}
		}
	}
}

// changed takes a change v received into its view.
func (w *scopesWorld) changed(v *fuzzWatcher, c *groupsv1.Changed) {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case v.sealed:
		w.broke("Cancel: watcher %d received a change after its last Cancel: %v", v.id, c)
		return
	case v.stopped:
		return // in its mailbox before its last Cancel
	case len(v.downs) > 0:
		w.broke("WatchEnd: watcher %d received a change after its scope's Down: %v", v.id, c)
		return
	case c.GetGroup() != v.group:
		w.broke("Watched: watcher %d of %s received a change to %s", v.id, v.group, c.GetGroup())
		return
	}
	for _, pid := range pidsOf(c.GetJoined()) {
		if v.seen[pid] {
			w.broke("Watched: watcher %d of %s told %v joined, already a member", v.id, v.group, pid)
		}
		v.seen[pid] = true
	}
	for _, pid := range pidsOf(c.GetLeft()) {
		if !v.seen[pid] {
			w.broke("Watched: watcher %d of %s told %v left, not a member", v.id, v.group, pid)
		}
		delete(v.seen, pid)
	}
}

// scopesHooks hold each item a scope or relay takes, and each it sends, as
// long as its node's slowness says.
type scopesHooks struct {
	w    *scopesWorld
	node string
}

func (h scopesHooks) hooks() proc.Hooks {
	return proc.Hooks{
		OnReceive: func(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
			if r.Label == groups.Label || r.Label == groups.RelayLabel {
				h.hold("take " + r.PID.String())
			}
			return md, nil
		},
		OnSend: func(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
			if s.FromLabel == groups.Label || s.FromLabel == groups.RelayLabel {
				h.hold("send " + s.From.String())
			}
			return md, nil
		},
	}
}

// hold sleeps for a random time below the node's slowness, from the
// stream key names.
func (h scopesHooks) hold(key string) {
	h.w.mu.Lock()
	d := h.w.slow[h.node]
	if d > 0 {
		d = h.w.draw(key, d)
	}
	h.w.mu.Unlock()
	time.Sleep(d)
}

// draw is a random duration below n from the stream key names, seeded from
// the input. Called with w.mu held.
func (w *scopesWorld) draw(key string, n time.Duration) time.Duration {
	r, ok := w.rngs[key]
	if !ok {
		h := fnv.New64a()
		h.Write([]byte(key))
		r = rand.New(rand.NewPCG(w.seed, h.Sum64()))
		w.rngs[key] = r
	}
	return time.Duration(r.Int64N(int64(n)))
}

// broke records a promise broken, named first. Called with w.mu held.
func (w *scopesWorld) broke(format string, args ...any) {
	w.broken = append(w.broken, fmt.Sprintf(format, args...))
}

// check compares what each running scope holds, and each watcher saw, with
// what its nodes' members did.
func (w *scopesWorld) check() {
	want := map[string]map[string][]proc.PID{} // each group's members, by node
	for _, m := range w.members {
		for g, in := range m.groups {
			if in && m.alive {
				if want[g] == nil {
					want[g] = map[string][]proc.PID{}
				}
				want[g][m.node] = append(want[g][m.node], m.pid)
			}
		}
	}
	all := func(g string) []proc.PID {
		var out []proc.PID
		for _, pids := range want[g] {
			out = append(out, pids...)
		}
		slices.SortFunc(out, comparePIDs)
		return out
	}
	for _, v := range w.watchers {
		if v.alive && v.started && !v.stopped && len(v.downs) == 0 && w.scopes[v.node].PID() == v.scope {
			w.watchAgain(v)
		}
	}
	infos := map[string]map[string]string{}
	for _, node := range fuzzNodes {
		if w.up[node] {
			infos[node] = inspect(w.t, w.c.Node(node), w.scopes[node])
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	var withMembers []string
	for _, g := range fuzzGroups {
		if len(all(g)) > 0 {
			withMembers = append(withMembers, g)
		}
	}
	for _, node := range fuzzNodes {
		if !w.up[node] {
			continue
		}
		sc := w.scopes[node]
		for _, g := range fuzzGroups {
			if got, want := sc.Members(g), all(g); !slices.Equal(got, want) {
				w.broke("Copy: %s's %s is %v, want %v", node, g, got, want)
			}
			own := slices.Clone(want[g][node])
			slices.SortFunc(own, comparePIDs)
			if got := sc.Local(g); !slices.Equal(got, own) {
				w.broke("Own: %s's own %s is %v, want %v", node, g, got, own)
			}
		}
		if got := sc.Groups(); !slices.Equal(got, withMembers) {
			w.broke("Copy: %s's groups are %v, want %v", node, got, withMembers)
		}
		for _, o := range fuzzNodes {
			state := infos[node]["peer "+o]
			switch {
			case o == node:
			case w.up[o] && state != "synced":
				w.broke("Peers: %s's peer %s is %q, want synced", node, o, state)
			case !w.up[o] && state == "synced":
				w.broke("Peers: %s's peer %s, which is down, is synced", node, o)
			}
		}
	}
	for _, v := range w.watchers {
		if !v.alive || !v.started || v.stopped {
			continue
		}
		running := w.scopes[v.node].PID() == v.scope
		switch {
		case running && len(v.downs) > 0:
			w.broke("WatchEnd: watcher %d received a Down of its scope, which runs", v.id)
		case !running && slices.ContainsFunc(v.watches, func(wt groups.Watch) bool { return !v.downs[wt.Ref] }):
			w.broke("WatchEnd: watcher %d has a watch of its scope, which ended, with no Down", v.id)
		case running:
			got := slices.SortedFunc(maps.Keys(v.seen), comparePIDs)
			if want := all(v.group); !slices.Equal(got, want) {
				w.broke("Watched: watcher %d on %s sees %s as %v, want %v", v.id, v.node, v.group, got, want)
			}
		}
	}
	if len(w.broken) > 0 {
		w.t.Fatalf("%q", w.broken)
	}
}

func comparePIDs(a, b proc.PID) int {
	return cmp.Or(cmp.Compare(a.Node, b.Node), cmp.Compare(a.Incarnation, b.Incarnation), cmp.Compare(a.ID, b.ID))
}
