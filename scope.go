package groups

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	groupsv1 "braid.services/groups/proto/braid/groups/v1"
	"braid.services/proc"
)

const (
	// helloTimeout bounds a relay's Hello, its dial included.
	helloTimeout = 10 * time.Second
	// maxBackoff is how many times Retry doubles at most.
	maxBackoff = 5
)

// syncBudget bounds a Sync or an Update, roughly, in bytes: well under the
// smallest Config.MaxMessageSize a node may have.
var syncBudget = 32 << 10

// state is where a peer stands with this node's scope.
type state uint8

const (
	syncing state = iota + 1
	synced
	absent
	unreachable
)

var states = [...]string{"", "syncing", "synced", "absent", "unreachable"}

func (s state) String() string { return states[s] }

// peer is another node's scope, as this one knows it. Its members are what
// its last Sync said, and the Updates since.
type peer struct {
	state       state
	pinned      bool      // Peers names it
	listed      bool      // Membership reports it up, and Select takes it
	answering   bool      // it asked us, independently of Peers and Membership
	incarnation uint64    // the newest it is known to have
	found       time.Time // when its relay reached its scope
	relay       proc.PID  // the relay to it, while one runs
	reached     proc.PID  // its scope, as the relay found it
	hailed      proc.PID  // the newest scope that said hello while the relay reached none
	scope       proc.PID  // its scope, as its last Sync named it
	via         proc.PID  // the relay its last Sync came over, which its Updates follow
	members     map[string]map[proc.PID]struct{}
	incoming    map[string]map[proc.PID]struct{} // a Sync under way
	incomingVia proc.PID                         // the relay it comes over
}

// asked says whether this node asks pr for its members, rather than only
// answering it.
func (pr *peer) asked() bool { return pr.pinned || pr.listed }

// saw records that node, of peer pr, has an incarnation of inc, and says
// whether that is older than the newest it is known to have. One newer than
// one known starts its count of losses over: a newer incarnation is a node
// that has not been lost, as proc's core takes it.
func (s *scope) saw(node string, pr *peer, inc uint64) (older bool) {
	if inc > pr.incarnation {
		if w := s.waits[node]; w != nil && pr.incarnation != 0 {
			w.failures = 0
		}
		pr.incarnation = inc
	}
	return inc < pr.incarnation
}

// wait is a node's backoff: it outlives the node's peer, so that a peer
// forgotten and made again waits as long as the last one would have.
type wait struct {
	failures int         // losses in a row
	timer    *time.Timer // asks it again; nil when nothing waits
	seq      uint64      // the timer's, in its Retry
	until    time.Time   // when it is asked again, or was last asked
	state    state       // what it was when lost
	inc      uint64      // the newest incarnation it was known to have
}

// stop ends w's wait early.
func (w *wait) stop() {
	if w != nil && w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
}

// member is a monitor of a local member, and the groups it is in.
type member struct {
	ref    proc.Ref
	groups map[string]struct{}
}

// watcher is a monitor of a local watcher, and its watches by group.
type watcher struct {
	ref proc.Ref
	ids map[string]map[uint64]struct{}
}

// scope is the state of a scope's process. Only its process writes it;
// mu guards what the Scope's methods read on other goroutines.
type scope struct {
	cfg  Config
	n    *proc.Node
	here string // n's name
	name string
	p    *proc.Process[proto.Message]

	bridge   proc.PID                         // the membership watch, while it runs
	rewatch  *time.Timer                      // starts it again
	joined   map[proc.PID]*member             // a local member
	own      map[string]map[proc.PID]struct{} // the local members, by group
	watchers map[proc.PID]*watcher
	watching map[string]map[proc.PID]struct{} // a group's watchers
	relays   map[proc.PID]string              // a relay, and the node it is to
	waits    map[string]*wait                 // nodes lost or forgotten, by name
	seq      uint64                           // the last wait's: no two waits share one

	mu     sync.RWMutex
	groups map[string]map[proc.PID]struct{} // every node's members, by group
	peers  map[string]*peer
}

func newScope(n *proc.Node, cfg Config) *scope {
	return &scope{
		cfg: cfg, n: n, here: n.ID().Name, name: ScopeName(cfg.Scope),
		joined: map[proc.PID]*member{}, own: map[string]map[proc.PID]struct{}{},
		watchers: map[proc.PID]*watcher{}, watching: map[string]map[proc.PID]struct{}{},
		relays: map[proc.PID]string{}, waits: map[string]*wait{},
		groups: map[string]map[proc.PID]struct{}{}, peers: map[string]*peer{},
	}
}

func (s *scope) run(p *proc.Process[proto.Message]) error {
	s.p = p
	defer s.locked(func() {
		clear(s.groups)
		clear(s.peers)
	})
	defer func() {
		for _, w := range s.waits {
			w.stop()
		}
		if s.rewatch != nil {
			s.rewatch.Stop()
		}
	}()
	if s.cfg.Membership != nil {
		s.watchMembers()
	}
	for _, node := range s.cfg.Peers {
		s.declare(node, true, false)
	}
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		s.handle(m)
	}
}

func (s *scope) handle(m proc.Msg[proto.Message]) {
	if m.Down != nil {
		s.down(*m.Down)
		return
	}
	switch b := m.Body.(type) {
	case *groupsv1.Join:
		s.reply(m, nil, s.join(b.GetGroup(), pids(b.GetPids())))
	case *groupsv1.Leave:
		s.reply(m, nil, s.leave(b.GetGroup(), pids(b.GetPids())))
	case *groupsv1.Watch:
		s.watch(m, b.GetGroup(), b.GetId())
	case *groupsv1.Unwatch:
		s.unwatch(m.From, b.GetGroup(), b.GetId())
	case *groupsv1.Hello:
		s.hello(m, proc.PIDFromProto(b.GetScope()))
	case *groupsv1.Found:
		if node, pr := s.relayed(m.From); pr != nil {
			s.found(node, pr, proc.PIDFromProto(b.GetScope()))
		}
	case *groupsv1.Lost:
		if node, pr := s.relayed(m.From); pr != nil {
			s.lost(node, pr, proc.PIDFromProto(b.GetScope()), b.GetReason())
		}
	case *groupsv1.Sync:
		s.synced(m.From, b)
	case *groupsv1.Update:
		s.updated(m.From, b)
	case *groupsv1.Listing:
		if m.From == s.bridge {
			s.listing()
		}
	case *groupsv1.MemberEvent:
		if m.From == s.bridge {
			s.member(b)
		}
	case *groupsv1.Retry:
		if m.From == s.n.PID() {
			s.retry(b.GetNode(), b.GetSeq())
		}
	default:
		s.p.Log().Warn("groups: dropped a message a scope does not take", "from", m.From, "type", proto.MessageName(m.Body))
		s.reply(m, nil, proc.ErrType)
	}
}

// reply answers m, if it is a call, with resp or err; nil and nil answer
// nothing. A caller of another node is answered from a process of its own:
// an answer to a node this one has no link to yet waits for a dial.
func (s *scope) reply(m proc.Msg[proto.Message], resp proto.Message, err error) {
	if !m.IsCall() {
		return
	}
	answer := func() {
		if err != nil {
			_ = m.Reply(nil, err)
			return
		}
		_ = m.Reply(cmp.Or[proto.Message](resp, &emptypb.Empty{}), nil)
	}
	if m.From.Node == s.here { //nomutant:conditionals-negation either way the caller gets its answer: only a dial that waits, which proctest refuses at once, tells them apart
		answer()
		return
	}
	_, _ = s.p.Spawn(func(*proc.Process[proto.Message]) error {
		answer()
		return nil
	}, proc.WithLabel("groups reply"))
}

func (s *scope) local(pid proc.PID) bool {
	return pid.Node == s.here && pid.Incarnation == s.p.PID().Incarnation
}

func validGroup(g string) bool { return g != "" && len(g) <= maxGroup && utf8.ValidString(g) }

// ---- local members ----

func (s *scope) join(group string, pids []proc.PID) error {
	if !validGroup(group) {
		return ErrGroup
	}
	for _, pid := range pids {
		if !s.local(pid) {
			return ErrNotLocal
		}
		if _, ok := s.n.Process(pid); !ok {
			return proc.ErrNoProc
		}
	}
	var joined []proc.PID
	for _, pid := range pids {
		w := s.joined[pid]
		if w == nil {
			w = &member{ref: s.p.Monitor(pid), groups: map[string]struct{}{}}
			s.joined[pid] = w
		}
		if _, in := w.groups[group]; in {
			continue
		}
		w.groups[group] = struct{}{}
		add(s.own, group, pid)
		joined = append(joined, pid)
	}
	s.changed(group, joined, nil)
	s.tell(true, map[string][]uint64{group: ids(joined)})
	return nil
}

func (s *scope) leave(group string, pids []proc.PID) error {
	if !validGroup(group) {
		return ErrGroup
	}
	if slices.ContainsFunc(pids, func(pid proc.PID) bool { return !s.local(pid) }) {
		return ErrNotLocal
	}
	var left []proc.PID
	for _, pid := range pids {
		if w := s.joined[pid]; w != nil && s.drop(pid, w, group) {
			left = append(left, pid)
		}
	}
	s.changed(group, nil, left)
	s.tell(false, map[string][]uint64{group: ids(left)})
	return nil
}

// drop takes pid, whose monitor is w, out of group, and reports whether it
// was in it. One in no group is no longer watched.
func (s *scope) drop(pid proc.PID, w *member, group string) bool {
	if _, in := w.groups[group]; !in {
		return false
	}
	delete(w.groups, group)
	remove(s.own, group, pid)
	if len(w.groups) == 0 {
		s.p.Demonitor(w.ref)
		delete(s.joined, pid)
	}
	return true
}

// tell sends the other scopes the ids that joined groups, or left them.
func (s *scope) tell(joined bool, byGroup map[string][]uint64) {
	for _, part := range split(byGroup) {
		up := &groupsv1.Update{Left: part}
		if joined {
			up = &groupsv1.Update{Joined: part}
		}
		for _, pr := range s.peers {
			if !pr.reached.IsZero() {
				_ = s.p.SendTo(pr.relay, up)
			}
		}
	}
}

// split puts ids by group into parts of at most syncBudget bytes each, a
// group's name and 10 bytes an id, the most an id takes; a part holds at
// least one id, and a group once.
func split(byGroup map[string][]uint64) [][]*groupsv1.Members {
	var parts [][]*groupsv1.Members
	var cur []*groupsv1.Members
	size := 0
	for _, group := range slices.Sorted(maps.Keys(byGroup)) {
		for rest := byGroup[group]; len(rest) > 0; {
			n := (syncBudget - size - len(group)) / 10
			if n < 1 && size > 0 {
				parts, cur, size = append(parts, cur), nil, 0
				continue
			}
			n = min(len(rest), max(1, n))
			cur = append(cur, &groupsv1.Members{Group: group, Ids: rest[:n]})
			size += len(group) + 10*n
			rest = rest[n:]
		}
	}
	if cur != nil {
		parts = append(parts, cur)
	}
	return parts
}

// ---- watchers ----

func (s *scope) watch(m proc.Msg[proto.Message], group string, id uint64) {
	switch {
	case !validGroup(group):
		s.reply(m, nil, ErrGroup)
		return
	case !s.local(m.From):
		s.reply(m, nil, ErrNotLocal)
		return
	}
	w := s.watchers[m.From]
	if w == nil {
		w = &watcher{ref: s.p.Monitor(m.From), ids: map[string]map[uint64]struct{}{}}
		s.watchers[m.From] = w
	}
	if w.ids[group] == nil {
		w.ids[group] = map[uint64]struct{}{}
		add(s.watching, group, m.From)
	}
	w.ids[group][id] = struct{}{}
	s.reply(m, &groupsv1.Watching{Members: protos(sorted(s.groups[group]))}, nil)
}

func (s *scope) unwatch(from proc.PID, group string, id uint64) {
	w := s.watchers[from]
	if w == nil {
		return
	}
	delete(w.ids[group], id)
	if len(w.ids[group]) == 0 {
		delete(w.ids, group)
		remove(s.watching, group, from)
	}
	if len(w.ids) == 0 {
		s.p.Demonitor(w.ref)
		delete(s.watchers, from)
	}
}

// changed records that joined and left, which changed, joined and left
// group, and tells the group's watchers.
func (s *scope) changed(group string, joined, left []proc.PID) {
	if len(joined)+len(left) == 0 {
		return
	}
	s.locked(func() {
		for _, pid := range joined {
			add(s.groups, group, pid)
		}
		for _, pid := range left {
			remove(s.groups, group, pid)
		}
	})
	note := &groupsv1.Changed{Group: group, Joined: protos(joined), Left: protos(left)}
	for pid := range s.watching[group] {
		_ = s.p.SendTo(pid, note)
	}
}

// ---- other nodes' scopes ----

// declare has node asked for its members: pinned, by Peers, or listed, by
// Membership. It returns the peer, nil for this node.
func (s *scope) declare(node string, pinned, now bool) *peer {
	pr := s.reach(node, now)
	if pr != nil && pinned {
		pr.pinned = true
	} else if pr != nil {
		pr.listed = true
	}
	return pr
}

// reach has a relay to node run, starting one if none does, unless node
// waits to be asked again and now is false, and returns node's peer, nil
// for this node.
func (s *scope) reach(node string, now bool) *peer {
	if node == s.here {
		return nil
	}
	pr := s.peers[node]
	if pr == nil {
		pr = s.add(node)
	}
	switch w := s.waits[node]; {
	case !pr.relay.IsZero():
	case !now && w != nil && w.timer != nil:
		s.locked(func() { pr.state = cmp.Or(pr.state, w.state) })
	default:
		if w != nil && s.over(w) {
			w.failures = 0 // not asked for long
		}
		s.connect(node, pr)
	}
	return pr
}

// member is Membership's word on a node: up, and taken by Select or not,
// or gone.
func (s *scope) member(b *groupsv1.MemberEvent) {
	node, inc := b.GetNode(), b.GetIncarnation()
	pr := s.peers[node]
	known := s.known(node, pr)
	switch {
	case node == "":
		// News of no node: proc sends to none.
	case inc != 0 && inc < known:
		// News of an incarnation older than one the node is known to have.
	case b.GetSelected(): // up, and taken by Select
		if pr != nil && !pr.relay.IsZero() && known != 0 && inc > known {
			// Its members are an older incarnation's, and its relay began
			// while only older ones were known.
			s.dropPeer(pr)
			s.replace(node, pr)
		}
		// A newer incarnation ends its wait, as it ends the core's backoff.
		if pr = s.declare(node, false, inc > known); pr != nil {
			s.saw(node, pr, inc)
		}
	case pr == nil:
	case !b.GetUp() && !pr.pinned:
		s.forget(node, pr)
	default:
		// Not taken by Select any more, or gone though Peers names it.
		s.unlist(node, pr)
	}
}

// known is the newest incarnation node is known to have, by its peer pr
// or by its wait, which outlives the peer.
func (s *scope) known(node string, pr *peer) uint64 {
	if pr != nil {
		return pr.incarnation // at least its wait's: add starts it there
	}
	if w := s.waits[node]; w != nil {
		return w.inc
	}
	return 0
}

// listing is the start of a new membership watch's list: a node it does
// not list again is asked for no more.
func (s *scope) listing() {
	for node, pr := range s.peers {
		s.unlist(node, pr)
	}
}

// unlist withdraws Membership's interest, not a retry owed to node.
func (s *scope) unlist(node string, pr *peer) {
	pr.listed = false
	if !pr.asked() && !pr.answering && pr.relay.IsZero() {
		s.locked(func() { delete(s.peers, node) }) // its wait knows what it did
	}
}

func (s *scope) add(node string) *peer {
	pr := &peer{}
	if w := s.waits[node]; w != nil {
		pr.incarnation = w.inc // what node's last peer knew
	}
	s.locked(func() { s.peers[node] = pr })
	return pr
}

// connect starts a relay to node's scope, which says hello to it.
func (s *scope) connect(node string, pr *peer) {
	s.outlasted(node, pr)
	s.waits[node].stop()
	// A spawn fails only as the node stops, which ends the scope too.
	a, _, _ := s.p.SpawnMonitor(relay(node, s.name, s.p.PID()), proc.LinkParent(), proc.WithLabel(RelayLabel))
	s.relays[a.PID()] = node
	pr.relay, pr.reached, pr.hailed, pr.found = a.PID(), proc.PID{}, proc.PID{}, time.Time{}
	if pr.scope.IsZero() {
		s.locked(func() { pr.state = syncing })
	}
}

// relayed is the peer whose relay from is, if it still is.
func (s *scope) relayed(from proc.PID) (string, *peer) {
	node := s.relays[from]
	if pr := s.peers[node]; pr != nil && pr.relay == from {
		return node, pr
	}
	return "", nil
}

// hello answers another node's relay, and sends that node this one's
// members: at once over a relay that reaches its scope, or once one does.
func (s *scope) hello(m proc.Msg[proto.Message], from proc.PID) {
	s.reply(m, &groupsv1.Hello{Scope: s.p.PID().Proto()}, nil)
	node := m.From.Node
	if node == s.here {
		return
	}
	if from.Node != node || from.Incarnation > m.From.Incarnation {
		from = proc.PID{} // a scope of another node's, or of none yet, is none of node's
	}
	pr := s.peers[node]
	if from.Incarnation != 0 && from.Incarnation < s.known(node, pr) {
		return // a late hello from an incarnation older than one it is known to have
	}
	switch {
	case pr == nil || pr.relay.IsZero():
		pr = s.reach(node, true)
	case pr.reached.IsZero():
		// Its relay is saying hello: what it finds, or its failure, is
		// weighed against this hello then, as if the hello came after.
		if newer(from, pr.hailed) {
			pr.hailed = from
		}
	case pr.reached == from:
		s.sync(pr)
	case newer(from, pr.reached):
		// Its relay reaches an older scope of node's: reach this one.
		s.replace(node, pr)
	}
	pr.answering = true
	s.saw(node, pr, from.Incarnation)
}

// replace ends pr's relay, which reaches an older scope than one that said
// hello, or began while only older incarnations than one Membership
// reported were known, and starts another.
func (s *scope) replace(node string, pr *peer) {
	_ = s.p.Exit(pr.relay, "replaced")
	s.connect(node, pr)
}

// wait is node's wait, made if it has none: it keeps what the node's peers
// knew, from one to the next.
func (s *scope) wait(node string) *wait {
	w := s.waits[node]
	if w == nil {
		w = &wait{until: time.Now()}
		s.waits[node] = w
	}
	return w
}

// prune drops the waits of forgotten nodes over for long, so that they do
// not pile up.
func (s *scope) prune() {
	maps.DeleteFunc(s.waits, func(n string, w *wait) bool {
		return s.peers[n] == nil && s.over(w) // a forgotten node's, over for long
	})
}

// over says whether w has been over for so long, 32 times Retry, that the
// node, asked again only now, starts its count of losses over.
func (s *scope) over(w *wait) bool {
	return time.Since(w.until) > s.cfg.Retry<<maxBackoff //nomutant:conditionals-boundary a wait over exactly 32 Retries ago: either will do
}

// outlasted starts node's count of losses in a row over if pr's relay,
// which ends, lasted longer than the wait before it.
func (s *scope) outlasted(node string, pr *peer) {
	if w := s.waits[node]; w != nil && w.failures > 0 && !pr.found.IsZero() {
		if time.Since(pr.found) >= s.cfg.Retry<<min(w.failures-1, maxBackoff) { //nomutant:conditionals-boundary a relay that lasts exactly its wait: either count will do
			w.failures = 0
		}
	}
	pr.found = time.Time{}
}

// newer says whether a is a later process of its node than b: of a later
// incarnation, or spawned after it.
func newer(a, b proc.PID) bool {
	return a.Incarnation > b.Incarnation || a.Incarnation == b.Incarnation && a.ID > b.ID
}

// wrote is node writing to this scope with no relay to it running: one
// forgotten, or lost. It is asked again, at once unless it waits to be,
// and syncs again.
func (s *scope) wrote(node string) {
	if pr := s.reach(node, false); pr != nil {
		pr.answering = true
	}
}

// found is pr's relay reaching its scope: it is sent this one's members,
// unless a newer scope of node's said hello meanwhile, which is reached.
func (s *scope) found(node string, pr *peer, scope proc.PID) {
	s.saw(node, pr, scope.Incarnation)
	if newer(pr.hailed, scope) {
		s.replace(node, pr)
		return
	}
	pr.reached, pr.found, pr.hailed = scope, time.Now(), proc.PID{}
	s.sync(pr)
}

// sync sends this scope's members over pr's relay, in parts.
func (s *scope) sync(pr *peer) {
	byGroup := map[string][]uint64{}
	for group, set := range s.own {
		for pid := range set {
			byGroup[group] = append(byGroup[group], pid.ID)
		}
	}
	parts := split(byGroup)
	if len(parts) == 0 {
		parts = append(parts, nil)
	}
	for i, part := range parts {
		_ = s.p.SendTo(pr.relay, &groupsv1.Sync{Scope: s.p.PID().Proto(), Groups: part, First: i == 0, More: i < len(parts)-1})
	}
}

// lost is a relay's end: node's scope did not answer it, or the one it
// watched is gone, or it could not send.
func (s *scope) lost(node string, pr *peer, scope proc.PID, reason string) {
	pr.relay, pr.reached = proc.PID{}, proc.PID{}
	if !scope.IsZero() && newer(pr.scope, scope) {
		// It watched an older scope than the one whose members these are.
		s.connect(node, pr)
		return
	}
	s.dropPeer(pr)
	s.prune()
	s.outlasted(node, pr)
	w := s.wait(node)
	cut := reason == proc.ReasonNoConnection
	w.state, w.inc = absent, max(w.inc, pr.incarnation)
	if cut {
		w.state = unreachable
	}
	delay := s.cfg.Retry << min(w.failures, maxBackoff)
	s.seq++ //nomutant:increment-decrement a sequence need only never repeat
	w.seq, w.until = s.seq, time.Now().Add(delay)
	w.timer = s.after(delay, &groupsv1.Retry{Node: node, Seq: w.seq})
	w.failures++
	if !pr.hailed.IsZero() {
		s.connect(node, pr) // a hello while the relay asked ends this wait
		return
	}
	if !cut || w.failures > maxBackoff {
		pr.answering = false // its scope ended, or five retries failed
	}
	if !pr.asked() && !pr.answering {
		s.release(node, pr)
		return
	}
	s.locked(func() { pr.state = w.state })
}

// after sends the scope msg once d has passed, as its node: a goroutine's
// send to the scope (proc.Process).
func (s *scope) after(d time.Duration, msg *groupsv1.Retry) *time.Timer {
	to := s.p.Addr()
	return time.AfterFunc(d, func() { _ = to.Send(context.Background(), s.n, msg) })
}

// locked runs f with s.mu held: for what other goroutines read.
func (s *scope) locked(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f()
}

// retry ends node's wait seq, if it still waits: it is asked again, unless
// it was forgotten while it waited. With no node, the membership watch
// starts again, if it waits to. Anything on the node may send as the node:
// a retry that names no wait the scope has changes nothing.
func (s *scope) retry(node string, seq uint64) {
	if node == "" {
		if s.rewatch != nil {
			s.rewatch.Stop()
			s.rewatch = nil
			s.watchMembers()
		}
		return
	}
	if w := s.waits[node]; w != nil && w.timer != nil && w.seq == seq {
		w.stop()
		if pr := s.peers[node]; pr != nil && pr.relay.IsZero() {
			s.connect(node, pr)
		}
	}
}

// forget drops node, which left the cluster; its wait stays, so that a
// node that comes back as the same incarnation waits it out.
func (s *scope) forget(node string, pr *peer) {
	s.prune()
	asked := !pr.relay.IsZero()
	if asked {
		_ = s.p.Exit(pr.relay, proc.ReasonShutdown)
		s.outlasted(node, pr)
	}
	s.dropPeer(pr)
	if w := s.release(node, pr); asked {
		w.until = time.Now() // asked until now
	}
}

// release deletes node's peer pr, whose newest incarnation node's wait
// keeps.
func (s *scope) release(node string, pr *peer) *wait {
	w := s.wait(node)
	w.inc = max(w.inc, pr.incarnation)
	s.locked(func() { delete(s.peers, node) })
	return w
}

// dropPeer forgets pr's members.
func (s *scope) dropPeer(pr *peer) {
	var old map[string]map[proc.PID]struct{}
	s.locked(func() {
		old = pr.members
		pr.members, pr.incoming, pr.scope = nil, nil, proc.PID{}
	})
	for _, group := range slices.Sorted(maps.Keys(old)) {
		s.changed(group, nil, sorted(old[group]))
	}
}

// synced takes a Sync from another node's scope.
func (s *scope) synced(from proc.PID, b *groupsv1.Sync) {
	pr := s.peers[from.Node]
	if pr == nil || pr.relay.IsZero() {
		s.wrote(from.Node)
		return
	}
	switch {
	case b.GetFirst() && (newer(pr.via, from) || newer(pr.incomingVia, from)):
		return // over a relay older than one a Sync came over: a scope that since ended, or a relay replaced
	case b.GetFirst():
		pr.incoming, pr.incomingVia = map[string]map[proc.PID]struct{}{}, from
	case pr.incoming == nil || from != pr.incomingVia:
		return // a part of a Sync whose start this one did not take: another follows the relay's hello
	}
	for _, ms := range b.GetGroups() {
		for _, id := range ms.GetIds() {
			add(pr.incoming, ms.GetGroup(), proc.PID{Node: from.Node, Incarnation: from.Incarnation, ID: id})
		}
	}
	if b.GetMore() {
		return
	}
	if s.saw(from.Node, pr, from.Incarnation) {
		pr.incoming, pr.incomingVia = nil, proc.PID{}
		return // a Sync of an incarnation older than one it is known to have
	}
	old, now := pr.members, pr.incoming
	s.locked(func() {
		pr.members, pr.incoming, pr.scope, pr.state = now, nil, proc.PIDFromProto(b.GetScope()), synced
	})
	pr.answering = true // a rediscovered peer may sync without a new hello
	pr.via, pr.incomingVia = from, proc.PID{}
	names := slices.AppendSeq(slices.Collect(maps.Keys(old)), maps.Keys(now))
	slices.Sort(names)
	for _, group := range slices.Compact(names) {
		joined := slices.DeleteFunc(sorted(now[group]), func(pid proc.PID) bool { return has(old, group, pid) })
		left := slices.DeleteFunc(sorted(old[group]), func(pid proc.PID) bool { return has(now, group, pid) })
		s.changed(group, joined, left)
	}
}

// updated takes an Update from another node's scope, after its Sync.
func (s *scope) updated(from proc.PID, b *groupsv1.Update) {
	pr := s.peers[from.Node]
	if pr == nil || pr.relay.IsZero() {
		s.wrote(from.Node)
		return
	}
	if pr.scope.IsZero() || from != pr.via {
		return // before its Sync, or over a relay a later Sync superseded
	}
	apply := func(parts []*groupsv1.Members, join bool) {
		for _, ms := range parts {
			group := ms.GetGroup()
			var changes []proc.PID
			s.locked(func() {
				for _, id := range ms.GetIds() {
					pid := proc.PID{Node: from.Node, Incarnation: from.Incarnation, ID: id}
					if join {
						add(pr.members, group, pid)
					} else {
						remove(pr.members, group, pid)
					}
					changes = append(changes, pid)
				}
			})
			if join {
				s.changed(group, changes, nil)
			} else {
				s.changed(group, nil, changes)
			}
		}
	}
	apply(b.GetJoined(), true)
	apply(b.GetLeft(), false)
}

func (s *scope) down(d proc.Down) {
	if w := s.joined[d.PID]; w != nil && w.ref == d.Ref {
		delete(s.joined, d.PID)
		left := map[string][]uint64{}
		for _, group := range slices.Sorted(maps.Keys(w.groups)) {
			remove(s.own, group, d.PID)
			s.changed(group, nil, []proc.PID{d.PID})
			left[group] = []uint64{d.PID.ID}
		}
		s.tell(false, left)
		return
	}
	if w := s.watchers[d.PID]; w != nil && w.ref == d.Ref {
		delete(s.watchers, d.PID)
		for group := range w.ids {
			remove(s.watching, group, d.PID)
		}
		return
	}
	if node, ok := s.relays[d.PID]; ok {
		delete(s.relays, d.PID)
		if pr := s.peers[node]; pr != nil && pr.relay == d.PID {
			// It ended without a word: asked to, or it panicked.
			s.lost(node, pr, proc.PID{}, proc.ReasonNoConnection)
		}
		return
	}
	if d.PID == s.bridge {
		s.bridge = proc.PID{}
		s.p.Log().Warn("groups: the Membership watch ended; watching again later", "reason", d.Reason)
		s.rewatch = s.after(s.cfg.Retry, &groupsv1.Retry{})
	}
}

// watchMembers starts the membership watch, which reports each node
// Membership reports up, and whether Select takes it, and each it reports
// gone. Once watching, it starts a new list, so a node an earlier watch
// listed and this one does not is asked for no more.
func (s *scope) watchMembers() {
	membership, sel := s.cfg.Membership, s.cfg.Select
	// A spawn fails only as the node stops, which ends the scope too.
	a, _, _ := s.p.SpawnMonitor(func(p *proc.Process[proto.Message]) error {
		events, err := membership.Watch(p.Context())
		if err != nil {
			return err
		}
		_ = p.SendTo(p.Parent(), &groupsv1.Listing{})
		for ev := range events {
			selected := ev.Up && (sel == nil || sel(ev.Member))
			_ = p.SendTo(p.Parent(), &groupsv1.MemberEvent{Node: ev.Member.Name, Up: ev.Up, Selected: selected, Incarnation: ev.Member.Incarnation})
		}
		return p.Context().Err()
	}, proc.LinkParent(), proc.WithLabel("groups membership"))
	s.bridge = a.PID()
}

// relay is the process through which a scope reaches the scope of node: a
// send or a monitor that waits for a dial holds up the relay, not the
// scope. It says hello, watches the scope that answers, sends on what its
// own scope gives it, and ends with a Lost when the other is gone or a send
// to it fails, since what it could not send is missing there.
func relay(node, name string, scope proc.PID) func(*proc.Process[proto.Message]) error {
	return func(p *proc.Process[proto.Message]) error {
		ctx, cancel := context.WithTimeout(p.Context(), helloTimeout)
		r, err := proc.Named[proto.Message](node, name).Call[*groupsv1.Hello](ctx, p, &groupsv1.Hello{Scope: scope.Proto()})
		cancel()
		if err != nil {
			reason := err.Error() // no scope, or one that refused: absent
			if errors.Is(err, proc.ErrNoConnection) || errors.Is(err, context.DeadlineExceeded) {
				reason = proc.ReasonNoConnection
			}
			return p.SendTo(scope, &groupsv1.Lost{Reason: reason})
		}
		to := proc.PIDFromProto(r.GetScope())
		p.Monitor(to)
		_ = p.SendTo(scope, &groupsv1.Found{Scope: r.GetScope()})
		for {
			m, err := p.Receive()
			switch {
			case err != nil:
				return err
			case m.Down != nil: // its one monitor's
				return p.SendTo(scope, &groupsv1.Lost{Scope: m.Down.PID.Proto(), Reason: m.Down.Reason})
			case m.From != scope:
			case p.SendTo(to, m.Body) != nil:
				return p.SendTo(scope, &groupsv1.Lost{Scope: r.GetScope(), Reason: proc.ReasonNoConnection})
			}
		}
	}
}

func (s *scope) inspect() map[string]string {
	n := 0
	for _, set := range s.groups {
		n += len(set)
	}
	info := map[string]string{
		"scope":    s.cfg.Scope,
		"groups":   strconv.Itoa(len(s.groups)),
		"members":  strconv.Itoa(n),
		"local":    strconv.Itoa(len(s.joined)),
		"watchers": strconv.Itoa(len(s.watchers)),
		"peers":    strconv.Itoa(len(s.peers)),
	}
	count := map[state]int{}
	for node, pr := range s.peers {
		count[pr.state]++
		info["peer "+node] = pr.state.String()
	}
	for st, c := range count {
		info["peers "+st.String()] = strconv.Itoa(c)
	}
	return info
}

func add(m map[string]map[proc.PID]struct{}, group string, pid proc.PID) {
	if m[group] == nil {
		m[group] = map[proc.PID]struct{}{}
	}
	m[group][pid] = struct{}{}
}

func remove(m map[string]map[proc.PID]struct{}, group string, pid proc.PID) {
	delete(m[group], pid)
	if len(m[group]) == 0 {
		delete(m, group)
	}
}

func has(m map[string]map[proc.PID]struct{}, group string, pid proc.PID) bool {
	_, ok := m[group][pid]
	return ok
}

func ids(ps []proc.PID) []uint64 {
	out := make([]uint64, len(ps))
	for i, p := range ps {
		out[i] = p.ID
	}
	return out
}
