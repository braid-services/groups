package groups_test

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/proctest"
	procv1 "braid.services/proc/proto/braid/proc/v1"

	"braid.services/groups"
	groupsv1 "braid.services/groups/proto/braid/groups/v1"
)

func start(t *testing.T, n *proc.Node, cfg groups.Config) *groups.Scope {
	t.Helper()
	sc, err := groups.Start(n, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return sc
}

func peers(names ...string) groups.Config { return groups.Config{Peers: names} }

// idle is a process on n that waits until it is asked to exit.
func idle(t *testing.T, n *proc.Node) proc.PID {
	t.Helper()
	a, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
		<-p.Context().Done()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return a.PID()
}

func same(t *testing.T, what string, got []proc.PID, want ...proc.PID) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("%s: %v, want %v", what, got, want)
	}
}

func join(t *testing.T, sc *groups.Scope, n *proc.Node, group string, pids ...proc.PID) {
	t.Helper()
	if err := sc.Join(t.Context(), n, group, pids...); err != nil {
		t.Fatal(err)
	}
}

func leave(t *testing.T, sc *groups.Scope, n *proc.Node, group string, pids ...proc.PID) {
	t.Helper()
	if err := sc.Leave(t.Context(), n, group, pids...); err != nil {
		t.Fatal(err)
	}
}

func exit(t *testing.T, n *proc.Node, pid proc.PID) {
	t.Helper()
	if err := n.Exit(t.Context(), pid, "done"); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
}

// sender is a process of n's, spawned now, that sends what it is given.
func sender(t *testing.T, n *proc.Node) func(to proc.PID, m proto.Message) {
	t.Helper()
	sends := make(chan func(*proc.Process[proto.Message]))
	if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
		for {
			select {
			case send := <-sends:
				send(p)
			case <-p.Context().Done():
				return nil
			}
		}
	}); err != nil {
		t.Fatal(err)
	}
	return func(to proc.PID, m proto.Message) {
		sends <- func(p *proc.Process[proto.Message]) { _ = p.SendTo(to, m) }
		synctest.Wait()
	}
}

// tell sends m from n to to.
func tell(t *testing.T, n *proc.Node, to proc.Target, m proto.Message) {
	t.Helper()
	if err := proc.AddrOf[proto.Message](to).Send(t.Context(), n, m); err != nil {
		t.Fatal(err)
	}
}

// hello calls the scope pid from n with a Hello naming scope.
func hello(t *testing.T, n *proc.Node, pid, scope proc.PID) {
	t.Helper()
	if _, err := proc.AddrOf[proto.Message](pid).Call[*groupsv1.Hello](t.Context(), n, &groupsv1.Hello{Scope: scope.Proto()}); err != nil {
		t.Fatal(err)
	}
}

// inspect is sc's inspect map, on its node n.
func inspect(t *testing.T, n *proc.Node, sc *groups.Scope) map[string]string {
	t.Helper()
	info, err := n.Inspect(t.Context(), sc.PID())
	if err != nil {
		t.Fatal(err)
	}
	return info
}

// wantPeers checks each peer's state as n's scope reports it: "b synced".
func wantPeers(t *testing.T, n *proc.Node, sc *groups.Scope, want string) {
	t.Helper()
	info := inspect(t, n, sc)
	var got []string
	for _, k := range slices.Sorted(maps.Keys(info)) {
		if node, ok := strings.CutPrefix(k, "peer "); ok {
			got = append(got, node+" "+info[k])
		}
	}
	if s := strings.Join(got, ", "); s != want {
		t.Fatalf("%s's peers: %q, want %q", n.ID().Name, s, want)
	}
}

// relays are the relays of n's scope.
func relays(n *proc.Node) []proc.PID {
	var out []proc.PID
	for _, p := range n.Processes() {
		if p.Label == groups.RelayLabel {
			out = append(out, p.PID)
		}
	}
	return out
}

// watcher is a process that watches groups as the test tells it, with
// Watch and Unwatch messages (which cancels the group's latest watch), and
// reports each Changed on got, and its scope's end as a Changed of group
// "down".
type watcher struct {
	pid   proc.PID
	got   chan *groupsv1.Changed
	watch chan groups.Watch
}

func watch(t *testing.T, n *proc.Node, sc *groups.Scope) *watcher {
	t.Helper()
	w := &watcher{got: make(chan *groupsv1.Changed, 64), watch: make(chan groups.Watch, 1)}
	a, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
		watches := map[string][]groups.Watch{}
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			switch b := m.Body.(type) {
			case nil:
				w.got <- &groupsv1.Changed{Group: "down"}
			case *groupsv1.Watch:
				v, err := sc.Watch(t.Context(), p, b.GetGroup())
				if err != nil {
					t.Errorf("watch %s: %v", b.GetGroup(), err)
				}
				watches[b.GetGroup()] = append(watches[b.GetGroup()], v)
				w.watch <- v
			case *groupsv1.Unwatch: // the latest watch of the group
				ws := watches[b.GetGroup()]
				ws[len(ws)-1].Cancel(p)
				watches[b.GetGroup()] = ws[:len(ws)-1]
			case *groupsv1.Changed:
				w.got <- b
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	w.pid = a.PID()
	return w
}

func (w *watcher) start(t *testing.T, n *proc.Node, group string) groups.Watch {
	t.Helper()
	tell(t, n, w.pid, &groupsv1.Watch{Group: group})
	return <-w.watch
}

func (w *watcher) stop(t *testing.T, n *proc.Node, group string) {
	t.Helper()
	tell(t, n, w.pid, &groupsv1.Unwatch{Group: group})
	synctest.Wait()
}

func (w *watcher) next(t *testing.T) *groupsv1.Changed {
	t.Helper()
	synctest.Wait()
	select {
	case c := <-w.got:
		return c
	default:
		t.Fatal("no change")
		return nil
	}
}

func (w *watcher) none(t *testing.T) {
	t.Helper()
	synctest.Wait()
	select {
	case c := <-w.got:
		t.Fatalf("a change: %v", c)
	default:
	}
}

func wantChange(t *testing.T, c *groupsv1.Changed, group string, joined, left []proc.PID) {
	t.Helper()
	if c.GetGroup() != group {
		t.Fatalf("a change to %s, want %s", c.GetGroup(), group)
	}
	same(t, group+" joined", pidsOf(c.GetJoined()), joined...)
	same(t, group+" left", pidsOf(c.GetLeft()), left...)
}

func pidsOf(ps []*procv1.PID) []proc.PID {
	var out []proc.PID
	for _, p := range ps {
		out = append(out, proc.PIDFromProto(p))
	}
	return out
}

// logs keeps what a cluster's nodes log, for a test to read.
type logs struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *logs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// logged is a cluster of names whose nodes log to the logs returned.
func logged(t *testing.T, names ...string) (*proctest.Cluster, *logs) {
	l := &logs{}
	return proctest.NewWith(t, []proctest.Option{proctest.WithLogger(slog.New(slog.NewTextHandler(l, nil)))}, names...), l
}

// members is a Membership the test drives.
type members struct {
	mu       sync.Mutex
	failures int // Watch fails this many times first
	watches  []chan proc.MemberEvent
	up       []proc.Member
}

func (m *members) Watch(ctx context.Context) (<-chan proc.MemberEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failures > 0 {
		m.failures--
		return nil, errors.New("etcd is down")
	}
	ch := make(chan proc.MemberEvent, 16)
	for _, mb := range m.up {
		ch <- proc.MemberEvent{Member: mb, Up: true}
	}
	m.watches = append(m.watches, ch)
	context.AfterFunc(ctx, func() { m.end(ch) })
	return ch, nil
}

// emit reports mb up or down to every watch.
func (m *members) emit(mb proc.Member, up bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.up = slices.DeleteFunc(m.up, func(x proc.Member) bool { return x.Name == mb.Name })
	if up {
		m.up = append(m.up, mb)
	}
	for _, ch := range m.watches {
		ch <- proc.MemberEvent{Member: mb, Up: up}
	}
}

// running is how many watches run.
func (m *members) running() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.watches)
}

// vanish takes name out of what a new watch lists, telling no watch.
func (m *members) vanish(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.up = slices.DeleteFunc(m.up, func(x proc.Member) bool { return x.Name == name })
}

// end ends ch, or every watch.
func (m *members) end(ch chan proc.MemberEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ended := func(w chan proc.MemberEvent) bool { return ch == nil || w == ch }
	for _, w := range m.watches {
		if ended(w) {
			close(w)
		}
	}
	m.watches = slices.DeleteFunc(m.watches, ended)
}

func selected(name string) proc.Member {
	return proc.Member{Name: name, Metadata: map[string]string{"groups": "yes"}}
}

// takesSelected is a Select that takes the members selected marks.
func takesSelected(m proc.Member) bool { return m.Metadata["groups"] == "yes" }
