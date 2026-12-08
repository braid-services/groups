package groups_test

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/groups"
	groupsv1 "braid.services/groups/proto/braid/groups/v1"
)

// Membership says which nodes to ask, Select which of them; a node that
// leaves the cluster is forgotten, and a watch that fails or ends is
// started again.
func TestMembership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c", "d")
		a, b := c.Node("a"), c.Node("b")
		mem := &members{failures: 1, up: []proc.Member{selected("a"), selected("b"), {Name: "c"}}}
		sa := start(t, a, groups.Config{Membership: mem, Select: takesSelected})
		sb := start(t, b, groups.Config{})
		start(t, c.Node("c"), peers("a")) // not selected, but it says hello
		pb := idle(t, b)
		join(t, sb, b, "g", pb)
		synctest.Wait()
		wantPeers(t, a, sa, "c synced") // the watch failed; c said hello
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, c synced")
		same(t, "b's", sa.Members("g"), pb)
		mem.emit(proc.Member{Name: "c"}, true) // still not selected: a goes on answering it
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, c synced")
		wantPeers(t, b, sb, "a synced")

		mem.emit(selected("b"), true) // known
		mem.emit(selected("d"), true) // runs no scope
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, c synced, d absent")
		mem.emit(selected("d"), false)
		mem.emit(selected("b"), false)
		synctest.Wait()
		wantPeers(t, a, sa, "c synced")
		if got := sa.Members("g"); len(got) != 0 {
			t.Fatalf("members of a node that left: %v", got)
		}

		mem.emit(selected("b"), true)
		mem.emit(selected("d"), true)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, c synced, d absent")
		mem.vanish("d") // it leaves while the watch is down
		mem.end(nil)
		synctest.Wait()
		time.Sleep(time.Second) // watched again, which lists b and not d
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, c synced")
	})
}

// Peers are asked whatever Membership says; a node Select stops taking is
// asked no more; the end of an incarnation older than the one reported up
// changes nothing.
func TestPeersAndMembership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c", "d")
		a := c.Node("a")
		inc := func(name string, older uint64) proc.Member {
			m := selected(name)
			m.Incarnation = c.Node(name).PID().Incarnation - older
			return m
		}
		mem := &members{up: []proc.Member{inc("b", 0), inc("c", 0), inc("d", 0)}}
		// b and c ask nothing of a, so their scopes start first: a's first
		// hello finds them.
		start(t, c.Node("b"), groups.Config{})
		start(t, c.Node("c"), groups.Config{})
		sa := start(t, a, groups.Config{Peers: []string{"b"}, Membership: mem, Select: takesSelected})
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, c synced, d absent")

		mem.emit(inc("c", 1), false) // an older incarnation's end
		mem.emit(inc("b", 0), false) // gone, but Peers names it
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, c synced, d absent")
		mem.emit(proc.Member{Name: "d", Incarnation: c.Node("d").PID().Incarnation}, true) // up, and not taken
		mem.emit(proc.Member{Name: "e"}, true)                                             // never asked
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, c synced")
		mem.emit(inc("c", 0), false)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
	})
}

// A scope that ends stops its waits: nothing it timed reaches it after.
func TestEndStopsWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var late atomic.Int32
		hooks := proctest.WithHooks(proc.Hooks{OnDeadLetter: func(_, _ proc.PID, body proto.Message, _ string) {
			if _, ok := body.(*groupsv1.Retry); ok {
				late.Add(1)
			}
		}})
		c := proctest.NewWith(t, []proctest.Option{hooks}, "a", "b")
		a := c.Node("a")
		mem := &members{}
		sa := start(t, a, groups.Config{Peers: []string{"b"}, Membership: mem}) // b runs no scope: a waits to ask again
		synctest.Wait()
		wantPeers(t, a, sa, "b absent")
		mem.end(nil) // and to watch again
		synctest.Wait()
		exit(t, a, sa.PID())
		time.Sleep(time.Minute)
		synctest.Wait()
		if n := late.Load(); n != 0 {
			t.Fatalf("%d retries reached the scope after it ended", n)
		}
	})
}
