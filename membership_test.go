package groups_test

import (
	"slices"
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
// Guards I01, I07.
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

// The caller may reuse Peers as soon as Start returns.
// Guards I07.
func TestStartCopiesPeers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		a := c.Node("a")
		cfg := peers("b")
		sa := start(t, a, cfg)
		cfg.Peers[0] = "c"
		synctest.Wait()
		wantPeers(t, a, sa, "b absent")
	})
}

// Select stops asking for b while the relay is still saying hello.
// The relay keeps its place until it ends.
func TestDeselectWhileAsking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "b")
		a := c.Node("a")
		mem := &members{up: []proc.Member{selected("b")}}
		hold("a", &groupsv1.Hello{}, time.Second)
		sa := start(t, a, groups.Config{Membership: mem, Select: takesSelected})
		synctest.Wait()
		mem.emit(proc.Member{Name: "b"}, true)
		synctest.Wait()
		wantPeers(t, a, sa, "b syncing")
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "")
	})
}

// A hello alone puts a retry on the books, even if a loses its relay
// before b's first Sync.
func TestReverseRetryBeforeSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa := start(t, a, groups.Config{})
		hold("b", &groupsv1.Sync{}, 2*time.Second)
		start(t, b, peers("a"))
		synctest.Wait()
		wantPeers(t, a, sa, "b syncing")
		exit(t, a, relays(a)[0])
		wantPeers(t, a, sa, "b unreachable")
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "b syncing")
	})
}

// A new list or a report Select skips cannot cancel a retry owed to b.
// Guards I01, I03, I07.
func TestReverseRetry(t *testing.T) {
	for _, event := range []string{"relist", "unselected", "deselected", "rediscovered"} {
		t.Run(event, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := proctest.New(t, "a", "b")
				a, b := c.Node("a"), c.Node("b")
				mem := &members{}
				sa := start(t, a, groups.Config{Membership: mem, Select: takesSelected})
				sb := start(t, b, peers("a"))
				pa, pb := idle(t, a), idle(t, b)
				join(t, sb, b, "g", pb)
				synctest.Wait()
				same(t, "before the loss", sa.Members("g"), pb)

				switch event {
				case "relist":
					mem.end(nil) // rewatch halfway through the retry below
				case "deselected":
					mem.emit(selected("b"), true)
				case "rediscovered":
					mem.emit(selected("b"), false)
					synctest.Wait()
					mem.emit(selected("b"), true) // b answers with a Sync, not another Hello
				}
				synctest.Wait()
				wantPeers(t, a, sa, "b synced")
				time.Sleep(time.Second / 2)
				exit(t, a, relays(a)[0]) // b's relay still watches a
				wantPeers(t, a, sa, "b unreachable")
				if event != "relist" {
					mem.emit(proc.Member{Name: "b"}, true)
				}
				join(t, sa, a, "g", pa)
				time.Sleep(time.Second)
				synctest.Wait()
				same(t, "a after retry", sa.Members("g"), pa, pb)
				same(t, "b after retry", sb.Members("g"), pa, pb)
			})
		})
	}
}

// A write while a waits for b's scope keeps the retry due even if
// Select stops taking b.
// Guards I03, I07.
func TestWriteWhileWaiting(t *testing.T) {
	for _, write := range []proto.Message{&groupsv1.Update{}, &groupsv1.Sync{First: true}} {
		t.Run(string(proto.MessageName(write)), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := proctest.New(t, "a", "b")
				a, b := c.Node("a"), c.Node("b")
				mem := &members{up: []proc.Member{selected("b")}}
				sa := start(t, a, groups.Config{Membership: mem, Select: takesSelected})
				synctest.Wait()
				wantPeers(t, a, sa, "b absent")
				start(t, b, groups.Config{})
				tell(t, b, sa.PID(), write)
				synctest.Wait()
				mem.emit(proc.Member{Name: "b"}, true)
				synctest.Wait()
				wantPeers(t, a, sa, "b absent")
				time.Sleep(time.Second)
				synctest.Wait()
				wantPeers(t, a, sa, "b synced")
			})
		})
	}
}

// Peers are asked whatever Membership says; a node Select stops taking is
// asked no more; the end of an incarnation older than the one reported up
// changes nothing.
// Guards I07.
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
// Guards I08.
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

// A node that waits to be asked again waits on when Membership reports it
// up as the incarnation it is known to have, though it was forgotten
// meanwhile; a newer one is asked at once, and so is one whose wait a
// hello ended.
// Guards I07.
func TestMembershipWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "d")
		a := c.Node("a")
		up := func() proc.Member {
			m := selected("d")
			m.Incarnation = c.Node("d").PID().Incarnation
			return m
		}
		mem := &members{up: []proc.Member{up()}}
		sa := start(t, a, groups.Config{Membership: mem, Select: takesSelected, Retry: time.Hour})
		synctest.Wait()
		wantPeers(t, a, sa, "d absent")
		sd := start(t, c.Node("d"), groups.Config{})
		mem.emit(up(), true)
		synctest.Wait()
		wantPeers(t, a, sa, "d absent")
		again := func(want string) {
			t.Helper()
			mem.emit(up(), false)
			synctest.Wait()
			wantPeers(t, a, sa, "")
			mem.emit(up(), true)
			synctest.Wait()
			wantPeers(t, a, sa, want)
		}
		again("d absent")
		hello(t, c.Node("d"), sa.PID(), sd.PID())
		synctest.Wait()
		wantPeers(t, a, sa, "d synced")
		again("d synced")
		gone := up()
		c.Kill("d")
		synctest.Wait()
		wantPeers(t, a, sa, "d unreachable")
		mem.emit(gone, false)
		synctest.Wait()
		wantPeers(t, a, sa, "")
		c.Restart("d")
		start(t, c.Node("d"), groups.Config{})
		mem.emit(up(), true)
		synctest.Wait()
		wantPeers(t, a, sa, "d synced")
	})
}

// A node Peers names stays asked when Membership reports it gone while it
// waits to be asked again.
// Guards I07.
func TestPinnedGoneWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "d")
		a := c.Node("a")
		mem := &members{up: []proc.Member{selected("d")}}
		sa := start(t, a, groups.Config{Peers: []string{"d"}, Membership: mem, Select: takesSelected})
		synctest.Wait()
		wantPeers(t, a, sa, "d absent")
		mem.emit(selected("d"), false)
		synctest.Wait()
		wantPeers(t, a, sa, "d absent")
		start(t, c.Node("d"), groups.Config{})
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "d synced")
	})
}

// A Retry from the scope's node starts an ended membership watch at once,
// and the watch's own timer then starts none; once a watch runs, a Retry
// starts no other.
// Guards I09.
func TestRewatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		mem := &members{}
		sa := start(t, a, groups.Config{Membership: mem})
		synctest.Wait()
		want := func(n int) {
			t.Helper()
			synctest.Wait()
			if got := mem.running(); got != n {
				t.Fatalf("%d membership watches, want %d", got, n)
			}
		}
		mem.end(nil) // watched again in 1s
		want(0)
		time.Sleep(500 * time.Millisecond)
		tell(t, a, sa.PID(), &groupsv1.Retry{})
		want(1)
		mem.end(nil) // watched again in 1s: not at the first timer's second
		want(0)
		time.Sleep(700 * time.Millisecond)
		want(0)
		time.Sleep(time.Second)
		want(1)
		tell(t, a, sa.PID(), &groupsv1.Retry{})
		want(1)
	})
}

// Membership's news of a newer incarnation drops the older's members, and
// replaces the relay to it at once: here d restarts, and a's relay's word
// of the loss is held until after the news, and then not heeded, and the
// new relay's Hello a while.
// Guards I03, I07.
func TestNewerIncarnationWhileRelayRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "d")
		a := c.Node("a")
		up := func() proc.Member {
			m := selected("d")
			m.Incarnation = c.Node("d").PID().Incarnation
			return m
		}
		mem := &members{up: []proc.Member{up()}}
		sd := start(t, c.Node("d"), groups.Config{})
		join(t, sd, c.Node("d"), "g", idle(t, c.Node("d")))
		sa := start(t, a, groups.Config{Membership: mem, Select: takesSelected, Retry: time.Hour})
		synctest.Wait()
		wantPeers(t, a, sa, "d synced")
		hold("a", &groupsv1.Lost{}, time.Minute)
		c.Kill("d")
		synctest.Wait()
		c.Restart("d")
		start(t, c.Node("d"), groups.Config{})
		hold("a", &groupsv1.Hello{}, 5*time.Second)
		mem.emit(up(), true)
		synctest.Wait()
		wantPeers(t, a, sa, "d syncing")
		if got := sa.Members("g"); len(got) != 0 {
			t.Fatalf("a lists %v, a member of d's older incarnation", got)
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "d synced")
		time.Sleep(time.Minute)
		synctest.Wait()
		wantPeers(t, a, sa, "d synced")
	})
}

// Membership's news of the incarnation a node is known to have, or of the
// first one known, keeps the relay that runs to it: here d's is asking,
// its Hello held, and then has reached d's scope.
// Guards I07.
func TestRelayKeptOnNews(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "d")
		a := c.Node("a")
		up := selected("d")
		up.Incarnation = c.Node("d").PID().Incarnation
		mem := &members{}
		start(t, c.Node("d"), groups.Config{})
		hold("a", &groupsv1.Hello{}, 5*time.Second)
		sa := start(t, a, groups.Config{Peers: []string{"d"}, Membership: mem, Select: takesSelected})
		synctest.Wait()
		asking := relays(a)
		mem.emit(up, true)
		synctest.Wait()
		if now := relays(a); !slices.Equal(now, asking) {
			t.Fatalf("news of d's first known incarnation replaced a's relay: %v, then %v", asking, now)
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "d synced")
		mem.emit(up, true)
		synctest.Wait()
		if now := relays(a); !slices.Equal(now, asking) {
			t.Fatalf("news of d's known incarnation replaced a's relay: %v, then %v", asking, now)
		}
	})
}

// A relay replaced on a newer scope's hello, which lasted longer than the
// wait before it, starts the count of losses over, as one lost does: here
// d is absent three times, then synced for 10s; its scope ends, and a new
// one says hello before a's relay has its Lost; that one ends too, and d,
// lost once in a row, is asked again 1s later, not 8s.
// Guards I03.
func TestReplacedRelayOutlastsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "d")
		a, d := c.Node("a"), c.Node("d")
		sa := start(t, a, peers("d"))
		time.Sleep(3500 * time.Millisecond) // asked at 0, 1s and 3s
		synctest.Wait()
		wantPeers(t, a, sa, "d absent")
		sd := start(t, d, groups.Config{})
		time.Sleep(4 * time.Second) // asked at 7s
		synctest.Wait()
		wantPeers(t, a, sa, "d synced")
		time.Sleep(10 * time.Second)
		hold("a", &groupsv1.Lost{}, time.Minute)
		exit(t, d, sd.PID())
		sd = start(t, d, peers("a"))
		synctest.Wait()
		wantPeers(t, a, sa, "d synced")
		exit(t, d, sd.PID())
		start(t, d, groups.Config{})
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "d synced")
	})
}

// A relay that lasted longer than the wait before it starts the count of
// losses over when its node is forgotten too: here d is absent three
// times, then synced for 10s, then reported gone; its scope ends, and it is
// reported up again.
// Guards I03.
func TestForgottenRelayOutlastsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "d")
		a, d := c.Node("a"), c.Node("d")
		up := selected("d")
		up.Incarnation = d.PID().Incarnation
		mem := &members{up: []proc.Member{up}}
		sa := start(t, a, groups.Config{Membership: mem, Select: takesSelected})
		time.Sleep(3500 * time.Millisecond) // asked at 0, 1s and 3s
		synctest.Wait()
		wantPeers(t, a, sa, "d absent")
		sd := start(t, d, groups.Config{})
		time.Sleep(4 * time.Second) // asked at 7s
		synctest.Wait()
		wantPeers(t, a, sa, "d synced")
		time.Sleep(10 * time.Second)
		mem.emit(up, false)
		synctest.Wait()
		wantPeers(t, a, sa, "")
		exit(t, d, sd.PID())
		mem.emit(up, true)
		synctest.Wait()
		wantPeers(t, a, sa, "d absent")
		start(t, d, groups.Config{})
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "d synced")
	})
}

// A node forgotten while its relay waits on its Hello was asked until it
// was forgotten: here Membership reports b gone at 25s, as a's third relay
// asks, and up again; the next relay, lost at 35s, waits 0.4s, not 0.1s.
// Guards I03.
func TestHungRelayForgotten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		mute(t, b)
		up := selected("b")
		up.Incarnation = b.PID().Incarnation
		mem := &members{up: []proc.Member{up}}
		sa := start(t, a, groups.Config{Membership: mem, Select: takesSelected, Retry: 100 * time.Millisecond})
		time.Sleep(25 * time.Second) // relays at 0, 10.1s and 20.3s
		mem.emit(up, false)
		synctest.Wait()
		mem.emit(up, true)
		time.Sleep(10200 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b unreachable")
	})
}

// A hello from an older incarnation of a node Membership reports gone
// changes nothing, though it was never lost.
// Guards I03.
func TestGoneOlderHello(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		old := c.Node("b").PID()
		c.Kill("b")
		c.Restart("b")
		b := c.Node("b")
		start(t, b, groups.Config{})
		up := selected("b")
		up.Incarnation = b.PID().Incarnation
		mem := &members{up: []proc.Member{up}}
		sa := start(t, a, groups.Config{Membership: mem, Select: takesSelected})
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		mem.emit(up, false)
		synctest.Wait()
		wantPeers(t, a, sa, "")
		hello(t, b, sa.PID(), proc.PID{Node: "b", Incarnation: old.Incarnation, ID: 1})
		synctest.Wait()
		wantPeers(t, a, sa, "")
	})
}

// A hello tells of its node's incarnation: Membership's news of the same
// one, after it, replaces no relay. Here b restarts, and says hello while
// a's relay waits on the Hello of a process that answers nothing.
// Guards I07.
func TestHelloTellsIncarnation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		start(t, c.Node("b"), groups.Config{})
		up := selected("b")
		up.Incarnation = c.Node("b").PID().Incarnation
		mem := &members{up: []proc.Member{up}}
		sa := start(t, a, groups.Config{Membership: mem, Select: takesSelected})
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		c.Kill("b")
		c.Restart("b")
		b := c.Node("b")
		mute(t, b)
		time.Sleep(1500 * time.Millisecond) // a's relay asks again at 1s
		synctest.Wait()
		hello(t, b, sa.PID(), proc.PID{Node: "b", Incarnation: b.PID().Incarnation, ID: 1})
		synctest.Wait()
		before := relays(a)
		up.Incarnation = b.PID().Incarnation
		mem.emit(up, true)
		synctest.Wait()
		if after := relays(a); !slices.Equal(before, after) {
			t.Fatalf("news of the incarnation a hello told of replaced a relay: %v, then %v", before, after)
		}
	})
}

// Membership's news of a member with no name changes nothing: proc sends
// to no such node.
// Guards I07.
func TestNamelessMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		mem := &members{up: []proc.Member{selected("")}}
		sa := start(t, a, groups.Config{Membership: mem, Select: takesSelected})
		synctest.Wait()
		wantPeers(t, a, sa, "")
	})
}

// A gone node's wait is dropped once over for 32 times Retry, as another
// node goes, so that waits do not pile up: a hello from b's older
// incarnation then asks b, as one from a node never known would.
// Guards I03.
func TestGoneWaitDropped(t *testing.T) {
	waitDropped(t, func(_ *testing.T, _ *proctest.Cluster, mem *members, uc proc.Member, _ *groups.Scope) {
		mem.emit(uc, false)
	}, "b synced")
}

// A gone node's wait is dropped too as another node is lost: here c's
// scope ends.
// Guards I03.
func TestWaitDroppedOnLoss(t *testing.T) {
	waitDropped(t, func(t *testing.T, c *proctest.Cluster, _ *members, _ proc.Member, sc *groups.Scope) {
		exit(t, c.Node("c"), sc.PID())
	}, "b synced, c absent")
}

// waitDropped reports b, then, 3.3s later, has end end c, and wants a's
// peers once b's older incarnation says hello.
func waitDropped(t *testing.T, end func(t *testing.T, c *proctest.Cluster, mem *members, uc proc.Member, sc *groups.Scope), want string) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		a := c.Node("a")
		old := c.Node("b").PID()
		c.Kill("b")
		c.Restart("b")
		b := c.Node("b")
		ub, uc := selected("b"), selected("c")
		ub.Incarnation, uc.Incarnation = b.PID().Incarnation, c.Node("c").PID().Incarnation
		start(t, b, groups.Config{})
		sc := start(t, c.Node("c"), groups.Config{})
		mem := &members{up: []proc.Member{ub, uc}}
		sa := start(t, a, groups.Config{Membership: mem, Select: takesSelected, Retry: 100 * time.Millisecond})
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, c synced")
		mem.emit(ub, false)
		time.Sleep(3300 * time.Millisecond)
		end(t, c, mem, uc, sc)
		synctest.Wait()
		hello(t, b, sa.PID(), proc.PID{Node: "b", Incarnation: old.Incarnation, ID: 1})
		synctest.Wait()
		wantPeers(t, a, sa, want)
	})
}

// A report Select does not take tells nothing of the node's incarnation: a
// report of the same newer one that Select takes still has the node asked
// at once. Here b, which Peers names, restarts with a scope.
// Guards I07.
func TestUnselectedNewerReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		start(t, c.Node("b"), groups.Config{})
		up := selected("b")
		up.Incarnation = c.Node("b").PID().Incarnation
		mem := &members{up: []proc.Member{up}}
		sa := start(t, a, groups.Config{Peers: []string{"b"}, Membership: mem, Select: takesSelected})
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		c.Kill("b")
		c.Restart("b")
		b := c.Node("b")
		synctest.Wait()
		wantPeers(t, a, sa, "b unreachable")
		start(t, b, groups.Config{})
		mem.emit(proc.Member{Name: "b", Incarnation: b.PID().Incarnation}, true)
		synctest.Wait()
		up.Incarnation = b.PID().Incarnation
		mem.emit(up, true)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
	})
}
