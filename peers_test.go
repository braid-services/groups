package groups_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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

// A node that cannot be reached has its members dropped, and asked again,
// less often each time, until it answers.
// Guards I03.
func TestUnreachable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		// b's scope first, so a's first hello finds it: a loss then would
		// double the waits below.
		sb := start(t, b, peers("a"))
		sa := start(t, a, peers("b"))
		p1, p2 := idle(t, a), idle(t, b)
		join(t, sa, a, "g", p1)
		join(t, sb, b, "g", p2)
		synctest.Wait()
		same(t, "g", sa.Members("g"), p1, p2)

		c.Partition("a", "b")
		synctest.Wait()
		same(t, "a's g, cut off", sa.Members("g"), p1)
		same(t, "b's g, cut off", sb.Members("g"), p2)
		wantPeers(t, a, sa, "b unreachable")
		time.Sleep(3500 * time.Millisecond) // asked again at 1s and 3s, in vain
		synctest.Wait()
		wantPeers(t, a, sa, "b unreachable")
		c.Heal("a", "b")
		time.Sleep(4 * time.Second) // and at 7s
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		same(t, "a's g, healed", sa.Members("g"), p1, p2)
		same(t, "b's g, healed", sb.Members("g"), p1, p2)

		// A relay that lasted longer than the wait before it starts the
		// count over: the next loss waits a Retry again.
		time.Sleep(10 * time.Second)
		c.Partition("a", "b")
		synctest.Wait()
		c.Heal("a", "b")
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
	})
}

// A node that restarts comes back with its new members.
// Guards I03.
func TestRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		sa := start(t, a, peers("b"))
		// Processes spawned first give the first incarnation's relay a
		// larger id than the next one's: newer goes by incarnation first.
		for range 10 {
			idle(t, c.Node("b"))
		}
		sb := start(t, c.Node("b"), peers("a"))
		join(t, sb, c.Node("b"), "g", idle(t, c.Node("b")))
		synctest.Wait()
		c.Kill("b")
		synctest.Wait()
		if got := sa.Members("g"); len(got) != 0 {
			t.Fatalf("a dead node's members: %v", got)
		}
		b := c.Restart("b")
		sb = start(t, b, peers("a"))
		p := idle(t, b)
		join(t, sb, b, "g", p)
		synctest.Wait()
		same(t, "the restarted node's", sa.Members("g"), p)
	})
}

// A node that runs no scope is absent, and asked again, less often each
// time; a node that said hello first, and is not asked, is forgotten with
// its scope.
// Guards I03.
func TestAbsent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		a := c.Node("a")
		sa := start(t, a, peers("b"))
		synctest.Wait()
		wantPeers(t, a, sa, "b absent")
		sb := start(t, c.Node("b"), groups.Config{}) // asks no one
		synctest.Wait()
		wantPeers(t, a, sa, "b absent")
		time.Sleep(time.Second) // a asks again
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		sc := start(t, c.Node("c"), peers("a"))
		pc := idle(t, c.Node("c"))
		join(t, sc, c.Node("c"), "g", pc)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, c synced")
		same(t, "c's member", sa.Members("g"), pc)
		wantPeers(t, c.Node("b"), sb, "a synced")
		exit(t, c.Node("c"), sc.PID())
		wantPeers(t, a, sa, "b synced")
		if got := sa.Members("g"); len(got) != 0 {
			t.Fatalf("an ended scope's members: %v", got)
		}
		exit(t, c.Node("b"), sb.PID())
		wantPeers(t, a, sa, "b absent")
	})
}

// A scope ignores what does not come from where it should.
// Guards I02, I09.
func TestStrays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, log := logged(t, "a", "b", "c", "d")
		a, b, cn := c.Node("a"), c.Node("b"), c.Node("c")
		sa, sb := start(t, a, peers("b", "c")), start(t, b, peers("a"))
		pb := idle(t, b)
		join(t, sb, b, "g", pb)
		synctest.Wait()
		unchanged := func(what string) {
			t.Helper()
			synctest.Wait()
			wantPeers(t, a, sa, "b synced, c absent")
			same(t, "g after "+what, sa.Members("g"), pb)
			if got := sa.Groups(); !slices.Equal(got, []string{"g"}) {
				t.Fatalf("groups after %s: %v", what, got)
			}
		}

		tell(t, a, sa.PID(), wrapperspb.Int64(1))
		if _, err := proc.AddrOf[proto.Message](sa.PID()).Call[*emptypb.Empty](t.Context(), a, wrapperspb.Int64(1)); !errors.Is(err, proc.ErrType) {
			t.Fatalf("a call of another type: %v", err)
		}
		hello(t, a, sa.PID(), proc.PID{})
		unchanged("a hello from its own node")
		before := relays(a)
		hello(t, b, sa.PID(), proc.PID{Node: "c", Incarnation: sb.PID().Incarnation + 1, ID: 1})
		unchanged("a hello naming another node's scope")
		if after := relays(a); !slices.Equal(before, after) {
			t.Fatalf("a hello naming another node's scope replaced a relay: %v, then %v", before, after)
		}
		tell(t, a, sa.PID(), &groupsv1.Found{Scope: sb.PID().Proto()})
		tell(t, a, sa.PID(), &groupsv1.Lost{Reason: proc.ReasonNoConnection})
		unchanged("a Found and a Lost from no relay")
		tell(t, cn, sa.PID(), &groupsv1.Sync{First: true, Groups: []*groupsv1.Members{{Group: "x", Ids: []uint64{1}}}})
		tell(t, cn, sa.PID(), &groupsv1.Update{Joined: []*groupsv1.Members{{Group: "x", Ids: []uint64{1}}}})
		unchanged("a Sync and an Update from a node that runs no scope, asked again")
		tell(t, b, sa.PID(), &groupsv1.Sync{Groups: []*groupsv1.Members{{Group: "x", Ids: []uint64{1}}}})
		unchanged("a part of a Sync whose start a did not take")
		tell(t, c.Node("d"), sa.PID(), &groupsv1.Update{Joined: []*groupsv1.Members{{Group: "x", Ids: []uint64{1}}}})
		tell(t, a, sa.PID(), &groupsv1.Update{Joined: []*groupsv1.Members{{Group: "x", Ids: []uint64{1}}}})
		unchanged("an Update from a node it never heard of, asked and forgotten, and one from its own")
		tell(t, a, sa.PID(), &groupsv1.MemberEvent{Node: "b", Up: false})
		tell(t, b, sa.PID(), &groupsv1.MemberEvent{Node: "x", Up: true})
		tell(t, b, sa.PID(), &groupsv1.Retry{Node: "b"})
		tell(t, a, sa.PID(), &groupsv1.Unwatch{Group: "g"})
		unchanged("membership news and a retry from strangers, and no watch")
		tell(t, a, sa.PID(), &groupsv1.Retry{})
		tell(t, a, sa.PID(), &groupsv1.Retry{Node: "b", Seq: 7})
		unchanged("retries from its node that no wait sent")
		time.Sleep(time.Second)
		synctest.Wait()
		if strings.Contains(log.String(), "groups membership") || strings.Contains(log.String(), "Membership watch") {
			t.Fatalf("a membership watch, with no Membership:\n%s", log)
		}
		tell(t, a, relays(a)[0], &groupsv1.Update{Joined: []*groupsv1.Members{{Group: "x", Ids: []uint64{1}}}})
		synctest.Wait()
		if got := sb.Groups(); !slices.Equal(got, []string{"g"}) {
			t.Fatalf("b's groups after a stranger wrote to a's relay: %v", got)
		}

		// An Update from b's node, which b's relay did not send, changes
		// nothing.
		tell(t, b, sa.PID(), &groupsv1.Update{Left: []*groupsv1.Members{{Group: "g", Ids: []uint64{pb.ID}}}})
		unchanged("an Update over no relay")

		// A retry of a sequence no wait has, and a write from c, leave the
		// wait: c, which runs a scope now, is asked once the wait is over.
		start(t, cn, groups.Config{})
		tell(t, a, sa.PID(), &groupsv1.Retry{Node: "c"})
		tell(t, cn, sa.PID(), &groupsv1.Update{})
		unchanged("a retry of another sequence, and a write from c")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, c synced")
	})
}

// A scope keeps up with a peer whose relay ends, whose scope says hello
// anew, and whose scope is not the one it watched.
// Guards I01, I03.
func TestReplaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		// b's scope first, so a's first hello finds it: a loss then would
		// double the wait below.
		sb := start(t, b, peers("a"))
		sa := start(t, a, peers("b"))
		pb := idle(t, b)
		join(t, sb, b, "g", pb)
		synctest.Wait()

		// a's relay ends without a word: b is asked again a Retry later.
		exit(t, a, relays(a)[0])
		wantPeers(t, a, sa, "b unreachable")
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		same(t, "g once a's relay is back", sa.Members("g"), pb)

		// A hello from an older scope than the one a's relay reaches changes
		// nothing.
		before := relays(a)
		hello(t, b, sa.PID(), proc.PID{Node: "b", Incarnation: sb.PID().Incarnation})
		synctest.Wait()
		if after := relays(a); !slices.Equal(before, after) {
			t.Fatalf("a stale hello replaced a's relay: %v, then %v", before, after)
		}

		// A hello from a scope a's relay does not reach: a reaches it anew.
		other := idle(t, b)
		hello(t, b, sa.PID(), other)
		synctest.Wait()
		if after := relays(a); len(after) != 1 || slices.Equal(before, after) {
			t.Fatalf("a hello from a newer scope: relays %v, then %v", before, after)
		}
		wantPeers(t, a, sa, "b synced")
		same(t, "g once a reached b anew", sa.Members("g"), pb)

		// A Sync, from a process of b's newer than the relay the last one
		// came over, names a scope that is not the one a's relay watches:
		// when that one goes, a looks again, and finds none.
		sender(t, b)(sa.PID(), &groupsv1.Sync{Scope: other.Proto(), First: true})
		exit(t, b, sb.PID())
		wantPeers(t, a, sa, "b absent")
	})
}

// A hello that comes while the relay to its node is still asking counts
// once that relay is done: b's policy holds a's first hello until then. If
// the hello fails, b has a scope now, and is asked again at once; if it
// finds an older scope than the one that said hello, that one is reached.
// Guards I03.
func TestHelloWhileAsking(t *testing.T) {
	for _, tc := range []struct {
		name   string
		refuse bool
	}{{"refused", true}, {"older scope", false}} {
		refuse := tc.refuse
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gate := make(chan struct{})
				open := sync.OnceFunc(func() { close(gate) })
				defer open() // a failure before the gate opens leaves no link stuck
				var first atomic.Bool
				hold := proctest.WithConfig(func(name string, cfg *proc.Config) {
					if name != "b" {
						return
					}
					cfg.Admit = func(context.Context, proc.NodeID) (proc.Policy, error) {
						return func(op proc.Op, to string) bool {
							if op == proc.OpCall && to == groups.ScopeName(groups.DefaultScope) && first.CompareAndSwap(false, true) {
								<-gate
								return !refuse
							}
							return true
						}, nil
					}
				})
				c := proctest.NewWith(t, []proctest.Option{hold}, "a", "b")
				a, b := c.Node("a"), c.Node("b")
				var sb *groups.Scope
				if !refuse {
					sb = start(t, b, groups.Config{})
				}
				sa := start(t, a, peers("b"))
				pa := idle(t, a)
				join(t, sa, a, "g", pa)
				synctest.Wait()
				begun, asking := time.Now(), relays(a)
				if refuse {
					sb = start(t, b, peers("a"))
				} else {
					// A newer scope than the one a's relay is about to find. Its
					// answer comes back once the gate opens.
					newer := idle(t, b)
					go func() {
						_, _ = proc.AddrOf[proto.Message](sa.PID()).Call[*groupsv1.Hello](t.Context(), b, &groupsv1.Hello{Scope: newer.Proto()})
					}()
				}
				synctest.Wait()
				open()
				synctest.Wait()
				wantPeers(t, a, sa, "b synced")
				same(t, "b's view of g", sb.Members("g"), pa)
				if now := relays(a); len(now) != 1 || slices.Equal(now, asking) {
					t.Fatalf("relays %v, then %v: b not asked again", asking, now)
				}
				if waited := time.Since(begun); waited != 0 {
					t.Fatalf("waited %v: a timeout, not the policy, ended the hello", waited)
				}
			})
		})
	}
}

// The waits of nodes whose relays each wait out their Hello are not
// dropped as over for long, by their own losses or each other's, so they
// grow: here b and c each take 10s a relay, and wait 0.1s, 0.2s, 0.4s,
// 0.8s and 1.6s, so the sixth relay to each starts at 53.1s.
// Guards I03.
func TestSlowHellosBackOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		a := c.Node("a")
		mute(t, c.Node("b"))
		mute(t, c.Node("c"))
		sa := start(t, a, groups.Config{Peers: []string{"b", "c"}, Retry: 100 * time.Millisecond})
		time.Sleep(52 * time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "b unreachable, c unreachable")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "b syncing, c syncing")
	})
}

// mute runs a process on n under the default scope's name that answers
// nothing, so that each Hello to it times out.
func mute(t *testing.T, n *proc.Node) {
	t.Helper()
	if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
		for {
			if _, err := p.Receive(); err != nil {
				return err
			}
		}
	}, proc.WithName(groups.ScopeName(groups.DefaultScope))); err != nil {
		t.Fatal(err)
	}
}

// Membership's news of a newer incarnation of a node replaces a relay that
// waits long on its Hello, and starts the count of losses over: here b's
// relays each take 10s, and the news comes at 25s, as the third asks; the
// next, lost at 35s, waits 0.1s, not 0.4s.
// Guards I03.
func TestHungRelayReplaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		mute(t, b)
		up := selected("b")
		up.Incarnation = b.PID().Incarnation
		mem := &members{up: []proc.Member{up}}
		sa := start(t, a, groups.Config{Membership: mem, Select: takesSelected, Retry: 100 * time.Millisecond})
		time.Sleep(25 * time.Second) // relays at 0, 10.1s and 20.3s
		up.Incarnation++
		mem.emit(up, true)
		time.Sleep(10050 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b unreachable")
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b syncing")
	})
}

// A hello from a newer incarnation of a node than one known starts its
// count of losses over: here d, which runs no scope, says hello as its
// first incarnation, and has been lost eight times in a row when it
// restarts and says hello again at 10s; it starts a scope then, which a
// asks 0.1s later, not 3.2s.
// Guards I03.
func TestHelloStartsCountOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "d")
		a := c.Node("a")
		sa := start(t, a, groups.Config{Peers: []string{"d"}, Retry: 100 * time.Millisecond})
		first := c.Node("d").PID().Incarnation
		hello(t, c.Node("d"), sa.PID(), proc.PID{Node: "d", Incarnation: first, ID: 1})
		time.Sleep(10 * time.Second)
		c.Kill("d")
		c.Restart("d")
		d := c.Node("d")
		hello(t, d, sa.PID(), proc.PID{Node: "d", Incarnation: d.PID().Incarnation, ID: 1})
		synctest.Wait()
		start(t, d, groups.Config{})
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "d synced")
	})
}

// The first incarnation a relay finds is no newer one: the count of losses
// goes on. Here b, which runs no scope, is absent three times, and starts
// one that ends as soon as a's relay finds it, at 7s; a asks again 8s
// later.
// Guards I03.
func TestFirstFoundKeepsCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa := start(t, a, peers("b"))
		time.Sleep(3500 * time.Millisecond) // asked at 0, 1s and 3s
		sb := start(t, b, groups.Config{})
		time.Sleep(3500 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		exit(t, b, sb.PID())
		start(t, b, groups.Config{})
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b absent")
		time.Sleep(7 * time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
	})
}

// A relay that finds a scope of a newer incarnation than one known starts
// the count of losses over: here b's scope ends, b is absent four times,
// restarts at 7.5s with a scope that a's relay finds at 15s, before b's
// own Hello comes, and that scope ends at once; a asks again 1s later, not
// 16s.
// Guards I03.
func TestFoundStartsCountOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "b")
		a := c.Node("a")
		sb := start(t, c.Node("b"), groups.Config{})
		sa := start(t, a, peers("b"))
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		exit(t, c.Node("b"), sb.PID()) // asked at 1s, 3s and 7s
		time.Sleep(7500 * time.Millisecond)
		c.Kill("b")
		c.Restart("b")
		b := c.Node("b")
		sb = start(t, b, groups.Config{})
		hold("b", &groupsv1.Hello{}, 100*time.Millisecond)
		time.Sleep(7600 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		exit(t, b, sb.PID())
		start(t, b, groups.Config{})
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
	})
}

// A hello naming a scope of a newer incarnation than its sender's names
// none: it replaces no relay, and b stays synced.
// Guards I03.
func TestFutureHello(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		start(t, b, groups.Config{})
		sa := start(t, a, peers("b"))
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		before := relays(a)
		hello(t, b, sa.PID(), proc.PID{Node: "b", Incarnation: b.PID().Incarnation + 1, ID: 1})
		synctest.Wait()
		if after := relays(a); !slices.Equal(before, after) {
			t.Fatalf("a hello naming a future scope replaced a relay: %v, then %v", before, after)
		}
		wantPeers(t, a, sa, "b synced")
	})
}

// A hello from an older incarnation of a forgotten node changes nothing,
// though only the node's wait knows the newer: here b restarts, is
// forgotten as its new scope ends, and runs a scope that asks no one.
// Guards I03.
func TestForgottenOlderHello(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		sa := start(t, a, groups.Config{})
		old := start(t, c.Node("b"), peers("a"))
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		c.Kill("b")
		c.Restart("b")
		b := c.Node("b")
		sb := start(t, b, peers("a"))
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		exit(t, b, sb.PID())
		wantPeers(t, a, sa, "")
		start(t, b, groups.Config{}) // asks no one
		hello(t, b, sa.PID(), old.PID())
		synctest.Wait()
		wantPeers(t, a, sa, "")
	})
}

// A node forgotten, then asked again, is known to have the incarnation it
// had: a hello from an older one, while its relay asks, changes nothing.
// Here b's scope ends, and a process that answers nothing takes its name.
// Guards I03.
func TestRevivedOlderHello(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		old := c.Node("b").PID()
		c.Kill("b")
		c.Restart("b")
		b := c.Node("b")
		sa := start(t, a, groups.Config{})
		sb := start(t, b, peers("a"))
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		exit(t, b, sb.PID())
		wantPeers(t, a, sa, "")
		mute(t, b)
		time.Sleep(time.Second)
		tell(t, b, sa.PID(), &groupsv1.Update{}) // asked again, in vain for 10s
		hello(t, b, sa.PID(), proc.PID{Node: "b", Incarnation: old.Incarnation, ID: 1})
		time.Sleep(10100 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b unreachable")
	})
}

// A Retry from a wait since dropped ends no later wait of the node: here b
// is forgotten, its wait dropped as d is lost at 6.3s, and b, asked in vain
// at 7s, waits again; the first wait's Retry, sent then, leaves it waiting.
// Guards I09.
func TestStaleRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "d")
		a, b := c.Node("a"), c.Node("b")
		sa := start(t, a, groups.Config{Peers: []string{"d"}, Retry: 100 * time.Millisecond})
		sb := start(t, b, peers("a"))
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, d absent")
		exit(t, b, sb.PID())
		time.Sleep(7 * time.Second)
		tell(t, b, sa.PID(), &groupsv1.Update{})
		synctest.Wait()
		start(t, b, groups.Config{})
		tell(t, a, sa.PID(), &groupsv1.Retry{Node: "b", Seq: 1})
		tell(t, b, sa.PID(), &groupsv1.Update{})
		synctest.Wait()
		wantPeers(t, a, sa, "b absent, d absent")
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, d absent")
	})
}

// A Retry too long to take 32 times is taken as the longest that can:
// here b runs no scope, and says hello after its first loss; its next wait
// is that long, not none, so a's relays say hello twice in all.
// Guards I03.
func TestLongestRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var hellos atomic.Int32
		hooks := proctest.WithHooks(proc.Hooks{OnSend: func(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
			if _, ok := s.Body.(*groupsv1.Hello); ok && s.FromLabel == groups.RelayLabel && hellos.Add(1) > 2 {
				time.Sleep(time.Hour) // asked again at once: hold the rest
			}
			return md, nil
		}})
		c := proctest.NewWith(t, []proctest.Option{hooks}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa := start(t, a, groups.Config{Peers: []string{"b"}, Retry: time.Duration(math.MaxInt64)})
		synctest.Wait()
		wantPeers(t, a, sa, "b absent")
		hello(t, b, sa.PID(), proc.PID{})
		synctest.Wait()
		if n := hellos.Load(); n != 2 {
			t.Fatalf("a's relays said hello %d times, want 2", n)
		}
		wantPeers(t, a, sa, "b absent")
	})
}

// A node that asked this one, and cannot be reached for long, is forgotten,
// and revived when it says hello again.
// Guards I03.
func TestAskerLostAndRevived(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa, sb := start(t, a, groups.Config{}), start(t, b, peers("a"))
		pb := idle(t, b)
		join(t, sb, b, "g", pb)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		c.Partition("a", "b")
		synctest.Wait()
		wantPeers(t, a, sa, "b unreachable")
		time.Sleep(20 * time.Second) // asked again at 1, 3, 7 and 15s, in vain
		synctest.Wait()
		wantPeers(t, a, sa, "b unreachable")
		time.Sleep(40 * time.Second) // and at 31s: forgotten
		synctest.Wait()
		wantPeers(t, a, sa, "")
		c.Heal("a", "b")
		time.Sleep(time.Minute) // b, which asks a, says hello again
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		same(t, "b's member, back", sa.Members("g"), pb)
	})
}

// A scope that answers its Hello with an error refuses it: that node is
// absent, not unreachable.
// Guards I03.
func TestHelloRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if _, err := b.Spawn(func(p *proc.Process[proto.Message]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				_ = m.Reply(nil, errors.New("not a scope"))
			}
		}, proc.WithName(groups.ScopeName(groups.DefaultScope))); err != nil {
			t.Fatal(err)
		}
		sa := start(t, a, peers("b"))
		synctest.Wait()
		wantPeers(t, a, sa, "b absent")
	})
}

// An Update from a node whose Sync has not come yet changes nothing.
// Guards I02.
func TestUpdateBeforeSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if _, err := b.Spawn(func(p *proc.Process[proto.Message]) error { // takes a's hello, and never answers
			<-p.Context().Done()
			return nil
		}, proc.WithName(groups.ScopeName(groups.DefaultScope))); err != nil {
			t.Fatal(err)
		}
		sa := start(t, a, peers("b"))
		synctest.Wait()
		tell(t, b, sa.PID(), &groupsv1.Update{Joined: []*groupsv1.Members{{Group: "x", Ids: []uint64{1}}}})
		synctest.Wait()
		wantPeers(t, a, sa, "b syncing")
		if got := sa.Groups(); len(got) != 0 {
			t.Fatalf("groups after an Update before a Sync: %v", got)
		}
	})
}

// A Hello and a Sync of an incarnation older than one the node is known to
// have change nothing: here Membership says b is newer than it is.
// Guards I02.
func TestOlderIncarnation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		newer := selected("b")
		newer.Incarnation = b.PID().Incarnation + 1
		// b's scope first, its first hello done (no scope on a), so b's next
		// hello comes once a knows of the newer incarnation.
		sb := start(t, b, peers("a"))
		synctest.Wait()
		sa := start(t, a, groups.Config{Membership: &members{up: []proc.Member{newer}}})
		join(t, sb, b, "g", idle(t, b))
		synctest.Wait()
		wantPeers(t, a, sa, "b syncing")
		if got := sa.Members("g"); len(got) != 0 {
			t.Fatalf("members of an older incarnation: %v", got)
		}
	})
}

// holding makes a cluster of names, and hold, which has the next message of
// kind that a relay on node sends wait d before it goes, so that it comes
// after what follows it. The test ends once every hold begun has, and
// drops the rest, so that none blocks the cluster's stop.
func holding(t *testing.T, names ...string) (*proctest.Cluster, func(node string, kind proto.Message, d time.Duration)) {
	var mu sync.Mutex
	holds := map[string]time.Duration{}
	var last time.Time // when the last hold begun ends
	key := func(node string, kind proto.Message) string { return node + " " + string(proto.MessageName(kind)) }
	c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(proc.Hooks{OnSend: func(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
		if s.FromLabel != groups.RelayLabel {
			return md, nil
		}
		mu.Lock()
		d, ok := holds[key(s.From.Node, s.Body)]
		delete(holds, key(s.From.Node, s.Body))
		if end := time.Now().Add(d); end.After(last) {
			last = end
		}
		mu.Unlock()
		if ok {
			time.Sleep(d)
		}
		return md, nil
	}})}, names...)
	t.Cleanup(func() {
		mu.Lock()
		clear(holds)
		end := last
		mu.Unlock()
		time.Sleep(time.Until(end))
	})
	return c, func(node string, kind proto.Message, d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		holds[key(node, kind)] = d
	}
}

// An Update a scope sent before it ended, which comes after its successor's
// Sync, changes nothing: the successor does not know its member.
// Guards I02.
func TestUpdateOfAnEndedScope(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		sa, sc := start(t, a, peers("c")), start(t, cn, peers("a"))
		synctest.Wait()
		pc := idle(t, cn)
		hold("c", &groupsv1.Update{}, time.Minute)
		join(t, sc, cn, "g", pc)
		exit(t, cn, sc.PID())
		start(t, cn, peers("a"))
		synctest.Wait()
		wantPeers(t, a, sa, "c synced")
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := sa.Members("g"); len(got) != 0 {
			t.Fatalf("a lists %v, a member of c's ended scope", got)
		}
	})
}

// A Sync over a relay older than the one the last Sync came over changes
// nothing: here the relay of c's ended scope.
// Guards I02.
func TestSyncOfAnEndedScope(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		sc := start(t, cn, groups.Config{})
		join(t, sc, cn, "g", idle(t, cn))
		hold("c", &groupsv1.Sync{}, time.Minute)
		sa := start(t, a, peers("c"))
		synctest.Wait()
		exit(t, cn, sc.PID())
		start(t, cn, peers("a"))
		synctest.Wait()
		wantPeers(t, a, sa, "c synced")
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := sa.Members("g"); len(got) != 0 {
			t.Fatalf("a lists %v, the members c's ended scope synced", got)
		}
		wantPeers(t, a, sa, "c synced")
	})
}

// A Sync's parts count over the relay its first came over, and a first
// over a relay older than that one's changes nothing; a whole Sync replaces
// what the last said: here processes of b's newer than its relay to a send
// them.
// Guards I02.
func TestSyncPartsOverOneRelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sb := start(t, b, groups.Config{})
		pb := idle(t, b)
		join(t, sb, b, "g", pb)
		sa := start(t, a, peers("b"))
		synctest.Wait()
		same(t, "g from b's relay", sa.Members("g"), pb)
		older, newer := sender(t, b), sender(t, b)
		x, y := idle(t, b), idle(t, b)
		part := func(first, more bool, pid proc.PID) *groupsv1.Sync {
			return &groupsv1.Sync{Scope: sb.PID().Proto(), First: first, More: more, Groups: []*groupsv1.Members{{Group: "g", Ids: []uint64{pid.ID}}}}
		}
		newer(sa.PID(), part(true, true, pb))
		older(sa.PID(), part(true, true, x))  // a first over an older relay
		older(sa.PID(), part(false, true, x)) // a part over another relay
		newer(sa.PID(), part(false, false, y))
		same(t, "g from the newer's Sync", sa.Members("g"), pb, y)
		newer(sa.PID(), &groupsv1.Sync{Scope: sb.PID().Proto(), First: true, Groups: []*groupsv1.Members{{Group: "g", Ids: []uint64{x.ID, y.ID}}}})
		same(t, "g from a whole Sync that joins x and drops pb", sa.Members("g"), x, y)
	})
}

// A node lost takes with it the members its Updates added since its Sync.
// Guards I03.
func TestLostWithWhatItsUpdatesAdded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa, sb := start(t, a, peers("b")), start(t, b, peers("a"))
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		p := idle(t, b)
		join(t, sb, b, "g", p)
		synctest.Wait()
		same(t, "g, p in it", sa.Members("g"), p)
		c.Partition("a", "b")
		synctest.Wait()
		same(t, "g, b lost", sa.Members("g"))
	})
}

// A hello from a node that waits to be asked again ends the wait, whatever
// scope it names: here one of another node's, which names none of b's.
// Guards I03.
func TestHelloEndsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sb := start(t, b, groups.Config{})
		sa := start(t, a, groups.Config{Peers: []string{"b"}, Retry: time.Hour})
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		exit(t, b, sb.PID())
		wantPeers(t, a, sa, "b absent")
		start(t, b, groups.Config{})
		hello(t, b, sa.PID(), proc.PID{Node: "c", Incarnation: 1, ID: 1})
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
	})
}

// A hello during a node's wait asks it at once, and a loss then counts as
// the next in a row: here b runs no scope when it says hello, 0.5s into
// its 1s wait, and starts one at 0.6s, which a asks 2s after its loss.
// Guards I03.
func TestHelloKeepsCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa := start(t, a, peers("b"))
		synctest.Wait()
		wantPeers(t, a, sa, "b absent")
		time.Sleep(500 * time.Millisecond)
		hello(t, b, sa.PID(), proc.PID{})
		synctest.Wait()
		time.Sleep(100 * time.Millisecond)
		start(t, b, groups.Config{})
		time.Sleep(1400 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b absent")
		time.Sleep(600 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
	})
}

// A node lost before its relay lasted as long as the wait before it waits
// twice as long: here b's scope ends as soon as a's relay finds it.
// Guards I03.
func TestShortRelays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sb := start(t, b, groups.Config{})
		sa := start(t, a, peers("b"))
		synctest.Wait()
		exit(t, b, sb.PID()) // asked again in 1s
		sb = start(t, b, groups.Config{})
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		exit(t, b, sb.PID()) // its relay lasted no time: asked again in 2s
		start(t, b, groups.Config{})
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b absent")
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
	})
}

// A node that is only answered, and forgotten when its scope ended, is
// asked again when it writes once its wait is over, by an Update or a
// Sync.
// Guards I03.
func TestForgottenWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa := start(t, a, groups.Config{})
		sb := start(t, b, peers("a"))
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
		for i, write := range []proto.Message{&groupsv1.Update{}, &groupsv1.Sync{First: true}} {
			exit(t, b, sb.PID())
			wantPeers(t, a, sa, "")
			sb = start(t, b, groups.Config{}) // asks no one
			time.Sleep(time.Duration(2<<i) * time.Second)
			synctest.Wait()
			wantPeers(t, a, sa, "")
			tell(t, b, sa.PID(), write)
			synctest.Wait()
			wantPeers(t, a, sa, "b synced")
		}
	})
}

// A forgotten node's wait outlasts another node's loss: here b, only
// answered, is forgotten as its scope ends at 0.5s, to wait until 1.5s; d,
// which runs no scope, is lost again at 1s; b writes at 1.1s, and is asked
// once its wait is over.
// Guards I03.
func TestForgottenWaitOutlastsOtherLosses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "d")
		a, b := c.Node("a"), c.Node("b")
		sa := start(t, a, peers("d"))
		sb := start(t, b, peers("a"))
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, d absent")
		time.Sleep(500 * time.Millisecond)
		exit(t, b, sb.PID())
		wantPeers(t, a, sa, "d absent")
		start(t, b, groups.Config{}) // asks no one
		time.Sleep(600 * time.Millisecond)
		tell(t, b, sa.PID(), &groupsv1.Update{})
		synctest.Wait()
		wantPeers(t, a, sa, "b absent, d absent")
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, d absent")
	})
}

// A node asked again only once its wait has been over for 32 times Retry
// starts its count of losses over. Here d, which runs no scope, writes, and
// a asks it in vain, each time once its wait is over.
// Guards I03.
func TestWaitsDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "d")
		a, d := c.Node("a"), c.Node("d")
		sa := start(t, a, groups.Config{})
		write := func() {
			t.Helper()
			tell(t, d, sa.PID(), &groupsv1.Update{})
			synctest.Wait()
		}
		for _, wait := range []time.Duration{1, 2, 4} {
			write()
			wantPeers(t, a, sa, "")
			time.Sleep(wait * time.Second)
		}
		time.Sleep(40 * time.Second)
		write() // asked in vain again: 1s, not 8s, before a write counts
		start(t, d, groups.Config{})
		time.Sleep(1500 * time.Millisecond)
		write()
		wantPeers(t, a, sa, "d synced")
	})
}

// A relay that watched an older scope than the one whose Sync counted last
// is followed at once by another: here that Sync came from a process of
// c's, and c's scope ends and comes back while the relay's word of the end
// is held.
// Guards I03.
func TestLostOfAnOlderScope(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		sc := start(t, cn, groups.Config{})
		sa := start(t, a, peers("c"))
		synctest.Wait()
		other := idle(t, cn)
		sender(t, cn)(sa.PID(), &groupsv1.Sync{Scope: other.Proto(), First: true})
		hold("a", &groupsv1.Lost{}, time.Minute)
		exit(t, cn, sc.PID())
		start(t, cn, groups.Config{})
		time.Sleep(time.Minute)
		synctest.Wait()
		wantPeers(t, a, sa, "c synced")
	})
}

// A relay that watched a newer scope than the one whose Sync counted last,
// which ended before its own Sync came, is a loss as any: the members are
// dropped, and the node asked again a Retry later. Here c's next scope
// says hello, so a's relay is replaced, and ends while its Sync, and word
// of its end, are held, as a third scope starts.
// Guards I03.
func TestLostOfANewerScope(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		sc := start(t, cn, groups.Config{})
		join(t, sc, cn, "g", idle(t, cn))
		sa := start(t, a, peers("c"))
		synctest.Wait()
		hold("a", &groupsv1.Lost{}, time.Minute)
		hold("c", &groupsv1.Sync{}, 5*time.Minute)
		exit(t, cn, sc.PID())
		next := start(t, cn, peers("a"))
		synctest.Wait()
		wantPeers(t, a, sa, "c synced")
		hold("a", &groupsv1.Lost{}, 30*time.Second)
		exit(t, cn, next.PID())
		start(t, cn, groups.Config{})
		time.Sleep(30 * time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "c absent")
		if got := sa.Members("g"); len(got) != 0 {
			t.Fatalf("a lists %v, a member of c's first scope", got)
		}
		time.Sleep(5 * time.Minute) // a asks c again, and finds its third scope
		synctest.Wait()
		wantPeers(t, a, sa, "c synced")
	})
}

// A relay whose scope ends before a Sync of that scope counted has the node
// dropped and asked again a Retry later, as any loss, and the incarnation
// the relay found is the one the node is known to have: Membership's news
// of an older one changes nothing. Here c's hello to a is held, so that
// none of c's Syncs comes, and a's relay's word of the end too, while c's
// scope comes back.
// Guards I03, I07.
func TestLostBeforeSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		mem := &members{}
		hold("c", &groupsv1.Hello{}, 2*time.Minute)
		sc := start(t, cn, groups.Config{})
		sa := start(t, a, groups.Config{Peers: []string{"c"}, Membership: mem, Select: takesSelected, Retry: time.Hour})
		synctest.Wait()
		wantPeers(t, a, sa, "c syncing")
		hold("a", &groupsv1.Lost{}, time.Minute)
		exit(t, cn, sc.PID())
		start(t, cn, groups.Config{})
		time.Sleep(time.Minute)
		synctest.Wait()
		wantPeers(t, a, sa, "c absent")
		older := selected("c")
		older.Incarnation = cn.PID().Incarnation - 1
		mem.emit(older, true)
		synctest.Wait()
		wantPeers(t, a, sa, "c absent")
	})
}

// A relay replaced is not heard: here a's first relay to c, replaced when
// c's next scope said hello, tells of the end of the scope it watched
// after that, and the next scope's Sync comes later still.
// Guards I03.
func TestReplacedRelayUnheard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		sc := start(t, cn, groups.Config{})
		join(t, sc, cn, "g", idle(t, cn))
		sa := start(t, a, peers("c"))
		synctest.Wait()
		hold("a", &groupsv1.Lost{}, time.Minute)
		hold("c", &groupsv1.Sync{}, 2*time.Minute)
		exit(t, cn, sc.PID())
		start(t, cn, peers("a"))
		time.Sleep(time.Minute)
		synctest.Wait()
		wantPeers(t, a, sa, "c synced")
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := sa.Members("g"); len(got) != 0 {
			t.Fatalf("a lists %v, a member of c's ended scope", got)
		}
		wantPeers(t, a, sa, "c synced")
	})
}

// A process of b's other than its relay may send as b's scope: once a
// Sync of its counted, b's relay is fenced out, and a part or an Update it
// sends after a dropped b counts for nothing until a Sync starts again.
// Guards I02.
func TestStrayWritesAfterDrop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sb := start(t, b, groups.Config{})
		sa := start(t, a, peers("b"))
		synctest.Wait()
		send := sender(t, b)
		send(sa.PID(), &groupsv1.Sync{Scope: sb.PID().Proto(), First: true})
		send(sa.PID(), &groupsv1.Sync{Scope: sb.PID().Proto(), First: true, More: true})
		exit(t, a, relays(a)[0]) // a drops b, and asks it again a second later
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "b syncing")
		x := []*groupsv1.Members{{Group: "x", Ids: []uint64{1}}}
		send(sa.PID(), &groupsv1.Sync{Groups: x})
		send(sa.PID(), &groupsv1.Update{Joined: x})
		wantPeers(t, a, sa, "b syncing")
		if got := sa.Groups(); len(got) != 0 {
			t.Fatalf("groups %v", got)
		}
	})
}

// A node whose scope does not answer the hello in time cannot be reached:
// here b's scope takes it 11s after it came.
// Guards I03.
func TestHelloTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var once atomic.Bool
		hooks := proctest.WithHooks(proc.Hooks{OnReceive: func(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
			if _, ok := r.Body.(*groupsv1.Hello); ok && r.Label == groups.Label && once.CompareAndSwap(false, true) {
				time.Sleep(11 * time.Second)
			}
			return md, nil
		}})
		c := proctest.NewWith(t, []proctest.Option{hooks}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		start(t, b, groups.Config{})
		sa := start(t, a, peers("b"))
		time.Sleep(10500 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, sa, "b unreachable")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced")
	})
}
