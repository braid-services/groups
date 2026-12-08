package groups_test

import (
	"context"
	"errors"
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
func TestRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		sa := start(t, a, peers("b"))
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

		// A retry of another sequence than its wait's leaves the wait: c,
		// which runs a scope now, is asked once the wait is over.
		start(t, cn, groups.Config{})
		tell(t, a, sa.PID(), &groupsv1.Retry{Node: "c", Seq: 7})
		unchanged("a retry of another sequence")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		wantPeers(t, a, sa, "b synced, c synced")
	})
}

// A scope keeps up with a peer whose relay ends, whose scope says hello
// anew, and whose scope is not the one it watched.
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

// A node that asked this one, and cannot be reached for long, is forgotten,
// and revived when it says hello again.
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
		time.Sleep(time.Minute) // asked again at 1, 3, 7, 15 and 31s, in vain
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

// held makes a cluster whose relays on node c hold the first message of a
// kind they send, long, so that it comes after what a newer scope sends.
func held(t *testing.T, kind proto.Message) (*proctest.Cluster, *atomic.Bool) {
	var hold atomic.Bool
	c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(proc.Hooks{OnSend: func(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
		if s.FromLabel == groups.RelayLabel && s.From.Node == "c" && proto.MessageName(s.Body) == proto.MessageName(kind) && hold.CompareAndSwap(true, false) {
			time.Sleep(time.Minute)
		}
		return md, nil
	}})}, "a", "c")
	return c, &hold
}

// An Update a scope sent before it ended, which comes after its successor's
// Sync, changes nothing: the successor does not know its member.
func TestUpdateOfAnEndedScope(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := held(t, &groupsv1.Update{})
		a, cn := c.Node("a"), c.Node("c")
		sa, sc := start(t, a, peers("c")), start(t, cn, peers("a"))
		synctest.Wait()
		pc := idle(t, cn)
		hold.Store(true)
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
func TestSyncOfAnEndedScope(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := held(t, &groupsv1.Sync{})
		a, cn := c.Node("a"), c.Node("c")
		sc := start(t, cn, groups.Config{})
		join(t, sc, cn, "g", idle(t, cn))
		hold.Store(true)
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
// over a relay older than that one's changes nothing: here processes of b's
// newer than its relay to a send them.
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
	})
}
