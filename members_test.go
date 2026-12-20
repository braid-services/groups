package groups_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/groups"
)

// A member joins on its node, and every node of the scope lists it, in
// order, until it leaves or exits.
// Guards I01.
func TestMembersAcrossNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa, sb := start(t, a, peers("a", "b")), start(t, b, peers("a")) // a skips itself
		p1, p2, p3 := idle(t, a), idle(t, b), idle(t, b)
		join(t, sa, a, "g", p1, p1) // once
		same(t, "a's own join, at once", sa.Members("g"), p1)
		join(t, sb, b, "g", p3)
		join(t, sb, b, "g", p3, p2) // p3 again, and p2
		join(t, sb, b, "h", p2)
		synctest.Wait()
		for _, sc := range []*groups.Scope{sa, sb} {
			same(t, "g", sc.Members("g"), p1, p2, p3)
			if got := sc.Groups(); !slices.Equal(got, []string{"g", "h"}) {
				t.Fatalf("groups %v", got)
			}
		}
		same(t, "a's", sa.Local("g"), p1)
		same(t, "b's", sb.Local("g"), p2, p3)
		wantPeers(t, a, sa, "b synced")

		leave(t, sb, b, "g", p2)
		leave(t, sb, b, "g", p2) // not in it any more
		synctest.Wait()
		same(t, "g after p2 left it", sa.Members("g"), p1, p3)
		same(t, "h, which p2 is still in", sa.Members("h"), p2)
		leave(t, sb, b, "h", p2)
		exit(t, a, p1)
		exit(t, b, p3)
		for _, sc := range []*groups.Scope{sa, sb} {
			if got := sc.Groups(); len(got) != 0 {
				t.Fatalf("groups once every member left: %v", got)
			}
		}
		if got := sb.PID(); got.Node != "b" {
			t.Fatalf("b's scope is %v", got)
		}
	})
}

// Groups lists them in order, however many there are.
func TestGroupsInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		sa := start(t, a, groups.Config{})
		p := idle(t, a)
		var want []string
		for i := range 32 {
			want = append(want, fmt.Sprintf("g%02d", i))
			join(t, sa, a, want[i], p)
		}
		if got := sa.Groups(); !slices.Equal(got, want) {
			t.Fatalf("groups %v, want %v", got, want)
		}
	})
}

// Each read sees a whole change, even while the scope is writing it.
// Guards I01.
func TestConcurrentReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		sc := start(t, a, groups.Config{})
		p, q := idle(t, a), idle(t, a)
		join(t, sc, a, "g", q, p)
		go func() {
			if got := sc.Members("g"); len(got) != 0 && !slices.Equal(got, []proc.PID{p, q}) {
				t.Errorf("members during Leave: %v", got)
			}
			if got := sc.Groups(); len(got) != 0 && !slices.Equal(got, []string{"g"}) {
				t.Errorf("groups during Leave: %v", got)
			}
		}()
		leave(t, sc, a, "g", q, p)
		synctest.Wait()
		same(t, "after Leave", sc.Members("g"))
	})
}

// Join and Leave take processes of the scope's node that run, in groups
// with names, and a scope starts with no empty name in Peers.
// Guards I04, I07.
func TestRefusals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa := start(t, a, groups.Config{})
		pa, pb := idle(t, a), idle(t, b)
		gone := idle(t, a)
		exit(t, a, gone)
		for _, tc := range []struct {
			name  string
			err   error
			group string
			pid   proc.PID
		}{
			{"no name", groups.ErrGroup, "", pa},
			{"a long name", groups.ErrGroup, strings.Repeat("x", 1025), pa},
			{"not UTF-8", groups.ErrGroup, "\xff", pa},
			{"another node's", groups.ErrNotLocal, "g", pb},
			{"another node's, as this incarnation", groups.ErrNotLocal, "g", proc.PID{Node: "b", Incarnation: pa.Incarnation, ID: pa.ID}},
			{"one that exited", proc.ErrNoProc, "g", gone},
		} {
			if err := sa.Join(t.Context(), a, tc.group, tc.pid); !errors.Is(err, tc.err) {
				t.Errorf("Join of %s: %v, want %v", tc.name, err, tc.err)
			}
		}
		if err := sa.Join(t.Context(), a, strings.Repeat("x", 1024), pa); err != nil {
			t.Errorf("Join of a name of 1 KiB: %v", err)
		}
		leave(t, sa, a, strings.Repeat("x", 1024), pa)
		if err := sa.Leave(t.Context(), a, "", pa); !errors.Is(err, groups.ErrGroup) {
			t.Errorf("Leave of no group: %v", err)
		}
		for _, pid := range []proc.PID{pb, {Node: "b", Incarnation: pa.Incarnation, ID: pa.ID}} {
			if err := sa.Leave(t.Context(), a, "g", pid); !errors.Is(err, groups.ErrNotLocal) {
				t.Errorf("Leave of another node's %v: %v", pid, err)
			}
		}
		if got := sa.Groups(); len(got) != 0 {
			t.Fatalf("groups after refusals: %v", got)
		}
		if _, err := groups.Start(a, groups.Config{}); !errors.Is(err, proc.ErrNameTaken) {
			t.Errorf("a second scope of one name on a node: %v", err)
		}
		if _, err := groups.Start(a, groups.Config{Scope: "other", Peers: []string{"b", ""}}); err == nil || !strings.Contains(err.Error(), "empty name in Peers") {
			t.Errorf("a scope with an empty name in Peers: %v", err)
		}
		start(t, a, groups.Config{Scope: "other"}) // its name is free
	})
}

// A long list of members goes in several Syncs.
// Guards I01.
func TestSyncInParts(t *testing.T) {
	defer groups.SetSyncBudget(64)()
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa := start(t, a, groups.Config{})
		var want []proc.PID
		for range 20 {
			want = append(want, idle(t, a))
		}
		join(t, sa, a, "g", want...)
		join(t, sa, a, "h", want[:3]...)
		sb := start(t, b, peers("a"))
		synctest.Wait()
		same(t, "g", sb.Members("g"), want...)
		same(t, "h", sb.Members("h"), want[:3]...)
	})
}

// A Sync and an Update too large for one message go in parts that any link
// takes: here 100 groups of names of 1000 bytes, over links that take at
// most 64 KiB, the least a node may set.
// Guards I01.
func TestPartsFitALink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(_ string, cfg *proc.Config) {
			cfg.MaxMessageSize = 64 << 10
		})}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa := start(t, a, groups.Config{})
		p := idle(t, a)
		name := func(i int) string { return fmt.Sprintf("%04d", i) + strings.Repeat("x", 996) }
		for i := range 100 {
			join(t, sa, a, name(i), p)
		}
		sb := start(t, b, peers("a"))
		synctest.Wait()
		if got := len(sb.Groups()); got != 100 {
			t.Fatalf("b has %d groups of a's Sync, want 100", got)
		}
		q := idle(t, a)
		for i := range 100 {
			join(t, sa, a, name(i), q)
		}
		synctest.Wait()
		same(t, "the last group, after a's Updates", sb.Members(name(99)), p, q)
		exit(t, a, q) // in 100 groups: one Update, in parts
		synctest.Wait()
		for i := range 100 {
			same(t, name(i)[:4], sb.Members(name(i)), p)
		}
	})
}

// A Join of many processes goes to the other nodes in parts.
// Guards I01.
func TestUpdateInParts(t *testing.T) {
	defer groups.SetSyncBudget(64)()
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa, sb := start(t, a, peers("b")), start(t, b, peers("a"))
		synctest.Wait()
		var want []proc.PID
		for range 20 {
			want = append(want, idle(t, a))
		}
		join(t, sa, a, "g", want...)
		join(t, sa, a, "h", want[:2]...)
		synctest.Wait()
		same(t, "g", sb.Members("g"), want...)
		exit(t, a, want[0]) // in two groups: one Update
		same(t, "h", sb.Members("h"), want[1])
		same(t, "g", sb.Members("g"), want[1:]...)
	})
}
