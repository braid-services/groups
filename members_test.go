package groups_test

import (
	"errors"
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
func TestMembersAcrossNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa, sb := start(t, a, peers("b")), start(t, b, peers("a"))
		p1, p2, p3 := idle(t, a), idle(t, b), idle(t, b)
		join(t, sa, a, "g", p1, p1) // once
		same(t, "a's own join, at once", sa.Members("g"), p1)
		join(t, sb, b, "g", p3, p2)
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

// Join and Leave take processes of the scope's node that run, in groups
// with names.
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
		if err := sa.Leave(t.Context(), a, "g", pb); !errors.Is(err, groups.ErrNotLocal) {
			t.Errorf("Leave of another node's: %v", err)
		}
		if got := sa.Groups(); len(got) != 0 {
			t.Fatalf("groups after refusals: %v", got)
		}
		if _, err := groups.Start(a, groups.Config{}); !errors.Is(err, proc.ErrNameTaken) {
			t.Errorf("a second scope of one name on a node: %v", err)
		}
	})
}

// A long list of members goes in several Syncs.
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

// A Join of many processes goes to the other nodes in parts.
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
