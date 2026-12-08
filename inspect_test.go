package groups_test

import (
	"testing"
	"testing/synctest"

	"braid.services/proc/proctest"
)

// A scope is inspected with its counts, and each peer's state.
// Guards I10.
func TestInspect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		a, b := c.Node("a"), c.Node("b")
		sa, sb := start(t, a, peers("b", "c")), start(t, b, peers("a"))
		p1, p2, p3 := idle(t, a), idle(t, b), idle(t, b)
		join(t, sa, a, "room:1", p1)
		join(t, sb, b, "room:1", p2, p3)
		join(t, sb, b, "room:2", p2)
		join(t, sb, b, "worker", p3)
		w := watch(t, a, sa)
		w.start(t, a, "worker")
		synctest.Wait()
		info := inspect(t, a, sa)
		want := map[string]string{
			"scope": "default", "groups": "3", "members": "5", "local": "1", "watchers": "1",
			"peers": "2", "peers synced": "1", "peers absent": "1", "peer b": "synced", "peer c": "absent",
		}
		for k, v := range want {
			if info[k] != v {
				t.Errorf("inspect %s = %q, want %q", k, info[k], v)
			}
		}
		if len(info) != len(want) {
			t.Errorf("inspect %v, want only %v", info, want)
		}
	})
}
