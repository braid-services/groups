package groups_test

import (
	"testing"
	"testing/synctest"
	"time"

	"braid.services/proc"
	"braid.services/proc/proctest"
)

// Three nodes: members joined on two are listed on the third, which drops
// a node's members while it is cut off and lists them again once it is
// back, syncs again with a scope that restarts, and tells its watcher of
// each.
// Guards I01, I03.
func TestThreeNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		a, b, cn := c.Node("a"), c.Node("b"), c.Node("c")
		sa, sb, sc := start(t, a, peers("b", "c")), start(t, b, peers("a", "c")), start(t, cn, peers("a", "b"))
		pa, pb := idle(t, a), idle(t, b)
		join(t, sa, a, "g", pa)
		join(t, sb, b, "g", pb)
		synctest.Wait()
		same(t, "c's g", sc.Members("g"), pa, pb)
		w := watch(t, cn, sc)
		same(t, "the watch's start", w.start(t, cn, "g").Members, pa, pb)

		c.Partition("a", "c")
		wantChange(t, w.next(t), "g", nil, []proc.PID{pa})
		same(t, "c's g, a cut off", sc.Members("g"), pb)
		same(t, "b's g, which still reaches both", sb.Members("g"), pa, pb)
		c.Heal("a", "c")
		time.Sleep(time.Second)
		wantChange(t, w.next(t), "g", []proc.PID{pa}, nil)
		same(t, "c's g, a back", sc.Members("g"), pa, pb)

		exit(t, b, pb)
		wantChange(t, w.next(t), "g", nil, []proc.PID{pb})

		exit(t, a, sa.PID())
		wantChange(t, w.next(t), "g", nil, []proc.PID{pa})
		sa = start(t, a, peers("b", "c"))
		join(t, sa, a, "g", pa)
		wantChange(t, w.next(t), "g", []proc.PID{pa}, nil)
		same(t, "c's g, a's scope restarted", sc.Members("g"), pa)
		w.none(t)
	})
}
