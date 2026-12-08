package groups_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/groups"
	groupsv1 "braid.services/groups/proto/braid/groups/v1"
)

// A watcher hears of every join and leave of the group it watches, on any
// node, until it cancels or exits.
func TestWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa, sb := start(t, a, peers("b")), start(t, b, peers("a"))
		p1, p2 := idle(t, a), idle(t, b)
		join(t, sb, b, "g", p2)
		synctest.Wait()
		w := watch(t, b, sb)
		v := w.start(t, b, "g")
		same(t, "the members when the watch began", v.Members, p2)
		if v.From != sb.PID() || v.Group != "g" {
			t.Fatalf("watch %+v", v)
		}
		w.start(t, b, "g") // a second watch: still one change each
		w.start(t, b, "h")

		join(t, sa, a, "g", p1)
		wantChange(t, w.next(t), "g", []proc.PID{p1}, nil)
		w.none(t)
		w.stop(t, b, "g") // the first watch goes on
		join(t, sa, a, "g2", p1)
		w.none(t)
		join(t, sa, a, "other", p1) // a group it does not watch
		w.none(t)
		exit(t, a, p1) // in g, and in groups it does not watch
		wantChange(t, w.next(t), "g", nil, []proc.PID{p1})
		w.none(t)
		w.stop(t, b, "g")
		leave(t, sb, b, "g", p2)
		w.none(t)
		join(t, sb, b, "h", p2)
		wantChange(t, w.next(t), "h", []proc.PID{p2}, nil)

		// A watcher that exits is forgotten.
		if got := inspect(t, b, sb)["watchers"]; got != "1" {
			t.Fatalf("watchers %s", got)
		}
		exit(t, b, w.pid)
		if got := inspect(t, b, sb)["watchers"]; got != "0" {
			t.Fatalf("watchers once it exited: %s", got)
		}

		// The scope's end ends the watch.
		w = watch(t, b, sb)
		w.start(t, b, "g")
		w.stop(t, b, "g")
		w.start(t, b, "g")
		exit(t, b, sb.PID())
		if c := w.next(t); c.GetGroup() != "down" {
			t.Fatalf("after the scope's end: %v", c)
		}
		if got := sb.Members("h"); len(got) != 0 {
			t.Fatalf("an ended scope's members: %v", got)
		}
	})
}

// Watch refuses a process that cannot take the changes, a group with no
// name, and a process of another node; a watch whose ctx ends is taken back.
func TestWatchRefusals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa := start(t, a, groups.Config{})
		errs := make(chan error, 4)
		if _, err := a.Spawn(func(p *proc.Process[*wrapperspb.StringValue]) error {
			_, err := sa.Watch(t.Context(), p, "g")
			errs <- err
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := <-errs; !errors.Is(err, proc.ErrType) {
			t.Errorf("a process of StringValue: %v", err)
		}
		try := func(n *proc.Node, ctx context.Context, group string) error {
			if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
				_, err := sa.Watch(ctx, p, group)
				errs <- err
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			return <-errs
		}
		if err := try(a, t.Context(), ""); !errors.Is(err, groups.ErrGroup) {
			t.Errorf("no group: %v", err)
		}
		if err := try(b, t.Context(), "g"); !errors.Is(err, groups.ErrNotLocal) {
			t.Errorf("another node's process: %v", err)
		}
		done, cancel := context.WithCancel(t.Context())
		cancel()
		if err := try(a, done, "g"); !errors.Is(err, context.Canceled) {
			t.Errorf("a done ctx: %v", err)
		}
		synctest.Wait()
		if got := inspect(t, a, sa)["watchers"]; got != "0" {
			t.Fatalf("watchers %s", got)
		}

		// A Watch that fails takes back only itself.
		changed := make(chan *groupsv1.Changed, 1)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			if _, err := sa.Watch(t.Context(), p, "g"); err != nil {
				return err
			}
			_, err := sa.Watch(done, p, "g")
			errs <- err
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				if c, ok := m.Body.(*groupsv1.Changed); ok {
					changed <- c
				}
			}
		}); err != nil {
			t.Fatal(err)
		}
		if err := <-errs; !errors.Is(err, context.Canceled) {
			t.Fatalf("a second Watch with a done ctx: %v", err)
		}
		synctest.Wait()
		p := idle(t, a)
		join(t, sa, a, "g", p)
		synctest.Wait()
		select {
		case c := <-changed:
			wantChange(t, c, "g", []proc.PID{p}, nil)
		default:
			t.Fatal("the first watch ended with the second")
		}
	})
}
