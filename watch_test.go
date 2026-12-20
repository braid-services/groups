package groups_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/groups"
	groupsv1 "braid.services/groups/proto/braid/groups/v1"
)

// A watcher hears of every join and leave of the group it watches, on any
// node, until it cancels or exits.
// Guards I01, I05, I06.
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
		join(t, sa, a, "g", p1)          // in it already
		leave(t, sa, a, "h", p1)         // not in it
		leave(t, sa, a, "g", idle(t, a)) // in no group
		join(t, sb, b, "g", p2)          // on the watcher's node, in it already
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
		w.none(t) // the watch cancelled ends with no Down
		if got := sb.Members("h"); len(got) != 0 {
			t.Fatalf("an ended scope's members: %v", got)
		}
	})
}

// A Sync that replaces the last tells a watcher of each group once.
// Guards I05.
func TestSyncTellsEachChangeOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sb := start(t, b, groups.Config{})
		sa := start(t, a, peers("b"))
		synctest.Wait()
		w := watch(t, a, sa)
		w.start(t, a, "g")
		w.start(t, a, "h")
		send := sender(t, b) // as b's relay to a: newer than it, so it is heard
		x, y := idle(t, b), idle(t, b)
		sync := func(pid proc.PID) {
			ids := []uint64{pid.ID}
			send(sa.PID(), &groupsv1.Sync{Scope: sb.PID().Proto(), First: true, Groups: []*groupsv1.Members{{Group: "g", Ids: ids}, {Group: "h", Ids: ids}}})
		}
		sync(x)
		wantChange(t, w.next(t), "g", []proc.PID{x}, nil)
		wantChange(t, w.next(t), "h", []proc.PID{x}, nil)
		sync(y)
		wantChange(t, w.next(t), "g", []proc.PID{y}, []proc.PID{x})
		wantChange(t, w.next(t), "h", []proc.PID{y}, []proc.PID{x})
		w.none(t)
	})
}

// The scope monitors a process while it is in a group or watches one, and
// no longer; one that left and joined again is watched anew, and one that
// exited has left already, for a Leave that comes late.
// Guards I01, I05.
func TestMonitorsLetGo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		sa := start(t, a, groups.Config{})
		monitors := func(what string, want int) {
			t.Helper()
			synctest.Wait()
			if info, _ := a.Process(sa.PID()); info.Monitors != want {
				t.Fatalf("%s: the scope holds %d monitors, want %d", what, info.Monitors, want)
			}
		}
		monitors("at first", 0)
		p := idle(t, a)
		join(t, sa, a, "g", p)
		monitors("a member", 1)
		leave(t, sa, a, "g", p)
		monitors("a member that left", 0)
		join(t, sa, a, "g", p)
		monitors("a member again", 1)

		w := watch(t, a, sa)
		w.start(t, a, "g")
		monitors("a watcher", 2)
		w.stop(t, a, "g")
		monitors("a watch cancelled", 1)
		w.start(t, a, "g")

		exit(t, a, p)
		wantChange(t, w.next(t), "g", nil, []proc.PID{p})
		same(t, "g once its member exited", sa.Members("g"))
		leave(t, sa, a, "g", p)
		w.none(t)
	})
}

// A handler may have only Self, even for a typed or bounded mailbox.
func checkWatchMailboxes(t *testing.T, n *proc.Node, sc *groups.Scope) error {
	errs := make(chan error, 1)
	watch := func(p *proc.Process[proto.Message]) error {
		_, err := sc.Watch(t.Context(), p, "g")
		errs <- err
		return nil
	}
	if _, err := n.Spawn(func(p *proc.Process[*wrapperspb.StringValue]) error {
		return watch(proc.Self(p.Context()))
	}); err != nil {
		t.Fatal(err)
	}
	if err := <-errs; !errors.Is(err, proc.ErrType) {
		return fmt.Errorf("Self of a StringValue process: %v, want ErrType", err)
	}
	if _, err := n.Spawn(watch, proc.WithMailboxLimit(1)); err != nil {
		t.Fatal(err)
	}
	if err := <-errs; !errors.Is(err, groups.ErrBoundedMailbox) {
		return fmt.Errorf("bounded mailbox: %v, want ErrBoundedMailbox", err)
	}
	return nil
}

// Watch refuses a process that cannot take the changes, a group with no
// name, and a process of another node; a watch whose ctx ends is taken back.
// Guards I04.
func TestWatchRefusals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sa := start(t, a, groups.Config{})
		if _, err := sa.Watch(t.Context(), proc.Self(t.Context()), "g"); !errors.Is(err, proc.ErrNoProc) {
			t.Errorf("no process: %v", err)
		}
		if err := checkWatchMailboxes(t, a, sa); err != nil {
			t.Error(err)
		}
		exited := make(chan *proc.Process[proto.Message], 1)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			exited <- p
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, err := sa.Watch(t.Context(), <-exited, "g"); !errors.Is(err, proc.ErrNoProc) {
			t.Errorf("a process that exited: %v", err)
		}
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

// A Watch whose ctx ends while the scope takes it is taken back: here the
// scope takes it a second after the caller gave up.
// Guards I04.
func TestWatchGivenUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(proc.Hooks{OnReceive: func(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
			if _, ok := r.Body.(*groupsv1.Watch); ok && r.Label == groups.Label {
				time.Sleep(time.Second)
			}
			return md, nil
		}})}, "a")
		a := c.Node("a")
		sa := start(t, a, groups.Config{})
		errs := make(chan error, 1)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			ctx, cancel := context.WithTimeout(p.Context(), time.Millisecond)
			defer cancel()
			_, err := sa.Watch(ctx, p, "g")
			errs <- err
			<-p.Context().Done()
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := <-errs; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("a Watch past its deadline: %v", err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if got := inspect(t, a, sa)["watchers"]; got != "0" {
			t.Fatalf("watchers %s, after a Watch given up", got)
		}
	})
}

// A watcher that exits is forgotten, with every watch it had, whether it
// joined a group before it watched or after: no change is sent to it. Its
// Downs, as a member and as a watcher, come in either order, so there are
// many.
// Guards I05.
func TestWatcherExits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var dead atomic.Int32
		hooks := proctest.WithHooks(proc.Hooks{OnDeadLetter: func(_, _ proc.PID, body proto.Message, _ string) {
			if _, ok := body.(*groupsv1.Changed); ok {
				dead.Add(1)
			}
		}})
		c := proctest.NewWith(t, []proctest.Option{hooks}, "a")
		a := c.Node("a")
		sa := start(t, a, groups.Config{})
		var ws []*watcher
		for i := range 32 {
			w := watch(t, a, sa)
			if i%2 == 0 {
				join(t, sa, a, "k", w.pid)
			}
			w.start(t, a, "g")
			w.start(t, a, "h")
			if i%2 == 1 {
				join(t, sa, a, "k", w.pid)
			}
			ws = append(ws, w)
		}
		for _, w := range ws {
			exit(t, a, w.pid)
		}
		if got := inspect(t, a, sa)["watchers"]; got != "0" {
			t.Fatalf("watchers %s, once all exited", got)
		}
		same(t, "k", sa.Members("k"))
		p := idle(t, a)
		join(t, sa, a, "g", p)
		join(t, sa, a, "h", p)
		synctest.Wait()
		if n := dead.Load(); n != 0 {
			t.Fatalf("%d changes sent to watchers that exited", n)
		}
	})
}
