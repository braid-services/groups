package groups

import (
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/proctest"

	groupsv1 "braid.services/groups/proto/braid/groups/v1"
)

// A relay that cannot send what its scope gives it ends with a Lost of the
// scope it reached: the other side is missing what it could not send.
// Guards I03.
func TestRelayThatCannotSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		sb, err := Start(c.Node("b"), Config{})
		if err != nil {
			t.Fatal(err)
		}
		got := make(chan proto.Message, 4)
		scope, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			r, err := p.Spawn(relay("b", ScopeName(DefaultScope), p.PID()))
			if err != nil {
				return err
			}
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				got <- m.Body
				if _, ok := m.Body.(*groupsv1.Found); ok {
					// Not valid UTF-8: it does not encode.
					_ = p.SendTo(r.PID(), &groupsv1.Update{Joined: []*groupsv1.Members{{Group: "\xff"}}})
				}
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(got) != 2 {
			t.Fatalf("%d messages from the relay, want a Found and a Lost at once", len(got))
		}
		if f, ok := (<-got).(*groupsv1.Found); !ok || proc.PIDFromProto(f.GetScope()) != sb.PID() {
			t.Fatalf("first %v", f)
		}
		l, ok := (<-got).(*groupsv1.Lost)
		if !ok || proc.PIDFromProto(l.GetScope()) != sb.PID() || l.GetReason() != proc.ReasonNoConnection {
			t.Fatalf("then %v", l)
		}
		_ = a.Exit(t.Context(), scope.PID(), "done")
	})
}

// A scope keeps no relay that ended.
func TestEndedRelayLetGo(t *testing.T) {
	pid := proc.PID{Node: "a", Incarnation: 1, ID: 7}
	s := &scope{relays: map[proc.PID]string{pid: "b"}}
	s.down(proc.Down{PID: pid})
	if len(s.relays) != 0 {
		t.Fatalf("relays kept: %v", s.relays)
	}
}
