package groups

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"braid.services/proc"
	procv1 "braid.services/proc/proto/braid/proc/v1"

	groupsv1 "braid.services/groups/proto/braid/groups/v1"
)

// DefaultScope is the scope of a Config that names none.
const DefaultScope = "default"

// Label is the label of a scope's process, by which tools find it;
// RelayLabel is its relays'.
const (
	Label      = "groups"
	RelayLabel = "groups relay"
)

// maxGroup bounds a group's name, in bytes.
const maxGroup = 1024

var (
	// ErrNotLocal is what Join, Leave and Watch answer for a process of
	// another node than the scope's.
	ErrNotLocal = errors.New("groups: not a process of the scope's node")
	// ErrGroup is what they answer for a group's name that is empty, not
	// valid UTF-8, or longer than 1 KiB.
	ErrGroup = errors.New("groups: a group's name must be valid UTF-8, of 1 to 1024 bytes")
	// ErrBoundedMailbox is what Watch answers for a mailbox that can drop changes.
	ErrBoundedMailbox = errors.New("groups: Watch needs an unbounded mailbox")
)

// ScopeName is the name a scope's process is registered under, on every
// node that runs the scope.
func ScopeName(scope string) string { return "groups/" + scope }

// Config configures a node's scope.
type Config struct {
	// Scope names the groups: the nodes whose scopes share a name share
	// their groups. Default DefaultScope.
	Scope string
	// Peers are nodes asked for their members from the start, whatever
	// Membership reports, by name; none may be empty. Start copies the slice.
	Peers []string
	// Membership reports the nodes of the cluster: each one it reports up
	// that Select takes is asked for its members, and each one it reports
	// down is forgotten, unless Peers names it. It is usually the node's own
	// proc.Config.Membership. Unset, only Peers are asked, and the nodes
	// that ask this one.
	Membership proc.Membership
	// Select, if set, picks which nodes Membership reports up are asked:
	// those that run the scope, by their Metadata, say; one it stops taking
	// is only answered, as a node that asks this one is.
	// It runs on the scope's membership watch, not on its process.
	Select func(proc.Member) bool
	// Retry is how long after a node could not be reached, or ran no such
	// scope, it is asked again, doubling with each loss in a row up to 32
	// times as long, and how long after the membership watch ends it is
	// started again. Default 1s; at most a 32nd of the longest
	// time.Duration, about 9 years, so that 32 times it is one too.
	Retry time.Duration
}

// Scope is a node's part of a scope: its process, and its copy of every
// node's groups.
type Scope struct {
	view *view
	pid  proc.PID
}

// Start runs n's part of the scope cfg names: a process registered as
// ScopeName(cfg.Scope), which lasts until it is asked to exit or n stops.
// The groups of a scope that ended are empty, and its processes left them.
func Start(n *proc.Node, cfg Config) (*Scope, error) {
	cfg.Scope = cmp.Or(cfg.Scope, DefaultScope)
	if slices.Contains(cfg.Peers, "") {
		return nil, fmt.Errorf("groups: start scope %s: an empty name in Peers", cfg.Scope)
	}
	if cfg.Retry <= 0 {
		cfg.Retry = time.Second
	}
	cfg.Retry = min(cfg.Retry, time.Duration(math.MaxInt64)>>maxBackoff)
	cfg.Peers = slices.Clone(cfg.Peers)
	s := newScope(n, cfg)
	a, err := n.Spawn(s.run, proc.WithName(s.name), proc.WithLabel(Label), proc.WithInspect(s.inspect))
	if err != nil {
		return nil, fmt.Errorf("groups: start scope %s: %w", cfg.Scope, err)
	}
	return &Scope{view: s.view, pid: a.PID()}, nil
}

// PID is the scope's process.
func (sc *Scope) PID() proc.PID { return sc.pid }

// Join adds pids, processes of the scope's node, to group, from the Node or
// a Process, as for proc.Addr.Call. A process joins a group once, and is in
// it until it leaves it or exits. When Join returns, Members on this node
// has them; the other nodes hear of it after.
func (sc *Scope) Join(ctx context.Context, from proc.Caller, group string, pids ...proc.PID) error {
	return sc.call(ctx, from, &groupsv1.Join{Group: group, Pids: protos(pids)})
}

// Leave removes pids, processes of the scope's node, from group. A process
// that is not in it is left alone.
func (sc *Scope) Leave(ctx context.Context, from proc.Caller, group string, pids ...proc.PID) error {
	return sc.call(ctx, from, &groupsv1.Leave{Group: group, Pids: protos(pids)})
}

func (sc *Scope) call(ctx context.Context, from proc.Caller, req proto.Message) error {
	_, err := proc.AddrOf[proto.Message](sc.pid).Call[*emptypb.Empty](ctx, from, req)
	return err
}

// Members returns the members of group on every node of the scope, as this
// node knows them, ordered by node, incarnation and id.
func (sc *Scope) Members(group string) []proc.PID {
	v := sc.view
	v.mu.RLock()
	members := slices.Collect(maps.Keys(v.groups[group]))
	v.mu.RUnlock()
	slices.SortFunc(members, comparePID)
	return members
}

// Local returns the members of group on the scope's node, ordered.
func (sc *Scope) Local(group string) []proc.PID {
	return slices.DeleteFunc(sc.Members(group), func(pid proc.PID) bool { return pid.Node != sc.pid.Node })
}

// Groups returns the groups with members, on any node, ordered.
func (sc *Scope) Groups() []string {
	v := sc.view
	v.mu.RLock()
	names := slices.Collect(maps.Keys(v.groups))
	v.mu.RUnlock()
	slices.Sort(names)
	return names
}

// Watch is a process's watch of a group.
type Watch struct {
	Group string
	// From is the scope the changes come from, as *groupsv1.Changed.
	From proc.PID
	// Ref is the watcher's monitor of From. The Down with Ref means no more
	// changes come.
	Ref proc.Ref
	// Members are the group's members when the watch began; the changes
	// that follow are to them.
	Members []proc.PID

	id uint64 // the scope's key for it
}

// watchIDs tells a process's watches of a group apart.
var watchIDs atomic.Uint64

// Watch has the scope send p a *groupsv1.Changed for each change to
// group's members, until p cancels the watch or exits. p must be a process
// of the scope's node. Its mailbox must accept *groupsv1.Changed and be
// unbounded, or Watch returns [proc.ErrType] or [ErrBoundedMailbox].
// Each Watch is ended by its own Cancel; a process that holds several of
// one group gets each change once.
func (sc *Scope) Watch[M proto.Message](ctx context.Context, p *proc.Process[M], group string) (Watch, error) {
	if p == nil {
		return Watch{}, proc.ErrNoProc
	}
	if !p.Accepts(&groupsv1.Changed{}) {
		return Watch{}, fmt.Errorf("groups: watcher cannot receive *groupsv1.Changed: %w", proc.ErrType)
	}
	info, ok := p.Node().Process(p.PID())
	if !ok {
		return Watch{}, proc.ErrNoProc
	}
	if info.Mailbox.Limit != 0 {
		return Watch{}, ErrBoundedMailbox
	}
	id := watchIDs.Add(1)
	r, err := proc.AddrOf[proto.Message](sc.pid).Call[*groupsv1.Watching](ctx, p, &groupsv1.Watch{Group: group, Id: id})
	if err != nil {
		if ctx.Err() != nil {
			// The scope may have taken it all the same.
			_ = p.SendTo(sc.pid, &groupsv1.Unwatch{Group: group, Id: id})
		}
		return Watch{}, err
	}
	// After the answer, on this node: a scope that exits in between is a
	// Down all the same, and a call that fails leaves none behind.
	return Watch{Group: group, From: sc.pid, Ref: p.Monitor(sc.pid), Members: pids(r.GetMembers()), id: id}, nil
}

// Cancel ends the watch: p stops monitoring the scope and tells it to send
// no more. Changes already in p's mailbox stay there.
func (w Watch) Cancel[M proto.Message](p *proc.Process[M]) {
	p.Demonitor(w.Ref)
	_ = p.SendTo(w.From, &groupsv1.Unwatch{Group: w.Group, Id: w.id})
}

// comparePID orders PIDs by node, incarnation and id.
func comparePID(a, b proc.PID) int {
	return cmp.Or(cmp.Compare(a.Node, b.Node), cmp.Compare(a.Incarnation, b.Incarnation), cmp.Compare(a.ID, b.ID))
}

func sorted(set map[proc.PID]struct{}) []proc.PID {
	return slices.SortedFunc(maps.Keys(set), comparePID)
}

func protos(ps []proc.PID) []*procv1.PID {
	out := make([]*procv1.PID, len(ps))
	for i, p := range ps {
		out[i] = p.Proto()
	}
	return out
}

func pids(ps []*procv1.PID) []proc.PID {
	out := make([]proc.PID, len(ps))
	for i, p := range ps {
		out[i] = proc.PIDFromProto(p)
	}
	return out
}
