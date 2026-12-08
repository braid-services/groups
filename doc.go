// Package groups is process groups on braid.services/proc, after Erlang's
// pg: named sets of processes, on any node, that any process can list and
// watch. It uses only proc's public API.
//
// Each node that takes part runs a scope, a process that keeps every
// node's members of every group. A process joins on its own node, and every
// node whose scope shares the name learns of it, and of its leaving, its
// exit, or its node going away:
//
//	workers, err := groups.Start(node, groups.Config{Scope: "jobs", Membership: members})
//	…
//	err = workers.Join(ctx, p, "resize", p.PID())
//
// Any node lists a group's members from its own copy, without a message,
// and a process that must hear of changes watches the group:
//
//	all := workers.Members("resize")
//	w, err := workers.Watch(ctx, p, "resize")
//	for {
//		m, err := p.Receive()
//		…	// a *groupsv1.Changed from w.From; a Down with w.Ref, the end of them
//	}
//
// The copy is eventually consistent: this node's joins are in it when Join
// returns, another node's once that node's message arrives. A node that
// cannot be reached, or whose scope ends, has its members dropped and is
// asked again later; one this scope only answers is forgotten instead when
// its scope ends, or after five tries in vain, until it writes.
//
// A scope asks the nodes Config.Peers names, and those Config.Membership
// reports up and Config.Select takes. Membership has no default: pass the
// node's own, or the scope asks only Peers, and answers the nodes that ask
// it.
package groups
