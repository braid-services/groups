<p align="center"><img src="https://raw.githubusercontent.com/braid-services/.github/main/braid.svg" alt="" width="100%"></p>

# groups

[![CI](https://github.com/braid-services/groups/actions/workflows/ci.yml/badge.svg)](https://github.com/braid-services/groups/actions/workflows/ci.yml)
[![Coverage: 100%](https://img.shields.io/badge/coverage-100%25-brightgreen)](https://github.com/braid-services/groups/actions/workflows/ci.yml)

Process groups for [braid.services/proc](https://github.com/braid-services/proc),
after Erlang's `pg`: named sets of processes, on any node, that any
process can list and watch. A process joins a group on its own node;
every node that runs the same scope learns of it, and of its leaving, its
exit, or its node going away. It uses only proc's public API.

```sh
go get braid.services/groups
```

Go 1.27.1 or later, as for proc.

**Pre-1.0.** Until 1.0 a minor release may change the API and the wire;
[CHANGES.md](CHANGES.md) says what changed and how to move, from
floatdrop/grpcproc v0.17.0's `groups` package included.

```go
// every node that takes part runs the scope, with the node's Membership
workers, err := groups.Start(node, groups.Config{Scope: "jobs", Membership: members})

// a process joins on its own node
err = workers.Join(ctx, p, "resize", p.PID())

// any node lists the members, from its own copy, without a message
all := workers.Members("resize") // every node's, ordered by node

// a process that must hear of changes watches the group
w, err := workers.Watch(ctx, p, "resize")
for {
	m, err := p.Receive()
	// a *groupsv1.Changed from w.From; the Down with w.Ref is the end of them
}
```

## Scopes

A scope is a process on each node that takes part, registered as
`groups/<scope>` and labelled `groups`. Nodes whose scopes share a name
share their groups; `Config.Scope` is `default` when empty. A node finds
the other nodes of its scope through:

| Config | The nodes it asks |
| --- | --- |
| `Peers` | these, from the start, whatever Membership reports; `Start` copies the slice |
| `Membership` | each node it reports up, and forgets each it reports gone, unless `Peers` names it |
| `Select` | of those Membership reports up, only the ones it takes: by their `Metadata`, say, to keep a scope to the nodes that run it. One it stops taking is only answered, as a node that asks this one is |

Pass the `Membership` the node was configured with, so that the scope
asks every node of the cluster that runs it. `Membership` has no default:
with neither it nor `Peers`, a scope knows only the nodes that ask it. A
node that asks this one is answered whatever these say, and so is one
that writes to it with no relay to it running: it is asked again, unless
it waits to be, and syncs again.

`Start` fails when the node is stopping or already runs a scope of that
name, when proc refuses the name, or when `Peers` holds an empty name. A
scope that ends, asked to exit or with its node, takes its node's members
with it: the other nodes drop them, and its copy is empty.

## Joining and leaving

| Call | What it does |
| --- | --- |
| `scope.Join(ctx, from, group, pids…)` | adds processes of the scope's node to `group`; once each, however often joined |
| `scope.Leave(ctx, from, group, pids…)` | takes them out of it; a process that is not in it is left alone |

`from` is the `Node` or a `Process`, as for `Addr.Call`. A process stays
in a group until it leaves it or exits. Both refuse a process of another
node, or of an earlier incarnation of this one (`ErrNotLocal`), and a
group's name that is empty, not valid UTF-8, or longer than 1 KiB
(`ErrGroup`); `Join` refuses a process that does not run
(`proc.ErrNoProc`). A refusal changes nothing.

## Reading and watching

`scope.Members(group)`, `scope.Local(group)` and `scope.Groups()` read the
node's copy under a lock, from any goroutine, without a message: every
node's members, this node's own, and the groups with members. The copy is
eventually consistent: this node's joins are in it when `Join` returns,
another node's once that node's message arrives.

`scope.Watch(ctx, p, group)` has the scope send `p`, a process of the
scope's node, a `*groupsv1.Changed` for each change to the group: who
joined and who left. `Watch.Members` are the members when the watch
began, and the changes follow from there. `p`'s mailbox must accept
`*groupsv1.Changed` (`proc.ErrType` otherwise), even when `p` comes from
`proc.Self`. A bounded mailbox can drop changes, so `Watch` refuses it
with `ErrBoundedMailbox`. Each watch is ended by its own `w.Cancel(p)`,
or by `p`'s exit. A process with several watches of one group gets each
change once. The `Down` with `w.Ref` says the scope ended.
A `Watch` whose `ctx` ends first tells the scope to forget it, in case the
scope took it all the same.

## Between nodes

A scope reaches each other node's scope through a relay, a process of its
own labelled `groups relay`, so that a send or a monitor that waits for a
dial holds up the relay and not the scope; a call from another node is
answered from a process of its own, for the same reason. The relay says
hello to the other scope, watches the one that answers, and carries this
node's members to it: the whole list (a `Sync`), again each time the other
scope says hello, and each change (an `Update`), both in parts that any
link takes. A relay that fails to send ends, and the next one syncs again.

| What happens to another node | Its members on this node |
| --- | --- |
| its scope answers, and syncs | are its list, then its changes |
| it runs no such scope, its scope ends, or it refuses the Hello | dropped: it is `absent` |
| it cannot be reached | dropped: it is `unreachable` |
| Membership reports it gone | dropped, and the node forgotten, unless `Peers` names it; news of an incarnation older than one the node is known to have changes nothing |

An `absent` or `unreachable` node is asked again after `Config.Retry`
(1s), doubling with each loss in a row up to 32 times as long; a relay
that reaches the node's scope and stays longer than the wait before it
starts the count over, as does asking the node again once it has gone
unasked for 32 times as long. A Hello from the node ends the wait, unless
it names a scope of an older incarnation than the node is known to have,
and has a relay to an older scope of it replaced; one from an incarnation
newer than one known starts the count over; one that came while the relay
was still asking counts once that relay is lost, or finds an older scope.
Membership reporting an incarnation newer than one known, of a node
`Select` takes, ends the wait and the count too, drops the node's members,
and replaces the relay that runs to it. The wait is the node's, so one
forgotten and made again, as the same incarnation, waits it out. A node
that is only answered is forgotten instead when its scope ends, or after
five tries in vain, and asked again when it writes: at once, or, if it
writes while it waits, once the wait is over. A new membership list or a
change to `Select` does not cancel a retry owed to such a node.

What a node's scope sent before it ended counts for nothing once its
successor's list has come, even when the node kept running and its
incarnation with it.

## Inspection

A scope's inspect map, which `Node.Inspect` and the
[Inspector](https://github.com/braid-services/inspect)'s `GetProcess`
return, holds its scope's name (`scope`), counts its groups, members,
local members (`local`), watchers and peers, and peers in each state
(`peers synced`, say), and gives each peer's state under `peer <node>`:
`syncing`, `synced`, `absent` or `unreachable`.

The guide is [Process groups](https://braid.services/docs/groups) on
braid.services.

[docs/DESIGN.md](docs/DESIGN.md) says why it works as it does, and
[docs/INVARIANTS.md](docs/INVARIANTS.md) what it promises and which tests
hold it to that.
