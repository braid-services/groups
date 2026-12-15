# Design

A group is a name many processes hold at once: the workers that resize
images, the nodes of a shard. Erlang has `pg`, Akka the Receptionist. A
global name has one holder, and a pubsub topic hides its subscribers; a
group's members are listed, and addressed by whoever lists them. `groups`
uses proc's public API alone, as `pubsub` does.

It is floatdrop/grpcproc v0.17.0's groups package on braid.services/proc;
[CHANGES.md](../CHANGES.md) says what changed. What it promises, and the
tests that hold it to that, are in [INVARIANTS.md](INVARIANTS.md).

```go
workers, err := groups.Start(node, groups.Config{Scope: "jobs", Membership: members}) // on every node that takes part
err = workers.Join(ctx, p, "resize", p.PID())                                          // a process of this node
all := workers.Members("resize")                                                       // every node's, from this node's copy
w, err := workers.Watch(ctx, p, "resize")                                              // *groupsv1.Changed from w.From
```

## A scope per node, and a copy read without a message

Each node that takes part runs a scope, a process registered as
`groups/<scope>`, which keeps every node's members of every group.
Only that copy is shared with the caller. `Members`, `Local` and `Groups`
copy the keys under a read lock and sort them after releasing it. The
scope's process alone handles peers, including during inspection.

A process joins on its own node only, so each member has
one node that vouches for it, and a node's copy is the union of what each
node said of its own processes (I01). The copy is eventually consistent:
this node's joins are in it when `Join` returns, another node's once its
message arrives.

A watch starts with that copy and continues with changes in the process's
mailbox. proc can drop a send to a full or wrongly typed mailbox without
failing the send. So `Watch` checks the process's mailbox, even through
`proc.Self`, and refuses one with a limit (I04, I05).

## A relay per node

A send, a monitor or a reply to a node with no link yet waits for a dial,
up to `DialTimeout`: a scope that sent to other nodes itself would stall
once per unreachable node, for minutes when a data center goes. So a scope
reaches each other scope through a relay of its own, which alone waits,
and answers a call from another node from a process spawned for the
answer: the scope only ever sends on its own node. A relay ends when the
scope it reaches does, or when a send through it fails, since what it
could not send is missing on the other side; the next relay syncs again.

## Hello is a call

A relay calls the other node's scope by name. The answer names that scope,
which the relay then monitors by PID, so every Down says which scope
ended. A node that runs no such scope, or answers with an error, is
`absent`; one the call cannot reach is `unreachable`. Either way its
members are dropped, and it is asked again `Config.Retry` later, twice as
late with each loss in a row up to 32 times, or at once when it says hello
(I03), or Membership reports a newer incarnation of it and `Select` takes
it (I07). A hello that comes while the relay still asks counts once the
relay is lost, or finds an older scope than the hello's; one from a newer
scope than the relay reached replaces the relay at once. So does
Membership's news of an incarnation newer than one the node is known to
have, of a node `Select` takes, even while the relay asks, and it drops
the node's members, an older incarnation's: such news is rare, and the
relay may be dialling the node's last address (I07).

The wait is the node's, not its peer's: it keeps the node's count of
losses, its newest incarnation known, and when it was last asked, from one
peer to the next, so a node forgotten and made again as the same
incarnation waits as long, and a hello naming a scope of an older
incarnation of it counts for nothing. A relay that reaches the node's
scope and outlasts the wait before it, however it ends, starts the count
over, as does asking the node again once it has gone unasked for 32 times
`Retry`, and learning of an incarnation newer than one known, from a
report `Select` takes, a hello, the scope a relay finds or a Sync, when it
is learned, as proc's core forgets a node's backoff when it comes back; a
relay that waits long on its Hello does not, and a node forgotten while
one runs was asked until then. A newer incarnation's hello that comes
while a relay asks thus counts at once: if the relay is then lost, its
loss counts against the newer incarnation. A forgotten node's wait,
unasked for that long, is dropped as another node is lost or forgotten, so
that waits do not pile up, and what it knew with it. Each wait's `Retry`
carries a sequence no other wait of the scope has, so a late one ends
none. A node that is only answered is forgotten once its scope ends, or
after five tries in vain, and asked again when it writes, once its wait is
over.

## A Sync, then Updates, over one relay

Once its relay reaches a scope, a scope sends it its members, whole, and
then each change: a Sync, then Updates, both in parts. A part counts a
group's name and 10 bytes an id, the most one takes encoded, up to 32 KiB,
so that, framing included, it stays under the 64 KiB a node's
`MaxMessageSize` is at least. A scope that is said hello to sends its
Sync again, so a node that lost it gets it back whichever side noticed.
Everything one relay sends goes in order (proc's I01), so a Sync is never
overtaken by the Updates after it.

What the receiver takes is fenced by the relay it comes over, not by the
sender's incarnation (I02). A scope that restarts while its node runs keeps
the incarnation, and what its predecessor sent may still be on the way: a
late Sync of the scope that ended would replace its successor's members,
and a late Update add a member the successor does not have. So a Sync
counts only over a relay no older than the one the last came over, its
parts only over the relay its first came over, and an Update only over the
relay of the Sync that counted. Relays are ordered by incarnation, then by
process id, which grows in spawn order (proc's I44). The fence is the
peer's: a node forgotten and asked again takes the first Sync that comes,
until its scope's own, which the new relay's hello brings, replaces it.

A Sync counts only from a node the scope runs a relay to, one it asked or
that said hello, and an Update only after that node's Sync; either from
another node makes the scope say hello to it, unless it waits to ask it
again, and it syncs again. Each adds only the sender's own processes:
their PIDs are made from the sender's node and incarnation, so no node
puts another's processes in a group.

```mermaid
sequenceDiagram
    participant SA as scope on a
    participant RA as a's relay to b
    participant SB as scope on b
    participant RB as b's relay to a
    SA->>RA: spawned when b is declared, by Peers or Membership
    RA->>SB: Hello call, by name, naming scope a
    Note over SB: no relay to a yet: b starts one
    SB-->>RA: Hello, naming scope b
    RA->>SA: Found(scope b), and RA monitors scope b
    SA->>RA: Sync (a's members), in parts
    RA->>SB: Sync
    SB->>RB: spawned on a's Hello
    RB->>SA: Hello call
    SA-->>RB: Hello
    RB->>SB: Found(scope a)
    SB->>RB: Sync (b's members)
    RB->>SA: Sync
    Note over SA,SB: from then on each join and leave goes as an Update, through the relays
    Note over RA: scope b ends, or b cannot be reached: Down to RA
    RA->>SA: Lost(scope b, reason), and RA ends
    Note over SA: b's members dropped: absent, or unreachable and asked again later
```

## Peers, Membership and Select

`Peers` are asked from the start, whatever Membership says. `Membership`
reports the others: those it reports gone are forgotten, unless `Peers`
names them, and news of an incarnation older than one the node is known to
have, from Membership, a Hello or a Sync, is ignored, as proc ignores it
(I07). `Select` keeps the scope to the nodes whose metadata says they run
it, so a node does not dial the whole cluster to learn who does not; one
it stops taking is only answered. A node that says hello is answered
whatever these say. A membership watch that ends is started again, and
once it watches, what it lists replaces what the last one listed.

The reasons to reach a peer, our relay to it and our copy of its members
have different lifetimes. A new relay starts without a destination scope
even when the peer's last Sync still counts. A loss can drop the members
without forgetting which relays sent the last Sync and any Sync under way.

A peer can both be listed and ask this node. A new list or a change to
`Select` withdraws only the first reason to retry. The other node's relay
may still be watching this scope, with no reason to say hello again.
A Sync also shows that relay is running: when this node rediscovers the
other and says hello, the other may send a Sync without another hello.

`Membership` has no default. grpcproc's scope fell back to the node's own,
which proc's `Node` does not expose; a scope with none asks only `Peers`,
and the nodes that ask it.

## Waits are timers that send as the node

proc has no `SendAfter`: a wait is a `time.AfterFunc` that sends the scope
a `Retry` as its node, as proc's `Process` doc prescribes for a goroutine.
Anything on the node may send as the node, so a `Retry` counts only when it
names a wait the scope has: the node waited on and the wait's sequence, or,
with none, a membership watch that waits to start again (I09). A scope that
ends stops its timers, so none sends to it after (I08).

## Scale

A node holds a relay and a copy of every member for each node of its
scope, and sends every change to every one of them: a change costs a local
send per node of the scope, and a member's exit one Update for all its
groups. That is fine for a scope of the nodes that use it, tens to a few
thousand; `Select`, and a scope per purpose, keep it there. `TestScale`
measures it: with 200 nodes in one process, every one in the scope, a
scope took about 2 MB and 211 goroutines a node. A group is a directory of
live processes, not a store: a scope that restarts has no members until
its processes join again.

## Inspection

proc has no `WithQuery`, so a scope answers no query of its own: its
inspect map, which `Node.Inspect` and the
[Inspector](https://github.com/braid-services/inspect)'s `GetProcess`
return, holds its scope's name, counts its groups, members, local members,
watchers and peers by state, and names each peer's state under `peer
<node>` (I10). A group's members are read with `Members`, on any node of
the scope.

## What is left open

- A request for a group's members, if a console needs one: the inspect map
  counts them, and lists no member.
- proc's global names ([`Names`](https://pkg.go.dev/braid.services/proc#Names))
  kept in a scope, for an installation with no store to serve them.
