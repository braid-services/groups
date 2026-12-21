# Changes

## v0.7.0 (2026-12-21)

The API and the messages in `braid.groups.v1` are unchanged. Nodes on
v0.6.0 and v0.7.0 can share a scope. A watcher that exits may leave
notifications unread. If a final update matters, have the watcher
acknowledge it before asking it to exit.

Requires Go 1.27.5 and [proc v0.7.0](https://github.com/braid-services/proc/releases/tag/v0.7.0).
`Receive` now reports an exit before queued mail. To finish queued work,
ask the process to stop with a message rather than calling `Exit`.

```sh
go get braid.services/groups@v0.7.0
```

## v0.6.0 (2026-12-16)

The messages in `braid.groups.v1` are unchanged. Check the mailboxes of
watchers before upgrading.

Requires [proc v0.6.0](https://github.com/braid-services/proc/releases/tag/v0.6.0).
Its wire is compatible with v0.5.0, but `proc.Info` now contains a slice.
Compare individual fields and use `proc.PID` rather than `proc.Info` as a map key.

```sh
go get braid.services/groups@v0.6.0
```

### Breaking

- `Watch` requires an unbounded mailbox: omit `proc.WithMailboxLimit` for
  watchers. `Watch` refuses a bounded mailbox with `ErrBoundedMailbox`.
  It returns `proc.ErrType` for a mailbox that cannot take changes, even
  when the caller uses `proc.Self`.

### Fixed

- A new membership list or a change to `Select` no longer cancels a retry
  owed to a peer that asked this node.
- The caller may reuse `Config.Peers` as soon as `Start` returns.

## v0.5.0 (2026-12-12)

For braid.services/proc v0.5.0, whose wire is new: a cluster moves to it all
at once. groups' API and the messages of `braid.groups.v1` are v0.4.0's.

```sh
go get braid.services/groups@v0.5.0
```

### Breaking

- Requires braid.services/proc v0.5.0. proc v0.5.0 changed the wire: a node
  of proc v0.5 and one of an earlier release refuse each other's links. Stop
  the cluster and start it again on v0.5, or start v0.5 nodes as a cluster
  of their own and move the work to it. [proc's
  notes](https://github.com/braid-services/proc/blob/v0.5.0/CHANGES.md#v050-2026-12-12)
  list what else it breaks.
- `groups.proto` imports `PID` from `braid/proc/v1/pid.proto`, where proc
  v0.5.0 moved it: a program that compiles `groups.proto` itself gives that
  file too. The messages are as they were.

### Fixed

- With groups v0.4.0 and proc v0.5.0, a gRPC reflection client cannot
  resolve `groups.proto`'s descriptor. With v0.5.0 of both it can.

## v0.4.0 (2026-12-10)

For braid.services/proc v0.4.1, whose wire is v0.4.0's: a cluster moves
to it all at once. groups' API and `braid.groups.v1` are v0.1.0's. From
this release, groups' minor version is proc's, and there is no v0.2 or
v0.3.

```sh
go get braid.services/groups@v0.4.0
```

### Breaking

- Requires braid.services/proc v0.4.1. proc v0.4.0 changed the wire: a
  node of proc v0.4 and one of an earlier release refuse each other's
  links. Stop the cluster and start it again on v0.4, or start v0.4
  nodes as a cluster of their own and move the work to it, as [proc's
  notes](https://github.com/braid-services/proc/blob/v0.4.0/CHANGES.md#v040-2026-12-10)
  say.

## v0.1.0 (2026-12-09)

The first release of `braid.services/groups`: process groups for
braid.services/proc, after Erlang's `pg`. Named sets of processes on any
node, which every node of a scope lists from its own copy and any process
can watch.

It is pre-1.0: a minor release may break the API or the wire, and its
notes say how to move. It requires proc v0.3.0.

```sh
go get braid.services/groups@v0.1.0
```

[pkg.go.dev/braid.services/groups](https://pkg.go.dev/braid.services/groups)
has the API, [docs/DESIGN.md](docs/DESIGN.md) why each part is as it is,
and [docs/INVARIANTS.md](docs/INVARIANTS.md) what the package promises.

### Moving from floatdrop/grpcproc v0.17.0

The package is `github.com/floatdrop/grpcproc/groups` at v0.17.0, ported.
To move:

- Import `braid.services/groups` for
  `github.com/floatdrop/grpcproc/groups`, and
  `braid.services/groups/proto/braid/groups/v1` for its `groupsv1`. The
  API is the same, with proc's types for grpcproc's: `Start` takes a
  `*proc.Node`, `Join` and `Leave` a `proc.Caller` and `proc.PID`s,
  `Watch` a `*proc.Process[M]`, and `Config.Membership` and
  `Config.Select` a `proc.Membership` and a `proc.Member`.
- Set `Config.Membership`. Left unset, a grpcproc scope used the node's
  own; this one asks only `Peers`, and the nodes that ask it. Pass the
  `Membership` the node was configured with to keep asking every node.
- The wire is `braid.groups.v1`, not `grpcproc.groups.v1`: a node of each
  cannot share a scope. Move every node of a scope at once.
- There is no `Query`, as proc has no `WithQuery`. A scope's inspect map,
  which the Inspector's `GetProcess` serves, counts its groups, members,
  local members, watchers and peers, with each peer's state under
  `peer <node>`. A group's members are `Members`, `Local` and `Groups`, on
  any node of the scope.

### Fixed

What the port fixed of grpcproc's groups.

- A scope that restarts while its node runs keeps the node's incarnation,
  and its peers took what it sent before it ended as their copy of its
  successor's members: a Sync that came late replaced the successor's, and
  an Update that came late joined a member the successor does not have.
  Now a Sync counts only over a relay no older than the one the last came
  over, a part of one only over the relay its first came over, and an
  Update only over the relay of the Sync that counted. A node forgotten
  and asked again starts afresh: a late Sync of an ended scope may count
  until its successor's, which the new relay's hello brings, replaces it.
  `TestUpdateOfAnEndedScope`, `TestSyncOfAnEndedScope`,
  `TestSyncPartsOverOneRelay`.
- A relay that watched another of the node's scopes than the one whose
  Sync counted last, and lost it, was followed at once by another, with the
  members kept and no loss counted: right when that scope was older, but
  not when it was newer and ended before its Sync came, so the ended
  scope's members stayed listed. Now only an older one is followed at
  once; a newer one's end is a loss as any. `TestLostOfANewerScope`.
- Membership's news of a newer incarnation of a node `Select` takes
  changed nothing while a relay to it ran: the relay kept the older
  incarnation's scope, and, once it was lost, the node waited out its
  `Retry`. Now the older incarnation's members are dropped and the relay
  replaced at once. `TestNewerIncarnationWhileRelayRuns`.
- A relay that ended other than by its loss, replaced by a newer scope's
  hello, followed at once after an older scope, or with its node
  forgotten, kept the node's count of losses however long it had lasted,
  so the next loss waited as if the relays before it had failed in a row.
  Now a relay that reached the node's scope and lasted longer than the
  wait before it starts the count over, however it ends.
  `TestReplacedRelayOutlastsWait`, `TestForgottenRelayOutlastsWait`.
- A node's wait, over for 32 times `Retry`, was dropped whenever any node
  was lost, even while a relay to it waited on its Hello. With `Retry`
  under a 32nd of the Hello's 10s, relays that waited out hung Hellos
  started the count over: the waits did not grow, and a node only answered
  was never forgotten. Now the count starts over only when the node is
  asked again once it has gone unasked for that long, not on a relay's
  retry; a node forgotten while a relay to it runs was asked until then;
  and only a forgotten node's wait is dropped. `TestSlowHellosBackOff`,
  `TestHungRelayForgotten`.
- A hello from an older incarnation of a forgotten node asked it at once.
  A node forgotten when Membership reported it gone kept no incarnation,
  and a peer made again for one lost started knowing none, so such a hello
  counted even while its relay asked. Now a node's wait keeps its newest
  incarnation however it was forgotten, until the wait is dropped, and a
  new peer starts at it. `TestForgottenOlderHello`, `TestGoneOlderHello`,
  `TestRevivedOlderHello`, `TestGoneWaitDropped`.
- A `Retry` over a 32nd of the longest `time.Duration` overflowed once
  doubled, and the scope asked a lost node again at once, over and over.
  Now `Start` takes the longest that does not. `TestLongestRetry`.
- A `Retry` that came after its wait was dropped could end a later wait of
  the same node, whose sequence started over. Now every wait of a scope
  has a sequence of its own. `TestStaleRetry`.
- `Start` took an empty name in `Peers`, and a scope asked a nameless
  member `Membership` reported: proc sends to no such node, and the wait's
  `Retry`, naming no node, was taken for the membership watch's. Now
  `Start` refuses the name, and the news changes nothing. `TestRefusals`,
  `TestNamelessMember`.
- A restarted node kept its older incarnation's count of losses: news of
  the newer one, or a hello from its scope, asked it at once, but its next
  loss waited as long as the old count said, up to 32 times `Retry`. Now
  learning of an incarnation newer than one known, from a report `Select`
  takes, a hello, the scope a relay finds or a Sync, starts the count
  over, as proc's core forgets a node's backoff when it comes back.
  `TestHungRelayReplaced`, `TestHelloStartsCountOver`,
  `TestFoundStartsCountOver`.
- A hello naming a scope of a newer incarnation than its sender's was taken
  as the node's: it replaced the relay, and the node's Syncs were then
  dropped as older. Now such a scope is none of the node's.
  `TestFutureHello`.
