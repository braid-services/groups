# Changes from grpcproc's groups

`braid.services/groups` is the groups package of floatdrop/grpcproc
v0.17.0, on braid.services/proc. This says how to move from it, and what
the port fixed.

## Moving

- Import `braid.services/groups`. The API is the same, with proc's types
  for grpcproc's: `Start` takes a `*proc.Node`, `Join` and `Leave` a
  `proc.Caller` and `proc.PID`s, `Watch` a `*proc.Process[M]`, and
  `Config.Membership` and `Config.Select` a `proc.Membership` and a
  `proc.Member`.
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

## Fixed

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
