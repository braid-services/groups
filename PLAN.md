# Plan: braid.services/groups

The groups package of floatdrop/grpcproc, ported to braid.services/proc:
process groups after Erlang's `pg`. They are named sets of processes on
any node, which any process can list and watch. A process joins on its own
node, and every node that runs the same scope learns of it. It also learns
when the process leaves the group, exits, or its node goes. The source is
grpcproc's `groups` at v0.17.0: 1200 lines, 1366 of tests (21 tests), and
174 lines of proto, `grpcproc.groups.v1`. grpcproc is frozen: no fixes
land there.

The port keeps the design, which grpcproc's DESIGN.md argues: a scope per
node, a copy read without a message, a relay per peer, Hello as a call, a
Sync then Updates, and a backoff per node. It changes what proc changed
under it, and fixes what reading it finds.

This file lives at the repository's root until v0.1.0 is tagged, then is
deleted; git keeps it.

## Status

Drafted 2026-12-08. Phase 0 is done: the repository, CI, and the import
path served. Phase 1 is done: the port, its tests, and Q2 settled as D10.
Phase 2 is done once the nightly runs clean: FuzzScopes, `scripts/bugs.sh`
with every bug caught, `docs/INVARIANTS.md`, and both mutation passes with
each survivor killed or marked equivalent. Phase 3 is done: the README, the
package doc, `docs/DESIGN.md` and the site's page. Phase 4 is next.

## Decisions

| # | Decision | Consequence |
|---|---|---|
| D1 | Module `braid.services/groups`, package `groups` at its root. The repository is github.com/braid-services/groups, MIT, and braid.services serves the import path | The site's `src/modules.ts` lists the module, as a prerelease until v0.1.0, and `src/content/strands.ts` no longer does |
| D2 | The design carries over: a scope per node, registered as `groups/<scope>`, with every node's members in a copy that `Members`, `Local` and `Groups` read under a lock. A relay per peer, so that a send or a monitor waiting for a dial holds up the relay alone; proc's sends, monitors and replies still wait for one (`Process.SendTo`, `Msg.Reply`). A reply to another node's caller comes from a process of its own. Hello is a call by name, followed by a Sync, then Updates, in parts of about 32 KiB. `Peers`, `Membership` and `Select` work as before, with the backoff per node and the fencing of older incarnations | grpcproc's README and its DESIGN section are Phase 1's checklist. Its 21 tests carry over as Phase 1's first, but for `TestQuery` (D5) |
| D3 | The wire is fresh: `braid.groups.v1`. It imports `braid.proc.v1` for the PID from a copy under `third_party`, as pubsub's does. It is not compatible with grpcproc's, which no braid node speaks | `CHANGES.md` says how to move from grpcproc's groups |
| D4 | Dependencies: the standard library, braid.services/proc and protobuf; for the tests, proc's `proctest`, and gRPC's `bufconn` for `TestScale`'s nodes, whose buffers `proctest` would make too large | What groups needs of proc is changed there, not worked around here |
| D5 | No `Query`: proc has no `WithQuery` (inspect's Q1). A scope's inspect map counts its groups, members, watchers and peers by state, which the Inspector's `GetProcess` serves. `Query`, `Report`, `Group` and `Peer` leave the wire | A console sees each scope's counts, and no member lists (D10) |
| D6 | Adapted to proc's API: <br>• `SendAfter` is gone: a wait is a `time.AfterFunc` that sends `Retry` as the node, as proc's `Process` doc prescribes for a goroutine. The scope heeds a `Retry` only from its node's PID, with the wait's sequence <br>• `CallTo` is `AddrOf(...).Call` and `Named(...).Call` <br>• `Node.Name()` is `Node.ID().Name` <br>• errors and reasons keep their names (`ErrNoProc`, `ErrType`, `ReasonNoConnection`) | No proc change for these |
| D7 | Verified on its own, as pubsub is: a test per behaviour; a fuzz target over a `proctest` cluster that checks, once it settles, that every scope's copy is the union of each node's own members, and that a watcher's `Members` with its `Changed` adds up to the copy. Joins, leaves, exits, partitions, restarts and membership events come in any order. `docs/INVARIANTS.md` with **Guards** and the proc invariants each promise **Builds on**; coverage at 100%; mutation testing in two passes; bugs put back (`scripts/bugs.sh`) | No `spec/`, no pure core. A model comes if a bug put back escapes the fuzzer |
| D8 | The first tag is v0.1.0, requiring proc v0.2.1 | Never tag a version not meant to exist, as the proxy keeps it |
| D9 | `Config.Membership` is explicit: unset, a scope asks only `Peers` and the nodes that ask it. grpcproc's scope fell back to the node's own `Membership`, which proc's `Node` does not expose, and none is added | No proc release. The README says to pass the node's `Membership`, and `CHANGES.md` tells grpcproc's users who left it unset to pass it |
| D10 | No request for a group's members in v0.1.0. Besides its counts, a scope's inspect map lists each peer's state under `peer <node>`, as `Query`'s peers did. Anything on a node may send as the node, so a `Retry` counts only when it names a wait the scope has: from its node's PID, the node waited on and the wait's sequence, or, with no node, a membership watch that waits to start again | A console reads each scope's groups, members and watchers as counts, and its peers by name and state. The map grows with the scope's nodes, tens to a few thousand |
| D11 | A scope that restarts while its node runs keeps the node's incarnation, so Syncs and Updates are fenced by the relay they come over, not the incarnation: a Sync counts over a relay no older than the one the last came over, its parts over the relay of its first, and an Update over the relay of the Sync that counted. The fence lasts as long as the node's peer: one forgotten and asked again takes the first Sync that comes, until its scope's own, which the new relay's hello brings. Found by the fuzzer in Phase 2's first runs, and a fix of grpcproc's (`CHANGES.md`) | It rests on a node's process ids growing in spawn order, as `newer` did already: proc's `nextID` keeps it, and proc does not promise it yet. DESIGN is to name it, and proc's PID doc to say so |

## Open questions

A question goes here with its default until decided and the phase that
settles it, and moves to the decisions once settled.

None is open.

## Phase 0: bootstrap

1. The public GitHub repository `braid-services/groups`.
2. `go.mod`: `module braid.services/groups`, `go 1.27.1`; `doc.go`, the
   package clause and its doc.
3. `LICENSE` (MIT), pubsub's `.golangci.yml`, a README that points here.
4. `CLAUDE.md`: pubsub's working rules, with D2's design and D7.
5. CI: gofmt, vet, lint, tests, `buf lint` and stale generated code.
6. braid.services serves `braid.services/groups` (D1).

Done when CI runs on the empty module, and
`GOPROXY=direct go list -m braid.services/groups@main` resolves from a
module outside the repository.

## Phase 1: the port

- The wire, `braid.groups.v1` (D3, D5).
- The scope, its relays and its membership watch, adapted (D6):
  `Start`, `Join`, `Leave`, `Members`, `Local`, `Groups`, `Watch` and
  `Cancel`, and the inspect map.
- grpcproc's 18 tests of behaviour, on `proctest` and `synctest`; its
  relay test and `TestScale` too.
- scope.go read against grpcproc's README and DESIGN, claim by claim. Each
  finding is fixed, with a test, and listed in `CHANGES.md`.

Done when every behaviour of the original that D2 keeps has a test,
coverage is 100% in CI, and a three-node `proctest` cluster:
- has members joined on two nodes listed on the third;
- drops a node's members when it is partitioned away, and has them again
  once the partition heals;
- syncs again after a scope restarts;
- tells a watcher of a member's exit and of its node's partition.

## Phase 2: verification

D7's fuzz target in CI's corpus, and nightly. `scripts/bugs.sh` puts each
bug back in turn, and a test or the fuzzer must find it:
- `updateBeforeSync`: an Update counts before the sender's Sync;
- `olderSync`: a Sync of an older incarnation replaces a newer one's
  members;
- `partWithoutStart`: a part of a Sync counts without its first;
- `keptOnLost`: a lost node's members stay;
- `noResync`: a Hello from a node already reached sends no Sync;
- `exitUntold`: a member's exit is not told to the other nodes;
- `watchedTwice`: a process with two watches of a group gets each change
  twice;
- `helloDropped`: a Hello while the relay asks is forgotten, so the node
  waits out its Retry.

`docs/INVARIANTS.md` and `scripts/invariants.sh`; mutation testing weekly.

Done when the fuzzer runs a night clean, every bug is caught, and
neither mutation pass leaves a survivor unexplained.

## Phase 3: documentation

- The README: scopes, joining and leaving, reading and watching, between
  nodes, inspection, what passing the node's `Membership` does (D9).
- The package doc.
- `docs/DESIGN.md`, from grpcproc's section, with D5 and D6.
- The site's page for the module, `src/docs/groups.md`.

Done when each claim of the README, the package doc and `docs/DESIGN.md`
has been checked against the code.

## Phase 4: release v0.1.0

`RELEASING.md`, as pubsub's, with the nightly fuzz and the bugs put back
among the slow checks. `CHANGES.md` for v0.1.0: how to move from
grpcproc's `groups`. v0.1.0 is tagged when no question is left open, every
check passes on the commit tagged, and what cites this file stands without
it, since it is deleted at the tag.

The site's prerelease note goes.

## After

- A request for a group's members, if a console needs one (D10).
- Global names (proc's `Names`) kept in a scope, if no store serves them.
