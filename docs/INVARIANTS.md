# Invariants

What `groups` promises, a section each, as the code keeps it now. Each says
where the code keeps the promise, the invariants of
[proc](https://github.com/braid-services/proc/blob/main/docs/INVARIANTS.md)
it **Builds on**, and which tests fail when it does not: every test named
under **Guards** failed when the invariant was broken on purpose (the edit
is under **Broken on purpose**), and says so in the line above its func
(`// Guards I07.`). **FuzzScopes** names the promises its checker reports
broken, `"Name: how"`. `scripts/invariants.sh` fails CI when no test
guards an invariant, a guard names none, two sections share an ID, or a
section's **Guards** item differs from the tests marked for it.

IDs are stable: an invariant that goes keeps its number retired, and a new
one takes the next.

`scripts/bugs.sh` puts each break back in turn and runs `go test -race`
over the package with it. FuzzScopes finds each break marked for it too.
Where given, the time includes the build, from a run of `scripts/bugs.sh
fuzz` on 14 CPUs shared with other work. The script
replays the corpus in `testdata` and then fuzzes from it, each bug alone.
The fuzzer's runs are random: a time is one run's.

- [I01](#i01-every-nodes-copy-is-the-union-of-what-the-nodes-it-reaches-have-joined): Every node's copy is the union of what the nodes it reaches have joined
- [I02](#i02-a-nodes-members-are-what-its-running-scope-said-last): A node's members are what its running scope said last
- [I03](#i03-a-node-lost-is-dropped-and-asked-again): A node lost is dropped, and asked again
- [I04](#i04-join-leave-and-watch-take-only-the-scope-nodes-processes): Join, Leave and Watch take only the scope node's processes
- [I05](#i05-a-watcher-hears-each-change-once-until-its-last-cancel): A watcher hears each change once, until its last Cancel
- [I06](#i06-a-watch-ends-with-the-down-of-its-ref): A watch ends with the Down of its Ref
- [I07](#i07-peers-and-membership-say-which-nodes-are-asked): Peers and Membership say which nodes are asked
- [I08](#i08-nothing-a-scope-timed-reaches-it-after-it-ends): Nothing a scope timed reaches it after it ends
- [I09](#i09-a-retry-counts-only-for-a-wait-the-scope-has): A Retry counts only for a wait the scope has
- [I10](#i10-the-inspect-map-names-each-peers-state): The inspect map names each peer's state

## I01 Every node's copy is the union of what the nodes it reaches have joined

Once the cluster is whole and quiet, `Members` and `Groups` on each node
list, for each group, the processes joined to it on every node whose scope
it reaches, its own included, and no others: each until it leaves or
exits. `Local` lists the node's own.

- **Enforced by:** a scope sends its own members over its relay to each
  node whose scope the relay found, as a Sync in parts (`sync`), and again
  when that node's relay says hello (`hello`); then each join, leave and
  exit, as an Update (`tell`). A peer's members are its last Sync and the
  Updates since (`synced`, `updated`), and the copy is their union with
  the scope's own (`changed`). `split` cuts a Sync or an Update into parts
  that any link takes, however many members
- **Builds on:** proc's I01 (per-sender order), I21 (a monitor fires once,
  when it is due)
- **Guards:** FuzzScopes, TestConcurrentReads, TestMembersAcrossNodes,
  TestMembership, TestMonitorsLetGo, TestPartsFitALink, TestReplaced,
  TestReverseRetry, TestSplit, TestSyncInParts, TestThreeNodes,
  TestUpdateInParts, TestWatch
- **FuzzScopes:** Copy, Own, Peers
- **Broken on purpose:** `exitUntold`, a member's exit not told to the
  other nodes: TestMembersAcrossNodes, TestPartsFitALink, TestThreeNodes,
  TestUpdateInParts, TestWatch; FuzzScopes (Copy, 22 s). `noResync`, a
  hello from a node already reached answered with no Sync:
  TestGoneWaitDropped, TestMembership, TestMembershipWhileWaiting,
  TestReplaced, TestReverseRetry, TestWaitDroppedOnLoss; FuzzScopes
  (Peers, 6 s).
  `syncPartsAlone`, each part of a Sync taken as the whole:
  TestPartsFitALink, TestSyncInParts. `oneBigPart`, a Sync or an Update in
  one part, however large: TestPartsFitALink, TestSplit. `leaverKept`, a
  process in no group any more not forgotten, so joined again unwatched:
  TestMonitorsLetGo.

## I02 A node's members are what its running scope said last

A node's part of the copy is what its scope sent last over the relay that
brings it: its last Sync, whole, and the Updates after it. A Sync of an
older incarnation than the node is known to have, or over an older relay
than the last Sync came over, a part of a Sync without its first or over
another relay than its first's, and an Update before a Sync or over
another relay than the Sync's, change nothing. So a scope that ended, even
of the incarnation its successor runs in, does not speak for it. A node
forgotten and asked again starts afresh: a late Sync of an ended scope may
count until its successor's, which the new relay's hello brings, replaces
it.

- **Enforced by:** `synced` takes a Sync's first part only over a relay no
  older than `replica.via` and `replica.incomingVia`, its other parts only
  over `incomingVia`, and drops one of an older incarnation (`saw`);
  `updated` takes an Update only over `via`, once a Sync counted. `newer`
  orders relays by incarnation, then id
- **Builds on:** proc's I01 (per-sender order), I09 (an older incarnation
  is fenced for good), I44 (process ids grow in spawn order)
- **Guards:** FuzzScopes, TestOlderIncarnation, TestStrayWritesAfterDrop,
  TestStrays, TestSyncOfAnEndedScope, TestSyncPartsOverOneRelay,
  TestUpdateBeforeSync, TestUpdateOfAnEndedScope
- **FuzzScopes:** Copy
- **Broken on purpose:** `updateBeforeSync`, an Update counted before the
  sender's Sync: TestStrayWritesAfterDrop, TestUpdateBeforeSync.
  `updateOfEndedScope`, an Update counted over any relay of the
  incarnation: TestStrays, TestUpdateOfAnEndedScope; FuzzScopes (Copy, 9
  s). `syncOfEndedScope`, a Sync counted over a relay older than the last
  one's: FuzzScopes, TestSyncOfAnEndedScope; FuzzScopes (Copy, 2 s).
  `olderFirstMidSync`, a Sync begun again over a relay older than the one
  whose Sync is under way, and `partOverAnotherRelay`, a part counted over
  another relay than its first's: TestSyncPartsOverOneRelay. `olderSync`,
  a Sync of an older incarnation counted: TestOlderIncarnation.
  `partWithoutStart`, a part counted without its first:
  TestStrayWritesAfterDrop, TestStrays. `equalChangeDropped`, a Sync that
  joins as many as it drops taken as no change: TestSyncPartsOverOneRelay.

## I03 A node lost is dropped, and asked again

A node whose scope its relay does not reach, or no longer watches, or
cannot send to, has its members dropped at once. Its peer is `unreachable`
when there is no connection, and `absent` when it runs no scope or refuses
the Hello. It is asked again `Config.Retry` later, twice as late with each
loss in a row up to 32 times, the count starting over once it is learned
to have an incarnation newer than one known; at once when it says hello,
even while a relay to it still asks, unless the hello names a scope of an
older incarnation than the node is known to have, forgotten or not; a
hello naming a scope of a newer incarnation than its sender's names none.
A relay that reaches the node's scope and stays longer than the wait
before it starts the count over, however it ends, as does asking the node
again once it has gone unasked for 32 times `Retry`; a relay that waits
long on its Hello does not. A relay that watched an older scope than the
one whose Sync counted last is followed at once by another, with no loss;
one that watched a newer scope, which ended before its Sync came, is a
loss as any. Membership's news of an incarnation newer than one the node
is known to have, of a node `Select` takes, drops its members at once, as
a loss does. Only the relay that runs to a node says it is lost. A node
this one does not ask, gone, or out of reach for long, is forgotten until
it writes again, and then asked once its wait is over; the wait keeps its
newest incarnation and its count until the node has gone unasked for 32
times `Retry` and another is lost or forgotten.

- **Enforced by:** the relay ends with a `Lost` when its Hello fails, the
  scope it watches goes, or a send fails (`relay`); `lost` drops the
  peer's members and starts its wait; `hello` reaches a node at once, or
  keeps its scope in `connection.hailed` while the relay asks; `member`
  drops the members of an older incarnation; `outlasted` starts the count over;
  `reach` starts the count of a wait that is `over` over, and `saw` that
  of a newer incarnation; `release` keeps the node's incarnation in its
  wait, and `forget` when it was last asked, and `add` starts a new peer
  at it; `prune` drops old waits; `Start` bounds `Retry`
- **Builds on:** proc's I21 (a monitor fires once, when it is due), I36
  (an unanswered call fails with the sentinel)
- **Guards:** FuzzScopes, TestAbsent, TestAskerLostAndRevived,
  TestFirstFoundKeepsCount, TestForgottenOlderHello,
  TestForgottenRelayOutlastsWait, TestForgottenWaitOutlastsOtherLosses,
  TestForgottenWrites, TestFoundStartsCountOver, TestFutureHello,
  TestGoneOlderHello, TestGoneWaitDropped, TestHelloEndsWait,
  TestHelloKeepsCount, TestHelloRefused, TestHelloStartsCountOver,
  TestHelloTimesOut, TestHelloWhileAsking, TestHungRelayForgotten,
  TestHungRelayReplaced, TestLongestRetry, TestLostBeforeSync,
  TestLostOfANewerScope, TestLostOfAnOlderScope,
  TestLostWithWhatItsUpdatesAdded,
  TestNewerIncarnationWhileRelayRuns, TestRelayThatCannotSend,
  TestReplaced, TestReplacedRelayOutlastsWait, TestReplacedRelayUnheard,
  TestRestart, TestReverseRetry, TestRevivedOlderHello, TestShortRelays,
  TestSlowHellosBackOff, TestThreeNodes, TestUnreachable,
  TestWaitDroppedOnLoss, TestWaitsDropped, TestWriteWhileWaiting
- **FuzzScopes:** Copy, Peers
- **Broken on purpose:** `updateKeptOnLost`, a lost node's members kept if
  an Update added them: TestLostWithWhatItsUpdatesAdded. `keptOnLost`, all:
  TestAbsent, TestLostOfANewerScope, TestRestart,
  TestStrayWritesAfterDrop, TestThreeNodes, TestUnreachable; FuzzScopes
  (Copy, 10 s). `helloDropped`, a hello while the relay asks forgotten:
  TestHelloWhileAsking. `noBackoff`, a wait that does not grow:
  TestAskerLostAndRevived, TestFirstFoundKeepsCount, TestHelloKeepsCount,
  TestHungRelayForgotten, TestShortRelays, TestSlowHellosBackOff.
  `askerKept`, a node that only asked kept while out of reach:
  TestAskerLostAndRevived. `cutIsAbsent`, a node out of reach said absent:
  TestAskerLostAndRevived, TestHelloTimesOut, TestHungRelayForgotten,
  TestHungRelayReplaced, TestMembershipWhileWaiting, TestReplaced,
  TestReverseRetry, TestRevivedOlderHello, TestSlowHellosBackOff, TestUnreachable,
  TestUnselectedNewerReport. `refusedIsCut`, a Hello to no scope, or
  refused, taken for no connection: TestAbsent, TestEndStopsWaits,
  TestForgottenRelayOutlastsWait, TestForgottenWaitOutlastsOtherLosses,
  TestHelloKeepsCount, TestHelloRefused, TestInspect, TestLongestRetry,
  TestMembership, TestMembershipWhileWaiting, TestPeersAndMembership,
  TestPinnedGoneWhileWaiting, TestReplaced, TestReplacedRelayOutlastsWait,
  TestStaleRetry, TestStrays, TestWaitsDropped. `relayGoesOn`, a relay
  that cannot send going on: TestRelayThatCannotSend. `forgottenEarly`, a
  node that only asked forgotten after four tries in vain:
  TestAskerLostAndRevived. `staleRelayHeard`, a Found or a Lost from a
  relay no longer the node's heeded: TestHungRelayReplaced,
  TestReplacedRelayUnheard. `writesIgnored`, a node with no relay that
  writes not asked again: TestForgottenWaitOutlastsOtherLosses,
  TestForgottenWrites, TestRevivedOlderHello, TestStaleRetry,
  TestWaitsDropped, TestWriteWhileWaiting. `noScopeHelloIgnored`, a hello
  that names no scope of the node's taken for an older one's: TestHelloEndsWait.
  `olderScopeDropped`, a relay that watched an older scope than the last
  Sync's taken for a loss: TestLostOfAnOlderScope. `newerScopeFollowed`, a
  relay that watched another scope than the last Sync's, a newer one or
  one before any Sync, followed at once when it ended, the members kept:
  TestLostBeforeSync, TestLostOfANewerScope. `newsKeepsMembers`, an older
  incarnation's members kept on news of a newer:
  TestNewerIncarnationWhileRelayRuns. `replaceKeepsCount`, a relay that
  another follows at once keeping the count however long it lasted:
  TestReplacedRelayOutlastsWait. `forgetKeepsCount`, a relay whose node is
  forgotten keeping it: TestForgottenRelayOutlastsWait. `ownWaitPruned`,
  the wait of a node whose relay ran long dropped: TestHungRelayForgotten,
  TestSlowHellosBackOff. `othersWaitsPruned`, the waits of nodes other
  than the one lost, over for long, dropped while their relays ask:
  TestHungRelayForgotten, TestSlowHellosBackOff. `runningWaitsPruned`, a
  forgotten node's wait dropped while it runs when another node is lost:
  TestForgottenWaitOutlastsOtherLosses. `oldWaitKept`, a node asked again
  long after its wait keeping its count: TestWaitsDropped.
  `forgottenIncIgnored`, a hello from an older incarnation of a forgotten
  node asking it at once: TestForgottenOlderHello, TestGoneOlderHello.
  `retryUnbounded`, a Retry too long to take 32 times overflowing:
  TestLongestRetry. `askResets`, a node asked during its wait starting its
  count over: TestHelloKeepsCount, TestHungRelayForgotten.
  `forgetKeepsTime`, a node forgotten while a relay to it runs taken as
  unasked since its last wait: TestHungRelayForgotten. `forgetKeepsInc`, a
  node forgotten keeping no incarnation unless lost: TestGoneOlderHello.
  `forgetUnpruned`, no wait dropped as a node is forgotten:
  TestGoneWaitDropped. `lostUnpruned`, no wait dropped as a node is lost:
  TestWaitDroppedOnLoss. `unseeded`, a new peer knowing no incarnation of
  its node's: TestRevivedOlderHello. `futureScopeTaken`, a hello naming a
  scope newer than its sender: TestFutureHello. `newerKeepsCount`, a newer
  incarnation keeping the older's count: TestFoundStartsCountOver,
  TestHelloStartsCountOver, TestHungRelayReplaced. `firstFoundResets`, the
  first incarnation found starting the count over:
  TestFirstFoundKeepsCount.

## I04 Join, Leave and Watch take only the scope node's processes

`Join` and `Leave` take processes of the scope's node, of its current
incarnation, and `Watch` a caller of it, in a group whose name is 1 to
1024 bytes of valid UTF-8; `Join` takes only processes that run. Otherwise
they fail, changing nothing, with `ErrNotLocal`, `ErrGroup` or
`proc.ErrNoProc`, and `Watch` with `proc.ErrType` for a process whose
mailbox cannot take `*groupsv1.Changed`, even through `proc.Self`, or
`ErrBoundedMailbox` for one that can drop changes. A `Watch` whose ctx
ends first fails, and the scope forgets it.

- **Enforced by:** `join`, `leave` and `watch` check every process before
  any change (`local`, `validGroup`, `Node.Process`); `Watch` checks the
  mailbox's type and limit before it calls, and sends an `Unwatch` when
  its ctx ends
- **Builds on:** proc's I14 (the same type check through any view), I34
  (a process found exited has left the registry)
- **Guards:** FuzzScopes, TestRefusals, TestWatchGivenUp, TestWatchRefusals
- **FuzzScopes:** Refused
- **Broken on purpose:** `joinsAnyNode`, a Join of another node's process
  not refused as such: FuzzScopes, TestRefusals; FuzzScopes (Refused, 2
  s). `joinsExited`, a Join of a process that exited taken: FuzzScopes,
  TestRefusals; FuzzScopes (Refused, 1 s). `watchesAnyNode`, a Watch from
  another node taken: TestWatchRefusals. `watchWrongType` and `watchBounded`,
  a mailbox taken that can miss changes: TestWatchRefusals, FuzzScopes
  (Refused). `givenUpKept`, a Watch whose ctx ended while the scope took
  it kept: TestWatchGivenUp.

## I05 A watcher hears each change once, until its last Cancel

A watch's `Members`, and each `Changed` after it, add up to the group as
the scope's copy has it: a `Changed` joins only processes not in it, and
leaves only those in it. A process with several watches of a group gets
each change once. Once the scope takes the `Unwatch` of its last, or the
process's exit, it sends the process no more changes; those it sent
before stay in the mailbox.

- **Enforced by:** `watch` answers with the copy and adds the watcher in
  the same step; `changed` sends each change once to each process in
  `scope.watching`; `unwatch` takes the process out with its last watch,
  and `down` with all of them
- **Builds on:** proc's I01 (per-sender order), I35 (a reply comes after
  what its callee sent before it)
- **Guards:** FuzzScopes, TestMonitorsLetGo, TestSyncTellsEachChangeOnce,
  TestWatch, TestWatcherExits
- **FuzzScopes:** Watched, Cancel
- **Broken on purpose:** `watchedTwice`, a change sent once a watch:
  FuzzScopes, TestWatch; FuzzScopes (Watched, 1 s). `unwatchIgnored`, an
  Unwatch that changes nothing: FuzzScopes, TestWatch, TestWatchGivenUp;
  FuzzScopes (Cancel, 2 s). `exitLeavesWatches`, a watcher that exits kept
  as a watcher of all its groups but one, and `memberDownByAnyRef`, a Down
  of a member's PID taken as its member monitor's whatever its ref:
  TestWatcherExits. `syncUnsorted`, a group of both Syncs told of twice:
  TestSyncTellsEachChangeOnce. `exitedKept`, a Leave of a member that
  exited told as another: TestMonitorsLetGo.

## I06 A watch ends with the Down of its Ref

When the scope ends, each watch not cancelled receives the Down of its
`Ref`, after every `Changed` the scope sent. A watch whose `Cancel`
returned receives none.

- **Enforced by:** `Watch` monitors the scope once it is answered;
  `Cancel` demonitors it
- **Builds on:** proc's I02 (a process's last message comes before its
  Down), I21 (a monitor fires once, when it is due), I37 (no Down is
  received once demonitored)
- **Guards:** FuzzScopes, TestWatch
- **FuzzScopes:** WatchEnd
- **Broken on purpose:** `watchUnmonitored`, a watch with no monitor:
  FuzzScopes, TestWatch; FuzzScopes (WatchEnd, 2 s). `cancelMonitors`, a
  `Cancel` that leaves the monitor: TestWatch.

## I07 Peers and Membership say which nodes are asked

`Start` copies `Peers`. Every node it names is asked, whatever `Membership`
says. A node `Membership` reports up that `Select` takes is asked; one it
reports gone, that `Select` no longer takes, or that a new watch's list
leaves out, is asked no more unless `Peers` names it. A new list or a
change of selection does not cancel a retry owed to a node that asked
this one. A report of an incarnation older than one known changes
nothing, as does one naming no node; one `Select` does not take tells
nothing of its incarnation; `Start` refuses a `Peers` entry naming none.
Of a node `Select` takes, one of that incarnation leaves a node that waits
to be asked again waiting, even one forgotten meanwhile, and one of a
newer incarnation than one it is known to have, by a report `Select`
takes, a hello, the scope a relay finds or a Sync, has it asked at once,
its count of losses started over, by a new relay if one runs; no other
report replaces a relay. A watch that fails or ends starts again
`Config.Retry` later.

- **Enforced by:** `member`, `listing`, `unlist`, `forget` and `replace`;
  `interest.answering` records a request from the peer independently of the
  list; `hello` records the incarnation; `Start` checks and copies `Peers`;
  `down` starts the wait to watch again when the watch ends
- **Builds on:** nothing of proc's beyond its `Membership` interface
- **Guards:** FuzzScopes, TestHelloTellsIncarnation, TestLostBeforeSync,
  TestMembership, TestMembershipWhileWaiting, TestNamelessMember,
  TestNewerIncarnationWhileRelayRuns, TestPeersAndMembership,
  TestPinnedGoneWhileWaiting, TestRefusals, TestRelayKeptOnNews,
  TestReverseRetry, TestStartCopiesPeers, TestUnselectedNewerReport,
  TestWriteWhileWaiting
- **FuzzScopes:** Copy, Peers
- **Broken on purpose:** `sharedPeers`, the slice read after `Start`:
  TestStartCopiesPeers. `unlistDropsAnswer`, a retry owed to another node
  cancelled on unlisting: TestReverseRetry, TestWriteWhileWaiting,
  FuzzScopes (Copy, Peers).
  `pinnedForgotten`, a node `Peers` names forgotten
  when reported gone: TestPeersAndMembership, TestPinnedGoneWhileWaiting.
  `listsAdd`, a new watch's list added to the last: TestMembership.
  `writeEndsWait`, a node that waits asked at once when reported up or
  when it writes: TestForgottenWaitOutlastsOtherLosses,
  TestMembershipWhileWaiting, TestStaleRetry, TestStrays,
  TestWriteWhileWaiting. `sameIncNow`, a report of the incarnation the
  node is known to have ending its wait:
  TestMembershipWhileWaiting. `foundUnseen`, the incarnation a relay finds
  not taken as the node's: TestLostBeforeSync. `newsKeepsRelay`, a relay
  to an older incarnation kept on news of a newer: TestHungRelayReplaced,
  TestNewerIncarnationWhileRelayRuns. `anyNewsReplaces`, a relay replaced
  on any report of its node: TestHelloTellsIncarnation,
  TestRelayKeptOnNews. `helloUnrecorded`, a hello recording no
  incarnation: TestHelloStartsCountOver, TestHelloTellsIncarnation.
  `namelessAsked`, a nameless member asked: TestNamelessMember.
  `emptyPeerStarts`, an empty name in `Peers` taken: TestRefusals.
  `unselectedRecorded`, a report `Select` does not take recording its
  incarnation: TestUnselectedNewerReport.

## I08 Nothing a scope timed reaches it after it ends

A scope that ends stops every wait it started: before asking a node again,
and before watching `Membership` again.

- **Enforced by:** `run`'s deferred stop of `scope.waits` and
  `scope.rewatch`
- **Builds on:** nothing of proc's
- **Guards:** TestEndStopsWaits
- **Broken on purpose:** `waitsOutlive`, the waits not stopped, and
  `rewatchOutlives`, the wait to watch again not stopped:
  TestEndStopsWaits.

## I09 A Retry counts only for a wait the scope has

Anything on a node may send as the node. A `Retry` counts only from the
node's PID, naming a node the scope waits on with that wait's sequence, or
naming none while the membership watch waits to start again; any other
changes nothing.

- **Enforced by:** `handle` takes a `Retry` only from `Node.PID`; `retry`
  checks the wait's timer and its sequence, which no other wait of the
  scope has, or `scope.rewatch`
- **Builds on:** nothing of proc's
- **Guards:** TestRewatch, TestStaleRetry, TestStrays
- **Broken on purpose:** `anySeq`, a Retry of any sequence ending the
  wait: TestStaleRetry, TestStrays. `anyRewatch`, an empty Retry watching
  again whether or not it waits to: TestRewatch, TestStrays. `oneSeq`,
  every wait of the same sequence: TestStrays. `perWaitSeq`, a wait made
  again repeating a dropped one's sequence: TestStaleRetry.

## I10 The inspect map names each peer's state

A scope's inspect map, which `Node.Inspect` and the Inspector's
`GetProcess` return, holds its scope's name, the counts of its groups,
members, local members, watchers and peers, the count of peers in each
state under `peers <state>`, and each peer's state under `peer <node>`:
`syncing`, `synced`, `absent` or `unreachable`.

- **Enforced by:** `scope.inspect`, run on the scope's goroutine
- **Builds on:** proc's I41 (the map Inspect returns is the caller's)
- **Guards:** TestInspect
- **Broken on purpose:** `inspectNoPeers`, no `peer <node>`: TestInspect,
  and every test that reads a peer's state.
