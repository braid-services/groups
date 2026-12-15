#!/usr/bin/env bash
# Puts each bug listed below back, one at a time, with go test -overlay, and
# checks that it is caught. The tree is not touched. It
# exits 0 only when every bug is caught.
#
#   scripts/bugs.sh             each bug: the package's tests fail, and
#                               which did
#   scripts/bugs.sh fuzz [time] each bug the fuzzer is to find (its promises
#                               are not -): FuzzScopes breaks one of them, in
#                               one of 20 replays of the
#                               tracked corpus, or else, when they all pass,
#                               by fuzzing within time (default 10m), in a
#                               copy of the tree whose corpus passes 20
#                               replays, each bug from the tracked corpus
#                               alone
#   scripts/bugs.sh list [fuzz] the names of the bugs, or of those the
#                               fuzzer is to find
#
# BUGS, a comma-separated list of names, puts only those back.
set -uo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
mode=${1:-tests}
fuzztime=${2:-10m}
fuzzonly=false
usage() {
  echo "usage: scripts/bugs.sh [tests | fuzz [time] | list [fuzz]]" >&2
  exit 2
}
# A positive duration, 1.5m or 2h30m say, or a count of runs, 20x.
duration='^(([0-9]+(\.[0-9]*)?|\.[0-9]+)(ms|s|m|h))+$|^[1-9][0-9]*x$'
[ $# -le 2 ] || usage
case $mode in
tests) [ $# -le 1 ] || usage ;;
fuzz) [[ $fuzztime =~ $duration && $fuzztime =~ [1-9] ]] || usage ;;
list)
  case ${2:-} in
  "") ;;
  fuzz) fuzzonly=true ;;
  *) usage ;;
  esac
  ;;
*) usage ;;
esac
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
failures=0

fail() {
  echo "FAIL $*"
  failures=$((failures + 1))
}

# corpus resets the copy's fuzz corpus to the files git tracks.
corpus() {
  rm -rf "$tree/testdata/fuzz" "$GOCACHE/fuzz"
  git -C "$root" ls-files -z testdata/fuzz | (cd "$root" && xargs -0 -I{} rsync -R {} "$tree/")
}

tree=$root
if [ "$mode" = fuzz ]; then
  tree=$tmp/tree
  rsync -a --exclude .git --exclude .claude --exclude 'go.work*' --exclude testdata/fuzz "$root/" "$tree/"
  export GOWORK=off GOCACHE=$tmp/gocache
  corpus
  if ! (cd "$tree" && go test -count=20 -run '^FuzzScopes$' .) >"$tmp/clean.txt" 2>&1; then
    echo "FAIL the corpus fails with no bug put back"
    tail -20 "$tmp/clean.txt"
    exit 1
  fi
fi

ran=,
# bug <name> <promises> <file> <perl substitution>: the file with the
# substitution made must build, and be caught: by a test that fails, or
# with fuzz, by FuzzScopes breaking one of promises, a |-separated list,
# or - for none.
bug() {
  local name=$1 promises=$2 file=$tree/$3 expr=$4
  if [ "$mode" = list ]; then
    $fuzzonly && [ "$promises" = - ] || echo "$name"
    return 0
  fi
  [[ -z ${BUGS:-} || ,$BUGS, == *,$name,* ]] || return 0
  ran=$ran$name,
  if [ "$mode" = fuzz ] && [ "$promises" = - ]; then
    echo "skip $name: a test is to find it, not the fuzzer"
    return 0
  fi
  perl -0pe "$expr" "$file" >"$tmp/$name.go"
  if cmp -s "$file" "$tmp/$name.go"; then
    fail "$name: the substitution matched nothing"
    return
  fi
  printf '{"Replace": {"%s": "%s"}}' "$file" "$tmp/$name.go" >"$tmp/overlay.json"
  # FuzzScopes fails with the promises it saw broken, as a quoted list of
  # "Name: how"; any other failure is not a catch.
  local caught='--- FAIL'
  [ "$mode" != fuzz ] || caught="\"($promises): "
  local start=$SECONDS
  if [ "$mode" = fuzz ]; then
    corpus # nothing the last bug's fuzzing found
    # The corpus 20 times, every replay run, so that any one may break the
    # bug's promise; then the fuzzer if they all passed, as it stops at the
    # first input that fails.
    (cd "$tree" && go test -count=20 -run '^FuzzScopes$' -overlay "$tmp/overlay.json" .) >"$tmp/$name.txt" 2>&1
    if ! grep -q -- '--- FAIL\|build failed\|setup failed' "$tmp/$name.txt"; then
      (cd "$tree" && go test -run '^$' -fuzz '^FuzzScopes$' -fuzztime "$fuzztime" -overlay "$tmp/overlay.json" .) >>"$tmp/$name.txt" 2>&1
    fi
  else
    (cd "$tree" && go test -race -count=1 -overlay "$tmp/overlay.json" .) >"$tmp/$name.txt" 2>&1
  fi
  if grep -qE -- "$caught" "$tmp/$name.txt"; then
    echo "ok   $name ($((SECONDS - start)) s)"
    if [ "$mode" = fuzz ]; then
      grep -m1 -oE "\"($promises): ([^\"\\\\]|\\\\.)*\"" "$tmp/$name.txt" | sed -E 's/^"/       /; s/"$//'
    else
      sed -n 's/^--- FAIL: \([A-Za-z0-9_]*\).*/\1/p' "$tmp/$name.txt" | sort -u | paste -sd ' ' - | sed 's/^/       /'
    fi
  elif grep -q 'build failed\|setup failed' "$tmp/$name.txt"; then
    fail "$name: does not build"
    cat "$tmp/$name.txt"
  elif grep -q -- '--- FAIL' "$tmp/$name.txt"; then
    fail "$name: failed otherwise"
    grep -m5 -- 'panic\|--- FAIL\|_test.go' "$tmp/$name.txt"
  else
    fail "$name: not caught"
    tail -3 "$tmp/$name.txt"
  fi
}

scope=scope.go
groups=groups.go

# I01
# A member's exit is not told to the other nodes.
bug exitUntold Copy $scope 's/\t\ts\.tell\(false, left\)\n\t\treturn\n/\t\treturn\n/'
# A Hello from a node already reached sends no Sync.
bug noResync 'Copy|Peers' $scope 's/\tcase pr\.reached == from:\n\t\ts\.sync\(pr\)\n/\tcase pr.reached == from:\n/'
# Each part of a Sync is taken as the whole of it.
bug syncPartsAlone - $scope 's/More: i < len\(parts\)-1/More: false/'
# A Sync or an Update goes in one part, however large.
bug oneBigPart - $scope 's/\t\t\tn := \(syncBudget - size - len\(group\)\) \/ 10\n/\t\t\tn := len(rest)\n/'

# I02
# An Update counts before the sender's Sync.
bug updateBeforeSync - $scope 's/\tif pr\.scope\.IsZero\(\) \|\| from != pr\.via \{\n/\tif pr.members == nil {\n\t\tpr.members = map[string]map[proc.PID]struct{}{}\n\t}\n\tif !pr.scope.IsZero() \&\& from != pr.via {\n/'
# An Update counts over any relay of the incarnation whose Sync counted: a
# scope that ended, of the same incarnation, is heeded.
bug updateOfEndedScope Copy $scope 's/\tif pr\.scope\.IsZero\(\) \|\| from != pr\.via \{/\tif pr.scope.IsZero() || from.Incarnation != pr.via.Incarnation {/'
# A Sync counts over a relay older than the one the last came over.
bug syncOfEndedScope Copy $scope 's/case b\.GetFirst\(\) && \(newer\(pr\.via, from\) \|\| /case b.GetFirst() \&\& (/'
# A Sync's first part over a relay older than one whose Sync is under way
# starts it again.
bug olderFirstMidSync - $scope 's/ \|\| newer\(pr\.incomingVia, from\)\)/)/'
# A part of a Sync counts over another relay than its first's.
bug partOverAnotherRelay - $scope 's/ \|\| from != pr\.incomingVia:/:/'
# A Sync of an older incarnation replaces a newer one's members.
bug olderSync - $scope 's/\tif s\.saw\(from\.Node, pr, from\.Incarnation\) \{\n\t\tpr\.incoming, /\tif s.saw(from.Node, pr, from.Incarnation) \&\& false {\n\t\tpr.incoming, /'
# A part of a Sync counts without its first.
bug partWithoutStart - $scope 's/\tcase pr\.incoming == nil \|\| from != pr\.incomingVia:\n\t\treturn[^\n]*\n/\tcase pr.incoming == nil:\n\t\tpr.incoming, pr.incomingVia = map[string]map[proc.PID]struct{}{}, from\n\tcase from != pr.incomingVia:\n\t\treturn\n/'
# A Sync that joins as many as it drops changes nothing.
bug equalChangeDropped - $scope 's/\tif len\(joined\)\+len\(left\) == 0 \{/\tif len(joined) == len(left) {/'

# I03
# A lost node's members stay.
bug keptOnLost Copy $scope 's/\ts\.dropPeer\(pr\)\n\ts\.prune\(\)\n/\ts.prune()\n/'
# A Hello while the relay asks is forgotten, so the node waits out its
# Retry.
bug helloDropped - $scope 's/\t\tif newer\(from, pr\.hailed\) \{\n\t\t\tpr\.hailed = from\n\t\t\}\n//'
# A node lost again waits no longer than the first time.
bug noBackoff - $scope 's/\tw\.failures\+\+\n//'
# A node that cannot be reached is absent, not unreachable.
bug cutIsAbsent - $scope 's/\tcut := reason == proc\.ReasonNoConnection\n/\tcut := false\n/'
# A Hello to no scope, or refused, is taken for a node that cannot be
# reached.
bug refusedIsCut - $scope 's/\t\t\treason := err\.Error\(\) \/\/ no scope, or one that refused: absent\n/\t\t\treason := proc.ReasonNoConnection\n/'
# A node that asked this one, and cannot be reached for long, is kept.
bug askerKept - $scope 's/if !cut \|\| w\.failures > maxBackoff \{/if !cut {/'
# A relay that cannot send goes on.
bug relayGoesOn - $scope 's/\t\t\tcase p\.SendTo\(to, m\.Body\) != nil:/\t\t\tcase p.SendTo(to, m.Body) != nil \&\& false:/'
# A node that only asked this one is forgotten after four tries in vain.
bug forgottenEarly - $scope 's/w\.failures > maxBackoff \{/w.failures >= maxBackoff {/'
# A Found or a Lost from a relay that is no longer the node's counts.
bug staleRelayHeard - $scope 's/if pr := s\.peers\[node\]; pr != nil && pr\.relay == from \{/if pr := s.peers[node]; pr != nil {/'
# A node with no relay that writes is not asked again.
bug writesIgnored - $scope 's/func \(s \*scope\) wrote\(node string\) \{.*?\n\}/func (s *scope) wrote(string) {}/s'
# A hello that names no scope of the node's is taken for an older one's.
bug noScopeHelloIgnored - $scope 's/if from\.Incarnation != 0 && from\.Incarnation < s\.known\(node, pr\) \{/if from.Incarnation < s.known(node, pr) {/'
# A relay that watched another scope than the last Sync's, a newer one or
# one before any Sync, which ended, is followed at once, its members kept.
bug newerScopeFollowed - $scope 's/if !scope\.IsZero\(\) && newer\(pr\.scope, scope\) \{/if !scope.IsZero() \&\& scope != pr.scope {/'
# A relay that watched an older scope than the last Sync's is a loss.
bug olderScopeDropped - $scope 's/(\t\t\/\/ It watched an older scope than the one whose members these are\.\n)\t\ts\.connect\(node, pr\)\n\t\treturn\n/$1/'
# Membership's news of a newer incarnation keeps the older's members.
bug newsKeepsMembers - $scope 's/\t\t\ts\.dropPeer\(pr\)\n\t\t\ts\.replace\(node, pr\)/\t\t\ts.replace(node, pr)/'
# The wait of a node whose relay ran long is dropped as over for long.
bug ownWaitPruned - $scope 's/return s\.peers\[n\] == nil && s\.over\(w\)/return s.over(w)/'
# Waits over for long are dropped while a relay to their node waits on
# its Hello.
bug othersWaitsPruned - $scope 's/return s\.peers\[n\] == nil && s\.over\(w\)/return (s.peers[n] == nil || !s.peers[n].relay.IsZero()) \&\& s.over(w)/'
# A hello from an older incarnation of a forgotten node asks it at once.
bug forgottenIncIgnored - $scope 's/if from\.Incarnation != 0 && from\.Incarnation < s\.known\(node, pr\) \{/if pr != nil \&\& from.Incarnation != 0 \&\& from.Incarnation < pr.incarnation {/'
# A Retry too long to take 32 times overflows.
bug retryUnbounded - $groups 's/\tcfg\.Retry = min\(cfg\.Retry, time\.Duration\(math\.MaxInt64\)>>maxBackoff\)\n/\t_ = math.MaxInt64\n/'
# A forgotten node's wait is dropped while it still runs, when another
# node is lost.
bug runningWaitsPruned - $scope 's/return s\.peers\[n\] == nil && s\.over\(w\)/return s.peers[n] == nil/'
# A node forgotten while a relay to it runs was asked when its last wait
# was over.
bug forgetKeepsTime - $scope 's/\t\tw\.until = time\.Now\(\) \/\/ asked until now\n/\t\t_ = w\n/'
# A node forgotten keeps no incarnation unless it was lost.
bug forgetKeepsInc - $scope 's/\tw := s\.wait\(node\)\n\tw\.inc = max\(w\.inc, pr\.incarnation\)\n\ts\.locked/\tw := s.wait(node)\n\ts.locked/'
# A forgotten node's wait is not dropped when another node is lost.
bug lostUnpruned - $scope 's/\ts\.prune\(\)\n\ts\.outlasted\(node, pr\)\n/\ts.outlasted(node, pr)\n/'
# A forgotten node's wait is not dropped when another node is forgotten.
bug forgetUnpruned - $scope 's/(func \(s \*scope\) forget\(node string, pr \*peer\) \{\n)\ts\.prune\(\)\n/$1/'
# A new peer knows no incarnation of its node's.
bug unseeded - $scope 's/\tif w := s\.waits\[node\]; w != nil \{\n\t\tpr\.incarnation = w\.inc [^\n]*\n\t\}\n//'
# A hello may name a scope of a newer incarnation than its sender's.
bug futureScopeTaken - $scope 's/from\.Node != node \|\| from\.Incarnation > m\.From\.Incarnation/from.Node != node/'
# A newer incarnation keeps the older's count of losses.
bug newerKeepsCount - $scope 's/\t\tif w := s\.waits\[node\]; w != nil && pr\.incarnation != 0 \{\n\t\t\tw\.failures = 0\n\t\t\}\n//'
# The first incarnation found starts the count over.
bug firstFoundResets - $scope 's/w != nil && pr\.incarnation != 0 \{/w != nil {/'
# A node asked during its wait starts its count over.
bug askResets - $scope 's/\t\tif w != nil && s\.over\(w\) \{/\t\tif w != nil {/'
# A node asked again long after its wait keeps its count.
bug oldWaitKept - $scope 's/\t\tif w != nil && s\.over\(w\) \{\n\t\t\tw\.failures = 0 \/\/ not asked for long\n\t\t\}\n//'
# A relay that another follows at once keeps the count of losses, however
# long it lasted.
bug replaceKeepsCount - $scope 's/(func \(s \*scope\) connect\(node string, pr \*peer\) \{\n)\ts\.outlasted\(node, pr\)\n/$1/'
# A relay whose node is forgotten keeps the count of losses, however long
# it lasted.
bug forgetKeepsCount - $scope 's/\t\t_ = s\.p\.Exit\(pr\.relay, proc\.ReasonShutdown\)\n\t\ts\.outlasted\(node, pr\)\n/\t\t_ = s.p.Exit(pr.relay, proc.ReasonShutdown)\n/'

# I04
# Join takes a process of another node.
bug joinsAnyNode Refused $scope 's/\t\tif !s\.local\(pid\) \{\n\t\t\treturn ErrNotLocal\n\t\t\}\n//'
# Join takes a process that has exited.
bug joinsExited Refused $scope 's/\t\tif _, ok := s\.n\.Process\(pid\); !ok \{\n\t\t\treturn proc\.ErrNoProc\n\t\t\}\n//'
# Watch takes a process of another node.
bug watchesAnyNode - $scope 's/\tcase !s\.local\(m\.From\):\n\t\ts\.reply\(m, nil, ErrNotLocal\)\n\t\treturn\n//'
# Watch accepts a mailbox of the wrong type or one that can overflow.
bug watchWrongType Refused $groups 's/if !p\.Accepts\(&groupsv1\.Changed\{\}\) \{/if false {/'
bug watchBounded Refused $groups 's/if info\.Mailbox\.Limit != 0 \{/if false \&\& info.Mailbox.Limit != 0 {/'
# A Watch whose ctx ended while the scope took it stays.
bug givenUpKept - $groups 's/\t\tif ctx\.Err\(\) != nil \{\n\t\t\t\/\/ The scope may have taken it all the same\./\t\tif false {\n\t\t\t\/\/ The scope may have taken it all the same./'

# I05
# A process with two watches of a group gets each change twice.
bug watchedTwice Watched $scope 's/\tfor pid := range s\.watching\[group\] \{\n\t\t_ = s\.p\.SendTo\(pid, note\)\n\t\}/\tfor pid := range s.watching[group] {\n\t\tfor range s.watchers[pid].ids[group] {\n\t\t\t_ = s.p.SendTo(pid, note)\n\t\t}\n\t}/'
# An Unwatch changes nothing.
bug unwatchIgnored Cancel $scope 's/\tw := s\.watchers\[from\]\n\tif w == nil \{/\tw := s.watchers[from]\n\tif true || w == nil {/'
# A watcher that exits stays a watcher of all but one of its groups.
bug exitLeavesWatches - $scope 's/(\t\tfor group := range w\.ids \{\n\t\t\tremove\(s\.watching, group, d\.PID\)\n)/$1\t\t\tbreak\n/'
# A Down of a member's PID is taken as the member's, whatever its ref.
bug memberDownByAnyRef - $scope 's/if w := s\.joined\[d\.PID\]; w != nil && w\.ref == d\.Ref \{/if w := s.joined[d.PID]; w != nil {/'

# I06
# A watch does not monitor its scope.
bug watchUnmonitored WatchEnd $groups 's/Ref: p\.Monitor\(sc\.pid\)/Ref: proc.Ref{}/'

# I07
# The scope keeps reading the caller's slice after Start.
bug sharedPeers - $groups 's/\tcfg\.Peers = slices\.Clone\(cfg\.Peers\)\n//'
# Unlisting cancels a retry owed to the other node.
bug unlistDropsAnswer 'Copy|Peers' $scope 's/ && !pr\.answering && pr\.relay\.IsZero\(\)/ \&\& pr.relay.IsZero()/'
# A node Peers names is forgotten when Membership says it is gone.
bug pinnedForgotten - $scope 's/\tcase !b\.GetUp\(\) && !pr\.pinned:/\tcase !b.GetUp():/'
# A new membership watch's list adds to the last.
bug listsAdd - $scope 's/\tfor node, pr := range s\.peers \{\n\t\ts\.unlist\(node, pr\)\n\t\}\n//'
# Membership reporting the incarnation a node is known to have ends its
# wait.
bug sameIncNow - $scope 's/s\.declare\(node, false, inc > known\)/s.declare(node, false, inc >= known)/'
# The incarnation a relay finds is not taken as the node's.
bug foundUnseen - $scope 's/\ts\.saw\(node, pr, scope\.Incarnation\)\n\tif newer\(pr\.hailed, scope\) \{/\tif newer(pr.hailed, scope) {/'
# Membership's news of a newer incarnation leaves a relay to an older one
# running.
bug newsKeepsRelay - $scope 's/\t\tif pr != nil && !pr\.relay\.IsZero\(\) && known != 0 && inc > known \{\n(\t\t\t[^\n]*\n)+\t\t\}\n//'
# Any report of a node Select takes replaces a relay that runs to it.
bug anyNewsReplaces - $scope 's/if pr != nil && !pr\.relay\.IsZero\(\) && known != 0 && inc > known \{/if pr != nil \&\& !pr.relay.IsZero() {/'
# A node that waits is asked at once when Membership reports it up, or it
# writes.
bug writeEndsWait - $scope 's/\tcase !now && w != nil && w\.timer != nil:/\tcase false:/'
# A hello records no incarnation.
bug helloUnrecorded - $scope 's/\ts\.saw\(node, pr, from\.Incarnation\)\n//'
# A report Select does not take records its incarnation.
bug unselectedRecorded - $scope 's/(\t\t\/\/ Not taken by Select any more, or gone though Peers names it\.\n)(\t\ts\.unlist\(node, pr\))/$1\t\ts.saw(node, pr, inc)\n$2/'
# Membership's news of a member with no name has it asked.
bug namelessAsked - $scope 's/\tcase node == "":\n\t\t[^\n]*\n//'
# A scope starts with an empty name in Peers.
bug emptyPeerStarts - $groups 's/\tif slices\.Contains\(cfg\.Peers, ""\) \{\n[^\n]*\n\t\}\n//'

# I08
# A scope that ends leaves its waits running.
bug waitsOutlive - $scope 's/\t\tfor _, w := range s\.waits \{\n\t\t\tw\.stop\(\)\n\t\t\}\n//'
# A scope that ends leaves the wait to watch again running.
bug rewatchOutlives - $scope 's/\t\tif s\.rewatch != nil \{\n\t\t\ts\.rewatch\.Stop\(\)\n\t\t\}\n//'

# I09
# A Retry with another sequence than its wait's ends the wait.
bug anySeq - $scope 's/w != nil && w\.timer != nil && w\.seq == seq \{/w != nil \&\& w.timer != nil {/'
# A Retry with no node starts the membership watch, whether it waits to or
# not.
bug anyRewatch - $scope 's/\t\tif s\.rewatch != nil \{\n\t\t\ts\.rewatch\.Stop\(\)\n\t\t\ts\.rewatch = nil\n/\t\t{\n/'
# A wait's sequence is counted per wait: one made again repeats it.
bug perWaitSeq - $scope 's/\ts\.seq\+\+ [^\n]*\n\tw\.seq, w\.until = s\.seq,/\tw.seq, w.until = w.seq+1,/'
# Every wait has the same sequence.
bug oneSeq - $scope 's/\ts\.seq\+\+ [^\n]*\n//'

# I10
# The inspect map names no peer.
bug inspectNoPeers - $scope 's/\t\tinfo\["peer "\+node\] = pr\.state\.String\(\)\n/\t\t_ = node\n/'

[ "$mode" != list ] || exit 0
bugs=${BUGS:-}
for name in ${bugs//,/ }; do
  [[ $ran == *,$name,* ]] || fail "$name: no such bug"
done
[ "$failures" -eq 0 ] && echo "ok: every bug caught" || echo "$failures failed"
[ "$failures" -eq 0 ]
