#!/bin/sh
# Read-only observer for a dedicated rehearsal namespace, one logical cluster.
# Usage: watch-recovery.sh CONTEXT NAMESPACE SERVICE OUTPUT_DIRECTORY
set -eu
[ "$#" -eq 4 ] || exit 2
context=$1 ns=$2 service=$3 out=$4
[ -n "$context" ] && [ -n "$ns" ] && [ -n "$service" ] || exit 2
umask 077
mkdir "$out"
pids=
cleanup() {
    trap - EXIT INT TERM
    for p in $pids; do kill "$p" 2>/dev/null || :; done
    wait 2>/dev/null || :
    for resource in pods rhizaclusters services; do
        rm -f "$out/$resource.pipe"
    done
}
trap cleanup EXIT
trap 'exit 0' INT TERM
for resource in pods rhizaclusters services; do
    fifo=$out/$resource.pipe
    mkfifo "$fifo"
    kubectl --context "$context" -n "$ns" get "$resource" --watch --output-watch-events -o json >"$fifo" &
    pids="$pids $!"
    # Keep observation time distinct from object timestamps. Never log request
    # bodies, annotations, runtime profiles, or unfiltered status objects.
    jq --arg svc "$service" --unbuffered -c '
       .type as $event | .object |
       {ms:(now*1000|floor),event:$event,kind,name:.metadata.name,created:.metadata.creationTimestamp} +
       (if .kind=="Pod" then
          .metadata.labels["rhiza.mrchypark.dev/cluster-uid"] as $owner |
          select($owner!=null) |
          {owner:$owner,ready:([.status.conditions[]?|select(.type=="Ready")|.status][0]),
           started:.status.containerStatuses[0].state.running.startedAt,
           restarts:.status.containerStatuses[0].restartCount}
        elif .kind=="Service" then select(.metadata.name==$svc) |
          {owner:.spec.selector["rhiza.mrchypark.dev/cluster-uid"]}
        elif .kind=="RhizaCluster" then
          {uid:.metadata.uid,grace:.spec.failureGraceSeconds,
           phase:.status.authority.transition.phase,
           state:.status.authority.transition.state,
           completed:.status.recoveryHistory[-1].completedAt}
        else empty end)' <"$fifo" >"$out/$resource.jsonl" &
    pids="$pids $!"
done
while :; do
    sleep 1
    for p in $pids; do
        kill -0 "$p" 2>/dev/null || { echo "recovery watch ended early" >&2; exit 1; }
    done
done
