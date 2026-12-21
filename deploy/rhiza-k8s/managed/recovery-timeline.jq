# jq -s -f recovery-timeline.jq WATCH_DIR/*.jsonl
# Preserve order within each stream. Independent watches cannot establish
# controller ordering or prove that routing was safe (or unsafe).
def check($ok; $why):
  if $ok then . else error("inconclusive watch receipts: " + $why) end;
def present: type=="string" and length>0;

check(all(.[]; (.ms|type=="number" and .>=0 and floor==.) and
      (.event=="ADDED" or .event=="MODIFIED" or .event=="DELETED"));
      "invalid timestamp or event") |
check(all(group_by(.kind)[]; map(.ms) == (map(.ms)|sort)); "clock regression") |
map(select(.kind=="Service")) as $svc |
$svc[0].owner as $source |
check(($source|present) and $svc[0].event=="ADDED" and
      all($svc[]; (.owner|present) and .name==$svc[0].name) and
      all($svc[1:][]; .event=="MODIFIED"); "missing selector or discontinuous Service") |
($svc | map(select(.owner!=$source)) | first) as $change |
$change.owner as $target |
$change.ms as $switch |
check($target!=null and all($svc[]; if .ms<$switch then .owner==$source
      else .owner==$target end); "missing, tied or reverted selector transition") |

map(select(.kind=="RhizaCluster" and .uid==$target)) as $clusters |
$clusters[0] as $cr |
check($cr.event=="ADDED" and all($clusters[1:][]; .event=="MODIFIED")
      and $svc[0].ms<$cr.ms; "ambiguous replacement CR or baseline") |
map(select(.kind=="Pod" and .owner==$target)) as $pods |
check(all($pods[]; .uid|present); "incomplete: missing pod UID") |
check(($pods|map(.uid)|unique|length)==3 and
      all($pods|group_by(.name)[]; (map(.uid)|unique|length)==1) and
      all($pods[]; .event!="DELETED"); "discontinuous pod identity") |
check(all($pods[]; if .restarts==null then (.started==null and .ready!="True")
      else (.restarts|type=="number" and .>=0 and floor==.) end);
      "incomplete: missing or invalid meta restart count") |
check(all($pods|group_by(.name)[]; map(.restarts)==(map(.restarts)|sort));
      "discontinuous meta restart count") |
check(all($pods[]; .ms!=$switch); "pod and selector receipts tied") |
($pods | map(select(.ms<$switch))) as $before |
check(($before|group_by(.name)|length)==3 and
      all($before|group_by(.name)[]; (.[0].name|present) and .[0].event=="ADDED"
          and all(.[1:][]; .event=="MODIFIED") and all(.[]; .ready!="True" or (.started|present)));
      "incomplete three-pod lifecycle before selector receipt") |
$before[0].ms as $firstPod |
($before | map(select(.started|present)) | first.ms) as $firstStart |
(reduce $before[] as $p ({ready:{},all:null};
  .ready[$p.name]=($p.ready=="True") |
  if ([.ready[]|select(.)]|length)==3 then .all //= $p.ms
  else check(.all==null; "readiness regressed before selector receipt") end)) as $status |
check($status.all!=null; "no three-ready receipt before selector") |
check($cr.ms<$firstPod and $firstPod<$firstStart and $firstStart<$status.all;
      "tied or reversed milestones") |
{basis:"independent watch receipts only"} +
{source:$source,target:$target,graceSeconds:$cr.grace,
 replacementMs:$cr.ms,firstPodMs:$firstPod,firstStartedMs:$firstStart,
 readyMs:$status.all,selectorMs:$switch,
 crToPodMs:($firstPod-$cr.ms),podToStartedMs:($firstStart-$firstPod),
 startedToReadyMs:($status.all-$firstStart),readyToSelectorMs:($switch-$status.all),
 maxRestartsPerPod:([$pods[].restarts | numbers]|max)} |
. + {zeroRestartsPassed:(.maxRestartsPerPod==0)}
