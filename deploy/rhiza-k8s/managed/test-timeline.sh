#!/bin/sh
set -eu
filter=$(dirname "$0")/recovery-timeline.jq
sample=$(jq -nc '
  [{kind:"Service",name:"sql",event:"ADDED",owner:"old",ms:1},
   {kind:"Service",name:"sql",event:"MODIFIED",owner:"new",ms:10},
   {kind:"RhizaCluster",uid:"new",event:"ADDED",ms:2},
   (range(3;6) as $ms | range(0;3) as $i |
    {kind:"Pod",name:($i|tostring),owner:"new",ms:$ms,
     event:(if $ms==3 then "ADDED" else "MODIFIED" end),
     started:(if $ms>3 then "running" end),
     ready:(if $ms==5 then "True" else "False" end)})]')
analyze() {
    printf '%s\n' "$sample" | jq -c "$1 | .[]" | jq -es -f "$filter"
}
reject() {
    if result=$(analyze "$1" 2>&1); then
        echo "unexpected acceptance: $1" >&2
        exit 1
    fi
    case $result in
        *"inconclusive watch receipts:"*) ;;
        *) echo "$result" >&2; exit 1 ;;
    esac
}
result=$(analyze '.')
printf '%s\n' "$result" | jq -e '.readyToSelectorMs==5 and .readyMs==5' >/dev/null
analyze '. + [ (.[-1] | .ms=11 | .ready="False") ]' >/dev/null
reject '.[1].ms=5'
reject '.[1].ms=4.5 | .[].ms *= 2'
reject '.[2].ms=3'
reject '.[2].ms=6'
reject '.[-1].ms=4'
reject '. + [(.[-1] | .ms=9 | .ready="False")]'
reject '. + [(.[-1] | .ms=9 | .event="DELETED")]'
reject '. + [(.[-1] | .ms=10 | .ready="Unknown")]'
reject '. + [(.[1] | .ms=11 | .owner="old")]'
reject '. + [(.[1] | .ms=11 | .owner=null)]'
reject '. + [(.[1] | .ms=11 | .event="DELETED")]'
reject 'del(.[1])'
reject 'del(.[2])'
reject 'del(.[3])'
reject 'del(.[-1])'
reject 'map(select(.name!="1"))'
reject 'map(if .name=="1" then .started=null else . end)'
echo "timeline synthetic cases passed"
