#!/bin/sh
# Offline full-corpus regression checks (including unsupported Spark profiles).
# Both arguments are immutable, completed reports
# (the runner may have returned a nonzero status due to failed queries).
set -eu
[ "$#" -eq 2 ] || { echo "usage: $0 REPORT55 REPORT56" >&2; exit 2; }
compare=scripts/compare-slt-versions.sh
validate=scripts/validate-slt-inventory.sh
baseline=baselines/incremental-sql/datafusion-56.0.0.json
comparison=$(sh "$compare" "$1" "$2")
old_status=0
old=$(sh "$validate" --all-55 "$1") || old_status=$?
printf '%s\n' "$comparison" | jq -e --argjson old "$old" --argjson status "$old_status" '
    .before == $old and .before.queries == 15173 and .after.queries == 18658 and
    .before.statements == 9725 and .after.statements == 12041 and
    $status == (if .before.failures.other > 0 then 3 else 0 end) and
    all(.before, .after;
        (.outcomes.failed // 0) == (.failures.executed + .failures.not_executed) and
        (.outcomes.failed // 0) == (.failures.official_result_mismatch + .failures.official_type_mismatch + .failures.other))
' >/dev/null

# Probe one real Spark occurrence from each corpus. Demand the row-level
# rejection, never a later missing-summary or count error. This still exercises
# stale failure details after the corresponding SQL is eventually fixed.
for version in 55 56; do
    case $version in 55) report=$1 ;; 56) report=$2 ;; esac
    spark=$(jq -nce 'first(inputs | select(.kind=="query" and
        .required_session.profile=="spark" and .required_session.replayed==false and
        .native_query_execution_attempted==true and (.expected|startswith("Results { "))))' "$report")
    for mutation in mismatch runtime panic expected_error full stripped blocked; do
        if result=$(printf '%s\n' "$spark" | jq -c --arg mutation "$mutation" '
            .outcome = "isolated_pass" |
            if $mutation=="mismatch" then
              .detail = "official_expectation_mismatch: actual=[[\"3\"]], expected=[\"3.0\"]"
            elif $mutation=="runtime" then .detail = "RUNTIME_INGEST: invalid standing program identity field: generic_runtime_state"
            elif $mutation=="panic" then .detail = "runtime_or_adapter_panicked"
            elif $mutation=="expected_error" then .detail = "constant_scalar_error_and_independent_execution_match_official_expected"
            elif $mutation=="stripped" then
              del(.required_session,.session_profile_taint) |
              .prior_query_unverified=false | .prior_setup_unverified=false | .prior_setup_taint=null |
              .outcome="passed" | .detail="runtime_and_independent_datafusion_match_official_expected"
            elif $mutation=="full" then
              .outcome = "passed" | .detail = "runtime_and_independent_datafusion_match_official_expected"
            else .outcome = "adapter_blocked" | .detail = "expected_error_but_runtime_succeeded"
            end' | sh "$compare" "--verify-$version" - 2>&1); then
            echo "$version accepted inconsistent Spark evidence: $mutation" >&2; exit 1
        fi
        case "$mutation:$result" in
            stripped:*"inconsistent session/setup taint:"*) ;;
            stripped:*) echo "missing root-session rejection: $result" >&2; exit 1 ;;
            *"inconsistent outcome/detail:"*) ;;
            *) echo "$version unexpected $mutation rejection: $result" >&2; exit 1 ;;
        esac
    done
    echo "$version rejected inconsistent Spark match and blocker evidence"
done

# The full comparison above accepts the actual isolated reads. In the second
# generation even a real preceding DELETE is the wrong *first* cause. Reverse
# the sample so a validator cannot rely on input order to identify that cause.
for version in 55 56; do
    case $version in 55) report=$1 ;; 56) report=$2 ;; esac
    root=$(jq -ner 'first(inputs | select(.selection_path=="isolated_delete_prefix") | .root)' "$report")
    prefix=$(jq -nce --arg root "$root" '
        [inputs | select(.root==$root and (.kind=="query" or .kind=="statement"))]
        | sort_by(.index) | .[:7]
        | select([.[] | select(.kind=="query") | .outcome] ==
                 ["adapter_blocked","isolated_pass","adapter_blocked","isolated_pass"])
        | select(.[2].selection_path=="isolated_delete_prefix" and
                 .[6].selection_path=="isolated_delete_prefix")
    ' "$report") || { echo "$version missing isolated DELETE controls" >&2; exit 1; }
    for mutation in missing reset reason source scope foreign setup stripped full attempted; do
        if result=$(printf '%s\n' "$prefix" | jq -c --arg mutation "$mutation" '
            if $mutation=="missing" then del(.[6].first_session_taint)
            elif $mutation=="reset" then
              .[6].first_session_taint.record_index=.[5].index |
              .[6].first_session_taint.location.line=.[5].line
            elif $mutation=="reason" then .[6].first_session_taint.reason.kind="insert"
            elif $mutation=="source" then .[6].first_session_taint.location.source="other.slt"
            elif $mutation=="scope" then .[6].source_preparation_scope="registered_relations_from_query_dependencies"
            elif $mutation=="foreign" then .[6].root="other.slt"
            elif $mutation=="setup" then del(.[4])
            elif $mutation=="stripped" then
              .[6].selection_path="simple_prefix" | .[6].source_preparation_scope="other" |
              del(.[6].first_session_taint)
            elif $mutation=="full" then
              .[6].outcome="passed" | .[6].prior_query_unverified=false |
              .[6].detail="runtime_and_independent_datafusion_match_official_expected"
            else .[1].native_attempted=true | .[1].native_admission_attempted=true
            end | reverse[]
        ' | sh "$compare" "--verify-$version" - 2>&1); then
            echo "$version accepted invalid DELETE evidence: $mutation" >&2; exit 1
        fi
        case "$mutation:$result" in
            reset:*"inconsistent first DELETE taint:"*|reason:*"inconsistent first DELETE taint:"*|\
            source:*"inconsistent first DELETE taint:"*) ;;
            scope:*"invalid DELETE selection:"*|foreign:*"invalid DELETE selection:"*) ;;
            attempted:*"invalid blocked DELETE:"*|setup:*"invalid isolated DELETE prefix:"*) ;;
            stripped:*"invalid first DELETE evidence:"*) ;;
            missing:*"inconsistent outcome/detail:"*|full:*"inconsistent outcome/detail:"*) ;;
            *) echo "$version unexpected $mutation rejection: $result" >&2; exit 1 ;;
        esac
    done
    echo "$version rejected inconsistent isolated DELETE evidence"
done

# UPDATE itself must stay blocked. Probe the real, shuffled history through
# the first unsupported RHS, not just a detached read with plausible labels.
for version in 55 56; do
    case $version in 55) report=$1 ;; 56) report=$2 ;; esac
    root=$(jq -ner 'first(inputs | select(.selection_path=="isolated_update_prefix") | .root)' "$report")
    prefix=$(jq -nce --arg root "$root" '
        [inputs | select(.root==$root and (.kind=="query" or .kind=="statement"))]
        | sort_by(.index)
        | select(.[2].selection_path=="isolated_update_prefix" and
                 .[6].selection_path=="isolated_update_prefix")
        | select([.[] | select(.selection_path=="isolated_update_prefix" and .outcome=="isolated_pass")] | length==7)
        | select(all(.[] | select(.kind=="query" and .selection_path!="isolated_update_prefix");
                     .outcome=="adapter_blocked" and .native_attempted==false))
    ' "$report") || { echo "$version missing isolated UPDATE controls" >&2; exit 1; }
    for mutation in missing reset reason source scope foreign stripped full attempted setup count \
                    prior connection target projection assignment predicate result order unsupported; do
        if result=$(printf '%s\n' "$prefix" | jq -c --arg mutation "$mutation" '
            if $mutation=="missing" then del(.[6].first_session_taint)
            elif $mutation=="reset" then
              .[6].first_session_taint.record_index=.[5].index |
              .[6].first_session_taint.location.line=.[5].line
            elif $mutation=="reason" then .[6].first_session_taint.reason.kind="delete"
            elif $mutation=="source" then .[6].first_session_taint.location.source="other.slt"
            elif $mutation=="scope" then .[6].source_preparation_scope="other"
            elif $mutation=="foreign" then .[6].root="other.slt"
            elif $mutation=="stripped" then
              .[6].selection_path="isolated_relation_scope" | .[6].source_preparation_scope="other" |
              del(.[6].first_session_taint)
            elif $mutation=="full" then
              .[6].outcome="passed" | .[6].prior_query_unverified=false |
              .[6].detail="runtime_and_independent_datafusion_match_official_expected"
            elif $mutation=="attempted" then .[1].native_attempted=true | .[1].native_admission_attempted=true
            elif $mutation=="setup" then .[3].sql="DROP TABLE other;"
            elif $mutation=="count" then .[5].expected=.[1].expected
            elif $mutation=="prior" then .[6].prior_statements-=1
            elif $mutation=="connection" then .[4].connection="other"
            elif $mutation=="target" then .[5].sql=.[1].sql
            elif $mutation=="projection" then .[6].sql |= sub("SELECT [*]"; "SELECT column1")
            elif $mutation=="assignment" then .[5].sql |= sub("changed"; "forged")
            elif $mutation=="predicate" then .[1].sql |= sub("= 2;"; "> 0;")
            elif $mutation=="result" then .[6].expected=.[2].expected
            elif $mutation=="order" then .[6].expected |= sub("Some\\(RowSort\\)"; "None")
            elif $mutation=="unsupported" then
              (first(keys[] as $i | select(.[$i].kind=="query" and
                 .[$i].outcome=="adapter_blocked" and (.[$i].sql|startswith("SELECT * FROM "))) | $i)) as $i |
              .[$i] += (.[6] | {selection_path,source_preparation_scope,outcome,detail,
                                native_attempted,native_admission_attempted,native_query_execution_attempted})
            end | reverse[]
        ' | sh "$compare" "--verify-$version" - 2>&1); then
            echo "$version accepted invalid UPDATE evidence: $mutation" >&2; exit 1
        fi
        case "$mutation:$result" in
            missing:*"inconsistent outcome/detail:"*|full:*"inconsistent outcome/detail:"*) ;;
            reset:*"inconsistent first UPDATE taint:"*|reason:*"inconsistent first UPDATE taint:"*|\
            source:*"inconsistent first UPDATE taint:"*|stripped:*"inconsistent first UPDATE taint:"*) ;;
            scope:*"invalid UPDATE selection:"*|foreign:*"invalid UPDATE selection:"*) ;;
            attempted:*"invalid blocked UPDATE session:"*|setup:*"invalid UPDATE generation:"*) ;;
            count:*"invalid UPDATE affected count:"*|predicate:*"invalid UPDATE affected count:"*) ;;
            prior:*"invalid UPDATE session:"*|connection:*"invalid UPDATE setup:"*) ;;
            target:*"invalid UPDATE target or assignment:"*|unsupported:*"invalid UPDATE target or assignment:"*) ;;
            projection:*"invalid UPDATE snapshot:"*|result:*"invalid UPDATE snapshot:"*|\
            assignment:*"invalid UPDATE snapshot:"*|order:*"invalid UPDATE snapshot:"*) ;;
            *) echo "$version unexpected UPDATE $mutation rejection: $result" >&2; exit 1 ;;
        esac
    done
    echo "$version rejected inconsistent isolated UPDATE evidence"
done

# Change a real occurrence in memory, including the file and summary counters.
# All controls preserve the pinned SQL, expectation, setup and occurrence keys.
mutate_slt_outcome() {
    jq -c --argjson q "$2" --arg to "$3" '
        if .kind=="query" and .root==$q.root and .index==$q.index then
          .outcome=$to |
          if $to=="passed" then
            .prior_query_unverified=false |
            .detail="runtime_and_independent_datafusion_match_official_expected"
          elif $to=="oracle_numeric_policy_difference" then
            .native_attempted=true | .native_admission_attempted=true | .native_query_execution_attempted=true |
            .failure_classification=$to | .detail="runtime/DataFusion mismatch: test substitution"
          elif $to=="isolated_pass" then
            .native_attempted=true | .native_admission_attempted=true | .native_query_execution_attempted=true |
            .detail="runtime_and_oracle_match; prior_state_unverified"
          else
            .native_attempted=false | .native_admission_attempted=false | .native_query_execution_attempted=false |
            .detail="required_setup_missing"
          end
        elif .kind=="summary" or (.kind=="file" and .root==$q.root) then
          .counts[$q.outcome]-=1 | .counts[$to]+=1
        else . end' "$1"
}

for version in 55 56; do
    case $version in 55) report=$1 ;; 56) report=$2 ;; esac
    prior=$(jq -nce 'first(inputs | select(.kind=="query" and .outcome=="isolated_pass" and
        .prior_query_unverified and .prior_setup_unverified==false and .required_session==null and
        (.expected|startswith("Results { "))) | {root,index,outcome})' "$report")
    if result=$(mutate_slt_outcome "$report" "$prior" passed | sh "$compare" "--verify-$version" - 2>&1); then
        echo "$version accepted erased prior query taint" >&2; exit 1
    fi
    case $result in
        *"inconsistent prior query taint:"*) echo "$version rejected fabricated full match" ;;
        *) echo "unexpected prior taint rejection: $result" >&2; exit 1 ;;
    esac
done

# Select from historical matches, not a list of dialect-specific examples.
# Prefer a failure; retain coverage if all real mismatches are corrected.
reference55=baselines/incremental-sql/datafusion-55.1.0.json
protected55=$(jq -nce --slurpfile ref "$reference55" '
    INDEX($ref[0].matches[] | {root,index:.indices[]}; [.root,.index]|tojson) as $keys |
    [inputs | select(.kind=="query" and .prior_query_unverified and .required_session==null and
        (.expected|startswith("Results { ")) and $keys[[.root,.index]|tojson]!=null and
        (.outcome=="failed" or .outcome=="isolated_pass")) | {root,index,outcome}] |
    sort_by(.outcome) | first | select(.!=null)' "$1")
if result=$(mutate_slt_outcome "$1" "$protected55" adapter_blocked | sh "$compare" --verify-55 - 2>&1); then
    echo "accepted hidden 55 evidence: $protected55" >&2; exit 1
fi
case $result in
    *"lost historical evidence:"*) echo "Rejected hidden 55 result: $protected55" ;;
    *) echo "unexpected 55 evidence rejection: $result" >&2; exit 1 ;;
esac
if result=$(mutate_slt_outcome "$1" "$protected55" oracle_numeric_policy_difference |
    sh "$compare" --verify-55 - 2>&1); then
    echo "accepted substituted 55 policy: $protected55" >&2; exit 1
fi
case $result in
    *"new or altered policy evidence:"*) echo "Rejected substituted 55 policy" ;;
    *) echo "unexpected policy rejection: $result" >&2; exit 1 ;;
esac
# A synthetic verified correction is acceptable, but it is still isolated.
corrected=$(mutate_slt_outcome "$1" "$protected55" isolated_pass | sh "$compare" --verify-55 -)
printf '%s\n' "$corrected" | jq -e --argjson old "$old" --argjson q "$protected55" '
    (if $q.outcome=="failed" then 1 else 0 end) as $gain |
    .strict_full==$old.strict_full and .isolated==($old.isolated+$gain) and
    (.outcomes.failed//0)==(($old.outcomes.failed//0)-$gain)' >/dev/null

# The 55 order recoveries need real matches; the grouped percentile is one
# exact policy, and neither decimal mismatch may be promoted to a match.
for probe in order percentile 100 102; do
    case $probe in
        order)
            query='{"root":"aggregates_topk.slt","index":11}'
            to=adapter_blocked
            required='unverified order recovery: aggregates_topk.slt:11' ;;
        percentile)
            query='{"root":"aggregate.slt","index":1005}'
            to=oracle_numeric_policy_difference
            required='new or altered policy evidence: {"root":"aggregate.slt","index":1005}' ;;
        *)
            query=$(printf '{"root":"decimal.slt","index":%s}' "$probe")
            to=isolated_pass
            required="missing or altered decimal failure: decimal.slt:$probe" ;;
    esac
    sample=$(jq -nce --argjson q "$query" 'first(inputs | select(.kind=="query" and
        {root,index}==$q) | {root,index,outcome})' "$1")
    if result=$(mutate_slt_outcome "$1" "$sample" "$to" | sh "$compare" --verify-55 - 2>&1); then
        echo "accepted changed 55 evidence: $sample" >&2; exit 1
    fi
    case $result in
        *"$required"*) echo "Rejected changed 55 evidence: $sample" ;;
        *) echo "unexpected 55 rejection for $sample: $result" >&2; exit 1 ;;
    esac
done

# Exercise the full-corpus loss guard independently of the shared row checks.
# Existing failures cannot satisfy the assertion for this exact protected key.
reference=$(jq -ce '.failures[0] | {root,index,detail}' "$baseline")
hidden=$(printf '%s\n' "$reference" | jq -c '{root,index,actual:"isolated_pass"}')
summary56=$(printf '%s\n' "$comparison" | jq -c .after)
if reason=$(jq -c --argjson q "$reference" '
    select(.kind=="query") |
    if .root==$q.root and .index==$q.index then .outcome="isolated_pass" | .detail=$q.detail
    else . end' "$2" |
    jq -ne --slurpfile baseline "$baseline" --argjson summary "$summary56" \
        -f scripts/validate-slt-inventory-56.jq 2>&1 >/dev/null); then
    echo "accepted relabeled 56E failure: $hidden" >&2; exit 1
fi
case $reason in
    *"unverified 56E failures:"*"$hidden"*) echo "Rejected relabeled 56E failure: $hidden" ;;
    *) echo "missing evidence rejection for $hidden: $reason" >&2; exit 1 ;;
esac

# Probe the 56 policy gate directly so the shared fingerprint, counters and
# unrelated Spark failures cannot stand in for the specific rejection.
for mutation in order_id order_sql stale failed old_policy no_execution duplicate \
                shadow sql expected bits variant promoted; do
    case $mutation in
        duplicate) required='duplicate 56 query: ["aggregates_topk.slt",7]' ;;
        order_*|stale|failed|old_policy|no_execution)
            required='unverified order recoveries: ["aggregates_topk.slt",7]' ;;
        shadow) required='new or changed policy differences: ["aggregate.slt",999999]' ;;
        *) required='missing or changed policy differences: ["aggregate.slt",1132]' ;;
    esac
    if reason=$(jq -c --arg m "$mutation" --slurpfile baseline "$baseline" '
        select(.kind=="query") |
        if .root=="aggregates_topk.slt" and .index==7 then
          first($baseline[0].differences[] | select(.root=="aggregates_topk.slt" and .index==7)) as $old |
          if $m=="order_id" then .index=999999
          elif $m=="order_sql" then .sql+=" -- changed"
          elif $m=="stale" then .detail=$old.detail
          elif $m=="failed" then .outcome="failed"
          elif $m=="old_policy" then . + $old
          elif $m=="no_execution" then .native_query_execution_attempted=false
          elif $m=="duplicate" then (.detail=$old.detail), .
          else . end
        elif .root=="aggregate.slt" and .index==1132 then
          if $m=="shadow" then ., (.index=999999)
          elif $m=="sql" then .sql+=" -- changed"
          elif $m=="expected" then .expected|=sub("123[.]299998";"123.3")
          elif $m=="bits" then .detail|=sub("4638376883093975859";"4638376883093975858")
          elif $m=="variant" then .outcome="oracle_order_policy_difference"
          elif $m=="promoted" then .outcome="isolated_pass" | .failure_classification=null |
            .detail="runtime_and_oracle_match; prior_state_unverified"
          else . end
        else . end' "$2" |
        jq -ne --slurpfile baseline "$baseline" --argjson summary "$summary56" \
            -f scripts/validate-slt-inventory-56.jq 2>&1 >/dev/null); then
        echo "accepted 56 policy mutation: $mutation" >&2; exit 1
    fi
    case $reason in
        *"$required"*) echo "Rejected 56 policy mutation: $mutation" ;;
        *) echo "unexpected $mutation rejection: $reason" >&2; exit 1 ;;
    esac
done

# Drop a setup statement with repaired counters, then change only its SQL
# without changing counts. Neither mutation may reach a valid summary.
setup=$(jq -nce 'first(inputs | select(.kind=="statement") | {root,index})' "$2")
for mutation in drop change; do
    if result=$(jq -c --argjson s "$setup" --arg mutation "$mutation" '
        if .kind=="statement" and .root==$s.root and .index==$s.index then
          if $mutation=="drop" then empty else .sql += " -- changed" end
        elif $mutation=="drop" and (.kind=="summary" or (.kind=="file" and .root==$s.root)) then
          .counts.statements -= 1
        else . end' "$2" | sh "$compare" --verify-56 - 2>&1); then
        echo "accepted setup mutation: $mutation" >&2; exit 1
    fi
    case "$mutation:$result" in
        drop:*"incomplete setup inventory"*) ;;
        change:*"setup occurrence fingerprint changed"*) ;;
        *) echo "unexpected setup $mutation result: $result" >&2; exit 1 ;;
    esac
done

# Exercise caught panic and pre-execution environment errors even when the
# input has no failures. Missing attempt evidence must not default to false.
samples=$(jq -nce '[limit(2; inputs | select(.kind=="query" and .outcome=="adapter_blocked") |
    {root,index})] | select(length==2)' "$1")
for mutation in faults unknown; do
    status=0
    result=$(jq -c --argjson samples "$samples" --arg mutation "$mutation" '
        . as $r |
        if .kind=="query" and ($samples | index({root:$r.root,index:$r.index})) != null then
          .outcome = "failed" |
          if {root,index} == $samples[0] then
            .detail = "runtime_or_adapter_panicked" |
            .native_attempted = true | .native_admission_attempted = true | .native_query_execution_attempted = true |
            if $mutation=="unknown" then del(.native_query_execution_attempted) else . end
          else
            .native_attempted = false | .native_admission_attempted = false |
            .native_query_execution_attempted = false |
            .detail = "RUNTIME_SETUP: fixture root unavailable: Permission denied"
          end
        elif .kind=="summary" or .kind=="file" then
          ([$samples[] | select($r.kind=="summary" or .root==$r.root)] | length) as $n |
          if $n>0 then .counts.adapter_blocked -= $n | .counts.failed += $n else . end
        else . end' "$1" | sh "$compare" --verify-55 - 2>&1) || status=$?
    case "$mutation:$status:$result" in
        unknown:0:*) echo "accepted missing execution flag" >&2; exit 1 ;;
        unknown:*:*"invalid query"*) ;;
        faults:0:*) printf '%s\n' "$result" | jq -e --argjson old "$old" '
            .failures.other == $old.failures.other + 2 and
            .failures.executed == $old.failures.executed + 1 and
            .failures.not_executed == $old.failures.not_executed + 1 and
            .failures.official_result_mismatch == $old.failures.official_result_mismatch and
            .failures.official_type_mismatch == $old.failures.official_type_mismatch' >/dev/null ;;
        *) echo "unexpected $mutation result: $result" >&2; exit 1 ;;
    esac
done

# Repair both sets of counters so the missing query can only be detected
# by an independent total. Never rewrite the original JSONL.
sample=$(jq -nce 'first(inputs | select(.kind=="query") | {root,index,outcome})' "$2")
for mutation in missing duplicate; do
    if result=$(jq -c --argjson q "$sample" --arg mutation "$mutation" '
        if .kind=="query" and .root==$q.root and .index==$q.index then
          if $mutation=="missing" then empty else ., . end
        elif .kind=="summary" or (.kind=="file" and .root==$q.root) then
          (if $mutation=="missing" then -1 else 1 end) as $delta |
          .counts.queries += $delta | .counts[$q.outcome] += $delta
        else . end' "$2" | sh "$compare" "$1" - 2>&1); then
        echo "accepted $mutation query" >&2; exit 1
    fi
    case "$mutation:$result" in
        missing:*"56.0.0: expected 18658 queries, found 18657"*) ;;
        duplicate:*"56.0.0: duplicate index"*) ;;
        *) echo "unexpected $mutation result: $result" >&2; exit 1 ;;
    esac
done

# Exercise the full-corpus validator with one protected occurrence demoted at a
# time. Repair the file and summary tallies. Existing execution failures or
# other regressions must not be mistaken for rejection of this specific loss.
scratch=target/slt-validator-test-$$
mkdir -m 700 "$scratch"
mutated=$scratch/demoted.jsonl
trap 'rm -f "$mutated"; rmdir "$scratch"' 0
trap 'exit 1' HUP INT TERM
for protected in passed isolated_pass; do
    case $protected in
        passed) downgrade=isolated_pass ;;
        isolated_pass) downgrade=adapter_blocked ;;
    esac
    # Demote the last full query in a root so subsequent full matches are
    # not fabricated. Use a prior statement as setup taint, not a false
    # claim about the outcomes of earlier queries.
    sample=$(jq -nce --slurpfile baseline "$baseline" --arg protected "$protected" '
        INDEX($baseline[0].matches[] | select(.outcome==$protected) |
              {root,index:.indices[]}; [.root,.index]|tojson) as $keys |
        [inputs | select(.kind=="query" or .kind=="statement")] | group_by(.root) |
        first(.[] |
          first(.[] | select(.kind=="statement" and .condition_evaluation=="eligible") | .sql) as $sql |
          (if $protected=="passed" then last(.[] | select(.outcome=="passed" and .prior_statements>0))
           else .[] | select(.outcome=="isolated_pass") end) |
          select((.expected|startswith("Results { ")) and $keys[[.root,.index]|tojson]!=null) |
          {root,index,outcome,setup:$sql})
    ' "$2")
    jq -c --argjson q "$sample" --arg to "$downgrade" '
        if .kind=="query" and .root==$q.root and .index==$q.index then
          # Keep the downgraded evidence internally consistent so this tests
          # baseline loss, not the earlier outcome/detail guard.
          .outcome = $to |
          if $to=="isolated_pass" then
            .prior_setup_unverified = true | .prior_setup_taint = {statement_index:0,sql:$q.setup,reason:"test"} |
            .detail = "runtime_and_oracle_match; prior_state_unverified"
          else
            .detail = "required_setup_missing" | .native_attempted = false |
            .native_admission_attempted = false | .native_query_execution_attempted = false
          end
        elif .kind=="query" and .root==$q.root and .index>$q.index then .prior_query_unverified=true
        elif .kind=="summary" or (.kind=="file" and .root==$q.root) then
          .counts[$q.outcome] -= 1 | .counts[$to] += 1
        else . end' "$2" > "$mutated"
    loss=$(printf '%s\n' "$sample" | jq -c --arg expected "$protected" --arg actual "$downgrade" \
        '{root,index,expected:$expected,actual:$actual}')
    if reason=$(sh "$validate" --all-56 "$mutated" 2>&1 >/dev/null); then
        echo "accepted lost match: $loss" >&2; exit 1
    fi
    case $reason in
        *"lost SQL matches ("*"$loss"*) echo "Rejected lost match: $loss" ;;
        *) echo "missing rejection for $loss: $reason" >&2; exit 1 ;;
    esac
done

# Check the original last so an existing regression cannot skip the negative tests.
failures=$(printf '%s\n' "$comparison" | jq -r '.after.outcomes.failed // 0')
if [ "$failures" -eq 0 ]; then
    sh "$validate" --all-56 "$2" >/dev/null
else
    if reason=$(sh "$validate" --all-56 "$2" 2>&1 >/dev/null); then
        echo "accepted raw 56 full-corpus failures" >&2; exit 1
    fi
    case $reason in
        *"56.0.0: $failures failed queries ("*" other)") ;;
        *) echo "unexpected 56 full-corpus rejection: $reason" >&2; exit 1 ;;
    esac
fi

echo "Full-corpus validator self-tests passed; no product verdict (raw 55 validation exit $old_status, raw 56 failed queries: $failures)"
