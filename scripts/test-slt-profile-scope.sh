#!/bin/sh
# Offline self-test. The input reports, baselines and raw-corpus gates are read-only.
set -eu
[ "$#" -eq 2 ] || { echo "usage: $0 REPORT55 REPORT56" >&2; exit 2; }
compare=scripts/compare-slt-versions.sh
validate=scripts/validate-slt-inventory.sh
scratch=$(mktemp -d target/slt-profile-scope.XXXXXXXX)
trap 'rm -f "$scratch/control.jsonl" "$scratch/forged.jsonl" "$scratch/out" "$scratch/err"; rmdir "$scratch"' 0
trap 'exit 1' HUP INT TERM

# Recount by the upstream root, never by optional session metadata or include paths.
check_partition() {
    jq -ne --argjson summary "$1" --arg scope "$2" '
      def check($rows):
        (reduce $rows[] as $q ({}; .[$q.outcome] += 1)) as $counts |
        ($rows | map(select(.outcome == "failed"))) as $failed |
        .queries == ($rows | length) and .queries > 0 and
        (.outcomes | with_entries(select(.value != 0))) == $counts and
        .strict_full == ($counts.passed // 0) and .isolated == ($counts.isolated_pass // 0) and
        .failures.executed == ($failed | map(select(.executed)) | length) and
        .failures.not_executed == ($failed | map(select(.executed | not)) | length) and
        (.failures | all(.official_result_mismatch, .official_type_mismatch, .other;
           type == "number" and . >= 0 and . == floor)) and
        (.failures | .official_result_mismatch + .official_type_mismatch + .other) == ($failed | length);
      [inputs | select(.kind=="query") |
       {spark:(.root | startswith("spark/")), outcome, executed:.native_query_execution_attempted}] as $rows |
      $summary.profiles.default as $d | $summary.profiles.spark as $s |
      ($summary.profiles | keys) == ["default","spark"] and
      $d.scope == $scope and $s.scope == "unsupported" and $s.strict_full == 0 and
      ($summary | check($rows)) and
      ($d | check($rows | map(select(.spark | not)))) and
      ($s | check($rows | map(select(.spark)))) and
      all($s, $d; (.failures.other == 0) == (.failures.first_other == null) and
        (if .failures.other > 0 then
           (.failures.first_other.root | startswith("spark/")) == (.scope == "unsupported")
         else true end)) and
      all("official_result_mismatch", "official_type_mismatch", "other"; . as $k |
        $d.failures[$k] + $s.failures[$k] == $summary.failures[$k])
    ' "$3" >/dev/null || { echo "$2: invalid default/Spark partition" >&2; exit 1; }
}

# A validator crash or a rejected fingerprint must not count as a gate decision.
check_status() {
    status=0
    sh "$validate" "$1" "$2" >"$scratch/out" 2>"$scratch/err" || status=$?
    failed=$(printf '%s\n' "$3" | jq -er '.profiles.default.outcomes.failed // 0')
    other=$(printf '%s\n' "$3" | jq -er '.profiles.default.failures.other')
    if ! jq -se --argjson expected "$3" '. == [$expected]' "$scratch/out" >/dev/null; then
        cat "$scratch/err" >&2
        echo "$1: missing or different verified summary" >&2
        exit 1
    fi
    case "$1:$failed:$other" in
        *:0:0) [ "$status" -eq 0 ] ;;
        --product-56:*) [ "$status" -ne 0 ] && grep -Fq ": $failed failed queries (" "$scratch/err" ;;
        --differential-55:*:0) [ "$status" -eq 0 ] && grep -Fq ": $failed failed queries (" "$scratch/err" ;;
        --differential-55:*) [ "$status" -eq 3 ] && grep -Fq ": $failed failed queries (" "$scratch/err" ;;
    esac || {
        cat "$scratch/err" >&2
        echo "$1: unexpected exit $status for $failed default failures ($other other)" >&2
        exit 1
    }
}

# Reuse an actual successful occurrence and its original setup, not a
# filename, a fixed table list or an expected pass total. The full positive
# report went through the verifier above. These in-memory slices must fail
# specifically at the prefix gate, not just at the missing-summary check.
check_immutable_controls() {
    proof=$(jq -nc '
      [inputs | select(.kind=="query" and .selection_path=="verified_immutable_prefix"
                       and .outcome=="passed") | {root,index,verified_setup_statements}] |
      max_by(.verified_setup_statements)
    ' "$report")
    if [ "$proof" = null ]; then
        echo "$mode: immutable regression suite incomplete: no verified immutable pass" >&2
        if [ "$version" = 56 ]; then exit 1; fi
        return 0
    fi
    prefix=$(jq -nce --argjson q "$proof" '
      [inputs | select(.root==$q.root and (.kind=="statement" or .kind=="query") and .index<=$q.index)] |
      sort_by(.index) | select(.[-1].selection_path=="verified_immutable_prefix")
    ' "$report")
    for mutation in count history_count missing order active scope stripped prereq omitted unsafe \
                    setup_taint session prior failed blocked panic typed_null comma shadow; do
        case $mutation in
            history_count|order|active|prereq|omitted|unsafe) reason="invalid immutable sequence:" ;;
            stripped) reason="missing immutable proof:" ;;
            failed|typed_null|comma) reason="unclean immutable history:" ;;
            shadow) reason="ambiguous immutable dependencies:" ;;
            panic) reason="runner/fixture error:" ;;
            *) reason="invalid immutable selection:" ;;
        esac
        if message=$(printf '%s\n' "$prefix" | jq -c --arg m "$mutation" '
          first(keys[] as $i | select(.[$i].kind=="statement" and
                .[$i].condition_evaluation=="eligible") | $i) as $s |
          # Synthetic shape controls are never passed off as successful
          # inventories. A precise error on the later record proves the
          # verifier first checked the earlier setup and dependency list.
          def failed_before:
            . + [.[-1] | .index += 1] | .[-2].outcome="failed" |
            .[-2].detail="RUNTIME_INGEST: synthetic earlier failure";
          if $m=="count" then .[-1].verified_setup_statements += 1
          elif $m=="history_count" then
            .[-1].verified_setup_statements += 1 | .[-1].prior_statements += 1
          elif $m=="missing" then del(.[-1].verified_setup_tables)
          elif $m=="order" then
            .[-1].verified_setup_tables |= (if length>1 then reverse else . + . end)
          elif $m=="active" then
            .[-1].verified_active_tables = .[-1].verified_setup_tables
          elif $m=="scope" then
            .[-1].source_preparation_scope="registered_relations_from_query_dependencies"
          elif $m=="stripped" then
            .[-1].selection_path="strict_prefix_dependency_filtered" |
            .[-1].source_preparation_scope="registered_relations_from_query_dependencies" |
            del(.[-1].verified_setup_statements, .[-1].verified_setup_tables, .[-1].verified_active_tables)
          elif $m=="prereq" then .[$s].condition_evaluation="skipped"
          elif $m=="omitted" then del(.[$s])
          elif $m=="unsafe" then .[$s].connection="Other"
          elif $m=="setup_taint" then .[-1].prior_setup_unverified=true |
            .[-1].prior_setup_taint={statement_index:0,sql:.[$s].sql,reason:"unrelated_create"}
          elif $m=="session" then .[-1].first_session_taint={kind:"unsafe_query"}
          elif $m=="prior" then .[-1].prior_query_unverified=true
          elif $m=="failed" then
            # Keep the false clean-history claim on a later copy. Both
            # occurrences retain real native attempts and complete setup.
            failed_before
          elif $m=="typed_null" then
            [.[$s], .[-1]] |
            .[0].sql="CREATE TABLE items AS VALUES (arrow_cast(NULL, \u0027List(Int64)\u0027))" |
            .[1].sql="SELECT 1" | .[1].prior_statements=1 | .[1].verified_setup_statements=1 |
            .[1].verified_setup_tables=["items"] | .[1].verified_active_tables=[] |
            failed_before
          elif $m=="comma" or $m=="shadow" then
            .[$s] as $step | .[-1] as $q |
            [range(3) as $i | $step | .index=$i |
             .sql=("CREATE TABLE " + ["a","b","unused"][$i] + " AS VALUES ([1])")] +
            [$q | .index=3 | .prior_statements=3 | .verified_setup_statements=3 |
             .verified_setup_tables=["a","b","unused"] |
             if $m=="comma" then
               .sql="SELECT * FROM a, b" | .verified_active_tables=["a","b"]
             else
               .sql="WITH a AS (SELECT * FROM b) SELECT * FROM a" | .verified_active_tables=["b"]
             end] |
            if $m=="comma" then failed_before else . end
          elif $m=="panic" then
            .[-1].outcome="adapter_blocked" | .[-1].detail="immutable_prefix_panicked" |
            .[-1].selection_path="unverified_immutable_prefix" |
            .[-1].source_preparation_scope="complete_prefix_not_verified" |
            .[-1].prior_setup_unverified=true |
            .[-1].prior_setup_taint={statement_index:0,sql:.[$s].sql,reason:"unrelated_create"} |
            .[-1].native_attempted=false | .[-1].native_admission_attempted=false |
            .[-1].native_query_execution_attempted=false |
            del(.[-1].verified_setup_statements, .[-1].verified_setup_tables, .[-1].verified_active_tables)
          elif $m=="blocked" then .[-1].selection_path="unverified_immutable_prefix" |
            .[-1].source_preparation_scope="complete_prefix_not_verified" |
            del(.[-1].verified_setup_statements, .[-1].verified_setup_tables, .[-1].verified_active_tables)
          else error("unknown immutable control") end | reverse[]
        ' | sh "$compare" "--verify-$version" - 2>&1); then
            echo "$mode accepted forged immutable $mutation" >&2
            exit 1
        fi
        case $message in
            *"$reason"*) ;;
            *) echo "$mode unexpected immutable $mutation rejection: $message" >&2; exit 1 ;;
        esac
    done
    echo "$mode exercised immutable proof and rejected forged prefixes at $proof"
}

for version in 55 56; do
    case $version in
        55) report=$1; scope=differential; release=55.1.0; kind=other ;;
        56) report=$2; scope=product; release=56.0.0; kind=official_result_mismatch ;;
    esac
    mode=--$scope-$version
    summary=$(sh "$compare" "--verify-$version" "$report")
    check_partition "$summary" "$scope" "$report"
    check_status "$mode" "$report" "$summary"
    check_immutable_controls
    printf '%s\n' "$summary" | jq -r '
      .profiles | "\(.default.scope): \(.default.queries) default queries, \(.default.outcomes.failed // 0) failed; \(.spark.queries) Spark unsupported, \(.spark.outcomes.failed // 0) failed"'

    # Pick a non-full occurrence outside every baseline protection. Changing it
    # to failed preserves the monotone prior-query taint of later occurrences.
    sample=$(jq -nce --slurpfile baseline "baselines/incremental-sql/datafusion-$release.json" '
      $baseline[0] as $b |
      INDEX(($b.matches[] | {root,index:.indices[]}), $b.differences[], $b.failures[]?;
            [.root,.index] | tojson) as $protected |
      first(inputs | select(.kind=="query" and (.root | startswith("spark/") | not) and
        (.outcome=="isolated_pass" or .outcome=="admission_rejected") and
        (.expected | startswith("Results { ")) and
        $protected[[.root,.index] | tojson] == null) | {root,index,outcome})
    ' "$report")
    jq -c --argjson q "$sample" --arg kind "$kind" '
      if .kind=="query" and .root==$q.root and .index==$q.index then
        .outcome="failed" | .native_attempted=true | .native_admission_attempted=true |
        .native_query_execution_attempted=true |
        .detail=(if $kind=="other" then "RUNTIME_INGEST: synthetic profile control"
          else "official_expectation_mismatch: actual=[[\"synthetic profile control\"]], expected=" +
               (.expected | split(", results: ") | last | rtrimstr(" }")) end)
      elif .kind=="summary" or (.kind=="file" and .root==$q.root) then
        .counts[$q.outcome] -= 1 | .counts.failed += 1
      else . end
    ' "$report" >"$scratch/control.jsonl"
    control=$(sh "$compare" "--verify-$version" "$scratch/control.jsonl")
    check_partition "$control" "$scope" "$scratch/control.jsonl"
    printf '%s\n' "$control" | jq -e --argjson old "$summary" --arg k "$kind" '
      .profiles.spark == $old.profiles.spark and
      .profiles.default.outcomes.failed == (($old.profiles.default.outcomes.failed // 0) + 1) and
      .profiles.default.failures[$k] == ($old.profiles.default.failures[$k] + 1)
    ' >/dev/null
    check_status "$mode" "$scratch/control.jsonl" "$control"
    echo "$mode refused synthetic default $kind at $sample (exit $status)"

    [ "$version" = 56 ] || continue
    # Try to hide that exact failure behind an otherwise genuine Spark profile.
    spark=$(jq -nce 'first(inputs | select(.kind=="query" and (.root | startswith("spark/"))) |
      {required_session,session_profile_taint})' "$report")
    jq -c --argjson q "$sample" --argjson spark "$spark" '
      if .kind=="query" and .root==$q.root and .index==$q.index then
        . + $spark | .required_session.root_file=.root | .session_profile_taint.root_file=.root
      else . end
    ' "$scratch/control.jsonl" >"$scratch/forged.jsonl"
    key=$(printf '%s\n' "$sample" | jq -r '"\(.root):\(.index)"')
    if sh "$validate" "$mode" "$scratch/forged.jsonl" >"$scratch/out" 2>"$scratch/err" ||
       ! grep -Fq "inconsistent session/setup taint: $key" "$scratch/err"; then
        cat "$scratch/err" >&2
        echo "$mode: missing root/session rejection at $key" >&2
        exit 1
    fi
    echo "$mode rejected forged Spark metadata at $key"
done
echo "Profile scope self-tests passed; unsupported Spark diagnostics are not product evidence"
