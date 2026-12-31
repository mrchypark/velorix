#!/bin/sh
# Run from the repository root on a completed, immutable JSONL inventory.
set -eu
baseline=baselines/incremental-sql/datafusion-55.1.0.json
scope=all
case $#:${1-} in
    1:*) mode=legacy; report=$1 ;;
    2:--product-56|2:--differential-55) mode=$1; report=$2; scope=default ;;
    2:--all-56|2:--all-55) mode=$1; report=$2 ;;
    *) echo "usage: $0 [--product-56|--differential-55|--all-56|--all-55] REPORT" >&2; exit 2 ;;
esac
[ -s "$report" ] || { echo "Missing or empty inventory: $report" >&2; exit 1; }

if [ "$mode" = --product-56 ] || [ "$mode" = --all-56 ]; then
    version=56.0.0
    verify=--verify-56
    manifest_sha=197ea666e8d7cef6a5b407ce38466c81fef6cc1a6949a0b65e0fff479cca9297
    baseline=baselines/incremental-sql/datafusion-56.0.0.json
    # Fixed pre-change 56E reference, never generated from the candidate.
    digest=$(sha256sum "$baseline")
    [ "${digest%% *}" = 35ea71b9e1c46183a336d867f7bfff3f015dedccecc8962702e813a8d51e2a88 ] || {
        echo "$version: known-result baseline digest mismatch" >&2
        exit 1
    }
    expected=$(jq -er .occurrences_sha256 "$baseline")
else
    version=55.1.0
    verify=--verify-55
    manifest_sha=e5852e6fb863941fd7eb1229d2a09458d473c6c733786d4cb5d4a0927f0d3573
    expected=$(jq -er .occurrences_sha256 "$baseline")
fi
manifest=crates/velorix-runtime/tests/fixtures/datafusion-$version.files.sha256
digest=$(sha256sum "$manifest")
[ "${digest%% *}" = "$manifest_sha" ] || {
    echo "$version: corpus manifest digest mismatch" >&2
    exit 1
}
# The comparator pins statement and include keys independently of query
# counts and classifies failures from explicit native attempt evidence.
summary=$(sh scripts/compare-slt-versions.sh "$verify" "$report")

# Ignore checkout-specific absolute paths. Pin SQL and expectations even
# for blocked occurrences. The Rust runner verifies every upstream file.
fingerprint=$(jq -r 'select(.kind=="query")|[.root,.index,.line,.conditions,.sql,.expected]|@json' "$report" |
    LC_ALL=C sort | sha256sum)
if [ "${fingerprint%% *}" != "$expected" ]; then
    echo "$version: SQL corpus occurrence fingerprint changed" >&2
    exit 1
fi

# Include expansions are parser events, not standalone JSONL records.
# Both pins have 87 directives and 171 expansions (not the .slt.part count).
jq -ne --arg mode "$mode" '
  # history55 protects all 55Wb failures except these four Spark occurrences.
  # The comparator has already authenticated the root, index and match evidence.
  def additional_55wb_failure:
    (.root == "spark/math/factorial.slt" and .index == 11) or
    (.root == "spark/math/pow.slt" and (.index == 14 or .index == 26)) or
    (.root == "spark/string/concat.slt" and .index == 10);
  reduce inputs as $r (0;
    if $r.kind == "file" then
      if $r.remaining_include_depth != 0 then error("unclosed include: " + $r.root)
      else . + ($r.counts.include_expansions // 0) end
    elif $r.kind == "summary" then
      if . != 171 or $r.counts.include_expansions != . or $r.counts.include_directives != 87
      then error("unexpected include counts") else . end
    elif $r.kind != "query" then .
    elif ($mode | endswith("-55")) and ($r | additional_55wb_failure) and
         $r.outcome != "failed" and $r.outcome != "isolated_pass"
    then error("unverified 55Wb Spark failure: \($r.root):\($r.index): \($r.outcome)")
    elif $r.outcome == "passed" and ($r.required_session.replayed == false or $r.session_profile_taint != null)
    then error("unreplayed session counted as full pass")
    elif $r.outcome == "oracle_order_policy_difference" then
      ($r.detail | ltrimstr("POLICY_DIFFERENCE:") | fromjson) as $d |
      if $d.kind == "materialized_snapshot_order_is_not_sql_order" and
         $d.rows_equal_as_unordered_multiset == true and
         $d.snapshot_rows != $d.expected_sql_rows and
         ($d.snapshot_rows | sort) == ($d.expected_sql_rows | sort)
      then . else error("invalid order discrepancy") end
    else . end)' "$report" >/dev/null

# Keep the original single-report 55 baseline gate available unchanged.
if [ "$mode" = legacy ]; then
    exec jq -s -e --slurpfile baseline "$baseline" -f scripts/validate-slt-inventory.jq "$report" >/dev/null
fi
printf '%s\n' "$summary"
# Never filter the input or replace global fields in the verified summary.
# Scope only the failure verdict, after all whole-inventory checks.
gate=$(printf '%s\n' "$summary" | jq -ce --arg scope "$scope" '
  if (.outcomes.not_run // 0) != 0 then error("incomplete inventory: not_run")
  elif (.outcomes.failed // 0) != (.failures.executed + .failures.not_executed) or
       (.outcomes.failed // 0) != (.failures.official_result_mismatch + .failures.official_type_mismatch + .failures.other)
  then error("inconsistent failure accounting")
  elif .profiles.spark.scope != "unsupported" or
       .profiles.default.scope != (if .version == "56.0.0" then "product" else "differential" end)
  then error("missing or invalid verified profile scopes")
  elif $scope == "default" then .profiles.default else . end')
printf '%s\n' "$summary" | jq -r --arg scope "$scope" '
  def counts:
    "\(.queries) queries, \(.strict_full) strict full, \(.isolated) isolated, " +
    "\(.outcomes.adapter_blocked // 0) adapter blocked, \(.outcomes.admission_rejected // 0) admission rejected, " +
    "\(.outcomes.failed // 0) failed (\(.failures.official_result_mismatch) result, " +
    "\(.failures.official_type_mismatch) type, \(.failures.other) other)";
  "\(.version) gate=\($scope); default (\(.profiles.default.scope)): \(.profiles.default | counts)",
  "\(.version) unsupported Spark diagnostics (not product evidence): \(.profiles.spark | counts); raw failures=\(.outcomes.failed // 0)"
' >&2
failed=$(printf '%s\n' "$gate" | jq -er '.outcomes.failed // 0')
breakdown=$(printf '%s\n' "$gate" | jq -er '
    .failures | "\(.executed) native query execution attempted, \(.not_executed) not attempted; \(.official_result_mismatch) official result mismatches, \(.official_type_mismatch) official type mismatches, \(.other) other"')
if [ "$verify" = --verify-56 ]; then
    if reason=$(jq -ne --slurpfile baseline "$baseline" --argjson summary "$summary" \
        --arg scope "$scope" \
        -f scripts/validate-slt-inventory-56.jq "$report" 2>&1 >/dev/null); then
        exit 0
    else
        status=$?
        printf '%s\n' "$reason" | jq -Rr --arg n "$failed" --arg split "$breakdown" '
            sub("56\\.0\\.0: \($n) execution failures"; "56.0.0: \($n) failed queries (\($split))")' >&2
        exit "$status"
    fi
fi

# Keep the original 55 outcomes visible even after a verified correction.
# A full-to-isolated transition is a loss of full evidence, never a full pass.
printf '%s\n' "$summary" | jq -r '
  .historical.changes | group_by(.baseline,.actual)[] |
  "55.1.0 historical: \(.[0].baseline) -> \(.[0].actual): \(length) (see historical.changes)"
' >&2
if [ "$failed" -gt 0 ]; then
    echo "$version differential ($scope): $failed failed queries ($breakdown); not a corpus pass" >&2
    # Exit 3 only after a complete report has been validated. Keep that
    # summary available for diagnostics even when a non-oracle failure is fatal.
    if ! printf '%s\n' "$gate" | jq -e '.failures.other == 0' >/dev/null; then
        echo "$version: non-oracle failure; refusing differential waiver" >&2
        exit 3
    fi
fi
