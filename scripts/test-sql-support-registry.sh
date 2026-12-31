#!/bin/sh
# Synthetic parser controls only. Never replace the checked-in registry.
set -eu
scripts=$(dirname "$0")
fixture=$scripts/../crates/velorix-runtime/tests/fixtures/sql-support-registry-v1.jsonl
name=tests::sql_registry_api_tests::registry_sql_combinations_public_lifecycle
window_name=tests::sql_registry_api_tests::registry_sql_windows_public_lifecycle
tmp=$(mktemp -d ./.sql-registry-test.XXXXXXXX)
trap 'rm -rf "$tmp"' 0
trap 'exit 1' HUP INT TERM

jq -r 'select(.suite == "sql_combination") | "\(.case_id[-3:]) PASSED \(.sql)"' "$fixture" >"$tmp/combinations"
echo 'TOTAL 214 PASSED 214 UNSUPPORTED 0 SCHEMA_MISMATCH 0 EXPECTATION_OR_EXECUTION_FAILURES 0' >>"$tmp/combinations"
jq -r 'select(.suite == "sql_window") | .case_id[-3:] as $id |
    (if .expected_outcome == "passed" then "Supported" else "Rejected" end) as $expected |
    "CASE \($id) \(.feature_family) \(.origin.label) \($expected) :: \(.sql)",
    "CLASS \($id) \(.observation_detail)"' "$fixture" >"$tmp/windows"
echo 'TOTAL 35 SUPPORTED 34 REJECTED 1 TWO_STAGE_PASSED 12 ERRORS 0 UNEXPECTED 0' >>"$tmp/windows"

summary='test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 412 filtered out; finished in 61.02s'
write_api_logs() {
    jq -r --arg suite "$1" 'select(.suite == $suite) |
        (if .case_id == "sql_window.032" then "API_REGISTRY_REJECTED" else "API_REGISTRY_OK" end) as $marker |
        "\($marker) \(.case_id) \(.sql_sha256)"' "$fixture" >"$tmp/$1.markers"
    {
        echo 'running 1 test'
        cat "$tmp/$1.markers"
        echo "test $2 has been running for over 60 seconds"
        echo "test $2 ... ok"
        echo "$summary"
    } >"$tmp/$1.parallel"
    {
        echo 'running 1 test'
        printf 'test %s ... ' "$2"
        cat "$tmp/$1.markers"
        echo ok
        echo "$summary"
    } >"$tmp/$1.serial"
}
write_api_logs sql_combination "$name"
write_api_logs sql_window "$window_name"

# The previous four-argument interface must not publish an incomplete registry.
if TMPDIR=$tmp sh "$scripts/generate-sql-support-registry.sh" "$tmp/combinations" "$tmp/windows" \
    "$tmp/sql_combination.parallel" "$tmp/output" >"$tmp/log" 2>&1 || [ -e "$tmp/output" ]; then
    echo 'missing window lifecycle argument accepted' >&2
    exit 1
fi

generate() {
    TMPDIR=$tmp sh "$scripts/generate-sql-support-registry.sh" "$tmp/combinations" "$1" "$2" "$3" "$tmp/output"
}

for layout in parallel serial; do
    if [ "$layout" = serial ]; then
        sed '1s/^/test baseline::generated_sql_combinations_match_datafusion ... /' "$tmp/combinations" >"$tmp/prefixed"
        mv "$tmp/prefixed" "$tmp/combinations"
        sed '1s/^/test baseline::generated_window_sql::deterministic_window_ranking_and_multiview_combinations_match_oracle ... /' "$tmp/windows" >"$tmp/prefixed"
        mv "$tmp/prefixed" "$tmp/windows"
    fi
    rm -f "$tmp/output"
    generate "$tmp/windows" "$tmp/sql_combination.$layout" "$tmp/sql_window.$layout" >/dev/null
    jq -se --arg name "$name" --arg window_name "$window_name" --slurpfile original "$fixture" '
        length == 249 and . == ($original | map(
            (if .suite == "sql_combination" then [$name] else [$window_name] end) as $api |
            .evidence.api = $api |
            .evidence.restart = (if .case_id == "sql_window.032" then [] else $api end) |
            .evidence.late_data = .evidence.restart))' "$tmp/output" >/dev/null
done

reject() {
    cat >"$tmp/bad"
    echo preserved >"$tmp/output"
    window_runtime=$tmp/windows
    combination_log=$tmp/sql_combination.parallel
    window_log=$tmp/sql_window.parallel
    case "$suite" in
        sql_combination) combination_log=$tmp/bad ;;
        sql_window) window_log=$tmp/bad ;;
        window_runtime) window_runtime=$tmp/bad ;;
    esac
    if generate "$window_runtime" "$combination_log" "$window_log" >"$tmp/log" 2>&1 || [ "$(cat "$tmp/output")" != preserved ]; then
        echo "invalid $suite log accepted or output overwritten: $1" >&2
        cat "$tmp/log" >&2
        exit 1
    fi
}

for suite in sql_combination sql_window; do
    parallel=$tmp/$suite.parallel
    serial=$tmp/$suite.serial
    sed "/${suite}[.]000/d" "$parallel" | reject missing
    sed "s/${suite}[.]001/$suite.000/" "$parallel" | reject duplicate
    sed "s/${suite}[.]000/$suite.999/" "$parallel" | reject out-of-range
    sed "s/${suite}[.]000/other.000/" "$parallel" | reject wrong-suite
    sed "/${suite}[.]000/s/$/ extra/" "$serial" | reject malformed
    awk 'NR == 2 { first = $0; next } NR == 3 { print; print first; next } { print }' "$parallel" | reject reordered
    awk 'NR == 2 { first = $3; id = $2; next }
         NR == 3 { print "API_REGISTRY_OK", id, $3; $3 = first }
         { print }' "$parallel" | reject swapped-hashes
    awk 'NR == 2 { first = $3 } NR == 3 { $3 = first } { print }' "$parallel" | reject duplicate-hash
    sed 's/registry_sql_[a-z]*_public_lifecycle/unrelated_test/g' "$serial" | reject wrong-test
    sed 's/running 1 test/running 0 tests/;s/1 passed/0 passed/' "$parallel" | reject filtered
    sed 's/ok$/FAILED/' "$serial" | reject failed
    sed 's/0 failed/1 failed/' "$parallel" | reject failed-summary
    sed '$d' "$parallel" | reject truncated
    sed '/^test result:/p' "$parallel" | reject duplicate-summary
    cat "$serial" "$parallel" | reject repeated
    { cat "$parallel"; echo 'error: test failed'; } | reject trailing-error
    { echo 'test unrelated ... ok'; cat "$parallel"; } | reject unrelated
    { cat "$tmp/$suite.markers"; cat "$parallel"; } | reject unrelated-markers
    sed "/${suite}[.]031/s/API_REGISTRY_OK/API_REGISTRY_REJECTED/" "$parallel" | reject unexpected-rejection
    if [ "$suite" = sql_window ]; then
        sed '/sql_window[.]032/d' "$parallel" | reject missing-rejection
        sed 's/API_REGISTRY_REJECTED/API_REGISTRY_OK/' "$serial" | reject false-success
        awk '$2 == "sql_window.032" { $3 = sprintf("%064d", 0) } { print }' "$parallel" | reject wrong-rejection-hash
        sed "s/$window_name/$name/g" "$parallel" | reject combination-test
    fi
done

# Preserve the totals and SQL digests, but move the runtime rejection off 032.
suite=window_runtime
sed '/^CASE 031 /s/ Supported :: / Rejected :: /
     /^CLASS 031 /s/SUPPORTED/REJECTED: synthetic/
     /^CASE 032 /s/ Rejected :: / Supported :: /
     /^CLASS 032 /s/REJECTED:.*/SUPPORTED/' "$tmp/windows" | reject moved-rejection
echo 'SQL registry log controls passed'
