#!/bin/sh
# Offline verifier controls. The supplied DF56 inventories are read-only.
set -eu
[ "$#" -eq 2 ] || { echo "usage: $0 OFFICIAL-56.jsonl EXPLAIN-56.jsonl" >&2; exit 2; }
scripts=$(dirname "$0")
raw=$1
plans=$2
tmp=$(mktemp -d ./.slt-explain.XXXXXXXX)
copy=$tmp/control.jsonl
cleanup() {
    for f in "$copy" "$tmp/seed" "$tmp/out" "$tmp/err"; do
        if [ -f "$f" ]; then rm "$f"; fi
    done
    rmdir "$tmp"
}
trap cleanup 0
trap 'exit 1' HUP INT TERM
export TMPDIR="$tmp"

# Independently count gaps, including any outcome absent from other runs.
# A broken input gate or jq crash is not a successful negative control.
check() {
    status=0
    sh "$scripts/verify-slt-explain.sh" "$raw" "$2" >"$tmp/out" 2>"$tmp/err" || status=$?
    if [ "$#" -eq 3 ]; then
        if [ "$status" -eq 2 ] && [ ! -s "$tmp/out" ] && grep -Fq "$3" "$tmp/err"; then
            return
        fi
    elif jq -se --argjson status "$status" --slurpfile result "$tmp/out" '
        .[-1] as $summary | .[:-1] |
        (map(select(.outcome != "exact_text" and .outcome != "matched_plan_error" and
                    .outcome != "matched_parse_error")) | length) as $gaps |
        length == 2262 and $summary.total == length and
        $result == [$summary + {unresolved:$gaps}] and
        $status == (if $gaps == 0 then 0 else 1 end)
    ' "$2" >/dev/null; then
        return
    fi
    echo "$1: unexpected verifier result (exit $status)" >&2
    cat "$tmp/out" "$tmp/err" >&2
    exit 1
}

check original "$plans"
original=$(jq -r '"\(.total) occurrences, \(.unresolved) unresolved"' "$tmp/out")

# Seed private controls from the fingerprinted expectations, not from which
# plans happened to succeed. This also exercises reports with no matches.
jq -nce --slurpfile report "$plans" '
    def key: [.root,.index] | tojson;
    INDEX($report[:-1][]; key) as $rows |
    [inputs | select(.kind == "query" and $rows[key] != null) | {root,index,expected}] as $queries |
    def sample(condition; patch):
        (first($queries[] | select(condition)) // error("missing DF56 control expectation")) as $q |
        $rows[$q | key] + ($q | patch);
    def text($sorted; $kind):
        (.expected | ", results: " as $sep | .[(index($sep) + ($sep | length)):-2] | fromjson) as $lines |
        {outcome:"exact_text", detail:{input_kind:$kind, rowsort:$sorted, expected:$lines, actual:$lines}};
    def planner_error($message; $kind):
        {outcome:"matched_plan_error", detail:{input_kind:$kind, actual:$message,
            expected:(.expected | ltrimstr("Error(") | rtrimstr(")"))}};
    # Only the two pinned literal FORMAT patterns are used as controls.
    def parse_error($kind):
        (.expected | ltrimstr("Error(Inline(Regex(") | rtrimstr(")))") | fromjson |
            gsub("\\\\(?=[().])"; "")) as $message |
        {outcome:"matched_parse_error", first_session_taint:null, scoped_isolation:false,
         detail:{input_kind:"constant", parse_kind:$kind, actual:$message,
            expected:(.expected | ltrimstr("Error(") | rtrimstr(")"))}};
    {
        plain: sample(.expected | contains(", sort_mode: None,") and (contains("<slt:ignore>") | not);
                      text(false; "published_batches")),
        sorted: sample(.expected | contains(", sort_mode: Some(RowSort),"); text(true; "fixture_view")),
        wildcard: sample(.expected | contains(", sort_mode: None,") and contains("<slt:ignore>");
                         text(false; "fixture_provider") | .outcome = "nonliteral_expectation"),
        bare: sample(.expected == "Error(Empty)"; planner_error("DataFusion error: planning failed"; "fixture_provider")),
        numeric: sample(.expected | contains("Expected: an explain format such as TREE"); parse_error("sql_parser")),
        config: sample(.expected | contains("Invalid explain format"); parse_error("configuration")),
        dollar: sample(.expected | contains("\\\\$0");
                       planner_error("DataFusion error: Error during planning: Invalid placeholder, zero is not a valid index: $0"; "constant"))
    } as $cases |
    $cases + {summary:$report[-1], rest:($rows | delpaths([$cases[] | [key]]) | map(.))}
' -- "$raw" >"$tmp/seed"

# Exercise the standalone diagnostic directly. Keep valid labels, prefixes
# and counts so neither the inventory verifier nor a bad summary can mask a bug.
diagnostic_parse_control() {
    jq -ce "$2"' | .numeric, .config,
        (.summary | .total = 2 | .counts = {matched_parse_error:2})
    ' "$tmp/seed" >"$copy"
    status=0
    sh "$scripts/report-slt-plan-differences.sh" "$copy" >"$tmp/out" 2>"$tmp/err" || status=$?
    if [ "$3" = valid ]; then
        if [ "$status" -eq 0 ] && jq -e '.summary.counts.matched_parse_error == 2 and
            .text_mismatches == 0' "$tmp/out" >/dev/null; then
            return
        fi
    elif [ "$status" -eq 2 ] && [ ! -s "$tmp/out" ] &&
         jq -Rse 'contains("invalid matched_parse_error:")' "$tmp/err" >/dev/null; then
        return
    fi
    echo "$1: unexpected diagnostic result (exit $status)" >&2
    cat "$tmp/out" "$tmp/err" >&2
    exit 1
}
diagnostic_parse_control parse-valid '.' valid
diagnostic_parse_control parse-contradiction '.numeric.detail.actual |= sub("123"; "456")' invalid
diagnostic_parse_control parse-trailing-text '.config.detail.actual += " extra"' invalid

# Edit JSON values, including existing labels, without introducing duplicate
# keys. Recount from scratch so a tamper cannot fail just on stale counts.
control() {
    jq -ce "$2"' |
        .summary as $summary | (.rest + [del(.summary,.rest)[]]) as $rows |
        $rows[], ($summary | .total = ($rows | length) |
            .counts = (reduce $rows[] as $r ({}; .[$r.outcome] += 1)))
    ' "$tmp/seed" >"$copy"
    if [ "$#" -eq 3 ]; then
        check "$1" "$copy" "$3"
    else
        check "$1" "$copy"
    fi
}

control labeled-and-escaped-dollar '.'
control keyed-fixture '.plain.detail.input_kind = "keyed_fixture"'
control physical-fixture '.plain.detail.input_kind = "physical_fixture"'
control forged-physical '.plain.detail |= (.input_kind = "physical_fixture" | .actual[0] += " ")' 'invalid exact_text:'
control series-fixture '.plain.detail.input_kind = "series_fixture"'
control forged-series '.plain.detail |= (.input_kind = "series_fixture" | .actual[0] += " ")' 'invalid exact_text:'
control unlabeled 'del(.plain.detail.input_kind, .bare.detail.input_kind)'
control unknown-kind '.sorted.detail.input_kind = "unknown"' 'invalid input_kind:'
control null-kind-on-gap '.wildcard.detail.input_kind = null' 'invalid input_kind:'

control forged-pair '.plain.detail |= (.actual[0] += " forged" | .expected = .actual)' 'invalid exact_text:'
control missing-line '.plain.detail.actual |= .[1:]' 'invalid exact_text:'
control hidden-rowsort '.sorted.detail.rowsort = false' 'invalid exact_text:'
control literal-wildcard '.wildcard.outcome = "exact_text"' 'invalid exact_text:'

wrong='.dollar.detail.actual = "DataFusion error: unrelated"'
control wrong-message "$wrong" 'invalid matched_plan_error:'
control disclosed-mismatch "$wrong"' | .dollar.outcome = "plan_error_mismatch"'
control forged-regex-and-message "$wrong"' | .dollar.detail.expected = "Inline(Regex(\"DataFusion error: unrelated\"))"' \
    'invalid matched_plan_error:'
control blank-error '.bare.detail.actual = "DataFusion error:   "' 'invalid matched_plan_error:'

control parse-regex '.numeric.detail.expected = .config.detail.expected' 'invalid matched_parse_error:'
control parse-unrelated '.config.detail.actual = "DataFusion error: Invalid or Unsupported Configuration: unrelated"' \
    'invalid matched_parse_error:'
control parse-suffix '.numeric.detail.actual += " extra"' 'invalid matched_parse_error:'
control parse-kind '.config.detail.parse_kind = "sql_parser"' 'invalid matched_parse_error:'
control parse-session '.config.first_session_taint = {"kind":"unsafe_query"}' 'invalid matched_parse_error:'
control parse-isolated '.numeric.scoped_isolation = true' 'invalid matched_parse_error:'
control parse-provider '.config.detail.input_kind = "fixture_provider"' 'invalid matched_parse_error:'
control parse-as-plan '.numeric.outcome = "matched_plan_error" | del(.numeric.detail.parse_kind)' \
    'invalid matched_plan_error:'
control plan-as-parse '.dollar.outcome = "matched_parse_error" | .dollar.detail.parse_kind = "sql_parser"' \
    'invalid matched_parse_error:'
control bare-as-parse '.bare.outcome = "matched_parse_error" | .bare.detail.parse_kind = "configuration"' \
    'invalid matched_parse_error:'
control unresolved-parse '.config |= (.outcome = "parse_error" | .detail = .detail.actual)'

control omitted-occurrence 'del(.sorted)' 'expected all 2262 default EXPLAIN queries'
control duplicate-occurrence '.plain = .sorted' 'duplicate, unknown or altered EXPLAIN occurrence:'
jq -c 'if .kind == "explain_summary" then .total -= 1 else . end' -- "$plans" >"$copy"
check wrong-total "$copy" 'missing or inconsistent EXPLAIN summary'
echo "SLT EXPLAIN controls passed ($original)"
