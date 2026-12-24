#!/bin/sh
set -eu

usage() {
    echo "usage: $0 <sql-combination-log> <window-log> <output-jsonl>" >&2
    exit 2
}

[ "$#" -eq 3 ] || usage

combination_log=$1
window_log=$2
output=$3

scratch=$(mktemp -d "${TMPDIR:-/tmp}/velorix-sql-registry.XXXXXX")
trap 'rm -rf "$scratch"' EXIT HUP INT TERM

if command -v sha256sum >/dev/null 2>&1; then
    hash_file=sha256sum
else
    hash_file=shasum
fi

sql_sha256() {
    if [ "$hash_file" = sha256sum ]; then
        printf '%s' "$1" | sha256sum | cut -d ' ' -f 1
    else
        printf '%s' "$1" | shasum -a 256 | cut -d ' ' -f 1
    fi
}

awk '
/^[0-9][0-9][0-9] (PASSED|UNSUPPORTED|SCHEMA_MISMATCH) / {
    ordinal = $1 + 0
    status = $2
    prefix = $1 " " status " "
    sql = substr($0, length(prefix) + 1)
    if (ordinal < 30) family = "filter_project"
    else if (ordinal < 174) family = "aggregate"
    else if (ordinal < 194) family = "inner_join"
    else family = "left_join"
    print ordinal "\t" family "\t" status "\t" sql
}
' "$combination_log" >"$scratch/combination.tsv"

awk '
/^CASE [0-9][0-9][0-9] / {
    separator = index($0, " :: ")
    if (separator == 0) next
    prefix = substr($0, 1, separator - 1)
    sql = substr($0, separator + 4)
    fields = split(prefix, item, " ")
    ordinal = item[2] + 0
    family[ordinal] = item[3]
    label[ordinal] = item[4]
    expected[ordinal] = item[fields]
    sql_by_ordinal[ordinal] = sql
    order[++count] = ordinal
}
/^CLASS [0-9][0-9][0-9] / {
    ordinal = $2 + 0
    prefix = $1 " " $2 " "
    actual[ordinal] = substr($0, length(prefix) + 1)
}
END {
    for (position = 1; position <= count; position++) {
        ordinal = order[position]
        print ordinal "\t" family[ordinal] "\t" label[ordinal] "\t" expected[ordinal] "\t" actual[ordinal] "\t" sql_by_ordinal[ordinal]
    }
}
' "$window_log" >"$scratch/window.tsv"

[ "$(wc -l <"$scratch/combination.tsv" | tr -d ' ')" -eq 214 ] || {
    echo "expected 214 SQL-combination observations" >&2
    exit 1
}
[ "$(wc -l <"$scratch/window.tsv" | tr -d ' ')" -eq 35 ] || {
    echo "expected 35 window observations" >&2
    exit 1
}
grep -Fq 'TOTAL 214 PASSED 214 UNSUPPORTED 0 SCHEMA_MISMATCH 0 EXPECTATION_OR_EXECUTION_FAILURES 0' "$combination_log" || {
    echo "SQL-combination log is not a complete passing run" >&2
    exit 1
}
grep -Fq 'ERRORS 0 UNEXPECTED 0' "$window_log" || {
    echo "window log is not a complete passing run" >&2
    exit 1
}

mkdir -p "$(dirname "$output")"

while IFS="$(printf '\t')" read -r index family status sql; do
    detail=$status
    if [ "$status" = PASSED ]; then
        observed=passed
        support_status=supported_bounded
    else
        observed=rejected
        support_status=unclassified
    fi
    sha=$(sql_sha256 "$sql")
    jq -cn \
        --arg case_id "$(printf 'sql_combination.%03d' "$index")" \
        --argjson index "$index" \
        --arg family "$family" \
        --arg sql "$sql" \
        --arg sql_sha256 "$sha" \
        --arg expected_outcome passed \
        --arg observed_outcome "$observed" \
        --arg support_status "$support_status" \
        --arg detail "$detail" \
        '{schema_version:1,case_id:$case_id,suite:"sql_combination",feature_family:$family,sql:$sql,sql_sha256:$sql_sha256,expected_outcome:$expected_outcome,observed_outcome:$observed_outcome,support_status:$support_status,observation_detail:$detail,origin:{path:"crates/velorix-runtime/tests/sql_combination_conformance.rs",test:"baseline::generated_sql_combinations_match_datafusion",index:$index},evidence:{admission:["baseline::generated_sql_combinations_match_datafusion"],runtime:["baseline::generated_sql_combinations_match_datafusion"],api:[],restart:[],late_data:[]}}'
done <"$scratch/combination.tsv" >"$scratch/registry.jsonl"

while IFS="$(printf '\t')" read -r index family label expected actual sql; do
    case "$expected:$actual" in
        Supported:SUPPORTED*)
            expected_outcome=passed
            observed_outcome=passed
            support_status=supported_bounded
            runtime_evidence='["baseline::generated_window_sql::deterministic_window_ranking_and_multiview_combinations_match_oracle"]'
            ;;
        Rejected:REJECTED:*)
            expected_outcome=rejected
            observed_outcome=rejected
            support_status=unclassified
            runtime_evidence='[]'
            ;;
        Probe:PROBE:*)
            expected_outcome=probe
            observed_outcome=probe
            support_status=unverified
            runtime_evidence='["baseline::generated_window_sql::deterministic_window_ranking_and_multiview_combinations_match_oracle"]'
            ;;
        *)
            echo "unexpected window classification at $index: expected $expected, observed $actual" >&2
            exit 1
            ;;
    esac
    sha=$(sql_sha256 "$sql")
    jq -cn \
        --arg case_id "$(printf 'sql_window.%03d' "$index")" \
        --argjson index "$index" \
        --arg family "$family" \
        --arg label "$label" \
        --arg sql "$sql" \
        --arg sql_sha256 "$sha" \
        --arg expected_outcome "$expected_outcome" \
        --arg observed_outcome "$observed_outcome" \
        --arg support_status "$support_status" \
        --arg detail "$actual" \
        --argjson runtime_evidence "$runtime_evidence" \
        '{schema_version:1,case_id:$case_id,suite:"sql_window",feature_family:$family,sql:$sql,sql_sha256:$sql_sha256,expected_outcome:$expected_outcome,observed_outcome:$observed_outcome,support_status:$support_status,observation_detail:$detail,origin:{path:"crates/velorix-runtime/tests/sql_window_combinations.rs",test:"baseline::generated_window_sql::deterministic_window_ranking_and_multiview_combinations_match_oracle",index:$index,label:$label},evidence:{admission:["baseline::generated_window_sql::deterministic_window_ranking_and_multiview_combinations_match_oracle"],runtime:$runtime_evidence,api:[],restart:[],late_data:[]}}'
done <"$scratch/window.tsv" >>"$scratch/registry.jsonl"

jq -s -e '
    length == 249 and
    (all(.[]; .schema_version == 1 and
        (.case_id | test("^sql_(combination|window)[.][0-9]{3}$")) and
        (.sql_sha256 | test("^[0-9a-f]{64}$")) and
        (.support_status | IN("supported_bounded", "unclassified", "unverified")) and
        (.expected_outcome | IN("passed", "rejected", "probe")) and
        (.observed_outcome | IN("passed", "rejected", "probe")))) and
    ((map(.case_id) | unique | length) == 249) and
    ((map(select(.suite == "sql_combination")) | length) == 214) and
    ((map(select(.suite == "sql_window")) | length) == 35)
' "$scratch/registry.jsonl" >/dev/null

mv "$scratch/registry.jsonl" "$output"
echo "wrote 249 SQL support registry records to $output"
