#!/bin/sh
set -eu

usage() {
    echo "usage: $0 <sql-combination-log> <window-log> <combination-lifecycle-log> <window-lifecycle-log> <output-jsonl>" >&2
    exit 2
}

[ "$#" -eq 5 ] || usage

combination_log=$1
window_log=$2
api_log=$3
window_api_log=$4
output=$5
api_test=tests::sql_registry_api_tests::registry_sql_combinations_public_lifecycle
window_api_test=tests::sql_registry_api_tests::registry_sql_windows_public_lifecycle

scratch=$(mktemp -d "${TMPDIR:-/tmp}/velorix-sql-registry.XXXXXX")
trap 'rm -rf "$scratch"' 0
trap 'exit 1' HUP INT TERM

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

# Capture stdout and stderr together from --exact --nocapture --color never.
# A serial libtest can print "test NAME ... " before the first marker and
# "ok" on its own line. Otherwise the complete test line follows the markers.
# The filtered-out count is for *other* tests in the same binary.
parse_api_log() {
    awk -v name="$1" -v suite="$2" -v total="$3" '
    BEGIN { prefix = "test " name " ... " }
    { sub(/\r$/, "") }
    /^[[:space:]]*$/ { next }
    !started {
        if ($0 == "running 1 test") started = 1
        else if (/API_REGISTRY|^[[:space:]]*(running [0-9]|test |ok$)|panicked at|FAILED|error(\[[^]]+\])?:/) exit 1
        next
    }
    done { exit 1 }
    passed {
        if ($0 !~ /^test result: ok[.] 1 passed; 0 failed; 0 ignored; 0 measured; [0-9]+ filtered out; finished in [0-9]+([.][0-9]+)?s$/) exit 1
        done = 1
        next
    }
    $0 == "test " name " has been running for over 60 seconds" && !notice { notice = 1; next }
    count == total && $0 == (serial ? "ok" : prefix "ok") { passed = 1; next }
    !count && !serial && index($0, prefix) == 1 {
        serial = 1
        $0 = substr($0, length(prefix) + 1)
        if ($0 == "") next
    }
    {
        # The API test verifies the ordinal and unique SQL digests, then runs in order.
        id = sprintf("%s.%03d", suite, count)
        marker = (id == "sql_window.032" ? "API_REGISTRY_REJECTED" : "API_REGISTRY_OK")
        if ($0 != marker " " id " " $3 ||
            length($3) != 64 || $3 !~ /^[0-9a-f]+$/ || seen[$3]++) exit 1
        print $2, $3
        count++
    }
    END { if (!done) exit 1 }
    ' "$4" || {
        echo "expected one passing $1 run with $3 ordered $2 API markers and unique SQL hashes" >&2
        exit 1
    }
}

parse_api_log "$api_test" sql_combination 214 "$api_log" >"$scratch/api.txt"
parse_api_log "$window_api_test" sql_window 35 "$window_api_log" >"$scratch/window-api.txt"

awk '
NR == FNR { api_hash[$1] = $2; next }
{ sub(/^test baseline::generated_sql_combinations_match_datafusion [.][.][.] /, "") }
/^[0-9][0-9][0-9] (PASSED|UNSUPPORTED|SCHEMA_MISMATCH) / {
    ordinal = $1 + 0
    if (ordinal != count++ || ordinal >= 214) exit 1
    status = $2
    prefix = $1 " " status " "
    sql = substr($0, length(prefix) + 1)
    if (ordinal < 30) family = "filter_project"
    else if (ordinal < 174) family = "aggregate"
    else if (ordinal < 194) family = "inner_join"
    else family = "left_join"
    print ordinal "\t" family "\t" status "\t" api_hash["sql_combination." $1] "\t" sql
}
' "$scratch/api.txt" "$combination_log" >"$scratch/combination.tsv" || {
    echo "expected SQL-combination observations 000 through 213 in order" >&2
    exit 1
}

awk '
NR == FNR { api_hash[$1] = $2; next }
{ sub(/^test baseline::generated_window_sql::deterministic_window_ranking_and_multiview_combinations_match_oracle [.][.][.] /, "") }
/^CASE [0-9][0-9][0-9] / {
    separator = index($0, " :: ")
    if (separator == 0) exit 1
    prefix = substr($0, 1, separator - 1)
    sql = substr($0, separator + 4)
    fields = split(prefix, item, " ")
    ordinal = item[2] + 0
    if (ordinal != count++ || ordinal >= 35 || fields != 5) exit 1
    family[ordinal] = item[3]
    label[ordinal] = item[4]
    expected[ordinal] = item[fields]
    sql_by_ordinal[ordinal] = sql
}
/^CLASS [0-9][0-9][0-9] / {
    ordinal = $2 + 0
    if (ordinal != classified++ || ordinal >= count) exit 1
    prefix = $1 " " $2 " "
    actual[ordinal] = substr($0, length(prefix) + 1)
}
END {
    if (count != classified) exit 1
    for (ordinal = 0; ordinal < count; ordinal++) {
        id = sprintf("sql_window.%03d", ordinal)
        if ((id == "sql_window.032") != (expected[ordinal] == "Rejected")) exit 1
        print ordinal "\t" family[ordinal] "\t" label[ordinal] "\t" expected[ordinal] "\t" actual[ordinal] "\t" api_hash[id] "\t" sql_by_ordinal[ordinal]
    }
}
' "$scratch/window-api.txt" "$window_log" >"$scratch/window.tsv" || {
    echo "expected ordered window observations with only sql_window.032 rejected" >&2
    exit 1
}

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
grep -Fxq 'TOTAL 35 SUPPORTED 34 REJECTED 1 TWO_STAGE_PASSED 12 ERRORS 0 UNEXPECTED 0' "$window_log" || {
    echo "window log is not a complete passing run" >&2
    exit 1
}

# Restart here means a fresh app recovering its checkpoint, not an OS reboot.
while IFS="$(printf '\t')" read -r index family status api_hash sql; do
    case_id=$(printf 'sql_combination.%03d' "$index")
    sha=$(sql_sha256 "$sql")
    if [ "$status" != PASSED ] || [ "$api_hash" != "$sha" ]; then
        echo "$case_id: expected passing SQL and matching API SQL SHA-256" >&2
        exit 1
    fi
    jq -cn \
        --arg case_id "$case_id" \
        --argjson index "$index" \
        --arg family "$family" \
        --arg sql "$sql" \
        --arg sql_sha256 "$sha" \
        --arg api_test "$api_test" \
        '{schema_version:1,case_id:$case_id,suite:"sql_combination",feature_family:$family,sql:$sql,sql_sha256:$sql_sha256,
          expected_outcome:"passed",observed_outcome:"passed",support_status:"supported_bounded",observation_detail:"PASSED",
          origin:{path:"crates/velorix-runtime/tests/sql_combination_conformance.rs",test:"baseline::generated_sql_combinations_match_datafusion",index:$index},
          evidence:{admission:["baseline::generated_sql_combinations_match_datafusion"],runtime:["baseline::generated_sql_combinations_match_datafusion"],
                    api:[$api_test],restart:[$api_test],late_data:[$api_test]}}'
done <"$scratch/combination.tsv" >"$scratch/registry.jsonl"

while IFS="$(printf '\t')" read -r index family label expected actual api_hash sql; do
    case_id=$(printf 'sql_window.%03d' "$index")
    sha=$(sql_sha256 "$sql")
    if [ "$api_hash" != "$sha" ]; then
        echo "$case_id: expected matching API SQL SHA-256" >&2
        exit 1
    fi
    case "$expected:$actual" in
        Supported:SUPPORTED)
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
        *)
            echo "unexpected window classification at $index: expected $expected, observed $actual" >&2
            exit 1
            ;;
    esac
    jq -cn \
        --arg case_id "$case_id" \
        --arg api_test "$window_api_test" \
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
        '(if $observed_outcome == "passed" then [$api_test] else [] end) as $lifecycle |
         {schema_version:1,case_id:$case_id,suite:"sql_window",feature_family:$family,sql:$sql,sql_sha256:$sql_sha256,
          expected_outcome:$expected_outcome,observed_outcome:$observed_outcome,support_status:$support_status,observation_detail:$detail,
          origin:{path:"crates/velorix-runtime/tests/sql_window_combinations.rs",test:"baseline::generated_window_sql::deterministic_window_ranking_and_multiview_combinations_match_oracle",index:$index,label:$label},
          evidence:{admission:["baseline::generated_window_sql::deterministic_window_ranking_and_multiview_combinations_match_oracle"],
                    runtime:$runtime_evidence,api:[$api_test],restart:$lifecycle,late_data:$lifecycle}}'
done <"$scratch/window.tsv" >>"$scratch/registry.jsonl"

jq -s -e '
    length == 249 and
    (all(.[]; .schema_version == 1 and
        (.case_id | test("^sql_(combination|window)[.][0-9]{3}$")) and
        (.sql_sha256 | test("^[0-9a-f]{64}$")) and
        (.support_status | IN("supported_bounded", "unclassified")) and
        (.expected_outcome | IN("passed", "rejected")) and
        .observed_outcome == .expected_outcome)) and
    ((map(.case_id) | unique | length) == 249) and
    ((map(select(.suite == "sql_combination")) | length) == 214) and
    ((map(select(.suite == "sql_window")) | length) == 35) and
    ((map(select(.suite == "sql_window" and .observed_outcome == "passed")) | length) == 34) and
    ((map(select(.suite == "sql_window" and .origin.index >= 20 and .origin.index <= 31 and
                 .feature_family == "chained_view" and .observed_outcome == "passed")) | length) == 12)
' "$scratch/registry.jsonl" >/dev/null

mkdir -p "$(dirname "$output")"
mv "$scratch/registry.jsonl" "$output"
echo "wrote 249 SQL support registry records to $output"
