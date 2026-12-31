#!/bin/sh
# Completed, immutable DF56 JSONL reports. Exit 0: resolved, 1: gaps, 2: invalid.
# This isolated serving-path diagnostic never qualifies native admission.
set -eu
invalid() { printf '%s\n' "$*" >&2; exit 2; }
[ "$#" -eq 2 ] || invalid "usage: $0 OFFICIAL-56.jsonl EXPLAIN-56.jsonl"
[ -f "$1" ] && [ -f "$2" ] && [ "$1" != "$2" ] && [ "$1" != - ] && [ "$2" != - ] ||
    invalid "expected separate inventory and EXPLAIN files"

scripts=$(dirname "$0")
sh "$scripts/compare-slt-versions.sh" --verify-56 "$1" >/dev/null ||
    invalid "invalid official DF56 inventory"

# --verify-56 pins setup, roots and accounting, not query contents. Use the
# occurrence fingerprint from validate-slt-inventory.sh without its outcome gate.
baseline=$scripts/../baselines/incremental-sql/datafusion-56.0.0.json
expected=$(jq -er .occurrences_sha256 "$baseline") || invalid "missing DF56 fingerprint"
digest=$(jq -r 'select(.kind=="query") | [.root,.index,.line,.conditions,.sql,.expected] | @json' "$1" |
    LC_ALL=C sort | sha256sum) || invalid "cannot fingerprint DF56 inventory"
[ "${digest%% *}" = "$expected" ] || invalid "DF56 query occurrence fingerprint changed"

report=$(jq -Rnce --arg raw "$1" '
def key: [.root,.index] | tojson;
def candidate:
  .kind == "query" and (.root | startswith("spark/") | not) and
  (.sql | test("^\\s*[Ee][Xx][Pp][Ll][Aa][Ii][Nn](?![[:alnum:]_])"));
# The pinned TT results use JSON-compatible string escapes. Decode the vector
# after the first field separator (which can also occur inside a plan line).
# Do not reconstruct Rust Debug from the two untrusted report arrays.
def exact($original):
  ", results: " as $sep |
  ($original | index($sep)) as $at |
  ($original | startswith("Results { ") and endswith(" }")) and $at != null and
  ($original[:$at] as $header |
   ($original[($at + ($sep | length)):-2] | fromjson) as $lines |
   ((.rowsort == false and ($header | contains(", sort_mode: None,"))) or
    (.rowsort == true and ($header | contains(", sort_mode: Some(RowSort),")))) and
   ($lines | type == "array" and length > 0 and
     all(.[]; type == "string" and (contains("<slt:ignore>") | not))) and
   .expected == $lines and .actual == $lines);
def inline_pattern:
  ltrimstr("Error(Inline(Regex(") | rtrimstr(")))") | fromjson;
def matched_error($original):
  (.actual | type == "string" and test("\\ADataFusion error: \\S")) and
  (.expected | type == "string") and $original == ("Error(" + .expected + ")") and
  # Bare query error has no message constraint. Decode the pinned Regex
  # Debug string once to recover the SLT pattern (including e.g. \$0).
  (if $original == "Error(Empty)" then true
   elif $original | startswith("Error(Inline(Regex(") and endswith(")))") then
     ($original | inline_pattern) as $pattern |
     ($pattern | startswith("DataFusion error: ")) and (.actual | test("\\A" + $pattern))
   else false end);
# Classify the stage from the pinned SQL and expectation, not the supplied
# outcome. A parser failure must not be promoted through the planner gate.
def format_parse_kind:
  if (.expected | startswith("Error(Inline(Regex(") and endswith(")))")) and
     (.sql | test("(?i)\\A\\s*explain\\s+format\\s+"))
  then (.expected | inline_pattern) as $pattern |
    if ($pattern | startswith("DataFusion error: SQL error: ParserError\\(\"Expected: an explain format ")) and
       (.sql | test("(?i)\\A\\s*explain\\s+format\\s+[0-9]+\\s+"))
    then "sql_parser"
    elif ($pattern | startswith("DataFusion error: Invalid or Unsupported Configuration: Invalid explain format\\.")) and
         (.sql | test("(?i)\\A\\s*explain\\s+format\\s+[a-z]+\\s+"))
    then "configuration"
    else null end
  else null end;
def matched_parse($q):
  ($q | format_parse_kind) as $kind |
  $kind != null and $q.connection == "Default" and $q.retry == "None" and
  $q.condition_evaluation == "eligible" and $q.conditions == "[]" and
  has("first_session_taint") and .first_session_taint == null and .scoped_isolation == false and
  (.detail | .parse_kind == $kind and .input_kind == "constant" and
   (.expected | type == "string") and $q.expected == ("Error(" + .expected + ")") and
   (($q.expected | inline_pattern) as $pattern |
    .actual | type == "string" and test("\\A(?:" + $pattern + ")\\z")));
def valid_input_kind:
  if type == "object" and has("input_kind") then
    .input_kind as $kind |
    any("published_batches", "constant", "fixture_provider", "fixture_view",
        "keyed_fixture", "physical_fixture", "series_fixture"; . == $kind)
  else true end;
def gaps:
  ["not_single_statement","parse_error","unsupported_statement","analyze_unsupported",
   "session_blocked","expectation_blocked","nonliteral_expectation","no_published_input",
   "read_rejected","setup_blocked","plan_error_mismatch","planning_failed","format_failed",
   "text_mismatch","missing_plan_error","panic"];

# Remove each verified occurrence exactly once; order across queries is immaterial.
reduce (inputs | fromjson) as $r ({pending:{},counts:{},total:0};
  if input_filename == $raw then
    if $r | candidate then
      ($r | key) as $k |
      if .pending[$k] != null then error("duplicate raw key: " + $k)
      else .pending[$k] = ($r | {line,sql,expected,connection,retry,conditions,condition_evaluation}) end
    else . end
  elif .summary != null then error("record after EXPLAIN summary")
  elif $r.kind == "explain_summary" then .summary = $r
  elif $r.kind != "explain" then error("unexpected EXPLAIN record")
  else
    ($r | key) as $k | .pending[$k] as $q |
    if $q == null or $q.line != $r.line or $q.sql != $r.sql then
      error("duplicate, unknown or altered EXPLAIN occurrence: " + $k)
    elif ($r.detail | valid_input_kind | not) then error("invalid input_kind: " + $k)
    elif $r.outcome == "exact_text" then
      if $r.detail | exact($q.expected) then . else error("invalid exact_text: " + $k) end
    elif $r.outcome == "matched_parse_error" then
      if $r | matched_parse($q) then . else error("invalid matched_parse_error: " + $k) end
    elif $r.outcome == "matched_plan_error" then
      if ($q | format_parse_kind) == null and ($r.detail | has("parse_kind") | not) and
         ($r.detail | matched_error($q.expected))
      then . else error("invalid matched_plan_error: " + $k) end
    elif ($r.outcome | type) != "string" or (gaps | index($r.outcome)) == null then
      error("unknown EXPLAIN outcome: " + $k)
    else . end |
    del(.pending[$k]) | .counts[$r.outcome] += 1 | .total += 1
  end) |
if .total != 2262 or (.pending | length) != 0 then error("expected all 2262 default EXPLAIN queries")
elif .summary != {kind:"explain_summary", profile:"datafusion_default_56.0.0",
                  scope:"isolated_serving_path_not_native_admission", qualification:false,
                  counts:.counts, total:.total} then error("missing or inconsistent EXPLAIN summary")
else .summary | .unresolved = (.total - (.counts.exact_text // 0) -
  (.counts.matched_plan_error // 0) - (.counts.matched_parse_error // 0))
end
' -- "$1" "$2") || invalid "invalid EXPLAIN evidence"
printf '%s\n' "$report"
printf '%s\n' "$report" | jq -e '.unresolved == 0' >/dev/null
