#!/bin/sh
# Read-only DF56 diagnostic. A valid report exits 0 even with differences.
# Check internal consistency only; this does not authenticate the SQL corpus.
set -eu
if [ "$#" -ne 1 ]; then
    echo "usage: $0 EXPLAIN.jsonl" >&2
    exit 2
fi

jq -Rne '
def natural: type == "number" and . >= 0 and . == floor;
def text: type == "string" and length > 0;
def lines: type == "array" and all(.[]; type == "string");
# Unlike the verifier this script has no fingerprinted pattern source.
# Check the same literal escaping as the harness before compiling the regex.
def exact_parse_message:
  (.expected | text and startswith("Inline(Regex(") and endswith("))")) and
  (.actual | text) and
  ((.expected | ltrimstr("Inline(Regex(") | rtrimstr("))") | try fromjson catch null) as $pattern |
   (.actual | split("") | map(. as $c |
     if "\\.^$|?*+()[]{}" | contains($c) then "\\" + $c else $c end) | join("")) as $literal |
   $pattern == $literal and (.actual | test("\\A(?:" + $pattern + ")\\z")));
def known:
  . as $status |
  ["exact_text","text_mismatch","matched_plan_error","matched_parse_error","plan_error_mismatch",
   "missing_plan_error","not_single_statement","parse_error","unsupported_statement",
   "analyze_unsupported","session_blocked","expectation_blocked","nonliteral_expectation",
   "no_published_input","read_rejected","setup_blocked","planning_failed","format_failed",
   "panic"] | index($status) != null;

# Compare original vectors by zero-based row, without realigning or sorting.
# A null side means absent, not an empty string. Inspect suffixes only after
# exact inequality; never use normalized text as evidence of a match.
def category:
  if .expected == null then "extra_actual_line"
  elif .actual == null then "missing_actual_line"
  elif .actual == .expected + " " then "actual_extra_ascii_space"
  elif .expected == .actual + " " then "expected_extra_ascii_space"
  elif (.expected | sub("[[:space:]]+\\z"; "")) == (.actual | sub("[[:space:]]+\\z"; ""))
  then "other_trailing_whitespace"
  else "literal_change" end;
def difference:
  .detail as $d |
  ($d.expected | length) as $n | ($d.actual | length) as $m |
  [range(0; ([$n,$m] | max)) as $i |
   {row:$i, expected:$d.expected[$i], actual:$d.actual[$i]} |
   select(.expected != .actual) | .category = category] as $diff |
  ($diff | map(.category) | unique) as $classes |
  {root,index,source,line,sql,outcome,prior_query_unverified,scoped_isolation,first_session_taint,
   first_setup_taint:$d.first_setup_taint, input_kind:$d.input_kind, rowsort:$d.rowsort,
   expected_lines:$n, actual_lines:$m,
   category:(if ($classes | length) == 1 then $classes[0] else "mixed" end),
   diff:$diff};
def tally(stream): reduce stream as $item ({}; .[$item.category] += 1);

reduce (inputs | fromjson) as $r ({seen:{}, counts:{}, total:0, differences:[]};
  if .summary != null then error("record after EXPLAIN summary")
  elif $r.kind == "explain_summary" then .summary = $r
  elif $r.kind != "explain" or ($r.root | text | not) or ($r.index | natural | not)
       or ($r.line | natural | not) or $r.line == 0 or ($r.sql | text | not)
       or ($r.outcome | text and known | not)
  then error("invalid EXPLAIN occurrence at input line \(input_line_number)")
  else
    ([$r.root,$r.index] | tojson) as $key |
    $r.detail as $d |
    if .seen[$key] then error("duplicate EXPLAIN occurrence: " + $key)
    elif $r.outcome == "exact_text" or $r.outcome == "text_mismatch" then
      if ($d.expected | lines | not) or ($d.actual | lines | not)
         or ($d.rowsort | type != "boolean") or ($d.rowsort and $d.actual != ($d.actual | sort))
         or any($d.expected[]; contains("<slt:ignore>"))
      then error("invalid literal plan vectors: " + $key)
      elif ($d.expected == $d.actual) != ($r.outcome == "exact_text")
      then error("contradictory \($r.outcome): " + $key)
      elif $r.outcome == "text_mismatch" then .differences += [($r | difference)]
      else . end
    elif $r.outcome == "matched_parse_error" then
      if $r.scoped_isolation != false or ($r | has("first_session_taint") | not) or
         $r.first_session_taint != null or $d.input_kind != "constant" or
         ($d | exact_parse_message | not) or
         (($d.parse_kind == "sql_parser" and ($d.actual | startswith("DataFusion error: SQL error: ParserError("))) or
          ($d.parse_kind == "configuration" and ($d.actual | startswith("DataFusion error: Invalid or Unsupported Configuration: Invalid explain format."))) | not)
      then error("invalid matched_parse_error: " + $key) else . end
    elif ($d | type == "object" and (.expected | type == "array"))
    then error("unexpected literal plan evidence: " + $key)
    else . end |
    .seen[$key] = true | .counts[$r.outcome] += 1 | .total += 1
  end) |
if .total == 0 or .summary != {
  kind:"explain_summary", profile:"datafusion_default_56.0.0",
  scope:"isolated_serving_path_not_native_admission", qualification:false,
  total:.total, counts:.counts}
then error("missing or inconsistent EXPLAIN summary")
else
  {summary, text_mismatches:(.differences | length),
   differing_lines:([.differences[].diff[]] | length),
   by_category:tally(.differences[]), lines_by_category:tally(.differences[].diff[]),
   differences:(.differences | sort_by(.root,.index))}
end
' -- "$1" || exit 2
