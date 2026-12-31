#!/bin/sh
# Read-only triage, not a qualification gate. One JSON report per input;
# --rows also streams query assignments before each final report.
set -eu
usage() {
    cat <<'USAGE'
Usage: scripts/report-slt-blockers.sh [--examples 0..5] [--rows] INVENTORY.jsonl [MORE.jsonl ...]
One JSON Lines report per complete DF55.1.0 or DF56.0.0 inventory, two examples per family.
--rows also streams every query with original SQL, detail and outcome. Only use rows
after successful reconciliation. Families are triage hints, not new outcomes.
Example: scripts/report-slt-blockers.sh inventory.jsonl |
  jq -r '.families[] | [.outcome,.family,.total,.examples[0].sql] | @tsv'
USAGE
}
examples=2
rows=false
while [ "$#" -gt 0 ]; do
    case $1 in
        --examples) case ${2:-} in [0-5]) examples=$2 ;; *) usage >&2; exit 2 ;; esac; shift 2 ;;
        --rows) rows=true; shift ;;
        --help|-h) usage; exit 0 ;;
        --) shift; break ;;
        -*) usage >&2; exit 2 ;;
        *) break ;;
    esac
done
[ "$#" -gt 0 ] || { usage >&2; exit 2; }
fixtures=$(dirname "$0")/../crates/velorix-runtime/tests/fixtures
manifest55=$fixtures/datafusion-55.1.0.files.sha256
manifest56=$fixtures/datafusion-56.0.0.files.sha256
# Same pins as validate-slt-inventory.sh. Do not trust the report filename
# or its own summary to establish which complete corpus was examined.
verify_manifest() {
    digest=$(sha256sum "$1")
    [ "${digest%% *}" = "$2" ] || { echo "Unexpected manifest digest: $1" >&2; exit 1; }
}
verify_manifest "$manifest55" e5852e6fb863941fd7eb1229d2a09458d473c6c733786d4cb5d4a0927f0d3573
verify_manifest "$manifest56" 197ea666e8d7cef6a5b407ce38466c81fef6cc1a6949a0b65e0fff479cca9297
for report do
    [ -f "$report" ] || { echo "Missing inventory: $report" >&2; exit 1; }
    jq -Rnce --arg report "$report" --argjson limit "$examples" --argjson rows "$rows" \
        --rawfile manifest55 "$manifest55" --rawfile manifest56 "$manifest56" '
def outcomes:
  ["passed","isolated_pass","failed","not_run","skipped_condition",
   "oracle_error_policy_difference","oracle_numeric_policy_difference",
   "oracle_order_policy_difference","adapter_blocked","admission_rejected"];
def fail($why): error("\($report): \($why)");
def roots:
  split("\n") | map(select(endswith(".slt")) |
    split("  datafusion/sqllogictest/test_files/")[1]) | sort;
def corpus:
  if .files == 504 and .roots == ($manifest55 | roots) then
    {version:"55.1.0", queries:15173, statements:9725}
  elif .files == 546 and .roots == ($manifest56 | roots) then
    {version:"56.0.0", queries:18658, statements:12041}
  else fail("incomplete or unknown root manifest (\(.files) files)") end;
def clipped: if length > 200 then .[:197] + "..." else . end;
def reason:
  ltrimstr("setup_unavailable_or_unsafe: ") | ltrimstr("expected_error_adapter: ")
  | ltrimstr("adapter: ") | ltrimstr("official_type_or_setup_blocked: ");
def gate:
  if startswith("query_outside_safe_local_subset: ") then
    ltrimstr("query_outside_safe_local_subset: ") | try fromjson catch {kind:"invalid"}
  else {} end;
def spark:
  .required_session.profile == "spark" or .session_profile_taint.profile == "spark"
  or (.root | startswith("spark/"));
def spark_suite:
  (.root | split("/")[1]) as $suite |
  if ["string","math","datetime","bitwise","url","array","hash","aggregate","map",
      "conversion","bitmap","generator","misc","conditional","predicate","json","collection"]
     | index($suite) != null then $suite else "other" end;
def function_family($node):
  ($node // "" | ascii_downcase) |
  if startswith("unnest") then "function.unnest"
  elif test("^(array_|list_|any_match|make_map)") then "function.collections"
  elif test("^(md5|sha[0-9]+|digest)$") then "function.hash"
  elif test("^(rand|random|uuid|user|now)$") then "function.session_or_volatile"
  elif test("^(file_row_index|input_file_name)$") then "function.file_metadata"
  else "function.registry" end;

# Use the final DAG reason, not earlier unrelated alternatives in a compound
# rejection. SQL shapes are triage hints, never assertions of root cause.
def admission($sql; $d):
  if $sql | test("\\basof\\s+join\\b";"i") then "join.asof"
  elif $d | contains("arrow_cast target type") then
    if $d | test("Timestamp|Duration|Interval|Time[36]|Date[36]") then "arrow_cast.temporal"
    elif $d | test("Dictionary|List|Struct|Map") then "arrow_cast.nested_or_dictionary"
    elif $d | test("Binary|Utf8") then "arrow_cast.binary_or_string"
    else "arrow_cast.numeric_or_other" end
  elif $sql | test("\\bqualify\\b";"i") then "window.qualify"
  elif $sql | test("\\bover\\b\\s*(\\(|[a-z_])|\\bwindow\\s+\\w+\\s+as\\b";"i") then "window"
  elif $sql | test("\\b(exists|in|any|all)\\s*\\(\\s*select\\b";"i") then "subquery.membership"
  elif $sql | test("\\bjoin\\b";"i") then
    if $sql | test("\\b(anti|semi|mark)\\b";"i") then "join.semi_anti_mark"
    elif $sql | test("\\b(left|right|full)\\b";"i") then "join.outer"
    else "join.inner_or_cross" end
  elif $d | test("at most one source|input relations|DAG joins") then "join.multiple_sources"
  elif $sql | test("\\b(union|intersect|except)\\b";"i") then "set_operations"
  elif $sql | test("\\bgroup\\s+by\\b|\\b(count|sum|min|max|avg|array_agg|approx_\\w+|percentile_\\w+)\\s*\\(";"i")
       or ($d | test("aggregate|Aggregate:")) then
    if $sql | test("\\bdistinct\\b";"i") then "aggregate.distinct"
    elif $sql | test("\\b(filter|within group)\\s*\\(";"i") then "aggregate.filter_or_ordered_set"
    elif $sql | test("\\border\\s+by\\b";"i") then "aggregate.ordered"
    else "aggregate.group_or_function" end
  elif $d | test("ORDER BY|ordering is unsupported") then "order_by"
  elif $d | test("query-level clauses|SELECT modifiers") then "limit_or_query_clause"
  elif $d | test("source-free projection WHERE") then "scalar.source_free_filter"
  elif $d | test("derived source modifier") then "derived_source"
  elif $d | test("integer literal") then "scalar.integer_literal"
  elif $d | test("input type|catalog physical type") then "input_schema"
  elif $d | test("arrow_typeof") then "arrow_typeof"
  elif $d | test("decimal";"i") then "decimal"
  elif $d | test("interval|time zone|timezone";"i") then "interval_or_timezone"
  elif $sql | test("\\b(date_\\w+|time\\w*|to_timestamp\\w*|extract|interval|date|now|to_date)\\b";"i")
    then "scalar.temporal"
  elif $sql | test("\\b(array|list|map|struct|unnest)(_|\\b)|\\[";"i") then "scalar.collections"
  elif $sql | test("\\b(regexp_\\w+|like|ilike|similar)\\b";"i") then "scalar.pattern"
  elif $sql | test("\\b(cast|try_cast|arrow_cast)\\s*\\(|::";"i") then "scalar.cast"
  elif $d | test("type mismatch|argument [0-9]+|typed projection is invalid|requires .* arguments|must be Int64") then "scalar.signature"
  elif $d | test("stateless expression") then "scalar.stateless_planner"
  elif $d | test("NULL|VALUES") then "values_or_null_inference"
  elif $d | test("scalar contract|typed function") then "scalar.expression"
  elif $d | contains("column is not in the visible source") then "projection.column_binding"
  elif $d | contains("unsupported generic DAG projection") then "projection.unsupported"
  else "other" end;

def blocked($d; $g):
  if $d == "required_setup_missing" then "setup.missing"
  elif $d | test("^(required_create|required_replace)") then "setup.create_or_replace"
  elif $d | test("^(required_insert|partial INSERT)") then "setup.insert"
  elif $d | startswith("VALUES literal") then "setup.values_type"
  elif $d | startswith("required_view") then "setup.view"
  elif $d | test("relation_identifier|qualified_relation|unquoted_relation|quoted_cte") then "setup.identifiers"
  elif $d | test("^prior_statement_parse") then "setup.prior_parse"
  elif $d | test("^prior_|drop_state|snapshot_generations") then "setup.prior_state"
  elif $d | startswith("fixture setup:") then
    if $d | contains("manifest") then "fixture.manifest"
    elif $d | test("type|field") then "fixture.schema"
    else "fixture.format_or_options" end
  elif $d | startswith("scratch parquet") then "fixture.scratch_parquet"
  elif $d | startswith("native CTAS admission") then
    if $d | contains("arrow_cast") then "ctas.arrow_cast"
    elif $d | test("timezone|time zone") then "ctas.timezone"
    elif $d | contains("input type") then "ctas.input_schema"
    else "ctas.admission" end
  elif $d | test("CTAS VALUES|VALUES expressions|numeric literal") then "ctas.values"
  elif $d | contains("CTAS") then "ctas.output_or_setup"
  elif $d | startswith("session_setting_") then "session.setting"
  elif $d | startswith("unreplayed_session_state") then
    if .first_session_taint.reason.kind == "persistent_mutation" then "session.persistent_mutation"
    else "session.prior_mutation_or_taint" end
  elif $d | startswith("expected_error_mismatch_at_admission") then "expected_error.admission"
  elif $d | startswith("expected_error_origin") then "expected_error.origin"
  elif $d | startswith("expected_error_") then "expected_error.runtime"
  elif $g.kind == "function" then
    if spark then "spark.function." + spark_suite else function_family($g.node) end
  elif $g.kind == "table_factor" then "gate.table_factor"
  elif $g.kind == "parse_error" then "gate.parse"
  elif $g.kind == "metadata_read" then "command.metadata"
  elif $g.pipe_operators then "gate.pipe"
  elif $g.kind != null then "gate.other"
  elif spark then "spark.profile." + spark_suite
  elif $d | test("output type|physical type") then "schema.output_type"
  elif $d | test("ExprPlanner") then "oracle.expression_planner"
  elif $d | startswith("ORACLE_BLOCKED") then "oracle.schema_or_setup"
  else "other" end;

def family($d; $g):
  if .outcome != "adapter_blocked" and .outcome != "admission_rejected" then .outcome
  else
    # Ignore keywords inside comments, standard string literals and quoted identifiers.
    (.sql | gsub("--[^\\n]*|/\\*[\\s\\S]*?\\*/|\u0027(?:\u0027\u0027|[^\u0027])*\u0027|\"(?:\"\"|[^\"])*\""; " ")
          | sub("^\\s+"; "")) as $sql |
    if $sql | test("^explain\\b";"i") then "explain"
    elif $sql | test("^(show|desc|describe)\\b";"i") then "command.metadata"
    elif $sql | test("^copy\\b";"i") then "command.copy"
    elif $sql | test("^(insert|update|merge|delete|truncate)\\b";"i") then "command.dml"
    elif $sql | test("^(alter|create|drop|set|reset|prepare|execute|deallocate|analyze|vacuum|use)\\b";"i")
      then "command.ddl_or_session"
    elif .outcome == "adapter_blocked" then blocked($d; $g)
    elif spark then "spark.admission." + spark_suite
    else admission($sql; ($d | split("; native_dag: ") | last)) end
  end;

def assign:
  (.detail | reason) as $d | ($d | gate) as $g |
  (family($d; $g)) as $family |
  {root,index,line,outcome,family:$family,source:((.source // .root) | split("/sqllogictest/test_files/") | last),
   sql:(.sql | clipped), detail:(.detail | split("; native_dag: ") | last | clipped)}
  + (if $g.kind == "function" then {function:$g.node} else {} end);

def check($counts; $observed; $summary):
  (outcomes + ["queries","statements","include_directives","query_expect_error",
               "query_expect_results","statement_expect_error","conditional_queries",
               "conditional_statements","generic_dialect_settings","repeated_source_query"]) as $keys |
  ($counts|type) == "object" and
  all($counts[]; type == "number" and . >= 0 and . == floor) and
  (($counts | keys) - $keys - ["include_expansions"] -
    (if $summary then ["root_files","parse_success","parse_failed"] else [] end) == []) and
  all($keys[]; . as $k | ($counts[$k] // 0) == ($observed[$k] // 0));
def valid_sql_record:
  (.index | type == "number" and . >= 0 and . == floor) and
  (.line | type == "number" and . > 0 and . == floor) and
  (.sql | type == "string" and length > 0) and
  (.conditions | type == "string") and (.expected | type == "string");
def valid_query:
  (.expected | startswith("Error(") or startswith("Results { ")) and
  (.detail | type == "string" and length > 0) and
  (.duplicate_source_occurrence | type == "boolean") and
  (.outcome as $o | outcomes | index($o) != null) and
  (.native_admission_attempted | type == "boolean") and
  (.native_query_execution_attempted | type == "boolean") and
  .native_attempted == .native_admission_attempted and
  (.native_query_execution_attempted == false or .native_admission_attempted) and
  (if .outcome == "passed" then
     .prior_setup_unverified == false and .prior_query_unverified == false and
     .required_session.replayed != false and .session_profile_taint == null
   else true end) and
  (if .outcome == "passed" or .outcome == "isolated_pass" or (.outcome | startswith("oracle_"))
   then .native_query_execution_attempted else true end);
def bump($key): .file[$key] += 1 | .totals[$key] += 1;
def record($r):
  if .summary != null then fail("record after summary")
  elif ($r | has("complete_corpus") and .complete_corpus != true) or $r.kind == "partial_execution"
    then fail("partial inventory")
  elif $r.outcome == "not_run" then fail("incomplete inventory: not_run at \($r.root):\($r.index)")
  elif $r.kind == "summary" then
    if ($r.counts|type) == "object" then .summary = $r.counts else fail("invalid summary") end
  elif ($r.root|type) != "string" or $r.root == "" or $r.root <= .last_root
       or (.root != null and .root != $r.root) then fail("invalid root order at \($r.root)")
  else .root = $r.root |
    if $r.kind == "file" then
      if .files >= 546 or $r.parse != "ok" or $r.remaining_include_depth != 0 or (check($r.counts;.file;false)|not)
      then fail("incomplete file or count mismatch: \($r.root)")
      else .file_queries += ($r.counts.queries // 0) | .files += 1 |
           .roots += [$r.root] | .expansions += ($r.counts.include_expansions // 0) |
           .last_root = $r.root | .root = null | .file = {} | .last_index = -1 end
    elif $r.kind == "include" then
      if $r.expansion != "parser_attempted" or ($r.pattern | type != "string" or length == 0)
      then fail("invalid include: \($r.root)") else bump("include_directives") end
    elif $r.kind != "query" and $r.kind != "statement" then fail("unknown record: \($r.kind)")
    elif ($r | valid_sql_record | not) or $r.index <= .last_index
    then fail("invalid or duplicate SQL record: \($r.root):\($r.index)")
    elif $r.kind == "statement" then
      .last_index = $r.index | bump("statements") |
      (if $r.conditions != "[]" then bump("conditional_statements") else . end) |
      (if $r.setup_status == "generic_dialect_deferred_to_oracle" then bump("generic_dialect_settings") else . end) |
      if $r.expected | startswith("Error(") then bump("statement_expect_error")
      elif $r.expected == "Ok" or ($r.expected | startswith("Count(")) then .
      else fail("invalid statement expectation") end
    elif ($r | valid_query | not) then fail("invalid query: \($r.root):\($r.index)")
    else
      .last_index = $r.index | bump("queries") | bump($r.outcome) |
      (if $r.conditions != "[]" then bump("conditional_queries") else . end) |
      (if $r.duplicate_source_occurrence then bump("repeated_source_query") else . end) |
      bump(if $r.expected | startswith("Error(") then "query_expect_error" else "query_expect_results" end) |
      ($r | assign) as $q | .row = $q |
      .groups[$q.outcome][$q.family] |=
        ((. // {total:0,examples:[]}) | .total += 1 |
         if .total <= $limit then .examples += [$q] else . end)
    end
  end;
def finish:
  corpus as $pin | .summary as $s |
  [.groups | to_entries[] | .key as $o | .value | to_entries[] |
    {outcome:$o, family:.key} + .value] as $all |
  (reduce $all[] as $g ({}; .[$g.outcome] += $g.total)) as $partition |
  (.totals | with_entries(select(.key as $k | outcomes | index($k) != null))) as $observed |
  if .totals.queries != $pin.queries or .totals.statements != $pin.statements or
     .totals.include_directives != 87 or .expansions != 171 or $s.include_expansions != .expansions or
     .root != null or $s.parse_failed != 0 or $s.parse_success != .files or
     $s.root_files != .files or (check($s;.totals;true)|not) or
     .file_queries != .totals.queries or $partition != $observed
  then fail("missing/incomplete summary or accounting mismatch")
  else {kind:"report",inventory:$report,version:$pin.version,files:.files,queries:.totals.queries,outcomes:$observed,
        accounting:{reconciled:true,summary_queries:$s.queries,file_queries:.file_queries,
                    family_queries:($all|map(.total)|add),by_family_outcome:$partition,
                    blockers:(($observed.adapter_blocked//0)+($observed.admission_rejected//0))},
        families:($all|sort_by(-.total,.outcome,.family))}
  end;

# Input is ordered by root and record index. Keep at most 546 root names,
# one current file tally, one row and bounded examples per fixed family.
foreach ((inputs | fromjson | if type == "object" then . else fail("non-object input record") end), null) as $r
  ({file:{},files:0,roots:[],expansions:0,file_queries:0,last_index:-1,totals:{},groups:{}};
   if $r == null then . else record($r) end;
   if $r == null then finish
   elif $rows and $r.kind == "query" then .row + {kind:"query",inventory:$report,sql:$r.sql,detail:$r.detail}
   else empty end)
' -- "$report"
done
