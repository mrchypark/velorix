#!/bin/sh
# Diagnostic only. Inputs are completed official_suite_inventory{,_56} reports.
# Version comes from argument order; the runner verifies upstream file hashes.
set -eu
if [ "$#" -ne 2 ]; then
    echo "usage: $0 DATAFUSION-55.1.0.jsonl DATAFUSION-56.0.0.jsonl" >&2
    exit 2
fi
fixtures=$(dirname "$0")/../crates/velorix-runtime/tests/fixtures
mode=compare
case $1 in
    --verify-55|--verify-56) mode=$1; set -- "$2" ;;
esac

# SHA-256 of the sorted, compact setup keys for each corpus, independently
# identical on E and L. The pair is the 55 stream followed by the 56 stream.
case $mode in
    --verify-55) setup_sha=9aca665a4d2fa89b856f78e979fbd9bfa08333a11d8b53081b6e94f2c7532dee ;;
    --verify-56) setup_sha=30b8eaabaab3a9571adab21f16db0fd8f6aff85c8a98c90584607259b8e77204 ;;
    compare) setup_sha=18e841f02f1a6f37d09b01af51bea8e372da341cfa3b01f43664859148a8e668 ;;
esac

# Historical 55 evidence is independent of the 56 product gate.
reference55=/dev/null
if [ "$mode" != --verify-56 ]; then
    reference55=$(dirname "$0")/../baselines/incremental-sql/datafusion-55.1.0.json
    digest=$(sha256sum "$reference55")
    [ "${digest%% *}" = 9ab6170a8f652ee81f7126406a6498164022b1c0a146c398522e971dd3e31795 ] || {
        echo "55.1.0: historical evidence digest mismatch" >&2
        exit 1
    }
fi

# Keep only comparison fields and canonical setup keys. Support streamed
# negative tests without writing a second copy of either full report.
jq -Rnce --arg mode "$mode" --arg old "$1" \
    --slurpfile reference55 "$reference55" \
    --rawfile roots55 "$fixtures/datafusion-55.1.0.files.sha256" \
    --rawfile roots56 "$fixtures/datafusion-56.0.0.files.sha256" '
def outcomes:
  ["passed", "isolated_pass", "adapter_blocked", "admission_rejected",
   "skipped_condition", "failed", "not_run", "oracle_error_policy_difference",
   "oracle_numeric_policy_difference", "oracle_order_policy_difference"];

def relative:
  split("/datafusion/sqllogictest/test_files/") |
  if length == 2 then .[1] else error("invalid setup source") end;
def setup_key:
  if .kind == "statement" then
    [.kind,.root,.index,(.source|relative),.line,.conditions,.connection,.retry,.sql,.expected]
  else [.kind,.root,(.location|relative),.pattern,.expansion] end;

# Only the two concrete official-oracle diagnostics qualify for a differential
# warning. In particular, a caught panic, CTAS/setup error or an unknown reason
# is not a value mismatch, regardless of the runner exit code.
def failure_kind:
  if (.expected | startswith("Results { ") | not) then "other"
  elif .native_query_execution_attempted then
    "official_expectation_mismatch: actual=" as $prefix |
    (", expected=" + (.expected | split(", results: ") | last | rtrimstr(" }"))) as $suffix |
    if (.detail | startswith($prefix) and endswith($suffix)) and
       (.detail | ltrimstr($prefix) | rtrimstr($suffix) |
        try (fromjson | type == "array" and all(.[]; type == "array" and all(.[]; type == "string")))
        catch false)
    then "official_result_mismatch" else "other" end
  elif .native_admission_attempted and
       (.detail == "official_type_mismatch: official type count differs from query schema" or
        (.detail | test("^official_type_mismatch: official type [IBDPRT?] differs from query output [A-Za-z0-9_]+$")))
  then "official_type_mismatch"
  else "other" end;

# The upstream root (not an included file or optional report field) chooses
# the session. The runner does not replay the Spark profile on either corpus.
def profile: if startswith("spark/") then "spark" else "default" end;
def delete_prefix:
  .selection_path == "isolated_delete_prefix" and
  .source_preparation_scope == "literal_tables_with_native_delete_filter";
def update_prefix:
  .selection_path == "isolated_update_prefix" and
  .source_preparation_scope == "literal_tables_with_native_update_filter";
def update_query: .sql | test("(?i)^\\s*UPDATE\\b");
def consistent_taint:
  (.prior_query_unverified | type == "boolean") and
  has("prior_setup_taint") and .prior_setup_unverified == (.prior_setup_taint != null) and
  .first_omitted_query == null and
  (if .prior_setup_unverified then
     .index as $i | .prior_setup_taint |
     (.statement_index | type == "number" and . >= 0 and . == floor and . < $i) and
     (.sql | type == "string" and length > 0) and (.reason | type == "string" and length > 0)
   else true end) and
  (if (.root | profile) == "spark" then
     .required_session.root_file == .root and .required_session.profile == "spark" and
     .required_session.replayed == false and
     .session_profile_taint.root_file == .root and .session_profile_taint.profile == "spark" and
     .session_profile_taint.kind == "unreplayed_required_session"
   else .required_session == null and .session_profile_taint == null end);

# Replay the monotone query taint independently, per root. A skip
# neither introduces nor clears taint. Sorting protects against shuffled rows.
def check_history($root):
  reduce (sort_by(.index)[]) as $q (false;
    if $q.prior_query_unverified != . then
      error("inconsistent prior query taint: \($root):\($q.index)")
    else . or ($q.outcome != "passed" and $q.outcome != "skipped_condition") end);

# Mirror the runner label rules: falsely skipping a non-match must not
# create a clean prefix for a later full match.
def skipped:
  .conditions != "[]" and (.conditions | test("OnlyIf \\{ label: \"(?!Datafusion\")|SkipIf \\{ label: \"Datafusion\""));

# A native attempt is not a match. Require the exact runner evidence,
# including the distinction between result and expected-error queries.
def match_evidence:
  (.prior_query_unverified == true or .prior_setup_unverified == true) as $prior |
  (.required_session != null or .session_profile_taint != null) as $session |
  .native_attempted == true and .condition_evaluation == "eligible" and
  .connection == "Default" and .retry == "None" and
  .failure_classification == null and
  (if delete_prefix or update_prefix then
     .outcome == "isolated_pass" and .first_session_taint != null
   else .first_session_taint == null end) and
  (.selection_path | type == "string" and . != "not_selected" and . != "unverified_simple_prefix") and
  (.source_preparation_scope | type == "string" and . != "full_prefix_replay_blocked") and
  ((.outcome == "isolated_pass") == ($prior or $session)) and
  (if .expected | startswith("Error(") then
     ($session | not) and .detail == "constant_scalar_error_and_independent_execution_match_official_expected"
   elif .expected | startswith("Results { ") then
     .detail == (if $session then "runtime_and_oracle_match; required_file_session_unreplayed"
                 elif $prior then "runtime_and_oracle_match; prior_state_unverified"
                 else "runtime_and_independent_datafusion_match_official_expected" end)
   else false end);

def consistent_detail:
  if .outcome == "passed" or .outcome == "isolated_pass" then match_evidence
  elif (.detail | startswith("runtime_and_") or startswith("constant_scalar_error_and_independent_execution_match_")) then false
  elif .outcome == "admission_rejected" then
    (.detail | startswith("ADMISSION_REJECT:")) and .native_query_execution_attempted == false
  elif .outcome == "skipped_condition" then
    .native_attempted == false and .detail == "Datafusion_label_condition" and .condition_evaluation == "skipped"
  elif .outcome == "not_run" then .detail == "halt"
  elif .outcome == "oracle_numeric_policy_difference" then
    .failure_classification == .outcome and (.detail | startswith("runtime/DataFusion mismatch:"))
  elif .outcome == "oracle_order_policy_difference" then
    .failure_classification == .outcome and (.detail | startswith("POLICY_DIFFERENCE:"))
  elif .outcome == "oracle_error_policy_difference" then
    (.expected | startswith("Error(")) and
    (.detail | try (fromjson | .kind == "oracle_rejects_interval_scalar_arithmetic" or
                               .kind == "oracle_rejects_wider_decimal_literal") catch false)
  elif .outcome == "adapter_blocked" then
    (.detail | test("^(official_(expectation|type)_mismatch:|RUNTIME_(INGEST|SETUP):|ADMISSION_REJECT:|runtime_or_adapter_panicked|immutable_prefix_panicked|expected_error_but_runtime_succeeded|(expected_error_)?adapter: CTAS_NATIVE_RUNTIME_FAILURE:)") | not)
  else true end;

def valid_query:
  (.index | type == "number" and . >= 0 and . == floor) and
  (.sql | type == "string" and length > 0) and
  (.expected | type == "string" and length > 0) and
  (.outcome as $o | outcomes | index($o) != null) and
  (.detail | type == "string" and length > 0) and
  .condition_label == "Datafusion" and (.conditions | type == "string") and
  ((.outcome == "skipped_condition") == skipped) and
  (.native_query_execution_attempted | type == "boolean") and
  (.native_admission_attempted | type == "boolean") and
  .native_attempted == .native_admission_attempted and
  (.native_query_execution_attempted == false or .native_admission_attempted) and
  (if .outcome == "passed" or .outcome == "isolated_pass" or (.outcome | startswith("oracle_"))
   then .native_admission_attempted == true and .native_query_execution_attempted == true
   else true end);

# An unsupported fixture is inventory evidence. A missing/corrupt pinned file
# or a caught runner panic is not an unsupported SQL feature.
def broken_setup:
  (.outcome == "adapter_blocked" or .outcome == "admission_rejected") and
  (.detail | test("runtime_or_adapter_panicked|immutable_prefix_panicked|panicked at |fixture (root (unavailable|not configured|must be|is not)|missing or unsafe|read failed|parent is not|is not a regular file|size mismatch|SHA-256 mismatch)|\\(os error [0-9]+\\)"));

def failure_counts:
  {executed:0, not_executed:0, official_result_mismatch:0,
   official_type_mismatch:0, other:0} + .;
def record_failure($r; $stage; $kind):
  .[$stage] += 1 | .[$kind] += 1 |
  if $kind == "other" then .first_other //= ($r | {root,index,detail:.detail[:240]})
  else . end;

# The corpus fingerprints bind SQL and expectations. Use only statement
# classes here, never a particular filename, occurrence or table name.
def operation: split(" ")[0] | ascii_upcase;
def delete_query: (.sql | operation) == "DELETE";
def literal_dml_session:
  .conditions == "[]" and .condition_evaluation == "eligible" and
  .connection == "Default" and .retry == "None" and .generic_settings_before_query == 0 and
  .required_session == null and .prior_setup_unverified == false and
  (.expected | startswith("Results { "));

# The pinned setup must describe one live generation at a time. The runner
# checks the actual definitions, targets, predicates and affected counts.
def live_delete_setup:
  (reduce (sort_by(.[2])[] | .[8] | operation) as $op (false;
    if . == false and $op == "CREATE" then true
    elif . == true and $op == "INSERT" then true
    elif . == true and $op == "DROP" then false
    else null end)) == true;

# Derive the first unsafe DELETE independently of the selected read. A later
# DELETE, even after DROP/CREATE, cannot replace the first session taint.
def check_delete_prefix($root):
  (.rows[$root] | sort_by(.index)) as $rows |
  (.setup_keys[$root] // []) as $setup |
  ([$rows[] | select(delete_query)][0]) as $first |
  {kind:"unsafe_query", reason:{kind:"delete"}, record_index:$first.index,
   location:{source:$first.source,line:$first.line}} as $taint |
  reduce ($rows[] | select(delete_prefix or
          ($first != null and .index >= $first.index and
           (.outcome == "passed" or .outcome == "isolated_pass")))) as $read (.;
    if ($read | delete_prefix | not) or $first == null or $first.index >= $read.index or
       ($first.source | relative) != $root or $first.first_session_taint != null or
       ($first.detail | startswith("query_outside_safe_local_subset: ") | not) or
       ($first.detail | ltrimstr("query_outside_safe_local_subset: ") | fromjson |
         .kind != "statement" and .kind != "delete") or
       any($rows[]; .index < $first.index and .first_session_taint != null)
    then error("invalid first DELETE evidence: \($root):\($read.index)") else . end |
    [$setup[] | select(.[0] == "statement" and .[2] < $read.index)] as $prefix |
    if ($read | delete_query) or ($read.prior_query_unverified | not) or
       ($prefix | length) != $read.prior_statements or ($prefix | live_delete_setup | not) or
       any($prefix[]; .[3] != $root or .[5] != "[]" or .[6] != "Default" or
           .[7] != "None" or .[9] != "Ok")
    then error("invalid isolated DELETE prefix: \($root):\($read.index)") else . end |
    reduce ($rows[] | select(.index >= $first.index and .index <= $read.index)) as $q (.;
      if $q.source != $first.source or $q.location != "\($q.source):\($q.line)" or
         ($q.index > $first.index and ($q.first_session_taint != $taint or $q.line <= $first.line))
      then error("inconsistent first DELETE taint: \($root):\($q.index)")
      elif ($q | literal_dml_session | not) or
           ([$prefix[] | select(.[2] < $q.index)] |
             length != $q.prior_statements or (live_delete_setup | not))
      then error("invalid DELETE session: \($root):\($q.index)")
      elif ($q | delete_query) and
           ($q.outcome != "adapter_blocked" or $q.native_attempted or
            $q.selection_path != "not_selected" or
            ($q.index > $first.index and $q.detail != "unreplayed_session_state"))
      then error("invalid blocked DELETE: \($root):\($q.index)")
      else . end));

# Only the literal subset in the pinned UPDATE prefixes. Independently
# derive affected counts from VALUES, not from the claimed result or taint.
# No SQL is executed; unknown syntax cannot stand in for a verified write.
def update_values:
  "(?:[0-9]{1,9}|NULL|\u0027[a-zA-Z0-9_]+\u0027)" as $cell |
  ("\\(" + $cell + "(?:, " + $cell + ")*\\)") as $row |
  if test("^" + $row + "(?:, " + $row + ")*$") then
    [split("), (")[] | ltrimstr("(") | rtrimstr(")") | split(", ") |
     map(if . == "NULL" then null elif startswith("\u0027") then .[1:-1] else tonumber end)]
  else error("invalid UPDATE literal rows") end;

def update_match($columns; $predicate):
  . as $row |
  def term:
    (capture("^(?<col>[a-z_][a-z_0-9]*) (?<op>[=<>]) (?<n>[0-9]{1,9})$") // {}) as $t |
    ($columns | index($t.col)) as $i |
    if $i == null then error("invalid UPDATE predicate")
    elif $row[$i] == null then false
    elif ($row[$i] | type) != "number" then error("invalid UPDATE comparison")
    else ($t.n | tonumber) as $n |
      if $t.op == "=" then $row[$i] == $n
      elif $t.op == ">" then $row[$i] > $n else $row[$i] < $n end
    end;
  if $predicate == null then true
  else [$predicate | split(" OR ")[] | [split(" AND ")[] | term] | all] | any end;

def check_update_write($q):
  .columns as $cols |
  ($q.sql | capture("^UPDATE (?<name>[a-z_][a-z_0-9]*) SET (?<sets>[^;]+?)(?: WHERE (?<pred>[^;]+))?;$") // {}) as $u |
  [($u.sets // "") | split(", ")[] |
    (capture("^(?<col>[a-z_][a-z_0-9]*) = (?<value>[0-9]{1,9}|NULL|\u0027[a-zA-Z0-9_]+\u0027)$") // {})] as $changes |
  ($changes | map(.col)) as $assign |
  if .name == null or .name != $u.name or .written or (.rows | length) == 0 or
     ($assign | length) < 1 or ($assign | length) > 16 or
     ($assign | unique | length) != ($assign | length) or ($assign - $cols | length) != 0
  then error("invalid UPDATE target or assignment: \($q.index)") else . end |
  [.rows[] | {row:.,hit:update_match($cols; $u.pred)}] as $matches |
  ([$matches[] | select(.hit)] | length) as $count |
  if $q.expected != "Results { types: [SltType(\u0027I\u0027)], sort_mode: None, result_mode: None, label: None, results: [\"\($count)\"] }"
  then error("invalid UPDATE affected count: \($q.index)") else .written = true end |
  # Reconstruct the expected bag using original rows for every predicate.
  # Keep duplicate rows and SQL NULLs; never substitute this for native evidence.
  .snapshot = ([$matches[] |
    if .hit then reduce $changes[] as $c (.row;
      .[$cols | index($c.col)] = ($c.value | ltrimstr("\u0027") | rtrimstr("\u0027")))
    else .row end | map(if . == null then "NULL" else tostring end) | join(" ")] | sort);

def update_snapshot($q):
  (.rows | transpose | map(
    if any(.[]; type == "string") then "SltType(\u0027T\u0027)" else "SltType(\u0027I\u0027)" end
  ) | join(", ")) as $types |
  "Results { types: [\($types)], sort_mode: Some(RowSort), result_mode: None, label: None, results: " as $head |
  ($q.expected | startswith($head) and endswith(" }")) and
  (($q.expected | ltrimstr($head) | rtrimstr(" }") | fromjson | sort) == .snapshot);

def update_setup_step($s):
  ($s.sql | capture("^CREATE TABLE (?<name>[a-z_][a-z_0-9]*)(?: AS VALUES (?<data>.+)|\\((?<decl>[^()]+)\\));$") // {}) as $create |
  ($s.sql | capture("^INSERT INTO (?<name>[a-z_][a-z_0-9]*) VALUES (?<data>.+);$") // {}) as $insert |
  if .name == null and $create.name != null and $s.candidate == true then
    if $create.data != null then
      ($create.data | update_values) as $data |
      {name:$create.name, rows:$data, columns:[range(1; ($data[0]|length)+1) | "column\(.)"]}
    else
      {name:$create.name, rows:[], columns:[$create.decl | split(", ")[] |
          (capture("^(?<name>[a-z_][a-z_0-9]*) (?:INT|VARCHAR)$") // {}).name]}
    end
  elif .name != null and .name == $insert.name and .written != true and $s.candidate == true then
    .rows += ($insert.data | update_values)
  elif .written and $s.sql == "DROP TABLE \(.name);" and $s.candidate == false then {}
  else error("invalid UPDATE generation: \($s.index)") end |
  .columns as $cols |
  if .name == null or (($cols | length) > 0 and ($cols | length) <= 16 and
     ($cols | unique | length) == ($cols | length) and ($cols | index(null)) == null and
     (.rows | length) <= 256 and all(.rows[]; length == ($cols | length)))
  then . else error("invalid UPDATE load: \($s.index)") end;

# Keep later unsupported writes and reads blocked, even after DROP/CREATE.
# Only validate literal syntax through the last claimed snapshot: the next
# UPDATE may be deliberately outside the adapter (e.g. a computed RHS).
def check_update_prefix($root):
  (.rows[$root] | sort_by(.index)) as $rows |
  (.prefix_steps[$root] // []) as $setup |
  ([$rows[] | select(update_query)][0]) as $first |
  ([$rows[] | select(update_prefix) | .index] | max // -1) as $last |
  if $first == null or $first.index != $rows[0].index or ($root | profile) != "default" or
     ($first.source | relative) != $root or $first.first_session_taint != null or
     ($first.detail | startswith("query_outside_safe_local_subset: ") | not) or
     ($first.detail | ltrimstr("query_outside_safe_local_subset: ") | fromjson | .kind != "statement")
  then error("invalid first UPDATE evidence: \($root)") else . end |
  {kind:"unsafe_query",reason:{kind:"update"},record_index:$first.index,
   location:{source:$first.source,line:$first.line}} as $taint |
  reduce $rows[] as $q (.;
    if $q.source != $first.source or $q.location != "\($q.source):\($q.line)" or
       ($q.index > $first.index and ($q.first_session_taint != $taint or $q.line <= $first.line))
    then error("inconsistent first UPDATE taint: \($root):\($q.index)")
    elif ($q | literal_dml_session | not) or $q.prior_query_unverified != ($q.index > $first.index) or
         $q.include_stack != [] or $q.duplicate_source_occurrence != false or
         $q.prior_statements != ([$setup[] | select(.index < $q.index)] | length) or
         $q.fixture_manifest != null or $q.in_memory_csv_tables != null or $q.in_memory_parquet_tables != null
    then error("invalid UPDATE session: \($root):\($q.index)")
    elif ($q | update_query or (update_prefix | not)) and
         ($q.outcome != "adapter_blocked" or $q.native_attempted or $q.selection_path != "not_selected" or
          $q.source_preparation_scope != "registered_relations_from_query_dependencies" or
          ($q.index > $first.index and $q.detail != "unreplayed_session_state"))
    then error("invalid blocked UPDATE session: \($root):\($q.index)")
    else . end) |
  ([$rows[], $setup[] | select(.index <= $last)] | sort_by(.index)) as $events |
  if $last >= 256 or ($events | map(.sql | utf8bytelength) | add // 0) > 65536 or
     ($events | unique_by(.index) | length) != ($events | length) or
     ([$events[] | select(.kind != "query" or update_query)] | length) > 32
  then error("invalid UPDATE prefix bounds: \($root)") else . end |
  (reduce $events[] as $e ({};
    if $e.kind != "query" then
      if $e.source != $first.source or $e.location != "\($e.source):\($e.line)" or
         $e.conditions != "[]" or $e.connection != "Default" or $e.retry != "None" or
         $e.expected != "Ok" or $e.eligible != true or $e.status != "not_replayed_in_shared_session"
      then error("invalid UPDATE setup: \($root):\($e.index)") else update_setup_step($e) end
    elif ($e | update_query) then check_update_write($e)
    elif ($e | update_prefix | not) or .written != true or $e.sql != "SELECT * FROM \(.name);" or
         ($e.expected | contains("], sort_mode: Some(RowSort), result_mode: None, label: None, results: [") | not) or
         ($e.outcome == "isolated_pass" and (update_snapshot($e) | not))
    then error("invalid UPDATE snapshot: \($root):\($e.index)")
    else . end)) as $_ | .;

# verified_setup_tables is the ordered list of folded names whose typed
# comparisons succeeded, including inactive tables. Earlier paths do not
# need these fields; attaching just one is itself a claim.
# An unverified attempt can explain a rejection, never a match.
def immutable_fields:
  has("verified_setup_statements") or has("verified_setup_tables") or has("verified_active_tables");
def immutable_claim:
  immutable_fields or .selection_path == "verified_immutable_prefix" or
  .source_preparation_scope == "original_ctas_replay_and_verified_active_tables";
def immutable_attempt:
  .selection_path == "unverified_immutable_prefix" or
  .source_preparation_scope == "complete_prefix_not_verified";
def immutable_record:
  .kind == "query" and (.root | profile) == "default" and
  .condition_evaluation == "eligible" and .connection == "Default" and .retry == "None" and
  .generic_settings_before_query == 0 and .fixture_manifest == null and .in_memory_parquet_tables == null and
  .prior_query_unverified == false and .first_session_taint == null and
  .required_session == null and .session_profile_taint == null and .first_omitted_query == null and
  (.expected | type == "string" and startswith("Results { ")) and
  .outcome != "isolated_pass" and .outcome != "not_run" and .outcome != "skipped_condition" and
  (if immutable_attempt then
     (immutable_claim | not) and .selection_path == "unverified_immutable_prefix" and
     .source_preparation_scope == "complete_prefix_not_verified" and
     .prior_setup_unverified == true and .prior_setup_taint.reason == "unrelated_create" and
     .native_query_execution_attempted == false and .outcome != "passed"
   else
     .selection_path == "verified_immutable_prefix" and
     .source_preparation_scope == "original_ctas_replay_and_verified_active_tables" and
     .prior_setup_unverified == false and has("prior_setup_taint") and .prior_setup_taint == null and
     (.verified_setup_statements | type == "number" and . == floor and . > 0 and . <= 96) and
     .verified_setup_statements == .prior_statements and
     (.verified_setup_tables | type == "array") and (.verified_active_tables | type == "array")
   end);

# The setup SHA pins the SQL, source, index, expectation, connection and
# conditions. Independently reconstruct the ordered CTAS generations and
# the one-hop VALUES -> projection dependencies of this bounded language.
# Do not consider brackets or FROM inside string literals to be SQL syntax.
def unquoted_sql: ascii_downcase | gsub("\u0027[^\u0027]*\u0027"; " ");
# Only a quoted *list* type can make an otherwise scalar VALUES cell
# a list cast. Preserve its position but not any literal SQL contents.
def fixture_list_type($depth):
  if $depth > 0 and test("^(Int64|Float64|Boolean|Utf8)$") then true
  elif $depth == 4 then false
  else
    (capture("^(?:(?:Large)?List\\(|FixedSizeList\\((?<size>[0-9]+), )(?<child>.+)\\)$") // {}) as $part |
    ($part.child != null and
     ($part.size == null or ($depth == 0 and ($part.size | tonumber | . > 0 and . <= 16))) and
     ($part.child | fixture_list_type($depth + 1)))
  end;
def fixture_list_cast:
  gsub("\u0027(?<literal>[^\u0027]*)\u0027";
       if (.literal | fixture_list_type(0)) then "\u0001" else " " end) |
  test("(?i)\\barrow_cast\\s*\\([^(),]+,\\s*\u0001\\s*\\)");

# verified_active_tables is the AST closure, not a list of FROM tokens.
# Independently cross-check only flat SELECTs. Never guess physical names
# across CTE scopes, subqueries, quoted names or table functions.
def immutable_refs:
  unquoted_sql | sub(";\\s*$"; "") as $sql |
  "[a-z_][a-z_0-9]*" as $id |
  ($id + "(?:\\s+(?:as\\s+)?" + $id + ")?") as $table |
  if ($sql | test("^\\s*select\\b") | not) or
     ($sql | test("--|/\\*|[;\"\u0060$]|\\b(with|union|except|intersect|lateral|into|unnest)\\b")) or
     ([$sql | scan("\\bselect\\b")] | length) != 1 or
     ([$sql | scan("\\bfrom\\b")] | length) > 1 then null
  elif ($sql | test("\\bfrom\\b") | not) then []
  else
    ($sql | sub("(?m)^.*?\\bfrom\\s+"; "") |
     sub("(?m)\\s+(where|group|having|order|limit|offset|fetch|qualify|window)\\b.*$"; "") |
     sub("\\s+$"; "")) as $sources |
    if ($sources | test("^" + $table + "(?:\\s*,\\s*" + $table + ")*$")) then
      [$sources | split(",")[] | capture("^\\s*(?<name>" + $id + ")").name] | unique
    elif ($sources | test("^" + $table + "\\s+(?:(?:inner|left|right|full)\\s+)?join\\s+" +
                           $table + "\\s+on\\s+[^,]+$")) and
         ([$sources | scan("\\bjoin\\b")] | length) == 1 then
      [$sources | scan("(?:^|\\bjoin\\s+)(" + $id + ")") | .[0]] | unique
    else null end
  end;

def immutable_step:
  .sql as $raw | ($raw | unquoted_sql) as $sql |
  ($sql | capture("^\\s*create\\s+table\\s+(?<name>[a-z_][a-z_0-9]*)(?:\\s*\\([^()]*\\))?\\s+as\\s+(?<op>values|select)\\b") // {}) as $ddl |
  ($sql | capture("\\bfrom\\s+(?<source>[a-z_][a-z_0-9]*)\\s*;?\\s*$").source // null) as $source |
  {index,name:$ddl.name,source:$source,op:$ddl.op,bytes:($raw | utf8bytelength),
   arrays:($ddl.op == "values" and
           (($sql | test("\\bmake_array\\s*\\(|\\[")) or
            (($sql | test("\\barrow_cast\\s*\\(")) and ($raw | fixture_list_cast)))),
   clean:(.eligible and .connection == "Default" and .retry == "None" and .expected == "Ok" and
          .candidate == true and .status == "not_replayed_in_shared_session" and
          ($raw | utf8bytelength) <= 8192 and $ddl.name != null and
          (if $ddl.op == "values" then $source == null else $source != null end))};

def check_immutable_prefix($root):
  (.rows[$root] | sort_by(.index)) as $rows |
  ([.prefix_steps[$root][]? | select(.skip | not) | immutable_step] | sort_by(.index)) as $steps |
  reduce ($rows[] | select(immutable_claim or .outcome == "passed")) as $q (.;
    [$steps[] | select(.index < $q.index)] as $prefix |
    if ($q | immutable_claim | not) and (any($prefix[]; .arrays) | not) then .
    else
      ($prefix | map(.name)) as $names |
      ($q.sql | immutable_refs) as $refs |
      ([$prefix[] | select(.name as $n | ($refs // []) | index($n) != null) | .name, .source] |
       map(select(. != null)) | unique) as $active |
      if $refs == null then error("ambiguous immutable dependencies: \($root):\($q.index)")
      elif ($q | immutable_claim | not) then
        # Removing both labels and all proof fields cannot turn omitted
        # array setup into a dependency-only full pass.
        if all($prefix[]; .name != null) and ($active | length) < ($names | length)
        then error("missing immutable proof: \($root):\($q.index)") else . end
      elif any($rows[]; .index < $q.index and
               ((.outcome != "passed" and .outcome != "skipped_condition") or .first_session_taint != null))
      then error("unclean immutable history: \($root):\($q.index)")
      elif ($names | length) != $q.verified_setup_statements or
           $names != $q.verified_setup_tables or ($names | unique | length) != ($names | length) or
           ($prefix | unique_by(.index) | length) != ($names | length) or
           any($prefix[]; . as $s | any($rows[]; .index == $s.index)) or
           ($prefix | map(.bytes) | add) > 65536 or (any($prefix[]; .arrays) | not) or
           any($prefix[]; .clean != true) or
           any($prefix[]; . as $s | .op == "select" and
               (any($prefix[]; .index < $s.index and .name == $s.source and .op == "values") | not)) or
           ($refs - $names | length) != 0 or $active != $q.verified_active_tables or
           ($active | length) >= ($names | length)
      then error("invalid immutable sequence: \($root):\($q.index)")
      else . end
    end);

def read_reports:
  reduce (inputs | fromjson) as $r ({};
    (if $mode != "compare" or input_filename == $old then "before" else "after" end) as $side |
    if $r.complete_corpus == false then error("\($side): partial inventory")
    elif ($r | immutable_claim or immutable_attempt) and ($r | immutable_record | not)
    then error("\($side): invalid immutable selection: \($r.root):\($r.index)")
    elif .[$side].summary != null then error("\($side): record after summary")
    elif $r.kind == "summary" and ($r.counts | type == "object") then
      .[$side].summary = $r.counts
    elif ($r.root | type != "string" or length == 0) then
      error("\($side): partial or invalid record: \($r.kind)")
    elif ($r.selection_path == "isolated_delete_prefix" or
          $r.source_preparation_scope == "literal_tables_with_native_delete_filter") and
         ($r.kind != "query" or ($r | delete_prefix | not) or ($r.source | relative) != $r.root)
    then error("\($side): invalid DELETE selection: \($r.root):\($r.index)")
    elif ($r.selection_path == "isolated_update_prefix" or
          $r.source_preparation_scope == "literal_tables_with_native_update_filter") and
         ($r.kind != "query" or ($r | update_prefix | not) or ($r.source | relative) != $r.root)
    then error("\($side): invalid UPDATE selection: \($r.root):\($r.index)")
    elif $r.kind == "file" then
      if $r.parse != "ok" or ($r.counts | type != "object") or .[$side].files[$r.root] != null
      then error("\($side): failed or duplicate file: \($r.root)")
      else .[$side].files[$r.root] = $r.counts end
    elif $r.kind == "query" then
      if ($r | broken_setup) then error("\($side): runner/fixture error: \($r.root):\($r.index): \($r.detail)")
      elif ($r | valid_query | not) then error("\($side): invalid query: \($r.root):\($r.index)")
      elif ($r | consistent_taint | not) then
        error("\($side): inconsistent session/setup taint: \($r.root):\($r.index)")
      elif ($r | consistent_detail | not) then
        error("\($side): inconsistent outcome/detail: \($r.root):\($r.index): \($r.outcome)")
      else
        ($r.root | profile) as $profile |
        .[$side].profiles[$profile].outcomes[$r.outcome] += 1 |
        ($r | delete_query or delete_prefix) as $track |
        (if $track then .[$side].delete_roots[$r.root] = true else . end) |
        ($r | update_query or update_prefix or .first_session_taint.reason.kind == "update") as $update |
        (if $update then .[$side].update_roots[$r.root] = true else . end) |
        (if ($r | immutable_claim or .outcome == "passed")
         then .[$side].immutable_roots[$r.root] = true else . end) |
        .[$side].rows[$r.root] += [$r |
          (if $track or $update or immutable_claim or .first_session_taint.reason.kind == "delete" or
              (.root=="decimal.slt" and (.index==100 or .index==102)) then .
           else {index,line,sql,expected,outcome,prior_query_unverified,first_session_taint} end) + {side:$side}] |
        if ($r.outcome | startswith("oracle_")) then
          .[$side].policies += [$r | {root,index,line,sql,expected,outcome,detail}]
        elif $r.outcome == "failed" then
          ($r | failure_kind) as $kind |
          (if $r.native_query_execution_attempted then "executed" else "not_executed" end) as $stage |
          (.[$side].failures, .[$side].profiles[$profile].failures) |= record_failure($r; $stage; $kind)
        else . end
      end
    elif $r.kind == "statement" or $r.kind == "include" then
      (if $r.kind == "statement" then "statements" else "include_directives" end) as $field |
      .[$side].setup[$r.root][$field] += 1 |
      .[$side].setup_keys[$r.root] += [($r | setup_key)] |
      if $r.kind == "statement" then
        .[$side].prefix_steps[$r.root] += [$r | {
          index,sql,source,location,line,conditions,connection,retry,expected,status:.setup_status,candidate:.create_or_insert_syntax_candidate,
          eligible:(.condition_evaluation == "eligible" and (skipped | not)),
          skip:(.condition_evaluation == "skipped" and skipped)}]
      else . end
    else error("\($side): unexpected record: \($r.kind)") end);

def tally:
  reduce .[] as $q ({}; .[$q.outcome] += 1);
def consistent($counts; $n; $actual):
  ($counts.queries // 0) == $n and
  all((outcomes + ["statements", "include_directives"])[]; . as $o | ($counts[$o] // 0) == ($actual[$o] // 0));

def verify($version; $manifest; $root_count; $query_count; $statement_count):
  (reduce ((.delete_roots // {}) | keys[]) as $root (.; check_delete_prefix($root))) |
  (reduce ((.update_roots // {}) | keys[]) as $root (.; check_update_prefix($root))) |
  (reduce ((.immutable_roots // {}) | keys[]) as $root (.; check_immutable_prefix($root))) |
  . as $report | .summary as $s |
  ($manifest | split("\n") | map(select(endswith(".slt")) |
    split("  datafusion/sqllogictest/test_files/")[1]) | sort) as $roots |
  if $s == null or $report.rows == null or $report.files == null or
     ($roots | length) != $root_count or ($report.files | keys) != $roots or
     $s.root_files != $root_count or $s.parse_success != $root_count or $s.parse_failed != 0 or
     $s.occurrence_selected != null or ((($report.rows + $report.setup) | keys) - $roots | length) != 0
  then error("\($version): missing summary, partial inventory or wrong corpus") else . end |
  (reduce $roots[] as $root ({};
    ($report.rows[$root] // []) as $rows | ($rows | length) as $n |
    (($rows | tally) + $report.setup[$root]) as $counts |
    if ($rows | unique_by(.index) | length) != $n or
       (consistent($report.files[$root]; $n; $counts) | not)
    then error("\($version): duplicate index or inconsistent counts in \($root)")
    else reduce ($counts | keys[]) as $o (.; .[$o] += $counts[$o]) end)) as $actual |
  ($actual | del(.statements, .include_directives)) as $results |
  ($results | add) as $n |
  if $n != $query_count then error("\($version): expected \($query_count) queries, found \($n)")
  elif $actual.statements != $statement_count or $actual.include_directives != 87
  then error("\($version): incomplete setup inventory")
  elif (consistent($s; $n; $actual) | not)
  then error("\($version): incomplete inventory or inconsistent summary")
  else ($report.rows | to_entries | map(.key as $root | .value | check_history($root))) as $_ |
    {version: $version, root_files: $root_count, queries: $n,
        strict_full: ($actual.passed // 0), isolated: ($actual.isolated_pass // 0),
        outcomes: $results, statements: $actual.statements,
        failures: ($report.failures | failure_counts)} end;

# The raw inventory remains authoritative. Partition only validated queries;
# no Spark result (including a failure) is moved into the default scope.
def profile_summary($scope; $expected):
  (.outcomes | add) as $n |
  (.outcomes.failed // 0) as $failed |
  ({first_other:null} + (.failures | failure_counts)) as $f |
  if $n != $expected then error("\($scope): expected \($expected) queries, found \($n)")
  elif $failed != ($f.executed + $f.not_executed) or
       $failed != ($f.official_result_mismatch + $f.official_type_mismatch + $f.other) or
       (($f.other > 0) != ($f.first_other != null))
  then error("\($scope): inconsistent failure accounting")
  else {scope:$scope, queries:$n, strict_full:(.outcomes.passed // 0),
        isolated:(.outcomes.isolated_pass // 0), outcomes, failures:$f} end;

def with_profiles($profiles; $scope; $default_count; $spark_count):
  . as $raw |
  ($profiles.default | profile_summary($scope; $default_count)) as $d |
  ($profiles.spark | profile_summary("unsupported"; $spark_count)) as $s |
  if $s.strict_full != 0 or $d.queries + $s.queries != $raw.queries or
     any(outcomes[]; . as $k |
       ($d.outcomes[$k] // 0) + ($s.outcomes[$k] // 0) != ($raw.outcomes[$k] // 0)) or
     any($raw.failures | del(.first_other) | keys[]; . as $k |
       $d.failures[$k] + $s.failures[$k] != $raw.failures[$k])
  then error("\($raw.version): inconsistent profile totals")
  else .profiles = {default:$d, spark:$s} end;

# Within a root, pair the nth occurrence of identical SQL in record-index
# order. Neither changed expectations nor shifted indices change identity.
def pairs:
  . as $reports |
  ((.before.rows + .after.rows) | keys[]) as $root |
  ($reports.before.rows[$root] + $reports.after.rows[$root]) | group_by(.sql)[] |
  (map(select(.side == "before")) | sort_by(.index)) as $a |
  (map(select(.side == "after")) | sort_by(.index)) as $b |
  range(0; [($a|length), ($b|length)] | max) as $i |
  {category: (if $a[$i] == null then "new_sql"
              elif $b[$i] == null then "removed_sql"
              elif $a[$i].expected == $b[$i].expected then "stable_same_expectation"
              else "changed_expectation" end),
   before: $a[$i].outcome, after: $b[$i].outcome};

# Preserve the original 55 occurrence evidence, not a list of SQL exceptions.
# JSON member order changed between runners; compare payloads, not serialization.
def policy_evidence:
  if .outcome == "oracle_order_policy_difference" then
    .detail |= (ltrimstr("POLICY_DIFFERENCE:") | fromjson)
  elif .outcome == "oracle_error_policy_difference" then .detail |= fromjson
  else . end;

# The independent rational oracle gives 123.3 for d, versus DF 123.299998.
# Compare the entire diagnostic as text so no Float64 bits pass through jq numbers.
def linear_percentile55:
  {root:"aggregate.slt",index:1005,line:4253,
   sql:"SELECT c1, percentile_cont(0.95) WITHIN GROUP (ORDER BY c3) FROM aggregate_test_100 GROUP BY c1 ORDER BY c1",
   expected:"Results { types: [SltType(\u0027T\u0027), SltType(\u0027R\u0027)], sort_mode: None, result_mode: None, label: None, results: [\"a 65\", \"b 68\", \"c 118\", \"d 123.299998\", \"e 112\"] }",
   outcome:"oracle_numeric_policy_difference",
   detail:("runtime/DataFusion mismatch: [[Text(\"a\"), Float64(4634274385308418047)], [Text(\"b\"), Float64(4634485491540951040)], [Text(\"c\"), Float64(4638003928749834239)], [Text(\"d\"), Float64(4638376883093975859)], [Text(\"e\"), Float64(4637581716284768256)]]" +
           " vs [[Text(\"a\"), Float64(4634274385308418048)], [Text(\"b\"), Float64(4634485491540951040)], [Text(\"c\"), Float64(4638003928749834240)], [Text(\"d\"), Float64(4638376882953238371)], [Text(\"e\"), Float64(4637581716284768256)]]")};

# These are executed differential failures, not numeric policy exceptions.
# The occurrence fingerprint pins the official rows. Require every actual
# field to match those strings except for the extra sixth decimal place.
def decimal_failure55:
  .outcome=="failed" and .native_query_execution_attempted==true and
  failure_kind=="official_result_mismatch" and
  (if .index==100 then .line==554 and .sql=="select count(*),c1 from decimal_simple group by c1 order by c1;"
   else .line==564 and .sql=="select count(*),c1,c4 from decimal_simple group by c1,c4 order by c1,c4;" end) and
  ((.expected | split(", results: ") | last | rtrimstr(" }") | fromjson | map(split(" "))) as $rows |
   ($rows|length)==(if .index==100 then 5 else 9 end) and
   all($rows[]; .[1] | test("^0[.]0000[1-5]$")) and
   (.detail | ltrimstr("official_expectation_mismatch: actual=") | split(", expected=")[0] | fromjson)
     == ($rows | map(.[1] += "0")));

def history55:
  $reference55[0] as $ref |
  INDEX(.rows | to_entries[] | .key as $root | .value[] | . + {root:$root};
        [.root,.index] | tojson) as $rows |
  ($ref.differences | map(policy_evidence)) as $known |
  ((.policies // []) | map(policy_evidence)) as $current |
  # The digest-pinned baseline contains exactly nine order discrepancies.
  # valid_query and match_evidence already authenticated execution and taint.
  reduce ($known[] | select(.outcome=="oracle_order_policy_difference")) as $old (.;
    $rows[[$old.root,$old.index]|tojson] as $q |
    if ($q.outcome!="passed" and $q.outcome!="isolated_pass") or
       ($q|{line,sql,expected}) != ($old|{line,sql,expected})
    then error("55.1.0: unverified order recovery: \($old.root):\($old.index)") else . end) |
  reduce (100,102) as $i (.;
    if ($rows[["decimal.slt",$i]|tojson] | decimal_failure55)
    then . else error("55.1.0: missing or altered decimal failure: decimal.slt:\($i)") end) |
  ($current - $known - [linear_percentile55]) as $extra |
  if ($extra | length) > 0 then
    error("55.1.0: new or altered policy evidence: \($extra[0] | {root,index})")
  elif ($current | index(linear_percentile55)) == null then
    error("55.1.0: missing percentile policy evidence: aggregate.slt:1005")
  else . end |
  # A verified match can replace a discrepancy. A real failure remains
  # visible to the differential gate. Neither can disappear behind a skip,
  # rejection, adapter block or substituted policy label.
  [($ref.matches[] | {root,index:.indices[],outcome}), ($known - $current)[] |
    $rows[[.root,.index] | tojson].outcome as $now |
    if $now != "passed" and $now != "isolated_pass" and $now != "failed" then
      error("55.1.0: lost historical evidence: \(.root):\(.index): \($now)")
    elif $now == .outcome then empty
    else {root,index,baseline:.outcome,actual:$now} end] as $changes |
  {protected_matches:($ref.matches | map(.indices|length) | add),
   protected_differences:($known|length),changes:$changes};

def verify55:
  .profiles as $profiles |
  verify("55.1.0"; $roots55; 504; 15173; 9725) as $summary |
  $summary + {historical:history55} | with_profiles($profiles; "differential"; 12883; 2290);
def verify56:
  .profiles as $profiles |
  verify("56.0.0"; $roots56; 546; 18658; 12041) |
  with_profiles($profiles; "product"; 16131; 2527);

read_reports |
(if $mode == "--verify-55" then .before | verify55
elif $mode == "--verify-56" then .before | verify56
else
(.before | verify55) as $before |
(.after | verify56) as $after |
reduce pairs as $p ({}; .[$p | tojson] += 1) |
[keys[] as $key | ($key | fromjson) + {count: .[$key]}] as $transitions |
reduce $transitions[] as $t (
  {stable_same_expectation: 0, changed_expectation: 0, removed_sql: 0, new_sql: 0};
  .[$t.category] += $t.count) |
{before: $before, after: $after, counts: ., transitions: $transitions}
end),
((.before, .after) | select(. != null) | [.setup_keys[][]] | sort[])
' -- "$@" | {
    # The first compact line is the result. Release it only if every setup
    # record followed it; a truncated producer cannot satisfy the digest.
    IFS= read -r result || exit 1
    digest=$(sha256sum)
    [ "${digest%% *}" = "$setup_sha" ] || {
        echo "$mode: setup occurrence fingerprint changed" >&2
        exit 1
    }
    printf '%s\n' "$result"
}
