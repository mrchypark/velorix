map(select(.kind == "summary")) as $summaries |
map(select(.kind == "file")) as $files |
map(select(.kind == "query")) as $queries |
(($summaries | length) == 1) and
(($files | length) == 504) and
(all($files[]; .parse == "ok")) and
(($files | map(.counts.queries // 0) | add) == 15173) and
(($queries | length) == 15173) and
(($files | unique_by(.root) | length) == 504) and
(all($queries[]; (.root | type) == "string" and
  (.index | type) == "number" and (.sql | length) > 0)) and
(($queries | unique_by([.root, .index]) | length) == 15173) and
(INDEX($files[]; .root) as $roots |
  all($queries[]; $roots[.root] != null)) and
(INDEX(($queries | group_by(.root))[]; .[0].root) as $by_root |
  all($files[]; . as $file |
    ($by_root[$file.root] // []) as $rows |
    ($rows | length) == ($file.counts.queries // 0) and
    all(($rows | group_by(.outcome))[];
      length == $file.counts[.[0].outcome]))) and
($summaries[0].counts.root_files == 504) and
($summaries[0].counts.parse_success == 504) and
($summaries[0].counts.parse_failed == 0) and
($summaries[0].counts.queries == 15173) and
(all($queries[]; (.outcome as $outcome | ["passed", "isolated_pass", "admission_rejected", "adapter_blocked", "skipped_condition", "oracle_error_policy_difference", "oracle_numeric_policy_difference", "oracle_order_policy_difference"] | index($outcome)) != null)) and
(($queries | map(.outcome) | group_by(.) | map({key: .[0], value: length}) | from_entries) as $outcomes |
  all(["passed", "isolated_pass", "admission_rejected", "adapter_blocked", "skipped_condition", "oracle_error_policy_difference", "oracle_numeric_policy_difference", "oracle_order_policy_difference"][];
    ($outcomes[.] // 0) == ($summaries[0].counts[.] // 0))) and
(($summaries[0].counts.failed // 0) == 0) and
(($summaries[0].counts.not_run // 0) == 0)
and ($baseline | length == 1)
and ($baseline[0].revision == "7d3835c71f30cbd3c3ae4041732267f1f453097a")
and (all($queries[];
  (if .outcome == "passed" then
    .prior_query_unverified == false and .prior_setup_unverified == false
   else true end) and
  (if .outcome == "passed" or .outcome == "isolated_pass" or (.outcome | startswith("oracle_"))
   then .native_query_execution_attempted == true and .native_admission_attempted == true
   else true end)))
# A formerly isolated match may graduate to full, never the reverse.
and (INDEX($queries[]; [.root,.index]|tojson) as $by_id |
  [$baseline[0].matches[] as $group | $group.indices[] as $i |
    [$group.root,$i] as $key | $by_id[$key|tojson].outcome as $actual |
    select($actual != "passed" and $actual != $group.outcome) |
    {occurrence:$key, expected:$group.outcome, actual:$actual}] |
  if length > 0 then error("lost SQL matches: " + (.[0:10]|tojson)) else true end)
# Pin each discrepancy, not just its category total. These are NOT passes.
and (($queries | map(select(.outcome | startswith("oracle_")) |
        {root,index,line,sql,expected,outcome,detail}) | sort_by(.root,.index)) == $baseline[0].differences)
and (all($queries[] | select(.outcome == "oracle_order_policy_difference");
  (.detail | ltrimstr("POLICY_DIFFERENCE:") | fromjson) as $d |
  $d.kind == "materialized_snapshot_order_is_not_sql_order" and
  $d.rows_equal_as_unordered_multiset == true and
  $d.snapshot_rows != $d.expected_sql_rows and
  ($d.snapshot_rows | sort) == ($d.expected_sql_rows | sort)))
