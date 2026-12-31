# The shared checks already verified the all-query fingerprint, unique
# (root,index) keys, native execution evidence and per-file/summary counts.
def key: [.root, .index] | tojson;
def occurrence: {root,index,line,sql,expected};
def evidence: occurrence + {outcome,detail};

# The independent rational oracle rounds group d to 123.3, not DF's
# 123.299998. Pin both complete bit vectors as text, never jq numbers.
def linear_percentile:
  {root:"aggregate.slt",index:1132,line:4748,
   sql:"SELECT c1, percentile_cont(0.95) WITHIN GROUP (ORDER BY c3) FROM aggregate_test_100 GROUP BY c1 ORDER BY c1",
   expected:"Results { types: [SltType('T'), SltType('R')], sort_mode: None, result_mode: None, label: None, results: [\"a 65\", \"b 68\", \"c 118\", \"d 123.299998\", \"e 112\"] }",
   outcome:"oracle_numeric_policy_difference",
   detail:("runtime/DataFusion mismatch: [[Text(\"a\"), Float64(4634274385308418047)], [Text(\"b\"), Float64(4634485491540951040)], [Text(\"c\"), Float64(4638003928749834239)], [Text(\"d\"), Float64(4638376883093975859)], [Text(\"e\"), Float64(4637581716284768256)]]" +
           " vs [[Text(\"a\"), Float64(4634274385308418048)], [Text(\"b\"), Float64(4634485491540951040)], [Text(\"c\"), Float64(4638003928749834240)], [Text(\"d\"), Float64(4638376882953238371)], [Text(\"e\"), Float64(4637581716284768256)]]")};

# A new label alone cannot retire a failure or an ordering discrepancy.
def verified_result:
  (.prior_query_unverified == true or .prior_setup_unverified == true) as $prior |
  (.required_session != null or .session_profile_taint != null) as $session |
  .native_attempted == true and .native_admission_attempted == true and
  .native_query_execution_attempted == true and .failure_classification == null and
  (.expected | startswith("Results { ")) and
  if .outcome == "passed" then
    ($prior or $session | not) and .detail == "runtime_and_independent_datafusion_match_official_expected"
  elif .outcome == "isolated_pass" then
    if $session then .detail == "runtime_and_oracle_match; required_file_session_unreplayed"
    else $prior and .detail == "runtime_and_oracle_match; prior_state_unverified" end
  else false end;

def hidden_failures($by_id):
  [.[] | $by_id[key] as $actual |
    select($actual.outcome != "failed" and $actual.verified != true) |
    {root,index,actual:$actual.outcome}];

# Only the failure verdict is scoped. Standalone callers default to raw strict.
($ARGS.named.scope // "all") as $scope |
(if $scope == "all" then $summary
 elif $scope == "default" and $summary.profiles.default.scope == "product"
 then $summary.profiles.default
 else error("invalid 56 failure scope") end) as $gate |
$baseline[0] as $ref |
# Retire only the nine pinned order discrepancies, never an entire policy class.
([{root:"aggregates_topk.slt",index:(7,8,9,17,18,19,20,21)},
  {root:"arrow_files.slt",index:63}] | map(key)) as $ids |
INDEX($ref.differences[] | select(.outcome=="oracle_order_policy_difference"); key) as $orders |
(reduce (inputs | select(.kind == "query")) as $row ({};
  ($row | key) as $id |
  if has($id) then error("duplicate 56 query: \($id)") else
    .[$id] = ($row | if .outcome | startswith("oracle_") then evidence
      else {root,index,outcome,verified:(verified_result and
        ($orders[$id] == null or occurrence == ($orders[$id] | occurrence)))} end)
  end)) as $by_id |
[$ids[] | select($orders[.] == null or $by_id[.].verified != true)] as $unverified |

# Only isolated matches can graduate to full. Gains elsewhere never offset losses.
[$ref.matches[] as $group | $group.indices[] as $index |
  $by_id[[$group.root,$index] | tojson].outcome as $actual |
  select($actual != "passed" and $actual != $group.outcome) |
  {root:$group.root, index:$index, expected:$group.outcome, actual:$actual}] as $lost |

# Exact evidence in both directions: no new, removed or relabelled exceptions.
[$by_id[] | select(.outcome | startswith("oracle_"))] as $policies |
($ref.differences - [$orders[$ids[]]] + [linear_percentile]) as $approved |
($approved - $policies) as $missing |
($policies - $approved) as $extra |

# Failures are evidence, not waivers. The three additional 56Wb occurrences
# outside 56E must not disappear behind a rejection, blocker or skip either.
($ref.failures | hidden_failures($by_id)) as $hidden |
([{root:"spark/math/pow.slt",index:(10,22)}, {root:"spark/string/concat.slt",index:6}]
 | hidden_failures($by_id)) as $hidden_wb |

# Report regressions even when the runner independently failed.
[
  if ($gate.outcomes.failed // 0) != 0 then "56.0.0: \($gate.outcomes.failed) execution failures" else empty end,
  if $summary.strict_full < 1 then "56.0.0: no full passes" else empty end,
  if ($lost | length) > 0 then "lost SQL matches (\($lost|length)): \($lost[:10]|tojson)" else empty end,
  if ($unverified | length) > 0 then "unverified order recoveries: \($unverified|join(", "))" else empty end,
  if ($missing | length) > 0 then "missing or changed policy differences: \($missing|map(key)|join(", "))" else empty end,
  if ($extra | length) > 0 then "new or changed policy differences: \($extra|map(key)|join(", "))" else empty end,
  if ($hidden | length) > 0 then "unverified 56E failures: \($hidden|tojson)" else empty end,
  if ($hidden_wb | length) > 0 then "unverified 56Wb Spark failures: \($hidden_wb|tojson)" else empty end
] | if length > 0 then error(join("; ")) else true end
