# jq -n --slurpfile before old.jsonl --slurpfile after new.jsonl -f scripts/compare-slt-inventory.jq
# Compare occurrences, including repeated includes, across different checkout roots.
def occurrence: [.root, .index] | tojson;
def inventory:
  map(select(.kind == "summary")) as $summary |
  map(select(.kind == "query")) as $queries |
  INDEX($queries[]; occurrence) as $indexed |
  if ($summary | length) != 1 or ($queries | length) == 0 or
     ($summary[0].counts.queries != ($queries | length)) or
     ($indexed | length) != ($queries | length) or
     any($queries[]; (.outcome | type) != "string" or (.sql | type) != "string")
  then error("incomplete inventory or duplicate occurrence") else $indexed end;
($before | inventory) as $old |
($after | inventory) as $new |
if ($old | keys) != ($new | keys) then error("different query occurrences") else . end |
[$old | keys[] as $key |
  $old[$key] as $a | $new[$key] as $b |
  if [$a.sql, $a.expected, $a.line, $a.conditions] != [$b.sql, $b.expected, $b.line, $b.conditions]
  then error("changed SQL, expectation or location: " + $key) else
    {root: $a.root, index: $a.index, line: $a.line, before: $a.outcome, after: $b.outcome}
  end] as $rows |
{
  queries: ($rows | length),
  transitions: ($rows | group_by(.before, .after) |
    map({before: .[0].before, after: .[0].after, count: length})),
  regressions: ($rows | map(select(
    (.before == "passed" and .after != "passed") or
    (.before == "isolated_pass" and .after != "passed" and .after != "isolated_pass")
  ))),
  changes: ($rows | map(select(.before != .after)))
}
