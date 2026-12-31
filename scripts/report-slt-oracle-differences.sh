#!/bin/sh
# Same-engine diagnostic only. Redirect stdout to a new Markdown report.
set -eu
if [ "$#" -eq 0 ]; then
    set -- target/official55E.jsonl target/official56E.jsonl
elif [ "$#" -ne 2 ]; then
    echo "usage: $0 [DATAFUSION-55.1.0.jsonl DATAFUSION-56.0.0.jsonl]" >&2
    exit 2
fi

# Reuse the complete-inventory, manifest, outcome and unique-index checks.
scripts=$(dirname "$0")
comparison=$(sh "$scripts/compare-slt-versions.sh" "$1" "$2")

# Only compare legacy full matches on the same pinned 55 corpus. Use the
# validator's checkout-independent query fingerprint, not SQL ordinals across versions.
baseline=$scripts/../baselines/incremental-sql/datafusion-55.1.0.json
fingerprint=
if [ -r "$baseline" ] && digest=$(sha256sum "$baseline") &&
   [ "${digest%% *}" = 9ab6170a8f652ee81f7126406a6498164022b1c0a146c398522e971dd3e31795 ]; then
    fingerprint=$(jq -r 'select(.kind=="query")|[.root,.index,.line,.conditions,.sql,.expected]|@json' "$1" |
        LC_ALL=C sort | sha256sum)
else
    baseline=/dev/null
fi

exec jq -ner --arg old "$1" --arg newer "$2" --argjson comparison "$comparison" \
    --slurpfile legacy "$baseline" --arg fingerprint "${fingerprint%% *}" '
def difference: . == "failed" or startswith("oracle_");
def has_difference: any(.before, .after; . != null and (.outcome | difference));

# Pair before filtering: an earlier pass consumes its own occurrence.
def pairs:
  group_by(.root, .sql)[]
  | (map(select(.old)) | sort_by(.index)) as $a
  | (map(select(.old | not)) | sort_by(.index)) as $b
  | range(0; [($a|length), ($b|length)] | max) as $i
  | $a[$i] as $x | $b[$i] as $y
  | {root: .[0].root, sql: .[0].sql, occurrence: ($i+1), before: $x, after: $y,
     category: (if $x == null then "new_sql" elif $y == null then "removed_sql"
                elif $x.expected == $y.expected then "stable_same_expectation"
                else "changed_expectation" end)}
  | select(.category == "changed_expectation" or has_difference);

def profile_rows($version):
  .profiles as $profiles |
  ("default", "spark") as $key |
  ($profiles[$key] // error("missing verified \($version) profile: \($key)")) |
  (if $key == "spark" then "Spark (unsupported)" else "Default" end) as $label |
  "| \($version) | \($label) | \(.queries) | \(.strict_full) | \(.isolated) | \(.outcomes.admission_rejected // 0) | \(.outcomes.adapter_blocked // 0) | \(.outcomes.failed // 0) | \(.failures.executed) / \(.failures.not_executed) |";

def legacy_summary:
  "## Legacy 55.1.0 baseline → current 55.1.0 full corpus\n",
  if $legacy[0].occurrences_sha256 != $fingerprint then
    "Not compared: legacy baseline or 55.1.0 occurrence fingerprint not verified.\n"
  else
    INDEX(.[] | select(.old); [.root, .index] | tojson) as $by_id |
    [$legacy[0].matches[] | select(.outcome == "passed") |
     .root as $root | .indices[] | $by_id[[$root, .] | tojson]] as $full |
    ($full | map(select(.outcome == "isolated_pass"))) as $isolated |
    "Matched by root and record index after verifying the occurrence fingerprint (revision `\($legacy[0].revision)`).",
    "Of \($full | length) legacy full passes: \($full | group_by(.outcome) | map("\(length) `\(.[0].outcome)`") | join(", ")).",
    "**Full → isolated: \($isolated | length)**" +
    (if $isolated == [] then "." else
       " — " + ($isolated | group_by(.root) |
         map("`\(.[0].root)`: \(map(.index) | sort | join(", "))") | join("; ")) +
       ". Prior query unverified: \($isolated | map(select(.prior_query_unverified)) | length)."
     end), ""
  end;

def evidence($version):
  if . == null then "    \($version): no identical occurrence"
  else "    \($version): \(.outcome) (index \(.index), line \(.line))",
       "      expected: \(.expected)", "      detail:   \(.detail | split("\n") | join("\n                "))" end;

# Display labels only; never used for matching or classifying outcomes.
def topic:
  if .root == "spark/math/round.slt" then "Spark round"
  elif .sql | test("\\blog\\s*\\("; "i") then "LOG"
  elif .sql | test("\\bsimilar to\\b"; "i") then "SIMILAR TO"
  elif .sql | test("percentile_cont\\(null,"; "i") then "percentile_cont(NULL)"
  else "—" end;

def overview($title):
  "## \($title) (\(length) pairs)\n",
  "| Root | Focus | 55.1.0 | 56.0.0 | Comparison | Pairs |",
  "| --- | --- | --- | --- | --- | ---: |",
  (group_by(.root, topic, .before.outcome, .after.outcome, .category)[] |
   .[0] as $p |
   "| \($p.root) | \($p | topic) | \($p.before.outcome // "—") | \($p.after.outcome // "—") | \($p.category) | \(length) |"),
  "";

def evidence_rows:
  sort_by(.root, .after.index, .before.index)[] |
  "### \(.root) · lines \(.before.line // "—") → \(.after.line // "—") · indices \(.before.index // "—") → \(.after.index // "—") · occurrence \(.occurrence) · \(.category)\n",
  "    \(.sql | split("\n") | join("\n    "))", "",
  (.before | evidence("55.1.0")), (.after | evidence("56.0.0")), "";

[inputs | select(.kind == "query") |
 {root, sql, index, line, expected, outcome, detail, prior_query_unverified, old: (input_filename == $old)}] as $queries |
[$queries | pairs] as $rows |
($rows | map(select(.category == "changed_expectation")) | length) as $changed |
if $changed != $comparison.counts.changed_expectation then error("expectation difference count mismatch") else . end |
($rows | map(select(.after.outcome == "failed"))) as $current |
($rows | map(select(.after.outcome != "failed" and .before.outcome == "failed"))) as $prior |
($rows | map(select(.after.outcome != "failed" and .before.outcome != "failed"))) as $rest |
# Strict failures take precedence over policies; the remainder only changed expectations.
($rest | map(select(has_difference))) as $policy |
($rest | map(select(has_difference | not))) as $additional |
"# SLT oracle differences: full corpora, 55.1.0 → 56.0.0\n",
"Same engine, different corpora: `\($old)` → `\($newer)`.",
"Match by root and exact SQL, then 1-based occurrence in record-index order.",
"Only `passed` is full. Neither isolated matches nor policy differences are passes.",
"Missing SQL is not a fix. This diagnostic does not change either gate.\n",
"## Raw full-corpus totals (not product totals)\n",
"Only the default 56.0.0 profile is in product scope. Spark is unsupported; its failures remain in the raw totals and all comparisons. The 55.1.0 corpus is diagnostic only.\n",
"| Outcome | 55.1.0 | 56.0.0 |", "| --- | ---: | ---: |",
($comparison | "| Queries | \(.before.queries) | \(.after.queries) |",
 ((.before.outcomes + .after.outcomes) | keys[]) as $key |
 "| \($key) | \(.before.outcomes[$key] // 0) | \(.after.outcomes[$key] // 0) |"),
"",
"## Raw results by profile\n",
"| Corpus | Profile | Queries | Full | Isolated | Rejected | Blocked | Failed | Failures: execution attempted / not attempted |",
"| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
($comparison.before | profile_rows("55.1.0")),
($comparison.after | profile_rows("56.0.0")),
"",
($queries | legacy_summary),
"## Expectation changes: 55.1.0 → 56.0.0\n",
"**\($changed) changed expectations**: \($changed - ($additional | length)) in failure or policy sections, \($additional | length) additional pairs. Each pair appears once in the evidence.\n",
($current | overview("Raw 56.0.0 failures")),
($prior | overview("Raw 55.1.0 failures without a matching 56.0.0 failure")),
($policy | overview("Policy differences without a strict failure")),
($additional | overview("Changed expectations without failures or policy differences")),
"## Evidence: 55.1.0 → 56.0.0\n",
(($current, $prior, $policy, $additional) | evidence_rows)
' -- "$1" "$2"
