#!/bin/sh
# Read-only diagnostic for two completed inventories, not a qualification gate.
set -eu
if [ "$#" -ne 2 ]; then
    echo "usage: $0 BEFORE.jsonl AFTER.jsonl" >&2
    exit 2
fi

# Extend the comparator in the same jq scope: reuse its validated occurrence
# indexes ($old/$new), original outcomes and exact definition of a regression.
compare=$(cat "$(dirname "$0")/compare-slt-inventory.jq")
exec jq -ne --slurpfile before "$1" --slurpfile after "$2" "$compare"'
| . as $diff |
def version:
  .[-1].counts as $s |
  map(select(.kind == "file")) as $files |
  if .[-1].kind != "summary" or $s.parse_failed != 0 or
     $s.parse_success != $s.root_files or ($files | length) != $s.root_files or
     ($files | unique_by(.root) | length) != $s.root_files or
     any($files[]; .parse != "ok" or .remaining_include_depth != 0) or
     (map(select(.kind == "statement")) | length) != $s.statements or
     $s.include_directives != 87 or $s.include_expansions != 171 or
     (map(select(.kind == "include")) | length) != $s.include_directives or
     any(.[]; .kind == "partial_execution" or .complete_corpus == false or .outcome == "not_run")
  then error("incomplete inventory")
  elif [$s.root_files,$s.statements,$s.queries] == [546,12041,18658] then "56.0.0"
  elif [$s.root_files,$s.statements,$s.queries] == [504,9725,15173] then "55.1.0"
  else error("unknown or incomplete corpus") end;

# A query can be isolated by earlier queries or session state alone.
def inconsistencies($side):
  .prior_setup_taint as $t |
  (.prior_query_unverified or .prior_setup_unverified or $t != null or
   .required_session != null or .session_profile_taint != null) as $unverified |
  [if .prior_setup_unverified != ($t != null) then "setup flag/taint mismatch" else empty end,
   if $t != null and ($t | type != "object" or
      (.reason | type != "string" or length == 0) or
      (.sql | type != "string" or length == 0) or
      (.statement_index | type != "number" or . < 0 or . != floor))
   then "invalid first setup taint" else empty end,
   if .outcome == "passed" and $unverified then "full pass with unverified state" else empty end,
   if .outcome == "isolated_pass" and ($unverified | not) then "isolated without taint" else empty end
  ] as $issues |
  select($issues != []) | {side:$side,root,index,line,outcome,issues:$issues};

($before | version) as $version |
if ($after | version) != $version then error("different versions") else . end |

# Keep admission and execution evidence distinct; neither is a pass.
def attempts:
  {admission:.native_admission_attempted, execution:.native_query_execution_attempted};
[$old | keys[] as $k | $old[$k] as $a | $new[$k] as $b |
 select($a.outcome != $b.outcome or $a.prior_setup_taint != $b.prior_setup_taint) |
 {root:$a.root,index:$a.index,line:$a.line,before:$a.outcome,after:$b.outcome,
  setup_before:$a.prior_setup_taint,setup_after:$b.prior_setup_taint,
  attempts_before:($a | attempts), attempts_after:($b | attempts)}
] as $impact |
{
  version:$version,queries:$diff.queries,changed:($diff.changes | length),
  transitions:($diff.transitions | map(select(.before != .after))),
  new_failures:($diff.changes | map(select(.after == "failed"))),
  losses:$diff.regressions,
  taint_inconsistencies:[($old[] | inconsistencies("before")), ($new[] | inconsistencies("after"))],
  groups:($impact | map(select(.before != .after)) |
    group_by(.root,.setup_before,.setup_after,.before,.after,.attempts_before,.attempts_after) |
    map((.[0] | del(.index,.line)) + {count:length,queries:(sort_by(.index) | map({index,line}))})),
  setup_only:($impact | map(select(.before == .after)))
}
'
