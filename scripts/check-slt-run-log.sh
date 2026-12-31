#!/bin/sh
# Check the unfiltered Rust test, not whether its failures qualify for a waiver.
# The inventory validators own corpus integrity and profile policy.
set -eu
usage() {
    echo "usage: $0 56|55 STATUS LOG SUMMARY_JSON" >&2
    exit 2
}
[ "$#" -eq 4 ] || usage
case $1 in
    56) version=56.0.0; suffix=_56 ;;
    55) version=55.1.0; suffix= ;;
    *) usage ;;
esac
for file in "$3" "$4"; do
    [ -f "$file" ] && [ -s "$file" ] || {
        echo "Missing or empty SLT evidence: $file" >&2
        exit 1
    }
done

jq -Rne --arg version "$version" --arg status "$2" \
    --arg name "runner::inventory_runner::official_suite_inventory$suffix" \
    --slurpfile summary "$4" '
  def require($ok; $reason):
    if $ok then . else error("\($version) raw inventory: \($reason)") end;
  def result($expected):
    ("test result: " + $expected + "; 0 ignored; 0 measured; ") as $prefix |
    startswith($prefix) and
    (ltrimstr($prefix) | test("^[0-9]+ filtered out; finished in [0-9]+(\\.[0-9]+)?s$"));
  def count_value: type == "number" and isfinite and . >= 0 and . == floor;
  def runner_report($s; $n):
    split(" counts=") as $parts |
    require(($parts | length) == 2 and ($parts[0] | test("^report=\\S.*$")) and
            ($parts[0] | ltrimstr("report=") | test("report=|panicked at|\\bFAILED\\b|error:") | not);
            "malformed runner report") |
    ($parts[1] | fromjson) as $counts |
    # The runner prints a flat map of named counters. Reject duplicate keys
    # before trusting the last value retained by fromjson.
    require(($counts | type) == "object" and
            ($counts | keys | all(test("^[a-z0-9_]+$"))) and
            ($counts | length) == ($parts[1] | split(",") | length) and
            all($counts[]; count_value) and
            $counts.parse_failed == 0 and ($counts.failed // 0) == $n and
            ($s.queries | count_value) and $counts.queries == $s.queries;
            "runner totals disagree with summary");
  $summary[0] as $s |
  require(($summary | length) == 1 and ($s.outcomes | type) == "object" and
          $s.version == $version; "invalid summary or version") |
  ($s.outcomes | if has("failed") then .failed else 0 end) as $n |
  require($n | count_value; "invalid failure count") |
  require($status == (if $n == 0 then "0" else "101" end);
          "exit \($status) disagrees with \($n) raw failures") |

  [inputs | rtrimstr("\r")] as $lines |
  # Ignore build chatter and the harness timeout notice, but keep every
  # report, test/result, panic and error in order. Cargo adds a rerun line; running
  # the exact same test binary directly does not.
  [$lines[] |
    select(. != "test \($name) has been running for over 60 seconds") |
    select(test("^\\s*(running [0-9]|test\\s|SLT inventory failed:|(?:ok|ignored)\\s*$)") or
           test(" \\.\\.\\. (ok|ignored)$|\\bFAILED\\b|report=") or
           test("panicked at|(^|\\s)(error(\\[[^]]+\\])?:|fatal runtime error:)"))
  ] as $events |
  (if $n > 0 and (($events[-1] // "") | test("^error: test failed, to rerun pass \u0060(-p velorix-runtime )?--test datafusion_slt_inventory\u0060$"))
   then $events[:-1] else $events end) as $run |
  require($run[0] == "running 1 test"; "missing exact test run") |
  # Serial --nocapture writes the name before the report, then only the
  # status. Never accept a bare status for an unnamed or standalone report.
  "test \($name) ... " as $prefix |
  ($run[1] // "") as $first |
  ($first | startswith($prefix + "report=")) as $serial |
  (if $serial or ($first | startswith("report=")) then
     ($first | ltrimstr($prefix) | runner_report($s; $n)) |
     $run[2:]
   else $run[1:] end) as $tail |
  (if $serial then "" else $prefix end) as $label |
  # If libtest lists failures, it must list only the same test, between
  # its final status and the result. Do not discard additional failed names.
  ([$lines[] | select(test("^\\s*failures:"))] | length) as $headers |
  require($headers == 0 or ($n > 0 and $headers == 2 and
          ([$lines[($lines | index($label + "FAILED")) + 1:($lines | index($tail[-1]))][] |
            select(length > 0)] == ["failures:", "failures:", "    \($name)"]));
          "unexpected failure list") |
  if $n == 0 then
    require(($tail | length) == 2 and $tail[0] == $label + "ok" and
            ($tail[1] | result("ok. 1 passed; 0 failed"));
            "expected one clean success for \($name)")
  else
    "SLT inventory failed: \"SLT inventory has 0 parse failures and \($n) execution failures\"" as $message |
    require(($tail | length) == 4 and
            ($tail[0] | test("^thread \u0027\($name)\u0027( \\([0-9]+\\))? panicked at (.*/)?datafusion_slt_inventory\\.rs:[0-9]+:[0-9]+:$")) and
            $tail[1] == $message and $lines[($lines | index($tail[0])) + 1] == $message and
            $tail[2] == $label + "FAILED" and
            ($tail[3] | result("FAILED. 0 passed; 1 failed"));
            "expected only the final \($name) panic for \($n) failures")
  end | true
' "$3" >/dev/null
