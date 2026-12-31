# jq -eRs -f scripts/profile-sql-topk-floci.jq < profile.log
# Parse raw harness records, never a previously computed summary.
def require($ok; $why): if $ok then . else error($why) end;
def one($name): require(length == 1; "missing or duplicate " + $name) | .[0];

def samples:
  [ .[] | select(startswith("PROFILE ")) | split(" ")
    | select(.[2] != "GETPATH") ] as $records
  | [ $records[] | select(.[2] == "DEMAND")
      | require(length == 10 and all(.[6:][]; test("^[0-9]+$")); "malformed DEMAND record")
      | {phase:(.[1] + "/" + .[3]), view:.[4], sample:.[5],
         counts:{requests:(.[6]|tonumber), http_202:(.[7]|tonumber),
                 owner_pending:(.[8]|tonumber), sleep_us:(.[9]|tonumber)}}
      | require(.counts | .requests <= 64 and .requests == .http_202 + 1
                and .owner_pending <= .http_202 and ((.owner_pending == 0) == (.sleep_us == 0));
                "inconsistent DEMAND counters")
    ] as $demand
  | [ $records[] | select(.[2] != "DEMAND")
    | require(length == 16 and .[2] == "TOPK"
        and (.[4] | test("^[0-7]$")) and (.[5] | test("^[0-3]$"))
        and all(.[6:][]; test("^[0-9]+$")); "malformed TOPK record")
    | {phase:(.[1] + "/" + .[3]), view:.[4], sample:.[5],
       us:(.[6] | tonumber), calls:(.[7:] | map(tonumber))}
  ]
  | require(length == 160 and (unique_by([.phase,.view,.sample]) | length) == 160
      and (map(.phase) | unique) == ["resume/corrected","resume/initial","resume/retried",
                                      "seed/initial","verify/after_restart"];
      "expected 5 phases x 8 views x 4 distinct samples")
  # Legacy profiles have no DEMAND records. Otherwise require one ordered
  # counterpart for every unique TOPK key, including the child generation.
  | if ($demand | length) == 0 then map(. + {demand:null})
    else
      require(map([.phase,.view,.sample]) == ($demand | map([.phase,.view,.sample]));
              "missing, duplicate or misaligned DEMAND record")
      | [range(length) as $i | .[$i] + {demand:$demand[$i].counts}
         | require(.demand.sleep_us <= .us; "DEMAND sleep exceeds elapsed time")]
    end;

# CountingObjectStore deltas around demand_rows, not SDK requests or setup I/O.
# list_with_offset increments list_offset_calls, then delegates to list.
# Report offset as a subset of list, not an additional underlying call.
def calls:
  map(.calls) | transpose | map(add)
  | require(.[4] <= .[3]; "offset list count exceeds list count")
  | {get:.[0], head:.[1], put:.[2], list:.[3], list_offset:.[4], list_delimiter:.[5],
     delete_stream:.[6], copy:.[7], multipart_start:.[8], total:(add - .[4])};

def demand_totals:
  if .[0].demand == null then null
  else {requests:(map(.demand.requests)|add), http_202:(map(.demand.http_202)|add),
        owner_pending:(map(.demand.owner_pending)|add), sleep_us:(map(.demand.sleep_us)|add)}
  end;

def stats:
  (map(.us) | sort) as $us | length as $n
  | {n:$n, p50_ms:($us[($n * 0.50 | ceil) - 1]/1000),
     p95_ms:($us[($n * 0.95 | ceil) - 1]/1000),
     max_ms:($us[-1]/1000), logical_calls:calls, demand:demand_totals,
     slowest:(max_by(.us) | {phase, view, sample, us, demand})};

# macOS /usr/bin/time -l wraps each child separately. Never substitute zero
# when an untimed platform emits only the three empty RESOURCE headers.
def memory($label):
  [ .[] | capture("^\\s*(?<bytes>[0-9]+)\\s+" + $label + "\\s*$") | .bytes | tonumber ]
  | one($label);
def resources:
  join("\n") | split("\nRESOURCE ") | .[1:] | map(split("\n"))
  | require(map(.[0] | split(" ")[0]) == ["seed","resume","verify"];
            "expected one RESOURCE header per child")
  | if all(.[]; (.[0] | test("^[a-z]+\\s*$")) and
                (any(.[]; test(" real +|maximum resident set size|peak memory footprint")) | not))
    then null
    else
      map(.[0] | split(" ")[0]) as $names
      | [range(3) as $i | .[$i]
         | ([.[] | capture("^(?:[a-z]+\\s+)?\\s*(?<wall>[0-9.]+) +real +(?<user>[0-9.]+) +user +(?<sys>[0-9.]+) +sys\\s*$")]
            | one("time -l counters")) as $t
         | {process:$names[$i], real_s:($t.wall|tonumber), user_s:($t.user|tonumber),
            system_s:($t.sys|tonumber), max_rss_bytes:memory("maximum resident set size"),
            peak_footprint_bytes:memory("peak memory footprint")}]
      | {children:., cpu_s:((map(.user_s + .system_s) | add) * 100 | round / 100),
         max_rss_bytes:(map(.max_rss_bytes)|max),
         peak_footprint_bytes:(map(.peak_footprint_bytes)|max)}
    end;

"tests::native_dag_lifecycle_tests::grouped_top_k_api_process_restart" as $test
| ("test " + $test + " ... ") as $prefix
| split("\n") | map(rtrimstr("\r"))
| require(map(select(startswith("running "))) == ["running 1 test"]
          and (map(select(startswith("test result:"))) | one("test result")
               | startswith("test result: ok. 1 passed; 0 failed; 0 ignored;"))
          and (any(.[]; test("skipping S3|panicked at")) | not);
          "not a successful exact test")
# Serial libtest may put the test name on the first PROFILE line and 'ok' last.
| (map(select(startswith("test ") and (startswith("test result:")|not))) | one("test name")) as $testline
| require($testline == ($prefix + "ok") or
          (($testline | startswith($prefix + "PROFILE ")) and (map(select(. == "ok")) | length) == 1);
          "wrong test or incomplete output")
| map(ltrimstr($prefix))
| samples as $rows
| ($rows | group_by(.phase) | map({
    key:.[0].phase, value:{first:(map(select(.sample == "0")) | stats),
                           reuse:(map(select(.sample != "0")) | stats)}
  }) | from_entries) as $phases
| {test:$test, sample_count:($rows|length), percentile:"nearest-rank",
   metrics:{first:$phases["seed/initial"].first,
            reuse:($rows | map(select(.sample != "0")) | stats),
            resume:$phases["resume/initial"].first,
            corrected:$phases["resume/corrected"].first,
            retried:$phases["resume/retried"].first,
            restart:$phases["verify/after_restart"].first},
   phases:$phases, logical_calls:($rows | calls), demand:($rows | demand_totals), macos_child_resources:resources}
