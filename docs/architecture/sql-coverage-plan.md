# SQL coverage inventory and completion plan

**Product scope: default DataFusion only. The entire Spark profile is unsupported.**
In the [local Qd inventories](#qd-local-results), 56 has only **516 full
matches in 16,131 default-profile queries**, despite no default execution
failures. The 55 default differential has 34 official mismatches. Both raw
tests still failed (18 on 56, 42 on 55). This does not qualify a release.
All [twelve requirements](#active-sql-completion-goal-checklist-12-items)
remain open. Historical details
are in `target/sql-verification-20261202/STATUS.md` (local, Git-ignored);
the [admission contract](supported-sql.md)
describes the current supported shapes.

## Current verification and limits

### Qd local results

The [56 default inventory](../../target/default-sql-Qd-final/summary56.json)
has 516 full and 3,371 isolated matches. Of 86 previously blocked queries,
44 matched and 42 reached an admission rejection. Another 16 isolated
matches became full matches. **6,356 blocked and 5,874 rejected** remain,
plus 13 policy differences and one conditional skip. The [55 differential](../../target/default-sql-Qd-final/summary55.json)
has 515 full and 3,035 isolated matches; 34 failures remain.

This run expanded typed VALUES setup, isolated CSV and Parquet scratch
producers and error provenance. A verified snapshot before an UPDATE is
not evidence that UPDATE is supported. The [EXPLAIN inventory](../../target/planSummaryQd.json)
gained 17 literal matches without dropping earlier ones: 1,582 of 2,262
match exactly, 19 match expected errors and 661 remain unresolved.
The [local report](../../target/SQL-56Qd.md) includes separate public API
and emulator checks. Results apply to the recorded snapshot only.

### P8 local results

[Nullable subquery membership](supported-sql.md#nullable-subquery-membership)
moved [54 default 56 cases](../../target/impactofficial56OdP8.json) out of
admission rejection: one full and 53 isolated matches. None of the previous
matches were lost. The [default inventory](../../target/default-sql-P8-final/summary56.json)
still has 6,442 adapter blocks, 5,832 admission rejections, 13 policy
differences and one conditional skip. Isolated execution does not reproduce
the complete session. All 18 raw failures belong to the excluded Spark profile.

The [55 differential](../../target/impactofficial55OdP8.json) gained one full
and 26 isolated matches and exposed one more mismatch. In
`null_aware_anti_join.slt`, the same two `NOT IN` predicates joined by
`OR` expect an extra NULL-key row at 55:174 but not at 56:152. Neither
nonempty right side makes a NULL probe true. Keep the 55 failure visible;
the original 56 case matches in isolation.

The [literal EXPLAIN check](../../target/planSummaryP8.json) still fails
with 678 unresolved occurrences. No plan outcomes changed. Local API
coverage includes nested window registration on default Tokio workers,
late corrections and empty-array membership; this is not a distributed
metadata, object storage or release test. See [verification notes](../../target/SQL-56P8.md).

### Od local results

The [56 product inventory](../../target/default-sql-Od-final/summary56.json)
and [55 differential](../../target/default-sql-Od-final/summary55.json)
are [byte-identical to Nk](../../target/default-sql-Od-final/bytecheck.log).
This is an improvement in plan coverage, **not** in native SQL admission.
Both unfiltered runs still fail. The [registry](../../target/testRegistryOd.log)
reproduced all 214 combinations and 35 windows, including the expected
zero-duration window rejection. See [local verification](../../target/SQL-56Od.md).

The [strict DF56 EXPLAIN gate](../../target/planSummaryOd.json) **fails**.
Of 2,262 occurrences, 1,565 matched the literal plan, 16 matched the expected
planner error, and three matched the expected parser or format error. No
existing matches were lost. Of the [76 additional literal matches](../../target/impactexplain56NkOd.json),
38 came from fixture preparation, 23 from replaying earlier session records,
and 15 from trusted read planning. Another eight cases passed the read check
but remain blocked on setup.

The 678 gaps comprise 242 session blocks, 193 setup blocks, 135 ANALYZE
cases, 53 nonliteral expectations, 25 rejected reads, 13 parse errors and
[17 text differences](../../target/planDifferencesOd.json). The newly reached
`explain_tree.slt:1980` differs in trailing spaces. Do not trim plan lines.
The [public API checks](../../target/explainApiOd.log) cover JSON and Arrow
over published batches, including a count after an update and service
reconstruction. They do not expose the fixture catalog over HTTP or
demonstrate native materialization of these EXPLAIN inputs.

### Nk local results

After the Struct checkpoint fix, the [56](../../target/default-sql-Nk-final/summary56.json),
[55](../../target/default-sql-Nk-final/summary55.json) and
[EXPLAIN](../../target/planSummaryNk.json) raw reports were
[byte-identical to Nj](../../target/default-sql-Nk-final/bytecheck.log).
The raw suites and exact plan gate still fail. The separate
[checkpoint regression](../../target/atomicNk.log) forces a limit above
1 MiB where the inner state fits but the enclosing checkpoint does not.
The epoch, checkpoint and output remain unchanged on rejection; retrying
the same input and key with adequate capacity succeeds and restores.
Empty acknowledgements do not prove nonempty cold eviction.
The [four UNNEST API tests](../../target/unnestApiNk.log) also passed again.

### Nj local results

| Default | Queries | Full | Isolated | Setup/adapter blocked | Admission rejected | Policy difference | Skipped | Failed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [56.0.0 product](../../target/default-sql-Nj-final/summary56.json) | 16,131 | 497 | 3,292 | 6,442 | 5,886 | 13 | 1 | 0 |
| [55.1.0 differential](../../target/default-sql-Nj-final/summary55.json) | 12,883 | 496 | 2,990 | 4,794 | 4,555 | 15 | 0 | 33 |

Relative to Ma, both [56](../../target/impactofficial56MaNj.json) and
[55](../../target/impactofficial55MaNj.json) moved 48 queries past the adapter:
six matched in isolation and 42 reached admission but were rejected. Two
previously rejected occurrences also matched in isolation. None of the
eight new matches had proof of the entire preceding session. No previous
match was lost. The unfiltered runners still exited 101: 18 failures in
unsupported Spark on 56; eight in Spark plus 33 default differences on 55.

The adapter verifies positional Struct and List fixtures against the
independent oracle before running the original query. The engine preserves
unread Struct columns as part of signed source identity rather than dropping
them to make [bounded UNNEST](supported-sql.md#bounded-select-list-unnest)
pass. [Four public API cases](../../target/unnestApiNj.log) cover literals,
duplicates, late input, retry, rebuilding a reader, continued ingestion and
explicit rejection. These do not simulate an OS restart or storage failure.

The [strict EXPLAIN gate](../../target/planSummaryNj.json) **fails**.
`projection.slt:298` now matches literally. Of 2,262 occurrences, 1,489
match the strings and 16 match expected planner errors. The 757 remaining
cases include 266 session blocks, 223 setup blocks, 135 ANALYZE, 53
nonliteral expectations, 48 read rejections, 16 parse errors and
[16 unmodified string differences](../../target/planDifferencesNj.json).

### Ma local results

The [56 product](../../target/default-sql-Ma-final/summary56.json),
[55 differential](../../target/default-sql-Ma-final/summary55.json) and
[EXPLAIN](../../target/planSummaryMa.json) inventories were rerun after
fixing the retained Arrow output limit on source-free projection replay.
All three raw reports were [byte-identical](../../target/default-sql-Ma-final/bytecheck.log)
to Lb below. Both raw tests and the strict EXPLAIN gate still failed.
Local checks covered the configured output limit on replay, retry after a
limit error, an unaffected bound projection and pre-publication rejection
through the configured factory. The regenerated 249-entry API registry
matched the checked-in version, including its expected rejection cases.

### Lb local results

The two local raw suites exited 101. The 18 failures on 56 were in Spark.
On 55, 8 were in Spark; the 33 other failures were 32 default result
differences and one default type difference. The product uses 56.0.0.

| Default | Queries | Full | Isolated | Setup/adapter blocked | Admission rejected | Policy difference | Skipped | Failed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [56.0.0 product](../../target/default-sql-Lb-final/summary56.json) | 16,131 | 497 | 3,284 | 6,490 | 5,846 | 13 | 1 | 0 |
| [55.1.0 differential](../../target/default-sql-Lb-final/summary55.json) | 12,883 | 496 | 2,982 | 4,842 | 4,515 | 15 | 0 | 33 |

Of the [189 additional full matches on 56](../../target/impactofficial56KgLb.json),
141 were isolated before. These now have evidence for all 71 ordered setup
statements: independently built Arrow fixtures agree on schema, NULLs and
row multiplicities. A verified setup alone cannot override earlier query
taint or an admission rejection. Another 36 are literal regexp queries and
12 are operator queries. There were also 21 new isolated matches and 66
previously blocked queries that now reach admission but are rejected.
No previously matched occurrence was lost on either [55](../../target/impactofficial55KgLb.json)
or 56 relative to Kg. This comparison is not against the older historical baseline.

The [strict EXPLAIN gate](../../target/planSummaryLb.json) **fails**:
1,488 of 2,262 literal matches (nine new), 16 expected planner errors
matched and 758 unresolved. Those comprise 266 session blocks, 224 setup
blocks, 135 ANALYZE, 53 nonliteral expectations, 48 read rejections, 16
parse errors and 16 text differences. The [diagnostic](../../target/planDifferencesLb.json)
preserves each changed line. Ten actual lines and six expected lines have
one extra trailing ASCII space. Reproduce with
`sh scripts/report-slt-plan-differences.sh target/explain56Lb.jsonl`.
That command checks internal consistency, not qualification; neither it nor
the CI artifact changes the literal comparison.

### Kg local results

Both unfiltered runners exited 101. Spark is unsupported (18 failures on 56,
8 on 55); the other 33 failures on 55 are default-profile oracle differences.
All results use the same DF56 runtime and local pinned fixtures. No promotion
from isolated to full is inferred from the absence of an execution failure.

| Default | Queries | Full | Isolated | Setup/adapter blocked | Admission rejected | Policy difference | Skipped | Failed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [56.0.0 product](../../target/default-sql-Kg-final/summary56.json) | 16,131 | 308 | 3,404 | 6,568 | 5,837 | 13 | 1 | 0 |
| [55.1.0 differential](../../target/default-sql-Kg-final/summary55.json) | 12,883 | 295 | 3,119 | 4,907 | 4,514 | 15 | 0 | 33 |

Relative to Je, [56 gained 167 isolated matches](../../target/impactofficial56JeKg.json)
(88 formerly blocked and 79 formerly rejected). Another 60 blocked cases now
reach admission but are rejected. [55 gained 79 isolated matches](../../target/impactofficial55JeKg.json).
Neither inventory lost an existing match. CTAS verification binds timezone and
decimal parsing at creation. A self-join can read one catalog twice; its
singleton count uses the native name, checking aliases, nullability, type and
actual rows independently.

The [separate exact EXPLAIN gate](../../target/planSummaryKg.json) **fails**:
1,479 literal plan matches ([41 new, none lost](../../target/impactexplain56JeKg.json)),
16 expected errors matched and 767 unresolved. Of these, 266 are session
blocks, 233 setup blocks, 135 ANALYZE, 53 nonliteral expectations, 48 read
rejections, 16 parse errors and 16 text differences. Plan-only permission
for a zero-argument random call does not allow volatile input replay.
The [HTTP regressions](../../target/apiFocusKh.log) also check unmodified
JSON and Arrow plan cells for a nullable join over two published outputs.
They do not establish complete HTTP coverage of the upstream suite.

### Je local results

**The [strict EXPLAIN gate](../../target/planSummaryJe.json) still fails.**
Of 2,262 default DF56 occurrences, 1,438 match every plan line and 16
match an expected planner error. The [29 additional literal matches](../../target/explainChangesIeJe.json)
are isolated plan checks: 16 dynamic-filter and 13 join cases. No previous
match was lost. Of 808 unresolved occurrences, 271 lack setup, 269 lack
session state, 135 require ANALYZE, 53 lack literal expectations, 48 were
rejected reads, 16 failed to parse and [16 differ by trailing spaces](../../target/planDiffJe.json).
No whitespace normalization or wildcard equivalence is credited.

| Default | Queries | Full | Isolated | Setup/adapter blocked | Admission rejected | Policy difference | Skipped | Failed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [56.0.0 product](../../target/default-sql-Je-final/summary56.json) | 16,131 | 308 | 3,237 | 6,716 | 5,856 | 13 | 1 | 0 |
| [55.1.0 differential](../../target/default-sql-Je-final/summary55.json) | 12,883 | 295 | 3,040 | 4,909 | 4,591 | 15 | 0 | 33 |

Against Ie, [56 gained 49 isolated matches](../../target/impact56IeJe.json),
not 49 full passes. Of 1,080 previous [DAG ordering rejections](../../target/orderImpactJe.json),
40 now match in isolation, six are blocked, one demonstrates the approved
linear percentile difference and 1,033 remain rejected. The remaining nine
gains are the order recoveries below. The grouped 95th percentile in
`aggregate.slt` has 18 inputs for group d: rank 17.15 between 123 and 125
gives 123.3, versus 123.299998 with the truncated DataFusion weight.
[55 has two newly executed mismatches](../../target/impact55IeJe.json):
`decimal.slt` indices 100 and 102 expect five decimal places instead of six.
They remain failures. Neither version lost prior matches.

The [API suite](../../target/apiAllJe.log) passed 568 tests (7 ignored).
The 249-case local registry regenerated byte-for-byte: 248 supported
lifecycles including opt-in cases and one expected rejection. This does
not extend the API or recovery result to the full upstream inventory.

### DF56 plan and ordered snapshot checks

The EXPLAIN diagnostic compares rendered plan lines with the original DF56
strings, including trailing spaces. Wildcards are not literal matches, and
expected planner errors are checked separately. Neither proves MV admission.

For plan checks only, one bounded `range` (exclusive end) or `generate_series`
(inclusive end) can supply an in-memory INT pair table. The sequence starts
at 1, with at most 30,000 rows and 10,000 batches in one partition, using
the INSERT-time batch size. An optional second table is empty or has one row.
COPY replay may isolate a later plan after a prior `EXPLAIN ANALYZE` only
when its inner query passes bounded read-only checks against verified scratch
providers. The harness neither executes ANALYZE nor credits its metrics.

Top-K determines which rows belong in the snapshot. Reads order those rows
before pagination without reapplying SQL LIMIT/OFFSET. Keyed checkpoints
retain canonical order.
For ordered DAG snapshots, the harness checks the outer sort columns,
directions and NULL placement against DataFusion. It compares actual numeric
key values, not rounded display strings. Before SLT rowsort, only rows tied
on every key may trade places, with duplicate counts preserved.

The DF56 gate restores nine former order exceptions to required result checks:
`aggregates_topk.slt` indices 7–9 and 17–21, and `arrow_files.slt` index 63.
Each original occurrence must match through native execution and the
independent oracle. Unverified prerequisites keep a match isolated.

### Ie local results

**The [strict EXPLAIN gate](../../target/planSummaryIe.json) still fails.**
Of 2,262 default DF56 plans, 1,409 match the literal strings and 16
match the expected planner error. The 837 gaps are 298 session blocks,
271 setup blocks, 135 unsupported ANALYZE, 48 read rejections,
53 nonliteral expectations, 16 parse errors and
[16 trailing-space mismatches](../../target/planDiffIe.json). Do not trim
the strings to qualify them. [Compared with Hi](../../target/plansHiIe.json),
60 more plans match; no prior literal or expected error was lost.

The plan diagnostic replays selected typed VALUES, write-time batch sizes
and row-count-based partition optimization. It distinguishes false-filter
CTAS from a single empty batch. Scratch COPY checks use bounded in-memory
fixtures, not original paths. Plans isolated from an omitted COPY require
disjoint inputs and retain their prior-query status. An observed plan does
not qualify the COPY, materialized-view admission or incremental execution.

| Default corpus | Queries | Full | Isolated | Blocked | Rejected | Policy differences | Skipped | Failed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [56.0.0 product](../../target/default-sql-Ie-final/summary56.json) | 16,131 | 308 | 3,188 | 6,710 | 5,903 | 21 | 1 | 0 |
| [55.1.0 differential](../../target/default-sql-Ie-final/summary55.json) | 12,883 | 295 | 3,003 | 4,903 | 4,628 | 23 | 0 | 31 |

Both raw suites failed. The 18 Spark failures on 56 and eight on 55 are
unsupported, not passes. [DF56](../../target/impact56HiIe.json) and
[DF55](../../target/impact55HiIe.json) show no prior matches lost or new
failures. Bounded source-free array projections include numeric replacement
and nested lists. The [API tests](../../target/apiAllIe.log) exercise JSON
and Arrow reads after reader reinitialization; these are not OS restarts.
The [snapshot](../../target/treeIe.sha256) passed formatting, workspace
Clippy, selected [core](../../target/core56Ie.log) and
[runtime](../../target/runtime56Ie.log) tests. The public 214 + 35 registry
is unchanged (235 default successes, 13 opt-in, one expected rejection).
Remote CI and storage performance were not requalified.

### Hi local results

[Snapshot](../../target/treeHi.sha256), default profiles only:

| Corpus | Queries | Full | Isolated | Setup/adapter blocked | Admission rejected | Policy differences | Conditional skip | Failed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [56.0.0 product](../../target/default-sql-Hi-final/summary56.json) | 16,131 | 286 | 2,981 | 6,711 | 6,131 | 21 | 1 | 0 |
| [55.1.0 differential](../../target/default-sql-Hi-final/summary55.json) | 12,883 | 273 | 2,797 | 4,904 | 4,855 | 23 | 0 | 31 |

The [56](../../target/impact56EgHi.json) and [55](../../target/impact55EgHi.json)
comparisons against Eg found no lost matches or new failures. The raw suites
still fail, including 18 unsupported Spark cases on 56 and eight on 55.
Isolated matches do not validate all prior statements. In particular, a
bounded local fixture may reconstruct surviving rows after a verified
literal DELETE prefix to test a subsequent read. The affected-count query
is not credited and product input DELETE is still unsupported.

The adapter preserves inline VALUES projections, creation-time timezone
and dictionary layouts. The engine now handles bounded quantified comparisons
and numeric LargeList outputs, and decodes dictionary values rather than
sorting or grouping batch-local keys. The initial dictionary change lost
[101 matches](../../target/impact56EgFg.json); the first repair still lost
[one mixed string comparison](../../target/exactProbeGh.json). The
[final focused check](../../target/exactProbeHi.json) required all ten roots
and all 2,427 query identities, including both nested string files, before
the full rerun. A missing or rejected query is not a pass.

**[Exact EXPLAIN still fails](../../target/planSummaryHi.json).** Verified
Parquet setup added [nine exact plans](../../target/plansEgHi.json) without
losing any. Of 2,262 occurrences, 1,349 match the literal plan and 16 match
an expected error. The remaining 897 are 418 setup blocks, 189 session
blocks, 135 unsupported ANALYZE, 60 read rejections, 54 nonliteral
expectations, 25 [literal mismatches](../../target/planDiffHi.json) and 16
parse errors. Sixteen differ only in trailing spaces and remain failures.
No plan check establishes MV admission or incremental execution.

Mixed and multi-view demand reads compare sealed physical source digests,
including transitive inputs, before combining snapshots. A skewed shared
root yields pending rather than mixed output. A restart test verifies that
an unexpired owner remains fenced, then explicitly expires the test lease
before resuming partial work. These are local functional checks, not a
production recovery timing measurement.

Local verification: formatting, all-target workspace Clippy with warnings
denied, [core](../../target/core56Hi.log), [runtime](../../target/runtime56Hi.log)
and [API](../../target/apiAllHi.log) passed the selected targets. The
[214 combinations](../../target/registryApiHi.log) and
[35 window/chain cases](../../target/registryWindowApiHi.log) regenerated the
checked-in registry byte-for-byte. This includes 13 opt-in ranking cases
and one expected rejection. Neither storage performance nor remote CI was
requalified on this snapshot.

### Eg local results

The [strict EXPLAIN gate](../../target/planSummaryEg.json) **fails**.
Among 2,262 default DF56 occurrences, 1,340 match the full ordered text
and 16 match the expected planner error. Of 906 gaps, 427 are setup blocks,
189 session blocks, 135 unsupported ANALYZE, 60 read rejections, 54 nonliteral
expectations, 25 [text mismatches](../../target/planDiffEg.json) and 16
parse errors. Sixteen text mismatches differ only by trailing spaces.
They remain mismatches. No original expectation was edited.

[Compared with Dg](../../target/plansDgEg.json), 27 mismatches became exact
and no matches were lost. Fixture preparation preserves validated INSERT
boundaries and dictionary encoding, and tracks execution batch size at each
write rather than using the final session value. Tests check typed VALUES
against DF56 itself before and after RESET and table recreation. These are
serving-plan checks, not native view-admission successes.

The [Eg sources](../../target/treeEg.sha256) differ from Ef only in the
inventory harness and its EXPLAIN fixtures. Inventory unit tests: 402 passed,
13 ignored by default. The pinned CSV probes and both complete raw suites
were run explicitly. [56](../../target/impact56DgEg.json) and
[55](../../target/impact55DgEg.json) have unchanged native query outcomes
relative to Dg, including all failures. Both raw suites failed.
DF56 default had 246 full matches, 2,881 isolated, 6,771 blocked, 6,211
rejected, 21 policy differences and one conditional skip. DF55 default had
31 failures. Spark failures (18 on 56, 8 on 55) remain separate.

### Ef local API and storage results

The [source snapshot](../../target/treeEf.sha256) passed formatting and
workspace all-target Clippy with warnings denied. Core 697, runtime 1,034
and another 305 runtime tests, and API 552 passed locally. These counts
exclude nested child summaries and filtered reruns. Seven API tests were
ignored by default. Three of them passed separately against Floci. This
is not a full workspace test or an exact-head CI result.

The [combination](../../target/registryApiEf.log) and
[window/chain](../../target/registryWindowApiEf.log) lifecycle logs reproduce
the checked-in 249-case registry together with the two runtime logs.
The 248 positive cases include 13 experimental rankings, **not** 248
default API passes. The remaining case is an expected rejection.
The 13 chains query the leaf first with a one-row budget, compare each stage
with DataFusion after late input, a correction and retry, restore a fresh
ApiState over the same in-memory stores, and ingest again. A direct-only
correction must advance the consumer without advancing its producer.
The final direct input and partition frontier are committed together;
no lineage budget was raised. This does not test arbitrary DAGs.

The [local S3 emulator](../../target/storeEf.log) verified six storage
tests, two multiprocess tests, three API tests and five checkpoint fault
scenarios (included in the suite, not five extra tests). A separate local
Top-K diagnostic used the [same API binary](../../target/api56Ef.sha256)
and a new container per mode. It checks eight grouped ORDER BY queries,
correction, retry and real child-process restarts. Ordered pagination was
checked separately in the [unprofiled API suite](../../target/apiAllEf.log)
by `public_grouped_top_k_preserves_sql_order_after_recovery`.

| Floci mode | First p50/p95 ms | Reuse p50/p95 ms | Final restart p50/p95 ms | All logical GET/HEAD/PUT | Reuse GET |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Foyer](../../target/sql-topk-floci.p9URE518/cache/summary.json) | 39.805 / 69.899 | 8.457 / 10.869 | 11.496 / 47.294 | 0 / 0 / 80 | 0 |
| [No cache](../../target/sql-topk-floci.p9URE518/no-cache/summary.json) | 64.521 / 87.276 | 30.326 / 44.881 | 22.741 / 60.477 | 1,028 / 16 / 80 | 600 |

Per mode: 160 timed in-process router queries; 8 first, 120 repeated
across five phases, 8 each on resume, correction, retry and final restart.
Logical operations cover timed queries, not all ingestion, process startup
or network calls. Correction p95 was **3,908.626 ms** with cache and
**2,573.900 ms** without. The first corrected view received 16 versus 9
owner-pending HTTP 202 responses; measured polling sleeps accounted for
3,236.885 and 1,816.531 ms respectively. Nearest-rank p95 of eight is the
maximum. Neither sample was excluded. Child CPU totals were 1.91 vs 3.74 s;
maximum child RSS was 79,380,480 vs 77,004,800 bytes. This diagnostic
does not establish a cache effect on takeover latency, a release performance
gate, cloud parity, or GCS/Azure behavior.

### Dg local results

One [source snapshot](../../target/treeDg.sha256) and one
[runner](../../target/bin56Dg.sha256) for both upstream pins. The intermediate
Df binary path changed during its run; those counts are not the final evidence.

| Default profile | Queries | Full | Isolated | Adapter blocked | Admission rejected | Oracle policy differences | Condition skipped | Failures |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| [56.0.0 product](../../target/default-sql-Dg-final/summary56.json) | 16,131 | 246 | 2,881 | 6,771 | 6,211 | 21 | 1 | 0 |
| [55.1.0 differential](../../target/default-sql-Dg-final/summary55.json) | 12,883 | 233 | 2,703 | 4,926 | 4,967 | 23 | 0 | 31 |

Isolated cases lack verified prior state. The 55 default failures are 30 result
and one type mismatch. Unsupported Spark adds 18 failures among 2,527 cases
on 56 and 8 among 2,290 on 55. Newly reached Spark failures (4 and 3)
include ABS on signed minima and FACTORIAL on negative inputs. They remain in
the raw results. Neither [56](../../target/impact56CcDg.json) nor
[55](../../target/impact55CcDg.json) lost an earlier match.

**EXPLAIN remains unqualified.** The [strict plan inventory](../../target/planSummaryDg.json)
has 1,313 full string matches and 16 matched plan errors, separate from the
native execution totals. [Compared with Cc](../../target/plansCcDg.json),
35 setup blocks and 28 mismatches became exact, none lost. One other setup
block became a mismatch. The 933 gaps are 427 setup blocks, 189 session
blocks, 135 ANALYZE, 60 read rejections, 54 nonliteral expectations, 52
text mismatches and 16 parse errors. No wildcard or whitespace normalization.
The replay checks prior planner errors against the schema in effect at the
time, distinguishes unwritten tables from produced empty batches, and carries
time zone and subquery sort settings into request-local plan generation.
These local fixtures are not an HTTP provider capability.

All 214 SQL combination cases also have [public lifecycle evidence](../../target/registryApiDg.log).
This tests in-process recovery, not a machine restart. The separate signed
projection tests include an explicit **difference** on checked binary
subtraction overflow, not a DataFusion parity claim. See the
[registry procedure](#current-query-level-support-registry).

### Cc local results

The [verified sources](../../target/treeCc.sha256) include the EXPLAIN
fixture changes below. Native counts are unchanged from Bb; see the
[56 default report](../../target/default-sql-Cc-final/summary56.json)
and [55 differential](../../target/default-sql-Cc-final/summary55.json).
Both raw suites still fail. These are local diagnostics, not CI evidence.

The [plan gate](../../target/planSummaryCc.json) **fails**: 1,250 of 2,262
match the literal text. Another 16 match expected planner errors. The
remaining 996 are 463 setup blocks, 189 session blocks, 135 ANALYZE
rejections, 79 different strings, 60 read restrictions, 54 nonliteral
expectations and 16 parse errors.

The diagnostic now reconstructs a bounded subset of generated Parquet
fixtures. It validates the original COPY producer and statement order,
plans only a closed literal projection, and writes Arrow batches into
private in-memory Parquet objects. It never dispatches COPY. Each table
uses the settings in force at declaration, including when two names
reference the same files. Plans use real file scans, not decoded batches.
With five files and four target partitions the pinned plan has three
file groups. The same expectation fails with one partition.

The [84 new strings relative to Bb](../../target/plansBbCc.json) comprise
67 prior setup blocks and 17 prior mismatches. No previous exact match
was lost. Separately, [14 prior mismatches](../../target/explainChangesBbCc.json)
now stop during setup rather than producing a plan from a substitute
in-memory table. They remain unresolved; the [earlier strings](../../target/explain56Bb.jsonl)
are retained. This fixture path does not add COPY, Parquet registration
or arbitrary file reads to the public API.

### Bb local results

The same 56.0.0 binary evaluated both sets of original expectations.
[Source hashes](../../target/treeBb.sha256), [API log](../../target/apiAllBb.log)
and [local report](../../target/SQL-56Bb.md) identify the scope. The raw suites
remain red: 14 unsupported Spark cases in 56, and 31 default plus 5 Spark
cases in 55. The default 55 differences are 30 results and one type.

| Pinned default profile | Queries | Full | Isolated | Blocked | Rejected | Policy | Skipped | Failed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [56 product](../../target/official56Bb.jsonl) | 16,131 | 244 | 2,780 | 6,800 | 6,285 | 21 | 1 | 0 |
| [55 differential](../../target/official55Bb.jsonl) | 12,883 | 231 | 2,608 | 4,927 | 5,063 | 23 | 0 | 31 |

The DATE MIN/MAX query moved from rejected to isolated in each version.
Its prior state remains unverified. No native matches were lost.
The REST test uses fresh API state on the same test stores, not an OS restart.

The [separate plan gate](../../target/planSummaryBb.json) **fails**.
Of 2,262 occurrences, 1,166 matched strings and 16 matched planner errors.
Of the [96 gained strings](../../target/plansAfBb.json), 90 were previously
setup blocks and six were planning failures. No prior match was lost. The
test uses real keyed providers and distinguishes a recursive work table from
an undeclared input. Disabling recursive CTEs reproduces the expected planner
error at `cte.slt:1750`. The remaining 1,080 comprise 516 setup blocks,
189 session blocks, 135 ANALYZE rejections, 110 string mismatches, 60 read
restrictions, 54 nonliteral expectations and 16 parse errors. These are
independent planning diagnostics, not materialized views.

### Af local results

The [source snapshot](../../target/treeAf.sha256) and [inventory executable](../../target/bin56Af.sha256)
were checked for both runs. The original raw runs failed on 14 unsupported
Spark cases in 56 and 31 default plus 5 Spark cases in 55.

| Pinned default profile | Queries | Full | Isolated | Blocked | Rejected | Policy | Skipped | Failed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [56 product](../../target/official56Af.jsonl) | 16,131 | 244 | 2,779 | 6,800 | 6,286 | 21 | 1 | 0 |
| [55 differential](../../target/official55Af.jsonl) | 12,883 | 231 | 2,607 | 4,927 | 5,064 | 23 | 0 | 31 |

Empty DATE declarations now preserve Arrow Date32 and column nullability.
In each native inventory one prior setup block reached admission and was
rejected. No new native matches or losses relative to Z.

The separate [EXPLAIN check](../../target/planSummaryAf.json) **fails**.
Among 2,262 default occurrences, 1,070 match the literal lines and 15 match
expected planner errors. The [450 new matches](../../target/plansZAf.json)
were previously 309 text mismatches, 76 setup blocks and 65 source-free cases.
No prior literal match was lost. Of the 1,070, 778 used reconstructed batches,
185 used file providers, 42 used SQL views and 65 were source-free.

Of 1,177 unresolved cases, 105 produced different strings. Other first
outcomes: 610 setup blocks, 189 unreplayed sessions, 135 recognized ANALYZE
rejections, 60 read restrictions, 54 nonliteral expectations, 16 parse errors
and 8 planning failures. Seven of those eight failures were in `cte.slt`;
an internal scan rejected by the local allowlist is not a matched planner error.
All 2,262 remain separate from native materialization credit.

### Z local results

The [Z source snapshot](../../target/treeZ.sha256) and the same
[inventory binary](../../target/bin56Z.sha256) were used for both corpora.
Compared with X, [38 DF56](../../target/impact56XZ.json) and
[36 DF55](../../target/impact55XZ.json) rejections became isolated matches,
with no lost matches. No new full passes are claimed. The default 56 native
check passes its regression policy, not a general SQL qualification gate.

| Pinned default profile | Queries | Full | Isolated | Blocked | Rejected | Policy | Skipped | Failed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [56 product](../../target/official56Z.jsonl) | 16,131 | 244 | 2,779 | 6,801 | 6,285 | 21 | 1 | 0 |
| [55 differential](../../target/official55Z.jsonl) | 12,883 | 231 | 2,607 | 4,928 | 5,063 | 23 | 0 | 31 |

The raw runs failed: 14 Spark cases on 56, and 31 default plus 5 Spark on
55. The separate [EXPLAIN report](../../target/explain56Z.jsonl) **fails**:
620 exact strings, 3 matched errors, 404 string mismatches, 687 setup blocks,
189 session blocks, 135 recognized ANALYZE rejections, 94 missing published
inputs, 60 read rejections, 54 wildcard expectations and 16 parse errors.
These are mutually exclusive first outcomes, not totals by SQL syntax.
Of the 404 mismatches, 206 expect a workspace path and 205 of those show
an in-memory scan instead. Do not manufacture a file scan to match the text.
The 2,262 plan occurrences remain in the native inventory's blocked count.

### Exact EXPLAIN contract

The default 56.0.0 corpus has **2,262** EXPLAIN query occurrences. They stay
in the original native inventory. The extra report exercises the runtime
query planner over isolated, typed inputs, not the native
materialized-view admission path. Do not add matching plans to the native pass
count. The fixture catalog is not evidence of a durable publication or a
successful HTTP request.

**Prepare the local inputs.** From the workspace root, start with the pinned
SLT tree under `target/datafusion-slt-56.0.0/pinned`, the cached archive
`target/datafusion-slt-56.0.0/source.tar.gz` and an existing fixture directory
you own. Use the same absolute directory for preparation and replay:

```sh
export VELORIX_SLT_FIXTURE_ROOT="$PWD/target/fixtures"
sh scripts/prepare-slt-explain-csv-56.sh "$VELORIX_SLT_FIXTURE_ROOT"
```

The [offline helper](../../scripts/prepare-slt-explain-csv-56.sh) checks the
archive and [manifest](../../crates/velorix-runtime/tests/fixtures/datafusion-56.0.0-explain-csv.tsv)
digests, then checks each CSV's size and digest before installing missing
files. It reuses identical files and refuses conflicting destinations. Stop
on failure. These recursive CTE and TPC-H CSVs do not replace generated
`tpch/data/*.tbl` files or supply the rest of the fixture cache.

**Capture both reports together.** The offline command assumes the locked
Cargo dependencies are cached. Use fresh paths and retain each command's
exit status. The inventory can fail after writing both reports; never
combine reports from different runs.

```sh
out=$(mktemp -d "$PWD/target/slt-explain.XXXXXXXX") || exit 1
export VELORIX_SLT_REPORT="$out/official.jsonl"
export VELORIX_SLT_EXPLAIN_REPORT="$out/explain.jsonl"
RUST_MIN_STACK=67108864 cargo test --offline --locked -p velorix-runtime \
  --test datafusion_slt_inventory runner::inventory_runner::official_suite_inventory_56 \
  -- --ignored --exact --nocapture
```

**Check the completed pair.** To inspect existing evidence instead, set the
report variables to that pair and run only these commands. The second
command tests the verifier with private controls, not the SQL implementation.

```sh
sh scripts/verify-slt-explain.sh "$VELORIX_SLT_REPORT" "$VELORIX_SLT_EXPLAIN_REPORT"
sh scripts/test-slt-explain.sh "$VELORIX_SLT_REPORT" "$VELORIX_SLT_EXPLAIN_REPORT"
```

`verify-slt-explain.sh` checks the original fingerprint, occurrence identity
and summary. Its exit status distinguishes verified expectations (0), complete
evidence with gaps (1) and invalid evidence (2). Interpret the paired reports
using the [plan-only contract](supported-sql.md#explain-on-published-output):

- **Inputs.** The runner selects providers from validated setup, not expected
  strings. `constant` needs no catalog tables; `published_batches` describes
  reconstructed Arrow batches, not a live publication. A `fixture_view`
  preserves its SQL definition and reachable providers. Pinned file scans
  use verified bytes in a private store, not a path into the fixture cache.
- **Session.** The planner receives the original EXPLAIN with the effective
  settings in a request-local context. For an unsafe query prefix outside
  COPY replay, the
  [session check](../../crates/velorix-runtime/tests/fixtures/slt_explain_session.inc.rs)
  examines the full prefix and checks supported writes and `SET`/`RESET`
  effects in order. A prior inert plan is not a producer or a verified
  result. Keep `first_session_taint`, `prior_query_unverified` and
  `scoped_isolation` separate from the plan outcome.
- **CTAS fixtures.** The [physical projection path](../../crates/velorix-runtime/tests/fixtures/slt_explain_physical.inc.rs)
  builds a `physical_fixture` using settings at the write, not those at the
  later EXPLAIN. It checks typed rows including duplicates and retains
  actual partitions, even empty ones.
  The [COPY history check](../../crates/velorix-runtime/tests/fixtures/slt_explain_derived.inc.rs)
  separately validates bounded casts or a CSV self-`UNION ALL` against the
  live source. It checks the SELECT without executing the derived DDL or
  registering a native table.
- **Exact text.** `exact_text` requires the original literal DF56 SLT lines
  for `plan_type` and `plan`, including whitespace and order. Only `rowsort`
  permits sorting. Wildcards do not establish equality.
- **Expected errors.** `matched_plan_error` requires an actual planner error
  matching the SLT expectation. The separate
  [`matched_parse_error` check](../../crates/velorix-runtime/tests/fixtures/slt_explain_parse_error.inc.rs)
  distinguishes a numeric `EXPLAIN FORMAT` token (`sql_parser`) from an
  invalid alphabetic format (`configuration`). It requires an eligible,
  untainted default connection without retry, conditions or scoped isolation.
  It checks a single source-free query suffix under default parser settings
  without executing it. DF56 parsing, public
  table discovery and constant planning must reject the **original** SQL with
  the same error kind and message. The inline pattern must be the escaped
  full message, not a substring or wildcard. Neither error outcome is a text
  match; a blocked setup or policy rejection satisfies neither.

### X local COUNT support

The [X source snapshot](../../target/treeX.sha256) admits plain, unquoted
`COUNT()` as a global aggregate over one registered table in the native DAG.
It returns one non-null `Int64`, zero on empty input. Like `COUNT(*)` and
`COUNT(1)`, it counts duplicate rows and rows containing NULL. In contrast,
`COUNT(score)` skips NULL scores.

**Output names.** Without aliases, `SELECT COUNT(), COUNT(*), COUNT(1) FROM scores`
produces `count()`, `count(*)` and `count(Int64(1))` in that order. The last
name reflects the literal's bound type. Function case does not distinguish
outputs. Explicit aliases override generated names: unquoted `n` and `N`
collide, while `n` and `"N"` are distinct. Duplicate final names, including
an alias that matches a generated name, fail admission.

**Limits.** A table alias and a row-level `WHERE` are supported. This does
not extend zero-argument counting to source-free queries, missing tables,
`VALUES`, derived tables, grouped aggregates, windows, aggregate `FILTER`,
`WITHIN GROUP`, `DISTINCT` or `ALL` modifiers, or quoted or qualified function
names. It does not enable other empty calls such as `SUM()`.

**Local evidence.** Test totals below are not corpus matches.

- [Core](../../target/core56X.log): 202 library, 46 relation and 432 view-plan
  tests passed, including generated names, alias collisions and rejected
  shapes. [Clippy](../../target/clippy56X.log) completed.
- [Runtime](../../target/runtime56X.log): 250 library, 342 inventory (13
  ignored), 298 materialized runtime, 12 SQL combination and 13 window tests
  passed. The COUNT regression verified the checkpoint's native DAG plan and
  compared Arrow schemas and rows with DataFusion 56 on independently specified
  live rows. It covered duplicates, NULLs, internal retractions to empty,
  restores at epochs 2 and 5, and subsequent ingestion. The linker warned
  about `__eh_frame` size.
- [Two focused REST tests](../../target/apiFocusX.log) also ran in the
  [API suite](../../target/apiAllX.log) (545 passed, seven ignored). Both
  registered a nullable input and admitted the three aliased row counts.
  Input `[7, 7, NULL]` counted as 3 before and after checkpoint recovery;
  appending `[NULL, 9]` raised it to 5. Updating one 7 to −7 kept the
  unfiltered count at 5 and reduced the `amount IS NULL OR amount > 0` count
  to 4. Retrying the original batch and the correction left rows, checkpoint
  keys and epochs unchanged. This was in-memory API reconstruction with
  retained metadata and object storage, not an OS restart or public DELETE.

### Product and differential gates

The [SQL corpus workflow](../../.github/workflows/sql-corpus-inventory.yml)
uses **one DataFusion 56.0.0 engine and oracle against two pinned corpora**.
Profile follows the root file, including for expanded includes: a `root`
starting with `spark/` is Spark; every other root is default DataFusion.
The runner does not replay the Spark dialect, function registry and session.
Keep every Spark occurrence and its raw outcome for diagnostics. Even an
isolated match under a Spark root is **not** evidence of Spark support.

Only `passed` counts as a full match. An `isolated_pass` lacks complete
session or prerequisite evidence. Rejections, adapter blocks, skips and
policy differences are not passes. Zero failures does not mean all queries
are supported or that their public API lifecycle was verified.

| Validator mode | Failure rule after evidence checks | Local recheck of X reports |
| --- | --- | --- |
| `--product-56` | Any default-profile failure is fatal. | Exit 0: no default failures |
| `--differential-55` | Only official result or type mismatches qualify for a warning. Any other default failure is fatal. | Exit 0 with 31 mismatches: warning, not a corpus pass |
| `--all-56` | Apply the 56 rule to both profiles. | Exit 5: 14 raw failures |
| `--all-55` | Apply the 55 rule to both profiles. | Exit 3: 36 raw failures, including three non-oracle failures |

**Validate before splitting.** Always supply complete reports. Profile scope
changes which failures count, not the evidence required. Check pinned
manifests and fingerprints, unique `(root, index)` keys, per-file and summary
counts, 87 include directives / 171 expansions, SQL and expectations,
native attempts, session and setup taints, and baseline protections across
both profiles. Partial reports, parse errors and `not_run` fail validation.
The single-argument [55 regression check](../../scripts/validate-slt-inventory.jq)
remains separate from the differential.

**Raw runner evidence.** The [log checker](../../scripts/check-slt-run-log.sh)
checks the exact test log and exit status against
the **all-profile** failure count, not the default count. With failures,
require Cargo status 101, the single expected failed test and its explicit
zero-parse-failure message with the matching raw total. With no failures,
require a clean exit and one passing test. Missing tests, build errors,
unrelated panics and inconsistent logs must fail the workflow. A validated
raw failure is still a raw failure; report the scoped decision separately.

**56 loss protection.** The [fixed reference](../../baselines/incremental-sql/datafusion-56.0.0.json)
comes from pre-change `target/official56E.jsonl`, not the report being judged.
The [validator](../../scripts/validate-slt-inventory-56.jq) protects 96 full
and 2,242 isolated matches by `(root, index)`. Full must remain full; isolated
may become full. Gains elsewhere cannot offset a loss. All 21 policy
differences (9 error, 3 numeric, 9 order) must retain their exact evidence;
new or missing exceptions also fail. The 11 recorded Spark ROUND failures
remain visible in the raw evidence. Moving them to blocked, rejected or
skipped is not a fix. The profile boundary is not a per-query waiver.

From the repository root, run each [validation](../../scripts/validate-slt-inventory.sh)
independently and retain each exit status. Use the [comparator](../../scripts/compare-slt-versions.sh)
to inspect `.profiles.default` and `.profiles.spark` under `.before` (55) and
`.after` (56) alongside the raw totals. The [profile self-test](../../scripts/test-slt-profile-scope.sh)
checks the partition, synthetic default failures and forged Spark metadata.
Self-tests check the tools, not SQL support.

```sh
report55=target/official55X.jsonl
report56=target/official56X.jsonl
sh scripts/compare-slt-versions.sh "$report55" "$report56"
sh scripts/validate-slt-inventory.sh --product-56 "$report56"
sh scripts/validate-slt-inventory.sh --differential-55 "$report55"
sh scripts/validate-slt-inventory.sh --all-56 "$report56"
sh scripts/validate-slt-inventory.sh --all-55 "$report55"
sh scripts/test-slt-inventory.sh "$report55" "$report56"
sh scripts/test-slt-profile-scope.sh "$report55" "$report56"
sh scripts/test-slt-run-log.sh
```

### Setup replay and evidence after V

These changes concern the test inventory, not public SQL admission.

- The [inventory](../../crates/velorix-runtime/tests/datafusion_slt_inventory.rs)
  tracks which table generation each `CREATE TABLE AS` (CTAS) reads. A
  successful single-table DROP followed by recreation can retire unneeded
  local setup. The dependency scan looks past `IF NOT EXISTS` because that
  statement may have done nothing.
  Replay checks transitive dependencies and view replacements. If it needs
  both generations or cannot verify a snapshot's view binding, it returns
  `adapter_blocked` even for `COUNT(*)`: equal counts can hide different rows.
- The [adapter](../../crates/velorix-runtime/tests/datafusion_slt_adapter.rs)
  accepts `CREATE TABLE t (n INT) AS VALUES (1) LIMIT 0` with an explicit
  schema and literal rows. It checks every row's width, types, ranges and
  nullability before retaining an empty typed table. The oracle receives the
  original SQL. This does not relax INSERT, general VALUES, UNIQUE constraints
  or other LIMIT forms.

**Compare corpora.** The [oracle report](../../scripts/report-slt-oracle-differences.sh)
pairs exact SQL within each root by occurrence order. It now lists **every
changed expectation** once, including pairs without failures or policy
differences. This compares the complete 55.1.0 and 56.0.0 corpora
on the same 56 engine, not two engines. An expectation change is not a fix.

**CI evidence.** The workflow records verbose rustc and Cargo versions and
checks for manifests, strict CSV logs, both inventories, test and validation
exit codes, summaries, comparison reports and self-test logs before upload.
It attempts artifact upload even on failure. Blocker reports are optional;
an artifact alone does not establish a passing gate.

**Compare setup changes within one corpus.** Set `before56` and `after56` to
the paths of two complete reports for the same pinned corpus, then run from
the repository root:

```sh
sh scripts/report-slt-setup-impact.sh "$before56" "$after56"
```

The JSON separates outcome transitions from changes to the first unverified
setup statement alone (`setup_only`). Inspect `losses`, `new_failures` and
`taint_inconsistencies` separately. This diagnostic does not replace validation.

### X corpus measurement

The [56 raw run](../../target/full56X.log) and [55 raw run](../../target/full55X.log)
parsed every root with zero parse failures. Both exact inventory tests failed.
The [56 executable hash](../../target/bin56X.sha256) and
[55 executable hash](../../target/bin55X.sha256) match: both runs used the
same DataFusion 56.0.0 engine and oracle. These are local results, not CI.

The split below uses `root` on the original X file and query records, not
the SQL text or the path of an included fragment. Root counts include files
without queries. Raw totals include both profiles.

| Corpus / profile | Roots parsed | Queries | Full | Isolated | Admission rejected | Adapter blocked | Policy differences (error/numeric/order) | Skipped | Failed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| **56 default (product)** | 301 | 16,131 | 244 | 2,741 | 6,323 | 6,801 | 9 / 3 / 9 | 1 | **0** |
| 56 Spark (unsupported) | 245 | 2,527 | 0 | 134 | 333 | 2,046 | 0 / 0 / 0 | 0 | 14 |
| [56X raw total](../../target/official56X.jsonl) | 546/546 | 18,658 | 244 | 2,875 | 6,656 | 8,847 | 9 / 3 / 9 | 1 | **14** |
| **55 default (differential)** | 260 | 12,883 | 231 | 2,571 | 5,099 | 4,928 | 11 / 3 / 9 | 0 | **31** |
| 55 Spark (unsupported) | 244 | 2,290 | 0 | 115 | 289 | 1,881 | 0 / 0 / 0 | 0 | 5 |
| [55X raw total](../../target/official55X.jsonl) | 504/504 | 15,173 | 231 | 2,686 | 5,388 | 6,809 | 11 / 3 / 9 | 0 | **36** |

**Default DataFusion.** No 56 default query was classified as failed. Only 244
have full evidence. All 31 failures on 55 qualify for differential warnings:
30 official result mismatches after execution and one official type mismatch
before execution (`aggregate.slt` index 2099, Null instead of R). They remain
failures in the inventory.

**Unsupported Spark.** All 14 failures on 56 reached native execution:
11 ROUND decimal-scale mismatches, one CONCAT returning `SparkSQL` instead
of NULL and two POW runtime errors instead of `Infinity`. The five on 55
were two result mismatches (TRY_SUM and CONCAT), the two POW errors and
a FACTORIAL call that succeeded when an error was expected. Neither the
134 isolated matches on 56 nor the 115 on 55 count toward product coverage.

**Original all-profile validation.** [56 failed](../../target/strict56X.log)
on all 14 failures. [55 failed](../../target/strict55X.log) with exit 3:
the three non-oracle Spark failures precluded a warning-only result. Of 36
raw failures, 35 reached execution, including 32 official result mismatches.
The [X validator self-tests](../../target/validatorX.log) passed under the
original rules; they do not verify the later profile split or a CI run.

**Wb → X.** The [56 comparison](../../target/impact56WbX.json) and
[55 comparison](../../target/impact55WbX.json) show only three outcome
changes per corpus, all in the default profile's `aggregate.slt`. The same SQL moved from
`admission_rejected` to `isolated_pass` on both sides. Native execution now
matches the expected rows, but earlier queries and an unrelated CREATE remain
unverified. These are three shared cases, not six distinct gains. Neither
comparison found losses, new failures, setup-only changes or taint inconsistencies.

| Original SQL | 56 index | 55 index | Matching result |
| --- | ---: | ---: | --- |
| `select count() from t;` | 2264 | 1977 | `2` |
| `select count(1), count() from t;` | 2281 | 1994 | `2 2` |
| `select count(), count(*) from t;` | 2285 | 1998 | `2 2` |

**[55 → 56 comparison, both profiles](../../target/diffX.json).** The [oracle report](../../target/compare-oracles-X.md)
records 14,566 pairs with unchanged expectations and 576 with changed
expectations (43 in failure or policy sections, 533 additional pairs).
Another 31 occurrences appear only on 55 and 3,516 only on 56. Of the 33
failures on 55 without a corresponding 56 failure, 29 had changed expectations
and four had no identical SQL on 56. Neither difference establishes a fix.

### Wb local measurement

Wb, V and earlier snapshots retain their original all-profile counts and
gate labels. Historical references to product failures include Spark and
do not describe the current default-only product scope.

Both exact inventory tests completed with zero parse failures and **failed**:
[56 product log](../../target/full56Wb.log) and [55 differential log](../../target/full55Wb.log).
The [Wb source manifest](../../target/treeWb.sha256) and matching executable
hashes for [56](../../target/bin56Wb.sha256) and [55](../../target/bin55Wb.sha256)
are local evidence. These are two corpora on DataFusion 56.0.0, not separate
engine runs on 55 and 56. Do not add their failures together.

| Inventory | Roots parsed | Queries | Full | Isolated | Admission rejected | Adapter blocked | Policy differences (error/numeric/order) | Skipped | Failed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| [56Wb product](../../target/official56Wb.jsonl) | 546/546 | 18,658 | 244 | 2,872 | 6,659 | 8,847 | 9 / 3 / 9 | 1 | **14** |
| [55Wb differential](../../target/official55Wb.jsonl) | 504/504 | 15,173 | 231 | 2,683 | 5,391 | 6,809 | 11 / 3 / 9 | 0 | **36** |

**V → Wb setup impact.** All outcome changes started as adapter blocks.
Neither report shows a lost match, new failure or setup-taint inconsistency.
Changes to the first unverified setup statement alone are counted separately.

| Same-corpus comparison | Outcomes changed | Became isolated matches | Rejected at admission | Setup only |
| --- | ---: | ---: | ---: | ---: |
| [56 V → Wb](../../target/impact56VWb.json) | 81 | 6 | 75 | 74 |
| [55 V → Wb](../../target/impact55VWb.json) | 9 | 1 | 8 | 9 |

On 56, five isolated gains came from `aggregate.slt` and one from
`group_by.slt`. The other 66 aggregate and nine subquery occurrences reached
admission but did not execute. On 55, one `group_by.slt` query matched in
isolation and eight subqueries were rejected at admission.

**[56 product validation](../../target/strict56Wb.log) failed.** All 14
failures attempted native execution. Twelve differed from official results,
none had a type mismatch, and two failed at runtime:

| Spark file | Queries | Actual vs official 56 expectation |
| --- | ---: | --- |
| `spark/math/round.slt` | 11 | Decimal scale differs, e.g. `3` instead of `3.0`. The 55 expectations differed and matched only in isolation. |
| `spark/string/concat.slt` | 1 | `concat('Spark', 'SQL', NULL)` returned `SparkSQL` instead of `NULL`. |
| `spark/math/pow.slt` | 2 | `pow(0.0, -1.0)` raised an undefined-operation error instead of returning `Infinity`. |

The 21 policy differences on 56 are separate from those failures and are
not passes: nine error differences (six interval, three options), three
numeric differences in `aggregate.slt` and nine ordering differences
(eight in `aggregates_topk.slt`, one in `arrow_files.slt`).

**[55 differential validation](../../target/strict55Wb.log) failed (exit 3).**
Of 36 failures, 35 attempted execution: 32 official result mismatches, the
same two POW errors and a FACTORIAL query that succeeded instead of raising
the expected error. Those three non-oracle failures prevent a waiver. The
remaining failure was a pre-execution type mismatch (`aggregate.slt` index
2099: Null instead of R). Separately, of 96 full matches in the legacy 55
baseline, 87 remained full, five became isolated and four failed. That
comparison is not the V → Wb delta.

**[55 → 56 occurrence comparison](../../target/diffWb.json).** The
[oracle report](../../target/compare-oracles-Wb.md) pairs 14,566 occurrences
with unchanged expectations and **576 with changed expectations** (43 in
failure or policy sections and 533 additional pairs). Another 31 occurrences
appear only on 55 and 3,516 only on 56. Of 33 failures on 55 without a
corresponding 56 failure, 29 changed expectations and four had no identical
SQL on 56. Neither difference proves a fix.

**Local checks.** The [runtime log](../../target/runtime56Wb.log) records
passes for 250 library, 342 inventory (13 ignored), 297 materialized runtime,
12 SQL combination and 13 window tests. These include the declared
`LIMIT 0` and ambiguous CTAS binding regressions. The separate
[validator self-tests](../../target/validatorWb.log) passed; they confirm
the 55 exit status and the 14 product failures, not a passing inventory.

### V measurement

Historical snapshot before the Wb setup changes. The following counts and
local checks apply to V only.

**56.0.0 product: 244 full matches out of 18,658 queries, 14 failures.**
The [exact run](../../target/full56V.log) failed despite zero parse failures.
Links under `target/` are local, Git-ignored evidence for the
[V source snapshot](../../target/treeV.sha256) and
[inventory executable](../../target/bin56V.sha256), not published CI results.

| Inventory | Roots parsed | Queries | Full | Isolated | Admission rejected | Adapter blocked | Policy differences (error/numeric/order) | Skipped | Failed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| [56V product](../../target/official56V.jsonl) | 546/546 | 18,658 | 244 | 2,866 | 6,584 | 8,928 | 9 / 3 / 9 | 1 | **14** |
| [55V differential](../../target/official55V.jsonl) | 504/504 | 15,173 | 231 | 2,682 | 5,383 | 6,818 | 11 / 3 / 9 | 0 | **36** |

**55.1.0 differential: failed, validation exit 3.** The [exact run](../../target/full55V.log)
completed with zero parse failures. The [V comparison](../../target/diffV.json)
records 35 native execution attempts among the 36 failures: 32 result mismatches,
two POW runtime errors and one FACTORIAL query that succeeded instead of raising
the expected error. The remaining failure was a pre-execution type mismatch
(`aggregate.slt` index 2099, Null instead of R). The three POW and FACTORIAL
failures rule out a warning-only result. They do not change the 56 product gate.

**Which queries changed?** The [occurrence comparison](../../scripts/compare-slt-inventory.jq)
checks SQL, expectations, locations and conditions. Neither comparison lost a
full or isolated match. The same 14 occurrences still failed.

- [S → U](../../target/compare56SU.json): **+130 isolated, no new full**.
  Of these, 77 were blocked and 53 rejected; 125 were in `datetime/date_part.slt`
  and five in `datetime/timestamps_timezone.slt`. Another 14 moved from
  blocked to rejected, not to a match.
- [U → V](../../target/compare56UV.json): **+4 full, +6 isolated**, all
  previously rejected. The four full cases check both matches and nonmatches
  for literal `.`, `^` and `$` in `SIMILAR TO` (`strings.slt` indices 17–20).
  Five wildcard or NULL pattern cases and one `percentile_cont(NULL, 0.5)`
  projection matched only in isolation. Since S that is **+4 full and +136
  isolated**, not 140 new full matches.

**Spark is not replayed.** All 2,527 Spark-profile queries in 56V lack the
requested dialect, `datafusion_spark` function registry and Spark result
normalization. None is a full match; 134 matched only in isolation. All 14
product failures remain failures: 11 ROUND decimal-scale mismatches, one
CONCAT returning `SparkSQL` instead of NULL, and two `pow(0.0, -1.0)` runtime
errors instead of `Infinity`. POW now reports an undefined operation rather
than S's state error. This is not a fix or a waiver.

**Differences between corpora.** In the [V oracle comparison](../../target/compare-oracles-V.md),
29 of the 33 failures on 55 without a matching 56 failure had changed expectations;
four had no identical SQL, including two `SIMILAR TO` queries. Neither proves a
fix. The 11 ROUND cases had different expectations and only isolated 55 matches.

### V local checks

- [Core](../../target/core56V.log): 199 library, 46 relation and 432 view-plan
  tests passed. [Runtime](../../target/runtime56V.log): 250 library, 328
  inventory (13 ignored), 297 materialized runtime, 12 combination and 13
  window tests passed. [Local Clippy](../../target/clippy56V.log) completed.
- Three strict CSV probes passed separately, one exact test each:
  [pinned testing CSV](../../target/csvV-pinned_csv_preserves_types_and_matches_native_projection.log),
  [pinned core CSV](../../target/csvV-pinned_core_csv_preserves_types_and_matches_native_projection.log)
  and [scoped external and mixed inputs](../../target/csvV-scoped_pinned_external_and_mixed_inputs_use_verified_batches.log).
- [Focused API](../../target/apiFocusV.log): 13 passed, including reader
  recreation for literal-dot matching, time extraction and NULL percentile,
  plus rejection of invalid inputs before publication. These are a subset of
  the [API suite](../../target/apiAllV.log) (543 passed, seven ignored), not
  extra passes or proof of a process restart.
- [Floci S3](../../target/flociStorageV.log): the [functional check](../../scripts/check-sql-storage-floci.sh)
  passed six storage, two multiprocess and three API tests, with five checkpoint
  fault scenarios covering writes, visibility, verification and retry. This
  establishes neither performance nor GCS, Azure or live-cloud parity.

**Testing the evidence checks.** The [validator self-test](../../scripts/test-slt-inventory.sh)
above changes copies of report records, never the original corpora. It requires
the [comparator](../../scripts/compare-slt-versions.sh) to reject inconsistent
status/detail pairs on both versions, including a Spark mismatch relabeled as
an isolated match. It also removes or duplicates queries while repairing
counters, and drops or changes setup records.
The [V validator self-tests](../../target/validatorV.log) passed separately;
they confirmed the 55 validation exit of 3 and did not waive any product failure.
Separately, the [blocker reporter](../../scripts/report-slt-blockers.sh) checks
the pinned manifest for each version by root name and count. Negative checks on copies of 56S
rejected removal of `spark/string/printf.slt` with adjusted counters (545 roots,
18,657 queries), a renamed root with 546 roots, and a missing query with all
roots present. A `not_run`-only sample and a JSON `null` line also failed.
For each such test, require a nonzero exit and no `reconciled: true` report.
The [oracle differences](../../scripts/report-slt-oracle-differences.sh) and
blocker families are diagnostics, not substitutes for either gate.

### S measurement

**Both exact inventory tests failed, with zero parse failures.** The product
engine and oracle were DataFusion 56.0.0 in both runs. Each row counts query
occurrences in a different corpus; do not sum the failures across rows.
`target/full56S.log` and `target/full55S.log` record the final runs.

| Report in `target/` | Corpus | Roots parsed | Queries | Full | Isolated | Admission rejected | Adapter blocked | Policy differences (error/numeric/order) | Skipped | Failed |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| `official56S.jsonl` | 56.0.0 product | 546/546 | 18,658 | 240 | 2,730 | 6,633 | 9,019 | 9 / 3 / 9 | 1 | **14** |
| `official55S.jsonl` | 55.1.0 differential | 504/504 | 15,173 | 231 | 2,559 | 5,426 | 6,898 | 11 / 3 / 9 | 0 | **36** |

**56 product — failed, no waivers.** `target/strict56S.log` records 14
native execution attempts among the failures: 12 official result mismatches,
no type mismatches and two runtime errors. It reports no lost 56E matches
or policy changes. `target/compare-oracles-S.md` pairs exact SQL occurrences:

| Spark file | Failures on 56 | Evidence on 56 | Same SQL on 55 |
| --- | ---: | --- | --- |
| `spark/math/round.slt` | 11 | Decimal scale differs, e.g. `3` instead of `3.0`. | Isolated matches only, with different expectations. |
| `spark/string/concat.slt` | 1 | `concat('Spark', 'SQL', NULL)` returned `SparkSQL` instead of `NULL`. | Same failure and expectation. |
| `spark/math/pow.slt` | 2 | Both `pow(0.0, -1.0)` occurrences expected `Infinity` but hit `RUNTIME_INGEST: invalid standing program identity field: generic_runtime_state`. | Same failures and expectations. |

**55 differential — failed, exit 3.** `target/strict55S.log` separates
**32 official result mismatches** from **one pre-execution type mismatch**
(`aggregate.slt:8820`, Null vs R) and **three non-oracle failures**:
the two POW errors above and `spark/math/factorial.slt:65`, where an
expected planning error did not occur. Native execution was attempted for
35 of 36 failures. The three non-oracle failures prevent warning-only
treatment. Of the 33 failures without a corresponding 56 failure, 29 had
changed expectations and four had no identical SQL on 56. Neither is proof
of a fix. **Validator self-tests passed separately** (`target/validatorS.log`);
their synthetic lost matches are not S regressions or a corpus pass.

**What changed since L.** The three previously lost isolated matches
(`pg_compat/pg_compat_timestamptz.slt` indices 68/69 and `select.slt` 303)
are isolated again, not full. Of the six former `binary.slt` failures,
indices 27, 29, 34, 35 and 36 matched only in isolation. Index 32 was
rejected at admission for comparing widths 3 and 2. None is a full pass.
The [generic fixed-width path](supported-sql.md#fixedsizebinary-projections)
has separate schema, materialization and recovery evidence.

### S local checks

Test totals count functions, not additional SQL occurrences. The two
official inventories ignored by the default suite ran separately above.

| Local log in `target/` | Result and scope |
| --- | --- |
| `core56S.log` | Passed: 187 library, 46 relation, 432 view-plan. |
| `runtime56S.log` | Passed: 247 library, 323 inventory (13 ignored), 297 materialized runtime, 12 combination and 13 window. The linker warned about `__eh_frame` size. |
| `apiAllS.log`, `apiFixedS.log` | API: 538 passed, 7 ignored (three local S3, four scale/performance). The four passing fixed-binary tests are a subset, not four extra passes. |
| `clippy56S.log` | Local Clippy completed. This is not exact-head CI evidence. |
| `flociStorageS.log` | Local Floci S3 only: 6 storage, 2 multiprocess, 3 API tests and 5 fault scenarios passed. No GCS, Azure or production-cloud conclusion. |

[`scripts/profile-sql-topk-floci.sh`](../../scripts/profile-sql-topk-floci.sh)
is an opt-in grouped Top-K process-restart diagnostic using an existing API
test binary and isolated local Floci S3. It separates initial, resumed,
reused and post-restart reads with cache on/off. Logical S3 counts cover
queries only; macOS resource usage covers whole child processes. This is
not a performance gate or an S benchmark result.

### Intermediate 56L snapshot

**Historical only.** S supersedes this measurement, not the 56E reference.

**The product inventory failed.** `target/full56L.log` records all 546
roots parsed and 18,658 queries inventoried. Validating the corresponding
`target/official56L.jsonl` against 56E also reports three lost matches.
These are separate checks, not additional query outcomes.

| Full | Isolated | Admission rejected | Adapter blocked | Policy differences (error/numeric/order) | Skipped | Failed |
| ---: | ---: | ---: | ---: | --- | ---: | ---: |
| 240 | 2,721 | 6,609 | 9,049 | 9 / 3 / 9 | 1 | **17** |

- **17 execution failures:** 11 Spark ROUND decimal-scale mismatches and
  six `binary.slt` CTAS schema mismatches (`FixedSizeBinary(3)` versus
  `Binary { length: 3 }`).
- **Three isolated matches became admission rejections:**
  `pg_compat/pg_compat_timestamptz.slt` record indices 68 and 69, and
  `select.slt` index 303. They are already in the rejection column.
- **Separate local suites:** `target/apiAllL.log` records 534 passed, 7
  ignored (three local S3 and four scale/performance tests).
  `target/runtime56L.log` records **only** the `datafusion_slt_inventory`
  test target: 301 passed, 13 ignored. Its ignored full inventory ran
  separately as shown above. Neither suite establishes a corpus pass.

The [bounded array and scalar paths](supported-sql.md#bounded-nativedag-projections)
are separate from inventory safety checks. For example, the inventory
can inspect selected array lambdas under a Databricks dialect setting:
one source-free expression, at most 256 SQL bytes, three levels of calls
and literal arrays up to three levels deep with at most ten elements each.
It checks both parser trees and preserves the original SQL. The setting is
oracle-only, so the session remains unverified. This is not public lambda
support. All L results above describe that intermediate local snapshot only.

### Historical 55G / 56G snapshot

**Both inventory tests failed.** The same frozen G binary parsed
all roots (`target/full55G.log`, `target/full56G.log`). This snapshot predates
further changes to bounded list admission. It does not verify the current
code or the public API. Only full passes count as verified here. The other
14,982 queries on 55.1.0 and 18,458 on 56.0.0 remain unsupported or
unverified, including all isolated matches and policy differences.

| Report in `target/` | Corpus | Roots | Queries | Full | Isolated | Admission rejected | Adapter blocked | Policy differences (error/numeric/order) | Skipped | Failed |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| `official55G.jsonl` | 55.1.0 | 504 | 15,173 | 191 | 2,771 | 5,188 | 6,965 | 11 / 3 / 9 | 0 | **35** |
| `official56G.jsonl` | 56.0.0 | 546 | 18,658 | 200 | 2,912 | 6,423 | 9,087 | 9 / 3 / 9 | 1 | **14** |

The [oracle comparison script](../../scripts/report-slt-oracle-differences.sh)
pairs exact SQL by occurrence within each root. `target/compare-oracles-G.md`
compares **55.1.0 → 56.0.0 on one engine**, not two engine versions:

- **Three failures with unchanged expectations** affected both corpora.
  In `array/array_reverse.slt` (107 → 94), `arrow_typeof([]::text[])` returned
  `List(Utf8)` versus DataFusion's `List(Utf8View)`. In `spark/string/concat_ws.slt`
  (328 → 332, 334 → 338), `ListView(Utf8)` and `LargeListView(Utf8)` produced
  `[a, b]` instead of `a,b`. All three were admission rejections in 56E.
- **Eleven failures only on 56.0.0** were the same `spark/math/round.slt`
  decimal-scale mismatches as [56E](#first-56e-snapshot). All matched only
  in isolation on 55.1.0, before the expected strings changed.
- **Thirty-two failures only on 55.1.0:** 29 expectations changed. Of 23
  `decimal.slt` cases, two passed fully and 21 matched in isolation on 56.0.0.
  Six others, including both LOG cases, matched only in isolation. Three
  queries disappeared: `percentile_cont(NULL)` at `aggregate.slt:8820` and
  SIMILAR TO at `strings.slt:75,86`. Neither removal nor a changed expectation
  establishes a fix.
- **Policy differences:** all three numeric and nine order differences
  persisted. Of 11 error differences, nine persisted; two interval cases
  became one adapter block and one isolated match.

### First 56E snapshot

**Historical only.** The fixed loss-protection reference still comes from E.

**Both inventory tests failed.** Both corpora parsed completely using the
same DataFusion 56.0.0 workspace/oracle and inventory binary
(`target/bin55E.sha256`, `target/bin56E.sha256`). Only full passes have
verified prerequisites; isolated matches are not full-session passes.

| Report in `target/` | Corpus | Roots | Queries | Full | Isolated | Admission rejected | Adapter blocked | Policy differences (error/numeric/order) | Skipped | Failed |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| `official55E.jsonl` | 55.1.0 | 504 | 15,173 | 91 | 2,110 | 5,905 | 7,012 | 11 / 3 / 9 | 0 | **32** |
| `official56E.jsonl` | 56.0.0 | 546 | 18,658 | 96 | 2,242 | 7,151 | 9,136 | 9 / 3 / 9 | 1 | **11** |

- **55.1.0:** 23 failures in `decimal.slt` and nine elsewhere, including
  `aggregate.slt:8820` (Null vs R), LOG and SIMILAR TO. The official 55
  inventory test failed; the historical green run below does not apply.
- **56.0.0:** all 11 failures are original expectation mismatches in
  `spark/math/round.slt` (345, 350, 355, 361, 367, 372, 384, 390, 396, 468,
  553), e.g. `3` vs `3.0` and `2.35` vs `2.350`. No normalization or waiver.
  Session-zone cases `datetime/timestamps_timezone.slt:450,456,709` and
  `to_timestamp_timezone.slt:54,60,66,83` matched **in isolation**.
- The 56 local safety filter blocked 5,276 queries (e.g.
  `agg_func_substitute.slt:23`). The largest admission-rejection counts by
  root were `aggregate.slt:205` (542), `datetime/timestamps.slt:43` (489)
  and `window.slt:45` (318); line numbers mark the first rejection.
- `diffE.json` pairs identical SQL by occurrence within each root: 14,566
  unchanged expectations, 576 changed, 31 removed, 3,516 new. Of 91 full
  passes, 90 stayed full and one became blocked. All 32 old failures had
  changed expectations (29) or disappeared (3); all 11 new failures were
  formerly isolated matches with changed expectations. Ten isolated matches
  also became blocked despite unchanged expectations. This is not a
  same-corpus improvement or SQL certification.

**Local suites** (test functions, not SQL cases): `target/core56D.log` is
earlier D evidence only (162 library, 420 view-plan). `target/runtime56E.log`:
227 library, 280 inventory (12 ignored), 297 materialized runtime, 12
combination and 13 window tests passed. The ignored official tests ran
separately and failed (`full55E.log`, `full56E.log`). `target/apiAllE.log`:
529 passed, seven ignored (three local S3, four scale/performance).
See [generated cases](#current-query-level-support-registry) and
[API boundaries](supported-sql.md#datafusion-56-view-query-and-expanded-materialized-view-sql).

**Local reproduction** from the workspace root with both pinned trees and
verified `target/fixtures`. Run each command separately; retain both failing
exit statuses and compare only complete reports. Use a fresh report directory.

```sh
export RUST_MIN_STACK=67108864
cargo test --locked -p velorix-core --lib --test view_plan
cargo test --locked -p velorix-runtime --lib --test datafusion_slt_inventory \
  --test materialized_view_runtime --test sql_combination_conformance --test sql_window_combinations
cargo test --locked -p velorix-api --lib
export VELORIX_SLT_FIXTURE_ROOT="$PWD/target/fixtures"
out=$(mktemp -d "$PWD/target/slt-replay.XXXXXX")
VELORIX_SLT_REPORT="$out/55.jsonl" cargo test --locked -p velorix-runtime --test datafusion_slt_inventory \
  runner::inventory_runner::official_suite_inventory -- --ignored --exact --nocapture
VELORIX_SLT_REPORT="$out/56.jsonl" cargo test --locked -p velorix-runtime --test datafusion_slt_inventory \
  runner::inventory_runner::official_suite_inventory_56 -- --ignored --exact --nocapture
sh scripts/compare-slt-versions.sh "$out/55.jsonl" "$out/56.jsonl"
```

### Historical source252 baseline

- Source252 completed the pinned 504-file / 15,173-query corpus with zero parse
  or unexplained execution failures: **22 passed, 347 isolated passes, 4,926
  admission rejections, 9,860 adapter blocks, 9 oracle error-policy
  differences, 1 oracle numeric policy difference and 8 oracle order-policy
  differences**. The local report SHA-256 is
  `9db9881b8c177101af4a826d561fe50616dde4ca6a5d0947da0c3a3e0ecfaef7`.
  Expected-error cases now execute through the native admission/runtime path
  and must match the original error contract. Of the 376 cases previously left
  as `expectation_format_unsupported`, 27 now reach a matching admission
  rejection, 9 are retained as an explicit oracle error-policy difference and
  340 remain blocked because their expected error or error origin is not yet
  established. The nine policy differences are limited to six upstream
  interval-scalar arithmetic errors and three Decimal-76 boundary errors;
  they remain separate outcomes rather than passes.
- Source247 remains historical CI evidence. Its exact-head run
  [47376370820](https://github.com/mrchypark/velorix/actions/runs/47376370820)
  passed all nine jobs. Its corpus artifact
  `sql-corpus-inventory-47376370820-1` has SHA-256
  `d66412d0d8c0473eb732b8f00c00015ed6ec55840e9e4ded15148d1d3a9f13a7`;
  the 14,465 query keys shared with the local report have zero outcome or
  detail differences. The PR-smoke benchmark gate also passed. Its benchmark
  records Actions merge commit
  `f6fcb6de2c57615e1f4018bf3c7f4ce32187dc62`, whose parents are the base and
  PR-head commits, while the run metadata identifies PR head
  `154d2d66f0bc9715e90f06fe4ce368da33ffe077`. This remains a PR smoke, not
  performance or release certification. The source247 report also showed that
  source-free scalar and aggregate SELECT handles FROM-less
  aggregates and constant-derived SELECT/UNION shapes without a relation
  catalog; compared with source243 this adds 11 matching executions and removes
  11 admission rejections. The policy difference is
  `aggregate.slt:4478`; exact interpolation returns `22.0` where the original
  DataFusion expectation is `21.99999`. It is retained as
  `oracle_numeric_policy_difference`, not excluded or rewritten as a pass. The
  CI gate permits exactly this pinned row; another row or an additional policy
  difference fails the corpus gate.
- Twelve earlier execution failures no longer fail: the eight row-reorder or
  whitespace-rendering cases are compared according to their SQL and SLT
  contracts only when the query has no top-level `ORDER BY`; the four Spark
  cases are explicitly adapter-blocked because the required Spark session was
  not replayed. Explicit `ORDER BY`, `rowsort`, value modes and hashes remain
  strict.
- Core view-plan **410 / 0 failed**, inventory **199 / 0 failed / 9 ignored**,
  SLT adapter **99 / 0 failed / 2 ignored**, runtime library **218 / 0 failed**,
  materialized runtime integration **286 / 0 failed**, and workspace all-target
  Clippy `-D warnings` passed. Full API **525 / 0 failed / 5 ignored** and the
  deep typed-expression probe remain source247 results. The exact source252
  branch [CI run 47394453099](https://github.com/mrchypark/velorix/actions/runs/47394453099)
  passed all nine jobs, including the pinned corpus gate and benchmark smoke
  gate. Its corpus artifact
  `sql-corpus-inventory-47394453099-1` has SHA-256
  `aa435b864b28e22ab3a6b45e06d86ac10bb2e7b98d9a2268102deaa0c9a9506f`
  and the same outcome totals as the local report.
- Recursive SLT parsing exceeds the default test-thread stack. The corpus CI
  step now sets `RUST_MIN_STACK=16777216`; this changes only the diagnostic test
  process and does not add a product execution path or claim general SQL
  support. The 35-case window/DAG inventory still includes negative cases, not
  35 supported SQL forms.
- All twelve completion requirements remain open. The dated evidence below,
  including the source146/148 and source133 sections, is historical; their
  then-current limitations are not statements about source253 or the current
  working tree.

### source253 exact-head CI

Source253 completed the pinned 55.1.0 corpus on exact HEAD
`e85b723edbe5cbf1c0831aac6108d9ea0843bb42`. [CI run
47406343886](https://github.com/mrchypark/velorix/actions/runs/47406343886)
passed all nine jobs, including the pinned corpus gate and benchmark smoke gate.
The 504-file / 15,173-query artifact records **22 passed, 353 isolated passes,
5,310 admission rejections, 9,470 adapter blocks, 9 oracle error-policy
differences, 1 oracle numeric-policy difference and 8 oracle order-policy
differences**. Artifact `sql-corpus-inventory-47406343886-1` has GitHub digest
`sha256:d4e350c93254c5eec7cc33805f9511312e4fc6643669a0cc73a05964af324624`;
the extracted report SHA-256 is
`5dc623f1b774be5cdba6d97d4c3bb2f077fb3c816db54cd4b45a9c7f4f7102fb`.

Source253 distinguishes unsafe queries from unsupported product SQL, lets pure
AST expressions reach native admission while retaining function and table-factor
safety checks, replays an expected-error `DROP TABLE` only after the oracle
reproduces its contract, and treats a successful `statement count 0` session
setting as the same replayable contract as `statement ok`. The test adapter
also carries Decimal128 CTAS fixture values with exact scale and NULLs. Decimal
query outputs in the `R` result channel remain explicitly blocked, and Decimal
projection is not admitted by the product typed-map path. That is test-fixture
and diagnostic coverage, not Decimal SQL support.

### View-fixture expansion in source254

Source254 is code commit `1ca2b5a15186a7f4f7626ccd350a0931ce52d6db`. It
expands a required `CREATE VIEW` or `CREATE OR REPLACE VIEW` into the query
AST before the existing relation/query admission path.
Definitions remain test-fixture preparation only: they are not replayed as
Velorix product views. Only single-part definitions without materialization,
temporary/session state, options, external storage, volatile functions or
unsafe table factors are accepted; cycles, unsupported column aliases and
unresolved definitions fail closed. CTE names shadow stored views, and the last
successful definition after replacement or drop is selected.

The same 504 files / 15,173 queries completed locally with no parse or execution
failures: **22 passed, 361 isolated passes, 5,933 admission rejections, 8,839
adapter blocks, 9 oracle error-policy differences, 1 oracle numeric-policy
difference and 8 oracle order-policy differences**. The local report SHA-256 is
`b43d68e5aa36e34e0aafffa3c0f8013fc0adb32bbe5dc0449afcfb5118a835d7`.
Compared with source253, adapter blocks decrease by 631, admission rejections
increase by 623 and isolated passes increase by 8; the 22 faithful passes are
unchanged. Of 102 queries that used inlined view definitions, 80 remain
adapter-blocked and 22 reach product admission rejection; none is claimed as a
pass or as product view support.

The remaining largest adapter causes are 4,116 `query_outside_safe_local_subset`
records, 1,098 setup failures and 3,625 other adapter failures. Within setup,
442 remain blocked by CREATE fixture support, 438 by prior-statement parsing and
63 by missing relation setup; the 1,072 view prerequisites counted in the
previous working tree no longer remain as that first-blocking reason. These
counts record the first reason only.

[CI run 47413408599](https://github.com/mrchypark/velorix/actions/runs/47413408599)
passed all nine jobs on the source254 code commit. Corpus artifact
`sql-corpus-inventory-47413408599-1` has GitHub digest
`sha256:28eb92fa311c6e6c97b67f8d60402811ac06ed1b00a00b9d7abda2bb901aa436`;
the extracted report SHA-256 is
`cb44bc9b1d2659a80e076cf694976b501ff9204610023755fdac4e80bb3b5e72`.
The local and CI reports have no outcome/detail differences across all 15,173
query keys. The benchmark PR-smoke gate also passed; that smoke is not release,
actual-storage, public API lifecycle, restart, late-data or performance
certification.

Source255 is code commit `1fb5e7eb976c8136ad9dbbd7e449930530dddce8`. A prior
statement that the DataFusion parser rejects is now checked against the oracle
only when the SLT record expects an error. It is omitted from replay only when
the oracle also fails with a parser error that matches the expectation;
unexpected success, non-parser failure and an unexpected error shape remain
fail-closed. Statements expected to succeed still require the normal parser and
setup path.

The same 504 files / 15,173 queries completed with no parse or execution
failures: **22 passed, 432 isolated passes, 6,127 admission rejections, 8,574
adapter blocks, 9 oracle error-policy differences, 1 oracle numeric-policy
difference and 8 oracle order-policy differences**. Report SHA-256 is
`1f6e461bba2ac657ea2ab257ea5bf45c9f9684113a3e49b34af6631299981eef`.
Compared with source254, adapter blocks decrease by 265, admission rejections
increase by 194 and isolated passes increase by 71. The transition comparison
contains exactly 194 adapter-block-to-admission moves and 71
adapter-block-to-isolated-pass moves; faithful passes and existing isolated
passes do not regress.

The remaining first-blocking setup reasons are 476 required CREATE cases, 64
prior parse failures, 63 missing relation setups, 42 unsupported INSERT cases
and 38 qualified-relation cases. All 64 remaining prior parse failures occur in
`struct.slt` and are expected-success struct-literal setup syntax rather than
expected parser errors. These are first-reason counts, so later setup blockers
remain unmeasured for the affected queries.

Source260 is a working-tree fixture-expansion measurement on top of source255.
The fixture fetch map now derives pinned raw-source locations by repository
prefix while the manifest remains the explicit size/SHA-256 authority. It adds
three DataFusion core CSV fixtures from commit
`7d3835c71f30cbd3c3ae4041732267f1f453097a`: `aggregate_simple.csv` (434 bytes,
SHA-256 `291fc33adf257ee1fc3063ed8943cb51ea965a2031b61c90243a5a61dc11de9b`),
`window_1.csv` (1,139 bytes, SHA-256
`8411b4b17e70e68db1b52c2decea96ad44f99c9ca4bcc5bd53b2d31d78f4e201`) and
`window_2.csv` (1,101 bytes, SHA-256
`d1614158069eb418556073b4fa76c10187c2b1b2ea0e34efb15bffc42913d6e9`).
External-table `WITH ORDER` clauses are accepted only when every expression is
a declared column; the metadata is not treated as a SQL result-order guarantee.

The same 504 files / 15,173 queries completed with no parse or execution
failures: **22 passed, 433 isolated passes, 6,169 admission rejections and
8,531 adapter blocks**, with the same 9 error-policy, 1 numeric-policy and 8
order-policy differences. Report SHA-256 is
`44e5570ef454f83ca318c73623902f0e5378084074e8701fa1cebf09637808ae`.
Compared with source255, adapter blocks decrease by 43, admission rejections
increase by 42 and isolated passes increase by one. The exact transition set is
42 adapter-block-to-admission moves and one adapter-block-to-isolated-pass move;
there are no pass regressions. These fixtures expose prerequisites but do not
close the remaining fixture, engine or public lifecycle requirements.

### Comparing inventory runs

Use the raw JSONL from the same pinned corpus, not just the totals. For
example, the Linux CI artifact from run 47446525498 and the local source261
fixture run have identical outcomes across all 15,173 occurrences.

```sh
jq -n --slurpfile before baseline.jsonl --slurpfile after candidate.jsonl \
  -f scripts/compare-slt-inventory.jq > transitions.json
jq -e '.regressions | length == 0' transitions.json
```

The key is the root file plus record index, so repeated includes remain
distinct. The comparison rejects changed SQL or expectations and reports
losses of faithful or isolated passes even if gains elsewhere offset them.
Check each inventory's provenance, setup and fixture scope separately.
A move from adapter block to admission rejection is diagnostic progress,
not an additional supported query.

### Source261

Source261 adds directional string trimming to the same generic typed-expression
path. `LTRIM` and `RTRIM` use distinct persisted function identities. With no
second argument they remove ASCII spaces from the requested side; with a
character-set argument they remove only characters from that set. The parser's
`TRIM(LEADING ...)`, `TRIM(TRAILING ...)` and `TRIM(BOTH ...)` forms lower to the
same three identities without SQL rewriting.

The full pinned 504 files / 15,173 queries completed with no parse or execution
failures: **22 passed, 447 isolated passes, 6,155 admission rejections and
8,531 adapter blocks**, with the same 9 error-policy, 1 numeric-policy and 8
order-policy differences. Report SHA-256 is
`28a3bd208b243a310b6c63513fccb62519412f9ccfabbe459243bff99befc30c`. Compared
with source260, the only transitions are 14 admission-rejected cases becoming
isolated passes in `expr.slt` and `functions.slt`; there are no pass regressions.
Isolated passes retain unverified prior state, so this evidence does not close
the remaining SQL, public lifecycle, storage or performance requirements.

### Working-tree NaN, median and fixture checkpoint

On top of `df2c4693`, the working tree fixes non-finite `Float32`/`Float64`
encoding in `SetOpsRuntime::decode` and `NativeDagRuntime`'s `array_value`
(keeping `two_input_join::typed_join_arrow_value` strict for joins), updates
the three unit tests whose old expectations contradicted the new `NaN` sentinel,
`GREATEST`/`LEAST` `NaN` ordering, and integer `MEDIAN` admission, and pins two
additional exact-rational-vs-DataFusion-`f64` differences in
`oracle_numeric_policy_difference`:

- `aggregate.slt:720` (`SELECT median(c6) FROM aggregate_test_100`): exact
  rational midpoint `1125553990140691277` (`f64` bits `4877184587735480327`) vs
  DataFusion `4877184587735480326`.
- `aggregate.slt:4238` (`SELECT percentile_cont(0.05) WITHIN GROUP (ORDER BY c3
  DESC) FROM aggregate_test_100`): exact rational `1181/10 = 118.1` (`f64` bits
  `4638010965624252006`) vs DataFusion `118.099998` (`4638010965483514518`).

The pinned 504 files / 15,173 queries completed with zero parse or execution
failures: **25 passed (+3), 500 isolated passes (+53), 6,439 admission
rejections (+284), 8,189 adapter blocks (-342), 9 oracle error-policy
differences, 3 oracle numeric-policy differences and 8 oracle order-policy
differences**. Local report SHA-256 is
`26945355363c2a52d8d7b1c316d94586bb79f3de04f3a339d3a63991a4e00c91`, and it
passes the updated `.github/workflows/sql-corpus-inventory.yml` `jq` gate.

### Working-tree scalar functions and streaming GROUP BY windows (source268)

On top of the NaN/median checkpoint above, the working tree adds:

- Built-in scalar functions routed through `is_typed_function_name`,
  `typed_function_for_name`, `BuiltinScalarFunctionV1`, and `expression_eval.rs`:
  `BIT_LENGTH`, `OCTET_LENGTH`, `ISNAN`, `ISZERO`, `NANVL`, `SQRT`, `CBRT`,
  `EXP`, `LN`, `LOG2`, `LOG10`, `TRUNC`, `SIGNUM` (returning `0.0` for zero),
  `POWER`/`POW`, `REVERSE`, `CHR` (positive Unicode scalar only), and `STRPOS`
  (1-based character index).
- Domain errors for `SQRT(x)` when `x < 0.0` and `POW(0.0, y)` when `y < 0.0`
  (matching default DataFusion). Two `spark/math/pow.slt` queries (`lines 46,
  94`) that expect `Infinity` under an unreplayed Spark session are narrowly
  classified as `required_session_profile_unreplayed` (`adapter_blocked`), and
  `RUNTIME_SNAPSHOT: OUTPUT_BLOCKED:` is recognized alongside `OUTPUT_BLOCKED:`
  in `native_error_outcome`.
- Streaming-database `GROUP BY` event-time window forms accepting an optional
  leading `event_time` (or `DESCRIPTOR(event_time)`) argument validated against
  the relation's declared event-time column: `GROUP BY key, TUMBLE(event_time,
  interval)`, `HOP(event_time, slide, size)`, and `SESSION(event_time, gap)`.

The pinned 504 files / 15,173 queries completed with zero parse or execution
failures and zero regressions against the `26945355...` baseline: **25 passed,
587 isolated passes (+87), 6,345 admission rejections (-94), 8,196 adapter
blocks (+7), 9 oracle error-policy differences, 3 oracle numeric-policy
differences and 8 oracle order-policy differences**. Local report SHA-256 is
`77a7828586877aaf10f254d9c0cfe8d53a9e2defc2750cc380dd026f53472d03`.

### Working-tree trig/hyperbolic/PI functions and `-0.0` negation (source270)

On top of `source268`, the working tree adds 14 math scalar functions (`SIN`,
`COS`, `TAN`, `ASIN`, `ACOS`, `ATAN`, `SINH`, `COSH`, `TANH`, `ASINH`, `ACOSH`,
`ATANH`, `ATAN2`, `PI`) and fixes IEEE-754 unary negation in `view_plan/mod.rs`
by lowering `-x` for `Float64` to `SubtractFloat64(-0.0, x)` instead of
`SubtractFloat64(+0.0, x)` so `-0.0::double` keeps its sign bit. Seven
`spark/math/atan2.slt` precision-formatting mismatches (12-digit default
DataFusion SLT rendering vs 15-digit Spark expectations) are narrowly
classified as `required_session_profile_unreplayed` (`adapter_blocked`).

The pinned 504 files / 15,173 queries completed with zero parse or execution
failures and zero regressions against `source268`: **26 passed (+1), 629
isolated passes (+42), 6,290 admission rejections (-55), 8,208 adapter blocks
(+12), 9 oracle error-policy differences, 3 oracle numeric-policy differences
and 8 oracle order-policy differences**. Local report SHA-256 is
`847dfe11e0ad4c5830cf8adb990303aeefe47bfa6b8e22888e86a651b1dc9c22`.

### Working-tree string/integer/angle functions (source271)

On top of `source270`, the working tree adds 8 scalar functions routed through
the same typed-expression contract: `REPEAT` (bounded at 1 MiB output), `LPAD`
and `RPAD` (Unicode scalar count, right-truncation, empty-fill guard),
`SPLIT_PART` (1-based positive and negative indexes, zero-index error), `GCD`
and `LCM` (`u128` absolute-value arithmetic with `Int64` overflow checks), and
`DEGREES`/`RADIANS`.

The pinned 504 files / 15,173 queries completed with zero parse or execution
failures and zero regressions against `source270`: **26 passed, 697 isolated
passes (+68), 6,222 admission rejections (-68), 8,208 adapter blocks, 9 oracle
error-policy differences, 3 oracle numeric-policy differences and 8 oracle
order-policy differences**. Local report SHA-256 is
`0caa5e61579218ec89435b11edf9949327e048b24dd3a2483e605210cd7f8fec`.

### Working-tree string, hex, factorial, and Spark profile checkpoint (source273)

On top of `source271`, the working tree adds 11 scalar functions: `LEFT`,
`RIGHT` (negative-length drop from end/start), `STARTS_WITH`, `ENDS_WITH`,
`CONTAINS`, `ASCII`, `REPLACE` (empty needle returns input unchanged, matching
PostgreSQL/DataFusion), `TRANSLATE`, `INITCAP`, `TO_HEX` (two's-complement
lowercase `u64` hex), and `FACTORIAL` (`0..=20`). One `spark/math/factorial.slt`
case (`line 65`, `SELECT factorial(5::BIGINT)`) expecting Spark's `BIGINT`
rejection under an unreplayed Spark session is narrowly classified as
`required_session_profile_unreplayed` (`adapter_blocked`).

The pinned 504 files / 15,173 queries completed with zero parse or execution
failures and zero regressions against `source271`: **27 passed (+1), 752
isolated passes (+55), 6,166 admission rejections (-56), 8,208 adapter blocks,
9 oracle error-policy differences, 3 oracle numeric-policy differences and 8
oracle order-policy differences**. Local report SHA-256 is
`f9033b0a43b09e48860eb2b92e25ffddfe962c379fa5641fc50ccf78bedfac50`.

### Working-tree streaming DATE_PART and DATE_BIN (source274)

On top of `source273`, the working tree adds:

- `DATE_PART(field, ts)` aliasing the existing `EXTRACT` lowering for
  `year`/`month`/`day`/`hour`/`minute`/`second`.
- `DATE_BIN(stride, source [, origin])` as `BuiltinScalarFunctionV1::DateBinNanoseconds`
  with exact `i128` Euclidean floor division, optional `origin` (defaulting to
  Unix epoch `0`), `NULL` propagation, positive-stride checks, and fail-closed
  rejection of variable-duration calendar intervals.

The pinned 504 files / 15,173 queries completed with zero parse or execution
failures and zero regressions against `source273`: **27 passed, 752 isolated
passes, 6,166 admission rejections, 8,208 adapter blocks, 9 oracle error-policy
differences, 3 oracle numeric-policy differences and 8 oracle order-policy
differences**. Local report SHA-256 is
`a6a2b22fe88af7b29b15c34674a21fc06f899ce8cd5ff046c41f0ff53d575097`. The
remaining `date_bin` rejections in the pinned corpus use variable calendar
intervals (`months`) or `arrow_cast(..., 'Timestamp(...)')` inputs and remain
fail-closed as expected.

### Working-tree Date32 EXTRACT/DATE_PART (source275)

On top of `source274`, `EXTRACT` and `DATE_PART` now accept `Date32` directly
via `civil_from_days` (with zeroed time fields and without risking `i64`
nanosecond overflow for dates outside `1677..=2262`). Unit tests in
`expression_eval.rs` verify `Date32(-1)` (`1969-12-31`) and `Date32(0)` hour.
The pinned 504 files / 15,173 queries completed with zero parse or execution
failures and zero regressions against `source274` (**27 passed, 752 isolated
passes, 6,166 admission rejections, 8,208 adapter blocks**; SHA-256
`17f33ff521cee14f9913cb366403ffb1df38dccf7dc98cb7ae816a81713757ca`).

On the public REST API path, `public_streaming_group_by_event_time_windows_survive_recovery`
in `crates/velorix-api/src/native_dag_lifecycle_tests.rs` verifies creation,
fail-closed rejection of mismatched event-time columns, ingestion, demand query
results, and restart recovery for `GROUP BY user_id, TUMBLE(event_time, ...)`,
`TUMBLE(DESCRIPTOR(event_time), ...)`, `HOP(event_time, ...)`, and
`SESSION(event_time, ...)`.

### Working-tree Float32-preserving math and ROUND (source278)

On top of `source275`, the math scalar functions (`SQRT` through `ATANH`,
`ATAN2`, `DEGREES`, `RADIANS`) and `ROUND` accept `Float32` inputs and preserve
`Float32` return types when all float inputs are `Float32` (mixed inputs widen
to `Float64`; `POWER` remains `Float64`-returning to match DataFusion 55.1.0).

The pinned 504 files / 15,173 queries completed with zero parse or execution
failures and zero regressions against `source275`: **28 passed (+1), 765
isolated passes (+13), 6,151 admission rejections (-15), 8,209 adapter blocks
(+1), 9 oracle error-policy differences, 3 oracle numeric-policy differences
and 8 oracle order-policy differences**. Local report SHA-256 is
`7ba391d3d148ebd5bf3d0a77f8891cf7f0318c6a0729e9a4d29415a48ef8acdb`.

### Working-tree CONCAT_WS, LOG, and TO_TIMESTAMP_* (source279)

Added `CONCAT_WS`, `LOG` (1-argument base 10 and 2-argument `(base, x)` with
`Float32`-preserving inference when all inputs are `Float32`), and
`TO_TIMESTAMP_SECONDS` / `TO_TIMESTAMP_MILLIS` / `TO_TIMESTAMP_MICROS` /
`TO_TIMESTAMP_NANOS` (checked nanosecond scaling for `Int32`/`Int64`).

The pinned 504 files / 15,173 queries completed with zero parse or execution
failures and zero regressions against `source278`: **28 passed, 797 isolated
passes (+32), 6,117 admission rejections (-34), 8,211 adapter blocks (+2),
9 oracle error-policy differences, 3 oracle numeric-policy differences and
8 oracle order-policy differences**. The two newly adapter-blocked rows are
`scalar.slt:662` and `scalar.slt:729`, where Velorix admitted the query and the
oracle result wrapper rejected a non-finite `Float64`. Local report SHA-256 is
`190a656d279c523d449f818c5ff6a0b21c91067889c87a25a054732a67b38118`.

### Working-tree extended EXTRACT/DATE_PART fields (source280)

Added `quarter`, `doy`, `dow`, `millisecond`, `microsecond`, and `nanosecond`
to `EXTRACT` and `DATE_PART` (PostgreSQL/DataFusion subsecond convention where
subsecond fields include whole seconds, e.g., `12.123456780` -> `12123`,
`12123456`, `12123456780`). Verified with `velorix-core --test view_plan`
(411/411), `velorix-runtime --lib` (227/227), and the pinned 15,173-query
corpus: zero parse/execution failures and zero regressions; aggregate counts
match `source279` because `datetime/date_part.slt` remains setup-blocked on
`required_create_unsupported`. Local report SHA-256 is
`64607e964b017635099a55177c04688b91f2d4a7e598b44c92aa47af77b304f6`.

End-to-end public REST API lifecycle verification
`public_streaming_temporal_and_scalar_functions_survive_recovery` in
`crates/velorix-api/src/native_dag_lifecycle_tests.rs` passed (`1 passed; 0
failed`, 0.57s), covering `CONCAT_WS` (including nullable column skipping),
`TO_TIMESTAMP_NANOS`, `DATE_PART` (`quarter`, `dow`, `doy`, `millisecond`,
`microsecond`, `nanosecond`), `DATE_BIN`, and `LOG` (1- and 2-argument) across
relation registration, view creation, two incremental ingest batches, materialized
demand reads, and fresh `ApiState` recovery. During test authoring we caught
and fixed two issues: (1) a `FilterProjectRuntime` bug where projections
referencing zero non-key value columns (`SELECT tick_id, LOG(2.0, 8.0) ... FROM
ticks`) failed with `filter_project_input_batch` (covered by `tick_const_log`),
and (2) bare `NULL` literals in `CONCAT`/`CONCAT_WS` failing admission as
untyped `Float64` nulls (retyped to `Utf8`, keeping the default
`any(nullable)` contract to match DataFusion 55.1.0 `expr.slt:494`; covered by
`CONCAT_WS(',', tag, NULL, tick_id)`).

### Working-tree CONCAT/CONCAT_WS NULL retyping checkpoint (source282)

Retyping bare `NULL` literals inside `CONCAT`/`CONCAT_WS` to `Utf8` and
preserving the default `any(nullable)` contract matched DataFusion 55.1.0
across the full 504-file / 15,173-query corpus with zero parse/execution
failures and zero regressions against `source280`: **28 passed, 806 isolated
passes (+9), 6,107 admission rejections (-10), 8,212 adapter blocks (+1:
`spark/string/concat.slt:30`, narrowly classified as
`required_session_profile_unreplayed`), 9 oracle error-policy differences,
3 oracle numeric-policy differences and 8 oracle order-policy differences**.
Local report SHA-256 is
`07a2359b6e8c95bf934c3128b079a68f1bb8fd130db17dc4bd6a008eaa2c10b4`.

### Working-tree MAKE_DATE checkpoint (source284)

Added `MAKE_DATE(year, month, day)` accepting all 8 signed/unsigned integer
widths and returning `Date32` using Howard Hinnant's proleptic Gregorian
`days_from_civil` formula, with exact month/day/leap-year validation, `NULL`
propagation, and `i32` bounds checking (supporting extended proleptic years
such as `make_date(10001, 1, 27)` -> `+10001-01-27`).

The pinned 504 files / 15,173 queries completed with zero parse or execution
failures and zero regressions against `source282`: **28 passed, 817 isolated
passes (+11), 6,096 admission rejections (-11), 8,212 adapter blocks, 9 oracle
error-policy differences, 3 oracle numeric-policy differences and 8 oracle
order-policy differences**. Verified with `velorix-core --test view_plan`
(411/411), `velorix-runtime --lib` (227/227), `clippy -p velorix-core -p
velorix-runtime --all-targets -- -D warnings`, and `cargo fmt --check`. Local
report SHA-256 is
`97a83c2ae676e7080e3221517a269fae58d10ef1fd01e9487fdc613ff5d7ec7a`.

### Working-tree DATE_TRUNC extended units (source285)

Added `week` (ISO Monday-start week), `month`, `quarter`, and `year` units to
`DATE_TRUNC` reusing a shared `days_from_civil` helper with `MAKE_DATE`.
Verified with `velorix-core --test view_plan` (411/411), `velorix-runtime
--lib` (227/227), `clippy -p velorix-core -p velorix-runtime --all-targets --
-D warnings`, `cargo fmt --check`, and the pinned 504-file / 15,173-query
corpus: zero parse/execution failures and zero regressions; aggregate counts
match `source284` (**28 passed, 817 isolated passes, 6,096 admission
rejections, 8,212 adapter blocks, 9 oracle error-policy differences, 3 oracle
numeric-policy differences, 8 oracle order-policy differences**). Local report
SHA-256 is
`88db24668af2b8770eeb3ede34596dba405a85a3b781cefda710abf457a4acd5`.

### Working-tree EXTRACT/DATE_PART EPOCH and Date32 DATE_TRUNC checkpoint (source287)

Extended `DATE_TRUNC` to accept `Date32` inputs and wired `EXTRACT(EPOCH FROM ...)`
and `DATE_PART('epoch', ...)` to the existing `BuiltinScalarFunctionV1::EpochSeconds`
scalar function (accepting `TimestampNanosecond`, `Date32`, and `NULL`). Verified with
`velorix-core --test view_plan` (411/411), `velorix-runtime --lib` (228/228, including
the new `epoch_seconds_supports_timestamp_date32_and_null` unit test),
`velorix-runtime --test materialized_view_runtime` (286/286),
`clippy -p velorix-core -p velorix-runtime --all-targets -- -D warnings`, and
`cargo fmt --check`.

Note on the full-corpus run `source287-inventory.jsonl`: run with
`RUST_MIN_STACK=33554432` (required in debug mode to avoid stack overflow at
`imdb.slt:3454`) and **without** `VELORIX_SLT_FIXTURE_ROOT`. Aggregate counts:
**23 passed, 767 isolated passes, 5,655 admission rejections, 8,710 adapter
blocks, 9 oracle error-policy differences, 1 oracle numeric-policy difference,
8 oracle order-policy differences** (`0` failures). Every single delta vs
`source285` (498 rows: 440 `admission_rejected`, 50 `isolated_pass`, 5 `passed`,
2 `oracle_numeric_policy_difference`, 1 `expected_error_adapter`) was caused
solely by `fixture root not configured`; zero regressions occurred. Local report
SHA-256 is
`45c9ce335172594feea7fe15362cd9858676331687b5d26d3cf9122af989ed42`.

### Working-tree arrow_cast exact-type checkpoint (source288)

Added `arrow_cast(expr, 'Utf8' | 'Int64' | 'Float64')` in
`crates/velorix-core/src/view_plan/mod.rs`, delegating directly to the existing
`Expr::Cast` lowering path (`DataType::Varchar(None)`, `DataType::BigInt(None)`,
`DataType::DoublePrecision`) and failing closed on every other target type,
non-literal type argument, or invalid arity. Added
`arrow_cast_admits_exact_supported_types_and_fails_closed_otherwise` in
`crates/velorix-core/tests/view_plan.rs`.

The pinned 504-file / 15,173-query corpus (`RUST_MIN_STACK=33554432` and
`VELORIX_SLT_FIXTURE_ROOT=target/datafusion-slt-55.1.0/fixtures`) completed with
zero failures and zero regressions against `source285`: **28 passed, 841
isolated passes (+24), 6,072 admission rejections (-24), 8,212 adapter blocks,
9 oracle error-policy differences, 3 oracle numeric-policy differences, and 8
oracle order-policy differences** (18 in `datetime/timestamps.slt`, 5 in
`scalar.slt`, and 1 in `floor_preimage.slt`). Verified with `cargo fmt --check`,
`velorix-core --test view_plan` (`arrow_cast` test + 411/411 prior),
`velorix-runtime --lib` (228/228), `velorix-runtime --test
materialized_view_runtime` (286/286), `velorix-runtime --test
datafusion_slt_inventory` (213/213; 10 ignored), and `clippy -p velorix-core
--all-targets -- -D warnings`. Local report SHA-256 is
`b7509aee206f729367ede6efc32c7f345add7c80b6a8463f902d0408e72909b6`.

### Working-tree TO_DATE checkpoint (source289)

Added `BuiltinScalarFunctionV1::ToDate` (`TO_DATE(x)`) accepting all 8
signed/unsigned integer widths, `Float32`, `Float64`, `Utf8` (`YYYY-MM-DD` and
8-digit `YYYYMMDD`), and `NULL`, returning `Date32` via a shared `date_from_ymd`
helper with `MAKE_DATE` (strict calendar/leap-year validation and `i32` bounds
checking). Added `to_date_supports_integers_floats_utf8_and_null` in
`crates/velorix-runtime/src/materialized_view_runtime/expression_eval.rs`.

The pinned 504-file / 15,173-query corpus (`RUST_MIN_STACK=33554432` and
`VELORIX_SLT_FIXTURE_ROOT=target/datafusion-slt-55.1.0/fixtures`) completed with
zero failures and zero regressions against `source288`: **28 passed, 845
isolated passes (+4), 6,068 admission rejections (-4), 8,212 adapter blocks, 9
oracle error-policy differences, 3 oracle numeric-policy differences, and 8
oracle order-policy differences** (all 4 in `datetime/dates.slt`). Verified with
`cargo fmt --check`, `velorix-core --test view_plan` (412/412),
`velorix-runtime --lib` (229/229), and `clippy -p velorix-core -p
`velorix-runtime --all-targets -- -D warnings`. Local report SHA-256 is
`88c54ed599c4d7d9cdf9b7d2aa1e0baec938386f10243aa15b6239f19a9554aa`.

### Working-tree DATE_TRUNC subsecond units checkpoint

Added `DateTruncMillisecond` (`millisecond`) and `DateTruncMicrosecond`
(`microsecond`) to `BuiltinScalarFunctionV1`, `view_plan/mod.rs`, and
`expression_eval.rs`. Added
`date_trunc_millisecond_and_microsecond_truncate_subseconds` in
`expression_eval.rs`. Verified with `cargo fmt --check`, `clippy -p velorix-core
-p velorix-runtime --all-targets -- -D warnings`, `velorix-core --test
view_plan` (412/412), and `velorix-runtime --lib` (230/230). Full 15,173-query
corpus re-run for this delta is queued for the next batch.

Expanded `public_streaming_temporal_and_scalar_functions_survive_recovery` in
`crates/velorix-api/src/native_dag_lifecycle_tests.rs` to cover 10 materialized
views end-to-end (adding `tick_epoch`, `tick_date_trunc_subsec`,
`tick_arrow_cast`, and `tick_to_date`) across registration, two incremental
ingests, materialized reads, and fresh `ApiState` recovery. Verified with
`cargo fmt --check`, `cargo test -p velorix-api --lib
public_streaming_temporal_and_scalar_functions_survive_recovery` (1/1), and
`cargo clippy -p velorix-api --all-targets -- -D warnings`.

### Working-tree quoted EXTRACT and source290 corpus checkpoint

Unified single-quoted `EXTRACT('...' FROM ...)` (`DateTimeField::Custom`) and
`DATE_PART` field lookup behind `extract_field_by_name` in
`crates/velorix-core/src/view_plan/mod.rs` and added
`extract_accepts_quoted_supported_field_names_and_rejects_unknown` in
`crates/velorix-core/tests/view_plan.rs`. Verified with `cargo fmt --check`,
`velorix-core --test view_plan` (413/413), `clippy -p velorix-core
--all-targets -- -D warnings`, and the pinned 504-file / 15,173-query corpus
(`source290-inventory.jsonl`, `RUST_MIN_STACK=33554432` and
`VELORIX_SLT_FIXTURE_ROOT=target/datafusion-slt-55.1.0/fixtures`): zero failures
and zero regressions; aggregate counts match `source289` (**28 passed, 845
isolated passes, 6,068 admission rejections, 8,212 adapter blocks, 9 oracle
error-policy differences, 3 oracle numeric-policy differences, and 8 oracle
order-policy differences**). Local report SHA-256 is
`2afe88a43a2f1e633c93c582391dce14519784f2d00a17ecf6c4e6602e22d3b7`.

### Working-tree TO_TIMESTAMP(Utf8) checkpoint (source291 — 1 type mismatch surfaced)

Added `Utf8` input support to `BuiltinScalarFunctionV1::TimestampFromEpochSeconds`
(`TO_TIMESTAMP(text)`) via a zero-dependency RFC 3339 / ISO 8601 parser
(`parse_to_timestamp_utf8`, reusing `date_from_ymd`) in
`crates/velorix-runtime/src/materialized_view_runtime/expression_eval.rs`. Added
`to_timestamp_utf8_parses_rfc3339_offsets_and_subseconds`. Verified with
`cargo fmt --check`, `clippy -p velorix-core -p velorix-runtime --all-targets
-- -D warnings`, `velorix-core --test view_plan` (413/413), and
`velorix-runtime --lib` (231/231).

In the pinned 504-file / 15,173-query corpus (`source291-inventory.jsonl`,
`RUST_MIN_STACK=33554432` and
`VELORIX_SLT_FIXTURE_ROOT=target/datafusion-slt-55.1.0/fixtures`): **28 passed,
853 isolated passes (+8 in `to_timestamp_timezone.slt`), 6,033 admission
rejections (-35), 8,238 adapter blocks (+26), 9 oracle error-policy differences,
3 oracle numeric-policy differences, 8 oracle order-policy differences, and 1
failure**. The single failure is a genuine DataFusion 55.1.0 return-type and
nullability mismatch: `datetime/date_part.slt:441` (`SELECT date_part('minute',
to_timestamp('2020-09-08T12:12:00+00:00'))`) expects `Int32 nullable=true`,
whereas Velorix currently emits `Int64 nullable=false` for all `Extract*`
integer fields. Local report SHA-256 is
`0f30e6f01e2f54d5d3fa9d42ab8359eb926f7854ae46395585f979dabbda4d13`.

### Working-tree Extract Int32/Int64 parity checkpoint (source292)

Aligned `ExtractYear` through `ExtractMicrosecond` to return `Int32`
(nullable), keeping `ExtractNanosecond` as `Int64` (nullable), matching
DataFusion 55.1.0 (`datetime/date_part.slt:446-477`). Updated the existing
`Extract*` test expectations in `crates/velorix-core/tests/view_plan.rs`,
`crates/velorix-runtime/src/materialized_view_runtime/expression_eval.rs`, and
`crates/velorix-runtime/tests/materialized_view_runtime.rs` (`event_year`,
`event_month`, `event_hour`, `event_second`).

The pinned 504-file / 15,173-query corpus (`source292-inventory.jsonl`,
`RUST_MIN_STACK=33554432` and
`VELORIX_SLT_FIXTURE_ROOT=target/datafusion-slt-55.1.0/fixtures`) completed with
zero failures and zero regressions against `source290`: **28 passed, 854
isolated passes (+9 vs `source290`, including `datetime/date_part.slt:441` and
8 in `to_timestamp_timezone.slt`), 6,033 admission rejections (-35), 8,238
adapter blocks (+26), 9 oracle error-policy differences, 3 oracle
numeric-policy differences, and 8 oracle order-policy differences**. Verified
with `cargo fmt --check`, `clippy -p velorix-core -p velorix-runtime
--all-targets -- -D warnings`, `velorix-core --test view_plan` (413/413),
`velorix-runtime --lib` (231/231), and `velorix-runtime --test
materialized_view_runtime` (286/286). Local report SHA-256 is
`da3eb507c9ccbddad6dc38f5e494a4937a949b1ce74e3ef3f9ad295dc19fb7e4`.

### Working-tree naive TIMESTAMP/DATE TypedString checkpoint (source294)

Added `Expr::TypedString` lowering for naive `TIMESTAMP '...'` (via
`TimestampFromEpochSeconds`) and `DATE '...'` (via `ToDate`) in
`crates/velorix-core/src/view_plan/mod.rs`, while failing closed on
`TIMESTAMPTZ` (no timezone-aware timestamp type yet), `TIME`, and
`DATE + INTERVAL`. Fixed `DateTimeField::Custom` quote handling in
`Expr::Extract` so double-quoted `"'''year'''"` and `"'year'"` are properly
rejected while single-quoted `'year'` succeeds. Added
`typed_string_literals_admit_date_and_timestamp_and_reject_others` in
`crates/velorix-core/tests/view_plan.rs`.

The pinned 504-file / 15,173-query corpus (`source294-inventory.jsonl`,
`RUST_MIN_STACK=33554432` and
`VELORIX_SLT_FIXTURE_ROOT=target/datafusion-slt-55.1.0/fixtures`) completed with
zero failures and zero regressions against `source292`: **28 passed, 885
isolated passes (+31 vs `source292`: 27 in `datetime/timestamps.slt`, 4 in
`datetime/date_part.slt`; +68 vs `source285`), 5,997 admission rejections (-36
vs `source292`, -99 vs `source285`), 8,243 adapter blocks (+5), 9 oracle
error-policy differences, 3 oracle numeric-policy differences, and 8 oracle
order-policy differences**. Verified with `cargo fmt --check`, `clippy -p
velorix-core --all-targets -- -D warnings`, and `velorix-core --test view_plan`
(414/414). Local report SHA-256 is
`2a8964414d289597a36d77d443dd8498fc54a2678da7c7403287abd0beea1dbc`.

### Working-tree CAST(Utf8 AS TIMESTAMP) checkpoint (source295)

Routed `CAST(Utf8 AS TIMESTAMP)` and `'...'::timestamp` to
`BuiltinScalarFunctionV1::TimestampFromEpochSeconds` (`parse_to_timestamp_utf8`)
in `crates/velorix-core/src/view_plan/mod.rs`, keeping
`TimestampToMicrosecondPrecision` for timestamp inputs. Extended
`typed_string_literals_admit_date_and_timestamp_and_reject_others` in
`crates/velorix-core/tests/view_plan.rs`.

The pinned 504-file / 15,173-query corpus (`source295-inventory.jsonl`,
`RUST_MIN_STACK=33554432` and
`VELORIX_SLT_FIXTURE_ROOT=target/datafusion-slt-55.1.0/fixtures`) completed with
zero failures and zero regressions against `source294`: **29 passed (+1:
`datetime/arith_timestamp_interval.slt:5`), 900 isolated passes (+15 vs
`source294`: 10 in `spark/datetime/date_trunc.slt`, 2 in
`datetime/interval.slt`, 1 each in `datetime/arith_timestamp_interval.slt`,
`datetime/timestamps.slt`, `pg_compat/pg_compat_types.slt`; +83 vs `source285`),
5,976 admission rejections (-21 vs `source294`, -120 vs `source285`), 8,248
adapter blocks (+5), 9 oracle error-policy differences, 3 oracle
numeric-policy differences, and 8 oracle order-policy differences**. Verified
with `cargo fmt --check`, `clippy -p velorix-core --all-targets -- -D
warnings`, and `velorix-core --test view_plan` (414/414). Local report SHA-256
is `4d6348fe583d4ed8010f3320183ea9ac442cfc598a66ad719a4a69722994dee0`.

### Working-tree DATE_BIN string interval and Utf8 timestamp checkpoint (source296)

Added fixed-duration string interval parsing (`parse_fixed_interval_str`:
nanosecond/microsecond/millisecond/second/minute/hour/day/week, failing closed
on calendar units like month/year) and `Utf8` timestamp wrapping (via
`TimestampFromEpochSeconds`) for `DATE_BIN` in
`crates/velorix-core/src/view_plan/mod.rs`. Extended
`typed_string_literals_admit_date_and_timestamp_and_reject_others` in
`crates/velorix-core/tests/view_plan.rs`.

The pinned 504-file / 15,173-query corpus (`source296-inventory.jsonl`,
`RUST_MIN_STACK=33554432` and
`VELORIX_SLT_FIXTURE_ROOT=target/datafusion-slt-55.1.0/fixtures`) completed with
zero failures and zero regressions against `source295`: **29 passed (+1 vs
`source285`), 904 isolated passes (+4 vs `source295`: `datetime/timestamps.slt:
946, 952, 958, 1341`; +87 vs `source285`), 5,972 admission rejections (-4 vs
`source295`, -124 vs `source285`), 8,248 adapter blocks, 9 oracle error-policy
differences, 3 oracle numeric-policy differences, and 8 oracle order-policy
differences**. Verified with `cargo fmt --check`, `clippy -p velorix-core
--all-targets -- -D warnings`, and `velorix-core --test view_plan` (414/414).
Local report SHA-256 is
`4b42946c00708643312a2c32e8cf681f7e41ecc9f943310ecbabcd0d4b8b3e6e`.

Expanded `public_streaming_temporal_and_scalar_functions_survive_recovery` in
`crates/velorix-api/src/native_dag_lifecycle_tests.rs` to 13 materialized views
(adding `tick_typed_string_ts`, `tick_cast_utf8_ts`, and `tick_date_bin_str`).
Verified with `cargo fmt --check`, `cargo test -p velorix-api --lib
public_streaming_temporal_and_scalar_functions_survive_recovery` (1/1, 2.02s),
and `cargo clippy --workspace --all-targets -- -D warnings` (all 9 crates).

### Working-tree ISO EXTRACT fields checkpoint

Added `ExtractIsoDayOfWeek` (`isodow`: Monday=1..Sunday=7), `ExtractWeek`
(`week`: ISO-8601 week 1..53), and `ExtractIsoYear` (`isoyear`: ISO
week-numbering year) returning `Int32` (nullable) across `typed_expr.rs`,
`view_plan/mod.rs`, and `expression_eval.rs`, reusing `civil_from_days` and
`days_from_civil`. Added assertions for `2020-09-08T12:00:12.123456780Z`
(`isodow=2`, `week=37`, `isoyear=2020`) in `expression_eval.rs`. Verified with
`cargo fmt --check`, `clippy -p velorix-core -p velorix-runtime --all-targets
-- -D warnings`, `velorix-core --test view_plan` (414/414), and
`velorix-runtime --lib` (231/231).

The pinned 504-file / 15,173-query corpus (`source297-inventory.jsonl`,
`RUST_MIN_STACK=33554432` and
`VELORIX_SLT_FIXTURE_ROOT=target/datafusion-slt-55.1.0/fixtures`) completed with
zero failures and zero regressions against `source296`: **29 passed, 904
isolated passes, 5,966 admission rejections (-6 vs `source296`, -130 vs
`source285`), 8,254 adapter blocks (+6, all `EXTRACT` ISO fields moving past
Velorix admission to DataFusion's `ExprPlanner` limit), 9 oracle error-policy
differences, 3 oracle numeric-policy differences, and 8 oracle order-policy
differences**. Local report SHA-256 is
`50a670e8ef4a24a8d27c79ec1d568df656870d3cd22e22ad0495c1b735f31608`.

### Working-tree transitive CTAS scoping and `||` NULL propagation checkpoint (`source300`–`source302`)

Wired `table_backed_ctas_runtime` in `crates/velorix-runtime/tests/datafusion_slt_adapter.rs`
with a valid `prefix_blocks` dummy query (`query I` / `SELECT 1`), and expanded
transitive `CREATE TABLE ... AS SELECT` source dependencies in `relation_scope`
(`crates/velorix-runtime/tests/datafusion_slt_inventory.rs`). The `source300`
run (`30ff81c8c99e1c8aaeb16cf1477d295d9a3274134e270478988eaf3350abd6b7`) matched
`source297` exactly because `relation_scope` did not yet include base tables of
CTAS `SELECT` setup. After adding transitive CTAS dependency expansion,
`source301` (`54a642bf98076057f68daa7b09a15bd27b785770a3ef6ccf534e580adbb077d2`)
eliminated all 633 `generic DAG source must match exactly one registered
relation` adapter blocks and moved `isolated_pass` from 904 to 918, while
exposing 20 failures in `string/string.slt`: 3 genuine `||` NULL-propagation
bugs (lowered to `CONCAT`, which ignores NULLs) and 17 exact bag matches whose
embedded spaces bypassed whitespace column splitting in
`official_rowsort_matches_as_a_bag`.

Appended `BuiltinScalarFunctionV1::StringConcat` (strict NULL propagation) for
`BinaryOperator::StringConcat` (`||`) across `typed_expr.rs`, `view_plan/mod.rs`,
and `expression_eval.rs` (keeping `CONCAT(...)` ignoring NULLs), added
`string_concat_propagates_null_while_concat_ignores_null`, and added an exact
trimmed line-multiset fallback for embedded-space `RowSort` text rows in
`official_rowsort_matches_as_a_bag`.

The pinned 504-file / 15,173-query corpus (`source302-inventory.jsonl`,
`RUST_MIN_STACK=33554432` and
`VELORIX_SLT_FIXTURE_ROOT=target/datafusion-slt-55.1.0/fixtures`) completed with
zero failures and passed the exact CI `jq` gate: **29 passed, 938 isolated
passes (+34 vs `source297`/`source300`, +121 vs `source285`), 6,016 admission
rejections (+50 vs `source300`, unmasking previously blocked engine rejections),
8,170 adapter blocks (-84 vs `source300`), 9 oracle error-policy differences,
3 oracle numeric-policy differences, and 8 oracle order-policy differences**.
Local report SHA-256 is
`dc9236cb7d32f6c370092bd372dd65080435068baae3942406656809bed21aa9`. Verified
with `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D
warnings`, `velorix-core --lib` (144/144; 1 ignored), `velorix-core --test
view_plan` (414/414), `velorix-runtime --lib` (232/232), `velorix-runtime --test
materialized_view_runtime` (286/286), and `velorix-runtime --test
datafusion_slt_inventory` (215/215; 10 ignored before the bag-comparator edit;
`source302` ran the updated inventory binary).

### Working-tree `arrow_cast` `Date32`/`Timestamp(ns)` and `DATE_TRUNC` overflow checkpoint (`source303`–`source304`)

Added `CAST(... AS DATE)` (`DataType::Date` -> `BuiltinScalarFunctionV1::ToDate`
or `Date32` identity), `arrow_cast(..., 'Date32')`, and
`arrow_cast(..., 'Timestamp(ns)' | 'Timestamp(Nanosecond, None)')` (strictly
for `Utf8` or `TimestampNanosecond` inputs, failing closed otherwise so
nanoseconds are never silently truncated) in
`crates/velorix-core/src/view_plan/mod.rs`. Extended
`arrow_cast_admits_exact_supported_types_and_fails_closed_otherwise` in
`crates/velorix-core/tests/view_plan.rs`.

The `source303` corpus run
(`0be00843a3c2dd3f6dac8f4de8a4d79735cdcc260709910a674e5daa98510658`) uncovered a
real `i64` nanosecond multiplication overflow panic in `DateTruncYear`
(`crates/velorix-runtime/src/materialized_view_runtime/expression_eval.rs:2380`)
on `datetime/timestamps.slt:5468`. Replaced unchecked multiplication in
`DateTruncWeek`, `DateTruncMonth`, `DateTruncQuarter`, and `DateTruncYear` with
`checked_mul` returning `ExpressionEvaluationError::Failed`, and added
`date_trunc_calendar_units_return_error_on_i64_nanos_overflow`.

The pinned 504-file / 15,173-query corpus (`source304-inventory.jsonl`,
`RUST_MIN_STACK=33554432` and
`VELORIX_SLT_FIXTURE_ROOT=target/datafusion-slt-55.1.0/fixtures`) completed with
zero failures and passed the exact CI `jq` gate: **30 passed (+1 vs `source302`,
+2 vs `source285`), 949 isolated passes (+11 vs `source302`, +132 vs
`source285`), 6,000 admission rejections (-16 vs `source302`, -96 vs
`source285`), 8,174 adapter blocks (+4 vs `source302`, -38 vs `source285`), 9
oracle error-policy differences, 3 oracle numeric-policy differences, and 8
oracle order-policy differences**. Local report SHA-256 is
`5383af50b8317796de29d173a463b5559c161b845614ecfa9a7f43b5135ebc34`.

Expanded `public_streaming_temporal_and_scalar_functions_survive_recovery` in
`crates/velorix-api/src/native_dag_lifecycle_tests.rs` to 16 materialized views
(adding `tick_string_concat` verifying `||` NULL propagation vs `CONCAT` NULL
ignoring on a NULL `tag` row, `tick_cast_date` verifying `CAST(... AS DATE)` and
`arrow_cast(..., 'Date32')`, and `tick_arrow_cast_ts_ns` verifying
`arrow_cast(..., 'Timestamp(ns)')` and `Timestamp(Nanosecond, None)`). Verified
with `cargo fmt --check`, `cargo test -p velorix-api --lib
public_streaming_temporal_and_scalar_functions_survive_recovery` (1/1, 2.78s),
and `cargo clippy -p velorix-api --all-targets -- -D warnings`.

### Current query-level support registry

- [sql-support-registry-v1.jsonl](../../crates/velorix-runtime/tests/fixtures/sql-support-registry-v1.jsonl)
  fixes the current generated test inventory at **249 rows**: 214 SQL
  combination cases and 35 window/DAG cases. Each row records a stable case
  ID, generator origin, exact SQL and SHA-256, feature family, expected and
  observed outcome, support status, and separate admission/runtime/API/restart/
  late-data evidence references.
- Historical 56E matrix, rerun in `target/runtime56S.log`: **214/214** combinations (30 filter/projection, 144 aggregate,
  20 inner join, 20 left join). The **35** window/DAG cases comprise **34
  bounded passes** (8 fixed windows, 13 `ROW_NUMBER`, 12 two-stage chains,
  1 three-stage chain) and one expected zero-interval rejection. No probes
  remain. The ranking matrix varies partition, direction and predicate plus
  one named window; it does **not** test `RANK` or `DENSE_RANK`.
- Each two-stage case admits the original customer SUM and regional join/SUM
  separately. The runner checks materialized results at each frontier,
  including restart, against staged DataFusion SQL and cross-checks the final
  bag against an independent base-table join. The three-stage case adds a
  regional COUNT. This is not arbitrary DAG or HTTP DDL coverage.
- The two generated test functions load this registry and require an exact
  match for every case ID, family, SQL, SQL hash, expectation, observation and
  status. Extra or missing rows fail the tests.
- Capture stdout and stderr together from a single run of
  `tests::sql_registry_api_tests::registry_sql_combinations_public_lifecycle`
  with `--exact --nocapture --color never`. The local `target/registryApiDg.log`
  records **214/214 SQL combinations** passing in one test. Each case checks
  public API registration, view creation, ingest and query, late rows behind
  the watermark, a correction and duplicate retry, checkpoint recovery, and
  further ingest. **Restart** means a fresh app restores from the same
  in-memory stores, not a process or OS restart.
- Capture the second API log with the same options for
  `tests::sql_registry_api_tests::registry_sql_windows_public_lifecycle`.
  The 13 ranking cases require experimental admission. The 13 chains register
  each original SELECT separately; the consumer joins a registered relation
  with an actual published output. No intermediate test table is substituted.
- Regenerate the snapshot from four complete passing logs with
  `scripts/generate-sql-support-registry.sh <sql-combination-log> <window-log>
  <combination-lifecycle-log> <window-lifecycle-log>
  crates/velorix-runtime/tests/fixtures/sql-support-registry-v1.jsonl`.
  The generator validates ordered markers against each SQL digest and
  rejects incomplete runs or unexpected outcomes. It requires 214 + 34
  `API_REGISTRY_OK` cases with API, restart and late-data evidence. Only
  `sql_window.032` requires `API_REGISTRY_REJECTED` and API evidence alone:
  admission correctly rejects a zero interval; no runtime success is implied.

### Historical bounded anonymous-derived evidence — source146 native / source148 API

- The bounded one-source typed projection/filter and single-input aggregate
  paths now accept an anonymous derived SELECT without exposing inner relation
  qualifiers. Duplicate intermediate names, wrong output schema and unsupported
  clauses fail closed; anonymous aggregate ORDER BY and UNION-to-aggregate are
  not supported by that addition. At that snapshot a common NativeOperatorGraph
  foundation existed, but the public general SQL DAG factory was unconnected/unverified.
- Source145 full Core planner: **390 passed** (0.82s). Source146's only change
  was a two-line projection-fixture output-key correction; Core production was
  unchanged. Source146 Core library **139 passed / 1 benchmark ignored** (1.61s),
  runtime library **113 passed** (0.86s), full materialized runtime **273 passed**
  (2.86s), fmt and all-target Clippy `-D warnings` passed (1m02s).
- Native named projection/filter and grouped aggregate cases verify Arrow
  checkpoint restore, duplicate epochs, signed retraction and subsequent append;
  the hidden-qualifier negative also passes. These are not event-time tests.
- Source147 exact default-policy HTTP test: **1 passed** (0.24s), covering two
  query shapes with JSON/Arrow values/names, hidden-weight exclusion, projection
  and singleton-SUM keyless schemas, duplicate ingest, same-InMemory-store/Meta
  fresh ApiState restore with exact checkpoint GET, and append. Source148 adds
  exact JSON/Arrow type/nullability assertions; its FULL API suite passed **507 /
  0 failed / 4 ignored**, including the expanded named case, in **90.36s serial
  with one test thread**. fmt and workspace all-target Clippy `-D warnings` passed
  (14.18s); all 91 source hashes matched before/after. Earlier native Core/runtime
  code/tests are hash-identical, not newly executed at148. The serial suite time
  is not an HTTP benchmark or comparable to earlier parallel-suite timings. No
  OS/Rhiza/S3 restart, CPU/RSS/product-performance or full-corpus qualification.
- Preserve all earlier failures in ignored STATUS, including source144 Core
  and runtime REDs and source145's projection fixture creation failure. All
  twelve requirements remain open; public generic DAG completion is not claimed.

### Earlier test-adapter evidence — source142

- Inventory unit tests: 154 passed / 6 ignored in 0.93s. Four NULL-order
  provenance tests passed after source140's one pass / three failures; an
  intervening source141 compile error was corrected. Native source-free CTAS
  SELECT fixture preparation now compares schema and typed rows with the
  independently executed original DataFusion CTAS, including NULL, text,
  duplicates and empty-result controls. It is test-adapter functionality,
  not product SQL CTAS syntax support.
- The three-original-occurrence partial harness passed once, but its SQL
  results were zero successes, one admission rejection and two adapter blocks.
  The UNION CTAS prepared before rejection of the unaliased derived
  COUNT-over-UNION query; the two aggregate VALUES-wrapper setups remained
  blocked. The report has qualification false: 142 queries seen, three
  selected, 139 omitted and 1,946 unscanned raw records. Frozen bytes and
  hashes, include rejection and a semantic-prefix cutoff do not bound the
  whole-root parse or prove stack safety. No full 15,173-query rerun or
  projected pass count follows from this partial run.
- Source139 and source143 fmt and workspace all-target Clippy are earlier-snapshot
  evidence; source142's pending labels below are historical. All twelve
  requirements remain open.

### Historical bounded source-free DAG evidence — source133

- Source138 proof-cache focused unit: 1 passed after source137's v1 budget
  hook regression failed. This checks hit/miss hooks, not cumulative legacy
  HTTP policy end to end. One same-process Floci S3 cache OFF/ON test passed
  with Arrow wire and saved-state validation. In its three-row, two-view
  fixture, initial GETs were 47/20, same-state reuse 17/0 and first query
  after cold `ApiState` construction 17/0; reuse PUTs were zero in both
  modes. Each constructor included 57 GET, 76 PUT, 19 LIST and 19
  delete-stream calls. Configured cache was 1 MiB memory / 8 MiB disk;
  close, reopen and cleanup passed, while per-tier hits and physical disk
  allocation were not measured. This single pair does not prove a release
  performance gate, network HTTP benchmark, OS restart, Rhiza or provider
  parity. Source139 fmt and workspace all-target Clippy subsequently passed
  on those earlier snapshots; no new full API or corpus result is implied.
- Metadata-only declarations do not execute a view. On demand, an admitted
  Constant leaf uses a `NoInputCut`; a published-input consumer bootstraps
  and completes at its own cut. A validated new scope can reuse a complete
  proof. The focused source130 new-scope test passed, including an API-only
  cold `ApiState` read, unchanged owner/checkpoint and page-token binding.
  This does not establish every scope or negative proof.
- Source130 full API: 502 passed / 2 ignored; fmt and workspace all-target
  Clippy passed. Source133 full API: 503 passed / 3 ignored; the counter unit
  and one Floci S3 DAG component test each passed. The latter checked Arrow
  wire output and stored Arrow readback, with Foyer off; cold-constructor
  probes are included in its counts. Metadata is in memory and the cold
  `ApiState` is in the same process: OS restart and Rhiza remain unverified.
  Source134's single same-process cache OFF/ON S3 fixture pair passed with
  cache close, reopen and cleanup; disk hits and actual allocation were not
  measured. Two focused incomplete/unbound-cut and generation-token negative
  tests also passed. These observations do not establish all negative proofs,
  provider parity, OS restart, Rhiza, HTTP benchmarking or a 10% performance
  release gate.
- Source133's SQL-combination suite passed 12 test functions in 11.60s. One generated
  function asserts 214 native-versus-DataFusion cases: 30 filter/projection,
  144 aggregation, 20 inner join and 20 left join; all expect successful
  admission. Its log explicitly reports 214 passed, zero unsupported, zero
  schema mismatches and zero expectation or execution failures. The other 11
  test functions are separate, not the source of the 214 count.

### Historical bounded public Constant evidence — source120

- Manifest SHA-256:
  `a039b0cfca380cb59ae678145f1dc1c0543b8d56759e66087671e3549541b895`.
  Five focused Constant tests **passed / 0 failed / 0 ignored** (0.54s),
  including metadata-only declaration, first JSON/Arrow demand, typed NULLs,
  duplicate/empty output, reuse, API-only cold read with another owner and no
  local compute/factory create, unchanged pointer/owner, missing/corrupt payload
  rejection, foreign-owner/actual owner-loss fencing and budget guards.
- The full API regression passed **495 tests / 2 ignored** (17.87s), with
  posthash checks passed. fmt and workspace all-target Clippy `-D warnings`
  passed (20.41s). Runtime library **113 passed** (0.50s) and materialized
  integration **270 passed** (0.76s); final posthash checks passed.
- At that snapshot, standalone source-free Constant `SELECT`/`VALUES` was
  publicly admitted within the validated grammar and its use as a derived-view
  input was rejected. Those tests used in-memory metadata and object storage
  and a fresh `ApiState` in the same process.
- Source113 is historical. The latest completed corpus is source247 above;
  its one retained policy difference is the approved exact-percentile exception.
  The 11,232 adapter blocks and 3,565 admission rejections remain coverage gaps,
  so neither a whole-SQL nor a full-compatibility claim follows.
- Source116 inventory **144 passed / 5 ignored**, but its official-corpus run
  aborted with stack overflow/SIGABRT134, no summary and incomplete JSONL.
  Prefix counts are not full totals and the interruption remains unresolved.
  The separate admitted deep-expression evaluator-stack failure remains open.
  No whole-SQL/runtime-complete, CI-ready, actual-storage recovery or performance
  completion claim. All twelve requirements below remain open. Detailed
  snapshot history and prior failures remain in ignored STATUS.

### Historical verification — source69

- Source69 manifest SHA-256 is
  `2f88a65bc26df6a5c0252741520e9d7efec4c6c8299b8ba0669e1adf6a556c8d`.
  Inventory: 135 passed / 5 ignored; workspace all-target Clippy passed.
  Source69 did not change native production code. The previous source65 core
  result was 113 passed / 1 benchmark ignored; source67 recorded runtime 106,
  materialized integration 269, own SQL 214 cases, API 489 / 1 benchmark
  ignored, planner 387 and 13 window test functions including rejections.
  These are bounded earlier-snapshot results, not a general compatibility or
  production performance claim.
- The source69 original 55.1.0 corpus ran 504 files / 15,173 queries in
  57.30 seconds: 3 faithful, 100 isolated, 641 admission rejected, 14,424
  adapter blocked and 5 failed; zero parse failures, exit 101, gate false.
  The NoSort failures are `array/array_literal.slt:79`, `coalesce.slt:153`,
  `references.slt:72`, `references.slt:79` and `select.slt:148`. No order
  expectation is waived; vendor EXPLAIN now requires exact plan text.
- Source69 Floci 2.6.0 S3 run: 6 SDK-target tests passed (4 use S3, 2 check
  configuration); 5 fault scenario files passed. Metadata CAS is missing, so
  the six-scenario matrix is incomplete. Faults were injected locally around
  a real S3-compatible adapter, not Rhiza or an OS restart. Provider parity,
  GCS/Azure, operation counts and performance remain unverified. The container
  is gone; anonymous `/app/data` volume cleanup is unverified. The pinned image
  remains cached.

The entries below retain their original snapshot scope and are historical;
where they use words such as “current”, read them in that snapshot's context.

- Source60 expands the bounded native CTE/derived path to admitted typed
  intermediate expressions. Core 112 / 1 benchmark ignored, numeric/CTE
  runtime 3, typed stages 11 and inventory 125 / 5 ignored passed. Source62's
  computed CTE public lifecycle passed, including scoped demand, exact
  checkpoint recovery and append; full API 489 / 1 benchmark ignored passed.
  This remains same-owner in-process InMemory evidence. Broader runtime and
  final all-target Clippy revalidation after this expansion remain pending.
- Source62 adapter preparation supports inert CTAS VALUES casts and arithmetic
  with common primitive type inference, NULLs, duplicates and explicit schemas;
  INSERT's declared-type path is unchanged. All 129 inventory tests passed /
  5 ignored. Source61 had 128 passed / 1 failed: the all-NULL rejection lost
  its precise diagnostic. Source62 restored that diagnostic, retaining the
  original test. This is setup preparation, not native source-free query
  execution. At that snapshot the newest original corpus result was source56;
  no new original-corpus pass count is claimed for source60/62.
- Source56 historical focused verification: the fresh 48-source manifest is
  `080e6345b69ee4ce19ff6b82f92509c0e6cc8d66cbe9d7ad64ef8cd8b99804f2`.
  Core library 110 passed / 1 benchmark ignored; core planner 387; numeric
  projection 2; typed stages 10; runtime library 106; materialized runtime
  269; SQL-combination suite 12 test functions; window combinations 13
  test functions (including expected rejections);
  inventory 125 passed / 5 ignored. These focused results passed; ignored cases
  are not passes. Source56 itself had no public CTE API result; the follow-up is
  recorded below.
- Source57 kept production code identical to source56 and added the bounded
  public CTE/derived API case (fresh 48-file manifest SHA-256
  `b95008ec6be3dee978cdc39505b5b355f28775a840f0bd4d0b41657205773786`). The
  targeted test passed 1/1; its full API result was 488 passed / 1
  normalization benchmark ignored in 19.13 seconds; this is not a performance
  result. `public_cte_derived_scoped_demand_recovers_checkpoint_in_fresh_state_and_appends`
  covers NoBackfill/view-before-input, duplicate/NULL rows, requested-scope
  reuse, JSON/default Arrow, fresh same-owner `ApiState`, an exact saved
  checkpoint GET during first public demand before the inspection helper, and
  continued append/checkpoint reuse. The GET is not an ingest-staging read.
  Recovery is in-process `InMemory`, not OS restart, late-watermark or live
  provider evidence. The three existing default/advanced/ALL UNION API cases
  also passed through their shared enum helper. Source57 fmt, actionlint, and
  the toolchain contract passed. Source57 all-target Clippy then failed on
  helpers placed after the test module. Source58 moved the helpers before
  that module without semantic changes: workspace all-target Clippy with
  `-D warnings`, fmt and core library 110 / 1 benchmark ignored passed.
- Source56 pinned DataFusion 55.1.0 original diagnostic: 504 files / 15,173
  queries = 3 faithful + 100 isolated + 622 admission rejected + 14,445
  adapter blocked + 3 original NoSort failures; 0 parse failures, 59.14 seconds.
  The strict gate was false (test exit 101, gate exit 1). Rejected, blocked,
  isolated, and failed occurrences are not faithful passes; NoSort expectations
  were not waived.
- Source53: runtime library 106, integration 269, SQL-combination suite
  12 test functions, and window suite 13 test functions passed
  (including expected rejections). fmt and workspace all-target Clippy passed.
  Full API: 487 passed / 1 normalization benchmark ignored, in 18.39 seconds.
- Historical Source47 partial-manifest run (not a complete-source attestation):
  core 107 passed (one benchmark ignored), planner 387, runtime
  library 105, integration 269, SQL-combination suite 12 functions, inventory
  123 passed / 5 ignored, and Clippy passed.
- Historical Source47 original DataFusion 55.1.0 diagnostic: 504 files, 15,173 queries,
  3 faithful, 100 isolated, 620 admission rejected, 14,447 adapter blocked,
  and 3 original NoSort failures; 57.37 seconds, gate false. Isolated,
  rejected and blocked are not faithful passes; strict NoSort is not waived.
- Source46 oracle metadata analysis corrected CASE and heterogeneous UNION
  type misclassification: native admission rejects these cases. This is not
  new native support. The immutable UDF no-execution regression passed.
- Source48 advanced public DISTINCT lifecycle: 1 passed; source49 default
  and advanced: 2 passed. Source49 full API: 484 passed, 2 obsolete negative
  UNION ALL tests failed, 1 ignored. Source51 moved the valid SQL to a
  positive ALL lifecycle (initial Alice 4 / Carol 1; append Alice 6 / Carol 1
  / Dave 1), retained mixed ALL/DISTINCT negative cases, and passed 3 focused
  public plus 2 negative tests. These prove only the bounded lifecycle in
  the admission contract, not OS restart, live providers or late watermarks.
- Source50 F32 signed zero failed (2 rows instead of 1); F64 and U64 MAX
  passed in source49. Source53 shared typed-zero normalization passed the
  focused F32/F64 signed-zero and U64 MAX boundary test (1 test). This is
  the current production root fix. Source53 inventory: 125 passed / 5 ignored.
  The raw original diagnostic for source53 was pending at that snapshot.
- Source53 test-harness CTE preparation covered lexical-name bookkeeping,
  including shadowing and recursive/forward alias cases. That harness behavior
  is not product SQL support. Source56 native lowering now supports one
  physical source through nonrecursive CTE chains and derived wrappers with
  direct intermediate projections/aliases and filters, plus outer typed scalar
  expressions and lazy `CASE`. The former identity-CTE negative is now a
  positive equality check against the direct native plan. Source60/62 also
  verify admitted typed intermediate computations and the named public
  computed CTE lifecycle. Multi-source composition, recursive/unused/shadowing forms,
  nested `WITH`, and intermediate `ORDER BY`/`GROUP BY`/`LIMIT` remain **Planned**,
  not exclusions. Public API verification is limited to the named direct and
  computed cases above and does not complete generic multi-rel/CTE lifecycle. The
  source56 original-corpus diagnostic remains incomplete under its strict
  NoSort gate.
- Source47–50 manifests omitted one new runtime SetOps file, so those logs
  remain historical execution evidence, not all-source attestations. Source51
  used a fresh Git-derived 47-file list. Source53 verified all 47 Git-source
  hashes before and after its checks. Source56 used a fresh 48-source manifest;
  earlier source47–50 results are not complete-source attestations.
- Default `cargo-deny --offline` failed on 5 unmaintained advisories. The
  existing CI `-W unmaintained` policy and governance mapping for 15
  duplicates / 5 unmaintained advisories passed; no exception or policy
  was added. The existing CLI validator was reused, without a new build.

Generic native homogeneous UNION supports compatible typed scalar projections
and WHERE branches, keyless bag output, counts-based DISTINCT retractions and
Arrow restore. Mixed ALL/DISTINCT trees, branch joins/group/order/limit and
common-DAG reference UNION remain planned. PlanV2 carries no legacy
compatibility claim. Existing keyed same-relation INTERSECT/EXCEPT remains.

The corpus is pinned to DataFusion commit
`7d3835c71f30cbd3c3ae4041732267f1f453097a`, archive SHA-256
`834617ffbc71fe94e6e8a19df377ec11afffc5f8457b31b6918ea554b34d2c3a`,
and 504-file manifest SHA-256
`e5852e6fb863941fd7eb1229d2a09458d473c6c733786d4cb5d4a0927f0d3573`.
The manifest identifies those files, not the complete upstream tree.
Existing GCS/IED data remains untouched; live providers and performance are
unverified. EXPLAIN/vendor-plan assertions now require exact text.

### Working-tree string layout verification (vx312)

The pinned DataFusion 55.1.0 inventory processed 504 files / 15,173 queries.
57 passed with setup verified and 1,181 matched only in isolation. There were
8,179 adapter blocks, 5,736 admission rejections, and 20 oracle policy differences
(9 error, 3 numeric, 8 ordering). No parse or unexplained execution failures
remained. These are not 15,173 successful materializations.

Against vx308, the only occurrence-level outcome changes were aggregate.slt:3197,
coalesce.slt:257 and string/string_view.slt:1326, all from failed to isolated
match. CTAS now preserves string layouts for scalar evaluation and checks
dictionary strings by logical type. The native DAG normalizes validated
Utf8View scans to Utf8; this does not certify arbitrary physical type reflection
through downstream views. The leading adapter block was the local safety
subset (4,116 occurrences). This run does not verify public API restart,
cloud storage, performance or release readiness.

### Decimal and public scalar recovery checkpoints (vx314–318)

vx314 processed the same 504 files and 15,173 query occurrences. Decimal128
results retain signed unscaled integers and scale. Exactly 85 previously
blocked R occurrences changed: 26 isolated matches, 53 admission rejections
and 6 type mismatches. The full run failed: 57 passed, 1,207 isolated,
8,094 blocked, 5,789 rejected, 20 policy differences, 6 failed.

vx317 is a **partial** recheck, not a new full-suite result. After checking
decimal precision and scale against executed DataFusion batches, math.slt
lines 597 and 871 and spark/math/round.slt line 481 matched in isolation.
options.slt lines 114, 139 and 169 still fail: parse_float_as_decimal is
replayed by the oracle but the native constant planner uses Float64.
The single-root diagnostic emits partial_scope and requires a new report.

vx318 exercised two public scalar cases with Utf8 and Utf8View through
relation registration, view creation, ingestion, fresh API state, old-owner
pending status and takeover followed by a late row. Both passed. The test
uses an in-memory store and a shortened predecessor lease; it is not a
process restart, a production lease bound, or an event-time watermark test.

## Product boundary

Velorix admits schema-bound standing views into its internal materialized
runtime. It does not compile or deploy external view code. Public input SQL
does not include `DELETE`; internal signed retractions are runtime maintenance
for updates, corrections, and removals and are not a business-domain feature.
No business-specific SQL exceptions belong in the generic contract. Unsupported
forms fail closed during admission with a useful error. Querying published
materialized output is separate from source-view admission. The only product
profile is default DataFusion. The entire Spark profile, product-input
`DELETE` and external jar/compiler execution or deployment paths are outside
the product. EXPLAIN requires the exact ordered DataFusion 56.0.0 plan strings,
not just successful planning. A corpus rejection or missing verification is not a scope
exclusion: classify it as Planned or Unclassified until the product contract
is intentionally decided. Never declare completion by moving hard SQL out of
scope.

Status meanings: **Supported** means a bounded product shape has an admission
path; evidence columns still show which lifecycle proof is missing.
**Planned** means required generic behavior/evidence remains incomplete.
**Outside product** means explicitly excluded from the public view contract;
it must not be represented as a supported or silently-fallback capability.

## SQL feature scope and evidence matrix

| SQL feature family | Scope/status | Admission evidence | Runtime evidence | API evidence | Restart evidence | Late-data/retraction evidence and remaining gap |
| --- | --- | --- | --- | --- | --- | --- |
| Filters and projections | **Supported**, bounded predicates and typed projections | Planner lowering in [view_plan/mod.rs](../../crates/velorix-core/src/view_plan/mod.rs); public admission in [view_admission.rs](../../crates/velorix-api/src/view_admission.rs) | [sql_combination_conformance.rs](../../crates/velorix-runtime/tests/sql_combination_conformance.rs) | API examples in [tests.rs](../../crates/velorix-api/src/tests.rs) | API published-output/checkpoint evidence exists, but no per-corpus-case matrix | `epoch_sum_checks_the_final_group_value` in the runtime test covers representative internal retraction/restart. Every generated case lacks API/restart/late-input proof. |
| Bounded nonrecursive CTE source lowering | **Supported, bounded named default-public cases** | Source60 core 112 / 1 benchmark ignored; original formerly rejected direct/computed SQL retained as positive cases | Source60 numeric/CTE runtime 3 and typed stages 11 passed; broader source56 runtime 106 / materialized 269 are historical baseline | Source62 full API 489 / 1 benchmark ignored; direct and computed CTE named lifecycle cases | Exact saved-checkpoint GET and fresh same-owner ApiState recovery through InMemory | One physical source, chains/derived wrappers, admitted typed intermediate expressions/aliases/filters and lazy CASE. Multi-source composition, recursive/unused/shadowing forms, nested WITH and intermediate ORDER/GROUP/LIMIT remain Planned. OS restart, late-watermark, live-provider and comprehensive lifecycle proof remain open. |
| Anonymous derived SELECT | **Supported, bounded named cases** | Source145 full planner390 passed; optional visible alias with hidden-inner-qualifier rejection | Source146 full materialized273 passed, including projection/filter and grouped aggregate Arrow restore, duplicate epoch and signed changes | Source148 full API507/4ignored includes the named projection/singleton SUM Router case with values/names/PK/type/nullability/ingest retries/append; 90.36s is serial suite duration | Fresh same-owner ApiState with the same InMemory Meta/store and exact checkpoint GET | No OS/Rhiza/S3 restart, event-time lateness or generic DAG qualification. TypedMap is keyless; grouped aggregates use inferred group keys. Anonymous aggregate ORDER BY and UNION-to-aggregate remain unsupported. |
| Generic homogeneous UNION | **Supported**, bounded compatible typed scalar projections and WHERE branches; DISTINCT or ALL | Native admission; mixed trees and branch joins/group/order/limit rejected | Counts-based DISTINCT partial/final retraction and Arrow restore; source53 typed-zero boundary passed | Source51 focused public lifecycle and negative tests passed | Same-owner in-memory restore and exact checkpoint GET | General DAG reference UNION, OS restart, live providers and late-watermark proof remain open. |
| Grouping; `SUM`, `COUNT`, `MIN`, `MAX`, `AVG` | **Supported**, bounded key/type/nullability shapes | Planner [view_plan/mod.rs](../../crates/velorix-core/src/view_plan/mod.rs); API admission [view_admission.rs](../../crates/velorix-api/src/view_admission.rs) | Source31 generated corpus 214/214; native unaliased global SUM has nullable Int64 output `sum`. | Source23 API suite includes the exact public-default unaliased SUM test. | Same-owner InMemoryStore and fresh ApiState restore. | No event time in this test; OS restart, live cloud and full lifecycle qualification remain open. |
| Native Boolean truth predicates | **Supported**, bounded default-public/runtime evidence | Source31 planner 386 passed; six truth predicates | Source23 Boolean test: nullable and duplicate rows, replacement, append, Arrow restore and continued update | Source32 Boolean HTTP tests passed default-policy declaration, ingest and query | Exact checkpoint GET and same-owner API reconstruction; Arrow restore in native runtime | No event-time lateness, OS restart or live-provider proof. |
| Two-relation inner join with aggregation | **Supported**, narrow validated shapes | Core [view_plan/mod.rs](../../crates/velorix-core/src/view_plan/mod.rs); API [view_admission.rs](../../crates/velorix-api/src/view_admission.rs) | [sql_combination_conformance.rs](../../crates/velorix-runtime/tests/sql_combination_conformance.rs); runtime [materialized_view_runtime.rs](../../crates/velorix-runtime/tests/materialized_view_runtime.rs) | `rest_two_relation_join_view_materialized_output_survives_api_restart` in [tests.rs](../../crates/velorix-api/src/tests.rs) | Named REST case verifies restart | Internal retractions appear in fixtures; API late-data evidence is incomplete. Generic join DAG remains **Planned**. |
| Outer join and typed join projection | **Supported**, bounded validated forms | Core planner [view_plan/mod.rs](../../crates/velorix-core/src/view_plan/mod.rs) and API [view_admission.rs](../../crates/velorix-api/src/view_admission.rs) | [typed_join_project_runtime.rs](../../crates/velorix-runtime/tests/typed_join_project_runtime.rs) | Named API cases in [tests.rs](../../crates/velorix-api/src/tests.rs) | API restart evidence exists for bounded families | Runtime retractions are covered; full corpus/API lifecycle proof is missing. |
| Event-time `TUMBLE`, `HOP`, `SESSION` | **Default public**, bounded specialized paths | `public_1_0_admits_event_time_window_sql_by_default` | Eight fixed-window matrix matches; zero interval rejected | `rest_hopping_window_advanced_aggregate_view_survives_api_restart` | `phase3_multistage_event_time_watermark_propagation_and_recovery` | Composed NativeDag event-time windows have a separate gate. |
| Analytic `OVER` | **Experimental-gated** | `runtime_gates_each_specialized_analytic_plan` and NativeDag policy tests | Separate `RANK` and `DENSE_RANK` SQL tie tests; navigation frame restore | [Enabled ranking API](supported-sql.md#56e-materialized-ranking-and-recovery) | Two views restored in memory | Late score corrections verified, not general navigation or event-time lifecycle. |
| Multi-view / composed DAG | **Bounded**, not general | Each generated stage admitted independently | 12 two-stage and one three-stage chain | `public_three_stage_aggregate_filter_projection_survives_late_insert_and_restart` | `phase3_native_dag_view_on_view_demand_and_recovery` | Arbitrary depth, branching and all frontier policies remain open. |
| Recursive CTE, interval join, temporal/as-of join | **Supported** only for narrow grammars; general variants **Planned/Unclassified** | Validators in [view_plan/mod.rs](../../crates/velorix-core/src/view_plan/mod.rs) | Focused tests in [materialized_view_runtime.rs](../../crates/velorix-runtime/src/materialized_view_runtime.rs) | Narrow lifecycle cases in [tests.rs](../../crates/velorix-api/src/tests.rs) | Focused restart tests exist | Representative retraction covered. Arbitrary recursion, inequalities, temporal functions, and larger graphs remain unverified, not excluded. |
| DataFusion SQLLogicTest public suite | Default profile: **Planned qualification**. Entire Spark profile: **Outside product** (unsupported). | [datafusion_slt_inventory.rs](../../crates/velorix-runtime/tests/datafusion_slt_inventory.rs) classifies statement occurrences | [datafusion_slt_adapter.rs](../../crates/velorix-runtime/tests/datafusion_slt_adapter.rs) has an ignored adapter integration | Full default-profile API replay is missing | Full default-profile restart replay is missing | Counts are occurrences, not unique SQL. Retain Spark diagnostics without product credit. |
| Product-input `DELETE` | **Outside product by explicit decision** | Public input accepts schema-bound ingestion; SQL view admission has no input-DELETE contract | Internal signed multiplicity/retractions remain runtime semantics | No API promise for SQL `DELETE` input | No SQL `DELETE` recovery contract | Keep product-input DELETE excluded. Internal retraction is tested runtime behavior and is not a business-domain SQL feature. |
| Jar/compiler-based view creation, external execution, or deployment | **Outside product by explicit architecture constraint** | Views are admitted into the internal materialized-view runtime | Internal runtime evidence only | No external compiler/runtime deployment API | Restart recovers metadata and storage checkpoints | Do not add such an execution path. This exclusion does not narrow SQL grammar or excuse unclassified corpus cases. |

Published correction inputs require `output_schema_hash` and exact full-row
membership checks. The committed runtime evidence covers same-version
checkpoint restart/re-correction; compatibility for older published
checkpoints missing that hash or membership state is not guaranteed. There
is no automatic migration or guessed hash.

## Active SQL completion goal checklist (12 items)

**Qd local status: 0/12 closed.** The [earlier API and storage checks](#ef-local-api-and-storage-results)
cover bounded features. Both [raw suites](#qd-local-results) failed.
Zero default failures on 56 and 34 default mismatches on 55 do
not establish qualification.

1. [ ] **Scope:** finish classifying default DataFusion SQL. The entire Spark profile is unsupported. Product-input `DELETE` and jar/compiler execution or deployment remain explicit exclusions. Verify EXPLAIN including exact plan strings separately from MV admission. Hard SQL cannot be removed from scope to close the goal.
2. [ ] **Session:** replay settings, conditional execution, connections, ordered setup, CREATE/DROP/recreate and expected errors; verify state after failed statements rather than skipping prerequisites. The 2,741 isolated 56X default matches lack full prerequisite evidence.
3. [ ] **Input:** cover multiple explicit relation schemas and ingest, including key/type/nullability contracts and internal retractions; keep public input `DELETE` excluded. S verifies fixed-width binary keys and nullable values in core and a [bounded HTTP projection](supported-sql.md#fixedsizebinary-projections).
4. [ ] **Multi-rel / CTE:** complete generic multiple-relation and CTE behavior with admission, runtime, restart, and fail-closed evidence. Source56/57 verify only the bounded one-physical-source nonrecursive CTE slice and one named public lifecycle; comprehensive public CTE lifecycle proof, arbitrary multi-source composition, and the listed unsupported CTE forms remain open and Planned, not product exclusions.
5. [ ] **External fixtures:** load required CSV/Parquet and other applicable fixtures from isolated, pinned local sources with faithful schemas and NULL semantics; do not access existing user data or live cloud archives. Record fixture identities and digests.
6. [ ] **Result / error:** compare materialized results with the original expectations and independent oracle, preserving types, NULLs, duplicates, sorting, value-wise formats and hashes; confirm expected errors originate from the target SQL.
7. [ ] **Engine gaps:** resolve observed combination and original-corpus gaps. Despite zero failures, Ie DF56 default has 21 policy differences, 5,903 admission rejections, 6,710 adapter blocks and one conditional skip. Retain all 18 unsupported Spark failures in the raw report. Record each remaining gap as supported, planned, or an explicitly decided product exclusion.
8. [ ] **Generic DAG:** complete generic dependency graph behavior across depth and branching, including propagation, restart, update, and retraction; named two/three-stage cases alone do not close this item.
9. [ ] **Public admission:** route required capabilities through the common public admission/runtime path and verify default/configured policies. Source130/133 add bounded published Constant consumer and new-scope evidence; broader DAG, negative-scope and downstream published event-time/frontier admission remain open.
10. [ ] **API lifecycle:** verify admission through materialized output, recovery and late data for all in-scope families. S covers fixed-binary reader recreation and continued ingest in memory, not a process restart for that path.
11. [ ] **Storage / performance:** verify checkpoint publication failures, actual applicable storage adapters, recovery and correction retries; measure initial computation, reused reads, CPU, memory and S3 logical calls for the completed SQL scope. Local Floci S3 tests and a Top-K diagnostic do not complete this matrix.
12. [ ] **Docs / CI:** reconcile the final source with required gates. Neither the historical Source247 CI pass (47376370820) nor the local X checks establish green exact-head CI.

<details>
<summary>Historical checklist evidence (Source120 and Source247 only)</summary>

- Source120 Constant five-case and full API495/2ignored results cover InMemory stores and same-process fresh ApiState; they do not close the full lifecycle matrix or establish OS/actual-storage restart.
- Source247 retains one explicitly classified exact-percentile policy difference, eight order-policy differences, 3,565 admission rejections and 11,232 adapter blocks. The prior NoSort, whitespace-rendering and unreplayed-Spark failures are resolved without changing the original fixtures.
- Source247 local core-planner409, inventory195/9ignored, SLT-adapter98/2ignored, runtime218, materialized286, API525/5ignored and workspace Clippy passed; the full pinned corpus also passed. Exact-head CI run 47376370820 passed all nine jobs, including the pinned corpus and PR smoke gate. The corpus CI step sizes the test stack explicitly, permits only the pinned exact-percentile policy-difference row, and still fails on every unexplained execution failure. Providers, actual-storage and performance qualification remain open. All twelve requirements remain open.

</details>

Do not declare the active goal complete by narrowing it to currently bounded
families. Unsupported in-scope SQL remains Planned/Unclassified until its gap
is implemented and verified. This document does not claim that all SQL is
currently supported.

### Decimal parsing and public grouped Top-K (vx320–321)

The pinned vx320 diagnostic counted 15,173 occurrences: 57 full matches,
1,198 isolated matches, 8,094 adapter blocks, 5,804 admission rejections and
20 oracle policy differences (9 error, 3 numeric, 8 order). Enforcing decimal
literal parsing rejected 18 previously isolated matches. The vx321 targeted
decimal.slt replay recovered all 18 as isolated matches using floating-point
math on direct inputs, including derived VALUES. This does not establish
decimal arithmetic support or verification of preceding session state.

The API test public_grouped_top_k_preserves_sql_order_after_recovery checks
the eight grouped MIN/MAX SQL texts with LIMIT 3/4, including nullable and
composite keys. It compares ordered JSON rows initially, after a second batch
with both earlier and later timestamps, after a duplicate offset retry, and
after reconstructing the router from the same in-memory stores. This is not
an OS restart, an event-time watermark test, or evidence that unordered
internal change batches satisfy ORDER BY. Keep the inventory order-policy
differences separate from the API evidence.

The vx321 full diagnostic finished in 477.55 s (504 files, 15,173 queries):
57 full, 1,216 isolated, 8,094 adapter blocks, 5,786 admission rejections,
9 error, 3 numeric and 8 order-policy differences. The only outcome changes
from vx320 were the 18 recovered decimal cases.

vx322 permits CTAS VALUES with integer-keyed Arrow string dictionaries,
decoding logical values rather than preserving dictionary encoding. Null
keys and null dictionary entries are distinct from empty strings. Targeted
replays of group_by, aggregate, order, dictionary and arrow_typeof moved
26 blocked queries to isolated matches and two to admission rejection.
These deltas are not a new full-suite total.

### Membership predicates and typed setup

- vx322 full replay: 57 full, 1,249 isolated, 8,059 adapter blocks, 5,788
  admission rejections and 20 policy differences across 15,173 queries.
- Native scalar IN / NOT IN supports 1–256 matching typed candidates,
  including nullable columns, duplicate candidates and Int32/Int64 widening.
  A NULL probe short-circuits to unknown. A match wins over a NULL candidate;
  otherwise a NULL candidate yields unknown. Floating membership compares
  with total ordering. This does not implement IN subqueries or struct equality.
- vx325 full replay failed predicates.slt lines 483 and 507. Both passed
  in isolation after fixing signed NaN equality and NULL probe evaluation.
  Source-free rowsort now returns the same sorted rows used for oracle comparison.
- Literal CREATE OR REPLACE TABLE setup discards previous generations in the
  single-relation replay. Pruned history cannot produce a full pass. Date32
  and timezone-free Timestamp(ns) CTAS VALUES preserve signed epoch units.
  Timezone conversions and unrestricted replacement dependencies are not implied.

### Top-K process boundary (vx330)

Run `cargo test -p velorix-api --lib grouped_top_k` for local files and
`scripts/check-top-k-process-restart.sh` for the digest-pinned Floci S3
emulator. Both passed locally. The parent keeps a loopback gRPC metadata
service with a test-only in-memory capability decorator. Three sequential
OS processes each build a new API router. The first creates eight views,
ingests and queries; the second checks initial output without reseeding,
ingests the correction and retries it; the third verifies final ordered
rows without ingestion. Polls allow pending ownership to expire rather than
overriding the owner. The local run uses a temporary filesystem and the S3
run uses a disposable container. Neither result proves metadata persistence,
a network HTTP server restart, watermark handling, or cloud performance.

The vx328 pinned full replay (504 files, 15,173 query occurrences) finished
with 63 full passes, 1,309 isolated matches, 7,998 adapter blocks, 5,783
admission rejections and 20 unresolved policy differences (9 error, 3 numeric,
8 order). There were no unclassified failures. This is not a support rate.

### Top-K diagnostic profile (vx334)

Run `VELORIX_TOP_K_PROFILE=1 scripts/check-top-k-process-restart.sh`;
set `VELORIX_TOP_K_DISABLE_CACHE=1` for the uncached control. A temporary
64 MiB memory / 512 MiB disk cache is shared across generations on disk only.
One run per mode on macOS, debug test binary, eight views, ten input rows
and two corrections, Floci, loopback gRPC and in-process JSON router:

| Metric | Cache | No cache |
|---|---:|---:|
| First computation p50 ms (8) | 116.728 | 142.151 |
| Reuse p50 / p95 ms (120) | 19.687 / 22.622 | 55.897 / 81.503 |
| Reuse logical GET total | 0 | 960 |
| First read after seed process exit p50 ms (8) | 22.878 | 54.640 |
| First corrected query p50 / max ms (8) | 168.920 / 2448.972 | 300.287 / 508.672 |
| Sum of three child CPU seconds | 4.36 | 6.73 |
| Largest child peak RSS MiB | 89.58 | 87.23 |

First and corrected timings include polling while ownership is pending.
Each of five phases checks three repeats per view; nearest-rank percentiles.
Logical calls count the object-store wrapper only during query, not setup,
ingestion, SDK retries or metadata RPCs. CPU and RSS include startup and
ingestion but exclude parent and emulator. One uncached repeated view read
the same spec twice and checkpoint four times, then one manifest and one
page. This diagnostic is not a release benchmark or proof of cloud latency.

### Failed publication and recovery (vx335)

Without the profiling flag, the Top-K check now uses four API child processes:
seed, interrupt, recover, verify. After acknowledging the correction batch,
a one-shot object-store wrapper rejects the checkpoint PUT for the first
view before forwarding it to storage. The test requires an HTTP 500, proof
that the fault fired, and an unchanged metadata pointer. The next process
must return corrected rows for all eight views before the duplicate input
retry; a final fresh process verifies the same ordered result. Passed on
temporary local storage and digest-pinned Floci S3 with caching both enabled
and disabled on S3. This is an adapter fault, not a server outage or a lost
PUT acknowledgement. The metadata service remains live throughout.

### vx339 — bounded ROUND scales and Spark result formatting

Floating-point ROUND accepts a NULL scale or a signed literal in [-308,308],
including explicit INT/INTEGER/BIGINT casts. Column scales and decimal rounding
are not implied. The inventory uses the pinned DataFusion 55.1.0
[spark_f64_to_str](https://github.com/apache/datafusion/blob/55.1.0/datafusion/sqllogictest/src/engines/conversion.rs)
15-place rule for Spark Float64 output rather than the default 12 places.
This removes the ATAN2-specific mismatch exception; it does not reproduce
the Spark function registry or session. The 19-file targeted replay (1,628
queries) had 3 full, 531 isolated, 429 adapter blocks, 665 admission rejections
and no unexpected failures. Relative to vx328, eight rejected and eight blocked
queries became isolated matches only. Not a new full-suite baseline.

### vx345 — checked Arrow numeric literals and full 55.1.0 diagnostic

The typed scalar compiler folds literal arrow_cast conversions into Int8,
Int16, Int32, UInt8/16/32/64 and Float32, retaining physical widths. Integer
casts check range and do not truncate fractions. Float32 folding rejects
non-finite output. The native snapshot/restore test checks all eight plus
typed NULL. The public router test checks JSON values, Arrow field types,
NULL and the unchanged checkpoint pointer after reconstructing the reader
with shared in-memory storage and metadata. This is not a process crash test.

An intermediate run exposed a nullability regression in string/string.slt:646:
an equal-width cast of a computed ASCII expression must not be elided by
literal folding. The final run restricts folding to literals, tests nullable
and non-nullable inputs, and restores the original isolated match.

All 504 files parsed. Of 15,173 queries: 63 strict passes, 1,352 isolated
matches, 7,990 adapter blocks, 5,748 admission rejections, 9 error-policy,
3 numeric-policy and 8 order-policy differences, zero unexpected failures.
Occurrence comparison against vx328 checked SQL, expectations, conditions and
source lines; 8 blocks and 35 rejections became isolated matches; no prior
passes or isolated matches regressed. No increase in strict passes.
Inventory test executable SHA-256:
79e97d0038b1fa235df2f91046fc474294069f1a19dc34866f185359f335a155.

### vx353 — integer ABS, NaN results and checked UTF-8 padding

ABS preserves all eight signed/unsigned integer widths. Signed minima fail
checked arithmetic, not a floating-point conversion. Int32 and Int64 expressions
were compared to DataFusion before and after Arrow recovery, retraction and a
late append. A public router test declares an ABS expression before ingestion,
reads the same rows after rebuilding API state, and verifies an earlier timestamp
after a successor acquires the next owner epoch. It uses in-memory metadata and
object storage and a 5-second renewal by the old owner, not a process failover.

The result adapter now compares NaN at matching float widths without accepting
NaN from external fixture files. ROUND preserves IEEE special inputs after NULL
scale handling. Float MEDIAN includes NaN in Arrow total order; tests restore
and retract a weighted NaN majority. Infinity and finite midpoint overflow in
MEDIAN remain rejected. This is not a general JSON encoding for NaN.

The constant LPAD/RPAD path previously constructed a huge string before the
output-budget check. Sampling showed constant_delta → typed_projection →
evaluate_call_inner → Take<Cycle<Chars>>. Check the Arrow Utf8 offset range
before allocation, account for UTF-8 prefix bytes, and build one output buffer.
For input-free, setup-free SQL, an expected padding overflow now requires a
typed scalar execution error plus a matching independent DataFusion execution
error. Generic runtime errors are not evidence. The two oversized queries are
isolated expected errors, not successful result-producing queries.

DataFusion 55.1.0, 504 roots, 15,173 occurrences: 63 strict, 1,375 isolated
(1,373 results and 2 expected errors), 7,970 adapter blocks, 5,745 admission
rejections and 9 error / 3 numeric / 8 order policy differences. No unexpected
failures. Compared with vx345: 20 blocks and 3 rejections became isolated
matches; no strict or isolated regressions. Local debug suite elapsed time
was 403.04 s before the padding change (vx348) and 193.10 s afterward (vx353);
concurrent build activity was not controlled. Not a service or release benchmark.
Inventory executable SHA-256:
13a5bf0ef3df5bc40bc01e6dd4b42593eb7956faab38940ff0546f97c8ad7d99.

### vx356 — source-free physical type inspection

The pinned 55.1.0 run contains all 15,173 occurrences across 504 roots.
Against vx353, the occurrence comparator checked original SQL, location,
condition and expectation: no previously passing case regressed. There are
77 full results, 1,430 isolated results, 2 isolated expected errors,
7,974 adapter blocks, 5,668 admission rejections and 22 policy differences
(11 error, 3 numeric, 8 ordering). No other failures. Six newly reachable
checks are blocked, not passing: one untyped Null output and five CEIL/FLOOR
checks needing a different session profile. The 12 temporal type mismatches
in vx355 were rerun, not excluded.

Source-free literal casts support checked Decimal128, Int32 and Float32.
Arrow type inspection validates its input before folding. It distinguishes
fixed intervals and timestamp differences from integer offsets and preserves
timestamp constructor units through date truncation. The session zone for
type inspection is part of the constant plan and checked by rebinding.
This is not general timezone conversion, catalog-column type reflection or
support for a combined decimal-parser and timezone profile. LOG uses the
value operand's floating width. CHR(0) stores an actual NUL; only the SLT
rendering escapes it.

Inventory executable SHA-256:
5072c5af627d233fa38cb5e50af94f4fdd9816f43197feb6475db96a4f204c6a.

### vx357 — pinned Arrow IPC fixtures

The SLT adapter reads single-file IPC file and stream layouts, including
schema-only streams, through the same local manifest, size and SHA-256 checks
as CSV/Parquet. The three added fixtures were byte-compared with DataFusion
7d3835c71f30cbd3c3ae4041732267f1f453097a. Declared schemas are checked even
when no batches exist. This is test input support, not public external table
DDL. Partition directories, scratch COPY replay and the corrupt stream
expected error remain unverified.

Compared to vx356, all 15,173 occurrences match by identity. Of 21 previously
blocked cases, 10 now match in isolation (9 arrow_files, 1 repartition_scan),
10 reach admission rejection, and 1 matches as a multiset but not in SQL
order. No passing occurrence regressed. Totals: 77 full, 1,442 isolated,
7,953 blocked, 5,678 rejected, 23 policy differences, 0 other failures.
Inventory SHA-256: f67a54af1b6788b523e14c002ee48f06bf3c350ef9c44c32add7fc341eb43afa.

### vx362 — partition and multi-file fixture replay

The test adapter reads explicit file lists and complete pinned directories.
Directory entries require a declared member count, never a filesystem walk.
Each file is verified separately. Hive-style partition keys follow declared
partition order after the data columns. Missing keys, ambiguous declarations,
overlapping locations, inconsistent schemas and digest changes are errors.
The four CSV and four Arrow files match DataFusion commit
7d3835c71f30cbd3c3ae4041732267f1f453097a. The two official multiple-location
queries remain blocked by prior CREATE SCHEMA; synthetic list and directory
tests verify counts independently and do not count as official passes.

All 15,173 occurrences compared against vx357: zero regressions, three new
isolated matches and 19 new admission rejections from 22 previously blocked
queries. Totals: 77 full, 1,445 isolated, 7,931 blocked, 5,697 rejected,
23 policy differences, no other failures. Ten new Arrow rejections require
ordered projections. Inventory tests 233 passed / 11 ignored; workspace
all-target Clippy and formatting passed. Inventory SHA-256:
00ddbc8df280915fb30db63219791b38faa2c8e9cf45cdf994501c39a3245f87.

### vx364–365 — ordered typed projections

Typed-map admission now binds up to 64 projected names/aliases or positive
ordinals to output sort keys, including ASC/DESC and NULLS FIRST/LAST.
Only outer ordering is supported; this is not arbitrary ORDER BY expressions,
hidden keys or ordered joins. Plan validation rebinds the keys to the view SQL.
The signed state stays unordered. Runtime snapshot reads and API materialized
pages use the same Arrow sort before slicing, breaking ties by input position.
This incurs a full selected-output sort on each ordered page, not a source
recomputation. Runtime ordered reads must fit the full snapshot budget.

vx364 compared all 15,173 original occurrences against vx362. Of 40 changes
from admission rejection, 1 passed fully and 39 passed in isolation, no
regressions. Totals: 78 full, 1,484 isolated, 7,931 blocked, 5,657 rejected,
23 policy differences. Inventory SHA-256:
d3758772a1a07bb8fc0a77b753c5f4087ee15933882536728e103d22e2e08329.
The public router test checks a nullable, duplicate-bearing projection, an
earlier timestamp insert, router replacement on the same memory stores and
2+2+1 pagination. The grouped Top-K recovery test also passed. Not a process
restart or external-store performance test. vx365 adds binding-tamper and
ordered SLT tests: inventory 234 passed/11 ignored, core 150 passed/1 ignored,
planner 414, runtime 247, materialized integration 286; formatting and
workspace all-target Clippy passed.

### vx366 — bounded ordered page selection

Supersedes the full-sort read path above. Runtime and API use Arrow lexical
selection through the requested end offset. Only sort keys are concatenated
across batches; payload columns are gathered for the requested range using
take or interleave. All candidate pages still need scanning. The runtime still
builds the unsorted input batch and charges the full snapshot budget. A
filtered read requiring the entire candidate set cannot use a page limit
before filtering. No measured latency or object request reduction is claimed.

A separate stable-sort oracle checked 2,049 nullable rows, ties, ascending
and descending keys, both null placements and seven ranges over one batch
and five split batches including empties. Public ordered and Top-K recovery
tests passed. All 15,173 occurrence outcomes were unchanged from vx364.
Core 151 passed/1 ignored; planner 414; runtime 247; materialized 286;
inventory 234 passed/11 ignored; workspace Clippy and formatting passed.
Inventory SHA-256: 8a70b4bcaedf2c7767c19c58e3d2e06ab913830f2552d3b9e9f238e5f1901a66.

### vx367 — ordered page diagnostic (local unoptimized test binary)

Run the ignored API library test
`tests::native_dag_lifecycle_tests::profile_public_ordered_output_pages`
alone with `--ignored --exact --nocapture --test-threads=1`. No live
services. The reference concatenates eight 4,096-row batches, orders all
32,768 rows and slices 64. The new path selects a prefix through the end
of the requested page, then gathers 64 payloads. Reference and page outputs
matched on all 31 alternating pairs per offset (first samples retained).

| Offset | Full p50/p95 ms | Page p50/p95 ms |
| ---: | ---: | ---: |
| 0 | 31.416 / 41.597 | 1.702 / 2.086 |
| 16384 | 30.576 / 49.988 | 15.422 / 26.221 |
| 32704 | 30.327 / 33.261 | 25.637 / 27.180 |

Arrow-reported retained array bytes for the returned slice vs gathered
page: 2,490,588 vs 5,084. Not peak allocation. The reference reproduces the
old algorithm; this is not a comparison of old and new deployed servers.
The independent API workload reads 64 of 4,096 rows using the in-process
JSON router, response parsing included, no network. First demand 2,066.132 ms
including two 202 waits, 40 GET / 6 HEAD / 36 PUT. Reuse over 31 requests:
136.183 / 147.409 ms p50/p95, 15 GET and no PUT each with cache disabled.
Counts are in-memory object store wrapper attempts, not S3 HTTP calls.

### vx368 — cache comparison, same local diagnostic binary

Run the above test once without and once with
`VELORIX_ORDER_PROFILE_FOYER=1` (fresh private temporary cache, 64 MiB
memory and 512 MiB disk). 4,096 rows, first 64 ordered results checked on
every request. In-process debug JSON router, no external service. Nearest
rank over 31 reuse samples per configuration; initial demand kept separate.

| Foyer | First demand incl. two 202 waits | First GET / HEAD / PUT | Reuse p50 / p95 | Reuse GET / PUT per request |
| --- | ---: | ---: | ---: | ---: |
| off | 2207.481 ms | 40 / 6 / 36 | 138.309 / 158.791 ms | 15 / 0 |
| on | 2458.820 ms | 23 / 2 / 36 | 9.316 / 11.779 ms | 0 / 0 |

Uncached first reuse: two specification reads, four checkpoint reads, one
manifest and eight page reads. Both modes initially wrote 876,403 bytes.
First demand is one observation per mode and did not improve. Whole-process
user/system CPU and max RSS (includes sort diagnostic and setup) were
10.57/0.14 s and 212,336,640 bytes off, 6.87/0.10 s and 201,670,656 bytes on.
These are not service-only resource deltas. This measures a warm working set,
not disk-tier hits after eviction, live S3 requests or production latency.

### vx369 — isolated S3 adapter and ordered page reuse

Run `sh scripts/check-top-k-process-restart.sh ordered-page` with
`VELORIX_ORDER_PROFILE_FOYER` absent and then set to 1. Each run owns a
fresh loopback Floci S3 container (SHA-256
a1e100040c3930a17ac3cf475a26688bd9c11b87ddfed37a3064259312338687).
The same debug API test executable uses the S3 SDK and an in-process JSON
router with memory metadata. The first 64 of 4,096 sorted rows were checked
every time. First demand includes two HTTP 202 polling waits. Reuse p50/p95
are ranks 16 and 30 of all 31 observed responses.

| Foyer | First ms | First GET/HEAD/PUT | Reuse p50/p95 ms | Reuse GET/PUT per request |
| --- | ---: | ---: | ---: | ---: |
| off | 2847.984 | 40/6/36 | 190.647 / 205.618 | 15/0 |
| on | 2383.565 | 23/2/36 | 8.846 / 11.873 | 0/0 |

First reuse without cache read two specifications, four checkpoints, one
manifest and eight output pages. Both initial demands wrote 876,403 bytes.
These counts reflect logical store calls, not wire requests, and one cold
sample per configuration does not establish a cold-start speedup. Disk
eviction and live cloud behavior were not measured. The separate default
restart script passed the grouped Top-K process test with injected checkpoint
write failure, recovery and retry. The parent metadata service stayed alive.
All three disposable containers were removed. Not a release performance gate.

### vx370 — physical string inputs and table-backed CTAS

LargeUtf8 remains physically distinct from Utf8 and Utf8View through catalog
registration and scalar input planning. Single-source CTAS can use the runtime
scalar planner when generic DAG inference fails; expected rows are not used to
populate the relation. The pinned DataFusion 55.1.0 inventory (504 roots,
15,173 queries) moved 136 blocked cases relative to vx366: 1 full pass,
104 isolated passes and 31 admission rejections. No prior pass regressed.
Totals: 79 full, 1,588 isolated, 7,795 adapter blocked, 5,688 rejected,
11 error / 3 numeric / 9 order policy differences, zero failed comparisons.
Three public scalar API recovery tests used in-memory stores, not process
restarts or cloud storage. Inventory unit tests: 234 passed, 11 ignored.

### vx372 — Unicode substring planning and signed positions

Enabling DataFusion Unicode expressions exposed ten runtime errors in vx371.
The typed evaluator now clips the requested one-based interval to Unicode
scalar positions, including zero and negative starts, without a temporary
character vector. Explicit negative lengths still error. Of 41 previous
Unicode planning blocks, 9 passed in context, 24 passed in isolation, 6
reached admission rejection and 2 remain blocked on nullability differences.
Against vx370, all 15,173 occurrences matched by identity, no pass regressed.
Totals: 88 full, 1,612 isolated, 7,756 blocked, 5,694 rejected, 23 policy
differences (11 error, 3 numeric, 9 order), zero failed comparisons.
Runtime unit 248, integration 286, inventory 234 (11 ignored), public scalar
API 3 passed. The API exercised multibyte text and NULL in all three string
representations across router reconstruction and late input, not OS restart.

### vx374 — typed join wildcard expansion and matching scalar keys

The typed join projection planner expands bare and qualified stars without
weight columns. Duplicate names, unknown qualifiers and wildcard modifiers
are rejected. USING merges shared keys for bare stars; the FULL plan uses
both keys for unmatched rows. Key types must match; narrow integer types no
longer require widening. SQL NULL keys remain distinct across sides.
The API test checks a qualified LEFT join with duplicates and NULLs, followed
by a second right input batch (7 then 10 output rows); not a process restart.

The vx373 comparison caught one false block on a single-view aggregate star.
The expanded-name check now applies to join stars only. Against vx372 the
vx374 inventory changed 37 rejections into isolated matches (22 outer-join
elimination, 7 each in join_only and join_disable_repartition_joins, 1 joins),
with no prior pass lost. Of 15,173 queries: 88 full, 1,649 isolated, 7,756
blocked, 5,657 rejected, 23 policy differences, no failed comparisons.
Planner 415, inventory 235 (11 ignored), focused public API 1, formatting
and workspace all-target Clippy passed.

### vx376 — RIGHT projections and USING binding

Typed RIGHT joins use the LEFT state machine with reversed inputs but preserve
SQL wildcard order. FULL USING merges bare key values in direct projections,
computed expressions and predicates. Bare shared names outside the USING
list are ambiguous and rejected. A public in-memory API test checks composite
RIGHT USING keys, replacement of one unmatched row by two matches, and an
unmatched right key in a filtered FULL USING expression. No process or
storage-provider recovery claim follows from that test.

All 15,173 vx374 identities were compared. Six rejections became isolated
matches; no prior pass regressed. Totals: 88 full, 1,655 isolated, 7,756
blocked, 5,651 rejected, 23 policy differences (11 error, 3 numeric, 9 order),
zero failed comparisons. Planner 415, inventory 236 (11 ignored), runtime
unit 248, integration 286 and the focused API test passed, as did formatting
and workspace all-target Clippy.

### vx378 — distinguish unverified reads from session mutation

SHOW / DESCRIBE operations and plain EXPLAIN without options do not execute
the statements they describe. Their vendor results remain unverified. The
session walker still checks metadata children and EXPLAIN ANALYZE for state
effects. Replaying the pinned corpus reduced the first unreplayed-session
reason from 640 to 437 after metadata classification and to 378 after plain
EXPLAIN. The 262 exposed secondary blocks include 87 metadata reads, 37
missing setups, 37 non-query statements and 18 MAKE_MAP calls. Remaining
first session effects: 260 persistent mutations, 76 inserts, 23 updates and
19 deletes. No input DELETE was implemented. All 15,173 outcomes are unchanged
from vx376: these are diagnostics, not additional passes. Inventory 238
passed, 11 ignored; workspace Clippy and formatting passed.

### vx380 — checked integer ROUND

Signed and unsigned 8/16/32/64-bit inputs retain their width. Negative
literal scales round ties away from zero using i128 arithmetic; conversion
back to the input width is checked. The public API test verifies integers
above 2^53 before and after in-memory router reconstruction and on late input.
This is not an OS restart. The Spark profile remains unreplayed: four
non-ANSI wraparound expectations conflict with checked overflow and four
ANSI error texts differ. All eight remain blocked, not passes.

The 15,173-query comparison with vx378 added 28 isolated matches (including
one independently verified expected error) and lost no pass. Totals: 88 full,
1,683 isolated, 7,759 blocked, 5,620 rejected and 23 policy differences.
Runtime 249, integration 286, planner 415, inventory 238 (11 ignored),
focused API recovery and workspace all-target Clippy passed.

### vx382 — exact Decimal128 literal ROUND

The constant planner folds ROUND on typed Decimal128 literals (precision
1–38, nonnegative input scale) and unary negation without converting the
decimal operand to float. The scale argument is a signed Int32 literal.
Carry, negative ties, scale extremes, exact low digits and overflow rejection
are covered. This does not establish support for rounding decimal columns.
The public API test checks JSON strings and Arrow precision, scale and raw
mantissas before and after in-memory reader reconstruction.

Compared with vx380, 19 rejections became isolated passes; no regressions
across 15,173 queries. Totals: 88 full, 1,702 isolated, 7,759 blocked, 5,601
rejected and 23 policy differences. Core 152 (1 ignored), inventory 238
(11 ignored), focused API, formatting and workspace all-target Clippy passed.

### vx383 — per-row integer rounding and registered decimal inputs

Integer ROUND accepts nullable Int32/Int64 scale columns. The public API
lifecycle test checks per-row scales and fixed-scale ROUND on a registered
Decimal(22,3) column across router reconstruction, including a late -0.005
rounded to -0.01 and three output rows. This is not a process restart or
evidence for dynamic decimal scales.

Pinned 55.1.0 (504 roots, 15,173 queries): 88 full, 1,704 isolated,
7,759 adapter blocked, 5,599 admission rejected, 23 oracle differences
(11 error, 3 numeric, 9 order). Relative to vx382, two admission rejections
became isolated passes, no regressions. Inventory 239 passed (11 ignored),
core 152 passed (1 ignored), view_plan 415 passed, runtime library and
materialized integration passed, as did fmt and workspace all-target Clippy.

### vx386 — temporal fixture literals and scalar qualifier binding

The CTAS fixture adapter accepts single-quoted DATE and unzoned TIMESTAMP
literals, including pre-epoch dates and nanosecond timestamps. The scalar
planner binds two-part column references in projection and WHERE to the
single visible table name or alias before compiling against its private
input schema. Negative tests call the planner directly: the independent
oracle would otherwise reject a hidden name before Velorix sees it.

Compared with vx383, 32 admission rejections and one adapter block became
isolated passes, with no regressions. Pinned 504 roots / 15,173 queries:
88 full, 1,737 isolated, 7,758 blocked, 5,567 rejected, 23 policy differences
(11 error, 3 numeric, 9 order). Inventory 241 passed (11 ignored), runtime
249, materialized integration 286, fmt and workspace all-target Clippy passed.
This run does not establish API restart coverage for qualified scalar views.

### vx387–388 — qualified scalar projection through process recovery

The scalar planner binds a qualified star only to the single visible
relation/alias, respecting quoted case. A direct negative test covers the
hidden table name, a wrong-case quoted alias and the private input name.
The logical input schema excludes the engine weight.

Run `sh scripts/check-top-k-process-restart.sh` normally and with
`VELORIX_TOP_K_DISABLE_CACHE=1`. Both passed using pinned local Floci S3,
including a mixed qualified star, scalar expressions and a qualified WHERE
alongside eight ordered Top-K views. Four child API test processes share a
parent gRPC metadata service. Checkpoint failure is injected on grouped_top_0,
not the scalar view. Recovery, duplicate timestamps, late input and retry
were checked against exact expected rows, including the five visible scalar
output columns. Profiling mode excludes the extra view. This is not a
metadata restart, external HTTP test or a production S3 performance claim.

vx388 vs vx386: all 15,173 classifications unchanged. Inventory 241 passed
(11 ignored), runtime 249, materialized integration 286, fmt and workspace
all-target Clippy passed.

### vx389 — local split-service Rhiza recovery

Built the SQL branch's API and meta binaries with the rhiza-backend feature
(Rhiza 0.47.0, Go 1.27.5). Ran RHIZA_SERVICE_MODE=local with
scripts/check-rhiza-service-recovery.sh against its pinned local VersityGW.
The API, worker and metadata service all stopped and restarted twice with
new caches and empty Rhiza directories. HTTP results for SUM, COUNT and a
qualified star plus arrow_typeof projection survived both restores. The
projection retained epoch 2 and [2.5] across the first restore, then epoch
4 and [1.5, 2.5] after a new batch, identical retry and second restore.
SUM/COUNT moved from 2.5/1 to 4/2. Each restore audit showed three successful
checkpoint GETs, no staged input GETs. The incremental query audit showed
one new input GET and no old input GETs. These are scoped gateway requests,
not total storage calls. Local development, logical fencing, single node;
no event-time column, no HA, no cross-version or cloud qualification.

### vx393 — replay of generated Parquet inputs

The inventory can reconstruct simple scratch COPY fixtures from a registered
table at the producer's position, including ordered scans and flat multi-file
directories. It writes Parquet to memory, reads through the existing schema
validator and registers the decoded rows. It never executes COPY, reads a
scratch path or writes to one. COPY itself remains unverified and downstream
matches stay isolated. Records identify generated tables separately from
pinned manifest fixtures. Duplicate targets, unsupported producer expressions
and unverified nullable sorts fail closed.

504 roots / 15,173 queries vs vx388: 62 former adapter blocks reached
admission (25 isolated matches, 37 rejections), no regressions. Totals:
88 full, 1,762 isolated, 7,696 blocked, 5,604 rejected, 23 oracle policy
differences. Inventory 243 passed (11 ignored), fmt and workspace Clippy
passed. The 37 rejections are in sort_pushdown.slt, not missing input files.

### vx395–396 — ordered scalar projection bounds

The typed map path admits outer ORDER BY on projected names or positive
ordinals with literal positive LIMIT and optional nonnegative OFFSET, or
FETCH FIRST without ties. Unordered limits, hidden inner bounds, overflow
and grouped map bounds are rejected. SQL binding checks the half-open slice.
The runtime retains candidate counts and publishes only net changes to
the visible bag. Partial duplicate weights at a boundary are preserved.
Recovery reconstructs candidates from retained input and checks the visible
output. Ranking still scans distinct projected candidates on each update;
this is not a claim of logarithmic update cost.

The public route in the local Floci process test checked two sort keys,
NULLS LAST, LIMIT 3 OFFSET 1, duplicate rows and changed rank after the
interrupted update, retry and process recovery. This run retained the parent
metadata service. The focused runtime test also checks signed changes and
promotion of a previously hidden candidate after restore.

vx395 vs vx393: 2 rejections became full passes and 32 became isolated
matches (26 of these in generated Parquet tests), no regressions. Pinned
504 roots / 15,173 queries: 90 full, 1,794 isolated, 7,696 blocked, 5,570
rejected, 23 policy differences. Inventory 243 passed (11 ignored), runtime
250, core 153 (1 ignored), view_plan 415, materialized integration 286,
fmt and workspace all-target Clippy passed.

### vx398 — incremental rank index

Typed map slices now stage only changed Arrow row sort keys with canonical
bag identity as the tie breaker. The read merges the ordered index prefix
with staged replacements and tombstones until OFFSET + LIMIT copies have
been covered. Index updates commit only after checkpoint validation. Restore
rebuilds the derived index from retained inputs. This removes the per-update
full candidate sort, not all full-state work: source cloning, checkpoint
encoding and copy-on-write when sharing an index can still scale with state.

A 24-epoch independent full-sort oracle covers mixed ASC/DESC, negative
scores, partial duplicate weights, replacement, checkpoint rejection and
six rebuilds. Runtime 251, materialized integration 286, inventory 243
(11 ignored), fmt, workspace all-target Clippy and local Floci process
recovery passed. All 15,173 vx395 classifications reproduced. No end-to-end
speedup is inferred from correctness tests.

### vx399–400 — rank timing and checkpoint handoff

SetOpsRuntime previously serialized the candidate to enforce checkpoint
limits, discarded the Arrow state, then serialized it again for a caller's
checkpoint request. The new generation holds one checked checkpoint until
its first consumer or the next successful update. Cloned readers can consume
this slot only once. A miss re-encodes, and a stricter deployment size limit
is checked even on a hit. A failed update does not replace the prior slot.
The tradeoff is retaining one validated payload for an unpublished generation.

Run the ignored test separately from other builds:

```sh
cargo test --locked --offline -p velorix-runtime --lib \
  materialized_view_runtime::set_ops::tests::profile_ranked_map_updates \
  -- --ignored --exact --nocapture --test-threads=1
```

Local unoptimized test profile, 101 single-row changes per seed, alternating
high/low ranks, LIMIT 20 OFFSET 10. Every output was checked against the
Arrow full-bag ordered page, with the timing order alternated in pairs.
Rank sample columns are starting rows, zero-based sample number, then ns for
indexed selection, full-bag selection, delta-only epoch apply and a separate
checkpoint request. Pair is the sum of the last two times per sample; it
excludes the intervening result comparison, network, and persistence.
All samples retained. Times below are milliseconds.

| Seed | Revision | Rank p50 | Full bag p50 | Apply p50 | Checkpoint request p50 | Pair p50 | Pair p95 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | vx399 | 0.187 | 2.963 | 8.708 | 7.649 | 16.384 | 17.833 |
| 1,000 | vx400 | 0.177 | 2.916 | 8.980 | 0.0023 | 8.981 | 9.871 |
| 10,000 | vx399 | 0.302 | 30.598 | 73.751 | 66.526 | 140.969 | 250.228 |
| 10,000 | vx400 | 0.276 | 29.912 | 75.624 | 0.0041 | 75.628 | 108.496 |

These are sequential local runs, not a release gate. Apply still encodes
the full checkpoint; the speedup is for requesting that same checkpoint
afterward. No improvement to standalone apply or S3 latency is claimed.

### vx406 — fixed string arguments and Unicode edit distance

Bare NULL inherits a fixed Utf8 argument type without retyping explicit casts.
LEVENSHTEIN counts Unicode scalar edits, using one row of the shorter length;
nontrivial comparisons over 16,777,216 cells fail explicitly. For direct
catalog columns STRPOS uses the haystack width and LEVENSHTEIN accounts for
LargeUtf8, Utf8View and bare NULL. Nested physical layouts are not certified.

Pinned DataFusion 55.1.0 (504 roots, 15,173 queries) versus vx400: exactly
44 admission rejections became isolated matches, no regressions. Full 90,
isolated 1,838, blocked 7,696, rejected 5,526, policy differences 23,
failed 0. Neither isolated cases nor policy differences count as full passes.
Inventory 245 passed / 11 ignored, core 153 / 1 ignored, planner 415 passed,
runtime 252 / 1 ignored, materialized runtime 286 passed. Workspace all-target
Clippy passed. This is not a public API restart or release performance gate.

### vx409 — checked constant SQL integer casts

CAST and double-colon literal projections use the same checked narrowing as
numeric Arrow literals, including typed NULL and unsigned widths. This does
not imply arbitrary column casts. Signed-minimum ABS now propagates a typed
overflow without disclosing the value through the set projection error path.
Spark non-ANSI wraparound is still unsupported; the observed Int8 overflow
versus negative expected result is blocked, not a successful match.

DataFusion 55.1.0, 504 roots / 15,173 queries vs vx406: six new full passes,
eleven new isolated matches and one rejection now blocked by Spark semantics.
Totals: 96 full, 1,849 isolated, 7,697 blocked, 5,508 rejected, 23 policy
differences, no remaining failed records or regressions. Inventory 247 passed
(11 ignored). Core, planner, runtime unit and materialized integration suites,
fmt and workspace all-target Clippy passed. The public numeric view test
verified JSON values and Arrow widths including UInt64 max and nullable
UInt8 before and after in-memory reader reconstruction. This does not
exercise process recovery or prove incremental behavior of column casts.

### vx410 — CTAS snapshot dependency lifetimes

Replay transitive sources through their final required CTAS read, not through
the end of the file prefix. Later DROP/recreation of a source no longer
destroys the snapshot. Skipped mutations still taint the prefix. A direct
reference to a dropped source is not restored. When consumers require both
sides of a DROP boundary, fail closed with multiple_required_snapshot_generations
rather than silently substituting one generation. Regression coverage reads
7 from a copy after recreating its source with 99, and blocks a cross-generation join.

Of 212 previously blocked target drops, 171 now match in isolation and 18
reach admission but are rejected. Remaining 23: 10 binary CTAS preparations,
8 output nullability differences, 2 list outputs and 3 missing-table expected
errors in predicates.slt. No prior successes regressed. Pinned 504-root
15,173-query census: 96 full, 2,020 isolated, 7,508 blocked, 5,526 rejected,
23 policy differences, zero failed. Inventory 248 passed, 11 ignored;
fmt and workspace all-target Clippy passed. Adapter-only change.

### vx412–413 — explicit NULL substring controls

SUBSTR and SUBSTRING distinguish an omitted length (through the end) from
a supplied NULL length or start (NULL). The expression validator checks
strict nullability. The pinned 504-root / 15,173-query comparison to vx410
moved seven rejections to isolated matches without regressions: 96 full,
2,027 isolated, 7,508 blocked, 5,519 rejected, 23 policy differences, zero
failed. Inventory 249 passed / 11 ignored.

The first public lifecycle test timed out at HTTP 202 for the new view
because its original owner still had a long lease. The final test uses
the existing five-second renewal for this view too and checks a distinct
owner and exactly one epoch increment. Initial input, restored reads,
and a subsequent earlier timestamp were verified with nullable Int32
positions and lengths. This is in-memory API reconstruction, not a
process restart or a change to the production lease. Core, planner,
runtime, materialized integration, fmt and workspace Clippy passed.

### vx414 — reproducible inventory regression gate

Run `sh scripts/validate-slt-inventory.sh REPORT.jsonl` from the repo root.
The DataFusion 55.1.0 baseline pins the checkout-independent occurrence
digest (root, index, line, conditions, SQL and expectation), 96 full and
2,027 isolated native matches, and exact evidence for 23 non-passes.
The two additional interval errors (arith_interval_double lines 29, 40)
are type queries over rejected operations. The ninth order difference
(arrow_files line 259) has identical grouped rows but NULL sorts between
false and true in the canonical snapshot, not last. The diagnostic gate
does not count these as successful or certify the API.

Do not regenerate the baseline automatically from CI. Review every newly
observed policy difference and any corpus revision separately. A query
previously matching only in isolation may become full; a previously full
match cannot become isolated. The validator also rejects missing native
execution evidence, tainted full passes and changed policy payloads.
Verified locally with the vx412 report, four malformed report probes,
and vx410 as a negative control (seven lost matches). All three strict
fixture probes passed separately on the matching vx412 binary. This is
not evidence of a hosted Linux workflow run.

### vx417 — sparse generated Parquet inputs

Local COPY setup now accepts checked projections over derived VALUES via
native CTAS and an independent oracle. Each part is serialized to Parquet
in memory, read back and aligned by field name to the declared schema.
Missing nullable fields are synthesized as NULL. Duplicate rows survive.
Undeclared fields, missing required fields and lossy Int64-to-Int32 casts
are rejected. The strict schema checks on pinned files are unchanged.
No COPY destination is written. Matching query values does not demonstrate
physical filter pushdown, external provider behavior or COPY support.

Against vx412, 26 adapter blocks cleared: 14 isolated matches and 12
admission rejections. No previous matches regressed. DataFusion 55.1.0:
504 roots, 15,173 queries, 96 full, 2,041 isolated, 7,482 blocked, 5,531
rejected, 23 policy differences, zero failures. Inventory 250 passed,
11 ignored; fmt, workspace all-target Clippy and local inventory gate passed.

### Mixed NULL-safe joins and fixed sort keys

Of the 12 newly exposed rejections in vx417, seven involved a hidden
ORDER BY key fixed by a filter, four involved NULL-safe equality, and one
ordered join remains rejected. The first reported planner candidate alone
was not sufficient to attribute the failure.

Typed joins now track IS NOT DISTINCT FROM per key component. Ordinary
equality still separates NULLs across sides, including during checkpoint
restore. Qualified projections of colliding column names use relation
qualifiers for disambiguation; conflicting explicit aliases remain errors.
The simple scan planner can omit an unprojected sort key only when the
predicate proves it constant, preserving the other keys in order.

vx421 (DataFusion 55.1.0, 504 roots): 96 full and 2,056 isolated matches,
7,482 adapter blocks, 5,516 admission rejections and 23 policy differences
(11 errors, 3 numerical, 9 ordering), no unexpected failures. All 15 changes
from vx417 were rejections becoming isolated matches (eight joins and seven
fixed sort keys). The local inventory regression gate passed. The API test
covered additive batches, not process restart.

### Historical counted CREATE snapshot (superseded by 56E)

`target/official1.jsonl` covers `a3f68795` plus counted CREATE setup only,
before the pending INSERT SELECT, List and bitwise changes. The corpus is
DataFusion 55.1.0; the workspace and oracle use DataFusion 56.0.0.
Across 504 roots and 15,173 queries: **90 full passes, 2,090 isolated
matches, 5,516 admission rejections, 7,450 adapter blocks**, 23 oracle
policy differences (11 error, 3 numeric, 9 order) and **4 unexpected
failures**. LOG differed in type at `math.slt:1240` and precision at
`scalar.slt:692`; SIMILAR TO and its negation returned the wrong rows at
`strings.slt:75` and `strings.slt:86`. Compared with vx421, full passes
fell by six. This is not a clean run or verification of the later edits.

The largest adapter category was the local safety filter (4,299 blocks),
including 2,258 function calls (`spark/string/format_string.slt:29`) and
1,387 non-query statements (`agg_func_substitute.slt:36`, EXPLAIN).
Array roots alone had 967 rejections and 489 blocks (`array/array_slice.slt:23`,
`array/array_repeat.slt:158`). Other rejection hotspots were aggregates
(`aggregate.slt:218`, 494 in that root), timestamps
(`datetime/timestamps.slt:56`, 460) and windows (`window.slt:58`, 260).

At that checkpoint `target/combo.log` and `target/units.log` recorded 12
combination and 13 window test functions passing. The then-current window
matrix had 22 supported cases, one expected rejection and 12 unverified
chains. The [56E matrix](#current-query-level-support-registry) supersedes it.
