# SQL coverage inventory and completion plan

**Working-tree evidence, 2026-12-05; all twelve requirements remain open.** This ledger
records bounded evidence, not general SQL compatibility. Historical details
are in `target/sql-verification-20261202/STATUS.md` (local, Git-ignored);
the [admission contract](supported-sql.md)
describes the current supported shapes.

## Current verification and limits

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

### Current query-level support registry

- [sql-support-registry-v1.jsonl](../../crates/velorix-runtime/tests/fixtures/sql-support-registry-v1.jsonl)
  fixes the current generated test inventory at **249 rows**: 214 SQL
  combination cases and 35 window/DAG cases. Each row records a stable case
  ID, generator origin, exact SQL and SHA-256, feature family, expected and
  observed outcome, support status, and separate admission/runtime/API/restart/
  late-data evidence references.
- Current observed distribution is 214 combination passes; for the window/DAG
  suite, **9 supported, 14 intentionally rejected negative cases and 12
  unqualified probes**. Probe success is stored as `unverified`, not as support.
  The rejected rows remain `unclassified` because the current test expects a
  rejection but does not establish that the SQL is permanently outside the
  product scope.
- The two generated test functions load this registry and require an exact
  match for every case ID, family, SQL, SQL hash, expectation, observation and
  status. Extra or missing rows fail the tests. API, restart and late-data
  evidence arrays are empty for every current generated case; runtime success
  therefore does not imply lifecycle qualification.
- Regenerate the snapshot only from complete passing logs with
  `scripts/generate-sql-support-registry.sh <sql-combination-log> <window-log>
  crates/velorix-runtime/tests/fixtures/sql-support-registry-v1.jsonl`. The
  generator rejects incomplete logs or an observation/expectation mismatch.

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
  expectation is waived; product ordering and vendor EXPLAIN scope are pending.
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
unverified. EXPLAIN/vendor-plan assertion scope remains undecided.
## Product boundary

Velorix admits schema-bound standing views into its internal materialized
runtime. It does not compile or deploy external view code. Public input SQL
does not include `DELETE`; internal signed retractions are runtime maintenance
for updates, corrections, and removals and are not a business-domain feature.
No business-specific SQL exceptions belong in the generic contract. Unsupported
forms fail closed during admission with a useful error. Querying published
materialized output is separate from source-view admission. Only product-input
`DELETE` and external jar/compiler execution or deployment paths are explicitly
outside the product. EXPLAIN/vendor-plan assertion scope is pending a user
decision and is not classified outside product. A corpus rejection or missing verification is not a scope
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
| Event-time `TUMBLE`, `HOP`, `SESSION` | **Supported** by public default policy within validated constraints | Default policy [view_admission.rs](../../crates/velorix-api/src/view_admission.rs); `public_1_0_admits_event_time_window_sql_by_default` in [tests.rs](../../crates/velorix-api/src/tests.rs) | Runtime integration 269 passes include TUMBLE/HOP full-row published correction, source Reject/Drop unchanged, undo/restart/hash/encoding fences; window/DAG corpus 13 tests passed | `rest_hopping_window_advanced_aggregate_view_survives_api_restart` and `public_three_stage_aggregate_filter_projection_survives_late_insert_and_restart` | Named public three-stage old-time insert/restart verified | Public downstream published event-time/frontier contract remains unimplemented; do not infer it from runtime correction evidence or the named API case. |
| Analytic `OVER` (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, navigation) | **Planned / gated**; default policy is experimental | `PublicViewFeaturePolicyV1::default` and rejection tests in [view_admission.rs](../../crates/velorix-api/src/view_admission.rs) and [tests.rs](../../crates/velorix-api/src/tests.rs) | `analytic_window_frames_navigation_materializes_and_restores` in [materialized_view_runtime.rs](../../crates/velorix-runtime/tests/materialized_view_runtime.rs) | Default API rejects experimental surface; enabled-policy E2E evidence is pending | Runtime checkpoint evidence exists for bounded navigation | Enabled analytic-window late-data API behavior is unverified. |
| Multi-view / general dependency DAG and composed windows | Named three-stage case **Supported**; general DAG **Planned** | Admission code in [view_admission.rs](../../crates/velorix-api/src/view_admission.rs) | The original 35-case window/DAG corpus classifies `three_stage_window_dag_propagates_late_insert_and_post_restart_update` as Supported, not RunnerError | `public_three_stage_aggregate_filter_projection_survives_late_insert_and_restart` verifies the named aggregate/filter/projection API flow | Named three-stage runtime and API cases cover restart | Arbitrary depth/branching and downstream published event-time/frontier API semantics remain open. |
| Recursive CTE, interval join, temporal/as-of join | **Supported** only for narrow grammars; general variants **Planned/Unclassified** | Validators in [view_plan/mod.rs](../../crates/velorix-core/src/view_plan/mod.rs) | Focused tests in [materialized_view_runtime.rs](../../crates/velorix-runtime/src/materialized_view_runtime.rs) | Narrow lifecycle cases in [tests.rs](../../crates/velorix-api/src/tests.rs) | Focused restart tests exist | Representative retraction covered. Arbitrary recursion, inequalities, temporal functions, and larger graphs remain unverified, not excluded. |
| DataFusion SQLLogicTest public suite | **Planned qualification**, not excluded from product scope | [datafusion_slt_inventory.rs](../../crates/velorix-runtime/tests/datafusion_slt_inventory.rs) classifies statement occurrences | [datafusion_slt_adapter.rs](../../crates/velorix-runtime/tests/datafusion_slt_adapter.rs) has an ignored adapter integration | Whole-suite API replay is missing | Whole-suite restart replay is missing | Report counts are occurrences, not unique SQL. Pass/isolated/rejected/blocked are not a general support score. |
| Product-input `DELETE` | **Outside product by explicit decision** | Public input accepts schema-bound ingestion; SQL view admission has no input-DELETE contract | Internal signed multiplicity/retractions remain runtime semantics | No API promise for SQL `DELETE` input | No SQL `DELETE` recovery contract | Keep product-input DELETE excluded. Internal retraction is tested runtime behavior and is not a business-domain SQL feature. |
| Jar/compiler-based view creation, external execution, or deployment | **Outside product by explicit architecture constraint** | Views are admitted into the internal materialized-view runtime | Internal runtime evidence only | No external compiler/runtime deployment API | Restart recovers metadata and storage checkpoints | Do not add such an execution path. This exclusion does not narrow SQL grammar or excuse unclassified corpus cases. |

Published correction inputs require `output_schema_hash` and exact full-row
membership checks. The committed runtime evidence covers same-version
checkpoint restart/re-correction; compatibility for older published
checkpoints missing that hash or membership state is not guaranteed. There
is no automatic migration or guessed hash.

## Active SQL completion goal checklist (12 items)

The following items preserve the twelve requirements of the active goal.

1. [ ] **Scope:** establish the entire authorized SQL scope. Product-input `DELETE` and jar/compiler execution or deployment remain explicit exclusions. EXPLAIN/vendor-plan assertion scope is pending the user decision; keep it unclassified and do not mark it outside product. Hard SQL cannot be removed from scope to close the goal.
2. [ ] **Session:** replay settings, conditional execution, connections, ordered setup, CREATE/DROP/recreate and expected errors; verify state after failed statements rather than skipping prerequisites.
3. [ ] **Input:** cover multiple explicit relation schemas and ingest, including key/type/nullability contracts and internal retractions; keep public input `DELETE` excluded.
4. [ ] **Multi-rel / CTE:** complete generic multiple-relation and CTE behavior with admission, runtime, restart, and fail-closed evidence. Source56/57 verify only the bounded one-physical-source nonrecursive CTE slice and one named public lifecycle; comprehensive public CTE lifecycle proof, arbitrary multi-source composition, and the listed unsupported CTE forms remain open and Planned, not product exclusions.
5. [ ] **External fixtures:** load required CSV/Parquet and other applicable fixtures from isolated, pinned local sources with faithful schemas and NULL semantics; do not access existing user data or live cloud archives. Record fixture identities and digests.
6. [ ] **Result / error:** compare materialized results with the original expectations and independent oracle, preserving types, NULLs, duplicates, sorting, value-wise formats and hashes; confirm expected errors originate from the target SQL.
7. [ ] **Engine gaps:** resolve observed combination and original-corpus gaps. Source247 retains one explicitly classified exact-percentile policy difference, eight order-policy differences, 3,565 admission rejections and 11,232 adapter blocks. The prior NoSort, whitespace-rendering and unreplayed-Spark failures are resolved without changing the original fixtures. Record each remaining gap as supported, planned, or an explicitly decided product exclusion.
8. [ ] **Generic DAG:** complete generic dependency graph behavior across depth and branching, including propagation, restart, update, and retraction; named two/three-stage cases alone do not close this item.
9. [ ] **Public admission:** route required capabilities through the common public admission/runtime path and verify default/configured policies. Source130/133 add bounded published Constant consumer and new-scope evidence; broader DAG, negative-scope and downstream published event-time/frontier admission remain open.
10. [ ] **API lifecycle:** verify admission through materialized output, recovery and late data for all in-scope families. Source120 Constant five-case and full API495/2ignored results cover InMemory stores and same-process fresh ApiState; they do not close the full lifecycle matrix or establish OS/actual-storage restart.
11. [ ] **Storage / performance:** verify checkpoint publication failures, actual applicable storage adapters, recovery and correction retries; measure initial computation, reused reads, CPU, memory and S3 logical calls for the completed SQL scope.
12. [ ] **Docs / CI:** reconcile the final source with required gates. Source247 local core-planner409, inventory195/9ignored, SLT-adapter98/2ignored, runtime218, materialized286, API525/5ignored and workspace Clippy passed; the full pinned corpus also passed. Exact-head CI run 47376370820 passed all nine jobs, including the pinned corpus and PR smoke gate. The corpus CI step sizes the test stack explicitly, permits only the pinned exact-percentile policy-difference row, and still fails on every unexplained execution failure. Providers, actual-storage and performance qualification remain open. All twelve requirements remain open.

Do not declare the active goal complete by narrowing it to currently bounded
families. Unsupported in-scope SQL remains Planned/Unclassified until its gap
is implemented and verified. This document does not claim that all SQL is
currently supported.
