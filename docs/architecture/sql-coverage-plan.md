# SQL coverage inventory and completion plan

**Current evidence snapshot:** 2026-12-03, for the active SQL completion goal. This is a
fixed-scope inventory and evidence ledger, not a promise of general SQL
compatibility. The authoritative feature contract is
[`supported-sql.md`](supported-sql.md); code and test references below are
repository-relative links.

## Fixed corpus and version

| Corpus | Pinned identity | Snapshot result | What it establishes |
| --- | --- | --- | --- |
| Generated SQL combinations | `crates/velorix-runtime/tests/sql_combination_conformance.rs`; deterministic generator asserts exactly 214 cases | 9 tests passed; 194 accepted and 20 left-aggregate cases remain unsupported | Bounded runtime-family combinations over registered test schemas. This is not a public API run for all 214 statements. |
| Generated window/DAG combinations | `crates/velorix-runtime/tests/sql_window_combinations.rs`; generator asserts 35 cases | 13 tests passed; the original three-stage case is classified `Supported`, not `RunnerError` | The corpus still contains Supported, Rejected, and Probe outcomes. Probes do not establish support. A named case does not close general DAG scope. |
| Upstream SQLLogicTest inventory | DataFusion `55.1.0`, pinned by workspace `Cargo.toml`/`Cargo.lock`; local-only, Git-ignored report `target/sql-verification-20261202/official-corpus-gated.jsonl` | 1 pass, 3 isolated passes, 50 admission rejections, 15,119 blocked; 504 parsed successfully, 0 parse failures | The gate verified the exact 504-file corpus against the pinned manifest before inventory. Counts are report occurrences, not unique SQL strings. Isolated means unrelated earlier statements were not replayed; blocked occurrences were not executed and are not support evidence. The CI artifact retains the raw JSONL for each run. |
| Focused verification suites | Core planner, runtime library/integration, API, and inventory results in local-only, Git-ignored `target/sql-verification-20261202/STATUS.md` | Core 380; runtime library 96 and runtime integration 269 passed after the shared published-input fence change; inventory 60 passed / 3 ignored; API 470 passed in an earlier run before that fence change | Bounded evidence; the latest API behavior with the shared fence still requires remote CI. These totals do not close the twelve-item goal or imply general SQL support. |

The pull-request/manual workflow `.github/workflows/sql-corpus-inventory.yml`
downloads and verifies the pinned archive, runs the exact ignored inventory,
checks that report rows and summary counts agree, and uploads the raw JSONL as
`sql-corpus-inventory-<run-id>-<attempt>` even when the job fails. This is
inventory evidence, not SQL certification. Local report paths in this
document are inline code because `target/` is ignored by Git and is not
available to pull-request readers.

The owning verification report records the official source archive as DataFusion commit
`7d3835c71f30cbd3c3ae4041732267f1f453097a`, downloaded from its commit-pinned
codeload URL; its archive SHA-256 is
`834617ffbc71fe94e6e8a19df377ec11afffc5f8457b31b6918ea554b34d2c3a`. The
source-file manifest SHA-256 is
`e5852e6fb863941fd7eb1229d2a09458d473c6c733786d4cb5d4a0927f0d3573` and pins
the exact 504 `.slt` paths and contents relative to the pinned upstream checkout
root. The ignored inventory strips the fixed
`datafusion/sqllogictest/test_files/` prefix when checking the extracted
`test_files` directory. It verifies this manifest and corpus before executing
any case. This per-file manifest is not a single digest of the complete source
tree. The locally inspected repository HEAD was
`48af76d3c04e597592cddfd083e554dacc7dd98d`; this identifies the documentation
working tree only and is not evidence that the upstream checkout or every
uncommitted change has that identity. The gated report records the inventory
run after exact manifest validation of the extracted `test_files` layout.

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
| Grouping; `SUM`, `COUNT`, `MIN`, `MAX`, `AVG` | **Supported**, validated key/type/nullability shapes | Planner [view_plan/mod.rs](../../crates/velorix-core/src/view_plan/mod.rs); API admission [view_admission.rs](../../crates/velorix-api/src/view_admission.rs) | [sql_combination_conformance.rs](../../crates/velorix-runtime/tests/sql_combination_conformance.rs): 194 accepted / 20 left-aggregate cases unsupported | `rest_composite_and_global_aggregates_survive_restart_and_final_retraction` in [tests.rs](../../crates/velorix-api/src/tests.rs) | Named API case verifies restart | Representative retraction covered. No blanket evidence for arbitrary types, expressions, or all accepted combinations. |
| Two-relation inner join with aggregation | **Supported**, narrow validated shapes | Core [view_plan/mod.rs](../../crates/velorix-core/src/view_plan/mod.rs); API [view_admission.rs](../../crates/velorix-api/src/view_admission.rs) | [sql_combination_conformance.rs](../../crates/velorix-runtime/tests/sql_combination_conformance.rs); runtime [materialized_view_runtime.rs](../../crates/velorix-runtime/tests/materialized_view_runtime.rs) | `rest_two_relation_join_view_materialized_output_survives_api_restart` in [tests.rs](../../crates/velorix-api/src/tests.rs) | Named REST case verifies restart | Internal retractions appear in fixtures; API late-data evidence is incomplete. Generic join DAG remains **Planned**. |
| Outer join and typed join projection | **Supported**, bounded validated forms | Core planner [view_plan/mod.rs](../../crates/velorix-core/src/view_plan/mod.rs) and API [view_admission.rs](../../crates/velorix-api/src/view_admission.rs) | [typed_join_project_runtime.rs](../../crates/velorix-runtime/tests/typed_join_project_runtime.rs) | Named API cases in [tests.rs](../../crates/velorix-api/src/tests.rs) | API restart evidence exists for bounded families | Runtime retractions are covered; full corpus/API lifecycle proof is missing. |
| Event-time `TUMBLE`, `HOP`, `SESSION` | **Supported** by public default policy within validated constraints | Default policy [view_admission.rs](../../crates/velorix-api/src/view_admission.rs); `public_1_0_admits_event_time_window_sql_by_default` in [tests.rs](../../crates/velorix-api/src/tests.rs) | Runtime integration 269 passes include TUMBLE/HOP full-row published correction, source Reject/Drop unchanged, undo/restart/hash/encoding fences; window/DAG corpus 13 tests passed | `rest_hopping_window_advanced_aggregate_view_survives_api_restart` and `public_three_stage_aggregate_filter_projection_survives_late_insert_and_restart` | Named public three-stage old-time insert/restart verified | Public downstream published event-time/frontier contract remains unimplemented; do not infer it from runtime correction evidence or the named API case. |
| Analytic `OVER` (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, navigation) | **Planned / gated**; default policy is experimental | `PublicViewFeaturePolicyV1::default` and rejection tests in [view_admission.rs](../../crates/velorix-api/src/view_admission.rs) and [tests.rs](../../crates/velorix-api/src/tests.rs) | `analytic_window_frames_navigation_materializes_and_restores` in [materialized_view_runtime.rs](../../crates/velorix-runtime/tests/materialized_view_runtime.rs) | Default API rejects experimental surface; enabled-policy E2E evidence is pending | Runtime checkpoint evidence exists for bounded navigation | Enabled analytic-window late-data API behavior is unverified. |
| Multi-view / general dependency DAG and composed windows | Named three-stage case **Supported**; general DAG **Planned** | Admission code in [view_admission.rs](../../crates/velorix-api/src/view_admission.rs) | The original 35-case window/DAG corpus classifies `three_stage_window_dag_propagates_late_insert_and_post_restart_update` as Supported, not RunnerError | `public_three_stage_aggregate_filter_projection_survives_late_insert_and_restart` verifies the named aggregate/filter/projection API flow | Named three-stage runtime and API cases cover restart | Arbitrary depth/branching and downstream published event-time/frontier API semantics remain open. |
| Recursive CTE, interval join, temporal/as-of join | **Supported** only for narrow grammars; general variants **Planned/Unclassified** | Validators in [view_plan/mod.rs](../../crates/velorix-core/src/view_plan/mod.rs) | Focused tests in [materialized_view_runtime.rs](../../crates/velorix-runtime/src/materialized_view_runtime.rs) | Narrow lifecycle cases in [tests.rs](../../crates/velorix-api/src/tests.rs) | Focused restart tests exist | Representative retraction covered. Arbitrary recursion, inequalities, temporal functions, and larger graphs remain unverified, not excluded. |
| DataFusion SQLLogicTest public suite | **Planned qualification**, not excluded from product scope | [datafusion_slt_inventory.rs](../../crates/velorix-runtime/tests/datafusion_slt_inventory.rs) classifies statement occurrences | [datafusion_slt_adapter.rs](../../crates/velorix-runtime/tests/datafusion_slt_adapter.rs) has an ignored adapter integration | Whole-suite API replay is missing | Whole-suite restart replay is missing | Report counts are occurrences, not unique SQL. Pass/isolated/rejected/blocked are not a general support score. |
| Product-input `DELETE` | **Outside product by explicit decision** | Public input accepts schema-bound ingestion; SQL view admission has no input-DELETE contract | Internal signed multiplicity/retractions remain runtime semantics | No API promise for SQL `DELETE` input | No SQL `DELETE` recovery contract | Keep product-input DELETE excluded. Internal retraction is tested runtime behavior and is not a business-domain SQL feature. |
| Jar/compiler-based view creation, external execution, or deployment | **Outside product by explicit architecture constraint** | Views are admitted into the internal materialized-view runtime | Internal runtime evidence only | No external compiler/runtime deployment API | Restart recovers metadata and storage checkpoints | Do not add such an execution path. This exclusion does not narrow SQL grammar or excuse unclassified corpus cases. |

## Exact reproduction

Run from the repository root with an adequate disk budget. Commands below are
serialized; do not run the large official inventory concurrently with Cargo
builds. Use `CARGO_TARGET_DIR=target` to reuse the repository target directory.

```sh
git rev-parse HEAD
CARGO_BUILD_JOBS=1 CARGO_TARGET_DIR=target cargo test --locked -p velorix-runtime --test sql_combination_conformance -- --nocapture
CARGO_BUILD_JOBS=1 CARGO_TARGET_DIR=target cargo test --locked -p velorix-runtime --test sql_window_combinations -- --nocapture
CARGO_BUILD_JOBS=1 CARGO_TARGET_DIR=target cargo test --locked -p velorix-api public_1_0_admits_event_time_window_sql_by_default
CARGO_BUILD_JOBS=1 CARGO_TARGET_DIR=target cargo test --locked -p velorix-api rest_composite_and_global_aggregates_survive_restart_and_final_retraction
```

The two integration tests above reproduce the fixed generated corpora. The API
commands are focused admission/lifecycle spot checks, not full feature-matrix
verification. Latest measured totals and the additional API three-stage case
are recorded in the local-only, Git-ignored
`target/sql-verification-20261202/STATUS.md`.

For upstream inventory, download the verified commit archive (not a moving
tag), verify the archive SHA-256, then extract it at the expected path. The
ignored inventory verifies the exact 504-file set and contents against its
pinned manifest before executing any case. Choose a new report path; the
inventory refuses to replace an existing report:

```sh
set -eu
test ! -e target/datafusion-slt-55.1.0/pinned
mkdir -p target/datafusion-slt-55.1.0/pinned target/sql-verification-20261202
curl -fL --retry 3 \
  https://codeload.github.com/apache/datafusion/tar.gz/7d3835c71f30cbd3c3ae4041732267f1f453097a \
  -o target/datafusion-slt-55.1.0/datafusion-7d3835c71f30cbd3c3ae4041732267f1f453097a.tar.gz
printf '%s  %s\n' \
  834617ffbc71fe94e6e8a19df377ec11afffc5f8457b31b6918ea554b34d2c3a \
  target/datafusion-slt-55.1.0/datafusion-7d3835c71f30cbd3c3ae4041732267f1f453097a.tar.gz \
  | shasum -a 256 -c -
tar -xzf target/datafusion-slt-55.1.0/datafusion-7d3835c71f30cbd3c3ae4041732267f1f453097a.tar.gz \
  -C target/datafusion-slt-55.1.0/pinned --strip-components=1
VELORIX_SLT_REPORT="$PWD/target/sql-verification-20261202/official-rerun.jsonl" \
  CARGO_BUILD_JOBS=1 CARGO_TARGET_DIR=target \
  cargo test --locked -p velorix-runtime --test datafusion_slt_inventory \
  runner::inventory_runner::official_suite_inventory -- --ignored --exact --nocapture
```

The exact test filter is `runner::inventory_runner::official_suite_inventory`;
with `--exact`, a shortened filter runs zero tests. The inventory must find the
pinned `test_files` directory and receive a new `VELORIX_SLT_REPORT` path. The SQLLogicTest adapter test is also
ignored and requires `DATAFUSION_SLT_ROOT`; it is not a substitute for the
official inventory. Preserve reports and record commit/tree digest, command,
Cargo.lock identity, and exact status counts. Never count isolated cases as
ordinary execution passes.

## Active SQL completion goal checklist (12 items)

The following items preserve the twelve requirements of the active goal.

1. [ ] **Scope:** establish the entire authorized SQL scope. Product-input `DELETE` and jar/compiler execution or deployment remain explicit exclusions. EXPLAIN/vendor-plan assertion scope is pending the user decision; keep it unclassified and do not mark it outside product. Hard SQL cannot be removed from scope to close the goal.
2. [ ] **Session:** replay settings, conditional execution, connections, ordered setup, CREATE/DROP/recreate and expected errors; verify state after failed statements rather than skipping prerequisites.
3. [ ] **Input:** cover multiple explicit relation schemas and ingest, including key/type/nullability contracts and internal retractions; keep public input `DELETE` excluded.
4. [ ] **Multi-rel / CTE:** complete generic multiple-relation and CTE behavior with admission, runtime, restart, and fail-closed evidence.
5. [ ] **External fixtures:** load required CSV/Parquet and other applicable fixtures from isolated, pinned local sources with faithful schemas and NULL semantics; do not access existing user data or live cloud archives. Record fixture identities and digests.
6. [ ] **Result / error:** compare materialized results with the original expectations and independent oracle, preserving types, NULLs, duplicates, sorting, value-wise formats and hashes; confirm expected errors originate from the target SQL.
7. [ ] **Engine gaps:** resolve observed combination and official-corpus gaps, including the 20 unsupported left-aggregate combinations; record each as supported, planned, or an explicitly decided product exclusion.
8. [ ] **Generic DAG:** complete generic dependency graph behavior across depth and branching, including propagation, restart, update, and retraction; named two/three-stage cases alone do not close this item.
9. [ ] **Public admission:** route required capabilities through the common public admission/runtime path; integrate needed test-only published-view helpers or remove redundant ones and migrate their meaningful tests. Verify default and configured policies. The named aggregate/filter/projection three-stage API case now passes; downstream published event-time/frontier admission is not implemented.
10. [ ] **API lifecycle:** verify admission through materialized output, restart, and late data at API level for all in-scope families. Current API total is 470 passed / 1 ignored, including the named three-stage old-time insert/restart flow; this does not close the full matrix.
11. [ ] **Storage / performance:** verify checkpoint publication failures, actual applicable storage adapters, recovery and correction retries; measure initial computation, reused reads, CPU, memory and S3 logical calls for the completed SQL scope.
12. [ ] **Docs / CI:** reconcile evidence against final code and satisfy all required gates before declaring the active goal complete. After the shared published-input fence change, runtime library (96), runtime integration (269), and workspace all-target clippy `-D warnings` passed. Final fmt check passed. CI-style `cargo deny check -W unmaintained` passed; dependency-governance manifest validation passed using the existing `target/debug/velorix-cli` against the same cargo-deny diagnostics (15 duplicate and 5 unmaintained warnings matched configured exceptions; no CLI rebuild). API 470 is from before the shared fence change; current fence API verification awaits remote CI. Remote CI has not run. Do not call the whole CI passed or declare the goal complete.

Do not declare the active goal complete by narrowing it to currently bounded
families. Unsupported in-scope SQL remains Planned/Unclassified until its gap
is implemented and verified. This document does not claim that all SQL is
currently supported.
