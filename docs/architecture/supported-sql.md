# Supported materialized-view SQL

**Current evidence snapshot: 2026-12-03.** This is the canonical SQL
admission contract for `POST /v1/views`; the capability matrix below records
bounded evidence and current qualification gaps, not general SQL compatibility.
It is deliberately narrower than parser acceptance and than SQL accepted by a
read-only query over an already materialized output. A view is admitted only
when registered input catalogs resolve, output-schema derivation succeeds, a
typed `VelorixLogicalViewPlanV1` is built, the native runtime accepts it, and
public-policy checks pass. Unsupported SQL or view shapes fail closed with a
clear 4xx admission error; there is no source-recomputation fallback.

The local verification evidence is recorded in
`target/sql-verification-20261202/STATUS.md` (local-only; ignored by Git):
core planner tests passed 380; runtime library/integration tests passed 96/269;
inventory passed 60 with 3 ignored; 9 SQL-combination tests passed with 194 of
214 cases accepted and 20 left-aggregate cases unsupported; the 35 window/DAG
cases ran in 13 passing tests, including the three-stage case as Supported;
and API tests passed 470 with 1 ignored in the earlier run before the latest
shared published-input fence change. The official report
`target/sql-verification-20261202/official-corpus-gated.jsonl` (local-only;
ignored by Git)
records 1 pass, 3 isolated passes, 50 admission rejections, and 15,119 blocked
occurrences; all 504 files parsed successfully. Isolated passes and blocked
occurrences do not establish ordinary end-to-end support. These bounded
results do not claim that all SQL is supported. Core 380, inventory 60/3,
SQL-combination 9, window/DAG 13, and API 470/1 are from before the final
shared fence validation; runtime 96/269 and clippy were rerun after it.

Workspace `cargo fmt --check` and
`cargo clippy --workspace --all-targets -- -D warnings` passed. The CI-style
`cargo deny check -W unmaintained` passed. Dependency-governance manifest
validation also passed using the existing `target/debug/velorix-cli` against
the diagnostics from that cargo-deny run: 15 duplicate and 5 unmaintained
warnings matched the configured exceptions; no new CLI build was performed.
After the shared published-input fence change, runtime library 96 tests,
runtime integration 269 tests, and workspace all-target clippy
`-D warnings` passed. API 470 is from the earlier run; the latest API behavior
with this fence still requires remote CI. Final `cargo fmt --check` passed;
remote CI has not run. This is not a whole-CI-pass claim.

EXPLAIN/vendor-plan assertions remain an unresolved scope question. They are
not classified as outside product pending the user's decision.

The reproducible corpus inventory, feature scope, evidence boundaries, and
completion gates are maintained in
[`sql-coverage-plan.md`](sql-coverage-plan.md).

The CI workflow calls `.github/workflows/sql-corpus-inventory.yml` for pull
requests, main pushes, and manual CI runs. The inventory workflow can also run
manually; it retains its raw JSONL as the
`sql-corpus-inventory-<run-id>-<attempt>` artifact, including on failure. The
ignored local report paths above are evidence from the named local snapshot;
the CI artifact is the reviewable report for each workflow run. Inventory
counts do not certify general SQL support.

The SQL matrix describes public admission in configured server mode. Configured
startup defaults authoritative relation ingest on, which makes new views
demand-managed; the `StandingRuntime` execution-mode label does not mean eager
materialization. Low-level `ApiState` construction is Legacy until explicitly
configured. Event-time windows are enabled by default; analytic `OVER` families
are experimental by default. `VELORIX_EXPERIMENTAL_ADVANCED_VIEW_FEATURES=true`
enables both policies, subject to each family's validated SQL subset. The rows
identify the exact admission boundary; they do not imply general SQL,
full dependency-DAG, or benchmark qualification. Read-time DataFusion remains a
separate, policy-bounded query over published output and is not a general
source-query or view-admission path.

## Product flow

1. `POST /v1/relations` registers an explicit relation schema and key.
2. An ingest endpoint validates schema-bound rows and commits an ingest epoch.
3. `POST /v1/views` resolves registered schemas and admits a typed native plan.
4. In configured authoritative mode, new-view materialization is deferred;
   queries and explicit backfill advance bounded demand work. Legacy mode
   retains eligible eager ingest updates. Existing eager checkpoints keep their
   behavior.
5. The view query endpoint reads published output, never source batches. A
   demand query may return `202 Accepted` while required work remains or is
   paused/yielded; `200 OK` means the requested step/scope is complete at its
   declared cut, not necessarily that the whole view is complete.

New authoritative declarations carry a deferred `backfill_required` lifecycle
reason even for empty input, but a query can advance demand materialization
without an explicit backfill request. For Legacy declarations, historical
backfill requirements follow the existing lifecycle path. `backfill_required`
is progress/lifecycle metadata, not a statement that explicit backfill is the
only way to materialize the view.

## Authoritative relation-ingest operational mode

The SQL capability table below is unchanged by authoritative relation ingest.
When `VELORIX_API_AUTHORITATIVE_RELATION_INGEST=1`, the API requires a metadata
service with the relation-ingest capability and a non-empty, stable
`VELORIX_RELATION_INGEST_OWNER_ID`. For each accepted relation batch, the
feature-gated path obtains relation-scoped authority, reserves the range,
writes a bounded staging object, and publishes it through metadata. The native
runtime then applies the published relation batch. During checkpoint
persistence, validated input coverage is persisted. On restart recovery, the
replay frontier and checkpoints drive a fresh capture and validation of the
relation source cut from Meta.

This authoritative mode intentionally accepts exactly one relation batch per
request. A multi-batch request fails closed; atomic multi-batch publication is
not claimed. With the gate off, the legacy object-store admission path remains
in effect. This is implementation and focused-test evidence, not evidence of a
current live K8s deployment.

## Admission matrix

"Default public" means the SQL family is admitted through the configured
public API with its default feature policy; it does not specify eager versus
demand materialization. Configured server startup defaults authoritative ingest
and demand-managed new views. Low-level test/state constructors can remain in
Legacy mode unless configured.
“Experimental-gated” requires `experimental_advanced_view_features=true`.
“Internal but publicly unreachable” means a runtime test exists but public
schema derivation/admission does not expose it; it is not a product capability.
“Default public path; API E2E/restart verification pending” means the default
API can reach the validator and runtime, but an API
admission-to-materialization-to-restart test has not yet supplied end-to-end
evidence for that family.

`VELORIX_EXPERIMENTAL_ADVANCED_VIEW_FEATURES=true` enables analytic-window
admission and also enables event-time-window policy (already enabled by default).
With the default feature policy, analytic-window families remain gated. The
typed two-input join projection family below uses the default admission path
and does not require this flag.

| SQL family | Status | Exact bounded scope / evidence |
| --- | --- | --- |
| Filters and projections | Default public | One registered relation, key-preserving direct projection plus bounded `WHERE` predicates. `filter_project_*` plan tests and REST tests in `crates/velorix-api/src/tests.rs`. |
| Computed Int64 projections | Default public | Registered Int64 columns/literals and the admitted deterministic arithmetic, casts, `abs`, `greatest`/`least`, `coalesce`, `CASE`, and `if` forms. Output key, type, and nullability must match the derived schema. `filter_project_sql_accepts_computed_int64_projection`. |
| `SELECT DISTINCT` | Default public | Only when the output has a valid, non-duplicated output key; `DISTINCT ON` is rejected for filter/project views. The plan tests at `view_plan.rs:775` through `:887` cover admitted and rejected key shapes. |
| Same-relation distinct set operations | Default public | `UNION DISTINCT`, `INTERSECT DISTINCT`, and `EXCEPT DISTINCT` only for validated filter/project branches over one relation with compatible direct projections; `ALL`, cross-relation branches, and unsupported computed branches fail closed. `filter_project_union_distinct_same_relation_lowers_to_filter_project_plan`, `filter_project_intersect_distinct_same_relation_lowers_to_filter_project_plan`, `filter_project_except_distinct_filtered_left_lowers_to_left_and_not_right`, and `rest_filter_project_union_distinct_view_materializes_outputs`. |
| Bounded CTE / derived sources | Default public | Identity or single-source filter/direct-projection CTE and derived-table forms only, when required key/value/order/predicate columns remain traceable to catalog columns. They are not general, recursive, or multi-source subqueries. `filter_project_sql_accepts_identity_cte_source_filters`, `filter_project_sql_accepts_derived_table_source_filters`, and `rest_filter_project_derived_table_view_materializes_outputs`. |
| Grouping and basic aggregates | Default public | Typed group keys plus `SUM`, `COUNT(*)`, `COUNT(column)`, `MIN`, `MAX`, `AVG`; global aggregation is limited to the admitted count shape. `single_key_aggregate_*` and `rest_composite_and_global_aggregates_survive_restart_and_final_retraction`. |
| `COUNT(DISTINCT column)` | Default public | One supported aggregate input, including documented join restrictions; no multi-column or other distinct aggregates. `rest_two_relation_join_count_distinct_view_materializes_outputs`. |
| `HAVING` and aggregate `FILTER` | Default public | Must bind exactly to a projected aggregate/admitted input. `rest_aggregate_having_view_materializes_outputs` and `rest_two_relation_join_having_view_materializes_outputs`. |
| Latest / arg extrema | Default public | One `arg_min(value, ordering)` or `arg_max(value, ordering)`, grouped by the input primary key. `latest_by_key_*` plan tests. |
| Top-K | Default public | `ORDER BY` plus literal positive `LIMIT`/`FETCH`, optional literal non-negative `OFFSET`; public limit is 1,000. |
| Inner join | Default public | Two registered inputs with validated equality/key restrictions and admitted aggregate/project shapes. `rest_two_relation_join_view_materialized_output_survives_api_restart`. |
| Typed two-input join projections and post-join filters | Default public path; API E2E/restart verification pending | One INNER, LEFT, or FULL equijoin; direct and typed computed projections may reference either input, and a typed boolean `WHERE` filters joined rows. FULL JOIN derives its internal coalesced equality key independently of projected payload columns. Runtime coverage: `computed_join_projection_filter_retractions_and_restart_use_join_deltas`, `full_join_output_key_tracks_coalesced_key_after_computed_projection`, and `full_join_payload_only_projection_preserves_values_and_multiplicity`. |
| Outer joins | Default public | Narrow left/right grouped forms and a narrow full join with the required coalesced key; raw/general outer joins are rejected. `rest_left_join_left_group_key_view_materializes_unmatched_left_rows` and `rest_right_join_swaps_operands_and_materializes_unmatched_right_rows`. |
| Self join | Default public | Two aliases of one relation, one non-primary scalar equality, global `COUNT(*)` only. `rest_self_join_atomic_fanout_survives_restart_replay_and_final_retract`. |
| Semi / anti join | Default public | Direct correlated `EXISTS`/`NOT EXISTS` equality over two single, non-null scalar primary keys; not general subquery support. `correlated_exists_*` and `rest_exists_and_not_exists_views_survive_restart_and_match_transitions`. |
| Three-way join | Default public | Exactly three inputs, left-deep inner joins, complete composite-PK equalities, root-PK projection/grouping, and one `COUNT(*)`. `rest_three_input_composite_pk_join_uses_binary_dag_and_survives_restart`. |
| Cross join | Default public | Specifically validated two-input cross-join projection (`validate_supported_cross_join_sql`), not general join composition. `rest_join_families_materialize_retract_and_restart` checks all Cartesian pairs, API-state restore and post-restore retraction. |
| Event-time windows | Default public, bounded | `TUMBLE`, `HOP`, and `SESSION` over the validated aggregate shape and declared event-time/watermark contract. Latest runtime integration verifies TUMBLE/HOP full-row published corrections, output schema hash and membership fences, unchanged source `Reject`/`DropWithEvidence`, undo, same-version restart, and encoding fences. `tumbling_event_time_aggregate_sql_accepts_subsecond_interval_units` and `rest_hopping_window_advanced_aggregate_view_survives_api_restart`. |
| Three-stage aggregate/filter/projection | Named path verified; general DAG remains planned | Window/DAG corpus classifies the original three-stage case as `Supported`, not `RunnerError`. `public_three_stage_aggregate_filter_projection_survives_late_insert_and_restart` passed in the API run before the latest shared fence change; latest-fence API verification awaits remote CI. Downstream published event-time/frontier semantics remain unimplemented; arbitrary multi-stage late correction is not established. |
| Recursive CTE | Default public | The default API reaches the narrow positive `UNION DISTINCT` fixpoint grammar; arbitrary recursive SQL is rejected. Two-CTE definitions are admission-validated, but execution follows the first CTE because the outer query selects only it. Restore recomputes and validates that reachable closure. Runtime evidence: `recursive_cte_materializes_closure_exactly_across_retract_restart_and_fail_closed`; API admission-to-materialization-to-restart evidence: `rest_recursive_cte_outer_first_ignores_disjoint_second_cte_across_restore` (disjoint second-CTE input is excluded from output). |
| Interval join | Default public | Two-input inner overlap with exact strict endpoint comparisons and bounded projection, with no grouping or `HAVING`. Runtime evidence: `interval_join_materializes_overlap_retraction_and_restart`; public API evidence: `rest_join_families_materialize_retract_and_restart`, including disjoint/touching intervals, API-state restore and post-restore retraction. |
| Temporal/as-of join | Default public | The default API can reach the bounded two-input temporal/equality/projection validator/runtime. Runtime evidence: `temporal_join_materializes_asof_match_and_retracts`; API restart/retraction evidence: `rest_temporal_asof_join_materializes_retracts_and_restores`. |
| Percentile and median | Default public | Grouped `median`, `percentile_disc`, and `percentile_cont` use direct Int64 input columns and validated numeric literal percentiles in `[0, 1]`; global median, string/Decimal128 inputs, and invalid percentile shapes/types fail closed during admission. They are not supported in join output-schema construction. Public factory evidence: `rest_grouped_median_and_percentiles_materialize_and_survive_api_restart`; rejection evidence: `rest_percentile_admission_rejects_global_invalid_and_non_int64_inputs`; runtime evidence: `percentile_aggregates_are_exact_across_retract_and_restart`. |
| `ROW_NUMBER`, `RANK`, `DENSE_RANK` | Experimental-gated | One relation with validated partition/order/tie-breaker and bounded rank-filter form. Default admission returns an explicit experimental-disabled error; `public_1_0_rejects_experimental_view_surfaces_by_default`. |
| Scalar aggregate subquery filter | Default public | Narrow two-input outer comparison against one unfiltered inner global `SUM`, `COUNT`, `MIN`, `MAX`, or `AVG` (including `COUNT(*)`), not arbitrary subqueries. The public factory dispatches `ScalarAggregateFilter`; API evidence: `rest_scalar_aggregate_modifier_admission_and_plain_matrix`. This does not broaden standalone global aggregate views beyond `COUNT(*)`. |
| Analytic navigation frames | Experimental-gated; API end-to-end evidence pending | `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, and `NTH_VALUE` with the bounded ROWS grammar are admitted when `VELORIX_EXPERIMENTAL_ADVANCED_VIEW_FEATURES=true`; default admission rejects `OVER`. Runtime coverage: `analytic_window_frames_navigation_materializes_and_restores`. The flag also enables event-time admission, which is enabled by default. |

<a id="event-time-windows-and-bounded-corrections"></a>

## Event-time windows and correction retention

The following describes the verified core/runtime/API window contract; this is
not a live deployment claim. See the example requests in
[the local guide](../how-to.md#event-time-windows-with-unlimited-lateness).

Both the existing table-function form and the projected window-alias form use
the same native admission/runtime path. For a registered `purchases` relation
with primary key `user_id`, declared Int64 nanosecond event time `event_time`,
and Int64 business value `amount`, use this alias form. Signed multiplicity is
maintained internally and is not a public relation column:

```sql
SELECT TUMBLE(INTERVAL '60 seconds') AS window, user_id,
       SUM(amount) AS total_amount, COUNT(*) AS event_count
FROM purchases
GROUP BY window, user_id
```

`HOP(INTERVAL '30 seconds', INTERVAL '60 seconds')` replaces `TUMBLE(...)`
for 30-second slides over 60-second windows. Normal mode also accepts
`SESSION(INTERVAL '30 seconds')` as the projected window alias; it uses the
declared event-time column and a 30-second session gap. The projected window and key must
precede the aggregates, and `GROUP BY` must reference the window alias and key
exactly once. The alias normalizes to flat `user_id`, `window_start`,
`window_end`, and aggregate output columns. It does **not** return a `window`
struct or support `window.start`/`window.end` access. The equivalent legacy
form explicitly projects and groups `window_start`/`window_end` from
`TUMBLE(purchases, event_time, INTERVAL '60 seconds')`.

Window grouping currently requires the registered relation's single scalar
primary key. An arbitrary business column, such as `category` when the key is
`order_id`, is not supported as the grouping key. The admitted aggregate shape
supports `SUM`, `COUNT(*)`, `COUNT(column)`, `MIN`, `MAX`, and `AVG`; value
aggregates and `COUNT(column)` must use the same admitted input value column.
The Int64 example above fits that shape; the general aggregate matrix does not
imply arbitrary types, expressions, or multiple value columns in windows.

`POST /v1/views` accepts optional `correction_horizon_ns` (also
`correctionHorizonNs`), a strictly positive signed 64-bit nanosecond duration.
It maps to `LateRowPolicy::CorrectWithinHorizon { horizon_ns }` in the typed
plan. Despite the retained names, this duration controls hot-state retention,
not an admission cutoff. For new public compatible `TUMBLE`/`HOP` views,
omission/null selects this policy with `horizon_ns = window_size_ns` (one
window width, not the HOP slide). Correction mode is limited to `TUMBLE` and `HOP`
without Top-K; `SESSION`, Top-K, and non-window correction requests fail closed
during admission. Ordinary `SESSION` and window Top-K keep plan policy `None`:
they accept valid late rows with all window state retained. Cold-state correction
configuration remains unsupported for those families. An internal explicit
`Some(LateRowPolicy::Reject)` opts into strict rejection; the enum's `Default`
does not define the meaning of plan `None`.

For effective watermark `W`, hot retention `H`, and a fixed window end `end`,
the runtime behavior is:

| Condition | Behavior in correction mode |
| --- | --- |
| `end > W` | Keep the window open; no published row yet. |
| `W - H < end <= W` | Publish the aggregate and retain correction state; signed inserts/retractions can change the published row. |
| `end <= W - H` | Move correction state out of hot retention only with durable cold state available; keep published output. Load only affected windows to accept valid late corrections. |

Published correction inputs require `output_schema_hash` and exact full-row
membership validation. Same-version checkpoint restart and re-correction are
covered by `published_window_corrections_validate_full_rows_and_restore` and
`published_hop_corrections_update_overlapping_windows_and_restore`. Recovery
compatibility is not guaranteed for older published checkpoints that lack the
required schema hash or full-row membership state. There is no automatic
migration and the runtime does not guess a missing hash. This evidence covers
same-version restart only.

Window-end age controls state placement, not correction eligibility in the
verified runtime. Valid late rows can be applied beyond hot retention when the
affected state is available or successfully recovered, including HOP rows
affecting both hot and cold targets with atomic updates. The accepted batch's
watermark advances publication and hot-state retention. This runtime evidence
does not establish public downstream published-event-time/frontier semantics.
`AdmitWithinAllowance` instead delays finalization rather than correcting
already published fixed windows.

Every window input batch must carry explicit `event_time_watermark` metadata
matching the relation's declared event-time column. Per-partition watermarks
must be monotonic, and `max_observed_event_time_ns` must cover the batch's
actual maximum event time. The effective watermark is the minimum across
tracked input partitions. Correction mode also requires that this effective
global watermark never fall below its previously committed value. An unseen
partition must not introduce a watermark below the committed global watermark;
such an input fails closed during preflight before source writes. Per-partition
monotonicity alone does not satisfy this global requirement. Missing progress
from a tracked partition can pin closure/expiry; this does not make the
required watermark field optional on window input batches.
There is no automatic wall-clock/idle-partition advance promised here.

In configured authoritative demand mode, ingest acknowledgement covers
authoritative source publication; it does not mean demand-managed view output
has been materialized. Queries/backfill advance that work and may report
`202 Accepted` while it remains incomplete. The synchronous materialized
acknowledgement described by the correction path applies to the eager runtime
path that performs those runtime/checkpoint/dependency steps during ingest; do
not generalize it to the configured demand default. There is no separate public
asynchronous ingest-acknowledgement switch established here.

Correction preflight reads live plans and previously committed frontiers under
per-view guards, without cloning historical state. View creation, ingest, and
backfill share a per-relation admission mutex within one API process to order
activation against source publication within one shared `ApiState`. This new fence is process-local; it
does not establish distributed admission safety across a second API process.
Cross-process safety depends on the existing metadata protocol and is not
verified by this extension's local fence.

An internal retention contract may keep hot state longer; it must not introduce
a lateness cutoff. Hot-state eviction is not an output TTL: materialized historical rows
remain queryable after their state moves to cold storage. Hot retention therefore
does not bound total output storage, open-window cardinality, or all retained
state under a stalled watermark. The legacy `StateRetentionContractV1` does
not by itself prove that every closed window's state is released; correction
mode requires durable affected-window recovery before hot eviction. Policy,
retained state, and published output belong to checkpoint recovery; no source
full-recomputation or DataFusion fallback is added. Older stored explicit
correction policies retain their wire identity but acquire unlimited-lateness
semantics; state discarded by an older runtime needs recovery evidence before
that compatibility path is considered complete. Stored `None` keeps its absent
representation and now accepts late rows with retained state.

The optimization targets affected-window state and output deltas. `EpochCommit`
still includes published output batches, and full published-snapshot
construction/serialization may remain necessary. Do not infer whole-epoch
O(affected windows), bounded total snapshot cost, or benchmark improvement from
this contract alone.
Published output remains in memory and subject to the existing 8 MiB snapshot
cap. That output-cardinality limit is not a lateness limit.

Immutable cold objects use a key namespace intentionally excluded from legacy
garbage collection. Archive versions remain retained without GC until traversal
of references from retained standing checkpoints is implemented and verified.
Disk/object storage therefore grows with window history and corrections. This
does not guarantee source retention under an external TTL or storage lifecycle
policy; external deletion remains outside this retention contract. The full
snapshot and published-output memory baseline remains unchanged.

Cold-state recovery fails closed on availability or integrity errors: missing
cold state returns HTTP 503, and corrupt cold state returns HTTP 400. Neither
failure is based on the age of an otherwise valid late row.

Source evidence: `normalize_projected_event_time_window` and
`validate_supported_tumbling_window_sql_with_policy` in
`crates/velorix-core/src/view_plan/mod.rs`, `CreateViewRequest` in
`crates/velorix-api/src/lib.rs`, admission in
`crates/velorix-api/src/view_admission.rs`, and the correction path in
`crates/velorix-runtime/src/materialized_view_runtime/event_time_window.rs`.
Focused planner fixtures are
`projected_event_time_window_alias_uses_flat_boundary_schema`,
`projected_event_time_window_alias_fails_closed`, and
`correction_policy_requires_positive_hot_retention_and_fixed_windows_only` and
`correction_policy_lowering_preserves_sql_identity_and_absent_policy`.
Latest final-fence verification: runtime library 96 passed, runtime integration
269 passed, and workspace all-target clippy `-D warnings` passed. Runtime
integration includes TUMBLE/HOP full-row published corrections, unchanged
source Reject/Drop behavior, transactional undo, restart, hash, and encoding
fences. The API 470 total and core planner 380 total are from the earlier
pre-fence run; latest fence API verification awaits remote CI. Runtime evidence
also includes:

- `late_correction_hop_hydrates_only_expired_fanout_atomically`: targeted cold hydration and atomic HOP fanout.
- `cold_correction_exports_bounded_chunks_and_keeps_pending_rows_in_rollback_checkpoint`: bounded chunk export and rollback state.
- `cold_correction_expired_extrema_avg_missing_corrupt_and_fault_rollback` and `late_correction_boundary_noop_last_retraction_and_checkpoint_validation`: cold-state integrity, failure rollback, and checkpoint validation.
- `cold_correction_legacy_expired_auxiliary_state_replays_only_requested_window`: legacy replay scoped to the requested window.
- `legacy_none_accepts_unlimited_late_tumble_hop_session_and_top_k`: absent-policy late acceptance across existing families.

Cold restore validates hash, object key, epoch, and program identity before
using archived state. These checks establish affected-window recovery without
a full-source recomputation fallback.

API verification passed 470 tests with 1 ignored. The named public three-stage
aggregate/filter/projection test covers old-time insertion and restart. It does
not implement the public event-time/frontier contract for downstream published
relations. This API total predates the latest common published-input fence;
that fence's API behavior awaits remote CI. Workspace all-target clippy and
the final `cargo fmt --check` passed after the final fence change.
API fixtures
`rest_default_window_far_late_extrema_and_avg_load_only_affected_state` and
`authoritative_default_window_far_late_extrema_and_avg_load_only_affected_state`
verify new-range HTTP 201, idempotent retry HTTP 200, and HTTP 200 query results
with the corrected old window, without an age cutoff. They cover missing cold
state (503), corrupt cold state (400), and identical retry after archive failure
without restarting the API. `rest_far_late_legacy_checkpoint_reconstructs_affected_window`
and `authoritative_far_late_legacy_checkpoint_reconstructs_affected_window`
verify affected-window reconstruction for legacy checkpoints through both
legacy and authoritative ingress. Recovery uses affected window state without
a full-source recomputation fallback. A prior claim of a sparse public
negative-first defect is withdrawn because no public reproducer was verified;
the case remains unqualified rather than a confirmed defect. No multi-API
guarantee or benchmark result is claimed.

## Explicit rejection boundary

The table lists bounded admitted families; omission alone does not establish a
product exclusion. Unsupported view shapes such as arbitrary subqueries,
general navigation frames, recursive forms outside the validated grammar,
unsupported join compositions, four-or-more-input views, unsupported distinct
aggregates, `UNION ALL`, `ROLLUP`/`CUBE`/`GROUPING SETS`, DDL/DML, and multiple
statements fail closed during admission. Query-time SQL is a separate
read-only DataFusion surface over one published output table; it never expands
materialization support. EXPLAIN/vendor-plan assertions remain unclassified
pending the user's scope decision.

The subsequent public API evidence is
`rest_temporal_asof_join_materializes_retracts_and_restores`. It covers only the
narrow [issue #27 ASOF contract](https://github.com/mrchypark/velorix/issues/27):
single UTF8 primary keys, non-NULL supported event-time/output columns, exact
left/right primary-key equality, and the mandatory `WHERE right_pk IS NOT NULL`
guard, including requery after restore and right-side retraction. This completed
evidence supersedes the earlier pending API-fixture note, but does not claim full
ASOF or general temporal INNER JOIN support. These in-process API tests do not
claim a network load test or a cluster rollout.

## Operational boundaries

Recovery is intentionally jarless and no-PVC. A replacement pod must recover
from durable remote object storage plus metadata; node-local storage can support
only a same-host restart and is not replacement-pod durability. The committed
materialized output/checkpoint must be recovered and queried without scanning
source ingest. Production and adversarial proof of that contract remains
pending. Do not introduce PVC-backed view state, package-loaded runtimes, or a
source-query fallback as a shortcut.

GitHub Actions provides build/test/release gates. The GHCR workflow records
digest-pinned image references; SHA-named tags remain mutable and provenance is
disabled, so neither tag spelling nor workflow completion alone is immutable
provenance evidence. Those delivery controls are not evidence that an internal
runtime is a public SQL capability; this matrix and its named tests are the
capability authority. Do not add a Cloud Build path.

## Focused validation

```sh
cargo test -p velorix-core --test view_plan
cargo test -p velorix-runtime --test materialized_view_runtime
cargo test -p velorix-api --lib
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
```

Authoritative paths: `crates/velorix-api/src/view_admission.rs`,
`crates/velorix-api/src/lib.rs` (`MaterializedViewRuntimeFactory`), and
`crates/velorix-core/src/view_plan/mod.rs`. Promote an internal runtime only
after an admission-to-materialization-to-restart API test exists.
