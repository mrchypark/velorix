# Supported materialized-view SQL

## Standalone source-free Constant views

`POST /v1/views` admits bounded source-free `SELECT` and `VALUES` through the
native Constant planner/runtime, without registering an input relation or
supplying input selectors. Output columns and types are derived from the SQL;
no external compiler or source-query recomputation fallback is involved.

- `SELECT` has scalar projections and an optional admitted Boolean `WHERE`.
  A false predicate produces an empty materialized result. Bare projected
  `NULL` requires a supported explicit type, for example
  `SELECT CAST(NULL AS BIGINT) AS n`.
- `VALUES` requires nonempty rectangular rows with compatible column types.
  Duplicates and typed NULLs are preserved as a keyless bag; an untyped NULL
  can take the established column type, but an all-untyped-NULL column is
  rejected. Use supported explicit casts for otherwise differing types.
- Only admitted scalar expressions/types are supported. Source references,
  grouping/aggregate/window shapes, `DISTINCT`, `WITH`, `ORDER BY`, and
  `LIMIT`/`FETCH` are not part of this standalone Constant grammar. Unsupported
  expressions and clauses fail closed; planner/state budgets still apply.
- A published Constant output can be an input to an admitted derived view.
  This bounded path does not establish general SQL or arbitrary DAG coverage.

Declaration records metadata without calculating output or publishing a runtime
checkpoint. First demand computes and publishes under an owner fence, including
an initialized native checkpoint and `NoInputCut`, then activates the view.
An already complete Active view can be read without acquiring a compute owner
only after validating the authoritative Meta pointer, referenced body/payload
and output commitments, NoInputCut, current generation/plan/spec/schema and
full-completion binding. Missing/corrupt state fails closed rather than being
recomputed. An empty source cut alone does not certify completion.

For the tested source-free published DAG, declaration remains metadata-only.
Demand computes the Constant leaf with its `NoInputCut`; each published-input
consumer establishes its own input cut and bootstrap completion proof. A
completed full-scope proof can serve a new validated scope without computing
again. The named API-only cold-reader test preserves owner and checkpoint
identity and validates the page-token scope binding; it covers bounded cases,
not every scope or negative proof combination.

Explicit materialization budgets without authoritative relation ingest are
allowed for a verified Constant view or a verified source-free published
closure: every leaf must be a verified native Constant and each published
edge must match its producer. The exception does not
relax relation-bound admission or permit explicit materialization controls with
an epoch or page token. Query selectors remain validated and run over published
output, not the source SQL.

### Source-free NativeDag VALUES sources

The public API and native runtime support bounded source-free NativeDag plans
over inline `VALUES`, including admitted projections, filters, UNION ALL and
aggregate shapes. Derived aliases and column aliases bind against the typed
VALUES fields. The Constant row type, NULL, duplicate and expression-budget
rules above apply; signed Int64 literals include `-9223372036854775808` and
reject out-of-range magnitudes. NativeDag VALUES expressions additionally reject
UDF and JSON nodes. Unsupported scalar expressions fail closed. Registered-relation
and VALUES sources cannot be mixed in an admitted NativeDag; SQL joins over
VALUES remain unsupported. Admitted continuous-percentile shapes are described
in the table below.

Declaration persists the view specification without creating a runtime, acquiring
an owner or publishing a checkpoint. The first query materializes the literal
bag and returns Arrow output. Published consumers use an actual input cut;
source-free producers can publish a validated no-input proof. Native factory
tests cover duplicates/NULL, exact integer AVG, initial COUNT retraction,
checkpoint restore and no-input proof. The `public_values_*` API tests cover
declaration, published consumers and fresh-ApiState recovery with an in-memory
store. Mixed-source tests are engine-component evidence, not mixed SQL admission.
These checks do not qualify the full SQL corpus, OS restart, storage providers
or performance.

## Shared scalar contracts (bounded)

`LENGTH`, `CHAR_LENGTH` and `CHARACTER_LENGTH` count Unicode characters, return
Int32 and preserve NULL. `NULLIF` has validated Int64, Float64 and Utf8 kernels,
including equal/unequal strings and NULL inputs. Pure Int32 `NULLIF` and other
scalar families are not covered. For `+`, `-`, `*`, `/` and `%`, two bare
NULL operands produce nullable Int64; one bare NULL takes the other operand's
supported numeric type context. Explicitly typed NULL participates in ordinary
type inference and promotion rather than being treated as bare NULL. These
contracts do not establish every CASE NULL-default/type
combination.

Evidence: source112 core139/1 benchmark ignored and typed stages19, followed by
source113 numeric4 with DataFusion typed comparison, Arrow restore, retraction
and late append. The two prior NULL-type corpus failures became isolated passes
in source113; this does not establish faithful session replay. See the
[planner/scalar tests](../../crates/velorix-core/src/view_plan/mod.rs) and
[numeric runtime tests](../../crates/velorix-runtime/tests/typed_numeric_projection.rs).

## Measured evidence and remaining limits

### Bounded anonymous derived sources — source146 native / source148 API

Native admission accepts an anonymous derived `SELECT` over one registered
source in the bounded typed projection/filter and single-input aggregate paths.
Inner and outer filters retain their own column bindings. An anonymous input
does not expose the inner physical relation name or an internal node name as an
outer qualifier. Ambiguous intermediate names, invalid output schemas and
unsupported clauses fail closed; anonymous aggregate `ORDER BY` remains
unsupported. This does not add UNION-to-aggregate or a public general DAG factory.

Source145's full Core planner target passed **390 tests** (0.82s). Source146
changed only the runtime projection fixture's output key; Core production hashes
were unchanged. Source146 passed Core library **139 / 1 benchmark ignored**
(1.61s), runtime library **113** (0.86s), and full materialized integration
**273** (2.86s), plus fmt and workspace all-target Clippy `-D warnings` (1m02s).
The new projection/filter and grouped aggregate cases exercise anonymous and
explicit-alias forms, signed retraction, subsequent append, duplicate-epoch
replay and native Arrow checkpoint restore. The projection uses the inferred
keyless TypedMap output contract. These are not event-time lateness tests.

Source147's single exact default-policy Router HTTP test passed (0.24s), covering
an anonymous filtered projection and singleton `SUM`. It checks JSON/Arrow values
and column names, hidden-weight exclusion, inferred keyless output for these two
shapes, duplicate ingest before/after restore, continued append, and an exact
checkpoint GET after fresh ApiState construction with the same InMemory Meta and
object store. Singleton SUM's empty key does not imply all aggregate outputs are
keyless. Source148 added exact JSON/Arrow output type/nullability assertions;
the full API suite passed **507 tests / 0 failed / 4 ignored**, including that
expanded named test, in **90.36s with one test thread**. Source148 fmt and workspace
all-target Clippy `-D warnings` passed (14.18s), and all 91 source hashes matched
before and after. Backend production/test hashes preserve the earlier native
results above; they are not newly executed source148 native suites. The serial
suite duration is not an HTTP benchmark and is not compared with earlier
parallel-suite times. No OS/Rhiza/S3 restart, event-time lateness, CPU/RSS or
product-performance qualification, general DAG or complete SQL coverage follows
from these results. See
[Core scope tests](../../crates/velorix-core/tests/view_plan.rs),
[native lifecycle tests](../../crates/velorix-runtime/tests/materialized_view_runtime.rs)
and [the named REST test](../../crates/velorix-api/src/tests.rs).

### Earlier adapter and storage evidence

Source142's test adapter inventory passed 154 tests / 6 ignored. Four focused
NULL-order provenance tests passed after source140's RED result of one pass /
three failures; the source141 compile error was corrected before source142.
The test adapter now prepares admitted source-free CTAS SELECT fixtures using
native rows and checks schema and typed bags against independent DataFusion,
including NULL, text, duplicates and empty-result controls. This is fixture
preparation, not product SQL CTAS admission.

The source142 partial diagnostic selected three original occurrences: its
one harness test passed, but SQL outcomes were zero successful, one admission
rejected and two adapter blocked. The UNION fixture was prepared, then its
unaliased derived COUNT-over-UNION query was rejected; both aggregate
VALUES-wrapper setups remained blocked. The partial report records 142 queries
seen, three selected, 139 omitted and 1,946 unscanned raw records, with
qualification false. The selector uses hash-verified frozen records, rejects
includes and stops semantic processing after the last selected record; full
root parsing and preceding visitors remain outside that cutoff. This is not a
stack-safety proof or a new complete 15,173-query corpus result.

Source138's proof-cache fix passed one focused unit test (0.13s) after the
source137 v1 budget-hook regression failed as expected. The v2 test checks
hook-level hit/miss accounting; it does not establish cumulative legacy HTTP
policy behavior end to end. One local Floci S3 cache OFF/ON test passed with
Arrow wire output and saved-state validation. For its three-row, two-view
synthetic fixture, initial logical GETs were 47/20, same-state reuse 17/0,
and the first query after same-process cold `ApiState` construction 17/0;
reuse PUTs were zero in both modes. Constructor capability probes contributed
57 GET, 76 PUT, 19 LIST and 19 delete-stream calls in each mode. Cache
OFF/ON in-process wall times were 346.7/208.2 ms initially, 76.0/27.0 ms
on reuse, 301.5/334.9 ms for construction and 105.7/56.0 ms for the cold
first query. The whole unoptimized test process took 2.38 s with 0.95 s user,
0.12 s system and peak RSS 89,751,552 bytes; these are not per-stage CPU/RSS.
Cache close/reopen and cleanup passed with 1 MiB memory / 8 MiB disk configured;
per-tier hits and physical disk allocation were not measured. This one pair
is not a release-gate, network HTTP benchmark, OS-restart, Rhiza or provider
parity result. Source139 and source143 fmt and workspace all-target Clippy passed
on their respective snapshots; they do not establish new API or corpus results.

Source130's focused new-scope test passed once; its full API suite passed
502 tests / 2 ignored, and fmt and workspace all-target Clippy passed. Source133
API passed 503 tests / 3 ignored, the logical-counter unit test passed, and
one local Floci S3 source-free published-DAG component test passed with Arrow
wire output and saved Arrow readback. The S3 test used Foyer off; its cold
ApiState phase includes constructor capability probes. It uses the same test
process and in-memory metadata, and does not prove process restart or Rhiza
recovery. Source134's single in-process cache OFF/ON S3 fixture pair passed,
including cache close, reopen and cleanup. With 1 MiB memory and 8 MiB disk
configured, logical GET attempts were 47/23 at initial computation, 17/3 on
same-state reuse and 17/3 on the first query after a fresh `ApiState`. Both
constructors made 57 GET, 76 PUT, 19 LIST and 19 delete-stream calls including
capability probes. Disk hits and actual disk allocation were not measured.
These are single-fixture observations, not a 10% release-gate or production
performance result. Source134 also passed two focused negative scope-proof
tests; this does not establish all negative cases. Logical object-store attempts and the
in-process Router timings are bounded observations, not network API benchmarks
or complete CPU, per-phase RSS, SDK-retry or transferred-byte measurements.

Historical source120 manifest SHA-256:
`a039b0cfca380cb59ae678145f1dc1c0543b8d56759e66087671e3549541b895`.
Five focused tests passed, zero failed/ignored (0.54s): declaration without
calculation; first JSON/Arrow output with typed NULLs, duplicates and empty
results; reuse; a cold reader with a different owner ID and API-only role,
local compute disabled, zero factory creates and unchanged pointer/owner;
missing/corrupt payload HTTP rejection without create; foreign-owner and actual
publication-barrier owner-loss fencing; and explicit-budget guards.
The full API regression passed **495 tests / 2 ignored** (17.87s).
Source/posthash checks passed. Source120 fmt and workspace all-target Clippy
`-D warnings` passed (20.41s). Runtime library **113 passed** (0.50s) and
materialized integration **270 passed** (0.76s). The final posthash check
matched all source hashes.

Those source120 API results use the real Router HTTP handlers with JSON/Arrow, but
**InMemoryMetaStore + InMemory ObjectStore and fresh ApiState in the same
process**. They are not S3/Rhiza, OS-restart, provider-parity, complete fault-
matrix or performance evidence. Source75's separate local-S3 stale Meta-CAS
component does not turn this Constant test into actual-storage recovery proof.

The latest **completed** original DataFusion 55.1.0 diagnostic is source252:
504 files / 15,173 queries, **22 passed / 347 isolated passes / 4,926
admission rejections / 9,860 adapter blocks / 9 oracle error-policy
differences / 1 oracle numeric policy difference / 8 oracle order-policy
differences**, with zero parse or unexplained execution failures. Expected
errors now use the same native admission/runtime path and are accepted only
when the observed error matches the original contract; mismatched or
unverified origins remain blocked and an unexpected success remains a failure.
The nine retained error-policy differences are six upstream interval-scalar
arithmetic errors and three Decimal-76 boundary errors. The numeric difference
is `aggregate.slt:4478`: exact interpolation returns `22.0`, while DataFusion's
expectation truncates to `21.99999`. Policy differences are separate outcomes,
not passes; the corpus gate accepts only the pinned reviewed rows.

The eight prior row-order and whitespace-rendering differences now pass only
when the query has no top-level `ORDER BY`; explicit `ORDER BY`, `sort`, value
mode and hash expectations remain strict. The four prior Spark FLOOR type
failures are adapter-blocked because the Spark session was not replayed, not
reported as faithful passes. Source113 and source116 remain historical. The
large adapter and admission counts above prevent a whole-SQL or full
compatibility claim, and all twelve requirements remain open.

The shared scalar evaluator uses an explicit heap task stack. The 2 MiB worker
probe passes admission, typed-program validation/compilation, evaluation and
iterative drain at depths 128, 512 and 1024, while the existing expression and
node budgets still bound accepted input. This does not claim unbounded depth or
replace the comparison above.

Detailed snapshot history and failures are retained in
`target/sql-verification-20261202/STATUS.md` (local, Git-ignored).

### Integer AVG arithmetic policy

The approved oracle for integer `AVG` is the exact mathematical sum and count,
accumulated as integers within each kernel's existing checked bounds, with one
correctly rounded floating-point result. The shared final-ratio helper is used
by NativeDag, scalar, window, filtered and supported join integer paths. Each
kernel retains its own checked accumulation bounds; this is not an engine-wide
claim. For the cancellation example below, the approved result is the correctly
rounded exact ratio 1/3; DataFusion 55.1.0 can produce 0.0. The exact rational
oracle is normative for this integer AVG policy. Original SQL logic test
expectations remain unchanged.

Source187's focused public NativeDag self-UNION test passed for
`[9007199254740992, 1, -9007199254740992]` (1/3), followed by an append of
`3` (1.0), with fresh in-process API states, lease expiry and checkpoint reads.
Source192 runtime tests passed, including 1,190 independent rational-oracle
cases; four native conformance tests passed, covering rounding and restoration.
Source207 subsequently passed 198 runtime-library tests, 281 materialized
integration tests, and 12 SQL conformance test functions; one function checked
214 generated SQL combinations against DataFusion. These results are specific
to source207. Source208 passed eight focused public API tests; its full API
run was interrupted by another build. Additional SUM state validation and
nullable-SUM routing still require final verification.

In the source186 selected three-query diagnostic, one occurrence passed in
isolation and two Float32 `MEDIAN` occurrences were rejected at admission.
Source196 later selected five original occurrences: four MEDIAN and
one UNION COUNT, all isolated passes with prior state unverified. The bounded
NativeDag path now implements Float32 and Float64 MEDIAN; this does not turn
the source186 rejections into historical passes or establish full-file replay.
These results do not qualify the full original 15,173-query corpus, OS restart,
storage providers, performance, or CI.

## Earlier bounded relation-query evidence

The following dated results retain their original snapshot scope and are not
current aggregate test totals.

**Working-tree evidence, 2026-12-03; snapshot-specific.** The native runtime now
admits bounded homogeneous `UNION` (implicit or explicit DISTINCT) and
`UNION ALL` across compatible typed scalar-projection and WHERE branches.
Output is keyless: ALL preserves row multiplicities, while DISTINCT retains
counts to maintain presence across partial/final retractions and Arrow restore.
Mixed ALL/DISTINCT trees and branch joins, grouping,
ordering and limits remain unsupported and planned. A common-DAG reference
UNION is not yet implemented. PlanV2 makes no legacy-compatibility claim.

Source51 public tests cover default and advanced policies, no-backfill and
view-first creation, nullable duplicates, scope-on-request and reuse (Arrow
decode and JSON), exact checkpoint GET, fresh same-owner in-memory restore,
and incremental append. Mixed ALL/DISTINCT remains a negative test.
These bounded tests do not prove an OS restart, a live provider, or watermark
lateness. See [verification and open requirements](sql-coverage-plan.md).
Historical evidence is in `target/sql-verification-20261202/STATUS.md`
(local, Git-ignored).

Source56 adds bounded **native planner/runtime** support for one-physical-source
nonrecursive CTE chains and derived wrappers with direct intermediate
projections, aliases, and filters; outer typed scalar expressions, including
lazy `CASE`, are preserved. The exact identity-CTE case that had been an
obsolete negative is now a positive equality check against its direct native
plan. Source57 adds one public default-policy CTE/derived case:
`public_cte_derived_scoped_demand_recovers_checkpoint_in_fresh_state_and_appends`.
It passed within the full API result of 488 passed / 1 normalization benchmark
ignored (19.13 seconds, not a performance result). The case covers
NoBackfill/view-before-input, duplicate and NULL rows, requested-scope reuse,
JSON and default Arrow output, fresh same-owner `ApiState` recovery, an exact
saved-checkpoint GET asserted during the first public demand before inspection,
and continued append with checkpoint reuse; it is not an ingest-staging GET.
The same source57 API run passed the three existing default/advanced/ALL UNION
cases through their shared enum helper. Source60 extends intermediate
projections to admitted typed scalar expressions, with expansion checks before
alias substitution and validation of unused expressions. Core library 112,
numeric/CTE runtime 3 and typed stages 11 passed. Source62 adds
`public_computed_cte_scoped_demand_recovers_checkpoint_in_fresh_state_and_appends`;
the full API suite passed 489 / 1 normalization benchmark ignored. Both named
CTE cases use the lifecycle above. Recovery is in-process `InMemory`, not
an OS restart, late-watermark proof, or live-provider result. Multi-source
composition, recursive/unused/shadowing
forms, nested `WITH`, and intermediate `ORDER BY`, `GROUP BY`, or `LIMIT` remain
**Planned**, not product exclusions. The separate narrow recursive fixpoint
grammar below is unchanged.

This is the SQL admission contract for `POST /v1/views`. Relation-bound views
require registered schemas, derived output, a typed native plan and public-policy
checks. Standalone Constant views derive output without registered inputs as
described above. Unsupported shapes fail closed, without source recomputation.
EXPLAIN/vendor-plan assertion scope remains undecided. Do not classify it as
outside product. The public SQL contract excludes input `DELETE`, while internal
signed retractions remain runtime maintenance. The runtime must execute admitted
views natively without a DataFusion source-query fallback.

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
3. `POST /v1/views` admits a typed native plan from registered schemas, or
   derives a standalone Constant view without input relations.
4. In configured authoritative mode, new-view materialization is deferred;
   queries and explicit backfill advance bounded demand work. Legacy mode
   retains eligible eager ingest updates. Existing eager checkpoints keep their
   behavior.
5. The view query endpoint reads published output, never source batches. A
   demand query may return `202 Accepted` while required work remains or is
   paused/yielded; `200 OK` means the requested step/scope is complete at its
   declared cut, not necessarily that the whole view is complete.

Standalone Constant views are demand-managed even without relation ingest.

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
| Source-free Constant and published consumers | Default public, bounded | Source-free scalar `SELECT` with optional admitted Boolean `WHERE`, or rectangular typed `VALUES`; bag output preserves NULLs/duplicates. Tested published-input consumers bootstrap at their own cuts and can reuse a complete proof for validated new scopes. Source130/133 evidence and limitations are described above. |
| Source-free NativeDag VALUES | Public API verified, bounded | Admitted typed VALUES sources with bounded NativeDag operators; no mixed registered-relation sources or VALUES joins. Factory and `public_values_*` tests cover the scope and restrictions described above. |
| Filters and projections | Default public | One registered relation, key-preserving direct projection plus bounded `WHERE` predicates. `filter_project_*` plan tests and REST tests in `crates/velorix-api/src/tests.rs`. |
| Computed Int64 projections | Default public | Registered Int64 columns/literals and the admitted deterministic arithmetic, casts, `abs`, `greatest`/`least`, `coalesce`, `CASE`, and `if` forms. Output key, type, and nullability must match the derived schema. `filter_project_sql_accepts_computed_int64_projection`. |
| `SELECT DISTINCT` | Default public | Only when the output has a valid, non-duplicated output key; `DISTINCT ON` is rejected for filter/project views. The plan tests at `view_plan.rs:775` through `:887` cover admitted and rejected key shapes. |
| Generic homogeneous UNION | Default public, bounded | Compatible typed scalar projection and WHERE branches over registered relations; implicit/explicit DISTINCT or homogeneous ALL. Keyless ALL preserves multiplicity; DISTINCT retains counts for partial/final retractions and Arrow restore. Source51 focused public lifecycle and negative tests passed. Mixed ALL/DISTINCT trees and branch joins, grouping, ordering and limits fail closed. |
| Same-relation distinct set operations | Default public | Existing key-preserving specialization for DISTINCT `UNION`, `INTERSECT`, and `EXCEPT` uses validated filter/project branches over one relation with compatible direct projections. Cross-relation `INTERSECT`/`EXCEPT` and unsupported computed branches fail closed. Generic bag UNION, including cross-relation UNION ALL, is described in the preceding row. `filter_project_union_distinct_same_relation_lowers_to_filter_project_plan`, `filter_project_intersect_distinct_same_relation_lowers_to_filter_project_plan`, `filter_project_except_distinct_filtered_left_lowers_to_left_and_not_right`, and `rest_filter_project_union_distinct_view_materializes_outputs`. |
| Bounded nonrecursive CTE sources | Default public, bounded named cases verified | One physical source. Nonrecursive chains and derived wrappers with admitted typed intermediate projections/aliases and filters; lazy filter composition. Source60 core 112, numeric/CTE runtime 3 and typed stages 11 passed. The direct and computed CTE lifecycle cases above passed in source62's full API suite (489 / 1 benchmark ignored). These cover scoped demand and same-owner in-process `InMemory` checkpoint recovery, not OS restart. Multi-source composition, recursive forms in this path, unused or shadowed CTE names, nested `WITH`, and intermediate `ORDER BY`/`GROUP BY`/`LIMIT` remain Planned. |
| Derived-table sources | Default public, bounded named cases | Existing bounded direct-source forms plus anonymous typed projection/filter and single-input aggregate sources. Source146 native lifecycle and source148 API evidence, including exact type/nullability assertions for the named projection/singleton SUM test, are scoped above. Anonymous inputs do not expose inner qualifiers; TypedMap output is keyless, while grouped aggregates retain inferred group keys. Anonymous aggregate ORDER BY, UNION-to-aggregate, broader derived and multi-source forms remain Planned. |
| Grouping and basic aggregates | Default public, bounded shapes | Typed group keys plus `SUM`, `COUNT(*)`, `COUNT(column)`, `MIN`, `MAX`, `AVG`. Native keyless unaliased global `SUM(column + literal)` has nullable Int64 output named `sum`, preserving explicit aliases. The exact public-default API test passed in the source23 suite with same-owner in-memory restore and continued ingest, without event time or OS restart. `single_key_aggregate_*` and `rest_composite_and_global_aggregates_survive_restart_and_final_retraction` remain older bounded evidence. |
| `COUNT(DISTINCT column)` | Default public | One supported aggregate input, including documented join restrictions; no multi-column or other distinct aggregates. `rest_two_relation_join_count_distinct_view_materializes_outputs`. |
| `HAVING` and aggregate `FILTER` | Default public | Must bind exactly to a projected aggregate/admitted input. `rest_aggregate_having_view_materializes_outputs` and `rest_two_relation_join_having_view_materializes_outputs`. |
| Latest / arg extrema | Default public | One `arg_min(value, ordering)` or `arg_max(value, ordering)`, grouped by the input primary key. `latest_by_key_*` plan tests. |
| Top-K | Default public | `ORDER BY` plus literal positive `LIMIT`/`FETCH`, optional literal non-negative `OFFSET`; public limit is 1,000. |
| Inner join | Default public | Two registered inputs with validated equality/key restrictions and admitted aggregate/project shapes. `rest_two_relation_join_view_materialized_output_survives_api_restart`. |
| Native Boolean truth predicates | Default public and native runtime, bounded evidence | Six truth predicates pass native runtime comparisons against DataFusion and a truth table, including replacement and Arrow restore. Source32 focused HTTP cases verify default-policy declaration, duplicate/NULL input, query, exact checkpoint GET, same-owner reconstruction and continued input. No event-time lateness, OS restart or live-provider proof. |
| Typed two-input join projections and post-join filters | Default public path; API E2E/restart verification pending | One INNER, LEFT, or FULL equijoin; direct and typed computed projections may reference either input, and a typed boolean `WHERE` filters joined rows. FULL JOIN derives its internal coalesced equality key independently of projected payload columns. Runtime coverage: `computed_join_projection_filter_retractions_and_restart_use_join_deltas`, `full_join_output_key_tracks_coalesced_key_after_computed_projection`, and `full_join_payload_only_projection_preserves_values_and_multiplicity`. |
| Outer joins | Default public | Narrow left/right grouped forms and a narrow full join with the required coalesced key; raw/general outer joins are rejected. `rest_left_join_left_group_key_view_materializes_unmatched_left_rows` and `rest_right_join_swaps_operands_and_materializes_unmatched_right_rows`. |
| Self join | Default public | Two aliases of one relation, one non-primary scalar equality, global `COUNT(*)` only. `rest_self_join_atomic_fanout_survives_restart_replay_and_final_retract`. |
| Semi / anti join | Default public | Direct correlated `EXISTS`/`NOT EXISTS` equality over two single, non-null scalar primary keys; not general subquery support. `correlated_exists_*` and `rest_exists_and_not_exists_views_survive_restart_and_match_transitions`. |
| Three-way join | Default public | Exactly three inputs, left-deep inner joins, complete composite-PK equalities, root-PK projection/grouping, and one `COUNT(*)`. `rest_three_input_composite_pk_join_uses_binary_dag_and_survives_restart`. |
| Cross join | Default public | Specifically validated two-input cross-join projection (`validate_supported_cross_join_sql`), not general join composition. `rest_join_families_materialize_retract_and_restart` checks all Cartesian pairs, API-state restore and post-restore retraction. |
| Event-time windows | Default public, bounded | `TUMBLE`, `HOP`, and `SESSION` over the validated aggregate shape and declared event-time/watermark contract. Latest runtime integration verifies TUMBLE/HOP full-row published corrections, output schema hash and membership fences, unchanged source `Reject`/`DropWithEvidence`, undo, same-version restart, and encoding fences. `tumbling_event_time_aggregate_sql_accepts_subsecond_interval_units` and `rest_hopping_window_advanced_aggregate_view_survives_api_restart`. |
| Three-stage aggregate/filter/projection | Named path verified; general DAG remains planned | Window/DAG corpus classifies the original three-stage case as `Supported`, not `RunnerError`. `public_three_stage_aggregate_filter_projection_survives_late_insert_and_restart` passed in remote CI `46930229052` with the common schema-hash fence. Downstream published event-time/frontier semantics remain unimplemented; arbitrary multi-stage late correction is not established. |
| Recursive CTE | Default public | The default API reaches the narrow positive `UNION DISTINCT` fixpoint grammar; arbitrary recursive SQL is rejected. Two-CTE definitions are admission-validated, but execution follows the first CTE because the outer query selects only it. Restore recomputes and validates that reachable closure. Runtime evidence: `recursive_cte_materializes_closure_exactly_across_retract_restart_and_fail_closed`; API admission-to-materialization-to-restart evidence: `rest_recursive_cte_outer_first_ignores_disjoint_second_cte_across_restore` (disjoint second-CTE input is excluded from output). |
| Interval join | Default public | Two-input inner overlap with exact strict endpoint comparisons and bounded projection, with no grouping or `HAVING`. Runtime evidence: `interval_join_materializes_overlap_retraction_and_restart`; public API evidence: `rest_join_families_materialize_retract_and_restart`, including disjoint/touching intervals, API-state restore and post-restore retraction. |
| Temporal/as-of join | Default public | The default API can reach the bounded two-input temporal/equality/projection validator/runtime. Runtime evidence: `temporal_join_materializes_asof_match_and_retracts`; API restart/retraction evidence: `rest_temporal_asof_join_materializes_retracts_and_restores`. |
| Continuous percentile (NativeDag) | Default public, bounded | `PERCENTILE_CONT` and `QUANTILE_CONT` accept admitted Int8/16/32/64, UInt8/16/32/64, Float32, and Float64 input expressions in supported grouped or global NativeDag shapes, including source-free VALUES. Two-argument `(value, p)` and inline `ORDER BY` or `WITHIN GROUP (ORDER BY value)` forms are supported; ordering has one expression, and an explicit value must match it. ASC/DESC and `NULLS FIRST`/`NULLS LAST` are accepted; NULL samples are excluded regardless of NULL placement, and an empty non-NULL population returns NULL. Float32 produces Float32; integer and Float64 inputs produce Float64. Floating samples must be finite; non-finite input errors at runtime. The percentile parameter is a finite numeric literal in `[0,1]`, optionally nested or unary-signed. Aggregate `FILTER`, `DISTINCT`, window `OVER`, arithmetic percentile expressions and `CAST` of the percentile parameter are unsupported. Public lifecycle evidence: `public_percentile_grouped_late_retry_projection_and_fresh_recovery`; independent exact-oracle evidence: `matches_go_exact_percentile_fixture`. |
| Median and specialized percentile | Default public, bounded paths | The grouped specialization supports direct Int64 `median`, `percentile_disc`, and `percentile_cont` with validated percentile literals in `[0, 1]`; it does not support these in join output-schema construction. A separate bounded NativeDag path supports Float32/Float64 MEDIAN, including grouped and global shapes. Other shapes and types remain subject to admission; the evidence and limits above do not establish general median support. Public factory evidence for the Int64 specialization: `rest_grouped_median_and_percentiles_materialize_and_survive_api_restart`; runtime evidence: `percentile_aggregates_are_exact_across_retract_and_restart`. |
| `ROW_NUMBER`, `RANK`, `DENSE_RANK` | Experimental-gated | One relation with validated partition/order/tie-breaker and bounded rank-filter form. Default admission returns an explicit experimental-disabled error; `public_1_0_rejects_experimental_view_surfaces_by_default`. |
| Scalar aggregate subquery filter | Default public | Narrow two-input outer comparison against one unfiltered inner global `SUM`, `COUNT`, `MIN`, `MAX`, or `AVG` (including `COUNT(*)`), not arbitrary subqueries. The public factory dispatches `ScalarAggregateFilter`; API evidence: `rest_scalar_aggregate_modifier_admission_and_plain_matrix`. Standalone global SUM has separate source23 API evidence in the grouping row; arbitrary subquery/global aggregate shapes remain unverified. |
| Analytic navigation frames | Experimental-gated; API end-to-end evidence pending | `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, and `NTH_VALUE` with the bounded ROWS grammar are admitted when `VELORIX_EXPERIMENTAL_ADVANCED_VIEW_FEATURES=true`; default admission rejects `OVER`. Runtime coverage: `analytic_window_frames_navigation_materializes_and_restores`. The flag also enables event-time admission, which is enabled by default. |

NativeDag continuous percentile uses the exact binary Float64 value of `p` and
the exact finite samples to linearly interpolate at rank `p * (N - 1)` over
the ordered non-NULL weighted population. It rounds once to the output type,
ties to even, subject to runtime resource and input validation. Exact rational
arithmetic is the truth oracle for this policy; a six-digit DataFusion result
does not replace that truth. Original SQLLogicTest expectations remain
unchanged and discrepancies must be reported. Aggregate `FILTER`, arithmetic
or `CAST` percentile-parameter expressions, `DISTINCT`, `OVER`, and nonnumeric
inputs fail closed during admission. The independent Go fixture
provenance records the generator, test, module and wrapper hashes; see
`crates/velorix-runtime/tests/fixtures/exact_percentile_go.provenance.txt`.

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
The named runtime correction tests below cover bounded same-version behavior;
see the ledger for snapshot-specific verification and unresolved lifecycle work.

Runtime evidence also includes:

- `late_correction_hop_hydrates_only_expired_fanout_atomically`: targeted cold hydration and atomic HOP fanout.
- `cold_correction_exports_bounded_chunks_and_keeps_pending_rows_in_rollback_checkpoint`: bounded chunk export and rollback state.
- `cold_correction_expired_extrema_avg_missing_corrupt_and_fault_rollback` and `late_correction_boundary_noop_last_retraction_and_checkpoint_validation`: cold-state integrity, failure rollback, and checkpoint validation.
- `cold_correction_legacy_expired_auxiliary_state_replays_only_requested_window`: legacy replay scoped to the requested window.
- `legacy_none_accepts_unlimited_late_tumble_hop_session_and_top_k`: absent-policy late acceptance across existing families.

Cold restore validates hash, object key, epoch, and program identity before
using archived state. These checks establish affected-window recovery without
a full-source recomputation fallback.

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
product exclusion. Unsupported view shapes such as correlated non-equi semi-join
subqueries, multi-distinct aggregates in one `Aggregate`, `FILTER` combined with
`COUNT(DISTINCT)` in one `Aggregate`, grouping-set expansions above 64
branches, general navigation frames outside validated window shapes, recursive
forms outside the validated grammar, DDL/DML, and multiple statements fail
closed during admission.

## DataFusion 56 View Query and Expanded Materialized View SQL

### View Query Surface (`POST /v1/views/{id}/query` and `POST /v1/query`)

- Read-only analytical SQL over admitted materialized views uses DataFusion 56
  with cached `SessionState` templates per `(batch_size, target_partitions)` and
  unoptimized logical-plan table-scan validation (fixing constant-folded
  `WHERE false` / `WHERE 1 = 0` queries).
- Plain `SELECT * FROM <view>` with no binds uses a zero-copy passthrough fast
  path while enforcing `max_output_rows` / `max_output_bytes`.
- `POST /v1/query` executes arbitrary DataFusion 56 read-only analytical SQL
  (CTEs, joins, aggregations, window functions, `QUALIFY`, set operations,
  subqueries) across multiple admitted materialized views, failing closed (`400`)
  on raw source relations or unknown tables.
- Verified by `advanced_single_view_and_multi_view_query_endpoint_matrix` in
  `crates/velorix-api/src/generic_query_http_format_tests.rs`.

### Expanded Materialized View SQL (`NativeDag` via DataFusion 56)

Verified with insert, retraction/update, delete, checkpoint/restore, and
DataFusion 56 oracle parity in
`crates/velorix-runtime/tests/native_dag_conformance.rs`
(`phase2_mv_sql_expansion_matches_datafusion_oracle_and_restore`, 19/19 SQL
families plus >64-branch `CUBE` fail-closed check) and
`crates/velorix-api/src/native_dag_lifecycle_tests.rs`
(`phase2_rollup_filtered_exists_except_distinct_api_and_multiview_query`):

- Subquery decorrelation & set operations: `IN (SELECT ...)`,
  `NOT IN (SELECT ...)`, equi-correlated `EXISTS` / `NOT EXISTS`, uncorrelated
  scalar subquery in `WHERE` (`LeftJoin` on constant key + `Filter` +
  `Project`), `INTERSECT`, `EXCEPT`.
- Filtered aggregates: `SUM`/`COUNT`/`MIN`/`MAX`/`AVG` with
  `FILTER (WHERE ...)`.
- Non-`Int64` aggregate & group-key types: `Int8..64`, `UInt8..64`,
  `Decimal128`, `Float32`/`Float64` (deterministic sorted retraction-safe
  accumulation), `Utf8` `MIN`/`MAX`, `Date32`, `TimestampNanosecond`, and
  canonical float group keys (`-0.0` / `NaN` equality preserved only in group
  keys; source-bag retractions remain bitwise exact).
- Single-distinct aggregates (`COUNT`/`SUM`/`AVG(DISTINCT x)`) via DataFusion
  56 `SingleDistinctToGroupBy`.
- `GROUP BY ROLLUP(...)`, `CUBE(...)`, and `GROUPING SETS(...)` (including
  `__grouping_id` bitmask projection, bounded at ≤ 64 branches; > 64 fails
  closed).

### NativeDag expansion: multi-`DISTINCT`, `AnalyticWindow`, view-on-view, and event-time windows

- **Multi-`DISTINCT` and `FILTER + DISTINCT`**: `GenericDagAggregateV1` carries
  `distinct: bool` (serde-default `false`) across `COUNT`/`SUM`/`MIN`/`MAX`/`AVG`,
  unlocking multiple distinct aggregates in one `Aggregate` node,
  `AGG(DISTINCT x) FILTER (WHERE ...)`, `ROLLUP + DISTINCT`, `COUNT(DISTINCT 1)`,
  and SQL-standard `-0.0 == +0.0` distinct deduplication. `COUNT(DISTINCT *)` and
  `MEDIAN(DISTINCT ...)` fail closed. Verified by
  `phase3_multi_distinct_and_filter_distinct_matches_oracle_and_restore`.
- **`AnalyticWindow` (`OVER(...)`, experimental gate)**: `LogicalPlan::Window`
  lowers to `GenericDagNodeKindV1::AnalyticWindow` supporting `ROW_NUMBER`,
  `RANK`, `DENSE_RANK`, `LAG`/`LEAD` (with literal defaults), `FIRST_VALUE`,
  `LAST_VALUE`, `NTH_VALUE`, and running `SUM`/`COUNT`/`MIN`/`MAX`/`AVG` with
  `ROWS` and non-offset `RANGE` frames over joins and aggregates. Bag
  multiplicities are preflighted against `max_expansion_rows`; ties break
  deterministically using `f64::total_cmp` and canonical `row_key`. `GROUPS`,
  `IGNORE NULLS`, `DISTINCT` inside `OVER`, `FILTER` inside `OVER`, and
  `RANGE` value offsets fail closed. Public 1.0 keeps
  `VELORIX_EXPERIMENTAL_ADVANCED_VIEW_FEATURES=false` by default;
  `validate_public_runtime_plan_admission` rejects `NativeDag` plans containing
  `AnalyticWindow` unless enabled. Verified by
  `phase3_analytic_windows_match_oracle_and_restore` and
  `phase3_analytic_window_native_dag_respects_public_1_0_gate`.
- **`NativeDag` view-on-view and multi-stage watermarks**: `NativeDag` accepts
  `PublishedViewOutput` inputs under demand materialization, partitions
  `validate_source_cut` between `direct_source_frontiers` and
  `direct_view_cursors`, and propagates `PublishedRelationBindingV1.event_time_column_id`.
  `derive_published_output_watermarks` subtracts
  `correction_horizon_ns + lateness_allowance_ns` before computing output
  watermarks, uses checked `i128` Euclidean bucketing (`div_euclid`) for
  `TUMBLE`/`HOP` `window_start`, forbids `SESSION` `window_start`, enforces
  `max_observed_event_time_ns >= watermark_ns`, and commits non-empty
  `output_event_time_watermarks` into `StandingRuntimeCheckpointRecord`,
  `StandingRuntimeOutputDeltaRecord`, `StandingRuntimeProducerCommitV1`, and
  `StandingRuntimeProducerCommitDigestInputV1` (verified by
  `producer_cursor_digest_from_header` and propagated live on demand completion
  and eager view-on-view commits). Verified by
  `derive_published_output_watermarks_covers_hop_negative_session_and_holdback`,
  `phase3_native_dag_view_on_view_demand_and_recovery`, and
  `phase3_multistage_event_time_watermark_propagation_and_recovery`.
- **Orthogonal event-time `TUMBLE`/`HOP` in `NativeDag` (experimental gate)**:
  Stateless `EventTimeWindowAssign` (`Tumble`/`Hop`, checked `i128`
  `div_euclid`, `HOP` fanout ≤ 1,024) composes with existing `GroupAggregate`,
  `Join`, `DISTINCT`, `FILTER`, and stateful `WatermarkGate` (`held_by_end` /
  `released_by_end`, watermark-only empty-row advances, `&body.event_frontiers`
  restore replay, and `apply_demand_changes_delta_only` `Defer`/`Install`
  handling). Reserved `__velorix_*` identifiers, calendar intervals
  (`MONTH`/`YEAR`), non-positive intervals, excessive `HOP` fanout, and
  window-to-window joins missing equi-join predicates on both `window_start`
  and `window_end` fail closed. `validate_public_runtime_plan_admission` gates
  `NativeDag` event-time nodes on `public_view_feature_policy.event_time_windows`
  (enabled by default in Public 1.0, rejected when set to `Experimental`).
  Single-table `SESSION` stays on `TumblingEventTimeAggregateRuntime`. Verified by
  `phase3_event_time_tumble_hop_and_window_join_match_oracle_and_restore` and
  `phase3_event_time_native_dag_respects_public_1_0_gate`.

EXPLAIN/vendor-plan assertions remain unclassified pending the user's scope
decision.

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
