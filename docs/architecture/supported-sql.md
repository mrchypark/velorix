# Supported materialized-view SQL

**Scope: default DataFusion only. The entire Spark profile is unsupported.**
In the [local Qd inventory](sql-coverage-plan.md#qd-local-results), only
**516 of 16,131** default DataFusion 56.0.0 queries matched in full.
Another 3,371 matched in isolation. There were no default execution failures,
but 6,356 cases were blocked, 5,874 rejected at admission, 13 differed by
policy and one was skipped. The raw test failed on 18 Spark queries.
Only **1,582 of 2,262** separate default EXPLAIN occurrences match the literal
plan strings. Another 16 matched expected planner errors and three matched
expected parser or format errors; 661 remain unresolved.
The [admission matrix](#admission-matrix) describes supported shapes;
the inventory does not certify general SQL or API support.

## Changing a materialized view

Incremental changes update **rows**, not the registered SQL. Retrying an
identical declaration with `POST /v1/views` is idempotent. A different valid
definition under an active `view_id` conflicts (`409`); the API has no
in-place ALTER, replacement, or automatic rebinding of downstream views.
An upstream SQL test that uses `CREATE OR REPLACE VIEW` during fixture setup
does not demonstrate this operation on a registered Velorix view.

To change a definition, register another view under an unused ID and use
distinct output IDs and URL paths. Reference the same retained input
relations; do not re-ingest their rows. Recreate affected downstream views
against the new outputs. Materialize the ranges needed by readers on demand
or via backfill, compare results at the same input position, and switch
readers to the new IDs. The old definitions remain active. Changing a query
target does not stop their maintenance or reclaim storage.

## EXPLAIN on published output

`POST /v1/views/{view}/query` and `POST /v1/query` accept a single read-only
`EXPLAIN` over already published materialized output, for example:

```json
{"sql":"EXPLAIN SELECT * FROM recent_events"}
```

Use the **output name** in the SQL. The direct route is confined to that
output. The multi-view route can reference multiple published views. This is
a read operation, not a definition accepted by `POST /v1/views`. No source
query runs to populate missing data. An incomplete demand snapshot returns
`503 MATERIALIZATION_LAG`; an explicit epoch on the direct route must match
the published epoch. Reading published Arrow batches can still incur storage
and planning costs. The ordinary query limits apply.

The result columns are `plan_type` and `plan` (non-null UTF-8). Preserve the
ordered DataFusion 56.0.0 strings, including whitespace and line breaks, in
JSON and Arrow. The plan describes the materialized batches, **not** the
upstream incremental DAG. Identical SQL with different providers, statistics
or partition settings can produce different text. Those differences count
as mismatches against the pinned suite, not as equivalent plans.

**Published reads.** The [HTTP handlers](../../crates/velorix-api/src/query_serving.rs)
use `extract_sql_referenced_tables` for both ordinary reads and EXPLAIN.
Public EXPLAIN rejects source-free queries, qualified inputs, table functions,
`UNNEST` in `FROM`, parameters, query templates and explicit demand or
pagination options. Neither public nor plan-only EXPLAIN accepts writes,
locking reads, multiple statements or `EXPLAIN ANALYZE`.

**Trusted Rust planning.** Use
[`extract_explain_plan_tables`](../../crates/velorix-runtime/src/runtime_contract.rs)
only to discover dependencies of a single unparameterized EXPLAIN within the
SQL policy limits. It checks nested queries too. For example,
`EXPLAIN SELECT * FROM range(1, 5)` needs no catalog entry, but joining
that call to a table named `range` still requires the table. Only this
planning path allows unqualified `range` and `generate_series` table calls
with restricted literal arguments, or `UNNEST` without offset or ordinality.
Discovery does not authorize a read or guarantee a valid plan.

Pass the original EXPLAIN to `explain_constant_query` when there are no
dependencies, or to `explain_table_providers` with trusted providers for
the referenced tables. Neither accepts a bare SELECT. Rust callers can
supply request-local `ExplainOptions` for plan display, optimizer settings
and selected execution and parser options. HTTP uses defaults and exposes
neither provider registration nor session configuration.

The [DF56 diagnostic](sql-coverage-plan.md#exact-explain-contract) can
reconstruct inputs from validated session history, including bounded
`CREATE TABLE AS` (CTAS) fixtures. That setup is not SQL accepted by the
read endpoint. A matching fixture plan or expected error establishes
neither native materialized-view admission nor execution.

## Numeric timestamps and EXPLAIN over two published views

**Numeric timestamps.** In a typed projection, `to_timestamp(x)` reads epoch
seconds. DataFusion 56 scales floating-point seconds to nanoseconds before
truncating: [`to_timestamp(0.0000005)` gives 500 ns](../../crates/velorix-runtime/tests/typed_stage_expressions.rs).
The single-argument
`to_timestamp_seconds`, `to_timestamp_millis`, `to_timestamp_micros` and
`to_timestamp_nanos` instead truncate toward zero in the named unit:
`to_timestamp_millis(-1.75)` gives −1 ms. These numeric forms accept signed
and unsigned integers through 64 bits and Float32/64. Explicit-unit ticks
must fit a signed 64-bit integer. NULL stays NULL.

**Physical units.** For unzoned outputs, Arrow preserves the explicit unit
of a direct constructor or a supported literal-field `date_trunc` chain in
`Constant`, `TypedMap` and terminal `NativeDag` projections. Mixed-unit
`VALUES` columns, `FilterProject`, interior DAG scalars, JSON and downstream
view inputs use checked nanoseconds. A tick that fits Arrow can overflow
that conversion. Truncation to week, month, quarter or year also requires
both the instant and the period start to fit in nanoseconds.
Template admission checks the projected type before ingest. The [REST
test](../../crates/velorix-api/src/tests.rs) verified JSON and Arrow after
a late append and checkpoint recovery, including a UInt64 nanosecond value
of 9,007,199,254,740,993.

**Two-view EXPLAIN.** Send this read-only query to `POST /v1/query`:

```sql
EXPLAIN SELECT t1.id AS t1_id, t2.id AS t2_id, t1.val, t2.val
FROM t1
JOIN t2 ON t1.val IS NOT DISTINCT FROM t2.val
```

The [HTTP test](../../crates/velorix-api/src/generic_query_http_format_tests.rs)
verified byte-identical DF56 logical and physical plans in JSON and Arrow
before and after recreating API state. Both projection views must be
published; otherwise the request returns `503 MATERIALIZATION_LAG` without
starting materialization. The single-view route rejects this join. The test
plans the join at read time; it does not admit it as a materialized view.

## Dictionary-encoded text

Registered inputs use `Dictionary(K, Utf8)` for logical `Utf8` or `Char`.
`K` must match the catalog: signed or unsigned 8-, 16-, 32- or 64-bit
integers. Non-null indices must be nonnegative and in range. API ingest and
SLT fixture encoding reject key overflow rather than widen the type (at most
128 distinct non-null strings for `Int8`, 256 for `UInt8`). A null index or
null entry means SQL NULL, not an empty string. Primary keys cannot be null.

- Incremental keys and admitted typed aggregate, join, window and set-operation
  inputs use the referenced text, not batch-local indices. Ordered maps can
  project a dictionary column directly as a sort key or Top-K payload; this
  does not extend predicate or scalar-function admission.
- NativeDag decodes after catalog validation, before retention, routing or
  evaluation. Offsets, validity and repeated bytes share the staging expansion
  budget; each decoded array's text must fit `i32::MAX` bytes. Separate
  `LargeUtf8` and `Utf8View` columns keep their layouts.
- The catalog-backed DataFusion scalar path retains physical input types
  through planning, execution and IPC restore. Admitted expressions such as
  `arrow_typeof(upper(items))` can observe a dictionary there. JSON deltas
  carry values. NativeDag's decoded inputs cannot attest dictionary types.

SLT setup can recognize dictionaries with `LargeUtf8` or `Utf8View` values,
but these are not registered dictionary layouts. Fixture-only EXPLAIN
reconstruction does not imply materialized-view support.

## Global MIN and MAX over a DATE column

For a registered table `dates` with a `DATE` column named `value`, NativeDag
accepts the original SQL without aliases:

```sql
SELECT MIN(value), MAX(value) FROM dates
```

The single output row has nullable `DATE` fields named `min(dates.value)`
and `max(dates.value)`. Explicit aliases replace these names. Arrow retains
`Date32`; REST JSON returns signed days since 1970-01-01, so 1969-12-31 is `-1`.

Both aggregates ignore NULLs. Empty and all-NULL inputs still produce one
row with two NULLs. The runtime tracks duplicate dates across checkpoint
restore. Retracting one copy of a tied minimum or maximum leaves that bound
unchanged until the last copy is removed.

A REST correction retracts the old row and inserts its replacement. Retrying
the same batch does not advance the checkpoint. An invalid replacement date
rejects the whole update without consuming its offset.

This support does not extend to `SUM` or `AVG` over dates or to multi-argument
`MIN` or `MAX`. Admission rejects these forms rather than casting dates to integers.

The extrema index stores positive 128-bit multiplicities in 16-byte
little-endian Arrow binary values. Restore validates both the counts and
their group keys. This checkpoint format is not a migration path from
older versions.

## Signed scalar projections over plain group keys

With plain registered columns in `GROUP BY`, a non-aggregate `SELECT` can
apply unary `+` or `-` to `Int32` and `Int64` keys and combine them in
arithmetic expressions. Column references must resolve to group keys.
Signs preserve the key's width and NULLs and are rejected on text or Boolean keys.

```sql
SELECT +t.k, -t.delta AS delta FROM events AS t GROUP BY t.k, t.delta
```

Here `+t.k` keeps the unqualified name `k`. The alias in `-t.delta AS delta`
names the negated result, but grouping still uses the original `t.delta`.
Output names must be distinct.

A projection can also omit all keys and return just integer literals or
arithmetic expressions built from them.
Each distinct full key tuple contributes a row, even when different groups
produce identical output. For a literal-only projection, NativeDag carries
a hidden key through the aggregate and drops it from the result. SQL cannot
reference that private field.

As in DataFusion 56, unary negation of the minimum `Int32` or `Int64`
wraps to the same minimum. Binary subtraction such as `k - delta` differs:
where DataFusion 56 wraps on integer overflow, Velorix returns
`IntegerArithmeticOverflow` and rolls back the entire update.

## Native post-aggregate projections

The generic DAG can bind aggregate slots before projecting expressions such
as `COUNT(1) * COUNT(*)` and `arrow_typeof(BIT_AND(amount))`. Projection
slots and final output names are distinct: a repeated aggregate can be reused
without accepting duplicate final names. Hidden slots count against work
budgets on live updates and restore. A bare `MEDIAN(NULL)` returns Arrow Null,
not a nullable Float64. IEEE floating division preserves signed infinities
and NaN; integer zero division still fails. These are bounded native cases,
not coverage of all aggregate expressions or JSON encodings of non-finite
values.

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
- Only admitted scalar expressions/types and the [NULL percentile case](#implicit-singleton-null-percentile)
  below are supported. Source references, general aggregates, grouping,
  windows, `DISTINCT`, `WITH`, `ORDER BY`, and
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

Explicit materialization budgets without authoritative relation ingest can
be used for a verified source-free view or published closure. Each leaf must
be a [verified Constant or source-free NativeDag](../../crates/velorix-api/src/view_admission.rs)
and each published edge must match its producer. This does not relax
relation-bound admission. Do not combine explicit materialization controls
with an epoch or page token. Query selectors run over published output, not
the source SQL.

### Implicit singleton NULL percentile

With no `FROM` or `WHERE`, the native **Constant** planner can fold a
top-level `percentile_cont(NULL, p)` or its direct `arrow_typeof` wrapper:

```sql
SELECT percentile_cont(NULL, 0.5) AS v,
       arrow_typeof(percentile_cont(NULL, 0.5)) AS t;
```

The single row contains a NULL of Arrow type `Null` and the UTF-8 string
`Null`. A nullable `Float64` is not equivalent. The DataFusion 56 SLT header
for the first column is `?`, not the older `R`. This is not the DataFusion
projection path or the numeric NativeDag aggregate over `VALUES`.

Both positional arguments are checked even under type inspection. The sample
must be **untyped** NULL. The probability must be a finite numeric literal
in `[0, 1]`; parentheses and unary `+` are allowed. Typed NULL samples, casts
or arithmetic for `p`, aggregate modifiers, nested scalar uses such as
`coalesce` and use inside `VALUES` do not qualify for this fold. This does
not allow a bare `SELECT NULL`.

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
store. These tests do not establish mixed VALUES and registered-relation support.
These checks do not qualify the full SQL corpus, OS restart, storage providers
or performance.

### Joins of registered and published relations

A consumer can bind a registered relation alongside a producer's published
output. Each input must resolve to one unambiguous identity. Demand replay
tracks source publication spans and producer pages or signed commits under
one work budget. A complete result requires both the physical source cut and
the producer cursors. A change on either side invalidates reuse for a fresh
read. This is different from mixing inline VALUES with a registered relation.

**Shared physical roots.** At full completion, a demand checkpoint records
a digest for each underlying registered relation in `root_cuts`. It covers
the relation identity, namespace, partition offsets and publication identities,
even for a relation with no rows. A verified source-free closure has an empty
map; missing evidence is not an empty map.

For example, a view might join `orders` to totals derived from `orders`
through two published views. The [consumer](../../crates/velorix-api/src/demand_materialization_published.rs)
compares the direct cut with the roots of each [selected producer commit](../../crates/velorix-api/src/demand_published.rs),
not a newer partial head. The same check applies when two published branches
share a root. If the digests disagree, the consumer reports
`dependency_pending` without advancing its checkpoint. Retry after the
dependencies catch up. A fresh read checks the sealed map against the
observed inputs before reusing a certificate.

**Partial replay and pinned reads.** A completed bootstrap does not imply
that subsequent replay is complete. Partial work can be checkpointed for
resume, but it does not seal new roots or publish a producer commit. An old
certificate for the same predicate cannot authorize a partial published
consumer. A physical-only view can still serve a certified narrow scope;
that proof does not authorize a full read.

Single-view and multi-view demand reads [pin the completed checkpoint](../../crates/velorix-api/src/query_serving.rs).
If the worker returns only an epoch, the fetched checkpoint must match it.
A missing or changed head at pin time returns `409 Conflict` rather than
silently switching epochs. A [certified continuation](../../crates/velorix-api/src/demand_pagination.rs)
resolves the original checkpoint through its predecessor chain and checks
the query, scope, output schema and checkpoint identity. A newer partial
head does not retarget the page.

For a multi-table `POST /v1/query` read, each demand input must be fully
materialized. The server compares the sealed digests of shared roots across
the pinned inputs. View-local epochs can differ. Skew returns `202 Accepted`
with `materialization.status = dependency_pending` and no result rows;
retry the whole query. A completed input missing its sealed map fails closed
with `409 Conflict`. Non-demand reads and published-only `EXPLAIN` are
unchanged. Matching shared roots does not provide a global transaction
across unrelated sources.

Focused [replay tests](../../crates/velorix-api/src/demand_materialization.rs)
exercise ingest between ancestor and consumer reads and pause/resume after
partial replay. The pagination tests cover a newer partial head; the
`multi_demand_cut_tests` check the comparison and response directly, not a
concurrent HTTP workload.

The [registry](sql-coverage-plan.md#current-query-level-support-registry)
exercises grouped sums over an inner join and a downstream grouped count.
Each SELECT is declared separately. This evidence does not imply support
for arbitrary graphs, multi-statement HTTP DDL or arbitrary join predicates.

### Bounded NativeDag projections

These paths run immutable DataFusion 56 expressions **inside** the
materialized runtime. They do not authorize arbitrary DataFusion queries.
The source-free paths use a private one-row seed, not a registered input.
They require a plain `SELECT` without `FROM`, `WHERE`, grouping, ordering
or limits. Admission checks the entire projection before constant folding:
at most 1,024 outputs, a shared 4,096-node expression budget and a SQL byte
budget. The physical result must round-trip through the declared Arrow
schema. Runtime expansion limits still apply.

**Source-free arrays.** A projection can return terminal Arrow `List`
columns, scalar results of admitted array functions, or both. For example:

```sql
SELECT [1, NULL, 3] AS items, array_append([1, 2], 3) AS appended,
       array_remove([1], 1) AS emptied, CAST(NULL AS BIGINT[]) AS absent;

SELECT array_length([1, NULL, 3]) AS n, array_position([1, 2, 2], 2) AS pos;
```

The second query returns `n = 3`, `pos = 2`. A NULL list, `[]` and `[NULL]`
remain distinct. Expressions cannot use volatile calls, columns, placeholders
or subqueries. The function allowlist applies at every depth: wrapping
`list_repeat` or `list_resize` in `array_length` cannot bypass it. Explicit
and inferred output names cannot start with `__velorix_` (case-insensitive).

**Numeric replacement.** The [planner](../../crates/velorix-core/src/view_plan/generic_dag.rs#L1927)
admits `array_replace`, `array_replace_n`, `array_replace_all` and their
`list_` aliases only as top-level outputs. They replace the first match,
up to a specified number of matches, or all matches, respectively.

```sql
SELECT array_replace([3, NULL, NULL], NULL, 5) AS first_match,
       array_replace_n([7, 1, 7, 7], 7, -2, 2) AS two_matches,
       list_replace_all([7, 1, 7, 7], 7, -2) AS all_matches;
```

The row is `[3, 5, NULL]`, `[-2, 1, -2, 7]`, `[-2, 1, -2, -2]`. The input
must be NULL, a flat numeric/NULL literal constructor, or a one-layer
numeric list `arrow_cast` as described below. Match and replacement values
must be numeric literals (optionally signed) or NULL. The fourth argument
to `_n` must be NULL or an integer literal of magnitude at most 4,096.
Computed counts, text or nested replacements, and replacement calls inside
other expressions are rejected.

**List casts and stored layouts.** For source-free array projections,
`arrow_cast` takes a single-quoted type descriptor. The [literal-shape
checks](../../crates/velorix-core/src/view_plan/generic_dag.rs#L3897) allow
up to 16 layers of `List`, `LargeList` and `FixedSizeList` over signed or
unsigned 8/16/32/64-bit integers, `Float32`, `Float64`, `Boolean` or `Utf8`.
Non-NULL inputs must match the declared shape using literal constructors
(`[...]`, `ARRAY[...]`, `make_array` or `make_list`) and matching leaf
values. Each fixed width must equal the constructor length and be written
as a decimal integer from 1 to 4,096 without leading zeros. NULL and empty
lists are allowed only where they do not hide a fixed dimension. The
shared expression budget still applies. Neither `ListView` nor
`LargeListView` is admitted here.

```sql
SELECT array_slice(arrow_cast(['a', NULL, '한', 'd'], 'LargeList(Utf8)'), 2, 3) AS letters,
       arrow_cast([[1, NULL], [3]], 'LargeList(List(Int64))') AS groups_of_ids,
       arrow_typeof(arrow_cast(['a'], 'LargeList(Utf8)')) AS physical_type;
```

DataFusion sees the original layout: `physical_type` is `LargeList(Utf8)`.
Only at the output boundary does the [runtime](../../crates/velorix-runtime/src/materialized_view_runtime/datafusion_scalar_expr.rs#L101)
convert each list layer to Arrow `List` and `Utf8View` to `Utf8`. The cast
can fail and the output byte limit still applies. Here the published
columns contain `[NULL, '한']` as `List<Utf8>` and `[[1, NULL], [3]]` as
`List<List<Int64>>`. This does not change registered input layouts.

**Lifecycle evidence (Id).** The targeted [public API tests](../../crates/velorix-api/src/source_free_array_tests.rs#L116)
passed for both examples above. First demand publishes a `NoInputCut`.
The [restart helper](../../crates/velorix-api/src/source_free_array_tests.rs#L378)
recreates the reader with the same in-memory stores, checks published-page
access, compares JSON and Arrow rows without resubmitting SQL, and verifies
that the checkpoint pointer is unchanged. An unrelated explicit input is
rejected before publication. This is not an OS restart or live-storage test.
Separate [runtime tests](../../crates/velorix-runtime/src/materialized_view_runtime/datafusion_scalar_expr.rs#L7013)
cover checkpoint restore, nesting and output limits. The [SLT tests](../../crates/velorix-runtime/tests/datafusion_slt_adapter.rs#L2029)
compare selected replacement and nested-list results with DataFusion.
They allow bounded noncanonical list layouts only in oracle results, not
in native snapshots or fixture inputs.

**Source-free `ANY` and `ALL`.** The [projection planner](../../crates/velorix-core/src/view_plan/generic_dag.rs)
admits a quantified comparison as a top-level Boolean output, optionally
parenthesized or aliased. Operators are `=`, `<>`, `<`, `<=`, `>` and `>=`.

```sql
SELECT 5 > ANY(make_array(6, NULL)) AS matched,
       5 = ALL(arrow_cast(make_array(), 'List(Int64)')) AS all_equal;
```

The left operand and plain list elements may be numeric literals (including
unary signs), NULL or NULL cast to `INT`, `INTEGER` or `BIGINT`. The right
operand may be a flat `[...]`, `ARRAY[...]`, `make_array` or `make_list`
constructor, a typed NULL array such as `NULL::INT[]`, or a numeric
`arrow_cast` with exactly one `List` or `LargeList` layer. Unlike ordinary
projections, quantifiers do not admit `FixedSizeList` casts. The planner
keeps the quantifier intact so evaluation can distinguish empty lists,
NULL lists and NULL elements.
This does not admit `SOME`, subqueries, column operands, nested lists or
quantifiers inside other expressions. Type resolution and the shared
projection budgets still apply.

The [quantifier tests](../../crates/velorix-core/src/view_plan/generic_dag.rs#L3787)
check planner admission and rejection, not public API lifecycle behavior.

**Source-free scalar projections.** A separate
[closed-call check](../../crates/velorix-core/src/view_plan/generic_dag/closed_scalar.rs)
checks every item before folding. It accepts the two-argument calls in the
table and the bounded `EXTRACT`, `SIMILAR TO` and regex forms below. Function
names must be unqualified and unquoted. An array or another valid item cannot
authorize an invalid sibling. These restrictions do not define the separate
Constant grammar.

| Call | Accepted inputs on this path |
| --- | --- |
| `find_in_set` | Text literals of at most 4,096 bytes each without NUL, or NULL. A single plain `STRING` or `VARCHAR` cast is allowed. |
| `date_part` | A supported unit and a typed DATE or zone-free TIMESTAMP literal, or the TIME expression below. Non-NULL values must parse in range; no offsets or inferred session zone. |
| `trunc` | Signed or unsigned fixed-point literal with at most 15 digits, no exponent, and an integer literal scale from −15 to 15. |

```sql
SELECT date_part('year', CAST('2020-01-01' AS DATE)) AS y,
       find_in_set('b', 'a,b,c') AS pos, trunc(1.25, 1) AS t;
```

The API example returns `y = 2020`, `pos = 2`, `t = 1.2`. An array in a
sibling column cannot bypass the two-argument `trunc` limits.

**TIME extraction.** The [workspace](../../Cargo.toml) enables DataFusion
56.0.0 `datetime_expressions`. DataFusion performs the conversion and
extraction; TIME is an intermediate value, not an output type on this path.

```sql
SELECT date_part('hour', arrow_cast('23:32:50'::time, 'Time32(Second)')) AS h,
       extract(us FROM arrow_cast('23:32:50.123456789'::time, 'Time64(Nanosecond)')) AS us_part;
```

The expressions return `23` and `50123456` respectively: the microsecond
field includes whole seconds. Use `hour`, `minute`, `second`, `millisecond`,
`microsecond`, `nanosecond` or `epoch`. Only `EXTRACT(field FROM ...)` also
accepts unquoted `us` for microseconds. The inner argument must be a zone-free
TIME literal (`HH:MM:SS` with optional 1–9 fractional digits) or a TIME-typed
NULL. The literal `arrow_cast` target must be `Time32(Second)`,
`Time32(Millisecond)`, `Time64(Microsecond)` or `Time64(Nanosecond)`.
Raw integer ticks, invalid clock fields and other unit/width pairs fail
the guard.

**Literal `SIMILAR TO` and `NOT SIMILAR TO`.** DataFusion evaluates the
original predicates. A dot, `^` and `$` are literal characters, not regex
wildcards or anchors. `%` and `_` retain SQL wildcard semantics.

```sql
SELECT 'a.' SIMILAR TO 'a.' AS exact_dot,
       'ab' SIMILAR TO 'a.' AS other,
       'ab' NOT SIMILAR TO 'a.' AS negated;
```

The results are `true`, `false` and `true`. Both operands must be plain
single-quoted strings or NULL. A NULL operand yields NULL but does not
disable checks on the other operand. The subject limit is 4,096 bytes,
the pattern limit is 128 bytes, and the projection may contain at most 16
`SIMILAR TO`, `NOT SIMILAR TO` and regex calls combined, including those
with NULL arguments. Neither string may contain NUL. Patterns cannot
contain backslashes, parentheses, brackets, braces, `*`, `+`, `?` or `|`.
No `ESCAPE`, casts, dynamic patterns or relation filters are admitted by
this source-free path.

**Source-free projection checks.** Before persisting a verified source-free
DataFusion projection, the declaring node evaluates it with the configured
runtime factory. Invalid expressions fail before publication. Forwarding
nodes leave this check to the declaring worker. This is a one-row check,
not a backfill or an evaluation of registered inputs.

When the runtime compiles such a projection, including on checkpoint replay,
the retained Arrow output is limited to the smaller of 64 MiB and
`max_expansion_bytes` (16 MiB by default in the runtime). Lowering the
limit can reject previously accepted output during recovery. This check
does not cap temporary allocations or total process memory. Projections
over registered inputs keep their separate policy and DAG accounting.

**Literal regex calls (DF56).** Only these three calls qualify as complete
projection items. Arguments are positional; brackets mark optional trailing
arguments. Any argument may be a bare NULL, but all others are still checked.

- `regexp_like(subject, pattern[, flags])`
- `regexp_count(subject, pattern[, start[, flags]])`
- `regexp_instr(subject, pattern[, start[, occurrence[, flags[, subexpression]]]])`

Use single-quoted or `E'…'` string literals. The subject is limited to 1,024
UTF-8 bytes and the pattern to 128; neither may contain NUL. Flags are zero
to three ASCII letters. A pattern cannot contain `{`, `}` or `(?`. It may
contain at most eight `(` characters, four occurrences of `*`, `+` and `?`
combined, and four occurrences of `[`, backslash and `|` combined. These
counts include escaped characters and characters inside bracket classes.

Numeric arguments use one to four ASCII digits, without decimals or exponents.
`start` and `occurrence` allow one leading `+` or `-` and a magnitude up to
4,096. `subexpression` must be unsigned and between 0 and 8. These are syntax
limits, not a guarantee of success: DF56 handles malformed patterns, invalid
flags and zero, negative or past-end positions without a rewrite.

```sql
SELECT regexp_like('fooBarbeQuebaz', '(bar).*(que)', 'is') AS matched,
       regexp_count('ABCABC', 'Abc', 1, 'i') AS matches,
       regexp_instr('abc def abc def', '(abc) (def)', 1, 2, 'i', 2) AS pos;
```

The guard rejects `regexp_like('aaa', 'a{3}')` (braces),
`regexp_count('abc', 'a', 'i')` (the third argument is a position) and
`regexp_instr(NULL, NULL, 1, 1, '', 9)` (subexpression out of range).
Columns, parameters, casts, computed arguments and modifiers such as
`DISTINCT`, `FILTER` or `OVER` are outside this path.

**One registered relation with a List column.** A direct scan feeds one
DataFusion projection and a keyless output. An ordinary scalar projection
keeps one row per input; the separate `UNNEST` form below can emit zero or
more. For example, with `items` backed by `List<Int64>` and an Int64 `needle`:

```sql
SELECT id, array_has(items, needle) AS found FROM array_inputs;
```

The list cannot be a key or event-time column. Its Arrow layout must match
the declared element types recursively. This path cannot return a list or
add a wildcard, filter, join, grouping, window, ordering or limit. A simple
table alias is allowed; qualified columns must use the visible name, not a
hidden original name or another qualifier. Table aliases cannot rename the
column list. Use `AS` to name computed outputs. The bound SQL guard rejects
`__velorix_` anywhere in the statement, regardless of case.

The row-preserving form permits selected `array_*` / `list_*` operations
such as membership, position and length, subject to function resolution and
type checks. Constructors (`[...]`, `make_array`, `make_list`) must contain
only literal trees on this path: `array_length([[1], [2, NULL]])` passes the
guard, but `array_length([items, items])` does not. Parentheses, nesting and
constructor aliases do not bypass this restriction. The constructor depth
limit here and the persisted list type depth limit are both 16. Runtime
budgets account for nested slots, including NULLs, and output multiplicity.

**Historical 56L evidence.** The five `source_free_array_tests` in
`target/apiAllL.log` cover source-free array pages, array-derived scalar
results, the three-call example, unsafe SQL rejection before publication
and the registered `array_has` case. The page and closed-scalar tests check
JSON and Arrow after recreating the reader; the registered case also checks
further ingest. These are in-process API tests with in-memory stores, not
OS restart or storage-provider verification.

`target/runtime56L.log` covers the inventory test target, including typed
list inputs, bound-list CTAS recovery and unsafe lambda rejection. Its
bounded dialect probes do not add public lambda support. The separate
[56L inventory failed](sql-coverage-plan.md#intermediate-56l-snapshot);
these focused cases do not qualify the whole SQL surface.

Earlier component evidence in `target/runtime56J.log` covers nested list
pages, deltas and checkpoint restore, recovery without duplicating the
one-row seed, signed scan replay and constructor guards. It is not a 56L
rerun or a public API test of every nested layout.

#### Bounded SELECT-list UNNEST

Each `UNNEST` must be a whole select item, with one positional argument and
no modifiers. The [SQL guard](../../crates/velorix-core/src/view_plan/generic_dag/unnest.rs)
checks **all** items together before optimization:

- Without `FROM`, use flat literal arrays (`[...]` or `ARRAY[...]`). The
  private seed supplies one input row, not a one-row limit on the result.
- Over one registered List scan, each call can take a direct canonical
  Arrow `List` column with a supported scalar element type, or a flat
  literal array. For example, register `t` with nullable `items: List<Int64>`
  and scalar `id: Int64`. Bind `t` explicitly in the view request.
- Other items may only be scalar literals or, on a scan, direct scalar
  columns. Literal elements and scalar literals may be numbers (including
  signed numbers), booleans, single-quoted strings or NULL. DataFusion
  must resolve the types and the output must fit the materialized schema.

```sql
SELECT unnest([1,2,2,3]) AS item;
SELECT unnest(items) AS item, id FROM t;
SELECT unnest([1,2,3]) AS a, 7 AS marker, unnest([4]) AS b;
```

The first result contains two copies of `2`. In the second, a NULL list or
`[]` emits no rows, while `[NULL]` emits one row with a NULL item and the
parent's `id`. Multiple calls **zip by position per parent**, not by
Cartesian product. The longest list sets the row count; shorter, empty or
NULL lists supply NULLs for missing positions. The last example produces
`(1,7,4)`, `(2,7,NULL)` and `(3,7,NULL)`. Each emitted row inherits the
parent's scalar values and signed weight. The result is a bag, not a
guarantee of read order.

Expanded columns are nullable. Output names must be unique. Without an
explicit output alias, `SELECT unnest(items) FROM t AS q` names the
column `UNNEST(q.items)`; literal expressions keep DataFusion's inferred
titles. Quoted aliases preserve case. The visible qualifier rules above
apply, and `__empty_one` and the `__velorix_` prefix are reserved.

This is not a table function or a general scalar call. Admission rejects
`FROM UNNEST`, lateral joins, `UNNEST_OUTER`, nested calls or lists,
expanding structs, `unnest(NULL)`, computed arguments such as
`unnest(make_array(1,2))`, and expressions such as `unnest(items) + 1`.
List-valued siblings, wildcards, filters, joins, derived sources, grouping,
windows, `DISTINCT`, ordering, limits and correction horizons are outside
this form. The broader list-cast rules above do not apply.

An **unreferenced** Struct column with supported scalar children may travel
with the registered List input. This does not enable Struct expressions or
Struct output. The source bag and checkpoints retain the full input identity:
a NULL parent differs from a present Struct whose children are all NULL.
This matters when the engine retracts a row after a view change. It does
not expose input DELETE or a user-supplied weight.

**Limits and failure.** The projection allows at most 1,024 output columns
and shares a budget of 4,096 expression nodes and 1 MiB of expression
text across all items. The DAG charges `max_expansion_rows`
for the seed or scan, the actual expanded rows and the output stage.
For example, four rows from one literal seed cost nine work rows, not
four. The [expansion kernel](../../crates/velorix-runtime/src/materialized_view_runtime/datafusion_scalar_expr/list_expand.rs)
checks cumulative rows and estimates bytes before gathering, including
padding, repeated values and parent indices. It also checks retained Arrow
memory against the smaller of 64 MiB and the remaining
`max_expansion_bytes` budget (16 MiB by default). An expansion error aborts the candidate
epoch without truncating the result or advancing the committed view.
For scans carrying an unread Struct, the runtime checks the complete
checkpoint including plan and catalog metadata before advancing, not just
the encoded engine state. It reuses the prepared state for this check.
Source-free preflight can reject the view before publication.

The [API tests](../../crates/velorix-api/src/source_free_array_tests.rs)
specify duplicate preservation, late append and same-offset retry, reader
rebuild with in-memory stores, and nested/lateral rejection. Verification
is pending; an aborted run is not a pass or an admission rejection.

### FixedSizeBinary projections

The generic relation catalog pairs logical `Binary { length }` with physical
`FixedSizeBinary { length }` of the same positive byte width. A variable-width
Arrow `Binary` column is not interchangeable. A non-NULL value must have the
declared width. NULL slots still consume fixed-width storage, so projection,
page and checkpoint budgets must account for them before allocation or
publication.

The [S API test](../../crates/velorix-api/src/source_free_array_tests.rs)
`fixed_binary_projection_preserves_width_nulls_and_checkpoint` registers a
nullable three-byte column, creates a view and reads its materialized rows:

```sql
SELECT payload, arrow_typeof(payload) AS physical FROM byte_inputs
```

Ingest rejects `0x0001` (HTTP 400). At the same offset it accepts
`0x0001ff` and NULL. Both rows report `FixedSizeBinary(3)` before and after
reopening the reader. Ingesting `0xff0102` then preserves all three rows and
advances the checkpoint epoch. The test recreates API state in the same
process with in-memory metadata and objects. It does not restart a server
or exercise cloud storage.

`target/apiFixedS.log` also covers incompatible comparison widths, NULL-slot
limits and page accounting. `target/core56S.log` covers schema and batch
validation, incremental keys, nullable bytes and publication integrity.
`target/runtime56S.log` covers bounded casts, empty and NULL batches,
checkpoint budgets and a typed CTAS scan in the SLT adapter. The adapter
does not grant public CTAS support: five former `binary.slt` failures matched
only in isolation and the width-3 vs width-2 comparison was rejected.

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

### Power domain errors

For the native `PowerFloat64` kernel, either NULL operand propagates NULL.
A zero base (including negative zero) with a negative exponent raises
`ExpressionEvaluationError::ZeroToNegativePower`. A failing Constant
evaluation must not commit partial output. The generic SLT error check
requires the independent DataFusion compute error as well as the native
error; matching text alone is insufficient. This is **not Spark semantics**:
`pow(0.0, -1.0)` does not satisfy a Spark expectation of `Infinity`.

## Global row counts over a registered table

`POST /v1/views` admits plain, unquoted `COUNT()` as a global NativeDag
aggregate over one registered table. A table alias and a supported row-level
`WHERE` are optional. For example:

```sql
SELECT COUNT() AS empty_args, COUNT(*) AS star_rows, count(1) AS one_rows
FROM readings AS r
WHERE r.amount IS NULL OR r.amount > 0
```

Each output is a non-null `Int64`, zero when no rows qualify. All three
count duplicates and qualifying rows with NULL values. In contrast,
`COUNT(amount)` skips NULL amounts.

Without aliases the names are `count()`, `count(*)` and `count(Int64(1))`,
respectively. Function case does not distinguish outputs. Explicit aliases
replace those names. Unquoted `n` and `N` collide; `n` and `"N"` are distinct.
Duplicate final names, including collisions with generated names, fail admission.

This zero-argument form does not extend to source-free queries, missing
tables, `VALUES`, derived tables, joins, grouped aggregates, windows,
aggregate `FILTER`, `WITHIN GROUP`, `DISTINCT` or `ALL` modifiers, or quoted
or qualified function names. It does not enable other empty calls such as
`SUM()`. These limits do not change the separate rules for `COUNT(*)` or
`COUNT(column)`.

**[Local X checks](sql-coverage-plan.md#x-local-count-support).** The runtime
compared results with DataFusion 56 across retractions to empty and checkpoint
restores. The [REST tests](../../crates/velorix-api/src/tests.rs) verified
both filtered and unfiltered counts of 3 for `[7, 7, NULL]` before and after
recovery. Appending `[NULL, 9]` raised both to 5. Correcting one 7 to −7
reduced only the filtered count to 4. Retries left results and checkpoints
unchanged. Recovery reused in-memory metadata and object storage in one
process; this is not an OS restart or a public DELETE path.

## Measured evidence and remaining limits

### T to V verification

These historical checks predate Wb and X. They do not cover the new
[zero-argument count](#global-row-counts-over-a-registered-table).

**Core and runtime.** Local V logs record 199 core library, 46 relation and
432 view-plan tests passing (`target/core56V.log`). `target/runtime56V.log`
records 250 runtime library, 328 inventory (13 ignored), 297 materialized
runtime, 12 SQL combination and 13 window tests passing. These are test
functions, not counts of verified original queries.

| Contract | Selected passing V tests |
| --- | --- |
| Literal patterns | [Planner](../../crates/velorix-core/src/view_plan/generic_dag.rs): `source_free_similar_to_preserves_native_predicates_and_shares_one_limit`. [Runtime](../../crates/velorix-runtime/tests/datafusion_slt_adapter.rs): `source_free_literal_similar_to_matches_df56_and_restores`. |
| Implicit NULL percentile | [Constant](../../crates/velorix-core/src/view_plan/constant.rs): `implicit_null_percentile_checks_arguments_even_under_type_inspection`. [Runtime](../../crates/velorix-runtime/tests/datafusion_slt_adapter.rs): `source_free_null_percentile_matches_df56_and_rejects_legacy_real_header`. |
| TIME extraction | [Guard](../../crates/velorix-core/src/view_plan/generic_dag/closed_scalar.rs): `time_extraction_checks_the_entire_nested_cast`. [Runtime](../../crates/velorix-runtime/tests/datafusion_slt_adapter.rs): `date_part_and_extract_arrow_cast_times_match_df56_and_restore`. |
| Power | [Kernel](../../crates/velorix-runtime/src/materialized_view_runtime/expression_eval.rs): `power_domain_error_distinguishes_signed_zero_null_and_valid_powers`. [Runtime](../../crates/velorix-runtime/src/materialized_view_runtime/set_ops.rs): `constant_power_domain_error_does_not_commit_partial_output`. [Inventory](../../crates/velorix-runtime/tests/datafusion_slt_inventory.rs): `generic_power_domain_requires_the_independent_compute_error`. |

**Public API and Clippy.** All 13 [focused router tests](../../crates/velorix-api/src/source_free_array_tests.rs)
passed (`target/apiFocusV.log`). They are a subset of the 543 passes in
`target/apiAllV.log`, not additional tests. Seven were ignored in the full
API suite (three local S3 and four scale/performance tests). Local workspace
Clippy passed (`target/clippy56V.log`).

The literal-dot, TIME extraction and NULL-percentile cases read materialized
JSON and Arrow output after recreating the reader with the same in-memory
metadata and object store. They verify that the checkpoint pointer is
unchanged. This is **reader recovery in one process**, not an OS restart.
The negative cases check that invalid patterns, percentile arguments and
TIME bounds are rejected before publication.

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

The **historical source252** DataFusion 55.1.0 diagnostic recorded:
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
Exact EXPLAIN strings are in scope for [published reads](#explain-on-published-output).
The public SQL contract excludes input `DELETE`, while internal
signed retractions remain runtime maintenance. The runtime must execute admitted
views natively without a DataFusion source-query fallback.

The [admission matrix](#admission-matrix) describes configured server policy.
The `StandingRuntime` execution-mode label does not mean eager materialization.
The rows do not imply general SQL, full dependency-DAG, or benchmark
qualification. Read-time DataFusion queries published output under a
separate policy; it is not a source-query or view-admission path.

## Product flow

1. `POST /v1/relations` registers an explicit relation schema and key.
2. An ingest endpoint validates schema-bound rows and commits an ingest epoch.
3. `POST /v1/views` admits a typed native plan over registered or published
   inputs, or an admitted source-free Constant or NativeDag plan.
4. In configured authoritative mode, new-view materialization is deferred;
   queries and explicit backfill advance bounded demand work. Legacy mode
   retains eligible eager ingest updates. Existing eager checkpoints keep their
   behavior.
5. The view query endpoint reads published output, never source batches. A
   demand query may return `202 Accepted` while required work remains or is
   paused/yielded; `200 OK` means the requested step/scope is complete at its
   declared cut, not necessarily that the whole view is complete.

Verified source-free views are demand-managed even without relation ingest.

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
writes a bounded staging object, and publishes it through metadata. For
demand-managed views, ingest acknowledgement does not mean the runtime has
applied the batch. A complete checkpoint records validated input coverage.
During recovery, the replay frontier and checkpoints drive a fresh capture
and validation of the relation source cut from Meta.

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
“Experimental-gated” requires `VELORIX_EXPERIMENTAL_ADVANCED_VIEW_FEATURES=true`
for materialized analytic windows (`OVER`). Event-time windows, typed two-input
join projections and subquery membership do not themselves require this flag.
“Internal but publicly unreachable” means a runtime test exists but public
schema derivation/admission does not expose it; it is not a product capability.
“Default public path; API E2E/restart verification pending” means the default
API can reach the validator and runtime, but an API
admission-to-materialization-to-restart test has not yet supplied end-to-end
evidence for that family.

| SQL family | Status | Exact bounded scope / evidence |
| --- | --- | --- |
| Source-free Constant and published consumers | Default public, bounded | Source-free scalar `SELECT` with optional admitted Boolean `WHERE`, or rectangular typed `VALUES`; bag output preserves NULLs/duplicates. Tested published-input consumers bootstrap at their own cuts and can reuse a complete proof for validated new scopes. Source130/133 evidence and limitations are described above. |
| Source-free NativeDag VALUES | Public API verified, bounded | Admitted typed VALUES sources with bounded NativeDag operators; no mixed registered-relation sources or VALUES joins. Factory and `public_values_*` tests cover the scope and restrictions described above. |
| Array and closed scalar projections | Bounded API cases (S) | [NativeDag projections](#bounded-nativedag-projections): source-free lists, array-derived scalars or selected literal calls; row-preserving scalar projections over one registered List scan. |
| SELECT-list `UNNEST` | Default public path; [local HTTP and reader rebuild tests](../../crates/velorix-api/src/source_free_array_tests.rs) | [Bounded expansion](#bounded-select-list-unnest): flat literal arrays without a source; direct List columns or flat literal arrays on one registered scan. Multiple calls zip with NULL padding. No table function, lateral join or recursive expansion. |
| Source-free numeric replacement, list casts and quantified comparisons | Targeted API cases (Id); planner cases for `ANY`/`ALL` | [Bounded projections](#bounded-nativedag-projections): public reader restart covers flat numeric replacement and text/nested `LargeList` results stored as `List`. Fixed-size casts have runtime/oracle examples. Quantified comparisons use flat numeric lists only. |
| Literal `SIMILAR TO` / `NOT SIMILAR TO` and TIME extraction | [Bounded API cases (V)](#t-to-v-verification) | [Source-free DataFusion projections](#bounded-nativedag-projections): literal dot with both operators and selected clock fields. |
| `percentile_cont(NULL, p)` without input | [Bounded API case (V)](#t-to-v-verification) | [Implicit singleton](#implicit-singleton-null-percentile) on the Constant path. The API case checks `p = 0.5`, Arrow `Null` and the type string, not general aggregates. |
| Fixed-width binary projection | Bounded API case (S) | [Registered nullable bytes and `arrow_typeof`](#fixedsizebinary-projections), reader recovery and continued ingest. No implicit width conversion. |
| Filters and projections | Default public | One registered relation, key-preserving direct projection plus bounded `WHERE` predicates. `filter_project_*` plan tests and REST tests in `crates/velorix-api/src/tests.rs`. |
| Computed Int64 projections | Default public | Registered Int64 columns/literals and the admitted deterministic arithmetic, casts, `abs`, `greatest`/`least`, `coalesce`, `CASE`, and `if` forms. Output key, type, and nullability must match the derived schema. `filter_project_sql_accepts_computed_int64_projection`. |
| `SELECT DISTINCT` | Default public | Only when the output has a valid, non-duplicated output key; `DISTINCT ON` is rejected for filter/project views. The plan tests at `view_plan.rs:775` through `:887` cover admitted and rejected key shapes. |
| Generic homogeneous UNION | Default public, bounded | Compatible typed scalar projection and WHERE branches over registered relations; implicit/explicit DISTINCT or homogeneous ALL. Keyless ALL preserves multiplicity; DISTINCT retains counts for partial/final retractions and Arrow restore. Source51 focused public lifecycle and negative tests passed. Mixed ALL/DISTINCT trees and branch joins, grouping, ordering and limits fail closed. |
| Same-relation distinct set operations | Default public | Existing key-preserving specialization for DISTINCT `UNION`, `INTERSECT`, and `EXCEPT` uses validated filter/project branches over one relation with compatible direct projections. Cross-relation `INTERSECT`/`EXCEPT` and unsupported computed branches fail closed. Generic bag UNION, including cross-relation UNION ALL, is described in the preceding row. `filter_project_union_distinct_same_relation_lowers_to_filter_project_plan`, `filter_project_intersect_distinct_same_relation_lowers_to_filter_project_plan`, `filter_project_except_distinct_filtered_left_lowers_to_left_and_not_right`, and `rest_filter_project_union_distinct_view_materializes_outputs`. |
| Bounded nonrecursive CTE sources | Default public, bounded named cases verified | One physical source. Nonrecursive chains and derived wrappers with admitted typed intermediate projections/aliases and filters; lazy filter composition. Source60 core 112, numeric/CTE runtime 3 and typed stages 11 passed. The direct and computed CTE lifecycle cases above passed in source62's full API suite (489 / 1 benchmark ignored). These cover scoped demand and same-owner in-process `InMemory` checkpoint recovery, not OS restart. Multi-source composition, recursive forms in this path, unused or shadowed CTE names, nested `WITH`, and intermediate `ORDER BY`/`GROUP BY`/`LIMIT` remain Planned. |
| Derived-table sources | Default public, bounded named cases | Existing bounded direct-source forms plus anonymous typed projection/filter and single-input aggregate sources. Source146 native lifecycle and source148 API evidence, including exact type/nullability assertions for the named projection/singleton SUM test, are scoped above. Anonymous inputs do not expose inner qualifiers; TypedMap output is keyless, while grouped aggregates retain inferred group keys. Anonymous aggregate ORDER BY, UNION-to-aggregate, broader derived and multi-source forms remain Planned. |
| Grouping and basic aggregates | Default public, bounded shapes | Typed group keys plus `SUM`, `COUNT(*)`, `COUNT(column)`, `MIN`, `MAX`, `AVG`. Native keyless unaliased global `SUM(column + literal)` has nullable Int64 output named `sum`, preserving explicit aliases. The exact public-default API test passed in the source23 suite with same-owner in-memory restore and continued ingest, without event time or OS restart. `single_key_aggregate_*` and `rest_composite_and_global_aggregates_survive_restart_and_final_retraction` remain older bounded evidence. |
| Global `COUNT()` | Default public, bounded | [One registered table](#global-row-counts-over-a-registered-table), optional alias and row filter, no grouping. X REST tests cover aliased `COUNT()`, `COUNT(*)` and `count(1)` together through recovery, correction and retry. |
| `COUNT(DISTINCT column)` | Default public | One input expression per count. The specialized join case is covered by `rest_two_relation_join_count_distinct_view_materializes_outputs`; see the separate NativeDag multi-`DISTINCT` scope below. |
| `HAVING` and aggregate `FILTER` | Default public | Must bind exactly to a projected aggregate/admitted input. `rest_aggregate_having_view_materializes_outputs` and `rest_two_relation_join_having_view_materializes_outputs`. |
| Latest / arg extrema | Default public | One `arg_min(value, ordering)` or `arg_max(value, ordering)`, grouped by the input primary key. `latest_by_key_*` plan tests. |
| Top-K | Default public | `ORDER BY` plus literal positive `LIMIT`/`FETCH`, optional literal non-negative `OFFSET`; public limit is 1,000. |
| Inner join | Default public | Two registered inputs with validated equality/key restrictions and admitted aggregate/project shapes. `rest_two_relation_join_view_materialized_output_survives_api_restart`. |
| Native Boolean truth predicates | Default public and native runtime, bounded evidence | Six truth predicates pass native runtime comparisons against DataFusion and a truth table, including replacement and Arrow restore. Source32 focused HTTP cases verify default-policy declaration, duplicate/NULL input, query, exact checkpoint GET, same-owner reconstruction and continued input. No event-time lateness, OS restart or live-provider proof. |
| Typed two-input join projections and post-join filters | Default public path; API E2E/restart verification pending | One INNER, LEFT, RIGHT, or FULL equijoin with qualified or unambiguous unqualified `ON` key equalities (plus `INNER JOIN` residual `ON` predicates folded into the join filter; outer-join residual `ON` predicates fail closed); direct and typed computed projections may reference either input, and a typed boolean `WHERE` filters joined rows. FULL JOIN derives its internal coalesced equality key independently of projected payload columns. Runtime coverage: `computed_join_projection_filter_retractions_and_restart_use_join_deltas`, `full_join_output_key_tracks_coalesced_key_after_computed_projection`, `full_join_payload_only_projection_preserves_values_and_multiplicity`, and `typed_join_unqualified_on_and_inner_residual_on_retract_and_restore`. |
| Outer joins | Default public | Narrow left/right grouped forms and a narrow full join with the required coalesced key; raw/general outer joins are rejected. `rest_left_join_left_group_key_view_materializes_unmatched_left_rows` and `rest_right_join_swaps_operands_and_materializes_unmatched_right_rows`. |
| Self join | Default public | Two aliases of one relation, one non-primary scalar equality, global `COUNT(*)` only. `rest_self_join_atomic_fanout_survives_restart_replay_and_final_retract`. |
| Semi / anti join | Default public | Bounded correlated `EXISTS`/`NOT EXISTS` with one direct scalar equality. These test row existence, not nullable membership. `correlated_exists_*` and `rest_exists_and_not_exists_views_survive_restart_and_match_transitions`. |
| `IN (SELECT …)` / `NOT IN (SELECT …)` | Default public, bounded | [Single-column membership](#nullable-subquery-membership) in projections and filters, including nullable keys, negation and Boolean combinations. No correlated or tuple membership. |
| Three-way join | Default public | Exactly three inputs, left-deep inner joins, complete composite-PK equalities, root-PK projection/grouping, and one `COUNT(*)`. `rest_three_input_composite_pk_join_uses_binary_dag_and_survives_restart`. |
| Cross join | Default public | Specifically validated two-input cross-join projection (`validate_supported_cross_join_sql`), not general join composition. `rest_join_families_materialize_retract_and_restart` checks all Cartesian pairs, API-state restore and post-restore retraction. |
| Event-time windows | Default public, bounded | `TUMBLE`, `HOP`, and `SESSION` over the validated aggregate shape and declared event-time/watermark contract. Latest runtime integration verifies TUMBLE/HOP full-row published corrections, output schema hash and membership fences, unchanged source `Reject`/`DropWithEvidence`, undo, same-version restart, and encoding fences. `tumbling_event_time_aggregate_sql_accepts_subsecond_interval_units` and `rest_hopping_window_advanced_aggregate_view_survives_api_restart`. |
| Three-stage aggregate/filter/projection | Named path verified; general DAG remains planned | Window/DAG corpus classifies the original three-stage case as `Supported`, not `RunnerError`. `public_three_stage_aggregate_filter_projection_survives_late_insert_and_restart` passed in remote CI `46930229052` with the common schema-hash fence. Downstream published event-time/frontier semantics remain unimplemented; arbitrary multi-stage late correction is not established. |
| Recursive CTE | Default public | The default API reaches the narrow positive `UNION DISTINCT` fixpoint grammar; arbitrary recursive SQL is rejected. Two-CTE definitions are admission-validated, but execution follows the first CTE because the outer query selects only it. Restore recomputes and validates that reachable closure. Runtime evidence: `recursive_cte_materializes_closure_exactly_across_retract_restart_and_fail_closed`; API admission-to-materialization-to-restart evidence: `rest_recursive_cte_outer_first_ignores_disjoint_second_cte_across_restore` (disjoint second-CTE input is excluded from output). |
| Interval join | Default public | Two-input inner overlap with exact strict endpoint comparisons and bounded projection, with no grouping or `HAVING`. Runtime evidence: `interval_join_materializes_overlap_retraction_and_restart`; public API evidence: `rest_join_families_materialize_retract_and_restart`, including disjoint/touching intervals, API-state restore and post-restore retraction. |
| Temporal/as-of join | Default public | The default API can reach the bounded two-input temporal/equality/projection validator/runtime. Runtime evidence: `temporal_join_materializes_asof_match_and_retracts`; API restart/retraction evidence: `rest_temporal_asof_join_materializes_retracts_and_restores`. |
| Continuous percentile (NativeDag) | Default public, bounded | `PERCENTILE_CONT` and `QUANTILE_CONT` accept admitted Int8/16/32/64, UInt8/16/32/64, Float32, and Float64 input expressions in supported grouped or global NativeDag shapes, including source-free VALUES. Two-argument `(value, p)` and inline `ORDER BY` or `WITHIN GROUP (ORDER BY value)` forms are supported; ordering has one expression, and an explicit value must match it. ASC/DESC and `NULLS FIRST`/`NULLS LAST` are accepted; NULL samples are excluded regardless of NULL placement, and an empty non-NULL population returns NULL. Float32 produces Float32; integer and Float64 inputs produce Float64. NaNs are ordered samples; infinities fail at runtime. The percentile parameter is a finite numeric literal in `[0,1]`, optionally nested or unary-signed. Aggregate `FILTER`, `DISTINCT`, window `OVER`, arithmetic percentile expressions and `CAST` of the percentile parameter are unsupported. Public lifecycle evidence: `public_percentile_grouped_late_retry_projection_and_fresh_recovery`; independent exact-oracle evidence: `matches_go_exact_percentile_fixture`. |
| Median and specialized percentile | Default public, bounded paths | The grouped specialization supports direct Int64 `median`, `percentile_disc`, and `percentile_cont` with validated percentile literals in `[0, 1]`; it does not support these in join output-schema construction. A separate bounded NativeDag path supports Float32/Float64 MEDIAN, including grouped and global shapes. Other shapes and types remain subject to admission; the evidence and limits above do not establish general median support. Public factory evidence for the Int64 specialization: `rest_grouped_median_and_percentiles_materialize_and_survive_api_restart`; runtime evidence: `percentile_aggregates_are_exact_across_retract_and_restart`. |
| `ROW_NUMBER`, `RANK`, `DENSE_RANK` | Experimental-gated | Bounded single-input rankings and rank filters; also a ranking view over published grouped totals. Default admission rejects analytic windows. See [56E ranking evidence](#56e-materialized-ranking-and-recovery). |
| Scalar aggregate subquery filter | Default public | Narrow two-input outer comparison against one unfiltered inner global `SUM`, `COUNT`, `MIN`, `MAX`, or `AVG` (including `COUNT(*)`), not arbitrary subqueries. The public factory dispatches `ScalarAggregateFilter`; API evidence: `rest_scalar_aggregate_modifier_admission_and_plain_matrix`. Standalone global SUM has separate source23 API evidence in the grouping row; arbitrary subquery/global aggregate shapes remain unverified. |
| Analytic navigation frames | Experimental-gated; API end-to-end evidence pending | `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, and `NTH_VALUE` with the bounded ROWS grammar. Runtime coverage: `analytic_window_frames_navigation_materializes_and_restores`. |

NativeDag continuous percentile ranks the non-NULL weighted population at
`p * (N - 1)` using the exact binary Float64 value of `p`. Float32/64 NaNs
participate in Arrow total order, including sign and payload. A selected NaN
endpoint yields NaN; other NaNs do not poison finite endpoints. Infinities
remain errors. DataFusion 56 `aggregate.slt:879` matched in isolation.
Finite endpoints interpolate exactly and round once to the output type,
ties to even, subject to runtime resource and input validation. Exact rational
arithmetic is the truth oracle for this policy; a six-digit DataFusion result
does not replace that truth. Original SQLLogicTest expectations remain
unchanged and discrepancies must be reported. Aggregate `FILTER`, arithmetic
or `CAST` percentile-parameter expressions, `DISTINCT`, `OVER`, and nonnumeric
inputs fail closed during admission. The independent Go fixture
provenance records the generator, test, module and wrapper hashes; see
`crates/velorix-runtime/tests/fixtures/exact_percentile_go.provenance.txt`.

### Nullable subquery membership

Use an uncorrelated subquery returning one column. For example, with
matching nullable `BIGINT` keys on two registered relations:

```sql
SELECT p.probe_id,
       p.k IN (SELECT r.k FROM candidates r WHERE r.enabled = 1) AS hit,
       p.k NOT IN (SELECT r.k FROM candidates r WHERE r.enabled = 1) AS miss
FROM probes p;
```

The right-side filter runs **before** membership is evaluated. Apply the
first matching rule to the remaining rows:

| Condition | `IN` | `NOT IN` |
| --- | --- | --- |
| A non-NULL key matches, even if another key is NULL | TRUE | FALSE |
| No rows remain, even for a NULL probe | FALSE | TRUE |
| No match, and the probe or any remaining key is NULL | NULL | NULL |
| Otherwise | FALSE | TRUE |

`WHERE` keeps only TRUE. A standalone positive `WHERE p.k IN (SELECT …)`
can therefore use a specialized semi join: FALSE and NULL both drop the
row. The corresponding anti join requires **both** keys to be non-nullable.
These shortcuts require the entire `WHERE` predicate, direct columns and
an unfiltered subquery. If the subquery filters rows or its source has
only a key column, the planner can still use a mark. A projected result,
nullable `NOT IN` or membership inside
`NOT`, `AND` or `OR` must preserve UNKNOWN.

The [NativeDag planner](../../crates/velorix-runtime/src/materialized_view_runtime/datafusion_scalar_expr.rs)
uses `LeftInMark` when the distinction matters. Each mark joins on one key
per side without a residual join filter, preserves the left columns and
their multiplicities, and appends a nullable Boolean. `NOT IN` negates that
mark, not the two-valued `LeftMark` used for existence. Duplicate right keys
do not multiply output rows. Removing the last match, the last NULL or the
last right row can change marks even without new left input.

- The [key check](../../crates/velorix-core/src/view_plan/generic_dag.rs)
  requires matching logical types **and** Arrow layouts, without implicit
  coercion. Mark keys can be Boolean, signed or unsigned 8/16/32/64-bit
  integers, Decimal128 (matching precision 1–38 and scale ≤ precision), Date32,
  timezone-free nanosecond timestamps, or matching `Utf8`, `LargeUtf8` or
  `Utf8View`. Floating-point, untyped NULL and composite keys are excluded.
- The planner admits membership in projection and filter expressions over
  bound inputs. It rejects outer references, multiple right columns, a
  subquery in the probe, and plans mixing membership with scalar subqueries
  or `EXISTS`. Rejected shapes are not retried as ordinary joins.
  A computed probe such as `k + 1` must be safe to evaluate
  eagerly; it is rejected in short-circuit positions such as the right side
  of `AND` or `OR` and conditional `CASE` branches.
- The [SLT adapter](../../crates/velorix-runtime/tests/datafusion_slt_adapter.rs)
  does not retry this DAG path under default settings when a session time
  zone or decimal-literal parsing is active. An isolated match does not
  establish support for the original session.

[Runtime cases](../../crates/velorix-runtime/tests/native_dag_conformance/in_mark.rs)
cover signed changes, resource limits and checkpoint restore, including
spilled probes. [HTTP cases](../../crates/velorix-api/src/in_subquery_http_tests.rs)
exercise default-policy admission, NULL transitions and in-memory recovery.

### Current coverage: materialized-view `ORDER BY`

Only the outer `ORDER BY` defines view read order. Ordering inside `OVER`,
`WITHIN GROUP` or a subquery does not order the published result.

- **Unbounded reads.** Public schema inference prefers a matching TypedMap
  or NativeDag bag, preserving duplicates. Keyed filter/project, grouped
  aggregate, two-input join aggregate, latest-by-key and event-time window
  plans require a validated output schema and bound sort keys. Use projected
  names, aliases or positive ordinals. NativeDag and keyed plans also accept
  certain repeated projected expressions. Unsupported sorts must not be
  silently dropped. Ordered TUMBLE/HOP views without Top-K retain the
  [correction policy](#event-time-windows-and-bounded-corrections);
  `SESSION` does not accept a correction horizon.
- **Updates and pages.** Retractions remove occurrences; replacements can
  change rank. Reads rank the visible materialized result before slicing,
  not each page independently. Top-K bounds select membership once. A hidden
  filter/project input can select Top-K members but is stripped at publication;
  project the metric if read order matters. Ordered API reads require persisted
  pages and return `MATERIALIZATION_LAG` rather than fall back to canonical
  checkpoint order.
- **NULLs and sessions.** Defaults are `ASC NULLS LAST` and `DESC NULLS FIRST`.
  Unbounded sorts allow explicit placement per key; specialized Top-K does
  not. The NativeDag inventory blocks implicit placement under a non-default
  `datafusion.sql_parser.default_null_ordering` even without NULL rows.
  Explicit placement does not erase prior setup taint or establish session replay.

Focused tests (not run results):
`ordered_tumble_binds_keyed_schema_and_correction_policy`,
`keyed_top_k_pages_rank_published_rows_before_slicing_and_across_restore`,
`ordered_map_retains_duplicates_and_explicit_null_placement`,
`ranked_index_matches_full_sort_across_retractions_and_failed_commit`,
`weighted_pages_resume_across_restore_but_not_after_a_late_correction`,
`ordered_keyed_read_cannot_fall_back_to_canonical_checkpoint_order` and
`ordered_dag_checks_session_null_order_even_without_null_rows`.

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
product exclusion. Unsupported view shapes such as correlated or tuple
`IN`/`NOT IN`, correlated non-equi semi-join subqueries, `COUNT(DISTINCT *)`,
`MEDIAN(DISTINCT …)`, grouping-set expansions above 64
branches, general navigation frames outside validated window shapes, recursive
forms outside the validated grammar, DDL/DML, and multiple statements fail
closed during admission.

## DataFusion 56 View Query and Expanded Materialized View SQL

The [corpus gates](sql-coverage-plan.md#product-and-differential-gates)
use one DataFusion 56.0.0 engine and oracle. The product gate requires zero
**default-profile** failures. The 55.1.0 corpus is a differential on that
engine, not another supported dialect. Only official result or type mismatches
qualify for warnings in the default differential. Both gates require complete
raw inventories, including every unsupported `spark/` root. The scope change
does not relax baseline, SQL, expectation, session or setup checks.

**[Local X results](sql-coverage-plan.md#x-corpus-measurement).** The 56
default gate passed with 244 full and 2,741 isolated matches. The 55 default
differential reported 31 failures in 12,883 queries (30 result mismatches
and one type mismatch), warnings rather than passes. Neither isolated
matches nor policy differences count as full matches.

Both raw tests failed: 14 of 18,658 queries on 56 and 36 of 15,173 on 55.
All 2,527 Spark queries on 56 and 2,290 on 55 remain unsupported, including
isolated matches. Spark accounts for all 14 raw failures on 56 and five on
55. The [Wb](sql-coverage-plan.md#wb-local-measurement), V and earlier
snapshots report both profiles together, not the current product scope.

**Historical [V inventory](sql-coverage-plan.md#v-measurement) — failed.**
`target/full56V.log` records all 546 roots parsed without error and
18,658 query occurrences: 244 full matches,
2,866 isolated matches, 6,584 admission rejections, 8,928 adapter blocks,
21 policy differences (9 error, 3 numeric, 9 order), one conditional skip
and **14 failures**. No failures were waived.

The Spark failures in `target/official56V.jsonl` were 11 ROUND
decimal-scale mismatches, one CONCAT returning `SparkSQL` instead of NULL,
and two POW calls raising the native domain error instead of returning
`Infinity`. Other SQL still lacks full evidence: the four literal dot and
anchor cases in `strings.slt:83,88,93,98` passed fully, but dynamic patterns
at lines 214 and 221 and the NULL percentile in `aggregate.slt:10015`
matched only in isolation. Alternation (`strings.slt:104`) and computed
patterns (`strings.slt:230`) were rejected. The focused API passes do not
establish general pattern, aggregate or Spark support.

**Historical [S results](sql-coverage-plan.md#s-measurement):** 240 of 18,658 raw
queries passed fully. The original gate counted all 14 Spark failures:
11 ROUND scale mismatches, one CONCAT NULL mismatch and two POW runtime
errors. No waivers. The separate
55 differential completed all 15,173 queries but failed (exit 3): 32 result
mismatches, one pre-execution type mismatch and three non-oracle failures.
The [56L results](sql-coverage-plan.md#intermediate-56l-snapshot) are historical.

### 56E materialized ranking and recovery

The E record below is historical. `target/apiAllS.log` also records passing
reruns of the named ranking and grouped Top-K tests.

- `POST /v1/views` gates analytic windows at SQL and runtime-plan admission,
  including specialized and NativeDag plans. Ordinary `ORDER BY` and bounded
  Top-K retain their own policy. The [generated matrix](sql-coverage-plan.md#current-query-level-support-registry)
  exercises 13 `ROW_NUMBER` cases, not 13 distinct ranking functions.
- With experimental features enabled,
  `authoritative_rankings_follow_late_score_corrections_across_recovery`
  registers scores, materializes per-user SUMs and ranks the totals in a
  second view. Only `ROW_NUMBER` breaks ties by user ID. For totals
  `10,10,7,4`, `RANK` returns `1,1,3,4` and `DENSE_RANK` returns `1,1,2,3`.
  HTTP reads verify a late contribution, restoration of both runtimes into
  fresh same-owner state and a further correction. This uses in-memory
  metadata and objects, not a process restart or a watermark guarantee.
- `target/apiAllE.log` separately records grouped Top-K process recovery
  (`grouped_top_k_api_process_restart`), view-on-view demand recovery and
  multi-stage watermark tests. These named cases do not certify all chains,
  storage providers, performance or production recovery.

### View Query Surface (`POST /v1/views/{id}/query` and `POST /v1/query`)

- Demand reads pin completed checkpoints. Multi-table queries require
  [matching shared-root cuts](#joins-of-registered-and-published-relations)
  across demand inputs, not equal view-local epochs.
- Read-only analytical SQL over admitted materialized views uses DataFusion 56
  with cached `SessionState` templates per `(batch_size, target_partitions)` and
  unoptimized logical-plan table-scan validation (fixing constant-folded
  `WHERE false` / `WHERE 1 = 0` queries).
- Plain `SELECT * FROM <view>` with no binds uses a zero-copy passthrough fast
  path while enforcing `max_output_rows` / `max_output_bytes`.
- [Bound array membership](../../crates/velorix-api/src/array_unnest_bind_tests.rs)
  is a read-time predicate, not a materialized subquery or SELECT-list
  expansion. For an empty array parameter, `k IN UNNEST($1)` is FALSE and
  `k NOT IN UNNEST($1)` is TRUE even for NULL `k`. An array containing only
  NULL is not empty: both predicates return NULL.
- `advanced_single_view_and_multi_view_query_endpoint_matrix` checks
  single-view ROLLUP, `QUALIFY ROW_NUMBER()`, scalar subquery and EXCEPT,
  plus a CTE joining two views through `POST /v1/query` and rejection of
  a raw relation (400). Separate query-contract tests cover Arrow, binds,
  policy errors and pending materialization (202). Read-only query support
  does not imply incremental view admission.

### Expanded Materialized View SQL (`NativeDag` via DataFusion 56)

The [phase 2 runtime matrix](../../crates/velorix-runtime/tests/native_dag_conformance.rs)
(`phase2_mv_sql_expansion_matches_datafusion_oracle_and_restore`) recorded
19/19 SQL families against DataFusion 56 across inserts, signed retractions
and checkpoint restore, plus rejection of a `CUBE` above 64 branches.
Its two membership examples are standalone `WHERE` predicates. The
[phase 2 API test](../../crates/velorix-api/src/native_dag_lifecycle_tests.rs)
(`phase2_rollup_filtered_exists_except_distinct_api_and_multiview_query`)
checks selected families, not every combination below.

- [Single-column membership](#nullable-subquery-membership), equi-correlated
  `EXISTS` / `NOT EXISTS`, uncorrelated scalar subquery in `WHERE`
  (`LeftJoin` on constant key + `Filter` + `Project`), `INTERSECT`, `EXCEPT`.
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
- **Event-time `TUMBLE`/`HOP` in `NativeDag` (enabled by default)**:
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

EXPLAIN is checked separately from materialized-view admission.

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
