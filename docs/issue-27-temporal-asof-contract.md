# Temporal ASOF join contract

Issue-level contract note. Source presence and focused tests establish only the
admitted shape described here, not general temporal SQL or production
qualification. Canonical status belongs in [specification.md](specification.md).

Velorix admits an explicit `ASOF JOIN ... MATCH_CONDITION` shape for temporal
enrichment (including optional valid-until upper bounds and watermark-based left
state eviction):

```sql
SELECT l.device_id, l.timestamp_ns, l.v_out,
       r.plant_id, r.panel_position, r.registered_ns
FROM panel_telemetry l
ASOF JOIN device_tag_history r
MATCH_CONDITION (r.registered_ns <= l.timestamp_ns)
ON l.device_id = r.device_id
WHERE r.device_id IS NOT NULL
  AND (r.unregistered_ns IS NULL OR l.timestamp_ns < r.unregistered_ns)
```

## Admission rules

- Explicit SQL `ASOF JOIN` AST form with one normalized `MATCH_CONDITION`
  expressing `right.event_time <= left.event_time` (or the equivalent flipped
  `left.event_time >= right.event_time`).
- `ON` must equate one non-nullable UTF-8 column from each relation. Single
  primary keys are no longer required (relations with `primary_key_column_ids: []`
  or composite keys are accepted as long as the joined columns are non-nullable
  UTF-8).
- `WHERE` must contain `right_key IS NOT NULL` (or `right_pk IS NOT NULL` for
  single-PK right relations) to remove unmatched-row null padding.
- Optionally, `WHERE` may include one valid-until upper-bound conjunct:
  - `(r.end_col IS NULL OR l.event_time < r.end_col)` for a nullable `Int64` or
    `TimestampNanosecond` `end_col`.
  - `(r.end_col = 0 OR l.event_time < r.end_col)` for a non-nullable `Int64`
    `end_col` where `0` represents an unbounded active record.
  - Equivalent reversed `OR` arms, `r.end_col > l.event_time`, `0 = r.end_col`,
    and parenthesized nesting are accepted.
- Direct projected source columns may be nullable (output schema preserves column
  nullability); join keys and `MATCH_CONDITION` event-time columns must be
  non-nullable.
- Composite `ON` predicates, `USING`/`NATURAL` joins, ordinary `INNER JOIN`
  temporal inequalities, incompatible key or event-time physical types, extra
  `WHERE` predicates, `GROUP BY`, and `DISTINCT` fail closed.
- Optional `correction_horizon_ns` (positive integer nanoseconds) may be
  supplied via `CreateViewRequest` on `ASOF JOIN` views. It is bound into
  `plan_hash` / `runtime_compatibility` and checkpoint metadata.

## Runtime execution contract

At each right-side floor event time, the runtime chooses one deterministic
winner: the lexicographically smallest canonical JSON row (with a zero-allocation
fast path when a single row occupies that `(key, event_time)` bucket). Right-side
multiplicity does not multiply output weight; left-side multiplicity is
preserved. If `right_valid_until_column_id` is present and the floor winner has
expired (`left_event_time >= end_col`), the left row produces no match.

Epoch execution uses the exact bilinear incremental delta identity
`(L + dL) ⋈ (R + dR) - L ⋈ R = dL ⋈ R + (L + dL) ⋈ (R' - R)`:

- Left deltas probe the pre-epoch right `BTreeMap` in `O(log V)`.
- Right deltas recompute only left rows inside the merged half-open intervals
  `[rt, min(old_next, new_next))` for modified right timestamps `rt`.
- Untouched join keys are never cloned or rescanned.
- When `correction_horizon_ns` is configured, left rows strictly older than
  `left_watermark_ns - correction_horizon_ns` are evicted from hot join state
  without emitting spurious retractions to already-materialized output. Right
  versions strictly below the preserved floor predecessor for
  `min(l_min, cutoff)` are evicted as well.
- Checkpoints remain backward-compatible with `temporal_join_v1` (new plan
  fields use `#[serde(default)]`, and `published_counts` / row counts are rebuilt
  on restore).
- Deployment limits (`RuntimeResourceLimits::max_hot_state_bytes`) scale
  `TemporalJoinResourceContractV1` limits above the `1_000_000` default when
  admitted via the API.

## Chained downstream views & watermark propagation

`TemporalJoin` publishes its materialized output under `relation_version: "v1"`
(matching all other view families) and binds `event_time_column_id` on its
`PublishedRelationBindingV1` to the projected output name of the left relation's
event-time column (when projected).

Output watermarks for downstream `TUMBLE` / `HOP` / `NativeDag` views are
derived strictly from the left relation's event-time frontiers (so stagnant
right-side tag-history watermarks never stall downstream windows):

- Without `correction_horizon_ns`: `w_out = min(left_watermark_ns)`.
- With `correction_horizon_ns: Some(h)`: `w_out = min(left_watermark_ns) - h`,
  holding downstream window closure back by `h` so retroactive tag updates
  within the horizon retract and recompute cleanly before downstream windows
  close.

Implementation lives in
[`view_plan/mod.rs`](../crates/velorix-core/src/view_plan/mod.rs),
[`view_admission.rs`](../crates/velorix-api/src/view_admission.rs),
[`checkpoint_publication.rs`](../crates/velorix-api/src/checkpoint_publication.rs),
and
[`temporal_join.rs`](../crates/velorix-runtime/src/materialized_view_runtime/temporal_join.rs).
