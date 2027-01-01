//! Columnar, zero-JSON temporal (as-of) join runtime.
//!
//! Matches each left row with one deterministic right row at the most recent
//! event time `<=` the left row's timestamp using the admitted explicit
//! `ASOF JOIN ... MATCH_CONDITION` contract, with optional valid-until upper
//! bound (`(r.end IS NULL OR l.ts < r.end)` or `(r.end = 0 OR l.ts < r.end)`).
//!
//! Hot-path optimizations:
//! - Compact typed columnar rows (`CompactVal` / `CompactRow`) with interned
//!   `Arc<str>` keys and string values (no `serde_json::Map` in hot loops).
//! - `HashMap<Arc<str>, BTreeMap<i64, Vec<CompactEntry>>>` for `O(1)` join key
//!   lookup and `O(log V)` timestamp floor probes.
//! - Direct Arrow batch extraction and Arrow builder batch emission in
//!   65,536-row chunks (no JSON round-trip on ingest or publication).
//! - Exact bilinear incremental delta execution:
//!   `(L + dL) ⋈ (R + dR) - L ⋈ R = dL ⋈ R + (L + dL) ⋈ (R' - R)`.
//! - `apply_changes_delta_only` / `apply_demand_changes_delta_only` skip full
//!   output batch construction on every epoch.
//! - Columnar Arrow IPC checkpoint payload (`V3`) storing `left_rows`,
//!   `right_index`, and `published_counts` as zstd-wrapped Arrow IPC streams,
//!   while remaining backward-compatible with legacy `V2` JSON checkpoints.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::io::Cursor;
use std::ops::Bound;
use std::sync::Arc;

use arrow::array::{
    Array, BooleanArray, BooleanBuilder, Float64Array, Float64Builder, Int64Array, Int64Builder,
    StringArray, StringBuilder, TimestampNanosecondArray, TimestampNanosecondBuilder,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow::ipc::CompressionType;

use super::*;
use crate::materialized_view_runtime::semi_anti_join::catalog_for_relation_id;
use velorix_core::relation::{ArrowPhysicalTypeV1, RelationColumnV1};
use velorix_core::view_plan::{
    lower_supported_temporal_join_sql_to_logical_plan_with_options, SupportedTemporalJoinPlanV1,
    TemporalJoinSideV1,
};

const OUTPUT_BATCH_CHUNK_ROWS: usize = 65_536;
const CHECKPOINT_PAYLOAD_SCHEMA_VERSION_V3: u32 = 3;
const WEIGHT_FIELD_NAME: &str = "__velorix_weight";

#[derive(Clone, Debug)]
enum CompactVal {
    Null,
    Bool(bool),
    Int64(i64),
    /// Normalized IEEE-754 f64 bits (`-0.0 -> +0.0`, canonical quiet NaN).
    Float64(u64),
    Utf8(Arc<str>),
}

impl CompactVal {
    #[inline]
    fn from_f64(v: f64) -> Self {
        let bits = if v.is_nan() {
            f64::NAN.to_bits()
        } else if v == 0.0 {
            0.0f64.to_bits()
        } else {
            v.to_bits()
        };
        Self::Float64(bits)
    }

    #[inline]
    fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int64(v) => Some(*v),
            _ => None,
        }
    }

    #[inline]
    fn as_arc_str(&self) -> Option<Arc<str>> {
        match self {
            Self::Utf8(s) => Some(Arc::clone(s)),
            _ => None,
        }
    }

    fn to_json(&self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Bool(b) => Value::Bool(*b),
            Self::Int64(i) => Value::Number((*i).into()),
            Self::Float64(bits) => serde_json::Number::from_f64(f64::from_bits(*bits))
                .map(Value::Number)
                .unwrap_or(Value::Null),
            Self::Utf8(s) => Value::String(s.as_ref().to_string()),
        }
    }

    fn from_json_with_type(
        val: &Value,
        col_type: ColKind,
        interner: &mut HashSet<Arc<str>>,
    ) -> Result<Self, StandingProgramRuntimeError> {
        if val.is_null() {
            return Ok(Self::Null);
        }
        match col_type {
            ColKind::Bool => val
                .as_bool()
                .map(Self::Bool)
                .ok_or_else(invalid_runtime_state),
            ColKind::Int64 | ColKind::TimestampNs => val
                .as_i64()
                .map(Self::Int64)
                .ok_or_else(invalid_runtime_state),
            ColKind::Float64 => val
                .as_f64()
                .map(Self::from_f64)
                .ok_or_else(invalid_runtime_state),
            ColKind::Utf8 => val
                .as_str()
                .map(|s| Self::Utf8(intern_str(interner, s)))
                .ok_or_else(invalid_runtime_state),
        }
    }
}

impl PartialEq for CompactVal {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Int64(a), Self::Int64(b)) => a == b,
            (Self::Float64(a), Self::Float64(b)) => a == b,
            (Self::Utf8(a), Self::Utf8(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for CompactVal {}

impl Hash for CompactVal {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Self::Null => {}
            Self::Bool(b) => b.hash(state),
            Self::Int64(i) => i.hash(state),
            Self::Float64(bits) => bits.hash(state),
            Self::Utf8(s) => s.as_ref().hash(state),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
struct CompactRow(Box<[CompactVal]>);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ColKind {
    Bool,
    Int64,
    TimestampNs,
    Float64,
    Utf8,
}

impl ColKind {
    fn from_arrow_type(phys: &ArrowPhysicalTypeV1) -> Result<Self, StandingProgramRuntimeError> {
        match phys {
            ArrowPhysicalTypeV1::Boolean => Ok(Self::Bool),
            ArrowPhysicalTypeV1::Int64 => Ok(Self::Int64),
            ArrowPhysicalTypeV1::TimestampNanosecond { .. } => Ok(Self::TimestampNs),
            ArrowPhysicalTypeV1::Float64 => Ok(Self::Float64),
            ArrowPhysicalTypeV1::Utf8 => Ok(Self::Utf8),
            _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "temporal_join_column_type",
            }),
        }
    }

    fn from_sql_type(dt: &SqlDataType) -> Result<Self, StandingProgramRuntimeError> {
        match dt {
            SqlDataType::Bool => Ok(Self::Bool),
            SqlDataType::Int64 => Ok(Self::Int64),
            SqlDataType::Timestamp { .. } => Ok(Self::TimestampNs),
            SqlDataType::Float64 => Ok(Self::Float64),
            SqlDataType::Utf8 => Ok(Self::Utf8),
            _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "temporal_join_column_type",
            }),
        }
    }

    fn to_arrow_data_type(self) -> DataType {
        match self {
            Self::Bool => DataType::Boolean,
            Self::Int64 => DataType::Int64,
            Self::TimestampNs => DataType::Timestamp(TimeUnit::Nanosecond, None),
            Self::Float64 => DataType::Float64,
            Self::Utf8 => DataType::Utf8,
        }
    }
}

#[derive(Clone, Debug)]
struct ColSpec {
    id: String,
    kind: ColKind,
    nullable: bool,
}

#[derive(Clone, Debug)]
struct TemporalWiring {
    left_cols: Vec<ColSpec>,
    right_cols: Vec<ColSpec>,
    output_cols: Vec<ColSpec>,
    left_key_slot: usize,
    left_time_slot: usize,
    right_key_slot: usize,
    right_time_slot: usize,
    right_valid_until_slot: Option<usize>,
    output_wiring: Vec<(TemporalJoinSideV1, usize)>,
    left_weight_col: String,
    right_weight_col: String,
}

impl TemporalWiring {
    fn build(
        left_catalog: &VelorixRelationCatalogV1,
        right_catalog: &VelorixRelationCatalogV1,
        output_schema: &RelationSchema,
        plan: &SupportedTemporalJoinPlanV1,
    ) -> Result<Self, StandingProgramRuntimeError> {
        let mut left_set: BTreeSet<String> = BTreeSet::new();
        let mut right_set: BTreeSet<String> = BTreeSet::new();
        left_set.insert(plan.left_join_column_id.clone());
        left_set.insert(plan.left_event_time_column_id.clone());
        right_set.insert(plan.right_join_column_id.clone());
        right_set.insert(plan.right_event_time_column_id.clone());
        if let Some(end_col) = &plan.right_valid_until_column_id {
            right_set.insert(end_col.clone());
        }
        for out in &plan.output_columns {
            match out.side {
                TemporalJoinSideV1::Left => {
                    left_set.insert(out.column_id.clone());
                }
                TemporalJoinSideV1::Right => {
                    right_set.insert(out.column_id.clone());
                }
            }
        }
        let mk_specs = |cat: &VelorixRelationCatalogV1,
                        names: &BTreeSet<String>|
         -> Result<Vec<ColSpec>, StandingProgramRuntimeError> {
            let mut specs = Vec::with_capacity(names.len());
            for name in names {
                let c: &RelationColumnV1 = catalog_column(cat, name)?;
                specs.push(ColSpec {
                    id: c.column_id.clone(),
                    kind: ColKind::from_arrow_type(&c.physical_arrow_type)?,
                    nullable: c.nullable,
                });
            }
            Ok(specs)
        };
        let left_cols = mk_specs(left_catalog, &left_set)?;
        let right_cols = mk_specs(right_catalog, &right_set)?;
        let slot_of = |specs: &[ColSpec], id: &str| -> Result<usize, StandingProgramRuntimeError> {
            specs
                .iter()
                .position(|c| c.id == id)
                .ok_or_else(invalid_runtime_state)
        };
        let left_key_slot = slot_of(&left_cols, &plan.left_join_column_id)?;
        let left_time_slot = slot_of(&left_cols, &plan.left_event_time_column_id)?;
        let right_key_slot = slot_of(&right_cols, &plan.right_join_column_id)?;
        let right_time_slot = slot_of(&right_cols, &plan.right_event_time_column_id)?;
        let right_valid_until_slot = match &plan.right_valid_until_column_id {
            Some(id) => Some(slot_of(&right_cols, id)?),
            None => None,
        };
        let mut output_wiring = Vec::with_capacity(plan.output_columns.len());
        let mut output_cols = Vec::with_capacity(plan.output_columns.len());
        for (out, sc) in plan.output_columns.iter().zip(&output_schema.columns) {
            let slot = match out.side {
                TemporalJoinSideV1::Left => slot_of(&left_cols, &out.column_id)?,
                TemporalJoinSideV1::Right => slot_of(&right_cols, &out.column_id)?,
            };
            output_wiring.push((out.side, slot));
            output_cols.push(ColSpec {
                id: sc.name.clone(),
                kind: ColKind::from_sql_type(&sc.data_type)?,
                nullable: sc.nullable,
            });
        }
        Ok(Self {
            left_cols,
            right_cols,
            output_cols,
            left_key_slot,
            left_time_slot,
            right_key_slot,
            right_time_slot,
            right_valid_until_slot,
            output_wiring,
            left_weight_col: left_catalog.relation_schema.weight_column_id.clone(),
            right_weight_col: right_catalog.relation_schema.weight_column_id.clone(),
        })
    }

    #[inline]
    fn project_output(&self, left: &CompactRow, right: &CompactRow) -> CompactRow {
        let mut out = Vec::with_capacity(self.output_wiring.len());
        for &(side, slot) in &self.output_wiring {
            let v = match side {
                TemporalJoinSideV1::Left => left.0[slot].clone(),
                TemporalJoinSideV1::Right => right.0[slot].clone(),
            };
            out.push(v);
        }
        CompactRow(out.into_boxed_slice())
    }
}

#[derive(Clone, Debug)]
struct CompactEntry {
    row: CompactRow,
    weight: i64,
}

#[inline]
fn intern_str(interner: &mut HashSet<Arc<str>>, s: &str) -> Arc<str> {
    if let Some(existing) = interner.get(s) {
        return Arc::clone(existing);
    }
    let arc: Arc<str> = Arc::from(s);
    interner.insert(Arc::clone(&arc));
    arc
}

struct ParsedRowDelta {
    key: Arc<str>,
    event_time_ns: i64,
    row: CompactRow,
    weight: i64,
}

pub struct TemporalJoinRuntime {
    identity: StandingProgramIdentity,
    left_catalog: VelorixRelationCatalogV1,
    right_catalog: VelorixRelationCatalogV1,
    left_input_schema: RelationSchema,
    right_input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedTemporalJoinPlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    wiring: TemporalWiring,
    interner: HashSet<Arc<str>>,
    right_index: HashMap<Arc<str>, BTreeMap<i64, Vec<CompactEntry>>>,
    left_rows: HashMap<Arc<str>, BTreeMap<i64, Vec<CompactEntry>>>,
    left_row_count: u64,
    right_row_count: u64,
    published_counts: HashMap<CompactRow, i64>,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    applied_epochs: BTreeMap<String, LogicalEpoch>,
    logical_epoch: LogicalEpoch,
}

impl TemporalJoinRuntime {
    pub fn new_with_logical_plan(
        identity: StandingProgramIdentity,
        catalogs: Vec<VelorixRelationCatalogV1>,
        input_schemas: Vec<RelationSchema>,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedTemporalJoinPlanV1,
        logical_plan: VelorixLogicalViewPlanV1,
    ) -> Result<Self, StandingProgramRuntimeError> {
        identity.validate()?;
        validate_builtin_runtime_identity(&identity)?;
        validate_view_sql_hash(&identity, view_sql.as_str())?;
        validate_temporal_join_contract(
            &catalogs,
            &input_schemas,
            &output_schema,
            &plan,
            &view_sql,
            &logical_plan,
        )?;
        let (left_catalog, right_catalog) = match catalogs.as_slice() {
            [left, right] => (left.clone(), right.clone()),
            _ => {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "temporal_join_catalogs",
                })
            }
        };
        let (left_input_schema, right_input_schema) = match input_schemas.as_slice() {
            [left, right] => (left.clone(), right.clone()),
            _ => {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "temporal_join_input_schemas",
                })
            }
        };
        let wiring = TemporalWiring::build(&left_catalog, &right_catalog, &output_schema, &plan)?;
        Ok(Self {
            identity,
            left_catalog,
            right_catalog,
            left_input_schema,
            right_input_schema,
            output_schema,
            view_sql,
            plan,
            logical_plan,
            wiring,
            interner: HashSet::new(),
            right_index: HashMap::new(),
            left_rows: HashMap::new(),
            left_row_count: 0,
            right_row_count: 0,
            published_counts: HashMap::new(),
            input_frontiers: Vec::new(),
            input_event_time_frontiers: Vec::new(),
            applied_epochs: BTreeMap::new(),
            logical_epoch: 0,
        })
    }

    pub fn retained_left_row_count(&self) -> u64 {
        self.left_row_count
    }

    pub fn retained_right_row_count(&self) -> u64 {
        self.right_row_count
    }

    /// Streams materialized output directly from in-memory columnar state
    /// without JSON conversion or checkpoint deserialization.
    pub fn live_output_change_batches(
        &self,
    ) -> Result<(RelationSchema, Vec<(RecordBatch, Int64Array)>), StandingProgramRuntimeError> {
        let batches =
            build_output_change_batches(&self.wiring.output_cols, &self.published_counts)?;
        Ok((self.output_schema.clone(), batches))
    }

    /// Decodes only the published output stream from a `temporal_join_v1`
    /// checkpoint, skipping `left_rows` and `right_index` restoration.
    pub fn checkpoint_published_output_batches(
        checkpoint: &RuntimeCheckpoint,
        limits: RuntimeResourceLimits,
    ) -> Result<(RelationSchema, Vec<(RecordBatch, Int64Array)>), StandingProgramRuntimeError> {
        limits.validate()?;
        validate_nonconstant_checkpoint_identity(checkpoint)?;
        let Some(state_payload) = &checkpoint.state_payload else {
            return Err(invalid_checkpoint());
        };
        if state_payload.codec_identity != checkpoint.checkpoint_codec_identity {
            return Err(StandingProgramRuntimeError::CheckpointCodecMismatch {
                expected: checkpoint.checkpoint_codec_identity.clone(),
                actual: state_payload.codec_identity.clone(),
            });
        }
        let decoded = deserialize_checkpoint_payload(&state_payload.payload)?;
        match decoded {
            DecodedPayload::V3(payload) => {
                if payload.schema_version != CHECKPOINT_PAYLOAD_SCHEMA_VERSION_V3
                    || payload.runtime_kind != TEMPORAL_JOIN_RUNTIME_KIND
                {
                    return Err(invalid_checkpoint());
                }
                let output_cols = output_col_specs(&payload.output_schema)?;
                let batches =
                    decode_ipc_bytes_to_change_batches(&payload.published_ipc, &output_cols)?;
                Ok((payload.output_schema, batches))
            }
            DecodedPayload::V2(payload) => {
                if payload.schema_version != CHECKPOINT_PAYLOAD_SCHEMA_VERSION
                    || payload.runtime_kind != TEMPORAL_JOIN_RUNTIME_KIND
                {
                    return Err(invalid_checkpoint());
                }
                validate_published_output(&payload.published_output)?;
                let mut interner = HashSet::new();
                let output_cols = output_col_specs(&payload.output_schema)?;
                let mut counts = HashMap::new();
                for record in payload
                    .published_output
                    .net_rows()
                    .map_err(|_| invalid_checkpoint())?
                {
                    if record.weight > 0 {
                        let row = compact_row_from_json_object(
                            record.key.as_json(),
                            &output_cols,
                            &mut interner,
                        )?;
                        let entry = counts.entry(row).or_insert(0i64);
                        *entry = entry
                            .checked_add(record.weight)
                            .ok_or_else(invalid_checkpoint)?;
                    }
                }
                let batches = build_output_change_batches(&output_cols, &counts)?;
                Ok((payload.output_schema, batches))
            }
        }
    }

    fn output_schema_fingerprint(&self) -> String {
        self.output_schema.schema_fingerprint.clone()
    }

    fn published_output_delta(&self) -> DeltaBatch {
        delta_batch_from_counts(&self.wiring.output_cols, &self.published_counts)
    }

    fn materialized_batch(&self) -> Result<RecordBatch, StandingProgramRuntimeError> {
        let batches =
            build_output_change_batches(&self.wiring.output_cols, &self.published_counts)?;
        let arrow_schema = arrow_schema_from_specs(&self.wiring.output_cols, false);
        if batches.is_empty() {
            return Ok(RecordBatch::new_empty(arrow_schema));
        }
        let mut expanded = Vec::with_capacity(batches.len());
        for (rb, weights) in batches {
            let mut indices = Vec::with_capacity(rb.num_rows());
            for (i, &w) in weights.values().iter().enumerate() {
                if w > 0 {
                    let count = usize::try_from(w).map_err(|_| invalid_runtime_state())?;
                    for _ in 0..count {
                        indices.push(i as u32);
                    }
                }
            }
            if indices.len() == rb.num_rows()
                && indices.iter().enumerate().all(|(a, &b)| a == b as usize)
            {
                expanded.push(rb);
            } else if !indices.is_empty() {
                let idx = arrow::array::UInt32Array::from(indices);
                expanded.push(
                    arrow::compute::take_record_batch(&rb, &idx)
                        .map_err(|_| invalid_runtime_state())?,
                );
            }
        }
        if expanded.is_empty() {
            return Ok(RecordBatch::new_empty(arrow_schema));
        }
        if expanded.len() == 1 {
            return Ok(expanded.remove(0));
        }
        arrow::compute::concat_batches(&arrow_schema, &expanded)
            .map_err(|_| invalid_runtime_state())
    }

    fn materialized_page_batch(
        &self,
        page: SnapshotPageRequest,
    ) -> Result<(RecordBatch, Option<String>), StandingProgramRuntimeError> {
        let published = self.published_output_delta();
        materialized_delta_page_batch(
            &self.output_schema,
            &published,
            self.logical_epoch,
            page,
            Some(&[]),
        )
    }

    fn apply(
        &mut self,
        logical_epoch: LogicalEpoch,
        idempotency_key: EpochIdempotencyKey,
        input_changes: Vec<RelationInputBatch>,
        materialize_output_batches: bool,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        let idempotency_key_text = idempotency_key.as_str().to_string();
        if let Some(applied_epoch) = self.applied_epochs.get(&idempotency_key_text) {
            if *applied_epoch == logical_epoch {
                let output_batches = if materialize_output_batches {
                    vec![ViewOutputBatch {
                        view_id: self.identity.view_ids[0].clone(),
                        schema_fingerprint: self.output_schema_fingerprint(),
                        batches: vec![self.materialized_batch()?],
                    }]
                } else {
                    Vec::new()
                };
                return Ok(EpochCommit {
                    logical_epoch,
                    idempotency_key,
                    input_frontiers: self.input_frontiers.clone(),
                    input_event_time_frontiers: self.input_event_time_frontiers.clone(),
                    output_deltas: Vec::new(),
                    output_batches,
                });
            }
            return Err(StandingProgramRuntimeError::IdempotencyKeyConflict {
                idempotency_key: idempotency_key_text,
                first_epoch: *applied_epoch,
                attempted_epoch: logical_epoch,
            });
        }
        if logical_epoch <= self.logical_epoch {
            return Err(StandingProgramRuntimeError::NonMonotonicLogicalEpoch {
                current: self.logical_epoch,
                attempted: logical_epoch,
            });
        }

        // Phase 0: Direct Arrow extraction into CompactRow deltas (zero JSON!).
        let mut next_frontiers = self.input_frontiers.clone();
        let mut next_event_time_frontiers = self.input_event_time_frontiers.clone();
        let mut left_deltas: Vec<ParsedRowDelta> = Vec::new();
        let mut right_deltas: Vec<ParsedRowDelta> = Vec::new();

        for input in &input_changes {
            if input.relation_id == self.plan.left_input_relation_id {
                validate_input_matches_schema(
                    input,
                    &self.left_input_schema,
                    "temporal_join_input",
                )?;
                if published_input_empty_delta(input, &self.left_catalog)?.is_none() {
                    extract_arrow_row_deltas(
                        &input.batches,
                        &self.wiring.left_cols,
                        &self.wiring.left_weight_col,
                        self.wiring.left_key_slot,
                        self.wiring.left_time_slot,
                        &mut self.interner,
                        &mut left_deltas,
                        "temporal_join_left_key",
                        "temporal_join_left_event_time",
                    )?;
                }
            } else if input.relation_id == self.plan.right_input_relation_id {
                validate_input_matches_schema(
                    input,
                    &self.right_input_schema,
                    "temporal_join_input",
                )?;
                if published_input_empty_delta(input, &self.right_catalog)?.is_none() {
                    extract_arrow_row_deltas(
                        &input.batches,
                        &self.wiring.right_cols,
                        &self.wiring.right_weight_col,
                        self.wiring.right_key_slot,
                        self.wiring.right_time_slot,
                        &mut self.interner,
                        &mut right_deltas,
                        "temporal_join_right_key",
                        "temporal_join_right_event_time",
                    )?;
                }
            } else {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "temporal_join_input_relation",
                });
            }
            advance_input_frontier(&mut next_frontiers, input)?;
            advance_input_event_time_frontier(&mut next_event_time_frontiers, input)?;
        }

        // Phase 1: Stage only mutated (key, event_time) buckets and emit `dL ⋈ R_old`.
        let mut epoch_deltas: HashMap<CompactRow, i64> = HashMap::new();
        let mut staged_left: HashMap<Arc<str>, BTreeMap<i64, Vec<CompactEntry>>> = HashMap::new();
        let mut staged_right: HashMap<Arc<str>, BTreeMap<i64, Vec<CompactEntry>>> = HashMap::new();
        let mut modified_right_ts_by_key: HashMap<Arc<str>, BTreeSet<i64>> = HashMap::new();

        for d in left_deltas {
            if d.weight == 0 {
                continue;
            }
            let key_stage = staged_left.entry(Arc::clone(&d.key)).or_default();
            let bucket = key_stage.entry(d.event_time_ns).or_insert_with(|| {
                self.left_rows
                    .get(&d.key)
                    .and_then(|m| m.get(&d.event_time_ns))
                    .cloned()
                    .unwrap_or_default()
            });
            apply_row_delta_to_bucket(bucket, &d.row, d.weight)?;

            if let Some(old_right) = self.right_index.get(&d.key).and_then(|tm| {
                resolve_right_match(
                    tm,
                    d.event_time_ns,
                    &self.wiring,
                    self.plan.right_valid_until_zero_unbounded,
                )
            }) {
                let out_row = self.wiring.project_output(&d.row, &old_right.row);
                add_compact_delta(&mut epoch_deltas, out_row, d.weight)?;
            }
        }

        for d in right_deltas {
            if d.weight == 0 {
                continue;
            }
            let key_stage = staged_right
                .entry(Arc::clone(&d.key))
                .or_insert_with(|| self.right_index.get(&d.key).cloned().unwrap_or_default());
            let bucket = key_stage.entry(d.event_time_ns).or_default();
            apply_row_delta_to_bucket(bucket, &d.row, d.weight)?;
            if bucket.is_empty() {
                key_stage.remove(&d.event_time_ns);
            }
            modified_right_ts_by_key
                .entry(d.key)
                .or_default()
                .insert(d.event_time_ns);
        }

        // Phase 2: Exact bilinear correction `(L + dL) ⋈ (R' - R)` over merged intervals.
        for (key, modified_ts) in &modified_right_ts_by_key {
            let old_right = self.right_index.get(key);
            let Some(new_right) = staged_right.get(key) else {
                continue;
            };
            let intervals = affected_intervals(old_right, new_right, modified_ts);
            if intervals.is_empty() {
                continue;
            }
            let old_left = self.left_rows.get(key);
            let staged_left_for_key = staged_left.get(key);
            for (lo, hi) in intervals {
                let mut left_timestamps: BTreeSet<i64> = BTreeSet::new();
                let range_end = match hi {
                    Some(upper) => Bound::Excluded(upper),
                    None => Bound::Unbounded,
                };
                if let Some(ol) = old_left {
                    for (&ts, _) in ol.range((Bound::Included(lo), range_end)) {
                        left_timestamps.insert(ts);
                    }
                }
                if let Some(sl) = staged_left_for_key {
                    for (&ts, _) in sl.range((Bound::Included(lo), range_end)) {
                        left_timestamps.insert(ts);
                    }
                }
                for ts in left_timestamps {
                    let rows = staged_left_for_key
                        .and_then(|sl| sl.get(&ts))
                        .or_else(|| old_left.and_then(|ol| ol.get(&ts)));
                    let Some(rows) = rows else {
                        continue;
                    };
                    if rows.is_empty() {
                        continue;
                    }
                    let old_match = old_right.and_then(|tm| {
                        resolve_right_match(
                            tm,
                            ts,
                            &self.wiring,
                            self.plan.right_valid_until_zero_unbounded,
                        )
                    });
                    let new_match = resolve_right_match(
                        new_right,
                        ts,
                        &self.wiring,
                        self.plan.right_valid_until_zero_unbounded,
                    );
                    let same_match = match (old_match, new_match) {
                        (None, None) => true,
                        (Some(a), Some(b)) => a.row == b.row,
                        _ => false,
                    };
                    if same_match {
                        continue;
                    }
                    for lrow in rows {
                        if lrow.weight <= 0 {
                            continue;
                        }
                        if let Some(or) = old_match {
                            let out_row = self.wiring.project_output(&lrow.row, &or.row);
                            add_compact_delta(&mut epoch_deltas, out_row, -lrow.weight)?;
                        }
                        if let Some(nr) = new_match {
                            let out_row = self.wiring.project_output(&lrow.row, &nr.row);
                            add_compact_delta(&mut epoch_deltas, out_row, lrow.weight)?;
                        }
                    }
                }
            }
        }

        // Phase 3: Validate resource limits atomically before mutating `self`.
        let mut next_left_row_count = self.left_row_count;
        for (key, ts_map) in &staged_left {
            for (&ts, new_bucket) in ts_map {
                let old_len = self
                    .left_rows
                    .get(key)
                    .and_then(|m| m.get(&ts))
                    .map_or(0u64, |v| v.len() as u64);
                next_left_row_count = next_left_row_count - old_len + new_bucket.len() as u64;
            }
        }
        let mut next_output_len = self.published_counts.len() as u64;
        for (out_row, &dw) in &epoch_deltas {
            if dw == 0 {
                continue;
            }
            let prev = self.published_counts.get(out_row).copied().unwrap_or(0);
            let next = prev.checked_add(dw).ok_or_else(invalid_runtime_state)?;
            if next < 0 {
                return Err(invalid_runtime_state());
            }
            if prev == 0 && next > 0 {
                next_output_len += 1;
            } else if prev > 0 && next == 0 {
                next_output_len -= 1;
            }
        }

        let eviction_cutoff = self.plan.correction_horizon_ns.and_then(|horizon| {
            next_event_time_frontiers
                .iter()
                .find(|f| f.relation_id == self.plan.left_input_relation_id)
                .filter(|f| f.watermark_ns > 0)
                .map(|f| f.watermark_ns.saturating_sub(horizon))
        });

        let mut evicted_left_estimate = 0u64;
        if let Some(cutoff) = eviction_cutoff {
            for (key, by_time) in &self.left_rows {
                let staged_for_key = staged_left.get(key);
                for (&ts, rows) in by_time.range(..cutoff) {
                    if staged_for_key.is_some_and(|s| s.contains_key(&ts)) {
                        continue;
                    }
                    evicted_left_estimate += rows.len() as u64;
                }
            }
            for ts_map in staged_left.values() {
                for (_, rows) in ts_map.range(..cutoff) {
                    evicted_left_estimate += rows.len() as u64;
                }
            }
        }
        let post_evict_left_count = next_left_row_count.saturating_sub(evicted_left_estimate);
        if post_evict_left_count > self.plan.resource_contract.max_rows_per_side {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "temporal_join_resource_contract",
            });
        }
        if next_output_len > self.plan.resource_contract.max_output_rows_per_epoch {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "temporal_join_resource_contract",
            });
        }

        // Commit staged left mutations.
        for (key, ts_map) in staged_left {
            let entry = self.left_rows.entry(Arc::clone(&key)).or_default();
            for (ts, new_bucket) in ts_map {
                let old_len = entry.get(&ts).map_or(0u64, |v| v.len() as u64);
                let new_len = new_bucket.len() as u64;
                self.left_row_count = self.left_row_count - old_len + new_len;
                if new_bucket.is_empty() {
                    entry.remove(&ts);
                } else {
                    entry.insert(ts, new_bucket);
                }
            }
            if entry.is_empty() {
                self.left_rows.remove(&key);
            }
        }

        // Commit staged right mutations.
        for (key, new_tm) in staged_right {
            let old_len = self
                .right_index
                .get(&key)
                .map_or(0u64, |m| m.values().map(|v| v.len() as u64).sum());
            let new_len: u64 = new_tm.values().map(|v| v.len() as u64).sum();
            self.right_row_count = self.right_row_count - old_len + new_len;
            if new_tm.is_empty() {
                self.right_index.remove(&key);
            } else {
                self.right_index.insert(key, new_tm);
            }
        }

        // Evict left rows strictly older than `cutoff` without retracting published output.
        if let Some(cutoff) = eviction_cutoff {
            let mut empty_keys = Vec::new();
            for (key, by_time) in &mut self.left_rows {
                let old_ts: Vec<i64> = by_time.range(..cutoff).map(|(&t, _)| t).collect();
                for ts in old_ts {
                    if let Some(removed) = by_time.remove(&ts) {
                        self.left_row_count -= removed.len() as u64;
                    }
                }
                if by_time.is_empty() {
                    empty_keys.push(Arc::clone(key));
                }
            }
            for key in empty_keys {
                self.left_rows.remove(&key);
            }
        }

        evict_right_index(
            &mut self.right_index,
            &mut self.right_row_count,
            &self.left_rows,
            &next_event_time_frontiers,
            &self.plan.left_input_relation_id,
            eviction_cutoff,
        );

        if self.right_row_count > self.plan.resource_contract.max_rows_per_side {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "temporal_join_resource_contract",
            });
        }

        // Apply incremental output deltas and build DeltaRecords only for `|Δ|`.
        let empty_val = DeltaValue::from_json(Value::Object(serde_json::Map::new()));
        let mut delta_records = Vec::with_capacity(epoch_deltas.len());
        for (out_row, dw) in epoch_deltas {
            if dw == 0 {
                continue;
            }
            let prev = self.published_counts.get(&out_row).copied().unwrap_or(0);
            let next = prev + dw;
            if next == 0 {
                self.published_counts.remove(&out_row);
            } else {
                self.published_counts.insert(out_row.clone(), next);
            }
            let key = compact_row_to_delta_key(&self.wiring.output_cols, &out_row);
            delta_records.push(DeltaRecord::new(key, empty_val.clone(), dw));
        }
        let output_delta = DeltaBatch::from_records(delta_records);

        let output_batches = if materialize_output_batches {
            vec![ViewOutputBatch {
                view_id: self.identity.view_ids[0].clone(),
                schema_fingerprint: self.output_schema_fingerprint(),
                batches: vec![self.materialized_batch()?],
            }]
        } else {
            Vec::new()
        };

        self.input_frontiers = next_frontiers.clone();
        self.input_event_time_frontiers = next_event_time_frontiers.clone();
        self.applied_epochs
            .insert(idempotency_key_text, logical_epoch);
        retain_recent_applied_epochs(&mut self.applied_epochs);
        self.logical_epoch = logical_epoch;

        Ok(EpochCommit {
            logical_epoch,
            idempotency_key,
            input_frontiers: next_frontiers,
            input_event_time_frontiers: next_event_time_frontiers,
            output_deltas: vec![ViewOutputDelta {
                view_id: self.identity.view_ids[0].clone(),
                schema_fingerprint: self.output_schema_fingerprint(),
                delta: output_delta,
            }],
            output_batches,
        })
    }
}

impl StandingProgramRuntime for TemporalJoinRuntime {
    fn as_any(&self) -> Option<&dyn Any> {
        Some(self)
    }

    fn program_identity(&self) -> &StandingProgramIdentity {
        &self.identity
    }

    fn input_schemas(&self) -> Vec<RelationSchema> {
        vec![
            self.left_input_schema.clone(),
            self.right_input_schema.clone(),
        ]
    }

    fn output_schemas(&self) -> Vec<RelationSchema> {
        vec![self.output_schema.clone()]
    }

    fn logical_epoch(&self) -> LogicalEpoch {
        self.logical_epoch
    }

    fn apply_changes(
        &mut self,
        logical_epoch: LogicalEpoch,
        idempotency_key: EpochIdempotencyKey,
        input_changes: Vec<RelationInputBatch>,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        self.apply(logical_epoch, idempotency_key, input_changes, true)
    }

    fn apply_changes_delta_only(
        &mut self,
        logical_epoch: LogicalEpoch,
        idempotency_key: EpochIdempotencyKey,
        input_changes: Vec<RelationInputBatch>,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        self.apply(logical_epoch, idempotency_key, input_changes, false)
    }

    fn apply_demand_changes_delta_only(
        &mut self,
        logical_epoch: LogicalEpoch,
        idempotency_key: EpochIdempotencyKey,
        input_changes: Vec<RelationInputBatch>,
        mode: velorix_core::standing_program::DemandFrontierMode,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        if input_changes.is_empty()
            && matches!(
                mode,
                velorix_core::standing_program::DemandFrontierMode::Install { .. }
            )
        {
            return Ok(EpochCommit {
                logical_epoch: self.logical_epoch,
                idempotency_key,
                input_frontiers: self.input_frontiers.clone(),
                input_event_time_frontiers: self.input_event_time_frontiers.clone(),
                output_deltas: Vec::new(),
                output_batches: Vec::new(),
            });
        }
        self.apply(logical_epoch, idempotency_key, input_changes, false)
    }

    fn materialized_view_page(
        &self,
        view: ScopedViewId,
        page: SnapshotPageRequest,
    ) -> Result<MaterializedViewPage, StandingProgramRuntimeError> {
        if view.tenant_id != self.identity.tenant_id
            || view.program_id != self.identity.program_id
            || !self.identity.view_ids.iter().any(|id| id == &view.view_id)
        {
            return Err(StandingProgramRuntimeError::UnknownView {
                view_id: view.view_id,
            });
        }
        let (batch, next_page_token) = self.materialized_page_batch(page)?;
        Ok(MaterializedViewPage {
            view,
            logical_epoch: self.logical_epoch,
            schema_fingerprint: self.output_schema_fingerprint(),
            batches: vec![batch],
            next_page_token,
        })
    }

    fn checkpoint(&self) -> Result<RuntimeCheckpoint, StandingProgramRuntimeError> {
        let left_ipc = encode_index_to_ipc_bytes(&self.wiring.left_cols, &self.left_rows)?;
        let right_ipc = encode_index_to_ipc_bytes(&self.wiring.right_cols, &self.right_index)?;
        let published_ipc =
            encode_counts_to_ipc_bytes(&self.wiring.output_cols, &self.published_counts)?;
        let payload = TemporalJoinCheckpointPayloadV3 {
            schema_version: CHECKPOINT_PAYLOAD_SCHEMA_VERSION_V3,
            runtime_kind: TEMPORAL_JOIN_RUNTIME_KIND.to_string(),
            left_catalog: self.left_catalog.clone(),
            right_catalog: self.right_catalog.clone(),
            left_input_schema: self.left_input_schema.clone(),
            right_input_schema: self.right_input_schema.clone(),
            output_schema: self.output_schema.clone(),
            view_sql: self.view_sql.clone(),
            plan: self.plan.clone(),
            logical_plan: self.logical_plan.clone(),
            input_frontiers: self.input_frontiers.clone(),
            input_event_time_frontiers: self.input_event_time_frontiers.clone(),
            left_ipc,
            right_ipc,
            published_ipc,
            applied_epochs: self
                .applied_epochs
                .iter()
                .map(|(k, v)| GenericAppliedEpoch {
                    idempotency_key: k.clone(),
                    logical_epoch: *v,
                })
                .collect(),
            logical_epoch: self.logical_epoch,
        };
        let payload =
            velorix_core::arrow_state::to_state(&payload).map_err(|_| invalid_checkpoint())?;
        let content_hash = stable_bytes_hash(payload.as_bytes());
        Ok(RuntimeCheckpoint {
            identity: self.identity.clone(),
            logical_epoch: self.logical_epoch,
            input_frontiers: self.input_frontiers.clone(),
            input_event_time_frontiers: self.input_event_time_frontiers.clone(),
            output_frontiers: self
                .identity
                .view_ids
                .iter()
                .map(|view_id| ViewFrontier {
                    view_id: view_id.clone(),
                    committed_epoch: self.logical_epoch,
                })
                .collect(),
            checkpoint_codec_identity: self.identity.checkpoint_codec_identity.clone(),
            state_root: DurableStateRoot {
                object_key: format!(
                    "v1/state/materialized-view-runtime/{}/checkpoint",
                    self.identity.program_id
                ),
                content_hash,
            },
            state_payload: Some(RuntimeCheckpointStatePayload {
                codec_identity: self.identity.checkpoint_codec_identity.clone(),
                payload,
            }),
            output_manifest_refs: Vec::new(),
            owner_epoch: None,
            input_coverage: None,
            causal_cut: None,
        })
    }

    fn checkpoint_header_for_delta(
        &self,
        state_content_hash: String,
        _include_live_output: bool,
    ) -> Result<
        Option<velorix_core::standing_program::DeltaCheckpointHeader>,
        StandingProgramRuntimeError,
    > {
        let checkpoint = RuntimeCheckpoint {
            identity: self.identity.clone(),
            logical_epoch: self.logical_epoch,
            input_frontiers: self.input_frontiers.clone(),
            input_event_time_frontiers: self.input_event_time_frontiers.clone(),
            output_frontiers: self
                .identity
                .view_ids
                .iter()
                .map(|view_id| ViewFrontier {
                    view_id: view_id.clone(),
                    committed_epoch: self.logical_epoch,
                })
                .collect(),
            checkpoint_codec_identity: self.identity.checkpoint_codec_identity.clone(),
            state_root: DurableStateRoot {
                object_key: format!(
                    "v1/state/materialized-view-runtime/{}/checkpoint",
                    self.identity.program_id
                ),
                content_hash: state_content_hash,
            },
            state_payload: None,
            output_manifest_refs: Vec::new(),
            owner_epoch: None,
            input_coverage: None,
            causal_cut: None,
        };
        Ok(Some(
            velorix_core::standing_program::DeltaCheckpointHeader {
                checkpoint,
                runtime_kind: TEMPORAL_JOIN_RUNTIME_KIND.to_string(),
                output_schema: self.output_schema.clone(),
                live_bag_output: None,
                live_keyed_output: None,
                keyed_plan_json: None,
            },
        ))
    }

    fn restore(checkpoint: RuntimeCheckpoint) -> Result<Self, StandingProgramRuntimeError> {
        validate_nonconstant_checkpoint_identity(&checkpoint)?;
        let Some(state_payload) = &checkpoint.state_payload else {
            return Err(invalid_checkpoint());
        };
        if state_payload.codec_identity != checkpoint.checkpoint_codec_identity {
            return Err(StandingProgramRuntimeError::CheckpointCodecMismatch {
                expected: checkpoint.checkpoint_codec_identity.clone(),
                actual: state_payload.codec_identity.clone(),
            });
        }
        let decoded = deserialize_checkpoint_payload(&state_payload.payload)?;
        match decoded {
            DecodedPayload::V3(payload) => {
                if payload.schema_version != CHECKPOINT_PAYLOAD_SCHEMA_VERSION_V3
                    || payload.runtime_kind != TEMPORAL_JOIN_RUNTIME_KIND
                {
                    return Err(invalid_checkpoint());
                }
                validate_temporal_join_contract(
                    &[payload.left_catalog.clone(), payload.right_catalog.clone()],
                    &[
                        payload.left_input_schema.clone(),
                        payload.right_input_schema.clone(),
                    ],
                    &payload.output_schema,
                    &payload.plan,
                    &payload.view_sql,
                    &payload.logical_plan,
                )?;
                if payload.logical_epoch != checkpoint.logical_epoch
                    || payload.input_frontiers != checkpoint.input_frontiers
                    || payload.input_event_time_frontiers != checkpoint.input_event_time_frontiers
                {
                    return Err(invalid_checkpoint());
                }
                validate_view_sql_hash(&checkpoint.identity, payload.view_sql.as_str())?;
                let wiring = TemporalWiring::build(
                    &payload.left_catalog,
                    &payload.right_catalog,
                    &payload.output_schema,
                    &payload.plan,
                )?;
                let mut interner = HashSet::new();
                let (left_rows, left_row_count) = decode_ipc_bytes_to_index(
                    &payload.left_ipc,
                    &wiring.left_cols,
                    wiring.left_key_slot,
                    wiring.left_time_slot,
                    &mut interner,
                )?;
                let (right_index, right_row_count) = decode_ipc_bytes_to_index(
                    &payload.right_ipc,
                    &wiring.right_cols,
                    wiring.right_key_slot,
                    wiring.right_time_slot,
                    &mut interner,
                )?;
                let published_counts = decode_ipc_bytes_to_counts(
                    &payload.published_ipc,
                    &wiring.output_cols,
                    &mut interner,
                )?;
                let mut applied_epochs = payload
                    .applied_epochs
                    .into_iter()
                    .map(|e| (e.idempotency_key, e.logical_epoch))
                    .collect();
                retain_recent_applied_epochs(&mut applied_epochs);
                Ok(Self {
                    identity: checkpoint.identity,
                    left_catalog: payload.left_catalog,
                    right_catalog: payload.right_catalog,
                    left_input_schema: payload.left_input_schema,
                    right_input_schema: payload.right_input_schema,
                    output_schema: payload.output_schema,
                    view_sql: payload.view_sql,
                    plan: payload.plan,
                    logical_plan: payload.logical_plan,
                    wiring,
                    interner,
                    right_index,
                    left_rows,
                    left_row_count,
                    right_row_count,
                    published_counts,
                    input_frontiers: checkpoint.input_frontiers,
                    input_event_time_frontiers: checkpoint.input_event_time_frontiers,
                    applied_epochs,
                    logical_epoch: checkpoint.logical_epoch,
                })
            }
            DecodedPayload::V2(payload) => {
                if payload.schema_version != CHECKPOINT_PAYLOAD_SCHEMA_VERSION
                    || payload.runtime_kind != TEMPORAL_JOIN_RUNTIME_KIND
                {
                    return Err(invalid_checkpoint());
                }
                validate_temporal_join_contract(
                    &[payload.left_catalog.clone(), payload.right_catalog.clone()],
                    &[
                        payload.left_input_schema.clone(),
                        payload.right_input_schema.clone(),
                    ],
                    &payload.output_schema,
                    &payload.plan,
                    &payload.view_sql,
                    &payload.logical_plan,
                )?;
                if payload.logical_epoch != checkpoint.logical_epoch
                    || payload.input_frontiers != checkpoint.input_frontiers
                    || payload.input_event_time_frontiers != checkpoint.input_event_time_frontiers
                {
                    return Err(invalid_checkpoint());
                }
                validate_view_sql_hash(&checkpoint.identity, payload.view_sql.as_str())?;
                validate_published_output(&payload.published_output)?;
                let wiring = TemporalWiring::build(
                    &payload.left_catalog,
                    &payload.right_catalog,
                    &payload.output_schema,
                    &payload.plan,
                )?;
                let mut interner = HashSet::new();
                let (left_rows, left_row_count) =
                    legacy_rows_to_index(payload.left_rows, &wiring.left_cols, &mut interner)?;
                let (right_index, right_row_count) =
                    legacy_rows_to_index(payload.right_index, &wiring.right_cols, &mut interner)?;
                let mut published_counts = HashMap::new();
                for record in payload
                    .published_output
                    .net_rows()
                    .map_err(|_| invalid_checkpoint())?
                {
                    if record.weight > 0 {
                        let row = compact_row_from_json_object(
                            record.key.as_json(),
                            &wiring.output_cols,
                            &mut interner,
                        )?;
                        let entry = published_counts.entry(row).or_insert(0i64);
                        *entry = entry
                            .checked_add(record.weight)
                            .ok_or_else(invalid_checkpoint)?;
                    }
                }
                let mut applied_epochs = payload
                    .applied_epochs
                    .into_iter()
                    .map(|e| (e.idempotency_key, e.logical_epoch))
                    .collect();
                retain_recent_applied_epochs(&mut applied_epochs);
                Ok(Self {
                    identity: checkpoint.identity,
                    left_catalog: payload.left_catalog,
                    right_catalog: payload.right_catalog,
                    left_input_schema: payload.left_input_schema,
                    right_input_schema: payload.right_input_schema,
                    output_schema: payload.output_schema,
                    view_sql: payload.view_sql,
                    plan: payload.plan,
                    logical_plan: payload.logical_plan,
                    wiring,
                    interner,
                    right_index,
                    left_rows,
                    left_row_count,
                    right_row_count,
                    published_counts,
                    input_frontiers: checkpoint.input_frontiers,
                    input_event_time_frontiers: checkpoint.input_event_time_frontiers,
                    applied_epochs,
                    logical_epoch: checkpoint.logical_epoch,
                })
            }
        }
    }
}

fn output_col_specs(schema: &RelationSchema) -> Result<Vec<ColSpec>, StandingProgramRuntimeError> {
    let mut specs = Vec::with_capacity(schema.columns.len());
    for c in &schema.columns {
        specs.push(ColSpec {
            id: c.name.clone(),
            kind: ColKind::from_sql_type(&c.data_type)?,
            nullable: c.nullable,
        });
    }
    Ok(specs)
}

fn extract_compact_val_from_array(
    arr: &dyn Array,
    row_idx: usize,
    kind: ColKind,
    interner: &mut HashSet<Arc<str>>,
) -> Result<CompactVal, StandingProgramRuntimeError> {
    if arr.is_null(row_idx) {
        return Ok(CompactVal::Null);
    }
    match kind {
        ColKind::Bool => arr
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|a| CompactVal::Bool(a.value(row_idx)))
            .ok_or_else(invalid_runtime_state),
        ColKind::Int64 => arr
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| CompactVal::Int64(a.value(row_idx)))
            .ok_or_else(invalid_runtime_state),
        ColKind::TimestampNs => arr
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .map(|a| CompactVal::Int64(a.value(row_idx)))
            .ok_or_else(invalid_runtime_state),
        ColKind::Float64 => arr
            .as_any()
            .downcast_ref::<Float64Array>()
            .map(|a| CompactVal::from_f64(a.value(row_idx)))
            .ok_or_else(invalid_runtime_state),
        ColKind::Utf8 => arr
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| CompactVal::Utf8(intern_str(interner, a.value(row_idx))))
            .ok_or_else(invalid_runtime_state),
    }
}

#[allow(clippy::too_many_arguments)]
fn extract_arrow_row_deltas(
    batches: &[RecordBatch],
    cols: &[ColSpec],
    weight_col_id: &str,
    key_slot: usize,
    time_slot: usize,
    interner: &mut HashSet<Arc<str>>,
    out: &mut Vec<ParsedRowDelta>,
    key_err: &'static str,
    time_err: &'static str,
) -> Result<(), StandingProgramRuntimeError> {
    for batch in batches {
        let schema = batch.schema();
        let mut col_indices = Vec::with_capacity(cols.len());
        for c in cols {
            let idx = schema.index_of(&c.id).map_err(|_| {
                StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "temporal_join_input_batch",
                }
            })?;
            col_indices.push(idx);
        }
        let weight_idx = schema.index_of(weight_col_id).map_err(|_| {
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "temporal_join_input_batch",
            }
        })?;
        let weights = batch
            .column(weight_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "temporal_join_input_batch",
            })?;
        let arrays: Vec<&dyn Array> = col_indices
            .iter()
            .map(|&idx| batch.column(idx).as_ref())
            .collect();
        out.reserve(batch.num_rows());
        for row_idx in 0..batch.num_rows() {
            let weight = weights.value(row_idx);
            if weight == 0 {
                continue;
            }
            let mut vals = Vec::with_capacity(cols.len());
            for (c, arr) in cols.iter().zip(&arrays) {
                vals.push(extract_compact_val_from_array(
                    *arr, row_idx, c.kind, interner,
                )?);
            }
            let key = vals[key_slot]
                .as_arc_str()
                .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity { field: key_err })?;
            let event_time_ns = vals[time_slot]
                .as_i64()
                .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity { field: time_err })?;
            if event_time_ns == i64::MIN {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "temporal_join_event_time_overflow",
                });
            }
            out.push(ParsedRowDelta {
                key,
                event_time_ns,
                row: CompactRow(vals.into_boxed_slice()),
                weight,
            });
        }
    }
    Ok(())
}

fn apply_row_delta_to_bucket(
    bucket: &mut Vec<CompactEntry>,
    row: &CompactRow,
    weight: i64,
) -> Result<(), StandingProgramRuntimeError> {
    if weight > 0 {
        if let Some(existing) = bucket.iter_mut().find(|r| &r.row == row) {
            existing.weight = existing
                .weight
                .checked_add(weight)
                .ok_or_else(invalid_runtime_state)?;
        } else {
            bucket.push(CompactEntry {
                row: row.clone(),
                weight,
            });
        }
    } else if weight < 0 {
        if let Some(existing) = bucket.iter_mut().find(|r| &r.row == row) {
            existing.weight = existing
                .weight
                .checked_add(weight)
                .ok_or_else(invalid_runtime_state)?;
            if existing.weight < 0 {
                return Err(invalid_runtime_state());
            }
        } else {
            return Err(invalid_runtime_state());
        }
        bucket.retain(|r| r.weight != 0);
    }
    Ok(())
}

#[inline]
fn add_compact_delta(
    deltas: &mut HashMap<CompactRow, i64>,
    row: CompactRow,
    weight: i64,
) -> Result<(), StandingProgramRuntimeError> {
    if weight == 0 {
        return Ok(());
    }
    if let Some(existing) = deltas.get_mut(&row) {
        let next = existing
            .checked_add(weight)
            .ok_or_else(invalid_runtime_state)?;
        if next == 0 {
            deltas.remove(&row);
        } else {
            *existing = next;
        }
    } else {
        deltas.insert(row, weight);
    }
    Ok(())
}

fn compact_row_to_delta_key(cols: &[ColSpec], row: &CompactRow) -> DeltaKey {
    let mut map = serde_json::Map::with_capacity(cols.len());
    for (c, v) in cols.iter().zip(row.0.iter()) {
        map.insert(c.id.clone(), v.to_json());
    }
    DeltaKey::from_json(Value::Object(map))
}

fn compact_row_to_canonical_json(cols: &[ColSpec], row: &CompactRow) -> String {
    let mut map = serde_json::Map::with_capacity(cols.len());
    for (c, v) in cols.iter().zip(row.0.iter()) {
        map.insert(c.id.clone(), v.to_json());
    }
    canonical_json(&Value::Object(map))
}

fn compact_row_from_json_object(
    value: &Value,
    cols: &[ColSpec],
    interner: &mut HashSet<Arc<str>>,
) -> Result<CompactRow, StandingProgramRuntimeError> {
    let obj = value.as_object().ok_or_else(invalid_checkpoint)?;
    let mut vals = Vec::with_capacity(cols.len());
    for c in cols {
        let v = obj.get(&c.id).unwrap_or(&Value::Null);
        vals.push(CompactVal::from_json_with_type(v, c.kind, interner)?);
    }
    Ok(CompactRow(vals.into_boxed_slice()))
}

fn delta_batch_from_counts(cols: &[ColSpec], counts: &HashMap<CompactRow, i64>) -> DeltaBatch {
    let empty_val = DeltaValue::from_json(Value::Object(serde_json::Map::new()));
    let mut records = Vec::with_capacity(counts.len());
    for (row, &weight) in counts {
        if weight > 0 {
            records.push(DeltaRecord::new(
                compact_row_to_delta_key(cols, row),
                empty_val.clone(),
                weight,
            ));
        }
    }
    DeltaBatch::from_records(records)
}

fn resolve_right_match<'a>(
    time_map: &'a BTreeMap<i64, Vec<CompactEntry>>,
    left_event_time: i64,
    wiring: &TemporalWiring,
    zero_unbounded: bool,
) -> Option<&'a CompactEntry> {
    let (_, rows) = time_map.range(..=left_event_time).next_back()?;
    let winner = if rows.len() == 1 {
        let r = &rows[0];
        if r.weight > 0 {
            r
        } else {
            return None;
        }
    } else {
        rows.iter()
            .filter(|r| r.weight > 0)
            .min_by_key(|r| compact_row_to_canonical_json(&wiring.right_cols, &r.row))?
    };
    if let Some(end_slot) = wiring.right_valid_until_slot {
        let val = &winner.row.0[end_slot];
        if zero_unbounded {
            let end_ns = val.as_i64()?;
            if end_ns != 0 && left_event_time >= end_ns {
                return None;
            }
        } else if let Some(end_ns) = val.as_i64() {
            if left_event_time >= end_ns {
                return None;
            }
        }
    }
    Some(winner)
}

fn affected_intervals(
    old_right: Option<&BTreeMap<i64, Vec<CompactEntry>>>,
    new_right: &BTreeMap<i64, Vec<CompactEntry>>,
    modified_ts: &BTreeSet<i64>,
) -> Vec<(i64, Option<i64>)> {
    let mut raw: Vec<(i64, Option<i64>)> = Vec::with_capacity(modified_ts.len());
    for &rt in modified_ts {
        let old_next = old_right.and_then(|m| {
            m.range((Bound::Excluded(rt), Bound::Unbounded))
                .next()
                .map(|(&t, _)| t)
        });
        let new_next = new_right
            .range((Bound::Excluded(rt), Bound::Unbounded))
            .next()
            .map(|(&t, _)| t);
        let hi = match (old_next, new_next) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        raw.push((rt, hi));
    }
    raw.sort_by_key(|&(lo, _)| lo);
    let mut merged: Vec<(i64, Option<i64>)> = Vec::with_capacity(raw.len());
    for (lo, hi) in raw {
        if let Some(last) = merged.last_mut() {
            let overlaps = match last.1 {
                None => true,
                Some(last_hi) => lo <= last_hi,
            };
            if overlaps {
                last.1 = match (last.1, hi) {
                    (None, _) | (_, None) => None,
                    (Some(a), Some(b)) => Some(a.max(b)),
                };
                continue;
            }
        }
        merged.push((lo, hi));
    }
    merged
}

fn evict_right_index(
    right_index: &mut HashMap<Arc<str>, BTreeMap<i64, Vec<CompactEntry>>>,
    right_row_count: &mut u64,
    left_rows: &HashMap<Arc<str>, BTreeMap<i64, Vec<CompactEntry>>>,
    event_time_frontiers: &[InputEventTimeFrontier],
    left_relation_id: &str,
    eviction_cutoff: Option<i64>,
) {
    let watermark = match event_time_frontiers
        .iter()
        .filter(|f| f.relation_id == left_relation_id)
        .map(|f| f.watermark_ns)
        .min()
    {
        Some(w) if w > 0 => w,
        _ => return,
    };
    let mut empty_keys = Vec::new();
    for (join_key, time_map) in right_index.iter_mut() {
        let l_min = left_rows
            .get(join_key)
            .and_then(|by_time| by_time.keys().next())
            .copied();
        let effective_floor = match (l_min, eviction_cutoff) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        if let Some(lm) = effective_floor {
            let floor = time_map.range(..=lm).next_back().map(|(&t, _)| t);
            if let Some(floor_time) = floor {
                let bound = floor_time.min(watermark);
                let to_remove: Vec<i64> = time_map
                    .keys()
                    .copied()
                    .filter(|&et| et < bound || (et < floor_time && et <= watermark))
                    .collect();
                for et in to_remove {
                    if let Some(removed) = time_map.remove(&et) {
                        *right_row_count -= removed.len() as u64;
                    }
                }
            }
        } else if let Some(&most_recent) = time_map.keys().next_back() {
            if most_recent <= watermark {
                let keys_to_remove: Vec<i64> = time_map
                    .keys()
                    .copied()
                    .filter(|&k| k < most_recent)
                    .collect();
                for k in keys_to_remove {
                    if let Some(removed) = time_map.remove(&k) {
                        *right_row_count -= removed.len() as u64;
                    }
                }
            }
        }
        time_map.retain(|_, rows| !rows.is_empty());
        if time_map.is_empty() {
            empty_keys.push(Arc::clone(join_key));
        }
    }
    for key in empty_keys {
        right_index.remove(&key);
    }
}

fn arrow_schema_from_specs(cols: &[ColSpec], include_weight: bool) -> Arc<Schema> {
    let mut fields: Vec<Field> = cols
        .iter()
        .map(|c| Field::new(&c.id, c.kind.to_arrow_data_type(), c.nullable))
        .collect();
    if include_weight {
        fields.push(Field::new(WEIGHT_FIELD_NAME, DataType::Int64, false));
    }
    Arc::new(Schema::new(fields))
}

enum ColBuilder {
    Bool(BooleanBuilder),
    Int64(Int64Builder),
    TimestampNs(TimestampNanosecondBuilder),
    Float64(Float64Builder),
    Utf8(StringBuilder),
}

impl ColBuilder {
    fn new(kind: ColKind, cap: usize) -> Self {
        match kind {
            ColKind::Bool => Self::Bool(BooleanBuilder::with_capacity(cap)),
            ColKind::Int64 => Self::Int64(Int64Builder::with_capacity(cap)),
            ColKind::TimestampNs => {
                Self::TimestampNs(TimestampNanosecondBuilder::with_capacity(cap))
            }
            ColKind::Float64 => Self::Float64(Float64Builder::with_capacity(cap)),
            ColKind::Utf8 => Self::Utf8(StringBuilder::with_capacity(cap, cap * 16)),
        }
    }

    fn append(&mut self, val: &CompactVal) {
        match (self, val) {
            (Self::Bool(b), CompactVal::Bool(v)) => b.append_value(*v),
            (Self::Bool(b), CompactVal::Null) => b.append_null(),
            (Self::Int64(b), CompactVal::Int64(v)) => b.append_value(*v),
            (Self::Int64(b), CompactVal::Null) => b.append_null(),
            (Self::TimestampNs(b), CompactVal::Int64(v)) => b.append_value(*v),
            (Self::TimestampNs(b), CompactVal::Null) => b.append_null(),
            (Self::Float64(b), CompactVal::Float64(bits)) => b.append_value(f64::from_bits(*bits)),
            (Self::Float64(b), CompactVal::Null) => b.append_null(),
            (Self::Utf8(b), CompactVal::Utf8(s)) => b.append_value(s.as_ref()),
            (Self::Utf8(b), CompactVal::Null) => b.append_null(),
            _ => unreachable!("CompactVal variant must match ColBuilder kind"),
        }
    }

    fn finish(self) -> Arc<dyn Array> {
        match self {
            Self::Bool(mut b) => Arc::new(b.finish()),
            Self::Int64(mut b) => Arc::new(b.finish()),
            Self::TimestampNs(mut b) => Arc::new(b.finish()),
            Self::Float64(mut b) => Arc::new(b.finish()),
            Self::Utf8(mut b) => Arc::new(b.finish()),
        }
    }
}

fn flush_builders(
    schema: &Arc<Schema>,
    builders: Vec<ColBuilder>,
    mut weight_builder: Int64Builder,
    include_weight: bool,
) -> Result<(RecordBatch, Int64Array), StandingProgramRuntimeError> {
    let weights = weight_builder.finish();
    let mut arrays: Vec<Arc<dyn Array>> = builders.into_iter().map(ColBuilder::finish).collect();
    if include_weight {
        arrays.push(Arc::new(weights.clone()));
    }
    let rb =
        RecordBatch::try_new(Arc::clone(schema), arrays).map_err(|_| invalid_runtime_state())?;
    Ok((rb, weights))
}

fn encode_compact_row_ordered_key(
    cols: &[ColSpec],
    col_order: &[usize],
    row: &CompactRow,
) -> Vec<u8> {
    use std::io::Write;
    let mut buf = Vec::with_capacity(64);
    buf.push(b'{');
    for (pos, &idx) in col_order.iter().enumerate() {
        if pos > 0 {
            buf.push(b',');
        }
        buf.push(b'"');
        buf.extend_from_slice(cols[idx].id.as_bytes());
        buf.push(b'"');
        buf.push(b':');
        match &row.0[idx] {
            CompactVal::Null => buf.extend_from_slice(b"null"),
            CompactVal::Bool(false) => buf.extend_from_slice(b"false"),
            CompactVal::Bool(true) => buf.extend_from_slice(b"true"),
            CompactVal::Int64(n) => {
                let _ = write!(&mut buf, "{n}");
            }
            CompactVal::Float64(bits) => {
                match serde_json::Number::from_f64(f64::from_bits(*bits)) {
                    Some(n) => {
                        let _ = write!(&mut buf, "{n}");
                    }
                    None => buf.extend_from_slice(b"null"),
                }
            }
            CompactVal::Utf8(s) => {
                buf.push(b'"');
                for byte in s.as_bytes() {
                    match byte {
                        b'"' => buf.extend_from_slice(b"\\\""),
                        b'\\' => buf.extend_from_slice(b"\\\\"),
                        b'\n' => buf.extend_from_slice(b"\\n"),
                        b'\r' => buf.extend_from_slice(b"\\r"),
                        b'\t' => buf.extend_from_slice(b"\\t"),
                        b if b.is_ascii_control() => {
                            let _ = write!(&mut buf, "\\u{:04x}", b);
                        }
                        b => buf.push(*b),
                    }
                }
                buf.push(b'"');
            }
        }
    }
    buf.extend_from_slice(b"}{}");
    buf
}

fn sort_positive_counts<'a>(
    cols: &[ColSpec],
    counts: &'a HashMap<CompactRow, i64>,
) -> Vec<(&'a CompactRow, i64)> {
    let mut sorted: Vec<(&CompactRow, i64)> = counts
        .iter()
        .filter_map(|(r, &w)| (w > 0).then_some((r, w)))
        .collect();
    if sorted.len() > 1 {
        let mut col_order: Vec<usize> = (0..cols.len()).collect();
        col_order.sort_by(|&a, &b| cols[a].id.cmp(&cols[b].id));
        sorted.sort_by_cached_key(|(row, _)| encode_compact_row_ordered_key(cols, &col_order, row));
    }
    sorted
}

fn build_output_change_batches(
    cols: &[ColSpec],
    counts: &HashMap<CompactRow, i64>,
) -> Result<Vec<(RecordBatch, Int64Array)>, StandingProgramRuntimeError> {
    let schema = arrow_schema_from_specs(cols, false);
    if counts.is_empty() {
        return Ok(Vec::new());
    }
    let sorted = sort_positive_counts(cols, counts);
    let mut out = Vec::new();
    let chunk_cap = sorted.len().min(OUTPUT_BATCH_CHUNK_ROWS);
    let mut builders: Vec<ColBuilder> = cols
        .iter()
        .map(|c| ColBuilder::new(c.kind, chunk_cap))
        .collect();
    let mut weights = Int64Builder::with_capacity(chunk_cap);
    let mut in_chunk = 0usize;
    for (row, w) in sorted {
        for (b, v) in builders.iter_mut().zip(row.0.iter()) {
            b.append(v);
        }
        weights.append_value(w);
        in_chunk += 1;
        if in_chunk == OUTPUT_BATCH_CHUNK_ROWS {
            out.push(flush_builders(&schema, builders, weights, false)?);
            builders = cols
                .iter()
                .map(|c| ColBuilder::new(c.kind, chunk_cap))
                .collect();
            weights = Int64Builder::with_capacity(chunk_cap);
            in_chunk = 0;
        }
    }
    if in_chunk > 0 {
        out.push(flush_builders(&schema, builders, weights, false)?);
    }
    Ok(out)
}

fn encode_entries_iter_to_ipc_bytes<'a>(
    cols: &[ColSpec],
    entries: impl Iterator<Item = (&'a CompactRow, i64)>,
) -> Result<Vec<u8>, StandingProgramRuntimeError> {
    let schema = arrow_schema_from_specs(cols, true);
    let mut buf = Vec::new();
    {
        let options = IpcWriteOptions::default()
            .try_with_compression(Some(CompressionType::ZSTD))
            .and_then(|o| o.try_with_compression_level(Some(3)))
            .map_err(|_| invalid_checkpoint())?;
        let mut writer = StreamWriter::try_new_with_options(&mut buf, &schema, options)
            .map_err(|_| invalid_checkpoint())?;
        let mut builders: Vec<ColBuilder> =
            cols.iter().map(|c| ColBuilder::new(c.kind, 1024)).collect();
        let mut weights = Int64Builder::with_capacity(1024);
        let mut in_chunk = 0usize;
        for (row, w) in entries {
            if w <= 0 {
                continue;
            }
            for (b, v) in builders.iter_mut().zip(row.0.iter()) {
                b.append(v);
            }
            weights.append_value(w);
            in_chunk += 1;
            if in_chunk == OUTPUT_BATCH_CHUNK_ROWS {
                let (rb, _) = flush_builders(&schema, builders, weights, true)?;
                writer.write(&rb).map_err(|_| invalid_checkpoint())?;
                builders = cols.iter().map(|c| ColBuilder::new(c.kind, 1024)).collect();
                weights = Int64Builder::with_capacity(1024);
                in_chunk = 0;
            }
        }
        if in_chunk > 0 {
            let (rb, _) = flush_builders(&schema, builders, weights, true)?;
            writer.write(&rb).map_err(|_| invalid_checkpoint())?;
        }
        writer.finish().map_err(|_| invalid_checkpoint())?;
    }
    Ok(buf)
}

fn encode_index_to_ipc_bytes(
    cols: &[ColSpec],
    index: &HashMap<Arc<str>, BTreeMap<i64, Vec<CompactEntry>>>,
) -> Result<Vec<u8>, StandingProgramRuntimeError> {
    let iter = index
        .values()
        .flat_map(|m| m.values())
        .flat_map(|v| v.iter())
        .map(|e| (&e.row, e.weight));
    encode_entries_iter_to_ipc_bytes(cols, iter)
}

fn encode_counts_to_ipc_bytes(
    cols: &[ColSpec],
    counts: &HashMap<CompactRow, i64>,
) -> Result<Vec<u8>, StandingProgramRuntimeError> {
    let sorted = sort_positive_counts(cols, counts);
    encode_entries_iter_to_ipc_bytes(cols, sorted.into_iter())
}

type TimeIndexedEntries = HashMap<Arc<str>, BTreeMap<i64, Vec<CompactEntry>>>;

fn decode_ipc_bytes_to_index(
    bytes: &[u8],
    cols: &[ColSpec],
    key_slot: usize,
    time_slot: usize,
    interner: &mut HashSet<Arc<str>>,
) -> Result<(TimeIndexedEntries, u64), StandingProgramRuntimeError> {
    let reader =
        StreamReader::try_new(Cursor::new(bytes), None).map_err(|_| invalid_checkpoint())?;
    let mut index: HashMap<Arc<str>, BTreeMap<i64, Vec<CompactEntry>>> = HashMap::new();
    let mut total = 0u64;
    for batch_res in reader {
        let batch = batch_res.map_err(|_| invalid_checkpoint())?;
        if batch.num_columns() != cols.len() + 1 {
            return Err(invalid_checkpoint());
        }
        let weights = batch
            .column(cols.len())
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(invalid_checkpoint)?;
        let arrays: Vec<&dyn Array> = (0..cols.len()).map(|i| batch.column(i).as_ref()).collect();
        for row_idx in 0..batch.num_rows() {
            let weight = weights.value(row_idx);
            if weight <= 0 {
                continue;
            }
            let mut vals = Vec::with_capacity(cols.len());
            for (c, arr) in cols.iter().zip(&arrays) {
                vals.push(extract_compact_val_from_array(
                    *arr, row_idx, c.kind, interner,
                )?);
            }
            let key = vals[key_slot].as_arc_str().ok_or_else(invalid_checkpoint)?;
            let ts = vals[time_slot].as_i64().ok_or_else(invalid_checkpoint)?;
            index
                .entry(key)
                .or_default()
                .entry(ts)
                .or_default()
                .push(CompactEntry {
                    row: CompactRow(vals.into_boxed_slice()),
                    weight,
                });
            total += 1;
        }
    }
    Ok((index, total))
}

fn decode_ipc_bytes_to_counts(
    bytes: &[u8],
    cols: &[ColSpec],
    interner: &mut HashSet<Arc<str>>,
) -> Result<HashMap<CompactRow, i64>, StandingProgramRuntimeError> {
    let reader =
        StreamReader::try_new(Cursor::new(bytes), None).map_err(|_| invalid_checkpoint())?;
    let mut counts: HashMap<CompactRow, i64> = HashMap::new();
    for batch_res in reader {
        let batch = batch_res.map_err(|_| invalid_checkpoint())?;
        if batch.num_columns() != cols.len() + 1 {
            return Err(invalid_checkpoint());
        }
        let weights = batch
            .column(cols.len())
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(invalid_checkpoint)?;
        let arrays: Vec<&dyn Array> = (0..cols.len()).map(|i| batch.column(i).as_ref()).collect();
        for row_idx in 0..batch.num_rows() {
            let weight = weights.value(row_idx);
            if weight <= 0 {
                continue;
            }
            let mut vals = Vec::with_capacity(cols.len());
            for (c, arr) in cols.iter().zip(&arrays) {
                vals.push(extract_compact_val_from_array(
                    *arr, row_idx, c.kind, interner,
                )?);
            }
            let entry = counts
                .entry(CompactRow(vals.into_boxed_slice()))
                .or_insert(0i64);
            *entry = entry.checked_add(weight).ok_or_else(invalid_checkpoint)?;
        }
    }
    Ok(counts)
}

fn decode_ipc_bytes_to_change_batches(
    bytes: &[u8],
    cols: &[ColSpec],
) -> Result<Vec<(RecordBatch, Int64Array)>, StandingProgramRuntimeError> {
    let reader =
        StreamReader::try_new(Cursor::new(bytes), None).map_err(|_| invalid_checkpoint())?;
    let data_schema = arrow_schema_from_specs(cols, false);
    let mut out = Vec::new();
    for batch_res in reader {
        let batch = batch_res.map_err(|_| invalid_checkpoint())?;
        if batch.num_columns() != cols.len() + 1 {
            return Err(invalid_checkpoint());
        }
        let weights = batch
            .column(cols.len())
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(invalid_checkpoint)?
            .clone();
        let data_cols: Vec<Arc<dyn Array>> = (0..cols.len())
            .map(|i| Arc::clone(batch.column(i)))
            .collect();
        let data_batch = RecordBatch::try_new(Arc::clone(&data_schema), data_cols)
            .map_err(|_| invalid_checkpoint())?;
        out.push((data_batch, weights));
    }
    Ok(out)
}

mod raw_bytes {
    use serde::{de, Deserializer, Serializer};
    use std::fmt;

    pub(super) fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(bytes)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<u8>, D::Error> {
        struct RawBytesVisitor;

        impl<'de> de::Visitor<'de> for RawBytesVisitor {
            type Value = Vec<u8>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a byte buffer")
            }

            fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(v.to_vec())
            }

            fn visit_byte_buf<E: de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(v)
            }

            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(byte) = seq.next_element()? {
                    out.push(byte);
                }
                Ok(out)
            }
        }

        deserializer.deserialize_bytes(RawBytesVisitor)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct TemporalJoinCheckpointPayloadV3 {
    schema_version: u32,
    runtime_kind: String,
    left_catalog: VelorixRelationCatalogV1,
    right_catalog: VelorixRelationCatalogV1,
    left_input_schema: RelationSchema,
    right_input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedTemporalJoinPlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    #[serde(with = "raw_bytes")]
    left_ipc: Vec<u8>,
    #[serde(with = "raw_bytes")]
    right_ipc: Vec<u8>,
    #[serde(with = "raw_bytes")]
    published_ipc: Vec<u8>,
    applied_epochs: Vec<GenericAppliedEpoch>,
    logical_epoch: LogicalEpoch,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct LegacyTemporalRow {
    values: BTreeMap<String, Value>,
    event_time_ns: i64,
    weight: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct TemporalJoinCheckpointPayloadV2 {
    schema_version: u32,
    runtime_kind: String,
    left_catalog: VelorixRelationCatalogV1,
    right_catalog: VelorixRelationCatalogV1,
    left_input_schema: RelationSchema,
    right_input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedTemporalJoinPlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    left_rows: BTreeMap<String, BTreeMap<i64, Vec<LegacyTemporalRow>>>,
    right_index: BTreeMap<String, BTreeMap<i64, Vec<LegacyTemporalRow>>>,
    published_output: DeltaBatch,
    applied_epochs: Vec<GenericAppliedEpoch>,
    logical_epoch: LogicalEpoch,
}

enum DecodedPayload {
    V3(TemporalJoinCheckpointPayloadV3),
    V2(TemporalJoinCheckpointPayloadV2),
}

pub(super) const TEMPORAL_JOIN_RUNTIME_KIND: &str = "temporal_join_v1";

type LegacyLeftRows = BTreeMap<String, BTreeMap<i64, LegacyTemporalRow>>;

fn migrate_left_rows(
    old: LegacyLeftRows,
) -> BTreeMap<String, BTreeMap<i64, Vec<LegacyTemporalRow>>> {
    old.into_iter()
        .map(|(key, by_time)| {
            let new_by_time = by_time
                .into_iter()
                .map(|(time, row)| (time, vec![row]))
                .collect();
            (key, new_by_time)
        })
        .collect()
}

fn legacy_rows_to_index(
    legacy: BTreeMap<String, BTreeMap<i64, Vec<LegacyTemporalRow>>>,
    cols: &[ColSpec],
    interner: &mut HashSet<Arc<str>>,
) -> Result<(TimeIndexedEntries, u64), StandingProgramRuntimeError> {
    let mut index: HashMap<Arc<str>, BTreeMap<i64, Vec<CompactEntry>>> = HashMap::new();
    let mut total = 0u64;
    for (k, by_time) in legacy {
        let key = intern_str(interner, &k);
        let mut new_by_time = BTreeMap::new();
        for (ts, rows) in by_time {
            let mut new_rows = Vec::with_capacity(rows.len());
            for r in rows {
                let mut vals = Vec::with_capacity(cols.len());
                for c in cols {
                    let v = r.values.get(&c.id).unwrap_or(&Value::Null);
                    vals.push(CompactVal::from_json_with_type(v, c.kind, interner)?);
                }
                new_rows.push(CompactEntry {
                    row: CompactRow(vals.into_boxed_slice()),
                    weight: r.weight,
                });
                total += 1;
            }
            new_by_time.insert(ts, new_rows);
        }
        index.insert(key, new_by_time);
    }
    Ok((index, total))
}

fn deserialize_checkpoint_payload(
    json: &velorix_core::arrow_state::ArrowState,
) -> Result<DecodedPayload, StandingProgramRuntimeError> {
    if matches!(
        json.field::<u32>("schema_version"),
        Ok(Some(CHECKPOINT_PAYLOAD_SCHEMA_VERSION_V3))
    ) {
        return velorix_core::arrow_state::from_state::<TemporalJoinCheckpointPayloadV3>(json)
            .map(DecodedPayload::V3)
            .map_err(|_| invalid_checkpoint());
    }
    if let Ok(payload) =
        velorix_core::arrow_state::from_state::<TemporalJoinCheckpointPayloadV2>(json)
    {
        return Ok(DecodedPayload::V2(payload));
    }
    let mut value: serde_json::Value =
        velorix_core::arrow_state::from_state(json).map_err(|_| invalid_checkpoint())?;
    let obj = value.as_object_mut().ok_or_else(invalid_checkpoint)?;
    if let Some(left_rows_val) = obj.remove("left_rows") {
        let old_left_rows: LegacyLeftRows =
            serde_json::from_value(left_rows_val).map_err(|_| invalid_checkpoint())?;
        let new_left_rows = migrate_left_rows(old_left_rows);
        let new_left_rows_val =
            serde_json::to_value(&new_left_rows).map_err(|_| invalid_checkpoint())?;
        obj.insert("left_rows".to_string(), new_left_rows_val);
    }
    serde_json::from_value::<TemporalJoinCheckpointPayloadV2>(value)
        .map(DecodedPayload::V2)
        .map_err(|_| invalid_checkpoint())
}

fn validate_temporal_join_contract(
    catalogs: &[VelorixRelationCatalogV1],
    input_schemas: &[RelationSchema],
    output_schema: &RelationSchema,
    plan: &SupportedTemporalJoinPlanV1,
    view_sql: &str,
    logical_plan: &VelorixLogicalViewPlanV1,
) -> Result<(), StandingProgramRuntimeError> {
    if plan.schema_version != 1
        || catalogs.len() != 2
        || input_schemas.len() != 2
        || plan.correction_horizon_ns.is_some_and(|h| h <= 0)
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "temporal_join_contract",
        });
    }
    let left_catalog = catalog_for_relation_id(catalogs, &plan.left_input_relation_id)?;
    let right_catalog = catalog_for_relation_id(catalogs, &plan.right_input_relation_id)?;
    if left_catalog.relation_schema.relation_id == right_catalog.relation_schema.relation_id {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "temporal_join_contract",
        });
    }
    let expected_left = catalog_input_relation_schema(left_catalog).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "temporal_join_left_input_schema",
        }
    })?;
    let expected_right = catalog_input_relation_schema(right_catalog).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "temporal_join_right_input_schema",
        }
    })?;
    if expected_left != input_schemas[0] || expected_right != input_schemas[1] {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "temporal_join_input_schemas",
        });
    }
    let left_key = catalog_column(left_catalog, &plan.left_join_column_id).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "temporal_join_keys",
        }
    })?;
    let right_key = catalog_column(right_catalog, &plan.right_join_column_id).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "temporal_join_keys",
        }
    })?;
    if left_key.nullable
        || right_key.nullable
        || left_key.physical_arrow_type != right_key.physical_arrow_type
        || !matches!(left_key.physical_arrow_type, ArrowPhysicalTypeV1::Utf8)
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "temporal_join_keys",
        });
    }
    let left_time = catalog_column(left_catalog, &plan.left_event_time_column_id)?;
    let right_time = catalog_column(right_catalog, &plan.right_event_time_column_id)?;
    if left_time.nullable
        || right_time.nullable
        || left_time.physical_arrow_type != right_time.physical_arrow_type
        || !matches!(
            left_time.physical_arrow_type,
            ArrowPhysicalTypeV1::Int64 | ArrowPhysicalTypeV1::TimestampNanosecond { .. }
        )
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "temporal_join_event_time_columns",
        });
    }
    if let Some(end_col_id) = &plan.right_valid_until_column_id {
        let end_col = catalog_column(right_catalog, end_col_id)?;
        if !matches!(
            end_col.physical_arrow_type,
            ArrowPhysicalTypeV1::Int64 | ArrowPhysicalTypeV1::TimestampNanosecond { .. }
        ) {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "temporal_join_valid_until_column",
            });
        }
        if plan.right_valid_until_zero_unbounded {
            if end_col.nullable
                || !matches!(end_col.physical_arrow_type, ArrowPhysicalTypeV1::Int64)
            {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "temporal_join_valid_until_column",
                });
            }
        } else if !end_col.nullable {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "temporal_join_valid_until_column",
            });
        }
    }
    if output_schema.primary_key
        != plan
            .output_columns
            .iter()
            .map(|column| column.output_name.clone())
            .collect::<Vec<_>>()
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "temporal_join_output_schema.primary_key",
        });
    }
    if output_schema.columns.len() != plan.output_columns.len() {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "temporal_join_output_schema.columns",
        });
    }
    for (output, schema_column) in plan.output_columns.iter().zip(&output_schema.columns) {
        let catalog = match output.side {
            TemporalJoinSideV1::Left => left_catalog,
            TemporalJoinSideV1::Right => right_catalog,
        };
        let column = catalog_column(catalog, &output.column_id)?;
        if schema_column.name != output.output_name
            || schema_column.data_type != sql_type_from_catalog_column(column)?
            || schema_column.nullable != column.nullable
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "temporal_join_output_schema.columns",
            });
        }
    }

    // Lowering revalidates the SQL. Bind both the executable plan and the
    // complete admission metadata; a self-consistent plan hash is not enough.
    let expected = lower_supported_temporal_join_sql_to_logical_plan_with_options(
        view_sql,
        catalogs,
        output_schema,
        plan.correction_horizon_ns,
        plan.resource_contract.max_rows_per_side,
        plan.resource_contract.max_output_rows_per_epoch,
    )
    .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
        field: "temporal_join_plan",
    })?;
    if !matches!(
        &expected.execution,
        VelorixLogicalViewExecutionV1::TemporalJoin { plan: compiled } if compiled.as_ref() == plan
    ) {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "temporal_join_plan",
        });
    }
    if validate_logical_view_plan(logical_plan).is_err() || logical_plan != &expected {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "logical_temporal_join_plan",
        });
    }
    Ok(())
}
