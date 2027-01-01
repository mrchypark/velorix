//! Native approximate quantiles retain signed value multiplicities and rebuild only changed groups.
//! The pinned DataFusion 56.0.0 weighted t-digest is math only: no query engine is invoked.
//! Numeric value order, 512-value chunks and max_size 100 define the persisted algorithm identity.
//! Rebuild cost is O(D log D) for D distinct retained values, independent of expanded multiplicity;
//! retained state is O(D), with a bounded digest and chunk. No timestamp-age cutoff is applied.
//! This approximation is not DuckDB bitwise equivalence; cross-engine validation must compare
//! both quantile estimates and any downstream threshold decisions.

use super::*;

pub(super) fn bag_input_delta(
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedViewPlan,
    input: &RelationInputBatch,
    value_column_ids: &BTreeSet<String>,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if input.batches.is_empty() {
        return Err(invalid_runtime_state());
    }
    let anchor = catalog_column(catalog, &plan.group_key_column_id)?;
    let weight = catalog_column(catalog, &catalog.relation_schema.weight_column_id)?;
    let columns = value_column_ids
        .iter()
        .map(|id| catalog_column(catalog, id))
        .collect::<Result<Vec<_>, _>>()?;
    let mut records = Vec::new();
    for batch in &input.batches {
        validate_record_batch_matches_catalog(catalog, batch)
            .map_err(|_| invalid_runtime_state())?;
        let weights = batch
            .column_by_name(&weight.name)
            .and_then(|array| array.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(invalid_runtime_state)?;
        for row in 0..batch.num_rows() {
            if weights.is_null(row) {
                return Err(invalid_runtime_state());
            }
            let values = columns
                .iter()
                .map(|column| {
                    Ok((
                        column.column_id.clone(),
                        two_input_join::typed_join_arrow_value(batch, column, row)?,
                    ))
                })
                .collect::<Result<Map<_, _>, StandingProgramRuntimeError>>()?;
            records.push(DeltaRecord::new(
                DeltaKey::from_json(two_input_join::typed_join_arrow_value(batch, anchor, row)?),
                DeltaValue::from_json(Value::Object(values)),
                weights.value(row),
            ));
        }
    }
    Ok(DeltaBatch::from_records(records))
}

pub(crate) const APPROX_QUANTILE_ALGORITHM: &str =
    "datafusion-56.0.0-tdigest-weighted-sorted-512-max100-v1";
const APPROX_QUANTILE_MAX_SIZE: usize = 100;
const APPROX_QUANTILE_CHUNK_SIZE: usize = 512;

pub(crate) fn zeroed_approx_quantile(percentile: f64) -> Value {
    serde_json::json!({
        "algorithm": APPROX_QUANTILE_ALGORITHM,
        "percentile": percentile,
        "values": [],
        "estimate": null,
    })
}

pub(crate) fn update_approx_quantile_values(
    row: &mut Map<String, Value>,
    output_column_id: &str,
    value: &Value,
    weight: i64,
) -> Result<(), StandingProgramRuntimeError> {
    if !value.is_number() {
        return Err(invalid_runtime_state());
    }
    aggregate_sum_as_f64(value)?;
    let state = row
        .get_mut(output_column_id)
        .and_then(Value::as_object_mut)
        .ok_or_else(invalid_runtime_state)?;
    let mut bag = Map::new();
    bag.insert(
        output_column_id.to_string(),
        state
            .get("values")
            .cloned()
            .ok_or_else(invalid_runtime_state)?,
    );
    update_filtered_multiset_value(&mut bag, output_column_id, value, weight)?;
    state.insert(
        "values".into(),
        bag.remove(output_column_id)
            .ok_or_else(invalid_runtime_state)?,
    );
    Ok(())
}

pub(crate) fn approx_quantile_estimate(
    values: &[Value],
    percentile: f64,
) -> Result<Value, StandingProgramRuntimeError> {
    use datafusion_functions_aggregate_common::tdigest::{Centroid, TDigest};

    if !percentile.is_finite() || !(0.0..=1.0).contains(&percentile) {
        return Err(invalid_runtime_state());
    }
    let mut weighted_values = Vec::with_capacity(values.len());
    let mut total_weight = 0_i64;
    let mut seen = BTreeSet::new();
    for entry in values {
        let input = entry.get("value").ok_or_else(invalid_runtime_state)?;
        if !input.is_number() || !seen.insert(sql_equality_key(input)) {
            return Err(invalid_runtime_state());
        }
        let value = aggregate_sum_as_f64(input)?;
        let weight = entry
            .get("weight")
            .and_then(Value::as_i64)
            .ok_or_else(invalid_runtime_state)?;
        if weight <= 0 {
            return Err(invalid_runtime_state());
        }
        total_weight = total_weight
            .checked_add(weight)
            .ok_or_else(invalid_runtime_state)?;
        // The sketch uses f64 weights; preserve exact source multiplicity at its boundary.
        if total_weight > (1_i64 << 53) {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "approx_quantile.weight_precision",
            });
        }
        weighted_values.push((value, weight));
    }
    weighted_values.sort_by(|left, right| left.0.total_cmp(&right.0).then(left.1.cmp(&right.1)));
    let mut digest = TDigest::new(APPROX_QUANTILE_MAX_SIZE);
    for chunk in weighted_values.chunks(APPROX_QUANTILE_CHUNK_SIZE) {
        // Match DataFusion’s weighted accumulator: merge the prior digest last.
        let points = chunk
            .iter()
            .map(|&(value, weight)| {
                TDigest::new_with_centroid(
                    APPROX_QUANTILE_MAX_SIZE,
                    Centroid::new(value, weight as f64),
                )
            })
            .collect::<Vec<_>>();
        digest = TDigest::merge_digests(points.iter().chain(std::iter::once(&digest)));
    }
    if digest.count() == 0.0 {
        return Ok(Value::Null);
    }
    JsonNumber::from_f64(digest.estimate_quantile(percentile))
        .map(Value::Number)
        .ok_or_else(invalid_runtime_state)
}

pub(crate) fn rebuild_approx_quantile(
    state: &mut Value,
    percentile: f64,
) -> Result<(), StandingProgramRuntimeError> {
    project_approx_quantile(state, percentile)?;
    let state = state.as_object_mut().ok_or_else(invalid_runtime_state)?;
    let values = state
        .get("values")
        .and_then(Value::as_array)
        .ok_or_else(invalid_runtime_state)?;
    let estimate = approx_quantile_estimate(values, percentile)?;
    state.insert("estimate".into(), estimate);
    Ok(())
}

pub(crate) fn project_approx_quantile(
    state: &Value,
    percentile: f64,
) -> Result<Value, StandingProgramRuntimeError> {
    // Projection is idempotent when HAVING reads an already-published scalar.
    if !state.is_object() {
        if state.is_null() {
            return Ok(Value::Null);
        }
        aggregate_sum_as_f64(state)?;
        return Ok(state.clone());
    }
    if state.get("algorithm").and_then(Value::as_str) != Some(APPROX_QUANTILE_ALGORITHM)
        || state.get("percentile").and_then(Value::as_f64) != Some(percentile)
        || state.get("values").and_then(Value::as_array).is_none()
    {
        return Err(invalid_runtime_state());
    }
    let estimate = state.get("estimate").ok_or_else(invalid_runtime_state)?;
    if !estimate.is_null() {
        aggregate_sum_as_f64(estimate)?;
    }
    Ok(estimate.clone())
}

pub(crate) fn validate_approx_quantile_checkpoint(
    state: &Value,
    percentile: f64,
) -> Result<(), StandingProgramRuntimeError> {
    if !state.is_object() {
        return Err(invalid_checkpoint());
    }
    let published = project_approx_quantile(state, percentile)?;
    let values = state
        .get("values")
        .and_then(Value::as_array)
        .ok_or_else(invalid_checkpoint)?;
    if approx_quantile_estimate(values, percentile)? != published {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "approx_quantile.checkpoint_estimate",
        });
    }
    Ok(())
}

pub(super) fn arg_max_order_column(
    catalog: &VelorixRelationCatalogV1,
    ordinal: usize,
) -> Result<&velorix_core::relation::RelationColumnV1, StandingProgramRuntimeError> {
    let column = catalog
        .relation_schema
        .columns
        .iter()
        .find(|column| column.ordinal as usize == ordinal)
        .ok_or_else(invalid_runtime_state)?;
    if column.column_id == catalog.relation_schema.weight_column_id
        || !matches!(
            column.physical_arrow_type,
            ArrowPhysicalTypeV1::Int64
                | ArrowPhysicalTypeV1::TimestampNanosecond { timezone: None }
        )
    {
        return Err(invalid_runtime_state());
    }
    Ok(column)
}

pub(super) fn arg_max_input(
    aggregate: &SupportedAggregateOutput,
    ordinal: usize,
    plan: &SupportedViewPlan,
    catalog: &VelorixRelationCatalogV1,
    record: &DeltaRecord,
) -> Result<Option<Value>, StandingProgramRuntimeError> {
    let value = aggregate_input_record_value(aggregate, &plan.sum_value_column_id, record);
    let column = arg_max_order_column(catalog, ordinal)?;
    let ordering = if column.column_id == plan.group_key_column_id {
        record
            .value
            .as_json()
            .get(&column.column_id)
            .unwrap_or(record.key.as_json())
    } else {
        record
            .value
            .as_json()
            .get(&column.column_id)
            .ok_or_else(invalid_runtime_state)?
    };
    if value.is_null() || ordering.is_null() {
        return Ok(None);
    }
    aggregate_sum_as_f64(value)?;
    let ordering = ordering.as_i64().ok_or_else(invalid_runtime_state)?;
    Ok(Some(
        serde_json::json!({"ordering": ordering, "value": value}),
    ))
}

pub(super) fn project_arg_max(values: &[Value]) -> Result<Value, StandingProgramRuntimeError> {
    let mut selected: Option<(i64, String, Value)> = None;
    for entry in values {
        let weight = entry
            .get("weight")
            .and_then(Value::as_i64)
            .ok_or_else(invalid_runtime_state)?;
        if weight <= 0 {
            return Err(invalid_runtime_state());
        }
        let candidate = entry.get("value").ok_or_else(invalid_runtime_state)?;
        let ordering = candidate
            .get("ordering")
            .and_then(Value::as_i64)
            .ok_or_else(invalid_runtime_state)?;
        let value = candidate.get("value").ok_or_else(invalid_runtime_state)?;
        aggregate_sum_as_f64(value)?;
        let tie_key = canonical_json(value);
        // Equal timestamps use a persisted value ordering, independent of arrival order.
        if selected
            .as_ref()
            .is_none_or(|(current_order, current_tie, _)| {
                (ordering, &tie_key) > (*current_order, current_tie)
            })
        {
            selected = Some((ordering, tie_key, value.clone()));
        }
    }
    Ok(selected.map(|(_, _, value)| value).unwrap_or(Value::Null))
}

#[derive(Clone, Debug)]
pub struct SingleKeySumCountRuntime {
    limits: RuntimeResourceLimits,
    identity: StandingProgramIdentity,
    catalog: VelorixRelationCatalogV1,
    input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedViewPlan,
    logical_plan: VelorixLogicalViewPlanV1,
    engine: KeyedAggregateKernel,
    published_output_map: BTreeMap<String, DeltaRecord>,
    filtered_aggregate_state_map: BTreeMap<String, DeltaRecord>,
    group_input_counts_map: BTreeMap<String, (DeltaKey, i64)>,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    applied_epochs: BTreeMap<String, LogicalEpoch>,
    estimated_checkpoint_bytes: usize,
    #[cfg(test)]
    fail_next_output_encoding: bool,
}

impl SingleKeySumCountRuntime {
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_logical_plan_and_limits(
        identity: StandingProgramIdentity,
        catalog: VelorixRelationCatalogV1,
        input_schema: RelationSchema,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedViewPlan,
        logical_plan: VelorixLogicalViewPlanV1,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        limits.validate()?;
        let mut runtime = Self::new_with_logical_plan(
            identity,
            catalog,
            input_schema,
            output_schema,
            view_sql,
            plan,
            logical_plan,
        )?;
        runtime.limits = limits;
        let initial_bytes = runtime
            .limits
            .measure_checkpoint_value(&runtime.checkpoint_data())?;
        runtime.estimated_checkpoint_bytes = initial_bytes;
        Ok(runtime)
    }

    pub fn new_with_plan(
        identity: StandingProgramIdentity,
        catalog: VelorixRelationCatalogV1,
        input_schema: RelationSchema,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedViewPlan,
        logical_plan: VelorixLogicalViewPlanV1,
    ) -> Result<Self, StandingProgramRuntimeError> {
        Self::new_with_logical_plan(
            identity,
            catalog,
            input_schema,
            output_schema,
            view_sql,
            plan,
            logical_plan,
        )
    }

    pub fn new_with_logical_plan(
        identity: StandingProgramIdentity,
        catalog: VelorixRelationCatalogV1,
        input_schema: RelationSchema,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedViewPlan,
        logical_plan: VelorixLogicalViewPlanV1,
    ) -> Result<Self, StandingProgramRuntimeError> {
        identity.validate()?;
        validate_builtin_runtime_identity(&identity)?;
        validate_view_sql_hash(&identity, view_sql.as_str())?;
        validate_logical_view_plan(&logical_plan).map_err(|_| {
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "logical_view_plan",
            }
        })?;
        validate_supported_schemas(&catalog, &input_schema, &output_schema, &plan)?;
        let compiled_plan =
            validate_supported_view_sql(view_sql.as_str(), &catalog).map_err(|_| {
                StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan",
                }
            })?;
        if compiled_plan != plan {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_view_plan",
            });
        }
        let compiled_logical_plan =
            lower_supported_view_sql_to_logical_plan(view_sql.as_str(), &catalog, &output_schema)
                .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "logical_view_plan",
            })?;
        if compiled_logical_plan != logical_plan {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "logical_view_plan",
            });
        }
        validate_plan_matches_catalog(&plan, &catalog)?;
        let value_mode = aggregate_value_mode_for_plan(&catalog, &plan)?;
        let track_extrema = plan_tracks_extrema(&plan);
        let filtered_aggregate_state = DeltaBatch::default();
        let published_output = publish_aggregate_state(&filtered_aggregate_state, &plan)?;
        let mut runtime = Self {
            limits: RuntimeResourceLimits::default(),
            identity,
            catalog,
            input_schema,
            output_schema,
            view_sql,
            plan,
            logical_plan,
            engine: KeyedAggregateKernel::with_aggregate_value_mode_and_extrema(
                value_mode,
                track_extrema,
            ),
            published_output_map: delta_batch_to_keyed_map(&published_output)?,
            filtered_aggregate_state_map: BTreeMap::new(),
            group_input_counts_map: BTreeMap::new(),
            input_frontiers: Vec::new(),
            input_event_time_frontiers: Vec::new(),
            applied_epochs: BTreeMap::new(),
            estimated_checkpoint_bytes: 0,
            #[cfg(test)]
            fail_next_output_encoding: false,
        };
        if let Ok(initial_bytes) = runtime
            .limits
            .measure_checkpoint_value(&runtime.checkpoint_data())
        {
            runtime.estimated_checkpoint_bytes = initial_bytes;
        }
        Ok(runtime)
    }

    fn published_output_batch(&self) -> DeltaBatch {
        DeltaBatch::from_records(self.published_output_map.values().cloned())
    }

    fn output_schema_fingerprint(&self) -> String {
        self.output_schema.schema_fingerprint.clone()
    }

    fn materialized_batch(&self) -> Result<RecordBatch, StandingProgramRuntimeError> {
        materialized_presorted_delta_refs_to_record_batch(
            &self.output_schema,
            self.published_output_map.values(),
            Some(&supported_view_plan_aggregate_outputs(&self.plan)),
        )
    }

    fn check_fail_next_output_encoding(&mut self) -> Result<(), StandingProgramRuntimeError> {
        #[cfg(test)]
        if std::mem::replace(&mut self.fail_next_output_encoding, false) {
            return Err(invalid_runtime_state());
        }
        Ok(())
    }

    fn encode_output_batch(
        &mut self,
        output: &DeltaBatch,
        aggregate_outputs: &[SupportedAggregateOutput],
    ) -> Result<RecordBatch, StandingProgramRuntimeError> {
        self.check_fail_next_output_encoding()?;
        materialized_delta_to_record_batch(&self.output_schema, output, Some(aggregate_outputs))
    }

    #[cfg(test)]
    fn arm_fail_next_output_encoding(&mut self) {
        self.fail_next_output_encoding = true;
    }

    fn materialized_page_batch(
        &self,
        page: SnapshotPageRequest,
    ) -> Result<(RecordBatch, Option<String>), StandingProgramRuntimeError> {
        super::output::keyed_read_page(
            &self.logical_plan,
            &self.output_schema,
            self.engine.logical_epoch(),
            page,
            |page| {
                let published_output = self.published_output_batch();
                materialized_delta_page_batch(
                    &self.output_schema,
                    &published_output,
                    self.engine.logical_epoch(),
                    page,
                    Some(&supported_view_plan_aggregate_outputs(&self.plan)),
                )
            },
        )
    }

    fn checkpoint_payload(
        &self,
    ) -> Result<velorix_core::arrow_state::ArrowState, StandingProgramRuntimeError> {
        self.limits.checkpoint_arrow(&self.checkpoint_data())
    }

    fn filtered_aggregate_state_batch(&self) -> DeltaBatch {
        DeltaBatch::from_records(self.filtered_aggregate_state_map.values().cloned())
    }

    fn group_input_counts_batch(&self) -> DeltaBatch {
        DeltaBatch::from_records(self.group_input_counts_map.values().map(|(key, count)| {
            let mut value = Map::new();
            value.insert("count".into(), Value::Number(JsonNumber::from(*count)));
            DeltaRecord::new(key.clone(), DeltaValue::from_json(Value::Object(value)), 1)
        }))
    }

    fn checkpoint_data(&self) -> GenericCheckpointPayload {
        GenericCheckpointPayload {
            schema_version: CHECKPOINT_PAYLOAD_SCHEMA_VERSION,
            runtime_kind: SINGLE_KEY_SUM_COUNT_RUNTIME_KIND.to_string(),
            catalog: self.catalog.clone(),
            input_schema: self.input_schema.clone(),
            output_schema: self.output_schema.clone(),
            view_sql: self.view_sql.clone(),
            plan: self.plan.clone(),
            logical_plan: self.logical_plan.clone(),
            input_frontiers: self.input_frontiers.clone(),
            input_event_time_frontiers: self.input_event_time_frontiers.clone(),
            engine: self.engine.checkpoint_state().to_payload(),
            published_output: self.published_output_batch(),
            filtered_aggregate_state: self.filtered_aggregate_state_batch(),
            group_input_counts: single_key_plan_uses_runtime_aggregate_state(
                &self.plan,
                &self.catalog,
            )
            .then(|| self.group_input_counts_batch()),
            applied_epochs: self
                .applied_epochs
                .iter()
                .map(|(idempotency_key, logical_epoch)| GenericAppliedEpoch {
                    idempotency_key: idempotency_key.clone(),
                    logical_epoch: *logical_epoch,
                })
                .collect(),
        }
    }

    fn json_value_byte_len(v: &Value) -> usize {
        match v {
            Value::Null => 4,
            Value::Bool(b) => {
                if *b {
                    4
                } else {
                    5
                }
            }
            Value::Number(_) => 16,
            Value::String(s) => s.len() + 2,
            Value::Array(items) => {
                items.iter().map(Self::json_value_byte_len).sum::<usize>() + items.len() + 2
            }
            Value::Object(map) => {
                map.iter()
                    .map(|(k, val)| k.len() + 4 + Self::json_value_byte_len(val))
                    .sum::<usize>()
                    + 2
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn validate_candidate_checkpoint(
        &self,
        prepared: &PreparedKeyedAggregateEpoch,
        epoch: LogicalEpoch,
        output_records: Vec<&DeltaRecord>,
        filtered: &DeltaBatch,
        groups: &DeltaBatch,
        frontiers: &[RelationFrontier],
        event_frontiers: &[InputEventTimeFrontier],
        key: &str,
    ) -> Result<usize, StandingProgramRuntimeError> {
        #[derive(Serialize)]
        struct DeltaBatchRef<'r> {
            records: Vec<&'r DeltaRecord>,
        }
        #[derive(Serialize)]
        struct GenericCheckpointPayloadRef<'r> {
            schema_version: u32,
            runtime_kind: &'r str,
            catalog: &'r VelorixRelationCatalogV1,
            input_schema: &'r RelationSchema,
            output_schema: &'r RelationSchema,
            view_sql: &'r str,
            plan: &'r SupportedViewPlan,
            logical_plan: &'r VelorixLogicalViewPlanV1,
            input_frontiers: &'r [RelationFrontier],
            input_event_time_frontiers: &'r [InputEventTimeFrontier],
            engine: &'r velorix_core::engine::EngineCheckpointPayload,
            published_output: DeltaBatchRef<'r>,
            filtered_aggregate_state: &'r DeltaBatch,
            group_input_counts: Option<&'r DeltaBatch>,
            applied_epochs: Vec<GenericAppliedEpoch>,
        }
        let state = apply_published_output_delta(
            &self.engine.materialized_state(),
            prepared.output_changes(),
        )?;
        let engine = velorix_core::engine::EngineCheckpoint::new(epoch, state).to_payload();
        let mut applied = self.applied_epochs.clone();
        applied.insert(key.to_owned(), epoch);
        retain_recent_applied_epochs(&mut applied);
        let applied_epochs = applied
            .into_iter()
            .map(|(idempotency_key, logical_epoch)| GenericAppliedEpoch {
                idempotency_key,
                logical_epoch,
            })
            .collect();
        let group_input_counts =
            single_key_plan_uses_runtime_aggregate_state(&self.plan, &self.catalog)
                .then_some(groups);
        let payload = GenericCheckpointPayloadRef {
            schema_version: CHECKPOINT_PAYLOAD_SCHEMA_VERSION,
            runtime_kind: SINGLE_KEY_SUM_COUNT_RUNTIME_KIND,
            catalog: &self.catalog,
            input_schema: &self.input_schema,
            output_schema: &self.output_schema,
            view_sql: &self.view_sql,
            plan: &self.plan,
            logical_plan: &self.logical_plan,
            input_frontiers: frontiers,
            input_event_time_frontiers: event_frontiers,
            engine: &engine,
            published_output: DeltaBatchRef {
                records: output_records,
            },
            filtered_aggregate_state: filtered,
            group_input_counts,
            applied_epochs,
        };
        self.limits.measure_checkpoint_value(&payload)
    }

    fn restore_payload(
        checkpoint: &RuntimeCheckpoint,
        limits: RuntimeResourceLimits,
    ) -> Result<GenericCheckpointPayload, StandingProgramRuntimeError> {
        let Some(state_payload) = &checkpoint.state_payload else {
            return Err(invalid_checkpoint());
        };
        limits.validate_checkpoint(&state_payload.payload)?;
        if state_payload.codec_identity != checkpoint.checkpoint_codec_identity {
            return Err(StandingProgramRuntimeError::CheckpointCodecMismatch {
                expected: checkpoint.checkpoint_codec_identity.clone(),
                actual: state_payload.codec_identity.clone(),
            });
        }
        let payload: GenericCheckpointPayload =
            velorix_core::arrow_state::from_state(&state_payload.payload)
                .map_err(|_| invalid_checkpoint())?;
        if payload.schema_version != CHECKPOINT_PAYLOAD_SCHEMA_VERSION {
            return Err(invalid_checkpoint());
        }
        validate_supported_schemas(
            &payload.catalog,
            &payload.input_schema,
            &payload.output_schema,
            &payload.plan,
        )?;
        Ok(payload)
    }
}

impl StandingProgramRuntime for SingleKeySumCountRuntime {
    fn program_identity(&self) -> &StandingProgramIdentity {
        &self.identity
    }

    fn input_schemas(&self) -> Vec<RelationSchema> {
        vec![self.input_schema.clone()]
    }

    fn output_schemas(&self) -> Vec<RelationSchema> {
        vec![self.output_schema.clone()]
    }

    fn logical_epoch(&self) -> LogicalEpoch {
        self.engine.logical_epoch()
    }

    fn apply_changes(
        &mut self,
        logical_epoch: LogicalEpoch,
        idempotency_key: EpochIdempotencyKey,
        input_changes: Vec<RelationInputBatch>,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        let idempotency_key_text = idempotency_key.as_str().to_string();
        if let Some(applied_epoch) = self.applied_epochs.get(&idempotency_key_text) {
            if *applied_epoch == logical_epoch {
                return Ok(EpochCommit {
                    logical_epoch,
                    idempotency_key,
                    input_frontiers: self.input_frontiers.clone(),
                    input_event_time_frontiers: self.input_event_time_frontiers.clone(),
                    output_deltas: Vec::new(),
                    output_batches: vec![ViewOutputBatch {
                        view_id: self.identity.view_ids[0].clone(),
                        schema_fingerprint: self.output_schema_fingerprint(),
                        batches: vec![self.materialized_batch()?],
                    }],
                });
            }
            return Err(StandingProgramRuntimeError::IdempotencyKeyConflict {
                idempotency_key: idempotency_key_text,
                first_epoch: *applied_epoch,
                attempted_epoch: logical_epoch,
            });
        }
        if single_key_plan_uses_runtime_aggregate_state(&self.plan, &self.catalog) {
            let mut combined = DeltaBatch::default();
            let mut combined_group_inputs = DeltaBatch::default();
            let mut input_frontiers = self.input_frontiers.clone();
            let mut input_event_time_frontiers = self.input_event_time_frontiers.clone();
            for input in input_changes {
                validate_input_matches_schema(
                    &input,
                    &self.input_schema,
                    "generic_input_relation",
                )?;
                let delta = aggregate_group_input_delta_batch(&self.catalog, &self.plan, &input)?;
                let delta = filter_delta_batch_for_plan(&delta, &self.plan, &self.catalog)?;
                // Count rows surviving the view-level WHERE, but before each
                // aggregate's FILTER clause, so group liveness matches SQL
                // grouping semantics rather than one aggregate's inputs.
                let group_delta =
                    rekey_delta_batch_for_aggregate_group(&delta, &self.catalog, &self.plan)?;
                combined_group_inputs = combined_group_inputs.combine(&group_delta);
                let delta = group_delta;
                combined = combined.combine(&delta);
                advance_input_frontier(&mut input_frontiers, &input)?;
                advance_input_event_time_frontier(&mut input_event_time_frontiers, &input)?;
            }
            let mut touched_keys = BTreeSet::<String>::new();
            let mut input_deltas = BTreeMap::<String, (DeltaKey, i64)>::new();
            for record in combined_group_inputs.records() {
                let key = sql_equality_key(record.key.as_json());
                touched_keys.insert(key.clone());
                let entry = input_deltas
                    .entry(key)
                    .or_insert_with(|| (record.key.clone(), 0));
                entry.1 = entry
                    .1
                    .checked_add(record.weight)
                    .ok_or_else(invalid_runtime_state)?;
            }
            for record in combined.records() {
                touched_keys.insert(sql_equality_key(record.key.as_json()));
            }
            let mut group_counts_before =
                Vec::<(String, Option<(DeltaKey, i64)>)>::with_capacity(input_deltas.len());
            for (key, (record_key, delta)) in input_deltas {
                let before = self.group_input_counts_map.get(&key).cloned();
                let next = before
                    .as_ref()
                    .map_or(0, |(_, count)| *count)
                    .checked_add(delta)
                    .ok_or_else(|| {
                        for (rk, prev) in group_counts_before.drain(..) {
                            match prev {
                                Some(v) => {
                                    self.group_input_counts_map.insert(rk, v);
                                }
                                None => {
                                    self.group_input_counts_map.remove(&rk);
                                }
                            }
                        }
                        invalid_runtime_state()
                    })?;
                if next < 0 {
                    for (rk, prev) in group_counts_before {
                        match prev {
                            Some(v) => {
                                self.group_input_counts_map.insert(rk, v);
                            }
                            None => {
                                self.group_input_counts_map.remove(&rk);
                            }
                        }
                    }
                    return Err(invalid_runtime_state());
                }
                group_counts_before.push((key.clone(), before));
                if next == 0 {
                    self.group_input_counts_map.remove(&key);
                } else {
                    self.group_input_counts_map.insert(key, (record_key, next));
                }
            }
            let rollback_group_counts =
                |map: &mut BTreeMap<String, (DeltaKey, i64)>,
                 before: Vec<(String, Option<(DeltaKey, i64)>)>| {
                    for (rk, prev) in before {
                        match prev {
                            Some(v) => {
                                map.insert(rk, v);
                            }
                            None => {
                                map.remove(&rk);
                            }
                        }
                    }
                };
            let (mut agg_before, _) = match apply_filtered_single_key_aggregate_delta_incremental(
                &mut self.filtered_aggregate_state_map,
                &combined,
                &self.plan,
                &self.catalog,
            ) {
                Ok(res) => res,
                Err(err) => {
                    rollback_group_counts(&mut self.group_input_counts_map, group_counts_before);
                    return Err(err);
                }
            };
            let aggregate_outputs = supported_view_plan_aggregate_outputs(&self.plan);
            let mut agg_before_map: BTreeMap<String, Option<DeltaRecord>> =
                agg_before.drain(..).collect();
            let mut sync_err = None;
            for key in &touched_keys {
                let count = self.group_input_counts_map.get(key).map_or(0, |(_, c)| *c);
                let live_entry = self.filtered_aggregate_state_map.get(key);
                if count == 0 {
                    if live_entry.is_some() {
                        agg_before_map
                            .entry(key.clone())
                            .or_insert_with(|| live_entry.cloned());
                        self.filtered_aggregate_state_map.remove(key);
                    }
                } else {
                    if live_entry.is_none() {
                        if let Some((group_key, _)) = self.group_input_counts_map.get(key) {
                            let zero_probe = DeltaRecord::new(
                                group_key.clone(),
                                DeltaValue::from_json(Value::Null),
                                1,
                            );
                            let zero = zeroed_filtered_aggregate_record(
                                &zero_probe,
                                &aggregate_outputs,
                                true,
                            );
                            agg_before_map.entry(key.clone()).or_insert(None);
                            self.filtered_aggregate_state_map.insert(key.clone(), zero);
                        }
                    }
                    if let Some(row) = self.filtered_aggregate_state_map.get(key).cloned() {
                        if let Some(mut value) = row.value.as_json().as_object().cloned() {
                            if let Err(err) = ensure_single_key_integer_avg_states(
                                &mut value,
                                &aggregate_outputs,
                                self.plan.sum_value_column_id.as_str(),
                                &self.catalog,
                            ) {
                                sync_err = Some(err);
                                break;
                            }
                            let next_val = Value::Object(value);
                            if &next_val != row.value.as_json() {
                                agg_before_map
                                    .entry(key.clone())
                                    .or_insert_with(|| Some(row.clone()));
                                self.filtered_aggregate_state_map.insert(
                                    key.clone(),
                                    DeltaRecord::new(
                                        row.key,
                                        DeltaValue::from_json(next_val),
                                        row.weight,
                                    ),
                                );
                            }
                        } else {
                            sync_err = Some(invalid_runtime_state());
                            break;
                        }
                    }
                }
            }
            let agg_before_vec: Vec<(String, Option<DeltaRecord>)> =
                agg_before_map.into_iter().collect();
            if let Some(err) = sync_err {
                rollback_keyed_map(&mut self.filtered_aggregate_state_map, agg_before_vec);
                rollback_group_counts(&mut self.group_input_counts_map, group_counts_before);
                return Err(err);
            }
            let prepared_epoch = match self
                .engine
                .prepare_epoch(logical_epoch, &DeltaBatch::default())
            {
                Ok(p) => p,
                Err(_) => {
                    rollback_keyed_map(&mut self.filtered_aggregate_state_map, agg_before_vec);
                    rollback_group_counts(&mut self.group_input_counts_map, group_counts_before);
                    return Err(invalid_runtime_state());
                }
            };
            let (output_delta, output_batch, touched_output_before) = if self.plan.top_k.is_none()
                && !supported_view_plan_is_singleton(&self.plan)
            {
                let mut delta_records = Vec::with_capacity(touched_keys.len() * 2);
                let mut out_before = Vec::with_capacity(touched_keys.len());
                let res = (|| -> Result<(), StandingProgramRuntimeError> {
                    for key in &touched_keys {
                        let prev_out = self.published_output_map.get(key).cloned();
                        let next_out = match self.filtered_aggregate_state_map.get(key) {
                            None => None,
                            Some(raw_row) => {
                                let pub_b = publish_aggregate_state(
                                    &DeltaBatch::from_records([raw_row.clone()]),
                                    &self.plan,
                                )?;
                                let proj_b =
                                    project_aggregate_delta_outputs(pub_b, &aggregate_outputs)?;
                                let filt_b = filter_output_delta_for_having(
                                    &proj_b,
                                    self.plan.having.as_ref(),
                                    self.plan.having_expr.as_ref(),
                                    &self.output_schema,
                                    Some(&aggregate_outputs),
                                )?;
                                filt_b.records().first().cloned()
                            }
                        };
                        if prev_out == next_out {
                            continue;
                        }
                        if let Some(ref p) = prev_out {
                            delta_records.push(p.inverse().map_err(|_| invalid_runtime_state())?);
                        }
                        if let Some(ref n) = next_out {
                            delta_records.push(n.clone());
                        }
                        out_before.push((key.clone(), prev_out));
                        match next_out {
                            Some(n) => {
                                self.published_output_map.insert(key.clone(), n);
                            }
                            None => {
                                self.published_output_map.remove(key);
                            }
                        }
                    }
                    Ok(())
                })();
                if let Err(err) = res {
                    rollback_keyed_map(&mut self.published_output_map, out_before);
                    rollback_keyed_map(&mut self.filtered_aggregate_state_map, agg_before_vec);
                    rollback_group_counts(&mut self.group_input_counts_map, group_counts_before);
                    return Err(err);
                }
                let batch = match self.check_fail_next_output_encoding().and_then(|()| {
                    materialized_presorted_delta_refs_to_record_batch(
                        &self.output_schema,
                        self.published_output_map.values(),
                        Some(&aggregate_outputs),
                    )
                }) {
                    Ok(b) => b,
                    Err(err) => {
                        rollback_keyed_map(&mut self.published_output_map, out_before);
                        rollback_keyed_map(&mut self.filtered_aggregate_state_map, agg_before_vec);
                        rollback_group_counts(
                            &mut self.group_input_counts_map,
                            group_counts_before,
                        );
                        return Err(err);
                    }
                };
                (DeltaBatch::from_records(delta_records), batch, out_before)
            } else {
                let next_state = self.filtered_aggregate_state_batch();
                let published_state = publish_aggregate_state(&next_state, &self.plan)?;
                let published_state =
                    project_aggregate_delta_outputs(published_state, &aggregate_outputs)?;
                let visible_output = filter_output_delta_for_having(
                    &published_state,
                    self.plan.having.as_ref(),
                    self.plan.having_expr.as_ref(),
                    &self.output_schema,
                    Some(&aggregate_outputs),
                )?;
                let visible_output = apply_top_k_to_published_output(
                    visible_output,
                    self.plan.top_k.as_ref(),
                    &aggregate_outputs,
                    &self.output_schema,
                )?;
                let output_delta = self
                    .published_output_batch()
                    .diff(&visible_output)
                    .map_err(|_| invalid_runtime_state())?;
                let batch = self.encode_output_batch(&visible_output, &aggregate_outputs)?;
                let out_before: Vec<(String, Option<DeltaRecord>)> =
                    std::mem::take(&mut self.published_output_map)
                        .into_iter()
                        .map(|(k, v)| (k, Some(v)))
                        .collect();
                self.published_output_map = delta_batch_to_keyed_map(&visible_output)?;
                (output_delta, batch, out_before)
            };
            let output_batches = vec![ViewOutputBatch {
                view_id: self.identity.view_ids[0].clone(),
                schema_fingerprint: self.output_schema_fingerprint(),
                batches: vec![output_batch],
            }];
            let delta_row_bytes: usize = output_delta
                .records()
                .iter()
                .chain(combined.records().iter())
                .chain(combined_group_inputs.records().iter())
                .map(|r| {
                    Self::json_value_byte_len(r.key.as_json())
                        + Self::json_value_byte_len(r.value.as_json())
                        + 32
                })
                .sum();
            let mut candidate_bytes = self
                .estimated_checkpoint_bytes
                .saturating_add(delta_row_bytes.saturating_mul(2));
            let needs_exact_check = self.limits.max_checkpoint_bytes <= 1_048_576
                || candidate_bytes.saturating_mul(4)
                    >= self.limits.max_checkpoint_bytes.saturating_mul(3);
            if needs_exact_check {
                let next_state = self.filtered_aggregate_state_batch();
                let next_group_input_counts = self.group_input_counts_batch();
                match self.validate_candidate_checkpoint(
                    &prepared_epoch,
                    logical_epoch,
                    self.published_output_map.values().collect(),
                    &next_state,
                    &next_group_input_counts,
                    &input_frontiers,
                    &input_event_time_frontiers,
                    &idempotency_key_text,
                ) {
                    Ok(exact_bytes) => {
                        candidate_bytes = exact_bytes;
                    }
                    Err(err) => {
                        rollback_keyed_map(&mut self.published_output_map, touched_output_before);
                        rollback_keyed_map(&mut self.filtered_aggregate_state_map, agg_before_vec);
                        rollback_group_counts(
                            &mut self.group_input_counts_map,
                            group_counts_before,
                        );
                        return Err(err);
                    }
                }
            }
            self.estimated_checkpoint_bytes = candidate_bytes;
            self.engine
                .commit_prepared_epoch(prepared_epoch)
                .map_err(|_| invalid_runtime_state())?;
            self.input_frontiers = input_frontiers.clone();
            self.input_event_time_frontiers = input_event_time_frontiers.clone();
            self.applied_epochs
                .insert(idempotency_key_text, logical_epoch);
            retain_recent_applied_epochs(&mut self.applied_epochs);

            return Ok(EpochCommit {
                logical_epoch,
                idempotency_key,
                input_frontiers,
                input_event_time_frontiers,
                output_deltas: vec![ViewOutputDelta {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema_fingerprint(),
                    delta: output_delta,
                }],
                output_batches,
            });
        }
        if logical_epoch <= self.engine.logical_epoch() {
            return Err(StandingProgramRuntimeError::NonMonotonicLogicalEpoch {
                current: self.engine.logical_epoch(),
                attempted: logical_epoch,
            });
        }
        let mut combined = DeltaBatch::default();
        let mut input_frontiers = self.input_frontiers.clone();
        let mut input_event_time_frontiers = self.input_event_time_frontiers.clone();
        for input in &input_changes {
            validate_input_matches_schema(input, &self.input_schema, "generic_input_relation")?;
            advance_input_frontier(&mut input_frontiers, input)?;
            advance_input_event_time_frontier(&mut input_event_time_frontiers, input)?;
        }
        for input in input_changes {
            let delta = single_key_input_delta_batch(&self.catalog, &self.plan, &input)?;
            let delta = filter_delta_batch_for_plan(&delta, &self.plan, &self.catalog)?;
            combined = combined.combine(&delta);
        }
        let prepared_epoch = self
            .engine
            .prepare_epoch(logical_epoch, &combined)
            .map_err(|_| invalid_runtime_state())?;
        let aggregate_outputs = supported_view_plan_aggregate_outputs(&self.plan);
        let output_delta = filter_output_delta_for_having(
            prepared_epoch.output_changes(),
            self.plan.having.as_ref(),
            self.plan.having_expr.as_ref(),
            &self.output_schema,
            Some(&aggregate_outputs),
        )?;
        let output_delta = project_aggregate_delta_outputs(output_delta, &aggregate_outputs)?;
        if self.plan.top_k.is_some() {
            let full_state = apply_published_output_delta(
                &self.engine.materialized_state(),
                prepared_epoch.output_changes(),
            )?;
            let full_output = filter_output_delta_for_having(
                &full_state,
                self.plan.having.as_ref(),
                self.plan.having_expr.as_ref(),
                &self.output_schema,
                Some(&aggregate_outputs),
            )?;
            let full_output = project_aggregate_delta_outputs(full_output, &aggregate_outputs)?;
            let staged_output = apply_top_k_to_published_output(
                full_output,
                self.plan.top_k.as_ref(),
                &aggregate_outputs,
                &self.output_schema,
            )?;
            let output_delta = self
                .published_output_batch()
                .diff(&staged_output)
                .map_err(|_| invalid_runtime_state())?;
            let output_batches = vec![ViewOutputBatch {
                view_id: self.identity.view_ids[0].clone(),
                schema_fingerprint: self.output_schema_fingerprint(),
                batches: vec![self.encode_output_batch(&staged_output, &aggregate_outputs)?],
            }];
            let exact_bytes = self.validate_candidate_checkpoint(
                &prepared_epoch,
                logical_epoch,
                staged_output.records().iter().collect(),
                &self.filtered_aggregate_state_batch(),
                &self.group_input_counts_batch(),
                &input_frontiers,
                &input_event_time_frontiers,
                &idempotency_key_text,
            )?;
            self.estimated_checkpoint_bytes = exact_bytes;
            self.engine
                .commit_prepared_epoch(prepared_epoch)
                .map_err(|_| invalid_runtime_state())?;
            self.published_output_map = delta_batch_to_keyed_map(&staged_output)?;
            self.input_frontiers = input_frontiers.clone();
            self.input_event_time_frontiers = input_event_time_frontiers.clone();
            self.applied_epochs
                .insert(idempotency_key_text, logical_epoch);
            retain_recent_applied_epochs(&mut self.applied_epochs);
            Ok(EpochCommit {
                logical_epoch,
                idempotency_key,
                input_frontiers,
                input_event_time_frontiers,
                output_deltas: vec![ViewOutputDelta {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema_fingerprint(),
                    delta: output_delta,
                }],
                output_batches,
            })
        } else {
            let touched_output_before =
                apply_delta_to_keyed_map(&mut self.published_output_map, &output_delta)?;
            let batch = match self.check_fail_next_output_encoding().and_then(|()| {
                materialized_presorted_delta_refs_to_record_batch(
                    &self.output_schema,
                    self.published_output_map.values(),
                    Some(&aggregate_outputs),
                )
            }) {
                Ok(batch) => batch,
                Err(err) => {
                    rollback_keyed_map(&mut self.published_output_map, touched_output_before);
                    return Err(err);
                }
            };
            let output_batches = vec![ViewOutputBatch {
                view_id: self.identity.view_ids[0].clone(),
                schema_fingerprint: self.output_schema_fingerprint(),
                batches: vec![batch],
            }];
            let delta_row_bytes: usize = output_delta
                .records()
                .iter()
                .map(|r| {
                    Self::json_value_byte_len(r.key.as_json())
                        + Self::json_value_byte_len(r.value.as_json())
                        + 32
                })
                .sum();
            let mut candidate_bytes = self
                .estimated_checkpoint_bytes
                .saturating_add(delta_row_bytes.saturating_mul(2));
            let needs_exact_check = self.limits.max_checkpoint_bytes <= 1_048_576
                || candidate_bytes.saturating_mul(4)
                    >= self.limits.max_checkpoint_bytes.saturating_mul(3);
            if needs_exact_check {
                match self.validate_candidate_checkpoint(
                    &prepared_epoch,
                    logical_epoch,
                    self.published_output_map.values().collect(),
                    &self.filtered_aggregate_state_batch(),
                    &self.group_input_counts_batch(),
                    &input_frontiers,
                    &input_event_time_frontiers,
                    &idempotency_key_text,
                ) {
                    Ok(exact_bytes) => {
                        candidate_bytes = exact_bytes;
                    }
                    Err(err) => {
                        rollback_keyed_map(&mut self.published_output_map, touched_output_before);
                        return Err(err);
                    }
                }
            }
            self.estimated_checkpoint_bytes = candidate_bytes;
            self.engine
                .commit_prepared_epoch(prepared_epoch)
                .map_err(|_| invalid_runtime_state())?;
            self.input_frontiers = input_frontiers.clone();
            self.input_event_time_frontiers = input_event_time_frontiers.clone();
            self.applied_epochs
                .insert(idempotency_key_text, logical_epoch);
            retain_recent_applied_epochs(&mut self.applied_epochs);
            Ok(EpochCommit {
                logical_epoch,
                idempotency_key,
                input_frontiers,
                input_event_time_frontiers,
                output_deltas: vec![ViewOutputDelta {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema_fingerprint(),
                    delta: output_delta,
                }],
                output_batches,
            })
        }
    }

    fn materialized_view_page(
        &self,
        view: ScopedViewId,
        page: SnapshotPageRequest,
    ) -> Result<MaterializedViewPage, StandingProgramRuntimeError> {
        if view.tenant_id != self.identity.tenant_id
            || view.program_id != self.identity.program_id
            || !self
                .identity
                .view_ids
                .iter()
                .any(|view_id| view_id == &view.view_id)
        {
            return Err(StandingProgramRuntimeError::UnknownView {
                view_id: view.view_id,
            });
        }

        let (batch, next_page_token) = self.materialized_page_batch(page)?;
        Ok(MaterializedViewPage {
            view,
            logical_epoch: self.engine.logical_epoch(),
            schema_fingerprint: self.output_schema_fingerprint(),
            batches: vec![batch],
            next_page_token,
        })
    }

    fn checkpoint(&self) -> Result<RuntimeCheckpoint, StandingProgramRuntimeError> {
        let payload = self.checkpoint_payload()?;
        let content_hash = stable_bytes_hash(payload.as_bytes());
        Ok(RuntimeCheckpoint {
            identity: self.identity.clone(),
            logical_epoch: self.engine.logical_epoch(),
            input_frontiers: self.input_frontiers.clone(),
            input_event_time_frontiers: self.input_event_time_frontiers.clone(),
            output_frontiers: self
                .identity
                .view_ids
                .iter()
                .map(|view_id| ViewFrontier {
                    view_id: view_id.clone(),
                    committed_epoch: self.engine.logical_epoch(),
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
        include_live_output: bool,
    ) -> Result<
        Option<velorix_core::standing_program::DeltaCheckpointHeader>,
        StandingProgramRuntimeError,
    > {
        let epoch = self.engine.logical_epoch();
        let checkpoint = RuntimeCheckpoint {
            identity: self.identity.clone(),
            logical_epoch: epoch,
            input_frontiers: self.input_frontiers.clone(),
            input_event_time_frontiers: self.input_event_time_frontiers.clone(),
            output_frontiers: self
                .identity
                .view_ids
                .iter()
                .map(|view_id| ViewFrontier {
                    view_id: view_id.clone(),
                    committed_epoch: epoch,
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
                runtime_kind: SINGLE_KEY_SUM_COUNT_RUNTIME_KIND.to_string(),
                output_schema: self.output_schema.clone(),
                live_bag_output: include_live_output.then(|| self.published_output_batch()),
                live_keyed_output: None,
                keyed_plan_json: None,
            },
        ))
    }

    fn restore(checkpoint: RuntimeCheckpoint) -> Result<Self, StandingProgramRuntimeError> {
        Self::restore_with_limits(checkpoint, RuntimeResourceLimits::default())
    }
}

impl SingleKeySumCountRuntime {
    pub fn restore_with_limits(
        checkpoint: RuntimeCheckpoint,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        limits.validate()?;
        validate_nonconstant_checkpoint_identity(&checkpoint)?;
        let payload = Self::restore_payload(&checkpoint, limits)?;
        validate_checkpoint_frontiers(&checkpoint, &payload)?;
        let engine_checkpoint = payload.engine.into_checkpoint();
        if engine_checkpoint.logical_epoch() != checkpoint.logical_epoch {
            return Err(invalid_checkpoint());
        }
        if payload.input_frontiers != checkpoint.input_frontiers {
            return Err(invalid_checkpoint());
        }
        if payload.input_event_time_frontiers != checkpoint.input_event_time_frontiers {
            return Err(invalid_checkpoint());
        }
        validate_input_event_time_frontiers_for_catalogs(
            &checkpoint,
            std::slice::from_ref(&payload.catalog),
        )?;
        let view_sql = payload.view_sql;
        validate_view_sql_hash(&checkpoint.identity, view_sql.as_str())?;
        let plan = payload.plan;
        let compiled = validate_supported_view_sql(view_sql.as_str(), &payload.catalog)
            .map_err(|_| invalid_checkpoint())?;
        if compiled != plan {
            return Err(invalid_checkpoint());
        }
        validate_plan_matches_catalog(&plan, &payload.catalog)?;
        let group_input_counts =
            if single_key_plan_uses_runtime_aggregate_state(&plan, &payload.catalog) {
                payload
                    .group_input_counts
                    .ok_or_else(legacy_single_key_checkpoint_requires_replay)?
            } else {
                DeltaBatch::default()
            };
        let value_mode = aggregate_value_mode_for_plan(&payload.catalog, &plan)?;
        let track_extrema = plan_tracks_extrema(&plan);
        let logical_plan = payload.logical_plan;
        validate_logical_view_plan(&logical_plan).map_err(|_| invalid_checkpoint())?;
        let compiled_logical_plan = lower_supported_view_sql_to_logical_plan(
            view_sql.as_str(),
            &payload.catalog,
            &payload.output_schema,
        )
        .map_err(|_| invalid_checkpoint())?;
        if compiled_logical_plan != logical_plan {
            return Err(invalid_checkpoint());
        }
        let engine = KeyedAggregateKernel::from_checkpoint_with_aggregate_value_mode_and_extrema(
            engine_checkpoint,
            value_mode,
            track_extrema,
        )
        .map_err(|_| invalid_checkpoint())?;
        let published_output = payload.published_output;
        let filtered_aggregate_state =
            if single_key_plan_uses_runtime_aggregate_state(&plan, &payload.catalog)
                && !supported_view_plan_is_singleton(&plan)
                && payload.filtered_aggregate_state.records().is_empty()
            {
                published_output.clone()
            } else {
                payload.filtered_aggregate_state
            };
        validate_published_output(&published_output)?;
        validate_published_output(&filtered_aggregate_state)?;
        if single_key_plan_uses_runtime_aggregate_state(&plan, &payload.catalog) {
            super::validate_single_key_filtered_avg_checkpoint(
                &filtered_aggregate_state,
                &plan,
                &payload.catalog,
                &supported_view_plan_aggregate_outputs(&plan),
            )?;
            validate_group_input_count_state(
                &group_input_counts,
                &filtered_aggregate_state,
                &plan,
                &payload.catalog,
            )?;
        }
        let mut applied_epochs = payload
            .applied_epochs
            .into_iter()
            .map(|entry| (entry.idempotency_key, entry.logical_epoch))
            .collect();
        retain_recent_applied_epochs(&mut applied_epochs);
        Ok(Self {
            limits,
            identity: checkpoint.identity,
            catalog: payload.catalog,
            input_schema: payload.input_schema,
            output_schema: payload.output_schema,
            view_sql,
            plan,
            logical_plan,
            engine,
            published_output_map: delta_batch_to_keyed_map(&published_output)?,
            filtered_aggregate_state_map: filtered_aggregate_state
                .net_rows()
                .map_err(|_| invalid_checkpoint())?
                .into_iter()
                .map(|r| (sql_equality_key(r.key.as_json()), r))
                .collect(),
            group_input_counts_map: group_input_counts
                .net_rows()
                .map_err(|_| invalid_checkpoint())?
                .into_iter()
                .map(|r| {
                    let count = r
                        .value
                        .as_json()
                        .as_object()
                        .and_then(|o| o.get("count"))
                        .and_then(Value::as_i64)
                        .ok_or_else(invalid_checkpoint)?;
                    Ok((sql_equality_key(r.key.as_json()), (r.key, count)))
                })
                .collect::<Result<BTreeMap<_, _>, StandingProgramRuntimeError>>()?,
            input_frontiers: checkpoint.input_frontiers,
            input_event_time_frontiers: checkpoint.input_event_time_frontiers,
            applied_epochs,
            estimated_checkpoint_bytes: checkpoint
                .state_payload
                .as_ref()
                .map_or(0, |p| p.payload.len()),
            #[cfg(test)]
            fail_next_output_encoding: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::{
        array::{Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
    };
    use velorix_core::{
        relation::{
            ArrowPhysicalTypeV1, DataFusionRegistrationModeV1, DataFusionRegistrationV1,
            IncrementalAdapterBindingV1, IncrementalRelationBindingV1, RelationColumnV1,
            RelationOperationV1, RelationSemanticRoleV1, SchemaFingerprintV1, VelorixLogicalTypeV1,
            VelorixRelationCatalogV1, VelorixRelationSchemaV1, VelorixRelationSourceV1,
            CATALOG_SINGLE_KEY_SUM_COUNT_INCREMENTAL_ADAPTER_ID, RELATION_SCHEMA_VERSION_V1,
        },
        standing_program::{BuiltinRuntimeIdentity, NativeCodePolicy},
        view_contract::ColumnSchema,
    };

    use super::*;

    #[test]
    fn approximate_quantile_retains_duplicate_weights_and_validates_restore() {
        let mut row = Map::new();
        row.insert("rate".into(), zeroed_approx_quantile(0.5));
        assert_eq!(
            project_approx_quantile(&row["rate"], 0.5).unwrap(),
            Value::Null
        );
        update_approx_quantile_values(&mut row, "rate", &serde_json::json!(10.0), 2).unwrap();
        update_approx_quantile_values(&mut row, "rate", &serde_json::json!(30.0), 1).unwrap();
        rebuild_approx_quantile(row.get_mut("rate").unwrap(), 0.5).unwrap();
        let serialized = serde_json::to_string(&row["rate"]).unwrap();
        let restored: Value = serde_json::from_str(&serialized).unwrap();
        validate_approx_quantile_checkpoint(&restored, 0.5).unwrap();
        let before = restored["estimate"].as_f64().unwrap();
        assert!((10.0..=30.0).contains(&before));

        update_approx_quantile_values(&mut row, "rate", &serde_json::json!(10.0), -1).unwrap();
        assert_eq!(row["rate"]["values"].as_array().unwrap().len(), 2);
        update_approx_quantile_values(&mut row, "rate", &serde_json::json!(30.0), -1).unwrap();
        rebuild_approx_quantile(row.get_mut("rate").unwrap(), 0.5).unwrap();
        assert_eq!(row["rate"]["estimate"].as_f64(), Some(10.0));
        update_approx_quantile_values(&mut row, "rate", &serde_json::json!(10.0), -1).unwrap();
        rebuild_approx_quantile(row.get_mut("rate").unwrap(), 0.5).unwrap();
        assert_eq!(row["rate"]["estimate"], Value::Null);

        let mut corrupt = restored.clone();
        corrupt["estimate"] = serde_json::json!(999.0);
        assert!(matches!(
            validate_approx_quantile_checkpoint(&corrupt, 0.5),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        corrupt = restored;
        corrupt["algorithm"] = serde_json::json!("exact-median");
        assert!(matches!(
            validate_approx_quantile_checkpoint(&corrupt, 0.5),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
    }

    #[test]
    fn approximate_quantile_fractional_checkpoint_preserves_retraction_identity() {
        let mut row = Map::new();
        row.insert("rate".into(), zeroed_approx_quantile(0.5));
        // Real sequence rates contain non-dyadic fractions. JSON restoration must preserve
        // the exact retained f64, otherwise both the digest and later delete lookup drift.
        let rates = [
            1.2345678901234567,
            60.0 / 7.0,
            59.0 / 13.0,
            1.0000000000000002,
        ];
        for rate in rates {
            update_approx_quantile_values(&mut row, "rate", &serde_json::json!(rate), 2).unwrap();
        }
        rebuild_approx_quantile(row.get_mut("rate").unwrap(), 0.5).unwrap();
        let encoded = serde_json::to_string(&row).unwrap();
        let mut restored: Map<String, Value> = serde_json::from_str(&encoded).unwrap();
        assert_eq!(restored, row);
        validate_approx_quantile_checkpoint(&restored["rate"], 0.5).unwrap();
        for rate in rates {
            update_approx_quantile_values(&mut restored, "rate", &serde_json::json!(rate), -2)
                .unwrap();
        }
        rebuild_approx_quantile(restored.get_mut("rate").unwrap(), 0.5).unwrap();
        assert_eq!(
            project_approx_quantile(&restored["rate"], 0.5).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn approximate_quantile_large_multiplicity_does_not_expand_rows() {
        let bag = vec![serde_json::json!({"value": 12.5, "weight": 1_000_000_000_000_i64})];
        assert_eq!(
            approx_quantile_estimate(&bag, 0.5).unwrap().as_f64(),
            Some(12.5)
        );
        assert!(matches!(
            approx_quantile_estimate(&bag, f64::NAN),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        assert!(matches!(
            approx_quantile_estimate(&bag, 1.1),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        assert!(
            approx_quantile_estimate(&[serde_json::json!({"value": 1.0, "weight": -1})], 0.5)
                .is_err()
        );
    }

    #[test]
    fn keyless_global_nullable_sum_addition_retracts_and_restores() {
        let mut catalog = purchases_catalog();
        catalog.relation_schema.primary_key_column_ids.clear();
        catalog.relation_schema.columns[1].nullable = true;
        catalog.incremental_adapter.adapter_id =
            velorix_core::relation::CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into();
        catalog.schema_fingerprint =
            SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
        catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
        let sql = "select sum(amount + 1) as total, sum(2 + amount) as other, count(*) as n from purchases";
        let mut output = aggregate_output_schema("total", "n");
        output.primary_key.clear();
        output.columns = ["total", "other", "n"]
            .into_iter()
            .map(|name| ColumnSchema {
                name: name.into(),
                data_type: SqlDataType::Int64,
                nullable: name != "n",
            })
            .collect();
        let logical = lower_supported_view_sql_to_logical_plan(sql, &catalog, &output).unwrap();
        let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
            &test_identity(sql),
            std::slice::from_ref(&catalog),
            logical,
            &[catalog_input_relation_schema(&catalog).unwrap()],
            &[output],
        )
        .unwrap();
        let view = ScopedViewId {
            tenant_id: "tenant-a".into(),
            program_id: "program-purchases".into(),
            view_id: "purchases_by_user".into(),
        };
        let check = |runtime: &dyn StandingProgramRuntime, expected: [Option<i64>; 3]| {
            let page = runtime
                .materialized_view_page(view.clone(), SnapshotPageRequest::default())
                .unwrap();
            let batch = &page.batches[0];
            assert_eq!(batch.num_rows(), 1);
            for (index, expected) in expected.into_iter().enumerate() {
                let array = batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!((!array.is_null(0)).then(|| array.value(0)), expected);
            }
        };
        check(runtime.as_ref(), [None, None, Some(0)]);
        let input = |start, amounts: Vec<Option<i64>>, weights: Vec<i64>| {
            let mut input =
                purchases_input(&catalog, start, start + amounts.len() as u64, "same", 0);
            input.batches = vec![RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("user_id", DataType::Utf8, false),
                    Field::new("amount", DataType::Int64, true),
                    Field::new("delta", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec!["same"; amounts.len()])),
                    Arc::new(Int64Array::from(amounts)),
                    Arc::new(Int64Array::from(weights)),
                ],
            )
            .unwrap()];
            input
        };
        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("sum-add-1").unwrap(),
                vec![input(
                    0,
                    vec![Some(1), Some(1), Some(2), None],
                    vec![1, 1, 1, 1],
                )],
            )
            .unwrap();
        check(runtime.as_ref(), [Some(7), Some(10), Some(4)]);
        runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
        check(runtime.as_ref(), [Some(7), Some(10), Some(4)]);
        runtime
            .apply_changes(
                2,
                EpochIdempotencyKey::new("sum-add-2").unwrap(),
                vec![input(4, vec![Some(1), Some(1), Some(2)], vec![-1, -1, -1])],
            )
            .unwrap();
        check(runtime.as_ref(), [None, None, Some(1)]);
        runtime
            .apply_changes(
                3,
                EpochIdempotencyKey::new("sum-add-3").unwrap(),
                vec![input(7, vec![None], vec![-1])],
            )
            .unwrap();
        runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
        check(runtime.as_ref(), [None, None, Some(0)]);
        let before = runtime.checkpoint().unwrap();
        assert!(runtime
            .apply_changes(
                4,
                EpochIdempotencyKey::new("sum-add-overflow").unwrap(),
                vec![input(8, vec![Some(i64::MAX)], vec![1])],
            )
            .is_err());
        assert_eq!(runtime.checkpoint().unwrap(), before);
    }

    #[test]
    fn integer_avg_exact_state_survives_arrow_checkpoint_and_rejects_legacy() {
        let mut catalog = purchases_catalog();
        catalog.relation_schema.columns[1].nullable = true;
        catalog.schema_fingerprint =
            SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
        catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
        let sql =
            "select user_id, avg(amount) filter (where amount != 42) as mean, count(*) as rows from purchases group by user_id";
        let mut output = aggregate_output_schema("mean", "rows");
        output.columns[1].data_type = SqlDataType::Float64;
        output.columns[1].nullable = true;
        let input_schema = catalog_input_relation_schema(&catalog).unwrap();
        let plan = validate_supported_view_sql(sql, &catalog).unwrap();
        let logical = lower_supported_view_sql_to_logical_plan(sql, &catalog, &output).unwrap();
        let mut runtime = SingleKeySumCountRuntime::new_with_plan(
            test_identity(sql),
            catalog.clone(),
            input_schema,
            output,
            sql.to_string(),
            plan,
            logical,
        )
        .unwrap();
        for (epoch, amounts, weights, mean) in [
            (
                1,
                vec![
                    Some(9_007_199_254_740_992),
                    Some(1),
                    Some(-9_007_199_254_740_992),
                    None,
                ],
                vec![1, 1, 1, 1],
                Some(1.0_f64 / 3.0),
            ),
            (2, vec![Some(1), Some(3)], vec![-1, 1], Some(1.0)),
            (
                3,
                vec![
                    Some(9_007_199_254_740_992),
                    Some(3),
                    Some(-9_007_199_254_740_992),
                ],
                vec![-1, -1, -1],
                None,
            ),
        ] {
            let mut input = purchases_input(&catalog, epoch - 1, epoch, "alice", 0);
            input.batches = vec![RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("user_id", DataType::Utf8, false),
                    Field::new("amount", DataType::Int64, true),
                    Field::new("delta", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec!["alice"; amounts.len()])),
                    Arc::new(Int64Array::from(amounts)),
                    Arc::new(Int64Array::from(weights)),
                ],
            )
            .unwrap()];
            runtime
                .apply_changes(
                    epoch,
                    EpochIdempotencyKey::new(format!("integer-avg-{epoch}")).unwrap(),
                    vec![input],
                )
                .unwrap();
            let rows = DeltaBatch::from_records(runtime.published_output_map.values().cloned())
                .net_rows()
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].value.as_json()["mean"].as_f64(), mean);
            let checkpoint = runtime.checkpoint().unwrap();
            let payload = checkpoint
                .state_payload
                .as_ref()
                .unwrap()
                .payload
                .as_bytes();
            let decoded = velorix_core::arrow_state::ArrowState::from_ipc(
                payload,
                runtime.limits.max_checkpoint_bytes,
            )
            .unwrap();
            assert_eq!(decoded, checkpoint.state_payload.as_ref().unwrap().payload);
            runtime = SingleKeySumCountRuntime::restore(checkpoint).unwrap();
        }
        let mut data = runtime.checkpoint_data();
        let mut rows = data.filtered_aggregate_state.net_rows().unwrap();
        assert_eq!(rows.len(), 1);
        for bad in [
            serde_json::json!({"sum":0.0,"count":0}),
            serde_json::json!({"kind":"integer_avg_canonical_i128_v1","sum":"1","count":"0"}),
        ] {
            let mut fields = rows[0].value.as_json().as_object().unwrap().clone();
            fields.insert("mean".into(), bad);
            rows[0].value = DeltaValue::from_json(Value::Object(fields));
            data.filtered_aggregate_state = DeltaBatch::from_records(rows.clone());
            let payload = velorix_core::arrow_state::to_state(&data).unwrap();
            let mut checkpoint = runtime.checkpoint().unwrap();
            checkpoint.state_root.content_hash = stable_bytes_hash(payload.as_bytes());
            checkpoint.state_payload.as_mut().unwrap().payload = payload;
            let err = SingleKeySumCountRuntime::restore(checkpoint)
                .expect_err("corrupt avg state must fail restore");
            assert!(
                matches!(
                    err,
                    StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                        | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. }
                ),
                "unexpected error: {err}"
            );
        }
    }

    #[test]
    fn factory_single_avg_preserves_live_zero_qualifying_groups() {
        use arrow::array::Float64Array;
        for (filtered, initial) in [(true, Some(0_i64)), (false, None)] {
            let mut catalog = purchases_catalog();
            catalog.relation_schema.columns[1].nullable = true;
            catalog.schema_fingerprint =
                SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
            catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
            let sql = if filtered {
                "select user_id, avg(amount) filter (where amount > 0) as mean from purchases group by user_id"
            } else {
                "select user_id, avg(amount) as mean from purchases group by user_id"
            };
            let mut output = aggregate_output_schema("mean", "unused");
            output.columns.truncate(2);
            output.columns[1].data_type = SqlDataType::Float64;
            output.columns[1].nullable = true;
            let logical =
                lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output)
                    .unwrap();
            let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } = &logical.execution
            else {
                panic!("test must use single-key runtime")
            };
            if filtered {
                assert!(
                    plan.aggregate_filter_exprs.contains_key("mean"),
                    "Core must preserve AVG FILTER"
                );
            }
            let input_schema = catalog_input_relation_schema(&catalog).unwrap();
            let mut runtime = create_standing_runtime_with_sql_and_catalogs(
                &test_identity(sql),
                std::slice::from_ref(&catalog),
                sql,
                &[input_schema],
                &[output],
            )
            .unwrap();
            let input = |start, end, amount, weight| {
                let mut input = purchases_input(&catalog, start, end, "alice", 0);
                input.batches = vec![RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("user_id", DataType::Utf8, false),
                        Field::new("amount", DataType::Int64, true),
                        Field::new("delta", DataType::Int64, false),
                    ])),
                    vec![
                        Arc::new(StringArray::from(vec!["alice"])),
                        Arc::new(Int64Array::from(vec![amount])),
                        Arc::new(Int64Array::from(vec![weight])),
                    ],
                )
                .unwrap()];
                input
            };
            let mean = |commit: &EpochCommit| {
                let batch = &commit.output_batches[0].batches[0];
                assert_eq!(batch.num_rows(), 1);
                let value = batch
                    .column_by_name("mean")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                if value.is_null(0) {
                    None
                } else {
                    Some(value.value(0))
                }
            };
            let commit = runtime
                .apply_changes(
                    1,
                    EpochIdempotencyKey::new("single-empty-1").unwrap(),
                    vec![input(0, 1, initial, 2)],
                )
                .unwrap();
            assert_eq!(mean(&commit), None);
            let commit = runtime
                .apply_changes(
                    2,
                    EpochIdempotencyKey::new("single-positive").unwrap(),
                    vec![input(1, 2, Some(3), 1)],
                )
                .unwrap();
            assert_eq!(mean(&commit), Some(3.0));
            runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
            let commit = runtime
                .apply_changes(
                    3,
                    EpochIdempotencyKey::new("single-positive-retract").unwrap(),
                    vec![input(2, 3, Some(3), -1)],
                )
                .unwrap();
            assert_eq!(mean(&commit), None);
            let commit = runtime
                .apply_changes(
                    4,
                    EpochIdempotencyKey::new("single-one-retract").unwrap(),
                    vec![input(3, 4, initial, -1)],
                )
                .unwrap();
            assert_eq!(mean(&commit), None);
            let commit = runtime
                .apply_changes(
                    5,
                    EpochIdempotencyKey::new("single-final-retract").unwrap(),
                    vec![input(4, 5, initial, -1)],
                )
                .unwrap();
            assert_eq!(commit.output_batches[0].batches[0].num_rows(), 0);
        }
    }

    #[test]
    fn factory_unfiltered_int64_avg_rounds_once_after_checkpoint_and_retraction() {
        let catalog = purchases_catalog();
        assert!(!catalog.relation_schema.columns[1].nullable);
        let sql = "select user_id, avg(amount) as mean from purchases group by user_id";
        let mut output = aggregate_output_schema("mean", "unused");
        output.columns.truncate(2);
        output.columns[1].data_type = SqlDataType::Float64;
        output.columns[1].nullable = true;
        let logical =
            lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output)
                .unwrap();
        assert!(matches!(
            logical.execution,
            VelorixLogicalViewExecutionV1::SingleKeySumCount { .. }
        ));
        let input_schema = catalog_input_relation_schema(&catalog).unwrap();
        let mut runtime = create_standing_runtime_with_sql_and_catalogs(
            &test_identity(sql),
            std::slice::from_ref(&catalog),
            sql,
            &[input_schema],
            &[output],
        )
        .unwrap();
        let input = |start, end, amounts: Vec<i64>, weights: Vec<i64>| {
            let mut input = purchases_input(&catalog, start, end, "alice", 0);
            input.batches = vec![RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("user_id", DataType::Utf8, false),
                    Field::new("amount", DataType::Int64, false),
                    Field::new("delta", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec!["alice"; amounts.len()])),
                    Arc::new(Int64Array::from(amounts)),
                    Arc::new(Int64Array::from(weights)),
                ],
            )
            .unwrap()];
            input
        };
        let mean = |commit: &EpochCommit| {
            let batch = &commit.output_batches[0].batches[0];
            batch
                .column_by_name("mean")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .unwrap()
                .value(0)
        };
        let first = runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("exact-unfiltered-1").unwrap(),
                vec![input(
                    0,
                    3,
                    vec![9_007_199_254_740_992, 1, 0],
                    vec![1, 1, 1],
                )],
            )
            .unwrap();
        assert_eq!(mean(&first), 3_002_399_751_580_331.0);
        runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
        let second = runtime
            .apply_changes(
                2,
                EpochIdempotencyKey::new("exact-unfiltered-2").unwrap(),
                vec![input(3, 4, vec![1], vec![-1])],
            )
            .unwrap();
        assert_eq!(mean(&second), 4_503_599_627_370_496.0);
    }

    #[test]
    fn factory_int64_avg_does_not_overflow_unrequested_sum() {
        let catalog = purchases_catalog();
        let sql = "select user_id, avg(amount) as mean from purchases group by user_id";
        let mut output = aggregate_output_schema("mean", "unused");
        output.columns.truncate(2);
        output.columns[1].data_type = SqlDataType::Float64;
        output.columns[1].nullable = true;
        let input_schema = catalog_input_relation_schema(&catalog).unwrap();
        let mut runtime = create_standing_runtime_with_sql_and_catalogs(
            &test_identity(sql),
            std::slice::from_ref(&catalog),
            sql,
            &[input_schema],
            &[output],
        )
        .unwrap();
        for epoch in 1..=2 {
            let commit = runtime
                .apply_changes(
                    epoch,
                    EpochIdempotencyKey::new(format!("max-avg-{epoch}")).unwrap(),
                    vec![purchases_input(
                        &catalog,
                        epoch - 1,
                        epoch,
                        "alice",
                        i64::MAX,
                    )],
                )
                .unwrap();
            let batch = &commit.output_batches[0].batches[0];
            let avg = batch
                .column_by_name("mean")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .unwrap();
            assert_eq!(avg.value(0), i64::MAX as f64);
        }
        runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
        let mut retract = purchases_input(&catalog, 2, 3, "alice", i64::MAX);
        retract.batches = vec![RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("user_id", DataType::Utf8, false),
                Field::new("amount", DataType::Int64, false),
                Field::new("delta", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["alice"])),
                Arc::new(Int64Array::from(vec![i64::MAX])),
                Arc::new(Int64Array::from(vec![-1])),
            ],
        )
        .unwrap()];
        let commit = runtime
            .apply_changes(
                3,
                EpochIdempotencyKey::new("max-avg-retract").unwrap(),
                vec![retract],
            )
            .unwrap();
        let batch = &commit.output_batches[0].batches[0];
        let avg = batch
            .column_by_name("mean")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap();
        assert_eq!(avg.value(0), i64::MAX as f64);
    }

    #[test]
    fn factory_integer_avg_all_widths_and_nullability() {
        use arrow::array::{
            ArrayRef, Int16Array, Int32Array, Int8Array, UInt16Array, UInt32Array, UInt64Array,
            UInt8Array,
        };
        macro_rules! case {
            ($logical:ident, $physical:ident, $data:ident, $array:ident, $value:expr, $expected:expr) => {
                (
                    VelorixLogicalTypeV1::$logical,
                    ArrowPhysicalTypeV1::$physical,
                    DataType::$data,
                    Arc::new($array::from(vec![$value])) as ArrayRef,
                    $expected,
                )
            };
        }
        for nullable in [false, true] {
            let cases = [
                case!(Int8, Int8, Int8, Int8Array, 7, 7.0),
                case!(Int16, Int16, Int16, Int16Array, 7, 7.0),
                case!(Int32, Int32, Int32, Int32Array, 7, 7.0),
                case!(Int64, Int64, Int64, Int64Array, 7, 7.0),
                case!(UInt8, UInt8, UInt8, UInt8Array, 7, 7.0),
                case!(UInt16, UInt16, UInt16, UInt16Array, 7, 7.0),
                case!(UInt32, UInt32, UInt32, UInt32Array, 7, 7.0),
                case!(
                    UInt64,
                    UInt64,
                    UInt64,
                    UInt64Array,
                    u64::MAX,
                    18_446_744_073_709_551_616.0
                ),
            ];
            for (logical_type, physical_type, data_type, values, expected) in cases {
                let mut catalog = purchases_catalog();
                let amount = &mut catalog.relation_schema.columns[1];
                amount.logical_type = logical_type;
                amount.physical_arrow_type = physical_type;
                amount.nullable = nullable;
                catalog.schema_fingerprint =
                    SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
                catalog.incremental_relation.schema_fingerprint =
                    catalog.schema_fingerprint.clone();
                let sql = "select user_id, avg(amount) as mean, count(*) as rows from purchases group by user_id";
                let mut output = aggregate_output_schema("mean", "rows");
                output.columns[1].data_type = SqlDataType::Float64;
                output.columns[1].nullable = true;
                let input_schema = catalog_input_relation_schema(&catalog).unwrap();
                let mut runtime = create_standing_runtime_with_sql_and_catalogs(
                    &test_identity(sql),
                    std::slice::from_ref(&catalog),
                    sql,
                    &[input_schema],
                    &[output],
                )
                .unwrap();
                let mut input = purchases_input(&catalog, 0, 1, "alice", 0);
                input.batches = vec![RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("user_id", DataType::Utf8, false),
                        Field::new("amount", data_type, nullable),
                        Field::new("delta", DataType::Int64, false),
                    ])),
                    vec![
                        Arc::new(StringArray::from(vec!["alice"])),
                        values,
                        Arc::new(Int64Array::from(vec![1])),
                    ],
                )
                .unwrap()];
                let commit = runtime
                    .apply_changes(
                        1,
                        EpochIdempotencyKey::new("factory-width-avg").unwrap(),
                        vec![input],
                    )
                    .unwrap();
                let batch = &commit.output_batches[0].batches[0];
                let average = batch
                    .column_by_name("mean")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow::array::Float64Array>()
                    .unwrap();
                assert_eq!(average.value(0), expected, "nullable={nullable}");
            }
        }
    }

    #[test]
    fn integer_avg_preserves_uint64_input_above_signed_range() {
        for nullable in [false, true] {
            let mut catalog = purchases_catalog();
            let amount = &mut catalog.relation_schema.columns[1];
            amount.logical_type = VelorixLogicalTypeV1::UInt64;
            amount.physical_arrow_type = ArrowPhysicalTypeV1::UInt64;
            amount.nullable = nullable;
            catalog.schema_fingerprint =
                SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
            catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
            let sql =
            "select user_id, avg(amount) as mean, count(*) as rows from purchases group by user_id";
            let mut output = aggregate_output_schema("mean", "rows");
            output.columns[1].data_type = SqlDataType::Float64;
            output.columns[1].nullable = true;
            let input_schema = catalog_input_relation_schema(&catalog).unwrap();
            let plan = validate_supported_view_sql(sql, &catalog).unwrap();
            let logical = lower_supported_view_sql_to_logical_plan(sql, &catalog, &output).unwrap();
            let mut runtime = SingleKeySumCountRuntime::new_with_plan(
                test_identity(sql),
                catalog.clone(),
                input_schema,
                output,
                sql.to_string(),
                plan,
                logical,
            )
            .unwrap();
            let mut input = purchases_input(&catalog, 0, 1, "alice", 0);
            input.batches = vec![RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("user_id", DataType::Utf8, false),
                    Field::new("amount", DataType::UInt64, nullable),
                    Field::new("delta", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec!["alice"])),
                    Arc::new(arrow::array::UInt64Array::from(vec![Some(u64::MAX)])),
                    Arc::new(Int64Array::from(vec![1])),
                ],
            )
            .unwrap()];
            runtime
                .apply_changes(
                    1,
                    EpochIdempotencyKey::new("uint64-avg").unwrap(),
                    vec![input],
                )
                .unwrap();
            let rows = DeltaBatch::from_records(runtime.published_output_map.values().cloned())
                .net_rows()
                .unwrap();
            assert_eq!(
                rows[0].value.as_json()["mean"].as_f64(),
                Some(18_446_744_073_709_551_616.0)
            );
            SingleKeySumCountRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
        }
    }

    #[test]
    fn uint64_predicates_keep_signed_literals_and_null_semantics() {
        let mut catalog = purchases_catalog();
        let column = &mut catalog.relation_schema.columns[1];
        column.logical_type = VelorixLogicalTypeV1::UInt64;
        column.physical_arrow_type = ArrowPhysicalTypeV1::UInt64;
        let high = serde_json::json!(u64::MAX);
        assert!(compare_catalog_scalar(
            column,
            &high,
            PredicateOp::Gt,
            &serde_json::json!(i64::MAX)
        )
        .unwrap());
        assert!(compare_catalog_scalar(
            column,
            &serde_json::json!(0),
            PredicateOp::Gt,
            &serde_json::json!(-1)
        )
        .unwrap());
        assert!(!compare_catalog_scalar(
            column,
            &high,
            PredicateOp::Eq,
            &serde_json::json!(i64::MAX)
        )
        .unwrap());
        assert!(!compare_catalog_scalar(
            column,
            &Value::Null,
            PredicateOp::Gt,
            &serde_json::json!(0)
        )
        .unwrap());
        assert!(
            compare_catalog_scalar(column, &Value::Null, PredicateOp::IsNull, &Value::Null)
                .unwrap()
        );
        assert!(compare_catalog_scalar(
            column,
            &high,
            PredicateOp::Gt,
            &serde_json::json!(u64::MAX)
        )
        .is_err());
    }

    #[test]
    fn factory_uint64_avg_filter_and_where_restore_then_update() {
        use arrow::array::{Float64Array, UInt64Array};
        for (sql, first_rows, second_rows) in [
            ("select user_id, avg(amount) filter (where amount > 0) as mean, count(*) as rows from purchases group by user_id", 2, 2),
            ("select user_id, avg(amount) as mean, count(*) as rows from purchases where amount > 0 group by user_id", 1, 1),
        ] {
            let mut catalog = purchases_catalog();
            catalog.relation_schema.columns[1].logical_type = VelorixLogicalTypeV1::UInt64;
            catalog.relation_schema.columns[1].physical_arrow_type = ArrowPhysicalTypeV1::UInt64;
            catalog.schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
            catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
            let input_schema = catalog_input_relation_schema(&catalog).unwrap();
            let mut output = aggregate_output_schema("mean", "rows");
            output.columns[1].data_type = SqlDataType::Float64;
            output.columns[1].nullable = true;
            let mut runtime = create_standing_runtime_with_sql_and_catalogs(
                &test_identity(sql), std::slice::from_ref(&catalog), sql,
                &[input_schema], &[output],
            ).unwrap();
            let input = |start, values: Vec<u64>, weights: Vec<i64>| {
                let end = start + values.len() as u64;
                let mut input = purchases_input(&catalog, start, end, "alice", 0);
                input.batches = vec![RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new("user_id", DataType::Utf8, false), Field::new("amount", DataType::UInt64, false), Field::new("delta", DataType::Int64, false)])),
                    vec![Arc::new(StringArray::from(vec!["alice"; values.len()])), Arc::new(UInt64Array::from(values)), Arc::new(Int64Array::from(weights))],
                ).unwrap()];
                input
            };
            let check = |commit: &EpochCommit, expected: f64, rows: i64| {
                let batch = &commit.output_batches[0].batches[0];
                let avg = batch.column_by_name("mean").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
                let count = batch.column_by_name("rows").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                assert_eq!(avg.value(0).to_bits(), expected.to_bits());
                assert_eq!(count.value(0), rows);
            };
            let high = 9_223_372_036_854_775_808_u64;
            let initial = runtime.apply_changes(1, EpochIdempotencyKey::new("u64-predicate-initial").unwrap(), vec![input(0, vec![high, 0], vec![1, 1])]).unwrap();
            check(&initial, 9_223_372_036_854_775_808_f64, first_rows);
            let mut restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
            let updated = restored.apply_changes(2, EpochIdempotencyKey::new("u64-predicate-update").unwrap(), vec![input(2, vec![high, 6], vec![-1, 1])]).unwrap();
            check(&updated, 6.0, second_rows);
        }
    }

    #[test]
    fn decimal_avg_nonnullable_roundtrips_and_nullable_is_rejected() {
        let mut catalog = purchases_catalog();
        let amount = &mut catalog.relation_schema.columns[1];
        amount.logical_type = VelorixLogicalTypeV1::Decimal {
            precision: 10,
            scale: 2,
        };
        amount.physical_arrow_type = ArrowPhysicalTypeV1::Decimal128 {
            precision: 10,
            scale: 2,
        };
        amount.nullable = false;
        catalog.schema_fingerprint =
            SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
        catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
        let sql =
            "select user_id, avg(amount) as mean, count(*) as rows from purchases group by user_id";
        let mut nullable_catalog = catalog.clone();
        nullable_catalog.relation_schema.columns[1].nullable = true;
        nullable_catalog.schema_fingerprint =
            SchemaFingerprintV1::for_relation_schema(&nullable_catalog.relation_schema).unwrap();
        nullable_catalog.incremental_relation.schema_fingerprint =
            nullable_catalog.schema_fingerprint.clone();
        let error = validate_supported_view_sql(sql, &nullable_catalog).unwrap_err();
        assert!(
            matches!(error, velorix_core::view_plan::ViewPlanError::UnsupportedShape { ref reason } if reason.contains("nullable Decimal value aggregates"))
        );
        let mut output = aggregate_output_schema("mean", "rows");
        output.columns[1].data_type = SqlDataType::Float64;
        output.columns[1].nullable = true;
        let input_schema = catalog_input_relation_schema(&catalog).unwrap();
        let plan = validate_supported_view_sql(sql, &catalog).unwrap();
        let logical = lower_supported_view_sql_to_logical_plan(sql, &catalog, &output).unwrap();
        let mut runtime = SingleKeySumCountRuntime::new_with_plan(
            test_identity(sql),
            catalog.clone(),
            input_schema,
            output,
            sql.to_string(),
            plan,
            logical,
        )
        .unwrap();
        let mut input = purchases_input(&catalog, 0, 1, "alice", 0);
        let amounts = arrow::array::Decimal128Array::from(vec![Some(850_i128), Some(150_i128)])
            .with_precision_and_scale(10, 2)
            .unwrap();
        input.batches = vec![RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("user_id", DataType::Utf8, false),
                Field::new("amount", DataType::Decimal128(10, 2), false),
                Field::new("delta", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["alice"; 2])),
                Arc::new(amounts),
                Arc::new(Int64Array::from(vec![1, 1])),
            ],
        )
        .unwrap()];
        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("decimal-avg").unwrap(),
                vec![input],
            )
            .unwrap();
        let before = runtime.published_output_map.clone();
        assert_eq!(
            DeltaBatch::from_records(before.values().cloned())
                .net_rows()
                .unwrap()[0]
                .value
                .as_json()["mean"]
                .as_f64(),
            Some(5.0)
        );
        let restored = SingleKeySumCountRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
        assert_eq!(restored.published_output_map, before);
    }

    #[test]
    fn nullable_float_aggregates_retract_and_restore() {
        let mut catalog = purchases_catalog();
        let amount = &mut catalog.relation_schema.columns[1];
        amount.logical_type = VelorixLogicalTypeV1::Float64;
        amount.physical_arrow_type = ArrowPhysicalTypeV1::Float64;
        amount.nullable = true;
        catalog.schema_fingerprint =
            SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
        catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
        let sql = "select user_id, sum(amount) as total, avg(amount) as mean, min(amount) as low, max(amount) as high, count(amount) as n, count(*) as rows from purchases group by user_id";
        let mut output = aggregate_output_schema("total", "n");
        output.columns.truncate(1);
        for name in ["total", "mean", "low", "high", "n", "rows"] {
            output.columns.push(ColumnSchema {
                name: name.to_string(),
                data_type: if matches!(name, "n" | "rows") {
                    SqlDataType::Int64
                } else {
                    SqlDataType::Float64
                },
                nullable: !matches!(name, "n" | "rows"),
            });
        }
        let input_schema = catalog_input_relation_schema(&catalog).unwrap();
        let plan = validate_supported_view_sql(sql, &catalog).unwrap();
        let logical = lower_supported_view_sql_to_logical_plan(sql, &catalog, &output).unwrap();
        let mut runtime = SingleKeySumCountRuntime::new_with_plan(
            test_identity(sql),
            catalog.clone(),
            input_schema,
            output,
            sql.to_string(),
            plan,
            logical,
        )
        .unwrap();
        for (epoch, amounts, weights, expected) in [
            (
                1,
                vec![Some(1.25), Some(1.25), Some(3.5), None],
                vec![1, 1, 1, 1],
                serde_json::json!([6.0, 2.0, 1.25, 3.5, 3, 4]),
            ),
            (
                2,
                vec![Some(1.25), Some(2.75)],
                vec![-1, 1],
                serde_json::json!([7.5, 2.5, 1.25, 3.5, 3, 4]),
            ),
            (
                3,
                vec![Some(1.25), Some(2.75), Some(3.5)],
                vec![-1, -1, -1],
                serde_json::json!([null, null, null, null, 0, 1]),
            ),
        ] {
            let mut input = purchases_input(&catalog, epoch - 1, epoch, "alice", 0);
            input.batches = vec![RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("user_id", DataType::Utf8, false),
                    Field::new("amount", DataType::Float64, true),
                    Field::new("delta", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec!["alice"; amounts.len()])),
                    Arc::new(arrow::array::Float64Array::from(amounts)),
                    Arc::new(Int64Array::from(weights)),
                ],
            )
            .unwrap()];
            runtime
                .apply_changes(
                    epoch,
                    EpochIdempotencyKey::new(format!("float-{epoch}")).unwrap(),
                    vec![input],
                )
                .unwrap();
            let rows = DeltaBatch::from_records(runtime.published_output_map.values().cloned())
                .net_rows()
                .unwrap();
            assert_eq!(rows.len(), 1);
            let actual = rows[0].value.as_json();
            for (index, name) in ["total", "mean", "low", "high", "n", "rows"]
                .iter()
                .enumerate()
            {
                assert_eq!(&actual[*name], &expected[index], "{name} at epoch {epoch}");
            }
            let checkpoint = runtime.checkpoint().unwrap();
            runtime = SingleKeySumCountRuntime::restore(checkpoint.clone()).unwrap();
            assert_eq!(runtime.checkpoint().unwrap(), checkpoint);
        }
        let before = runtime.checkpoint().unwrap();
        for amount in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut input = purchases_input(&catalog, 3, 4, "alice", 0);
            input.batches = vec![RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("user_id", DataType::Utf8, false),
                    Field::new("amount", DataType::Float64, true),
                    Field::new("delta", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec!["alice"])),
                    Arc::new(arrow::array::Float64Array::from(vec![Some(amount)])),
                    Arc::new(Int64Array::from(vec![1])),
                ],
            )
            .unwrap()];
            assert!(runtime
                .apply_changes(
                    4,
                    EpochIdempotencyKey::new("invalid-float").unwrap(),
                    vec![input]
                )
                .is_err());
            assert_eq!(runtime.checkpoint().unwrap(), before);
        }
    }

    #[test]
    fn filtered_group_aggregate_requires_nullable_output_schema() {
        let catalog = purchases_catalog();
        let sql = "select user_id, sum(amount) filter (where amount > 100) as total, count(*) as n from purchases group by user_id";
        let input_schema = catalog_input_relation_schema(&catalog).unwrap();
        let plan = validate_supported_view_sql(sql, &catalog).unwrap();

        let nonnullable_output = aggregate_output_schema("total", "n");
        let logical =
            lower_supported_view_sql_to_logical_plan(sql, &catalog, &nonnullable_output).unwrap();
        assert!(SingleKeySumCountRuntime::new_with_plan(
            test_identity(sql),
            catalog.clone(),
            input_schema.clone(),
            nonnullable_output,
            sql.to_string(),
            plan.clone(),
            logical,
        )
        .is_err());

        let mut nullable_output = aggregate_output_schema("total", "n");
        nullable_output.columns[1].nullable = true;
        let logical =
            lower_supported_view_sql_to_logical_plan(sql, &catalog, &nullable_output).unwrap();
        let mut runtime = SingleKeySumCountRuntime::new_with_plan(
            test_identity(sql),
            catalog.clone(),
            input_schema,
            nullable_output,
            sql.to_string(),
            plan,
            logical,
        )
        .unwrap();
        let commit = runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("filtered-null-group").unwrap(),
                vec![purchases_input(&catalog, 0, 1, "alice", 17)],
            )
            .unwrap();
        let batch = &commit.output_batches[0].batches[0];
        let total = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(total.null_count(), 1);
        assert_eq!(
            batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            1
        );
    }

    #[test]
    fn float_accumulator_rejects_nonfinite_without_mutating_state() {
        assert!(matches!(
            aggregate_sum_as_f64(&serde_json::json!("NaN")),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        assert!(matches!(
            aggregate_sum_as_f64(&serde_json::json!("inf")),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        let mut row = Map::new();
        row.insert("sum".into(), zeroed_filtered_avg_value());
        update_filtered_avg_value(&mut row, "sum", 1.25, 2).unwrap();
        let before = row.clone();
        assert!(matches!(
            update_filtered_avg_value(&mut row, "sum", f64::INFINITY, 1),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        assert_eq!(row, before);
        update_filtered_avg_value(&mut row, "sum", 1.25, -2).unwrap();
        assert_eq!(row["sum"]["sum"].as_f64(), Some(0.0));
        assert_eq!(row["sum"]["count"].as_i64(), Some(0));
    }

    #[test]
    fn output_encoding_failure_rolls_back_normal_single_key_epoch() {
        assert_output_encoding_failure_rolls_back(
            "select user_id, sum(amount) as sum, count(*) as count from purchases group by user_id",
            aggregate_output_schema("sum", "count"),
            "normal-output-failure",
        );
    }

    #[test]
    fn output_encoding_failure_rolls_back_runtime_aggregate_state_epoch() {
        assert_output_encoding_failure_rolls_back(
            "select user_id, sum(amount + 1) as total_amount, count(*) as event_count from purchases group by user_id",
            aggregate_output_schema("total_amount", "event_count"),
            "runtime-state-output-failure",
        );
    }

    fn assert_output_encoding_failure_rolls_back(
        sql: &str,
        output_schema: RelationSchema,
        key_prefix: &str,
    ) {
        let catalog = purchases_catalog();
        let input_schema = catalog_input_relation_schema(&catalog).unwrap();
        let plan = validate_supported_view_sql(sql, &catalog).unwrap();
        let logical_plan =
            lower_supported_view_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();
        let mut runtime = SingleKeySumCountRuntime::new_with_logical_plan(
            test_identity(sql),
            catalog.clone(),
            input_schema,
            output_schema,
            sql.to_string(),
            plan,
            logical_plan,
        )
        .unwrap();

        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new(format!("{key_prefix}-1")).unwrap(),
                vec![purchases_input(&catalog, 0, 1, "alice", 10)],
            )
            .unwrap();
        let checkpoint_before = runtime.checkpoint().unwrap();
        let output_before = runtime.published_output_map.clone();
        let frontiers_before = runtime.input_frontiers.clone();
        let event_time_frontiers_before = runtime.input_event_time_frontiers.clone();
        let idempotency_before = runtime.applied_epochs.clone();

        runtime.arm_fail_next_output_encoding();
        let failed_key = EpochIdempotencyKey::new(format!("{key_prefix}-2")).unwrap();
        let failed_input = purchases_input(&catalog, 1, 2, "bob", 5);
        let error = runtime
            .apply_changes(2, failed_key.clone(), vec![failed_input.clone()])
            .unwrap_err();
        assert!(
            error.to_string().contains("generic_runtime_state"),
            "forced output encoding failure must fail closed: {error}"
        );
        assert_eq!(runtime.checkpoint().unwrap(), checkpoint_before);
        assert_eq!(runtime.published_output_map, output_before);
        assert_eq!(runtime.input_frontiers, frontiers_before);
        assert_eq!(
            runtime.input_event_time_frontiers,
            event_time_frontiers_before
        );
        assert_eq!(runtime.applied_epochs, idempotency_before);

        let retry = runtime
            .apply_changes(2, failed_key.clone(), vec![failed_input])
            .unwrap();
        assert_eq!(retry.output_deltas.len(), 1);
        let checkpoint_after_retry = runtime.checkpoint().unwrap();
        let duplicate = runtime.apply_changes(2, failed_key, Vec::new()).unwrap();
        assert!(duplicate.output_deltas.is_empty());
        assert_eq!(runtime.checkpoint().unwrap(), checkpoint_after_retry);
    }

    #[test]
    fn checkpoint_budget_rolls_back_and_lower_restore_limit_rejects() {
        for sql in [
            "select user_id, sum(amount) as total_amount, count(*) as event_count from purchases group by user_id",
            "select user_id, sum(amount + 1) as total_amount, count(*) as event_count from purchases group by user_id",
        ] {
            let catalog = purchases_catalog();
            let output = aggregate_output_schema("total_amount", "event_count");
            let plan = validate_supported_view_sql(sql, &catalog).unwrap();
            let logical = lower_supported_view_sql_to_logical_plan(sql, &catalog, &output).unwrap();
            let mut runtime = SingleKeySumCountRuntime::new_with_logical_plan(
                test_identity(sql), catalog.clone(), catalog_input_relation_schema(&catalog).unwrap(),
                output, sql.into(), plan, logical,
            ).unwrap();
            let empty = runtime.checkpoint().unwrap();
            let limits = RuntimeResourceLimits {
                max_checkpoint_bytes: empty.state_payload.as_ref().unwrap().payload.len(),
                ..RuntimeResourceLimits::default()
            };
            let mut bounded = SingleKeySumCountRuntime::restore_with_limits(empty.clone(), limits).unwrap();
            let key = EpochIdempotencyKey::new("budget-1").unwrap();
            let input = purchases_input(&catalog, 0, 1, "alice", 10);
            let apply_err = bounded
                .apply_changes(1, key.clone(), vec![input.clone()])
                .expect_err("over-budget apply must fail");
            assert!(
                matches!(
                    apply_err,
                    StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                        | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. }
                ),
                "unexpected apply error: {apply_err}"
            );
            assert_eq!(bounded.checkpoint().unwrap(), empty);
            runtime.apply_changes(1, key, vec![input]).unwrap();
            let restore_err =
                SingleKeySumCountRuntime::restore_with_limits(runtime.checkpoint().unwrap(), limits)
                    .expect_err("lower restore limit must fail");
            assert!(
                matches!(
                    restore_err,
                    StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                        | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. }
                ),
                "unexpected restore error: {restore_err}"
            );
        }
    }

    fn purchases_catalog() -> VelorixRelationCatalogV1 {
        let relation_schema = VelorixRelationSchemaV1 {
            relation_id: "purchases".to_string(),
            relation_name: "purchases".to_string(),
            relation_version: "test.v1".to_string(),
            columns: vec![
                RelationColumnV1 {
                    column_id: "user_id".to_string(),
                    name: "user_id".to_string(),
                    logical_type: VelorixLogicalTypeV1::Utf8,
                    physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                    nullable: false,
                    ordinal: 0,
                    semantic_role: RelationSemanticRoleV1::Metadata,
                },
                RelationColumnV1 {
                    column_id: "amount".to_string(),
                    name: "amount".to_string(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 1,
                    semantic_role: RelationSemanticRoleV1::Metadata,
                },
                RelationColumnV1 {
                    column_id: "delta".to_string(),
                    name: "delta".to_string(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 2,
                    semantic_role: RelationSemanticRoleV1::Weight,
                },
            ],
            primary_key_column_ids: vec!["user_id".to_string()],
            weight_column_id: "delta".to_string(),
            allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
            event_time_column_id: None,
        };
        let schema_fingerprint =
            SchemaFingerprintV1::for_relation_schema(&relation_schema).unwrap();
        VelorixRelationCatalogV1 {
            relation_source: VelorixRelationSourceV1::SourceRelation,
            schema_version: RELATION_SCHEMA_VERSION_V1,
            relation_schema,
            schema_fingerprint: schema_fingerprint.clone(),
            datafusion_registration: DataFusionRegistrationV1 {
                name: "purchases".to_string(),
                mode: DataFusionRegistrationModeV1::Table,
            },
            incremental_relation: IncrementalRelationBindingV1 {
                relation_id: "purchases".to_string(),
                schema_fingerprint,
            },
            incremental_adapter: IncrementalAdapterBindingV1 {
                adapter_id: CATALOG_SINGLE_KEY_SUM_COUNT_INCREMENTAL_ADAPTER_ID.to_string(),
            },
        }
    }

    #[test]
    fn singleton_sum_and_count_alias_cannot_share_internal_state() {
        let mut catalog = purchases_catalog();
        catalog.relation_schema.columns[1].nullable = true;
        catalog.schema_fingerprint =
            SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
        catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
        let sql = "select sum(amount) as s, count(*) as \"__velorix_single_key_sum_qualifying_count_v1:s\" from purchases";
        let plan = validate_supported_view_sql(sql, &catalog).unwrap();
        let input = |amount, weight| {
            DeltaBatch::from_records(vec![DeltaRecord::new(
                DeltaKey::from_json(singleton_aggregate_key("state")),
                DeltaValue::from_json(serde_json::json!({"amount": amount})),
                weight,
            )])
        };
        let (state, _) = apply_filtered_single_key_aggregate_delta(
            &DeltaBatch::default(),
            &input(Value::Null, 1),
            &plan,
            &catalog,
        )
        .unwrap();
        let row = state.net_rows().unwrap().remove(0);
        let value = row.value.as_json().as_object().unwrap();
        assert_eq!(
            project_aggregate_value(value, &plan.aggregate_outputs[0]).unwrap(),
            Value::Null
        );
        assert_eq!(
            project_aggregate_value(value, &plan.aggregate_outputs[1]).unwrap(),
            serde_json::json!(1)
        );
        let (state, _) = apply_filtered_single_key_aggregate_delta(
            &state,
            &input(serde_json::json!(4), 1),
            &plan,
            &catalog,
        )
        .unwrap();
        let row = state.net_rows().unwrap().remove(0);
        let value = row.value.as_json().as_object().unwrap();
        assert_eq!(
            project_aggregate_value(value, &plan.aggregate_outputs[0]).unwrap(),
            serde_json::json!(4)
        );
        assert_eq!(
            project_aggregate_value(value, &plan.aggregate_outputs[1]).unwrap(),
            serde_json::json!(2)
        );
        let (state, _) = apply_filtered_single_key_aggregate_delta(
            &state,
            &input(serde_json::json!(4), -1),
            &plan,
            &catalog,
        )
        .unwrap();
        let row = state.net_rows().unwrap().remove(0);
        assert_eq!(
            project_aggregate_value(
                row.value.as_json().as_object().unwrap(),
                &plan.aggregate_outputs[0]
            )
            .unwrap(),
            Value::Null
        );
    }

    #[test]
    fn singleton_publication_initializes_each_aggregate() {
        let catalog = purchases_catalog();
        let mut plan =
            validate_supported_view_sql("select sum(amount) as total from purchases", &catalog)
                .unwrap();
        let grouped = validate_supported_view_sql(
            "select user_id, sum(amount) as total, count(*) as samples, min(amount) as minimum, max(amount) as maximum, avg(amount) as mean from purchases group by user_id",
            &catalog,
        )
        .unwrap();
        plan.aggregate_outputs = grouped.aggregate_outputs;
        let published = publish_aggregate_state(&DeltaBatch::default(), &plan).unwrap();
        let rows = published.net_rows().unwrap();
        assert_eq!(rows.len(), 1);
        let value = rows[0].value.as_json().as_object().unwrap();
        let projected = plan
            .aggregate_outputs
            .iter()
            .map(|aggregate| {
                (
                    aggregate.output_column_id.as_str(),
                    project_aggregate_value(value, aggregate).unwrap(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(projected["samples"], serde_json::json!(0));
        for name in ["total", "minimum", "maximum", "mean"] {
            assert_eq!(projected[name], Value::Null);
        }

        let input = |amount: Value, weight| {
            DeltaBatch::from_records(vec![DeltaRecord::new(
                DeltaKey::from_json(singleton_aggregate_key("state")),
                DeltaValue::from_json(serde_json::json!({"amount": amount})),
                weight,
            )])
        };
        let (state, _) = apply_filtered_single_key_aggregate_delta(
            &DeltaBatch::default(),
            &input(Value::Null, 1),
            &plan,
            &catalog,
        )
        .unwrap();
        let (state, _) = apply_filtered_single_key_aggregate_delta(
            &state,
            &input(serde_json::json!(4), 1),
            &plan,
            &catalog,
        )
        .unwrap();
        let rows = state.net_rows().unwrap();
        let value = rows[0].value.as_json().as_object().unwrap();
        for aggregate in &plan.aggregate_outputs {
            let expected = match aggregate.output_column_id.as_str() {
                "samples" => serde_json::json!(2),
                "mean" => serde_json::json!(4.0),
                _ => serde_json::json!(4),
            };
            assert_eq!(project_aggregate_value(value, aggregate).unwrap(), expected);
        }
        let (state, _) = apply_filtered_single_key_aggregate_delta(
            &state,
            &input(serde_json::json!(4), -1),
            &plan,
            &catalog,
        )
        .unwrap();
        let rows = state.net_rows().unwrap();
        let value = rows[0].value.as_json().as_object().unwrap();
        for aggregate in &plan.aggregate_outputs {
            let expected = if aggregate.output_column_id == "samples" {
                serde_json::json!(1)
            } else {
                Value::Null
            };
            assert_eq!(project_aggregate_value(value, aggregate).unwrap(), expected);
        }
        let (state, _) = apply_filtered_single_key_aggregate_delta(
            &state,
            &input(Value::Null, -1),
            &plan,
            &catalog,
        )
        .unwrap();
        let state =
            synchronize_filtered_aggregate_groups(&state, &DeltaBatch::default(), &plan, &catalog)
                .unwrap();
        assert!(state.net_rows().unwrap().is_empty());
        assert_eq!(publish_aggregate_state(&state, &plan).unwrap(), published);
    }

    #[test]
    fn keyless_global_sum_and_nonnumeric_count_empty_retract_restart() {
        use arrow::array::Float64Array;
        for (expression, grouped, numeric) in [
            ("sum(amount)", false, true),
            ("min(amount)", false, true),
            ("max(amount)", false, true),
            ("avg(amount)", false, true),
            ("count(*)", false, false),
            ("count(*)", true, false),
        ] {
            let mut catalog = purchases_catalog();
            catalog.relation_schema.primary_key_column_ids.clear();
            catalog.incremental_adapter.adapter_id =
                velorix_core::relation::CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into();
            let physical = if numeric {
                ArrowPhysicalTypeV1::Float64
            } else {
                ArrowPhysicalTypeV1::TimestampNanosecond { timezone: None }
            };
            catalog.relation_schema.columns[1].physical_arrow_type = physical;
            catalog.relation_schema.columns[1].logical_type = if numeric {
                VelorixLogicalTypeV1::Float64
            } else {
                VelorixLogicalTypeV1::Timestamp { timezone: None }
            };
            catalog.schema_fingerprint =
                SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
            catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
            let sql = if grouped {
                format!("select amount, user_id, {expression} as result from purchases group by amount, user_id")
            } else {
                format!("select {expression} as result from purchases")
            };
            let mut output = aggregate_output_schema("result", "unused");
            output.primary_key.clear();
            output.columns.clear();
            if grouped {
                output.primary_key = vec!["amount".into(), "user_id".into()];
                output.columns.extend([
                    ColumnSchema {
                        name: "amount".into(),
                        data_type: SqlDataType::Timestamp { timezone: None },
                        nullable: false,
                    },
                    ColumnSchema {
                        name: "user_id".into(),
                        data_type: SqlDataType::Utf8,
                        nullable: false,
                    },
                ]);
            }
            output.columns.push(ColumnSchema {
                name: "result".into(),
                data_type: if numeric {
                    SqlDataType::Float64
                } else {
                    SqlDataType::Int64
                },
                nullable: numeric,
            });
            let logical =
                lower_supported_view_sql_to_logical_plan(&sql, &catalog, &output).unwrap();
            let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
                &test_identity(&sql),
                std::slice::from_ref(&catalog),
                logical,
                &[catalog_input_relation_schema(&catalog).unwrap()],
                &[output],
            )
            .unwrap();
            let view = ScopedViewId {
                tenant_id: "tenant-a".into(),
                program_id: "program-purchases".into(),
                view_id: "purchases_by_user".into(),
            };
            let check_empty = |runtime: &dyn StandingProgramRuntime| {
                let page = runtime
                    .materialized_view_page(view.clone(), SnapshotPageRequest::default())
                    .unwrap();
                let batch = &page.batches[0];
                assert_eq!(batch.num_rows(), usize::from(!grouped));
                if !grouped {
                    if numeric {
                        assert!(batch.column(0).is_null(0));
                    } else {
                        assert_eq!(
                            batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap()
                                .value(0),
                            0
                        );
                    }
                }
            };
            check_empty(runtime.as_ref());
            let empty = runtime.checkpoint().unwrap();
            runtime = restore_standing_runtime(empty.clone()).unwrap();
            assert_eq!(runtime.checkpoint().unwrap(), empty);
            check_empty(runtime.as_ref());
            let input = |offset, weight| {
                let mut input = purchases_input(&catalog, offset, offset + 1, "same", 0);
                let (data_type, values): (DataType, arrow::array::ArrayRef) = if numeric {
                    (DataType::Float64, Arc::new(Float64Array::from(vec![2.5])))
                } else {
                    (
                        DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
                        Arc::new(TimestampNanosecondArray::from(vec![17])),
                    )
                };
                input.batches = vec![RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("user_id", DataType::Utf8, false),
                        Field::new("amount", data_type, false),
                        Field::new("delta", DataType::Int64, false),
                    ])),
                    vec![
                        Arc::new(StringArray::from(vec!["same"])),
                        values,
                        Arc::new(Int64Array::from(vec![weight])),
                    ],
                )
                .unwrap()];
                input
            };
            let inserted = runtime
                .apply_changes(
                    1,
                    EpochIdempotencyKey::new("global-1").unwrap(),
                    vec![input(0, 2)],
                )
                .unwrap();
            let values = inserted.output_batches[0].batches[0].column(if grouped { 2 } else { 0 });
            if numeric {
                assert_eq!(
                    values
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .value(0),
                    if expression == "sum(amount)" {
                        5.0
                    } else {
                        2.5
                    }
                );
            } else {
                assert_eq!(
                    values
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0),
                    2
                );
            }
            runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
            runtime
                .apply_changes(
                    2,
                    EpochIdempotencyKey::new("global-2").unwrap(),
                    vec![input(1, -2)],
                )
                .unwrap();
            check_empty(runtime.as_ref());
            let empty = runtime.checkpoint().unwrap();
            runtime = restore_standing_runtime(empty.clone()).unwrap();
            check_empty(runtime.as_ref());
            assert!(runtime
                .apply_changes(2, EpochIdempotencyKey::new("global-2").unwrap(), vec![])
                .unwrap()
                .output_deltas
                .is_empty());
            assert_eq!(runtime.checkpoint().unwrap(), empty);
        }
    }

    #[test]
    fn keyless_nullable_compound_aggregates_retract_replay_and_restart() {
        use arrow::array::{Date32Array, Float64Array};
        use serde_json::json;
        type Row = (
            Option<&'static str>,
            Option<i32>,
            Option<i64>,
            Option<f64>,
            i64,
        );
        let mut catalog = purchases_catalog();
        catalog.relation_schema.primary_key_column_ids.clear();
        catalog.incremental_adapter.adapter_id =
            velorix_core::relation::CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into();
        catalog.relation_schema.columns[0].nullable = true;
        catalog.relation_schema.columns[1].nullable = true;
        catalog.relation_schema.columns.extend([
            RelationColumnV1 {
                column_id: "observed_day".into(),
                name: "observed_day".into(),
                logical_type: VelorixLogicalTypeV1::Date,
                physical_arrow_type: ArrowPhysicalTypeV1::Date32,
                nullable: true,
                ordinal: 3,
                semantic_role: RelationSemanticRoleV1::Metadata,
            },
            RelationColumnV1 {
                column_id: "metric".into(),
                name: "metric".into(),
                logical_type: VelorixLogicalTypeV1::Float64,
                physical_arrow_type: ArrowPhysicalTypeV1::Float64,
                nullable: true,
                ordinal: 4,
                semantic_role: RelationSemanticRoleV1::Value,
            },
        ]);
        catalog.schema_fingerprint =
            SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
        catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
        let sql = "select observed_day, user_id, count(*) as samples, count(amount) as measured, sum(amount) as total, avg(metric) as mean, min(amount) as smallest, max(amount) as largest from purchases group by observed_day, user_id";
        let mut output = aggregate_output_schema("total", "samples");
        output.primary_key = vec!["observed_day".into(), "user_id".into()];
        output.columns = [
            ("observed_day", SqlDataType::Date, true),
            ("user_id", SqlDataType::Utf8, true),
            ("samples", SqlDataType::Int64, false),
            ("measured", SqlDataType::Int64, false),
            ("total", SqlDataType::Int64, true),
            ("mean", SqlDataType::Float64, true),
            ("smallest", SqlDataType::Int64, true),
            ("largest", SqlDataType::Int64, true),
        ]
        .into_iter()
        .map(|(name, data_type, nullable)| ColumnSchema {
            name: name.into(),
            data_type,
            nullable,
        })
        .collect();
        let logical = lower_supported_view_sql_to_logical_plan(sql, &catalog, &output).unwrap();
        let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
            &test_identity(sql),
            std::slice::from_ref(&catalog),
            logical,
            &[catalog_input_relation_schema(&catalog).unwrap()],
            &[output],
        )
        .unwrap();
        let input = |offset: u64, rows: &[Row]| {
            let mut input =
                purchases_input(&catalog, offset, offset + rows.len() as u64, "unused", 0);
            input.batches = vec![RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("user_id", DataType::Utf8, true),
                    Field::new("amount", DataType::Int64, true),
                    Field::new("delta", DataType::Int64, false),
                    Field::new("observed_day", DataType::Date32, true),
                    Field::new("metric", DataType::Float64, true),
                ])),
                vec![
                    Arc::new(StringArray::from(
                        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                    )),
                    Arc::new(Int64Array::from(
                        rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                    )),
                    Arc::new(Int64Array::from(
                        rows.iter().map(|r| r.4).collect::<Vec<_>>(),
                    )),
                    Arc::new(Date32Array::from(
                        rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                    )),
                    Arc::new(Float64Array::from(
                        rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                    )),
                ],
            )
            .unwrap()];
            input
        };
        let nullable_group = |commit: &EpochCommit| {
            let batch = &commit.output_batches[0].batches[0];
            let row = (0..batch.num_rows())
                .find(|row| batch.column(0).is_null(*row))
                .unwrap();
            (2..8)
                .map(|column| {
                    let array = batch.column(column);
                    if array.is_null(row) {
                        Value::Null
                    } else if column == 5 {
                        json!(array
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .unwrap()
                            .value(row))
                    } else {
                        json!(array
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .value(row))
                    }
                })
                .collect::<Vec<_>>()
        };
        let key = |epoch| EpochIdempotencyKey::new(format!("keyless-{epoch}")).unwrap();
        let commit = runtime
            .apply_changes(
                1,
                key(1),
                vec![input(
                    0,
                    &[
                        (None, None, Some(2), Some(1.5), 2),
                        (None, None, Some(6), Some(4.5), 1),
                        (None, None, None, None, 1),
                        (Some("z"), Some(1), Some(9), Some(10.0), 1),
                    ],
                )],
            )
            .unwrap();
        assert_eq!(
            nullable_group(&commit),
            vec![
                json!(4),
                json!(3),
                json!(10),
                json!(2.5),
                json!(2),
                json!(6)
            ]
        );
        let checkpoint = runtime.checkpoint().unwrap();
        let mut restored = restore_standing_runtime(checkpoint.clone()).unwrap();
        assert_eq!(restored.checkpoint().unwrap(), checkpoint);
        let replay = restored.apply_changes(1, key(1), vec![]).unwrap();
        assert!(replay.output_deltas.is_empty());
        assert_eq!(restored.checkpoint().unwrap(), checkpoint);
        let commit = restored
            .apply_changes(
                2,
                key(2),
                vec![input(
                    4,
                    &[
                        (None, None, Some(2), Some(1.5), -1),
                        (Some("z"), Some(0), Some(7), Some(8.0), 1),
                    ],
                )],
            )
            .unwrap();
        assert_eq!(
            nullable_group(&commit),
            vec![json!(3), json!(2), json!(8), json!(3.0), json!(2), json!(6)]
        );
        let checkpoint = restored.checkpoint().unwrap();
        assert!(restored
            .apply_changes(
                3,
                key(3),
                vec![input(6, &[(None, None, Some(2), Some(1.5), -4)])]
            )
            .is_err());
        assert_eq!(restored.checkpoint().unwrap(), checkpoint);
        let commit = restored
            .apply_changes(
                3,
                key(3),
                vec![input(
                    6,
                    &[
                        (None, None, Some(2), Some(1.5), -1),
                        (None, None, Some(6), Some(4.5), -1),
                    ],
                )],
            )
            .unwrap();
        assert_eq!(
            nullable_group(&commit),
            vec![
                json!(1),
                json!(0),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null
            ]
        );
        let checkpoint = restored.checkpoint().unwrap();
        assert_eq!(
            restore_standing_runtime(checkpoint.clone())
                .unwrap()
                .checkpoint()
                .unwrap(),
            checkpoint
        );
    }

    fn aggregate_output_schema(sum_name: &str, count_name: &str) -> RelationSchema {
        RelationSchema {
            relation_id: "purchases_by_user".to_string(),
            relation_name: "purchases_by_user".to_string(),
            relation_version: "test.v1".to_string(),
            schema_fingerprint: "test-output-schema-v1".to_string(),
            columns: vec![
                ColumnSchema {
                    name: "user_id".to_string(),
                    data_type: SqlDataType::Utf8,
                    nullable: false,
                },
                ColumnSchema {
                    name: sum_name.to_string(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
                ColumnSchema {
                    name: count_name.to_string(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
            ],
            primary_key: vec!["user_id".to_string()],
        }
    }

    fn purchases_input(
        catalog: &VelorixRelationCatalogV1,
        start_offset_inclusive: u64,
        end_offset_exclusive: u64,
        user_id: &str,
        amount: i64,
    ) -> RelationInputBatch {
        RelationInputBatch {
            encoding: RelationInputEncodingV1::SourceRelationV1,
            relation_id: catalog.relation_schema.relation_id.clone(),
            relation_version: catalog.relation_schema.relation_version.clone(),
            stream_id: "test-stream".to_string(),
            partition_id: 0,
            schema_fingerprint: catalog.schema_fingerprint.to_string(),
            start_offset_inclusive,
            end_offset_exclusive,
            event_time_watermark: None,
            batches: vec![RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("user_id", DataType::Utf8, false),
                    Field::new("amount", DataType::Int64, false),
                    Field::new("delta", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec![user_id])) as _,
                    Arc::new(Int64Array::from(vec![amount])) as _,
                    Arc::new(Int64Array::from(vec![1])) as _,
                ],
            )
            .unwrap()],
        }
    }

    fn test_identity(sql: &str) -> StandingProgramIdentity {
        StandingProgramIdentity {
            tenant_id: "tenant-a".to_string(),
            program_id: "program-purchases".to_string(),
            view_ids: vec!["purchases_by_user".to_string()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: format!("sha256:{}", "1".repeat(64)),
            output_schema_hash: format!("sha256:{}", "2".repeat(64)),
            planner_identity: "velorix-logical-view-planner@1".to_string(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: CRATE_NAME.to_string(),
                version: "0.1.0".to_string(),
            }],
            runtime_capabilities: vec!["materialized-view-runtime-v1".to_string()],
            runtime_compatibility: "velorix-materialized-view-runtime-v1".to_string(),
            checkpoint_codec_identity: "velorix-standing-program-checkpoint-v1".to_string(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        }
    }
}
