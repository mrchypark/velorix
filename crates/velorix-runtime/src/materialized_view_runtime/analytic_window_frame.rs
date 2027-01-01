//! Analytic window frame runtime (Phase 8.1).
//!
//! Materializes bounded ROWS window frames with navigation functions
//! (LAG/LEAD/FIRST_VALUE/LAST_VALUE/NTH_VALUE) over one partition column
//! and one non-null sortable order column with the primary key as the
//! deterministic tie-breaker. The frame is `ROWS BETWEEN k PRECEDING AND
//! k FOLLOWING` with constant k; outputs are computed from the per-partition
//! sorted row order each epoch (bounded affected rows per insert/retract
//! because the frame is bounded).

use super::*;
use std::sync::Arc;
use velorix_core::delta::encode_kv_ordered;

pub struct AnalyticWindowFrameRuntime {
    limits: RuntimeResourceLimits,
    identity: StandingProgramIdentity,
    catalog: VelorixRelationCatalogV1,
    input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedAnalyticWindowFramePlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    partitions: BTreeMap<String, BTreeMap<String, AnalyticFrameRow>>,
    key_partitions: BTreeMap<String, String>,
    partition_outputs: BTreeMap<String, DeltaBatch>,
    published_output_map: BTreeMap<String, DeltaRecord>,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    applied_epochs: BTreeMap<String, LogicalEpoch>,
    logical_epoch: LogicalEpoch,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AnalyticFrameRow {
    key: Value,
    partition_value: Value,
    order_value: Value,
    values: BTreeMap<String, Value>,
    weight: i64,
}

impl AnalyticWindowFrameRuntime {
    pub fn new_with_logical_plan_and_limits(
        identity: StandingProgramIdentity,
        catalog: VelorixRelationCatalogV1,
        input_schema: RelationSchema,
        output_schema: RelationSchema,
        plan: SupportedAnalyticWindowFramePlanV1,
        logical_plan: VelorixLogicalViewPlanV1,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        limits.validate()?;
        let view_sql = logical_plan.view_sql.clone();
        identity.validate()?;
        validate_builtin_runtime_identity(&identity)?;
        validate_view_sql_hash(&identity, view_sql.as_str())?;
        validate_logical_view_plan(&logical_plan).map_err(|_| {
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "logical_analytic_window_frame_plan",
            }
        })?;
        validate_analytic_frame_contract(&catalog, &input_schema, &output_schema, &plan)?;
        let compiled = validate_supported_analytic_window_frame_sql(view_sql.as_str(), &catalog)
            .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "analytic_window_frame_plan",
            })?;
        if compiled != plan {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "analytic_window_frame_plan",
            });
        }
        Ok(Self {
            limits,
            identity,
            catalog,
            input_schema,
            output_schema,
            view_sql,
            plan,
            logical_plan,
            partitions: BTreeMap::new(),
            key_partitions: BTreeMap::new(),
            partition_outputs: BTreeMap::new(),
            published_output_map: BTreeMap::new(),
            input_frontiers: Vec::new(),
            input_event_time_frontiers: Vec::new(),
            applied_epochs: BTreeMap::new(),
            logical_epoch: 0,
        })
    }

    fn published_output_batch(&self) -> DeltaBatch {
        DeltaBatch::from_records(self.published_output_map.values().cloned())
    }

    fn output_schema_fingerprint(&self) -> String {
        self.output_schema.schema_fingerprint.clone()
    }

    fn materialized_batch(&self) -> Result<RecordBatch, StandingProgramRuntimeError> {
        let mut rows: Vec<&DeltaRecord> = self.published_output_map.values().collect();
        rows.sort_by_cached_key(|r| encode_kv_ordered(r.key.as_json(), &Value::Null));
        materialized_generic_delta_refs_to_record_batch(&self.output_schema, rows)
    }

    fn materialized_page_batch(
        &self,
        page: SnapshotPageRequest,
    ) -> Result<(RecordBatch, Option<String>), StandingProgramRuntimeError> {
        let published_output = self.published_output_batch();
        materialized_generic_delta_page_batch(
            &self.output_schema,
            &published_output,
            self.logical_epoch,
            page,
        )
    }

    fn key_column(&self) -> Result<&RelationColumnV1, StandingProgramRuntimeError> {
        catalog_primary_key_column(&self.catalog)
    }

    fn order_column(&self) -> Result<&RelationColumnV1, StandingProgramRuntimeError> {
        catalog_column_by_id(&self.catalog, &self.plan.order_column_id)
    }

    fn recompute_partition(
        &self,
        partition_rows: &BTreeMap<String, AnalyticFrameRow>,
        expansion: &mut (usize, usize),
    ) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        if partition_rows.is_empty() {
            return Ok(DeltaBatch::default());
        }
        // Reserve the fixed cost before allocating either partition vector.
        let width = self
            .plan
            .output_column_id
            .len()
            .checked_add(std::mem::size_of::<DeltaRecord>())
            .and_then(|n| n.checked_add(std::mem::size_of::<(String, Value)>()))
            .ok_or_else(invalid_runtime_state)?;
        self.limits.charge_expansion(
            &mut expansion.0,
            &mut expansion.1,
            width,
            partition_rows.len(),
        )?;
        let key_column = self.key_column()?;
        let order_column = self.order_column()?;
        let mut rows: Vec<&AnalyticFrameRow> = partition_rows.values().collect();
        rows.sort_by(|left, right| {
            let ordering =
                compare_row_number_values(order_column, &left.order_value, &right.order_value);
            let ordering = if self.plan.order_descending {
                ordering.reverse()
            } else {
                ordering
            };
            ordering.then_with(|| compare_row_number_values(key_column, &left.key, &right.key))
        });
        let preceding = usize::try_from(self.plan.frame_preceding).unwrap_or(usize::MAX);
        let following = usize::try_from(self.plan.frame_following).unwrap_or(usize::MAX);
        let mut records = Vec::with_capacity(rows.len());
        let mut payload_rows = 0;
        for (index, row) in rows.iter().enumerate() {
            let start = index.saturating_sub(preceding);
            let end = (index + 1).saturating_add(following).min(rows.len());
            let value =
                self.navigation_value_with_sorted_partition(&rows, index, &rows[start..end])?;
            let output_key =
                if let Some(output_key_input_column_id) = &self.plan.output_key_input_column_id {
                    row.values
                        .get(output_key_input_column_id)
                        .ok_or_else(invalid_runtime_state)?
                } else {
                    &row.key
                };
            // Rows were counted above. Charge both borrowed scalars before
            // cloning: one large frame value can recur at every position.
            let bytes = frame_scalar_bytes(output_key)?
                .checked_add(frame_scalar_bytes(value)?)
                .ok_or_else(invalid_runtime_state)?;
            self.limits
                .charge_expansion(&mut expansion.0, &mut payload_rows, bytes, 1)?;
            let mut output = Map::new();
            output.insert(self.plan.output_column_id.clone(), value.clone());
            records.push(DeltaRecord::new(
                DeltaKey::from_json(output_key.clone()),
                DeltaValue::from_json(Value::Object(output)),
                1,
            ));
        }
        Ok(DeltaBatch::from_records(records))
    }

    fn rollback_dirty(
        partitions: &mut BTreeMap<String, BTreeMap<String, AnalyticFrameRow>>,
        key_partitions: &mut BTreeMap<String, String>,
        rollback_rows: BTreeMap<String, Option<(String, AnalyticFrameRow)>>,
    ) {
        for (key, old) in rollback_rows {
            if let Some(cur_p) = key_partitions.remove(&key) {
                if let Some(p_map) = partitions.get_mut(&cur_p) {
                    p_map.remove(&key);
                    if p_map.is_empty() {
                        partitions.remove(&cur_p);
                    }
                }
            }
            if let Some((old_p, old_row)) = old {
                key_partitions.insert(key.clone(), old_p.clone());
                partitions.entry(old_p).or_default().insert(key, old_row);
            }
        }
    }

    /// Computes the navigation function result for the current row using the
    /// already-sorted partition. LAG/LEAD use the full partition for global
    /// position lookup. FIRST_VALUE/LAST_VALUE/NTH_VALUE use the bounded
    /// frame slice to respect ROWS BETWEEN semantics.
    fn navigation_value_with_sorted_partition<'a>(
        &self,
        sorted_partition: &[&'a AnalyticFrameRow],
        index: usize,
        frame: &[&'a AnalyticFrameRow],
    ) -> Result<&'a Value, StandingProgramRuntimeError> {
        let target = match &self.plan.function {
            WindowNavigationFunctionV1::Lag { offset, .. } => usize::try_from(*offset)
                .ok()
                .and_then(|offset| index.checked_sub(offset))
                .and_then(|i| sorted_partition.get(i)),
            WindowNavigationFunctionV1::Lead { offset, .. } => usize::try_from(*offset)
                .ok()
                .and_then(|offset| index.checked_add(offset))
                .and_then(|i| sorted_partition.get(i)),
            WindowNavigationFunctionV1::FirstValue { .. } => frame.first(),
            WindowNavigationFunctionV1::LastValue { .. } => frame.last(),
            WindowNavigationFunctionV1::NthValue { n, .. } => usize::try_from(*n)
                .ok()
                .and_then(|n| n.checked_sub(1))
                .and_then(|i| frame.get(i)),
        };
        // A missing position is SQL NULL, not a missing output row. A missing
        // column on an actual target row, however, is malformed runtime state.
        let Some(&target) = target else {
            return Ok(&Value::Null);
        };
        target
            .values
            .get(frame_value_column_id(&self.plan))
            .ok_or_else(invalid_runtime_state)
    }
}

fn frame_scalar_bytes(value: &Value) -> Result<usize, StandingProgramRuntimeError> {
    match value {
        Value::String(text) => Ok(text.len()),
        Value::Null | Value::Bool(_) | Value::Number(_) => Ok(0),
        _ => Err(invalid_runtime_state()),
    }
}

impl StandingProgramRuntime for AnalyticWindowFrameRuntime {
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
        self.logical_epoch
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
        if logical_epoch <= self.logical_epoch {
            return Err(StandingProgramRuntimeError::NonMonotonicLogicalEpoch {
                current: self.logical_epoch,
                attempted: logical_epoch,
            });
        }

        let mut next_frontiers = self.input_frontiers.clone();
        let mut next_event_time_frontiers = self.input_event_time_frontiers.clone();
        let mut rollback_rows: BTreeMap<String, Option<(String, AnalyticFrameRow)>> =
            BTreeMap::new();
        // Journal the first image of each key across the entire epoch. No
        // frontier, cached partition output or epoch is committed in this scope.
        let mut output_rollback = Vec::new();
        let staged = (|| -> Result<_, StandingProgramRuntimeError> {
            let mut changes = BTreeMap::<String, Vec<DeltaRecord>>::new();
            for input in &input_changes {
                validate_input_matches_schema(input, &self.input_schema, "analytic_frame_input")?;
                let delta =
                    if let Some(empty_delta) = published_input_empty_delta(input, &self.catalog)? {
                        empty_delta
                    } else {
                        let columns = analytic_frame_input_column_ids(&self.plan, &self.catalog);
                        arrow_record_batches_to_key_multi_value_delta_batch(
                            &self.catalog,
                            &input.relation_id,
                            &input.relation_version,
                            &input.schema_fingerprint,
                            std::slice::from_ref(&self.plan.key_column_id),
                            &columns,
                            &input.batches,
                        )
                        .map_err(|_| {
                            StandingProgramRuntimeError::InvalidProgramIdentity {
                                field: "analytic_frame_input_batch",
                            }
                        })?
                    };
                for record in delta.net_rows().map_err(|_| invalid_runtime_state())? {
                    changes
                        .entry(canonical_json(record.key.as_json()))
                        .or_default()
                        .push(record);
                }
                advance_input_frontier(&mut next_frontiers, input)?;
                advance_input_event_time_frontier(&mut next_event_time_frontiers, input)?;
            }

            let mut dirty_partitions = BTreeSet::new();
            for (key, records) in changes {
                let old = if let Some(p) = self.key_partitions.get(&key).cloned() {
                    let rows = self
                        .partitions
                        .get_mut(&p)
                        .ok_or_else(invalid_runtime_state)?;
                    let row = rows.remove(&key).ok_or_else(invalid_runtime_state)?;
                    if rows.is_empty() {
                        self.partitions.remove(&p);
                    }
                    self.key_partitions.remove(&key);
                    dirty_partitions.insert(p.clone());
                    Some((p, row))
                } else {
                    None
                };
                let previous = rollback_rows.entry(key.clone()).or_insert(old);
                let Some(record) = corrected_input_image(
                    records,
                    previous
                        .as_ref()
                        .map(|(_, row)| (&row.key, &row.values, row.weight)),
                )?
                else {
                    continue;
                };
                if record.weight != 1 {
                    return Err(invalid_runtime_state());
                }
                let values = record
                    .value
                    .as_json()
                    .as_object()
                    .ok_or_else(invalid_runtime_state)?;
                let row = AnalyticFrameRow {
                    key: record.key.as_json().clone(),
                    partition_value: values
                        .get(&self.plan.partition_column_id)
                        .cloned()
                        .ok_or_else(invalid_runtime_state)?,
                    order_value: values
                        .get(&self.plan.order_column_id)
                        .cloned()
                        .ok_or_else(invalid_runtime_state)?,
                    values: values.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                    weight: record.weight,
                };
                let p = sql_equality_key(&row.partition_value);
                self.key_partitions.insert(key.clone(), p.clone());
                self.partitions
                    .entry(p.clone())
                    .or_default()
                    .insert(key, row);
                dirty_partitions.insert(p);
            }
            let mut delta_records = Vec::new();
            let mut next_partition_outputs = Vec::new();
            let mut expansion = (0, 0);
            for p in &dirty_partitions {
                let new_batch = match self.partitions.get(p) {
                    Some(rows) => self.recompute_partition(rows, &mut expansion)?,
                    None => DeltaBatch::default(),
                };
                let old_batch = self.partition_outputs.get(p).cloned().unwrap_or_default();
                let diff = old_batch
                    .diff(&new_batch)
                    .map_err(|_| invalid_runtime_state())?;
                delta_records.extend(diff.records().iter().cloned());
                next_partition_outputs.push((p.clone(), new_batch));
            }
            let output_delta = DeltaBatch::from_records(delta_records);
            output_rollback =
                apply_delta_to_keyed_map(&mut self.published_output_map, &output_delta)?;
            let batch = self.materialized_batch()?;
            Ok((next_partition_outputs, output_delta, batch))
        })();
        let (next_partition_outputs, output_delta, batch) = match staged {
            Ok(staged) => staged,
            Err(error) => {
                rollback_keyed_map(&mut self.published_output_map, output_rollback);
                Self::rollback_dirty(
                    &mut self.partitions,
                    &mut self.key_partitions,
                    rollback_rows,
                );
                return Err(error);
            }
        };
        let output_batches = vec![ViewOutputBatch {
            view_id: self.identity.view_ids[0].clone(),
            schema_fingerprint: self.output_schema_fingerprint(),
            batches: vec![batch],
        }];
        // Commit staged state
        for (p, batch) in next_partition_outputs {
            if batch.records().is_empty() {
                self.partition_outputs.remove(&p);
            } else {
                self.partition_outputs.insert(p, batch);
            }
        }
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
            logical_epoch: self.logical_epoch,
            schema_fingerprint: self.output_schema_fingerprint(),
            batches: vec![batch],
            next_page_token,
        })
    }

    fn checkpoint(&self) -> Result<RuntimeCheckpoint, StandingProgramRuntimeError> {
        let rows = self
            .partitions
            .values()
            .flat_map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())))
            .collect();
        let payload = AnalyticFrameCheckpointPayload {
            schema_version: CHECKPOINT_PAYLOAD_SCHEMA_VERSION,
            runtime_kind: ANALYTIC_FRAME_RUNTIME_KIND.to_string(),
            catalog: self.catalog.clone(),
            input_schema: self.input_schema.clone(),
            output_schema: self.output_schema.clone(),
            view_sql: self.view_sql.clone(),
            plan: self.plan.clone(),
            logical_plan: self.logical_plan.clone(),
            input_frontiers: self.input_frontiers.clone(),
            input_event_time_frontiers: self.input_event_time_frontiers.clone(),
            rows,
            published_output: self.published_output_batch(),
            applied_epochs: self
                .applied_epochs
                .iter()
                .map(|(idempotency_key, logical_epoch)| GenericAppliedEpoch {
                    idempotency_key: idempotency_key.clone(),
                    logical_epoch: *logical_epoch,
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

    fn restore(checkpoint: RuntimeCheckpoint) -> Result<Self, StandingProgramRuntimeError> {
        Self::restore_with_limits(checkpoint, RuntimeResourceLimits::default())
    }
}

impl AnalyticWindowFrameRuntime {
    pub(super) fn restore_with_limits(
        checkpoint: RuntimeCheckpoint,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        limits.validate()?;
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
        let payload: AnalyticFrameCheckpointPayload =
            velorix_core::arrow_state::from_state(&state_payload.payload)
                .map_err(|_| invalid_checkpoint())?;
        if payload.schema_version != CHECKPOINT_PAYLOAD_SCHEMA_VERSION
            || payload.runtime_kind != ANALYTIC_FRAME_RUNTIME_KIND
        {
            return Err(invalid_checkpoint());
        }
        validate_analytic_frame_contract(
            &payload.catalog,
            &payload.input_schema,
            &payload.output_schema,
            &payload.plan,
        )?;
        if payload.logical_epoch != checkpoint.logical_epoch
            || payload.input_frontiers != checkpoint.input_frontiers
            || payload.input_event_time_frontiers != checkpoint.input_event_time_frontiers
        {
            return Err(invalid_checkpoint());
        }
        validate_view_sql_hash(&checkpoint.identity, payload.view_sql.as_str())?;
        let compiled = validate_supported_analytic_window_frame_sql(
            payload.view_sql.as_str(),
            &payload.catalog,
        )
        .map_err(|_| invalid_checkpoint())?;
        if compiled != payload.plan {
            return Err(invalid_checkpoint());
        }
        let mut unmatched = BTreeMap::new();
        for row in payload.published_output.records() {
            let key = sql_equality_key(row.key.as_json());
            if row.weight != 1 || unmatched.insert(key, row).is_some() {
                return Err(invalid_checkpoint());
            }
        }
        let mut applied_epochs = payload
            .applied_epochs
            .into_iter()
            .map(|entry| (entry.idempotency_key, entry.logical_epoch))
            .collect();
        retain_recent_applied_epochs(&mut applied_epochs);
        let mut partitions: BTreeMap<String, BTreeMap<String, AnalyticFrameRow>> = BTreeMap::new();
        let mut key_partitions = BTreeMap::new();
        for (key, row) in payload.rows {
            if row.weight != 1
                || key != canonical_json(&row.key)
                || row.values.get(&payload.plan.partition_column_id) != Some(&row.partition_value)
                || row.values.get(&payload.plan.order_column_id) != Some(&row.order_value)
            {
                return Err(invalid_checkpoint());
            }
            let p = sql_equality_key(&row.partition_value);
            key_partitions.insert(key.clone(), p.clone());
            partitions.entry(p).or_default().insert(key, row);
        }
        let mut runtime = Self {
            limits,
            identity: checkpoint.identity,
            catalog: payload.catalog,
            input_schema: payload.input_schema,
            output_schema: payload.output_schema,
            view_sql: payload.view_sql,
            plan: payload.plan,
            logical_plan: payload.logical_plan,
            partitions,
            key_partitions,
            partition_outputs: BTreeMap::new(),
            published_output_map: BTreeMap::new(),
            input_frontiers: checkpoint.input_frontiers,
            input_event_time_frontiers: checkpoint.input_event_time_frontiers,
            applied_epochs,
            logical_epoch: checkpoint.logical_epoch,
        };
        // Page reads use published_output_map, but the next correction diffs
        // partition_outputs. Never resume with different baselines.
        if unmatched.len() != runtime.key_partitions.len() {
            return Err(invalid_checkpoint());
        }
        let mut expansion = (0, 0);
        for (p, p_rows) in &runtime.partitions {
            let batch = runtime
                .recompute_partition(p_rows, &mut expansion)
                .map_err(|error| match error {
                    StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "runtime_expansion_rows" | "runtime_expansion_bytes",
                    } => error,
                    _ => invalid_checkpoint(),
                })?;
            for row in batch.records() {
                let key = sql_equality_key(row.key.as_json());
                if unmatched.remove(&key) != Some(row) {
                    return Err(invalid_checkpoint());
                }
                runtime.published_output_map.insert(key, row.clone());
            }
            if !batch.records().is_empty() {
                runtime.partition_outputs.insert(p.clone(), batch);
            }
        }
        if !unmatched.is_empty() {
            return Err(invalid_checkpoint());
        }
        Ok(runtime)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AnalyticFrameCheckpointPayload {
    schema_version: u32,
    runtime_kind: String,
    catalog: VelorixRelationCatalogV1,
    input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedAnalyticWindowFramePlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    rows: BTreeMap<String, AnalyticFrameRow>,
    published_output: DeltaBatch,
    applied_epochs: Vec<GenericAppliedEpoch>,
    logical_epoch: LogicalEpoch,
}

pub(super) const ANALYTIC_FRAME_RUNTIME_KIND: &str = "analytic_window_frame";

fn analytic_frame_input_column_ids(
    plan: &SupportedAnalyticWindowFramePlanV1,
    catalog: &VelorixRelationCatalogV1,
) -> Vec<String> {
    let mut columns = BTreeSet::new();
    columns.insert(plan.partition_column_id.clone());
    columns.insert(plan.order_column_id.clone());
    columns.insert(frame_value_column_id(plan).to_string());
    if let Some(output_key_input_column_id) = &plan.output_key_input_column_id {
        columns.insert(output_key_input_column_id.clone());
    }
    let _ = catalog;
    columns.into_iter().collect()
}

fn frame_value_column_id(plan: &SupportedAnalyticWindowFramePlanV1) -> &str {
    match &plan.function {
        WindowNavigationFunctionV1::Lag {
            value_column_id, ..
        }
        | WindowNavigationFunctionV1::Lead {
            value_column_id, ..
        }
        | WindowNavigationFunctionV1::FirstValue { value_column_id }
        | WindowNavigationFunctionV1::LastValue { value_column_id }
        | WindowNavigationFunctionV1::NthValue {
            value_column_id, ..
        } => value_column_id,
    }
}

fn validate_analytic_frame_contract(
    catalog: &VelorixRelationCatalogV1,
    input_schema: &RelationSchema,
    output_schema: &RelationSchema,
    plan: &SupportedAnalyticWindowFramePlanV1,
) -> Result<(), StandingProgramRuntimeError> {
    if plan.schema_version != 1 {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "analytic_window_frame_contract",
        });
    }
    if plan.input_relation_id != catalog.relation_schema.relation_id {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "analytic_window_frame_contract",
        });
    }
    catalog_column(catalog, &plan.key_column_id)?;
    catalog_column(catalog, &plan.partition_column_id)?;
    catalog_column(catalog, &plan.order_column_id)?;
    let key = catalog_primary_key_column(catalog)?;
    let expected_input = catalog_input_relation_schema(catalog).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "analytic_window_frame_input_schema",
        }
    })?;
    if expected_input != *input_schema {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "analytic_window_frame_input_schema",
        });
    }
    let output_key_name = if plan.output_key_column_id.is_empty() {
        key.name.clone()
    } else {
        plan.output_key_column_id.clone()
    };
    let [output_key, value_column] = output_schema.columns.as_slice() else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "analytic_window_frame_output_schema",
        });
    };
    if output_key.name != output_key_name
        || output_key.nullable
        || output_key.data_type != sql_type_from_catalog_column(key)?
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "analytic_window_frame_output_schema",
        });
    }
    if value_column.name != plan.output_column_id {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "analytic_window_frame_output_schema",
        });
    }
    let value_type =
        sql_type_from_catalog_column(catalog_column(catalog, frame_value_column_id(plan))?)?;
    if value_column.data_type != value_type {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "analytic_window_frame_output_schema",
        });
    }
    Ok(())
}

use std::collections::VecDeque;
use velorix_core::view_plan::{
    validate_supported_ordered_window_sql, OrderedWindowFrameBoundV1, OrderedWindowFrameUnitsV1,
    OrderedWindowFrameV1, OrderedWindowFunctionV1, OrderedWindowOrderKeyV1, OrderedWindowQualifyV1,
    OrderedWindowQualifyValueV1, OrderedWindowSpecV1, SupportedOrderedWindowPlanV1,
};

pub(super) const ORDERED_WINDOW_RUNTIME_KIND: &str = "ordered_window";
const ORDERED_WINDOW_CHECKPOINT_SCHEMA_VERSION_V2: u32 = 2;
const MAX_INCREMENTAL_WINDOW_OFFSET: usize = 64;

mod raw_bytes_ipc {
    use serde::{de, Deserializer, Serializer};
    use std::fmt;

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(bytes)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        struct RawBytesVisitor;

        impl<'de> de::Visitor<'de> for RawBytesVisitor {
            type Value = Vec<u8>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("Arrow IPC bytes")
            }

            fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(v.to_vec())
            }

            fn visit_byte_buf<E: de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(v)
            }

            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::new();
                while let Some(b) = seq.next_element::<u8>()? {
                    out.push(b);
                }
                Ok(out)
            }
        }

        deserializer.deserialize_bytes(RawBytesVisitor)
    }
}

fn ordered_output_map_key(schema_version: u32, record: &DeltaRecord) -> Vec<u8> {
    if schema_version != 3 {
        velorix_core::delta::encode_key_ordered(record.key.as_json())
            .as_bytes()
            .to_vec()
    } else {
        encode_kv_ordered(record.key.as_json(), record.value.as_json())
            .as_bytes()
            .to_vec()
    }
}

type OrderedOutputJournal = Vec<(Vec<u8>, Option<DeltaRecord>)>;

fn apply_ordered_output_delta(
    map: &mut BTreeMap<Vec<u8>, DeltaRecord>,
    delta: &DeltaBatch,
    schema_version: u32,
) -> Result<OrderedOutputJournal, StandingProgramRuntimeError> {
    let mut journal = Vec::with_capacity(delta.records().len());
    let mut seen = BTreeSet::new();
    // Apply retractions before insertions so a keyed row update (old=-1, new=+1)
    // never transiently observes weight 2 regardless of record order in delta.
    for record in delta
        .records()
        .iter()
        .filter(|r| r.weight < 0)
        .chain(delta.records().iter().filter(|r| r.weight > 0))
    {
        let key = ordered_output_map_key(schema_version, record);
        if seen.insert(key.clone()) {
            journal.push((key.clone(), map.get(&key).cloned()));
        }
        let next_weight = map
            .get(&key)
            .map_or(0i64, |r| r.weight)
            .checked_add(record.weight)
            .ok_or_else(invalid_runtime_state)?;
        if next_weight == 0 {
            map.remove(&key);
        } else {
            if next_weight < 0 || (schema_version != 3 && next_weight > 1) {
                rollback_ordered_output_delta(map, journal);
                return Err(invalid_runtime_state());
            }
            map.insert(
                key,
                DeltaRecord::new(record.key.clone(), record.value.clone(), next_weight),
            );
        }
    }
    Ok(journal)
}

fn rollback_ordered_output_delta(
    map: &mut BTreeMap<Vec<u8>, DeltaRecord>,
    journal: OrderedOutputJournal,
) {
    for (key, previous) in journal.into_iter().rev() {
        match previous {
            Some(record) => {
                map.insert(key, record);
            }
            None => {
                map.remove(&key);
            }
        }
    }
}

fn canonical_published_output_hash(
    output_map: &BTreeMap<Vec<u8>, DeltaRecord>,
) -> Result<String, StandingProgramRuntimeError> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&(output_map.len() as u64).to_le_bytes());
    for (sort_key, record) in output_map {
        buf.extend_from_slice(&(sort_key.len() as u64).to_le_bytes());
        buf.extend_from_slice(sort_key);
        let bytes = serde_json::to_vec(record).map_err(|_| invalid_runtime_state())?;
        buf.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        buf.extend_from_slice(&bytes);
    }
    Ok(stable_bytes_hash(&buf))
}

fn is_scalar_order_encodable(ty: &ArrowPhysicalTypeV1) -> bool {
    matches!(
        ty,
        ArrowPhysicalTypeV1::Int8
            | ArrowPhysicalTypeV1::Int16
            | ArrowPhysicalTypeV1::Int32
            | ArrowPhysicalTypeV1::Int64
            | ArrowPhysicalTypeV1::UInt8
            | ArrowPhysicalTypeV1::UInt16
            | ArrowPhysicalTypeV1::UInt32
            | ArrowPhysicalTypeV1::UInt64
            | ArrowPhysicalTypeV1::Decimal128 { .. }
            | ArrowPhysicalTypeV1::Float32
            | ArrowPhysicalTypeV1::Float64
            | ArrowPhysicalTypeV1::Utf8
            | ArrowPhysicalTypeV1::Utf8View
            | ArrowPhysicalTypeV1::LargeUtf8
            | ArrowPhysicalTypeV1::DictionaryUtf8 { .. }
            | ArrowPhysicalTypeV1::JsonUtf8
            | ArrowPhysicalTypeV1::Boolean
            | ArrowPhysicalTypeV1::Date32
            | ArrowPhysicalTypeV1::Time64Nanosecond
            | ArrowPhysicalTypeV1::TimestampNanosecond { .. }
    )
}

fn encode_scalar_sort_bytes(
    column: &RelationColumnV1,
    val: &Value,
    out: &mut Vec<u8>,
) -> Result<(), StandingProgramRuntimeError> {
    match &column.physical_arrow_type {
        ArrowPhysicalTypeV1::Int8
        | ArrowPhysicalTypeV1::Int16
        | ArrowPhysicalTypeV1::Int32
        | ArrowPhysicalTypeV1::Int64
        | ArrowPhysicalTypeV1::Date32
        | ArrowPhysicalTypeV1::Time64Nanosecond
        | ArrowPhysicalTypeV1::TimestampNanosecond { .. }
        | ArrowPhysicalTypeV1::Decimal128 { .. } => {
            let v = val.as_i64().ok_or_else(invalid_runtime_state)?;
            out.extend_from_slice(&((v as u64) ^ (1u64 << 63)).to_be_bytes());
        }
        ArrowPhysicalTypeV1::UInt8
        | ArrowPhysicalTypeV1::UInt16
        | ArrowPhysicalTypeV1::UInt32
        | ArrowPhysicalTypeV1::UInt64 => {
            let v = val.as_u64().ok_or_else(invalid_runtime_state)?;
            out.extend_from_slice(&v.to_be_bytes());
        }
        ArrowPhysicalTypeV1::Float32 | ArrowPhysicalTypeV1::Float64 => {
            let mut f = val.as_f64().ok_or_else(invalid_runtime_state)?;
            if !f.is_finite() {
                return Err(invalid_runtime_state());
            }
            if f == 0.0 {
                f = 0.0;
            }
            let bits = f.to_bits();
            let ord = if (bits & (1u64 << 63)) != 0 {
                !bits
            } else {
                bits ^ (1u64 << 63)
            };
            out.extend_from_slice(&ord.to_be_bytes());
        }
        ArrowPhysicalTypeV1::Utf8
        | ArrowPhysicalTypeV1::Utf8View
        | ArrowPhysicalTypeV1::LargeUtf8
        | ArrowPhysicalTypeV1::DictionaryUtf8 { .. }
        | ArrowPhysicalTypeV1::JsonUtf8 => {
            let s = val.as_str().ok_or_else(invalid_runtime_state)?;
            for &b in s.as_bytes() {
                if b == 0x00 {
                    out.push(0x00);
                    out.push(0x01);
                } else {
                    out.push(b);
                }
            }
            out.push(0x00);
            out.push(0x00);
        }
        ArrowPhysicalTypeV1::Boolean => {
            let b = val.as_bool().ok_or_else(invalid_runtime_state)?;
            out.push(u8::from(b));
        }
        _ => return Err(invalid_runtime_state()),
    }
    Ok(())
}

fn encode_ordered_window_sort_key(
    order_columns: &[(&RelationColumnV1, &OrderedWindowOrderKeyV1)],
    key_columns: &[&RelationColumnV1],
    row: &OrderedWindowRow,
) -> Result<Vec<u8>, StandingProgramRuntimeError> {
    let mut out = Vec::with_capacity(32);
    let mut tmp = Vec::with_capacity(16);
    for (col, key) in order_columns {
        let val = row
            .values
            .get(&col.column_id)
            .ok_or_else(invalid_runtime_state)?;
        if val.is_null() {
            out.push(if key.nulls_first { 0x00 } else { 0x02 });
        } else {
            out.push(0x01);
            tmp.clear();
            encode_scalar_sort_bytes(col, val, &mut tmp)?;
            if key.descending {
                for b in &mut tmp {
                    *b = !*b;
                }
            }
            out.extend_from_slice(&tmp);
        }
    }
    for col in key_columns {
        let val = row
            .values
            .get(&col.column_id)
            .ok_or_else(invalid_runtime_state)?;
        if val.is_null() {
            out.push(0x01);
        } else {
            out.push(0x00);
            encode_scalar_sort_bytes(col, val, &mut out)?;
        }
    }
    Ok(out)
}

fn can_encode_ordered_rows_ipc(catalog: &VelorixRelationCatalogV1) -> bool {
    catalog.relation_schema.columns.iter().all(|column| {
        if column.column_id == catalog.relation_schema.weight_column_id {
            return matches!(column.physical_arrow_type, ArrowPhysicalTypeV1::Int64);
        }
        matches!(
            column.physical_arrow_type,
            ArrowPhysicalTypeV1::Int8
                | ArrowPhysicalTypeV1::Int16
                | ArrowPhysicalTypeV1::Int32
                | ArrowPhysicalTypeV1::Int64
                | ArrowPhysicalTypeV1::UInt8
                | ArrowPhysicalTypeV1::UInt16
                | ArrowPhysicalTypeV1::UInt32
                | ArrowPhysicalTypeV1::UInt64
                | ArrowPhysicalTypeV1::Float32
                | ArrowPhysicalTypeV1::Float64
                | ArrowPhysicalTypeV1::Boolean
                | ArrowPhysicalTypeV1::Utf8
                | ArrowPhysicalTypeV1::LargeUtf8
                | ArrowPhysicalTypeV1::Utf8View
                | ArrowPhysicalTypeV1::JsonUtf8
                | ArrowPhysicalTypeV1::Date32
                | ArrowPhysicalTypeV1::TimestampNanosecond { .. }
                | ArrowPhysicalTypeV1::Decimal128 { .. }
        )
    })
}

fn build_ordered_rows_column_array(
    column: &RelationColumnV1,
    rows: &[&OrderedWindowRow],
    is_weight: bool,
) -> Result<arrow::array::ArrayRef, StandingProgramRuntimeError> {
    use arrow::array::*;
    if is_weight {
        return Ok(Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.multiplicity),
        )));
    }
    macro_rules! opt_prim {
        ($arr:ty, $conv:expr) => {{
            let mut vals = Vec::with_capacity(rows.len());
            for row in rows {
                let v = row
                    .values
                    .get(&column.column_id)
                    .ok_or_else(invalid_runtime_state)?;
                if v.is_null() {
                    if !column.nullable {
                        return Err(invalid_runtime_state());
                    }
                    vals.push(None);
                } else {
                    vals.push(Some($conv(v)?));
                }
            }
            Ok(Arc::new(<$arr>::from(vals)))
        }};
    }
    match &column.physical_arrow_type {
        ArrowPhysicalTypeV1::Boolean => opt_prim!(BooleanArray, |v: &Value| v
            .as_bool()
            .ok_or_else(invalid_runtime_state)),
        ArrowPhysicalTypeV1::Int8 => opt_prim!(Int8Array, |v: &Value| v
            .as_i64()
            .and_then(|n| i8::try_from(n).ok())
            .ok_or_else(invalid_runtime_state)),
        ArrowPhysicalTypeV1::Int16 => opt_prim!(Int16Array, |v: &Value| v
            .as_i64()
            .and_then(|n| i16::try_from(n).ok())
            .ok_or_else(invalid_runtime_state)),
        ArrowPhysicalTypeV1::Int32 => opt_prim!(Int32Array, |v: &Value| v
            .as_i64()
            .and_then(|n| i32::try_from(n).ok())
            .ok_or_else(invalid_runtime_state)),
        ArrowPhysicalTypeV1::Int64 => opt_prim!(Int64Array, |v: &Value| v
            .as_i64()
            .ok_or_else(invalid_runtime_state)),
        ArrowPhysicalTypeV1::UInt8 => opt_prim!(UInt8Array, |v: &Value| v
            .as_u64()
            .and_then(|n| u8::try_from(n).ok())
            .ok_or_else(invalid_runtime_state)),
        ArrowPhysicalTypeV1::UInt16 => opt_prim!(UInt16Array, |v: &Value| v
            .as_u64()
            .and_then(|n| u16::try_from(n).ok())
            .ok_or_else(invalid_runtime_state)),
        ArrowPhysicalTypeV1::UInt32 => opt_prim!(UInt32Array, |v: &Value| v
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(invalid_runtime_state)),
        ArrowPhysicalTypeV1::UInt64 => opt_prim!(UInt64Array, |v: &Value| v
            .as_u64()
            .ok_or_else(invalid_runtime_state)),
        ArrowPhysicalTypeV1::Float32 => opt_prim!(Float32Array, |v: &Value| {
            let f = v.as_f64().ok_or_else(invalid_runtime_state)? as f32;
            if !f.is_finite() {
                return Err(invalid_runtime_state());
            }
            Ok(f)
        }),
        ArrowPhysicalTypeV1::Float64 => opt_prim!(Float64Array, |v: &Value| {
            let f = v.as_f64().ok_or_else(invalid_runtime_state)?;
            if !f.is_finite() {
                return Err(invalid_runtime_state());
            }
            Ok(f)
        }),
        ArrowPhysicalTypeV1::Date32 => opt_prim!(Date32Array, |v: &Value| v
            .as_i64()
            .and_then(|n| i32::try_from(n).ok())
            .ok_or_else(invalid_runtime_state)),
        ArrowPhysicalTypeV1::TimestampNanosecond { timezone } => {
            let mut vals = Vec::with_capacity(rows.len());
            for row in rows {
                let v = row
                    .values
                    .get(&column.column_id)
                    .ok_or_else(invalid_runtime_state)?;
                if v.is_null() {
                    if !column.nullable {
                        return Err(invalid_runtime_state());
                    }
                    vals.push(None);
                } else {
                    vals.push(Some(v.as_i64().ok_or_else(invalid_runtime_state)?));
                }
            }
            let arr = TimestampNanosecondArray::from(vals);
            let arr = match timezone {
                Some(tz) => arr.with_timezone(tz.clone()),
                None => arr,
            };
            Ok(Arc::new(arr))
        }
        ArrowPhysicalTypeV1::Decimal128 { precision, scale } => {
            let mut vals = Vec::with_capacity(rows.len());
            for row in rows {
                let v = row
                    .values
                    .get(&column.column_id)
                    .ok_or_else(invalid_runtime_state)?;
                if v.is_null() {
                    if !column.nullable {
                        return Err(invalid_runtime_state());
                    }
                    vals.push(None);
                } else {
                    let parsed = match v {
                        Value::String(s) => parse_decimal128(s, *precision, *scale),
                        Value::Number(n) => parse_decimal128(&n.to_string(), *precision, *scale),
                        _ => None,
                    }
                    .ok_or_else(invalid_runtime_state)?;
                    vals.push(Some(parsed));
                }
            }
            let arr = Decimal128Array::from(vals)
                .with_precision_and_scale(
                    *precision,
                    i8::try_from(*scale).map_err(|_| invalid_runtime_state())?,
                )
                .map_err(|_| invalid_runtime_state())?;
            Ok(Arc::new(arr))
        }
        ArrowPhysicalTypeV1::Utf8 | ArrowPhysicalTypeV1::JsonUtf8 => {
            let mut vals = Vec::with_capacity(rows.len());
            for row in rows {
                let v = row
                    .values
                    .get(&column.column_id)
                    .ok_or_else(invalid_runtime_state)?;
                if v.is_null() {
                    if !column.nullable {
                        return Err(invalid_runtime_state());
                    }
                    vals.push(None);
                } else {
                    vals.push(Some(v.as_str().ok_or_else(invalid_runtime_state)?));
                }
            }
            Ok(Arc::new(StringArray::from(vals)))
        }
        ArrowPhysicalTypeV1::LargeUtf8 => {
            let mut vals = Vec::with_capacity(rows.len());
            for row in rows {
                let v = row
                    .values
                    .get(&column.column_id)
                    .ok_or_else(invalid_runtime_state)?;
                if v.is_null() {
                    if !column.nullable {
                        return Err(invalid_runtime_state());
                    }
                    vals.push(None);
                } else {
                    vals.push(Some(v.as_str().ok_or_else(invalid_runtime_state)?));
                }
            }
            Ok(Arc::new(LargeStringArray::from(vals)))
        }
        ArrowPhysicalTypeV1::Utf8View => {
            let mut vals = Vec::with_capacity(rows.len());
            for row in rows {
                let v = row
                    .values
                    .get(&column.column_id)
                    .ok_or_else(invalid_runtime_state)?;
                if v.is_null() {
                    if !column.nullable {
                        return Err(invalid_runtime_state());
                    }
                    vals.push(None);
                } else {
                    vals.push(Some(v.as_str().ok_or_else(invalid_runtime_state)?));
                }
            }
            Ok(Arc::new(StringViewArray::from(vals)))
        }
        _ => Err(invalid_runtime_state()),
    }
}

fn encode_ordered_rows_ipc(
    catalog: &VelorixRelationCatalogV1,
    partitions: &BTreeMap<String, OrderedPartition>,
) -> Result<Vec<u8>, StandingProgramRuntimeError> {
    const CHUNK_ROWS: usize = 65_536;
    let all_rows: Vec<&OrderedWindowRow> = partitions.values().flat_map(|p| p.values()).collect();
    if all_rows.is_empty() {
        return Ok(Vec::new());
    }
    let arrow_schema = velorix_core::relation::datafusion_schema_from_catalog(catalog)
        .map_err(|_| invalid_runtime_state())?;
    let mut ipc = Vec::new();
    let options = arrow::ipc::writer::IpcWriteOptions::default()
        .try_with_compression(Some(arrow::ipc::CompressionType::ZSTD))
        .and_then(|o| o.try_with_compression_level(Some(3)))
        .map_err(|_| invalid_runtime_state())?;
    let mut writer =
        arrow::ipc::writer::StreamWriter::try_new_with_options(&mut ipc, &arrow_schema, options)
            .map_err(|_| invalid_runtime_state())?;
    for chunk in all_rows.chunks(CHUNK_ROWS) {
        let mut arrays = Vec::with_capacity(catalog.relation_schema.columns.len());
        for column in &catalog.relation_schema.columns {
            let is_weight = column.column_id == catalog.relation_schema.weight_column_id;
            arrays.push(build_ordered_rows_column_array(column, chunk, is_weight)?);
        }
        let batch = RecordBatch::try_new(arrow_schema.clone(), arrays)
            .map_err(|_| invalid_runtime_state())?;
        writer.write(&batch).map_err(|_| invalid_runtime_state())?;
    }
    writer.finish().map_err(|_| invalid_runtime_state())?;
    Ok(ipc)
}

fn decode_ordered_rows_ipc(
    catalog: &VelorixRelationCatalogV1,
    bytes: &[u8],
    max_rows_bytes: usize,
) -> Result<Vec<OrderedWindowRow>, StandingProgramRuntimeError> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    if bytes.len() > max_rows_bytes {
        return Err(invalid_checkpoint());
    }
    let reader = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .map_err(|_| invalid_checkpoint())?;
    let value_columns: Vec<&RelationColumnV1> = catalog
        .relation_schema
        .columns
        .iter()
        .filter(|c| c.column_id != catalog.relation_schema.weight_column_id)
        .collect();
    let weight_column = catalog_column_by_id(catalog, &catalog.relation_schema.weight_column_id)?;
    let mut out = Vec::new();
    for batch_result in reader {
        let batch = batch_result.map_err(|_| invalid_checkpoint())?;
        validate_record_batch_matches_catalog(catalog, &batch).map_err(|_| invalid_checkpoint())?;
        for row_idx in 0..batch.num_rows() {
            let mut values = Map::with_capacity(value_columns.len());
            for column in &value_columns {
                values.insert(
                    column.column_id.clone(),
                    super::two_input_join::typed_join_arrow_value(&batch, column, row_idx)
                        .map_err(|_| invalid_checkpoint())?,
                );
            }
            let multiplicity =
                super::two_input_join::typed_join_arrow_value(&batch, weight_column, row_idx)
                    .map_err(|_| invalid_checkpoint())?
                    .as_i64()
                    .ok_or_else(invalid_checkpoint)?;
            out.push(OrderedWindowRow {
                key: Value::Null,
                values,
                multiplicity,
            });
        }
    }
    Ok(out)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct OrderedWindowRow {
    key: Value,
    values: Map<String, Value>,
    #[serde(
        default = "ordered_single_occurrence",
        skip_serializing_if = "ordered_is_single_occurrence"
    )]
    multiplicity: i64,
}

fn ordered_single_occurrence() -> i64 {
    1
}
fn ordered_is_single_occurrence(count: &i64) -> bool {
    *count == 1
}

type OrderedPartition = BTreeMap<String, OrderedWindowRow>;

/// Prefix counts map sorted row boundaries to a borrowed, null-free slice.
/// Built for one IGNORE NULLS output at a time; never copy the payload here.
struct NonNullFrameIndex<'a> {
    offsets: Vec<usize>,
    values: Vec<&'a Value>,
}

impl<'a> NonNullFrameIndex<'a> {
    fn build(
        column: impl ExactSizeIterator<Item = Option<&'a Value>>,
    ) -> Result<Self, StandingProgramRuntimeError> {
        let mut offsets = Vec::with_capacity(column.len() + 1);
        let mut values = Vec::new();
        offsets.push(0);
        for value in column {
            let value = value.ok_or_else(invalid_runtime_state)?;
            if !value.is_null() {
                values.push(value);
            }
            offsets.push(values.len());
        }
        Ok(Self { offsets, values })
    }

    fn frame(&self, start: usize, end: usize) -> &[&'a Value] {
        self.values
            .get(self.offsets[start]..self.offsets[end])
            .unwrap_or_default()
    }
}

/// Native ordered state: all ages remain mutable. Only partitions touched by an
/// epoch are sorted/evaluated; queries read the committed materialized output.
/// ponytail: partition updates cost O(n log n + n * outputs), with O(n) retained
/// state; publishing snapshots/delta consolidation additionally scans the output.
/// Add an ordered prefix index/spill when large partitions require it.
#[derive(Clone)]
pub struct OrderedWindowRuntime {
    limits: RuntimeResourceLimits,
    suppress_apply_snapshot: bool,
    identity: StandingProgramIdentity,
    catalog: VelorixRelationCatalogV1,
    input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedOrderedWindowPlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    partitions: BTreeMap<String, OrderedPartition>,
    key_partitions: BTreeMap<String, String>,
    partition_order: BTreeMap<String, BTreeSet<(Vec<u8>, String)>>,
    partition_outputs: BTreeMap<String, DeltaBatch>,
    published_output_map: BTreeMap<Vec<u8>, DeltaRecord>,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    applied_epochs: BTreeMap<String, LogicalEpoch>,
    logical_epoch: LogicalEpoch,
}

impl OrderedWindowRuntime {
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_logical_plan_and_limits(
        identity: StandingProgramIdentity,
        catalog: VelorixRelationCatalogV1,
        input_schema: RelationSchema,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedOrderedWindowPlanV1,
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
        runtime.checkpoint()?;
        Ok(runtime)
    }

    fn row_key(&self, values: &Map<String, Value>) -> Result<Value, StandingProgramRuntimeError> {
        if self.plan.schema_version == 3 {
            return Ok(Value::Object(values.clone()));
        }
        let keys = self
            .catalog
            .relation_schema
            .primary_key_column_ids
            .iter()
            .map(|id| values.get(id).cloned().ok_or_else(invalid_runtime_state))
            .collect::<Result<Vec<_>, _>>()?;
        if self.plan.schema_version == 1 {
            keys.into_iter().next().ok_or_else(invalid_runtime_state)
        } else {
            Ok(Value::Array(keys))
        }
    }

    fn row_identity(&self, key: &Value) -> String {
        if self.plan.schema_version != 3 {
            sql_equality_key(key)
        } else {
            velorix_core::delta::encode_key_ordered(key)
                .as_bytes()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect()
        }
    }

    pub fn new_with_logical_plan(
        identity: StandingProgramIdentity,
        catalog: VelorixRelationCatalogV1,
        input_schema: RelationSchema,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedOrderedWindowPlanV1,
        logical_plan: VelorixLogicalViewPlanV1,
    ) -> Result<Self, StandingProgramRuntimeError> {
        identity.validate()?;
        validate_builtin_runtime_identity(&identity)?;
        validate_view_sql_hash(&identity, &view_sql)?;
        validate_logical_view_plan(&logical_plan).map_err(|_| invalid_runtime_state())?;
        if validate_supported_ordered_window_sql(&view_sql, &catalog)
            .map_err(|_| invalid_runtime_state())?
            != plan
            || !matches!(&logical_plan.execution,
                VelorixLogicalViewExecutionV1::OrderedWindows { plan: logical } if **logical == plan)
        {
            return Err(invalid_runtime_state());
        }
        validate_ordered_window_contract(&catalog, &input_schema, &output_schema, &plan)?;
        let expected = velorix_core::view_plan::lower_supported_ordered_window_sql_to_logical_plan(
            &view_sql,
            &catalog,
            &output_schema,
        )
        .map_err(|_| invalid_runtime_state())?;
        if logical_plan != expected {
            return Err(invalid_runtime_state());
        }
        Ok(Self {
            identity,
            catalog,
            input_schema,
            output_schema,
            view_sql,
            plan,
            logical_plan,
            partitions: BTreeMap::new(),
            limits: RuntimeResourceLimits::default(),
            suppress_apply_snapshot: false,
            key_partitions: BTreeMap::new(),
            partition_order: BTreeMap::new(),
            partition_outputs: BTreeMap::new(),
            published_output_map: BTreeMap::new(),
            input_frontiers: Vec::new(),
            input_event_time_frontiers: Vec::new(),
            applied_epochs: BTreeMap::new(),
            logical_epoch: 0,
        })
    }

    fn partition_id_for_cols(
        column_ids: &[String],
        values: &Map<String, Value>,
    ) -> Result<String, StandingProgramRuntimeError> {
        let values = column_ids
            .iter()
            .map(|id| values.get(id).cloned().ok_or_else(invalid_runtime_state))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(sql_equality_key(&Value::Array(values)))
    }

    fn partition_id(
        &self,
        values: &Map<String, Value>,
    ) -> Result<String, StandingProgramRuntimeError> {
        Self::partition_id_for_cols(&self.plan.partition_column_ids, values)
    }

    fn has_cross_partition_specs(&self) -> bool {
        self.plan.outputs.iter().any(|o| {
            o.window_spec
                .as_ref()
                .is_some_and(|s| s.partition_column_ids != self.plan.partition_column_ids)
        })
    }

    fn evaluate_all_partitions_cross_spec(
        &self,
        partitions: &BTreeMap<String, &OrderedPartition>,
        expansion: &mut (usize, usize),
    ) -> Result<BTreeMap<String, DeltaBatch>, StandingProgramRuntimeError> {
        let key_columns = self
            .catalog
            .relation_schema
            .primary_key_column_ids
            .iter()
            .map(|id| catalog_column_by_id(&self.catalog, id))
            .collect::<Result<Vec<_>, _>>()?;
        let mut all_rows: Vec<&OrderedWindowRow> = Vec::new();
        let mut primary_ranges: Vec<(String, std::ops::Range<usize>)> = Vec::new();
        for (partition_key, partition) in partitions {
            let start = all_rows.len();
            for row in partition.values() {
                let copies = usize::try_from(row.multiplicity)
                    .ok()
                    .filter(|c| *c > 0)
                    .ok_or_else(invalid_runtime_state)?;
                let width = serde_json::to_vec(&row.values)
                    .map_err(|_| invalid_runtime_state())?
                    .len()
                    .checked_add(std::mem::size_of::<OrderedWindowRow>())
                    .ok_or_else(invalid_runtime_state)?;
                self.limits
                    .charge_expansion(&mut expansion.0, &mut expansion.1, width, copies)?;
                all_rows.extend(std::iter::repeat_n(row, copies));
            }
            primary_ranges.push((partition_key.clone(), start..all_rows.len()));
        }
        let mut all_values = vec![Map::new(); all_rows.len()];
        for projection in &self.plan.projections {
            for (index, row) in all_rows.iter().enumerate() {
                let value = row
                    .values
                    .get(&projection.input_column_id)
                    .ok_or_else(invalid_runtime_state)?;
                let value =
                    self.clone_output_value(&projection.output_column_id, value, expansion)?;
                all_values[index].insert(projection.output_column_id.clone(), value);
            }
        }
        let primary_spec = self.primary_window_spec();
        for (_, range) in &primary_ranges {
            if !range.is_empty() {
                self.evaluate_outputs_for_spec(
                    &all_rows[range.clone()],
                    &primary_spec,
                    &key_columns,
                    None,
                    &mut all_values[range.clone()],
                    expansion,
                )?;
            }
        }
        let mut extra_specs = Vec::<OrderedWindowSpecV1>::new();
        for output in &self.plan.outputs {
            if let Some(spec) = &output.window_spec {
                if !extra_specs.contains(spec) {
                    extra_specs.push(spec.clone());
                }
            }
        }
        for spec in &extra_specs {
            let mut groups: BTreeMap<String, Vec<usize>> = BTreeMap::new();
            for (idx, row) in all_rows.iter().enumerate() {
                let p = Self::partition_id_for_cols(&spec.partition_column_ids, &row.values)?;
                groups.entry(p).or_default().push(idx);
            }
            for indices in groups.into_values() {
                let sub_rows: Vec<&OrderedWindowRow> =
                    indices.iter().map(|&i| all_rows[i]).collect();
                let mut sub_values = vec![Map::new(); sub_rows.len()];
                self.evaluate_outputs_for_spec(
                    &sub_rows,
                    spec,
                    &key_columns,
                    Some(spec),
                    &mut sub_values,
                    expansion,
                )?;
                for (orig_idx, map) in indices.into_iter().zip(sub_values) {
                    all_values[orig_idx].extend(map);
                }
            }
        }
        let mut out = BTreeMap::new();
        for (partition_key, range) in primary_ranges {
            let batch =
                self.emit_partition_records(&all_rows[range.clone()], all_values[range].to_vec())?;
            out.insert(partition_key, batch);
        }
        Ok(out)
    }

    fn clone_output_value(
        &self,
        name: &str,
        value: &Value,
        expansion: &mut (usize, usize),
    ) -> Result<Value, StandingProgramRuntimeError> {
        // Ordered scalar outputs never contain JSON containers; charge before cloning strings.
        let payload_bytes = match value {
            Value::String(value) => value.len(),
            Value::Null | Value::Bool(_) | Value::Number(_) => 0,
            _ => return Err(invalid_runtime_state()),
        };
        let width = payload_bytes
            .checked_add(name.len())
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<(String, Value)>()))
            .ok_or_else(invalid_runtime_state)?;
        let mut alias_count = 0;
        self.limits
            .charge_expansion(&mut expansion.0, &mut alias_count, width, 1)?;
        Ok(value.clone())
    }

    fn evaluate_partition(
        &self,
        partition: &OrderedPartition,
        expansion: &mut (usize, usize),
    ) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let key_columns = self
            .catalog
            .relation_schema
            .primary_key_column_ids
            .iter()
            .map(|id| catalog_column_by_id(&self.catalog, id))
            .collect::<Result<Vec<_>, _>>()?;
        let count = partition.values().try_fold(0usize, |count, row| {
            let copies = usize::try_from(row.multiplicity)
                .ok()
                .filter(|copies| *copies > 0)
                .ok_or_else(invalid_runtime_state)?;
            let width = serde_json::to_vec(&row.values)
                .map_err(|_| invalid_runtime_state())?
                .len()
                .checked_add(std::mem::size_of::<OrderedWindowRow>())
                .ok_or_else(invalid_runtime_state)?;
            self.limits
                .charge_expansion(&mut expansion.0, &mut expansion.1, width, copies)?;
            count.checked_add(copies).ok_or_else(invalid_runtime_state)
        })?;
        let mut rows = Vec::with_capacity(count);
        for row in partition.values() {
            // Occurrences occupy ordinals 0..multiplicity; retractions remove the suffix.
            rows.extend(std::iter::repeat_n(row, row.multiplicity as usize));
        }
        let primary_spec = self.primary_window_spec();
        let mut values = vec![Map::new(); rows.len()];
        for projection in &self.plan.projections {
            for (index, row) in rows.iter().enumerate() {
                let value = row
                    .values
                    .get(&projection.input_column_id)
                    .ok_or_else(invalid_runtime_state)?;
                let value =
                    self.clone_output_value(&projection.output_column_id, value, expansion)?;
                values[index].insert(projection.output_column_id.clone(), value);
            }
        }
        self.evaluate_outputs_for_spec(
            &rows,
            &primary_spec,
            &key_columns,
            None,
            &mut values,
            expansion,
        )?;
        let mut extra_specs = Vec::<OrderedWindowSpecV1>::new();
        for output in &self.plan.outputs {
            if let Some(spec) = &output.window_spec {
                if spec.partition_column_ids == self.plan.partition_column_ids
                    && !extra_specs.contains(spec)
                {
                    extra_specs.push(spec.clone());
                }
            }
        }
        for spec in &extra_specs {
            self.evaluate_outputs_for_spec(
                &rows,
                spec,
                &key_columns,
                Some(spec),
                &mut values,
                expansion,
            )?;
        }
        self.emit_partition_records(&rows, values)
    }

    fn primary_window_spec(&self) -> OrderedWindowSpecV1 {
        let mut order_by = Vec::new();
        if !self.plan.order_column_id.is_empty() {
            let nulls_first = self
                .plan
                .order_nulls_first
                .unwrap_or(self.plan.order_descending);
            order_by.push(OrderedWindowOrderKeyV1 {
                column_id: self.plan.order_column_id.clone(),
                descending: self.plan.order_descending,
                nulls_first,
            });
            order_by.extend(self.plan.extra_order_by.iter().cloned());
        }
        OrderedWindowSpecV1 {
            partition_column_ids: self.plan.partition_column_ids.clone(),
            order_by,
        }
    }

    fn compare_spec_order_keys(
        order_columns: &[(&RelationColumnV1, &OrderedWindowOrderKeyV1)],
        left: &OrderedWindowRow,
        right: &OrderedWindowRow,
    ) -> Ordering {
        for (col, key) in order_columns {
            let l = &left.values[&key.column_id];
            let r = &right.values[&key.column_id];
            let ord = match (l.is_null(), r.is_null()) {
                (true, true) => Ordering::Equal,
                (true, false) => {
                    if key.nulls_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (false, true) => {
                    if key.nulls_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                (false, false) => {
                    let o = compare_row_number_values(col, l, r);
                    if key.descending {
                        o.reverse()
                    } else {
                        o
                    }
                }
            };
            if !ord.is_eq() {
                return ord;
            }
        }
        Ordering::Equal
    }

    fn compare_pk_tie_breaker(
        key_columns: &[&RelationColumnV1],
        left: &OrderedWindowRow,
        right: &OrderedWindowRow,
    ) -> Ordering {
        key_columns
            .iter()
            .map(|column| {
                let l = &left.values[&column.column_id];
                let r = &right.values[&column.column_id];
                l.is_null()
                    .cmp(&r.is_null())
                    .then_with(|| compare_row_number_values(column, l, r))
            })
            .find(|order| !order.is_eq())
            .unwrap_or(Ordering::Equal)
    }

    fn evaluate_outputs_for_spec(
        &self,
        rows_in: &[&OrderedWindowRow],
        spec: &OrderedWindowSpecV1,
        key_columns: &[&RelationColumnV1],
        filter_spec_match: Option<&OrderedWindowSpecV1>,
        values: &mut [Map<String, Value>],
        expansion: &mut (usize, usize),
    ) -> Result<(), StandingProgramRuntimeError> {
        let order_columns = spec
            .order_by
            .iter()
            .map(|k| Ok((catalog_column_by_id(&self.catalog, &k.column_id)?, k)))
            .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?;

        let mut perm: Vec<usize> = (0..rows_in.len()).collect();
        perm.sort_by(|&li, &ri| {
            let left = rows_in[li];
            let right = rows_in[ri];
            Self::compare_spec_order_keys(&order_columns, left, right)
                .then_with(|| Self::compare_pk_tie_breaker(key_columns, left, right))
                .then_with(|| li.cmp(&ri))
        });

        let sorted_rows: Vec<&OrderedWindowRow> = perm.iter().map(|&i| rows_in[i]).collect();
        let n = sorted_rows.len();
        let index_non_nulls = |column: &str, ignore: bool| {
            ignore
                .then(|| NonNullFrameIndex::build(sorted_rows.iter().map(|r| r.values.get(column))))
                .transpose()
        };

        // Precompute peer group boundaries [peer_start, peer_end)
        let mut peer_starts = vec![0usize; n];
        let mut peer_ends = vec![0usize; n];
        let mut i = 0;
        while i < n {
            let mut j = i + 1;
            while j < n
                && Self::compare_spec_order_keys(&order_columns, sorted_rows[i], sorted_rows[j])
                    == Ordering::Equal
            {
                j += 1;
            }
            for k in i..j {
                peer_starts[k] = i;
                peer_ends[k] = j;
            }
            i = j;
        }

        let frame_bounds = |frame: &OrderedWindowFrameV1, idx: usize| -> (usize, usize) {
            match frame.units {
                OrderedWindowFrameUnitsV1::Rows => {
                    let start = match frame.start {
                        OrderedWindowFrameBoundV1::UnboundedPreceding => 0,
                        OrderedWindowFrameBoundV1::Preceding(k) => {
                            idx.saturating_sub(usize::try_from(k).unwrap_or(usize::MAX))
                        }
                        OrderedWindowFrameBoundV1::CurrentRow => idx,
                        OrderedWindowFrameBoundV1::Following(k) => {
                            idx.saturating_add(usize::try_from(k).unwrap_or(usize::MAX))
                        }
                        OrderedWindowFrameBoundV1::UnboundedFollowing => n,
                    };
                    let end = match frame.end {
                        OrderedWindowFrameBoundV1::UnboundedPreceding => 0,
                        OrderedWindowFrameBoundV1::Preceding(k) => {
                            let off = usize::try_from(k).unwrap_or(usize::MAX);
                            if idx < off {
                                0
                            } else {
                                idx - off + 1
                            }
                        }
                        OrderedWindowFrameBoundV1::CurrentRow => idx + 1,
                        OrderedWindowFrameBoundV1::Following(k) => idx
                            .saturating_add(usize::try_from(k).unwrap_or(usize::MAX))
                            .saturating_add(1)
                            .min(n),
                        OrderedWindowFrameBoundV1::UnboundedFollowing => n,
                    };
                    (start.min(n), end.min(n))
                }
                OrderedWindowFrameUnitsV1::Range => {
                    let start = match frame.start {
                        OrderedWindowFrameBoundV1::UnboundedPreceding => 0,
                        OrderedWindowFrameBoundV1::CurrentRow => peer_starts[idx],
                        OrderedWindowFrameBoundV1::UnboundedFollowing => n,
                        _ => 0,
                    };
                    let end = match frame.end {
                        OrderedWindowFrameBoundV1::UnboundedPreceding => 0,
                        OrderedWindowFrameBoundV1::CurrentRow => peer_ends[idx],
                        OrderedWindowFrameBoundV1::UnboundedFollowing => n,
                        _ => n,
                    };
                    (start, end)
                }
            }
        };

        for output in &self.plan.outputs {
            if let Some(target_spec) = filter_spec_match {
                let out_spec = output.window_spec.as_ref().unwrap_or(target_spec);
                if output.window_spec.is_some() && out_spec != target_spec {
                    continue;
                }
                if output.window_spec.is_none() && target_spec != &self.primary_window_spec() {
                    continue;
                }
            } else if output.window_spec.is_some() {
                continue;
            }
            let primary_spec_for_legacy = self.primary_window_spec();
            let _ = primary_spec_for_legacy;

            let mut computed = Vec::with_capacity(n);
            match &output.function {
                OrderedWindowFunctionV1::Lag {
                    value_column_id,
                    offset,
                } => {
                    for index in 0..n {
                        let v = usize::try_from(*offset)
                            .ok()
                            .and_then(|off| index.checked_sub(off))
                            .and_then(|t| sorted_rows.get(t))
                            .and_then(|row| row.values.get(value_column_id))
                            .unwrap_or(&Value::Null);
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            v,
                            expansion,
                        )?);
                    }
                }
                OrderedWindowFunctionV1::LagWithDefault {
                    value_column_id,
                    offset,
                    default_value,
                } => {
                    for index in 0..n {
                        let v = usize::try_from(*offset)
                            .ok()
                            .and_then(|off| index.checked_sub(off))
                            .and_then(|t| sorted_rows.get(t))
                            .and_then(|row| row.values.get(value_column_id))
                            .unwrap_or(default_value);
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            v,
                            expansion,
                        )?);
                    }
                }
                OrderedWindowFunctionV1::Lead {
                    value_column_id,
                    offset,
                    default_value,
                } => {
                    let fallback = default_value.as_ref().unwrap_or(&Value::Null);
                    for index in 0..n {
                        let v = usize::try_from(*offset)
                            .ok()
                            .and_then(|off| index.checked_add(off))
                            .and_then(|t| sorted_rows.get(t))
                            .and_then(|row| row.values.get(value_column_id))
                            .unwrap_or(fallback);
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            v,
                            expansion,
                        )?);
                    }
                }
                OrderedWindowFunctionV1::SumFloat64 {
                    value_column_id,
                    rows: row_frame,
                    preceding,
                } => {
                    let mut prefixes = Vec::with_capacity(n + 1);
                    let mut sum = 0.0;
                    let mut count = 0u64;
                    prefixes.push(Value::Null);
                    for row in &sorted_rows {
                        let value = row
                            .values
                            .get(value_column_id)
                            .ok_or_else(invalid_runtime_state)?;
                        if !value.is_null() {
                            sum += value.as_f64().ok_or_else(invalid_runtime_state)?;
                            if !sum.is_finite() {
                                return Err(invalid_runtime_state());
                            }
                            count = count.checked_add(1).ok_or_else(invalid_runtime_state)?;
                        }
                        prefixes.push(if count == 0 {
                            Value::Null
                        } else {
                            Value::from(sum)
                        });
                    }
                    for (index, &peer_end) in peer_ends.iter().enumerate() {
                        let end = if *row_frame {
                            usize::try_from(*preceding)
                                .ok()
                                .and_then(|p| (index + 1).checked_sub(p))
                                .unwrap_or(0)
                        } else {
                            peer_end
                        };
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            &prefixes[end],
                            expansion,
                        )?);
                    }
                }
                OrderedWindowFunctionV1::RowNumber => {
                    for index in 0..n {
                        let v = Value::from((index + 1) as i64);
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            &v,
                            expansion,
                        )?);
                    }
                }
                OrderedWindowFunctionV1::Rank => {
                    for &peer_start in &peer_starts {
                        let v = Value::from((peer_start + 1) as i64);
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            &v,
                            expansion,
                        )?);
                    }
                }
                OrderedWindowFunctionV1::DenseRank => {
                    let mut dense = 0i64;
                    for (index, &peer_start) in peer_starts.iter().enumerate() {
                        if index == 0 || peer_start == index {
                            dense += 1;
                        }
                        let v = Value::from(dense);
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            &v,
                            expansion,
                        )?);
                    }
                }
                OrderedWindowFunctionV1::PercentRank => {
                    for &peer_start in &peer_starts {
                        let pct = if n <= 1 {
                            0.0
                        } else {
                            (peer_start as f64) / ((n - 1) as f64)
                        };
                        let v = Value::from(pct);
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            &v,
                            expansion,
                        )?);
                    }
                }
                OrderedWindowFunctionV1::CumeDist => {
                    for &peer_end in &peer_ends {
                        let cd = (peer_end as f64) / (n as f64);
                        let v = Value::from(cd);
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            &v,
                            expansion,
                        )?);
                    }
                }
                OrderedWindowFunctionV1::Ntile { buckets } => {
                    let b = *buckets as usize;
                    let q = n / b;
                    let r = n % b;
                    let large_limit = r * (q + 1);
                    for index in 0..n {
                        let bucket = if index < large_limit {
                            index / (q + 1) + 1
                        } else {
                            r + (index - large_limit) / q.max(1) + 1
                        };
                        let v = Value::from(bucket as i64);
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            &v,
                            expansion,
                        )?);
                    }
                }
                OrderedWindowFunctionV1::Count {
                    value_column_id,
                    frame,
                } => {
                    let mut prefix_counts = Vec::with_capacity(n + 1);
                    prefix_counts.push(0i64);
                    let mut acc = 0i64;
                    for row in &sorted_rows {
                        let non_null = match value_column_id {
                            None => true,
                            Some(col_id) => !row
                                .values
                                .get(col_id)
                                .ok_or_else(invalid_runtime_state)?
                                .is_null(),
                        };
                        if non_null {
                            acc += 1;
                        }
                        prefix_counts.push(acc);
                    }
                    for index in 0..n {
                        let (s, e) = frame_bounds(frame, index);
                        let c = if s >= e {
                            0
                        } else {
                            prefix_counts[e] - prefix_counts[s]
                        };
                        let v = Value::from(c);
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            &v,
                            expansion,
                        )?);
                    }
                }
                OrderedWindowFunctionV1::Sum {
                    value_column_id,
                    frame,
                }
                | OrderedWindowFunctionV1::Avg {
                    value_column_id,
                    frame,
                } => {
                    let is_avg = matches!(output.function, OrderedWindowFunctionV1::Avg { .. });
                    let col = catalog_column_by_id(&self.catalog, value_column_id)?;
                    let is_int = matches!(
                        col.physical_arrow_type,
                        ArrowPhysicalTypeV1::Int32 | ArrowPhysicalTypeV1::Int64
                    );
                    let mut prefix_counts = Vec::with_capacity(n + 1);
                    prefix_counts.push(0i64);
                    if is_int {
                        let mut prefix_sums = Vec::with_capacity(n + 1);
                        prefix_sums.push(0i128);
                        let mut acc = 0i128;
                        let mut cnt = 0i64;
                        for row in &sorted_rows {
                            let val = row
                                .values
                                .get(value_column_id)
                                .ok_or_else(invalid_runtime_state)?;
                            if !val.is_null() {
                                acc = acc
                                    .checked_add(i128::from(
                                        val.as_i64().ok_or_else(invalid_runtime_state)?,
                                    ))
                                    .ok_or_else(invalid_runtime_state)?;
                                cnt += 1;
                            }
                            prefix_sums.push(acc);
                            prefix_counts.push(cnt);
                        }
                        for index in 0..n {
                            let (s, e) = frame_bounds(frame, index);
                            let c = if s >= e {
                                0
                            } else {
                                prefix_counts[e] - prefix_counts[s]
                            };
                            let v = if c == 0 {
                                Value::Null
                            } else {
                                let sum_val = prefix_sums[e] - prefix_sums[s];
                                if is_avg {
                                    Value::from(sum_val as f64 / c as f64)
                                } else {
                                    Value::from(
                                        i64::try_from(sum_val)
                                            .map_err(|_| invalid_runtime_state())?,
                                    )
                                }
                            };
                            computed.push(self.clone_output_value(
                                &output.output_column_id,
                                &v,
                                expansion,
                            )?);
                        }
                    } else {
                        let mut prefix_sums = Vec::with_capacity(n + 1);
                        prefix_sums.push(0.0f64);
                        let mut acc = 0.0f64;
                        let mut cnt = 0i64;
                        for row in &sorted_rows {
                            let val = row
                                .values
                                .get(value_column_id)
                                .ok_or_else(invalid_runtime_state)?;
                            if !val.is_null() {
                                acc += val.as_f64().ok_or_else(invalid_runtime_state)?;
                                if !acc.is_finite() {
                                    return Err(invalid_runtime_state());
                                }
                                cnt += 1;
                            }
                            prefix_sums.push(acc);
                            prefix_counts.push(cnt);
                        }
                        for index in 0..n {
                            let (s, e) = frame_bounds(frame, index);
                            let c = if s >= e {
                                0
                            } else {
                                prefix_counts[e] - prefix_counts[s]
                            };
                            let v = if c == 0 {
                                Value::Null
                            } else {
                                let sum_val = prefix_sums[e] - prefix_sums[s];
                                if is_avg {
                                    Value::from(sum_val / c as f64)
                                } else {
                                    Value::from(sum_val)
                                }
                            };
                            computed.push(self.clone_output_value(
                                &output.output_column_id,
                                &v,
                                expansion,
                            )?);
                        }
                    }
                }
                OrderedWindowFunctionV1::Min {
                    value_column_id,
                    frame,
                }
                | OrderedWindowFunctionV1::Max {
                    value_column_id,
                    frame,
                } => {
                    let is_max = matches!(output.function, OrderedWindowFunctionV1::Max { .. });
                    let col = catalog_column_by_id(&self.catalog, value_column_id)?;
                    // Monotonic deque O(n) for monotonic sliding window bounds
                    let mut deque: VecDeque<usize> = VecDeque::new();
                    let mut prev_s = 0usize;
                    let mut prev_e = 0usize;
                    let mut right_ptr = 0usize;
                    let mut monotonic_ok = true;
                    for index in 0..n {
                        let (s, e) = frame_bounds(frame, index);
                        if s < prev_s || e < prev_e {
                            monotonic_ok = false;
                            break;
                        }
                        prev_s = s;
                        prev_e = e;
                        if s >= e {
                            computed.push(Value::Null);
                            continue;
                        }
                        while right_ptr < e {
                            let vj = &sorted_rows[right_ptr].values[value_column_id];
                            if !vj.is_null() {
                                while let Some(&back) = deque.back() {
                                    let vb = &sorted_rows[back].values[value_column_id];
                                    let ord = compare_row_number_values(col, vb, vj);
                                    if (is_max && ord != Ordering::Greater)
                                        || (!is_max && ord != Ordering::Less)
                                    {
                                        deque.pop_back();
                                    } else {
                                        break;
                                    }
                                }
                                deque.push_back(right_ptr);
                            }
                            right_ptr += 1;
                        }
                        while deque.front().is_some_and(|&front| front < s) {
                            deque.pop_front();
                        }
                        let v = deque
                            .front()
                            .map(|&front| &sorted_rows[front].values[value_column_id])
                            .unwrap_or(&Value::Null);
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            v,
                            expansion,
                        )?);
                    }
                    if !monotonic_ok {
                        computed.clear();
                        for index in 0..n {
                            let (s, e) = frame_bounds(frame, index);
                            let mut best: Option<&Value> = None;
                            for r in &sorted_rows[s..e] {
                                let rv = &r.values[value_column_id];
                                if rv.is_null() {
                                    continue;
                                }
                                best = Some(match best {
                                    None => rv,
                                    Some(cur) => {
                                        let ord = compare_row_number_values(col, rv, cur);
                                        if (is_max && ord == Ordering::Greater)
                                            || (!is_max && ord == Ordering::Less)
                                        {
                                            rv
                                        } else {
                                            cur
                                        }
                                    }
                                });
                            }
                            computed.push(self.clone_output_value(
                                &output.output_column_id,
                                best.unwrap_or(&Value::Null),
                                expansion,
                            )?);
                        }
                    }
                }
                OrderedWindowFunctionV1::FirstValue {
                    value_column_id,
                    frame,
                    ignore_nulls,
                } => {
                    let non_nulls = index_non_nulls(value_column_id, *ignore_nulls)?;
                    for index in 0..n {
                        let (s, e) = frame_bounds(frame, index);
                        let v = if let Some(values) = &non_nulls {
                            values.frame(s, e).first().copied().unwrap_or(&Value::Null)
                        } else {
                            sorted_rows[s..e]
                                .first()
                                .map(|r| &r.values[value_column_id])
                                .unwrap_or(&Value::Null)
                        };
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            v,
                            expansion,
                        )?);
                    }
                }
                OrderedWindowFunctionV1::LastValue {
                    value_column_id,
                    frame,
                    ignore_nulls,
                } => {
                    let non_nulls = index_non_nulls(value_column_id, *ignore_nulls)?;
                    for index in 0..n {
                        let (s, e) = frame_bounds(frame, index);
                        let v = if let Some(values) = &non_nulls {
                            values.frame(s, e).last().copied().unwrap_or(&Value::Null)
                        } else {
                            sorted_rows[s..e]
                                .last()
                                .map(|r| &r.values[value_column_id])
                                .unwrap_or(&Value::Null)
                        };
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            v,
                            expansion,
                        )?);
                    }
                }
                OrderedWindowFunctionV1::NthValue {
                    value_column_id,
                    n: nth,
                    frame,
                    ignore_nulls,
                } => {
                    let target = usize::try_from(*nth).unwrap_or(usize::MAX);
                    let non_nulls = index_non_nulls(value_column_id, *ignore_nulls)?;
                    for index in 0..n {
                        let (s, e) = frame_bounds(frame, index);
                        let v = if target == 0 {
                            &Value::Null
                        } else if let Some(values) = &non_nulls {
                            values
                                .frame(s, e)
                                .get(target - 1)
                                .copied()
                                .unwrap_or(&Value::Null)
                        } else {
                            sorted_rows[s..e]
                                .get(target - 1)
                                .map(|r| &r.values[value_column_id])
                                .unwrap_or(&Value::Null)
                        };
                        computed.push(self.clone_output_value(
                            &output.output_column_id,
                            v,
                            expansion,
                        )?);
                    }
                }
            }
            for (sorted_idx, &orig_idx) in perm.iter().enumerate() {
                values[orig_idx].insert(
                    output.output_column_id.clone(),
                    std::mem::replace(&mut computed[sorted_idx], Value::Null),
                );
            }
        }
        Ok(())
    }

    // The values already contain every input column. The identity is a scalar,
    // tuple or whole bag row, never a replacement for a predicate operand.
    fn where_matches(
        predicate: &RowPredicateExpr,
        catalog: &VelorixRelationCatalogV1,
        input: &Map<String, Value>,
    ) -> Result<bool, StandingProgramRuntimeError> {
        match predicate {
            RowPredicateExpr::Atom { predicate } => {
                let column = catalog_column_by_id(catalog, &predicate.column_id)?;
                let actual = input
                    .get(&predicate.column_id)
                    .ok_or_else(invalid_runtime_state)?;
                let literal = &predicate.literal;
                if literal.is_null() {
                    return Ok(
                        compare_distinct_null_predicate(actual, literal, predicate.op)
                            .or_else(|| compare_null_predicate(actual, predicate.op))
                            .unwrap_or(false),
                    );
                }
                if !actual.is_null() {
                    let op = non_null_predicate_op(predicate.op);
                    match column.physical_arrow_type {
                        ArrowPhysicalTypeV1::Int32
                        | ArrowPhysicalTypeV1::Int64
                        | ArrowPhysicalTypeV1::Decimal128 { .. } => {
                            return Self::compare_exact(actual, op, Self::exact_number(literal)?);
                        }
                        ArrowPhysicalTypeV1::Float32 => {
                            return compare_ord(actual_f64(actual)?, op, literal_f64(literal)?);
                        }
                        _ => {}
                    }
                }
                compare_catalog_scalar(column, actual, predicate.op, literal)
            }
            RowPredicateExpr::ScalarInt64Comparison {
                left,
                comparison_op,
                literal,
            } => {
                scalar_int64_comparison_matches_input(left, *comparison_op, literal, input, catalog)
            }
            RowPredicateExpr::ScalarInt64ExpressionComparison {
                left,
                comparison_op,
                right,
            } => scalar_int64_expression_comparison_matches_input(
                left,
                *comparison_op,
                right,
                input,
                catalog,
            ),
            RowPredicateExpr::And { left, right } => Ok(Self::where_matches(left, catalog, input)?
                && Self::where_matches(right, catalog, input)?),
            RowPredicateExpr::Or { left, right } => Ok(Self::where_matches(left, catalog, input)?
                || Self::where_matches(right, catalog, input)?),
        }
    }

    fn exact_number(value: &Value) -> Result<(i128, u8), StandingProgramRuntimeError> {
        if let Some(integer) = value.as_i64() {
            return Ok((i128::from(integer), 0));
        }
        let text = value.as_str().ok_or_else(invalid_runtime_state)?;
        let scale = text
            .split_once('.')
            .map_or(0, |(_, fraction)| fraction.len());
        let scale = u8::try_from(scale).map_err(|_| invalid_runtime_state())?;
        let unscaled = parse_decimal128(text, 38, scale).ok_or_else(invalid_runtime_state)?;
        Ok((unscaled, scale))
    }

    fn compare_exact(
        actual: &Value,
        op: PredicateOp,
        (right, right_scale): (i128, u8),
    ) -> Result<bool, StandingProgramRuntimeError> {
        use arrow::datatypes::i256;
        let (left, left_scale) = Self::exact_number(actual)?;
        if left_scale == right_scale {
            return compare_ord(left, op, right);
        }
        // Align without rounding or overflowing Decimal128 at the larger scale.
        let scale = left_scale.max(right_scale);
        let align = |value: i128, from: u8| {
            let factor = 10_i128.checked_pow(u32::from(scale - from))?;
            i256::from_i128(value).checked_mul(i256::from_i128(factor))
        };
        compare_ord(
            align(left, left_scale).ok_or_else(invalid_runtime_state)?,
            op,
            align(right, right_scale).ok_or_else(invalid_runtime_state)?,
        )
    }

    fn qualify_matches(
        qualify: &OrderedWindowQualifyV1,
        row: &Map<String, Value>,
    ) -> Result<bool, StandingProgramRuntimeError> {
        let value = row
            .get(&qualify.output_column_id)
            .ok_or_else(invalid_runtime_state)?;
        if value.is_null() {
            return Ok(false);
        }
        match qualify.value {
            OrderedWindowQualifyValueV1::Int(rhs) => {
                Self::compare_exact(value, qualify.op, (i128::from(rhs), 0))
            }
            OrderedWindowQualifyValueV1::Decimal { unscaled, scale } => {
                Self::compare_exact(value, qualify.op, (unscaled.value(), scale))
            }
            OrderedWindowQualifyValueV1::FloatBits(bits) => {
                compare_ord(actual_f64(value)?, qualify.op, f64::from_bits(bits))
            }
        }
    }

    fn build_ordered_output_record(
        &self,
        row: &OrderedWindowRow,
        mut values: Map<String, Value>,
    ) -> Result<Option<DeltaRecord>, StandingProgramRuntimeError> {
        if let Some(qualify) = &self.plan.qualify_expr {
            if !Self::qualify_matches(qualify, &values)? {
                return Ok(None);
            }
        }
        if self.plan.schema_version == 3 {
            return Ok(Some(DeltaRecord::new(
                DeltaKey::from_json(Value::Object(values)),
                DeltaValue::from_json(Value::Null),
                1,
            )));
        }
        let key = if self.plan.schema_version == 2 {
            let aliases = velorix_core::view_plan::supported_ordered_window_output_primary_key(
                &self.catalog,
                &self.plan,
            )
            .map_err(|_| invalid_runtime_state())?;
            Value::Object(
                self.catalog
                    .relation_schema
                    .primary_key_column_ids
                    .iter()
                    .zip(aliases)
                    .map(|(id, alias)| (alias, row.values[id].clone()))
                    .collect(),
            )
        } else if let Some(id) = &self.plan.output_key_input_column_id {
            row.values
                .get(id)
                .cloned()
                .ok_or_else(invalid_runtime_state)?
        } else {
            row.key.clone()
        };
        if key.is_null() {
            return Err(invalid_runtime_state());
        }
        values.remove(&self.plan.output_key_column_id);
        Ok(Some(DeltaRecord::new(
            DeltaKey::from_json(key),
            DeltaValue::from_json(Value::Object(values)),
            1,
        )))
    }

    fn emit_partition_records(
        &self,
        rows: &[&OrderedWindowRow],
        values: Vec<Map<String, Value>>,
    ) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let mut output_keys = BTreeSet::new();
        let records = rows
            .iter()
            .zip(values)
            .map(|(row, values)| {
                let Some(record) = self.build_ordered_output_record(row, values)? else {
                    return Ok(None);
                };
                if self.plan.schema_version != 3
                    && !output_keys.insert(sql_equality_key(record.key.as_json()))
                {
                    return Err(invalid_runtime_state());
                }
                Ok(Some(record))
            })
            .filter_map(Result::transpose)
            .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?;
        Ok(DeltaBatch::from_records(records))
    }

    fn published_output_batch(&self) -> DeltaBatch {
        DeltaBatch::from_records(self.published_output_map.values().cloned())
    }

    pub(super) fn into_materialized_delta(self) -> DeltaBatch {
        DeltaBatch::from_records(self.published_output_map.into_values())
    }

    fn incremental_window_bounds(&self) -> Option<(usize, usize)> {
        if self.plan.schema_version == 3
            || self.has_cross_partition_specs()
            || self.plan.qualify_expr.is_some()
        {
            return None;
        }
        let primary_spec = self.primary_window_spec();
        for key in &primary_spec.order_by {
            let col = catalog_column_by_id(&self.catalog, &key.column_id).ok()?;
            if !is_scalar_order_encodable(&col.physical_arrow_type) {
                return None;
            }
        }
        for id in &self.catalog.relation_schema.primary_key_column_ids {
            let col = catalog_column_by_id(&self.catalog, id).ok()?;
            if !is_scalar_order_encodable(&col.physical_arrow_type) {
                return None;
            }
        }
        let mut max_prec = 0usize;
        let mut max_foll = 0usize;
        let bound_to_rel = |b: &OrderedWindowFrameBoundV1| -> Option<isize> {
            match b {
                OrderedWindowFrameBoundV1::Preceding(k) => {
                    let k = usize::try_from(*k).ok()?;
                    if k > MAX_INCREMENTAL_WINDOW_OFFSET {
                        return None;
                    }
                    Some(-(k as isize))
                }
                OrderedWindowFrameBoundV1::CurrentRow => Some(0),
                OrderedWindowFrameBoundV1::Following(k) => {
                    let k = usize::try_from(*k).ok()?;
                    if k > MAX_INCREMENTAL_WINDOW_OFFSET {
                        return None;
                    }
                    Some(k as isize)
                }
                OrderedWindowFrameBoundV1::UnboundedPreceding
                | OrderedWindowFrameBoundV1::UnboundedFollowing => None,
            }
        };
        for output in &self.plan.outputs {
            if let Some(spec) = &output.window_spec {
                if spec != &primary_spec {
                    return None;
                }
            }
            match &output.function {
                OrderedWindowFunctionV1::Lag { offset, .. }
                | OrderedWindowFunctionV1::LagWithDefault { offset, .. } => {
                    let off = usize::try_from(*offset).ok()?;
                    if off > MAX_INCREMENTAL_WINDOW_OFFSET {
                        return None;
                    }
                    max_prec = max_prec.max(off);
                }
                OrderedWindowFunctionV1::Lead { offset, .. } => {
                    let off = usize::try_from(*offset).ok()?;
                    if off > MAX_INCREMENTAL_WINDOW_OFFSET {
                        return None;
                    }
                    max_foll = max_foll.max(off);
                }
                OrderedWindowFunctionV1::FirstValue {
                    frame,
                    ignore_nulls: false,
                    ..
                }
                | OrderedWindowFunctionV1::LastValue {
                    frame,
                    ignore_nulls: false,
                    ..
                }
                | OrderedWindowFunctionV1::NthValue {
                    frame,
                    ignore_nulls: false,
                    ..
                } => {
                    if frame.units != OrderedWindowFrameUnitsV1::Rows {
                        return None;
                    }
                    let start = bound_to_rel(&frame.start)?;
                    let end = bound_to_rel(&frame.end)?;
                    if start < 0 {
                        max_prec = max_prec.max((-start) as usize);
                    }
                    if end < 0 {
                        max_prec = max_prec.max((-end) as usize);
                    }
                    if start > 0 {
                        max_foll = max_foll.max(start as usize);
                    }
                    if end > 0 {
                        max_foll = max_foll.max(end as usize);
                    }
                }
                _ => return None,
            }
        }
        Some((max_prec, max_foll))
    }

    fn evaluate_incremental_row(
        &self,
        row: &OrderedWindowRow,
        preds: &[&OrderedWindowRow],
        succs: &[&OrderedWindowRow],
        expansion: &mut (usize, usize),
    ) -> Result<DeltaRecord, StandingProgramRuntimeError> {
        let mut values = Map::new();
        for projection in &self.plan.projections {
            let value = row
                .values
                .get(&projection.input_column_id)
                .ok_or_else(invalid_runtime_state)?;
            let value = self.clone_output_value(&projection.output_column_id, value, expansion)?;
            values.insert(projection.output_column_id.clone(), value);
        }
        let rel_row = |rel: isize| -> Option<&OrderedWindowRow> {
            if rel == 0 {
                Some(row)
            } else if rel < 0 {
                preds.get((-rel - 1) as usize).copied()
            } else {
                succs.get((rel - 1) as usize).copied()
            }
        };
        let bound_to_rel = |b: &OrderedWindowFrameBoundV1| -> isize {
            match b {
                OrderedWindowFrameBoundV1::Preceding(k) => -(*k as isize),
                OrderedWindowFrameBoundV1::CurrentRow => 0,
                OrderedWindowFrameBoundV1::Following(k) => *k as isize,
                OrderedWindowFrameBoundV1::UnboundedPreceding => isize::MIN,
                OrderedWindowFrameBoundV1::UnboundedFollowing => isize::MAX,
            }
        };
        for output in &self.plan.outputs {
            let val: &Value = match &output.function {
                OrderedWindowFunctionV1::Lag {
                    value_column_id,
                    offset,
                } => {
                    if *offset == 0 {
                        row.values.get(value_column_id).unwrap_or(&Value::Null)
                    } else {
                        usize::try_from(*offset)
                            .ok()
                            .and_then(|o| o.checked_sub(1))
                            .and_then(|i| preds.get(i))
                            .and_then(|r| r.values.get(value_column_id))
                            .unwrap_or(&Value::Null)
                    }
                }
                OrderedWindowFunctionV1::LagWithDefault {
                    value_column_id,
                    offset,
                    default_value,
                } => {
                    if *offset == 0 {
                        row.values.get(value_column_id).unwrap_or(default_value)
                    } else {
                        usize::try_from(*offset)
                            .ok()
                            .and_then(|o| o.checked_sub(1))
                            .and_then(|i| preds.get(i))
                            .and_then(|r| r.values.get(value_column_id))
                            .unwrap_or(default_value)
                    }
                }
                OrderedWindowFunctionV1::Lead {
                    value_column_id,
                    offset,
                    default_value,
                } => {
                    let fallback = default_value.as_ref().unwrap_or(&Value::Null);
                    if *offset == 0 {
                        row.values.get(value_column_id).unwrap_or(fallback)
                    } else {
                        usize::try_from(*offset)
                            .ok()
                            .and_then(|o| o.checked_sub(1))
                            .and_then(|i| succs.get(i))
                            .and_then(|r| r.values.get(value_column_id))
                            .unwrap_or(fallback)
                    }
                }
                OrderedWindowFunctionV1::FirstValue {
                    value_column_id,
                    frame,
                    ignore_nulls: false,
                } => {
                    let start = bound_to_rel(&frame.start);
                    let end = bound_to_rel(&frame.end);
                    let mut found = None;
                    if start <= end {
                        for rel in start..=end {
                            if let Some(r) = rel_row(rel) {
                                found = r.values.get(value_column_id);
                                break;
                            }
                        }
                    }
                    found.unwrap_or(&Value::Null)
                }
                OrderedWindowFunctionV1::LastValue {
                    value_column_id,
                    frame,
                    ignore_nulls: false,
                } => {
                    let start = bound_to_rel(&frame.start);
                    let end = bound_to_rel(&frame.end);
                    let mut found = None;
                    if start <= end {
                        for rel in (start..=end).rev() {
                            if let Some(r) = rel_row(rel) {
                                found = r.values.get(value_column_id);
                                break;
                            }
                        }
                    }
                    found.unwrap_or(&Value::Null)
                }
                OrderedWindowFunctionV1::NthValue {
                    value_column_id,
                    n,
                    frame,
                    ignore_nulls: false,
                } => {
                    let target = usize::try_from(*n).unwrap_or(usize::MAX);
                    let start = bound_to_rel(&frame.start);
                    let end = bound_to_rel(&frame.end);
                    let mut found = None;
                    if target > 0 && start <= end {
                        let mut seen = 0usize;
                        for rel in start..=end {
                            if let Some(r) = rel_row(rel) {
                                seen += 1;
                                if seen == target {
                                    found = r.values.get(value_column_id);
                                    break;
                                }
                            }
                        }
                    }
                    found.unwrap_or(&Value::Null)
                }
                _ => return Err(invalid_runtime_state()),
            };
            let cloned = self.clone_output_value(&output.output_column_id, val, expansion)?;
            values.insert(output.output_column_id.clone(), cloned);
        }
        self.build_ordered_output_record(row, values)?
            .ok_or_else(invalid_runtime_state)
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_incremental_fast(
        &mut self,
        changes: BTreeMap<String, Vec<DeltaRecord>>,
        max_prec: usize,
        max_foll: usize,
        frontiers: Vec<RelationFrontier>,
        event_frontiers: Vec<InputEventTimeFrontier>,
        logical_epoch: LogicalEpoch,
        idempotency: String,
        idempotency_key: EpochIdempotencyKey,
        include_snapshot: bool,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        use std::ops::Bound;
        let primary_spec = self.primary_window_spec();
        let order_columns = primary_spec
            .order_by
            .iter()
            .map(|k| Ok((catalog_column_by_id(&self.catalog, &k.column_id)?, k)))
            .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?;
        let key_columns = self
            .catalog
            .relation_schema
            .primary_key_column_ids
            .iter()
            .map(|id| catalog_column_by_id(&self.catalog, id))
            .collect::<Result<Vec<_>, _>>()?;

        // Phase 1: Validate all net changes and build removal/insert plans without mutating self.
        struct KeyMutation {
            row_id: String,
            old_part_and_sort: Option<(String, Vec<u8>)>,
            new_row: Option<(String, Vec<u8>, OrderedWindowRow)>,
            old_out_key: Option<Vec<u8>>,
        }
        let mut mutations = Vec::with_capacity(changes.len());
        let mut affected: BTreeSet<(String, String)> = BTreeSet::new();
        let mut removed_output_keys: Vec<Vec<u8>> = Vec::new();
        for (row_id, mut records) in changes {
            let old_part = self.key_partitions.get(&row_id).cloned();
            let old_sort = if let Some(ref p) = old_part {
                let row = self
                    .partitions
                    .get(p)
                    .and_then(|rows| rows.get(&row_id))
                    .ok_or_else(invalid_runtime_state)?;
                records.push(DeltaRecord::new(
                    DeltaKey::from_json(row.key.clone()),
                    DeltaValue::from_json(Value::Object(row.values.clone())),
                    row.multiplicity,
                ));
                let sk = encode_ordered_window_sort_key(&order_columns, &key_columns, row)?;
                Some((p.clone(), sk))
            } else {
                None
            };
            let net = DeltaBatch::from_records(records)
                .net_rows()
                .map_err(|_| invalid_runtime_state())?;
            if net.len() > 1 || net.first().is_some_and(|r| r.weight != 1) {
                return Err(invalid_runtime_state());
            }
            let new_row = if let Some(record) = net.first() {
                let values = record
                    .value
                    .as_json()
                    .as_object()
                    .cloned()
                    .ok_or_else(invalid_runtime_state)?;
                if !self.plan.order_column_id.is_empty()
                    && values.get(&self.plan.order_column_id).is_none()
                {
                    return Err(invalid_runtime_state());
                }
                let p = self.partition_id(&values)?;
                let row = OrderedWindowRow {
                    key: record.key.as_json().clone(),
                    values,
                    multiplicity: record.weight,
                };
                let sk = encode_ordered_window_sort_key(&order_columns, &key_columns, &row)?;
                Some((p, sk, row))
            } else {
                None
            };
            let old_out_key = if let Some((ref p, _)) = old_sort {
                if new_row.is_none() {
                    let row = &self.partitions[p][&row_id];
                    let out_key_json = if self.plan.schema_version == 2 {
                        let aliases =
                            velorix_core::view_plan::supported_ordered_window_output_primary_key(
                                &self.catalog,
                                &self.plan,
                            )
                            .map_err(|_| invalid_runtime_state())?;
                        Value::Object(
                            self.catalog
                                .relation_schema
                                .primary_key_column_ids
                                .iter()
                                .zip(aliases)
                                .map(|(id, alias)| (alias, row.values[id].clone()))
                                .collect(),
                        )
                    } else if let Some(id) = &self.plan.output_key_input_column_id {
                        row.values
                            .get(id)
                            .cloned()
                            .ok_or_else(invalid_runtime_state)?
                    } else {
                        row.key.clone()
                    };
                    Some(
                        velorix_core::delta::encode_key_ordered(&out_key_json)
                            .as_bytes()
                            .to_vec(),
                    )
                } else {
                    None
                }
            } else {
                None
            };
            // Collect neighbors of the old position BEFORE removing from partition_order.
            if let Some((ref p, ref sk)) = old_sort {
                if let Some(set) = self.partition_order.get(p) {
                    let entry = (sk.clone(), row_id.clone());
                    for (_, nb_id) in set.range(..entry.clone()).rev().take(max_foll) {
                        affected.insert((p.clone(), nb_id.clone()));
                    }
                    for (_, nb_id) in set
                        .range((Bound::Excluded(entry), Bound::Unbounded))
                        .take(max_prec)
                    {
                        affected.insert((p.clone(), nb_id.clone()));
                    }
                }
            }
            mutations.push(KeyMutation {
                row_id,
                old_part_and_sort: old_sort,
                new_row,
                old_out_key,
            });
        }

        // Phase 2: Mutate partitions/key_partitions/partition_order with rollback journal.
        struct RollbackEntry {
            row_id: String,
            old_part_sort_row: Option<(String, Vec<u8>, OrderedWindowRow)>,
            new_part_sort: Option<(String, Vec<u8>)>,
        }
        let mut state_journal = Vec::with_capacity(mutations.len());
        let mut touched_parts: BTreeSet<String> = BTreeSet::new();
        for m in mutations {
            let old_part_sort_row = if let Some((old_p, old_sk)) = m.old_part_and_sort {
                touched_parts.insert(old_p.clone());
                let old_row = self
                    .partitions
                    .get_mut(&old_p)
                    .and_then(|rows| rows.remove(&m.row_id))
                    .ok_or_else(invalid_runtime_state)?;
                if let Some(set) = self.partition_order.get_mut(&old_p) {
                    set.remove(&(old_sk.clone(), m.row_id.clone()));
                }
                self.key_partitions.remove(&m.row_id);
                Some((old_p, old_sk, old_row))
            } else {
                None
            };
            let new_part_sort = if let Some((new_p, new_sk, row)) = m.new_row {
                touched_parts.insert(new_p.clone());
                self.key_partitions.insert(m.row_id.clone(), new_p.clone());
                self.partitions
                    .entry(new_p.clone())
                    .or_default()
                    .insert(m.row_id.clone(), row);
                self.partition_order
                    .entry(new_p.clone())
                    .or_default()
                    .insert((new_sk.clone(), m.row_id.clone()));
                affected.insert((new_p.clone(), m.row_id.clone()));
                Some((new_p, new_sk))
            } else {
                if let Some(out_key) = m.old_out_key {
                    removed_output_keys.push(out_key);
                }
                None
            };
            state_journal.push(RollbackEntry {
                row_id: m.row_id,
                old_part_sort_row,
                new_part_sort,
            });
        }

        // Collect neighbors of newly inserted/updated positions AFTER insertion.
        for rb in &state_journal {
            if let Some((ref p, ref sk)) = rb.new_part_sort {
                if let Some(set) = self.partition_order.get(p) {
                    let entry = (sk.clone(), rb.row_id.clone());
                    for (_, nb_id) in set.range(..entry.clone()).rev().take(max_foll) {
                        affected.insert((p.clone(), nb_id.clone()));
                    }
                    for (_, nb_id) in set
                        .range((Bound::Excluded(entry), Bound::Unbounded))
                        .take(max_prec)
                    {
                        affected.insert((p.clone(), nb_id.clone()));
                    }
                }
            }
        }

        // Phase 3: Evaluate ONLY the affected rows using &self, then apply deltas cleanly.
        let mut expansion = (0, 0);
        let eval_result: Result<Vec<(Vec<u8>, DeltaRecord)>, StandingProgramRuntimeError> =
            (|| {
                let mut pending = Vec::with_capacity(affected.len());
                for (p, row_id) in affected {
                    let (Some(rows), Some(set)) =
                        (self.partitions.get(&p), self.partition_order.get(&p))
                    else {
                        continue;
                    };
                    let Some(row) = rows.get(&row_id) else {
                        continue;
                    };
                    let sk = encode_ordered_window_sort_key(&order_columns, &key_columns, row)?;
                    let entry = (sk, row_id.clone());
                    let preds: Vec<&OrderedWindowRow> = if max_prec == 0 {
                        Vec::new()
                    } else {
                        set.range(..entry.clone())
                            .rev()
                            .take(max_prec)
                            .filter_map(|(_, id)| rows.get(id))
                            .collect()
                    };
                    let succs: Vec<&OrderedWindowRow> = if max_foll == 0 {
                        Vec::new()
                    } else {
                        set.range((Bound::Excluded(entry), Bound::Unbounded))
                            .take(max_foll)
                            .filter_map(|(_, id)| rows.get(id))
                            .collect()
                    };
                    self.limits
                        .charge_expansion(&mut expansion.0, &mut expansion.1, 0, 1)?;
                    let new_record =
                        self.evaluate_incremental_row(row, &preds, &succs, &mut expansion)?;
                    let out_key = ordered_output_map_key(self.plan.schema_version, &new_record);
                    pending.push((out_key, new_record));
                }
                Ok(pending)
            })();
        let rollback_state =
            |rt: &mut Self, state_journal: Vec<RollbackEntry>, touched_parts: BTreeSet<String>| {
                for rb in state_journal.into_iter().rev() {
                    if let Some((new_p, new_sk)) = rb.new_part_sort {
                        if let Some(rows) = rt.partitions.get_mut(&new_p) {
                            rows.remove(&rb.row_id);
                        }
                        if let Some(set) = rt.partition_order.get_mut(&new_p) {
                            set.remove(&(new_sk, rb.row_id.clone()));
                        }
                        rt.key_partitions.remove(&rb.row_id);
                    }
                    if let Some((old_p, old_sk, old_row)) = rb.old_part_sort_row {
                        rt.key_partitions.insert(rb.row_id.clone(), old_p.clone());
                        rt.partitions
                            .entry(old_p.clone())
                            .or_default()
                            .insert(rb.row_id.clone(), old_row);
                        rt.partition_order
                            .entry(old_p)
                            .or_default()
                            .insert((old_sk, rb.row_id));
                    }
                }
                for p in touched_parts {
                    if rt.partitions.get(&p).is_some_and(BTreeMap::is_empty) {
                        rt.partitions.remove(&p);
                        rt.partition_order.remove(&p);
                    }
                }
            };
        let pending_records = match eval_result {
            Ok(pending) => pending,
            Err(err) => {
                rollback_state(self, state_journal, touched_parts);
                return Err(err);
            }
        };
        let mut delta_records =
            Vec::with_capacity(removed_output_keys.len() + pending_records.len() * 2);
        let mut output_journal: OrderedOutputJournal =
            Vec::with_capacity(removed_output_keys.len() + pending_records.len());
        let mut output_seen: BTreeSet<Vec<u8>> = BTreeSet::new();
        for out_key in removed_output_keys {
            if let Some(prev) = self.published_output_map.remove(&out_key) {
                if output_seen.insert(out_key.clone()) {
                    output_journal.push((out_key, Some(prev.clone())));
                }
                delta_records.push(DeltaRecord::new(prev.key, prev.value, -prev.weight));
            }
        }
        for (out_key, new_record) in pending_records {
            if let Some(prev) = self.published_output_map.get(&out_key) {
                if prev == &new_record {
                    continue;
                }
                let prev_owned = prev.clone();
                if output_seen.insert(out_key.clone()) {
                    output_journal.push((out_key.clone(), Some(prev_owned.clone())));
                }
                delta_records.push(DeltaRecord::new(
                    prev_owned.key,
                    prev_owned.value,
                    -prev_owned.weight,
                ));
            } else if output_seen.insert(out_key.clone()) {
                output_journal.push((out_key.clone(), None));
            }
            delta_records.push(new_record.clone());
            self.published_output_map.insert(out_key, new_record);
        }

        let finalize_result: Result<
            (DeltaBatch, Option<RecordBatch>),
            StandingProgramRuntimeError,
        > = (|| {
            let delta = DeltaBatch::from_records(
                DeltaBatch::from_records(delta_records)
                    .net_rows()
                    .map_err(|_| invalid_runtime_state())?,
            );
            let output_batch = if include_snapshot {
                let batch = self.published_output_batch();
                Some(self.output_batch(&batch)?)
            } else {
                None
            };
            Ok((delta, output_batch))
        })();
        let (delta, output_batch) = match finalize_result {
            Ok(done) => done,
            Err(err) => {
                rollback_ordered_output_delta(&mut self.published_output_map, output_journal);
                rollback_state(self, state_journal, touched_parts);
                return Err(err);
            }
        };
        for p in touched_parts {
            if self.partitions.get(&p).is_some_and(BTreeMap::is_empty) {
                self.partitions.remove(&p);
                self.partition_order.remove(&p);
            }
        }
        self.input_frontiers = frontiers.clone();
        self.input_event_time_frontiers = event_frontiers.clone();
        self.applied_epochs.insert(idempotency, logical_epoch);
        retain_recent_applied_epochs(&mut self.applied_epochs);
        self.logical_epoch = logical_epoch;
        Ok(EpochCommit {
            logical_epoch,
            idempotency_key,
            input_frontiers: frontiers,
            input_event_time_frontiers: event_frontiers,
            output_deltas: vec![ViewOutputDelta {
                view_id: self.identity.view_ids[0].clone(),
                schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                delta,
            }],
            output_batches: output_batch
                .map(|batch| {
                    vec![ViewOutputBatch {
                        view_id: self.identity.view_ids[0].clone(),
                        schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                        batches: vec![batch],
                    }]
                })
                .unwrap_or_default(),
        })
    }

    fn input_delta(
        &self,
        input: &RelationInputBatch,
    ) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        if let Some(delta) = published_input_empty_delta(input, &self.catalog)? {
            return Ok(delta);
        }
        if input.batches.is_empty() {
            return Err(invalid_runtime_state());
        }
        let columns = self
            .catalog
            .relation_schema
            .columns
            .iter()
            .filter(|column| column.column_id != self.catalog.relation_schema.weight_column_id)
            .collect::<Vec<_>>();
        let weight_column = catalog_column_by_id(
            &self.catalog,
            &self.catalog.relation_schema.weight_column_id,
        )?;
        let mut records = Vec::new();
        for batch in &input.batches {
            validate_record_batch_matches_catalog(&self.catalog, batch)
                .map_err(|_| invalid_runtime_state())?;
            for row in 0..batch.num_rows() {
                let values = columns
                    .iter()
                    .map(|column| {
                        Ok((
                            column.column_id.clone(),
                            super::two_input_join::typed_join_arrow_value(batch, column, row)?,
                        ))
                    })
                    .collect::<Result<Map<_, _>, StandingProgramRuntimeError>>()?;
                let key = self.row_key(&values)?;
                if key.is_null() {
                    return Err(invalid_runtime_state());
                }
                let weight =
                    super::two_input_join::typed_join_arrow_value(batch, weight_column, row)?
                        .as_i64()
                        .ok_or_else(invalid_runtime_state)?;
                records.push(DeltaRecord::new(
                    DeltaKey::from_json(key),
                    DeltaValue::from_json(Value::Object(values)),
                    weight,
                ));
            }
        }
        Ok(DeltaBatch::from_records(records))
    }

    // Generic output serialization expects the key first; project back to the
    // admitted SELECT order without changing the materialized delta contract.
    fn key_first_schema(&self) -> Result<RelationSchema, StandingProgramRuntimeError> {
        let mut schema = self.output_schema.clone();
        let position = schema
            .columns
            .iter()
            .position(|column| column.name == self.plan.output_key_column_id)
            .ok_or_else(invalid_runtime_state)?;
        let key = schema.columns.remove(position);
        schema.columns.insert(0, key);
        Ok(schema)
    }

    fn ordered_batch(
        &self,
        batch: RecordBatch,
    ) -> Result<RecordBatch, StandingProgramRuntimeError> {
        let indices = self
            .output_schema
            .columns
            .iter()
            .map(|column| {
                batch
                    .schema()
                    .index_of(&column.name)
                    .map_err(|_| invalid_runtime_state())
            })
            .collect::<Result<Vec<_>, _>>()?;
        batch.project(&indices).map_err(|_| invalid_runtime_state())
    }

    fn output_batch(
        &self,
        output: &DeltaBatch,
    ) -> Result<RecordBatch, StandingProgramRuntimeError> {
        self.limits
            .validate_page(output, self.logical_epoch, &SnapshotPageRequest::default())?;
        if self.plan.schema_version >= 2 {
            return super::output::materialized_bag_delta_page_batch(
                &self.output_schema,
                output,
                self.logical_epoch,
                SnapshotPageRequest {
                    max_rows: None,
                    page_token: None,
                    committed_epoch: None,
                },
            )
            .map(|(batch, _)| batch);
        }
        self.ordered_batch(materialized_generic_delta_to_record_batch(
            &self.key_first_schema()?,
            output,
        )?)
    }

    fn snapshot_budget_page(
        &self,
        page: &SnapshotPageRequest,
    ) -> Result<SnapshotPageRequest, StandingProgramRuntimeError> {
        let Some(token) = page.page_token.as_deref() else {
            return Ok(page.clone());
        };
        let offset = if self.plan.schema_version >= 2 {
            let (epoch, offset): (u64, usize) =
                serde_json::from_str(token).map_err(|_| invalid_runtime_state())?;
            if epoch != self.logical_epoch {
                return Err(invalid_runtime_state());
            }
            offset
        } else if let Some(token) = token.strip_prefix("velorix-bag:") {
            let (schema, epoch, offset): (String, u64, usize) =
                serde_json::from_str(token).map_err(|_| invalid_runtime_state())?;
            if schema != self.output_schema.schema_fingerprint || epoch != self.logical_epoch {
                return Err(invalid_runtime_state());
            }
            offset
        } else {
            // Schema-v1 pages use the last emitted key as their continuation token.
            // Translate it to the offset form consumed by validate_page, using the
            // same key ordering as materialized_generic_delta_page_batch.
            let key: Value = serde_json::from_str(token).map_err(|_| invalid_runtime_state())?;
            let encoded = encode_kv_ordered(&key, &Value::Null);
            self.published_output_map
                .values()
                .filter(|row| encode_kv_ordered(row.key.as_json(), &Value::Null) <= encoded)
                .count()
        };
        let page_token = serde_json::to_string(&(self.logical_epoch, offset))
            .map_err(|_| invalid_runtime_state())?;
        Ok(SnapshotPageRequest {
            committed_epoch: page.committed_epoch,
            page_token: Some(page_token),
            max_rows: page.max_rows,
        })
    }

    fn validate_output_types_in_chunks(
        &self,
        output: &DeltaBatch,
    ) -> Result<(), StandingProgramRuntimeError> {
        const VALIDATION_CHUNK_ROWS: usize = 256;
        if output.records().is_empty() {
            if self.plan.schema_version >= 2 {
                super::output::materialized_bag_delta_page_batch(
                    &self.output_schema,
                    output,
                    self.logical_epoch,
                    SnapshotPageRequest::default(),
                )
                .map_err(|_| invalid_checkpoint())?;
            } else {
                materialized_generic_delta_to_record_batch(&self.key_first_schema()?, output)
                    .map_err(|_| invalid_checkpoint())?;
            }
            return Ok(());
        }
        for rows in output.records().chunks(VALIDATION_CHUNK_ROWS) {
            if self.plan.schema_version >= 2 {
                // Bag-mode checkpoints store multiplicity in each canonical
                // record's weight. Type validation needs one representative
                // row per record; expanding multiplicities here would make
                // restore validation proportional to logical bag size.
                let records = rows
                    .iter()
                    .map(|row| {
                        if row.weight <= 0 || (self.plan.schema_version != 3 && row.weight != 1) {
                            return Err(invalid_checkpoint());
                        }
                        let mut representative = row.clone();
                        representative.weight = 1;
                        Ok(representative)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let chunk = DeltaBatch::from_records(records);
                // Keep restore's schema/type check bounded without applying
                // the page byte budget or expanding bag multiplicities.
                super::output::materialized_bag_delta_page_batch(
                    &self.output_schema,
                    &chunk,
                    self.logical_epoch,
                    SnapshotPageRequest {
                        page_token: None,
                        max_rows: Some(rows.len()),
                        committed_epoch: None,
                    },
                )
                .map_err(|_| invalid_checkpoint())?;
            } else {
                let chunk = DeltaBatch::from_records(rows.to_vec());
                materialized_generic_delta_to_record_batch(&self.key_first_schema()?, &chunk)
                    .map_err(|_| invalid_checkpoint())?;
            }
        }
        Ok(())
    }
}

impl StandingProgramRuntime for OrderedWindowRuntime {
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
        self.logical_epoch
    }

    fn apply_changes(
        &mut self,
        logical_epoch: LogicalEpoch,
        idempotency_key: EpochIdempotencyKey,
        input_changes: Vec<RelationInputBatch>,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        let include_snapshot = !self.suppress_apply_snapshot;
        let idempotency = idempotency_key.as_str().to_string();
        if let Some(applied) = self.applied_epochs.get(&idempotency) {
            if *applied != logical_epoch {
                return Err(StandingProgramRuntimeError::IdempotencyKeyConflict {
                    idempotency_key: idempotency,
                    first_epoch: *applied,
                    attempted_epoch: logical_epoch,
                });
            }
            return Ok(EpochCommit {
                logical_epoch,
                idempotency_key,
                input_frontiers: self.input_frontiers.clone(),
                input_event_time_frontiers: self.input_event_time_frontiers.clone(),
                output_deltas: Vec::new(),
                output_batches: if include_snapshot {
                    vec![ViewOutputBatch {
                        view_id: self.identity.view_ids[0].clone(),
                        schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                        batches: vec![self.output_batch(&self.published_output_batch())?],
                    }]
                } else {
                    Vec::new()
                },
            });
        }
        if logical_epoch <= self.logical_epoch {
            return Err(StandingProgramRuntimeError::NonMonotonicLogicalEpoch {
                current: self.logical_epoch,
                attempted: logical_epoch,
            });
        }
        let mut frontiers = self.input_frontiers.clone();
        let mut event_frontiers = self.input_event_time_frontiers.clone();
        let mut changes = BTreeMap::<String, Vec<DeltaRecord>>::new();
        for input in &input_changes {
            validate_input_matches_schema(input, &self.input_schema, "ordered_window_input")?;
            let delta = self.input_delta(input)?;
            for record in delta.net_rows().map_err(|_| invalid_runtime_state())? {
                if let Some(predicate_expr) = &self.plan.predicate_expr {
                    let input = record
                        .value
                        .as_json()
                        .as_object()
                        .ok_or_else(invalid_runtime_state)?;
                    if !Self::where_matches(predicate_expr, &self.catalog, input)? {
                        continue;
                    }
                }
                changes
                    .entry(self.row_identity(record.key.as_json()))
                    .or_default()
                    .push(record);
            }
            advance_input_frontier(&mut frontiers, input)?;
            advance_input_event_time_frontier(&mut event_frontiers, input)?;
        }
        let retained_rows: usize =
            self.partitions.values().map(BTreeMap::len).sum::<usize>() + changes.len();
        let estimated_bytes = retained_rows.saturating_mul(512);
        let needs_exact_checkpoint = self.limits.max_checkpoint_bytes <= 1_048_576
            || estimated_bytes >= self.limits.max_checkpoint_bytes / 2;
        if !needs_exact_checkpoint {
            if let Some((max_prec, max_foll)) = self.incremental_window_bounds() {
                return self.apply_incremental_fast(
                    changes,
                    max_prec,
                    max_foll,
                    frontiers,
                    event_frontiers,
                    logical_epoch,
                    idempotency,
                    idempotency_key,
                    include_snapshot,
                );
            }
        }
        let mut staged = BTreeMap::<String, OrderedPartition>::new();
        let mut key_updates = Vec::new();
        for (key, mut records) in changes {
            let old_partition = self.key_partitions.get(&key);
            if let Some(partition) = old_partition {
                let row = self
                    .partitions
                    .get(partition)
                    .and_then(|rows| rows.get(&key))
                    .ok_or_else(invalid_runtime_state)?;
                records.push(DeltaRecord::new(
                    DeltaKey::from_json(row.key.clone()),
                    DeltaValue::from_json(Value::Object(row.values.clone())),
                    row.multiplicity,
                ));
            }
            let net = DeltaBatch::from_records(records)
                .net_rows()
                .map_err(|_| invalid_runtime_state())?;
            if net.len() > 1
                || net.first().is_some_and(|row| {
                    row.weight < 1 || (self.plan.schema_version != 3 && row.weight != 1)
                })
            {
                return Err(invalid_runtime_state());
            }
            if let Some(partition) = old_partition {
                staged
                    .entry(partition.clone())
                    .or_insert_with(|| self.partitions[partition].clone())
                    .remove(&key);
            }
            let new_partition = if let Some(record) = net.first() {
                let values = record
                    .value
                    .as_json()
                    .as_object()
                    .cloned()
                    .ok_or_else(invalid_runtime_state)?;
                if !self.plan.order_column_id.is_empty()
                    && values.get(&self.plan.order_column_id).is_none()
                {
                    return Err(invalid_runtime_state());
                }
                let partition = self.partition_id(&values)?;
                staged
                    .entry(partition.clone())
                    .or_insert_with(|| self.partitions.get(&partition).cloned().unwrap_or_default())
                    .insert(
                        key.clone(),
                        OrderedWindowRow {
                            key: record.key.as_json().clone(),
                            values,
                            multiplicity: record.weight,
                        },
                    );
                Some(partition)
            } else {
                None
            };
            key_updates.push((key, new_partition));
        }
        let mut updated_outputs = BTreeMap::new();
        let mut delta_records = Vec::new();
        let empty_output = DeltaBatch::default();
        let mut expansion = (0, 0);
        if self.has_cross_partition_specs() {
            let mut candidate_refs: BTreeMap<String, &OrderedPartition> = self
                .partitions
                .iter()
                .map(|(k, v)| (k.clone(), v))
                .collect();
            for (partition, rows) in &staged {
                if rows.is_empty() {
                    candidate_refs.remove(partition);
                } else {
                    candidate_refs.insert(partition.clone(), rows);
                }
            }
            let evaluated =
                self.evaluate_all_partitions_cross_spec(&candidate_refs, &mut expansion)?;
            for partition in self.partition_outputs.keys() {
                if !evaluated.contains_key(partition) {
                    let previous = &self.partition_outputs[partition];
                    delta_records.extend(
                        previous
                            .diff(&empty_output)
                            .map_err(|_| invalid_runtime_state())?
                            .records()
                            .iter()
                            .cloned(),
                    );
                }
            }
            for (partition, output) in evaluated {
                let previous = self
                    .partition_outputs
                    .get(&partition)
                    .unwrap_or(&empty_output);
                delta_records.extend(
                    previous
                        .diff(&output)
                        .map_err(|_| invalid_runtime_state())?
                        .records()
                        .iter()
                        .cloned(),
                );
                updated_outputs.insert(partition, output);
            }
        } else {
            for (partition, rows) in &staged {
                let output = self.evaluate_partition(rows, &mut expansion)?;
                let previous = self
                    .partition_outputs
                    .get(partition)
                    .unwrap_or(&empty_output);
                delta_records.extend(
                    previous
                        .diff(&output)
                        .map_err(|_| invalid_runtime_state())?
                        .records()
                        .iter()
                        .cloned(),
                );
                updated_outputs.insert(partition.clone(), output);
            }
        }
        let delta = DeltaBatch::from_records(
            DeltaBatch::from_records(delta_records)
                .net_rows()
                .map_err(|_| invalid_runtime_state())?,
        );
        if needs_exact_checkpoint {
            let mut candidate = self.clone();
            apply_ordered_output_delta(
                &mut candidate.published_output_map,
                &delta,
                candidate.plan.schema_version,
            )?;
            let output_batch = if include_snapshot {
                Some(candidate.output_batch(&candidate.published_output_batch())?)
            } else {
                None
            };
            for (partition, rows) in staged {
                if rows.is_empty() {
                    candidate.partitions.remove(&partition);
                    candidate.partition_outputs.remove(&partition);
                    candidate.partition_order.remove(&partition);
                } else {
                    candidate.partitions.insert(partition, rows);
                }
            }
            for (partition, output) in updated_outputs {
                if candidate.partitions.contains_key(&partition) {
                    candidate.partition_outputs.insert(partition, output);
                }
            }
            for (key, partition) in key_updates {
                if let Some(partition) = partition {
                    candidate.key_partitions.insert(key, partition);
                } else {
                    candidate.key_partitions.remove(&key);
                }
            }
            if candidate.incremental_window_bounds().is_some() {
                candidate.rebuild_partition_order()?;
            }
            candidate.input_frontiers = frontiers.clone();
            candidate.input_event_time_frontiers = event_frontiers.clone();
            candidate.applied_epochs.insert(idempotency, logical_epoch);
            retain_recent_applied_epochs(&mut candidate.applied_epochs);
            candidate.logical_epoch = logical_epoch;
            candidate.checkpoint()?;
            *self = candidate;
            return Ok(EpochCommit {
                logical_epoch,
                idempotency_key,
                input_frontiers: frontiers,
                input_event_time_frontiers: event_frontiers,
                output_deltas: vec![ViewOutputDelta {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                    delta,
                }],
                output_batches: output_batch
                    .map(|batch| {
                        vec![ViewOutputBatch {
                            view_id: self.identity.view_ids[0].clone(),
                            schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                            batches: vec![batch],
                        }]
                    })
                    .unwrap_or_default(),
            });
        }
        let output_journal = apply_ordered_output_delta(
            &mut self.published_output_map,
            &delta,
            self.plan.schema_version,
        )?;
        let output_batch = if include_snapshot {
            match self.output_batch(&self.published_output_batch()) {
                Ok(batch) => Some(batch),
                Err(err) => {
                    rollback_ordered_output_delta(&mut self.published_output_map, output_journal);
                    return Err(err);
                }
            }
        } else {
            None
        };
        for (partition, rows) in staged {
            if rows.is_empty() {
                self.partitions.remove(&partition);
                self.partition_outputs.remove(&partition);
            } else {
                self.partitions.insert(partition, rows);
            }
        }
        for (partition, output) in updated_outputs {
            if self.partitions.contains_key(&partition) {
                self.partition_outputs.insert(partition, output);
            }
        }
        for (key, partition) in key_updates {
            if let Some(partition) = partition {
                self.key_partitions.insert(key, partition);
            } else {
                self.key_partitions.remove(&key);
            }
        }
        self.input_frontiers = frontiers.clone();
        self.input_event_time_frontiers = event_frontiers.clone();
        self.applied_epochs.insert(idempotency, logical_epoch);
        retain_recent_applied_epochs(&mut self.applied_epochs);
        self.logical_epoch = logical_epoch;
        Ok(EpochCommit {
            logical_epoch,
            idempotency_key,
            input_frontiers: frontiers,
            input_event_time_frontiers: event_frontiers,
            output_deltas: vec![ViewOutputDelta {
                view_id: self.identity.view_ids[0].clone(),
                schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                delta,
            }],
            output_batches: output_batch
                .map(|batch| {
                    vec![ViewOutputBatch {
                        view_id: self.identity.view_ids[0].clone(),
                        schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                        batches: vec![batch],
                    }]
                })
                .unwrap_or_default(),
        })
    }

    fn apply_changes_delta_only(
        &mut self,
        logical_epoch: LogicalEpoch,
        idempotency_key: EpochIdempotencyKey,
        input_changes: Vec<RelationInputBatch>,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        let previous = self.suppress_apply_snapshot;
        self.suppress_apply_snapshot = true;
        let result = self.apply_changes(logical_epoch, idempotency_key, input_changes);
        self.suppress_apply_snapshot = previous;
        result
    }

    fn materialized_view_page(
        &self,
        view: ScopedViewId,
        page: SnapshotPageRequest,
    ) -> Result<MaterializedViewPage, StandingProgramRuntimeError> {
        if view.tenant_id != self.identity.tenant_id
            || view.program_id != self.identity.program_id
            || !self.identity.view_ids.contains(&view.view_id)
        {
            return Err(StandingProgramRuntimeError::UnknownView {
                view_id: view.view_id,
            });
        }
        let published_output = self.published_output_batch();
        let (batch, next_page_token) = if self.plan.schema_version >= 2 {
            self.limits.validate_page(
                &published_output,
                self.logical_epoch,
                &self.snapshot_budget_page(&page)?,
            )?;
            super::output::materialized_bag_delta_page_batch(
                &self.output_schema,
                &published_output,
                self.logical_epoch,
                page,
            )?
        } else {
            self.limits.validate_page(
                &published_output,
                self.logical_epoch,
                &self.snapshot_budget_page(&page)?,
            )?;
            materialized_generic_delta_page_batch(
                &self.key_first_schema()?,
                &published_output,
                self.logical_epoch,
                page,
            )?
        };
        Ok(MaterializedViewPage {
            view,
            logical_epoch: self.logical_epoch,
            schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
            batches: vec![self.ordered_batch(batch)?],
            next_page_token,
        })
    }

    fn checkpoint(&self) -> Result<RuntimeCheckpoint, StandingProgramRuntimeError> {
        let payload = if can_encode_ordered_rows_ipc(&self.catalog) {
            let rows_ipc = encode_ordered_rows_ipc(&self.catalog, &self.partitions)?;
            let published_output_hash =
                canonical_published_output_hash(&self.published_output_map)?;
            let v2 = OrderedWindowCheckpointV2 {
                schema_version: ORDERED_WINDOW_CHECKPOINT_SCHEMA_VERSION_V2,
                runtime_kind: ORDERED_WINDOW_RUNTIME_KIND.to_string(),
                catalog: self.catalog.clone(),
                input_schema: self.input_schema.clone(),
                output_schema: self.output_schema.clone(),
                view_sql: self.view_sql.clone(),
                plan: self.plan.clone(),
                logical_plan: self.logical_plan.clone(),
                rows_ipc,
                published_output_hash,
                input_frontiers: self.input_frontiers.clone(),
                input_event_time_frontiers: self.input_event_time_frontiers.clone(),
                applied_epochs: self.applied_epochs.clone(),
                logical_epoch: self.logical_epoch,
            };
            self.limits.checkpoint_arrow(&v2)?
        } else {
            let payload = OrderedWindowCheckpoint {
                schema_version: CHECKPOINT_PAYLOAD_SCHEMA_VERSION,
                runtime_kind: ORDERED_WINDOW_RUNTIME_KIND.to_string(),
                catalog: self.catalog.clone(),
                input_schema: self.input_schema.clone(),
                output_schema: self.output_schema.clone(),
                view_sql: self.view_sql.clone(),
                plan: self.plan.clone(),
                logical_plan: self.logical_plan.clone(),
                partitions: self.partitions.clone(),
                published_output: self.published_output_batch(),
                input_frontiers: self.input_frontiers.clone(),
                input_event_time_frontiers: self.input_event_time_frontiers.clone(),
                applied_epochs: self.applied_epochs.clone(),
                logical_epoch: self.logical_epoch,
            };
            self.limits.checkpoint_arrow(&payload)?
        };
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
                content_hash: stable_bytes_hash(payload.as_bytes()),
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
                runtime_kind: ORDERED_WINDOW_RUNTIME_KIND.to_string(),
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

impl OrderedWindowRuntime {
    fn rebuild_partition_order(&mut self) -> Result<(), StandingProgramRuntimeError> {
        self.partition_order.clear();
        let primary_spec = self.primary_window_spec();
        let order_columns = primary_spec
            .order_by
            .iter()
            .map(|k| Ok((catalog_column_by_id(&self.catalog, &k.column_id)?, k)))
            .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?;
        let key_columns = self
            .catalog
            .relation_schema
            .primary_key_column_ids
            .iter()
            .map(|id| catalog_column_by_id(&self.catalog, id))
            .collect::<Result<Vec<_>, _>>()?;
        for (p, rows) in &self.partitions {
            let mut set = BTreeSet::new();
            for (row_id, row) in rows {
                let sk = encode_ordered_window_sort_key(&order_columns, &key_columns, row)?;
                set.insert((sk, row_id.clone()));
            }
            if !set.is_empty() {
                self.partition_order.insert(p.clone(), set);
            }
        }
        Ok(())
    }

    pub fn restore_with_limits(
        checkpoint: RuntimeCheckpoint,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        limits.validate()?;
        validate_nonconstant_checkpoint_identity(&checkpoint)?;
        let state = checkpoint
            .state_payload
            .as_ref()
            .ok_or_else(invalid_checkpoint)?;
        limits.validate_checkpoint(&state.payload)?;
        if state.codec_identity != checkpoint.checkpoint_codec_identity
            || stable_bytes_hash(state.payload.as_bytes()) != checkpoint.state_root.content_hash
        {
            return Err(invalid_checkpoint());
        }
        let schema_version = state
            .payload
            .field::<u32>("schema_version")
            .map_err(|_| invalid_checkpoint())?
            .ok_or_else(invalid_checkpoint)?;
        let (
            catalog,
            input_schema,
            output_schema,
            view_sql,
            plan,
            logical_plan,
            partitions,
            expected_published_v1,
            expected_hash_v2,
            input_frontiers,
            input_event_time_frontiers,
            applied_epochs,
            logical_epoch,
        ) = if schema_version == ORDERED_WINDOW_CHECKPOINT_SCHEMA_VERSION_V2 {
            let payload: OrderedWindowCheckpointV2 =
                velorix_core::arrow_state::from_state(&state.payload)
                    .map_err(|_| invalid_checkpoint())?;
            if payload.runtime_kind != ORDERED_WINDOW_RUNTIME_KIND
                || payload.logical_epoch != checkpoint.logical_epoch
                || payload.input_frontiers != checkpoint.input_frontiers
                || payload.input_event_time_frontiers != checkpoint.input_event_time_frontiers
            {
                return Err(invalid_checkpoint());
            }
            let decoded_rows = decode_ordered_rows_ipc(
                &payload.catalog,
                &payload.rows_ipc,
                limits.max_checkpoint_bytes,
            )?;
            let mut partitions: BTreeMap<String, OrderedPartition> = BTreeMap::new();
            let tmp_plan_v = payload.plan.schema_version;
            for mut row in decoded_rows {
                let key = if tmp_plan_v == 3 {
                    Value::Object(row.values.clone())
                } else {
                    let keys = payload
                        .catalog
                        .relation_schema
                        .primary_key_column_ids
                        .iter()
                        .map(|id| row.values.get(id).cloned().ok_or_else(invalid_checkpoint))
                        .collect::<Result<Vec<_>, _>>()?;
                    if tmp_plan_v == 1 {
                        keys.into_iter().next().ok_or_else(invalid_checkpoint)?
                    } else {
                        Value::Array(keys)
                    }
                };
                let row_id = if tmp_plan_v != 3 {
                    sql_equality_key(&key)
                } else {
                    velorix_core::delta::encode_key_ordered(&key)
                        .as_bytes()
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect()
                };
                row.key = key;
                let p =
                    Self::partition_id_for_cols(&payload.plan.partition_column_ids, &row.values)
                        .map_err(|_| invalid_checkpoint())?;
                if partitions
                    .entry(p)
                    .or_default()
                    .insert(row_id, row)
                    .is_some()
                {
                    return Err(invalid_checkpoint());
                }
            }
            (
                payload.catalog,
                payload.input_schema,
                payload.output_schema,
                payload.view_sql,
                payload.plan,
                payload.logical_plan,
                partitions,
                None,
                Some(payload.published_output_hash),
                payload.input_frontiers,
                payload.input_event_time_frontiers,
                payload.applied_epochs,
                payload.logical_epoch,
            )
        } else if schema_version == CHECKPOINT_PAYLOAD_SCHEMA_VERSION {
            let payload: OrderedWindowCheckpoint =
                velorix_core::arrow_state::from_state(&state.payload)
                    .map_err(|_| invalid_checkpoint())?;
            if payload.runtime_kind != ORDERED_WINDOW_RUNTIME_KIND
                || payload.logical_epoch != checkpoint.logical_epoch
                || payload.input_frontiers != checkpoint.input_frontiers
                || payload.input_event_time_frontiers != checkpoint.input_event_time_frontiers
            {
                return Err(invalid_checkpoint());
            }
            (
                payload.catalog,
                payload.input_schema,
                payload.output_schema,
                payload.view_sql,
                payload.plan,
                payload.logical_plan,
                payload.partitions,
                Some(payload.published_output),
                None,
                payload.input_frontiers,
                payload.input_event_time_frontiers,
                payload.applied_epochs,
                payload.logical_epoch,
            )
        } else {
            return Err(invalid_checkpoint());
        };
        let mut runtime = Self::new_with_logical_plan_and_limits(
            checkpoint.identity,
            catalog,
            input_schema,
            output_schema,
            view_sql,
            plan,
            logical_plan,
            limits,
        )?;
        runtime.partitions = partitions;
        let is_incremental = runtime.incremental_window_bounds().is_some();
        let mut outputs = Vec::new();
        for (partition, rows) in &runtime.partitions {
            if rows.is_empty() {
                return Err(invalid_checkpoint());
            }
            for (key, row) in rows {
                if let Some(predicate) = &runtime.plan.predicate_expr {
                    if !Self::where_matches(predicate, &runtime.catalog, &row.values)
                        .map_err(|_| invalid_checkpoint())?
                    {
                        return Err(invalid_checkpoint());
                    }
                }
                if runtime.row_identity(&row.key) != *key
                    || runtime.row_key(&row.values)? != row.key
                    || row.multiplicity < 1
                    || (runtime.plan.schema_version != 3 && row.multiplicity != 1)
                    || row.values.len() + 1 != runtime.catalog.relation_schema.columns.len()
                    || runtime
                        .catalog
                        .relation_schema
                        .columns
                        .iter()
                        .filter(|column| {
                            column.column_id != runtime.catalog.relation_schema.weight_column_id
                        })
                        .any(|column| {
                            row.values
                                .get(&column.column_id)
                                .is_none_or(|value| !column.nullable && value.is_null())
                        })
                    || runtime.partition_id(&row.values)? != *partition
                    || (!runtime.plan.order_column_id.is_empty()
                        && row.values.get(&runtime.plan.order_column_id).is_none())
                    || runtime
                        .key_partitions
                        .insert(key.clone(), partition.clone())
                        .is_some()
                {
                    return Err(invalid_checkpoint());
                }
            }
            if !runtime.has_cross_partition_specs() {
                let output = runtime.evaluate_partition(rows, &mut (0, 0))?;
                outputs.extend_from_slice(output.records());
                if !is_incremental {
                    runtime.partition_outputs.insert(partition.clone(), output);
                }
            }
        }
        if runtime.has_cross_partition_specs() {
            let refs: BTreeMap<String, &OrderedPartition> = runtime
                .partitions
                .iter()
                .map(|(k, v)| (k.clone(), v))
                .collect();
            let evaluated = runtime.evaluate_all_partitions_cross_spec(&refs, &mut (0, 0))?;
            for (partition, output) in evaluated {
                outputs.extend_from_slice(output.records());
                runtime.partition_outputs.insert(partition, output);
            }
        }
        // Apply retains canonical net-row order for every identity mode. Window
        // evaluation order can differ (especially for NULL peers), so restore
        // must normalize keyed outputs too before serializing the next checkpoint.
        let expected = DeltaBatch::from_records(
            DeltaBatch::from_records(outputs)
                .net_rows()
                .map_err(|_| invalid_checkpoint())?,
        );
        if let Some(published_v1) = expected_published_v1 {
            if expected.net_rows().map_err(|_| invalid_checkpoint())?
                != published_v1.net_rows().map_err(|_| invalid_checkpoint())?
            {
                return Err(invalid_checkpoint());
            }
        }
        runtime.validate_output_types_in_chunks(&expected)?;
        let mut keys = BTreeSet::new();
        let mut output_map = BTreeMap::new();
        for row in expected.records() {
            if runtime.plan.schema_version != 3 && !keys.insert(sql_equality_key(row.key.as_json()))
            {
                return Err(invalid_checkpoint());
            }
            let out_key = ordered_output_map_key(runtime.plan.schema_version, row);
            output_map.insert(out_key, row.clone());
        }
        if let Some(expected_hash) = expected_hash_v2 {
            if canonical_published_output_hash(&output_map)? != expected_hash {
                return Err(invalid_checkpoint());
            }
        }
        if applied_epochs.values().any(|epoch| *epoch > logical_epoch) {
            return Err(invalid_checkpoint());
        }
        if is_incremental {
            runtime.rebuild_partition_order()?;
        }
        runtime.published_output_map = output_map;
        runtime.input_frontiers = input_frontiers;
        runtime.input_event_time_frontiers = input_event_time_frontiers;
        runtime.applied_epochs = applied_epochs;
        retain_recent_applied_epochs(&mut runtime.applied_epochs);
        runtime.logical_epoch = logical_epoch;
        Ok(runtime)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct OrderedWindowCheckpointV2 {
    schema_version: u32,
    runtime_kind: String,
    catalog: VelorixRelationCatalogV1,
    input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedOrderedWindowPlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    #[serde(with = "raw_bytes_ipc")]
    rows_ipc: Vec<u8>,
    published_output_hash: String,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    applied_epochs: BTreeMap<String, LogicalEpoch>,
    logical_epoch: LogicalEpoch,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct OrderedWindowCheckpoint {
    schema_version: u32,
    runtime_kind: String,
    catalog: VelorixRelationCatalogV1,
    input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedOrderedWindowPlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    partitions: BTreeMap<String, OrderedPartition>,
    published_output: DeltaBatch,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    applied_epochs: BTreeMap<String, LogicalEpoch>,
    logical_epoch: LogicalEpoch,
}

fn validate_ordered_window_contract(
    catalog: &VelorixRelationCatalogV1,
    input: &RelationSchema,
    output: &RelationSchema,
    plan: &SupportedOrderedWindowPlanV1,
) -> Result<(), StandingProgramRuntimeError> {
    if !matches!(plan.schema_version, 1..=3)
        || plan.input_relation_id != catalog.relation_schema.relation_id
        || (plan.schema_version == 3) != catalog.relation_schema.primary_key_column_ids.is_empty()
        || (plan.schema_version != 3
            && catalog.relation_schema.primary_key_column_ids.first() != Some(&plan.key_column_id))
        || *input != catalog_input_relation_schema(catalog).map_err(|_| invalid_runtime_state())?
        || output.primary_key
            != velorix_core::view_plan::supported_ordered_window_output_primary_key(catalog, plan)
                .map_err(|_| invalid_runtime_state())?
        || plan.outputs.is_empty()
    {
        return Err(invalid_runtime_state());
    }
    if !plan.order_column_id.is_empty() {
        catalog_column_by_id(catalog, &plan.order_column_id)?;
    }
    for key in &plan.extra_order_by {
        catalog_column_by_id(catalog, &key.column_id)?;
    }
    for id in &plan.partition_column_ids {
        catalog_column_by_id(catalog, id)?;
    }
    let key = if plan.schema_version == 3 {
        None
    } else {
        Some(catalog_column_by_id(
            catalog,
            plan.output_key_input_column_id
                .as_ref()
                .unwrap_or(&plan.key_column_id),
        )?)
    };
    let mut expected = BTreeMap::new();
    if let Some(key) = key {
        expected.insert(
            plan.output_key_column_id.clone(),
            (sql_type_from_catalog_column(key)?, key.nullable),
        );
    }
    for projection in &plan.projections {
        let column = catalog_column_by_id(catalog, &projection.input_column_id)?;
        if projection.output_column_id == plan.output_key_column_id {
            if key.is_none_or(|key| projection.input_column_id != key.column_id) {
                return Err(invalid_runtime_state());
            }
        } else if expected
            .insert(
                projection.output_column_id.clone(),
                (sql_type_from_catalog_column(column)?, column.nullable),
            )
            .is_some()
        {
            return Err(invalid_runtime_state());
        }
    }
    for window in &plan.outputs {
        if let Some(spec) = &window.window_spec {
            for id in &spec.partition_column_ids {
                catalog_column_by_id(catalog, id)?;
            }
            for key in &spec.order_by {
                catalog_column_by_id(catalog, &key.column_id)?;
            }
        }
        let (data_type, nullable) = match &window.function {
            OrderedWindowFunctionV1::SumFloat64 {
                value_column_id,
                rows,
                preceding,
            } => {
                let column = catalog_column_by_id(catalog, value_column_id)?;
                if column.physical_arrow_type != ArrowPhysicalTypeV1::Float64
                    || (!rows && *preceding != 0)
                {
                    return Err(invalid_runtime_state());
                }
                (SqlDataType::Float64, true)
            }
            OrderedWindowFunctionV1::Avg {
                value_column_id, ..
            } => {
                catalog_column_by_id(catalog, value_column_id)?;
                (SqlDataType::Float64, true)
            }
            OrderedWindowFunctionV1::PercentRank | OrderedWindowFunctionV1::CumeDist => {
                (SqlDataType::Float64, false)
            }
            OrderedWindowFunctionV1::RowNumber
            | OrderedWindowFunctionV1::Rank
            | OrderedWindowFunctionV1::DenseRank
            | OrderedWindowFunctionV1::Ntile { .. } => (SqlDataType::Int64, false),
            OrderedWindowFunctionV1::Count {
                value_column_id, ..
            } => {
                if let Some(col_id) = value_column_id {
                    catalog_column_by_id(catalog, col_id)?;
                }
                (SqlDataType::Int64, false)
            }
            OrderedWindowFunctionV1::Sum {
                value_column_id, ..
            } => {
                let dt =
                    sql_type_from_catalog_column(catalog_column_by_id(catalog, value_column_id)?)?;
                (dt, true)
            }
            OrderedWindowFunctionV1::Lag {
                value_column_id, ..
            }
            | OrderedWindowFunctionV1::LagWithDefault {
                value_column_id, ..
            }
            | OrderedWindowFunctionV1::Lead {
                value_column_id, ..
            }
            | OrderedWindowFunctionV1::Min {
                value_column_id, ..
            }
            | OrderedWindowFunctionV1::Max {
                value_column_id, ..
            }
            | OrderedWindowFunctionV1::FirstValue {
                value_column_id, ..
            }
            | OrderedWindowFunctionV1::LastValue {
                value_column_id, ..
            }
            | OrderedWindowFunctionV1::NthValue {
                value_column_id, ..
            } => (
                sql_type_from_catalog_column(catalog_column_by_id(catalog, value_column_id)?)?,
                true,
            ),
        };
        if expected
            .insert(window.output_column_id.clone(), (data_type, nullable))
            .is_some()
        {
            return Err(invalid_runtime_state());
        }
    }
    if expected.len() != output.columns.len() {
        return Err(invalid_runtime_state());
    }
    let mut names = BTreeSet::new();
    for column in &output.columns {
        if !names.insert(&column.name)
            || expected.get(&column.name) != Some(&(column.data_type.clone(), column.nullable))
        {
            return Err(invalid_runtime_state());
        }
    }
    Ok(())
}

#[test]
fn growing_all_null_frames_visit_the_input_once() {
    let column = vec![Value::Null; 256];
    let mut visits = 0;
    let index = NonNullFrameIndex::build(column.iter().inspect(|_| visits += 1).map(Some)).unwrap();
    for end in 1..=column.len() {
        assert!(index.frame(0, end).is_empty());
    }
    assert_eq!(visits, column.len());
}

#[cfg(test)]
mod ordered_predicate_tests {
    use super::*;
    use arrow::array::Decimal128Array;
    use std::sync::Arc;
    use velorix_core::relation::*;
    use velorix_core::standing_program::{BuiltinRuntimeIdentity, NativeCodePolicy};
    use velorix_core::view_plan::{
        lower_supported_ordered_window_sql_to_logical_plan,
        supported_ordered_window_output_columns, supported_ordered_window_output_primary_key,
    };

    fn catalog(keys: &[&str]) -> VelorixRelationCatalogV1 {
        use ArrowPhysicalTypeV1 as A;
        use VelorixLogicalTypeV1 as L;
        let columns = [
            ("k", L::Int64, A::Int64),
            ("j", L::Utf8, A::Utf8),
            (
                "x",
                L::Decimal {
                    precision: 24,
                    scale: 2,
                },
                A::Decimal128 {
                    precision: 24,
                    scale: 2,
                },
            ),
            ("w", L::Int64, A::Int64),
        ]
        .into_iter()
        .enumerate()
        .map(
            |(ordinal, (name, logical_type, physical_arrow_type))| RelationColumnV1 {
                column_id: name.into(),
                name: name.into(),
                logical_type,
                physical_arrow_type,
                nullable: name == "x",
                ordinal: ordinal as u32,
                semantic_role: if name == "w" {
                    RelationSemanticRoleV1::Weight
                } else if keys.contains(&name) {
                    RelationSemanticRoleV1::PrimaryKey
                } else {
                    RelationSemanticRoleV1::Value
                },
            },
        )
        .collect();
        VelorixRelationCatalogV1::from_relation_schema(
            VelorixRelationSchemaV1 {
                relation_id: "r".into(),
                relation_name: "r".into(),
                relation_version: "v1".into(),
                columns,
                primary_key_column_ids: keys.iter().map(|k| (*k).into()).collect(),
                weight_column_id: "w".into(),
                allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
                event_time_column_id: None,
            },
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()
    }

    fn runtime(keys: &[&str], filter: &str) -> OrderedWindowRuntime {
        let catalog = catalog(keys);
        let sql = format!(
            "SELECT k, j, FIRST_VALUE(x) OVER (ORDER BY k ROWS CURRENT ROW) AS v FROM r {filter}"
        );
        let plan = validate_supported_ordered_window_sql(&sql, &catalog).unwrap();
        let output = RelationSchema {
            relation_id: "o".into(),
            relation_name: "o".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"o"),
            primary_key: supported_ordered_window_output_primary_key(&catalog, &plan).unwrap(),
            columns: supported_ordered_window_output_columns(&sql, &catalog, &plan).unwrap(),
        };
        let logical =
            lower_supported_ordered_window_sql_to_logical_plan(&sql, &catalog, &output).unwrap();
        let identity = StandingProgramIdentity {
            tenant_id: "t".into(),
            program_id: "p".into(),
            view_ids: vec!["o".into()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: stable_bytes_hash(b"r"),
            output_schema_hash: output.schema_fingerprint.clone(),
            planner_identity: "velorix-logical-view-planner@1".into(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: CRATE_NAME.into(),
                version: "0.1.0".into(),
            }],
            runtime_capabilities: vec!["materialized-view-runtime-v1".into()],
            runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
            checkpoint_codec_identity: "velorix-standing-program-checkpoint-v1".into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        };
        let input = catalog_input_relation_schema(&catalog).unwrap();
        OrderedWindowRuntime::new_with_logical_plan(
            identity, catalog, input, output, sql, plan, logical,
        )
        .unwrap()
    }

    fn apply(
        rt: &mut OrderedWindowRuntime,
        rows: &[(i64, &str, Option<i128>, i64)],
    ) -> RecordBatch {
        let x = Decimal128Array::from_iter(rows.iter().map(|r| r.2))
            .with_precision_and_scale(24, 2)
            .unwrap();
        let batch = RecordBatch::try_new(
            datafusion_schema_from_catalog(&rt.catalog).unwrap(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(x),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))),
            ],
        )
        .unwrap();
        let start = rt
            .input_frontiers
            .first()
            .map_or(0, |f| f.committed_offset_exclusive);
        let input = RelationInputBatch::source_relation(
            "r".into(),
            "v1".into(),
            "s".into(),
            0,
            rt.catalog.schema_fingerprint.to_string(),
            start,
            start + rows.len() as u64,
            None,
            vec![batch],
        );
        let epoch = rt.logical_epoch + 1;
        let key = EpochIdempotencyKey::new(epoch.to_string()).unwrap();
        let commit = rt.apply_changes(epoch, key, vec![input]).unwrap();
        commit.output_batches[0].batches[0].clone()
    }

    #[test]
    fn where_uses_columns_across_identity_modes_and_filter_crossings() {
        for keys in [&["j"][..], &["k"], &["k", "j"], &[]] {
            let mut rt = runtime(keys, "WHERE k = 7 AND j = 'a' AND x > 1.0");
            let row = (7, "a", Some(101), 1);
            assert_eq!(apply(&mut rt, &[row, (8, "b", Some(101), 1)]).num_rows(), 1);
            let mut rt = OrderedWindowRuntime::restore(rt.checkpoint().unwrap()).unwrap();
            let removed = apply(&mut rt, &[(7, "a", Some(101), -1), (7, "a", Some(100), 1)]);
            assert_eq!(removed.num_rows(), 0);
            let added = apply(&mut rt, &[(7, "a", Some(100), -1), row]);
            assert_eq!(added.num_rows(), 1);
            assert_eq!(apply(&mut rt, &[(7, "a", Some(101), -1)]).num_rows(), 0);
        }
    }

    #[test]
    fn bag_predicates_preserve_signed_multiplicity_and_fractional_bounds() {
        let mut rt = runtime(&[], "WHERE k > 0 QUALIFY v < 1.005");
        let rows = [
            (0, "a", Some(100), 1),
            (1, "a", Some(100), 2),
            (2, "b", Some(101), 1),
        ];
        assert_eq!(apply(&mut rt, &rows).num_rows(), 2);
        assert_eq!(apply(&mut rt, &[(1, "a", Some(100), -1)]).num_rows(), 1);
    }

    #[test]
    fn qualify_decimal_is_exact_and_null_does_not_match() {
        for (filter, value) in [
            ("QUALIFY v = 20", 2000),
            ("QUALIFY v = -1.2", -120),
            ("QUALIFY v = 9007199254740993.01", 900719925474099301),
        ] {
            let mut rt = runtime(&["k"], filter);
            let output = apply(
                &mut rt,
                &[
                    (1, "a", None, 1),
                    (2, "b", Some(value), 1),
                    (3, "c", Some(value + 1), 1),
                ],
            );
            assert_eq!(output.num_rows(), 1, "{filter}");
            let k = output
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(k.value(0), 2);
            let restored = OrderedWindowRuntime::restore(rt.checkpoint().unwrap()).unwrap();
            assert_eq!(restored.published_output_map, rt.published_output_map);
        }
        let sql = "SELECT k, FIRST_VALUE(j) OVER (ORDER BY k) AS v FROM r QUALIFY v = 1";
        assert!(validate_supported_ordered_window_sql(sql, &catalog(&["k"])).is_err());
    }
}
