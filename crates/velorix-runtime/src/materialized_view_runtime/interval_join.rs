//! Interval overlap join runtime (Phase 8.3).
//!
//! Materializes `SELECT ... FROM left INNER JOIN right ON
//! left.start < right.end AND right.start < left.end` for non-null
//! timestamp endpoints. Probe left changes against the old right state,
//! then right changes against the updated left state. Both scans share
//! one candidate budget, including pairs rejected by the end predicate.

use super::*;
use crate::materialized_view_runtime::{
    catalog_column, semi_anti_join::catalog_for_relation_id, validate_supported_interval_join_sql,
    SupportedIntervalJoinPlanV1,
};

pub struct IntervalJoinRuntime {
    identity: StandingProgramIdentity,
    left_catalog: VelorixRelationCatalogV1,
    right_catalog: VelorixRelationCatalogV1,
    left_input_schema: RelationSchema,
    right_input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedIntervalJoinPlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    left_intervals: BTreeMap<String, IntervalRow>,
    right_intervals: BTreeMap<String, IntervalRow>,
    left_by_start: BTreeSet<(i64, String)>,
    right_by_start: BTreeSet<(i64, String)>,
    left_lengths: BTreeMap<u64, usize>,
    right_lengths: BTreeMap<u64, usize>,
    published_output_map: BTreeMap<String, DeltaRecord>,
    published_batch: RecordBatch,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    applied_epochs: BTreeMap<String, LogicalEpoch>,
    logical_epoch: LogicalEpoch,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct IntervalRow {
    key: Value,
    start_ns: i64,
    end_ns: i64,
    values: BTreeMap<String, Value>,
    weight: i64,
}

type IntervalSidePatch = (Vec<(String, Option<IntervalRow>)>, Vec<(IntervalRow, i64)>);

impl IntervalJoinRuntime {
    pub fn new_with_logical_plan(
        identity: StandingProgramIdentity,
        catalogs: Vec<VelorixRelationCatalogV1>,
        input_schemas: Vec<RelationSchema>,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedIntervalJoinPlanV1,
        logical_plan: VelorixLogicalViewPlanV1,
    ) -> Result<Self, StandingProgramRuntimeError> {
        identity.validate()?;
        validate_builtin_runtime_identity(&identity)?;
        validate_view_sql_hash(&identity, view_sql.as_str())?;
        validate_logical_view_plan(&logical_plan).map_err(|_| {
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "logical_interval_join_plan",
            }
        })?;
        validate_interval_join_contract(&catalogs, &input_schemas, &output_schema, &plan)?;
        let compiled =
            validate_supported_interval_join_sql(view_sql.as_str(), &catalogs).map_err(|_| {
                StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "interval_join_plan",
                }
            })?;
        if compiled != plan {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "interval_join_plan",
            });
        }
        let (left_catalog, right_catalog) = match catalogs.as_slice() {
            [left, right] => (left.clone(), right.clone()),
            _ => {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "interval_join_catalogs",
                })
            }
        };
        let (left_input_schema, right_input_schema) = match input_schemas.as_slice() {
            [left, right] => (left.clone(), right.clone()),
            _ => {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "interval_join_input_schemas",
                })
            }
        };
        let published_batch =
            materialized_delta_refs_to_record_batch(&output_schema, std::iter::empty(), Some(&[]))?;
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
            left_intervals: BTreeMap::new(),
            right_intervals: BTreeMap::new(),
            left_by_start: BTreeSet::new(),
            right_by_start: BTreeSet::new(),
            left_lengths: BTreeMap::new(),
            right_lengths: BTreeMap::new(),
            published_output_map: BTreeMap::new(),
            published_batch,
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
        Ok(self.published_batch.clone())
    }

    fn materialized_page_batch(
        &self,
        page: SnapshotPageRequest,
    ) -> Result<(RecordBatch, Option<String>), StandingProgramRuntimeError> {
        let published_output = self.published_output_batch();
        materialized_delta_page_batch(
            &self.output_schema,
            &published_output,
            self.logical_epoch,
            page,
            Some(&[]),
        )
    }

    // A valid i64 endpoint pair can span more than i64::MAX nanoseconds.
    fn max_len(lengths: &BTreeMap<u64, usize>) -> u64 {
        lengths.keys().next_back().copied().unwrap_or(0)
    }

    fn inc_len(lengths: &mut BTreeMap<u64, usize>, len: u64) {
        *lengths.entry(len).or_insert(0) += 1;
    }

    fn dec_len(lengths: &mut BTreeMap<u64, usize>, len: u64) {
        if let Some(count) = lengths.get_mut(&len) {
            if *count <= 1 {
                lengths.remove(&len);
            } else {
                *count -= 1;
            }
        }
    }

    fn apply_side_incremental(
        intervals: &mut BTreeMap<String, IntervalRow>,
        by_start: &mut BTreeSet<(i64, String)>,
        lengths: &mut BTreeMap<u64, usize>,
        start_column: &str,
        end_column: &str,
        mut records: Vec<DeltaRecord>,
    ) -> Result<IntervalSidePatch, StandingProgramRuntimeError> {
        // Net the entire epoch with each touched key's prior row. A correction
        // is a signed pair, not a last-write-wins update in encoded value order.
        let mut staged = BTreeMap::<String, Option<IntervalRow>>::new();
        for record in &records {
            staged.insert(canonical_json(record.key.as_json()), None);
        }
        for key in staged.keys() {
            if let Some(row) = intervals.get(key) {
                records.push(DeltaRecord::new(
                    DeltaKey::from_json(row.key.clone()),
                    DeltaValue::from_json(Value::Object(row.values.clone().into_iter().collect())),
                    row.weight,
                ));
            }
        }
        let survivors = DeltaBatch::from_records(records)
            .net_rows()
            .map_err(|_| invalid_runtime_state())?;
        for record in survivors {
            let key = record.key.as_json();
            let slot = staged
                .get_mut(&canonical_json(key))
                .ok_or_else(invalid_runtime_state)?;
            // A key can have multiplicity, but only one surviving value.
            if record.weight <= 0 || key.is_null() || slot.is_some() {
                return Err(invalid_runtime_state());
            }
            let values = record
                .value
                .as_json()
                .as_object()
                .ok_or_else(invalid_runtime_state)?;
            let endpoint = |column: &str| {
                values
                    .get(column)
                    .and_then(Value::as_i64)
                    .ok_or_else(invalid_runtime_state)
            };
            let start_ns = endpoint(start_column)?;
            let end_ns = endpoint(end_column)?;
            if start_ns >= end_ns {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "interval_join_endpoint_order",
                });
            }
            *slot = Some(IntervalRow {
                key: key.clone(),
                start_ns,
                end_ns,
                values: values.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                weight: record.weight,
            });
        }

        let mut deltas = Vec::new();
        let mut rollback = Vec::new();
        for (key, after) in staged {
            let before = intervals.get(&key);
            if before == after.as_ref() {
                continue;
            }
            if let Some(row) = before {
                // Both restore and staging require strictly positive weights.
                deltas.push((row.clone(), -row.weight));
            }
            if let Some(row) = &after {
                deltas.push((row.clone(), row.weight));
            }
            let old = Self::replace_interval(intervals, by_start, lengths, &key, after);
            rollback.push((key, old));
        }
        Ok((rollback, deltas))
    }

    fn replace_interval(
        intervals: &mut BTreeMap<String, IntervalRow>,
        by_start: &mut BTreeSet<(i64, String)>,
        lengths: &mut BTreeMap<u64, usize>,
        key: &str,
        next: Option<IntervalRow>,
    ) -> Option<IntervalRow> {
        let old = intervals.remove(key);
        if let Some(row) = &old {
            by_start.remove(&(row.start_ns, key.to_owned()));
            Self::dec_len(lengths, row.end_ns.abs_diff(row.start_ns));
        }
        if let Some(row) = next {
            by_start.insert((row.start_ns, key.to_owned()));
            Self::inc_len(lengths, row.end_ns.abs_diff(row.start_ns));
            intervals.insert(key.to_owned(), row);
        }
        old
    }

    fn rollback_side(
        intervals: &mut BTreeMap<String, IntervalRow>,
        by_start: &mut BTreeSet<(i64, String)>,
        lengths: &mut BTreeMap<u64, usize>,
        rollback: Vec<(String, Option<IntervalRow>)>,
    ) {
        for (key, before) in rollback {
            let _ = Self::replace_interval(intervals, by_start, lengths, &key, before);
        }
    }

    fn probe_interval_pair(
        &self,
        left_row: &IntervalRow,
        right_row: &IntervalRow,
        weights: (i64, i64),
        touched: &mut BTreeMap<String, DeltaRecord>,
        remaining: &mut u64,
    ) -> Result<(), StandingProgramRuntimeError> {
        *remaining = remaining.checked_sub(1).ok_or(
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "interval_join_resource_contract",
            },
        )?;
        if left_row.start_ns >= right_row.end_ns || right_row.start_ns >= left_row.end_ns {
            return Ok(());
        }
        let weight = weights
            .0
            .checked_mul(weights.1)
            .ok_or_else(invalid_runtime_state)?;
        if weight == 0 {
            return Ok(());
        }
        let mut output = serde_json::Map::new();
        for column in &self.plan.output_columns {
            let value = left_row
                .values
                .get(&column.left_column_id)
                .ok_or_else(invalid_runtime_state)?;
            output.insert(column.output_name.clone(), value.clone());
        }
        let right_key = right_row
            .values
            .get(&self.plan.right_key_column_id)
            .ok_or_else(invalid_runtime_state)?;
        output.insert(self.plan.right_key_output_name.clone(), right_key.clone());
        let key_json = Value::Object(output);
        let key_str = canonical_json(&key_json);
        match touched.get_mut(&key_str) {
            Some(existing) => {
                existing.weight = existing
                    .weight
                    .checked_add(weight)
                    .ok_or_else(invalid_runtime_state)?;
            }
            None => {
                touched.insert(
                    key_str,
                    DeltaRecord::new(
                        DeltaKey::from_json(key_json),
                        DeltaValue::from_json(Value::Object(serde_json::Map::new())),
                        weight,
                    ),
                );
            }
        }
        Ok(())
    }

    /// Left columns the runtime must carry in state: the output projection
    /// plus the left endpoints.
    fn left_state_columns(plan: &SupportedIntervalJoinPlanV1) -> Vec<String> {
        let mut columns = BTreeSet::new();
        for column in &plan.output_columns {
            columns.insert(column.left_column_id.clone());
        }
        columns.insert(plan.left_start_column_id.clone());
        columns.insert(plan.left_end_column_id.clone());
        columns.into_iter().collect()
    }

    /// Right columns the runtime must carry in state: the right endpoints
    /// and the right key.
    fn right_state_columns(plan: &SupportedIntervalJoinPlanV1) -> Vec<String> {
        let mut columns = BTreeSet::new();
        columns.insert(plan.right_start_column_id.clone());
        columns.insert(plan.right_end_column_id.clone());
        columns.insert(plan.right_key_column_id.clone());
        columns.into_iter().collect()
    }
}

impl StandingProgramRuntime for IntervalJoinRuntime {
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
        let left_value_columns = Self::left_state_columns(&self.plan);
        let right_value_columns = Self::right_state_columns(&self.plan);
        let mut left_records = Vec::new();
        let mut right_records = Vec::new();
        for input in &input_changes {
            let (side, schema, catalog, start_column, end_column, target) =
                if input.relation_id == self.plan.left_input_relation_id {
                    (
                        "left",
                        &self.left_input_schema,
                        &self.left_catalog,
                        self.plan.left_start_column_id.as_str(),
                        self.plan.left_end_column_id.as_str(),
                        &mut left_records,
                    )
                } else if input.relation_id == self.plan.right_input_relation_id {
                    (
                        "right",
                        &self.right_input_schema,
                        &self.right_catalog,
                        self.plan.right_start_column_id.as_str(),
                        self.plan.right_end_column_id.as_str(),
                        &mut right_records,
                    )
                } else {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "interval_join_input_relation",
                    });
                };
            validate_input_matches_schema(input, schema, "interval_join_input")?;
            let delta = if let Some(empty_delta) = published_input_empty_delta(input, catalog)? {
                empty_delta
            } else {
                let mut columns = BTreeSet::new();
                columns.insert(start_column.to_string());
                columns.insert(end_column.to_string());
                columns.extend(
                    (if side == "left" {
                        &left_value_columns
                    } else {
                        &right_value_columns
                    })
                    .iter()
                    .cloned(),
                );
                arrow_record_batches_to_key_multi_value_delta_batch(
                    catalog,
                    &input.relation_id,
                    &input.relation_version,
                    &input.schema_fingerprint,
                    if side == "left" {
                        std::slice::from_ref(&self.plan.left_key_column_id)
                    } else {
                        std::slice::from_ref(&self.plan.right_key_column_id)
                    },
                    &columns.into_iter().collect::<Vec<_>>(),
                    &input.batches,
                )
                .map_err(|_| {
                    StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "interval_join_input_batch",
                    }
                })?
            };
            target.extend_from_slice(delta.records());
            advance_input_frontier(&mut next_frontiers, input)?;
            advance_input_event_time_frontier(&mut next_event_time_frontiers, input)?;
        }

        let (left_rollback, left_deltas) = Self::apply_side_incremental(
            &mut self.left_intervals,
            &mut self.left_by_start,
            &mut self.left_lengths,
            self.plan.left_start_column_id.as_str(),
            self.plan.left_end_column_id.as_str(),
            left_records,
        )?;
        if u64::try_from(self.left_intervals.len()).unwrap_or(u64::MAX)
            > self.plan.resource_contract.max_intervals_per_side
        {
            Self::rollback_side(
                &mut self.left_intervals,
                &mut self.left_by_start,
                &mut self.left_lengths,
                left_rollback,
            );
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "interval_join_resource_contract",
            });
        }
        let mut touched_pairs = BTreeMap::new();
        // V1 has no separate comparison limit. Each candidate can emit at most
        // one match, so the same ceiling bounds both work and emitted matches.
        let mut remaining = self.plan.resource_contract.max_matches_per_epoch;
        let right_max_len = Self::max_len(&self.right_lengths);
        for (left_row, dw_left) in &left_deltas {
            let min_start = left_row.start_ns.saturating_sub_unsigned(right_max_len);
            for (_, right_key) in self.right_by_start.range((
                std::ops::Bound::Included((min_start, String::new())),
                std::ops::Bound::Excluded((left_row.end_ns, String::new())),
            )) {
                let right_row = &self.right_intervals[right_key];
                if let Err(err) = self.probe_interval_pair(
                    left_row,
                    right_row,
                    (*dw_left, right_row.weight),
                    &mut touched_pairs,
                    &mut remaining,
                ) {
                    Self::rollback_side(
                        &mut self.left_intervals,
                        &mut self.left_by_start,
                        &mut self.left_lengths,
                        left_rollback,
                    );
                    return Err(err);
                }
            }
        }
        let (right_rollback, right_deltas) = match Self::apply_side_incremental(
            &mut self.right_intervals,
            &mut self.right_by_start,
            &mut self.right_lengths,
            self.plan.right_start_column_id.as_str(),
            self.plan.right_end_column_id.as_str(),
            right_records,
        ) {
            Ok(res) => res,
            Err(err) => {
                Self::rollback_side(
                    &mut self.left_intervals,
                    &mut self.left_by_start,
                    &mut self.left_lengths,
                    left_rollback,
                );
                return Err(err);
            }
        };
        if u64::try_from(self.right_intervals.len()).unwrap_or(u64::MAX)
            > self.plan.resource_contract.max_intervals_per_side
        {
            Self::rollback_side(
                &mut self.right_intervals,
                &mut self.right_by_start,
                &mut self.right_lengths,
                right_rollback,
            );
            Self::rollback_side(
                &mut self.left_intervals,
                &mut self.left_by_start,
                &mut self.left_lengths,
                left_rollback,
            );
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "interval_join_resource_contract",
            });
        }
        let left_max_len = Self::max_len(&self.left_lengths);
        for (right_row, dw_right) in &right_deltas {
            let min_start = right_row.start_ns.saturating_sub_unsigned(left_max_len);
            for (_, left_key) in self.left_by_start.range((
                std::ops::Bound::Included((min_start, String::new())),
                std::ops::Bound::Excluded((right_row.end_ns, String::new())),
            )) {
                let left_row = &self.left_intervals[left_key];
                if let Err(err) = self.probe_interval_pair(
                    left_row,
                    right_row,
                    (left_row.weight, *dw_right),
                    &mut touched_pairs,
                    &mut remaining,
                ) {
                    Self::rollback_side(
                        &mut self.right_intervals,
                        &mut self.right_by_start,
                        &mut self.right_lengths,
                        right_rollback,
                    );
                    Self::rollback_side(
                        &mut self.left_intervals,
                        &mut self.left_by_start,
                        &mut self.left_lengths,
                        left_rollback,
                    );
                    return Err(err);
                }
            }
        }
        let output_delta = DeltaBatch::from_records(
            touched_pairs
                .into_values()
                .filter(|record| record.weight != 0),
        );
        let output_rollback =
            match apply_delta_to_keyed_map(&mut self.published_output_map, &output_delta) {
                Ok(rb) => rb,
                Err(err) => {
                    Self::rollback_side(
                        &mut self.right_intervals,
                        &mut self.right_by_start,
                        &mut self.right_lengths,
                        right_rollback,
                    );
                    Self::rollback_side(
                        &mut self.left_intervals,
                        &mut self.left_by_start,
                        &mut self.left_lengths,
                        left_rollback,
                    );
                    return Err(err);
                }
            };
        if self.published_output_map.len() as u64
            > self.plan.resource_contract.max_matches_per_epoch
        {
            rollback_keyed_map(&mut self.published_output_map, output_rollback);
            Self::rollback_side(
                &mut self.right_intervals,
                &mut self.right_by_start,
                &mut self.right_lengths,
                right_rollback,
            );
            Self::rollback_side(
                &mut self.left_intervals,
                &mut self.left_by_start,
                &mut self.left_lengths,
                left_rollback,
            );
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "interval_join_resource_contract",
            });
        }
        // Validate and update cached Arrow output batch incrementally when insert-only.
        let all_positive = output_delta.records().iter().all(|r| r.weight > 0);
        let next_batch_res = if all_positive {
            let schema = self.published_batch.schema();
            if output_delta.records().is_empty() {
                Ok(self.published_batch.clone())
            } else {
                materialized_delta_refs_to_record_batch(
                    &self.output_schema,
                    output_delta.records().iter(),
                    Some(&[]),
                )
                .and_then(|delta_batch| {
                    if self.published_batch.num_rows() == 0 {
                        Ok(delta_batch)
                    } else {
                        arrow::compute::concat_batches(
                            &schema,
                            [&self.published_batch, &delta_batch],
                        )
                        .map_err(|_| invalid_runtime_state())
                    }
                })
            }
        } else {
            materialized_delta_refs_to_record_batch(
                &self.output_schema,
                self.published_output_map.values(),
                Some(&[]),
            )
        };
        let (next_batch, output_batches) = match next_batch_res {
            Ok(batch) => (
                batch.clone(),
                vec![ViewOutputBatch {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema_fingerprint(),
                    batches: vec![batch],
                }],
            ),
            Err(err) => {
                rollback_keyed_map(&mut self.published_output_map, output_rollback);
                Self::rollback_side(
                    &mut self.right_intervals,
                    &mut self.right_by_start,
                    &mut self.right_lengths,
                    right_rollback,
                );
                Self::rollback_side(
                    &mut self.left_intervals,
                    &mut self.left_by_start,
                    &mut self.left_lengths,
                    left_rollback,
                );
                return Err(err);
            }
        };
        self.published_batch = next_batch;
        // Commit staged state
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
        let payload = IntervalJoinCheckpointPayload {
            schema_version: CHECKPOINT_PAYLOAD_SCHEMA_VERSION,
            runtime_kind: INTERVAL_JOIN_RUNTIME_KIND.to_string(),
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
            left_intervals: self.left_intervals.clone(),
            right_intervals: self.right_intervals.clone(),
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
        let payload: IntervalJoinCheckpointPayload =
            velorix_core::arrow_state::from_state(&state_payload.payload)
                .map_err(|_| invalid_checkpoint())?;
        if payload.schema_version != CHECKPOINT_PAYLOAD_SCHEMA_VERSION
            || payload.runtime_kind != INTERVAL_JOIN_RUNTIME_KIND
        {
            return Err(invalid_checkpoint());
        }
        validate_interval_join_contract(
            &[payload.left_catalog.clone(), payload.right_catalog.clone()],
            &[
                payload.left_input_schema.clone(),
                payload.right_input_schema.clone(),
            ],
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
        let compiled = validate_supported_interval_join_sql(
            payload.view_sql.as_str(),
            &[payload.left_catalog.clone(), payload.right_catalog.clone()],
        )
        .map_err(|_| invalid_checkpoint())?;
        if compiled != payload.plan {
            return Err(invalid_checkpoint());
        }
        // Indexes are reconstructed, not serialized. Never build a range
        // from reversed bounds or a key inconsistent with its retained row.
        let plan = &payload.plan;
        for (rows, key, start, end, columns) in [
            (
                &payload.left_intervals,
                &plan.left_key_column_id,
                &plan.left_start_column_id,
                &plan.left_end_column_id,
                Self::left_state_columns(plan),
            ),
            (
                &payload.right_intervals,
                &plan.right_key_column_id,
                &plan.right_start_column_id,
                &plan.right_end_column_id,
                Self::right_state_columns(plan),
            ),
        ] {
            if u64::try_from(rows.len()).unwrap_or(u64::MAX)
                > plan.resource_contract.max_intervals_per_side
            {
                return Err(invalid_checkpoint());
            }
            for (id, row) in rows {
                if row.weight <= 0
                    || row.start_ns >= row.end_ns
                    || row.key.is_null()
                    || *id != canonical_json(&row.key)
                    || row.values.keys().ne(columns.iter())
                    || row.values.get(key) != Some(&row.key)
                    || row.values.get(start).and_then(Value::as_i64) != Some(row.start_ns)
                    || row.values.get(end).and_then(Value::as_i64) != Some(row.end_ns)
                {
                    return Err(invalid_checkpoint());
                }
            }
        }
        validate_published_output(&payload.published_output)?;
        let mut applied_epochs = payload
            .applied_epochs
            .into_iter()
            .map(|entry| (entry.idempotency_key, entry.logical_epoch))
            .collect();
        retain_recent_applied_epochs(&mut applied_epochs);
        let left_by_start = payload
            .left_intervals
            .iter()
            .map(|(k, r)| (r.start_ns, k.clone()))
            .collect();
        let right_by_start = payload
            .right_intervals
            .iter()
            .map(|(k, r)| (r.start_ns, k.clone()))
            .collect();
        let mut left_lengths = BTreeMap::new();
        for r in payload.left_intervals.values() {
            Self::inc_len(&mut left_lengths, r.end_ns.abs_diff(r.start_ns));
        }
        let mut right_lengths = BTreeMap::new();
        for r in payload.right_intervals.values() {
            Self::inc_len(&mut right_lengths, r.end_ns.abs_diff(r.start_ns));
        }
        let published_output_map = delta_batch_to_keyed_map(&payload.published_output)?;
        let published_batch = materialized_delta_refs_to_record_batch(
            &payload.output_schema,
            published_output_map.values(),
            Some(&[]),
        )?;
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
            left_intervals: payload.left_intervals,
            right_intervals: payload.right_intervals,
            left_by_start,
            right_by_start,
            left_lengths,
            right_lengths,
            published_output_map,
            published_batch,
            input_frontiers: checkpoint.input_frontiers,
            input_event_time_frontiers: checkpoint.input_event_time_frontiers,
            applied_epochs,
            logical_epoch: checkpoint.logical_epoch,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct IntervalJoinCheckpointPayload {
    schema_version: u32,
    runtime_kind: String,
    left_catalog: VelorixRelationCatalogV1,
    right_catalog: VelorixRelationCatalogV1,
    left_input_schema: RelationSchema,
    right_input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedIntervalJoinPlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    left_intervals: BTreeMap<String, IntervalRow>,
    right_intervals: BTreeMap<String, IntervalRow>,
    published_output: DeltaBatch,
    applied_epochs: Vec<GenericAppliedEpoch>,
    logical_epoch: LogicalEpoch,
}

pub(super) const INTERVAL_JOIN_RUNTIME_KIND: &str = "interval_join";

fn validate_interval_join_contract(
    catalogs: &[VelorixRelationCatalogV1],
    input_schemas: &[RelationSchema],
    output_schema: &RelationSchema,
    plan: &SupportedIntervalJoinPlanV1,
) -> Result<(), StandingProgramRuntimeError> {
    if plan.schema_version != 1 || catalogs.len() != 2 || input_schemas.len() != 2 {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "interval_join_contract",
        });
    }
    let left_catalog = catalog_for_relation_id(catalogs, &plan.left_input_relation_id)?;
    let right_catalog = catalog_for_relation_id(catalogs, &plan.right_input_relation_id)?;
    if left_catalog.relation_schema.relation_id == right_catalog.relation_schema.relation_id {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "interval_join_contract",
        });
    }
    catalog_column(left_catalog, &plan.left_key_column_id)?;
    catalog_column(left_catalog, &plan.left_start_column_id)?;
    catalog_column(left_catalog, &plan.left_end_column_id)?;
    catalog_column(right_catalog, &plan.right_key_column_id)?;
    catalog_column(right_catalog, &plan.right_start_column_id)?;
    catalog_column(right_catalog, &plan.right_end_column_id)?;
    if plan.output_columns.is_empty() {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "interval_join_contract",
        });
    }
    let mut output_names = BTreeSet::new();
    for column in &plan.output_columns {
        catalog_column(left_catalog, &column.left_column_id)?;
        if !output_names.insert(column.output_name.clone())
            || column.output_name == plan.right_key_output_name
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "interval_join_contract",
            });
        }
    }
    let expected_left = catalog_input_relation_schema(left_catalog).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "interval_join_left_input_schema",
        }
    })?;
    let expected_right = catalog_input_relation_schema(right_catalog).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "interval_join_right_input_schema",
        }
    })?;
    if expected_left != input_schemas[0] || expected_right != input_schemas[1] {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "interval_join_input_schemas",
        });
    }
    if output_schema.columns.len() != plan.output_columns.len() + 1
        || output_schema
            .primary_key
            .iter()
            .ne(output_schema.columns.iter().map(|column| &column.name))
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "interval_join_output_schema",
        });
    }
    let projection = plan
        .output_columns
        .iter()
        .map(|column| (left_catalog, &column.left_column_id, &column.output_name))
        .chain(std::iter::once((
            right_catalog,
            &plan.right_key_column_id,
            &plan.right_key_output_name,
        )));
    for ((catalog, id, name), column) in projection.zip(&output_schema.columns) {
        if &column.name != name
            || column.nullable
            || column.data_type != sql_type_from_catalog_column(catalog_column(catalog, id)?)?
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "interval_join_output_schema",
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use velorix_core::{
        example_fixtures::orders_sum_count_relation_catalog,
        relation::{datafusion_schema_from_catalog, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID},
        standing_program::{BuiltinRuntimeIdentity, NativeCodePolicy},
        view_plan::lower_supported_interval_join_sql_to_logical_plan,
    };

    fn catalog(name: &str, key: &str) -> VelorixRelationCatalogV1 {
        let mut schema = orders_sum_count_relation_catalog().unwrap().relation_schema;
        schema.relation_id = name.into();
        schema.relation_name = name.into();
        schema.primary_key_column_ids = vec![key.into()];
        let endpoint = schema.columns[1].clone();
        schema.columns.insert(2, endpoint);
        for (index, name) in [key, "slot_start", "slot_end", "weight"].iter().enumerate() {
            let column = &mut schema.columns[index];
            column.name = (*name).into();
            column.column_id = (*name).into();
            column.ordinal = index as u32;
        }
        VelorixRelationCatalogV1::from_relation_schema(
            schema,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()
    }

    fn runtime() -> IntervalJoinRuntime {
        let catalogs = vec![
            catalog("rides", "ride_id"),
            catalog("vehicles", "vehicle_id"),
        ];
        let schemas = catalogs
            .iter()
            .map(|c| catalog_input_relation_schema(c).unwrap())
            .collect::<Vec<_>>();
        let mut output = schemas[0].clone();
        output.relation_id = "pairs".into();
        output.relation_name = "pairs".into();
        output.schema_fingerprint = "interval-v1".into();
        output.columns.push(schemas[1].columns[0].clone());
        output.primary_key = output.columns.iter().map(|c| c.name.clone()).collect();
        let sql = "select r.ride_id, r.slot_start, r.slot_end from rides r join vehicles v \
                   on r.slot_start < v.slot_end and v.slot_start < r.slot_end";
        let identity = StandingProgramIdentity {
            tenant_id: "tenant".into(),
            program_id: "join".into(),
            view_ids: vec![output.relation_id.clone()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: stable_bytes_hash(b"input"),
            output_schema_hash: stable_bytes_hash(b"output"),
            planner_identity: "planner".into(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: CRATE_NAME.into(),
                version: "1".into(),
            }],
            runtime_capabilities: vec!["materialized-view-runtime-v1".into()],
            runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
            checkpoint_codec_identity: "velorix-standing-program-checkpoint-v1".into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        };
        let plan = validate_supported_interval_join_sql(sql, &catalogs).unwrap();
        let logical =
            lower_supported_interval_join_sql_to_logical_plan(sql, &catalogs, &output).unwrap();
        IntervalJoinRuntime::new_with_logical_plan(
            identity,
            catalogs,
            schemas,
            output,
            sql.into(),
            plan,
            logical,
        )
        .unwrap()
    }

    fn input(
        catalog: &VelorixRelationCatalogV1,
        offset: u64,
        rows: &[(&str, i64, i64, i64)],
    ) -> RelationInputBatch {
        let batch = RecordBatch::try_new(
            datafusion_schema_from_catalog(catalog).unwrap(),
            vec![
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))),
            ],
        )
        .unwrap();
        RelationInputBatch::source_relation(
            catalog.relation_schema.relation_id.clone(),
            catalog.relation_schema.relation_version.clone(),
            "stream".into(),
            0,
            catalog.schema_fingerprint.to_string(),
            offset,
            offset + rows.len() as u64,
            None,
            vec![batch],
        )
    }

    #[test]
    fn nonmatches_share_one_budget_and_failed_epoch_is_retryable() {
        let mut rt = runtime();
        // Long intervals widen both probes, but no two opposite intervals overlap.
        let seed = vec![
            input(&rt.left_catalog, 0, &[("z", 0, 100, 1)]),
            input(
                &rt.right_catalog,
                0,
                &[("a", 110, 120, 1), ("b", 1000, 1100, 1)],
            ),
        ];
        rt.apply_changes(1, EpochIdempotencyKey::new("seed").unwrap(), seed)
            .unwrap();
        rt.plan.resource_contract.max_matches_per_epoch = 1;
        let before = rt.checkpoint().unwrap();
        let key = EpochIdempotencyKey::new("probe").unwrap();
        let changes = vec![
            input(&rt.left_catalog, 1, &[("x", 130, 135, 1)]),
            input(&rt.right_catalog, 2, &[("c", 150, 160, 1)]),
        ];
        assert!(matches!(
            rt.apply_changes(2, key.clone(), changes.clone()),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "interval_join_resource_contract"
            })
        ));
        assert_eq!(rt.checkpoint().unwrap(), before);
        assert_eq!(rt.left_by_start.len(), 1);
        assert_eq!(rt.right_by_start.len(), 2);
        assert_eq!(rt.left_lengths, BTreeMap::from([(100, 1)]));
        assert_eq!(rt.right_lengths, BTreeMap::from([(10, 1), (100, 1)]));

        // Exhaustion in the first pass also rolls back the whole side.
        let two_left = input(
            &rt.left_catalog,
            1,
            &[("x", 130, 135, 1), ("y", 140, 145, 1)],
        );
        assert!(matches!(
            rt.apply_changes(2, key.clone(), vec![two_left]),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "interval_join_resource_contract"
            })
        ));
        assert_eq!(rt.checkpoint().unwrap(), before);

        // An earlier edit on this side must also roll back on repeated key overflow.
        let overflow = input(
            &rt.left_catalog,
            1,
            &[("x", 130, 135, 1), ("z", 0, 100, i64::MAX)],
        );
        assert!(rt.apply_changes(2, key.clone(), vec![overflow]).is_err());
        assert_eq!(rt.checkpoint().unwrap(), before);
        rt.plan.resource_contract.max_matches_per_epoch = 2;
        let commit = rt.apply_changes(2, key, changes).unwrap();
        assert!(commit.output_deltas[0].delta.records().is_empty());
        assert_eq!(rt.logical_epoch(), 2);
    }

    #[test]
    fn wide_interval_survives_restore_and_weight_product_overflow_rolls_back() {
        let mut rt = runtime();
        let left = input(&rt.left_catalog, 0, &[("wide", i64::MIN, i64::MAX, 1)]);
        rt.apply_changes(1, EpochIdempotencyKey::new("wide").unwrap(), vec![left])
            .unwrap();
        let before = rt.checkpoint().unwrap();
        let mut rt = IntervalJoinRuntime::restore(before.clone()).unwrap();
        let key = EpochIdempotencyKey::new("right").unwrap();
        let increment = input(&rt.left_catalog, 1, &[("wide", i64::MIN, i64::MAX, 1)]);
        let overflow = input(&rt.right_catalog, 0, &[("r", 10, 11, i64::MAX)]);
        assert!(rt
            .apply_changes(2, key.clone(), vec![increment, overflow])
            .is_err());
        assert_eq!(rt.checkpoint().unwrap(), before);
        let right = input(&rt.right_catalog, 0, &[("r", 10, 11, 1)]);
        let commit = rt.apply_changes(2, key, vec![right]).unwrap();
        assert_eq!(commit.output_deltas[0].delta.records().len(), 1);
        assert_eq!(commit.output_deltas[0].delta.records()[0].weight, 1);
    }

    #[test]
    fn same_key_corrections_match_in_both_value_orders_on_either_side() {
        for left in [true, false] {
            let mut rt = runtime();
            let (changing, fixed) = if left {
                (rt.left_catalog.clone(), &rt.right_catalog)
            } else {
                (rt.right_catalog.clone(), &rt.left_catalog)
            };
            let seed = vec![
                input(&changing, 0, &[("k", 30, 40, 1)]),
                input(fixed, 0, &[("v", 11, 12, 1)]),
            ];
            rt.apply_changes(1, EpochIdempotencyKey::new("seed").unwrap(), seed)
                .unwrap();
            for (epoch, offset, old, new, weight) in [(2, 1, 30, 10, 1), (3, 3, 10, 30, -1)] {
                let change = input(
                    &changing,
                    offset,
                    &[("k", old, old + 10, -1), ("k", new, new + 10, 1)],
                );
                let commit = rt
                    .apply_changes(
                        epoch,
                        EpochIdempotencyKey::new(epoch.to_string()).unwrap(),
                        vec![change],
                    )
                    .unwrap();
                let delta = commit.output_deltas[0].delta.records();
                assert_eq!(delta.len(), 1);
                assert_eq!(delta[0].weight, weight);
                let checkpoint = rt.checkpoint().unwrap();
                rt = IntervalJoinRuntime::restore(checkpoint.clone()).unwrap();
                assert_eq!(rt.checkpoint().unwrap(), checkpoint);
                assert_eq!(rt.published_batch.num_rows(), usize::from(weight > 0));
            }
        }
    }

    #[test]
    fn conflicting_values_and_unmatched_retractions_are_atomic() {
        let mut rt = runtime();
        let seed = input(&rt.left_catalog, 0, &[("k", 10, 20, 1)]);
        rt.apply_changes(1, EpochIdempotencyKey::new("seed").unwrap(), vec![seed])
            .unwrap();
        let before = rt.checkpoint().unwrap();
        let key = EpochIdempotencyKey::new("replace").unwrap();
        for weight in [1, -1] {
            let change = input(&rt.left_catalog, 1, &[("k", 30, 40, weight)]);
            assert!(rt.apply_changes(2, key.clone(), vec![change]).is_err());
            assert_eq!(rt.checkpoint().unwrap(), before);
        }
        let changes = vec![
            input(&rt.left_catalog, 1, &[("k", 30, 40, 1)]),
            input(&rt.left_catalog, 2, &[("k", 10, 20, -1)]),
        ];
        rt.apply_changes(2, key, changes).unwrap();
        assert_eq!(rt.left_intervals.values().next().unwrap().start_ns, 30);
    }

    #[test]
    fn cancelling_matches_still_charge_both_probes() {
        let mut rt = runtime();
        let seed = input(&rt.right_catalog, 0, &[("v", 0, 2, 1)]);
        rt.apply_changes(1, EpochIdempotencyKey::new("seed").unwrap(), vec![seed])
            .unwrap();
        let changes = vec![
            input(&rt.left_catalog, 0, &[("k", 1, 3, 1)]),
            input(&rt.right_catalog, 1, &[("v", 0, 2, -1)]),
        ];
        let key = EpochIdempotencyKey::new("cancel").unwrap();
        rt.plan.resource_contract.max_matches_per_epoch = 1;
        let before = rt.checkpoint().unwrap();
        let index = rt.right_by_start.clone();
        assert!(matches!(
            rt.apply_changes(2, key.clone(), changes.clone()),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "interval_join_resource_contract"
            })
        ));
        assert_eq!(rt.checkpoint().unwrap(), before);
        assert!(rt.left_by_start.is_empty() && rt.left_lengths.is_empty());
        assert_eq!(rt.right_by_start, index);
        assert_eq!(rt.right_lengths, BTreeMap::from([(2, 1)]));
        rt.plan.resource_contract.max_matches_per_epoch = 2;
        let commit = rt.apply_changes(2, key, changes).unwrap();
        assert!(commit.output_deltas[0].delta.records().is_empty());
        assert!(rt.published_output_map.is_empty());
        assert!(rt.right_by_start.is_empty() && rt.right_lengths.is_empty());
        assert_eq!(rt.left_by_start.len(), 1);
    }

    #[test]
    fn touching_and_one_tick_overlap_at_both_limits() {
        for start in [i64::MIN, i64::MAX - 4] {
            for left in [true, false] {
                let mut rt = runtime();
                let (fixed, changing) = if left {
                    (&rt.left_catalog, &rt.right_catalog)
                } else {
                    (&rt.right_catalog, &rt.left_catalog)
                };
                let seed = input(fixed, 0, &[("v", start, start + 2, 1)]);
                let probe = input(
                    changing,
                    0,
                    &[
                        ("a", start + 2, start + 4, 1),
                        ("b", start + 1, start + 4, 1),
                    ],
                );
                rt.apply_changes(1, EpochIdempotencyKey::new("seed").unwrap(), vec![seed])
                    .unwrap();
                let commit = rt
                    .apply_changes(2, EpochIdempotencyKey::new("probe").unwrap(), vec![probe])
                    .unwrap();
                let delta = commit.output_deltas[0].delta.records();
                assert_eq!(delta.len(), 1);
                let name = if left {
                    &rt.plan.right_key_output_name
                } else {
                    &rt.plan.output_columns[0].output_name
                };
                assert_eq!(delta[0].key.as_json()[name.as_str()], "b");
            }
        }
    }

    #[test]
    fn restore_rejects_inconsistent_rows_even_with_fresh_content_hash() {
        let mut rt = runtime();
        let seed = vec![
            input(&rt.left_catalog, 0, &[("k", 10, 20, 1)]),
            input(&rt.right_catalog, 0, &[("v", 30, 40, 1)]),
        ];
        rt.apply_changes(1, EpochIdempotencyKey::new("seed").unwrap(), seed)
            .unwrap();
        let checkpoint = rt.checkpoint().unwrap();
        for left in [true, false] {
            for case in 0..5 {
                let mut changed = IntervalJoinRuntime::restore(checkpoint.clone()).unwrap();
                let (rows, start, key) = if left {
                    (
                        &mut changed.left_intervals,
                        &changed.plan.left_start_column_id,
                        &changed.plan.left_key_column_id,
                    )
                } else {
                    (
                        &mut changed.right_intervals,
                        &changed.plan.right_start_column_id,
                        &changed.plan.right_key_column_id,
                    )
                };
                let row = rows.values_mut().next().unwrap();
                match case {
                    0 => {
                        row.start_ns = row.end_ns + 1;
                        row.values.insert(start.clone(), row.start_ns.into());
                    }
                    1 => row.weight = 0,
                    2 => row.start_ns += 1,
                    3 => row.key = Value::from("other"),
                    _ => {
                        row.values.insert(key.clone(), Value::from("other"));
                    }
                }
                assert!(IntervalJoinRuntime::restore(changed.checkpoint().unwrap()).is_err());
            }
        }
    }

    #[test]
    fn projection_schema_is_checked_on_create_and_restore() {
        let mut rt = runtime();
        let valid = rt.output_schema.clone();
        for case in 0..4 {
            let mut schema = valid.clone();
            match case {
                0 => schema.primary_key.swap(0, 1),
                1 => {
                    schema.columns.swap(1, 2);
                    schema.primary_key.swap(1, 2);
                }
                2 => schema.columns.last_mut().unwrap().data_type = SqlDataType::Int64,
                _ => schema.columns[0].nullable = true,
            }
            let created = IntervalJoinRuntime::new_with_logical_plan(
                rt.identity.clone(),
                vec![rt.left_catalog.clone(), rt.right_catalog.clone()],
                rt.input_schemas(),
                schema.clone(),
                rt.view_sql.clone(),
                rt.plan.clone(),
                rt.logical_plan.clone(),
            );
            rt.output_schema = schema;
            let restored = IntervalJoinRuntime::restore(rt.checkpoint().unwrap());
            for result in [created, restored] {
                assert!(matches!(
                    result,
                    Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "interval_join_output_schema"
                    })
                ));
            }
        }
    }
}
