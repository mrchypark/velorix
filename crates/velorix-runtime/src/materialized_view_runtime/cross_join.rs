//! CROSS JOIN runtime (Phase 8.3).
//!
//! Materializes `SELECT ... FROM left CROSS JOIN right` for two registered
//! relations. Every epoch applies both sides atomically and recomputes the
//! full pair set from the post-epoch states, then diffs against the
//! previous output (exact, same class as the interval join full-output
//! diff). The projection must include both primary keys so output rows are
//! unique per pair (bag semantics preserved); the resource contract bounds
//! state and per-epoch output and fails the epoch closed on overflow.

use super::*;
use crate::materialized_view_runtime::{
    semi_anti_join::catalog_for_relation_id, validate_supported_cross_join_sql, CrossJoinSideV1,
    SupportedCrossJoinPlanV1,
};

pub struct CrossJoinRuntime {
    identity: StandingProgramIdentity,
    left_catalog: VelorixRelationCatalogV1,
    right_catalog: VelorixRelationCatalogV1,
    left_input_schema: RelationSchema,
    right_input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedCrossJoinPlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    left_rows: BTreeMap<String, CrossJoinRow>,
    right_rows: BTreeMap<String, CrossJoinRow>,
    published_batch: RecordBatch,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    applied_epochs: BTreeMap<String, LogicalEpoch>,
    logical_epoch: LogicalEpoch,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CrossJoinRow {
    values: BTreeMap<String, Value>,
    weight: i64,
}

type CrossJoinSidePatch = (
    Vec<(String, Option<CrossJoinRow>)>,
    Vec<(CrossJoinRow, i64)>,
);

impl CrossJoinRuntime {
    pub fn new_with_logical_plan(
        identity: StandingProgramIdentity,
        catalogs: Vec<VelorixRelationCatalogV1>,
        input_schemas: Vec<RelationSchema>,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedCrossJoinPlanV1,
        logical_plan: VelorixLogicalViewPlanV1,
    ) -> Result<Self, StandingProgramRuntimeError> {
        identity.validate()?;
        validate_builtin_runtime_identity(&identity)?;
        validate_view_sql_hash(&identity, view_sql.as_str())?;
        validate_logical_view_plan(&logical_plan).map_err(|_| {
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "logical_cross_join_plan",
            }
        })?;
        validate_cross_join_contract(&catalogs, &input_schemas, &plan)?;
        let compiled =
            validate_supported_cross_join_sql(view_sql.as_str(), &catalogs).map_err(|_| {
                StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "cross_join_plan",
                }
            })?;
        if compiled != plan {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "cross_join_plan",
            });
        }
        let (left_catalog, right_catalog) = match catalogs.as_slice() {
            [left, right] => (left.clone(), right.clone()),
            _ => {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "cross_join_catalogs",
                })
            }
        };
        let (left_input_schema, right_input_schema) = match input_schemas.as_slice() {
            [left, right] => (left.clone(), right.clone()),
            _ => {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "cross_join_input_schemas",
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
            left_rows: BTreeMap::new(),
            right_rows: BTreeMap::new(),
            published_batch,
            input_frontiers: Vec::new(),
            input_event_time_frontiers: Vec::new(),
            applied_epochs: BTreeMap::new(),
            logical_epoch: 0,
        })
    }

    fn published_output_batch(&self) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let total = self.left_rows.len().saturating_mul(self.right_rows.len());
        let mut records = Vec::with_capacity(total);
        for left_row in self.left_rows.values() {
            for right_row in self.right_rows.values() {
                let weight = left_row
                    .weight
                    .checked_mul(right_row.weight)
                    .ok_or_else(invalid_runtime_state)?;
                if weight == 0 {
                    continue;
                }
                let mut output = serde_json::Map::new();
                for item in &self.plan.projection {
                    let value = match item.side {
                        CrossJoinSideV1::Left => left_row
                            .values
                            .get(&item.column_id)
                            .ok_or_else(invalid_runtime_state)?,
                        CrossJoinSideV1::Right => right_row
                            .values
                            .get(&item.column_id)
                            .ok_or_else(invalid_runtime_state)?,
                    };
                    output.insert(item.output_name.clone(), value.clone());
                }
                records.push(DeltaRecord::new(
                    DeltaKey::from_json(Value::Object(output)),
                    DeltaValue::from_json(Value::Object(serde_json::Map::new())),
                    weight,
                ));
            }
        }
        let net = DeltaBatch::from_records(records)
            .net_rows()
            .map_err(|_| invalid_runtime_state())?;
        Ok(DeltaBatch::from_records(net))
    }

    fn build_published_batch(&self) -> Result<RecordBatch, StandingProgramRuntimeError> {
        let total = self.left_rows.len().saturating_mul(self.right_rows.len());
        let mut fields = Vec::with_capacity(self.output_schema.columns.len());
        let mut builders = Vec::with_capacity(self.output_schema.columns.len());
        let mut left_col_specs = Vec::new();
        let mut right_col_specs = Vec::new();
        for (col_idx, col) in self.output_schema.columns.iter().enumerate() {
            let item = self
                .plan
                .projection
                .iter()
                .find(|p| p.output_name == col.name)
                .ok_or_else(invalid_runtime_state)?;
            fields.push(arrow::datatypes::Field::new(
                col.name.as_str(),
                arrow_data_type(&col.data_type)?,
                col.nullable,
            ));
            builders.push(output::OutputColumnBuilder::new(col, total)?);
            match item.side {
                CrossJoinSideV1::Left => left_col_specs.push((col_idx, item.column_id.as_str())),
                CrossJoinSideV1::Right => right_col_specs.push((col_idx, item.column_id.as_str())),
            }
        }
        // Pre-resolve projection Value references once per side (zero BTreeMap
        // lookups and zero Value clones inside the L x R Cartesian loop).
        let mut left_refs: Vec<(i64, Vec<&Value>)> = Vec::with_capacity(self.left_rows.len());
        for left_row in self.left_rows.values() {
            let mut vals = Vec::with_capacity(left_col_specs.len());
            for &(_, col_id) in &left_col_specs {
                vals.push(
                    left_row
                        .values
                        .get(col_id)
                        .ok_or_else(invalid_runtime_state)?,
                );
            }
            left_refs.push((left_row.weight, vals));
        }
        let mut right_refs: Vec<(i64, Vec<&Value>)> = Vec::with_capacity(self.right_rows.len());
        for right_row in self.right_rows.values() {
            let mut vals = Vec::with_capacity(right_col_specs.len());
            for &(_, col_id) in &right_col_specs {
                vals.push(
                    right_row
                        .values
                        .get(col_id)
                        .ok_or_else(invalid_runtime_state)?,
                );
            }
            right_refs.push((right_row.weight, vals));
        }
        for (lw, lvals) in &left_refs {
            for (rw, rvals) in &right_refs {
                let weight = lw.checked_mul(*rw).ok_or_else(invalid_runtime_state)?;
                if weight != 1 {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentityDynamic {
                        field: std::borrow::Cow::Owned(format!("generic_page_weight:{weight}")),
                    });
                }
                for ((col_idx, _), val) in left_col_specs.iter().zip(lvals.iter()) {
                    builders[*col_idx].push(val)?;
                }
                for ((col_idx, _), val) in right_col_specs.iter().zip(rvals.iter()) {
                    builders[*col_idx].push(val)?;
                }
            }
        }
        let arrays = builders
            .into_iter()
            .map(output::OutputColumnBuilder::finish)
            .collect::<Result<Vec<_>, _>>()?;
        RecordBatch::try_new(
            std::sync::Arc::new(arrow::datatypes::Schema::new(fields)),
            arrays,
        )
        .map_err(|_| invalid_runtime_state())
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
        if let Some(requested) = page.committed_epoch {
            if requested != self.logical_epoch {
                return Err(StandingProgramRuntimeError::UnavailableCommittedEpoch {
                    requested,
                    current: self.logical_epoch,
                });
            }
        }
        if page.max_rows == Some(0) {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "snapshot_page.max_rows",
            });
        }
        if page.page_token.is_none()
            && page
                .max_rows
                .is_none_or(|limit| limit >= self.published_batch.num_rows())
        {
            return Ok((self.published_batch.clone(), None));
        }
        let published_output = self.published_output_batch()?;
        materialized_delta_page_batch(
            &self.output_schema,
            &published_output,
            self.logical_epoch,
            page,
            Some(&[]),
        )
    }

    fn apply_side_incremental(
        rows: &mut BTreeMap<String, CrossJoinRow>,
        records: &[DeltaRecord],
    ) -> Result<CrossJoinSidePatch, StandingProgramRuntimeError> {
        let mut before_map: BTreeMap<String, Option<CrossJoinRow>> = BTreeMap::new();
        for record in records {
            let key = canonical_json(record.key.as_json());
            before_map
                .entry(key.clone())
                .or_insert_with(|| rows.get(&key).cloned());
            let entry = rows.entry(key.clone()).or_insert_with(|| CrossJoinRow {
                values: BTreeMap::new(),
                weight: 0,
            });
            entry.weight = entry
                .weight
                .checked_add(record.weight)
                .ok_or_else(invalid_runtime_state)?;
            if entry.weight < 0 {
                for (k, before) in before_map {
                    match before {
                        Some(r) => {
                            rows.insert(k, r);
                        }
                        None => {
                            rows.remove(&k);
                        }
                    }
                }
                return Err(invalid_runtime_state());
            }
            if entry.weight == 0 {
                rows.remove(&key);
                continue;
            }
            let obj = match record.value.as_json().as_object() {
                Some(obj) => obj,
                None => {
                    for (k, before) in before_map {
                        match before {
                            Some(r) => {
                                rows.insert(k, r);
                            }
                            None => {
                                rows.remove(&k);
                            }
                        }
                    }
                    return Err(invalid_runtime_state());
                }
            };
            entry.values = obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        }
        let mut deltas = Vec::with_capacity(before_map.len() * 2);
        let mut rollback = Vec::with_capacity(before_map.len());
        for (key, before) in before_map {
            let after = rows.get(&key).cloned();
            if let Some(ref b) = before {
                let neg = b.weight.checked_neg().ok_or_else(invalid_runtime_state)?;
                deltas.push((b.clone(), neg));
            }
            if let Some(a) = after {
                let w = a.weight;
                deltas.push((a, w));
            }
            rollback.push((key, before));
        }
        Ok((rollback, deltas))
    }

    fn rollback_side(
        rows: &mut BTreeMap<String, CrossJoinRow>,
        rollback: Vec<(String, Option<CrossJoinRow>)>,
    ) {
        for (key, before) in rollback {
            match before {
                Some(r) => {
                    rows.insert(key, r);
                }
                None => {
                    rows.remove(&key);
                }
            }
        }
    }

    fn emit_cross_pair(
        &self,
        left_row: &CrossJoinRow,
        right_row: &CrossJoinRow,
        weight: i64,
        touched: &mut BTreeMap<String, DeltaRecord>,
        op_count: &mut u64,
    ) -> Result<(), StandingProgramRuntimeError> {
        if weight == 0 {
            return Ok(());
        }
        *op_count = op_count.saturating_add(1);
        if *op_count > self.plan.resource_contract.max_pairs_per_epoch {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "cross_join_resource_contract",
            });
        }
        let mut output = serde_json::Map::new();
        for item in &self.plan.projection {
            let value = match item.side {
                CrossJoinSideV1::Left => left_row
                    .values
                    .get(&item.column_id)
                    .ok_or_else(invalid_runtime_state)?,
                CrossJoinSideV1::Right => right_row
                    .values
                    .get(&item.column_id)
                    .ok_or_else(invalid_runtime_state)?,
            };
            output.insert(item.output_name.clone(), value.clone());
        }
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
}

impl StandingProgramRuntime for CrossJoinRuntime {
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
        let mut left_records = Vec::new();
        let mut right_records = Vec::new();
        for input in &input_changes {
            let (side, schema, catalog, target) =
                if input.relation_id == self.plan.left_input_relation_id {
                    (
                        CrossJoinSideV1::Left,
                        &self.left_input_schema,
                        &self.left_catalog,
                        &mut left_records,
                    )
                } else if input.relation_id == self.plan.right_input_relation_id {
                    (
                        CrossJoinSideV1::Right,
                        &self.right_input_schema,
                        &self.right_catalog,
                        &mut right_records,
                    )
                } else {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "cross_join_input_relation",
                    });
                };
            validate_input_matches_schema(input, schema, "cross_join_input")?;
            let delta = if let Some(empty_delta) = published_input_empty_delta(input, catalog)? {
                empty_delta
            } else {
                let mut columns = BTreeSet::new();
                columns.extend(
                    self.plan
                        .projection
                        .iter()
                        .filter(|item| item.side == side)
                        .map(|item| item.column_id.clone()),
                );
                arrow_record_batches_to_key_multi_value_delta_batch(
                    catalog,
                    &input.relation_id,
                    &input.relation_version,
                    &input.schema_fingerprint,
                    &catalog.relation_schema.primary_key_column_ids,
                    &columns.into_iter().collect::<Vec<_>>(),
                    &input.batches,
                )
                .map_err(|_| {
                    StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "cross_join_input_batch",
                    }
                })?
            };
            target.extend(delta.net_rows().map_err(|_| invalid_runtime_state())?);
            advance_input_frontier(&mut next_frontiers, input)?;
            advance_input_event_time_frontier(&mut next_event_time_frontiers, input)?;
        }

        let (left_rollback, left_deltas) =
            Self::apply_side_incremental(&mut self.left_rows, &left_records)?;
        if u64::try_from(self.left_rows.len()).unwrap_or(u64::MAX)
            > self.plan.resource_contract.max_rows_per_side
        {
            Self::rollback_side(&mut self.left_rows, left_rollback);
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "cross_join_resource_contract",
            });
        }
        let has_retraction = left_deltas.iter().any(|(_, w)| *w < 0);
        let mut touched_pairs = BTreeMap::new();
        let mut direct_records = Vec::with_capacity(
            left_deltas
                .len()
                .saturating_mul(self.right_rows.len())
                .min(16_384),
        );
        let mut op_count = 0u64;
        // Pre-resolve projection column names once per epoch so inner Cartesian
        // loops never repeat `BTreeMap` lookups by column_id.
        let left_proj_cols: Vec<(&str, &str)> = self
            .plan
            .projection
            .iter()
            .filter(|item| item.side == CrossJoinSideV1::Left)
            .map(|item| (item.output_name.as_str(), item.column_id.as_str()))
            .collect();
        let right_proj_cols: Vec<(&str, &str)> = self
            .plan
            .projection
            .iter()
            .filter(|item| item.side == CrossJoinSideV1::Right)
            .map(|item| (item.output_name.as_str(), item.column_id.as_str()))
            .collect();
        if !has_retraction && !left_deltas.is_empty() && !self.right_rows.is_empty() {
            let right_vals: Vec<(i64, Vec<&Value>)> = self
                .right_rows
                .values()
                .map(|r| {
                    let mut vals = Vec::with_capacity(right_proj_cols.len());
                    for &(_, col_id) in &right_proj_cols {
                        vals.push(r.values.get(col_id).ok_or_else(invalid_runtime_state)?);
                    }
                    Ok((r.weight, vals))
                })
                .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()
                .inspect_err(|_| {
                    Self::rollback_side(&mut self.left_rows, left_rollback.clone());
                })?;
            for (left_row, dw_left) in &left_deltas {
                let mut lvals = Vec::with_capacity(left_proj_cols.len());
                for &(_, col_id) in &left_proj_cols {
                    match left_row.values.get(col_id) {
                        Some(v) => lvals.push(v),
                        None => {
                            Self::rollback_side(&mut self.left_rows, left_rollback);
                            return Err(invalid_runtime_state());
                        }
                    }
                }
                for (rw, rvals) in &right_vals {
                    let weight = match dw_left.checked_mul(*rw) {
                        Some(w) => w,
                        None => {
                            Self::rollback_side(&mut self.left_rows, left_rollback);
                            return Err(invalid_runtime_state());
                        }
                    };
                    if weight != 0 {
                        op_count = op_count.saturating_add(1);
                        if op_count > self.plan.resource_contract.max_pairs_per_epoch {
                            Self::rollback_side(&mut self.left_rows, left_rollback);
                            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                                field: "cross_join_resource_contract",
                            });
                        }
                        let mut output = serde_json::Map::with_capacity(self.plan.projection.len());
                        for ((out_name, _), val) in left_proj_cols.iter().zip(lvals.iter()) {
                            output.insert((*out_name).to_string(), (*val).clone());
                        }
                        for ((out_name, _), val) in right_proj_cols.iter().zip(rvals.iter()) {
                            output.insert((*out_name).to_string(), (*val).clone());
                        }
                        direct_records.push(DeltaRecord::new(
                            DeltaKey::from_json(Value::Object(output)),
                            DeltaValue::from_json(Value::Object(serde_json::Map::new())),
                            weight,
                        ));
                    }
                }
            }
        } else if has_retraction {
            for (left_row, dw_left) in &left_deltas {
                for right_row in self.right_rows.values() {
                    let weight = match dw_left.checked_mul(right_row.weight) {
                        Some(w) => w,
                        None => {
                            Self::rollback_side(&mut self.left_rows, left_rollback);
                            return Err(invalid_runtime_state());
                        }
                    };
                    if let Err(err) = self.emit_cross_pair(
                        left_row,
                        right_row,
                        weight,
                        &mut touched_pairs,
                        &mut op_count,
                    ) {
                        Self::rollback_side(&mut self.left_rows, left_rollback);
                        return Err(err);
                    }
                }
            }
        }
        let (right_rollback, right_deltas) =
            match Self::apply_side_incremental(&mut self.right_rows, &right_records) {
                Ok(res) => res,
                Err(err) => {
                    Self::rollback_side(&mut self.left_rows, left_rollback);
                    return Err(err);
                }
            };
        if u64::try_from(self.right_rows.len()).unwrap_or(u64::MAX)
            > self.plan.resource_contract.max_rows_per_side
            || (self.left_rows.len() as u128) * (self.right_rows.len() as u128)
                > u128::from(self.plan.resource_contract.max_pairs_per_epoch)
        {
            Self::rollback_side(&mut self.right_rows, right_rollback);
            Self::rollback_side(&mut self.left_rows, left_rollback);
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "cross_join_resource_contract",
            });
        }
        let right_has_retraction = has_retraction || right_deltas.iter().any(|(_, w)| *w < 0);
        if right_has_retraction && !direct_records.is_empty() {
            for r in direct_records.drain(..) {
                let key_str = canonical_json(r.key.as_json());
                match touched_pairs.get_mut(&key_str) {
                    Some(existing) => {
                        existing.weight = existing
                            .weight
                            .checked_add(r.weight)
                            .ok_or_else(invalid_runtime_state)?;
                    }
                    None => {
                        touched_pairs.insert(key_str, r);
                    }
                }
            }
        }
        if !right_has_retraction && !right_deltas.is_empty() && !self.left_rows.is_empty() {
            let left_vals: Vec<(i64, Vec<&Value>)> = match self
                .left_rows
                .values()
                .map(|l| {
                    let mut vals = Vec::with_capacity(left_proj_cols.len());
                    for &(_, col_id) in &left_proj_cols {
                        vals.push(l.values.get(col_id).ok_or_else(invalid_runtime_state)?);
                    }
                    Ok((l.weight, vals))
                })
                .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()
            {
                Ok(v) => v,
                Err(err) => {
                    Self::rollback_side(&mut self.right_rows, right_rollback);
                    Self::rollback_side(&mut self.left_rows, left_rollback);
                    return Err(err);
                }
            };
            direct_records.reserve(right_deltas.len().saturating_mul(left_vals.len()));
            for (right_row, dw_right) in &right_deltas {
                let mut rvals = Vec::with_capacity(right_proj_cols.len());
                for &(_, col_id) in &right_proj_cols {
                    match right_row.values.get(col_id) {
                        Some(v) => rvals.push(v),
                        None => {
                            Self::rollback_side(&mut self.right_rows, right_rollback);
                            Self::rollback_side(&mut self.left_rows, left_rollback);
                            return Err(invalid_runtime_state());
                        }
                    }
                }
                for (lw, lvals) in &left_vals {
                    let weight = match lw.checked_mul(*dw_right) {
                        Some(w) => w,
                        None => {
                            Self::rollback_side(&mut self.right_rows, right_rollback);
                            Self::rollback_side(&mut self.left_rows, left_rollback);
                            return Err(invalid_runtime_state());
                        }
                    };
                    if weight != 0 {
                        op_count = op_count.saturating_add(1);
                        if op_count > self.plan.resource_contract.max_pairs_per_epoch {
                            Self::rollback_side(&mut self.right_rows, right_rollback);
                            Self::rollback_side(&mut self.left_rows, left_rollback);
                            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                                field: "cross_join_resource_contract",
                            });
                        }
                        let mut output = serde_json::Map::with_capacity(self.plan.projection.len());
                        for ((out_name, _), val) in left_proj_cols.iter().zip(lvals.iter()) {
                            output.insert((*out_name).to_string(), (*val).clone());
                        }
                        for ((out_name, _), val) in right_proj_cols.iter().zip(rvals.iter()) {
                            output.insert((*out_name).to_string(), (*val).clone());
                        }
                        direct_records.push(DeltaRecord::new(
                            DeltaKey::from_json(Value::Object(output)),
                            DeltaValue::from_json(Value::Object(serde_json::Map::new())),
                            weight,
                        ));
                    }
                }
            }
        } else if right_has_retraction {
            for (right_row, dw_right) in &right_deltas {
                for left_row in self.left_rows.values() {
                    let weight = match left_row.weight.checked_mul(*dw_right) {
                        Some(w) => w,
                        None => {
                            Self::rollback_side(&mut self.right_rows, right_rollback);
                            Self::rollback_side(&mut self.left_rows, left_rollback);
                            return Err(invalid_runtime_state());
                        }
                    };
                    if let Err(err) = self.emit_cross_pair(
                        left_row,
                        right_row,
                        weight,
                        &mut touched_pairs,
                        &mut op_count,
                    ) {
                        Self::rollback_side(&mut self.right_rows, right_rollback);
                        Self::rollback_side(&mut self.left_rows, left_rollback);
                        return Err(err);
                    }
                }
            }
        }
        let next_batch = if !right_has_retraction {
            // Insert-only fast path: if starting from empty, build straight from
            // pre-resolved `&Value` slices; otherwise append delta batch via concat_batches.
            if direct_records.is_empty() {
                self.published_batch.clone()
            } else if self.published_batch.num_rows() == 0 {
                match self.build_published_batch() {
                    Ok(batch) => batch,
                    Err(err) => {
                        Self::rollback_side(&mut self.right_rows, right_rollback);
                        Self::rollback_side(&mut self.left_rows, left_rollback);
                        return Err(err);
                    }
                }
            } else {
                let schema = self.published_batch.schema();
                let delta_res = materialized_delta_refs_to_record_batch(
                    &self.output_schema,
                    direct_records.iter(),
                    Some(&[]),
                )
                .and_then(|delta_batch| {
                    arrow::compute::concat_batches(&schema, [&self.published_batch, &delta_batch])
                        .map_err(|_| invalid_runtime_state())
                });
                match delta_res {
                    Ok(batch) => batch,
                    Err(err) => {
                        Self::rollback_side(&mut self.right_rows, right_rollback);
                        Self::rollback_side(&mut self.left_rows, left_rollback);
                        return Err(err);
                    }
                }
            }
        } else {
            match self.build_published_batch() {
                Ok(batch) => batch,
                Err(err) => {
                    Self::rollback_side(&mut self.right_rows, right_rollback);
                    Self::rollback_side(&mut self.left_rows, left_rollback);
                    return Err(err);
                }
            }
        };
        let output_delta = if right_has_retraction {
            DeltaBatch::from_records(
                touched_pairs
                    .into_values()
                    .filter(|record| record.weight != 0),
            )
        } else {
            DeltaBatch::from_records(direct_records)
        };
        let output_batches = vec![ViewOutputBatch {
            view_id: self.identity.view_ids[0].clone(),
            schema_fingerprint: self.output_schema_fingerprint(),
            batches: vec![next_batch.clone()],
        }];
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
        let payload = CrossJoinCheckpointPayloadV2 {
            schema_version: CHECKPOINT_PAYLOAD_SCHEMA_VERSION,
            runtime_kind: CROSS_JOIN_RUNTIME_KIND.to_string(),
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
            left_rows: self.left_rows.clone(),
            right_rows: self.right_rows.clone(),
            published_output: self.published_output_batch()?,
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
        let payload: CrossJoinCheckpointPayloadV2 =
            velorix_core::arrow_state::from_state(&state_payload.payload)
                .map_err(|_| invalid_checkpoint())?;
        if payload.schema_version != CHECKPOINT_PAYLOAD_SCHEMA_VERSION
            || payload.runtime_kind != CROSS_JOIN_RUNTIME_KIND
        {
            return Err(invalid_checkpoint());
        }
        validate_cross_join_contract(
            &[payload.left_catalog.clone(), payload.right_catalog.clone()],
            &[
                payload.left_input_schema.clone(),
                payload.right_input_schema.clone(),
            ],
            &payload.plan,
        )?;
        if payload.logical_epoch != checkpoint.logical_epoch
            || payload.input_frontiers != checkpoint.input_frontiers
            || payload.input_event_time_frontiers != checkpoint.input_event_time_frontiers
        {
            return Err(invalid_checkpoint());
        }
        validate_view_sql_hash(&checkpoint.identity, payload.view_sql.as_str())?;
        let compiled = validate_supported_cross_join_sql(
            payload.view_sql.as_str(),
            &[payload.left_catalog.clone(), payload.right_catalog.clone()],
        )
        .map_err(|_| invalid_checkpoint())?;
        if compiled != payload.plan {
            return Err(invalid_checkpoint());
        }
        validate_published_output(&payload.published_output)?;
        let mut applied_epochs = payload
            .applied_epochs
            .into_iter()
            .map(|entry| (entry.idempotency_key, entry.logical_epoch))
            .collect();
        retain_recent_applied_epochs(&mut applied_epochs);
        let published_batch = materialized_delta_to_record_batch(
            &payload.output_schema,
            &payload.published_output,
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
            left_rows: payload.left_rows,
            right_rows: payload.right_rows,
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
struct CrossJoinCheckpointPayloadV2 {
    schema_version: u32,
    runtime_kind: String,
    left_catalog: VelorixRelationCatalogV1,
    right_catalog: VelorixRelationCatalogV1,
    left_input_schema: RelationSchema,
    right_input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedCrossJoinPlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    left_rows: BTreeMap<String, CrossJoinRow>,
    right_rows: BTreeMap<String, CrossJoinRow>,
    published_output: DeltaBatch,
    applied_epochs: Vec<GenericAppliedEpoch>,
    logical_epoch: LogicalEpoch,
}

pub(super) const CROSS_JOIN_RUNTIME_KIND: &str = "cross_join_v2";

fn validate_cross_join_contract(
    catalogs: &[VelorixRelationCatalogV1],
    input_schemas: &[RelationSchema],
    plan: &SupportedCrossJoinPlanV1,
) -> Result<(), StandingProgramRuntimeError> {
    if plan.schema_version != 1 || catalogs.len() != 2 || input_schemas.len() != 2 {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "cross_join_contract",
        });
    }
    let left_catalog = catalog_for_relation_id(catalogs, &plan.left_input_relation_id)?;
    let right_catalog = catalog_for_relation_id(catalogs, &plan.right_input_relation_id)?;
    if left_catalog.relation_schema.relation_id == right_catalog.relation_schema.relation_id {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "cross_join_contract",
        });
    }
    let expected_left = catalog_input_relation_schema(left_catalog).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "cross_join_left_input_schema",
        }
    })?;
    let expected_right = catalog_input_relation_schema(right_catalog).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "cross_join_right_input_schema",
        }
    })?;
    if expected_left != input_schemas[0] || expected_right != input_schemas[1] {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "cross_join_input_schemas",
        });
    }
    let mut output_names = BTreeSet::new();
    for item in &plan.projection {
        let catalog = match item.side {
            CrossJoinSideV1::Left => left_catalog,
            CrossJoinSideV1::Right => right_catalog,
        };
        catalog_column(catalog, &item.column_id)?;
        if !output_names.insert(item.output_name.clone()) {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "cross_join_contract",
            });
        }
    }
    Ok(())
}
