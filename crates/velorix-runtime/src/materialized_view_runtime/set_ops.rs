use super::expression_eval::TimestampProjection;
use super::*;
use arrow::datatypes::TimeUnit;
use velorix_core::delta::{encode_kv_ordered, encode_sql_kv_ordered, TypedBinaryKey};

type Bag = BTreeMap<TypedBinaryKey, DeltaRecord>;
type GroupBag = BTreeMap<TypedBinaryKey, DeltaRecord>;
// Arrow order bytes followed by canonical bag identity for stable ties.
type RankIndex = BTreeMap<(Vec<u8>, TypedBinaryKey), DeltaRecord>;

pub(super) const RUNTIME_KIND: &str = "generic_set_ops_v1";

#[derive(Serialize, Deserialize)]
struct Checkpoint {
    schema_version: u32,
    runtime_kind: String,
    #[serde(default)]
    initialized: bool,
    catalogs: Vec<VelorixRelationCatalogV1>,
    input_schemas: Vec<RelationSchema>,
    output_schema: RelationSchema,
    logical_plan: VelorixLogicalViewPlanV1,
    epochs: EpochState,
    sources: Vec<DeltaBatch>,
    output: DeltaBatch,
}

// Keep field order and the DeltaBatch { records: [...] } wire shape identical to
// Checkpoint. Stream retained rows in bag order without cloning their payloads.
#[derive(Serialize)]
struct CheckpointRef<'a> {
    schema_version: u32,
    runtime_kind: &'a str,
    initialized: bool,
    catalogs: &'a [VelorixRelationCatalogV1],
    input_schemas: &'a [RelationSchema],
    output_schema: &'a RelationSchema,
    logical_plan: &'a VelorixLogicalViewPlanV1,
    epochs: &'a EpochState,
    #[serde(serialize_with = "serialize_source_bags")]
    sources: &'a [Bag],
    output: BagRef<'a>,
}

#[derive(Serialize)]
struct BagRef<'a> {
    #[serde(serialize_with = "serialize_bag_records")]
    records: &'a Bag,
}

fn serialize_bag_records<S: serde::Serializer>(
    bag: &Bag,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(bag.values())
}

fn serialize_source_bags<S: serde::Serializer>(
    sources: &[Bag],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(sources.iter().map(|bag| BagRef { records: bag }))
}

#[derive(Clone)]
pub(super) struct SetOpsRuntime {
    limits: RuntimeResourceLimits,
    identity: StandingProgramIdentity,
    catalogs: Vec<VelorixRelationCatalogV1>,
    input_schemas: Vec<RelationSchema>,
    output_schema: RelationSchema,
    logical_plan: VelorixLogicalViewPlanV1,
    // Derived from the attested expressions on creation and restore, never from row values.
    timestamp_units: Vec<TimeUnit>,
    initialized: bool,
    epochs: EpochState,
    sources: Vec<Bag>,
    // Group membership counts are derivable from the checkpointed source bags.
    // Their keys remain hidden from the public (keyless) output schema.
    group_counts: Vec<GroupBag>,
    distinct_counts: Bag,
    // Derived from retained inputs, never published or checkpointed separately.
    rank_candidates: std::sync::Arc<RankIndex>,
    rank_bytes: usize,
    // One-shot handoff of the exact Arrow payload validated before commit.
    // Clones of this generation can race to consume it; a miss re-encodes.
    validated_checkpoint: Option<std::sync::Arc<std::sync::Mutex<Option<RuntimeCheckpoint>>>>,
    output: Bag,
}

impl SetOpsRuntime {
    pub(super) fn verify_no_input_checkpoint(
        checkpoint: &RuntimeCheckpoint,
        generation: u64,
        plan_hash: &str,
    ) -> Result<velorix_core::standing_program::NoInputCutV1, StandingProgramRuntimeError> {
        if checkpoint.causal_cut.is_some() || checkpoint.input_coverage.is_some() {
            return Err(invalid_checkpoint());
        }
        let runtime =
            Self::restore_with_limits(checkpoint.clone(), RuntimeResourceLimits::default())?;
        if !runtime.initialized
            || checkpoint.logical_epoch == 0
            || !runtime.catalogs.is_empty()
            || !runtime.input_schemas.is_empty()
            || !runtime.sources.is_empty()
            || !matches!(
                runtime.logical_plan.execution,
                VelorixLogicalViewExecutionV1::Constant { .. }
            )
            || runtime.logical_plan.plan_hash.as_deref() != Some(plan_hash)
        {
            return Err(invalid_checkpoint());
        }
        let [view_id] = checkpoint.identity.view_ids.as_slice() else {
            return Err(invalid_checkpoint());
        };
        let proof = velorix_core::standing_program::NoInputCutV1 {
            tenant_id: checkpoint.identity.tenant_id.clone(),
            program_id: checkpoint.identity.program_id.clone(),
            view_id: view_id.clone(),
            view_generation: generation,
            plan_hash: plan_hash.to_owned(),
            output_schema_hash: checkpoint.identity.output_schema_hash.clone(),
            checkpoint_content_hash: checkpoint.state_root.content_hash.clone(),
            logical_epoch: checkpoint.logical_epoch,
        };
        proof.validate()?;
        Ok(proof)
    }
    #[cfg(test)]
    pub(super) fn new(
        identity: StandingProgramIdentity,
        catalogs: Vec<VelorixRelationCatalogV1>,
        input_schemas: Vec<RelationSchema>,
        output_schema: RelationSchema,
        logical_plan: VelorixLogicalViewPlanV1,
    ) -> Result<Self, StandingProgramRuntimeError> {
        Self::new_with_limits(
            identity,
            catalogs,
            input_schemas,
            output_schema,
            logical_plan,
            RuntimeResourceLimits::default(),
        )
    }

    pub(super) fn new_with_limits(
        identity: StandingProgramIdentity,
        catalogs: Vec<VelorixRelationCatalogV1>,
        input_schemas: Vec<RelationSchema>,
        output_schema: RelationSchema,
        logical_plan: VelorixLogicalViewPlanV1,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        limits.validate()?;
        identity.validate()?;
        validate_builtin_runtime_identity(&identity)?;
        validate_view_sql_hash(&identity, &logical_plan.view_sql)?;
        validate_logical_view_plan(&logical_plan).map_err(|_| invalid_runtime_state())?;
        let bound_outputs = logical_plan
            .nodes
            .iter()
            .filter_map(|node| match node {
                VelorixLogicalViewPlanNodeV1::Constant { output_schema, .. }
                | VelorixLogicalViewPlanNodeV1::TypedMap { output_schema, .. }
                | VelorixLogicalViewPlanNodeV1::Series { output_schema, .. }
                | VelorixLogicalViewPlanNodeV1::UnionAll { output_schema, .. } => {
                    Some(output_schema)
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        if bound_outputs.as_slice() != [&output_schema]
            || identity.view_ids.as_slice() != [output_schema.relation_id.clone()]
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "set_ops_output_schema",
            });
        }
        let (schemas, columns) = match &logical_plan.execution {
            VelorixLogicalViewExecutionV1::Constant { plan } => {
                if !catalogs.is_empty() || !input_schemas.is_empty() {
                    return Err(invalid_runtime_state());
                }
                velorix_core::view_plan::validate_supported_constant_binding(
                    &logical_plan.view_sql,
                    plan,
                )
                .map_err(|_| invalid_runtime_state())?;
                let expected_output = stable_bytes_hash(
                    &serde_json::to_vec(&[&output_schema]).map_err(|_| invalid_runtime_state())?,
                );
                if identity.input_catalog_hash != stable_bytes_hash(b"[]")
                    || identity.output_schema_hash != expected_output
                {
                    return Err(invalid_runtime_state());
                }
                (Vec::new(), &plan.output_columns)
            }
            VelorixLogicalViewExecutionV1::TypedMap { plan } => {
                let [catalog] = catalogs.as_slice() else {
                    return Err(invalid_runtime_state());
                };
                let compiled =
                    velorix_core::view_plan::lower_supported_typed_map_sql_to_logical_plan(
                        &logical_plan.view_sql,
                        catalog,
                        &output_schema,
                    )
                    .map_err(|_| invalid_runtime_state())?;
                if compiled != logical_plan {
                    return Err(invalid_runtime_state());
                }
                (vec![&plan.input_schema], &plan.output_columns)
            }
            VelorixLogicalViewExecutionV1::Series { plan } => {
                if plan.schema_version != 1 || plan.max_emitted_rows_per_input == 0 {
                    return Err(invalid_runtime_state());
                }
                let [catalog] = catalogs.as_slice() else {
                    return Err(invalid_runtime_state());
                };
                if velorix_core::view_plan::validate_supported_series_sql_with_budget(
                    &logical_plan.view_sql,
                    catalog,
                    plan.max_emitted_rows_per_input,
                )
                .map_err(|_| invalid_runtime_state())?
                    != **plan
                {
                    return Err(invalid_runtime_state());
                }
                (vec![&plan.input_schema], &plan.output_columns)
            }
            VelorixLogicalViewExecutionV1::UnionAll { plan } => {
                if plan.schema_version != 2 || plan.branches.len() < 2 {
                    return Err(invalid_runtime_state());
                }
                if velorix_core::view_plan::validate_supported_union_all_sql(
                    &logical_plan.view_sql,
                    &catalogs,
                )
                .map_err(|_| invalid_runtime_state())?
                    != **plan
                {
                    return Err(invalid_runtime_state());
                }
                (
                    plan.branches
                        .iter()
                        .map(|branch| &branch.input_schema)
                        .collect(),
                    &plan.output_columns,
                )
            }
            _ => return Err(invalid_runtime_state()),
        };
        if columns != &output_schema.columns
            || columns.is_empty()
            || catalogs.len() != input_schemas.len()
            || schemas.iter().any(|schema| !input_schemas.contains(schema))
            || input_schemas
                .iter()
                .any(|schema| !schemas.contains(&schema))
        {
            return Err(invalid_runtime_state());
        }
        for (index, schema) in input_schemas.iter().enumerate() {
            if catalog_input_relation_schema(&catalogs[index])
                .map_err(|_| invalid_runtime_state())?
                != *schema
                || input_schemas[..index]
                    .iter()
                    .any(|previous| previous.relation_id == schema.relation_id)
            {
                return Err(invalid_runtime_state());
            }
        }
        let timestamp_units =
            materialized_output_timestamp_units(&logical_plan.execution, &output_schema)?;
        let sources = vec![Bag::new(); input_schemas.len()];
        let group_counts = vec![GroupBag::new(); input_schemas.len()];
        let mut output = Bag::new();
        if let VelorixLogicalViewExecutionV1::TypedMap { plan } = &logical_plan.execution {
            if plan.global_group {
                let get = |_column_id: &str| None;
                let projected = typed_projection_in_units(
                    &plan.projection,
                    &plan.output_columns,
                    None,
                    &get,
                    &timestamp_units,
                )?
                .ok_or_else(invalid_runtime_state)?;
                let record = DeltaRecord::new(
                    DeltaKey::from_json(Value::Null),
                    DeltaValue::from_json(Value::Object(projected)),
                    1,
                );
                let mut emitted_bytes = 0;
                let mut emitted_rows = 0;
                limits.charge_expansion(
                    &mut emitted_bytes,
                    &mut emitted_rows,
                    resource_limits::row_width(&record)?,
                    1,
                )?;
                output.insert(
                    encode_kv_ordered(record.key.as_json(), record.value.as_json()),
                    record,
                );
            }
        }
        Ok(Self {
            limits,
            identity,
            catalogs,
            input_schemas,
            output_schema,
            logical_plan,
            timestamp_units,
            initialized: false,
            epochs: EpochState::default(),
            sources,
            group_counts,
            distinct_counts: Bag::new(),
            rank_candidates: Default::default(),
            rank_bytes: 0,
            validated_checkpoint: None,
            output,
        })
    }

    pub(super) fn materialized_delta(&self) -> DeltaBatch {
        DeltaBatch::from_records(self.output.values().cloned())
    }

    pub(super) fn into_materialized_delta(self) -> DeltaBatch {
        DeltaBatch::from_records(self.output.into_values())
    }

    fn constant_delta(&self) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let VelorixLogicalViewExecutionV1::Constant { plan } = &self.logical_plan.execution else {
            return Err(invalid_runtime_state());
        };
        let mut records = Vec::new();
        let mut emitted_bytes = 0;
        let mut emitted_rows = 0;
        for row in &plan.rows {
            if let Some(projected) = typed_projection_in_units(
                row,
                &plan.output_columns,
                plan.predicate.as_ref(),
                &|_| None,
                &self.timestamp_units,
            )? {
                let record = DeltaRecord::new(
                    DeltaKey::from_json(Value::Null),
                    DeltaValue::from_json(Value::Object(projected)),
                    1,
                );
                self.limits.charge_expansion(
                    &mut emitted_bytes,
                    &mut emitted_rows,
                    resource_limits::row_width(&record)?,
                    1,
                )?;
                records.push(record);
            }
        }
        Ok(DeltaBatch::from_records(records))
    }

    fn decode(
        &self,
        index: usize,
        input: &RelationInputBatch,
    ) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let catalog = &self.catalogs[index];
        if let Some(empty) = published_input_empty_delta(input, catalog)? {
            return Ok(empty);
        }
        if input.batches.is_empty() {
            return Err(invalid_runtime_state());
        }
        let mut rows = Vec::new();
        for batch in &input.batches {
            validate_record_batch_matches_catalog(catalog, batch)
                .map_err(|_| invalid_runtime_state())?;
            let weight = catalog_column(catalog, &catalog.relation_schema.weight_column_id)?;
            let weights = batch
                .column_by_name(&weight.name)
                .and_then(|array| array.as_any().downcast_ref::<Int64Array>())
                .ok_or_else(invalid_runtime_state)?;
            for index in 0..batch.num_rows() {
                if weights.is_null(index) {
                    return Err(invalid_runtime_state());
                }
                let values = catalog
                    .relation_schema
                    .columns
                    .iter()
                    .filter(|column| column.column_id != catalog.relation_schema.weight_column_id)
                    .map(|column| {
                        let value = match column.physical_arrow_type {
                            ArrowPhysicalTypeV1::Float32 => {
                                let array = batch
                                    .column_by_name(&column.name)
                                    .and_then(|array| {
                                        array.as_any().downcast_ref::<arrow::array::Float32Array>()
                                    })
                                    .ok_or_else(invalid_runtime_state)?;
                                if array.is_null(index) {
                                    Value::Null
                                } else {
                                    typed_scalar_value_to_json(RuntimeScalarValue::Float32(
                                        array.value(index),
                                    ))?
                                }
                            }
                            ArrowPhysicalTypeV1::Float64 => {
                                let array = batch
                                    .column_by_name(&column.name)
                                    .and_then(|array| {
                                        array.as_any().downcast_ref::<arrow::array::Float64Array>()
                                    })
                                    .ok_or_else(invalid_runtime_state)?;
                                if array.is_null(index) {
                                    Value::Null
                                } else {
                                    typed_scalar_value_to_json(RuntimeScalarValue::Float64(
                                        array.value(index),
                                    ))?
                                }
                            }
                            _ => two_input_join::typed_join_arrow_value(batch, column, index)?,
                        };
                        Ok((column.column_id.clone(), value))
                    })
                    .collect::<Result<Map<_, _>, StandingProgramRuntimeError>>()?;
                rows.push(DeltaRecord::new(
                    DeltaKey::from_json(Value::Null),
                    DeltaValue::from_json(Value::Object(values)),
                    weights.value(index),
                ));
            }
        }
        Ok(DeltaBatch::from_records(rows))
    }

    fn project(
        &self,
        index: usize,
        input: &DeltaBatch,
        emitted_bytes: &mut usize,
        emitted_rows: &mut usize,
    ) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        self.project_bag(index, input.records(), emitted_bytes, emitted_rows)
            .map(|rows| DeltaBatch::from_records(rows.into_values()))
    }

    fn group_projection_delta(
        &self,
        index: usize,
        delta: &DeltaBatch,
        emitted_bytes: &mut usize,
        emitted_rows: &mut usize,
        per_group_budget: bool,
    ) -> Result<(GroupBag, DeltaBatch), StandingProgramRuntimeError> {
        let (plan, catalog) = match (&self.logical_plan.execution, self.catalogs.get(index)) {
            (VelorixLogicalViewExecutionV1::TypedMap { plan }, Some(catalog))
                if !plan.group_key_column_ids.is_empty() =>
            {
                (plan, catalog)
            }
            _ => return Err(invalid_runtime_state()),
        };
        let mut changes = GroupBag::new();
        for row in delta.records() {
            let input_values = row
                .value
                .as_json()
                .as_object()
                .ok_or_else(invalid_runtime_state)?;
            let group_values = plan
                .group_key_column_ids
                .iter()
                .map(|id| {
                    input_values
                        .get(id)
                        .cloned()
                        .map(|value| (id.clone(), value))
                        .ok_or_else(invalid_runtime_state)
                })
                .collect::<Result<Map<_, _>, _>>()?;
            let get = |id: &str| {
                let column = catalog_column(catalog, id).ok()?;
                let value = input_values.get(id)?.clone();
                if let ArrowPhysicalTypeV1::Decimal128 { precision, scale } =
                    column.physical_arrow_type
                {
                    return if value.is_null() {
                        Some(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Decimal128 {
                            precision,
                            scale: i8::try_from(scale).ok()?,
                        }))
                    } else {
                        Some(RuntimeScalarValue::Decimal128 {
                            unscaled: parse_decimal128(value.as_str()?, precision, scale)?,
                            scale: i8::try_from(scale).ok()?,
                        })
                    };
                }
                typed_json_value_to_scalar(value, Some(&column.physical_arrow_type))
            };
            let Some(projected) = typed_projection_in_units(
                &plan.projection,
                &plan.output_columns,
                plan.predicate.as_ref(),
                &get,
                &self.timestamp_units,
            )?
            else {
                continue;
            };
            let group_key = DeltaKey::from_json(Value::Object(group_values));
            let group_value = DeltaValue::from_json(Value::Object(projected));
            let identity = encode_sql_kv_ordered(group_key.as_json(), &Value::Null);
            if let Some(existing) = changes.get_mut(&identity) {
                if encode_sql_kv_ordered(existing.key.as_json(), existing.value.as_json())
                    != encode_sql_kv_ordered(group_key.as_json(), group_value.as_json())
                {
                    return Err(invalid_runtime_state());
                }
                existing.weight = existing
                    .weight
                    .checked_add(row.weight)
                    .ok_or_else(invalid_runtime_state)?;
            } else {
                changes.insert(
                    identity,
                    DeltaRecord::new(group_key, group_value, row.weight),
                );
            }
        }

        let mut next_groups = self.group_counts[index].clone();
        let mut output = Vec::new();
        for (identity, change) in changes {
            if change.weight == 0 {
                continue;
            }
            let previous = next_groups.get(&identity).cloned();
            let next_count = previous
                .as_ref()
                .map_or(0_i64, |record| record.weight)
                .checked_add(change.weight)
                .filter(|count| *count >= 0)
                .ok_or_else(invalid_runtime_state)?;
            match (previous, next_count) {
                (None, 0) => return Err(invalid_runtime_state()),
                (None, count) => {
                    let group = DeltaRecord {
                        weight: count,
                        ..change.clone()
                    };
                    let projected = DeltaRecord {
                        weight: 1,
                        ..group.clone()
                    };
                    if per_group_budget {
                        *emitted_bytes = 0;
                        *emitted_rows = 0;
                    }
                    self.limits.charge_expansion(
                        emitted_bytes,
                        emitted_rows,
                        resource_limits::row_width(&projected)?,
                        1,
                    )?;
                    next_groups.insert(identity, group.clone());
                    output.push(projected);
                }
                (Some(previous), 0) => {
                    if encode_sql_kv_ordered(previous.key.as_json(), previous.value.as_json())
                        != encode_sql_kv_ordered(change.key.as_json(), change.value.as_json())
                    {
                        return Err(invalid_runtime_state());
                    }
                    next_groups.remove(&identity);
                    output.push(DeltaRecord {
                        weight: -1,
                        ..previous
                    });
                }
                (Some(previous), count) => {
                    if encode_sql_kv_ordered(previous.key.as_json(), previous.value.as_json())
                        != encode_sql_kv_ordered(change.key.as_json(), change.value.as_json())
                    {
                        return Err(invalid_runtime_state());
                    }
                    next_groups.insert(
                        identity,
                        DeltaRecord {
                            weight: count,
                            ..previous
                        },
                    );
                }
            }
        }
        Ok((next_groups, DeltaBatch::from_records(output)))
    }

    fn project_bag(
        &self,
        index: usize,
        input: &[DeltaRecord],
        emitted_bytes: &mut usize,
        emitted_rows: &mut usize,
    ) -> Result<Bag, StandingProgramRuntimeError> {
        let catalog = &self.catalogs[index];
        let mut rows: Bag = BTreeMap::new();
        for row in input {
            let get = |id: &str| {
                let column = catalog_column(catalog, id).ok()?;
                let value = row.value.as_json().get(id)?;
                // decode() already resolved dictionary keys (including null
                // values). Project the same logical scalar on replay, without
                // treating a null dictionary entry as a null integer key.
                if let ArrowPhysicalTypeV1::DictionaryUtf8 { .. } = column.physical_arrow_type {
                    return match value {
                        Value::String(text) => Some(RuntimeScalarValue::Utf8(text.clone())),
                        Value::Null if column.nullable => {
                            Some(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8))
                        }
                        _ => None,
                    };
                }
                if let ArrowPhysicalTypeV1::Decimal128 { precision, scale } =
                    column.physical_arrow_type
                {
                    return if value.is_null() {
                        Some(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Decimal128 {
                            precision,
                            scale: i8::try_from(scale).ok()?,
                        }))
                    } else {
                        Some(RuntimeScalarValue::Decimal128 {
                            unscaled: parse_decimal128(value.as_str()?, precision, scale)?,
                            scale: i8::try_from(scale).ok()?,
                        })
                    };
                }
                typed_json_value_to_scalar(value.clone(), Some(&column.physical_arrow_type))
            };
            let eval = |expr: &TypedExprProgramV1| {
                evaluate_typed_expr(expr, &get).map_err(|_| invalid_runtime_state())
            };
            let mut emit = |values: Map<String, Value>| -> Result<(), StandingProgramRuntimeError> {
                let mut record = DeltaRecord::new(
                    DeltaKey::from_json(Value::Object(values)),
                    DeltaValue::from_json(Value::Null),
                    row.weight,
                );
                let key = encode_kv_ordered(record.key.as_json(), record.value.as_json());
                self.limits.charge_expansion(
                    emitted_bytes,
                    emitted_rows,
                    resource_limits::row_width(&record)?,
                    1,
                )?;
                record.weight = rows
                    .get(&key)
                    .map_or(0, |row| row.weight)
                    .checked_add(record.weight)
                    .ok_or_else(invalid_runtime_state)?;
                if record.weight == 0 {
                    rows.remove(&key);
                } else {
                    rows.insert(key, record);
                }
                Ok(())
            };
            match &self.logical_plan.execution {
                VelorixLogicalViewExecutionV1::TypedMap { plan } => {
                    if let Some(projected) = typed_projection_in_units(
                        &plan.projection,
                        &plan.output_columns,
                        plan.predicate.as_ref(),
                        &get,
                        &self.timestamp_units,
                    )? {
                        emit(projected)?;
                    }
                }
                VelorixLogicalViewExecutionV1::Series { plan } => {
                    let values = series_iter(
                        eval(&plan.start)?,
                        eval(&plan.end)?,
                        eval(&plan.step)?,
                        usize::try_from(plan.max_emitted_rows_per_input)
                            .map_err(|_| invalid_runtime_state())?,
                    )?;
                    for generated in values {
                        let projected = plan
                            .projection
                            .iter()
                            .map(|projection| {
                                let value = match &projection.input_column_id {
                                    Some(id) => row
                                        .value
                                        .as_json()
                                        .get(id)
                                        .cloned()
                                        .ok_or_else(invalid_runtime_state)?,
                                    None => Value::from(generated),
                                };
                                Ok((projection.output_name.clone(), value))
                            })
                            .collect::<Result<Map<_, _>, StandingProgramRuntimeError>>()?;
                        emit(projected)?;
                    }
                }
                VelorixLogicalViewExecutionV1::UnionAll { plan } => {
                    for branch in &plan.branches {
                        if branch.input_schema != self.input_schemas[index] {
                            continue;
                        }
                        if let Some(projected) = typed_projection(
                            &branch.projection,
                            &plan.output_columns,
                            branch.predicate.as_ref(),
                            &get,
                        )? {
                            emit(projected)?;
                        }
                    }
                }
                _ => return Err(invalid_runtime_state()),
            }
        }
        Ok(rows)
    }

    fn output_order(&self) -> &[velorix_core::view_plan::OutputSortKey] {
        match &self.logical_plan.execution {
            VelorixLogicalViewExecutionV1::TypedMap { plan } => &plan.output_order,
            _ => &[],
        }
    }

    fn rank_slice(&self) -> Option<(usize, usize)> {
        match &self.logical_plan.execution {
            VelorixLogicalViewExecutionV1::TypedMap { plan } => plan.output_slice,
            _ => None,
        }
    }

    // Only encode changed values. Keep zero weights as tombstones until the
    // candidate checkpoint has passed every validation step.
    fn rank_updates(
        &self,
        delta: &DeltaBatch,
    ) -> Result<(RankIndex, usize), StandingProgramRuntimeError> {
        let rows = delta.net_rows().map_err(|_| invalid_runtime_state())?;
        if rows.is_empty() {
            return Ok((RankIndex::new(), self.rank_bytes));
        }
        let units = DeltaBatch::from_records(rows.iter().map(|row| DeltaRecord {
            weight: 1,
            ..row.clone()
        }));
        let (batch, _) = output::ordered_bag_page(
            &self.output_schema,
            &units,
            self.epochs.logical_epoch,
            SnapshotPageRequest::default(),
            &[],
            &self.timestamp_units,
        )?;
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for key in self.output_order() {
            let column = batch
                .column_by_name(&key.column)
                .ok_or_else(invalid_runtime_state)?;
            fields.push(SortField::new_with_options(
                column.data_type().clone(),
                arrow::compute::SortOptions {
                    descending: key.descending,
                    nulls_first: key.nulls_first,
                },
            ));
            columns.push(column.clone());
        }
        let converter = RowConverter::new(fields).map_err(|_| invalid_runtime_state())?;
        let encoded = converter
            .convert_columns(&columns)
            .map_err(|_| invalid_runtime_state())?;
        let mut updates = RankIndex::new();
        let mut bytes = self.rank_bytes;
        for (i, mut row) in rows.into_iter().enumerate() {
            let identity = encode_kv_ordered(row.key.as_json(), row.value.as_json());
            let key = (encoded.row(i).as_ref().to_vec(), identity);
            let previous = self.rank_candidates.get(&key).map_or(0, |old| old.weight);
            row.weight = previous
                .checked_add(row.weight)
                .filter(|n| *n >= 0)
                .ok_or_else(invalid_runtime_state)?;
            if previous == 0 || row.weight == 0 {
                let size = resource_limits::row_width(&row)?;
                bytes = if previous == 0 {
                    bytes.checked_add(size)
                } else {
                    bytes.checked_sub(size)
                }
                .ok_or_else(invalid_runtime_state)?;
            }
            updates.insert(key, row);
        }
        if bytes > self.limits.max_snapshot_bytes {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "runtime_snapshot_bytes",
            });
        }
        Ok((updates, bytes))
    }

    // Merge the committed prefix with staged replacements. Never enumerate
    // the remaining tail once the requested rank interval is covered.
    fn ranked_output(
        &self,
        updates: &RankIndex,
        (start, end): (usize, usize),
    ) -> Result<Bag, StandingProgramRuntimeError> {
        let mut old = self.rank_candidates.iter().peekable();
        let mut changes = updates.iter().peekable();
        let mut result = Bag::new();
        let mut pos = 0usize;
        while pos < end {
            let next = match (old.peek(), changes.peek()) {
                (Some((a, _)), Some((b, _))) if a == b => {
                    old.next();
                    changes.next()
                }
                (Some((a, _)), Some((b, _))) if a < b => old.next(),
                (_, Some(_)) => changes.next(),
                _ => old.next(),
            };
            let Some(((_, key), row)) = next else { break };
            let copies = usize::try_from(row.weight).map_err(|_| invalid_runtime_state())?;
            let next = pos.saturating_add(copies).min(end);
            let take = next.saturating_sub(pos.max(start));
            if take > 0 {
                result.insert(
                    key.clone(),
                    DeltaRecord {
                        weight: take as i64,
                        ..row.clone()
                    },
                );
            }
            pos = next;
        }
        Ok(result)
    }

    fn batch(&self, output: &DeltaBatch) -> Result<RecordBatch, StandingProgramRuntimeError> {
        self.limits.validate_page(
            output,
            self.epochs.logical_epoch,
            &SnapshotPageRequest::default(),
        )?;
        output::ordered_bag_page(
            &self.output_schema,
            output,
            self.epochs.logical_epoch,
            SnapshotPageRequest {
                max_rows: None,
                page_token: None,
                committed_epoch: None,
            },
            self.output_order(),
            &self.timestamp_units,
        )
        .map(|(batch, _)| batch)
    }

    fn apply(
        &mut self,
        epoch: LogicalEpoch,
        key: EpochIdempotencyKey,
        inputs: Vec<RelationInputBatch>,
        snapshot: bool,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        if matches!(
            &self.logical_plan.execution,
            VelorixLogicalViewExecutionV1::Constant { .. }
        ) && !inputs.is_empty()
        {
            return Err(invalid_runtime_state());
        }
        let Some(next) = self
            .epochs
            .prepare(epoch, &key, &inputs, &self.input_schemas)?
        else {
            return Ok(EpochCommit {
                logical_epoch: epoch,
                idempotency_key: key,
                input_frontiers: self.epochs.input_frontiers.clone(),
                input_event_time_frontiers: self.epochs.input_event_time_frontiers.clone(),
                output_deltas: Vec::new(),
                output_batches: if snapshot {
                    vec![ViewOutputBatch {
                        view_id: self.identity.view_ids[0].clone(),
                        schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                        batches: vec![self.batch(&self.materialized_delta())?],
                    }]
                } else {
                    Vec::new()
                },
            });
        };
        let mut deltas = vec![DeltaBatch::default(); self.sources.len()];
        for input in &inputs {
            let index = self
                .input_schemas
                .iter()
                .position(|schema| schema.relation_id == input.relation_id)
                .ok_or_else(invalid_runtime_state)?;
            if let Some(watermark) = &input.event_time_watermark {
                let catalog = &self.catalogs[index];
                if catalog.relation_schema.event_time_column_id.as_deref()
                    != Some(watermark.event_time_column_id.as_str())
                    || watermark.stream_id != input.stream_id
                    || watermark.partition_id != input.partition_id
                    || !matches!(
                        catalog_column(catalog, &watermark.event_time_column_id)?
                            .physical_arrow_type,
                        ArrowPhysicalTypeV1::Int64
                            | ArrowPhysicalTypeV1::Date32
                            | ArrowPhysicalTypeV1::TimestampNanosecond { .. }
                    )
                {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "set_ops_input_watermark_binding",
                    });
                }
            }
            deltas[index] = deltas[index].combine(&self.decode(index, input)?);
        }
        let mut updates = Vec::new();
        let mut group_updates = Vec::new();
        let mut output_delta = DeltaBatch::default();
        let mut emitted_bytes = 0;
        let mut emitted_rows = 0;
        if matches!(
            &self.logical_plan.execution,
            VelorixLogicalViewExecutionV1::Constant { .. }
        ) && !self.initialized
        {
            output_delta = self.constant_delta()?;
        }
        for (index, delta) in deltas.iter().enumerate() {
            let delta =
                DeltaBatch::from_records(delta.net_rows().map_err(|_| invalid_runtime_state())?);
            updates.push(prepare_bag(&self.sources[index], &delta)?);
            let (global_group, grouped) = match &self.logical_plan.execution {
                VelorixLogicalViewExecutionV1::TypedMap { plan } => {
                    (plan.global_group, !plan.group_key_column_ids.is_empty())
                }
                _ => (false, false),
            };
            if global_group {
                // GROUP BY () owns one output group regardless of input
                // cardinality. The singleton projection is initialized once.
            } else if grouped {
                let (groups, projected) = self.group_projection_delta(
                    index,
                    &delta,
                    &mut emitted_bytes,
                    &mut emitted_rows,
                    false,
                )?;
                group_updates.push((index, groups));
                output_delta = output_delta.combine(&projected);
            } else {
                output_delta = output_delta.combine(&self.project(
                    index,
                    &delta,
                    &mut emitted_bytes,
                    &mut emitted_rows,
                )?);
            }
        }
        let output_delta = DeltaBatch::from_records(
            output_delta
                .net_rows()
                .map_err(|_| invalid_runtime_state())?,
        );
        let distinct = matches!(&self.logical_plan.execution,
            VelorixLogicalViewExecutionV1::UnionAll { plan } if plan.distinct);
        let count_updates = if distinct {
            Some(prepare_sql_bag(&self.distinct_counts, &output_delta)?)
        } else {
            None
        };
        let output_delta = if let Some(count_updates) = &count_updates {
            DeltaBatch::from_records(count_updates.iter().filter_map(|(key, row)| {
                let was = self.distinct_counts.contains_key(key);
                let now = row.weight > 0;
                (was != now).then(|| DeltaRecord {
                    weight: if now { 1 } else { -1 },
                    ..row.clone()
                })
            }))
        } else {
            output_delta
        };
        let total_retained_rows = self.output.len()
            + output_delta.records().len()
            + self.sources.iter().map(BTreeMap::len).sum::<usize>()
            + updates.iter().map(BTreeMap::len).sum::<usize>();
        let estimated_bytes = total_retained_rows.saturating_mul(512);
        let needs_exact_checkpoint = self.limits.max_checkpoint_bytes <= 1_048_576
            || estimated_bytes >= self.limits.max_checkpoint_bytes / 2;
        if needs_exact_checkpoint {
            let mut candidate = self.clone();
            let mut staged_rank = None;
            let output_delta = if let Some(bounds) = self.rank_slice() {
                let (updates, bytes) = self.rank_updates(&output_delta)?;
                candidate.rank_bytes = bytes;
                let ranked = self.ranked_output(&updates, bounds)?;
                staged_rank = Some(updates);
                let diff = self
                    .materialized_delta()
                    .diff(&DeltaBatch::from_records(ranked.into_values()))
                    .map_err(|_| invalid_runtime_state())?;
                DeltaBatch::from_records(diff.net_rows().map_err(|_| invalid_runtime_state())?)
            } else {
                output_delta
            };
            let output_updates = prepare_bag(&self.output, &output_delta)?;
            let units =
                DeltaBatch::from_records(output_delta.records().iter().map(|row| DeltaRecord {
                    weight: 1,
                    ..row.clone()
                }));
            output::ordered_bag_page(
                &self.output_schema,
                &units,
                self.epochs.logical_epoch,
                SnapshotPageRequest::default(),
                &[],
                &self.timestamp_units,
            )?;
            let output_batches = if snapshot {
                let mut rows = self
                    .output
                    .iter()
                    .filter(|(key, _)| !output_updates.contains_key(*key))
                    .map(|(_, row)| row.clone())
                    .collect::<Vec<_>>();
                rows.extend(
                    output_updates
                        .values()
                        .filter(|row| row.weight > 0)
                        .cloned(),
                );
                vec![ViewOutputBatch {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                    batches: vec![self.batch(&DeltaBatch::from_records(rows))?],
                }]
            } else {
                Vec::new()
            };
            if matches!(
                &candidate.logical_plan.execution,
                VelorixLogicalViewExecutionV1::Constant { .. }
            ) {
                candidate.initialized = true;
            }
            for (source, update) in candidate.sources.iter_mut().zip(updates) {
                commit_bag(source, update);
            }
            for (index, groups) in group_updates {
                candidate.group_counts[index] = groups;
            }
            if let Some(count_updates) = count_updates {
                commit_bag(&mut candidate.distinct_counts, count_updates);
            }
            commit_bag(&mut candidate.output, output_updates);
            candidate.epochs = next;
            // Detach from the prior generation without consuming a sibling's
            // payload. A rejected candidate leaves the committed handoff intact.
            candidate.validated_checkpoint = None;
            let checked = candidate.checkpoint()?;
            candidate.validated_checkpoint =
                Some(std::sync::Arc::new(std::sync::Mutex::new(Some(checked))));
            *self = candidate;
            if let Some(updates) = staged_rank.filter(|u| !u.is_empty()) {
                let index = std::sync::Arc::make_mut(&mut self.rank_candidates);
                for (key, row) in updates {
                    if row.weight == 0 {
                        index.remove(&key);
                    } else {
                        index.insert(key, row);
                    }
                }
            }
            return Ok(EpochCommit {
                logical_epoch: epoch,
                idempotency_key: key,
                input_frontiers: self.epochs.input_frontiers.clone(),
                input_event_time_frontiers: self.epochs.input_event_time_frontiers.clone(),
                output_deltas: vec![ViewOutputDelta {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                    delta: output_delta,
                }],
                output_batches,
            });
        }
        let mut staged_rank = None;
        let (output_delta, next_rank_bytes) = if let Some(bounds) = self.rank_slice() {
            let (updates, bytes) = self.rank_updates(&output_delta)?;
            let ranked = self.ranked_output(&updates, bounds)?;
            staged_rank = Some(updates);
            let diff = self
                .materialized_delta()
                .diff(&DeltaBatch::from_records(ranked.into_values()))
                .map_err(|_| invalid_runtime_state())?;
            (
                DeltaBatch::from_records(diff.net_rows().map_err(|_| invalid_runtime_state())?),
                Some(bytes),
            )
        } else {
            (output_delta, None)
        };
        let output_updates = prepare_bag(&self.output, &output_delta)?;
        let units =
            DeltaBatch::from_records(output_delta.records().iter().map(|row| DeltaRecord {
                weight: 1,
                ..row.clone()
            }));
        output::ordered_bag_page(
            &self.output_schema,
            &units,
            self.epochs.logical_epoch,
            SnapshotPageRequest::default(),
            &[],
            &self.timestamp_units,
        )?;
        let output_batches = if snapshot {
            let mut rows = self
                .output
                .iter()
                .filter(|(key, _)| !output_updates.contains_key(*key))
                .map(|(_, row)| row.clone())
                .collect::<Vec<_>>();
            rows.extend(
                output_updates
                    .values()
                    .filter(|row| row.weight > 0)
                    .cloned(),
            );
            vec![ViewOutputBatch {
                view_id: self.identity.view_ids[0].clone(),
                schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                batches: vec![self.batch(&DeltaBatch::from_records(rows))?],
            }]
        } else {
            Vec::new()
        };
        if let Some(bytes) = next_rank_bytes {
            self.rank_bytes = bytes;
        }
        if matches!(
            &self.logical_plan.execution,
            VelorixLogicalViewExecutionV1::Constant { .. }
        ) {
            self.initialized = true;
        }
        for (source, update) in self.sources.iter_mut().zip(updates) {
            commit_bag(source, update);
        }
        for (index, groups) in group_updates {
            self.group_counts[index] = groups;
        }
        if let Some(count_updates) = count_updates {
            commit_bag(&mut self.distinct_counts, count_updates);
        }
        commit_bag(&mut self.output, output_updates);
        self.epochs = next;
        self.validated_checkpoint = None;
        if let Some(updates) = staged_rank.filter(|u| !u.is_empty()) {
            let index = std::sync::Arc::make_mut(&mut self.rank_candidates);
            for (key, row) in updates {
                if row.weight == 0 {
                    index.remove(&key);
                } else {
                    index.insert(key, row);
                }
            }
        }
        Ok(EpochCommit {
            logical_epoch: epoch,
            idempotency_key: key,
            input_frontiers: self.epochs.input_frontiers.clone(),
            input_event_time_frontiers: self.epochs.input_event_time_frontiers.clone(),
            output_deltas: vec![ViewOutputDelta {
                view_id: self.identity.view_ids[0].clone(),
                schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                delta: output_delta,
            }],
            output_batches,
        })
    }
}

fn projection_error(
    error: expression_eval::ExpressionEvaluationError,
) -> StandingProgramRuntimeError {
    // Keep user values and internal bindings out of public error strings.
    match error {
        expression_eval::ExpressionEvaluationError::IntegerArithmeticOverflow => {
            StandingProgramRuntimeError::IntegerArithmeticOverflow
        }
        expression_eval::ExpressionEvaluationError::IntegerDivisionByZero => {
            StandingProgramRuntimeError::IntegerDivisionByZero
        }
        expression_eval::ExpressionEvaluationError::IntegerAbsOverflow { data_type } => {
            StandingProgramRuntimeError::IntegerAbsOverflow { data_type }
        }
        expression_eval::ExpressionEvaluationError::IntegerRoundOverflow { data_type } => {
            StandingProgramRuntimeError::IntegerRoundOverflow { data_type }
        }
        expression_eval::ExpressionEvaluationError::ZeroToNegativePower => {
            StandingProgramRuntimeError::ZeroToNegativePower
        }
        expression_eval::ExpressionEvaluationError::Utf8OffsetOverflow { function, target } => {
            StandingProgramRuntimeError::ScalarUtf8OffsetOverflow { function, target }
        }
        _ => invalid_runtime_state(),
    }
}

/// Physical units of unzoned timestamp outputs in the admitted projection.
/// Other slots use nanoseconds; an empty vector means no unit overrides.
/// Detached empty and all-null pages cannot supply this information.
pub fn materialized_output_timestamp_units(
    execution: &VelorixLogicalViewExecutionV1,
    schema: &RelationSchema,
) -> Result<Vec<TimeUnit>, StandingProgramRuntimeError> {
    match execution {
        VelorixLogicalViewExecutionV1::Constant { plan } => {
            if plan.output_columns != schema.columns {
                return Err(invalid_runtime_state());
            }
            projection_units(&plan.rows, &schema.columns)
        }
        VelorixLogicalViewExecutionV1::TypedMap { plan } => {
            if plan.output_columns != schema.columns {
                return Err(invalid_runtime_state());
            }
            projection_units(std::slice::from_ref(&plan.projection), &schema.columns)
        }
        VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            if &plan.output_schema != schema {
                return Err(invalid_runtime_state());
            }
            let (_, overrides) = super::native_dag_engine::terminal_timestamp_units(plan)
                .map_err(|_| invalid_runtime_state())?;
            let mut units = vec![TimeUnit::Nanosecond; schema.columns.len()];
            for (index, unit) in overrides {
                *units.get_mut(index).ok_or_else(invalid_runtime_state)? = unit;
            }
            Ok(units)
        }
        _ => Ok(Vec::new()),
    }
}

fn projection_units(
    rows: &[Vec<TypedExprProgramV1>],
    columns: &[velorix_core::view_contract::ColumnSchema],
) -> Result<Vec<TimeUnit>, StandingProgramRuntimeError> {
    let mut units = vec![TimeUnit::Nanosecond; columns.len()];
    for (index, column) in columns.iter().enumerate() {
        if !matches!(column.data_type, SqlDataType::Timestamp { timezone: None }) {
            continue;
        }
        for (row_index, row) in rows.iter().enumerate() {
            let program = row.get(index).ok_or_else(invalid_runtime_state)?;
            let unit = TimestampProjection::compile(program)
                .map_err(projection_error)?
                .map_or(TimeUnit::Nanosecond, |projection| projection.unit());
            if row_index > 0 && units[index] != unit {
                // Mixed-unit VALUES must use a single checked representation.
                units[index] = TimeUnit::Nanosecond;
                break;
            }
            units[index] = unit;
        }
    }
    Ok(units)
}

fn typed_projection(
    projection: &[TypedExprProgramV1],
    columns: &[velorix_core::view_contract::ColumnSchema],
    predicate: Option<&TypedExprProgramV1>,
    get: &dyn Fn(&str) -> Option<RuntimeScalarValue>,
) -> Result<Option<Map<String, Value>>, StandingProgramRuntimeError> {
    typed_projection_in_units(projection, columns, predicate, get, &[])
}

fn typed_projection_in_units(
    projection: &[TypedExprProgramV1],
    columns: &[velorix_core::view_contract::ColumnSchema],
    predicate: Option<&TypedExprProgramV1>,
    get: &dyn Fn(&str) -> Option<RuntimeScalarValue>,
    units: &[TimeUnit],
) -> Result<Option<Map<String, Value>>, StandingProgramRuntimeError> {
    if projection.len() != columns.len() {
        return Err(invalid_runtime_state());
    }
    if let Some(predicate) = predicate {
        match evaluate_typed_expr(predicate, get).map_err(projection_error)? {
            RuntimeScalarValue::Boolean(true) => {}
            RuntimeScalarValue::Boolean(false)
            | RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean) => return Ok(None),
            _ => return Err(invalid_runtime_state()),
        }
    }
    projection
        .iter()
        .zip(columns)
        .enumerate()
        .map(|(index, (expr, column))| {
            if let Some(&unit) = units
                .get(index)
                .filter(|&&unit| unit != TimeUnit::Nanosecond)
            {
                let timestamp = TimestampProjection::compile(expr)
                    .map_err(projection_error)?
                    .filter(|projection| projection.unit() == unit)
                    .ok_or_else(invalid_runtime_state)?;
                let ticks = timestamp.evaluate(get).map_err(projection_error)?;
                let value = ticks.map_or(Value::Null, |v| output::timestamp_delta_value(unit, v));
                return Ok((column.name.clone(), value));
            }
            let value = evaluate_typed_expr(expr, get).map_err(projection_error)?;
            Ok((column.name.clone(), scalar_json(value)?))
        })
        .collect::<Result<Map<_, _>, StandingProgramRuntimeError>>()
        .map(Some)
}

fn scalar_json(value: RuntimeScalarValue) -> Result<Value, StandingProgramRuntimeError> {
    if let RuntimeScalarValue::Decimal128 { unscaled, scale } = value {
        let scale = u32::try_from(scale).map_err(|_| invalid_runtime_state())?;
        let divisor = 10u128
            .checked_pow(scale)
            .ok_or_else(invalid_runtime_state)?;
        let magnitude = unscaled.unsigned_abs();
        let sign = if unscaled < 0 { "-" } else { "" };
        return Ok(Value::String(if scale == 0 {
            unscaled.to_string()
        } else {
            format!(
                "{sign}{}.{:0width$}",
                magnitude / divisor,
                magnitude % divisor,
                width = scale as usize
            )
        }));
    }
    typed_scalar_value_to_json(value)
}

impl StandingProgramRuntime for SetOpsRuntime {
    fn program_identity(&self) -> &StandingProgramIdentity {
        &self.identity
    }
    fn input_schemas(&self) -> Vec<RelationSchema> {
        self.input_schemas.clone()
    }
    fn output_schemas(&self) -> Vec<RelationSchema> {
        vec![self.output_schema.clone()]
    }
    fn logical_epoch(&self) -> LogicalEpoch {
        self.epochs.logical_epoch
    }
    fn apply_changes(
        &mut self,
        epoch: LogicalEpoch,
        key: EpochIdempotencyKey,
        inputs: Vec<RelationInputBatch>,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        self.apply(epoch, key, inputs, true)
    }
    fn apply_changes_delta_only(
        &mut self,
        epoch: LogicalEpoch,
        key: EpochIdempotencyKey,
        inputs: Vec<RelationInputBatch>,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        self.apply(epoch, key, inputs, false)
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
        let output = self.materialized_delta();
        let order = self.output_order();
        let full = SnapshotPageRequest {
            page_token: None,
            max_rows: None,
            committed_epoch: None,
        };
        self.limits.validate_page(
            &output,
            self.epochs.logical_epoch,
            if order.is_empty() { &page } else { &full },
        )?;
        let (batch, next_page_token) = output::ordered_bag_page(
            &self.output_schema,
            &output,
            self.epochs.logical_epoch,
            page,
            order,
            &self.timestamp_units,
        )?;
        Ok(MaterializedViewPage {
            view,
            logical_epoch: self.epochs.logical_epoch,
            schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
            batches: vec![batch],
            next_page_token,
        })
    }
    fn checkpoint(&self) -> Result<RuntimeCheckpoint, StandingProgramRuntimeError> {
        if let Some(handoff) = &self.validated_checkpoint {
            let mut slot = handoff.lock().map_err(|_| invalid_runtime_state())?;
            if let Some(checkpoint) = slot.as_ref() {
                self.limits.validate_checkpoint(
                    &checkpoint
                        .state_payload
                        .as_ref()
                        .ok_or_else(invalid_runtime_state)?
                        .payload,
                )?;
                return slot.take().ok_or_else(invalid_runtime_state);
            }
        }
        let payload = self.limits.checkpoint_arrow(&CheckpointRef {
            schema_version: 1,
            runtime_kind: RUNTIME_KIND,
            initialized: self.initialized,
            catalogs: &self.catalogs,
            input_schemas: &self.input_schemas,
            output_schema: &self.output_schema,
            logical_plan: &self.logical_plan,
            epochs: &self.epochs,
            sources: &self.sources,
            output: BagRef {
                records: &self.output,
            },
        })?;
        Ok(RuntimeCheckpoint {
            identity: self.identity.clone(),
            logical_epoch: self.epochs.logical_epoch,
            input_frontiers: self.epochs.input_frontiers.clone(),
            input_event_time_frontiers: self.epochs.input_event_time_frontiers.clone(),
            output_frontiers: self
                .identity
                .view_ids
                .iter()
                .map(|view_id| ViewFrontier {
                    view_id: view_id.clone(),
                    committed_epoch: self.epochs.logical_epoch,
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
            logical_epoch: self.epochs.logical_epoch,
            input_frontiers: self.epochs.input_frontiers.clone(),
            input_event_time_frontiers: self.epochs.input_event_time_frontiers.clone(),
            output_frontiers: self
                .identity
                .view_ids
                .iter()
                .map(|view_id| ViewFrontier {
                    view_id: view_id.clone(),
                    committed_epoch: self.epochs.logical_epoch,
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
                runtime_kind: RUNTIME_KIND.to_string(),
                output_schema: self.output_schema.clone(),
                live_bag_output: include_live_output
                    .then(|| DeltaBatch::from_records(self.output.values().cloned())),
                live_keyed_output: None,
                keyed_plan_json: None,
            },
        ))
    }
    fn restore(checkpoint: RuntimeCheckpoint) -> Result<Self, StandingProgramRuntimeError> {
        Self::restore_with_limits(checkpoint, RuntimeResourceLimits::default())
    }
}

impl SetOpsRuntime {
    pub(super) fn restore_with_limits(
        checkpoint: RuntimeCheckpoint,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        limits.validate()?;
        let state = checkpoint
            .state_payload
            .as_ref()
            .ok_or_else(invalid_checkpoint)?;
        limits.validate_checkpoint(&state.payload)?;
        let payload: Checkpoint = velorix_core::arrow_state::from_state(&state.payload)
            .map_err(|_| invalid_checkpoint())?;
        if payload.schema_version != 1 || payload.runtime_kind != RUNTIME_KIND {
            return Err(invalid_checkpoint());
        }
        payload.epochs.validate_checkpoint(
            &checkpoint,
            &payload.input_schemas,
            &payload.catalogs,
            limits,
        )?;
        let no_input_proof = checkpoint
            .causal_cut
            .as_ref()
            .and_then(|cut| cut.no_input.clone());
        let mut runtime = Self::new_with_limits(
            checkpoint.identity,
            payload.catalogs,
            payload.input_schemas,
            payload.output_schema,
            payload.logical_plan,
            limits,
        )?;
        if payload.sources.len() != runtime.sources.len() {
            return Err(invalid_checkpoint());
        }
        let constant = matches!(
            &runtime.logical_plan.execution,
            VelorixLogicalViewExecutionV1::Constant { .. }
        );
        if (payload.initialized && !constant)
            || (constant && payload.initialized != (payload.epochs.logical_epoch > 0))
        {
            return Err(invalid_checkpoint());
        }
        if let Some(proof) = no_input_proof {
            if !constant
                || !payload.initialized
                || payload.epochs.logical_epoch == 0
                || !runtime.catalogs.is_empty()
                || !runtime.input_schemas.is_empty()
                || !runtime.sources.is_empty()
                || !runtime.logical_plan.input_relations.is_empty()
                || runtime.logical_plan.plan_hash.as_deref() != Some(proof.plan_hash.as_str())
                || runtime.identity.output_schema_hash != proof.output_schema_hash
            {
                return Err(invalid_checkpoint());
            }
        }
        runtime.initialized = payload.initialized;
        let global_grouped_typed_map = matches!(
            &runtime.logical_plan.execution,
            VelorixLogicalViewExecutionV1::TypedMap { plan } if plan.global_group
        );
        let mut expected = if constant && payload.initialized {
            prepare_bag(
                &Bag::new(),
                &runtime.constant_delta().map_err(|_| invalid_checkpoint())?,
            )
            .map_err(|_| invalid_checkpoint())?
        } else if global_grouped_typed_map {
            runtime.output.clone()
        } else {
            Bag::new()
        };
        runtime.sources = payload
            .sources
            .iter()
            .map(restore_bag)
            .collect::<Result<_, _>>()?;
        runtime.output = restore_bag(&payload.output)?;
        let grouped_typed_map = matches!(
            &runtime.logical_plan.execution,
            VelorixLogicalViewExecutionV1::TypedMap { plan }
                if !plan.global_group && !plan.group_key_column_ids.is_empty()
        );
        let distinct = matches!(&runtime.logical_plan.execution,
            VelorixLogicalViewExecutionV1::UnionAll { plan } if plan.distinct);
        let mut representatives = BTreeMap::new();
        if grouped_typed_map || distinct {
            for row in runtime.output.values() {
                let key = encode_sql_kv_ordered(row.key.as_json(), row.value.as_json());
                if representatives.insert(key, row).is_some() {
                    return Err(invalid_checkpoint());
                }
            }
        }
        for index in 0..runtime.sources.len() {
            if global_grouped_typed_map {
                // The singleton result is independent of retained source rows.
            } else if grouped_typed_map {
                // Group counts are reconstructed from checkpointed source bags.
                // The projected bag retains one output copy per distinct group.
                {
                    let source_delta =
                        DeltaBatch::from_records(runtime.sources[index].values().cloned());
                    let mut emitted_bytes = 0;
                    let mut emitted_rows = 0;
                    let (mut groups, projected) = runtime.group_projection_delta(
                        index,
                        &source_delta,
                        &mut emitted_bytes,
                        &mut emitted_rows,
                        true,
                    )?;
                    for group in groups.values_mut() {
                        let identity =
                            encode_sql_kv_ordered(group.key.as_json(), group.value.as_json());
                        let representative = representatives
                            .get(&identity)
                            .ok_or_else(invalid_checkpoint)?;
                        group.key = representative.key.clone();
                        group.value = representative.value.clone();
                    }
                    let projected = DeltaBatch::from_records(
                        projected
                            .records()
                            .iter()
                            .map(|row| {
                                let identity =
                                    encode_sql_kv_ordered(row.key.as_json(), row.value.as_json());
                                let representative = *representatives
                                    .get(&identity)
                                    .ok_or_else(invalid_checkpoint)?;
                                Ok(DeltaRecord {
                                    weight: row.weight,
                                    ..representative.clone()
                                })
                            })
                            .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?,
                    );
                    runtime.group_counts[index] = groups;
                    let updates = prepare_bag(&expected, &projected)?;
                    commit_bag(&mut expected, updates);
                }
            } else {
                // Restore may cover many committed epochs; bound each retained input separately.
                for row in runtime.sources[index].values() {
                    let projected =
                        runtime.project_bag(index, std::slice::from_ref(row), &mut 0, &mut 0)?;
                    // Projection already encoded the exact canonical bag key.
                    // Move it and the row instead of re-encoding and cloning them.
                    for (key, row) in projected {
                        let key = if distinct {
                            encode_sql_kv_ordered(row.key.as_json(), row.value.as_json())
                        } else {
                            key
                        };
                        let weight = expected
                            .get(&key)
                            .map_or(0, |row| row.weight)
                            .checked_add(row.weight)
                            .ok_or_else(invalid_checkpoint)?;
                        if !distinct
                            && runtime.rank_slice().is_none()
                            && weight
                                > runtime
                                    .output
                                    .get(&key)
                                    .ok_or_else(invalid_checkpoint)?
                                    .weight
                        {
                            return Err(invalid_checkpoint());
                        }
                        let row = if distinct {
                            (*representatives.get(&key).ok_or_else(invalid_checkpoint)?).clone()
                        } else {
                            row
                        };
                        expected.insert(key, DeltaRecord { weight, ..row });
                    }
                }
            }
        }
        if matches!(&runtime.logical_plan.execution,
            VelorixLogicalViewExecutionV1::UnionAll { plan } if plan.distinct)
        {
            runtime.distinct_counts = expected.clone();
            expected = expected
                .into_values()
                .map(|row| {
                    let key = encode_kv_ordered(row.key.as_json(), row.value.as_json());
                    (key, DeltaRecord { weight: 1, ..row })
                })
                .collect();
        }
        if let Some(bounds) = runtime.rank_slice() {
            let (updates, bytes) =
                runtime.rank_updates(&DeltaBatch::from_records(expected.into_values()))?;
            runtime.rank_bytes = bytes;
            runtime.rank_candidates = std::sync::Arc::new(updates);
            expected = runtime.ranked_output(&RankIndex::new(), bounds)?;
        }
        if expected != runtime.output {
            return Err(invalid_checkpoint());
        }
        let units = DeltaBatch::from_records(runtime.output.values().map(|row| DeltaRecord {
            weight: 1,
            ..row.clone()
        }));
        output::ordered_bag_page(
            &runtime.output_schema,
            &units,
            runtime.epochs.logical_epoch,
            SnapshotPageRequest::default(),
            &[],
            &runtime.timestamp_units,
        )?;
        runtime.epochs = payload.epochs;
        retain_recent_applied_epochs(&mut runtime.epochs.applied_epochs);
        Ok(runtime)
    }
}

/// Only touched entries are staged; validation never mutates the retained bag.
fn prepare_bag(bag: &Bag, delta: &DeltaBatch) -> Result<Bag, StandingProgramRuntimeError> {
    let mut updates = BTreeMap::new();
    for row in delta.net_rows().map_err(|_| invalid_runtime_state())? {
        let key = encode_kv_ordered(row.key.as_json(), row.value.as_json());
        let weight = bag
            .get(&key)
            .map_or(0, |previous| previous.weight)
            .checked_add(row.weight)
            .filter(|weight| *weight >= 0)
            .ok_or_else(invalid_runtime_state)?;
        updates.insert(key, DeltaRecord { weight, ..row });
    }
    Ok(updates)
}

fn prepare_sql_bag(bag: &Bag, delta: &DeltaBatch) -> Result<Bag, StandingProgramRuntimeError> {
    let mut changes: BTreeMap<TypedBinaryKey, (DeltaRecord, i128)> = BTreeMap::new();
    for row in delta.records() {
        let key = encode_sql_kv_ordered(row.key.as_json(), row.value.as_json());
        let entry = changes.entry(key).or_insert_with(|| (row.clone(), 0));
        entry.1 = entry
            .1
            .checked_add(i128::from(row.weight))
            .ok_or_else(invalid_runtime_state)?;
    }
    changes
        .into_iter()
        .map(|(key, (row, change))| {
            let previous = bag.get(&key);
            let weight = i128::from(previous.map_or(0, |row| row.weight))
                .checked_add(change)
                .and_then(|n| i64::try_from(n).ok())
                .filter(|n| *n >= 0)
                .ok_or_else(invalid_runtime_state)?;
            let row = previous.cloned().unwrap_or(row);
            Ok((key, DeltaRecord { weight, ..row }))
        })
        .collect()
}

fn commit_bag(bag: &mut Bag, updates: Bag) {
    for (key, row) in updates {
        if row.weight == 0 {
            bag.remove(&key);
        } else {
            bag.insert(key, row);
        }
    }
}

fn restore_bag(delta: &DeltaBatch) -> Result<Bag, StandingProgramRuntimeError> {
    let mut bag = BTreeMap::new();
    for row in delta.records() {
        if row.weight <= 0
            || bag
                .insert(
                    encode_kv_ordered(row.key.as_json(), row.value.as_json()),
                    row.clone(),
                )
                .is_some()
        {
            return Err(invalid_checkpoint());
        }
    }
    Ok(bag)
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct EpochState {
    logical_epoch: LogicalEpoch,
    applied_epochs: BTreeMap<String, LogicalEpoch>,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
}

impl EpochState {
    fn is_replay(
        &self,
        epoch: LogicalEpoch,
        key: &EpochIdempotencyKey,
    ) -> Result<bool, StandingProgramRuntimeError> {
        if let Some(first) = self.applied_epochs.get(key.as_str()) {
            if *first != epoch {
                return Err(StandingProgramRuntimeError::IdempotencyKeyConflict {
                    idempotency_key: key.as_str().to_owned(),
                    first_epoch: *first,
                    attempted_epoch: epoch,
                });
            }
            return Ok(true);
        }
        // Evicted retry keys must not turn old epochs into fresh mutations.
        if epoch <= self.logical_epoch {
            return Err(StandingProgramRuntimeError::NonMonotonicLogicalEpoch {
                current: self.logical_epoch,
                attempted: epoch,
            });
        }
        Ok(false)
    }

    fn prepare(
        &self,
        epoch: LogicalEpoch,
        key: &EpochIdempotencyKey,
        inputs: &[RelationInputBatch],
        schemas: &[RelationSchema],
    ) -> Result<Option<Self>, StandingProgramRuntimeError> {
        if self.is_replay(epoch, key)? {
            return Ok(None);
        }
        let mut next = self.clone();
        for input in inputs {
            validate_input_matches_one_schema(input, schemas, "set_ops_input")?;
            advance_input_frontier(&mut next.input_frontiers, input)?;
            advance_input_event_time_frontier(&mut next.input_event_time_frontiers, input)?;
        }
        next.logical_epoch = epoch;
        next.applied_epochs.insert(key.as_str().to_owned(), epoch);
        retain_recent_applied_epochs(&mut next.applied_epochs);
        Ok(Some(next))
    }

    fn validate_checkpoint(
        &self,
        checkpoint: &RuntimeCheckpoint,
        schemas: &[RelationSchema],
        catalogs: &[VelorixRelationCatalogV1],
        limits: RuntimeResourceLimits,
    ) -> Result<(), StandingProgramRuntimeError> {
        checkpoint.validate_identity(&checkpoint.identity)?;
        let state = checkpoint
            .state_payload
            .as_ref()
            .ok_or_else(invalid_checkpoint)?;
        limits.validate_checkpoint(&state.payload)?;
        if state.codec_identity != checkpoint.checkpoint_codec_identity
            || stable_bytes_hash(state.payload.as_bytes()) != checkpoint.state_root.content_hash
            || self.logical_epoch != checkpoint.logical_epoch
            || self.input_frontiers != checkpoint.input_frontiers
            || self.input_event_time_frontiers != checkpoint.input_event_time_frontiers
        {
            return Err(invalid_checkpoint());
        }
        validate_checkpoint_frontiers_for_schemas(checkpoint, schemas)?;
        validate_input_event_time_frontiers_for_catalogs(checkpoint, catalogs)?;
        for (key, epoch) in &self.applied_epochs {
            EpochIdempotencyKey::new(key.clone()).map_err(|_| invalid_checkpoint())?;
            if *epoch == 0 || *epoch > self.logical_epoch {
                return Err(invalid_checkpoint());
            }
        }
        Ok(())
    }
}

/// Count in i128 before allocation, including endpoints without stepping past i64.
fn series_iter(
    start: RuntimeScalarValue,
    end: RuntimeScalarValue,
    step: RuntimeScalarValue,
    budget: usize,
) -> Result<impl Iterator<Item = i64>, StandingProgramRuntimeError> {
    let (start, step, count) = match (start, end, step) {
        // SQL NULL arguments produce an empty series, even alongside a zero step.
        (RuntimeScalarValue::Null(_), _, _)
        | (_, RuntimeScalarValue::Null(_), _)
        | (_, _, RuntimeScalarValue::Null(_)) => (0, 1, 0),
        (
            RuntimeScalarValue::Int64(start),
            RuntimeScalarValue::Int64(end),
            RuntimeScalarValue::Int64(step),
        )
        | (
            RuntimeScalarValue::TimestampNanosecond(start),
            RuntimeScalarValue::TimestampNanosecond(end),
            RuntimeScalarValue::Int64(step),
        ) => {
            if step == 0 {
                return Err(invalid_runtime_state());
            }
            let (start, end, step) = (i128::from(start), i128::from(end), i128::from(step));
            let count = if (step > 0 && start > end) || (step < 0 && start < end) {
                0
            } else {
                (end - start) / step + 1
            };
            (start, step, count)
        }
        _ => return Err(invalid_runtime_state()),
    };
    let count = usize::try_from(count)
        .ok()
        .filter(|count| *count <= budget)
        .ok_or_else(invalid_runtime_state)?;
    // Count guarantees each i128 intermediate lies between the original i64 bounds.
    Ok((0..count).map(move |index| (start + step * index as i128) as i64))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use velorix_core::relation::*;
    use velorix_core::standing_program::{BuiltinRuntimeIdentity, NativeCodePolicy};

    fn series_values(
        start: RuntimeScalarValue,
        end: RuntimeScalarValue,
        step: RuntimeScalarValue,
        budget: usize,
    ) -> Result<Vec<i64>, StandingProgramRuntimeError> {
        series_iter(start, end, step, budget).map(Iterator::collect)
    }

    fn catalog(id: &str, names: [&str; 2]) -> VelorixRelationCatalogV1 {
        let relation_schema = VelorixRelationSchemaV1 {
            relation_id: id.into(),
            relation_name: id.into(),
            relation_version: "v1".into(),
            columns: [names[0], names[1], "weight"]
                .iter()
                .enumerate()
                .map(|(index, name)| RelationColumnV1 {
                    column_id: (*name).into(),
                    name: (*name).into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: index as u32,
                    semantic_role: match index {
                        0 => RelationSemanticRoleV1::PrimaryKey,
                        1 => RelationSemanticRoleV1::Value,
                        _ => RelationSemanticRoleV1::Weight,
                    },
                })
                .collect(),
            primary_key_column_ids: vec![names[0].into()],
            weight_column_id: "weight".into(),
            allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
            event_time_column_id: None,
        };
        let fingerprint = SchemaFingerprintV1::for_relation_schema(&relation_schema).unwrap();
        VelorixRelationCatalogV1 {
            schema_version: RELATION_SCHEMA_VERSION_V1,
            relation_schema,
            schema_fingerprint: fingerprint.clone(),
            relation_source: VelorixRelationSourceV1::SourceRelation,
            datafusion_registration: DataFusionRegistrationV1 {
                name: id.into(),
                mode: DataFusionRegistrationModeV1::Table,
            },
            incremental_relation: IncrementalRelationBindingV1 {
                relation_id: id.into(),
                schema_fingerprint: fingerprint,
            },
            incremental_adapter: IncrementalAdapterBindingV1 {
                adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
            },
        }
    }

    fn input(
        catalog: &VelorixRelationCatalogV1,
        offset: u64,
        rows: &[(i64, i64, i64)],
    ) -> RelationInputBatch {
        let fields = catalog
            .relation_schema
            .columns
            .iter()
            .map(|column| {
                arrow::datatypes::Field::new(&column.name, arrow::datatypes::DataType::Int64, false)
            })
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(
            Arc::new(arrow::datatypes::Schema::new(fields)),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|row| row.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|row| row.1).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|row| row.2).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        RelationInputBatch {
            relation_id: catalog.relation_schema.relation_id.clone(),
            relation_version: "v1".into(),
            schema_fingerprint: catalog.schema_fingerprint.to_string(),
            stream_id: "rows".into(),
            partition_id: 0,
            start_offset_inclusive: offset,
            end_offset_exclusive: offset + rows.len() as u64,
            event_time_watermark: None,
            encoding: RelationInputEncodingV1::SourceRelationV1,
            batches: vec![batch],
        }
    }

    fn runtime(sql: &str, catalogs: Vec<VelorixRelationCatalogV1>) -> SetOpsRuntime {
        let columns = if sql.contains("UNION") {
            velorix_core::view_plan::supported_union_all_output_columns(sql, &catalogs).unwrap()
        } else {
            velorix_core::view_plan::supported_series_output_columns(sql, &catalogs[0]).unwrap()
        };
        runtime_with_columns(sql, catalogs, columns)
    }

    fn runtime_with_columns(
        sql: &str,
        catalogs: Vec<VelorixRelationCatalogV1>,
        columns: Vec<velorix_core::view_contract::ColumnSchema>,
    ) -> SetOpsRuntime {
        let output = RelationSchema {
            relation_id: "result".into(),
            relation_name: "result".into(),
            relation_version: "v1".into(),
            schema_fingerprint: format!("sha256:{}", "3".repeat(64)),
            primary_key: Vec::new(),
            columns,
        };
        let logical = lower_supported_sql_to_logical_plan(sql, &catalogs, &output).unwrap();
        let identity = StandingProgramIdentity {
            tenant_id: "tenant".into(),
            program_id: "set-ops".into(),
            view_ids: vec!["result".into()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: if catalogs.is_empty() {
                stable_bytes_hash(b"[]")
            } else {
                format!("sha256:{}", "1".repeat(64))
            },
            output_schema_hash: if catalogs.is_empty() {
                stable_bytes_hash(&serde_json::to_vec(&[&output]).unwrap())
            } else {
                format!("sha256:{}", "2".repeat(64))
            },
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
        let schemas = catalogs
            .iter()
            .map(|catalog| catalog_input_relation_schema(catalog).unwrap())
            .collect();
        SetOpsRuntime::new(identity, catalogs, schemas, output, logical).unwrap()
    }

    #[test]
    fn date_trunc_constant_native_units_survive_checkpoint() {
        let sql = "SELECT date_trunc('second', to_timestamp_seconds(10000000000)) AS s, \
                   date_trunc('minute', to_timestamp_millis(10000000019999)) AS ms, \
                   date_trunc('millisecond', to_timestamp_micros(10000000000123456)) AS us";
        let columns = velorix_core::view_plan::validate_supported_constant_sql(sql)
            .unwrap()
            .output_columns;
        let mut runtime = runtime_with_columns(sql, Vec::new(), columns);
        let commit = runtime
            .apply_changes(1, EpochIdempotencyKey::new("first").unwrap(), Vec::new())
            .unwrap();
        let restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
        let view = ScopedViewId {
            tenant_id: runtime.identity.tenant_id.clone(),
            program_id: runtime.identity.program_id.clone(),
            view_id: "result".into(),
        };
        let page = restored
            .materialized_view_page(view, SnapshotPageRequest::default())
            .unwrap();
        for batch in [&commit.output_batches[0].batches[0], &page.batches[0]] {
            assert_eq!(batch.num_rows(), 1);
            for (index, unit, expected) in [
                (0, TimeUnit::Second, "2286-11-20T17:46:40"),
                (1, TimeUnit::Millisecond, "2286-11-20T17:46:00"),
                (2, TimeUnit::Microsecond, "2286-11-20T17:46:40.123"),
            ] {
                let array = batch.column(index);
                assert_eq!(
                    array.data_type(),
                    &arrow::datatypes::DataType::Timestamp(unit, None)
                );
                assert_eq!(
                    arrow::util::display::array_value_to_string(array.as_ref(), 0).unwrap(),
                    expected
                );
            }
        }
    }

    #[test]
    fn constant_float_output_preserves_zero_sign_across_arrow_restore() {
        fn bits(batch: &RecordBatch) -> u64 {
            assert_eq!(batch.num_rows(), 1);
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .unwrap();
            assert!(!values.is_null(0));
            values.value(0).to_bits()
        }

        let mut observed = Vec::new();
        for sql in [
            "SELECT TRY_CAST('0.0' AS DOUBLE) AS n",
            "SELECT TRY_CAST('-0.0' AS DOUBLE) AS n",
        ] {
            let columns = velorix_core::view_plan::validate_supported_constant_sql(sql)
                .unwrap()
                .output_columns;
            let seed = runtime_with_columns(sql, Vec::new(), columns);
            let mut runtime = create_standing_runtime_with_sql_and_catalogs(
                &seed.identity,
                &[],
                sql,
                &[],
                std::slice::from_ref(&seed.output_schema),
            )
            .unwrap();
            let page = ScopedViewId {
                tenant_id: seed.identity.tenant_id.clone(),
                program_id: seed.identity.program_id.clone(),
                view_id: "result".into(),
            };
            let commit = runtime
                .apply_changes(1, EpochIdempotencyKey::new("first").unwrap(), Vec::new())
                .unwrap();
            let initial = bits(&commit.output_batches[0].batches[0]);
            let checkpoint = runtime.checkpoint().unwrap();
            let payload = &checkpoint.state_payload.as_ref().unwrap().payload;
            velorix_core::arrow_state::ArrowState::from_ipc(payload.as_bytes(), usize::MAX)
                .unwrap();
            let restored = restore_standing_runtime(checkpoint).unwrap();
            let page = restored
                .materialized_view_page(page, SnapshotPageRequest::default())
                .unwrap();
            observed.push((initial, bits(&page.batches[0])));
        }
        assert_eq!(
            observed,
            vec![
                (0.0f64.to_bits(), 0.0f64.to_bits()),
                ((-0.0f64).to_bits(), (-0.0f64).to_bits())
            ]
        );
    }

    #[test]
    fn all_null_constants_materialize_and_restore_as_arrow_null() {
        for sql in [
            "select coalesce(null, null);",
            "select coalesce(null, null, null), arrow_typeof(coalesce(null, null));",
            "SELECT greatest(NULL, NULL, NULL)",
            "SELECT least(NULL, NULL, NULL)",
        ] {
            let columns = velorix_core::view_plan::validate_supported_constant_sql(sql)
                .unwrap()
                .output_columns;
            let mut runtime = runtime_with_columns(sql, Vec::new(), columns);
            let commit = runtime
                .apply_changes(1, EpochIdempotencyKey::new("first").unwrap(), Vec::new())
                .unwrap();
            let restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
            let view = ScopedViewId {
                tenant_id: runtime.identity.tenant_id.clone(),
                program_id: runtime.identity.program_id.clone(),
                view_id: "result".into(),
            };
            let page = restored
                .materialized_view_page(view, SnapshotPageRequest::default())
                .unwrap();
            for batch in [&commit.output_batches[0].batches[0], &page.batches[0]] {
                assert_eq!(batch.num_rows(), 1, "{sql}");
                assert!(batch.schema().field(0).is_nullable());
                assert_eq!(
                    batch.column(0).data_type(),
                    &arrow::datatypes::DataType::Null
                );
                assert_eq!(batch.column(0).logical_null_count(), 1);
                if sql.contains("arrow_typeof") {
                    let types = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<arrow::array::StringArray>()
                        .unwrap();
                    assert!(!types.is_null(0));
                    assert_eq!(types.value(0), "Null");
                }
            }
        }
    }

    #[test]
    fn constant_runtime_initializes_once_and_restores_arrow_checkpoint() {
        let sql = "VALUES (1), (1), (NULL)";
        let columns = velorix_core::view_plan::validate_supported_constant_sql(sql)
            .unwrap()
            .output_columns;
        let mut runtime = runtime_with_columns(sql, Vec::new(), columns);
        assert!(runtime.input_schemas().is_empty());
        assert!(runtime.logical_plan.input_relations.is_empty());
        assert!(runtime
            .logical_plan
            .operator_dag_contract
            .operators
            .iter()
            .any(|node| node.operator.kind == "constant" && node.inputs.is_empty()));
        let mut wrong_sql = runtime.logical_plan.clone();
        wrong_sql.view_sql = "VALUES (2), (2), (NULL)".into();
        wrong_sql.plan_hash =
            Some(velorix_core::view_plan::logical_view_plan_hash(&wrong_sql).unwrap());
        assert!(matches!(
            validate_logical_view_plan(&wrong_sql),
            Err(
                velorix_core::view_plan::ViewPlanError::InvalidLogicalPlan { .. }
                    | velorix_core::view_plan::ViewPlanError::UnsupportedShape { .. }
            )
        ));
        assert!(runtime.materialized_delta().records().is_empty());
        assert!(!runtime.initialized);
        let before = runtime.checkpoint().unwrap();
        let plan_hash = runtime.logical_plan.plan_hash.clone().unwrap();
        let err = verify_no_input_checkpoint(&before, 1, &plan_hash)
            .expect_err("uninitialized constant checkpoint must fail verification");
        assert!(
            err.contains("checkpoint")
                || err.contains("constant")
                || err.contains("input")
                || err.contains("epoch")
                || err.contains("invalid"),
            "unexpected: {err}"
        );
        let mut untouched =
            restore_standing_runtime(before.clone()).expect("restore before initialization");
        let key = EpochIdempotencyKey::new("initial").unwrap();
        let result = runtime
            .apply_changes(1, key.clone(), Vec::new())
            .expect("initialization");
        assert_eq!(result.output_batches[0].batches[0].num_rows(), 3);
        let array = result.output_batches[0].batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(array.null_count(), 1);
        assert_eq!(
            runtime
                .materialized_delta()
                .records()
                .iter()
                .map(|row| row.weight)
                .sum::<i64>(),
            3
        );
        assert_eq!(runtime.materialized_delta().records().len(), 2);
        let checkpoint = runtime.checkpoint().unwrap();
        let proof = verify_no_input_checkpoint(&checkpoint, 1, &plan_hash)
            .expect("initialized constant checkpoint proof");
        assert_eq!(
            proof.checkpoint_content_hash,
            checkpoint.state_root.content_hash
        );
        assert_eq!(proof.logical_epoch, 1);
        let err = verify_no_input_checkpoint(&checkpoint, 0, &plan_hash)
            .expect_err("generation 0 must fail no-input checkpoint verification");
        assert!(
            err.contains("generation")
                || err.contains("view_generation")
                || err.contains("invalid"),
            "unexpected: {err}"
        );
        let err = verify_no_input_checkpoint(&checkpoint, 1, "wrong-plan")
            .expect_err("wrong plan hash must fail no-input checkpoint verification");
        assert!(
            err.contains("plan") || err.contains("checkpoint") || err.contains("invalid"),
            "unexpected: {err}"
        );
        let mut attested = checkpoint.clone();
        let payload_bytes = checkpoint
            .state_payload
            .as_ref()
            .unwrap()
            .payload
            .as_bytes();
        assert_eq!(
            stable_bytes_hash(payload_bytes),
            checkpoint.state_root.content_hash
        );
        attested.causal_cut = Some(velorix_core::standing_program::CausalCutV1 {
            schema_version: velorix_core::standing_program::CAUSAL_CUT_SCHEMA_VERSION_V1,
            direct_source_catalog_epoch: 0,
            direct_source_frontiers: vec![],
            direct_view_cursors: vec![],
            no_input: Some(proof),
        });
        assert_eq!(
            attested.state_payload.as_ref().unwrap().payload.as_bytes(),
            payload_bytes
        );
        assert_eq!(
            stable_bytes_hash(attested.state_payload.as_ref().unwrap().payload.as_bytes()),
            attested.state_root.content_hash
        );
        restore_standing_runtime(attested.clone()).expect("restore correctly attested checkpoint");
        attested
            .causal_cut
            .as_mut()
            .unwrap()
            .no_input
            .as_mut()
            .unwrap()
            .plan_hash
            .push('x');
        assert!(
            restore_standing_runtime(attested).is_err(),
            "proof must match actual plan hash"
        );
        let state = checkpoint.state_payload.as_ref().unwrap();
        velorix_core::arrow_state::ArrowState::from_ipc(state.payload.as_bytes(), usize::MAX)
            .expect("Arrow IPC checkpoint");
        let mut restored =
            restore_standing_runtime(checkpoint.clone()).expect("actual runtime restore");
        let page = ScopedViewId {
            tenant_id: runtime.identity.tenant_id.clone(),
            program_id: runtime.identity.program_id.clone(),
            view_id: "result".into(),
        };
        assert_eq!(
            restored
                .materialized_view_page(page.clone(), SnapshotPageRequest::default())
                .unwrap()
                .batches[0]
                .num_rows(),
            3
        );
        assert!(restored
            .apply_changes_delta_only(1, key, Vec::new())
            .unwrap()
            .output_deltas
            .is_empty());
        restored
            .apply_changes_delta_only(2, EpochIdempotencyKey::new("next").unwrap(), Vec::new())
            .unwrap();
        assert_eq!(
            restored
                .materialized_view_page(page, SnapshotPageRequest::default())
                .unwrap()
                .batches[0]
                .num_rows(),
            3
        );
        untouched
            .apply_changes_delta_only(1, EpochIdempotencyKey::new("fresh").unwrap(), Vec::new())
            .unwrap();
        assert_eq!(untouched.logical_epoch(), 1);

        let source = catalog("forbidden", ["id", "amount"]);
        let before_error = runtime.checkpoint().unwrap();
        assert!(runtime
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("bad").unwrap(),
                vec![input(&source, 0, &[(1, 2, 1)])]
            )
            .is_err());
        assert_eq!(runtime.checkpoint().unwrap(), before_error);

        let mut tampered = checkpoint.clone();
        tampered.identity.sql_hash = stable_bytes_hash(b"other");
        let err = restore_standing_runtime(tampered)
            .err()
            .expect("sql_hash mismatch must fail restore");
        assert!(!err.is_empty());
        let mut tampered = checkpoint.clone();
        tampered.identity.output_schema_hash = stable_bytes_hash(b"other");
        let err = restore_standing_runtime(tampered)
            .err()
            .expect("output_schema_hash mismatch must fail restore");
        assert!(!err.is_empty());
        let mut tampered = checkpoint.clone();
        let state = tampered.state_payload.as_mut().unwrap();
        let mut body: Checkpoint = velorix_core::arrow_state::from_state(&state.payload).unwrap();
        body.logical_plan.view_sql = "VALUES (2)".into();
        state.payload = velorix_core::arrow_state::to_state(&body).unwrap();
        tampered.state_root.content_hash = stable_bytes_hash(state.payload.as_bytes());
        let err = restore_standing_runtime(tampered)
            .err()
            .expect("view_sql mismatch must fail restore");
        assert!(!err.is_empty());
        let mut tampered = checkpoint;
        let state = tampered.state_payload.as_mut().unwrap();
        let mut body: Checkpoint = velorix_core::arrow_state::from_state(&state.payload).unwrap();
        body.initialized = false;
        state.payload = velorix_core::arrow_state::to_state(&body).unwrap();
        tampered.state_root.content_hash = stable_bytes_hash(state.payload.as_bytes());
        let err = restore_standing_runtime(tampered)
            .err()
            .expect("uninitialized constant checkpoint must fail restore");
        assert!(!err.is_empty());
    }

    #[test]
    fn source_bound_checkpoint_cannot_carry_no_input_proof() {
        let source = catalog("measurements", ["id", "amount"]);
        let mut runtime = runtime_with_columns(
            "SELECT amount AS value FROM measurements",
            vec![source],
            vec![velorix_core::view_contract::ColumnSchema {
                name: "value".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            }],
        );
        runtime
            .apply_changes_delta_only(1, EpochIdempotencyKey::new("empty").unwrap(), vec![])
            .unwrap();
        let mut checkpoint = runtime.checkpoint().unwrap();
        assert!(checkpoint.input_frontiers.is_empty());
        restore_standing_runtime(checkpoint.clone())
            .expect("source checkpoint restores before proof forgery");
        let proof = velorix_core::standing_program::NoInputCutV1 {
            tenant_id: checkpoint.identity.tenant_id.clone(),
            program_id: checkpoint.identity.program_id.clone(),
            view_id: checkpoint.identity.view_ids[0].clone(),
            view_generation: 1,
            plan_hash: runtime.logical_plan.plan_hash.clone().unwrap(),
            output_schema_hash: checkpoint.identity.output_schema_hash.clone(),
            checkpoint_content_hash: checkpoint.state_root.content_hash.clone(),
            logical_epoch: checkpoint.logical_epoch,
        };
        checkpoint.causal_cut = Some(velorix_core::standing_program::CausalCutV1 {
            schema_version: velorix_core::standing_program::CAUSAL_CUT_SCHEMA_VERSION_V1,
            direct_source_catalog_epoch: 0,
            direct_source_frontiers: vec![],
            direct_view_cursors: vec![],
            no_input: Some(proof),
        });
        let err = restore_standing_runtime(checkpoint)
            .err()
            .expect("source-bound checkpoint with no_input proof must fail restore");
        assert!(!err.is_empty());
    }

    #[test]
    fn constant_predicates_preserve_empty_initialization_across_restore() {
        for (sql, expected) in [
            ("SELECT 1 AS n WHERE true", 1),
            ("SELECT 1 AS n WHERE false", 0),
            ("SELECT 1 AS n WHERE TRY_CAST('bad' AS BOOLEAN)", 0),
        ] {
            let columns = velorix_core::view_plan::validate_supported_constant_sql(sql)
                .unwrap()
                .output_columns;
            let mut runtime = runtime_with_columns(sql, Vec::new(), columns);
            assert!(runtime.materialized_delta().records().is_empty());
            runtime
                .apply_changes_delta_only(1, EpochIdempotencyKey::new("first").unwrap(), Vec::new())
                .unwrap();
            assert!(runtime.initialized);
            assert_eq!(runtime.materialized_delta().records().len(), expected);
            let mut restored = SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
            assert!(restored.initialized);
            restored
                .apply_changes_delta_only(
                    2,
                    EpochIdempotencyKey::new("second").unwrap(),
                    Vec::new(),
                )
                .unwrap();
            assert_eq!(restored.materialized_delta().records().len(), expected);
        }
    }

    #[test]
    fn constant_power_domain_error_does_not_commit_partial_output() {
        for sql in [
            "SELECT pow(0, -0.5)",
            "SELECT 42 AS first_value, power(-0.0, -1.0) AS bad",
        ] {
            let columns = velorix_core::view_plan::validate_supported_constant_sql(sql)
                .unwrap()
                .output_columns;
            let mut runtime = runtime_with_columns(sql, Vec::new(), columns);
            let before = runtime.checkpoint().unwrap();
            assert!(
                matches!(
                    runtime.apply_changes(
                        1,
                        EpochIdempotencyKey::new("power").unwrap(),
                        Vec::new()
                    ),
                    Err(StandingProgramRuntimeError::ZeroToNegativePower)
                ),
                "{sql}"
            );
            assert!(!runtime.initialized);
            assert_eq!(runtime.checkpoint().unwrap(), before);
        }
    }

    #[test]
    fn valid_constant_powers_keep_float64_and_null_through_restore() {
        let sql = "SELECT power(2.0, -2.0) AS fraction, pow(0.0, 0.0) AS unit_value, \
                   pow(CAST(NULL AS DOUBLE), -1.0) AS missing";
        let columns = velorix_core::view_plan::validate_supported_constant_sql(sql)
            .unwrap()
            .output_columns;
        let mut runtime = runtime_with_columns(sql, Vec::new(), columns);
        let commit = runtime
            .apply_changes(1, EpochIdempotencyKey::new("power").unwrap(), Vec::new())
            .unwrap();
        let restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
        let view = ScopedViewId {
            tenant_id: runtime.identity.tenant_id.clone(),
            program_id: runtime.identity.program_id.clone(),
            view_id: "result".into(),
        };
        let page = restored
            .materialized_view_page(view, SnapshotPageRequest::default())
            .unwrap();
        for batch in [&commit.output_batches[0].batches[0], &page.batches[0]] {
            assert_eq!((batch.num_rows(), batch.num_columns()), (1, 3));
            for (index, expected) in [Some(0.25), Some(1.0), None].into_iter().enumerate() {
                let array = batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<arrow::array::Float64Array>()
                    .unwrap();
                assert_eq!((!array.is_null(0)).then(|| array.value(0)), expected);
            }
        }
    }

    #[test]
    fn constant_evaluation_failure_is_atomic() {
        let sql = "SELECT 9223372036854775807 + 1 AS n";
        let columns = velorix_core::view_plan::validate_supported_constant_sql(sql)
            .unwrap()
            .output_columns;
        let mut runtime = runtime_with_columns(sql, Vec::new(), columns);
        let before = runtime.checkpoint().unwrap();
        assert!(runtime
            .apply_changes_delta_only(1, EpochIdempotencyKey::new("overflow").unwrap(), Vec::new())
            .is_err());
        assert!(!runtime.initialized);
        assert_eq!(runtime.checkpoint().unwrap(), before);
    }

    #[test]
    fn borrowed_checkpoint_matches_owned_bytes_hash_and_restore() {
        let left = catalog("alpha", ["id", "amount"]);
        let right = catalog("beta", ["code", "reading"]);
        let mut runtime = runtime(
            "SELECT a.amount AS value FROM alpha a UNION ALL SELECT b.reading AS other FROM beta b",
            vec![left.clone(), right.clone()],
        );
        for epoch in 0..=2 {
            if epoch > 0 {
                let weight = if epoch == 1 { 2 } else { -2 };
                runtime
                    .apply_changes_delta_only(
                        epoch,
                        EpochIdempotencyKey::new(format!("borrowed-{epoch}")).unwrap(),
                        vec![
                            input(&left, (epoch - 1) * 2, &[(9, 7, weight), (-2, 3, weight)]),
                            input(&right, epoch - 1, &[(4, 7, weight)]),
                        ],
                    )
                    .unwrap();
            }
            let owned = Checkpoint {
                schema_version: 1,
                runtime_kind: RUNTIME_KIND.into(),
                initialized: runtime.initialized,
                catalogs: runtime.catalogs.clone(),
                input_schemas: runtime.input_schemas.clone(),
                output_schema: runtime.output_schema.clone(),
                logical_plan: runtime.logical_plan.clone(),
                epochs: runtime.epochs.clone(),
                sources: runtime
                    .sources
                    .iter()
                    .map(|bag| DeltaBatch::from_records(bag.values().cloned()))
                    .collect(),
                output: runtime.materialized_delta(),
            };
            let expected = runtime.limits.checkpoint_arrow(&owned).unwrap();
            // Restore's moved keys must match the old re-encoding path,
            // including duplicate UNION output and canonical row order.
            for (index, source) in owned.sources.iter().enumerate() {
                let projected = runtime
                    .project_bag(index, source.records(), &mut 0, &mut 0)
                    .unwrap();
                let reencoded: Bag = projected
                    .values()
                    .map(|row| {
                        (
                            encode_kv_ordered(row.key.as_json(), row.value.as_json()),
                            row.clone(),
                        )
                    })
                    .collect();
                assert_eq!(projected, reencoded);
                assert_eq!(
                    serde_json::to_vec(&DeltaBatch::from_records(projected.into_values())).unwrap(),
                    serde_json::to_vec(&DeltaBatch::from_records(reencoded.into_values())).unwrap(),
                );
            }
            let checkpoint = runtime.checkpoint().unwrap();
            assert_eq!(checkpoint.state_payload.as_ref().unwrap().payload, expected);
            assert_eq!(
                checkpoint.state_root.content_hash,
                stable_bytes_hash(expected.as_bytes())
            );
            let restored = SetOpsRuntime::restore(checkpoint.clone()).unwrap();
            assert_eq!(restored.sources, runtime.sources);
            assert_eq!(restored.output, runtime.output);
            assert_eq!(restored.checkpoint().unwrap(), checkpoint);
            let cloned_output = restored.materialized_delta();
            let consumed_output = restored.into_materialized_delta();
            assert_eq!(consumed_output, cloned_output);
            let cloned_bytes = serde_json::to_vec(&cloned_output).unwrap();
            let consumed_bytes = serde_json::to_vec(&consumed_output).unwrap();
            assert_eq!(consumed_bytes, cloned_bytes);
            assert_eq!(
                stable_bytes_hash(&consumed_bytes),
                stable_bytes_hash(&cloned_bytes)
            );
            assert_eq!(
                bag_checkpoint_published_output(&checkpoint).unwrap(),
                Some(consumed_output),
            );
            let original_limits = runtime.limits;
            runtime.limits.max_checkpoint_bytes = expected.len();
            assert_eq!(runtime.checkpoint().unwrap(), checkpoint);
            runtime.limits.max_checkpoint_bytes -= 1;
            let err = runtime
                .checkpoint()
                .expect_err("reduced checkpoint byte budget must fail");
            assert!(
                matches!(
                    err,
                    StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                        | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. }
                ),
                "unexpected error: {err}"
            );
            runtime.limits = original_limits;
        }
    }

    #[test]
    fn independent_limits_reject_before_commit_and_on_restore() {
        let source = catalog("ranges", ["lo", "hi"]);
        let baseline = runtime(
            "SELECT g.value AS value FROM ranges r CROSS JOIN LATERAL generate_series(r.lo, r.hi, 1) AS g(value)",
            vec![source.clone()],
        );
        let initial = baseline.checkpoint().unwrap();
        let defaults = RuntimeResourceLimits::default();
        for limits in [
            RuntimeResourceLimits {
                max_checkpoint_bytes: initial.state_payload.as_ref().unwrap().payload.len(),
                ..defaults
            },
            RuntimeResourceLimits {
                max_expansion_bytes: 1,
                ..defaults
            },
            RuntimeResourceLimits {
                max_expansion_rows: 1,
                ..defaults
            },
            RuntimeResourceLimits {
                max_snapshot_bytes: 1,
                ..defaults
            },
        ] {
            let mut runtime = SetOpsRuntime::restore_with_limits(initial.clone(), limits).unwrap();
            assert!(runtime
                .apply_changes(
                    1,
                    EpochIdempotencyKey::new("retry").unwrap(),
                    vec![input(&source, 0, &[(1, 2, 1)])]
                )
                .is_err());
            assert_eq!(
                runtime.checkpoint().unwrap().state_root.content_hash,
                initial.state_root.content_hash
            );
        }
        let mut populated = baseline;
        populated
            .apply_changes_delta_only(
                1,
                EpochIdempotencyKey::new("first").unwrap(),
                vec![input(&source, 0, &[(1, 2, 1)])],
            )
            .unwrap();
        let checkpoint = populated.checkpoint().unwrap();
        let lower = RuntimeResourceLimits {
            max_checkpoint_bytes: checkpoint.state_payload.as_ref().unwrap().payload.len() - 1,
            ..defaults
        };
        let err = restore_standing_runtime_with_limits(checkpoint.clone(), lower)
            .err()
            .expect("lower byte limit must fail restore");
        assert!(!err.is_empty());
        let lower = RuntimeResourceLimits {
            max_expansion_rows: 1,
            ..defaults
        };
        let err = SetOpsRuntime::restore_with_limits(checkpoint, lower)
            .err()
            .expect("lower expansion row limit must fail restore");
        assert!(
            matches!(
                err,
                StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                    | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. }
            ),
            "unexpected error: {err}"
        );
        let view = ScopedViewId {
            tenant_id: populated.identity.tenant_id.clone(),
            program_id: populated.identity.program_id.clone(),
            view_id: populated.identity.view_ids[0].clone(),
        };
        populated.limits.max_snapshot_bytes =
            resource_limits::row_width(&populated.materialized_delta().records()[0]).unwrap();
        assert!(populated
            .materialized_view_page(view.clone(), SnapshotPageRequest::default())
            .is_err());
        assert!(populated
            .materialized_view_page(
                view,
                SnapshotPageRequest {
                    max_rows: Some(1),
                    ..SnapshotPageRequest::default()
                }
            )
            .is_ok());
    }

    #[test]
    fn removed_specialized_checkpoints_fail_without_generic_fallback() {
        let runtime = runtime(
            "SELECT g.value AS value FROM ranges r CROSS JOIN LATERAL generate_series(r.lo, r.hi, 1) AS g(value)",
            vec![catalog("ranges", ["lo", "hi"])],
        );
        for kind in [
            "native_projection_v1",
            "native_windowed_fact_v1",
            "native_rollup_v1",
            "native_native_rollup_v1",
        ] {
            let mut checkpoint = runtime.checkpoint().unwrap();
            let state = checkpoint.state_payload.as_mut().unwrap();
            let mut payload: Value = velorix_core::arrow_state::from_state(&state.payload).unwrap();
            payload["runtime_kind"] = Value::from(kind);
            state.payload = velorix_core::arrow_state::to_state(&payload).unwrap();
            checkpoint.state_root.content_hash = stable_bytes_hash(state.payload.as_bytes());
            let error = restore_standing_runtime(checkpoint.clone()).err().unwrap();
            assert!(error.contains("unsupported legacy specialized runtime checkpoint"));
            assert!(bag_checkpoint_published_output(&checkpoint)
                .unwrap_err()
                .to_string()
                .contains("rebuild derived data"));
            let view = ScopedViewId {
                tenant_id: runtime.identity.tenant_id.clone(),
                program_id: runtime.identity.program_id.clone(),
                view_id: runtime.identity.view_ids[0].clone(),
            };
            assert!(materialized_delta_to_page_with_checkpoint(
                &runtime.output_schema,
                &runtime.materialized_delta(),
                view,
                0,
                SnapshotPageRequest::default(),
                None,
                &checkpoint
            )
            .unwrap_err()
            .to_string()
            .contains("rebuild derived data"));
        }
    }

    #[test]
    fn typed_map_float_zero_bits_survive_projection_and_restore() {
        for is_f32 in [true, false] {
            let mut source = catalog("measurements", ["id", "amount"]);
            let column = &mut source.relation_schema.columns[1];
            (column.logical_type, column.physical_arrow_type) = if is_f32 {
                (VelorixLogicalTypeV1::Float32, ArrowPhysicalTypeV1::Float32)
            } else {
                (VelorixLogicalTypeV1::Float64, ArrowPhysicalTypeV1::Float64)
            };
            let fingerprint =
                SchemaFingerprintV1::for_relation_schema(&source.relation_schema).unwrap();
            source.schema_fingerprint = fingerprint.clone();
            source.incremental_relation.schema_fingerprint = fingerprint;
            let data_type = if is_f32 {
                arrow::datatypes::DataType::Float32
            } else {
                arrow::datatypes::DataType::Float64
            };
            let values: arrow::array::ArrayRef = if is_f32 {
                Arc::new(arrow::array::Float32Array::from(vec![0.0f32, -0.0]))
            } else {
                Arc::new(arrow::array::Float64Array::from(vec![0.0f64, -0.0]))
            };
            let batch = RecordBatch::try_new(
                Arc::new(arrow::datatypes::Schema::new(vec![
                    arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
                    arrow::datatypes::Field::new("amount", data_type, false),
                    arrow::datatypes::Field::new(
                        "weight",
                        arrow::datatypes::DataType::Int64,
                        false,
                    ),
                ])),
                vec![
                    Arc::new(Int64Array::from(vec![1, 2])),
                    values,
                    Arc::new(Int64Array::from(vec![1, 1])),
                ],
            )
            .unwrap();
            let mut runtime = runtime_with_columns(
                "SELECT amount AS value FROM measurements",
                vec![source.clone()],
                vec![velorix_core::view_contract::ColumnSchema {
                    name: "value".into(),
                    data_type: if is_f32 {
                        SqlDataType::Float32
                    } else {
                        SqlDataType::Float64
                    },
                    nullable: false,
                }],
            );
            let input = RelationInputBatch {
                relation_id: source.relation_schema.relation_id.clone(),
                relation_version: "v1".into(),
                schema_fingerprint: source.schema_fingerprint.to_string(),
                stream_id: "rows".into(),
                partition_id: 0,
                start_offset_inclusive: 0,
                end_offset_exclusive: 2,
                event_time_watermark: None,
                encoding: RelationInputEncodingV1::SourceRelationV1,
                batches: vec![batch],
            };
            let grouped_input = input.clone();
            let commit = runtime
                .apply_changes(1, EpochIdempotencyKey::new("first").unwrap(), vec![input])
                .unwrap();
            let restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
            let page = restored
                .materialized_view_page(
                    ScopedViewId {
                        tenant_id: runtime.identity.tenant_id.clone(),
                        program_id: runtime.identity.program_id.clone(),
                        view_id: "result".into(),
                    },
                    SnapshotPageRequest::default(),
                )
                .unwrap();
            for batch in [&commit.output_batches[0].batches[0], &page.batches[0]] {
                assert_eq!(batch.num_rows(), 2);
                if is_f32 {
                    let values = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow::array::Float32Array>()
                        .unwrap();
                    let mut bits = (0..2)
                        .map(|i| values.value(i).to_bits())
                        .collect::<Vec<_>>();
                    bits.sort_unstable();
                    assert_eq!(bits, vec![0.0f32.to_bits(), (-0.0f32).to_bits()]);
                } else {
                    let values = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow::array::Float64Array>()
                        .unwrap();
                    let mut bits = (0..2)
                        .map(|i| values.value(i).to_bits())
                        .collect::<Vec<_>>();
                    bits.sort_unstable();
                    assert_eq!(bits, vec![0.0f64.to_bits(), (-0.0f64).to_bits()]);
                }
            }
            let mut grouped = runtime_with_columns(
                "SELECT amount AS value FROM measurements GROUP BY amount",
                vec![source.clone()],
                runtime.output_schema.columns.clone(),
            );
            let original = grouped_input.batches[0].clone();
            for (epoch, index) in [(1, 1), (2, 0)] {
                let mut one = grouped_input.clone();
                one.start_offset_inclusive = epoch - 1;
                one.end_offset_exclusive = epoch;
                one.batches = vec![original.slice(index, 1)];
                grouped
                    .apply_changes_delta_only(
                        epoch,
                        EpochIdempotencyKey::new(format!("group-{epoch}")).unwrap(),
                        vec![one],
                    )
                    .unwrap();
            }
            assert_eq!(grouped.materialized_delta().records().len(), 1);
            assert_eq!(
                grouped.materialized_delta().records()[0].value.as_json()["value"]
                    .as_f64()
                    .unwrap()
                    .to_bits(),
                (-0.0f64).to_bits()
            );
            let mut grouped = SetOpsRuntime::restore(grouped.checkpoint().unwrap()).unwrap();
            let mut retract = grouped_input;
            retract.start_offset_inclusive = 2;
            retract.end_offset_exclusive = 3;
            retract.batches = vec![RecordBatch::try_new(
                original.schema(),
                vec![
                    original.column(0).slice(1, 1),
                    original.column(1).slice(1, 1),
                    Arc::new(Int64Array::from(vec![-1])),
                ],
            )
            .unwrap()];
            assert!(grouped
                .apply_changes_delta_only(
                    3,
                    EpochIdempotencyKey::new("retract-group").unwrap(),
                    vec![retract]
                )
                .unwrap()
                .output_deltas[0]
                .delta
                .records()
                .is_empty());
            assert_eq!(grouped.materialized_delta().records().len(), 1);
            let grouped = SetOpsRuntime::restore(grouped.checkpoint().unwrap()).unwrap();
            assert_eq!(
                grouped.materialized_delta().records()[0].value.as_json()["value"]
                    .as_f64()
                    .unwrap()
                    .to_bits(),
                (-0.0f64).to_bits()
            );
        }
    }

    #[test]
    fn grouped_restore_accepts_many_independently_bounded_epochs() {
        let source = catalog("measurements", ["id", "amount"]);
        let mut runtime = runtime_with_columns(
            "SELECT amount AS value FROM measurements GROUP BY amount",
            vec![source.clone()],
            vec![velorix_core::view_contract::ColumnSchema {
                name: "value".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            }],
        );
        for epoch in 1..=32 {
            runtime
                .apply_changes_delta_only(
                    epoch,
                    EpochIdempotencyKey::new(format!("epoch-{epoch}")).unwrap(),
                    vec![input(
                        &source,
                        epoch - 1,
                        &[(epoch as i64, epoch as i64, 1)],
                    )],
                )
                .unwrap();
        }
        let limits = RuntimeResourceLimits {
            max_expansion_rows: 1,
            ..RuntimeResourceLimits::default()
        };
        let restored =
            SetOpsRuntime::restore_with_limits(runtime.checkpoint().unwrap(), limits).unwrap();
        assert_eq!(restored.materialized_delta().records().len(), 32);
        assert_eq!(restored.materialized_delta(), runtime.materialized_delta());
    }

    #[test]
    fn validated_checkpoint_handoff_is_generation_local_and_limit_checked() {
        let source = catalog("measurements", ["id", "amount"]);
        let mut runtime = runtime_with_columns(
            "SELECT amount AS value FROM measurements WHERE amount > 0",
            vec![source.clone()],
            vec![velorix_core::view_contract::ColumnSchema {
                name: "value".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            }],
        );
        // Exercise the exact-checkpoint handoff path (enabled when the checkpoint
        // budget is tight or near capacity).
        runtime.limits.max_checkpoint_bytes = 512 * 1024;
        runtime
            .apply_changes_delta_only(
                1,
                EpochIdempotencyKey::new("one").unwrap(),
                vec![input(&source, 0, &[(1, 10, 1)])],
            )
            .unwrap();
        let mut sibling = runtime.clone();
        let limit = runtime.limits.max_checkpoint_bytes;
        runtime.limits.max_checkpoint_bytes = 1;
        assert!(matches!(
            runtime.checkpoint(),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        assert!(runtime
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("two").unwrap(),
                vec![input(&source, 1, &[(2, 20, 1)])]
            )
            .is_err());
        runtime.limits.max_checkpoint_bytes = limit;
        sibling
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("two").unwrap(),
                vec![input(&source, 1, &[(2, 20, 1)])],
            )
            .unwrap();
        for (generation, expected) in [(runtime, 1), (sibling, 2)] {
            let handoff = generation.validated_checkpoint.as_ref().unwrap();
            assert!(handoff.lock().unwrap().is_some());
            let first = generation.checkpoint().unwrap();
            assert_eq!(first.logical_epoch, expected);
            assert!(handoff.lock().unwrap().is_none());
            assert_eq!(first, generation.checkpoint().unwrap());
            let restored = SetOpsRuntime::restore(first).unwrap();
            assert_eq!(
                restored.materialized_delta(),
                generation.materialized_delta()
            );
        }
    }

    #[test]
    fn ranked_index_matches_full_sort_across_retractions_and_failed_commit() {
        let source = catalog("measurements", ["id", "amount"]);
        let mut runtime = runtime_with_columns(
            "SELECT id, amount FROM measurements ORDER BY amount DESC, id ASC LIMIT 7 OFFSET 3",
            vec![source.clone()],
            ["id", "amount"]
                .into_iter()
                .map(|name| velorix_core::view_contract::ColumnSchema {
                    name: name.into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                })
                .collect(),
        );
        let mut all = Vec::new();
        let mut offset = 0;
        for epoch in 1..=24 {
            let id = epoch as i64;
            let amount = id % 5 - 2;
            let mut changes = vec![(id, amount, 2)];
            all.extend([(amount, id); 2]);
            if id > 5 {
                let old = id - 5;
                changes.push((old, amount, -2));
                all.retain(|&(_, key)| key != old);
            }
            let key = EpochIdempotencyKey::new(format!("rank-{epoch}")).unwrap();
            if epoch == 10 {
                let before = runtime.clone();
                let limits = runtime.limits;
                runtime.limits.max_checkpoint_bytes = 1;
                assert!(runtime
                    .apply_changes_delta_only(
                        epoch,
                        key.clone(),
                        vec![input(&source, offset, &changes)]
                    )
                    .is_err());
                runtime.limits = limits;
                assert!(Arc::ptr_eq(
                    &runtime.rank_candidates,
                    &before.rank_candidates
                ));
                assert_eq!(runtime.rank_bytes, before.rank_bytes);
                assert_eq!(runtime.materialized_delta(), before.materialized_delta());
            }
            runtime
                .apply_changes_delta_only(epoch, key, vec![input(&source, offset, &changes)])
                .unwrap();
            offset += changes.len() as u64;
            all.sort_by_key(|&(score, k)| (std::cmp::Reverse(score), k));
            let expected = all.iter().skip(3).take(7).copied().collect::<Vec<_>>();
            if epoch % 4 == 0 {
                let rebuilt = SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
                assert_eq!(rebuilt.rank_candidates, runtime.rank_candidates);
                assert_eq!(rebuilt.rank_bytes, runtime.rank_bytes);
                runtime = rebuilt;
            }
            let batch = runtime.batch(&runtime.materialized_delta()).unwrap();
            let column = |i| {
                batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
            };
            let actual = (0..batch.num_rows())
                .map(|i| (column(1).value(i), column(0).value(i)))
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "epoch {epoch}");
        }
    }

    #[test]
    fn ordered_map_decodes_dictionary_keys_and_top_k_payloads_across_restore() {
        use arrow::array::{AsArray, DictionaryArray, Int32Array, StringArray};
        use arrow::datatypes::{Int32Type, Int64Type};
        use velorix_core::view_plan::validate_supported_typed_map_sql;

        let mut source = catalog("items", ["id", "label"]);
        source.relation_schema.primary_key_column_ids.clear();
        source.relation_schema.columns[0].semantic_role = RelationSemanticRoleV1::Value;
        let label = &mut source.relation_schema.columns[1];
        label.logical_type = VelorixLogicalTypeV1::Utf8;
        label.physical_arrow_type = ArrowPhysicalTypeV1::DictionaryUtf8 {
            key_type: DictionaryKeyTypeV1::Int32,
            ordered: false,
        };
        label.nullable = true;
        let fingerprint =
            SchemaFingerprintV1::for_relation_schema(&source.relation_schema).unwrap();
        source.schema_fingerprint = fingerprint.clone();
        source.incremental_relation.schema_fingerprint = fingerprint;
        let batch = |ids: Vec<i64>, keys: Vec<Option<i32>>, labels: Vec<Option<&str>>| {
            let dictionary = DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(keys),
                Arc::new(StringArray::from(labels)),
            )
            .unwrap();
            RecordBatch::try_new(
                datafusion_schema_from_catalog(&source).unwrap(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(dictionary),
                    Arc::new(Int64Array::from(vec![1, 1, 1])),
                ],
            )
            .unwrap()
        };
        // The two dictionaries disagree on key zero. Both a null key and
        // a non-null key pointing at a null value must yield SQL NULL.
        let changes = RelationInputBatch {
            relation_id: "items".into(),
            relation_version: "v1".into(),
            schema_fingerprint: source.schema_fingerprint.to_string(),
            stream_id: "rows".into(),
            partition_id: 0,
            start_offset_inclusive: 0,
            end_offset_exclusive: 6,
            event_time_watermark: None,
            encoding: RelationInputEncodingV1::SourceRelationV1,
            batches: vec![
                batch(
                    vec![1, 1, 2],
                    vec![Some(0), Some(1), None],
                    vec![Some("z"), Some("a")],
                ),
                batch(
                    vec![1, 3, 4],
                    vec![Some(0), Some(1), Some(2)],
                    vec![Some("a"), Some("z"), None],
                ),
            ],
        };
        for (sql, expected) in [
            (
                "SELECT * FROM items ORDER BY id, label",
                vec![
                    (1, Some("a")),
                    (1, Some("a")),
                    (1, Some("z")),
                    (2, None),
                    (3, Some("z")),
                    (4, None),
                ],
            ),
            (
                "SELECT * FROM items ORDER BY id DESC LIMIT 2",
                vec![(4, None), (3, Some("z"))],
            ),
            (
                "SELECT * FROM items ORDER BY label DESC NULLS LAST, id LIMIT 3",
                vec![(1, Some("z")), (3, Some("z")), (1, Some("a"))],
            ),
        ] {
            let plan = validate_supported_typed_map_sql(sql, &source).unwrap();
            assert_eq!(plan.output_columns[1].data_type, SqlDataType::Utf8);
            assert!(plan.output_columns[1].nullable);
            let mut runtime = runtime_with_columns(sql, vec![source.clone()], plan.output_columns);
            runtime
                .apply_changes_delta_only(
                    1,
                    EpochIdempotencyKey::new("initial").unwrap(),
                    vec![changes.clone()],
                )
                .unwrap();
            let restored = SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
            for state in [&runtime, &restored] {
                let output = state.batch(&state.materialized_delta()).unwrap();
                let ids = output.column(0).as_primitive::<Int64Type>();
                let labels = output.column(1).as_string::<i32>();
                let rows = ids
                    .values()
                    .iter()
                    .copied()
                    .zip(labels.iter())
                    .collect::<Vec<_>>();
                assert_eq!(rows, expected, "{sql}");
            }
        }
    }

    #[test]
    fn ranked_map_slices_weights_and_replaces_rows_after_restore() {
        let source = catalog("measurements", ["id", "amount"]);
        let mut runtime=runtime_with_columns(
            "SELECT amount AS value FROM measurements WHERE amount > 0 ORDER BY value DESC LIMIT 2 OFFSET 1",
            vec![source.clone()],
            vec![velorix_core::view_contract::ColumnSchema{name:"value".into(),data_type:SqlDataType::Int64,nullable:false}],
        );
        let values = |batch: &DeltaBatch| {
            let mut rows: Vec<_> = batch
                .records()
                .iter()
                .map(|r| (r.key.as_json()["value"].as_i64().unwrap(), r.weight))
                .collect();
            rows.sort_unstable();
            rows
        };
        runtime
            .apply_changes_delta_only(
                1,
                EpochIdempotencyKey::new("initial").unwrap(),
                vec![input(&source, 0, &[(1, 10, 1), (2, 20, 2), (3, 30, 1)])],
            )
            .unwrap();
        assert_eq!(values(&runtime.materialized_delta()), [(20, 2)]);
        let mut runtime = SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
        let change = runtime
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("late").unwrap(),
                vec![input(&source, 3, &[(4, 40, 1)])],
            )
            .unwrap();
        assert_eq!(values(&change.output_deltas[0].delta), [(20, -1), (30, 1)]);
        let mut runtime = SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
        assert_eq!(values(&runtime.materialized_delta()), [(20, 1), (30, 1)]);
        runtime
            .apply_changes_delta_only(
                3,
                EpochIdempotencyKey::new("retract").unwrap(),
                vec![input(&source, 4, &[(2, 20, -2)])],
            )
            .unwrap();
        assert_eq!(values(&runtime.materialized_delta()), [(10, 1), (30, 1)]);
    }

    #[test]
    fn typed_map_long_disjunction_survives_ingest_and_checkpoint_restore() {
        use arrow::datatypes::{DataType, Field, Schema};

        let mut source = catalog("samples", ["id", "x"]);
        source.relation_schema.columns[1].nullable = true;
        let fingerprint =
            SchemaFingerprintV1::for_relation_schema(&source.relation_schema).unwrap();
        source.schema_fingerprint = fingerprint.clone();
        source.incremental_relation.schema_fingerprint = fingerprint;
        let ranges = (0..120)
            .map(|i| format!("(x >= {} AND x < {})", 10 * i, 10 * i + 2))
            .collect::<Vec<_>>()
            .join(" OR ");
        let sql = format!(
            "SELECT x FROM (SELECT x FROM samples WHERE {ranges}) q WHERE x >= 10 ORDER BY x"
        );
        let mut runtime = runtime_with_columns(
            &sql,
            vec![source.clone()],
            vec![velorix_core::view_contract::ColumnSchema {
                name: "x".into(),
                data_type: SqlDataType::Int64,
                nullable: true,
            }],
        );
        assert!(matches!(
            &runtime.logical_plan.execution,
            VelorixLogicalViewExecutionV1::TypedMap { .. }
        ));
        let mut batch = input(
            &source,
            0,
            &[(1, 0, 1), (2, 1, 1), (3, 12, 1), (4, 11, 1), (5, 10, 1)],
        );
        let original = &batch.batches[0];
        batch.batches = vec![RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("x", DataType::Int64, true),
                Field::new("weight", DataType::Int64, false),
            ])),
            vec![
                original.column(0).clone(),
                Arc::new(Int64Array::from(vec![
                    None,
                    Some(1),
                    Some(12),
                    Some(11),
                    Some(10),
                ])),
                original.column(2).clone(),
            ],
        )
        .unwrap()];
        runtime
            .apply_changes(1, EpochIdempotencyKey::new("ranges").unwrap(), vec![batch])
            .unwrap();
        let restored = SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
        for instance in [&runtime, &restored] {
            let page = instance
                .materialized_view_page(
                    ScopedViewId {
                        tenant_id: instance.identity.tenant_id.clone(),
                        program_id: instance.identity.program_id.clone(),
                        view_id: instance.identity.view_ids[0].clone(),
                    },
                    SnapshotPageRequest::default(),
                )
                .unwrap();
            assert!(page.next_page_token.is_none());
            let x = page.batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(x.iter().collect::<Vec<_>>(), [Some(10), Some(11)]);
        }
    }

    #[test]
    fn typed_map_keyless_projection_preserves_bags_and_filtered_source_state() {
        let source = catalog("measurements", ["id", "amount"]);
        let mut runtime = runtime_with_columns(
            "SELECT m.amount AS value FROM measurements m WHERE m.amount > 10",
            vec![source.clone()],
            vec![velorix_core::view_contract::ColumnSchema {
                name: "value".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            }],
        );
        assert!(matches!(
            runtime.logical_plan.execution,
            VelorixLogicalViewExecutionV1::TypedMap { .. }
        ));
        runtime
            .apply_changes_delta_only(
                1,
                EpochIdempotencyKey::new("first").unwrap(),
                vec![input(&source, 0, &[(1, 20, 2), (2, 20, 1), (3, 5, 1)])],
            )
            .unwrap();
        assert_eq!(runtime.materialized_delta().records().len(), 1);
        assert_eq!(runtime.materialized_delta().records()[0].weight, 3);
        let mut runtime = SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
        assert!(runtime
            .apply_changes_delta_only(1, EpochIdempotencyKey::new("first").unwrap(), Vec::new())
            .unwrap()
            .output_deltas
            .is_empty());
        let before = runtime.checkpoint().unwrap().state_root.content_hash;
        assert!(runtime
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("filtered-underflow").unwrap(),
                vec![input(&source, 3, &[(3, 5, -2)])]
            )
            .is_err());
        assert_eq!(
            runtime.checkpoint().unwrap().state_root.content_hash,
            before
        );
        runtime
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("retract").unwrap(),
                vec![input(&source, 3, &[(1, 20, -1), (3, 5, -1)])],
            )
            .unwrap();
        assert_eq!(runtime.materialized_delta().records()[0].weight, 2);
        let restored = SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
        assert_eq!(restored.materialized_delta(), runtime.materialized_delta());
    }

    #[test]
    fn typed_projection_accepts_only_true_and_skips_filtered_expressions() {
        let column = |id: &str, result_type| TypedExprProgramV1 {
            encoding_version: velorix_core::view_plan::TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1,
            root: TypedExprNodeV1 {
                result_type,
                nullable: true,
                kind: TypedExprKindV1::Column {
                    column_id: id.into(),
                },
            },
        };
        let projection = vec![column("value", RuntimeScalarTypeV1::Int64)];
        let predicate = column("keep", RuntimeScalarTypeV1::Boolean);
        let columns = vec![velorix_core::view_contract::ColumnSchema {
            name: "mapped".into(),
            data_type: SqlDataType::Int64,
            nullable: true,
        }];
        for value in [
            RuntimeScalarValue::Boolean(false),
            RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean),
        ] {
            assert!(
                typed_projection(&projection, &columns, Some(&predicate), &|id| {
                    assert_eq!(id, "keep");
                    Some(value.clone())
                })
                .unwrap()
                .is_none()
            );
        }
        let projected = typed_projection(&projection, &columns, Some(&predicate), &|id| match id {
            "keep" => Some(RuntimeScalarValue::Boolean(true)),
            "value" => Some(RuntimeScalarValue::Int64(42)),
            _ => None,
        })
        .unwrap()
        .unwrap();
        assert_eq!(projected.get("mapped"), Some(&Value::from(42)));
        assert!(
            typed_projection(&projection, &columns, Some(&predicate), &|_| Some(
                RuntimeScalarValue::Int64(1)
            ))
            .is_err()
        );
    }

    #[test]
    fn output_binding_and_invalid_watermark_fail_before_mutation() {
        let source = catalog("ranges", ["lo", "hi"]);
        let mut runtime = runtime(
            "SELECT g.value AS value FROM ranges r CROSS JOIN LATERAL generate_series(r.lo, r.hi, 1) AS g(value)",
            vec![source.clone()],
        );
        let mut wrong_output = runtime.output_schema.clone();
        wrong_output.relation_version = "v2".into();
        assert!(SetOpsRuntime::new(
            runtime.identity.clone(),
            runtime.catalogs.clone(),
            runtime.input_schemas.clone(),
            wrong_output,
            runtime.logical_plan.clone()
        )
        .is_err());
        let mut wrong_identity = runtime.identity.clone();
        wrong_identity.view_ids = vec!["other".into()];
        assert!(SetOpsRuntime::new(
            wrong_identity,
            runtime.catalogs.clone(),
            runtime.input_schemas.clone(),
            runtime.output_schema.clone(),
            runtime.logical_plan.clone()
        )
        .is_err());
        let before = runtime.checkpoint().unwrap().state_root.content_hash;
        let mut invalid = input(&source, 0, &[(1, 2, 1)]);
        invalid.event_time_watermark =
            Some(velorix_core::standing_program::InputEventTimeWatermark {
                stream_id: "rows".into(),
                partition_id: 0,
                event_time_column_id: "lo".into(),
                max_observed_event_time_ns: 10,
                watermark_ns: 5,
            });
        assert!(runtime
            .apply_changes_delta_only(1, EpochIdempotencyKey::new("retry").unwrap(), vec![invalid])
            .is_err());
        assert_eq!(
            runtime.checkpoint().unwrap().state_root.content_hash,
            before
        );
        runtime
            .apply_changes_delta_only(
                1,
                EpochIdempotencyKey::new("retry").unwrap(),
                vec![input(&source, 0, &[(1, 2, 1)])],
            )
            .unwrap();
        SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
    }

    #[test]
    fn union_distinct_null_duplicates_restore_and_retract() {
        let mut source = catalog("alpha", ["id", "amount"]);
        source.relation_schema.columns[1].nullable = true;
        let fingerprint =
            SchemaFingerprintV1::for_relation_schema(&source.relation_schema).unwrap();
        source.schema_fingerprint = fingerprint.clone();
        source.incremental_relation.schema_fingerprint = fingerprint;
        let mut runtime = runtime(
            "SELECT amount AS value FROM alpha UNION SELECT amount FROM alpha WHERE amount > 0",
            vec![source.clone()],
        );
        let batch = |offset, weight| {
            let mut input = input(&source, offset, &[(1, 0, weight)]);
            let schema = Arc::new(arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
                arrow::datatypes::Field::new("amount", arrow::datatypes::DataType::Int64, true),
                arrow::datatypes::Field::new("weight", arrow::datatypes::DataType::Int64, false),
            ]));
            input.batches = vec![RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(vec![Some(1)])),
                    Arc::new(Int64Array::from(vec![None::<i64>])),
                    Arc::new(Int64Array::from(vec![Some(weight)])),
                ],
            )
            .unwrap()];
            input
        };
        runtime
            .apply_changes_delta_only(
                1,
                EpochIdempotencyKey::new("nulls").unwrap(),
                vec![batch(0, 2)],
            )
            .unwrap();
        assert_eq!(runtime.materialized_delta().records()[0].weight, 1);
        assert!(runtime.materialized_delta().records()[0].key.as_json()["value"].is_null());
        let mut runtime = SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
        runtime
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("one-null").unwrap(),
                vec![batch(1, -1)],
            )
            .unwrap();
        assert_eq!(runtime.materialized_delta().records()[0].weight, 1);
        runtime
            .apply_changes_delta_only(
                3,
                EpochIdempotencyKey::new("no-nulls").unwrap(),
                vec![batch(2, -1)],
            )
            .unwrap();
        assert!(runtime.materialized_delta().records().is_empty());
    }

    #[test]
    fn union_distinct_two_copies_survive_partial_retraction_and_replace() {
        let source = catalog("alpha", ["id", "amount"]);
        let mut runtime = runtime(
            "SELECT amount AS value FROM alpha WHERE amount > 0 UNION DISTINCT SELECT amount FROM alpha WHERE amount >= 10",
            vec![source.clone()],
        );
        let error = create_common_dag_reference_standing_runtime_with_logical_plan_and_catalogs(
            &runtime.identity,
            &runtime.catalogs,
            runtime.logical_plan.clone(),
            &runtime.input_schemas,
            std::slice::from_ref(&runtime.output_schema),
        )
        .err()
        .unwrap();
        assert!(error.contains("supports admitted two-input joins only"));
        let first = runtime
            .apply_changes_delta_only(
                1,
                EpochIdempotencyKey::new("two").unwrap(),
                vec![input(&source, 0, &[(1, 7, 2)])],
            )
            .unwrap();
        assert_eq!(first.output_deltas[0].delta.records()[0].weight, 1);
        assert_eq!(runtime.distinct_counts.values().next().unwrap().weight, 2);
        let partial = runtime
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("one").unwrap(),
                vec![input(&source, 1, &[(1, 7, -1)])],
            )
            .unwrap();
        assert!(partial.output_deltas[0].delta.records().is_empty());
        assert_eq!(runtime.materialized_delta().records()[0].weight, 1);
        let mut runtime = SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
        let before = runtime.checkpoint().unwrap().state_root.content_hash;
        assert!(runtime
            .apply_changes_delta_only(
                3,
                EpochIdempotencyKey::new("underflow").unwrap(),
                vec![input(&source, 2, &[(1, 7, -2)])],
            )
            .is_err());
        assert_eq!(
            runtime.checkpoint().unwrap().state_root.content_hash,
            before
        );
        let replacement = runtime
            .apply_changes_delta_only(
                3,
                EpochIdempotencyKey::new("replace").unwrap(),
                vec![input(&source, 2, &[(1, 7, -1), (1, 8, 1)])],
            )
            .unwrap();
        let mut weights = replacement.output_deltas[0]
            .delta
            .records()
            .iter()
            .map(|row| row.weight)
            .collect::<Vec<_>>();
        weights.sort_unstable();
        assert_eq!(weights, [-1, 1]);
        assert_eq!(runtime.materialized_delta().records().len(), 1);
        assert_eq!(runtime.materialized_delta().records()[0].weight, 1);
        let last = runtime
            .apply_changes_delta_only(
                4,
                EpochIdempotencyKey::new("last").unwrap(),
                vec![input(&source, 4, &[(1, 8, -1)])],
            )
            .unwrap();
        assert_eq!(last.output_deltas[0].delta.records()[0].weight, -1);
        assert!(runtime.materialized_delta().records().is_empty());
    }

    #[test]
    fn union_distinct_keeps_counts_across_retractions_retry_and_restore() {
        let left = catalog("alpha", ["id", "amount"]);
        let right = catalog("beta", ["code", "reading"]);
        let mut runtime = runtime(
            "SELECT a.amount AS value FROM alpha a WHERE a.amount > 0 UNION SELECT b.reading FROM beta b UNION DISTINCT SELECT a.amount FROM alpha a WHERE a.amount >= 10",
            vec![left.clone(), right.clone()],
        );
        assert!(runtime.materialized_delta().records().is_empty());
        runtime
            .apply_changes_delta_only(
                1,
                EpochIdempotencyKey::new("first").unwrap(),
                vec![
                    input(&left, 0, &[(1, 10, 2), (2, -1, 1)]),
                    input(&right, 0, &[(3, 10, 1)]),
                ],
            )
            .unwrap();
        assert_eq!(runtime.materialized_delta().records()[0].weight, 1);
        assert_eq!(runtime.distinct_counts.values().next().unwrap().weight, 5);
        let mut runtime = SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
        assert!(runtime
            .apply_changes_delta_only(1, EpochIdempotencyKey::new("first").unwrap(), Vec::new())
            .unwrap()
            .output_deltas
            .is_empty());
        runtime
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("partial").unwrap(),
                vec![input(&left, 2, &[(1, 10, -1)])],
            )
            .unwrap();
        assert_eq!(runtime.materialized_delta().records()[0].weight, 1);
        assert_eq!(runtime.distinct_counts.values().next().unwrap().weight, 3);
        let mut runtime = SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
        runtime
            .apply_changes_delta_only(
                3,
                EpochIdempotencyKey::new("last").unwrap(),
                vec![
                    input(&left, 3, &[(1, 10, -1)]),
                    input(&right, 1, &[(3, 10, -1)]),
                ],
            )
            .unwrap();
        assert!(runtime.materialized_delta().records().is_empty());
        assert!(runtime.distinct_counts.is_empty());
        assert!(SetOpsRuntime::restore(runtime.checkpoint().unwrap())
            .unwrap()
            .materialized_delta()
            .records()
            .is_empty());
    }

    #[test]
    fn union_distinct_sql_not_distinct_float_zero_and_uint64_max() {
        let sql = "SELECT amount AS value FROM alpha UNION DISTINCT SELECT amount FROM alpha";
        let make_input = |catalog: &VelorixRelationCatalogV1,
                          offset: u64,
                          ids: Vec<i64>,
                          value_type: arrow::datatypes::DataType,
                          values: arrow::array::ArrayRef,
                          weights: Vec<i64>| {
            let count = ids.len() as u64;
            let batch = RecordBatch::try_new(
                Arc::new(arrow::datatypes::Schema::new(vec![
                    arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
                    arrow::datatypes::Field::new("amount", value_type, false),
                    arrow::datatypes::Field::new(
                        "weight",
                        arrow::datatypes::DataType::Int64,
                        false,
                    ),
                ])),
                vec![
                    Arc::new(arrow::array::Int64Array::from(ids)),
                    values,
                    Arc::new(arrow::array::Int64Array::from(weights)),
                ],
            )
            .unwrap();
            RelationInputBatch {
                relation_id: catalog.relation_schema.relation_id.clone(),
                relation_version: "v1".into(),
                schema_fingerprint: catalog.schema_fingerprint.to_string(),
                stream_id: "rows".into(),
                partition_id: 0,
                start_offset_inclusive: offset,
                end_offset_exclusive: offset + count,
                event_time_watermark: None,
                encoding: RelationInputEncodingV1::SourceRelationV1,
                batches: vec![batch],
            }
        };

        let float_cases = vec![
            (
                VelorixLogicalTypeV1::Float32,
                ArrowPhysicalTypeV1::Float32,
                arrow::datatypes::DataType::Float32,
                Arc::new(arrow::array::Float32Array::from(vec![0.0f32, -0.0]))
                    as arrow::array::ArrayRef,
            ),
            (
                VelorixLogicalTypeV1::Float64,
                ArrowPhysicalTypeV1::Float64,
                arrow::datatypes::DataType::Float64,
                Arc::new(arrow::array::Float64Array::from(vec![0.0f64, -0.0]))
                    as arrow::array::ArrayRef,
            ),
        ];
        for (logical_type, physical_type, arrow_type, values) in float_cases {
            let mut floats = catalog("alpha", ["id", "amount"]);
            floats.relation_schema.columns[1].logical_type = logical_type;
            floats.relation_schema.columns[1].physical_arrow_type = physical_type;
            let fingerprint =
                SchemaFingerprintV1::for_relation_schema(&floats.relation_schema).unwrap();
            floats.schema_fingerprint = fingerprint.clone();
            floats.incremental_relation.schema_fingerprint = fingerprint;
            let mut float_runtime = runtime(sql, vec![floats.clone()]);
            float_runtime
                .apply_changes_delta_only(
                    1,
                    EpochIdempotencyKey::new("signed-zero").unwrap(),
                    vec![make_input(
                        &floats,
                        0,
                        vec![1, 2],
                        arrow_type.clone(),
                        values.clone(),
                        vec![1, 1],
                    )],
                )
                .unwrap();
            assert_eq!(float_runtime.materialized_delta().records().len(), 1);
            let representative = float_runtime.materialized_delta().records()[0]
                .key
                .as_json()["value"]
                .as_f64()
                .unwrap()
                .to_bits();
            assert_eq!(
                float_runtime
                    .distinct_counts
                    .values()
                    .next()
                    .unwrap()
                    .weight,
                4
            );
            let restored = SetOpsRuntime::restore(float_runtime.checkpoint().unwrap()).unwrap();
            assert_eq!(restored.distinct_counts.values().next().unwrap().weight, 4);
            let mut duplicate = float_runtime.checkpoint().unwrap();
            let state = duplicate.state_payload.as_mut().unwrap();
            let mut body: Checkpoint =
                velorix_core::arrow_state::from_state(&state.payload).unwrap();
            let original = &body.output.records()[0];
            let mut key = original.key.as_json().clone();
            let value = key.get_mut("value").unwrap();
            *value = Value::from(if value.as_f64().unwrap().is_sign_negative() {
                0.0
            } else {
                -0.0
            });
            let extra = DeltaRecord::new(DeltaKey::from_json(key), original.value.clone(), 1);
            body.output = body.output.combine(&DeltaBatch::from_records([extra]));
            state.payload = velorix_core::arrow_state::to_state(&body).unwrap();
            duplicate.state_root.content_hash = stable_bytes_hash(state.payload.as_bytes());
            assert!(matches!(
                SetOpsRuntime::restore(duplicate),
                Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                    | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
            ));
            assert_eq!(
                restored.materialized_delta().records()[0].key.as_json()["value"]
                    .as_f64()
                    .unwrap()
                    .to_bits(),
                representative
            );
            let mut restored = restored;
            let first_retraction = restored
                .apply_changes_delta_only(
                    2,
                    EpochIdempotencyKey::new("signed-zero-first-retraction").unwrap(),
                    vec![make_input(
                        &floats,
                        2,
                        vec![1],
                        arrow_type.clone(),
                        values.slice(0, 1),
                        vec![-1],
                    )],
                )
                .unwrap();
            assert!(first_retraction.output_deltas[0].delta.records().is_empty());
            assert_eq!(restored.distinct_counts.values().next().unwrap().weight, 2);
            assert_eq!(restored.materialized_delta().records().len(), 1);
            assert_eq!(
                restored.materialized_delta().records()[0].key.as_json()["value"]
                    .as_f64()
                    .unwrap()
                    .to_bits(),
                representative
            );

            let mut restored = SetOpsRuntime::restore(restored.checkpoint().unwrap()).unwrap();
            let last_retraction = restored
                .apply_changes_delta_only(
                    3,
                    EpochIdempotencyKey::new("signed-zero-last-retraction").unwrap(),
                    vec![make_input(
                        &floats,
                        3,
                        vec![2],
                        arrow_type,
                        values.slice(1, 1),
                        vec![-1],
                    )],
                )
                .unwrap();
            assert_eq!(
                last_retraction.output_deltas[0].delta.records()[0].weight,
                -1
            );
            assert!(restored.distinct_counts.is_empty());
            assert!(restored.materialized_delta().records().is_empty());
        }

        let mut unsigned = catalog("alpha", ["id", "amount"]);
        unsigned.relation_schema.columns[1].logical_type = VelorixLogicalTypeV1::UInt64;
        unsigned.relation_schema.columns[1].physical_arrow_type = ArrowPhysicalTypeV1::UInt64;
        let fingerprint =
            SchemaFingerprintV1::for_relation_schema(&unsigned.relation_schema).unwrap();
        unsigned.schema_fingerprint = fingerprint.clone();
        unsigned.incremental_relation.schema_fingerprint = fingerprint;
        let mut unsigned_runtime = runtime(sql, vec![unsigned.clone()]);
        unsigned_runtime
            .apply_changes_delta_only(
                1,
                EpochIdempotencyKey::new("uint64-max").unwrap(),
                vec![make_input(
                    &unsigned,
                    0,
                    vec![1],
                    arrow::datatypes::DataType::UInt64,
                    Arc::new(arrow::array::UInt64Array::from(vec![u64::MAX])),
                    vec![2],
                )],
            )
            .unwrap();
        assert_eq!(unsigned_runtime.materialized_delta().records().len(), 1);
        assert_eq!(
            unsigned_runtime
                .distinct_counts
                .values()
                .next()
                .unwrap()
                .weight,
            4
        );
        assert_eq!(
            unsigned_runtime.materialized_delta().records()[0]
                .key
                .as_json()["value"]
                .as_u64(),
            Some(u64::MAX)
        );
        let restored = SetOpsRuntime::restore(unsigned_runtime.checkpoint().unwrap()).unwrap();
        assert_eq!(restored.distinct_counts.values().next().unwrap().weight, 4);
    }
    #[test]
    fn union_two_schemas_duplicates_late_retractions_restart_and_rollback() {
        let left = catalog("alpha", ["id", "amount"]);
        let right = catalog("beta", ["code", "reading"]);
        let mut runtime = runtime(
            "SELECT a.amount AS value FROM alpha a UNION ALL SELECT b.reading AS other FROM beta b UNION ALL SELECT a.amount AS again FROM alpha a",
            vec![left.clone(), right.clone()],
        );
        runtime
            .apply_changes_delta_only(
                1,
                EpochIdempotencyKey::new("first").unwrap(),
                vec![
                    input(&left, 0, &[(10, 7, 2)]),
                    input(&right, 0, &[(20, 7, 1)]),
                ],
            )
            .unwrap();
        assert_eq!(runtime.materialized_delta().records()[0].weight, 5);
        let checkpoint = runtime.checkpoint().unwrap();
        let mut restored = SetOpsRuntime::restore(checkpoint.clone()).unwrap();
        assert!(restored
            .apply_changes_delta_only(1, EpochIdempotencyKey::new("first").unwrap(), Vec::new())
            .unwrap()
            .output_deltas
            .is_empty());
        assert!(restored
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("bad").unwrap(),
                vec![input(&right, 1, &[(20, 7, -2)])]
            )
            .is_err());
        assert_eq!(
            restored.checkpoint().unwrap().state_root.content_hash,
            checkpoint.state_root.content_hash
        );
        restored
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("late").unwrap(),
                vec![input(&left, 1, &[(10, 7, -1), (1, 3, 1)])],
            )
            .unwrap();
        assert_eq!(
            restored
                .materialized_delta()
                .records()
                .iter()
                .map(|row| row.weight)
                .sum::<i64>(),
            5
        );
        let restored = SetOpsRuntime::restore(restored.checkpoint().unwrap()).unwrap();
        assert_eq!(
            restored
                .batch(&restored.materialized_delta())
                .unwrap()
                .num_rows(),
            5
        );
    }

    #[test]
    fn series_overlap_retract_restart_and_invalid_epoch_are_atomic() {
        let source = catalog("ranges", ["lo", "hi"]);
        let mut runtime = runtime(
            "SELECT g.value AS value FROM ranges r CROSS JOIN LATERAL generate_series(r.lo, r.hi, 1) AS g(value)",
            vec![source.clone()],
        );
        runtime
            .apply_changes_delta_only(
                1,
                EpochIdempotencyKey::new("first").unwrap(),
                vec![input(&source, 0, &[(1, 3, 1), (2, 3, 1)])],
            )
            .unwrap();
        assert_eq!(
            runtime
                .batch(&runtime.materialized_delta())
                .unwrap()
                .num_rows(),
            5
        );
        let mut runtime = SetOpsRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
        let before = runtime.checkpoint().unwrap().state_root.content_hash;
        assert!(runtime
            .apply_changes_delta_only(
                1,
                EpochIdempotencyKey::new("old").unwrap(),
                vec![input(&source, 2, &[(1, 3, -1)])]
            )
            .is_err());
        assert_eq!(
            runtime.checkpoint().unwrap().state_root.content_hash,
            before
        );
        assert!(runtime
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("large").unwrap(),
                vec![input(&source, 2, &[(0, i64::MAX, 1)])]
            )
            .is_err());
        assert_eq!(
            runtime.checkpoint().unwrap().state_root.content_hash,
            before
        );
        let many_ranges = (0..10)
            .map(|index| (index * 100_000, index * 100_000 + 99_999, 1))
            .collect::<Vec<_>>();
        assert!(runtime
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("epoch-budget").unwrap(),
                vec![input(&source, 2, &many_ranges)]
            )
            .is_err());
        assert_eq!(
            runtime.checkpoint().unwrap().state_root.content_hash,
            before
        );
        runtime
            .apply_changes_delta_only(
                2,
                EpochIdempotencyKey::new("retract").unwrap(),
                vec![input(&source, 2, &[(1, 3, -1)])],
            )
            .unwrap();
        assert_eq!(
            runtime
                .batch(&runtime.materialized_delta())
                .unwrap()
                .num_rows(),
            2
        );
        assert_eq!(
            SetOpsRuntime::restore(runtime.checkpoint().unwrap())
                .unwrap()
                .materialized_delta(),
            runtime.materialized_delta()
        );
    }

    fn row(value: i64, weight: i64) -> DeltaRecord {
        DeltaRecord::new(
            DeltaKey::from_json(Value::from(value)),
            DeltaValue::from_json(Value::Null),
            weight,
        )
    }

    #[test]
    fn signed_bag_consolidates_and_rejects_underflow_without_mutation() {
        let mut bag = Bag::new();
        let initial = DeltaBatch::from_records([row(7, 2)]);
        let updates = prepare_bag(&bag, &initial).unwrap();
        commit_bag(&mut bag, updates);
        assert!(matches!(
            prepare_bag(&bag, &DeltaBatch::from_records([row(7, -3)])),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        assert_eq!(bag.values().next().unwrap().weight, 2);
        let updates =
            prepare_bag(&bag, &DeltaBatch::from_records([row(7, -3), row(7, 1)])).unwrap();
        commit_bag(&mut bag, updates);
        assert!(bag.is_empty());
        assert!(matches!(
            restore_bag(&DeltaBatch::from_records([row(7, 1), row(7, 1)])),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        assert!(matches!(
            restore_bag(&DeltaBatch::from_records([row(7, -1)])),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        let maximum = restore_bag(&DeltaBatch::from_records([row(7, i64::MAX)])).unwrap();
        assert!(matches!(
            prepare_bag(&maximum, &DeltaBatch::from_records([row(7, 1)])),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
    }

    #[test]
    fn replay_survives_serialization_and_evicted_epochs_fail_closed() {
        let mut state = EpochState::default();
        for epoch in 1..=1025 {
            state.logical_epoch = epoch;
            state.applied_epochs.insert(format!("epoch-{epoch}"), epoch);
        }
        retain_recent_applied_epochs(&mut state.applied_epochs);
        let state: EpochState =
            serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
        let recent = EpochIdempotencyKey::new("epoch-1025").unwrap();
        assert!(state.is_replay(1025, &recent).unwrap());
        assert!(matches!(
            state.is_replay(1026, &recent),
            Err(StandingProgramRuntimeError::IdempotencyKeyConflict { .. })
        ));
        let old = EpochIdempotencyKey::new("epoch-1").unwrap();
        assert!(matches!(
            state.is_replay(1, &old),
            Err(StandingProgramRuntimeError::NonMonotonicLogicalEpoch { .. })
        ));
        assert!(!state.is_replay(1026, &old).unwrap());
    }

    #[test]
    fn inclusive_series_checks_bounds_steps_and_budget() {
        use RuntimeScalarValue::{Int64 as I, TimestampNanosecond as T};
        assert_eq!(series_values(I(2), I(6), I(2), 3).unwrap(), [2, 4, 6]);
        assert_eq!(series_values(T(6), T(2), I(-2), 3).unwrap(), [6, 4, 2]);
        assert_eq!(
            series_values(I(i64::MAX), I(i64::MAX), I(1), 1).unwrap(),
            [i64::MAX]
        );
        assert!(matches!(
            series_values(I(i64::MIN), I(i64::MAX), I(1), 10),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        assert!(matches!(
            series_values(I(1), I(2), I(0), 10),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        assert!(matches!(
            series_values(I(1), I(2), I(1), 1),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        assert!(matches!(
            series_values(I(1), T(2), I(1), 10),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        let null_int = RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64);
        let null_time = RuntimeScalarValue::Null(RuntimeScalarTypeV1::TimestampNanosecond);
        for (start, end, step) in [
            (null_int.clone(), I(2), I(1)),
            (I(1), null_int.clone(), I(1)),
            (I(1), I(2), null_int.clone()),
            (null_int.clone(), I(2), I(0)),
            (null_time.clone(), T(2), I(1)),
            (T(1), null_time, I(1)),
            (T(1), T(2), null_int),
        ] {
            assert!(series_values(start, end, step, 0).unwrap().is_empty());
        }
        assert!(matches!(
            series_values(T(1), T(2), I(0), 10),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        assert!(series_values(I(2), I(1), I(1), 0).unwrap().is_empty());
    }
}
