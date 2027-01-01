//! Private integration candidate. The engine owns all row/state/epoch semantics.
use super::native_dag_engine::{ArrowDag, ChangeBatch, EngineState, PreparedEpoch};
use super::output::ListBudget;
use super::*;
use arrow::array::{ArrayRef, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use std::sync::Arc;
use velorix_core::arrow_state::ArrowState;
use velorix_core::view_plan::{
    generic_dag::validate_native_dag_runtime_binding, NATIVE_DAG_STATE_CODEC_V1,
};

pub(super) const RUNTIME_KIND: &str = "native_dag_v1";
const OUTER_CODEC: &str = "velorix-materialized-view-state-v1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    schema_version: u32,
    runtime_kind: String,
    state_codec_id: String,
    identity: StandingProgramIdentity,
    catalogs: Vec<VelorixRelationCatalogV1>,
    input_schemas: Vec<RelationSchema>,
    output_schema: RelationSchema,
    logical_plan: VelorixLogicalViewPlanV1,
    engine: ArrowState,
}

#[derive(Serialize)]
struct StateRef<'a> {
    schema_version: u32,
    runtime_kind: &'a str,
    state_codec_id: &'a str,
    identity: &'a StandingProgramIdentity,
    catalogs: &'a [VelorixRelationCatalogV1],
    input_schemas: &'a [RelationSchema],
    output_schema: &'a RelationSchema,
    logical_plan: &'a VelorixLogicalViewPlanV1,
    engine: &'a ArrowState,
}

// A bounded read of the existing ArrowState binary field, not a new wire format.
struct EncodedEngineBytes(Vec<u8>);
impl<'de> Deserialize<'de> for EncodedEngineBytes {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Bytes;
        impl<'de> serde::de::Visitor<'de> for Bytes {
            type Value = EncodedEngineBytes;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("ArrowState IPC bytes")
            }
            fn visit_bytes<E: serde::de::Error>(self, bytes: &[u8]) -> Result<Self::Value, E> {
                Ok(EncodedEngineBytes(bytes.to_vec()))
            }
            fn visit_byte_buf<E: serde::de::Error>(self, bytes: Vec<u8>) -> Result<Self::Value, E> {
                Ok(EncodedEngineBytes(bytes))
            }
        }
        deserializer.deserialize_byte_buf(Bytes)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PageToken {
    version: u32,
    identity_hash: String,
    plan_hash: String,
    state_hash: String,
    epoch: u64,
    offset: usize,
}

pub(super) struct NativeDagRuntime {
    identity: StandingProgramIdentity,
    catalogs: Vec<VelorixRelationCatalogV1>,
    inputs: Vec<RelationSchema>,
    output: RelationSchema,
    logical: VelorixLogicalViewPlanV1,
    limits: RuntimeResourceLimits,
    engine: ArrowDag,
    state: EngineState,
    committed: std::sync::Mutex<Option<RuntimeCheckpoint>>,
}

fn invalid() -> StandingProgramRuntimeError {
    StandingProgramRuntimeError::InvalidProgramIdentity {
        field: "native_dag_state",
    }
}

fn metadata_hash<T: Serialize + ?Sized>(value: &T) -> Result<String, StandingProgramRuntimeError> {
    Ok(stable_bytes_hash(
        &serde_json::to_vec(value).map_err(|_| invalid())?,
    ))
}

fn values_only(logical: &VelorixLogicalViewPlanV1) -> bool {
    use velorix_core::view_plan::generic_dag::{generic_dag_is_source_free, GenericDagNodeKindV1};
    let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
        return false;
    };
    generic_dag_is_source_free(plan)
        && plan
            .nodes
            .iter()
            .any(|node| matches!(&node.kind, GenericDagNodeKindV1::Values { .. }))
}

impl NativeDagRuntime {
    pub(super) fn verify_no_input_checkpoint(
        checkpoint: &RuntimeCheckpoint,
        generation: u64,
        plan_hash: &str,
    ) -> Result<velorix_core::standing_program::NoInputCutV1, StandingProgramRuntimeError> {
        if checkpoint.causal_cut.is_some() || checkpoint.input_coverage.is_some() {
            return Err(invalid());
        }
        let runtime =
            Self::restore_with_limits(checkpoint.clone(), RuntimeResourceLimits::default())?;
        if runtime.state.logical_epoch() == 0
            || !runtime.catalogs.is_empty()
            || !runtime.inputs.is_empty()
            || !values_only(&runtime.logical)
            || runtime.logical.plan_hash.as_deref() != Some(plan_hash)
        {
            return Err(invalid());
        }
        let [view_id] = checkpoint.identity.view_ids.as_slice() else {
            return Err(invalid());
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
    /// Reads attested output only. Restart still checks source/output consistency.
    pub(super) fn checkpoint_published_output_batches(
        checkpoint: &RuntimeCheckpoint,
        limits: RuntimeResourceLimits,
    ) -> Result<(RelationSchema, Vec<ChangeBatch>), StandingProgramRuntimeError> {
        limits.validate()?;
        checkpoint.validate_identity(&checkpoint.identity)?;
        let payload = &checkpoint
            .state_payload
            .as_ref()
            .ok_or_else(invalid)?
            .payload;
        limits.validate_checkpoint(payload)?;
        macro_rules! field {
            ($name:literal, $ty:ty) => {
                payload
                    .field::<$ty>($name)
                    .map_err(|_| invalid())?
                    .ok_or_else(invalid)?
            };
        }
        if field!("schema_version", u32) != 1
            || field!("runtime_kind", String) != RUNTIME_KIND
            || field!("state_codec_id", String) != NATIVE_DAG_STATE_CODEC_V1
        {
            return Err(invalid());
        }
        let identity = field!("identity", StandingProgramIdentity);
        let catalogs = field!("catalogs", Vec<VelorixRelationCatalogV1>);
        let inputs = field!("input_schemas", Vec<RelationSchema>);
        let output = field!("output_schema", RelationSchema);
        let logical = field!("logical_plan", VelorixLogicalViewPlanV1);
        if identity != checkpoint.identity {
            return Err(invalid());
        }
        Self::validate_bindings(&identity, &catalogs, &inputs, &output, &logical, limits)?;
        if checkpoint.output_frontiers
            != [ViewFrontier {
                view_id: output.relation_id.clone(),
                committed_epoch: checkpoint.logical_epoch,
            }]
        {
            return Err(invalid());
        }
        validate_checkpoint_frontiers_for_schemas(checkpoint, &inputs)?;
        validate_input_event_time_frontiers_for_catalogs(checkpoint, &catalogs)?;
        Self::validate_source_cut(checkpoint, &catalogs, &logical)?;
        let encoded = field!("engine", EncodedEngineBytes);
        let saved_engine =
            ArrowState::from_ipc(&encoded.0, limits.max_checkpoint_bytes).map_err(|_| invalid())?;
        if saved_engine.is_empty() {
            return Err(invalid());
        }
        let expanded = payload
            .len()
            .checked_sub(saved_engine.as_bytes().len())
            .and_then(|bytes| bytes.checked_add(saved_engine.len()))
            .ok_or_else(invalid)?;
        limits.validate_checkpoint_size(expanded)?;
        let engine = ArrowDag::from_attested_logical_plan(&logical, &catalogs, &output, limits)?;
        let changes = engine.checkpoint_output(&saved_engine, checkpoint)?;
        Self::validate_output_for(&output, engine.output_schema(), &changes, true)?;
        Ok((output, changes))
    }

    pub(super) fn checkpoint_published_output(
        checkpoint: &RuntimeCheckpoint,
        limits: RuntimeResourceLimits,
    ) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let (output, changes) = Self::checkpoint_published_output_batches(checkpoint, limits)?;
        Self::delta_for(&output, limits, &changes)
    }

    pub(super) fn output_slice_to_delta(
        output: &RelationSchema,
        batch: &RecordBatch,
        weights: &Int64Array,
        start_row: usize,
        row_count: usize,
    ) -> Result<Vec<DeltaRecord>, StandingProgramRuntimeError> {
        let end_row = start_row.checked_add(row_count).ok_or_else(invalid)?;
        if end_row > batch.num_rows()
            || batch.num_rows() != weights.len()
            || weights.null_count() != 0
        {
            return Err(invalid());
        }
        Self::validate_output_schema(output, batch.schema().as_ref())?;
        Self::validate_output_columns(batch)?;
        let limits = RuntimeResourceLimits::default();
        let mut budget = OutputBudget::new(limits, false);
        let mut records = Vec::new();
        for row in start_row..end_row {
            if weights.value(row) == 0 {
                return Err(invalid());
            }
            records.push(budget.record(output, batch, row, weights.value(row), 1)?);
        }
        Ok(records)
    }

    pub(super) fn live_output_change_batches(
        &self,
    ) -> Result<(RelationSchema, Vec<ChangeBatch>), StandingProgramRuntimeError> {
        let changes = self.engine.live_output_change_batches(&self.state)?;
        self.validate_output(&changes, true)?;
        Ok((self.output.clone(), changes))
    }

    pub(super) fn new_with_limits(
        identity: StandingProgramIdentity,
        catalogs: Vec<VelorixRelationCatalogV1>,
        inputs: Vec<RelationSchema>,
        output: RelationSchema,
        logical: VelorixLogicalViewPlanV1,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        Self::validate_bindings(&identity, &catalogs, &inputs, &output, &logical, limits)?;
        let engine = ArrowDag::from_attested_logical_plan(&logical, &catalogs, &output, limits)?;
        let state = engine.initial_state()?;
        // Initial state is explicit, including the zero row of empty global COUNT.
        // A fresh constructor is never a recovery fallback for missing state.
        let committed = Self::encode_checkpoint(
            &identity,
            &catalogs,
            (&inputs, &output),
            &logical,
            &engine.encode_state(&state)?,
            &state,
            limits,
        )?;
        let runtime = Self {
            identity,
            catalogs,
            inputs,
            output,
            logical,
            limits,
            engine,
            state,
            committed: std::sync::Mutex::new(Some(committed)),
        };
        runtime.validate_output(&runtime.engine.output_bag(&runtime.state)?, true)?;
        Ok(runtime)
    }

    fn validate_bindings(
        identity: &StandingProgramIdentity,
        catalogs: &[VelorixRelationCatalogV1],
        inputs: &[RelationSchema],
        output: &RelationSchema,
        logical: &VelorixLogicalViewPlanV1,
        limits: RuntimeResourceLimits,
    ) -> Result<(), StandingProgramRuntimeError> {
        limits.validate()?;
        identity.validate()?;
        validate_builtin_runtime_identity(identity)?;
        validate_view_sql_hash(identity, &logical.view_sql)?;
        if identity.checkpoint_codec_identity != OUTER_CODEC
            || identity.view_ids.as_slice() != [output.relation_id.clone()]
        {
            return Err(invalid());
        }
        validate_native_dag_runtime_binding(logical, catalogs, output).map_err(|_| invalid())?;
        let implementation = logical
            .execution_implementation
            .as_ref()
            .ok_or_else(invalid)?;
        if implementation.state_codec_id != NATIVE_DAG_STATE_CODEC_V1 {
            return Err(invalid());
        }
        let expected = catalogs
            .iter()
            .map(catalog_input_relation_schema)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| invalid())?;
        if expected != inputs || (catalogs.is_empty() && !values_only(logical)) {
            return Err(invalid());
        }
        let has_published = catalogs.iter().any(|c| {
            matches!(
                c.relation_source,
                velorix_core::relation::VelorixRelationSourceV1::PublishedViewOutput { .. }
            )
        });
        let catalog_hash = if catalogs.len() == 1 {
            catalogs[0].schema_fingerprint.to_string()
        } else {
            metadata_hash(inputs)?
        };
        let valid_catalog_hash = if has_published {
            !identity.input_catalog_hash.trim().is_empty()
        } else {
            identity.input_catalog_hash == catalog_hash
        };
        if !valid_catalog_hash || identity.output_schema_hash != metadata_hash(&[output])? {
            return Err(invalid());
        }
        Ok(())
    }

    fn encode_checkpoint(
        identity: &StandingProgramIdentity,
        catalogs: &[VelorixRelationCatalogV1],
        schemas: (&[RelationSchema], &RelationSchema),
        logical: &VelorixLogicalViewPlanV1,
        engine_state: &ArrowState,
        state: &EngineState,
        limits: RuntimeResourceLimits,
    ) -> Result<RuntimeCheckpoint, StandingProgramRuntimeError> {
        let (inputs, output) = schemas;
        limits.validate_checkpoint(engine_state)?;
        let saved = StateRef {
            schema_version: 1,
            runtime_kind: RUNTIME_KIND,
            state_codec_id: NATIVE_DAG_STATE_CODEC_V1,
            identity,
            catalogs,
            input_schemas: inputs,
            output_schema: output,
            logical_plan: logical,
            engine: engine_state,
        };
        let measured = limits.measure_checkpoint_value(&saved)?;
        let expanded = measured
            .checked_sub(engine_state.as_bytes().len())
            .and_then(|bytes| bytes.checked_add(engine_state.len()))
            .ok_or_else(invalid)?;
        limits.validate_checkpoint_size(expanded)?;
        let payload = limits.checkpoint_arrow(&saved)?;
        let checkpoint = RuntimeCheckpoint {
            identity: identity.clone(),
            logical_epoch: state.logical_epoch(),
            input_frontiers: state.input_frontiers().to_vec(),
            input_event_time_frontiers: state.input_event_time_frontiers().to_vec(),
            output_frontiers: vec![ViewFrontier {
                view_id: output.relation_id.clone(),
                committed_epoch: state.logical_epoch(),
            }],
            checkpoint_codec_identity: identity.checkpoint_codec_identity.clone(),
            state_root: DurableStateRoot {
                object_key: format!(
                    "v1/state/materialized-view-runtime/{}/checkpoint",
                    identity.program_id
                ),
                content_hash: stable_bytes_hash(payload.as_bytes()),
            },
            state_payload: Some(RuntimeCheckpointStatePayload {
                codec_identity: identity.checkpoint_codec_identity.clone(),
                payload,
            }),
            output_manifest_refs: Vec::new(),
            owner_epoch: None,
            input_coverage: None,
            causal_cut: None,
        };
        checkpoint.validate_identity(identity)?;
        validate_checkpoint_frontiers_for_schemas(&checkpoint, inputs)?;
        validate_input_event_time_frontiers_for_catalogs(&checkpoint, catalogs)?;
        Ok(checkpoint)
    }

    pub(super) fn restore_with_limits(
        checkpoint: RuntimeCheckpoint,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        limits.validate()?;
        checkpoint.validate_identity(&checkpoint.identity)?;
        let payload = checkpoint.state_payload.as_ref().ok_or_else(invalid)?;
        limits.validate_checkpoint(&payload.payload)?;
        // Reject unknown headers before decoding the retained engine subtree.
        if payload
            .payload
            .field::<u32>("schema_version")
            .map_err(|_| invalid())?
            != Some(1)
            || payload
                .payload
                .field::<String>("runtime_kind")
                .map_err(|_| invalid())?
                .as_deref()
                != Some(RUNTIME_KIND)
            || payload
                .payload
                .field::<String>("state_codec_id")
                .map_err(|_| invalid())?
                .as_deref()
                != Some(NATIVE_DAG_STATE_CODEC_V1)
        {
            return Err(invalid());
        }
        let encoded = payload
            .payload
            .field::<EncodedEngineBytes>("engine")
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?;
        ArrowState::metadata(&encoded.0, limits.max_checkpoint_bytes).map_err(|_| invalid())?;
        drop(encoded);
        let saved: State = payload
            .payload
            .decode_with_nested_limit(limits.max_checkpoint_bytes)
            .map_err(|_| invalid())?;
        if saved.schema_version != 1
            || saved.runtime_kind != RUNTIME_KIND
            || saved.state_codec_id != NATIVE_DAG_STATE_CODEC_V1
            || saved.identity != checkpoint.identity
            || saved.engine.is_empty()
        {
            return Err(invalid());
        }
        Self::validate_bindings(
            &saved.identity,
            &saved.catalogs,
            &saved.input_schemas,
            &saved.output_schema,
            &saved.logical_plan,
            limits,
        )?;
        let engine = ArrowDag::from_attested_logical_plan(
            &saved.logical_plan,
            &saved.catalogs,
            &saved.output_schema,
            limits,
        )?;
        limits.validate_checkpoint(&saved.engine)?;
        let expanded = payload
            .payload
            .len()
            .checked_sub(saved.engine.as_bytes().len())
            .and_then(|bytes| bytes.checked_add(saved.engine.len()))
            .ok_or_else(invalid)?;
        limits.validate_checkpoint_size(expanded)?;
        let state = engine.restore_state(&saved.engine)?;
        if state.logical_epoch() != checkpoint.logical_epoch
            || state.input_frontiers() != checkpoint.input_frontiers.as_slice()
            || state.input_event_time_frontiers()
                != checkpoint.input_event_time_frontiers.as_slice()
            || checkpoint.output_frontiers
                != [ViewFrontier {
                    view_id: saved.output_schema.relation_id.clone(),
                    committed_epoch: state.logical_epoch(),
                }]
        {
            return Err(invalid());
        }
        validate_checkpoint_frontiers_for_schemas(&checkpoint, &saved.input_schemas)?;
        validate_input_event_time_frontiers_for_catalogs(&checkpoint, &saved.catalogs)?;
        Self::validate_source_cut(&checkpoint, &saved.catalogs, &saved.logical_plan)?;
        let runtime = Self {
            identity: saved.identity,
            catalogs: saved.catalogs,
            inputs: saved.input_schemas,
            output: saved.output_schema,
            logical: saved.logical_plan,
            limits,
            engine,
            state,
            committed: std::sync::Mutex::new(Some(checkpoint)),
        };
        runtime.validate_output(&runtime.engine.output_bag(&runtime.state)?, true)?;
        Ok(runtime)
    }

    fn validate_source_cut(
        checkpoint: &RuntimeCheckpoint,
        catalogs: &[VelorixRelationCatalogV1],
        logical: &VelorixLogicalViewPlanV1,
    ) -> Result<(), StandingProgramRuntimeError> {
        let mut expected_sources = BTreeMap::new();
        let mut expected_views = BTreeMap::new();
        for frontier in &checkpoint.input_frontiers {
            let matching_cat = catalogs.iter().find(|c| {
                c.relation_schema.relation_id == frontier.relation_id
                    && c.relation_schema.relation_version == frontier.relation_version
            });
            match matching_cat.map(|c| &c.relation_source) {
                Some(velorix_core::relation::VelorixRelationSourceV1::PublishedViewOutput {
                    output_stream_id,
                    producer_view_generation,
                    ..
                }) => {
                    if frontier.stream_id != *output_stream_id || frontier.partition_id != 0 {
                        return Err(invalid());
                    }
                    if expected_views
                        .insert(
                            (output_stream_id.as_str(), *producer_view_generation),
                            frontier.committed_offset_exclusive,
                        )
                        .is_some()
                    {
                        return Err(invalid());
                    }
                }
                _ => {
                    let key = (
                        &frontier.relation_id,
                        &frontier.relation_version,
                        &frontier.stream_id,
                        frontier.partition_id,
                    );
                    if expected_sources
                        .insert(key, frontier.committed_offset_exclusive)
                        .is_some()
                    {
                        return Err(invalid());
                    }
                }
            }
        }
        let validate = |relations: &[velorix_core::standing_program::RuntimeCheckpointRelationCoverageV1]| {
            let mut actual = BTreeMap::new();
            for relation in relations {
                if !catalogs.iter().any(|catalog| catalog.relation_schema.relation_id == relation.relation_id && catalog.relation_schema.relation_version == relation.relation_version && catalog.schema_fingerprint.as_str() == relation.schema_fingerprint) { return Err(invalid()); }
                for partition in &relation.partitions {
                    let key = (&relation.relation_id, &relation.relation_version, &partition.stream_id, partition.partition_id);
                    if partition.covered_from_offset_inclusive > partition.processed_offset_exclusive || actual.insert(key, partition.processed_offset_exclusive).is_some() { return Err(invalid()); }
                }
            }
            if actual != expected_sources { return Err(invalid()); }
            Ok(())
        };
        if let Some(coverage) = &checkpoint.input_coverage {
            if logical.plan_hash.as_deref() != Some(coverage.plan_hash.as_str()) {
                return Err(invalid());
            }
            validate(&coverage.relations)?;
        }
        let has_published = catalogs.iter().any(|c| {
            matches!(
                c.relation_source,
                velorix_core::relation::VelorixRelationSourceV1::PublishedViewOutput { .. }
            )
        });
        if let Some(cut) = &checkpoint.causal_cut {
            if let Some(proof) = &cut.no_input {
                if !catalogs.is_empty()
                    || !values_only(logical)
                    || checkpoint.logical_epoch == 0
                    || checkpoint.input_coverage.is_some()
                    || logical.plan_hash.as_deref() != Some(proof.plan_hash.as_str())
                    || !cut.direct_source_frontiers.is_empty()
                    || !cut.direct_view_cursors.is_empty()
                {
                    return Err(invalid());
                }
            } else if !cut.direct_view_cursors.is_empty() && !has_published {
                return Err(invalid());
            }
            validate(&cut.direct_source_frontiers)?;
            for cursor in &cut.direct_view_cursors {
                let key = (cursor.output_stream.as_str(), cursor.producer_generation);
                if let Some(&committed) = expected_views.get(&key) {
                    if cursor.output_epoch > 0 && committed != cursor.output_epoch {
                        return Err(invalid());
                    }
                }
            }
        }
        Ok(())
    }

    fn validate_output(
        &self,
        changes: &[ChangeBatch],
        positive: bool,
    ) -> Result<(), StandingProgramRuntimeError> {
        Self::validate_output_for(&self.output, self.engine.output_schema(), changes, positive)
    }

    fn validate_output_schema(
        output: &RelationSchema,
        planned: &Schema,
    ) -> Result<(), StandingProgramRuntimeError> {
        if planned.fields().len() != output.columns.len() {
            return Err(invalid());
        }
        for (field, expected) in planned.fields().iter().zip(&output.columns) {
            if (expected.data_type == SqlDataType::Null && !expected.nullable)
                || (matches!(expected.data_type, SqlDataType::Array { .. })
                    && output.primary_key.contains(&expected.name))
            {
                return Err(invalid());
            }
            let type_ok = match (&expected.data_type, field.data_type()) {
                (SqlDataType::Timestamp { timezone: None }, DataType::Timestamp(_, None))
                | (SqlDataType::Utf8, DataType::LargeUtf8 | DataType::Utf8View) => true,
                (logical, physical) => physical == &arrow_type(logical)?,
            };
            if field.name() != &expected.name
                || !type_ok
                || field.is_nullable() != expected.nullable
            {
                return Err(invalid());
            }
        }
        Ok(())
    }

    fn validate_output_columns(batch: &RecordBatch) -> Result<(), StandingProgramRuntimeError> {
        // A batch can be constructed with relaxed nested field-name matching.
        // Check the arrays themselves too, including empty/all-null lists.
        for (array, field) in batch.columns().iter().zip(batch.schema().fields()) {
            if array.data_type() != field.data_type()
                || (!field.is_nullable() && array.logical_null_count() != 0)
            {
                return Err(invalid());
            }
        }
        Ok(())
    }

    fn validate_output_for(
        output: &RelationSchema,
        planned: &Schema,
        changes: &[ChangeBatch],
        positive: bool,
    ) -> Result<(), StandingProgramRuntimeError> {
        Self::validate_output_schema(output, planned)?;
        for change in changes {
            if change.rows.num_rows() != change.weights.len()
                || change.weights.null_count() != 0
                || change.rows.schema().fields() != planned.fields()
            {
                return Err(invalid());
            }
            Self::validate_output_columns(&change.rows)?;
            for weight in change.weights.values().iter() {
                if *weight == 0 || (positive && *weight < 0) {
                    return Err(invalid());
                }
            }
        }
        Ok(())
    }

    fn delta(&self, changes: &[ChangeBatch]) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        self.validate_output(changes, false)?;
        Self::delta_for(&self.output, self.limits, changes)
    }

    fn delta_for(
        output: &RelationSchema,
        limits: RuntimeResourceLimits,
        changes: &[ChangeBatch],
    ) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let mut records = Vec::new();
        let mut budget = OutputBudget::new(limits, false);
        for change in changes {
            for row in 0..change.rows.num_rows() {
                records.push(budget.record(
                    output,
                    &change.rows,
                    row,
                    change.weights.value(row),
                    1,
                )?);
            }
        }
        Ok(DeltaBatch::from_records(records))
    }

    pub(super) fn materialized_delta(&self) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        self.delta(&self.engine.output_bag(&self.state)?)
    }

    fn requires_precommit_checkpoint(&self) -> bool {
        self.limits.max_checkpoint_bytes <= 1_048_576
            || self.engine.has_fixed_binary()
            || self.engine.has_struct_input()
    }

    // The inner state may fit while the enclosing catalog, plan and schemas
    // push the expanded checkpoint over budget. Validate both before commit.
    fn precommit_checkpoint(
        &self,
        state: &EngineState,
        prepared: Option<ArrowState>,
    ) -> Result<Option<RuntimeCheckpoint>, StandingProgramRuntimeError> {
        if !self.requires_precommit_checkpoint() {
            return Ok(None);
        }
        let encoded = match prepared {
            Some(encoded) => encoded,
            None => self.engine.encode_state(state)?,
        };
        Self::encode_checkpoint(
            &self.identity,
            &self.catalogs,
            (&self.inputs, &self.output),
            &self.logical,
            &encoded,
            state,
            self.limits,
        )
        .map(Some)
    }

    fn apply(
        &mut self,
        epoch: u64,
        key: EpochIdempotencyKey,
        inputs: Vec<RelationInputBatch>,
        snapshot: bool,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        let result = self.try_apply(epoch, key, inputs, snapshot);
        // Successful candidates have already released read-only buckets.
        // Replay and every failure (including publication) leave the old
        // state installed, with any temporary reads still attached.
        self.state.release_in_mark_reads();
        result
    }

    fn try_apply(
        &mut self,
        epoch: u64,
        key: EpochIdempotencyKey,
        inputs: Vec<RelationInputBatch>,
        snapshot: bool,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        let prepared = self
            .engine
            .prepare_epoch(&self.state, epoch, &key, &inputs)?;
        let (candidate, changes, encoded) = match prepared {
            PreparedEpoch::Replay => {
                let output_batches = if snapshot {
                    self.snapshot(&self.state)?
                } else {
                    Vec::new()
                };
                return Ok(EpochCommit {
                    logical_epoch: epoch,
                    idempotency_key: key,
                    input_frontiers: self.state.input_frontiers().to_vec(),
                    input_event_time_frontiers: self.state.input_event_time_frontiers().to_vec(),
                    output_deltas: Vec::new(),
                    output_batches,
                });
            }
            PreparedEpoch::Candidate(candidate) => candidate.into_precommit_parts(),
        };
        let delta = self.delta(&changes)?;
        let output_batches = if snapshot {
            self.validate_output(&self.engine.output_bag(&candidate)?, true)?;
            self.snapshot(&candidate)?
        } else {
            Vec::new()
        };
        let maybe_checkpoint = self.precommit_checkpoint(&candidate, encoded)?;
        let commit = EpochCommit {
            logical_epoch: candidate.logical_epoch(),
            idempotency_key: key,
            input_frontiers: candidate.input_frontiers().to_vec(),
            input_event_time_frontiers: candidate.input_event_time_frontiers().to_vec(),
            output_deltas: vec![ViewOutputDelta {
                view_id: self.output.relation_id.clone(),
                schema_fingerprint: self.output.schema_fingerprint.clone(),
                delta,
            }],
            output_batches,
        };
        self.state = candidate;
        *self.committed.get_mut().unwrap() = maybe_checkpoint;
        Ok(commit)
    }

    fn snapshot(
        &self,
        state: &EngineState,
    ) -> Result<Vec<ViewOutputBatch>, StandingProgramRuntimeError> {
        let (batches, _) = self.page(state, SnapshotPageRequest::default())?;
        Ok(vec![ViewOutputBatch {
            view_id: self.output.relation_id.clone(),
            schema_fingerprint: self.output.schema_fingerprint.clone(),
            batches,
        }])
    }

    // Sort one row per canonical bag entry, carrying its weight as payload,
    // never as a tie breaker. A page can cut through even a very large weight.
    // Neither the engine's state nor the signed delta/publication paths change.
    fn ordered_prefix(
        &self,
        changes: Vec<ChangeBatch>,
        end: usize,
    ) -> Result<Vec<ChangeBatch>, StandingProgramRuntimeError> {
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &self.logical.execution else {
            return Err(invalid());
        };
        if plan.output_order.is_empty() || changes.is_empty() {
            return Ok(changes);
        }
        let schema = self.engine.output_schema();
        let mut fields = schema.fields().to_vec();
        let width = fields.len();
        fields.push(Arc::new(Field::new(
            "__velorix_weight",
            DataType::Int64,
            false,
        )));
        let weighted_schema = Arc::new(Schema::new(fields));
        // Multi-batch sorting concatenates each distinct key once. Single
        // batches only clone array references. Do not charge repeated keys.
        let mut concat_keys = std::collections::BTreeSet::new();
        if changes.len() > 1 {
            for key in &plan.output_order {
                concat_keys.insert(schema.index_of(&key.column).map_err(|_| invalid())?);
            }
        }
        let mut batches = Vec::with_capacity(changes.len());
        let mut count = 0;
        let mut bytes = 0;
        for change in changes {
            let mut columns = change.rows.columns().to_vec();
            columns.push(Arc::new(change.weights));
            let batch =
                RecordBatch::try_new(weighted_schema.clone(), columns).map_err(|_| invalid())?;
            // Budget physical sort work separately from expanded page copies.
            // Include the canonical tie-break positions and the sort permutation.
            self.limits.charge_expansion(
                &mut bytes,
                &mut count,
                2 * std::mem::size_of::<u32>(),
                batch.num_rows(),
            )?;
            bytes = concat_keys
                .iter()
                .try_fold(bytes, |used, &index| {
                    used.checked_add(batch.column(index).get_array_memory_size())
                })
                .and_then(|used| used.checked_add(batch.get_array_memory_size()))
                .filter(|n| *n <= self.limits.max_expansion_bytes)
                .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "runtime_expansion_bytes",
                })?;
            if bytes > self.limits.max_snapshot_bytes {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "runtime_snapshot_bytes",
                });
            }
            batches.push(batch);
        }
        // Each entry has at least one copy. The first 'end' physical rows
        // therefore cover the page; one more suffices to detect a continuation.
        let prefix = count.min(end.saturating_add(1));
        let sorted =
            velorix_core::view_plan::ordered_output_page(&batches, &plan.output_order, 0..prefix)
                .map_err(|error| StandingProgramRuntimeError::ExternalRuntime {
                reason: format!("DAG output ordering failed: {error}"),
            })?;
        let weights = sorted
            .column(width)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(invalid)?
            .clone();
        let rows = RecordBatch::try_new(schema.clone(), sorted.columns()[..width].to_vec())
            .map_err(|_| invalid())?;
        Ok(vec![ChangeBatch { rows, weights }])
    }

    fn page(
        &self,
        state: &EngineState,
        request: SnapshotPageRequest,
    ) -> Result<(Vec<RecordBatch>, Option<String>), StandingProgramRuntimeError> {
        if request
            .committed_epoch
            .is_some_and(|epoch| epoch != state.logical_epoch())
        {
            return Err(StandingProgramRuntimeError::UnavailableCommittedEpoch {
                requested: request.committed_epoch.unwrap(),
                current: state.logical_epoch(),
            });
        }
        if request.max_rows == Some(0) {
            return Err(invalid());
        }
        let identity_hash = metadata_hash(&self.identity)?;
        let plan_hash = self.logical.plan_hash.as_ref().ok_or_else(invalid)?;
        let mut cached_state_hash: Option<String> = None;
        let mut offset = 0;
        if let Some(token) = &request.page_token {
            if token.len() > 1_024 {
                return Err(invalid());
            }
            let token: PageToken = serde_json::from_str(token).map_err(|_| invalid())?;
            let state_hash = self.committed_checkpoint()?.state_root.content_hash;
            if token.version != 1
                || token.identity_hash != identity_hash
                || &token.plan_hash != plan_hash
                || token.state_hash != state_hash
                || token.epoch != state.logical_epoch()
            {
                return Err(invalid());
            }
            cached_state_hash = Some(state_hash);
            offset = token.offset;
        }
        let end = offset
            .checked_add(request.max_rows.unwrap_or(usize::MAX - offset))
            .ok_or_else(invalid)?;
        let output = self.engine.output_bag(state)?;
        self.validate_output(&output, true)?;
        let output = self.ordered_prefix(output, end)?;
        let mut position = 0usize;
        let mut budget = OutputBudget::new(self.limits, true);
        let mut batches = Vec::new();
        for change in output {
            let mut indices = Vec::new();
            for row in 0..change.rows.num_rows() {
                let count = usize::try_from(change.weights.value(row)).map_err(|_| invalid())?;
                let next = position.checked_add(count).ok_or_else(invalid)?;
                let take_rows = next.min(end).saturating_sub(position.max(offset));
                if take_rows > 0 {
                    budget.record(&self.output, &change.rows, row, 1, take_rows)?;
                    let index = u32::try_from(row).map_err(|_| invalid())?;
                    indices.extend(std::iter::repeat_n(index, take_rows));
                }
                position = next;
            }
            if !indices.is_empty() {
                let indices = UInt32Array::from(indices);
                let arrays = change
                    .rows
                    .columns()
                    .iter()
                    .map(|array| take(array.as_ref(), &indices, None).map_err(|_| invalid()))
                    .collect::<Result<Vec<ArrayRef>, _>>()?;
                batches.push(
                    RecordBatch::try_new(change.rows.schema(), arrays).map_err(|_| invalid())?,
                );
            }
        }
        if offset > position {
            return Err(invalid());
        }
        if batches.is_empty() {
            batches.push(RecordBatch::new_empty(self.engine.output_schema().clone()));
        }
        let next_page_token = if end < position {
            let state_hash = match cached_state_hash {
                Some(h) => h,
                None => self.committed_checkpoint()?.state_root.content_hash,
            };
            Some(
                serde_json::to_string(&PageToken {
                    version: 1,
                    identity_hash,
                    plan_hash: plan_hash.clone(),
                    state_hash,
                    epoch: state.logical_epoch(),
                    offset: end,
                })
                .map_err(|_| invalid())?,
            )
        } else {
            None
        };
        Ok((batches, next_page_token))
    }

    fn committed_checkpoint(&self) -> Result<RuntimeCheckpoint, StandingProgramRuntimeError> {
        let mut guard = self.committed.lock().unwrap();
        if let Some(cp) = guard.as_ref() {
            return Ok(cp.clone());
        }
        let cp = Self::encode_checkpoint(
            &self.identity,
            &self.catalogs,
            (&self.inputs, &self.output),
            &self.logical,
            &self.engine.encode_state(&self.state)?,
            &self.state,
            self.limits,
        )?;
        *guard = Some(cp.clone());
        Ok(cp)
    }

    fn runtime_binding(&self) -> Result<String, StandingProgramRuntimeError> {
        metadata_hash(&(
            &self.identity,
            &self.catalogs,
            &self.inputs,
            &self.output,
            &self.logical,
            "native_dag_cold_v1",
        ))
    }
}

impl StandingProgramRuntime for NativeDagRuntime {
    fn program_identity(&self) -> &StandingProgramIdentity {
        &self.identity
    }
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
    fn input_schemas(&self) -> Vec<RelationSchema> {
        self.inputs.clone()
    }
    fn output_schemas(&self) -> Vec<RelationSchema> {
        vec![self.output.clone()]
    }
    fn logical_epoch(&self) -> LogicalEpoch {
        self.state.logical_epoch()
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
    fn apply_demand_changes_delta_only(
        &mut self,
        epoch: LogicalEpoch,
        key: EpochIdempotencyKey,
        inputs: Vec<RelationInputBatch>,
        mode: velorix_core::standing_program::DemandFrontierMode,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        // P0-9: During DemandFrontierMode::Install, callers may pass an empty
        // input batch solely to commit the final epoch/frontier state cleanly.
        if inputs.is_empty()
            && matches!(
                mode,
                velorix_core::standing_program::DemandFrontierMode::Install { .. }
            )
        {
            self.state.release_in_mark_reads();
            return Ok(EpochCommit {
                logical_epoch: self.state.logical_epoch(),
                idempotency_key: key,
                input_frontiers: self.state.input_frontiers().to_vec(),
                input_event_time_frontiers: self.state.input_event_time_frontiers().to_vec(),
                output_deltas: Vec::new(),
                output_batches: Vec::new(),
            });
        }
        self.apply(epoch, key, inputs, false)
    }
    fn materialized_view_page(
        &self,
        view: ScopedViewId,
        page: SnapshotPageRequest,
    ) -> Result<MaterializedViewPage, StandingProgramRuntimeError> {
        if view.tenant_id != self.identity.tenant_id
            || view.program_id != self.identity.program_id
            || view.view_id != self.output.relation_id
        {
            return Err(StandingProgramRuntimeError::UnknownView {
                view_id: view.view_id,
            });
        }
        let (batches, next_page_token) = self.page(&self.state, page)?;
        Ok(MaterializedViewPage {
            view,
            logical_epoch: self.state.logical_epoch(),
            schema_fingerprint: self.output.schema_fingerprint.clone(),
            batches,
            next_page_token,
        })
    }
    fn checkpoint(&self) -> Result<RuntimeCheckpoint, StandingProgramRuntimeError> {
        self.committed_checkpoint()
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
            logical_epoch: self.state.logical_epoch(),
            input_frontiers: self.state.input_frontiers().to_vec(),
            input_event_time_frontiers: self.state.input_event_time_frontiers().to_vec(),
            output_frontiers: vec![ViewFrontier {
                view_id: self.output.relation_id.clone(),
                committed_epoch: self.state.logical_epoch(),
            }],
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
                output_schema: self.output.clone(),
                live_bag_output: None,
                live_keyed_output: None,
                keyed_plan_json: None,
            },
        ))
    }
    fn event_time_state_requests(
        &self,
        inputs: &[RelationInputBatch],
    ) -> Result<Vec<EventTimeStateRequest>, StandingProgramRuntimeError> {
        self.engine.cold_state_requests(&self.state, inputs)
    }
    fn hydrate_event_time_state(
        &mut self,
        request: &EventTimeStateRequest,
        payload: &ArrowState,
    ) -> Result<(), StandingProgramRuntimeError> {
        let binding = self.runtime_binding().inspect_err(|_| {
            self.state.release_in_mark_reads();
        })?;
        self.engine
            .hydrate_cold_chunk(&binding, &mut self.state, request, payload)
    }
    fn export_event_time_state(
        &self,
    ) -> Result<Vec<EventTimeStateObject>, StandingProgramRuntimeError> {
        let binding = self.runtime_binding()?;
        self.engine.export_cold_chunks(&binding, &self.state)
    }
    fn stage_event_time_state(
        &mut self,
        references: &[EventTimeStateRef],
    ) -> Result<(), StandingProgramRuntimeError> {
        let binding = self.runtime_binding()?;
        let mut next = self.state.clone();
        self.engine
            .stage_cold_chunks(&binding, &mut next, references)?;
        let maybe_checkpoint = self.precommit_checkpoint(&next, None)?;
        self.state = next;
        *self.committed.get_mut().unwrap() = maybe_checkpoint;
        Ok(())
    }
    fn acknowledge_event_time_state(
        &mut self,
        references: &[EventTimeStateRef],
    ) -> Result<(), StandingProgramRuntimeError> {
        self.engine
            .acknowledge_cold_chunks(&mut self.state, references)?;
        // Acknowledgement only evicts hot copies already excluded by staging.
        // Keep the validated checkpoint for the same durable cut.
        if !self.requires_precommit_checkpoint() {
            *self.committed.get_mut().unwrap() = None;
        }
        Ok(())
    }
    fn restore(checkpoint: RuntimeCheckpoint) -> Result<Self, StandingProgramRuntimeError> {
        Self::restore_with_limits(checkpoint, RuntimeResourceLimits::default())
    }
}

fn arrow_type(ty: &SqlDataType) -> Result<DataType, StandingProgramRuntimeError> {
    Ok(match ty {
        SqlDataType::Array { .. } | SqlDataType::Binary { .. } | SqlDataType::Varbinary => {
            super::output::arrow_data_type(ty)?
        }
        SqlDataType::Null => DataType::Null,
        SqlDataType::Bool => DataType::Boolean,
        SqlDataType::Int8 => DataType::Int8,
        SqlDataType::Int16 => DataType::Int16,
        SqlDataType::Int32 => DataType::Int32,
        SqlDataType::Int64 => DataType::Int64,
        SqlDataType::UInt8 => DataType::UInt8,
        SqlDataType::UInt16 => DataType::UInt16,
        SqlDataType::UInt32 => DataType::UInt32,
        SqlDataType::UInt64 => DataType::UInt64,
        SqlDataType::Float32 => DataType::Float32,
        SqlDataType::Float64 => DataType::Float64,
        SqlDataType::Decimal { precision, scale } => {
            DataType::Decimal128(*precision, i8::try_from(*scale).map_err(|_| invalid())?)
        }
        SqlDataType::Utf8 => DataType::Utf8,
        SqlDataType::Date => DataType::Date32,
        _ => return Err(invalid()),
    })
}

struct OutputBudget {
    limits: RuntimeResourceLimits,
    snapshot: bool,
    bytes: usize,
    rows: usize,
}

impl OutputBudget {
    fn new(limits: RuntimeResourceLimits, snapshot: bool) -> Self {
        Self {
            limits,
            snapshot,
            bytes: 0,
            rows: 0,
        }
    }

    // Deltas retain one weighted record. Pages actually expand the selected
    // copies, so bound each copy before allocating even the first nested Vec.
    fn record(
        &mut self,
        schema: &RelationSchema,
        batch: &RecordBatch,
        row: usize,
        weight: i64,
        copies: usize,
    ) -> Result<DeltaRecord, StandingProgramRuntimeError> {
        let (limit, field) =
            if self.snapshot && self.limits.max_snapshot_bytes < self.limits.max_expansion_bytes {
                (self.limits.max_snapshot_bytes, "runtime_snapshot_bytes")
            } else {
                (self.limits.max_expansion_bytes, "runtime_expansion_bytes")
            };
        let remaining = limit
            .saturating_sub(self.bytes)
            .checked_div(copies)
            .ok_or_else(invalid)?;
        let mut budget = ListBudget::new(remaining, field);
        let record = output_record(schema, batch, row, weight, &mut budget)?;
        // The encoded row does not include Arrow's fixed-width slots. The take
        // kernel allocates those for every copy, even if all values are NULL.
        let fixed = super::native_dag_engine::fixed_binary_row_bytes(batch.schema().as_ref())
            .map_err(|_| invalid())?;
        let width = resource_limits::row_width(&record)?
            .checked_add(budget.slot_bytes)
            .and_then(|n| n.checked_add(fixed))
            .ok_or_else(invalid)?;
        self.limits
            .charge_expansion(&mut self.bytes, &mut self.rows, width, copies)?;
        if self.bytes > limit {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity { field });
        }
        Ok(record)
    }
}

// DeltaBatch is the existing StandingProgramRuntime output boundary, not persisted
// engine state. Checkpoint rows and page batches stay Arrow with original payloads.
fn output_record(
    schema: &RelationSchema,
    batch: &RecordBatch,
    row: usize,
    weight: i64,
    budget: &mut ListBudget,
) -> Result<DeltaRecord, StandingProgramRuntimeError> {
    let mut values = Map::new();
    for (column, array) in schema.columns.iter().zip(batch.columns()) {
        values.insert(
            column.name.clone(),
            array_value(array.as_ref(), row, budget)?,
        );
    }
    let key = if schema.primary_key.is_empty() {
        Value::Null
    } else if schema.primary_key.len() == 1 {
        values
            .get(&schema.primary_key[0])
            .cloned()
            .ok_or_else(invalid)?
    } else {
        Value::Object(
            schema
                .primary_key
                .iter()
                .map(|name| Ok((name.clone(), values.get(name).cloned().ok_or_else(invalid)?)))
                .collect::<Result<_, StandingProgramRuntimeError>>()?,
        )
    };
    for name in &schema.primary_key {
        values.remove(name);
    }
    Ok(DeltaRecord {
        key: DeltaKey::from_json(key),
        value: DeltaValue::from_json(Value::Object(values)),
        weight,
    })
}

fn array_value(
    array: &dyn Array,
    row: usize,
    budget: &mut ListBudget,
) -> Result<Value, StandingProgramRuntimeError> {
    use arrow::array::*;
    if array.data_type() == &DataType::Null || array.is_null(row) {
        return Ok(Value::Null);
    }
    macro_rules! integer {
        ($array:ty) => {
            Value::from(
                array
                    .as_any()
                    .downcast_ref::<$array>()
                    .ok_or_else(invalid)?
                    .value(row),
            )
        };
    }
    Ok(match array.data_type() {
        DataType::List(_) => {
            let list = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(invalid)?;
            let offsets = list.value_offsets();
            let range = offsets[row] as usize..offsets[row + 1] as usize;
            budget.slots(range.len())?;
            let mut items = Vec::with_capacity(range.len());
            for index in range {
                items.push(array_value(list.values().as_ref(), index, budget)?);
            }
            Value::Array(items)
        }
        DataType::Boolean => integer!(BooleanArray),
        DataType::Int8 => integer!(Int8Array),
        DataType::Int16 => integer!(Int16Array),
        DataType::Int32 => integer!(Int32Array),
        DataType::Int64 => integer!(Int64Array),
        DataType::UInt8 => integer!(UInt8Array),
        DataType::UInt16 => integer!(UInt16Array),
        DataType::UInt32 => integer!(UInt32Array),
        DataType::UInt64 => integer!(UInt64Array),
        DataType::Date32 => integer!(Date32Array),
        DataType::Timestamp(unit, None) => {
            macro_rules! ticks {
                ($array:ty) => {
                    array
                        .as_any()
                        .downcast_ref::<$array>()
                        .ok_or_else(invalid)?
                        .value(row)
                };
            }
            let value = match unit {
                TimeUnit::Second => ticks!(TimestampSecondArray),
                TimeUnit::Millisecond => ticks!(TimestampMillisecondArray),
                TimeUnit::Microsecond => ticks!(TimestampMicrosecondArray),
                TimeUnit::Nanosecond => ticks!(TimestampNanosecondArray),
            };
            super::output::timestamp_delta_value(*unit, value)
        }
        DataType::Float32 => typed_scalar_value_to_json(RuntimeScalarValue::Float32(
            array
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(invalid)?
                .value(row),
        ))?,
        DataType::Float64 => typed_scalar_value_to_json(RuntimeScalarValue::Float64(
            array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(invalid)?
                .value(row),
        ))?,
        DataType::Decimal128(_, scale) => {
            let unscaled = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(invalid)?
                .value(row);
            Value::String(super::datafusion_scalar_expr::format_decimal128(
                unscaled, *scale,
            ))
        }
        DataType::Binary | DataType::FixedSizeBinary(_) => {
            let bytes =
                super::native_dag_engine::binary_value(array, row).map_err(|_| invalid())?;
            budget.reserve(bytes.len().checked_mul(2).ok_or_else(invalid)?)?;
            Value::String(hex::encode(bytes))
        }
        DataType::Utf8 => {
            let text = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(invalid)?
                .value(row);
            budget.reserve(text.len())?;
            Value::String(text.to_owned())
        }
        DataType::LargeUtf8 => Value::String(
            array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(invalid)?
                .value(row)
                .to_owned(),
        ),
        DataType::Utf8View => Value::String(
            array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(invalid)?
                .value(row)
                .to_owned(),
        ),
        _ => return Err(invalid()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use velorix_core::relation::*;
    use velorix_core::standing_program::{
        BuiltinRuntimeIdentity, NativeCodePolicy, RuntimeCheckpointInputCoverageV1,
        RuntimeCheckpointPartitionCoverageV1, RuntimeCheckpointRelationCoverageV1,
    };
    use velorix_core::view_plan::generic_dag::{
        infer_generic_dag_output_columns, lower_native_dag_to_logical_plan,
    };

    fn fixture(sql: &str) -> NativeDagRuntime {
        fixture_with_value_type(sql, false)
    }

    fn fixture_with_value_type(sql: &str, text_value: bool) -> NativeDagRuntime {
        let relation_schema = VelorixRelationSchemaV1 {
            relation_id: "t".into(),
            relation_name: "t".into(),
            relation_version: "v1".into(),
            columns: ["id", "value", "weight"]
                .iter()
                .enumerate()
                .map(|(index, name)| RelationColumnV1 {
                    column_id: (*name).into(),
                    name: (*name).into(),
                    logical_type: if text_value && index == 1 {
                        VelorixLogicalTypeV1::Utf8
                    } else {
                        VelorixLogicalTypeV1::Int64
                    },
                    physical_arrow_type: if text_value && index == 1 {
                        ArrowPhysicalTypeV1::Utf8
                    } else {
                        ArrowPhysicalTypeV1::Int64
                    },
                    nullable: index == 1,
                    ordinal: index as u32,
                    semantic_role: match index {
                        0 => RelationSemanticRoleV1::PrimaryKey,
                        1 => RelationSemanticRoleV1::Value,
                        _ => RelationSemanticRoleV1::Weight,
                    },
                })
                .collect(),
            primary_key_column_ids: vec!["id".into()],
            weight_column_id: "weight".into(),
            allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
            event_time_column_id: None,
        };
        let fingerprint = SchemaFingerprintV1::for_relation_schema(&relation_schema).unwrap();
        let catalog = VelorixRelationCatalogV1 {
            schema_version: RELATION_SCHEMA_VERSION_V1,
            relation_schema,
            schema_fingerprint: fingerprint.clone(),
            relation_source: VelorixRelationSourceV1::SourceRelation,
            datafusion_registration: DataFusionRegistrationV1 {
                name: "t".into(),
                mode: DataFusionRegistrationModeV1::Table,
            },
            incremental_relation: IncrementalRelationBindingV1 {
                relation_id: "t".into(),
                schema_fingerprint: fingerprint,
            },
            incremental_adapter: IncrementalAdapterBindingV1 {
                adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
            },
        };
        let catalogs = vec![catalog];
        let output = RelationSchema {
            relation_id: "result".into(),
            relation_name: "result".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"wrapper-test-output"),
            columns: infer_generic_dag_output_columns(sql, &catalogs).unwrap(),
            primary_key: Vec::new(),
        };
        let logical = lower_native_dag_to_logical_plan(sql, &catalogs, &output).unwrap();
        let inputs = catalogs
            .iter()
            .map(|catalog| catalog_input_relation_schema(catalog).unwrap())
            .collect();
        let identity = StandingProgramIdentity {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_ids: vec!["result".into()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: catalogs[0].schema_fingerprint.to_string(),
            output_schema_hash: metadata_hash(&[&output]).unwrap(),
            planner_identity: "velorix-logical-view-planner".into(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: CRATE_NAME.into(),
                version: "test".into(),
            }],
            runtime_capabilities: vec!["materialized-view-runtime-v1".into()],
            runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
            checkpoint_codec_identity: OUTER_CODEC.into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        };
        NativeDagRuntime::new_with_limits(
            identity,
            catalogs,
            inputs,
            output,
            logical,
            RuntimeResourceLimits::default(),
        )
        .unwrap()
    }

    fn input(
        runtime: &NativeDagRuntime,
        offset: u64,
        rows: &[(i64, Option<i64>, i64)],
    ) -> RelationInputBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Int64, true),
            Field::new("weight", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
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
            relation_id: "t".into(),
            relation_version: "v1".into(),
            schema_fingerprint: runtime.catalogs[0].schema_fingerprint.to_string(),
            stream_id: "rows".into(),
            partition_id: 0,
            start_offset_inclusive: offset,
            end_offset_exclusive: offset + rows.len() as u64,
            event_time_watermark: None,
            encoding: RelationInputEncodingV1::SourceRelationV1,
            batches: vec![batch],
        }
    }

    fn view(runtime: &NativeDagRuntime) -> ScopedViewId {
        ScopedViewId {
            tenant_id: runtime.identity.tenant_id.clone(),
            program_id: runtime.identity.program_id.clone(),
            view_id: runtime.output.relation_id.clone(),
        }
    }

    fn values(runtime: &NativeDagRuntime) -> Vec<Option<i64>> {
        runtime
            .materialized_view_page(view(runtime), SnapshotPageRequest::default())
            .unwrap()
            .batches
            .iter()
            .flat_map(|batch| {
                let array = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                (0..batch.num_rows())
                    .map(|row| {
                        if array.is_null(row) {
                            None
                        } else {
                            Some(array.value(row))
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn repack(
        checkpoint: &RuntimeCheckpoint,
        change: impl FnOnce(&mut State),
    ) -> RuntimeCheckpoint {
        let mut checkpoint = checkpoint.clone();
        let mut saved: State = velorix_core::arrow_state::from_state(
            &checkpoint.state_payload.as_ref().unwrap().payload,
        )
        .unwrap();
        change(&mut saved);
        let payload = ArrowState::from_serializable(&saved).unwrap();
        checkpoint.state_root.content_hash = stable_bytes_hash(payload.as_bytes());
        checkpoint.state_payload.as_mut().unwrap().payload = payload;
        checkpoint
    }

    #[test]
    fn values_only_factory_checkpoint_and_no_input_proof() {
        let sql = "SELECT v FROM (VALUES (1), (1), (NULL)) AS x(v)";
        let output = RelationSchema {
            relation_id: "result".into(),
            relation_name: "result".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"values-output"),
            columns: infer_generic_dag_output_columns(sql, &[]).unwrap(),
            primary_key: Vec::new(),
        };
        let logical = lower_supported_sql_to_logical_plan(sql, &[], &output).unwrap();
        assert!(matches!(
            &logical.execution,
            VelorixLogicalViewExecutionV1::NativeDag { .. }
        ));
        let plan_hash = logical.plan_hash.clone().unwrap();
        let identity = StandingProgramIdentity {
            tenant_id: "tenant".into(),
            program_id: "values".into(),
            view_ids: vec!["result".into()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: stable_bytes_hash(b"[]"),
            output_schema_hash: metadata_hash(&[&output]).unwrap(),
            planner_identity: "velorix-logical-view-planner".into(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: CRATE_NAME.into(),
                version: "test".into(),
            }],
            runtime_capabilities: vec!["materialized-view-runtime-v1".into()],
            runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
            checkpoint_codec_identity: OUTER_CODEC.into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        };
        let mut runtime =
            create_standing_runtime_with_sql_and_catalogs(&identity, &[], sql, &[], &[output])
                .unwrap();
        let initial = runtime.checkpoint().unwrap();
        assert!(restore_standing_runtime(initial.clone()).is_ok());
        let err = verify_no_input_checkpoint(&initial, 1, &plan_hash)
            .expect_err("uninitialized constant checkpoint must fail verification");
        assert!(
            err.contains("checkpoint")
                || err.contains("constant")
                || err.contains("input")
                || err.contains("epoch")
                || err.contains("invalid"),
            "unexpected: {err}"
        );
        let key = EpochIdempotencyKey::new("values-first").unwrap();
        let first = runtime.apply_changes(1, key.clone(), vec![]).unwrap();
        assert_eq!(
            first.output_batches[0]
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            3
        );
        let mut actual = first.output_batches[0]
            .batches
            .iter()
            .flat_map(|batch| {
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                (0..batch.num_rows())
                    .map(|row| {
                        if values.is_null(row) {
                            None
                        } else {
                            Some(values.value(row))
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        actual.sort();
        assert_eq!(actual, vec![None, Some(1), Some(1)]);
        assert!(runtime
            .apply_changes(1, key, vec![])
            .unwrap()
            .output_deltas
            .is_empty());
        let saved = runtime.checkpoint().unwrap();
        let proof = verify_no_input_checkpoint(&saved, 1, &plan_hash).unwrap();
        let mut sealed = saved.clone();
        sealed.causal_cut = Some(velorix_core::standing_program::CausalCutV1 {
            schema_version: velorix_core::standing_program::CAUSAL_CUT_SCHEMA_VERSION_V1,
            direct_source_catalog_epoch: 0,
            direct_source_frontiers: vec![],
            direct_view_cursors: vec![],
            no_input: Some(proof),
        });
        let mut restored = restore_standing_runtime(sealed).unwrap();
        let later = restored
            .apply_changes(
                2,
                EpochIdempotencyKey::new("values-second").unwrap(),
                vec![],
            )
            .unwrap();
        assert!(later.output_deltas[0].delta.records().is_empty());
        assert_eq!(
            later.output_batches[0]
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            3
        );
    }

    #[test]
    fn values_aggregates_execute_via_public_factory_and_restore() {
        for sql in [
            "SELECT COUNT(*) AS n FROM (VALUES (1), (1), (NULL)) AS x(v)",
            "SELECT SUM(v) AS total, AVG(v) AS mean, COUNT(*) AS n, COUNT(v) AS nonnull FROM (VALUES (1), (1), (NULL)) AS x(v)",
        ] {
            let output = RelationSchema {
                relation_id: "result".into(), relation_name: "result".into(), relation_version: "v1".into(),
                schema_fingerprint: stable_bytes_hash(b"values-aggregate-output"),
                columns: infer_generic_dag_output_columns(sql, &[]).unwrap(), primary_key: vec![],
            };
            let logical = lower_supported_sql_to_logical_plan(sql, &[], &output).unwrap();
            assert!(matches!(&logical.execution, VelorixLogicalViewExecutionV1::NativeDag { .. }));
            let identity = StandingProgramIdentity {
                tenant_id: "tenant".into(), program_id: "values-aggregate".into(), view_ids: vec!["result".into()],
                sql_hash: stable_bytes_hash(sql.as_bytes()), input_catalog_hash: stable_bytes_hash(b"[]"),
                output_schema_hash: metadata_hash(&[&output]).unwrap(), planner_identity: "velorix-logical-view-planner".into(),
                builtin_runtime_identities: vec![BuiltinRuntimeIdentity { name: CRATE_NAME.into(), version: "test".into() }],
                runtime_capabilities: vec!["materialized-view-runtime-v1".into()], runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
                checkpoint_codec_identity: OUTER_CODEC.into(), native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
            };
            let limits = RuntimeResourceLimits { max_expansion_rows: 1, ..RuntimeResourceLimits::default() };
            assert!(create_standing_runtime_with_logical_plan_and_catalogs_with_limits(
                &identity, &[], logical.clone(), &[], std::slice::from_ref(&output), limits,
            ).is_err());
            let mut runtime = create_standing_runtime_with_sql_and_catalogs(&identity, &[], sql, &[], &[output]).unwrap();
            let zero = runtime.checkpoint().unwrap();
            assert!(restore_standing_runtime(zero).is_ok());
            let page = runtime.materialized_view_page(ScopedViewId {
                tenant_id: "tenant".into(), program_id: "values-aggregate".into(), view_id: "result".into(),
            }, SnapshotPageRequest::default()).unwrap();
            let initial_count = page.batches[0].column_by_name("n").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(initial_count.value(0), 0);
            let key = EpochIdempotencyKey::new("first").unwrap();
            let first = runtime.apply_changes(1, key.clone(), vec![]).unwrap();
            let check = |commit: &EpochCommit| {
                let batch = &commit.output_batches[0].batches[0];
                assert_eq!(batch.num_rows(), 1);
                let number = |name| batch.column_by_name(name).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0);
                assert_eq!(number("n"), 3);
                if !sql.starts_with("SELECT COUNT") {
                    assert_eq!(number("total"), 2);
                    assert_eq!(number("nonnull"), 2);
                    let mean = batch.column_by_name("mean").unwrap().as_any().downcast_ref::<arrow::array::Float64Array>().unwrap();
                    assert_eq!(mean.value(0).to_bits(), 1.0_f64.to_bits());
                }
            };
            check(&first);
            assert!(runtime.apply_changes(1, key, vec![]).unwrap().output_deltas.is_empty());
            let checkpoint = runtime.checkpoint().unwrap();
            let tampered = repack(&checkpoint, |state| state.state_codec_id = "wrong-codec".into());
            let err = restore_standing_runtime(tampered)
                .err()
                .expect("wrong state codec must fail restore");
            assert!(err.contains("codec") || err.contains("checkpoint") || err.contains("state"), "unexpected: {err}");
            let mut restored = restore_standing_runtime(checkpoint).unwrap();
            let later = restored.apply_changes(2, EpochIdempotencyKey::new("second").unwrap(), vec![]).unwrap();
            assert!(later.output_deltas[0].delta.records().is_empty());
            check(&later);
        }
    }

    fn values_regression_factory(sql: &str) -> Box<dyn StandingProgramRuntime + Send> {
        let output = RelationSchema {
            relation_id: "result".into(),
            relation_name: "result".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"values-regression-output"),
            columns: infer_generic_dag_output_columns(sql, &[]).unwrap(),
            primary_key: vec![],
        };
        let logical = lower_supported_sql_to_logical_plan(sql, &[], &output).unwrap();
        assert!(matches!(
            &logical.execution,
            VelorixLogicalViewExecutionV1::NativeDag { .. }
        ));
        let identity = values_regression_identity(sql, &output);
        create_standing_runtime_with_sql_and_catalogs(&identity, &[], sql, &[], &[output]).unwrap()
    }

    fn values_regression_identity(sql: &str, output: &RelationSchema) -> StandingProgramIdentity {
        StandingProgramIdentity {
            tenant_id: "tenant".into(),
            program_id: "values-regression".into(),
            view_ids: vec!["result".into()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: stable_bytes_hash(b"[]"),
            output_schema_hash: metadata_hash(&[output]).unwrap(),
            planner_identity: "velorix-logical-view-planner".into(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: CRATE_NAME.into(),
                version: "test".into(),
            }],
            runtime_capabilities: vec!["materialized-view-runtime-v1".into()],
            runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
            checkpoint_codec_identity: OUTER_CODEC.into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        }
    }

    #[tokio::test]
    async fn in_mark_failed_publication_releases_cold_reads_for_retry() {
        use super::super::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;

        let left = fixture("SELECT COUNT(*) AS n FROM t").catalogs.remove(0);
        let mut relation = left.relation_schema.clone();
        relation.relation_id = "choices".into();
        relation.relation_name = "choices".into();
        let right = VelorixRelationCatalogV1::from_relation_schema(
            relation,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        let catalogs = vec![left, right];
        let limits = RuntimeResourceLimits {
            max_hot_state_bytes: 1,
            ..Default::default()
        };
        let sql = "SELECT id, value IN (SELECT value FROM choices WHERE id > 0) AS hit FROM t";
        let logical = Box::pin(try_plan_datafusion_generic_dag_view(
            sql, &catalogs, "result", limits,
        ))
        .await
        .unwrap()
        .unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected a native DAG");
        };
        let output = plan.output_schema.clone();
        let schemas: Vec<_> = catalogs
            .iter()
            .map(|c| catalog_input_relation_schema(c).unwrap())
            .collect();
        let mut identity = values_regression_identity(sql, &output);
        identity.input_catalog_hash = metadata_hash(&schemas).unwrap();
        let mut runtime =
            NativeDagRuntime::new_with_limits(identity, catalogs, schemas, output, logical, limits)
                .unwrap();
        let rows: Vec<_> = (0..16).map(|id| (id, Some(id), 1)).collect();
        let seed = input(&runtime, 0, &rows);
        runtime
            .apply_changes_delta_only(1, EpochIdempotencyKey::new("seed").unwrap(), vec![seed])
            .unwrap();
        let objects = runtime.export_event_time_state().unwrap();
        let refs: Vec<_> = objects.iter().map(|o| o.reference.clone()).collect();
        runtime.stage_event_time_state(&refs).unwrap();
        runtime.acknowledge_event_time_state(&refs).unwrap();
        let before = runtime.checkpoint().unwrap();
        let mut rhs = input(&runtime, 0, &[(1, None, 1)]);
        rhs.relation_id = "choices".into();
        rhs.schema_fingerprint = runtime.catalogs[1].schema_fingerprint.to_string();
        rhs.stream_id = "choices-stream".into();
        let changes = vec![rhs];
        let requests = runtime.event_time_state_requests(&changes).unwrap();
        assert!(requests.len() > 1);
        let hydrate = |rt: &mut NativeDagRuntime| {
            for request in &requests {
                let object = objects
                    .iter()
                    .find(|o| o.reference.window_key == request.window_key)
                    .unwrap();
                rt.hydrate_event_time_state(request, &object.payload)
                    .unwrap();
            }
        };
        hydrate(&mut runtime);
        assert!(runtime
            .event_time_state_requests(&changes)
            .unwrap()
            .is_empty());
        // Force the wrapper to fail after prepare_epoch has built a candidate.
        runtime.limits.max_expansion_bytes = 1;
        let key = EpochIdempotencyKey::new("retry").unwrap();
        assert!(matches!(
            runtime.apply_changes_delta_only(2, key.clone(), changes.clone()),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "runtime_expansion_bytes",
            })
        ));
        runtime.limits = limits;
        assert_eq!(runtime.checkpoint().unwrap(), before);
        assert_eq!(
            runtime.event_time_state_requests(&changes).unwrap(),
            requests
        );
        hydrate(&mut runtime);
        let commit = runtime.apply_changes_delta_only(2, key, changes).unwrap();
        assert_eq!(
            commit.output_deltas[0].delta.records().len(),
            2 * rows.len()
        );
    }

    #[tokio::test]
    async fn terminal_lists_round_trip_through_public_pages_deltas_and_restore() {
        let sql = "SELECT [[1, NULL], [2, 3]] AS nested, array_remove([1], 1) AS emptied, \
                   CAST(NULL AS BIGINT[]) AS absent, [CAST(NULL AS BIGINT)] AS one_null";
        let logical = super::super::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view(
            sql,
            &[],
            "result",
            RuntimeResourceLimits::default(),
        )
        .await
        .unwrap()
        .unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected a native DAG");
        };
        let output = plan.output_schema.clone();
        let identity = values_regression_identity(sql, &output);
        let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
            &identity,
            &[],
            logical,
            &[],
            std::slice::from_ref(&output),
        )
        .unwrap();
        let commit = runtime
            .apply_changes(1, EpochIdempotencyKey::new("lists").unwrap(), vec![])
            .unwrap();
        let expected = serde_json::json!({
            "nested": [[1, null], [2, 3]], "emptied": [], "absent": null, "one_null": [null]
        });
        let delta = &commit.output_deltas[0].delta;
        assert_eq!(delta.records().len(), 1);
        assert_eq!(delta.records()[0].value.as_json(), &expected);
        assert_eq!(delta.records()[0].weight, 1);
        let checkpoint = runtime.checkpoint().unwrap();
        let published = native_dag_checkpoint_publication_output_with_limits(
            &checkpoint,
            RuntimeResourceLimits::default(),
        )
        .unwrap();
        assert_eq!(&published, delta);
        let detached = materialized_bag_canonical_batch(&output, &published).unwrap();
        let canonical = materialized_canonical_output_batch(&output, &published).unwrap();
        let restored = restore_standing_runtime(checkpoint).unwrap();
        let page = restored
            .materialized_view_page(
                ScopedViewId {
                    tenant_id: identity.tenant_id,
                    program_id: identity.program_id,
                    view_id: "result".into(),
                },
                SnapshotPageRequest::default(),
            )
            .unwrap();
        let list = DataType::new_list(DataType::Int64, true);
        for batch in [
            &commit.output_batches[0].batches[0],
            &detached,
            &canonical,
            &page.batches[0],
        ] {
            assert_eq!(batch.num_rows(), 1);
            assert_eq!(
                batch.column(0).data_type(),
                &DataType::new_list(list.clone(), true)
            );
            for array in &batch.columns()[1..] {
                assert_eq!(array.data_type(), &list);
            }
            let records =
                native_dag_output_slice_to_delta(&output, batch, &Int64Array::from(vec![1]), 0, 1)
                    .unwrap();
            assert_eq!(records.as_slice(), delta.records());
        }
    }

    #[test]
    fn binary_delta_preserves_signed_weights_nulls_and_schema_width() {
        use velorix_core::view_contract::ColumnSchema;
        let mut schema = RelationSchema {
            relation_id: "binary".into(),
            relation_name: "binary".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"binary"),
            columns: vec![ColumnSchema {
                name: "payload".into(),
                data_type: SqlDataType::Binary { length: 2 },
                nullable: true,
            }],
            primary_key: vec![],
        };
        let values = [serde_json::json!("00ff"), Value::Null];
        let array =
            super::super::output::output_column_value_array(&schema.columns[0], &values).unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "payload",
                DataType::FixedSizeBinary(2),
                true,
            )])),
            vec![array],
        )
        .unwrap();
        let weights = Int64Array::from(vec![-2, 3]);
        let records = native_dag_output_slice_to_delta(&schema, &batch, &weights, 0, 2).unwrap();
        let null_width = resource_limits::row_width(&records[1]).unwrap();
        let limits = RuntimeResourceLimits {
            max_snapshot_bytes: (null_width + 1) * 3,
            ..Default::default()
        };
        let mut budget = OutputBudget::new(limits, true);
        assert!(budget.record(&schema, &batch, 1, 3, 3).is_err());
        assert_eq!(records.len(), 2);
        for (index, row) in records.iter().enumerate() {
            assert_eq!(row.weight, weights.value(index));
            assert_eq!(row.value.as_json()["payload"], values[index]);
        }
        for wrong in [SqlDataType::Binary { length: 3 }, SqlDataType::Varbinary] {
            schema.columns[0].data_type = wrong;
            assert!(native_dag_output_slice_to_delta(&schema, &batch, &weights, 0, 2).is_err());
        }
    }

    #[test]
    fn terminal_list_limits_count_nested_slots_and_only_visible_copies() {
        use arrow::array::{ListArray, NullArray};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        use velorix_core::view_contract::ColumnSchema;

        let column = ColumnSchema {
            name: "items".into(),
            data_type: SqlDataType::Array {
                element_type: Box::new(SqlDataType::Array {
                    element_type: Box::new(SqlDataType::Null),
                }),
            },
            nullable: true,
        };
        let mut schema = RelationSchema {
            relation_id: "result".into(),
            relation_name: "result".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"nested-null"),
            columns: vec![column.clone()],
            primary_key: vec![],
        };
        let array = super::super::output::output_column_value_array(
            &column,
            &[serde_json::json!([[], null, [null]])],
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "items",
                array.data_type().clone(),
                true,
            )])),
            vec![array],
        )
        .unwrap();
        let weights = Int64Array::from(vec![2]);
        let records = native_dag_output_slice_to_delta(&schema, &batch, &weights, 0, 1).unwrap();
        assert_eq!(
            records[0].value.as_json(),
            &serde_json::json!({"items":[[], null, [null]]})
        );
        let width =
            resource_limits::row_width(&records[0]).unwrap() + 4 * std::mem::size_of::<Value>();
        let mut limits = RuntimeResourceLimits {
            max_expansion_bytes: width,
            max_snapshot_bytes: 2 * width - 1,
            ..RuntimeResourceLimits::default()
        };
        let change = ChangeBatch::new(batch.clone(), weights).unwrap();
        assert_eq!(
            NativeDagRuntime::delta_for(&schema, limits, std::slice::from_ref(&change))
                .unwrap()
                .records(),
            records.as_slice()
        );
        limits.max_expansion_bytes -= 1;
        assert!(matches!(
            NativeDagRuntime::delta_for(&schema, limits, &[change]),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "runtime_expansion_bytes"
            })
        ));
        limits.max_expansion_bytes = 2 * width;
        assert!(matches!(
            OutputBudget::new(limits, true).record(&schema, &batch, 0, 1, 2),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "runtime_snapshot_bytes"
            })
        ));
        limits.max_snapshot_bytes += 1;
        OutputBudget::new(limits, true)
            .record(&schema, &batch, 0, 1, 2)
            .unwrap();

        // A masked null may span arbitrary children. Neither it nor a slice
        // of the empty row may inherit the cost of its huge neighbor.
        schema.columns[0].data_type = SqlDataType::Array {
            element_type: Box::new(SqlDataType::Null),
        };
        let n = (RuntimeResourceLimits::default().max_expansion_bytes
            / std::mem::size_of::<Value>()
            + 1) as i32;
        let array = ListArray::try_new(
            Arc::new(Field::new("item", DataType::Null, true)),
            OffsetBuffer::new(vec![0, n, n, 2 * n, 2 * n + 1].into()),
            Arc::new(NullArray::new((2 * n + 1) as usize)),
            Some(NullBuffer::from(vec![false, true, true, true])),
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "items",
                array.data_type().clone(),
                true,
            )])),
            vec![Arc::new(array)],
        )
        .unwrap();
        let weights = Int64Array::from(vec![1; 4]);
        let first = native_dag_output_slice_to_delta(&schema, &batch, &weights, 0, 2).unwrap();
        assert_eq!(first[0].value.as_json(), &serde_json::json!({"items":null}));
        assert_eq!(first[1].value.as_json(), &serde_json::json!({"items":[]}));
        assert!(matches!(
            native_dag_output_slice_to_delta(&schema, &batch, &weights, 2, 1),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "runtime_expansion_bytes"
            })
        ));
        let last = native_dag_output_slice_to_delta(
            &schema,
            &batch.slice(3, 1),
            &Int64Array::from(vec![1]),
            0,
            1,
        )
        .unwrap();
        assert_eq!(
            last[0].value.as_json(),
            &serde_json::json!({"items":[null]})
        );
        let noncanonical = Schema::new(vec![Field::new(
            "items",
            DataType::List(Arc::new(Field::new("other", DataType::Null, true))),
            true,
        )]);
        let empty = RecordBatch::new_empty(Arc::new(noncanonical));
        assert!(native_dag_output_slice_to_delta(
            &schema,
            &empty,
            &Int64Array::from(Vec::<i64>::new()),
            0,
            0,
        )
        .is_err());
    }

    #[test]
    fn date_trunc_values_preserves_units_in_pages_deltas_and_restore() {
        let sql = "SELECT date_trunc('second', to_timestamp_seconds(ts)) AS s \
                   FROM (VALUES (10000000000)) AS timestamps(ts)";
        let mut runtime = values_regression_factory(sql);
        let view = ScopedViewId {
            tenant_id: "tenant".into(),
            program_id: "values-regression".into(),
            view_id: "result".into(),
        };
        let empty = runtime
            .materialized_view_page(view.clone(), SnapshotPageRequest::default())
            .unwrap();
        let seconds = DataType::Timestamp(TimeUnit::Second, None);
        assert_eq!(empty.batches[0].column(0).data_type(), &seconds);
        let first = runtime
            .apply_changes(1, EpochIdempotencyKey::new("timestamp").unwrap(), vec![])
            .unwrap();
        let checkpoint = runtime.checkpoint().unwrap();
        let published = NativeDagRuntime::checkpoint_published_output(
            &checkpoint,
            RuntimeResourceLimits::default(),
        )
        .unwrap();
        let restored = restore_standing_runtime(checkpoint).unwrap();
        let page = restored
            .materialized_view_page(view, SnapshotPageRequest::default())
            .unwrap();
        let detached = super::super::output::materialized_bag_canonical_batch(
            &runtime.output_schemas()[0],
            &published,
        )
        .unwrap();
        for batch in [
            &first.output_batches[0].batches[0],
            &page.batches[0],
            &detached,
        ] {
            assert_eq!(batch.column(0).data_type(), &seconds);
            assert_eq!(
                arrow::util::display::array_value_to_string(batch.column(0).as_ref(), 0).unwrap(),
                "2286-11-20T17:46:40"
            );
        }
    }

    #[test]
    fn values_integer_avg_cancellation_matches_rational_oracle_after_restore() {
        let sql = "SELECT AVG(v) AS mean FROM (VALUES (9007199254740992), (1), (-9007199254740992)) AS x(v)";
        let expected = include_str!("../../tests/fixtures/exact_integer_avg_go.csv")
            .lines()
            .find_map(|line| line.strip_prefix("1,3,"))
            .map(|bits| u64::from_str_radix(bits, 16).unwrap())
            .expect("independent Go rational oracle must contain 1/3");
        let mut runtime = values_regression_factory(sql);
        let first = runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("values-avg-first").unwrap(),
                vec![],
            )
            .unwrap();
        let mean = first.output_batches[0].batches[0]
            .column_by_name("mean")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap();
        assert!(!mean.is_null(0));
        assert_eq!(mean.value(0).to_bits(), expected);
        let restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
        let page = restored
            .materialized_view_page(
                ScopedViewId {
                    tenant_id: "tenant".into(),
                    program_id: "values-regression".into(),
                    view_id: "result".into(),
                },
                SnapshotPageRequest::default(),
            )
            .unwrap();
        let mean = page.batches[0]
            .column_by_name("mean")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap();
        assert!(!mean.is_null(0));
        assert_eq!(mean.value(0).to_bits(), expected);
    }

    #[test]
    fn values_count_initial_epoch_retracts_zero_and_inserts_count() {
        let sql = "SELECT COUNT(*) AS n FROM (VALUES (1), (2), (3)) AS x(v)";
        let mut runtime = values_regression_factory(sql);
        let first = runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("values-count-first").unwrap(),
                vec![],
            )
            .unwrap();
        assert_eq!(first.output_deltas.len(), 1);
        let records = first.output_deltas[0].delta.records();
        assert_eq!(records.len(), 2);
        assert!(records.iter().any(|row| row.weight == -1
            && row.key.as_json().is_null()
            && row.value.as_json() == &serde_json::json!({"n":0})));
        assert!(records.iter().any(|row| row.weight == 1
            && row.key.as_json().is_null()
            && row.value.as_json() == &serde_json::json!({"n":3})));
        let mut restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
        let next = restored
            .apply_changes(
                2,
                EpochIdempotencyKey::new("values-count-next").unwrap(),
                vec![],
            )
            .unwrap();
        assert!(next.output_deltas[0].delta.records().is_empty());
    }

    #[test]
    fn native_dag_wrapper_epoch_zero_count_retry_and_restore() {
        let mut runtime = fixture("SELECT COUNT(*) AS n FROM t");
        assert_eq!(runtime.logical_epoch(), 0);
        assert_eq!(values(&runtime), [Some(0)]);
        let factory = create_standing_runtime_with_logical_plan_and_catalogs_with_limits(
            &runtime.identity,
            &runtime.catalogs,
            runtime.logical.clone(),
            &runtime.inputs,
            &[runtime.output.clone()],
            RuntimeResourceLimits::default(),
        )
        .unwrap();
        let initial = factory
            .materialized_view_page(view(&runtime), SnapshotPageRequest::default())
            .unwrap();
        assert_eq!(
            initial.batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            0
        );
        let zero = runtime.checkpoint().unwrap();
        assert!(zero.state_payload.is_some());
        let restored_zero = NativeDagRuntime::restore(zero.clone()).unwrap();
        assert_eq!(values(&restored_zero), [Some(0)]);
        assert!(restore_standing_runtime(zero.clone()).is_ok());
        let missing = RuntimeCheckpoint {
            state_payload: None,
            ..zero
        };
        assert!(matches!(
            NativeDagRuntime::restore(missing.clone()),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        let err = restore_standing_runtime(missing)
            .err()
            .expect("missing payload must fail restore");
        assert!(
            err.contains("payload") || err.contains("missing") || err.contains("checkpoint"),
            "unexpected: {err}"
        );
        let changes = input(&runtime, 0, &[(1, None, 1)]);
        let key = EpochIdempotencyKey::new("one").unwrap();
        runtime
            .apply_changes(1, key.clone(), vec![changes.clone()])
            .unwrap();
        let before_retry = runtime.checkpoint().unwrap();
        let replay = runtime.apply_changes(1, key, vec![changes]).unwrap();
        assert!(replay.output_deltas.is_empty());
        assert_eq!(runtime.checkpoint().unwrap(), before_retry);
        assert_eq!(values(&runtime), [Some(1)]);
        let mut restored = NativeDagRuntime::restore(before_retry).unwrap();
        let changes = input(&restored, 1, &[(2, Some(8), 1)]);
        restored
            .apply_changes(2, EpochIdempotencyKey::new("two").unwrap(), vec![changes])
            .unwrap();
        assert_eq!(values(&restored), [Some(2)]);
    }

    #[test]
    fn native_dag_checkpoint_output_extracts_without_source_replay() {
        let mut runtime = fixture_with_value_type("SELECT COUNT(*) AS n FROM t", true);
        let text = "x".repeat(4096);
        let schema = datafusion_schema_from_catalog(&runtime.catalogs[0]).unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(arrow::array::StringArray::from(vec![Some(text.as_str())])),
                Arc::new(Int64Array::from(vec![1])),
            ],
        )
        .unwrap();
        let source_text_bytes = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap()
            .value(0)
            .len();
        let changes = RelationInputBatch::source_relation(
            "t".into(),
            "v1".into(),
            "rows".into(),
            0,
            runtime.catalogs[0].schema_fingerprint.to_string(),
            0,
            1,
            None,
            vec![batch],
        );
        runtime
            .apply_changes(1, EpochIdempotencyKey::new("one").unwrap(), vec![changes])
            .unwrap();
        let checkpoint = runtime.checkpoint().unwrap();
        let expected = runtime.materialized_delta().unwrap();
        assert_eq!(
            bag_checkpoint_published_output_with_limits(
                &checkpoint,
                RuntimeResourceLimits::default()
            )
            .unwrap(),
            Some(expected.clone())
        );
        assert_eq!(
            values(&NativeDagRuntime::restore(checkpoint.clone()).unwrap()),
            [Some(1)]
        );
        // Snapshot source preflight charges the row's id, UTF-8 bytes and separate weight.
        let source_row_bytes = 2 * std::mem::size_of::<i64>() + source_text_bytes;
        let output = runtime.engine.output_bag(&runtime.state).unwrap();
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].rows.num_rows(), 1);
        let record = OutputBudget::new(runtime.limits, false)
            .record(
                &runtime.output,
                &output[0].rows,
                0,
                output[0].weights.value(0),
                1,
            )
            .unwrap();
        let count_output_bytes = resource_limits::row_width(&record).unwrap();
        let expansion_bytes = source_row_bytes - 1;
        assert!(count_output_bytes < expansion_bytes && expansion_bytes < source_row_bytes);
        let limits = RuntimeResourceLimits {
            max_expansion_bytes: expansion_bytes,
            ..RuntimeResourceLimits::default()
        };
        assert_eq!(
            native_dag_checkpoint_publication_output_with_limits(&checkpoint, limits).unwrap(),
            expected
        );
        let error = match NativeDagRuntime::restore_with_limits(checkpoint.clone(), limits) {
            Ok(_) => panic!("source row exceeds restore expansion budget"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("DAG work byte limit"),
            "unexpected error: {error}"
        );

        let mut bad_hash = checkpoint.clone();
        bad_hash.state_root.content_hash = stable_bytes_hash(b"bad");
        assert!(native_dag_checkpoint_publication_output_with_limits(
            &bad_hash,
            RuntimeResourceLimits::default()
        )
        .is_err());
        let missing = repack(&checkpoint, |saved| saved.engine.clear());
        assert!(native_dag_checkpoint_publication_output_with_limits(
            &missing,
            RuntimeResourceLimits::default()
        )
        .is_err());
        for output in [
            serde_json::json!(["bad"]),
            serde_json::json!([{"cells":[{"Text":"bad"}],"count":1}]),
        ] {
            let forged = repack(&checkpoint, |saved| {
                let mut body = saved
                    .engine
                    .project(&[
                        "codec",
                        "plan_hash",
                        "physical_hash",
                        "epoch",
                        "applied",
                        "sources",
                        "counts",
                        "groups",
                        "frontiers",
                        "event_frontiers",
                    ])
                    .unwrap();
                assert!(body.get("groups").is_some_and(|value| !value.is_null()));
                body["output"] = output.clone();
                saved.engine = ArrowState::from_serializable(&body).unwrap();
            });
            assert!(native_dag_checkpoint_publication_output_with_limits(
                &forged,
                RuntimeResourceLimits::default()
            )
            .is_err());
        }
        // Matching hashes bind a snapshot; source/output equivalence remains a restore check.
        let inconsistent_source = repack(&checkpoint, |saved| {
            saved.engine = ArrowDag::clear_sources_for_test(&saved.engine);
        });
        assert!(native_dag_checkpoint_publication_output_with_limits(
            &inconsistent_source,
            RuntimeResourceLimits::default()
        )
        .is_ok());
        assert!(bag_checkpoint_published_output_with_limits(
            &inconsistent_source,
            RuntimeResourceLimits::default()
        )
        .is_err());
        assert!(matches!(
            NativeDagRuntime::restore(inconsistent_source),
            Err(StandingProgramRuntimeError::ExternalRuntime { ref reason })
                if reason.contains("mismatch") || reason.contains("source") || reason.contains("checkpoint")
        ));
    }

    #[test]
    fn native_dag_checkpoint_output_rejects_missing_or_null_groups() {
        let mut runtime = fixture("SELECT COUNT(*) AS n FROM t");
        let changes = input(&runtime, 0, &[(1, Some(7), 1)]);
        runtime
            .apply_changes(1, EpochIdempotencyKey::new("one").unwrap(), vec![changes])
            .unwrap();
        let checkpoint = runtime.checkpoint().unwrap();
        for remove in [true, false] {
            let forged = repack(&checkpoint, |saved| {
                let mut body = saved
                    .engine
                    .project(&[
                        "codec",
                        "plan_hash",
                        "physical_hash",
                        "epoch",
                        "applied",
                        "sources",
                        "counts",
                        "groups",
                        "output",
                        "frontiers",
                        "event_frontiers",
                    ])
                    .unwrap();
                assert!(body.get("groups").is_some_and(|value| !value.is_null()));
                if remove {
                    body.as_object_mut().unwrap().remove("groups");
                } else {
                    body["groups"] = serde_json::Value::Null;
                }
                saved.engine = ArrowState::from_serializable(&body).unwrap();
            });
            let error = native_dag_checkpoint_publication_output_with_limits(
                &forged,
                RuntimeResourceLimits::default(),
            )
            .unwrap_err();
            assert!(error
                .to_string()
                .contains("missing native DAG checkpoint body"));
            assert!(bag_checkpoint_published_output_with_limits(
                &forged,
                RuntimeResourceLimits::default()
            )
            .is_err());
            let err = NativeDagRuntime::restore(forged.clone())
                .err()
                .expect("forged checkpoint without groups must fail restore");
            assert!(
                matches!(
                    err,
                    StandingProgramRuntimeError::ExternalRuntime { ref reason }
                        if reason.contains("groups") || reason.contains("Arrow runtime state") || reason.contains("missing")
                ),
                "unexpected: {err}"
            );
            let err = restore_standing_runtime(forged)
                .err()
                .expect("forged checkpoint without groups must fail restore");
            assert!(
                err.contains("groups")
                    || err.contains("Arrow runtime state")
                    || err.contains("missing"),
                "unexpected: {err}"
            );
        }
    }

    #[test]
    fn native_dag_checkpoint_output_accepts_real_group_state() {
        let mut runtime = fixture("SELECT COUNT(value) AS n FROM t");
        let changes = input(&runtime, 0, &[(1, Some(7), 1)]);
        runtime
            .apply_changes(1, EpochIdempotencyKey::new("one").unwrap(), vec![changes])
            .unwrap();
        let checkpoint = runtime.checkpoint().unwrap();
        let encoded = checkpoint
            .state_payload
            .as_ref()
            .unwrap()
            .payload
            .field::<EncodedEngineBytes>("engine")
            .unwrap()
            .unwrap();
        let engine = ArrowState::from_ipc(
            &encoded.0,
            RuntimeResourceLimits::default().max_checkpoint_bytes,
        )
        .unwrap();
        assert!(engine.has_non_null_field("groups"));
        assert_eq!(
            native_dag_checkpoint_publication_output_with_limits(
                &checkpoint,
                RuntimeResourceLimits::default()
            )
            .unwrap(),
            runtime.materialized_delta().unwrap()
        );
        assert!(NativeDagRuntime::restore(checkpoint).is_ok());
    }

    #[test]
    fn small_checkpoint_output_is_bounded_independently_of_large_source_state() {
        let mut runtime = fixture("SELECT COUNT(*) AS n FROM t");
        let rows: Vec<_> = (0..128).map(|n| (n, Some(n), 1)).collect();
        let changes = input(&runtime, 0, &rows);
        runtime
            .apply_changes(1, EpochIdempotencyKey::new("many").unwrap(), vec![changes])
            .unwrap();
        let checkpoint = runtime.checkpoint().unwrap();
        let encoded = checkpoint
            .state_payload
            .as_ref()
            .unwrap()
            .payload
            .field::<EncodedEngineBytes>("engine")
            .unwrap()
            .unwrap();
        let engine = ArrowState::from_ipc(
            &encoded.0,
            RuntimeResourceLimits::default().max_checkpoint_bytes,
        )
        .unwrap();
        assert!(engine.len() > 2048);
        let limits = RuntimeResourceLimits {
            max_snapshot_bytes: 2048,
            ..RuntimeResourceLimits::default()
        };
        assert_eq!(
            native_dag_checkpoint_publication_output_with_limits(&checkpoint, limits).unwrap(),
            runtime.materialized_delta().unwrap()
        );
        let too_small = RuntimeResourceLimits {
            max_snapshot_bytes: 1,
            ..RuntimeResourceLimits::default()
        };
        assert!(
            native_dag_checkpoint_publication_output_with_limits(&checkpoint, too_small).is_err()
        );
    }

    #[test]
    fn native_dag_wrapper_internal_and_outer_codecs_and_binding_fail_closed() {
        let runtime = fixture("SELECT COUNT(*) AS n FROM t");
        let checkpoint = runtime.checkpoint().unwrap();
        assert_eq!(checkpoint.checkpoint_codec_identity, OUTER_CODEC);
        assert_eq!(
            checkpoint.state_payload.as_ref().unwrap().codec_identity,
            OUTER_CODEC
        );
        assert_ne!(OUTER_CODEC, NATIVE_DAG_STATE_CODEC_V1);
        let expect_restore_err = |checkpoint: RuntimeCheckpoint, label: &str| {
            let err = NativeDagRuntime::restore(checkpoint)
                .err()
                .unwrap_or_else(|| panic!("{label} must fail restore"));
            assert!(
                matches!(
                    err,
                    StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                        | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. }
                        | StandingProgramRuntimeError::CheckpointCodecMismatch { .. }
                        | StandingProgramRuntimeError::ExternalRuntime { .. }
                ),
                "{label}: unexpected error: {err}"
            );
        };
        let mut outer_wrong = checkpoint.clone();
        outer_wrong.checkpoint_codec_identity = NATIVE_DAG_STATE_CODEC_V1.into();
        expect_restore_err(outer_wrong, "outer_wrong");
        let mut payload_outer_wrong = checkpoint.clone();
        payload_outer_wrong
            .state_payload
            .as_mut()
            .unwrap()
            .codec_identity = NATIVE_DAG_STATE_CODEC_V1.into();
        expect_restore_err(payload_outer_wrong, "payload_outer_wrong");
        let mut aliased_outer = repack(&checkpoint, |saved| {
            saved.identity.checkpoint_codec_identity = NATIVE_DAG_STATE_CODEC_V1.into()
        });
        aliased_outer.identity.checkpoint_codec_identity = NATIVE_DAG_STATE_CODEC_V1.into();
        aliased_outer.checkpoint_codec_identity = NATIVE_DAG_STATE_CODEC_V1.into();
        aliased_outer.state_payload.as_mut().unwrap().codec_identity =
            NATIVE_DAG_STATE_CODEC_V1.into();
        expect_restore_err(aliased_outer, "aliased_outer");
        let internal_wrong = repack(&checkpoint, |saved| saved.state_codec_id = "unknown".into());
        expect_restore_err(internal_wrong, "internal_wrong");
        let plan_codec_wrong = repack(&checkpoint, |saved| {
            saved
                .logical_plan
                .execution_implementation
                .as_mut()
                .unwrap()
                .state_codec_id = "unknown".into()
        });
        expect_restore_err(plan_codec_wrong, "plan_codec_wrong");
        let missing_engine = repack(&checkpoint, |saved| saved.engine.clear());
        expect_restore_err(missing_engine, "missing_engine");
        let corrupt_engine = repack(&checkpoint, |saved| {
            saved.engine = ArrowState::from_serializable(&"not an engine state").unwrap()
        });
        expect_restore_err(corrupt_engine, "corrupt_engine");
        let unknown_version = repack(&checkpoint, |saved| saved.schema_version = 99);
        expect_restore_err(unknown_version, "unknown_version");
        let plan_wrong = repack(&checkpoint, |saved| {
            saved.logical_plan.view_sql = "SELECT COUNT(value) AS n FROM t".into()
        });
        expect_restore_err(plan_wrong, "plan_wrong");
        let output_wrong = repack(&checkpoint, |saved| {
            saved.output_schema.columns[0].nullable = true
        });
        expect_restore_err(output_wrong, "output_wrong");
        let catalogs_wrong = repack(&checkpoint, |saved| {
            saved.catalogs[0].datafusion_registration.name = "different".into()
        });
        expect_restore_err(catalogs_wrong, "catalogs_wrong");
        let mut identity_wrong = checkpoint.clone();
        identity_wrong.identity.tenant_id = "other".into();
        expect_restore_err(identity_wrong, "identity_wrong");
        let mut frontier_wrong = checkpoint.clone();
        frontier_wrong.output_frontiers[0].committed_epoch = 1;
        expect_restore_err(frontier_wrong, "frontier_wrong");
        let mut hash_wrong = checkpoint;
        hash_wrong.state_root.content_hash = stable_bytes_hash(b"wrong");
        expect_restore_err(hash_wrong, "hash_wrong");
    }

    #[tokio::test]
    async fn struct_scan_rejects_oversized_outer_checkpoint_before_commit_and_retries() {
        use super::super::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;
        use arrow::array::{new_null_array, ListArray};
        use arrow::datatypes::Int64Type;

        let mut relation = fixture("SELECT COUNT(*) AS n FROM t")
            .catalogs
            .remove(0)
            .relation_schema;
        relation.primary_key_column_ids.clear();
        let items = &mut relation.columns[0];
        items.semantic_role = RelationSemanticRoleV1::Value;
        items.logical_type = VelorixLogicalTypeV1::Array {
            element_type: Box::new(VelorixLogicalTypeV1::Int64),
        };
        items.physical_arrow_type = ArrowPhysicalTypeV1::List {
            element_type: Box::new(ArrowPhysicalTypeV1::Int64),
        };
        let sibling = &mut relation.columns[1];
        sibling.logical_type = VelorixLogicalTypeV1::Struct {
            fields: vec![VelorixStructFieldV1 {
                name: "child".into(),
                logical_type: VelorixLogicalTypeV1::Int64,
                nullable: false,
            }],
        };
        sibling.physical_arrow_type = ArrowPhysicalTypeV1::Struct {
            fields: vec![ArrowStructFieldV1 {
                name: "child".into(),
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: false,
            }],
        };
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            relation,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        let sql = "SELECT unnest(id) AS x FROM t";
        let logical = Box::pin(try_plan_datafusion_generic_dag_view(
            sql,
            std::slice::from_ref(&catalog),
            "result",
            RuntimeResourceLimits::default(),
        ))
        .await
        .unwrap()
        .unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected a native DAG");
        };
        let output = plan.output_schema.clone();
        let mut identity = values_regression_identity(sql, &output);
        identity.input_catalog_hash = catalog.schema_fingerprint.to_string();
        let input_schema = catalog_input_relation_schema(&catalog).unwrap();
        let schema = datafusion_schema_from_catalog(&catalog).unwrap();
        let list = ListArray::from_iter_primitive::<Int64Type, _, _>([Some(vec![Some(7)])]);
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(list),
                new_null_array(schema.field(1).data_type(), 1),
                Arc::new(Int64Array::from(vec![1])),
            ],
        )
        .unwrap();
        // A compressible frontier makes the expanded inner state exceed 1 MiB
        // without depending on a particular IPC compression ratio or row count.
        let changes = RelationInputBatch::source_relation(
            "t".into(),
            "v1".into(),
            "s".repeat(1_048_576),
            0,
            catalog.schema_fingerprint.to_string(),
            0,
            1,
            None,
            vec![batch],
        );
        let runtime = NativeDagRuntime::new_with_limits(
            identity,
            vec![catalog],
            vec![input_schema],
            output,
            logical,
            RuntimeResourceLimits::default(),
        )
        .unwrap();
        let before = runtime.checkpoint().unwrap();
        let key = EpochIdempotencyKey::new("struct-retry").unwrap();
        let PreparedEpoch::Candidate(probe) = runtime
            .engine
            .prepare_epoch(&runtime.state, 1, &key, std::slice::from_ref(&changes))
            .unwrap()
        else {
            panic!("expected a new epoch");
        };
        let inner = probe
            .into_precommit_parts()
            .2
            .expect("checked Struct state");
        assert!(inner.len() > 1_048_576);
        let limits = RuntimeResourceLimits {
            max_checkpoint_bytes: inner.len(),
            ..RuntimeResourceLimits::default()
        };
        let mut runtime = NativeDagRuntime::restore_with_limits(before.clone(), limits).unwrap();
        assert!(matches!(
            runtime.apply_changes_delta_only(1, key.clone(), vec![changes.clone()]),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "runtime_checkpoint_bytes"
            })
        ));
        assert_eq!(runtime.logical_epoch(), 0);
        assert_eq!(runtime.checkpoint().unwrap(), before);
        assert!(values(&runtime).is_empty());

        // Only relax the outer budget: the same engine, key and input must work.
        runtime.limits = RuntimeResourceLimits::default();
        runtime
            .apply_changes_delta_only(1, key, vec![changes])
            .unwrap();
        assert_eq!(runtime.logical_epoch(), 1);
        assert_eq!(values(&runtime), [Some(7)]);
        runtime.stage_event_time_state(&[]).unwrap();
        runtime.acknowledge_event_time_state(&[]).unwrap();
        assert!(runtime.committed.lock().unwrap().is_some());
        let restored = NativeDagRuntime::restore(runtime.checkpoint().unwrap()).unwrap();
        assert_eq!(values(&restored), [Some(7)]);
    }

    #[test]
    fn native_dag_wrapper_source_cut_and_resource_errors_preserve_committed_metadata() {
        let mut runtime = fixture("SELECT COUNT(*) AS n FROM t");
        let before = runtime.checkpoint().unwrap();
        runtime.limits.max_checkpoint_bytes = before.state_payload.as_ref().unwrap().payload.len();
        let changes = input(&runtime, 0, &[(1, Some(1), 1)]);
        assert!(runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("limit").unwrap(),
                vec![changes.clone()]
            )
            .is_err());
        assert_eq!(runtime.logical_epoch(), 0);
        assert_eq!(runtime.checkpoint().unwrap(), before);
        runtime.limits = RuntimeResourceLimits::default();
        assert_eq!(values(&runtime), [Some(0)]);
        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("success").unwrap(),
                vec![changes],
            )
            .unwrap();
        let checkpoint = runtime.checkpoint().unwrap();
        let mut frontier_wrong = checkpoint.clone();
        frontier_wrong.input_frontiers[0].committed_offset_exclusive += 1;
        assert!(matches!(
            NativeDagRuntime::restore(frontier_wrong),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. }
                | StandingProgramRuntimeError::ExternalRuntime { .. })
        ));
        let mut cut_wrong = checkpoint.clone();
        cut_wrong.input_coverage = Some(RuntimeCheckpointInputCoverageV1 {
            schema_version: 1,
            view_generation: 1,
            plan_hash: runtime.logical.plan_hash.clone().unwrap(),
            input_catalog_epoch: 1,
            relations: vec![RuntimeCheckpointRelationCoverageV1 {
                relation_id: "t".into(),
                relation_version: "v1".into(),
                relation_generation: 1,
                schema_fingerprint: runtime.catalogs[0].schema_fingerprint.to_string(),
                partitions: vec![RuntimeCheckpointPartitionCoverageV1 {
                    stream_id: "rows".into(),
                    stream_generation: 1,
                    partition_id: 0,
                    partition_generation: 1,
                    covered_from_offset_inclusive: 0,
                    processed_offset_exclusive: 2,
                }],
            }],
        });
        assert!(matches!(
            NativeDagRuntime::restore(cut_wrong),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        let wrong_limits = RuntimeResourceLimits {
            max_checkpoint_bytes: checkpoint.state_payload.as_ref().unwrap().payload.len() - 1,
            ..RuntimeResourceLimits::default()
        };
        assert!(matches!(
            NativeDagRuntime::restore_with_limits(checkpoint.clone(), wrong_limits),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        assert_eq!(runtime.checkpoint().unwrap(), checkpoint);
    }

    #[test]
    fn native_dag_wrapper_typed_pages_keep_null_duplicates_and_reject_retargeted_tokens() {
        let mut runtime = fixture("SELECT value AS v FROM t");
        let changes = input(
            &runtime,
            0,
            &[(1, None, 1), (2, Some(7), 1), (3, Some(7), 1)],
        );
        runtime
            .apply_changes(1, EpochIdempotencyKey::new("page").unwrap(), vec![changes])
            .unwrap();
        let first = runtime
            .materialized_view_page(
                view(&runtime),
                SnapshotPageRequest {
                    committed_epoch: Some(1),
                    max_rows: Some(1),
                    page_token: None,
                },
            )
            .unwrap();
        assert!(first.batches[0].schema().field(0).is_nullable());
        assert_eq!(
            first.batches[0].schema().field(0).data_type(),
            &DataType::Int64
        );
        let token = first.next_page_token.unwrap();
        let second = runtime
            .materialized_view_page(
                view(&runtime),
                SnapshotPageRequest {
                    committed_epoch: Some(1),
                    max_rows: Some(2),
                    page_token: Some(token.clone()),
                },
            )
            .unwrap();
        assert_eq!(
            second
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
        assert!(second.next_page_token.is_none());
        let mut all = values(&runtime);
        all.sort();
        assert_eq!(all, [None, Some(7), Some(7)]);
        let mut foreign = view(&runtime);
        foreign.program_id = "other".into();
        assert!(runtime
            .materialized_view_page(
                foreign,
                SnapshotPageRequest {
                    page_token: Some(token.clone()),
                    ..SnapshotPageRequest::default()
                }
            )
            .is_err());
        let mut retargeted: PageToken = serde_json::from_str(&token).unwrap();
        retargeted.plan_hash = "other".into();
        assert!(runtime
            .materialized_view_page(
                view(&runtime),
                SnapshotPageRequest {
                    page_token: Some(serde_json::to_string(&retargeted).unwrap()),
                    ..SnapshotPageRequest::default()
                }
            )
            .is_err());
        let changes = input(&runtime, 3, &[(4, Some(8), 1)]);
        runtime
            .apply_changes(2, EpochIdempotencyKey::new("next").unwrap(), vec![changes])
            .unwrap();
        assert!(runtime
            .materialized_view_page(
                view(&runtime),
                SnapshotPageRequest {
                    page_token: Some(token),
                    ..SnapshotPageRequest::default()
                }
            )
            .is_err());
    }
}
