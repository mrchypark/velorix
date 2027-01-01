use std::borrow::Cow;

use arrow::record_batch::RecordBatch;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::delta::DeltaBatch;
use crate::engine::LogicalEpoch;
use crate::view_contract::RelationSchema;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StandingProgramIdentity {
    pub tenant_id: String,
    pub program_id: String,
    pub view_ids: Vec<String>,
    pub sql_hash: String,
    pub input_catalog_hash: String,
    pub output_schema_hash: String,
    pub planner_identity: String,
    pub builtin_runtime_identities: Vec<BuiltinRuntimeIdentity>,
    pub runtime_capabilities: Vec<String>,
    pub runtime_compatibility: String,
    pub checkpoint_codec_identity: String,
    pub native_code_policy: NativeCodePolicy,
}

impl StandingProgramIdentity {
    pub fn validate(&self) -> Result<(), StandingProgramRuntimeError> {
        require_non_empty("tenant_id", &self.tenant_id)?;
        require_non_empty("program_id", &self.program_id)?;
        require_sha256("sql_hash", &self.sql_hash)?;
        require_sha256("input_catalog_hash", &self.input_catalog_hash)?;
        require_sha256("output_schema_hash", &self.output_schema_hash)?;
        require_non_empty("planner_identity", &self.planner_identity)?;
        require_non_empty("runtime_compatibility", &self.runtime_compatibility)?;
        require_non_empty("checkpoint_codec_identity", &self.checkpoint_codec_identity)?;
        if self.view_ids.is_empty() {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity { field: "view_ids" });
        }
        if self.builtin_runtime_identities.is_empty() {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "builtin_runtime_identities",
            });
        }
        for runtime in &self.builtin_runtime_identities {
            runtime.validate()?;
        }
        if let NativeCodePolicy::NativeCodeOrExternalDependenciesPresent { reason } =
            &self.native_code_policy
        {
            return Err(StandingProgramRuntimeError::UnsupportedNativeCodePolicy {
                reason: reason.clone(),
            });
        }

        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BuiltinRuntimeIdentity {
    pub name: String,
    pub version: String,
}

impl BuiltinRuntimeIdentity {
    fn validate(&self) -> Result<(), StandingProgramRuntimeError> {
        require_non_empty("builtin_runtime_identities.name", &self.name)?;
        require_non_empty("builtin_runtime_identities.version", &self.version)?;
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
#[serde(rename_all = "snake_case")]
pub enum NativeCodePolicy {
    DisabledNoExternalDependencies,
    NativeCodeOrExternalDependenciesPresent { reason: String },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EpochIdempotencyKey(String);

impl EpochIdempotencyKey {
    pub const MAX_BYTES: usize = 256;

    pub fn new(value: impl Into<String>) -> Result<Self, StandingProgramRuntimeError> {
        let value = value.into();
        require_non_empty("idempotency_key", &value)?;
        if value.len() > Self::MAX_BYTES {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "idempotency_key",
            });
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum RelationInputEncodingV1 {
    /// Direct source-relation ingest rows carrying the source catalog weight
    /// column (usually +1 per row).
    SourceRelationV1,
    /// Signed bag delta published by a producer view. The Arrow batches carry
    /// the producer's public output columns followed by exactly one private
    /// `Int64` weight column; one Arrow row per delta record, weights may be
    /// negative or have absolute value greater than one.
    PublishedRelationDeltaV1 {
        delta_codec_identity: String,
        output_schema_hash: String,
        weight_field_name: String,
        weight_field_index: usize,
    },
}

impl RelationInputEncodingV1 {
    pub fn is_source(&self) -> bool {
        matches!(self, RelationInputEncodingV1::SourceRelationV1)
    }

    pub fn is_published_delta(&self) -> bool {
        matches!(
            self,
            RelationInputEncodingV1::PublishedRelationDeltaV1 { .. }
        )
    }
}

#[derive(Clone, Debug)]
pub struct RelationInputBatch {
    pub relation_id: String,
    pub relation_version: String,
    pub stream_id: String,
    pub partition_id: u32,
    pub schema_fingerprint: String,
    pub start_offset_inclusive: u64,
    pub end_offset_exclusive: u64,
    pub event_time_watermark: Option<InputEventTimeWatermark>,
    pub encoding: RelationInputEncodingV1,
    pub batches: Vec<RecordBatch>,
}

impl RelationInputBatch {
    #[allow(clippy::too_many_arguments)]
    pub fn source_relation(
        relation_id: String,
        relation_version: String,
        stream_id: String,
        partition_id: u32,
        schema_fingerprint: String,
        start_offset_inclusive: u64,
        end_offset_exclusive: u64,
        event_time_watermark: Option<InputEventTimeWatermark>,
        batches: Vec<RecordBatch>,
    ) -> Self {
        Self {
            relation_id,
            relation_version,
            stream_id,
            partition_id,
            schema_fingerprint,
            start_offset_inclusive,
            end_offset_exclusive,
            event_time_watermark,
            encoding: RelationInputEncodingV1::SourceRelationV1,
            batches,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ViewOutputBatch {
    pub view_id: String,
    pub schema_fingerprint: String,
    pub batches: Vec<RecordBatch>,
}

#[derive(Clone, Debug)]
pub struct ViewOutputDelta {
    pub view_id: String,
    pub schema_fingerprint: String,
    pub delta: DeltaBatch,
}

#[derive(Clone, Debug)]
pub struct EpochCommit {
    pub logical_epoch: LogicalEpoch,
    pub idempotency_key: EpochIdempotencyKey,
    pub input_frontiers: Vec<RelationFrontier>,
    pub input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    pub output_deltas: Vec<ViewOutputDelta>,
    pub output_batches: Vec<ViewOutputBatch>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RelationFrontier {
    pub relation_id: String,
    pub relation_version: String,
    #[serde(default)]
    pub stream_id: String,
    #[serde(default)]
    pub partition_id: u32,
    pub committed_offset_exclusive: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InputEventTimeWatermark {
    pub stream_id: String,
    pub partition_id: u32,
    pub event_time_column_id: String,
    pub max_observed_event_time_ns: i64,
    pub watermark_ns: i64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InputEventTimeFrontier {
    pub relation_id: String,
    pub relation_version: String,
    pub schema_fingerprint: String,
    pub stream_id: String,
    pub partition_id: u32,
    pub event_time_column_id: String,
    pub max_observed_event_time_ns: i64,
    pub watermark_ns: i64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ViewFrontier {
    pub view_id: String,
    pub committed_epoch: LogicalEpoch,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DurableStateRoot {
    pub object_key: String,
    pub content_hash: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeCheckpoint {
    pub identity: StandingProgramIdentity,
    pub logical_epoch: LogicalEpoch,
    pub input_frontiers: Vec<RelationFrontier>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    pub output_frontiers: Vec<ViewFrontier>,
    pub checkpoint_codec_identity: String,
    pub state_root: DurableStateRoot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_payload: Option<RuntimeCheckpointStatePayload>,
    pub output_manifest_refs: Vec<String>,
    pub owner_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_coverage: Option<RuntimeCheckpointInputCoverageV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub causal_cut: Option<CausalCutV1>,
}

pub const RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1: u32 = 1;
pub const CAUSAL_CUT_SCHEMA_VERSION_V1: u32 = 1;
const CAUSAL_CUT_DIGEST_DOMAIN_V1: &str = "velorix-causal-cut-v1";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeCheckpointInputCoverageV1 {
    pub schema_version: u32,
    pub view_generation: u64,
    pub plan_hash: String,
    pub input_catalog_epoch: u64,
    pub relations: Vec<RuntimeCheckpointRelationCoverageV1>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeCheckpointRelationCoverageV1 {
    pub relation_id: String,
    pub relation_version: String,
    pub relation_generation: u64,
    pub schema_fingerprint: String,
    pub partitions: Vec<RuntimeCheckpointPartitionCoverageV1>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeCheckpointPartitionCoverageV1 {
    pub stream_id: String,
    pub stream_generation: u64,
    pub partition_id: u32,
    pub partition_generation: u64,
    pub covered_from_offset_inclusive: u64,
    pub processed_offset_exclusive: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CausalCutV1 {
    pub schema_version: u32,
    pub direct_source_catalog_epoch: u64,
    pub direct_source_frontiers: Vec<RuntimeCheckpointRelationCoverageV1>,
    pub direct_view_cursors: Vec<CausalViewCursorV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_input: Option<NoInputCutV1>,
}

/// The fenced publisher attests that the identified native constant checkpoint
/// was restored and found initialized. Metadata checks the bound identities.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NoInputCutV1 {
    pub tenant_id: String,
    pub program_id: String,
    pub view_id: String,
    pub view_generation: u64,
    pub plan_hash: String,
    pub output_schema_hash: String,
    pub checkpoint_content_hash: String,
    pub logical_epoch: LogicalEpoch,
}

impl NoInputCutV1 {
    pub fn validate(&self) -> Result<(), StandingProgramRuntimeError> {
        require_non_empty("no_input.tenant_id", &self.tenant_id)?;
        require_non_empty("no_input.program_id", &self.program_id)?;
        require_non_empty("no_input.view_id", &self.view_id)?;
        require_non_empty("no_input.plan_hash", &self.plan_hash)?;
        require_sha256("no_input.output_schema_hash", &self.output_schema_hash)?;
        require_sha256(
            "no_input.checkpoint_content_hash",
            &self.checkpoint_content_hash,
        )?;
        if self.view_generation == 0 || self.logical_epoch == 0 {
            return Err(invalid_causal_cut());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CausalViewCursorV1 {
    pub input_edge: String,
    pub producer_tenant_id: String,
    pub producer_program_id: String,
    pub producer_view_id: String,
    pub producer_generation: u64,
    pub output_stream: String,
    pub output_epoch: LogicalEpoch,
    pub commit_digest: String,
}

impl CausalViewCursorV1 {
    pub fn validate(&self) -> Result<(), StandingProgramRuntimeError> {
        require_non_empty("causal_cut.input_edge", &self.input_edge)?;
        require_non_empty("causal_cut.producer_tenant_id", &self.producer_tenant_id)?;
        require_non_empty("causal_cut.producer_program_id", &self.producer_program_id)?;
        require_non_empty("causal_cut.producer_view_id", &self.producer_view_id)?;
        require_non_empty("causal_cut.output_stream", &self.output_stream)?;
        require_sha256("causal_cut.commit_digest", &self.commit_digest)?;
        if self.producer_generation == 0 {
            return Err(invalid_causal_cut());
        }
        Ok(())
    }
}

impl CausalCutV1 {
    pub fn from_input_coverage(
        coverage: &RuntimeCheckpointInputCoverageV1,
        direct_view_cursors: Vec<CausalViewCursorV1>,
    ) -> Result<Self, StandingProgramRuntimeError> {
        let coverage = coverage.clone().canonicalized()?;
        Self {
            schema_version: CAUSAL_CUT_SCHEMA_VERSION_V1,
            direct_source_catalog_epoch: coverage.input_catalog_epoch,
            direct_source_frontiers: coverage.relations,
            direct_view_cursors,
            no_input: None,
        }
        .canonicalized()
    }

    pub fn canonicalized(mut self) -> Result<Self, StandingProgramRuntimeError> {
        if self.schema_version != CAUSAL_CUT_SCHEMA_VERSION_V1 {
            return Err(invalid_causal_cut());
        }
        if let Some(proof) = &self.no_input {
            proof.validate()?;
            if !self.direct_source_frontiers.is_empty()
                || !self.direct_view_cursors.is_empty()
                || self.direct_source_catalog_epoch != 0
            {
                return Err(invalid_causal_cut());
            }
            return Ok(self);
        }
        if self.direct_source_frontiers.is_empty() && self.direct_view_cursors.is_empty() {
            return Err(invalid_causal_cut());
        }
        let source_coverage = RuntimeCheckpointInputCoverageV1 {
            schema_version: RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1,
            view_generation: 1,
            plan_hash: "causal-cut-source-validation".to_string(),
            input_catalog_epoch: self.direct_source_catalog_epoch,
            relations: self.direct_source_frontiers,
        }
        .canonicalized()?;
        self.direct_source_frontiers = source_coverage.relations;
        self.direct_view_cursors.sort();
        let mut previous_edge = None;
        for cursor in &self.direct_view_cursors {
            cursor.validate()?;
            if previous_edge == Some(cursor.input_edge.as_str()) {
                return Err(invalid_causal_cut());
            }
            previous_edge = Some(cursor.input_edge.as_str());
        }
        Ok(self)
    }

    pub fn stable_digest(&self) -> Result<String, StandingProgramRuntimeError> {
        #[derive(Serialize)]
        struct DigestEnvelope<'a> {
            domain: &'static str,
            causal_cut: &'a CausalCutV1,
        }

        let canonical = self.clone().canonicalized()?;
        let bytes = serde_json::to_vec(&DigestEnvelope {
            domain: CAUSAL_CUT_DIGEST_DOMAIN_V1,
            causal_cut: &canonical,
        })
        .map_err(|_| invalid_causal_cut())?;
        Ok(sha256_hex(&bytes))
    }
}

impl RuntimeCheckpointInputCoverageV1 {
    pub fn canonicalized(mut self) -> Result<Self, StandingProgramRuntimeError> {
        if self.schema_version != RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1
            || self.view_generation == 0
        {
            return Err(invalid_input_coverage());
        }
        require_non_empty("input_coverage.plan_hash", &self.plan_hash)?;
        self.relations.sort_by(|left, right| {
            (
                &left.relation_id,
                &left.relation_version,
                left.relation_generation,
            )
                .cmp(&(
                    &right.relation_id,
                    &right.relation_version,
                    right.relation_generation,
                ))
        });
        let mut previous_relation = None;
        for relation in &mut self.relations {
            require_non_empty("input_coverage.relation_id", &relation.relation_id)?;
            require_non_empty(
                "input_coverage.relation_version",
                &relation.relation_version,
            )?;
            require_non_empty(
                "input_coverage.schema_fingerprint",
                &relation.schema_fingerprint,
            )?;
            if relation.relation_generation == 0 {
                return Err(invalid_input_coverage());
            }
            relation.partitions.sort();
            let mut previous_partition = None;
            for partition in &relation.partitions {
                require_non_empty("input_coverage.stream_id", &partition.stream_id)?;
                if partition.stream_generation == 0 || partition.partition_generation == 0 {
                    return Err(invalid_input_coverage());
                }
                if partition.covered_from_offset_inclusive > partition.processed_offset_exclusive {
                    return Err(invalid_input_coverage());
                }
                let identity = (
                    partition.stream_id.as_str(),
                    partition.stream_generation,
                    partition.partition_id,
                    partition.partition_generation,
                );
                if previous_partition == Some(identity) {
                    return Err(invalid_input_coverage());
                }
                previous_partition = Some(identity);
            }
            let identity = (
                relation.relation_id.as_str(),
                relation.relation_version.as_str(),
                relation.relation_generation,
            );
            if previous_relation == Some(identity) {
                return Err(invalid_input_coverage());
            }
            previous_relation = Some(identity);
        }
        Ok(self)
    }

    pub fn stable_hash(&self) -> Result<String, StandingProgramRuntimeError> {
        let canonical = self.clone().canonicalized()?;
        let bytes = serde_json::to_vec(&canonical).map_err(|_| invalid_input_coverage())?;
        Ok(sha256_hex(&bytes))
    }
}

fn invalid_input_coverage() -> StandingProgramRuntimeError {
    StandingProgramRuntimeError::InvalidProgramIdentity {
        field: "input_coverage",
    }
}

fn invalid_causal_cut() -> StandingProgramRuntimeError {
    StandingProgramRuntimeError::InvalidProgramIdentity {
        field: "causal_cut",
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeCheckpointStatePayload {
    pub codec_identity: String,
    pub payload: crate::arrow_state::ArrowState,
}

impl RuntimeCheckpoint {
    pub fn validate_identity(
        &self,
        expected: &StandingProgramIdentity,
    ) -> Result<(), StandingProgramRuntimeError> {
        self.identity.validate()?;
        if &self.identity != expected {
            return Err(StandingProgramRuntimeError::ProgramIdentityMismatch {
                expected_program_id: expected.program_id.clone(),
                actual_program_id: self.identity.program_id.clone(),
            });
        }
        if self.checkpoint_codec_identity != expected.checkpoint_codec_identity {
            return Err(StandingProgramRuntimeError::CheckpointCodecMismatch {
                expected: expected.checkpoint_codec_identity.clone(),
                actual: self.checkpoint_codec_identity.clone(),
            });
        }
        if let Some(payload) = &self.state_payload {
            if payload.codec_identity != expected.checkpoint_codec_identity {
                return Err(StandingProgramRuntimeError::CheckpointCodecMismatch {
                    expected: expected.checkpoint_codec_identity.clone(),
                    actual: payload.codec_identity.clone(),
                });
            }
            let actual = sha256_hex(payload.payload.as_bytes());
            if actual != self.state_root.content_hash {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "state_payload.content_hash",
                });
            }
        }
        require_non_empty("state_root.object_key", &self.state_root.object_key)?;
        require_sha256("state_root.content_hash", &self.state_root.content_hash)?;
        if let Some(coverage) = &self.input_coverage {
            coverage.stable_hash()?;
        }
        if let Some(causal_cut) = &self.causal_cut {
            let canonical_cut = causal_cut.clone().canonicalized()?;
            causal_cut.stable_digest()?;
            if let Some(proof) = &canonical_cut.no_input {
                if proof.tenant_id != self.identity.tenant_id
                    || proof.program_id != self.identity.program_id
                    || self.identity.view_ids.as_slice() != [proof.view_id.clone()]
                    || proof.output_schema_hash != self.identity.output_schema_hash
                    || proof.checkpoint_content_hash != self.state_root.content_hash
                    || proof.logical_epoch != self.logical_epoch
                    || !self.input_frontiers.is_empty()
                    || !self.input_event_time_frontiers.is_empty()
                    || self.input_coverage.is_some()
                {
                    return Err(invalid_causal_cut());
                }
            }
            if let Some(coverage) = &self.input_coverage {
                let expected = CausalCutV1::from_input_coverage(
                    coverage,
                    canonical_cut.direct_view_cursors.clone(),
                )?;
                if canonical_cut != expected {
                    return Err(invalid_causal_cut());
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScopedViewId {
    pub tenant_id: String,
    pub program_id: String,
    pub view_id: String,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotPageRequest {
    pub committed_epoch: Option<LogicalEpoch>,
    pub page_token: Option<String>,
    pub max_rows: Option<usize>,
}

#[derive(Clone, Debug)]
pub struct MaterializedViewPage {
    pub view: ScopedViewId,
    pub logical_epoch: LogicalEpoch,
    pub schema_fingerprint: String,
    pub batches: Vec<RecordBatch>,
    pub next_page_token: Option<String>,
}

#[derive(Clone, Debug)]
pub struct MaterializedViewSqlPage {
    pub view: ScopedViewId,
    pub logical_epoch: LogicalEpoch,
    pub rows: Vec<Value>,
    pub next_page_token: Option<String>,
}

/// Immutable, content-addressed accumulator object owned by a runtime.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EventTimeStateRef {
    pub window_key: String,
    pub logical_epoch: LogicalEpoch,
    pub state_root: DurableStateRoot,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventTimeStateObject {
    pub reference: EventTimeStateRef,
    pub payload: crate::arrow_state::ArrowState,
}

/// `reference: None` requires complete retained-source replay through `logical_epoch`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventTimeStateRequest {
    pub window_key: String,
    pub logical_epoch: LogicalEpoch,
    pub reference: Option<EventTimeStateRef>,
}

/// Internal demand replay control. Readiness is proof supplied by the caller;
/// it does not authorize advancing durable source coverage or expiring state.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub enum DemandFrontierMode {
    /// Stable across budgets, restart, and cut extension (generation + plan).
    /// Readiness comes from authenticated source evidence; output remains
    /// speculative until the API certifies scope coverage. An empty vector
    /// leaves existing readiness unchanged (initially the committed watermark).
    Defer {
        replay_id: String,
        output_readiness: Vec<InputEventTimeFrontier>,
    },
    /// No rows are reapplied. The caller proves complete captured coverage;
    /// runtime verifies these frontiers match its private replay state.
    Install {
        replay_id: String,
        input_frontiers: Vec<RelationFrontier>,
        input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    },
}

pub trait StandingProgramRuntime {
    fn program_identity(&self) -> &StandingProgramIdentity;

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }

    fn input_schemas(&self) -> Vec<RelationSchema>;

    fn output_schemas(&self) -> Vec<RelationSchema>;

    fn logical_epoch(&self) -> LogicalEpoch;

    /// Validate event-time corrections before persisting source input.
    /// The caller must hold its ingest lock through validation, persistence and apply.
    fn validate_event_time_corrections(
        &self,
        inputs: &[RelationInputBatch],
    ) -> Result<(), StandingProgramRuntimeError> {
        let _ = inputs;
        Ok(())
    }

    /// Load only these accumulators before apply, under the caller's ingest lock.
    fn event_time_state_requests(
        &self,
        inputs: &[RelationInputBatch],
    ) -> Result<Vec<EventTimeStateRequest>, StandingProgramRuntimeError> {
        let _ = inputs;
        Ok(Vec::new())
    }

    fn hydrate_event_time_state(
        &mut self,
        request: &EventTimeStateRequest,
        payload: &crate::arrow_state::ArrowState,
    ) -> Result<(), StandingProgramRuntimeError> {
        let _ = (request, payload);
        Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "event_time_state_hydration_unsupported",
        })
    }

    /// Migration only: replay complete retained inputs through the requested epoch.
    /// The runtime accumulates only the requested window, without advancing frontiers.
    fn reconstruct_event_time_state(
        &mut self,
        request: &EventTimeStateRequest,
        inputs: &[RelationInputBatch],
    ) -> Result<(), StandingProgramRuntimeError> {
        let _ = (request, inputs);
        Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "event_time_state_reconstruction_unsupported",
        })
    }

    /// Persist these immutable objects asynchronously before acknowledging eviction.
    fn export_event_time_state(
        &self,
    ) -> Result<Vec<EventTimeStateObject>, StandingProgramRuntimeError> {
        Ok(Vec::new())
    }

    /// Stage already-durable refs in the next checkpoint while retaining hot rows.
    fn stage_event_time_state(
        &mut self,
        references: &[EventTimeStateRef],
    ) -> Result<(), StandingProgramRuntimeError> {
        if references.is_empty() {
            Ok(())
        } else {
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "event_time_state_staging_unsupported",
            })
        }
    }

    /// Evict staged rows after the checkpoint containing these refs is published.
    /// The caller guarantees durable checkpoint publication. Stale refs fail atomically.
    fn acknowledge_event_time_state(
        &mut self,
        references: &[EventTimeStateRef],
    ) -> Result<(), StandingProgramRuntimeError> {
        if references.is_empty() {
            Ok(())
        } else {
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "event_time_state_eviction_unsupported",
            })
        }
    }

    fn apply_changes(
        &mut self,
        logical_epoch: LogicalEpoch,
        idempotency_key: EpochIdempotencyKey,
        input_changes: Vec<RelationInputBatch>,
    ) -> Result<EpochCommit, StandingProgramRuntimeError>;

    /// Apply an epoch for consumers that only need changes and frontiers.
    /// Implementations may avoid constructing full output snapshots. The state,
    /// checkpoints, deltas and failure/idempotency semantics are unchanged.
    fn apply_changes_delta_only(
        &mut self,
        logical_epoch: LogicalEpoch,
        idempotency_key: EpochIdempotencyKey,
        input_changes: Vec<RelationInputBatch>,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        let mut commit = self.apply_changes(logical_epoch, idempotency_key, input_changes)?;
        commit.output_batches.clear();
        Ok(commit)
    }

    /// Demand callers retain their coverage proof until installation. Families
    /// without event-time state keep their existing application semantics.
    fn apply_demand_changes_delta_only(
        &mut self,
        logical_epoch: LogicalEpoch,
        idempotency_key: EpochIdempotencyKey,
        input_changes: Vec<RelationInputBatch>,
        mode: DemandFrontierMode,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        let _ = mode;
        self.apply_changes_delta_only(logical_epoch, idempotency_key, input_changes)
    }

    fn materialized_view_page(
        &self,
        view: ScopedViewId,
        page: SnapshotPageRequest,
    ) -> Result<MaterializedViewPage, StandingProgramRuntimeError>;

    fn materialized_view_sql_page(
        &self,
        view: ScopedViewId,
        sql: String,
        page: SnapshotPageRequest,
    ) -> Result<MaterializedViewSqlPage, StandingProgramRuntimeError> {
        let _ = (view, sql, page);
        Err(StandingProgramRuntimeError::ExternalRuntime {
            reason: "standing runtime does not support SQL pushdown queries".to_string(),
        })
    }

    fn checkpoint(&self) -> Result<RuntimeCheckpoint, StandingProgramRuntimeError>;

    /// Return a lightweight checkpoint header without serializing accumulated
    /// operator state, enabling incremental delta checkpointing.
    fn checkpoint_header_for_delta(
        &self,
        state_content_hash: String,
        include_live_output: bool,
    ) -> Result<Option<DeltaCheckpointHeader>, StandingProgramRuntimeError> {
        let _ = (state_content_hash, include_live_output);
        Ok(None)
    }

    fn restore(checkpoint: RuntimeCheckpoint) -> Result<Self, StandingProgramRuntimeError>
    where
        Self: Sized;
}

/// Lightweight checkpoint header and optional live output returned when a
/// runtime supports incremental delta checkpointing without full state export.
#[derive(Clone, Debug)]
pub struct DeltaCheckpointHeader {
    pub checkpoint: RuntimeCheckpoint,
    pub runtime_kind: String,
    pub output_schema: RelationSchema,
    pub live_bag_output: Option<DeltaBatch>,
    pub live_keyed_output: Option<DeltaBatch>,
    pub keyed_plan_json: Option<serde_json::Value>,
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum StandingProgramRuntimeError {
    #[error("invalid standing program identity field: {field}")]
    InvalidProgramIdentity { field: &'static str },
    #[error("invalid standing program identity field: {field}")]
    InvalidProgramIdentityDynamic { field: Cow<'static, str> },
    #[error("unsupported native code policy: {reason}")]
    UnsupportedNativeCodePolicy { reason: String },
    #[error("standing program identity mismatch: expected={expected_program_id}, actual={actual_program_id}")]
    ProgramIdentityMismatch {
        expected_program_id: String,
        actual_program_id: String,
    },
    #[error("standing program checkpoint codec mismatch: expected={expected}, actual={actual}")]
    CheckpointCodecMismatch { expected: String, actual: String },
    #[error("logical epoch must increase monotonically: current={current}, attempted={attempted}")]
    NonMonotonicLogicalEpoch {
        current: LogicalEpoch,
        attempted: LogicalEpoch,
    },
    #[error("idempotency key `{idempotency_key}` was already applied at epoch {first_epoch}, cannot apply at epoch {attempted_epoch}")]
    IdempotencyKeyConflict {
        idempotency_key: String,
        first_epoch: LogicalEpoch,
        attempted_epoch: LogicalEpoch,
    },
    #[error("committed epoch {requested} is unavailable; current materialized epoch is {current}")]
    UnavailableCommittedEpoch {
        requested: LogicalEpoch,
        current: LogicalEpoch,
    },
    #[error("unknown standing program view `{view_id}`")]
    UnknownView { view_id: String },
    #[error("external standing runtime error: {reason}")]
    ExternalRuntime { reason: String },
    #[error("Overflow while rounding {data_type}")]
    IntegerRoundOverflow { data_type: String },
    #[error("integer overflow in ABS for {data_type}")]
    IntegerAbsOverflow { data_type: String },
    #[error("integer arithmetic overflow")]
    IntegerArithmeticOverflow,
    #[error("integer division by zero")]
    IntegerDivisionByZero,
    #[error("zero raised to a negative power is undefined")]
    ZeroToNegativePower,
    #[error("{function} requested length {target} too large for Arrow Utf8")]
    ScalarUtf8OffsetOverflow {
        function: &'static str,
        target: usize,
    },
}

fn require_non_empty(field: &'static str, value: &str) -> Result<(), StandingProgramRuntimeError> {
    if value.trim().is_empty() {
        Err(StandingProgramRuntimeError::InvalidProgramIdentity { field })
    } else {
        Ok(())
    }
}

fn require_sha256(field: &'static str, value: &str) -> Result<(), StandingProgramRuntimeError> {
    let Some(hex) = value.strip_prefix("sha256:") else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity { field });
    };
    if hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        Ok(())
    } else {
        Err(StandingProgramRuntimeError::InvalidProgramIdentity { field })
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!(
        "sha256:{}",
        hasher
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    )
}

#[cfg(test)]
mod no_input_cut_tests {
    use super::*;

    #[test]
    fn explicit_proof_rejects_empty_implicit_mixed_and_invalid_identity() {
        let proof = NoInputCutV1 {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            view_generation: 1,
            plan_hash: "plan".into(),
            output_schema_hash: format!("sha256:{}", "1".repeat(64)),
            checkpoint_content_hash: format!("sha256:{}", "2".repeat(64)),
            logical_epoch: 1,
        };
        let cut = CausalCutV1 {
            schema_version: CAUSAL_CUT_SCHEMA_VERSION_V1,
            direct_source_catalog_epoch: 0,
            direct_source_frontiers: vec![],
            direct_view_cursors: vec![],
            no_input: Some(proof.clone()),
        };
        assert!(cut.clone().canonicalized().is_ok());
        assert!(cut.stable_digest().is_ok());
        let mut invalid = cut.clone();
        invalid.no_input = None;
        assert_eq!(
            invalid.canonicalized().unwrap_err(),
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "causal_cut"
            }
        );
        let mut invalid = cut.clone();
        invalid.direct_source_catalog_epoch = 1;
        assert_eq!(
            invalid.canonicalized().unwrap_err(),
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "causal_cut"
            }
        );
        let mut invalid = cut.clone();
        invalid.direct_view_cursors.push(CausalViewCursorV1 {
            input_edge: "edge".into(),
            producer_tenant_id: "tenant".into(),
            producer_program_id: "producer".into(),
            producer_view_id: "view".into(),
            producer_generation: 1,
            output_stream: "output".into(),
            output_epoch: 1,
            commit_digest: format!("sha256:{}", "3".repeat(64)),
        });
        assert_eq!(
            invalid.canonicalized().unwrap_err(),
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "causal_cut"
            }
        );
        let mut invalid = cut.clone();
        invalid.no_input.as_mut().unwrap().logical_epoch = 0;
        assert_eq!(
            invalid.canonicalized().unwrap_err(),
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "causal_cut"
            }
        );
        let mut invalid = cut.clone();
        invalid.no_input.as_mut().unwrap().view_generation = 0;
        assert_eq!(
            invalid.canonicalized().unwrap_err(),
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "causal_cut"
            }
        );
        let mut invalid = cut;
        invalid.no_input.as_mut().unwrap().checkpoint_content_hash = "bad".into();
        assert_eq!(
            invalid.canonicalized().unwrap_err(),
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "no_input.checkpoint_content_hash"
            }
        );
        let coverage = RuntimeCheckpointInputCoverageV1 {
            schema_version: RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1,
            view_generation: 1,
            plan_hash: "plan".into(),
            input_catalog_epoch: 0,
            relations: vec![],
        };
        assert_eq!(
            CausalCutV1::from_input_coverage(&coverage, vec![]).unwrap_err(),
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "causal_cut"
            }
        );
    }
}
