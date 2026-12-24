use serde::{Deserialize, Serialize};

use velorix_core::standing_program::{CausalViewCursorV1, NoInputCutV1};
use velorix_core::view_contract::{validate_materialized_standing_view_spec, StandingViewSpec};

use crate::{
    require_non_empty, CaptureIngestSourceCutRequest, IngestSourceCutV1,
    IngestSourceRelationIdentityV1, MetaStoreError, StandingRuntimeCheckpointPointer,
    StandingRuntimeOwnerToken,
};

pub const VIEW_BOOTSTRAP_CONTROL_SCHEMA_VERSION_V1: u32 = 1;
pub const INITIAL_VIEW_BOOTSTRAP_GENERATION: u64 = 1;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum ViewBootstrapLifecycleV1 {
    Bootstrapping,
    Active,
}

/// A view-on-view dependency edge declared at consumer admission. The full
/// durable edge (including the bootstrap cursor) is persisted on the
/// consumer's active view record; this compact identity is recorded with the
/// bootstrap control so the authoritative metadata knows the view consumes
/// producer output rather than direct source ingest.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BeginViewDependencyEdgeV1 {
    pub edge_id: String,
    pub producer_program_id: String,
    pub producer_view_id: String,
    pub producer_generation: u64,
    pub producer_plan_hash: String,
    pub input_relation_id: String,
    pub input_relation_version: String,
    pub output_stream_id: String,
    pub output_schema_hash: String,
    pub key_descriptor_hash: String,
    pub delta_codec_identity: String,
    pub frontier_kind: String,
    /// None retains a declared edge; first fenced checkpoint progress pins its cut.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bootstrap_cursor: Option<CausalViewCursorV1>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BeginViewBootstrapRequest {
    pub tenant_id: String,
    pub program_id: String,
    pub view_id: String,
    pub plan_hash: String,
    pub view_spec_json: Vec<u8>,
    pub relations: Vec<IngestSourceRelationIdentityV1>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub view_inputs: Vec<BeginViewDependencyEdgeV1>,
    /// Graph revision the admission observed; the authoritative store bumps
    /// the tenant graph revision atomically with the bootstrap record and
    /// rejects the request with Conflict when the revision moved. Zero skips
    /// the gate (views without published-view inputs do not touch the graph).
    #[serde(default)]
    pub expected_graph_revision: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ViewBootstrapControlV1 {
    pub schema_version: u32,
    pub tenant_id: String,
    pub program_id: String,
    pub view_id: String,
    pub bootstrap_generation: u64,
    pub plan_hash: String,
    pub view_spec_json: Vec<u8>,
    pub lifecycle: ViewBootstrapLifecycleV1,
    pub bootstrap_cut: IngestSourceCutV1,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activation_cut: Option<IngestSourceCutV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_checkpoint: Option<StandingRuntimeCheckpointPointer>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub view_inputs: Vec<BeginViewDependencyEdgeV1>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FixViewBootstrapActivationCutRequest {
    pub tenant_id: String,
    pub program_id: String,
    pub view_id: String,
    pub bootstrap_generation: u64,
    pub plan_hash: String,
    pub owner: StandingRuntimeOwnerToken,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FixViewBootstrapActivationCutOutcome {
    Fixed(ViewBootstrapControlV1),
    Duplicate(ViewBootstrapControlV1),
    Conflict,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PromoteViewBootstrapRequest {
    pub tenant_id: String,
    pub program_id: String,
    pub view_id: String,
    pub bootstrap_generation: u64,
    pub plan_hash: String,
    pub checkpoint: StandingRuntimeCheckpointPointer,
    pub owner: StandingRuntimeOwnerToken,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum PromoteViewBootstrapOutcome {
    Promoted(ViewBootstrapControlV1),
    Duplicate(ViewBootstrapControlV1),
    Conflict,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BeginViewBootstrapOutcome {
    Created(ViewBootstrapControlV1),
    Duplicate(ViewBootstrapControlV1),
    Conflict,
}

impl BeginViewBootstrapRequest {
    pub(crate) fn validate(&self) -> Result<(), MetaStoreError> {
        require_non_empty("tenant_id", &self.tenant_id)?;
        require_non_empty("program_id", &self.program_id)?;
        require_non_empty("view_id", &self.view_id)?;
        require_non_empty("plan_hash", &self.plan_hash)?;
        if self.view_spec_json.is_empty() {
            return Err(MetaStoreError::EmptyField {
                field: "view_spec_json",
            });
        }
        if self.relations.is_empty() && self.view_inputs.is_empty() {
            validate_no_input_spec(&self.view_spec_json, &self.view_id, &self.plan_hash)?;
        }
        CaptureIngestSourceCutRequest {
            relations: self.relations.clone(),
        }
        .validate()?;
        let mut seen_edges = std::collections::BTreeSet::new();
        for edge in &self.view_inputs {
            require_non_empty("view_inputs.edge_id", &edge.edge_id)?;
            require_non_empty("view_inputs.producer_program_id", &edge.producer_program_id)?;
            require_non_empty("view_inputs.producer_view_id", &edge.producer_view_id)?;
            require_non_empty("view_inputs.producer_plan_hash", &edge.producer_plan_hash)?;
            require_non_empty("view_inputs.input_relation_id", &edge.input_relation_id)?;
            require_non_empty(
                "view_inputs.input_relation_version",
                &edge.input_relation_version,
            )?;
            require_non_empty("view_inputs.output_stream_id", &edge.output_stream_id)?;
            require_non_empty("view_inputs.output_schema_hash", &edge.output_schema_hash)?;
            require_non_empty("view_inputs.key_descriptor_hash", &edge.key_descriptor_hash)?;
            require_non_empty(
                "view_inputs.delta_codec_identity",
                &edge.delta_codec_identity,
            )?;
            require_non_empty("view_inputs.frontier_kind", &edge.frontier_kind)?;
            if edge.producer_generation == 0 {
                return Err(MetaStoreError::IntegerOutOfRange {
                    field: "view_inputs.producer_generation",
                    value: edge.producer_generation,
                });
            }
            if let Some(cursor) = &edge.bootstrap_cursor {
                cursor.validate().map_err(|_| MetaStoreError::EmptyField {
                    field: "view_inputs.bootstrap_cursor",
                })?;
                if cursor.input_edge != edge.edge_id
                    || cursor.producer_tenant_id != self.tenant_id
                    || cursor.producer_program_id != edge.producer_program_id
                    || cursor.producer_view_id != edge.producer_view_id
                    || cursor.producer_generation != edge.producer_generation
                    || cursor.output_stream != edge.output_stream_id
                {
                    return Err(MetaStoreError::EmptyField {
                        field: "view_inputs.bootstrap_cursor.identity",
                    });
                }
            }
            if !seen_edges.insert(edge.edge_id.as_str()) {
                return Err(MetaStoreError::DuplicateSourceCutRelation {
                    relation_id: edge.edge_id.clone(),
                    relation_version: String::new(),
                });
            }
        }
        Ok(())
    }

    pub(crate) fn matches(&self, control: &ViewBootstrapControlV1) -> bool {
        self.tenant_id == control.tenant_id
            && self.program_id == control.program_id
            && self.view_id == control.view_id
            && self.plan_hash == control.plan_hash
            && self.view_spec_json == control.view_spec_json
            && self.relations
                == control
                    .bootstrap_cut
                    .relations
                    .iter()
                    .map(|cut| cut.relation.clone())
                    .collect::<Vec<_>>()
            && self.view_inputs == control.view_inputs
    }
}

fn validate_no_input_spec(
    bytes: &[u8],
    view_id: &str,
    plan_hash: &str,
) -> Result<StandingViewSpec, MetaStoreError> {
    let spec: StandingViewSpec = serde_json::from_slice(bytes)
        .map_err(|error| MetaStoreError::Serialization(error.to_string()))?;
    validate_materialized_standing_view_spec(&spec)
        .map_err(|error| MetaStoreError::Serialization(error.to_string()))?;
    if !spec.input_relations.is_empty() || spec.view_id != view_id {
        return Err(MetaStoreError::Serialization(
            "invalid no-input view identity".into(),
        ));
    }
    let [output] = spec.output_relations.as_slice() else {
        return Err(MetaStoreError::Serialization(
            "invalid no-input output".into(),
        ));
    };
    if output.relation_id != view_id {
        return Err(MetaStoreError::Serialization(
            "invalid no-input output identity".into(),
        ));
    }
    let plan = velorix_core::view_plan::lower_supported_sql_to_logical_plan(&spec.sql, &[], output)
        .map_err(|error| MetaStoreError::Serialization(error.to_string()))?;
    if plan.plan_hash.as_deref() != Some(plan_hash) {
        return Err(MetaStoreError::Serialization(
            "invalid no-input plan hash".into(),
        ));
    }
    Ok(spec)
}

pub(crate) fn no_input_proof_matches(
    proof: &NoInputCutV1,
    checkpoint: &StandingRuntimeCheckpointPointer,
    control: &ViewBootstrapControlV1,
) -> bool {
    let Ok(spec) = validate_no_input_spec(
        &control.view_spec_json,
        &control.view_id,
        &control.plan_hash,
    ) else {
        return false;
    };
    let Ok(output_bytes) = serde_json::to_vec(&[&spec.output_relations[0]]) else {
        return false;
    };
    proof.validate().is_ok()
        && control.bootstrap_cut.relations.is_empty()
        && control.view_inputs.is_empty()
        && checkpoint.input_coverage.is_none()
        && checkpoint.published_input_bootstrap.is_none()
        && proof.tenant_id == control.tenant_id
        && proof.program_id == control.program_id
        && proof.view_id == control.view_id
        && proof.view_generation == control.bootstrap_generation
        && proof.plan_hash == control.plan_hash
        && proof.output_schema_hash == velorix_core::view_contract::stable_bytes_hash(&output_bytes)
        && proof.tenant_id == checkpoint.tenant_id
        && proof.program_id == checkpoint.program_id
        && proof.view_id == checkpoint.view_id
        && proof.view_generation == checkpoint.bootstrap_generation
        && proof.plan_hash == checkpoint.plan_hash
        && proof.checkpoint_content_hash == checkpoint.content_hash
        && proof.logical_epoch == checkpoint.logical_epoch
}

impl FixViewBootstrapActivationCutRequest {
    pub(crate) fn validate(&self) -> Result<(), MetaStoreError> {
        validate_activation_scope(
            &self.tenant_id,
            &self.program_id,
            &self.view_id,
            self.bootstrap_generation,
            &self.plan_hash,
        )?;
        self.owner.validate()
    }
}

impl PromoteViewBootstrapRequest {
    pub(crate) fn validate(&self) -> Result<(), MetaStoreError> {
        validate_activation_scope(
            &self.tenant_id,
            &self.program_id,
            &self.view_id,
            self.bootstrap_generation,
            &self.plan_hash,
        )?;
        self.owner.validate()?;
        self.checkpoint.validate()
    }
}

fn validate_activation_scope(
    tenant_id: &str,
    program_id: &str,
    view_id: &str,
    bootstrap_generation: u64,
    plan_hash: &str,
) -> Result<(), MetaStoreError> {
    require_non_empty("tenant_id", tenant_id)?;
    require_non_empty("program_id", program_id)?;
    require_non_empty("view_id", view_id)?;
    require_non_empty("plan_hash", plan_hash)?;
    if bootstrap_generation == 0 {
        return Err(MetaStoreError::IntegerOutOfRange {
            field: "bootstrap_generation",
            value: bootstrap_generation,
        });
    }
    Ok(())
}

pub(crate) fn bootstrap_control(
    request: BeginViewBootstrapRequest,
    bootstrap_cut: IngestSourceCutV1,
) -> ViewBootstrapControlV1 {
    ViewBootstrapControlV1 {
        schema_version: VIEW_BOOTSTRAP_CONTROL_SCHEMA_VERSION_V1,
        tenant_id: request.tenant_id,
        program_id: request.program_id,
        view_id: request.view_id,
        bootstrap_generation: INITIAL_VIEW_BOOTSTRAP_GENERATION,
        plan_hash: request.plan_hash,
        view_spec_json: request.view_spec_json,
        lifecycle: ViewBootstrapLifecycleV1::Bootstrapping,
        bootstrap_cut,
        activation_cut: None,
        active_checkpoint: None,
        view_inputs: request.view_inputs,
    }
}

pub(crate) fn checkpoint_covers_source_cut(
    checkpoint: &StandingRuntimeCheckpointPointer,
    cut: &IngestSourceCutV1,
) -> bool {
    if checkpoint.no_input_cut.is_some() {
        return false;
    }
    let Some(coverage) = checkpoint.input_coverage.as_ref() else {
        return false;
    };
    // Unrelated source ingests also advance the global catalog epoch. Exact
    // relation identity and partition coverage below establish completeness.
    cut.relations.iter().all(|cut_relation| {
        coverage.relations.iter().any(|covered_relation| {
            covered_relation.relation_id == cut_relation.relation.relation_id
                && covered_relation.relation_version == cut_relation.relation.relation_version
                && covered_relation.relation_generation == cut_relation.relation.relation_generation
                && covered_relation.schema_fingerprint == cut_relation.relation.schema_fingerprint
                && cut_relation.partitions.iter().all(|cut_partition| {
                    covered_relation.partitions.iter().any(|covered_partition| {
                        covered_partition.stream_id == cut_partition.stream_id
                            && covered_partition.stream_generation
                                == cut_partition.stream_generation
                            && covered_partition.partition_id == cut_partition.partition_id
                            && covered_partition.partition_generation
                                == cut_partition.partition_generation
                            && covered_partition.covered_from_offset_inclusive
                                == cut_partition.base_offset_inclusive
                            && covered_partition.processed_offset_exclusive
                                >= cut_partition.committed_offset_exclusive
                    })
                })
        })
    })
}

pub(crate) fn checkpoint_covers_control(
    checkpoint: &StandingRuntimeCheckpointPointer,
    cut: &IngestSourceCutV1,
    control: &ViewBootstrapControlV1,
) -> bool {
    if control.bootstrap_cut.relations.is_empty() && control.view_inputs.is_empty() {
        return cut.relations.is_empty()
            && checkpoint
                .no_input_cut
                .as_ref()
                .is_some_and(|proof| no_input_proof_matches(proof, checkpoint, control));
    }
    checkpoint_covers_source_cut(checkpoint, cut)
}

pub(crate) fn source_cut_covers(
    candidate: &IngestSourceCutV1,
    required: &IngestSourceCutV1,
) -> bool {
    candidate.input_catalog_epoch >= required.input_catalog_epoch
        && required.relations.iter().all(|required_relation| {
            candidate.relations.iter().any(|candidate_relation| {
                candidate_relation.relation == required_relation.relation
                    && required_relation
                        .partitions
                        .iter()
                        .all(|required_partition| {
                            candidate_relation
                                .partitions
                                .iter()
                                .any(|candidate_partition| {
                                    candidate_partition.stream_id == required_partition.stream_id
                                        && candidate_partition.stream_generation
                                            == required_partition.stream_generation
                                        && candidate_partition.partition_id
                                            == required_partition.partition_id
                                        && candidate_partition.partition_generation
                                            == required_partition.partition_generation
                                        && candidate_partition.base_offset_inclusive
                                            == required_partition.base_offset_inclusive
                                        && candidate_partition.committed_offset_exclusive
                                            >= required_partition.committed_offset_exclusive
                                })
                        })
            })
        })
}

#[cfg(test)]
mod tests {
    use velorix_core::standing_program::{
        RuntimeCheckpointInputCoverageV1, RuntimeCheckpointPartitionCoverageV1,
        RuntimeCheckpointRelationCoverageV1, RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1,
    };

    use super::*;
    use crate::{IngestSourcePartitionCutV1, IngestSourceRelationCutV1};

    #[tokio::test]
    async fn no_input_control_checks_spec_and_every_proof_binding() {
        use velorix_core::view_contract::{
            ColumnSchema, RelationSchema, SqlDataType, SqlDialect, SqlSourceKind, StandingViewShape,
        };
        let output = RelationSchema {
            relation_id: "view".into(),
            relation_name: "view".into(),
            relation_version: "v1".into(),
            schema_fingerprint: format!("sha256:{}", "a".repeat(64)),
            columns: vec![ColumnSchema {
                name: "n".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            }],
            primary_key: vec![],
        };
        let spec = StandingViewSpec {
            view_id: "view".into(),
            sql: "SELECT 1 AS n".into(),
            dialect: SqlDialect::VelorixSql,
            source_kind: SqlSourceKind::StandingView,
            input_relations: vec![],
            output_relations: vec![output.clone()],
            shape: StandingViewShape {
                is_materialized: true,
                multi_input: false,
                multi_output: false,
            },
        };
        let plan =
            velorix_core::view_plan::lower_supported_sql_to_logical_plan(&spec.sql, &[], &output)
                .unwrap();
        let request = BeginViewBootstrapRequest {
            tenant_id: "default".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            plan_hash: plan.plan_hash.unwrap(),
            view_spec_json: serde_json::to_vec(&spec).unwrap(),
            relations: vec![],
            view_inputs: vec![],
            expected_graph_revision: 0,
        };
        request.validate().unwrap();
        let mut invalid = request.clone();
        invalid.plan_hash.push('x');
        assert!(invalid.validate().is_err());
        invalid = request.clone();
        invalid.view_spec_json = b"{}".to_vec();
        assert!(invalid.validate().is_err());
        let empty_cut = IngestSourceCutV1 {
            schema_version: 1,
            input_catalog_epoch: 0,
            relations: vec![],
        };
        let control = bootstrap_control(request, empty_cut.clone());
        let mut pointer = pointer();
        pointer.input_coverage = None;
        pointer.coverage_hash.clear();
        pointer.bootstrap_generation = 1;
        pointer.plan_hash = control.plan_hash.clone();
        let proof = NoInputCutV1 {
            tenant_id: pointer.tenant_id.clone(),
            program_id: pointer.program_id.clone(),
            view_id: pointer.view_id.clone(),
            view_generation: 1,
            plan_hash: pointer.plan_hash.clone(),
            output_schema_hash: velorix_core::view_contract::stable_bytes_hash(
                &serde_json::to_vec(&[&output]).unwrap(),
            ),
            checkpoint_content_hash: pointer.content_hash.clone(),
            logical_epoch: pointer.logical_epoch,
        };
        assert!(!checkpoint_covers_control(&pointer, &empty_cut, &control));
        pointer.no_input_cut = Some(proof.clone());
        assert!(checkpoint_covers_control(&pointer, &empty_cut, &control));
        for field in 0..4 {
            let mut bad = pointer.clone();
            let proof = bad.no_input_cut.as_mut().unwrap();
            match field {
                0 => proof.view_generation += 1,
                1 => proof.logical_epoch += 1,
                2 => proof.plan_hash.push('x'),
                _ => proof.output_schema_hash.push('x'),
            }
            assert!(!checkpoint_covers_control(&bad, &empty_cut, &control));
        }
        let mut bad = pointer.clone();
        bad.input_coverage = Some(RuntimeCheckpointInputCoverageV1 {
            schema_version: RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1,
            view_generation: 1,
            plan_hash: control.plan_hash.clone(),
            input_catalog_epoch: 0,
            relations: vec![],
        });
        assert!(!checkpoint_covers_control(&bad, &empty_cut, &control));

        // A pointer published before this bootstrap must not be accepted as a
        // duplicate after the no-input control makes its proof mandatory.
        use crate::{
            AcquireStandingRuntimeOwnerOutcome, AcquireStandingRuntimeOwnerRequest,
            InMemoryMetaStore, MetaStore, PublishStandingRuntimeCheckpointOutcome,
            PublishStandingRuntimeCheckpointRequest, StandingRuntimeOwnerToken,
        };
        let store = InMemoryMetaStore::default();
        let claim = match store
            .acquire_standing_runtime_owner(AcquireStandingRuntimeOwnerRequest {
                tenant_id: "default".into(),
                program_id: "program".into(),
                view_id: "view".into(),
                owner_id: "owner".into(),
                ttl_ms: 30_000,
            })
            .await
            .unwrap()
        {
            AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => claim,
            other => panic!("{other:?}"),
        };
        let owner = StandingRuntimeOwnerToken {
            tenant_id: claim.tenant_id,
            program_id: claim.program_id,
            view_id: claim.view_id,
            owner_id: claim.owner_id,
            owner_epoch: claim.owner_epoch,
        };
        let mut old = bad.clone();
        old.no_input_cut = None;
        old.input_coverage = None;
        old.coverage_hash.clear();
        old.bootstrap_generation = 0;
        old.plan_hash.clear();
        old.previous_checkpoint_key.clear();
        old.previous_manifest_hash.clear();
        let publish = PublishStandingRuntimeCheckpointRequest {
            expected_previous: None,
            candidate: old,
            owner: owner.clone(),
            expected_relation_source_cuts: None,
        };
        assert_eq!(
            store
                .publish_standing_runtime_checkpoint(publish.clone())
                .await
                .unwrap(),
            PublishStandingRuntimeCheckpointOutcome::Published
        );
        store
            .inner
            .write()
            .await
            .view_bootstraps
            .insert(("default".into(), "program".into(), "view".into()), control);
        assert_eq!(
            store
                .publish_standing_runtime_checkpoint(publish)
                .await
                .unwrap(),
            PublishStandingRuntimeCheckpointOutcome::Conflict
        );
        let mut forged = pointer.clone();
        forged.no_input_cut.as_mut().unwrap().logical_epoch += 1;
        for candidate in [forged, bad] {
            store
                .inner
                .write()
                .await
                .standing_runtime_checkpoints
                .insert(
                    ("default".into(), "program".into(), "view".into()),
                    candidate.clone(),
                );
            assert!(store
                .publish_standing_runtime_checkpoint(PublishStandingRuntimeCheckpointRequest {
                    expected_previous: None,
                    candidate,
                    owner: owner.clone(),
                    expected_relation_source_cuts: None,
                })
                .await
                .is_err());
        }
    }

    fn cut() -> IngestSourceCutV1 {
        IngestSourceCutV1 {
            schema_version: 1,
            input_catalog_epoch: 7,
            relations: vec![IngestSourceRelationCutV1 {
                relation: IngestSourceRelationIdentityV1 {
                    relation_id: "orders".to_string(),
                    relation_version: "v1".to_string(),
                    relation_generation: 2,
                    schema_fingerprint: "sha256:schema".to_string(),
                },
                partitions: vec![IngestSourcePartitionCutV1 {
                    stream_id: "orders".to_string(),
                    stream_generation: 3,
                    partition_id: 4,
                    partition_generation: 5,
                    base_offset_inclusive: 10,
                    committed_offset_exclusive: 20,
                }],
            }],
        }
    }

    fn pointer() -> StandingRuntimeCheckpointPointer {
        let coverage = RuntimeCheckpointInputCoverageV1 {
            schema_version: RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1,
            view_generation: 6,
            plan_hash: "sha256:plan".to_string(),
            input_catalog_epoch: 7,
            relations: vec![RuntimeCheckpointRelationCoverageV1 {
                relation_id: "orders".to_string(),
                relation_version: "v1".to_string(),
                relation_generation: 2,
                schema_fingerprint: "sha256:schema".to_string(),
                partitions: vec![RuntimeCheckpointPartitionCoverageV1 {
                    stream_id: "orders".to_string(),
                    stream_generation: 3,
                    partition_id: 4,
                    partition_generation: 5,
                    covered_from_offset_inclusive: 10,
                    processed_offset_exclusive: 20,
                }],
            }],
        };
        let coverage_hash = coverage.stable_hash().unwrap();
        StandingRuntimeCheckpointPointer {
            no_input_cut: None,
            tenant_id: "default".to_string(),
            program_id: "program".to_string(),
            view_id: "view".to_string(),
            checkpoint_key: format!(
                "v1/standing-runtime-checkpoints/default/program/view/epochs/{:020}/sha256/{}.checkpoint.arrow",
                1,
                "a".repeat(64)
            ),
            logical_epoch: 1,
            content_hash: format!("sha256:{}", "a".repeat(64)),
            manifest_hash: format!("sha256:{}", "b".repeat(64)),
            output_manifest_refs: Vec::new(),
            bootstrap_generation: 6,
            plan_hash: "sha256:plan".to_string(),
            coverage_hash,
            input_coverage: Some(coverage),
            published_input_bootstrap: None,
            previous_checkpoint_key: String::new(),
            previous_manifest_hash: String::new(),
        }
    }

    #[test]
    fn checkpoint_coverage_requires_every_cut_identity_and_frontier() {
        let required = cut();
        let valid = pointer();
        assert!(checkpoint_covers_source_cut(&valid, &required));

        let mut cases = Vec::new();
        let mut candidate = valid.clone();
        candidate.input_coverage.as_mut().unwrap().relations[0].relation_generation = 1;
        cases.push(candidate);
        let mut candidate = valid.clone();
        candidate.input_coverage.as_mut().unwrap().relations[0].schema_fingerprint =
            "sha256:other".to_string();
        cases.push(candidate);
        let mut candidate = valid.clone();
        candidate.input_coverage.as_mut().unwrap().relations[0].partitions[0].stream_generation = 2;
        cases.push(candidate);
        let mut candidate = valid.clone();
        candidate.input_coverage.as_mut().unwrap().relations[0].partitions[0]
            .partition_generation = 4;
        cases.push(candidate);
        let mut candidate = valid.clone();
        candidate.input_coverage.as_mut().unwrap().relations[0].partitions[0]
            .covered_from_offset_inclusive = 11;
        cases.push(candidate);
        let mut candidate = valid.clone();
        candidate.input_coverage.as_mut().unwrap().relations[0].partitions[0]
            .processed_offset_exclusive = 19;
        cases.push(candidate);
        let mut candidate = valid;
        candidate.input_coverage.as_mut().unwrap().relations.clear();
        cases.push(candidate);

        for candidate in cases {
            assert!(!checkpoint_covers_source_cut(&candidate, &required));
        }
    }

    #[test]
    fn unrelated_catalog_epoch_does_not_invalidate_covered_source_cut() {
        let valid = pointer();
        let mut required = cut();
        required.input_catalog_epoch += 100;
        assert!(checkpoint_covers_source_cut(&valid, &required));
        required.relations[0].partitions[0].committed_offset_exclusive += 1;
        assert!(!checkpoint_covers_source_cut(&valid, &required));
    }

    #[test]
    fn activation_cut_must_preserve_bootstrap_identity_and_base() {
        let required = cut();
        assert!(source_cut_covers(&required, &required));

        let mut lower_catalog = required.clone();
        lower_catalog.input_catalog_epoch -= 1;
        assert!(!source_cut_covers(&lower_catalog, &required));

        let mut changed_identity = required.clone();
        changed_identity.relations[0].relation.relation_generation += 1;
        assert!(!source_cut_covers(&changed_identity, &required));

        let mut changed_base = required.clone();
        changed_base.relations[0].partitions[0].base_offset_inclusive += 1;
        assert!(!source_cut_covers(&changed_base, &required));

        let mut lower_frontier = required.clone();
        lower_frontier.relations[0].partitions[0].committed_offset_exclusive -= 1;
        assert!(!source_cut_covers(&lower_frontier, &required));
    }
}
