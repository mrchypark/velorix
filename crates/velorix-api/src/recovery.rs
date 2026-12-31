use super::*;

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct StandingRuntimeBackfillReplayOutcome {
    pub(super) applied_batches: usize,
    pub(super) remaining_batches: usize,
}

/// Proof that one immutable source publication's staged bytes were verified
/// against both the captured metadata identity and its decoded envelope.
/// This is deliberately neither serializable nor constructible from a request.
#[derive(Clone, Debug)]
pub(super) struct ValidatedRelationPublication {
    relation: IngestSourceRelationIdentityV1,
    stream_id: String,
    partition_id: u32,
    publication: RelationIngestPublicationRefV1,
}

impl ValidatedRelationPublication {
    fn new(artifact: &demand_source::DemandSourceArtifact) -> Self {
        Self {
            relation: artifact.relation.clone(),
            stream_id: artifact.stream_id.clone(),
            partition_id: artifact.partition_id,
            publication: artifact.publication.clone(),
        }
    }

    pub(super) fn matches(
        &self,
        relation: &IngestSourceRelationIdentityV1,
        stream_id: &str,
        partition_id: u32,
        publication: &RelationIngestPublicationRefV1,
    ) -> bool {
        &self.relation == relation
            && self.stream_id == stream_id
            && self.partition_id == partition_id
            && &self.publication == publication
    }
}

pub(super) fn validate_demand_source_payload(
    artifact: &demand_source::DemandSourceArtifact,
    bytes: bytes::Bytes,
) -> Result<(IngestEnvelope, ValidatedRelationPublication), ApiError> {
    if stable_bytes_hash(&bytes) != artifact.publication.object_digest
        || artifact.publication.object_digest != artifact.publication.payload_digest
    {
        return Err(ApiError::bad_request(
            "source object length or digest mismatch",
        ));
    }
    let envelope = IngestEnvelope::decode(bytes).map_err(ApiError::bad_request)?;
    let header = envelope.header();
    if header.relation_id != artifact.relation.relation_id
        || header.relation_version != artifact.relation.relation_version
        || header.schema_fingerprint != artifact.relation.schema_fingerprint
        || header.stream_id != artifact.stream_id
        || header.partition_id != artifact.partition_id
        || header.start_offset_inclusive != artifact.publication.start_offset_inclusive
        || header.end_offset_exclusive != artifact.publication.end_offset_exclusive
    {
        return Err(ApiError::bad_request("source envelope identity mismatch"));
    }
    Ok((envelope, ValidatedRelationPublication::new(artifact)))
}

/// Rebuilds the one explicitly supported legacy single-key checkpoint shape
/// from an immutable authoritative relation-wide source cut. This path is
/// startup-only and is never used by ordinary recovery/backfill.
pub(super) async fn migrate_legacy_single_key_runtime(
    state: &ApiState,
    active: &ActiveMaterializedView,
) -> Result<(), ApiError> {
    state.require_local_materialization()?;
    let identity = active_standing_runtime_identity(active).ok_or_else(|| {
        ApiError::bad_request("legacy runtime rebuild requires a standing runtime identity")
    })?;
    let runtime_binding = active.runtime.as_ref().ok_or_else(|| {
        ApiError::bad_request("legacy runtime rebuild requires a runtime binding")
    })?;
    if runtime_binding.runtime_kind != MATERIALIZED_VIEW_RUNTIME_NAME
        || !matches!(
            runtime_binding
                .logical_plan
                .as_ref()
                .map(|plan| &plan.execution),
            Some(VelorixLogicalViewExecutionV1::SingleKeySumCount { .. })
        )
    {
        return Err(ApiError::bad_request(
            "legacy runtime rebuild supports only the native single-key sum/count runtime",
        ));
    }
    if runtime_binding
        .input_bindings
        .iter()
        .any(|binding| matches!(binding, StandingInputBindingV1::PublishedView { .. }))
    {
        return Err(ApiError::bad_request(
            "legacy runtime rebuild supports direct source relations only",
        ));
    }
    let Some(meta_store) = state.meta_store.as_ref() else {
        return Err(ApiError::service_unavailable(
            "legacy runtime rebuild requires metadata service",
        ));
    };
    let Some(relation_ingest) = state.relation_ingest_config.as_ref() else {
        return Err(ApiError::service_unavailable(
            "legacy runtime rebuild requires authoritative relation ingest",
        ));
    };
    let acquired_owner = state
        .acquire_standing_runtime_owner(identity, &active.spec.view_id)
        .await?
        .ok_or_else(|| {
            ApiError::service_unavailable("legacy runtime rebuild requires owner fencing")
        })?;
    let old_record = read_latest_standing_runtime_checkpoint(state, identity, &active.spec.view_id)
        .await?
        .ok_or_else(|| ApiError::bad_request("legacy runtime rebuild checkpoint is missing"))?;
    old_record
        .checkpoint
        .validate_identity(identity)
        .map_err(ApiError::bad_request)?;
    let source_identities = active
        .spec
        .input_relations
        .iter()
        .map(|relation| IngestSourceRelationIdentityV1 {
            relation_id: relation.relation_id.clone(),
            relation_version: relation.relation_version.clone(),
            relation_generation: INGEST_SOURCE_IDENTITY_GENERATION_V1,
            schema_fingerprint: relation.schema_fingerprint.clone(),
        })
        .collect::<Vec<_>>();
    let source_cuts = meta_store
        .capture_relation_ingest_source_cuts(CaptureRelationIngestSourceCutsRequest {
            namespace: relation_ingest.namespace.clone(),
            relations: source_identities.clone(),
        })
        .await
        .map_err(meta_error_to_api)?;
    let catalogs = catalogs_for_input_bindings(state, runtime_binding).await?;
    let (input_batches, replay_checkpoints, coverage) = legacy_rebuild_batches_and_coverage(
        active,
        &old_record,
        &source_cuts,
        relation_ingest.namespace.as_str(),
        state,
    )
    .await?;
    let runtime = build_standing_runtime_for_runtime_binding(
        state,
        &active.spec,
        runtime_binding,
        &catalogs,
        &active.spec.input_relations,
        &active.spec.output_relations,
    )?
    .ok_or_else(|| ApiError::conflict("legacy runtime rebuild raced with runtime installation"))?;
    let shared_runtime = Arc::new(Mutex::new(runtime));
    let lower_bound_epoch = old_record
        .checkpoint
        .logical_epoch
        .checked_add(1)
        .ok_or_else(|| ApiError::bad_request("legacy runtime rebuild epoch overflow"))?;
    let idempotency_key = EpochIdempotencyKey::new(format!(
        "{}:legacy-rebuild:{}",
        active.spec.view_id,
        stable_bytes_hash(old_record.checkpoint_key.as_bytes())
    ))
    .map_err(ApiError::bad_request)?;
    let apply_result = apply_standing_runtime_changes_and_checkpoint_many(
        state,
        Arc::clone(&shared_runtime),
        lower_bound_epoch,
        idempotency_key,
        input_batches,
        StandingRuntimeBudgetLimits::from_state(state),
    )
    .await?;
    if apply_result.checkpoint.logical_epoch <= old_record.checkpoint.logical_epoch {
        return Err(ApiError::bad_request(
            "legacy runtime rebuild did not advance the checkpoint epoch",
        ));
    }
    validate_legacy_rebuild_frontiers(&apply_result.checkpoint, &coverage)?;
    let owner = state
        .acquire_standing_runtime_owner(identity, &active.spec.view_id)
        .await?
        .ok_or_else(|| {
            ApiError::service_unavailable("legacy runtime rebuild owner lease expired")
        })?;
    if owner != acquired_owner {
        return Err(ApiError::conflict(
            "legacy runtime rebuild owner fence changed during preparation",
        ));
    }
    persist_standing_runtime_checkpoint(
        state,
        &active.spec.view_id,
        &apply_result.checkpoint,
        &apply_result.output_deltas,
        StandingRuntimeCheckpointPersistContext::new(
            Some(old_record),
            replay_checkpoints,
            Some(owner),
        )
        .with_event_time_state(apply_result.staged_event_time_state.clone())
        .with_input_coverage(coverage)
        .replacing_replay_coverage()
        .with_expected_relation_source_cuts(source_cuts),
        None,
    )
    .await?;
    shared_runtime
        .lock()
        .map_err(|_| ApiError::internal("legacy runtime rebuild lock poisoned"))?
        .acknowledge_event_time_state(&apply_result.staged_event_time_state)
        .map_err(ApiError::bad_request)?;
    checkpoint_publication::trim_process_allocator();
    let runtime = Arc::try_unwrap(shared_runtime)
        .map_err(|_| ApiError::internal("legacy runtime rebuild runtime still referenced"))?
        .into_inner()
        .map_err(|_| ApiError::internal("legacy runtime rebuild runtime lock poisoned"))?;
    insert_standing_runtime(state, &active.spec.view_id, runtime)
}

pub(super) fn validate_legacy_rebuild_frontiers(
    checkpoint: &RuntimeCheckpoint,
    coverage: &RuntimeCheckpointInputCoverageV1,
) -> Result<(), ApiError> {
    let expected = coverage
        .relations
        .iter()
        .flat_map(|relation| {
            relation.partitions.iter().map(|partition| {
                (
                    relation.relation_id.as_str(),
                    relation.relation_version.as_str(),
                    partition.stream_id.as_str(),
                    partition.partition_id,
                    partition.processed_offset_exclusive,
                )
            })
        })
        .collect::<BTreeSet<_>>();
    let actual = checkpoint
        .input_frontiers
        .iter()
        .map(|frontier| {
            (
                frontier.relation_id.as_str(),
                frontier.relation_version.as_str(),
                frontier.stream_id.as_str(),
                frontier.partition_id,
                frontier.committed_offset_exclusive,
            )
        })
        .collect::<BTreeSet<_>>();
    if expected != actual {
        return Err(ApiError::service_unavailable(
            "legacy runtime rebuild checkpoint frontiers do not match the captured source cut",
        ));
    }
    Ok(())
}

async fn legacy_rebuild_batches_and_coverage(
    active: &ActiveMaterializedView,
    old_record: &StandingRuntimeCheckpointRecord,
    source_cuts: &[RelationIngestSourceIdentityCutV1],
    expected_namespace: &str,
    state: &ApiState,
) -> Result<
    (
        Vec<RelationInputBatch>,
        Vec<ReplayCheckpoint>,
        RuntimeCheckpointInputCoverageV1,
    ),
    ApiError,
> {
    let old_coverage = old_record
        .checkpoint
        .input_coverage
        .as_ref()
        .ok_or_else(|| {
            ApiError::bad_request("legacy runtime rebuild requires existing input coverage")
        })?;
    let mut expected_relations = active
        .spec
        .input_relations
        .iter()
        .map(|relation| {
            (
                relation.relation_id.clone(),
                relation.relation_version.clone(),
                relation.schema_fingerprint.clone(),
            )
        })
        .collect::<BTreeSet<_>>();
    if source_cuts.len() != expected_relations.len() {
        return Err(ApiError::service_unavailable(
            "legacy runtime source cut does not cover every input relation",
        ));
    }
    let mut input_batches = Vec::new();
    let mut replay_checkpoints = Vec::new();
    let mut relations = Vec::new();
    for source in source_cuts {
        let relation_key = (
            source.relation.relation_id.clone(),
            source.relation.relation_version.clone(),
            source.relation.schema_fingerprint.clone(),
        );
        if !expected_relations.remove(&relation_key)
            || source.relation.relation_generation != INGEST_SOURCE_IDENTITY_GENERATION_V1
            || source.cut.schema_version != RELATION_INGEST_SOURCE_CUT_SCHEMA_VERSION_V1
            || source.cut.relation_id != source.relation.relation_id
            || source.cut.namespace != expected_namespace
        {
            return Err(ApiError::service_unavailable(
                "legacy runtime source cut identity is invalid",
            ));
        }
        let mut partitions = Vec::new();
        for partition in &source.cut.partitions {
            if partition.base_offset_inclusive != 0 {
                return Err(ApiError::service_unavailable(format!(
                    "legacy runtime source history is not replayable from offset zero for {}/{} p={}",
                    source.relation.relation_id, partition.stream_id, partition.partition_id
                )));
            }
            let mut frontier = partition.base_offset_inclusive;
            for publication in &partition.publications {
                if publication.start_offset_inclusive != frontier
                    || publication.end_offset_exclusive <= publication.start_offset_inclusive
                {
                    return Err(ApiError::service_unavailable(
                        "legacy runtime source cut contains a gap or overlap",
                    ));
                }
                let batch = validate_relation_publication_ref(
                    state,
                    &source.relation.relation_id,
                    &source.relation.relation_version,
                    &source.relation.schema_fingerprint,
                    &partition.stream_id,
                    partition.partition_id,
                    publication,
                )
                .await?;
                let envelope = IngestEnvelope::decode(batch.payload().clone())
                    .map_err(ApiError::bad_request)?;
                let header = envelope.header();
                if header.relation_id != source.relation.relation_id
                    || header.relation_version != source.relation.relation_version
                    || header.schema_fingerprint != source.relation.schema_fingerprint
                {
                    return Err(ApiError::bad_request(
                        "legacy runtime source publication identity mismatch",
                    ));
                }
                let descriptor = batch.descriptor();
                if descriptor.start_offset_inclusive != publication.start_offset_inclusive
                    || descriptor.end_offset_exclusive != publication.end_offset_exclusive
                {
                    return Err(ApiError::bad_request(
                        "legacy runtime source publication range mismatch",
                    ));
                }
                frontier = publication.end_offset_exclusive;
                input_batches.push(RelationInputBatch {
                    encoding: RelationInputEncodingV1::SourceRelationV1,
                    relation_id: source.relation.relation_id.clone(),
                    relation_version: source.relation.relation_version.clone(),
                    stream_id: partition.stream_id.clone(),
                    partition_id: partition.partition_id,
                    schema_fingerprint: source.relation.schema_fingerprint.clone(),
                    start_offset_inclusive: publication.start_offset_inclusive,
                    end_offset_exclusive: publication.end_offset_exclusive,
                    event_time_watermark: header.event_time_watermark.clone(),
                    batches: envelope.record_batches().map_err(ApiError::bad_request)?,
                });
            }
            if frontier != partition.committed_offset_exclusive {
                return Err(ApiError::service_unavailable(
                    "legacy runtime source cut frontier is inconsistent",
                ));
            }
            replay_checkpoints.push(ReplayCheckpoint::for_relation(
                source.relation.relation_id.clone(),
                source.relation.relation_version.clone(),
                partition.stream_id.clone(),
                partition.partition_id,
                partition.committed_offset_exclusive,
            ));
            partitions.push(RuntimeCheckpointPartitionCoverageV1 {
                stream_id: partition.stream_id.clone(),
                stream_generation: 1,
                partition_id: partition.partition_id,
                partition_generation: 1,
                covered_from_offset_inclusive: partition.base_offset_inclusive,
                processed_offset_exclusive: partition.committed_offset_exclusive,
            });
        }
        relations.push(RuntimeCheckpointRelationCoverageV1 {
            relation_id: source.relation.relation_id.clone(),
            relation_version: source.relation.relation_version.clone(),
            relation_generation: source.relation.relation_generation,
            schema_fingerprint: source.relation.schema_fingerprint.clone(),
            partitions,
        });
    }
    if !expected_relations.is_empty() {
        return Err(ApiError::service_unavailable(
            "legacy runtime source cut omitted an input relation",
        ));
    }
    for frontier in &old_record.checkpoint.input_frontiers {
        let Some(partition) = source_cuts
            .iter()
            .flat_map(|source| {
                source
                    .cut
                    .partitions
                    .iter()
                    .map(move |partition| (&source.relation, partition))
            })
            .find(|(relation, partition)| {
                relation.relation_id == frontier.relation_id
                    && relation.relation_version == frontier.relation_version
                    && partition.stream_id == frontier.stream_id
                    && partition.partition_id == frontier.partition_id
            })
        else {
            return Err(ApiError::service_unavailable(
                "legacy runtime source cut does not cover an old checkpoint frontier",
            ));
        };
        if partition.1.committed_offset_exclusive < frontier.committed_offset_exclusive {
            return Err(ApiError::service_unavailable(
                "legacy runtime source cut is behind an old checkpoint frontier",
            ));
        }
    }
    relations.sort_by(|left, right| left.relation_id.cmp(&right.relation_id));
    input_batches.sort_by_key(|batch| {
        (
            batch.relation_id.clone(),
            batch.stream_id.clone(),
            batch.partition_id,
            batch.start_offset_inclusive,
        )
    });
    replay_checkpoints.sort_by_key(|checkpoint| {
        (
            checkpoint.relation_id.clone(),
            checkpoint.stream_id.clone(),
            checkpoint.partition_id,
        )
    });
    let coverage = RuntimeCheckpointInputCoverageV1 {
        schema_version: old_coverage.schema_version,
        view_generation: old_coverage.view_generation,
        plan_hash: old_coverage.plan_hash.clone(),
        input_catalog_epoch: old_coverage.input_catalog_epoch,
        relations,
    }
    .canonicalized()
    .map_err(|error| ApiError::bad_request(error.to_string()))?;
    Ok((input_batches, replay_checkpoints, coverage))
}

/// The caller holds the view operation lock through restore and replay.
pub(super) async fn replay_committed_ingest_into_standing_runtime_locked(
    state: &ApiState,
    active: &ActiveMaterializedView,
    replay_plan: &StandingRuntimeReplayPlan,
) -> Result<(), ApiError> {
    replay_committed_ingest_into_standing_runtime_limited_locked(
        state,
        active,
        replay_plan,
        None,
        None,
        None,
    )
    .await
    .map(|_| ())
}

pub(super) async fn replay_committed_ingest_into_standing_runtime_limited(
    state: &ApiState,
    active: &ActiveMaterializedView,
    replay_plan: &StandingRuntimeReplayPlan,
    batch_limit: Option<usize>,
    range: Option<&BackfillRangeRequest>,
    scope: Option<&BackfillScopeRequest>,
) -> Result<StandingRuntimeBackfillReplayOutcome, ApiError> {
    let Some(identity) = active_standing_runtime_identity(active) else {
        return Ok(StandingRuntimeBackfillReplayOutcome::default());
    };
    let operation_lock = state.standing_runtime_operation_lock(identity, &active.spec.view_id)?;
    let _operation_guard = operation_lock.lock().await;
    replay_committed_ingest_into_standing_runtime_limited_locked(
        state,
        active,
        replay_plan,
        batch_limit,
        range,
        scope,
    )
    .await
}

fn replay_committed_ingest_into_standing_runtime_limited_locked<'a>(
    state: &'a ApiState,
    active: &'a ActiveMaterializedView,
    replay_plan: &'a StandingRuntimeReplayPlan,
    batch_limit: Option<usize>,
    range: Option<&'a BackfillRangeRequest>,
    scope: Option<&'a BackfillScopeRequest>,
) -> impl std::future::Future<Output = Result<StandingRuntimeBackfillReplayOutcome, ApiError>> + Send + 'a
{
    // Replay includes checkpoint publication. Heap-own its future once at the
    // shared boundary instead of embedding it in each ingest caller's future.
    Box::pin(
        replay_committed_ingest_into_standing_runtime_limited_locked_inner(
            state,
            active,
            replay_plan,
            batch_limit,
            range,
            scope,
        ),
    )
}

async fn replay_committed_ingest_into_standing_runtime_limited_locked_inner(
    state: &ApiState,
    active: &ActiveMaterializedView,
    replay_plan: &StandingRuntimeReplayPlan,
    batch_limit: Option<usize>,
    range: Option<&BackfillRangeRequest>,
    scope: Option<&BackfillScopeRequest>,
) -> Result<StandingRuntimeBackfillReplayOutcome, ApiError> {
    state.require_local_materialization()?;
    if active.spec.input_relations.is_empty() {
        return Ok(StandingRuntimeBackfillReplayOutcome::default());
    }
    let Some(identity) = active_standing_runtime_identity(active) else {
        return Ok(StandingRuntimeBackfillReplayOutcome::default());
    };
    if batch_limit.is_some_and(|limit| limit == 0) {
        return Err(ApiError::bad_request(
            "backfill batch_limit must be a positive integer",
        ));
    }
    if let Some(range) = range {
        validate_backfill_range(range)?;
    }
    if let Some(scope) = scope {
        validate_backfill_scope(scope)?;
    }
    let mut replay_lease =
        Some(owner_lease::BackfillOwnerLease::start(state, identity, &active.spec.view_id).await?);
    // Claim acquisition can evict an older resident. Capture only the runtime
    // restored under the current claim, and refresh coverage after acquisition.
    let Some((runtime, _)) = restore_standing_runtime_resident_locked(state, active).await? else {
        return Ok(StandingRuntimeBackfillReplayOutcome::default());
    };
    let replay_plan =
        match read_latest_standing_runtime_checkpoint(state, identity, &active.spec.view_id).await?
        {
            Some(latest_checkpoint) => {
                standing_runtime_replay_plan_from_record_ref(&latest_checkpoint)
            }
            None => replay_plan.clone(),
        };
    let window = replay_window(state, active, &replay_plan, range, true, batch_limit).await?;
    // A SQL predicate is not decidable from publication metadata. The public
    // eager path already rejects scopes; never scan a tail or invent its count.
    if scope.is_some() && window.remaining != 0 {
        return Err(ApiError::bad_request(
            "bounded replay cannot count an unscanned predicate scope",
        ));
    }
    // Authenticate the whole selected window before the first runtime mutation.
    let mut batches = Vec::with_capacity(window.selected.len());
    for artifact in window.selected {
        let (batch, envelope) = read_replay_publication(state, &artifact).await?;
        batches.push((
            batch.descriptor(),
            envelope,
            ValidatedRelationPublication::new(&artifact),
        ));
    }

    let mut outcome = StandingRuntimeBackfillReplayOutcome {
        applied_batches: 0,
        remaining_batches: window.remaining,
    };
    let coalesce_replay = range.is_none() && scope.is_none();
    let mut coalesced_input_batches = Vec::new();
    let mut coalesced_replay_checkpoints = Vec::new();
    let mut coalesced_idempotency_parts = Vec::new();
    let mut coalesced_lower_bound_epoch = 0_u64;
    let mut coalesced_proofs = Vec::new();
    for (descriptor, envelope, proof) in batches {
        let header: &IngestEnvelopeHeader = envelope.header();
        let records = envelope.record_batches().map_err(ApiError::bad_request)?;
        if let Some(scope) = scope {
            if !backfill_scope_matches_batches(scope, &records).await? {
                continue;
            }
        }
        let input_batch = RelationInputBatch {
            encoding: RelationInputEncodingV1::SourceRelationV1,
            relation_id: header.relation_id.clone(),
            relation_version: header.relation_version.clone(),
            stream_id: descriptor.stream_id.clone(),
            partition_id: descriptor.partition_id,
            schema_fingerprint: header.schema_fingerprint.clone(),
            start_offset_inclusive: descriptor.start_offset_inclusive,
            end_offset_exclusive: descriptor.end_offset_exclusive,
            event_time_watermark: header.event_time_watermark.clone(),
            batches: records,
        };

        // Restoring an already caught-up checkpoint is read-only. Acquire a
        // writer lease only once an uncovered, selected input will be applied.
        let lease = match replay_lease.as_ref() {
            Some(lease) => lease,
            None => replay_lease.insert(
                owner_lease::BackfillOwnerLease::start(state, identity, &active.spec.view_id)
                    .await?,
            ),
        };

        if coalesce_replay {
            coalesced_idempotency_parts.push(format!(
                "{}:{}:{}-{}",
                descriptor.stream_id,
                descriptor.partition_id,
                descriptor.start_offset_inclusive,
                descriptor.end_offset_exclusive
            ));
            coalesced_lower_bound_epoch =
                coalesced_lower_bound_epoch.max(descriptor.end_offset_exclusive);
            coalesced_replay_checkpoints.push(ReplayCheckpoint::for_relation(
                header.relation_id.clone(),
                header.relation_version.clone(),
                descriptor.stream_id.clone(),
                descriptor.partition_id,
                descriptor.end_offset_exclusive,
            ));
            coalesced_proofs.push(proof);
            coalesced_input_batches.push(input_batch);
        } else {
            lease.ensure_owned()?;
            let owner = lease.owner.clone();
            let idempotency_key = EpochIdempotencyKey::new(format!(
                "{}:{}:{}-{}",
                descriptor.stream_id,
                descriptor.partition_id,
                descriptor.start_offset_inclusive,
                descriptor.end_offset_exclusive
            ))
            .map_err(ApiError::bad_request)?;
            let apply_result = match apply_standing_runtime_changes_and_checkpoint(
                state,
                Arc::clone(&runtime),
                descriptor.end_offset_exclusive,
                idempotency_key,
                input_batch,
                StandingRuntimeBudgetLimits::from_state(state),
            )
            .await
            {
                Ok(apply_result) => apply_result,
                Err(error) => {
                    remove_standing_runtime(state, identity, &active.spec.view_id)?;
                    return Err(error);
                }
            };
            lease.ensure_owned()?;
            if let Err(error) = persist_standing_runtime_checkpoint(
                state,
                &active.spec.view_id,
                &apply_result.checkpoint,
                &apply_result.output_deltas,
                StandingRuntimeCheckpointPersistContext::new(
                    None,
                    vec![ReplayCheckpoint::for_relation(
                        header.relation_id.clone(),
                        header.relation_version.clone(),
                        descriptor.stream_id.clone(),
                        descriptor.partition_id,
                        descriptor.end_offset_exclusive,
                    )],
                    owner,
                )
                .with_validated_relation_publications(vec![proof])
                .with_owner_renewal(Arc::clone(&lease.failure))
                .with_event_time_state(apply_result.staged_event_time_state.clone())
                .with_published_relation(published_relation_binding_for_active_view(active)?)
                .with_producer_logical_plan(
                    active.runtime.as_ref().and_then(|r| r.logical_plan.clone()),
                ),
                None,
            )
            .await
            {
                remove_standing_runtime(state, identity, &active.spec.view_id)?;
                return Err(error);
            }
        }
        outcome.applied_batches += 1;
    }

    if !coalesced_input_batches.is_empty() {
        let lease = replay_lease.as_ref().ok_or_else(|| {
            ApiError::internal("selected replay input is missing its owner lease")
        })?;
        lease.ensure_owned()?;
        let owner = lease.owner.clone();
        let idempotency_hash = stable_bytes_hash(coalesced_idempotency_parts.join("|").as_bytes());
        let idempotency_key = EpochIdempotencyKey::new(format!(
            "{}:coalesced-replay:{idempotency_hash}",
            active.spec.view_id
        ))
        .map_err(ApiError::bad_request)?;
        let apply_result = match apply_standing_runtime_changes_and_checkpoint_many(
            state,
            Arc::clone(&runtime),
            coalesced_lower_bound_epoch,
            idempotency_key,
            coalesced_input_batches,
            StandingRuntimeBudgetLimits::from_state(state),
        )
        .await
        {
            Ok(apply_result) => apply_result,
            Err(error) => {
                remove_standing_runtime(state, identity, &active.spec.view_id)?;
                return Err(error);
            }
        };
        lease.ensure_owned()?;
        if let Err(error) = persist_standing_runtime_checkpoint(
            state,
            &active.spec.view_id,
            &apply_result.checkpoint,
            &apply_result.output_deltas,
            StandingRuntimeCheckpointPersistContext::new(None, coalesced_replay_checkpoints, owner)
                .with_validated_relation_publications(coalesced_proofs)
                .with_owner_renewal(Arc::clone(&lease.failure))
                .with_event_time_state(apply_result.staged_event_time_state.clone())
                .with_published_relation(published_relation_binding_for_active_view(active)?)
                .with_producer_logical_plan(
                    active.runtime.as_ref().and_then(|r| r.logical_plan.clone()),
                ),
            None,
        )
        .await
        {
            remove_standing_runtime(state, identity, &active.spec.view_id)?;
            return Err(error);
        }
    }

    Ok(outcome)
}

pub(super) fn validate_backfill_range(range: &BackfillRangeRequest) -> Result<(), ApiError> {
    if range.relation_id.trim().is_empty()
        || range.relation_version.trim().is_empty()
        || range.start_offset_inclusive >= range.end_offset_exclusive
    {
        return Err(ApiError::bad_request(
            "backfill range requires relation_id, relation_version, and start_offset_inclusive < end_offset_exclusive",
        ));
    }
    Ok(())
}

pub(super) fn validate_backfill_scope(scope: &BackfillScopeRequest) -> Result<(), ApiError> {
    if scope.where_clause.trim().is_empty() {
        return Err(ApiError::bad_request(
            "backfill scope.where must be a non-empty SQL predicate",
        ));
    }
    Ok(())
}

pub(super) async fn backfill_scope_matches_batches(
    scope: &BackfillScopeRequest,
    batches: &[RecordBatch],
) -> Result<bool, ApiError> {
    validate_backfill_scope(scope)?;
    if batches.is_empty() || batches.iter().all(|batch| batch.num_rows() == 0) {
        return Ok(false);
    }
    let sql = format!(
        "select * from __velorix_backfill_scope where {}",
        scope.where_clause
    );
    let filtered = query_record_batches_table_with_bindings_and_policy_and_limiter(
        "__velorix_backfill_scope",
        batches.to_vec(),
        &sql,
        &[],
        QueryPolicy::default(),
        None,
    )
    .await
    .map_err(|error| ApiError::bad_request(format!("invalid backfill scope.where: {error}")))?;
    Ok(filtered.iter().any(|batch| batch.num_rows() > 0))
}

fn backfill_range_matches_publication(
    range: &BackfillRangeRequest,
    relation_id: &str,
    relation_version: &str,
    stream_id: &str,
    partition_id: u32,
    batch_start_offset_inclusive: u64,
    batch_end_offset_exclusive: u64,
) -> bool {
    range.relation_id == relation_id
        && range.relation_version == relation_version
        && range
            .stream_id
            .as_deref()
            .is_none_or(|requested| requested == stream_id)
        && range
            .partition_id
            .is_none_or(|requested| requested == partition_id)
        && batch_start_offset_inclusive < range.end_offset_exclusive
        && batch_end_offset_exclusive > range.start_offset_inclusive
}

// Count immutable source publications, not rows or per-scope inspections.
// Partial checkpoints can have applied spans ahead of their sealed frontiers.
async fn direct_source_batch_counts(
    state: &ApiState,
    active: &ActiveMaterializedView,
    record: Option<&StandingRuntimeCheckpointRecord>,
) -> Result<(usize, usize), ApiError> {
    let (_, artifacts) = demand_source::capture_demand_source_artifacts(state, active).await?;
    let progress = record.and_then(|saved| saved.demand_materialization.as_ref());
    if let (Some(record), Some(progress)) = (record, progress) {
        progress.validate_checkpoint(&record.checkpoint)?;
        if progress.spec_hash != active.spec_hash {
            return Err(ApiError::conflict("backfill demand specification mismatch"));
        }
    }
    let mut remaining = 0;
    for artifact in &artifacts {
        let covered = record
            .is_some_and(|saved| demand_materialization::source_frontier_covers(saved, artifact));
        let key = demand_source::demand_source_artifact_key_validated(artifact)?;
        let applied = match progress.and_then(|saved| saved.artifacts.get(&key)) {
            Some(entry) => {
                let publication = &artifact.publication;
                if entry.artifact_hash != publication.object_digest
                    || entry.applied.rows_total()
                        != publication.end_offset_exclusive - publication.start_offset_inclusive
                {
                    return Err(ApiError::bad_request(
                        "demand artifact differs from persisted identity",
                    ));
                }
                entry.applied.is_complete() && entry.source_watermark.is_some()
            }
            None => covered,
        };
        if !applied || (!covered && progress.is_some_and(|saved| saved.full_complete)) {
            remaining += 1;
        }
    }
    Ok((artifacts.len(), remaining))
}

pub(super) async fn committed_backfill_progress(
    state: &ApiState,
    active: &ActiveMaterializedView,
) -> Result<BackfillProgressResponse, ApiError> {
    if active
        .runtime
        .as_ref()
        .is_some_and(view_has_published_view_inputs)
    {
        let identity = active_standing_runtime_identity(active)
            .ok_or_else(|| ApiError::bad_request("consumer identity missing"))?;
        let record =
            read_latest_standing_runtime_checkpoint(state, identity, &active.spec.view_id).await?;
        let (mut total, mut remaining) =
            direct_source_batch_counts(state, active, record.as_ref()).await?;
        if let Some(progress) = record
            .as_ref()
            .and_then(|record| record.published_input_bootstrap.as_ref())
        {
            progress.validate().map_err(meta_error_to_api)?;
            // Once sealed, baseline pages are not part of incremental work.
            if !progress.is_complete() {
                for input in &progress.inputs {
                    let pages =
                        usize::try_from(input.total_pages).map_err(ApiError::bad_request)?;
                    let done =
                        usize::try_from(input.next_page_index).map_err(ApiError::bad_request)?;
                    total = total
                        .checked_add(pages)
                        .ok_or_else(|| ApiError::bad_request("bootstrap progress overflow"))?;
                    remaining += pages - done;
                }
                return Ok(backfill_progress_response(total, remaining));
            }
        } else if record.is_none() {
            // Page totals are intentionally not loaded by declaration/status.
            return Ok(backfill_progress_response(total + 1, remaining + 1));
        }
        if let Some(record) = &record {
            if record
                .demand_materialization
                .as_ref()
                .is_some_and(|saved| !saved.full_complete)
            {
                // Partial replay has no authoritative cursor. If no physical
                // batch remains, report one pending reconciliation as for a
                // declaration, never a completed cut or an invented cursor.
                let pending = usize::from(remaining == 0);
                return Ok(backfill_progress_response(
                    total.saturating_add(pending),
                    remaining + pending,
                ));
            }
            for input in consumer_direct_view_inputs(active, record)? {
                let commits = read_producer_deltas_after_bootstrap_cursor(
                    state,
                    &input.published_relation,
                    &input.cursor,
                )
                .await?
                .len();
                total = total
                    .checked_add(commits)
                    .ok_or_else(|| ApiError::bad_request("backfill progress overflow"))?;
                remaining += commits;
            }
        }
        return Ok(backfill_progress_response(total, remaining));
    }
    if active.spec.input_relations.is_empty() {
        return Ok(backfill_progress_response(0, 0));
    }
    let replay_plan = match active_standing_runtime_identity(active) {
        Some(identity) => {
            read_latest_standing_runtime_checkpoint(state, identity, &active.spec.view_id)
                .await?
                .as_ref()
                .map(standing_runtime_replay_plan_from_record_ref)
                .unwrap_or_default()
        }
        None => StandingRuntimeReplayPlan::default(),
    };
    // Progress is a metadata count, not a second full payload replay.
    let counts = replay_window(state, active, &replay_plan, None, true, Some(0)).await?;
    Ok(backfill_progress_response(counts.total, counts.remaining))
}

pub(super) fn backfill_progress_response(
    total: usize,
    remaining: usize,
) -> BackfillProgressResponse {
    let processed = total.saturating_sub(remaining);
    let percent = if total == 0 {
        100.0
    } else {
        (processed as f64 / total as f64) * 100.0
    };
    BackfillProgressResponse {
        processed_batches: processed,
        remaining_batches: remaining,
        total_batches: total,
        percent,
    }
}

pub(super) async fn read_relation_catalog(
    state: &ApiState,
    relation_id: &str,
    relation_version: &str,
) -> Result<VelorixRelationCatalogV1, ApiError> {
    if let Some(meta_store) = &state.meta_store {
        match meta_store
            .read_relation_catalog(relation_id, relation_version)
            .await
        {
            Ok(catalog) => return Ok(catalog),
            Err(MetaStoreError::RelationCatalogNotFound { .. }) => {
                return Err(ApiError::bad_request(format!(
                    "relation catalog `{relation_id}` version `{relation_version}` is not present in authoritative metadata"
                )));
            }
            Err(error) => return Err(meta_error_to_api(error)),
        }
    }
    state
        .relation_registry()?
        .read(relation_id, relation_version)
        .await
        .map_err(ApiError::bad_request)
}

/// Reads authoritative ingest only through Meta's committed relation source
/// cut. Staging objects are opaque until a committed publication reference is
/// returned, and every referenced object is read with its exact digest.
pub(super) async fn read_replay_ingest_batches(
    state: &ApiState,
    active: &ActiveMaterializedView,
    replay_plan: &StandingRuntimeReplayPlan,
    range: Option<&BackfillRangeRequest>,
) -> Result<Vec<IngestBatch>, ApiError> {
    read_replay_ingest_batches_with_coverage(state, active, replay_plan, range, false).await
}

pub(super) async fn read_replay_ingest_batches_with_coverage(
    state: &ApiState,
    active: &ActiveMaterializedView,
    replay_plan: &StandingRuntimeReplayPlan,
    range: Option<&BackfillRangeRequest>,
    skip_covered: bool,
) -> Result<Vec<IngestBatch>, ApiError> {
    let window = replay_window(state, active, replay_plan, range, skip_covered, None).await?;
    let mut batches = Vec::with_capacity(window.selected.len());
    for artifact in window.selected {
        batches.push(read_replay_publication(state, &artifact).await?.0);
    }
    Ok(batches)
}

struct ReplayWindow {
    total: usize,
    remaining: usize,
    selected: Vec<demand_source::DemandSourceArtifact>,
}

async fn read_replay_publication(
    state: &ApiState,
    artifact: &demand_source::DemandSourceArtifact,
) -> Result<(IngestBatch, IngestEnvelope), ApiError> {
    read_validated_relation_publication(
        state,
        &artifact.relation.relation_id,
        &artifact.relation.relation_version,
        &artifact.relation.schema_fingerprint,
        &artifact.stream_id,
        artifact.partition_id,
        &artifact.publication,
    )
    .await
}

async fn replay_window(
    state: &ApiState,
    active: &ActiveMaterializedView,
    replay_plan: &StandingRuntimeReplayPlan,
    range: Option<&BackfillRangeRequest>,
    skip_covered: bool,
    batch_limit: Option<usize>,
) -> Result<ReplayWindow, ApiError> {
    let Some(meta_store) = state.meta_store.as_ref() else {
        return Err(ApiError::service_unavailable(
            "authoritative relation ingest recovery requires metadata service",
        ));
    };
    let mut keys = BTreeSet::new();
    // Inventory every replay: a checkpoint for p0 does not describe a later p1.
    let source_relations = active
        .spec
        .input_relations
        .iter()
        .filter(|input| {
            !active.runtime.as_ref().is_some_and(|runtime| {
                runtime.input_bindings.iter().any(|binding| {
            matches!(binding, StandingInputBindingV1::PublishedView { published_relation, .. }
                if published_relation.relation.relation_id == input.relation_id
                    && published_relation.relation.relation_version == input.relation_version)
        })
            })
        })
        .map(|input| IngestSourceRelationIdentityV1 {
            relation_id: input.relation_id.clone(),
            relation_version: input.relation_version.clone(),
            relation_generation: INGEST_SOURCE_IDENTITY_GENERATION_V1,
            schema_fingerprint: input.schema_fingerprint.clone(),
        })
        .collect::<Vec<_>>();
    if !source_relations.is_empty() {
        let config = state.relation_ingest_config.as_ref().ok_or_else(|| {
            ApiError::service_unavailable(
                "authoritative relation ingest configuration is unavailable",
            )
        })?;
        let cuts = meta_store
            .capture_relation_ingest_source_cuts(CaptureRelationIngestSourceCutsRequest {
                namespace: config.namespace.clone(),
                relations: source_relations.clone(),
            })
            .await
            .map_err(meta_error_to_api)?;
        if cuts.len() != source_relations.len() {
            return Err(ApiError::service_unavailable(
                "authoritative replay source cut count mismatch",
            ));
        }
        let mut seen = BTreeSet::new();
        for cut in cuts {
            if !source_relations.contains(&cut.relation)
                || !seen.insert(cut.relation.relation_id.clone())
                || cut.cut.schema_version != RELATION_INGEST_SOURCE_CUT_SCHEMA_VERSION_V1
                || cut.cut.namespace != config.namespace
                || cut.cut.relation_id != cut.relation.relation_id
            {
                return Err(ApiError::service_unavailable(
                    "authoritative replay source cut identity mismatch",
                ));
            }
            for partition in cut.cut.partitions {
                keys.insert((
                    cut.relation.relation_id.clone(),
                    cut.relation.relation_version.clone(),
                    cut.relation.schema_fingerprint.clone(),
                    partition.stream_id,
                    partition.partition_id,
                ));
            }
        }
    }
    for checkpoint in &replay_plan.replay_checkpoints {
        let Some(relation_id) = checkpoint.relation_id.as_deref() else {
            return Err(ApiError::bad_request(
                "authoritative replay checkpoint is missing relation identity",
            ));
        };
        let Some(relation_version) = checkpoint.relation_version.as_deref() else {
            return Err(ApiError::bad_request(format!(
                "authoritative replay checkpoint for relation `{relation_id}` is missing relation version"
            )));
        };
        let Some(input) = active.spec.input_relations.iter().find(|input| {
            input.relation_id == relation_id && input.relation_version == relation_version
        }) else {
            return Err(ApiError::bad_request(format!(
                "authoritative replay checkpoint relation identity does not match active view: {relation_id}/{relation_version}"
            )));
        };
        keys.insert((
            relation_id.to_string(),
            relation_version.to_string(),
            input.schema_fingerprint.clone(),
            checkpoint.stream_id.clone(),
            checkpoint.partition_id,
        ));
    }
    for frontier in &replay_plan.input_frontiers {
        if let Some(input) = active.spec.input_relations.iter().find(|input| {
            input.relation_id == frontier.relation_id
                && input.relation_version == frontier.relation_version
        }) {
            keys.insert((
                frontier.relation_id.clone(),
                frontier.relation_version.clone(),
                input.schema_fingerprint.clone(),
                frontier.stream_id.clone(),
                frontier.partition_id,
            ));
        }
    }
    if let Some(range) = range {
        if let Some(partition_id) = range.partition_id {
            if let Some(input) = active.spec.input_relations.iter().find(|input| {
                input.relation_id == range.relation_id
                    && input.relation_version == range.relation_version
            }) {
                keys.insert((
                    range.relation_id.clone(),
                    range.relation_version.clone(),
                    input.schema_fingerprint.clone(),
                    range.stream_id.clone().unwrap_or_default(),
                    partition_id,
                ));
            }
        }
    }
    let mut total = 0usize;
    let mut eligible = 0usize;
    let mut selected = BTreeMap::new();
    // Published-view offsets are producer commit epochs, not physical source
    // partitions. They are replayed only through validated DAG cursor commits.
    keys.retain(|(id, version, fingerprint, _, _)| {
        source_relations.iter().any(|source| {
            source.relation_id == *id
                && source.relation_version == *version
                && source.schema_fingerprint == *fingerprint
        })
    });
    for (relation_id, relation_version, schema_fingerprint, stream_id, partition_id) in keys {
        if stream_id.is_empty() {
            continue;
        }
        let cut = meta_store
            .capture_relation_ingest_source_cut(CaptureRelationIngestSourceCutRequest {
                authority: RelationPartitionAuthorityKey {
                    namespace: state
                        .relation_ingest_config
                        .as_ref()
                        .map(|config| config.namespace.clone())
                        .unwrap_or_default(),
                    relation_id: relation_id.clone(),
                    stream_id: stream_id.clone(),
                    partition_id,
                },
                relation_version: relation_version.clone(),
                schema_fingerprint: schema_fingerprint.clone(),
            })
            .await
            .map_err(meta_error_to_api)?;
        if cut.schema_version != RELATION_INGEST_SOURCE_CUT_SCHEMA_VERSION_V1
            || cut.namespace
                != state
                    .relation_ingest_config
                    .as_ref()
                    .map(|config| config.namespace.as_str())
                    .unwrap_or_default()
            || cut.relation_id != relation_id
            || cut.partitions.is_empty()
        {
            return Err(ApiError::service_unavailable(format!(
                "authoritative relation source cut identity is invalid for `{relation_id}`"
            )));
        }
        let Some(input) = active.spec.input_relations.iter().find(|input| {
            input.relation_id == relation_id
                && input.relation_version == relation_version
                && input.schema_fingerprint == schema_fingerprint
        }) else {
            return Err(ApiError::bad_request(format!(
                "authoritative relation `{relation_id}` is not an active view input"
            )));
        };
        let catalog = read_relation_catalog(state, &relation_id, &relation_version).await?;
        let catalog_schema =
            catalog_input_relation_schema(&catalog).map_err(ApiError::bad_request)?;
        if catalog_schema != *input {
            return Err(ApiError::bad_request(format!(
                "authoritative relation catalog identity does not match active view input `{relation_id}`"
            )));
        }
        let [partition] = cut.partitions.as_slice() else {
            return Err(ApiError::service_unavailable(
                "authoritative partition source cut must contain exactly one partition",
            ));
        };
        if partition.stream_id != stream_id || partition.partition_id != partition_id {
            return Err(ApiError::service_unavailable(format!(
                "authoritative relation source cut is missing {relation_id}/{stream_id}/p={partition_id}"
            )));
        }
        // Validate the complete metadata chain even when no payload needs replay.
        let mut frontier = partition.base_offset_inclusive;
        for publication in &partition.publications {
            validate_replay_publication_metadata(&stream_id, partition_id, publication)?;
            if publication.start_offset_inclusive != frontier {
                return Err(ApiError::service_unavailable(
                    "authoritative source cut contains a gap or overlap",
                ));
            }
            frontier = publication.end_offset_exclusive;
        }
        if frontier != partition.committed_offset_exclusive {
            return Err(ApiError::service_unavailable(
                "authoritative source cut frontier is inconsistent",
            ));
        }
        let mut skipped_prefix = false;
        for publication in &partition.publications {
            total += 1;
            if skip_covered
                && replay_plan_covers_replayed_batch(
                    replay_plan,
                    &relation_id,
                    &relation_version,
                    &stream_id,
                    partition_id,
                    publication.end_offset_exclusive,
                )
            {
                continue;
            }
            if range.is_some_and(|range| {
                !backfill_range_matches_publication(
                    range,
                    &relation_id,
                    &relation_version,
                    &stream_id,
                    partition_id,
                    publication.start_offset_inclusive,
                    publication.end_offset_exclusive,
                )
            }) {
                skipped_prefix = true;
                continue;
            }
            if skip_covered && skipped_prefix {
                return Err(ApiError::bad_request(
                    "backfill range would skip an uncovered partition prefix",
                ));
            }
            eligible += 1;
            if batch_limit == Some(0) {
                continue;
            }
            // Keys above are relation-first. Keep the globally earliest N by
            // the old stable payload sort, using traversal order to break ties.
            let key = (
                stream_id.clone(),
                partition_id,
                publication.start_offset_inclusive,
                total,
            );
            if batch_limit == Some(selected.len()) {
                if selected
                    .last_key_value()
                    .is_some_and(|(last, _)| last <= &key)
                {
                    continue;
                }
                let _ = selected.pop_last();
            }
            selected.insert(
                key,
                demand_source::DemandSourceArtifact {
                    relation: IngestSourceRelationIdentityV1 {
                        relation_id: relation_id.clone(),
                        relation_version: relation_version.clone(),
                        relation_generation: INGEST_SOURCE_IDENTITY_GENERATION_V1,
                        schema_fingerprint: schema_fingerprint.clone(),
                    },
                    stream_id: stream_id.clone(),
                    partition_id,
                    publication: publication.clone(),
                },
            );
        }
    }
    Ok(ReplayWindow {
        total,
        remaining: eligible - selected.len(),
        selected: selected.into_values().collect(),
    })
}

fn validate_replay_publication_metadata(
    stream_id: &str,
    partition_id: u32,
    publication: &RelationIngestPublicationRefV1,
) -> Result<(), ApiError> {
    let (_, parts) =
        ObjectKey::parse_ingest_staging(&publication.object_key).map_err(ApiError::bad_request)?;
    let batch_key = ObjectKey::ingest_batch(
        stream_id,
        partition_id,
        publication.start_offset_inclusive,
        publication.end_offset_exclusive,
    )
    .map_err(ApiError::bad_request)?;
    let valid_digest = publication
        .object_digest
        .strip_prefix("sha256:")
        .is_some_and(|hex| hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()));
    if publication.end_offset_exclusive <= publication.start_offset_inclusive
        || parts.stream_id != stream_id
        || parts.partition_id != partition_id
        || parts.start_offset_inclusive != publication.start_offset_inclusive
        || parts.end_offset_exclusive != publication.end_offset_exclusive
        || publication.request_id != parts.staging_id
        || publication.batch_key != batch_key.as_str()
        || !valid_digest
        || publication.object_digest != publication.payload_digest
    {
        return Err(ApiError::bad_request(
            "authoritative publication metadata identity or range is invalid",
        ));
    }
    Ok(())
}

/// Validates one committed relation publication all the way through its
/// staged bytes. Both replay and checkpoint publication use this boundary so
/// source-cut refs cannot silently point at another relation version, range,
/// request, or digest.
pub(super) async fn validate_relation_publication_ref(
    state: &ApiState,
    relation_id: &str,
    relation_version: &str,
    schema_fingerprint: &str,
    stream_id: &str,
    partition_id: u32,
    publication: &RelationIngestPublicationRefV1,
) -> Result<IngestBatch, ApiError> {
    read_validated_relation_publication(
        state,
        relation_id,
        relation_version,
        schema_fingerprint,
        stream_id,
        partition_id,
        publication,
    )
    .await
    .map(|(batch, _)| batch)
}

async fn read_validated_relation_publication(
    state: &ApiState,
    relation_id: &str,
    relation_version: &str,
    schema_fingerprint: &str,
    stream_id: &str,
    partition_id: u32,
    publication: &RelationIngestPublicationRefV1,
) -> Result<(IngestBatch, IngestEnvelope), ApiError> {
    let (_, staging_parts) = ObjectKey::parse_ingest_staging(&publication.object_key)
        .map_err(|error| ApiError::bad_request(error.to_string()))?;
    let expected_batch_key = ObjectKey::ingest_batch(
        &staging_parts.stream_id,
        staging_parts.partition_id,
        staging_parts.start_offset_inclusive,
        staging_parts.end_offset_exclusive,
    )
    .map_err(|error| ApiError::bad_request(error.to_string()))?;
    let ingest_log =
        IngestLog::new_catalog_checked(Arc::clone(&state.store), state.capabilities.as_ref())
            .map_err(ApiError::internal)?;
    if publication.object_digest != publication.payload_digest {
        return Err(ApiError::bad_request(
            "authoritative publication metadata identity or range is invalid",
        ));
    }
    let payload = ingest_log
        .read_staging(&publication.object_key, &publication.object_digest)
        .await
        .map_err(ApiError::internal)?;
    let (batch, envelope) = IngestBatch::from_validated_envelope_with_envelope(payload)
        .map_err(ApiError::bad_request)?;
    let header = envelope.header();
    if header.relation_id != relation_id
        || header.relation_version != relation_version
        || header.schema_fingerprint != schema_fingerprint
        || header.stream_id != stream_id
        || header.partition_id != partition_id
        || header.start_offset_inclusive != publication.start_offset_inclusive
        || header.end_offset_exclusive != publication.end_offset_exclusive
        || publication.request_id != staging_parts.staging_id
        || publication.batch_key != expected_batch_key.as_str()
        || staging_parts.stream_id != stream_id
        || staging_parts.partition_id != partition_id
        || staging_parts.start_offset_inclusive != publication.start_offset_inclusive
        || staging_parts.end_offset_exclusive != publication.end_offset_exclusive
    {
        return Err(ApiError::bad_request(format!(
            "authoritative relation publication `{}` does not match its staged envelope",
            publication.request_id
        )));
    }
    Ok((batch, envelope))
}

pub(super) async fn read_relation_catalogs_for_input_schemas(
    state: &ApiState,
    schemas: &[RelationSchema],
) -> Result<Vec<VelorixRelationCatalogV1>, ApiError> {
    if schemas.is_empty() {
        return Err(ApiError::bad_request("view has no input relation"));
    }
    let mut catalogs = Vec::with_capacity(schemas.len());
    for schema in schemas {
        let catalog =
            read_relation_catalog(state, &schema.relation_id, &schema.relation_version).await?;
        let expected = catalog_input_relation_schema(&catalog).map_err(ApiError::bad_request)?;
        if &expected != schema {
            return Err(ApiError::bad_request(format!(
                "input relation schema does not match registered relation `{}` version `{}`",
                schema.relation_id, schema.relation_version
            )));
        }
        catalogs.push(catalog);
    }
    Ok(catalogs)
}
