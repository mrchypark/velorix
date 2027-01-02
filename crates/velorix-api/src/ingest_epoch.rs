use super::*;

#[derive(Clone)]
pub(super) struct PreparedIngestBatch {
    pub(super) request: IngestRowsRequest,
    pub(super) catalog: VelorixRelationCatalogV1,
    record_batch: RecordBatch,
    pub(super) end_offset_exclusive: u64,
    event_time_watermark: Option<InputEventTimeWatermark>,
    payload_digest: String,
    pub(super) envelope: bytes::Bytes,
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct PreparedStandingRuntimeApplySummary {
    pub(super) active_views: usize,
    pub(super) applied_batches: usize,
    materialized_through: Option<u64>,
    checkpoint_writes: usize,
    output_delta_writes: usize,
    state_payload_writes: usize,
    checkpoint_record_writes: usize,
    checkpoint_pointer_writes: usize,
    convergence_writes: usize,
    compaction_scheduled: usize,
}

#[derive(Clone, Debug, Default)]
pub(super) struct StandingRuntimeCheckpointWriteSummary {
    pub(super) output_delta_writes: usize,
    pub(super) state_payload_writes: usize,
    pub(super) checkpoint_record_writes: usize,
    pub(super) checkpoint_pointer_writes: usize,
    pub(super) compaction_scheduled: usize,
    pub(super) output_refs: Vec<String>,
}

pub(super) struct StandingRuntimeCheckpointPersistContext {
    pub(super) demand_materialization: Option<demand_materialization::DemandCheckpoint>,
    pub(super) published_input_bootstrap:
        Option<velorix_control::meta_admin::PublishedInputBootstrapProgressV1>,
    pub(super) previous_record: Option<StandingRuntimeCheckpointRecord>,
    pub(super) replay_checkpoints_to_merge: Vec<ReplayCheckpoint>,
    pub(super) owner: Option<StandingRuntimeOwnerToken>,
    pub(super) owner_renewal_failure: Option<Arc<Mutex<Option<String>>>>,
    pub(super) published_relation: Option<PublishedRelationBindingV1>,
    pub(super) producer_logical_plan: Option<velorix_core::view_plan::VelorixLogicalViewPlanV1>,
    pub(super) direct_view_inputs: Vec<StandingRuntimeDirectViewInputV1>,
    pub(super) validated_cursor_proofs: Vec<checkpoint_publication::ValidatedCursorProof>,
    pub(super) input_coverage: Option<RuntimeCheckpointInputCoverageV1>,
    pub(super) replace_replay_coverage: bool,
    pub(super) expected_relation_source_cuts: Option<Vec<RelationIngestSourceIdentityCutV1>>,
    pub(super) validated_relation_publications: Vec<recovery::ValidatedRelationPublication>,
    pub(super) staged_event_time_state: Vec<EventTimeStateRef>,
    pub(super) precomputed_native_dag_output: Option<(
        RelationSchema,
        Vec<(arrow::record_batch::RecordBatch, arrow::array::Int64Array)>,
    )>,
    pub(super) delta_checkpoint: Option<Box<StandingRuntimeDeltaCheckpointV1>>,
    pub(super) delta_output_meta: Option<Box<DeltaCheckpointOutputMeta>>,
}

#[derive(Clone, Debug)]
pub(super) struct StandingRuntimeDirectViewInputV1 {
    pub(super) published_relation: PublishedRelationBindingV1,
    pub(super) cursor: CausalViewCursorV1,
}

impl StandingRuntimeCheckpointPersistContext {
    pub(super) fn new(
        previous_record: Option<StandingRuntimeCheckpointRecord>,
        replay_checkpoints_to_merge: Vec<ReplayCheckpoint>,
        owner: Option<StandingRuntimeOwnerToken>,
    ) -> Self {
        Self {
            demand_materialization: None,
            previous_record,
            published_input_bootstrap: None,
            replay_checkpoints_to_merge,
            owner,
            owner_renewal_failure: None,
            published_relation: None,
            producer_logical_plan: None,
            direct_view_inputs: Vec::new(),
            validated_cursor_proofs: Vec::new(),
            input_coverage: None,
            replace_replay_coverage: false,
            expected_relation_source_cuts: None,
            validated_relation_publications: Vec::new(),
            staged_event_time_state: Vec::new(),
            precomputed_native_dag_output: None,
            delta_checkpoint: None,
            delta_output_meta: None,
        }
    }

    pub(super) fn with_published_relation(
        mut self,
        published_relation: Option<PublishedRelationBindingV1>,
    ) -> Self {
        self.published_relation = published_relation;
        self
    }

    pub(super) fn with_producer_logical_plan(
        mut self,
        producer_logical_plan: Option<velorix_core::view_plan::VelorixLogicalViewPlanV1>,
    ) -> Self {
        self.producer_logical_plan = producer_logical_plan;
        self
    }

    pub(super) fn with_demand_materialization(
        mut self,
        progress: demand_materialization::DemandCheckpoint,
    ) -> Self {
        self.demand_materialization = Some(progress);
        self
    }

    pub(super) fn with_owner_renewal(mut self, failure: Arc<Mutex<Option<String>>>) -> Self {
        self.owner_renewal_failure = Some(failure);
        self
    }

    pub(super) fn with_event_time_state(mut self, references: Vec<EventTimeStateRef>) -> Self {
        self.staged_event_time_state = references;
        self
    }

    pub(super) fn with_precomputed_native_dag_output(
        mut self,
        output: Option<(
            RelationSchema,
            Vec<(arrow::record_batch::RecordBatch, arrow::array::Int64Array)>,
        )>,
    ) -> Self {
        self.precomputed_native_dag_output = output;
        self
    }

    pub(super) fn with_delta_checkpoint(
        mut self,
        delta_checkpoint: Option<Box<StandingRuntimeDeltaCheckpointV1>>,
        delta_output_meta: Option<Box<DeltaCheckpointOutputMeta>>,
    ) -> Self {
        self.delta_checkpoint = delta_checkpoint;
        self.delta_output_meta = delta_output_meta;
        self
    }

    pub(super) fn with_direct_view_inputs(
        mut self,
        direct_view_inputs: Vec<StandingRuntimeDirectViewInputV1>,
    ) -> Self {
        self.direct_view_inputs = direct_view_inputs;
        self
    }

    pub(super) fn with_validated_cursor_proof(
        mut self,
        proof: checkpoint_publication::ValidatedCursorProof,
    ) -> Self {
        self.validated_cursor_proofs.push(proof);
        self
    }

    pub(super) fn with_input_coverage(
        mut self,
        input_coverage: RuntimeCheckpointInputCoverageV1,
    ) -> Self {
        self.input_coverage = Some(input_coverage);
        self
    }

    pub(super) fn replacing_replay_coverage(mut self) -> Self {
        self.replace_replay_coverage = true;
        self
    }

    pub(super) fn with_expected_relation_source_cuts(
        mut self,
        expected_relation_source_cuts: Vec<RelationIngestSourceIdentityCutV1>,
    ) -> Self {
        self.expected_relation_source_cuts = Some(expected_relation_source_cuts);
        self
    }

    pub(super) fn with_validated_relation_publications(
        mut self,
        publications: Vec<recovery::ValidatedRelationPublication>,
    ) -> Self {
        self.validated_relation_publications = publications;
        self
    }
}

#[derive(Clone, Debug)]
pub(super) struct PersistedIngestEpochManifest {
    pub(super) epoch_manifest_id: String,
    pub(super) epoch_manifest_key: String,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct IngestEpochManifestRecord {
    schema_version: u16,
    record_kind: String,
    epoch_manifest_id: String,
    batches: Vec<IngestEpochManifestBatchRecord>,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct IngestEpochManifestBatchRecord {
    relation_id: String,
    relation_version: String,
    schema_fingerprint: String,
    stream_id: String,
    partition_id: u32,
    start_offset_inclusive: u64,
    end_offset_exclusive: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    event_time_watermark: Option<InputEventTimeWatermark>,
    payload_digest: String,
    batch_key: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct IngestEpochViewConvergenceRecord {
    schema_version: u16,
    record_kind: String,
    epoch_manifest_id: String,
    tenant_id: String,
    program_id: String,
    view_id: String,
    logical_epoch: u64,
    checkpoint_key: String,
    checkpoint_content_hash: String,
    pub(super) output_publication_protocol_id: String,
    pub(super) output_refs: Vec<String>,
    replay_checkpoints: Vec<ReplayCheckpoint>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct IngestEpochViewRuntimeFailureRecord {
    schema_version: u16,
    record_kind: String,
    epoch_manifest_id: String,
    tenant_id: String,
    program_id: String,
    view_id: String,
    pub(super) failure_reason: String,
    replay_checkpoints: Vec<ReplayCheckpoint>,
}

#[cfg(test)]
pub(super) async fn ingest_rows_test_compat(
    State(state): State<ApiState>,
    Json(request): Json<IngestRowsRequest>,
) -> Result<(StatusCode, Json<IngestResponse>), ApiError> {
    let (status, Json(epoch_response)) = ingest_epoch(
        State(state),
        Json(IngestEpochRequest {
            batches: vec![IngestRowsRequest { ..request }],
        }),
    )
    .await?;
    let Some(batch) = epoch_response.batches.into_iter().next() else {
        return Err(ApiError::internal(
            "single ingest produced no batch response",
        ));
    };
    Ok((
        status,
        Json(IngestResponse {
            outcome: batch.outcome,
            descriptor: batch.descriptor,
            epoch_manifest_id: epoch_response.epoch_manifest_id,
            ingest_epoch: epoch_response.ingest_epoch,
            materialized_through: epoch_response.materialized_through,
            ack_mode: epoch_response.ack_mode,
            materialization: epoch_response.materialization,
            timings: epoch_response.timings,
        }),
    ))
}

pub(super) async fn ingest_relation_rows(
    State(state): State<ApiState>,
    AxumPath(relation_id): AxumPath<String>,
    Json(request): Json<IngestRelationRowsRequest>,
) -> Result<(StatusCode, Json<IngestEpochResponse>), ApiError> {
    if relation_id.trim().is_empty() {
        return Err(ApiError::bad_request(
            "relation_id path segment is required",
        ));
    }
    if request
        .relation_id
        .as_deref()
        .is_some_and(|body_relation_id| body_relation_id != relation_id)
    {
        return Err(ApiError::bad_request(
            "relation_id path segment does not match body relation_id",
        ));
    }
    ingest_epoch(
        State(state),
        Json(IngestEpochRequest {
            batches: vec![IngestRowsRequest {
                relation_id,
                relation_version: request.relation_version,
                stream_id: request.stream_id,
                partition_id: request.partition_id,
                start_offset_inclusive: request.start_offset_inclusive,
                event_time_watermark: request.event_time_watermark,
                row_format: request.row_format,
                rows: request.rows,
            }],
        }),
    )
    .await
}

// Dropped with the publish attempt, including on request cancellation. Meta's
// expiry is in logical ticks; this cadence is not evidence of continued ownership.
async fn renew_during_publication(
    publisher: &RelationIngestPublisher,
    pinned: &velorix_control::meta_admin::RelationPartitionAuthorityToken,
) -> RelationIngestPublisherError {
    let session = publisher.session();
    let ttl = publisher.config().authority_ttl_ms;
    let interval = std::time::Duration::from_millis((ttl / 3).max(1));
    let same_fence = |token: &velorix_control::meta_admin::RelationPartitionAuthorityToken| {
        token.key == pinned.key
            && token.owner_id == pinned.owner_id
            && token.owner_epoch == pinned.owner_epoch
    };
    loop {
        tokio::time::sleep(interval).await;
        if !session.token().await.as_ref().is_some_and(same_fence) {
            break;
        }
        // An expired token can yield a new acquisition, not a renewal.
        match publisher.renew().await {
            Ok(token) if same_fence(&token) => {}
            Ok(_) => break,
            Err(error) => return error,
        }
    }
    RelationIngestPublisherError::AuthorityLost {
        source: Box::new(MetaStoreError::PartitionAuthorityInvalidToken),
    }
}

/// Ingest an epoch of batches atomically.
///
/// This endpoint processes all batches in the request as a single atomic transaction.
/// If any batch fails (validation, append, or commit), the entire epoch fails and
/// no batches are persisted. The caller receives an error response indicating the
/// failure reason.
///
/// On success, all batches are durably persisted and the response includes
/// per-batch details. On failure, the caller should retry the entire epoch
/// with the same idempotency key to ensure exactly-once semantics.
pub(super) async fn ingest_epoch(
    State(state): State<ApiState>,
    Json(request): Json<IngestEpochRequest>,
) -> Result<(StatusCode, Json<IngestEpochResponse>), ApiError> {
    let ack_mode = IngestAckMode::Materialized;
    let mut timer = IngestTimer::start();
    let batch_count = request.batches.len();
    if request.batches.is_empty() {
        return Err(ApiError::bad_request(
            "ingest epoch must contain at least one batch",
        ));
    }
    if request.batches.len() != 1 {
        return Err(ApiError::bad_request(
            "authoritative relation ingest accepts exactly one relation batch per request; atomic multi-batch publication is unsupported",
        ));
    }
    if request.batches.iter().any(|batch| batch.rows.is_empty()) {
        return Err(ApiError::bad_request(
            "ingest epoch batches must contain at least one row",
        ));
    }
    let total_rows = request
        .batches
        .iter()
        .try_fold(0usize, |total, batch| total.checked_add(batch.rows.len()))
        .ok_or_else(|| ApiError::bad_request("ingest epoch row count overflow"))?;
    if total_rows > state.max_ingest_rows {
        return Err(ApiError::payload_too_large(format!(
            "ingest epoch row count {total_rows} exceeds configured limit {}",
            state.max_ingest_rows
        )));
    }
    timer.set_workload(batch_count, total_rows);

    if state.service_role != worker_role::ServiceRole::All {
        let snapshot = ActiveViewReadSnapshot::load(&state).await?;
        worker_role::validate_split_ingest(&state, &snapshot).await?;
    }

    let mut prepared_batches = Vec::with_capacity(request.batches.len());
    let mut catalog_cache: HashMap<(String, String), VelorixRelationCatalogV1> = HashMap::new();
    for batch in request.batches {
        let catalog_key = (batch.relation_id.clone(), batch.relation_version.clone());
        let catalog = match catalog_cache.get(&catalog_key) {
            Some(catalog) => catalog.clone(),
            None => {
                let catalog =
                    read_relation_catalog(&state, &batch.relation_id, &batch.relation_version)
                        .await?;
                catalog_cache.insert(catalog_key, catalog.clone());
                catalog
            }
        };
        prepared_batches.push(prepare_ingest_batch_with_catalog(
            &state,
            batch,
            catalog,
            Some(&mut timer),
        )?);
    }
    timer.mark("prepare");
    let canonical_total_rows = prepared_batches
        .iter()
        .try_fold(0usize, |total, batch| {
            total.checked_add(batch.request.rows.len())
        })
        .ok_or_else(|| ApiError::bad_request("canonical ingest epoch row count overflow"))?;
    if canonical_total_rows > state.max_ingest_rows {
        return Err(ApiError::payload_too_large(format!(
            "canonical ingest epoch row count {canonical_total_rows} exceeds configured limit {}",
            state.max_ingest_rows
        )));
    }
    validate_ingest_epoch_batch_ranges(&prepared_batches)?;
    let relations = prepared_batches
        .iter()
        .map(|prepared| {
            (
                prepared.request.relation_id.as_str(),
                prepared.request.relation_version.as_str(),
            )
        })
        .collect::<BTreeSet<_>>();
    let mut _relation_guards = Vec::new();
    for (relation_id, relation_version) in relations {
        _relation_guards.push(
            state
                .relation_operation_lock(relation_id, relation_version)?
                .lock_owned()
                .await,
        );
    }
    let registry_snapshot = view_dependencies::read_active_view_registry_snapshot(&state).await?;
    let needs_dependency_drain = registry_snapshot.records.iter().any(|versioned| {
        versioned.record.runtime.as_ref().is_some_and(|runtime| {
            runtime
                .input_bindings
                .iter()
                .any(|input| matches!(input, StandingInputBindingV1::PublishedView { .. }))
        })
    });
    let has_unknown_runtime = registry_snapshot.records.iter().any(|versioned| {
        versioned.record.runtime.is_none() || versioned.record.lifecycle.is_none()
    });
    let mut all_matching_demand = !has_unknown_runtime;
    if all_matching_demand {
        let mut checks = Vec::new();
        for versioned in &registry_snapshot.records {
            let record = &versioned.record;
            let Some(lifecycle) = record.lifecycle.as_ref() else {
                continue;
            };
            let can_accept = view_query_availability(lifecycle);
            let backfill_lag = lifecycle.admission_status
                == MaterializedViewAdmissionStatus::Admitted
                && lifecycle.deployment_status == MaterializedViewDeploymentStatus::Deploying
                && lifecycle
                    .message
                    .as_deref()
                    .is_some_and(|message| message.contains("backfill_required"));
            if !can_accept && !backfill_lag {
                continue;
            }
            let Some(runtime) = record.runtime.as_ref() else {
                continue;
            };
            let matches_batch = runtime.input_bindings.iter().any(|binding| {
                matches!(
                    binding,
                    StandingInputBindingV1::Source { relation, .. }
                        if prepared_batches.iter().any(|prepared| {
                            prepared.request.relation_id == relation.relation_id
                                && prepared.request.relation_version == relation.relation_version
                        })
                )
            });
            if !matches_batch {
                continue;
            }
            let is_source_free = runtime.input_bindings.is_empty()
                && runtime.logical_plan.as_ref().is_some_and(|p| {
                    matches!(p.execution, VelorixLogicalViewExecutionV1::Constant { .. })
                });
            if is_source_free {
                continue;
            }
            let identity = runtime.standing_program_identity.clone();
            let view_id = record.view_id.clone();
            let state_ref = &state;
            checks.push(async move {
                let header =
                    checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
                        state_ref, &identity, &view_id,
                    )
                    .await?;
                Ok::<bool, ApiError>(header.is_none_or(|r| r.demand_materialization.is_some()))
            });
        }
        if !checks.is_empty() {
            let results = futures::future::try_join_all(checks).await?;
            all_matching_demand = results.into_iter().all(|is_demand| is_demand);
        }
    }

    let need_hydrated_snapshot =
        !all_matching_demand || (state.allows_local_materialization() && needs_dependency_drain);
    let view_snapshot = if need_hydrated_snapshot {
        Some(
            ActiveViewReadSnapshot::from_registry_snapshot(&state, registry_snapshot.clone())
                .await?,
        )
    } else {
        None
    };
    let mut demand_managed_cache: HashMap<String, bool> = HashMap::new();
    let (locked_view_ids, _correction_guards, has_eager_view) =
        if let Some(view_snapshot) = view_snapshot.as_ref() {
            let (locked_view_ids, correction_guards) =
                preflight_correction_ingest(&state, &prepared_batches, view_snapshot).await?;
            let mut has_eager_view = !locked_view_ids.is_empty();
            if !has_eager_view {
                for active in view_snapshot.views() {
                    if standing_runtime_can_accept_incremental_ingest(active)
                        && prepared_batches
                            .iter()
                            .any(|prepared| view_uses_prepared_ingest_batch(active, prepared))
                        && !is_demand_managed_view_cached(&state, active, &mut demand_managed_cache)
                            .await?
                    {
                        has_eager_view = true;
                        break;
                    }
                }
            }
            (locked_view_ids, correction_guards, has_eager_view)
        } else {
            (BTreeSet::new(), Vec::new(), false)
        };
    let epoch_manifest = if has_eager_view {
        persist_ingest_epoch_manifest(&state, &prepared_batches).await?
    } else {
        build_ingest_epoch_manifest(&prepared_batches)?
    };
    timer.mark("epoch_manifest");

    let mut publication_outcomes = Vec::with_capacity(prepared_batches.len());
    for prepared in &prepared_batches {
        let mut known_retry = false;
        if let Some(view_snapshot) = view_snapshot.as_ref() {
            for active in view_snapshot.views() {
                if !locked_view_ids.contains(&active.spec.view_id) {
                    continue;
                }
                if let Some(identity) = active_standing_runtime_identity(active) {
                    known_retry |= read_ingest_epoch_view_convergence(
                        &state,
                        &epoch_manifest,
                        identity,
                        active,
                        &prepared_batches,
                    )
                    .await?
                    .is_some();
                }
            }
        }
        let publisher = state
            .relation_ingest_publisher(&prepared.catalog, &prepared.request)
            .await?;
        let authority = publisher
            .start()
            .await
            .map_err(relation_ingest_publisher_error_to_api)?;
        if known_retry && authoritative_ingest_is_published(&state, prepared).await? {
            let current = state
                .meta_store
                .as_ref()
                .ok_or_else(|| {
                    ApiError::service_unavailable("authoritative ingest requires metadata")
                })?
                .read_relation_partition_authority(&authority.key)
                .await
                .map_err(meta_error_to_api)?;
            if current.as_ref() != Some(&authority) {
                return Err(ApiError::conflict(
                    "authoritative ingest retry owner lost its fence",
                ));
            }
            publication_outcomes.push(PublishIngestReservationOutcome::Duplicate);
            continue;
        }
        // Poll both futures here: publish can hold the token during a Meta RPC, so
        // awaiting renewal in a timer arm would stop the very future releasing it.
        let publication = tokio::select! {
            biased;
            result = publisher.publish(
                prepared.request.start_offset_inclusive,
                prepared.end_offset_exclusive,
                prepared.envelope.clone(),
            ) => result,
            error = renew_during_publication(&publisher, &authority) => Err(error),
        }
        .map_err(relation_ingest_publisher_error_to_api)?;
        if let Some(cache) = state.materialized_read_cache.as_ref() {
            if let Some(cache_key) = demand_source::demand_source_cache_key(
                &state,
                &prepared.request.relation_id,
                &prepared.request.relation_version,
                &prepared.request.stream_id,
                prepared.request.partition_id,
                publication.object_key.as_str(),
                &publication.object_digest,
            ) {
                if stable_bytes_hash(prepared.envelope.as_ref()) == publication.object_digest {
                    cache
                        .insert_validated(cache_key, prepared.envelope.clone())
                        .await;
                }
            }
        }
        publication_outcomes.push(publication.outcome);
    }
    timer.mark("authoritative_publish");
    if has_eager_view {
        let view_snapshot = view_snapshot
            .as_ref()
            .expect("eager view requires hydrated snapshot");
        ensure_no_ingest_epoch_view_runtime_failures_with_snapshot(
            &state,
            &epoch_manifest,
            &prepared_batches,
            view_snapshot,
            &mut demand_managed_cache,
        )
        .await?;
    }
    let mut ensured_ingest_relations = BTreeSet::new();
    let mut runtime_pins = Vec::new();
    if has_eager_view {
        let view_snapshot = view_snapshot
            .as_ref()
            .expect("eager view requires hydrated snapshot");
        for prepared in &prepared_batches {
            let key = (
                prepared.request.relation_id.as_str(),
                prepared.request.relation_version.as_str(),
            );
            if ensured_ingest_relations.insert(key) {
                runtime_pins.extend(
                    ensure_standing_runtimes_for_ingest_with_snapshot(
                        &state,
                        &prepared.request,
                        view_snapshot,
                        &mut demand_managed_cache,
                    )
                    .await?,
                );
            }
        }
    }
    timer.mark("ensure_runtime");
    let materialization = if has_eager_view {
        let view_snapshot = view_snapshot
            .as_ref()
            .expect("eager view requires hydrated snapshot");
        materialize_prepared_ingest_epoch_for_ack_mode(
            &state,
            &epoch_manifest,
            prepared_batches.clone(),
            ack_mode,
            &mut timer,
            &locked_view_ids,
            view_snapshot,
        )
        .await?
    } else {
        materialization_response(
            if state.allows_local_materialization() {
                "completed"
            } else {
                "deferred"
            },
            PreparedStandingRuntimeApplySummary::default(),
        )
    };
    if state.allows_local_materialization() {
        if let Some(view_snapshot) = view_snapshot.as_ref() {
            drain_published_view_dependencies_from_snapshot(&state, view_snapshot).await?;
        }
        for versioned in &registry_snapshot.records {
            let record = &versioned.record;
            if !record
                .lifecycle
                .as_ref()
                .is_some_and(view_query_availability)
            {
                continue;
            }
            if let Some(runtime) = record.runtime.as_ref() {
                activate_authoritative_view_bootstrap(
                    &state,
                    &runtime.standing_program_identity,
                    &record.view_id,
                )
                .await?;
            }
        }
    }
    timer.mark("materialize_view_dependencies");
    let responses = prepared_batches
        .iter()
        .zip(publication_outcomes.iter())
        .map(|(prepared, publication_outcome)| {
            Ok(IngestResponse {
                outcome: match publication_outcome {
                    PublishIngestReservationOutcome::Committed => "appended",
                    PublishIngestReservationOutcome::Duplicate => "duplicate",
                    PublishIngestReservationOutcome::Conflict
                    | PublishIngestReservationOutcome::InvalidAuthority => "conflict",
                }
                .to_string(),
                descriptor: ingest_descriptor_response_from_prepared(prepared)?,
                epoch_manifest_id: epoch_manifest.epoch_manifest_id.clone(),
                ingest_epoch: epoch_manifest.epoch_manifest_id.clone(),
                materialized_through: materialization.materialized_through,
                ack_mode,
                materialization: materialization.clone(),
                timings: IngestTimingResponse {
                    total_ms: 0,
                    total_us: 0,
                    avg_batch_us: None,
                    avg_row_us: None,
                    rows_per_second: None,
                    batch_count,
                    row_count: total_rows,
                },
            })
        })
        .collect::<Result<Vec<_>, ApiError>>()?;
    let all_duplicate = publication_outcomes
        .iter()
        .all(|outcome| *outcome == PublishIngestReservationOutcome::Duplicate);
    let outcome = if all_duplicate {
        "duplicate"
    } else {
        "appended"
    };
    Ok((
        if all_duplicate {
            StatusCode::OK
        } else {
            StatusCode::CREATED
        },
        Json(IngestEpochResponse {
            outcome: outcome.to_string(),
            epoch_manifest_id: epoch_manifest.epoch_manifest_id.clone(),
            epoch_manifest_key: epoch_manifest.epoch_manifest_key,
            ingest_epoch: epoch_manifest.epoch_manifest_id,
            materialized_through: materialization.materialized_through,
            ack_mode,
            materialization,
            timings: timer.finish(),
            batches: responses,
        }),
    ))
}

pub(super) async fn materialize_prepared_ingest_epoch_for_ack_mode(
    state: &ApiState,
    epoch_manifest: &PersistedIngestEpochManifest,
    prepared_batches: Vec<PreparedIngestBatch>,
    ack_mode: IngestAckMode,
    timer: &mut IngestTimer,
    locked_view_ids: &BTreeSet<String>,
    view_snapshot: &ActiveViewReadSnapshot,
) -> Result<IngestMaterializationResponse, ApiError> {
    if !state.allows_local_materialization() {
        for active in view_snapshot.views() {
            if prepared_batches
                .iter()
                .any(|batch| view_uses_prepared_ingest_batch(active, batch))
                && !is_demand_managed_view(state, active).await?
            {
                return Err(ApiError::conflict("eager view appeared during demand ingest; retry the durable input through its worker"));
            }
        }
        return Ok(materialization_response(
            "deferred",
            PreparedStandingRuntimeApplySummary::default(),
        ));
    }
    match ack_mode {
        IngestAckMode::Materialized => {
            let summary = apply_standing_runtime_ingest_epoch(
                state,
                epoch_manifest,
                &prepared_batches,
                Some(timer),
                locked_view_ids,
                view_snapshot,
            )
            .await?;
            timer.mark("materialize");
            // Producer checkpoints are durable now; pull every pending
            // producer commit into dependent consumer views before the
            // materialized acknowledgement returns.
            drain_published_view_dependencies_from_snapshot(state, view_snapshot).await?;
            timer.mark("materialize_view_dependencies");
            Ok(materialization_response("completed", summary))
        }
    }
}

pub(super) fn materialization_response(
    status: &str,
    summary: PreparedStandingRuntimeApplySummary,
) -> IngestMaterializationResponse {
    IngestMaterializationResponse {
        status: status.to_string(),
        active_views: summary.active_views,
        applied_batches: summary.applied_batches,
        materialized_through: summary.materialized_through,
        checkpoint_writes: summary.checkpoint_writes,
        applied_batches_per_checkpoint_write: nonzero_div_usize(
            summary.applied_batches,
            summary.checkpoint_writes,
        ),
        output_delta_writes: summary.output_delta_writes,
        state_payload_writes: summary.state_payload_writes,
        checkpoint_record_writes: summary.checkpoint_record_writes,
        checkpoint_pointer_writes: summary.checkpoint_pointer_writes,
        checkpoint_publication_writes: summary.convergence_writes,
    }
}

pub(super) async fn repair_ingest_epoch_runtime_failure(
    State(state): State<ApiState>,
    Json(request): Json<RepairIngestEpochRuntimeFailureRequest>,
) -> Result<Json<RepairIngestEpochRuntimeFailureResponse>, ApiError> {
    if !request.confirm_standing_runtime_repaired {
        return Err(ApiError::bad_request(
            "confirm_standing_runtime_repaired must be true after the native standing runtime has been repaired or cleared",
        ));
    }
    let repair_reason = request.repair_reason.trim();
    if repair_reason.is_empty() {
        return Err(ApiError::bad_request("repair_reason must not be empty"));
    }
    let active = view_dependencies::read_active_from_meta(&state, &request.view_id).await?;
    let identity = active_standing_runtime_identity(&active).ok_or_else(|| {
        ApiError::bad_request(format!(
            "view `{}` is not backed by a standing runtime identity",
            request.view_id
        ))
    })?;
    if identity.tenant_id != request.tenant_id || identity.program_id != request.program_id {
        return Err(ApiError::bad_request(format!(
            "repair request identity does not match active view `{}`",
            request.view_id
        )));
    }
    let epoch_manifest = PersistedIngestEpochManifest {
        epoch_manifest_id: request.epoch_manifest_id.clone(),
        epoch_manifest_key: ObjectKey::ingest_epoch_manifest(&request.epoch_manifest_id)
            .map_err(ApiError::bad_request)?
            .as_str()
            .to_string(),
    };
    let marker_key = ObjectKey::ingest_epoch_view_runtime_failure(
        &request.epoch_manifest_id,
        &request.tenant_id,
        &request.program_id,
        &request.view_id,
    )
    .map_err(ApiError::bad_request)?;
    let failure =
        read_ingest_epoch_view_runtime_failure(&state, &epoch_manifest, identity, &request.view_id)
            .await?
            .ok_or_else(|| {
                ApiError::bad_request(format!(
                    "ingest epoch runtime failure marker does not exist at {}",
                    marker_key.as_str()
                ))
            })?;
    state
        .store
        .delete(&ObjectPath::from(marker_key.as_str()))
        .await
        .map_err(ApiError::internal)?;
    let removed_runtime_cache =
        remove_standing_runtime_if_present(&state, identity, &request.view_id)?;

    Ok(Json(RepairIngestEpochRuntimeFailureResponse {
        outcome: "repaired".to_string(),
        marker_key: marker_key.as_str().to_string(),
        tenant_id: request.tenant_id,
        program_id: request.program_id,
        view_id: request.view_id,
        epoch_manifest_id: request.epoch_manifest_id,
        removed_runtime_cache,
        failure_reason: failure.failure_reason,
        repair_reason: repair_reason.to_string(),
    }))
}

pub(super) fn prepare_ingest_batch_with_catalog(
    state: &ApiState,
    mut request: IngestRowsRequest,
    catalog: VelorixRelationCatalogV1,
    mut timer: Option<&mut IngestTimer>,
) -> Result<PreparedIngestBatch, ApiError> {
    if request.rows.len() > state.max_ingest_rows {
        return Err(ApiError::payload_too_large(format!(
            "ingest row count {} exceeds configured limit {}",
            request.rows.len(),
            state.max_ingest_rows
        )));
    }
    if catalog.relation_schema.relation_id != request.relation_id
        || catalog.relation_schema.relation_version != request.relation_version
    {
        return Err(ApiError::bad_request(format!(
            "relation catalog identity mismatch: request relation={}/{} catalog relation={}/{}",
            request.relation_id,
            request.relation_version,
            catalog.relation_schema.relation_id,
            catalog.relation_schema.relation_version
        )));
    }
    if let Some(timer) = timer.as_mut() {
        timer.mark("prepare_catalog");
    }
    request.rows =
        normalize_ingest_operation_envelopes(&catalog, &request.rows, request.row_format)?;
    if let Some(timer) = timer.as_mut() {
        timer.mark("prepare_normalize");
    }
    if request.rows.len() > state.max_ingest_rows {
        return Err(ApiError::payload_too_large(format!(
            "canonical ingest row count {} exceeds configured limit {}",
            request.rows.len(),
            state.max_ingest_rows
        )));
    }
    let batch = rows_to_record_batch(
        &catalog,
        &request.rows,
        state.max_standing_runtime_expansion_bytes,
    )?;
    if let Some(timer) = timer.as_mut() {
        timer.mark("prepare_arrow");
    }
    let end_offset_exclusive = request
        .start_offset_inclusive
        .checked_add(request.rows.len() as u64)
        .ok_or_else(|| ApiError::bad_request("ingest offset range overflow"))?;
    let event_time_watermark = ingest_event_time_watermark(&catalog, &request, &batch)?;
    let encoded = IngestEnvelope::encode_batches_with_header(
        IngestEnvelopeEncodeRequest {
            relation_id: request.relation_id.clone(),
            relation_version: request.relation_version.clone(),
            schema_fingerprint: catalog.schema_fingerprint.as_str().to_string(),
            stream_id: request.stream_id.clone(),
            partition_id: request.partition_id,
            start_offset_inclusive: request.start_offset_inclusive,
            end_offset_exclusive,
            event_time_watermark: event_time_watermark.clone(),
        },
        std::slice::from_ref(&batch),
    )
    .map_err(ApiError::bad_request)?;
    if let Some(timer) = timer.as_mut() {
        timer.mark("prepare_envelope");
    }
    let payload_digest = encoded.header.payload_digest.clone();
    if let Some(timer) = timer.as_mut() {
        timer.mark("prepare_digest");
    }
    Ok(PreparedIngestBatch {
        request,
        catalog,
        record_batch: batch,
        end_offset_exclusive,
        event_time_watermark,
        payload_digest,
        envelope: encoded.bytes,
    })
}

pub(super) fn ingest_event_time_watermark(
    catalog: &VelorixRelationCatalogV1,
    request: &IngestRowsRequest,
    batch: &RecordBatch,
) -> Result<Option<InputEventTimeWatermark>, ApiError> {
    let Some(request_watermark) = &request.event_time_watermark else {
        return Ok(None);
    };
    let Some(event_time_column_id) = &catalog.relation_schema.event_time_column_id else {
        return Err(ApiError::bad_request(
            "event_time_watermark requires relation_schema.event_time_column_id",
        ));
    };
    if request_watermark.event_time_column_id != *event_time_column_id {
        return Err(ApiError::bad_request(format!(
            "event_time_watermark.event_time_column_id must match relation event_time_column_id `{event_time_column_id}`"
        )));
    }
    let column = catalog
        .relation_schema
        .columns
        .iter()
        .find(|column| column.column_id == *event_time_column_id)
        .ok_or_else(|| ApiError::bad_request("relation event_time_column_id column is missing"))?;
    match &column.physical_arrow_type {
        ArrowPhysicalTypeV1::Int64
        | ArrowPhysicalTypeV1::Date32
        | ArrowPhysicalTypeV1::TimestampNanosecond { .. } => {}
        _ => {
            return Err(ApiError::bad_request(
                "event_time_watermark currently supports Int64, Date32, or TimestampNanosecond event-time columns",
            ));
        }
    }
    if request_watermark.event_time_column_id.trim().is_empty() {
        return Err(ApiError::bad_request(
            "event_time_watermark.event_time_column_id must be nonempty",
        ));
    }
    if request_watermark.watermark_ns > request_watermark.max_observed_event_time_ns {
        return Err(ApiError::bad_request(
            "event_time_watermark.watermark_ns must be <= max_observed_event_time_ns",
        ));
    }
    let actual_max_observed = event_time_column_max_value(column, batch)?;
    if request_watermark.max_observed_event_time_ns < actual_max_observed {
        return Err(ApiError::bad_request(format!(
            "event_time_watermark.max_observed_event_time_ns must be >= actual max event-time value {actual_max_observed}"
        )));
    }
    Ok(Some(InputEventTimeWatermark {
        stream_id: request.stream_id.clone(),
        partition_id: request.partition_id,
        event_time_column_id: request_watermark.event_time_column_id.clone(),
        max_observed_event_time_ns: request_watermark.max_observed_event_time_ns,
        watermark_ns: request_watermark.watermark_ns,
    }))
}

pub(super) fn event_time_column_max_value(
    column: &RelationColumnV1,
    batch: &RecordBatch,
) -> Result<i64, ApiError> {
    match &column.physical_arrow_type {
        ArrowPhysicalTypeV1::Int64 => {
            let array = batch
                .column_by_name(&column.name)
                .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
                .ok_or_else(|| ApiError::bad_request("event-time column must be Int64"))?;
            max_int64_array_value(&column.name, array)
        }
        ArrowPhysicalTypeV1::Date32 => {
            let array = batch
                .column_by_name(&column.name)
                .and_then(|column| column.as_any().downcast_ref::<Date32Array>())
                .ok_or_else(|| ApiError::bad_request("event-time column must be Date32"))?;
            max_i32_array_value(&column.name, array)
                .map(|days| i64::from(days) * 86_400_000_000_000)
        }
        ArrowPhysicalTypeV1::TimestampNanosecond { .. } => {
            let array = batch
                .column_by_name(&column.name)
                .and_then(|column| column.as_any().downcast_ref::<TimestampNanosecondArray>())
                .ok_or_else(|| {
                    ApiError::bad_request("event-time column must be TimestampNanosecond")
                })?;
            max_timestamp_array_value(&column.name, array)
        }
        _ => Err(ApiError::bad_request(
            "event_time_watermark currently supports Int64, Date32, or TimestampNanosecond event-time columns",
        )),
    }
}

pub(super) fn max_int64_array_value(name: &str, array: &Int64Array) -> Result<i64, ApiError> {
    let mut max_value = None;
    for row in 0..array.len() {
        if !array.is_null(row) {
            max_value = Some(max_value.map_or(array.value(row), |current: i64| {
                current.max(array.value(row))
            }));
        }
    }
    max_value.ok_or_else(|| {
        ApiError::bad_request(format!(
            "event-time column `{name}` must contain at least one non-null value"
        ))
    })
}

pub(super) fn max_timestamp_array_value(
    name: &str,
    array: &TimestampNanosecondArray,
) -> Result<i64, ApiError> {
    let mut max_value = None;
    for row in 0..array.len() {
        if !array.is_null(row) {
            max_value = Some(max_value.map_or(array.value(row), |current: i64| {
                current.max(array.value(row))
            }));
        }
    }
    max_value.ok_or_else(|| {
        ApiError::bad_request(format!(
            "event-time column `{name}` must contain at least one non-null value"
        ))
    })
}

pub(super) fn max_i32_array_value(name: &str, array: &Date32Array) -> Result<i32, ApiError> {
    let mut max_value = None;
    for row in 0..array.len() {
        if !array.is_null(row) {
            max_value = Some(max_value.map_or(array.value(row), |current: i32| {
                current.max(array.value(row))
            }));
        }
    }
    max_value.ok_or_else(|| {
        ApiError::bad_request(format!(
            "event-time column `{name}` must contain at least one non-null value"
        ))
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct IngestEpochRange {
    relation_id: String,
    relation_version: String,
    schema_fingerprint: String,
    stream_id: String,
    partition_id: u32,
    start_offset_inclusive: u64,
    end_offset_exclusive: u64,
}

pub(super) fn validate_ingest_epoch_batch_ranges(
    prepared_batches: &[PreparedIngestBatch],
) -> Result<(), ApiError> {
    let mut ranges = prepared_batches
        .iter()
        .map(|prepared| IngestEpochRange {
            relation_id: prepared.request.relation_id.clone(),
            relation_version: prepared.request.relation_version.clone(),
            schema_fingerprint: prepared.catalog.schema_fingerprint.as_str().to_string(),
            stream_id: prepared.request.stream_id.clone(),
            partition_id: prepared.request.partition_id,
            start_offset_inclusive: prepared.request.start_offset_inclusive,
            end_offset_exclusive: prepared.end_offset_exclusive,
        })
        .collect::<Vec<_>>();
    ranges.sort_by(|left, right| {
        (
            left.relation_id.as_str(),
            left.relation_version.as_str(),
            left.schema_fingerprint.as_str(),
            left.stream_id.as_str(),
            left.partition_id,
            left.start_offset_inclusive,
            left.end_offset_exclusive,
        )
            .cmp(&(
                right.relation_id.as_str(),
                right.relation_version.as_str(),
                right.schema_fingerprint.as_str(),
                right.stream_id.as_str(),
                right.partition_id,
                right.start_offset_inclusive,
                right.end_offset_exclusive,
            ))
    });

    for pair in ranges.windows(2) {
        let previous = &pair[0];
        let current = &pair[1];
        if !same_ingest_epoch_source(previous, current) {
            continue;
        }
        if previous.start_offset_inclusive == current.start_offset_inclusive
            && previous.end_offset_exclusive == current.end_offset_exclusive
        {
            return Err(ApiError::bad_request(format!(
                "duplicate ingest epoch range for relation={} version={} stream={} partition={} offsets={}-{}",
                current.relation_id,
                current.relation_version,
                current.stream_id,
                current.partition_id,
                current.start_offset_inclusive,
                current.end_offset_exclusive
            )));
        }
        if current.start_offset_inclusive < previous.end_offset_exclusive {
            return Err(ApiError::bad_request(format!(
                "overlapping ingest epoch ranges for relation={} version={} stream={} partition={} previous_offsets={}-{} current_offsets={}-{}",
                current.relation_id,
                current.relation_version,
                current.stream_id,
                current.partition_id,
                previous.start_offset_inclusive,
                previous.end_offset_exclusive,
                current.start_offset_inclusive,
                current.end_offset_exclusive
            )));
        }
    }

    Ok(())
}

pub(super) fn same_ingest_epoch_source(left: &IngestEpochRange, right: &IngestEpochRange) -> bool {
    left.relation_id == right.relation_id
        && left.relation_version == right.relation_version
        && left.schema_fingerprint == right.schema_fingerprint
        && left.stream_id == right.stream_id
        && left.partition_id == right.partition_id
}

fn build_ingest_epoch_manifest(
    prepared_batches: &[PreparedIngestBatch],
) -> Result<PersistedIngestEpochManifest, ApiError> {
    let mut batch_records = prepared_batches
        .iter()
        .map(ingest_epoch_manifest_batch_record)
        .collect::<Result<Vec<_>, _>>()?;
    batch_records.sort_by(|left, right| {
        (
            left.relation_id.as_str(),
            left.relation_version.as_str(),
            left.schema_fingerprint.as_str(),
            left.stream_id.as_str(),
            left.partition_id,
            left.start_offset_inclusive,
            left.end_offset_exclusive,
            left.payload_digest.as_str(),
        )
            .cmp(&(
                right.relation_id.as_str(),
                right.relation_version.as_str(),
                right.schema_fingerprint.as_str(),
                right.stream_id.as_str(),
                right.partition_id,
                right.start_offset_inclusive,
                right.end_offset_exclusive,
                right.payload_digest.as_str(),
            ))
    });
    let epoch_manifest_id = ingest_epoch_manifest_id(&batch_records)?;
    let key =
        ObjectKey::ingest_epoch_manifest(&epoch_manifest_id).map_err(ApiError::bad_request)?;
    Ok(PersistedIngestEpochManifest {
        epoch_manifest_id,
        epoch_manifest_key: key.as_str().to_string(),
    })
}

pub(super) async fn persist_ingest_epoch_manifest(
    state: &ApiState,
    prepared_batches: &[PreparedIngestBatch],
) -> Result<PersistedIngestEpochManifest, ApiError> {
    let mut batch_records = prepared_batches
        .iter()
        .map(ingest_epoch_manifest_batch_record)
        .collect::<Result<Vec<_>, _>>()?;
    batch_records.sort_by(|left, right| {
        (
            left.relation_id.as_str(),
            left.relation_version.as_str(),
            left.schema_fingerprint.as_str(),
            left.stream_id.as_str(),
            left.partition_id,
            left.start_offset_inclusive,
            left.end_offset_exclusive,
            left.payload_digest.as_str(),
        )
            .cmp(&(
                right.relation_id.as_str(),
                right.relation_version.as_str(),
                right.schema_fingerprint.as_str(),
                right.stream_id.as_str(),
                right.partition_id,
                right.start_offset_inclusive,
                right.end_offset_exclusive,
                right.payload_digest.as_str(),
            ))
    });
    let epoch_manifest_id = ingest_epoch_manifest_id(&batch_records)?;
    let record = IngestEpochManifestRecord {
        schema_version: 1,
        record_kind: "ingest_epoch_manifest_v1".to_string(),
        epoch_manifest_id: epoch_manifest_id.clone(),
        batches: batch_records,
    };
    let bytes =
        serde_json::to_vec(&record).map_err(|source| ApiError::internal(source.to_string()))?;
    let key =
        ObjectKey::ingest_epoch_manifest(&epoch_manifest_id).map_err(ApiError::bad_request)?;
    let path = ObjectPath::from(key.as_str());
    let result = state
        .store
        .put_opts(
            &path,
            bytes::Bytes::from(bytes.clone()).into(),
            PutMode::Create.into(),
        )
        .await;
    match result {
        Ok(_) => {}
        Err(object_store::Error::AlreadyExists { .. }) => {
            let existing = state
                .store
                .get(&path)
                .await
                .map_err(ApiError::internal)?
                .bytes()
                .await
                .map_err(ApiError::internal)?;
            if existing.as_ref() != bytes.as_slice() {
                return Err(ApiError::conflict(format!(
                    "ingest epoch manifest conflict at {}",
                    key.as_str()
                )));
            }
        }
        Err(error) => return Err(ApiError::internal(error)),
    }
    Ok(PersistedIngestEpochManifest {
        epoch_manifest_id,
        epoch_manifest_key: key.as_str().to_string(),
    })
}

pub(super) fn ingest_epoch_manifest_batch_record(
    prepared: &PreparedIngestBatch,
) -> Result<IngestEpochManifestBatchRecord, ApiError> {
    let batch_key = ObjectKey::ingest_batch(
        &prepared.request.stream_id,
        prepared.request.partition_id,
        prepared.request.start_offset_inclusive,
        prepared.end_offset_exclusive,
    )
    .map_err(ApiError::bad_request)?;
    Ok(IngestEpochManifestBatchRecord {
        relation_id: prepared.request.relation_id.clone(),
        relation_version: prepared.request.relation_version.clone(),
        schema_fingerprint: prepared.catalog.schema_fingerprint.as_str().to_string(),
        stream_id: prepared.request.stream_id.clone(),
        partition_id: prepared.request.partition_id,
        start_offset_inclusive: prepared.request.start_offset_inclusive,
        end_offset_exclusive: prepared.end_offset_exclusive,
        event_time_watermark: prepared.event_time_watermark.clone(),
        payload_digest: prepared.payload_digest.clone(),
        batch_key: batch_key.as_str().to_string(),
    })
}

pub(super) fn ingest_epoch_manifest_id(
    batch_records: &[IngestEpochManifestBatchRecord],
) -> Result<String, ApiError> {
    let bytes = serde_json::to_vec(batch_records)
        .map_err(|source| ApiError::internal(source.to_string()))?;
    let mut hasher = Sha256::new();
    hasher.update(b"velorix.ingest-epoch.manifest.v1\0");
    hasher.update(&bytes);
    Ok(format!(
        "sha256:{}",
        hasher
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    ))
}

pub(super) async fn persist_ingest_epoch_view_convergence(
    state: &ApiState,
    epoch_manifest: &PersistedIngestEpochManifest,
    view_id: &str,
    checkpoint: &RuntimeCheckpoint,
    output_refs: Vec<String>,
    replay_checkpoints: Vec<ReplayCheckpoint>,
) -> Result<(), ApiError> {
    let key = ObjectKey::ingest_epoch_view_convergence(
        &epoch_manifest.epoch_manifest_id,
        &checkpoint.identity.tenant_id,
        &checkpoint.identity.program_id,
        view_id,
    )
    .map_err(ApiError::bad_request)?;
    let checkpoint_key = ObjectKey::standing_runtime_checkpoint(
        &checkpoint.identity.tenant_id,
        &checkpoint.identity.program_id,
        view_id,
        checkpoint.logical_epoch,
        &checkpoint.state_root.content_hash,
    )
    .map_err(ApiError::bad_request)?;
    let record = IngestEpochViewConvergenceRecord {
        schema_version: 2,
        record_kind: "ingest_epoch_view_convergence_v2".to_string(),
        epoch_manifest_id: epoch_manifest.epoch_manifest_id.clone(),
        tenant_id: checkpoint.identity.tenant_id.clone(),
        program_id: checkpoint.identity.program_id.clone(),
        view_id: view_id.to_string(),
        logical_epoch: checkpoint.logical_epoch,
        checkpoint_key: checkpoint_key.as_str().to_string(),
        checkpoint_content_hash: checkpoint.state_root.content_hash.clone(),
        output_publication_protocol_id: OUTPUT_PUBLICATION_PROTOCOL_VERSION_V1.to_string(),
        output_refs,
        replay_checkpoints,
    };
    let bytes =
        serde_json::to_vec(&record).map_err(|source| ApiError::internal(source.to_string()))?;
    let path = ObjectPath::from(key.as_str());
    let result = state
        .store
        .put_opts(
            &path,
            bytes::Bytes::from(bytes.clone()).into(),
            PutMode::Create.into(),
        )
        .await;
    match result {
        Ok(_) => Ok(()),
        Err(object_store::Error::AlreadyExists { .. }) => {
            let existing = state
                .store
                .get(&path)
                .await
                .map_err(ApiError::internal)?
                .bytes()
                .await
                .map_err(ApiError::internal)?;
            if existing.as_ref() == bytes.as_slice() {
                Ok(())
            } else {
                Err(ApiError::conflict(format!(
                    "ingest epoch view convergence conflict at {}",
                    key.as_str()
                )))
            }
        }
        Err(error) => Err(ApiError::internal(error)),
    }
}

// Manifest identity is independent of batch order. Keep every end offset:
// merging by partition or deduplicating would hide altered receipt entries.
fn canonical_receipt_points(points: &[ReplayCheckpoint]) -> Vec<&ReplayCheckpoint> {
    let mut ordered = points.iter().collect::<Vec<_>>();
    ordered.sort_unstable_by_key(|&point| {
        (
            point.relation_id.as_deref(),
            point.relation_version.as_deref(),
            point.stream_id.as_str(),
            point.partition_id,
            point.end_offset_exclusive,
        )
    });
    ordered
}

pub(super) async fn read_ingest_epoch_view_convergence(
    state: &ApiState,
    epoch_manifest: &PersistedIngestEpochManifest,
    identity: &StandingProgramIdentity,
    active: &ActiveMaterializedView,
    prepared_batches: &[PreparedIngestBatch],
) -> Result<Option<IngestEpochViewConvergenceRecord>, ApiError> {
    let view_id = active.spec.view_id.as_str();
    let key = ObjectKey::ingest_epoch_view_convergence(
        &epoch_manifest.epoch_manifest_id,
        &identity.tenant_id,
        &identity.program_id,
        view_id,
    )
    .map_err(ApiError::bad_request)?;
    let path = ObjectPath::from(key.as_str());
    let bytes = match state.store.get(&path).await {
        Ok(result) => result.bytes().await.map_err(ApiError::internal)?,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(ApiError::internal(error)),
    };
    let record: IngestEpochViewConvergenceRecord = serde_json::from_slice(&bytes)
        .map_err(|source| ApiError::bad_request(source.to_string()))?;
    validate_ingest_epoch_view_convergence_record(
        &record,
        epoch_manifest,
        identity,
        view_id,
        key.as_str(),
    )?;
    let matching = prepared_batches
        .iter()
        .filter(|batch| view_uses_prepared_ingest_batch(active, batch))
        .collect::<Vec<_>>();
    let expected = matching
        .iter()
        .copied()
        .map(replay_checkpoint_from_prepared_ingest)
        .collect::<Vec<_>>();
    if expected.is_empty()
        || expected.len() != record.replay_checkpoints.len()
        || canonical_receipt_points(&expected)
            != canonical_receipt_points(&record.replay_checkpoints)
    {
        return Err(ApiError::bad_request(format!(
            "ingest epoch view convergence replay vector mismatch at {}",
            key.as_str()
        )));
    }
    let mut checkpoint = if let Some(meta_store) = state.meta_store.as_ref() {
        let pointer = meta_store
            .read_standing_runtime_checkpoint(
                &record.tenant_id,
                &record.program_id,
                &record.view_id,
            )
            .await
            .map_err(meta_error_to_api)?
            .ok_or_else(|| {
                ApiError::service_unavailable(format!(
                    "standing runtime checkpoint metadata is unavailable for `{}/{}/{}`",
                    record.tenant_id, record.program_id, record.view_id
                ))
            })?;
        read_standing_runtime_checkpoint_record_from_pointer(state, identity, view_id, &pointer)
            .await?
    } else {
        read_latest_standing_runtime_checkpoint(state, identity, view_id)
            .await?
            .ok_or_else(|| {
                ApiError::service_unavailable(format!(
                    "standing runtime local checkpoint is unavailable for `{}/{}/{}`",
                    record.tenant_id, record.program_id, record.view_id
                ))
            })?
    };
    while checkpoint.checkpoint_key != record.checkpoint_key {
        let previous = checkpoint
            .previous_checkpoint
            .as_ref()
            .filter(|previous| {
                previous.logical_epoch < checkpoint.checkpoint.logical_epoch
                    && previous.logical_epoch >= record.logical_epoch
            })
            .ok_or_else(|| {
                ApiError::bad_request(format!(
                    "ingest epoch view convergence checkpoint pointer mismatch at {}",
                    key.as_str()
                ))
            })?
            .clone();
        checkpoint = read_standing_runtime_checkpoint_record_from_pointer(
            state, identity, view_id, &previous,
        )
        .await?;
    }
    if checkpoint.checkpoint.logical_epoch != record.logical_epoch
        || checkpoint.checkpoint.state_root.content_hash != record.checkpoint_content_hash
        || checkpoint.checkpoint.output_manifest_refs != record.output_refs
    {
        return Err(ApiError::bad_request(format!(
            "ingest epoch view convergence checkpoint mismatch at {}",
            key.as_str()
        )));
    }
    // Only the acknowledged ancestor may prove coverage, not a later head.
    let replay = standing_runtime_replay_plan_from_record_ref(&checkpoint);
    if !prepared_batches_are_covered_by_replay_plan(&replay, &matching) {
        return Err(ApiError::bad_request(format!(
            "ingest epoch view convergence checkpoint lacks input coverage at {}",
            key.as_str()
        )));
    }
    Ok(Some(record))
}

pub(super) fn validate_ingest_epoch_view_convergence_record(
    record: &IngestEpochViewConvergenceRecord,
    epoch_manifest: &PersistedIngestEpochManifest,
    identity: &StandingProgramIdentity,
    view_id: &str,
    key: &str,
) -> Result<(), ApiError> {
    if record.schema_version != 2
        || record.record_kind != "ingest_epoch_view_convergence_v2"
        || record.epoch_manifest_id != epoch_manifest.epoch_manifest_id
        || record.tenant_id != identity.tenant_id
        || record.program_id != identity.program_id
        || record.view_id != view_id
        || record.output_publication_protocol_id != OUTPUT_PUBLICATION_PROTOCOL_VERSION_V1
    {
        return Err(ApiError::bad_request(format!(
            "ingest epoch view convergence body/key mismatch at {key}"
        )));
    }
    Ok(())
}

pub(super) async fn persist_ingest_epoch_view_runtime_failure(
    state: &ApiState,
    epoch_manifest: &PersistedIngestEpochManifest,
    identity: &StandingProgramIdentity,
    view_id: &str,
    failure_reason: String,
    replay_checkpoints: Vec<ReplayCheckpoint>,
) -> Result<(), ApiError> {
    let key = ObjectKey::ingest_epoch_view_runtime_failure(
        &epoch_manifest.epoch_manifest_id,
        &identity.tenant_id,
        &identity.program_id,
        view_id,
    )
    .map_err(ApiError::bad_request)?;
    let record = IngestEpochViewRuntimeFailureRecord {
        schema_version: 1,
        record_kind: "ingest_epoch_view_runtime_failure_v1".to_string(),
        epoch_manifest_id: epoch_manifest.epoch_manifest_id.clone(),
        tenant_id: identity.tenant_id.clone(),
        program_id: identity.program_id.clone(),
        view_id: view_id.to_string(),
        failure_reason,
        replay_checkpoints,
    };
    let bytes =
        serde_json::to_vec(&record).map_err(|source| ApiError::internal(source.to_string()))?;
    let path = ObjectPath::from(key.as_str());
    let result = state
        .store
        .put_opts(
            &path,
            bytes::Bytes::from(bytes.clone()).into(),
            PutMode::Create.into(),
        )
        .await;
    match result {
        Ok(_) => Ok(()),
        Err(object_store::Error::AlreadyExists { .. }) => {
            let existing = state
                .store
                .get(&path)
                .await
                .map_err(ApiError::internal)?
                .bytes()
                .await
                .map_err(ApiError::internal)?;
            if existing.as_ref() == bytes.as_slice() {
                Ok(())
            } else {
                Err(ApiError::conflict(format!(
                    "ingest epoch view runtime failure conflict at {}",
                    key.as_str()
                )))
            }
        }
        Err(error) => Err(ApiError::internal(error)),
    }
}

pub(super) async fn read_ingest_epoch_view_runtime_failure(
    state: &ApiState,
    epoch_manifest: &PersistedIngestEpochManifest,
    identity: &StandingProgramIdentity,
    view_id: &str,
) -> Result<Option<IngestEpochViewRuntimeFailureRecord>, ApiError> {
    let key = ObjectKey::ingest_epoch_view_runtime_failure(
        &epoch_manifest.epoch_manifest_id,
        &identity.tenant_id,
        &identity.program_id,
        view_id,
    )
    .map_err(ApiError::bad_request)?;
    let path = ObjectPath::from(key.as_str());
    let bytes = match state.store.get(&path).await {
        Ok(result) => result.bytes().await.map_err(ApiError::internal)?,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(ApiError::internal(error)),
    };
    let record: IngestEpochViewRuntimeFailureRecord = serde_json::from_slice(&bytes)
        .map_err(|source| ApiError::bad_request(source.to_string()))?;
    validate_ingest_epoch_view_runtime_failure_record(
        &record,
        epoch_manifest,
        identity,
        view_id,
        key.as_str(),
    )?;
    Ok(Some(record))
}

pub(super) fn validate_ingest_epoch_view_runtime_failure_record(
    record: &IngestEpochViewRuntimeFailureRecord,
    epoch_manifest: &PersistedIngestEpochManifest,
    identity: &StandingProgramIdentity,
    view_id: &str,
    key: &str,
) -> Result<(), ApiError> {
    if record.schema_version != 1
        || record.record_kind != "ingest_epoch_view_runtime_failure_v1"
        || record.epoch_manifest_id != epoch_manifest.epoch_manifest_id
        || record.tenant_id != identity.tenant_id
        || record.program_id != identity.program_id
        || record.view_id != view_id
    {
        return Err(ApiError::bad_request(format!(
            "ingest epoch view runtime failure body/key mismatch at {key}"
        )));
    }
    Ok(())
}

pub(super) fn ingest_epoch_view_runtime_failure_error(
    epoch_manifest: &PersistedIngestEpochManifest,
    failure: &IngestEpochViewRuntimeFailureRecord,
) -> ApiError {
    ApiError::service_unavailable(format!(
        "standing runtime ingest epoch `{}` for view `{}` has a durable runtime failure marker and will not be retried automatically; repair the native standing runtime before replaying this epoch: {}",
        epoch_manifest.epoch_manifest_id, failure.view_id, failure.failure_reason
    ))
}

pub(super) async fn standing_runtime_create_requires_backfill(
    state: &ApiState,
    spec: &StandingViewSpec,
) -> Result<bool, ApiError> {
    if spec.input_relations.is_empty() {
        return Ok(false);
    }
    let config = state.relation_ingest_config.as_ref().ok_or_else(|| {
        ApiError::service_unavailable("authoritative relation ingest configuration unavailable")
    })?;
    let meta = state.meta_store.as_ref().ok_or_else(|| {
        ApiError::service_unavailable("authoritative relation ingest metadata unavailable")
    })?;
    let relations = spec
        .input_relations
        .iter()
        .map(|input| IngestSourceRelationIdentityV1 {
            relation_id: input.relation_id.clone(),
            relation_version: input.relation_version.clone(),
            relation_generation: INGEST_SOURCE_IDENTITY_GENERATION_V1,
            schema_fingerprint: input.schema_fingerprint.clone(),
        })
        .collect::<Vec<_>>();
    let cuts = meta
        .capture_relation_ingest_source_cuts(CaptureRelationIngestSourceCutsRequest {
            namespace: config.namespace.clone(),
            relations: relations.clone(),
        })
        .await
        .map_err(meta_error_to_api)?;
    let mut seen = BTreeSet::new();
    if cuts.len() != relations.len()
        || cuts.iter().any(|cut| {
            !relations.contains(&cut.relation)
                || !seen.insert((
                    cut.relation.relation_id.clone(),
                    cut.relation.relation_version.clone(),
                ))
                || cut.cut.schema_version != RELATION_INGEST_SOURCE_CUT_SCHEMA_VERSION_V1
                || cut.cut.namespace != config.namespace
                || cut.cut.relation_id != cut.relation.relation_id
        })
    {
        return Err(ApiError::service_unavailable(
            "authoritative backfill source cut identity mismatch",
        ));
    }
    Ok(cuts.iter().any(|cut| {
        cut.cut
            .partitions
            .iter()
            .any(|partition| partition.committed_offset_exclusive > partition.base_offset_inclusive)
    }))
}

async fn authoritative_ingest_is_published(
    state: &ApiState,
    prepared: &PreparedIngestBatch,
) -> Result<bool, ApiError> {
    let meta = state
        .meta_store
        .as_ref()
        .ok_or_else(|| ApiError::service_unavailable("authoritative ingest requires metadata"))?;
    let namespace = state
        .relation_ingest_config
        .as_ref()
        .ok_or_else(|| {
            ApiError::service_unavailable("authoritative ingest configuration is missing")
        })?
        .namespace
        .clone();
    let publications = meta
        .list_relation_authoritative_ingest_publications(&RelationPartitionAuthorityKey {
            namespace,
            relation_id: prepared.request.relation_id.clone(),
            stream_id: prepared.request.stream_id.clone(),
            partition_id: prepared.request.partition_id,
        })
        .await
        .map_err(meta_error_to_api)?;
    let digest = stable_bytes_hash(&prepared.envelope);
    for publication in publications {
        if publication.reservation.start_offset_inclusive != prepared.request.start_offset_inclusive
            || publication.reservation.end_offset_exclusive != prepared.end_offset_exclusive
        {
            continue;
        }
        if publication.reservation.payload_digest != digest {
            return Err(ApiError::conflict(
                "authoritative ingest retry payload differs from committed source",
            ));
        }
        let reference = RelationIngestPublicationRefV1 {
            request_id: publication.request_id,
            start_offset_inclusive: publication.reservation.start_offset_inclusive,
            end_offset_exclusive: publication.reservation.end_offset_exclusive,
            batch_key: publication.reservation.batch_key,
            payload_digest: publication.reservation.payload_digest,
            object_key: publication.object_key,
            object_digest: publication.object_digest,
        };
        validate_relation_publication_ref(
            state,
            &prepared.request.relation_id,
            &prepared.request.relation_version,
            prepared.catalog.schema_fingerprint.as_str(),
            &prepared.request.stream_id,
            prepared.request.partition_id,
            &reference,
        )
        .await?;
        return Ok(true);
    }
    Ok(false)
}

pub(super) async fn is_demand_managed_view(
    state: &ApiState,
    active: &ActiveMaterializedView,
) -> Result<bool, ApiError> {
    is_demand_managed_view_with_snapshot(state, active, None).await
}

pub(super) async fn is_demand_managed_view_with_snapshot(
    state: &ApiState,
    active: &ActiveMaterializedView,
    _snapshot: Option<&view_dependencies::ActiveViewReadSnapshot>,
) -> Result<bool, ApiError> {
    if view_admission::is_verified_source_free_plan(active) {
        return Ok(true);
    }
    let Some(identity) = active_standing_runtime_identity(active) else {
        return Ok(false);
    };
    Ok(
        checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
            state,
            identity,
            &active.spec.view_id,
        )
        .await?
        // A declaration with no checkpoint is demand-managed from its first
        // ingest. Existing non-demand durable checkpoints retain eager behavior.
        .is_none_or(|record| record.demand_materialization.is_some()),
    )
}

async fn preflight_correction_ingest(
    state: &ApiState,
    prepared_batches: &[PreparedIngestBatch],
    view_snapshot: &ActiveViewReadSnapshot,
) -> Result<(BTreeSet<String>, Vec<tokio::sync::OwnedMutexGuard<()>>), ApiError> {
    let mut active_views = view_snapshot.views().to_vec();
    active_views.retain(|active| {
        (standing_runtime_can_accept_incremental_ingest(active) || view_has_backfill_required_lag(active))
            && prepared_batches.iter().any(|prepared| view_uses_prepared_ingest_batch(active, prepared))
            && active.runtime.as_ref().and_then(|binding| binding.logical_plan.as_ref())
                .is_some_and(|logical| matches!(&logical.execution,
                    VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan }
                        if matches!(plan.late_row_policy, Some(LateRowPolicy::CorrectWithinHorizon { .. }))
                ))
    });
    let mut eager_views = Vec::with_capacity(active_views.len());
    for active in active_views {
        if !is_demand_managed_view(state, &active).await? {
            eager_views.push(active);
        }
    }
    let mut active_views = eager_views;
    if active_views.is_empty() {
        return Ok((BTreeSet::new(), Vec::new()));
    }
    let mut runtime_pins = Vec::new();
    for prepared in prepared_batches {
        runtime_pins.extend(
            ensure_standing_runtimes_for_ingest_with_snapshot(
                state,
                &prepared.request,
                view_snapshot,
                &mut HashMap::new(),
            )
            .await?,
        );
    }
    active_views.sort_by(|left, right| {
        let left =
            active_standing_runtime_identity(left).expect("correction view has runtime identity");
        let right =
            active_standing_runtime_identity(right).expect("correction view has runtime identity");
        (&left.tenant_id, &left.program_id, &left.view_ids).cmp(&(
            &right.tenant_id,
            &right.program_id,
            &right.view_ids,
        ))
    });
    let mut locked_view_ids = BTreeSet::new();
    let mut guards = Vec::new();
    for active in &active_views {
        let identity = active_standing_runtime_identity(active)
            .ok_or_else(|| ApiError::bad_request("correction view is missing runtime identity"))?;
        guards.push(
            state
                .standing_runtime_operation_lock(identity, &active.spec.view_id)?
                .lock_owned()
                .await,
        );
        locked_view_ids.insert(active.spec.view_id.clone());
    }
    for active in &active_views {
        let identity = active_standing_runtime_identity(active)
            .ok_or_else(|| ApiError::bad_request("correction view is missing runtime identity"))?;
        state
            .acquire_standing_runtime_owner(identity, &active.spec.view_id)
            .await?;
        if state
            .standing_runtime(identity, &active.spec.view_id)?
            .is_none()
        {
            ensure_standing_runtime_for_active_view(state, active).await?;
        }
        let input_batches = prepared_batches
            .iter()
            .filter(|prepared| view_uses_prepared_ingest_batch(active, prepared))
            .map(relation_input_batch_from_prepared_ingest)
            .collect::<Vec<_>>();
        let runtime = state
            .standing_runtime(identity, &active.spec.view_id)?
            .ok_or_else(|| ApiError::service_unavailable("correction runtime is unavailable"))?;
        let validation = async {
        cold_window_state::prepare_event_time_state(state, &runtime, &input_batches).await?;
        runtime.lock().map_err(|_| ApiError::internal("standing runtime lock poisoned"))?
            .validate_event_time_corrections(&input_batches).map_err(|error| match error {
            StandingProgramRuntimeError::InvalidProgramIdentity { field: "window_correction_watermark_regression" } => ApiError::bad_request("window correction watermark cannot move backwards; the entire ingest epoch was rejected before source publication"),
            error => ApiError::bad_request(error),
        })
        }.await;
        if let Err(error) = validation {
            remove_standing_runtime(state, identity, &active.spec.view_id)?;
            return Err(error);
        }
    }
    Ok((locked_view_ids, guards))
}

#[cfg(test)]
pub(super) async fn ensure_standing_runtimes_for_ingest(
    state: &ApiState,
    request: &IngestRowsRequest,
) -> Result<Vec<SharedStandingRuntime>, ApiError> {
    let snapshot = ActiveViewReadSnapshot::load(state).await?;
    ensure_standing_runtimes_for_ingest_with_snapshot(
        state,
        request,
        &snapshot,
        &mut HashMap::new(),
    )
    .await
}

async fn is_demand_managed_view_cached(
    state: &ApiState,
    active: &ActiveMaterializedView,
    cache: &mut HashMap<String, bool>,
) -> Result<bool, ApiError> {
    if let Some(&cached) = cache.get(&active.spec.view_id) {
        return Ok(cached);
    }
    let result = is_demand_managed_view(state, active).await?;
    cache.insert(active.spec.view_id.clone(), result);
    Ok(result)
}

async fn ensure_standing_runtimes_for_ingest_with_snapshot(
    state: &ApiState,
    request: &IngestRowsRequest,
    snapshot: &ActiveViewReadSnapshot,
    demand_managed_cache: &mut HashMap<String, bool>,
) -> Result<Vec<SharedStandingRuntime>, ApiError> {
    // Acquisition can invalidate a resident from an older or unknown fence.
    // Resolve it before retaining any runtime Arc, including cache hits.
    preacquire_standing_runtime_owners_for_ingest_with_snapshot(
        state,
        request,
        snapshot,
        demand_managed_cache,
    )
    .await?;
    let active_views = snapshot.views();
    let mut runtime_pins = Vec::new();
    for active in active_views {
        if !standing_runtime_can_accept_incremental_ingest(active)
            || is_demand_managed_view_cached(state, active, demand_managed_cache).await?
        {
            continue;
        }
        let Some(identity) = active_standing_runtime_identity(active) else {
            continue;
        };
        if !view_uses_ingest_relation(active, request) {
            continue;
        }
        // Correction preflight may already hold this operation lock. Cloning
        // under the registry lock pins a cache hit without reacquiring it.
        if let Some(runtime) = state.standing_runtime(identity, &active.spec.view_id)? {
            runtime_pins.push(runtime);
            continue;
        }
        let operation = state.standing_runtime_operation_lock(identity, &active.spec.view_id)?;
        let _guard = operation.lock().await;
        if is_demand_managed_view(state, active).await? {
            continue;
        }
        let Some((_runtime_pin, replay)) =
            restore_standing_runtime_resident_locked(state, active).await?
        else {
            // Source-only initial backfill reconciliation may demote this view.
            continue;
        };
        if let Some(replay) = replay {
            if let Err(error) =
                replay_committed_ingest_into_standing_runtime_locked(state, active, &replay).await
            {
                // A partially replayed runtime must not become a cache hit.
                remove_standing_runtime(state, identity, &active.spec.view_id)?;
                return Err(error);
            }
        }
        let runtime = state
            .standing_runtime(identity, &active.spec.view_id)?
            .ok_or_else(|| {
                ApiError::service_unavailable("ingest runtime unavailable after replay")
            })?;
        runtime_pins.push(runtime);
    }
    Ok(runtime_pins)
}

async fn preacquire_standing_runtime_owners_for_ingest_with_snapshot(
    state: &ApiState,
    request: &IngestRowsRequest,
    snapshot: &ActiveViewReadSnapshot,
    demand_managed_cache: &mut HashMap<String, bool>,
) -> Result<(), ApiError> {
    for active in snapshot.views() {
        if !standing_runtime_can_accept_incremental_ingest(active)
            || is_demand_managed_view_cached(state, active, demand_managed_cache).await?
        {
            continue;
        }
        let Some(identity) = active_standing_runtime_identity(active) else {
            continue;
        };
        if !view_uses_ingest_relation(active, request) {
            continue;
        }
        state
            .acquire_standing_runtime_owner(identity, &active.spec.view_id)
            .await?;
    }

    Ok(())
}

async fn ensure_no_ingest_epoch_view_runtime_failures_with_snapshot(
    state: &ApiState,
    epoch_manifest: &PersistedIngestEpochManifest,
    prepared_batches: &[PreparedIngestBatch],
    snapshot: &ActiveViewReadSnapshot,
    demand_managed_cache: &mut HashMap<String, bool>,
) -> Result<(), ApiError> {
    for active in snapshot.views() {
        if !standing_runtime_can_accept_incremental_ingest(active)
            || is_demand_managed_view_cached(state, active, demand_managed_cache).await?
        {
            continue;
        }
        let Some(identity) = active_standing_runtime_identity(active) else {
            continue;
        };
        if !prepared_batches
            .iter()
            .any(|prepared| view_uses_prepared_ingest_batch(active, prepared))
        {
            continue;
        }
        if read_ingest_epoch_view_convergence(
            state,
            epoch_manifest,
            identity,
            active,
            prepared_batches,
        )
        .await?
        .is_some()
        {
            continue;
        }
        if let Some(failure) = read_ingest_epoch_view_runtime_failure(
            state,
            epoch_manifest,
            identity,
            &active.spec.view_id,
        )
        .await?
        {
            return Err(ingest_epoch_view_runtime_failure_error(
                epoch_manifest,
                &failure,
            ));
        }
    }

    Ok(())
}

pub(super) async fn apply_standing_runtime_ingest_epoch(
    state: &ApiState,
    epoch_manifest: &PersistedIngestEpochManifest,
    prepared_batches: &[PreparedIngestBatch],
    timer: Option<&mut IngestTimer>,
    locked_view_ids: &BTreeSet<String>,
    view_snapshot: &ActiveViewReadSnapshot,
) -> Result<PreparedStandingRuntimeApplySummary, ApiError> {
    apply_standing_runtime_prepared_ingests_with_snapshot(
        state,
        Some(epoch_manifest),
        prepared_batches,
        timer,
        locked_view_ids,
        view_snapshot,
    )
    .await
}

async fn apply_standing_runtime_prepared_ingests_with_snapshot(
    state: &ApiState,
    epoch_manifest: Option<&PersistedIngestEpochManifest>,
    prepared_batches: &[PreparedIngestBatch],
    mut timer: Option<&mut IngestTimer>,
    locked_view_ids: &BTreeSet<String>,
    snapshot: &ActiveViewReadSnapshot,
) -> Result<PreparedStandingRuntimeApplySummary, ApiError> {
    state.validate_standing_runtime_fencing_or_evict().await?;
    let mut summary = PreparedStandingRuntimeApplySummary::default();
    for active in snapshot.views() {
        if !standing_runtime_can_accept_incremental_ingest(active)
            || is_demand_managed_view(state, active).await?
        {
            continue;
        }
        let Some(identity) = active_standing_runtime_identity(active) else {
            continue;
        };
        let matching_prepared_batches = prepared_batches
            .iter()
            .filter(|prepared| view_uses_prepared_ingest_batch(active, prepared))
            .collect::<Vec<_>>();
        if matching_prepared_batches.is_empty() {
            continue;
        }
        summary.active_views += 1;
        if let Some(epoch_manifest) = epoch_manifest {
            if let Some(convergence) = read_ingest_epoch_view_convergence(
                state,
                epoch_manifest,
                identity,
                active,
                prepared_batches,
            )
            .await?
            {
                record_materialized_through(
                    &mut summary.materialized_through,
                    convergence.logical_epoch,
                );
                continue;
            }
            if let Some(failure) = read_ingest_epoch_view_runtime_failure(
                state,
                epoch_manifest,
                identity,
                &active.spec.view_id,
            )
            .await?
            {
                return Err(ingest_epoch_view_runtime_failure_error(
                    epoch_manifest,
                    &failure,
                ));
            }
        }
        let epoch_replay_checkpoints = matching_prepared_batches
            .iter()
            .copied()
            .map(replay_checkpoint_from_prepared_ingest)
            .collect::<Vec<_>>();
        let operation_lock =
            state.standing_runtime_operation_lock(identity, &active.spec.view_id)?;
        let _operation_guard = if locked_view_ids.contains(&active.spec.view_id) {
            None
        } else {
            Some(operation_lock.lock().await)
        };
        // A query may have established sparse demand state while ingestion
        // waited for this lock. Recheck before any eager replay or mutation.
        if is_demand_managed_view(state, active).await? {
            continue;
        }
        let owner = state
            .acquire_standing_runtime_owner(identity, &active.spec.view_id)
            .await?;
        // Deferred materialization can outlive the request's runtime pins.
        // Reload and catch up under the operation lock before checking coverage.
        let Some((_runtime_pin, replay)) =
            restore_standing_runtime_resident_locked(state, active).await?
        else {
            continue;
        };
        if let Some(replay) = replay {
            if let Err(error) =
                replay_committed_ingest_into_standing_runtime_locked(state, active, &replay).await
            {
                remove_standing_runtime(state, identity, &active.spec.view_id)?;
                return Err(error);
            }
        }
        let runtime = state
            .standing_runtime(identity, &active.spec.view_id)?
            .ok_or_else(|| {
                ApiError::service_unavailable("ingest runtime unavailable after replay")
            })?;
        let mut uncovered_prepared_batches = matching_prepared_batches.clone();
        let previous_checkpoint =
            read_latest_standing_runtime_checkpoint(state, identity, &active.spec.view_id).await?;
        if let Some(timer) = timer.as_mut() {
            timer.mark("materialize_checkpoint_lookup");
        }
        if let Some(latest_checkpoint) = &previous_checkpoint {
            let replay_plan = standing_runtime_replay_plan_from_record_ref(latest_checkpoint);
            if prepared_batches_are_covered_by_replay_plan(&replay_plan, &matching_prepared_batches)
            {
                if let Some(epoch_manifest) = epoch_manifest {
                    persist_ingest_epoch_view_convergence(
                        state,
                        epoch_manifest,
                        &active.spec.view_id,
                        &latest_checkpoint.checkpoint,
                        latest_checkpoint.checkpoint.output_manifest_refs.clone(),
                        epoch_replay_checkpoints,
                    )
                    .await?;
                }
                record_materialized_through(
                    &mut summary.materialized_through,
                    latest_checkpoint.checkpoint.logical_epoch,
                );
                continue;
            }
            uncovered_prepared_batches.retain(|prepared| {
                !prepared_batch_is_covered_by_replay_plan(&replay_plan, prepared)
            });
        }
        let input_batches = uncovered_prepared_batches
            .iter()
            .copied()
            .map(relation_input_batch_from_prepared_ingest)
            .collect::<Vec<_>>();
        if input_batches.is_empty() {
            continue;
        }
        let idempotency_key = epoch_ingest_idempotency_key(
            &active.spec.view_id,
            uncovered_prepared_batches.iter().copied(),
        )
        .map_err(ApiError::bad_request)?;
        let lower_bound_epoch = uncovered_prepared_batches
            .iter()
            .map(|prepared| prepared.end_offset_exclusive)
            .max()
            .unwrap_or(0);
        let apply_result = apply_standing_runtime_changes_and_checkpoint_with_delta(
            state,
            Arc::clone(&runtime),
            lower_bound_epoch,
            idempotency_key,
            input_batches,
            StandingRuntimeBudgetLimits::from_state(state),
            None,
            previous_checkpoint.as_ref(),
            true,
        )
        .await;
        if let Some(timer) = timer.as_mut() {
            if epoch_manifest.is_some() {
                timer.mark("materialize_apply");
            } else {
                timer.mark("materialize_direct_apply");
            }
        }
        let apply_result = match apply_result {
            Ok(apply_result) => apply_result,
            Err(error) => {
                if let Some(epoch_manifest) =
                    epoch_manifest.filter(|_| !error.retryable_materialization)
                {
                    persist_ingest_epoch_view_runtime_failure(
                        state,
                        epoch_manifest,
                        identity,
                        &active.spec.view_id,
                        error.message.clone(),
                        epoch_replay_checkpoints.clone(),
                    )
                    .await?;
                }
                remove_standing_runtime(state, identity, &active.spec.view_id)?;
                return Err(error);
            }
        };
        let checkpoint_write_summary = match persist_standing_runtime_checkpoint(
            state,
            &active.spec.view_id,
            &apply_result.checkpoint,
            &apply_result.output_deltas,
            StandingRuntimeCheckpointPersistContext::new(
                previous_checkpoint,
                epoch_replay_checkpoints.clone(),
                owner,
            )
            .with_event_time_state(apply_result.staged_event_time_state.clone())
            .with_precomputed_native_dag_output(apply_result.precomputed_native_dag_output)
            .with_delta_checkpoint(
                apply_result.delta_checkpoint,
                apply_result.delta_output_meta,
            )
            .with_published_relation(published_relation_binding_for_active_view(active)?)
            .with_producer_logical_plan(
                active.runtime.as_ref().and_then(|r| r.logical_plan.clone()),
            ),
            timer.as_deref_mut(),
        )
        .await
        {
            Ok(summary) => summary,
            Err(error) => {
                remove_standing_runtime(state, identity, &active.spec.view_id)?;
                return Err(error);
            }
        };
        if let Some(timer) = timer.as_mut() {
            timer.mark("materialize_checkpoint");
        }
        summary.applied_batches += uncovered_prepared_batches.len();
        summary.checkpoint_writes += 1;
        summary.output_delta_writes += checkpoint_write_summary.output_delta_writes;
        summary.state_payload_writes += checkpoint_write_summary.state_payload_writes;
        summary.checkpoint_record_writes += checkpoint_write_summary.checkpoint_record_writes;
        summary.checkpoint_pointer_writes += checkpoint_write_summary.checkpoint_pointer_writes;
        summary.compaction_scheduled += checkpoint_write_summary.compaction_scheduled;
        record_materialized_through(
            &mut summary.materialized_through,
            apply_result.checkpoint.logical_epoch,
        );
        if let Some(epoch_manifest) = epoch_manifest {
            persist_ingest_epoch_view_convergence(
                state,
                epoch_manifest,
                &active.spec.view_id,
                &apply_result.checkpoint,
                checkpoint_write_summary.output_refs.clone(),
                epoch_replay_checkpoints,
            )
            .await?;
            summary.convergence_writes += 1;
            if let Some(timer) = timer.as_mut() {
                timer.mark("materialize_checkpoint_publication");
            }
        }
    }

    Ok(summary)
}

pub(super) fn view_uses_ingest_relation(
    active: &ActiveMaterializedView,
    request: &IngestRowsRequest,
) -> bool {
    active.spec.input_relations.iter().any(|input| {
        input.relation_id == request.relation_id
            && input.relation_version == request.relation_version
    })
}

pub(super) fn view_uses_prepared_ingest_batch(
    active: &ActiveMaterializedView,
    prepared: &PreparedIngestBatch,
) -> bool {
    active.spec.input_relations.iter().any(|input| {
        input.relation_id == prepared.request.relation_id
            && input.relation_version == prepared.request.relation_version
            && input.schema_fingerprint == prepared.catalog.schema_fingerprint.as_str()
    })
}

pub(super) fn relation_input_batch_from_prepared_ingest(
    prepared: &PreparedIngestBatch,
) -> RelationInputBatch {
    RelationInputBatch {
        encoding: RelationInputEncodingV1::SourceRelationV1,
        relation_id: prepared.request.relation_id.clone(),
        relation_version: prepared.request.relation_version.clone(),
        stream_id: prepared.request.stream_id.clone(),
        partition_id: prepared.request.partition_id,
        schema_fingerprint: prepared.catalog.schema_fingerprint.as_str().to_string(),
        start_offset_inclusive: prepared.request.start_offset_inclusive,
        end_offset_exclusive: prepared.end_offset_exclusive,
        event_time_watermark: prepared.event_time_watermark.clone(),
        batches: vec![prepared.record_batch.clone()],
    }
}

pub(super) fn replay_checkpoint_from_prepared_ingest(
    prepared: &PreparedIngestBatch,
) -> ReplayCheckpoint {
    ReplayCheckpoint::for_relation(
        prepared.request.relation_id.clone(),
        prepared.request.relation_version.clone(),
        prepared.request.stream_id.clone(),
        prepared.request.partition_id,
        prepared.end_offset_exclusive,
    )
}

pub(super) fn epoch_ingest_idempotency_key<'a>(
    view_id: &str,
    prepared_batches: impl IntoIterator<Item = &'a PreparedIngestBatch>,
) -> Result<EpochIdempotencyKey, StandingProgramRuntimeError> {
    let mut parts = prepared_batches
        .into_iter()
        .map(|prepared| {
            format!(
                "{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}",
                prepared.request.relation_id,
                prepared.request.relation_version,
                prepared.catalog.schema_fingerprint.as_str(),
                prepared.request.stream_id,
                prepared.request.partition_id,
                prepared.request.start_offset_inclusive,
                prepared.end_offset_exclusive,
                prepared.payload_digest
            )
        })
        .collect::<Vec<_>>();
    parts.sort();
    let mut hasher = Sha256::new();
    hasher.update(b"velorix.ingest-epoch.runtime-idempotency.v1\0");
    hasher.update(view_id.as_bytes());
    for part in parts {
        hasher.update(b"\0");
        hasher.update(part.as_bytes());
    }
    EpochIdempotencyKey::new(format!(
        "epoch:sha256:{}",
        hasher
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    ))
}

pub(super) fn next_standing_runtime_logical_epoch(
    runtime: &(dyn StandingProgramRuntime + Send),
    lower_bound: u64,
) -> Result<u64, ApiError> {
    let next = runtime
        .logical_epoch()
        .checked_add(1)
        .ok_or_else(|| ApiError::bad_request("standing runtime logical epoch overflow"))?;
    Ok(next.max(lower_bound))
}

pub(super) async fn apply_standing_runtime_changes_and_checkpoint(
    state: &ApiState,
    runtime: SharedStandingRuntime,
    lower_bound_epoch: u64,
    idempotency_key: EpochIdempotencyKey,
    input_batch: RelationInputBatch,
    budget_limits: StandingRuntimeBudgetLimits,
) -> Result<StandingRuntimeApplyResult, ApiError> {
    apply_standing_runtime_changes_and_checkpoint_many(
        state,
        runtime,
        lower_bound_epoch,
        idempotency_key,
        vec![input_batch],
        budget_limits,
    )
    .await
}

#[derive(Clone, Copy, Debug)]
pub(super) struct StandingRuntimeBudgetLimits {
    pub(super) max_output_delta_records: usize,
    pub(super) max_state_payload_bytes: usize,
}

impl StandingRuntimeBudgetLimits {
    pub(super) fn from_state(state: &ApiState) -> Self {
        Self {
            max_output_delta_records: state.max_standing_runtime_output_delta_records,
            max_state_payload_bytes: state.max_standing_runtime_state_payload_bytes,
        }
    }
}

pub(super) async fn apply_standing_runtime_changes_and_checkpoint_many(
    state: &ApiState,
    runtime: SharedStandingRuntime,
    lower_bound_epoch: u64,
    idempotency_key: EpochIdempotencyKey,
    input_batches: Vec<RelationInputBatch>,
    budget_limits: StandingRuntimeBudgetLimits,
) -> Result<StandingRuntimeApplyResult, ApiError> {
    apply_standing_runtime_changes_and_checkpoint_with_demand_mode(
        state,
        runtime,
        lower_bound_epoch,
        idempotency_key,
        input_batches,
        budget_limits,
        None,
    )
    .await
}

pub(super) async fn apply_standing_runtime_changes_and_checkpoint_with_demand_mode(
    state: &ApiState,
    runtime: SharedStandingRuntime,
    lower_bound_epoch: u64,
    idempotency_key: EpochIdempotencyKey,
    input_batches: Vec<RelationInputBatch>,
    budget_limits: StandingRuntimeBudgetLimits,
    demand_mode: Option<velorix_core::standing_program::DemandFrontierMode>,
) -> Result<StandingRuntimeApplyResult, ApiError> {
    apply_standing_runtime_changes_and_checkpoint_with_delta(
        state,
        runtime,
        lower_bound_epoch,
        idempotency_key,
        input_batches,
        budget_limits,
        demand_mode,
        None,
        false,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_standing_runtime_changes_and_checkpoint_with_delta(
    state: &ApiState,
    runtime: SharedStandingRuntime,
    lower_bound_epoch: u64,
    idempotency_key: EpochIdempotencyKey,
    input_batches: Vec<RelationInputBatch>,
    budget_limits: StandingRuntimeBudgetLimits,
    demand_mode: Option<velorix_core::standing_program::DemandFrontierMode>,
    previous_record: Option<&StandingRuntimeCheckpointRecord>,
    allow_delta: bool,
) -> Result<StandingRuntimeApplyResult, ApiError> {
    Box::pin(
        apply_standing_runtime_changes_and_checkpoint_with_delta_inner(
            state,
            runtime,
            lower_bound_epoch,
            idempotency_key,
            input_batches,
            budget_limits,
            demand_mode,
            previous_record,
            allow_delta,
        ),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn apply_standing_runtime_changes_and_checkpoint_with_delta_inner(
    state: &ApiState,
    runtime: SharedStandingRuntime,
    lower_bound_epoch: u64,
    idempotency_key: EpochIdempotencyKey,
    input_batches: Vec<RelationInputBatch>,
    budget_limits: StandingRuntimeBudgetLimits,
    demand_mode: Option<velorix_core::standing_program::DemandFrontierMode>,
    previous_record: Option<&StandingRuntimeCheckpointRecord>,
    allow_delta: bool,
) -> Result<StandingRuntimeApplyResult, ApiError> {
    state.require_local_materialization()?;
    let (evict_identity, evict_view_id) = {
        let guard = runtime
            .lock()
            .map_err(|_| ApiError::internal("standing runtime lock poisoned"))?;
        let identity = guard.program_identity().clone();
        let view_id = identity.view_ids.first().cloned();
        (identity, view_id)
    };
    let is_registered = evict_view_id
        .as_deref()
        .and_then(|view_id| {
            state
                .standing_runtime(&evict_identity, view_id)
                .ok()
                .flatten()
        })
        .is_some();
    // Only take a pre-apply rollback snapshot for unregistered direct-Arc
    // callers; registered runtimes are evicted and cleanly restored on error.
    let before = if is_registered {
        None
    } else {
        Some(
            runtime
                .lock()
                .map_err(|_| ApiError::internal("standing runtime lock poisoned"))?
                .checkpoint()
                .map_err(ApiError::bad_request)?,
        )
    };
    let result = Box::pin(async {
        // Compute delta-checkpoint base metadata and IPC-encoded inputs before
        // `input_batches` is moved into `apply_standing_runtime_changes_many_pure`.
        let delta_candidate = if allow_delta
            && state.checkpoint_full_interval > 1
            && is_registered
            && !runtime
                .lock()
                .map_err(|_| ApiError::internal("standing runtime lock poisoned"))?
                .input_schemas()
                .is_empty()
        {
            previous_record.and_then(|prev| {
                if prev.checkpoint.logical_epoch >= lower_bound_epoch {
                    return None;
                }
                let (
                    base_checkpoint_key,
                    base_checkpoint_epoch,
                    base_state_payload_key,
                    base_state_content_hash,
                    delta_chain_len,
                ) = if let Some(dc) = prev.delta_checkpoint.as_ref() {
                    let next_len = dc.delta_chain_len.checked_add(1)?;
                    if next_len >= state.checkpoint_full_interval {
                        return None;
                    }
                    (
                        dc.base_checkpoint_key.clone(),
                        dc.base_checkpoint_epoch,
                        dc.base_state_payload_key.clone(),
                        dc.base_state_content_hash.clone(),
                        next_len,
                    )
                } else {
                    (
                        prev.checkpoint_key.clone(),
                        prev.checkpoint.logical_epoch,
                        prev.checkpoint.state_root.object_key.clone(),
                        prev.checkpoint.state_root.content_hash.clone(),
                        1u32,
                    )
                };
                if base_checkpoint_epoch >= lower_bound_epoch
                    || ObjectKey::parse_standing_runtime_state_payload(&base_state_payload_key)
                        .is_err()
                    || ObjectKey::parse_standing_runtime_checkpoint(&base_checkpoint_key).is_err()
                {
                    return None;
                }
                Some((
                    base_checkpoint_key,
                    base_checkpoint_epoch,
                    base_state_payload_key,
                    base_state_content_hash,
                    prev.checkpoint.state_root.content_hash.clone(),
                    prev.checkpoint
                        .output_manifest_refs
                        .iter()
                        .any(|r| r.starts_with(STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX)),
                    delta_chain_len,
                ))
            })
        } else {
            None
        };
        let encoded_delta_inputs = if delta_candidate.is_some() {
            encode_delta_input_batches(&input_batches, MAX_DELTA_CHECKPOINT_INPUT_BYTES)?
        } else {
            None
        };
        let demand_mode_for_delta = demand_mode.clone();
        let idempotency_key_text = idempotency_key.as_str().to_string();
        cold_window_state::prepare_event_time_state(state, &runtime, &input_batches).await?;
        let output_deltas = apply_standing_runtime_changes_many_pure(
            Arc::clone(&runtime),
            lower_bound_epoch,
            idempotency_key,
            input_batches,
            demand_mode,
        )
        .await?;
        let staged_event_time_state =
            cold_window_state::persist_event_time_state(state, &runtime).await?;
        let delta_setup = if staged_event_time_state.is_empty() {
            delta_candidate.zip(encoded_delta_inputs)
        } else {
            None
        };
        let output_deltas_empty_or_positive = output_deltas.iter().all(|d| {
            d.delta.records().is_empty()
                || d.delta
                    .net_rows()
                    .is_ok_and(|rows| rows.iter().all(|r| r.weight > 0))
        });
        let prev_has_appendable_bag_manifest = previous_record.is_some_and(|prev| {
            evict_view_id.as_deref().is_some_and(|vid| {
                super::checkpoint_publication::has_cached_appendable_bag_manifest(state, prev, vid)
            })
        });
        let prev_bootstrap_complete = previous_record.is_some_and(|prev| {
            prev.published_input_bootstrap
                .as_ref()
                .is_none_or(|b| b.is_complete())
        });
        let skip_live_output_clone =
            delta_setup.is_some() && prev_has_appendable_bag_manifest && prev_bootstrap_complete && output_deltas_empty_or_positive;
        let output_deltas_for_hash = if delta_setup.is_some() {
            Some(output_deltas.clone())
        } else {
            None
        };
        let runtime_for_cp = Arc::clone(&runtime);
        let (checkpoint, precomputed_native_dag_output, delta_checkpoint, delta_output_meta) =
            tokio::task::spawn_blocking(move || {
                let guard = runtime_for_cp
                    .lock()
                    .map_err(|_| ApiError::internal("standing runtime lock poisoned"))?;
                if let Some((
                    (
                        base_checkpoint_key,
                        base_checkpoint_epoch,
                        base_state_payload_key,
                        base_state_content_hash,
                        prev_state_content_hash,
                        _prev_has_manifest,
                        delta_chain_len,
                    ),
                    encoded_inputs,
                )) = delta_setup
                {
                    let input_digests: Vec<_> = encoded_inputs
                        .iter()
                        .map(|item| {
                            (
                                &item.relation_id,
                                &item.relation_version,
                                &item.stream_id,
                                item.partition_id,
                                &item.schema_fingerprint,
                                item.start_offset_inclusive,
                                item.end_offset_exclusive,
                                &item.event_time_watermark,
                                &item.encoding,
                                stable_bytes_hash(&item.batches_ipc),
                            )
                        })
                        .collect();
                    let output_delta_digests: Option<Vec<_>> =
                        output_deltas_for_hash.as_ref().map(|deltas| {
                            deltas
                                .iter()
                                .map(|d| (&d.view_id, &d.schema_fingerprint, &d.delta))
                                .collect()
                        });
                    let hash_bytes = serde_json::to_vec(&(
                        "velorix-delta-checkpoint-v1",
                        &base_state_content_hash,
                        &prev_state_content_hash,
                        lower_bound_epoch,
                        &idempotency_key_text,
                        &demand_mode_for_delta,
                        &input_digests,
                        &output_delta_digests,
                    ))
                    .map_err(ApiError::internal)?;
                    let delta_state_content_hash = stable_bytes_hash(&hash_bytes);
                    // Skip cloning live output (even zero-copy Arc wrappers) when a
                    // cached appendable bag manifest can satisfy this tick via empty-delta
                    // reuse or O(|Delta|) BAG_CODEC_V4 tail append. If append later
                    // declines (e.g., tail-page cap reached), persistence fetches live
                    // output from the resident runtime as a clean fallback.
                    let include_live_output = !skip_live_output_clone;
                    if let Some(header) = guard
                        .checkpoint_header_for_delta(delta_state_content_hash, include_live_output)
                        .map_err(ApiError::bad_request)?
                    {
                        let precomputed_native_dag_output = if include_live_output
                            && matches!(
                                header.runtime_kind.as_str(),
                                "native_dag_v1" | "temporal_join_v1"
                            ) {
                            velorix_runtime::materialized_view_runtime::native_dag_live_output_batches(
                                guard.as_ref(),
                            )
                            .transpose()
                            .map_err(ApiError::bad_request)?
                        } else {
                            None
                        };
                        let dc = StandingRuntimeDeltaCheckpointV1 {
                            schema_version: 1,
                            base_checkpoint_key,
                            base_checkpoint_epoch,
                            base_state_payload_key,
                            base_state_content_hash,
                            delta_chain_len,
                            idempotency_key: idempotency_key_text,
                            demand_mode: demand_mode_for_delta,
                            input_batches: encoded_inputs,
                        };
                        let meta = DeltaCheckpointOutputMeta {
                            runtime_kind: header.runtime_kind,
                            output_schema: header.output_schema,
                            live_bag_output: header.live_bag_output,
                            live_keyed_output: header.live_keyed_output,
                            keyed_plan_json: header.keyed_plan_json,
                        };
                        return Ok::<_, ApiError>((
                            header.checkpoint,
                            precomputed_native_dag_output,
                            Some(Box::new(dc)),
                            Some(Box::new(meta)),
                        ));
                    }
                }
                let checkpoint = guard.checkpoint().map_err(ApiError::bad_request)?;
                let precomputed_native_dag_output =
                    velorix_runtime::materialized_view_runtime::native_dag_live_output_batches(
                        guard.as_ref(),
                    )
                    .transpose()
                    .map_err(ApiError::bad_request)?;
                Ok::<_, ApiError>((checkpoint, precomputed_native_dag_output, None, None))
            })
            .await
            .map_err(ApiError::internal)??;
        let result = StandingRuntimeApplyResult {
            checkpoint,
            output_deltas,
            staged_event_time_state,
            precomputed_native_dag_output,
            delta_checkpoint,
            delta_output_meta,
        };
        validate_standing_runtime_budget(&result.output_deltas, &result.checkpoint, budget_limits)?;
        Ok(result)
    })
    .await;
    if result.is_err() {
        if let Some(before) = before {
            *runtime
                .lock()
                .map_err(|_| ApiError::internal("standing runtime lock poisoned"))? =
                velorix_runtime::materialized_view_runtime::restore_standing_runtime_with_limits(
                    before,
                    state.runtime_resource_limits(),
                )
                .map_err(ApiError::internal)?;
        } else if let Some(view_id) = evict_view_id.as_deref() {
            let _ =
                view_admission::remove_standing_runtime_if_present(state, &evict_identity, view_id);
        }
    }
    result
}

pub(super) async fn apply_standing_runtime_changes_many_pure(
    runtime: SharedStandingRuntime,
    lower_bound_epoch: u64,
    idempotency_key: EpochIdempotencyKey,
    input_batches: Vec<RelationInputBatch>,
    demand_mode: Option<velorix_core::standing_program::DemandFrontierMode>,
) -> Result<Vec<ViewOutputDelta>, ApiError> {
    tokio::task::spawn_blocking(move || {
        let mut runtime = runtime
            .lock()
            .map_err(|_| ApiError::internal("standing runtime lock poisoned"))?;
        let logical_epoch =
            next_standing_runtime_logical_epoch(runtime.as_ref(), lower_bound_epoch)?;
        let commit = match demand_mode {
            Some(mode) => runtime.apply_demand_changes_delta_only(
                logical_epoch,
                idempotency_key,
                input_batches,
                mode,
            ),
            None => runtime.apply_changes_delta_only(logical_epoch, idempotency_key, input_batches),
        }
        .map_err(ApiError::bad_request)?;
        Ok(commit.output_deltas)
    })
    .await
    .map_err(ApiError::internal)?
}

pub(super) fn validate_standing_runtime_budget(
    output_deltas: &[ViewOutputDelta],
    checkpoint: &RuntimeCheckpoint,
    limits: StandingRuntimeBudgetLimits,
) -> Result<(), ApiError> {
    let output_delta_records = output_deltas
        .iter()
        .map(|delta| delta.delta.records().len())
        .sum::<usize>();
    if output_delta_records > limits.max_output_delta_records {
        return Err(ApiError::payload_too_large(format!(
            "standing runtime output delta record count {output_delta_records} exceeds configured limit {}",
            limits.max_output_delta_records
        )));
    }
    let state_payload_bytes = checkpoint
        .state_payload
        .as_ref()
        .map(|payload| payload.payload.len())
        .unwrap_or(0);
    if state_payload_bytes > limits.max_state_payload_bytes {
        return Err(ApiError::payload_too_large(format!(
            "standing runtime checkpoint state payload size {state_payload_bytes} exceeds configured limit {}",
            limits.max_state_payload_bytes
        )));
    }
    Ok(())
}
