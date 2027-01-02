use super::*;

// Opt-in metadata-only diagnostics for bounded cursor resolution. Drop also
// reports elapsed time when the deadline cancels a phase awaiting blocking work.
pub(super) struct CursorPhaseTimer {
    started: std::time::Instant,
    label: Option<String>,
}

impl CursorPhaseTimer {
    pub(super) fn new(view: &str, epoch: u64, phase: &str) -> Self {
        let label = (std::env::var_os("VELORIX_CURSOR_DIAGNOSTICS").is_some())
            .then(|| format!("view={view} epoch={epoch} phase={phase}"));
        if let Some(label) = &label {
            eprintln!("cursor_diagnostic start {label}");
        }
        Self {
            started: std::time::Instant::now(),
            label,
        }
    }
}

impl Drop for CursorPhaseTimer {
    fn drop(&mut self) {
        if let Some(label) = &self.label {
            eprintln!(
                "cursor_diagnostic end {label} elapsed_ms={}",
                self.started.elapsed().as_millis()
            );
        }
    }
}

pub(super) async fn persist_standing_runtime_checkpoint(
    state: &ApiState,
    view_id: &str,
    checkpoint: &RuntimeCheckpoint,
    output_deltas: &[ViewOutputDelta],
    context: StandingRuntimeCheckpointPersistContext,
    timer: Option<&mut IngestTimer>,
) -> Result<StandingRuntimeCheckpointWriteSummary, ApiError> {
    // The publication state machine retains several checkpoint records and
    // publication descriptors across object-store awaits. Keep that state off
    // the ingest/recovery caller's stack-backed future.
    Box::pin(persist_standing_runtime_checkpoint_inner(
        state,
        view_id,
        checkpoint,
        output_deltas,
        context,
        timer,
    ))
    .await
}

async fn persist_standing_runtime_checkpoint_inner(
    state: &ApiState,
    view_id: &str,
    checkpoint: &RuntimeCheckpoint,
    output_deltas: &[ViewOutputDelta],
    context: StandingRuntimeCheckpointPersistContext,
    mut timer: Option<&mut IngestTimer>,
) -> Result<StandingRuntimeCheckpointWriteSummary, ApiError> {
    let StandingRuntimeCheckpointPersistContext {
        demand_materialization,
        published_input_bootstrap,
        previous_record,
        replay_checkpoints_to_merge,
        owner,
        owner_renewal_failure,
        published_relation,
        producer_logical_plan,
        direct_view_inputs,
        validated_cursor_proofs,
        input_coverage,
        replace_replay_coverage,
        expected_relation_source_cuts,
        validated_relation_publications,
        staged_event_time_state,
        mut precomputed_native_dag_output,
        delta_checkpoint,
        mut delta_output_meta,
    } = context;
    let previous_record = match previous_record {
        Some(record) => Some(record),
        None => {
            read_latest_standing_runtime_checkpoint(state, &checkpoint.identity, view_id).await?
        }
    };
    let published_input_bootstrap = published_input_bootstrap.or_else(|| {
        previous_record
            .as_ref()
            .and_then(|record| record.published_input_bootstrap.clone())
    });
    if previous_record.as_ref().is_some_and(|previous| {
        checkpoint.logical_epoch <= previous.checkpoint.logical_epoch
            && demand_materialization != previous.demand_materialization
    }) {
        return Err(ApiError::conflict(
            "changed demand progress requires a new logical epoch",
        ));
    }
    if let Some(progress) = &published_input_bootstrap {
        progress.validate().map_err(meta_error_to_api)?;
    }
    let partial_bootstrap = demand_materialization
        .as_ref()
        .is_some_and(|demand| !demand.full_complete)
        || published_input_bootstrap
            .as_ref()
            .is_some_and(|progress| !progress.is_complete());
    if partial_bootstrap
        && (!direct_view_inputs.is_empty()
            || input_coverage.is_some()
            || !replay_checkpoints_to_merge.is_empty())
    {
        return Err(ApiError::bad_request(
            "partial published baseline cannot claim completed input coverage",
        ));
    }
    // Partial state is durable, but it is not an authoritative producer commit.
    let published_relation = if partial_bootstrap {
        None
    } else {
        published_relation
    };
    let checkpoint = match input_coverage {
        Some(input_coverage) => {
            let mut checkpoint = checkpoint.clone();
            checkpoint.input_coverage = Some(input_coverage);
            checkpoint
        }
        None if partial_bootstrap => {
            let mut checkpoint = checkpoint.clone();
            checkpoint.input_coverage = None;
            checkpoint.causal_cut = None;
            if checkpoint.input_frontiers.iter().any(|frontier| {
                let previous_offset = previous_record
                    .as_ref()
                    .and_then(|record| {
                        record.checkpoint.input_frontiers.iter().find(|previous| {
                            previous.relation_id == frontier.relation_id
                                && previous.relation_version == frontier.relation_version
                                && previous.stream_id == frontier.stream_id
                                && previous.partition_id == frontier.partition_id
                        })
                    })
                    .map_or(0, |previous| previous.committed_offset_exclusive);
                frontier.committed_offset_exclusive != previous_offset
            }) {
                return Err(ApiError::bad_request(
                    "partial baseline advanced a producer frontier",
                ));
            }
            checkpoint
        }
        None => {
            standing_runtime_checkpoint_with_authoritative_input_coverage(
                state,
                view_id,
                checkpoint,
                expected_relation_source_cuts.as_deref(),
                &validated_relation_publications,
                previous_record.as_ref(),
                demand_materialization.as_ref(),
            )
            .await?
        }
    };
    let checkpoint = &checkpoint;
    if !checkpoint.identity.view_ids.iter().any(|id| id == view_id) {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint identity does not include view `{view_id}`"
        )));
    }
    let checkpoint_key = ObjectKey::standing_runtime_checkpoint(
        &checkpoint.identity.tenant_id,
        &checkpoint.identity.program_id,
        view_id,
        checkpoint.logical_epoch,
        &checkpoint.state_root.content_hash,
    )
    .map_err(ApiError::bad_request)?;
    // A partial checkpoint is a state/CAS predecessor, not a producer commit.
    // Consolidate its unpublished changes before constructing the next commit.
    let completed_demand = demand_materialization
        .as_ref()
        .is_some_and(|progress| progress.full_complete)
        && published_relation.is_some();
    let demand_publication = if completed_demand
        && previous_record
            .as_ref()
            .is_none_or(|previous| previous.checkpoint.logical_epoch < checkpoint.logical_epoch)
    {
        Some(
            crate::demand_publication::consolidate_demand_publication_deltas(
                state,
                previous_record.as_ref(),
                checkpoint,
                view_id,
                published_relation.as_ref().expect("checked above"),
                output_deltas,
                crate::demand_publication::DemandPublicationLimits {
                    max_bytes: state.max_standing_runtime_expansion_bytes,
                    max_delta_records: state.max_standing_runtime_output_delta_records,
                },
            )
            .await?,
        )
    } else {
        None
    };
    let prior_coverage = match &demand_publication {
        Some(publication) => publication
            .last_published
            .as_ref()
            .and_then(|baseline| baseline.pointer.input_coverage.as_ref()),
        None => previous_record
            .as_ref()
            .and_then(|record| record.checkpoint.input_coverage.as_ref()),
    };
    if let Some(publication) = &demand_publication {
        if std::env::var_os("VELORIX_CURSOR_DIAGNOSTICS").is_some() {
            eprintln!(
                "demand_publication view={view_id} epoch={} baseline_epoch={:?} baseline_digest={:?} lineage={} fetched_bytes={}",
                checkpoint.logical_epoch,
                publication
                    .last_published
                    .as_ref()
                    .map(|baseline| baseline.pointer.logical_epoch),
                publication
                    .last_published
                    .as_ref()
                    .map(|baseline| baseline.commit_digest.as_str()),
                publication.visited_checkpoints,
                publication.fetched_bytes
            );
        }
    }
    let checkpoint = standing_runtime_checkpoint_with_prior_input_coverage(
        checkpoint,
        prior_coverage,
        published_relation.as_ref(),
    )?;
    let resolved_view_cursors = resolve_authoritative_direct_view_inputs(
        state,
        &checkpoint.identity.tenant_id,
        &direct_view_inputs,
        &validated_cursor_proofs,
    )
    .await?;
    let checkpoint = Arc::new(standing_runtime_checkpoint_with_causal_cut(
        &checkpoint,
        &resolved_view_cursors,
        published_relation.as_ref(),
    )?);
    let expected_previous = previous_record
        .as_ref()
        .map(standing_runtime_checkpoint_pointer_from_record);
    let delta_input_checkpoint = Arc::clone(&checkpoint);
    let delta_view = view_id.to_string();
    let demand_publication_is_some = demand_publication.is_some();
    let demand_publication_baseline_key = demand_publication
        .as_ref()
        .and_then(|p| p.last_published.as_ref())
        .map(|b| b.pointer.checkpoint_key.clone());
    let (delta_output, output_event_time_watermarks) = if let Some(publication) = demand_publication
    {
        let watermarks = derive_producer_output_watermarks_for_checkpoint(
            &checkpoint,
            producer_logical_plan.as_ref(),
            published_relation.as_ref(),
            &publication.output_deltas,
            previous_record.as_ref(),
        );
        (publication.output_deltas, watermarks)
    } else if completed_demand {
        // An identical completed checkpoint retry must reuse its authenticated
        // published delta, not consolidate that commit into itself.
        let previous = previous_record.as_ref().ok_or_else(|| {
            ApiError::bad_request("completed demand retry is missing its checkpoint")
        })?;
        if previous.checkpoint.logical_epoch != checkpoint.logical_epoch
            || previous.checkpoint.state_root.content_hash != checkpoint.state_root.content_hash
        {
            return Err(ApiError::conflict(
                "completed demand checkpoint retry changed state",
            ));
        }
        authenticated_demand_retry_output(
            state,
            previous,
            published_relation.as_ref().expect("checked above"),
        )
        .await?
    } else {
        let delta_output = output_deltas.to_vec();
        let watermarks = derive_producer_output_watermarks_for_checkpoint(
            &checkpoint,
            producer_logical_plan.as_ref(),
            published_relation.as_ref(),
            &delta_output,
            previous_record.as_ref(),
        );
        (delta_output, watermarks)
    };
    let delta_output_is_empty = delta_output.iter().all(|batch| {
        batch.delta.records().is_empty() || batch.delta.net_rows().is_ok_and(|rows| rows.is_empty())
    });
    let delta_key = checkpoint_key.clone();
    let delta_binding = published_relation.clone();
    let delta_watermarks = output_event_time_watermarks.clone();
    let (output_delta_publications, delta_output) = tokio::task::spawn_blocking(move || {
        let publications =
            standing_runtime_output_delta_records_for_checkpoint_with_binding_and_watermarks(
                &delta_input_checkpoint,
                &delta_view,
                &delta_output,
                &delta_key,
                delta_binding.as_ref(),
                &delta_watermarks,
            )?;
        Ok::<_, ApiError>((publications, delta_output))
    })
    .await
    .map_err(ApiError::internal)??;
    let (state_payload_key, state_payload_record) = if let Some(dc) = delta_checkpoint.as_ref() {
        let base_key = ObjectKey::parse_standing_runtime_state_payload(&dc.base_state_payload_key)
            .map_err(ApiError::bad_request)?
            .0;
        (base_key, None)
    } else {
        let payload_checkpoint = Arc::clone(&checkpoint);
        let payload_view = view_id.to_string();
        let (key, rec) = tokio::task::spawn_blocking(move || {
            standing_runtime_state_payload_record_for_checkpoint(&payload_checkpoint, &payload_view)
        })
        .await
        .map_err(ApiError::internal)??;
        (key, Some(rec))
    };
    let checkpoint_path = ObjectPath::from(checkpoint_key.as_str());
    // Keep descriptor hydration and validation out of the ingest/recovery caller's future.
    // Skip unconditional pre-write S3 GET on brand-new epochs; PutMode::Create
    // handles duplicate/legacy replays lazily in the AlreadyExists branch.
    let existing_legacy_record: Option<StandingRuntimeCheckpointRecord> = None;
    let mut write_summary = StandingRuntimeCheckpointWriteSummary {
        output_delta_writes: output_delta_publications.len(),
        state_payload_writes: usize::from(state_payload_record.is_some()),
        checkpoint_record_writes: 1,
        checkpoint_pointer_writes: usize::from(state.meta_store.is_some()),
        compaction_scheduled: 0,
        output_refs: Vec::new(),
    };
    let allow_inline = state.inline_small_checkpoint_artifacts && existing_legacy_record.is_none();
    let delta_fut = async {
        if allow_inline {
            let mut deferred = Vec::with_capacity(output_delta_publications.len());
            let mut persisted_writes = 0usize;
            for publication in &output_delta_publications {
                let record = publication.delta_record.clone();
                let pre_parsed_delta = Arc::clone(&publication.consolidated_delta);
                let max_state_bytes = state.max_standing_runtime_state_payload_bytes;
                let (bytes, record, pre_parsed_delta) = tokio::task::spawn_blocking(move || {
                    let bytes = output_delta_record::encode_with_delta(
                        &record,
                        Some(&pre_parsed_delta),
                        max_state_bytes,
                    )?;
                    Ok::<_, ApiError>((bytes, record, pre_parsed_delta))
                })
                .await
                .map_err(ApiError::internal)??;
                state.parsed_output_delta_cache.insert(
                    publication.delta_key.as_str().to_owned(),
                    &bytes,
                    Arc::new(record),
                    pre_parsed_delta,
                );
                if bytes.len() <= MAX_INLINE_CHECKPOINT_ARTIFACT_BYTES {
                    deferred.push((publication.delta_key.clone(), bytes));
                } else {
                    persist_standing_runtime_output_delta_bytes(
                        state,
                        &publication.delta_key,
                        bytes,
                    )
                    .await?;
                    persisted_writes += 1;
                }
            }
            Ok::<_, ApiError>((deferred, persisted_writes))
        } else {
            for publication in &output_delta_publications {
                let record = publication.delta_record.clone();
                let pre_parsed_delta = Arc::clone(&publication.consolidated_delta);
                let max_state_bytes = state.max_standing_runtime_state_payload_bytes;
                let (bytes, record, pre_parsed_delta) = tokio::task::spawn_blocking(move || {
                    let bytes = output_delta_record::encode_with_delta(
                        &record,
                        Some(&pre_parsed_delta),
                        max_state_bytes,
                    )?;
                    Ok::<_, ApiError>((bytes, record, pre_parsed_delta))
                })
                .await
                .map_err(ApiError::internal)??;
                state.parsed_output_delta_cache.insert(
                    publication.delta_key.as_str().to_owned(),
                    &bytes,
                    Arc::new(record),
                    pre_parsed_delta,
                );
                persist_standing_runtime_output_delta_bytes(state, &publication.delta_key, bytes)
                    .await?;
            }
            Ok::<_, ApiError>((Vec::new(), output_delta_publications.len()))
        }
    };
    let state_payload_fut = async {
        let Some(record) = state_payload_record else {
            // Delta checkpoint reuses the immutable base `.state-payload.arrow`.
            return Ok::<usize, ApiError>(0);
        };
        let writes =
            persist_standing_runtime_state_payload(state, &state_payload_key, &record).await?;
        drop(record);
        Ok::<usize, ApiError>(writes)
    };
    let pages_fut = async {
        // Replaying a legacy immutable descriptor must retain its original publication refs.
        // All bag outputs stream through the single unified page-by-page publisher so
        // small and multi-million-row outputs share one path with bounded memory.
        let mut streamed_manifest_key: Option<ObjectKey> = None;
        let mut deferred_manifest: Option<(
            ObjectKey,
            StandingRuntimeOutputManifestRecord,
            Vec<u8>,
        )> = None;
        let mut deferred_pages: Vec<InlineArtifactBytesV1> = Vec::new();
        let can_empty_delta_reuse = existing_legacy_record.is_none()
            && !replace_replay_coverage
            && published_input_bootstrap
                .as_ref()
                .is_none_or(|b| b.is_complete())
            && !completed_demand
            && delta_output_is_empty
            && (demand_materialization.is_none() || demand_publication_is_some)
            && previous_record.as_ref().is_some_and(|prev| {
                prev.checkpoint.logical_epoch < checkpoint.logical_epoch
                    && (!demand_publication_is_some
                        || demand_publication_baseline_key.as_deref()
                            == Some(prev.checkpoint_key.as_str()))
            });
        let can_positive_delta_append = existing_legacy_record.is_none()
            && !replace_replay_coverage
            && published_input_bootstrap
                .as_ref()
                .is_none_or(|b| b.is_complete())
            && !completed_demand
            && !delta_output_is_empty
            && delta_output.len() == 1
            && delta_output[0].view_id == view_id
            && delta_output[0]
                .delta
                .net_rows()
                .is_ok_and(|rows| !rows.is_empty() && rows.iter().all(|r| r.weight > 0))
            && (demand_materialization.is_none() || demand_publication_is_some)
            && previous_record.as_ref().is_some_and(|prev| {
                prev.checkpoint.logical_epoch < checkpoint.logical_epoch
                    && (!demand_publication_is_some
                        || demand_publication_baseline_key.as_deref()
                            == Some(prev.checkpoint_key.as_str()))
            });
        let delta_page_index = delta_output_meta.as_ref().map(|meta| {
            materialized_output_pages::page_index_for_runtime_kind(
                &meta.runtime_kind,
                meta.output_schema.clone(),
            )
        });
        let supports_output_pages = delta_page_index.is_some()
            || materialized_output_pages::supports_checkpoint(&checkpoint);
        let prev_manifest_for_cow = if existing_legacy_record.is_none()
            && previous_record
                .as_ref()
                .is_some_and(|prev| prev.checkpoint.logical_epoch < checkpoint.logical_epoch)
        {
            let prev_rec = previous_record.as_ref().expect("checked above");
            load_previous_materialized_manifest_for_cow(
                state,
                prev_rec,
                view_id,
                (can_empty_delta_reuse || can_positive_delta_append) && supports_output_pages,
            )
            .await
        } else {
            None
        };
        if can_empty_delta_reuse && supports_output_pages {
            if let Some(prev_manifest) = prev_manifest_for_cow.as_ref() {
                let reused = if let Some(ref idx) = delta_page_index {
                    Box::pin(
                        materialized_output_pages::reuse_unchanged_manifest_for_empty_delta_with_index_for_inline(
                            state,
                            &checkpoint,
                            view_id,
                            &checkpoint_key,
                            prev_manifest,
                            idx,
                            allow_inline,
                        ),
                    )
                    .await
                } else {
                    Box::pin(
                        materialized_output_pages::reuse_unchanged_manifest_for_empty_delta_for_inline(
                            state,
                            &checkpoint,
                            view_id,
                            &checkpoint_key,
                            prev_manifest,
                            allow_inline,
                        ),
                    )
                    .await
                };
                if let Ok(Some((manifest_key, manifest, manifest_bytes))) = reused {
                    if let Some(bytes) = manifest_bytes {
                        deferred_manifest = Some((manifest_key.clone(), manifest, bytes));
                    }
                    streamed_manifest_key = Some(manifest_key);
                }
            }
        }
        if streamed_manifest_key.is_none() && can_positive_delta_append && supports_output_pages {
            if let Some(prev_manifest) = prev_manifest_for_cow.as_ref() {
                let maybe_expected_index = delta_page_index.clone().or_else(|| {
                    materialized_output_pages::is_bag_codec(&prev_manifest.output_encoding)
                        .then(|| {
                            serde_json::from_value(prev_manifest.published_output.clone()).ok()
                        })
                        .flatten()
                });
                if let Some(expected_index) = maybe_expected_index {
                    if let Ok(Some((manifest_key, manifest, manifest_bytes, pages))) = Box::pin(
                        materialized_output_pages::append_bag_delta_pages_with_index(
                            state,
                            &checkpoint,
                            view_id,
                            &checkpoint_key,
                            prev_manifest,
                            &expected_index,
                            &delta_output[0].delta,
                            allow_inline,
                        ),
                    )
                    .await
                    {
                        if let Some(bytes) = manifest_bytes {
                            deferred_manifest = Some((manifest_key.clone(), manifest, bytes));
                        }
                        deferred_pages = pages;
                        streamed_manifest_key = Some(manifest_key);
                    }
                }
            }
        }
        let publication = if existing_legacy_record.is_some() || streamed_manifest_key.is_some() {
            None
        } else if let (Some(meta), Some(page_index)) = (delta_output_meta.take(), delta_page_index)
        {
            let mut meta = *meta;
            if matches!(
                meta.runtime_kind.as_str(),
                "native_dag_v1" | "temporal_join_v1"
            ) {
                let (schema, batches) = match precomputed_native_dag_output.take() {
                    Some(precomputed) => precomputed,
                    None => {
                        let runtime = state
                            .standing_runtime(&checkpoint.identity, view_id)?
                            .ok_or_else(|| {
                                ApiError::internal(
                                    "delta checkpoint missing precomputed native DAG output",
                                )
                            })?;
                        tokio::task::spawn_blocking(move || {
                            let guard = runtime.lock().map_err(|_| {
                                ApiError::internal("standing runtime lock poisoned")
                            })?;
                            velorix_runtime::materialized_view_runtime::native_dag_live_output_batches(
                                guard.as_ref(),
                            )
                            .transpose()
                            .map_err(ApiError::bad_request)?
                            .ok_or_else(|| {
                                ApiError::internal(
                                    "delta checkpoint missing precomputed native DAG output",
                                )
                            })
                        })
                        .await
                        .map_err(ApiError::internal)??
                    }
                };
                if let Some((manifest_key, manifest, manifest_bytes, pages)) = Box::pin(
                    materialized_output_pages::publish_bag_output_pages_from_batches_with_index_for_inline(
                        state,
                        &checkpoint,
                        view_id,
                        &checkpoint_key,
                        page_index,
                        schema,
                        batches,
                        prev_manifest_for_cow.as_ref(),
                        allow_inline,
                    ),
                )
                .await?
                {
                    if let Some(bytes) = manifest_bytes {
                        deferred_manifest = Some((manifest_key.clone(), manifest, bytes));
                    }
                    deferred_pages = pages;
                    streamed_manifest_key = Some(manifest_key);
                }
                None
            } else {
                if meta.live_bag_output.is_none() && meta.live_keyed_output.is_none() {
                    // Fallback: append/reuse declined after `ingest_epoch` skipped live-output cloning.
                    if let Some(runtime) = state.standing_runtime(&checkpoint.identity, view_id)? {
                        let cp_hash = checkpoint.state_root.content_hash.clone();
                        let refreshed = tokio::task::spawn_blocking(move || {
                            let guard = runtime.lock().map_err(|_| {
                                ApiError::internal("standing runtime lock poisoned")
                            })?;
                            guard
                                .checkpoint_header_for_delta(cp_hash, true)
                                .map_err(ApiError::bad_request)
                        })
                        .await
                        .map_err(ApiError::internal)??;
                        if let Some(header) = refreshed {
                            meta.live_bag_output = header.live_bag_output;
                            meta.live_keyed_output = header.live_keyed_output;
                            meta.keyed_plan_json = header.keyed_plan_json;
                        }
                    }
                }
                if let Some(bag) = meta.live_bag_output {
                    if let Some((manifest_key, manifest, manifest_bytes, pages)) = Box::pin(
                        materialized_output_pages::publish_bag_output_pages_with_index_for_inline(
                            state,
                            &checkpoint,
                            view_id,
                            &checkpoint_key,
                            page_index,
                            bag,
                            prev_manifest_for_cow.as_ref(),
                            allow_inline,
                        ),
                    )
                    .await?
                    {
                        if let Some(bytes) = manifest_bytes {
                            deferred_manifest = Some((manifest_key.clone(), manifest, bytes));
                        }
                        deferred_pages = pages;
                        streamed_manifest_key = Some(manifest_key);
                    }
                    None
                } else if let Some(live_keyed) = meta.live_keyed_output {
                    materialized_output_pages::checkpoint_publication_from_live_keyed_with_cow(
                        state,
                        &checkpoint,
                        view_id,
                        &checkpoint_key,
                        &meta.runtime_kind,
                        &meta.output_schema,
                        &live_keyed,
                        meta.keyed_plan_json.as_ref(),
                        prev_manifest_for_cow.as_ref(),
                    )?
                } else {
                    None
                }
            }
        } else {
            let generic = materialized_output_pages::generic_checkpoint_family(&checkpoint);
            let can_stream_bag = (state.meta_store.is_some() || !generic)
                && materialized_output_pages::supports_checkpoint(&checkpoint);
            let mut has_bag_output = false;
            if can_stream_bag {
                let is_native_dag = checkpoint.state_payload.as_ref().is_some_and(|payload| {
                    payload
                        .payload
                        .field::<String>("runtime_kind")
                        .ok()
                        .flatten()
                        .is_some_and(|kind| {
                            matches!(kind.as_str(), "native_dag_v1" | "temporal_join_v1")
                        })
                });
                let streamed = if is_native_dag {
                    let (schema, batches) = if let Some(precomputed) =
                        precomputed_native_dag_output.take()
                    {
                        precomputed
                    } else {
                        let snapshot_checkpoint = Arc::clone(&checkpoint);
                        let limits = state.runtime_resource_limits();
                        tokio::task::spawn_blocking(move || {
                            velorix_runtime::materialized_view_runtime::native_dag_checkpoint_output_batches_with_limits(
                                &snapshot_checkpoint,
                                limits,
                            )
                            .map_err(|error| ApiError::internal(error.to_string()))
                        })
                        .await
                        .map_err(ApiError::internal)??
                    };
                    has_bag_output = true;
                    Box::pin(
                        materialized_output_pages::publish_bag_output_pages_from_batches_for_inline(
                            state,
                            &checkpoint,
                            view_id,
                            &checkpoint_key,
                            schema,
                            batches,
                            prev_manifest_for_cow.as_ref(),
                            allow_inline,
                        ),
                    )
                    .await
                } else {
                    let snapshot_checkpoint = Arc::clone(&checkpoint);
                    let limits = state.runtime_resource_limits();
                    let maybe_bag = tokio::task::spawn_blocking(move || {
                        velorix_runtime::materialized_view_runtime::bag_checkpoint_published_output_with_limits(
                            &snapshot_checkpoint,
                            limits,
                        )
                        .map_err(|error| ApiError::internal(error.to_string()))
                    })
                    .await
                    .map_err(ApiError::internal)??;
                    if let Some(bag) = maybe_bag {
                        has_bag_output = true;
                        Box::pin(
                            materialized_output_pages::publish_bag_output_pages_for_inline(
                                state,
                                &checkpoint,
                                view_id,
                                &checkpoint_key,
                                bag,
                                prev_manifest_for_cow.as_ref(),
                                allow_inline,
                            ),
                        )
                        .await
                    } else {
                        Ok(None)
                    }
                };
                match streamed {
                    Ok(Some((manifest_key, manifest, manifest_bytes, pages))) => {
                        if let Some(bytes) = manifest_bytes {
                            deferred_manifest = Some((manifest_key.clone(), manifest, bytes));
                        }
                        deferred_pages = pages;
                        streamed_manifest_key = Some(manifest_key);
                    }
                    Ok(None) => {}
                    Err(error) if generic && error.status == StatusCode::BAD_REQUEST => {}
                    Err(error) => return Err(error),
                }
            }
            if streamed_manifest_key.is_some() {
                None
            } else if can_stream_bag
                && !has_bag_output
                && materialized_output_pages::supports_checkpoint(&checkpoint)
            {
                materialized_output_pages::checkpoint_publication_with_cow(
                    state,
                    &checkpoint,
                    view_id,
                    &checkpoint_key,
                    prev_manifest_for_cow.as_ref(),
                )?
            } else if materialized_output_pages::supports_checkpoint(&checkpoint)
                || demand_materialization.is_some()
                || published_relation.is_some()
            {
                // Legacy JSON fallback strictly for checkpoints without a streamable bag output.
                let snapshot_checkpoint = Arc::clone(&checkpoint);
                let snapshot_view = view_id.to_string();
                let snapshot_key = checkpoint_key.clone();
                let limits = state.runtime_resource_limits();
                tokio::task::spawn_blocking(move || {
                    let Some(published_output) =
                        standing_runtime_checkpoint_published_output_with_limits(
                            &snapshot_checkpoint,
                            limits,
                        )
                    else {
                        return Ok(None);
                    };
                    standing_runtime_output_publication(
                        &snapshot_checkpoint,
                        &snapshot_view,
                        &snapshot_key,
                        published_output,
                    )
                    .map(Some)
                })
                .await
                .map_err(ApiError::internal)??
            } else {
                materialized_output_pages::checkpoint_publication_with_cow(
                    state,
                    &checkpoint,
                    view_id,
                    &checkpoint_key,
                    prev_manifest_for_cow.as_ref(),
                )?
            }
        };
        if let Some(publication) = &publication {
            if allow_inline {
                let mut deferred_page_bytes = 0usize;
                for (key, page) in &publication.page_records {
                    if !materialized_output_pages::is_materialized_codec(&page.output_encoding) {
                        persist_standing_runtime_output_page(state, key, page).await?;
                        continue;
                    }
                    let page = page.clone();
                    let bytes = tokio::task::spawn_blocking(move || {
                        materialized_output_pages::encode_page(&page)
                    })
                    .await
                    .map_err(ApiError::internal)??;
                    if bytes.len() <= MAX_INLINE_CHECKPOINT_ARTIFACT_BYTES
                        && deferred_page_bytes.saturating_add(bytes.len())
                            <= MAX_INLINE_CHECKPOINT_TOTAL_BYTES
                    {
                        deferred_page_bytes = deferred_page_bytes.saturating_add(bytes.len());
                        deferred_pages.push(InlineArtifactBytesV1 {
                            object_key: key.as_str().to_owned(),
                            bytes,
                        });
                    } else {
                        persist_standing_runtime_output_page_bytes(state, key, bytes).await?;
                    }
                }
            } else {
                for (key, page) in &publication.page_records {
                    persist_standing_runtime_output_page(state, key, page).await?;
                }
            }
            if allow_inline {
                let record = publication.manifest_record.clone();
                let encoded = tokio::task::spawn_blocking(move || serde_json::to_vec(&record))
                    .await
                    .map_err(ApiError::internal)?
                    .map_err(ApiError::internal)?;
                if encoded.len() <= MAX_INLINE_CHECKPOINT_ARTIFACT_BYTES {
                    deferred_manifest = Some((
                        publication.manifest_key.clone(),
                        publication.manifest_record.clone(),
                        encoded,
                    ));
                } else {
                    persist_standing_runtime_output_manifest_bytes(
                        state,
                        &publication.manifest_key,
                        encoded,
                    )
                    .await?;
                }
            } else {
                persist_standing_runtime_output_manifest(
                    state,
                    &publication.manifest_key,
                    &publication.manifest_record,
                )
                .await?;
            }
        }
        Ok::<_, ApiError>((
            streamed_manifest_key,
            publication,
            deferred_manifest,
            deferred_pages,
        ))
    };
    let (delta_res, state_payload_res, pages_res) =
        tokio::join!(delta_fut, state_payload_fut, pages_fut);
    let (deferred_deltas, mut persisted_delta_writes) = delta_res?;
    let state_payload_writes = state_payload_res?;
    let (streamed_manifest_key, publication, deferred_manifest, deferred_pages) = pages_res?;
    let mut inline_total_bytes = 0usize;
    let mut inline_output_deltas_vec = Vec::new();
    for (delta_key, bytes) in deferred_deltas {
        if bytes.len() <= MAX_INLINE_CHECKPOINT_ARTIFACT_BYTES
            && inline_total_bytes.saturating_add(bytes.len()) <= MAX_INLINE_CHECKPOINT_TOTAL_BYTES
        {
            inline_total_bytes = inline_total_bytes.saturating_add(bytes.len());
            inline_output_deltas_vec.push(InlineArtifactBytesV1 {
                object_key: delta_key.as_str().to_owned(),
                bytes,
            });
        } else {
            persist_standing_runtime_output_delta_bytes(state, &delta_key, bytes).await?;
            persisted_delta_writes += 1;
        }
    }
    let inline_output_manifest = if let Some((manifest_key, manifest, bytes)) = deferred_manifest {
        if bytes.len() <= MAX_INLINE_CHECKPOINT_ARTIFACT_BYTES
            && inline_total_bytes.saturating_add(bytes.len()) <= MAX_INLINE_CHECKPOINT_TOTAL_BYTES
        {
            inline_total_bytes = inline_total_bytes.saturating_add(bytes.len());
            Some(Box::new(manifest))
        } else {
            persist_standing_runtime_output_manifest_bytes(state, &manifest_key, bytes).await?;
            None
        }
    } else {
        None
    };
    let mut inline_output_pages_vec = Vec::new();
    for page in deferred_pages {
        if page.bytes.len() <= MAX_INLINE_CHECKPOINT_ARTIFACT_BYTES
            && inline_total_bytes.saturating_add(page.bytes.len())
                <= MAX_INLINE_CHECKPOINT_TOTAL_BYTES
        {
            inline_total_bytes = inline_total_bytes.saturating_add(page.bytes.len());
            inline_output_pages_vec.push(page);
        } else {
            let page_key = ObjectKey::parse_standing_runtime_output_page(&page.object_key)
                .map_err(ApiError::bad_request)?
                .0;
            persist_standing_runtime_output_page_bytes(state, &page_key, page.bytes).await?;
        }
    }
    let inline_output_deltas =
        (!inline_output_deltas_vec.is_empty()).then(|| inline_output_deltas_vec.into_boxed_slice());
    let inline_output_pages =
        (!inline_output_pages_vec.is_empty()).then(|| inline_output_pages_vec.into_boxed_slice());
    write_summary.output_delta_writes = persisted_delta_writes;
    write_summary.state_payload_writes = state_payload_writes;
    if let Some(timer) = timer.as_mut() {
        timer.mark("checkpoint_output_delta");
        timer.mark("checkpoint_state_payload");
    }
    let checkpoint_for_record = standing_runtime_checkpoint_with_durable_publication_refs(
        &checkpoint,
        streamed_manifest_key.as_ref().or_else(|| {
            publication
                .as_ref()
                .map(|publication| &publication.manifest_key)
        }),
        &output_delta_publications,
        &state_payload_key,
    );
    let duplicate_checkpoint = expected_previous.as_ref().is_some_and(|pointer| {
        pointer.checkpoint_key == checkpoint_key.as_str()
            && pointer.logical_epoch == checkpoint.logical_epoch
            && pointer.content_hash == checkpoint.state_root.content_hash
            && pointer.output_manifest_refs == checkpoint_for_record.output_manifest_refs
            && pointer.input_coverage == checkpoint_for_record.input_coverage
            && previous_record.as_ref().is_some_and(|record| {
                record.checkpoint.causal_cut == checkpoint_for_record.causal_cut
                    && record.demand_materialization == demand_materialization
                    && record.output_event_time_watermarks == output_event_time_watermarks
                    && record.delta_checkpoint == delta_checkpoint
            })
    });
    write_summary.output_refs = checkpoint_for_record.output_manifest_refs.clone();
    let previous_checkpoint = if duplicate_checkpoint {
        previous_record
            .as_ref()
            .and_then(|record| record.previous_checkpoint.clone())
    } else {
        expected_previous.clone()
    };
    let replay_checkpoints = if replace_replay_coverage {
        replay_checkpoints_to_merge
    } else {
        merged_standing_runtime_replay_checkpoints(
            previous_record.as_ref(),
            replay_checkpoints_to_merge,
        )
    };
    if let Some(demand) = &demand_materialization {
        demand.validate_checkpoint(&checkpoint_for_record)?;
        let bytes = velorix_core::arrow_state::ArrowState::measure_serializable(
            demand,
            state.max_standing_runtime_state_payload_bytes,
        )
        .map_err(ApiError::bad_request)?;
        if bytes > state.max_standing_runtime_state_payload_bytes {
            return Err(ApiError::bad_request(
                "demand coverage exceeds checkpoint resource budget",
            ));
        }
    }
    let record = StandingRuntimeCheckpointRecord {
        demand_materialization,
        published_input_bootstrap,
        schema_version: 1,
        record_kind: "standing_runtime_checkpoint_v1".to_string(),
        view_id: view_id.to_string(),
        checkpoint_key: checkpoint_key.as_str().to_string(),
        previous_checkpoint,
        checkpoint: checkpoint_for_record,
        replay_checkpoints,
        output_event_time_watermarks,
        delta_checkpoint,
        inline_output_manifest,
        inline_output_deltas,
        inline_output_pages,
        manifest_hash: String::new(),
    };
    let bytes = checkpoint_record::encode(&record, checkpoint_record::MAX_ENCODED_RECORD_BYTES)?;
    let candidate = if let Some(existing) = existing_legacy_record {
        let existing_bytes =
            checkpoint_record::encode(&existing, checkpoint_record::MAX_ENCODED_RECORD_BYTES)?;
        if existing_bytes != bytes {
            return Err(ApiError::conflict(format!(
                "standing runtime checkpoint conflict at {}",
                checkpoint_key.as_str()
            )));
        }
        standing_runtime_checkpoint_pointer_from_record(&existing)
    } else {
        let result = state
            .store
            .put_opts(
                &checkpoint_path,
                bytes::Bytes::from(bytes.clone()).into(),
                PutMode::Create.into(),
            )
            .await;
        match result {
            Ok(_) => {
                register_freshly_encoded_inline_checkpoint_artifacts(state, &record)?;
                if let Some(cache) = state.materialized_read_cache.as_ref() {
                    if let Ok(key) = checkpoint_read_cache_key(state, &checkpoint_path) {
                        let encoded_size = bytes.len() as u64;
                        let manifest_hash = stable_bytes_hash(&bytes);
                        let mut cached_record = record.clone();
                        cached_record.manifest_hash = manifest_hash.clone();
                        let tenant_id = cached_record.checkpoint.identity.tenant_id.clone();
                        let program_id = cached_record.checkpoint.identity.program_id.clone();
                        let view_id = cached_record.view_id.clone();
                        cache
                            .insert_validated(key.clone(), bytes::Bytes::from(bytes.clone()))
                            .await;
                        cache.cache_decoded_checkpoint_record(
                            &key,
                            &tenant_id,
                            &program_id,
                            &view_id,
                            &key.codec,
                            Arc::new(cached_record),
                            encoded_size,
                            manifest_hash,
                        );
                    }
                }
                standing_runtime_checkpoint_pointer_from_record(&record)
            }
            Err(object_store::Error::AlreadyExists { .. }) => {
                let existing = state
                    .store
                    .get(&checkpoint_path)
                    .await
                    .map_err(ApiError::internal)?
                    .bytes()
                    .await
                    .map_err(ApiError::internal)?;
                if existing.as_ref() == bytes.as_slice() {
                    register_freshly_encoded_inline_checkpoint_artifacts(state, &record)?;
                    standing_runtime_checkpoint_pointer_from_record(&record)
                } else if let Some(legacy) = Box::pin(read_validated_legacy_checkpoint_record(
                    state,
                    view_id,
                    &checkpoint,
                    &checkpoint_key,
                    &output_delta_publications,
                    &state_payload_key,
                ))
                .await?
                {
                    standing_runtime_checkpoint_pointer_from_record(&legacy)
                } else {
                    return Err(ApiError::conflict(format!(
                        "standing runtime checkpoint conflict at {}",
                        checkpoint_key.as_str()
                    )));
                }
            }
            Err(error) => return Err(ApiError::internal(error)),
        }
    };
    if let Some(timer) = timer.as_mut() {
        timer.mark("checkpoint_record");
    }
    if let Some(failure) = owner_renewal_failure {
        if let Some(error) = failure
            .lock()
            .map_err(|_| ApiError::internal("owner renewal state poisoned"))?
            .as_ref()
        {
            return Err(ApiError::conflict(format!(
                "backfill owner renewal failed before publication: {error}"
            )));
        }
    }
    publish_standing_runtime_checkpoint_pointer(
        state,
        expected_previous,
        candidate.clone(),
        owner,
        expected_relation_source_cuts,
    )
    .await?;
    if let Some(runtime) = state.standing_runtime(&checkpoint.identity, view_id)? {
        let mut runtime = runtime
            .lock()
            .map_err(|_| ApiError::internal("standing runtime lock poisoned"))?;
        if runtime.logical_epoch() == checkpoint.logical_epoch {
            runtime
                .acknowledge_event_time_state(&staged_event_time_state)
                .map_err(ApiError::bad_request)?;
        }
    }
    trim_process_allocator();
    if let Some(timer) = timer.as_mut() {
        timer.mark("checkpoint_pointer");
    }
    state.set_standing_runtime_committed_checkpoint(
        &checkpoint.identity,
        view_id,
        Some(candidate),
    )?;
    // Publication has succeeded. Residency is a best-effort count bound, and
    // must neither turn that commit into a failure nor evict its current runtime.
    let _current_runtime_pin = state
        .standing_runtime(&checkpoint.identity, view_id)
        .ok()
        .flatten();
    if let Err(error) = state.prune_standing_runtime_residents() {
        eprintln!("standing runtime residency pruning failed after publication: {error}");
    }
    checkpoint_gc::maybe_spawn_background_checkpoint_gc_after_compaction(
        state,
        view_id,
        record.delta_checkpoint.is_none(),
    );
    if maybe_spawn_background_view_output_compaction_after_checkpoint(
        state,
        view_id,
        checkpoint.logical_epoch,
    ) {
        write_summary.compaction_scheduled = 1;
    }

    Ok(write_summary)
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(super) fn trim_process_allocator() {
    use std::sync::atomic::{AtomicU64, Ordering};
    static LAST_TRIM_MS: AtomicU64 = AtomicU64::new(0);
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    let prev = LAST_TRIM_MS.load(Ordering::Relaxed);
    if now_ms.saturating_sub(prev) < 5_000
        || LAST_TRIM_MS
            .compare_exchange(prev, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
    {
        return;
    }
    extern "C" {
        fn malloc_trim(pad: usize) -> i32;
    }
    // SAFETY: `malloc_trim(0)` is a thread-safe glibc hint that returns free
    // heap pages from allocator arenas back to the OS kernel.
    unsafe {
        let _ = malloc_trim(0);
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub(super) fn trim_process_allocator() {}

async fn authenticated_demand_retry_output(
    state: &ApiState,
    previous: &StandingRuntimeCheckpointRecord,
    binding: &PublishedRelationBindingV1,
) -> Result<
    (
        Vec<ViewOutputDelta>,
        Vec<velorix_core::standing_program::InputEventTimeWatermark>,
    ),
    ApiError,
> {
    let pointer = standing_runtime_checkpoint_pointer_from_record(previous);
    let header = read_standing_runtime_checkpoint_header_from_pointer(
        state,
        &pointer.tenant_id,
        &pointer.program_id,
        &pointer.view_id,
        &pointer,
    )
    .await?;
    let digest = producer_cursor_digest_from_header(&header, binding)?;
    let key = header
        .checkpoint
        .output_manifest_refs
        .iter()
        .find_map(|reference| reference.strip_prefix(STANDING_RUNTIME_OUTPUT_COMMIT_REF_PREFIX))
        .ok_or_else(|| ApiError::bad_request("completed demand retry has no producer commit"))?;
    let (key, _) = ObjectKey::parse_standing_runtime_output_delta(key.to_string())
        .map_err(ApiError::bad_request)?;
    let bytes = read_object_bytes_bounded(
        state,
        &ObjectPath::from(key.as_str()),
        Some(state.max_standing_runtime_expansion_bytes as u64),
    )
    .await?;
    let record =
        output_delta_record::decode(&bytes, state.max_standing_runtime_state_payload_bytes)?;
    validate_standing_runtime_output_delta_record(&key, &record)?;
    if record
        .producer_commit
        .as_ref()
        .is_none_or(|commit| commit.producer_commit_digest != digest)
        || record.schema_fingerprint != binding.relation.schema_fingerprint
        || record.output_event_time_watermarks != header.output_event_time_watermarks
    {
        return Err(ApiError::bad_request(
            "completed demand retry commit identity mismatch",
        ));
    }
    let delta: DeltaBatch =
        serde_json::from_value(record.output_delta).map_err(ApiError::bad_request)?;
    if delta.records().len() > state.max_standing_runtime_output_delta_records {
        return Err(ApiError::bad_request(
            "completed demand retry delta exceeds record budget",
        ));
    }
    Ok((
        vec![ViewOutputDelta {
            view_id: pointer.view_id,
            schema_fingerprint: record.schema_fingerprint,
            delta,
        }],
        record.output_event_time_watermarks,
    ))
}

async fn read_validated_legacy_checkpoint_record(
    state: &ApiState,
    view_id: &str,
    checkpoint: &RuntimeCheckpoint,
    checkpoint_key: &ObjectKey,
    output_delta_publications: &[StandingRuntimeDeltaPublication],
    state_payload_key: &ObjectKey,
) -> Result<Option<StandingRuntimeCheckpointRecord>, ApiError> {
    let object = match state
        .store
        .get(&ObjectPath::from(checkpoint_key.as_str()))
        .await
    {
        Ok(object) => object,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(ApiError::internal(error)),
    };
    let bytes = collect_object_bytes_bounded(object, Some(16 * 1024 * 1024)).await?;
    let mut record =
        standing_runtime_checkpoint_record_from_slice(&bytes).map_err(ApiError::bad_request)?;
    let pointer = standing_runtime_checkpoint_pointer_from_record(&record);
    validate_standing_runtime_checkpoint_record(&checkpoint.identity, view_id, &pointer, &record)?;
    if record.checkpoint_key != checkpoint_key.as_str() {
        return Err(ApiError::conflict(
            "standing runtime checkpoint key mismatch",
        ));
    }
    hydrate_standing_runtime_checkpoint_state_payload(state, &mut record).await?;
    record
        .checkpoint
        .validate_identity(&checkpoint.identity)
        .map_err(ApiError::bad_request)?;
    validate_standing_runtime_checkpoint_output_manifest_records(state, &record).await?;
    validate_standing_runtime_checkpoint_replay_frontiers(&record)?;
    let payload = record.checkpoint.state_payload.take();
    let legacy_checkpoint = standing_runtime_checkpoint_with_durable_publication_refs(
        checkpoint,
        None,
        output_delta_publications,
        state_payload_key,
    );
    if record.checkpoint == legacy_checkpoint
        && payload.as_ref() == checkpoint.state_payload.as_ref()
    {
        Ok(Some(record))
    } else {
        Ok(None)
    }
}

fn standing_runtime_checkpoint_with_prior_input_coverage(
    checkpoint: &RuntimeCheckpoint,
    previous_coverage: Option<&RuntimeCheckpointInputCoverageV1>,
    published_relation: Option<&PublishedRelationBindingV1>,
) -> Result<RuntimeCheckpoint, ApiError> {
    if checkpoint
        .causal_cut
        .as_ref()
        .is_some_and(|cut| cut.no_input.is_some())
    {
        return Ok(checkpoint.clone());
    }
    if checkpoint.input_coverage.is_some() || published_relation.is_none() {
        return Ok(checkpoint.clone());
    }
    let previous_coverage = previous_coverage.ok_or_else(|| {
        ApiError::bad_request("published relation output commit requires checkpoint input coverage")
    })?;
    let binding = published_relation.expect("checked above");
    if previous_coverage.view_generation != binding.producer_view_generation
        || previous_coverage.plan_hash != binding.producer_plan_hash
    {
        return Err(ApiError::bad_request(
            "published relation prior checkpoint generation or plan mismatch",
        ));
    }
    let mut coverage = previous_coverage.clone();
    for relation in &mut coverage.relations {
        for partition in &mut relation.partitions {
            if let Some(frontier) = checkpoint.input_frontiers.iter().find(|frontier| {
                frontier.relation_id == relation.relation_id
                    && frontier.relation_version == relation.relation_version
                    && frontier.stream_id == partition.stream_id
                    && frontier.partition_id == partition.partition_id
            }) {
                if frontier.committed_offset_exclusive < partition.processed_offset_exclusive {
                    return Err(ApiError::bad_request(
                        "published relation checkpoint input coverage regressed",
                    ));
                }
                partition.processed_offset_exclusive = frontier.committed_offset_exclusive;
            }
        }
    }
    let mut checkpoint = checkpoint.clone();
    checkpoint.input_coverage = Some(
        coverage
            .canonicalized()
            .map_err(|error| ApiError::bad_request(error.to_string()))?,
    );
    Ok(checkpoint)
}

fn standing_runtime_checkpoint_with_causal_cut(
    checkpoint: &RuntimeCheckpoint,
    direct_view_cursors: &[ResolvedCausalViewCursorV1],
    published_relation: Option<&PublishedRelationBindingV1>,
) -> Result<RuntimeCheckpoint, ApiError> {
    if checkpoint
        .causal_cut
        .as_ref()
        .is_some_and(|cut| cut.no_input.is_some())
    {
        if !direct_view_cursors.is_empty() {
            return Err(ApiError::bad_request(
                "no-input checkpoint cannot have view cursors",
            ));
        }
        return Ok(checkpoint.clone());
    }
    if published_relation.is_none() {
        return Ok(checkpoint.clone());
    }
    let coverage = checkpoint.input_coverage.as_ref().ok_or_else(|| {
        ApiError::bad_request("published relation output commit requires checkpoint input coverage")
    })?;
    if direct_view_cursors.iter().any(|resolved| {
        resolved.authoritative_head_checkpoint_key.is_empty()
            || !is_sha256_identity(&resolved.authoritative_head_manifest_hash)
    }) {
        return Err(ApiError::bad_request(
            "resolved view cursor is missing its authoritative head commitment",
        ));
    }
    let causal_cut = CausalCutV1::from_input_coverage(
        coverage,
        direct_view_cursors
            .iter()
            .map(|resolved| resolved.cursor.clone())
            .collect(),
    )
    .map_err(|error| ApiError::bad_request(error.to_string()))?;
    if checkpoint
        .causal_cut
        .as_ref()
        .is_some_and(|existing| existing != &causal_cut)
    {
        return Err(ApiError::bad_request(
            "published relation checkpoint causal cut mismatch",
        ));
    }
    let mut checkpoint = checkpoint.clone();
    checkpoint.causal_cut = Some(causal_cut);
    Ok(checkpoint)
}

pub(super) async fn resolve_authoritative_direct_view_inputs(
    state: &ApiState,
    tenant_id: &str,
    direct_view_inputs: &[StandingRuntimeDirectViewInputV1],
    proofs: &[ValidatedCursorProof],
) -> Result<Vec<ResolvedCausalViewCursorV1>, ApiError> {
    let mut resolved = Vec::with_capacity(direct_view_inputs.len());
    for input in direct_view_inputs {
        if let Some(proof) = proofs.iter().find(|proof| {
            proof.binding == input.published_relation
                && proof.resolved.cursor == input.cursor
                && proof.head.tenant_id == tenant_id
        }) {
            if let Some(meta) = &state.meta_store {
                let current = tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    meta.read_standing_runtime_checkpoint(
                        tenant_id,
                        &input.cursor.producer_program_id,
                        &input.cursor.producer_view_id,
                    ),
                )
                .await
                .map_err(|_| {
                    ApiError::service_unavailable(
                        "authoritative view cursor resolution deadline exceeded",
                    )
                })?
                .map_err(meta_error_to_api)?;
                if current.as_ref() == Some(&proof.head) {
                    resolved.push(proof.resolved.clone());
                    continue;
                }
            }
            // Refresh at the original validation level; a full proof must not
            // silently become a header-only proof when the head advances.
            let (_, refreshed, _) = read_authoritative_cursor_checkpoint_inner(
                state,
                tenant_id,
                &input.published_relation,
                &input.cursor,
                false,
                proof.metadata_only,
            )
            .await?;
            resolved.push(refreshed.resolved);
            continue;
        }
        let cursor = resolve_authoritative_view_cursor(
            state,
            tenant_id,
            &input.published_relation,
            &input.cursor,
        )
        .await?;
        resolved.push(cursor);
    }
    Ok(resolved)
}

#[derive(Clone, Debug)]
pub(super) struct ResolvedCausalViewCursorV1 {
    cursor: CausalViewCursorV1,
    authoritative_head_checkpoint_key: String,
    authoritative_head_manifest_hash: String,
}

/// Request-local authenticated cursor lineage proof. It does not certify
/// snapshot payload validation and is never installed in a cross-request cache.
#[derive(Clone)]
pub(super) struct ValidatedCursorProof {
    binding: PublishedRelationBindingV1,
    head: StandingRuntimeCheckpointPointer,
    resolved: ResolvedCausalViewCursorV1,
    metadata_only: bool,
}

pub(super) async fn resolve_authoritative_view_cursor(
    state: &ApiState,
    tenant_id: &str,
    binding: &PublishedRelationBindingV1,
    cursor: &CausalViewCursorV1,
) -> Result<ResolvedCausalViewCursorV1, ApiError> {
    let _timer = CursorPhaseTimer::new(
        &cursor.producer_view_id,
        cursor.output_epoch,
        "resolve_total",
    );
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        resolve_authoritative_view_cursor_within_budget(state, tenant_id, binding, cursor),
    )
    .await
    .map_err(|_| {
        ApiError::service_unavailable("authoritative view cursor resolution deadline exceeded")
    })?
}

async fn resolve_authoritative_view_cursor_within_budget(
    state: &ApiState,
    tenant_id: &str,
    binding: &PublishedRelationBindingV1,
    cursor: &CausalViewCursorV1,
) -> Result<ResolvedCausalViewCursorV1, ApiError> {
    read_authoritative_cursor_checkpoint(state, tenant_id, binding, cursor)
        .await
        .map(|(_, proof)| proof.resolved)
}

pub(super) async fn read_authoritative_cursor_checkpoint(
    state: &ApiState,
    tenant_id: &str,
    binding: &PublishedRelationBindingV1,
    cursor: &CausalViewCursorV1,
) -> Result<(StandingRuntimeCheckpointRecord, ValidatedCursorProof), ApiError> {
    read_authoritative_cursor_checkpoint_with_snapshot_pages(
        state, tenant_id, binding, cursor, false,
    )
    .await
    .map(|(record, proof, _)| (record, proof))
}

pub(super) struct ValidatedSnapshotPages {
    pub(super) schema: RelationSchema,
    pub(super) pages: Vec<DeltaBatch>,
}

pub(super) async fn read_authoritative_cursor_checkpoint_with_snapshot_pages(
    state: &ApiState,
    tenant_id: &str,
    binding: &PublishedRelationBindingV1,
    cursor: &CausalViewCursorV1,
    retain_pages: bool,
) -> Result<
    (
        StandingRuntimeCheckpointRecord,
        ValidatedCursorProof,
        Option<ValidatedSnapshotPages>,
    ),
    ApiError,
> {
    Box::pin(read_authoritative_cursor_checkpoint_inner(
        state,
        tenant_id,
        binding,
        cursor,
        retain_pages,
        false,
    ))
    .await
}

pub(super) async fn read_authoritative_cursor_checkpoint_header(
    state: &ApiState,
    tenant_id: &str,
    binding: &PublishedRelationBindingV1,
    cursor: &CausalViewCursorV1,
) -> Result<(StandingRuntimeCheckpointRecord, ValidatedCursorProof), ApiError> {
    let (record, proof, _) =
        read_authoritative_cursor_checkpoint_inner(state, tenant_id, binding, cursor, false, true)
            .await?;
    Ok((record, proof))
}

async fn read_authoritative_cursor_checkpoint_inner(
    state: &ApiState,
    tenant_id: &str,
    binding: &PublishedRelationBindingV1,
    cursor: &CausalViewCursorV1,
    retain_pages: bool,
    metadata_only: bool,
) -> Result<
    (
        StandingRuntimeCheckpointRecord,
        ValidatedCursorProof,
        Option<ValidatedSnapshotPages>,
    ),
    ApiError,
> {
    validate_published_relation_binding_v1(binding).map_err(ApiError::bad_request)?;
    cursor
        .validate()
        .map_err(|error| ApiError::bad_request(error.to_string()))?;
    if cursor.producer_tenant_id != tenant_id
        || cursor.producer_program_id != binding.producer_view_id
        || cursor.producer_view_id != binding.producer_view_id
        || cursor.producer_generation != binding.producer_view_generation
        || cursor.output_stream != binding.output_stream_id
    {
        return Err(ApiError::bad_request(format!(
            "view cursor binding mismatch on edge `{}`",
            cursor.input_edge
        )));
    }
    let producer_view_id = &cursor.producer_view_id;
    let producer_program_id = &cursor.producer_program_id;
    let mut pointer = match &state.meta_store {
        Some(meta_store) => meta_store
            .read_standing_runtime_checkpoint(tenant_id, producer_program_id, producer_view_id)
            .await
            .map_err(meta_error_to_api)?
            .ok_or_else(|| {
                ApiError::bad_request(format!(
                    "view cursor edge `{}` has no authoritative producer checkpoint",
                    cursor.input_edge
                ))
            })?,
        None => {
            eprintln!(
                "WARNING: No meta_store configured, falling back to S3 LIST scan for view cursor resolution \
                 (tenant={}, program={}, view={})",
                tenant_id, producer_program_id, producer_view_id
            );
            let prefix = ObjectPath::from(format!(
                "v1/standing-runtime-checkpoints/{}/{}/{}/epochs",
                tenant_id, producer_program_id, producer_view_id
            ));
            let mut stream = state.store.list(Some(&prefix));
            let mut latest_checkpoint: Option<(String, StandingRuntimeCheckpointKeyParts)> = None;
            while let Some(meta) = stream.try_next().await.map_err(ApiError::internal)? {
                let location = meta.location.to_string();
                if location.ends_with(".checkpoint.arrow") {
                    let (_, parts) = ObjectKey::parse_standing_runtime_checkpoint(location.clone())
                        .map_err(ApiError::bad_request)?;
                    latest_checkpoint = Some(match latest_checkpoint {
                        Some((current, current_parts))
                            if current_parts.logical_epoch > parts.logical_epoch =>
                        {
                            (current, current_parts)
                        }
                        Some((_current, current_parts))
                            if current_parts.logical_epoch == parts.logical_epoch =>
                        {
                            return Err(ApiError::bad_request(format!(
                                "multiple standing runtime checkpoints for `{}/{}/{}` epoch {}",
                                tenant_id,
                                producer_program_id,
                                producer_view_id,
                                parts.logical_epoch
                            )));
                        }
                        _ => (location, parts),
                    });
                }
            }
            let Some((latest_checkpoint_path, _)) = latest_checkpoint else {
                return Err(ApiError::bad_request(format!(
                    "view cursor edge `{}` has no producer checkpoint",
                    cursor.input_edge
                )));
            };
            let bytes = state
                .store
                .get(&ObjectPath::from(latest_checkpoint_path.clone()))
                .await
                .map_err(ApiError::internal)?
                .bytes()
                .await
                .map_err(ApiError::internal)?;
            let record = standing_runtime_checkpoint_record_from_slice(&bytes)
                .map_err(|source| ApiError::bad_request(source.to_string()))?;
            standing_runtime_checkpoint_pointer_from_record(&record)
        }
    };
    let authoritative_head_checkpoint_key = pointer.checkpoint_key.clone();
    let authoritative_head_manifest_hash = pointer.manifest_hash.clone();
    let validated_head = pointer.clone();

    #[cfg(not(test))]
    const MAX_LINEAGE_HOPS: usize = 4_096;
    #[cfg(test)]
    const MAX_LINEAGE_HOPS: usize = 8;
    const MAX_OUTPUT_REFS_PER_CHECKPOINT: usize = 64;
    let mut lineage_hops = 0usize;
    loop {
        lineage_hops += 1;
        if lineage_hops > MAX_LINEAGE_HOPS {
            return Err(ApiError::bad_request(format!(
                "view cursor edge `{}` exceeds the authoritative checkpoint lineage budget",
                cursor.input_edge
            )));
        }
        if pointer.output_manifest_refs.len() > MAX_OUTPUT_REFS_PER_CHECKPOINT {
            return Err(ApiError::bad_request(format!(
                "view cursor edge `{}` exceeds the authoritative checkpoint output-ref budget",
                cursor.input_edge
            )));
        }
        if pointer.logical_epoch < cursor.output_epoch {
            return Err(ApiError::bad_request(format!(
                "view cursor edge `{}` is ahead of the authoritative producer frontier",
                cursor.input_edge
            )));
        }
        let (record, validated_deltas, snapshot_pages) = if metadata_only {
            (
                read_standing_runtime_checkpoint_header_from_pointer_shared(
                    state,
                    tenant_id,
                    producer_program_id,
                    producer_view_id,
                    &pointer,
                )
                .await?,
                Vec::new(),
                None,
            )
        } else {
            let (record, validated_deltas, snapshot_pages) = Box::pin(
                read_standing_runtime_checkpoint_record_and_deltas_from_pointer_for_scope(
                    state,
                    tenant_id,
                    producer_program_id,
                    producer_view_id,
                    &pointer,
                    retain_pages && pointer.logical_epoch == cursor.output_epoch,
                ),
            )
            .await?;
            (Arc::new(record), validated_deltas, snapshot_pages)
        };
        if record.checkpoint.logical_epoch == cursor.output_epoch {
            if metadata_only {
                if record
                    .published_input_bootstrap
                    .as_ref()
                    .is_some_and(|progress| !progress.is_complete())
                    || producer_cursor_digest_from_header(&record, binding)? != cursor.commit_digest
                {
                    return Err(ApiError::bad_request(
                        "captured producer cursor header commitment mismatch",
                    ));
                }
            } else {
                validate_authoritative_view_cursor_commit_from_deltas(
                    binding,
                    cursor,
                    &record,
                    &validated_deltas,
                )?;
            }
            let resolved = ResolvedCausalViewCursorV1 {
                cursor: cursor.clone(),
                authoritative_head_checkpoint_key,
                authoritative_head_manifest_hash,
            };
            return Ok((
                Arc::unwrap_or_clone(record),
                ValidatedCursorProof {
                    binding: binding.clone(),
                    head: validated_head,
                    resolved,
                    metadata_only,
                },
                snapshot_pages,
            ));
        }
        let previous = record.previous_checkpoint.as_ref().cloned().ok_or_else(|| {
            ApiError::bad_request(format!(
                "view cursor edge `{}` references a producer epoch missing from the authoritative checkpoint lineage",
                cursor.input_edge
            ))
        })?;
        if previous.logical_epoch >= pointer.logical_epoch
            || previous.logical_epoch < cursor.output_epoch
        {
            return Err(ApiError::bad_request(format!(
                "view cursor edge `{}` has a non-contiguous authoritative checkpoint lineage",
                cursor.input_edge
            )));
        }
        pointer = previous;
    }
}

pub(super) async fn validate_authoritative_view_cursor_commit(
    state: &ApiState,
    binding: &PublishedRelationBindingV1,
    cursor: &CausalViewCursorV1,
    record: &StandingRuntimeCheckpointRecord,
) -> Result<(), ApiError> {
    let commit_refs = record
        .checkpoint
        .output_manifest_refs
        .iter()
        .filter(|output_ref| output_ref.starts_with(STANDING_RUNTIME_OUTPUT_COMMIT_REF_PREFIX))
        .collect::<Vec<_>>();
    if commit_refs.len() != 1 {
        return Err(ApiError::bad_request(format!(
            "view cursor edge `{}` requires exactly one authoritative producer commit",
            cursor.input_edge
        )));
    }
    let (_key, delta_record) =
        read_standing_runtime_output_delta_record(state, commit_refs[0], &binding.producer_view_id)
            .await?;
    validate_authoritative_view_cursor_commit_from_deltas(binding, cursor, record, &[delta_record])
}

fn validate_authoritative_view_cursor_commit_from_deltas(
    binding: &PublishedRelationBindingV1,
    cursor: &CausalViewCursorV1,
    record: &StandingRuntimeCheckpointRecord,
    deltas: &[StandingRuntimeOutputDeltaRecord],
) -> Result<(), ApiError> {
    let commit_refs = record
        .checkpoint
        .output_manifest_refs
        .iter()
        .filter(|reference| reference.starts_with(STANDING_RUNTIME_OUTPUT_COMMIT_REF_PREFIX))
        .count();
    let mut commits = deltas
        .iter()
        .filter(|delta| delta.producer_commit.is_some());
    let delta_record = commits
        .next()
        .ok_or_else(|| ApiError::bad_request("authoritative producer commit is missing"))?;
    if commit_refs != 1 || commits.next().is_some() {
        return Err(ApiError::bad_request(
            "authoritative producer commit is ambiguous",
        ));
    }
    let commit = delta_record.producer_commit.as_ref().ok_or_else(|| {
        ApiError::bad_request(format!(
            "view cursor edge `{}` points to a legacy output delta",
            cursor.input_edge
        ))
    })?;
    if record.checkpoint.logical_epoch != cursor.output_epoch
        || delta_record.logical_epoch != cursor.output_epoch
        || delta_record.schema_fingerprint != binding.relation.schema_fingerprint
        || commit.producer_view_generation != binding.producer_view_generation
        || commit.producer_view_generation != cursor.producer_generation
        || commit.producer_plan_hash != binding.producer_plan_hash
        || commit.output_stream_id != binding.output_stream_id
        || commit.output_stream_id != cursor.output_stream
        || commit.output_schema_hash != binding.output_schema_hash
        || commit.key_descriptor_hash != binding.key_descriptor_hash
        || commit.delta_codec_identity != binding.delta_codec_identity
        || commit.frontier_kind != binding.frontier_kind
        || commit.producer_commit_digest != cursor.commit_digest
    {
        return Err(ApiError::bad_request(format!(
            "view cursor edge `{}` does not match its authoritative producer commit",
            cursor.input_edge
        )));
    }
    Ok(())
}

async fn standing_runtime_checkpoint_with_authoritative_input_coverage(
    state: &ApiState,
    view_id: &str,
    checkpoint: &RuntimeCheckpoint,
    captured_source_cuts: Option<&[RelationIngestSourceIdentityCutV1]>,
    validated_publications: &[recovery::ValidatedRelationPublication],
    previous_record: Option<&StandingRuntimeCheckpointRecord>,
    demand_progress: Option<&demand_materialization::DemandCheckpoint>,
) -> Result<RuntimeCheckpoint, ApiError> {
    let Some(meta_store) = state.view_bootstrap_meta_store.as_ref() else {
        return Ok(checkpoint.clone());
    };
    let Some(control) = meta_store
        .read_view_bootstrap(
            &checkpoint.identity.tenant_id,
            &checkpoint.identity.program_id,
            view_id,
        )
        .await
        .map_err(meta_error_to_api)?
    else {
        return Ok(checkpoint.clone());
    };
    if control.bootstrap_cut.relations.is_empty() && control.view_inputs.is_empty() {
        let proof = velorix_runtime::materialized_view_runtime::verify_no_input_checkpoint(
            checkpoint,
            control.bootstrap_generation,
            &control.plan_hash,
        )
        .map_err(ApiError::bad_request)?;
        let mut checkpoint = checkpoint.clone();
        checkpoint.causal_cut = Some(CausalCutV1 {
            schema_version: velorix_core::standing_program::CAUSAL_CUT_SCHEMA_VERSION_V1,
            direct_source_catalog_epoch: 0,
            direct_source_frontiers: Vec::new(),
            direct_view_cursors: Vec::new(),
            no_input: Some(proof),
        });
        return Ok(checkpoint);
    }
    // Published-only consumers have no physical source cut to refresh. Their
    // progress is carried by the direct producer cursors. Recapturing the
    // global catalog epoch here changes an otherwise identical retry's causal
    // digest when unrelated ingest advances, conflicting with immutable output.
    if control.bootstrap_cut.relations.is_empty() {
        let coverage = RuntimeCheckpointInputCoverageV1 {
            schema_version: RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1,
            view_generation: control.bootstrap_generation,
            plan_hash: control.plan_hash,
            input_catalog_epoch: control.bootstrap_cut.input_catalog_epoch,
            relations: Vec::new(),
        }
        .canonicalized()
        .map_err(|error| ApiError::bad_request(error.to_string()))?;
        let mut checkpoint = checkpoint.clone();
        checkpoint.input_coverage = Some(coverage);
        return Ok(checkpoint);
    }
    let Some(relation_ingest) = state.relation_ingest_config.as_ref() else {
        return Err(ApiError::service_unavailable(
            "authoritative relation ingest configuration is unavailable",
        ));
    };
    let mut relations = Vec::new();
    for relation in &control.bootstrap_cut.relations {
        let mut partitions = Vec::new();
        let frontiers = checkpoint.input_frontiers.iter().filter(|frontier| {
            frontier.relation_id == relation.relation.relation_id
                && frontier.relation_version == relation.relation.relation_version
        });
        for frontier in frontiers {
            let captured = captured_source_cuts
                .and_then(|cuts| cuts.iter().find(|cut| cut.relation == relation.relation));
            if captured_source_cuts.is_some() && captured.is_none() {
                return Err(ApiError::bad_request(
                    "captured demand source cut is missing a bootstrapped relation",
                ));
            }
            let cut = if let Some(captured) = captured {
                captured.cut.clone()
            } else {
                meta_store
                    .capture_relation_ingest_source_cut(CaptureRelationIngestSourceCutRequest {
                        authority: RelationPartitionAuthorityKey {
                            namespace: relation_ingest.namespace.clone(),
                            relation_id: relation.relation.relation_id.clone(),
                            stream_id: frontier.stream_id.clone(),
                            partition_id: frontier.partition_id,
                        },
                        relation_version: relation.relation.relation_version.clone(),
                        schema_fingerprint: relation.relation.schema_fingerprint.clone(),
                    })
                    .await
                    .map_err(meta_error_to_api)?
            };
            if cut.schema_version != RELATION_INGEST_SOURCE_CUT_SCHEMA_VERSION_V1
                || cut.namespace != relation_ingest.namespace
                || cut.relation_id != relation.relation.relation_id
            {
                return Err(ApiError::service_unavailable(format!(
                    "authoritative relation source cut identity is invalid for `{}`",
                    relation.relation.relation_id
                )));
            }
            let Some(partition) = cut.partitions.iter().find(|partition| {
                partition.stream_id == frontier.stream_id
                    && partition.partition_id == frontier.partition_id
            }) else {
                return Err(ApiError::service_unavailable(format!(
                    "authoritative relation source cut is missing runtime frontier {}/{}/p={} for view `{view_id}`",
                    relation.relation.relation_id, frontier.stream_id, frontier.partition_id
                )));
            };
            if partition.committed_offset_exclusive < frontier.committed_offset_exclusive
                || (frontier.committed_offset_exclusive > partition.base_offset_inclusive
                    && partition.publications.is_empty())
            {
                return Err(ApiError::service_unavailable(format!(
                    "authoritative relation source cut does not cover runtime frontier {}/{}/p={} through offset {} for view `{view_id}`",
                    relation.relation.relation_id,
                    frontier.stream_id,
                    frontier.partition_id,
                    frontier.committed_offset_exclusive
                )));
            }
            let already_covered = previous_record
                .and_then(|record| record.checkpoint.input_coverage.as_ref())
                .and_then(|coverage| {
                    coverage.relations.iter().find(|covered| {
                        covered.relation_id == relation.relation.relation_id
                            && covered.relation_version == relation.relation.relation_version
                    })
                })
                .and_then(|covered| {
                    covered.partitions.iter().find(|partition| {
                        partition.stream_id == frontier.stream_id
                            && partition.partition_id == frontier.partition_id
                    })
                })
                .map_or(partition.base_offset_inclusive, |covered| {
                    covered.processed_offset_exclusive
                });
            for publication in &partition.publications {
                if publication.end_offset_exclusive > frontier.committed_offset_exclusive
                    || publication.end_offset_exclusive <= already_covered
                {
                    continue;
                }
                let proof_matches = validated_publications.iter().any(|proof| {
                    proof.matches(
                        &relation.relation,
                        &frontier.stream_id,
                        frontier.partition_id,
                        publication,
                    )
                });
                let has_persisted_proof = |progress: &demand_materialization::DemandCheckpoint| {
                    let artifact = demand_source::DemandSourceArtifact {
                        relation: relation.relation.clone(),
                        stream_id: frontier.stream_id.clone(),
                        partition_id: frontier.partition_id,
                        publication: publication.clone(),
                    };
                    demand_source::demand_source_artifact_key(&artifact)
                        .ok()
                        .and_then(|key| progress.artifacts.get(&key))
                        .is_some_and(|entry| {
                            entry.artifact_hash == publication.object_digest
                                && entry.applied.is_complete()
                                && entry.source_watermark.is_some()
                        })
                };
                let durable_demand_proof = demand_progress.is_some_and(has_persisted_proof)
                    || previous_record
                        .and_then(|record| record.demand_materialization.as_ref())
                        .is_some_and(has_persisted_proof);
                if !proof_matches && !durable_demand_proof {
                    super::recovery::validate_relation_publication_ref(
                        state,
                        &relation.relation.relation_id,
                        &relation.relation.relation_version,
                        &relation.relation.schema_fingerprint,
                        &frontier.stream_id,
                        frontier.partition_id,
                        publication,
                    )
                    .await?;
                }
            }
            partitions.push(RuntimeCheckpointPartitionCoverageV1 {
                stream_id: partition.stream_id.clone(),
                stream_generation: 1,
                partition_id: partition.partition_id,
                partition_generation: 1,
                covered_from_offset_inclusive: partition.base_offset_inclusive,
                processed_offset_exclusive: frontier.committed_offset_exclusive,
            });
        }
        relations.push(RuntimeCheckpointRelationCoverageV1 {
            relation_id: relation.relation.relation_id.clone(),
            relation_version: relation.relation.relation_version.clone(),
            relation_generation: relation.relation.relation_generation,
            schema_fingerprint: relation.relation.schema_fingerprint.clone(),
            partitions,
        });
    }
    let coverage = RuntimeCheckpointInputCoverageV1 {
        schema_version: RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1,
        view_generation: control.bootstrap_generation,
        plan_hash: control.plan_hash,
        input_catalog_epoch: control.bootstrap_cut.input_catalog_epoch,
        relations,
    }
    .canonicalized()
    .map_err(|error| ApiError::bad_request(error.to_string()))?;
    let mut checkpoint = checkpoint.clone();
    checkpoint.input_coverage = Some(coverage);
    Ok(checkpoint)
}

pub(super) fn standing_runtime_checkpoint_with_publication_output_refs(
    checkpoint: &RuntimeCheckpoint,
    output_manifest_key: Option<&ObjectKey>,
    output_delta_keys: &[&ObjectKey],
) -> RuntimeCheckpoint {
    let mut checkpoint = checkpoint.clone();
    checkpoint.output_manifest_refs.clear();
    if let Some(output_manifest_key) = output_manifest_key {
        checkpoint.output_manifest_refs.push(format!(
            "{STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX}{}",
            output_manifest_key.as_str()
        ));
    }
    checkpoint
        .output_manifest_refs
        .extend(output_delta_keys.iter().map(|output_delta_key| {
            format!(
                "{STANDING_RUNTIME_OUTPUT_DELTA_REF_PREFIX}{}",
                output_delta_key.as_str()
            )
        }));
    checkpoint
}

pub(super) fn standing_runtime_checkpoint_with_durable_publication_refs(
    checkpoint: &RuntimeCheckpoint,
    output_manifest_key: Option<&ObjectKey>,
    output_delta_publications: &[StandingRuntimeDeltaPublication],
    state_payload_key: &ObjectKey,
) -> RuntimeCheckpoint {
    let output_delta_keys = output_delta_publications
        .iter()
        .map(|publication| &publication.delta_key)
        .collect::<Vec<_>>();
    let mut checkpoint = standing_runtime_checkpoint_with_publication_output_refs(
        checkpoint,
        output_manifest_key,
        &output_delta_keys,
    );
    for (output_ref, publication) in checkpoint
        .output_manifest_refs
        .iter_mut()
        .filter(|output_ref| output_ref.starts_with(STANDING_RUNTIME_OUTPUT_DELTA_REF_PREFIX))
        .zip(output_delta_publications)
    {
        if publication.delta_record.producer_commit.is_some() {
            *output_ref = format!(
                "{STANDING_RUNTIME_OUTPUT_COMMIT_REF_PREFIX}{}",
                publication.delta_key.as_str()
            );
        }
    }
    checkpoint.state_root.object_key = state_payload_key.as_str().to_string();
    checkpoint.state_payload = None;
    checkpoint
}

pub(super) fn standing_runtime_state_payload_record_for_checkpoint(
    checkpoint: &RuntimeCheckpoint,
    view_id: &str,
) -> Result<(ObjectKey, StandingRuntimeStatePayloadRecord), ApiError> {
    let Some(payload) = checkpoint.state_payload.clone() else {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint for view `{view_id}` is missing state payload"
        )));
    };
    if payload.codec_identity != checkpoint.checkpoint_codec_identity {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint state payload codec mismatch for view `{view_id}`"
        )));
    }
    let actual_state_hash = stable_bytes_hash(payload.payload.as_bytes());
    if actual_state_hash != checkpoint.state_root.content_hash {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint state payload hash mismatch for view `{view_id}`"
        )));
    }
    let key = ObjectKey::standing_runtime_state_payload(
        &checkpoint.identity.tenant_id,
        &checkpoint.identity.program_id,
        view_id,
        checkpoint.logical_epoch,
        &checkpoint.state_root.content_hash,
    )
    .map_err(ApiError::bad_request)?;
    let record = StandingRuntimeStatePayloadRecord {
        schema_version: 1,
        record_kind: "standing_runtime_state_payload_v1".to_string(),
        tenant_id: checkpoint.identity.tenant_id.clone(),
        program_id: checkpoint.identity.program_id.clone(),
        view_id: view_id.to_string(),
        logical_epoch: checkpoint.logical_epoch,
        checkpoint_codec_identity: checkpoint.checkpoint_codec_identity.clone(),
        state_content_hash: checkpoint.state_root.content_hash.clone(),
        source_kind: "standing_runtime_checkpoint_state_payload".to_string(),
        payload,
    };
    validate_standing_runtime_state_payload_record(&key, &record)?;
    Ok((key, record))
}

pub(super) async fn persist_standing_runtime_state_payload(
    state: &ApiState,
    state_payload_key: &ObjectKey,
    record: &StandingRuntimeStatePayloadRecord,
) -> Result<usize, ApiError> {
    validate_standing_runtime_state_payload_record(state_payload_key, record)?;
    if record.payload.payload.len() > state.max_standing_runtime_state_payload_bytes {
        return Err(ApiError::payload_too_large(
            "checkpoint exceeds configured total state byte limit",
        ));
    }
    let encoding_record = record.clone();
    let bytes = tokio::task::spawn_blocking(move || checkpoint_arrow::encode(&encoding_record))
        .await
        .map_err(ApiError::internal)??;
    if checkpoint_fragments::persist_encoded_fragments(state, state_payload_key, record, &bytes)
        .await?
    {
        return Ok(checkpoint_fragments::durable_state_object_count(
            bytes.len(),
            state.max_standing_runtime_state_fragment_bytes,
        ));
    }
    let path = ObjectPath::from(state_payload_key.as_str());
    let result = state
        .store
        .put_opts(
            &path,
            bytes::Bytes::from(bytes.clone()).into(),
            PutMode::Create.into(),
        )
        .await;
    match result {
        Ok(_) => {
            if let Some(cache) = state.materialized_read_cache.as_ref() {
                if let Ok(key) = checkpoint_read_cache_key(state, &path) {
                    cache.insert_validated(key, bytes::Bytes::from(bytes)).await;
                }
            }
            Ok(1)
        }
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
                Ok(1)
            } else {
                Err(ApiError::conflict(format!(
                    "standing runtime state payload conflict at {}",
                    state_payload_key.as_str()
                )))
            }
        }
        Err(error) => Err(ApiError::internal(error)),
    }
}

#[cfg(test)]
pub(super) fn standing_runtime_output_manifest_record_for_checkpoint(
    checkpoint: &RuntimeCheckpoint,
    view_id: &str,
    checkpoint_key: &ObjectKey,
) -> Result<Option<StandingRuntimeOutputPublication>, ApiError> {
    standing_runtime_output_manifest_record_for_checkpoint_with_limits(
        checkpoint,
        view_id,
        checkpoint_key,
        velorix_runtime::materialized_view_runtime::RuntimeResourceLimits::default(),
        false,
    )
}

pub(super) fn standing_runtime_output_manifest_record_for_checkpoint_with_limits(
    checkpoint: &RuntimeCheckpoint,
    view_id: &str,
    checkpoint_key: &ObjectKey,
    limits: velorix_runtime::materialized_view_runtime::RuntimeResourceLimits,
    allow_generic_native: bool,
) -> Result<Option<StandingRuntimeOutputPublication>, ApiError> {
    standing_runtime_output_manifest_record_inner(
        checkpoint,
        view_id,
        checkpoint_key,
        limits,
        allow_generic_native,
        None,
    )
}

// This entry point is exclusively for persist_standing_runtime_checkpoint's
// freshly produced runtime checkpoint; query/bootstrap use the full-restore path.
#[cfg(test)]
fn standing_runtime_output_manifest_record_for_new_runtime_checkpoint(
    checkpoint: &RuntimeCheckpoint,
    view_id: &str,
    checkpoint_key: &ObjectKey,
    limits: velorix_runtime::materialized_view_runtime::RuntimeResourceLimits,
    allow_generic_native: bool,
) -> Result<Option<StandingRuntimeOutputPublication>, ApiError> {
    let is_native_dag = checkpoint
        .state_payload
        .as_ref()
        .and_then(|payload| {
            payload
                .payload
                .field::<String>("runtime_kind")
                .ok()
                .flatten()
        })
        .is_some_and(|kind| matches!(kind.as_str(), "native_dag_v1" | "temporal_join_v1"));
    let output = if is_native_dag {
        Some(velorix_runtime::materialized_view_runtime::native_dag_checkpoint_publication_output_with_limits(checkpoint, limits).map_err(|error| ApiError::internal(error.to_string()))?)
    } else {
        None
    };
    standing_runtime_output_manifest_record_inner(
        checkpoint,
        view_id,
        checkpoint_key,
        limits,
        allow_generic_native,
        output,
    )
}

fn standing_runtime_output_manifest_record_inner(
    checkpoint: &RuntimeCheckpoint,
    view_id: &str,
    checkpoint_key: &ObjectKey,
    limits: velorix_runtime::materialized_view_runtime::RuntimeResourceLimits,
    allow_generic_native: bool,
    trusted_output: Option<DeltaBatch>,
) -> Result<Option<StandingRuntimeOutputPublication>, ApiError> {
    let bag_output = match trusted_output {
        Some(output) => Some(output),
        None => {
            velorix_runtime::materialized_view_runtime::bag_checkpoint_published_output_with_limits(
                checkpoint, limits,
            )
            .map_err(|error| ApiError::internal(error.to_string()))?
        }
    };
    let has_bag_output = bag_output.is_some();
    if let Some(output) = bag_output {
        if !materialized_output_pages::fits_bag_page_index(&output)? {
            return Ok(None);
        }
        // The existing native families can select their pages from the
        // checkpoint record; the generic families require the authoritative
        // pointer reader. Without it they keep the legacy JSON publication.
        let generic = materialized_output_pages::generic_checkpoint_family(checkpoint);
        if allow_generic_native || !generic {
            match materialized_output_pages::publication(
                checkpoint,
                view_id,
                checkpoint_key,
                output,
            ) {
                Ok(publication) => return Ok(Some(publication)),
                // A generic family that cannot become a canonical bag page keeps
                // the legacy JSON publication instead of failing the commit.
                Err(_) if generic => {}
                Err(error) => return Err(error),
            }
        }
    }
    if !has_bag_output && materialized_output_pages::supports_checkpoint(checkpoint) {
        return materialized_output_pages::checkpoint_publication(
            checkpoint,
            view_id,
            checkpoint_key,
        );
    }
    let Some(published_output) =
        standing_runtime_checkpoint_published_output_with_limits(checkpoint, limits)
    else {
        return Ok(None);
    };
    standing_runtime_output_publication(checkpoint, view_id, checkpoint_key, published_output)
        .map(Some)
}

pub(super) fn standing_runtime_output_publication(
    checkpoint: &RuntimeCheckpoint,
    view_id: &str,
    checkpoint_key: &ObjectKey,
    mut published_output: Value,
) -> Result<StandingRuntimeOutputPublication, ApiError> {
    // ArrowState canonicalizes map entries. Hash and persist the same
    // canonical Value so its decoded logical hash remains stable across IPC.
    published_output.sort_all_objects();
    let output_row_count = standing_runtime_published_output_row_count(&published_output)?;
    let output_bytes = serde_json::to_vec(&published_output)
        .map_err(|source| ApiError::internal(source.to_string()))?;
    let output_content_hash = stable_bytes_hash(&output_bytes);
    let output_page_key = ObjectKey::standing_runtime_output_page(
        &checkpoint.identity.tenant_id,
        &checkpoint.identity.program_id,
        view_id,
        checkpoint.logical_epoch,
        0,
        &output_content_hash,
    )
    .map_err(ApiError::bad_request)?;
    let page_ref = StandingRuntimeOutputPageRef {
        page_index: 0,
        page_key: output_page_key.as_str().to_string(),
        page_content_hash: output_content_hash.clone(),
        row_count: output_row_count,
        output_encoding: materialized_output_pages::GENERIC_ARROW_CODEC.to_string(),
        source_logical_epoch: None,
        source_checkpoint_content_hash: None,
    };
    let page_record = StandingRuntimeOutputPageRecord {
        schema_version: 1,
        record_kind: "standing_runtime_output_page_v1".to_string(),
        tenant_id: checkpoint.identity.tenant_id.clone(),
        program_id: checkpoint.identity.program_id.clone(),
        view_id: view_id.to_string(),
        logical_epoch: checkpoint.logical_epoch,
        output_content_hash: output_content_hash.clone(),
        page_index: 0,
        page_content_hash: output_content_hash.clone(),
        row_count: output_row_count,
        output_encoding: materialized_output_pages::GENERIC_ARROW_CODEC.to_string(),
        source_kind: "standing_runtime_checkpoint_published_output".to_string(),
        published_output: published_output.clone(),
    };
    let output_manifest_key = ObjectKey::standing_runtime_output_manifest(
        &checkpoint.identity.tenant_id,
        &checkpoint.identity.program_id,
        view_id,
        checkpoint.logical_epoch,
        &output_content_hash,
    )
    .map_err(ApiError::bad_request)?;
    let record = StandingRuntimeOutputManifestRecord {
        schema_version: 1,
        record_kind: "standing_runtime_output_manifest_v1".to_string(),
        tenant_id: checkpoint.identity.tenant_id.clone(),
        program_id: checkpoint.identity.program_id.clone(),
        view_id: view_id.to_string(),
        checkpoint_key: checkpoint_key.as_str().to_string(),
        logical_epoch: checkpoint.logical_epoch,
        checkpoint_content_hash: checkpoint.state_root.content_hash.clone(),
        output_content_hash,
        output_encoding: materialized_output_pages::GENERIC_ARROW_CODEC.to_string(),
        output_row_count,
        source_kind: "standing_runtime_checkpoint_published_output".to_string(),
        pages: vec![page_ref],
        published_output,
    };
    // Both immutable bodies contain this exact snapshot; reuse its checked
    // cardinality and byte hash instead of decoding it again for each wrapper.
    validate_standing_runtime_output_page_record_with_summary(
        &output_page_key,
        &page_record,
        &record.output_content_hash,
        output_row_count,
    )?;
    validate_standing_runtime_output_manifest_record_with_summary(
        &output_manifest_key,
        &record,
        &record.output_content_hash,
        output_row_count,
    )?;
    Ok(StandingRuntimeOutputPublication {
        manifest_key: output_manifest_key,
        manifest_record: record,
        page_records: vec![(output_page_key, page_record)],
    })
}

pub(super) async fn persist_standing_runtime_output_page(
    state: &ApiState,
    output_page_key: &ObjectKey,
    record: &StandingRuntimeOutputPageRecord,
) -> Result<(), ApiError> {
    let record = record.clone();
    let bytes =
        tokio::task::spawn_blocking(move || materialized_output_pages::encode_page(&record))
            .await
            .map_err(ApiError::internal)??;
    persist_standing_runtime_output_page_bytes(state, output_page_key, bytes).await
}

pub(super) async fn persist_standing_runtime_output_page_bytes(
    state: &ApiState,
    output_page_key: &ObjectKey,
    bytes: Vec<u8>,
) -> Result<(), ApiError> {
    let path = ObjectPath::from(output_page_key.as_str());
    let result = state
        .store
        .put_opts(
            &path,
            bytes::Bytes::from(bytes.clone()).into(),
            PutMode::Create.into(),
        )
        .await;
    match result {
        Ok(_) => {
            if let Some(cache) = state.materialized_read_cache.as_ref() {
                if let Ok(key) = checkpoint_read_cache_key(state, &path) {
                    cache.insert_validated(key, bytes::Bytes::from(bytes)).await;
                }
            }
            Ok(())
        }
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
                if let Some(cache) = state.materialized_read_cache.as_ref() {
                    if let Ok(key) = checkpoint_read_cache_key(state, &path) {
                        cache.insert_validated(key, bytes::Bytes::from(bytes)).await;
                    }
                }
                Ok(())
            } else {
                Err(ApiError::conflict(format!(
                    "standing runtime output page conflict at {}",
                    output_page_key.as_str()
                )))
            }
        }
        Err(error) => Err(ApiError::internal(error)),
    }
}

#[cfg(test)]
pub(super) async fn put_standing_runtime_output_page(
    state: &ApiState,
    output_page_key: &ObjectKey,
    record: &StandingRuntimeOutputPageRecord,
) -> Result<(), ApiError> {
    validate_standing_runtime_output_page_record(output_page_key, record)?;
    let bytes = materialized_output_pages::encode_page(record)?;
    state
        .store
        .put(
            &ObjectPath::from(output_page_key.as_str()),
            bytes::Bytes::from(bytes).into(),
        )
        .await
        .map_err(ApiError::internal)?;
    Ok(())
}

pub(super) async fn persist_standing_runtime_output_manifest(
    state: &ApiState,
    output_manifest_key: &ObjectKey,
    record: &StandingRuntimeOutputManifestRecord,
) -> Result<(), ApiError> {
    let record = record.clone();
    let bytes = tokio::task::spawn_blocking(move || serde_json::to_vec(&record))
        .await
        .map_err(ApiError::internal)?
        .map_err(ApiError::internal)?;
    persist_standing_runtime_output_manifest_bytes(state, output_manifest_key, bytes).await
}

pub(super) async fn persist_standing_runtime_output_manifest_bytes(
    state: &ApiState,
    output_manifest_key: &ObjectKey,
    bytes: Vec<u8>,
) -> Result<(), ApiError> {
    let path = ObjectPath::from(output_manifest_key.as_str());
    let result = state
        .store
        .put_opts(
            &path,
            bytes::Bytes::from(bytes.clone()).into(),
            PutMode::Create.into(),
        )
        .await;
    match result {
        Ok(_) => {
            if let Some(cache) = state.materialized_read_cache.as_ref() {
                let raw_bytes = bytes::Bytes::from(bytes);
                if let Ok((_, parts)) =
                    ObjectKey::parse_standing_runtime_output_manifest(output_manifest_key.as_str())
                {
                    let key = materialized_read_cache::MaterializedReadCacheKey {
                        store_id: state.materialized_read_cache_store_id().into(),
                        namespace: state.materialized_read_cache_namespace().into(),
                        tenant_id: parts.tenant_id,
                        program_id: parts.program_id,
                        output_id: parts.view_id,
                        object_path: output_manifest_key.as_str().into(),
                        content_hash: parts.output_content_hash.clone(),
                        codec: "standing-runtime-output-manifest-json".into(),
                        root_hash: parts.output_content_hash,
                        checkpoint_epoch: parts.logical_epoch,
                    };
                    cache.insert_validated(key, raw_bytes.clone()).await;
                }
                if let Ok(key) = checkpoint_read_cache_key(state, &path) {
                    cache.insert_validated(key, raw_bytes).await;
                }
            }
            Ok(())
        }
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
                    "standing runtime output manifest conflict at {}",
                    output_manifest_key.as_str()
                )))
            }
        }
        Err(error) => Err(ApiError::internal(error)),
    }
}

#[cfg(test)]
pub(super) async fn put_standing_runtime_output_manifest(
    state: &ApiState,
    output_manifest_key: &ObjectKey,
    record: &StandingRuntimeOutputManifestRecord,
) -> Result<(), ApiError> {
    validate_standing_runtime_output_manifest_record(output_manifest_key, record)?;
    let bytes =
        serde_json::to_vec(record).map_err(|source| ApiError::internal(source.to_string()))?;
    state
        .store
        .put(
            &ObjectPath::from(output_manifest_key.as_str()),
            bytes::Bytes::from(bytes).into(),
        )
        .await
        .map_err(ApiError::internal)?;
    Ok(())
}

#[cfg(test)]
pub(super) fn standing_runtime_output_delta_records_for_checkpoint(
    checkpoint: &RuntimeCheckpoint,
    view_id: &str,
    output_deltas: &[ViewOutputDelta],
) -> Result<Vec<StandingRuntimeDeltaPublication>, ApiError> {
    let checkpoint_key = ObjectKey::standing_runtime_checkpoint(
        &checkpoint.identity.tenant_id,
        &checkpoint.identity.program_id,
        view_id,
        checkpoint.logical_epoch,
        &checkpoint.state_root.content_hash,
    )
    .map_err(ApiError::bad_request)?;
    standing_runtime_output_delta_records_for_checkpoint_with_binding(
        checkpoint,
        view_id,
        output_deltas,
        &checkpoint_key,
        None,
    )
}

#[cfg(test)]
pub(super) fn standing_runtime_output_delta_records_for_checkpoint_with_binding(
    checkpoint: &RuntimeCheckpoint,
    view_id: &str,
    output_deltas: &[ViewOutputDelta],
    checkpoint_key: &ObjectKey,
    published_relation: Option<&PublishedRelationBindingV1>,
) -> Result<Vec<StandingRuntimeDeltaPublication>, ApiError> {
    standing_runtime_output_delta_records_for_checkpoint_with_binding_and_watermarks(
        checkpoint,
        view_id,
        output_deltas,
        checkpoint_key,
        published_relation,
        &[],
    )
}

pub(super) fn standing_runtime_output_delta_records_for_checkpoint_with_binding_and_watermarks(
    checkpoint: &RuntimeCheckpoint,
    view_id: &str,
    output_deltas: &[ViewOutputDelta],
    checkpoint_key: &ObjectKey,
    published_relation: Option<&PublishedRelationBindingV1>,
    output_event_time_watermarks: &[velorix_core::standing_program::InputEventTimeWatermark],
) -> Result<Vec<StandingRuntimeDeltaPublication>, ApiError> {
    if published_relation.is_some() && output_deltas.len() != 1 {
        return Err(ApiError::bad_request(format!(
            "published relation `{view_id}` requires exactly one output commit per logical epoch, including empty deltas"
        )));
    }
    let mut publications = Vec::new();
    for output_delta in output_deltas {
        if output_delta.view_id != view_id {
            return Err(ApiError::bad_request(format!(
                "standing runtime output delta identity does not match view `{view_id}`"
            )));
        }
        let consolidated_delta =
            DeltaBatch::from_records(output_delta.delta.net_rows().map_err(|_| {
                ApiError::bad_request("standing runtime output delta is malformed")
            })?);
        let mut output_delta_value = serde_json::to_value(&consolidated_delta)
            .map_err(|source| ApiError::internal(source.to_string()))?;
        // Logical output commitments must survive a map-order change on restore.
        output_delta_value.sort_all_objects();
        let delta_bytes = serde_json::to_vec(&output_delta_value)
            .map_err(|source| ApiError::internal(source.to_string()))?;
        let delta_content_hash = stable_bytes_hash(&delta_bytes);
        let delta_key = ObjectKey::standing_runtime_output_delta(
            &checkpoint.identity.tenant_id,
            &checkpoint.identity.program_id,
            view_id,
            checkpoint.logical_epoch,
            &delta_content_hash,
        )
        .map_err(ApiError::bad_request)?;
        let delta_row_count = consolidated_delta
            .net_rows()
            .map_err(|_| ApiError::bad_request("standing runtime output delta is malformed"))?
            .len();
        let output_event_time_watermarks = output_event_time_watermarks.to_vec();
        let producer_commit = published_relation
            .map(|binding| {
                standing_runtime_producer_commit_v1(
                    checkpoint,
                    checkpoint_key,
                    output_delta,
                    binding,
                    &delta_content_hash,
                    &output_event_time_watermarks,
                )
            })
            .transpose()?;
        let delta_record = StandingRuntimeOutputDeltaRecord {
            schema_version: if producer_commit.is_some() { 2 } else { 1 },
            record_kind: if producer_commit.is_some() {
                "standing_runtime_output_commit_v1".to_string()
            } else {
                "standing_runtime_output_delta_v1".to_string()
            },
            tenant_id: checkpoint.identity.tenant_id.clone(),
            program_id: checkpoint.identity.program_id.clone(),
            view_id: view_id.to_string(),
            logical_epoch: checkpoint.logical_epoch,
            schema_fingerprint: output_delta.schema_fingerprint.clone(),
            delta_content_hash,
            delta_encoding: "velorix-arrow-ipc-zstd3-v1".to_string(),
            delta_row_count,
            source_kind: if producer_commit.is_some() {
                "standing_runtime_epoch_output_commit".to_string()
            } else {
                "standing_runtime_epoch_output_delta".to_string()
            },
            output_delta: output_delta_value,
            producer_commit,
            output_event_time_watermarks,
        };
        if let Some(commit) = &delta_record.producer_commit {
            validate_standing_runtime_producer_commit_v1(&delta_record, commit)?;
        }
        publications.push(StandingRuntimeDeltaPublication {
            delta_key,
            delta_record,
            consolidated_delta: Arc::new(consolidated_delta),
        });
    }
    Ok(publications)
}

#[derive(Serialize)]
struct StandingRuntimeProducerCommitDigestInputV1<'a> {
    schema_version: u32,
    tenant_id: &'a str,
    program_id: &'a str,
    view_id: &'a str,
    logical_epoch: u64,
    producer_view_generation: u64,
    producer_plan_hash: &'a str,
    output_stream_id: &'a str,
    output_schema_hash: &'a str,
    key_descriptor_hash: &'a str,
    delta_codec_identity: &'a str,
    frontier_kind: &'a str,
    schema_fingerprint: &'a str,
    delta_content_hash: &'a str,
    checkpoint_key: &'a str,
    checkpoint_content_hash: &'a str,
    causal_cut_digest: &'a str,
    #[serde(skip_serializing_if = "slice_is_empty")]
    output_event_time_watermarks: &'a [velorix_core::standing_program::InputEventTimeWatermark],
}

fn slice_is_empty<T>(slice: &&[T]) -> bool {
    slice.is_empty()
}

/// Sound output watermark derivation for published producer views (P0-1 / P0-2):
/// - Subtracts `effective_holdback_ns = correction_horizon_ns + lateness_allowance_ns`
///   BEFORE deriving the output event-time watermark so late retractions never
///   cross behind a downstream stage's advertised watermark.
/// - For `window_start` of `TUMBLE`/`HOP(size, slide)` (including `size % slide != 0`
///   and negative pre-1970 timestamps), uses checked `i128` Euclidean bucketing:
///   `((f_safe - size).div_euclid(slide) + 1) * slide`.
/// - For `SESSION(gap)`, forbids binding `event_time_column_id` to `window_start`
///   and emits `f_safe - gap` on `window_end`.
/// - Guarantees `max_observed_event_time_ns >= watermark_ns` so downstream
///   `NativeDag` restore validation never fails on watermark-only advances.
fn derive_producer_output_watermarks_for_checkpoint(
    checkpoint: &RuntimeCheckpoint,
    plan: Option<&velorix_core::view_plan::VelorixLogicalViewPlanV1>,
    binding: Option<&PublishedRelationBindingV1>,
    output_deltas: &[ViewOutputDelta],
    previous_record: Option<&StandingRuntimeCheckpointRecord>,
) -> Vec<velorix_core::standing_program::InputEventTimeWatermark> {
    use velorix_core::view_plan::{
        generic_dag::GenericDagNodeKindV1, LateRowPolicy, VelorixLogicalViewExecutionV1,
    };
    let (Some(plan), Some(binding)) = (plan, binding) else {
        return Vec::new();
    };
    let Some(event_col) = binding.event_time_column_id.as_deref() else {
        return Vec::new();
    };
    let (correction_horizon_ns, lateness_allowance_ns) = match &plan.execution {
        VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: win } => {
            match win.late_row_policy {
                Some(LateRowPolicy::CorrectWithinHorizon { horizon_ns }) => (Some(horizon_ns), 0),
                Some(LateRowPolicy::AdmitWithinAllowance { allowance_ns }) => (None, allowance_ns),
                Some(LateRowPolicy::Reject | LateRowPolicy::DropWithEvidence) | None => (None, 0),
            }
        }
        VelorixLogicalViewExecutionV1::NativeDag { plan: dag, .. } => dag
            .nodes
            .iter()
            .rev()
            .find_map(|node| match &node.kind {
                GenericDagNodeKindV1::WatermarkGate {
                    correction_horizon_ns,
                    lateness_allowance_ns,
                    ..
                } => Some((*correction_horizon_ns, *lateness_allowance_ns)),
                _ => None,
            })
            .unwrap_or((None, 0)),
        VelorixLogicalViewExecutionV1::TemporalJoin { plan } => (plan.correction_horizon_ns, 0),
        _ => (None, 0),
    };
    let col_idx = binding
        .relation
        .columns
        .iter()
        .position(|col| col.name == event_col);
    let pk_pos = binding
        .relation
        .primary_key
        .iter()
        .position(|pk| pk == event_col);
    let pk_len = binding.relation.primary_key.len();
    let observed_batch_max_event_time_ns = output_deltas
        .iter()
        .flat_map(|out| out.delta.records())
        .filter(|rec| rec.weight > 0)
        .filter_map(|rec| {
            let from_key = pk_pos.and_then(|pos| match rec.key.as_json() {
                Value::Object(map) => map.get(event_col).and_then(Value::as_i64),
                Value::Array(items) if items.len() == pk_len => {
                    items.get(pos).and_then(Value::as_i64)
                }
                v if pk_len == 1 => v.as_i64(),
                _ => None,
            });
            from_key.or_else(|| match rec.value.as_json() {
                Value::Array(arr) => col_idx.and_then(|idx| arr.get(idx)).and_then(Value::as_i64),
                Value::Object(map) => map.get(event_col).and_then(Value::as_i64),
                _ => None,
            })
        })
        .max();
    let previous_max_observed_ns = previous_record
        .filter(|prev| prev.checkpoint.logical_epoch < checkpoint.logical_epoch)
        .and_then(|prev| {
            prev.output_event_time_watermarks
                .iter()
                .find(|w| w.stream_id == binding.output_stream_id && w.partition_id == 0)
                .map(|w| w.max_observed_event_time_ns)
        });
    derive_published_output_watermarks(
        checkpoint,
        plan,
        binding,
        observed_batch_max_event_time_ns,
        previous_max_observed_ns,
        correction_horizon_ns,
        lateness_allowance_ns,
    )
    .unwrap_or_default()
}

pub(super) fn derive_published_output_watermarks(
    checkpoint: &RuntimeCheckpoint,
    plan: &velorix_core::view_plan::VelorixLogicalViewPlanV1,
    binding: &PublishedRelationBindingV1,
    observed_batch_max_event_time_ns: Option<i64>,
    previous_max_observed_ns: Option<i64>,
    correction_horizon_ns: Option<i64>,
    lateness_allowance_ns: i64,
) -> Option<Vec<velorix_core::standing_program::InputEventTimeWatermark>> {
    use velorix_core::view_plan::{
        generic_dag::GenericDagNodeKindV1, SupportedEventTimeWindowKind,
        VelorixLogicalViewExecutionV1,
    };
    let event_col = binding.event_time_column_id.as_deref()?;
    let min_input_wm = match &plan.execution {
        VelorixLogicalViewExecutionV1::NativeDag { plan: dag, .. } => {
            let sources = dag.nodes.iter().rev().find_map(|node| match &node.kind {
                GenericDagNodeKindV1::WatermarkGate {
                    watermark_sources, ..
                } => Some(watermark_sources.as_slice()),
                _ => None,
            });
            if let Some(sources) = sources {
                let mut overall_min: Option<i64> = None;
                for src in sources {
                    let src_min = checkpoint
                        .input_event_time_frontiers
                        .iter()
                        .filter(|f| &f.relation_id == src)
                        .map(|f| f.watermark_ns)
                        .min()?;
                    overall_min = Some(match overall_min {
                        Some(prev) => prev.min(src_min),
                        None => src_min,
                    });
                }
                overall_min?
            } else {
                checkpoint
                    .input_event_time_frontiers
                    .iter()
                    .map(|f| f.watermark_ns)
                    .min()?
            }
        }
        VelorixLogicalViewExecutionV1::TemporalJoin { plan } => checkpoint
            .input_event_time_frontiers
            .iter()
            .filter(|f| f.relation_id == plan.left_input_relation_id)
            .map(|f| f.watermark_ns)
            .min()?,
        _ => checkpoint
            .input_event_time_frontiers
            .iter()
            .map(|f| f.watermark_ns)
            .min()?,
    };
    let effective_holdback_ns = correction_horizon_ns
        .unwrap_or(0)
        .max(0)
        .saturating_add(lateness_allowance_ns.max(0));
    let f_safe = min_input_wm.saturating_sub(effective_holdback_ns);
    let w_out = match &plan.execution {
        VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: win } => {
            let is_end = event_col == win.window_end_output_column_id;
            let is_start = event_col == win.window_start_output_column_id;
            match win.window_kind {
                SupportedEventTimeWindowKind::Session => {
                    if is_start {
                        // P0-1: SESSION window_start cannot be soundly bounded by watermark.
                        return None;
                    }
                    if is_end {
                        let gap = win.session_gap_ns.unwrap_or(win.window_size_ns);
                        f_safe.checked_sub(gap)?
                    } else {
                        return None;
                    }
                }
                SupportedEventTimeWindowKind::Tumbling
                | SupportedEventTimeWindowKind::Hopping
                | SupportedEventTimeWindowKind::Cumulate => {
                    if is_end {
                        f_safe
                    } else if is_start {
                        let size = i128::from(win.window_size_ns);
                        let slide = i128::from(win.hop_slide_ns.unwrap_or(win.window_size_ns));
                        if size <= 0 || slide <= 0 {
                            return None;
                        }
                        let f_i = i128::from(f_safe);
                        let start = f_i
                            .checked_sub(size)?
                            .div_euclid(slide)
                            .checked_add(1)?
                            .checked_mul(slide)?;
                        i64::try_from(start).ok()?
                    } else {
                        return None;
                    }
                }
            }
        }
        _ => f_safe,
    };
    let max_obs = previous_max_observed_ns
        .into_iter()
        .chain(observed_batch_max_event_time_ns)
        .chain(std::iter::once(w_out))
        .max()
        .unwrap_or(w_out);
    Some(vec![
        velorix_core::standing_program::InputEventTimeWatermark {
            stream_id: binding.output_stream_id.clone(),
            partition_id: 0,
            event_time_column_id: event_col.to_string(),
            max_observed_event_time_ns: max_obs,
            watermark_ns: w_out,
        },
    ])
}

pub(super) fn producer_checkpoint_lineage<'a>(
    checkpoint: &'a RuntimeCheckpoint,
    binding: &PublishedRelationBindingV1,
) -> Result<(u64, &'a str), ApiError> {
    let proof = checkpoint
        .causal_cut
        .as_ref()
        .and_then(|cut| cut.no_input.as_ref());
    match (&checkpoint.input_coverage, proof) {
        (Some(coverage), None) => Ok((coverage.view_generation, &coverage.plan_hash)),
        (None, Some(proof)) => {
            checkpoint
                .validate_identity(&checkpoint.identity)
                .map_err(ApiError::bad_request)?;
            let output = serde_json::to_vec(&[&binding.relation]).map_err(ApiError::internal)?;
            if proof.view_id != binding.producer_view_id
                || proof.output_schema_hash != stable_bytes_hash(&output)
            {
                return Err(ApiError::bad_request(
                    "no-input producer output binding mismatch",
                ));
            }
            Ok((proof.view_generation, &proof.plan_hash))
        }
        _ => Err(ApiError::bad_request(
            "producer requires input coverage or a no-input proof",
        )),
    }
}

fn standing_runtime_producer_commit_v1(
    checkpoint: &RuntimeCheckpoint,
    checkpoint_key: &ObjectKey,
    output_delta: &ViewOutputDelta,
    binding: &PublishedRelationBindingV1,
    delta_content_hash: &str,
    output_event_time_watermarks: &[velorix_core::standing_program::InputEventTimeWatermark],
) -> Result<StandingRuntimeProducerCommitV1, ApiError> {
    validate_published_relation_binding_v1(binding).map_err(ApiError::bad_request)?;
    let (generation, plan_hash) = producer_checkpoint_lineage(checkpoint, binding)?;
    if binding.schema_version != PUBLISHED_RELATION_BINDING_SCHEMA_VERSION_V1
        || binding.producer_view_id != output_delta.view_id
        || binding.relation.schema_fingerprint != output_delta.schema_fingerprint
        || binding.producer_view_generation != generation
        || binding.producer_plan_hash != plan_hash
        || checkpoint_key.as_str()
            != ObjectKey::standing_runtime_checkpoint(
                &checkpoint.identity.tenant_id,
                &checkpoint.identity.program_id,
                &output_delta.view_id,
                checkpoint.logical_epoch,
                &checkpoint.state_root.content_hash,
            )
            .map_err(ApiError::bad_request)?
            .as_str()
    {
        return Err(ApiError::bad_request(format!(
            "published relation output commit identity mismatch for `{}`",
            output_delta.view_id
        )));
    }
    let causal_cut_digest = checkpoint
        .causal_cut
        .as_ref()
        .ok_or_else(|| {
            ApiError::bad_request("published relation output commit requires a causal cut")
        })?
        .stable_digest()
        .map_err(|error| ApiError::bad_request(error.to_string()))?;
    let digest_input = StandingRuntimeProducerCommitDigestInputV1 {
        schema_version: 1,
        tenant_id: &checkpoint.identity.tenant_id,
        program_id: &checkpoint.identity.program_id,
        view_id: &output_delta.view_id,
        logical_epoch: checkpoint.logical_epoch,
        producer_view_generation: binding.producer_view_generation,
        producer_plan_hash: &binding.producer_plan_hash,
        output_stream_id: &binding.output_stream_id,
        output_schema_hash: &binding.output_schema_hash,
        key_descriptor_hash: &binding.key_descriptor_hash,
        delta_codec_identity: &binding.delta_codec_identity,
        frontier_kind: &binding.frontier_kind,
        schema_fingerprint: &output_delta.schema_fingerprint,
        delta_content_hash,
        checkpoint_key: checkpoint_key.as_str(),
        checkpoint_content_hash: &checkpoint.state_root.content_hash,
        causal_cut_digest: &causal_cut_digest,
        output_event_time_watermarks,
    };
    let digest_bytes = serde_json::to_vec(&digest_input)
        .map_err(|source| ApiError::internal(source.to_string()))?;
    Ok(StandingRuntimeProducerCommitV1 {
        schema_version: 1,
        producer_view_generation: binding.producer_view_generation,
        producer_plan_hash: binding.producer_plan_hash.clone(),
        output_stream_id: binding.output_stream_id.clone(),
        output_schema_hash: binding.output_schema_hash.clone(),
        key_descriptor_hash: binding.key_descriptor_hash.clone(),
        delta_codec_identity: binding.delta_codec_identity.clone(),
        frontier_kind: binding.frontier_kind.clone(),
        checkpoint_key: checkpoint_key.as_str().to_string(),
        checkpoint_content_hash: checkpoint.state_root.content_hash.clone(),
        causal_cut_digest,
        producer_commit_digest: stable_bytes_hash(&digest_bytes),
        output_event_time_watermarks: output_event_time_watermarks.to_vec(),
    })
}

/// Derive the cursor commitment from an authenticated checkpoint header and
/// its content-addressed delta reference. Payload validation is deferred, not
/// represented by this metadata-only result.
pub(super) fn producer_cursor_digest_from_header(
    record: &StandingRuntimeCheckpointRecord,
    binding: &PublishedRelationBindingV1,
) -> Result<String, ApiError> {
    validate_published_relation_binding_v1(binding).map_err(ApiError::bad_request)?;
    let checkpoint = &record.checkpoint;
    let (generation, plan_hash) = producer_checkpoint_lineage(checkpoint, binding)?;
    if generation != binding.producer_view_generation
        || plan_hash != binding.producer_plan_hash
        || record.view_id != binding.producer_view_id
    {
        return Err(ApiError::bad_request("producer header binding mismatch"));
    }
    let refs = checkpoint
        .output_manifest_refs
        .iter()
        .filter_map(|reference| reference.strip_prefix(STANDING_RUNTIME_OUTPUT_COMMIT_REF_PREFIX))
        .collect::<Vec<_>>();
    if refs.len() != 1 {
        return Err(ApiError::bad_request(
            "producer requires exactly one commit reference",
        ));
    }
    let (_, parts) = ObjectKey::parse_standing_runtime_output_delta(refs[0].to_string())
        .map_err(ApiError::bad_request)?;
    if parts.tenant_id != checkpoint.identity.tenant_id
        || parts.program_id != checkpoint.identity.program_id
        || parts.view_id != record.view_id
        || parts.logical_epoch != checkpoint.logical_epoch
    {
        return Err(ApiError::bad_request(
            "producer commit reference scope mismatch",
        ));
    }
    let causal_cut_digest = checkpoint
        .causal_cut
        .as_ref()
        .ok_or_else(|| ApiError::bad_request("producer causal cut missing"))?
        .stable_digest()
        .map_err(ApiError::bad_request)?;
    let digest = StandingRuntimeProducerCommitDigestInputV1 {
        schema_version: 1,
        tenant_id: &checkpoint.identity.tenant_id,
        program_id: &checkpoint.identity.program_id,
        view_id: &record.view_id,
        logical_epoch: checkpoint.logical_epoch,
        producer_view_generation: binding.producer_view_generation,
        producer_plan_hash: &binding.producer_plan_hash,
        output_stream_id: &binding.output_stream_id,
        output_schema_hash: &binding.output_schema_hash,
        key_descriptor_hash: &binding.key_descriptor_hash,
        delta_codec_identity: &binding.delta_codec_identity,
        frontier_kind: &binding.frontier_kind,
        schema_fingerprint: &binding.relation.schema_fingerprint,
        delta_content_hash: &parts.delta_content_hash,
        checkpoint_key: &record.checkpoint_key,
        checkpoint_content_hash: &checkpoint.state_root.content_hash,
        causal_cut_digest: &causal_cut_digest,
        output_event_time_watermarks: &record.output_event_time_watermarks,
    };
    Ok(stable_bytes_hash(
        &serde_json::to_vec(&digest).map_err(ApiError::internal)?,
    ))
}

pub(super) async fn persist_standing_runtime_output_delta_bytes(
    state: &ApiState,
    output_delta_key: &ObjectKey,
    bytes: Vec<u8>,
) -> Result<(), ApiError> {
    let path = ObjectPath::from(output_delta_key.as_str());
    let result = state
        .store
        .put_opts(
            &path,
            bytes::Bytes::from(bytes.clone()).into(),
            PutMode::Create.into(),
        )
        .await;
    match result {
        Ok(_) => {
            if let Some(cache) = state.materialized_read_cache.as_ref() {
                if let Ok(key) = checkpoint_read_cache_key(state, &path) {
                    cache.insert_validated(key, bytes::Bytes::from(bytes)).await;
                }
            }
            Ok(())
        }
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
                if let Some(cache) = state.materialized_read_cache.as_ref() {
                    if let Ok(key) = checkpoint_read_cache_key(state, &path) {
                        cache.insert_validated(key, bytes::Bytes::from(bytes)).await;
                    }
                }
                Ok(())
            } else {
                Err(ApiError::conflict(format!(
                    "standing runtime output delta conflict at {}",
                    output_delta_key.as_str()
                )))
            }
        }
        Err(error) => Err(ApiError::internal(error)),
    }
}

#[cfg(test)]
pub(super) fn standing_runtime_checkpoint_published_batch_with_limits(
    checkpoint: &RuntimeCheckpoint,
    limits: velorix_runtime::materialized_view_runtime::RuntimeResourceLimits,
) -> Result<Option<DeltaBatch>, ApiError> {
    if let Some(batch) =
        velorix_runtime::materialized_view_runtime::bag_checkpoint_published_output_with_limits(
            checkpoint, limits,
        )
        .map_err(ApiError::bad_request)?
    {
        return Ok(Some(batch));
    }
    if let Some(batch) =
        velorix_runtime::materialized_view_runtime::ordered_window_checkpoint_published_output_with_limits(
            checkpoint, limits,
        )
        .map_err(ApiError::bad_request)?
    {
        return Ok(Some(batch));
    }
    #[derive(Deserialize)]
    struct Snapshot {
        published_output: Option<DeltaBatch>,
    }
    checkpoint
        .state_payload
        .as_ref()
        .map(|payload| {
            velorix_core::arrow_state::from_state::<Snapshot>(&payload.payload)
                .map(|snapshot| snapshot.published_output)
                .map_err(ApiError::bad_request)
        })
        .transpose()
        .map(Option::flatten)
}

pub(super) fn standing_runtime_checkpoint_published_output_with_limits(
    checkpoint: &RuntimeCheckpoint,
    limits: velorix_runtime::materialized_view_runtime::RuntimeResourceLimits,
) -> Option<Value> {
    match velorix_runtime::materialized_view_runtime::bag_checkpoint_published_output_with_limits(
        checkpoint, limits,
    ) {
        Ok(Some(output)) => return serde_json::to_value(output).ok(),
        Err(_) => return None,
        Ok(None) => {}
    }
    match velorix_runtime::materialized_view_runtime::ordered_window_checkpoint_published_output_with_limits(
        checkpoint, limits,
    ) {
        Ok(Some(output)) => return serde_json::to_value(output).ok(),
        Err(_) => return None,
        Ok(None) => {}
    }
    let Some(state_payload) = &checkpoint.state_payload else {
        return None;
    };
    state_payload
        .payload
        .field::<Value>("published_output")
        .ok()
        .flatten()
        .filter(|value| !value.is_null())
}

/// The published output of a checkpoint, without the runtime expansion limits.
pub(super) fn standing_runtime_checkpoint_published_output(
    checkpoint: &RuntimeCheckpoint,
) -> Option<Value> {
    let Some(state_payload) = &checkpoint.state_payload else {
        return None;
    };
    if let Some(value) = state_payload
        .payload
        .field::<Value>("published_output")
        .ok()
        .flatten()
        .filter(|value| !value.is_null())
    {
        return Some(value);
    }
    velorix_runtime::materialized_view_runtime::ordered_window_checkpoint_published_output_with_limits(
        checkpoint,
        velorix_runtime::materialized_view_runtime::RuntimeResourceLimits::default(),
    )
    .ok()
    .flatten()
    .and_then(|output| serde_json::to_value(output).ok())
}

pub(super) fn standing_runtime_published_output_row_count(
    published_output: &Value,
) -> Result<usize, ApiError> {
    let records = published_output
        .get("records")
        .and_then(Value::as_array)
        .ok_or_else(|| ApiError::bad_request("invalid published DeltaBatch records"))?;
    let count = records.iter().try_fold(0usize, |count, row| {
        if !row.is_object() || row.get("key").is_none() || row.get("value").is_none() {
            return Err(ApiError::bad_request("invalid published DeltaRecord"));
        }
        let weight = row.get("weight").and_then(Value::as_i64)
            .ok_or_else(|| ApiError::bad_request("invalid published DeltaRecord weight"))?;
        let copies = usize::try_from(weight)
            .ok()
            .filter(|copies| *copies > 0)
            .ok_or_else(|| {
                ApiError::bad_request(
                    "standing runtime published output contains non-positive materialized multiplicity",
                )
            })?;
        count.checked_add(copies).ok_or_else(|| {
            ApiError::bad_request("standing runtime published output row count overflow")
        })
    })?;
    // Positive records cannot overflow an individual consolidated i64 weight
    // if their total fits i64. Retain the original net-entry overflow check for
    // larger bags, without sorting/copying ordinary snapshots merely to count.
    if count as u128 > i64::MAX as u128 {
        let output: DeltaBatch = serde_json::from_value(published_output.clone())
            .map_err(|source| ApiError::bad_request(source.to_string()))?;
        output
            .net_rows()
            .map_err(|source| ApiError::bad_request(source.to_string()))?;
    }
    Ok(count)
}

pub(super) async fn publish_standing_runtime_checkpoint_pointer(
    state: &ApiState,
    expected_previous: Option<StandingRuntimeCheckpointPointer>,
    candidate: StandingRuntimeCheckpointPointer,
    owner: Option<StandingRuntimeOwnerToken>,
    expected_relation_source_cuts: Option<Vec<RelationIngestSourceIdentityCutV1>>,
) -> Result<(), ApiError> {
    let Some(meta_store) = &state.meta_store else {
        return Ok(());
    };
    let owner = owner.ok_or_else(|| {
        ApiError::service_unavailable("standing runtime owner is required for checkpoint publish")
    })?;
    let retry_expected_previous = expected_previous.clone();
    match meta_store
        .publish_standing_runtime_checkpoint(PublishStandingRuntimeCheckpointRequest {
            expected_previous,
            candidate: candidate.clone(),
            owner: owner.clone(),
            expected_relation_source_cuts: expected_relation_source_cuts.clone(),
        })
        .await
        .map_err(meta_error_to_api)?
    {
        PublishStandingRuntimeCheckpointOutcome::Published
        | PublishStandingRuntimeCheckpointOutcome::Duplicate => Ok(()),
        PublishStandingRuntimeCheckpointOutcome::SourceCutChanged => Err(ApiError::conflict(
            "authoritative relation source cut changed before checkpoint publication; previous checkpoint pointer was left unchanged",
        )),
        PublishStandingRuntimeCheckpointOutcome::Conflict => {
            if expected_relation_source_cuts.is_some() {
                return Err(standing_runtime_checkpoint_publish_conflict(&candidate));
            }
            let Some(previous) = retry_expected_previous else {
                return Err(standing_runtime_checkpoint_publish_conflict(&candidate));
            };
            rehydrate_empty_meta_checkpoint_pointer_and_retry_publish(
                state,
                &previous,
                candidate,
                owner,
                expected_relation_source_cuts,
            )
            .await
        }
    }
}

pub(super) async fn rehydrate_empty_meta_checkpoint_pointer_and_retry_publish(
    state: &ApiState,
    previous: &StandingRuntimeCheckpointPointer,
    candidate: StandingRuntimeCheckpointPointer,
    owner: StandingRuntimeOwnerToken,
    expected_relation_source_cuts: Option<Vec<RelationIngestSourceIdentityCutV1>>,
) -> Result<(), ApiError> {
    let Some(meta_store) = &state.meta_store else {
        return Ok(());
    };
    let current = meta_store
        .read_standing_runtime_checkpoint(
            &candidate.tenant_id,
            &candidate.program_id,
            &candidate.view_id,
        )
        .await
        .map_err(meta_error_to_api)?;
    match current {
        Some(ref current_pointer) if current_pointer == previous => {
            // Previous was already published by a prior interrupted rehydration.
            // Skip publishing previous and proceed directly to publishing candidate.
        }
        Some(_) => {
            return Err(standing_runtime_checkpoint_publish_conflict(&candidate));
        }
        None => {
            validate_checkpoint_pointer_object_exists_for_meta_rehydration(state, previous).await?;
            match meta_store
                .publish_standing_runtime_checkpoint(PublishStandingRuntimeCheckpointRequest {
                    expected_previous: None,
                    candidate: previous.clone(),
                    owner: owner.clone(),
                    expected_relation_source_cuts: None,
                })
                .await
                .map_err(meta_error_to_api)?
            {
                PublishStandingRuntimeCheckpointOutcome::Published
                | PublishStandingRuntimeCheckpointOutcome::Duplicate => {}
                PublishStandingRuntimeCheckpointOutcome::SourceCutChanged => {
                    return Err(ApiError::conflict(
                        "authoritative relation source cut changed while rehydrating the previous checkpoint pointer",
                    ));
                }
                PublishStandingRuntimeCheckpointOutcome::Conflict => {
                    return Err(standing_runtime_checkpoint_publish_conflict(&candidate));
                }
            }
        }
    }

    match meta_store
        .publish_standing_runtime_checkpoint(PublishStandingRuntimeCheckpointRequest {
            expected_previous: Some(previous.clone()),
            candidate: candidate.clone(),
            owner,
            expected_relation_source_cuts,
        })
        .await
        .map_err(meta_error_to_api)?
    {
        PublishStandingRuntimeCheckpointOutcome::Published
        | PublishStandingRuntimeCheckpointOutcome::Duplicate => Ok(()),
        PublishStandingRuntimeCheckpointOutcome::SourceCutChanged => Err(ApiError::conflict(
            "authoritative relation source cut changed before checkpoint publication; previous checkpoint pointer was left unchanged",
        )),
        PublishStandingRuntimeCheckpointOutcome::Conflict => {
            Err(standing_runtime_checkpoint_publish_conflict(&candidate))
        }
    }
}

pub(super) async fn validate_checkpoint_pointer_object_exists_for_meta_rehydration(
    state: &ApiState,
    pointer: &StandingRuntimeCheckpointPointer,
) -> Result<(), ApiError> {
    // shortcut: rehydration must prove the durable object still exists, not a cache copy; revisit only with an authoritative durability proof.
    let bytes = state
        .store
        .get(&ObjectPath::from(pointer.checkpoint_key.clone()))
        .await
        .map_err(ApiError::internal)?
        .bytes()
        .await
        .map_err(ApiError::internal)?;
    let actual_manifest_hash = stable_bytes_hash(&bytes);
    if actual_manifest_hash != pointer.manifest_hash {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint manifest hash mismatch for `{}/{}/{}`",
            pointer.tenant_id, pointer.program_id, pointer.view_id
        )));
    }
    let record = standing_runtime_checkpoint_record_from_slice(&bytes)
        .map_err(|source| ApiError::bad_request(source.to_string()))?;
    if record.view_id != pointer.view_id
        || record.checkpoint.identity.tenant_id != pointer.tenant_id
        || record.checkpoint.identity.program_id != pointer.program_id
        || record.checkpoint.logical_epoch != pointer.logical_epoch
        || record.checkpoint.state_root.content_hash != pointer.content_hash
        || record.checkpoint_key != pointer.checkpoint_key
        || pointer.previous_checkpoint_key
            != record
                .previous_checkpoint
                .as_ref()
                .map(|previous| previous.checkpoint_key.clone())
                .unwrap_or_default()
        || pointer.previous_manifest_hash
            != record
                .previous_checkpoint
                .as_ref()
                .map(|previous| previous.manifest_hash.clone())
                .unwrap_or_default()
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint pointer/body mismatch for `{}/{}/{}`",
            pointer.tenant_id, pointer.program_id, pointer.view_id
        )));
    }
    Ok(())
}

pub(super) fn standing_runtime_checkpoint_publish_conflict(
    candidate: &StandingRuntimeCheckpointPointer,
) -> ApiError {
    ApiError::conflict(format!(
        "standing runtime checkpoint publish conflict for `{}/{}/{}` at epoch {}",
        candidate.tenant_id, candidate.program_id, candidate.view_id, candidate.logical_epoch
    ))
}

pub(super) fn standing_runtime_checkpoint_pointer_from_record(
    record: &StandingRuntimeCheckpointRecord,
) -> StandingRuntimeCheckpointPointer {
    let manifest_hash = if record.manifest_hash.is_empty() {
        checkpoint_record::encode(record, checkpoint_record::MAX_ENCODED_RECORD_BYTES)
            .map(|bytes| stable_bytes_hash(&bytes))
            .unwrap_or_default()
    } else {
        record.manifest_hash.clone()
    };
    let (bootstrap_generation, plan_hash, coverage_hash, input_coverage) =
        standing_runtime_checkpoint_coverage_commitment(record);
    StandingRuntimeCheckpointPointer {
        no_input_cut: record
            .checkpoint
            .causal_cut
            .as_ref()
            .and_then(|cut| cut.no_input.clone()),
        published_input_bootstrap: record.published_input_bootstrap.clone(),
        tenant_id: record.checkpoint.identity.tenant_id.clone(),
        program_id: record.checkpoint.identity.program_id.clone(),
        view_id: record.view_id.clone(),
        checkpoint_key: record.checkpoint_key.clone(),
        logical_epoch: record.checkpoint.logical_epoch,
        content_hash: record.checkpoint.state_root.content_hash.clone(),
        manifest_hash,
        output_manifest_refs: record.checkpoint.output_manifest_refs.clone(),
        bootstrap_generation: record
            .published_input_bootstrap
            .as_ref()
            .map_or(bootstrap_generation, |progress| {
                progress.bootstrap_generation
            }),
        plan_hash: record
            .published_input_bootstrap
            .as_ref()
            .map_or(plan_hash, |progress| progress.plan_hash.clone()),
        coverage_hash,
        input_coverage,
        previous_checkpoint_key: record
            .previous_checkpoint
            .as_ref()
            .map(|pointer| pointer.checkpoint_key.clone())
            .unwrap_or_default(),
        previous_manifest_hash: record
            .previous_checkpoint
            .as_ref()
            .map(|pointer| pointer.manifest_hash.clone())
            .unwrap_or_default(),
    }
}

fn standing_runtime_checkpoint_coverage_commitment(
    record: &StandingRuntimeCheckpointRecord,
) -> (
    u64,
    String,
    String,
    Option<RuntimeCheckpointInputCoverageV1>,
) {
    if let Some(proof) = record
        .checkpoint
        .causal_cut
        .as_ref()
        .and_then(|cut| cut.no_input.as_ref())
    {
        return (
            proof.view_generation,
            proof.plan_hash.clone(),
            String::new(),
            None,
        );
    }
    let Some(coverage) = record.checkpoint.input_coverage.clone() else {
        if let Some((demand, previous)) = record
            .demand_materialization
            .as_ref()
            .zip(record.previous_checkpoint.as_ref())
            .filter(|(_, previous)| previous.bootstrap_generation != 0)
        {
            // Incomplete new work does not erase the immutable lineage identity.
            return (
                previous.bootstrap_generation,
                demand.plan_hash.clone(),
                String::new(),
                None,
            );
        }
        return (0, String::new(), String::new(), None);
    };
    (
        coverage.view_generation,
        coverage.plan_hash.clone(),
        coverage.stable_hash().unwrap_or_default(),
        Some(coverage),
    )
}

pub(super) fn standing_runtime_replay_plan_from_record_ref(
    record: &StandingRuntimeCheckpointRecord,
) -> StandingRuntimeReplayPlan {
    StandingRuntimeReplayPlan {
        replay_checkpoints: record.replay_checkpoints.clone(),
        input_frontiers: record.checkpoint.input_frontiers.clone(),
    }
}

pub(super) async fn read_latest_standing_runtime_checkpoint(
    state: &ApiState,
    identity: &StandingProgramIdentity,
    view_id: &str,
) -> Result<Option<StandingRuntimeCheckpointRecord>, ApiError> {
    read_latest_standing_runtime_checkpoint_inner(state, identity, view_id, true).await
}

pub(super) async fn read_latest_standing_runtime_checkpoint_header(
    state: &ApiState,
    identity: &StandingProgramIdentity,
    view_id: &str,
) -> Result<Option<StandingRuntimeCheckpointRecord>, ApiError> {
    read_latest_standing_runtime_checkpoint_inner(state, identity, view_id, false).await
}

async fn read_latest_standing_runtime_checkpoint_inner(
    state: &ApiState,
    identity: &StandingProgramIdentity,
    view_id: &str,
    hydrate: bool,
) -> Result<Option<StandingRuntimeCheckpointRecord>, ApiError> {
    if let Some(meta_store) = &state.meta_store {
        if let Some(pointer) = meta_store
            .read_standing_runtime_checkpoint(&identity.tenant_id, &identity.program_id, view_id)
            .await
            .map_err(meta_error_to_api)?
        {
            if !hydrate {
                let record = read_standing_runtime_checkpoint_header_from_pointer_with_schema(
                    state,
                    &identity.tenant_id,
                    &identity.program_id,
                    view_id,
                    &pointer,
                    &identity.output_schema_hash,
                )
                .await?;
                if record.checkpoint.identity != *identity {
                    return Err(ApiError::bad_request("checkpoint header identity mismatch"));
                }
                return Ok(Some(record));
            }
            return read_standing_runtime_checkpoint_record_from_pointer(
                state, identity, view_id, &pointer,
            )
            .await
            .map(Some);
        }
        return Ok(None);
    }
    eprintln!(
        "WARNING: No meta_store configured, falling back to S3 LIST scan for checkpoint read \
         (tenant={}, program={}, view={})",
        identity.tenant_id, identity.program_id, view_id
    );
    let prefix = ObjectPath::from(format!(
        "v1/standing-runtime-checkpoints/{}/{}/{view_id}/epochs",
        identity.tenant_id, identity.program_id
    ));
    let mut stream = state.store.list(Some(&prefix));
    let mut latest_checkpoint: Option<(String, StandingRuntimeCheckpointKeyParts)> = None;
    while let Some(meta) = stream.try_next().await.map_err(ApiError::internal)? {
        let location = meta.location.to_string();
        if location.ends_with(".checkpoint.arrow") {
            let (_, parts) = ObjectKey::parse_standing_runtime_checkpoint(location.clone())
                .map_err(ApiError::bad_request)?;
            latest_checkpoint = Some(match latest_checkpoint {
                Some((current, current_parts))
                    if current_parts.logical_epoch > parts.logical_epoch =>
                {
                    (current, current_parts)
                }
                Some((_current, current_parts))
                    if current_parts.logical_epoch == parts.logical_epoch =>
                {
                    return Err(ApiError::bad_request(format!(
                        "multiple standing runtime checkpoints for `{}/{}/{view_id}` epoch {}",
                        identity.tenant_id, identity.program_id, parts.logical_epoch
                    )));
                }
                _ => (location, parts),
            });
        }
    }

    let Some((latest_checkpoint_path, checkpoint_key_parts)) = latest_checkpoint else {
        return Ok(None);
    };
    let bytes = state
        .store
        .get(&ObjectPath::from(latest_checkpoint_path.clone()))
        .await
        .map_err(ApiError::internal)?
        .bytes()
        .await
        .map_err(ApiError::internal)?;
    let mut record = standing_runtime_checkpoint_record_from_slice(&bytes)
        .map_err(|source| ApiError::bad_request(source.to_string()))?;
    if record.checkpoint_key.is_empty() {
        record.checkpoint_key = latest_checkpoint_path.clone();
    }
    if record.schema_version != 1
        || record.record_kind != "standing_runtime_checkpoint_v1"
        || record.view_id != view_id
        || record.checkpoint.identity != *identity
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint record identity mismatch for `{}/{}/{view_id}`",
            identity.tenant_id, identity.program_id
        )));
    }
    if checkpoint_key_parts.tenant_id != record.checkpoint.identity.tenant_id
        || checkpoint_key_parts.program_id != record.checkpoint.identity.program_id
        || checkpoint_key_parts.view_id != record.view_id
        || checkpoint_key_parts.logical_epoch != record.checkpoint.logical_epoch
        || checkpoint_key_parts.content_hash != record.checkpoint.state_root.content_hash
        || record.checkpoint_key != latest_checkpoint_path
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint object key/body mismatch for `{}/{}/{view_id}`",
            identity.tenant_id, identity.program_id
        )));
    }
    let (bootstrap_generation, plan_hash, coverage_hash, input_coverage) =
        standing_runtime_checkpoint_coverage_commitment(&record);
    let pointer = StandingRuntimeCheckpointPointer {
        no_input_cut: record
            .checkpoint
            .causal_cut
            .as_ref()
            .and_then(|cut| cut.no_input.clone()),
        published_input_bootstrap: record.published_input_bootstrap.clone(),
        tenant_id: checkpoint_key_parts.tenant_id,
        program_id: checkpoint_key_parts.program_id,
        view_id: checkpoint_key_parts.view_id,
        checkpoint_key: latest_checkpoint_path,
        logical_epoch: checkpoint_key_parts.logical_epoch,
        content_hash: checkpoint_key_parts.content_hash,
        manifest_hash: stable_bytes_hash(&bytes),
        output_manifest_refs: record.checkpoint.output_manifest_refs.clone(),
        bootstrap_generation: record
            .published_input_bootstrap
            .as_ref()
            .map_or(bootstrap_generation, |progress| {
                progress.bootstrap_generation
            }),
        plan_hash: record
            .published_input_bootstrap
            .as_ref()
            .map_or(plan_hash, |progress| progress.plan_hash.clone()),
        coverage_hash,
        input_coverage,
        previous_checkpoint_key: record
            .previous_checkpoint
            .as_ref()
            .map(|previous| previous.checkpoint_key.clone())
            .unwrap_or_default(),
        previous_manifest_hash: record
            .previous_checkpoint
            .as_ref()
            .map(|previous| previous.manifest_hash.clone())
            .unwrap_or_default(),
    };
    validate_standing_runtime_checkpoint_record(identity, view_id, &pointer, &record)?;
    validate_and_register_inline_checkpoint_artifacts(state, &record)?;
    if !hydrate {
        validate_standing_runtime_checkpoint_replay_frontiers(&record)?;
        return Ok(Some(record));
    }
    Box::pin(hydrate_standing_runtime_checkpoint_state_payload(
        state,
        &mut record,
    ))
    .await?;
    validate_standing_runtime_checkpoint_output_manifest_records(state, &record).await?;
    validate_standing_runtime_checkpoint_replay_frontiers(&record)?;

    Ok(Some(record))
}

pub(super) async fn read_standing_runtime_checkpoint_record_from_pointer(
    state: &ApiState,
    identity: &StandingProgramIdentity,
    view_id: &str,
    pointer: &StandingRuntimeCheckpointPointer,
) -> Result<StandingRuntimeCheckpointRecord, ApiError> {
    let record = read_standing_runtime_checkpoint_record_from_pointer_for_scope(
        state,
        &identity.tenant_id,
        &identity.program_id,
        view_id,
        pointer,
    )
    .await?;
    if record.checkpoint.identity != *identity {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint record identity mismatch for `{}/{}/{view_id}`",
            identity.tenant_id, identity.program_id
        )));
    }
    Ok(record)
}

pub(super) async fn read_standing_runtime_checkpoint_record_from_pointer_for_scope(
    state: &ApiState,
    tenant_id: &str,
    program_id: &str,
    view_id: &str,
    pointer: &StandingRuntimeCheckpointPointer,
) -> Result<StandingRuntimeCheckpointRecord, ApiError> {
    // Cache-miss restoration can be nested below ingest and dependency replay.
    // Keep the validation/hydration future off that caller's poll stack.
    Box::pin(
        read_standing_runtime_checkpoint_record_and_deltas_from_pointer_for_scope(
            state, tenant_id, program_id, view_id, pointer, false,
        ),
    )
    .await
    .map(|(record, _, _)| record)
}

async fn read_standing_runtime_checkpoint_record_and_deltas_from_pointer_for_scope(
    state: &ApiState,
    tenant_id: &str,
    program_id: &str,
    view_id: &str,
    pointer: &StandingRuntimeCheckpointPointer,
    retain_pages: bool,
) -> Result<
    (
        StandingRuntimeCheckpointRecord,
        Vec<StandingRuntimeOutputDeltaRecord>,
        Option<ValidatedSnapshotPages>,
    ),
    ApiError,
> {
    let mut record = read_standing_runtime_checkpoint_header_from_pointer(
        state, tenant_id, program_id, view_id, pointer,
    )
    .await?;
    let identity = record.checkpoint.identity.clone();
    let hydrate_timer = CursorPhaseTimer::new(view_id, pointer.logical_epoch, "state_hydration");
    Box::pin(hydrate_standing_runtime_checkpoint_state_payload(
        state,
        &mut record,
    ))
    .await?;
    drop(hydrate_timer);
    let identity_timer =
        CursorPhaseTimer::new(view_id, pointer.logical_epoch, "hydrated_identity_hash");
    record
        .checkpoint
        .validate_identity(&identity)
        .map_err(|error| ApiError::bad_request(error.to_string()))?;
    drop(identity_timer);
    let _outputs_timer =
        CursorPhaseTimer::new(view_id, pointer.logical_epoch, "all_output_validation");
    let (deltas, snapshot_pages) = Box::pin(
        validate_standing_runtime_checkpoint_output_manifest_records_with_deltas(
            state,
            &record,
            retain_pages,
        ),
    )
    .await?;
    validate_standing_runtime_checkpoint_replay_frontiers(&record)?;
    Ok((record, deltas, snapshot_pages))
}

/// Validates the immutable record commitment only. This does not authorize
/// applying snapshot rows or treating their payloads as validated.
pub(super) async fn read_standing_runtime_checkpoint_header_from_pointer(
    state: &ApiState,
    tenant_id: &str,
    program_id: &str,
    view_id: &str,
    pointer: &StandingRuntimeCheckpointPointer,
) -> Result<StandingRuntimeCheckpointRecord, ApiError> {
    read_standing_runtime_checkpoint_header_from_pointer_shared(
        state, tenant_id, program_id, view_id, pointer,
    )
    .await
    .map(|record| (*record).clone())
}

pub(super) async fn read_standing_runtime_checkpoint_header_from_pointer_shared(
    state: &ApiState,
    tenant_id: &str,
    program_id: &str,
    view_id: &str,
    pointer: &StandingRuntimeCheckpointPointer,
) -> Result<std::sync::Arc<StandingRuntimeCheckpointRecord>, ApiError> {
    read_standing_runtime_checkpoint_header_from_pointer_inner(
        state, tenant_id, program_id, view_id, pointer, None,
    )
    .await
}

pub(super) async fn read_standing_runtime_checkpoint_header_from_pointer_with_schema(
    state: &ApiState,
    tenant_id: &str,
    program_id: &str,
    view_id: &str,
    pointer: &StandingRuntimeCheckpointPointer,
    expected_schema_hash: &str,
) -> Result<StandingRuntimeCheckpointRecord, ApiError> {
    read_standing_runtime_checkpoint_header_from_pointer_with_schema_shared(
        state,
        tenant_id,
        program_id,
        view_id,
        pointer,
        expected_schema_hash,
    )
    .await
    .map(|record| (*record).clone())
}

pub(super) async fn read_standing_runtime_checkpoint_header_from_pointer_with_schema_shared(
    state: &ApiState,
    tenant_id: &str,
    program_id: &str,
    view_id: &str,
    pointer: &StandingRuntimeCheckpointPointer,
    expected_schema_hash: &str,
) -> Result<std::sync::Arc<StandingRuntimeCheckpointRecord>, ApiError> {
    read_standing_runtime_checkpoint_header_from_pointer_inner(
        state,
        tenant_id,
        program_id,
        view_id,
        pointer,
        Some(expected_schema_hash),
    )
    .await
}

async fn read_standing_runtime_checkpoint_header_from_pointer_inner(
    state: &ApiState,
    tenant_id: &str,
    program_id: &str,
    view_id: &str,
    pointer: &StandingRuntimeCheckpointPointer,
    expected_schema_hash: Option<&str>,
) -> Result<std::sync::Arc<StandingRuntimeCheckpointRecord>, ApiError> {
    let record_timer = CursorPhaseTimer::new(
        view_id,
        pointer.logical_epoch,
        "record_get_decode_pointer_validation",
    );
    if pointer.tenant_id != tenant_id
        || pointer.program_id != program_id
        || pointer.view_id != view_id
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint pointer scope mismatch for `{tenant_id}/{program_id}/{view_id}`"
        )));
    }
    const MAX_CHECKPOINT_RECORD_BYTES: usize = 16 * 1024 * 1024;
    let (mut record, encoded_size) = read_checkpoint_record_bounded(
        state,
        &ObjectPath::from(pointer.checkpoint_key.clone()),
        MAX_CHECKPOINT_RECORD_BYTES as u64,
        expected_schema_hash,
    )
    .await?;
    if encoded_size > MAX_CHECKPOINT_RECORD_BYTES as u64 {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint exceeds the record-size budget for `{tenant_id}/{program_id}/{view_id}`"
        )));
    }
    if record.manifest_hash != pointer.manifest_hash {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint manifest hash mismatch for `{}/{}/{}`",
            pointer.tenant_id, pointer.program_id, pointer.view_id
        )));
    }
    if record.checkpoint_key.is_empty() {
        std::sync::Arc::make_mut(&mut record).checkpoint_key = pointer.checkpoint_key.clone();
    }
    let identity = record.checkpoint.identity.clone();
    if identity.tenant_id != tenant_id
        || identity.program_id != program_id
        || !identity
            .view_ids
            .iter()
            .any(|candidate| candidate == view_id)
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint record scope mismatch for `{tenant_id}/{program_id}/{view_id}`"
        )));
    }
    validate_standing_runtime_checkpoint_record(&identity, view_id, pointer, &record)?;
    validate_and_register_inline_checkpoint_artifacts(state, &record)?;
    drop(record_timer);
    validate_standing_runtime_checkpoint_replay_frontiers(&record)?;
    Ok(record)
}

pub(super) fn validate_standing_runtime_checkpoint_record(
    identity: &StandingProgramIdentity,
    view_id: &str,
    pointer: &StandingRuntimeCheckpointPointer,
    record: &StandingRuntimeCheckpointRecord,
) -> Result<(), ApiError> {
    if let Some((demand, previous)) = record
        .demand_materialization
        .as_ref()
        .zip(record.previous_checkpoint.as_ref())
    {
        if previous.bootstrap_generation != 0 && demand.plan_hash != previous.plan_hash {
            return Err(ApiError::bad_request(
                "demand checkpoint plan differs from its predecessor lineage",
            ));
        }
    }
    let (bootstrap_generation, plan_hash, coverage_hash, input_coverage) =
        standing_runtime_checkpoint_coverage_commitment(record);
    let (bootstrap_generation, plan_hash) =
        if let Some(progress) = &record.published_input_bootstrap {
            progress.validate().map_err(meta_error_to_api)?;
            if !progress.is_complete()
                && (record.checkpoint.input_coverage.is_some()
                    || record.checkpoint.causal_cut.is_some()
                    || record
                        .checkpoint
                        .input_frontiers
                        .iter()
                        .any(|frontier| frontier.committed_offset_exclusive != 0)
                    || !record.replay_checkpoints.is_empty())
            {
                return Err(ApiError::bad_request(
                    "partial published baseline claims completed input coverage",
                ));
            }
            (progress.bootstrap_generation, progress.plan_hash.clone())
        } else {
            (bootstrap_generation, plan_hash)
        };
    if record.schema_version != 1
        || record.record_kind != "standing_runtime_checkpoint_v1"
        || record.view_id != view_id
        || record.checkpoint.identity != *identity
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint record identity mismatch for `{}/{}/{view_id}`",
            identity.tenant_id, identity.program_id
        )));
    }
    if pointer.tenant_id != record.checkpoint.identity.tenant_id
        || pointer.program_id != record.checkpoint.identity.program_id
        || pointer.view_id != record.view_id
        || pointer.checkpoint_key != record.checkpoint_key
        || pointer.logical_epoch != record.checkpoint.logical_epoch
        || pointer.content_hash != record.checkpoint.state_root.content_hash
        || pointer.manifest_hash != record.manifest_hash
        || pointer.bootstrap_generation != bootstrap_generation
        || pointer.plan_hash != plan_hash
        || pointer.coverage_hash != coverage_hash
        || pointer.input_coverage != input_coverage
        || pointer.no_input_cut
            != record
                .checkpoint
                .causal_cut
                .as_ref()
                .and_then(|cut| cut.no_input.clone())
        || pointer.published_input_bootstrap != record.published_input_bootstrap
        || pointer.previous_checkpoint_key
            != record
                .previous_checkpoint
                .as_ref()
                .map(|previous| previous.checkpoint_key.clone())
                .unwrap_or_default()
        || pointer.previous_manifest_hash
            != record
                .previous_checkpoint
                .as_ref()
                .map(|previous| previous.manifest_hash.clone())
                .unwrap_or_default()
        || (!pointer.output_manifest_refs.is_empty()
            && pointer.output_manifest_refs != record.checkpoint.output_manifest_refs)
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint pointer/body mismatch for `{}/{}/{view_id}`",
            identity.tenant_id, identity.program_id
        )));
    }
    let (checkpoint_key, checkpoint_key_parts) =
        ObjectKey::parse_standing_runtime_checkpoint(pointer.checkpoint_key.clone())
            .map_err(ApiError::bad_request)?;
    if checkpoint_key_parts.tenant_id != pointer.tenant_id
        || checkpoint_key_parts.program_id != pointer.program_id
        || checkpoint_key_parts.view_id != pointer.view_id
        || checkpoint_key_parts.logical_epoch != pointer.logical_epoch
        || checkpoint_key_parts.content_hash != pointer.content_hash
        || checkpoint_key.as_str() != pointer.checkpoint_key
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint pointer key/body mismatch for `{}/{}/{view_id}`",
            identity.tenant_id, identity.program_id
        )));
    }
    validate_standing_runtime_checkpoint_output_refs(record, pointer)?;
    Ok(())
}

pub(super) async fn hydrate_standing_runtime_checkpoint_state_payload(
    state: &ApiState,
    record: &mut StandingRuntimeCheckpointRecord,
) -> Result<(), ApiError> {
    Box::pin(hydrate_standing_runtime_checkpoint_state_payload_inner(
        state, record,
    ))
    .await
}

async fn hydrate_standing_runtime_checkpoint_state_payload_inner(
    state: &ApiState,
    record: &mut StandingRuntimeCheckpointRecord,
) -> Result<(), ApiError> {
    if let Some(dc) = record.delta_checkpoint.as_ref() {
        if dc.schema_version != 1
            || dc.delta_chain_len == 0
            || dc.base_checkpoint_epoch >= record.checkpoint.logical_epoch
            || dc.base_state_payload_key != record.checkpoint.state_root.object_key
        {
            return Err(ApiError::bad_request(format!(
                "invalid delta checkpoint metadata for `{}/{}/{}`",
                record.checkpoint.identity.tenant_id,
                record.checkpoint.identity.program_id,
                record.view_id
            )));
        }
        let (_, base_cp_parts) =
            ObjectKey::parse_standing_runtime_checkpoint(dc.base_checkpoint_key.clone())
                .map_err(ApiError::bad_request)?;
        if base_cp_parts.tenant_id != record.checkpoint.identity.tenant_id
            || base_cp_parts.program_id != record.checkpoint.identity.program_id
            || base_cp_parts.view_id != record.view_id
            || base_cp_parts.logical_epoch != dc.base_checkpoint_epoch
            || base_cp_parts.content_hash != dc.base_state_content_hash
        {
            return Err(ApiError::bad_request(format!(
                "delta checkpoint base checkpoint key mismatch for `{}/{}/{}`",
                record.checkpoint.identity.tenant_id,
                record.checkpoint.identity.program_id,
                record.view_id
            )));
        }
        let (state_payload_key, parts) =
            ObjectKey::parse_standing_runtime_state_payload(dc.base_state_payload_key.clone())
                .map_err(ApiError::bad_request)?;
        if parts.tenant_id != record.checkpoint.identity.tenant_id
            || parts.program_id != record.checkpoint.identity.program_id
            || parts.view_id != record.view_id
            || parts.logical_epoch != dc.base_checkpoint_epoch
            || parts.state_content_hash != dc.base_state_content_hash
        {
            return Err(ApiError::bad_request(format!(
                "delta checkpoint base state payload key mismatch for `{}/{}/{}`",
                record.checkpoint.identity.tenant_id,
                record.checkpoint.identity.program_id,
                record.view_id
            )));
        }
        let bytes = read_object_bytes_bounded(
            state,
            &ObjectPath::from(state_payload_key.as_str()),
            Some(
                checkpoint_arrow::encoded_limit(state.max_standing_runtime_state_payload_bytes)
                    as u64,
            ),
        )
        .await?;
        let state_payload_record =
            match checkpoint_fragments::hydrate_fragments(state, &state_payload_key, &bytes).await?
            {
                Some(rec) => rec,
                None => {
                    let validation_key = state_payload_key.clone();
                    let max_state_bytes = state.max_standing_runtime_state_payload_bytes;
                    tokio::task::spawn_blocking(move || {
                        let rec = checkpoint_arrow::decode(&bytes, max_state_bytes)?;
                        validate_standing_runtime_state_payload_record(&validation_key, &rec)?;
                        Ok::<_, ApiError>(rec)
                    })
                    .await
                    .map_err(ApiError::internal)??
                }
            };
        if state_payload_record.tenant_id != record.checkpoint.identity.tenant_id
            || state_payload_record.program_id != record.checkpoint.identity.program_id
            || state_payload_record.view_id != record.view_id
            || state_payload_record.logical_epoch != dc.base_checkpoint_epoch
            || state_payload_record.state_content_hash != dc.base_state_content_hash
        {
            return Err(ApiError::bad_request(format!(
                "delta checkpoint base state payload mismatch for `{}/{}/{}`",
                record.checkpoint.identity.tenant_id,
                record.checkpoint.identity.program_id,
                record.view_id
            )));
        }
        record.checkpoint.state_payload = None;
        return Ok(());
    }
    let state_root_key = record.checkpoint.state_root.object_key.clone();
    let parsed_state_key = ObjectKey::parse_standing_runtime_state_payload(state_root_key.clone());
    let Ok((state_payload_key, parts)) = parsed_state_key else {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint for view `{}` requires an Arrow/ZSTD durable state root",
            record.view_id
        )));
    };
    if parts.tenant_id != record.checkpoint.identity.tenant_id
        || parts.program_id != record.checkpoint.identity.program_id
        || parts.view_id != record.view_id
        || parts.logical_epoch != record.checkpoint.logical_epoch
        || parts.state_content_hash != record.checkpoint.state_root.content_hash
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint state payload key/body mismatch for `{}/{}/{}`",
            record.checkpoint.identity.tenant_id,
            record.checkpoint.identity.program_id,
            record.view_id
        )));
    }
    let bytes = read_object_bytes_bounded(
        state,
        &ObjectPath::from(state_payload_key.as_str()),
        Some(
            checkpoint_arrow::encoded_limit(state.max_standing_runtime_state_payload_bytes) as u64,
        ),
    )
    .await?;
    let state_payload_record =
        match checkpoint_fragments::hydrate_fragments(state, &state_payload_key, &bytes).await? {
            // Native hydration already validated the assembled immutable payload.
            Some(record) => record,
            None => {
                let validation_key = state_payload_key.clone();
                let max_state_bytes = state.max_standing_runtime_state_payload_bytes;
                tokio::task::spawn_blocking(move || {
                    let record = checkpoint_arrow::decode(&bytes, max_state_bytes)?;
                    validate_standing_runtime_state_payload_record(&validation_key, &record)?;
                    Ok::<_, ApiError>(record)
                })
                .await
                .map_err(ApiError::internal)??
            }
        };
    if state_payload_record.tenant_id != record.checkpoint.identity.tenant_id
        || state_payload_record.program_id != record.checkpoint.identity.program_id
        || state_payload_record.view_id != record.view_id
        || state_payload_record.logical_epoch != record.checkpoint.logical_epoch
        || state_payload_record.checkpoint_codec_identity
            != record.checkpoint.checkpoint_codec_identity
        || state_payload_record.state_content_hash != record.checkpoint.state_root.content_hash
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime checkpoint state payload record mismatch for `{}/{}/{}`",
            record.checkpoint.identity.tenant_id,
            record.checkpoint.identity.program_id,
            record.view_id
        )));
    }
    if let Some(existing_payload) = &record.checkpoint.state_payload {
        if existing_payload != &state_payload_record.payload {
            return Err(ApiError::bad_request(format!(
                "standing runtime checkpoint embedded state payload mismatch for `{}/{}/{}`",
                record.checkpoint.identity.tenant_id,
                record.checkpoint.identity.program_id,
                record.view_id
            )));
        }
    }
    record.checkpoint.state_payload = Some(state_payload_record.payload);
    Ok(())
}

pub(super) fn validate_standing_runtime_checkpoint_output_refs(
    record: &StandingRuntimeCheckpointRecord,
    pointer: &StandingRuntimeCheckpointPointer,
) -> Result<(), ApiError> {
    for output_ref in &record.checkpoint.output_manifest_refs {
        if let Some(output_manifest_key) =
            output_ref.strip_prefix(STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX)
        {
            let (parsed_key, parts) =
                ObjectKey::parse_standing_runtime_output_manifest(output_manifest_key.to_string())
                    .map_err(ApiError::bad_request)?;
            if parsed_key.as_str() != output_manifest_key
                || parts.tenant_id != pointer.tenant_id
                || parts.program_id != pointer.program_id
                || parts.view_id != pointer.view_id
                || parts.logical_epoch != pointer.logical_epoch
            {
                return Err(ApiError::bad_request(format!(
                    "standing runtime checkpoint output manifest ref mismatch for `{}/{}/{}`",
                    pointer.tenant_id, pointer.program_id, pointer.view_id
                )));
            }
        } else if let Some(output_delta_key) = output_ref
            .strip_prefix(STANDING_RUNTIME_OUTPUT_DELTA_REF_PREFIX)
            .or_else(|| output_ref.strip_prefix(STANDING_RUNTIME_OUTPUT_COMMIT_REF_PREFIX))
        {
            let (parsed_key, parts) =
                ObjectKey::parse_standing_runtime_output_delta(output_delta_key.to_string())
                    .map_err(ApiError::bad_request)?;
            if parsed_key.as_str() != output_delta_key
                || parts.tenant_id != pointer.tenant_id
                || parts.program_id != pointer.program_id
                || parts.view_id != pointer.view_id
                || parts.logical_epoch != pointer.logical_epoch
            {
                return Err(ApiError::bad_request(format!(
                    "standing runtime checkpoint output delta ref mismatch for `{}/{}/{}`",
                    pointer.tenant_id, pointer.program_id, pointer.view_id
                )));
            }
        } else {
            return Err(ApiError::bad_request(format!(
                "unsupported standing runtime checkpoint output ref for view `{}`",
                record.view_id
            )));
        }
    }
    Ok(())
}

pub(super) async fn validate_standing_runtime_checkpoint_output_manifest_records(
    state: &ApiState,
    record: &StandingRuntimeCheckpointRecord,
) -> Result<(), ApiError> {
    // This entry point also validates unpublished and discovered records.
    let mut uncached_state = state.clone();
    uncached_state.materialized_read_cache = None;
    validate_standing_runtime_checkpoint_output_manifest_records_with_deltas(
        &uncached_state,
        record,
        false,
    )
    .await
    .map(|_| ())
}

async fn full_proof_cached_bytes(
    state: &ApiState,
    record: &StandingRuntimeCheckpointRecord,
    path: &str,
    content_hash: &str,
    codec: &str,
    max_bytes: Option<u64>,
    validate: impl Fn(&[u8]) -> Result<(), ApiError>,
) -> Result<Vec<u8>, ApiError> {
    let identity = &record.checkpoint.identity;
    let key = materialized_read_cache::MaterializedReadCacheKey {
        store_id: state.materialized_read_cache_store_id().to_owned(),
        namespace: state.materialized_read_cache_namespace().to_owned(),
        tenant_id: identity.tenant_id.clone(),
        program_id: identity.program_id.clone(),
        output_id: record.view_id.clone(),
        object_path: path.to_owned(),
        content_hash: content_hash.to_owned(),
        codec: codec.to_owned(),
        checkpoint_epoch: record.checkpoint.logical_epoch,
        root_hash: record.manifest_hash.clone(),
    };
    if let Some(cache) = &state.materialized_read_cache {
        if let Some(bytes) = cache.get(&key, &validate).await {
            if max_bytes.is_some_and(|limit| bytes.len() as u64 > limit) {
                return Err(ApiError::bad_request(
                    "native read exceeds query scan or memory byte budget",
                ));
            }
            if let Some(account) = &state.materialized_read_cache_hit_accountant {
                account(path, bytes.len() as u64)?;
            }
            return Ok(bytes);
        }
        let bytes = read_object_bytes_bounded(state, &ObjectPath::from(path), max_bytes).await?;
        cache.insert(key, bytes.clone(), validate)?;
        return Ok(bytes);
    }
    let bytes = read_object_bytes_bounded(state, &ObjectPath::from(path), max_bytes).await?;
    validate(&bytes)?;
    Ok(bytes)
}

async fn validate_standing_runtime_checkpoint_output_manifest_records_with_deltas(
    state: &ApiState,
    record: &StandingRuntimeCheckpointRecord,
    retain_pages: bool,
) -> Result<
    (
        Vec<StandingRuntimeOutputDeltaRecord>,
        Option<ValidatedSnapshotPages>,
    ),
    ApiError,
> {
    let mut validated_deltas = Vec::new();
    let mut snapshot_pages = None;
    for output_ref in &record.checkpoint.output_manifest_refs {
        let is_commit_ref = output_ref
            .strip_prefix(STANDING_RUNTIME_OUTPUT_COMMIT_REF_PREFIX)
            .is_some();
        if is_commit_ref
            || output_ref
                .strip_prefix(STANDING_RUNTIME_OUTPUT_DELTA_REF_PREFIX)
                .is_some()
        {
            let _delta_timer = CursorPhaseTimer::new(
                &record.view_id,
                record.checkpoint.logical_epoch,
                "commit_get_decode_validate",
            );
            let path = output_ref
                .strip_prefix(STANDING_RUNTIME_OUTPUT_COMMIT_REF_PREFIX)
                .or_else(|| output_ref.strip_prefix(STANDING_RUNTIME_OUTPUT_DELTA_REF_PREFIX))
                .ok_or_else(|| ApiError::bad_request("invalid proof delta reference"))?;
            let (key, parts) = ObjectKey::parse_standing_runtime_output_delta(path.to_owned())
                .map_err(ApiError::bad_request)?;
            let validate = |bytes: &[u8]| {
                let delta = output_delta_record::decode(
                    bytes,
                    state.max_standing_runtime_state_payload_bytes,
                )?;
                validate_standing_runtime_output_delta_record(&key, &delta)
            };
            let bytes = full_proof_cached_bytes(
                state,
                record,
                path,
                &parts.delta_content_hash,
                "proof-output-delta",
                Some(state.max_standing_runtime_expansion_bytes as u64),
                validate,
            )
            .await?;
            let delta = output_delta_record::decode(
                &bytes,
                state.max_standing_runtime_state_payload_bytes,
            )?;
            validate_standing_runtime_output_delta_record(&key, &delta)?;
            if delta.tenant_id != record.checkpoint.identity.tenant_id
                || delta.program_id != record.checkpoint.identity.program_id
                || delta.view_id != record.view_id
                || delta.logical_epoch != record.checkpoint.logical_epoch
            {
                return Err(ApiError::bad_request(format!(
                    "standing runtime output delta body/checkpoint mismatch for `{}/{}/{}`",
                    record.checkpoint.identity.tenant_id,
                    record.checkpoint.identity.program_id,
                    record.view_id
                )));
            }
            if is_commit_ref {
                let commit = delta.producer_commit.as_ref().ok_or_else(|| {
                    ApiError::bad_request(format!(
                        "standing runtime output commit ref points to a legacy delta for `{}/{}/{}`",
                        record.checkpoint.identity.tenant_id,
                        record.checkpoint.identity.program_id,
                        record.view_id
                    ))
                })?;
                let causal_cut_digest = record
                    .checkpoint
                    .causal_cut
                    .as_ref()
                    .ok_or_else(|| {
                        ApiError::bad_request(
                            "standing runtime output commit checkpoint is missing causal cut",
                        )
                    })?
                    .stable_digest()
                    .map_err(|error| ApiError::bad_request(error.to_string()))?;
                if commit.checkpoint_key != record.checkpoint_key
                    || commit.checkpoint_content_hash != record.checkpoint.state_root.content_hash
                    || commit.causal_cut_digest != causal_cut_digest
                {
                    return Err(ApiError::bad_request(format!(
                        "standing runtime output commit body/checkpoint binding mismatch for `{}/{}/{}`",
                        record.checkpoint.identity.tenant_id,
                        record.checkpoint.identity.program_id,
                        record.view_id
                    )));
                }
            }
            validated_deltas.push(delta);
            continue;
        }
        let path = output_ref
            .strip_prefix(STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX)
            .ok_or_else(|| ApiError::bad_request("invalid proof manifest reference"))?;
        let (key, parts) = ObjectKey::parse_standing_runtime_output_manifest(path.to_owned())
            .map_err(ApiError::bad_request)?;
        let validate = |bytes: &[u8]| {
            let manifest: StandingRuntimeOutputManifestRecord =
                serde_json::from_slice(bytes).map_err(ApiError::bad_request)?;
            validate_standing_runtime_output_manifest_record(&key, &manifest)
        };
        let bytes = full_proof_cached_bytes(
            state,
            record,
            path,
            &parts.output_content_hash,
            "proof-output-manifest",
            None,
            validate,
        )
        .await?;
        let manifest: StandingRuntimeOutputManifestRecord =
            serde_json::from_slice(&bytes).map_err(ApiError::bad_request)?;
        validate_standing_runtime_output_manifest_record(&key, &manifest)?;
        if manifest.tenant_id != record.checkpoint.identity.tenant_id
            || manifest.program_id != record.checkpoint.identity.program_id
            || manifest.view_id != record.view_id
            || manifest.checkpoint_key != record.checkpoint_key
            || manifest.logical_epoch != record.checkpoint.logical_epoch
            || manifest.checkpoint_content_hash != record.checkpoint.state_root.content_hash
        {
            return Err(ApiError::bad_request(format!(
                "standing runtime output manifest body/checkpoint mismatch for `{}/{}/{}`",
                record.checkpoint.identity.tenant_id,
                record.checkpoint.identity.program_id,
                record.view_id
            )));
        }
        let _pages_timer = CursorPhaseTimer::new(
            &record.view_id,
            record.checkpoint.logical_epoch,
            &format!("pages_validate_count_{}", manifest.pages.len()),
        );
        let generic = materialized_output_pages::is_materialized_codec(&manifest.output_encoding);
        let mut previous = None;
        if generic {
            materialized_output_pages::validate_checkpoint_binding(&manifest, &record.checkpoint)?;
            if retain_pages {
                if snapshot_pages.is_some() {
                    return Err(ApiError::bad_request(
                        "ambiguous producer snapshot manifests",
                    ));
                }
                snapshot_pages = Some(ValidatedSnapshotPages {
                    schema: serde_json::from_value(manifest.published_output["schema"].clone())
                        .map_err(ApiError::bad_request)?,
                    pages: Vec::with_capacity(manifest.pages.len()),
                });
            }
        }
        for page in &manifest.pages {
            let (key, parts) = ObjectKey::parse_standing_runtime_output_page(page.page_key.clone())
                .map_err(ApiError::bad_request)?;
            let validate = |bytes: &[u8]| {
                let body = materialized_output_pages::decode_page(bytes, &page.output_encoding)?;
                validate_standing_runtime_output_page_ref(page, &record.view_id)?;
                validate_standing_runtime_output_page_record(&key, &body)?;
                if page.page_index != body.page_index
                    || page.page_content_hash != body.page_content_hash
                    || page.row_count != body.row_count
                    || page.output_encoding != body.output_encoding
                {
                    return Err(ApiError::bad_request(
                        "standing runtime output page ref/body mismatch",
                    ));
                }
                Ok(())
            };
            let bytes = full_proof_cached_bytes(
                state,
                record,
                &page.page_key,
                &parts.page_content_hash,
                "proof-output-page",
                None,
                validate,
            )
            .await?;
            let page_record =
                materialized_output_pages::decode_page(&bytes, &page.output_encoding)?;
            validate(&bytes)?;
            if generic {
                let rows = materialized_output_pages::validate_page_binding_with_limit(
                    &manifest,
                    &page_record,
                    state.max_standing_runtime_expansion_bytes,
                )?;
                for row in rows.records() {
                    let pair = velorix_core::delta::encode_kv_ordered(
                        row.key.as_json(),
                        row.value.as_json(),
                    );
                    if previous.as_ref().is_some_and(|last| last > &pair)
                        && manifest.output_encoding != materialized_output_pages::BAG_CODEC_V4
                    {
                        return Err(ApiError::bad_request(
                            "materialized pages are not globally ordered",
                        ));
                    }
                    previous = Some(pair);
                }
                if let Some(snapshot) = snapshot_pages.as_mut() {
                    snapshot.pages.push(rows);
                }
            }
            if page_record.tenant_id != record.checkpoint.identity.tenant_id
                || page_record.program_id != record.checkpoint.identity.program_id
                || page_record.view_id != record.view_id
                || page_record.logical_epoch
                    != page.effective_logical_epoch(record.checkpoint.logical_epoch)
                || (page_record.output_content_hash != manifest.output_content_hash
                    && !(generic && page_record.output_content_hash.is_empty()))
            {
                return Err(ApiError::bad_request(format!(
                    "standing runtime output page body/checkpoint mismatch for `{}/{}/{}`",
                    record.checkpoint.identity.tenant_id,
                    record.checkpoint.identity.program_id,
                    record.view_id
                )));
            }
        }
    }
    Ok((validated_deltas, snapshot_pages))
}

pub(super) async fn collect_object_bytes_bounded(
    result: object_store::GetResult,
    max_bytes: Option<u64>,
) -> Result<Vec<u8>, ApiError> {
    use futures::StreamExt;
    if max_bytes.is_some_and(|limit| result.meta.size > limit) {
        return Err(ApiError::bad_request(
            "materialized read exceeds query byte budget",
        ));
    }
    let mut stream = result.into_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(ApiError::internal)?;
        let length = bytes
            .len()
            .checked_add(chunk.len())
            .ok_or_else(|| ApiError::bad_request("materialized read size overflow"))?;
        if max_bytes.is_some_and(|limit| length as u64 > limit) {
            return Err(ApiError::bad_request(
                "materialized read exceeds query byte budget",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

pub(super) async fn read_standing_runtime_output_manifest_record(
    state: &ApiState,
    output_ref: &str,
    view_id: &str,
) -> Result<(ObjectKey, StandingRuntimeOutputManifestRecord), ApiError> {
    maybe_read_standing_runtime_output_manifest_record(state, output_ref, view_id)
        .await?
        .ok_or_else(|| {
            ApiError::internal(format!(
                "standing runtime output manifest is missing for view `{view_id}`"
            ))
        })
}

pub(super) fn has_cached_appendable_bag_manifest(
    state: &ApiState,
    previous_record: &StandingRuntimeCheckpointRecord,
    view_id: &str,
) -> bool {
    let Some(manifest_ref) = previous_record
        .checkpoint
        .output_manifest_refs
        .iter()
        .find(|entry| entry.starts_with(STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX))
    else {
        return false;
    };
    let Some(manifest_key_str) =
        manifest_ref.strip_prefix(STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX)
    else {
        return false;
    };
    if let Some(inline_manifest) = previous_record.inline_output_manifest.as_deref() {
        if inline_manifest.view_id == view_id
            && materialized_output_pages::is_bag_codec(&inline_manifest.output_encoding)
            && inline_manifest.published_output.get("page_stats").is_some()
        {
            return true;
        }
    }
    if let Some(bytes) = state.inline_checkpoint_artifacts.get(manifest_key_str) {
        if let (Ok(manifest), Ok((key, _))) = (
            serde_json::from_slice::<StandingRuntimeOutputManifestRecord>(&bytes),
            ObjectKey::parse_standing_runtime_output_manifest(manifest_key_str),
        ) {
            if manifest.view_id == view_id
                && materialized_output_pages::is_bag_codec(&manifest.output_encoding)
                && manifest.published_output.get("page_stats").is_some()
                && validate_standing_runtime_output_manifest_record(&key, &manifest).is_ok()
            {
                return true;
            }
        }
    }
    false
}

/// Fast path used strictly on the writer side right after `.checkpoint.arrow`
/// has been durably written from freshly encoded, already-validated artifacts.
fn register_freshly_encoded_inline_checkpoint_artifacts(
    state: &ApiState,
    record: &StandingRuntimeCheckpointRecord,
) -> Result<(), ApiError> {
    if let Some(manifest) = record.inline_output_manifest.as_deref() {
        let manifest_key = ObjectKey::standing_runtime_output_manifest(
            &manifest.tenant_id,
            &manifest.program_id,
            &manifest.view_id,
            manifest.logical_epoch,
            &manifest.output_content_hash,
        )
        .map_err(ApiError::bad_request)?;
        let raw = serde_json::to_vec(manifest).map_err(ApiError::internal)?;
        state
            .inline_checkpoint_artifacts
            .insert(manifest_key.as_str().to_owned(), bytes::Bytes::from(raw));
    }
    for list in [
        record.inline_output_deltas.as_deref(),
        record.inline_output_pages.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        for item in list {
            state.inline_checkpoint_artifacts.insert(
                item.object_key.clone(),
                bytes::Bytes::from(item.bytes.clone()),
            );
        }
    }
    Ok(())
}

pub(super) fn validate_and_register_inline_checkpoint_artifacts(
    state: &ApiState,
    record: &StandingRuntimeCheckpointRecord,
) -> Result<(), ApiError> {
    if record.inline_output_manifest.is_none()
        && record.inline_output_deltas.is_none()
        && record.inline_output_pages.is_none()
    {
        return Ok(());
    }
    let mut total_bytes = 0usize;
    let mut validated: Vec<(String, bytes::Bytes)> = Vec::new();
    let expected_tenant = &record.checkpoint.identity.tenant_id;
    let expected_program = &record.checkpoint.identity.program_id;
    let expected_view = &record.view_id;
    let expected_epoch = record.checkpoint.logical_epoch;

    if let Some(manifest) = record.inline_output_manifest.as_deref() {
        let manifest_key = ObjectKey::standing_runtime_output_manifest(
            &manifest.tenant_id,
            &manifest.program_id,
            &manifest.view_id,
            manifest.logical_epoch,
            &manifest.output_content_hash,
        )
        .map_err(ApiError::bad_request)?;
        if manifest.tenant_id != *expected_tenant
            || manifest.program_id != *expected_program
            || manifest.view_id != *expected_view
            || manifest.logical_epoch != expected_epoch
            || manifest.checkpoint_content_hash != record.checkpoint.state_root.content_hash
        {
            return Err(ApiError::bad_request(
                "inline output manifest does not match checkpoint identity",
            ));
        }
        let expected_ref = format!(
            "{STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX}{}",
            manifest_key.as_str()
        );
        if !record
            .checkpoint
            .output_manifest_refs
            .iter()
            .any(|r| r == &expected_ref)
        {
            return Err(ApiError::bad_request(
                "inline output manifest is not referenced by checkpoint output_manifest_refs",
            ));
        }
        let raw = serde_json::to_vec(manifest).map_err(ApiError::internal)?;
        if raw.len() > MAX_INLINE_CHECKPOINT_ARTIFACT_BYTES {
            return Err(ApiError::bad_request(
                "inline output manifest exceeds artifact byte budget",
            ));
        }
        total_bytes = total_bytes
            .checked_add(raw.len())
            .filter(|n| *n <= MAX_INLINE_CHECKPOINT_TOTAL_BYTES)
            .ok_or_else(|| {
                ApiError::bad_request("inline checkpoint artifacts exceed total byte budget")
            })?;
        let already_validated = state
            .inline_checkpoint_artifacts
            .get(manifest_key.as_str())
            .is_some_and(|cached| cached.as_ref() == raw.as_slice());
        if !already_validated {
            validate_standing_runtime_output_manifest_record(&manifest_key, manifest)?;
            validated.push((manifest_key.as_str().to_owned(), bytes::Bytes::from(raw)));
        }
    }

    if let Some(deltas) = record.inline_output_deltas.as_deref() {
        for item in deltas {
            if item.bytes.len() > MAX_INLINE_CHECKPOINT_ARTIFACT_BYTES {
                return Err(ApiError::bad_request(
                    "inline output delta exceeds artifact byte budget",
                ));
            }
            total_bytes = total_bytes
                .checked_add(item.bytes.len())
                .filter(|n| *n <= MAX_INLINE_CHECKPOINT_TOTAL_BYTES)
                .ok_or_else(|| {
                    ApiError::bad_request("inline checkpoint artifacts exceed total byte budget")
                })?;
            let (key, parts) = ObjectKey::parse_standing_runtime_output_delta(&item.object_key)
                .map_err(ApiError::bad_request)?;
            if parts.tenant_id != *expected_tenant
                || parts.program_id != *expected_program
                || parts.view_id != *expected_view
                || parts.logical_epoch != expected_epoch
            {
                return Err(ApiError::bad_request(
                    "inline output delta failed integrity or scope check",
                ));
            }
            let expected_delta_ref = format!(
                "{STANDING_RUNTIME_OUTPUT_DELTA_REF_PREFIX}{}",
                item.object_key
            );
            let expected_commit_ref = format!(
                "{STANDING_RUNTIME_OUTPUT_COMMIT_REF_PREFIX}{}",
                item.object_key
            );
            if !record
                .checkpoint
                .output_manifest_refs
                .iter()
                .any(|r| r == &expected_delta_ref || r == &expected_commit_ref)
            {
                return Err(ApiError::bad_request(
                    "inline output delta is not referenced by checkpoint output_manifest_refs",
                ));
            }
            let already_validated = state
                .inline_checkpoint_artifacts
                .get(&item.object_key)
                .is_some_and(|cached| cached.as_ref() == item.bytes.as_slice());
            if !already_validated {
                let decoded = output_delta_record::decode(
                    &item.bytes,
                    state.max_standing_runtime_state_payload_bytes,
                )?;
                validate_standing_runtime_output_delta_record(&key, &decoded)?;
                if decoded.delta_content_hash != parts.delta_content_hash {
                    return Err(ApiError::bad_request(
                        "inline output delta failed integrity or scope check",
                    ));
                }
                validated.push((
                    item.object_key.clone(),
                    bytes::Bytes::from(item.bytes.clone()),
                ));
            }
        }
    }

    if let Some(pages) = record.inline_output_pages.as_deref() {
        for item in pages {
            if item.bytes.len() > MAX_INLINE_CHECKPOINT_ARTIFACT_BYTES {
                return Err(ApiError::bad_request(
                    "inline output page exceeds artifact byte budget",
                ));
            }
            total_bytes = total_bytes
                .checked_add(item.bytes.len())
                .filter(|n| *n <= MAX_INLINE_CHECKPOINT_TOTAL_BYTES)
                .ok_or_else(|| {
                    ApiError::bad_request("inline checkpoint artifacts exceed total byte budget")
                })?;
            let (key, parts) = ObjectKey::parse_standing_runtime_output_page(&item.object_key)
                .map_err(ApiError::bad_request)?;
            if parts.tenant_id != *expected_tenant
                || parts.program_id != *expected_program
                || parts.view_id != *expected_view
                || parts.logical_epoch != expected_epoch
            {
                return Err(ApiError::bad_request(
                    "inline output page failed content hash or scope check",
                ));
            }
            if let Some(manifest) = record.inline_output_manifest.as_deref() {
                if !manifest.pages.iter().any(|p| p.page_key == item.object_key) {
                    return Err(ApiError::bad_request(
                        "inline output page is not referenced by inline output manifest",
                    ));
                }
            }
            let already_validated = state
                .inline_checkpoint_artifacts
                .get(&item.object_key)
                .is_some_and(|cached| cached.as_ref() == item.bytes.as_slice());
            if !already_validated {
                let hash_ok = if stable_bytes_hash(&item.bytes) == parts.page_content_hash {
                    true
                } else if let Ok(decoded) =
                    serde_json::from_slice::<StandingRuntimeOutputPageRecord>(&item.bytes)
                {
                    validate_standing_runtime_output_page_record(&key, &decoded).is_ok()
                        && decoded.page_content_hash == parts.page_content_hash
                } else {
                    false
                };
                if !hash_ok {
                    return Err(ApiError::bad_request(
                        "inline output page failed content hash or scope check",
                    ));
                }
                validated.push((
                    item.object_key.clone(),
                    bytes::Bytes::from(item.bytes.clone()),
                ));
            }
        }
    }

    for (object_key, raw) in validated {
        state.inline_checkpoint_artifacts.insert(object_key, raw);
    }
    Ok(())
}

async fn load_previous_materialized_manifest_for_cow(
    state: &ApiState,
    previous_record: &StandingRuntimeCheckpointRecord,
    view_id: &str,
    allow_store_fetch: bool,
) -> Option<StandingRuntimeOutputManifestRecord> {
    let manifest_ref = previous_record
        .checkpoint
        .output_manifest_refs
        .iter()
        .find(|entry| entry.starts_with(STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX))?;
    let manifest_key_str =
        manifest_ref.strip_prefix(STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX)?;
    if let Some(inline_manifest) = previous_record.inline_output_manifest.as_deref() {
        if let Ok((key, _)) = ObjectKey::parse_standing_runtime_output_manifest(manifest_key_str) {
            if materialized_output_pages::is_materialized_codec(&inline_manifest.output_encoding)
                && validate_standing_runtime_output_manifest_record(&key, inline_manifest).is_ok()
            {
                return Some(inline_manifest.clone());
            }
        }
    }
    if let Some(bytes) = state.inline_checkpoint_artifacts.get(manifest_key_str) {
        if let (Ok(manifest), Ok((key, _))) = (
            serde_json::from_slice::<StandingRuntimeOutputManifestRecord>(&bytes),
            ObjectKey::parse_standing_runtime_output_manifest(manifest_key_str),
        ) {
            if materialized_output_pages::is_materialized_codec(&manifest.output_encoding)
                && validate_standing_runtime_output_manifest_record(&key, &manifest).is_ok()
            {
                return Some(manifest);
            }
        }
    }
    if let Some(cache) = state.materialized_read_cache.as_ref() {
        let path = ObjectPath::from(manifest_key_str);
        if let Ok(cache_key) = checkpoint_read_cache_key(state, &path) {
            let expected_hash = cache_key.content_hash.clone();
            let object_path = path.to_string();
            if let Some(bytes) = cache
                .get(&cache_key, |raw| {
                    if checkpoint_cache_bytes_match(state, &object_path, &expected_hash, raw) {
                        Ok(())
                    } else {
                        Err(())
                    }
                })
                .await
            {
                if let (Ok(manifest), Ok((key, _))) = (
                    serde_json::from_slice::<StandingRuntimeOutputManifestRecord>(&bytes),
                    ObjectKey::parse_standing_runtime_output_manifest(manifest_key_str),
                ) {
                    if materialized_output_pages::is_materialized_codec(&manifest.output_encoding)
                        && validate_standing_runtime_output_manifest_record(&key, &manifest).is_ok()
                    {
                        return Some(manifest);
                    }
                }
            }
        }
    }
    if !allow_store_fetch {
        return None;
    }
    let (_, manifest) =
        maybe_read_standing_runtime_output_manifest_record(state, manifest_ref, view_id)
            .await
            .ok()??;
    materialized_output_pages::is_materialized_codec(&manifest.output_encoding).then_some(manifest)
}

pub(super) async fn maybe_read_standing_runtime_output_manifest_record(
    state: &ApiState,
    output_ref: &str,
    view_id: &str,
) -> Result<Option<(ObjectKey, StandingRuntimeOutputManifestRecord)>, ApiError> {
    let output_manifest_key = output_ref
        .strip_prefix(STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX)
        .ok_or_else(|| {
            ApiError::bad_request(format!(
                "unsupported standing runtime checkpoint output manifest ref for view `{view_id}`"
            ))
        })?;
    let bytes =
        if let Some(inline_bytes) = state.inline_checkpoint_artifacts.get(output_manifest_key) {
            inline_bytes
        } else {
            let object = match state
                .store
                .get(&ObjectPath::from(output_manifest_key.to_string()))
                .await
            {
                Ok(object) => object,
                Err(object_store::Error::NotFound { .. }) => return Ok(None),
                Err(error) => return Err(ApiError::internal(error)),
            };
            object.bytes().await.map_err(ApiError::internal)?
        };
    let output_manifest_key = output_manifest_key.to_string();
    tokio::task::spawn_blocking(move || {
        let manifest: StandingRuntimeOutputManifestRecord = serde_json::from_slice(&bytes)
            .map_err(|source| ApiError::bad_request(source.to_string()))?;
        let (key, _) =
            ObjectKey::parse_standing_runtime_output_manifest(output_manifest_key.to_string())
                .map_err(ApiError::bad_request)?;
        validate_standing_runtime_output_manifest_record(&key, &manifest)?;
        Ok(Some((key, manifest)))
    })
    .await
    .map_err(ApiError::internal)?
}

pub(super) async fn read_standing_runtime_output_page_record(
    state: &ApiState,
    page: &StandingRuntimeOutputPageRef,
    view_id: &str,
) -> Result<(ObjectKey, StandingRuntimeOutputPageRecord), ApiError> {
    let (key, record, _) =
        read_standing_runtime_output_page_record_bounded(state, page, view_id, None).await?;
    Ok((key, record))
}

pub(super) async fn read_standing_runtime_output_page_record_bounded(
    state: &ApiState,
    page: &StandingRuntimeOutputPageRef,
    view_id: &str,
    max_bytes: Option<u64>,
) -> Result<(ObjectKey, StandingRuntimeOutputPageRecord, u64), ApiError> {
    let bytes =
        read_object_bytes_bounded(state, &ObjectPath::from(page.page_key.clone()), max_bytes)
            .await?;
    let byte_count = bytes.len() as u64;
    let page = page.clone();
    let view_id = view_id.to_string();
    tokio::task::spawn_blocking(move || {
        let record = materialized_output_pages::decode_page(&bytes, &page.output_encoding)?;
        let (key, _) = ObjectKey::parse_standing_runtime_output_page(page.page_key.clone())
            .map_err(ApiError::bad_request)?;
        validate_standing_runtime_output_page_ref(&page, &view_id)?;
        validate_standing_runtime_output_page_record(&key, &record)?;
        if page.page_index != record.page_index
            || page.page_content_hash != record.page_content_hash
            || page.row_count != record.row_count
            || page.output_encoding != record.output_encoding
        {
            return Err(ApiError::bad_request(format!(
                "standing runtime output page ref/body mismatch for view `{view_id}`"
            )));
        }
        Ok((key, record, byte_count))
    })
    .await
    .map_err(ApiError::internal)?
}

pub(super) async fn read_object_bytes_bounded(
    state: &ApiState,
    path: &ObjectPath,
    max_bytes: Option<u64>,
) -> Result<Vec<u8>, ApiError> {
    if let Some(inline_bytes) = state.inline_checkpoint_artifacts.get(path.as_ref()) {
        if max_bytes.is_some_and(|limit| inline_bytes.len() as u64 > limit) {
            return Err(ApiError::bad_request(
                "native read exceeds query scan or memory byte budget",
            ));
        }
        return Ok(inline_bytes.to_vec());
    }
    if let Some(cache) = &state.materialized_read_cache {
        if let Ok(key) = checkpoint_read_cache_key(state, path) {
            let content_hash = key.content_hash.clone();
            let object_path = path.to_string();
            let validate = |bytes: &[u8]| {
                if checkpoint_cache_bytes_match(state, &object_path, &content_hash, bytes) {
                    Ok(())
                } else {
                    Err(ApiError::bad_request(format!(
                        "checkpoint cache content hash mismatch for `{object_path}`"
                    )))
                }
            };
            if let Some(bytes) = cache.get(&key, validate).await {
                if max_bytes.is_some_and(|limit| bytes.len() as u64 > limit) {
                    return Err(ApiError::bad_request(
                        "native read exceeds query scan or memory byte budget",
                    ));
                }
                if let Some(account) = &state.materialized_read_cache_hit_accountant {
                    account(&object_path, bytes.len() as u64)?;
                }
                return Ok(bytes);
            }
            let bytes = read_object_bytes_bounded_uncached(state, path, max_bytes).await?;
            cache.insert(key, bytes.clone(), validate)?;
            return Ok(bytes);
        }
    }
    read_object_bytes_bounded_uncached(state, path, max_bytes).await
}

/// Return a checkpoint record decoded by the cache validator itself. Callers
/// that need the typed record should not validate the cached Arrow envelope,
/// then decode and canonically re-encode the same bytes a second time.
pub(super) enum CachedCheckpointRecordRead {
    Miss,
    Hit {
        record: std::sync::Arc<StandingRuntimeCheckpointRecord>,
        size: u64,
    },
    OverBudget {
        size: u64,
    },
}

pub(super) async fn read_cached_checkpoint_record_with_manifest_hash(
    state: &ApiState,
    path: &ObjectPath,
    max_bytes: u64,
    expected_schema_hash: Option<&str>,
    expected_manifest_hash: &str,
) -> Result<CachedCheckpointRecordRead, ApiError> {
    let Some(cache) = &state.materialized_read_cache else {
        return Ok(CachedCheckpointRecordRead::Miss);
    };
    if !path.as_ref().ends_with(".checkpoint.arrow") {
        return Ok(CachedCheckpointRecordRead::Miss);
    }
    let key = checkpoint_read_cache_key(state, path)?;
    let (_, parts) = ObjectKey::parse_standing_runtime_checkpoint(path.to_string())
        .map_err(ApiError::bad_request)?;
    let Some((record, size, manifest_hash)) = cache.decoded_checkpoint_record_with_manifest_hash(
        &key,
        &parts.tenant_id,
        &parts.program_id,
        &parts.view_id,
        expected_schema_hash,
        &key.codec,
    ) else {
        return Ok(CachedCheckpointRecordRead::Miss);
    };
    if manifest_hash != expected_manifest_hash {
        return Ok(CachedCheckpointRecordRead::Miss);
    }
    if size > max_bytes {
        return Ok(CachedCheckpointRecordRead::OverBudget { size });
    }
    if let Some(account) = &state.materialized_read_cache_hit_accountant {
        account(path.as_ref(), size)?;
    }
    Ok(CachedCheckpointRecordRead::Hit { record, size })
}

pub(super) async fn read_cached_checkpoint_record(
    state: &ApiState,
    path: &ObjectPath,
    max_bytes: u64,
    canonical_validations: &mut usize,
    expected_schema_hash: Option<&str>,
) -> Result<CachedCheckpointRecordRead, ApiError> {
    *canonical_validations = 0;
    let Some(cache) = &state.materialized_read_cache else {
        return Ok(CachedCheckpointRecordRead::Miss);
    };
    if !path.as_ref().ends_with(".checkpoint.arrow") {
        return Ok(CachedCheckpointRecordRead::Miss);
    }
    let key = checkpoint_read_cache_key(state, path)?;
    let (_, parts) = ObjectKey::parse_standing_runtime_checkpoint(path.to_string())
        .map_err(ApiError::bad_request)?;
    if let Some((record, size)) = cache.decoded_checkpoint_record(
        &key,
        &parts.tenant_id,
        &parts.program_id,
        &parts.view_id,
        expected_schema_hash,
        &key.codec,
    ) {
        if size > max_bytes {
            return Ok(CachedCheckpointRecordRead::OverBudget { size });
        }
        if let Some(account) = &state.materialized_read_cache_hit_accountant {
            account(path.as_ref(), size)?;
        }
        return Ok(CachedCheckpointRecordRead::Hit { record, size });
    }
    let object_path = path.to_string();
    let content_hash = key.content_hash.clone();
    let decoded = std::sync::Mutex::new(None);
    let validation_count = std::sync::atomic::AtomicUsize::new(0);
    let validate = |bytes: &[u8]| {
        if bytes.len() as u64 > max_bytes {
            // Budget rejection is not corruption. Keep this immutable entry,
            // but do not decode it or authorize/account it for this request.
            return Ok::<(), ()>(());
        }
        validation_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let record =
            decode_checkpoint_cache_record(&object_path, &content_hash, bytes).map_err(|_| ())?;
        *decoded.lock().map_err(|_| ())? = Some(record);
        Ok::<(), ()>(())
    };
    let cached = cache.get(&key, validate).await;
    *canonical_validations = validation_count.load(std::sync::atomic::Ordering::Relaxed);
    let Some(bytes) = cached else {
        return Ok(CachedCheckpointRecordRead::Miss);
    };
    let size = bytes.len() as u64;
    if size > max_bytes {
        return Ok(CachedCheckpointRecordRead::OverBudget { size });
    }
    if let Some(account) = &state.materialized_read_cache_hit_accountant {
        account(&object_path, size)?;
    }
    let record = decoded
        .into_inner()
        .map_err(|_| ApiError::internal("checkpoint cache validation lock poisoned"))?
        .ok_or_else(|| ApiError::internal("checkpoint cache validator returned no record"))?;
    if expected_schema_hash
        .is_some_and(|expected| record.checkpoint.identity.output_schema_hash != expected)
    {
        return Err(ApiError::bad_request(
            "checkpoint output schema differs from the expected checkpoint identity",
        ));
    }
    let record = std::sync::Arc::new(record);
    cache_decoded_checkpoint_record(
        state,
        &key,
        &parts,
        &record,
        size,
        stable_bytes_hash(&bytes),
    );
    Ok(CachedCheckpointRecordRead::Hit { record, size })
}

pub(super) async fn read_checkpoint_record_bounded(
    state: &ApiState,
    path: &ObjectPath,
    max_bytes: u64,
    expected_schema_hash: Option<&str>,
) -> Result<(std::sync::Arc<StandingRuntimeCheckpointRecord>, u64), ApiError> {
    let mut canonical_validations = 0;
    match read_cached_checkpoint_record(
        state,
        path,
        max_bytes,
        &mut canonical_validations,
        expected_schema_hash,
    )
    .await?
    {
        CachedCheckpointRecordRead::Hit { record, size } => return Ok((record, size)),
        CachedCheckpointRecordRead::OverBudget { .. } => {
            return Err(ApiError::bad_request(
                "native read exceeds query scan or memory byte budget",
            ));
        }
        CachedCheckpointRecordRead::Miss => {}
    }
    let (record, size) = read_uncached_checkpoint_record(state, path, Some(max_bytes)).await?;
    if expected_schema_hash
        .is_some_and(|expected| record.checkpoint.identity.output_schema_hash != expected)
    {
        return Err(ApiError::bad_request(
            "checkpoint output schema differs from the expected checkpoint identity",
        ));
    }
    Ok((record, size))
}

/// Read and decode an uncached checkpoint once, then insert only the exact
/// bytes whose full canonical envelope and path commitment were just checked.
pub(super) async fn read_uncached_checkpoint_record(
    state: &ApiState,
    path: &ObjectPath,
    max_bytes: Option<u64>,
) -> Result<(std::sync::Arc<StandingRuntimeCheckpointRecord>, u64), ApiError> {
    if !path.as_ref().ends_with(".checkpoint.arrow") {
        return Err(ApiError::bad_request(
            "checkpoint record path has an unsupported object suffix",
        ));
    }
    let key = checkpoint_read_cache_key(state, path)?;
    let bytes = read_object_bytes_bounded_uncached(state, path, max_bytes).await?;
    let object_path = path.to_string();
    let record = decode_checkpoint_cache_record(&object_path, &key.content_hash, &bytes)
        .map_err(|error| ApiError::bad_request(error.to_string()))?;
    validate_and_register_inline_checkpoint_artifacts(state, &record)?;
    let record = std::sync::Arc::new(record);
    let (_, parts) = ObjectKey::parse_standing_runtime_checkpoint(path.to_string())
        .map_err(ApiError::bad_request)?;
    cache_decoded_checkpoint_record(
        state,
        &key,
        &parts,
        &record,
        bytes.len() as u64,
        stable_bytes_hash(&bytes),
    );
    if let Some(cache) = &state.materialized_read_cache {
        cache
            .insert(key, bytes.clone(), |candidate| {
                if candidate == bytes.as_slice() {
                    Ok(())
                } else {
                    Err(())
                }
            })
            .map_err(|_| ApiError::internal("validated checkpoint cache insert failed"))?;
    }
    Ok((record, bytes.len() as u64))
}

fn cache_decoded_checkpoint_record(
    state: &ApiState,
    key: &materialized_read_cache::MaterializedReadCacheKey,
    parts: &StandingRuntimeCheckpointKeyParts,
    record: &std::sync::Arc<StandingRuntimeCheckpointRecord>,
    encoded_size: u64,
    manifest_hash: String,
) {
    if let Some(cache) = &state.materialized_read_cache {
        cache.cache_decoded_checkpoint_record(
            key,
            &parts.tenant_id,
            &parts.program_id,
            &parts.view_id,
            &key.codec,
            std::sync::Arc::clone(record),
            encoded_size,
            manifest_hash,
        );
    }
}

/// Estimate retained decoded heap from the record's owned fields. This avoids
/// serializing a second, potentially highly-compressible JSON copy just to
/// size a memory-cache entry. Collection node overhead is deliberately
/// conservative; Vec allocations use capacity and nested owned values are
/// counted recursively.
pub(super) fn checkpoint_record_heap_weight(
    record: &StandingRuntimeCheckpointRecord,
) -> Option<usize> {
    use velorix_core::standing_program as sp;

    fn add(total: &mut usize, value: usize) {
        *total = total.saturating_add(value);
    }
    fn strings(values: &[String], capacity: usize) -> usize {
        capacity
            .saturating_mul(std::mem::size_of::<String>())
            .saturating_add(values.iter().map(|value| value.capacity()).sum::<usize>())
    }
    fn map_entry<K, V>() -> usize {
        std::mem::size_of::<(K, V)>().saturating_add(128)
    }
    fn frontier(value: &sp::RelationFrontier) -> usize {
        value
            .relation_id
            .capacity()
            .saturating_add(value.relation_version.capacity())
            .saturating_add(value.stream_id.capacity())
    }
    fn event_frontier(value: &sp::InputEventTimeFrontier) -> usize {
        value
            .relation_id
            .capacity()
            .saturating_add(value.relation_version.capacity())
            .saturating_add(value.schema_fingerprint.capacity())
            .saturating_add(value.stream_id.capacity())
            .saturating_add(value.event_time_column_id.capacity())
    }
    fn relation_coverage_weight(
        relations: &[sp::RuntimeCheckpointRelationCoverageV1],
        capacity: usize,
    ) -> usize {
        let mut size =
            capacity.saturating_mul(std::mem::size_of::<sp::RuntimeCheckpointRelationCoverageV1>());
        for relation in relations {
            add(
                &mut size,
                relation
                    .relation_id
                    .capacity()
                    .saturating_add(relation.relation_version.capacity())
                    .saturating_add(relation.schema_fingerprint.capacity())
                    .saturating_add(
                        relation.partitions.capacity()
                            * std::mem::size_of::<sp::RuntimeCheckpointPartitionCoverageV1>(),
                    )
                    .saturating_add(relation.partitions.len() * 128)
                    .saturating_add(
                        relation
                            .partitions
                            .iter()
                            .map(|part| part.stream_id.capacity())
                            .sum::<usize>(),
                    ),
            );
        }
        size
    }
    fn coverage(value: &sp::RuntimeCheckpointInputCoverageV1) -> usize {
        std::mem::size_of_val(value)
            .saturating_add(value.plan_hash.capacity())
            .saturating_add(relation_coverage_weight(
                &value.relations,
                value.relations.capacity(),
            ))
    }
    fn causal_cut(value: &sp::CausalCutV1) -> usize {
        let mut size = std::mem::size_of_val(value).saturating_add(
            value.direct_view_cursors.capacity() * std::mem::size_of::<sp::CausalViewCursorV1>(),
        );
        if let Some(proof) = &value.no_input {
            for capacity in [
                proof.tenant_id.capacity(),
                proof.program_id.capacity(),
                proof.view_id.capacity(),
                proof.plan_hash.capacity(),
                proof.output_schema_hash.capacity(),
                proof.checkpoint_content_hash.capacity(),
            ] {
                add(&mut size, capacity);
            }
        }
        add(
            &mut size,
            relation_coverage_weight(
                &value.direct_source_frontiers,
                value.direct_source_frontiers.capacity(),
            ),
        );
        for cursor in &value.direct_view_cursors {
            add(
                &mut size,
                cursor.input_edge.capacity()
                    + cursor.producer_tenant_id.capacity()
                    + cursor.producer_program_id.capacity()
                    + cursor.producer_view_id.capacity()
                    + cursor.output_stream.capacity()
                    + cursor.commit_digest.capacity(),
            );
        }
        size
    }

    let mut size = std::mem::size_of_val(record)
        .saturating_add(record.record_kind.capacity())
        .saturating_add(record.view_id.capacity())
        .saturating_add(record.checkpoint_key.capacity())
        .saturating_add(record.manifest_hash.capacity());
    if let Some(pointer) = &record.previous_checkpoint {
        add(&mut size, std::mem::size_of_val(pointer));
        for text in [
            &pointer.tenant_id,
            &pointer.program_id,
            &pointer.view_id,
            &pointer.checkpoint_key,
            &pointer.content_hash,
            &pointer.manifest_hash,
            &pointer.plan_hash,
            &pointer.coverage_hash,
            &pointer.previous_checkpoint_key,
            &pointer.previous_manifest_hash,
        ] {
            add(&mut size, text.capacity());
        }
        add(
            &mut size,
            strings(
                &pointer.output_manifest_refs,
                pointer.output_manifest_refs.capacity(),
            ),
        );
        if let Some(value) = &pointer.input_coverage {
            add(&mut size, coverage(value));
        }
        if let Some(value) = &pointer.published_input_bootstrap {
            add(&mut size, bootstrap_weight(value));
        }
        if let Some(proof) = &pointer.no_input_cut {
            for capacity in [
                proof.tenant_id.capacity(),
                proof.program_id.capacity(),
                proof.view_id.capacity(),
                proof.plan_hash.capacity(),
                proof.output_schema_hash.capacity(),
                proof.checkpoint_content_hash.capacity(),
            ] {
                add(&mut size, capacity);
            }
        }
    }
    let checkpoint = &record.checkpoint;
    let identity = &checkpoint.identity;
    add(
        &mut size,
        std::mem::size_of_val(checkpoint)
            .saturating_add(std::mem::size_of_val(identity))
            .saturating_add(identity.tenant_id.capacity())
            .saturating_add(identity.program_id.capacity())
            .saturating_add(strings(&identity.view_ids, identity.view_ids.capacity()))
            .saturating_add(identity.sql_hash.capacity())
            .saturating_add(identity.input_catalog_hash.capacity())
            .saturating_add(identity.output_schema_hash.capacity())
            .saturating_add(identity.planner_identity.capacity())
            .saturating_add(identity.runtime_compatibility.capacity())
            .saturating_add(identity.checkpoint_codec_identity.capacity())
            .saturating_add(match &identity.native_code_policy {
                sp::NativeCodePolicy::DisabledNoExternalDependencies => 0,
                sp::NativeCodePolicy::NativeCodeOrExternalDependenciesPresent { reason } => {
                    reason.capacity()
                }
            })
            .saturating_add(
                identity.builtin_runtime_identities.capacity()
                    * std::mem::size_of::<sp::BuiltinRuntimeIdentity>(),
            )
            .saturating_add(
                identity
                    .builtin_runtime_identities
                    .iter()
                    .map(|item| item.name.capacity() + item.version.capacity())
                    .sum::<usize>(),
            )
            .saturating_add(strings(
                &identity.runtime_capabilities,
                identity.runtime_capabilities.capacity(),
            ))
            .saturating_add(
                checkpoint.input_frontiers.capacity() * std::mem::size_of::<sp::RelationFrontier>(),
            )
            .saturating_add(
                checkpoint
                    .input_frontiers
                    .iter()
                    .map(frontier)
                    .sum::<usize>(),
            )
            .saturating_add(
                checkpoint.input_event_time_frontiers.capacity()
                    * std::mem::size_of::<sp::InputEventTimeFrontier>(),
            )
            .saturating_add(
                checkpoint
                    .input_event_time_frontiers
                    .iter()
                    .map(event_frontier)
                    .sum::<usize>(),
            )
            .saturating_add(
                checkpoint.output_frontiers.capacity() * std::mem::size_of::<sp::ViewFrontier>(),
            )
            .saturating_add(
                checkpoint
                    .output_frontiers
                    .iter()
                    .map(|item| item.view_id.capacity())
                    .sum::<usize>(),
            )
            .saturating_add(checkpoint.checkpoint_codec_identity.capacity())
            .saturating_add(checkpoint.state_root.object_key.capacity())
            .saturating_add(checkpoint.state_root.content_hash.capacity())
            .saturating_add(strings(
                &checkpoint.output_manifest_refs,
                checkpoint.output_manifest_refs.capacity(),
            )),
    );
    if let Some(payload) = &checkpoint.state_payload {
        add(
            &mut size,
            std::mem::size_of_val(payload)
                .saturating_add(payload.codec_identity.capacity())
                .saturating_add(payload.payload.allocated_retained_bytes()),
        );
    }
    if let Some(value) = &checkpoint.input_coverage {
        add(&mut size, coverage(value));
    }
    if let Some(value) = &checkpoint.causal_cut {
        add(&mut size, causal_cut(value));
    }
    add(
        &mut size,
        record.replay_checkpoints.capacity() * std::mem::size_of::<ReplayCheckpoint>(),
    );
    for replay in &record.replay_checkpoints {
        add(
            &mut size,
            std::mem::size_of_val(replay) + replay.stream_id.capacity(),
        );
        add(
            &mut size,
            replay
                .relation_id
                .as_ref()
                .map_or(0, |value| value.capacity())
                + replay
                    .relation_version
                    .as_ref()
                    .map_or(0, |value| value.capacity()),
        );
    }
    if let Some(demand) = &record.demand_materialization {
        add(
            &mut size,
            std::mem::size_of_val(demand)
                .saturating_add(demand.spec_hash.capacity())
                .saturating_add(demand.plan_hash.capacity())
                .saturating_add(demand.output_schema_hash.capacity())
                .saturating_add(
                    demand
                        .event_time_replay_id
                        .as_ref()
                        .map_or(0, |value| value.capacity()),
                )
                .saturating_add(
                    demand.event_time_output_readiness.capacity()
                        * std::mem::size_of::<sp::InputEventTimeFrontier>(),
                )
                .saturating_add(
                    demand
                        .event_time_output_readiness
                        .iter()
                        .map(event_frontier)
                        .sum::<usize>(),
                )
                .saturating_add(
                    demand.artifacts.len()
                        * map_entry::<String, demand_materialization::DemandArtifactProgress>(),
                )
                .saturating_add(
                    demand.certificates.capacity()
                        * std::mem::size_of::<demand_materialization::DemandCertificate>(),
                ),
        );
        for (key, artifact) in &demand.artifacts {
            add(
                &mut size,
                key.capacity()
                    + artifact.artifact_key.capacity()
                    + artifact.artifact_hash.capacity()
                    + processed_spans_weight(&artifact.applied)
                    + artifact.inspected.len()
                        * map_entry::<String, velorix_core::processed_spans::ProcessedSpans>(),
            );
            for (scope, spans) in &artifact.inspected {
                add(&mut size, scope.capacity() + processed_spans_weight(spans));
            }
            if let Some(watermark) = &artifact.source_watermark {
                add(&mut size, std::mem::size_of_val(watermark));
                if let Some(value) = &watermark.watermark {
                    add(
                        &mut size,
                        std::mem::size_of_val(value)
                            + value.stream_id.capacity()
                            + value.event_time_column_id.capacity(),
                    );
                }
            }
        }
        for certificate in &demand.certificates {
            add(
                &mut size,
                certificate
                    .scope_sql
                    .as_ref()
                    .map_or(0, |value| value.capacity())
                    + certificate.scope_hash.capacity()
                    + certificate.captured_cut_hash.capacity(),
            );
        }
    }
    if let Some(value) = &record.published_input_bootstrap {
        add(&mut size, bootstrap_weight(value));
    }
    if let Some(dc) = &record.delta_checkpoint {
        add(
            &mut size,
            std::mem::size_of_val(dc)
                .saturating_add(dc.base_checkpoint_key.capacity())
                .saturating_add(dc.base_state_payload_key.capacity())
                .saturating_add(dc.base_state_content_hash.capacity())
                .saturating_add(dc.idempotency_key.capacity())
                .saturating_add(
                    dc.input_batches
                        .iter()
                        .map(|b| {
                            std::mem::size_of_val(b)
                                .saturating_add(b.relation_id.capacity())
                                .saturating_add(b.relation_version.capacity())
                                .saturating_add(b.stream_id.capacity())
                                .saturating_add(b.schema_fingerprint.capacity())
                                .saturating_add(b.batches_ipc.capacity())
                        })
                        .sum::<usize>(),
                ),
        );
    }
    if let Some(manifest) = record.inline_output_manifest.as_deref() {
        add(
            &mut size,
            std::mem::size_of_val(manifest)
                .saturating_add(manifest.record_kind.capacity())
                .saturating_add(manifest.tenant_id.capacity())
                .saturating_add(manifest.program_id.capacity())
                .saturating_add(manifest.view_id.capacity())
                .saturating_add(manifest.checkpoint_key.capacity())
                .saturating_add(manifest.checkpoint_content_hash.capacity())
                .saturating_add(manifest.output_content_hash.capacity())
                .saturating_add(manifest.output_encoding.capacity())
                .saturating_add(
                    manifest.pages.capacity() * std::mem::size_of::<StandingRuntimeOutputPageRef>(),
                )
                .saturating_add(
                    serde_json::to_vec(&manifest.published_output).map_or(0, |v| v.len()),
                ),
        );
    }
    for list in [
        record.inline_output_deltas.as_deref(),
        record.inline_output_pages.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        add(
            &mut size,
            list.len()
                .saturating_mul(std::mem::size_of::<InlineArtifactBytesV1>())
                .saturating_add(
                    list.iter()
                        .map(|item| {
                            item.object_key
                                .capacity()
                                .saturating_add(item.bytes.capacity())
                        })
                        .sum::<usize>(),
                ),
        );
    }
    Some(size)
}

fn processed_spans_weight(spans: &velorix_core::processed_spans::ProcessedSpans) -> usize {
    std::mem::size_of_val(spans).saturating_add(spans.allocated_span_bytes())
}

fn bootstrap_weight(
    value: &velorix_control::meta_admin::PublishedInputBootstrapProgressV1,
) -> usize {
    use velorix_core::standing_program::CausalViewCursorV1;
    let mut size = std::mem::size_of_val(value)
        .saturating_add(value.plan_hash.capacity())
        .saturating_add(
            value.inputs.capacity()
                * std::mem::size_of::<velorix_control::meta_admin::PublishedInputBootstrapCursorV1>(
                ),
        );
    for input in &value.inputs {
        let cursor: &CausalViewCursorV1 = &input.captured_cursor;
        size = size
            .saturating_add(input.input_edge.capacity())
            .saturating_add(input.output_manifest_ref.capacity())
            .saturating_add(input.output_manifest_hash.capacity())
            .saturating_add(input.output_schema_hash.capacity())
            .saturating_add(cursor.input_edge.capacity())
            .saturating_add(cursor.producer_tenant_id.capacity())
            .saturating_add(cursor.producer_program_id.capacity())
            .saturating_add(cursor.producer_view_id.capacity())
            .saturating_add(cursor.output_stream.capacity())
            .saturating_add(cursor.commit_digest.capacity());
    }
    size
}

fn decode_checkpoint_cache_record(
    path: &str,
    content_hash: &str,
    bytes: &[u8],
) -> Result<StandingRuntimeCheckpointRecord, ApiError> {
    let (_, parts) = ObjectKey::parse_standing_runtime_checkpoint(path.to_string())
        .map_err(ApiError::bad_request)?;
    let record = standing_runtime_checkpoint_record_from_slice(bytes)
        .map_err(|error| ApiError::bad_request(error.to_string()))?;
    if record.checkpoint.identity.tenant_id != parts.tenant_id
        || record.checkpoint.identity.program_id != parts.program_id
        || record.view_id != parts.view_id
        || record.checkpoint.logical_epoch != parts.logical_epoch
        || record.checkpoint.state_root.content_hash != content_hash
    {
        return Err(ApiError::bad_request(
            "checkpoint cache record does not match its immutable object key",
        ));
    }
    Ok(record)
}

pub(super) fn checkpoint_read_cache_key(
    state: &ApiState,
    path: &ObjectPath,
) -> Result<materialized_read_cache::MaterializedReadCacheKey, ApiError> {
    // shortcut: LIST discovery and its initial GET lack a fresh pointer commitment; keep them live until authoritative metadata replaces discovery.
    let raw = path.as_ref();
    let raw_name = raw.rsplit('/').next().unwrap_or(raw);
    let fragment = raw_name.split_once(".fragment-");
    let fragment_hash =
        fragment.and_then(|(_, suffix)| suffix.rsplit_once('-').map(|(_, hash)| hash.to_string()));
    let (output_id, content_hash, checkpoint_epoch, codec) = if let Ok((_, p)) =
        ObjectKey::parse_standing_runtime_checkpoint(raw.to_string())
    {
        (
            p.view_id,
            p.content_hash,
            p.logical_epoch,
            "velorix-arrow-ipc-zstd3-v1",
        )
    } else if let Ok((_, p)) = ObjectKey::parse_standing_runtime_output_delta(raw.to_string()) {
        (
            p.view_id,
            p.delta_content_hash,
            p.logical_epoch,
            "velorix-output-delta-arrow-v1",
        )
    } else if let Ok((_, p)) = ObjectKey::parse_standing_runtime_output_manifest(raw.to_string()) {
        (
            p.view_id,
            p.output_content_hash,
            p.logical_epoch,
            "velorix-output-manifest-json-v1",
        )
    } else if let Ok((_, p)) = ObjectKey::parse_standing_runtime_output_page(raw.to_string()) {
        (
            p.view_id,
            p.page_content_hash,
            p.logical_epoch,
            "velorix-output-page-arrow-v1",
        )
    } else {
        let root = fragment.map_or(raw, |(base, _)| {
            &raw[..raw.len() - raw_name.len() + base.len()]
        });
        let (_, p) = ObjectKey::parse_standing_runtime_state_payload(root.to_string())
            .map_err(ApiError::bad_request)?;
        (
            p.view_id,
            fragment_hash.unwrap_or(p.state_content_hash),
            p.logical_epoch,
            "checkpoint-arrow-zstd-v2",
        )
    };
    Ok(materialized_read_cache::MaterializedReadCacheKey {
        store_id: state.materialized_read_cache_store_id().to_string(),
        namespace: state.materialized_read_cache_namespace().to_string(),
        tenant_id: String::new(),
        program_id: String::new(),
        output_id,
        object_path: raw.to_string(),
        content_hash,
        codec: codec.into(),
        checkpoint_epoch,
        root_hash: String::new(),
    })
}

pub(super) fn checkpoint_cache_bytes_match(
    state: &ApiState,
    path: &str,
    content_hash: &str,
    bytes: &[u8],
) -> bool {
    if path
        .rsplit('/')
        .next()
        .is_some_and(|name| name.contains(".fragment-"))
    {
        return stable_bytes_hash(bytes) == content_hash;
    }
    if path.ends_with(".state-payload.arrow") {
        if let Ok(record) =
            checkpoint_arrow::decode(bytes, state.max_standing_runtime_state_payload_bytes)
        {
            return ObjectKey::parse_standing_runtime_state_payload(path.to_string()).is_ok_and(
                |(key, _)| {
                    validate_standing_runtime_state_payload_record(&key, &record).is_ok()
                        && record.state_content_hash == content_hash
                },
            );
        }
        return ObjectKey::parse_standing_runtime_state_payload(path.to_string())
            .ok()
            .is_some_and(|(key, _)| {
                checkpoint_fragments::validate_manifest(state, &key, bytes)
                    .is_ok_and(|manifest| manifest.is_some())
            });
    }
    if path.ends_with(".checkpoint.arrow") {
        return standing_runtime_checkpoint_record_from_slice(bytes)
            .ok()
            .is_some_and(|record| record.checkpoint.state_root.content_hash == content_hash);
    }
    if path.ends_with(".output-delta.arrow") {
        return output_delta_record::decode(bytes, state.max_standing_runtime_state_payload_bytes)
            .ok()
            .is_some_and(|record| record.delta_content_hash == content_hash);
    }
    if path.ends_with(".output-manifest.json") {
        return serde_json::from_slice::<StandingRuntimeOutputManifestRecord>(bytes)
            .ok()
            .is_some_and(|record| record.output_content_hash == content_hash);
    }
    stable_bytes_hash(bytes) == content_hash
}

pub(super) async fn cached_checkpoint_size(state: &ApiState, path: &ObjectPath) -> Option<u64> {
    let cache = state.materialized_read_cache.as_ref()?;
    let key = checkpoint_read_cache_key(state, path).ok()?;
    let hash = key.content_hash.clone();
    let object_path = path.to_string();
    cache
        .get(&key, |bytes| {
            if checkpoint_cache_bytes_match(state, &object_path, &hash, bytes) {
                Ok(())
            } else {
                Err(())
            }
        })
        .await
        .map(|bytes| bytes.len() as u64)
}

async fn read_object_bytes_bounded_uncached(
    state: &ApiState,
    path: &ObjectPath,
    max_bytes: Option<u64>,
) -> Result<Vec<u8>, ApiError> {
    use futures::StreamExt;
    let result = state.store.get(path).await.map_err(ApiError::internal)?;
    if max_bytes.is_some_and(|limit| result.meta.size > limit) {
        return Err(ApiError::bad_request(
            "native read exceeds query scan or memory byte budget",
        ));
    }
    let mut stream = result.into_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(ApiError::internal)?;
        let length = bytes
            .len()
            .checked_add(chunk.len())
            .ok_or_else(|| ApiError::bad_request("native read byte count overflow"))?;
        if max_bytes.is_some_and(|limit| length as u64 > limit) {
            return Err(ApiError::bad_request(
                "native read exceeds query scan or memory byte budget",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

pub(super) async fn read_standing_runtime_output_delta_record(
    state: &ApiState,
    output_ref: &str,
    view_id: &str,
) -> Result<(ObjectKey, StandingRuntimeOutputDeltaRecord), ApiError> {
    let output_delta_key = output_ref
        .strip_prefix(STANDING_RUNTIME_OUTPUT_DELTA_REF_PREFIX)
        .or_else(|| output_ref.strip_prefix(STANDING_RUNTIME_OUTPUT_COMMIT_REF_PREFIX))
        .ok_or_else(|| {
            ApiError::bad_request(format!(
                "unsupported standing runtime checkpoint output delta ref for view `{view_id}`"
            ))
        })?;
    let bytes = read_object_bytes_bounded(
        state,
        &ObjectPath::from(output_delta_key.to_string()),
        Some(state.max_standing_runtime_expansion_bytes as u64),
    )
    .await?;
    let output_delta_key = output_delta_key.to_string();
    if let Some((cached_record, _cached_delta)) = state
        .parsed_output_delta_cache
        .get(&output_delta_key, &bytes)
    {
        let (key, _) = ObjectKey::parse_standing_runtime_output_delta(output_delta_key)
            .map_err(ApiError::bad_request)?;
        return Ok((key, (*cached_record).clone()));
    }
    let cache = state.parsed_output_delta_cache.clone();
    let max_state_bytes = state.max_standing_runtime_state_payload_bytes;
    tokio::task::spawn_blocking(move || {
        let (_, parts) = ObjectKey::parse_standing_runtime_output_delta(output_delta_key.clone())
            .map_err(ApiError::bad_request)?;
        let decode_timer = CursorPhaseTimer::new(
            &parts.view_id,
            parts.logical_epoch,
            &format!("commit_arrow_decode_bytes_{}", bytes.len()),
        );
        let record = output_delta_record::decode(&bytes, max_state_bytes)?;
        drop(decode_timer);
        let (key, _) = ObjectKey::parse_standing_runtime_output_delta(output_delta_key.clone())
            .map_err(ApiError::bad_request)?;
        validate_standing_runtime_output_delta_record(&key, &record)?;
        if let Ok(parsed_delta) = serde_json::from_value::<DeltaBatch>(record.output_delta.clone())
        {
            cache.insert(
                output_delta_key,
                &bytes,
                Arc::new(record.clone()),
                Arc::new(parsed_delta),
            );
        }
        Ok((key, record))
    })
    .await
    .map_err(ApiError::internal)?
}

pub(super) fn validate_standing_runtime_output_manifest_record(
    key: &ObjectKey,
    record: &StandingRuntimeOutputManifestRecord,
) -> Result<(), ApiError> {
    if materialized_output_pages::is_materialized_codec(&record.output_encoding) {
        return materialized_output_pages::validate_manifest(key, record);
    }
    let bytes = serde_json::to_vec(&record.published_output)
        .map_err(|source| ApiError::internal(source.to_string()))?;
    let hash = stable_bytes_hash(&bytes);
    let count = standing_runtime_published_output_row_count(&record.published_output)?;
    validate_standing_runtime_output_manifest_record_with_summary(key, record, &hash, count)
}

fn validate_standing_runtime_output_manifest_record_with_summary(
    key: &ObjectKey,
    record: &StandingRuntimeOutputManifestRecord,
    actual_output_hash: &str,
    output_row_count: usize,
) -> Result<(), ApiError> {
    if record.schema_version != 1 || record.record_kind != "standing_runtime_output_manifest_v1" {
        return Err(ApiError::bad_request(format!(
            "standing runtime output manifest record identity mismatch for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    if record.output_encoding != materialized_output_pages::GENERIC_ARROW_CODEC
        || record.source_kind != "standing_runtime_checkpoint_published_output"
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime output manifest codec/source mismatch for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    let (_, parts) = ObjectKey::parse_standing_runtime_output_manifest(key.as_str().to_string())
        .map_err(ApiError::bad_request)?;
    if record.pages.is_empty() {
        return Err(ApiError::bad_request(format!(
            "standing runtime output manifest has no page index for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    let mut page_indexes = BTreeSet::new();
    let mut indexed_row_count = 0usize;
    for page in &record.pages {
        validate_standing_runtime_output_page_ref(page, &record.view_id)?;
        if page.is_reused_cow() {
            return Err(ApiError::bad_request(format!(
                "legacy output manifest does not support CoW reused pages for `{}/{}/{}`",
                record.tenant_id, record.program_id, record.view_id
            )));
        }
        if !page_indexes.insert(page.page_index) {
            return Err(ApiError::bad_request(format!(
                "duplicate standing runtime output page index for `{}/{}/{}`",
                record.tenant_id, record.program_id, record.view_id
            )));
        }
        let (_, page_parts) = ObjectKey::parse_standing_runtime_output_page(page.page_key.clone())
            .map_err(ApiError::bad_request)?;
        if page_parts.tenant_id != record.tenant_id
            || page_parts.program_id != record.program_id
            || page_parts.view_id != record.view_id
            || page_parts.logical_epoch != record.logical_epoch
            || page_parts.page_index != page.page_index
            || page_parts.page_content_hash != page.page_content_hash
        {
            return Err(ApiError::bad_request(format!(
                "standing runtime output page ref mismatch for `{}/{}/{}`",
                record.tenant_id, record.program_id, record.view_id
            )));
        }
        indexed_row_count = indexed_row_count
            .checked_add(page.row_count)
            .ok_or_else(|| ApiError::bad_request("standing runtime output page row overflow"))?;
    }
    if parts.tenant_id != record.tenant_id
        || parts.program_id != record.program_id
        || parts.view_id != record.view_id
        || parts.logical_epoch != record.logical_epoch
        || parts.output_content_hash != record.output_content_hash
        || record.output_content_hash != actual_output_hash
        || record.output_row_count != output_row_count
        || indexed_row_count != record.output_row_count
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime output manifest key/body mismatch for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    Ok(())
}

pub(super) fn validate_standing_runtime_output_delta_record(
    key: &ObjectKey,
    record: &StandingRuntimeOutputDeltaRecord,
) -> Result<(), ApiError> {
    let is_legacy_delta =
        record.schema_version == 1 && record.record_kind == "standing_runtime_output_delta_v1";
    let is_producer_commit = record.schema_version == 2
        && record.record_kind == "standing_runtime_output_commit_v1"
        && record.producer_commit.is_some();
    if !is_legacy_delta && !is_producer_commit {
        return Err(ApiError::bad_request(format!(
            "standing runtime output delta record identity mismatch for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    if record.delta_encoding != "velorix-arrow-ipc-zstd3-v1"
        || (is_legacy_delta && record.source_kind != "standing_runtime_epoch_output_delta")
        || (is_producer_commit && record.source_kind != "standing_runtime_epoch_output_commit")
        || record.schema_fingerprint.is_empty()
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime output delta codec/source mismatch for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    let (_, parts) = ObjectKey::parse_standing_runtime_output_delta(key.as_str().to_string())
        .map_err(ApiError::bad_request)?;
    let hash_timer = CursorPhaseTimer::new(
        &record.view_id,
        record.logical_epoch,
        "commit_delta_serialize_hash",
    );
    let delta_bytes = serde_json::to_vec(&record.output_delta)
        .map_err(|source| ApiError::internal(source.to_string()))?;
    let actual_delta_hash = stable_bytes_hash(&delta_bytes);
    drop(hash_timer);
    let decode_timer = CursorPhaseTimer::new(
        &record.view_id,
        record.logical_epoch,
        "commit_delta_typed_decode",
    );
    let output_delta: DeltaBatch = serde_json::from_value(record.output_delta.clone())
        .map_err(|source| ApiError::bad_request(source.to_string()))?;
    drop(decode_timer);
    let count_timer = CursorPhaseTimer::new(
        &record.view_id,
        record.logical_epoch,
        "commit_delta_signed_consolidation_count",
    );
    let delta_row_count = output_delta
        .net_row_count()
        .map_err(|_| ApiError::bad_request("standing runtime output delta is malformed"))?;
    drop(count_timer);
    if parts.tenant_id != record.tenant_id
        || parts.program_id != record.program_id
        || parts.view_id != record.view_id
        || parts.logical_epoch != record.logical_epoch
        || parts.delta_content_hash != record.delta_content_hash
        || actual_delta_hash != record.delta_content_hash
        || delta_row_count != record.delta_row_count
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime output delta key/body mismatch for `{}/{}/{}` (body_hash_matches={}, key_hash_matches={}, row_count_matches={})",
            record.tenant_id,
            record.program_id,
            record.view_id,
            actual_delta_hash == record.delta_content_hash,
            parts.delta_content_hash == record.delta_content_hash,
            delta_row_count == record.delta_row_count
        )));
    }
    if is_legacy_delta && record.producer_commit.is_some() {
        return Err(ApiError::bad_request(format!(
            "legacy standing runtime output delta carries a producer commit for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    if let Some(commit) = &record.producer_commit {
        validate_standing_runtime_producer_commit_v1(record, commit)?;
    }
    Ok(())
}

fn validate_standing_runtime_producer_commit_v1(
    record: &StandingRuntimeOutputDeltaRecord,
    commit: &StandingRuntimeProducerCommitV1,
) -> Result<(), ApiError> {
    let (_, checkpoint_parts) =
        ObjectKey::parse_standing_runtime_checkpoint(commit.checkpoint_key.clone())
            .map_err(ApiError::bad_request)?;
    let expected_stream_prefix = format!(
        "view/{}/generation/{}/output/",
        record.view_id, commit.producer_view_generation
    );
    let digest_input = StandingRuntimeProducerCommitDigestInputV1 {
        schema_version: commit.schema_version,
        tenant_id: &record.tenant_id,
        program_id: &record.program_id,
        view_id: &record.view_id,
        logical_epoch: record.logical_epoch,
        producer_view_generation: commit.producer_view_generation,
        producer_plan_hash: &commit.producer_plan_hash,
        output_stream_id: &commit.output_stream_id,
        output_schema_hash: &commit.output_schema_hash,
        key_descriptor_hash: &commit.key_descriptor_hash,
        delta_codec_identity: &commit.delta_codec_identity,
        frontier_kind: &commit.frontier_kind,
        schema_fingerprint: &record.schema_fingerprint,
        delta_content_hash: &record.delta_content_hash,
        checkpoint_key: &commit.checkpoint_key,
        checkpoint_content_hash: &commit.checkpoint_content_hash,
        causal_cut_digest: &commit.causal_cut_digest,
        output_event_time_watermarks: &commit.output_event_time_watermarks,
    };
    let digest_bytes = serde_json::to_vec(&digest_input)
        .map_err(|source| ApiError::internal(source.to_string()))?;
    let actual_commit_digest = stable_bytes_hash(&digest_bytes);
    if commit.schema_version != 1
        || commit.producer_view_generation == 0
        || commit.producer_plan_hash.trim().is_empty()
        || !commit.output_stream_id.starts_with(&expected_stream_prefix)
        || commit.delta_codec_identity != "velorix-published-relation-delta-v1"
        || commit.frontier_kind != "producer_commit_epoch"
        || checkpoint_parts.tenant_id != record.tenant_id
        || checkpoint_parts.program_id != record.program_id
        || checkpoint_parts.view_id != record.view_id
        || checkpoint_parts.logical_epoch != record.logical_epoch
        || checkpoint_parts.content_hash != commit.checkpoint_content_hash
        || commit.producer_commit_digest != actual_commit_digest
        || commit.output_event_time_watermarks != record.output_event_time_watermarks
        || !is_sha256_identity(&commit.output_schema_hash)
        || !is_sha256_identity(&commit.key_descriptor_hash)
        || !is_sha256_identity(&commit.causal_cut_digest)
        || !is_sha256_identity(&commit.producer_commit_digest)
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime producer commit mismatch for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    Ok(())
}

pub(super) fn is_sha256_identity(value: &str) -> bool {
    value
        .strip_prefix("sha256:")
        .is_some_and(|hex| hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()))
}

pub(super) fn validate_standing_runtime_state_payload_record(
    key: &ObjectKey,
    record: &StandingRuntimeStatePayloadRecord,
) -> Result<(), ApiError> {
    if record.schema_version != 1 || record.record_kind != "standing_runtime_state_payload_v1" {
        return Err(ApiError::bad_request(format!(
            "standing runtime state payload record identity mismatch for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    if record.source_kind != "standing_runtime_checkpoint_state_payload"
        || record.payload.codec_identity != record.checkpoint_codec_identity
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime state payload codec/source mismatch for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    let (_, parts) = ObjectKey::parse_standing_runtime_state_payload(key.as_str().to_string())
        .map_err(ApiError::bad_request)?;
    let actual_state_hash = stable_bytes_hash(record.payload.payload.as_bytes());
    if parts.tenant_id != record.tenant_id
        || parts.program_id != record.program_id
        || parts.view_id != record.view_id
        || parts.logical_epoch != record.logical_epoch
        || parts.state_content_hash != record.state_content_hash
        || record.state_content_hash != actual_state_hash
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime state payload key/body mismatch for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    Ok(())
}

pub(super) fn validate_standing_runtime_output_page_ref(
    page: &StandingRuntimeOutputPageRef,
    view_id: &str,
) -> Result<(), ApiError> {
    if page.output_encoding != materialized_output_pages::GENERIC_ARROW_CODEC
        && !materialized_output_pages::is_materialized_codec(&page.output_encoding)
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime output page codec mismatch for view `{view_id}`"
        )));
    }
    ObjectKey::parse_standing_runtime_output_page(page.page_key.clone())
        .map_err(ApiError::bad_request)?;
    Ok(())
}

pub(super) fn validate_standing_runtime_output_page_record(
    key: &ObjectKey,
    record: &StandingRuntimeOutputPageRecord,
) -> Result<(), ApiError> {
    if materialized_output_pages::is_materialized_codec(&record.output_encoding) {
        return materialized_output_pages::validate_page(key, record);
    }
    let bytes = serde_json::to_vec(&record.published_output)
        .map_err(|source| ApiError::internal(source.to_string()))?;
    let hash = stable_bytes_hash(&bytes);
    let count = standing_runtime_published_output_row_count(&record.published_output)?;
    validate_standing_runtime_output_page_record_with_summary(key, record, &hash, count)
}

fn validate_standing_runtime_output_page_record_with_summary(
    key: &ObjectKey,
    record: &StandingRuntimeOutputPageRecord,
    actual_page_hash: &str,
    row_count: usize,
) -> Result<(), ApiError> {
    if record.schema_version != 1 || record.record_kind != "standing_runtime_output_page_v1" {
        return Err(ApiError::bad_request(format!(
            "standing runtime output page record identity mismatch for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    if record.output_encoding != materialized_output_pages::GENERIC_ARROW_CODEC
        || record.source_kind != "standing_runtime_checkpoint_published_output"
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime output page codec/source mismatch for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    let (_, parts) = ObjectKey::parse_standing_runtime_output_page(key.as_str().to_string())
        .map_err(ApiError::bad_request)?;
    if parts.tenant_id != record.tenant_id
        || parts.program_id != record.program_id
        || parts.view_id != record.view_id
        || parts.logical_epoch != record.logical_epoch
        || parts.page_index != record.page_index
        || parts.page_content_hash != record.page_content_hash
        || record.page_content_hash != actual_page_hash
        || record.row_count != row_count
    {
        return Err(ApiError::bad_request(format!(
            "standing runtime output page key/body mismatch for `{}/{}/{}`",
            record.tenant_id, record.program_id, record.view_id
        )));
    }
    Ok(())
}

pub(super) fn validate_standing_runtime_checkpoint_replay_frontiers(
    record: &StandingRuntimeCheckpointRecord,
) -> Result<(), ApiError> {
    if record.checkpoint.state_payload.is_none() {
        return Ok(());
    }

    // A checkpoint before any source partition exists has no replay coverage.
    // Keep rejecting replay claims without a corresponding input frontier.
    if record.checkpoint.input_frontiers.is_empty() && record.replay_checkpoints.is_empty() {
        return Ok(());
    }

    let legacy_checkpoint_input_frontier = record
        .checkpoint
        .input_frontiers
        .iter()
        .map(|frontier| frontier.committed_offset_exclusive)
        .max()
        .ok_or_else(|| {
            ApiError::bad_request(format!(
                "standing runtime checkpoint has no input frontier for view `{}`",
                record.view_id
            ))
        })?;
    let mut input_frontiers_by_relation = BTreeMap::new();
    for frontier in &record.checkpoint.input_frontiers {
        let key = (
            frontier.relation_id.as_str(),
            frontier.relation_version.as_str(),
            frontier.stream_id.as_str(),
            frontier.partition_id,
        );
        if input_frontiers_by_relation
            .insert(key, frontier.committed_offset_exclusive)
            .is_some()
        {
            return Err(ApiError::bad_request(format!(
                "duplicate standing runtime checkpoint input frontier for view `{}` relation={} version={} stream={} partition={}",
                record.view_id,
                frontier.relation_id,
                frontier.relation_version,
                frontier.stream_id,
                frontier.partition_id
            )));
        }
    }
    let mut seen = BTreeSet::new();
    for replay in &record.replay_checkpoints {
        if !seen.insert((
            replay.stream_id.as_str(),
            replay.partition_id,
            replay.relation_id.as_deref(),
            replay.relation_version.as_deref(),
        )) {
            return Err(ApiError::bad_request(format!(
                "duplicate standing runtime checkpoint replay frontier for view `{}` stream={} partition={}",
                record.view_id, replay.stream_id, replay.partition_id
            )));
        }
        match (
            replay.relation_id.as_deref(),
            replay.relation_version.as_deref(),
        ) {
            (Some(relation_id), Some(relation_version)) => {
                let Some(checkpoint_input_frontier) = input_frontiers_by_relation
                    .get(&(
                        relation_id,
                        relation_version,
                        replay.stream_id.as_str(),
                        replay.partition_id,
                    ))
                    .or_else(|| {
                        input_frontiers_by_relation.get(&(relation_id, relation_version, "", 0))
                    })
                else {
                    continue;
                };
                if replay.end_offset_exclusive > *checkpoint_input_frontier {
                    return Err(ApiError::bad_request(format!(
                        "standing runtime checkpoint replay frontier is ahead of checkpoint input frontier for view `{}` relation={} version={} stream={} partition={} replay_end={} checkpoint_end={}",
                        record.view_id,
                        relation_id,
                        relation_version,
                        replay.stream_id,
                        replay.partition_id,
                        replay.end_offset_exclusive,
                        checkpoint_input_frontier
                    )));
                }
            }
            (None, None) if record.checkpoint.input_frontiers.len() == 1 => {
                if replay.end_offset_exclusive > legacy_checkpoint_input_frontier {
                    return Err(ApiError::bad_request(format!(
                        "standing runtime checkpoint replay frontier is ahead of checkpoint input frontier for view `{}` stream={} partition={} replay_end={} checkpoint_end={}",
                        record.view_id,
                        replay.stream_id,
                        replay.partition_id,
                        replay.end_offset_exclusive,
                        legacy_checkpoint_input_frontier
                    )));
                }
            }
            (None, None) => {
                return Err(ApiError::bad_request(format!(
                    "standing runtime checkpoint replay frontier lacks relation metadata for multi-relation view `{}` stream={} partition={}",
                    record.view_id, replay.stream_id, replay.partition_id
                )));
            }
            _ => {
                return Err(ApiError::bad_request(format!(
                    "standing runtime checkpoint replay frontier has partial relation metadata for view `{}` stream={} partition={}",
                    record.view_id, replay.stream_id, replay.partition_id
                )));
            }
        }
    }

    Ok(())
}

pub(super) fn merged_standing_runtime_replay_checkpoints(
    previous_record: Option<&StandingRuntimeCheckpointRecord>,
    replay_checkpoints_to_merge: Vec<ReplayCheckpoint>,
) -> Vec<ReplayCheckpoint> {
    let mut replay_checkpoints = previous_record
        .map(|record| record.replay_checkpoints.clone())
        .unwrap_or_default();
    for replay_checkpoint in replay_checkpoints_to_merge {
        if let Some(existing) = replay_checkpoints.iter_mut().find(|existing| {
            existing.stream_id == replay_checkpoint.stream_id
                && existing.partition_id == replay_checkpoint.partition_id
                && existing.relation_id == replay_checkpoint.relation_id
                && existing.relation_version == replay_checkpoint.relation_version
        }) {
            existing.end_offset_exclusive = existing
                .end_offset_exclusive
                .max(replay_checkpoint.end_offset_exclusive);
        } else {
            replay_checkpoints.push(replay_checkpoint);
        }
    }
    replay_checkpoints.sort_by(|left, right| {
        left.stream_id
            .cmp(&right.stream_id)
            .then(left.partition_id.cmp(&right.partition_id))
            .then(left.relation_id.cmp(&right.relation_id))
            .then(left.relation_version.cmp(&right.relation_version))
    });

    replay_checkpoints
}

pub(super) fn replay_plan_covers_replayed_batch(
    replay_plan: &StandingRuntimeReplayPlan,
    relation_id: &str,
    relation_version: &str,
    stream_id: &str,
    partition_id: u32,
    batch_end_offset_exclusive: u64,
) -> bool {
    replay_plan.replay_checkpoints.iter().any(|checkpoint| {
        checkpoint.relation_id.as_deref() == Some(relation_id)
            && checkpoint.relation_version.as_deref() == Some(relation_version)
            && checkpoint.stream_id == stream_id
            && checkpoint.partition_id == partition_id
            && checkpoint.end_offset_exclusive >= batch_end_offset_exclusive
    }) || replay_plan.input_frontiers.iter().any(|frontier| {
        frontier.relation_id == relation_id
            && frontier.relation_version == relation_version
            && ((frontier.stream_id == stream_id && frontier.partition_id == partition_id)
                || frontier.stream_id.is_empty())
            && frontier.committed_offset_exclusive >= batch_end_offset_exclusive
    })
}

pub(super) fn prepared_batches_are_covered_by_replay_plan(
    replay_plan: &StandingRuntimeReplayPlan,
    prepared_batches: &[&PreparedIngestBatch],
) -> bool {
    prepared_batches
        .iter()
        .all(|prepared| prepared_batch_is_covered_by_replay_plan(replay_plan, prepared))
}

pub(super) fn prepared_batch_is_covered_by_replay_plan(
    replay_plan: &StandingRuntimeReplayPlan,
    prepared: &PreparedIngestBatch,
) -> bool {
    replay_plan_covers_replayed_batch(
        replay_plan,
        prepared.request.relation_id.as_str(),
        prepared.request.relation_version.as_str(),
        prepared.request.stream_id.as_str(),
        prepared.request.partition_id,
        prepared.end_offset_exclusive,
    )
}
#[cfg(test)]
mod published_bag_count_tests {
    use super::*;
    use velorix_core::delta::{DeltaKey, DeltaRecord, DeltaValue};

    #[test]
    #[ignore = "explicit bounded publication component measurement; no S3 or HTTP"]
    fn native_dag_publication_component_same_checkpoint_benchmark() {
        use arrow::array::{Int64Array, StringArray};
        use arrow::record_batch::RecordBatch;
        use std::{hint::black_box, time::Instant};
        use velorix_core::standing_program::{
            BuiltinRuntimeIdentity, NativeCodePolicy, RelationInputBatch,
        };
        use velorix_core::view_plan::generic_dag::{
            infer_generic_dag_output_columns, lower_native_dag_to_logical_plan,
        };

        let catalogs = [crate::example_fixtures::default_scores_relation_catalog().unwrap()];
        let sql = "SELECT COUNT(*) AS n FROM (SELECT score FROM scores UNION ALL SELECT score FROM scores)";
        let output = RelationSchema {
            relation_id: "result".into(),
            relation_name: "result".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"native-publication-component-bench"),
            columns: infer_generic_dag_output_columns(sql, &catalogs).unwrap(),
            primary_key: Vec::new(),
        };
        let logical = lower_native_dag_to_logical_plan(sql, &catalogs, &output).unwrap();
        let input_schema =
            velorix_core::view_contract::catalog_input_relation_schema(&catalogs[0]).unwrap();
        let identity = StandingProgramIdentity {
            tenant_id: "tenant".into(),
            program_id: "native-publication-bench".into(),
            view_ids: vec!["result".into()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: catalogs[0].schema_fingerprint.to_string(),
            output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&[&output]).unwrap()),
            planner_identity: "velorix-logical-view-planner".into(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: velorix_runtime::materialized_view_runtime::CRATE_NAME.into(),
                version: "test".into(),
            }],
            runtime_capabilities: vec!["materialized-view-runtime-v1".into()],
            runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
            checkpoint_codec_identity: "velorix-materialized-view-state-v1".into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        };
        let limits = velorix_runtime::materialized_view_runtime::RuntimeResourceLimits::default();
        for n in [32_usize, 256, 2048] {
            let mut runtime = velorix_runtime::materialized_view_runtime::create_standing_runtime_with_logical_plan_and_catalogs(&identity, &catalogs, logical.clone(), std::slice::from_ref(&input_schema), std::slice::from_ref(&output)).unwrap();
            let ids: Vec<String> = (0..n).map(|i| format!("user-{i}")).collect();
            let batch = RecordBatch::try_new(
                velorix_core::relation::datafusion_schema_from_catalog(&catalogs[0]).unwrap(),
                vec![
                    Arc::new(StringArray::from_iter_values(
                        ids.iter().map(String::as_str),
                    )),
                    Arc::new(Int64Array::from_iter_values((0..n).map(|i| i as i64))),
                    Arc::new(Int64Array::from(vec![1; n])),
                ],
            )
            .unwrap();
            let input = RelationInputBatch::source_relation(
                catalogs[0].relation_schema.relation_id.clone(),
                catalogs[0].relation_schema.relation_version.clone(),
                "stream".into(),
                0,
                catalogs[0].schema_fingerprint.to_string(),
                0,
                n as u64,
                None,
                vec![batch],
            );
            runtime
                .apply_changes(
                    1,
                    EpochIdempotencyKey::new(format!("bench-{n}")).unwrap(),
                    vec![input],
                )
                .unwrap();
            let checkpoint = runtime.checkpoint().unwrap();
            let key = ObjectKey::standing_runtime_checkpoint(
                &identity.tenant_id,
                &identity.program_id,
                "result",
                checkpoint.logical_epoch,
                &checkpoint.state_root.content_hash,
            )
            .unwrap();
            let run = |fast: bool| {
                if fast {
                    standing_runtime_output_manifest_record_for_new_runtime_checkpoint(
                        black_box(&checkpoint),
                        "result",
                        &key,
                        limits,
                        true,
                    )
                } else {
                    standing_runtime_output_manifest_record_for_checkpoint_with_limits(
                        black_box(&checkpoint),
                        "result",
                        &key,
                        limits,
                        true,
                    )
                }
                .unwrap()
                .expect("publication")
            };
            let verify = |slow: &StandingRuntimeOutputPublication,
                          fast: &StandingRuntimeOutputPublication| {
                assert_eq!(slow.manifest_key.as_str(), fast.manifest_key.as_str());
                assert_eq!(
                    serde_json::to_value(&slow.manifest_record).unwrap(),
                    serde_json::to_value(&fast.manifest_record).unwrap()
                );
                assert_eq!(slow.page_records.len(), fast.page_records.len());
                for ((slow_key, slow_page), (fast_key, fast_page)) in
                    slow.page_records.iter().zip(&fast.page_records)
                {
                    assert_eq!(slow_key.as_str(), fast_key.as_str());
                    assert_eq!(
                        materialized_output_pages::encode_page(slow_page).unwrap(),
                        materialized_output_pages::encode_page(fast_page).unwrap()
                    );
                    let delta = materialized_output_pages::validate_page_binding(
                        &fast.manifest_record,
                        fast_page,
                    )
                    .unwrap();
                    let batch = velorix_runtime::materialized_view_runtime::materialized_bag_canonical_batch(&output, &delta).unwrap();
                    assert_eq!(
                        crate::record_batches_to_json_rows(&[batch]).unwrap(),
                        vec![json!({"n": n * 2})]
                    );
                }
            };
            let mut observations = Vec::with_capacity(12);
            for sample in 0..6 {
                let mut results = Vec::with_capacity(2);
                for (order, fast) in (if sample % 2 == 0 {
                    [false, true]
                } else {
                    [true, false]
                })
                .into_iter()
                .enumerate()
                {
                    let start = Instant::now();
                    let result = run(fast);
                    let elapsed_ns = start.elapsed().as_nanos();
                    let mut rows = Vec::new();
                    for (_, page) in &result.page_records {
                        let delta = materialized_output_pages::validate_page_binding(
                            &result.manifest_record,
                            page,
                        )
                        .unwrap();
                        let batch = velorix_runtime::materialized_view_runtime::materialized_bag_canonical_batch(&output, &delta).unwrap();
                        rows.extend(crate::record_batches_to_json_rows(&[batch]).unwrap());
                    }
                    assert_eq!(rows, vec![json!({"n": n * 2})]);
                    let observation = json!({"measurement":"native_dag_publication_component_observation", "source_rows":n, "sequence":sample, "phase":if sample == 0 {"first_call"} else {"subsequent"}, "order":order, "path":if fast {"output_only"} else {"full_restore"}, "wall_ns":elapsed_ns.to_string(), "result_rows":rows, "output_content_hash":result.manifest_record.output_content_hash, "manifest_row_count":result.manifest_record.output_row_count, "page_count":result.page_records.len(), "checkpoint_hash":checkpoint.state_root.content_hash});
                    eprintln!("{observation}");
                    observations.push(observation);
                    results.push((fast, result));
                }
                let slow = &results.iter().find(|(fast, _)| !fast).unwrap().1;
                let fast = &results.iter().find(|(fast, _)| *fast).unwrap().1;
                verify(slow, fast);
            }
            let payload = &checkpoint.state_payload.as_ref().unwrap().payload;
            eprintln!(
                "{}",
                json!({"measurement":"native_dag_publication_component_complete", "source_rows":n, "output_count":n * 2, "checkpoint_hash":checkpoint.state_root.content_hash, "checkpoint_outer_expanded_bytes":payload.len(), "checkpoint_encoded_bytes":payload.as_bytes().len(), "sample_count_per_path":6, "warmups_per_path":0, "observations":observations, "s3_calls":null, "network_http":false, "sdk_retries":null, "cpu":null, "rss":null, "release_gate":false})
            );
        }
    }

    #[tokio::test]
    async fn new_runtime_checkpoint_persist_uses_bounded_output_without_replay() {
        use arrow::array::{Int64Array, StringArray};
        use arrow::record_batch::RecordBatch;
        use velorix_core::standing_program::{
            BuiltinRuntimeIdentity, NativeCodePolicy, RelationInputBatch,
        };
        use velorix_core::view_plan::generic_dag::{
            infer_generic_dag_output_columns, lower_native_dag_to_logical_plan,
        };
        let catalog = crate::example_fixtures::default_scores_relation_catalog().unwrap();
        let catalogs = [catalog];
        let sql = "SELECT COUNT(*) AS n FROM (SELECT score FROM scores UNION ALL SELECT score FROM scores)";
        let schema = RelationSchema {
            relation_id: "result".into(),
            relation_name: "result".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"native-publish-test"),
            columns: infer_generic_dag_output_columns(sql, &catalogs).unwrap(),
            primary_key: Vec::new(),
        };
        let logical = lower_native_dag_to_logical_plan(sql, &catalogs, &schema).unwrap();
        assert!(matches!(
            &logical.execution,
            VelorixLogicalViewExecutionV1::NativeDag { .. }
        ));
        let input_schema =
            velorix_core::view_contract::catalog_input_relation_schema(&catalogs[0]).unwrap();
        let identity = StandingProgramIdentity {
            tenant_id: "tenant".into(),
            program_id: "native-publish".into(),
            view_ids: vec!["result".into()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: catalogs[0].schema_fingerprint.to_string(),
            output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&[&schema]).unwrap()),
            planner_identity: "velorix-logical-view-planner".into(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: velorix_runtime::materialized_view_runtime::CRATE_NAME.into(),
                version: "test".into(),
            }],
            runtime_capabilities: vec!["materialized-view-runtime-v1".into()],
            runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
            checkpoint_codec_identity: "velorix-materialized-view-state-v1".into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        };
        let mut runtime = velorix_runtime::materialized_view_runtime::create_standing_runtime_with_logical_plan_and_catalogs(&identity, &catalogs, logical, &[input_schema], &[schema]).unwrap();
        let source_value = "x".repeat(128 * 1024);
        let byte_limit = 64 * 1024;
        assert!(source_value.len() > byte_limit);
        let batch = RecordBatch::try_new(
            velorix_core::relation::datafusion_schema_from_catalog(&catalogs[0]).unwrap(),
            vec![
                Arc::new(StringArray::from(vec![source_value.as_str()])),
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(Int64Array::from(vec![1])),
            ],
        )
        .unwrap();
        let input = RelationInputBatch::source_relation(
            catalogs[0].relation_schema.relation_id.clone(),
            catalogs[0].relation_schema.relation_version.clone(),
            "stream".into(),
            0,
            catalogs[0].schema_fingerprint.to_string(),
            0,
            1,
            None,
            vec![batch],
        );
        let commit = runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("epoch-one").unwrap(),
                vec![input],
            )
            .unwrap();
        let checkpoint = runtime.checkpoint().unwrap();
        let limits = velorix_runtime::materialized_view_runtime::RuntimeResourceLimits {
            max_expansion_bytes: byte_limit,
            ..Default::default()
        };
        let error =
            match velorix_runtime::materialized_view_runtime::restore_standing_runtime_with_limits(
                checkpoint.clone(),
                limits,
            ) {
                Ok(_) => panic!("source replay must exceed the byte limit"),
                Err(error) => error,
            };
        assert!(error.to_string().contains("DAG work byte limit"), "{error}");
        let checkpoint_key = ObjectKey::standing_runtime_checkpoint(
            &identity.tenant_id,
            &identity.program_id,
            "result",
            checkpoint.logical_epoch,
            &checkpoint.state_root.content_hash,
        )
        .unwrap();
        assert!(
            standing_runtime_output_manifest_record_for_checkpoint_with_limits(
                &checkpoint,
                "result",
                &checkpoint_key,
                limits,
                true
            )
            .is_err()
        );
        assert!(
            standing_runtime_output_manifest_record_for_new_runtime_checkpoint(
                &checkpoint,
                "result",
                &checkpoint_key,
                limits,
                true
            )
            .unwrap()
            .is_some()
        );

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut state =
            crate::tests::test_api_state_with_store(store, "native-publication-test", false).await;
        state.max_standing_runtime_expansion_bytes = byte_limit;
        let owner = state
            .acquire_standing_runtime_owner(&identity, "result")
            .await
            .unwrap();
        let summary = persist_standing_runtime_checkpoint(
            &state,
            "result",
            &checkpoint,
            &commit.output_deltas,
            StandingRuntimeCheckpointPersistContext::new(None, Vec::new(), owner),
            None,
        )
        .await
        .unwrap();
        assert!(summary
            .output_refs
            .iter()
            .any(|reference| reference.starts_with(STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX)));
    }

    fn snapshot(weights: &[i64]) -> Value {
        serde_json::to_value(DeltaBatch::from_records(weights.iter().enumerate().map(
            |(key, weight)| DeltaRecord {
                key: DeltaKey::from_json(json!(key)),
                value: DeltaValue::from_json(json!({"value": 1})),
                weight: *weight,
            },
        )))
        .unwrap()
    }

    #[test]
    fn materialized_count_preserves_bag_copies_and_rejects_invalid_totals() {
        assert_eq!(
            standing_runtime_published_output_row_count(&snapshot(&[2, 3])).unwrap(),
            5
        );
        assert!(standing_runtime_published_output_row_count(&snapshot(&[-1])).is_err());
        assert!(standing_runtime_published_output_row_count(&snapshot(&[0])).is_err());
        let mixed_snapshot = DeltaBatch::from_records([2, -1].map(|weight| DeltaRecord {
            key: DeltaKey::from_json(json!("same-key")),
            value: DeltaValue::from_json(json!({"value": 1})),
            weight,
        }));
        assert!(standing_runtime_published_output_row_count(
            &serde_json::to_value(mixed_snapshot).unwrap()
        )
        .is_err());
        assert!(standing_runtime_published_output_row_count(&snapshot(&[
            i64::MAX,
            i64::MAX,
            i64::MAX
        ]))
        .is_err());
    }

    #[test]
    fn published_snapshot_count_matches_consolidation_without_decoding_payloads() {
        let output = DeltaBatch::from_records((0..4096).flat_map(|key| {
            [2, 3].map(|weight| DeltaRecord {
                key: DeltaKey::from_json(json!({"entity": key, "date": 1})),
                value: DeltaValue::from_json(json!({"measurement": f64::from_bits(0x723f_4114_006c_08c7), "flags": [null, true, false]})),
                weight,
            })
        }));
        let expected: usize = output
            .net_rows()
            .unwrap()
            .iter()
            .map(|row| row.weight as usize)
            .sum();
        assert_eq!(
            standing_runtime_published_output_row_count(&serde_json::to_value(output).unwrap())
                .unwrap(),
            expected
        );
        let overflowed_entry = DeltaBatch::from_records([i64::MAX, 1].map(|weight| DeltaRecord {
            key: DeltaKey::from_json(json!("same")),
            value: DeltaValue::from_json(Value::Null),
            weight,
        }));
        assert!(standing_runtime_published_output_row_count(
            &serde_json::to_value(overflowed_entry).unwrap()
        )
        .is_err());
        // Distinct entries may exceed i64 collectively while fitting usize.
        if usize::BITS == 64 {
            assert_eq!(
                standing_runtime_published_output_row_count(&snapshot(&[i64::MAX, 1])).unwrap(),
                (i64::MAX as usize) + 1
            );
        }
        for malformed in [
            json!({}),
            json!({"records": null}),
            json!({"records": [{"key": 1, "weight": 1}]}),
            json!({"records": [{"key": 1, "value": null, "weight": 1.5}]}),
        ] {
            assert!(standing_runtime_published_output_row_count(&malformed).is_err());
        }
    }

    #[test]
    fn persisted_float_json_preserves_bits_and_content_hash() {
        // Pre-feature parser reproduced a one-ULP change for this public,
        // generated value: ...08c7 serialized as 2.08403533043113e+242 and
        // parsed as ...08c6. Exercise the actual published snapshot envelope.
        let value = f64::from_bits(0x723f_4114_006c_08c7);
        let snapshot = DeltaBatch::from_records([DeltaRecord {
            key: DeltaKey::from_json(json!({"series_key": "generated-series", "date": 1})),
            value: DeltaValue::from_json(json!({"power": value})),
            weight: 2,
        }]);
        let bytes = serde_json::to_vec(&snapshot).unwrap();
        let restored: DeltaBatch = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            restored.records()[0].value.as_json()["power"]
                .as_f64()
                .unwrap()
                .to_bits(),
            value.to_bits()
        );
        assert_eq!(restored.records()[0].weight, 2);
        assert_eq!(
            stable_bytes_hash(&bytes),
            stable_bytes_hash(&serde_json::to_vec(&restored).unwrap())
        );
        // Generated finite values exercise JSON's decimal-to-binary boundary
        // without private oracle data or changes to comparison tolerances.
        let mut bits = 0x1234_5678_9abc_def0u64;
        for _ in 0..4096 {
            bits = bits.wrapping_mul(6364136223846793005).wrapping_add(1);
            let value = f64::from_bits(bits);
            if !value.is_finite() {
                continue;
            }
            let encoded = serde_json::to_vec(&value).unwrap();
            let decoded: f64 = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(
                value.to_bits(),
                decoded.to_bits(),
                "persisted float bits differ for decimal {}",
                String::from_utf8_lossy(&encoded)
            );
            assert_eq!(
                stable_bytes_hash(&encoded),
                stable_bytes_hash(&serde_json::to_vec(&decoded).unwrap())
            );
        }
    }

    #[test]
    fn derive_published_output_watermarks_covers_hop_negative_session_and_holdback() {
        use velorix_core::standing_program::{
            BuiltinRuntimeIdentity, DurableStateRoot, InputEventTimeFrontier, NativeCodePolicy,
            RuntimeCheckpoint, StandingProgramIdentity,
        };
        use velorix_core::view_contract::{
            published_relation_binding_v1, ColumnSchema, RelationSchema, SqlDataType,
        };
        use velorix_core::view_plan::{
            LogicalPlanRelationRef, SupportedEventTimeWindowKind, SupportedTumblingWindowPlan,
            VelorixLogicalViewExecutionV1, VelorixLogicalViewPlanV1,
        };

        let make_plan = |window_kind: SupportedEventTimeWindowKind,
                         size_ns: i64,
                         slide_ns: Option<i64>,
                         gap_ns: Option<i64>|
         -> VelorixLogicalViewPlanV1 {
            let rel_ref = LogicalPlanRelationRef {
                relation_id: "r".into(),
                relation_name: "r".into(),
                relation_version: "v1".into(),
                schema_fingerprint:
                    "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
            };
            VelorixLogicalViewPlanV1 {
                plan_version: 2,
                plan_hash: None,
                view_sql: "SELECT 1".into(),
                capability_version: "v2".into(),
                key_semantics_version: "v1".into(),
                bag_semantics_version: "v1".into(),
                input_relations: vec![rel_ref.clone()],
                output_relation: rel_ref,
                nodes: Vec::new(),
                operator_dag_contract: velorix_core::operator_contract::OperatorDagContractV1 {
                    contract_version: "1".into(),
                    operators: Vec::new(),
                    edges: Vec::new(),
                },
                state_requirements: Vec::new(),
                output_codec_version: "v1".into(),
                execution_implementation: None,
                execution: VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate {
                    plan: SupportedTumblingWindowPlan {
                        input_relation_id: "r".into(),
                        group_key_column_id: "k".into(),
                        output_key_column_id: "k".into(),
                        event_time_column_id: "ts".into(),
                        window_kind,
                        window_size_ns: size_ns,
                        hop_slide_ns: slide_ns,
                        session_gap_ns: gap_ns,
                        sum_value_column_id: "v".into(),
                        aggregate_outputs: Vec::new(),
                        predicate_expr: None,
                        aggregate_filter_exprs: BTreeMap::new(),
                        having_expr: None,
                        top_k: None,
                        window_start_output_column_id: "window_start".into(),
                        window_end_output_column_id: "window_end".into(),
                        global_window: false,
                        output_column_order: Vec::new(),
                        late_row_policy: None,
                        retention_contract: None,
                    },
                },
            }
        };
        let make_cp = |wm_ns: i64| RuntimeCheckpoint {
            identity: StandingProgramIdentity {
                tenant_id: "t".into(),
                program_id: "p".into(),
                view_ids: vec!["v".into()],
                sql_hash: "sha256:0000000000000000000000000000000000000000000000000000000000000001"
                    .into(),
                input_catalog_hash:
                    "sha256:0000000000000000000000000000000000000000000000000000000000000002".into(),
                output_schema_hash:
                    "sha256:0000000000000000000000000000000000000000000000000000000000000003".into(),
                planner_identity: "planner".into(),
                builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                    name: "rt".into(),
                    version: "1".into(),
                }],
                runtime_capabilities: Vec::new(),
                runtime_compatibility: "v1".into(),
                checkpoint_codec_identity: "c1".into(),
                native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
            },
            logical_epoch: 1,
            input_frontiers: Vec::new(),
            input_event_time_frontiers: vec![InputEventTimeFrontier {
                relation_id: "r".into(),
                relation_version: "v1".into(),
                schema_fingerprint:
                    "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
                stream_id: "s".into(),
                partition_id: 0,
                event_time_column_id: "ts".into(),
                max_observed_event_time_ns: wm_ns,
                watermark_ns: wm_ns,
            }],
            output_frontiers: Vec::new(),
            checkpoint_codec_identity: "c1".into(),
            state_root: DurableStateRoot {
                object_key: "k".into(),
                content_hash:
                    "sha256:0000000000000000000000000000000000000000000000000000000000000004".into(),
            },
            state_payload: None,
            output_manifest_refs: Vec::new(),
            owner_epoch: None,
            input_coverage: None,
            causal_cut: None,
        };
        let schema = RelationSchema {
            relation_id: "v".into(),
            relation_name: "v".into(),
            relation_version: "v1".into(),
            schema_fingerprint:
                "sha256:0000000000000000000000000000000000000000000000000000000000000005".into(),
            columns: vec![
                ColumnSchema {
                    name: "window_start".into(),
                    data_type: SqlDataType::Timestamp { timezone: None },
                    nullable: false,
                },
                ColumnSchema {
                    name: "window_end".into(),
                    data_type: SqlDataType::Timestamp { timezone: None },
                    nullable: false,
                },
            ],
            primary_key: vec!["window_start".into()],
        };
        let mut binding_start = published_relation_binding_v1("v", 1, "plan", &schema).unwrap();
        binding_start.event_time_column_id = Some("window_start".into());
        let mut binding_end = binding_start.clone();
        binding_end.event_time_column_id = Some("window_end".into());

        // HOP(size=40s, slide=60s): non-divisible size % slide != 0
        // f_safe = 100s => ((100 - 40).div_euclid(60) + 1) * 60 = 120s
        let hop_plan = make_plan(SupportedEventTimeWindowKind::Hopping, 40, Some(60), None);
        let wm = derive_published_output_watermarks(
            &make_cp(100),
            &hop_plan,
            &binding_start,
            None,
            None,
            None,
            0,
        )
        .unwrap();
        assert_eq!(wm[0].watermark_ns, 120);
        // max_observed_event_time_ns >= watermark_ns invariant (P0-1)
        assert!(wm[0].max_observed_event_time_ns >= wm[0].watermark_ns);

        // Holdback subtraction BEFORE window_start formula (P0-2)
        let wm_hb = derive_published_output_watermarks(
            &make_cp(150),
            &hop_plan,
            &binding_start,
            None,
            None,
            Some(40),
            10,
        )
        .unwrap();
        assert_eq!(wm_hb[0].watermark_ns, 120);

        // Negative pre-1970 timestamp with div_euclid
        // f_safe = -50, size = 40, slide = 60 => ((-90).div_euclid(60) + 1) * 60 = (-2 + 1) * 60 = -60
        let wm_neg = derive_published_output_watermarks(
            &make_cp(-50),
            &hop_plan,
            &binding_start,
            Some(-100),
            None,
            None,
            0,
        )
        .unwrap();
        assert_eq!(wm_neg[0].watermark_ns, -60);
        assert_eq!(wm_neg[0].max_observed_event_time_ns, -60);

        // SESSION(gap=30): window_start forbidden, window_end emits f_safe - gap
        let sess_plan = make_plan(SupportedEventTimeWindowKind::Session, 30, None, Some(30));
        assert!(derive_published_output_watermarks(
            &make_cp(100),
            &sess_plan,
            &binding_start,
            None,
            None,
            None,
            0,
        )
        .is_none());
        let wm_sess = derive_published_output_watermarks(
            &make_cp(100),
            &sess_plan,
            &binding_end,
            None,
            None,
            Some(10),
            5,
        )
        .unwrap();
        assert_eq!(wm_sess[0].watermark_ns, 55); // 100 - 15 - 30 = 55
    }

    #[test]
    fn derive_published_output_watermarks_temporal_join_uses_left_frontier_and_holdback() {
        use velorix_core::standing_program::{
            BuiltinRuntimeIdentity, InputEventTimeFrontier, NativeCodePolicy,
            StandingProgramIdentity,
        };
        use velorix_core::view_contract::{
            published_relation_binding_v1, ColumnSchema, RelationSchema, SqlDataType,
        };
        use velorix_core::view_plan::{
            LogicalPlanRelationRef, SupportedTemporalJoinPlanV1, TemporalJoinOutputColumnV1,
            TemporalJoinResourceContractV1, TemporalJoinSideV1, VelorixLogicalViewExecutionV1,
            VelorixLogicalViewPlanV1, INCREMENTAL_BAG_SEMANTICS_VERSION_V1,
            INCREMENTAL_KEY_SEMANTICS_VERSION_V1, LOGICAL_VIEW_OUTPUT_CODEC_VERSION_V1,
            LOGICAL_VIEW_PLAN_CAPABILITY_VERSION_V2, LOGICAL_VIEW_PLAN_VERSION_V2,
        };

        let make_plan = |correction_horizon_ns: Option<i64>| {
            let rel = LogicalPlanRelationRef {
                relation_id: "v_asof".into(),
                relation_name: "v_asof".into(),
                relation_version: "v1".into(),
                schema_fingerprint: "sha256:0".into(),
            };
            VelorixLogicalViewPlanV1 {
                plan_version: LOGICAL_VIEW_PLAN_VERSION_V2,
                plan_hash: Some("sha256:plan".into()),
                view_sql: "SELECT 1".into(),
                capability_version: LOGICAL_VIEW_PLAN_CAPABILITY_VERSION_V2.into(),
                key_semantics_version: INCREMENTAL_KEY_SEMANTICS_VERSION_V1.into(),
                bag_semantics_version: INCREMENTAL_BAG_SEMANTICS_VERSION_V1.into(),
                input_relations: vec![],
                output_relation: rel,
                nodes: vec![],
                operator_dag_contract: velorix_core::operator_contract::OperatorDagContractV1 {
                    contract_version: "1".into(),
                    operators: Vec::new(),
                    edges: Vec::new(),
                },
                state_requirements: vec![],
                output_codec_version: LOGICAL_VIEW_OUTPUT_CODEC_VERSION_V1.into(),
                execution_implementation: None,
                execution: VelorixLogicalViewExecutionV1::TemporalJoin {
                    plan: Box::new(SupportedTemporalJoinPlanV1 {
                        schema_version: 1,
                        left_input_relation_id: "panel_tel".into(),
                        right_input_relation_id: "tag_hist".into(),
                        left_join_column_id: "device_id".into(),
                        right_join_column_id: "device_id".into(),
                        left_event_time_column_id: "timestamp_ns".into(),
                        right_event_time_column_id: "registered_ns".into(),
                        output_columns: vec![TemporalJoinOutputColumnV1 {
                            side: TemporalJoinSideV1::Left,
                            column_id: "timestamp_ns".into(),
                            output_name: "timestamp_ns".into(),
                        }],
                        resource_contract: TemporalJoinResourceContractV1 {
                            max_rows_per_side: 1_000_000,
                            max_output_rows_per_epoch: 1_000_000,
                        },
                        right_valid_until_column_id: None,
                        right_valid_until_zero_unbounded: false,
                        correction_horizon_ns,
                    }),
                },
            }
        };

        let out_schema = RelationSchema {
            relation_id: "v_asof".into(),
            relation_name: "v_asof".into(),
            relation_version: "v1".into(),
            schema_fingerprint:
                "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
            columns: vec![ColumnSchema {
                name: "timestamp_ns".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            }],
            primary_key: vec!["timestamp_ns".into()],
        };
        let mut binding = published_relation_binding_v1(
            "v_asof",
            1,
            "sha256:0000000000000000000000000000000000000000000000000000000000000001",
            &out_schema,
        )
        .unwrap();
        binding.event_time_column_id = Some("timestamp_ns".into());

        // Right-side tag_hist watermark is stagnant at 0; left panel_tel is at 1000.
        let cp = RuntimeCheckpoint {
            identity: StandingProgramIdentity {
                tenant_id: "t".into(),
                program_id: "p".into(),
                view_ids: vec!["v_asof".into()],
                sql_hash: "sha256:s".into(),
                input_catalog_hash: "sha256:i".into(),
                output_schema_hash: "sha256:o".into(),
                planner_identity: "planner".into(),
                builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                    name: "rt".into(),
                    version: "1".into(),
                }],
                runtime_capabilities: vec![],
                runtime_compatibility: "compat".into(),
                checkpoint_codec_identity: "codec".into(),
                native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
            },
            logical_epoch: 1,
            input_frontiers: vec![],
            input_event_time_frontiers: vec![
                InputEventTimeFrontier {
                    relation_id: "panel_tel".into(),
                    relation_version: "v1".into(),
                    schema_fingerprint: "sha256:tel".into(),
                    stream_id: "tel-s1".into(),
                    partition_id: 0,
                    event_time_column_id: "timestamp_ns".into(),
                    max_observed_event_time_ns: 1000,
                    watermark_ns: 1000,
                },
                InputEventTimeFrontier {
                    relation_id: "tag_hist".into(),
                    relation_version: "v1".into(),
                    schema_fingerprint: "sha256:tag".into(),
                    stream_id: "tag-s1".into(),
                    partition_id: 0,
                    event_time_column_id: "registered_ns".into(),
                    max_observed_event_time_ns: 0,
                    watermark_ns: 0,
                },
            ],
            output_frontiers: vec![],
            checkpoint_codec_identity: "codec".into(),
            state_root: velorix_core::standing_program::DurableStateRoot {
                object_key: "k".into(),
                content_hash: "h".into(),
            },
            state_payload: None,
            output_manifest_refs: vec![],
            owner_epoch: None,
            input_coverage: None,
            causal_cut: None,
        };

        // Without correction_horizon_ns: w_out == left watermark (1000), ignoring stagnant right (0).
        let wm_none = derive_published_output_watermarks(
            &cp,
            &make_plan(None),
            &binding,
            Some(950),
            None,
            None,
            0,
        )
        .unwrap();
        assert_eq!(wm_none[0].watermark_ns, 1000);
        assert_eq!(wm_none[0].max_observed_event_time_ns, 1000);

        // With correction_horizon_ns=600: w_out == 1000 - 600 = 400.
        let wm_hold = derive_published_output_watermarks(
            &cp,
            &make_plan(Some(600)),
            &binding,
            Some(950),
            None,
            Some(600),
            0,
        )
        .unwrap();
        assert_eq!(wm_hold[0].watermark_ns, 400);
        assert_eq!(wm_hold[0].max_observed_event_time_ns, 950);
    }
}
