//! Sparse execution of authenticated producer pages and signed commits.
use super::*;
use crate::demand_published::{
    capture_demand_published_artifacts, demand_published_artifact_key,
    load_demand_published_artifact, PositiveBaselinePageGroup,
};

// Producer cursors alone do not change when a direct relation advances.
fn consumer_cut_hash(
    heads: &BTreeMap<String, CausalViewCursorV1>,
    cuts: &[RelationIngestSourceIdentityCutV1],
) -> Result<String, ApiError> {
    let bytes = if cuts.is_empty() {
        serde_json::to_vec(heads)
    } else {
        serde_json::to_vec(&(heads, cuts))
    }
    .map_err(ApiError::internal)?;
    Ok(stable_bytes_hash(&bytes))
}

struct PositiveBaselineCommitContext<'a> {
    state: &'a ApiState,
    active: &'a ActiveMaterializedView,
    identity: &'a StandingProgramIdentity,
    bootstrap: &'a velorix_control::meta_admin::PublishedInputBootstrapProgressV1,
    lease: Arc<owner_lease::BackfillOwnerLease>,
    compute_slot: ComputeSlot,
}

pub(super) async fn fresh_complete_demand_preflight(
    state: &ApiState,
    active: &ActiveMaterializedView,
    request: &DemandRequest,
    snapshot: &view_dependencies::ActiveViewReadSnapshot,
) -> Result<Option<DemandOutcome>, ApiError> {
    completed_published_preflight(
        state,
        active,
        request.scope.as_ref().map(|scope| scope.predicate.as_str()),
        snapshot,
        None,
        true,
        false,
    )
    .await
}

pub(crate) async fn completed_published_preflight(
    state: &ApiState,
    active: &ActiveMaterializedView,
    scope_sql: Option<&str>,
    snapshot: &view_dependencies::ActiveViewReadSnapshot,
    pinned_record: Option<&StandingRuntimeCheckpointRecord>,
    fresh_heads: bool,
    require_full_scope: bool,
) -> Result<Option<DemandOutcome>, ApiError> {
    if !fresh_heads && (pinned_record.is_none() || !require_full_scope) {
        return Err(ApiError::bad_request("pinned published proof required"));
    }
    let Some(identity) = active_standing_runtime_identity(active) else {
        return Ok(None);
    };
    let source_free =
        view_dependencies::source_free_published_closure_in_views(active, snapshot.views());
    if require_full_scope && !source_free {
        return Ok(None);
    }
    let source_free_control = if source_free {
        let meta = state
            .meta_store
            .as_ref()
            .ok_or_else(|| ApiError::service_unavailable("published views require metadata"))?;
        let control = meta
            .read_view_bootstrap(
                &identity.tenant_id,
                &identity.program_id,
                &active.spec.view_id,
            )
            .await
            .map_err(meta_error_to_api)?
            .ok_or_else(|| ApiError::bad_request("published bootstrap control missing"))?;
        if control.lifecycle != ViewBootstrapLifecycleV1::Active {
            return Ok(None);
        }
        Some(control)
    } else {
        None
    };
    let previous = if let Some(record) = pinned_record {
        Some(Arc::new(record.clone()))
    } else if fresh_heads {
        if let Some(buffered) = state.buffered_resident_views.get(&active.spec.view_id) {
            if buffered.identity == *identity
                && buffered.spec_hash == active.spec_hash
                && state
                    .standing_runtime(identity, &active.spec.view_id)?
                    .is_some()
            {
                let upstreams_match = buffered.direct_inputs.iter().all(|di| {
                    let prod_id = &di.published_relation.producer_view_id;
                    match (
                        state.buffered_resident_views.get(prod_id),
                        buffered.upstream_buffered_epochs.get(prod_id),
                    ) {
                        (Some(up_buf), Some(&seen)) => up_buf.logical_epoch == seen,
                        (Some(_), None) => false,
                        (None, Some(_)) => false,
                        (None, None) => true,
                    }
                });
                if upstreams_match {
                    return Ok(Some(DemandOutcome {
                        checkpoint_epoch: Some(buffered.logical_epoch),
                        work_units: 0,
                        status: "complete".into(),
                        complete: true,
                        processed_rows: 0,
                        read_bytes: 0,
                        remaining_rows: 0,
                        dependency_mode: "full_closure".into(),
                        buffered_resident: false,
                        remote_owner_endpoint: None,
                        checkpoint_record: None,
                    }));
                }
            }
        }
        if active.runtime.as_ref().is_some_and(|runtime| {
            runtime.input_bindings.iter().any(|binding| {
                matches!(
                    binding,
                    StandingInputBindingV1::PublishedView { published_relation, .. }
                        if state
                            .buffered_resident_views
                            .get(&published_relation.producer_view_id)
                            .is_some()
                )
            })
        }) {
            return Ok(None);
        }
        if let Some(meta) = &state.meta_store {
            let consumer_head_stage = DemandQueryStageTimer::new("consumer_head_meta_rpc");
            let Some(pointer) = meta
                .read_standing_runtime_checkpoint(
                    &identity.tenant_id,
                    &identity.program_id,
                    &active.spec.view_id,
                )
                .await
                .map_err(meta_error_to_api)?
            else {
                drop(consumer_head_stage);
                return Ok(None);
            };
            drop(consumer_head_stage);
            let consumer_checkpoint_stage =
                DemandQueryStageTimer::new("checkpoint_foyer_lookup_decode_validate");
            let previous =
                checkpoint_publication::read_standing_runtime_checkpoint_header_from_pointer_with_schema_shared(
                    state,
                    &identity.tenant_id,
                    &identity.program_id,
                    &active.spec.view_id,
                    &pointer,
                    &identity.output_schema_hash,
                )
                .await?;
            drop(consumer_checkpoint_stage);
            if previous.checkpoint.identity != *identity {
                return Err(ApiError::bad_request("checkpoint header identity mismatch"));
            }
            Some(previous)
        } else {
            let _fallback_stage =
                DemandQueryStageTimer::new("consumer_checkpoint_fallback_list_decode");
            checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
                state,
                identity,
                &active.spec.view_id,
            )
            .await?
            .map(Arc::new)
        }
    } else if let Some(meta) = &state.meta_store {
        let consumer_head_stage = DemandQueryStageTimer::new("consumer_head_meta_rpc");
        let Some(pointer) = meta
            .read_standing_runtime_checkpoint(
                &identity.tenant_id,
                &identity.program_id,
                &active.spec.view_id,
            )
            .await
            .map_err(meta_error_to_api)?
        else {
            drop(consumer_head_stage);
            return Ok(None);
        };
        drop(consumer_head_stage);
        let consumer_checkpoint_stage =
            DemandQueryStageTimer::new("checkpoint_foyer_lookup_decode_validate");
        let previous =
            checkpoint_publication::read_standing_runtime_checkpoint_header_from_pointer_with_schema_shared(
                state,
                &identity.tenant_id,
                &identity.program_id,
                &active.spec.view_id,
                &pointer,
                &identity.output_schema_hash,
            )
            .await?;
        drop(consumer_checkpoint_stage);
        if previous.checkpoint.identity != *identity {
            return Err(ApiError::bad_request("checkpoint header identity mismatch"));
        }
        Some(previous)
    } else {
        let _fallback_stage =
            DemandQueryStageTimer::new("consumer_checkpoint_fallback_list_decode");
        checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
            state,
            identity,
            &active.spec.view_id,
        )
        .await?
        .map(Arc::new)
    };
    let Some(previous) = previous else {
        return Ok(None);
    };
    let Some(progress) = previous.demand_materialization.as_ref() else {
        return Ok(None);
    };
    if !progress.full_complete {
        return Ok(None);
    }
    let Some(sealed_roots) = progress.root_cuts.as_ref() else {
        return Ok(None);
    };
    let mut observed = BTreeSet::new();
    let checkpoint_validation_stage =
        DemandQueryStageTimer::new("demand_checkpoint_state_validation");
    progress.validate_checkpoint(&previous.checkpoint)?;
    drop(checkpoint_validation_stage);
    let Some(published) = published_relation_binding_for_active_view(active)? else {
        return Ok(None);
    };
    if progress.spec_hash != active.spec_hash
        || progress.plan_hash != published.producer_plan_hash
        || progress.output_schema_hash != identity.output_schema_hash
    {
        return Ok(None);
    }
    if let Some(control) = &source_free_control {
        validate_source_free_completed_control(control, active, &previous, &published)?;
    }

    let _lineage_stage = DemandQueryStageTimer::new("producer_lineage_freshness");
    let inputs = view_dependencies::resolve_consumer_bootstrap_inputs_locked(
        state,
        active,
        Some(previous.as_ref()),
    )
    .await?;
    let mut ordered_inputs = inputs.iter().collect::<Vec<_>>();
    ordered_inputs.sort_by(|left, right| left.edge.edge_id.cmp(&right.edge.edge_id));
    if ordered_inputs
        .windows(2)
        .any(|pair| pair[0].edge.edge_id == pair[1].edge.edge_id)
    {
        return Ok(None);
    }

    let mut heads = BTreeMap::new();
    let pinned_inputs = if fresh_heads {
        None
    } else {
        Some(view_dependencies::consumer_direct_view_inputs(
            active, &previous,
        )?)
    };
    for input in ordered_inputs {
        if !fresh_heads {
            let Some(applied) = pinned_inputs.as_ref().and_then(|items| {
                items
                    .iter()
                    .find(|item| item.cursor.input_edge == input.edge.edge_id)
            }) else {
                return Ok(None);
            };
            heads.insert(input.edge.edge_id.clone(), applied.cursor.clone());
            continue;
        }
        let producer_active_stage =
            DemandQueryStageTimer::new("producer_active_request_snapshot_lookup");
        let producer_active = snapshot
            .view(&input.binding.producer_view_id)
            .cloned()
            .ok_or_else(|| {
                ApiError::conflict(
                    "published demand producer is absent from the fresh request snapshot",
                )
            })?;
        drop(producer_active_stage);
        let Some(producer_identity) = active_standing_runtime_identity(&producer_active) else {
            return Ok(None);
        };
        let Some(active_binding) = published_relation_binding_for_active_view(&producer_active)?
        else {
            return Ok(None);
        };
        let active_plan_hash = producer_active
            .runtime
            .as_ref()
            .and_then(|runtime| runtime.logical_plan.as_ref())
            .and_then(|plan| plan.plan_hash.as_deref());
        if producer_identity.tenant_id != input.bootstrap_cursor.producer_tenant_id
            || producer_identity.program_id != input.bootstrap_cursor.producer_program_id
            || producer_active.spec.view_id != input.binding.producer_view_id
            || active_binding != input.binding
            || active_plan_hash != Some(input.binding.producer_plan_hash.as_str())
        {
            return Ok(None);
        }
        let Some(meta) = state.meta_store.as_ref() else {
            return Ok(None);
        };
        let producer_head_stage = DemandQueryStageTimer::new("producer_head_meta_rpc");
        let Some(pointer) = meta
            .read_standing_runtime_checkpoint(
                &input.bootstrap_cursor.producer_tenant_id,
                &input.bootstrap_cursor.producer_program_id,
                &input.bootstrap_cursor.producer_view_id,
            )
            .await
            .map_err(meta_error_to_api)?
        else {
            return Ok(None);
        };
        drop(producer_head_stage);
        if pointer.logical_epoch < input.bootstrap_cursor.output_epoch {
            return Ok(None);
        }
        let mut producer_checkpoint_stage =
            DemandQueryStageTimer::new("checkpoint_foyer_lookup_decode_validate");
        let mut producer = Box::pin(
            checkpoint_publication::read_standing_runtime_checkpoint_header_from_pointer_shared(
                state,
                &producer_identity.tenant_id,
                &producer_identity.program_id,
                &input.binding.producer_view_id,
                &pointer,
            ),
        )
        .await?;
        drop(producer_checkpoint_stage);
        let mut hops = 0usize;
        const MAX_PREFLIGHT_LINEAGE_HOPS: usize = 4_096;
        loop {
            hops += 1;
            if hops > MAX_PREFLIGHT_LINEAGE_HOPS
                || producer.checkpoint.identity != *producer_identity
            {
                return Ok(None);
            }
            let partial = producer
                .published_input_bootstrap
                .as_ref()
                .is_some_and(|bootstrap| !bootstrap.is_complete())
                || producer
                    .demand_materialization
                    .as_ref()
                    .is_some_and(|demand| !demand.full_complete);
            if !partial {
                break;
            }
            let Some(previous) = producer.previous_checkpoint.clone() else {
                return Ok(None);
            };
            if previous.logical_epoch >= producer.checkpoint.logical_epoch
                || previous.logical_epoch < input.bootstrap_cursor.output_epoch
            {
                return Ok(None);
            }
            producer_checkpoint_stage =
                DemandQueryStageTimer::new("checkpoint_foyer_lookup_decode_validate");
            producer = Box::pin(
                checkpoint_publication::read_standing_runtime_checkpoint_header_from_pointer_shared(
                    state,
                    &producer_identity.tenant_id,
                    &producer_identity.program_id,
                    &input.binding.producer_view_id,
                    &previous,
                ),
            )
            .await?;
            drop(producer_checkpoint_stage);
        }
        let Some(roots) = producer
            .demand_materialization
            .as_ref()
            .filter(|p| p.full_complete)
            .and_then(|p| p.root_cuts.as_ref())
        else {
            return Ok(None);
        };
        for (relation, digest) in roots {
            if sealed_roots.get(relation) != Some(digest) {
                return Ok(None);
            }
            observed.insert(relation.clone());
        }
        let mut head_cursor = input.bootstrap_cursor.clone();
        head_cursor.output_epoch = producer.checkpoint.logical_epoch;
        head_cursor.commit_digest = match checkpoint_publication::producer_cursor_digest_from_header(
            &producer,
            &input.binding,
        ) {
            Ok(digest) => digest,
            Err(_) => return Ok(None),
        };
        head_cursor.validate().map_err(ApiError::bad_request)?;
        heads.insert(input.edge.edge_id.clone(), head_cursor);
    }
    if heads.len() != inputs.len() {
        return Ok(None);
    }
    drop(_lineage_stage);
    let _coverage_stage = DemandQueryStageTimer::new("demand_coverage_scope_validation");
    let (cuts, _) = Box::pin(demand_source::capture_demand_source_artifacts(
        state, active,
    ))
    .await?;
    for (relation, digest) in physical_root_cuts(&cuts)? {
        if sealed_roots.get(&relation) != Some(&digest) {
            return Ok(None);
        }
        observed.insert(relation);
    }
    // Historical pagination pins the already authenticated consumer instead
    // of resolving the current producer heads.
    if fresh_heads && sealed_roots.len() != observed.len() {
        return Ok(None);
    }
    let cut_hash = consumer_cut_hash(&heads, &cuts)?;
    let requested_scope = demand_materialization::scope_hash(scope_sql)?;
    let full_scope = demand_materialization::scope_hash(None)?;
    if !progress.certificates.iter().any(|certificate| {
        certificate.captured_cut_hash == cut_hash
            && ((!require_full_scope && certificate.scope_hash == requested_scope)
                || (source_free && progress.full_complete && certificate.scope_hash == full_scope))
    }) {
        return Ok(None);
    }

    let Some(bootstrap) = previous.published_input_bootstrap.as_ref() else {
        return Ok(None);
    };
    if !bootstrap.is_complete() {
        return Ok(None);
    }
    let applied_inputs = match pinned_inputs {
        Some(inputs) => inputs,
        None => view_dependencies::consumer_direct_view_inputs(active, &previous)?,
    };
    if applied_inputs.len() != heads.len()
        || applied_inputs
            .iter()
            .any(|input| heads.get(&input.cursor.input_edge) != Some(&input.cursor))
    {
        return Ok(None);
    }
    for input in &inputs {
        let head = heads
            .get(&input.edge.edge_id)
            .ok_or_else(|| ApiError::bad_request("published preflight head missing"))?;
        let frontiers = previous
            .checkpoint
            .input_frontiers
            .iter()
            .filter(|frontier| {
                frontier.relation_id == input.binding.relation.relation_id
                    && frontier.relation_version == input.binding.relation.relation_version
                    && frontier.stream_id == input.binding.output_stream_id
                    && frontier.partition_id == 0
                    && frontier.committed_offset_exclusive >= head.output_epoch
            })
            .count();
        if frontiers != 1 {
            return Ok(None);
        }
    }

    Ok(Some(DemandOutcome {
        checkpoint_epoch: Some(previous.checkpoint.logical_epoch),
        work_units: 0,
        status: "complete".into(),
        complete: true,
        processed_rows: 0,
        read_bytes: 0,
        remaining_rows: 0,
        dependency_mode: "full_closure".into(),
        buffered_resident: false,
        remote_owner_endpoint: None,
        checkpoint_record: Some(previous.clone()),
    }))
}

pub(crate) fn validate_source_free_completed_control(
    control: &ViewBootstrapControlV1,
    active: &ActiveMaterializedView,
    record: &StandingRuntimeCheckpointRecord,
    published: &PublishedRelationBindingV1,
) -> Result<(), ApiError> {
    let identity = active_standing_runtime_identity(active)
        .ok_or_else(|| ApiError::bad_request("published runtime identity missing"))?;
    let bootstrap = record
        .published_input_bootstrap
        .as_ref()
        .ok_or_else(|| ApiError::bad_request("published bootstrap proof missing"))?;
    let coverage = record
        .checkpoint
        .input_coverage
        .as_ref()
        .ok_or_else(|| ApiError::bad_request("published coverage missing"))?;
    let active_pointer = control
        .active_checkpoint
        .as_ref()
        .ok_or_else(|| ApiError::bad_request("active bootstrap checkpoint missing"))?;
    let runtime = active
        .runtime
        .as_ref()
        .ok_or_else(|| ApiError::bad_request("published runtime missing"))?;
    let plan = runtime
        .logical_plan
        .as_ref()
        .ok_or_else(|| ApiError::bad_request("published logical plan missing"))?;
    let [output] = active.spec.output_relations.as_slice() else {
        return Err(ApiError::bad_request("published output schema mismatch"));
    };
    if !view_dependencies::published_inputs_bijective(
        &active.spec.input_relations,
        &runtime.input_bindings,
    ) || runtime.published_relations.as_slice() != std::slice::from_ref(published)
        || &published.relation != output
        || plan.plan_hash.as_deref() != Some(control.plan_hash.as_str())
        || plan.plan_hash.as_deref() != Some(published.producer_plan_hash.as_str())
        || view_spec_hash(&active.spec).map_err(ApiError::bad_request)? != active.spec_hash
    {
        return Err(ApiError::bad_request(
            "published logical plan binding mismatch",
        ));
    }
    let control_spec: StandingViewSpec =
        serde_json::from_slice(&control.view_spec_json).map_err(ApiError::bad_request)?;
    if control_spec != active.spec {
        return Err(ApiError::bad_request(
            "published bootstrap specification mismatch",
        ));
    }
    let catalogs = runtime
        .input_bindings
        .iter()
        .map(|binding| match binding {
            StandingInputBindingV1::PublishedView {
                published_relation, ..
            } => catalog_from_published_relation_binding(published_relation)
                .map_err(ApiError::bad_request),
            _ => Err(ApiError::bad_request(
                "published runtime input binding mismatch",
            )),
        })
        .collect::<Result<Vec<_>, _>>()?;
    if catalogs
        .iter()
        .zip(&runtime.input_bindings)
        .any(|(catalog, binding)| {
            let StandingInputBindingV1::PublishedView {
                published_relation, ..
            } = binding
            else {
                return true;
            };
            catalog_input_relation_schema(catalog)
                .map_or(true, |schema| schema != published_relation.relation)
        })
    {
        return Err(ApiError::bad_request(
            "published normalized input schema mismatch",
        ));
    }
    let canonical = view_admission::lower_materialized_view_runtime_sql_to_logical_plan(
        &active.spec.sql,
        &catalogs,
        output,
    )?;
    if &canonical != plan || velorix_core::view_plan::validate_logical_view_plan(plan).is_err() {
        return Err(ApiError::bad_request(
            "published logical plan differs from its SQL and schemas",
        ));
    }
    record
        .checkpoint
        .validate_identity(identity)
        .map_err(ApiError::bad_request)?;
    if !bootstrap.is_complete()
        || control.tenant_id != identity.tenant_id
        || control.program_id != identity.program_id
        || control.view_id != active.spec.view_id
        || control.bootstrap_generation != published.producer_view_generation
        || control.plan_hash != published.producer_plan_hash
        || bootstrap.bootstrap_generation != control.bootstrap_generation
        || bootstrap.plan_hash != control.plan_hash
        || coverage.view_generation != control.bootstrap_generation
        || coverage.plan_hash != control.plan_hash
        || !coverage.relations.is_empty()
        || record
            .checkpoint
            .causal_cut
            .as_ref()
            .is_none_or(|cut| cut.no_input.is_some() || cut.direct_view_cursors.is_empty())
        || active_pointer.tenant_id != identity.tenant_id
        || active_pointer.program_id != identity.program_id
        || active_pointer.view_id != active.spec.view_id
        || active_pointer.bootstrap_generation != control.bootstrap_generation
        || active_pointer.plan_hash != control.plan_hash
        || control.view_inputs.len() != bootstrap.inputs.len()
        || runtime.input_bindings.len() != bootstrap.inputs.len()
    {
        return Err(ApiError::bad_request(
            "published bootstrap control identity mismatch",
        ));
    }
    let mut edges = BTreeSet::new();
    for binding in &runtime.input_bindings {
        let StandingInputBindingV1::PublishedView {
            edge_id,
            producer_tenant_id,
            producer_program_id,
            published_relation,
            bootstrap_cursor,
            ..
        } = binding
        else {
            return Err(ApiError::bad_request(
                "published bootstrap binding mismatch",
            ));
        };
        if !edges.insert(edge_id) {
            return Err(ApiError::bad_request("duplicate published bootstrap edge"));
        }
        let edge = control
            .view_inputs
            .iter()
            .find(|edge| edge.edge_id == *edge_id)
            .ok_or_else(|| ApiError::bad_request("published control edge missing"))?;
        let saved = bootstrap
            .inputs
            .iter()
            .find(|input| input.input_edge == *edge_id)
            .ok_or_else(|| ApiError::bad_request("published bootstrap edge missing"))?;
        let cursor = &saved.captured_cursor;
        if edge.producer_program_id != *producer_program_id
            || edge.producer_view_id != published_relation.producer_view_id
            || edge.producer_generation != published_relation.producer_view_generation
            || edge.producer_plan_hash != published_relation.producer_plan_hash
            || edge.input_relation_id != published_relation.relation.relation_id
            || edge.input_relation_version != published_relation.relation.relation_version
            || edge.output_stream_id != published_relation.output_stream_id
            || edge.output_schema_hash != published_relation.output_schema_hash
            || edge.key_descriptor_hash != published_relation.key_descriptor_hash
            || edge.delta_codec_identity != published_relation.delta_codec_identity
            || edge.frontier_kind != published_relation.frontier_kind
            || saved.output_schema_hash != published_relation.output_schema_hash
            || cursor.producer_tenant_id != *producer_tenant_id
            || cursor.producer_program_id != *producer_program_id
            || cursor.producer_view_id != edge.producer_view_id
            || cursor.producer_generation != edge.producer_generation
            || cursor.output_stream != edge.output_stream_id
            || cursor.input_edge != *edge_id
            || edge
                .bootstrap_cursor
                .as_ref()
                .is_some_and(|declared| declared != cursor)
            || bootstrap_cursor
                .as_ref()
                .is_some_and(|declared| declared != cursor)
        {
            return Err(ApiError::bad_request(
                "published bootstrap edge identity mismatch",
            ));
        }
    }
    Ok(())
}

async fn validate_active_source_free_control(
    state: &ApiState,
    active: &ActiveMaterializedView,
    record: &StandingRuntimeCheckpointRecord,
    published: &PublishedRelationBindingV1,
) -> Result<(), ApiError> {
    let identity = active_standing_runtime_identity(active)
        .ok_or_else(|| ApiError::bad_request("published runtime identity missing"))?;
    let meta = state
        .meta_store
        .as_ref()
        .ok_or_else(|| ApiError::service_unavailable("published views require metadata"))?;
    let control = meta
        .read_view_bootstrap(
            &identity.tenant_id,
            &identity.program_id,
            &active.spec.view_id,
        )
        .await
        .map_err(meta_error_to_api)?
        .ok_or_else(|| ApiError::bad_request("published bootstrap control missing"))?;
    if control.lifecycle != ViewBootstrapLifecycleV1::Active {
        return Err(ApiError::bad_request("published bootstrap is not active"));
    }
    validate_source_free_completed_control(&control, active, record, published)
}

async fn flush_positive_baseline_group(
    context: &PositiveBaselineCommitContext<'_>,
    previous: &mut Option<StandingRuntimeCheckpointRecord>,
    progress: &DemandCheckpoint,
    inputs: &mut Vec<RelationInputBatch>,
    guard: tokio::sync::OwnedMutexGuard<()>,
) -> Result<tokio::sync::OwnedMutexGuard<()>, ApiError> {
    if inputs.is_empty() {
        return Ok(guard);
    }
    let guard = Box::pin(commit_demand_unit_locked(
        context.state,
        context.active,
        previous.take(),
        progress.clone(),
        std::mem::take(inputs),
        DemandPublication {
            bootstrap: Some(context.bootstrap.clone()),
            compute_slot: context.compute_slot.clone(),
            ..DemandPublication::default()
        },
        Arc::clone(&context.lease),
        guard,
    ))
    .await?;
    *previous = checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
        context.state,
        context.identity,
        &context.active.spec.view_id,
    )
    .await?;
    Ok(guard)
}

fn source_free_fast_check(active: &ActiveMaterializedView) -> bool {
    active.runtime.as_ref().is_some_and(|runtime| {
        !runtime.input_bindings.is_empty()
            && runtime
                .input_bindings
                .iter()
                .all(|b| matches!(b, StandingInputBindingV1::PublishedView { .. }))
    })
}

pub(super) async fn materialize_published_demand(
    state: &ApiState,
    active: &ActiveMaterializedView,
    request: &DemandRequest,
    query_priority: bool,
    lease: Arc<owner_lease::BackfillOwnerLease>,
    compute_slot: ComputeSlot,
) -> Result<DemandOutcome, ApiError> {
    state.require_local_materialization()?;
    request.budget.validate()?;
    let identity = active_standing_runtime_identity(active)
        .ok_or_else(|| ApiError::bad_request("published demand runtime missing"))?;
    lease.ensure_owned()?;
    let operation = state.standing_runtime_operation_lock(identity, &active.spec.view_id)?;
    let mut guard = operation.lock_owned().await;
    let (mut previous, migration_bytes) = lease
        .while_owned(migration::read_checkpoint(
            state,
            active,
            request.budget.max_bytes,
        ))
        .await?;
    let consumer_buffered = state.buffered_resident_views.get(&active.spec.view_id);
    if let Some(ref buffered) = consumer_buffered {
        if buffered.identity == *identity
            && buffered.spec_hash == active.spec_hash
            && state
                .standing_runtime(identity, &active.spec.view_id)?
                .is_some()
        {
            previous = Some(buffered.effective_record_overlay());
        } else {
            state.buffered_resident_views.remove(&active.spec.view_id);
        }
    }
    // Fast path for co-located chained views when every upstream producer is
    // resident/buffered in this process: consume unseen upstream deltas directly
    // from RAM without S3 reads, and persist zero view S3 PUTs until flush!
    if state.checkpoint_persist_interval_epochs > 1 && source_free_fast_check(active) {
        let mut any_upstream_buffered = false;
        let resolved_inputs = view_dependencies::resolve_consumer_bootstrap_inputs_locked(
            state,
            active,
            previous.as_ref(),
        )
        .await?;
        for input in &resolved_inputs {
            if state
                .buffered_resident_views
                .get(&input.binding.producer_view_id)
                .is_some()
            {
                any_upstream_buffered = true;
                break;
            }
        }
        if any_upstream_buffered {
            if let Some(prev_rec) = previous.clone() {
                if prev_rec
                    .demand_materialization
                    .as_ref()
                    .is_some_and(|p| p.full_complete)
                {
                    let progress = prev_rec.demand_materialization.clone().unwrap();
                    let mut relation_inputs = Vec::with_capacity(resolved_inputs.len());
                    let mut direct_inputs = Vec::with_capacity(resolved_inputs.len());
                    let mut total_rows = 0u64;
                    let mut all_ready = true;
                    for input in &resolved_inputs {
                        let prod_id = &input.binding.producer_view_id;
                        let seen_epoch = prev_rec
                            .checkpoint
                            .input_frontiers
                            .iter()
                            .find(|f| {
                                f.relation_id == input.binding.relation.relation_id
                                    && f.stream_id == input.binding.output_stream_id
                            })
                            .map_or(0, |f| f.committed_offset_exclusive);
                        if let Some(up_buf) = state.buffered_resident_views.get(prod_id) {
                            let target_epoch = up_buf.logical_epoch;
                            if let Some(batch) =
                                buffered_checkpoints::buffered_upstream_to_relation_input(
                                    &up_buf,
                                    &input.binding,
                                    seen_epoch,
                                    request.budget.max_bytes,
                                )?
                            {
                                total_rows += batch
                                    .batches
                                    .iter()
                                    .map(|b| b.num_rows() as u64)
                                    .sum::<u64>();
                                relation_inputs.push(batch);
                            }
                            let mut cursor = view_dependencies::cursor_from_producer_header(
                                &input.edge.edge_id,
                                &input.binding,
                                &up_buf.last_durable_record,
                            )?;
                            cursor.output_epoch = target_epoch;
                            direct_inputs.push(StandingRuntimeDirectViewInputV1 {
                                published_relation: input.binding.clone(),
                                cursor,
                            });
                        } else {
                            all_ready = false;
                            break;
                        }
                    }
                    if all_ready {
                        if !relation_inputs.is_empty() {
                            guard = Box::pin(commit_demand_unit_locked(
                                state,
                                active,
                                Some(prev_rec),
                                progress,
                                relation_inputs,
                                DemandPublication {
                                    direct_inputs,
                                    compute_slot: compute_slot.clone(),
                                    ..DemandPublication::default()
                                },
                                Arc::clone(&lease),
                                guard,
                            ))
                            .await?;
                        }
                        let epoch = state
                            .buffered_resident_views
                            .get(&active.spec.view_id)
                            .map(|b| b.logical_epoch)
                            .or_else(|| previous.as_ref().map(|p| p.checkpoint.logical_epoch));
                        drop(guard);
                        return Ok(DemandOutcome {
                            checkpoint_epoch: epoch,
                            work_units: usize::from(total_rows > 0),
                            status: "complete".into(),
                            complete: true,
                            processed_rows: total_rows,
                            read_bytes: migration_bytes,
                            remaining_rows: 0,
                            dependency_mode: "full_closure".into(),
                            buffered_resident: false,
                            remote_owner_endpoint: None,
                            checkpoint_record: None,
                        });
                    }
                }
            }
        }
    }
    let inputs = if previous
        .as_ref()
        .is_some_and(|r| r.demand_materialization.is_none())
    {
        // Legacy declarations must already retain their frozen baseline. The
        // budgeted inventory below authenticates it; do not recapture today's
        // head or perform unaccounted header reads to fill missing evidence.
        view_dependencies::persisted_consumer_bootstrap_inputs(active)?
    } else {
        lease
            .while_owned(view_dependencies::resolve_consumer_bootstrap_inputs_locked(
                state,
                active,
                previous.as_ref(),
            ))
            .await?
    };
    lease.ensure_owned()?;
    let published = published_relation_binding_for_active_view(active)?
        .ok_or_else(|| ApiError::bad_request("consumer published binding missing"))?;
    let mut ordered_inputs = inputs.iter().collect::<Vec<_>>();
    ordered_inputs.sort_by(|left, right| left.edge.edge_id.cmp(&right.edge.edge_id));
    if ordered_inputs
        .windows(2)
        .any(|pair| pair[0].edge.edge_id == pair[1].edge.edge_id)
    {
        return Err(ApiError::bad_request("duplicate published input edge"));
    }
    let mut artifacts = Vec::new();
    let mut inventory_bytes = 0usize;
    for input in ordered_inputs {
        lease.ensure_owned()?;
        let (mut captured, bytes) = lease
            .while_owned(capture_demand_published_artifacts(
                state,
                std::slice::from_ref(input),
                request
                    .budget
                    .max_bytes
                    .saturating_sub(migration_bytes.saturating_add(inventory_bytes)),
                previous.as_ref(),
                &published,
            ))
            .await?;
        inventory_bytes = inventory_bytes
            .checked_add(bytes)
            .ok_or_else(|| ApiError::bad_request("published inventory byte overflow"))?;
        artifacts.append(&mut captured);
    }
    let mut read_bytes = migration_bytes
        .checked_add(inventory_bytes)
        .ok_or_else(|| ApiError::bad_request("migration read byte overflow"))?;
    migration::validate_published_prefixes(active, previous.as_ref(), &artifacts)?;
    let mut progress = previous
        .as_ref()
        .and_then(|record| record.demand_materialization.clone())
        .unwrap_or_else(|| DemandCheckpoint {
            schema_version: 1,
            spec_hash: active.spec_hash.clone(),
            plan_hash: published.producer_plan_hash.clone(),
            output_schema_hash: identity.output_schema_hash.clone(),
            paused: false,
            order: DemandOrder::Forward,
            artifacts: BTreeMap::new(),
            certificates: Vec::new(),
            full_complete: false,
            root_cuts: None,
            event_time_replay_id: None,
            event_time_output_readiness: Vec::new(),
        });
    if progress.spec_hash != active.spec_hash || progress.plan_hash != published.producer_plan_hash
    {
        return Err(ApiError::conflict(
            "published demand checkpoint identity mismatch",
        ));
    }
    let mut heads = BTreeMap::new();
    let mut keyed = Vec::new();
    let mut covered = BTreeSet::new();
    for artifact in &artifacts {
        let key = demand_published_artifact_key(artifact)?;
        if previous.as_ref().is_some_and(|record| {
            record.checkpoint.input_frontiers.iter().any(|frontier| {
                frontier.relation_id == artifact.binding.relation.relation_id
                    && frontier.relation_version == artifact.binding.relation.relation_version
                    && frontier.stream_id == artifact.binding.output_stream_id
                    && frontier.committed_offset_exclusive >= artifact.cursor.output_epoch
            })
        }) {
            covered.insert(key.clone());
        }
        heads.insert(artifact.edge.edge_id.clone(), artifact.cursor.clone());
        keyed.push((key, artifact));
    }
    if heads.len() != inputs.len() {
        return Err(ApiError::bad_request(
            "published inventory is missing an input edge",
        ));
    }
    let (cuts, source_artifacts) = lease
        .while_owned(demand_source::capture_demand_source_artifacts(
            state, active,
        ))
        .await?;
    // A dependency may have finished just before concurrent ingest. Check
    // every shared root, including diamonds, before touching consumer state.
    // The inventory already authenticated these headers. Read each selected
    // commit once, independent of the number of pages and prior epochs.
    let mut root_cuts = physical_root_cuts(&cuts)?;
    let mut checked = BTreeSet::new();
    for artifact in artifacts.iter().rev() {
        if !checked.insert(&artifact.edge.edge_id) {
            continue;
        }
        for (relation, digest) in artifact.completed_root_cuts()? {
            if let Some(existing) = root_cuts.get(relation) {
                if existing != digest {
                    return Ok(DemandOutcome {
                        checkpoint_epoch: None,
                        work_units: 0,
                        status: "dependency_pending".into(),
                        complete: false,
                        processed_rows: 0,
                        read_bytes,
                        remaining_rows: 1,
                        dependency_mode: "full_closure".into(),
                        buffered_resident: false,
                        remote_owner_endpoint: None,
                        checkpoint_record: None,
                    });
                }
            } else {
                root_cuts.insert(relation.clone(), digest.clone());
            }
        }
    }
    let cut_hash = consumer_cut_hash(&heads, &cuts)?;
    let sources = reconcile_source_artifacts(
        state,
        &source_artifacts,
        previous.as_ref(),
        &mut progress,
        full_scope_hash(),
    )?;
    let scope_sql = request.scope.as_ref().map(|scope| scope.predicate.as_str());
    let requested_scope = scope_hash(scope_sql)?;
    let source_free = view_dependencies::is_source_free_published_closure(state, active).await?;
    let sealed_baseline = {
        if let Some(record) = previous.as_ref().filter(|record| {
            progress.full_complete
                && record
                    .published_input_bootstrap
                    .as_ref()
                    .is_some_and(|bootstrap| bootstrap.is_complete())
        }) {
            let applied = view_dependencies::consumer_direct_view_inputs(active, record)?;
            applied.len() == heads.len()
                && applied
                    .iter()
                    .all(|input| heads.get(&input.cursor.input_edge) == Some(&input.cursor))
        } else {
            false
        }
    };
    if sealed_baseline
        && progress.root_cuts.as_ref() == Some(&root_cuts)
        && sources
            .iter()
            .all(|(key, _)| progress.artifacts[key].applied.is_complete())
        && progress.certificates.iter().any(|certificate| {
            certificate.scope_hash == requested_scope && certificate.captured_cut_hash == cut_hash
        })
        && keyed.iter().all(|(key, _)| {
            covered.contains(key)
                || progress
                    .artifacts
                    .get(key)
                    .is_some_and(|entry| entry.artifact_hash == *key && entry.applied.is_complete())
        })
    {
        drop(guard);
        if source_free {
            lease.ensure_owned()?;
            activate_authoritative_view_bootstrap(state, identity, &active.spec.view_id).await?;
            let record = previous
                .as_ref()
                .ok_or_else(|| ApiError::bad_request("published checkpoint missing"))?;
            validate_active_source_free_control(state, active, record, &published).await?;
        }
        return Ok(DemandOutcome {
            checkpoint_epoch: previous
                .as_ref()
                .map(|record| record.checkpoint.logical_epoch),
            work_units: 0,
            status: "complete".into(),
            complete: true,
            processed_rows: 0,
            read_bytes,
            remaining_rows: 0,
            dependency_mode: "full_closure".into(),
            buffered_resident: false,
            remote_owner_endpoint: None,
            checkpoint_record: previous.clone().map(Arc::new),
        });
    }
    let scan_scope = scope_hash(None)?;
    let mut bootstrap = match previous
        .as_ref()
        .and_then(|record| record.published_input_bootstrap.clone())
    {
        Some(progress) => progress,
        None => {
            let mut entries = Vec::new();
            for input in &inputs {
                let summary = artifacts
                    .iter()
                    .filter(|artifact| artifact.edge.edge_id == input.edge.edge_id)
                    .find_map(|artifact| artifact.baseline_manifest_summary())
                    .ok_or_else(|| {
                        ApiError::bad_request("published baseline manifest summary missing")
                    })?;
                entries.push(
                    velorix_control::meta_admin::PublishedInputBootstrapCursorV1 {
                        input_edge: input.edge.edge_id.clone(),
                        captured_cursor: input.bootstrap_cursor.clone(),
                        output_manifest_ref: summary.0.to_owned(),
                        output_manifest_hash: summary.1.to_owned(),
                        output_schema_hash: input.binding.output_schema_hash.clone(),
                        total_pages: summary.2,
                        total_rows: summary.3,
                        // Migration validated the consumed cursor against the
                        // immutable lineage. Its baseline is already applied.
                        next_page_index: if previous
                            .as_ref()
                            .is_some_and(|r| r.demand_materialization.is_none())
                        {
                            summary.2
                        } else {
                            0
                        },
                        applied_rows: if previous
                            .as_ref()
                            .is_some_and(|r| r.demand_materialization.is_none())
                        {
                            summary.3
                        } else {
                            0
                        },
                    },
                );
            }
            velorix_control::meta_admin::PublishedInputBootstrapProgressV1 {
                schema_version:
                    velorix_control::meta_admin::PUBLISHED_INPUT_BOOTSTRAP_SCHEMA_VERSION_V1,
                bootstrap_generation: published.producer_view_generation,
                plan_hash: published.producer_plan_hash.clone(),
                inputs: entries,
            }
        }
    };
    bootstrap.validate().map_err(meta_error_to_api)?;
    let batch_commit_context = PositiveBaselineCommitContext {
        state,
        active,
        identity,
        bootstrap: &bootstrap,
        lease: Arc::clone(&lease),
        compute_slot: compute_slot.clone(),
    };
    let started = std::time::Instant::now();
    let mut processed_rows = 0u64;
    let mut units = 0usize;
    let mut pending_group: Option<PositiveBaselinePageGroup> = None;
    let mut pending_inputs = Vec::new();
    let mut source_prep_traced = false;
    for (key, artifact) in &keyed {
        lease.ensure_owned()?;
        let artifact_group = artifact.positive_baseline_page_group()?;
        if !pending_inputs.is_empty() && artifact_group != pending_group {
            guard = flush_positive_baseline_group(
                &batch_commit_context,
                &mut previous,
                &progress,
                &mut pending_inputs,
                guard,
            )
            .await?;
        }
        if covered.contains(key)
            || progress
                .artifacts
                .get(key)
                .is_some_and(|entry| entry.applied.is_complete())
        {
            continue;
        }
        if (!query_priority && state.demand_scheduler.foreground.load(Ordering::Acquire) != 0)
            || units >= request.budget.batch_limit
            || processed_rows >= request.budget.max_rows as u64
            || (units > 0
                && started.elapsed().as_millis() >= u128::from(request.budget.max_duration_ms))
        {
            break;
        }
        if !source_prep_traced {
            demand_materialization::source_prep_diagnostic(&lease)?;
            source_prep_traced = true;
        }
        let (input, bytes) = match lease
            .while_owned(load_demand_published_artifact(
                state,
                artifact,
                request.budget.max_bytes.saturating_sub(read_bytes),
            ))
            .await
        {
            Ok(loaded) => loaded,
            Err(error)
                if !pending_inputs.is_empty()
                    && error.status == StatusCode::PAYLOAD_TOO_LARGE
                    && error
                        .details
                        .as_ref()
                        .and_then(|details| details.get("code"))
                        .and_then(Value::as_str)
                        == Some("DEMAND_PUBLISHED_BUDGET_REQUIRED") =>
            {
                // Keep the successfully authenticated prefix useful when a
                // later page cannot fit this request's remaining byte budget.
                // The next request resumes from the committed per-page spans.
                break;
            }
            Err(error) => return Err(error),
        };
        read_bytes = read_bytes
            .checked_add(bytes)
            .ok_or_else(|| ApiError::bad_request("published read count overflow"))?;
        let mut rows_total = 0u64;
        for batch in &input.batches {
            lease.ensure_owned()?;
            rows_total = rows_total
                .checked_add(batch.num_rows() as u64)
                .ok_or_else(|| ApiError::bad_request("published ordinal count overflow"))?;
        }
        // A signed producer commit is indivisible: a replacement may retract
        // and insert the same retained identity in different record positions.
        // Snapshot pages are positive bags and remain safely sliceable.
        if !artifact.is_baseline() && rows_total > request.budget.max_rows as u64 {
            return Err(ApiError {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                message: "signed producer commit requires a larger atomic row budget".into(),
                details: Some(
                    serde_json::json!({"code":"DEMAND_PUBLISHED_BUDGET_REQUIRED",
                    "required_min_rows":rows_total,"supplied_max_rows":request.budget.max_rows}),
                ),
                retryable_materialization: false,
            });
        }
        if !artifact.is_baseline() && rows_total > (request.budget.max_rows as u64 - processed_rows)
        {
            break;
        }
        let entry =
            progress
                .artifacts
                .entry(key.clone())
                .or_insert_with(|| DemandArtifactProgress {
                    artifact_key: key.clone(),
                    artifact_hash: key.clone(),
                    applied: ProcessedSpans::new(rows_total),
                    inspected: BTreeMap::new(),
                    source_watermark: None,
                });
        if entry.applied.rows_total() != rows_total || &entry.artifact_hash != key {
            return Err(ApiError::bad_request(
                "published artifact ordinal identity changed",
            ));
        }
        let mut selected = input.clone();
        let mut count = 0;
        if let Some(interval) = entry.next_inspection(
            &scan_scope,
            DemandOrder::Forward,
            request.budget.max_rows - processed_rows as usize,
        ) {
            count = interval[1] - interval[0];
            let (staged, slice) = entry.stage_inspection_with_lease(
                &input,
                &scan_scope,
                interval,
                &vec![true; count as usize],
                &lease,
            )?;
            *entry = staged;
            selected = slice;
        } else {
            selected.batches.clear();
        }
        lease.ensure_owned()?;
        let frontier = previous
            .as_ref()
            .and_then(|record| {
                record.checkpoint.input_frontiers.iter().find(|frontier| {
                    frontier.relation_id == selected.relation_id
                        && frontier.relation_version == selected.relation_version
                        && frontier.stream_id == selected.stream_id
                        && frontier.partition_id == selected.partition_id
                })
            })
            .map_or(0, |frontier| frontier.committed_offset_exclusive);
        selected.start_offset_inclusive = frontier;
        selected.end_offset_exclusive = frontier;
        selected.event_time_watermark = None;
        progress.full_complete = false;
        progress.root_cuts = None;
        units += 1;
        processed_rows += count;
        if let Some(group) = artifact_group {
            pending_group = Some(group);
            pending_inputs.push(selected);
        } else {
            guard = Box::pin(commit_demand_unit_locked(
                state,
                active,
                previous.take(),
                progress.clone(),
                vec![selected],
                DemandPublication {
                    bootstrap: Some(bootstrap.clone()),
                    compute_slot: compute_slot.clone(),
                    ..DemandPublication::default()
                },
                Arc::clone(&lease),
                guard,
            ))
            .await?;
            previous = checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
                state,
                identity,
                &active.spec.view_id,
            )
            .await?;
        }
        // Do not process a later signed commit before this artifact is complete.
        if !progress.artifacts[key].applied.is_complete() {
            break;
        }
    }
    let remaining_rows = keyed.iter().try_fold(0u64, |sum, (key, _)| {
        let remaining = if covered.contains(key) {
            0
        } else {
            progress.artifacts.get(key).map_or(1, |entry| {
                entry.applied.rows_total() - entry.applied.processed_len()
            })
        };
        sum.checked_add(remaining)
            .ok_or_else(|| ApiError::bad_request("published remaining work overflow"))
    })?;
    // Replay producer deltas in causal order first, then direct immutable
    // publications within the same budget. Do not advance either frontier
    // until the complete combined cut has been applied.
    let mut source_proofs = Vec::new();
    let mut selected_sources = Vec::new();
    if remaining_rows == 0 {
        for (key, artifact) in &sources {
            lease.ensure_owned()?;
            if (!query_priority && state.demand_scheduler.foreground.load(Ordering::Acquire) != 0)
                || units >= request.budget.batch_limit
                || processed_rows >= request.budget.max_rows as u64
                || (units > 0
                    && started.elapsed().as_millis() >= u128::from(request.budget.max_duration_ms))
            {
                break;
            }
            let Some(interval) = progress.artifacts[key].next_inspection(
                &scan_scope,
                DemandOrder::Forward,
                request.budget.max_rows - processed_rows as usize,
            ) else {
                continue;
            };
            if read_bytes >= request.budget.max_bytes {
                if units > 0 {
                    break;
                }
                // Authentication alone will consume this same budget on retry.
                // The source object's exact size is not known without a read.
                return Err(ApiError {
                    status: StatusCode::PAYLOAD_TOO_LARGE,
                    message: "mixed demand inventory exhausted the source read budget".into(),
                    details: Some(json!({
                        "code": "DEMAND_SOURCE_BUDGET_REQUIRED",
                        "budget_phase": "mixed_inventory",
                        "supplied_max_bytes": request.budget.max_bytes,
                        "required_min_bytes": read_bytes.saturating_add(1),
                        "required_min_bytes_is_lower_bound": true
                    })),
                    retryable_materialization: false,
                });
            }
            if !source_prep_traced {
                demand_materialization::source_prep_diagnostic(&lease)?;
                source_prep_traced = true;
            }
            let (input, bytes, proof) = match lease
                .while_owned(demand_source::load_demand_source_artifact(
                    state,
                    artifact,
                    request.budget.max_bytes - read_bytes,
                ))
                .await
            {
                Err(e) if units > 0 && e.status == StatusCode::PAYLOAD_TOO_LARGE => break,
                result => result?,
            };
            read_bytes = read_bytes
                .checked_add(bytes)
                .ok_or_else(|| ApiError::bad_request("demand read byte overflow"))?;
            source_proofs.push(proof);
            let count = interval[1] - interval[0];
            let (mut staged, mut selected) = progress.artifacts[key].stage_inspection_with_lease(
                &input,
                &scan_scope,
                interval,
                &vec![true; count as usize],
                &lease,
            )?;
            staged.source_watermark = Some(DemandSourceWatermark {
                watermark: input.event_time_watermark.clone(),
            });
            let frontier = previous
                .as_ref()
                .and_then(|record| {
                    record.checkpoint.input_frontiers.iter().find(|f| {
                        f.relation_id == input.relation_id
                            && f.relation_version == input.relation_version
                            && f.stream_id == input.stream_id
                            && f.partition_id == input.partition_id
                    })
                })
                .map_or(0, |f| f.committed_offset_exclusive);
            selected.start_offset_inclusive = frontier;
            selected.end_offset_exclusive = frontier;
            selected.event_time_watermark = None;
            selected_sources.push(selected);
            progress.artifacts.insert(key.clone(), staged);
            progress.full_complete = false;
            progress.root_cuts = None;
            processed_rows += count;
            units += 1;
        }
    }
    let remaining_rows = sources.iter().try_fold(remaining_rows, |sum, (key, _)| {
        let applied = &progress.artifacts[key].applied;
        sum.checked_add(applied.rows_total() - applied.processed_len())
            .ok_or_else(|| ApiError::bad_request("source remaining work overflow"))
    })?;
    let complete = remaining_rows == 0;
    if !complete && !selected_sources.is_empty() {
        pending_inputs.append(&mut selected_sources);
        guard = Box::pin(commit_demand_unit_locked(
            state,
            active,
            previous.take(),
            progress.clone(),
            std::mem::take(&mut pending_inputs),
            DemandPublication {
                bootstrap: Some(bootstrap.clone()),
                compute_slot: compute_slot.clone(),
                source_cuts: Some(cuts.clone()),
                validated_source_publications: std::mem::take(&mut source_proofs),
                ..DemandPublication::default()
            },
            Arc::clone(&lease),
            guard,
        ))
        .await?;
        previous = checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
            state,
            identity,
            &active.spec.view_id,
        )
        .await?;
    }
    let can_coalesce = complete && !pending_inputs.is_empty();
    if !can_coalesce {
        guard = flush_positive_baseline_group(
            &batch_commit_context,
            &mut previous,
            &progress,
            &mut pending_inputs,
            guard,
        )
        .await?;
    }
    let mut checkpoint_epoch = None;
    if complete {
        for input in &mut bootstrap.inputs {
            input.next_page_index = input.total_pages;
            input.applied_rows = input.total_rows;
        }
        bootstrap.validate().map_err(meta_error_to_api)?;
        progress.full_complete = true;
        progress.root_cuts = Some(root_cuts);
        progress
            .certificates
            .retain(|certificate| certificate.scope_hash != requested_scope);
        progress.certificates.push(DemandCertificate {
            scope_sql: scope_sql.map(str::to_owned),
            scope_hash: requested_scope,
            captured_cut_hash: cut_hash,
        });
        let mut pending_to_merge = if can_coalesce {
            std::mem::take(&mut pending_inputs)
        } else {
            Vec::new()
        };
        let mut relation_inputs = Vec::with_capacity(inputs.len());
        if !cuts.is_empty() {
            let binding = active
                .runtime
                .as_ref()
                .ok_or_else(|| ApiError::bad_request("mixed demand runtime missing"))?;
            let catalogs = lease
                .while_owned(view_admission::catalogs_for_input_bindings(state, binding))
                .await?;
            relation_inputs.extend(source_frontier_batches(
                active,
                &catalogs,
                &cuts,
                &sources,
                previous.as_ref(),
                &progress,
                selected_sources,
            )?);
        }
        let mut direct_inputs = Vec::new();
        let mut proofs = Vec::new();
        for input in &inputs {
            let cursor = heads[&input.edge.edge_id].clone();
            let (header, proof) =
                checkpoint_publication::read_authoritative_cursor_checkpoint_header(
                    state,
                    &cursor.producer_tenant_id,
                    &input.binding,
                    &cursor,
                )
                .await?;
            proofs.push(proof);
            let binding = &input.binding;
            let event_time_watermark = header
                .output_event_time_watermarks
                .iter()
                .find(|w| w.stream_id == binding.output_stream_id && w.partition_id == 0)
                .cloned();
            let start = previous
                .as_ref()
                .and_then(|record| {
                    record.checkpoint.input_frontiers.iter().find(|frontier| {
                        frontier.relation_id == binding.relation.relation_id
                            && frontier.stream_id == binding.output_stream_id
                    })
                })
                .map_or(0, |frontier| frontier.committed_offset_exclusive);
            let default_encoding = RelationInputEncodingV1::PublishedRelationDeltaV1 {
                delta_codec_identity: binding.delta_codec_identity.clone(),
                output_schema_hash: binding.output_schema_hash.clone(),
                weight_field_name: PUBLISHED_DELTA_WEIGHT_FIELD_V1.to_owned(),
                weight_field_index: binding.relation.columns.len(),
            };
            if can_coalesce {
                let mut merged_batches = Vec::new();
                let mut merged_encoding = None;
                let mut remaining = Vec::with_capacity(pending_to_merge.len());
                for item in pending_to_merge.drain(..) {
                    if item.relation_id == binding.relation.relation_id
                        && item.relation_version == binding.relation.relation_version
                        && item.stream_id == binding.output_stream_id
                        && item.partition_id == 0
                    {
                        if merged_encoding.is_none() {
                            merged_encoding = Some(item.encoding);
                        }
                        merged_batches.extend(item.batches);
                    } else {
                        remaining.push(item);
                    }
                }
                pending_to_merge = remaining;
                relation_inputs.push(RelationInputBatch {
                    relation_id: binding.relation.relation_id.clone(),
                    relation_version: binding.relation.relation_version.clone(),
                    schema_fingerprint: binding.relation.schema_fingerprint.clone(),
                    stream_id: binding.output_stream_id.clone(),
                    partition_id: 0,
                    start_offset_inclusive: start,
                    end_offset_exclusive: cursor.output_epoch,
                    event_time_watermark,
                    encoding: merged_encoding.unwrap_or(default_encoding),
                    batches: merged_batches,
                });
            } else {
                relation_inputs.push(RelationInputBatch {
                    relation_id: binding.relation.relation_id.clone(),
                    relation_version: binding.relation.relation_version.clone(),
                    schema_fingerprint: binding.relation.schema_fingerprint.clone(),
                    stream_id: binding.output_stream_id.clone(),
                    partition_id: 0,
                    start_offset_inclusive: start,
                    end_offset_exclusive: cursor.output_epoch,
                    event_time_watermark,
                    encoding: default_encoding,
                    batches: Vec::new(),
                });
            }
            direct_inputs.push(StandingRuntimeDirectViewInputV1 {
                published_relation: binding.clone(),
                cursor,
            });
        }
        relation_inputs.extend(pending_to_merge);
        guard = Box::pin(commit_demand_unit_locked(
            state,
            active,
            previous,
            progress,
            relation_inputs,
            DemandPublication {
                bootstrap: Some(bootstrap),
                direct_inputs,
                cursor_proofs: proofs,
                source_cuts: (!cuts.is_empty()).then_some(cuts),
                validated_source_publications: source_proofs,
                compute_slot: compute_slot.clone(),
            },
            Arc::clone(&lease),
            guard,
        ))
        .await?;
        checkpoint_epoch =
            if let Some(buffered) = state.buffered_resident_views.get(&active.spec.view_id) {
                Some(buffered.logical_epoch)
            } else {
                checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
                    state,
                    identity,
                    &active.spec.view_id,
                )
                .await?
                .map(|record| record.checkpoint.logical_epoch)
            };
    }
    drop(guard);
    if complete && source_free {
        lease.ensure_owned()?;
        activate_authoritative_view_bootstrap(state, identity, &active.spec.view_id).await?;
        let record = checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
            state,
            identity,
            &active.spec.view_id,
        )
        .await?
        .ok_or_else(|| ApiError::bad_request("published checkpoint missing"))?;
        validate_active_source_free_control(state, active, &record, &published).await?;
    }
    Ok(DemandOutcome {
        checkpoint_epoch,
        work_units: units,
        status: (if complete { "complete" } else { "incomplete" }).into(),
        complete,
        processed_rows,
        read_bytes,
        remaining_rows,
        dependency_mode: "full_closure".into(),
        buffered_resident: false,
        remote_owner_endpoint: None,
        checkpoint_record: None,
    })
}
