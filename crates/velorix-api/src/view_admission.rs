use super::*;

struct PlannedView {
    request: CreateViewRequest,
    catalogs: Vec<VelorixRelationCatalogV1>,
    spec: StandingViewSpec,
    datafusion_planned: Option<Box<VelorixLogicalViewPlanV1>>,
}

async fn plan_view_sql(
    state: ApiState,
    request: CreateViewRequest,
    catalogs: Vec<VelorixRelationCatalogV1>,
) -> Result<PlannedView, ApiError> {
    let _planning_timer =
        checkpoint_publication::CursorPhaseTimer::new(&request.view_id, 0, "admission_plan_sql");
    // Request constraints apply before either SQL planner can admit the view.
    validate_create_view_sql_source_contract(&request)?;
    let (spec, datafusion_planned) = match view_spec_from_request(&state, &request, &catalogs) {
        Ok(spec) => (spec, None),
        Err(original_err)
            if !original_err
                .message
                .contains("reserved for runtime bookkeeping")
                && resolved_sql_source_kind_for_create_view(&request)
                    == SqlSourceKind::StandingView =>
        {
            match Box::pin(velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view_with_correction_horizon(
                &request.sql,
                &catalogs,
                &request.view_id,
                state.runtime_resource_limits(),
                request.correction_horizon_ns,
            ))
            .await
            {
                Ok(Some(logical_plan)) => {
                    let input_relations = catalogs
                        .iter()
                        .map(|c| catalog_input_relation_schema(c).map_err(ApiError::bad_request))
                        .collect::<Result<Vec<_>, ApiError>>()?;
                    let output_schema = match &logical_plan.execution {
                        VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
                            plan.output_schema.clone()
                        }
                        _ => return Err(original_err),
                    };
                    let spec = StandingViewSpec {
                        view_id: request.view_id.clone(),
                        sql: request.sql.clone(),
                        dialect: SqlDialect::VelorixSql,
                        source_kind: SqlSourceKind::StandingView,
                        input_relations,
                        output_relations: vec![output_schema],
                        shape: StandingViewShape {
                            is_materialized: true,
                            multi_input: catalogs.len() > 1,
                            multi_output: false,
                        },
                    };
                    (spec, Some(Box::new(logical_plan)))
                }
                // Don't hide the physical planner's diagnostic behind the
                // specialized planner's generic "unsupported" error.
                Err(error) if catalogs.is_empty() || has_fixed_binary_input(&catalogs) => {
                    return Err(ApiError::bad_request(error));
                }
                Ok(None) | Err(_) => {
                    if request.correction_horizon_ns.is_some()
                        && !original_err.message.contains("correction_horizon_ns")
                    {
                        return Err(ApiError::bad_request(format!(
                            "correction_horizon_ns requires a supported TUMBLE or HOP aggregate without TopK: {}",
                            original_err.message
                        )));
                    }
                    return Err(original_err);
                }
            }
        }
        Err(original_err) => return Err(original_err),
    };
    Ok(PlannedView {
        request,
        catalogs,
        spec,
        datafusion_planned,
    })
}

#[cfg(test)]
const PLANNER_WORKERS: usize = 8;
#[cfg(not(test))]
const PLANNER_WORKERS: usize = 4;
static PLANNING_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(PLANNER_WORKERS);
static LOWERING_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(PLANNER_WORKERS);

async fn acquire_planner_slot(
    slots: &'static tokio::sync::Semaphore,
) -> Result<tokio::sync::SemaphorePermit<'static>, ApiError> {
    const SLOT_WAIT: std::time::Duration = std::time::Duration::from_secs(30);
    tokio::time::timeout(SLOT_WAIT, slots.acquire())
        .await
        .map_err(|_| ApiError::service_unavailable("view planner busy"))?
        .map_err(ApiError::service_unavailable)
}

// Boxing alone cannot bound the synchronous call depth of a planner poll.
// Isolate SQL planning, not the handler, its locks or its metadata writes.
async fn plan_on_admission_workers<T, F>(
    slot: tokio::sync::SemaphorePermit<'static>,
    plan: impl FnOnce() -> F + Send + 'static,
) -> Result<T, ApiError>
where
    T: Send + 'static,
    F: std::future::Future<Output = Result<T, ApiError>> + Send + 'static,
{
    static PLANNER: tokio::sync::OnceCell<tokio::runtime::Runtime> =
        tokio::sync::OnceCell::const_new();
    let runtime = PLANNER
        .get_or_try_init(|| async {
            tokio::runtime::Builder::new_multi_thread()
                .thread_name("velorix-view-planner")
                .worker_threads(PLANNER_WORKERS)
                .max_blocking_threads(PLANNER_WORKERS)
                .thread_stack_size(16 * 1024 * 1024)
                .enable_all()
                .build()
        })
        .await
        .map_err(|error| {
            ApiError::service_unavailable(format!("cannot start view planner: {error}"))
        })?;

    // Dropping the JoinSet requests cancellation, but a synchronous poll can
    // keep running, so the task must own the slot.
    let mut planning = tokio::task::JoinSet::new();
    planning.spawn_on(
        async move {
            let _slot = slot;
            // Construct the planner future on the large stack, too.
            Box::pin(plan()).await
        },
        runtime.handle(),
    );
    planning
        .join_next()
        .await
        .ok_or_else(|| ApiError::internal("view planner returned no task"))?
        .map_err(|_| ApiError::internal("view planner task failed"))?
}

pub(super) async fn create_view(
    State(state): State<ApiState>,
    Json(request): Json<CreateViewRequest>,
) -> Result<Response, ApiError> {
    initialize_empty_active_view_registry_for_admission(&state).await?;
    let _admission_timer =
        checkpoint_publication::CursorPhaseTimer::new(&request.view_id, 0, "admission_total");
    let is_virtual = request.materialization_mode == ViewMaterializationMode::Virtual;
    let (request, fused_virtual_views) =
        virtual_views::expand_virtual_view_inputs(&state, &request).await?;
    let resolved_inputs = resolve_standing_inputs_for_view_request(&state, &request).await?;
    let catalogs = resolved_inputs
        .iter()
        .map(|input| input.catalog())
        .collect::<Result<Vec<_>, ApiError>>()?;
    validate_public_view_feature_admission(&state, &request)?;
    let slot = acquire_planner_slot(&PLANNING_SLOTS).await?;
    let planner_state = state.clone();
    let plan = move || plan_view_sql(planner_state, request, catalogs);
    let PlannedView {
        request,
        catalogs,
        spec,
        datafusion_planned,
    } = plan_on_admission_workers(slot, plan).await?;
    if is_virtual {
        let mut api_metadata = api_metadata_from_create_view_request(&request);
        api_metadata.materialization_mode = Some(virtual_views::VIRTUAL_MODE.to_string());
        api_metadata.fused_virtual_views = fused_virtual_views;
        let spec_hash = view_spec_hash(&spec).map_err(ApiError::bad_request)?;
        let registry = state.view_registry()?;
        let object_key = registry
            .object_key(&spec.view_id, &spec_hash)
            .map_err(materialized_view_registry_error_to_api)?;
        let bytes = serde_json::to_vec(&spec).map_err(ApiError::internal)?;
        let stored_spec_bytes = match state
            .store
            .put_opts(
                &ObjectPath::from(object_key.as_str()),
                bytes.clone().into(),
                PutMode::Create.into(),
            )
            .await
        {
            Ok(_) => bytes,
            Err(object_store::Error::AlreadyExists { .. }) => registry
                .read_spec_bytes(&spec.view_id, &spec_hash)
                .await
                .map_err(materialized_view_registry_error_to_api)?,
            Err(error) => return Err(ApiError::internal(error)),
        };
        let lifecycle = virtual_views::virtual_view_lifecycle();
        let record = ActiveMaterializedViewRecord {
            schema_version: 3,
            view_id: spec.view_id.clone(),
            spec_hash: spec_hash.clone(),
            execution_mode: Some(MaterializedViewExecutionMode::StandingRuntime),
            api: Some(api_metadata.clone()),
            artifact: None,
            runtime: None,
            lifecycle: Some(lifecycle.clone()),
        };
        registry
            .active_view_from_spec_bytes(record.clone(), &stored_spec_bytes)
            .map_err(materialized_view_registry_error_to_api)?;
        let meta_store = state.meta_store.as_ref().ok_or_else(|| {
            ApiError::internal("active-view Meta registry is required; S3 fallback is disabled")
        })?;
        let outcome = meta_store
            .create_active_view_record(CreateActiveViewRecordRequestV1 {
                scope: view_dependencies::active_view_registry_scope(&state),
                record: record.clone(),
            })
            .await
            .map_err(view_registration_meta_error)?;
        let status = match outcome {
            CreateActiveViewRecordOutcomeV1::Created(_) => StatusCode::CREATED,
            CreateActiveViewRecordOutcomeV1::Duplicate(existing)
                if existing.record.spec_hash == record.spec_hash
                    && existing.record.api == record.api =>
            {
                StatusCode::OK
            }
            CreateActiveViewRecordOutcomeV1::Duplicate(_)
            | CreateActiveViewRecordOutcomeV1::Conflict => {
                return Err(ApiError::conflict(
                    "existing active view conflicts with virtual view declaration",
                ));
            }
        };
        return Ok((
            status,
            Json(view_response(
                &spec,
                spec_hash,
                MaterializedViewExecutionMode::StandingRuntime,
                lifecycle,
                Some(api_metadata),
                Some(if status == StatusCode::CREATED {
                    "created"
                } else {
                    "duplicate"
                }),
                state.experimental_advanced_view_features,
            )?),
        )
            .into_response());
    }
    let has_published_inputs = resolved_inputs
        .iter()
        .any(ResolvedAdmissionInputV1::is_published_view);
    let mut history_spec = spec.clone();
    if has_published_inputs {
        history_spec.input_relations =
            published_input_history_roots(&state, &resolved_inputs).await?;
    }
    let relations = history_spec
        .input_relations
        .iter()
        .map(|input| (input.relation_id.as_str(), input.relation_version.as_str()))
        .collect::<BTreeSet<_>>();
    enum BindingPlan {
        DataFusion(Box<VelorixLogicalViewPlanV1>),
        Lower(tokio::sync::SemaphorePermit<'static>),
    }
    // Never wait for a relation with a lowering slot, or for a slot with locks.
    // Retry in the same relation order, before reading any protected state.
    let mut queued_slot = None;
    let (_relation_guards, binding_plan) = 'retry: loop {
        let mut guards = Vec::new();
        for &(relation_id, relation_version) in &relations {
            let lock = state.relation_operation_lock(relation_id, relation_version)?;
            let guard = if queued_slot.is_some() {
                let Ok(guard) = lock.try_lock_owned() else {
                    queued_slot = None;
                    continue 'retry;
                };
                guard
            } else {
                lock.lock_owned().await
            };
            guards.push(guard);
        }
        if let Some(plan) = datafusion_planned {
            break (guards, BindingPlan::DataFusion(plan));
        }
        if let Some(slot) = queued_slot.or_else(|| LOWERING_SLOTS.try_acquire().ok()) {
            break (guards, BindingPlan::Lower(slot));
        }
        drop(guards);
        queued_slot = Some(acquire_planner_slot(&LOWERING_SLOTS).await?);
    };
    let source_free_published = has_published_inputs && history_spec.input_relations.is_empty();
    let metadata_only = !has_published_inputs || source_free_published;
    validate_materialized_runtime_spec_admission(&spec)?;
    if spec.input_relations.is_empty() && state.meta_store.is_none() {
        return Err(ApiError::service_unavailable(
            "constant views require metadata",
        ));
    }
    state.validate_standing_runtime_fencing_or_evict().await?;
    let spec_hash = view_spec_hash(&spec).map_err(ApiError::bad_request)?;
    let existing = view_dependencies::list_active_from_meta(&state)
        .await?
        .into_iter()
        .find(|active| active.spec.view_id == spec.view_id && active.spec_hash == spec_hash);
    if state.service_role != worker_role::ServiceRole::All {
        if let Some(existing) = existing.as_ref() {
            worker_role::validate_compute_view(&state, existing).await?;
        }
    }
    let input_bindings = if let Some(runtime) =
        existing.as_ref().and_then(|active| active.runtime.as_ref())
    {
        // An interrupted declaration owns its original immutable baseline.
        // Retrying the request must never recapture a newer producer head.
        for input in &runtime.input_bindings {
            if let StandingInputBindingV1::PublishedView {
                published_relation, ..
            } = input
            {
                if !resolved_inputs.iter().any(|resolved| matches!(resolved,
                    ResolvedAdmissionInputV1::PublishedView { binding, .. } if binding == published_relation)) {
                    return Err(ApiError::conflict("existing declaration producer binding changed"));
                }
            }
        }
        runtime.input_bindings.clone()
    } else {
        // The immutable producer binding determines identity; capturing its
        // output cursor is payload work and waits for the consumer's lease.
        input_bindings_for_resolved_inputs(&state, "default", &resolved_inputs, false).await?
    };
    let (catalogs, spec, mut runtime_binding) = match binding_plan {
        BindingPlan::DataFusion(logical_plan) => {
            let mut identity = standing_program_identity_from_materialized_view_runtime(
                &catalogs,
                &spec,
                &input_bindings,
            )?;
            if request.correction_horizon_ns.is_some() {
                let plan_hash = logical_plan.plan_hash.as_deref().ok_or_else(|| {
                    ApiError::bad_request("correction logical plan is missing plan_hash")
                })?;
                identity.runtime_compatibility =
                    format!("{}:{plan_hash}", identity.runtime_compatibility);
            }
            let binding = MaterializedViewRuntimeBinding {
                runtime_kind: MATERIALIZED_VIEW_RUNTIME_NAME.to_string(),
                runtime_version: "builtin-v1".to_string(),
                standing_program_identity: identity,
                logical_plan: Some(*logical_plan),
                published_relations: Vec::new(),
                input_bindings,
            };
            (catalogs, spec, binding)
        }
        BindingPlan::Lower(slot) => {
            let horizon = request.correction_horizon_ns;
            let resource_limits = state.runtime_resource_limits();
            *plan_on_admission_workers(slot, move || async move {
                let binding = materialized_view_runtime_binding_for_spec(
                    &catalogs,
                    &spec,
                    &input_bindings,
                    horizon,
                    resource_limits,
                )?;
                Ok(Box::new((catalogs, spec, binding)))
            })
            .await?
        }
    };
    if spec.input_relations.is_empty() && !is_verified_source_free_binding(&spec, &runtime_binding)
    {
        return Err(ApiError::bad_request(
            "source-free logical plan does not match the submitted SQL and output schema",
        ));
    }
    let logical_plan = runtime_binding.logical_plan.as_ref().ok_or_else(|| {
        ApiError::bad_request("materialized view runtime binding is missing a logical plan")
    })?;
    if has_fixed_binary_input(&catalogs)
        && !matches!(
            &logical_plan.execution,
            VelorixLogicalViewExecutionV1::NativeDag { .. }
        )
    {
        return Err(ApiError::bad_request(
            "fixed binary input requires native DAG execution",
        ));
    }
    validate_public_runtime_plan_admission(&state, logical_plan)?;
    if let VelorixLogicalViewExecutionV1::NativeDag {
        plan,
        catalogs: embedded,
    } = &logical_plan.execution
    {
        if embedded != &catalogs
            || &plan.output_schema != only_output_relation_for_runtime_binding(&spec)?
        {
            return Err(ApiError::bad_request(
                "native DAG catalog or output binding mismatch",
            ));
        }
        // The verified source-free binding above attests the entire DAG:
        // one private VALUES row, a closed DF projection and its output.
        // A forwarding node leaves evaluation to the declaring worker.
        if state.allows_local_materialization()
            && spec.input_relations.is_empty()
            && plan.nodes.iter().any(|node| {
                matches!(
                    node.kind,
                    velorix_core::view_plan::generic_dag::GenericDagNodeKindV1::DataFusionProject { .. }
                )
            })
        {
            preflight_source_free_projection(&state, &spec, &runtime_binding, logical_plan)?;
        }
    }
    let mut api_metadata = api_metadata_from_create_view_request(&request);
    api_metadata.fused_virtual_views = fused_virtual_views;
    validate_view_api_metadata(&api_metadata)?;
    validate_query_policy_reference(&state, &api_metadata).await?;
    validate_view_api_output_binding(&spec.view_id, &api_metadata, &spec.output_relations)?;
    validate_standing_runtime_create_api_metadata(
        &spec.view_id,
        &api_metadata,
        &spec.output_relations,
        &logical_plan.execution,
    )
    .await?;
    if !state.allows_local_materialization() {
        return worker_role::forward_declaration(
            &state,
            &request,
            &runtime_binding.standing_program_identity,
        )
        .await;
    }
    let admission_lease = worker_role::AdmissionLease::start(
        &state,
        &runtime_binding.standing_program_identity,
        &spec.view_id,
        metadata_only,
    )
    .await?;
    // History detection only runs when validating non-metadata-only published inputs.
    if !metadata_only {
        let _ = admission_lease
            .while_owned(standing_runtime_create_requires_backfill(
                &state,
                &history_spec,
            ))
            .await?;
    }
    if existing.is_none() {
        // A baseline cursor is not part of the immutable input identity hash.
        runtime_binding.input_bindings = admission_lease
            .while_owned(input_bindings_for_resolved_inputs(
                &state,
                "default",
                &resolved_inputs,
                true,
            ))
            .await?;
    }
    // Serialize view-on-view admissions in-process so concurrent creates
    // cannot both pass the acyclic check against the same graph snapshot; the
    // authoritative meta-store graph revision CAS extends the fence across
    // processes.
    let _graph_guard = admission_lease
        .while_owned(async { Ok(state.view_dependency_graph_mutex.clone().lock_owned().await) })
        .await?;
    let candidate_edges = dependency_edges_from_input_bindings(
        &runtime_binding.standing_program_identity.tenant_id,
        &runtime_binding.standing_program_identity.program_id,
        &spec.view_id,
        &runtime_binding.input_bindings,
    )?;
    let existing_edges = admission_lease
        .while_owned(view_dependency_edges_from_active_views(&state))
        .await?;
    for candidate in &candidate_edges {
        validate_view_dependency_graph_with_candidate(&existing_edges, candidate)?;
    }
    let pending_runtime: Option<Box<dyn StandingProgramRuntime + Send>> = None;
    let execution_mode = MaterializedViewExecutionMode::StandingRuntime;
    admission_lease.ensure_owned()?;
    let bootstrap = admission_lease
        .while_owned(begin_authoritative_view_bootstrap(
            &state,
            &spec,
            &runtime_binding,
            &runtime_binding.input_bindings,
        ))
        .await?;
    runtime_binding.published_relations = published_relation_bindings_for_spec(
        &spec,
        &runtime_binding,
        &catalogs,
        bootstrap.bootstrap_generation,
    )?;
    // Declaration establishes bindings, not checkpoint coverage, even for empty input.
    let deferred_lifecycle = MaterializedViewLifecycleStatus::standing_runtime_deploying(Some(
        "backfill_required: materialization is deferred until a query or explicit backfill"
            .to_string(),
    ));
    let mut lifecycle = deferred_lifecycle.clone();
    let outcome = if let Some(existing) = existing.as_ref() {
        // Registration is immutable. An identical retry may reconcile lifecycle,
        // but must not replace captured bindings or reset completed/paused work.
        if existing.runtime.as_ref() != Some(&runtime_binding)
            || existing.api.as_ref() != Some(&api_metadata)
            || existing.execution_mode != execution_mode
        {
            return Err(ApiError::conflict(
                "existing declaration runtime or API metadata changed",
            ));
        }
        let identity = &runtime_binding.standing_program_identity;
        let operation_lock = state.standing_runtime_operation_lock(identity, &spec.view_id)?;
        let _operation_guard = operation_lock.lock().await;
        let current = view_dependencies::read_active_from_meta(&state, &spec.view_id).await?;
        if current.spec_hash != spec_hash
            || current.runtime != existing.runtime
            || current.api != existing.api
        {
            return Err(ApiError::conflict(
                "existing declaration changed during retry",
            ));
        }
        lifecycle = current.lifecycle.clone();
        if view_query_availability(&lifecycle)
            && read_latest_standing_runtime_checkpoint_header(&state, identity, &spec.view_id)
                .await?
                .is_none()
        {
            lifecycle = deferred_lifecycle;
            // Admission is an authenticated administrative operation; this
            // lifecycle reconciliation is not a runtime-worker transition.
            view_dependencies::update_active_view_lifecycle_admin(
                &state,
                &spec.view_id,
                &spec_hash,
                lifecycle.clone(),
            )
            .await?;
            remove_standing_runtime(&state, identity, &spec.view_id)?;
        }
        RegisterMaterializedViewOutcome::Duplicate
    } else if let Some(runtime) = pending_runtime {
        let operation_lock =
            state.standing_runtime_operation_lock(runtime.program_identity(), &spec.view_id)?;
        let _operation_guard = admission_lease
            .while_owned(async { Ok(operation_lock.lock_owned().await) })
            .await?;
        let outcome = admission_lease
            .while_owned(register_materialized_view_execution(
                &state,
                &spec,
                Some(api_metadata.clone()),
                runtime_binding.clone(),
                Some(lifecycle.clone()),
            ))
            .await?;
        // Registration awaits Meta; renewal may fail during that call. Never
        // install the prepared runtime after the admission fence is lost.
        admission_lease.ensure_owned()?;
        if view_query_availability(&lifecycle) {
            insert_standing_runtime(&state, &spec.view_id, runtime)?;
        }
        outcome
    } else {
        admission_lease
            .while_owned(register_materialized_view_execution(
                &state,
                &spec,
                Some(api_metadata.clone()),
                runtime_binding.clone(),
                Some(lifecycle.clone()),
            ))
            .await?
    };
    let (status, outcome_text) = match outcome {
        RegisterMaterializedViewOutcome::Created => (StatusCode::CREATED, "created"),
        RegisterMaterializedViewOutcome::Duplicate => (StatusCode::OK, "duplicate"),
    };

    Ok((
        status,
        Json(view_response(
            &spec,
            spec_hash,
            execution_mode,
            lifecycle,
            Some(api_metadata),
            Some(outcome_text),
            state.experimental_advanced_view_features,
        )?),
    )
        .into_response())
}

/// A fresh installation may establish the empty Meta registry on its first
/// admission. Existing S3 active records require the explicit stopped-writer
/// import endpoint; they are never auto-imported or used as a fallback.
async fn initialize_empty_active_view_registry_for_admission(
    state: &ApiState,
) -> Result<(), ApiError> {
    let meta_store = state.meta_store.as_ref().ok_or_else(|| {
        ApiError::service_unavailable("active-view Meta registry is not configured")
    })?;
    let scope = view_dependencies::active_view_registry_scope(state);
    let snapshot = meta_store
        .read_active_view_registry_snapshot(ActiveViewRegistryReadRequestV1 {
            scope: scope.clone(),
        })
        .await
        .map_err(meta_error_to_api)?;
    if snapshot.imported {
        return view_dependencies::validate_active_view_registry_snapshot(&snapshot);
    }

    let legacy_records = state
        .view_registry()?
        .list_active_records()
        .await
        .map_err(materialized_view_registry_error_to_api)?;
    if !legacy_records.is_empty() {
        return Err(ApiError::service_unavailable(
            "active-view Meta registry is uninitialized and legacy S3 active records exist; stop writers and run POST /v1/admin/import-active-view-registry with confirm_writers_stopped=true",
        ));
    }

    match meta_store
        .import_active_view_registry(ImportActiveViewRegistryRequestV1 {
            scope,
            records: Vec::new(),
        })
        .await
        .map_err(meta_error_to_api)?
    {
        ImportActiveViewRegistryOutcomeV1::Imported
        | ImportActiveViewRegistryOutcomeV1::Duplicate => {}
        ImportActiveViewRegistryOutcomeV1::Conflict => {
            // A concurrent importer may have initialized Meta after our
            // empty-S3 check. Re-read and trust only its committed snapshot.
            let latest = view_dependencies::read_active_view_registry_snapshot(state).await?;
            view_dependencies::validate_active_view_registry_snapshot(&latest)?;
            return Ok(());
        }
    }
    let latest = meta_store
        .read_active_view_registry_snapshot(ActiveViewRegistryReadRequestV1 {
            scope: view_dependencies::active_view_registry_scope(state),
        })
        .await
        .map_err(meta_error_to_api)?;
    view_dependencies::validate_active_view_registry_snapshot(&latest)
}

pub(super) fn view_has_published_view_inputs(runtime: &MaterializedViewRuntimeBinding) -> bool {
    runtime
        .input_bindings
        .iter()
        .any(|binding| matches!(binding, StandingInputBindingV1::PublishedView { .. }))
}

// Only the mutations carrying the submitted view spec or active record can
// attribute this preflight failure to the registration. Not registry reads,
// empty initialization, admin imports or later lifecycle changes.
fn view_registration_meta_error(error: MetaStoreError) -> ApiError {
    let MetaStoreError::RhizaMutationTooLarge {
        operation,
        estimated_bytes,
        preflight_limit_bytes,
        statement_count,
    } = error
    else {
        return meta_error_to_api(error);
    };
    let guidance = if operation == "create_active_view_record" {
        "bootstrap already recorded. Use a fresh view ID if the SQL changes or a published \
         input's producer baseline changes. To reduce only API metadata, retry with the \
         same view ID and the same SQL only if the producer baseline is unchanged"
    } else {
        "simplify the view definition before retrying"
    };
    let mut response = ApiError::payload_too_large(format!("{error}; {guidance}"));
    response.details = Some(json!({
        "operation": operation,
        "estimated_bytes": estimated_bytes,
        "preflight_limit_bytes": preflight_limit_bytes,
        "statement_count": statement_count,
    }));
    response
}

async fn begin_authoritative_view_bootstrap(
    state: &ApiState,
    spec: &StandingViewSpec,
    runtime: &MaterializedViewRuntimeBinding,
    input_bindings: &[StandingInputBindingV1],
) -> Result<ViewBootstrapControlV1, ApiError> {
    let meta_store = state.view_bootstrap_meta_store.as_ref().ok_or_else(|| {
        ApiError::service_unavailable(
            "materialized view admission requires authoritative bootstrap metadata",
        )
    })?;
    let plan_hash = runtime
        .logical_plan
        .as_ref()
        .and_then(|plan| plan.plan_hash.clone())
        .ok_or_else(|| {
            ApiError::bad_request("materialized view logical plan is missing plan_hash")
        })?;
    let view_spec_json =
        serde_json::to_vec(spec).map_err(|error| ApiError::internal(error.to_string()))?;
    let view_inputs = input_bindings
        .iter()
        .filter_map(|binding| match binding {
            StandingInputBindingV1::PublishedView {
                edge_id,
                producer_program_id,
                published_relation,
                bootstrap_cursor,
                ..
            } => Some(BeginViewDependencyEdgeV1 {
                edge_id: edge_id.clone(),
                producer_program_id: producer_program_id.clone(),
                producer_view_id: published_relation.producer_view_id.clone(),
                producer_generation: published_relation.producer_view_generation,
                producer_plan_hash: published_relation.producer_plan_hash.clone(),
                input_relation_id: published_relation.relation.relation_id.clone(),
                input_relation_version: published_relation.relation.relation_version.clone(),
                output_stream_id: published_relation.output_stream_id.clone(),
                output_schema_hash: published_relation.output_schema_hash.clone(),
                key_descriptor_hash: published_relation.key_descriptor_hash.clone(),
                delta_codec_identity: published_relation.delta_codec_identity.clone(),
                frontier_kind: published_relation.frontier_kind.clone(),
                bootstrap_cursor: bootstrap_cursor.clone(),
            }),
            StandingInputBindingV1::Source { .. } => None,
        })
        .collect::<Vec<_>>();
    let expected_graph_revision = if view_inputs.is_empty() {
        0
    } else {
        meta_store
            .read_view_dependency_graph_revision(&runtime.standing_program_identity.tenant_id)
            .await
            .map_err(meta_error_to_api)?
    };
    let request = BeginViewBootstrapRequest {
        tenant_id: runtime.standing_program_identity.tenant_id.clone(),
        program_id: runtime.standing_program_identity.program_id.clone(),
        view_id: spec.view_id.clone(),
        plan_hash,
        view_spec_json,
        relations: spec
            .input_relations
            .iter()
            .filter(|relation| {
                !view_inputs
                    .iter()
                    .any(|edge| edge.input_relation_id == relation.relation_id)
            })
            .map(|relation| IngestSourceRelationIdentityV1 {
                relation_id: relation.relation_id.clone(),
                relation_version: relation.relation_version.clone(),
                relation_generation: INGEST_SOURCE_IDENTITY_GENERATION_V1,
                schema_fingerprint: relation.schema_fingerprint.clone(),
            })
            .collect(),
        view_inputs,
        expected_graph_revision,
    };
    match meta_store
        .begin_view_bootstrap(request)
        .await
        .map_err(view_registration_meta_error)?
    {
        BeginViewBootstrapOutcome::Created(control)
        | BeginViewBootstrapOutcome::Duplicate(control) => Ok(control),
        BeginViewBootstrapOutcome::Conflict => Err(ApiError::conflict(format!(
            "authoritative view bootstrap conflict for `{}` (expected graph revision {expected_graph_revision})",
            spec.view_id
        ))),
    }
}

/// Per-capability SQL feature admission mode (Phase 5 gate split). Capabilities
/// that are a stable public contract use `Enabled`; capabilities that still
/// need design artifacts stay `Experimental` and reject on the public path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum FeatureAdmissionModeV1 {
    Enabled,
    Experimental,
}

/// Public view feature policy. The legacy single boolean maps to
/// `{event_time_windows: Enabled, analytic_windows: Enabled}` when set, and to
/// the Phase 5 public defaults (event-time enabled, analytic experimental)
/// when unset.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct PublicViewFeaturePolicyV1 {
    pub event_time_windows: FeatureAdmissionModeV1,
    pub analytic_windows: FeatureAdmissionModeV1,
}

impl Default for PublicViewFeaturePolicyV1 {
    fn default() -> Self {
        Self {
            event_time_windows: FeatureAdmissionModeV1::Enabled,
            analytic_windows: FeatureAdmissionModeV1::Experimental,
        }
    }
}

impl From<bool> for PublicViewFeaturePolicyV1 {
    fn from(experimental: bool) -> Self {
        if experimental {
            Self {
                event_time_windows: FeatureAdmissionModeV1::Enabled,
                analytic_windows: FeatureAdmissionModeV1::Enabled,
            }
        } else {
            Self::default()
        }
    }
}

pub(super) fn validate_public_view_feature_admission(
    state: &ApiState,
    request: &CreateViewRequest,
) -> Result<(), ApiError> {
    if request
        .correction_horizon_ns
        .is_some_and(|horizon| horizon <= 0)
    {
        return Err(ApiError::bad_request(
            "correction_horizon_ns must be positive",
        ));
    }
    let policy = state.public_view_feature_policy;
    let sql = request.sql.to_ascii_lowercase();
    let event_time_enabled = policy.event_time_windows == FeatureAdmissionModeV1::Enabled;
    if !event_time_enabled
        && (contains_sql_function_call(&sql, "tumble")
            || contains_sql_function_call(&sql, "hop")
            || contains_sql_function_call(&sql, "cumulate")
            || contains_sql_function_call(&sql, "session"))
    {
        return Err(ApiError::bad_request(
            "event-time window SQL is experimental and disabled for the public 1.0 API",
        ));
    }
    validate_analytic_window_sql(policy, &request.sql)
}

fn validate_analytic_window_sql(
    policy: PublicViewFeaturePolicyV1,
    sql: &str,
) -> Result<(), ApiError> {
    use sqlparser::ast::{visit_expressions, Expr};
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;
    use std::ops::ControlFlow;

    if policy.analytic_windows == FeatureAdmissionModeV1::Enabled {
        return Ok(());
    }
    // Leave syntax errors and dialect extensions to the planner. The runtime
    // plan gate independently enforces the policy after lowering.
    if let Ok(statements) = Parser::parse_sql(&GenericDialect {}, sql) {
        let window = visit_expressions(&statements, |expr| match expr {
            Expr::Function(function) if function.over.is_some() => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        });
        if window.is_break() {
            return Err(ApiError::bad_request(
                "analytic window SQL is experimental and disabled for the public 1.0 API",
            ));
        }
    }
    Ok(())
}

fn registered_runtime_factory(
    state: &ApiState,
    binding: &MaterializedViewRuntimeBinding,
) -> Result<Arc<dyn StandingProgramRuntimeFactory>, ApiError> {
    state
        .standing_runtime_factory(&binding.runtime_kind)?
        .ok_or_else(|| {
            ApiError::bad_request(format!(
                "standing runtime factory is not registered for runtime `{}`",
                binding.runtime_kind
            ))
        })
}

// Use the same factory as demand, but never reuse or install a resident runtime.
// Some immutable expressions fail only when applied to the private seed.
fn preflight_source_free_projection(
    state: &ApiState,
    spec: &StandingViewSpec,
    binding: &MaterializedViewRuntimeBinding,
    plan: &VelorixLogicalViewPlanV1,
) -> Result<(), ApiError> {
    let identity = &binding.standing_program_identity;
    let mut runtime = registered_runtime_factory(state, binding)?
        .create_with_resource_limits(
            identity,
            &[],
            plan,
            spec,
            &[],
            &spec.output_relations,
            state.runtime_resource_limits(),
        )
        .map_err(ApiError::bad_request)?;
    if runtime.program_identity() != identity {
        return Err(ApiError::bad_request(
            StandingProgramRuntimeError::ProgramIdentityMismatch {
                expected_program_id: identity.program_id.clone(),
                actual_program_id: runtime.program_identity().program_id.clone(),
            },
        ));
    }
    validate_runtime_schemas(runtime.as_ref(), &[], &spec.output_relations)?;
    let key = EpochIdempotencyKey::new("projection-preflight").map_err(ApiError::internal)?;
    runtime
        .apply_changes_delta_only(1, key, Vec::new())
        .map_err(ApiError::bad_request)?;
    Ok(())
}

pub(super) fn validate_public_runtime_plan_admission(
    state: &ApiState,
    plan: &VelorixLogicalViewPlanV1,
) -> Result<(), ApiError> {
    let policy = state.public_view_feature_policy;
    let event_time_enabled = policy.event_time_windows == FeatureAdmissionModeV1::Enabled;
    let analytic_enabled = policy.analytic_windows == FeatureAdmissionModeV1::Enabled;
    if !matches!(
        &plan.execution,
        VelorixLogicalViewExecutionV1::NativeDag { .. }
    ) && plan.input_relations.len() > PUBLIC_1_0_MAX_JOIN_INPUT_RELATIONS
    {
        return Err(ApiError::bad_request(format!(
            "materialized view uses {} input relations; public 1.0 supports at most {}",
            plan.input_relations.len(),
            PUBLIC_1_0_MAX_JOIN_INPUT_RELATIONS
        )));
    }
    match &plan.execution {
        VelorixLogicalViewExecutionV1::DataFusionScalar { .. } => Ok(()),
        VelorixLogicalViewExecutionV1::NativeDag {
            plan: dag,
            catalogs,
        } => {
            if !analytic_enabled
                && dag.nodes.iter().any(|n| {
                    matches!(
                        n.kind,
                        velorix_core::view_plan::generic_dag::GenericDagNodeKindV1::AnalyticWindow { .. }
                    )
                })
            {
                return Err(ApiError::bad_request(
                    "analytic window execution is experimental and disabled for the public 1.0 API",
                ));
            }
            if !event_time_enabled
                && dag.nodes.iter().any(|n| {
                    matches!(
                        n.kind,
                        velorix_core::view_plan::generic_dag::GenericDagNodeKindV1::EventTimeWindowAssign { .. }
                            | velorix_core::view_plan::generic_dag::GenericDagNodeKindV1::WatermarkGate { .. }
                    )
                })
            {
                return Err(ApiError::bad_request(
                    "event-time window execution is experimental and disabled for the public 1.0 API",
                ));
            }
            velorix_runtime::materialized_view_runtime::validate_native_dag_capability(
                plan,
                catalogs,
                &dag.output_schema,
                state.runtime_resource_limits(),
            )
            .map_err(ApiError::bad_request)
        }
        VelorixLogicalViewExecutionV1::Constant { .. } => {
            velorix_core::view_plan::validate_logical_view_plan(plan).map_err(ApiError::bad_request)
        }
        VelorixLogicalViewExecutionV1::AnalyticRowNumber { .. }
        | VelorixLogicalViewExecutionV1::AnalyticWindowFrames { .. }
        | VelorixLogicalViewExecutionV1::OrderedWindows { .. } => {
            if !analytic_enabled {
                return Err(ApiError::bad_request(
                    "analytic window execution is experimental and disabled for the public 1.0 API",
                ));
            }
            Ok(())
        }
        VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { .. } if !event_time_enabled => {
            Err(ApiError::bad_request(
                "event-time window execution is experimental and disabled for the public 1.0 API",
            ))
        }
        VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { .. }
        | VelorixLogicalViewExecutionV1::ScalarAggregateFilter { .. } => Ok(()),
        VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } => {
            validate_public_top_k_limit(plan.top_k.as_ref())
        }
        VelorixLogicalViewExecutionV1::FilterProject { plan } => {
            validate_public_top_k_limit(plan.top_k.as_ref())
        }
        VelorixLogicalViewExecutionV1::LatestByKey { plan } => {
            validate_public_top_k_limit(plan.top_k.as_ref())
        }
        VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan } => {
            validate_public_top_k_limit(plan.top_k.as_ref())
        }
        VelorixLogicalViewExecutionV1::ThreeInputInnerJoinCount { .. } => Ok(()),
        VelorixLogicalViewExecutionV1::TwoInputSemiAntiJoinProject { .. } => Ok(()),
        VelorixLogicalViewExecutionV1::IntervalJoin { .. } => Ok(()),
        VelorixLogicalViewExecutionV1::RecursiveFixpointV1 { .. } => Ok(()),
        VelorixLogicalViewExecutionV1::CrossJoin { .. } => Ok(()),
        VelorixLogicalViewExecutionV1::TemporalJoin { .. }
        | VelorixLogicalViewExecutionV1::Series { .. }
        | VelorixLogicalViewExecutionV1::UnionAll { .. }
        | VelorixLogicalViewExecutionV1::TypedMap { .. }
        | VelorixLogicalViewExecutionV1::TypedJoinProject { .. } => Ok(()),
    }
}

pub(super) fn is_verified_source_free_plan(active: &ActiveMaterializedView) -> bool {
    active
        .runtime
        .as_ref()
        .is_some_and(|binding| is_verified_source_free_binding(&active.spec, binding))
}

fn is_verified_source_free_binding(
    spec: &StandingViewSpec,
    binding: &MaterializedViewRuntimeBinding,
) -> bool {
    let Some(plan) = binding.logical_plan.as_ref() else {
        return false;
    };
    if !spec.input_relations.is_empty()
        || !binding.input_bindings.is_empty()
        || !plan.input_relations.is_empty()
        || plan.view_sql != spec.sql
        || velorix_core::view_plan::validate_logical_view_plan(plan).is_err()
    {
        return false;
    }
    let source_free = match &plan.execution {
        VelorixLogicalViewExecutionV1::Constant { .. } => true,
        VelorixLogicalViewExecutionV1::NativeDag {
            plan: dag,
            catalogs,
        } => {
            catalogs.is_empty()
                && velorix_core::view_plan::generic_dag::generic_dag_is_source_free(dag)
        }
        _ => false,
    };
    let [output] = spec.output_relations.as_slice() else {
        return false;
    };
    source_free
        && validate_materialized_standing_view_spec(spec).is_ok()
        && velorix_core::view_plan::reconstruct_source_free_plan(&spec.sql, output)
            .is_ok_and(|expected| expected == *plan)
}

pub(super) fn validate_public_top_k_limit(
    top_k: Option<&velorix_core::view_plan::SupportedTopKPlan>,
) -> Result<(), ApiError> {
    if let Some(top_k) = top_k {
        if top_k.limit > PUBLIC_1_0_MAX_TOP_K_LIMIT {
            return Err(ApiError::bad_request(format!(
                "top-k limit {} exceeds public 1.0 limit {}",
                top_k.limit, PUBLIC_1_0_MAX_TOP_K_LIMIT
            )));
        }
    }
    Ok(())
}

pub(super) fn contains_sql_function_call(sql: &str, function_name: &str) -> bool {
    sql.match_indices(function_name).any(|(index, _)| {
        let bytes = sql.as_bytes();
        if index > 0 && is_sql_identifier_byte(bytes[index - 1]) {
            return false;
        }
        let mut next = index + function_name.len();
        if next < bytes.len() && is_sql_identifier_byte(bytes[next]) {
            return false;
        }
        while next < bytes.len() && bytes[next].is_ascii_whitespace() {
            next += 1;
        }
        next < bytes.len() && bytes[next] == b'('
    })
}

pub(super) fn is_sql_identifier_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

pub(super) async fn register_materialized_view_execution(
    state: &ApiState,
    spec: &StandingViewSpec,
    api: Option<MaterializedViewApiMetadata>,
    runtime: MaterializedViewRuntimeBinding,
    lifecycle: Option<MaterializedViewLifecycleStatus>,
) -> Result<RegisterMaterializedViewOutcome, ApiError> {
    validate_materialized_standing_view_spec(spec).map_err(ApiError::bad_request)?;
    // Never let a first create silently initialize Meta beside existing S3
    // active pointers; those require the explicit all-record import operation.
    view_dependencies::read_active_view_registry_snapshot(state).await?;
    let spec_hash = view_spec_hash(spec).map_err(ApiError::bad_request)?;
    let registry = state.view_registry()?;
    let object_key = registry
        .object_key(&spec.view_id, &spec_hash)
        .map_err(materialized_view_registry_error_to_api)?;
    let bytes = serde_json::to_vec(spec).map_err(ApiError::internal)?;
    let stored_spec_bytes = match state
        .store
        .put_opts(
            &ObjectPath::from(object_key.as_str()),
            bytes.clone().into(),
            PutMode::Create.into(),
        )
        .await
    {
        Ok(_) => bytes,
        Err(object_store::Error::AlreadyExists { .. }) => registry
            .read_spec_bytes(&spec.view_id, &spec_hash)
            .await
            .map_err(materialized_view_registry_error_to_api)?,
        Err(error) => return Err(ApiError::internal(error)),
    };
    let record = ActiveMaterializedViewRecord {
        schema_version: 3,
        view_id: spec.view_id.clone(),
        spec_hash,
        execution_mode: Some(MaterializedViewExecutionMode::StandingRuntime),
        api,
        artifact: None,
        runtime: Some(runtime),
        lifecycle: Some(
            lifecycle.unwrap_or_else(MaterializedViewLifecycleStatus::standing_runtime),
        ),
    };
    registry
        .active_view_from_spec_bytes(record.clone(), &stored_spec_bytes)
        .map_err(materialized_view_registry_error_to_api)?;
    if let Some(cache) = state.materialized_read_cache.as_ref() {
        if let Ok(key) = view_dependencies::active_view_spec_cache_key(
            state,
            &registry,
            &spec.view_id,
            &record.spec_hash,
        ) {
            cache
                .insert_validated(key.clone(), bytes::Bytes::from(stored_spec_bytes))
                .await;
            cache.insert_decoded_view_spec(key, Arc::new(spec.clone()));
        }
    }
    let meta_store = state.meta_store.as_ref().ok_or_else(|| {
        ApiError::internal("active-view Meta registry is required; S3 fallback is disabled")
    })?;
    let outcome = meta_store
        .create_active_view_record(CreateActiveViewRecordRequestV1 {
            scope: view_dependencies::active_view_registry_scope(state),
            record: record.clone(),
        })
        .await
        .map_err(view_registration_meta_error)?;
    match outcome {
        CreateActiveViewRecordOutcomeV1::Created(versioned) => {
            if versioned.record != record {
                return Err(ApiError::internal(
                    "Meta created an unexpected active-view record",
                ));
            }
            Ok(RegisterMaterializedViewOutcome::Created)
        }
        CreateActiveViewRecordOutcomeV1::Duplicate(versioned) => {
            if versioned.record != record {
                return Err(ApiError::conflict(
                    "active view is already registered with different metadata",
                ));
            }
            Ok(RegisterMaterializedViewOutcome::Duplicate)
        }
        CreateActiveViewRecordOutcomeV1::Conflict => Err(ApiError::conflict(
            "active-view record already exists with different metadata",
        )),
    }
}

pub(super) fn materialized_view_runtime_binding_for_spec(
    catalogs: &[VelorixRelationCatalogV1],
    spec: &StandingViewSpec,
    input_bindings: &[StandingInputBindingV1],
    correction_horizon_ns: Option<i64>,
    resource_limits: velorix_runtime::materialized_view_runtime::RuntimeResourceLimits,
) -> Result<MaterializedViewRuntimeBinding, ApiError> {
    let mut identity =
        standing_program_identity_from_materialized_view_runtime(catalogs, spec, input_bindings)?;
    let output_schema = only_output_relation_for_runtime_binding(spec)?;
    let temporal_max_rows = 1_000_000u64.max((resource_limits.max_hot_state_bytes / 128) as u64);
    let correction_horizon_ns = correction_horizon_ns.or_else(|| {
        let [catalog] = catalogs else { return None };
        let plan = validate_supported_tumbling_window_sql(&spec.sql, catalog).ok()?;
        (plan.window_kind != velorix_core::view_plan::SupportedEventTimeWindowKind::Session
            && plan.top_k.is_none()
            && (!has_unbounded_output_order(&spec.sql) || !output_schema.primary_key.is_empty()))
        .then_some(plan.window_size_ns)
    });
    let logical_plan = if let Some(horizon_ns) = correction_horizon_ns {
        let plan = if catalogs.len() == 2 {
            velorix_core::view_plan::lower_supported_temporal_join_sql_to_logical_plan_with_options(
                &spec.sql,
                catalogs,
                output_schema,
                Some(horizon_ns),
                temporal_max_rows,
                temporal_max_rows,
            )
            .map_err(|error| {
                ApiError::bad_request(format!(
                    "correction_horizon_ns requires a supported TUMBLE, HOP, or ASOF JOIN view without TopK: {error}"
                ))
            })?
        } else if let [catalog] = catalogs {
            if has_unbounded_output_order(&spec.sql) {
                validate_ordered_keyed_schema(&spec.sql, catalogs, output_schema)?;
            }
            lower_supported_tumbling_window_sql_to_logical_plan_with_policy(
                &spec.sql,
                catalog,
                output_schema,
                Some(LateRowPolicy::CorrectWithinHorizon { horizon_ns }),
            )
            .map_err(|error| {
                ApiError::bad_request(format!(
                    "correction_horizon_ns requires a supported TUMBLE, HOP, or ASOF JOIN view without TopK: {error}"
                ))
            })?
        } else {
            return Err(ApiError::bad_request(
                "correction_horizon_ns requires a single-input TUMBLE/HOP aggregate or two-input ASOF JOIN",
            ));
        };
        // Bind configured execution semantics without changing the raw SQL hash.
        let plan_hash = plan
            .plan_hash
            .as_deref()
            .ok_or_else(|| ApiError::bad_request("correction logical plan is missing plan_hash"))?;
        identity.runtime_compatibility = format!("{}:{plan_hash}", identity.runtime_compatibility);
        plan
    } else if catalogs.len() == 2
        && velorix_core::view_plan::validate_supported_temporal_join_sql(&spec.sql, catalogs)
            .is_ok()
    {
        velorix_core::view_plan::lower_supported_temporal_join_sql_to_logical_plan_with_options(
            &spec.sql,
            catalogs,
            output_schema,
            None,
            temporal_max_rows,
            temporal_max_rows,
        )
        .map_err(|error| ApiError::bad_request(format!("unsupported temporal join: {error}")))?
    } else {
        lower_materialized_view_runtime_sql_to_logical_plan(
            spec.sql.as_str(),
            catalogs,
            output_schema,
        )?
    };
    Ok(MaterializedViewRuntimeBinding {
        runtime_kind: MATERIALIZED_VIEW_RUNTIME_NAME.to_string(),
        runtime_version: "builtin-v1".to_string(),
        standing_program_identity: identity,
        logical_plan: Some(logical_plan),
        published_relations: Vec::new(),
        input_bindings: input_bindings.to_vec(),
    })
}

fn passthrough_event_time_output_column(
    dag: &velorix_core::view_plan::generic_dag::GenericDagPlanV1,
    catalogs: &[velorix_core::relation::VelorixRelationCatalogV1],
) -> Option<String> {
    use sqlparser::{
        ast::{Expr, SelectItem, SetExpr, Statement},
        dialect::GenericDialect,
        parser::Parser,
    };
    use velorix_core::view_plan::generic_dag::GenericDagNodeKindV1;
    use velorix_core::view_plan::TypedExprKindV1;

    if catalogs.len() != 1 {
        return None;
    }
    let catalog = &catalogs[0];
    let ev_col_id = catalog.relation_schema.event_time_column_id.as_deref()?;
    let ev_name = catalog
        .relation_schema
        .columns
        .iter()
        .find(|c| c.column_id == ev_col_id)
        .map(|c| c.name.as_str())?;

    // Every node in the DAG must be strictly stateless pass-through.
    let mut node_map = BTreeMap::new();
    let mut scan_id: Option<&str> = None;
    for node in &dag.nodes {
        match &node.kind {
            GenericDagNodeKindV1::Scan { .. } => {
                if scan_id.is_some() {
                    return None;
                }
                scan_id = Some(node.node_id.as_str());
            }
            GenericDagNodeKindV1::Filter { .. }
            | GenericDagNodeKindV1::DataFusionFilter { .. }
            | GenericDagNodeKindV1::Project { .. }
            | GenericDagNodeKindV1::DataFusionProject { .. }
            | GenericDagNodeKindV1::Output { .. } => {}
            _ => return None,
        }
        node_map.insert(node.node_id.as_str(), node);
    }
    let scan_node = node_map.get(scan_id?)?;
    let mut tracked_ord = scan_node
        .fields
        .iter()
        .position(|f| f.name.eq_ignore_ascii_case(ev_name))?;
    let mut tracked_name = scan_node.fields[tracked_ord].name.clone();
    let mut cur_id = scan_node.node_id.as_str();

    // Follow linear chain from Scan to Output verifying the tracked column is unmutated.
    let mut visited = 0usize;
    while cur_id != dag.output_node_id {
        visited += 1;
        if visited > dag.nodes.len() {
            return None;
        }
        let next = dag.nodes.iter().find(|n| match &n.kind {
            GenericDagNodeKindV1::Filter { input, .. }
            | GenericDagNodeKindV1::DataFusionFilter { input, .. }
            | GenericDagNodeKindV1::Project { input, .. }
            | GenericDagNodeKindV1::DataFusionProject { input, .. }
            | GenericDagNodeKindV1::Output { input } => input == cur_id,
            _ => false,
        })?;
        match &next.kind {
            GenericDagNodeKindV1::Filter { .. }
            | GenericDagNodeKindV1::DataFusionFilter { .. }
            | GenericDagNodeKindV1::Output { .. } => {
                let f = next.fields.get(tracked_ord)?;
                tracked_name = f.name.clone();
            }
            GenericDagNodeKindV1::Project { expressions, .. } => {
                let mut found = None;
                for (idx, expr) in expressions.iter().enumerate() {
                    if let TypedExprKindV1::Column { column_id } = &expr.program.root.kind {
                        if let Some(binding) =
                            expr.bindings.iter().find(|b| &b.column_id == column_id)
                        {
                            if binding.field.node_id == cur_id
                                && binding.field.ordinal as usize == tracked_ord
                            {
                                found = Some(idx);
                                break;
                            }
                        }
                    }
                }
                let out_idx = found?;
                tracked_ord = out_idx;
                tracked_name = next.fields.get(out_idx)?.name.clone();
            }
            GenericDagNodeKindV1::DataFusionProject { projection_sql, .. } => {
                let stmts =
                    Parser::parse_sql(&GenericDialect {}, &format!("SELECT {projection_sql}"))
                        .ok()?;
                let [Statement::Query(query)] = stmts.as_slice() else {
                    return None;
                };
                let SetExpr::Select(select) = query.body.as_ref() else {
                    return None;
                };
                let mut found = None;
                for (idx, item) in select.projection.iter().enumerate() {
                    let expr = match item {
                        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
                        _ => return None,
                    };
                    if let Expr::Identifier(ident) = expr {
                        if ident.value.eq_ignore_ascii_case(&tracked_name) {
                            found = Some(idx);
                            break;
                        }
                    }
                }
                let out_idx = found?;
                tracked_ord = out_idx;
                tracked_name = next.fields.get(out_idx)?.name.clone();
            }
            _ => return None,
        }
        cur_id = next.node_id.as_str();
    }
    Some(tracked_name)
}

pub(super) fn published_relation_bindings_for_spec(
    spec: &StandingViewSpec,
    runtime: &MaterializedViewRuntimeBinding,
    input_catalogs: &[VelorixRelationCatalogV1],
    producer_view_generation: u64,
) -> Result<Vec<velorix_core::view_contract::PublishedRelationBindingV1>, ApiError> {
    let plan_hash = runtime
        .logical_plan
        .as_ref()
        .and_then(|plan| plan.plan_hash.as_deref())
        .ok_or_else(|| {
            ApiError::bad_request("materialized view logical plan is missing plan_hash")
        })?;
    let producer_event_time_col =
        runtime
            .logical_plan
            .as_ref()
            .and_then(|plan| match &plan.execution {
                VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan } => {
                    if !plan.window_end_output_column_id.is_empty() {
                        Some(plan.window_end_output_column_id.clone())
                    } else {
                        None
                    }
                }
                VelorixLogicalViewExecutionV1::TypedMap { plan } => {
                    if input_catalogs.len() != 1
                        || plan.global_group
                        || !plan.group_key_column_ids.is_empty()
                    {
                        return None;
                    }
                    let ev_col_id = input_catalogs[0]
                        .relation_schema
                        .event_time_column_id
                        .as_deref()?;
                    plan.projection
                        .iter()
                        .zip(&plan.output_columns)
                        .find_map(|(expr, out_col)| {
                            matches!(
                                &expr.root.kind,
                                velorix_core::view_plan::TypedExprKindV1::Column { column_id }
                                    if column_id == ev_col_id
                            )
                            .then(|| out_col.name.clone())
                        })
                }
                VelorixLogicalViewExecutionV1::FilterProject { plan } => {
                    if input_catalogs.len() != 1 {
                        return None;
                    }
                    let ev_col_id = input_catalogs[0]
                        .relation_schema
                        .event_time_column_id
                        .as_deref()?;
                    if plan.key_column_id == ev_col_id
                        || plan.output_key_input_column_id.as_deref() == Some(ev_col_id)
                    {
                        let out = if !plan.output_key_column_id.is_empty() {
                            &plan.output_key_column_id
                        } else {
                            &plan.key_column_id
                        };
                        Some(out.clone())
                    } else {
                        plan.typed_value_columns.iter().find_map(|col| {
                            matches!(
                                &col.program.root.kind,
                                velorix_core::view_plan::TypedExprKindV1::Column { column_id }
                                    if column_id == ev_col_id
                            )
                            .then(|| col.output_column_id.clone())
                        })
                    }
                }
                VelorixLogicalViewExecutionV1::NativeDag {
                    plan: dag,
                    catalogs,
                } => dag
                    .nodes
                    .iter()
                    .rev()
                    .find_map(|n| {
                        if let velorix_core::view_plan::generic_dag::GenericDagNodeKindV1::WatermarkGate {
                            window_end_ordinal,
                            ..
                        } = &n.kind
                        {
                            n.fields.get(*window_end_ordinal).map(|f| f.name.clone())
                        } else {
                            None
                        }
                    })
                    .or_else(|| passthrough_event_time_output_column(dag, catalogs)),
                VelorixLogicalViewExecutionV1::TemporalJoin { plan } => {
                    plan.output_columns.iter().find_map(|col| {
                        (col.side == velorix_core::view_plan::TemporalJoinSideV1::Left
                            && col.column_id == plan.left_event_time_column_id)
                            .then(|| col.output_name.clone())
                    })
                }
                _ => None,
            });
    spec.output_relations
        .iter()
        .map(|relation| {
            let mut binding = published_relation_binding_v1(
                &spec.view_id,
                producer_view_generation,
                plan_hash,
                relation,
            )
            .map_err(ApiError::bad_request)?;
            if let Some(col_name) = producer_event_time_col.as_deref() {
                if relation.columns.iter().any(|c| {
                    c.name == col_name
                        && matches!(
                            c.data_type,
                            SqlDataType::Int64 | SqlDataType::Date | SqlDataType::Timestamp { .. }
                        )
                }) {
                    binding.event_time_column_id = Some(col_name.to_string());
                }
            }
            Ok(binding)
        })
        .collect()
}

pub(super) fn published_relation_binding_for_active_view(
    active: &ActiveMaterializedView,
) -> Result<Option<PublishedRelationBindingV1>, ApiError> {
    let Some(runtime) = active.runtime.as_ref() else {
        return Ok(None);
    };
    match runtime.published_relations.as_slice() {
        [] => Ok(None),
        [binding] => Ok(Some(binding.clone())),
        bindings => Err(ApiError::internal(format!(
            "active standing view `{}` has {} published relation bindings; exactly one is supported",
            active.spec.view_id,
            bindings.len()
        ))),
    }
}

pub(super) fn only_output_relation_for_runtime_binding(
    spec: &StandingViewSpec,
) -> Result<&RelationSchema, ApiError> {
    let [output_schema] = spec.output_relations.as_slice() else {
        return Err(ApiError::bad_request(
            "materialized view runtime requires exactly one output relation",
        ));
    };
    Ok(output_schema)
}

fn validate_ordered_keyed_schema(
    sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    output_schema: &RelationSchema,
) -> Result<(), ApiError> {
    let expected = ordered_keyed_output_schema(&output_schema.relation_id, sql, catalogs)?;
    if expected.as_ref() != Some(output_schema) {
        return Err(ApiError::bad_request(
            "ordered keyed output must match the validated SQL output schema",
        ));
    }
    Ok(())
}

pub(super) fn lower_materialized_view_runtime_sql_to_logical_plan(
    sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    output_schema: &RelationSchema,
) -> Result<VelorixLogicalViewPlanV1, ApiError> {
    if catalogs.is_empty() {
        return velorix_core::view_plan::reconstruct_source_free_plan(sql, output_schema)
            .map_err(ApiError::bad_request);
    }
    let fixed_binary = has_fixed_binary_input(catalogs);
    if fixed_binary || has_unbounded_output_order(sql) {
        if !fixed_binary && !output_schema.primary_key.is_empty() {
            validate_ordered_keyed_schema(sql, catalogs, output_schema)?;
            let plan = lower_supported_sql_to_logical_plan(sql, catalogs, output_schema)
                .map_err(ApiError::bad_request)?;
            if !matches!(
                &plan.execution,
                VelorixLogicalViewExecutionV1::SingleKeySumCount { .. }
                    | VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { .. }
                    | VelorixLogicalViewExecutionV1::FilterProject { .. }
                    | VelorixLogicalViewExecutionV1::LatestByKey { .. }
                    | VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { .. }
            ) {
                return Err(ApiError::bad_request("unsupported ordered keyed execution"));
            }
            return Ok(plan);
        }
        // A bag must retain its own binding, even if a keyed family also parses the SQL.
        if let [catalog] = catalogs {
            if !fixed_binary
                && velorix_core::view_plan::validate_supported_typed_map_sql(sql, catalog).is_ok()
            {
                return velorix_core::view_plan::lower_supported_typed_map_sql_to_logical_plan(
                    sql,
                    catalog,
                    output_schema,
                )
                .map_err(ApiError::bad_request);
            }
        }
        return velorix_core::view_plan::generic_dag::lower_native_dag_to_logical_plan(
            sql,
            catalogs,
            output_schema,
        )
        .map_err(ApiError::bad_request);
    }
    if let [catalog] = catalogs {
        match lower_supported_analytic_row_number_sql_to_logical_plan(sql, catalog, output_schema) {
            Ok(plan) => return Ok(plan),
            Err(ViewPlanError::UnsupportedShape { .. }) => {}
            Err(error) => return Err(ApiError::bad_request(error)),
        }
    }
    lower_supported_sql_to_logical_plan(sql, catalogs, output_schema).map_err(ApiError::bad_request)
}

pub(super) fn standing_program_identity_from_materialized_view_runtime(
    catalogs: &[VelorixRelationCatalogV1],
    spec: &StandingViewSpec,
    input_bindings: &[StandingInputBindingV1],
) -> Result<StandingProgramIdentity, ApiError> {
    let input_schema_bytes = serde_json::to_vec(&spec.input_relations)
        .map_err(|source| ApiError::internal(source.to_string()))?;
    let output_schema_bytes = serde_json::to_vec(&spec.output_relations)
        .map_err(|source| ApiError::internal(source.to_string()))?;
    let input_catalog_hash = if input_bindings
        .iter()
        .any(|binding| matches!(binding, StandingInputBindingV1::PublishedView { .. }))
    {
        // View-on-view inputs are fenced by the full producer binding: a
        // generation, plan, schema, key, codec, or frontier change must
        // produce a different program identity and fail closed on restore.
        let mut binding_hashes = input_bindings
            .iter()
            .map(|binding| binding.input_catalog_hash().map_err(ApiError::bad_request))
            .collect::<Result<Vec<_>, ApiError>>()?;
        binding_hashes.sort();
        stable_bytes_hash(binding_hashes.join("\u{1f}").as_bytes())
    } else if catalogs.len() == 1 {
        catalogs[0].schema_fingerprint.as_str().to_string()
    } else {
        stable_bytes_hash(&input_schema_bytes)
    };
    let identity = StandingProgramIdentity {
        tenant_id: "default".to_string(),
        program_id: spec.view_id.clone(),
        view_ids: standing_program_view_ids_for_spec(spec),
        sql_hash: stable_bytes_hash(spec.sql.as_bytes()),
        input_catalog_hash,
        output_schema_hash: stable_bytes_hash(&output_schema_bytes),
        planner_identity: "velorix-logical-view-planner".to_string(),
        builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
            name: MATERIALIZED_VIEW_RUNTIME_NAME.to_string(),
            version: "builtin-v1".to_string(),
        }],
        runtime_capabilities: vec![
            "materialized_view_runtime".to_string(),
            INCREMENTAL_KEY_SEMANTICS_VERSION_V1.to_string(),
            INCREMENTAL_BAG_SEMANTICS_VERSION_V1.to_string(),
        ],
        runtime_compatibility: "velorix-materialized-view-runtime-v1".to_string(),
        checkpoint_codec_identity: "velorix-materialized-view-state-v1".to_string(),
        native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
    };
    identity.validate().map_err(ApiError::bad_request)?;
    Ok(identity)
}

pub(super) fn active_standing_runtime_identity(
    active: &ActiveMaterializedView,
) -> Option<&StandingProgramIdentity> {
    active
        .runtime
        .as_ref()
        .map(|runtime| &runtime.standing_program_identity)
}

pub(super) fn standing_program_view_ids_for_spec(spec: &StandingViewSpec) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut view_ids = Vec::new();
    for view_id in std::iter::once(&spec.view_id).chain(
        spec.output_relations
            .iter()
            .map(|schema| &schema.relation_id),
    ) {
        if seen.insert(view_id.clone()) {
            view_ids.push(view_id.clone());
        }
    }
    view_ids
}

pub(super) async fn ensure_standing_runtime_for_active_view(
    state: &ApiState,
    active: &ActiveMaterializedView,
) -> Result<Option<StandingRuntimeReplayPlan>, ApiError> {
    let Some(runtime_binding) = active.runtime.as_ref() else {
        return Ok(None);
    };
    state
        .acquire_standing_runtime_owner(
            &runtime_binding.standing_program_identity,
            &active.spec.view_id,
        )
        .await?;
    let Some((runtime, replay_plan)) = restore_or_build_standing_runtime_for_runtime_binding(
        state,
        &active.spec,
        runtime_binding,
        &active.spec.input_relations,
        &active.spec.output_relations,
    )
    .await?
    else {
        return Ok(None);
    };
    let committed_checkpoint = read_latest_standing_runtime_checkpoint(
        state,
        runtime.program_identity(),
        &active.spec.view_id,
    )
    .await?
    .as_ref()
    .map(standing_runtime_checkpoint_pointer_from_record);
    state.set_standing_runtime_committed_checkpoint(
        runtime.program_identity(),
        &active.spec.view_id,
        committed_checkpoint,
    )?;
    insert_standing_runtime(state, &active.spec.view_id, runtime)?;
    Ok(Some(replay_plan))
}

pub(super) fn build_standing_runtime_for_runtime_binding(
    state: &ApiState,
    spec: &StandingViewSpec,
    runtime_binding: &MaterializedViewRuntimeBinding,
    catalogs: &[VelorixRelationCatalogV1],
    expected_input_schemas: &[RelationSchema],
    expected_output_schemas: &[RelationSchema],
) -> Result<Option<Box<dyn StandingProgramRuntime + Send>>, ApiError> {
    state.require_local_materialization()?;
    let identity = &runtime_binding.standing_program_identity;
    if state.standing_runtime(identity, &spec.view_id)?.is_some() {
        return Ok(None);
    }
    let factory = registered_runtime_factory(state, runtime_binding)?;
    let logical_plan = runtime_binding
        .logical_plan
        .as_ref()
        .ok_or_else(|| ApiError::bad_request("standing runtime binding is missing logical plan"))?;
    let runtime = factory
        .create_with_resource_limits(
            identity,
            catalogs,
            logical_plan,
            spec,
            expected_input_schemas,
            expected_output_schemas,
            state.runtime_resource_limits(),
        )
        .map_err(ApiError::internal)?;
    if runtime.program_identity() != identity {
        return Err(ApiError::bad_request(
            StandingProgramRuntimeError::ProgramIdentityMismatch {
                expected_program_id: identity.program_id.clone(),
                actual_program_id: runtime.program_identity().program_id.clone(),
            },
        ));
    }
    validate_runtime_schemas(
        runtime.as_ref(),
        expected_input_schemas,
        expected_output_schemas,
    )?;
    Ok(Some(runtime))
}

/// Targeted cache-miss restore. The caller must hold this view's operation lock
/// through any replay of the returned plan. Keep the returned Arc until the
/// operation is finished so residency pruning cannot discard the runtime.
pub(super) fn restore_standing_runtime_resident_locked<'a>(
    state: &'a ApiState,
    active: &'a ActiveMaterializedView,
) -> impl std::future::Future<
    Output = Result<Option<(SharedStandingRuntime, Option<StandingRuntimeReplayPlan>)>, ApiError>,
> + Send
       + 'a {
    // Keep cold restore's large future out of every ingest/consumer caller's
    // inline state, including cache hits. This does not spawn or release locks.
    Box::pin(restore_standing_runtime_resident_locked_inner(
        state, active,
    ))
}

async fn restore_standing_runtime_resident_locked_inner(
    state: &ApiState,
    active: &ActiveMaterializedView,
) -> Result<Option<(SharedStandingRuntime, Option<StandingRuntimeReplayPlan>)>, ApiError> {
    state.require_local_materialization()?;
    let Some(identity) = active_standing_runtime_identity(active) else {
        return Ok(None);
    };
    if let Some(runtime) = state.standing_runtime(identity, &active.spec.view_id)? {
        return Ok(Some((runtime, None)));
    }
    // Preserve the source-first reconciliation rule: missing durable state is
    // not permission to silently perform an initial backfill on a cache miss.
    if active
        .runtime
        .as_ref()
        .is_some_and(|binding| !view_has_published_view_inputs(binding))
        && read_latest_standing_runtime_checkpoint(state, identity, &active.spec.view_id)
            .await?
            .is_none()
        && standing_runtime_create_requires_backfill(state, &active.spec).await?
    {
        return Err(ApiError::service_unavailable(
            "view requires an explicit backfill before its runtime can be restored",
        ));
    }
    let replay = ensure_standing_runtime_for_active_view(state, active).await?;
    let runtime = state
        .standing_runtime(identity, &active.spec.view_id)?
        .ok_or_else(|| {
            ApiError::service_unavailable("standing runtime unavailable after targeted restore")
        })?;
    Ok(Some((runtime, replay)))
}

pub(super) async fn restore_or_build_standing_runtime_for_runtime_binding(
    state: &ApiState,
    spec: &StandingViewSpec,
    runtime_binding: &MaterializedViewRuntimeBinding,
    expected_input_schemas: &[RelationSchema],
    expected_output_schemas: &[RelationSchema],
) -> Result<
    Option<(
        Box<dyn StandingProgramRuntime + Send>,
        StandingRuntimeReplayPlan,
    )>,
    ApiError,
> {
    state.require_local_materialization()?;
    let identity = &runtime_binding.standing_program_identity;
    if state.standing_runtime(identity, &spec.view_id)?.is_some() {
        return Ok(None);
    }
    let factory = registered_runtime_factory(state, runtime_binding)?;
    let logical_plan = runtime_binding
        .logical_plan
        .as_ref()
        .ok_or_else(|| ApiError::bad_request("standing runtime binding is missing logical plan"))?;
    let catalogs = if expected_input_schemas.is_empty()
        && is_verified_source_free_binding(spec, runtime_binding)
    {
        Vec::new()
    } else if runtime_binding.input_bindings.is_empty() {
        read_relation_catalogs_for_input_schemas(state, expected_input_schemas).await?
    } else {
        catalogs_for_input_bindings(state, runtime_binding).await?
    };

    // The logical Binary(n) alone cannot distinguish Binary from FixedSizeBinary.
    // Rebind against the actual catalogs before restoring or replaying a checkpoint.
    if has_fixed_binary_input(&catalogs)
        || matches!(&logical_plan.execution, VelorixLogicalViewExecutionV1::NativeDag { catalogs: embedded, .. } if has_fixed_binary_input(embedded))
    {
        if logical_plan.view_sql != spec.sql {
            return Err(ApiError::bad_request(
                "fixed binary view SQL binding mismatch",
            ));
        }
        velorix_core::view_plan::generic_dag::validate_native_dag_runtime_binding(
            logical_plan,
            &catalogs,
            only_output_relation_for_runtime_binding(spec)?,
        )
        .map_err(ApiError::bad_request)?;
    }
    let resource_limits = state.runtime_resource_limits();
    let (runtime, replay_plan) = if let Some(record) =
        read_latest_standing_runtime_checkpoint(state, identity, &spec.view_id).await?
    {
        record
            .checkpoint
            .validate_identity(identity)
            .map_err(ApiError::bad_request)?;
        if record.checkpoint.state_payload.is_some() {
            let replay_plan = standing_runtime_replay_plan_from_record_ref(&record);
            let factory = Arc::clone(&factory);
            let catalogs = catalogs.clone();
            let spec = spec.clone();
            let expected_input_schemas = expected_input_schemas.to_vec();
            let expected_output_schemas = expected_output_schemas.to_vec();
            (
                tokio::task::spawn_blocking(move || {
                    factory.restore_with_resource_limits(
                        record.checkpoint,
                        &catalogs,
                        &spec,
                        &expected_input_schemas,
                        &expected_output_schemas,
                        resource_limits,
                    )
                })
                .await
                .map_err(ApiError::internal)?
                .map_err(ApiError::internal)?,
                replay_plan,
            )
        } else if record.delta_checkpoint.is_some() {
            Box::pin(async {
            let head_dc = record.delta_checkpoint.clone().expect("checked above");
            let base_checkpoint_key = head_dc.base_checkpoint_key.clone();
            let base_checkpoint_epoch = head_dc.base_checkpoint_epoch;
            let base_state_payload_key = head_dc.base_state_payload_key.clone();
            let base_state_content_hash = head_dc.base_state_content_hash.clone();
            let target_epoch = record.checkpoint.logical_epoch;
            let replay_plan = standing_runtime_replay_plan_from_record_ref(&record);
            let mut chain: Vec<(u64, Box<StandingRuntimeDeltaCheckpointV1>)> = Vec::new();
            let mut current = record;
            let mut expected_len = head_dc.delta_chain_len;
            let mut base_record: Option<StandingRuntimeCheckpointRecord> = None;
            for _ in 0..=MAX_DELTA_CHAIN_REPLAY {
                let dc = current.delta_checkpoint.clone().ok_or_else(|| {
                    ApiError::bad_request("delta checkpoint chain broke before expected base")
                })?;
                if dc.schema_version != 1
                    || dc.delta_chain_len != expected_len
                    || dc.base_checkpoint_key != base_checkpoint_key
                    || dc.base_checkpoint_epoch != base_checkpoint_epoch
                    || dc.base_state_payload_key != base_state_payload_key
                    || dc.base_state_content_hash != base_state_content_hash
                {
                    return Err(ApiError::bad_request(format!(
                        "inconsistent delta checkpoint chain for view `{}`",
                        spec.view_id
                    )));
                }
                let prev_ptr = current.previous_checkpoint.clone().ok_or_else(|| {
                    ApiError::bad_request(format!(
                        "delta checkpoint chain missing ancestor pointer for view `{}`",
                        spec.view_id
                    ))
                })?;
                let prev_record =
                    checkpoint_publication::read_standing_runtime_checkpoint_header_from_pointer(
                        state,
                        &identity.tenant_id,
                        &identity.program_id,
                        &spec.view_id,
                        &prev_ptr,
                    )
                    .await?;
                chain.push((current.checkpoint.logical_epoch, dc));
                if expected_len == 1 {
                    if prev_record.delta_checkpoint.is_some()
                        || prev_record.checkpoint_key != base_checkpoint_key
                        || prev_record.checkpoint.logical_epoch != base_checkpoint_epoch
                        || prev_record.checkpoint.state_root.content_hash != base_state_content_hash
                        || prev_record.checkpoint.state_root.object_key != base_state_payload_key
                    {
                        return Err(ApiError::bad_request(format!(
                            "delta checkpoint base mismatch for view `{}`",
                            spec.view_id
                        )));
                    }
                    base_record = Some(prev_record);
                    break;
                }
                expected_len -= 1;
                current = prev_record;
            }
            let mut base_record = base_record.ok_or_else(|| {
                ApiError::bad_request(format!(
                    "delta checkpoint chain exceeded replay limit ({MAX_DELTA_CHAIN_REPLAY}) for view `{}`",
                    spec.view_id
                ))
            })?;
            checkpoint_publication::hydrate_standing_runtime_checkpoint_state_payload(
                state,
                &mut base_record,
            )
            .await?;
            base_record
                .checkpoint
                .validate_identity(identity)
                .map_err(ApiError::bad_request)?;
            let factory = Arc::clone(&factory);
            let catalogs = catalogs.clone();
            let spec_clone = spec.clone();
            let expected_input_schemas = expected_input_schemas.to_vec();
            let expected_output_schemas = expected_output_schemas.to_vec();
            let restored = tokio::task::spawn_blocking(move || {
                factory.restore_with_resource_limits(
                    base_record.checkpoint,
                    &catalogs,
                    &spec_clone,
                    &expected_input_schemas,
                    &expected_output_schemas,
                    resource_limits,
                )
            })
            .await
            .map_err(ApiError::internal)?
            .map_err(ApiError::internal)?;
            let shared: SharedStandingRuntime = Arc::new(Mutex::new(restored));
            chain.reverse();
            for (step_epoch, step_dc) in chain {
                let step_dc = *step_dc;
                let step_inputs = decode_delta_input_batches(&step_dc.input_batches)?;
                let step_key = EpochIdempotencyKey::new(step_dc.idempotency_key)
                    .map_err(ApiError::bad_request)?;
                cold_window_state::prepare_event_time_state(state, &shared, &step_inputs).await?;
                let shared_for_step = Arc::clone(&shared);
                let demand_mode = step_dc.demand_mode;
                tokio::task::spawn_blocking(move || {
                    let mut guard = shared_for_step
                        .lock()
                        .map_err(|_| ApiError::internal("standing runtime lock poisoned"))?;
                    if let Some(mode) = demand_mode {
                        guard
                            .apply_demand_changes_delta_only(
                                step_epoch,
                                step_key,
                                step_inputs,
                                mode,
                            )
                            .map_err(ApiError::internal)?;
                    } else {
                        guard
                            .apply_changes_delta_only(step_epoch, step_key, step_inputs)
                            .map_err(ApiError::internal)?;
                    }
                    Ok::<_, ApiError>(())
                })
                .await
                .map_err(ApiError::internal)??;
            }
            let runtime = Arc::try_unwrap(shared)
                .map_err(|_| ApiError::internal("delta restore runtime still shared"))?
                .into_inner()
                .map_err(|_| ApiError::internal("standing runtime lock poisoned"))?;
            if runtime.logical_epoch() != target_epoch {
                return Err(ApiError::bad_request(format!(
                    "delta checkpoint replay epoch mismatch for view `{}`: expected={target_epoch}, actual={}",
                    spec.view_id,
                    runtime.logical_epoch()
                )));
            }
            Ok::<_, ApiError>((runtime, replay_plan))
            })
            .await?
        } else if expected_input_schemas.is_empty()
            || runtime_binding
                .input_bindings
                .iter()
                .any(|binding| matches!(binding, StandingInputBindingV1::PublishedView { .. }))
        {
            // A published-input consumer checkpoint without its state payload
            // cannot be rebuilt from an empty runtime: history would silently
            // be skipped while the causal cut says otherwise. Fail closed.
            return Err(ApiError::bad_request(format!(
                "consumer view `{}` checkpoint is missing its state payload; rebuild the view explicitly before serving queries",
                spec.view_id
            )));
        } else {
            let factory = Arc::clone(&factory);
            let identity = identity.clone();
            let catalogs = catalogs.clone();
            let logical_plan = logical_plan.clone();
            let spec = spec.clone();
            let expected_input_schemas = expected_input_schemas.to_vec();
            let expected_output_schemas = expected_output_schemas.to_vec();
            (
                tokio::task::spawn_blocking(move || {
                    factory.create_with_resource_limits(
                        &identity,
                        &catalogs,
                        &logical_plan,
                        &spec,
                        &expected_input_schemas,
                        &expected_output_schemas,
                        resource_limits,
                    )
                })
                .await
                .map_err(ApiError::internal)?
                .map_err(ApiError::internal)?,
                StandingRuntimeReplayPlan::default(),
            )
        }
    } else {
        let factory = Arc::clone(&factory);
        let identity = identity.clone();
        let catalogs = catalogs.clone();
        let logical_plan = logical_plan.clone();
        let spec = spec.clone();
        let expected_input_schemas = expected_input_schemas.to_vec();
        let expected_output_schemas = expected_output_schemas.to_vec();
        (
            tokio::task::spawn_blocking(move || {
                factory.create_with_resource_limits(
                    &identity,
                    &catalogs,
                    &logical_plan,
                    &spec,
                    &expected_input_schemas,
                    &expected_output_schemas,
                    resource_limits,
                )
            })
            .await
            .map_err(ApiError::internal)?
            .map_err(ApiError::internal)?,
            StandingRuntimeReplayPlan::default(),
        )
    };
    if runtime.program_identity() != identity {
        return Err(ApiError::bad_request(
            StandingProgramRuntimeError::ProgramIdentityMismatch {
                expected_program_id: identity.program_id.clone(),
                actual_program_id: runtime.program_identity().program_id.clone(),
            },
        ));
    }
    validate_runtime_schemas(
        runtime.as_ref(),
        expected_input_schemas,
        expected_output_schemas,
    )?;
    Ok(Some((runtime, replay_plan)))
}

/// Resolves the runtime catalogs for a view's persisted input bindings:
/// registered source relations or published-view-output descriptors derived
/// from the producer's immutable binding.
pub(super) async fn catalogs_for_input_bindings(
    state: &ApiState,
    runtime_binding: &MaterializedViewRuntimeBinding,
) -> Result<Vec<VelorixRelationCatalogV1>, ApiError> {
    let mut catalogs = Vec::with_capacity(runtime_binding.input_bindings.len());
    for binding in &runtime_binding.input_bindings {
        match binding {
            StandingInputBindingV1::Source { relation, .. } => {
                catalogs.push(
                    read_relation_catalog(state, &relation.relation_id, &relation.relation_version)
                        .await?,
                );
            }
            StandingInputBindingV1::PublishedView {
                published_relation, ..
            } => {
                catalogs.push(
                    catalog_from_published_relation_binding(published_relation)
                        .map_err(ApiError::bad_request)?,
                );
            }
        }
    }
    if catalogs.is_empty() {
        return Err(ApiError::bad_request(
            "standing runtime binding has no resolvable input catalogs",
        ));
    }
    Ok(catalogs)
}

pub(super) fn validate_runtime_schemas(
    runtime: &(dyn StandingProgramRuntime + Send),
    expected_input_schemas: &[RelationSchema],
    expected_output_schemas: &[RelationSchema],
) -> Result<(), ApiError> {
    let actual_input_schemas = runtime.input_schemas();
    if actual_input_schemas != expected_input_schemas {
        return Err(ApiError::bad_request(
            "standing runtime input schemas do not match runtime metadata",
        ));
    }
    let actual_output_schemas = runtime.output_schemas();
    if actual_output_schemas != expected_output_schemas {
        return Err(ApiError::bad_request(
            "standing runtime output schemas do not match runtime metadata",
        ));
    }

    Ok(())
}

pub(super) fn insert_standing_runtime(
    state: &ApiState,
    view_id: &str,
    runtime: Box<dyn StandingProgramRuntime + Send>,
) -> Result<(), ApiError> {
    state.require_local_materialization()?;
    let key = standing_runtime_key(runtime.program_identity(), view_id);
    let mut runtimes = state
        .standing_runtimes
        .runtimes
        .lock()
        .map_err(|_| ApiError::internal("standing runtime registry lock poisoned"))?;
    runtimes.insert(key, Arc::new(Mutex::new(runtime)));
    Ok(())
}

pub(super) fn remove_standing_runtime(
    state: &ApiState,
    identity: &StandingProgramIdentity,
    view_id: &str,
) -> Result<(), ApiError> {
    remove_standing_runtime_if_present(state, identity, view_id).map(|_| ())
}

pub(super) fn remove_standing_runtime_if_present(
    state: &ApiState,
    identity: &StandingProgramIdentity,
    view_id: &str,
) -> Result<bool, ApiError> {
    let mut runtimes = state
        .standing_runtimes
        .runtimes
        .lock()
        .map_err(|_| ApiError::internal("standing runtime registry lock poisoned"))?;
    let key = standing_runtime_key(identity, view_id);
    let removed_runtime = runtimes.remove(&key).is_some();
    let mut local_state = state
        .standing_runtimes
        .local_state
        .lock()
        .map_err(|_| ApiError::internal("standing runtime local state lock poisoned"))?;
    let removed_local_state = local_state.remove(&key).is_some();
    Ok(removed_runtime || removed_local_state)
}

pub(super) fn validate_materialized_runtime_spec_admission(
    spec: &StandingViewSpec,
) -> Result<(), ApiError> {
    validate_materialized_standing_view_spec(spec).map_err(ApiError::bad_request)?;
    validate_materialized_runtime_relation_schemas_admission(
        "spec.input_relations",
        &spec.input_relations,
    )?;
    validate_materialized_runtime_relation_schemas_admission(
        "spec.output_relations",
        &spec.output_relations,
    )?;
    Ok(())
}

pub(super) fn validate_materialized_runtime_relation_schemas_admission(
    field: &str,
    schemas: &[RelationSchema],
) -> Result<(), ApiError> {
    for schema in schemas {
        for column in &schema.columns {
            validate_materialized_runtime_sql_type_admission(
                &format!("{field}.{}.{}", schema.relation_id, column.name),
                &column.data_type,
            )?;
        }
    }
    Ok(())
}

pub(super) fn validate_materialized_runtime_sql_type_admission(
    field: &str,
    data_type: &SqlDataType,
) -> Result<(), ApiError> {
    match data_type {
        SqlDataType::Timestamp {
            timezone: Some(timezone),
        } => Err(ApiError::bad_request(format!(
            "materialized runtime admission rejected `{field}`: timezone-bearing timestamps are not supported yet; timezone={timezone}"
        ))),
        SqlDataType::Array { element_type } => {
            validate_materialized_runtime_sql_type_admission(field, element_type)
        }
        SqlDataType::Struct { fields } => {
            for struct_field in fields {
                validate_materialized_runtime_sql_type_admission(
                    &format!("{field}.{}", struct_field.name),
                    &struct_field.data_type,
                )?;
            }
            Ok(())
        }
        SqlDataType::Map {
            key_type,
            value_type,
        } => {
            validate_materialized_runtime_sql_type_admission(&format!("{field}.key"), key_type)?;
            validate_materialized_runtime_sql_type_admission(&format!("{field}.value"), value_type)
        }
        other => {
            arrow_data_type_from_sql_data_type(other)?;
            Ok(())
        }
    }
}

pub(super) fn standing_runtime_key(
    identity: &StandingProgramIdentity,
    view_id: &str,
) -> StandingRuntimeKey {
    StandingRuntimeKey {
        tenant_id: identity.tenant_id.clone(),
        program_id: identity.program_id.clone(),
        view_id: view_id.to_string(),
    }
}

pub(super) fn standing_runtime_owner_token_from_claim(
    claim: &StandingRuntimeOwnerClaim,
) -> StandingRuntimeOwnerToken {
    StandingRuntimeOwnerToken {
        tenant_id: claim.tenant_id.clone(),
        program_id: claim.program_id.clone(),
        view_id: claim.view_id.clone(),
        owner_id: claim.owner_id.clone(),
        owner_epoch: claim.owner_epoch,
    }
}

pub(super) fn process_incarnation_owner_id(operator_id: String) -> Result<String, ApiError> {
    let operator_id = operator_id.trim();
    if operator_id.is_empty() {
        return Err(ApiError::bad_request("operator_id must not be empty"));
    }
    let boot_nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| ApiError::internal("system clock is before unix epoch"))?
        .as_nanos();
    Ok(format!(
        "{operator_id}/pid-{}/boot-{boot_nanos}",
        std::process::id()
    ))
}

#[test]
fn only_registration_maps_the_rhiza_preflight_to_413() {
    let limit = |operation| MetaStoreError::RhizaMutationTooLarge {
        operation,
        estimated_bytes: 132_000,
        preflight_limit_bytes: 131_072,
        statement_count: 2,
    };
    let rejected = view_registration_meta_error(limit("begin_view_bootstrap"));
    assert_eq!(rejected.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(rejected.message.contains("simplify the view definition"));
    assert!(!rejected.message.contains("fresh view ID"));
    let details = rejected.details.unwrap();
    assert_eq!(details["operation"], "begin_view_bootstrap");
    assert_eq!(details["estimated_bytes"], 132_000);
    assert_eq!(details["preflight_limit_bytes"], 131_072);
    let active = view_registration_meta_error(limit("create_active_view_record"));
    assert_eq!(active.status, StatusCode::PAYLOAD_TOO_LARGE);
    let details = active.details.unwrap();
    assert_eq!(details["operation"], "create_active_view_record");
    let message = active.message;
    assert!(message.contains("bootstrap already recorded"));
    assert!(message.contains("Use a fresh view ID if the SQL changes"));
    assert!(message.contains("or a published input's producer baseline changes"));
    assert!(message.contains("reduce only API metadata"));
    assert!(message.contains("same view ID and the same SQL"));
    assert!(message.contains("only if the producer baseline is unchanged"));
    assert_eq!(
        meta_error_to_api(limit("begin_view_bootstrap")).status,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    let opaque = MetaStoreError::RhizaInvalidRequest {
        operation: "create_active_view_record",
        context: "stage=commit_scoped_diff".into(),
    };
    assert_eq!(
        view_registration_meta_error(opaque).status,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[cfg(test)]
mod analytic_window_policy_tests {
    use super::*;

    fn scores_plan(sql: &str) -> VelorixLogicalViewPlanV1 {
        let catalog = crate::tests::test_scores_catalog();
        let outputs = MaterializedViewRuntimeFactory
            .output_schemas_for_view_request(
                "scores_view",
                sql,
                &catalog,
                catalog.schema_fingerprint.as_str(),
            )
            .unwrap()
            .expect("scores output schema");
        lower_materialized_view_runtime_sql_to_logical_plan(sql, &[catalog], &outputs[0]).unwrap()
    }

    async fn public_state() -> ApiState {
        crate::tests::test_api_state_with_store(
            Arc::new(object_store::memory::InMemory::new()),
            "window-policy",
            false,
        )
        .await
        .with_experimental_advanced_view_features(false)
    }

    #[tokio::test]
    async fn runtime_gates_each_specialized_analytic_plan() {
        use VelorixLogicalViewExecutionV1 as Execution;

        let row_number = scores_plan(
            "SELECT user_id, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY score DESC, user_id ASC) AS rn FROM scores",
        );
        let frame = scores_plan(
            "SELECT user_id, LAG(score, 1) OVER (PARTITION BY user_id ORDER BY score) AS prev FROM scores",
        );
        let ordered =
            scores_plan("SELECT user_id, LAG(score) OVER (ORDER BY score) AS prev FROM scores");
        assert!(matches!(
            row_number.execution,
            Execution::AnalyticRowNumber { .. }
        ));
        assert!(matches!(
            frame.execution,
            Execution::AnalyticWindowFrames { .. }
        ));
        assert!(matches!(
            ordered.execution,
            Execution::OrderedWindows { .. }
        ));

        let explicit_offset = scores_plan(
            "SELECT user_id, LEAD(score, 1) OVER (PARTITION BY score ORDER BY score ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS next_score FROM scores",
        );
        assert!(matches!(
            explicit_offset.execution,
            Execution::AnalyticWindowFrames { .. }
        ));
        let filtered = scores_plan(
            "SELECT user_id, FIRST_VALUE(score) OVER (PARTITION BY score ORDER BY score ROWS 1 PRECEDING) AS v FROM scores WHERE score >= 20 QUALIFY v = 20",
        );
        assert!(
            matches!(&filtered.execution, Execution::OrderedWindows { plan }
            if plan.predicate_expr.is_some() && plan.qualify_expr.is_some())
        );
        let peers = scores_plan(
            "SELECT user_id, LAST_VALUE(user_id) OVER (PARTITION BY score ORDER BY score) AS v FROM scores",
        );
        assert!(matches!(peers.execution, Execution::OrderedWindows { .. }));

        let mut state = public_state().await;
        let plans = [
            &row_number,
            &frame,
            &ordered,
            &explicit_offset,
            &filtered,
            &peers,
        ];
        for plan in plans {
            let error = validate_public_runtime_plan_admission(&state, plan).unwrap_err();
            assert!(
                error.message.contains("analytic window execution"),
                "{error:?}"
            );
        }
        state.public_view_feature_policy.analytic_windows = FeatureAdmissionModeV1::Enabled;
        for plan in plans {
            validate_public_runtime_plan_admission(&state, plan).unwrap();
        }
    }

    #[tokio::test]
    async fn ordinary_order_by_keeps_its_top_k_policy() {
        let state = public_state().await;
        let sql = "SELECT user_id, score FROM scores ORDER BY score DESC";
        validate_analytic_window_sql(state.public_view_feature_policy, sql).unwrap();
        validate_public_runtime_plan_admission(&state, &scores_plan(sql)).unwrap();

        let plan = scores_plan(&format!("{sql} LIMIT 2"));
        assert!(matches!(
            &plan.execution,
            VelorixLogicalViewExecutionV1::FilterProject { plan } if plan.top_k.is_some()
        ));
        validate_public_runtime_plan_admission(&state, &plan).unwrap();

        let oversized = scores_plan(&format!("{sql} LIMIT {}", PUBLIC_1_0_MAX_TOP_K_LIMIT + 1));
        let error = validate_public_runtime_plan_admission(&state, &oversized).unwrap_err();
        assert!(error.message.contains("top-k limit"), "{error:?}");
    }

    #[test]
    fn analytic_windows_require_explicit_enablement() {
        for sql in [
            "SELECT row_number() OVER (ORDER BY score) FROM scores",
            "SELECT sum(score) /* gap */ OVER (ORDER BY score ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM scores",
            "SELECT * FROM (SELECT rank() OVER w FROM scores WINDOW w AS (ORDER BY score)) AS ranked",
        ] {
            assert!(
                validate_analytic_window_sql(PublicViewFeaturePolicyV1::default(), sql).is_err(),
                "{sql}"
            );
            validate_analytic_window_sql(PublicViewFeaturePolicyV1::from(true), sql).unwrap();
        }
    }

    #[test]
    fn non_window_text_does_not_require_analytic_enablement() {
        for sql in [
            "SELECT 'OVER'",
            "SELECT 'row_number() OVER ()'",
            "SELECT 1 /* rank() OVER () */",
            "SELECT 1 -- dense_rank() OVER ()",
            "SELECT score AS \"over\" FROM scores",
        ] {
            validate_analytic_window_sql(PublicViewFeaturePolicyV1::default(), sql).unwrap();
        }
    }
}
