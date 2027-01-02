//! Request-driven materialization controls. No task is spawned by this module.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;
use velorix_core::processed_spans::ProcessedSpans;

pub(super) type ComputeSlot = Option<Arc<tokio::sync::OwnedSemaphorePermit>>;

/// Request-stage timer for bounded demand diagnostics. Stage names are static
/// and deliberately exclude request, view, relation, and object identities.
pub(super) struct DemandQueryStageTimer {
    stage: &'static str,
    started: Instant,
    enabled: bool,
}

impl DemandQueryStageTimer {
    pub(super) fn new(stage: &'static str) -> Self {
        Self {
            stage,
            started: Instant::now(),
            enabled: std::env::var_os("VELORIX_DEMAND_QUERY_DIAGNOSTICS").is_some(),
        }
    }
}

impl Drop for DemandQueryStageTimer {
    fn drop(&mut self) {
        if self.enabled {
            eprintln!(
                "demand_query_stage stage={} elapsed_us={}",
                self.stage,
                self.started.elapsed().as_micros()
            );
        }
    }
}

fn demand_preflight_result(result: &'static str) {
    if std::env::var_os("VELORIX_DEMAND_QUERY_DIAGNOSTICS").is_some() {
        eprintln!(
            "demand_query_stage stage=completed_demand_preflight_result result={result} source_prep=0 output_write=0"
        );
    }
}

#[path = "demand_materialization_published.rs"]
mod published;

pub(super) use published::completed_published_preflight;

#[cfg(test)]
pub(super) use published::validate_source_free_completed_control;

#[path = "demand_migration.rs"]
mod migration;

#[cfg(test)]
pub(super) async fn migration_read_bytes_for_test(
    state: &ApiState,
    active: &ActiveMaterializedView,
    max_bytes: usize,
) -> Result<(Option<StandingRuntimeCheckpointRecord>, usize), ApiError> {
    migration::read_checkpoint(state, active, max_bytes).await
}

/// Sparse work is attached to the same fenced checkpoint as its operator state.
/// Artifact keys are hashes of authenticated immutable publication identities.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct DemandCheckpoint {
    pub(super) schema_version: u32,
    pub(super) spec_hash: String,
    pub(super) plan_hash: String,
    pub(super) output_schema_hash: String,
    pub(super) paused: bool,
    pub(super) order: DemandOrder,
    pub(super) artifacts: BTreeMap<String, DemandArtifactProgress>,
    pub(super) certificates: Vec<DemandCertificate>,
    /// Only full dependency completion permits the ordinary producer protocol.
    pub(super) full_complete: bool,
    /// Authenticated snapshot of every reachable physical relation at seal
    /// time. Only completed producers may supply this proof to a consumer.
    /// None is not equivalent to a proven source-free closure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) root_cuts: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) event_time_replay_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) event_time_output_readiness:
        Vec<velorix_core::standing_program::InputEventTimeFrontier>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct DemandArtifactProgress {
    pub(super) artifact_key: String,
    pub(super) artifact_hash: String,
    pub(super) applied: ProcessedSpans,
    /// Every row in these spans was inspected for this scope. Rows outside the
    /// scope are not added to `applied`, so a different scope can process them.
    pub(super) inspected: BTreeMap<String, ProcessedSpans>,
    /// Present only after authenticating the complete immutable source envelope.
    /// The wrapper distinguishes an authenticated absent watermark from legacy
    /// progress which has not retained watermark evidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) source_watermark: Option<DemandSourceWatermark>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct DemandSourceWatermark {
    pub(super) watermark: Option<InputEventTimeWatermark>,
}

impl DemandArtifactProgress {
    fn selected_source_runs(
        &self,
        input: &RelationInputBatch,
        interval: [u64; 2],
        may_match: &[bool],
    ) -> Result<Vec<RelationInputBatch>, ApiError> {
        let mut runs = Vec::new();
        let mut ordinal = interval[0];
        while ordinal < interval[1] {
            if !may_match[(ordinal - interval[0]) as usize] || self.applied.contains(ordinal) {
                ordinal += 1;
                continue;
            }
            let start = ordinal;
            while ordinal < interval[1]
                && may_match[(ordinal - interval[0]) as usize]
                && !self.applied.contains(ordinal)
            {
                ordinal += 1;
            }
            let mut run = input.clone();
            run.start_offset_inclusive = input
                .start_offset_inclusive
                .checked_add(start)
                .ok_or_else(|| ApiError::bad_request("source run offset overflow"))?;
            run.end_offset_exclusive = input
                .start_offset_inclusive
                .checked_add(ordinal)
                .ok_or_else(|| ApiError::bad_request("source run offset overflow"))?;
            run.batches.clear();
            let mut base = 0u64;
            for batch in &input.batches {
                let end = base
                    .checked_add(batch.num_rows() as u64)
                    .ok_or_else(|| ApiError::bad_request("source ordinal overflow"))?;
                let lo = base.max(start);
                let hi = end.min(ordinal);
                if lo < hi {
                    run.batches
                        .push(batch.slice((lo - base) as usize, (hi - lo) as usize));
                }
                base = end;
            }
            runs.push(run);
        }
        if runs.is_empty() {
            // Retain authenticated partition watermark evidence without
            // claiming that any inspected-but-excluded ordinal was applied.
            let mut evidence = input.clone();
            evidence.batches.clear();
            evidence.end_offset_exclusive = evidence.start_offset_inclusive;
            runs.push(evidence);
        }
        Ok(runs)
    }

    /// Select one bounded inspection interval. Selection does not mutate durable
    /// progress; the caller installs the updated clone only with its checkpoint.
    pub(super) fn next_inspection(
        &self,
        scope: &str,
        order: DemandOrder,
        max_rows: usize,
    ) -> Option<[u64; 2]> {
        if max_rows == 0 {
            return None;
        }
        let empty = ProcessedSpans::new(self.applied.rows_total());
        let scan = self.inspected.get(scope).unwrap_or(&empty);
        let runs = scan.unprocessed_runs();
        let limit = u64::try_from(max_rows).unwrap_or(u64::MAX);
        match order {
            DemandOrder::Forward => runs
                .first()
                .map(|&[start, end]| [start, start + (end - start).min(limit)]),
            DemandOrder::Reverse => runs
                .last()
                .map(|&[start, end]| [end - (end - start).min(limit), end]),
        }
    }

    /// Slice an authenticated artifact without changing its physical row order.
    /// Predicate evidence must contain exactly one entry per inspected ordinal.
    /// The returned progress remains speculative until the enclosing fenced CAS.
    #[cfg(test)]
    pub(super) fn stage_inspection(
        &self,
        input: &RelationInputBatch,
        scope: &str,
        interval: [u64; 2],
        may_match: &[bool],
    ) -> Result<(Self, RelationInputBatch), ApiError> {
        self.stage_inspection_inner(input, scope, interval, may_match, None)
    }

    pub(super) fn stage_inspection_with_lease(
        &self,
        input: &RelationInputBatch,
        scope: &str,
        interval: [u64; 2],
        may_match: &[bool],
        lease: &owner_lease::BackfillOwnerLease,
    ) -> Result<(Self, RelationInputBatch), ApiError> {
        self.stage_inspection_inner(input, scope, interval, may_match, Some(lease))
    }

    fn stage_inspection_inner(
        &self,
        input: &RelationInputBatch,
        scope: &str,
        interval: [u64; 2],
        may_match: &[bool],
        lease: Option<&owner_lease::BackfillOwnerLease>,
    ) -> Result<(Self, RelationInputBatch), ApiError> {
        let [start, end] = interval;
        let mut rows_total = 0u64;
        for batch in &input.batches {
            if let Some(lease) = lease {
                lease.ensure_owned()?;
            }
            rows_total = rows_total
                .checked_add(u64::try_from(batch.num_rows()).map_err(ApiError::internal)?)
                .ok_or_else(|| ApiError::bad_request("demand artifact row count overflow"))?;
        }
        if rows_total != self.applied.rows_total()
            || start >= end
            || end > rows_total
            || u64::try_from(may_match.len()).map_err(ApiError::internal)? != end - start
        {
            return Err(ApiError::bad_request(
                "demand inspection ordinals do not match authenticated artifact",
            ));
        }
        let mut staged = self.clone();
        let mut batches = Vec::new();
        let mut base = 0u64;
        for batch in &input.batches {
            if let Some(lease) = lease {
                lease.ensure_owned()?;
            }
            let batch_end = base + u64::try_from(batch.num_rows()).map_err(ApiError::internal)?;
            let mut ordinal = start.max(base);
            let bound = end.min(batch_end);
            while ordinal < bound {
                let selected = may_match
                    [usize::try_from(ordinal - start).map_err(ApiError::internal)?]
                    && !self.applied.contains(ordinal);
                if !selected {
                    ordinal += 1;
                    continue;
                }
                let run_start = ordinal;
                ordinal += 1;
                while ordinal < bound
                    && may_match[usize::try_from(ordinal - start).map_err(ApiError::internal)?]
                    && !self.applied.contains(ordinal)
                {
                    ordinal += 1;
                }
                batches.push(batch.slice(
                    usize::try_from(run_start - base).map_err(ApiError::internal)?,
                    usize::try_from(ordinal - run_start).map_err(ApiError::internal)?,
                ));
                staged
                    .applied
                    .insert(run_start, ordinal)
                    .map_err(ApiError::bad_request)?;
            }
            base = batch_end;
        }
        staged
            .inspected
            .entry(scope.to_owned())
            .or_insert_with(|| ProcessedSpans::new(rows_total))
            .insert(start, end)
            .map_err(ApiError::bad_request)?;
        let mut selected = input.clone();
        if batches.is_empty() {
            let schema = input
                .batches
                .first()
                .ok_or_else(|| {
                    ApiError::bad_request("authenticated source artifact has no batch schema")
                })?
                .schema();
            batches.push(RecordBatch::new_empty(schema));
        }
        selected.batches = batches;
        // Sparse ordinals are tracked above; a contiguous source frontier must
        // not move until all preceding artifacts and their gaps are processed.
        selected.start_offset_inclusive = 0;
        selected.end_offset_exclusive = 0;
        selected.event_time_watermark = None;
        Ok((staged, selected))
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct DemandCertificate {
    pub(super) scope_sql: Option<String>,
    pub(super) scope_hash: String,
    pub(super) captured_cut_hash: String,
}

fn physical_root_cuts(
    cuts: &[RelationIngestSourceIdentityCutV1],
) -> Result<BTreeMap<String, String>, ApiError> {
    let mut roots = BTreeMap::new();
    for cut in cuts {
        // Include schema, version, generation, namespace, partition offsets
        // and publication identities, including an empty relation's identity.
        let digest = stable_bytes_hash(&serde_json::to_vec(cut).map_err(ApiError::internal)?);
        if roots
            .insert(cut.relation.relation_id.clone(), digest)
            .is_some()
        {
            return Err(ApiError::bad_request("ambiguous physical input relation"));
        }
    }
    Ok(roots)
}

impl DemandCheckpoint {
    pub(super) fn validate_checkpoint(
        &self,
        checkpoint: &RuntimeCheckpoint,
    ) -> Result<(), ApiError> {
        if self.schema_version != 1
            || self.spec_hash.is_empty()
            || self.plan_hash.is_empty()
            || self
                .event_time_replay_id
                .as_ref()
                .is_some_and(|id| id != &format!("demand:{}:{}", self.spec_hash, self.plan_hash))
            || self.output_schema_hash != checkpoint.identity.output_schema_hash
        {
            return Err(ApiError::bad_request(
                "demand checkpoint identity is invalid",
            ));
        }
        for (key, progress) in &self.artifacts {
            if key != &progress.artifact_key
                || progress.artifact_key.is_empty()
                || progress.artifact_hash.is_empty()
                || progress
                    .inspected
                    .values()
                    .any(|scan| scan.rows_total() != progress.applied.rows_total())
            {
                return Err(ApiError::bad_request("demand artifact progress is invalid"));
            }
        }
        if self.full_complete
            && self
                .artifacts
                .values()
                .any(|artifact| !artifact.applied.is_complete())
        {
            return Err(ApiError::bad_request(
                "complete demand checkpoint contains unapplied artifact ordinals",
            ));
        }
        let mut certified_scopes = BTreeSet::new();
        for certificate in &self.certificates {
            if certificate.scope_hash != scope_hash(certificate.scope_sql.as_deref())?
                || certificate.captured_cut_hash.is_empty()
                || !certified_scopes.insert(&certificate.scope_hash)
            {
                return Err(ApiError::bad_request("demand scope certificate is invalid"));
            }
        }
        Ok(())
    }
}

fn full_scope_hash() -> &'static str {
    static FULL_SCOPE_HASH: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    FULL_SCOPE_HASH.get_or_init(|| {
        stable_bytes_hash(
            &serde_json::to_vec(&(1u32, None::<&str>)).expect("static full scope tuple"),
        )
    })
}

pub(super) fn scope_hash(scope: Option<&str>) -> Result<String, ApiError> {
    match scope {
        None => Ok(full_scope_hash().to_owned()),
        Some(scope) => Ok(stable_bytes_hash(
            &serde_json::to_vec(&(1u32, Some(scope))).map_err(ApiError::internal)?,
        )),
    }
}

pub(super) fn source_prep_diagnostic(
    lease: &owner_lease::BackfillOwnerLease,
) -> Result<(), ApiError> {
    lease.ensure_owned()?;
    if std::env::var_os("VELORIX_DEMAND_QUERY_DIAGNOSTICS").is_some() {
        eprintln!(
            "demand_query_stage stage=source_artifact_prep_start owner_epoch={} local_owner=1",
            lease
                .owner
                .as_ref()
                .map_or_else(|| "none".to_owned(), |owner| owner.owner_epoch.to_string()),
        );
    }
    Ok(())
}

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct DemandOutcome {
    pub(super) checkpoint_epoch: Option<u64>,
    pub(super) work_units: usize,
    pub(super) status: String,
    pub(super) complete: bool,
    pub(super) processed_rows: u64,
    pub(super) read_bytes: usize,
    pub(super) remaining_rows: u64,
    pub(super) dependency_mode: String,
    #[serde(default)]
    pub(super) buffered_resident: bool,
    #[serde(skip)]
    pub(super) remote_owner_endpoint: Option<String>,
    #[serde(skip)]
    pub(super) checkpoint_record: Option<Arc<StandingRuntimeCheckpointRecord>>,
}

/// Resolve only the requested view's transitive dependencies. Repeated edges
/// share producer work, but retain distinct edge identities at application.
pub(super) async fn demand_dependency_order_from_snapshot(
    _state: &ApiState,
    target: &ActiveMaterializedView,
    snapshot: &ActiveViewReadSnapshot,
) -> Result<Vec<ActiveMaterializedView>, ApiError> {
    let mut pending = vec![(target.clone(), false)];
    let mut visiting = BTreeSet::new();
    let mut complete = BTreeSet::new();
    let mut ordered = Vec::new();
    while let Some((active, exiting)) = pending.pop() {
        let id = active.spec.view_id.clone();
        if exiting {
            visiting.remove(&id);
            if complete.insert(id) {
                ordered.push(active);
            }
            continue;
        }
        if complete.contains(&id) {
            continue;
        }
        if !visiting.insert(id.clone()) {
            return Err(ApiError::bad_request("cycle in demand dependency closure"));
        }
        let binding = active
            .runtime
            .as_ref()
            .ok_or_else(|| ApiError::bad_request("demand dependency has no standing runtime"))?;
        let mut producers = BTreeMap::new();
        for input in &binding.input_bindings {
            if let StandingInputBindingV1::PublishedView {
                published_relation, ..
            } = input
            {
                let producer = snapshot
                    .views()
                    .iter()
                    .find(|active| active.spec.view_id == published_relation.producer_view_id)
                    .cloned()
                    .ok_or_else(|| {
                        ApiError::bad_request(format!(
                            "demand producer view `{}` is absent from the active registry snapshot",
                            published_relation.producer_view_id
                        ))
                    })?;
                if published_relation_binding_for_active_view(&producer)?.as_ref()
                    != Some(published_relation)
                {
                    return Err(ApiError::conflict(
                        "demand producer generation or schema differs from captured declaration",
                    ));
                }
                producers.insert(producer.spec.view_id.clone(), producer);
            }
        }
        pending.push((active, true));
        for producer in producers.into_values().rev() {
            pending.push((producer, false));
        }
    }
    Ok(ordered)
}

pub(super) fn demand_root_from_snapshot(
    target: &ActiveMaterializedView,
    snapshot: &ActiveViewReadSnapshot,
) -> Result<ActiveMaterializedView, ApiError> {
    let current = snapshot
        .views()
        .iter()
        .find(|active| active.spec.view_id == target.spec.view_id)
        .ok_or_else(|| {
            ApiError::conflict(format!(
                "demand target `{}` is absent from the active registry snapshot; retry the request",
                target.spec.view_id
            ))
        })?;
    if current != target {
        return Err(ApiError::conflict(format!(
            "demand target `{}` changed after it was read; retry the request",
            target.spec.view_id
        )));
    }
    Ok(current.clone())
}

/// Share one work budget across the requested dependency closure. Ancestors
/// are conservatively materialized in full; the target may use a narrow proof.
pub(super) async fn materialize_demand(
    state: &ApiState,
    target: &ActiveMaterializedView,
    request: &DemandRequest,
    order: DemandOrder,
    query_priority: bool,
) -> Result<DemandOutcome, ApiError> {
    materialize_demand_with_snapshot(state, target, request, order, query_priority, None).await
}

pub(super) async fn materialize_demand_with_snapshot(
    state: &ApiState,
    target: &ActiveMaterializedView,
    request: &DemandRequest,
    order: DemandOrder,
    query_priority: bool,
    pinned_snapshot: Option<ActiveViewReadSnapshot>,
) -> Result<DemandOutcome, ApiError> {
    request.budget.validate()?;
    // Isolate deep demand materialization + dependency resolution from the
    // caller's Axum/Tower/query_serving poll stack while preserving caller
    // cancellation via AbortOnDrop.
    struct AbortOnDrop(tokio::task::AbortHandle);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let state = state.clone();
    let target = target.clone();
    let request = request.clone();
    let handle = tokio::spawn(async move {
        match tokio::time::timeout(
            std::time::Duration::from_millis(request.budget.max_duration_ms),
            Box::pin(materialize_demand_with_snapshot_inner(
                &state,
                &target,
                &request,
                order,
                query_priority,
                pinned_snapshot,
            )),
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(_) => Ok(DemandOutcome {
                checkpoint_epoch: None,
                work_units: 0,
                status: "dependency_pending".into(),
                complete: false,
                processed_rows: 0,
                read_bytes: 0,
                remaining_rows: 1,
                dependency_mode: "full_closure".into(),
                buffered_resident: false,
                remote_owner_endpoint: None,
                checkpoint_record: None,
            }),
        }
    });
    let _abort_on_drop = AbortOnDrop(handle.abort_handle());
    handle.await.map_err(ApiError::internal)?
}

async fn materialize_demand_with_snapshot_inner(
    state: &ApiState,
    target: &ActiveMaterializedView,
    request: &DemandRequest,
    order: DemandOrder,
    query_priority: bool,
    pinned_snapshot: Option<ActiveViewReadSnapshot>,
) -> Result<DemandOutcome, ApiError> {
    let started = std::time::Instant::now();
    let snapshot = match pinned_snapshot {
        Some(snapshot)
            if !target
                .runtime
                .as_ref()
                .is_some_and(view_has_published_view_inputs)
                && snapshot.view(&target.spec.view_id).is_some() =>
        {
            snapshot
        }
        Some(snapshot) => {
            ActiveViewReadSnapshot::resolve_demand_closure(
                state,
                snapshot.registry_snapshot(),
                &target.spec.view_id,
                std::time::Duration::ZERO,
            )
            .await?
        }
        None => ActiveViewReadSnapshot::load_demand_closure(state, &target.spec.view_id).await?,
    };
    let root = demand_root_from_snapshot(target, &snapshot)?;
    let closure = demand_dependency_order_from_snapshot(state, &root, &snapshot).await?;
    let mut used_rows = 0u64;
    let mut used_bytes = 0usize;
    let mut used_units = 0usize;
    for active in closure {
        let is_target = active.spec.view_id == target.spec.view_id;
        let mut step = DemandRequest {
            scope: if is_target {
                request.scope.clone()
            } else {
                None
            },
            budget: DemandBudget {
                batch_limit: request.budget.batch_limit - used_units,
                max_rows: request.budget.max_rows - used_rows as usize,
                max_bytes: request.budget.max_bytes - used_bytes,
                max_duration_ms: request.budget.max_duration_ms,
            },
        };
        // A certified read needs neither a worker nor a scheduling slot.
        let preflight_stage = DemandQueryStageTimer::new("completed_demand_preflight");
        let preflight = Box::pin(fresh_complete_demand_preflight(
            state, &active, &step, &snapshot,
        ))
        .await?;
        drop(preflight_stage);
        if let Some(mut outcome) = preflight {
            demand_preflight_result("hit");
            if is_target {
                outcome.processed_rows = used_rows;
                outcome.read_bytes = used_bytes;
                outcome.work_units = used_units;
                return Ok(outcome);
            }
            continue;
        }
        demand_preflight_result("miss");
        let elapsed = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        if (!query_priority && state.demand_scheduler.foreground.load(Ordering::Acquire) != 0)
            || used_rows >= request.budget.max_rows as u64
            || used_bytes >= request.budget.max_bytes
            || used_units >= request.budget.batch_limit
            || elapsed >= request.budget.max_duration_ms
        {
            return Ok(DemandOutcome {
                checkpoint_epoch: None,
                work_units: used_units,
                status: "dependency_pending".into(),
                complete: false,
                processed_rows: used_rows,
                read_bytes: used_bytes,
                remaining_rows: 1,
                dependency_mode: "full_closure".into(),
                buffered_resident: false,
                remote_owner_endpoint: None,
                checkpoint_record: None,
            });
        }
        step.budget.max_duration_ms = request.budget.max_duration_ms - elapsed;
        let step_order = if is_target {
            order
        } else {
            DemandOrder::Forward
        };
        let mut outcome = Box::pin(owner_routing::materialize_demand_step(
            state,
            &active,
            &step,
            step_order,
            query_priority,
        ))
        .await?;
        used_rows = used_rows
            .checked_add(outcome.processed_rows)
            .ok_or_else(|| ApiError::bad_request("demand row budget overflow"))?;
        used_bytes = used_bytes
            .checked_add(outcome.read_bytes)
            .ok_or_else(|| ApiError::bad_request("demand byte budget overflow"))?;
        used_units = used_units
            .checked_add(outcome.work_units)
            .ok_or_else(|| ApiError::bad_request("demand work unit overflow"))?;
        if !outcome.complete || is_target {
            outcome.processed_rows = used_rows;
            outcome.read_bytes = used_bytes;
            outcome.work_units = used_units;
            if !is_target {
                outcome.checkpoint_epoch = None;
                outcome.dependency_mode = "full_closure".into();
            }
            return Ok(outcome);
        }
    }
    Err(ApiError::bad_request(
        "demand dependency closure omitted target",
    ))
}

/// Read-only preflight for a buffered resident view owned by this process.
/// Allows concurrent cross-instance queries to confirm freshness without
/// consuming a finite compute slot when zero materialization work is needed.
pub(super) async fn fresh_complete_buffered_preflight(
    state: &ApiState,
    active: &ActiveMaterializedView,
    request: &DemandRequest,
) -> Result<Option<DemandOutcome>, ApiError> {
    if state
        .buffered_resident_views
        .get(&active.spec.view_id)
        .is_none()
    {
        return Ok(None);
    }
    let snapshot = ActiveViewReadSnapshot::load_demand_closure(state, &active.spec.view_id).await?;
    let Some(mut outcome) = Box::pin(fresh_complete_demand_preflight(
        state, active, request, &snapshot,
    ))
    .await?
    else {
        return Ok(None);
    };
    if outcome.complete
        && state
            .buffered_resident_views
            .get(&active.spec.view_id)
            .is_some_and(|b| Some(b.logical_epoch) == outcome.checkpoint_epoch)
    {
        outcome.buffered_resident = true;
        Ok(Some(outcome))
    } else {
        Ok(None)
    }
}

/// Prove a completed demand certificate against a fresh, metadata-only cut.
/// A miss falls through to owner routing, whose leased path captures and checks
/// freshness again before it reads any source payload.
async fn fresh_complete_demand_preflight(
    state: &ApiState,
    active: &ActiveMaterializedView,
    request: &DemandRequest,
    snapshot: &ActiveViewReadSnapshot,
) -> Result<Option<DemandOutcome>, ApiError> {
    if view_admission::is_verified_source_free_plan(active) {
        let identity = active_standing_runtime_identity(active)
            .ok_or_else(|| ApiError::bad_request("constant view identity missing"))?;
        let meta = state
            .meta_store
            .as_ref()
            .ok_or_else(|| ApiError::service_unavailable("constant views require metadata"))?;
        // This reads the authoritative pointer and hydrates the referenced state,
        // checking pointer/body commitments and output manifests before reuse.
        let Some(record) =
            read_latest_standing_runtime_checkpoint(state, identity, &active.spec.view_id).await?
        else {
            return Ok(None);
        };
        let control = meta
            .read_view_bootstrap(
                &identity.tenant_id,
                &identity.program_id,
                &active.spec.view_id,
            )
            .await
            .map_err(meta_error_to_api)?
            .ok_or_else(|| ApiError::bad_request("constant bootstrap control missing"))?;
        validate_no_input_checkpoint(
            &record,
            active,
            control.bootstrap_generation,
            &control.plan_hash,
        )?;
        if record.checkpoint.state_payload.is_none() {
            return Err(ApiError::bad_request(
                "constant checkpoint state payload missing",
            ));
        }
        // Only the existing fenced activation may promote a bootstrap.
        if control.lifecycle != ViewBootstrapLifecycleV1::Active {
            return Ok(None);
        }
        return Ok(Some(DemandOutcome {
            checkpoint_epoch: Some(record.checkpoint.logical_epoch),
            work_units: 0,
            status: "complete".into(),
            complete: true,
            processed_rows: 0,
            read_bytes: 0,
            remaining_rows: 0,
            dependency_mode: "full_closure".into(),
            buffered_resident: false,
            remote_owner_endpoint: None,
            checkpoint_record: Some(Arc::new(record)),
        }));
    }
    if active
        .runtime
        .as_ref()
        .is_some_and(view_has_published_view_inputs)
    {
        return published::fresh_complete_demand_preflight(state, active, request, snapshot).await;
    }

    use super::demand_source::{
        demand_source_artifacts_from_cuts, demand_source_relation_identities,
    };

    let Some(identity) = active_standing_runtime_identity(active) else {
        return Ok(None);
    };
    let (Some(config), Some(meta)) = (
        state.relation_ingest_config.as_ref(),
        state.meta_store.as_ref(),
    ) else {
        return Ok(None);
    };
    let source_relations = demand_source_relation_identities(active);
    let meta_batch_stage = DemandQueryStageTimer::new("demand_batch_meta_rpc");
    let batch = meta
        .read_demand_metadata_batch(ReadDemandMetadataBatchRequest {
            source_cuts: (!source_relations.is_empty()).then(|| {
                CaptureRelationIngestSourceCutsRequest {
                    namespace: config.namespace.clone(),
                    relations: source_relations.clone(),
                }
            }),
            relation_catalogs: active
                .spec
                .input_relations
                .iter()
                .map(|input| DemandRelationCatalogLookup {
                    relation_id: input.relation_id.clone(),
                    relation_version: input.relation_version.clone(),
                })
                .collect(),
            standing_runtime_checkpoint: Some(DemandStandingRuntimeCheckpointLookup {
                tenant_id: identity.tenant_id.clone(),
                program_id: identity.program_id.clone(),
                view_id: active.spec.view_id.clone(),
            }),
        })
        .await
        .map_err(meta_error_to_api)?;
    drop(meta_batch_stage);
    let cuts = match (source_relations.is_empty(), batch.source_cuts) {
        (true, None) => Vec::new(),
        (false, Some(cuts)) => cuts,
        _ => return Ok(None),
    };
    let Some(pointer) = batch.standing_runtime_checkpoint else {
        return Ok(None);
    };
    let (cuts, artifacts) =
        demand_source_artifacts_from_cuts(&config.namespace, &source_relations, cuts)?;
    let checkpoint_read_stage =
        DemandQueryStageTimer::new("checkpoint_foyer_lookup_decode_validate");
    let previous = if let Some(buffered) = state.buffered_resident_views.get(&active.spec.view_id) {
        if buffered.identity == *identity
            && buffered.spec_hash == active.spec_hash
            && state
                .standing_runtime(identity, &active.spec.view_id)?
                .is_some()
        {
            Arc::new(buffered.effective_record_overlay())
        } else {
            checkpoint_publication::read_standing_runtime_checkpoint_header_from_pointer_shared(
                state,
                &identity.tenant_id,
                &identity.program_id,
                &active.spec.view_id,
                &pointer,
            )
            .await?
        }
    } else {
        checkpoint_publication::read_standing_runtime_checkpoint_header_from_pointer_shared(
            state,
            &identity.tenant_id,
            &identity.program_id,
            &active.spec.view_id,
            &pointer,
        )
        .await?
    };
    drop(checkpoint_read_stage);
    if previous.checkpoint.identity != *identity {
        return Ok(None);
    }
    let Some(progress) = previous.demand_materialization.as_ref() else {
        return Ok(None);
    };
    let checkpoint_validation_stage =
        DemandQueryStageTimer::new("demand_checkpoint_state_validation");
    progress.validate_checkpoint(&previous.checkpoint)?;
    drop(checkpoint_validation_stage);
    let plan_hash = active
        .runtime
        .as_ref()
        .and_then(|runtime| runtime.logical_plan.as_ref())
        .and_then(|plan| plan.plan_hash.as_deref());
    if progress.spec_hash != active.spec_hash
        || plan_hash != Some(progress.plan_hash.as_str())
        || progress.output_schema_hash != identity.output_schema_hash
    {
        return Ok(None);
    }

    let _coverage_stage = DemandQueryStageTimer::new("demand_coverage_scope_validation");
    let scope_sql = request.scope.as_ref().map(|scope| scope.predicate.as_str());
    let full_scope = full_scope_hash();
    let requested_scope = match scope_sql {
        None => None,
        Some(_) => Some(scope_hash(scope_sql)?),
    };
    let requested_scope_ref = requested_scope.as_deref().unwrap_or(full_scope);
    if scope_sql.is_none() && !progress.full_complete {
        return Ok(None);
    }
    if progress.full_complete && progress.root_cuts.as_ref() != Some(&physical_root_cuts(&cuts)?) {
        return Ok(None);
    }
    let cut_hash = stable_bytes_hash(&serde_json::to_vec(&cuts).map_err(ApiError::internal)?);
    if !progress.certificates.iter().any(|certificate| {
        certificate.captured_cut_hash == cut_hash
            && (certificate.scope_hash == requested_scope_ref
                || (progress.full_complete && certificate.scope_hash == full_scope))
    }) {
        return Ok(None);
    }

    let (narrow, scan_scope): (bool, &str) = if let Some(sql) = scope_sql {
        let eligible_columns = if let (Some(cache), [input]) = (
            state.materialized_read_cache.as_ref(),
            active.spec.input_relations.as_slice(),
        ) {
            let cache_key = (
                active.spec.view_id.clone(),
                active.spec_hash.clone(),
                input.schema_fingerprint.clone(),
            );
            if let Some(cached) = cache.scope_eligible_columns(&cache_key) {
                cached
            } else {
                let mut dependencies = scope_dependencies::ScopeDependencies::for_active(active)?;
                if let Some(dependencies) = dependencies.as_mut() {
                    let Some(catalog) = batch.relation_catalogs.iter().find(|catalog| {
                        catalog.relation_schema.relation_id == input.relation_id
                            && catalog.relation_schema.relation_version == input.relation_version
                    }) else {
                        return Ok(None);
                    };
                    dependencies.bind_source_catalog(catalog)?;
                }
                let cols =
                    dependencies.map(|deps| Arc::new(deps.eligible_known_columns().to_vec()));
                cache.insert_scope_eligible_columns(cache_key, cols.clone());
                cols
            }
        } else {
            let mut dependencies = scope_dependencies::ScopeDependencies::for_active(active)?;
            if let Some(dependencies) = dependencies.as_mut() {
                let [input] = active.spec.input_relations.as_slice() else {
                    return Ok(None);
                };
                let Some(catalog) = batch.relation_catalogs.iter().find(|catalog| {
                    catalog.relation_schema.relation_id == input.relation_id
                        && catalog.relation_schema.relation_version == input.relation_version
                }) else {
                    return Ok(None);
                };
                dependencies.bind_source_catalog(catalog)?;
            }
            dependencies.map(|deps| Arc::new(deps.eligible_known_columns().to_vec()))
        };
        let output_schema = active
            .spec
            .output_relations
            .first()
            .ok_or_else(|| ApiError::bad_request("demand output schema unavailable"))?;
        let predicate = scope_dependencies::parse_predicate(sql, &[], output_schema)
            .unwrap_or(velorix_core::query::PagePredicate::Unknown);
        let narrow = eligible_columns
            .as_deref()
            .is_some_and(|cols| predicate_columns_known(&predicate, cols));
        let scan_scope = if narrow {
            requested_scope_ref
        } else {
            full_scope
        };
        (narrow, scan_scope)
    } else {
        (false, full_scope)
    };
    for artifact in &artifacts {
        let key = if let Some(cache) = state.materialized_read_cache.as_ref() {
            let cache_key = materialized_read_cache::DemandArtifactKeyCacheKey {
                relation_id: artifact.relation.relation_id.clone(),
                relation_version: artifact.relation.relation_version.clone(),
                schema_fingerprint: artifact.relation.schema_fingerprint.clone(),
                stream_id: artifact.stream_id.clone(),
                partition_id: artifact.partition_id,
                object_key: artifact.publication.object_key.clone(),
                object_digest: artifact.publication.object_digest.clone(),
                request_id: artifact.publication.request_id.clone(),
                start_offset_inclusive: artifact.publication.start_offset_inclusive,
                end_offset_exclusive: artifact.publication.end_offset_exclusive,
            };
            if let Some(hit) = cache.demand_artifact_key(&cache_key) {
                hit
            } else {
                let computed = demand_source::demand_source_artifact_key_validated(artifact)?;
                cache.insert_demand_artifact_key(cache_key, computed.clone());
                computed
            }
        } else {
            demand_source::demand_source_artifact_key_validated(artifact)?
        };
        let rows = artifact
            .publication
            .end_offset_exclusive
            .checked_sub(artifact.publication.start_offset_inclusive)
            .ok_or_else(|| ApiError::bad_request("invalid demand artifact offsets"))?;
        let covered_by_frontier = source_frontier_covers(&previous, artifact);
        if let Some(entry) = progress.artifacts.get(&key) {
            if entry.artifact_hash != artifact.publication.object_digest
                || entry.applied.rows_total() != rows
            {
                return Ok(None);
            }
            if !(entry.applied.is_complete() && (narrow || entry.source_watermark.is_some()))
                && !(narrow
                    && entry
                        .inspected
                        .get(scan_scope)
                        .is_some_and(ProcessedSpans::is_complete))
            {
                return Ok(None);
            }
        } else if !(narrow || progress.full_complete) || !covered_by_frontier {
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
        dependency_mode: if narrow { "scope" } else { "full_closure" }.into(),
        buffered_resident: false,
        remote_owner_endpoint: None,
        checkpoint_record: Some(previous),
    }))
}

/// Execute one view step with the owner already resolved by the routing layer.
/// The same lease fences source preparation, application, and all commits.
pub(super) fn materialize_demand_step<'a>(
    state: &'a ApiState,
    active: &'a ActiveMaterializedView,
    request: &'a DemandRequest,
    order: DemandOrder,
    query_priority: bool,
    owner: Option<StandingRuntimeOwnerClaim>,
    compute_slot: ComputeSlot,
) -> impl std::future::Future<Output = Result<DemandOutcome, ApiError>> + Send + 'a {
    Box::pin(materialize_demand_step_inner(
        state,
        active,
        request,
        order,
        query_priority,
        owner,
        compute_slot,
    ))
}

async fn materialize_demand_step_inner(
    state: &ApiState,
    active: &ActiveMaterializedView,
    request: &DemandRequest,
    order: DemandOrder,
    query_priority: bool,
    owner: Option<StandingRuntimeOwnerClaim>,
    compute_slot: ComputeSlot,
) -> Result<DemandOutcome, ApiError> {
    state.require_local_materialization()?;
    request.budget.validate()?;
    let identity = active_standing_runtime_identity(active)
        .ok_or_else(|| ApiError::bad_request("demand requires a standing runtime"))?;
    let lease = match owner {
        Some(owner) => {
            owner_lease::BackfillOwnerLease::start_acquired(
                state,
                identity,
                &active.spec.view_id,
                owner,
            )
            .await?
        }
        None => {
            owner_lease::BackfillOwnerLease::start(state, identity, &active.spec.view_id).await?
        }
    };
    lease.ensure_owned()?;
    if view_admission::is_verified_source_free_plan(active) {
        return materialize_no_input_demand(state, active, order, lease, compute_slot).await;
    }
    if active
        .runtime
        .as_ref()
        .is_some_and(view_has_published_view_inputs)
    {
        Box::pin(published::materialize_published_demand(
            state,
            active,
            request,
            query_priority,
            lease,
            compute_slot,
        ))
        .await
    } else {
        Box::pin(materialize_source_demand(
            state,
            active,
            request,
            order,
            query_priority,
            lease,
            compute_slot,
        ))
        .await
    }
}

async fn materialize_no_input_demand(
    state: &ApiState,
    active: &ActiveMaterializedView,
    order: DemandOrder,
    lease: Arc<owner_lease::BackfillOwnerLease>,
    compute_slot: ComputeSlot,
) -> Result<DemandOutcome, ApiError> {
    let identity = active_standing_runtime_identity(active)
        .ok_or_else(|| ApiError::bad_request("constant view identity missing"))?;
    let plan_hash = active
        .runtime
        .as_ref()
        .and_then(|runtime| runtime.logical_plan.as_ref())
        .and_then(|plan| plan.plan_hash.as_deref())
        .ok_or_else(|| ApiError::bad_request("constant view plan hash missing"))?;
    let operation = state.standing_runtime_operation_lock(identity, &active.spec.view_id)?;
    let guard = operation.lock_owned().await;
    lease.ensure_owned()?;
    let previous =
        read_latest_standing_runtime_checkpoint(state, identity, &active.spec.view_id).await?;
    if let Some(record) = previous {
        let meta = state
            .meta_store
            .as_ref()
            .ok_or_else(|| ApiError::service_unavailable("constant views require metadata"))?;
        let control = meta
            .read_view_bootstrap(
                &identity.tenant_id,
                &identity.program_id,
                &active.spec.view_id,
            )
            .await
            .map_err(meta_error_to_api)?
            .ok_or_else(|| ApiError::bad_request("constant bootstrap control missing"))?;
        validate_no_input_checkpoint(
            &record,
            active,
            control.bootstrap_generation,
            &control.plan_hash,
        )?;
        if state
            .standing_runtime(identity, &active.spec.view_id)?
            .is_none()
        {
            restore_standing_runtime_resident_locked(state, active)
                .await?
                .ok_or_else(|| {
                    ApiError::service_unavailable("constant runtime restore unavailable")
                })?;
        }
        drop(guard);
        activate_authoritative_view_bootstrap(state, identity, &active.spec.view_id).await?;
        return Ok(DemandOutcome {
            checkpoint_epoch: Some(record.checkpoint.logical_epoch),
            work_units: 0,
            status: "complete".into(),
            complete: true,
            processed_rows: 0,
            read_bytes: 0,
            remaining_rows: 0,
            dependency_mode: "full_closure".into(),
            buffered_resident: false,
            remote_owner_endpoint: None,
            checkpoint_record: Some(Arc::new(record)),
        });
    }
    let progress = DemandCheckpoint {
        schema_version: 1,
        spec_hash: active.spec_hash.clone(),
        plan_hash: plan_hash.to_owned(),
        output_schema_hash: identity.output_schema_hash.clone(),
        paused: false,
        order,
        artifacts: BTreeMap::new(),
        certificates: Vec::new(),
        full_complete: true,
        root_cuts: Some(BTreeMap::new()),
        event_time_replay_id: None,
        event_time_output_readiness: Vec::new(),
    };
    let guard = Box::pin(commit_demand_unit_locked(
        state,
        active,
        None,
        progress,
        Vec::new(),
        DemandPublication {
            compute_slot,
            ..DemandPublication::default()
        },
        lease,
        guard,
    ))
    .await?;
    drop(guard);
    activate_authoritative_view_bootstrap(state, identity, &active.spec.view_id).await?;
    let checkpoint = read_latest_standing_runtime_checkpoint(state, identity, &active.spec.view_id)
        .await?
        .ok_or_else(|| ApiError::bad_request("constant checkpoint publication missing"))?;
    Ok(DemandOutcome {
        checkpoint_epoch: Some(checkpoint.checkpoint.logical_epoch),
        work_units: 1,
        status: "complete".into(),
        complete: true,
        processed_rows: 0,
        read_bytes: 0,
        remaining_rows: 0,
        dependency_mode: "full_closure".into(),
        buffered_resident: false,
        remote_owner_endpoint: None,
        checkpoint_record: Some(Arc::new(checkpoint)),
    })
}

pub(super) fn validate_no_input_checkpoint(
    record: &StandingRuntimeCheckpointRecord,
    active: &ActiveMaterializedView,
    generation: u64,
    control_plan_hash: &str,
) -> Result<(), ApiError> {
    let identity = active_standing_runtime_identity(active)
        .ok_or_else(|| ApiError::bad_request("constant view identity missing"))?;
    let plan_hash = active
        .runtime
        .as_ref()
        .and_then(|runtime| runtime.logical_plan.as_ref())
        .and_then(|plan| plan.plan_hash.as_deref())
        .ok_or_else(|| ApiError::bad_request("constant view plan hash missing"))?;
    record
        .checkpoint
        .validate_identity(identity)
        .map_err(ApiError::bad_request)?;
    let proof = record
        .checkpoint
        .causal_cut
        .as_ref()
        .and_then(|cut| cut.no_input.as_ref())
        .ok_or_else(|| ApiError::bad_request("constant checkpoint has no no-input proof"))?;
    if proof.plan_hash != plan_hash
        || proof.view_generation != generation
        || control_plan_hash != plan_hash
        || record
            .demand_materialization
            .as_ref()
            .is_none_or(|progress| {
                !progress.full_complete
                    || progress
                        .root_cuts
                        .as_ref()
                        .is_none_or(|roots| !roots.is_empty())
                    || progress.spec_hash != active.spec_hash
                    || progress.plan_hash != plan_hash
                    || progress.output_schema_hash != identity.output_schema_hash
                    || progress.validate_checkpoint(&record.checkpoint).is_err()
            })
    {
        return Err(ApiError::bad_request(
            "constant checkpoint proof or demand identity mismatch",
        ));
    }
    Ok(())
}

fn empty_source_batch_from_internal_catalog(
    catalog: &VelorixRelationCatalogV1,
) -> Result<RecordBatch, ApiError> {
    datafusion_schema_from_catalog(catalog)
        .map(RecordBatch::new_empty)
        .map_err(ApiError::bad_request)
}

fn source_cut_watermark(
    progress: &DemandCheckpoint,
    artifacts: &[(String, &demand_source::DemandSourceArtifact)],
    relation_id: &str,
    stream_id: &str,
    partition_id: u32,
) -> Result<Option<InputEventTimeWatermark>, ApiError> {
    let mut ordered = artifacts
        .iter()
        .filter(|(_, artifact)| {
            artifact.relation.relation_id == relation_id
                && artifact.stream_id == stream_id
                && artifact.partition_id == partition_id
        })
        .collect::<Vec<_>>();
    ordered.sort_by_key(|(_, artifact)| artifact.publication.start_offset_inclusive);
    let mut latest: Option<InputEventTimeWatermark> = None;
    for (key, _) in ordered {
        let entry = &progress.artifacts[key];
        if progress.full_complete && !entry.applied.is_complete() {
            return Err(ApiError::bad_request(
                "source watermark cannot cross sparse holes",
            ));
        }
        let evidence = entry
            .source_watermark
            .as_ref()
            .ok_or_else(|| ApiError::bad_request("source watermark evidence missing"))?;
        let Some(watermark) = &evidence.watermark else {
            continue;
        };
        if watermark.stream_id != stream_id
            || watermark.partition_id != partition_id
            || latest.as_ref().is_some_and(|prior| {
                prior.event_time_column_id != watermark.event_time_column_id
                    || prior.watermark_ns > watermark.watermark_ns
                    || prior.max_observed_event_time_ns > watermark.max_observed_event_time_ns
            })
        {
            return Err(ApiError::bad_request(
                "authenticated source watermark identity or monotonicity mismatch",
            ));
        }
        latest = Some(watermark.clone());
    }
    Ok(latest)
}

pub(super) fn source_frontier_covers(
    record: &StandingRuntimeCheckpointRecord,
    artifact: &demand_source::DemandSourceArtifact,
) -> bool {
    record.checkpoint.input_frontiers.iter().any(|frontier| {
        frontier.relation_id == artifact.relation.relation_id
            && frontier.relation_version == artifact.relation.relation_version
            && frontier.stream_id == artifact.stream_id
            && frontier.partition_id == artifact.partition_id
            && frontier.committed_offset_exclusive >= artifact.publication.end_offset_exclusive
    })
}

fn reconcile_source_artifacts<'a>(
    state: &ApiState,
    artifacts: &'a [demand_source::DemandSourceArtifact],
    previous: Option<&StandingRuntimeCheckpointRecord>,
    progress: &mut DemandCheckpoint,
    scan_scope: &str,
) -> Result<Vec<(String, &'a demand_source::DemandSourceArtifact)>, ApiError> {
    let mut keyed = Vec::with_capacity(artifacts.len());
    for artifact in artifacts {
        let key = if let Some(cache) = state.materialized_read_cache.as_ref() {
            let cache_key = materialized_read_cache::DemandArtifactKeyCacheKey {
                relation_id: artifact.relation.relation_id.clone(),
                relation_version: artifact.relation.relation_version.clone(),
                schema_fingerprint: artifact.relation.schema_fingerprint.clone(),
                stream_id: artifact.stream_id.clone(),
                partition_id: artifact.partition_id,
                object_key: artifact.publication.object_key.clone(),
                object_digest: artifact.publication.object_digest.clone(),
                request_id: artifact.publication.request_id.clone(),
                start_offset_inclusive: artifact.publication.start_offset_inclusive,
                end_offset_exclusive: artifact.publication.end_offset_exclusive,
            };
            if let Some(hit) = cache.demand_artifact_key(&cache_key) {
                hit
            } else {
                let computed = demand_source::demand_source_artifact_key_validated(artifact)?;
                cache.insert_demand_artifact_key(cache_key, computed.clone());
                computed
            }
        } else {
            demand_source::demand_source_artifact_key_validated(artifact)?
        };
        let rows = artifact
            .publication
            .end_offset_exclusive
            .checked_sub(artifact.publication.start_offset_inclusive)
            .ok_or_else(|| ApiError::bad_request("invalid demand artifact offsets"))?;
        let entry = progress.artifacts.entry(key.clone()).or_insert_with(|| {
            let previously_applied =
                previous.is_some_and(|record| source_frontier_covers(record, artifact));
            DemandArtifactProgress {
                artifact_key: key.clone(),
                artifact_hash: artifact.publication.object_digest.clone(),
                applied: ProcessedSpans::from_prefix(
                    rows,
                    if previously_applied { rows } else { 0 },
                )
                .expect("bounded prefix"),
                inspected: BTreeMap::new(),
                source_watermark: None,
            }
        });
        if entry.artifact_hash != artifact.publication.object_digest
            || entry.applied.rows_total() != rows
        {
            return Err(ApiError::bad_request(
                "demand artifact differs from persisted identity",
            ));
        }
        if entry.applied.is_complete() {
            entry
                .inspected
                .insert(scan_scope.to_owned(), entry.applied.clone());
        }
        keyed.push((key, artifact));
    }
    Ok(keyed)
}

fn source_frontier_batches(
    active: &ActiveMaterializedView,
    relation_catalogs: &[VelorixRelationCatalogV1],
    cuts: &[RelationIngestSourceIdentityCutV1],
    keyed: &[(String, &demand_source::DemandSourceArtifact)],
    previous: Option<&StandingRuntimeCheckpointRecord>,
    progress: &DemandCheckpoint,
    mut selected_inputs: Vec<RelationInputBatch>,
) -> Result<Vec<RelationInputBatch>, ApiError> {
    for cut in cuts {
        let catalog = relation_catalogs
            .iter()
            .find(|catalog| {
                catalog.relation_schema.relation_id == cut.relation.relation_id
                    && catalog.relation_schema.relation_version == cut.relation.relation_version
            })
            .ok_or_else(|| ApiError::bad_request("demand source catalog missing"))?;
        let logical_schema =
            catalog_input_relation_schema(catalog).map_err(ApiError::bad_request)?;
        if catalog.schema_fingerprint.as_str() != cut.relation.schema_fingerprint.as_str()
            || !active.spec.input_relations.contains(&logical_schema)
        {
            return Err(ApiError::bad_request(
                "demand source catalog identity mismatch",
            ));
        }
        for partition in &cut.cut.partitions {
            let watermark = source_cut_watermark(
                progress,
                keyed,
                &cut.relation.relation_id,
                &partition.stream_id,
                partition.partition_id,
            )?;
            if let Some(last) = selected_inputs.iter_mut().rev().find(|input| {
                input.relation_id == cut.relation.relation_id
                    && input.relation_version == cut.relation.relation_version
                    && input.stream_id == partition.stream_id
                    && input.partition_id == partition.partition_id
            }) {
                last.end_offset_exclusive = partition.committed_offset_exclusive;
                last.event_time_watermark = watermark;
            } else {
                let frontier = previous
                    .and_then(|record| {
                        record.checkpoint.input_frontiers.iter().find(|frontier| {
                            frontier.relation_id == cut.relation.relation_id
                                && frontier.stream_id == partition.stream_id
                                && frontier.partition_id == partition.partition_id
                        })
                    })
                    .map_or(0, |frontier| frontier.committed_offset_exclusive);
                selected_inputs.push(RelationInputBatch {
                    relation_id: cut.relation.relation_id.clone(),
                    relation_version: cut.relation.relation_version.clone(),
                    stream_id: partition.stream_id.clone(),
                    partition_id: partition.partition_id,
                    schema_fingerprint: cut.relation.schema_fingerprint.clone(),
                    start_offset_inclusive: frontier,
                    end_offset_exclusive: partition.committed_offset_exclusive,
                    event_time_watermark: watermark,
                    encoding: RelationInputEncodingV1::SourceRelationV1,
                    batches: vec![empty_source_batch_from_internal_catalog(catalog)?],
                });
            }
        }
    }
    Ok(selected_inputs)
}

/// Physical-source demand holds only this view's operation lock across
/// preparation, restore, apply and publication.
pub(super) async fn materialize_source_demand(
    state: &ApiState,
    active: &ActiveMaterializedView,
    request: &DemandRequest,
    order: DemandOrder,
    query_priority: bool,
    lease: Arc<owner_lease::BackfillOwnerLease>,
    compute_slot: ComputeSlot,
) -> Result<DemandOutcome, ApiError> {
    use super::demand_source::{
        demand_source_artifacts_from_cuts, demand_source_relation_identities,
        load_demand_source_artifact,
    };
    state.require_local_materialization()?;
    request.budget.validate()?;
    if active.runtime.as_ref().is_some_and(|runtime| {
        runtime
            .input_bindings
            .iter()
            .any(|input| matches!(input, StandingInputBindingV1::PublishedView { .. }))
    }) {
        return Err(ApiError::service_unavailable(
            "published dependencies must complete before physical-source demand",
        ));
    }
    let identity = active_standing_runtime_identity(active)
        .ok_or_else(|| ApiError::bad_request("demand requires a standing runtime"))?;
    lease.ensure_owned()?;
    let operation = state.standing_runtime_operation_lock(identity, &active.spec.view_id)?;
    let mut operation_guard = operation.lock_owned().await;
    lease.ensure_owned()?;
    let config = state.relation_ingest_config.as_ref().ok_or_else(|| {
        ApiError::service_unavailable("authoritative ingest configuration unavailable")
    })?;
    let meta = state
        .meta_store
        .as_ref()
        .ok_or_else(|| ApiError::service_unavailable("authoritative metadata unavailable"))?;
    let source_relations = demand_source_relation_identities(active);
    let scope_certificate_started = std::time::Instant::now();
    let batch = lease
        .while_owned(async {
            meta.read_demand_metadata_batch(ReadDemandMetadataBatchRequest {
                source_cuts: (!source_relations.is_empty()).then(|| {
                    CaptureRelationIngestSourceCutsRequest {
                        namespace: config.namespace.clone(),
                        relations: source_relations.clone(),
                    }
                }),
                relation_catalogs: active
                    .spec
                    .input_relations
                    .iter()
                    .map(|input| DemandRelationCatalogLookup {
                        relation_id: input.relation_id.clone(),
                        relation_version: input.relation_version.clone(),
                    })
                    .collect(),
                standing_runtime_checkpoint: Some(DemandStandingRuntimeCheckpointLookup {
                    tenant_id: identity.tenant_id.clone(),
                    program_id: identity.program_id.clone(),
                    view_id: active.spec.view_id.clone(),
                }),
            })
            .await
            .map_err(meta_error_to_api)
        })
        .await?;
    let cuts = match (source_relations.is_empty(), batch.source_cuts) {
        (true, None) => Vec::new(),
        (false, Some(cuts)) => cuts,
        _ => {
            return Err(ApiError::bad_request(
                "metadata batch source-cut shape mismatch",
            ))
        }
    };
    let relation_catalogs = batch.relation_catalogs;
    let checkpoint_pointer = batch.standing_runtime_checkpoint;
    let (cuts, artifacts) =
        demand_source_artifacts_from_cuts(&config.namespace, &source_relations, cuts)?;
    let cut_hash = stable_bytes_hash(&serde_json::to_vec(&cuts).map_err(ApiError::internal)?);
    let scope_sql = request.scope.as_ref().map(|scope| scope.predicate.as_str());
    let requested_scope = scope_hash(scope_sql)?;
    let (mut previous, migration_bytes) = lease
        .while_owned(migration::read_checkpoint_from_pointer(
            state,
            active,
            request.budget.max_bytes,
            checkpoint_pointer,
        ))
        .await?;
    if let Some(buffered) = state.buffered_resident_views.get(&active.spec.view_id) {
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
    migration::validate_source_prefixes(active, previous.as_ref(), &artifacts)?;
    let plan_hash = active
        .runtime
        .as_ref()
        .and_then(|runtime| runtime.logical_plan.as_ref())
        .and_then(|plan| plan.plan_hash.clone())
        .ok_or_else(|| ApiError::bad_request("demand requires a plan hash"))?;
    let mut progress = previous
        .as_ref()
        .and_then(|record| record.demand_materialization.clone())
        .unwrap_or_else(|| DemandCheckpoint {
            schema_version: 1,
            spec_hash: active.spec_hash.clone(),
            plan_hash: plan_hash.clone(),
            output_schema_hash: identity.output_schema_hash.clone(),
            paused: false,
            order,
            artifacts: BTreeMap::new(),
            certificates: Vec::new(),
            full_complete: false,
            root_cuts: None,
            event_time_replay_id: None,
            event_time_output_readiness: Vec::new(),
        });
    if progress.spec_hash != active.spec_hash || progress.plan_hash != plan_hash {
        return Err(ApiError::conflict(
            "persisted demand identity does not match active view",
        ));
    }
    let (narrow, dependencies, predicate) = if let Some(sql) = scope_sql {
        let mut dependencies = scope_dependencies::ScopeDependencies::for_active(active)?;
        if let Some(dependencies) = dependencies.as_mut() {
            let [input] = active.spec.input_relations.as_slice() else {
                return Err(ApiError::bad_request(
                    "source dependency proof requires one input",
                ));
            };
            let catalog = relation_catalogs
                .iter()
                .find(|catalog| {
                    catalog.relation_schema.relation_id == input.relation_id
                        && catalog.relation_schema.relation_version == input.relation_version
                })
                .ok_or_else(|| ApiError::bad_request("metadata batch omitted relation catalog"))?;
            dependencies.bind_source_catalog(catalog)?;
        }
        let output_schema = active
            .spec
            .output_relations
            .first()
            .ok_or_else(|| ApiError::bad_request("demand output schema unavailable"))?;
        let predicate = scope_dependencies::parse_predicate(sql, &[], output_schema)
            .unwrap_or(velorix_core::query::PagePredicate::Unknown);
        let narrow = dependencies.as_ref().is_some_and(|dependencies| {
            predicate_columns_known(&predicate, dependencies.eligible_known_columns())
        });
        (narrow, dependencies, Some(predicate))
    } else {
        (false, None, None)
    };
    // Watermark-sensitive operators must observe each original atomic ingest
    // unit in causal order, including its watermark and late-row decisions.
    let causal_event_time = active
        .runtime
        .as_ref()
        .and_then(|runtime| runtime.logical_plan.as_ref())
        .is_some_and(|logical| {
            matches!(
                logical.execution,
                VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { .. }
            )
        });
    let mode = if narrow { "scope" } else { "full_closure" };
    let scan_scope = if narrow {
        requested_scope.clone()
    } else {
        full_scope_hash().to_owned()
    };
    let mut keyed = reconcile_source_artifacts(
        state,
        &artifacts,
        previous.as_ref(),
        &mut progress,
        &scan_scope,
    )?;
    // Certificates are cache hints. Prove coverage against this authenticated
    // inventory after reconciling immutable identities and ordinal counts.
    let sealed_or_narrow = if progress.full_complete {
        progress.root_cuts.as_ref() == Some(&physical_root_cuts(&cuts)?)
    } else {
        narrow
    };
    if sealed_or_narrow
        && progress.certificates.iter().any(|certificate| {
            certificate.scope_hash == requested_scope && certificate.captured_cut_hash == cut_hash
        })
        && keyed.iter().all(|(key, _)| {
            let entry = &progress.artifacts[key];
            (entry.applied.is_complete() && (narrow || entry.source_watermark.is_some()))
                || narrow
                    && entry
                        .inspected
                        .get(&scan_scope)
                        .is_some_and(ProcessedSpans::is_complete)
        })
    {
        view_dependencies::demand_stage(
            "scope_certificate",
            scope_certificate_started.elapsed(),
            0,
            0,
            0,
        );
        return Ok(DemandOutcome {
            work_units: 0,
            checkpoint_epoch: previous
                .as_ref()
                .map(|record| record.checkpoint.logical_epoch),
            status: "complete".into(),
            complete: true,
            processed_rows: 0,
            read_bytes: migration_bytes,
            remaining_rows: 0,
            dependency_mode: mode.into(),
            buffered_resident: false,
            remote_owner_endpoint: None,
            checkpoint_record: previous.clone().map(Arc::new),
        });
    }
    view_dependencies::demand_stage(
        "scope_certificate",
        scope_certificate_started.elapsed(),
        0,
        0,
        0,
    );
    if causal_event_time && progress.event_time_replay_id.is_none() {
        progress.event_time_replay_id = Some(format!(
            "demand:{}:{}",
            progress.spec_hash, progress.plan_hash
        ));
    }
    if order == DemandOrder::Reverse {
        keyed.reverse();
    } else if causal_event_time {
        keyed.sort_by(|(_, left), (_, right)| {
            (
                &left.relation.relation_id,
                &left.stream_id,
                left.partition_id,
                left.publication.start_offset_inclusive,
            )
                .cmp(&(
                    &right.relation.relation_id,
                    &right.stream_id,
                    right.partition_id,
                    right.publication.start_offset_inclusive,
                ))
        });
    }
    let started = std::time::Instant::now();
    let mut processed_rows = 0u64;
    let mut read_bytes = migration_bytes;
    let mut units = 0usize;
    let mut validated_source_publications = Vec::new();
    let mut selected_inputs = Vec::new();
    let mut source_prep_traced = false;
    for (key, artifact) in &keyed {
        lease.ensure_owned()?;
        if (!query_priority && state.demand_scheduler.foreground.load(Ordering::Acquire) != 0)
            || units >= request.budget.batch_limit
            || read_bytes >= request.budget.max_bytes
            || (units > 0
                && started.elapsed().as_millis() >= u128::from(request.budget.max_duration_ms))
        {
            break;
        }
        let remaining = request
            .budget
            .max_rows
            .saturating_sub(usize::try_from(processed_rows).map_err(ApiError::internal)?);
        let Some(interval) = progress.artifacts[key].next_inspection(&scan_scope, order, remaining)
        else {
            continue;
        };
        if !source_prep_traced {
            source_prep_diagnostic(&lease)?;
            source_prep_traced = true;
        }
        let (input, bytes, proof) = lease
            .while_owned(load_demand_source_artifact(
                state,
                artifact,
                request.budget.max_bytes - read_bytes,
            ))
            .await?;
        validated_source_publications.push(proof);
        read_bytes = read_bytes
            .checked_add(bytes)
            .ok_or_else(|| ApiError::bad_request("demand read byte overflow"))?;
        let count = usize::try_from(interval[1] - interval[0]).map_err(ApiError::internal)?;
        let may_match = if narrow {
            let mut slices = Vec::new();
            let mut base = 0u64;
            for batch in &input.batches {
                lease.ensure_owned()?;
                let end = base + batch.num_rows() as u64;
                let lo = base.max(interval[0]);
                let hi = end.min(interval[1]);
                if lo < hi {
                    slices.push(batch.slice((lo - base) as usize, (hi - lo) as usize));
                }
                base = end;
            }
            let rows = dependencies
                .as_ref()
                .expect("narrow dependency proof")
                .source_dependency_rows(&input.relation_id, &slices)?;
            if rows.len() != count {
                return Err(ApiError::bad_request(
                    "dependency projection changed source ordinal count",
                ));
            }
            let mut matches = Vec::with_capacity(rows.len());
            for row in &rows {
                lease.ensure_owned()?;
                matches.push(scope_dependencies::predicate_may_match(
                    predicate.as_ref().expect("narrow predicate"),
                    row,
                ));
            }
            matches
        } else {
            vec![true; count]
        };
        lease.ensure_owned()?;
        let (mut staged, mut selected) = progress.artifacts[key].stage_inspection_with_lease(
            &input,
            &scan_scope,
            interval,
            &may_match,
            &lease,
        )?;
        staged.source_watermark = Some(DemandSourceWatermark {
            watermark: input.event_time_watermark.clone(),
        });
        // Existing completed prefixes remain pinned during sparse extension.
        let frontier = previous
            .as_ref()
            .and_then(|record| {
                record.checkpoint.input_frontiers.iter().find(|frontier| {
                    frontier.relation_id == input.relation_id
                        && frontier.relation_version == input.relation_version
                        && frontier.stream_id == input.stream_id
                        && frontier.partition_id == input.partition_id
                })
            })
            .map_or(0, |frontier| frontier.committed_offset_exclusive);
        selected.start_offset_inclusive = frontier;
        selected.end_offset_exclusive = frontier;
        let artifact_inputs = if causal_event_time {
            progress.artifacts[key].selected_source_runs(&input, interval, &may_match)?
        } else {
            vec![selected]
        };
        selected_inputs.extend(artifact_inputs);
        progress.artifacts.insert((*key).clone(), staged);
        // Full producer coverage is installed only by the final frontier step.
        progress.full_complete = false;
        progress.root_cuts = None;
        processed_rows += count as u64;
        units += 1;
    }
    let remaining_rows_before_commit = keyed.iter().try_fold(0u64, |sum, (key, _)| {
        let entry = &progress.artifacts[key];
        let inspected = entry
            .inspected
            .get(&scan_scope)
            .map_or(0, ProcessedSpans::processed_len);
        sum.checked_add(entry.applied.rows_total() - inspected)
            .ok_or_else(|| ApiError::bad_request("demand remaining row count overflow"))
    })?;
    let can_coalesce = units > 0
        && remaining_rows_before_commit == 0
        && !causal_event_time
        && progress.event_time_replay_id.is_none()
        && keyed.iter().all(|(key, _)| {
            let entry = &progress.artifacts[key];
            entry.applied.is_complete() && entry.source_watermark.is_some()
        });
    let mut checkpoint_epoch = None;
    let complete = remaining_rows_before_commit == 0;
    let remaining_rows = remaining_rows_before_commit;
    if can_coalesce {
        progress.full_complete = true;
        progress.root_cuts = Some(physical_root_cuts(&cuts)?);
        progress
            .certificates
            .retain(|certificate| certificate.scope_hash != requested_scope);
        progress.certificates.push(DemandCertificate {
            scope_sql: scope_sql.map(str::to_owned),
            scope_hash: requested_scope,
            captured_cut_hash: cut_hash,
        });
        // Advance partition frontiers directly on the final selected batch for
        // each partition so row application, frontier advancement, and the
        // DemandCertificate land in one atomic checkpoint commit.
        selected_inputs = source_frontier_batches(
            active,
            &relation_catalogs,
            &cuts,
            &keyed,
            previous.as_ref(),
            &progress,
            selected_inputs,
        )?;
        operation_guard = Box::pin(commit_demand_unit_locked(
            state,
            active,
            previous,
            progress,
            selected_inputs,
            DemandPublication {
                source_cuts: Some(cuts),
                compute_slot: compute_slot.clone(),
                validated_source_publications,
                ..DemandPublication::default()
            },
            Arc::clone(&lease),
            operation_guard,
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
    } else {
        if units > 0 {
            operation_guard = Box::pin(commit_demand_unit_locked(
                state,
                active,
                previous.take(),
                progress.clone(),
                selected_inputs,
                DemandPublication {
                    source_cuts: Some(cuts.clone()),
                    compute_slot: compute_slot.clone(),
                    validated_source_publications: validated_source_publications.clone(),
                    ..DemandPublication::default()
                },
                Arc::clone(&lease),
                operation_guard,
            ))
            .await?;
            previous =
                if let Some(buffered) = state.buffered_resident_views.get(&active.spec.view_id) {
                    Some(buffered.effective_record_overlay())
                } else {
                    checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
                        state,
                        identity,
                        &active.spec.view_id,
                    )
                    .await?
                };
        }
        if complete {
            progress.full_complete = keyed
                .iter()
                .all(|(key, _)| progress.artifacts[key].applied.is_complete());
            if progress.full_complete {
                progress.root_cuts = Some(physical_root_cuts(&cuts)?);
            } else {
                progress.root_cuts = None;
            }
            if progress.full_complete || causal_event_time {
                // Legacy sparse progress may have applied rows without retaining
                // envelope watermark evidence. Reauthenticate before advancing a
                // frontier; the source loader charges the complete immutable unit.
                for (key, artifact) in &keyed {
                    lease.ensure_owned()?;
                    if progress.artifacts[key].source_watermark.is_none() {
                        if !source_prep_traced {
                            source_prep_diagnostic(&lease)?;
                            source_prep_traced = true;
                        }
                        let (input, bytes, proof) = lease
                            .while_owned(load_demand_source_artifact(
                                state,
                                artifact,
                                request.budget.max_bytes.saturating_sub(read_bytes),
                            ))
                            .await?;
                        validated_source_publications.push(proof);
                        read_bytes = read_bytes
                            .checked_add(bytes)
                            .ok_or_else(|| ApiError::bad_request("demand read byte overflow"))?;
                        progress
                            .artifacts
                            .get_mut(key)
                            .expect("reconciled artifact")
                            .source_watermark = Some(DemandSourceWatermark {
                            watermark: input.event_time_watermark,
                        });
                    }
                }
            }
            progress
                .certificates
                .retain(|certificate| certificate.scope_hash != requested_scope);
            progress.certificates.push(DemandCertificate {
                scope_sql: scope_sql.map(str::to_owned),
                scope_hash: requested_scope,
                captured_cut_hash: cut_hash,
            });
            if causal_event_time {
                let mut readiness = Vec::new();
                for cut in &cuts {
                    for partition in &cut.cut.partitions {
                        if let Some(watermark) = source_cut_watermark(
                            &progress,
                            &keyed,
                            &cut.relation.relation_id,
                            &partition.stream_id,
                            partition.partition_id,
                        )? {
                            readiness.push(
                                velorix_core::standing_program::InputEventTimeFrontier {
                                    relation_id: cut.relation.relation_id.clone(),
                                    relation_version: cut.relation.relation_version.clone(),
                                    schema_fingerprint: cut.relation.schema_fingerprint.clone(),
                                    stream_id: partition.stream_id.clone(),
                                    partition_id: partition.partition_id,
                                    event_time_column_id: watermark.event_time_column_id,
                                    max_observed_event_time_ns: watermark
                                        .max_observed_event_time_ns,
                                    watermark_ns: watermark.watermark_ns,
                                },
                            );
                        }
                    }
                }
                progress.event_time_output_readiness = readiness;
            }
            let inputs = if progress.full_complete {
                source_frontier_batches(
                    active,
                    &relation_catalogs,
                    &cuts,
                    &keyed,
                    previous.as_ref(),
                    &progress,
                    Vec::new(),
                )?
            } else {
                Vec::new()
            };
            operation_guard = Box::pin(commit_demand_unit_locked(
                state,
                active,
                previous,
                progress,
                inputs,
                DemandPublication {
                    source_cuts: Some(cuts),
                    compute_slot: compute_slot.clone(),
                    validated_source_publications,
                    ..DemandPublication::default()
                },
                Arc::clone(&lease),
                operation_guard,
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
    }
    drop(operation_guard);
    Ok(DemandOutcome {
        work_units: units,
        checkpoint_epoch,
        status: (if complete { "complete" } else { "incomplete" }).into(),
        complete,
        processed_rows,
        read_bytes,
        remaining_rows,
        dependency_mode: mode.into(),
        buffered_resident: false,
        remote_owner_endpoint: None,
        checkpoint_record: None,
    })
}

fn predicate_columns_known(
    predicate: &velorix_core::query::PagePredicate,
    columns: &[String],
) -> bool {
    use velorix_core::query::PagePredicate;
    match predicate {
        PagePredicate::Unknown => false,
        PagePredicate::Compare { column, .. } | PagePredicate::Null { column, .. } => {
            columns.contains(column)
        }
        PagePredicate::And(left, right) | PagePredicate::Or(left, right) => {
            predicate_columns_known(left, columns) && predicate_columns_known(right, columns)
        }
    }
}

pub(super) async fn set_demand_control(
    state: &ApiState,
    active: &ActiveMaterializedView,
    paused: bool,
    order: DemandOrder,
    compute_slot: ComputeSlot,
) -> Result<(), ApiError> {
    state.require_local_materialization()?;
    let identity = active_standing_runtime_identity(active)
        .ok_or_else(|| ApiError::bad_request("demand requires a standing runtime"))?;
    let operation = state.standing_runtime_operation_lock(identity, &active.spec.view_id)?;
    let operation_guard = operation.lock_owned().await;
    let lease =
        owner_lease::BackfillOwnerLease::start(state, identity, &active.spec.view_id).await?;
    let previous = checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
        state,
        identity,
        &active.spec.view_id,
    )
    .await?;
    let mut progress = match previous
        .as_ref()
        .and_then(|record| record.demand_materialization.clone())
    {
        Some(progress) => progress,
        None => DemandCheckpoint {
            schema_version: 1,
            spec_hash: active.spec_hash.clone(),
            plan_hash: active
                .runtime
                .as_ref()
                .and_then(|runtime| runtime.logical_plan.as_ref())
                .and_then(|plan| plan.plan_hash.clone())
                .ok_or_else(|| ApiError::bad_request("demand requires a plan hash"))?,
            output_schema_hash: identity.output_schema_hash.clone(),
            paused,
            order,
            artifacts: BTreeMap::new(),
            certificates: Vec::new(),
            full_complete: false,
            root_cuts: None,
            event_time_replay_id: None,
            event_time_output_readiness: Vec::new(),
        },
    };
    if previous.as_ref().is_some_and(|record| {
        record
            .demand_materialization
            .as_ref()
            .is_some_and(|saved| saved.paused == paused && saved.order == order)
    }) {
        return Ok(());
    }
    progress.paused = paused;
    progress.order = order;
    let is_published_consumer = active
        .runtime
        .as_ref()
        .is_some_and(view_has_published_view_inputs);
    let mut publication = if is_published_consumer {
        let record = previous.as_ref().ok_or_else(|| {
            ApiError::conflict(
                "published demand control requires an existing validated bootstrap checkpoint",
            )
        })?;
        // Incremental replay can be partial even after the baseline is sealed.
        // A control-only checkpoint cannot restore or advance its causal cut.
        let direct_inputs = if !progress.full_complete
            || record
                .published_input_bootstrap
                .as_ref()
                .is_some_and(|bootstrap| !bootstrap.is_complete())
        {
            if record.checkpoint.causal_cut.is_some() || record.checkpoint.input_coverage.is_some()
            {
                return Err(ApiError::conflict(
                    "partial bootstrap control cannot claim completed input coverage",
                ));
            }
            Vec::new()
        } else {
            view_dependencies::consumer_direct_view_inputs(active, record)?
        };
        let mut proofs = Vec::with_capacity(direct_inputs.len());
        for input in &direct_inputs {
            let (_, proof) = checkpoint_publication::read_authoritative_cursor_checkpoint_header(
                state,
                &input.cursor.producer_tenant_id,
                &input.published_relation,
                &input.cursor,
            )
            .await?;
            proofs.push(proof);
        }
        DemandPublication {
            // A control change consumes no new physical publications.
            source_cuts: None,
            bootstrap: record.published_input_bootstrap.clone(),
            direct_inputs,
            cursor_proofs: proofs,
            validated_source_publications: Vec::new(),
            compute_slot: None,
        }
    } else {
        lease.ensure_owned()?;
        let (cuts, _) = demand_source::capture_demand_source_artifacts(state, active).await?;
        cuts.into()
    };
    publication.compute_slot = compute_slot;
    Box::pin(commit_demand_unit_locked(
        state,
        active,
        previous,
        progress,
        Vec::new(),
        publication,
        lease,
        operation_guard,
    ))
    .await
    .map(|_| ())
}

#[derive(Default)]
pub(super) struct DemandPublication {
    pub(super) compute_slot: ComputeSlot,
    pub(super) source_cuts: Option<Vec<RelationIngestSourceIdentityCutV1>>,
    pub(super) validated_source_publications: Vec<recovery::ValidatedRelationPublication>,
    pub(super) bootstrap: Option<velorix_control::meta_admin::PublishedInputBootstrapProgressV1>,
    pub(super) direct_inputs: Vec<StandingRuntimeDirectViewInputV1>,
    pub(super) cursor_proofs: Vec<checkpoint_publication::ValidatedCursorProof>,
}

impl From<Vec<RelationIngestSourceIdentityCutV1>> for DemandPublication {
    fn from(source_cuts: Vec<RelationIngestSourceIdentityCutV1>) -> Self {
        Self {
            source_cuts: Some(source_cuts),
            ..Self::default()
        }
    }
}

/// Commit one already bounded unit while the caller holds the view operation
/// lock. Progress and operator state share the existing fenced pointer CAS.
/// The caller must not install its speculative progress before this returns.
#[allow(clippy::too_many_arguments)] // Distinct inputs define the atomic fenced-commit boundary.
pub(super) async fn commit_demand_unit_locked(
    state: &ApiState,
    active: &ActiveMaterializedView,
    previous: Option<StandingRuntimeCheckpointRecord>,
    progress: DemandCheckpoint,
    inputs: Vec<RelationInputBatch>,
    publication: impl Into<DemandPublication>,
    lease: Arc<owner_lease::BackfillOwnerLease>,
    operation_guard: tokio::sync::OwnedMutexGuard<()>,
) -> Result<tokio::sync::OwnedMutexGuard<()>, ApiError> {
    state.require_local_materialization()?;
    let state = state.clone();
    let active = active.clone();
    let mut publication = publication.into();
    let compute_slot = publication.compute_slot.take();
    // Dropping the HTTP future detaches this already-started atomic unit. The
    // task retains the operation lock until blocking apply and publication
    // have both finished; no subsequent unit is scheduled by this task.
    tokio::spawn(async move {
        // Keep the worker slot until the detached atomic unit finishes.
        let _compute_slot = compute_slot;
        let result = Box::pin(commit_demand_unit_inner(
            &state,
            &active,
            previous,
            progress,
            inputs,
            publication,
            lease,
        ))
        .await;
        if let Err(error) = result {
            if let Some(identity) = active_standing_runtime_identity(&active) {
                let removed = state
                    .standing_runtimes
                    .runtimes
                    .lock()
                    .map_err(|_| ApiError::internal("standing runtime registry lock poisoned"))?
                    .remove(&standing_runtime_key(identity, &active.spec.view_id));
                // Preserve local lease and committed-pointer bookkeeping.
                drop(removed);
            }
            return Err(error);
        }
        Ok(operation_guard)
    })
    .await
    .map_err(ApiError::internal)?
}

async fn commit_demand_unit_inner(
    state: &ApiState,
    active: &ActiveMaterializedView,
    previous: Option<StandingRuntimeCheckpointRecord>,
    progress: DemandCheckpoint,
    inputs: Vec<RelationInputBatch>,
    publication: DemandPublication,
    lease: Arc<owner_lease::BackfillOwnerLease>,
) -> Result<(), ApiError> {
    let identity = active_standing_runtime_identity(active).ok_or_else(|| {
        ApiError::bad_request("demand materialization requires a standing runtime")
    })?;
    if progress.spec_hash != active.spec_hash {
        return Err(ApiError::conflict(
            "demand progress belongs to a different view specification",
        ));
    }
    let plan_hash = active
        .runtime
        .as_ref()
        .and_then(|binding| binding.logical_plan.as_ref())
        .and_then(|plan| plan.plan_hash.as_ref())
        .ok_or_else(|| ApiError::bad_request("demand materialization requires a plan hash"))?;
    if &progress.plan_hash != plan_hash {
        return Err(ApiError::conflict(
            "demand progress belongs to a different plan",
        ));
    }
    let prior_buffered = state.buffered_resident_views.get(&active.spec.view_id);
    let has_durable_base = prior_buffered.is_some()
        || previous.as_ref().is_some_and(|record| {
            record
                .demand_materialization
                .as_ref()
                .is_some_and(|saved| saved.full_complete)
        });
    let effective_prev_epoch = prior_buffered
        .as_ref()
        .map(|b| b.logical_epoch)
        .or_else(|| {
            previous
                .as_ref()
                .map(|record| record.checkpoint.logical_epoch)
        })
        .unwrap_or(0);
    let next_epoch = effective_prev_epoch
        .checked_add(1)
        .ok_or_else(|| ApiError::bad_request("demand logical epoch overflow"))?;
    let next_buffered_ticks = prior_buffered
        .as_ref()
        .map(|b| b.buffered_ticks)
        .unwrap_or(0)
        .saturating_add(u32::from(progress.full_complete));
    let can_buffer_resident = state.checkpoint_persist_interval_epochs > 1
        && has_durable_base
        && publication
            .bootstrap
            .as_ref()
            .is_none_or(|b| b.is_complete())
        && next_buffered_ticks < state.checkpoint_persist_interval_epochs;
    let progress_bytes = serde_json::to_vec(&progress).map_err(ApiError::internal)?;
    let key = EpochIdempotencyKey::new(format!(
        "demand:{next_epoch}:{}",
        stable_bytes_hash(&progress_bytes),
    ))
    .map_err(ApiError::bad_request)?;
    lease.ensure_owned()?;
    if state
        .standing_runtime(identity, &active.spec.view_id)?
        .is_none()
    {
        // A demand unit applies only its selected delta. Cache-miss restore
        // must not independently replay historical eager input.
        if previous.is_some() {
            restore_standing_runtime_resident_locked(state, active).await?;
        } else {
            ensure_standing_runtime_for_active_view(state, active).await?;
        }
    }
    let runtime = state
        .standing_runtime(identity, &active.spec.view_id)?
        .ok_or_else(|| ApiError::service_unavailable("demand runtime unavailable"))?;
    let already_installed = progress.full_complete
        && (progress.artifacts.is_empty()
            || previous.as_ref().is_some_and(|record| {
                record
                    .demand_materialization
                    .as_ref()
                    .is_some_and(|saved| saved.full_complete)
            }));
    let demand_mode = progress
        .event_time_replay_id
        .as_ref()
        .filter(|_| !already_installed)
        .map(|replay_id| {
            use velorix_core::standing_program::{
                DemandFrontierMode, InputEventTimeFrontier, RelationFrontier,
            };
            if progress.full_complete {
                DemandFrontierMode::Install {
                    replay_id: replay_id.clone(),
                    input_frontiers: inputs
                        .iter()
                        .map(|input| RelationFrontier {
                            relation_id: input.relation_id.clone(),
                            relation_version: input.relation_version.clone(),
                            stream_id: input.stream_id.clone(),
                            partition_id: input.partition_id,
                            committed_offset_exclusive: input.end_offset_exclusive,
                        })
                        .collect(),
                    input_event_time_frontiers: inputs
                        .iter()
                        .filter_map(|input| {
                            input.event_time_watermark.as_ref().map(|watermark| {
                                InputEventTimeFrontier {
                                    relation_id: input.relation_id.clone(),
                                    relation_version: input.relation_version.clone(),
                                    schema_fingerprint: input.schema_fingerprint.clone(),
                                    stream_id: input.stream_id.clone(),
                                    partition_id: input.partition_id,
                                    event_time_column_id: watermark.event_time_column_id.clone(),
                                    max_observed_event_time_ns: watermark
                                        .max_observed_event_time_ns,
                                    watermark_ns: watermark.watermark_ns,
                                }
                            })
                        })
                        .collect(),
                }
            } else {
                DemandFrontierMode::Defer {
                    replay_id: replay_id.clone(),
                    output_readiness: progress.event_time_output_readiness.clone(),
                }
            }
        });
    // Install authenticates the completed frontier vectors in the mode; it
    // carries no row or watermark batch which could be interpreted as replay.
    let inputs = if matches!(
        &demand_mode,
        Some(velorix_core::standing_program::DemandFrontierMode::Install { .. })
    ) {
        Vec::new()
    } else {
        inputs
    };
    if can_buffer_resident {
        let last_durable_record = prior_buffered
            .as_ref()
            .map(|b| Arc::clone(&b.last_durable_record))
            .or_else(|| previous.clone().map(Arc::new))
            .ok_or_else(|| ApiError::internal("buffered view missing durable base record"))?;
        let mut accumulated_deltas = prior_buffered
            .as_ref()
            .map(|b| b.accumulated_output_deltas.clone())
            .unwrap_or_default();
        let mut epoch_output_deltas = prior_buffered
            .as_ref()
            .map(|b| b.epoch_output_deltas.clone())
            .unwrap_or_default();
        let mut covered_frontiers = prior_buffered
            .as_ref()
            .map(|b| b.covered_input_frontiers.clone())
            .unwrap_or_else(|| last_durable_record.checkpoint.input_frontiers.clone());
        let mut upstream_buffered_epochs = prior_buffered
            .as_ref()
            .map(|b| b.upstream_buffered_epochs.clone())
            .unwrap_or_default();
        for di in &publication.direct_inputs {
            let prod_id = &di.published_relation.producer_view_id;
            if let Some(up_buf) = state.buffered_resident_views.get(prod_id) {
                upstream_buffered_epochs.insert(prod_id.clone(), up_buf.logical_epoch);
            } else {
                upstream_buffered_epochs.remove(prod_id);
            }
        }
        let inputs_for_frontiers = inputs.clone();
        let applied_deltas = ingest_epoch::apply_standing_runtime_changes_many_pure(
            Arc::clone(&runtime),
            next_epoch,
            key.clone(),
            inputs,
            demand_mode,
        )
        .await?;
        buffered_checkpoints::consolidate_view_output_deltas(
            &mut accumulated_deltas,
            &applied_deltas,
        )?;
        epoch_output_deltas.insert(next_epoch, applied_deltas);
        buffered_checkpoints::merge_input_frontiers(&mut covered_frontiers, &inputs_for_frontiers);
        let published_relation = published_relation_binding_for_active_view(active)?;
        let producer_logical_plan = active.runtime.as_ref().and_then(|r| r.logical_plan.clone());
        let mut output_event_time_watermarks = prior_buffered
            .as_ref()
            .map(|b| b.output_event_time_watermarks.clone())
            .unwrap_or_else(|| last_durable_record.output_event_time_watermarks.clone());
        if let Some(binding) = published_relation.as_ref() {
            for inp in &inputs_for_frontiers {
                if let Some(wm) = inp.event_time_watermark.as_ref() {
                    if let Some(existing) = output_event_time_watermarks
                        .iter_mut()
                        .find(|w| w.stream_id == binding.output_stream_id && w.partition_id == 0)
                    {
                        existing.max_observed_event_time_ns = existing
                            .max_observed_event_time_ns
                            .max(wm.max_observed_event_time_ns);
                        existing.watermark_ns = existing.watermark_ns.max(wm.watermark_ns);
                    } else {
                        output_event_time_watermarks.push(
                            velorix_core::standing_program::InputEventTimeWatermark {
                                stream_id: binding.output_stream_id.clone(),
                                partition_id: 0,
                                event_time_column_id: wm.event_time_column_id.clone(),
                                max_observed_event_time_ns: wm.max_observed_event_time_ns,
                                watermark_ns: wm.watermark_ns,
                            },
                        );
                    }
                }
            }
        }
        state
            .buffered_resident_views
            .insert(buffered_checkpoints::BufferedResidentViewState {
                identity: identity.clone(),
                view_id: active.spec.view_id.clone(),
                spec_hash: active.spec_hash.clone(),
                logical_epoch: next_epoch,
                buffered_ticks: next_buffered_ticks,
                last_durable_record,
                demand_progress: progress,
                source_cuts: publication.source_cuts,
                validated_source_publications: publication.validated_source_publications,
                direct_inputs: publication.direct_inputs,
                published_relation,
                producer_logical_plan,
                accumulated_output_deltas: accumulated_deltas,
                epoch_output_deltas,
                output_event_time_watermarks,
                covered_input_frontiers: covered_frontiers,
                upstream_buffered_epochs,
                published_input_bootstrap: publication.bootstrap,
            });
        if let Some(cache) = state.materialized_read_cache.as_ref() {
            cache.bump_watch_generation();
        }
        return Ok(());
    }
    // Flushing path: if buffered upstream producers exist, flush them first in
    // topological order so persisted `direct_view_inputs` reference durable S3 state.
    if !publication.direct_inputs.is_empty() {
        for di in &publication.direct_inputs {
            buffered_checkpoints::flush_view_checkpoint(
                state,
                &di.published_relation.producer_view_id,
            )
            .await?;
        }
    }
    let durable_previous = prior_buffered
        .as_ref()
        .map(|b| (*b.last_durable_record).clone())
        .or(previous);
    let allow_delta = publication
        .bootstrap
        .as_ref()
        .is_none_or(|b| b.is_complete())
        && prior_buffered.is_none();
    let applied = ingest_epoch::apply_standing_runtime_changes_and_checkpoint_with_delta(
        state,
        runtime,
        next_epoch,
        key,
        inputs,
        StandingRuntimeBudgetLimits::from_state(state),
        demand_mode,
        durable_previous.as_ref(),
        allow_delta,
    )
    .await?;
    let mut final_output_deltas = prior_buffered
        .as_ref()
        .map(|b| b.accumulated_output_deltas.clone())
        .unwrap_or_default();
    buffered_checkpoints::consolidate_view_output_deltas(
        &mut final_output_deltas,
        &applied.output_deltas,
    )?;
    let publication = Box::pin(async {
        lease.ensure_owned()?;
        let progress_bytes = velorix_core::arrow_state::ArrowState::measure_serializable(
            &progress,
            state.max_standing_runtime_state_payload_bytes,
        )
        .map_err(ApiError::bad_request)?;
        let state_bytes = applied
            .checkpoint
            .state_payload
            .as_ref()
            .map_or(0, |payload| payload.payload.len());
        if progress_bytes
            .checked_add(state_bytes)
            .is_none_or(|bytes| bytes > state.max_standing_runtime_state_payload_bytes)
        {
            return Err(ApiError::payload_too_large(
                "operator state plus demand progress exceeds configured state budget",
            ));
        }
        progress.validate_checkpoint(&applied.checkpoint)?;
        let mut context = StandingRuntimeCheckpointPersistContext::new(
            durable_previous,
            Vec::new(),
            lease.owner.clone(),
        )
        .with_demand_materialization(progress)
        .with_owner_renewal(Arc::clone(&lease.failure))
        .with_event_time_state(applied.staged_event_time_state)
        .with_published_relation(published_relation_binding_for_active_view(active)?)
        .with_producer_logical_plan(active.runtime.as_ref().and_then(|r| r.logical_plan.clone()))
        .with_precomputed_native_dag_output(applied.precomputed_native_dag_output)
        .with_delta_checkpoint(applied.delta_checkpoint, applied.delta_output_meta);
        if let Some(cuts) = publication.source_cuts {
            context = context.with_expected_relation_source_cuts(cuts);
        }
        context =
            context.with_validated_relation_publications(publication.validated_source_publications);
        context.published_input_bootstrap = publication.bootstrap;
        context.direct_view_inputs = publication.direct_inputs;
        context.validated_cursor_proofs = publication.cursor_proofs;
        persist_standing_runtime_checkpoint(
            state,
            &active.spec.view_id,
            &applied.checkpoint,
            &final_output_deltas,
            context,
            None,
        )
        .await?;
        state.buffered_resident_views.remove(&active.spec.view_id);
        Ok::<(), ApiError>(())
    })
    .await;
    // A failed/ambiguous CAS is resolved by the existing validated restore
    // path. No speculative rows or scope certificate remain resident.
    publication?;
    Ok(())
}

/// HTTP-only envelope: existing Rust callers of QueryViewRequest stay compatible.
#[derive(Clone, Debug, Deserialize)]
pub(super) struct DemandQueryRequest {
    #[serde(flatten)]
    pub(super) query: QueryViewRequest,
    #[serde(default)]
    pub(super) materialization: DemandRequest,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DemandRequest {
    #[serde(default)]
    pub(super) scope: Option<DemandScope>,
    #[serde(default)]
    pub(super) budget: DemandBudget,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DemandScope {
    #[serde(rename = "where")]
    pub(super) predicate: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct DemandBudget {
    pub(super) batch_limit: usize,
    pub(super) max_rows: usize,
    pub(super) max_bytes: usize,
    /// Cooperative deadline, checked between atomic checkpoint steps.
    pub(super) max_duration_ms: u64,
}

impl Default for DemandBudget {
    fn default() -> Self {
        Self {
            batch_limit: 1,
            max_rows: 4_000,
            max_bytes: 64 * 1024 * 1024,
            max_duration_ms: 1_000,
        }
    }
}

impl DemandBudget {
    pub(super) fn validate(&self) -> Result<(), ApiError> {
        if self.batch_limit == 0
            || self.max_rows == 0
            || self.max_bytes == 0
            || self.max_duration_ms == 0
        {
            return Err(ApiError::bad_request(
                "materialization budgets must be positive",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum DemandOrder {
    #[default]
    Forward,
    Reverse,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum DemandAction {
    #[default]
    Step,
    Pause,
    Resume,
}

/// Resource-bounded background precomputation configuration.
/// Default is intentionally OFF (`demand-only`) as a compute-cost optimization.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct BackgroundMaterializationConfig {
    pub(super) enabled: bool,
    pub(super) max_concurrency: usize,
    pub(super) max_rows_per_step: usize,
    pub(super) max_bytes_per_step: usize,
    pub(super) max_duration_ms: u64,
    pub(super) min_interval_ms: u64,
    pub(super) max_rss_bytes: u64,
}

impl Default for BackgroundMaterializationConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_concurrency: 1,
            max_rows_per_step: 100_000,
            max_bytes_per_step: 64 * 1024 * 1024,
            max_duration_ms: 2_000,
            min_interval_ms: 1_000,
            max_rss_bytes: 0,
        }
    }
}

impl BackgroundMaterializationConfig {
    pub(super) fn validate(&self) -> anyhow::Result<()> {
        if self.enabled
            && (self.max_concurrency == 0
                || self.max_rows_per_step == 0
                || self.max_bytes_per_step == 0
                || self.max_duration_ms == 0
                || self.min_interval_ms == 0)
        {
            anyhow::bail!("background materialization limits must be positive when enabled");
        }
        Ok(())
    }
}

fn current_process_rss_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
        let resident_pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
        Some(resident_pages.saturating_mul(4096))
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// Foreground demand has precedence at checkpoint boundaries. Explicit and
/// background work yields instead of interrupting a commit or starving queries.
#[derive(Default)]
pub(super) struct DemandScheduler {
    foreground: AtomicUsize,
    step: Arc<AsyncMutex<()>>,
    wake: Arc<tokio::sync::Notify>,
}

pub(super) struct DemandTurn {
    _step: tokio::sync::OwnedMutexGuard<()>,
}

pub(super) struct ForegroundDemand(Arc<DemandScheduler>);

impl Drop for ForegroundDemand {
    fn drop(&mut self) {
        self.0.foreground.fetch_sub(1, Ordering::AcqRel);
    }
}

impl DemandScheduler {
    /// Marks local or remote foreground work without serializing query waits.
    pub(super) fn foreground_guard(self: &Arc<Self>) -> ForegroundDemand {
        self.foreground.fetch_add(1, Ordering::AcqRel);
        ForegroundDemand(Arc::clone(self))
    }

    pub(super) fn notify_root_change(&self) {
        self.wake.notify_one();
    }

    pub(super) fn explicit_turn(self: &Arc<Self>) -> Option<DemandTurn> {
        if self.foreground.load(Ordering::Acquire) != 0 {
            return None;
        }
        let step = Arc::clone(&self.step).try_lock_owned().ok()?;
        if self.foreground.load(Ordering::Acquire) != 0 {
            return None;
        }
        Some(DemandTurn { _step: step })
    }

    /// Spawn the single resource-bounded background precomputation loop on
    /// `DemandScheduler` when explicitly enabled on a compute-capable role.
    pub(super) fn spawn_background(
        self: &Arc<Self>,
        state: ApiState,
        config: BackgroundMaterializationConfig,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        if !config.enabled || !state.allows_local_materialization() {
            return None;
        }
        let scheduler = Arc::clone(self);
        Some(tokio::spawn(async move {
            let interval = std::time::Duration::from_millis(config.min_interval_ms);
            let demand = DemandRequest {
                scope: None,
                budget: DemandBudget {
                    batch_limit: 1,
                    max_rows: config.max_rows_per_step,
                    max_bytes: config.max_bytes_per_step,
                    max_duration_ms: config.max_duration_ms,
                },
            };
            loop {
                tokio::select! {
                    _ = scheduler.wake.notified() => {}
                    _ = tokio::time::sleep(interval) => {}
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            break;
                        }
                    }
                }
                if *shutdown.borrow() {
                    break;
                }
                if scheduler.foreground.load(Ordering::Acquire) != 0 {
                    continue;
                }
                if config.max_rss_bytes > 0
                    && current_process_rss_bytes().is_some_and(|rss| rss >= config.max_rss_bytes)
                {
                    continue;
                }
                let Some(_turn) = scheduler.explicit_turn() else {
                    continue;
                };
                let Ok(snapshot) = ActiveViewReadSnapshot::load(&state).await else {
                    continue;
                };
                let mut more_work = false;
                let mut started = 0usize;
                for active in snapshot.views().iter().cloned() {
                    if *shutdown.borrow() || scheduler.foreground.load(Ordering::Acquire) != 0 {
                        break;
                    }
                    if active.lifecycle.admission_status
                        != MaterializedViewAdmissionStatus::Admitted
                    {
                        continue;
                    }
                    if !ingest_epoch::is_demand_managed_view_with_snapshot(
                        &state,
                        &active,
                        Some(&snapshot),
                    )
                    .await
                    .unwrap_or(false)
                    {
                        continue;
                    }
                    if started >= config.max_concurrency {
                        more_work = true;
                        break;
                    }
                    started += 1;
                    if let Ok(outcome) = materialize_demand_with_snapshot(
                        &state,
                        &active,
                        &demand,
                        DemandOrder::Forward,
                        false,
                        Some(snapshot.clone()),
                    )
                    .await
                    {
                        if !outcome.complete {
                            more_work = true;
                        }
                    }
                }
                if more_work && !*shutdown.borrow() {
                    tokio::time::sleep(interval).await;
                }
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{
        call_json, read_test_active_view, test_authoritative_api_state_with_store,
        DurableCapabilityMetaStore,
    };
    use axum::http::Method;
    use velorix_control::meta_admin::InMemoryMetaStore;

    async fn mixed_create(router: &Router, path: &str, body: Value) {
        let (status, response) = call_json(router, Method::POST, path, body).await;
        assert_eq!(status, StatusCode::CREATED, "{path}: {response}");
    }

    // A sealed producer and consumer, followed by one two-row direct publication.
    async fn mixed_incremental_fixture() -> (ApiState, ActiveMaterializedView, InMemoryMetaStore) {
        let clock = InMemoryMetaStore::default();
        let state = test_authoritative_api_state_with_store(
            Arc::new(object_store::memory::InMemory::new()),
            "mixed-demand",
            Arc::new(DurableCapabilityMetaStore::new(clock.clone())),
        )
        .await;
        let router = app(state.clone());
        for (name, measure, kind) in [
            ("orders", "amount", "int64"),
            ("customers", "region", "utf8"),
        ] {
            let columns = [("customer_id", "utf8"), (measure, kind)]
                .into_iter()
                .enumerate()
                .map(|(ordinal, (field, ty))| {
                    json!({"column_id":field, "name":field, "ordinal":ordinal, "nullable":false,
                        "logical_type":{"kind":ty}, "physical_arrow_type":{"kind":ty}})
                })
                .collect::<Vec<_>>();
            let registration = json!({"catalog":{
                "adapter_id":velorix_core::relation::CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
                "relation_schema":{"relation_id":name, "relation_name":name,
                    "relation_version":"v1", "columns":columns,
                    "primary_key_column_ids":["customer_id"], "allowed_operations":["insert"]}
            }});
            mixed_create(&router, "/v1/relations", registration).await;
        }
        for (name, inputs, sql) in [
            (
                "customer_totals",
                vec!["orders"],
                "SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id",
            ),
            (
                "region_totals",
                vec!["customers", "customer_totals"],
                "SELECT c.region, SUM(t.total) AS total FROM customers c JOIN customer_totals t \
                 ON c.customer_id = t.customer_id GROUP BY c.region",
            ),
        ] {
            let refs = inputs
                .iter()
                .map(|id| json!({"relation_id":id, "relation_version":"v1"}))
                .collect::<Vec<_>>();
            let declaration = json!({"view_id":name, "input_relation_refs":refs, "sql":sql});
            mixed_create(&router, "/v1/views", declaration).await;
        }
        let orders = json!({"relation_version":"v1", "stream_id":"orders", "partition_id":0,
            "start_offset_inclusive":0, "rows":[{"customer_id":"a","amount":2},
                {"customer_id":"b","amount":3},{"customer_id":"c","amount":5}]});
        mixed_create(&router, "/v1/relations/orders/ingest", orders).await;
        let customers = "/v1/relations/customers/ingest";
        let initial = json!({"relation_version":"v1", "stream_id":"customers", "partition_id":0,
            "start_offset_inclusive":0, "rows":[{"customer_id":"a","region":"north"}]});
        mixed_create(&router, customers, initial).await;
        let request = json!({"materialization":{"budget":{
            "batch_limit":16,"max_duration_ms":10000
        }}});
        let path = "/v1/views/region_totals/query";
        let (status, body) = call_json(&router, Method::POST, path, request).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["rows"], json!([{"region":"north","total":2}]));
        let more = json!({"relation_version":"v1", "stream_id":"customers", "partition_id":0,
            "start_offset_inclusive":1, "rows":[{"customer_id":"b","region":"north"},
                {"customer_id":"c","region":"north"}]});
        mixed_create(&router, customers, more).await;
        let active = read_test_active_view(&state, "region_totals")
            .await
            .unwrap();
        (state, active, clock)
    }

    async fn mixed_step(
        state: &ApiState,
        active: &ActiveMaterializedView,
        max_bytes: usize,
    ) -> Result<DemandOutcome, ApiError> {
        let request = DemandRequest {
            scope: None,
            budget: DemandBudget {
                max_rows: 1,
                max_bytes,
                max_duration_ms: 10_000,
                ..Default::default()
            },
        };
        materialize_demand_step(
            state,
            active,
            &request,
            DemandOrder::Forward,
            true,
            None,
            None,
        )
        .await
    }

    #[tokio::test]
    async fn mixed_shared_root_waits_for_the_same_cut_before_publishing() {
        let (state, _, _) = mixed_incremental_fixture().await;
        let router = app(state.clone());
        let refs = |ids: &[&str]| {
            ids.iter()
                .map(|id| {
                    json!({
                        "relation_id":id, "relation_version":"v1"
                    })
                })
                .collect::<Vec<_>>()
        };
        mixed_create(
            &router,
            "/v1/views",
            json!({
                "view_id":"forwarded_totals",
                "input_relation_refs":refs(&["customer_totals"]),
                "sql":"SELECT customer_id, total FROM customer_totals"
            }),
        )
        .await;
        mixed_create(&router, "/v1/views", json!({
            "view_id":"shared_totals",
            "input_relation_refs":refs(&["orders", "forwarded_totals"]),
            "sql":"SELECT o.customer_id, t.total FROM orders o JOIN forwarded_totals t ON o.customer_id = t.customer_id"
        })).await;
        let path = "/v1/views/shared_totals/query";
        let request =
            json!({"materialization":{"budget":{"batch_limit":32,"max_duration_ms":10000}}});
        let (status, first) = call_json(&router, Method::POST, path, request.clone()).await;
        assert_eq!(status, StatusCode::OK, "{first}");
        assert_eq!(first["rows"].as_array().unwrap().len(), 3);
        let active = read_test_active_view(&state, "shared_totals")
            .await
            .unwrap();
        let identity = active_standing_runtime_identity(&active).unwrap();
        let before =
            read_latest_standing_runtime_checkpoint_header(&state, identity, "shared_totals")
                .await
                .unwrap()
                .unwrap();
        // Simulate an ingest after the two ancestors have finished but before
        // the worker captures the direct source of the final consumer.
        mixed_create(
            &router,
            "/v1/relations/orders/ingest",
            json!({
                "relation_version":"v1","stream_id":"orders","partition_id":0,
                "start_offset_inclusive":3,"rows":[{"customer_id":"d","amount":7}]
            }),
        )
        .await;
        let step = mixed_step(&state, &active, 1 << 20).await.unwrap();
        assert_eq!(step.status, "dependency_pending");
        assert!(!step.complete && step.remaining_rows > 0 && step.read_bytes > 0);
        assert_eq!((step.processed_rows, step.work_units), (0, 0));
        let after =
            read_latest_standing_runtime_checkpoint_header(&state, identity, "shared_totals")
                .await
                .unwrap()
                .unwrap();
        assert_eq!(before.manifest_hash, after.manifest_hash);
        let (status, fresh) = call_json(&router, Method::POST, path, request).await;
        assert_eq!(status, StatusCode::OK, "{fresh}");
        let rows = fresh["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 4);
        assert!(rows.contains(&json!({"customer_id":"d","total":7})));
    }

    #[tokio::test]
    async fn mixed_partial_pause_resume_preserves_unsealed_cut_across_restart() {
        let (state, active, clock) = mixed_incremental_fixture().await;
        let step = mixed_step(&state, &active, 1 << 20).await.unwrap();
        assert!(!step.complete);
        assert_eq!(step.processed_rows, 1);
        let identity = active_standing_runtime_identity(&active).unwrap();
        let header =
            read_latest_standing_runtime_checkpoint_header(&state, identity, "region_totals")
                .await
                .unwrap()
                .unwrap();
        assert!(header
            .published_input_bootstrap
            .as_ref()
            .unwrap()
            .is_complete());
        let store = state.store.clone();
        let meta = state.meta_store.clone().unwrap();
        drop(state);
        let state = test_authoritative_api_state_with_store(store, "mixed-demand", meta).await;
        // Dropping a process must not release its unexpired authority. Prove
        // fencing first, then advance the test lease, not production timers.
        let Err(error) =
            set_demand_control(&state, &active, true, DemandOrder::Forward, None).await
        else {
            panic!("new owner bypassed a live lease");
        };
        assert_eq!(error.status, StatusCode::CONFLICT);
        assert!(error.message.contains("owner conflict"), "{error:?}");
        clock
            .expire_standing_runtime_owner_for_test(
                &identity.tenant_id,
                &identity.program_id,
                &active.spec.view_id,
            )
            .await
            .unwrap();
        for paused in [true, false] {
            set_demand_control(&state, &active, paused, DemandOrder::Forward, None)
                .await
                .unwrap();
            let saved =
                read_latest_standing_runtime_checkpoint_header(&state, identity, "region_totals")
                    .await
                    .unwrap()
                    .unwrap();
            assert!(saved.checkpoint.causal_cut.is_none());
            assert!(saved.checkpoint.input_coverage.is_none());
            assert_eq!(
                saved.checkpoint.input_frontiers,
                header.checkpoint.input_frontiers
            );
            assert_eq!(
                saved.published_input_bootstrap,
                header.published_input_bootstrap
            );
            let mut expected = header.demand_materialization.clone().unwrap();
            assert!(!expected.full_complete);
            assert!(expected.root_cuts.is_none());
            expected.paused = paused;
            assert_eq!(saved.demand_materialization, Some(expected));
        }
        let last = mixed_step(&state, &active, 1 << 20).await.unwrap();
        assert!(last.complete);
        assert_eq!(last.processed_rows, 1);
        let path = "/v1/views/region_totals/query";
        let (status, body) = call_json(&app(state), Method::POST, path, json!({})).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["rows"], json!([{"region":"north","total":10}]));
    }

    #[tokio::test]
    async fn mixed_inventory_exact_byte_budget_rejects_without_progress() {
        let (state, active, _) = mixed_incremental_fixture().await;
        let (previous, auth) = migration::read_checkpoint(&state, &active, usize::MAX)
            .await
            .unwrap();
        let inputs = view_dependencies::resolve_consumer_bootstrap_inputs_locked(
            &state,
            &active,
            previous.as_ref(),
        )
        .await
        .unwrap();
        let binding = published_relation_binding_for_active_view(&active)
            .unwrap()
            .unwrap();
        let (_, inventory) = crate::demand_published::capture_demand_published_artifacts(
            &state,
            &inputs,
            usize::MAX,
            previous.as_ref(),
            &binding,
        )
        .await
        .unwrap();
        let limit = auth + inventory;
        let error = mixed_step(&state, &active, limit).await.unwrap_err();
        assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
        let details = error.details.unwrap();
        assert_eq!(details["code"], "DEMAND_SOURCE_BUDGET_REQUIRED");
        assert_eq!(details["required_min_bytes"], limit + 1);
        assert_eq!(details["required_min_bytes_is_lower_bound"], true);
        let (after, _) = migration::read_checkpoint(&state, &active, usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            after.unwrap().manifest_hash,
            previous.unwrap().manifest_hash
        );
        let retry = mixed_step(&state, &active, 1 << 20).await.unwrap();
        assert_eq!(retry.processed_rows, 1);
    }

    #[tokio::test]
    async fn mixed_backfill_status_counts_direct_publications_through_partial_replay() {
        let (state, active, _) = mixed_incremental_fixture().await;
        for expected in [1, 1, 0] {
            let status = committed_backfill_progress(&state, &active).await.unwrap();
            assert_eq!(status.total_batches, 2);
            assert_eq!(status.remaining_batches, expected);
            assert_eq!(status.processed_batches, 2 - expected);
            if expected != 0 {
                let step = mixed_step(&state, &active, 1 << 20).await.unwrap();
                assert_eq!(step.processed_rows, 1);
            }
        }
    }

    #[tokio::test]
    async fn foreground_guard_marks_priority_without_waiting_for_explicit_work() {
        let scheduler = Arc::new(DemandScheduler::default());
        let boundary = scheduler
            .explicit_turn()
            .expect("idle explicit work may start");

        let foreground = scheduler.foreground_guard();
        assert_eq!(scheduler.foreground.load(Ordering::Acquire), 1);
        assert!(scheduler.explicit_turn().is_none());

        drop(foreground);
        assert_eq!(scheduler.foreground.load(Ordering::Acquire), 0);
        assert!(scheduler.explicit_turn().is_none());

        drop(boundary);
        assert!(scheduler.explicit_turn().is_some());
    }

    #[test]
    fn background_materialization_defaults_off_and_validates() {
        let cfg = BackgroundMaterializationConfig::default();
        assert!(!cfg.enabled);
        assert!(cfg.validate().is_ok());

        let mut bad = cfg;
        bad.enabled = true;
        bad.max_rows_per_step = 0;
        assert!(bad.validate().is_err());

        let mut valid = cfg;
        valid.enabled = true;
        assert!(valid.validate().is_ok());
    }

    #[test]
    fn sparse_inspection_preserves_signed_rows_and_does_not_reapply_overlap() {
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("value", arrow::datatypes::DataType::Int64, false),
            arrow::datatypes::Field::new("weight", arrow::datatypes::DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow::array::Int64Array::from(vec![7, 9, 7, 11])),
                Arc::new(arrow::array::Int64Array::from(vec![1, 2, -1, 1])),
            ],
        )
        .unwrap();
        let input = RelationInputBatch {
            relation_id: "events".into(),
            relation_version: "v1".into(),
            stream_id: "events".into(),
            partition_id: 0,
            schema_fingerprint: "schema".into(),
            start_offset_inclusive: 10,
            end_offset_exclusive: 14,
            event_time_watermark: None,
            encoding: RelationInputEncodingV1::SourceRelationV1,
            batches: vec![batch],
        };
        let initial = DemandArtifactProgress {
            artifact_key: "artifact".into(),
            artifact_hash: "hash".into(),
            applied: ProcessedSpans::new(4),
            inspected: BTreeMap::new(),
            source_watermark: None,
        };
        let (a, selected) = initial
            .stage_inspection(&input, "a", [0, 4], &[true, false, true, false])
            .unwrap();
        let runs = initial
            .selected_source_runs(&input, [0, 4], &[true, false, true, false])
            .unwrap();
        assert_eq!(
            runs.iter()
                .map(|run| (run.start_offset_inclusive, run.end_offset_exclusive))
                .collect::<Vec<_>>(),
            vec![(10, 11), (12, 13)]
        );
        assert!(runs.iter().all(|run| run
            .batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>()
            == 1));
        let uncovered = a.selected_source_runs(&input, [0, 4], &[true; 4]).unwrap();
        assert_eq!(
            uncovered
                .iter()
                .map(|run| (run.start_offset_inclusive, run.end_offset_exclusive))
                .collect::<Vec<_>>(),
            vec![(11, 12), (13, 14)]
        );
        let evidence_only = a.selected_source_runs(&input, [0, 4], &[false; 4]).unwrap();
        assert!(evidence_only[0].batches.is_empty());
        assert_eq!(
            evidence_only[0].start_offset_inclusive,
            evidence_only[0].end_offset_exclusive
        );
        assert_eq!(
            selected
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
        assert_eq!(
            selected.batches[1]
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .value(0),
            -1
        );
        assert_eq!(selected.end_offset_exclusive, 0);
        assert_eq!(a.applied.contiguous_frontier(), 1);
        assert_eq!(initial.applied.processed_len(), 0);
        let (both, selected) = a
            .stage_inspection(&input, "all", [0, 4], &[true; 4])
            .unwrap();
        assert_eq!(
            selected
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
        assert!(both.applied.is_complete());
        let restored: DemandArtifactProgress =
            serde_json::from_slice(&serde_json::to_vec(&both).unwrap()).unwrap();
        let (_, replay) = restored
            .stage_inspection(&input, "all", [0, 4], &[true; 4])
            .unwrap();
        assert_eq!(replay.batches.len(), 1);
        assert_eq!(replay.batches[0].num_rows(), 0);
        assert_eq!(replay.batches[0].schema(), input.batches[0].schema());
        assert!(restored
            .stage_inspection(&input, "bad", [0, 5], &[true; 5])
            .is_err());
    }

    #[test]
    fn inspection_order_preserves_gaps_and_scope_independence() {
        let progress = DemandArtifactProgress {
            artifact_key: "artifact".into(),
            artifact_hash: "digest".into(),
            applied: ProcessedSpans::from_spans(8, vec![[1, 3], [6, 8]]).unwrap(),
            inspected: BTreeMap::from([(
                "a".into(),
                ProcessedSpans::from_spans(8, vec![[0, 3], [6, 8]]).unwrap(),
            )]),
            source_watermark: None,
        };
        assert_eq!(
            progress.next_inspection("a", DemandOrder::Forward, 2),
            Some([3, 5])
        );
        assert_eq!(
            progress.next_inspection("a", DemandOrder::Reverse, 2),
            Some([4, 6])
        );
        // An unrelated scope still inspects previously excluded rows. Already
        // applied rows are skipped at application, not at predicate inspection.
        assert_eq!(
            progress.next_inspection("b", DemandOrder::Forward, 2),
            Some([0, 2])
        );
        assert_eq!(progress.next_inspection("a", DemandOrder::Forward, 0), None);
        assert_eq!(progress.applied.contiguous_frontier(), 0);
    }
}
