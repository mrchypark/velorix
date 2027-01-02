//! Decoupled checkpoint durability (`VELORIX_CHECKPOINT_PERSIST_INTERVAL_EPOCHS`).
//!
//! Raw ingest batches are always durably written to S3 before acknowledgement.
//! When `checkpoint_persist_interval_epochs > 1`, views whose base epoch 1 is
//! already durable buffer ticks `2..N-1` in resident memory:
//! - zero view checkpoint serialization / ZSTD encodes,
//! - zero view S3 PUTs and zero Meta CAS calls,
//! - live queries serve directly from resident Arrow output batches,
//! - co-located chained views consume buffered upstream deltas directly in RAM.
//!
//! At tick `N` or on explicit flush (`POST /v1/views/{view_id}/checkpoint/flush`
//! or `POST /v1/admin/checkpoints/flush`), buffered upstream producers flush
//! first in topological order, then the view persists one consolidated durable
//! checkpoint over its last durable S3 predecessor.
//!
//! On crash or restart (`clear_standing_runtimes()`), buffered resident state is
//! discarded and the next query replays durable S3 ingest batches since the last
//! durable S3 checkpoint to recover the exact same state.

use super::*;
use arrow::array::{Int64Array, UInt32Array};
use arrow::compute::take;
use std::collections::VecDeque;
use velorix_core::delta::DeltaBatch;
use velorix_core::standing_program::{
    InputEventTimeWatermark, RelationFrontier, RelationInputBatch, RelationInputEncodingV1,
    RuntimeCheckpoint, StandingProgramIdentity, ViewOutputDelta,
};

const MAX_RESIDENT_PAGE_SNAPSHOTS: usize = 16;
const MAX_RESIDENT_PAGE_SNAPSHOT_BYTES: usize = 64 * 1024 * 1024;
const RESIDENT_PAGE_SNAPSHOT_TTL: std::time::Duration = std::time::Duration::from_secs(60);

pub(crate) struct PinnedResidentPageSnapshot {
    pub(crate) schema: arrow::datatypes::SchemaRef,
    pub(crate) batches: Arc<Vec<RecordBatch>>,
    pub(crate) approx_bytes: usize,
    pub(crate) created_at: std::time::Instant,
}

#[derive(Default)]
struct ResidentPageSnapshotCache {
    next_seq: u64,
    total_bytes: usize,
    order: VecDeque<String>,
    entries: BTreeMap<String, Arc<PinnedResidentPageSnapshot>>,
}

impl ResidentPageSnapshotCache {
    fn evict_expired(&mut self) {
        let now = std::time::Instant::now();
        let expired: Vec<String> = self
            .entries
            .iter()
            .filter(|(_, snap)| now.duration_since(snap.created_at) > RESIDENT_PAGE_SNAPSHOT_TTL)
            .map(|(id, _)| id.clone())
            .collect();
        if expired.is_empty() {
            return;
        }
        for id in &expired {
            if let Some(removed) = self.entries.remove(id) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.approx_bytes);
            }
        }
        self.order.retain(|id| self.entries.contains_key(id));
    }

    fn insert(
        &mut self,
        schema: arrow::datatypes::SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> Option<(String, usize)> {
        self.evict_expired();
        let total_rows = batches
            .iter()
            .try_fold(0usize, |acc, b| acc.checked_add(b.num_rows()))?;
        let approx_bytes = batches.iter().fold(0usize, |acc, b| {
            acc.saturating_add(b.get_array_memory_size())
        });
        if approx_bytes > MAX_RESIDENT_PAGE_SNAPSHOT_BYTES {
            return None;
        }
        while self.entries.len() >= MAX_RESIDENT_PAGE_SNAPSHOTS
            || self.total_bytes.saturating_add(approx_bytes) > MAX_RESIDENT_PAGE_SNAPSHOT_BYTES
        {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(removed) = self.entries.remove(&oldest) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.approx_bytes);
            }
        }
        let id = format!("rp-{}", self.next_seq);
        self.next_seq = self.next_seq.wrapping_add(1);
        self.total_bytes = self.total_bytes.saturating_add(approx_bytes);
        self.order.push_back(id.clone());
        self.entries.insert(
            id.clone(),
            Arc::new(PinnedResidentPageSnapshot {
                schema,
                batches: Arc::new(batches),
                approx_bytes,
                created_at: std::time::Instant::now(),
            }),
        );
        Some((id, total_rows))
    }

    fn get(&mut self, snapshot_id: &str) -> Option<Arc<PinnedResidentPageSnapshot>> {
        let expired = self
            .entries
            .get(snapshot_id)
            .is_some_and(|snap| snap.created_at.elapsed() > RESIDENT_PAGE_SNAPSHOT_TTL);
        if expired {
            if let Some(removed) = self.entries.remove(snapshot_id) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.approx_bytes);
            }
            self.order.retain(|id| id != snapshot_id);
            return None;
        }
        self.entries.get(snapshot_id).cloned()
    }

    fn clear(&mut self) {
        self.total_bytes = 0;
        self.order.clear();
        self.entries.clear();
    }
}

#[derive(Clone)]
pub(crate) struct BufferedResidentViewState {
    pub(crate) identity: StandingProgramIdentity,
    pub(crate) view_id: String,
    pub(crate) spec_hash: String,
    pub(crate) logical_epoch: u64,
    pub(crate) buffered_ticks: u32,
    pub(crate) last_durable_record: Arc<StandingRuntimeCheckpointRecord>,
    pub(crate) demand_progress: demand_materialization::DemandCheckpoint,
    pub(crate) source_cuts: Option<Vec<RelationIngestSourceIdentityCutV1>>,
    pub(crate) validated_source_publications: Vec<recovery::ValidatedRelationPublication>,
    pub(crate) direct_inputs: Vec<StandingRuntimeDirectViewInputV1>,
    pub(crate) published_relation: Option<PublishedRelationBindingV1>,
    pub(crate) producer_logical_plan: Option<velorix_core::view_plan::VelorixLogicalViewPlanV1>,
    pub(crate) accumulated_output_deltas: Vec<ViewOutputDelta>,
    /// Per-tick delta snapshots since `last_durable_record`, keyed by buffered
    /// epoch so co-located downstream consumers can read only unseen epochs.
    pub(crate) epoch_output_deltas: BTreeMap<u64, Vec<ViewOutputDelta>>,
    pub(crate) output_event_time_watermarks: Vec<InputEventTimeWatermark>,
    pub(crate) covered_input_frontiers: Vec<RelationFrontier>,
    /// Map of upstream producer `view_id` -> producer's buffered `logical_epoch`
    /// observed when this consumer applied its latest buffered step.
    pub(crate) upstream_buffered_epochs: BTreeMap<String, u64>,
    pub(crate) published_input_bootstrap:
        Option<velorix_control::meta_admin::PublishedInputBootstrapProgressV1>,
}

impl BufferedResidentViewState {
    /// Builds an in-memory checkpoint-record overlay so source/published demand
    /// reconciliation sees the latest buffered progress without altering any
    /// durable S3 or MetaStore checkpoint record.
    pub(crate) fn effective_record_overlay(&self) -> StandingRuntimeCheckpointRecord {
        let mut record = (*self.last_durable_record).clone();
        record.checkpoint.logical_epoch = self.logical_epoch;
        record.checkpoint.input_frontiers = self.covered_input_frontiers.clone();
        record.demand_materialization = Some(self.demand_progress.clone());
        record.output_event_time_watermarks = self.output_event_time_watermarks.clone();
        if self.published_input_bootstrap.is_some() {
            record.published_input_bootstrap = self.published_input_bootstrap.clone();
        }
        record
    }
}

#[derive(Clone, Default)]
pub(crate) struct BufferedResidentViewRegistry {
    inner: Arc<Mutex<BTreeMap<String, BufferedResidentViewState>>>,
    page_snapshots: Arc<Mutex<ResidentPageSnapshotCache>>,
}

impl BufferedResidentViewRegistry {
    pub(crate) fn get(&self, view_id: &str) -> Option<BufferedResidentViewState> {
        self.inner.lock().ok()?.get(view_id).cloned()
    }

    pub(crate) fn insert(&self, entry: BufferedResidentViewState) {
        if let Ok(mut map) = self.inner.lock() {
            map.insert(entry.view_id.clone(), entry);
        }
    }

    pub(crate) fn remove(&self, view_id: &str) -> Option<BufferedResidentViewState> {
        self.inner.lock().ok()?.remove(view_id)
    }

    pub(crate) fn clear(&self) {
        if let Ok(mut map) = self.inner.lock() {
            map.clear();
        }
        if let Ok(mut cache) = self.page_snapshots.lock() {
            cache.clear();
        }
    }

    pub(crate) fn insert_page_snapshot(
        &self,
        schema: arrow::datatypes::SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> Option<(String, usize)> {
        self.page_snapshots.lock().ok()?.insert(schema, batches)
    }

    pub(crate) fn get_page_snapshot(
        &self,
        snapshot_id: &str,
    ) -> Option<Arc<PinnedResidentPageSnapshot>> {
        self.page_snapshots.lock().ok()?.get(snapshot_id)
    }

    pub(crate) fn view_ids(&self) -> Vec<String> {
        self.inner
            .lock()
            .map(|map| map.keys().cloned().collect())
            .unwrap_or_default()
    }
}

pub(super) fn consolidate_view_output_deltas(
    accumulated: &mut Vec<ViewOutputDelta>,
    incoming: &[ViewOutputDelta],
) -> Result<(), ApiError> {
    for delta in incoming {
        if let Some(existing) = accumulated
            .iter_mut()
            .find(|item| item.view_id == delta.view_id)
        {
            let mut combined = existing.delta.records().to_vec();
            combined.extend_from_slice(delta.delta.records());
            let net = DeltaBatch::from_records(combined)
                .net_rows()
                .map_err(|error| ApiError::internal(format!("delta consolidation: {error}")))?;
            existing.delta = DeltaBatch::from_records(net);
            existing.schema_fingerprint = delta.schema_fingerprint.clone();
        } else {
            let net = delta
                .delta
                .net_rows()
                .map_err(|error| ApiError::internal(format!("delta consolidation: {error}")))?;
            accumulated.push(ViewOutputDelta {
                view_id: delta.view_id.clone(),
                schema_fingerprint: delta.schema_fingerprint.clone(),
                delta: DeltaBatch::from_records(net),
            });
        }
    }
    Ok(())
}

pub(super) fn merge_input_frontiers(
    frontiers: &mut Vec<RelationFrontier>,
    inputs: &[RelationInputBatch],
) {
    for input in inputs {
        if let Some(existing) = frontiers.iter_mut().find(|f| {
            f.relation_id == input.relation_id
                && f.relation_version == input.relation_version
                && f.stream_id == input.stream_id
                && f.partition_id == input.partition_id
        }) {
            existing.committed_offset_exclusive = existing
                .committed_offset_exclusive
                .max(input.end_offset_exclusive);
        } else {
            frontiers.push(RelationFrontier {
                relation_id: input.relation_id.clone(),
                relation_version: input.relation_version.clone(),
                stream_id: input.stream_id.clone(),
                partition_id: input.partition_id,
                committed_offset_exclusive: input.end_offset_exclusive,
            });
        }
    }
    frontiers.sort_by(|a, b| {
        (
            &a.relation_id,
            &a.relation_version,
            &a.stream_id,
            a.partition_id,
        )
            .cmp(&(
                &b.relation_id,
                &b.relation_version,
                &b.stream_id,
                b.partition_id,
            ))
    });
}

/// Converts unseen buffered epochs from a co-located upstream producer into a
/// single `RelationInputBatch` without touching S3.
pub(super) fn buffered_upstream_to_relation_input(
    upstream: &BufferedResidentViewState,
    binding: &PublishedRelationBindingV1,
    after_epoch_inclusive: u64,
    max_bytes: usize,
) -> Result<Option<RelationInputBatch>, ApiError> {
    if upstream.logical_epoch <= after_epoch_inclusive {
        return Ok(None);
    }
    let durable_epoch = upstream.last_durable_record.checkpoint.logical_epoch;
    let mut combined_records = Vec::new();
    for (&epoch, deltas) in &upstream.epoch_output_deltas {
        if epoch > after_epoch_inclusive && epoch > durable_epoch {
            for delta in deltas {
                if delta.view_id == binding.producer_view_id {
                    combined_records.extend_from_slice(delta.delta.records());
                }
            }
        }
    }
    let batch =
        view_dependencies::published_rows_to_record_batch(binding, &combined_records, max_bytes)?;
    let wm = upstream
        .output_event_time_watermarks
        .iter()
        .find(|w| w.stream_id == binding.output_stream_id && w.partition_id == 0)
        .cloned();
    Ok(Some(RelationInputBatch {
        relation_id: binding.relation.relation_id.clone(),
        relation_version: binding.relation.relation_version.clone(),
        schema_fingerprint: binding.relation.schema_fingerprint.clone(),
        stream_id: binding.output_stream_id.clone(),
        partition_id: 0,
        start_offset_inclusive: after_epoch_inclusive.max(durable_epoch),
        end_offset_exclusive: upstream.logical_epoch,
        event_time_watermark: wm,
        encoding: RelationInputEncodingV1::PublishedRelationDeltaV1 {
            delta_codec_identity: binding.delta_codec_identity.clone(),
            output_schema_hash: binding.output_schema_hash.clone(),
            weight_field_name: PUBLISHED_DELTA_WEIGHT_FIELD_V1.to_owned(),
            weight_field_index: binding.relation.columns.len(),
        },
        batches: vec![batch],
    }))
}

fn expand_positive_weighted_batch(
    batch: RecordBatch,
    weights: &Int64Array,
) -> Result<Option<RecordBatch>, ApiError> {
    if batch.num_rows() == 0 {
        return Ok(None);
    }
    let mut all_unit = true;
    let mut any_positive = false;
    for i in 0..weights.len() {
        let w = weights.value(i);
        if w < 0 {
            return Err(ApiError::conflict(
                "resident live output contains negative multiplicity",
            ));
        }
        if w > 0 {
            any_positive = true;
        }
        if w != 1 {
            all_unit = false;
        }
    }
    if !any_positive {
        return Ok(None);
    }
    if all_unit {
        return Ok(Some(batch));
    }
    let mut indices = Vec::with_capacity(batch.num_rows());
    for i in 0..weights.len() {
        let w = weights.value(i);
        if w > 0 {
            let count = usize::try_from(w)
                .map_err(|_| ApiError::internal("resident output weight overflow"))?;
            let idx = u32::try_from(i)
                .map_err(|_| ApiError::internal("resident output row index overflow"))?;
            for _ in 0..count {
                indices.push(idx);
            }
        }
    }
    let idx_array = UInt32Array::from(indices);
    let cols = batch
        .columns()
        .iter()
        .map(|col| take(col.as_ref(), &idx_array, None))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| ApiError::internal(format!("resident output take failed: {error}")))?;
    RecordBatch::try_new(batch.schema(), cols)
        .map(Some)
        .map_err(|error| ApiError::internal(format!("resident output batch failed: {error}")))
}

/// Extracts current live Arrow output batches directly from a resident standing
/// runtime without touching S3 or JSON checkpoint serialization. Supports
/// `NativeDagRuntime`, `TemporalJoinRuntime`, and every runtime implementing
/// `checkpoint_header_for_delta`. Returns `Ok(None)` only for unsupported runtimes.
pub(super) async fn extract_live_output_batches(
    runtime: SharedStandingRuntime,
    output_schema: RelationSchema,
    max_bytes: usize,
) -> Result<Option<Vec<RecordBatch>>, ApiError> {
    tokio::task::spawn_blocking(move || {
        let guard = runtime
            .lock()
            .map_err(|_| ApiError::internal("standing runtime lock poisoned"))?;
        if let Some(res) =
            velorix_runtime::materialized_view_runtime::native_dag_live_output_batches(
                guard.as_ref(),
            )
        {
            let (_schema, weighted_batches) = res.map_err(ApiError::bad_request)?;
            let mut out = Vec::with_capacity(weighted_batches.len());
            for (batch, weights) in weighted_batches {
                if let Some(expanded) = expand_positive_weighted_batch(batch, &weights)? {
                    out.push(expanded);
                }
            }
            return Ok(Some(out));
        }
        let Some(header) = guard
            .checkpoint_header_for_delta(String::new(), true)
            .map_err(ApiError::bad_request)?
        else {
            return Ok(None);
        };
        let delta = header
            .live_bag_output
            .or(header.live_keyed_output)
            .unwrap_or_else(|| DeltaBatch::from_records([]));
        let mut records = delta.net_rows().map_err(ApiError::bad_request)?;
        records.retain(|r| r.weight > 0);
        if records.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let binding = PublishedRelationBindingV1 {
            schema_version: 1,
            producer_view_id: output_schema.relation_id.clone(),
            producer_view_generation: 0,
            producer_plan_hash: String::new(),
            relation: output_schema.clone(),
            output_schema_hash: String::new(),
            key_descriptor_hash: String::new(),
            output_stream_id: String::new(),
            delta_codec_identity: String::new(),
            frontier_kind: String::new(),
            event_time_column_id: None,
        };
        let batch =
            view_dependencies::published_rows_to_record_batch(&binding, &records, max_bytes)?;
        let weight_col_idx = output_schema.columns.len();
        let weights = batch
            .column(weight_col_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| ApiError::internal("resident live output weight column invalid"))?
            .clone();
        let data_indices: Vec<usize> = (0..weight_col_idx).collect();
        let data_batch = batch.project(&data_indices).map_err(ApiError::internal)?;
        match expand_positive_weighted_batch(data_batch, &weights)? {
            Some(expanded) => Ok(Some(vec![expanded])),
            None => Ok(Some(Vec::new())),
        }
    })
    .await
    .map_err(ApiError::internal)?
}

/// Flushes a single buffered view (and any buffered upstream producers first, in
/// topological order) to durable S3 + MetaStore storage as one consolidated
/// checkpoint. Returns `Ok(Some(flushed_epoch))` if buffered state was flushed,
/// or `Ok(None)` if the view had no buffered state.
pub(super) async fn flush_view_checkpoint(
    state: &ApiState,
    view_id: &str,
) -> Result<Option<u64>, ApiError> {
    Box::pin(flush_view_checkpoint_inner(
        state,
        view_id,
        &mut BTreeSet::new(),
    ))
    .await
}

async fn flush_view_checkpoint_inner(
    state: &ApiState,
    view_id: &str,
    visiting: &mut BTreeSet<String>,
) -> Result<Option<u64>, ApiError> {
    let Some(buffered) = state.buffered_resident_views.get(view_id) else {
        return Ok(None);
    };
    if !visiting.insert(view_id.to_owned()) {
        return Err(ApiError::conflict(format!(
            "cycle while flushing buffered view `{view_id}`"
        )));
    }
    let upstream_ids: Vec<String> = buffered.upstream_buffered_epochs.keys().cloned().collect();
    for upstream_id in upstream_ids {
        Box::pin(flush_view_checkpoint_inner(state, &upstream_id, visiting)).await?;
    }
    visiting.remove(view_id);

    let Some(buffered) = state.buffered_resident_views.get(view_id) else {
        return Ok(None);
    };
    let active = view_dependencies::read_active_from_meta(state, view_id).await?;
    let identity = &buffered.identity;
    let operation = state.standing_runtime_operation_lock(identity, view_id)?;
    let _guard = operation.lock_owned().await;

    // Re-check under the operation lock in case a concurrent flush finished.
    let Some(buffered) = state.buffered_resident_views.get(view_id) else {
        return Ok(None);
    };
    let runtime = state.standing_runtime(identity, view_id)?.ok_or_else(|| {
        state.buffered_resident_views.remove(view_id);
        ApiError::conflict(format!(
            "buffered view `{view_id}` runtime missing; dropped buffered state for replay"
        ))
    })?;
    let lease = owner_lease::BackfillOwnerLease::start(state, identity, view_id).await?;

    let progress = buffered.demand_progress.clone();
    let runtime_for_cp = Arc::clone(&runtime);
    let mut checkpoint: RuntimeCheckpoint = tokio::task::spawn_blocking(move || {
        let guard = runtime_for_cp
            .lock()
            .map_err(|_| ApiError::internal("standing runtime lock poisoned"))?;
        guard.checkpoint().map_err(ApiError::bad_request)
    })
    .await
    .map_err(ApiError::internal)??;
    checkpoint.logical_epoch = buffered.logical_epoch;
    checkpoint.input_frontiers = buffered.covered_input_frontiers.clone();
    progress.validate_checkpoint(&checkpoint)?;

    // Refresh direct view input cursors & proofs now that all buffered upstream
    // producers have been durably flushed to S3 + MetaStore.
    let mut refreshed_direct_inputs = Vec::with_capacity(buffered.direct_inputs.len());
    let mut refreshed_proofs = Vec::with_capacity(buffered.direct_inputs.len());
    for input in &buffered.direct_inputs {
        let binding = &input.published_relation;
        let Some(meta) = state.meta_store.as_ref() else {
            return Err(ApiError::service_unavailable("metadata required for flush"));
        };
        let pointer = meta
            .read_standing_runtime_checkpoint(
                &input.cursor.producer_tenant_id,
                &input.cursor.producer_program_id,
                &binding.producer_view_id,
            )
            .await
            .map_err(meta_error_to_api)?
            .ok_or_else(|| {
                ApiError::conflict(format!(
                    "upstream producer `{}` missing durable checkpoint during flush",
                    binding.producer_view_id
                ))
            })?;
        let header =
            checkpoint_publication::read_standing_runtime_checkpoint_header_from_pointer_shared(
                state,
                &input.cursor.producer_tenant_id,
                &input.cursor.producer_program_id,
                &binding.producer_view_id,
                &pointer,
            )
            .await?;
        let cursor = view_dependencies::cursor_from_producer_header(
            &input.cursor.input_edge,
            binding,
            &header,
        )?;
        let (_, proof) = checkpoint_publication::read_authoritative_cursor_checkpoint_header(
            state,
            &cursor.producer_tenant_id,
            binding,
            &cursor,
        )
        .await?;
        refreshed_direct_inputs.push(StandingRuntimeDirectViewInputV1 {
            published_relation: binding.clone(),
            cursor,
        });
        refreshed_proofs.push(proof);
    }

    let mut context = StandingRuntimeCheckpointPersistContext::new(
        Some((*buffered.last_durable_record).clone()),
        Vec::new(),
        lease.owner.clone(),
    )
    .with_demand_materialization(progress)
    .with_owner_renewal(Arc::clone(&lease.failure))
    .with_published_relation(buffered.published_relation.clone())
    .with_producer_logical_plan(
        buffered
            .producer_logical_plan
            .clone()
            .or_else(|| active.runtime.as_ref().and_then(|r| r.logical_plan.clone())),
    );
    if let Some(cuts) = buffered.source_cuts.clone() {
        context = context.with_expected_relation_source_cuts(cuts);
    }
    context = context
        .with_validated_relation_publications(buffered.validated_source_publications.clone());
    context.published_input_bootstrap = buffered.published_input_bootstrap.clone();
    context.direct_view_inputs = refreshed_direct_inputs;
    context.validated_cursor_proofs = refreshed_proofs;

    let flushed_epoch = buffered.logical_epoch;
    persist_standing_runtime_checkpoint(
        state,
        view_id,
        &checkpoint,
        &buffered.accumulated_output_deltas,
        context,
        None,
    )
    .await?;
    state.buffered_resident_views.remove(view_id);
    if let Some(cache) = state.materialized_read_cache.as_ref() {
        cache.bump_watch_generation();
    }
    Ok(Some(flushed_epoch))
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct FlushReport {
    pub(super) flushed_views: BTreeMap<String, u64>,
}

pub(super) async fn flush_all_buffered_views(state: &ApiState) -> Result<FlushReport, ApiError> {
    let ids = state.buffered_resident_views.view_ids();
    let mut flushed = BTreeMap::new();
    for id in ids {
        if let Some(epoch) = flush_view_checkpoint(state, &id).await? {
            flushed.insert(id, epoch);
        }
    }
    Ok(FlushReport {
        flushed_views: flushed,
    })
}

pub(super) async fn flush_view_checkpoint_http(
    State(state): State<ApiState>,
    AxumPath(view_id): AxumPath<String>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let epoch = flush_view_checkpoint(&state, &view_id).await?;
    Ok((
        StatusCode::OK,
        Json(json!({
            "view_id": view_id,
            "flushed": epoch.is_some(),
            "flushed_epoch": epoch,
        })),
    ))
}

pub(super) async fn flush_admin_checkpoints_http(
    State(state): State<ApiState>,
) -> Result<(StatusCode, Json<FlushReport>), ApiError> {
    let report = flush_all_buffered_views(&state).await?;
    Ok((StatusCode::OK, Json(report)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{
        call_json, test_authoritative_api_state_with_store, CountingObjectStore,
        DurableCapabilityMetaStore, ObjectStoreAccessCounts,
    };
    use axum::http::Method;
    use object_store::memory::InMemory;
    use velorix_control::meta_admin::InMemoryMetaStore;

    async fn setup_app(
        persist_interval: u32,
        ns: &str,
    ) -> (
        ApiState,
        axum::Router,
        Arc<dyn ObjectStore>,
        Arc<dyn MetaStore>,
        ObjectStoreAccessCounts,
    ) {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let counts = ObjectStoreAccessCounts::default();
        let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(inner, counts.clone()));
        let meta: Arc<dyn MetaStore> =
            Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
        let state =
            test_authoritative_api_state_with_store(Arc::clone(&store), ns, Arc::clone(&meta))
                .await
                .with_checkpoint_full_interval(30)
                .with_checkpoint_persist_interval_epochs(persist_interval)
                .with_inline_small_checkpoint_artifacts(true)
                .with_standing_runtime_owner_ttl_ms(200);
        let router = app(state.clone());
        (state, router, store, meta, counts)
    }

    async fn register_relation_and_views(router: &axum::Router, views: &[(&str, &str, &str)]) {
        let (st, body) = call_json(
            router,
            Method::POST,
            "/v1/relations",
            json!({
                "catalog": {
                    "relation_schema": {
                        "relation_id": "metrics",
                        "relation_name": "metrics",
                        "relation_version": "v1",
                        "columns": [
                            {"column_id": "device_id", "name": "device_id", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 0},
                            {"column_id": "ts", "name": "ts", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 1},
                            {"column_id": "power", "name": "power", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 2}
                        ],
                        "primary_key_column_ids": ["device_id", "ts"],
                        "allowed_operations": ["insert"],
                        "event_time_column_id": "ts"
                    },
                    "adapter_id": "incremental-adapter-generic-v1"
                }
            }),
        )
        .await;
        assert!(st == StatusCode::OK || st == StatusCode::CREATED, "{body}");
        for (vid, inp, sql) in views {
            let (st, body) = call_json(
                router,
                Method::POST,
                "/v1/views",
                json!({
                    "view_id": vid,
                    "input_relation_id": inp,
                    "input_relation_version": "v1",
                    "sql": sql,
                    "response_formats": ["json"]
                }),
            )
            .await;
            assert!(
                st == StatusCode::OK || st == StatusCode::CREATED,
                "{vid}: {body}"
            );
        }
    }

    async fn ingest_tick(router: &axum::Router, start_offset: usize, rows: Vec<Value>, wm: i64) {
        let (st, body) = call_json(
            router,
            Method::POST,
            "/v1/relations/metrics/ingest",
            json!({
                "relation_id": "metrics",
                "relation_version": "v1",
                "stream_id": "metrics-s0",
                "partition_id": 0,
                "start_offset_inclusive": start_offset,
                "event_time_watermark": {
                    "event_time_column_id": "ts",
                    "max_observed_event_time_ns": wm,
                    "watermark_ns": wm
                },
                "rows": rows
            }),
        )
        .await;
        assert!(st == StatusCode::OK || st == StatusCode::CREATED, "{body}");
    }

    async fn query_rows(router: &axum::Router, view_id: &str) -> Vec<Value> {
        for _ in 0..16 {
            let (st, body) = call_json(
                router,
                Method::POST,
                &format!("/v1/views/{view_id}/query"),
                json!({"response_format": "json", "max_rows": 1000}),
            )
            .await;
            if st == StatusCode::OK {
                return body["rows"].as_array().cloned().unwrap_or_default();
            }
            if st == StatusCode::ACCEPTED {
                let (sb, bb) = call_json(
                    router,
                    Method::POST,
                    &format!("/v1/views/{view_id}/backfill"),
                    json!({"budget": {"batch_limit": 32, "max_rows": 100_000, "max_bytes": 67_108_864, "max_duration_ms": 60_000}}),
                )
                .await;
                assert!(
                    sb == StatusCode::OK || sb == StatusCode::CREATED || sb == StatusCode::ACCEPTED,
                    "{bb}"
                );
                continue;
            }
            panic!("query {view_id}: {st} {body}");
        }
        panic!("query {view_id} did not complete");
    }

    fn view_puts_since(counts: &ObjectStoreAccessCounts, prev_len: usize) -> usize {
        counts.put_paths()[prev_len..]
            .iter()
            .filter(|(p, _)| p.contains("standing-runtime-"))
            .count()
    }

    #[tokio::test]
    async fn decoupled_checkpoint_buffers_intermediate_ticks_with_zero_view_s3_puts_and_flushes_at_interval(
    ) {
        let (state, router, _store, _meta, counts) = setup_app(4, "decoupled-interval").await;
        register_relation_and_views(
            &router,
            &[(
                "agg_view",
                "metrics",
                "SELECT device_id, SUM(power) AS total_p FROM metrics GROUP BY device_id",
            )],
        )
        .await;

        // Tick 1: durable base checkpoint (epoch 1).
        ingest_tick(
            &router,
            0,
            vec![json!({"device_id": "d1", "ts": 100, "power": 10})],
            100,
        )
        .await;
        let rows1 = query_rows(&router, "agg_view").await;
        assert_eq!(rows1.len(), 1);
        assert_eq!(rows1[0]["total_p"], 10);
        assert!(state.buffered_resident_views.get("agg_view").is_none());

        // Ticks 2 & 3: buffered in memory — 0 view S3 PUTs!
        let p_before_t2 = counts.put_paths().len();
        ingest_tick(
            &router,
            1,
            vec![json!({"device_id": "d1", "ts": 200, "power": 25})],
            200,
        )
        .await;
        let rows2 = query_rows(&router, "agg_view").await;
        assert_eq!(rows2[0]["total_p"], 35);
        assert_eq!(
            view_puts_since(&counts, p_before_t2),
            0,
            "tick 2 must perform 0 view S3 PUTs"
        );
        assert!(state.buffered_resident_views.get("agg_view").is_some());

        let p_before_t3 = counts.put_paths().len();
        ingest_tick(
            &router,
            2,
            vec![json!({"device_id": "d1", "ts": 300, "power": 15})],
            300,
        )
        .await;
        let rows3 = query_rows(&router, "agg_view").await;
        assert_eq!(rows3[0]["total_p"], 50);
        assert_eq!(
            view_puts_since(&counts, p_before_t3),
            0,
            "tick 3 must perform 0 view S3 PUTs"
        );

        // Explicit flush persists durably with 0 remaining buffered entries.
        let flushed = flush_view_checkpoint(&state, "agg_view").await.unwrap();
        assert!(flushed.is_some());
        assert!(state.buffered_resident_views.get("agg_view").is_none());

        // Verify next 4 ticks flush automatically at interval=4.
        let mut off = 3;
        for i in 1..=3 {
            let before = counts.put_paths().len();
            ingest_tick(
                &router,
                off,
                vec![json!({"device_id": "d1", "ts": 300 + i * 100, "power": 10})],
                300 + i * 100,
            )
            .await;
            off += 1;
            let r = query_rows(&router, "agg_view").await;
            assert_eq!(r[0]["total_p"], 50 + i * 10);
            assert_eq!(view_puts_since(&counts, before), 0);
        }
        let before_flush_tick = counts.put_paths().len();
        ingest_tick(
            &router,
            off,
            vec![json!({"device_id": "d1", "ts": 700, "power": 10})],
            700,
        )
        .await;
        let r_final = query_rows(&router, "agg_view").await;
        assert_eq!(r_final[0]["total_p"], 90);
        assert!(
            view_puts_since(&counts, before_flush_tick) > 0,
            "interval tick must flush durably"
        );
        assert!(state.buffered_resident_views.get("agg_view").is_none());
    }

    #[tokio::test]
    async fn decoupled_checkpoint_crash_recovery_replays_durable_ingest_log_to_exact_state() {
        let (state, router, store, meta, counts) = setup_app(30, "decoupled-crash").await;
        register_relation_and_views(
            &router,
            &[(
                "agg_crash",
                "metrics",
                "SELECT device_id, SUM(power) AS total_p FROM metrics GROUP BY device_id",
            )],
        )
        .await;

        ingest_tick(
            &router,
            0,
            vec![json!({"device_id": "d1", "ts": 100, "power": 10})],
            100,
        )
        .await;
        assert_eq!(query_rows(&router, "agg_crash").await[0]["total_p"], 10);

        let before = counts.put_paths().len();
        ingest_tick(
            &router,
            1,
            vec![json!({"device_id": "d1", "ts": 200, "power": 20})],
            200,
        )
        .await;
        ingest_tick(
            &router,
            2,
            vec![json!({"device_id": "d1", "ts": 300, "power": 30})],
            300,
        )
        .await;
        let live_rows = query_rows(&router, "agg_crash").await;
        assert_eq!(live_rows[0]["total_p"], 60);
        assert_eq!(view_puts_since(&counts, before), 0);
        assert!(state.buffered_resident_views.get("agg_crash").is_some());

        // Simulate hard crash & restart on the same ObjectStore + MetaStore.
        state.clear_standing_runtimes().unwrap();
        drop(router);
        drop(state);
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let fresh_state = test_authoritative_api_state_with_store(store, "decoupled-crash", meta)
            .await
            .with_checkpoint_full_interval(30)
            .with_checkpoint_persist_interval_epochs(30)
            .with_inline_small_checkpoint_artifacts(true)
            .with_standing_runtime_owner_ttl_ms(200);
        let fresh_router = app(fresh_state);
        let recovered = query_rows(&fresh_router, "agg_crash").await;
        assert_eq!(
            recovered, live_rows,
            "recovered output must match pre-crash buffered state"
        );
    }

    #[tokio::test]
    async fn decoupled_checkpoint_chained_views_buffer_and_recover_end_to_end() {
        let (state, router, store, meta, counts) = setup_app(30, "decoupled-chain").await;
        register_relation_and_views(
            &router,
            &[
                (
                    "c_clean",
                    "metrics",
                    "SELECT device_id, ts, power FROM metrics WHERE power >= 0",
                ),
                (
                    "c_sum",
                    "c_clean",
                    "SELECT device_id, SUM(power) AS total_p FROM c_clean GROUP BY device_id",
                ),
            ],
        )
        .await;

        ingest_tick(
            &router,
            0,
            vec![json!({"device_id": "d1", "ts": 100, "power": 12})],
            100,
        )
        .await;
        assert_eq!(query_rows(&router, "c_clean").await.len(), 1);
        assert_eq!(query_rows(&router, "c_sum").await[0]["total_p"], 12);

        let before = counts.put_paths().len();
        ingest_tick(
            &router,
            1,
            vec![json!({"device_id": "d1", "ts": 200, "power": 18})],
            200,
        )
        .await;
        assert_eq!(query_rows(&router, "c_clean").await.len(), 2);
        let sum_live = query_rows(&router, "c_sum").await;
        assert_eq!(sum_live[0]["total_p"], 30);
        assert_eq!(
            view_puts_since(&counts, before),
            0,
            "chained ticks must perform 0 view S3 PUTs"
        );

        // Crash & recover both stages from epoch 1 checkpoints + durable ingest log.
        state.clear_standing_runtimes().unwrap();
        drop(router);
        drop(state);
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let fresh_state = test_authoritative_api_state_with_store(store, "decoupled-chain", meta)
            .await
            .with_checkpoint_full_interval(30)
            .with_checkpoint_persist_interval_epochs(30)
            .with_inline_small_checkpoint_artifacts(true)
            .with_standing_runtime_owner_ttl_ms(200);
        let fresh_router = app(fresh_state);
        assert_eq!(query_rows(&fresh_router, "c_clean").await.len(), 2);
        assert_eq!(query_rows(&fresh_router, "c_sum").await, sum_live);
    }

    async fn query_page_until_ok(router: &axum::Router, view_id: &str, body: Value) -> Value {
        for _ in 0..16 {
            let (st, resp) = call_json(
                router,
                Method::POST,
                &format!("/v1/views/{view_id}/query"),
                body.clone(),
            )
            .await;
            if st == StatusCode::OK {
                return resp;
            }
            if st == StatusCode::ACCEPTED {
                let (sb, bb) = call_json(
                    router,
                    Method::POST,
                    &format!("/v1/views/{view_id}/backfill"),
                    json!({"budget": {"batch_limit": 32, "max_rows": 100_000, "max_bytes": 67_108_864, "max_duration_ms": 60_000}}),
                )
                .await;
                assert!(
                    sb == StatusCode::OK || sb == StatusCode::CREATED || sb == StatusCode::ACCEPTED,
                    "{bb}"
                );
                continue;
            }
            panic!("query {view_id}: {st} {resp}");
        }
        panic!("query {view_id} did not complete");
    }

    #[tokio::test]
    async fn resident_live_pagination_slices_max_rows_and_isolates_pinned_snapshot_across_ticks() {
        let (state, router, _store, _meta, counts) = setup_app(30, "res-page-iso").await;
        register_relation_and_views(
            &router,
            &[(
                "clean_paged",
                "metrics",
                "SELECT device_id, ts, power FROM metrics WHERE power >= 0",
            )],
        )
        .await;

        // Tick 1: durable base checkpoint (epoch 1, 2 rows).
        ingest_tick(
            &router,
            0,
            vec![
                json!({"device_id": "d1", "ts": 100, "power": 1}),
                json!({"device_id": "d2", "ts": 101, "power": 2}),
            ],
            101,
        )
        .await;
        assert_eq!(query_rows(&router, "clean_paged").await.len(), 2);

        // Tick 2: buffered in memory (epoch 2, 5 total rows).
        let before_t2 = counts.put_paths().len();
        ingest_tick(
            &router,
            2,
            vec![
                json!({"device_id": "d3", "ts": 200, "power": 3}),
                json!({"device_id": "d4", "ts": 201, "power": 4}),
                json!({"device_id": "d5", "ts": 202, "power": 5}),
            ],
            202,
        )
        .await;
        let page1 = query_page_until_ok(&router, "clean_paged", json!({"max_rows": 2})).await;
        assert_eq!(page1["logical_epoch"], 2);
        let p1_rows = page1["rows"].as_array().unwrap();
        assert_eq!(p1_rows.len(), 2);
        let token1 = page1["next_page_token"]
            .as_str()
            .expect("expected resident continuation token");
        assert!(
            token1.starts_with("resident-page-v1:"),
            "unexpected token: {token1}"
        );
        assert_eq!(
            view_puts_since(&counts, before_t2),
            0,
            "buffered tick + first resident page must perform 0 view S3 PUTs"
        );
        assert!(state.buffered_resident_views.get("clean_paged").is_some());

        // Advance view to buffered epoch 3 (8 total rows) between Page 1 and Page 2.
        let before_t3 = counts.put_paths().len();
        ingest_tick(
            &router,
            5,
            vec![
                json!({"device_id": "d6", "ts": 300, "power": 6}),
                json!({"device_id": "d7", "ts": 301, "power": 7}),
                json!({"device_id": "d8", "ts": 302, "power": 8}),
            ],
            302,
        )
        .await;
        // Materialize epoch 3 via a fresh query so the live runtime has all 8 rows.
        let full_e3 = query_page_until_ok(&router, "clean_paged", json!({"max_rows": 20})).await;
        assert_eq!(full_e3["logical_epoch"], 3);
        assert_eq!(full_e3["rows"].as_array().unwrap().len(), 8);
        assert!(full_e3.get("next_page_token").is_none() || full_e3["next_page_token"].is_null());
        assert_eq!(view_puts_since(&counts, before_t3), 0);

        // Continue paging using Page 1's token — must remain pinned to epoch 2 (5 rows total).
        let (st2, page2) = call_json(
            &router,
            Method::POST,
            "/v1/views/clean_paged/query",
            json!({"page_token": token1, "max_rows": 2}),
        )
        .await;
        assert_eq!(st2, StatusCode::OK, "{page2}");
        assert_eq!(page2["logical_epoch"], 2);
        let p2_rows = page2["rows"].as_array().unwrap();
        assert_eq!(p2_rows.len(), 2);
        let token2 = page2["next_page_token"].as_str().unwrap();
        assert!(token2.starts_with("resident-page-v1:"));

        let (st3, page3) = call_json(
            &router,
            Method::POST,
            "/v1/views/clean_paged/query",
            json!({"page_token": token2, "max_rows": 2}),
        )
        .await;
        assert_eq!(st3, StatusCode::OK, "{page3}");
        assert_eq!(page3["logical_epoch"], 2);
        let p3_rows = page3["rows"].as_array().unwrap();
        assert_eq!(p3_rows.len(), 1);
        assert!(page3.get("next_page_token").is_none() || page3["next_page_token"].is_null());

        let mut seen_devices: BTreeSet<String> = BTreeSet::new();
        for row in p1_rows.iter().chain(p2_rows).chain(p3_rows) {
            seen_devices.insert(row["device_id"].as_str().unwrap().to_string());
        }
        assert_eq!(
            seen_devices,
            ["d1", "d2", "d3", "d4", "d5"]
                .into_iter()
                .map(str::to_string)
                .collect::<BTreeSet<_>>()
        );
    }

    #[tokio::test]
    async fn resident_live_pagination_enforces_limits_and_rejects_tampered_mismatched_or_evicted_tokens(
    ) {
        let (state, router, _store, _meta, _counts) = setup_app(30, "res-page-sec").await;
        let (st_pol, body_pol) = call_json(
            &router,
            Method::POST,
            "/v1/query-policies",
            json!({
                "query_policy_id": "res-cap-3",
                "policy": {
                    "max_sql_bytes": 16384,
                    "planning_timeout_ms": 5000,
                    "execution_timeout_ms": 5000,
                    "max_output_rows": 3,
                    "max_output_bytes": 1048576,
                    "max_scan_files": 16,
                    "max_scan_bytes": 1048576,
                    "max_object_requests": 64,
                    "max_concurrent_queries": 4,
                    "memory_limit_bytes": 16777216,
                    "spill_limit_bytes": 16777216
                }
            }),
        )
        .await;
        assert_eq!(st_pol, StatusCode::CREATED, "{body_pol}");

        let (st_rel, body_rel) = call_json(
            &router,
            Method::POST,
            "/v1/relations",
            json!({
                "catalog": {
                    "relation_schema": {
                        "relation_id": "metrics",
                        "relation_name": "metrics",
                        "relation_version": "v1",
                        "columns": [
                            {"column_id": "device_id", "name": "device_id", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 0},
                            {"column_id": "ts", "name": "ts", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 1},
                            {"column_id": "power", "name": "power", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 2}
                        ],
                        "primary_key_column_ids": ["device_id", "ts"],
                        "allowed_operations": ["insert"],
                        "event_time_column_id": "ts"
                    },
                    "adapter_id": "incremental-adapter-generic-v1"
                }
            }),
        )
        .await;
        assert_eq!(st_rel, StatusCode::CREATED, "{body_rel}");

        let (st_v, body_v) = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id": "clean_cap",
                "input_relation_id": "metrics",
                "input_relation_version": "v1",
                "sql": "SELECT device_id, ts, power FROM metrics WHERE power >= 0",
                "query_policy_id": "res-cap-3",
                "response_formats": ["json"]
            }),
        )
        .await;
        assert!(
            st_v == StatusCode::OK || st_v == StatusCode::CREATED,
            "{body_v}"
        );

        // Tick 1: durable base checkpoint (epoch 1, 1 row).
        ingest_tick(
            &router,
            0,
            vec![json!({"device_id": "d1", "ts": 100, "power": 1})],
            100,
        )
        .await;
        assert_eq!(
            query_page_until_ok(&router, "clean_cap", json!({})).await["rows"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        // Tick 2: buffered epoch 2 (5 total rows > policy max_output_rows=3).
        ingest_tick(
            &router,
            1,
            vec![
                json!({"device_id": "d2", "ts": 200, "power": 2}),
                json!({"device_id": "d3", "ts": 201, "power": 3}),
                json!({"device_id": "d4", "ts": 202, "power": 4}),
                json!({"device_id": "d5", "ts": 203, "power": 5}),
            ],
            203,
        )
        .await;

        // max_rows: 0 must fail closed with HTTP 400.
        let (st_zero, _) = call_json(
            &router,
            Method::POST,
            "/v1/views/clean_cap/query",
            json!({"max_rows": 0}),
        )
        .await;
        assert_eq!(st_zero, StatusCode::BAD_REQUEST);

        // No explicit max_rows: capped automatically to policy max_output_rows=3 (NOT HTTP 400).
        let page1 = query_page_until_ok(&router, "clean_cap", json!({})).await;
        assert_eq!(page1["logical_epoch"], 2);
        assert_eq!(page1["rows"].as_array().unwrap().len(), 3);
        let token = page1["next_page_token"]
            .as_str()
            .expect("expected resident token")
            .to_string();
        assert!(token.starts_with("resident-page-v1:"));

        // Tampered token -> HTTP 400.
        let tampered = format!("{token}x");
        let (st_tamp, _) = call_json(
            &router,
            Method::POST,
            "/v1/views/clean_cap/query",
            json!({"page_token": tampered}),
        )
        .await;
        assert_eq!(st_tamp, StatusCode::BAD_REQUEST);

        // Mismatched SQL -> HTTP 400.
        let (st_sql, _) = call_json(
            &router,
            Method::POST,
            "/v1/views/clean_cap/query",
            json!({"page_token": token, "sql": "SELECT device_id FROM clean_cap"}),
        )
        .await;
        assert_eq!(st_sql, StatusCode::BAD_REQUEST);

        // Mismatched epoch -> HTTP 400.
        let (st_ep, _) = call_json(
            &router,
            Method::POST,
            "/v1/views/clean_cap/query",
            json!({"page_token": token, "epoch": 1}),
        )
        .await;
        assert_eq!(st_ep, StatusCode::BAD_REQUEST);

        // Valid continuation returns remaining 2 rows.
        let (st_p2, page2) = call_json(
            &router,
            Method::POST,
            "/v1/views/clean_cap/query",
            json!({"page_token": token}),
        )
        .await;
        assert_eq!(st_p2, StatusCode::OK, "{page2}");
        assert_eq!(page2["logical_epoch"], 2);
        assert_eq!(page2["rows"].as_array().unwrap().len(), 2);
        assert!(page2.get("next_page_token").is_none() || page2["next_page_token"].is_null());

        // Simulated restart evicts pinned snapshots -> reusing token fails closed with HTTP 400.
        state.clear_standing_runtimes().unwrap();
        let (st_evicted, _) = call_json(
            &router,
            Method::POST,
            "/v1/views/clean_cap/query",
            json!({"page_token": token}),
        )
        .await;
        assert_eq!(st_evicted, StatusCode::BAD_REQUEST);
    }

    async fn spawn_ha_api_server(
        store: Arc<dyn ObjectStore>,
        meta: Arc<dyn MetaStore>,
        owner_id: &str,
        signing_key: [u8; 32],
    ) -> (ApiState, String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = format!("http://{addr}");
        let state = test_authoritative_api_state_with_store(store, owner_id, meta)
            .await
            .with_api_bearer_token("ha-test-bearer-token-0123456789abcdef")
            .unwrap()
            .with_owner_endpoint(endpoint.clone())
            .unwrap()
            .with_continuation_signing_key(signing_key)
            .with_checkpoint_full_interval(30)
            .with_checkpoint_persist_interval_epochs(30)
            .with_inline_small_checkpoint_artifacts(true)
            .with_standing_runtime_owner_ttl_ms(2_000);
        let router = app(state.clone());
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        (state, endpoint, handle)
    }

    async fn http_post_json(
        client: &reqwest::Client,
        base: &str,
        path: &str,
        body: Value,
    ) -> (StatusCode, Value) {
        let resp = client
            .post(format!("{base}{path}"))
            .bearer_auth("ha-test-bearer-token-0123456789abcdef")
            .header(header::ACCEPT, "application/json")
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = StatusCode::from_u16(resp.status().as_u16()).unwrap();
        let json: Value = resp.json().await.unwrap();
        (status, json)
    }

    async fn http_query_until_ok(
        client: &reqwest::Client,
        base: &str,
        view_id: &str,
        body: Value,
    ) -> Value {
        for _ in 0..20 {
            let (st, resp) = http_post_json(
                client,
                base,
                &format!("/v1/views/{view_id}/query"),
                body.clone(),
            )
            .await;
            if st == StatusCode::OK {
                return resp;
            }
            if st == StatusCode::ACCEPTED {
                let (sb, bb) = http_post_json(
                    client,
                    base,
                    &format!("/v1/views/{view_id}/backfill"),
                    json!({"budget": {"batch_limit": 32, "max_rows": 100_000, "max_bytes": 67_108_864, "max_duration_ms": 60_000}}),
                )
                .await;
                assert!(
                    sb == StatusCode::OK || sb == StatusCode::CREATED || sb == StatusCode::ACCEPTED,
                    "{bb}"
                );
                continue;
            }
            panic!("query {base}/v1/views/{view_id}/query: {st} {resp}");
        }
        panic!("query {base}/v1/views/{view_id}/query did not complete");
    }

    #[tokio::test]
    async fn ha_two_api_unflushed_buffered_cross_instance_query_succeeds_with_zero_409_and_zero_view_puts(
    ) {
        let counts = ObjectStoreAccessCounts::default();
        let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
            Arc::new(InMemory::new()),
            counts.clone(),
        ));
        let meta: Arc<dyn MetaStore> =
            Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
        let key = [0x5au8; 32];
        let (state1, ep1, h1) =
            spawn_ha_api_server(Arc::clone(&store), Arc::clone(&meta), "ha-api-1", key).await;
        let (_state2, ep2, h2) =
            spawn_ha_api_server(Arc::clone(&store), Arc::clone(&meta), "ha-api-2", key).await;
        let client = reqwest::Client::new();

        let (st_r, br) = http_post_json(
            &client,
            &ep1,
            "/v1/relations",
            json!({
                "catalog": {
                    "relation_schema": {
                        "relation_id": "metrics",
                        "relation_name": "metrics",
                        "relation_version": "v1",
                        "columns": [
                            {"column_id": "device_id", "name": "device_id", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 0},
                            {"column_id": "ts", "name": "ts", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 1},
                            {"column_id": "power", "name": "power", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 2}
                        ],
                        "primary_key_column_ids": ["device_id", "ts"],
                        "allowed_operations": ["insert"],
                        "event_time_column_id": "ts"
                    },
                    "adapter_id": "incremental-adapter-generic-v1"
                }
            }),
        )
        .await;
        assert_eq!(st_r, StatusCode::CREATED, "{br}");

        let (st_v, bv) = http_post_json(
            &client,
            &ep1,
            "/v1/views",
            json!({
                "view_id": "ha_agg",
                "input_relation_id": "metrics",
                "input_relation_version": "v1",
                "sql": "SELECT device_id, SUM(power) AS total_p FROM metrics GROUP BY device_id",
                "response_formats": ["json"]
            }),
        )
        .await;
        assert!(
            st_v == StatusCode::OK || st_v == StatusCode::CREATED,
            "{bv}"
        );

        // Tick 1: durable base checkpoint (epoch 1) owned by API 1.
        let (si1, bi1) = http_post_json(
            &client,
            &ep1,
            "/v1/relations/metrics/ingest",
            json!({
                "relation_id": "metrics",
                "relation_version": "v1",
                "stream_id": "metrics-s0",
                "partition_id": 0,
                "start_offset_inclusive": 0,
                "event_time_watermark": {"event_time_column_id": "ts", "max_observed_event_time_ns": 100, "watermark_ns": 100},
                "rows": [{"device_id": "d1", "ts": 100, "power": 10}]
            }),
        )
        .await;
        assert!(si1 == StatusCode::OK || si1 == StatusCode::CREATED, "{bi1}");
        assert_eq!(
            http_query_until_ok(&client, &ep1, "ha_agg", json!({})).await["rows"][0]["total_p"],
            10
        );

        // Tick 2: unflushed resident buffer on API 1 (epoch 2).
        let puts_before = counts.put_paths().len();
        let (si2, bi2) = http_post_json(
            &client,
            &ep1,
            "/v1/relations/metrics/ingest",
            json!({
                "relation_id": "metrics",
                "relation_version": "v1",
                "stream_id": "metrics-s0",
                "partition_id": 0,
                "start_offset_inclusive": 1,
                "event_time_watermark": {"event_time_column_id": "ts", "max_observed_event_time_ns": 200, "watermark_ns": 200},
                "rows": [{"device_id": "d1", "ts": 200, "power": 25}]
            }),
        )
        .await;
        assert!(si2 == StatusCode::OK || si2 == StatusCode::CREATED, "{bi2}");
        assert_eq!(
            http_query_until_ok(&client, &ep1, "ha_agg", json!({})).await["rows"][0]["total_p"],
            35
        );
        assert!(state1.buffered_resident_views.get("ha_agg").is_some());

        // 20 concurrent queries to API 1 and 20 concurrent queries to API 2: 0 HTTP 409, 0 view S3 PUTs!
        let mut futs = Vec::new();
        for i in 0..40 {
            let client = client.clone();
            let ep = if i % 2 == 0 { ep1.clone() } else { ep2.clone() };
            futs.push(tokio::spawn(async move {
                http_post_json(&client, &ep, "/v1/views/ha_agg/query", json!({})).await
            }));
        }
        for fut in futs {
            let (st, body) = fut.await.unwrap();
            assert_eq!(
                st,
                StatusCode::OK,
                "cross-API buffered query failed: {body}"
            );
            assert_eq!(body["logical_epoch"], 2, "{body}");
            assert_eq!(body["rows"][0]["total_p"], 35, "{body}");
        }
        assert_eq!(
            view_puts_since(&counts, puts_before),
            0,
            "unflushed cross-API HA queries must perform 0 view S3 PUTs"
        );
        h1.abort();
        h2.abort();
    }

    #[tokio::test]
    async fn ha_two_api_pagination_works_across_instances_and_restarts() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta: Arc<dyn MetaStore> =
            Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
        let key = [0x7bu8; 32];
        let (state1, ep1, h1) =
            spawn_ha_api_server(Arc::clone(&store), Arc::clone(&meta), "ha-pg-1", key).await;
        let (_state2, ep2, h2) =
            spawn_ha_api_server(Arc::clone(&store), Arc::clone(&meta), "ha-pg-2", key).await;
        let client = reqwest::Client::new();

        let (st_r, br) = http_post_json(
            &client,
            &ep1,
            "/v1/relations",
            json!({
                "catalog": {
                    "relation_schema": {
                        "relation_id": "metrics",
                        "relation_name": "metrics",
                        "relation_version": "v1",
                        "columns": [
                            {"column_id": "device_id", "name": "device_id", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 0},
                            {"column_id": "ts", "name": "ts", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 1},
                            {"column_id": "power", "name": "power", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 2}
                        ],
                        "primary_key_column_ids": ["device_id", "ts"],
                        "allowed_operations": ["insert"],
                        "event_time_column_id": "ts"
                    },
                    "adapter_id": "incremental-adapter-generic-v1"
                }
            }),
        )
        .await;
        assert_eq!(st_r, StatusCode::CREATED, "{br}");

        let (st_v, bv) = http_post_json(
            &client,
            &ep1,
            "/v1/views",
            json!({
                "view_id": "ha_paged",
                "input_relation_id": "metrics",
                "input_relation_version": "v1",
                "sql": "SELECT device_id, ts, power FROM metrics WHERE power >= 0",
                "response_formats": ["json"]
            }),
        )
        .await;
        assert!(
            st_v == StatusCode::OK || st_v == StatusCode::CREATED,
            "{bv}"
        );

        // Tick 1 (durable, 2 rows) + Tick 2 (buffered on API 1, 5 total rows).
        http_post_json(
            &client,
            &ep1,
            "/v1/relations/metrics/ingest",
            json!({
                "relation_id": "metrics",
                "relation_version": "v1",
                "stream_id": "metrics-s0",
                "partition_id": 0,
                "start_offset_inclusive": 0,
                "event_time_watermark": {"event_time_column_id": "ts", "max_observed_event_time_ns": 101, "watermark_ns": 101},
                "rows": [
                    {"device_id": "d1", "ts": 100, "power": 1},
                    {"device_id": "d2", "ts": 101, "power": 2}
                ]
            }),
        )
        .await;
        assert_eq!(
            http_query_until_ok(&client, &ep1, "ha_paged", json!({})).await["rows"]
                .as_array()
                .unwrap()
                .len(),
            2
        );

        http_post_json(
            &client,
            &ep1,
            "/v1/relations/metrics/ingest",
            json!({
                "relation_id": "metrics",
                "relation_version": "v1",
                "stream_id": "metrics-s0",
                "partition_id": 0,
                "start_offset_inclusive": 2,
                "event_time_watermark": {"event_time_column_id": "ts", "max_observed_event_time_ns": 202, "watermark_ns": 202},
                "rows": [
                    {"device_id": "d3", "ts": 200, "power": 3},
                    {"device_id": "d4", "ts": 201, "power": 4},
                    {"device_id": "d5", "ts": 202, "power": 5}
                ]
            }),
        )
        .await;

        // Part A: resident-page-v1 minted on API 1, continued on API 2, finished on API 1.
        let p1 = http_query_until_ok(&client, &ep1, "ha_paged", json!({"max_rows": 2})).await;
        assert_eq!(p1["logical_epoch"], 2);
        let tok1 = p1["next_page_token"].as_str().unwrap();
        assert!(tok1.starts_with("resident-page-v1:"));

        let (st2, p2) = http_post_json(
            &client,
            &ep2,
            "/v1/views/ha_paged/query",
            json!({"page_token": tok1, "max_rows": 2}),
        )
        .await;
        assert_eq!(
            st2,
            StatusCode::OK,
            "API 2 failed resident continuation: {p2}"
        );
        assert_eq!(p2["logical_epoch"], 2);
        assert_eq!(p2["rows"].as_array().unwrap().len(), 2);
        let tok2 = p2["next_page_token"].as_str().unwrap();

        let (st3, p3) = http_post_json(
            &client,
            &ep1,
            "/v1/views/ha_paged/query",
            json!({"page_token": tok2, "max_rows": 2}),
        )
        .await;
        assert_eq!(st3, StatusCode::OK, "{p3}");
        assert_eq!(p3["logical_epoch"], 2);
        assert_eq!(p3["rows"].as_array().unwrap().len(), 1);
        assert!(p3.get("next_page_token").is_none() || p3["next_page_token"].is_null());

        // Part B: durable demand-page-v1 survives cross-instance routing AND API 1 restart.
        let flushed = flush_view_checkpoint(&state1, "ha_paged").await.unwrap();
        assert_eq!(flushed, Some(2));
        let dp1 = http_query_until_ok(&client, &ep1, "ha_paged", json!({"max_rows": 2})).await;
        assert_eq!(dp1["logical_epoch"], 2);
        let dtok1 = dp1["next_page_token"].as_str().unwrap();
        assert!(dtok1.starts_with("demand-page-v1:"));

        let (dst2, dp2) = http_post_json(
            &client,
            &ep2,
            "/v1/views/ha_paged/query",
            json!({"page_token": dtok1, "max_rows": 2}),
        )
        .await;
        assert_eq!(
            dst2,
            StatusCode::OK,
            "API 2 failed durable continuation: {dp2}"
        );
        assert_eq!(dp2["logical_epoch"], 2);
        assert_eq!(dp2["rows"].as_array().unwrap().len(), 2);
        let dtok2 = dp2["next_page_token"].as_str().unwrap();

        // Restart API 1 with the SAME shared continuation signing key.
        h1.abort();
        drop(state1);
        let (_state1_restarted, ep1_restarted, h1r) =
            spawn_ha_api_server(Arc::clone(&store), Arc::clone(&meta), "ha-pg-1", key).await;
        let (dst3, dp3) = http_post_json(
            &client,
            &ep1_restarted,
            "/v1/views/ha_paged/query",
            json!({"page_token": dtok2, "max_rows": 2}),
        )
        .await;
        assert_eq!(
            dst3,
            StatusCode::OK,
            "restarted API 1 failed durable continuation: {dp3}"
        );
        assert_eq!(dp3["logical_epoch"], 2);
        assert_eq!(dp3["rows"].as_array().unwrap().len(), 1);
        assert!(dp3.get("next_page_token").is_none() || dp3["next_page_token"].is_null());

        h1r.abort();
        h2.abort();
    }
}
