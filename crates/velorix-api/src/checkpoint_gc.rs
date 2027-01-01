//! Opt-in, fail-closed garbage collection for superseded standing-runtime S3 epochs.
//!
//! Only deletes immutable objects strictly older than the pinned floor across:
//! 1. The target view's authoritative Meta pointer and `retain_epochs` window (`>= 2`).
//! 2. Any active delta-checkpoint base snapshot (`base_checkpoint_key`, `base_state_payload_key`).
//! 3. All CoW-reused output pages referenced by any pinned manifest.
//! 4. Every downstream consumer view's committed `causal_cut` cursor and active bootstrap target.
//!
//! If any required authority pointer, lineage header, manifest, or downstream cursor
//! cannot be verified, GC fails closed and deletes zero objects for that view.

use super::*;
use std::collections::BTreeSet;

pub(super) const MIN_CHECKPOINT_GC_RETAIN_EPOCHS: u64 = 2;

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CheckpointGcRequest {
    #[serde(default)]
    pub(super) view_id: Option<String>,
    #[serde(default)]
    pub(super) retain_epochs: Option<u64>,
    #[serde(default)]
    pub(super) dry_run: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct ViewCheckpointGcReport {
    pub(super) view_id: String,
    pub(super) head_epoch: Option<u64>,
    pub(super) pinned_floor_epoch: Option<u64>,
    pub(super) pinned_keys_count: usize,
    pub(super) reclaimable_objects: usize,
    pub(super) reclaimable_bytes: u64,
    pub(super) deleted_objects: usize,
    pub(super) deleted_bytes: u64,
    pub(super) skipped_reason: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct CheckpointGcReport {
    pub(super) dry_run: bool,
    pub(super) retain_epochs: u64,
    pub(super) views: Vec<ViewCheckpointGcReport>,
    pub(super) total_reclaimable_objects: usize,
    pub(super) total_reclaimable_bytes: u64,
    pub(super) total_deleted_objects: usize,
    pub(super) total_deleted_bytes: u64,
}

impl ViewCheckpointGcReport {
    fn skipped(view_id: String, head_epoch: Option<u64>, reason: &str) -> Self {
        Self {
            view_id,
            head_epoch,
            pinned_floor_epoch: None,
            pinned_keys_count: 0,
            reclaimable_objects: 0,
            reclaimable_bytes: 0,
            deleted_objects: 0,
            deleted_bytes: 0,
            skipped_reason: Some(reason.to_owned()),
        }
    }
}

pub(super) async fn run_admin_checkpoint_gc(
    State(state): State<ApiState>,
    Json(request): Json<CheckpointGcRequest>,
) -> Result<Json<CheckpointGcReport>, ApiError> {
    let Some(retain_epochs) = request.retain_epochs.or(state.checkpoint_gc_retain_epochs) else {
        return Err(ApiError::bad_request(
            "checkpoint GC is disabled; specify retain_epochs >= 2 or set VELORIX_CHECKPOINT_GC_RETAIN_EPOCHS",
        ));
    };
    if retain_epochs < MIN_CHECKPOINT_GC_RETAIN_EPOCHS {
        return Err(ApiError::bad_request(
            "retain_epochs must be >= 2 so the active head and predecessor remain pinned",
        ));
    }
    if state.meta_store.is_none() {
        return Err(ApiError::bad_request(
            "checkpoint GC requires an authoritative meta_store",
        ));
    }
    let snapshot = view_dependencies::read_active_view_registry_snapshot(&state).await?;
    let target_views: Vec<String> = match request.view_id {
        Some(view_id) => {
            if !snapshot
                .records
                .iter()
                .any(|entry| entry.record.view_id == view_id)
            {
                return Err(ApiError {
                    status: StatusCode::NOT_FOUND,
                    message: format!("view `{view_id}` not found"),
                    details: None,
                    retryable_materialization: false,
                });
            }
            vec![view_id]
        }
        None => {
            let mut ids: Vec<String> = snapshot
                .records
                .iter()
                .map(|entry| entry.record.view_id.clone())
                .collect();
            ids.sort();
            ids
        }
    };
    let mut views = Vec::with_capacity(target_views.len());
    let mut total_reclaimable_objects = 0usize;
    let mut total_reclaimable_bytes = 0u64;
    let mut total_deleted_objects = 0usize;
    let mut total_deleted_bytes = 0u64;
    for view_id in target_views {
        let report = run_checkpoint_gc_for_view_with_snapshot(
            &state,
            &snapshot,
            &view_id,
            retain_epochs,
            request.dry_run,
        )
        .await?;
        total_reclaimable_objects =
            total_reclaimable_objects.saturating_add(report.reclaimable_objects);
        total_reclaimable_bytes = total_reclaimable_bytes.saturating_add(report.reclaimable_bytes);
        total_deleted_objects = total_deleted_objects.saturating_add(report.deleted_objects);
        total_deleted_bytes = total_deleted_bytes.saturating_add(report.deleted_bytes);
        views.push(report);
    }
    Ok(Json(CheckpointGcReport {
        dry_run: request.dry_run,
        retain_epochs,
        views,
        total_reclaimable_objects,
        total_reclaimable_bytes,
        total_deleted_objects,
        total_deleted_bytes,
    }))
}

pub(super) async fn run_checkpoint_gc_for_view(
    state: &ApiState,
    view_id: &str,
    retain_epochs: u64,
    dry_run: bool,
) -> Result<ViewCheckpointGcReport, ApiError> {
    if retain_epochs < MIN_CHECKPOINT_GC_RETAIN_EPOCHS {
        return Err(ApiError::bad_request(
            "retain_epochs must be >= 2 so the active head and predecessor remain pinned",
        ));
    }
    let snapshot = view_dependencies::read_active_view_registry_snapshot(state).await?;
    run_checkpoint_gc_for_view_with_snapshot(state, &snapshot, view_id, retain_epochs, dry_run)
        .await
}

pub(super) fn maybe_spawn_background_checkpoint_gc_after_compaction(
    state: &ApiState,
    view_id: &str,
    is_full_checkpoint: bool,
) {
    if !is_full_checkpoint {
        return;
    }
    let Some(retain_epochs) = state.checkpoint_gc_retain_epochs else {
        return;
    };
    if retain_epochs < MIN_CHECKPOINT_GC_RETAIN_EPOCHS || state.meta_store.is_none() {
        return;
    }
    let inserted = state
        .background_gcs
        .lock()
        .is_ok_and(|mut active| active.insert(view_id.to_owned()));
    if !inserted {
        return;
    }
    let state_clone = state.clone();
    let view_id_owned = view_id.to_owned();
    tokio::spawn(async move {
        let _ =
            run_checkpoint_gc_for_view(&state_clone, &view_id_owned, retain_epochs, false).await;
        if let Ok(mut active) = state_clone.background_gcs.lock() {
            active.remove(&view_id_owned);
        }
    });
}

fn parse_epoch_from_listed_key(path: &str, prefix_kind: PrefixKind) -> Option<u64> {
    match prefix_kind {
        PrefixKind::Checkpoints => ObjectKey::parse_standing_runtime_checkpoint(path)
            .ok()
            .map(|(_, parts)| parts.logical_epoch),
        PrefixKind::StatePayloads => ObjectKey::parse_standing_runtime_state_payload(path)
            .ok()
            .map(|(_, parts)| parts.logical_epoch)
            .or_else(|| parse_fragment_epoch(path)),
        PrefixKind::OutputManifests => ObjectKey::parse_standing_runtime_output_manifest(path)
            .ok()
            .map(|(_, parts)| parts.logical_epoch),
        PrefixKind::OutputPages => ObjectKey::parse_standing_runtime_output_page(path)
            .ok()
            .map(|(_, parts)| parts.logical_epoch),
        PrefixKind::OutputDeltas => ObjectKey::parse_standing_runtime_output_delta(path)
            .ok()
            .map(|(_, parts)| parts.logical_epoch),
    }
}

fn parse_fragment_epoch(path: &str) -> Option<u64> {
    let (_, name) = path.rsplit_once('/')?;
    if !name.contains(".fragment-") {
        return None;
    }
    let (_, after_epochs) = path.split_once("/epochs/")?;
    let epoch_segment = after_epochs.split('/').next()?;
    if epoch_segment.len() != 20 || !epoch_segment.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    epoch_segment.parse::<u64>().ok()
}

#[derive(Clone, Copy)]
enum PrefixKind {
    Checkpoints,
    StatePayloads,
    OutputManifests,
    OutputPages,
    OutputDeltas,
}

async fn run_checkpoint_gc_for_view_with_snapshot(
    state: &ApiState,
    snapshot: &ActiveViewRegistrySnapshotV1,
    view_id: &str,
    retain_epochs: u64,
    dry_run: bool,
) -> Result<ViewCheckpointGcReport, ApiError> {
    let Some(meta_store) = state.meta_store.as_ref() else {
        return Err(ApiError::bad_request(
            "checkpoint GC requires an authoritative meta_store",
        ));
    };
    let Some(versioned) = snapshot
        .records
        .iter()
        .find(|entry| entry.record.view_id == view_id)
    else {
        return Ok(ViewCheckpointGcReport::skipped(
            view_id.to_owned(),
            None,
            "view_not_in_registry",
        ));
    };
    let Some(runtime) = versioned.record.runtime.as_ref() else {
        return Ok(ViewCheckpointGcReport::skipped(
            view_id.to_owned(),
            None,
            "view_has_no_runtime_binding",
        ));
    };
    let identity = &runtime.standing_program_identity;
    let tenant_id = &identity.tenant_id;
    let program_id = &identity.program_id;
    let Some(head_ptr) = meta_store
        .read_standing_runtime_checkpoint(tenant_id, program_id, view_id)
        .await
        .map_err(meta_error_to_api)?
    else {
        return Ok(ViewCheckpointGcReport::skipped(
            view_id.to_owned(),
            None,
            "no_published_checkpoint",
        ));
    };

    let mut pinned_keys = BTreeSet::new();
    let mut min_pinned_epoch = head_ptr.logical_epoch.saturating_sub(retain_epochs);

    // 1. Downstream consumer pinning (fail closed on any missing or unreadable consumer state).
    for entry in &snapshot.records {
        let consumer_id = &entry.record.view_id;
        if consumer_id == view_id {
            continue;
        }
        let Some(consumer_runtime) = entry.record.runtime.as_ref() else {
            continue;
        };
        let depends_on_view = consumer_runtime.input_bindings.iter().any(|binding| {
            matches!(
                binding,
                StandingInputBindingV1::PublishedView {
                    producer_tenant_id,
                    producer_program_id,
                    published_relation,
                    ..
                } if published_relation.producer_view_id == view_id
                    && producer_tenant_id == tenant_id
                    && producer_program_id == program_id
            )
        });
        if !depends_on_view {
            continue;
        }
        let consumer_identity = &consumer_runtime.standing_program_identity;
        let Some(consumer_ptr) = meta_store
            .read_standing_runtime_checkpoint(
                &consumer_identity.tenant_id,
                &consumer_identity.program_id,
                consumer_id,
            )
            .await
            .map_err(meta_error_to_api)?
        else {
            return Ok(ViewCheckpointGcReport::skipped(
                view_id.to_owned(),
                Some(head_ptr.logical_epoch),
                "downstream_consumer_unbootstrapped",
            ));
        };
        let Ok(consumer_header) =
            checkpoint_publication::read_standing_runtime_checkpoint_header_from_pointer_shared(
                state,
                &consumer_identity.tenant_id,
                &consumer_identity.program_id,
                consumer_id,
                &consumer_ptr,
            )
            .await
        else {
            return Ok(ViewCheckpointGcReport::skipped(
                view_id.to_owned(),
                Some(head_ptr.logical_epoch),
                "downstream_header_unreadable",
            ));
        };
        let mut consumer_pinned = false;
        if let Some(bootstrap) = consumer_header.published_input_bootstrap.as_ref() {
            if !bootstrap.is_complete() {
                for input in &bootstrap.inputs {
                    if input.captured_cursor.producer_view_id == view_id
                        && input.captured_cursor.producer_tenant_id == *tenant_id
                        && input.captured_cursor.producer_program_id == *program_id
                    {
                        consumer_pinned = true;
                        min_pinned_epoch = min_pinned_epoch.min(input.captured_cursor.output_epoch);
                        if let Some(manifest_key) = input
                            .output_manifest_ref
                            .strip_prefix(STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX)
                        {
                            pinned_keys.insert(manifest_key.to_owned());
                            let Ok(Some((_, manifest))) =
                                checkpoint_publication::maybe_read_standing_runtime_output_manifest_record(
                                    state,
                                    &input.output_manifest_ref,
                                    view_id,
                                )
                                .await
                            else {
                                return Ok(ViewCheckpointGcReport::skipped(
                                    view_id.to_owned(),
                                    Some(head_ptr.logical_epoch),
                                    "pinned_manifest_unreadable",
                                ));
                            };
                            for page in &manifest.pages {
                                pinned_keys.insert(page.page_key.clone());
                            }
                        }
                    }
                }
            }
        }
        if let Some(cut) = consumer_header.checkpoint.causal_cut.as_ref() {
            for cursor in &cut.direct_view_cursors {
                if cursor.producer_view_id == view_id
                    && cursor.producer_tenant_id == *tenant_id
                    && cursor.producer_program_id == *program_id
                {
                    consumer_pinned = true;
                    min_pinned_epoch = min_pinned_epoch.min(cursor.output_epoch);
                }
            }
        }
        if !consumer_pinned {
            return Ok(ViewCheckpointGcReport::skipped(
                view_id.to_owned(),
                Some(head_ptr.logical_epoch),
                "downstream_cursor_missing",
            ));
        }
    }

    // 2. Active lineage, delta-chain base, and CoW page pinning.
    let walk_cap = (MAX_DELTA_CHAIN_REPLAY as u64)
        .saturating_add(retain_epochs)
        .saturating_add(64);
    let mut active_delta_base_epoch = head_ptr.logical_epoch;
    let mut current_ptr = Some(head_ptr.clone());
    let mut visited = 0u64;
    let mut seen_checkpoints = BTreeSet::new();
    while let Some(ptr) = current_ptr {
        if visited >= walk_cap || !seen_checkpoints.insert(ptr.checkpoint_key.clone()) {
            return Ok(ViewCheckpointGcReport::skipped(
                view_id.to_owned(),
                Some(head_ptr.logical_epoch),
                "lineage_walk_incomplete",
            ));
        }
        visited = visited.saturating_add(1);
        let Ok(record) =
            checkpoint_publication::read_standing_runtime_checkpoint_header_from_pointer_shared(
                state, tenant_id, program_id, view_id, &ptr,
            )
            .await
        else {
            return Ok(ViewCheckpointGcReport::skipped(
                view_id.to_owned(),
                Some(head_ptr.logical_epoch),
                "lineage_walk_incomplete",
            ));
        };
        let ep = record.checkpoint.logical_epoch;
        min_pinned_epoch = min_pinned_epoch.min(ep);
        pinned_keys.insert(record.checkpoint_key.clone());
        pinned_keys.insert(record.checkpoint.state_root.object_key.clone());
        if let Some(dc) = record.delta_checkpoint.as_deref() {
            pinned_keys.insert(dc.base_checkpoint_key.clone());
            pinned_keys.insert(dc.base_state_payload_key.clone());
            active_delta_base_epoch = active_delta_base_epoch.min(dc.base_checkpoint_epoch);
            min_pinned_epoch = min_pinned_epoch.min(dc.base_checkpoint_epoch);
        }
        for output_ref in &record.checkpoint.output_manifest_refs {
            if let Some(key) = output_ref.strip_prefix(STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX)
            {
                pinned_keys.insert(key.to_owned());
                let manifest = match record.inline_output_manifest.as_deref() {
                    Some(inline)
                        if ObjectKey::standing_runtime_output_manifest(
                            &inline.tenant_id,
                            &inline.program_id,
                            &inline.view_id,
                            inline.logical_epoch,
                            &inline.output_content_hash,
                        )
                        .ok()
                        .is_some_and(|k| k.as_str() == key) =>
                    {
                        inline.clone()
                    }
                    _ => {
                        let Ok(Some((_, m))) =
                            checkpoint_publication::maybe_read_standing_runtime_output_manifest_record(
                                state, output_ref, view_id,
                            )
                            .await
                        else {
                            return Ok(ViewCheckpointGcReport::skipped(
                                view_id.to_owned(),
                                Some(head_ptr.logical_epoch),
                                "pinned_manifest_unreadable",
                            ));
                        };
                        m
                    }
                };
                for page in &manifest.pages {
                    pinned_keys.insert(page.page_key.clone());
                }
            } else if let Some(key) = output_ref
                .strip_prefix(STANDING_RUNTIME_OUTPUT_DELTA_REF_PREFIX)
                .or_else(|| output_ref.strip_prefix(STANDING_RUNTIME_OUTPUT_COMMIT_REF_PREFIX))
            {
                pinned_keys.insert(key.to_owned());
            }
        }
        let next_ptr = record.previous_checkpoint.clone();
        let should_continue = next_ptr.as_ref().is_some_and(|prev| {
            prev.logical_epoch >= head_ptr.logical_epoch.saturating_sub(retain_epochs)
                || prev.logical_epoch >= min_pinned_epoch
                || prev.logical_epoch >= active_delta_base_epoch
        });
        current_ptr = if should_continue { next_ptr } else { None };
    }

    // 3. List all 5 view-scoped prefixes and reclaim strictly unpinned superseded epochs.
    let prefixes = [
        (
            PrefixKind::Checkpoints,
            format!("v1/standing-runtime-checkpoints/{tenant_id}/{program_id}/{view_id}/epochs/"),
        ),
        (
            PrefixKind::StatePayloads,
            format!(
                "v1/standing-runtime-state-payloads/{tenant_id}/{program_id}/{view_id}/epochs/"
            ),
        ),
        (
            PrefixKind::OutputManifests,
            format!(
                "v1/standing-runtime-output-manifests/{tenant_id}/{program_id}/{view_id}/epochs/"
            ),
        ),
        (
            PrefixKind::OutputPages,
            format!("v1/standing-runtime-output-pages/{tenant_id}/{program_id}/{view_id}/epochs/"),
        ),
        (
            PrefixKind::OutputDeltas,
            format!("v1/standing-runtime-output-deltas/{tenant_id}/{program_id}/{view_id}/epochs/"),
        ),
    ];

    let mut reclaimable_objects = 0usize;
    let mut reclaimable_bytes = 0u64;
    let mut deleted_objects = 0usize;
    let mut deleted_bytes = 0u64;
    let pinned_roots: BTreeSet<String> = pinned_keys
        .iter()
        .filter(|k| k.ends_with(".state-payload.arrow"))
        .cloned()
        .collect();

    for (kind, prefix_str) in prefixes {
        let prefix = ObjectPath::from(prefix_str);
        let mut stream = state.store.list(Some(&prefix));
        while let Some(meta) = stream.try_next().await.map_err(ApiError::internal)? {
            let loc = meta.location.to_string();
            let Some(object_epoch) = parse_epoch_from_listed_key(&loc, kind) else {
                continue;
            };
            if object_epoch >= min_pinned_epoch || pinned_keys.contains(&loc) {
                continue;
            }
            if matches!(kind, PrefixKind::StatePayloads) {
                if let Some((root, _)) = loc.split_once(".fragment-") {
                    if pinned_roots.contains(root) {
                        continue;
                    }
                }
            }
            reclaimable_objects = reclaimable_objects.saturating_add(1);
            reclaimable_bytes = reclaimable_bytes.saturating_add(meta.size);
            if !dry_run {
                match state.store.delete(&meta.location).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                        deleted_objects = deleted_objects.saturating_add(1);
                        deleted_bytes = deleted_bytes.saturating_add(meta.size);
                    }
                    Err(error) => return Err(ApiError::internal(error)),
                }
            }
        }
    }

    Ok(ViewCheckpointGcReport {
        view_id: view_id.to_owned(),
        head_epoch: Some(head_ptr.logical_epoch),
        pinned_floor_epoch: Some(min_pinned_epoch),
        pinned_keys_count: pinned_keys.len(),
        reclaimable_objects,
        reclaimable_bytes,
        deleted_objects,
        deleted_bytes,
        skipped_reason: None,
    })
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
    use std::time::{Duration, Instant};
    use tower::ServiceExt;
    use velorix_control::meta_admin::InMemoryMetaStore;

    async fn setup_gc_relation_and_view(router: &Router, rel_id: &str, view_id: &str, sql: &str) {
        let (st_r, body_r) = call_json(
            router,
            Method::POST,
            "/v1/relations",
            json!({
                "catalog": {
                    "relation_schema": {
                        "relation_id": rel_id,
                        "relation_name": rel_id,
                        "relation_version": "v1",
                        "columns": [
                            {"column_id": "device_id", "name": "device_id", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 0},
                            {"column_id": "timestamp_ns", "name": "timestamp_ns", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 1},
                            {"column_id": "power", "name": "power", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 2}
                        ],
                        "primary_key_column_ids": ["device_id", "timestamp_ns"],
                        "allowed_operations": ["insert"],
                        "event_time_column_id": "timestamp_ns"
                    },
                    "adapter_id": "incremental-adapter-generic-v1"
                }
            }),
        )
        .await;
        assert!(
            st_r == StatusCode::OK || st_r == StatusCode::CREATED,
            "{st_r} {body_r}"
        );
        let (st_v, body_v) = call_json(
            router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id": view_id,
                "input_relation_id": rel_id,
                "input_relation_version": "v1",
                "sql": sql,
                "response_formats": ["json"]
            }),
        )
        .await;
        assert!(
            st_v == StatusCode::OK || st_v == StatusCode::CREATED,
            "{st_v} {body_v}"
        );
    }

    async fn ingest_and_query(
        router: &Router,
        rel_id: &str,
        view_id: &str,
        offset: usize,
        rows: Vec<Value>,
        wm: i64,
    ) -> Value {
        let (st_i, body_i) = call_json(
            router,
            Method::POST,
            &format!("/v1/relations/{rel_id}/ingest"),
            json!({
                "relation_id": rel_id,
                "relation_version": "v1",
                "stream_id": format!("{rel_id}-s0"),
                "partition_id": 0,
                "start_offset_inclusive": offset,
                "event_time_watermark": {
                    "event_time_column_id": "timestamp_ns",
                    "max_observed_event_time_ns": wm,
                    "watermark_ns": wm
                },
                "rows": rows
            }),
        )
        .await;
        assert!(
            st_i == StatusCode::OK || st_i == StatusCode::CREATED,
            "{st_i} {body_i}"
        );
        for _ in 0..16 {
            let (st, body) = call_json(
                router,
                Method::POST,
                &format!("/v1/views/{view_id}/query"),
                json!({"response_format": "json", "max_rows": 1000}),
            )
            .await;
            if st == StatusCode::OK {
                return body;
            }
            if st == StatusCode::ACCEPTED {
                let (st_b, body_b) = call_json(
                    router,
                    Method::POST,
                    &format!("/v1/views/{view_id}/backfill"),
                    json!({
                        "budget": {
                            "batch_limit": 20,
                            "max_rows": 100_000,
                            "max_bytes": 67_108_864,
                            "max_duration_ms": 60_000
                        }
                    }),
                )
                .await;
                assert!(
                    st_b == StatusCode::OK
                        || st_b == StatusCode::CREATED
                        || st_b == StatusCode::ACCEPTED,
                    "{st_b} {body_b}"
                );
                continue;
            }
            panic!("query {view_id}: {st} {body}");
        }
        panic!("query {view_id} did not complete");
    }

    async fn live_storage_bytes(store: &Arc<dyn ObjectStore>) -> (usize, u64) {
        let mut count = 0usize;
        let mut bytes = 0u64;
        let mut stream = store.list(None);
        while let Some(meta) = stream.try_next().await.unwrap() {
            count += 1;
            bytes += meta.size;
        }
        (count, bytes)
    }

    #[tokio::test]
    async fn checkpoint_gc_reclaims_superseded_epochs_while_preserving_cow_pages_and_delta_base() {
        const SEC: i64 = 1_000_000_000;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta: Arc<dyn MetaStore> =
            Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
        let state = test_authoritative_api_state_with_store(
            Arc::clone(&store),
            "gc-reclaim-owner",
            Arc::clone(&meta),
        )
        .await
        .with_checkpoint_full_interval(4)
        .with_inline_small_checkpoint_artifacts(false)
        .with_standing_runtime_owner_ttl_ms(200);
        let router = app(state.clone());

        setup_gc_relation_and_view(
            &router,
            "gc_tel",
            "v_gc_sum",
            "SELECT device_id, SUM(power) AS total_p, COUNT(*) AS cnt FROM gc_tel GROUP BY device_id",
        )
        .await;
        // Also verify GC works cleanly alongside an inline-artifact view.
        let inline_state = state.clone().with_inline_small_checkpoint_artifacts(true);
        let inline_router = app(inline_state);
        setup_gc_relation_and_view(
            &inline_router,
            "gc_tel_inline",
            "v_gc_inline",
            "SELECT device_id, SUM(power) AS total_p FROM gc_tel_inline GROUP BY device_id",
        )
        .await;

        let mut expected_sum = 0i64;
        for ep in 1u64..=9 {
            expected_sum += ep as i64 * 10;
            let row = vec![json!({
                "device_id": "d1",
                "timestamp_ns": (ep as i64) * 10 * SEC,
                "power": (ep as i64) * 10
            })];
            let _ = ingest_and_query(
                &router,
                "gc_tel",
                "v_gc_sum",
                (ep - 1) as usize,
                row.clone(),
                (ep as i64) * 10 * SEC + 5 * SEC,
            )
            .await;
            let _ = ingest_and_query(
                &inline_router,
                "gc_tel_inline",
                "v_gc_inline",
                (ep - 1) as usize,
                row,
                (ep as i64) * 10 * SEC + 5 * SEC,
            )
            .await;
        }

        let (count_before, bytes_before) = live_storage_bytes(&store).await;
        // Dry-run must report reclaimable objects without deleting anything.
        let (st_dry, dry_body) = call_json(
            &router,
            Method::POST,
            "/v1/admin/gc/checkpoints",
            json!({"retain_epochs": 2, "dry_run": true}),
        )
        .await;
        assert_eq!(st_dry, StatusCode::OK, "{dry_body}");
        assert!(
            dry_body["total_reclaimable_objects"].as_u64().unwrap() > 0,
            "expected reclaimable objects: {dry_body}"
        );
        assert_eq!(dry_body["total_deleted_objects"].as_u64().unwrap(), 0);
        let (count_after_dry, _) = live_storage_bytes(&store).await;
        assert_eq!(count_after_dry, count_before);

        // Actual GC must delete superseded epochs while keeping active head + delta base + CoW pages.
        let (st_gc, gc_body) = call_json(
            &router,
            Method::POST,
            "/v1/admin/gc/checkpoints",
            json!({"retain_epochs": 2, "dry_run": false}),
        )
        .await;
        assert_eq!(st_gc, StatusCode::OK, "{gc_body}");
        assert!(
            gc_body["total_deleted_objects"].as_u64().unwrap() > 0,
            "expected deleted objects: {gc_body}"
        );
        let (count_after, bytes_after) = live_storage_bytes(&store).await;
        assert!(count_after < count_before);
        assert!(bytes_after < bytes_before);

        // Cold restart on a fresh ApiState must still restore and serve exact rows for both views.
        drop(inline_router);
        drop(router);
        drop(state);
        tokio::time::sleep(Duration::from_millis(250)).await;
        let restarted = test_authoritative_api_state_with_store(store, "gc-reclaim-owner", meta)
            .await
            .with_checkpoint_full_interval(4)
            .with_standing_runtime_owner_ttl_ms(200);
        let restarted_router = app(restarted);
        for (vid, check_cnt) in [("v_gc_sum", true), ("v_gc_inline", false)] {
            let (st, qbody) = call_json(
                &restarted_router,
                Method::POST,
                &format!("/v1/views/{vid}/query"),
                json!({"response_format": "json", "max_rows": 100}),
            )
            .await;
            assert_eq!(st, StatusCode::OK, "{vid}: {qbody}");
            let row = qbody["rows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["device_id"] == "d1")
                .unwrap();
            assert_eq!(row["total_p"], json!(expected_sum), "{vid}");
            if check_cnt {
                assert_eq!(row["cnt"], json!(9), "{vid}");
            }
        }
    }

    #[tokio::test]
    async fn checkpoint_gc_pins_downstream_consumer_cursor_and_skips_unbootstrapped_consumer() {
        const SEC: i64 = 1_000_000_000;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta: Arc<dyn MetaStore> =
            Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
        let state = test_authoritative_api_state_with_store(
            Arc::clone(&store),
            "gc-consumer-owner",
            Arc::clone(&meta),
        )
        .await
        .with_checkpoint_full_interval(2)
        .with_inline_small_checkpoint_artifacts(false);
        let router = app(state.clone());

        setup_gc_relation_and_view(
            &router,
            "gc_src",
            "gc_producer",
            "SELECT device_id, timestamp_ns, power FROM gc_src WHERE power >= 0",
        )
        .await;
        let (st_c, body_c) = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id": "gc_consumer",
                "input_relation_id": "gc_producer",
                "input_relation_version": "v1",
                "sql": "SELECT device_id, SUM(power) AS total_p FROM gc_producer GROUP BY device_id",
                "response_formats": ["json"]
            }),
        )
        .await;
        assert!(
            st_c == StatusCode::OK || st_c == StatusCode::CREATED,
            "{st_c} {body_c}"
        );

        for ep in 1u64..=2 {
            let _ = ingest_and_query(
                &router,
                "gc_src",
                "gc_producer",
                (ep - 1) as usize,
                vec![
                    json!({"device_id": "d1", "timestamp_ns": (ep as i64) * 10 * SEC, "power": 10}),
                ],
                (ep as i64) * 10 * SEC + 5 * SEC,
            )
            .await;
        }

        // Before consumer has bootstrapped, GC on producer must fail closed and delete 0 objects.
        let report_unboot = run_checkpoint_gc_for_view(&state, "gc_producer", 2, false)
            .await
            .unwrap();
        assert_eq!(
            report_unboot.skipped_reason.as_deref(),
            Some("downstream_consumer_unbootstrapped")
        );
        assert_eq!(report_unboot.deleted_objects, 0);

        // Bootstrap consumer at producer epoch 2.
        for _ in 0..10 {
            let (st, _) = call_json(
                &router,
                Method::POST,
                "/v1/views/gc_consumer/query",
                json!({"response_format": "json", "max_rows": 100}),
            )
            .await;
            if st == StatusCode::OK {
                break;
            }
            let _ = call_json(
                &router,
                Method::POST,
                "/v1/views/gc_consumer/backfill",
                json!({"budget": {"batch_limit": 20, "max_rows": 100_000, "max_bytes": 67_108_864, "max_duration_ms": 60_000}}),
            )
            .await;
        }

        // Advance producer to epoch 6 while consumer stays pinned at epoch 2.
        for ep in 3u64..=6 {
            let _ = ingest_and_query(
                &router,
                "gc_src",
                "gc_producer",
                (ep - 1) as usize,
                vec![
                    json!({"device_id": "d1", "timestamp_ns": (ep as i64) * 10 * SEC, "power": 10}),
                ],
                (ep as i64) * 10 * SEC + 5 * SEC,
            )
            .await;
        }

        let report_pinned = run_checkpoint_gc_for_view(&state, "gc_producer", 2, false)
            .await
            .unwrap();
        assert!(report_pinned.skipped_reason.is_none(), "{report_pinned:?}");
        assert!(
            report_pinned.pinned_floor_epoch.unwrap() <= 2,
            "producer GC must keep consumer cursor epoch pinned: {report_pinned:?}"
        );

        // Consumer must still catch up cleanly to epoch 6 with exact sum (60).
        let mut caught_up = None;
        for _ in 0..10 {
            let (st, body) = call_json(
                &router,
                Method::POST,
                "/v1/views/gc_consumer/query",
                json!({"response_format": "json", "max_rows": 100}),
            )
            .await;
            if st == StatusCode::OK {
                let sum = body["rows"].as_array().unwrap()[0]["total_p"].as_i64();
                if sum == Some(60) {
                    caught_up = sum;
                    break;
                }
            }
            let _ = call_json(
                &router,
                Method::POST,
                "/v1/views/gc_consumer/backfill",
                json!({"budget": {"batch_limit": 20, "max_rows": 100_000, "max_bytes": 67_108_864, "max_duration_ms": 60_000}}),
            )
            .await;
        }
        assert_eq!(caught_up, Some(60));
    }

    #[tokio::test]
    async fn checkpoint_gc_rejects_unauthenticated_and_invalid_retain_epochs() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta: Arc<dyn MetaStore> =
            Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
        let state = test_authoritative_api_state_with_store(store, "gc-auth-owner", meta)
            .await
            .with_api_bearer_token("api-secret")
            .unwrap()
            .with_admin_bearer_token("admin-secret")
            .unwrap();
        let router = app(state);

        // Unauthenticated -> 401
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/admin/gc/checkpoints")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"retain_epochs":2,"dry_run":true}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // API token (non-admin) -> 401/403
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/admin/gc/checkpoints")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer api-secret")
                    .body(Body::from(r#"{"retain_epochs":2,"dry_run":true}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(
            resp.status() == StatusCode::UNAUTHORIZED || resp.status() == StatusCode::FORBIDDEN
        );

        // Admin token with retain_epochs = 1 -> 400
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/admin/gc/checkpoints")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer admin-secret")
                    .body(Body::from(r#"{"retain_epochs":1,"dry_run":true}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Admin token with neither request nor config retain_epochs -> 400
        let resp = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/admin/gc/checkpoints")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer admin-secret")
                    .body(Body::from(r#"{"dry_run":true}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    fn current_rss_kib() -> u64 {
        let pid = std::process::id().to_string();
        std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
            .ok()
            .and_then(|out| String::from_utf8(out.stdout).ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0)
    }

    async fn run_28_view_solar_profile(
        label: &str,
        full_interval: u32,
        inline_small: bool,
        gc_retain: Option<u64>,
        foyer_mem_bytes: usize,
        foyer_disk_bytes: usize,
    ) {
        const SEC: i64 = 1_000_000_000;
        const DEVICES: usize = 559; // 559 * 25 = 13,975 base rows (~Plant-A scale)
        const BASE_TICKS: usize = 25;
        const INC_TICKS: usize = 3;

        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let counts = ObjectStoreAccessCounts::default();
        let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(inner, counts.clone()));
        let meta: Arc<dyn MetaStore> =
            Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
        let tmp = tempfile::tempdir().unwrap();
        let cache = materialized_read_cache::MaterializedReadCache::open(
            materialized_read_cache::MaterializedReadCacheConfig {
                directory: tmp.path().join("foyer"),
                memory_bytes: foyer_mem_bytes,
                disk_bytes: foyer_disk_bytes,
            },
        )
        .await
        .unwrap();
        let state = test_authoritative_api_state_with_store(
            Arc::clone(&store),
            &format!("solar28-{label}"),
            Arc::clone(&meta),
        )
        .await
        .with_checkpoint_full_interval(full_interval)
        .with_inline_small_checkpoint_artifacts(inline_small)
        .with_checkpoint_gc_retain_epochs(gc_retain)
        .with_materialized_read_cache(Arc::new(cache))
        .with_request_limits(16 * 1024 * 1024, 20_000)
        .with_standing_runtime_budget_limits(2_000_000, 512 * 1024 * 1024)
        .with_standing_runtime_hot_state_bytes(16 * 1024 * 1024)
        .unwrap()
        .with_standing_runtime_work_byte_limits(512 * 1024 * 1024, 1024 * 1024 * 1024)
        .unwrap();
        let router = app(state.clone());

        let (st_r, body_r) = call_json(
            &router,
            Method::POST,
            "/v1/relations",
            json!({
                "catalog": {
                    "relation_schema": {
                        "relation_id": "solar_raw",
                        "relation_name": "solar_raw",
                        "relation_version": "v1",
                        "columns": [
                            {"column_id": "device_id", "name": "device_id", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 0},
                            {"column_id": "timestamp_ns", "name": "timestamp_ns", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 1},
                            {"column_id": "power", "name": "power", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 2}
                        ],
                        "primary_key_column_ids": ["device_id", "timestamp_ns"],
                        "allowed_operations": ["insert"],
                        "event_time_column_id": "timestamp_ns"
                    },
                    "adapter_id": "incremental-adapter-generic-v1"
                }
            }),
        )
        .await;
        assert!(
            st_r == StatusCode::OK || st_r == StatusCode::CREATED,
            "{body_r}"
        );

        // 28 chained solar views: 4 clean -> 12 5m-tumble -> 8 rollup -> 4 summary.
        let mut defs: Vec<(String, String, String)> = Vec::with_capacity(28);
        for i in 0..4 {
            defs.push((
                format!("s_clean_{i}"),
                "solar_raw".into(),
                "SELECT device_id, timestamp_ns, power FROM solar_raw WHERE power >= 0".into(),
            ));
        }
        for i in 0..12 {
            let parent = format!("s_clean_{}", i % 4);
            defs.push((
                format!("s_5m_{i}"),
                parent.clone(),
                format!(
                    "SELECT device_id, window_start, window_end, COUNT(*) AS cnt, SUM(power) AS total_p FROM TUMBLE({parent}, timestamp_ns, INTERVAL '300 seconds') GROUP BY device_id, window_start, window_end"
                ),
            ));
        }
        for i in 0..8 {
            let parent = format!("s_5m_{}", i % 12);
            defs.push((
                format!("s_rollup_{i}"),
                parent.clone(),
                format!(
                    "SELECT device_id, SUM(total_p) AS grand_total, COUNT(*) AS win_cnt FROM {parent} GROUP BY device_id"
                ),
            ));
        }
        for i in 0..4 {
            let parent = format!("s_rollup_{}", i % 8);
            defs.push((
                format!("s_summary_{i}"),
                parent.clone(),
                format!(
                    "SELECT device_id, SUM(grand_total) AS final_total FROM {parent} GROUP BY device_id"
                ),
            ));
        }
        assert_eq!(defs.len(), 28);
        for (view_id, input_id, sql) in &defs {
            let (st, body) = call_json(
                &router,
                Method::POST,
                "/v1/views",
                json!({
                    "view_id": view_id,
                    "input_relation_id": input_id,
                    "input_relation_version": "v1",
                    "sql": sql,
                    "response_formats": ["json"]
                }),
            )
            .await;
            assert!(
                st == StatusCode::OK || st == StatusCode::CREATED,
                "{view_id}: {st} {body}"
            );
        }

        let snap = |c: &ObjectStoreAccessCounts| {
            let puts = c.put_paths();
            let put_count = puts.len();
            let put_bytes: u64 = puts.iter().map(|(_, l)| *l as u64).sum();
            let logical = c.logical_snapshot();
            (
                put_count,
                put_bytes,
                logical.get_attempts,
                logical.delete_paths_consumed,
            )
        };
        let query_all = || {
            let router = router.clone();
            let all_views: Vec<String> = defs.iter().map(|(v, _, _)| v.clone()).collect();
            async move {
                for view_id in all_views {
                    for _ in 0..16 {
                        let (st, body) = call_json(
                            &router,
                            Method::POST,
                            &format!("/v1/views/{view_id}/query"),
                            json!({"response_format": "json", "max_rows": 1000}),
                        )
                        .await;
                        if st == StatusCode::OK {
                            break;
                        }
                        if st == StatusCode::ACCEPTED {
                            let (st_b, body_b) = call_json(
                                &router,
                                Method::POST,
                                &format!("/v1/views/{view_id}/backfill"),
                                json!({"budget": {"batch_limit": 40, "max_rows": 200_000, "max_bytes": 134_217_728, "max_duration_ms": 120_000}}),
                            )
                            .await;
                            assert!(
                                st_b == StatusCode::OK
                                    || st_b == StatusCode::CREATED
                                    || st_b == StatusCode::ACCEPTED,
                                "backfill {view_id}: {st_b} {body_b}"
                            );
                            continue;
                        }
                        panic!("query {view_id}: {st} {body}");
                    }
                }
            }
        };
        let ingest_rows = |rows: Vec<Value>, wm: i64, start_offset: usize| {
            let router = router.clone();
            async move {
                let (st, body) = call_json(
                    &router,
                    Method::POST,
                    "/v1/relations/solar_raw/ingest",
                    json!({
                        "relation_id": "solar_raw",
                        "relation_version": "v1",
                        "stream_id": "solar_raw-s0",
                        "partition_id": 0,
                        "start_offset_inclusive": start_offset,
                        "event_time_watermark": {
                            "event_time_column_id": "timestamp_ns",
                            "max_observed_event_time_ns": wm,
                            "watermark_ns": wm
                        },
                        "rows": rows
                    }),
                )
                .await;
                assert!(
                    st == StatusCode::OK || st == StatusCode::CREATED,
                    "{st} {body}"
                );
            }
        };

        // Base 25m (13,975 rows)
        let mut base_rows = Vec::with_capacity(DEVICES * BASE_TICKS);
        for t in 0..BASE_TICKS {
            let ts = (t as i64) * 60 * SEC + 10 * SEC;
            for d in 0..DEVICES {
                base_rows.push(json!({
                    "device_id": format!("DEV{d:04}"),
                    "timestamp_ns": ts,
                    "power": ((d + t) % 100) as i64 + 1
                }));
            }
        }
        let mut offset = 0usize;
        let s0 = snap(&counts);
        let t0 = Instant::now();
        ingest_rows(base_rows, (BASE_TICKS as i64) * 60 * SEC + 20 * SEC, offset).await;
        offset += DEVICES * BASE_TICKS;
        query_all().await;
        let base_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let s1 = snap(&counts);
        println!(
            "SOLAR28[{label}] base_25m rows={} ms={base_ms:.1} puts={} put_bytes={} gets={} rss_kib={}",
            DEVICES * BASE_TICKS,
            s1.0 - s0.0,
            s1.1 - s0.1,
            s1.2 - s0.2,
            current_rss_kib(),
        );

        // 5 x 1m incremental ticks (~559 rows each)
        let mut inc_puts = 0usize;
        let mut inc_bytes = 0u64;
        let mut inc_ms_total = 0.0f64;
        for t in BASE_TICKS..(BASE_TICKS + INC_TICKS) {
            let ts = (t as i64) * 60 * SEC + 10 * SEC;
            let rows: Vec<Value> = (0..DEVICES)
                .map(|d| {
                    json!({
                        "device_id": format!("DEV{d:04}"),
                        "timestamp_ns": ts,
                        "power": ((d + t) % 100) as i64 + 1
                    })
                })
                .collect();
            let before = snap(&counts);
            let tick_t0 = Instant::now();
            ingest_rows(rows, ((t + 1) as i64) * 60 * SEC + 20 * SEC, offset).await;
            offset += DEVICES;
            query_all().await;
            let ms = tick_t0.elapsed().as_secs_f64() * 1000.0;
            let after = snap(&counts);
            inc_puts += after.0 - before.0;
            inc_bytes += after.1 - before.1;
            inc_ms_total += ms;
            println!(
                "SOLAR28[{label}] inc_1m tick={} rows={DEVICES} ms={ms:.1} puts={} put_bytes={} gets={} rss_kib={}",
                t - BASE_TICKS + 1,
                after.0 - before.0,
                after.1 - before.1,
                after.2 - before.2,
                current_rss_kib(),
            );
        }
        println!(
            "SOLAR28[{label}] inc_1m_avg ms={:.1} puts={:.1} put_bytes={:.0}",
            inc_ms_total / INC_TICKS as f64,
            inc_puts as f64 / INC_TICKS as f64,
            inc_bytes as f64 / INC_TICKS as f64,
        );

        let (live_objs_before, live_bytes_before) = live_storage_bytes(&store).await;
        if let Some(retain) = gc_retain {
            let (st_gc, gc_body) = call_json(
                &router,
                Method::POST,
                "/v1/admin/gc/checkpoints",
                json!({"retain_epochs": retain, "dry_run": false}),
            )
            .await;
            assert_eq!(st_gc, StatusCode::OK, "{gc_body}");
            let (live_objs_after, live_bytes_after) = live_storage_bytes(&store).await;
            println!(
                "SOLAR28[{label}] storage before_gc={live_objs_before}_objs/{live_bytes_before}_B after_gc={live_objs_after}_objs/{live_bytes_after}_B deleted={}_objs/{}_B",
                gc_body["total_deleted_objects"],
                gc_body["total_deleted_bytes"],
            );
        } else {
            println!(
                "SOLAR28[{label}] storage live={live_objs_before}_objs/{live_bytes_before}_B (gc=off)"
            );
        }
    }

    #[tokio::test]
    #[ignore = "explicit 28-view Plant-A scale 6-axis baseline benchmark"]
    async fn bench_28_view_solar_baseline() {
        run_28_view_solar_profile(
            "baseline",
            1,
            false,
            None,
            64 * 1024 * 1024,
            512 * 1024 * 1024,
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "explicit 28-view Plant-A scale 6-axis Wave 5 optimized benchmark"]
    async fn bench_28_view_solar_wave5_opt() {
        run_28_view_solar_profile(
            "wave5_opt",
            30,
            true,
            Some(2),
            32 * 1024 * 1024,
            1024 * 1024 * 1024,
        )
        .await;
    }
}
