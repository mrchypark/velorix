//! Rhiza-native metadata store backed directly by:
//! - Indexed Rhiza SQL tables (`velorix_meta_clock` + `velorix_meta_entries` with
//!   `scope_key` secondary index and per-row `rev` optimistic CAS) — zero
//!   whole-DB RAM mirror and zero full-table scans on point/scoped operations.
//! - Dual wakeup stream (`db.watch_tables` + zero-consensus QUIC
//!   `ephemeral_subscribe`) for `MetaStore::subscribe_root_changes`.
//! - Native Rhiza Graph (`graph_execute` + `graph_reachable_directed`) tracking
//!   view-on-view dependency closures.

use std::collections::hash_map::DefaultHasher;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use async_trait::async_trait;
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::{mpsc, Mutex};
use uuid::Uuid;
use velorix_core::standing_program::{
    RuntimeCheckpointInputCoverageV1, RuntimeCheckpointPartitionCoverageV1,
    RuntimeCheckpointRelationCoverageV1, RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1,
};

use crate::rhiza_kv::{
    RhizaKvError, RhizaKvStore, RhizaNotificationStream, RhizaTipStream,
    SQL_BATCH_PREFLIGHT_LIMIT_BYTES,
};
use crate::rhiza_sql_store::{
    active_view_scope_key, entry_key, relation_pub_scope, scoped_rows_to_state, sql_value_arg,
    state_to_rows, stream_partition_scope, view_pub_scope, MetaClockRow, RhizaSqlStateStore,
    ScopedRowMap, SqlCommitOutcome, SqlStoreError, ACTIVE_VIEW_RECORDS_SECTION,
    ACTIVE_VIEW_REGISTRY_HEADS_SECTION, VELORIX_META_CLOCK_TABLE, VELORIX_META_ENTRIES_TABLE,
};
use crate::{
    AcquirePartitionAuthorityOutcome, AcquirePartitionAuthorityRequest,
    AcquireRelationPartitionAuthorityOutcome, AcquireRelationPartitionAuthorityRequest,
    AcquireStandingRuntimeOwnerOutcome, AcquireStandingRuntimeOwnerRequest,
    AuthoritativeIngestPublication, BeginViewBootstrapOutcome, BeginViewBootstrapRequest,
    CaptureIngestSourceCutRequest, CaptureRelationIngestSourceCutRequest,
    CaptureRelationIngestSourceCutsRequest, CommitIngestRangeOutcome,
    CompareExchangeActiveViewRecordOutcomeV1, CreateActiveViewRecordOutcomeV1,
    FixViewBootstrapActivationCutOutcome, FixViewBootstrapActivationCutRequest,
    ImportActiveViewRegistryOutcomeV1, InMemoryMetaState, InMemoryMetaStore,
    IngestRangeReservation, IngestSourceCutV1, MetaStore, MetaStoreCapabilities, MetaStoreError,
    PartitionAuthorityCapability, PartitionAuthorityKey, PartitionAuthorityToken,
    PartitionCheckpointPointer, PromoteViewBootstrapOutcome, PromoteViewBootstrapRequest,
    PublishIngestReservationOutcome, PublishIngestReservationRequest,
    PublishPartitionCheckpointPointerOutcome, PublishPartitionCheckpointPointerRequest,
    PublishRelationIngestReservationRequest, PublishStandingRuntimeCheckpointOutcome,
    PublishStandingRuntimeCheckpointRequest, ReacquireStandingRuntimeOwnerRequest,
    RelationAuthoritativeIngestPublication, RelationIngestCapability, RelationIngestSourceCutV1,
    RelationIngestSourceIdentityCutV1, RelationPartitionAuthorityKey,
    RelationPartitionAuthorityToken, ReserveAuthoritativeIngestRangeRequest,
    ReserveIngestRangeOutcome, ReserveRelationAuthoritativeIngestRangeRequest,
    StandingRuntimeCheckpointPointer, StandingRuntimeOwnerClaim, StandingRuntimeOwnerToken,
    StoreRelationCatalogOutcome, VelorixRelationCatalogV1, ViewBootstrapControlV1,
};

const MAX_CAS_ATTEMPTS: usize = 32;
const STRIPE_COUNT: usize = 64;

/// Zero-consensus QUIC ephemeral topic emitted when a metadata commit succeeds
/// on [`RhizaKvMetaStore`].
pub const META_ROOT_CHANGED_TOPIC: &str = "velorix.meta.root";

/// Native Rhiza Graph node label and relationship type for view dependencies.
const VIEW_NODE_LABEL: &str = "VelorixView";
const VIEW_KEY_PROP: &str = "view_key";
const VIEW_DEPENDS_EDGE: &str = "DEPENDS_ON";

#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};

/// Explicit SQL read/write footprint for one `MetaStore` operation.
#[derive(Clone, Debug, Default)]
struct MutationScope {
    exact_keys: Vec<(String, String)>,
    scopes: Vec<(String, String)>,
    full_sections: Vec<&'static str>,
    guarded_read_keys: Vec<(String, String)>,
    strict_tick_cas: bool,
}

impl MutationScope {
    fn key<K: Serialize>(mut self, section: &str, key: &K) -> Result<Self, MetaStoreError> {
        let k = entry_key(key).map_err(sql_store_error)?;
        self.exact_keys.push((section.to_owned(), k));
        Ok(self)
    }

    fn guarded_key<K: Serialize>(mut self, section: &str, key: &K) -> Result<Self, MetaStoreError> {
        let k = entry_key(key).map_err(sql_store_error)?;
        let pair = (section.to_owned(), k);
        self.guarded_read_keys.push(pair.clone());
        self.exact_keys.push(pair);
        Ok(self)
    }

    fn scope(mut self, section: &str, scope_key: String) -> Self {
        self.scopes.push((section.to_owned(), scope_key));
        self
    }

    fn full_section(mut self, section: &'static str) -> Self {
        self.full_sections.push(section);
        self
    }

    fn strict_tick(mut self) -> Self {
        self.strict_tick_cas = true;
        self
    }
}

/// A metadata store leaning directly on Rhiza's indexed SQL tables, atomic
/// multi-statement per-row CAS transactions, `watch_tables` + QUIC ephemeral
/// subscriptions, and native graph engine.
#[derive(Clone)]
pub struct RhizaKvMetaStore {
    sql: RhizaSqlStateStore,
    /// Per-key striped locks serialize same-entity bursts before they reach
    /// Rhiza's bounded Raft mutation queue while allowing disjoint entities
    /// to execute concurrently.
    stripes: Arc<Vec<Mutex<()>>>,
    /// Separate lock for `strict_tick_cas` lease/authority mutations that
    /// serialize on `velorix_meta_clock.logical_tick`.
    tick_lock: Arc<Mutex<()>>,
    /// Per-view locks serializing best-effort native Rhiza Graph dependency
    /// reconciliation so concurrent updates never overwrite newer edges.
    graph_sync_locks: Arc<Vec<Mutex<()>>>,
    /// When enabled, publishes a best-effort zero-consensus QUIC ephemeral
    /// wakeup on [`META_ROOT_CHANGED_TOPIC`] after each applied commit.
    root_notifications: bool,
    /// In-process broadcast sender fed immediately by every committed write on
    /// this node so `subscribe_root_changes` remains live even when managed
    /// `rhizadb 0.55.2` omits `nextSub` initialization (`handle_exhausted`).
    local_root_tx: tokio::sync::broadcast::Sender<crate::MetaRootChangeEvent>,
    /// Broadcast shutdown signal so all `subscribe_root_changes` forwarder
    /// tasks and native subscriptions exit cleanly before `RhizaKvStore::close`.
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    /// Forces one simulated CAS conflict for the retry regression test.
    #[cfg(test)]
    conflict_once: Arc<AtomicBool>,
}

struct LoadedScoped {
    clock: Option<MetaClockRow>,
    rows: ScopedRowMap,
    state: InMemoryMetaState,
}

impl RhizaKvMetaStore {
    pub fn new(kv: RhizaKvStore) -> Self {
        Self::from_sql_store(RhizaSqlStateStore::new(kv))
    }

    pub async fn open(
        data_dir: impl Into<String> + Send + 'static,
        node_id: impl Into<String> + Send + 'static,
    ) -> Result<Self, MetaStoreError> {
        Ok(Self::new(
            RhizaKvStore::open(data_dir, node_id)
                .await
                .map_err(rhiza_error)?,
        ))
    }

    pub async fn open_config(config: rhizadb::Config) -> Result<Self, MetaStoreError> {
        Ok(Self::new(
            RhizaKvStore::open_config(config)
                .await
                .map_err(rhiza_error)?,
        ))
    }

    pub fn from_sql_store(sql: RhizaSqlStateStore) -> Self {
        let stripes = (0..STRIPE_COUNT).map(|_| Mutex::new(())).collect();
        let graph_sync_locks = (0..STRIPE_COUNT).map(|_| Mutex::new(())).collect();
        let (local_root_tx, _) = tokio::sync::broadcast::channel(256);
        let (shutdown_tx, _) = tokio::sync::watch::channel(false);
        Self {
            sql,
            stripes: Arc::new(stripes),
            tick_lock: Arc::new(Mutex::new(())),
            graph_sync_locks: Arc::new(graph_sync_locks),
            root_notifications: true,
            local_root_tx,
            shutdown_tx,
            #[cfg(test)]
            conflict_once: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn signal_shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        self.sql.kv().signal_shutdown();
    }

    fn graph_sync_stripe(&self, scope: &crate::ActiveViewRegistryScopeV1, view_id: &str) -> usize {
        let mut hasher = DefaultHasher::new();
        scope.authority_store_id.hash(&mut hasher);
        scope.namespace.hash(&mut hasher);
        view_id.hash(&mut hasher);
        (hasher.finish() as usize) % self.graph_sync_locks.len()
    }

    fn stripe_index(&self, scope: &MutationScope) -> usize {
        let mut hasher = DefaultHasher::new();
        if let Some(first) = scope.exact_keys.first() {
            first.hash(&mut hasher);
        } else if let Some(first) = scope.scopes.first() {
            first.hash(&mut hasher);
        } else if let Some(first) = scope.full_sections.first() {
            first.hash(&mut hasher);
        }
        (hasher.finish() as usize) % self.stripes.len()
    }

    /// Reads the linearizable metadata clock row (`generation`, `logical_tick`,
    /// `ingest_catalog_epoch`), or `None` before the first commit.
    pub async fn clock(&self) -> Result<Option<MetaClockRow>, MetaStoreError> {
        self.sql.clock().await.map_err(sql_store_error)
    }

    /// Opts this store into publishing zero-consensus QUIC ephemeral wakeups on
    /// [`META_ROOT_CHANGED_TOPIC`] after each committed transaction.
    pub fn with_root_notifications(mut self, enabled: bool) -> Self {
        self.root_notifications = enabled;
        self
    }

    /// Returns Rhiza's object-store operation telemetry JSON.
    pub async fn object_store_stats(&self) -> Result<serde_json::Value, MetaStoreError> {
        self.sql
            .kv()
            .object_store_stats()
            .await
            .map_err(rhiza_error)
    }

    /// Returns Rhiza's current cluster membership status.
    pub async fn membership_status(&self) -> Result<rhizadb::MembershipStatus, MetaStoreError> {
        self.sql.kv().membership_status().await.map_err(rhiza_error)
    }

    /// Subscribes to zero-consensus local apply tip advances (`db.watch_tip`).
    pub async fn watch_tip(
        &self,
        channel_capacity: usize,
    ) -> Result<RhizaTipStream, MetaStoreError> {
        self.sql
            .kv()
            .watch_tip(channel_capacity)
            .await
            .map_err(rhiza_error)
    }

    /// Subscribes to zero-consensus local apply tip advances filtered to
    /// `tables` (`db.watch_tables`).
    pub async fn watch_tables(
        &self,
        tables: Vec<String>,
        channel_capacity: usize,
    ) -> Result<RhizaTipStream, MetaStoreError> {
        self.sql
            .kv()
            .watch_tables(tables, channel_capacity)
            .await
            .map_err(rhiza_error)
    }

    /// Subscribes to zero-consensus local apply tip advances specifically on
    /// the `velorix_meta_clock` table (`db.watch_tables`).
    pub async fn watch_clock(
        &self,
        channel_capacity: usize,
    ) -> Result<RhizaTipStream, MetaStoreError> {
        self.watch_tables(vec![VELORIX_META_CLOCK_TABLE.into()], channel_capacity)
            .await
    }

    /// Returns the cumulative count of dropped QUIC ephemeral messages on this
    /// Rhiza node.
    pub async fn ephemeral_drops(&self) -> Result<u64, MetaStoreError> {
        self.sql.kv().ephemeral_drops().await.map_err(rhiza_error)
    }

    /// Subscribes to zero-consensus QUIC ephemeral metadata root-change hints
    /// on [`META_ROOT_CHANGED_TOPIC`].
    pub async fn subscribe_ephemeral_root_hints(
        &self,
        channel_capacity: usize,
    ) -> Result<RhizaNotificationStream, MetaStoreError> {
        self.sql
            .kv()
            .subscribe_ephemeral(META_ROOT_CHANGED_TOPIC, channel_capacity)
            .await
            .map_err(rhiza_error)
    }

    /// Queries transitive view-on-view dependencies directly from Rhiza's
    /// native graph engine (`graph_reachable_directed`).
    ///
    /// - `Outgoing`: upstream producers that `view_id` depends on.
    /// - `Incoming`: downstream consumers that depend on `view_id`.
    ///
    /// Returns canonical `(tenant_id, view_id)` tuples sorted and deduplicated.
    pub async fn query_view_dependency_graph(
        &self,
        tenant_id: &str,
        view_id: &str,
        direction: rhizadb::GraphReachableDirection,
    ) -> Result<Vec<(String, String)>, MetaStoreError> {
        #[derive(serde::Deserialize)]
        struct GraphReachableNode {
            value: String,
        }
        #[derive(serde::Deserialize)]
        struct GraphReachableResponse {
            #[serde(default)]
            nodes: Vec<GraphReachableNode>,
        }

        let start_key = view_graph_node_key(tenant_id, view_id)?;
        let req = rhizadb::GraphReachableRequest {
            start_label: VIEW_NODE_LABEL.into(),
            start_property: VIEW_KEY_PROP.into(),
            start_value: json!(start_key),
            edge_type: VIEW_DEPENDS_EDGE.into(),
            node_label: Some(VIEW_NODE_LABEL.into()),
            node_filters: None,
            result_property: VIEW_KEY_PROP.into(),
            max_depth: 64,
            max_results: 4096,
            max_scanned_edges: 16_384,
            max_bytes: 1024 * 1024,
            require_applied_slot: None,
        };
        let mut results = Vec::new();
        match self.sql.kv().graph_reachable_directed(req, direction).await {
            Ok(value) => {
                let parsed: GraphReachableResponse =
                    serde_json::from_value(value).map_err(|e| {
                        MetaStoreError::Serialization(format!(
                            "invalid graph_reachable_directed response: {e}"
                        ))
                    })?;
                for node in parsed.nodes {
                    if node.value != start_key {
                        results.push(decode_view_graph_node_key(&node.value)?);
                    }
                }
            }
            Err(RhizaKvError::Operation { ref message, .. })
                if message.contains("node property index does not exist") =>
            {
                // When RHIZA_LOCAL_GRAPH_NODE_PROPERTY_INDEXES is not configured,
                // run the same directed closure via Rhiza's native Cypher engine.
                let edge = match direction {
                    rhizadb::GraphReachableDirection::Outgoing => {
                        format!("-[:{VIEW_DEPENDS_EDGE}*1..64]->")
                    }
                    rhizadb::GraphReachableDirection::Incoming => {
                        format!("<-[:{VIEW_DEPENDS_EDGE}*1..64]-")
                    }
                };
                let cypher = format!(
                    "MATCH (s:{VIEW_NODE_LABEL} {{{VIEW_KEY_PROP}: $start}}){edge}\
                     (t:{VIEW_NODE_LABEL}) RETURN DISTINCT t.{VIEW_KEY_PROP} LIMIT 4096"
                );
                let qr = self
                    .sql
                    .kv()
                    .graph_query(cypher, json!({ "start": start_key }), "local")
                    .await
                    .map_err(rhiza_error)?;
                for row in qr.rows {
                    let Some(s) = row.first().and_then(Value::as_str) else {
                        return Err(MetaStoreError::Serialization(
                            "graph_query returned non-string view_key".into(),
                        ));
                    };
                    if s != start_key {
                        results.push(decode_view_graph_node_key(s)?);
                    }
                }
            }
            Err(err) => return Err(rhiza_error(err)),
        }
        results.sort();
        results.dedup();
        Ok(results)
    }

    async fn sync_view_dependency_edges(
        &self,
        scope: &crate::ActiveViewRegistryScopeV1,
        view_id: &str,
        fallback_tenant: Option<&str>,
    ) {
        let _guard = self.graph_sync_locks[self.graph_sync_stripe(scope, view_id)]
            .lock()
            .await;
        // Point-load only the target view row under the per-view lock so
        // concurrent post-commit syncs converge without scanning the namespace.
        let point_scope = match MutationScope::default()
            .key(ACTIVE_VIEW_REGISTRY_HEADS_SECTION, scope)
            .and_then(|s| {
                s.key(
                    ACTIVE_VIEW_RECORDS_SECTION,
                    &(scope.clone(), view_id.to_owned()),
                )
            }) {
            Ok(s) => s,
            Err(err) => {
                if std::env::var_os("VELORIX_META_DIAGNOSTICS").is_some() {
                    eprintln!(
                        "meta_graph_sync_scope_failed view={view_id} ns={} err={err}",
                        scope.namespace
                    );
                }
                return;
            }
        };
        let loaded = match self
            .load_scoped("sync_view_dependency_edges", &point_scope)
            .await
        {
            Ok(loaded) => loaded,
            Err(err) => {
                if std::env::var_os("VELORIX_META_DIAGNOSTICS").is_some() {
                    eprintln!(
                        "meta_graph_sync_snapshot_failed view={view_id} ns={} err={err}",
                        scope.namespace
                    );
                }
                return;
            }
        };
        let record = loaded
            .state
            .active_view_registries
            .get(scope)
            .and_then(|reg| reg.records.get(view_id))
            .map(|entry| entry.record.clone());
        let consumer_tenant = record
            .as_ref()
            .and_then(|r| r.runtime.as_ref())
            .map(|rt| rt.standing_program_identity.tenant_id.as_str())
            .unwrap_or(&scope.namespace);

        // If a previous tenant was specified and differs from the authoritative
        // tenant (e.g. runtime cleared to None), remove its orphaned edges too.
        let mut tenants_to_clear = vec![consumer_tenant];
        if let Some(prev) = fallback_tenant {
            if prev != consumer_tenant {
                tenants_to_clear.push(prev);
            }
        }
        for tenant in tenants_to_clear {
            let Ok(key) = view_graph_node_key(tenant, view_id) else {
                continue;
            };
            let Ok(esc) = cypher_escape(&key) else {
                continue;
            };
            let delete_cypher = format!(
                "MATCH (c:{VIEW_NODE_LABEL} {{{VIEW_KEY_PROP}: '{esc}'}})-[r:{VIEW_DEPENDS_EDGE}]->() \
                 DELETE r"
            );
            if let Err(err) = self
                .sql
                .kv()
                .graph_execute(
                    format!("velorix-graph-del-{}", Uuid::now_v7()),
                    delete_cypher,
                    None,
                )
                .await
            {
                report_graph_sync_error(&key, "*", &err);
                return;
            }
        }

        let Some(runtime) = record.as_ref().and_then(|r| r.runtime.as_ref()) else {
            return;
        };
        let Ok(consumer_key) = view_graph_node_key(consumer_tenant, view_id) else {
            return;
        };
        let Ok(c_esc) = cypher_escape(&consumer_key) else {
            return;
        };
        for binding in &runtime.input_bindings {
            if let velorix_core::view_contract::StandingInputBindingV1::PublishedView {
                producer_tenant_id,
                producer_program_id,
                published_relation,
                ..
            } = binding
            {
                let producer_id = if published_relation.producer_view_id.is_empty() {
                    producer_program_id
                } else {
                    &published_relation.producer_view_id
                };
                let Ok(producer_key) = view_graph_node_key(producer_tenant_id, producer_id) else {
                    continue;
                };
                let Ok(p_esc) = cypher_escape(&producer_key) else {
                    continue;
                };
                let Ok(ct_esc) = cypher_escape(consumer_tenant) else {
                    continue;
                };
                let Ok(cv_esc) = cypher_escape(view_id) else {
                    continue;
                };
                let Ok(pt_esc) = cypher_escape(producer_tenant_id) else {
                    continue;
                };
                let Ok(pv_esc) = cypher_escape(producer_id) else {
                    continue;
                };
                let statements = [
                    format!(
                        "MERGE (n:{VIEW_NODE_LABEL} {{{VIEW_KEY_PROP}: '{c_esc}'}}) \
                         SET n.tenant_id = '{ct_esc}', n.view_id = '{cv_esc}'"
                    ),
                    format!(
                        "MERGE (n:{VIEW_NODE_LABEL} {{{VIEW_KEY_PROP}: '{p_esc}'}}) \
                         SET n.tenant_id = '{pt_esc}', n.view_id = '{pv_esc}'"
                    ),
                    format!(
                        "MATCH (c:{VIEW_NODE_LABEL} {{{VIEW_KEY_PROP}: '{c_esc}'}}), \
                         (p:{VIEW_NODE_LABEL} {{{VIEW_KEY_PROP}: '{p_esc}'}}) \
                         MERGE (c)-[:{VIEW_DEPENDS_EDGE}]->(p)"
                    ),
                ];
                for cypher in statements {
                    let request_id = format!("velorix-graph-dep-{}", Uuid::now_v7());
                    if let Err(err) = self.sql.kv().graph_execute(request_id, cypher, None).await {
                        // Best-effort sync so non-graph managed policies keep serving.
                        report_graph_sync_error(&consumer_key, &producer_key, &err);
                        break;
                    }
                }
            }
        }
    }

    /// Close the native node after all metadata callers have stopped.
    pub async fn close(self) -> Result<(), MetaStoreError> {
        self.sql.close().await.map_err(sql_store_error)
    }

    async fn load_scoped(
        &self,
        operation: &'static str,
        scope: &MutationScope,
    ) -> Result<LoadedScoped, MetaStoreError> {
        let (clock, rows) = self
            .sql
            .load_scoped(&scope.exact_keys, &scope.scopes, &scope.full_sections)
            .await
            .map_err(|error| scoped_sql_error(operation, "load_scoped", error))?;
        let state = match clock {
            Some(c) => scoped_rows_to_state(c, &rows).map_err(sql_store_error)?,
            None => InMemoryMetaState::default(),
        };
        Ok(LoadedScoped { clock, rows, state })
    }

    async fn read_scoped<R, F, Fut>(
        &self,
        operation: &'static str,
        scope: MutationScope,
        evaluate: F,
    ) -> Result<R, MetaStoreError>
    where
        F: FnOnce(InMemoryMetaStore) -> Fut,
        Fut: Future<Output = Result<R, MetaStoreError>>,
    {
        let started = std::time::Instant::now();
        let loaded = self.load_scoped(operation, &scope).await;
        let result = match loaded {
            Ok(loaded) => {
                let logical_tick = loaded.state.partition_authority_now_unix_ms;
                evaluate(InMemoryMetaStore::from_state_for_evaluation(
                    loaded.state,
                    logical_tick,
                ))
                .await
            }
            Err(error) => Err(error),
        };
        report_diag(operation, false, started);
        result
    }

    async fn mutate_scoped<R, F, Fut>(
        &self,
        operation: &'static str,
        scope: MutationScope,
        evaluate: F,
    ) -> Result<R, MetaStoreError>
    where
        F: Fn(InMemoryMetaStore) -> Fut + Send + Sync,
        Fut: Future<Output = Result<R, MetaStoreError>> + Send,
        R: Send,
    {
        let started = std::time::Instant::now();
        let _tick_guard = if scope.strict_tick_cas {
            Some(self.tick_lock.lock().await)
        } else {
            None
        };
        let _stripe_guard = if !scope.strict_tick_cas {
            Some(self.stripes[self.stripe_index(&scope)].lock().await)
        } else {
            None
        };
        let mut result = Err(MetaStoreError::RhizaContention {
            attempts: MAX_CAS_ATTEMPTS,
        });
        for attempt in 0..MAX_CAS_ATTEMPTS {
            let loaded = match self.load_scoped(operation, &scope).await {
                Ok(loaded) => loaded,
                Err(error) => {
                    result = Err(error);
                    break;
                }
            };
            let logical_tick = match loaded.state.partition_authority_now_unix_ms.checked_add(1) {
                Some(tick) => tick,
                None => {
                    result = Err(MetaStoreError::TimestampOverflow);
                    break;
                }
            };
            let mut candidate = loaded.state;
            candidate.partition_authority_now_unix_ms = logical_tick;
            let evaluator = InMemoryMetaStore::from_state_for_evaluation(candidate, logical_tick);
            let outcome = match evaluate(evaluator.clone()).await {
                Ok(outcome) => outcome,
                Err(error) => {
                    result = Err(error);
                    break;
                }
            };
            let state = evaluator.snapshot_state().await;
            let after_rows = match state_to_rows(&state) {
                Ok(rows) => rows,
                Err(error) => {
                    result = Err(sql_store_error(error));
                    break;
                }
            };
            #[cfg(test)]
            if self.conflict_once.swap(false, Ordering::SeqCst) {
                continue;
            }
            let request_id = Uuid::now_v7().to_string();
            let committed = match self
                .sql
                .commit_scoped_diff(
                    loaded.clock,
                    scope.strict_tick_cas,
                    logical_tick,
                    state.ingest_catalog_epoch,
                    &loaded.rows,
                    &after_rows,
                    &scope.guarded_read_keys,
                    request_id,
                )
                .await
            {
                Ok(committed) => committed,
                Err(error) => {
                    result = Err(scoped_sql_error(operation, "commit_scoped_diff", error));
                    break;
                }
            };
            match committed {
                SqlCommitOutcome::Applied(new_clock) => {
                    let event = crate::MetaRootChangeEvent {
                        operation: operation.to_owned(),
                        logical_tick: new_clock.logical_tick,
                    };
                    let _ = self.local_root_tx.send(event);
                    if self.root_notifications {
                        let payload = serde_json::json!({
                            "operation": operation,
                            "logical_tick": new_clock.logical_tick,
                        })
                        .to_string()
                        .into_bytes();
                        // Best-effort zero-consensus QUIC ephemeral wakeup (v0.55.2).
                        let _ = self
                            .sql
                            .kv()
                            .ephemeral_publish(META_ROOT_CHANGED_TOPIC, payload)
                            .await;
                    }
                    result = Ok(outcome);
                    break;
                }
                SqlCommitOutcome::Conflict => {
                    let backoff_ms = (attempt as u64 + 1).min(8);
                    tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
                    continue;
                }
            }
        }
        report_diag(operation, false, started);
        result
    }

    fn capabilities(mut capabilities: MetaStoreCapabilities) -> MetaStoreCapabilities {
        let standing = &mut capabilities.standing_runtime_fencing;
        standing.backend_name = "rhiza-kv".into();
        standing.durable_monotonic_owner_epoch = true;
        standing.authoritative_backend_time = false;
        standing.backend_time_source_kind = crate::ROOT_CAS_AUTHORITY_CLOCK_KIND.into();
        standing.backend_time_blocked_reason = "logical_ticks_do_not_measure_elapsed_time".into();
        standing.lease_authority_kind = crate::ROOT_CAS_AUTHORITY_CLOCK_KIND.into();
        standing.lease_expiry_semantics =
            crate::STANDING_RUNTIME_LEASE_EXPIRY_SEMANTICS_OPERATION_DRIVEN_LOGICAL.into();
        standing.bounded_wall_clock_failover = false;
        standing.failover_time_bound_ms = 0;
        standing.multi_writer_fencing_safe = true;
        standing.production_bounded_failover_safe = false;
        standing.production_multi_writer_safe = false;

        capabilities.partition_authority = PartitionAuthorityCapability {
            backend_name: "rhiza-kv".into(),
            authority_clock_kind: crate::ROOT_CAS_AUTHORITY_CLOCK_KIND.into(),
            partition_scoped_authority: true,
            backend_owned_time: true,
            fenced_checkpoint_pointer_publish: true,
            durable_across_restart: true,
            production_safe: false,
        };
        capabilities.relation_ingest = RelationIngestCapability {
            backend_name: "rhiza-kv".into(),
            relation_scoped_authority: true,
            committed_publication_source_cut: true,
            durable_across_restart: true,
        };
        capabilities
    }
}

fn active_view_scope(
    scope: &crate::ActiveViewRegistryScopeV1,
) -> Result<MutationScope, MetaStoreError> {
    Ok(MutationScope::default()
        .key(ACTIVE_VIEW_REGISTRY_HEADS_SECTION, scope)?
        .scope(ACTIVE_VIEW_RECORDS_SECTION, active_view_scope_key(scope)))
}

fn promotion_coverage(
    cut: &IngestSourceCutV1,
    view_generation: u64,
    plan_hash: &str,
) -> RuntimeCheckpointInputCoverageV1 {
    RuntimeCheckpointInputCoverageV1 {
        schema_version: RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1,
        view_generation,
        plan_hash: plan_hash.to_owned(),
        input_catalog_epoch: cut.input_catalog_epoch,
        relations: cut
            .relations
            .iter()
            .map(|r| RuntimeCheckpointRelationCoverageV1 {
                relation_id: r.relation.relation_id.clone(),
                relation_version: r.relation.relation_version.clone(),
                relation_generation: r.relation.relation_generation,
                schema_fingerprint: r.relation.schema_fingerprint.clone(),
                partitions: r
                    .partitions
                    .iter()
                    .map(|p| RuntimeCheckpointPartitionCoverageV1 {
                        stream_id: p.stream_id.clone(),
                        stream_generation: p.stream_generation,
                        partition_id: p.partition_id,
                        partition_generation: p.partition_generation,
                        covered_from_offset_inclusive: p.base_offset_inclusive,
                        processed_offset_exclusive: p.committed_offset_exclusive,
                    })
                    .collect(),
            })
            .collect(),
    }
}

// Creation writes the rows separately, but fenced promotion must update both at once.
fn check_promotion_budget(
    scope: &crate::ActiveViewRegistryScopeV1,
    version: &crate::ActiveViewRecordVersionV1,
    mut control: ViewBootstrapControlV1,
) -> Result<(), MetaStoreError> {
    // Model today's cut again at activation. Reserve 4 KiB for SQL, the head,
    // guards and envelope, plus 8 KiB for fixed pointer fields, cut and key growth.
    // Future coverage is unbounded here; promotion still checks its actual batch.
    const RESERVE: usize = 4 * 1024 + 8 * 1024;
    let encode_error = |e: serde_json::Error| MetaStoreError::Serialization(e.to_string());
    let cut = control
        .activation_cut
        .get_or_insert_with(|| control.bootstrap_cut.clone());
    // Promotion embeds coverage in the plain bootstrap JSON. Count its SQL
    // string escaping too, unless already present or using a no-input proof.
    let coverage_bytes = if control.active_checkpoint.is_some()
        || (cut.relations.is_empty() && control.view_inputs.is_empty())
    {
        0
    } else {
        let coverage = promotion_coverage(cut, control.bootstrap_generation, &control.plan_hash);
        let raw = serde_json::to_string(&coverage).map_err(encode_error)?;
        serde_json::to_vec(&raw).map_err(encode_error)?.len()
    };
    let raw = serde_json::to_string(version).map_err(encode_error)?;
    let active = sql_value_arg(ACTIVE_VIEW_RECORDS_SECTION, &raw).map_err(sql_store_error)?;
    let key = entry_key(&(&control.tenant_id, &control.program_id, &control.view_id))
        .map_err(sql_store_error)?;
    // Serialize the bound arguments, including JSON string escaping. The bootstrap,
    // owner guard and checkpoint guard each bind the same key.
    let args = (
        active,
        serde_json::to_string(&control).map_err(encode_error)?,
        &key,
        &key,
        &key,
        entry_key(scope).map_err(sql_store_error)?,
        entry_key(&(scope, &version.record.view_id)).map_err(sql_store_error)?,
        active_view_scope_key(scope),
    );
    let estimated_bytes =
        serde_json::to_vec(&args).map_err(encode_error)?.len() + coverage_bytes + RESERVE;
    if estimated_bytes > SQL_BATCH_PREFLIGHT_LIMIT_BYTES {
        return Err(MetaStoreError::RhizaMutationTooLarge {
            operation: "create_active_view_record",
            estimated_bytes,
            preflight_limit_bytes: SQL_BATCH_PREFLIGHT_LIMIT_BYTES,
            statement_count: 6, // clock, two guards, registry head, record and bootstrap
        });
    }
    Ok(())
}

fn view_graph_node_key(tenant_id: &str, view_id: &str) -> Result<String, MetaStoreError> {
    serde_json::to_string(&(tenant_id, view_id)).map_err(|e| {
        MetaStoreError::Serialization(format!("failed to encode view graph node key: {e}"))
    })
}

fn decode_view_graph_node_key(raw: &str) -> Result<(String, String), MetaStoreError> {
    serde_json::from_str::<(String, String)>(raw).map_err(|e| {
        MetaStoreError::Serialization(format!("invalid view graph node key {raw:?}: {e}"))
    })
}

fn cypher_escape(input: &str) -> Result<String, MetaStoreError> {
    if input.contains('\0') {
        return Err(MetaStoreError::Serialization(
            "view graph node key must not contain NUL bytes".into(),
        ));
    }
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {
                return Err(MetaStoreError::Serialization(
                    "view graph node key must not contain control characters".into(),
                ));
            }
            c => out.push(c),
        }
    }
    Ok(out)
}

fn report_graph_sync_error(consumer: &str, producer: &str, err: &RhizaKvError) {
    if std::env::var_os("VELORIX_META_DIAGNOSTICS").is_some() {
        eprintln!("meta_graph_sync_skipped consumer={consumer} producer={producer} err={err}");
    }
}

fn rhiza_error(error: RhizaKvError) -> MetaStoreError {
    match error {
        RhizaKvError::Indeterminate { request_id, detail } => {
            MetaStoreError::RhizaIndeterminate { request_id, detail }
        }
        other => MetaStoreError::Rhiza(other.to_string()),
    }
}

fn scoped_sql_error(
    operation: &'static str,
    stage: &'static str,
    error: SqlStoreError,
) -> MetaStoreError {
    match error {
        SqlStoreError::Commit {
            source: RhizaKvError::RequestTooLarge {
                encoded_bytes,
                limit,
                statement_count,
                ..
            },
            ..
        } => MetaStoreError::RhizaMutationTooLarge {
            operation,
            estimated_bytes: encoded_bytes,
            preflight_limit_bytes: limit,
            statement_count,
        },
        // The SDK rejection and rejected receipt already converge on Operation.
        // Do not expose native text, request IDs, SQL or bound values.
        SqlStoreError::Commit {
            source: RhizaKvError::Operation { code, .. },
            statement_count,
            changed_value_json_bytes,
        } if code == "invalid_request" => MetaStoreError::RhizaInvalidRequest {
            operation,
            context: format!(
                "stage=commit_scoped_diff statements={statement_count} changed_value_json_bytes={changed_value_json_bytes}"
            ),
        },
        SqlStoreError::Rhiza(RhizaKvError::Operation { code, .. }) if code == "invalid_request" => {
            MetaStoreError::RhizaInvalidRequest {
                operation,
                context: format!("stage={stage}"),
            }
        }
        other => sql_store_error(other),
    }
}

fn sql_store_error(error: SqlStoreError) -> MetaStoreError {
    match error {
        SqlStoreError::Rhiza(error) | SqlStoreError::Commit { source: error, .. } => {
            rhiza_error(error)
        }
        SqlStoreError::Invalid(detail) => MetaStoreError::Serialization(detail),
    }
}

/// Opt-in one-line-per-operation timing. Unset means no environment lookup cost
/// beyond the `var_os` call and no output.
fn report_diag(operation: &str, cache_hit: bool, started: std::time::Instant) {
    if std::env::var_os("VELORIX_META_DIAGNOSTICS").is_some() {
        eprintln!(
            "meta_diag op={operation} cache={} ms={}",
            if cache_hit { "hit" } else { "miss" },
            started.elapsed().as_millis()
        );
    }
}

impl RhizaKvMetaStore {
    /// Open the store from the canonical `RHIZA_*` process environment with the
    /// private recovery listener already bound. Metadata operations and the
    /// Operator's recovery endpoints then share one native handle, so the
    /// listener is closed by the same `close` that shuts the store down.
    pub async fn open_operator_managed(
        recovery_bind: impl Into<String> + Send + 'static,
    ) -> Result<Self, MetaStoreError> {
        Ok(Self::new(
            RhizaKvStore::open_operator_managed(recovery_bind)
                .await
                .map_err(rhiza_error)?,
        ))
    }

    /// The bound recovery address, if this store started the listener.
    pub fn recovery_address(&self) -> Option<&str> {
        self.sql.recovery_address()
    }

    /// Native local readiness, which a learner reports before it has a quorum.
    pub async fn ready(&self) -> Result<bool, MetaStoreError> {
        self.sql.ready().await.map_err(sql_store_error)
    }

    #[cfg(test)]
    fn force_conflict_once(&self) {
        self.conflict_once.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl MetaStore for RhizaKvMetaStore {
    async fn read_meta_store_capabilities(&self) -> Result<MetaStoreCapabilities, MetaStoreError> {
        let store = InMemoryMetaStore::default();
        store
            .read_meta_store_capabilities()
            .await
            .map(Self::capabilities)
    }

    async fn store_relation_catalog(
        &self,
        catalog: VelorixRelationCatalogV1,
    ) -> Result<StoreRelationCatalogOutcome, MetaStoreError> {
        let key = (
            catalog.relation_schema.relation_id.clone(),
            catalog.relation_schema.relation_version.clone(),
        );
        let scope = MutationScope::default().key("relation_catalogs", &key)?;
        self.mutate_scoped("store_relation_catalog", scope, move |store| {
            let catalog = catalog.clone();
            async move { store.store_relation_catalog(catalog).await }
        })
        .await
    }

    async fn read_relation_catalog(
        &self,
        relation_id: &str,
        relation_version: &str,
    ) -> Result<VelorixRelationCatalogV1, MetaStoreError> {
        let key = (relation_id.to_owned(), relation_version.to_owned());
        let scope = MutationScope::default().key("relation_catalogs", &key)?;
        let relation_id = relation_id.to_owned();
        let relation_version = relation_version.to_owned();
        self.read_scoped("read_relation_catalog", scope, move |store| async move {
            store
                .read_relation_catalog(&relation_id, &relation_version)
                .await
        })
        .await
    }

    async fn read_active_view_registry_snapshot(
        &self,
        request: crate::ActiveViewRegistryReadRequestV1,
    ) -> Result<crate::ActiveViewRegistrySnapshotV1, MetaStoreError> {
        let scope = active_view_scope(&request.scope)?;
        self.read_scoped(
            "read_active_view_registry_snapshot",
            scope,
            move |store| async move { store.read_active_view_registry_snapshot(request).await },
        )
        .await
    }

    async fn create_active_view_record(
        &self,
        request: crate::CreateActiveViewRecordRequestV1,
    ) -> Result<CreateActiveViewRecordOutcomeV1, MetaStoreError> {
        let mut scope = active_view_scope(&request.scope)?;
        let view_id = &request.record.view_id;
        let bootstrap_key = request.record.runtime.as_ref().map(|runtime| {
            let id = &runtime.standing_program_identity;
            (&id.tenant_id, &id.program_id, view_id)
        });
        if let Some(key) = bootstrap_key {
            scope = scope.guarded_key("view_bootstraps", &key)?;
        }
        let request = &request;
        let outcome = self
            .mutate_scoped(
                "create_active_view_record",
                scope,
                move |store| async move {
                    let outcome = store.create_active_view_record(request.clone()).await?;
                    if let (CreateActiveViewRecordOutcomeV1::Created(version), Some(key)) =
                        (&outcome, bootstrap_key)
                    {
                        let (tenant, program, view) = key;
                        if let Some(control) =
                            store.read_view_bootstrap(tenant, program, view).await?
                        {
                            check_promotion_budget(&request.scope, version, control)?;
                        }
                    }
                    Ok(outcome)
                },
            )
            .await?;
        if matches!(outcome, CreateActiveViewRecordOutcomeV1::Created(_)) {
            self.sync_view_dependency_edges(&request.scope, view_id, None)
                .await;
        }
        Ok(outcome)
    }

    async fn compare_exchange_active_view_record(
        &self,
        request: crate::CompareExchangeActiveViewRecordRequestV1,
    ) -> Result<CompareExchangeActiveViewRecordOutcomeV1, MetaStoreError> {
        let mut scope = active_view_scope(&request.scope)?;
        if let Some(owner) = request.owner.as_ref() {
            let owner_key = (
                owner.tenant_id.clone(),
                owner.program_id.clone(),
                owner.view_id.clone(),
            );
            scope = scope
                .strict_tick()
                .guarded_key("standing_runtime_owners", &owner_key)?;
        }
        let registry_scope = request.scope.clone();
        let view_id = request.record.view_id.clone();
        let fallback_tenant = request.scope.namespace.clone();
        let outcome = self
            .mutate_scoped("compare_exchange_active_view_record", scope, move |store| {
                let request = request.clone();
                async move { store.compare_exchange_active_view_record(request).await }
            })
            .await?;
        if matches!(
            outcome,
            CompareExchangeActiveViewRecordOutcomeV1::Updated(_)
        ) {
            self.sync_view_dependency_edges(&registry_scope, &view_id, Some(&fallback_tenant))
                .await;
        }
        Ok(outcome)
    }

    async fn import_active_view_registry(
        &self,
        request: crate::ImportActiveViewRegistryRequestV1,
    ) -> Result<ImportActiveViewRegistryOutcomeV1, MetaStoreError> {
        let scope = active_view_scope(&request.scope)?;
        let registry_scope = request.scope.clone();
        let view_ids: Vec<String> = request.records.iter().map(|r| r.view_id.clone()).collect();
        let outcome = self
            .mutate_scoped("import_active_view_registry", scope, move |store| {
                let request = request.clone();
                async move { store.import_active_view_registry(request).await }
            })
            .await?;
        if matches!(outcome, ImportActiveViewRegistryOutcomeV1::Imported) {
            for view_id in &view_ids {
                self.sync_view_dependency_edges(&registry_scope, view_id, None)
                    .await;
            }
        }
        Ok(outcome)
    }

    async fn promote_view_bootstrap_with_active_view_record(
        &self,
        request: crate::PromoteViewBootstrapWithActiveViewRecordRequestV1,
    ) -> Result<PromoteViewBootstrapOutcome, MetaStoreError> {
        let key = (
            request.bootstrap.tenant_id.clone(),
            request.bootstrap.program_id.clone(),
            request.bootstrap.view_id.clone(),
        );
        let scope = active_view_scope(&request.scope)?
            .strict_tick()
            .guarded_key("standing_runtime_owners", &key)?
            .guarded_key("standing_runtime_checkpoints", &key)?
            .key("view_bootstraps", &key)?;
        let registry_scope = request.scope.clone();
        let view_id = request.record.view_id.clone();
        let fallback_tenant = request.bootstrap.tenant_id.clone();
        let outcome = self
            .mutate_scoped(
                "promote_view_bootstrap_with_active_view_record",
                scope,
                move |store| {
                    let request = request.clone();
                    async move {
                        store
                            .promote_view_bootstrap_with_active_view_record(request)
                            .await
                    }
                },
            )
            .await?;
        if matches!(outcome, PromoteViewBootstrapOutcome::Promoted(_)) {
            self.sync_view_dependency_edges(&registry_scope, &view_id, Some(&fallback_tenant))
                .await;
        }
        Ok(outcome)
    }

    async fn read_demand_metadata_batch(
        &self,
        request: crate::ReadDemandMetadataBatchRequest,
    ) -> Result<crate::ReadDemandMetadataBatchResponse, MetaStoreError> {
        request.validate()?;
        let mut scope = MutationScope::default();
        for lookup in &request.relation_catalogs {
            let key = (lookup.relation_id.clone(), lookup.relation_version.clone());
            scope = scope.key("relation_catalogs", &key)?;
        }
        if let Some(cp) = &request.standing_runtime_checkpoint {
            let key = (
                cp.tenant_id.clone(),
                cp.program_id.clone(),
                cp.view_id.clone(),
            );
            scope = scope.key("standing_runtime_checkpoints", &key)?;
        }
        if let Some(cuts) = &request.source_cuts {
            scope = scope
                .full_section("relation_ingest_reservations")
                .full_section("relation_authority_reservation_keys");
            for rel in &cuts.relations {
                let catalog_key = (rel.relation_id.clone(), rel.relation_version.clone());
                scope = scope.key("relation_catalogs", &catalog_key)?.scope(
                    "relation_authoritative_ingest_publications",
                    relation_pub_scope(&cuts.namespace, &rel.relation_id),
                );
            }
        }
        self.read_scoped(
            "read_demand_metadata_batch",
            scope,
            move |store| async move {
                super::read_demand_metadata_batch_from_state(store, request).await
            },
        )
        .await
    }

    async fn reserve_ingest_range(
        &self,
        reservation: IngestRangeReservation,
    ) -> Result<ReserveIngestRangeOutcome, MetaStoreError> {
        let sp_key = (reservation.stream_id.clone(), reservation.partition_id);
        let scope = MutationScope::default()
            .strict_tick()
            .full_section("view_bootstraps")
            .guarded_key("relation_ingest_reservations", &sp_key)?
            .guarded_key("relation_batch_keys", &reservation.batch_key)?
            .key("ingest_reservations", &sp_key)?
            .key("legacy_batch_keys", &reservation.batch_key)?;
        self.mutate_scoped("reserve_ingest_range", scope, move |store| {
            let reservation = reservation.clone();
            async move { store.reserve_ingest_range(reservation).await }
        })
        .await
    }

    async fn reserve_authoritative_ingest_range(
        &self,
        request: ReserveAuthoritativeIngestRangeRequest,
    ) -> Result<ReserveIngestRangeOutcome, MetaStoreError> {
        let sp_key = (
            request.reservation.stream_id.clone(),
            request.reservation.partition_id,
        );
        let sp_scope = stream_partition_scope(
            &request.reservation.stream_id,
            request.reservation.partition_id,
        );
        let scope = MutationScope::default()
            .strict_tick()
            .guarded_key("partition_authorities", &request.authority.key)?
            .guarded_key("relation_ingest_reservations", &sp_key)?
            .guarded_key("relation_batch_keys", &request.reservation.batch_key)?
            .key("ingest_reservations", &sp_key)?
            .key("legacy_batch_keys", &request.reservation.batch_key)?
            .scope("authoritative_ingest_reservation_keys", sp_scope);
        self.mutate_scoped("reserve_authoritative_ingest_range", scope, move |store| {
            let request = request.clone();
            async move { store.reserve_authoritative_ingest_range(request).await }
        })
        .await
    }

    async fn commit_ingest_range(
        &self,
        reservation: IngestRangeReservation,
    ) -> Result<CommitIngestRangeOutcome, MetaStoreError> {
        let sp_key = (reservation.stream_id.clone(), reservation.partition_id);
        let scope = MutationScope::default()
            .key("ingest_reservations", &sp_key)?
            .key("committed_ingest_batch_keys", &reservation.batch_key)?;
        self.mutate_scoped("commit_ingest_range", scope, move |store| {
            let reservation = reservation.clone();
            async move { store.commit_ingest_range(reservation).await }
        })
        .await
    }

    async fn publish_ingest_reservation(
        &self,
        request: PublishIngestReservationRequest,
    ) -> Result<PublishIngestReservationOutcome, MetaStoreError> {
        let sp_key = (
            request.reservation.stream_id.clone(),
            request.reservation.partition_id,
        );
        let scope = MutationScope::default()
            .strict_tick()
            .guarded_key("partition_authorities", &request.authority.key)?
            .key("authoritative_ingest_publications", &request.request_id)?
            .key(
                "authoritative_ingest_reservation_keys",
                &request.reservation,
            )?
            .key("ingest_reservations", &sp_key)?
            .key(
                "committed_ingest_batch_keys",
                &request.reservation.batch_key,
            )?;
        self.mutate_scoped("publish_ingest_reservation", scope, move |store| {
            let request = request.clone();
            async move { store.publish_ingest_reservation(request).await }
        })
        .await
    }

    async fn read_authoritative_ingest_publication(
        &self,
        request_id: &str,
    ) -> Result<Option<AuthoritativeIngestPublication>, MetaStoreError> {
        let req_id = request_id.to_owned();
        let scope = MutationScope::default().key("authoritative_ingest_publications", &req_id)?;
        self.read_scoped(
            "read_authoritative_ingest_publication",
            scope,
            move |store| async move { store.read_authoritative_ingest_publication(&req_id).await },
        )
        .await
    }

    async fn list_authoritative_ingest_publications(
        &self,
        key: &PartitionAuthorityKey,
    ) -> Result<Vec<AuthoritativeIngestPublication>, MetaStoreError> {
        let key = key.clone();
        let scope = MutationScope::default().scope(
            "authoritative_ingest_publications",
            view_pub_scope(
                &key.namespace,
                &key.view_id,
                &key.stream_id,
                key.partition_id,
            ),
        );
        self.read_scoped(
            "list_authoritative_ingest_publications",
            scope,
            move |store| async move { store.list_authoritative_ingest_publications(&key).await },
        )
        .await
    }

    async fn commit_ingest_ranges(
        &self,
        reservations: Vec<IngestRangeReservation>,
    ) -> Result<Vec<CommitIngestRangeOutcome>, MetaStoreError> {
        let mut scope = MutationScope::default();
        for r in &reservations {
            let sp_key = (r.stream_id.clone(), r.partition_id);
            scope = scope
                .key("ingest_reservations", &sp_key)?
                .key("committed_ingest_batch_keys", &r.batch_key)?;
        }
        self.mutate_scoped("commit_ingest_ranges", scope, move |store| {
            let reservations = reservations.clone();
            async move { store.commit_ingest_ranges(reservations).await }
        })
        .await
    }

    async fn capture_ingest_source_cut(
        &self,
        request: CaptureIngestSourceCutRequest,
    ) -> Result<IngestSourceCutV1, MetaStoreError> {
        let scope = MutationScope::default()
            .full_section("ingest_reservations")
            .full_section("committed_ingest_batch_keys");
        self.read_scoped(
            "capture_ingest_source_cut",
            scope,
            move |store| async move { store.capture_ingest_source_cut(request).await },
        )
        .await
    }

    async fn read_relation_ingest_capability(
        &self,
    ) -> Result<RelationIngestCapability, MetaStoreError> {
        Ok(RelationIngestCapability {
            backend_name: "rhiza-kv".into(),
            relation_scoped_authority: true,
            committed_publication_source_cut: true,
            durable_across_restart: true,
        })
    }

    async fn capture_relation_ingest_source_cut(
        &self,
        request: CaptureRelationIngestSourceCutRequest,
    ) -> Result<RelationIngestSourceCutV1, MetaStoreError> {
        let scope = MutationScope::default().scope(
            "relation_authoritative_ingest_publications",
            relation_pub_scope(&request.authority.namespace, &request.authority.relation_id),
        );
        self.read_scoped(
            "capture_relation_ingest_source_cut",
            scope,
            move |store| async move { store.capture_relation_ingest_source_cut(request).await },
        )
        .await
    }

    async fn capture_relation_ingest_source_cuts(
        &self,
        request: CaptureRelationIngestSourceCutsRequest,
    ) -> Result<Vec<RelationIngestSourceIdentityCutV1>, MetaStoreError> {
        let mut scope = MutationScope::default()
            .full_section("relation_ingest_reservations")
            .full_section("relation_authority_reservation_keys");
        for rel in &request.relations {
            scope = scope.scope(
                "relation_authoritative_ingest_publications",
                relation_pub_scope(&request.namespace, &rel.relation_id),
            );
        }
        self.read_scoped(
            "capture_relation_ingest_source_cuts",
            scope,
            move |store| async move { store.capture_relation_ingest_source_cuts(request).await },
        )
        .await
    }

    async fn begin_view_bootstrap(
        &self,
        request: BeginViewBootstrapRequest,
    ) -> Result<BeginViewBootstrapOutcome, MetaStoreError> {
        let key = (
            request.tenant_id.clone(),
            request.program_id.clone(),
            request.view_id.clone(),
        );
        let scope = MutationScope::default()
            .strict_tick()
            .key("view_bootstraps", &key)?
            .key("view_dependency_graph_revisions", &request.tenant_id)?
            .full_section("ingest_reservations")
            .full_section("committed_ingest_batch_keys");
        self.mutate_scoped("begin_view_bootstrap", scope, move |store| {
            let request = request.clone();
            async move { store.begin_view_bootstrap(request).await }
        })
        .await
    }

    async fn read_view_bootstrap(
        &self,
        tenant_id: &str,
        program_id: &str,
        view_id: &str,
    ) -> Result<Option<ViewBootstrapControlV1>, MetaStoreError> {
        let key = (
            tenant_id.to_owned(),
            program_id.to_owned(),
            view_id.to_owned(),
        );
        let scope = MutationScope::default().key("view_bootstraps", &key)?;
        let tenant_id = tenant_id.to_owned();
        let program_id = program_id.to_owned();
        let view_id = view_id.to_owned();
        self.read_scoped("read_view_bootstrap", scope, move |store| async move {
            store
                .read_view_bootstrap(&tenant_id, &program_id, &view_id)
                .await
        })
        .await
    }

    async fn fix_view_bootstrap_activation_cut(
        &self,
        request: FixViewBootstrapActivationCutRequest,
    ) -> Result<FixViewBootstrapActivationCutOutcome, MetaStoreError> {
        let key = (
            request.tenant_id.clone(),
            request.program_id.clone(),
            request.view_id.clone(),
        );
        let scope = MutationScope::default()
            .strict_tick()
            .guarded_key("standing_runtime_owners", &key)?
            .guarded_key("standing_runtime_checkpoints", &key)?
            .key("view_bootstraps", &key)?
            .full_section("ingest_reservations")
            .full_section("committed_ingest_batch_keys");
        self.mutate_scoped("fix_view_bootstrap_activation_cut", scope, move |store| {
            let request = request.clone();
            async move { store.fix_view_bootstrap_activation_cut(request).await }
        })
        .await
    }

    async fn promote_view_bootstrap(
        &self,
        request: PromoteViewBootstrapRequest,
    ) -> Result<PromoteViewBootstrapOutcome, MetaStoreError> {
        let key = (
            request.tenant_id.clone(),
            request.program_id.clone(),
            request.view_id.clone(),
        );
        let scope = MutationScope::default()
            .strict_tick()
            .guarded_key("standing_runtime_owners", &key)?
            .guarded_key("standing_runtime_checkpoints", &key)?
            .key("view_bootstraps", &key)?;
        self.mutate_scoped("promote_view_bootstrap", scope, move |store| {
            let request = request.clone();
            async move { store.promote_view_bootstrap(request).await }
        })
        .await
    }

    async fn acquire_standing_runtime_owner(
        &self,
        request: AcquireStandingRuntimeOwnerRequest,
    ) -> Result<AcquireStandingRuntimeOwnerOutcome, MetaStoreError> {
        let key = (
            request.tenant_id.clone(),
            request.program_id.clone(),
            request.view_id.clone(),
        );
        let scope = MutationScope::default()
            .strict_tick()
            .key("standing_runtime_owners", &key)?;
        self.mutate_scoped("acquire_standing_runtime_owner", scope, move |store| {
            let request = request.clone();
            async move { store.acquire_standing_runtime_owner(request).await }
        })
        .await
    }

    async fn acquire_standing_runtime_owner_with_endpoint(
        &self,
        request: AcquireStandingRuntimeOwnerRequest,
        owner_endpoint: String,
    ) -> Result<AcquireStandingRuntimeOwnerOutcome, MetaStoreError> {
        let key = (
            request.tenant_id.clone(),
            request.program_id.clone(),
            request.view_id.clone(),
        );
        let scope = MutationScope::default()
            .strict_tick()
            .key("standing_runtime_owners", &key)?;
        self.mutate_scoped(
            "acquire_standing_runtime_owner_with_endpoint",
            scope,
            move |store| {
                let request = request.clone();
                let owner_endpoint = owner_endpoint.clone();
                async move {
                    store
                        .acquire_standing_runtime_owner_with_endpoint(request, owner_endpoint)
                        .await
                }
            },
        )
        .await
    }

    async fn renew_standing_runtime_owner(
        &self,
        owner: StandingRuntimeOwnerToken,
        ttl_ms: u64,
    ) -> Result<StandingRuntimeOwnerClaim, MetaStoreError> {
        let key = (
            owner.tenant_id.clone(),
            owner.program_id.clone(),
            owner.view_id.clone(),
        );
        let scope = MutationScope::default()
            .strict_tick()
            .key("standing_runtime_owners", &key)?;
        self.mutate_scoped("renew_standing_runtime_owner", scope, move |store| {
            let owner = owner.clone();
            async move { store.renew_standing_runtime_owner(owner, ttl_ms).await }
        })
        .await
    }

    async fn reacquire_standing_runtime_owner(
        &self,
        request: ReacquireStandingRuntimeOwnerRequest,
    ) -> Result<AcquireStandingRuntimeOwnerOutcome, MetaStoreError> {
        let key = (
            request.expected_current.tenant_id.clone(),
            request.expected_current.program_id.clone(),
            request.expected_current.view_id.clone(),
        );
        let scope = MutationScope::default()
            .strict_tick()
            .key("standing_runtime_owners", &key)?;
        self.mutate_scoped("reacquire_standing_runtime_owner", scope, move |store| {
            let request = request.clone();
            async move { store.reacquire_standing_runtime_owner(request).await }
        })
        .await
    }

    async fn read_standing_runtime_owner(
        &self,
        tenant_id: &str,
        program_id: &str,
        view_id: &str,
    ) -> Result<Option<StandingRuntimeOwnerClaim>, MetaStoreError> {
        let key = (
            tenant_id.to_owned(),
            program_id.to_owned(),
            view_id.to_owned(),
        );
        let scope = MutationScope::default().key("standing_runtime_owners", &key)?;
        let tenant_id = tenant_id.to_owned();
        let program_id = program_id.to_owned();
        let view_id = view_id.to_owned();
        self.read_scoped(
            "read_standing_runtime_owner",
            scope,
            move |store| async move {
                store
                    .read_standing_runtime_owner(&tenant_id, &program_id, &view_id)
                    .await
            },
        )
        .await
    }

    async fn publish_standing_runtime_checkpoint(
        &self,
        request: PublishStandingRuntimeCheckpointRequest,
    ) -> Result<PublishStandingRuntimeCheckpointOutcome, MetaStoreError> {
        let key = (
            request.candidate.tenant_id.clone(),
            request.candidate.program_id.clone(),
            request.candidate.view_id.clone(),
        );
        let mut scope = MutationScope::default()
            .strict_tick()
            .guarded_key("standing_runtime_owners", &key)?
            .guarded_key("view_bootstraps", &key)?
            .key("standing_runtime_checkpoints", &key)?;
        if let Some(expected_cuts) = request.expected_relation_source_cuts.as_deref() {
            // Strict tick CAS guarantees linearizable snapshot isolation for
            // source-cut verification across concurrent ingest publications.
            scope = scope
                .full_section("relation_ingest_reservations")
                .full_section("relation_authority_reservation_keys");
            for entry in expected_cuts {
                scope = scope.scope(
                    "relation_authoritative_ingest_publications",
                    relation_pub_scope(&entry.cut.namespace, &entry.relation.relation_id),
                );
            }
        }
        self.mutate_scoped("publish_standing_runtime_checkpoint", scope, move |store| {
            let request = request.clone();
            async move { store.publish_standing_runtime_checkpoint(request).await }
        })
        .await
    }

    async fn read_standing_runtime_checkpoint(
        &self,
        tenant_id: &str,
        program_id: &str,
        view_id: &str,
    ) -> Result<Option<StandingRuntimeCheckpointPointer>, MetaStoreError> {
        let key = (
            tenant_id.to_owned(),
            program_id.to_owned(),
            view_id.to_owned(),
        );
        let scope = MutationScope::default().key("standing_runtime_checkpoints", &key)?;
        let tenant_id = tenant_id.to_owned();
        let program_id = program_id.to_owned();
        let view_id = view_id.to_owned();
        self.read_scoped(
            "read_standing_runtime_checkpoint",
            scope,
            move |store| async move {
                store
                    .read_standing_runtime_checkpoint(&tenant_id, &program_id, &view_id)
                    .await
            },
        )
        .await
    }

    async fn read_partition_authority_capability(
        &self,
    ) -> Result<PartitionAuthorityCapability, MetaStoreError> {
        let store = InMemoryMetaStore::default();
        let mut capability = store.read_partition_authority_capability().await?;
        capability.backend_name = "rhiza-kv".into();
        capability.backend_owned_time = false;
        capability.durable_across_restart = true;
        capability.production_safe = false;
        Ok(capability)
    }

    async fn acquire_partition_authority(
        &self,
        request: AcquirePartitionAuthorityRequest,
    ) -> Result<AcquirePartitionAuthorityOutcome, MetaStoreError> {
        let scope = MutationScope::default()
            .strict_tick()
            .key("partition_authorities", &request.key)?;
        self.mutate_scoped("acquire_partition_authority", scope, move |store| {
            let request = request.clone();
            async move { store.acquire_partition_authority(request).await }
        })
        .await
    }

    async fn read_partition_authority(
        &self,
        key: &PartitionAuthorityKey,
    ) -> Result<Option<PartitionAuthorityToken>, MetaStoreError> {
        let key = key.clone();
        let scope = MutationScope::default().key("partition_authorities", &key)?;
        self.read_scoped("read_partition_authority", scope, move |store| async move {
            store.read_partition_authority(&key).await
        })
        .await
    }

    async fn acquire_relation_partition_authority(
        &self,
        request: AcquireRelationPartitionAuthorityRequest,
    ) -> Result<AcquireRelationPartitionAuthorityOutcome, MetaStoreError> {
        let scope = MutationScope::default()
            .strict_tick()
            .key("relation_partition_authorities", &request.key)?;
        self.mutate_scoped(
            "acquire_relation_partition_authority",
            scope,
            move |store| {
                let request = request.clone();
                async move { store.acquire_relation_partition_authority(request).await }
            },
        )
        .await
    }

    async fn reacquire_relation_partition_authority(
        &self,
        request: AcquireRelationPartitionAuthorityRequest,
    ) -> Result<AcquireRelationPartitionAuthorityOutcome, MetaStoreError> {
        let scope = MutationScope::default()
            .strict_tick()
            .key("relation_partition_authorities", &request.key)?;
        self.mutate_scoped(
            "reacquire_relation_partition_authority",
            scope,
            move |store| {
                let request = request.clone();
                async move { store.reacquire_relation_partition_authority(request).await }
            },
        )
        .await
    }

    async fn read_relation_partition_authority(
        &self,
        key: &RelationPartitionAuthorityKey,
    ) -> Result<Option<RelationPartitionAuthorityToken>, MetaStoreError> {
        let key = key.clone();
        let scope = MutationScope::default().key("relation_partition_authorities", &key)?;
        self.read_scoped(
            "read_relation_partition_authority",
            scope,
            move |store| async move { store.read_relation_partition_authority(&key).await },
        )
        .await
    }

    async fn reserve_relation_authoritative_ingest_range(
        &self,
        request: ReserveRelationAuthoritativeIngestRangeRequest,
    ) -> Result<ReserveIngestRangeOutcome, MetaStoreError> {
        let sp_key = (
            request.reservation.stream_id.clone(),
            request.reservation.partition_id,
        );
        let sp_scope = stream_partition_scope(
            &request.reservation.stream_id,
            request.reservation.partition_id,
        );
        let scope = MutationScope::default()
            .strict_tick()
            .guarded_key("relation_partition_authorities", &request.authority.key)?
            .guarded_key("ingest_reservations", &sp_key)?
            .guarded_key("legacy_batch_keys", &request.reservation.batch_key)?
            .key("relation_ingest_reservations", &sp_key)?
            .key("relation_batch_keys", &request.reservation.batch_key)?
            .scope("relation_authority_reservation_keys", sp_scope.clone())
            .scope("relation_reservation_publications", sp_scope)
            .scope(
                "relation_authoritative_ingest_publications",
                relation_pub_scope(
                    &request.authority.key.namespace,
                    &request.authority.key.relation_id,
                ),
            );
        self.mutate_scoped(
            "reserve_relation_authoritative_ingest_range",
            scope,
            move |store| {
                let request = request.clone();
                async move {
                    store
                        .reserve_relation_authoritative_ingest_range(request)
                        .await
                }
            },
        )
        .await
    }

    async fn publish_relation_ingest_reservation(
        &self,
        request: PublishRelationIngestReservationRequest,
    ) -> Result<PublishIngestReservationOutcome, MetaStoreError> {
        let scope = MutationScope::default()
            .strict_tick()
            .guarded_key("relation_partition_authorities", &request.authority.key)?
            .key(
                "relation_authoritative_ingest_publications",
                &request.request_id,
            )?
            .key("relation_reservation_publications", &request.reservation)?
            .key("relation_authority_reservation_keys", &request.reservation)?
            .key("relation_batch_keys", &request.reservation.batch_key)?;
        self.mutate_scoped("publish_relation_ingest_reservation", scope, move |store| {
            let request = request.clone();
            async move { store.publish_relation_ingest_reservation(request).await }
        })
        .await
    }

    async fn read_relation_authoritative_ingest_publication(
        &self,
        request_id: &str,
    ) -> Result<Option<RelationAuthoritativeIngestPublication>, MetaStoreError> {
        let req_id = request_id.to_owned();
        let scope =
            MutationScope::default().key("relation_authoritative_ingest_publications", &req_id)?;
        self.read_scoped(
            "read_relation_authoritative_ingest_publication",
            scope,
            move |store| async move {
                store
                    .read_relation_authoritative_ingest_publication(&req_id)
                    .await
            },
        )
        .await
    }

    async fn list_relation_authoritative_ingest_publications(
        &self,
        key: &RelationPartitionAuthorityKey,
    ) -> Result<Vec<RelationAuthoritativeIngestPublication>, MetaStoreError> {
        let key = key.clone();
        let scope = MutationScope::default().scope(
            "relation_authoritative_ingest_publications",
            relation_pub_scope(&key.namespace, &key.relation_id),
        );
        self.read_scoped(
            "list_relation_authoritative_ingest_publications",
            scope,
            move |store| async move {
                store
                    .list_relation_authoritative_ingest_publications(&key)
                    .await
            },
        )
        .await
    }

    async fn publish_partition_checkpoint_pointer(
        &self,
        request: PublishPartitionCheckpointPointerRequest,
    ) -> Result<PublishPartitionCheckpointPointerOutcome, MetaStoreError> {
        let scope = MutationScope::default()
            .strict_tick()
            .guarded_key("partition_authorities", &request.candidate.key)?
            .key("partition_checkpoint_pointers", &request.candidate.key)?;
        self.mutate_scoped(
            "publish_partition_checkpoint_pointer",
            scope,
            move |store| {
                let request = request.clone();
                async move { store.publish_partition_checkpoint_pointer(request).await }
            },
        )
        .await
    }

    async fn read_partition_checkpoint_pointer(
        &self,
        key: &PartitionAuthorityKey,
    ) -> Result<Option<PartitionCheckpointPointer>, MetaStoreError> {
        let key = key.clone();
        let scope = MutationScope::default().key("partition_checkpoint_pointers", &key)?;
        self.read_scoped(
            "read_partition_checkpoint_pointer",
            scope,
            move |store| async move { store.read_partition_checkpoint_pointer(&key).await },
        )
        .await
    }

    async fn read_view_dependency_graph_revision(
        &self,
        tenant_id: &str,
    ) -> Result<u64, MetaStoreError> {
        let tenant = tenant_id.to_owned();
        let scope = MutationScope::default().key("view_dependency_graph_revisions", &tenant)?;
        self.read_scoped(
            "read_view_dependency_graph_revision",
            scope,
            move |store| async move { store.read_view_dependency_graph_revision(&tenant).await },
        )
        .await
    }

    /// Dual zero-consensus wakeup stream combining:
    /// - Rhiza QUIC ephemeral pub/sub (`META_ROOT_CHANGED_TOPIC`) for fast
    ///   cross-node wakeup.
    /// - Rhiza `watch_tables` on `velorix_meta_clock` & `velorix_meta_entries`
    ///   so local commits always wake subscribers even without ephemeral hints.
    /// - In-process broadcast + 50ms local SQLite tick fallback when managed
    ///   `rhizadb 0.55.2` returns `handle_exhausted` for native subscriptions.
    async fn subscribe_root_changes(
        &self,
    ) -> Result<mpsc::Receiver<crate::MetaRootChangeEvent>, MetaStoreError> {
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let (tx, rx) = mpsc::channel(64);
        if *shutdown_rx.borrow() {
            return Ok(rx);
        }
        let mut ephemeral = self.subscribe_ephemeral_root_hints(64).await.ok();
        let mut tables = self
            .watch_tables(
                vec![
                    VELORIX_META_CLOCK_TABLE.into(),
                    VELORIX_META_ENTRIES_TABLE.into(),
                ],
                64,
            )
            .await
            .ok();
        let mut local_rx = self.local_root_tx.subscribe();
        let sql = self.sql.clone();
        let initial_tick = if tables.is_none() {
            sql.clock_local_tick().await.ok().flatten().unwrap_or(0)
        } else {
            0
        };
        tokio::spawn(async move {
            let mut last_tick = initial_tick;
            let mut poll = tokio::time::interval(std::time::Duration::from_millis(50));
            poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                if tx.is_closed() || *shutdown_rx.borrow() {
                    break;
                }
                let use_poll = tables.is_none();
                let use_eph = ephemeral.is_some();
                let use_tbl = tables.is_some();
                tokio::select! {
                    _ = tx.closed() => break,
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    msg = async {
                        match ephemeral.as_mut() {
                            Some(s) => s.recv().await,
                            None => std::future::pending().await,
                        }
                    }, if use_eph => {
                        match msg {
                            Some(bytes) => {
                                if let Ok(event) =
                                    serde_json::from_slice::<crate::MetaRootChangeEvent>(&bytes)
                                {
                                    last_tick = last_tick.max(event.logical_tick);
                                    if tx.send(event).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            None => ephemeral = None,
                        }
                    }
                    tip = async {
                        match tables.as_mut() {
                            Some(s) => s.recv().await,
                            None => std::future::pending().await,
                        }
                    }, if use_tbl => {
                        match tip {
                            Some(_tip_slot) => {
                                let tick = sql.clock_local_tick().await.ok().flatten().unwrap_or(0);
                                last_tick = last_tick.max(tick);
                                let event = crate::MetaRootChangeEvent {
                                    operation: "rhiza_table_commit".into(),
                                    logical_tick: tick,
                                };
                                if tx.send(event).await.is_err() {
                                    break;
                                }
                            }
                            None => tables = None,
                        }
                    }
                    local = local_rx.recv(), if use_poll => {
                        match local {
                            Ok(event) => {
                                last_tick = last_tick.max(event.logical_tick);
                                if tx.send(event).await.is_err() {
                                    break;
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                let tick = sql.clock_local_tick().await.ok().flatten().unwrap_or(last_tick);
                                last_tick = last_tick.max(tick);
                                let event = crate::MetaRootChangeEvent {
                                    operation: "rhiza_local_lagged".into(),
                                    logical_tick: tick,
                                };
                                if tx.send(event).await.is_err() {
                                    break;
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    _ = poll.tick(), if use_poll => {
                        if let Ok(Some(tick)) = sql.clock_local_tick().await {
                            if tick > last_tick {
                                last_tick = tick;
                                let event = crate::MetaRootChangeEvent {
                                    operation: "rhiza_local_tick_advance".into(),
                                    logical_tick: tick,
                                };
                                if tx.send(event).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        });
        Ok(rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{StoreRelationCatalogOutcome, VelorixRelationCatalogV1};
    use velorix_core::relation::{
        ArrowPhysicalTypeV1, DataFusionRegistrationModeV1, DataFusionRegistrationV1,
        IncrementalAdapterBindingV1, IncrementalRelationBindingV1, RelationColumnV1,
        RelationOperationV1, RelationSemanticRoleV1, SchemaFingerprintV1, VelorixLogicalTypeV1,
        VelorixRelationSchemaV1, VelorixRelationSourceV1,
        CATALOG_SINGLE_KEY_SUM_COUNT_INCREMENTAL_ADAPTER_ID, RELATION_SCHEMA_VERSION_V1,
    };

    fn catalog(version: &str) -> VelorixRelationCatalogV1 {
        catalog_named("orders", version)
    }

    fn catalog_named(relation_id: &str, version: &str) -> VelorixRelationCatalogV1 {
        let relation_schema = VelorixRelationSchemaV1 {
            relation_id: relation_id.into(),
            relation_name: relation_id.into(),
            relation_version: version.into(),
            columns: vec![
                RelationColumnV1 {
                    column_id: "account_id".into(),
                    name: "account_id".into(),
                    logical_type: VelorixLogicalTypeV1::Utf8,
                    physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                    nullable: false,
                    ordinal: 0,
                    semantic_role: RelationSemanticRoleV1::PrimaryKey,
                },
                RelationColumnV1 {
                    column_id: "amount".into(),
                    name: "amount".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 1,
                    semantic_role: RelationSemanticRoleV1::Value,
                },
                RelationColumnV1 {
                    column_id: "weight".into(),
                    name: "weight".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 2,
                    semantic_role: RelationSemanticRoleV1::Weight,
                },
            ],
            primary_key_column_ids: vec!["account_id".into()],
            weight_column_id: "weight".into(),
            allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
            event_time_column_id: None,
        };
        let schema_fingerprint =
            SchemaFingerprintV1::for_relation_schema(&relation_schema).unwrap();
        VelorixRelationCatalogV1 {
            relation_source: VelorixRelationSourceV1::SourceRelation,
            schema_version: RELATION_SCHEMA_VERSION_V1,
            relation_schema,
            schema_fingerprint: schema_fingerprint.clone(),
            datafusion_registration: DataFusionRegistrationV1 {
                mode: DataFusionRegistrationModeV1::View,
                name: relation_id.into(),
            },
            incremental_relation: IncrementalRelationBindingV1 {
                relation_id: relation_id.into(),
                schema_fingerprint,
            },
            incremental_adapter: IncrementalAdapterBindingV1 {
                adapter_id: CATALOG_SINGLE_KEY_SUM_COUNT_INCREMENTAL_ADAPTER_ID.into(),
            },
        }
    }

    async fn store() -> (tempfile::TempDir, RhizaKvMetaStore) {
        let directory = tempfile::tempdir().unwrap();
        let store = RhizaKvMetaStore::open_config(
            rhizadb::Config::new(directory.path())
                .node_id("meta-scoped")
                .local(),
        )
        .await
        .unwrap();
        (directory, store)
    }

    #[test]
    fn opaque_commit_rejection_reports_only_operation_and_sizes() {
        let operation = "create_active_view_record";
        let error = scoped_sql_error(
            operation,
            "commit_scoped_diff",
            SqlStoreError::Commit {
                source: RhizaKvError::Operation {
                    code: "invalid_request".into(),
                    message: "private SQL and bound values".into(),
                },
                statement_count: 3,
                changed_value_json_bytes: 66_350,
            },
        );
        let status = crate::meta_status(error);
        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(status.details().is_empty());
        let remote = crate::view_mutation_error(operation, status);
        let message = remote.to_string();
        assert!(matches!(remote, MetaStoreError::Remote(_)));
        assert!(message.contains("invalid_request"));
        assert!(message.contains("op=create_active_view_record"));
        assert!(message.contains("changed_value_json_bytes=66350"));
        assert!(!message.contains("private"));
        assert!(!message.contains("preflight"));
    }

    #[tokio::test]
    async fn scoped_reads_and_demand_batch_pin_one_clock_without_full_scan() {
        let (_directory, store) = store().await;
        let relation_catalog = catalog("v1");
        store
            .store_relation_catalog(relation_catalog.clone())
            .await
            .unwrap();
        let source_cut_request = crate::CaptureRelationIngestSourceCutsRequest {
            namespace: "default".into(),
            relations: vec![crate::IngestSourceRelationIdentityV1 {
                relation_id: "orders".into(),
                relation_version: "v1".into(),
                relation_generation: crate::INGEST_SOURCE_IDENTITY_GENERATION_V1,
                schema_fingerprint: relation_catalog.schema_fingerprint.to_string(),
            }],
        };
        let request = crate::ReadDemandMetadataBatchRequest {
            source_cuts: Some(source_cut_request.clone()),
            relation_catalogs: vec![crate::DemandRelationCatalogLookup {
                relation_id: "orders".into(),
                relation_version: "v1".into(),
            }],
            standing_runtime_checkpoint: Some(crate::DemandStandingRuntimeCheckpointLookup {
                tenant_id: "tenant".into(),
                program_id: "program".into(),
                view_id: "view".into(),
            }),
        };

        store.sql.reset_get_calls();
        store
            .capture_relation_ingest_source_cuts(source_cut_request)
            .await
            .unwrap();
        store.read_relation_catalog("orders", "v1").await.unwrap();
        assert!(store
            .read_standing_runtime_checkpoint("tenant", "program", "view")
            .await
            .unwrap()
            .is_none());
        assert_eq!(store.sql.get_calls(), 3);

        store.sql.reset_get_calls();
        let result = store.read_demand_metadata_batch(request).await.unwrap();
        assert_eq!(store.sql.get_calls(), 1);
        assert_eq!(result.source_cuts.unwrap().len(), 1);
        assert_eq!(result.relation_catalogs, vec![relation_catalog]);
        assert!(result.standing_runtime_checkpoint.is_none());
    }

    #[tokio::test]
    async fn shared_read_evaluation_uses_persisted_partition_logical_clock() {
        let memory = InMemoryMetaStore::default();
        memory.set_partition_authority_clock_for_test(100).await;
        let key = crate::PartitionAuthorityKey {
            namespace: "tenant".into(),
            view_id: "view".into(),
            stream_id: "stream".into(),
            partition_id: 0,
        };
        assert!(matches!(
            memory
                .acquire_partition_authority(crate::AcquirePartitionAuthorityRequest {
                    key: key.clone(),
                    owner_id: "owner".into(),
                    current_token: None,
                    ttl_ms: 10,
                })
                .await
                .unwrap(),
            crate::AcquirePartitionAuthorityOutcome::Acquired(_)
        ));

        let shared =
            InMemoryMetaStore::from_shared_state_for_evaluation(Arc::clone(&memory.inner), 110);
        assert!(shared
            .read_partition_authority(&key)
            .await
            .unwrap()
            .is_some());
        assert!(memory
            .read_partition_authority(&key)
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn parallel_disjoint_writes_and_cross_store_reads_succeed() {
        let directory = tempfile::tempdir().unwrap();
        let kv = RhizaKvStore::open_config(
            rhizadb::Config::new(directory.path())
                .node_id("meta-disjoint")
                .local(),
        )
        .await
        .unwrap();
        let first = RhizaKvMetaStore::new(kv.clone());
        let second = RhizaKvMetaStore::new(kv);
        first.store_relation_catalog(catalog("v1")).await.unwrap();

        let (a, b) = tokio::join!(
            first.store_relation_catalog(catalog_named("customers", "v1")),
            second.store_relation_catalog(catalog_named("events", "v1")),
        );
        assert_eq!(a.unwrap(), StoreRelationCatalogOutcome::Created);
        assert_eq!(b.unwrap(), StoreRelationCatalogOutcome::Created);
        assert_eq!(
            first
                .read_relation_catalog("events", "v1")
                .await
                .unwrap()
                .relation_schema
                .relation_id,
            "events"
        );
        assert_eq!(
            second
                .read_relation_catalog("customers", "v1")
                .await
                .unwrap()
                .relation_schema
                .relation_id,
            "customers"
        );
    }

    #[tokio::test]
    async fn concurrent_cloned_owner_claims_and_renewals_preserve_owner() {
        let (_directory, store) = store().await;
        let request = AcquireStandingRuntimeOwnerRequest {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            owner_id: "owner".into(),
            ttl_ms: 60_000,
        };
        let endpoint = "http://owner.example:8080";
        let initial = store
            .acquire_standing_runtime_owner_with_endpoint(request.clone(), endpoint.into())
            .await
            .unwrap();
        let AcquireStandingRuntimeOwnerOutcome::Acquired(initial) = initial else {
            panic!("initial owner claim was not acquired");
        };
        const CALLERS: usize = 24;
        let barrier = Arc::new(tokio::sync::Barrier::new(CALLERS + 1));
        let mut tasks = Vec::new();
        for index in 0..CALLERS {
            let store = store.clone();
            let barrier = Arc::clone(&barrier);
            let mut request = request.clone();
            let token = initial.token();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                if index % 3 == 0 {
                    return store.renew_standing_runtime_owner(token, 60_000).await;
                }
                let advertised_endpoint = if index % 3 == 1 {
                    endpoint
                } else {
                    request.owner_id = format!("foreign-{index}");
                    "http://foreign.example:8080"
                };
                let outcome = store
                    .acquire_standing_runtime_owner_with_endpoint(
                        request,
                        advertised_endpoint.into(),
                    )
                    .await?;
                match outcome {
                    AcquireStandingRuntimeOwnerOutcome::Renewed(claim) if index % 3 == 1 => {
                        Ok(claim)
                    }
                    AcquireStandingRuntimeOwnerOutcome::Conflict(claim) if index % 3 == 2 => {
                        Ok(claim)
                    }
                    other => panic!("unexpected concurrent owner outcome: {other:?}"),
                }
            }));
        }
        barrier.wait().await;
        for task in tasks {
            let claim = task.await.unwrap().unwrap();
            assert_eq!(claim.owner_id, initial.owner_id);
            assert_eq!(claim.owner_epoch, initial.owner_epoch);
            assert_eq!(claim.owner_endpoint.as_deref(), Some(endpoint));
        }
        let current = store
            .read_standing_runtime_owner("tenant", "program", "view")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.owner_id, initial.owner_id);
        assert_eq!(current.owner_epoch, initial.owner_epoch);
        assert_eq!(current.owner_endpoint.as_deref(), Some(endpoint));
    }

    #[tokio::test]
    async fn conflict_retries_cleanly_without_losing_write() {
        let (_directory, store) = store().await;
        store.store_relation_catalog(catalog("v1")).await.unwrap();
        store.force_conflict_once();
        assert_eq!(
            store.store_relation_catalog(catalog("v2")).await.unwrap(),
            StoreRelationCatalogOutcome::Created
        );
        assert_eq!(
            store.read_relation_catalog("orders", "v2").await.unwrap(),
            catalog("v2")
        );
    }

    #[tokio::test]
    async fn relation_authority_logical_tick_is_cas_serialized_and_restart_stable() {
        async fn logical_clock(store: &RhizaKvMetaStore) -> u64 {
            store.clock().await.unwrap().map_or(0, |c| c.logical_tick)
        }
        let directory = tempfile::tempdir().unwrap();
        let config = || {
            rhizadb::Config::new(directory.path())
                .node_id("logical-clock")
                .local()
        };
        let store = RhizaKvMetaStore::open_config(config()).await.unwrap();
        let key = RelationPartitionAuthorityKey {
            namespace: "default".into(),
            relation_id: "orders".into(),
            stream_id: "orders-stream".into(),
            partition_id: 0,
        };
        let initial_clock = logical_clock(&store).await;
        let request = |current_token| AcquireRelationPartitionAuthorityRequest {
            key: key.clone(),
            owner_id: "writer-a".into(),
            current_token,
            ttl_ms: 100,
        };
        let first = match store
            .acquire_relation_partition_authority(request(None))
            .await
            .unwrap()
        {
            AcquireRelationPartitionAuthorityOutcome::Acquired(token) => token,
            other => panic!("unexpected initial acquire: {other:?}"),
        };
        assert_eq!(logical_clock(&store).await, initial_clock + 1);

        let competing = store
            .acquire_relation_partition_authority(AcquireRelationPartitionAuthorityRequest {
                key: key.clone(),
                owner_id: "writer-b".into(),
                current_token: None,
                ttl_ms: 100,
            })
            .await
            .unwrap();
        assert!(matches!(
            competing,
            AcquireRelationPartitionAuthorityOutcome::Conflict(_)
        ));

        let before_cas_retry = logical_clock(&store).await;
        store.force_conflict_once();
        let renewed = store
            .acquire_relation_partition_authority(request(Some(first.clone())))
            .await
            .unwrap();
        assert!(matches!(
            renewed,
            AcquireRelationPartitionAuthorityOutcome::Renewed(_)
        ));
        assert_eq!(
            logical_clock(&store).await,
            before_cas_retry + 1,
            "the failed CAS candidate must not consume a logical tick"
        );

        let observed = store
            .read_relation_partition_authority(&key)
            .await
            .unwrap()
            .unwrap();
        let (left, right) = tokio::join!(
            store.reacquire_relation_partition_authority(request(Some(observed.clone()))),
            store.reacquire_relation_partition_authority(request(Some(observed.clone()))),
        );
        let outcomes = [left.unwrap(), right.unwrap()];
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| matches!(
                    outcome,
                    AcquireRelationPartitionAuthorityOutcome::Acquired(_)
                ))
                .count(),
            1
        );
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| matches!(
                    outcome,
                    AcquireRelationPartitionAuthorityOutcome::Conflict(_)
                ))
                .count(),
            1
        );
        let current = store
            .read_relation_partition_authority(&key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.owner_epoch, 2);
        let persisted_tick = logical_clock(&store).await;
        drop(store);

        let reopened = RhizaKvMetaStore::open_config(config()).await.unwrap();
        assert_eq!(logical_clock(&reopened).await, persisted_tick);
        assert_eq!(
            reopened
                .read_relation_partition_authority(&key)
                .await
                .unwrap(),
            Some(current)
        );
        assert_eq!(
            logical_clock(&reopened).await,
            persisted_tick,
            "reads do not advance logical time"
        );
        assert_eq!(
            reopened
                .read_meta_store_capabilities()
                .await
                .unwrap()
                .partition_authority
                .authority_clock_kind,
            crate::ROOT_CAS_AUTHORITY_CLOCK_KIND,
        );
    }

    #[tokio::test]
    async fn legacy_three_column_sql_table_migrates_and_backfills_scope_keys() {
        let dir = tempfile::tempdir().unwrap();
        let kv = RhizaKvStore::open_config(
            rhizadb::Config::new(dir.path())
                .node_id("meta-legacy-migrate")
                .local(),
        )
        .await
        .unwrap();
        let cat = catalog("v1");
        let key_json = entry_key(&("orders".to_owned(), "v1".to_owned())).unwrap();
        let val_json = serde_json::to_string(&cat).unwrap();
        let rel_key = RelationPartitionAuthorityKey {
            namespace: "default".into(),
            relation_id: "orders".into(),
            stream_id: "orders-stream".into(),
            partition_id: 0,
        };
        let res_key = IngestRangeReservation {
            stream_id: "orders-stream".into(),
            partition_id: 0,
            start_offset_inclusive: 0,
            end_offset_exclusive: 1,
            batch_key: "batch-legacy-1".into(),
            payload_digest: "sha256:legacy".into(),
            relation_id: "orders".into(),
            relation_version: "v1".into(),
            schema_fingerprint: cat.schema_fingerprint.to_string(),
            writer_epoch: 1,
        };
        let pub_record = crate::RelationAuthoritativeIngestPublication {
            reservation: res_key.clone(),
            authority_key: rel_key.clone(),
            request_id: "req-legacy-1".into(),
            request_digest: "sha256:req-legacy".into(),
            object_key: "v1/ingest/legacy-1".into(),
            object_digest: "sha256:obj-legacy".into(),
        };
        let pub_key_json = entry_key(&"req-legacy-1".to_owned()).unwrap();
        let pub_val_json = serde_json::to_string(&pub_record).unwrap();
        let res_key_json = entry_key(&res_key).unwrap();
        let res_val_json = serde_json::to_string(&"req-legacy-1".to_owned()).unwrap();
        // Seed legacy 3-column v0.7.0 schema directly via Rhiza SQL.
        kv.sql_execute_batch(
            "seed-legacy-schema",
            vec![
                rhizadb::ManagedSqlStatement::new(
                    "CREATE TABLE velorix_meta_clock (\
                        id INTEGER PRIMARY KEY CHECK (id = 1), \
                        generation INTEGER NOT NULL, \
                        logical_tick INTEGER NOT NULL, \
                        ingest_catalog_epoch INTEGER NOT NULL\
                    )",
                ),
                rhizadb::ManagedSqlStatement::new(
                    "CREATE TABLE velorix_meta_entries (\
                        section TEXT NOT NULL, \
                        entry_key TEXT NOT NULL, \
                        value_json TEXT NOT NULL, \
                        PRIMARY KEY (section, entry_key)\
                    )",
                ),
                {
                    let mut s = rhizadb::ManagedSqlStatement::new(
                        "INSERT INTO velorix_meta_clock (id, generation, logical_tick, ingest_catalog_epoch) VALUES (1, 1, 1, 0)",
                    );
                    s.expected_rows_affected = Some(1);
                    s
                },
                {
                    let mut s = rhizadb::ManagedSqlStatement::new(
                        "INSERT INTO velorix_meta_entries (section, entry_key, value_json) VALUES ('relation_catalogs', ?, ?)",
                    );
                    s.args = vec![json!(key_json), json!(val_json)];
                    s.expected_rows_affected = Some(1);
                    s
                },
                {
                    let mut s = rhizadb::ManagedSqlStatement::new(
                        "INSERT INTO velorix_meta_entries (section, entry_key, value_json) VALUES ('relation_authoritative_ingest_publications', ?, ?)",
                    );
                    s.args = vec![json!(pub_key_json), json!(pub_val_json)];
                    s.expected_rows_affected = Some(1);
                    s
                },
                {
                    let mut s = rhizadb::ManagedSqlStatement::new(
                        "INSERT INTO velorix_meta_entries (section, entry_key, value_json) VALUES ('relation_authority_reservation_keys', ?, ?)",
                    );
                    s.args = vec![json!(res_key_json), json!(res_val_json)];
                    s.expected_rows_affected = Some(1);
                    s
                },
            ],
            None,
        )
        .await
        .unwrap();

        let store = RhizaKvMetaStore::new(kv.clone());
        // Scoped read triggers automatic migration from 3 columns to 5 columns
        // and backfills scope_key for indexed sections.
        assert_eq!(
            store.read_relation_catalog("orders", "v1").await.unwrap(),
            cat
        );
        assert_eq!(
            store.store_relation_catalog(catalog("v2")).await.unwrap(),
            StoreRelationCatalogOutcome::Created
        );
        let listed = store
            .list_relation_authoritative_ingest_publications(&rel_key)
            .await
            .unwrap();
        assert_eq!(listed, vec![pub_record.clone()]);

        // Simulate crash between ALTER TABLE and backfill: clear scope_key on
        // the 5-column table and verify a freshly opened store self-heals.
        kv.sql_execute_batch(
            "clear-scope-key-simulate-crash",
            vec![rhizadb::ManagedSqlStatement::new(
                "UPDATE velorix_meta_entries SET scope_key = '' \
                 WHERE section = 'relation_authoritative_ingest_publications'",
            )],
            None,
        )
        .await
        .unwrap();
        let reopened = RhizaKvMetaStore::new(kv);
        // A read-only scoped query must self-heal un-backfilled scope_key = ''
        // rows without requiring an unrelated write first.
        assert_eq!(
            reopened
                .list_relation_authoritative_ingest_publications(&rel_key)
                .await
                .unwrap(),
            vec![pub_record]
        );
    }

    #[tokio::test]
    async fn view_on_view_bootstrap_advances_graph_revision_across_multiple_admissions() {
        let (_dir, store) = store().await;
        let edge = |edge_id: &str| crate::BeginViewDependencyEdgeV1 {
            edge_id: edge_id.into(),
            producer_program_id: "producer".into(),
            producer_view_id: "producer".into(),
            producer_generation: 1,
            producer_plan_hash: "sha256:producer-plan".into(),
            input_relation_id: "producer-output".into(),
            input_relation_version: "v1".into(),
            output_stream_id: "producer-output/v1".into(),
            output_schema_hash: "sha256:output-schema".into(),
            key_descriptor_hash: "sha256:key-descriptor".into(),
            delta_codec_identity: "velorix-published-delta-v1".into(),
            frontier_kind: "producer_commit_epoch".into(),
            bootstrap_cursor: Some(velorix_core::standing_program::CausalViewCursorV1 {
                input_edge: edge_id.into(),
                producer_tenant_id: "default".into(),
                producer_program_id: "producer".into(),
                producer_view_id: "producer".into(),
                producer_generation: 1,
                output_stream: "producer-output/v1".into(),
                output_epoch: 3,
                commit_digest: format!("sha256:{}", "a".repeat(64)),
            }),
        };
        let req = |view_id: &str, expected_rev: u64, edge_id: &str| BeginViewBootstrapRequest {
            tenant_id: "default".into(),
            program_id: view_id.into(),
            view_id: view_id.into(),
            plan_hash: format!("sha256:plan-{view_id}"),
            view_spec_json: format!(r#"{{"view_id":"{view_id}"}}"#).into_bytes(),
            relations: Vec::new(),
            view_inputs: vec![edge(edge_id)],
            expected_graph_revision: expected_rev,
        };

        assert!(matches!(
            store
                .begin_view_bootstrap(req("consumer-1", 0, "edge-1"))
                .await
                .unwrap(),
            BeginViewBootstrapOutcome::Created(_)
        ));
        assert_eq!(
            store
                .read_view_dependency_graph_revision("default")
                .await
                .unwrap(),
            1
        );
        // Second view-on-view admission must see revision 1 and advance to 2.
        assert_eq!(
            store
                .begin_view_bootstrap(req("consumer-2", 0, "edge-2"))
                .await
                .unwrap(),
            BeginViewBootstrapOutcome::Conflict
        );
        assert!(matches!(
            store
                .begin_view_bootstrap(req("consumer-2", 1, "edge-2"))
                .await
                .unwrap(),
            BeginViewBootstrapOutcome::Created(_)
        ));
        assert_eq!(
            store
                .read_view_dependency_graph_revision("default")
                .await
                .unwrap(),
            2
        );
    }

    #[tokio::test]
    async fn demand_metadata_batch_resolves_source_cut_catalogs_without_duplicate_lookup() {
        let (_dir, store) = store().await;
        let relation_catalog = catalog("v1");
        store
            .store_relation_catalog(relation_catalog.clone())
            .await
            .unwrap();
        let request = crate::ReadDemandMetadataBatchRequest {
            source_cuts: Some(crate::CaptureRelationIngestSourceCutsRequest {
                namespace: "default".into(),
                relations: vec![crate::IngestSourceRelationIdentityV1 {
                    relation_id: "orders".into(),
                    relation_version: "v1".into(),
                    relation_generation: crate::INGEST_SOURCE_IDENTITY_GENERATION_V1,
                    schema_fingerprint: relation_catalog.schema_fingerprint.to_string(),
                }],
            }),
            // Intentionally empty: source_cuts must still load its relation catalog.
            relation_catalogs: Vec::new(),
            standing_runtime_checkpoint: None,
        };
        let response = store.read_demand_metadata_batch(request).await.unwrap();
        assert_eq!(response.source_cuts.unwrap().len(), 1);
        assert!(response.relation_catalogs.is_empty());
    }

    #[tokio::test]
    async fn absent_guarded_read_key_rejects_phantom_insert_and_rolls_back_clock() {
        let (_dir, store) = store().await;
        store.store_relation_catalog(catalog("v1")).await.unwrap();
        let clock_before = store.sql.clock().await.unwrap().unwrap();
        let guarded_key = (
            "view_bootstraps".to_owned(),
            entry_key(&("t".to_owned(), "p".to_owned(), "v".to_owned())).unwrap(),
        );
        // Simulate a concurrent insert landing before commit_scoped_diff.
        let mut inserted = std::collections::BTreeMap::new();
        inserted.insert(guarded_key.clone(), r#"{"stub":true}"#.to_owned());
        let outcome = store
            .sql
            .commit_scoped_diff(
                Some(clock_before),
                false,
                clock_before.logical_tick + 1,
                clock_before.ingest_catalog_epoch,
                &std::collections::BTreeMap::new(),
                &inserted,
                &[],
                "phantom-insert",
            )
            .await
            .unwrap();
        assert!(matches!(outcome, SqlCommitOutcome::Applied(_)));
        let clock_after_insert = store.sql.clock().await.unwrap().unwrap();

        // A writer that observed the guarded key as absent must conflict and
        // must not advance velorix_meta_clock.
        let conflict = store
            .sql
            .commit_scoped_diff(
                Some(clock_before),
                false,
                clock_before.logical_tick + 1,
                clock_before.ingest_catalog_epoch,
                &std::collections::BTreeMap::new(),
                &std::collections::BTreeMap::new(),
                &[guarded_key],
                "stale-absent-guard",
            )
            .await
            .unwrap();
        assert_eq!(conflict, SqlCommitOutcome::Conflict);
        assert_eq!(
            store.sql.clock().await.unwrap().unwrap(),
            clock_after_insert
        );
    }

    #[tokio::test]
    async fn watch_tables_delivers_root_changes_without_ephemeral_publish() {
        let dir = tempfile::tempdir().unwrap();
        let store = RhizaKvMetaStore::open_config(
            rhizadb::Config::new(dir.path())
                .node_id("meta-watch-tables-node")
                .local(),
        )
        .await
        .unwrap()
        .with_root_notifications(false);
        let mut sub = MetaStore::subscribe_root_changes(&store).await.unwrap();
        store.store_relation_catalog(catalog("v1")).await.unwrap();
        let committed_tick = store.clock().await.unwrap().unwrap().logical_tick;
        let event = tokio::time::timeout(std::time::Duration::from_secs(5), sub.recv())
            .await
            .expect("watch_tables fallback timed out")
            .expect("root change channel closed");
        assert_eq!(event.operation, "rhiza_table_commit");
        assert_eq!(event.logical_tick, committed_tick);
    }

    #[tokio::test]
    async fn ha_watch_subscriptions_release_all_db_refs_on_shutdown_and_disconnect() {
        let dir = tempfile::tempdir().unwrap();
        let kv = RhizaKvStore::open_config(
            rhizadb::Config::new(dir.path())
                .node_id("meta-ha-shutdown-node")
                .local(),
        )
        .await
        .unwrap();
        let store = RhizaKvMetaStore::new(kv.clone());
        // Simulate two cached API instances watching root changes concurrently.
        let sub1 = MetaStore::subscribe_root_changes(&store).await.unwrap();
        let sub2 = MetaStore::subscribe_root_changes(&store).await.unwrap();
        drop(sub1);
        // Server shutdown signals both forwarder tasks and native blocking loops.
        store.signal_shutdown();
        drop(sub2);
        drop(store);
        kv.close()
            .await
            .expect("all Rhiza DB refs must drain cleanly on graceful shutdown");
    }

    #[tokio::test]
    async fn root_change_notifications_emit_after_applied_meta_commit() {
        let dir = tempfile::tempdir().unwrap();
        let store = RhizaKvMetaStore::open_config(
            rhizadb::Config::new(dir.path())
                .node_id("meta-notify-node")
                .local(),
        )
        .await
        .unwrap();
        let mut sub = store.subscribe_ephemeral_root_hints(8).await.unwrap();
        store.store_relation_catalog(catalog("v1")).await.unwrap();
        let bytes = tokio::time::timeout(std::time::Duration::from_secs(5), sub.recv())
            .await
            .expect("timed out waiting for root-change notification")
            .expect("root-change stream closed");
        let event: crate::MetaRootChangeEvent = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(event.operation, "store_relation_catalog");
        assert!(event.logical_tick >= 1);
    }

    fn runtime_record(
        tenant: &str,
        view_id: &str,
        input_bindings: Vec<velorix_core::view_contract::StandingInputBindingV1>,
    ) -> crate::ActiveMaterializedViewRecord {
        use velorix_core::standing_program::{
            BuiltinRuntimeIdentity, NativeCodePolicy, StandingProgramIdentity,
        };
        use velorix_storage::materialized_view_registry::{
            ActiveMaterializedViewRecord, MaterializedViewExecutionMode,
            MaterializedViewRuntimeBinding,
        };

        let identity = StandingProgramIdentity {
            tenant_id: tenant.into(),
            program_id: view_id.into(),
            view_ids: vec![view_id.into()],
            sql_hash: format!("sha256:{}", "a".repeat(64)),
            input_catalog_hash: format!("sha256:{}", "b".repeat(64)),
            output_schema_hash: format!("sha256:{}", "c".repeat(64)),
            planner_identity: "velorix-logical-view-planner".into(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: "materialized_view_runtime".into(),
                version: "builtin-v1".into(),
            }],
            runtime_capabilities: vec!["materialized_view_runtime".into()],
            runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
            checkpoint_codec_identity: "velorix-materialized-view-state-v1".into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        };
        ActiveMaterializedViewRecord {
            schema_version: 3,
            view_id: view_id.into(),
            spec_hash: format!("sha256:{}", "d".repeat(64)),
            execution_mode: Some(MaterializedViewExecutionMode::StandingRuntime),
            api: None,
            artifact: None,
            runtime: Some(MaterializedViewRuntimeBinding {
                runtime_kind: "materialized_view_runtime".into(),
                runtime_version: "builtin-v1".into(),
                standing_program_identity: identity,
                logical_plan: None,
                published_relations: Vec::new(),
                input_bindings,
            }),
            lifecycle: None,
        }
    }

    #[test]
    fn promotion_budget_counts_checkpoint_coverage_for_every_partition() {
        let scope = crate::ActiveViewRegistryScopeV1 {
            authority_store_id: "store".into(),
            namespace: "orders".into(),
        };
        let version = crate::ActiveViewRecordVersionV1 {
            generation: 1,
            record: runtime_record("tenant", "totals", Vec::new()),
        };
        let cut = |count: u32| IngestSourceCutV1 {
            schema_version: crate::INGEST_SOURCE_CUT_SCHEMA_VERSION_V1,
            input_catalog_epoch: u64::from(count),
            relations: vec![crate::IngestSourceRelationCutV1 {
                relation: crate::IngestSourceRelationIdentityV1 {
                    relation_id: "orders".into(),
                    relation_version: "v1".into(),
                    relation_generation: crate::INGEST_SOURCE_IDENTITY_GENERATION_V1,
                    schema_fingerprint: catalog("v1").schema_fingerprint.to_string(),
                },
                partitions: (0..count)
                    .map(|partition_id| crate::IngestSourcePartitionCutV1 {
                        stream_id: "orders-boot-stream".into(),
                        stream_generation: 1,
                        partition_id,
                        partition_generation: 1,
                        base_offset_inclusive: 0,
                        committed_offset_exclusive: 5,
                    })
                    .collect(),
            }],
        };
        let mut control = ViewBootstrapControlV1 {
            schema_version: crate::VIEW_BOOTSTRAP_CONTROL_SCHEMA_VERSION_V1,
            tenant_id: "tenant".into(),
            program_id: "totals".into(),
            view_id: "totals".into(),
            bootstrap_generation: crate::INITIAL_VIEW_BOOTSTRAP_GENERATION,
            plan_hash: format!("sha256:{}", "a".repeat(64)),
            view_spec_json: br#"{"sql":"SELECT SUM(amount) FROM orders"}"#.to_vec(),
            lifecycle: crate::ViewBootstrapLifecycleV1::Bootstrapping,
            bootstrap_cut: cut(32),
            activation_cut: None,
            active_checkpoint: None,
            view_inputs: Vec::new(),
        };
        check_promotion_budget(&scope, &version, control.clone()).unwrap();

        // Both cuts fit with the reserve, but not the checkpoint's third
        // partition list. A fixed activation cut can also exceed the original.
        let mut fixed = control.clone();
        fixed.activation_cut = Some(cut(200));
        control.bootstrap_cut = cut(160);
        for oversized in [control, fixed] {
            assert!(matches!(
                check_promotion_budget(&scope, &version, oversized),
                Err(MetaStoreError::RhizaMutationTooLarge {
                    operation: "create_active_view_record",
                    estimated_bytes,
                    ..
                }) if estimated_bytes > SQL_BATCH_PREFLIGHT_LIMIT_BYTES
            ));
        }
    }

    #[tokio::test]
    async fn create_checks_combined_promotion_budget_only_for_new_records() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        use sha2::{Digest, Sha256};
        use velorix_storage::materialized_view_registry::MaterializedViewApiMetadata;

        let (_dir, store) = store().await;
        let mut record = runtime_record("tenant", "view", Vec::new());
        let runtime = record.runtime.as_mut().unwrap();
        runtime.standing_program_identity.program_id = "program".into();
        let mut noise = Vec::new();
        for i in 0..1024_u32 {
            noise.extend_from_slice(&Sha256::digest(i.to_le_bytes()));
        }
        record.api = Some(MaterializedViewApiMetadata {
            description: Some(STANDARD.encode(noise)),
            ..Default::default()
        });
        let mut request = crate::CreateActiveViewRecordRequestV1 {
            scope: crate::ActiveViewRegistryScopeV1 {
                authority_store_id: "store".into(),
                namespace: "first".into(),
            },
            record,
        };
        // Both writes fit separately: ~43 KiB of dense metadata and ~48 KiB
        // of uncompressed JSON byte-array data. An existing record can retry.
        let first = store.create_active_view_record(request.clone()).await;
        assert!(matches!(
            first,
            Ok(CreateActiveViewRecordOutcomeV1::Created(_))
        ));
        let bootstrap = BeginViewBootstrapRequest {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            plan_hash: "plan".into(),
            view_spec_json: format!(r#"{{"sql":"{}"}}"#, "x".repeat(12 * 1024)).into_bytes(),
            relations: vec![crate::IngestSourceRelationIdentityV1 {
                relation_id: "orders".into(),
                relation_version: "v1".into(),
                relation_generation: crate::INGEST_SOURCE_IDENTITY_GENERATION_V1,
                schema_fingerprint: catalog("v1").schema_fingerprint.to_string(),
            }],
            view_inputs: Vec::new(),
            expected_graph_revision: 0,
        };
        assert!(matches!(
            store.begin_view_bootstrap(bootstrap).await.unwrap(),
            BeginViewBootstrapOutcome::Created(_)
        ));
        let retry = store.create_active_view_record(request.clone()).await;
        assert!(matches!(
            retry,
            Ok(CreateActiveViewRecordOutcomeV1::Duplicate(_))
        ));

        request.scope.namespace = "second".into();
        let before = store.clock().await.unwrap();
        assert!(matches!(
            store.create_active_view_record(request.clone()).await,
            Err(MetaStoreError::RhizaMutationTooLarge {
                operation: "create_active_view_record",
                estimated_bytes,
                preflight_limit_bytes: SQL_BATCH_PREFLIGHT_LIMIT_BYTES,
                statement_count: 6,
            }) if estimated_bytes > SQL_BATCH_PREFLIGHT_LIMIT_BYTES
        ));
        assert_eq!(store.clock().await.unwrap(), before);
        // No record was installed: both ordinary and compactable metadata fit.
        request.record.api = Some(MaterializedViewApiMetadata::default());
        let ordinary = store.create_active_view_record(request.clone()).await;
        assert!(matches!(
            ordinary,
            Ok(CreateActiveViewRecordOutcomeV1::Created(_))
        ));
        request.scope.namespace = "third".into();
        request.record.api.as_mut().unwrap().description = Some("x".repeat(96 * 1024));
        assert!(matches!(
            store.create_active_view_record(request).await.unwrap(),
            CreateActiveViewRecordOutcomeV1::Created(_)
        ));
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn native_graph_tracks_view_dependencies_and_survives_restart() {
        use velorix_core::view_contract::{
            ColumnSchema, PublishedRelationBindingV1, RelationSchema, SqlDataType,
            StandingInputBindingV1, PUBLISHED_RELATION_BINDING_SCHEMA_VERSION_V1,
            PUBLISHED_RELATION_DELTA_CODEC_V1, PUBLISHED_RELATION_FRONTIER_KIND_V1,
        };

        let dir = tempfile::tempdir().unwrap();
        let config = || {
            rhizadb::Config::new(dir.path())
                .node_id("meta-graph-deps")
                .local()
        };
        let scope = crate::ActiveViewRegistryScopeV1 {
            authority_store_id: "store-g".into(),
            namespace: "default".into(),
        };
        let mk_view = |tenant: &str, view_id: &str, producer: Option<(&str, &str)>| {
            let mut bindings = Vec::new();
            if let Some((prod_tenant, prod)) = producer {
                let schema = RelationSchema {
                    relation_id: prod.into(),
                    relation_name: prod.into(),
                    relation_version: "v1".into(),
                    schema_fingerprint: format!("sha256:{}", "1".repeat(64)),
                    columns: vec![ColumnSchema {
                        name: "k".into(),
                        data_type: SqlDataType::Int64,
                        nullable: false,
                    }],
                    primary_key: vec!["k".into()],
                };
                let pub_rel = PublishedRelationBindingV1 {
                    schema_version: PUBLISHED_RELATION_BINDING_SCHEMA_VERSION_V1,
                    producer_view_id: prod.into(),
                    producer_view_generation: 1,
                    producer_plan_hash: format!("velorix-logical-view-plan-sha256-v1:{prod}"),
                    relation: schema,
                    output_schema_hash: format!("sha256:{}", "2".repeat(64)),
                    key_descriptor_hash: format!("sha256:{}", "3".repeat(64)),
                    output_stream_id: format!("view-out:{prod}"),
                    delta_codec_identity: PUBLISHED_RELATION_DELTA_CODEC_V1.into(),
                    frontier_kind: PUBLISHED_RELATION_FRONTIER_KIND_V1.into(),
                    event_time_column_id: None,
                };
                bindings.push(StandingInputBindingV1::PublishedView {
                    edge_id: format!("{prod}->{view_id}"),
                    producer_tenant_id: prod_tenant.into(),
                    producer_program_id: prod.into(),
                    published_relation: pub_rel,
                    graph_revision: 1,
                    bootstrap_cursor: None,
                });
            }
            runtime_record(tenant, view_id, bindings)
        };

        let store = RhizaKvMetaStore::open_config(config()).await.unwrap();
        store
            .create_active_view_record(crate::CreateActiveViewRecordRequestV1 {
                scope: scope.clone(),
                record: mk_view("default", "v1", None),
            })
            .await
            .unwrap();
        store
            .create_active_view_record(crate::CreateActiveViewRecordRequestV1 {
                scope: scope.clone(),
                record: mk_view("default", "v2", Some(("default", "v1"))),
            })
            .await
            .unwrap();
        let v3_v2 = mk_view("default", "v3", Some(("default", "v2")));
        let v3_gen1 = match store
            .create_active_view_record(crate::CreateActiveViewRecordRequestV1 {
                scope: scope.clone(),
                record: v3_v2.clone(),
            })
            .await
            .unwrap()
        {
            CreateActiveViewRecordOutcomeV1::Created(entry) => entry.generation,
            other => panic!("expected Created, got {other:?}"),
        };

        let t = |a: &str, b: &str| (a.to_owned(), b.to_owned());
        assert_eq!(
            store
                .query_view_dependency_graph(
                    "default",
                    "v3",
                    rhizadb::GraphReachableDirection::Outgoing,
                )
                .await
                .unwrap(),
            vec![t("default", "v1"), t("default", "v2")]
        );
        assert_eq!(
            store
                .query_view_dependency_graph(
                    "default",
                    "v1",
                    rhizadb::GraphReachableDirection::Incoming,
                )
                .await
                .unwrap(),
            vec![t("default", "v2"), t("default", "v3")]
        );

        // Replace v3's binding from v2 to v1 and confirm stale v3->v2 edge is removed.
        let v3_v1 = mk_view("default", "v3", Some(("default", "v1")));
        let v3_gen2 = match store
            .compare_exchange_active_view_record(crate::CompareExchangeActiveViewRecordRequestV1 {
                scope: scope.clone(),
                view_id: "v3".into(),
                expected_generation: v3_gen1,
                record: v3_v1.clone(),
                owner: None,
            })
            .await
            .unwrap()
        {
            CompareExchangeActiveViewRecordOutcomeV1::Updated(entry) => entry.generation,
            other => panic!("expected Updated, got {other:?}"),
        };
        assert_eq!(
            store
                .query_view_dependency_graph(
                    "default",
                    "v3",
                    rhizadb::GraphReachableDirection::Outgoing,
                )
                .await
                .unwrap(),
            vec![t("default", "v1")]
        );
        assert!(store
            .query_view_dependency_graph(
                "default",
                "v2",
                rhizadb::GraphReachableDirection::Incoming,
            )
            .await
            .unwrap()
            .is_empty());

        // Clear v3's runtime and confirm all outgoing edges are deleted.
        let mut v3_none = v3_v1.clone();
        v3_none.runtime = None;
        assert!(matches!(
            store
                .compare_exchange_active_view_record(
                    crate::CompareExchangeActiveViewRecordRequestV1 {
                        scope: scope.clone(),
                        view_id: "v3".into(),
                        expected_generation: v3_gen2,
                        record: v3_none,
                        owner: None,
                    }
                )
                .await
                .unwrap(),
            CompareExchangeActiveViewRecordOutcomeV1::Updated(_)
        ));
        assert!(store
            .query_view_dependency_graph(
                "default",
                "v3",
                rhizadb::GraphReachableDirection::Outgoing,
            )
            .await
            .unwrap()
            .is_empty());

        // Colon characters in tenant_id / view_id must not collide.
        let colon_a_scope = crate::ActiveViewRegistryScopeV1 {
            authority_store_id: "store-g".into(),
            namespace: "a:b".into(),
        };
        let colon_b_scope = crate::ActiveViewRegistryScopeV1 {
            authority_store_id: "store-g".into(),
            namespace: "a".into(),
        };
        store
            .create_active_view_record(crate::CreateActiveViewRecordRequestV1 {
                scope: colon_a_scope,
                record: mk_view("a:b", "c", Some(("p", "x"))),
            })
            .await
            .unwrap();
        store
            .create_active_view_record(crate::CreateActiveViewRecordRequestV1 {
                scope: colon_b_scope,
                record: mk_view("a", "b:c", Some(("p", "y"))),
            })
            .await
            .unwrap();
        assert_eq!(
            store
                .query_view_dependency_graph(
                    "a:b",
                    "c",
                    rhizadb::GraphReachableDirection::Outgoing,
                )
                .await
                .unwrap(),
            vec![t("p", "x")]
        );
        assert_eq!(
            store
                .query_view_dependency_graph(
                    "a",
                    "b:c",
                    rhizadb::GraphReachableDirection::Outgoing,
                )
                .await
                .unwrap(),
            vec![t("p", "y")]
        );
        drop(store);

        let reopened = RhizaKvMetaStore::open_config(config()).await.unwrap();
        assert_eq!(
            reopened
                .query_view_dependency_graph(
                    "default",
                    "v2",
                    rhizadb::GraphReachableDirection::Outgoing,
                )
                .await
                .unwrap(),
            vec![t("default", "v1")]
        );
    }
}
