use std::{
    error::Error,
    fmt,
    ops::Range,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Instant,
};

use async_trait::async_trait;
use axum::{
    body::Body,
    http::{header, Method, Request, StatusCode},
    Router,
};
use bytes::Bytes;
use futures::stream::BoxStream;
use http_body_util::BodyExt;
use object_store::{
    local::LocalFileSystem, path::Path, CopyOptions, GetOptions, GetRange, GetResult, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload,
    PutResult,
};
use serde::Serialize;
use serde_json::{json, Value};
use tempfile::TempDir;
use tower::ServiceExt;
use velorix_api::{
    app,
    materialized_read_cache::{MaterializedReadCache, MaterializedReadCacheConfig},
    ApiState,
};
use velorix_control::{
    meta_admin::{
        AcquireRelationPartitionAuthorityOutcome, AcquireRelationPartitionAuthorityRequest,
        AcquireStandingRuntimeOwnerOutcome, AcquireStandingRuntimeOwnerRequest,
        ActiveViewRegistryReadRequestV1, ActiveViewRegistryScopeV1, ActiveViewRegistrySnapshotV1,
        BeginViewBootstrapOutcome, BeginViewBootstrapRequest, CaptureIngestSourceCutRequest,
        CaptureRelationIngestSourceCutRequest, CaptureRelationIngestSourceCutsRequest,
        CommitIngestRangeOutcome, CompareExchangeActiveViewRecordOutcomeV1,
        CompareExchangeActiveViewRecordRequestV1, CreateActiveViewRecordOutcomeV1,
        CreateActiveViewRecordRequestV1, FixViewBootstrapActivationCutOutcome,
        FixViewBootstrapActivationCutRequest, ImportActiveViewRegistryOutcomeV1,
        ImportActiveViewRegistryRequestV1, InMemoryMetaStore, IngestRangeReservation,
        IngestSourceCutV1, MetaStore, MetaStoreCapabilities, MetaStoreError,
        PromoteViewBootstrapOutcome, PromoteViewBootstrapRequest,
        PromoteViewBootstrapWithActiveViewRecordRequestV1, PublishIngestReservationOutcome,
        PublishRelationIngestReservationRequest, PublishStandingRuntimeCheckpointOutcome,
        PublishStandingRuntimeCheckpointRequest, ReacquireStandingRuntimeOwnerRequest,
        ReadDemandMetadataBatchRequest, ReadDemandMetadataBatchResponse,
        RelationAuthoritativeIngestPublication, RelationIngestSourceCutV1,
        RelationIngestSourceIdentityCutV1, RelationPartitionAuthorityKey,
        RelationPartitionAuthorityToken, ReserveIngestRangeOutcome,
        ReserveRelationAuthoritativeIngestRangeRequest, StandingRuntimeCheckpointPointer,
        StandingRuntimeOwnerClaim, StandingRuntimeOwnerToken, StoreRelationCatalogOutcome,
        ViewBootstrapControlV1,
    },
    operator_authority::{validate_operator_authority, ObjectStoreAuthorityRef},
};
use velorix_core::relation::VelorixRelationCatalogV1;

const STORE_ID: &str = "bench-store";
const NAMESPACE: &str = "bench-ns";
const STREAM_ID: &str = "bench-stream";
const API_TOKEN: &str = "bench-api-token";
const ADMIN_TOKEN: &str = "bench-admin-token";

type BenchResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Clone, Debug, Default, Serialize)]
struct ObjectMetrics {
    s3_put: u64,
    s3_get: u64,
    s3_head: u64,
    s3_list: u64,
    s3_range_read: u64,
    s3_total_calls: u64,
    s3_bytes_written: u64,
    s3_bytes_read: u64,
}

impl ObjectMetrics {
    fn delta(&self, before: &Self) -> Self {
        let s3_put = self.s3_put.saturating_sub(before.s3_put);
        let s3_get = self.s3_get.saturating_sub(before.s3_get);
        let s3_head = self.s3_head.saturating_sub(before.s3_head);
        let s3_list = self.s3_list.saturating_sub(before.s3_list);
        let s3_range_read = self.s3_range_read.saturating_sub(before.s3_range_read);
        Self {
            s3_put,
            s3_get,
            s3_head,
            s3_list,
            s3_range_read,
            s3_total_calls: s3_put + s3_get + s3_head + s3_list + s3_range_read,
            s3_bytes_written: self
                .s3_bytes_written
                .saturating_sub(before.s3_bytes_written),
            s3_bytes_read: self.s3_bytes_read.saturating_sub(before.s3_bytes_read),
        }
    }

    fn add(&mut self, other: &Self) {
        self.s3_put += other.s3_put;
        self.s3_get += other.s3_get;
        self.s3_head += other.s3_head;
        self.s3_list += other.s3_list;
        self.s3_range_read += other.s3_range_read;
        self.s3_total_calls += other.s3_total_calls;
        self.s3_bytes_written += other.s3_bytes_written;
        self.s3_bytes_read += other.s3_bytes_read;
    }
}

#[derive(Debug)]
struct MeteredObjectStore {
    inner: Arc<dyn ObjectStore>,
    put_count: AtomicU64,
    get_count: AtomicU64,
    head_count: AtomicU64,
    list_count: AtomicU64,
    range_read_count: AtomicU64,
    bytes_written: AtomicU64,
    bytes_read: AtomicU64,
}

impl MeteredObjectStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            put_count: AtomicU64::new(0),
            get_count: AtomicU64::new(0),
            head_count: AtomicU64::new(0),
            list_count: AtomicU64::new(0),
            range_read_count: AtomicU64::new(0),
            bytes_written: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
        }
    }

    fn snapshot(&self) -> ObjectMetrics {
        let s3_put = self.put_count.load(Ordering::SeqCst);
        let s3_get = self.get_count.load(Ordering::SeqCst);
        let s3_head = self.head_count.load(Ordering::SeqCst);
        let s3_list = self.list_count.load(Ordering::SeqCst);
        let s3_range_read = self.range_read_count.load(Ordering::SeqCst);
        ObjectMetrics {
            s3_put,
            s3_get,
            s3_head,
            s3_list,
            s3_range_read,
            s3_total_calls: s3_put + s3_get + s3_head + s3_list + s3_range_read,
            s3_bytes_written: self.bytes_written.load(Ordering::SeqCst),
            s3_bytes_read: self.bytes_read.load(Ordering::SeqCst),
        }
    }
}

impl fmt::Display for MeteredObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "metered({})", self.inner)
    }
}

fn range_len(range: &GetRange, total: u64) -> u64 {
    match range {
        GetRange::Bounded(r) => r.end.min(total).saturating_sub(r.start),
        GetRange::Offset(start) => total.saturating_sub(*start),
        GetRange::Suffix(len) => (*len).min(total),
    }
}

#[async_trait]
impl ObjectStore for MeteredObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let len = payload.content_length() as u64;
        self.put_count.fetch_add(1, Ordering::SeqCst);
        self.bytes_written.fetch_add(len, Ordering::SeqCst);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.put_count.fetch_add(1, Ordering::SeqCst);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if options.head {
            self.head_count.fetch_add(1, Ordering::SeqCst);
            return self.inner.get_opts(location, options).await;
        }
        let result = self.inner.get_opts(location, options.clone()).await;
        match &result {
            Ok(res) => {
                if let Some(range) = &options.range {
                    self.range_read_count.fetch_add(1, Ordering::SeqCst);
                    self.bytes_read
                        .fetch_add(range_len(range, res.meta.size), Ordering::SeqCst);
                } else {
                    self.get_count.fetch_add(1, Ordering::SeqCst);
                    self.bytes_read.fetch_add(res.meta.size, Ordering::SeqCst);
                }
            }
            Err(_) => {
                self.get_count.fetch_add(1, Ordering::SeqCst);
            }
        }
        result
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        let bytes = self.inner.get_ranges(location, ranges).await?;
        self.range_read_count
            .fetch_add(ranges.len() as u64, Ordering::SeqCst);
        self.bytes_read
            .fetch_add(bytes.iter().map(|c| c.len() as u64).sum(), Ordering::SeqCst);
        Ok(bytes)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.list_count.fetch_add(1, Ordering::SeqCst);
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.list_count.fetch_add(1, Ordering::SeqCst);
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.list_count.fetch_add(1, Ordering::SeqCst);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.put_count.fetch_add(1, Ordering::SeqCst);
        self.inner.copy_opts(from, to, options).await
    }
}

#[derive(Default)]
struct DurableBenchMetaStore {
    inner: InMemoryMetaStore,
}

#[async_trait]
impl MetaStore for DurableBenchMetaStore {
    async fn read_meta_store_capabilities(&self) -> Result<MetaStoreCapabilities, MetaStoreError> {
        let mut caps = self.inner.read_meta_store_capabilities().await?;
        caps.relation_ingest.durable_across_restart = true;
        Ok(caps)
    }

    async fn store_relation_catalog(
        &self,
        catalog: VelorixRelationCatalogV1,
    ) -> Result<StoreRelationCatalogOutcome, MetaStoreError> {
        self.inner.store_relation_catalog(catalog).await
    }

    async fn read_relation_catalog(
        &self,
        relation_id: &str,
        relation_version: &str,
    ) -> Result<VelorixRelationCatalogV1, MetaStoreError> {
        self.inner
            .read_relation_catalog(relation_id, relation_version)
            .await
    }

    async fn read_demand_metadata_batch(
        &self,
        request: ReadDemandMetadataBatchRequest,
    ) -> Result<ReadDemandMetadataBatchResponse, MetaStoreError> {
        self.inner.read_demand_metadata_batch(request).await
    }

    async fn read_active_view_registry_snapshot(
        &self,
        request: ActiveViewRegistryReadRequestV1,
    ) -> Result<ActiveViewRegistrySnapshotV1, MetaStoreError> {
        self.inner.read_active_view_registry_snapshot(request).await
    }

    async fn create_active_view_record(
        &self,
        request: CreateActiveViewRecordRequestV1,
    ) -> Result<CreateActiveViewRecordOutcomeV1, MetaStoreError> {
        self.inner.create_active_view_record(request).await
    }

    async fn compare_exchange_active_view_record(
        &self,
        request: CompareExchangeActiveViewRecordRequestV1,
    ) -> Result<CompareExchangeActiveViewRecordOutcomeV1, MetaStoreError> {
        self.inner
            .compare_exchange_active_view_record(request)
            .await
    }

    async fn import_active_view_registry(
        &self,
        request: ImportActiveViewRegistryRequestV1,
    ) -> Result<ImportActiveViewRegistryOutcomeV1, MetaStoreError> {
        self.inner.import_active_view_registry(request).await
    }

    async fn promote_view_bootstrap_with_active_view_record(
        &self,
        request: PromoteViewBootstrapWithActiveViewRecordRequestV1,
    ) -> Result<PromoteViewBootstrapOutcome, MetaStoreError> {
        self.inner
            .promote_view_bootstrap_with_active_view_record(request)
            .await
    }

    async fn reserve_ingest_range(
        &self,
        reservation: IngestRangeReservation,
    ) -> Result<ReserveIngestRangeOutcome, MetaStoreError> {
        self.inner.reserve_ingest_range(reservation).await
    }

    async fn commit_ingest_range(
        &self,
        reservation: IngestRangeReservation,
    ) -> Result<CommitIngestRangeOutcome, MetaStoreError> {
        self.inner.commit_ingest_range(reservation).await
    }

    async fn commit_ingest_ranges(
        &self,
        reservations: Vec<IngestRangeReservation>,
    ) -> Result<Vec<CommitIngestRangeOutcome>, MetaStoreError> {
        self.inner.commit_ingest_ranges(reservations).await
    }

    async fn acquire_standing_runtime_owner(
        &self,
        request: AcquireStandingRuntimeOwnerRequest,
    ) -> Result<AcquireStandingRuntimeOwnerOutcome, MetaStoreError> {
        self.inner.acquire_standing_runtime_owner(request).await
    }

    async fn acquire_standing_runtime_owner_with_endpoint(
        &self,
        request: AcquireStandingRuntimeOwnerRequest,
        owner_endpoint: String,
    ) -> Result<AcquireStandingRuntimeOwnerOutcome, MetaStoreError> {
        self.inner
            .acquire_standing_runtime_owner_with_endpoint(request, owner_endpoint)
            .await
    }

    async fn reacquire_standing_runtime_owner(
        &self,
        request: ReacquireStandingRuntimeOwnerRequest,
    ) -> Result<AcquireStandingRuntimeOwnerOutcome, MetaStoreError> {
        self.inner.reacquire_standing_runtime_owner(request).await
    }

    async fn renew_standing_runtime_owner(
        &self,
        owner: StandingRuntimeOwnerToken,
        ttl_ms: u64,
    ) -> Result<StandingRuntimeOwnerClaim, MetaStoreError> {
        self.inner.renew_standing_runtime_owner(owner, ttl_ms).await
    }

    async fn read_standing_runtime_owner(
        &self,
        tenant_id: &str,
        program_id: &str,
        view_id: &str,
    ) -> Result<Option<StandingRuntimeOwnerClaim>, MetaStoreError> {
        self.inner
            .read_standing_runtime_owner(tenant_id, program_id, view_id)
            .await
    }

    async fn publish_standing_runtime_checkpoint(
        &self,
        request: PublishStandingRuntimeCheckpointRequest,
    ) -> Result<PublishStandingRuntimeCheckpointOutcome, MetaStoreError> {
        self.inner
            .publish_standing_runtime_checkpoint(request)
            .await
    }

    async fn read_standing_runtime_checkpoint(
        &self,
        tenant_id: &str,
        program_id: &str,
        view_id: &str,
    ) -> Result<Option<StandingRuntimeCheckpointPointer>, MetaStoreError> {
        self.inner
            .read_standing_runtime_checkpoint(tenant_id, program_id, view_id)
            .await
    }

    async fn read_view_dependency_graph_revision(
        &self,
        tenant_id: &str,
    ) -> Result<u64, MetaStoreError> {
        self.inner
            .read_view_dependency_graph_revision(tenant_id)
            .await
    }

    async fn acquire_relation_partition_authority(
        &self,
        request: AcquireRelationPartitionAuthorityRequest,
    ) -> Result<AcquireRelationPartitionAuthorityOutcome, MetaStoreError> {
        self.inner
            .acquire_relation_partition_authority(request)
            .await
    }

    async fn reacquire_relation_partition_authority(
        &self,
        request: AcquireRelationPartitionAuthorityRequest,
    ) -> Result<AcquireRelationPartitionAuthorityOutcome, MetaStoreError> {
        self.inner
            .reacquire_relation_partition_authority(request)
            .await
    }

    async fn read_relation_partition_authority(
        &self,
        key: &RelationPartitionAuthorityKey,
    ) -> Result<Option<RelationPartitionAuthorityToken>, MetaStoreError> {
        self.inner.read_relation_partition_authority(key).await
    }

    async fn reserve_relation_authoritative_ingest_range(
        &self,
        request: ReserveRelationAuthoritativeIngestRangeRequest,
    ) -> Result<ReserveIngestRangeOutcome, MetaStoreError> {
        self.inner
            .reserve_relation_authoritative_ingest_range(request)
            .await
    }

    async fn publish_relation_ingest_reservation(
        &self,
        request: PublishRelationIngestReservationRequest,
    ) -> Result<PublishIngestReservationOutcome, MetaStoreError> {
        self.inner
            .publish_relation_ingest_reservation(request)
            .await
    }

    async fn read_relation_authoritative_ingest_publication(
        &self,
        request_id: &str,
    ) -> Result<Option<RelationAuthoritativeIngestPublication>, MetaStoreError> {
        self.inner
            .read_relation_authoritative_ingest_publication(request_id)
            .await
    }

    async fn list_relation_authoritative_ingest_publications(
        &self,
        key: &RelationPartitionAuthorityKey,
    ) -> Result<Vec<RelationAuthoritativeIngestPublication>, MetaStoreError> {
        self.inner
            .list_relation_authoritative_ingest_publications(key)
            .await
    }

    async fn capture_ingest_source_cut(
        &self,
        request: CaptureIngestSourceCutRequest,
    ) -> Result<IngestSourceCutV1, MetaStoreError> {
        self.inner.capture_ingest_source_cut(request).await
    }

    async fn capture_relation_ingest_source_cut(
        &self,
        request: CaptureRelationIngestSourceCutRequest,
    ) -> Result<RelationIngestSourceCutV1, MetaStoreError> {
        self.inner.capture_relation_ingest_source_cut(request).await
    }

    async fn capture_relation_ingest_source_cuts(
        &self,
        request: CaptureRelationIngestSourceCutsRequest,
    ) -> Result<Vec<RelationIngestSourceIdentityCutV1>, MetaStoreError> {
        self.inner
            .capture_relation_ingest_source_cuts(request)
            .await
    }

    async fn begin_view_bootstrap(
        &self,
        request: BeginViewBootstrapRequest,
    ) -> Result<BeginViewBootstrapOutcome, MetaStoreError> {
        self.inner.begin_view_bootstrap(request).await
    }

    async fn read_view_bootstrap(
        &self,
        tenant_id: &str,
        program_id: &str,
        view_id: &str,
    ) -> Result<Option<ViewBootstrapControlV1>, MetaStoreError> {
        self.inner
            .read_view_bootstrap(tenant_id, program_id, view_id)
            .await
    }

    async fn fix_view_bootstrap_activation_cut(
        &self,
        request: FixViewBootstrapActivationCutRequest,
    ) -> Result<FixViewBootstrapActivationCutOutcome, MetaStoreError> {
        self.inner.fix_view_bootstrap_activation_cut(request).await
    }

    async fn promote_view_bootstrap(
        &self,
        request: PromoteViewBootstrapRequest,
    ) -> Result<PromoteViewBootstrapOutcome, MetaStoreError> {
        self.inner.promote_view_bootstrap(request).await
    }
}

#[cfg(unix)]
#[repr(C)]
struct Timeval {
    tv_sec: i64,
    tv_usec: i64,
}

#[cfg(unix)]
#[repr(C)]
struct Rusage {
    ru_utime: Timeval,
    ru_stime: Timeval,
    ru_maxrss: i64,
    _rest: [i64; 13],
}

#[cfg(unix)]
extern "C" {
    fn getrusage(who: i32, usage: *mut Rusage) -> i32;
}

#[cfg(unix)]
fn process_usage() -> (f64, u64) {
    let mut usage = Rusage {
        ru_utime: Timeval {
            tv_sec: 0,
            tv_usec: 0,
        },
        ru_stime: Timeval {
            tv_sec: 0,
            tv_usec: 0,
        },
        ru_maxrss: 0,
        _rest: [0; 13],
    };
    let rc = unsafe { getrusage(0, &mut usage) };
    if rc != 0 {
        return (0.0, 0);
    }
    let user_ms =
        (usage.ru_utime.tv_sec as f64) * 1_000.0 + (usage.ru_utime.tv_usec as f64) / 1_000.0;
    let sys_ms =
        (usage.ru_stime.tv_sec as f64) * 1_000.0 + (usage.ru_stime.tv_usec as f64) / 1_000.0;
    let rss_bytes = if cfg!(target_os = "macos") {
        usage.ru_maxrss.max(0) as u64
    } else {
        usage.ru_maxrss.max(0) as u64 * 1024
    };
    (user_ms + sys_ms, rss_bytes)
}

#[cfg(not(unix))]
fn process_usage() -> (f64, u64) {
    (0.0, 0)
}

#[derive(Serialize)]
struct WorkloadResult {
    name: String,
    ops: u64,
    rows: u64,
    retries_202: u64,
    wall_ms: f64,
    cpu_ms: f64,
    p50_ms: f64,
    p95_ms: f64,
    ops_per_sec: f64,
    rows_per_sec: f64,
    peak_rss_bytes: u64,
    #[serde(flatten)]
    s3: ObjectMetrics,
}

#[derive(Serialize)]
struct BenchReport {
    schema_version: u8,
    benchmark: &'static str,
    peak_rss_bytes: u64,
    total_wall_ms: f64,
    total_cpu_ms: f64,
    total_s3: ObjectMetrics,
    workloads: Vec<WorkloadResult>,
}

fn percentile_ms(samples: &mut [f64], p: f64) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    let idx = ((samples.len() - 1) as f64 * p).round() as usize;
    samples[idx.min(samples.len() - 1)]
}

async fn send_json(
    router: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> BenchResult<(StatusCode, Value)> {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {API_TOKEN}"));
    let req = if let Some(body) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        builder.body(Body::from(serde_json::to_vec(&body)?))?
    } else {
        builder.body(Body::empty())?
    };
    let resp = router.clone().oneshot(req).await?;
    let status = resp.status();
    let bytes = resp.into_body().collect().await?.to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    Ok((status, json))
}

async fn query_until_ok(router: &Router, uri: &str, body: Value) -> BenchResult<(Value, u64, f64)> {
    let started = Instant::now();
    let mut retries = 0u64;
    for _ in 0..200 {
        let (status, json) = send_json(router, Method::POST, uri, Some(body.clone())).await?;
        match status {
            StatusCode::OK => {
                return Ok((json, retries, started.elapsed().as_secs_f64() * 1_000.0))
            }
            StatusCode::ACCEPTED => {
                retries += 1;
            }
            other => return Err(format!("POST {uri} returned {other}: {json}").into()),
        }
    }
    Err(format!("POST {uri} stayed 202 after 200 retries").into())
}

async fn build_env() -> BenchResult<(TempDir, Arc<MeteredObjectStore>, Router)> {
    let tmp = TempDir::new()?;
    let store_dir = tmp.path().join("objects");
    let cache_dir = tmp.path().join("foyer");
    std::fs::create_dir_all(&store_dir)?;
    std::fs::create_dir_all(&cache_dir)?;

    let local_fs: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&store_dir)?);
    let metered = Arc::new(MeteredObjectStore::new(local_fs));
    let store: Arc<dyn ObjectStore> = metered.clone();

    let validated = validate_operator_authority(
        ObjectStoreAuthorityRef {
            store_id: STORE_ID.to_string(),
            namespace: NAMESPACE.to_string(),
        },
        store,
        "local",
        "bench-e2e-efficiency",
    )
    .await?;

    let meta: Arc<dyn MetaStore> = Arc::new(DurableBenchMetaStore::default());
    let scope = ActiveViewRegistryScopeV1 {
        authority_store_id: STORE_ID.to_string(),
        namespace: NAMESPACE.to_string(),
    };
    let snap = meta
        .read_active_view_registry_snapshot(ActiveViewRegistryReadRequestV1 {
            scope: scope.clone(),
        })
        .await?;
    if !snap.imported {
        meta.import_active_view_registry(ImportActiveViewRegistryRequestV1 {
            scope,
            records: Vec::new(),
        })
        .await?;
    }

    let cache = Arc::new(
        MaterializedReadCache::open(MaterializedReadCacheConfig {
            directory: cache_dir,
            memory_bytes: 32 * 1024 * 1024,
            disk_bytes: 64 * 1024 * 1024,
        })
        .await?,
    );

    let state = ApiState::from_validated_authority_with_ingest_admission_startup(
        validated,
        "bench-api-process",
        false,
    )
    .await?
    .with_api_bearer_token(API_TOKEN)?
    .with_admin_bearer_token(ADMIN_TOKEN)?
    .with_materialized_read_cache(cache)
    .with_meta_store(meta)
    .with_authoritative_relation_ingest(
        "bench-owner",
        NAMESPACE,
        STORE_ID,
        "local",
        "bench-e2e-efficiency",
        30_000,
    )?;

    Ok((tmp, metered, app(state)))
}

async fn create_readings_relation(router: &Router, relation_id: &str) -> BenchResult<()> {
    let body = json!({
        "catalog": {
            "relation_schema": {
                "relation_id": relation_id,
                "relation_name": relation_id,
                "relation_version": "v1",
                "columns": [
                    {
                        "column_id": "panel_id",
                        "name": "panel_id",
                        "logical_type": {"kind": "int64"},
                        "physical_arrow_type": {"kind": "int64"},
                        "nullable": false,
                        "ordinal": 0
                    },
                    {
                        "column_id": "power",
                        "name": "power",
                        "logical_type": {"kind": "int64"},
                        "physical_arrow_type": {"kind": "int64"},
                        "nullable": false,
                        "ordinal": 1
                    },
                    {
                        "column_id": "ts",
                        "name": "ts",
                        "logical_type": {"kind": "int64"},
                        "physical_arrow_type": {"kind": "int64"},
                        "nullable": false,
                        "ordinal": 2
                    }
                ],
                "primary_key_column_ids": [],
                "allowed_operations": ["insert"]
            }
        }
    });
    let (status, json) = send_json(router, Method::POST, "/v1/relations", Some(body)).await?;
    if status != StatusCode::CREATED && status != StatusCode::OK {
        return Err(format!("create relation {relation_id} failed: {status} {json}").into());
    }
    Ok(())
}

async fn create_view(
    router: &Router,
    view_id: &str,
    sql: &str,
    inputs: Vec<Value>,
) -> BenchResult<()> {
    let body = json!({
        "view_id": view_id,
        "sql": sql,
        "input_relation_refs": inputs,
        "response_formats": ["json"]
    });
    let (status, json) = send_json(router, Method::POST, "/v1/views", Some(body)).await?;
    if status != StatusCode::CREATED && status != StatusCode::OK {
        return Err(format!("create view {view_id} failed: {status} {json}").into());
    }
    Ok(())
}

fn readings_rows(start: u64, count: u64, panels: u64) -> Vec<Value> {
    (start..start + count)
        .map(|i| {
            json!({
                "panel_id": (i % panels) as i64,
                "power": ((i * 17) % 1000) as i64,
                "ts": 1_700_000_000_000_000_000i64 + (i as i64) * 1_000_000
            })
        })
        .collect()
}

async fn ingest_rows(
    router: &Router,
    relation_id: &str,
    stream_id: &str,
    start_offset: u64,
    rows: Vec<Value>,
) -> BenchResult<u64> {
    let end_offset = start_offset + rows.len() as u64;
    let body = json!({
        "relation_version": "v1",
        "stream_id": stream_id,
        "partition_id": 0,
        "start_offset_inclusive": start_offset,
        "rows": rows
    });
    let uri = format!("/v1/relations/{relation_id}/ingest");
    let (status, json) = send_json(router, Method::POST, &uri, Some(body)).await?;
    if status != StatusCode::OK && status != StatusCode::CREATED {
        return Err(format!(
            "ingest {relation_id} [{start_offset}..{end_offset}) failed: {status} {json}"
        )
        .into());
    }
    Ok(end_offset)
}

#[allow(clippy::too_many_arguments)]
fn make_workload(
    name: &str,
    ops: u64,
    rows: u64,
    retries_202: u64,
    wall_ms: f64,
    cpu_ms: f64,
    samples: &mut [f64],
    s3: ObjectMetrics,
    peak_rss_bytes: u64,
) -> WorkloadResult {
    let wall_s = (wall_ms / 1_000.0).max(1e-9);
    WorkloadResult {
        name: name.to_string(),
        ops,
        rows,
        retries_202,
        wall_ms,
        cpu_ms,
        p50_ms: percentile_ms(samples, 0.50),
        p95_ms: percentile_ms(samples, 0.95),
        ops_per_sec: ops as f64 / wall_s,
        rows_per_sec: rows as f64 / wall_s,
        peak_rss_bytes,
        s3,
    }
}

async fn run() -> BenchResult<()> {
    let mut workloads = Vec::new();
    let mut total_s3 = ObjectMetrics::default();
    let mut total_wall_ms = 0.0;
    let mut total_cpu_ms = 0.0;

    // W1 + W2 share one router so W2 measures real post-publish foyer cache hits.
    {
        let (_tmp, metered, router) = build_env().await?;
        create_readings_relation(&router, "readings").await?;
        create_view(
            &router,
            "v_panel_totals",
            "SELECT panel_id, COUNT(*) AS cnt, SUM(power * 1) AS total_power FROM readings GROUP BY panel_id",
            vec![json!({"relation_id": "readings", "relation_version": "v1"})],
        )
        .await?;

        // Initial seed: 5,000 rows (100 distinct panel_ids), materialized to completion.
        let mut offset = 0u64;
        for _ in 0..5 {
            offset = ingest_rows(
                &router,
                "readings",
                STREAM_ID,
                offset,
                readings_rows(offset, 1_000, 100),
            )
            .await?;
        }
        let (_, _, _) = query_until_ok(
            &router,
            "/v1/views/v_panel_totals/query",
            json!({"max_rows": 200, "materialization": {"budget": {"batch_limit": 16, "max_rows": 10000, "max_bytes": 16777216, "max_duration_ms": 10000}}}),
        )
        .await?;

        // W1: 20 incremental 50-row ingest + demand-materialize cycles.
        let s3_before = metered.snapshot();
        let (cpu_before, _) = process_usage();
        let wall_start = Instant::now();
        let mut samples = Vec::with_capacity(20);
        let mut retries_202 = 0u64;
        for _ in 0..20 {
            let iter_start = Instant::now();
            offset = ingest_rows(
                &router,
                "readings",
                STREAM_ID,
                offset,
                readings_rows(offset, 50, 100),
            )
            .await?;
            let (_, r, _) = query_until_ok(
                &router,
                "/v1/views/v_panel_totals/query",
                json!({"max_rows": 200, "materialization": {"budget": {"batch_limit": 4, "max_rows": 4000, "max_bytes": 16777216, "max_duration_ms": 10000}}}),
            )
            .await?;
            retries_202 += r;
            samples.push(iter_start.elapsed().as_secs_f64() * 1_000.0);
        }
        let wall_ms = wall_start.elapsed().as_secs_f64() * 1_000.0;
        let (cpu_after, rss) = process_usage();
        let s3 = metered.snapshot().delta(&s3_before);
        total_s3.add(&s3);
        total_wall_ms += wall_ms;
        total_cpu_ms += (cpu_after - cpu_before).max(0.0);
        workloads.push(make_workload(
            "non_windowed_group_by_incremental",
            20,
            20 * 50,
            retries_202,
            wall_ms,
            (cpu_after - cpu_before).max(0.0),
            &mut samples,
            s3,
            rss,
        ));

        // W2: 100 post-publish queries (50 plain, 50 SQL-filtered).
        let s3_before = metered.snapshot();
        let (cpu_before, _) = process_usage();
        let wall_start = Instant::now();
        let mut samples = Vec::with_capacity(100);
        let mut retries_202 = 0u64;
        for i in 0..100 {
            let body = if i < 50 {
                json!({"max_rows": 100})
            } else {
                json!({
                    "max_rows": 100,
                    "sql": "SELECT panel_id, cnt, total_power FROM v_panel_totals WHERE panel_id < 20"
                })
            };
            let (_, r, ms) =
                query_until_ok(&router, "/v1/views/v_panel_totals/query", body).await?;
            retries_202 += r;
            samples.push(ms);
        }
        let wall_ms = wall_start.elapsed().as_secs_f64() * 1_000.0;
        let (cpu_after, rss) = process_usage();
        let s3 = metered.snapshot().delta(&s3_before);
        total_s3.add(&s3);
        total_wall_ms += wall_ms;
        total_cpu_ms += (cpu_after - cpu_before).max(0.0);
        workloads.push(make_workload(
            "post_publish_query_serving",
            100,
            100 * 100,
            retries_202,
            wall_ms,
            (cpu_after - cpu_before).max(0.0),
            &mut samples,
            s3,
            rss,
        ));
    }

    // W3: 2-stage view-on-view DAG demand materialization.
    {
        let (_tmp, metered, router) = build_env().await?;
        create_readings_relation(&router, "dag_raw").await?;
        create_view(
            &router,
            "v_stage1",
            "SELECT panel_id, power, ts FROM dag_raw WHERE power >= 100",
            vec![json!({"relation_id": "dag_raw", "relation_version": "v1"})],
        )
        .await?;
        create_view(
            &router,
            "v_stage2",
            "SELECT panel_id, COUNT(*) AS cnt, SUM(power) AS total_power FROM v_stage1 GROUP BY panel_id",
            vec![json!({"relation_id": "v_stage1", "relation_version": "v1"})],
        )
        .await?;
        ingest_rows(
            &router,
            "dag_raw",
            "dag-stream",
            0,
            readings_rows(0, 1_000, 50),
        )
        .await?;

        let s3_before = metered.snapshot();
        let (cpu_before, _) = process_usage();
        let wall_start = Instant::now();
        let (_, retries_202, ms) = query_until_ok(
            &router,
            "/v1/views/v_stage2/query",
            json!({"max_rows": 100, "materialization": {"budget": {"batch_limit": 1, "max_rows": 4000, "max_bytes": 16777216, "max_duration_ms": 10000}}}),
        )
        .await?;
        let wall_ms = wall_start.elapsed().as_secs_f64() * 1_000.0;
        let (cpu_after, rss) = process_usage();
        let s3 = metered.snapshot().delta(&s3_before);
        total_s3.add(&s3);
        total_wall_ms += wall_ms;
        total_cpu_ms += (cpu_after - cpu_before).max(0.0);
        let mut samples = vec![ms];
        workloads.push(make_workload(
            "view_on_view_dag_demand",
            1,
            1_000,
            retries_202,
            wall_ms,
            (cpu_after - cpu_before).max(0.0),
            &mut samples,
            s3,
            rss,
        ));
    }

    // W4: 20 demand-managed views over one relation, 50 sequential 20-row ingests.
    {
        let (_tmp, metered, router) = build_env().await?;
        create_readings_relation(&router, "fanout_raw").await?;
        for idx in 0..20 {
            let vid = format!("v_fanout_{idx:02}");
            let min_power = (idx * 20) as i64;
            let sql = format!(
                "SELECT panel_id, COUNT(*) AS cnt, SUM(power) AS total_power FROM fanout_raw WHERE power >= {min_power} GROUP BY panel_id"
            );
            create_view(
                &router,
                &vid,
                &sql,
                vec![json!({"relation_id": "fanout_raw", "relation_version": "v1"})],
            )
            .await?;
        }

        let s3_before = metered.snapshot();
        let (cpu_before, _) = process_usage();
        let wall_start = Instant::now();
        let mut samples = Vec::with_capacity(50);
        let mut offset = 0u64;
        for _ in 0..50 {
            let iter_start = Instant::now();
            offset = ingest_rows(
                &router,
                "fanout_raw",
                "fanout-stream",
                offset,
                readings_rows(offset, 20, 50),
            )
            .await?;
            samples.push(iter_start.elapsed().as_secs_f64() * 1_000.0);
        }
        let wall_ms = wall_start.elapsed().as_secs_f64() * 1_000.0;
        let (cpu_after, rss) = process_usage();
        let s3 = metered.snapshot().delta(&s3_before);
        total_s3.add(&s3);
        total_wall_ms += wall_ms;
        total_cpu_ms += (cpu_after - cpu_before).max(0.0);
        workloads.push(make_workload(
            "multi_view_ingest_amplification",
            50,
            50 * 20,
            0,
            wall_ms,
            (cpu_after - cpu_before).max(0.0),
            &mut samples,
            s3,
            rss,
        ));
    }

    let (_, peak_rss_bytes) = process_usage();
    let report = BenchReport {
        schema_version: 1,
        benchmark: "e2e_efficiency",
        peak_rss_bytes,
        total_wall_ms,
        total_cpu_ms,
        total_s3,
        workloads,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

async fn run_scale() -> BenchResult<()> {
    let mut workloads = Vec::new();
    let mut total_s3 = ObjectMetrics::default();
    let (_tmp, metered, router) = build_env().await?;
    create_readings_relation(&router, "readings_scale").await?;
    create_view(
        &router,
        "v_panel_scale",
        "SELECT panel_id, COUNT(*) AS cnt, SUM(power * 1) AS total_power FROM readings_scale GROUP BY panel_id",
        vec![json!({"relation_id": "readings_scale", "relation_version": "v1"})],
    )
    .await?;

    let s3_before = metered.snapshot();
    let (cpu_before, _) = process_usage();
    let wall_start = Instant::now();
    let mut offset = 0u64;
    let mut ingest_samples = Vec::with_capacity(20);
    for _ in 0..20 {
        let t = Instant::now();
        offset = ingest_rows(
            &router,
            "readings_scale",
            "scale-stream",
            offset,
            readings_rows(offset, 1_000, 100),
        )
        .await?;
        ingest_samples.push(t.elapsed().as_secs_f64() * 1_000.0);
    }
    let (_, retries_202, mat_ms) = query_until_ok(
        &router,
        "/v1/views/v_panel_scale/query",
        json!({"max_rows": 200, "materialization": {"budget": {"batch_limit": 32, "max_rows": 30000, "max_bytes": 67108864, "max_duration_ms": 30000}}}),
    )
    .await?;
    let ingest_mat_wall = wall_start.elapsed().as_secs_f64() * 1_000.0;
    let (cpu_after, rss) = process_usage();
    let s3 = metered.snapshot().delta(&s3_before);
    total_s3.add(&s3);
    let mut mat_samples = vec![mat_ms];
    workloads.push(make_workload(
        "scale_20k_ingest_and_algebraic_materialize",
        20,
        20_000,
        retries_202,
        ingest_mat_wall,
        (cpu_after - cpu_before).max(0.0),
        &mut mat_samples,
        s3,
        rss,
    ));

    let s3_before = metered.snapshot();
    let (cpu_q_before, _) = process_usage();
    let q_start = Instant::now();
    let mut q_samples = Vec::with_capacity(200);
    for i in 0..200 {
        let body = if i < 100 {
            json!({"max_rows": 100})
        } else {
            json!({"max_rows": 100, "sql": "SELECT panel_id, cnt, total_power FROM v_panel_scale WHERE panel_id < 20"})
        };
        let (_, _, ms) = query_until_ok(&router, "/v1/views/v_panel_scale/query", body).await?;
        q_samples.push(ms);
    }
    let q_wall = q_start.elapsed().as_secs_f64() * 1_000.0;
    let (cpu_q_after, q_rss) = process_usage();
    let q_s3 = metered.snapshot().delta(&s3_before);
    total_s3.add(&q_s3);
    workloads.push(make_workload(
        "scale_200_warm_queries",
        200,
        20_000,
        0,
        q_wall,
        (cpu_q_after - cpu_q_before).max(0.0),
        &mut q_samples,
        q_s3,
        q_rss,
    ));

    let (_, peak_rss_bytes) = process_usage();
    let report = BenchReport {
        schema_version: 1,
        benchmark: "e2e_efficiency_scale",
        peak_rss_bytes,
        total_wall_ms: ingest_mat_wall + q_wall,
        total_cpu_ms: (cpu_after - cpu_before).max(0.0) + (cpu_q_after - cpu_q_before).max(0.0),
        total_s3,
        workloads,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn main() -> BenchResult<()> {
    let scale = std::env::args().any(|arg| arg == "--scale");
    if scale {
        tokio::runtime::Runtime::new()?.block_on(run_scale())
    } else {
        tokio::runtime::Runtime::new()?.block_on(run())
    }
}
