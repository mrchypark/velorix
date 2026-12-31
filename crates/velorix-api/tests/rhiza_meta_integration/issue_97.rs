//! #97: regular and wide Rhiza records. #98: narrow CASE on a default Tokio worker.
//! Run with --features rhiza-backend --test rhiza_meta_integration --
//! --exact issue_97::nested_lag_sum_survives_rhiza_reopen --nocapture
//! For the two #97 memory cases and both local S3 cases: scripts/check-rhiza-registration-floci.sh

use super::*;
use http_body_util::BodyExt as _;
use object_store::{
    aws::{AmazonS3Builder, S3ConditionalPut},
    path::Path as ObjectPath,
    ObjectStoreExt as _,
};
use velorix_control::meta_admin::{
    ActiveViewRegistrySnapshotV1, ImportActiveViewRegistryOutcomeV1,
    StandingRuntimeCheckpointPointer, ViewBootstrapControlV1, MAX_META_GRPC_MESSAGE_BYTES,
};
use velorix_core::view_contract::stable_bytes_hash;

const VIEW: &str = "asset_energy";
const SQL_97: &str = r#"SELECT asset_id, floor(unix_ns / 300000000000) AS bucket_id,
       sum((p + prev_p) * 1.0 * (unix_ns - prev_ns) / 7200000000000000.0) AS value_wh
FROM (
  SELECT event_id, asset_id, unix_ns, p,
         lag(p) OVER (PARTITION BY asset_id ORDER BY unix_ns) AS prev_p,
         lag(unix_ns) OVER (PARTITION BY asset_id ORDER BY unix_ns) AS prev_ns
  FROM (
    SELECT event_id, asset_id, unix_ns, channel, a, b, c, d,
           cast(round(v * 1000000) AS bigint) AS voltage,
           cast(round(i * 1000000) AS bigint) AS current_value,
           cast(round(v * i * 1000) AS bigint) AS p
    FROM (
      SELECT event_id, asset_id, unix_ns, channel, a, b, c, d, i,
             CASE WHEN total > 0 THEN c * 0.03 * part / total ELSE 0.0 END AS v
      FROM (
        SELECT event_id, asset_id, unix_ns, channel, a, b, c, d,
               a * 0.03 AS total,
               CASE WHEN channel = 1 THEN a * 0.03 - b * 0.02 ELSE b * 0.02 END AS part,
               d * 0.005 + 0.05 AS i
        FROM readings
      ) AS inputs
    ) AS measurements
  ) AS calculated
) AS pairs
WHERE prev_ns IS NOT NULL
GROUP BY asset_id, floor(unix_ns / 300000000000)"#;

// Keep the reported #98 statement verbatim. In particular, do not factor the
// nested CASE into the extra projections used by #97.
const SQL_98: &str = r#"SELECT asset_id, floor(unix_ns / 300000000000) AS bucket_id,
       sum((p + prev_p) * 1.0 * (unix_ns - prev_ns) / 7200000000000000.0) AS value_wh
FROM (
  SELECT event_id, asset_id, unix_ns, p,
         lag(p) OVER (PARTITION BY asset_id ORDER BY unix_ns) AS prev_p,
         lag(unix_ns) OVER (PARTITION BY asset_id ORDER BY unix_ns) AS prev_ns
  FROM (
    SELECT event_id, asset_id, unix_ns,
           cast(round((CASE WHEN a > 0 THEN c * 0.03 *
                (CASE WHEN channel = 1 THEN a * 0.03 - b * 0.02 ELSE b * 0.02 END)
                / (a * 0.03) ELSE 0.0 END) * (d * 0.005 + 0.05) * 1000)
                AS bigint) AS p
    FROM readings
  ) AS calculated
) AS pairs
WHERE prev_ns IS NOT NULL
GROUP BY asset_id, floor(unix_ns / 300000000000)"#;

#[derive(Clone, Copy)]
enum Case {
    Nested,
    Wide,
    Narrow,
}

impl Case {
    fn issue(self) -> &'static str {
        match self {
            Self::Nested | Self::Wide => "issue97",
            Self::Narrow => "issue98",
        }
    }

    fn sql(self) -> &'static str {
        match self {
            Self::Nested | Self::Wide => SQL_97,
            Self::Narrow => SQL_98,
        }
    }
}

fn readings_catalog() -> Value {
    let columns = [
        "event_id", "asset_id", "unix_ns", "channel", "a", "b", "c", "d",
    ]
    .into_iter()
    .enumerate()
    .map(|(ordinal, name)| {
        let kind = if ordinal < 2 { "utf8" } else { "int64" };
        json!({
            "column_id": name, "name": name, "ordinal": ordinal, "nullable": false,
            "logical_type": {"kind": kind}, "physical_arrow_type": {"kind": kind}
        })
    })
    .collect::<Vec<_>>();
    json!({"catalog": {
        "adapter_id": "incremental-adapter-generic-v1",
        "relation_schema": {
            "relation_id": "readings", "relation_name": "readings", "relation_version": "v1",
            "columns": columns, "primary_key_column_ids": ["event_id"],
            "allowed_operations": ["insert"], "event_time_column_id": null
        }
    }})
}

// Observe the real prepared request even if the write fails. These are cumulative
// framed gRPC bytes per RPC, NOT the Rhiza transaction size or a storage limit.
fn trace_write(
    issue: &'static str,
    request: Request<tonic::body::Body>,
) -> Request<tonic::body::Body> {
    let method = request.uri().path().rsplit('/').next().unwrap();
    if !matches!(
        method,
        "BeginViewBootstrap"
            | "CreateActiveViewRecord"
            | "PromoteViewBootstrapWithActiveViewRecord"
    ) {
        return request;
    }
    let operation = method.to_owned();
    let mut bytes = 0;
    request.map(|body| {
        tonic::body::Body::new(body.map_frame(move |frame| {
            if let Some(data) = frame.data_ref() {
                bytes += data.len();
                eprintln!("{issue} op={operation} grpc_bytes_so_far={bytes}");
            }
            frame
        }))
    })
}

fn scope() -> ActiveViewRegistryScopeV1 {
    ActiveViewRegistryScopeV1 {
        authority_store_id: "rhiza-it".into(),
        namespace: "ns-four-views".into(),
    }
}

async fn registry(db: &dyn MetaStore) -> ActiveViewRegistrySnapshotV1 {
    db.read_active_view_registry_snapshot(ActiveViewRegistryReadRequestV1 { scope: scope() })
        .await
        .expect("read active Rhiza registry")
}

async fn checkpoint(db: &RhizaKvMetaStore, id: &str) -> StandingRuntimeCheckpointPointer {
    db.read_standing_runtime_checkpoint("default", id, id)
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("missing Rhiza checkpoint pointer for {id}"))
}

async fn create(router: &Router, path: &str, body: Value) {
    let (status, response) = call_json(router, Method::POST, path, Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "POST {path}: {response}");
}

fn view_request(id: &str, path: &str, sql: &str) -> Value {
    json!({
        "view_id": id, "urlPath": path, "source_kind": "standing_view",
        "input_relation_id": "readings", "input_relation_version": "v1",
        "response_formats": ["json"], "sql": sql
    })
}

async fn register_view(
    router: &Router,
    db: &RhizaKvMetaStore,
    issue: &str,
    id: &str,
    path: &str,
    sql: &str,
) -> usize {
    let view = view_request(id, path, sql);
    eprintln!(
        "{issue} view={id} POST /v1/views json_bytes={} meta_grpc_message_limit_bytes={}",
        view.to_string().len(),
        MAX_META_GRPC_MESSAGE_BYTES
    );
    let (status, response) = call_json(router, Method::POST, "/v1/views", Some(view)).await;
    eprintln!("{issue} view={id} POST /v1/views status={status}");
    if status != StatusCode::CREATED {
        eprintln!("{issue} view={id} registration error: {response}");
    }
    // Read both stages independently: a bootstrap can survive a rejected record.
    let bootstrap = db.read_view_bootstrap("default", id, id).await.unwrap();
    let snapshot = registry(db).await;
    eprintln!(
        "{issue} view={id} bootstrap_spec_bytes={:?} records={} registry_json_bytes={}",
        bootstrap.as_ref().map(|b| b.view_spec_json.len()),
        snapshot.records.len(),
        serde_json::to_vec(&snapshot).unwrap().len()
    );
    assert_eq!(
        status,
        StatusCode::CREATED,
        "POST /v1/views {id}: {response}"
    );
    let bootstrap = bootstrap.expect("missing Rhiza bootstrap");
    check_declaration(issue, id, &snapshot, &bootstrap, Some(sql))
}

fn check_declaration(
    issue: &str,
    id: &str,
    snapshot: &ActiveViewRegistrySnapshotV1,
    bootstrap: &ViewBootstrapControlV1,
    submitted_sql: Option<&str>,
) -> usize {
    assert_eq!(bootstrap.view_id, id);
    assert!(snapshot.imported);
    let version = snapshot
        .records
        .iter()
        .find(|v| v.record.view_id == id)
        .unwrap_or_else(|| panic!("missing active record for {id}"));
    let runtime = version.record.runtime.as_ref().unwrap();
    let plan = runtime.logical_plan.as_ref().unwrap();
    assert_eq!(plan.plan_hash.as_ref(), Some(&bootstrap.plan_hash));
    let spec: Value = serde_json::from_slice(&bootstrap.view_spec_json).unwrap();
    assert_eq!(spec["sql"], plan.view_sql.as_str());
    if let Some(sql) = submitted_sql {
        assert_eq!(plan.view_sql, sql);
    }
    // These sizes describe the decoded version, not the compressed SQL mutation.
    let raw = serde_json::to_string(version).unwrap();
    let escaped = serde_json::to_vec(&raw).unwrap().len();
    eprintln!(
        "{issue} view={id} plan_json_bytes={} raw_version_bytes={} escaped_version_bytes={escaped}",
        serde_json::to_vec(plan).unwrap().len(),
        raw.len(),
    );
    escaped
}

async fn ingest_readings(router: &Router) {
    // A: (seconds, p) = (0, 0), (125, 7200), (375, 3600).
    // B has no predecessor and must not enter either aggregate.
    let row = |id: &str, asset: &str, seconds: i64, channel: i64, a: i64| {
        json!({
            "event_id": id, "asset_id": asset, "unix_ns": seconds * 1_000_000_000,
            "channel": channel, "a": a, "b": 50, "c": 360, "d": 190
        })
    };
    create(
        router,
        "/v1/relations/readings/ingest",
        json!({
            "relation_version": "v1", "stream_id": "readings-stream",
            "partition_id": 0, "start_offset_inclusive": 0,
            "rows": [
                row("a0", "A", 0, 1, 0), row("a1", "A", 125, 1, 100),
                row("b0", "B", 200, 1, 100), row("a2", "A", 375, 2, 100)
            ]
        }),
    )
    .await;
}

async fn backfill(
    router: &Router,
    db: &RhizaKvMetaStore,
    id: &str,
) -> StandingRuntimeCheckpointPointer {
    let (status, body) = call_json(
        router,
        Method::POST,
        &format!("/v1/views/{id}/backfill"),
        Some(json!({
            "action": "step",
            "budget": {
                "batch_limit": 1, "max_rows": 4000,
                "max_bytes": 67108864, "max_duration_ms": 30000
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "backfill {id}: {body}");
    assert_eq!(body["materialization"]["complete"], true, "{id}: {body}");
    let pointer = checkpoint(db, id).await;
    assert_eq!(pointer.view_id, id);
    assert_eq!(
        body["materialization"]["checkpoint_epoch"], pointer.logical_epoch,
        "{id}: {body}"
    );
    pointer
}

async fn assert_energy(router: &Router, id: &str, epoch: u64) {
    let (status, body) = call_json(
        router,
        Method::POST,
        &format!("/v1/views/{id}/query"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "query {id}: {body}");
    assert_eq!(body["logical_epoch"], epoch, "{body}");
    assert!(body.get("next_page_token").is_none(), "{body}");
    let rows = body["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2, "{body}");
    for (bucket, wh) in [(0.0, 0.125), (1.0, 0.375)] {
        let row = rows
            .iter()
            .find(|row| row["bucket_id"].as_f64() == Some(bucket))
            .unwrap_or_else(|| panic!("missing bucket {bucket}: {body}"));
        assert_eq!(row["asset_id"], "A", "{body}");
        assert_eq!(row["value_wh"].as_f64(), Some(wh), "{body}");
    }
}

const FORMER_PREFLIGHT_LIMIT: usize = 128 * 1024;

// Size the uncompressed, escaped argument against Velorix's former 128 KiB
// preflight threshold. This is not a native Rhiza limit.
fn former_preflight_padding(committed: &ActiveViewRegistrySnapshotV1) -> usize {
    let version = serde_json::to_string(&committed.records[0]).unwrap();
    let escaped = serde_json::to_vec(&version).unwrap().len();
    let copies = version.matches("voltage").count();
    assert!(copies >= 2 && escaped < FORMER_PREFLIGHT_LIMIT);
    (FORMER_PREFLIGHT_LIMIT - escaped).div_ceil(copies)
}

struct CommittedViews {
    registry: ActiveViewRegistrySnapshotV1,
    pointers: Vec<StandingRuntimeCheckpointPointer>,
}

async fn retry_oversized_description(
    router: &Router,
    db: &RhizaKvMetaStore,
    committed: &ActiveViewRegistrySnapshotV1,
) -> StandingRuntimeCheckpointPointer {
    let id = "asset_retry";
    let mut view = view_request(id, "/asset-retry", SQL_97);
    // Deterministic noise survives compression but fits the HTTP and gRPC envelopes.
    // The description belongs to the active record, not the immutable bootstrap.
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut seed = 0x97ab_41c5_6e83_2df1_u64;
    let description = (0..180 * 1024)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            ALPHABET[(seed % ALPHABET.len() as u64) as usize] as char
        })
        .collect::<String>();
    let mut oversized = view.clone();
    oversized["description"] = Value::String(description);
    let (status, body) = call_json(router, Method::POST, "/v1/views", Some(oversized)).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
    let details = &body["details"];
    assert_eq!(details["operation"], "create_active_view_record", "{body}");
    let limit = details["preflight_limit_bytes"].as_u64().unwrap();
    let estimate = details["estimated_bytes"].as_u64().unwrap();
    assert!(limit > 0 && estimate > limit, "{body}");
    assert!(details["statement_count"].as_u64().unwrap() > 0, "{body}");
    assert!(registry(db).await == *committed, "413 changed the registry");
    let bootstrap = db
        .read_view_bootstrap("default", id, id)
        .await
        .unwrap()
        .expect("active-record rejection should leave the bootstrap intact");

    // Change only the API metadata; reuse the same view ID, SQL and bootstrap.
    view["description"] = json!("short");
    create(router, "/v1/views", view).await;
    let retried = db.read_view_bootstrap("default", id, id).await.unwrap();
    assert_eq!(retried.as_ref(), Some(&bootstrap));
    let next = registry(db).await;
    assert_eq!(next.records.len(), committed.records.len() + 1);
    for previous in &committed.records {
        assert!(
            next.records.contains(previous),
            "retry changed a prior view"
        );
    }
    check_declaration("issue97", id, &next, &bootstrap, Some(SQL_97));
    let version = next.records.iter().find(|v| v.record.view_id == id);
    let api = version.unwrap().record.api.as_ref().unwrap();
    assert_eq!(api.description.as_deref(), Some("short"));
    backfill(router, db, id).await
}

async fn register_and_checkpoint(
    router: &Router,
    db: &RhizaKvMetaStore,
    case: Case,
) -> CommittedViews {
    create(router, "/v1/relations", readings_catalog()).await;
    register_view(router, db, case.issue(), VIEW, "/asset-energy", case.sql()).await;
    ingest_readings(router).await;
    let mut pointers = vec![backfill(router, db, VIEW).await];
    let mut committed = registry(db).await;
    assert_eq!(committed.records.len(), 1);

    if matches!(case, Case::Wide) {
        // Keep the regular view committed while creating two independent
        // variants. Only the unused inner alias changes. The 2,400-digit
        // case probes the suspected native rejection, not a proven limit.
        let extra = former_preflight_padding(&committed);
        for (id, path, padding, over_limit) in [
            ("asset_native", "/asset-native", 2_400, false),
            ("asset_excess", "/asset-excess", extra, true),
        ] {
            let alias = format!("AS voltage{},", "0".repeat(padding));
            let sql = SQL_97.replace("AS voltage,", &alias);
            assert_eq!(sql.len(), SQL_97.len() + padding);
            eprintln!("issue97 view={id} alias_extra={padding}");
            let escaped = register_view(router, db, case.issue(), id, path, &sql).await;
            assert_eq!(
                escaped >= FORMER_PREFLIGHT_LIMIT,
                over_limit,
                "{id}: unexpected uncompressed SQL argument size {escaped}"
            );
            pointers.push(backfill(router, db, id).await);
            let next = registry(db).await;
            assert_eq!(next.records.len(), pointers.len());
            for previous in &committed.records {
                assert!(
                    next.records.contains(previous),
                    "creating {id} changed {}",
                    previous.record.view_id
                );
            }
            committed = next;
        }
        pointers.push(retry_oversized_description(router, db, &committed).await);
        committed = registry(db).await;
    }
    CommittedViews {
        registry: committed,
        pointers,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_lag_sum_survives_rhiza_reopen() {
    exercise_reopen(Case::Nested, "memory", memory_store()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wide_lag_sum_survives_rhiza_reopen() {
    exercise_reopen(Case::Wide, "memory", memory_store()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_98_narrow_lag_sum_on_default_worker() {
    assert_default_worker_stack();
    exercise_reopen(Case::Narrow, "memory", memory_store()).await;
}

fn memory_store() -> impl Fn() -> Arc<dyn ObjectStore> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    move || Arc::clone(&store)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the disposable bucket from scripts/check-rhiza-registration-floci.sh"]
async fn floci_wide_lag_sum_survives_rhiza_reopen() {
    exercise_floci(Case::Wide).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the disposable bucket from scripts/check-rhiza-registration-floci.sh"]
async fn floci_issue_98_narrow_lag_sum_on_default_worker() {
    exercise_floci(Case::Narrow).await;
}

fn assert_default_worker_stack() {
    assert!(
        std::env::var_os("RUST_MIN_STACK").is_none(),
        "run the Rhiza regressions without a worker stack override"
    );
}

async fn exercise_floci(case: Case) {
    assert_default_worker_stack();
    for name in [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
    ] {
        assert!(std::env::var_os(name).is_none(), "unexpected {name}");
    }
    // Accept only a port, never an arbitrary URL, bucket or credential source.
    let port = std::env::var("VELORIX_ISSUE97_FLOCI_PORT")
        .expect("use scripts/check-rhiza-registration-floci.sh")
        .parse::<std::num::NonZeroU16>()
        .expect("invalid local Floci port");
    let issue = case.issue();
    exercise_reopen(case, "s3-compatible", || {
        Arc::new(
            AmazonS3Builder::new()
                .with_endpoint(format!("http://127.0.0.1:{port}"))
                .with_region("us-east-1")
                .with_bucket_name(format!("velorix-{issue}-{port}"))
                .with_access_key_id("local-test-access-key")
                .with_secret_access_key("local-test-secret-key")
                .with_allow_http(true)
                .with_virtual_hosted_style_request(false)
                .with_conditional_put(S3ConditionalPut::ETagMatch)
                .build()
                .unwrap(),
        )
    })
    .await;
}

// The parent helper hard-codes "memory" for both capability probes and ingest.
async fn registration_state(
    store: Arc<dyn ObjectStore>,
    meta: Arc<dyn MetaStore>,
    owner: &str,
    backend: &str,
) -> ApiState {
    let scope = scope();
    let probe = "rhiza-it-probe";
    let validated = validate_operator_authority(
        ObjectStoreAuthorityRef {
            store_id: scope.authority_store_id.clone(),
            namespace: scope.namespace.clone(),
        },
        store,
        backend,
        probe,
    )
    .await
    .unwrap();
    ApiState::from_validated_authority_with_ingest_admission_startup(validated, owner, false)
        .await
        .unwrap()
        .with_meta_store(meta)
        .with_authoritative_relation_ingest(
            owner,
            scope.namespace,
            scope.authority_store_id,
            backend,
            probe,
            30_000,
        )
        .unwrap()
        .with_experimental_advanced_view_features(true)
}

async fn exercise_reopen(
    case: Case,
    backend: &'static str,
    open_store: impl Fn() -> Arc<dyn ObjectStore>,
) {
    let issue = case.issue();
    let dir = tempdir().unwrap();
    let mut saved: Option<CommittedViews> = None;
    for phase in ["initial", "reopen"] {
        eprintln!("{issue} backend={backend} phase={phase}");
        // Recreate the S3 client; only the bucket survives the Rhiza reopen.
        let store = open_store();
        // Bind before opening the native Go node. Run fallible server setup
        // inside its task so a panic there cannot bypass the close below.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let db = RhizaKvMetaStore::open(dir.path().display().to_string(), issue)
            .await
            .unwrap();
        let service_db = db.clone();
        let mut server = tokio::spawn(async move {
            let service = MetaGrpcService::with_bearer_token(service_db, "issue-97-token").unwrap();
            Server::builder()
                .layer(
                    tower::ServiceBuilder::new()
                        .map_request(move |request| trace_write(issue, request)),
                )
                .add_service(
                    proto::velorix_meta_server::VelorixMetaServer::new(service)
                        .max_decoding_message_size(MAX_META_GRPC_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_META_GRPC_MESSAGE_BYTES),
                )
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                    let _ = stopped.await;
                })
                .await
        });
        // Keep cleanup outside the worker so a failed HTTP assertion still
        // shuts down the service and closes the database before tempdir removal.
        let native = db.clone();
        // The tokio::test root runs on the harness thread. Spawn the actual
        // registration and subsequent query on the multithreaded runtime.
        let harness = std::thread::current().id();
        let result = tokio::spawn(async move {
            assert_ne!(std::thread::current().id(), harness);
            // Verify persistence before startup. Never initialize on reopen.
            let snapshot = registry(&native).await;
            if let Some(committed) = &saved {
                assert!(
                    snapshot == committed.registry,
                    "registry changed across reopen"
                );
                assert!(snapshot.imported);
                for expected in &committed.pointers {
                    assert_eq!(&checkpoint(&native, &expected.view_id).await, expected);
                }
            } else {
                assert!(!snapshot.imported && snapshot.records.is_empty());
            }
            let client = GrpcMetaStore::connect_with_bearer_token(endpoint, "issue-97-token")
                .await
                .unwrap();
            assert!(
                registry(&client).await == snapshot,
                "gRPC registry mismatch"
            );
            if saved.is_none() {
                let outcome = client
                    .import_active_view_registry(ImportActiveViewRegistryRequestV1 {
                        scope: scope(),
                        records: Vec::new(),
                    })
                    .await
                    .unwrap();
                assert_eq!(outcome, ImportActiveViewRegistryOutcomeV1::Imported);
            }
            let state =
                registration_state(Arc::clone(&store), Arc::new(client), phase, backend).await;
            if let Some(committed) = &saved {
                assert_eq!(
                    state
                        .restore_standing_program_runtimes_from_active_views()
                        .await
                        .unwrap(),
                    committed.pointers.len()
                );
            }
            let router = app(state);
            let committed = match saved {
                Some(committed) => committed,
                None => register_and_checkpoint(&router, &native, case).await,
            };
            for pointer in &committed.pointers {
                let id = &pointer.view_id;
                assert_eq!(&checkpoint(&native, id).await, pointer, "changed {id}");
                let control = native
                    .read_view_bootstrap("default", id, id)
                    .await
                    .unwrap()
                    .unwrap();
                check_declaration(issue, id, &committed.registry, &control, None);
                let path = ObjectPath::from(pointer.checkpoint_key.as_str());
                let size = store.head(&path).await.unwrap().size;
                assert!(size > 0);
                let manifest = store.get(&path).await.unwrap().bytes().await.unwrap();
                assert_eq!(manifest.len() as u64, size);
                assert_eq!(stable_bytes_hash(&manifest), pointer.manifest_hash);
                eprintln!(
                    "{issue} backend={backend} phase={phase} view={id} manifest_bytes={size}"
                );
                assert_energy(&router, id, pointer.logical_epoch).await;
                assert_eq!(
                    &checkpoint(&native, id).await,
                    pointer,
                    "query replaced checkpoint for {id}"
                );
            }
            committed
        })
        .await;
        let _ = stop.send(());
        let shutdown = tokio::time::timeout(std::time::Duration::from_secs(10), &mut server).await;
        if shutdown.is_err() {
            server.abort();
            let _ = server.await;
        }
        db.close().await.unwrap();
        shutdown
            .expect("metadata shutdown timed out")
            .unwrap()
            .unwrap();
        saved = Some(result.unwrap());
    }
    dir.close().unwrap();
}
