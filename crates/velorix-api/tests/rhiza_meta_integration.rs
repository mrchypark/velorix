#![cfg(feature = "rhiza-backend")]

use std::sync::Arc;

use axum::{
    body::Body,
    http::{header, Method, Request, StatusCode},
    Router,
};
use object_store::{memory::InMemory, ObjectStore};
use serde_json::{json, Value};
use tempfile::tempdir;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tower::ServiceExt as _;
use velorix_api::{app, ApiState};
use velorix_control::{
    meta_admin::{
        proto, ActiveViewRegistryReadRequestV1, ActiveViewRegistryScopeV1, GrpcMetaStore,
        ImportActiveViewRegistryRequestV1, MetaGrpcService, MetaStore, RhizaKvMetaStore,
    },
    operator_authority::{validate_operator_authority, ObjectStoreAuthorityRef},
};

async fn call_json(
    router: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::ACCEPT, "application/json");
    let payload = match body {
        Some(value) => {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let response = router
        .clone()
        .oneshot(builder.body(payload).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes) }));
    (status, json)
}

async fn build_api_state(
    store: Arc<dyn ObjectStore>,
    meta: Arc<dyn MetaStore>,
    owner_id: &str,
) -> ApiState {
    let validated = validate_operator_authority(
        ObjectStoreAuthorityRef {
            store_id: "rhiza-it".to_string(),
            namespace: "ns-four-views".to_string(),
        },
        store,
        "memory",
        "rhiza-it-probe",
    )
    .await
    .unwrap();
    let scope = ActiveViewRegistryScopeV1 {
        authority_store_id: "rhiza-it".to_string(),
        namespace: "ns-four-views".to_string(),
    };
    let snapshot = meta
        .read_active_view_registry_snapshot(ActiveViewRegistryReadRequestV1 {
            scope: scope.clone(),
        })
        .await
        .unwrap();
    if !snapshot.imported {
        meta.import_active_view_registry(ImportActiveViewRegistryRequestV1 {
            scope,
            records: Vec::new(),
        })
        .await
        .unwrap();
    }
    ApiState::from_validated_authority_with_ingest_admission_startup(validated, owner_id, false)
        .await
        .unwrap()
        .with_meta_store(meta)
        .with_authoritative_relation_ingest(
            owner_id,
            "ns-four-views",
            "rhiza-it",
            "memory",
            "rhiza-it-probe",
            30_000,
        )
        .unwrap()
}

fn events_catalog() -> Value {
    json!({
        "catalog": {
            "relation_schema": {
                "relation_id": "raw_events",
                "relation_name": "raw_events",
                "relation_version": "2026-08-14.v1",
                "columns": [
                    {
                        "column_id": "event_id",
                        "name": "event_id",
                        "logical_type": { "kind": "utf8" },
                        "physical_arrow_type": { "kind": "utf8" },
                        "nullable": false,
                        "ordinal": 0
                    },
                    {
                        "column_id": "device_id",
                        "name": "device_id",
                        "logical_type": { "kind": "utf8" },
                        "physical_arrow_type": { "kind": "utf8" },
                        "nullable": false,
                        "ordinal": 1
                    },
                    {
                        "column_id": "event_time",
                        "name": "event_time",
                        "logical_type": { "kind": "int64" },
                        "physical_arrow_type": { "kind": "int64" },
                        "nullable": false,
                        "ordinal": 2
                    },
                    {
                        "column_id": "reading",
                        "name": "reading",
                        "logical_type": { "kind": "int64" },
                        "physical_arrow_type": { "kind": "int64" },
                        "nullable": false,
                        "ordinal": 3
                    }
                ],
                "primary_key_column_ids": ["event_id"],
                "allowed_operations": ["insert"],
                "event_time_column_id": "event_time"
            },
            "adapter_id": "incremental-adapter-generic-v1"
        }
    })
}

fn devices_catalog() -> Value {
    json!({
        "catalog": {
            "relation_schema": {
                "relation_id": "raw_devices",
                "relation_name": "raw_devices",
                "relation_version": "2026-08-14.v1",
                "columns": [
                    {
                        "column_id": "device_id",
                        "name": "device_id",
                        "logical_type": { "kind": "utf8" },
                        "physical_arrow_type": { "kind": "utf8" },
                        "nullable": false,
                        "ordinal": 0
                    },
                    {
                        "column_id": "site",
                        "name": "site",
                        "logical_type": { "kind": "utf8" },
                        "physical_arrow_type": { "kind": "utf8" },
                        "nullable": false,
                        "ordinal": 1
                    }
                ],
                "primary_key_column_ids": ["device_id"],
                "allowed_operations": ["insert"],
                "event_time_column_id": null
            },
            "adapter_id": "incremental-adapter-generic-v1"
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rhiza_backed_api_supports_four_views_join_tumble_and_restart() {
    let dir = tempdir().unwrap();
    let rhiza = RhizaKvMetaStore::open(dir.path().display().to_string(), "api-it-node")
        .await
        .unwrap();
    let service = MetaGrpcService::with_bearer_token(rhiza.clone(), "it-meta-token").unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(
        Server::builder()
            .add_service(proto::velorix_meta_server::VelorixMetaServer::new(service))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stop_rx.await;
            }),
    );

    let endpoint = format!("http://{addr}");
    let meta: Arc<dyn MetaStore> = Arc::new(
        GrpcMetaStore::connect_with_bearer_token(endpoint.clone(), "it-meta-token")
            .await
            .unwrap(),
    );
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let state = build_api_state(Arc::clone(&store), Arc::clone(&meta), "api-it-1").await;
    let router = app(state);

    // 1. Register 2 relations.
    for body in [events_catalog(), devices_catalog()] {
        let (st, resp) = call_json(&router, Method::POST, "/v1/relations", Some(body)).await;
        assert_eq!(st, StatusCode::CREATED, "register relation failed: {resp}");
    }

    // 2. Declare 4 distinct views in one namespace (exceeding the legacy 128 KiB / 2-view cap).
    let view_specs = [
        json!({
            "view_id": "v_events_high",
            "input_relation_id": "raw_events",
            "input_relation_version": "2026-08-14.v1",
            "sql": "SELECT event_id, device_id, reading FROM raw_events WHERE reading >= 10"
        }),
        json!({
            "view_id": "v_events_by_device",
            "input_relation_id": "raw_events",
            "input_relation_version": "2026-08-14.v1",
            "sql": "SELECT device_id, SUM(reading) AS total_reading, COUNT(*) AS event_count FROM raw_events GROUP BY device_id"
        }),
        json!({
            "view_id": "v_events_tumble_60s",
            "input_relation_id": "raw_events",
            "input_relation_version": "2026-08-14.v1",
            "sql": "SELECT device_id, window_start, window_end, SUM(reading) AS win_sum, COUNT(*) AS win_cnt FROM tumble(raw_events, event_time, interval '60 seconds') GROUP BY device_id, window_start, window_end"
        }),
        json!({
            "view_id": "v_events_device_join",
            "input_relation_refs": [
                { "relation_id": "raw_events", "relation_version": "2026-08-14.v1" },
                { "relation_id": "raw_devices", "relation_version": "2026-08-14.v1" }
            ],
            "sql": "SELECT e.event_id, d.site, e.reading FROM raw_events e INNER JOIN raw_devices d ON e.device_id = d.device_id"
        }),
    ];
    for spec in view_specs {
        let view_id = spec["view_id"].as_str().unwrap().to_string();
        let (st, resp) = call_json(&router, Method::POST, "/v1/views", Some(spec)).await;
        assert_eq!(
            st,
            StatusCode::CREATED,
            "create view {view_id} failed: {resp}"
        );
    }

    // 3. Ingest authoritative rows into both relations.
    let (st, resp) = call_json(
        &router,
        Method::POST,
        "/v1/relations/raw_devices/ingest",
        Some(json!({
            "relation_id": "raw_devices",
            "relation_version": "2026-08-14.v1",
            "stream_id": "s-devices",
            "partition_id": 0,
            "start_offset_inclusive": 0,
            "rows": [
                { "device_id": "d1", "site": "seoul" },
                { "device_id": "d2", "site": "busan" }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "ingest raw_devices failed: {resp}");

    let (st, resp) = call_json(
        &router,
        Method::POST,
        "/v1/relations/raw_events/ingest",
        Some(json!({
            "relation_id": "raw_events",
            "relation_version": "2026-08-14.v1",
            "stream_id": "s-events",
            "partition_id": 0,
            "start_offset_inclusive": 0,
            "rows": [
                { "event_id": "e1", "device_id": "d1", "event_time": 10_000_000_000i64, "reading": 5 },
                { "event_id": "e2", "device_id": "d1", "event_time": 20_000_000_000i64, "reading": 15 },
                { "event_id": "e3", "device_id": "d2", "event_time": 30_000_000_000i64, "reading": 25 }
            ],
            "event_time_watermark": {
                "event_time_column_id": "event_time",
                "max_observed_event_time_ns": 120_000_000_000i64,
                "watermark_ns": 120_000_000_000i64
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "ingest raw_events failed: {resp}");

    // 4. Drive demand / query all 4 views until settled, then verify restart.
    let mut query_results = std::collections::BTreeMap::new();
    for view_id in [
        "v_events_high",
        "v_events_by_device",
        "v_events_tumble_60s",
        "v_events_device_join",
    ] {
        let mut last = (StatusCode::ACCEPTED, json!({}));
        for _ in 0..64 {
            last = call_json(
                &router,
                Method::POST,
                &format!("/v1/views/{view_id}/query"),
                Some(json!({})),
            )
            .await;
            if last.0 != StatusCode::ACCEPTED {
                break;
            }
        }
        assert_eq!(
            last.0,
            StatusCode::OK,
            "view {view_id} query failed: {last:?}"
        );
        query_results.insert(view_id.to_string(), last.1["rows"].clone());
    }
    assert_eq!(query_results["v_events_high"].as_array().unwrap().len(), 2);
    assert_eq!(
        query_results["v_events_by_device"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        query_results["v_events_tumble_60s"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        query_results["v_events_device_join"]
            .as_array()
            .unwrap()
            .len(),
        3
    );

    // 5. Cross-view POST /v1/query works across Rhiza-registered views.
    let (st, joined) = call_json(
        &router,
        Method::POST,
        "/v1/query",
        Some(json!({
            "sql": "SELECT site, SUM(reading) AS total FROM v_events_device_join GROUP BY site ORDER BY site"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "POST /v1/query failed: {joined}");
    assert_eq!(
        joined["rows"],
        json!([
            { "site": "busan", "total": 25 },
            { "site": "seoul", "total": 20 }
        ])
    );

    // 6. Recreate a fresh ApiState (simulating API restart) against the same RhizaKvMetaStore + store.
    let meta_restarted: Arc<dyn MetaStore> = Arc::new(
        GrpcMetaStore::connect_with_bearer_token(endpoint, "it-meta-token")
            .await
            .unwrap(),
    );
    let state_restarted = build_api_state(store, meta_restarted, "api-it-restarted").await;
    let router_restarted = app(state_restarted);

    let (st, listed) = call_json(&router_restarted, Method::GET, "/v1/views", None).await;
    assert_eq!(
        st,
        StatusCode::OK,
        "list views after restart failed: {listed}"
    );
    let listed_ids: std::collections::BTreeSet<String> = listed["views"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["view_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        listed_ids.len(),
        4,
        "expected 4 views after restart: {listed}"
    );

    for (view_id, expected_rows) in &query_results {
        let (st, resp) = call_json(
            &router_restarted,
            Method::POST,
            &format!("/v1/views/{view_id}/query"),
            Some(json!({})),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::OK,
            "view {view_id} after restart failed: {resp}"
        );
        assert_eq!(
            &resp["rows"], expected_rows,
            "view {view_id} rows drifted across API restart"
        );
    }

    let _ = stop_tx.send(());
    let _ = server.await;
    rhiza.close().await.unwrap();
}

#[path = "rhiza_meta_integration/issue_97.rs"]
mod issue_97;
