use super::*;
use crate::example_fixtures::public_relation_registration;
use arrow::ipc::reader::StreamReader;
use std::io::Cursor;

async fn call_raw_with_auth(
    router: &Router,
    method: Method,
    uri: &str,
    auth: Option<&str>,
    accept: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, axum::http::HeaderMap, bytes::Bytes) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(auth) = auth {
        builder = builder.header(header::AUTHORIZATION, auth);
    }
    if let Some(accept) = accept {
        builder = builder.header(header::ACCEPT, accept);
    }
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
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, headers, bytes)
}

fn json_body(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or_else(|err| {
        panic!(
            "expected JSON body, got {:?}: {err}",
            String::from_utf8_lossy(bytes)
        )
    })
}

async fn seeded_auth_state(
    api_token: Option<&str>,
    admin_token: Option<&str>,
    owner_id: &str,
) -> (ApiState, Arc<InMemoryMetaStore>) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta = Arc::new(InMemoryMetaStore::default());
    let mut state = tests::with_initialized_active_view_meta_store(
        test_api_state_with_store(store, owner_id, false).await,
        Arc::new(tests::DurableCapabilityMetaStore::new((*meta).clone())),
    )
    .await;
    if let Some(token) = api_token {
        state = state.with_api_bearer_token(token).unwrap();
    }
    if let Some(token) = admin_token {
        state = state.with_admin_bearer_token(token).unwrap();
    }
    (state, meta)
}

#[tokio::test]
async fn require_api_auth_protects_v1_routes_and_leaves_healthz_open() {
    let (state, _) = seeded_auth_state(
        Some("api-secret-token"),
        Some("admin-secret-token"),
        "auth-owner",
    )
    .await;
    let router = app(state);

    let (health, _, _) =
        call_raw_with_auth(&router, Method::GET, "/healthz", None, None, None).await;
    assert_eq!(health, StatusCode::OK);

    for (method, path, body) in [
        (Method::GET, "/v1/views", None),
        (
            Method::POST,
            "/v1/relations",
            Some(public_relation_registration(
                &test_relation_catalog_for_e2e(
                    "auth_rel",
                    &[("id", VelorixLogicalTypeV1::Utf8, false)],
                ),
            )),
        ),
    ] {
        let (missing, _, _) =
            call_raw_with_auth(&router, method.clone(), path, None, None, body.clone()).await;
        assert_eq!(missing, StatusCode::UNAUTHORIZED, "missing token on {path}");

        let (wrong, _, _) = call_raw_with_auth(
            &router,
            method.clone(),
            path,
            Some("Bearer wrong-token"),
            None,
            body.clone(),
        )
        .await;
        assert_eq!(wrong, StatusCode::UNAUTHORIZED, "wrong token on {path}");

        let (ok, _, _) = call_raw_with_auth(
            &router,
            method,
            path,
            Some("Bearer api-secret-token"),
            None,
            body,
        )
        .await;
        assert!(
            ok.is_success(),
            "valid api bearer token should succeed on {path}, got {ok}"
        );
    }
}

#[tokio::test]
async fn require_admin_auth_fails_closed_without_admin_token_when_api_auth_enabled() {
    let (state, _) = seeded_auth_state(Some("api-secret-token"), None, "admin-fail-closed").await;
    let router = app(state);

    for (path, body) in [
        (
            "/v1/admin/import-active-view-registry",
            json!({"confirm_writers_stopped": true}),
        ),
        ("/v1/standing-runtime/owners", json!({})),
    ] {
        let (status, _, bytes) = call_raw_with_auth(
            &router,
            Method::POST,
            path,
            Some("Bearer api-secret-token"),
            None,
            Some(body),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "expected 503 fail-closed on {path}, got {}: {}",
            status,
            String::from_utf8_lossy(&bytes)
        );
        assert!(
            String::from_utf8_lossy(&bytes).contains("admin_auth_required"),
            "unexpected error body: {}",
            String::from_utf8_lossy(&bytes)
        );
    }
}

#[tokio::test]
async fn admin_routes_enforce_distinct_admin_token_and_exercise_import_and_owners() {
    let (state, _meta) = seeded_auth_state(
        Some("api-secret-token"),
        Some("admin-secret-token"),
        "owner-a",
    )
    .await;
    let router = app(state.clone());

    // Register a relation and create a view using API token.
    let (st, _, body) = call_raw_with_auth(
        &router,
        Method::POST,
        "/v1/relations",
        Some("Bearer api-secret-token"),
        None,
        Some(public_relation_registration(
            &test_relation_catalog_for_e2e(
                "admin_scores",
                &[
                    ("user_id", VelorixLogicalTypeV1::Utf8, false),
                    ("score", VelorixLogicalTypeV1::Int64, false),
                ],
            ),
        )),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&body)
    );

    let (st, _, body) = call_raw_with_auth(
        &router,
        Method::POST,
        "/v1/views",
        Some("Bearer api-secret-token"),
        None,
        Some(json!({
            "view_id": "v_admin_scores",
            "input_relation_id": "admin_scores",
            "input_relation_version": "2026-08-14.v1",
            "sql": "SELECT user_id, score FROM admin_scores"
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&body)
    );

    let active = tests::read_test_active_view(&state, "v_admin_scores")
        .await
        .unwrap();
    tests::update_test_active_view_lifecycle(
        &state,
        &active.spec.view_id,
        &active.spec_hash,
        MaterializedViewLifecycleStatus::standing_runtime(),
    )
    .await
    .unwrap();

    // Reject missing, wrong, and API bearer tokens on admin routes.
    for auth in [
        None,
        Some("Bearer wrong-admin"),
        Some("Bearer api-secret-token"),
    ] {
        let (st, _, _) = call_raw_with_auth(
            &router,
            Method::POST,
            "/v1/admin/import-active-view-registry",
            auth,
            None,
            Some(json!({"confirm_writers_stopped": true})),
        )
        .await;
        assert_eq!(st, StatusCode::UNAUTHORIZED, "auth={auth:?}");

        let (st, _, _) = call_raw_with_auth(
            &router,
            Method::POST,
            "/v1/standing-runtime/owners",
            auth,
            None,
            Some(json!({})),
        )
        .await;
        assert_eq!(st, StatusCode::UNAUTHORIZED, "auth={auth:?}");
    }

    // confirm_writers_stopped=false must be rejected with 400.
    let (st, _, bytes) = call_raw_with_auth(
        &router,
        Method::POST,
        "/v1/admin/import-active-view-registry",
        Some("Bearer admin-secret-token"),
        None,
        Some(json!({"confirm_writers_stopped": false})),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "{}",
        String::from_utf8_lossy(&bytes)
    );

    // Against an already-mutated registry, import fails closed with 409 Conflict.
    let (st, _, bytes) = call_raw_with_auth(
        &router,
        Method::POST,
        "/v1/admin/import-active-view-registry",
        Some("Bearer admin-secret-token"),
        None,
        Some(json!({"confirm_writers_stopped": true})),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    assert!(
        String::from_utf8_lossy(&bytes).contains("changed during import"),
        "{}",
        String::from_utf8_lossy(&bytes)
    );

    // Against an uninitialized active-view Meta registry, first import returns 201 and second returns 200 duplicate.
    let (uninit_state, _uninit_meta) = tests::test_api_state_with_uninitialized_active_registry(
        Arc::new(InMemory::new()),
        "import-owner",
    )
    .await;
    let uninit_router = app(uninit_state
        .with_api_bearer_token("api-secret-token")
        .unwrap()
        .with_admin_bearer_token("admin-secret-token")
        .unwrap());
    let (st, _, bytes) = call_raw_with_auth(
        &uninit_router,
        Method::POST,
        "/v1/admin/import-active-view-registry",
        Some("Bearer admin-secret-token"),
        None,
        Some(json!({"confirm_writers_stopped": true})),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    assert_eq!(json_body(&bytes)["outcome"], "imported");

    let (st, _, bytes) = call_raw_with_auth(
        &uninit_router,
        Method::POST,
        "/v1/admin/import-active-view-registry",
        Some("Bearer admin-secret-token"),
        None,
        Some(json!({"confirm_writers_stopped": true})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&bytes));
    assert_eq!(json_body(&bytes)["outcome"], "duplicate");

    // Acquire and renew standing-runtime owner via admin route.
    let (st, _, bytes) = call_raw_with_auth(
        &router,
        Method::POST,
        "/v1/standing-runtime/owners",
        Some("Bearer admin-secret-token"),
        None,
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&bytes));
    let acquired = json_body(&bytes);
    assert_eq!(acquired["local_owner_id"], state.owner_id);
    let first_outcome = acquired["outcomes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["view_id"] == "v_admin_scores")
        .unwrap();
    assert!(
        matches!(
            first_outcome["outcome"].as_str(),
            Some("acquired" | "renewed")
        ),
        "{acquired}"
    );

    let (st, _, bytes) = call_raw_with_auth(
        &router,
        Method::POST,
        "/v1/standing-runtime/owners",
        Some("Bearer admin-secret-token"),
        None,
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&bytes));
    let renewed = json_body(&bytes);
    let second_outcome = renewed["outcomes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["view_id"] == "v_admin_scores")
        .unwrap();
    assert_eq!(second_outcome["outcome"], "renewed", "{renewed}");

    // Second owner against the same store/meta hits owner conflict.
    let mut state_b = state.clone();
    state_b.owner_id = "owner-b".to_string();
    let router_b = app(state_b);
    let (st, _, bytes) = call_raw_with_auth(
        &router_b,
        Method::POST,
        "/v1/standing-runtime/owners",
        Some("Bearer admin-secret-token"),
        None,
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&bytes));
    let conflict = json_body(&bytes);
    let conflict_outcome = conflict["outcomes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["view_id"] == "v_admin_scores")
        .unwrap();
    assert_eq!(conflict_outcome["outcome"], "conflict", "{conflict}");
    assert_eq!(
        conflict_outcome["current_owner"]["owner_id"],
        state.owner_id
    );
}

#[tokio::test]
async fn post_v1_query_contract_covers_arrow_join_params_policy_errors_and_202() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let state = tests::with_initialized_active_view_meta_store(
        test_api_state_with_store(store, "query-contract-owner", false).await,
        Arc::new(tests::DurableCapabilityMetaStore::new(
            InMemoryMetaStore::default(),
        )),
    )
    .await;
    state
        .query_policy_catalog()
        .unwrap()
        .create_for_production_table_scan(
            "default",
            "contract-policy",
            QueryPolicy {
                max_concurrent_queries: Some(2),
                ..QueryPolicy::default()
            },
        )
        .await
        .unwrap();
    let router = app(state.clone());

    for catalog in [
        test_relation_catalog_for_e2e(
            "q_orders",
            &[
                ("order_id", VelorixLogicalTypeV1::Utf8, false),
                ("customer_id", VelorixLogicalTypeV1::Utf8, false),
                ("amount", VelorixLogicalTypeV1::Int64, false),
            ],
        ),
        test_relation_catalog_for_e2e(
            "q_customers",
            &[
                ("customer_id", VelorixLogicalTypeV1::Utf8, false),
                ("region", VelorixLogicalTypeV1::Utf8, false),
            ],
        ),
    ] {
        let res = call_json(
            &router,
            Method::POST,
            "/v1/relations",
            public_relation_registration(&catalog),
        )
        .await;
        assert_eq!(res.0, StatusCode::CREATED, "{}", res.1);
    }

    for (view_id, rel, sql) in [
        (
            "vq_orders",
            "q_orders",
            "SELECT order_id, customer_id, amount FROM q_orders WHERE amount > 0",
        ),
        (
            "vq_customers",
            "q_customers",
            "SELECT customer_id, region FROM q_customers",
        ),
    ] {
        let res = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id": view_id,
                "input_relation_id": rel,
                "input_relation_version": "2026-08-14.v1",
                "sql": sql
            }),
        )
        .await;
        assert_eq!(res.0, StatusCode::CREATED, "{}", res.1);
    }

    let res = call_json(
        &router,
        Method::POST,
        "/v1/ingest",
        json!({
            "relation_id": "q_orders",
            "relation_version": "2026-08-14.v1",
            "stream_id": "s-q-orders",
            "partition_id": 0,
            "start_offset_inclusive": 0,
            "rows": [
                { "order_id": "o1", "customer_id": "c1", "amount": 10 },
                { "order_id": "o2", "customer_id": "c1", "amount": 30 },
                { "order_id": "o3", "customer_id": "c2", "amount": 20 }
            ]
        }),
    )
    .await;
    assert_eq!(res.0, StatusCode::CREATED, "{}", res.1);

    let res = call_json(
        &router,
        Method::POST,
        "/v1/ingest",
        json!({
            "relation_id": "q_customers",
            "relation_version": "2026-08-14.v1",
            "stream_id": "s-q-customers",
            "partition_id": 0,
            "start_offset_inclusive": 0,
            "rows": [
                { "customer_id": "c1", "region": "east" },
                { "customer_id": "c2", "region": "west" }
            ]
        }),
    )
    .await;
    assert_eq!(res.0, StatusCode::CREATED, "{}", res.1);

    // 1. JSON vs Arrow IPC parity.
    let sql_single = "SELECT order_id, amount FROM vq_orders ORDER BY order_id";
    let (st_json, hdr_json, body_json) = call_raw_with_auth(
        &router,
        Method::POST,
        "/v1/query",
        None,
        Some("application/json"),
        Some(json!({"sql": sql_single})),
    )
    .await;
    assert_eq!(
        st_json,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&body_json)
    );
    assert_eq!(hdr_json[header::CONTENT_TYPE], "application/json");
    let json_rows = json_body(&body_json)["rows"].as_array().unwrap().clone();
    assert_eq!(json_rows.len(), 3);

    let (st_arrow, hdr_arrow, body_arrow) = call_raw_with_auth(
        &router,
        Method::POST,
        "/v1/query",
        None,
        Some("application/vnd.apache.arrow.stream"),
        Some(json!({"sql": sql_single})),
    )
    .await;
    assert_eq!(
        st_arrow,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&body_arrow)
    );
    assert_eq!(
        hdr_arrow[header::CONTENT_TYPE],
        "application/vnd.apache.arrow.stream"
    );
    let batches = StreamReader::try_new(Cursor::new(&body_arrow), None)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let arrow_rows = record_batches_to_json_rows(&batches).unwrap();
    assert_eq!(arrow_rows, json_rows);

    // 2. Cross-view JOIN + parameter binding + valid query_policy_id.
    let (st, _, bytes) = call_raw_with_auth(
        &router,
        Method::POST,
        "/v1/query",
        None,
        Some("application/json"),
        Some(json!({
            "sql": "SELECT c.region, o.order_id, o.amount FROM vq_orders o JOIN vq_customers c ON o.customer_id = c.customer_id WHERE o.amount >= {{context.params.min_amount | is_required}} ORDER BY o.order_id",
            "parameters": { "min_amount": 20 },
            "query_policy_id": "contract-policy"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&bytes));
    assert_eq!(
        json_body(&bytes)["rows"],
        json!([
            { "region": "east", "order_id": "o2", "amount": 30 },
            { "region": "west", "order_id": "o3", "amount": 20 }
        ])
    );

    // 3. Unknown query_policy_id fails cleanly.
    let (st, _, bytes) = call_raw_with_auth(
        &router,
        Method::POST,
        "/v1/query",
        None,
        Some("application/json"),
        Some(json!({
            "sql": "SELECT * FROM vq_orders",
            "query_policy_id": "missing-policy"
        })),
    )
    .await;
    assert!(
        st == StatusCode::BAD_REQUEST || st == StatusCode::NOT_FOUND,
        "unexpected status {st}: {}",
        String::from_utf8_lossy(&bytes)
    );

    // 4. SELECT 1 fails closed.
    let (st, _, bytes) = call_raw_with_auth(
        &router,
        Method::POST,
        "/v1/query",
        None,
        Some("application/json"),
        Some(json!({"sql": "SELECT 1"})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(
        String::from_utf8_lossy(&bytes)
            .contains("must reference at least one admitted materialized view"),
        "{}",
        String::from_utf8_lossy(&bytes)
    );

    // 5. Referencing raw registered relation fails closed.
    let (st, _, bytes) = call_raw_with_auth(
        &router,
        Method::POST,
        "/v1/query",
        None,
        Some("application/json"),
        Some(json!({"sql": "SELECT * FROM q_orders"})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(
        String::from_utf8_lossy(&bytes).contains("is not an admitted materialized view"),
        "{}",
        String::from_utf8_lossy(&bytes)
    );

    // 6. Confirm /v1/openapi.json does NOT advertise /v1/query (CLI contract).
    let (st, _, bytes) =
        call_raw_with_auth(&router, Method::GET, "/v1/openapi.json", None, None, None).await;
    assert_eq!(st, StatusCode::OK);
    let spec = json_body(&bytes);
    assert!(
        spec["paths"].get("/v1/query").is_none(),
        "/v1/openapi.json must not expose /v1/query"
    );
}

#[tokio::test]
async fn post_v1_query_returns_202_when_demand_materialization_is_incomplete() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta = Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let state = test_authoritative_api_state_with_store(store, "query-202-owner", meta).await;
    let router = app(state);

    let scores = test_scores_catalog();
    let res = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        public_relation_registration(&scores),
    )
    .await;
    assert_eq!(res.0, StatusCode::CREATED, "{}", res.1);

    // Ingest 2 separate batches so DemandBudget::default() (batch_limit=1) stops after 1 batch.
    for (offset, user_id, score) in [(0, "alice", 10), (1, "bob", 20)] {
        let res = call_json(
            &router,
            Method::POST,
            "/v1/relations/scores/ingest",
            json!({
                "relation_version": "2026-05-24.v1",
                "stream_id": "s-q-202",
                "partition_id": 0,
                "start_offset_inclusive": offset,
                "rows": [{ "user_id": user_id, "score": score }]
            }),
        )
        .await;
        assert_eq!(res.0, StatusCode::CREATED, "{}", res.1);
    }

    let res = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id": "v_scores_demand_202",
            "input_relation_id": "scores",
            "input_relation_version": "2026-05-24.v1",
            "sql": "SELECT user_id, SUM(score) AS total FROM scores GROUP BY user_id"
        }),
    )
    .await;
    assert_eq!(res.0, StatusCode::CREATED, "{}", res.1);

    let (st, _, bytes) = call_raw_with_auth(
        &router,
        Method::POST,
        "/v1/query",
        None,
        Some("application/json"),
        Some(json!({"sql": "SELECT user_id, total FROM v_scores_demand_202 ORDER BY user_id"})),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::ACCEPTED,
        "first POST /v1/query must return 202 when >1 batch pending: {}",
        String::from_utf8_lossy(&bytes)
    );
    let pending = json_body(&bytes);
    assert_eq!(pending["materialization"]["complete"], false, "{pending}");
}
