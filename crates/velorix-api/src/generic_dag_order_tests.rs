use super::*;

const VIEW: &str = "ordered_result";
const QUERY: &str = "/v1/views/ordered_result/query";

struct OrderedView {
    router: Router,
    store: Arc<dyn ObjectStore>,
    meta: Arc<dyn MetaStore>,
    clock: Arc<InMemoryMetaStore>,
    owner: String,
}

impl OrderedView {
    async fn create(
        catalogs: &[VelorixRelationCatalogV1],
        sql: &str,
        expected_keys: &[(&str, bool, bool)],
    ) -> Self {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (state, clock) =
            test_api_state_with_in_memory_meta(store.clone(), "ordered-dag", false).await;
        let state = state.with_experimental_advanced_view_features(false);
        let router = app(state.clone());
        let mut inputs = Vec::new();
        for catalog in catalogs {
            let registered = call_json(
                &router,
                Method::POST,
                "/v1/relations",
                json!({"catalog": public_catalog_fixture(catalog)}),
            )
            .await;
            assert_eq!(registered.0, StatusCode::CREATED, "{registered:?}");
            inputs.push(json!({
                "relation_id": catalog.relation_schema.relation_id,
                "relation_version": catalog.relation_schema.relation_version,
            }));
        }
        let created = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id": VIEW, "input_relation_refs": inputs, "sql": sql,
                "source_kind": "standing_view", "response_formats": ["arrow", "json"]
            }),
        )
        .await;
        assert_eq!(created.0, StatusCode::CREATED, "{sql}: {created:?}");
        let active = read_test_active_view(&state, VIEW).await.unwrap();
        let logical = active
            .runtime
            .as_ref()
            .unwrap()
            .logical_plan
            .as_ref()
            .unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected NativeDag for {sql}");
        };
        let keys: Vec<_> = plan
            .output_order
            .iter()
            .map(|key| (key.column.as_str(), key.descending, key.nulls_first))
            .collect();
        assert_eq!(keys, expected_keys, "{sql}");
        Self {
            router,
            store,
            meta: Arc::clone(state.meta_store.as_ref().unwrap()),
            clock,
            owner: state.owner_id.clone(),
        }
    }

    async fn restart(self) -> Router {
        drop(self.router);
        self.clock
            .set_partition_authority_clock_for_test(60_000)
            .await;
        let state =
            restart_test_api_state_with_store(self.meta, self.owner, self.store, VIEW, true)
                .await
                .with_experimental_advanced_view_features(false);
        assert_eq!(
            state
                .restore_standing_program_runtimes_from_active_views()
                .await
                .unwrap(),
            1
        );
        app(state)
    }
}

async fn ingest(router: &Router, relation: &str, offset: u64, rows: Value) {
    let mut request = json!({
        "relation_version": "2026-05-24.v1", "stream_id": format!("ordered-{relation}"),
        "partition_id": 0, "start_offset_inclusive": offset, "rows": rows
    });
    if relation == "purchases" {
        request["event_time_watermark"] = json!({
            "event_time_column_id": "event_time", "max_observed_event_time_ns": 100,
            "watermark_ns": 100
        });
    }
    let path = format!("/v1/relations/{relation}/ingest");
    let response = call_json(router, Method::POST, &path, request).await;
    assert_eq!(response.0, StatusCode::CREATED, "{relation}: {response:?}");
}

async fn arrow_page(router: &Router, request: &Value) -> (Vec<Value>, Option<String>) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(QUERY)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(request.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "application/vnd.apache.arrow.stream"
    );
    let token = response
        .headers()
        .get("x-velorix-next-page-token")
        .map(|value| value.to_str().unwrap().to_owned());
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let batches = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    (crate::record_batches_to_json_rows(&batches).unwrap(), token)
}

async fn assert_order(router: &Router, phase: &str, expected: &[Value]) {
    let full = native_dag_lifecycle_tests::demand_rows(router, VIEW, phase).await;
    assert_eq!(full.as_array().unwrap(), expected, "{phase}");

    // Each format follows its own continuation chain, with no read-time SQL or sort.
    let mut json_request = json!({"max_rows": 2});
    let mut arrow_request = json_request.clone();
    for (index, page) in expected.chunks(2).enumerate() {
        let more = (index + 1) * 2 < expected.len();
        let (status, body) = call_json(router, Method::POST, QUERY, json_request.clone()).await;
        assert_eq!(status, StatusCode::OK, "{phase}: {body}");
        assert_eq!(
            body["rows"].as_array().unwrap(),
            page,
            "{phase} JSON {index}"
        );
        assert_eq!(body["next_page_token"].is_string(), more, "{phase}: {body}");
        json_request["page_token"] = body["next_page_token"].clone();

        let (rows, token) = arrow_page(router, &arrow_request).await;
        assert_eq!(rows, page, "{phase} Arrow {index}");
        assert_eq!(token.is_some(), more, "{phase} Arrow {index}");
        arrow_request["page_token"] = json!(token);
    }
}

#[test]
fn ordered_tumble_binds_keyed_schema_and_correction_policy() {
    let catalog = test_purchases_event_time_catalog();
    let catalogs = std::slice::from_ref(&catalog);
    let sql = "SELECT user_id, window_start, window_end, SUM(amount) AS total, COUNT(*) AS n \
               FROM tumble(purchases, event_time, interval '60 seconds') \
               GROUP BY user_id, window_start, window_end ORDER BY total DESC, user_id";
    let outputs = MaterializedViewRuntimeFactory
        .output_schemas_for_view_request_with_catalogs(
            VIEW,
            sql,
            catalogs,
            catalog.schema_fingerprint.as_str(),
        )
        .unwrap()
        .unwrap();
    assert!(!outputs[0].primary_key.is_empty());
    let spec = StandingViewSpec {
        view_id: VIEW.into(),
        sql: sql.into(),
        dialect: SqlDialect::VelorixSql,
        source_kind: SqlSourceKind::StandingView,
        input_relations: vec![catalog_input_relation_schema(&catalog).unwrap()],
        output_relations: outputs,
        shape: StandingViewShape {
            is_materialized: true,
            multi_input: false,
            multi_output: false,
        },
    };
    let limits = velorix_runtime::materialized_view_runtime::RuntimeResourceLimits::default();
    for horizon in [None, Some(120_000_000_000)] {
        let binding =
            materialized_view_runtime_binding_for_spec(catalogs, &spec, &[], horizon, limits)
                .unwrap();
        let logical = binding.logical_plan.unwrap();
        let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan } = &logical.execution
        else {
            panic!("ordered TUMBLE lost its specialized runtime");
        };
        assert_eq!(
            plan.late_row_policy,
            Some(LateRowPolicy::CorrectWithinHorizon {
                horizon_ns: horizon.unwrap_or(60_000_000_000),
            })
        );
    }
    let mut invalid = spec;
    invalid.output_relations[0].primary_key.reverse();
    assert!(
        materialized_view_runtime_binding_for_spec(catalogs, &invalid, &[], None, limits).is_err()
    );
    invalid.output_relations[0].primary_key.reverse();
    invalid.sql = sql.replace("ORDER BY total", "ORDER BY missing");
    assert!(
        materialized_view_runtime_binding_for_spec(catalogs, &invalid, &[], None, limits).is_err()
    );
}

#[tokio::test]
async fn grouped_order_pages_recover_and_rerank_a_late_event() {
    let view = OrderedView::create(
        &[test_purchases_event_time_catalog()],
        "SELECT user_id AS player, SUM(amount) AS points FROM purchases GROUP BY user_id \
         ORDER BY points DESC NULLS LAST, player ASC NULLS FIRST",
        &[("points", true, false), ("player", false, true)],
    )
    .await;
    ingest(
        &view.router,
        "purchases",
        0,
        json!([
            {"user_id":"d","amount":8,"event_time":100},
            {"user_id":"a","amount":2,"event_time":100},
            {"user_id":"b","amount":8,"event_time":100},
            {"user_id":"e","amount":11,"event_time":100},
            {"user_id":"c","amount":5,"event_time":100}
        ]),
    )
    .await;
    // Equal scores straddle the first page boundary.
    let initial = [
        json!({"player":"e","points":11}),
        json!({"player":"b","points":8}),
        json!({"player":"d","points":8}),
        json!({"player":"c","points":5}),
        json!({"player":"a","points":2}),
    ];
    assert_order(&view.router, "initial", &initial).await;
    let router = view.restart().await;
    assert_order(&router, "restored", &initial).await;
    ingest(
        &router,
        "purchases",
        5,
        json!([{"user_id":"a","amount":12,"event_time":50}]),
    )
    .await;
    assert_order(
        &router,
        "late aggregate",
        &[
            json!({"player":"a","points":14}),
            json!({"player":"e","points":11}),
            json!({"player":"b","points":8}),
            json!({"player":"d","points":8}),
            json!({"player":"c","points":5}),
        ],
    )
    .await;
}

#[tokio::test]
async fn left_join_order_pages_recover_late_match_and_rerank_update() {
    let view = OrderedView::create(
        &[test_accounts_catalog(), test_scores_catalog()],
        "SELECT a.account_id AS player, s.score AS points \
         FROM accounts a LEFT JOIN scores s ON a.account_id = s.user_id \
         ORDER BY points ASC NULLS FIRST, player DESC NULLS LAST",
        &[("points", false, true), ("player", true, false)],
    )
    .await;
    ingest(
        &view.router,
        "accounts",
        0,
        json!([
            {"account_id":"c","limit":10,"tier":"silver"},
            {"account_id":"a","limit":10,"tier":"silver"},
            {"account_id":"e","limit":10,"tier":"silver"},
            {"account_id":"b","limit":10,"tier":"silver"},
            {"account_id":"d","limit":10,"tier":"silver"}
        ]),
    )
    .await;
    ingest(
        &view.router,
        "scores",
        0,
        json!([
            {"user_id":"b","score":7},
            {"user_id":"c","score":12},
            {"user_id":"d","score":7}
        ]),
    )
    .await;
    assert_order(
        &view.router,
        "unmatched",
        &[
            json!({"player":"e","points":null}),
            json!({"player":"a","points":null}),
            json!({"player":"d","points":7}),
            json!({"player":"b","points":7}),
            json!({"player":"c","points":12}),
        ],
    )
    .await;
    ingest(
        &view.router,
        "scores",
        3,
        json!([{"user_id":"e","score":20}]),
    )
    .await;
    let matched = [
        json!({"player":"a","points":null}),
        json!({"player":"d","points":7}),
        json!({"player":"b","points":7}),
        json!({"player":"c","points":12}),
        json!({"player":"e","points":20}),
    ];
    assert_order(&view.router, "late match", &matched).await;
    let router = view.restart().await;
    assert_order(&router, "restored", &matched).await;
    ingest(
        &router,
        "scores",
        4,
        json!([{
            "operation":"update",
            "before":{"user_id":"e","score":20},
            "after":{"user_id":"e","score":-3}
        }]),
    )
    .await;
    assert_order(
        &router,
        "corrected",
        &[
            json!({"player":"a","points":null}),
            json!({"player":"e","points":-3}),
            json!({"player":"d","points":7}),
            json!({"player":"b","points":7}),
            json!({"player":"c","points":12}),
        ],
    )
    .await;
}
