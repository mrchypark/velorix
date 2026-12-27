use super::*;
use crate::example_fixtures::default_scores_relation_catalog;
use crate::example_fixtures::public_relation_registration;
use velorix_core::delta::{DeltaKey, DeltaRecord, DeltaValue};

#[tokio::test]
async fn global_aggregates_publish_empty_and_append_results() {
    use tower::ServiceExt;
    use velorix_core::relation::*;
    async fn post(router: &Router, path: &str, body: Value, status: StatusCode) -> Value {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let actual = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(actual, status, "{path}: {value}");
        value
    }
    let state = tests::with_initialized_active_view_meta_store(
        tests::test_api_state_with_store(
            Arc::new(object_store::memory::InMemory::new()),
            "global-empty-owner",
            false,
        )
        .await,
        Arc::new(tests::DurableCapabilityMetaStore::new(
            velorix_control::meta_admin::InMemoryMetaStore::default(),
        )),
    )
    .await;
    let router = app(state);
    let catalog = VelorixRelationCatalogV1::from_relation_schema(
        VelorixRelationSchemaV1 {
            relation_id: "samples".into(),
            relation_name: "samples".into(),
            relation_version: "v1".into(),
            columns: vec![
                RelationColumnV1 {
                    column_id: "reading".into(),
                    name: "reading".into(),
                    logical_type: VelorixLogicalTypeV1::Float64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Float64,
                    nullable: true,
                    ordinal: 0,
                    semantic_role: RelationSemanticRoleV1::Value,
                },
                RelationColumnV1 {
                    column_id: "delta".into(),
                    name: "delta".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 1,
                    semantic_role: RelationSemanticRoleV1::Weight,
                },
            ],
            primary_key_column_ids: Vec::new(),
            weight_column_id: "delta".into(),
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
        },
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap();
    post(
        &router,
        "/v1/relations",
        public_relation_registration(&catalog),
        StatusCode::CREATED,
    )
    .await;
    for (view, aggregate) in [("sample_sum", "SUM(reading)"), ("sample_count", "COUNT(*)")] {
        post(&router, "/v1/views", json!({"view_id":view,"input_relation_id":"samples",
            "input_relation_version":"v1","sql":format!("SELECT {aggregate} AS result FROM samples"),
            "response_formats":["json"]}), StatusCode::CREATED).await;
        // Declaring the consumer publishes a validated empty source checkpoint.
        // Queries below read that materialization, not a source recomputation.
        post(&router, "/v1/views", json!({"view_id":format!("{view}_consumer"),"input_relation_id":view,
            "input_relation_version":"v1","sql":format!("SELECT * FROM {view} WHERE result IS NOT NULL"),
            "response_formats":["json"]}), StatusCode::CREATED).await;
        // Re-enter producer bootstrap with a published checkpoint: activation
        // reconciliation must be idempotent and must not apply another epoch.
        let before = post(
            &router,
            &format!("/v1/views/{view}/query"),
            json!({}),
            StatusCode::OK,
        )
        .await;
        post(&router, "/v1/views", json!({"view_id":format!("{view}_second_consumer"),"input_relation_id":view,
            "input_relation_version":"v1","sql":format!("SELECT * FROM {view} WHERE result IS NOT NULL"),
            "response_formats":["json"]}), StatusCode::CREATED).await;
        let after = post(
            &router,
            &format!("/v1/views/{view}/query"),
            json!({}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(before["rows"], after["rows"]);
    }
    post(&router, "/v1/views", json!({"view_id":"sample_summary","input_relation_id":"samples",
        "input_relation_version":"v1","sql":"SELECT SUM(reading) AS total, COUNT(*) AS samples, MIN(reading) AS low, MAX(reading) AS high, AVG(reading) AS mean FROM samples",
        "response_formats":["json"]}), StatusCode::CREATED).await;
    post(
        &router,
        "/v1/views",
        json!({"view_id":"sample_summary_consumer","input_relation_id":"sample_summary",
        "input_relation_version":"v1","sql":"SELECT * FROM sample_summary WHERE samples >= 0",
        "response_formats":["json"]}),
        StatusCode::CREATED,
    )
    .await;
    for (row, expected_sum, expected_count, expected_multi) in [
        (
            None,
            Value::Null,
            0,
            json!({"total":null,"samples":0,"low":null,"high":null,"mean":null}),
        ),
        (
            Some((0, json!(2.5))),
            json!(2.5),
            1,
            json!({"total":2.5,"samples":1,"low":2.5,"high":2.5,"mean":2.5}),
        ),
        (
            Some((1, Value::Null)),
            json!(2.5),
            2,
            json!({"total":2.5,"samples":2,"low":2.5,"high":2.5,"mean":2.5}),
        ),
    ] {
        if let Some((offset, reading)) = row {
            post(
                &router,
                "/v1/relations/samples/ingest",
                json!({"relation_version":"v1",
                "stream_id":"samples-stream","partition_id":0,"start_offset_inclusive":offset,
                "rows":[{"reading":reading}]}),
                StatusCode::CREATED,
            )
            .await;
        }
        let sum = post(
            &router,
            "/v1/views/sample_sum/query",
            json!({}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(sum["rows"], json!([{"result":expected_sum}]));
        let count = post(
            &router,
            "/v1/views/sample_count/query",
            json!({}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(count["rows"], json!([{"result":expected_count}]));
        let summary = post(
            &router,
            "/v1/views/sample_summary/query",
            json!({}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(summary["rows"], json!([expected_multi]));
    }
}

#[test]
fn global_aggregate_inference_accepts_keyless_nonnumeric_count_and_float_sum() {
    for (relation, columns, sql, expected_type, expected_nullable) in [
        (
            "signal_labels",
            vec![
                ColumnSchema {
                    name: "observed_at".into(),
                    data_type: SqlDataType::Timestamp { timezone: None },
                    nullable: true,
                },
                ColumnSchema {
                    name: "label".into(),
                    data_type: SqlDataType::Utf8,
                    nullable: true,
                },
            ],
            "SELECT COUNT(*) AS result FROM signal_labels",
            SqlDataType::Int64,
            false,
        ),
        (
            "signal_values",
            vec![ColumnSchema {
                name: "reading".into(),
                data_type: SqlDataType::Float64,
                nullable: false,
            }],
            "SELECT SUM(reading) AS result FROM signal_values",
            SqlDataType::Float64,
            true,
        ),
    ] {
        let source = bag_stage_output_schema(relation, columns).unwrap();
        let binding = published_relation_binding_v1(
            relation,
            1,
            &stable_bytes_hash(relation.as_bytes()),
            &source,
        )
        .unwrap();
        let catalog = catalog_from_published_relation_binding(&binding).unwrap();
        assert!(catalog.relation_schema.primary_key_column_ids.is_empty());
        // Keep the core admission error visible instead of the API's final
        // unsupported-family fallback when this regression fails.
        let plan = validate_catalog_backed_sum_count_view_sql(sql, &catalog)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let direct = aggregate_output_schema("signal_summary", &catalog, &plan).unwrap();
        let inferred = MaterializedViewRuntimeFactory
            .output_schemas_for_view_request_with_catalogs(
                "signal_summary",
                sql,
                std::slice::from_ref(&catalog),
                catalog.schema_fingerprint.as_str(),
            )
            .unwrap()
            .expect("aggregate API inference");
        assert_eq!(inferred, vec![direct]);
        assert!(inferred[0].primary_key.is_empty());
        assert_eq!(inferred[0].columns.len(), 1);
        assert_eq!(inferred[0].columns[0].name, "result");
        assert_eq!(inferred[0].columns[0].data_type, expected_type);
        assert_eq!(inferred[0].columns[0].nullable, expected_nullable);
        lower_materialized_view_runtime_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &inferred[0],
        )
        .unwrap();
    }
}

#[tokio::test]
async fn typed_join_chain_preserves_nonunique_values_and_null_key_semantics() {
    use tower::ServiceExt;
    use velorix_core::relation::*;

    async fn post(router: &Router, path: &str, body: Value, status: StatusCode) -> Value {
        let mut last = (StatusCode::ACCEPTED, Value::Null);
        let max_attempts = if status == StatusCode::OK && path.ends_with("/query") {
            16
        } else {
            1
        };
        for _ in 0..max_attempts {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(path)
                        .header(header::CONTENT_TYPE, "application/json")
                        .header(header::ACCEPT, "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            let s = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let v: Value = serde_json::from_slice(&bytes).unwrap();
            last = (s, v);
            if s != StatusCode::ACCEPTED || max_attempts == 1 {
                break;
            }
        }
        let (actual_status, value) = last;
        assert_eq!(actual_status, status, "{path}: {value}");
        value
    }
    let state = tests::with_initialized_active_view_meta_store(
        tests::test_api_state_with_store(
            Arc::new(object_store::memory::InMemory::new()),
            "join-bag-chain",
            false,
        )
        .await,
        Arc::new(tests::DurableCapabilityMetaStore::new(
            velorix_control::meta_admin::InMemoryMetaStore::default(),
        )),
    )
    .await;
    let router = app(state);
    for relation in ["grove_left", "grove_right"] {
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            VelorixRelationSchemaV1 {
                relation_id: relation.into(),
                relation_name: relation.into(),
                relation_version: "v1".into(),
                columns: ["seed", "reading", "delta"]
                    .into_iter()
                    .enumerate()
                    .map(|(ordinal, name)| RelationColumnV1 {
                        column_id: name.into(),
                        name: name.into(),
                        logical_type: VelorixLogicalTypeV1::Int64,
                        physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                        nullable: name != "delta",
                        ordinal: ordinal as u32,
                        semantic_role: if name == "delta" {
                            RelationSemanticRoleV1::Weight
                        } else {
                            RelationSemanticRoleV1::Value
                        },
                    })
                    .collect(),
                primary_key_column_ids: Vec::new(),
                weight_column_id: "delta".into(),
                allowed_operations: vec![RelationOperationV1::Insert],
                event_time_column_id: None,
            },
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        post(
            &router,
            "/v1/relations",
            public_relation_registration(&catalog),
            StatusCode::CREATED,
        )
        .await;
    }
    post(
        &router,
        "/v1/views",
        json!({"view_id":"grove_join", "input_relation_refs":[
        {"relation_id":"grove_left","relation_version":"v1"},
        {"relation_id":"grove_right","relation_version":"v1"}],
        "sql":"SELECT l.reading AS reading FROM grove_left l JOIN grove_right r ON l.seed = r.seed",
        "response_formats":["json"]}),
        StatusCode::CREATED,
    )
    .await;
    post(
        &router,
        "/v1/views",
        json!({"view_id":"grove_filtered", "input_relation_id":"grove_join",
        "input_relation_version":"v1", "sql":"SELECT * FROM grove_join WHERE reading IS NOT NULL",
        "response_formats":["json"]}),
        StatusCode::CREATED,
    )
    .await;
    post(&router, "/v1/views", json!({"view_id":"grove_star", "input_relation_refs":[
        {"relation_id":"grove_left","relation_version":"v1"},
        {"relation_id":"grove_right","relation_version":"v1"}],
        "sql":"SELECT l.*, r.reading AS matched FROM grove_left l LEFT JOIN grove_right r ON l.seed = r.seed",
        "response_formats":["json"]}), StatusCode::CREATED).await;
    for (id,sql,status) in [
        ("grove_null_safe","SELECT l.reading AS lhs, r.reading AS rhs FROM grove_left l JOIN grove_right r ON l.seed IS NOT DISTINCT FROM r.seed", StatusCode::CREATED),
        ("grove_ambiguous","SELECT reading FROM grove_left l RIGHT JOIN grove_right r USING (seed)", StatusCode::BAD_REQUEST),
        ("grove_merged","SELECT seed, seed + 1 AS successor, l.reading AS lhs, r.reading AS rhs FROM grove_left l FULL OUTER JOIN grove_right r USING (seed) WHERE seed > 7", StatusCode::CREATED),
    ] {
        post(&router, "/v1/views", json!({"view_id":id, "input_relation_refs":[{"relation_id":"grove_left","relation_version":"v1"},{"relation_id":"grove_right","relation_version":"v1"}],"sql":sql,"response_formats":["json"]}), status).await;
    }
    post(
        &router,
        "/v1/views",
        json!({"view_id":"grove_right_keys", "input_relation_refs":[
        {"relation_id":"grove_left","relation_version":"v1"},
        {"relation_id":"grove_right","relation_version":"v1"}],
        "sql":"SELECT * FROM grove_left l RIGHT JOIN grove_right r USING (seed, reading)",
        "response_formats":["json"]}),
        StatusCode::CREATED,
    )
    .await;
    post(&router, "/v1/views", json!({"view_id":"grove_outer", "input_relation_refs":[
        {"relation_id":"grove_left","relation_version":"v1"},
        {"relation_id":"grove_right","relation_version":"v1"}],
        "sql":"SELECT l.reading AS left_reading, r.reading AS right_reading FROM grove_left l FULL OUTER JOIN grove_right r ON l.seed = r.seed",
        "response_formats":["json"]}), StatusCode::CREATED).await;
    post(&router, "/v1/views", json!({"view_id":"grove_outer_consumer", "input_relation_id":"grove_outer",
        "input_relation_version":"v1", "sql":"SELECT * FROM grove_outer WHERE left_reading IS NOT NULL",
        "response_formats":["json"]}), StatusCode::CREATED).await;
    for (relation, rows) in [
        (
            "grove_left",
            json!([{"seed":7,"reading":11},{"seed":7,"reading":11},{"seed":7,"reading":null},{"seed":null,"reading":31}]),
        ),
        (
            "grove_right",
            json!([{"seed":7,"reading":21},{"seed":7,"reading":22},{"seed":null,"reading":41}]),
        ),
    ] {
        post(
            &router,
            &format!("/v1/relations/{relation}/ingest"),
            json!({"relation_version":"v1",
            "stream_id":relation,"partition_id":0,"start_offset_inclusive":0,"rows":rows}),
            StatusCode::CREATED,
        )
        .await;
    }
    let joined = post(
        &router,
        "/v1/views/grove_join/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(joined["rows"].as_array().unwrap().len(), 6);
    let safe = post(
        &router,
        "/v1/views/grove_null_safe/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    let safe = safe["rows"].as_array().unwrap();
    assert_eq!(safe.len(), 7);
    assert!(safe.contains(&json!({"lhs":31,"rhs":41})));
    let star = post(
        &router,
        "/v1/views/grove_star/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    let star = star["rows"].as_array().unwrap();
    assert_eq!(star.len(), 7);
    assert!(star.contains(&json!({"seed":null,"reading":31,"matched":null})));
    assert!(star.iter().all(|row| row.as_object().unwrap().len() == 3));
    let right = post(
        &router,
        "/v1/views/grove_right_keys/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    let right = right["rows"].as_array().unwrap();
    assert_eq!(right.len(), 3);
    assert!(right.contains(&json!({"seed":null,"reading":41})));
    assert!(right.contains(&json!({"seed":7,"reading":21})));
    let outer = post(
        &router,
        "/v1/views/grove_outer/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    let outer_rows = outer["rows"].as_array().unwrap();
    assert_eq!(outer_rows.len(), 8);
    assert!(outer_rows.contains(&json!({"left_reading":31,"right_reading":null})));
    assert!(outer_rows.contains(&json!({"left_reading":null,"right_reading":41})));
    assert!(!outer_rows.contains(&json!({"left_reading":31,"right_reading":41})));
    let filtered = post(
        &router,
        "/v1/views/grove_filtered/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        filtered["rows"],
        json!([{"reading":11},{"reading":11},{"reading":11},{"reading":11}])
    );
    post(
        &router,
        "/v1/relations/grove_right/ingest",
        json!({"relation_version":"v1",
        "stream_id":"grove_right","partition_id":0,"start_offset_inclusive":3,
        "rows":[{"seed":7,"reading":23}]}),
        StatusCode::CREATED,
    )
    .await;
    let filtered = post(
        &router,
        "/v1/views/grove_filtered/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        filtered["rows"],
        json!([{"reading":11},{"reading":11},{"reading":11},{"reading":11},{"reading":11},{"reading":11}])
    );
    let star = post(
        &router,
        "/v1/views/grove_star/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    let star = star["rows"].as_array().unwrap();
    assert_eq!(star.len(), 10);
    assert_eq!(
        star.iter()
            .filter(|row| **row == json!({"seed":7,"reading":11,"matched":23}))
            .count(),
        2
    );
    post(
        &router,
        "/v1/relations/grove_left/ingest",
        json!({
            "relation_version":"v1","stream_id":"grove_left","partition_id":0,
            "start_offset_inclusive":4,"rows":[{"seed":7,"reading":21},{"seed":7,"reading":21}]
        }),
        StatusCode::CREATED,
    )
    .await;
    let right = post(
        &router,
        "/v1/views/grove_right_keys/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    let right = right["rows"].as_array().unwrap();
    assert_eq!(right.len(), 5);
    assert_eq!(
        right
            .iter()
            .filter(|row| **row == json!({"seed":7,"reading":21}))
            .count(),
        2
    );
    assert!(right.contains(&json!({"seed":7,"reading":23})));
    post(&router,"/v1/relations/grove_right/ingest",json!({"relation_version":"v1","stream_id":"grove_right","partition_id":0,"start_offset_inclusive":4,"rows":[{"seed":8,"reading":90}]}),StatusCode::CREATED).await;
    let merged = post(
        &router,
        "/v1/views/grove_merged/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        merged["rows"],
        json!([{"seed":8,"successor":9,"lhs":null,"rhs":90}])
    );
    post(&router,"/v1/relations/grove_right/ingest",json!({"relation_version":"v1","stream_id":"grove_right","partition_id":0,"start_offset_inclusive":5,"rows":[{"seed":null,"reading":42}]}),StatusCode::CREATED).await;
    let safe = post(
        &router,
        "/v1/views/grove_null_safe/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    let safe = safe["rows"].as_array().unwrap();
    assert_eq!(safe.len(), 17);
    assert!(safe.contains(&json!({"lhs":31,"rhs":41})));
    assert!(safe.contains(&json!({"lhs":31,"rhs":42})));
}

#[tokio::test]
async fn typed_map_chain_preserves_live_bags_and_aggregate_updates() {
    use axum::http::Method;
    use tower::ServiceExt;
    use velorix_core::relation::*;

    async fn post(router: &Router, path: &str, body: Value, status: StatusCode) -> Value {
        let mut last = (StatusCode::ACCEPTED, Value::Null);
        let max_attempts = if status == StatusCode::OK && path.ends_with("/query") {
            16
        } else {
            1
        };
        for _ in 0..max_attempts {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(path)
                        .header(header::CONTENT_TYPE, "application/json")
                        .header(header::ACCEPT, "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            let s = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let v: Value = serde_json::from_slice(&bytes).unwrap();
            last = (s, v);
            if s != StatusCode::ACCEPTED || max_attempts == 1 {
                break;
            }
        }
        let (actual_status, value) = last;
        assert_eq!(actual_status, status, "{path}: {value}");
        value
    }
    async fn records(router: &Router) -> Vec<i64> {
        let response = post(
            router,
            "/v1/views/orchard_final/query",
            json!({}),
            StatusCode::OK,
        )
        .await;
        let mut values = response["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["reading"].as_i64().unwrap())
            .collect::<Vec<_>>();
        values.sort();
        values
    }
    let store = Arc::new(object_store::memory::InMemory::new());
    let state = tests::with_initialized_active_view_meta_store(
        tests::test_api_state_with_store(store, "bag-chain-a", false).await,
        Arc::new(tests::DurableCapabilityMetaStore::new(
            velorix_control::meta_admin::InMemoryMetaStore::default(),
        )),
    )
    .await;
    let router = app(state.clone());
    let catalog = VelorixRelationCatalogV1::from_relation_schema(
        VelorixRelationSchemaV1 {
            relation_id: "orchard_raw".into(),
            relation_name: "orchard_raw".into(),
            relation_version: "v1".into(),
            columns: ["seed", "reading", "delta"]
                .into_iter()
                .enumerate()
                .map(|(ordinal, name)| RelationColumnV1 {
                    column_id: name.into(),
                    name: name.into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: name != "delta",
                    ordinal: ordinal as u32,
                    semantic_role: if name == "delta" {
                        RelationSemanticRoleV1::Weight
                    } else {
                        RelationSemanticRoleV1::Value
                    },
                })
                .collect(),
            primary_key_column_ids: Vec::new(),
            weight_column_id: "delta".into(),
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
        },
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap();
    post(
        &router,
        "/v1/relations",
        public_relation_registration(&catalog),
        StatusCode::CREATED,
    )
    .await;
    for (view, input, sql) in [
        (
            "orchard_middle",
            "orchard_raw",
            "SELECT * FROM orchard_raw WHERE seed IS NOT NULL",
        ),
        (
            "orchard_final",
            "orchard_middle",
            "SELECT reading FROM orchard_middle WHERE reading > 0",
        ),
        (
            "orchard_groups",
            "orchard_raw",
            "SELECT seed, COUNT(*) AS total FROM orchard_raw GROUP BY seed",
        ),
        (
            "orchard_group_map",
            "orchard_groups",
            "SELECT seed, total FROM orchard_groups",
        ),
    ] {
        post(
            &router,
            "/v1/views",
            json!({"view_id":view,"input_relation_id":input,
            "input_relation_version":"v1","sql":sql,"response_formats":["json"]}),
            StatusCode::CREATED,
        )
        .await;
    }
    assert!(records(&router).await.is_empty());
    let insert = json!({"relation_version":"v1","stream_id":"orchard-stream","partition_id":0,
    "start_offset_inclusive":0,"rows":[
        {"seed":7,"reading":11}, {"seed":7,"reading":11},
        {"seed":7,"reading":19}, {"seed":null,"reading":99}
    ]});
    post(
        &router,
        "/v1/relations/orchard_raw/ingest",
        insert,
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(records(&router).await, [11, 11, 19]);
    let producer = tests::read_test_active_view(&state, "orchard_middle")
        .await
        .unwrap();
    let binding = published_relation_binding_for_active_view(&producer)
        .unwrap()
        .unwrap();
    let identity = active_standing_runtime_identity(&producer).unwrap();
    let captured = capture_producer_head_cursor(
        &state,
        &identity.tenant_id,
        &producer,
        &binding,
        "snapshot-test-edge",
    )
    .await
    .unwrap();
    let (captured_record, _, captured_pages) =
        checkpoint_publication::read_authoritative_cursor_checkpoint_with_snapshot_pages(
            &state,
            &identity.tenant_id,
            &binding,
            &captured,
            true,
        )
        .await
        .unwrap();
    let captured_pages = captured_pages.expect("typed map snapshot pages");
    assert_eq!(captured_pages.schema, binding.relation);
    let restored = standing_runtime_checkpoint_published_batch_with_limits(
        &captured_record.checkpoint,
        state.runtime_resource_limits(),
    )
    .unwrap()
    .unwrap();
    let page_rows = DeltaBatch::from_records(
        captured_pages
            .pages
            .iter()
            .flat_map(|page| page.records().iter().cloned()),
    );
    assert_eq!(page_rows.net_rows().unwrap(), restored.net_rows().unwrap());
    assert_eq!(
        published_delta_to_record_batch(&binding, &page_rows).unwrap(),
        published_delta_to_record_batch(&binding, &restored).unwrap()
    );
    let groups = post(
        &router,
        "/v1/views/orchard_group_map/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    let rows = groups["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.contains(&json!({"seed":null,"total":1})));
    assert!(rows.contains(&json!({"seed":7,"total":3})));
    post(
        &router,
        "/v1/relations/orchard_raw/ingest",
        json!({"relation_version":"v1",
        "stream_id":"orchard-stream","partition_id":0,"start_offset_inclusive":4,
        "rows":[{"seed":7,"reading":11}]}),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(records(&router).await, [11, 11, 11, 19]);
    let groups = post(
        &router,
        "/v1/views/orchard_group_map/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    let rows = groups["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.contains(&json!({"seed":null,"total":1})));
    assert!(rows.contains(&json!({"seed":7,"total":4})));
    // Advancing the authoritative head must not substitute the latest output
    // for the immutable admission-time cursor.
    let (historical, _, historical_pages) =
        checkpoint_publication::read_authoritative_cursor_checkpoint_with_snapshot_pages(
            &state,
            &identity.tenant_id,
            &binding,
            &captured,
            true,
        )
        .await
        .unwrap();
    assert_eq!(historical.checkpoint.logical_epoch, captured.output_epoch);
    let latest = read_latest_standing_runtime_checkpoint(&state, identity, &producer.spec.view_id)
        .await
        .unwrap()
        .unwrap();
    assert!(latest.checkpoint.logical_epoch > captured.output_epoch);
    let historical_rows = DeltaBatch::from_records(
        historical_pages
            .unwrap()
            .pages
            .into_iter()
            .flat_map(|page| page.records().to_vec()),
    );
    assert_eq!(
        historical_rows.net_rows().unwrap(),
        restored.net_rows().unwrap()
    );
    let manifest_ref = historical
        .checkpoint
        .output_manifest_refs
        .iter()
        .find(|reference| reference.starts_with(STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX))
        .unwrap();
    let (_, manifest) =
        read_standing_runtime_output_manifest_record(&state, manifest_ref, &producer.spec.view_id)
            .await
            .unwrap();
    state
        .store
        .put(
            &ObjectPath::from(manifest.pages[0].page_key.clone()),
            bytes::Bytes::from_static(b"tampered captured page").into(),
        )
        .await
        .unwrap();
    assert!(
        checkpoint_publication::read_authoritative_cursor_checkpoint_with_snapshot_pages(
            &state,
            &identity.tenant_id,
            &binding,
            &captured,
            true,
        )
        .await
        .is_err()
    );
}

#[test]
fn nullable_aggregate_group_projection_infers_typed_map_without_false_nullability() {
    let source = bag_stage_output_schema(
        "grove_samples",
        vec![
            ColumnSchema {
                name: "seed".into(),
                data_type: SqlDataType::Int64,
                nullable: true,
            },
            ColumnSchema {
                name: "reading".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
    )
    .unwrap();
    let binding = published_relation_binding_v1(
        "grove_samples",
        1,
        &stable_bytes_hash(b"grove-samples"),
        &source,
    )
    .unwrap();
    let source_catalog = catalog_from_published_relation_binding(&binding).unwrap();
    let factory = MaterializedViewRuntimeFactory;
    let grouped = factory
        .output_schemas_for_view_request(
            "grove_groups",
            "SELECT seed, COUNT(*) AS total FROM grove_samples GROUP BY seed",
            &source_catalog,
            source_catalog.schema_fingerprint.as_str(),
        )
        .unwrap()
        .unwrap()
        .remove(0);
    assert_eq!(grouped.primary_key, ["seed"]);
    assert!(grouped.columns[0].nullable);
    let binding = published_relation_binding_v1(
        "grove_groups",
        1,
        &stable_bytes_hash(b"grove-groups"),
        &grouped,
    )
    .unwrap();
    let catalog = catalog_from_published_relation_binding(&binding).unwrap();
    let sql = "SELECT seed, total FROM grove_groups";
    let output = factory
        .output_schemas_for_view_request(
            "grove_projection",
            sql,
            &catalog,
            catalog.schema_fingerprint.as_str(),
        )
        .unwrap()
        .unwrap()
        .remove(0);
    assert!(output.primary_key.is_empty());
    assert!(output.columns[0].nullable);
    assert!(!output.columns[1].nullable);
    let plan = lower_materialized_view_runtime_sql_to_logical_plan(
        sql,
        std::slice::from_ref(&catalog),
        &output,
    )
    .unwrap();
    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::TypedMap { .. }
    ));
}

#[tokio::test]
async fn runtime_checkpoint_and_work_budgets_are_independent() {
    let state = tests::test_api_state_with_store(
        Arc::new(object_store::memory::InMemory::new()),
        "resource-limits",
        false,
    )
    .await
    .with_standing_runtime_budget_limits(123, 64 * 1024 * 1024)
    .with_standing_runtime_work_byte_limits(2 * 1024 * 1024, 3 * 1024 * 1024)
    .unwrap();
    let limits = state.runtime_resource_limits();
    assert_eq!(limits.max_checkpoint_bytes, 64 * 1024 * 1024);
    assert_eq!(limits.max_expansion_bytes, 2 * 1024 * 1024);
    assert_eq!(limits.max_expansion_rows, 123);
    assert_eq!(limits.max_snapshot_bytes, 3 * 1024 * 1024);
    assert_eq!(
        state.max_standing_runtime_state_fragment_bytes,
        4 * 1024 * 1024
    );
    assert!(state
        .clone()
        .with_standing_runtime_state_fragment_bytes(0)
        .is_err());
    assert!(state
        .clone()
        .with_standing_runtime_work_byte_limits(0, 1)
        .is_err());
    assert!(state
        .clone()
        .with_standing_runtime_work_byte_limits(1, 0)
        .is_err());
    assert!(state.with_standing_runtime_work_byte_limits(0, 0).is_err());
}

#[test]
fn generic_expansion_and_union_inference_do_not_claim_unique_output_keys() {
    let columns = vec![ColumnSchema {
        name: "seed".into(),
        data_type: SqlDataType::Int64,
        nullable: true,
    }];
    let primary_key = vec!["seed".into()];
    let source = RelationSchema {
        relation_id: "orchard_seeds".into(),
        relation_name: "orchard_seeds".into(),
        relation_version: "v1".into(),
        schema_fingerprint: materialized_output_schema_fingerprint(
            "orchard_seeds",
            "v1",
            &columns,
            &primary_key,
        )
        .unwrap(),
        columns,
        primary_key,
    };
    let binding = published_relation_binding_v1(
        "orchard_seeds",
        1,
        &stable_bytes_hash(b"synthetic-source"),
        &source,
    )
    .unwrap();
    let catalog = catalog_from_published_relation_binding(&binding).unwrap();
    for (sql, names) in [
        (
            "SELECT o.seed, s.tick FROM orchard_seeds o CROSS JOIN LATERAL generate_series(1, 3, 1) AS s(tick)",
            vec!["seed", "tick"],
        ),
        (
            "SELECT seed AS sprout FROM orchard_seeds UNION ALL SELECT seed FROM orchard_seeds",
            vec!["sprout"],
        ),
    ] {
        let output = MaterializedViewRuntimeFactory
            .output_schemas_for_view_request_with_catalogs(
                "orchard_stage", sql, std::slice::from_ref(&catalog),
                catalog.schema_fingerprint.as_str(),
            ).unwrap().unwrap();
        assert!(output[0].primary_key.is_empty());
        let stage_binding = published_relation_binding_v1(
            "orchard_stage", 1, &stable_bytes_hash(sql.as_bytes()), &output[0],
        ).unwrap();
        let stage_catalog = catalog_from_published_relation_binding(&stage_binding).unwrap();
        assert!(stage_catalog.relation_schema.primary_key_column_ids.is_empty());
        stage_catalog.validate_ingest_adapter_scope().unwrap();
        let map_sql = format!(
            "SELECT * FROM orchard_stage WHERE {} IS NOT NULL", names[0],
        );
        let mapped = MaterializedViewRuntimeFactory
            .output_schemas_for_view_request_with_catalogs(
                "orchard_filtered", &map_sql, std::slice::from_ref(&stage_catalog),
                stage_catalog.schema_fingerprint.as_str(),
            ).unwrap().unwrap();
        assert!(mapped[0].primary_key.is_empty());
        let map_plan = lower_materialized_view_runtime_sql_to_logical_plan(
            &map_sql, std::slice::from_ref(&stage_catalog), &mapped[0],
        ).unwrap();
        assert!(matches!(map_plan.execution, VelorixLogicalViewExecutionV1::TypedMap { .. }));
        let union_sql = format!(
            "SELECT {0} FROM orchard_stage UNION ALL SELECT {0} FROM orchard_stage",
            names[0],
        );
        let next_output = MaterializedViewRuntimeFactory
            .output_schemas_for_view_request_with_catalogs(
                "orchard_combined", &union_sql, std::slice::from_ref(&stage_catalog),
                stage_catalog.schema_fingerprint.as_str(),
            ).unwrap().unwrap();
        assert!(next_output[0].primary_key.is_empty());
        lower_materialized_view_runtime_sql_to_logical_plan(
            &union_sql, std::slice::from_ref(&stage_catalog), &next_output[0],
        ).unwrap();
        for adapter in [
            velorix_core::relation::CATALOG_SINGLE_KEY_SUM_COUNT_INCREMENTAL_ADAPTER_ID,
            velorix_core::relation::CATALOG_ROW_KEY_SUM_COUNT_INCREMENTAL_ADAPTER_ID,
        ] {
            let mut keyed_catalog = stage_catalog.clone();
            keyed_catalog.incremental_adapter.adapter_id = adapter.into();
            assert!(keyed_catalog.validate_supported_incremental_adapter_scope().is_err());
        }
        assert_eq!(output[0].columns.iter().map(|column| column.name.as_str()).collect::<Vec<_>>(), names);
        assert!(output[0].columns[0].nullable);
    }
}

#[test]
fn published_stage_preserves_nullable_repeated_keys_and_signed_multiplicity() {
    let columns = vec![
        ColumnSchema {
            name: "rack".into(),
            data_type: SqlDataType::Int64,
            nullable: true,
        },
        ColumnSchema {
            name: "reading".into(),
            data_type: SqlDataType::Int64,
            nullable: true,
        },
    ];
    let primary_key = vec!["rack".into()];
    let schema = RelationSchema {
        relation_id: "orchard_stage".into(),
        relation_name: "orchard_stage".into(),
        relation_version: "v1".into(),
        schema_fingerprint: materialized_output_schema_fingerprint(
            "orchard_stage",
            "v1",
            &columns,
            &primary_key,
        )
        .unwrap(),
        columns,
        primary_key,
    };
    let binding = published_relation_binding_v1(
        "orchard_stage",
        1,
        &stable_bytes_hash(b"synthetic-stage"),
        &schema,
    )
    .unwrap();
    let catalog = catalog_from_published_relation_binding(&binding).unwrap();
    assert!(catalog.relation_schema.columns[0].nullable);
    assert_eq!(catalog.relation_schema.primary_key_column_ids, ["rack"]);

    let delta = DeltaBatch::from_records([
        DeltaRecord::new(
            DeltaKey::from_json(json!(7)),
            DeltaValue::from_json(json!({"reading": 11})),
            2,
        ),
        DeltaRecord::new(
            DeltaKey::from_json(json!(7)),
            DeltaValue::from_json(json!({"reading": 19})),
            -1,
        ),
        DeltaRecord::new(
            DeltaKey::from_json(Value::Null),
            DeltaValue::from_json(json!({"reading": null})),
            3,
        ),
    ]);
    let batch = published_delta_to_record_batch(&binding, &delta).unwrap();
    let keys = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let values = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let weights = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let mut rows = (0..batch.num_rows())
        .map(|index| {
            (
                (!keys.is_null(index)).then(|| keys.value(index)),
                (!values.is_null(index)).then(|| values.value(index)),
                weights.value(index),
            )
        })
        .collect::<Vec<_>>();
    rows.sort();
    assert_eq!(
        rows,
        vec![
            (None, None, 3),
            (Some(7), Some(11), 2),
            (Some(7), Some(19), -1)
        ]
    );
}

#[test]
fn native_spec_startup_config_fails_closed_without_environment_mutation() {
    use std::ffi::OsStr;

    assert!(validate_native_family_spec_config(None).is_ok());
    assert!(validate_native_family_spec_config(Some(OsStr::new(""))).is_ok());
    for path in ["/operator/native-spec.json", "missing.json", " "] {
        let error = validate_native_family_spec_config(Some(OsStr::new(path)))
            .unwrap_err()
            .to_string();
        assert!(error.contains(NATIVE_FAMILY_SPEC_PATH_ENV));
        assert!(error.contains("unsupported"));
        assert!(error.contains("unset"));
    }
}

#[tokio::test]
async fn generic_api_admission_preserves_sql_paths_and_rejects_native_executions() {
    let state = tests::test_api_state_with_store(
        Arc::new(object_store::memory::InMemory::new()),
        "generic-admission-test",
        false,
    )
    .await;
    let catalog = default_scores_relation_catalog().unwrap();
    for sql in [
        "select user_id, score from scores where score > 0",
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
    ] {
        let schemas = MaterializedViewRuntimeFactory
            .output_schemas_for_view_request(
                "generic_output",
                sql,
                &catalog,
                catalog.schema_fingerprint.as_str(),
            )
            .unwrap()
            .unwrap();
        let plan = lower_materialized_view_runtime_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &schemas[0],
        )
        .unwrap();
        validate_public_runtime_plan_admission(&state, &plan).unwrap();
    }
    for kind in ["native_projection", "native_windowed_fact", "native_rollup"] {
        assert!(
            serde_json::from_value::<VelorixLogicalViewExecutionV1>(json!({
                "kind": kind, "plan": {}
            }))
            .is_err()
        );
    }
}

#[tokio::test]
async fn generic_dag_inference_uses_all_roots_with_runtime_capability_gate() {
    fn catalog_for(name: &str) -> VelorixRelationCatalogV1 {
        let mut catalog = default_scores_relation_catalog().unwrap();
        catalog.relation_schema.relation_id = name.into();
        catalog.relation_schema.relation_name = name.into();
        catalog.datafusion_registration.name = name.into();
        catalog.incremental_relation.relation_id = name.into();
        let fingerprint = velorix_core::relation::SchemaFingerprintV1::for_relation_schema(
            &catalog.relation_schema,
        )
        .unwrap();
        catalog.schema_fingerprint = fingerprint.clone();
        catalog.incremental_relation.schema_fingerprint = fingerprint;
        catalog
    }
    let state = tests::test_api_state_with_store(
        Arc::new(object_store::memory::InMemory::new()),
        "generic-dag-infer-policy-closed",
        false,
    )
    .await;
    let factory = MaterializedViewRuntimeFactory;
    let catalogs = [
        catalog_for("scores_a"),
        catalog_for("scores_b"),
        catalog_for("scores_c"),
        catalog_for("scores_d"),
    ];
    for count in [1usize, 2, 4] {
        let inputs = &catalogs[..count];
        let mut branches = inputs
            .iter()
            .map(|catalog| format!("SELECT score FROM {}", catalog.relation_schema.relation_id))
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
        if count == 1 {
            branches.push_str(" UNION ALL SELECT score FROM scores_a");
        }
        let sql = format!("SELECT COUNT(*) AS n FROM ({branches})");
        let schemas = factory
            .output_schemas_for_view_request_with_catalogs("generic_test", &sql, inputs, "unused")
            .unwrap()
            .expect("generic output inference");
        assert_eq!(schemas.len(), 1);
        assert_eq!(schemas[0].columns.len(), 1);
        assert_eq!(schemas[0].columns[0].name, "n");
        assert_eq!(schemas[0].columns[0].data_type, SqlDataType::Int64);
        assert!(!schemas[0].columns[0].nullable);
        assert!(schemas[0].primary_key.is_empty());
        let plan = velorix_core::view_plan::generic_dag::lower_native_dag_to_logical_plan(
            &sql,
            inputs,
            &schemas[0],
        )
        .unwrap();
        validate_public_runtime_plan_admission(&state, &plan).unwrap();
    }
    for (predicate, expected) in [
        (
            "json_valid(user_id)",
            "JSON has no bounded typed evaluation contract",
        ),
        (
            "vx_clamp(score, 0, 1) > 0",
            "UDF has no bounded typed evaluation contract",
        ),
    ] {
        let sql = format!("SELECT COUNT(*) AS n FROM (SELECT score FROM scores_a WHERE {predicate} UNION ALL SELECT score FROM scores_a)");
        let inputs = &catalogs[..1];
        let schemas = factory
            .output_schemas_for_view_request_with_catalogs("generic_test", &sql, inputs, "unused")
            .unwrap()
            .expect("generic output inference");
        let plan = velorix_core::view_plan::generic_dag::lower_native_dag_to_logical_plan(
            &sql,
            inputs,
            &schemas[0],
        )
        .unwrap();
        let error = validate_public_runtime_plan_admission(&state, &plan).unwrap_err();
        assert!(error.message.contains(expected), "{}", error.message);
    }
    let catalog = default_scores_relation_catalog().unwrap();
    let legacy = factory
        .output_schemas_for_view_request(
            "legacy_projection",
            "SELECT user_id, score FROM scores WHERE score > 0",
            &catalog,
            catalog.schema_fingerprint.as_str(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(legacy[0].primary_key, vec!["user_id"]);
    let mut legacy_plan = lower_materialized_view_runtime_sql_to_logical_plan(
        "SELECT user_id, score FROM scores WHERE score > 0",
        std::slice::from_ref(&catalog),
        &legacy[0],
    )
    .unwrap();
    while legacy_plan.input_relations.len() <= PUBLIC_1_0_MAX_JOIN_INPUT_RELATIONS {
        legacy_plan
            .input_relations
            .push(legacy_plan.input_relations[0].clone());
    }
    let legacy_error = validate_public_runtime_plan_admission(&state, &legacy_plan).unwrap_err();
    assert!(
        legacy_error.message.contains("at most"),
        "{}",
        legacy_error.message
    );
    let legacy_multi = factory
        .output_schemas_for_view_request_with_catalogs(
            "legacy_projection",
            "SELECT user_id, score FROM scores WHERE score > 0",
            std::slice::from_ref(&catalog),
            catalog.schema_fingerprint.as_str(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(legacy_multi, legacy);

    let mut invalid = catalog.clone();
    invalid.incremental_relation.relation_id = "wrong".into();
    assert!(factory
        .output_schemas_for_view_request_with_catalogs(
            "bad",
            "SELECT score FROM scores",
            &[invalid],
            "unused"
        )
        .is_err());
    assert!(
        infer_generic_dag_output_schema("bad", "SELECT (", std::slice::from_ref(&catalog)).is_err()
    );
    assert!(
        infer_generic_dag_output_schema("bad", "SELECT 1", &[catalog])
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn public_native_dag_admits_integer_sum_and_rejects_float_sum() {
    use futures::TryStreamExt;
    use object_store::ObjectStore;
    use tower::ServiceExt;
    async fn post(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let val = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}));
        (status, val)
    }
    async fn demand(router: &Router, path: &str) -> (StatusCode, Value) {
        for _ in 0..64 {
            let response = post(router, path, json!({})).await;
            if response.0 != StatusCode::ACCEPTED {
                return response;
            }
            assert_eq!(
                response.1["materialization"]["complete"], false,
                "{response:?}"
            );
        }
        panic!("demand did not complete: {path}");
    }
    let meta: Arc<dyn velorix_control::meta_admin::MetaStore> =
        Arc::new(tests::DurableCapabilityMetaStore::new(
            velorix_control::meta_admin::InMemoryMetaStore::default(),
        ));
    let store = Arc::new(object_store::memory::InMemory::new());
    let state = tests::test_authoritative_api_state_with_store(
        store.clone(),
        "native-dag-public-admission",
        meta.clone(),
    )
    .await;
    let router = app(state.clone());
    let catalog = default_scores_relation_catalog().unwrap();
    let version = catalog.relation_schema.relation_version.clone();
    let mut refs = Vec::new();
    for name in ["four_a", "four_b", "four_c", "four_d"] {
        let mut input = catalog.clone();
        input.relation_schema.relation_id = name.into();
        input.relation_schema.relation_name = name.into();
        input.datafusion_registration.name = name.into();
        input.incremental_relation.relation_id = name.into();
        let fingerprint = velorix_core::relation::SchemaFingerprintV1::for_relation_schema(
            &input.relation_schema,
        )
        .unwrap();
        input.schema_fingerprint = fingerprint.clone();
        input.incremental_relation.schema_fingerprint = fingerprint;
        let registered = post(
            &router,
            "/v1/relations",
            public_relation_registration(&input),
        )
        .await;
        assert_eq!(registered.0, StatusCode::CREATED, "{registered:?}");
        refs.push(json!({"relation_id":name,"relation_version":version}));
    }
    let four = post(&router, "/v1/views", json!({
        "view_id":"dag_four_roots", "input_relation_refs":refs,
        "sql":"SELECT COUNT(*) AS n FROM (SELECT score FROM four_a UNION ALL SELECT score FROM four_b UNION ALL SELECT score FROM four_c UNION ALL SELECT score FROM four_d)",
        "response_formats":["json"]
    })).await;
    assert_eq!(four.0, StatusCode::CREATED, "{four:?}");
    let four_active = tests::read_test_active_view(&state, "dag_four_roots")
        .await
        .unwrap();
    assert_eq!(four_active.spec.input_relations.len(), 4);
    let four_identity = active_standing_runtime_identity(&four_active).unwrap();
    assert!(meta
        .read_standing_runtime_checkpoint(
            &four_identity.tenant_id,
            &four_identity.program_id,
            "dag_four_roots"
        )
        .await
        .unwrap()
        .is_none());
    let four_rows = demand(&router, "/v1/views/dag_four_roots/query").await;
    assert_eq!(four_rows.0, StatusCode::OK, "{four_rows:?}");
    assert_eq!(four_rows.1["rows"], json!([{"n":0}]));
    let registration = post(
        &router,
        "/v1/relations",
        public_relation_registration(&catalog),
    )
    .await;
    assert_eq!(registration.0, StatusCode::CREATED, "{registration:?}");
    let sql =
        "SELECT COUNT(*) AS n FROM (SELECT score FROM scores UNION ALL SELECT score FROM scores)";
    let live = post(
        &router,
        "/v1/views",
        json!({
            "view_id":"dag_live", "input_relation_id":"scores", "input_relation_version":version,
            "sql":sql, "response_formats":["json"]
        }),
    )
    .await;
    assert_eq!(live.0, StatusCode::CREATED, "{live:?}");
    let empty = demand(&router, "/v1/views/dag_live/query").await;
    assert_eq!(empty.0, StatusCode::OK, "{empty:?}");
    assert_eq!(empty.1["rows"], json!([{"n":0}]));
    let ingest = post(
        &router,
        "/v1/ingest",
        json!({
            "relation_id":"scores", "relation_version":version,
            "stream_id":"scores-stream", "partition_id":0, "start_offset_inclusive":0,
            "rows":[{"user_id":"before", "score":7}]
        }),
    )
    .await;
    assert_eq!(ingest.0, StatusCode::CREATED, "{ingest:?}");
    let updated = demand(&router, "/v1/views/dag_live/query").await;
    assert_eq!(updated.0, StatusCode::OK, "{updated:?}");
    assert_eq!(updated.1["rows"], json!([{"n":2}]));
    let created = post(
        &router,
        "/v1/views",
        json!({
            "view_id":"dag_count", "input_relation_id":"scores", "input_relation_version":version,
            "sql":sql, "response_formats":["json"]
        }),
    )
    .await;
    assert_eq!(created.0, StatusCode::CREATED, "{created:?}");
    assert_eq!(created.1["coverage"]["state"], "backfill_required");
    let active = tests::read_test_active_view(&state, "dag_count")
        .await
        .unwrap();
    let identity = active_standing_runtime_identity(&active).unwrap();
    assert!(
        meta.read_standing_runtime_checkpoint(
            &identity.tenant_id,
            &identity.program_id,
            "dag_count"
        )
        .await
        .unwrap()
        .is_none(),
        "historical input must remain uncomputed at declaration"
    );
    assert_eq!(active.spec.sql, sql);
    assert_eq!(active.spec.input_relations.len(), 1);
    assert_eq!(active.spec.input_relations[0].relation_id, "scores");
    let registered = read_relation_catalog(&state, "scores", &version)
        .await
        .unwrap();
    assert_eq!(
        active.spec.input_relations[0],
        catalog_input_relation_schema(&registered).unwrap()
    );
    assert_eq!(active.spec.output_relations[0].columns[0].name, "n");
    let first_demand = demand(&router, "/v1/views/dag_count/query").await;
    assert_eq!(first_demand.0, StatusCode::OK, "{first_demand:?}");
    assert_eq!(first_demand.1["rows"], json!([{"n":2}]));

    let sum_sql =
        "SELECT SUM(score) AS n FROM (SELECT score FROM scores UNION ALL SELECT score FROM scores)";
    let sum = post(
        &router,
        "/v1/views",
        json!({
            "view_id":"dag_sum", "input_relation_id":"scores", "input_relation_version":version,
            "sql":sum_sql, "response_formats":["json"]
        }),
    )
    .await;
    assert_eq!(sum.0, StatusCode::CREATED, "{sum:?}");
    assert_eq!(sum.1["coverage"]["state"], "backfill_required");
    let sum_active = tests::read_test_active_view(&state, "dag_sum")
        .await
        .unwrap();
    assert_eq!(sum_active.spec.sql, sum_sql);
    assert_eq!(sum_active.spec.input_relations.len(), 1);
    assert_eq!(
        sum_active.spec.input_relations[0],
        catalog_input_relation_schema(&registered).unwrap()
    );
    assert!(sum_active.spec.output_relations[0].primary_key.is_empty());
    let sum_identity = active_standing_runtime_identity(&sum_active).unwrap();
    assert!(meta
        .read_standing_runtime_checkpoint(
            &sum_identity.tenant_id,
            &sum_identity.program_id,
            "dag_sum"
        )
        .await
        .unwrap()
        .is_none());
    let first_sum = demand(&router, "/v1/views/dag_sum/query").await;
    assert_eq!(first_sum.0, StatusCode::OK, "{first_sum:?}");
    assert_eq!(first_sum.1["rows"], json!([{"n":14}]));
    let next_ingest = post(
        &router,
        "/v1/ingest",
        json!({
            "relation_id":"scores", "relation_version":version,
            "stream_id":"scores-stream", "partition_id":0, "start_offset_inclusive":1,
            "rows":[{"user_id":"after", "score":8}]
        }),
    )
    .await;
    assert_eq!(next_ingest.0, StatusCode::CREATED, "{next_ingest:?}");
    let next_sum = demand(&router, "/v1/views/dag_sum/query").await;
    assert_eq!(next_sum.0, StatusCode::OK, "{next_sum:?}");
    assert_eq!(next_sum.1["rows"], json!([{"n":30}]));

    let float_sum = post(&router, "/v1/views", json!({
        "view_id":"dag_sum_float", "input_relation_id":"scores", "input_relation_version":version,
        "sql":"SELECT SUM(CAST(score AS DOUBLE)) AS n FROM (SELECT score FROM scores UNION ALL SELECT score FROM scores)",
        "response_formats":["json"]
    })).await;
    assert_eq!(float_sum.0, StatusCode::CREATED, "{float_sum:?}");
    let before = tests::list_test_active_views(&state).await.unwrap().len();
    let before_objects: Vec<_> = store.list(None).try_collect().await.unwrap();
    let rejected = post(&router, "/v1/views", json!({
        "view_id":"dag_sum_unsupported", "input_relation_id":"scores", "input_relation_version":version,
        "sql":"CREATE TABLE forbidden (x INT)",
        "response_formats":["json"]
    })).await;
    assert_eq!(rejected.0, StatusCode::BAD_REQUEST, "{rejected:?}");
    assert_eq!(
        tests::list_test_active_views(&state).await.unwrap().len(),
        before
    );
    let after_objects: Vec<_> = store.list(None).try_collect().await.unwrap();
    let mut before_paths: Vec<_> = before_objects
        .into_iter()
        .map(|object| object.location)
        .collect();
    let mut after_paths: Vec<_> = after_objects
        .into_iter()
        .map(|object| object.location)
        .collect();
    before_paths.sort();
    after_paths.sort();
    assert_eq!(before_paths, after_paths);
    assert!(meta
        .read_view_bootstrap("default", "dag_sum_unsupported", "dag_sum_unsupported")
        .await
        .unwrap()
        .is_none());
    assert!(meta
        .read_standing_runtime_owner("default", "dag_sum_unsupported", "dag_sum_unsupported")
        .await
        .unwrap()
        .is_none());
    assert!(meta
        .read_standing_runtime_checkpoint("default", "dag_sum_unsupported", "dag_sum_unsupported")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn public_native_dag_integer_avg_recovers_and_updates_exactly() {
    use tower::ServiceExt;
    use velorix_core::relation::*;

    async fn post(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let val = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}));
        (status, val)
    }

    async fn demand_bits(router: &Router, expected: u64) {
        for _ in 0..64 {
            let response = post(router, "/v1/views/exact_avg/query", json!({})).await;
            if response.0 == StatusCode::ACCEPTED {
                assert_eq!(response.1["materialization"]["complete"], false);
                continue;
            }
            assert_eq!(response.0, StatusCode::OK, "{response:?}");
            let rows = response.1["rows"].as_array().unwrap();
            assert_eq!(rows.len(), 1, "{response:?}");
            assert_eq!(rows[0]["mean"].as_f64().unwrap().to_bits(), expected);
            return;
        }
        panic!("demand did not complete");
    }

    let counts = tests::ObjectStoreAccessCounts::default();
    let store = Arc::new(tests::CountingObjectStore::new(
        Arc::new(object_store::memory::InMemory::new()),
        counts.clone(),
    ));
    let meta: Arc<dyn velorix_control::meta_admin::MetaStore> =
        Arc::new(tests::DurableCapabilityMetaStore::new(
            velorix_control::meta_admin::InMemoryMetaStore::default(),
        ));
    let state = tests::test_authoritative_api_state_with_store(
        store.clone(),
        "exact-avg-owner",
        meta.clone(),
    )
    .await;
    let router = app(state.clone());
    let catalog = VelorixRelationCatalogV1::from_relation_schema(
        VelorixRelationSchemaV1 {
            relation_id: "measurements".into(),
            relation_name: "measurements".into(),
            relation_version: "v1".into(),
            columns: vec![
                RelationColumnV1 {
                    column_id: "reading".into(),
                    name: "reading".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 0,
                    semantic_role: RelationSemanticRoleV1::Value,
                },
                RelationColumnV1 {
                    column_id: "delta".into(),
                    name: "delta".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 1,
                    semantic_role: RelationSemanticRoleV1::Weight,
                },
            ],
            primary_key_column_ids: Vec::new(),
            weight_column_id: "delta".into(),
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
        },
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap();
    let registered = post(
        &router,
        "/v1/relations",
        public_relation_registration(&catalog),
    )
    .await;
    assert_eq!(registered.0, StatusCode::CREATED, "{registered:?}");
    let sql = "SELECT AVG(reading) AS mean FROM (SELECT reading FROM measurements UNION ALL SELECT reading FROM measurements)";
    let declared = post(&router, "/v1/views", json!({
        "view_id":"exact_avg", "input_relation_id":"measurements", "input_relation_version":"v1",
        "sql":sql, "response_formats":["json"]
    })).await;
    assert_eq!(declared.0, StatusCode::CREATED, "{declared:?}");
    let active = tests::read_test_active_view(&state, "exact_avg")
        .await
        .unwrap();
    assert_eq!(active.spec.sql, sql);
    let plan = velorix_core::view_plan::lower_supported_sql_to_logical_plan(
        sql,
        std::slice::from_ref(&catalog),
        &active.spec.output_relations[0],
    )
    .unwrap();
    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::NativeDag { .. }
    ));
    let first = post(
        &router,
        "/v1/ingest",
        json!({
            "relation_id":"measurements", "relation_version":"v1", "stream_id":"measurement-stream",
            "partition_id":0, "start_offset_inclusive":0,
            "rows":[{"reading":9007199254740992i64},{"reading":1},{"reading":-9007199254740992i64}]
        }),
    )
    .await;
    assert_eq!(first.0, StatusCode::CREATED, "{first:?}");
    demand_bits(&router, 0x3fd5_5555_5555_5555).await;
    let identity = active_standing_runtime_identity(&active).unwrap();
    let checkpoint = meta
        .read_standing_runtime_checkpoint(&identity.tenant_id, &identity.program_id, "exact_avg")
        .await
        .unwrap()
        .expect("demand must publish a checkpoint");
    let predecessor = meta
        .read_standing_runtime_owner(&identity.tenant_id, &identity.program_id, "exact_avg")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(predecessor.owner_id, state.owner_id);
    let old_token = standing_runtime_owner_token_from_claim(&predecessor);
    let old_claim = meta
        .renew_standing_runtime_owner(old_token.clone(), 5_000)
        .await
        .unwrap();
    drop(router);
    drop(state);
    let restored = tests::test_authoritative_api_state_with_store(
        store.clone(),
        "exact-avg-owner",
        meta.clone(),
    )
    .await;
    assert_ne!(restored.owner_id, old_claim.owner_id);
    counts.clear();
    let router = app(restored.clone());
    demand_bits(&router, 0x3fd5_5555_5555_5555).await;
    assert!(counts
        .get_paths()
        .iter()
        .any(|path| path == &checkpoint.checkpoint_key));
    let recovered = meta
        .read_standing_runtime_checkpoint(&identity.tenant_id, &identity.program_id, "exact_avg")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered.checkpoint_key, checkpoint.checkpoint_key);
    let appended = post(
        &router,
        "/v1/ingest",
        json!({
            "relation_id":"measurements", "relation_version":"v1", "stream_id":"measurement-stream",
            "partition_id":0, "start_offset_inclusive":3, "rows":[{"reading":3}]
        }),
    )
    .await;
    assert_eq!(appended.0, StatusCode::CREATED, "{appended:?}");
    let pending = post(&router, "/v1/views/exact_avg/query", json!({})).await;
    assert_eq!(pending.0, StatusCode::ACCEPTED, "{pending:?}");
    assert_eq!(
        pending.1["materialization"]["status"],
        "owner_unavailable_pending"
    );
    assert_eq!(
        meta.read_standing_runtime_checkpoint(
            &identity.tenant_id,
            &identity.program_id,
            "exact_avg"
        )
        .await
        .unwrap()
        .unwrap()
        .checkpoint_key,
        checkpoint.checkpoint_key
    );
    tokio::time::timeout(std::time::Duration::from_secs(7), async {
        loop {
            if meta
                .read_standing_runtime_owner(&identity.tenant_id, &identity.program_id, "exact_avg")
                .await
                .unwrap()
                .is_none()
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("predecessor lease did not expire within the test bound");
    assert!(matches!(
        meta.renew_standing_runtime_owner(old_token, 30_000).await,
        Err(MetaStoreError::StandingRuntimeOwnerMismatch)
    ));
    demand_bits(&router, 1.0f64.to_bits()).await;
    let successor = meta
        .read_standing_runtime_owner(&identity.tenant_id, &identity.program_id, "exact_avg")
        .await
        .unwrap()
        .expect("public demand must acquire the expired lease");
    assert_eq!(successor.owner_id, restored.owner_id);
    assert_eq!(successor.owner_epoch, old_claim.owner_epoch + 1);
    let updated = meta
        .read_standing_runtime_checkpoint(&identity.tenant_id, &identity.program_id, "exact_avg")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(updated.checkpoint_key, checkpoint.checkpoint_key);
    drop(router);
    drop(restored);
    let recovered_again =
        tests::test_authoritative_api_state_with_store(store, "exact-avg-owner", meta.clone())
            .await;
    assert_ne!(recovered_again.owner_id, successor.owner_id);
    counts.clear();
    demand_bits(&app(recovered_again), 1.0f64.to_bits()).await;
    assert!(counts
        .get_paths()
        .iter()
        .any(|path| path == &updated.checkpoint_key));
}

#[tokio::test]
async fn public_native_dag_float_median_arrow_append_and_fresh_state() {
    use arrow::array::{Array, Float32Array, Float64Array, Int64Array};
    use arrow::datatypes::DataType;
    use tower::ServiceExt;
    use velorix_core::relation::*;

    async fn post(
        router: &Router,
        path: &str,
        body: Value,
        json_response: bool,
    ) -> axum::response::Response {
        let mut request = Request::builder()
            .method("POST")
            .uri(path)
            .header(header::CONTENT_TYPE, "application/json");
        if json_response {
            request = request.header(header::ACCEPT, "application/json");
        }
        router
            .clone()
            .oneshot(request.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap()
    }

    async fn check_arrow(router: &Router, is32: bool, expected: f64) {
        for _ in 0..64 {
            let response = post(router, "/v1/views/median_view/query", json!({}), false).await;
            if response.status() == StatusCode::ACCEPTED {
                let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let pending: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(pending["materialization"]["complete"], false);
                continue;
            }
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "application/vnd.apache.arrow.stream"
            );
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let mut reader =
                arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
                    .unwrap();
            let schema = reader.schema();
            assert_eq!(schema.fields().len(), 2);
            assert_eq!(schema.field(0).name(), "bucket");
            assert_eq!(schema.field(0).data_type(), &DataType::Int64);
            assert_eq!(schema.field(1).name(), "middle");
            assert_eq!(
                schema.field(1).data_type(),
                if is32 {
                    &DataType::Float32
                } else {
                    &DataType::Float64
                }
            );
            assert!(schema.field(1).is_nullable());
            let batches = reader.by_ref().collect::<Result<Vec<_>, _>>().unwrap();
            assert_eq!(
                batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                1
            );
            let batch = batches.iter().find(|batch| batch.num_rows() == 1).unwrap();
            let bucket = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert!(!bucket.is_null(0));
            assert_eq!(bucket.value(0), 1);
            let values = batch.column(1);
            assert!(!values.is_null(0));
            if is32 {
                assert_eq!(
                    values
                        .as_any()
                        .downcast_ref::<Float32Array>()
                        .unwrap()
                        .value(0)
                        .to_bits(),
                    (expected as f32).to_bits()
                );
            } else {
                assert_eq!(
                    values
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .value(0)
                        .to_bits(),
                    expected.to_bits()
                );
            }
            return;
        }
        panic!("median demand did not complete");
    }

    for is32 in [true, false] {
        let counts = tests::ObjectStoreAccessCounts::default();
        let store = Arc::new(tests::CountingObjectStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            counts.clone(),
        ));
        let meta = Arc::new(tests::DurableCapabilityMetaStore::new(
            velorix_control::meta_admin::InMemoryMetaStore::default(),
        ));
        let state = tests::test_authoritative_api_state_with_store(
            store.clone(),
            "median-source",
            meta.clone(),
        )
        .await;
        let router = app(state.clone());
        let (logical, physical) = if is32 {
            (VelorixLogicalTypeV1::Float32, ArrowPhysicalTypeV1::Float32)
        } else {
            (VelorixLogicalTypeV1::Float64, ArrowPhysicalTypeV1::Float64)
        };
        let columns = [
            (
                "bucket",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                RelationSemanticRoleV1::Value,
            ),
            ("value", logical, physical, RelationSemanticRoleV1::Value),
            (
                "weight",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                RelationSemanticRoleV1::Weight,
            ),
        ]
        .into_iter()
        .enumerate()
        .map(
            |(ordinal, (name, logical_type, physical_arrow_type, semantic_role))| {
                RelationColumnV1 {
                    column_id: name.into(),
                    name: name.into(),
                    logical_type,
                    physical_arrow_type,
                    nullable: false,
                    ordinal: ordinal as u32,
                    semantic_role,
                }
            },
        )
        .collect();
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            VelorixRelationSchemaV1 {
                relation_id: "measurements".into(),
                relation_name: "measurements".into(),
                relation_version: "v1".into(),
                columns,
                primary_key_column_ids: vec![],
                weight_column_id: "weight".into(),
                allowed_operations: vec![RelationOperationV1::Insert],
                event_time_column_id: None,
            },
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        let registered = post(
            &router,
            "/v1/relations",
            public_relation_registration(&catalog),
            true,
        )
        .await;
        assert_eq!(registered.status(), StatusCode::CREATED);
        let initial = post(&router, "/v1/ingest", json!({
            "relation_id":"measurements", "relation_version":"v1", "stream_id":"measurement-stream", "partition_id":0,
            "start_offset_inclusive":0, "rows":[{"bucket":1,"value":1.0},{"bucket":1,"value":3.0},{"bucket":1,"value":5.0}]
        }), true).await;
        assert_eq!(initial.status(), StatusCode::CREATED);
        let sql = "SELECT bucket, MEDIAN(value) AS middle FROM measurements GROUP BY bucket";
        let declared = post(&router, "/v1/views", json!({"view_id":"median_view", "input_relation_id":"measurements", "input_relation_version":"v1", "sql":sql}), true).await;
        assert_eq!(declared.status(), StatusCode::CREATED);
        let declaration: Value = serde_json::from_slice(
            &axum::body::to_bytes(declared.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(declaration["coverage"]["state"], "backfill_required");
        let active = tests::read_test_active_view(&state, "median_view")
            .await
            .unwrap();
        assert_eq!(active.spec.sql, sql);
        let plan = velorix_core::view_plan::lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &active.spec.output_relations[0],
        )
        .unwrap();
        assert!(matches!(
            plan.execution,
            VelorixLogicalViewExecutionV1::NativeDag { .. }
        ));
        let identity = active_standing_runtime_identity(&active).unwrap();
        assert!(meta
            .read_standing_runtime_checkpoint(
                &identity.tenant_id,
                &identity.program_id,
                "median_view"
            )
            .await
            .unwrap()
            .is_none());
        check_arrow(&router, is32, 3.0).await;
        let first_checkpoint = meta
            .read_standing_runtime_checkpoint(
                &identity.tenant_id,
                &identity.program_id,
                "median_view",
            )
            .await
            .unwrap()
            .expect("initial demand must publish a checkpoint");
        let append = post(&router, "/v1/ingest", json!({
            "relation_id":"measurements", "relation_version":"v1", "stream_id":"measurement-stream", "partition_id":0,
            "start_offset_inclusive":3, "rows":[{"bucket":1,"value":7.0}]
        }), true).await;
        assert_eq!(append.status(), StatusCode::CREATED);
        check_arrow(&router, is32, 4.0).await;
        let saved = meta
            .read_standing_runtime_checkpoint(
                &identity.tenant_id,
                &identity.program_id,
                "median_view",
            )
            .await
            .unwrap()
            .expect("checkpoint after demand");
        assert_ne!(saved.checkpoint_key, first_checkpoint.checkpoint_key);
        let original_owner = state.owner_id.clone();
        drop(router);
        drop(state);
        let fresh =
            tests::test_authoritative_api_state_with_store(store, "median-source", meta.clone())
                .await;
        assert_ne!(fresh.owner_id, original_owner);
        counts.clear();
        check_arrow(&app(fresh), is32, 4.0).await;
        assert!(counts
            .get_paths()
            .iter()
            .any(|path| path == &saved.checkpoint_key));
        assert_eq!(
            meta.read_standing_runtime_checkpoint(
                &identity.tenant_id,
                &identity.program_id,
                "median_view"
            )
            .await
            .unwrap()
            .unwrap()
            .checkpoint_key,
            saved.checkpoint_key
        );
    }
}

#[test]
fn public_integer_catalogs_bind_all_eight_arrow_widths() {
    use arrow::datatypes::DataType;
    use velorix_core::relation::{
        ArrowPhysicalTypeV1 as Physical, VelorixLogicalTypeV1 as Logical,
    };
    for (logical, physical, arrow) in [
        (Logical::Int8, Physical::Int8, DataType::Int8),
        (Logical::Int16, Physical::Int16, DataType::Int16),
        (Logical::Int32, Physical::Int32, DataType::Int32),
        (Logical::Int64, Physical::Int64, DataType::Int64),
        (Logical::UInt8, Physical::UInt8, DataType::UInt8),
        (Logical::UInt16, Physical::UInt16, DataType::UInt16),
        (Logical::UInt32, Physical::UInt32, DataType::UInt32),
        (Logical::UInt64, Physical::UInt64, DataType::UInt64),
    ] {
        let mut fixture = default_scores_relation_catalog().unwrap();
        fixture.relation_schema.columns[1].logical_type = logical;
        fixture.relation_schema.columns[1].physical_arrow_type = physical.clone();
        let payload = public_relation_registration(&fixture);
        let public: PublicRelationCatalogV1 =
            serde_json::from_value(payload["catalog"].clone()).unwrap();
        let catalog = public.into_internal().unwrap();
        let column = &catalog.relation_schema.columns[1];
        assert_eq!(column.physical_arrow_type, physical);
        let array = relation_json_column_to_arrow_array(column, &[json!({"score":7})]).unwrap();
        assert_eq!(array.data_type(), &arrow);
    }
}

#[tokio::test]
async fn public_grouped_uint64_avg_uses_float64_arrow_and_admits_sum() {
    use arrow::array::{Array, Float64Array};
    use arrow::datatypes::DataType;
    use tower::ServiceExt;
    use velorix_core::relation::{ArrowPhysicalTypeV1, SchemaFingerprintV1, VelorixLogicalTypeV1};

    async fn post(
        router: &Router,
        path: &str,
        body: Value,
        json_response: bool,
    ) -> axum::response::Response {
        let mut request = Request::builder()
            .method("POST")
            .uri(path)
            .header(header::CONTENT_TYPE, "application/json");
        if json_response {
            request = request.header(header::ACCEPT, "application/json");
        }
        router
            .clone()
            .oneshot(request.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap()
    }

    for nullable in [false, true] {
        let meta = Arc::new(tests::DurableCapabilityMetaStore::new(
            velorix_control::meta_admin::InMemoryMetaStore::default(),
        ));
        let state = tests::test_authoritative_api_state_with_store(
            Arc::new(object_store::memory::InMemory::new()),
            "uint64-avg-public",
            meta.clone(),
        )
        .await;
        let router = app(state.clone());
        let mut catalog = default_scores_relation_catalog().unwrap();
        let column = &mut catalog.relation_schema.columns[1];
        column.logical_type = VelorixLogicalTypeV1::UInt64;
        column.physical_arrow_type = ArrowPhysicalTypeV1::UInt64;
        column.nullable = nullable;
        let fingerprint =
            SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
        catalog.schema_fingerprint = fingerprint.clone();
        catalog.incremental_relation.schema_fingerprint = fingerprint;
        let version = catalog.relation_schema.relation_version.clone();
        let registered = post(
            &router,
            "/v1/relations",
            public_relation_registration(&catalog),
            true,
        )
        .await;
        assert_eq!(registered.status(), StatusCode::CREATED);
        let mut rows = vec![
            json!({"user_id":"a","score":9223372036854775808u64}),
            json!({"user_id":"a","score":0}),
        ];
        if nullable {
            rows.push(json!({"user_id":"a","score":null}));
        }
        let input = post(&router, "/v1/ingest", json!({"relation_id":"scores", "relation_version":version,
            "stream_id":"uint64-stream", "partition_id":0, "start_offset_inclusive":0, "rows":rows}), true).await;
        assert_eq!(input.status(), StatusCode::CREATED);
        let sql = "SELECT user_id, AVG(score) AS mean FROM scores GROUP BY user_id";
        let created = post(
            &router,
            "/v1/views",
            json!({"view_id":"uint64_mean", "input_relation_id":"scores",
            "input_relation_version":version, "sql":sql}),
            true,
        )
        .await;
        assert_eq!(created.status(), StatusCode::CREATED);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(created.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["coverage"]["state"], "backfill_required");
        let active = tests::read_test_active_view(&state, "uint64_mean")
            .await
            .unwrap();
        assert_eq!(active.spec.sql, sql);
        assert_eq!(
            active.spec.output_relations[0].columns[1].data_type,
            SqlDataType::Float64
        );
        let registered = read_relation_catalog(&state, "scores", &version)
            .await
            .unwrap();
        assert_eq!(
            registered.relation_schema.columns[1].physical_arrow_type,
            ArrowPhysicalTypeV1::UInt64
        );
        let plan = velorix_core::view_plan::lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&registered),
            &active.spec.output_relations[0],
        )
        .unwrap();
        assert!(matches!(
            plan.execution,
            VelorixLogicalViewExecutionV1::SingleKeySumCount { .. }
        ));
        let identity = active_standing_runtime_identity(&active).unwrap();
        assert!(meta
            .read_standing_runtime_checkpoint(
                &identity.tenant_id,
                &identity.program_id,
                "uint64_mean"
            )
            .await
            .unwrap()
            .is_none());
        let mut complete = false;
        for _ in 0..64 {
            let response = post(&router, "/v1/views/uint64_mean/query", json!({}), false).await;
            if response.status() == StatusCode::ACCEPTED {
                let body: Value = serde_json::from_slice(
                    &axum::body::to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(body["materialization"]["complete"], false);
                continue;
            }
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "application/vnd.apache.arrow.stream"
            );
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let reader =
                arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
                    .unwrap();
            assert_eq!(reader.schema().field(1).data_type(), &DataType::Float64);
            let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
            assert_eq!(
                batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                1
            );
            let batch = batches.iter().find(|batch| batch.num_rows() == 1).unwrap();
            let average = batch
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            assert!(!average.is_null(0));
            assert_eq!(
                average.value(0).to_bits(),
                (4611686018427387904.0f64).to_bits()
            );
            complete = true;
            break;
        }
        assert!(complete, "uint64 AVG demand did not complete");
        for (view_id, sql) in [
            ("uint64_filtered_mean", "SELECT user_id, AVG(score) FILTER (WHERE score > 0) AS mean FROM scores GROUP BY user_id"),
            ("uint64_where_mean", "SELECT user_id, AVG(score) AS mean FROM scores WHERE score > 0 GROUP BY user_id"),
        ] {
            let response = post(&router, "/v1/views", json!({"view_id":view_id, "input_relation_id":"scores", "input_relation_version":version, "sql":sql, "response_formats":["json"]}), true).await;
            assert_eq!(response.status(), StatusCode::CREATED, "{view_id}");
            let mut observed = false;
            for _ in 0..64 {
                let response = post(&router, &format!("/v1/views/{view_id}/query"), json!({}), true).await;
                let status = response.status();
                let body: Value = serde_json::from_slice(&axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
                if status == StatusCode::ACCEPTED {
                    assert_eq!(body["materialization"]["complete"], false);
                    continue;
                }
                assert_eq!(status, StatusCode::OK, "{view_id}: {body}");
                let rows = body["rows"].as_array().unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0]["mean"].as_f64().unwrap().to_bits(), 9_223_372_036_854_775_808_f64.to_bits());
                observed = true;
                break;
            }
            assert!(observed, "{view_id} demand did not complete");
        }
        let admitted = post(&router, "/v1/views", json!({"view_id":"uint64_sum", "input_relation_id":"scores",
            "input_relation_version":version, "sql":"SELECT user_id, SUM(score) AS total FROM scores GROUP BY user_id"}), true).await;
        assert_eq!(admitted.status(), StatusCode::CREATED);
        // Query admitted uint64_sum view to verify it actually materializes.
        let mut sum_ok = false;
        for _ in 0..40 {
            let response = post(&router, "/v1/views/uint64_sum/query", json!({}), true).await;
            let status = response.status();
            let body: Value = serde_json::from_slice(
                &axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap(),
            )
            .unwrap();
            if status == StatusCode::ACCEPTED {
                continue;
            }
            assert_eq!(status, StatusCode::OK, "uint64_sum: {body}");
            let rows = body["rows"].as_array().unwrap();
            assert_eq!(rows.len(), 1);
            assert!(rows[0].get("total").is_some(), "missing total in {body}");
            sum_ok = true;
            break;
        }
        assert!(sum_ok, "uint64_sum demand did not complete");
    }
}

#[tokio::test]
async fn public_filtered_join_empty_group_publishes_nullable_aggregates() {
    use arrow::array::{Array, Int64Array, StringArray};
    use futures::TryStreamExt;
    use object_store::ObjectStore;
    use tower::ServiceExt;
    use velorix_core::relation::SchemaFingerprintV1;

    async fn post(
        router: &Router,
        path: &str,
        body: Value,
        json_response: bool,
    ) -> axum::response::Response {
        let mut request = Request::builder()
            .method("POST")
            .uri(path)
            .header(header::CONTENT_TYPE, "application/json");
        if json_response {
            request = request.header(header::ACCEPT, "application/json");
        }
        router
            .clone()
            .oneshot(request.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap()
    }

    async fn assert_plain_sum(router: &Router) {
        for _ in 0..64 {
            let response = post(router, "/v1/views/plain_join_sum/query", json!({}), false).await;
            if response.status() == StatusCode::ACCEPTED {
                let body: Value = serde_json::from_slice(
                    &axum::body::to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(body["materialization"]["complete"], false);
                continue;
            }
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "application/vnd.apache.arrow.stream"
            );
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let reader =
                arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
                    .unwrap();
            assert!(reader.schema().field(1).is_nullable());
            assert!(!reader.schema().field(2).is_nullable());
            let mut keys = Vec::new();
            for batch in reader {
                let batch = batch.unwrap();
                let group = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let sum = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let count = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for index in 0..batch.num_rows() {
                    keys.push(group.value(index).to_string());
                    assert!(sum.is_null(index));
                    assert!(!count.is_null(index));
                    assert_eq!(count.value(index), 1);
                }
            }
            keys.sort();
            assert_eq!(keys, vec!["a", "b"]);
            return;
        }
        panic!("plain join SUM demand did not complete");
    }

    for nullable_input in [false, true] {
        let meta = Arc::new(tests::DurableCapabilityMetaStore::new(
            velorix_control::meta_admin::InMemoryMetaStore::default(),
        ));
        let counts = tests::ObjectStoreAccessCounts::default();
        let store = Arc::new(tests::CountingObjectStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            counts.clone(),
        ));
        let state = tests::test_authoritative_api_state_with_store(
            store.clone(),
            "join-nullable-public",
            meta.clone(),
        )
        .await;
        let router = app(state.clone());
        let catalog = default_scores_relation_catalog().unwrap();
        let version = catalog.relation_schema.relation_version.clone();
        for name in ["left_scores", "right_scores"] {
            let mut input = catalog.clone();
            input.relation_schema.relation_id = name.into();
            input.relation_schema.relation_name = name.into();
            input.relation_schema.columns[1].nullable = nullable_input && name == "left_scores";
            input.datafusion_registration.name = name.into();
            input.incremental_relation.relation_id = name.into();
            let fingerprint =
                SchemaFingerprintV1::for_relation_schema(&input.relation_schema).unwrap();
            input.schema_fingerprint = fingerprint.clone();
            input.incremental_relation.schema_fingerprint = fingerprint;
            let registered = post(
                &router,
                "/v1/relations",
                public_relation_registration(&input),
                true,
            )
            .await;
            assert_eq!(registered.status(), StatusCode::CREATED);
            let score = if nullable_input && name == "left_scores" {
                Value::Null
            } else {
                json!(7)
            };
            let ingested = post(
                &router,
                "/v1/ingest",
                json!({"relation_id":name,"relation_version":version,
            "stream_id":format!("{name}-stream"),"partition_id":0,"start_offset_inclusive":0,
            "rows":[{"user_id":"a","score":score}]}),
                true,
            )
            .await;
            assert_eq!(ingested.status(), StatusCode::CREATED);
        }
        let mut before_objects: Vec<_> = store.list(None).try_collect().await.unwrap();
        before_objects.sort_by(|left, right| left.location.cmp(&right.location));
        let before_views = tests::list_test_active_views(&state).await.unwrap().len();
        for (index, (join, alias)) in [
            ("JOIN", "__velorix_left_join_group_row_count_v1"),
            ("LEFT JOIN", "__VELORIX_LEFT_JOIN_GROUP_ROW_COUNT_V1"),
            ("JOIN", "__velorix_sum_qualifying_count_v1:total"),
            (
                "LEFT JOIN",
                "__velorix_single_key_sum_qualifying_count_v1:total",
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let view_id = format!("reserved_alias_{index}");
            let sql = format!("SELECT r.user_id, AVG(l.score) FILTER (WHERE l.score > 10) AS \"{alias}\" FROM left_scores l {join} right_scores r ON l.user_id = r.user_id GROUP BY r.user_id");
            let rejected = post(&router, "/v1/views", json!({"view_id":view_id, "input_relation_refs":[
                {"relation_id":"left_scores","relation_version":version}, {"relation_id":"right_scores","relation_version":version}], "sql":sql}), true).await;
            assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
            let body: Value = serde_json::from_slice(
                &axum::body::to_bytes(rejected.into_body(), usize::MAX)
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert!(
                body["error"]
                    .as_str()
                    .unwrap()
                    .contains("reserved for runtime bookkeeping"),
                "{body}"
            );
            assert!(tests::read_test_active_view(&state, &view_id)
                .await
                .is_err());
            assert!(meta
                .read_view_bootstrap("default", &view_id, &view_id)
                .await
                .unwrap()
                .is_none());
            assert!(meta
                .read_standing_runtime_owner("default", &view_id, &view_id)
                .await
                .unwrap()
                .is_none());
            assert!(meta
                .read_standing_runtime_checkpoint("default", &view_id, &view_id)
                .await
                .unwrap()
                .is_none());
        }
        let mut after_objects: Vec<_> = store.list(None).try_collect().await.unwrap();
        after_objects.sort_by(|left, right| left.location.cmp(&right.location));
        assert_eq!(
            before_objects
                .iter()
                .map(|item| &item.location)
                .collect::<Vec<_>>(),
            after_objects
                .iter()
                .map(|item| &item.location)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            tests::list_test_active_views(&state).await.unwrap().len(),
            before_views
        );
        let filtered_sql = "SELECT r.user_id, SUM(l.score) FILTER (WHERE l.score > 10) AS total, MIN(l.score) FILTER (WHERE l.score > 10) AS low, MAX(l.score) FILTER (WHERE l.score > 10) AS high, AVG(l.score) FILTER (WHERE l.score > 10) AS mean, COUNT(*) AS n FROM left_scores l JOIN right_scores r ON l.user_id = r.user_id GROUP BY r.user_id";
        let sql = if nullable_input {
            filtered_sql.replace(" FILTER (WHERE l.score > 10)", "")
        } else {
            filtered_sql.to_string()
        };
        let created = post(&router, "/v1/views", json!({"view_id":"filtered_join", "input_relation_refs":[
        {"relation_id":"left_scores","relation_version":version}, {"relation_id":"right_scores","relation_version":version}], "sql":sql}), true).await;
        assert_eq!(created.status(), StatusCode::CREATED);
        let active = tests::read_test_active_view(&state, "filtered_join")
            .await
            .unwrap();
        let columns = &active.spec.output_relations[0].columns;
        assert_eq!(columns.len(), 6);
        for column in &columns[1..5] {
            assert!(column.nullable, "{}", column.name);
        }
        assert!(!columns[5].nullable);
        let mut complete = false;
        for _ in 0..64 {
            let response = post(&router, "/v1/views/filtered_join/query", json!({}), false).await;
            if response.status() == StatusCode::ACCEPTED {
                let body: Value = serde_json::from_slice(
                    &axum::body::to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(body["materialization"]["complete"], false);
                continue;
            }
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "application/vnd.apache.arrow.stream"
            );
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let reader =
                arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
                    .unwrap();
            for field in &reader.schema().fields()[1..5] {
                assert!(field.is_nullable(), "{}", field.name());
            }
            assert!(!reader.schema().field(5).is_nullable());
            let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
            assert_eq!(
                batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                1
            );
            let batch = batches.iter().find(|batch| batch.num_rows() == 1).unwrap();
            for index in 1..5 {
                assert!(batch.column(index).is_null(0));
            }
            let n = batch
                .column(5)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert!(!n.is_null(0));
            assert_eq!(n.value(0), 1);
            complete = true;
            break;
        }
        assert!(
            complete,
            "join demand did not complete; nullable input={nullable_input}"
        );
        if nullable_input {
            let sql = "SELECT r.user_id, SUM(l.score) AS total, COUNT(*) AS n FROM left_scores l JOIN right_scores r ON l.user_id = r.user_id GROUP BY r.user_id";
            let declared = post(&router, "/v1/views", json!({"view_id":"plain_join_sum", "input_relation_refs":[
                {"relation_id":"left_scores","relation_version":version}, {"relation_id":"right_scores","relation_version":version}], "sql":sql}), true).await;
            assert_eq!(declared.status(), StatusCode::CREATED);
            for (name, score) in [("left_scores", Value::Null), ("right_scores", json!(7))] {
                let input = post(&router, "/v1/ingest", json!({"relation_id":name,"relation_version":version,
                    "stream_id":format!("{name}-stream"),"partition_id":0,"start_offset_inclusive":1,
                    "rows":[{"user_id":"b","score":score}]}), true).await;
                assert_eq!(input.status(), StatusCode::CREATED);
            }
            assert_plain_sum(&router).await;
            let active = tests::read_test_active_view(&state, "plain_join_sum")
                .await
                .unwrap();
            let identity = active_standing_runtime_identity(&active).unwrap();
            let saved = meta
                .read_standing_runtime_checkpoint(
                    &identity.tenant_id,
                    &identity.program_id,
                    "plain_join_sum",
                )
                .await
                .unwrap()
                .expect("plain join checkpoint");
            let old_owner = state.owner_id.clone();
            drop(router);
            drop(state);
            let fresh = tests::test_authoritative_api_state_with_store(
                store,
                "join-nullable-public",
                meta.clone(),
            )
            .await;
            assert_ne!(fresh.owner_id, old_owner);
            counts.clear();
            assert_plain_sum(&app(fresh)).await;
            assert!(counts
                .get_paths()
                .iter()
                .any(|path| path == &saved.checkpoint_key));
        }
    }
}

#[tokio::test]
async fn public_window_sum_keeps_empty_filtered_null_and_zero_groups_after_fresh_read() {
    use tower::ServiceExt;
    use velorix_core::relation::{
        ArrowPhysicalTypeV1, RelationColumnV1, RelationSemanticRoleV1, SchemaFingerprintV1,
        VelorixLogicalTypeV1,
    };

    async fn post(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let val = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}));
        (status, val)
    }
    async fn query(router: &Router) -> Value {
        for _ in 0..64 {
            let response = post(router, "/v1/views/window_sum/query", json!({})).await;
            if response.0 == StatusCode::ACCEPTED {
                assert_eq!(response.1["materialization"]["complete"], false);
                continue;
            }
            assert_eq!(response.0, StatusCode::OK, "{response:?}");
            return response.1["rows"].clone();
        }
        panic!("window demand did not complete");
    }

    let counts = tests::ObjectStoreAccessCounts::default();
    let store = Arc::new(tests::CountingObjectStore::new(
        Arc::new(object_store::memory::InMemory::new()),
        counts.clone(),
    ));
    let meta: Arc<dyn velorix_control::meta_admin::MetaStore> =
        Arc::new(tests::DurableCapabilityMetaStore::new(
            velorix_control::meta_admin::InMemoryMetaStore::default(),
        ));
    let state = tests::test_authoritative_api_state_with_store(
        store.clone(),
        "window-sum-source",
        meta.clone(),
    )
    .await;
    let router = app(state.clone());
    let mut catalog = default_scores_relation_catalog().unwrap();
    catalog.relation_schema.columns[1].nullable = true;
    catalog.relation_schema.columns[2].ordinal = 3;
    catalog.relation_schema.columns.insert(
        2,
        RelationColumnV1 {
            column_id: "event_time".into(),
            name: "event_time".into(),
            logical_type: VelorixLogicalTypeV1::Int64,
            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
            nullable: false,
            ordinal: 2,
            semantic_role: RelationSemanticRoleV1::EventTime,
        },
    );
    catalog.relation_schema.event_time_column_id = Some("event_time".into());
    let fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
    catalog.schema_fingerprint = fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = fingerprint;
    let version = catalog.relation_schema.relation_version.clone();
    let registered = post(
        &router,
        "/v1/relations",
        public_relation_registration(&catalog),
    )
    .await;
    assert_eq!(registered.0, StatusCode::CREATED, "{registered:?}");
    let ingest = post(&router, "/v1/ingest", json!({"relation_id":"scores", "relation_version":version,
        "stream_id":"window-stream", "partition_id":0, "start_offset_inclusive":0,
        "event_time_watermark":{"event_time_column_id":"event_time","max_observed_event_time_ns":60000000000i64,"watermark_ns":60000000000i64},
        "rows":[{"user_id":"filtered","score":42,"event_time":10000000000i64},
                {"user_id":"nulls","score":null,"event_time":10000000000i64},
                {"user_id":"zero","score":5,"event_time":10000000000i64},
                {"user_id":"zero","score":-5,"event_time":10000000000i64},
                {"user_id":"boundary","score":1,"event_time":60000000000i64}]})).await;
    assert_eq!(ingest.0, StatusCode::CREATED, "{ingest:?}");
    let sql = "SELECT user_id, window_start, window_end, SUM(score) FILTER (WHERE score != 42) AS total, COUNT(*) AS n, COUNT(*) FILTER (WHERE score != 42) AS selected FROM TUMBLE(scores, event_time, INTERVAL '60 seconds') GROUP BY user_id, window_start, window_end";
    let created = post(
        &router,
        "/v1/views",
        json!({"view_id":"window_sum", "input_relation_id":"scores",
        "input_relation_version":version, "sql":sql, "response_formats":["json"]}),
    )
    .await;
    assert_eq!(created.0, StatusCode::CREATED, "{created:?}");
    let active = tests::read_test_active_view(&state, "window_sum")
        .await
        .unwrap();
    let columns = &active.spec.output_relations[0].columns;
    let total = columns
        .iter()
        .find(|column| column.name == "total")
        .unwrap();
    assert!(total.nullable);
    assert!(
        !columns
            .iter()
            .find(|column| column.name == "n")
            .unwrap()
            .nullable
    );
    assert!(
        !columns
            .iter()
            .find(|column| column.name == "selected")
            .unwrap()
            .nullable
    );
    let mut rows = query(&router).await.as_array().unwrap().clone();
    rows.sort_by_key(Value::to_string);
    let mut expected = vec![
        json!({"user_id":"filtered","window_start":0,"window_end":60000000000i64,"total":null,"n":1,"selected":0}),
        json!({"user_id":"nulls","window_start":0,"window_end":60000000000i64,"total":null,"n":1,"selected":0}),
        json!({"user_id":"zero","window_start":0,"window_end":60000000000i64,"total":0,"n":2,"selected":2}),
    ];
    expected.sort_by_key(Value::to_string);
    assert_eq!(rows, expected);
    let identity = active_standing_runtime_identity(&active).unwrap();
    let saved = meta
        .read_standing_runtime_checkpoint(&identity.tenant_id, &identity.program_id, "window_sum")
        .await
        .unwrap()
        .expect("demand checkpoint");
    let old_owner = state.owner_id.clone();
    drop(router);
    drop(state);
    let fresh =
        tests::test_authoritative_api_state_with_store(store, "window-sum-source", meta.clone())
            .await;
    assert_ne!(fresh.owner_id, old_owner);
    counts.clear();
    let mut recovered = query(&app(fresh)).await.as_array().unwrap().clone();
    recovered.sort_by_key(Value::to_string);
    assert_eq!(recovered, expected);
    assert!(counts
        .get_paths()
        .iter()
        .any(|path| path == &saved.checkpoint_key));
}

#[tokio::test]
async fn public_native_dag_legacy_declaration_rejects_before_bootstrap() {
    use tower::ServiceExt;
    async fn post(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let val = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}));
        (status, val)
    }
    let meta = Arc::new(velorix_control::meta_admin::InMemoryMetaStore::default());
    let mut state = tests::with_initialized_active_view_meta_store(
        tests::test_api_state_with_store(
            Arc::new(object_store::memory::InMemory::new()),
            "native-dag-legacy-reject",
            false,
        )
        .await,
        meta.clone(),
    )
    .await;
    // PHASE-C2-RETIRE-LEGACY: explicitly exercises legacy mode refusal before bootstrap.
    state.relation_ingest_mode = RelationIngestMode::Legacy;
    assert!(!state.authoritative_relation_ingest_enabled());
    let router = app(state.clone());
    let catalog = default_scores_relation_catalog().unwrap();
    let registration = post(
        &router,
        "/v1/relations",
        public_relation_registration(&catalog),
    )
    .await;
    assert_eq!(registration.0, StatusCode::CREATED, "{registration:?}");
    let before = tests::list_test_active_views(&state).await.unwrap().len();
    let response = post(&router, "/v1/views", json!({
        "view_id":"legacy_dag", "input_relation_id":"scores",
        "input_relation_version":catalog.relation_schema.relation_version,
        "sql":"SELECT COUNT(*) AS n FROM (SELECT score FROM scores UNION ALL SELECT score FROM scores)",
        "response_formats":["json"]
    })).await;
    assert_eq!(response.0, StatusCode::BAD_REQUEST, "{response:?}");
    assert!(
        response
            .1
            .to_string()
            .contains("native DAG declaration requires metadata-only demand materialization"),
        "{response:?}"
    );
    assert_eq!(
        tests::list_test_active_views(&state).await.unwrap().len(),
        before
    );
    assert!(meta
        .read_view_bootstrap("default", "legacy_dag", "legacy_dag")
        .await
        .unwrap()
        .is_none());
    assert!(meta
        .read_standing_runtime_checkpoint("default", "legacy_dag", "legacy_dag")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn phase3_analytic_window_native_dag_respects_public_1_0_gate() {
    let catalog = default_scores_relation_catalog().unwrap();
    let sql = "SELECT user_id, score, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY score DESC) AS rn, SUM(score) OVER (PARTITION BY user_id ORDER BY score ASC) AS run_sum FROM scores";
    let planned =
        velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view(
            sql,
            std::slice::from_ref(&catalog),
            "win_view",
            Default::default(),
        )
        .await
        .unwrap()
        .expect("analytic window plan must lower to NativeDag");
    assert!(matches!(
        &planned.execution,
        VelorixLogicalViewExecutionV1::NativeDag { plan, .. }
            if plan.nodes.iter().any(|n| matches!(
                n.kind,
                velorix_core::view_plan::generic_dag::GenericDagNodeKindV1::AnalyticWindow { .. }
            ))
    ));

    // Default public 1.0 policy MUST reject AnalyticWindow in NativeDag.
    let mut state = tests::test_api_state_with_store(
        Arc::new(object_store::memory::InMemory::new()),
        "analytic-gate-off",
        false,
    )
    .await;
    state.public_view_feature_policy = PublicViewFeaturePolicyV1::default();
    assert_eq!(
        state.public_view_feature_policy.analytic_windows,
        FeatureAdmissionModeV1::Experimental
    );
    let err = validate_public_runtime_plan_admission(&state, &planned).unwrap_err();
    assert!(
        err.message
            .contains("analytic window execution is experimental"),
        "{}",
        err.message
    );

    // Enabling experimental policy MUST admit the exact same NativeDag plan.
    state.public_view_feature_policy.analytic_windows = FeatureAdmissionModeV1::Enabled;
    state.experimental_advanced_view_features = true;
    validate_public_runtime_plan_admission(&state, &planned).unwrap();
}

#[tokio::test]
async fn phase3_native_dag_view_on_view_demand_and_recovery() {
    use tower::ServiceExt;
    async fn post(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let val = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}));
        (status, val)
    }
    async fn query(router: &Router, view_id: &str) -> (StatusCode, Value) {
        for _ in 0..8 {
            let response = post(
                router,
                &format!("/v1/views/{view_id}/query"),
                json!({"response_format":"json"}),
            )
            .await;
            if response.0 == StatusCode::ACCEPTED {
                continue;
            }
            return response;
        }
        panic!("view-on-view demand for {view_id} did not complete");
    }

    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let meta: Arc<dyn velorix_control::meta_admin::MetaStore> =
        Arc::new(tests::DurableCapabilityMetaStore::new(
            velorix_control::meta_admin::InMemoryMetaStore::default(),
        ));
    let state = tests::test_authoritative_api_state_with_store(
        store.clone(),
        "native-dag-vov",
        meta.clone(),
    )
    .await;
    let router = app(state.clone());
    let catalog = default_scores_relation_catalog().unwrap();
    let version = catalog.relation_schema.relation_version.clone();
    let registered = post(
        &router,
        "/v1/relations",
        public_relation_registration(&catalog),
    )
    .await;
    assert_eq!(registered.0, StatusCode::CREATED, "{registered:?}");

    let ingest1 = post(
        &router,
        "/v1/ingest",
        json!({
            "relation_id": "scores",
            "relation_version": version,
            "stream_id": "s1",
            "partition_id": 0,
            "start_offset_inclusive": 0,
            "rows": [
                {"user_id": "a", "score": 10},
                {"user_id": "a", "score": 10},
                {"user_id": "b", "score": 5}
            ]
        }),
    )
    .await;
    assert_eq!(ingest1.0, StatusCode::CREATED, "{ingest1:?}");

    // V1: NativeDag (UNION ALL)
    let v1 = post(
        &router,
        "/v1/views",
        json!({
            "view_id": "v1_dag",
            "input_relation_id": "scores",
            "input_relation_version": version,
            "sql": "SELECT user_id, score FROM scores UNION ALL SELECT user_id, score FROM scores",
            "response_formats": ["json"]
        }),
    )
    .await;
    assert_eq!(v1.0, StatusCode::CREATED, "{v1:?}");

    // V2: NativeDag reading V1's published output (multi-DISTINCT / aggregate)
    let v2 = post(
        &router,
        "/v1/views",
        json!({
            "view_id": "v2_dag",
            "input_relation_id": "v1_dag",
            "input_relation_version": "v1",
            "sql": "SELECT user_id, COUNT(DISTINCT score) AS ds, SUM(score) AS total FROM v1_dag GROUP BY user_id",
            "response_formats": ["json"]
        }),
    )
    .await;
    assert_eq!(v2.0, StatusCode::CREATED, "{v2:?}");

    let (st, body) = query(&router, "v2_dag").await;
    assert_eq!(st, StatusCode::OK, "{body:?}");
    let mut rows = body["rows"].as_array().unwrap().clone();
    rows.sort_by_key(Value::to_string);
    let mut expected = vec![
        json!({"user_id": "a", "ds": 1, "total": 40}),
        json!({"user_id": "b", "ds": 1, "total": 10}),
    ];
    expected.sort_by_key(Value::to_string);
    assert_eq!(rows, expected);

    // Incremental update propagates V1 -> V2
    let ingest2 = post(
        &router,
        "/v1/ingest",
        json!({
            "relation_id": "scores",
            "relation_version": version,
            "stream_id": "s1",
            "partition_id": 0,
            "start_offset_inclusive": 3,
            "rows": [
                {"user_id": "a", "score": 20}
            ]
        }),
    )
    .await;
    assert_eq!(ingest2.0, StatusCode::CREATED, "{ingest2:?}");

    let (st2, body2) = query(&router, "v2_dag").await;
    assert_eq!(st2, StatusCode::OK, "{body2:?}");
    let mut rows2 = body2["rows"].as_array().unwrap().clone();
    rows2.sort_by_key(Value::to_string);
    let mut expected2 = vec![
        json!({"user_id": "a", "ds": 2, "total": 80}),
        json!({"user_id": "b", "ds": 1, "total": 10}),
    ];
    expected2.sort_by_key(Value::to_string);
    assert_eq!(rows2, expected2);

    // Fresh process restart recovers V2 from durable checkpoint
    drop(router);
    drop(state);
    let fresh = tests::test_authoritative_api_state_with_store(store, "native-dag-vov", meta).await;
    let (st3, body3) = query(&app(fresh), "v2_dag").await;
    assert_eq!(st3, StatusCode::OK, "{body3:?}");
    let mut rows3 = body3["rows"].as_array().unwrap().clone();
    rows3.sort_by_key(Value::to_string);
    assert_eq!(rows3, expected2);
}

#[tokio::test]
async fn phase3_event_time_native_dag_respects_public_1_0_gate() {
    let mut catalog = default_scores_relation_catalog().unwrap();
    catalog.relation_schema.columns[2].ordinal = 3;
    catalog.relation_schema.columns.insert(
        2,
        RelationColumnV1 {
            column_id: "event_time".into(),
            name: "event_time".into(),
            logical_type: VelorixLogicalTypeV1::Int64,
            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
            nullable: false,
            ordinal: 2,
            semantic_role: RelationSemanticRoleV1::EventTime,
        },
    );
    catalog.relation_schema.event_time_column_id = Some("event_time".into());
    let fp = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
    catalog.schema_fingerprint = fp.clone();
    catalog.incremental_relation.schema_fingerprint = fp;

    let sql = "SELECT user_id, window_start, window_end, COUNT(DISTINCT score) AS ds FROM TUMBLE(scores, event_time, INTERVAL '60 seconds') GROUP BY user_id, window_start, window_end";
    let planned =
        velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view(
            sql,
            std::slice::from_ref(&catalog),
            "et_dag_view",
            Default::default(),
        )
        .await
        .unwrap()
        .expect("event-time NativeDag plan must lower");
    assert!(matches!(
        &planned.execution,
        VelorixLogicalViewExecutionV1::NativeDag { plan, .. }
            if plan.nodes.iter().any(|n| matches!(
                n.kind,
                velorix_core::view_plan::generic_dag::GenericDagNodeKindV1::EventTimeWindowAssign { .. }
            )) && plan.nodes.iter().any(|n| matches!(
                n.kind,
                velorix_core::view_plan::generic_dag::GenericDagNodeKindV1::WatermarkGate { .. }
            ))
    ));

    let mut state = tests::test_api_state_with_store(
        Arc::new(object_store::memory::InMemory::new()),
        "et-gate-off",
        false,
    )
    .await;
    state.public_view_feature_policy = PublicViewFeaturePolicyV1 {
        event_time_windows: FeatureAdmissionModeV1::Experimental,
        analytic_windows: FeatureAdmissionModeV1::Experimental,
    };
    let err = validate_public_runtime_plan_admission(&state, &planned).unwrap_err();
    assert!(
        err.message
            .contains("event-time window execution is experimental"),
        "{}",
        err.message
    );

    // Public 1.0 default enables event_time_windows and admits the plan.
    state.public_view_feature_policy = PublicViewFeaturePolicyV1::default();
    assert_eq!(
        state.public_view_feature_policy.event_time_windows,
        FeatureAdmissionModeV1::Enabled
    );
    validate_public_runtime_plan_admission(&state, &planned).unwrap();
}

#[tokio::test]
async fn phase3_multistage_event_time_watermark_propagation_and_recovery() {
    use tower::ServiceExt;
    async fn post(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let val = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}));
        (status, val)
    }
    async fn query(router: &Router, view_id: &str) -> (StatusCode, Value) {
        for _ in 0..8 {
            let response = post(
                router,
                &format!("/v1/views/{view_id}/query"),
                json!({"response_format":"json"}),
            )
            .await;
            if response.0 == StatusCode::ACCEPTED {
                continue;
            }
            return response;
        }
        panic!("view-on-view event-time demand for {view_id} did not complete");
    }

    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let meta: Arc<dyn velorix_control::meta_admin::MetaStore> =
        Arc::new(tests::DurableCapabilityMetaStore::new(
            velorix_control::meta_admin::InMemoryMetaStore::default(),
        ));
    let state = tests::test_authoritative_api_state_with_store(
        store.clone(),
        "native-dag-multistage-wm",
        meta.clone(),
    )
    .await;
    let router = app(state.clone());

    let mut catalog = default_scores_relation_catalog().unwrap();
    catalog.relation_schema.columns[2].ordinal = 3;
    catalog.relation_schema.columns.insert(
        2,
        RelationColumnV1 {
            column_id: "event_time".into(),
            name: "event_time".into(),
            logical_type: VelorixLogicalTypeV1::Int64,
            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
            nullable: false,
            ordinal: 2,
            semantic_role: RelationSemanticRoleV1::EventTime,
        },
    );
    catalog.relation_schema.event_time_column_id = Some("event_time".into());
    let fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
    catalog.schema_fingerprint = fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = fingerprint;
    let version = catalog.relation_schema.relation_version.clone();

    let registered = post(
        &router,
        "/v1/relations",
        public_relation_registration(&catalog),
    )
    .await;
    assert_eq!(registered.0, StatusCode::CREATED, "{registered:?}");

    // Stage 1: NativeDag TUMBLE (COUNT(DISTINCT) forces NativeDag lowering with WatermarkGate)
    let stage1 = post(
        &router,
        "/v1/views",
        json!({
            "view_id": "stage1_tumble",
            "input_relation_id": "scores",
            "input_relation_version": version,
            "sql": "SELECT user_id, window_start, window_end, COUNT(DISTINCT score) AS ds, SUM(score) AS total FROM TUMBLE(scores, event_time, INTERVAL '10 seconds') GROUP BY user_id, window_start, window_end",
            "response_formats": ["json"]
        }),
    )
    .await;
    assert_eq!(stage1.0, StatusCode::CREATED, "{stage1:?}");

    // Stage 2: NativeDag TUMBLE consuming stage1_tumble's window_end
    let stage2 = post(
        &router,
        "/v1/views",
        json!({
            "view_id": "stage2_tumble",
            "input_relation_id": "stage1_tumble",
            "input_relation_version": "v1",
            "sql": "SELECT user_id, window_start, window_end, SUM(total) AS grand_total, COUNT(DISTINCT ds) AS distinct_stages FROM TUMBLE(stage1_tumble, window_end, INTERVAL '20 seconds') GROUP BY user_id, window_start, window_end",
            "response_formats": ["json"]
        }),
    )
    .await;
    assert_eq!(stage2.0, StatusCode::CREATED, "{stage2:?}");

    // Ingest batch 1: t = 5s, watermark = 15s (releases [0, 10s) from stage1, holds [0, 20s) in stage2)
    let ingest1 = post(
        &router,
        "/v1/ingest",
        json!({
            "relation_id": "scores",
            "relation_version": version,
            "stream_id": "et-s1",
            "partition_id": 0,
            "start_offset_inclusive": 0,
            "event_time_watermark": {
                "event_time_column_id": "event_time",
                "max_observed_event_time_ns": 15_000_000_000i64,
                "watermark_ns": 15_000_000_000i64
            },
            "rows": [
                {"user_id": "a", "score": 10, "event_time": 5_000_000_000i64},
                {"user_id": "a", "score": 20, "event_time": 5_000_000_000i64}
            ]
        }),
    )
    .await;
    assert_eq!(ingest1.0, StatusCode::CREATED, "{ingest1:?}");

    let (st1, body1) = query(&router, "stage1_tumble").await;
    assert_eq!(st1, StatusCode::OK, "{body1:?}");
    assert_eq!(
        body1["rows"].as_array().unwrap(),
        &vec![json!({
            "user_id": "a",
            "window_start": 0i64,
            "window_end": 10_000_000_000i64,
            "ds": 2,
            "total": 30
        })]
    );

    // Verify stage1 checkpoint header commits output_event_time_watermarks and matches delta commit digest
    let s1_active = tests::read_test_active_view(&state, "stage1_tumble")
        .await
        .unwrap();
    let s1_identity = active_standing_runtime_identity(&s1_active).unwrap();
    let s1_binding = published_relation_binding_for_active_view(&s1_active)
        .unwrap()
        .expect("stage1 published binding");
    let s1_header = checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
        &state,
        s1_identity,
        "stage1_tumble",
    )
    .await
    .unwrap()
    .expect("stage1 checkpoint header");
    assert_eq!(s1_header.output_event_time_watermarks.len(), 1);
    let s1_wm = &s1_header.output_event_time_watermarks[0];
    assert_eq!(s1_wm.event_time_column_id, "window_end");
    // view_admission defaults single-input TUMBLE without TopK to
    // CorrectWithinHorizon { horizon_ns: window_size_ns = 10s }.
    // Thus output watermark = 15s - 10s = 5s (sound holdback before release).
    assert!(matches!(
        s1_active.runtime.as_ref().and_then(|r| r.logical_plan.as_ref()).map(|p| &p.execution),
        Some(VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan })
            if plan.late_row_policy == Some(LateRowPolicy::CorrectWithinHorizon { horizon_ns: 10_000_000_000 })
    ));
    assert_eq!(s1_wm.watermark_ns, 5_000_000_000i64);
    assert!(s1_wm.max_observed_event_time_ns >= s1_wm.watermark_ns);
    let expected_digest =
        checkpoint_publication::producer_cursor_digest_from_header(&s1_header, &s1_binding)
            .unwrap();
    let commit_ref = s1_header
        .checkpoint
        .output_manifest_refs
        .iter()
        .find_map(|r| r.strip_prefix(STANDING_RUNTIME_OUTPUT_COMMIT_REF_PREFIX))
        .expect("stage1 commit ref");
    let delta_bytes = state
        .store
        .get(&ObjectPath::from(commit_ref))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let delta_record =
        output_delta_record::decode(&delta_bytes, state.max_standing_runtime_state_payload_bytes)
            .unwrap();
    assert_eq!(
        delta_record
            .producer_commit
            .as_ref()
            .unwrap()
            .producer_commit_digest,
        expected_digest
    );
    assert_eq!(
        delta_record.output_event_time_watermarks,
        s1_header.output_event_time_watermarks
    );

    // Query stage2: [0, 20s) must still be held because stage1 watermark is 15s < 20s
    let (st2_held, body2_held) = query(&router, "stage2_tumble").await;
    assert_eq!(st2_held, StatusCode::OK, "{body2_held:?}");
    assert!(
        body2_held["rows"].as_array().unwrap().is_empty(),
        "expected stage2 window [0, 20s) to remain held at watermark 15s, got {body2_held:?}"
    );

    // Ingest batch 2: t = 25s, watermark = 30s (advances stage1 -> stage2 and releases [0, 20s))
    let ingest2 = post(
        &router,
        "/v1/ingest",
        json!({
            "relation_id": "scores",
            "relation_version": version,
            "stream_id": "et-s1",
            "partition_id": 0,
            "start_offset_inclusive": 2,
            "event_time_watermark": {
                "event_time_column_id": "event_time",
                "max_observed_event_time_ns": 30_000_000_000i64,
                "watermark_ns": 30_000_000_000i64
            },
            "rows": [
                {"user_id": "a", "score": 5, "event_time": 25_000_000_000i64}
            ]
        }),
    )
    .await;
    assert_eq!(ingest2.0, StatusCode::CREATED, "{ingest2:?}");

    let (st2_rel, body2_rel) = query(&router, "stage2_tumble").await;
    assert_eq!(st2_rel, StatusCode::OK, "{body2_rel:?}");
    let expected_stage2 = vec![json!({
        "user_id": "a",
        "window_start": 0i64,
        "window_end": 20_000_000_000i64,
        "grand_total": 30,
        "distinct_stages": 1
    })];
    assert_eq!(body2_rel["rows"].as_array().unwrap(), &expected_stage2);

    // Restart recovery preserves stage1 & stage2 outputs and committed output watermarks
    drop(router);
    drop(state);
    let fresh =
        tests::test_authoritative_api_state_with_store(store, "native-dag-multistage-wm", meta)
            .await;
    let fresh_router = app(fresh.clone());
    let (st1_rec, body1_rec) = query(&fresh_router, "stage1_tumble").await;
    assert_eq!(st1_rec, StatusCode::OK, "{body1_rec:?}");
    let mut s1_rows = body1_rec["rows"].as_array().unwrap().clone();
    s1_rows.sort_by_key(|r| r["window_start"].as_i64().unwrap());
    assert_eq!(
        s1_rows,
        vec![
            json!({
                "user_id": "a",
                "window_start": 0i64,
                "window_end": 10_000_000_000i64,
                "ds": 2,
                "total": 30
            }),
            json!({
                "user_id": "a",
                "window_start": 20_000_000_000i64,
                "window_end": 30_000_000_000i64,
                "ds": 1,
                "total": 5
            })
        ]
    );
    let (st2_rec, body2_rec) = query(&fresh_router, "stage2_tumble").await;
    assert_eq!(st2_rec, StatusCode::OK, "{body2_rec:?}");
    assert_eq!(body2_rec["rows"].as_array().unwrap(), &expected_stage2);

    let s1_header_after = checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
        &fresh,
        s1_identity,
        "stage1_tumble",
    )
    .await
    .unwrap()
    .expect("stage1 checkpoint header after restart");
    assert_eq!(s1_header_after.output_event_time_watermarks.len(), 1);
    // With 10s correction_horizon_ns holdback, 30s input watermark yields 20s output watermark.
    assert_eq!(
        s1_header_after.output_event_time_watermarks[0].watermark_ns,
        20_000_000_000i64
    );
}

#[tokio::test]
async fn native_dag_tumble_expression_view_supports_correction_horizon_and_rejects_invalid_shapes()
{
    use tower::ServiceExt;
    async fn post(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let val = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}));
        (status, val)
    }
    async fn query(router: &Router, view_id: &str) -> (StatusCode, Value) {
        for _ in 0..8 {
            let response = post(
                router,
                &format!("/v1/views/{view_id}/query"),
                json!({"response_format":"json"}),
            )
            .await;
            if response.0 == StatusCode::ACCEPTED {
                continue;
            }
            return response;
        }
        panic!("view query for {view_id} did not complete");
    }

    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let meta: Arc<dyn velorix_control::meta_admin::MetaStore> =
        Arc::new(tests::DurableCapabilityMetaStore::new(
            velorix_control::meta_admin::InMemoryMetaStore::default(),
        ));
    let state =
        tests::test_authoritative_api_state_with_store(store, "native-dag-expr-corr", meta).await;
    let router = app(state.clone());

    let create_rel = post(
        &router,
        "/v1/relations",
        json!({
            "catalog": {
                "relation_schema": {
                    "relation_id": "panel_metrics",
                    "relation_name": "panel_metrics",
                    "relation_version": "v1",
                    "columns": [
                        {"column_id": "panel_position", "name": "panel_position", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 0},
                        {"column_id": "timestamp_ns", "name": "timestamp_ns", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 1},
                        {"column_id": "v_out", "name": "v_out", "logical_type": {"kind": "float64"}, "physical_arrow_type": {"kind": "float64"}, "nullable": false, "ordinal": 2},
                        {"column_id": "i_out", "name": "i_out", "logical_type": {"kind": "float64"}, "physical_arrow_type": {"kind": "float64"}, "nullable": false, "ordinal": 3}
                    ],
                    "primary_key_column_ids": [],
                    "allowed_operations": ["insert"],
                    "event_time_column_id": "timestamp_ns"
                },
                "adapter_id": "incremental-adapter-generic-v1"
            }
        }),
    )
    .await;
    assert_eq!(create_rel.0, StatusCode::CREATED, "{create_rel:?}");

    let corr_sql = "SELECT panel_position, window_start, window_end, SUM(v_out * i_out) AS sum_p, COUNT(*) AS cnt FROM TUMBLE(panel_metrics, timestamp_ns, INTERVAL '300 seconds') GROUP BY panel_position, window_start, window_end";
    let req = json!({
        "view_id": "v_panel_expr_corr",
        "input_relation_id": "panel_metrics",
        "input_relation_version": "v1",
        "sql": corr_sql,
        "correction_horizon_ns": 600_000_000_000i64,
        "response_formats": ["json"]
    });
    let created = post(&router, "/v1/views", req.clone()).await;
    assert_eq!(created.0, StatusCode::CREATED, "{created:?}");

    // Duplicate registration with same correction_horizon_ns returns 200 OK.
    let dup = post(&router, "/v1/views", req.clone()).await;
    assert_eq!(dup.0, StatusCode::OK, "{dup:?}");

    // Conflicting correction_horizon_ns returns 409 Conflict.
    let mut conflict_req = req;
    conflict_req["correction_horizon_ns"] = json!(601_000_000_000i64);
    let conflict = post(&router, "/v1/views", conflict_req).await;
    assert_eq!(conflict.0, StatusCode::CONFLICT, "{conflict:?}");

    // Non-windowed arithmetic aggregate with correction_horizon_ns must fail closed with 400.
    let invalid = post(
        &router,
        "/v1/views",
        json!({
            "view_id": "v_panel_expr_non_window",
            "input_relation_id": "panel_metrics",
            "input_relation_version": "v1",
            "sql": "SELECT panel_position, SUM(v_out * i_out) AS sum_p FROM panel_metrics GROUP BY panel_position",
            "correction_horizon_ns": 600_000_000_000i64,
            "response_formats": ["json"]
        }),
    )
    .await;
    assert_eq!(invalid.0, StatusCode::BAD_REQUEST, "{invalid:?}");
    assert!(
        invalid.1["error"]
            .as_str()
            .unwrap()
            .contains("correction_horizon_ns"),
        "{invalid:?}"
    );

    // Ingest initial row in [0, 300s) and advance watermark to 700s -> emitted, output wm = 100s.
    let ing1 = post(
        &router,
        "/v1/relations/panel_metrics/ingest",
        json!({
            "relation_id": "panel_metrics",
            "relation_version": "v1",
            "stream_id": "pm-s1",
            "partition_id": 0,
            "start_offset_inclusive": 0,
            "event_time_watermark": {
                "event_time_column_id": "timestamp_ns",
                "max_observed_event_time_ns": 700_000_000_000i64,
                "watermark_ns": 700_000_000_000i64
            },
            "rows": [
                {"panel_position": "A1-01", "timestamp_ns": 60_000_000_000i64, "v_out": 20.0, "i_out": 2.5}
            ]
        }),
    )
    .await;
    assert_eq!(ing1.0, StatusCode::CREATED, "{ing1:?}");

    let (st1, body1) = query(&router, "v_panel_expr_corr").await;
    assert_eq!(st1, StatusCode::OK, "{body1:?}");
    assert_eq!(
        body1["rows"].as_array().unwrap(),
        &vec![json!({
            "panel_position": "A1-01",
            "window_start": 0i64,
            "window_end": 300_000_000_000i64,
            "sum_p": 50.0,
            "cnt": 1
        })]
    );

    // Late row within horizon updates [0, 300s) accurately.
    let ing2 = post(
        &router,
        "/v1/relations/panel_metrics/ingest",
        json!({
            "relation_id": "panel_metrics",
            "relation_version": "v1",
            "stream_id": "pm-s1",
            "partition_id": 0,
            "start_offset_inclusive": 1,
            "event_time_watermark": {
                "event_time_column_id": "timestamp_ns",
                "max_observed_event_time_ns": 700_000_000_000i64,
                "watermark_ns": 700_000_000_000i64
            },
            "rows": [
                {"panel_position": "A1-01", "timestamp_ns": 120_000_000_000i64, "v_out": 10.0, "i_out": 3.0}
            ]
        }),
    )
    .await;
    assert_eq!(ing2.0, StatusCode::CREATED, "{ing2:?}");

    let (st2, body2) = query(&router, "v_panel_expr_corr").await;
    assert_eq!(st2, StatusCode::OK, "{body2:?}");
    assert_eq!(
        body2["rows"].as_array().unwrap(),
        &vec![json!({
            "panel_position": "A1-01",
            "window_start": 0i64,
            "window_end": 300_000_000_000i64,
            "sum_p": 80.0,
            "cnt": 2
        })]
    );

    let active = tests::read_test_active_view(&state, "v_panel_expr_corr")
        .await
        .unwrap();
    let identity = active_standing_runtime_identity(&active).unwrap();
    let header = checkpoint_publication::read_latest_standing_runtime_checkpoint_header(
        &state,
        identity,
        "v_panel_expr_corr",
    )
    .await
    .unwrap()
    .expect("checkpoint header for v_panel_expr_corr");
    assert_eq!(header.output_event_time_watermarks.len(), 1);
    assert_eq!(
        header.output_event_time_watermarks[0].watermark_ns,
        100_000_000_000i64
    );
}

#[tokio::test]
async fn public_query_expansion_100x_views_admit_ingest_query_and_recover() {
    use tower::ServiceExt;
    async fn post(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let val = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}));
        (status, val)
    }
    async fn query(router: &Router, view_id: &str) -> (StatusCode, Value) {
        for _ in 0..8 {
            let response = post(
                router,
                &format!("/v1/views/{view_id}/query"),
                json!({"response_format":"json"}),
            )
            .await;
            if response.0 == StatusCode::ACCEPTED {
                continue;
            }
            return response;
        }
        panic!("view query for {view_id} did not complete");
    }

    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let meta: Arc<dyn velorix_control::meta_admin::MetaStore> =
        Arc::new(tests::DurableCapabilityMetaStore::new(
            velorix_control::meta_admin::InMemoryMetaStore::default(),
        ));
    let mut state = tests::test_authoritative_api_state_with_store(
        Arc::clone(&store),
        "qx100-api",
        Arc::clone(&meta),
    )
    .await;
    state.public_view_feature_policy = PublicViewFeaturePolicyV1 {
        event_time_windows: FeatureAdmissionModeV1::Enabled,
        analytic_windows: FeatureAdmissionModeV1::Enabled,
    };
    let router = app(state.clone());

    let r1 = post(
        &router,
        "/v1/relations",
        json!({
            "catalog": {
                "relation_schema": {
                    "relation_id": "qx_ev",
                    "relation_name": "qx_ev",
                    "relation_version": "v1",
                    "columns": [
                        {"column_id": "k", "name": "k", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 0},
                        {"column_id": "ts", "name": "ts", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 1},
                        {"column_id": "v", "name": "v", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": true, "ordinal": 2},
                        {"column_id": "flag", "name": "flag", "logical_type": {"kind": "bool"}, "physical_arrow_type": {"kind": "boolean"}, "nullable": false, "ordinal": 3},
                        {"column_id": "tag", "name": "tag", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 4}
                    ],
                    "primary_key_column_ids": [],
                    "allowed_operations": ["insert"],
                    "event_time_column_id": "ts"
                },
                "adapter_id": "incremental-adapter-generic-v1"
            }
        }),
    )
    .await;
    assert_eq!(r1.0, StatusCode::CREATED, "{r1:?}");
    assert_eq!(
        post(
            &router,
            "/v1/relations",
            json!({
                "catalog": {
                    "relation_schema": {
                        "relation_id": "qx_sp",
                        "relation_name": "qx_sp",
                        "relation_version": "v1",
                        "columns": [
                            {"column_id": "k", "name": "k", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 0},
                            {"column_id": "start_ts", "name": "start_ts", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 1},
                            {"column_id": "end_ts", "name": "end_ts", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 2},
                            {"column_id": "lbl", "name": "lbl", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 3}
                        ],
                        "primary_key_column_ids": [],
                        "allowed_operations": ["insert"]
                    },
                    "adapter_id": "incremental-adapter-generic-v1"
                }
            }),
        )
        .await
        .0,
        StatusCode::CREATED
    );

    let views = [
        (
            "v_qx_stats",
            json!([{"relation_id":"qx_ev","relation_version":"v1"}]),
            "SELECT k, BOOL_AND(flag) AS all_ok, STDDEV_POP(v) AS sd, STRING_AGG(tag, ',') AS tags FROM qx_ev GROUP BY k",
        ),
        (
            "v_qx_cumulate",
            json!([{"relation_id":"qx_ev","relation_version":"v1"}]),
            "SELECT k, window_start, window_end, COUNT(*) AS cnt FROM CUMULATE(qx_ev, ts, INTERVAL '300 seconds', INTERVAL '600 seconds') GROUP BY k, window_start, window_end",
        ),
        (
            "v_qx_nonequi",
            json!([
                {"relation_id":"qx_ev","relation_version":"v1"},
                {"relation_id":"qx_sp","relation_version":"v1"}
            ]),
            "SELECT e.k, e.ts, s.lbl FROM qx_ev e LEFT JOIN qx_sp s ON e.k = s.k AND e.ts >= s.start_ts AND e.ts < s.end_ts",
        ),
        (
            "v_qx_values_join",
            json!([{"relation_id":"qx_ev","relation_version":"v1"}]),
            "SELECT e.k, e.v, l.mult FROM qx_ev e INNER JOIN (VALUES ('a', 2), ('b', 3)) AS l(k, mult) ON e.k = l.k",
        ),
        (
            "v_qx_distinct_on",
            json!([{"relation_id":"qx_ev","relation_version":"v1"}]),
            "SELECT DISTINCT ON (k) k, ts, v FROM qx_ev ORDER BY k, ts DESC",
        ),
    ];
    for (view_id, rels, sql) in views {
        let res = post(
            &router,
            "/v1/views",
            json!({
                "view_id": view_id,
                "input_relation_refs": rels,
                "sql": sql,
                "response_formats": ["json"]
            }),
        )
        .await;
        assert_eq!(res.0, StatusCode::CREATED, "{view_id}: {res:?}");
    }

    let s = 1_000_000_000_i64;
    assert_eq!(
        post(
            &router,
            "/v1/relations/qx_ev/ingest",
            json!({
                "relation_id": "qx_ev",
                "relation_version": "v1",
                "stream_id": "s1",
                "partition_id": 0,
                "start_offset_inclusive": 0,
                "event_time_watermark": {
                    "event_time_column_id": "ts",
                    "max_observed_event_time_ns": 1_000 * s,
                    "watermark_ns": 1_000 * s
                },
                "rows": [
                    {"k": "a", "ts": 60 * s, "v": 10, "flag": true, "tag": "t1"},
                    {"k": "a", "ts": 400 * s, "v": 20, "flag": false, "tag": "t2"},
                    {"k": "b", "ts": 100 * s, "v": 30, "flag": true, "tag": "t3"}
                ]
            }),
        )
        .await
        .0,
        StatusCode::CREATED
    );
    assert_eq!(
        post(
            &router,
            "/v1/relations/qx_sp/ingest",
            json!({
                "relation_id": "qx_sp",
                "relation_version": "v1",
                "stream_id": "s2",
                "partition_id": 0,
                "start_offset_inclusive": 0,
                "rows": [
                    {"k": "a", "start_ts": 0, "end_ts": 200 * s, "lbl": "early"}
                ]
            }),
        )
        .await
        .0,
        StatusCode::CREATED
    );

    // Query fresh ApiState over same Meta + ObjectStore to prove checkpoint recovery.
    let mut recovered_state =
        tests::test_authoritative_api_state_with_store(store, "qx100-api-rec", meta).await;
    recovered_state.public_view_feature_policy = PublicViewFeaturePolicyV1 {
        event_time_windows: FeatureAdmissionModeV1::Enabled,
        analytic_windows: FeatureAdmissionModeV1::Enabled,
    };
    let rec_router = app(recovered_state);

    let (st_stats, body_stats) = query(&rec_router, "v_qx_stats").await;
    assert_eq!(st_stats, StatusCode::OK, "{body_stats:?}");
    let stats_rows = body_stats["rows"].as_array().unwrap();
    assert_eq!(stats_rows.len(), 2, "{stats_rows:?}");

    let (st_cum, body_cum) = query(&rec_router, "v_qx_cumulate").await;
    assert_eq!(st_cum, StatusCode::OK, "{body_cum:?}");
    let cum_rows = body_cum["rows"].as_array().unwrap();
    assert_eq!(
        cum_rows,
        &[
            json!({"k": "a", "window_start": 0, "window_end": 300 * s, "cnt": 1}),
            json!({"k": "a", "window_start": 0, "window_end": 600 * s, "cnt": 2}),
            json!({"k": "b", "window_start": 0, "window_end": 300 * s, "cnt": 1}),
            json!({"k": "b", "window_start": 0, "window_end": 600 * s, "cnt": 1}),
        ],
        "{body_cum:?}"
    );

    let (st_ne, body_ne) = query(&rec_router, "v_qx_nonequi").await;
    assert_eq!(st_ne, StatusCode::OK, "{body_ne:?}");
    assert_eq!(body_ne["rows"].as_array().unwrap().len(), 3, "{body_ne:?}");

    let (st_val, body_val) = query(&rec_router, "v_qx_values_join").await;
    assert_eq!(st_val, StatusCode::OK, "{body_val:?}");
    assert_eq!(
        body_val["rows"].as_array().unwrap().len(),
        3,
        "{body_val:?}"
    );

    let (st_don, body_don) = query(&rec_router, "v_qx_distinct_on").await;
    assert_eq!(st_don, StatusCode::OK, "{body_don:?}");
    assert_eq!(
        body_don["rows"].as_array().unwrap().len(),
        2,
        "{body_don:?}"
    );
}
