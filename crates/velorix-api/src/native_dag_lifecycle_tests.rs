use super::*;

#[derive(Clone, Copy, Debug, serde::Deserialize, PartialEq)]
enum CountCell {
    Signed(i64),
}

#[derive(Debug, serde::Deserialize, PartialEq)]
struct CountRow {
    cells: Vec<CountCell>,
    count: i64,
}

async fn demand_rows(router: &Router, view: &str, phase: &str) -> Value {
    let path = format!("/v1/views/{view}/query");
    let mut last_pending = None;
    for _ in 0..64 {
        let response = call_json(router, Method::POST, &path, json!({})).await;
        if response.0 == StatusCode::OK {
            return response.1["rows"].clone();
        }
        assert_eq!(response.0, StatusCode::ACCEPTED, "{response:?}");
        assert_eq!(
            response.1["materialization"]["complete"], false,
            "{response:?}"
        );
        last_pending = Some(response);
    }
    panic!("demand did not complete for {view} at {phase}; last response: {last_pending:?}");
}

#[tokio::test]
async fn native_dag_four_sources_late_event_retry_and_same_store_recovery() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta = Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let owner = "native-dag-lifecycle-owner";
    let state = test_authoritative_api_state_with_store(store.clone(), owner, meta.clone()).await;
    let router = app(state.clone());
    let mut refs = Vec::new();
    let mut expected_inputs = Vec::new();
    for name in ["events_a", "events_b", "events_c", "events_d"] {
        let columns = [
            ("value", RelationSemanticRoleV1::Value),
            ("event_time", RelationSemanticRoleV1::EventTime),
            ("weight", RelationSemanticRoleV1::Weight),
        ]
        .into_iter()
        .enumerate()
        .map(|(ordinal, (name, role))| RelationColumnV1 {
            column_id: name.into(),
            name: name.into(),
            logical_type: VelorixLogicalTypeV1::Int64,
            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
            nullable: false,
            ordinal: ordinal as u32,
            semantic_role: role,
        })
        .collect();
        let schema = VelorixRelationSchemaV1 {
            relation_id: name.into(),
            relation_name: name.into(),
            relation_version: "v1".into(),
            columns,
            primary_key_column_ids: vec![],
            weight_column_id: "weight".into(),
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: Some("event_time".into()),
        };
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            schema,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        let expected_catalog = public_catalog_fixture(&catalog).into_internal().unwrap();
        let response = call_json(
            &router,
            Method::POST,
            "/v1/relations",
            json!({"catalog":public_catalog_fixture(&catalog)}),
        )
        .await;
        assert_eq!(response.0, StatusCode::CREATED, "{response:?}");
        let actual = read_relation_catalog(&state, name, "v1").await.unwrap();
        assert_eq!(
            actual.schema_fingerprint,
            expected_catalog.schema_fingerprint
        );
        assert_eq!(
            actual.relation_schema.event_time_column_id.as_deref(),
            Some("event_time")
        );
        expected_inputs.push(catalog_input_relation_schema(&actual).unwrap());
        refs.push(json!({"relation_id":name,"relation_version":"v1"}));
    }
    let first = json!({"relation_version":"v1", "stream_id":"events_a_stream", "partition_id":0,
        "start_offset_inclusive":0, "event_time_watermark":{"event_time_column_id":"event_time","max_observed_event_time_ns":100,"watermark_ns":100},
        "rows":[{"value":10,"event_time":100}]});
    let ingest = call_json(
        &router,
        Method::POST,
        "/v1/relations/events_a/ingest",
        first.clone(),
    )
    .await;
    assert_eq!(ingest.0, StatusCode::CREATED, "{ingest:?}");
    let sql = "SELECT COUNT(*) AS n FROM (SELECT value FROM events_a UNION ALL SELECT value FROM events_b UNION ALL SELECT value FROM events_c UNION ALL SELECT value FROM events_d)";
    let created = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id":"events_count", "input_relation_refs":refs, "sql":sql,
            "response_formats":["arrow","json"]
        }),
    )
    .await;
    assert_eq!(created.0, StatusCode::CREATED, "{created:?}");
    let active = read_test_active_view(&state, "events_count").await.unwrap();
    assert_eq!(active.spec.sql, sql);
    assert_eq!(active.spec.input_relations.len(), 4);
    assert_eq!(active.spec.input_relations, expected_inputs);
    let identity = active_standing_runtime_identity(&active).unwrap().clone();
    assert!(
        meta.read_standing_runtime_checkpoint(
            &identity.tenant_id,
            &identity.program_id,
            "events_count"
        )
        .await
        .unwrap()
        .is_none(),
        "declaration must leave historical data uncomputed"
    );
    for (name, value) in [("events_b", 20), ("events_c", 30), ("events_d", 40)] {
        let ingest = call_json(&router, Method::POST, &format!("/v1/relations/{name}/ingest"), json!({
            "relation_version":"v1", "stream_id":format!("{name}_stream"), "partition_id":0,
            "start_offset_inclusive":0, "event_time_watermark":{"event_time_column_id":"event_time","max_observed_event_time_ns":100,"watermark_ns":100},
            "rows":[{"value":value,"event_time":100}]
        })).await;
        assert_eq!(ingest.0, StatusCode::CREATED, "{name}: {ingest:?}");
    }
    assert!(
        meta.read_standing_runtime_checkpoint(
            &identity.tenant_id,
            &identity.program_id,
            "events_count"
        )
        .await
        .unwrap()
        .is_none(),
        "source append must not eagerly compute"
    );
    assert_eq!(
        demand_rows(&router, "events_count", "initial four sources").await,
        json!([{"n":4}])
    );
    let before_late_record =
        read_latest_standing_runtime_checkpoint(&state, &identity, "events_count")
            .await
            .unwrap()
            .unwrap();
    assert!(
        before_late_record
            .checkpoint
            .input_event_time_frontiers
            .iter()
            .any(|frontier| {
                frontier.relation_id == "events_a"
                    && frontier.stream_id == "events_a_stream"
                    && frontier.event_time_column_id == "event_time"
                    && frontier.watermark_ns == 100
            }),
        "the 50ns event must be behind an already committed 100ns watermark"
    );
    let original_compute_owner = state.owner_id.clone();
    let predecessor = meta
        .read_standing_runtime_owner(&identity.tenant_id, &identity.program_id, "events_count")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(predecessor.owner_id, original_compute_owner);
    let old_token = standing_runtime_owner_token_from_claim(&predecessor);
    let old_claim = meta
        .renew_standing_runtime_owner(old_token.clone(), 5_000)
        .await
        .unwrap();
    assert_eq!(old_claim.owner_id, original_compute_owner);
    drop(router);
    drop(state);
    let restored =
        test_authoritative_api_state_with_store(store.clone(), owner, meta.clone()).await;
    let router = app(restored.clone());
    assert_eq!(
        demand_rows(&router, "events_count", "first fresh state").await,
        json!([{"n":4}])
    );
    let before = meta
        .read_standing_runtime_checkpoint(&identity.tenant_id, &identity.program_id, "events_count")
        .await
        .unwrap()
        .unwrap();
    let duplicate = call_json(
        &router,
        Method::POST,
        "/v1/relations/events_a/ingest",
        first,
    )
    .await;
    assert_eq!(duplicate.0, StatusCode::OK, "{duplicate:?}");
    assert_eq!(duplicate.1["outcome"], "duplicate");
    let after = meta
        .read_standing_runtime_checkpoint(&identity.tenant_id, &identity.program_id, "events_count")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before.checkpoint_key, after.checkpoint_key);
    assert_eq!(before.logical_epoch, after.logical_epoch);
    assert_eq!(
        demand_rows(&router, "events_count", "after first duplicate").await,
        json!([{"n":4}])
    );
    let late = json!({"relation_version":"v1", "stream_id":"events_a_stream", "partition_id":0,
        "start_offset_inclusive":1, "event_time_watermark":{"event_time_column_id":"event_time","max_observed_event_time_ns":100,"watermark_ns":100},
        "rows":[{"value":50,"event_time":50}]});
    let appended = call_json(
        &router,
        Method::POST,
        "/v1/relations/events_a/ingest",
        late.clone(),
    )
    .await;
    assert_eq!(appended.0, StatusCode::CREATED, "{appended:?}");
    // The in-memory Meta authority does not advertise cross-incarnation
    // root-CAS takeover. It must remain pending while the old lease is live.
    assert_ne!(old_claim.owner_id, restored.owner_id);
    assert_eq!(
        old_claim.owner_endpoint.as_deref(),
        Some(restored.owner_endpoint.as_str())
    );
    let caps = meta.read_meta_store_capabilities().await.unwrap();
    assert!(!owner_routing::supports_cold_standing_owner_reacquire(
        &caps.standing_runtime_fencing
    ));
    let before_expiry = meta
        .read_standing_runtime_checkpoint(&identity.tenant_id, &identity.program_id, "events_count")
        .await
        .unwrap()
        .unwrap();
    let pending = call_json(
        &router,
        Method::POST,
        "/v1/views/events_count/query",
        json!({}),
    )
    .await;
    assert_eq!(pending.0, StatusCode::ACCEPTED, "{pending:?}");
    assert_eq!(
        pending.1["materialization"]["status"],
        "owner_unavailable_pending"
    );
    let still_before_expiry = meta
        .read_standing_runtime_checkpoint(&identity.tenant_id, &identity.program_id, "events_count")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        before_expiry.checkpoint_key,
        still_before_expiry.checkpoint_key
    );
    assert_eq!(
        before_expiry.logical_epoch,
        still_before_expiry.logical_epoch
    );
    assert_eq!(
        meta.read_standing_runtime_owner(&identity.tenant_id, &identity.program_id, "events_count")
            .await
            .unwrap(),
        Some(old_claim.clone())
    );

    // Shorten the valid predecessor lease through its normal token-based
    // renewal API, then observe real expiry; this is not a production bound.
    tokio::time::timeout(Duration::from_secs(7), async {
        loop {
            if meta
                .read_standing_runtime_owner(
                    &identity.tenant_id,
                    &identity.program_id,
                    "events_count",
                )
                .await
                .unwrap()
                .is_none()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("short predecessor lease did not expire within the test bound");
    assert!(matches!(
        meta.renew_standing_runtime_owner(old_token.clone(), 30_000)
            .await,
        Err(MetaStoreError::StandingRuntimeOwnerMismatch)
    ));
    let expected = demand_rows(&router, "events_count", "after late append").await;
    assert_eq!(expected, json!([{"n":5}]));
    let new_claim = meta
        .read_standing_runtime_owner(&identity.tenant_id, &identity.program_id, "events_count")
        .await
        .unwrap()
        .expect("public demand must acquire the expired lease");
    assert_eq!(new_claim.owner_id, restored.owner_id);
    assert_eq!(new_claim.owner_epoch, old_claim.owner_epoch + 1);
    assert!(matches!(
        meta.renew_standing_runtime_owner(old_token, 30_000).await,
        Err(MetaStoreError::StandingRuntimeOwnerMismatch)
    ));
    let late_pointer = meta
        .read_standing_runtime_checkpoint(&identity.tenant_id, &identity.program_id, "events_count")
        .await
        .unwrap()
        .unwrap();
    let duplicate = call_json(&router, Method::POST, "/v1/relations/events_a/ingest", late).await;
    assert_eq!(duplicate.0, StatusCode::OK, "{duplicate:?}");
    assert_eq!(duplicate.1["outcome"], "duplicate");
    let after_late_retry = meta
        .read_standing_runtime_checkpoint(&identity.tenant_id, &identity.program_id, "events_count")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(late_pointer.checkpoint_key, after_late_retry.checkpoint_key);
    assert_eq!(late_pointer.logical_epoch, after_late_retry.logical_epoch);
    assert_eq!(
        demand_rows(&router, "events_count", "after late duplicate").await,
        expected
    );
    drop(router);
    drop(restored);
    let restored = test_authoritative_api_state_with_store(store, owner, meta.clone()).await;
    let router = app(restored.clone());
    assert_eq!(
        demand_rows(&router, "events_count", "second fresh state").await,
        expected
    );
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/views/events_count/query")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "application/vnd.apache.arrow.stream"
    );
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let reader =
        arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
    assert_eq!(reader.schema().field(0).name(), "n");
    assert_eq!(
        reader.schema().field(0).data_type(),
        &arrow::datatypes::DataType::Int64
    );
    assert!(!reader.schema().field(0).is_nullable());
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(
        crate::record_batches_to_json_rows(&batches).unwrap(),
        expected.as_array().unwrap().clone()
    );
    let record = read_latest_standing_runtime_checkpoint(&restored, &identity, "events_count")
        .await
        .unwrap()
        .unwrap();
    let state = &record.checkpoint.state_payload.as_ref().unwrap().payload;
    // from_ipc validates the ZSTD-compressed Arrow state, including nested state.
    let decoded =
        velorix_core::arrow_state::ArrowState::from_ipc(state.as_bytes(), 64 * 1024 * 1024)
            .unwrap();
    assert_eq!(
        decoded.field::<String>("runtime_kind").unwrap().as_deref(),
        Some("native_dag_v1")
    );
    let engine = decoded
        .field::<velorix_core::arrow_state::ArrowState>("engine")
        .unwrap()
        .unwrap();
    let output = engine.field::<Vec<CountRow>>("output").unwrap().unwrap();
    assert_eq!(
        output,
        vec![CountRow {
            cells: vec![CountCell::Signed(5)],
            count: 1
        }]
    );
    let CountCell::Signed(count) = output[0].cells[0];
    assert_eq!(expected, json!([{"n":count}]));
}

fn assert_percentile_rows(actual: Value, first: f64, third: f64) {
    let mut actual = actual.as_array().expect("JSON result rows").clone();
    actual.sort_by_key(Value::to_string);
    let mut expected = vec![
        json!({"grp":"a", "p25":first, "p75":third}),
        json!({"grp":"duplicates", "p25":10.0, "p75":10.0}),
        json!({"grp":"nulls", "p25":null, "p75":null}),
    ];
    expected.sort_by_key(Value::to_string);
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn public_percentile_grouped_late_retry_projection_and_fresh_recovery() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta = Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let owner = "percentile-public-owner";
    let state = test_authoritative_api_state_with_store(store.clone(), owner, meta.clone()).await;
    let router = app(state.clone());
    let columns = [
        (
            "grp",
            VelorixLogicalTypeV1::Utf8,
            ArrowPhysicalTypeV1::Utf8,
            false,
            RelationSemanticRoleV1::Value,
        ),
        (
            "score",
            VelorixLogicalTypeV1::Int64,
            ArrowPhysicalTypeV1::Int64,
            true,
            RelationSemanticRoleV1::Value,
        ),
        (
            "event_time",
            VelorixLogicalTypeV1::Int64,
            ArrowPhysicalTypeV1::Int64,
            false,
            RelationSemanticRoleV1::EventTime,
        ),
        (
            "weight",
            VelorixLogicalTypeV1::Int64,
            ArrowPhysicalTypeV1::Int64,
            false,
            RelationSemanticRoleV1::Weight,
        ),
    ]
    .into_iter()
    .enumerate()
    .map(
        |(ordinal, (name, logical_type, physical_arrow_type, nullable, semantic_role))| {
            RelationColumnV1 {
                column_id: name.into(),
                name: name.into(),
                logical_type,
                physical_arrow_type,
                nullable,
                ordinal: ordinal as u32,
                semantic_role,
            }
        },
    )
    .collect();
    let schema = VelorixRelationSchemaV1 {
        relation_id: "percentile_events".into(),
        relation_name: "percentile_events".into(),
        relation_version: "v1".into(),
        columns,
        primary_key_column_ids: vec![],
        weight_column_id: "weight".into(),
        allowed_operations: vec![RelationOperationV1::Insert],
        event_time_column_id: Some("event_time".into()),
    };
    let catalog = VelorixRelationCatalogV1::from_relation_schema(
        schema,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap();
    let registration = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        json!({"catalog":public_catalog_fixture(&catalog)}),
    )
    .await;
    assert_eq!(registration.0, StatusCode::CREATED, "{registration:?}");
    let sql = "SELECT grp, PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY score) AS p25, QUANTILE_CONT(0.75) WITHIN GROUP (ORDER BY score) AS p75 FROM percentile_events GROUP BY grp";
    let created = call_json(&router, Method::POST, "/v1/views", json!({
        "view_id":"percentile_grouped", "input_relation_id":"percentile_events", "input_relation_version":"v1", "sql":sql,
        "response_formats":["arrow","json"]
    })).await;
    assert_eq!(created.0, StatusCode::CREATED, "{created:?}");
    let active = read_test_active_view(&state, "percentile_grouped")
        .await
        .unwrap();
    assert_eq!(active.spec.sql, sql);
    assert!(active.spec.output_relations[0].primary_key.is_empty());
    assert!(matches!(
        &active
            .runtime
            .as_ref()
            .unwrap()
            .logical_plan
            .as_ref()
            .unwrap()
            .execution,
        VelorixLogicalViewExecutionV1::NativeDag { .. }
    ));
    let identity = active_standing_runtime_identity(&active).unwrap().clone();
    assert!(meta
        .read_standing_runtime_checkpoint(
            &identity.tenant_id,
            &identity.program_id,
            "percentile_grouped"
        )
        .await
        .unwrap()
        .is_none());
    let initial = json!({"relation_version":"v1", "stream_id":"percentile_stream", "partition_id":0,
        "start_offset_inclusive":0, "event_time_watermark":{"event_time_column_id":"event_time", "max_observed_event_time_ns":100, "watermark_ns":100},
        "rows":[{"grp":"a","score":0,"event_time":100},{"grp":"a","score":4,"event_time":100},
            {"grp":"a","score":8,"event_time":100},{"grp":"duplicates","score":10,"event_time":100},
            {"grp":"duplicates","score":10,"event_time":100},{"grp":"duplicates","score":null,"event_time":100},
            {"grp":"nulls","score":null,"event_time":100}]});
    let ingested = call_json(
        &router,
        Method::POST,
        "/v1/relations/percentile_events/ingest",
        initial,
    )
    .await;
    assert_eq!(ingested.0, StatusCode::CREATED, "{ingested:?}");
    assert!(meta
        .read_standing_runtime_checkpoint(
            &identity.tenant_id,
            &identity.program_id,
            "percentile_grouped"
        )
        .await
        .unwrap()
        .is_none());
    assert_percentile_rows(
        demand_rows(&router, "percentile_grouped", "initial").await,
        2.0,
        6.0,
    );
    let arrow = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/views/percentile_grouped/query")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(arrow.status(), StatusCode::OK);
    assert_eq!(
        arrow.headers()[header::CONTENT_TYPE],
        "application/vnd.apache.arrow.stream"
    );
    let bytes = axum::body::to_bytes(arrow.into_body(), usize::MAX)
        .await
        .unwrap();
    let reader =
        arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
    assert_eq!(
        reader.schema().field(1).data_type(),
        &arrow::datatypes::DataType::Float64
    );
    assert_eq!(
        reader.schema().field(2).data_type(),
        &arrow::datatypes::DataType::Float64
    );
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_percentile_rows(
        json!(crate::record_batches_to_json_rows(&batches).unwrap()),
        2.0,
        6.0,
    );
    let checkpoint = meta
        .read_standing_runtime_checkpoint(
            &identity.tenant_id,
            &identity.program_id,
            "percentile_grouped",
        )
        .await
        .unwrap()
        .unwrap();
    assert_percentile_rows(
        demand_rows(&router, "percentile_grouped", "reuse").await,
        2.0,
        6.0,
    );
    assert_eq!(
        meta.read_standing_runtime_checkpoint(
            &identity.tenant_id,
            &identity.program_id,
            "percentile_grouped"
        )
        .await
        .unwrap()
        .unwrap(),
        checkpoint
    );
    let record = read_latest_standing_runtime_checkpoint(&state, &identity, "percentile_grouped")
        .await
        .unwrap()
        .unwrap();
    assert!(record
        .checkpoint
        .input_event_time_frontiers
        .iter()
        .any(|frontier| frontier.relation_id == "percentile_events"
            && frontier.stream_id == "percentile_stream"
            && frontier.event_time_column_id == "event_time"
            && frontier.watermark_ns == 100));
    let late = json!({"relation_version":"v1", "stream_id":"percentile_stream", "partition_id":0,
        "start_offset_inclusive":7, "event_time_watermark":{"event_time_column_id":"event_time", "max_observed_event_time_ns":100, "watermark_ns":100},
        "rows":[{"grp":"a","score":12,"event_time":50}]});
    let ingested = call_json(
        &router,
        Method::POST,
        "/v1/relations/percentile_events/ingest",
        late.clone(),
    )
    .await;
    assert_eq!(ingested.0, StatusCode::CREATED, "{ingested:?}");
    assert_percentile_rows(
        demand_rows(&router, "percentile_grouped", "late").await,
        3.0,
        9.0,
    );
    let late_pointer = meta
        .read_standing_runtime_checkpoint(
            &identity.tenant_id,
            &identity.program_id,
            "percentile_grouped",
        )
        .await
        .unwrap()
        .unwrap();
    let retry = call_json(
        &router,
        Method::POST,
        "/v1/relations/percentile_events/ingest",
        late,
    )
    .await;
    assert_eq!(retry.0, StatusCode::OK, "{retry:?}");
    assert_eq!(retry.1["outcome"], "duplicate");
    assert_percentile_rows(
        demand_rows(&router, "percentile_grouped", "retry").await,
        3.0,
        9.0,
    );
    assert_eq!(
        meta.read_standing_runtime_checkpoint(
            &identity.tenant_id,
            &identity.program_id,
            "percentile_grouped"
        )
        .await
        .unwrap()
        .unwrap(),
        late_pointer
    );
    let consumer = call_json(&router, Method::POST, "/v1/views", json!({"view_id":"percentile_projection",
        "input_relation_id":"percentile_grouped", "input_relation_version":"v1", "sql":"SELECT grp, p25, p75 FROM percentile_grouped"})).await;
    assert_eq!(consumer.0, StatusCode::CREATED, "{consumer:?}");
    assert_percentile_rows(
        demand_rows(&router, "percentile_projection", "published projection").await,
        3.0,
        9.0,
    );
    let mut previous_tokens = Vec::new();
    for view in ["percentile_grouped", "percentile_projection"] {
        let predecessor = meta
            .read_standing_runtime_owner("default", view, view)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(predecessor.owner_id, state.owner_id);
        let token = standing_runtime_owner_token_from_claim(&predecessor);
        let shortened = meta
            .renew_standing_runtime_owner(token.clone(), 5_000)
            .await
            .unwrap();
        assert_eq!(shortened.owner_id, state.owner_id);
        previous_tokens.push((view, token));
    }
    drop(router);
    drop(state);
    let restored =
        test_authoritative_api_state_with_store(store.clone(), owner, meta.clone()).await;
    let router = app(restored.clone());
    // The first recovery operation is a public query, before inspecting its checkpoint.
    assert_percentile_rows(
        demand_rows(&router, "percentile_grouped", "fresh recovery").await,
        3.0,
        9.0,
    );
    assert_percentile_rows(
        demand_rows(&router, "percentile_projection", "fresh projection").await,
        3.0,
        9.0,
    );
    // Wait for the predecessor incarnations to expire through the normal owner API.
    tokio::time::timeout(Duration::from_secs(7), async {
        loop {
            let mut active = false;
            for (view, _) in &previous_tokens {
                if meta
                    .read_standing_runtime_owner("default", view, view)
                    .await
                    .unwrap()
                    .is_some()
                {
                    active = true;
                }
            }
            if !active {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("short predecessor leases did not expire within the test bound");
    for (_, token) in previous_tokens {
        assert!(matches!(
            meta.renew_standing_runtime_owner(token, 30_000).await,
            Err(MetaStoreError::StandingRuntimeOwnerMismatch)
        ));
    }
    let append = call_json(&router, Method::POST, "/v1/relations/percentile_events/ingest", json!({
        "relation_version":"v1", "stream_id":"percentile_stream", "partition_id":0, "start_offset_inclusive":8,
        "event_time_watermark":{"event_time_column_id":"event_time", "max_observed_event_time_ns":120, "watermark_ns":120},
        "rows":[{"grp":"a","score":16,"event_time":120}]})).await;
    assert_eq!(append.0, StatusCode::CREATED, "{append:?}");
    assert_percentile_rows(
        demand_rows(&router, "percentile_grouped", "append").await,
        4.0,
        12.0,
    );
    assert_percentile_rows(
        demand_rows(&router, "percentile_projection", "projection append").await,
        4.0,
        12.0,
    );
}

#[tokio::test]
async fn public_source_free_percentile_preserves_probability_bits() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let state = test_public_api_state_with_store(store, "percentile-values", false).await;
    let meta = Arc::clone(state.meta_store.as_ref().unwrap());
    let router = app(state.clone());
    let sql = "SELECT PERCENTILE_CONT(0.3333333333333333) WITHIN GROUP (ORDER BY n) AS p FROM (VALUES (0), (1)) AS v(n)";
    let created = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({"view_id":"percentile_values", "sql":sql}),
    )
    .await;
    assert_eq!(created.0, StatusCode::CREATED, "{created:?}");
    let active = read_test_active_view(&state, "percentile_values")
        .await
        .unwrap();
    assert_eq!(active.spec.sql, sql);
    assert!(active.spec.input_relations.is_empty());
    assert!(active.spec.output_relations[0].primary_key.is_empty());
    assert!(matches!(
        &active
            .runtime
            .as_ref()
            .unwrap()
            .logical_plan
            .as_ref()
            .unwrap()
            .execution,
        VelorixLogicalViewExecutionV1::NativeDag { .. }
    ));
    assert!(meta
        .read_standing_runtime_checkpoint("default", "percentile_values", "percentile_values")
        .await
        .unwrap()
        .is_none());
    let response = router
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/views/percentile_values/query")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "application/vnd.apache.arrow.stream"
    );
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let reader =
        arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
    assert_eq!(
        reader.schema().field(0).data_type(),
        &arrow::datatypes::DataType::Float64
    );
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let batch = batches.iter().find(|batch| batch.num_rows() == 1).unwrap();
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Float64Array>()
        .unwrap();
    assert!(!arrow::array::Array::is_null(values, 0));
    assert_eq!(values.value(0).to_bits(), 0.3333333333333333_f64.to_bits());
}
