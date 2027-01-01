use super::*;

struct RawBytes(Vec<u8>);

impl<'de> serde::Deserialize<'de> for RawBytes {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = RawBytes;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("raw IPC bytes")
            }
            fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(RawBytes(v.to_vec()))
            }
            fn visit_byte_buf<E: serde::de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(RawBytes(v))
            }
        }
        deserializer.deserialize_byte_buf(Visitor)
    }
}

#[derive(serde::Deserialize)]
struct OutputIpc {
    ipc: RawBytes,
    rows: u64,
    #[allow(dead_code)]
    uncompressed_bytes: u64,
}

pub(super) async fn demand_rows(router: &Router, view: &str, phase: &str) -> Value {
    demand_rows_with_counters(router, view, phase, None).await
}

#[derive(Default)]
struct DemandCounters {
    requests: u32,
    http_202: u32,
    owner_pending: u32,
    sleep_us: u128,
}

async fn demand_rows_with_counters(
    router: &Router,
    view: &str,
    phase: &str,
    mut counters: Option<&mut DemandCounters>,
) -> Value {
    let path = format!("/v1/views/{view}/query");
    let mut last_pending = None;
    for _ in 0..64 {
        let response = call_json(router, Method::POST, &path, json!({})).await;
        if let Some(counts) = counters.as_deref_mut() {
            counts.requests += 1;
        }
        if response.0 == StatusCode::OK {
            return response.1["rows"].clone();
        }
        assert_eq!(response.0, StatusCode::ACCEPTED, "{response:?}");
        if let Some(counts) = counters.as_deref_mut() {
            counts.http_202 += 1;
        }
        assert_eq!(
            response.1["materialization"]["complete"], false,
            "{response:?}"
        );
        if response.1["materialization"]["status"] == "owner_unavailable_pending" {
            let start = counters.as_ref().map(|_| std::time::Instant::now());
            tokio::time::sleep(Duration::from_millis(200)).await;
            if let (Some(counts), Some(start)) = (counters.as_deref_mut(), start) {
                counts.owner_pending += 1;
                counts.sleep_us += start.elapsed().as_micros();
            }
        }
        last_pending = Some(response);
    }
    panic!("demand did not complete for {view} at {phase}; last response: {last_pending:?}");
}

#[tokio::test]
async fn native_dag_four_sources_late_event_retry_and_same_store_recovery() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta = Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let owner = "native-dag-lifecycle-owner";
    let state = test_authoritative_api_state_with_store(store.clone(), owner, meta.clone())
        .await
        .with_checkpoint_full_interval(1);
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
    let restored = test_authoritative_api_state_with_store(store.clone(), owner, meta.clone())
        .await
        .with_checkpoint_full_interval(1);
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
    let restored = test_authoritative_api_state_with_store(store, owner, meta.clone())
        .await
        .with_checkpoint_full_interval(1);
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
    assert_eq!(
        engine.field::<u32>("state_format_version").unwrap(),
        Some(2)
    );
    let output_ipc = engine.field::<OutputIpc>("output_ipc").unwrap().unwrap();
    assert_eq!(output_ipc.rows, 1);
    let mut ipc_reader =
        arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(&output_ipc.ipc.0), None)
            .unwrap();
    let ipc_batch = ipc_reader.next().unwrap().unwrap();
    assert!(ipc_reader.next().is_none());
    assert_eq!(ipc_batch.num_rows(), 1);
    assert_eq!(ipc_batch.schema().field(1).name(), "__velorix_weight_v1");
    let count = ipc_batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    let weight = ipc_batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!((count, weight), (5, 1));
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

// DataFusion 55.1.0 aggregates_topk.slt:59,67,75,160,168,176,183,190.
// Query the public route without sorting the response or aliasing expressions.
#[tokio::test]
async fn public_grouped_top_k_preserves_sql_order_after_recovery() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta = Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    run_grouped_top_k(
        store,
        meta,
        true,
        &["initial", "corrected", "retried", "restored"],
    )
    .await;
}

fn trace_bag_catalog() -> PublicRelationCatalogV1 {
    let columns = ["trace_id", "timestamp", "other"]
        .into_iter()
        .enumerate()
        .map(|(i, name)| PublicRelationColumnV1 {
            column_id: name.into(),
            name: name.into(),
            ordinal: i as u32,
            nullable: true,
            logical_type: if i == 0 {
                VelorixLogicalTypeV1::Utf8
            } else {
                VelorixLogicalTypeV1::Int64
            },
            physical_arrow_type: if i == 0 {
                ArrowPhysicalTypeV1::Utf8
            } else {
                ArrowPhysicalTypeV1::Int64
            },
        })
        .collect();
    PublicRelationCatalogV1 {
        relation_schema: PublicRelationSchemaV1 {
            relation_id: "traces".into(),
            relation_name: "traces".into(),
            relation_version: "v1".into(),
            columns,
            primary_key_column_ids: vec![],
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
        },
        adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    }
}

fn isolated_s3_store(port: &str) -> Arc<dyn ObjectStore> {
    let s3_port: u16 = port.parse().unwrap();
    Arc::new(
        AmazonS3Builder::new()
            .with_endpoint(format!("http://127.0.0.1:{s3_port}"))
            .with_allow_http(true)
            .with_region("us-east-1")
            .with_bucket_name("velorix-top-k")
            .with_access_key_id("test")
            .with_secret_access_key("test")
            .with_virtual_hosted_style_request(false)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()
            .unwrap(),
    )
}

#[tokio::test]
#[ignore = "local diagnostic: run alone, not a release performance gate"]
async fn profile_public_ordered_output_pages() {
    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::record_batch::RecordBatch;
    use velorix_core::view_plan::{ordered_output_page, OutputSortKey};
    let n = 32768usize;
    let keys = [OutputSortKey {
        column: "sort_key".into(),
        descending: true,
        nulls_first: false,
    }];
    let all = RecordBatch::try_from_iter([
        (
            "sort_key",
            Arc::new(Int64Array::from_iter_values(
                (0..n).map(|i| ((i * 19937) % n) as i64),
            )) as ArrayRef,
        ),
        (
            "payload",
            Arc::new(StringArray::from_iter_values(
                (0..n).map(|i| format!("row-{i:060}")),
            )) as ArrayRef,
        ),
    ])
    .unwrap();
    let parts = (0..8)
        .map(|i| all.slice(i * 4096, 4096))
        .collect::<Vec<_>>();
    for offset in [0, 16384, 32704] {
        for trial in 0..31 {
            let mut pages = Vec::new();
            for step in 0..2 {
                let full = (trial + step) % 2 == 0;
                let start = std::time::Instant::now();
                let page = if full {
                    let combined = arrow::compute::concat_batches(&all.schema(), &parts).unwrap();
                    ordered_output_page(&[combined], &keys, 0..n)
                        .unwrap()
                        .slice(offset, 64)
                } else {
                    ordered_output_page(&parts, &keys, offset..offset + 64).unwrap()
                };
                let elapsed = start.elapsed().as_micros();
                println!(
                    "SORT_PAGE {offset} {trial} {full} {elapsed} {}",
                    page.get_array_memory_size()
                );
                pages.push(page);
            }
            assert_eq!(pages[0], pages[1]);
        }
    }
    let counts = ObjectStoreAccessCounts::default();
    let backing: Arc<dyn ObjectStore> = match std::env::var("VELORIX_ORDER_PROFILE_S3_PORT") {
        Ok(port) => {
            println!("API_STORE loopback_s3");
            isolated_s3_store(&port)
        }
        Err(std::env::VarError::NotPresent) => {
            println!("API_STORE memory");
            Arc::new(InMemory::new())
        }
        Err(error) => panic!("invalid test S3 port: {error}"),
    };
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(backing, counts.clone()));
    let meta = Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let mut state = test_authoritative_api_state_with_store(store, "page-profile", meta)
        .await
        .with_standing_runtime_owner_ttl_ms(60000);
    let cache_root = tempfile::tempdir().unwrap();
    let cache = if std::env::var_os("VELORIX_ORDER_PROFILE_FOYER").is_some() {
        let cache = Arc::new(
            materialized_read_cache::MaterializedReadCache::open(
                materialized_read_cache::MaterializedReadCacheConfig {
                    directory: cache_root.path().to_owned(),
                    memory_bytes: 64 * 1024 * 1024,
                    disk_bytes: 512 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        state = state.with_materialized_read_cache(cache.clone());
        Some(cache)
    } else {
        None
    };
    println!("API_FOYER {}", cache.is_some());
    let router = app(state);
    let registered = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        json!({"catalog":trace_bag_catalog()}),
    )
    .await;
    assert_eq!(registered.0, StatusCode::CREATED, "{registered:?}");
    let created=call_json(&router,Method::POST,"/v1/views",json!({"view_id":"ordered_rows","input_relation_id":"traces","input_relation_version":"v1","sql":"SELECT trace_id AS tag, timestamp AS ts FROM traces ORDER BY ts DESC NULLS LAST, 1 ASC NULLS FIRST"})).await;
    assert_eq!(created.0, StatusCode::CREATED, "{created:?}");
    let rows = (0..4096)
        .map(|i| json!({"trace_id":format!("key-{i}"),"timestamp":(i*19937)%4096,"other":0}))
        .collect::<Vec<_>>();
    let input = json!({"relation_version":"v1","stream_id":"profile","partition_id":0,"start_offset_inclusive":0,"rows":rows});
    let response = call_json(&router, Method::POST, "/v1/relations/traces/ingest", input).await;
    assert_eq!(response.0, StatusCode::CREATED, "{response:?}");
    for trial in 0..32 {
        counts.clear();
        let start = std::time::Instant::now();
        let mut pending = 0;
        let body = loop {
            let (status, body) = call_json(
                &router,
                Method::POST,
                "/v1/views/ordered_rows/query",
                json!({"max_rows":64}),
            )
            .await;
            if status == StatusCode::OK {
                break body;
            }
            assert!(
                status == StatusCode::ACCEPTED && pending < 64,
                "{status} {body}"
            );
            pending += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        let elapsed = start.elapsed().as_micros();
        let c = counts.logical_snapshot();
        if trial == 1 {
            for path in counts.get_paths() {
                println!("ORDER_GET {path}");
            }
        }
        println!(
            "API_PAGE {trial} {elapsed} {pending} {} {} {c:?}",
            c.get_attempts, c.put_attempts
        );
        let page = body["rows"].as_array().unwrap();
        assert_eq!(page.len(), 64);
        for (index, row) in page.iter().enumerate() {
            assert_eq!(row["ts"], 4095 - index);
        }
    }
    drop(router);
    if let Some(cache) = cache {
        cache.close().await.unwrap();
    }
    cache_root.close().unwrap();
}

#[tokio::test]
async fn public_ordered_projection_pages_survive_late_insert_and_recovery() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta = Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let mut router =
        app(
            test_authoritative_api_state_with_store(store.clone(), "order-a", meta.clone())
                .await
                .with_standing_runtime_owner_ttl_ms(5000),
        );
    let registered = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        json!({"catalog":trace_bag_catalog()}),
    )
    .await;
    assert_eq!(registered.0, StatusCode::CREATED, "{registered:?}");
    let created=call_json(&router,Method::POST,"/v1/views",json!({"view_id":"ordered_rows","input_relation_id":"traces","input_relation_version":"v1","sql":"SELECT trace_id AS tag, timestamp AS ts FROM traces ORDER BY ts DESC NULLS LAST, 1 ASC NULLS FIRST"})).await;
    assert_eq!(created.0, StatusCode::CREATED, "{created:?}");
    let ingest = |start, rows: Value| json!({"relation_version":"v1","stream_id":"ordered","partition_id":0,"start_offset_inclusive":start,"rows":rows});
    let first = ingest(
        0,
        json!([{"trace_id":"x","timestamp":null,"other":0},{"trace_id":"a","timestamp":3,"other":0},{"trace_id":null,"timestamp":3,"other":0},{"trace_id":"a","timestamp":3,"other":0}]),
    );
    let response = call_json(&router, Method::POST, "/v1/relations/traces/ingest", first).await;
    assert_eq!(response.0, StatusCode::CREATED, "{response:?}");
    let mut expected =
        json!([{"tag":null,"ts":3},{"tag":"a","ts":3},{"tag":"a","ts":3},{"tag":"x","ts":null}]);
    assert_eq!(demand_rows(&router, "ordered_rows", "seed").await, expected);
    let late = ingest(4, json!([{"trace_id":"z","timestamp":1,"other":0}]));
    let response = call_json(&router, Method::POST, "/v1/relations/traces/ingest", late).await;
    assert_eq!(response.0, StatusCode::CREATED, "{response:?}");
    expected
        .as_array_mut()
        .unwrap()
        .insert(3, json!({"tag":"z","ts":1}));
    assert_eq!(demand_rows(&router, "ordered_rows", "late").await, expected);
    drop(router);
    router = app(test_authoritative_api_state_with_store(store, "order-b", meta).await);
    assert_eq!(
        demand_rows(&router, "ordered_rows", "restart").await,
        expected
    );
    let mut request = json!({"max_rows":2});
    let mut rows = Vec::new();
    for i in 0..3 {
        let (status, body) = call_json(
            &router,
            Method::POST,
            "/v1/views/ordered_rows/query",
            request.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        rows.extend_from_slice(body["rows"].as_array().unwrap());
        assert_eq!(body["next_page_token"].is_string(), i < 2, "{body}");
        request["page_token"] = body["next_page_token"].clone();
    }
    assert_eq!(Value::Array(rows), expected);
}

// DF56 arrow_files.slt index 63. Ingest the stream's four rows through the
// public relation API; this exercises ordered materialization, not Arrow file I/O.
#[tokio::test]
async fn public_arrow_stream_ordered_boolean_counts_survive_retry_and_recovery() {
    const VIEW: &str = "ordered_boolean_counts";
    const INGEST: &str = "/v1/relations/arrow_stream/ingest";
    const SQL: &str = "SELECT f2, COUNT(*) as cnt FROM arrow_stream GROUP BY f2 ORDER BY f2";

    async fn post_created(router: &Router, path: &str, input: Value) {
        let (status, body) = call_json(router, Method::POST, path, input).await;
        assert_eq!(status, StatusCode::CREATED, "{path}: {body}");
    }

    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
        Arc::new(InMemory::new()),
        counts.clone(),
    ));
    let (state, raw_meta) =
        test_api_state_with_in_memory_meta(store.clone(), "ordered-bool", false).await;
    let meta = Arc::clone(state.meta_store.as_ref().unwrap());
    let owner = state.owner_id.clone();
    let router = app(state.with_experimental_advanced_view_features(false));
    let columns = [
        (
            "f0",
            VelorixLogicalTypeV1::Int32,
            ArrowPhysicalTypeV1::Int32,
        ),
        ("f1", VelorixLogicalTypeV1::Utf8, ArrowPhysicalTypeV1::Utf8),
        (
            "f2",
            VelorixLogicalTypeV1::Bool,
            ArrowPhysicalTypeV1::Boolean,
        ),
    ]
    .into_iter()
    .enumerate()
    .map(
        |(ordinal, (name, logical_type, physical_arrow_type))| PublicRelationColumnV1 {
            column_id: name.into(),
            name: name.into(),
            ordinal: ordinal as u32,
            nullable: true,
            logical_type,
            physical_arrow_type,
        },
    )
    .collect();
    let catalog = PublicRelationCatalogV1 {
        relation_schema: PublicRelationSchemaV1 {
            relation_id: "arrow_stream".into(),
            relation_name: "arrow_stream".into(),
            relation_version: "v1".into(),
            columns,
            primary_key_column_ids: vec![],
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
        },
        adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    };
    post_created(&router, "/v1/relations", json!({"catalog": catalog})).await;
    post_created(
        &router,
        "/v1/views",
        json!({
            "view_id": VIEW, "input_relation_id": "arrow_stream",
            "input_relation_version": "v1", "sql": SQL
        }),
    )
    .await;
    let batch = |offset: u64, rows: Value| {
        json!({
            "relation_version": "v1", "stream_id": "arrow_stream", "partition_id": 0,
            "start_offset_inclusive": offset, "rows": rows
        })
    };
    let seed = batch(
        0,
        json!([
            {"f0": 1, "f1": "foo", "f2": true},
            {"f0": 2, "f1": "bar", "f2": null},
            {"f0": 3, "f1": "baz", "f2": false},
            {"f0": 4, "f1": null, "f2": true}
        ]),
    );
    post_created(&router, INGEST, seed).await;
    assert_eq!(
        demand_rows(&router, VIEW, "seed").await,
        json!([{"f2": false, "cnt": 1}, {"f2": true, "cnt": 2}, {"f2": null, "cnt": 1}])
    );

    // Earlier in f0 order, not behind an event-time watermark.
    let earlier = batch(4, json!([{"f0": 0, "f1": "earlier", "f2": false}]));
    post_created(&router, INGEST, earlier.clone()).await;
    let corrected =
        json!([{"f2": false, "cnt": 2}, {"f2": true, "cnt": 2}, {"f2": null, "cnt": 1}]);
    assert_eq!(demand_rows(&router, VIEW, "earlier").await, corrected);
    let checkpoint = || meta.read_standing_runtime_checkpoint("default", VIEW, VIEW);
    let published = checkpoint().await.unwrap().unwrap();
    let (status, body) = call_json(&router, Method::POST, INGEST, earlier).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "duplicate");
    assert_eq!(demand_rows(&router, VIEW, "retry").await, corrected);
    assert_eq!(checkpoint().await.unwrap().unwrap(), published);

    drop(router);
    raw_meta
        .set_partition_authority_clock_for_test(60_000)
        .await;
    counts.clear();
    let restored =
        restart_test_api_state_with_store(meta.clone(), owner, store, "ordered-bool-restart", true)
            .await
            .with_experimental_advanced_view_features(false);
    assert_eq!(
        restored
            .restore_standing_program_runtimes_from_active_views()
            .await
            .unwrap(),
        1
    );
    let router = app(restored);
    assert_eq!(demand_rows(&router, VIEW, "restored").await, corrected);
    assert_eq!(checkpoint().await.unwrap().unwrap(), published);
    assert!(counts
        .get_object_bytes()
        .iter()
        .any(|(path, bytes)| { path == &published.checkpoint_key && *bytes > 0 }));

    let path = format!("/v1/views/{VIEW}/query");
    let mut request = json!({"max_rows": 2});
    for (page, expected) in corrected.as_array().unwrap().chunks(2).enumerate() {
        let (status, body) = call_json(&router, Method::POST, &path, request.clone()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["rows"], json!(expected), "page {page}");
        if page == 0 {
            assert!(body["next_page_token"].is_string(), "{body}");
            request["page_token"] = body["next_page_token"].clone();
        } else {
            assert!(body["next_page_token"].is_null(), "{body}");
        }
    }

    let more = batch(5, json!([{"f0": 5, "f1": "after", "f2": null}]));
    post_created(&router, INGEST, more).await;
    assert_eq!(
        demand_rows(&router, VIEW, "after recovery").await,
        json!([{"f2": false, "cnt": 2}, {"f2": true, "cnt": 2}, {"f2": null, "cnt": 2}])
    );
    assert!(checkpoint().await.unwrap().unwrap().logical_epoch > published.logical_epoch);
}

async fn run_grouped_top_k(
    store: Arc<dyn ObjectStore>,
    meta: Arc<dyn MetaStore>,
    initialize: bool,
    phases: &[&str],
) {
    let counts = ObjectStoreAccessCounts::default();
    let failing = Arc::new(ArmedPrefixFailingObjectStore::new(store));
    let store: Arc<dyn ObjectStore> =
        Arc::new(CountingObjectStore::new(failing.clone(), counts.clone()));
    let profile = std::env::var_os("VELORIX_TOP_K_PROFILE").is_some();
    let owner = "grouped-top-k-owner";
    let mut state = test_authoritative_api_state_with_store(store.clone(), owner, meta.clone())
        .await
        .with_standing_runtime_owner_ttl_ms(5000);
    let cache = if let Some(path) = std::env::var_os("VELORIX_TOP_K_CACHE_PATH") {
        let cache = Arc::new(
            materialized_read_cache::MaterializedReadCache::open(
                materialized_read_cache::MaterializedReadCacheConfig {
                    directory: path.into(),
                    memory_bytes: 64 * 1024 * 1024,
                    disk_bytes: 512 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        state = state.with_materialized_read_cache(cache.clone());
        Some(cache)
    } else {
        None
    };
    let interrupt_state = phases.contains(&"interrupt").then(|| state.clone());
    let router = app(state);
    let catalog = trace_bag_catalog();
    if initialize {
        let registered = call_json(
            &router,
            Method::POST,
            "/v1/relations",
            json!({"catalog":catalog}),
        )
        .await;
        assert_eq!(registered.0, StatusCode::CREATED, "{registered:?}");
    }
    let max = json!([["c", 4], ["b", 3], ["a", 1], [null, 0]]);
    let min = json!([["b", -2], ["a", -1], [null, 0], ["c", 2]]);
    let composite = json!([["b", 0, -2], ["a", -1, -1], [null, 0, 0], ["a", 1, 1]]);
    let cases = [
        ("select trace_id, MAX(timestamp) from traces group by trace_id order by MAX(timestamp) desc limit 4;", &max, 4),
        ("select trace_id, MIN(timestamp) from traces group by trace_id order by MIN(timestamp) asc limit 4;", &min, 4),
        ("select trace_id, other, MIN(timestamp) from traces group by trace_id, other order by MIN(timestamp) asc limit 4;", &composite, 4),
        ("select trace_id, max(timestamp) from traces group by trace_id order by MAX(timestamp) desc limit 4;", &max, 4),
        ("select trace_id, min(timestamp) from traces group by trace_id order by MIN(timestamp) asc limit 4;", &min, 4),
        ("select trace_id, max(timestamp) from traces group by trace_id order by MAX(timestamp) desc limit 3;", &max, 3),
        ("select trace_id, min(timestamp) from traces group by trace_id order by MIN(timestamp) asc limit 3;", &min, 3),
        ("select trace_id, other, min(timestamp) from traces group by trace_id, other order by MIN(timestamp) asc limit 4;", &composite, 4),
    ];
    if initialize {
        if !profile {
            let ranked = call_json(&router, Method::POST, "/v1/views", json!({
                "view_id":"ranked_projection","input_relation_id":"traces","input_relation_version":"v1",
                "sql":"SELECT trace_id, timestamp AS score FROM traces ORDER BY score DESC NULLS LAST, trace_id LIMIT 3 OFFSET 1"
            })).await;
            assert_eq!(ranked.0, StatusCode::CREATED, "{ranked:?}");
            let created = call_json(&router, Method::POST, "/v1/views", json!({
                "view_id":"qualified_scalar","input_relation_id":"traces","input_relation_version":"v1",
                "sql":"SELECT t.*, arrow_cast(t.trace_id, 'Utf8View') AS label, t.timestamp AS observed FROM traces AS t WHERE t.trace_id = 'c'"
            })).await;
            assert_eq!(created.0, StatusCode::CREATED, "{created:?}");
        }
        for (i, (sql, _, _)) in cases.iter().enumerate() {
            let response=call_json(&router,Method::POST,"/v1/views",json!({
            "view_id":format!("grouped_top_{i}"),"input_relation_id":"traces","input_relation_version":"v1","sql":sql
        })).await;
            assert_eq!(response.0, StatusCode::CREATED, "{sql}: {response:?}");
        }
        let rows = json!([
            [null, 0, 0],
            ["a", null, null],
            ["a", 1, 1],
            ["a", -1, -1],
            ["b", -2, 0],
            ["c", 4, 1],
            ["c", 4, 2],
            ["c", 2, 2],
            ["c", 2, 4],
            ["b", 3, 3]
        ]);
        let rows: Vec<_> = rows
            .as_array()
            .unwrap()
            .iter()
            .map(|r| json!({"trace_id":r[0],"timestamp":r[1],"other":r[2]}))
            .collect();
        let input = json!({"relation_version":"v1","stream_id":"traces_stream","partition_id":0,"start_offset_inclusive":0,"rows":rows});
        let response = call_json(&router, Method::POST, "/v1/relations/traces/ingest", input).await;
        assert_eq!(response.0, StatusCode::CREATED, "{response:?}");
    }
    let mut router = router;
    let corrected_max = json!([["a", 8], ["c", 4], ["b", 3], [null, 0]]);
    let corrected_min = json!([["c", -5], ["b", -2], ["a", -1], [null, 0]]);
    let corrected_composite = json!([["c", 2, -5], ["b", 0, -2], ["a", -1, -1], [null, 0, 0]]);
    let correction = json!({"relation_version":"v1","stream_id":"traces_stream","partition_id":0,"start_offset_inclusive":10,"rows":[{"trace_id":"c","timestamp":-5,"other":2},{"trace_id":"a","timestamp":8,"other":1}]});
    for &phase in phases {
        if matches!(phase, "corrected" | "retried" | "interrupt") {
            let response = call_json(
                &router,
                Method::POST,
                "/v1/relations/traces/ingest",
                correction.clone(),
            )
            .await;
            assert_eq!(
                response.0,
                if phase != "retried" {
                    StatusCode::CREATED
                } else {
                    StatusCode::OK
                },
                "{phase}: {response:?}"
            );
        }
        if phase == "interrupt" {
            let view = "grouped_top_0";
            let state = interrupt_state.as_ref().unwrap();
            let active = read_test_active_view(state, view).await.unwrap();
            let identity = active_standing_runtime_identity(&active).unwrap();
            let operation = state
                .standing_runtime_operation_lock(identity, view)
                .unwrap();
            let before = meta
                .read_standing_runtime_checkpoint("default", view, view)
                .await
                .unwrap()
                .unwrap();
            let (root, _) = before
                .checkpoint_key
                .rsplit_once("/epochs/")
                .expect("seed checkpoint must identify its view's epoch namespace");
            failing.arm_persistent(format!("{root}/epochs/"));
            // Bound hangs only. A timed-out request may still own a detached
            // commit, so keep rejecting writes across all pending responses.
            let prior_failures = tokio::time::timeout(Duration::from_secs(120), async {
                loop {
                    let prior_failures = failing.failed_put_count();
                    let (status, _) = call_json(
                        &router,
                        Method::POST,
                        "/v1/views/grouped_top_0/query",
                        json!({"materialization":{"budget":{"max_duration_ms":20000}}}),
                    )
                    .await;
                    if status != StatusCode::ACCEPTED {
                        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
                        break prior_failures;
                    }
                    // The detached unit holds this lock through publication.
                    // Its failed PUT must not qualify a later, unrelated 500.
                    drop(operation.lock().await);
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            })
            .await
            .expect("timed out waiting for the injected checkpoint failure");
            // HTTP errors may be redacted. Require storage-side evidence instead.
            assert!(
                failing.failed_put_count() > prior_failures,
                "500 without a failed checkpoint PUT in the responding request"
            );
            let after = meta
                .read_standing_runtime_checkpoint("default", view, view)
                .await
                .unwrap()
                .unwrap();
            assert!(
                before == after,
                "failed checkpoint replaced the published pointer"
            );
            for key in failing.disarm_persistent() {
                let (_, parts) = ObjectKey::parse_standing_runtime_checkpoint(key.to_string())
                    .expect("injected PUT must target a checkpoint record");
                assert_eq!(parts.tenant_id, before.tenant_id);
                assert_eq!(parts.program_id, before.program_id);
                assert_eq!(parts.view_id, before.view_id);
                assert_eq!(parts.logical_epoch, before.logical_epoch + 1);
            }
            break;
        }
        if phase == "restored" {
            drop(router);
            router =
                app(
                    test_authoritative_api_state_with_store(store.clone(), owner, meta.clone())
                        .await,
                );
        }
        if !profile {
            let ranked = demand_rows(&router, "ranked_projection", phase).await;
            let expected = if phase == "initial" {
                json!([{"trace_id":"c","score":4},{"trace_id":"b","score":3},{"trace_id":"c","score":2}])
            } else {
                json!([{"trace_id":"c","score":4},{"trace_id":"c","score":4},{"trace_id":"b","score":3}])
            };
            assert_eq!(ranked, expected, "{phase}");
            // Unordered bag: equal timestamps from distinct inputs must survive,
            // but a retried input offset must not contribute twice.
            let rows = demand_rows(&router, "qualified_scalar", phase).await;
            let mut observed: Vec<_> = rows
                .as_array()
                .unwrap()
                .iter()
                .map(|row| {
                    assert_eq!(row["label"], "c", "{phase}: {row}");
                    assert_eq!(row["trace_id"], "c");
                    assert_eq!(row["timestamp"], row["observed"]);
                    assert_eq!(row.as_object().unwrap().len(), 5, "{phase}: {row}");
                    (
                        row["observed"].as_i64().unwrap(),
                        row["other"].as_i64().unwrap(),
                    )
                })
                .collect();
            observed.sort_unstable();
            let expected = if phase == "initial" {
                vec![(2, 2), (2, 4), (4, 1), (4, 2)]
            } else {
                vec![(-5, 2), (2, 2), (2, 4), (4, 1), (4, 2)]
            };
            assert_eq!(observed, expected, "{phase}");
        }
        for (i, (sql, expected, n)) in cases.iter().enumerate() {
            let expected = if phase == "initial" {
                *expected
            } else if *expected == &max {
                &corrected_max
            } else if *expected == &min {
                &corrected_min
            } else {
                &corrected_composite
            };
            let view = format!("grouped_top_{i}");
            let mut first = None;
            for sample in 0..if profile { 4 } else { 1 } {
                let before = counts.logical_snapshot();
                let mut demand = DemandCounters::default();
                let counters = profile.then_some(&mut demand);
                let start = std::time::Instant::now();
                let rows = demand_rows_with_counters(&router, &view, phase, counters).await;
                let elapsed = start.elapsed().as_micros();
                if profile {
                    let after = counts.logical_snapshot();
                    println!(
                        "TOPK {phase} {i} {sample} {elapsed} {} {} {} {} {} {} {} {} {}",
                        after.get_attempts - before.get_attempts,
                        after.head_attempts - before.head_attempts,
                        after.put_attempts - before.put_attempts,
                        after.list_calls - before.list_calls,
                        after.list_offset_calls - before.list_offset_calls,
                        after.list_delimiter_calls - before.list_delimiter_calls,
                        after.delete_stream_calls - before.delete_stream_calls,
                        after.copy_attempts - before.copy_attempts,
                        after.multipart_starts - before.multipart_starts
                    );
                    println!(
                        "DEMAND {phase} {i} {sample} {} {} {} {}",
                        demand.requests, demand.http_202, demand.owner_pending, demand.sleep_us
                    );
                }
                if let Some(original) = &first {
                    assert_eq!(original, &rows, "{view} {phase} repeat {sample}");
                } else {
                    first = Some(rows);
                }
            }
            let actual = first.unwrap();
            let actual = actual.as_array().unwrap();
            assert_eq!(actual.len(), *n, "{phase}: {sql}");
            if !profile && phase == "restored" {
                // Pagination must slice the global SQL order, not sort each storage page.
                let path = format!("/v1/views/{view}/query");
                let mut request = json!({"max_rows": 2});
                for (page, chunk) in actual.chunks(2).enumerate() {
                    let (status, body) =
                        call_json(&router, Method::POST, &path, request.clone()).await;
                    assert_eq!(status, StatusCode::OK, "{sql}: {body}");
                    assert_eq!(body["rows"], json!(chunk), "{sql}: page {page}");
                    let token = &body["next_page_token"];
                    if (page + 1) * 2 < actual.len() {
                        assert!(token.is_string(), "{sql}: {body}");
                        request["page_token"] = token.clone();
                    } else {
                        assert!(token.is_null(), "{sql}: {body}");
                    }
                }
            }
            for (row, want) in actual.iter().zip(expected.as_array().unwrap()) {
                let mut fields = row.as_object().unwrap().clone();
                assert_eq!(
                    fields.remove("trace_id").as_ref(),
                    Some(&want[0]),
                    "{phase}: {sql}: {row}"
                );
                if want.as_array().unwrap().len() == 3 {
                    assert_eq!(
                        fields.remove("other").as_ref(),
                        Some(&want[1]),
                        "{phase}: {sql}: {row}"
                    );
                }
                assert_eq!(fields.len(), 1);
                assert_eq!(
                    fields.values().next(),
                    want.as_array().unwrap().last(),
                    "{phase}: {sql}: {row}"
                );
            }
        }
    }
    drop(router);
    if let Some(cache) = cache {
        cache.close().await.unwrap();
    }
}

#[tokio::test]
async fn public_streaming_group_by_event_time_windows_survive_recovery() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta = Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let owner = "streaming-window-owner";
    let router =
        app(test_authoritative_api_state_with_store(store.clone(), owner, meta.clone()).await);
    let catalog = PublicRelationCatalogV1 {
        relation_schema: PublicRelationSchemaV1 {
            relation_id: "events".into(),
            relation_name: "events".into(),
            relation_version: "v1".into(),
            columns: vec![
                PublicRelationColumnV1 {
                    column_id: "user_id".into(),
                    name: "user_id".into(),
                    ordinal: 0,
                    nullable: false,
                    logical_type: VelorixLogicalTypeV1::Utf8,
                    physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                },
                PublicRelationColumnV1 {
                    column_id: "event_time".into(),
                    name: "event_time".into(),
                    ordinal: 1,
                    nullable: false,
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                },
                PublicRelationColumnV1 {
                    column_id: "amount".into(),
                    name: "amount".into(),
                    ordinal: 2,
                    nullable: false,
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                },
            ],
            primary_key_column_ids: vec!["user_id".into()],
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: Some("event_time".into()),
        },
        adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    };
    let registered = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        json!({"catalog": catalog}),
    )
    .await;
    assert_eq!(registered.0, StatusCode::CREATED, "{registered:?}");

    let views = [
        (
            "stream_tumble",
            "SELECT user_id, window_start, window_end, SUM(amount) AS total_amount, COUNT(*) AS event_count FROM events GROUP BY user_id, TUMBLE(event_time, INTERVAL '60 seconds')",
            1usize,
        ),
        (
            "stream_tumble_desc",
            "SELECT user_id, window_start, window_end, SUM(amount) AS total_amount, COUNT(*) AS event_count FROM events GROUP BY user_id, TUMBLE(DESCRIPTOR(event_time), INTERVAL '60 seconds')",
            1usize,
        ),
        (
            "stream_hop",
            "SELECT user_id, window_start, window_end, SUM(amount) AS total_amount, COUNT(*) AS event_count FROM events GROUP BY user_id, HOP(event_time, INTERVAL '30 seconds', INTERVAL '60 seconds')",
            2usize,
        ),
        (
            "stream_session",
            "SELECT user_id, window_start, window_end, SUM(amount) AS total_amount, COUNT(*) AS event_count FROM events GROUP BY user_id, SESSION(event_time, INTERVAL '30 seconds')",
            1usize,
        ),
    ];
    for (view_id, sql, _) in views {
        let created = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id": view_id,
                "input_relation_id": "events",
                "input_relation_version": "v1",
                "sql": sql
            }),
        )
        .await;
        assert_eq!(created.0, StatusCode::CREATED, "{view_id}: {created:?}");
    }
    let rejected = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id": "stream_tumble_bad_col",
            "input_relation_id": "events",
            "input_relation_version": "v1",
            "sql": "SELECT user_id, window_start, window_end, SUM(amount) AS total_amount, COUNT(*) AS event_count FROM events GROUP BY user_id, TUMBLE(amount, INTERVAL '60 seconds')"
        }),
    )
    .await;
    assert_ne!(rejected.0, StatusCode::CREATED, "{rejected:?}");

    let ingest = json!({
        "relation_version": "v1",
        "stream_id": "events_stream",
        "partition_id": 0,
        "start_offset_inclusive": 0,
        "event_time_watermark": {
            "event_time_column_id": "event_time",
            "max_observed_event_time_ns": 70_000_000_000i64,
            "watermark_ns": 70_000_000_000i64
        },
        "rows": [
            {"user_id": "u1", "event_time": 10_000_000_000i64, "amount": 10},
            {"user_id": "u1", "event_time": 35_000_000_000i64, "amount": 25}
        ]
    });
    let ingested = call_json(&router, Method::POST, "/v1/relations/events/ingest", ingest).await;
    assert_eq!(ingested.0, StatusCode::CREATED, "{ingested:?}");

    let mut router = router;
    for phase in ["initial", "restored"] {
        if phase == "restored" {
            drop(router);
            router =
                app(
                    test_authoritative_api_state_with_store(store.clone(), owner, meta.clone())
                        .await,
                );
        }
        for (view_id, _, expected_rows) in views {
            let rows = demand_rows(&router, view_id, phase).await;
            let rows = rows.as_array().unwrap();
            assert_eq!(rows.len(), expected_rows, "{phase}: {view_id}: {rows:?}");
            if expected_rows == 1 {
                assert_eq!(rows[0]["user_id"], json!("u1"), "{phase}: {view_id}");
                assert_eq!(rows[0]["total_amount"], json!(35), "{phase}: {view_id}");
                assert_eq!(rows[0]["event_count"], json!(2), "{phase}: {view_id}");
            }
        }
    }
}

#[tokio::test]
async fn public_streaming_temporal_and_scalar_functions_survive_recovery() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta = Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let owner = "streaming-scalar-owner";
    let router =
        app(test_authoritative_api_state_with_store(store.clone(), owner, meta.clone()).await);
    let catalog = PublicRelationCatalogV1 {
        relation_schema: PublicRelationSchemaV1 {
            relation_id: "ticks".into(),
            relation_name: "ticks".into(),
            relation_version: "v1".into(),
            columns: vec![
                PublicRelationColumnV1 {
                    column_id: "tick_id".into(),
                    name: "tick_id".into(),
                    ordinal: 0,
                    nullable: false,
                    logical_type: VelorixLogicalTypeV1::Utf8,
                    physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                },
                PublicRelationColumnV1 {
                    column_id: "ts_ns".into(),
                    name: "ts_ns".into(),
                    ordinal: 1,
                    nullable: false,
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                },
                PublicRelationColumnV1 {
                    column_id: "tag".into(),
                    name: "tag".into(),
                    ordinal: 2,
                    nullable: true,
                    logical_type: VelorixLogicalTypeV1::Utf8,
                    physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                },
                PublicRelationColumnV1 {
                    column_id: "val".into(),
                    name: "val".into(),
                    ordinal: 3,
                    nullable: false,
                    logical_type: VelorixLogicalTypeV1::Float64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Float64,
                },
                PublicRelationColumnV1 {
                    column_id: "places".into(),
                    name: "places".into(),
                    ordinal: 4,
                    nullable: true,
                    logical_type: VelorixLogicalTypeV1::Int32,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int32,
                },
                PublicRelationColumnV1 {
                    column_id: "amount".into(),
                    name: "amount".into(),
                    ordinal: 5,
                    nullable: true,
                    logical_type: VelorixLogicalTypeV1::Decimal {
                        precision: 22,
                        scale: 3,
                    },
                    physical_arrow_type: ArrowPhysicalTypeV1::Decimal128 {
                        precision: 22,
                        scale: 3,
                    },
                },
            ],
            primary_key_column_ids: vec!["tick_id".into()],
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
        },
        adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    };
    let registered = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        json!({"catalog": catalog}),
    )
    .await;
    assert_eq!(registered.0, StatusCode::CREATED, "{registered:?}");

    let views = [
        ("tick_decimal", "SELECT tick_id, ROUND(amount,2) AS cents FROM ticks"),
        ("tick_slice", "SELECT tick_id, SUBSTRING(tick_id FROM places FOR 2) AS piece, SUBSTR(tick_id, 1, ABS(places)) AS prefix_text FROM ticks"),
        (
            "tick_distance",
            "SELECT tick_id, ABS(ts_ns - 1599566440000000000) AS distance, ROUND(ts_ns, -2) AS rounded_ns, ROUND(ts_ns, 0) AS intact_ns, ROUND(ts_ns, places) AS dynamic_ns FROM ticks",
        ),
        (
            "tick_concat_ws",
            "SELECT tick_id, CONCAT_WS(',', tag, NULL, tick_id) AS label FROM ticks",
        ),
        (
            "tick_ts_nanos",
            "SELECT tick_id, TO_TIMESTAMP_NANOS(ts_ns) AS ts FROM ticks",
        ),
        (
            "tick_date_part",
            "SELECT tick_id, DATE_PART('quarter', TO_TIMESTAMP_NANOS(ts_ns)) AS qtr, DATE_PART('dow', TO_TIMESTAMP_NANOS(ts_ns)) AS dow, DATE_PART('doy', TO_TIMESTAMP_NANOS(ts_ns)) AS doy, DATE_PART('millisecond', TO_TIMESTAMP_NANOS(ts_ns)) AS ms, DATE_PART('microsecond', TO_TIMESTAMP_NANOS(ts_ns)) AS us, DATE_PART('nanosecond', TO_TIMESTAMP_NANOS(ts_ns)) AS ns FROM ticks",
        ),
        (
            "tick_date_bin",
            "SELECT tick_id, DATE_BIN(INTERVAL '60 seconds', TO_TIMESTAMP_NANOS(ts_ns)) AS bucket FROM ticks",
        ),
        (
            "tick_log",
            "SELECT tick_id, LOG(2.0, val) AS log2_val, LOG(100.0) AS log10_100 FROM ticks",
        ),
        (
            "tick_const_log",
            "SELECT tick_id, LOG(2.0, 8.0) AS log2_8, LOG(100.0) AS log10_100 FROM ticks",
        ),
        (
            "tick_epoch",
            "SELECT tick_id, EXTRACT(EPOCH FROM TO_TIMESTAMP_NANOS(ts_ns)) AS epoch_s FROM ticks",
        ),
        (
            "tick_date_trunc_subsec",
            "SELECT tick_id, DATE_TRUNC('millisecond', TO_TIMESTAMP_NANOS(ts_ns)) AS trunc_ms, DATE_TRUNC('microsecond', TO_TIMESTAMP_NANOS(ts_ns)) AS trunc_us FROM ticks",
        ),
        (
            "tick_arrow_cast",
            "SELECT tick_id, arrow_cast(ts_ns, 'Utf8') AS ts_text, arrow_cast(val, 'Float64') AS val_f64 FROM ticks",
        ),
        (
            "tick_to_date",
            "SELECT tick_id, TO_DATE(1) AS d1, TO_DATE('2020-09-08') AS d2 FROM ticks",
        ),
        (
            "tick_typed_string_ts",
            "SELECT tick_id, TIMESTAMP '2022-08-03 14:38:50Z' AS ts_lit, DATE '2024-01-27' AS dt_lit FROM ticks",
        ),
        (
            "tick_cast_utf8_ts",
            "SELECT tick_id, CAST('2020-09-08T12:34:56Z' AS TIMESTAMP) AS cast_ts FROM ticks",
        ),
        (
            "tick_date_bin_str",
            "SELECT tick_id, DATE_BIN('15 minutes', '2022-08-03 14:38:50Z', '1970-01-01T00:00:00Z') AS bin_ts FROM ticks",
        ),
        (
            "tick_string_concat",
            "SELECT tick_id, tag || ':' || tick_id AS op_cat, CONCAT(tag, ':', tick_id) AS fn_cat FROM ticks",
        ),
        (
            "tick_cast_date",
            "SELECT tick_id, CAST('2020-09-08' AS DATE) AS d_cast, arrow_cast('2020-09-08', 'Date32') AS d_arrow FROM ticks",
        ),
        (
            "tick_arrow_cast_ts_ns",
            "SELECT tick_id, arrow_cast('2020-09-08T12:00:00Z', 'Timestamp(ns)') AS ts_ns_lit, arrow_cast('2020-09-08T12:00:00Z', 'Timestamp(Nanosecond, None)') AS ts_ns_long FROM ticks",
        ),
    ];
    for (view_id, sql) in views {
        let created = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id": view_id,
                "input_relation_id": "ticks",
                "input_relation_version": "v1",
                "sql": sql
            }),
        )
        .await;
        assert_eq!(created.0, StatusCode::CREATED, "{view_id}: {created:?}");
    }

    // 2020-09-08T12:00:12.123456780Z (Tuesday = 2, Q3, DOY 252 in leap year 2020)
    let first_ingest = json!({
        "relation_version": "v1",
        "stream_id": "ticks_stream",
        "partition_id": 0,
        "start_offset_inclusive": 0,
        "rows": [
            {"tick_id": "t1", "ts_ns": 1_599_566_412_123_456_780i64, "tag": "alpha", "val": 8.0,"places":-2,"amount":"9007199254740993.005"}
        ]
    });
    let ingested = call_json(
        &router,
        Method::POST,
        "/v1/relations/ticks/ingest",
        first_ingest,
    )
    .await;
    assert_eq!(ingested.0, StatusCode::CREATED, "{ingested:?}");

    let second_ingest = json!({
        "relation_version": "v1",
        "stream_id": "ticks_stream",
        "partition_id": 0,
        "start_offset_inclusive": 1,
        "rows": [
            {"tick_id": "t2", "ts_ns": 1_599_566_472_000_000_000i64, "tag": null, "val": 16.0,"places":null,"amount":null}
        ]
    });
    let ingested2 = call_json(
        &router,
        Method::POST,
        "/v1/relations/ticks/ingest",
        second_ingest,
    )
    .await;
    assert_eq!(ingested2.0, StatusCode::CREATED, "{ingested2:?}");

    let mut router = router;
    let mut predecessor = None;
    let mut slice_predecessor = None;
    for phase in ["initial", "restored"] {
        if phase == "restored" {
            let claim = meta
                .read_standing_runtime_owner("default", "tick_distance", "tick_distance")
                .await
                .unwrap()
                .unwrap();
            // Bound test duration through the live owner's normal renewal.
            // The successor still has to wait for expiry and acquire a new epoch.
            meta.renew_standing_runtime_owner(
                standing_runtime_owner_token_from_claim(&claim),
                5000,
            )
            .await
            .unwrap();
            for view in ["tick_decimal", "tick_slice"] {
                let prior = meta
                    .read_standing_runtime_owner("default", view, view)
                    .await
                    .unwrap()
                    .unwrap();
                meta.renew_standing_runtime_owner(
                    standing_runtime_owner_token_from_claim(&prior),
                    5000,
                )
                .await
                .unwrap();
                if view == "tick_slice" {
                    slice_predecessor = Some(prior);
                }
            }
            predecessor = Some(claim);
            drop(router);
            router =
                app(
                    test_authoritative_api_state_with_store(store.clone(), owner, meta.clone())
                        .await,
                );
        }
        let slices = demand_rows(&router, "tick_slice", phase).await;
        let slices = slices.as_array().unwrap();
        assert_eq!(slices.len(), 2);
        assert!(
            slices.contains(&json!({"tick_id":"t1","piece":"","prefix_text":"t1"})),
            "{phase}: {slices:?}"
        );
        assert!(
            slices.contains(&json!({"tick_id":"t2","piece":null,"prefix_text":null})),
            "{phase}: {slices:?}"
        );
        let decimals = demand_rows(&router, "tick_decimal", phase).await;
        let decimals = decimals.as_array().unwrap();
        assert!(
            decimals.contains(&json!({"tick_id":"t1","cents":"9007199254740993.01"})),
            "{decimals:?}"
        );
        assert!(decimals.contains(&json!({"tick_id":"t2","cents":null})));
        let rows = demand_rows(&router, "tick_distance", phase).await;
        let rows = rows.as_array().unwrap();
        assert_eq!(rows.len(), 2, "{phase}: {rows:?}");
        assert_eq!(
            rows.iter().find(|r| r["tick_id"] == "t1").unwrap()["dynamic_ns"],
            json!(1_599_566_412_123_456_800i64)
        );
        assert_eq!(
            rows.iter()
                .find(|r| r["tick_id"] == "t2")
                .unwrap()
                .get("dynamic_ns"),
            Some(&json!(null))
        );
        for (id, original, rounded) in [
            (
                "t1",
                1_599_566_412_123_456_780i64,
                1_599_566_412_123_456_800i64,
            ),
            ("t2", 1_599_566_472_000_000_000, 1_599_566_472_000_000_000),
        ] {
            let row = rows.iter().find(|r| r["tick_id"] == id).unwrap();
            assert_eq!(row["rounded_ns"], json!(rounded));
            assert_eq!(row["intact_ns"], json!(original));
        }
        for (id, distance) in [("t1", 27_876_543_220_i64), ("t2", 32_000_000_000)] {
            assert_eq!(
                rows.iter().find(|r| r["tick_id"] == id).unwrap()["distance"],
                json!(distance),
                "{phase}"
            );
        }
        let rows = demand_rows(&router, "tick_concat_ws", phase).await;
        let rows = rows.as_array().unwrap();
        assert_eq!(rows.len(), 2, "{phase}: {rows:?}");
        assert_eq!(
            rows.iter().find(|r| r["tick_id"] == json!("t1")).unwrap()["label"],
            json!("alpha,t1"),
            "{phase}"
        );
        assert_eq!(
            rows.iter().find(|r| r["tick_id"] == json!("t2")).unwrap()["label"],
            json!("t2"),
            "{phase}"
        );

        let rows = demand_rows(&router, "tick_date_part", phase).await;
        let rows = rows.as_array().unwrap();
        let t1 = rows.iter().find(|r| r["tick_id"] == json!("t1")).unwrap();
        assert_eq!(t1["qtr"], json!(3), "{phase}: {t1:?}");
        assert_eq!(t1["dow"], json!(2), "{phase}: {t1:?}");
        assert_eq!(t1["doy"], json!(252), "{phase}: {t1:?}");
        assert_eq!(t1["ms"], json!(12_123), "{phase}: {t1:?}");
        assert_eq!(t1["us"], json!(12_123_456), "{phase}: {t1:?}");
        assert_eq!(t1["ns"], json!(12_123_456_780i64), "{phase}: {t1:?}");

        let rows = demand_rows(&router, "tick_log", phase).await;
        let rows = rows.as_array().unwrap();
        let t1 = rows.iter().find(|r| r["tick_id"] == json!("t1")).unwrap();
        assert_eq!(t1["log2_val"], json!(3.0), "{phase}: {t1:?}");
        assert_eq!(t1["log10_100"], json!(2.0), "{phase}: {t1:?}");

        let rows = demand_rows(&router, "tick_const_log", phase).await;
        let rows = rows.as_array().unwrap();
        let t1 = rows.iter().find(|r| r["tick_id"] == json!("t1")).unwrap();
        assert_eq!(t1["log2_8"], json!(3.0), "{phase}: {t1:?}");
        assert_eq!(t1["log10_100"], json!(2.0), "{phase}: {t1:?}");

        let rows = demand_rows(&router, "tick_date_bin", phase).await;
        assert_eq!(rows.as_array().unwrap().len(), 2, "{phase}: {rows:?}");
        let rows = demand_rows(&router, "tick_ts_nanos", phase).await;
        assert_eq!(rows.as_array().unwrap().len(), 2, "{phase}: {rows:?}");

        let rows = demand_rows(&router, "tick_epoch", phase).await;
        let rows = rows.as_array().unwrap();
        let t2 = rows.iter().find(|r| r["tick_id"] == json!("t2")).unwrap();
        assert_eq!(t2["epoch_s"], json!(1_599_566_472.0), "{phase}: {t2:?}");

        let rows = demand_rows(&router, "tick_date_trunc_subsec", phase).await;
        assert_eq!(rows.as_array().unwrap().len(), 2, "{phase}: {rows:?}");

        let rows = demand_rows(&router, "tick_arrow_cast", phase).await;
        let rows = rows.as_array().unwrap();
        let t1 = rows.iter().find(|r| r["tick_id"] == json!("t1")).unwrap();
        assert_eq!(
            t1["ts_text"],
            json!("1599566412123456780"),
            "{phase}: {t1:?}"
        );
        assert_eq!(t1["val_f64"], json!(8.0), "{phase}: {t1:?}");

        let rows = demand_rows(&router, "tick_to_date", phase).await;
        let rows = rows.as_array().unwrap();
        assert_eq!(rows.len(), 2, "{phase}: {rows:?}");

        let rows = demand_rows(&router, "tick_typed_string_ts", phase).await;
        assert_eq!(rows.as_array().unwrap().len(), 2, "{phase}: {rows:?}");
        let rows = demand_rows(&router, "tick_cast_utf8_ts", phase).await;
        assert_eq!(rows.as_array().unwrap().len(), 2, "{phase}: {rows:?}");
        let rows = demand_rows(&router, "tick_date_bin_str", phase).await;
        assert_eq!(rows.as_array().unwrap().len(), 2, "{phase}: {rows:?}");

        let rows = demand_rows(&router, "tick_string_concat", phase).await;
        let rows = rows.as_array().unwrap();
        let t1 = rows.iter().find(|r| r["tick_id"] == json!("t1")).unwrap();
        let t2 = rows.iter().find(|r| r["tick_id"] == json!("t2")).unwrap();
        assert_eq!(t1["op_cat"], json!("alpha:t1"), "{phase}: {t1:?}");
        assert_eq!(t1["fn_cat"], json!("alpha:t1"), "{phase}: {t1:?}");
        assert!(t2["op_cat"].is_null(), "{phase}: {t2:?}");
        assert_eq!(t2["fn_cat"], json!(":t2"), "{phase}: {t2:?}");

        let rows = demand_rows(&router, "tick_cast_date", phase).await;
        let rows = rows.as_array().unwrap();
        let t1 = rows.iter().find(|r| r["tick_id"] == json!("t1")).unwrap();
        assert_eq!(t1["d_cast"], t1["d_arrow"], "{phase}: {t1:?}");
        assert_eq!(rows.len(), 2, "{phase}: {rows:?}");

        let rows = demand_rows(&router, "tick_arrow_cast_ts_ns", phase).await;
        let rows = rows.as_array().unwrap();
        let t1 = rows.iter().find(|r| r["tick_id"] == json!("t1")).unwrap();
        assert_eq!(t1["ts_ns_lit"], t1["ts_ns_long"], "{phase}: {t1:?}");
        assert_eq!(rows.len(), 2, "{phase}: {rows:?}");
    }
    let late = call_json(&router,Method::POST,"/v1/relations/ticks/ingest",json!({
        "relation_version":"v1","stream_id":"ticks_stream","partition_id":0,"start_offset_inclusive":2,
        "rows":[{"tick_id":"t0","ts_ns":1_599_566_400_000_000_001_i64,"tag":null,"val":2.0,"places":0,"amount":"-0.005"}]
    })).await;
    assert_eq!(late.0, StatusCode::CREATED, "{late:?}");
    let rows = demand_rows(&router, "tick_distance", "late").await;
    let decimals = demand_rows(&router, "tick_decimal", "late").await;
    let slices = demand_rows(&router, "tick_slice", "late").await;
    let successor = meta
        .read_standing_runtime_owner("default", "tick_slice", "tick_slice")
        .await
        .unwrap()
        .unwrap();
    let previous = slice_predecessor.unwrap();
    assert_ne!(successor.owner_id, previous.owner_id);
    assert_eq!(successor.owner_epoch, previous.owner_epoch + 1);
    let slices = slices.as_array().unwrap();
    assert_eq!(slices.len(), 3);
    assert!(
        slices.contains(&json!({"tick_id":"t0","piece":"t","prefix_text":""})),
        "{slices:?}"
    );
    assert!(slices.contains(&json!({"tick_id":"t2","piece":null,"prefix_text":null})));
    let decimals = decimals.as_array().unwrap();
    assert_eq!(decimals.len(), 3, "{decimals:?}");
    assert!(
        decimals.contains(&json!({"tick_id":"t0","cents":"-0.01"})),
        "{decimals:?}"
    );
    let current = meta
        .read_standing_runtime_owner("default", "tick_distance", "tick_distance")
        .await
        .unwrap()
        .unwrap();
    let predecessor = predecessor.unwrap();
    assert_ne!(current.owner_id, predecessor.owner_id);
    assert_eq!(current.owner_epoch, predecessor.owner_epoch + 1);
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 3, "{rows:?}");
    let late_row = rows.iter().find(|r| r["tick_id"] == "t0").unwrap();
    assert_eq!(late_row["rounded_ns"], json!(1_599_566_400_000_000_000i64));
    assert_eq!(late_row["dynamic_ns"], late_row["intact_ns"]);
    assert_eq!(late_row["intact_ns"], json!(1_599_566_400_000_000_001i64));
    assert_eq!(
        rows.iter().find(|r| r["tick_id"] == "t0").unwrap()["distance"],
        json!(39_999_999_999_i64)
    );
}

#[tokio::test]
async fn public_datafusion_scalar_view_survives_recovery() {
    check_scalar_string_recovery(ArrowPhysicalTypeV1::Utf8, "Utf8").await;
}

#[tokio::test]
async fn public_datafusion_scalar_view_utf8_view_survives_recovery() {
    check_scalar_string_recovery(ArrowPhysicalTypeV1::Utf8View, "Utf8View").await;
}
#[tokio::test]
async fn public_datafusion_scalar_view_large_utf8_survives_recovery() {
    check_scalar_string_recovery(ArrowPhysicalTypeV1::LargeUtf8, "LargeUtf8").await;
}

async fn check_scalar_string_recovery(tag_type: ArrowPhysicalTypeV1, expected: &str) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta = Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let owner = "datafusion-scalar-owner";
    let router =
        app(test_authoritative_api_state_with_store(store.clone(), owner, meta.clone()).await);
    let catalog = PublicRelationCatalogV1 {
        relation_schema: PublicRelationSchemaV1 {
            relation_id: "ticks".into(),
            relation_name: "ticks".into(),
            relation_version: "v1".into(),
            columns: vec![
                PublicRelationColumnV1 {
                    column_id: "tick_id".into(),
                    name: "tick_id".into(),
                    ordinal: 0,
                    nullable: false,
                    logical_type: VelorixLogicalTypeV1::Utf8,
                    physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                },
                PublicRelationColumnV1 {
                    column_id: "ts_ns".into(),
                    name: "ts_ns".into(),
                    ordinal: 1,
                    nullable: false,
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                },
                PublicRelationColumnV1 {
                    column_id: "tag".into(),
                    name: "tag".into(),
                    ordinal: 2,
                    nullable: true,
                    logical_type: VelorixLogicalTypeV1::Utf8,
                    physical_arrow_type: tag_type,
                },
            ],
            primary_key_column_ids: vec!["tick_id".into()],
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
        },
        adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    };
    let registered = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        json!({ "catalog": catalog }),
    )
    .await;
    assert_eq!(registered.0, StatusCode::CREATED, "{registered:?}");

    // Volatile function must fail closed with 400.
    let bad = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id": "ticks_df_bad",
            "input_relation_id": "ticks",
            "input_relation_version": "v1",
            "sql": "SELECT random() AS r FROM ticks"
        }),
    )
    .await;
    assert_eq!(bad.0, StatusCode::BAD_REQUEST, "{bad:?}");

    // LargeUtf8 + Utf8View route directly through NativeDag with physical_arrow_type metadata.
    let created = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id": "ticks_df_rest",
            "input_relation_id": "ticks",
            "input_relation_version": "v1",
            "sql": "SELECT tick_id, arrow_typeof(tag) AS tag_type, arrow_cast(tag, 'LargeUtf8') AS tag_large, arrow_cast(tag, 'Utf8View') AS tag_view, tag || ':' || tick_id AS op_cat, concat(tag, ':', tick_id) AS fn_cat, substring(tag FROM 2 FOR 2) AS middle_chars FROM ticks WHERE tick_id <> 'drop'"
        }),
    )
    .await;
    assert_eq!(created.0, StatusCode::CREATED, "{created:?}");

    let ingest1 = call_json(
        &router,
        Method::POST,
        "/v1/relations/ticks/ingest",
        json!({
            "relation_version": "v1",
            "stream_id": "ticks_stream",
            "partition_id": 0,
            "start_offset_inclusive": 0,
            "rows": [
                {"tick_id": "drop", "ts_ns": 1i64, "tag": "skip"},
                {"tick_id": "t1", "ts_ns": 2i64, "tag": "가🙂나é"}
            ]
        }),
    )
    .await;
    assert_eq!(ingest1.0, StatusCode::CREATED, "{ingest1:?}");

    let ingest2 = call_json(
        &router,
        Method::POST,
        "/v1/relations/ticks/ingest",
        json!({
            "relation_version": "v1",
            "stream_id": "ticks_stream",
            "partition_id": 0,
            "start_offset_inclusive": 2,
            "rows": [
                {"tick_id": "t2", "ts_ns": 3i64, "tag": null}
            ]
        }),
    )
    .await;
    assert_eq!(ingest2.0, StatusCode::CREATED, "{ingest2:?}");

    let mut router = router;
    let view = "ticks_df_rest";
    let mut previous = None;
    for phase in ["initial", "restored"] {
        if phase == "restored" {
            let claim = meta
                .read_standing_runtime_owner("default", view, view)
                .await
                .unwrap()
                .unwrap();
            let token = standing_runtime_owner_token_from_claim(&claim);
            meta.renew_standing_runtime_owner(token, 5000)
                .await
                .unwrap();
            previous = Some(claim);
            drop(router);
            router =
                app(
                    test_authoritative_api_state_with_store(store.clone(), owner, meta.clone())
                        .await,
                );
        }
        let rows = demand_rows(&router, "ticks_df_rest", phase).await;
        let rows = rows.as_array().unwrap();
        assert_eq!(rows.len(), 2, "{phase}: {rows:?}");
        let t1 = rows.iter().find(|r| r["tick_id"] == json!("t1")).unwrap();
        let t2 = rows.iter().find(|r| r["tick_id"] == json!("t2")).unwrap();
        assert_eq!(t1["tag_type"], json!(expected), "{phase}: {t1:?}");
        assert_eq!(t2["tag_type"], json!(expected), "{phase}: {t2:?}");
        assert_eq!(t1["tag_large"], json!("가🙂나é"), "{phase}: {t1:?}");
        assert_eq!(t1["tag_view"], json!("가🙂나é"), "{phase}: {t1:?}");
        assert_eq!(t1["op_cat"], json!("가🙂나é:t1"), "{phase}: {t1:?}");
        assert_eq!(t1["fn_cat"], json!("가🙂나é:t1"), "{phase}: {t1:?}");
        assert_eq!(t1["middle_chars"], json!("🙂나"));
        assert_eq!(t2.get("middle_chars"), Some(&json!(null)));
        assert!(t2["tag_large"].is_null(), "{phase}: {t2:?}");
        assert!(t2["tag_view"].is_null(), "{phase}: {t2:?}");
        assert!(t2["op_cat"].is_null(), "{phase}: {t2:?}");
        assert_eq!(t2["fn_cat"], json!(":t2"), "{phase}: {t2:?}");
    }

    let late = json!({
        "relation_version": "v1", "stream_id": "ticks_stream",
        "partition_id": 0, "start_offset_inclusive": 3,
        "rows": [{"tick_id": "late", "ts_ns": 0, "tag": "재시작 후"}]
    });
    let response = call_json(&router, Method::POST, "/v1/relations/ticks/ingest", late).await;
    assert_eq!(response.0, StatusCode::CREATED, "{response:?}");
    let previous = previous.unwrap();
    let pending = call_json(
        &router,
        Method::POST,
        "/v1/views/ticks_df_rest/query",
        json!({}),
    )
    .await;
    assert_eq!(pending.0, StatusCode::ACCEPTED, "{pending:?}");
    assert_eq!(
        pending.1["materialization"]["status"],
        "owner_unavailable_pending"
    );
    tokio::time::timeout(Duration::from_secs(7), async {
        while meta
            .read_standing_runtime_owner("default", view, view)
            .await
            .unwrap()
            .is_some()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("prior owner still active");
    let rows = demand_rows(&router, "ticks_df_rest", "late").await;
    let current = meta
        .read_standing_runtime_owner("default", view, view)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(previous.owner_id, current.owner_id);
    assert_eq!(previous.owner_epoch + 1, current.owner_epoch);
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 3, "{rows:?}");
    let late = rows.iter().find(|r| r["tick_id"] == "late").unwrap();
    assert_eq!(late["tag_type"], json!(expected));
    assert_eq!(late["op_cat"], json!("재시작 후:late"));
    assert_eq!(late["middle_chars"], json!("시작"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grouped_top_k_api_process_restart() {
    const CHILD: &str = "VELORIX_TOP_K_RESTART_PHASE";
    if let Ok(phase) = std::env::var(CHILD) {
        let port: u16 = std::env::var("VELORIX_TOP_K_META_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let client = meta::GrpcMetaStore::connect_with_bearer_token(
            format!("http://127.0.0.1:{port}"),
            "top-k-test-token",
        )
        .await
        .unwrap();
        let store: Arc<dyn ObjectStore> = if let Ok(port) = std::env::var("VELORIX_TOP_K_S3_PORT") {
            isolated_s3_store(&port)
        } else {
            Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(
                    std::env::var_os("VELORIX_TOP_K_OBJECTS").unwrap(),
                )
                .unwrap(),
            )
        };
        let phases: &[&str] = match phase.as_str() {
            "seed" => &["initial"],
            "resume" => &["initial", "corrected", "retried"],
            "interrupt" => &["initial", "interrupt"],
            "recover" => &["recovered", "retried"],
            "verify" => &["after_restart"],
            _ => panic!("invalid child phase"),
        };
        run_grouped_top_k(store, Arc::new(client), phase == "seed", phases).await;
        println!("verified phase {phase}");
        return;
    }

    let objects = tempfile::tempdir().unwrap();
    let cache_dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let service = meta::MetaGrpcService::with_bearer_token(
        DurableCapabilityMetaStore::new(InMemoryMetaStore::default()),
        "top-k-test-token",
    )
    .unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(meta::proto::velorix_meta_server::VelorixMetaServer::new(
                service,
            ))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                async {
                    let _ = stopped.await;
                },
            ),
    );
    let generations: &[&str] = if std::env::var_os("VELORIX_TOP_K_PROFILE").is_some() {
        &["seed", "resume", "verify"]
    } else {
        &["seed", "interrupt", "recover", "verify"]
    };
    for &phase in generations {
        let exe = std::env::current_exe().unwrap();
        let profile = std::env::var_os("VELORIX_TOP_K_PROFILE").is_some();
        let mut command = if profile && cfg!(target_os = "macos") {
            let mut time = std::process::Command::new("/usr/bin/time");
            time.arg("-l").arg(exe);
            time
        } else {
            std::process::Command::new(exe)
        };
        command.env_remove("VELORIX_TOP_K_CACHE_PATH");
        if std::env::var_os("VELORIX_TOP_K_DISABLE_CACHE").is_none() {
            command.env("VELORIX_TOP_K_CACHE_PATH", cache_dir.path());
        }
        let output = command
            .args([
                "--exact",
                "tests::native_dag_lifecycle_tests::grouped_top_k_api_process_restart",
                "--nocapture",
            ])
            .env(CHILD, phase)
            .env("VELORIX_TOP_K_OBJECTS", objects.path())
            .env("VELORIX_TOP_K_META_PORT", port.to_string())
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        if profile {
            for line in stdout
                .lines()
                .filter(|line| line.starts_with("TOPK ") || line.starts_with("DEMAND "))
            {
                println!("PROFILE {phase} {line}");
            }
            eprintln!(
                "RESOURCE {phase} {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        assert!(
            output.status.success() && stdout.contains(&format!("verified phase {phase}")),
            "{phase}: {stdout} {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    objects.close().unwrap();
    cache_dir.close().unwrap();
}

#[tokio::test]
async fn phase2_rollup_filtered_exists_except_distinct_api_and_multiview_query() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta = Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let owner = "phase2-mv-api-owner";
    let state = test_authoritative_api_state_with_store(store.clone(), owner, meta.clone()).await;
    let router = app(state.clone());

    let register_table = |name: &'static str,
                          cols: Vec<(
        &'static str,
        VelorixLogicalTypeV1,
        ArrowPhysicalTypeV1,
        bool,
        RelationSemanticRoleV1,
    )>| {
        let columns = cols
            .into_iter()
            .enumerate()
            .map(
                |(
                    ordinal,
                    (col_name, logical_type, physical_arrow_type, nullable, semantic_role),
                )| {
                    RelationColumnV1 {
                        column_id: col_name.into(),
                        name: col_name.into(),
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
            relation_id: name.into(),
            relation_name: name.into(),
            relation_version: "v1".into(),
            columns,
            primary_key_column_ids: vec![],
            weight_column_id: "weight".into(),
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
        };
        VelorixRelationCatalogV1::from_relation_schema(
            schema,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()
    };

    let sales_cat = register_table(
        "p2_sales",
        vec![
            (
                "region",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                RelationSemanticRoleV1::Value,
            ),
            (
                "cat",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                RelationSemanticRoleV1::Value,
            ),
            (
                "amount",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                true,
                RelationSemanticRoleV1::Value,
            ),
            (
                "weight",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                RelationSemanticRoleV1::Weight,
            ),
        ],
    );
    let active_cat = register_table(
        "p2_active",
        vec![
            (
                "cat",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                RelationSemanticRoleV1::Value,
            ),
            (
                "weight",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                RelationSemanticRoleV1::Weight,
            ),
        ],
    );
    for cat in [&sales_cat, &active_cat] {
        let resp = call_json(
            &router,
            Method::POST,
            "/v1/relations",
            json!({"catalog": public_catalog_fixture(cat)}),
        )
        .await;
        assert_eq!(resp.0, StatusCode::CREATED, "{resp:?}");
    }

    // Create 4 Phase 2 MVs: ROLLUP, FILTER (WHERE ...), COUNT(DISTINCT), EXISTS
    let views = [
        (
            "p2_rollup_mv",
            json!([{"relation_id": "p2_sales", "relation_version": "v1"}]),
            "SELECT region, cat, SUM(amount) AS total, COUNT(*) AS cnt FROM p2_sales GROUP BY ROLLUP(region, cat)",
        ),
        (
            "p2_filtered_mv",
            json!([{"relation_id": "p2_sales", "relation_version": "v1"}]),
            "SELECT region, SUM(amount) FILTER (WHERE cat = 'a') AS a_sum FROM p2_sales GROUP BY region",
        ),
        (
            "p2_distinct_mv",
            json!([{"relation_id": "p2_sales", "relation_version": "v1"}]),
            "SELECT region, COUNT(DISTINCT cat) AS distinct_cats FROM p2_sales GROUP BY region",
        ),
        (
            "p2_exists_mv",
            json!([
                {"relation_id": "p2_sales", "relation_version": "v1"},
                {"relation_id": "p2_active", "relation_version": "v1"}
            ]),
            "SELECT s.region, s.cat, s.amount FROM p2_sales s WHERE EXISTS (SELECT 1 FROM p2_active a WHERE a.cat = s.cat)",
        ),
    ];
    for (view_id, refs, sql) in views {
        let resp = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id": view_id,
                "input_relation_refs": refs,
                "sql": sql,
                "response_formats": ["json"]
            }),
        )
        .await;
        assert_eq!(resp.0, StatusCode::CREATED, "{view_id}: {resp:?}");
    }

    // Initial ingest
    let ingest_sales = call_json(
        &router,
        Method::POST,
        "/v1/relations/p2_sales/ingest",
        json!({
            "relation_version": "v1",
            "stream_id": "s1",
            "partition_id": 0,
            "start_offset_inclusive": 0,
            "rows": [
                {"region": "east", "cat": "a", "amount": 10},
                {"region": "east", "cat": "b", "amount": 20},
                {"region": "west", "cat": "a", "amount": 30}
            ]
        }),
    )
    .await;
    assert_eq!(ingest_sales.0, StatusCode::CREATED, "{ingest_sales:?}");
    let ingest_active = call_json(
        &router,
        Method::POST,
        "/v1/relations/p2_active/ingest",
        json!({
            "relation_version": "v1",
            "stream_id": "a1",
            "partition_id": 0,
            "start_offset_inclusive": 0,
            "rows": [{"cat": "a"}]
        }),
    )
    .await;
    assert_eq!(ingest_active.0, StatusCode::CREATED, "{ingest_active:?}");

    let rollup_rows = demand_rows(&router, "p2_rollup_mv", "initial").await;
    assert_eq!(rollup_rows.as_array().unwrap().len(), 6, "{rollup_rows:?}");
    let filtered_rows = demand_rows(&router, "p2_filtered_mv", "initial").await;
    assert_eq!(
        filtered_rows.as_array().unwrap().len(),
        2,
        "{filtered_rows:?}"
    );
    let distinct_rows = demand_rows(&router, "p2_distinct_mv", "initial").await;
    assert_eq!(
        distinct_rows.as_array().unwrap().len(),
        2,
        "{distinct_rows:?}"
    );
    let exists_rows = demand_rows(&router, "p2_exists_mv", "initial").await;
    assert_eq!(exists_rows.as_array().unwrap().len(), 2, "{exists_rows:?}");

    // Multi-view query across admitted MVs via POST /v1/query
    let mv_query = call_json(
        &router,
        Method::POST,
        "/v1/query",
        json!({
            "sql": "SELECT f.region, f.a_sum, d.distinct_cats, r.total AS grand_total \
                    FROM p2_filtered_mv f \
                    JOIN p2_distinct_mv d ON d.region = f.region \
                    JOIN p2_rollup_mv r ON r.region = f.region AND r.cat IS NULL \
                    ORDER BY f.region"
        }),
    )
    .await;
    assert_eq!(mv_query.0, StatusCode::OK, "{mv_query:?}");
    assert_eq!(
        mv_query.1["rows"],
        json!([
            {"region": "east", "a_sum": 10, "distinct_cats": 2, "grand_total": 30},
            {"region": "west", "a_sum": 30, "distinct_cats": 1, "grand_total": 30}
        ])
    );

    // Restart with fresh API state over same store/meta after shortening the
    // old lease via its normal token renewal API and waiting for real expiry.
    for view_id in [
        "p2_rollup_mv",
        "p2_filtered_mv",
        "p2_distinct_mv",
        "p2_exists_mv",
    ] {
        let active = read_test_active_view(&state, view_id).await.unwrap();
        let identity = active_standing_runtime_identity(&active).unwrap().clone();
        if let Some(claim) = meta
            .read_standing_runtime_owner(&identity.tenant_id, &identity.program_id, view_id)
            .await
            .unwrap()
        {
            let _renewed = meta
                .renew_standing_runtime_owner(standing_runtime_owner_token_from_claim(&claim), 1)
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                while meta
                    .read_standing_runtime_owner(&identity.tenant_id, &identity.program_id, view_id)
                    .await
                    .unwrap()
                    .is_some()
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("standing runtime owner did not expire before timeout");
        }
    }
    drop(router);
    drop(state);
    let restarted = test_authoritative_api_state_with_store(store, owner, meta).await;
    let router = app(restarted);
    let ingest_active_2 = call_json(
        &router,
        Method::POST,
        "/v1/relations/p2_active/ingest",
        json!({
            "relation_version": "v1",
            "stream_id": "a1",
            "partition_id": 0,
            "start_offset_inclusive": 1,
            "rows": [{"cat": "b"}]
        }),
    )
    .await;
    assert_eq!(
        ingest_active_2.0,
        StatusCode::CREATED,
        "{ingest_active_2:?}"
    );
    let exists_after = demand_rows(&router, "p2_exists_mv", "after restart").await;
    assert_eq!(
        exists_after.as_array().unwrap().len(),
        3,
        "{exists_after:?}"
    );
}
