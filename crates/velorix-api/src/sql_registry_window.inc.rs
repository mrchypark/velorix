// All eight admitted TUMBLE variants have the same two-minute semantics.
// Compute [start, end) from the input timestamps, not the admitted plan or
// Velorix's window assignment, and publish only buckets closed by this frontier.
fn registry_closed_window_rows(orders: &[Order], watermark_seconds: i64) -> Vec<Value> {
    use arrow::array::{AsArray, StringArray};
    use arrow::datatypes::{DataType, TimeUnit, TimestampNanosecondType};

    const WIDTH: i64 = 120_000_000_000;
    let times = arrow::compute::cast(
        &StringArray::from_iter_values(orders.iter().map(|order| order.3)),
        &DataType::Timestamp(TimeUnit::Nanosecond, None),
    )
    .unwrap();
    assert_eq!(times.null_count(), 0);
    let times = times.as_primitive::<TimestampNanosecondType>();
    let mut totals = std::collections::BTreeMap::new();
    for (index, &(_, customer, amount, _)) in orders.iter().enumerate() {
        let start = times.value(index).div_euclid(WIDTH) * WIDTH;
        if start + WIDTH <= watermark_seconds * 1_000_000_000 {
            *totals.entry((customer, start)).or_insert(0_i64) += amount;
        }
    }
    totals
        .into_iter()
        .map(|((customer, start), total)| {
            json!({"customer_id":customer, "window_start":start, "total":total})
        })
        .collect()
}

async fn check_registry_window_rows(
    case: &PublicSqlCase,
    router: &Router,
    phase: &str,
    orders: &[Order],
    watermark_seconds: i64,
    previous: &[Value],
) -> Vec<Value> {
    let expected = match case.feature_family.as_str() {
        "fixed_window" => registry_closed_window_rows(orders, watermark_seconds),
        "ranking" => {
            let rows = expected_registry_rows(&case.sql, orders, CUSTOMERS).await;
            // A new/removed order alone must not satisfy the ranking exercise.
            if !previous.is_empty() {
                assert!(
                    previous.iter().any(|old| rows.iter().any(|new| {
                        old["order_id"] == new["order_id"] && old["rank"] != new["rank"]
                    })),
                    "{case} [{phase}] no surviving order changed rank"
                );
            }
            rows
        }
        _ => panic!("unexpected window case: {case}"),
    };
    case.assert_rows(router, phase, &expected).await;
    expected
}

async fn check_registry_window_frontier(
    case: &PublicSqlCase,
    state: &ApiState,
    phase: &str,
    watermark_seconds: i64,
) {
    let active = read_test_active_view(state, VIEW).await.unwrap();
    assert_eq!(active.spec.sql, case.sql, "{case} [{phase}] stored SQL");
    let identity = active_standing_runtime_identity(&active).unwrap();
    let header = read_latest_standing_runtime_checkpoint_header(state, identity, VIEW)
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("{case} [{phase}] missing checkpoint"));
    let frontiers = &header.checkpoint.input_event_time_frontiers;
    let [frontier] = frontiers.as_slice() else {
        panic!("{case} [{phase}] expected one orders frontier: {frontiers:?}");
    };
    assert!(
        frontier.relation_id == "orders"
            && frontier.relation_version == "v1"
            && frontier.stream_id == "orders"
            && frontier.partition_id == 0
            && frontier.event_time_column_id == "event_time"
            && frontier.max_observed_event_time_ns == watermark_seconds * 1_000_000_000
            && frontier.watermark_ns == frontier.max_observed_event_time_ns,
        "{case} [{phase}] incorrect frontier: {frontier:?}"
    );
}

async fn verify_window_registry_case(record: &RegistryCase) {
    let case = &record.case;
    let ranking = case.feature_family == "ranking";
    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
        Arc::new(InMemory::new()),
        counts.clone(),
    ));
    let (state, raw_meta) =
        test_api_state_with_in_memory_meta(store.clone(), "registry-window", false).await;
    let meta = Arc::clone(state.meta_store.as_ref().unwrap());
    let owner = state.owner_id.clone();
    let state = state.with_experimental_advanced_view_features(false);
    let router = app(state.clone());
    let fields = [
        "order_id",
        "customer_id",
        "product_id",
        "amount",
        "event_time",
    ];
    case.create(
        &router,
        "register orders",
        "/v1/relations",
        registration("orders", &fields),
    )
    .await;
    let catalog = read_relation_catalog(&state, "orders", "v1").await.unwrap();
    let schema = catalog_input_relation_schema(&catalog).unwrap();
    assert_eq!(
        catalog.relation_schema.event_time_column_id.as_deref(),
        Some("event_time"),
        "{case}"
    );
    assert_eq!(schema.primary_key, ["order_id"], "{case}");
    assert_eq!(schema.columns.len(), fields.len(), "{case}");
    for (column, name) in schema.columns.iter().zip(fields) {
        let expected = match name {
            "event_time" => SqlDataType::Timestamp { timezone: None },
            "amount" => SqlDataType::Int64,
            _ => SqlDataType::Utf8,
        };
        assert_eq!(column.name, name, "{case}");
        assert_eq!(column.data_type, expected, "{case}");
        assert!(!column.nullable, "{case}: {name}");
    }

    let request = json!({
        "view_id":VIEW, "sql":case.sql,
        "input_relation_refs":[{"relation_id":"orders","relation_version":"v1"}]
    });
    if ranking || case.case_id == "sql_window.032" {
        let expected_error = if ranking {
            "analytic window SQL is experimental and disabled for the public 1.0 API".to_owned()
        } else {
            // REST collapses unsupported shapes into one error. Pin the precise
            // planner diagnostic against the very same SQL and registered input.
            let error = validate_supported_tumbling_window_sql(&case.sql, &catalog).unwrap_err();
            assert!(
                matches!(&error, ViewPlanError::UnsupportedShape { reason }
                    if reason == "tumble interval quantity must be positive"),
                "{case}: {error}"
            );
            format!("unsupported view SQL for materialized runtime `{VIEW}`")
        };
        let (status, body) = call_json(&router, Method::POST, "/v1/views", request.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{case}: {body}");
        assert_eq!(body["error"], expected_error, "{case}: {body}");
        assert!(
            list_test_active_views(&state).await.unwrap().is_empty(),
            "{case}"
        );
        assert!(
            meta.read_view_bootstrap("default", VIEW, VIEW)
                .await
                .unwrap()
                .is_none(),
            "{case}"
        );
        assert!(
            meta.read_standing_runtime_checkpoint("default", VIEW, VIEW)
                .await
                .unwrap()
                .is_none(),
            "{case}"
        );
        if !ranking {
            return;
        }
    }
    drop(router);
    let state = state.with_experimental_advanced_view_features(ranking);
    let router = app(state.clone());
    case.create(&router, "declare", "/v1/views", request).await;
    let active = read_test_active_view(&state, VIEW).await.unwrap();
    assert_eq!(active.spec.sql, case.sql, "{case}");
    assert_eq!(active.spec.input_relations, [schema], "{case}");
    if !ranking {
        let binding = active.runtime.as_ref().unwrap();
        let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan } =
            &binding.logical_plan.as_ref().unwrap().execution
        else {
            panic!("{case}: expected TUMBLE");
        };
        assert_eq!(plan.event_time_column_id, "event_time", "{case}");
        assert_eq!(plan.window_size_ns, 120_000_000_000, "{case}");
        assert_eq!(
            plan.late_row_policy,
            Some(LateRowPolicy::CorrectWithinHorizon {
                horizon_ns: 120_000_000_000
            }),
            "{case}"
        );
    }

    // 119s closes in the first bucket; 120s and 121s must survive recovery
    // unpublished. The equal amounts exercise order_id as a tie breaker.
    let mut orders = vec![
        ("o1", "c1", 80, "1970-01-01T00:01:59Z"),
        ("o2", "c1", 50, "1970-01-01T00:02:00Z"),
        ("o3", "c1", 60, "1970-01-01T00:02:01Z"),
        ("o4", "c1", 80, "1970-01-01T00:00:20Z"),
        ("o5", "c2", 25, "1970-01-01T00:01:58Z"),
        ("o6", "c2", 65, "1970-01-01T00:02:00Z"),
    ];
    let rows = orders.iter().copied().map(order_row).collect();
    case.create(
        &router,
        "initial",
        INGEST,
        order_batch(0, 121, Value::Array(rows)),
    )
    .await;
    let initial = check_registry_window_rows(case, &router, "initial", &orders, 121, &[]).await;
    check_registry_window_frontier(case, &state, "initial", 121).await;

    // o7 belongs to p1 and c1, between 60 and 80 in both partitions. Both
    // mutations revise the already published first window without advancing time.
    let late = ("o7", "c1", 70, "1970-01-01T00:01:59Z");
    case.create(
        &router,
        "late",
        INGEST,
        order_batch(orders.len(), 121, json!([order_row(late)])),
    )
    .await;
    orders.push(late);
    let late_rows = check_registry_window_rows(case, &router, "late", &orders, 121, &initial).await;

    let corrected = (late.0, late.1, 40, late.3);
    let offset = orders.len();
    let update = order_batch(
        offset,
        121,
        json!([{"operation":"update", "before":order_row(late), "after":order_row(corrected)}]),
    );
    let result = case
        .create(&router, "correction", INGEST, update.clone())
        .await;
    let next = offset + 2;
    assert_eq!(
        result["batches"][0]["descriptor"]["end_offset_exclusive"], next,
        "{case} [correction]: {result}"
    );
    *orders.last_mut().unwrap() = corrected;
    let expected =
        check_registry_window_rows(case, &router, "correction", &orders, 121, &late_rows).await;
    check_registry_window_frontier(case, &state, "correction", 121).await;
    let checkpoint = case.checkpoint(meta.as_ref(), "correction").await;
    let (status, retry) = call_json(&router, Method::POST, INGEST, update).await;
    assert_eq!(status, StatusCode::OK, "{case} [retry]: {retry}");
    assert_eq!(retry["outcome"], "duplicate", "{case} [retry]: {retry}");
    case.assert_rows(&router, "retry", &expected).await;
    assert_eq!(
        case.checkpoint(meta.as_ref(), "retry").await,
        checkpoint,
        "{case}"
    );

    drop(router);
    drop(state);
    raw_meta
        .set_partition_authority_clock_for_test(60_000)
        .await;
    counts.clear();
    let restored =
        restart_test_api_state_with_store(meta.clone(), owner, store, "window-restart", true)
            .await
            .with_experimental_advanced_view_features(ranking);
    let restored_count = restored
        .restore_standing_program_runtimes_from_active_views()
        .await
        .unwrap();
    assert_eq!(restored_count, 1, "{case}");
    let reopened = read_test_active_view(&restored, VIEW).await.unwrap();
    assert_eq!(reopened.spec, active.spec, "{case} [restore]");
    assert_eq!(reopened.runtime, active.runtime, "{case} [restore]");
    let router = app(restored.clone());
    case.assert_rows(&router, "restore", &expected).await;
    // Check before explicitly reading any checkpoint header on the new state.
    assert!(
        counts
            .get_object_bytes()
            .iter()
            .any(|(path, bytes)| { path == &checkpoint.checkpoint_key && *bytes > 0 }),
        "{case} [restore] did not read {}",
        checkpoint.checkpoint_key
    );
    check_registry_window_frontier(case, &restored, "restore", 121).await;

    let more = [
        ("o8", "c1", 75, "1970-01-01T00:03:59Z"),
        ("o9", "c2", 55, "1970-01-01T00:04:00Z"),
    ];
    case.create(
        &router,
        "after restore",
        INGEST,
        order_batch(next, 240, json!(more.map(order_row))),
    )
    .await;
    orders.extend(more);
    check_registry_window_rows(case, &router, "after restore", &orders, 240, &expected).await;
    check_registry_window_frontier(case, &restored, "after restore", 240).await;
    let published = case.checkpoint(meta.as_ref(), "after restore").await;
    assert!(published.logical_epoch > checkpoint.logical_epoch, "{case}");
}
