use super::*;

#[tokio::test]
async fn public_source_free_array_pages_survive_reader_restart() {
    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
        Arc::new(InMemory::new()),
        counts.clone(),
    ));
    let state = test_public_api_state_with_store(store.clone(), "array-writer", false)
        .await
        .with_inline_small_checkpoint_artifacts(false);
    let meta = Arc::clone(state.meta_store.as_ref().unwrap());
    let router = app(state.clone());
    let view = "array_literals";
    let path = format!("/v1/views/{view}/query");
    let sql = "SELECT [1, NULL, 3] AS items, array_append([1, 2], 3) AS appended,
               array_remove([1], 1) AS emptied, CAST(NULL AS BIGINT[]) AS absent";
    let (status, body) = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({"view_id":view, "sql":sql, "response_formats":["json","arrow"]}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let mut active = read_test_active_view(&state, view).await.unwrap();
    assert!(view_admission::is_verified_source_free_plan(&active));
    let output = &active.spec.output_relations[0];
    let expected = velorix_core::view_plan::build_source_free_df_projection(sql, output).unwrap();
    assert_eq!(
        active.runtime.as_ref().unwrap().logical_plan.as_ref(),
        Some(&expected)
    );
    // A valid plan for the original output is not proof for a different binding.
    active.spec.output_relations[0].schema_fingerprint.push('0');
    assert!(!view_admission::is_verified_source_free_plan(&active));
    assert!(meta
        .read_standing_runtime_checkpoint("default", view, view)
        .await
        .unwrap()
        .is_none());

    let rows = json!([{"items":[1,null,3], "appended":[1,2,3], "emptied":[], "absent":null}]);
    let (status, body) = call_json(&router, Method::POST, &path, json!({"max_rows":1})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["rows"], rows);
    let pointer = meta
        .read_standing_runtime_checkpoint("default", view, view)
        .await
        .unwrap()
        .unwrap();
    assert!(pointer.no_input_cut.is_some());
    drop(router);
    drop(state);

    let reader = restart_test_api_state_with_store(
        meta.clone(),
        "array-reader".into(),
        store,
        "array-reader",
        false,
    )
    .await;
    let router = app(reader);
    counts.clear();
    let (status, body) = call_json(&router, Method::POST, &path, json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["rows"], rows);
    assert!(counts
        .get_paths()
        .iter()
        .any(|path| path.starts_with("v1/standing-runtime-output-pages/")));
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(&path)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "application/vnd.apache.arrow.stream")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let reader =
        arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
    let list = DataType::new_list(DataType::Int64, true);
    for field in reader.schema().fields() {
        assert_eq!(field.data_type(), &list, "{}", field.name());
    }
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(json!(record_batches_to_json_rows(&batches).unwrap()), rows);

    let (status, body) = call_json(
        &router,
        Method::POST,
        &path,
        json!({"sql":"SELECT array_length(items) AS n, array_position(items, 3) AS pos
                     FROM array_literals ORDER BY n"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["rows"], json!([{"n":3,"pos":3}]));
    assert_eq!(
        meta.read_standing_runtime_checkpoint("default", view, view)
            .await
            .unwrap(),
        Some(pointer)
    );
}

const NUMERIC_REPLACEMENT_SQL: &str = "SELECT
    array_replace([3, NULL, NULL], NULL, 5) AS first_match,
    array_replace_n([7, 1, 7, 7], 7, -2, 2) AS two_matches,
    list_replace_all([7, 1, 7, 7], 7, -2) AS all_matches";

#[tokio::test]
async fn public_source_free_numeric_replacement_survives_reader_restart() {
    let schema = check_source_free_projection_restart(
        ProjectionPlan::DataFusion,
        "numeric_replacement",
        NUMERIC_REPLACEMENT_SQL,
        json!([{
            "first_match": [3, 5, null],
            "two_matches": [-2, 1, -2, 7],
            "all_matches": [-2, 1, -2, -2]
        }]),
    )
    .await;
    let list = DataType::new_list(DataType::Int64, true);
    for name in ["first_match", "two_matches", "all_matches"] {
        assert_eq!(schema.field_with_name(name).unwrap().data_type(), &list);
    }
}

#[tokio::test]
async fn public_source_free_large_lists_survive_reader_restart() {
    let sql = "SELECT
        array_slice(arrow_cast(['a', NULL, '한', 'd'], 'LargeList(Utf8)'), 2, 3) AS letters,
        arrow_cast([[1, NULL], [3]], 'LargeList(List(Int64))') AS groups_of_ids,
        arrow_typeof(arrow_cast(['a'], 'LargeList(Utf8)')) AS physical_type";
    let schema = check_source_free_projection_restart(
        ProjectionPlan::DataFusion,
        "large_list_results",
        sql,
        json!([{
            "letters": [null, "한"], "groups_of_ids": [[1, null], [3]],
            "physical_type": "LargeList(Utf8)"
        }]),
    )
    .await;
    // SQL sees the physical offsets; the published Arrow page uses List at every depth.
    let list = |ty| DataType::new_list(ty, true);
    for (name, expected) in [
        ("letters", list(DataType::Utf8)),
        ("groups_of_ids", list(list(DataType::Int64))),
        ("physical_type", DataType::Utf8),
    ] {
        assert_eq!(schema.field_with_name(name).unwrap().data_type(), &expected);
    }
}

#[tokio::test]
async fn public_source_free_replacement_rejects_unreferenced_explicit_input() {
    let state =
        test_public_api_state_with_store(Arc::new(InMemory::new()), "array-binding", false).await;
    let router = app(state.clone());
    let catalog = public_catalog_fixture(&generic_adapter_catalog(test_scores_catalog()));
    let (status, body) = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        json!({"catalog":catalog}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let view = "replacement_with_input";
    let (status, body) = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id": view, "sql": NUMERIC_REPLACEMENT_SQL,
            "input_relation_id": catalog.relation_schema.relation_id,
            "input_relation_version": catalog.relation_schema.relation_version
        }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(list_test_active_views(&state).await.unwrap().is_empty());
    assert!(state
        .meta_store
        .as_ref()
        .unwrap()
        .read_standing_runtime_checkpoint("default", view, view)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn public_source_free_array_functions_with_scalar_output() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let state = test_public_api_state_with_store(store, "array-scalar", false).await;
    let router = app(state.clone());
    let view = "array_scalars";
    let sql = "SELECT array_length([1, NULL, 3]) AS n, array_position([1, 2, 2], 2) AS pos";
    let (status, body) = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({"view_id":view, "sql":sql}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let active = read_test_active_view(&state, view).await.unwrap();
    assert!(view_admission::is_verified_source_free_plan(&active));
    let rows = native_dag_lifecycle_tests::demand_rows(&router, view, "scalar output").await;
    assert_eq!(rows, json!([{"n":3,"pos":2}]));
}

#[tokio::test]
async fn public_source_free_scalar_df_projection_survives_reader_restart() {
    let sql = "SELECT date_part('year', CAST('2020-01-01' AS DATE)) AS y,
                      find_in_set('b', 'a,b,c') AS pos, trunc(1.25, 1) AS t";
    check_source_free_projection_restart(
        ProjectionPlan::DataFusion,
        "scalar_df_projection",
        sql,
        json!([{"y":2020,"pos":2,"t":1.2}]),
    )
    .await;
}

#[tokio::test]
async fn public_source_free_similar_to_literal_dot_survives_reader_restart() {
    // A dot matches itself, not an arbitrary character, even under negation.
    let sql = "SELECT 'a.' SIMILAR TO 'a.' AS dot_match,
                      'ab' SIMILAR TO 'a.' AS other_match,
                      'a.' NOT SIMILAR TO 'a.' AS dot_negated,
                      'ab' NOT SIMILAR TO 'a.' AS other_negated";
    let schema = check_source_free_projection_restart(
        ProjectionPlan::DataFusion,
        "similar_literal_dot",
        sql,
        json!([{
            "dot_match": true, "other_match": false,
            "dot_negated": false, "other_negated": true
        }]),
    )
    .await;
    for field in schema.fields() {
        assert_eq!(field.data_type(), &DataType::Boolean, "{}", field.name());
    }
}

#[tokio::test]
async fn public_source_free_regexp_literals_survive_reader_restart() {
    // DF56: regexp_count.slt:11, regexp_instr.slt:8, regexp_like.slt:72, :92 and :432.
    // These are standalone expressions, not a replay of the SLT setup.
    let sql = "SELECT regexp_count('123123123123123', '(12)3') AS match_count,
                      regexp_instr('123123123123123', '(12)3') AS first_position,
                      regexp_like('foobarbequebaz', '') AS empty_pattern,
                      regexp_like('foobarbequebaz', '(ba3r)(bequ34e)') AS no_match,
                      regexp_like(NULL, 'a(b') AS null_subject";
    let schema = check_source_free_projection_restart(
        ProjectionPlan::DataFusion,
        "regexp_literals",
        sql,
        json!([{
            "match_count": 5, "first_position": 1,
            "empty_pattern": true, "no_match": false, "null_subject": null
        }]),
    )
    .await;
    for name in ["match_count", "first_position"] {
        let field = schema.field_with_name(name).unwrap();
        assert!(field.data_type().is_integer(), "{field:?}");
    }
    for name in ["empty_pattern", "no_match", "null_subject"] {
        let field = schema.field_with_name(name).unwrap();
        assert_eq!(field.data_type(), &DataType::Boolean, "{name}");
    }
}

#[tokio::test]
async fn public_source_free_null_percentile_constant_survives_reader_restart() {
    let sql = "SELECT percentile_cont(NULL, 0.5) AS v,
                      arrow_typeof(percentile_cont(NULL, 0.5)) AS t";
    let schema = check_source_free_projection_restart(
        ProjectionPlan::Constant,
        "null_percentile",
        sql,
        json!([{"v": null, "t": "Null"}]),
    )
    .await;
    // A nullable Float64 would also serialize as JSON null.
    let value = schema.field_with_name("v").unwrap();
    assert_eq!(value.data_type(), &DataType::Null);
    assert!(value.is_nullable());
    assert_eq!(
        schema.field_with_name("t").unwrap().data_type(),
        &DataType::Utf8
    );
}

#[tokio::test]
async fn public_source_free_regexp_preflight_honors_registered_factory() {
    struct RejectProjection;
    impl StandingProgramRuntimeFactory for RejectProjection {
        fn create(
            &self,
            _: &StandingProgramIdentity,
        ) -> Result<Box<dyn StandingProgramRuntime + Send>, String> {
            panic!("preflight must supply the bound plan")
        }

        fn create_with_catalogs_plan_and_spec(
            &self,
            _: &StandingProgramIdentity,
            catalogs: &[VelorixRelationCatalogV1],
            plan: &VelorixLogicalViewPlanV1,
            spec: &StandingViewSpec,
            inputs: &[RelationSchema],
            outputs: &[RelationSchema],
        ) -> Result<Box<dyn StandingProgramRuntime + Send>, String> {
            assert!(catalogs.is_empty() && inputs.is_empty());
            assert_eq!(plan.view_sql, spec.sql);
            assert_eq!(outputs, spec.output_relations.as_slice());
            Err("registered factory rejected projection".into())
        }

        fn restore(
            &self,
            _: RuntimeCheckpoint,
        ) -> Result<Box<dyn StandingProgramRuntime + Send>, String> {
            panic!("preflight must not restore")
        }
    }

    use worker_role::ServiceRole;
    for role in [ServiceRole::All, ServiceRole::Worker] {
        let state =
            test_public_api_state_with_store(Arc::new(InMemory::new()), "reject-projection", false)
                .await
                .with_service_role(role, Vec::new(), 1)
                .unwrap();
        state.register_standing_program_runtime_factory(
            MATERIALIZED_VIEW_RUNTIME_NAME,
            RejectProjection,
        );
        let view = "reject_projection";
        let request = Json(
            serde_json::from_value(json!({
                "view_id": view, "sql": "SELECT regexp_count('abcabc', 'abc') AS n"
            }))
            .unwrap(),
        );
        let result = if role == ServiceRole::Worker {
            worker_role::declare(State(state.clone()), request).await
        } else {
            view_admission::create_view(State(state.clone()), request).await
        };
        let error = result.unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.message, "registered factory rejected projection");
        assert!(list_test_active_views(&state).await.unwrap().is_empty());
        let meta = state.meta_store.as_ref().unwrap();
        assert!(meta
            .read_view_bootstrap("default", view, view)
            .await
            .unwrap()
            .is_none());
        assert!(meta
            .read_standing_runtime_checkpoint("default", view, view)
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn public_source_free_invalid_patterns_and_percentiles_fail_before_publication() {
    let state =
        test_public_api_state_with_store(Arc::new(InMemory::new()), "literal-rejected", false)
            .await;
    let meta = state.meta_store.as_ref().unwrap();
    let router = app(state.clone());
    for (index, (sql, diagnostic)) in [
        ("SELECT 'a.' SIMILAR TO missing_pattern AS v", None),
        ("SELECT 'a.' SIMILAR TO 'a[.]' AS v", None),
        ("SELECT 'ab' NOT SIMILAR TO 'a.' ESCAPE '!' AS v", None),
        (
            "SELECT regexp_count('abc', 'a(b') AS v",
            Some("unclosed group"),
        ),
        (
            "SELECT regexp_instr('abc', 'a(b') AS v",
            Some("unclosed group"),
        ),
        (
            "SELECT regexp_like('abc', 'a(b') AS v",
            Some("unclosed group"),
        ),
        (
            "SELECT regexp_count('abc', 'a') AS n, regexp_like('abc', lower('A')) AS v",
            None,
        ),
        ("SELECT percentile_cont(NULL) AS v", None),
        ("SELECT percentile_cont(NULL, 1.5) AS v", None),
        (
            "SELECT regexp_count('abc', 'a', 1, 'g') AS v",
            Some("does not support the \"global\" option"),
        ),
        (
            "SELECT regexp_instr('abc', 'a', 1, 0) AS v",
            Some("N must be 1 or greater"),
        ),
        (
            "SELECT regexp_like(NULL, 'a(b') AS n, regexp_like('abc', 'a', 'z') AS v",
            Some("unrecognized flag"),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let view = format!("literal_rejected_{index}");
        let (status, body) = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({"view_id":view, "sql":sql}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{sql}: {body}");
        if let Some(expected) = diagnostic {
            let message = body["error"].as_str().expect("DF56 error message");
            assert!(message.contains(expected), "{sql}: {body}");
        }
        assert!(
            meta.read_view_bootstrap("default", &view, &view)
                .await
                .unwrap()
                .is_none(),
            "{sql}"
        );
        assert!(
            meta.read_standing_runtime_checkpoint("default", &view, &view)
                .await
                .unwrap()
                .is_none(),
            "{sql}"
        );
    }
    assert!(list_test_active_views(&state).await.unwrap().is_empty());
}

#[tokio::test]
async fn public_source_free_time_extraction_survives_reader_restart() {
    // DF56 datetime/date_part.slt: subsecond parts include whole seconds.
    // Use both SQL spellings and check widening *after* the Arrow time cast.
    let sql = "SELECT
        date_part('hour', arrow_cast('23:32:50'::time, 'Time32(Second)')) AS hour_s,
        extract(minute from arrow_cast('23:32:50'::time, 'Time32(Second)')) AS minute_s,
        extract(nanosecond from arrow_cast('23:32:50'::time, 'Time32(Second)')) AS nanos_s,
        date_part('millisecond', arrow_cast('23:32:50.123'::time, 'Time32(Millisecond)')) AS millis_ms,
        extract(microsecond from arrow_cast('23:32:50.123456789'::time, 'Time32(Millisecond)')) AS micros_ms,
        date_part('microsecond', arrow_cast('23:32:50.123456'::time, 'Time64(Microsecond)')) AS micros_us,
        extract(nanosecond from arrow_cast('23:32:50.123456'::time, 'Time64(Microsecond)')) AS nanos_us,
        extract(second from arrow_cast('23:32:50.123456789'::time, 'Time64(Nanosecond)')) AS second_ns,
        date_part('nanosecond', arrow_cast('23:32:50.123456789'::time, 'Time64(Nanosecond)')) AS nanos_ns,
        date_part('epoch', arrow_cast('23:32:50'::time, 'Time32(Second)')) AS epoch_s,
        extract(epoch from arrow_cast('23:32:50.125'::time, 'Time32(Millisecond)')) AS epoch_ms,
        date_part('minute', arrow_cast(NULL::time, 'Time64(Microsecond)')) AS absent,
        extract(hour from arrow_cast('00:00:00'::time, 'Time32(Second)')) AS midnight,
        date_part('nanosecond', arrow_cast('23:59:59.999999999'::time, 'Time64(Nanosecond)')) AS last_ns";
    let rows = json!([{
        "hour_s": 23, "minute_s": 32, "nanos_s": 50_000_000_000_i64,
        "millis_ms": 50_123, "micros_ms": 50_123_000,
        "micros_us": 50_123_456, "nanos_us": 50_123_456_000_i64,
        "second_ns": 50, "nanos_ns": 50_123_456_789_i64,
        "epoch_s": 84_770.0, "epoch_ms": 84_770.125,
        "absent": null, "midnight": 0, "last_ns": 59_999_999_999_i64
    }]);
    let schema =
        check_source_free_projection_restart(ProjectionPlan::DataFusion, "time_parts", sql, rows)
            .await;
    for (field, ty) in [
        ("hour_s", DataType::Int32),
        ("minute_s", DataType::Int32),
        ("nanos_s", DataType::Int64),
        ("millis_ms", DataType::Int32),
        ("micros_ms", DataType::Int32),
        ("micros_us", DataType::Int32),
        ("nanos_us", DataType::Int64),
        ("second_ns", DataType::Int32),
        ("nanos_ns", DataType::Int64),
        ("epoch_s", DataType::Float64),
        ("epoch_ms", DataType::Float64),
        ("absent", DataType::Int32),
        ("midnight", DataType::Int32),
        ("last_ns", DataType::Int64),
    ] {
        assert_eq!(
            schema.field_with_name(field).unwrap().data_type(),
            &ty,
            "{field}"
        );
    }
}

// Projections without ORDER BY publish bags, including duplicate rows.
fn projection_bag(mut rows: Value) -> Value {
    rows.as_array_mut()
        .unwrap()
        .sort_by_cached_key(Value::to_string);
    rows
}

enum ProjectionPlan {
    DataFusion,
    Constant,
}

async fn check_source_free_projection_restart(
    plan: ProjectionPlan,
    view: &str,
    sql: &str,
    rows: Value,
) -> arrow::datatypes::SchemaRef {
    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
        Arc::new(InMemory::new()),
        counts.clone(),
    ));
    let state = test_public_api_state_with_store(store.clone(), "scalar-writer", false)
        .await
        .with_inline_small_checkpoint_artifacts(false);
    let meta = Arc::clone(state.meta_store.as_ref().unwrap());
    let router = app(state.clone());
    let (status, body) = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({"view_id":view, "sql":sql, "response_formats":["json","arrow"]}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let active = read_test_active_view(&state, view).await.unwrap();
    assert!(active.spec.input_relations.is_empty());
    assert!(view_admission::is_verified_source_free_plan(&active));
    let logical = active
        .runtime
        .as_ref()
        .unwrap()
        .logical_plan
        .as_ref()
        .unwrap();
    match plan {
        ProjectionPlan::DataFusion => {
            let output = &active.spec.output_relations[0];
            let expected =
                velorix_core::view_plan::build_source_free_df_projection(sql, output).unwrap();
            assert_eq!(logical, &expected);
        }
        ProjectionPlan::Constant => assert!(matches!(
            &logical.execution,
            velorix_core::view_plan::VelorixLogicalViewExecutionV1::Constant { .. }
        )),
    }

    assert!(meta
        .read_standing_runtime_checkpoint("default", view, view)
        .await
        .unwrap()
        .is_none());
    let rows = projection_bag(rows);
    let initial =
        native_dag_lifecycle_tests::demand_rows(&router, view, "initial projection").await;
    assert_eq!(projection_bag(initial), rows);
    let pointer = meta
        .read_standing_runtime_checkpoint("default", view, view)
        .await
        .unwrap()
        .unwrap();
    assert!(pointer.no_input_cut.is_some());
    drop(router);
    drop(state);

    let reader = restart_test_api_state_with_store(
        meta.clone(),
        "scalar-reader".into(),
        store,
        "scalar-reader",
        false,
    )
    .await;
    let router = app(reader);
    counts.clear();
    // No SQL on either read: the new reader must serve the published page.
    let path = format!("/v1/views/{view}/query");
    let (status, body) = call_json(&router, Method::POST, &path, json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(projection_bag(body["rows"].clone()), rows);
    assert!(counts
        .get_paths()
        .iter()
        .any(|path| path.starts_with("v1/standing-runtime-output-pages/")));

    let response = router
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(&path)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "application/vnd.apache.arrow.stream")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let reader =
        arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
    let schema = reader.schema();
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    let arrow_rows = json!(record_batches_to_json_rows(&batches).unwrap());
    assert_eq!(projection_bag(arrow_rows), rows);
    assert_eq!(
        meta.read_standing_runtime_checkpoint("default", view, view)
            .await
            .unwrap(),
        Some(pointer)
    );
    schema
}

#[tokio::test]
async fn public_source_free_time_extraction_rejects_invalid_bounds_before_publication() {
    let state =
        test_public_api_state_with_store(Arc::new(InMemory::new()), "time-rejected", false).await;
    let meta = state.meta_store.as_ref().unwrap();
    let router = app(state.clone());
    for (index, expr) in [
        "date_part('hour', arrow_cast('24:00:00'::time, 'Time32(Second)'))",
        "extract(minute from arrow_cast('23:60:00'::time, 'Time32(Millisecond)'))",
        "date_part('second', arrow_cast('23:59:60'::time, 'Time64(Microsecond)'))",
        "extract(nanosecond from arrow_cast('23:59:59.9999999999'::time, 'Time64(Nanosecond)'))",
        "date_part('hour', arrow_cast('12:00:00+01:00'::time, 'Time32(Second)'))",
        "extract(second from arrow_cast('12:00:00'::time, 'Time32(Nanosecond)'))",
        "date_part('minute', arrow_cast('12:00:00'::time, 'Time64(Second)'))",
        // Raw ticks are outside the closed TIME-literal path, not a way to
        // bypass its bounds and publish a NULL in place of an invalid time.
        "date_part('hour', arrow_cast(-1, 'Time64(Microsecond)'))",
        "extract(nanosecond from arrow_cast(86400000000000, 'Time64(Nanosecond)'))",
        "extract(second from arrow_cast(arrow_cast(86400, 'Int32'), 'Time32(Second)'))",
        "extract(hour from arrow_cast(now()::time, 'Time64(Nanosecond)'))",
    ]
    .iter()
    .enumerate()
    {
        let view = format!("time_rejected_{index}");
        let sql = format!("SELECT {expr} AS part_value");
        let (status, body) = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({"view_id":view, "sql":sql}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{sql}: {body}");
        assert!(
            meta.read_standing_runtime_checkpoint("default", &view, &view)
                .await
                .unwrap()
                .is_none(),
            "{sql}"
        );
    }
    assert!(list_test_active_views(&state).await.unwrap().is_empty());
}

#[tokio::test]
async fn public_source_free_arrays_reject_unsafe_sql_before_publication() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let state = test_public_api_state_with_store(store, "array-rejected", false).await;
    let meta = state.meta_store.as_ref().unwrap();
    let router = app(state.clone());
    for (index, sql) in [
        "SELECT [random()] AS items",
        "SELECT array_replace_all(['a'], 'a', 'aa') AS items",
        "SELECT array_replace_n([1, 1], 1, 2, array_length([1])) AS items",
        "SELECT array_replace_n([1], 1, 2, 4097) AS items",
        "SELECT [(SELECT 1)] AS items",
        "SELECT [n] AS items FROM undeclared",
        "SELECT [1] AS items; SELECT [2] AS items",
    ]
    .iter()
    .enumerate()
    {
        let view = format!("array_rejected_{index}");
        let (status, body) = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({"view_id":view, "sql":sql}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{sql}: {body}");
        assert!(meta
            .read_standing_runtime_checkpoint("default", &view, &view)
            .await
            .unwrap()
            .is_none());
    }
    assert!(list_test_active_views(&state).await.unwrap().is_empty());
}

#[tokio::test]
async fn public_source_free_unnest_preserves_duplicates_across_reader_restart() {
    let schema = check_source_free_projection_restart(
        ProjectionPlan::DataFusion,
        "literal_unnest",
        "SELECT unnest([1,2,2,3]) AS item",
        json!([{"item":1}, {"item":2}, {"item":2}, {"item":3}]),
    )
    .await;
    let item = schema.field_with_name("item").unwrap();
    assert_eq!(item.data_type(), &DataType::Int64);
    assert!(item.is_nullable());
}

fn array_input_catalog(
    relation: &str,
    extra: &str,
    extra_nullable: bool,
) -> PublicRelationCatalogV1 {
    let bigint = |name: &str, ordinal, nullable| PublicRelationColumnV1 {
        column_id: name.into(),
        name: name.into(),
        logical_type: VelorixLogicalTypeV1::Int64,
        physical_arrow_type: ArrowPhysicalTypeV1::Int64,
        nullable,
        ordinal,
    };
    PublicRelationCatalogV1 {
        adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        relation_schema: PublicRelationSchemaV1 {
            relation_id: relation.into(),
            relation_name: relation.into(),
            relation_version: "v1".into(),
            primary_key_column_ids: vec![],
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
            columns: vec![
                bigint("id", 0, false),
                PublicRelationColumnV1 {
                    column_id: "items".into(),
                    name: "items".into(),
                    logical_type: VelorixLogicalTypeV1::Array {
                        element_type: Box::new(VelorixLogicalTypeV1::Int64),
                    },
                    physical_arrow_type: ArrowPhysicalTypeV1::List {
                        element_type: Box::new(ArrowPhysicalTypeV1::Int64),
                    },
                    nullable: true,
                    ordinal: 1,
                },
                bigint(extra, 2, extra_nullable),
            ],
        },
    }
}

async fn register_unnest_input(router: &Router) {
    let mut catalog = array_input_catalog("t", "event_time", false);
    catalog.relation_schema.event_time_column_id = Some("event_time".into());
    let (status, body) = call_json(
        router,
        Method::POST,
        "/v1/relations",
        json!({"catalog": catalog}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

#[tokio::test]
async fn public_bound_unnest_survives_late_input_retry_and_reader_rebuild() {
    const VIEW: &str = "unnested_items";
    const INGEST: &str = "/v1/relations/t/ingest";
    async fn check_rows(router: &Router, phase: &str, expected: &Value) {
        let rows = native_dag_lifecycle_tests::demand_rows(router, VIEW, phase).await;
        assert_eq!(
            projection_bag(rows),
            projection_bag(expected.clone()),
            "{phase}"
        );
    }

    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
        Arc::new(InMemory::new()),
        counts.clone(),
    ));
    let (state, clock) =
        test_api_state_with_in_memory_meta(store.clone(), "unnest-writer", false).await;
    let state = state.with_inline_small_checkpoint_artifacts(false);
    let meta = Arc::clone(state.meta_store.as_ref().unwrap());
    let owner = state.owner_id.clone();
    let router = app(state.clone());
    register_unnest_input(&router).await;
    let (status, body) = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id": VIEW, "input_relation_id": "t", "input_relation_version": "v1",
            "sql": "SELECT unnest(items) AS item, id FROM t", "response_formats": ["json"]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let active = read_test_active_view(&state, VIEW).await.unwrap();
    assert_eq!(active.spec.input_relations.len(), 1);
    assert_eq!(active.spec.input_relations[0].relation_id, "t");
    let identity = active_standing_runtime_identity(&active).unwrap();
    let batch = |offset, rows: Value| {
        json!({
            "relation_version":"v1", "stream_id":"items_stream", "partition_id":0,
            "start_offset_inclusive":offset, "rows":rows,
            "event_time_watermark":{
                "event_time_column_id":"event_time",
                "max_observed_event_time_ns":100, "watermark_ns":100
            }
        })
    };
    let first = batch(
        0,
        json!([
            {"id":1,"items":[2,null,2],"event_time":100},
            {"id":2,"items":[],"event_time":100},
            {"id":3,"items":null,"event_time":100},
            {"id":4,"items":[null],"event_time":100}
        ]),
    );
    let (status, body) = call_json(&router, Method::POST, INGEST, first).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    // DF56 drops NULL and empty lists, not NULL elements within a list.
    let mut expected = json!([
        {"item":2,"id":1}, {"item":null,"id":1}, {"item":2,"id":1}, {"item":null,"id":4}
    ]);
    check_rows(&router, "initial", &expected).await;
    let before = read_latest_standing_runtime_checkpoint(&state, identity, VIEW)
        .await
        .unwrap()
        .unwrap();
    assert!(before
        .checkpoint
        .input_event_time_frontiers
        .iter()
        .any(|frontier| frontier.relation_id == "t"
            && frontier.stream_id == "items_stream"
            && frontier.event_time_column_id == "event_time"
            && frontier.watermark_ns == 100));

    let late = batch(4, json!([{"id":1,"items":[2,-7],"event_time":50}]));
    let (status, body) = call_json(&router, Method::POST, INGEST, late.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    expected
        .as_array_mut()
        .unwrap()
        .extend([json!({"item":2,"id":1}), json!({"item":-7,"id":1})]);
    check_rows(&router, "late append", &expected).await;
    let pointer = meta
        .read_standing_runtime_checkpoint("default", VIEW, VIEW)
        .await
        .unwrap()
        .unwrap();
    assert!(pointer.no_input_cut.is_none());
    assert!(pointer.logical_epoch > before.checkpoint.logical_epoch);
    let (status, body) = call_json(&router, Method::POST, INGEST, late).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "duplicate");
    check_rows(&router, "same offset retry", &expected).await;
    assert_eq!(
        meta.read_standing_runtime_checkpoint("default", VIEW, VIEW)
            .await
            .unwrap(),
        Some(pointer.clone())
    );
    drop(router);
    drop(state);

    clock.set_partition_authority_clock_for_test(60_000).await;
    let reader =
        restart_test_api_state_with_store(meta.clone(), owner, store, "unnest-reader", true).await;
    let router = app(reader);
    counts.clear();
    check_rows(&router, "rebuilt reader", &expected).await;
    assert!(counts
        .get_paths()
        .iter()
        .any(|path| path.starts_with("v1/standing-runtime-output-pages/")));
    assert_eq!(
        meta.read_standing_runtime_checkpoint("default", VIEW, VIEW)
            .await
            .unwrap(),
        Some(pointer)
    );
}

#[tokio::test]
async fn public_unnest_keeps_nullable_struct_sibling_across_restart_and_append() {
    use velorix_core::relation::{ArrowStructFieldV1, VelorixStructFieldV1};

    const VIEW: &str = "items_with_struct_input";
    const INGEST: &str = "/v1/relations/t/ingest";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (state, clock) =
        test_api_state_with_in_memory_meta(store.clone(), "struct-list-writer", false).await;
    let meta = Arc::clone(state.meta_store.as_ref().unwrap());
    let owner = state.owner_id.clone();
    let router = app(state);
    let mut catalog = array_input_catalog("t", "aux", true);
    let aux = &mut catalog.relation_schema.columns[2];
    let names = ["c0", "c1"];
    aux.logical_type = VelorixLogicalTypeV1::Struct {
        fields: names
            .into_iter()
            .map(|name| VelorixStructFieldV1 {
                name: name.into(),
                logical_type: VelorixLogicalTypeV1::Int64,
                nullable: true,
            })
            .collect(),
    };
    aux.physical_arrow_type = ArrowPhysicalTypeV1::Struct {
        fields: names
            .into_iter()
            .map(|name| ArrowStructFieldV1 {
                name: name.into(),
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: true,
            })
            .collect(),
    };
    let (status, body) = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        json!({"catalog":catalog}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, body) = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id":VIEW, "input_relation_id":"t", "input_relation_version":"v1",
            "sql":"SELECT unnest(items) AS item, id FROM t", "response_formats":["json"]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let batch = |offset, rows: Value| {
        json!({
            "relation_version":"v1", "stream_id":"struct_lists", "partition_id":0,
            "start_offset_inclusive":offset, "rows":rows
        })
    };
    let first = batch(
        0,
        json!([
            {"id":1,"items":[7],"aux":null},
            {"id":1,"items":[7],"aux":{"c0":null,"c1":null}},
            {"id":2,"items":[null,9],"aux":{"c0":41,"c1":42}}
        ]),
    );
    let (status, body) = call_json(&router, Method::POST, INGEST, first).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let mut expected = projection_bag(json!([
        {"item":7,"id":1}, {"item":7,"id":1}, {"item":null,"id":2}, {"item":9,"id":2}
    ]));
    let rows = native_dag_lifecycle_tests::demand_rows(&router, VIEW, "initial").await;
    assert_eq!(projection_bag(rows), expected);
    let before = meta
        .read_standing_runtime_checkpoint("default", VIEW, VIEW)
        .await
        .unwrap()
        .unwrap();
    drop(router);

    clock.set_partition_authority_clock_for_test(60_000).await;
    let reader =
        restart_test_api_state_with_store(meta.clone(), owner, store, "struct-list-reader", true)
            .await;
    let router = app(reader.clone());
    let rows = native_dag_lifecycle_tests::demand_rows(&router, VIEW, "cold reader").await;
    assert_eq!(projection_bag(rows), expected);
    assert_eq!(
        meta.read_standing_runtime_checkpoint("default", VIEW, VIEW)
            .await
            .unwrap(),
        Some(before.clone())
    );

    // The first two parents project identically. Check the persisted input,
    // not just the output bag, to distinguish NULL from a valid all-NULL struct.
    let active = read_test_active_view(&reader, VIEW).await.unwrap();
    let input = &active.spec.input_relations[0].columns;
    assert_eq!(input.len(), 3);
    assert_eq!(input[2].name, "aux");
    assert!(input[2].nullable && matches!(input[2].data_type, SqlDataType::Struct { .. }));
    let logical = active
        .runtime
        .as_ref()
        .unwrap()
        .logical_plan
        .as_ref()
        .unwrap();
    let velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } =
        &logical.execution
    else {
        panic!("expected a list scan DAG");
    };
    let scan = &plan.nodes[0].fields;
    assert_eq!(scan.len(), input.len());
    assert_eq!(scan[2].name, "aux");
    assert!(scan[2].nullable);
    assert_eq!(scan[2].data_type, input[2].data_type);
    let (_, artifacts) = demand_source::capture_demand_source_artifacts(&reader, &active)
        .await
        .unwrap();
    assert_eq!(artifacts.len(), 1);
    let (source, _, _) =
        demand_source::load_demand_source_artifact(&reader, &artifacts[0], 1 << 20)
            .await
            .unwrap();
    let aux = source.batches[0]
        .column_by_name("aux")
        .unwrap()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(aux.len(), 3);
    assert!(aux.is_null(0));
    assert!(aux.is_valid(1));
    assert!(aux.is_valid(2));
    for (name, value) in [("c0", 41), ("c1", 42)] {
        let child = aux.column_by_name(name).unwrap();
        let child = child.as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(child.is_null(1));
        assert!(child.is_valid(2));
        assert_eq!(child.value(2), value);
    }

    let next = batch(3, json!([{"id":3,"items":[5,5],"aux":{"c0":null,"c1":8}}]));
    let (status, body) = call_json(&router, Method::POST, INGEST, next).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    expected
        .as_array_mut()
        .unwrap()
        .extend([json!({"item":5,"id":3}), json!({"item":5,"id":3})]);
    let rows = native_dag_lifecycle_tests::demand_rows(&router, VIEW, "continued").await;
    assert_eq!(projection_bag(rows), projection_bag(expected));
    let after = meta
        .read_standing_runtime_checkpoint("default", VIEW, VIEW)
        .await
        .unwrap()
        .unwrap();
    assert!(after.logical_epoch > before.logical_epoch);
}

#[tokio::test]
async fn public_unnest_rejects_nested_and_lateral_before_publication() {
    let state =
        test_public_api_state_with_store(Arc::new(InMemory::new()), "unnest-blocked", false).await;
    let router = app(state.clone());
    register_unnest_input(&router).await;
    for (view, sql, bound) in [
        ("nested_list", "SELECT unnest([[1,2],[3]]) AS item", false),
        (
            "nested_unnest",
            "SELECT unnest(unnest([[1,2],[3]])) AS item",
            false,
        ),
        (
            "implicit_lateral",
            "SELECT u.item, t.id FROM t, unnest(t.items) AS u(item)",
            true,
        ),
        (
            "explicit_lateral",
            "SELECT u.item, t.id FROM t CROSS JOIN LATERAL (SELECT unnest(t.items) AS item) AS u",
            true,
        ),
    ] {
        let mut request = json!({"view_id":view, "sql":sql});
        if bound {
            request["input_relation_id"] = json!("t");
            request["input_relation_version"] = json!("v1");
        }
        let (status, body) = call_json(&router, Method::POST, "/v1/views", request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{sql}: {body}");
        assert!(
            body["error"].as_str().is_some_and(|s| !s.is_empty()),
            "{sql}: {body}"
        );
        assert!(state
            .meta_store
            .as_ref()
            .unwrap()
            .read_standing_runtime_checkpoint("default", view, view)
            .await
            .unwrap()
            .is_none());
    }
    assert!(list_test_active_views(&state).await.unwrap().is_empty());
}

#[tokio::test]
async fn public_bound_array_scan_survives_reader_restart_and_further_ingest() {
    const VIEW: &str = "array_matches";
    async fn check_rows(router: &Router, phase: &str, expected: &Value) {
        let mut rows = native_dag_lifecycle_tests::demand_rows(router, VIEW, phase).await;
        // The view is a bag. Compare every row without imposing a runtime sort.
        rows.as_array_mut()
            .unwrap()
            .sort_by_key(|row| row["id"].as_i64().unwrap());
        assert_eq!(&rows, expected, "{phase}");
    }

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (state, raw_meta) =
        test_api_state_with_in_memory_meta(store.clone(), "array-scan-writer", false).await;
    let meta = Arc::clone(state.meta_store.as_ref().unwrap());
    let owner = state.owner_id.clone();
    let router = app(state.clone());
    let catalog = array_input_catalog("array_inputs", "needle", true);
    let (status, body) = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        json!({"catalog": catalog}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, body) = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id": VIEW, "input_relation_id": "array_inputs", "input_relation_version": "v1",
            "sql": "SELECT id, array_has(items, needle) AS found FROM array_inputs",
            "response_formats": ["json"]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let active = read_test_active_view(&state, VIEW).await.unwrap();
    assert_eq!(active.spec.input_relations.len(), 1);
    assert_eq!(active.spec.input_relations[0].relation_id, "array_inputs");
    assert!(!view_admission::is_verified_source_free_plan(&active));

    let ingest_path = "/v1/relations/array_inputs/ingest";
    let batch = |offset, rows: Value| {
        json!({
            "relation_version": "v1", "stream_id": "array-stream", "partition_id": 0,
            "start_offset_inclusive": offset, "rows": rows
        })
    };
    let first = batch(
        0,
        json!([
            {"id":1,"items":[null,5],"needle":5},
            {"id":2,"items":[null,5],"needle":0},
            {"id":3,"items":[],"needle":5},
            {"id":4,"items":null,"needle":5},
            {"id":5,"items":[null],"needle":5}
        ]),
    );
    let (status, body) = call_json(&router, Method::POST, ingest_path, first).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let mut expected = json!([
        {"id":1,"found":true}, {"id":2,"found":false}, {"id":3,"found":false},
        {"id":4,"found":null}, {"id":5,"found":false}
    ]);
    check_rows(&router, "initial projection", &expected).await;
    let before = meta
        .read_standing_runtime_checkpoint("default", VIEW, VIEW)
        .await
        .unwrap()
        .unwrap();
    assert!(before.no_input_cut.is_none());
    drop(router);
    drop(state);

    raw_meta
        .set_partition_authority_clock_for_test(60_000)
        .await;
    let reader =
        restart_test_api_state_with_store(meta.clone(), owner, store, "array-scan-reader", true)
            .await;
    let router = app(reader);
    check_rows(&router, "cold reader", &expected).await;

    let next = batch(
        5,
        json!([
            {"id":6,"items":[4_294_967_297_i64,9],"needle":4_294_967_297_i64},
            {"id":7,"items":[4_294_967_297_i64,9],"needle":1}
        ]),
    );
    let (status, body) = call_json(&router, Method::POST, ingest_path, next).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    expected
        .as_array_mut()
        .unwrap()
        .extend([json!({"id":6,"found":true}), json!({"id":7,"found":false})]);
    check_rows(&router, "post-restart insert", &expected).await;
    let after = meta
        .read_standing_runtime_checkpoint("default", VIEW, VIEW)
        .await
        .unwrap()
        .unwrap();
    assert!(after.logical_epoch > before.logical_epoch);
}

fn fixed_binary_catalog(length: u32) -> PublicRelationCatalogV1 {
    PublicRelationCatalogV1 {
        adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        relation_schema: PublicRelationSchemaV1 {
            relation_id: "byte_inputs".into(),
            relation_name: "byte_inputs".into(),
            relation_version: "v1".into(),
            primary_key_column_ids: vec![],
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
            columns: vec![PublicRelationColumnV1 {
                column_id: "payload".into(),
                name: "payload".into(),
                logical_type: VelorixLogicalTypeV1::Binary { length },
                physical_arrow_type: ArrowPhysicalTypeV1::FixedSizeBinary { length },
                nullable: true,
                ordinal: 0,
            }],
        },
    }
}

#[test]
fn fixed_binary_null_slots_are_bounded_before_arrow_allocation() {
    let wide = fixed_binary_catalog(4096).into_internal().unwrap();
    let wide_rows =
        normalize_ingest_operation_envelopes(&wide, &vec![json!({"payload":null}); 8192], None)
            .unwrap();
    let error = rows_to_record_batch(
        &wide,
        &wide_rows,
        DEFAULT_MAX_STANDING_RUNTIME_EXPANSION_BYTES,
    )
    .unwrap_err();
    assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(error.message.contains("fixed binary buffers"));

    let mut public = fixed_binary_catalog(3);
    let mut second = public.relation_schema.columns[0].clone();
    second.column_id = "other".into();
    second.name = "other".into();
    second.ordinal = 1;
    public.relation_schema.columns.push(second);
    let catalog = public.into_internal().unwrap();
    let nulls = vec![json!({"payload":null, "other":null}); 2];
    let rows = normalize_ingest_operation_envelopes(&catalog, &nulls, None).unwrap();
    // Each column fits alone. Both columns together need 12 bytes, even all NULL.
    let error = rows_to_record_batch(&catalog, &rows, 11).unwrap_err();
    assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
    let batch = rows_to_record_batch(&catalog, &rows, 12).unwrap();
    assert_eq!(batch.column(0).null_count(), 2);
    assert_eq!(batch.column(1).null_count(), 2);

    let schema = bag_stage_output_schema(
        "byte_inputs",
        catalog_input_relation_schema(&catalog).unwrap().columns,
    )
    .unwrap();
    let binding = published_relation_binding_v1(
        "byte_inputs",
        1,
        &stable_bytes_hash(b"fixed-binary-test"),
        &schema,
    )
    .unwrap();
    let records = nulls
        .iter()
        .map(|row| {
            DeltaRecord::new(
                DeltaKey::from_json(row.clone()),
                DeltaValue::from_json(Value::Null),
                7,
            )
        })
        .collect::<Vec<_>>();
    let error = published_rows_to_record_batch(&binding, &records, 11).unwrap_err();
    assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        published_rows_to_record_batch(&binding, &records, 12)
            .unwrap()
            .num_rows(),
        2
    );

    // Two tiny JSON nulls would otherwise allocate nearly 4 GiB of zeroes.
    let extreme = ColumnSchema {
        name: "payload".into(),
        data_type: SqlDataType::Binary {
            length: i32::MAX as u32,
        },
        nullable: true,
    };
    let error = json_reader_column_to_arrow_array(
        &extreme,
        &nulls,
        DEFAULT_MAX_STANDING_RUNTIME_EXPANSION_BYTES,
    )
    .unwrap_err();
    assert!(error.contains("fixed binary buffers"), "{error}");
    assert!(checked_fixed_binary_bytes([2].into_iter(), usize::MAX, usize::MAX).is_err());
}

#[tokio::test]
async fn fixed_binary_incompatible_expression_reports_the_planner_error() {
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view_with_correction_horizon;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (state, _) = test_api_state_with_in_memory_meta(store, "byte-planner", false).await;
    let router = app(state.clone());
    let catalog = fixed_binary_catalog(3);
    let (status, body) = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        json!({"catalog":catalog}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let catalogs = [catalog.into_internal().unwrap()];
    let unsupported = "SELECT arrow_typeof(payload + 1) AS physical FROM byte_inputs";
    let incompatible = "SELECT payload, payload = arrow_cast(X'0102', 'FixedSizeBinary(2)') AS cmp FROM byte_inputs";
    for (view, sql) in [
        ("unsupported_bytes", unsupported),
        ("invalid_bytes", incompatible),
    ] {
        let planned = Box::pin(
            try_plan_datafusion_generic_dag_view_with_correction_horizon(
                sql,
                &catalogs,
                view,
                state.runtime_resource_limits(),
                None,
            ),
        )
        .await;
        let (status, body) = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id":view, "input_relation_id":"byte_inputs",
                "input_relation_version":"v1", "sql":sql, "response_formats":["json"]
            }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{sql}: {body}");
        if sql == unsupported {
            assert!(matches!(planned, Ok(None)), "{planned:?}");
        } else {
            let expected = planned.expect_err("unequal fixed widths must fail planning");
            let message = body["error"].as_str().expect("planner error message");
            assert_eq!(message, expected.to_string());
            assert!(message.contains("FixedSizeBinary(3)"), "{message}");
            assert!(message.contains("FixedSizeBinary(2)"), "{message}");
        }
        assert!(state
            .meta_store
            .as_ref()
            .unwrap()
            .read_standing_runtime_checkpoint("default", view, view)
            .await
            .unwrap()
            .is_none());
        assert!(list_test_active_views(&state).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn fixed_binary_projection_preserves_width_nulls_and_checkpoint() {
    const VIEW: &str = "byte_results";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (state, clock) =
        test_api_state_with_in_memory_meta(store.clone(), "byte-writer", false).await;
    let meta = Arc::clone(state.meta_store.as_ref().unwrap());
    let owner = state.owner_id.clone();
    let router = app(state);
    let catalog = fixed_binary_catalog(3);
    let (status, body) = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        json!({"catalog":catalog}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, body) = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id": VIEW,"input_relation_id":"byte_inputs","input_relation_version":"v1",
            "sql":"SELECT payload, arrow_typeof(payload) AS physical FROM byte_inputs",
            "response_formats":["json"]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let ingest = "/v1/relations/byte_inputs/ingest";
    let batch = |offset, rows: Value| {
        json!({
            "relation_version":"v1","stream_id":"byte-stream","partition_id":0,
            "start_offset_inclusive":offset,"rows":rows
        })
    };
    let (status, body) = call_json(
        &router,
        Method::POST,
        ingest,
        batch(0, json!([{"payload":"0x0001"}])),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, body) = call_json(
        &router,
        Method::POST,
        ingest,
        batch(0, json!([{"payload":"0x0001ff"},{"payload":null}])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let check = async |router: &Router, phase: &str, values: Vec<Value>| {
        let mut rows = native_dag_lifecycle_tests::demand_rows(router, VIEW, phase).await;
        rows.as_array_mut()
            .unwrap()
            .sort_by_key(|row| row["payload"].to_string());
        let expected = values
            .into_iter()
            .map(|p| json!({"payload":p,"physical":"FixedSizeBinary(3)"}))
            .collect::<Vec<_>>();
        assert_eq!(rows, Value::Array(expected), "{phase}");
    };
    check(&router, "initial", vec![json!("0x0001ff"), Value::Null]).await;
    let before = meta
        .read_standing_runtime_checkpoint("default", VIEW, VIEW)
        .await
        .unwrap()
        .unwrap();
    drop(router);
    clock.set_partition_authority_clock_for_test(60_000).await;
    let reader =
        restart_test_api_state_with_store(meta.clone(), owner, store, "byte-reader", true).await;
    let router = app(reader);
    check(&router, "reopened", vec![json!("0x0001ff"), Value::Null]).await;
    let (status, body) = call_json(
        &router,
        Method::POST,
        ingest,
        batch(2, json!([{"payload":"0xff0102"}])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    check(
        &router,
        "continued",
        vec![json!("0x0001ff"), json!("0xff0102"), Value::Null],
    )
    .await;
    let after = meta
        .read_standing_runtime_checkpoint("default", VIEW, VIEW)
        .await
        .unwrap()
        .unwrap();
    assert!(after.logical_epoch > before.logical_epoch);
}
