use super::*;
use crate::example_fixtures::public_relation_registration;
use arrow::ipc::reader::StreamReader;
use std::io::Cursor;

async fn wire_query(
    router: &Router,
    method: Method,
    uri: &str,
    body: Value,
    accept: Option<&str>,
) -> (StatusCode, axum::http::HeaderMap, bytes::Bytes) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(accept) = accept {
        builder = builder.header(header::ACCEPT, accept);
    }
    let response = router
        .clone()
        .oneshot(builder.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, headers, bytes)
}

fn wire_rows(response: &(StatusCode, axum::http::HeaderMap, bytes::Bytes)) -> Vec<Value> {
    assert_eq!(
        response.0,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&response.2)
    );
    if response.1[header::CONTENT_TYPE] == "application/json" {
        serde_json::from_slice::<Value>(&response.2).unwrap()["rows"]
            .as_array()
            .unwrap()
            .clone()
    } else {
        assert_eq!(
            response.1[header::CONTENT_TYPE],
            "application/vnd.apache.arrow.stream"
        );
        let batches = StreamReader::try_new(Cursor::new(&response.2), None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        record_batches_to_json_rows(&batches).unwrap()
    }
}

async fn generic_fixture() -> (ApiState, Router, ObjectStoreAccessCounts) {
    generic_fixture_with_inline(true).await
}

async fn generic_fixture_with_inline(
    inline_small_artifacts: bool,
) -> (ApiState, Router, ObjectStoreAccessCounts) {
    let counts = ObjectStoreAccessCounts::default();
    let store = Arc::new(CountingObjectStore::new(
        Arc::new(InMemory::new()),
        counts.clone(),
    ));
    let state = tests::with_initialized_active_view_meta_store(
        test_api_state_with_store(store, "generic-format-owner", false)
            .await
            .with_inline_small_checkpoint_artifacts(inline_small_artifacts),
        Arc::new(tests::DurableCapabilityMetaStore::new(
            InMemoryMetaStore::default(),
        )),
    )
    .await;
    let policy = QueryPolicy {
        max_concurrent_queries: Some(1),
        ..QueryPolicy::default()
    };
    for (id, policy) in [
        ("format-policy", policy),
        (
            "format-page-policy",
            QueryPolicy {
                max_output_rows: Some(2),
                ..policy
            },
        ),
    ] {
        state
            .query_policy_catalog()
            .unwrap()
            .create_for_production_table_scan("default", id, policy)
            .await
            .unwrap();
    }
    let router = app(state.clone());
    for catalog in [
        test_relation_catalog_for_e2e(
            "left_table",
            &[
                ("key_col", VelorixLogicalTypeV1::Utf8, false),
                ("amount", VelorixLogicalTypeV1::Int64, false),
            ],
        ),
        test_relation_catalog_for_e2e(
            "right_table",
            &[
                ("key_col", VelorixLogicalTypeV1::Utf8, false),
                ("value_col", VelorixLogicalTypeV1::Int64, false),
                ("category", VelorixLogicalTypeV1::Utf8, false),
            ],
        ),
    ] {
        let result = call_json(
            &router,
            Method::POST,
            "/v1/relations",
            public_relation_registration(&catalog),
        )
        .await;
        assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
    }
    let group = "select key_col, sum(amount) as sum, count(*) as count from left_table where amount > 0 group by key_col";
    for (view_id, sql) in [
        (
            "format_filter",
            "select key_col, amount from left_table where amount > 0",
        ),
        ("format_group", group),
        ("format_template", group),
        ("format_capped", group),
        (
            "format_join",
            "select a.key_col, sum(s.amount) as sum, count(*) as count from left_table s join right_table a on s.key_col = a.key_col group by a.key_col",
        ),
    ] {
        let mut request = json!({"view_id":view_id,"sql":sql,
            "input_relation_id":"left_table","input_relation_version":"2026-08-14.v1",
            "query_policy_id":if view_id=="format_capped" {"format-page-policy"} else {"format-policy"}});
        if view_id == "format_join" {
            request["input_relation_id"] = json!("");
            request["input_relation_version"] = json!("");
            request["input_relation_refs"] = json!([
                {"relation_id":"left_table","relation_version":"2026-08-14.v1"},
                {"relation_id":"right_table","relation_version":"2026-08-14.v1"}]);
        }
        if view_id == "format_template" {
            request["sql_template"] =
                json!("SELECT * FROM format_template WHERE key_col={{context.params.user}}");
            request["request"] = json!([{"fieldName":"user","fieldIn":"query","type":"string"}]);
        }
        let result = call_json(&router, Method::POST, "/v1/views", request).await;
        assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
        assert_eq!(result.1["response_formats"], json!(["arrow", "json"]));
    }
    let result = call_json(&router, Method::POST, "/v1/relations/ingest", json!({"batches":[
        {"relation_id":"left_table","relation_version":"2026-08-14.v1","stream_id":"format-left_table",
         "partition_id":0,"start_offset_inclusive":0,"rows":[
             {"key_col":"k1","amount":10},{"key_col":"k1","amount":7},
             {"key_col":"k2","amount":5},{"key_col":"k3","amount":2}]}
    ]})).await;
    assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
    let result = call_json(&router, Method::POST, "/v1/relations/ingest", json!({"batches":[
        {"relation_id":"right_table","relation_version":"2026-08-14.v1","stream_id":"format-right_table",
         "partition_id":0,"start_offset_inclusive":0,"rows":[
             {"key_col":"k1","value_col":100,"category":"cat_a"},
             {"key_col":"k2","value_col":50,"category":"cat_b"}]}
    ]})).await;
    assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
    for view in [
        "format_filter",
        "format_group",
        "format_join",
        "format_capped",
        "format_template",
    ] {
        activate_fixture_view(&router, view).await;
    }
    (state, router, counts)
}

async fn activate_fixture_view(router: &Router, view: &str) {
    for _ in 0..32 {
        let result = call_json(
            router,
            Method::POST,
            &format!("/v1/views/{view}/backfill"),
            json!({}),
        )
        .await;
        if result.0 == StatusCode::ACCEPTED {
            continue;
        }
        assert_eq!(result.0, StatusCode::OK, "{view}: {}", result.1);
        return;
    }
    panic!("backfill did not complete for {view}");
}

#[tokio::test]
async fn generic_http_formats_cover_materialized_filter_group_join_raw_and_template() {
    let (_, router, _) = generic_fixture().await;
    for view in ["format_filter", "format_group", "format_join"] {
        let uri = format!("/v1/views/{view}/query");
        for method in [Method::GET, Method::POST] {
            let arrow = wire_query(&router, method.clone(), &uri, json!({}), None).await;
            let json = wire_query(
                &router,
                method.clone(),
                &uri,
                json!({}),
                Some("application/json"),
            )
            .await;
            let arrow_rows = wire_rows(&arrow);
            assert!(!arrow_rows.is_empty());
            assert_eq!(arrow_rows, wire_rows(&json));
            assert_eq!(
                arrow.1["x-velorix-logical-epoch"],
                json.1["x-velorix-logical-epoch"]
            );
            let wildcard = wire_query(&router, method, &uri, json!({}), Some("*/*")).await;
            assert_eq!(wire_rows(&wildcard), arrow_rows);
        }
    }
    for (uri, body) in [
        (
            "/v1/views/format_group/query",
            json!({"sql":"SELECT * FROM format_group WHERE key_col='k1'"}),
        ),
        (
            "/v1/views/format_template/query",
            json!({"parameters":{"user":"k1"}}),
        ),
    ] {
        let arrow = wire_query(&router, Method::POST, uri, body.clone(), None).await;
        let json = wire_query(&router, Method::POST, uri, body, Some("application/json")).await;
        assert_eq!(
            wire_rows(&arrow),
            vec![json!({"key_col":"k1","sum":17,"count":2})]
        );
        assert_eq!(wire_rows(&arrow), wire_rows(&json));
    }
    for uri in [
        "/v1/views/format_group/query?sql=SELECT%20key_col%20FROM%20format_group%20WHERE%20key_col%3D%27k1%27",
        "/v1/views/format_template/query?user=k1",
    ] {
        let arrow = wire_query(&router, Method::GET, uri, json!({}), None).await;
        let json = wire_query(
            &router,
            Method::GET,
            uri,
            json!({}),
            Some("application/json"),
        )
        .await;
        assert_eq!(wire_rows(&arrow).len(), 1);
        assert_eq!(wire_rows(&arrow), wire_rows(&json));
    }
    let empty = wire_query(
        &router,
        Method::POST,
        "/v1/views/format_group/query",
        json!({"sql":"SELECT key_col AS renamed FROM format_group WHERE key_col='missing'"}),
        None,
    )
    .await;
    assert!(wire_rows(&empty).is_empty());
    let reader = StreamReader::try_new(Cursor::new(&empty.2), None).unwrap();
    assert_eq!(reader.schema().field(0).name(), "renamed");
    assert_eq!(reader.schema().field(0).data_type(), &DataType::Utf8);
    for accept in [
        "text/plain",
        "application/json;q=0,application/vnd.apache.arrow.stream;q=0",
        "application/json;q=bad",
    ] {
        let result = wire_query(
            &router,
            Method::POST,
            "/v1/views/format_group/query",
            json!({}),
            Some(accept),
        )
        .await;
        assert_eq!(result.0, StatusCode::NOT_ACCEPTABLE);
    }
}

#[tokio::test]
async fn generic_direct_pagination_respects_output_cap_and_keeps_cursor_metadata() {
    let (_, router, _) = generic_fixture().await;
    let uri = "/v1/views/format_capped/outputs/format_capped/query";
    for method in [Method::GET, Method::POST] {
        for accept in [None, Some("application/json")] {
            let first = wire_query(&router, method.clone(), uri, json!({}), accept).await;
            let mut rows = wire_rows(&first);
            assert_eq!(rows.len(), 2);
            let token = first.1["x-velorix-next-page-token"].to_str().unwrap();
            let epoch = first.1["x-velorix-logical-epoch"]
                .to_str()
                .unwrap()
                .parse::<u64>()
                .unwrap();
            if accept.is_none() {
                let reader = StreamReader::try_new(Cursor::new(&first.2), None).unwrap();
                assert_eq!(reader.schema().metadata()["velorix.next_page_token"], token);
                assert_eq!(
                    reader.schema().metadata()["velorix.logical_epoch"],
                    epoch.to_string()
                );
            }
            let second = wire_query(
                &router,
                Method::POST,
                uri,
                json!({"page_token":token,"epoch":epoch}),
                accept,
            )
            .await;
            let rest = wire_rows(&second);
            assert_eq!(rest.len(), 1);
            assert!(!second.1.contains_key("x-velorix-next-page-token"));
            rows.extend(rest);
            assert_eq!(
                rows,
                vec![
                    json!({"key_col":"k1","sum":17,"count":2}),
                    json!({"key_col":"k2","sum":5,"count":1}),
                    json!({"key_col":"k3","sum":2,"count":1})
                ]
            );
        }
    }
}

#[tokio::test]
async fn generic_exhausted_query_permit_rejects_before_snapshot_reads() {
    let (state, router, counts) = generic_fixture().await;
    let policy = QueryPolicy {
        max_concurrent_queries: Some(1),
        ..QueryPolicy::default()
    };
    let limiter = state
        .query_limiter_for_policy("format-policy", policy)
        .unwrap()
        .unwrap();
    let permit =
        velorix_runtime::runtime_contract::acquire_query_permit(policy, Some(&limiter)).unwrap();
    for accept in [None, Some("application/json")] {
        counts.clear();
        let result = wire_query(
            &router,
            Method::POST,
            "/v1/views/format_group/query",
            json!({"sql":"SELECT * FROM format_group"}),
            accept,
        )
        .await;
        assert_eq!(result.0, StatusCode::BAD_REQUEST);
        assert!(String::from_utf8_lossy(&result.2).contains("concurrent"));
        assert!(!counts
            .get_paths()
            .iter()
            .any(|path| path.starts_with("v1/standing-runtime-")));
    }
    drop(permit);
    let result = wire_query(
        &router,
        Method::POST,
        "/v1/views/format_group/query",
        json!({}),
        None,
    )
    .await;
    assert_eq!(wire_rows(&result).len(), 3);
    assert!(
        velorix_runtime::runtime_contract::acquire_query_permit(policy, Some(&limiter)).is_ok()
    );
}

async fn query_cache(
    directory: &tempfile::TempDir,
) -> Arc<materialized_read_cache::MaterializedReadCache> {
    use crate::materialized_read_cache::{MaterializedReadCache, MaterializedReadCacheConfig};

    Arc::new(
        MaterializedReadCache::open(MaterializedReadCacheConfig {
            directory: directory.path().to_owned(),
            memory_bytes: 1024 * 1024,
            disk_bytes: 8 * 1024 * 1024,
        })
        .await
        .unwrap(),
    )
}

#[tokio::test]
async fn epoch_cache_separates_disjoint_scopes_for_identical_sql() {
    let (state, _, _) = generic_fixture().await;
    let directory = tempfile::tempdir().unwrap();
    let cache = query_cache(&directory).await;
    let active = tests::read_test_active_view(&state, "format_capped")
        .await
        .unwrap();
    let identity = active_standing_runtime_identity(&active).unwrap();
    let record = read_latest_standing_runtime_checkpoint(&state, identity, "format_capped")
        .await
        .unwrap()
        .unwrap();
    let epoch = record.checkpoint.logical_epoch.to_string();
    let router = app(state.with_materialized_read_cache(cache.clone()));
    let uri = "/v1/views/format_capped/query";
    let sql = "SELECT key_col FROM format_capped ORDER BY key_col";
    for accept in [None, Some("application/json")] {
        let mut scopes = [("key_col < 'k3'", "k1"), ("key_col = 'k3'", "k3")];
        if accept.is_some() {
            scopes.reverse();
        }
        for pass in 0..2 {
            let hits = cache.epoch_warm_hits.load(Ordering::Relaxed);
            for (predicate, first) in scopes {
                let request = json!({
                    "sql": sql, "max_rows": 1,
                    "materialization": {"scope": {"where": predicate}}
                });
                let page = wire_query(&router, Method::POST, uri, request, accept).await;
                assert_eq!(wire_rows(&page), vec![json!({"key_col":first})]);
                let current = &page.1["x-velorix-logical-epoch"];
                assert_eq!(current.to_str().unwrap(), epoch);
                let token = page.1.get("x-velorix-next-page-token");
                if first == "k1" {
                    let next = json!({
                        "sql": sql, "max_rows": 1,
                        "page_token": token.unwrap().to_str().unwrap()
                    });
                    let rest = wire_query(&router, Method::POST, uri, next, accept).await;
                    assert_eq!(wire_rows(&rest), vec![json!({"key_col":"k2"})]);
                    assert_eq!(&rest.1["x-velorix-logical-epoch"], current);
                    assert!(!rest.1.contains_key("x-velorix-next-page-token"));
                } else {
                    assert!(token.is_none());
                }
            }
            // The second pass must actually hit both scoped entries and the continuation.
            assert_eq!(
                cache.epoch_warm_hits.load(Ordering::Relaxed) - hits,
                pass * 3
            );
        }
    }
}

#[tokio::test]
async fn warm_miss_and_fallback_page_share_one_deadline() {
    use velorix_runtime::runtime_contract::acquire_query_permit;

    let (mut state, _, _) = generic_fixture_with_inline(false).await;
    let id = "warm-miss-budget";
    let policy = QueryPolicy {
        execution_timeout_ms: Some(550),
        max_concurrent_queries: Some(1),
        ..QueryPolicy::default()
    };
    state
        .query_policy_catalog()
        .unwrap()
        .create_for_production_table_scan("default", id, policy)
        .await
        .unwrap();
    tests::set_test_active_view_query_policy(&state, "format_group", Some(id.into())).await;
    let limiter = state.query_limiter_for_policy(id, policy).unwrap().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let cache = query_cache(&directory).await;
    cache.set_watch_active(true);
    let store = Arc::new(DelayedMaterializedPageStore {
        inner: state.store.clone(),
        delay: Duration::from_millis(350),
        completed_page_read: AtomicBool::new(false),
    });
    state.store = store.clone();
    let router = app(state.with_materialized_read_cache(cache.clone()));
    let uri = "/v1/views/format_group/query";
    let get = || {
        wire_query(
            &router,
            Method::GET,
            uri,
            json!({}),
            Some("application/json"),
        )
    };

    // A late synchronous miss must stop before reading a page. Then two individually
    // affordable operations must still fail when their combined time exceeds 550 ms.
    for (delay, read_page) in [(650, false), (350, true)] {
        cache
            .next_warm_lookup_delay_ms
            .store(delay, Ordering::Relaxed);
        let result = get().await;
        assert_eq!(result.0, StatusCode::BAD_REQUEST);
        assert!(String::from_utf8_lossy(&result.2).contains("query execution timeout exceeded"));
        assert_eq!(
            store.completed_page_read.swap(false, Ordering::SeqCst),
            read_page
        );
        assert!(acquire_query_permit(policy, Some(&limiter)).is_ok());
    }
    let key = materialized_read_cache::WarmResponseKey {
        view_id: "format_group".into(),
        output_id: None,
        query_policy_id: Some(id.into()),
        page_token: None,
        max_rows: None,
        format: "json",
    };
    assert!(cache.get_warm_response(&key).await.is_none());
    assert_eq!(wire_rows(&get().await).len(), 3);
    assert_eq!(cache.epoch_warm_hits.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn warm_direct_response_requires_a_permit_and_the_same_policy() {
    use crate::materialized_read_cache::WarmResponseKey;
    use velorix_runtime::runtime_contract::acquire_query_permit;

    let (state, _, _) = generic_fixture().await;
    let directory = tempfile::tempdir().unwrap();
    let cache = query_cache(&directory).await;
    cache.set_watch_active(true);
    let router = app(state.clone().with_materialized_read_cache(cache.clone()));
    let uri = "/v1/views/format_group/outputs/format_group/query";
    let get = || {
        wire_query(
            &router,
            Method::GET,
            uri,
            json!({}),
            Some("application/json"),
        )
    };
    assert_eq!(wire_rows(&get().await).len(), 3);
    let key = WarmResponseKey {
        view_id: "format_group".into(),
        output_id: Some("format_group".into()),
        query_policy_id: Some("format-policy".into()),
        page_token: None,
        max_rows: None,
        format: "json",
    };
    assert!(cache.get_warm_response(&key).await.is_some());
    let policy = QueryPolicy {
        max_concurrent_queries: Some(1),
        ..QueryPolicy::default()
    };
    let limiter = state
        .query_limiter_for_policy("format-policy", policy)
        .unwrap()
        .unwrap();
    let held = acquire_query_permit(policy, Some(&limiter)).unwrap();
    let rejected = get().await;
    assert_eq!(rejected.0, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8_lossy(&rejected.2).contains("concurrent"));
    drop(held);
    assert_eq!(wire_rows(&get().await).len(), 3);
    assert!(acquire_query_permit(policy, Some(&limiter)).is_ok());

    // Simulate a policy change before the watch notification arrives.
    tests::set_test_active_view_query_policy(
        &state,
        "format_group",
        Some("format-page-policy".into()),
    )
    .await;
    let capped = get().await;
    assert_eq!(wire_rows(&capped).len(), 2);
    assert!(capped.1.contains_key("x-velorix-next-page-token"));
    cache.close().await.unwrap();
}

#[derive(Debug)]
struct DelayedMaterializedPageStore {
    inner: Arc<dyn ObjectStore>,
    delay: Duration,
    completed_page_read: AtomicBool,
}

impl fmt::Display for DelayedMaterializedPageStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DelayedMaterializedPageStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for DelayedMaterializedPageStore {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> ObjectStoreResult<GetResult> {
        let result = self.inner.get_opts(location, options).await?;
        if location
            .as_ref()
            .starts_with("v1/standing-runtime-output-pages/")
        {
            // Finish this poll after the deadline: an async throttle alone tests only the read timeout.
            std::thread::sleep(self.delay);
            self.completed_page_read.store(true, Ordering::SeqCst);
        }
        Ok(result)
    }

    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> ObjectStoreResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjectStoreResult<Path>>,
    ) -> BoxStream<'static, ObjectStoreResult<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> ObjectStoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> ObjectStoreResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn generic_raw_and_template_sql_share_page_deadline_and_release_permit() {
    use velorix_runtime::runtime_contract::acquire_query_permit;

    let (state, _, counts) = generic_fixture_with_inline(false).await;
    for (timeout_ms, succeeds) in [(200, false), (5_000, true)] {
        let policy = QueryPolicy {
            execution_timeout_ms: Some(timeout_ms),
            planning_timeout_ms: Some(1_000),
            max_concurrent_queries: Some(1),
            ..QueryPolicy::default()
        };
        let policy_id = format!("shared-deadline-{timeout_ms}");
        state
            .query_policy_catalog()
            .unwrap()
            .create_for_production_table_scan("default", &policy_id, policy)
            .await
            .unwrap();
        let limiter = state
            .query_limiter_for_policy(&policy_id, policy)
            .unwrap()
            .unwrap();
        for (view, body, accept) in [
            (
                "format_group",
                json!({"max_rows":1}),
                Some("application/json"),
            ),
            (
                "format_group",
                json!({"sql":"SELECT * FROM format_group WHERE key_col='k1'"}),
                None,
            ),
            (
                "format_template",
                json!({"parameters":{"user":"k1"}}),
                Some("application/json"),
            ),
        ] {
            tests::set_test_active_view_query_policy(&state, view, Some(policy_id.clone())).await;
            let store = Arc::new(DelayedMaterializedPageStore {
                inner: state.store.clone(),
                delay: Duration::from_millis(300),
                completed_page_read: AtomicBool::new(false),
            });
            let mut delayed = state.clone();
            delayed.store = store.clone();
            if !succeeds {
                // Prove the native read itself completes; the regression is the SQL handoff.
                let active = tests::read_test_active_view(&delayed, view).await.unwrap();
                let page = crate::query_serving::standing_runtime_page(
                    &delayed,
                    &active,
                    view,
                    SnapshotPageRequest::default(),
                    policy,
                )
                .await
                .unwrap();
                assert_eq!(
                    page.batches
                        .iter()
                        .map(RecordBatch::num_rows)
                        .sum::<usize>(),
                    3
                );
                assert!(store.completed_page_read.swap(false, Ordering::SeqCst));
            }
            counts.clear();
            let result = wire_query(
                &app(delayed),
                Method::POST,
                &format!("/v1/views/{view}/query"),
                body,
                accept,
            )
            .await;
            assert!(store.completed_page_read.load(Ordering::SeqCst));
            assert!(counts
                .get_paths()
                .iter()
                .any(|p| p.starts_with("v1/standing-runtime-output-pages/")));
            if succeeds {
                assert_eq!(
                    wire_rows(&result),
                    vec![json!({"key_col":"k1","sum":17,"count":2})]
                );
            } else {
                assert_eq!(result.0, StatusCode::BAD_REQUEST);
                assert!(
                    String::from_utf8_lossy(&result.2).contains("query execution timeout exceeded")
                );
            }
            // The HTTP handler must release its one permit after success or deadline failure.
            let permit = acquire_query_permit(policy, Some(&limiter)).unwrap();
            drop(permit);
        }
    }
}

#[tokio::test]
async fn generic_sql_count_and_cte_read_all_materialized_rows_above_output_cap() {
    let state = tests::with_initialized_active_view_meta_store(
        test_api_state_with_store(
            Arc::new(InMemory::new()),
            "large-left_table-format-owner",
            false,
        )
        .await
        .with_standing_runtime_budget_limits(100_000, 16 * 1024 * 1024)
        .with_checkpoint_full_interval(1),
        Arc::new(tests::DurableCapabilityMetaStore::new(
            InMemoryMetaStore::default(),
        )),
    )
    .await;
    let router = app(state.clone());
    let catalog = test_relation_catalog_for_e2e(
        "left_table",
        &[
            ("key_col", VelorixLogicalTypeV1::Utf8, false),
            ("amount", VelorixLogicalTypeV1::Int64, false),
        ],
    );
    let result = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        public_relation_registration(&catalog),
    )
    .await;
    assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
    let result = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id":"large_output","input_relation_id":"left_table",
            "input_relation_version":"2026-08-14.v1",
            "sql":"SELECT key_col, amount FROM left_table WHERE amount > 0"
        }),
    )
    .await;
    assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
    let rows = (0..10017)
        .map(|index| {
            json!({
                "key_col":format!("k{index:05}"),"amount":1,
            })
        })
        .collect::<Vec<_>>();
    for (index, chunk) in rows.chunks(5000).enumerate() {
        let result = call_json(
            &router,
            Method::POST,
            "/v1/ingest",
            json!({"relation_id":"left_table","relation_version":"2026-08-14.v1",
                "stream_id":"large-left_table","partition_id":0,
                "start_offset_inclusive":index*5000,"rows":chunk}),
        )
        .await;
        assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
    }
    let uri = "/v1/views/large_output/query";
    activate_fixture_view(&router, "large_output").await;
    for sql in [
        "SELECT COUNT(*) AS n FROM large_output",
        "WITH input_rows AS (SELECT * FROM large_output) SELECT COUNT(*) AS n FROM input_rows",
    ] {
        for accept in [None, Some("application/json")] {
            let result = wire_query(&router, Method::POST, uri, json!({"sql":sql}), accept).await;
            assert_eq!(wire_rows(&result), vec![json!({"n":10017})]);
        }
    }
    for method in [Method::GET, Method::POST] {
        for accept in [None, Some("application/json")] {
            let first = wire_query(&router, method.clone(), uri, json!({}), accept).await;
            let mut rows = wire_rows(&first);
            assert_eq!(rows.len(), 10000);
            let second = wire_query(&router, Method::POST, uri, json!({
                "epoch":first.1["x-velorix-logical-epoch"].to_str().unwrap().parse::<u64>().unwrap(),
                "page_token":first.1["x-velorix-next-page-token"].to_str().unwrap()
            }), accept).await;
            let rest = wire_rows(&second);
            assert_eq!(rest.len(), 17);
            assert!(!second.1.contains_key("x-velorix-next-page-token"));
            rows.extend(rest);
            let ids = rows
                .iter()
                .map(|row| row["key_col"].as_str().unwrap())
                .collect::<BTreeSet<_>>();
            assert_eq!(ids.len(), 10017);
        }
    }
    let current = publish_current_checkpoint_fixture(&state, "large_output").await;
    let router = app(current);
    for sql in [
        "SELECT COUNT(*) AS n FROM large_output",
        "WITH input_rows AS (SELECT * FROM large_output) SELECT COUNT(*) AS n FROM input_rows",
    ] {
        for accept in [None, Some("application/json")] {
            let result = wire_query(&router, Method::POST, uri, json!({"sql":sql}), accept).await;
            assert_eq!(wire_rows(&result), vec![json!({"n":10017})]);
        }
    }
}

#[tokio::test]
async fn generic_direct_http_source_budgets_reject_before_page_reads() {
    let (state, router, counts) = generic_fixture().await;
    let policies = [
        QueryPolicy {
            max_scan_files: Some(0),
            ..QueryPolicy::default()
        },
        QueryPolicy {
            max_object_requests: Some(1),
            ..QueryPolicy::default()
        },
        QueryPolicy {
            max_scan_bytes: Some(1),
            ..QueryPolicy::default()
        },
        QueryPolicy {
            memory_limit_bytes: Some(32),
            ..QueryPolicy::default()
        },
    ];
    for (index, policy) in policies.into_iter().enumerate() {
        let id = format!("source-budget-{index}");
        state
            .query_policy_catalog()
            .unwrap()
            .create_for_production_table_scan("default", &id, policy)
            .await
            .unwrap();
        tests::set_test_active_view_query_policy(&state, "format_group", Some(id)).await;
        for method in [Method::GET, Method::POST] {
            for accept in [None, Some("application/json")] {
                counts.clear();
                let result = wire_query(
                    &router,
                    method.clone(),
                    "/v1/views/format_group/query",
                    json!({}),
                    accept,
                )
                .await;
                assert_eq!(
                    result.0,
                    StatusCode::BAD_REQUEST,
                    "policy={index}: {}",
                    String::from_utf8_lossy(&result.2)
                );
                assert!(!counts
                    .get_paths()
                    .iter()
                    .any(|path| path.starts_with("v1/standing-runtime-output-pages/")));
                if index == 1 {
                    assert!(
                        counts
                            .get_paths()
                            .iter()
                            .filter(|path| path.starts_with("v1/standing-runtime-"))
                            .count()
                            <= 1
                    );
                }
            }
        }
        tests::set_test_active_view_query_policy(
            &state,
            "format_group",
            Some("format-policy".to_string()),
        )
        .await;
    }
}

// Publish a second checkpoint with the current checkpoint and output codecs.
async fn publish_current_checkpoint_fixture(state: &ApiState, view: &str) -> ApiState {
    let active = tests::read_test_active_view(state, view).await.unwrap();
    let identity = active_standing_runtime_identity(&active).unwrap();
    let mut record = read_latest_standing_runtime_checkpoint(state, identity, view)
        .await
        .unwrap()
        .unwrap();
    let previous = state
        .meta_store
        .as_ref()
        .unwrap()
        .read_standing_runtime_checkpoint(&identity.tenant_id, &identity.program_id, view)
        .await
        .unwrap()
        .unwrap();
    // Publish the same complete materialized state at a new epoch through the
    // normal metadata CAS. Retain the existing admission and activation state.
    record.checkpoint.logical_epoch += 1;
    for frontier in &mut record.checkpoint.output_frontiers {
        frontier.committed_epoch = record.checkpoint.logical_epoch;
    }
    let (state_key, state_record) =
        standing_runtime_state_payload_record_for_checkpoint(&record.checkpoint, view).unwrap();
    persist_standing_runtime_state_payload(state, &state_key, &state_record)
        .await
        .unwrap();
    record.checkpoint.state_root.object_key = state_key.as_str().into();
    let key = ObjectKey::standing_runtime_checkpoint(
        &identity.tenant_id,
        &identity.program_id,
        view,
        record.checkpoint.logical_epoch,
        &record.checkpoint.state_root.content_hash,
    )
    .unwrap();
    record.checkpoint_key = key.as_str().into();
    record.checkpoint.output_manifest_refs.clear();
    record.inline_output_manifest = None;
    record.inline_output_deltas = None;
    record.inline_output_pages = None;
    let publication = standing_runtime_output_manifest_record_for_checkpoint_with_limits(
        &record.checkpoint,
        view,
        &key,
        state.runtime_resource_limits(),
        true,
    )
    .unwrap()
    .expect("generic checkpoint should use the native Arrow page publication");
    assert!(materialized_output_pages::is_materialized_codec(
        &publication.manifest_record.output_encoding
    ));
    for (key, page) in &publication.page_records {
        put_standing_runtime_output_page(state, key, page)
            .await
            .unwrap();
    }
    put_standing_runtime_output_manifest(
        state,
        &publication.manifest_key,
        &publication.manifest_record,
    )
    .await
    .unwrap();
    record.checkpoint.output_manifest_refs.push(format!(
        "{STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX}{}",
        publication.manifest_key.as_str()
    ));
    record.previous_checkpoint = Some(previous.clone());
    record.manifest_hash.clear();
    state
        .store
        .put(
            &Path::from(record.checkpoint_key.as_str()),
            bytes::Bytes::from(
                checkpoint_record::encode(&record, checkpoint_record::MAX_ENCODED_RECORD_BYTES)
                    .unwrap(),
            )
            .into(),
        )
        .await
        .unwrap();
    let legacy = state.clone();
    let owner = legacy
        .acquire_standing_runtime_owner(identity, view)
        .await
        .unwrap()
        .unwrap();
    publish_standing_runtime_checkpoint_pointer(
        &legacy,
        Some(previous),
        standing_runtime_checkpoint_pointer_from_record(&record),
        Some(owner),
        None,
    )
    .await
    .unwrap();
    legacy
}

#[tokio::test]
async fn generic_http_source_budgets_apply_with_cache_disabled_and_warmed() {
    let (original, _, counts) = generic_fixture().await;
    let current = publish_current_checkpoint_fixture(&original, "format_group").await;
    let directory = tempfile::tempdir().unwrap();
    let cache = Arc::new(
        crate::materialized_read_cache::MaterializedReadCache::open(
            crate::materialized_read_cache::MaterializedReadCacheConfig {
                directory: directory.path().to_owned(),
                memory_bytes: 1024 * 1024,
                disk_bytes: 8 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    for cached in [false, true] {
        let mut state = current.clone();
        if cached {
            state = state.with_materialized_read_cache(cache.clone());
        }
        // Two successful reads populate and hit the descriptor/manifest cache.
        let router = app(state.clone());
        for _ in 0..2 {
            assert_eq!(
                wire_rows(
                    &wire_query(
                        &router,
                        Method::GET,
                        "/v1/views/format_group/query",
                        json!({}),
                        None
                    )
                    .await
                )
                .len(),
                3
            );
        }
        for (index, policy) in [
            QueryPolicy {
                max_scan_files: Some(0),
                ..QueryPolicy::default()
            },
            QueryPolicy {
                max_object_requests: Some(2),
                ..QueryPolicy::default()
            },
            QueryPolicy {
                max_scan_bytes: Some(1),
                ..QueryPolicy::default()
            },
            QueryPolicy {
                memory_limit_bytes: Some(32),
                ..QueryPolicy::default()
            },
        ]
        .into_iter()
        .enumerate()
        {
            let id = format!("current-budget-{cached}-{index}");
            state
                .query_policy_catalog()
                .unwrap()
                .create_for_production_table_scan("default", &id, policy)
                .await
                .unwrap();
            tests::set_test_active_view_query_policy(&state, "format_group", Some(id)).await;
            for method in [Method::GET, Method::POST] {
                for accept in [None, Some("application/json")] {
                    counts.clear();
                    let result = wire_query(
                        &router,
                        method.clone(),
                        "/v1/views/format_group/query",
                        json!({}),
                        accept,
                    )
                    .await;
                    assert_eq!(
                        result.0,
                        StatusCode::BAD_REQUEST,
                        "cached={cached} policy={index}: {}",
                        String::from_utf8_lossy(&result.2)
                    );
                    assert!(!counts
                        .get_paths()
                        .iter()
                        .any(|p| p.starts_with("v1/standing-runtime-output-pages/")));
                }
            }
        }
        tests::set_test_active_view_query_policy(
            &state,
            "format_group",
            Some("format-policy".to_string()),
        )
        .await;
    }
    cache.close().await.unwrap();
}

#[tokio::test]
async fn generic_no_meta_discovery_is_bounded_and_detects_concurrent_new_head() {
    let (original, _, counts) = generic_fixture().await;
    let current = publish_current_checkpoint_fixture(&original, "format_group").await;
    let active = tests::read_test_active_view(&current, "format_group")
        .await
        .unwrap();
    let identity = active_standing_runtime_identity(&active).unwrap();
    let schema = &active.spec.output_relations[0];
    let mut no_meta = current.clone();
    no_meta.meta_store = None;
    // Discovery must account for every poll, not just LIST creation.
    for budget in [1, 2] {
        counts.clear();
        let error = crate::query_serving::legacy_materialized_page(
            &no_meta,
            "format_group",
            identity,
            &schema.relation_id,
            schema,
            SnapshotPageRequest::default(),
            false,
            QueryPolicy {
                max_object_requests: Some(budget),
                ..QueryPolicy::default()
            },
            0,
            0,
        )
        .await
        .unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(
            counts.get_paths().is_empty(),
            "discovery exceeded budget before descriptor GET"
        );
    }
    let page = crate::query_serving::legacy_materialized_page(
        &no_meta,
        "format_group",
        identity,
        &schema.relation_id,
        schema,
        SnapshotPageRequest::default(),
        false,
        QueryPolicy::default(),
        0,
        0,
    )
    .await
    .unwrap();
    assert_eq!(
        page.batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        3
    );

    // Pause between descriptor and state reads using the object-store test adapter.
    // The producer publishes through the existing owner/CAS path while the reader
    // is still consuming the previous immutable checkpoint.
    no_meta.store = Arc::new(object_store::throttle::ThrottledStore::new(
        current.store.clone(),
        object_store::throttle::ThrottleConfig {
            wait_get_per_call: Duration::from_millis(20),
            ..Default::default()
        },
    ));
    counts.clear();
    let reader = crate::query_serving::legacy_materialized_page(
        &no_meta,
        "format_group",
        identity,
        &schema.relation_id,
        schema,
        SnapshotPageRequest::default(),
        false,
        QueryPolicy::default(),
        0,
        0,
    );
    let producer = async {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if counts
                    .get_paths()
                    .iter()
                    .any(|p| p.ends_with(".checkpoint.arrow"))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        publish_current_checkpoint_fixture(&current, "format_group").await;
    };
    let (result, ()) = tokio::join!(reader, producer);
    assert_eq!(result.unwrap_err().status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn public_explain_uses_only_published_output_and_returns_exact_df56_plans() {
    const VIEW: &str = "published_amounts";
    const DIRECT: &str = "/v1/views/published_amounts/query";
    const SQL: &str = "/* read only */ ExPlAiN SELECT * FROM published_amounts";

    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
        Arc::new(InMemory::new()),
        counts.clone(),
    ));
    let (state, _) =
        test_api_state_with_in_memory_meta(store.clone(), "explain-owner", false).await;
    let state = state.with_experimental_advanced_view_features(false);
    let meta = state.meta_store.clone().unwrap();
    let owner = state.owner_id.clone();
    let router = app(state);
    let checkpoint = || async {
        meta.read_standing_runtime_checkpoint("default", VIEW, VIEW)
            .await
            .unwrap()
    };
    let assert_read_only = || {
        let ops = counts.logical_snapshot();
        assert_eq!(ops.put_attempts, 0, "{ops:?}");
        assert_eq!(ops.multipart_starts, 0, "{ops:?}");
        assert_eq!(ops.copy_attempts, 0, "{ops:?}");
        assert_eq!(ops.delete_stream_calls, 0, "{ops:?}");
        let paths = counts.get_paths();
        assert!(
            !paths
                .iter()
                .any(|path| path.starts_with("v1/ingest-staging/")),
            "{paths:?}"
        );
    };
    let catalog = test_relation_catalog_for_e2e(
        "raw_amounts",
        &[("amount", VelorixLogicalTypeV1::Int64, false)],
    );
    for (uri, body) in [
        ("/v1/relations", public_relation_registration(&catalog)),
        (
            "/v1/views",
            json!({
                "view_id": VIEW, "input_relation_id":"raw_amounts",
                "input_relation_version":"2026-08-14.v1",
                "sql":"SELECT amount FROM raw_amounts WHERE amount > 0"
            }),
        ),
        (
            "/v1/relations/raw_amounts/ingest",
            json!({
                "relation_version":"2026-08-14.v1", "stream_id":"explain-stream",
                "partition_id":0, "start_offset_inclusive":0, "rows":[{"amount":7}]
            }),
        ),
    ] {
        let (status, body) = call_json(&router, Method::POST, uri, body).await;
        assert_eq!(status, StatusCode::CREATED, "{uri}: {body}");
    }
    assert!(checkpoint().await.is_none());
    counts.clear();
    for uri in [DIRECT, "/v1/query"] {
        let (status, body) = call_json(&router, Method::POST, uri, json!({"sql":SQL})).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{uri}: {body}");
        assert!(body.to_string().contains("MATERIALIZATION_LAG"), "{body}");
        for sql in [
            "-- not a plan-only request\nEXPLAIN ANALYZE SELECT * FROM published_amounts",
            "EXPLAIN (ANALYZE true) SELECT * FROM published_amounts",
            "EXPLAIN INSERT INTO published_amounts VALUES (1)",
            "EXPLAIN SELECT * INTO copied FROM published_amounts",
            "EXPLAIN SELECT * FROM published_amounts; SELECT 1",
            "EXPLAIN SELECT * FROM raw_amounts",
            "EXPLAIN SELECT * FROM missing_view",
            "EXPLAIN SELECT 1",
        ] {
            let (status, body) = call_json(&router, Method::POST, uri, json!({"sql":sql})).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {sql}: {body}");
        }
        let (status, body) = call_json(
            &router,
            Method::POST,
            uri,
            json!({"sql":SQL, "parameters":{"amount":7}}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
    }
    let (status, body) = call_json(
        &router,
        Method::POST,
        DIRECT,
        json!({"sql":SQL, "materialization":{}}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(checkpoint().await.is_none());
    assert_read_only();

    activate_fixture_view(&router, VIEW).await;
    let published = checkpoint().await.expect("backfill published a checkpoint");
    drop(router);
    let reader = restart_test_api_state_with_store(meta.clone(), owner, store, "explain", false)
        .await
        .with_experimental_advanced_view_features(false);
    let router = app(reader);
    counts.clear();
    // DataFusion 56.0.0 text, including the physical plan's final newline.
    let expected = vec![
        json!({"plan_type":"logical_plan", "plan":"TableScan: published_amounts projection=[amount]"}),
        json!({"plan_type":"physical_plan", "plan":"DataSourceExec: partitions=1, partition_sizes=[1]\n"}),
    ];
    for (uri, body) in [
        (DIRECT, json!({"sql":SQL, "epoch":published.logical_epoch})),
        (DIRECT, json!({"sql":SQL})),
        ("/v1/query", json!({"sql":SQL})),
    ] {
        for accept in [
            Some("application/json"),
            Some("application/vnd.apache.arrow.stream"),
        ] {
            let result = wire_query(&router, Method::POST, uri, body.clone(), accept).await;
            assert_eq!(wire_rows(&result), expected, "{uri}: {accept:?}");
            assert_eq!(
                result.1["x-velorix-logical-epoch"].to_str().unwrap(),
                published.logical_epoch.to_string()
            );
        }
    }
    let (status, body) = call_json(
        &router,
        Method::POST,
        DIRECT,
        json!({"sql":SQL, "epoch":published.logical_epoch + 1}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let after = checkpoint().await.unwrap();
    assert_eq!(after.checkpoint_key, published.checkpoint_key);
    assert_eq!(after.logical_epoch, published.logical_epoch);
    assert_read_only();
    assert!(counts
        .get_object_bytes()
        .iter()
        .any(|(path, bytes)| { path.starts_with("v1/standing-runtime-") && *bytes > 0 }));
}

#[tokio::test]
async fn advanced_single_view_and_multi_view_query_endpoint_matrix() {
    let state = tests::with_initialized_active_view_meta_store(
        test_api_state_with_store(Arc::new(InMemory::new()), "multi-view-query-owner", false).await,
        Arc::new(tests::DurableCapabilityMetaStore::new(
            InMemoryMetaStore::default(),
        )),
    )
    .await;
    let router = app(state);

    let orders = test_relation_catalog_for_e2e(
        "mv_orders",
        &[
            ("order_id", VelorixLogicalTypeV1::Utf8, false),
            ("customer_id", VelorixLogicalTypeV1::Utf8, false),
            ("amount", VelorixLogicalTypeV1::Int64, false),
        ],
    );
    let customers = test_relation_catalog_for_e2e(
        "mv_customers",
        &[
            ("customer_id", VelorixLogicalTypeV1::Utf8, false),
            ("region", VelorixLogicalTypeV1::Utf8, false),
        ],
    );
    for cat in [&orders, &customers] {
        let res = call_json(
            &router,
            Method::POST,
            "/v1/relations",
            public_relation_registration(cat),
        )
        .await;
        assert_eq!(res.0, StatusCode::CREATED, "{}", res.1);
    }

    let res = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id": "v_orders",
            "input_relation_id": "mv_orders",
            "input_relation_version": "2026-08-14.v1",
            "sql": "SELECT order_id, customer_id, amount FROM mv_orders WHERE amount > 0"
        }),
    )
    .await;
    assert_eq!(res.0, StatusCode::CREATED, "{}", res.1);
    let res = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id": "v_customers",
            "input_relation_id": "mv_customers",
            "input_relation_version": "2026-08-14.v1",
            "sql": "SELECT customer_id, region FROM mv_customers"
        }),
    )
    .await;
    assert_eq!(res.0, StatusCode::CREATED, "{}", res.1);

    let res = call_json(
        &router,
        Method::POST,
        "/v1/ingest",
        json!({
            "relation_id": "mv_orders",
            "relation_version": "2026-08-14.v1",
            "stream_id": "s-orders",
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
            "relation_id": "mv_customers",
            "relation_version": "2026-08-14.v1",
            "stream_id": "s-customers",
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

    activate_fixture_view(&router, "v_orders").await;
    activate_fixture_view(&router, "v_customers").await;

    // 1. Single-view constant-folded WHERE false (previously broke on optimized TableScan check)
    let empty = wire_query(
        &router,
        Method::POST,
        "/v1/views/v_orders/query",
        json!({"sql": "SELECT * FROM v_orders WHERE false"}),
        Some("application/json"),
    )
    .await;
    assert_eq!(empty.0, StatusCode::OK);
    assert!(wire_rows(&empty).is_empty());

    // 2. Plain SELECT * fast path
    let all = wire_query(
        &router,
        Method::POST,
        "/v1/views/v_orders/query",
        json!({"sql": "SELECT * FROM v_orders"}),
        Some("application/json"),
    )
    .await;
    assert_eq!(wire_rows(&all).len(), 3);

    // 3. Single-view advanced analytical SQL (ROLLUP, WINDOW + QUALIFY, INTERSECT/EXCEPT, scalar subquery)
    let rollup = wire_query(
        &router,
        Method::POST,
        "/v1/views/v_orders/query",
        json!({"sql": "SELECT customer_id, SUM(amount) AS total FROM v_orders GROUP BY ROLLUP(customer_id) ORDER BY customer_id NULLS LAST"}),
        Some("application/json"),
    )
    .await;
    assert_eq!(
        wire_rows(&rollup),
        vec![
            json!({"customer_id": "c1", "total": 40}),
            json!({"customer_id": "c2", "total": 20}),
            json!({"customer_id": null, "total": 60}),
        ]
    );

    let qualify = wire_query(
        &router,
        Method::POST,
        "/v1/views/v_orders/query",
        json!({"sql": "SELECT order_id, customer_id, amount FROM v_orders QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY amount DESC) = 1 ORDER BY customer_id"}),
        Some("application/json"),
    )
    .await;
    assert_eq!(
        wire_rows(&qualify),
        vec![
            json!({"order_id": "o2", "customer_id": "c1", "amount": 30}),
            json!({"order_id": "o3", "customer_id": "c2", "amount": 20}),
        ]
    );

    let subq = wire_query(
        &router,
        Method::POST,
        "/v1/views/v_orders/query",
        json!({"sql": "SELECT order_id FROM v_orders WHERE amount > (SELECT AVG(amount) FROM v_orders) ORDER BY order_id"}),
        Some("application/json"),
    )
    .await;
    assert_eq!(wire_rows(&subq), vec![json!({"order_id": "o2"})]);

    let except_q = wire_query(
        &router,
        Method::POST,
        "/v1/views/v_orders/query",
        json!({"sql": "SELECT customer_id FROM v_orders EXCEPT SELECT customer_id FROM v_orders WHERE amount = 20"}),
        Some("application/json"),
    )
    .await;
    assert_eq!(wire_rows(&except_q), vec![json!({"customer_id": "c1"})]);

    // 4. Multi-view POST /v1/query JOIN + CTE + Arrow IPC
    let joined = wire_query(
        &router,
        Method::POST,
        "/v1/query",
        json!({
            "sql": "WITH regional AS (SELECT c.region, o.amount FROM v_orders o JOIN v_customers c ON o.customer_id = c.customer_id) SELECT region, SUM(amount) AS total FROM regional GROUP BY region ORDER BY region"
        }),
        Some("application/json"),
    )
    .await;
    assert_eq!(joined.0, StatusCode::OK);
    assert_eq!(
        wire_rows(&joined),
        vec![
            json!({"region": "east", "total": 40}),
            json!({"region": "west", "total": 20}),
        ]
    );

    // 5. Multi-view POST /v1/query fails closed on raw source relation
    let denied = call_json(
        &router,
        Method::POST,
        "/v1/query",
        json!({"sql": "SELECT * FROM mv_orders"}),
    )
    .await;
    assert_eq!(denied.0, StatusCode::BAD_REQUEST, "{}", denied.1);
}

#[tokio::test]
async fn rest_global_date_extrema_survive_correction_retry_and_fresh_recovery() {
    const VIEW: &str = "date_bounds";
    const INGEST: &str = "/v1/relations/observations/ingest";

    async fn assert_bounds(router: &Router, names: [&str; 2], days: [i32; 2]) {
        const QUERY: &str = "/v1/views/date_bounds/query";
        let [low, high] = names;
        let (status, body) = call_query_until_ok(router, QUERY, json!({})).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["rows"], json!([{(low): days[0], (high): days[1]}]));

        let (status, headers, bytes) =
            wire_query(router, Method::POST, QUERY, json!({}), None).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&bytes)
        );
        assert_eq!(
            headers[header::CONTENT_TYPE],
            "application/vnd.apache.arrow.stream"
        );
        let reader = StreamReader::try_new(Cursor::new(bytes), None).unwrap();
        let schema = reader.schema();
        assert_eq!(schema.fields().len(), 2);
        let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
        for (index, name) in names.into_iter().enumerate() {
            let field = schema.field(index);
            assert_eq!(field.name(), name);
            assert_eq!(field.data_type(), &DataType::Date32);
            assert!(field.is_nullable());
            let values = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<Date32Array>()
                        .unwrap()
                        .iter()
                })
                .collect::<Vec<_>>();
            assert_eq!(values, [Some(days[index])], "{name}");
        }
    }

    for (sql, names) in [
        (
            "SELECT MIN(day_seen) AS first_day, MAX(day_seen) AS last_day FROM observations",
            ["first_day", "last_day"],
        ),
        (
            "SELECT MIN(day_seen), MAX(day_seen) FROM observations",
            ["min(observations.day_seen)", "max(observations.day_seen)"],
        ),
    ] {
        let counts = ObjectStoreAccessCounts::default();
        let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
            Arc::new(InMemory::new()),
            counts.clone(),
        ));
        let (state, raw_meta) =
            test_api_state_with_in_memory_meta(store.clone(), "date-bounds", false).await;
        let meta = Arc::clone(state.meta_store.as_ref().unwrap());
        let owner = state.owner_id.clone();
        let router = app(state.with_experimental_advanced_view_features(false));
        let (status, relation) = call_json(
            &router,
            Method::POST,
            "/v1/relations",
            json!({"catalog": {
                "relation_schema": {
                    "relation_id": "observations", "relation_name": "observations",
                    "relation_version": "v1",
                    "columns": [{
                        "column_id": "day_seen", "name": "day_seen", "ordinal": 0,
                        "logical_type": {"kind": "date"}, "physical_arrow_type": {"kind": "date32"},
                        "nullable": true
                    }],
                    "primary_key_column_ids": [], "allowed_operations": ["insert", "update"],
                    "event_time_column_id": null
                },
                "adapter_id": "incremental-adapter-generic-v1"
            }}),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{relation}");
        let (status, view) = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id": VIEW, "input_relation_id": "observations",
                "input_relation_version": "v1", "sql": sql
            }),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{sql}: {view}");
        let output = &view["output_relations"][0];
        assert_eq!(output["primary_key"], json!([]));
        let columns = output["columns"].as_array().unwrap();
        assert_eq!(columns.len(), 2);
        for (column, name) in columns.iter().zip(names) {
            assert_eq!(column["name"], name);
            assert_eq!(column["data_type"], json!({"kind": "date"}));
            assert_eq!(column["nullable"], true);
        }

        let batch = |offset: u64, rows: Value| {
            json!({
                "relation_version": "v1", "stream_id": "dates", "partition_id": 0,
                "start_offset_inclusive": offset, "rows": rows
            })
        };
        let initial = batch(
            0,
            json!([{"day_seen": "1970-01-04"}, {"day_seen": null}, {"day_seen": "1970-01-02"}]),
        );
        let (status, ingest) = call_json(&router, Method::POST, INGEST, initial).await;
        assert_eq!(status, StatusCode::CREATED, "{ingest}");
        assert_bounds(&router, names, [1, 3]).await;

        // Retract the maximum and replace it with a pre-epoch minimum at the next offset.
        let correction = batch(
            3,
            json!([{
                "operation": "update",
                "before": {"day_seen": "1970-01-04"},
                "after": {"day_seen": "1969-12-31"}
            }]),
        );
        let (status, update) = call_json(&router, Method::POST, INGEST, correction.clone()).await;
        assert_eq!(status, StatusCode::CREATED, "{update}");
        // An update consumes two offsets: retract the before row, then insert the after row.
        assert_eq!(
            update["batches"][0]["descriptor"]["end_offset_exclusive"], 5,
            "{update}"
        );
        assert_bounds(&router, names, [-1, 1]).await;
        let checkpoint = || async {
            meta.read_standing_runtime_checkpoint("default", VIEW, VIEW)
                .await
                .unwrap()
                .expect("date bounds must be checkpointed")
        };
        let corrected = checkpoint().await;
        let (status, retry) = call_json(&router, Method::POST, INGEST, correction).await;
        assert_eq!(status, StatusCode::OK, "{retry}");
        assert_eq!(retry["outcome"], "duplicate");
        assert_bounds(&router, names, [-1, 1]).await;
        let retried = checkpoint().await;
        assert_eq!(retried.logical_epoch, corrected.logical_epoch);
        assert_eq!(retried.checkpoint_key, corrected.checkpoint_key);

        drop(router);
        raw_meta
            .set_partition_authority_clock_for_test(60_000)
            .await;
        counts.clear();
        let restored = restart_test_api_state_with_store(
            Arc::clone(&meta),
            owner,
            store,
            "date-bounds-restarted",
            true,
        )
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
        assert_bounds(&router, names, [-1, 1]).await;
        assert!(counts
            .get_object_bytes()
            .iter()
            .any(|(path, bytes)| path == &corrected.checkpoint_key && *bytes > 0));

        let recovered = checkpoint().await;
        let replace_min = |day: &str| {
            batch(
                5,
                json!([{
                    "operation": "update",
                    "before": {"day_seen": "1969-12-31"},
                    "after": {"day_seen": day}
                }]),
            )
        };
        // Reject the entire update, including the valid retraction, without consuming offset 5.
        let invalid = replace_min("1970-02-29");
        let (status, error) = call_json(&router, Method::POST, INGEST, invalid).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
        assert!(
            error["error"]
                .as_str()
                .unwrap()
                .contains("row.day_seen invalid date"),
            "{error}"
        );
        assert_bounds(&router, names, [-1, 1]).await;
        let rejected = checkpoint().await;
        assert_eq!(rejected.logical_epoch, recovered.logical_epoch);
        assert_eq!(rejected.checkpoint_key, recovered.checkpoint_key);

        let valid = replace_min("1970-01-06");
        let (status, applied) = call_json(&router, Method::POST, INGEST, valid).await;
        assert_eq!(status, StatusCode::CREATED, "{applied}");
        let descriptor = &applied["batches"][0]["descriptor"];
        assert_eq!(descriptor["start_offset_inclusive"], 5, "{applied}");
        assert_eq!(descriptor["end_offset_exclusive"], 7, "{applied}");
        assert_bounds(&router, names, [1, 5]).await;
        let published = checkpoint().await;
        assert!(published.logical_epoch > recovered.logical_epoch);
        assert!(!published.checkpoint_key.is_empty());
        assert_ne!(published.checkpoint_key, recovered.checkpoint_key);
    }
}

#[tokio::test]
async fn public_explain_nullable_join_preserves_exact_df56_plans_after_restart() {
    use super::bounded_demand_requests::post;

    // DataFusion 56.0.0 join_is_not_distinct_from.slt:58, before the SET
    // switching to tree format. Preserve the SQL and the two raw plan cells:
    // SLT numbers lines and prints '-' for each leading space, whereas the
    // HTTP contract retains spaces and the physical plan's final newline.
    const SQL: &str = "EXPLAIN SELECT t1.id AS t1_id, t2.id AS t2_id, t1.val, t2.val\nFROM t1\nJOIN t2 ON t1.val IS NOT DISTINCT FROM t2.val";
    const LOGICAL: &[u8] = concat!(
        "Projection: t1.id AS t1_id, t2.id AS t2_id, t1.val, t2.val\n",
        "  Inner Join: t1.val = t2.val\n",
        "    TableScan: t1 projection=[id, val]\n",
        "    TableScan: t2 projection=[id, val]",
    )
    .as_bytes();
    const PHYSICAL: &[u8] = concat!(
        "ProjectionExec: expr=[id@0 as t1_id, id@2 as t2_id, val@1 as val, val@3 as val]\n",
        "  HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(val@1, val@1)], NullsEqual: true\n",
        "    DataSourceExec: partitions=1, partition_sizes=[1]\n",
        "    DataSourceExec: partitions=1, partition_sizes=[1]\n",
    )
    .as_bytes();

    async fn assert_plans(router: &Router, epoch: u64) {
        for accept in ["application/json", "application/vnd.apache.arrow.stream"] {
            let response = wire_query(
                router,
                Method::POST,
                "/v1/query",
                json!({"sql": SQL}),
                Some(accept),
            )
            .await;
            let rows = wire_rows(&response);
            assert_eq!(response.1[header::CONTENT_TYPE], accept);
            assert_eq!(
                response.1["x-velorix-logical-epoch"].to_str().unwrap(),
                epoch.to_string()
            );
            assert!(!response.1.contains_key("x-velorix-next-page-token"));
            if accept == "application/json" {
                let body: Value = serde_json::from_slice(&response.2).unwrap();
                assert_eq!(body["logical_epoch"], epoch);
                assert!(body.get("next_page_token").is_none());
            } else {
                let reader = StreamReader::try_new(Cursor::new(&response.2), None).unwrap();
                let schema = reader.schema();
                assert_eq!(
                    schema.metadata()["velorix.logical_epoch"],
                    epoch.to_string()
                );
                assert_eq!(schema.fields().len(), 2);
                for (field, name) in schema.fields().iter().zip(["plan_type", "plan"]) {
                    assert_eq!(field.name(), name);
                    assert_eq!(field.data_type(), &DataType::Utf8);
                    assert!(!field.is_nullable());
                }
            }
            assert_eq!(rows.len(), 2, "{accept}: {rows:?}");
            for (row, (label, plan)) in rows
                .iter()
                .zip([("logical_plan", LOGICAL), ("physical_plan", PHYSICAL)])
            {
                assert_eq!(row.as_object().unwrap().len(), 2);
                assert_eq!(row["plan_type"], label);
                assert_eq!(
                    row["plan"].as_str().unwrap().as_bytes(),
                    plan,
                    "{accept}: {row}"
                );
            }
        }
    }

    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
        Arc::new(InMemory::new()),
        counts.clone(),
    ));
    let (state, _) =
        test_api_state_with_in_memory_meta(store.clone(), "explain-join-owner", false).await;
    let state = state.with_experimental_advanced_view_features(false);
    let meta = state.meta_store.clone().unwrap();
    let owner = state.owner_id.clone();
    let router = app(state);
    let checkpoints = || async {
        [
            meta.read_standing_runtime_checkpoint("default", "t1", "t1")
                .await
                .unwrap(),
            meta.read_standing_runtime_checkpoint("default", "t2", "t2")
                .await
                .unwrap(),
        ]
    };
    let assert_read_only = || {
        let ops = counts.logical_snapshot();
        assert_eq!(ops.put_attempts, 0, "{ops:?}");
        assert_eq!(ops.multipart_starts, 0, "{ops:?}");
        assert_eq!(ops.copy_attempts, 0, "{ops:?}");
        assert_eq!(ops.delete_stream_calls, 0, "{ops:?}");
        let paths = counts.get_paths();
        assert!(
            paths
                .iter()
                .all(|p| !p.starts_with("v1/ingest-staging/") && !p.starts_with("v1/ingest/")),
            "{paths:?}"
        );
    };

    // The fixture's two nullable INT columns and four rows per side. Only
    // the projections are admitted as views; the join is read-time SQL.
    for (view, source, rows) in [
        (
            "t1",
            "raw_t1",
            json!([
                {"id":1,"val":10}, {"id":2,"val":null}, {"id":3,"val":30}, {"id":6,"val":null}
            ]),
        ),
        (
            "t2",
            "raw_t2",
            json!([
                {"id":1,"val":10}, {"id":2,"val":null}, {"id":4,"val":40}, {"id":6,"val":6}
            ]),
        ),
    ] {
        post(
            &router,
            "/v1/relations",
            json!({"catalog": {
                "relation_schema": {
                    "relation_id":source, "relation_name":source, "relation_version":"v1",
                    "columns":[
                        {"column_id":"id","name":"id","ordinal":0,"nullable":true,
                         "logical_type":{"kind":"int32"},"physical_arrow_type":{"kind":"int32"}},
                        {"column_id":"val","name":"val","ordinal":1,"nullable":true,
                         "logical_type":{"kind":"int32"},"physical_arrow_type":{"kind":"int32"}}
                    ],
                    "primary_key_column_ids":[], "allowed_operations":["insert"],
                    "event_time_column_id":null
                },
                "adapter_id":CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID
            }}),
            StatusCode::CREATED,
        )
        .await;
        post(
            &router,
            "/v1/views",
            json!({
                "view_id":view, "input_relation_id":source, "input_relation_version":"v1",
                "sql":format!("SELECT id, val FROM {source}")
            }),
            StatusCode::CREATED,
        )
        .await;
        post(
            &router,
            &format!("/v1/relations/{source}/ingest"),
            json!({
                "relation_version":"v1", "stream_id":source, "partition_id":0,
                "start_offset_inclusive":0, "rows":rows
            }),
            StatusCode::CREATED,
        )
        .await;
    }

    // Neither an entirely cold join nor a join missing just one published
    // input may trigger demand work or return a partial plan.
    for next in ["t1", "t2"] {
        let before = checkpoints().await;
        assert_eq!(before[0].is_some(), next == "t2");
        assert!(before[1].is_none());
        counts.clear();
        let (status, body) =
            call_json(&router, Method::POST, "/v1/query", json!({"sql": SQL})).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["details"]["code"], "MATERIALIZATION_LAG");
        if next == "t2" {
            assert_eq!(body["details"]["view_id"], "t2");
        }
        assert!(body.get("rows").is_none());
        assert_eq!(checkpoints().await, before);
        assert_read_only();
        activate_fixture_view(&router, next).await;
    }

    let published = checkpoints().await;
    let [Some(left), Some(right)] = &published else {
        panic!("both views must have a published checkpoint");
    };
    let epoch = left.logical_epoch.max(right.logical_epoch);
    counts.clear();
    for uri in ["/v1/views/t1/query", "/v1/views/t2/query"] {
        let (status, body) = call_json(&router, Method::POST, uri, json!({"sql": SQL})).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert!(body["error"]
            .as_str()
            .unwrap()
            .contains("only the requested materialized output"));
    }
    assert_plans(&router, epoch).await;
    assert_eq!(checkpoints().await, published);
    assert_read_only();

    drop(router);
    let reader =
        restart_test_api_state_with_store(meta.clone(), owner, store, "explain-join", false)
            .await
            .with_experimental_advanced_view_features(false);
    let router = app(reader);
    counts.clear();
    assert_plans(&router, epoch).await;
    assert_eq!(checkpoints().await, published);
    assert_read_only();
    let reads = counts.get_object_bytes();
    for pointer in [left, right] {
        assert!(
            reads
                .iter()
                .any(|(path, bytes)| path == &pointer.checkpoint_key && *bytes > 0),
            "missing cold checkpoint read for {}: {reads:?}",
            pointer.view_id
        );
    }
}

#[tokio::test]
async fn public_explain_df56_count_tracks_only_published_updates_across_restart() {
    use super::bounded_demand_requests::post;

    const DIRECT: &str = "/v1/views/t/query";
    const INGEST: &str = "/v1/relations/raw_t/ingest";
    // DF 56.0.0 aggregate.slt:9548-9558. The HTTP cells have real spaces
    // instead of SLT's numbered dashes. Only the physical cell ends in LF.
    const SQL: &str = "explain select count(1), count(*) from t;";
    const LOGICAL: &str = concat!(
        "Projection: count(Int64(1)), count(Int64(1)) AS count(*)\n",
        "  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]\n",
        "    TableScan: t projection=[]",
    );
    const ONE: &str = concat!(
        "ProjectionExec: expr=[count(Int64(1))@0 as count(Int64(1)), count(Int64(1))@0 as count(*)]\n",
        "  ProjectionExec: expr=[1 as count(Int64(1))]\n",
        "    PlaceholderRowExec\n",
    );
    const TWO: &str = concat!(
        "ProjectionExec: expr=[count(Int64(1))@0 as count(Int64(1)), count(Int64(1))@0 as count(*)]\n",
        "  ProjectionExec: expr=[2 as count(Int64(1))]\n",
        "    PlaceholderRowExec\n",
    );

    async fn assert_plans(router: &Router, epoch: u64, physical: &str) {
        let expected = vec![
            json!({"plan_type":"logical_plan", "plan":LOGICAL}),
            json!({"plan_type":"physical_plan", "plan":physical}),
        ];
        for uri in [DIRECT, "/v1/query"] {
            for accept in ["application/json", "application/vnd.apache.arrow.stream"] {
                let result =
                    wire_query(router, Method::POST, uri, json!({"sql":SQL}), Some(accept)).await;
                assert_eq!(wire_rows(&result), expected, "{uri}: {accept}");
                assert_eq!(result.1[header::CONTENT_TYPE], accept);
                assert_eq!(
                    result.1["x-velorix-logical-epoch"].to_str().unwrap(),
                    epoch.to_string()
                );
            }
        }
    }

    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
        Arc::new(InMemory::new()),
        counts.clone(),
    ));
    let (state, _) =
        test_api_state_with_in_memory_meta(store.clone(), "explain-count", false).await;
    let meta = state.meta_store.clone().unwrap();
    let owner = state.owner_id.clone();
    let router = app(state.with_experimental_advanced_view_features(false));
    let checkpoint = || async {
        meta.read_standing_runtime_checkpoint("default", "t", "t")
            .await
            .unwrap()
            .expect("ordinary query must publish t")
    };
    let assert_read_only = || {
        let ops = counts.logical_snapshot();
        assert_eq!(ops.put_attempts, 0, "{ops:?}");
        assert_eq!(ops.multipart_starts, 0, "{ops:?}");
        assert_eq!(ops.copy_attempts, 0, "{ops:?}");
        assert_eq!(ops.delete_stream_calls, 0, "{ops:?}");
        for path in counts.get_paths() {
            assert!(
                !path.starts_with("v1/ingest-staging/") && !path.starts_with("v1/ingest/"),
                "{path}"
            );
        }
    };

    post(
        &router,
        "/v1/relations",
        json!({"catalog": {
            "relation_schema": {
                "relation_id":"raw_t", "relation_name":"raw_t", "relation_version":"v1",
                "columns":[{"column_id":"a","name":"a","ordinal":0,"nullable":true,
                    "logical_type":{"kind":"int32"},"physical_arrow_type":{"kind":"int32"}}],
                "primary_key_column_ids":[], "allowed_operations":["insert","update"],
                "event_time_column_id":null
            },
            "adapter_id":CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID
        }}),
        StatusCode::CREATED,
    )
    .await;
    post(
        &router,
        "/v1/views",
        json!({
            "view_id":"t", "input_relation_id":"raw_t", "input_relation_version":"v1",
            "sql":"SELECT a FROM raw_t WHERE a > 0"
        }),
        StatusCode::CREATED,
    )
    .await;
    let batch = |offset: u64, rows: Value| {
        json!({
            "relation_version":"v1", "stream_id":"raw_t", "partition_id":0,
            "start_offset_inclusive":offset, "rows":rows
        })
    };
    let initial = batch(0, json!([{"a":1},{"a":-1}]));
    post(&router, INGEST, initial, StatusCode::CREATED).await;
    let first = post(&router, DIRECT, json!({}), StatusCode::OK).await;
    assert_eq!(first["rows"], json!([{"a":1}]));
    let before = checkpoint().await;
    counts.clear();
    assert_plans(&router, before.logical_epoch, ONE).await;
    assert_eq!(checkpoint().await, before);
    assert_read_only();

    // The update moves a row into the filter. EXPLAIN must not consume the
    // pending correction, even if the caller tries to smuggle in other work.
    let update = batch(
        2,
        json!([{"operation":"update","before":{"a":-1},"after":{"a":2}}]),
    );
    post(&router, INGEST, update, StatusCode::CREATED).await;
    counts.clear();
    for uri in [DIRECT, "/v1/query"] {
        for (sql, reason) in [
            (
                concat!(
                    "EXPLAIN SELECT a FROM t WHERE EXISTS ",
                    "(SELECT 1 FROM read_parquet('unregistered://fixture/input.parquet'))"
                ),
                "local, unqualified table references",
            ),
            ("EXPLAIN DELETE FROM t", "only read-only"),
            (
                "SELECT * FROM t; /* second */ EXPLAIN ANALYZE SELECT * FROM t",
                "exactly one SQL statement",
            ),
            (
                "EXPLAIN SELECT * FROM t; DROP TABLE t",
                "exactly one SQL statement",
            ),
        ] {
            let (status, body) = call_json(&router, Method::POST, uri, json!({"sql":sql})).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {sql}: {body}");
            assert!(
                body["error"].as_str().unwrap().contains(reason),
                "{uri}: {sql}: {body}"
            );
            assert!(body.get("rows").is_none());
        }
    }
    // Reject unsafe statements before opening even the published checkpoint.
    assert!(!counts.get_paths().contains(&before.checkpoint_key));
    assert_eq!(checkpoint().await, before);
    assert_read_only();
    assert_plans(&router, before.logical_epoch, ONE).await;
    assert_eq!(checkpoint().await, before);
    assert_read_only();

    // Only the ordinary query advances demand. Its rows now match the
    // pinned CREATE TABLE t (a int) AS VALUES (1), (2) fixture.
    let current = post(
        &router,
        DIRECT,
        json!({"sql":"SELECT a FROM t ORDER BY a"}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(current["rows"], json!([{"a":1},{"a":2}]));
    let after = checkpoint().await;
    assert!(after.logical_epoch > before.logical_epoch);
    assert_ne!(after.checkpoint_key, before.checkpoint_key);
    counts.clear();
    let (status, body) = call_json(
        &router,
        Method::POST,
        DIRECT,
        json!({"sql":SQL, "epoch":before.logical_epoch}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    // aggregate.slt:9500-9501 is read-only, but fails during DF planning.
    for uri in [DIRECT, "/v1/query"] {
        let (status, body) = call_json(
            &router,
            Method::POST,
            uri,
            json!({"sql":"explain select count(1), count(1) from t;"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .contains("Projections require unique expression names"),
            "{uri}: {body}"
        );
        assert!(body.get("rows").is_none());
    }
    assert_plans(&router, after.logical_epoch, TWO).await;
    assert_eq!(checkpoint().await, after);
    assert_read_only();

    drop(router);
    let restarted =
        restart_test_api_state_with_store(meta.clone(), owner, store, "explain-count", false)
            .await
            .with_experimental_advanced_view_features(false);
    let router = app(restarted);
    counts.clear();
    assert_plans(&router, after.logical_epoch, TWO).await;
    assert_eq!(checkpoint().await, after);
    assert_read_only();
    assert!(counts
        .get_object_bytes()
        .iter()
        .any(|(path, bytes)| path == &after.checkpoint_key && *bytes > 0));
}
