// The registry stores DDL, but the public API takes one SELECT per declaration.
// Bind only the known chain shapes; never rewrite aliases or aggregate arguments.
struct RegistryChainStage<'a> {
    name: &'a str,
    sql: &'a str,
    inputs: &'static [&'static str],
    key: &'static str,
    measure: &'static str,
}

struct RegistryChain<'a> {
    case: &'a PublicSqlCase,
    stages: Vec<RegistryChainStage<'a>>,
}

impl<'a> RegistryChain<'a> {
    fn new(case: &'a PublicSqlCase) -> Self {
        let mut statements = case.sql.split(';');
        let mut stages = Vec::new();
        let mut stage = |name, inputs, key, measure| {
            let (actual, sql) = statements
                .next()
                .and_then(|ddl| ddl.trim().strip_prefix("CREATE MATERIALIZED VIEW "))
                .and_then(|ddl| ddl.split_once(" AS "))
                .unwrap_or_else(|| panic!("{case}: missing declaration for {name}"));
            assert_eq!(actual, name, "{case}");
            assert!(sql.starts_with("SELECT "), "{case}: {sql}");
            stages.push(RegistryChainStage {
                name: actual,
                sql,
                inputs,
                key,
                measure,
            });
        };
        stage("customer_totals", &["orders"], "customer_id", "total");
        stage(
            "region_totals",
            &["customers", "customer_totals"],
            "region",
            "total",
        );
        if case.case_id == "sql_window.034" {
            stage("region_count", &["region_totals"], "region", "count");
        }
        assert!(statements.next().is_none(), "{case}: extra stage");
        Self { case, stages }
    }

    async fn declare(&self, router: &Router) {
        let case = self.case;
        let fields = [
            "order_id",
            "customer_id",
            "product_id",
            "amount",
            "event_time",
        ];
        for (id, columns) in [
            ("orders", fields.as_slice()),
            ("customers", &["customer_id", "region"]),
        ] {
            let response = case
                .create(router, id, "/v1/relations", registration(id, columns))
                .await;
            assert_eq!(response["relation_id"], id, "{case}: {response}");
            assert_eq!(response["relation_version"], "v1", "{case}: {response}");
        }
        for stage in &self.stages {
            let name = stage.name;
            let inputs = stage
                .inputs
                .iter()
                .map(|id| json!({"relation_id":id, "relation_version":"v1"}))
                .collect::<Vec<_>>();
            let view = case
                .create(
                    router,
                    name,
                    "/v1/views",
                    json!({"view_id":name, "input_relation_refs":inputs, "sql":stage.sql}),
                )
                .await;
            assert_eq!(view["view_id"], name, "{case}: {view}");
            let outputs = view["output_relations"].as_array().unwrap();
            assert_eq!(outputs.len(), 1, "{case}: {view}");
            let output = &outputs[0];
            assert_eq!(output["relation_id"], name, "{case}: {output}");
            assert_eq!(output["relation_version"], "v1", "{case}: {output}");
            assert_eq!(
                output["primary_key"],
                // The generic join plan publishes a signed bag, not a keyed scan.
                if stage.inputs.len() > 1 {
                    json!([])
                } else {
                    json!([stage.key])
                },
                "{case}: {output}"
            );
            assert_eq!(
                output["columns"],
                json!([
                    {"name":stage.key, "data_type":{"kind":"utf8"}, "nullable":false},
                    {"name":stage.measure, "data_type":{"kind":"int64"}, "nullable":stage.measure == "total"}
                ]),
                "{case} [{name}] REST schema"
            );
        }
        let customers = CUSTOMERS
            .iter()
            .map(|(id, region)| json!({"customer_id":id, "region":region}))
            .collect::<Vec<_>>();
        case.create(
            router,
            "customers",
            "/v1/relations/customers/ingest",
            json!({
                "relation_version":"v1", "stream_id":"customers", "partition_id":0,
                "start_offset_inclusive":0, "rows":customers
            }),
        )
        .await;
    }

    async fn assert_rows(&self, router: &Router, phase: &str, orders: &[Order]) {
        self.assert_join_rows(router, phase, orders, CUSTOMERS)
            .await;
    }

    async fn assert_join_rows(
        &self,
        router: &Router,
        phase: &str,
        orders: &[Order],
        customers: &[(&str, &str)],
    ) {
        let case = self.case;
        // Materialize each original SELECT in a fresh DF56 context. Only oracle
        // batches, never REST results, become inputs to the next SELECT.
        let ctx = registry_context(orders, customers);
        for stage in &self.stages {
            let batches = ctx
                .sql(stage.sql)
                .await
                .unwrap_or_else(|err| panic!("{case} [{phase}] plan {}: {err}", stage.name))
                .collect()
                .await
                .unwrap_or_else(|err| panic!("{case} [{phase}] execute {}: {err}", stage.name));
            let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
            assert!(
                batch.num_rows() > 0,
                "{case} [{phase}] empty {}",
                stage.name
            );
            ctx.register_batch(stage.name, batch).unwrap();
        }

        // Demand the leaf first: querying an intermediate must not be required
        // to make its consumer current. All stages have one row per group key.
        for stage in self.stages.iter().rev() {
            let name = stage.name;
            let path = format!("/v1/views/{name}/query");
            let (status, body) = call_query_until_ok(router, &path, json!({})).await;
            assert_eq!(status, StatusCode::OK, "{case} [{phase}/{name}]: {body}");
            assert!(body["next_page_token"].is_null(), "{case} [{phase}/{name}]");
            let mut actual = body["rows"].as_array().unwrap().clone();
            let mut expected = registry_context_rows(&ctx, &format!("SELECT * FROM {name}")).await;
            actual.sort_by_key(|row| row[stage.key].to_string());
            expected.sort_by_key(|row| row[stage.key].to_string());
            assert_eq!(actual, expected, "{case} [{phase}/{name}]");
        }
    }

    async fn checkpoints(
        &self,
        state: &ApiState,
        phase: &str,
        previous: &[StandingRuntimeCheckpointPointer],
    ) -> Vec<StandingRuntimeCheckpointPointer> {
        let case = self.case;
        let meta = state.meta_store.as_ref().unwrap();
        let mut pointers = Vec::new();
        let mut producer = None;
        for (index, stage) in self.stages.iter().enumerate() {
            let name = stage.name;
            let label = format!("{case} [{phase}/{name}]");
            let active = read_test_active_view(state, name).await.unwrap();
            assert_eq!(active.spec.sql, stage.sql, "{label} stored SQL");
            let identity = active_standing_runtime_identity(&active).unwrap();
            let pointer = meta
                .read_standing_runtime_checkpoint("default", name, name)
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("{label} missing checkpoint"));
            if let Some(before) = previous.get(index) {
                assert!(
                    pointer.logical_epoch > before.logical_epoch,
                    "{label} stale"
                );
            }
            let header = read_latest_standing_runtime_checkpoint_header(state, identity, name)
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("{label} missing header"));
            assert_eq!(
                header.checkpoint.logical_epoch, pointer.logical_epoch,
                "{label}"
            );
            let inputs = view_dependencies::consumer_direct_view_inputs(&active, &header)
                .unwrap_or_else(|err| panic!("{label} published inputs: {err:?}"));
            if let Some(parent) = &producer {
                let [input] = inputs.as_slice() else {
                    panic!("{label} expected one published dependency: {inputs:?}");
                };
                let digest = checkpoint_publication::producer_cursor_digest_from_header(
                    parent,
                    &input.published_relation,
                )
                .unwrap_or_else(|err| panic!("{label} producer digest: {err:?}"));
                let cursor = &input.cursor;
                assert_eq!(cursor.producer_view_id, parent.view_id, "{label}");
                assert_eq!(
                    cursor.output_epoch, parent.checkpoint.logical_epoch,
                    "{label}"
                );
                assert_eq!(cursor.commit_digest, digest, "{label}");
            } else {
                assert!(inputs.is_empty(), "{label}");
                if previous.is_empty() && phase == "initial" {
                    assert!(
                        header
                            .checkpoint
                            .input_event_time_frontiers
                            .iter()
                            .any(|f| {
                                f.relation_id == "orders"
                                    && f.stream_id == "orders"
                                    && f.event_time_column_id == "event_time"
                                    && f.watermark_ns == 3_000_000_000
                            }),
                        "{label} missing pre-late watermark"
                    );
                }
            }
            producer = Some(header);
            pointers.push(pointer);
        }
        pointers
    }
}

async fn verify_chain_registry_case(record: &RegistryCase) {
    let case = &record.case;
    let chain = RegistryChain::new(case);
    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
        Arc::new(InMemory::new()),
        counts.clone(),
    ));
    let (state, raw_meta) = test_api_state_with_in_memory_meta(store.clone(), "chain", false).await;
    let state = state.with_experimental_advanced_view_features(false);
    let meta = Arc::clone(state.meta_store.as_ref().unwrap());
    let owner = state.owner_id.clone();
    let router = app(state.clone());
    chain.declare(&router).await;

    // c1 and c3 share north. Add south behind the watermark, move its only
    // order to west, then reintroduce south after restart. Even GROUP BY region
    // COUNT(*) over region_totals changes membership at every transition.
    let mut orders = vec![
        ("o1", "c1", 24, "1970-01-01T00:00:01Z"),
        ("o2", "c1", 50, "1970-01-01T00:00:02Z"),
        ("o3", "c3", 25, "1970-01-01T00:00:03Z"),
    ];
    let rows = orders.iter().copied().map(order_row).collect();
    case.create(
        &router,
        "initial",
        INGEST,
        order_batch(0, 3, Value::Array(rows)),
    )
    .await;
    // Force a partial cut, including the direct relation on the second stage.
    // No intermediate join result should escape while its coverage has holes.
    let path = format!("/v1/views/{}/query", chain.stages.last().unwrap().name);
    let bounded = json!({"materialization":{"budget":{
        "batch_limit":1, "max_rows":1, "max_bytes":1048576, "max_duration_ms":10000
    }}});
    let mut pending = 0;
    for _ in 0..32 {
        let (status, body) = call_json(&router, Method::POST, &path, bounded.clone()).await;
        if status == StatusCode::OK {
            break;
        }
        assert_eq!(status, StatusCode::ACCEPTED, "{case} [partial]: {body}");
        assert!(body.get("rows").is_none(), "{case} [partial]: {body}");
        assert!(
            body["materialization"]["processed_rows"].as_u64().unwrap() <= 1,
            "{case} [partial]: {body}"
        );
        pending += 1;
    }
    assert!(
        (1..32).contains(&pending),
        "{case} did not converge within budget: {pending}"
    );
    chain.assert_rows(&router, "initial", &orders).await;
    let initial = chain.checkpoints(&state, "initial", &[]).await;

    let late = ("o4", "c2", 70, "1970-01-01T00:00:00Z");
    case.create(
        &router,
        "late",
        INGEST,
        order_batch(orders.len(), 3, json!([order_row(late)])),
    )
    .await;
    orders.push(late);
    chain.assert_rows(&router, "late", &orders).await;
    let after_late = chain.checkpoints(&state, "late", &initial).await;

    let corrected = (late.0, "c4", 40, late.3);
    let update = order_batch(
        orders.len(),
        3,
        json!([{"operation":"update", "before":order_row(late), "after":order_row(corrected)}]),
    );
    let result = case
        .create(&router, "correction", INGEST, update.clone())
        .await;
    let next = orders.len() + 2;
    assert_eq!(
        result["batches"][0]["descriptor"]["end_offset_exclusive"], next,
        "{case} [correction]: {result}"
    );
    *orders.last_mut().unwrap() = corrected;
    chain.assert_rows(&router, "correction", &orders).await;
    let checkpoints = chain.checkpoints(&state, "correction", &after_late).await;

    let (status, retry) = call_json(&router, Method::POST, INGEST, update).await;
    assert_eq!(status, StatusCode::OK, "{case} [retry]: {retry}");
    assert_eq!(retry["outcome"], "duplicate", "{case} [retry]: {retry}");
    chain.assert_rows(&router, "retry", &orders).await;
    assert_eq!(
        chain.checkpoints(&state, "retry", &[]).await,
        checkpoints,
        "{case} [retry]"
    );

    drop(router);
    drop(state);
    raw_meta
        .set_partition_authority_clock_for_test(60_000)
        .await;
    let restored = restart_test_api_state_with_store(meta, owner, store, "chain-restart", true)
        .await
        .with_experimental_advanced_view_features(false);
    let reopened = restored
        .restore_standing_program_runtimes_from_active_views()
        .await
        .unwrap_or_else(|err| panic!("{case} [restore]: {err:?}"));
    assert_eq!(reopened, chain.stages.len(), "{case} [restore]");
    let router = app(restored.clone());

    // Isolate cold REST reads from startup and our own checkpoint inspections.
    counts.clear();
    chain.assert_rows(&router, "restore", &orders).await;
    let reads = counts.get_object_bytes();
    for pointer in &checkpoints {
        assert!(
            reads
                .iter()
                .any(|(key, bytes)| key == &pointer.checkpoint_key && *bytes > 0),
            "{case} [restore] did not read {}",
            pointer.checkpoint_key
        );
    }
    for path in counts.get_paths() {
        assert!(
            !path.starts_with("v1/ingest/") && !path.starts_with("v1/ingest-staging/"),
            "{case} [restore] replayed {path}"
        );
    }
    assert_eq!(
        chain.checkpoints(&restored, "restore", &[]).await,
        checkpoints,
        "{case} [restore]"
    );

    let more = [
        ("o5", "c2", 71, "1970-01-01T00:00:04Z"),
        ("o6", "c3", 40, "1970-01-01T00:00:05Z"),
    ];
    case.create(
        &router,
        "after restore",
        INGEST,
        order_batch(next, 5, json!(more.map(order_row))),
    )
    .await;
    orders.extend(more);
    chain.assert_rows(&router, "after restore", &orders).await;
    let before_direct = chain
        .checkpoints(&restored, "after restore", &checkpoints)
        .await;
    // Changing only the direct relation must invalidate the consumer's
    // certificate, without recomputing the unchanged aggregate producer.
    let change = json!({
        "relation_version":"v1", "stream_id":"customers", "partition_id":0,
        "start_offset_inclusive":CUSTOMERS.len(),
        "rows":[{"operation":"update",
            "before":{"customer_id":"c1","region":"north"},
            "after":{"customer_id":"c1","region":"east"}}]
    });
    let direct_path = "/v1/relations/customers/ingest";
    case.create(&router, "direct correction", direct_path, change.clone())
        .await;
    let mut changed = CUSTOMERS.to_vec();
    changed[0].1 = "east";
    chain
        .assert_join_rows(&router, "direct correction", &orders, &changed)
        .await;
    let after_direct = chain.checkpoints(&restored, "direct correction", &[]).await;
    assert_eq!(after_direct[0], before_direct[0], "{case} producer changed");
    for (new, old) in after_direct.iter().zip(&before_direct).skip(1) {
        assert!(
            new.logical_epoch > old.logical_epoch,
            "{case} stale consumer"
        );
    }
    let (status, body) = call_json(&router, Method::POST, direct_path, change).await;
    assert_eq!(status, StatusCode::OK, "{case} [direct retry]: {body}");
    assert_eq!(
        body["outcome"], "duplicate",
        "{case} [direct retry]: {body}"
    );
    chain
        .assert_join_rows(&router, "direct retry", &orders, &changed)
        .await;
    assert_eq!(
        chain.checkpoints(&restored, "direct retry", &[]).await,
        after_direct
    );
}
