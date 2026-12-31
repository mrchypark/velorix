use super::*;

include!("sql_registry_oracle.inc.rs");

const REGISTRY: &str =
    include_str!("../../velorix-runtime/tests/fixtures/sql-support-registry-v1.jsonl");
const VIEW: &str = "registry_result";
const INGEST: &str = "/v1/relations/orders/ingest";
const CUSTOMERS: &[(&str, &str)] = &[
    ("c1", "north"),
    ("c2", "south"),
    ("c3", "north"),
    ("c4", "west"),
];

type Order = (&'static str, &'static str, i64, &'static str);

fn registry_product_id(order_id: &str) -> &'static str {
    match order_id {
        "o2" | "o5" => "p2",
        _ => "p1",
    }
}

fn order_row((id, customer, amount, time): Order) -> Value {
    json!({
        "order_id": id, "customer_id": customer, "amount": amount,
        "product_id": registry_product_id(id), "event_time": time,
    })
}

fn order_batch(offset: usize, watermark_seconds: i64, rows: Value) -> Value {
    let watermark = watermark_seconds * 1_000_000_000;
    json!({
        "relation_version":"v1", "stream_id":"orders", "partition_id":0,
        "start_offset_inclusive":offset, "rows":rows,
        "event_time_watermark": {
            "event_time_column_id":"event_time",
            "max_observed_event_time_ns":watermark, "watermark_ns":watermark
        }
    })
}

fn registration(name: &str, fields: &[&str]) -> Value {
    let columns = fields
        .iter()
        .enumerate()
        .map(|(ordinal, &field)| {
            let (logical, physical) = match field {
                "amount" => ("int64", "int64"),
                "event_time" => ("timestamp", "timestamp_nanosecond"),
                _ => ("utf8", "utf8"),
            };
            json!({
                "column_id":field, "name":field, "ordinal":ordinal, "nullable":false,
                "logical_type":{"kind":logical}, "physical_arrow_type":{"kind":physical}
            })
        })
        .collect::<Vec<_>>();
    json!({"catalog":{
        "adapter_id":CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
        "relation_schema":{
            "relation_id":name, "relation_name":name, "relation_version":"v1",
            "columns":columns, "primary_key_column_ids":[fields[0]],
            "allowed_operations":["insert","update"],
            "event_time_column_id":(name == "orders").then_some("event_time")
        }
    }})
}

#[derive(serde::Deserialize)]
struct RegistryCase {
    suite: String,
    sql_sha256: String,
    support_status: String,
    expected_outcome: String,
    observed_outcome: String,
    #[serde(flatten)]
    case: PublicSqlCase,
}

#[derive(serde::Deserialize)]
struct PublicSqlCase {
    case_id: String,
    sql: String,
    feature_family: String,
}

impl fmt::Display for PublicSqlCase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.case_id, self.sql)
    }
}

impl PublicSqlCase {
    async fn create(&self, router: &Router, phase: &str, path: &str, request: Value) -> Value {
        let (status, body) = call_json(router, Method::POST, path, request).await;
        assert_eq!(
            status,
            StatusCode::CREATED,
            "{self} [{phase}] {path}: {body}"
        );
        body
    }

    async fn declare(&self, router: &Router) {
        let orders = registration(
            "orders",
            &[
                "order_id",
                "customer_id",
                "product_id",
                "amount",
                "event_time",
            ],
        );
        self.create(router, "register orders", "/v1/relations", orders)
            .await;
        let mut inputs = Vec::new();
        if matches!(self.feature_family.as_str(), "inner_join" | "left_join") {
            let customers = registration("customers", &["customer_id", "region"]);
            self.create(router, "register customers", "/v1/relations", customers)
                .await;
            inputs.push(json!({"relation_id":"customers","relation_version":"v1"}));
        }
        inputs.push(json!({"relation_id":"orders","relation_version":"v1"}));
        self.create(
            router,
            "declare",
            "/v1/views",
            json!({
                "view_id":VIEW, "input_relation_refs":inputs, "sql":self.sql
            }),
        )
        .await;

        if inputs.len() == 2 {
            let rows = CUSTOMERS
                .iter()
                .map(|(id, region)| json!({"customer_id":id,"region":region}))
                .collect::<Vec<_>>();
            self.create(
                router,
                "initial customers",
                "/v1/relations/customers/ingest",
                json!({
                    "relation_version":"v1","stream_id":"customers","partition_id":0,
                    "start_offset_inclusive":0,"rows":rows
                }),
            )
            .await;
        }
    }

    async fn assert_rows(&self, router: &Router, phase: &str, expected: &[Value]) {
        let path = format!("/v1/views/{VIEW}/query");
        let (status, body) = call_query_until_ok(router, &path, json!({})).await;
        assert_eq!(status, StatusCode::OK, "{self} [{phase}]: {body}");
        let actual = body["rows"]
            .as_array()
            .unwrap_or_else(|| panic!("{self} [{phase}] missing rows: {body}"));
        // Match each object exactly once. In particular, a missing field is not SQL NULL.
        let mut remaining = actual.clone();
        for row in expected {
            let Some(index) = remaining.iter().position(|candidate| candidate == row) else {
                panic!("{self} [{phase}] missing {row}; expected {expected:?}, actual {actual:?}");
            };
            remaining.swap_remove(index);
        }
        assert!(
            remaining.is_empty(),
            "{self} [{phase}] unexpected {remaining:?}; expected {expected:?}, actual {actual:?}"
        );
    }

    async fn check_orders(&self, router: &Router, phase: &str, orders: &[Order]) -> Vec<Value> {
        use futures::FutureExt;
        let expected =
            std::panic::AssertUnwindSafe(expected_registry_rows(&self.sql, orders, CUSTOMERS))
                .catch_unwind()
                .await
                .unwrap_or_else(|err| {
                    eprintln!("{self} [{phase}] DataFusion oracle failed");
                    std::panic::resume_unwind(err)
                });
        self.assert_rows(router, phase, &expected).await;
        expected
    }

    async fn checkpoint(
        &self,
        meta: &dyn MetaStore,
        phase: &str,
    ) -> StandingRuntimeCheckpointPointer {
        meta.read_standing_runtime_checkpoint("default", VIEW, VIEW)
            .await
            .unwrap_or_else(|err| panic!("{self} [{phase}] checkpoint: {err:?}"))
            .unwrap_or_else(|| panic!("{self} [{phase}] missing checkpoint"))
    }

    async fn lifecycle(&self) {
        // Separate stores keep the number of active views and the recovery cost constant.
        let counts = ObjectStoreAccessCounts::default();
        let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
            Arc::new(InMemory::new()),
            counts.clone(),
        ));
        let (state, raw_meta) =
            test_api_state_with_in_memory_meta(store.clone(), "registry", false).await;
        let meta = Arc::clone(state.meta_store.as_ref().unwrap());
        let owner = state.owner_id.clone();
        let state = state.with_experimental_advanced_view_features(false);
        let router = app(state.clone());
        self.declare(&router).await;

        // Both sides of 25..=70, 30, 40 and 50; west has no match until after recovery.
        let mut orders = vec![
            ("o1", "c1", 24, "1970-01-01T00:00:01Z"),
            ("o2", "c1", 50, "1970-01-01T00:00:02Z"),
            ("o3", "c2", 25, "1970-01-01T00:00:03Z"),
            ("o4", "c2", 30, "1970-01-01T00:00:04Z"),
            ("o5", "c2", 71, "1970-01-01T00:00:05Z"),
            ("o6", "c3", 40, "1970-01-01T00:00:06Z"),
        ];
        let rows = orders.iter().copied().map(order_row).collect();
        self.create(
            &router,
            "initial",
            INGEST,
            order_batch(0, 6, Value::Array(rows)),
        )
        .await;
        self.check_orders(&router, "initial", &orders).await;

        let active = read_test_active_view(&state, VIEW)
            .await
            .unwrap_or_else(|err| panic!("{self} [initial] read declaration: {err:?}"));
        assert_eq!(active.spec.sql, self.sql, "{self} [initial] stored SQL");
        let identity = active_standing_runtime_identity(&active)
            .unwrap_or_else(|| panic!("{self} [initial] no runtime identity"));
        let initial = read_latest_standing_runtime_checkpoint_header(&state, identity, VIEW)
            .await
            .unwrap_or_else(|err| panic!("{self} [initial] checkpoint: {err:?}"))
            .unwrap_or_else(|| panic!("{self} [initial] missing checkpoint"));
        assert!(
            initial
                .checkpoint
                .input_event_time_frontiers
                .iter()
                .any(|frontier| frontier.relation_id == "orders"
                    && frontier.stream_id == "orders"
                    && frontier.event_time_column_id == "event_time"
                    && frontier.watermark_ns == 6_000_000_000),
            "{self} [initial] missing orders watermark: {:?}",
            initial.checkpoint.input_event_time_frontiers
        );
        drop(state);

        // Both late records precede the committed watermark. Together they change
        // every predicate's output, including amount = 40 and amount >= 50.
        let low = ("o7", "c3", 40, "1970-01-01T00:00:01Z");
        let late = ("o8", "c1", 70, "1970-01-01T00:00:00Z");
        self.create(
            &router,
            "late",
            INGEST,
            order_batch(orders.len(), 6, json!([order_row(low), order_row(late)])),
        )
        .await;
        orders.extend([low, late]);
        self.check_orders(&router, "late", &orders).await;

        let corrected = (late.0, late.1, 40, late.3);
        let offset = orders.len();
        let update = order_batch(
            offset,
            6,
            json!([{
                "operation":"update", "before":order_row(late), "after":order_row(corrected)
            }]),
        );
        let result = self
            .create(&router, "correction", INGEST, update.clone())
            .await;
        // One retraction and one insertion, not a single offset.
        let next = offset + 2;
        assert_eq!(
            result["batches"][0]["descriptor"]["end_offset_exclusive"], next,
            "{self} [correction]: {result}"
        );
        *orders.last_mut().unwrap() = corrected;
        let expected = self.check_orders(&router, "correction", &orders).await;
        let checkpoint = self.checkpoint(meta.as_ref(), "correction").await;

        let (status, retry) = call_json(&router, Method::POST, INGEST, update).await;
        assert_eq!(status, StatusCode::OK, "{self} [retry]: {retry}");
        assert_eq!(retry["outcome"], "duplicate", "{self} [retry]: {retry}");
        self.assert_rows(&router, "retry", &expected).await;
        assert_eq!(
            self.checkpoint(meta.as_ref(), "retry").await,
            checkpoint,
            "{self} [retry] changed checkpoint"
        );

        drop(router);
        raw_meta
            .set_partition_authority_clock_for_test(60_000)
            .await;
        counts.clear();
        let restored =
            restart_test_api_state_with_store(meta.clone(), owner, store, "registry-restart", true)
                .await
                .with_experimental_advanced_view_features(false);
        let restored_count = restored
            .restore_standing_program_runtimes_from_active_views()
            .await
            .unwrap_or_else(|err| panic!("{self} [restore]: {err:?}"));
        assert_eq!(restored_count, 1, "{self} [restore]");
        let router = app(restored);
        let before_query = counts.get_paths().len();
        self.assert_rows(&router, "restore", &expected).await;
        let reads = counts.get_paths();
        assert!(
            reads[before_query..]
                .iter()
                .all(|key| !key.starts_with("v1/ingest/")),
            "{self} [restore] cold query read the input log: {reads:?}"
        );
        assert_eq!(
            self.checkpoint(meta.as_ref(), "restore").await,
            checkpoint,
            "{self} [restore] reading the view republished its checkpoint"
        );
        assert!(
            counts
                .get_object_bytes()
                .iter()
                .any(|(path, bytes)| path == &checkpoint.checkpoint_key && *bytes > 0),
            "{self} [restore] did not read {}",
            checkpoint.checkpoint_key
        );

        let more = [
            ("o9", "c4", 50, "1970-01-01T00:00:07Z"),
            ("o10", "c3", 40, "1970-01-01T00:00:08Z"),
        ];
        self.create(
            &router,
            "after restore",
            INGEST,
            order_batch(next, 8, json!(more.map(order_row))),
        )
        .await;
        orders.extend(more);
        self.check_orders(&router, "after restore", &orders).await;
        let published = self.checkpoint(meta.as_ref(), "after restore").await;
        assert!(
            published.logical_epoch > checkpoint.logical_epoch,
            "{self} [after restore] stale checkpoint: {published:?}"
        );
    }
}

fn verified_registry_cases(suite: &str, count: usize) -> Vec<RegistryCase> {
    let cases = REGISTRY
        .lines()
        .map(|line| serde_json::from_str::<RegistryCase>(line).unwrap())
        .filter(|case| case.suite == suite)
        .collect::<Vec<_>>();
    assert_eq!(cases.len(), count);
    let mut hashes = std::collections::BTreeSet::new();
    for (index, record) in cases.iter().enumerate() {
        let case = &record.case;
        assert_eq!(case.case_id, format!("{suite}.{index:03}"), "{case}");
        let family = match (suite, index) {
            ("sql_combination", 0..30) => "filter_project",
            ("sql_combination", 30..174) => "aggregate",
            ("sql_combination", 174..194) => "inner_join",
            ("sql_combination", 194..214) => "left_join",
            ("sql_window", 0..8 | 32) => "fixed_window",
            ("sql_window", 8..20 | 33) => "ranking",
            ("sql_window", 20..32 | 34) => "chained_view",
            _ => panic!("unexpected case: {case}"),
        };
        assert_eq!(case.feature_family, family, "{case}");
        let (outcome, support) = if case.case_id == "sql_window.032" {
            ("rejected", "unclassified")
        } else {
            ("passed", "supported_bounded")
        };
        assert_eq!(record.expected_outcome, outcome, "{case}");
        assert_eq!(record.observed_outcome, outcome, "{case}");
        assert_eq!(record.support_status, support, "{case}");
        assert_eq!(
            format!("sha256:{}", record.sql_sha256),
            stable_bytes_hash(case.sql.as_bytes()),
            "{case}"
        );
        assert!(hashes.insert(&record.sql_sha256), "duplicate SQL: {case}");
    }
    cases
}

#[tokio::test]
async fn registry_sql_combinations_public_lifecycle() {
    for RegistryCase {
        case, sql_sha256, ..
    } in verified_registry_cases("sql_combination", 214)
    {
        Box::pin(case.lifecycle()).await;
        let case_id = case.case_id;
        eprintln!("API_REGISTRY_OK {case_id} {sql_sha256}");
    }
}

include!("sql_registry_window.inc.rs");
include!("sql_registry_chain.inc.rs");

#[tokio::test]
async fn registry_sql_windows_public_lifecycle() {
    use futures::FutureExt;
    let mut failures = Vec::new();
    for record in verified_registry_cases("sql_window", 35) {
        let case = &record.case;
        // Each case owns fresh stores. Attempt the whole matrix even on failure,
        // but never issue evidence for failed cases or accept a partial suite.
        let result = std::panic::AssertUnwindSafe(async {
            if case.feature_family == "chained_view" {
                Box::pin(verify_chain_registry_case(&record)).await;
            } else {
                Box::pin(verify_window_registry_case(&record)).await;
            }
        })
        .catch_unwind()
        .await;
        if result.is_err() {
            failures.push(case.case_id.clone());
            continue;
        }
        let marker = if record.expected_outcome == "rejected" {
            "API_REGISTRY_REJECTED"
        } else {
            "API_REGISTRY_OK"
        };
        eprintln!("{marker} {} {}", case.case_id, record.sql_sha256);
    }
    assert!(failures.is_empty(), "failed lifecycle cases: {failures:?}");
}

#[tokio::test]
async fn signed_group_projections_preserve_multiplicity_across_recovery() {
    // The late 40 repeats an existing tuple. The correction from 70 to 40
    // removes one key; no hidden column may distinguish equal output rows.
    for (case_id, sql) in [
        (
            "signed_key",
            "SELECT -amount * 84 + +38 AS signed_v FROM orders GROUP BY amount",
        ),
        (
            "constant",
            "SELECT +35 * 14 AS projected FROM orders GROUP BY customer_id, amount",
        ),
        ("unaliased", "SELECT +amount FROM orders GROUP BY amount"),
    ] {
        PublicSqlCase {
            case_id: case_id.into(),
            sql: sql.into(),
            feature_family: "aggregate".into(),
        }
        .lifecycle()
        .await;
    }
}
