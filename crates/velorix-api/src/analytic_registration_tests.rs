use super::{bounded_demand_requests::post, *};

// Keep the nested expression and both derived tables from #98 intact.
const SQL: &str = r#"
SELECT asset_id, floor(unix_ns / 300000000000) AS bucket_id,
       sum((p + prev_p) * 1.0 * (unix_ns - prev_ns) / 7200000000000000.0) AS value_wh
FROM (
  SELECT event_id, asset_id, unix_ns, p,
         lag(p) OVER (PARTITION BY asset_id ORDER BY unix_ns) AS prev_p,
         lag(unix_ns) OVER (PARTITION BY asset_id ORDER BY unix_ns) AS prev_ns
  FROM (
    SELECT event_id, asset_id, unix_ns,
           cast(round((CASE WHEN a > 0 THEN c * 0.03 *
                (CASE WHEN channel = 1 THEN a * 0.03 - b * 0.02 ELSE b * 0.02 END)
                / (a * 0.03) ELSE 0.0 END) * (d * 0.005 + 0.05) * 1000)
                AS bigint) AS p
    FROM readings
  ) AS calculated
) AS pairs
WHERE prev_ns IS NOT NULL
GROUP BY asset_id, floor(unix_ns / 300000000000)
"#;

#[test]
fn nested_case_lag_sum_on_default_worker_stack() {
    const CHILD: &str = "VELORIX_ANALYTIC_REGISTRATION_CHILD";
    const DONE: &str = "analytic registration and late bucket checks complete";
    if std::env::var_os(CHILD).is_some() {
        assert!(std::env::var_os("RUST_MIN_STACK").is_none());
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        // block_on alone would poll the API on the test harness thread.
        let worker = runtime.spawn(exercise_registration());
        runtime.block_on(worker).unwrap();
        println!("{DONE}");
        return;
    }

    // A worker stack overflow aborts the process. Require a completion marker
    // as well as success so an unmatched --exact filter cannot silently pass.
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "tests::analytic_registration_tests::nested_case_lag_sum_on_default_worker_stack",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .env_remove("RUST_MIN_STACK")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success() && stdout.contains(DONE),
        "analytic registration child exited with {}\n{stdout}\n{}",
        child.status,
        String::from_utf8_lossy(&child.stderr)
    );
}

async fn exercise_registration() {
    use VelorixLogicalTypeV1::{Int64, Utf8};

    let state = test_api_state()
        .await
        .with_experimental_advanced_view_features(true);
    let router = app(state);
    let mut catalog = public_catalog_fixture(&test_relation_catalog_for_e2e(
        "readings",
        &[
            ("event_id", Utf8, false),
            ("asset_id", Utf8, false),
            ("unix_ns", Int64, false),
            ("channel", Int64, false),
            ("a", Int64, false),
            ("b", Int64, false),
            ("c", Int64, false),
            ("d", Int64, false),
        ],
    ));
    catalog.relation_schema.relation_version = "v1".into();
    catalog.relation_schema.allowed_operations = vec![RelationOperationV1::Insert];
    post(
        &router,
        "/v1/relations",
        json!({"catalog": catalog}),
        StatusCode::CREATED,
    )
    .await;

    eprintln!("registering nested CASE / LAG / SUM");
    post(
        &router,
        "/v1/views",
        json!({
            "view_id": "asset_energy",
            "urlPath": "/asset-energy",
            "source_kind": "standing_view",
            "input_relation_id": "readings",
            "input_relation_version": "v1",
            "response_formats": ["json"],
            "sql": SQL
        }),
        StatusCode::CREATED,
    )
    .await;

    // For asset A the (second, p) pairs are (0, 0), (125, 7200),
    // (375, 3600). Asset B has no predecessor and must produce no row.
    ingest(
        &router,
        0,
        vec![
            reading("a0", "A", 0, 1, 0, 360),
            reading("a1", "A", 125, 1, 100, 360),
            reading("b0", "B", 200, 1, 100, 360),
            reading("a2", "A", 375, 2, 100, 360),
        ],
    )
    .await;
    assert_buckets(&router, [0.125, 0.375]).await;

    // Inserting (250, 10800) adds 0.3125 Wh to bucket 0 and replaces
    // the 125 -> 375 interval in bucket 1 with 250 -> 375 (0.25 Wh).
    ingest(&router, 4, vec![reading("late", "A", 250, 1, 100, 540)]).await;
    assert_buckets(&router, [0.4375, 0.25]).await;
}

fn reading(id: &str, asset: &str, seconds: i64, channel: i64, a: i64, c: i64) -> Value {
    json!({
        "event_id": id, "asset_id": asset, "unix_ns": seconds * 1_000_000_000,
        "channel": channel, "a": a, "b": 50, "c": c, "d": 190
    })
}

async fn ingest(router: &Router, offset: u64, rows: Vec<Value>) {
    eprintln!("ingesting readings at offset {offset}");
    post(
        router,
        "/v1/relations/readings/ingest",
        json!({
            "relation_version": "v1",
            "stream_id": "readings-stream",
            "partition_id": 0,
            "start_offset_inclusive": offset,
            "rows": rows
        }),
        StatusCode::CREATED,
    )
    .await;
}

async fn assert_buckets(router: &Router, expected: [f64; 2]) {
    eprintln!("querying materialized energy, expecting {expected:?}");
    let result = post(
        router,
        "/v1/views/asset_energy/query",
        json!({}),
        StatusCode::OK,
    )
    .await;
    let rows = result["rows"].as_array().expect("expected JSON rows");
    assert_eq!(rows.len(), 2, "{result}");
    for (bucket, value_wh) in [0.0, 1.0].into_iter().zip(expected) {
        let row = rows
            .iter()
            .find(|row| row["bucket_id"].as_f64() == Some(bucket))
            .unwrap_or_else(|| panic!("missing bucket {bucket}: {result}"));
        assert_eq!(row["asset_id"], "A", "{result}");
        assert_eq!(row["value_wh"].as_f64(), Some(value_wh), "{result}");
    }
}
