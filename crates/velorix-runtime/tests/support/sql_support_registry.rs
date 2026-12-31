fn load_sql_support_registry(suite: &str) -> Vec<serde_json::Value> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/sql-support-registry-v1.jsonl");
    let contents = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("failed to read {}: {error}", path.display()));
    contents
        .lines()
        .map(|line| serde_json::from_str(line).expect("invalid SQL support registry JSON"))
        .filter(|record: &serde_json::Value| record["suite"] == suite)
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn assert_sql_support_registry_case(
    records: &mut Vec<serde_json::Value>,
    case_id: &str,
    family: &str,
    sql: &str,
    expected: &str,
    observed: &str,
    support_status: &str,
    origin_label: Option<&str>,
) {
    let position = records
        .iter()
        .position(|record| record["case_id"] == case_id)
        .unwrap_or_else(|| panic!("missing SQL support registry case {case_id}"));
    let record = records.remove(position);
    let (origin_path, origin_test, api_test) = match record["suite"].as_str() {
        Some("sql_combination") => (
            "crates/velorix-runtime/tests/sql_combination_conformance.rs",
            "baseline::generated_sql_combinations_match_datafusion",
            "tests::sql_registry_api_tests::registry_sql_combinations_public_lifecycle",
        ),
        Some("sql_window") => (
            "crates/velorix-runtime/tests/sql_window_combinations.rs",
            "baseline::generated_window_sql::deterministic_window_ranking_and_multiview_combinations_match_oracle",
            "tests::sql_registry_api_tests::registry_sql_windows_public_lifecycle",
        ),
        _ => panic!("unexpected SQL support registry suite for {case_id}"),
    };
    assert_eq!(record["origin"]["path"], origin_path, "{case_id} origin");
    assert_eq!(record["origin"]["test"], origin_test, "{case_id} test");
    assert_eq!(record["feature_family"], family, "{case_id} family");
    assert_eq!(record["sql"], sql, "{case_id} SQL");
    assert_eq!(record["expected_outcome"], expected, "{case_id} expected");
    assert_eq!(record["observed_outcome"], observed, "{case_id} observed");
    assert_eq!(
        record["support_status"], support_status,
        "{case_id} support status"
    );
    if let Some(label) = origin_label {
        assert_eq!(record["origin"]["label"], label, "{case_id} label");
    }
    use sha2::{Digest, Sha256};
    let digest = hex::encode(Sha256::digest(sql.as_bytes()));
    assert_eq!(record["sql_sha256"], digest, "{case_id} SQL hash");
    let (runtime, lifecycle) = if case_id == "sql_window.032" {
        assert_eq!(observed, "rejected", "{case_id} API admission");
        (Vec::new(), Vec::new())
    } else {
        assert_eq!(observed, "passed", "{case_id} API lifecycle");
        (vec![origin_test], vec![api_test])
    };
    assert_eq!(
        record["evidence"],
        serde_json::json!({
            "admission": [origin_test],
            "runtime": runtime,
            "api": [api_test],
            "restart": lifecycle,
            "late_data": lifecycle,
        }),
        "{case_id} evidence"
    );
}
