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
    let (origin_path, origin_test) = if case_id.starts_with("sql_combination.") {
        (
            "crates/velorix-runtime/tests/sql_combination_conformance.rs",
            "baseline::generated_sql_combinations_match_datafusion",
        )
    } else {
        (
            "crates/velorix-runtime/tests/sql_window_combinations.rs",
            "baseline::generated_window_sql::deterministic_window_ranking_and_multiview_combinations_match_oracle",
        )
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
    let digest = Sha256::digest(sql.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(record["sql_sha256"], digest, "{case_id} SQL hash");
    assert_eq!(record["evidence"]["api"], serde_json::json!([]));
    assert_eq!(record["evidence"]["restart"], serde_json::json!([]));
    assert_eq!(record["evidence"]["late_data"], serde_json::json!([]));
    assert!(
        record["evidence"]["admission"]
            .as_array()
            .is_some_and(|items| !items.is_empty()),
        "{case_id} admission evidence"
    );
    if support_status != "unclassified" {
        assert!(
            record["evidence"]["runtime"]
                .as_array()
                .is_some_and(|items| !items.is_empty()),
            "{case_id} runtime evidence"
        );
    }
}
