fn generation_history(statements: &[&str]) -> Vec<EarlierStatement> {
    statements
        .iter()
        .map(|sql| EarlierStatement {
            sql: (*sql).into(),
            expected: StatementExpect::Ok,
            usable: true,
        })
        .collect()
}

// A single query per file rules out isolation caused by an earlier query.
async fn assert_generation_isolated(statements: &[&str], query: &str) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("suite");
    fs::create_dir(&root).unwrap();
    let mut script = String::new();
    for sql in statements {
        script.push_str(&format!("statement ok\n{sql}\n\n"));
    }
    script.push_str(query);
    fs::write(root.join("generation.slt"), script).unwrap();
    let report = dir.path().join("report.jsonl");
    let counts = inventory(&root, &report).await.unwrap();
    let output = fs::read_to_string(report).unwrap();
    assert_eq!(counts.get("queries"), Some(&1), "{output}");
    assert_eq!(counts.get("isolated_pass"), Some(&1), "{output}");
    assert_eq!(counts.get("passed"), None, "{output}");
    let row = output
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|row| row["kind"] == "query")
        .unwrap();
    assert_eq!(row["outcome"], "isolated_pass", "{row}");
    assert_eq!(row["native_query_execution_attempted"], true, "{row}");
    assert_eq!(row["prior_query_unverified"], false, "{row}");
    assert_eq!(row["prior_setup_unverified"], true, "{row}");
    let taint = &row["prior_setup_taint"];
    let index = taint["statement_index"].as_u64().unwrap() as usize;
    assert_eq!(taint["sql"], statements[index], "{row}");
    assert!(
        taint["reason"].as_str().is_some_and(|s| !s.is_empty()),
        "{row}"
    );
}

#[tokio::test]
async fn generation_drop_recreate_prunes_only_the_retired_unsupported_schema() {
    let statements = [
        "CREATE TABLE ledger (amount DECIMAL(50,2));",
        "INSERT INTO ledger VALUES (99.25);",
        "DROP TABLE ledger;",
        "CREATE TABLE ledger (id BIGINT);",
        "INSERT INTO ledger VALUES (7), (7), (NULL);",
    ];
    let history = generation_history(&statements);
    assert!(!safe_setup(statements[0]));
    assert!(
        relation_scope(&history[..2], "SELECT amount FROM ledger")
            .await
            .is_err()
    );
    assert!(
        relation_scope(&history[..3], "SELECT amount FROM ledger")
            .await
            .is_err()
    );
    assert_generation_isolated(
        &statements,
        "query I rowsort\nSELECT id FROM ledger;\n----\n7\n7\nNULL\n",
    )
    .await;
}

#[tokio::test]
async fn generation_repeated_drops_keep_interleaved_live_table_rows() {
    let statements = [
        "CREATE TABLE swaps (old_value NUMERIC(60,3));",
        "CREATE TABLE tags (id BIGINT, tag TEXT) AS VALUES (8, 'a'), (8, 'a');",
        "DROP TABLE IF EXISTS swaps;",
        "CREATE TABLE swaps (id BIGINT) AS VALUES (8), (9);",
        "INSERT INTO tags VALUES (8, NULL), (9, 'stale');",
        "DROP TABLE swaps;",
        "CREATE TABLE swaps (id BIGINT) AS VALUES (8);",
    ];
    assert_generation_isolated(
        &statements,
        "query IT rowsort\nSELECT s.id, t.tag FROM swaps s JOIN tags t ON s.id = t.id;\n----\n8 NULL\n8 a\n8 a\n",
    )
    .await;
}

#[tokio::test]
async fn generation_transitive_ctas_never_reads_recreated_input() {
    let statements = [
        "CREATE TABLE seed (n BIGINT) AS VALUES (7), (7);",
        "CREATE TABLE stage_rows AS SELECT n FROM seed;",
        "CREATE TABLE frozen_rows AS SELECT n FROM stage_rows;",
        "DROP TABLE seed;",
        "CREATE TABLE seed (n BIGINT) AS VALUES (99);",
    ];
    let history = generation_history(&statements);
    let query = "SELECT n FROM frozen_rows";
    let (original, original_oracle, _, _) = relation_scope(&history[..3], query).await.unwrap();
    let (setup, oracle, taint, _) = relation_scope(&history, query).await.unwrap();
    assert_eq!(setup, original);
    assert_eq!(oracle, original_oracle);
    assert_eq!(taint.unwrap().reason, "unrelated_drop");
    assert_eq!(
        relation_scope(&history, "SELECT f.n FROM frozen_rows f CROSS JOIN seed")
            .await
            .unwrap_err(),
        "multiple_required_snapshot_generations"
    );
    assert_generation_isolated(
        &statements,
        "query I rowsort\nSELECT n FROM frozen_rows;\n----\n7\n7\n",
    )
    .await;

    // Even an identically named, supported replacement cannot repair a missing snapshot.
    let mut unsupported = history;
    unsupported[0].sql = "CREATE TABLE seed (n DECIMAL(50,2));".into();
    assert!(relation_scope(&unsupported, query).await.is_err());
}

#[tokio::test]
async fn generation_stale_view_chain_cannot_inline_a_recreated_base() {
    let history = generation_history(&[
        "CREATE TABLE seed (n BIGINT) AS VALUES (7)",
        "CREATE VIEW projected AS SELECT n FROM seed",
        "CREATE VIEW nested_rows AS SELECT n FROM projected",
        "DROP TABLE seed",
        "CREATE TABLE seed (n BIGINT) AS VALUES (99)",
    ]);
    for query in ["SELECT n FROM projected", "SELECT n FROM nested_rows"] {
        relation_scope(&history[..3], query).await.unwrap();
        assert!(relation_scope(&history, query).await.is_err(), "{query}");
    }
    let (setup, _, taint, _) = relation_scope(&history, "SELECT n FROM seed")
        .await
        .unwrap();
    assert_eq!(setup, [history[4].sql.clone()]);
    assert!(taint.is_some());
}

#[tokio::test]
async fn generation_pruning_preserves_unrelated_settings_and_checks_expectations() {
    let mut history = generation_history(&[
        "SET datafusion.execution.batch_size = 1",
        "CREATE TABLE retired (n DECIMAL(50,2))",
        "DROP TABLE retired",
        "CREATE TABLE retired (n BIGINT) AS VALUES (7)",
    ]);
    let query = "SELECT n FROM retired";
    let (setup, oracle, taint, _) = relation_scope(&history, query).await.unwrap();
    assert_eq!(setup, [history[3].sql.clone()]);
    assert_eq!(oracle, [history[0].sql.clone(), history[3].sql.clone()]);
    let taint = taint.unwrap();
    assert_eq!(taint.statement_index, 0);
    assert_eq!(taint.reason, "oracle_only_session_setting");

    // An unrelated statement inside the discarded lifetime still needs verification.
    let mut interleaved = history.clone();
    interleaved.insert(
        2,
        EarlierStatement {
            sql: "CREATE EXTERNAL TABLE missing_location STORED AS CSV".into(),
            expected: StatementExpect::Error(sqllogictest::parser::ExpectedError::Empty),
            usable: true,
        },
    );
    let (tables, replay, _, _) = relation_scope(&interleaved, query).await.unwrap();
    assert_eq!(tables, setup);
    assert_eq!(replay, oracle);
    interleaved[2].expected = StatementExpect::Ok;
    assert_eq!(
        relation_scope(&interleaved, query).await.unwrap_err(),
        "prior_statement_parse_unsupported"
    );

    history[0].expected = StatementExpect::Error(sqllogictest::parser::ExpectedError::Empty);
    assert!(
        relation_scope(&history, query)
            .await
            .unwrap_err()
            .starts_with("session_setting_expectation_unverified")
    );
}

#[tokio::test]
async fn generation_expected_error_drop_is_not_a_successful_boundary() {
    let mut history = generation_history(&[
        "CREATE TABLE retained (id BIGINT) AS VALUES (7)",
        "DROP TABLE retained",
        "CREATE TABLE retained (id BIGINT) AS VALUES (99)",
    ]);
    history[1].expected = StatementExpect::Error(sqllogictest::parser::ExpectedError::Empty);
    assert_eq!(
        relation_scope(&history, "SELECT id FROM retained")
            .await
            .unwrap_err(),
        "prior_drop_expectation_unverified"
    );
}

#[tokio::test]
async fn generation_quoted_identity_cannot_retire_an_unquoted_table() {
    for (create, drop_sql) in [
        (
            "CREATE TABLE ledger (n BIGINT) AS VALUES (7)",
            r#"DROP TABLE "Ledger""#,
        ),
        (
            r#"CREATE TABLE "Ledger" (n DECIMAL(50,2))"#,
            "DROP TABLE ledger",
        ),
    ] {
        let history = generation_history(&[
            create,
            drop_sql,
            "CREATE TABLE ledger (n BIGINT) AS VALUES (99)",
        ]);
        assert_eq!(
            relation_scope(&history, "SELECT n FROM ledger")
                .await
                .unwrap_err(),
            "prior_qualified_relation_unsupported",
            "{create}; {drop_sql}"
        );
    }
}

#[tokio::test]
async fn generation_outer_view_cannot_rebind_a_replaced_inner_view_or_table() {
    let original = generation_history(&[
        "CREATE TABLE t (n BIGINT) AS VALUES (7), (99)",
        "CREATE VIEW v1 AS SELECT n FROM t WHERE n = 7",
        "CREATE VIEW v2 AS SELECT n FROM v1",
    ]);
    let query = "SELECT n FROM v2";
    let (_, _, _, expanded) = relation_scope(&original, query).await.unwrap();
    assert!(expanded.contains("n = 7"), "{expanded}");

    for changes in [
        &["CREATE OR REPLACE VIEW v1 AS SELECT n FROM t WHERE n = 99"][..],
        &["DROP VIEW v1", "CREATE TABLE v1 (n BIGINT) AS VALUES (99)"][..],
    ] {
        let mut history = original.clone();
        history.extend(generation_history(changes));
        // The new v1 is usable directly, but v2 was bound to its predecessor.
        relation_scope(&history, "SELECT n FROM v1").await.unwrap();
        assert!(
            relation_scope(&history, query).await.is_err(),
            "{changes:?}"
        );
    }
}

#[tokio::test]
async fn generation_replace_table_invalidates_direct_and_nested_view_bindings() {
    let history = generation_history(&[
        "CREATE TABLE t (n BIGINT) AS VALUES (7)",
        "CREATE VIEW v1 AS SELECT n FROM t",
        "CREATE VIEW v2 AS SELECT n FROM v1",
        "CREATE OR REPLACE TABLE t (n BIGINT) AS VALUES (99)",
    ]);
    let (_, oracle, _, _) = relation_scope(&history, "SELECT n FROM t").await.unwrap();
    assert_eq!(oracle, [history[3].sql.clone()]);
    for query in ["SELECT n FROM v1", "SELECT n FROM v2"] {
        relation_scope(&history[..3], query).await.unwrap();
        assert!(relation_scope(&history, query).await.is_err(), "{query}");
    }
}

#[tokio::test]
async fn generation_initial_insert_select_keeps_its_original_source_snapshot() {
    let statements = [
        "CREATE TABLE t (id BIGINT) AS VALUES (7), (7), (NULL);",
        "CREATE TABLE copied (n BIGINT);",
        "INSERT INTO copied SELECT id FROM t;",
        "DROP TABLE t;",
        "CREATE TABLE t (id BIGINT) AS VALUES (99);",
    ];
    let history = generation_history(&statements);
    let query = "SELECT n FROM copied";
    let (original, _, _, _) = relation_scope(&history[..3], query).await.unwrap();
    let (native, oracle, taint, _) = relation_scope(&history, query).await.unwrap();
    assert_eq!(native, original);
    assert_eq!(
        oracle,
        [
            native[0].clone(),
            history[1].sql.clone(),
            history[2].sql.clone()
        ]
    );
    assert_eq!(taint.unwrap().reason, "unrelated_drop");
    assert_eq!(
        relation_scope(&history, "SELECT c.n FROM copied c CROSS JOIN t")
            .await
            .unwrap_err(),
        "multiple_required_snapshot_generations"
    );
    assert_generation_isolated(
        &statements,
        "query I rowsort\nSELECT n FROM copied;\n----\n7\n7\nNULL\n",
    )
    .await;
}
