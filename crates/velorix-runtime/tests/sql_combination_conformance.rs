#[allow(dead_code)]
mod baseline {
    include!("../examples/incremental_sql_baseline.rs");

    #[derive(Debug, PartialEq, Eq)]
    enum Expected {
        Passed,
        Unsupported,
        SchemaMismatch,
    }

    #[tokio::test]
    async fn epoch_sum_checks_the_final_group_value() {
        let max = serde_json::json!({"order_id":"max", "customer_id":"c1", "product_id":"p1", "amount":i64::MAX, "event_time":"2026-08-09T00:00:00Z"});
        let negative = serde_json::json!({"order_id":"negative", "customer_id":"c1", "product_id":"p1", "amount":-1, "event_time":"2026-08-09T00:01:00Z"});
        let positive = serde_json::json!({"order_id":"positive", "customer_id":"c1", "product_id":"p1", "amount":1, "event_time":"2026-08-09T00:02:00Z"});
        let phases: Vec<Phase> = serde_json::from_value(serde_json::json!([
            {"name":"initial_load", "events":[
                {"relation":"orders", "op":"insert", "after":max},
                {"relation":"orders", "op":"insert", "after":negative},
                {"relation":"orders", "op":"insert", "after":positive}
            ]},
            {"name":"checkpoint_restart", "events":[]},
            {"name":"retract", "events":[
                {"relation":"orders", "op":"delete", "before":negative},
                {"relation":"orders", "op":"delete", "before":positive}
            ]},
            {"name":"checkpoint_restart", "events":[]}
        ]))
        .unwrap();
        let workload = Workload {
            id: "top_k".into(),
            sql: vec!["SELECT customer_id, SUM(amount + 0) AS total FROM orders WHERE amount <> 0 GROUP BY customer_id".into()],
            expected_final: vec![serde_json::from_value(serde_json::json!({"customer_id":"c1", "total":i64::MAX})).unwrap()],
        };
        let outcome = run_workload(&workload, &phases, &corpus_catalogs().unwrap())
            .await
            .unwrap();
        assert!(
            matches!(outcome, CorrectnessStatusV2::Passed { .. }),
            "{outcome:?}"
        );

        let joined_phases: Vec<Phase> = serde_json::from_value(serde_json::json!([
            {"name":"initial_load", "events":[
                {"relation":"customers", "op":"insert", "after":{"customer_id":"c1", "region":"north"}},
                {"relation":"orders", "op":"insert", "after":max},
                {"relation":"orders", "op":"insert", "after":negative},
                {"relation":"orders", "op":"insert", "after":positive}
            ]},
            {"name":"checkpoint_restart", "events":[]},
            {"name":"retract", "events":[
                {"relation":"orders", "op":"delete", "before":negative},
                {"relation":"orders", "op":"delete", "before":positive}
            ]},
            {"name":"checkpoint_restart", "events":[]}
        ])).unwrap();
        let joined = Workload {
            id: "inner_join".into(),
            sql: vec!["SELECT c.region, SUM(o.amount + 0) AS total FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.amount <> 0 GROUP BY c.region".into()],
            expected_final: vec![serde_json::from_value(serde_json::json!({"region":"north", "total":i64::MAX})).unwrap()],
        };
        let outcome = run_workload(&joined, &joined_phases, &corpus_catalogs().unwrap())
            .await
            .unwrap();
        assert!(
            matches!(outcome, CorrectnessStatusV2::Passed { .. }),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn minimum_sum_expression_retracts_after_restore() {
        let minimum = serde_json::json!({"order_id":"min", "customer_id":"c1", "product_id":"p1", "amount":i64::MIN, "event_time":"2026-08-09T00:00:00Z"});
        let zero = serde_json::json!({"order_id":"zero", "customer_id":"c1", "product_id":"p1", "amount":0, "event_time":"2026-08-09T00:01:00Z"});
        let phases: Vec<Phase> = serde_json::from_value(serde_json::json!([
            {"name":"initial_load", "events":[
                {"relation":"orders", "op":"insert", "after":minimum},
                {"relation":"orders", "op":"insert", "after":zero}
            ]},
            {"name":"checkpoint_restart", "events":[]},
            {"name":"retract", "events":[
                {"relation":"orders", "op":"delete", "before":minimum}
            ]},
            {"name":"checkpoint_restart", "events":[]}
        ]))
        .unwrap();
        let workload = Workload {
            id: "top_k".into(),
            sql: vec!["SELECT customer_id, SUM(amount + 0) AS total FROM orders WHERE amount <= 0 GROUP BY customer_id".into()],
            expected_final: vec![serde_json::from_value(serde_json::json!({"customer_id":"c1", "total":0})).unwrap()],
        };
        let outcome = run_workload(&workload, &phases, &corpus_catalogs().unwrap())
            .await
            .unwrap();
        assert!(
            matches!(outcome, CorrectnessStatusV2::Passed { .. }),
            "{outcome:?}"
        );

        let below_range = serde_json::json!({"order_id":"negative", "customer_id":"c1", "product_id":"p1", "amount":-1, "event_time":"2026-08-09T00:01:00Z"});
        let overflowing: Vec<Phase> = serde_json::from_value(serde_json::json!([
            {"name":"initial_load", "events":[{"relation":"orders", "op":"insert", "after":minimum}]},
            {"name":"overflow", "events":[{"relation":"orders", "op":"insert", "after":below_range}]}
        ])).unwrap();
        let error = run_workload(&workload, &overflowing, &corpus_catalogs().unwrap())
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("generic_runtime_state"),
            "{error}"
        );

        let joined_phases: Vec<Phase> = serde_json::from_value(serde_json::json!([
            {"name":"initial_load", "events":[
                {"relation":"customers", "op":"insert", "after":{"customer_id":"c1", "region":"north"}},
                {"relation":"orders", "op":"insert", "after":minimum},
                {"relation":"orders", "op":"insert", "after":zero}
            ]},
            {"name":"checkpoint_restart", "events":[]},
            {"name":"retract", "events":[{"relation":"orders", "op":"delete", "before":minimum}]},
            {"name":"checkpoint_restart", "events":[]}
        ])).unwrap();
        let joined = Workload {
            id: "inner_join".into(),
            sql: vec!["SELECT c.region, SUM(o.amount + 0) AS total FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.amount <= 0 GROUP BY c.region".into()],
            expected_final: vec![serde_json::from_value(serde_json::json!({"region":"north", "total":0})).unwrap()],
        };
        let outcome = run_workload(&joined, &joined_phases, &corpus_catalogs().unwrap())
            .await
            .unwrap();
        assert!(
            matches!(outcome, CorrectnessStatusV2::Passed { .. }),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn inner_join_true_matches_unfiltered_plan_and_oracle_after_restart() {
        let corpus: Corpus = serde_json::from_str(CORPUS).unwrap();
        let catalogs = corpus_catalogs().unwrap();
        let inputs = corpus_input_catalogs("inner_join", &catalogs).unwrap();
        let schema = output_schema("inner_join").unwrap();
        let mut source = SourceState::new();
        for catalog in &catalogs {
            source.insert(catalog.relation_schema.relation_id.clone(), BTreeMap::new());
        }
        for phase in &corpus.phases {
            for change in &phase.events {
                apply_source_change(&mut source, change).unwrap();
            }
        }
        for expression in ["o.amount", "o.amount + 10", "o.amount * 2", "o.amount - 10"] {
            let prefix = format!("SELECT c.region, SUM({expression}) AS total FROM customers c JOIN orders o ON c.customer_id = o.customer_id");
            let sql = format!("{prefix} WHERE TRUE GROUP BY c.region");
            let plain = format!("{prefix} GROUP BY c.region");
            let plan = lower_corpus_sql(&sql, &inputs, &schema).unwrap();
            let unfiltered = lower_corpus_sql(&plain, &inputs, &schema).unwrap();
            assert_eq!(plan.view_sql, sql);
            assert_eq!(plan.execution, unfiltered.execution);
            let expected_final = oracle_snapshot(&sql, &inputs, &source)
                .await
                .unwrap()
                .into_iter()
                .map(|row| serde_json::from_str::<Map<String, Value>>(&row.row).unwrap())
                .collect();
            let workload = Workload {
                id: "inner_join".into(),
                sql: vec![sql],
                expected_final,
            };
            let outcome = run_workload(&workload, &corpus.phases, &catalogs)
                .await
                .unwrap();
            assert!(
                matches!(outcome, CorrectnessStatusV2::Passed { verified_phases, .. }
                if verified_phases == corpus.phases.iter().map(|phase| phase.name.clone()).collect::<Vec<_>>())
            );
            let false_sql = format!("{prefix} WHERE FALSE GROUP BY c.region");
            assert!(lower_corpus_sql(&false_sql, &inputs, &schema).is_err());
        }
    }

    #[tokio::test]
    async fn generated_sql_combinations_match_datafusion() {
        let corpus: Corpus = serde_json::from_str(CORPUS).unwrap();
        let catalogs = corpus_catalogs().unwrap();
        let mut source = SourceState::new();
        for catalog in &catalogs {
            source.insert(catalog.relation_schema.relation_id.clone(), BTreeMap::new());
        }
        for phase in &corpus.phases {
            for change in &phase.events {
                apply_source_change(&mut source, change).unwrap();
            }
        }
        let mut cases = Vec::new();
        for expression in [
            "amount",
            "amount * 2",
            "amount + 10",
            "amount - 10",
            "amount / 2",
        ] {
            for predicate in [
                "TRUE",
                "amount >= 50",
                "amount < 50",
                "amount <> 30",
                "amount >= 25 AND amount <= 70",
                "amount = 40",
            ] {
                cases.push((
                    "filter_project",
                    Expected::Passed,
                    format!(
                        "SELECT order_id, {expression} AS doubled FROM orders WHERE {predicate}"
                    ),
                ));
            }
        }
        for expression in ["amount", "amount + 10", "amount * 2", "amount - 10"] {
            for predicate in [
                "TRUE",
                "amount >= 50",
                "amount < 70",
                "product_id = 'p1'",
                "amount <> 30",
                "amount = 40",
            ] {
                for (first, second, third) in [
                    ("SUM", "MIN", "MAX"),
                    ("SUM", "MAX", "MIN"),
                    ("MIN", "SUM", "MAX"),
                    ("MIN", "MAX", "SUM"),
                    ("MAX", "SUM", "MIN"),
                    ("MAX", "MIN", "SUM"),
                ] {
                    cases.push(("aggregate", Expected::Passed, format!("SELECT customer_id, {first}({expression}) AS total, COUNT(*) AS order_count, {second}({expression}) AS minimum, {third}({expression}) AS maximum, AVG({expression}) AS average FROM orders WHERE {predicate} GROUP BY customer_id")));
                }
            }
        }
        for join in ["JOIN", "LEFT JOIN"] {
            for predicate in [
                "TRUE",
                "o.amount >= 50",
                "o.amount < 70",
                "c.region = 'north'",
                "o.amount <> 30",
            ] {
                for expression in ["o.amount", "o.amount + 10", "o.amount * 2", "o.amount - 10"] {
                    cases.push((if join == "JOIN" { "inner_join" } else { "left_join" }, if join == "JOIN" { Expected::Passed } else { Expected::Unsupported }, format!("SELECT c.region, SUM({expression}) AS total FROM customers c {join} orders o ON c.customer_id = o.customer_id WHERE {predicate} GROUP BY c.region")));
                }
            }
        }
        assert_eq!(cases.len(), 214);
        let mut passed = 0;
        let mut unsupported = 0;
        let mut schema_mismatches = 0;
        let mut failures = Vec::new();
        let mut family_counts = BTreeMap::<&str, [usize; 4]>::new();
        let mut reasons = BTreeMap::<String, usize>::new();
        for (index, (family, expected, sql)) in cases.iter().enumerate() {
            let schema_family = if *family == "left_join" {
                "inner_join"
            } else {
                family
            };
            let inputs = corpus_input_catalogs(schema_family, &catalogs).unwrap();
            let schema = output_schema(schema_family).unwrap();
            match lower_corpus_sql(sql, &inputs, &schema) {
                Err(ViewPlanError::UnsupportedShape { reason }) => {
                    let mut unkeyed_schema = schema.clone();
                    unkeyed_schema.primary_key.clear();
                    let schema_mismatch = lower_corpus_sql(sql, &inputs, &unkeyed_schema).is_ok();
                    if schema_mismatch {
                        schema_mismatches += 1;
                    } else {
                        unsupported += 1;
                    }
                    family_counts.entry(family).or_default()
                        [if schema_mismatch { 2 } else { 1 }] += 1;
                    *reasons
                        .entry(format!(
                            "{}: {reason}",
                            if schema_mismatch {
                                "SCHEMA"
                            } else {
                                "ADMISSION"
                            }
                        ))
                        .or_default() += 1;
                    println!(
                        "{index:03} {} {sql} :: {reason}",
                        if schema_mismatch {
                            "SCHEMA_MISMATCH"
                        } else {
                            "UNSUPPORTED"
                        }
                    );
                    let actual = if schema_mismatch {
                        Expected::SchemaMismatch
                    } else {
                        Expected::Unsupported
                    };
                    if *expected != actual {
                        failures.push(format!(
                            "{index:03} expected {expected:?}, got {actual:?}: {sql} :: {reason}"
                        ));
                    }
                    continue;
                }
                Err(error) => {
                    family_counts.entry(family).or_default()[3] += 1;
                    failures.push(format!("{index:03} admission {sql} :: {error}"));
                    continue;
                }
                Ok(_) if *expected != Expected::Passed => {
                    family_counts.entry(family).or_default()[3] += 1;
                    failures.push(format!("{index:03} unexpected admission {sql}"));
                    continue;
                }
                Ok(_) => {}
            }
            let result: Result<CorrectnessStatusV2, DynError> = async {
                let expected_final = oracle_snapshot(sql, &inputs, &source)
                    .await?
                    .into_iter()
                    .map(|row| serde_json::from_str::<Map<String, Value>>(&row.row))
                    .collect::<Result<Vec<_>, _>>()?;
                let workload = Workload {
                    id: schema_family.to_string(),
                    sql: vec![sql.clone()],
                    expected_final,
                };
                run_workload(&workload, &corpus.phases, &catalogs).await
            }
            .await;
            match result {
                Ok(CorrectnessStatusV2::Passed { .. }) => {
                    passed += 1;
                    family_counts.entry(family).or_default()[0] += 1;
                    println!("{index:03} PASSED {sql}");
                }
                other => {
                    family_counts.entry(family).or_default()[3] += 1;
                    failures.push(format!("{index:03} execution {sql} :: {other:?}"));
                }
            }
        }
        for failure in &failures {
            println!("FAILED {failure}");
        }
        for (family, [passed, unsupported, schema_mismatch, failed]) in &family_counts {
            println!("FAMILY {family} PASSED {passed} UNSUPPORTED {unsupported} SCHEMA_MISMATCH {schema_mismatch} FAILED {failed}");
        }
        for (reason, count) in reasons {
            println!("REASON {count} {reason}");
        }
        println!(
            "TOTAL {} PASSED {passed} UNSUPPORTED {unsupported} SCHEMA_MISMATCH {schema_mismatches} EXPECTATION_OR_EXECUTION_FAILURES {}",
            cases.len(),
            failures.len()
        );
        assert_eq!(family_counts.get("filter_project"), Some(&[30, 0, 0, 0]));
        assert_eq!(family_counts.get("aggregate"), Some(&[144, 0, 0, 0]));
        assert_eq!(family_counts.get("inner_join"), Some(&[20, 0, 0, 0]));
        assert_eq!(family_counts.get("left_join"), Some(&[0, 20, 0, 0]));
        assert!(
            failures.is_empty(),
            "{} combinations failed",
            failures.len()
        );
        assert_eq!(passed, 194);
    }
}
