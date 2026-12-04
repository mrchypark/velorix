#[allow(dead_code)]
mod baseline {
    include!("../examples/incremental_sql_baseline.rs");
    include!("support/sql_support_registry.rs");

    #[derive(Debug, PartialEq, Eq)]
    enum Expected {
        Passed,
        Unsupported,
        SchemaMismatch,
    }

    async fn run_left_group_workload(
        sql: &str,
        phases: &[Phase],
        all_catalogs: &[VelorixRelationCatalogV1],
    ) -> Result<(), DynError> {
        let catalogs = corpus_input_catalogs("inner_join", all_catalogs)?;
        let mut output = output_schema("inner_join")?;
        output.columns[0].nullable = catalogs
            .iter()
            .find(|catalog| catalog.relation_schema.relation_id == "customers")
            .and_then(|catalog| {
                catalog
                    .relation_schema
                    .columns
                    .iter()
                    .find(|column| column.column_id == "region")
            })
            .ok_or("missing customers.region schema")?
            .nullable;
        output.columns[1].nullable = true;
        let plan = lower_corpus_sql(sql, &catalogs, &output)?;
        let inputs = catalogs
            .iter()
            .map(catalog_input_relation_schema)
            .collect::<Result<Vec<_>, _>>()?;
        let identity = standing_identity("left_group", sql);
        let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
            &identity,
            &catalogs,
            plan,
            &inputs,
            std::slice::from_ref(&output),
        )?;
        let mut source = SourceState::new();
        for catalog in all_catalogs {
            source.insert(catalog.relation_schema.relation_id.clone(), BTreeMap::new());
        }
        let mut offsets = catalogs
            .iter()
            .map(|catalog| (catalog.relation_schema.relation_id.clone(), 0_u64))
            .collect::<BTreeMap<_, _>>();
        let mut event_time = BTreeMap::new();
        let mut verifier = FrontierConformanceVerifierV1::default();
        let mut epoch = 0_u64;
        for (index, phase) in phases.iter().enumerate() {
            for change in &phase.events {
                apply_source_change(&mut source, change)?;
            }
            let relevant = phase
                .events
                .iter()
                .filter(|change| offsets.contains_key(&change.relation))
                .cloned()
                .collect::<Vec<_>>();
            let observed_delta = if phase.name == "checkpoint_restart" {
                runtime = restore_standing_runtime(runtime.checkpoint()?)?;
                Vec::new()
            } else if relevant.is_empty() {
                Vec::new()
            } else {
                epoch += 1;
                let batches = relation_input_batches(
                    &catalogs,
                    &relevant,
                    &mut offsets,
                    None,
                    &mut event_time,
                )?;
                let commit = runtime.apply_changes(
                    epoch,
                    EpochIdempotencyKey::new(format!("left-group-{epoch}"))?,
                    batches,
                )?;
                canonical_delta(&output, &commit.output_deltas[0].delta)?
            };
            verifier.verify_committed_frontier(CommittedFrontierEvidenceV1 {
                frontier: index as u64 + 1,
                oracle_snapshot: oracle_snapshot(sql, &catalogs, &source).await?,
                observed_delta,
                observed_snapshot: runtime_snapshot(
                    runtime.as_ref(),
                    &identity,
                    "left_group",
                    &output,
                    epoch,
                )?,
            })?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn left_payload_group_matches_oracle_across_late_match_and_retraction() {
        let phases: Vec<Phase> = serde_json::from_value(serde_json::json!([
            {"name":"initial", "events":[
                {"relation":"customers", "op":"insert", "after":{"customer_id":"c1", "region":"north"}},
                {"relation":"customers", "op":"insert", "after":{"customer_id":"c2", "region":"north"}},
                {"relation":"customers", "op":"insert", "after":{"customer_id":"c3", "region":"south"}}
            ]},
            {"name":"checkpoint_restart", "events":[]},
            {"name":"late_match", "events":[
                {"relation":"orders", "op":"insert", "after":{"order_id":"o1", "customer_id":"c1", "product_id":"p1", "amount":40, "event_time":"2026-08-09T00:00:00Z"}},
                {"relation":"orders", "op":"insert", "after":{"order_id":"o2", "customer_id":"c1", "product_id":"p2", "amount":60, "event_time":"2026-08-09T00:01:00Z"}}
            ]},
            {"name":"checkpoint_restart", "events":[]},
            {"name":"internal_retract", "events":[
                {"relation":"orders", "op":"delete", "before":{"order_id":"o1", "customer_id":"c1", "product_id":"p1", "amount":40, "event_time":"2026-08-09T00:00:00Z"}},
                {"relation":"orders", "op":"delete", "before":{"order_id":"o2", "customer_id":"c1", "product_id":"p2", "amount":60, "event_time":"2026-08-09T00:01:00Z"}}
            ]},
            {"name":"checkpoint_restart", "events":[]}
        ])).unwrap();
        let catalogs = corpus_catalogs().unwrap();
        for predicate in ["TRUE", "o.amount >= 50", "c.region = 'north'"] {
            let sql = format!("SELECT c.region, SUM(o.amount + 10) AS total FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id WHERE {predicate} GROUP BY c.region");
            run_left_group_workload(&sql, &phases, &catalogs)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn nullable_left_payload_null_group_matches_oracle_through_retractions_and_restart() {
        let phases: Vec<Phase> = serde_json::from_value(serde_json::json!([
            {"name":"initial", "events":[
                {"relation":"customers", "op":"insert", "after":{"customer_id":"c1", "region":null}},
                {"relation":"customers", "op":"insert", "after":{"customer_id":"c2", "region":null}}
            ]},
            {"name":"checkpoint_restart", "events":[]},
            {"name":"first_match", "events":[
                {"relation":"orders", "op":"insert", "after":{"order_id":"o1", "customer_id":"c1", "product_id":"p1", "amount":40, "event_time":"2026-08-09T00:00:00Z"}}
            ]},
            {"name":"checkpoint_restart", "events":[]},
            {"name":"delayed_match", "events":[
                {"relation":"orders", "op":"insert", "after":{"order_id":"o2", "customer_id":"c2", "product_id":"p2", "amount":60, "event_time":"2026-08-09T00:01:00Z"}}
            ]},
            {"name":"checkpoint_restart", "events":[]},
            {"name":"retract_first_match", "events":[
                {"relation":"orders", "op":"delete", "before":{"order_id":"o1", "customer_id":"c1", "product_id":"p1", "amount":40, "event_time":"2026-08-09T00:00:00Z"}}
            ]},
            {"name":"retract_last_match", "events":[
                {"relation":"orders", "op":"delete", "before":{"order_id":"o2", "customer_id":"c2", "product_id":"p2", "amount":60, "event_time":"2026-08-09T00:01:00Z"}}
            ]},
            {"name":"checkpoint_restart", "events":[]}
        ])).unwrap();
        let mut catalogs = corpus_catalogs().unwrap();
        let customers = catalogs
            .iter_mut()
            .find(|catalog| catalog.relation_schema.relation_id == "customers")
            .unwrap();
        customers
            .relation_schema
            .columns
            .iter_mut()
            .find(|column| column.column_id == "region")
            .unwrap()
            .nullable = true;
        let fingerprint =
            SchemaFingerprintV1::for_relation_schema(&customers.relation_schema).unwrap();
        customers.schema_fingerprint = fingerprint.clone();
        customers.incremental_relation.schema_fingerprint = fingerprint;

        let sql = "SELECT c.region, SUM(o.amount + 10) AS total FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.region";
        run_left_group_workload(sql, &phases, &catalogs)
            .await
            .unwrap();
    }

    #[test]
    fn left_payload_group_admission_rejects_unretained_or_incompatible_shapes() {
        let catalogs = corpus_catalogs().unwrap();
        let inputs = corpus_input_catalogs("inner_join", &catalogs).unwrap();
        let plan = velorix_core::view_plan::validate_supported_join_view_sql(
            "SELECT c.region, SUM(o.amount) AS total FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.region",
            &inputs,
        ).unwrap();
        assert_eq!(plan.left_join_key_column_id, "customer_id");
        assert_eq!(plan.group_key_column_id, "region");
        assert_eq!(plan.sum_value_column_id, "region");
        for sql in [
            "SELECT o.product_id, SUM(o.amount) AS total FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id GROUP BY o.product_id",
            "SELECT c.region, SUM(o.amount + c.customer_id) AS total FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.region",
        ] {
            assert!(velorix_core::view_plan::validate_supported_join_view_sql(sql, &inputs).is_err(), "{sql}");
        }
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
                    cases.push((if join == "JOIN" { "inner_join" } else { "left_join" }, Expected::Passed, format!("SELECT c.region, SUM({expression}) AS total FROM customers c {join} orders o ON c.customer_id = o.customer_id WHERE {predicate} GROUP BY c.region")));
                }
            }
        }
        assert_eq!(cases.len(), 214);
        let mut registry_cases = load_sql_support_registry("sql_combination");
        assert_eq!(registry_cases.len(), 214);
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
            let mut schema = output_schema(schema_family).unwrap();
            if *family == "left_join" {
                // An unmatched preserved row makes the right-side SUM NULL.
                schema.columns[1].nullable = true;
            }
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
                    assert_sql_support_registry_case(
                        &mut registry_cases,
                        &format!("sql_combination.{index:03}"),
                        family,
                        sql,
                        "passed",
                        "rejected",
                        "unclassified",
                        None,
                    );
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
            if *family == "left_join" {
                match run_left_group_workload(sql, &corpus.phases, &catalogs).await {
                    Ok(()) => {
                        passed += 1;
                        family_counts.entry(family).or_default()[0] += 1;
                        println!("{index:03} PASSED {sql}");
                        assert_sql_support_registry_case(
                            &mut registry_cases,
                            &format!("sql_combination.{index:03}"),
                            family,
                            sql,
                            "passed",
                            "passed",
                            "supported_bounded",
                            None,
                        );
                    }
                    Err(error) => {
                        family_counts.entry(family).or_default()[3] += 1;
                        failures.push(format!("{index:03} execution {sql} :: {error}"));
                    }
                }
                continue;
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
                    assert_sql_support_registry_case(
                        &mut registry_cases,
                        &format!("sql_combination.{index:03}"),
                        family,
                        sql,
                        "passed",
                        "passed",
                        "supported_bounded",
                        None,
                    );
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
        assert_eq!(family_counts.get("left_join"), Some(&[20, 0, 0, 0]));
        assert!(
            failures.is_empty(),
            "{} combinations failed",
            failures.len()
        );
        assert!(
            registry_cases.is_empty(),
            "{} SQL-combination registry cases were not observed",
            registry_cases.len()
        );
        assert_eq!(passed, 214);
    }
}
