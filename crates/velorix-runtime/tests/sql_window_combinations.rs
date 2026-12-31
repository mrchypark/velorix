#[allow(dead_code)]
mod baseline {
    include!("../examples/incremental_sql_baseline.rs");

    #[cfg(test)]
    mod generated_window_sql {
        use super::*;
        include!("support/sql_support_registry.rs");

        const WINDOW_DATAFUSION_SQL: &str = "SELECT customer_id, date_bin(INTERVAL '2' MINUTE, event_time, TIMESTAMP '1970-01-01 00:00:00') AS window_start, SUM(amount) AS total FROM orders GROUP BY customer_id, window_start";
        const WINDOW_TOTALS_SQL: &str = "SELECT window_start, SUM(total) AS total FROM customer_window_totals GROUP BY window_start";
        const POSITIVE_WINDOWS_SQL: &str =
            "SELECT window_start, total FROM window_totals WHERE total >= 0";

        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        enum Expected {
            Supported,
            Rejected,
        }

        enum CasePlan {
            Single,
            TwoStage { flat_total: &'static str },
            Explicit(DagSpec),
        }

        struct Case {
            family: &'static str,
            label: String,
            sql: Vec<String>,
            expected: Expected,
            plan: CasePlan,
        }

        #[tokio::test]
        async fn deterministic_window_ranking_and_multiview_combinations_match_oracle() {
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

            let cases = generate_cases();
            let mut registry_cases = load_sql_support_registry("sql_window");
            assert_eq!(registry_cases.len(), 35);
            let mut passed = 0;
            let mut rejected = 0;
            let mut errors = 0;
            let mut two_stage_passes = 0;
            let mut unexpected = Vec::new();
            let mut observations = Vec::with_capacity(cases.len());
            assert!(corpus.phases.iter().any(|p| p.name == "checkpoint_restart"));
            for (index, case) in cases.iter().enumerate() {
                let expected_final = match case.expected {
                    Expected::Supported => oracle_final_rows(case, &catalogs, &source, &corpus)
                        .await
                        .unwrap_or_else(|error| panic!("{} oracle: {error}", case.label)),
                    Expected::Rejected => Vec::new(),
                };
                let workload = Workload {
                    id: case.family.to_string(),
                    sql: case.sql.clone(),
                    expected_final,
                };
                let result = if let CasePlan::Explicit(dag) = &case.plan {
                    run_explicit_dag(
                        &dag.stages,
                        &dag.final_stage,
                        &corpus.phases,
                        &catalogs,
                        &workload.expected_final,
                    )
                    .await
                } else if matches!(case.plan, CasePlan::TwoStage { .. }) {
                    // This runner extracts both original SELECTs and admits each stage
                    // against its real inputs, including the published upstream delta.
                    run_chained_workload(&workload, &corpus.phases, &catalogs).await
                } else if case.family == "fixed_window" && case.label.contains("_window_first_") {
                    let mut schema = output_schema("fixed_window").unwrap();
                    schema.columns.swap(0, 1);
                    set_schema_identity(&mut schema, "fixed_window");
                    let stage = DagStage {
                        name: "fixed_window".into(),
                        sql: case.sql[0].clone(),
                        oracle_sql: "SELECT date_bin(INTERVAL '2' MINUTE, event_time, TIMESTAMP '1970-01-01 00:00:00') AS window_start, customer_id, SUM(amount) AS total FROM orders GROUP BY window_start, customer_id".into(),
                        inputs: vec!["orders".into()],
                        output: schema,
                        late_policy: None,
                    };
                    run_explicit_dag(
                        &[stage],
                        "fixed_window",
                        &corpus.phases,
                        &catalogs,
                        &workload.expected_final,
                    )
                    .await
                } else {
                    run_workload(&workload, &corpus.phases, &catalogs).await
                };
                let (observed, actual) = match result {
                    Ok(CorrectnessStatusV2::Passed {
                        verified_phases, ..
                    }) => {
                        if matches!(case.plan, CasePlan::TwoStage { .. }) {
                            assert!(
                                verified_phases
                                    .iter()
                                    .eq(corpus.phases.iter().map(|p| &p.name)),
                                "{} skipped a DAG frontier: {verified_phases:?}",
                                case.label
                            );
                            two_stage_passes += 1;
                        }
                        passed += 1;
                        ("passed", "SUPPORTED".to_string())
                    }
                    Ok(CorrectnessStatusV2::Unsupported { reason }) => {
                        rejected += 1;
                        ("rejected", format!("REJECTED: {reason}"))
                    }
                    Ok(CorrectnessStatusV2::Failed { reason }) => {
                        errors += 1;
                        ("failed", format!("MISMATCH: {reason}"))
                    }
                    Ok(other) => {
                        errors += 1;
                        ("error", format!("ERROR: unexpected status {other:?}"))
                    }
                    Err(error) => {
                        errors += 1;
                        ("error", format!("ERROR: {error}"))
                    }
                };
                let (expected, support_status) = match case.expected {
                    Expected::Supported => ("passed", "supported_bounded"),
                    Expected::Rejected => ("rejected", "unclassified"),
                };
                observations.push((expected, observed, support_status));
                println!(
                    "CASE {index:03} {} {} {:?} :: {}",
                    case.family,
                    case.label,
                    case.expected,
                    case.sql.join(" ; ")
                );
                println!("CLASS {index:03} {actual}");
                if observed != expected {
                    unexpected.push(format!(
                        "case {index:03} {} expected {:?}, got {actual}; SQL={:?}",
                        case.label, case.expected, case.sql
                    ));
                }
            }

            println!(
                "TOTAL {} SUPPORTED {passed} REJECTED {rejected} TWO_STAGE_PASSED {two_stage_passes} ERRORS {errors} UNEXPECTED {}",
                cases.len(),
                unexpected.len()
            );
            for failure in &unexpected {
                println!("UNEXPECTED {failure}");
            }
            assert_eq!(cases.len(), 35);
            assert!(
                unexpected.is_empty(),
                "{} unexpected outcomes",
                unexpected.len()
            );
            assert_eq!((passed, rejected, two_stage_passes), (34, 1, 12));
            // Validate the registry only after every observed outcome matched.
            for (index, case) in cases.iter().enumerate() {
                let (expected, observed, support_status) = observations[index];
                assert_sql_support_registry_case(
                    &mut registry_cases,
                    &format!("sql_window.{index:03}"),
                    case.family,
                    &case.sql.join(" ; "),
                    expected,
                    observed,
                    support_status,
                    Some(&case.label),
                );
            }
            assert!(
                registry_cases.is_empty(),
                "{} window registry cases were not observed",
                registry_cases.len()
            );
        }

        #[test]
        fn dag_delta_uses_only_public_values_and_preserves_multiplicity() {
            use velorix_core::delta::{DeltaKey, DeltaRecord, DeltaValue};
            let schema = relation_schema("visible", vec![("label", SqlDataType::Utf8)], vec![]);
            let delta = DeltaBatch::from_records(vec![
                DeltaRecord::new(
                    DeltaKey::from_json(serde_json::json!({"hidden":"group-a"})),
                    DeltaValue::from_json(serde_json::json!({"label":"same"})),
                    1,
                ),
                DeltaRecord::new(
                    DeltaKey::from_json(serde_json::json!({"hidden":"group-b"})),
                    DeltaValue::from_json(serde_json::json!({"label":"same"})),
                    1,
                ),
                DeltaRecord::new(
                    DeltaKey::from_json(serde_json::json!({"label":"same"})),
                    DeltaValue::from_json(Value::Null),
                    1,
                ),
            ]);
            let rows = canonical_delta(&schema, &delta).unwrap();
            assert_eq!(rows.iter().map(|row| row.weight).sum::<i64>(), 3);
            assert!(rows.iter().all(|row| row.row == r#"{"label":"same"}"#));
        }

        #[test]
        fn dag_source_bag_preserves_duplicates_and_retracts_one() {
            let mut catalog = find_catalog(&corpus_catalogs().unwrap(), "orders").unwrap();
            catalog.relation_schema.primary_key_column_ids.clear();
            let mut source = BTreeMap::from([("orders".to_string(), BTreeMap::new())]);
            let insert = insert_order("o1", "c1", 10, "2026-08-09T00:00:10Z");
            apply_dag_source_change(&mut source, std::slice::from_ref(&catalog), &insert).unwrap();
            apply_dag_source_change(&mut source, std::slice::from_ref(&catalog), &insert).unwrap();
            assert_eq!(source["orders"].len(), 2);
            let retract = Change {
                relation: "orders".into(),
                op: "delete".into(),
                before: insert.after,
                after: None,
            };
            apply_dag_source_change(&mut source, &[catalog], &retract).unwrap();
            assert_eq!(source["orders"].len(), 1);
        }

        #[tokio::test]
        async fn explicit_dag_rejects_cycles_and_missing_dependencies() {
            let schema =
                |name: &str| relation_schema(name, vec![("v", SqlDataType::Int64)], vec!["v"]);
            let stage = |name: &str, input: &str| DagStage {
                name: name.into(),
                sql: format!("SELECT v FROM {input}"),
                oracle_sql: format!("SELECT v FROM {input}"),
                inputs: vec![input.into()],
                output: schema(name),
                late_policy: None,
            };
            assert!(run_explicit_dag(
                &[stage("a", "b"), stage("b", "a"), stage("c", "a")],
                "c",
                &[],
                &[],
                &[]
            )
            .await
            .is_err());
            assert!(
                run_explicit_dag(&[stage("a", "missing")], "a", &[], &[], &[])
                    .await
                    .is_err()
            );
            for final_stage in ["a", "unknown"] {
                let error = run_explicit_dag(
                    &[stage("a", "source"), stage("b", "a")],
                    final_stage,
                    &[],
                    &[],
                    &[],
                )
                .await
                .unwrap_err();
                assert!(error
                    .to_string()
                    .contains("final stage must name a terminal"));
            }
        }

        #[tokio::test]
        async fn explicit_dag_publishes_empty_global_output_before_source_changes() {
            let first = DagStage {
                name: "empty_count".into(),
                sql: "SELECT COUNT(*) AS n FROM orders".into(),
                oracle_sql: "SELECT COUNT(*) AS n FROM orders".into(),
                inputs: vec!["orders".into()],
                output: relation_schema("empty_count", vec![("n", SqlDataType::Int64)], vec![]),
                late_policy: None,
            };
            let second = DagStage {
                name: "count_copy".into(),
                sql: "SELECT n FROM empty_count".into(),
                oracle_sql: "SELECT n FROM empty_count".into(),
                inputs: vec!["empty_count".into()],
                output: relation_schema("count_copy", vec![("n", SqlDataType::Int64)], vec![]),
                late_policy: None,
            };
            let expected = vec![Map::from_iter([("n".into(), Value::from(0))])];
            let empty = DagStage {
                name: "empty_sink".into(),
                sql: "SELECT n FROM empty_count WHERE n > 0".into(),
                oracle_sql: "SELECT n FROM empty_count WHERE n > 0".into(),
                inputs: vec!["empty_count".into()],
                output: relation_schema("empty_sink", vec![("n", SqlDataType::Int64)], vec![]),
                late_policy: None,
            };
            // Two sinks have different results; the explicit selection wins.
            let outcome = run_explicit_dag(
                &[second, first, empty],
                "count_copy",
                &[],
                &corpus_catalogs().unwrap(),
                &expected,
            )
            .await
            .unwrap();
            assert!(matches!(outcome, CorrectnessStatusV2::Passed { .. }));
        }

        #[test]
        fn published_binding_does_not_declare_an_event_time_column() {
            let upstream = relation_schema(
                "upstream",
                vec![
                    ("customer_id", SqlDataType::Utf8),
                    ("ts", SqlDataType::Int64),
                    ("total", SqlDataType::Int64),
                ],
                vec!["customer_id", "ts"],
            );
            let binding = published_relation_binding_v1(
                "upstream",
                1,
                &stable_bytes_hash(b"upstream-plan"),
                &upstream,
            )
            .unwrap();
            let catalog = catalog_from_published_relation_binding(&binding).unwrap();
            assert!(catalog.relation_schema.event_time_column_id.is_none());
            let sql = "SELECT customer_id, window_start, SUM(total) AS total FROM TUMBLE(upstream, DESCRIPTOR(ts), INTERVAL '2' MINUTE) GROUP BY customer_id, window_start";
            let error =
                velorix_core::view_plan::validate_supported_tumbling_window_sql(sql, &catalog)
                    .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("declared relation event-time column"),
                "{error}"
            );
        }

        #[tokio::test]
        async fn renamed_explicit_three_stage_dag_checks_late_retraction_and_restart() {
            let mut first_schema = output_schema("fixed_window").unwrap();
            set_schema_identity(&mut first_schema, "account_windows");
            let second_schema = relation_schema(
                "time_totals",
                vec![
                    ("window_start", SqlDataType::Int64),
                    ("total", SqlDataType::Int64),
                ],
                vec!["window_start"],
            );
            let final_schema = relation_schema(
                "visible_totals",
                vec![
                    ("window_start", SqlDataType::Int64),
                    ("total", SqlDataType::Int64),
                ],
                vec!["window_start"],
            );
            let first = DagStage {
                name: "account_windows".into(),
                sql: "SELECT customer_id, window_start, SUM(amount) AS total FROM TUMBLE(orders, DESCRIPTOR(event_time), INTERVAL '2' MINUTE) GROUP BY customer_id, window_start".into(),
                oracle_sql: WINDOW_DATAFUSION_SQL.into(),
                inputs: vec!["orders".into()],
                output: first_schema,
                late_policy: Some(LateRowPolicy::CorrectWithinHorizon { horizon_ns: 300_000_000_000 }),
            };
            let second = DagStage {
                name: "time_totals".into(),
                sql: "SELECT window_start, SUM(total) AS total FROM account_windows GROUP BY window_start".into(),
                oracle_sql: "SELECT window_start, SUM(total) AS total FROM account_windows GROUP BY window_start".into(),
                inputs: vec!["account_windows".into()], output: second_schema, late_policy: None,
            };
            let third = DagStage {
                name: "visible_totals".into(),
                sql: "SELECT window_start, total FROM time_totals WHERE total >= 0".into(),
                oracle_sql: "SELECT window_start, total FROM time_totals WHERE total >= 0".into(),
                inputs: vec!["time_totals".into()],
                output: final_schema,
                late_policy: None,
            };
            let before_delete = insert_order("o2", "c2", 20, "2026-08-09T00:00:20Z")
                .after
                .unwrap();
            let phases = vec![
                Phase {
                    name: "initial".into(),
                    events: vec![
                        insert_order("o1", "c1", 10, "2026-08-09T00:00:10Z"),
                        insert_order("o2", "c2", 20, "2026-08-09T00:00:20Z"),
                    ],
                },
                Phase {
                    name: "late_insert".into(),
                    events: vec![insert_order("o3", "c1", 7, "2026-08-09T00:00:05Z")],
                },
                Phase {
                    name: "checkpoint_restart".into(),
                    events: vec![],
                },
                Phase {
                    name: "update_after_restart".into(),
                    events: vec![update_order(
                        "o1",
                        "c1",
                        10,
                        "2026-08-09T00:00:10Z",
                        15,
                        "2026-08-09T00:00:10Z",
                    )],
                },
                Phase {
                    name: "late_retract".into(),
                    events: vec![Change {
                        relation: "orders".into(),
                        op: "delete".into(),
                        before: Some(before_delete),
                        after: None,
                    }],
                },
                Phase {
                    name: "checkpoint_restart".into(),
                    events: vec![],
                },
            ];
            let expected = vec![Map::from_iter([
                (
                    "window_start".into(),
                    Value::from(
                        timestamp_value_ns(&Value::String("2026-08-09T00:00:00Z".into())).unwrap(),
                    ),
                ),
                ("total".into(), Value::from(22)),
            ])];
            // The final stage is first, while the last entry is not terminal.
            for stages in [
                [third.clone(), second.clone(), first.clone()],
                [third.clone(), first.clone(), second.clone()],
            ] {
                let outcome = run_explicit_dag(
                    &stages,
                    "visible_totals",
                    &phases,
                    &corpus_catalogs().unwrap(),
                    &expected,
                )
                .await
                .unwrap();
                assert!(
                    matches!(outcome, CorrectnessStatusV2::Passed { verified_phases, .. } if verified_phases.len() == phases.len())
                );
            }
        }

        #[tokio::test]
        async fn three_stage_window_dag_propagates_late_insert_and_post_restart_update() {
            let catalogs = corpus_catalogs().unwrap();
            let orders = find_catalog(&catalogs, "orders").unwrap();
            let window_sql = "SELECT customer_id, window_start, SUM(amount) AS total FROM TUMBLE(orders, DESCRIPTOR(event_time), INTERVAL '2' MINUTE) GROUP BY customer_id, window_start";

            let mut customer_windows = output_schema("fixed_window").unwrap();
            set_schema_identity(&mut customer_windows, "customer_window_totals");
            let window_plan = velorix_core::view_plan::lower_supported_tumbling_window_sql_to_logical_plan_with_policy(
                window_sql,
                &orders,
                &customer_windows,
                Some(velorix_core::view_plan::LateRowPolicy::CorrectWithinHorizon {
                    horizon_ns: 120_000_000_000,
                }),
            )
            .unwrap();
            let customer_windows_binding = published_relation_binding_v1(
                "customer_window_totals",
                1,
                window_plan.plan_hash.as_deref().unwrap(),
                &customer_windows,
            )
            .unwrap();
            let customer_windows_catalog =
                catalog_from_published_relation_binding(&customer_windows_binding).unwrap();

            let window_totals = relation_schema(
                "window_totals",
                vec![
                    ("window_start", SqlDataType::Int64),
                    ("total", SqlDataType::Int64),
                ],
                vec!["window_start"],
            );
            let window_totals_plan = lower_supported_sql_to_logical_plan(
                WINDOW_TOTALS_SQL,
                std::slice::from_ref(&customer_windows_catalog),
                &window_totals,
            )
            .unwrap();
            let window_totals_binding = published_relation_binding_v1(
                "window_totals",
                1,
                window_totals_plan.plan_hash.as_deref().unwrap(),
                &window_totals,
            )
            .unwrap();
            let window_totals_catalog =
                catalog_from_published_relation_binding(&window_totals_binding).unwrap();

            let positive_windows = relation_schema(
                "positive_windows",
                vec![
                    ("window_start", SqlDataType::Int64),
                    ("total", SqlDataType::Int64),
                ],
                vec!["window_start"],
            );
            let positive_windows_plan = lower_supported_sql_to_logical_plan(
                POSITIVE_WINDOWS_SQL,
                std::slice::from_ref(&window_totals_catalog),
                &positive_windows,
            )
            .unwrap();

            let mut runtimes = vec![
                create_standing_runtime_with_logical_plan_and_catalogs(
                    &standing_identity("customer_window_totals", window_sql),
                    std::slice::from_ref(&orders),
                    window_plan,
                    &[catalog_input_relation_schema(&orders).unwrap()],
                    std::slice::from_ref(&customer_windows),
                )
                .unwrap(),
                create_standing_runtime_with_logical_plan_and_catalogs(
                    &standing_identity("window_totals", WINDOW_TOTALS_SQL),
                    std::slice::from_ref(&customer_windows_catalog),
                    window_totals_plan,
                    &[catalog_input_relation_schema(&customer_windows_catalog).unwrap()],
                    std::slice::from_ref(&window_totals),
                )
                .unwrap(),
                create_standing_runtime_with_logical_plan_and_catalogs(
                    &standing_identity("positive_windows", POSITIVE_WINDOWS_SQL),
                    std::slice::from_ref(&window_totals_catalog),
                    positive_windows_plan,
                    &[catalog_input_relation_schema(&window_totals_catalog).unwrap()],
                    std::slice::from_ref(&positive_windows),
                )
                .unwrap(),
            ];

            let mut source = SourceState::new();
            source.insert(orders.relation_schema.relation_id.clone(), BTreeMap::new());
            let phases = [
                (
                    "initial_insert",
                    vec![
                        insert_order("o1", "c1", 10, "2026-08-09T00:00:10Z"),
                        insert_order("o2", "c2", 20, "2026-08-09T00:00:20Z"),
                    ],
                ),
                (
                    "late_insert",
                    vec![insert_order("o3", "c1", 7, "2026-08-09T00:00:30Z")],
                ),
                ("checkpoint_restart", Vec::new()),
                (
                    "late_update_after_restart",
                    vec![update_order(
                        "o1",
                        "c1",
                        10,
                        "2026-08-09T00:00:10Z",
                        5,
                        "2026-08-09T00:00:10Z",
                    )],
                ),
                (
                    "next_window_insert",
                    vec![insert_order("o4", "c3", 3, "2026-08-09T00:02:10Z")],
                ),
            ];
            let mut offsets = BTreeMap::from([("orders".to_string(), 0_u64)]);
            let mut event_time_max_observed = BTreeMap::new();
            let mut published_offsets = [0_u64; 2];
            let mut epochs = [0_u64; 3];

            for (phase_index, (phase_name, changes)) in phases.iter().enumerate() {
                if *phase_name == "checkpoint_restart" {
                    for runtime in &mut runtimes {
                        *runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
                    }
                } else if !changes.is_empty() {
                    for change in changes {
                        apply_source_change(&mut source, change).unwrap();
                    }
                    let inputs = relation_input_batches(
                        std::slice::from_ref(&orders),
                        changes,
                        &mut offsets,
                        Some(("event_time", 120_000_000_000)),
                        &mut event_time_max_observed,
                    )
                    .unwrap();
                    epochs[0] += 1;
                    let first = runtimes[0]
                        .apply_changes(
                            epochs[0],
                            EpochIdempotencyKey::new(format!(
                                "three-stage-window-first-{}",
                                epochs[0]
                            ))
                            .unwrap(),
                            inputs,
                        )
                        .unwrap();
                    let first_rows =
                        canonical_delta(&customer_windows, &first.output_deltas[0].delta)
                            .unwrap()
                            .into_iter()
                            .map(|row| {
                                Ok((
                                    serde_json::from_str::<Map<String, Value>>(&row.row)?,
                                    row.weight,
                                ))
                            })
                            .collect::<Result<Vec<_>, DynError>>()
                            .unwrap();
                    if !first_rows.is_empty() {
                        let input = published_delta_input(
                            &customer_windows_catalog,
                            &customer_windows_binding,
                            first_rows,
                            &mut published_offsets[0],
                        )
                        .unwrap();
                        epochs[1] += 1;
                        let second = runtimes[1]
                            .apply_changes(
                                epochs[1],
                                EpochIdempotencyKey::new(format!(
                                    "three-stage-window-second-{}",
                                    epochs[1]
                                ))
                                .unwrap(),
                                vec![input],
                            )
                            .unwrap();
                        let second_rows =
                            canonical_delta(&window_totals, &second.output_deltas[0].delta)
                                .unwrap()
                                .into_iter()
                                .map(|row| {
                                    Ok((
                                        serde_json::from_str::<Map<String, Value>>(&row.row)?,
                                        row.weight,
                                    ))
                                })
                                .collect::<Result<Vec<_>, DynError>>()
                                .unwrap();
                        if !second_rows.is_empty() {
                            let input = published_delta_input(
                                &window_totals_catalog,
                                &window_totals_binding,
                                second_rows,
                                &mut published_offsets[1],
                            )
                            .unwrap();
                            epochs[2] += 1;
                            runtimes[2]
                                .apply_changes(
                                    epochs[2],
                                    EpochIdempotencyKey::new(format!(
                                        "three-stage-window-third-{}",
                                        epochs[2]
                                    ))
                                    .unwrap(),
                                    vec![input],
                                )
                                .unwrap();
                        }
                    }
                }

                let oracle_first = oracle_snapshot(
                    WINDOW_DATAFUSION_SQL,
                    std::slice::from_ref(&orders),
                    &source,
                )
                .await
                .unwrap();
                let first_source =
                    source_from_oracle_rows(&customer_windows_catalog, &oracle_first);
                let oracle_second = oracle_snapshot(
                    WINDOW_TOTALS_SQL,
                    std::slice::from_ref(&customer_windows_catalog),
                    &first_source,
                )
                .await
                .unwrap();
                let second_source = source_from_oracle_rows(&window_totals_catalog, &oracle_second);
                let oracle_third = oracle_snapshot(
                    POSITIVE_WINDOWS_SQL,
                    std::slice::from_ref(&window_totals_catalog),
                    &second_source,
                )
                .await
                .unwrap();

                for (stage, (runtime, view_id, schema, expected)) in [
                    (
                        &runtimes[0],
                        "customer_window_totals",
                        &customer_windows,
                        &oracle_first,
                    ),
                    (
                        &runtimes[1],
                        "window_totals",
                        &window_totals,
                        &oracle_second,
                    ),
                    (
                        &runtimes[2],
                        "positive_windows",
                        &positive_windows,
                        &oracle_third,
                    ),
                ]
                .iter()
                .enumerate()
                {
                    let runtime_identity = match stage {
                        0 => standing_identity("customer_window_totals", window_sql),
                        1 => standing_identity("window_totals", WINDOW_TOTALS_SQL),
                        _ => standing_identity("positive_windows", POSITIVE_WINDOWS_SQL),
                    };
                    let actual = runtime_snapshot(
                        runtime.as_ref(),
                        &runtime_identity,
                        view_id,
                        schema,
                        epochs[stage],
                    )
                    .unwrap();
                    assert_eq!(
                        bag_digest(&actual).unwrap(),
                        bag_digest(expected).unwrap(),
                        "phase {phase_index} ({phase_name}), stage {view_id}; SQL={:?}",
                        match stage {
                            0 => window_sql,
                            1 => WINDOW_TOTALS_SQL,
                            _ => POSITIVE_WINDOWS_SQL,
                        }
                    );
                    println!("DAG_PHASE {phase_index} {phase_name} {stage} {view_id} verified");
                }
            }
        }

        fn set_schema_identity(schema: &mut RelationSchema, name: &str) {
            schema.relation_id = name.to_string();
            schema.relation_name = name.to_string();
            schema.relation_version = "v1".to_string();
            schema.schema_fingerprint = stable_bytes_hash(format!("{name}-v1").as_bytes());
        }

        fn relation_schema(
            name: &str,
            columns: Vec<(&str, SqlDataType)>,
            primary_key: Vec<&str>,
        ) -> RelationSchema {
            RelationSchema {
                relation_id: name.to_string(),
                relation_name: name.to_string(),
                relation_version: "v1".to_string(),
                schema_fingerprint: stable_bytes_hash(format!("{name}-v1").as_bytes()),
                columns: columns
                    .into_iter()
                    .map(|(name, data_type)| ColumnSchema {
                        name: name.to_string(),
                        data_type,
                        nullable: false,
                    })
                    .collect(),
                primary_key: primary_key.into_iter().map(str::to_string).collect(),
            }
        }

        fn insert_order(id: &str, customer: &str, amount: i64, event_time: &str) -> Change {
            Change {
                relation: "orders".to_string(),
                op: "insert".to_string(),
                before: None,
                after: Some(Map::from_iter([
                    ("order_id".to_string(), Value::String(id.to_string())),
                    (
                        "customer_id".to_string(),
                        Value::String(customer.to_string()),
                    ),
                    ("product_id".to_string(), Value::String("p1".to_string())),
                    ("amount".to_string(), Value::Number(amount.into())),
                    (
                        "event_time".to_string(),
                        Value::String(event_time.to_string()),
                    ),
                ])),
            }
        }

        fn update_order(
            id: &str,
            customer: &str,
            before_amount: i64,
            before_time: &str,
            after_amount: i64,
            after_time: &str,
        ) -> Change {
            let before = insert_order(id, customer, before_amount, before_time)
                .after
                .unwrap();
            let after = insert_order(id, customer, after_amount, after_time)
                .after
                .unwrap();
            Change {
                relation: "orders".to_string(),
                op: "update".to_string(),
                before: Some(before),
                after: Some(after),
            }
        }

        fn source_from_oracle_rows(
            catalog: &VelorixRelationCatalogV1,
            rows: &[WeightedCanonicalRowV1],
        ) -> SourceState {
            let rows = rows
                .iter()
                .map(|row| {
                    let value: Map<String, Value> = serde_json::from_str(&row.row).unwrap();
                    (canonical_json(&Value::Object(value.clone())), value)
                })
                .collect();
            BTreeMap::from([(catalog.relation_schema.relation_id.clone(), rows)])
        }

        fn published_delta_input(
            catalog: &VelorixRelationCatalogV1,
            binding: &velorix_core::view_contract::PublishedRelationBindingV1,
            rows: Vec<(Map<String, Value>, i64)>,
            offset: &mut u64,
        ) -> Result<RelationInputBatch, DynError> {
            let mut batch = catalog_batch(catalog, &rows, true)?;
            let mut fields = batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect::<Vec<_>>();
            *fields
                .last_mut()
                .ok_or("published delta batch has no weight field")? =
                Field::new(PUBLISHED_DELTA_WEIGHT_FIELD_V1, DataType::Int64, false);
            batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec())?;
            let count = batch.num_rows() as u64;
            let start = *offset;
            *offset += count;
            Ok(RelationInputBatch {
                encoding: RelationInputEncodingV1::PublishedRelationDeltaV1 {
                    delta_codec_identity: PUBLISHED_RELATION_DELTA_CODEC_V1.to_string(),
                    output_schema_hash: binding.output_schema_hash.clone(),
                    weight_field_name: PUBLISHED_DELTA_WEIGHT_FIELD_V1.to_string(),
                    weight_field_index: batch.num_columns() - 1,
                },
                relation_id: catalog.relation_schema.relation_id.clone(),
                relation_version: catalog.relation_schema.relation_version.clone(),
                stream_id: binding.output_stream_id.clone(),
                partition_id: 0,
                schema_fingerprint: catalog.schema_fingerprint.to_string(),
                start_offset_inclusive: start,
                end_offset_exclusive: *offset,
                event_time_watermark: None,
                batches: vec![batch],
            })
        }

        fn generate_cases() -> Vec<Case> {
            let mut cases = Vec::new();
            for (event_arg, event_label) in [
                ("event_time", "bare"),
                ("DESCRIPTOR(event_time)", "descriptor"),
            ] {
                for (projection, projection_label) in [
                    ("customer_id, window_start", "key_first"),
                    ("window_start, customer_id", "window_first"),
                ] {
                    for (grouping, grouping_label) in [
                        ("customer_id, window_start", "group_key_first"),
                        ("window_start, customer_id", "window_first"),
                    ] {
                        cases.push(Case {
                            family: "fixed_window",
                            plan: CasePlan::Single,
                            label: format!("{event_label}_{projection_label}_{grouping_label}"),
                            sql: vec![format!(
                                "SELECT {projection}, SUM(amount) AS total FROM TUMBLE(orders, {event_arg}, INTERVAL '2' MINUTE) GROUP BY {grouping}"
                            )],
                            expected: Expected::Supported,
                        });
                    }
                }
            }

            for (partition, partition_label) in [
                ("PARTITION BY customer_id", "partitioned"),
                ("PARTITION BY product_id", "product_partitioned"),
            ] {
                for (direction, direction_label) in [("DESC", "descending"), ("ASC", "ascending")] {
                    for (predicate, predicate_label) in [
                        ("TRUE", "all_rows"),
                        ("amount >= 50", "amount_at_least_50"),
                        ("product_id = 'p1'", "product_p1"),
                    ] {
                        cases.push(Case {
                            family: "ranking",
                            plan: CasePlan::Single,
                            label: format!("{partition_label}_{direction_label}_{predicate_label}"),
                            sql: vec![format!(
                                "SELECT customer_id, order_id, ROW_NUMBER() OVER ({partition} ORDER BY amount {direction}, order_id ASC) AS rank FROM orders WHERE {predicate}"
                            )],
                            expected: Expected::Supported,
                        });
                    }
                }
            }

            for (expression, expression_label, flat_total) in [
                ("amount", "plain_sum", "SUM(o.amount)"),
                ("amount + 10", "offset_sum", "SUM(o.amount) + 10 * COUNT(*)"),
                ("amount * 2", "scaled_sum", "2 * SUM(o.amount)"),
            ] {
                for (orders_from, key, value, grouping, order_alias) in [
                    (
                        "FROM orders",
                        "customer_id",
                        "amount",
                        "customer_id",
                        "unqualified",
                    ),
                    (
                        "FROM orders AS o",
                        "o.customer_id",
                        "o.amount",
                        "o.customer_id",
                        "qualified",
                    ),
                ] {
                    for (customer_alias, totals_alias, alias_label) in [
                        ("c", "t", "short_aliases"),
                        ("customer", "totals", "long_aliases"),
                    ] {
                        let region = format!("{customer_alias}.region");
                        let customer_key = format!("{customer_alias}.customer_id");
                        let totals_key = format!("{totals_alias}.customer_id");
                        let total = format!("{totals_alias}.total");
                        let aggregate_expression = expression.replace("amount", value);
                        cases.push(Case {
                            family: "chained_view",
                            plan: CasePlan::TwoStage { flat_total },
                            label: format!("{expression_label}_{order_alias}_{alias_label}"),
                            sql: vec![
                                format!("CREATE MATERIALIZED VIEW customer_totals AS SELECT {key} AS customer_id, SUM({aggregate_expression}) AS total {orders_from} GROUP BY {grouping}"),
                                format!("CREATE MATERIALIZED VIEW region_totals AS SELECT {region} AS region, SUM({total}) AS total FROM customers AS {customer_alias} JOIN customer_totals AS {totals_alias} ON {customer_key} = {totals_key} GROUP BY {region}"),
                            ],
                            expected: Expected::Supported,
                        });
                    }
                }
            }

            cases.push(Case {
                family: "fixed_window",
                plan: CasePlan::Single,
                label: "zero_window_interval".to_string(),
                sql: vec!["SELECT customer_id, window_start, SUM(amount) AS total FROM TUMBLE(orders, DESCRIPTOR(event_time), INTERVAL '0' MINUTE) GROUP BY customer_id, window_start".to_string()],
                expected: Expected::Rejected,
            });
            cases.push(Case {
                family: "ranking",
                plan: CasePlan::Single,
                label: "named_window_frame".to_string(),
                sql: vec!["SELECT customer_id, order_id, ROW_NUMBER() OVER ranked AS rank FROM orders WINDOW ranked AS (PARTITION BY customer_id ORDER BY amount DESC, order_id ASC)".to_string()],
                expected: Expected::Supported,
            });
            cases.push(Case {
                family: "chained_view",
                label: "three_stage_runner_limit".to_string(),
                sql: vec![
                    "CREATE MATERIALIZED VIEW customer_totals AS SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id".to_string(),
                    "CREATE MATERIALIZED VIEW region_totals AS SELECT c.region, SUM(t.total) AS total FROM customers c JOIN customer_totals t ON c.customer_id = t.customer_id GROUP BY c.region".to_string(),
                    "CREATE MATERIALIZED VIEW region_count AS SELECT region, COUNT(*) AS count FROM region_totals GROUP BY region".to_string(),
                ],
                expected: Expected::Supported,
                plan: CasePlan::Explicit(DagSpec {
                    final_stage: "region_count".into(),
                    stages: vec![
                        DagStage {
                            name: "customer_totals".into(),
                            sql: "SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id".into(),
                            oracle_sql: "SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id".into(),
                            inputs: vec!["orders".into()],
                            output: relation_schema("customer_totals", vec![("customer_id", SqlDataType::Utf8), ("total", SqlDataType::Int64)], vec!["customer_id"]),
                            late_policy: None,
                        },
                        DagStage {
                            name: "region_totals".into(),
                            sql: "SELECT c.region, SUM(t.total) AS total FROM customers c JOIN customer_totals t ON c.customer_id = t.customer_id GROUP BY c.region".into(),
                            oracle_sql: "SELECT c.region, SUM(t.total) AS total FROM customers c JOIN customer_totals t ON c.customer_id = t.customer_id GROUP BY c.region".into(),
                            inputs: vec!["customers".into(), "customer_totals".into()],
                            output: relation_schema("region_totals", vec![("region", SqlDataType::Utf8), ("total", SqlDataType::Int64)], vec!["region"]),
                            late_policy: None,
                        },
                        DagStage {
                            name: "region_count".into(),
                            sql: "SELECT region, COUNT(*) AS count FROM region_totals GROUP BY region".into(),
                            oracle_sql: "SELECT region, COUNT(*) AS count FROM region_totals GROUP BY region".into(),
                            inputs: vec!["region_totals".into()],
                            output: relation_schema("region_count", vec![("region", SqlDataType::Utf8), ("count", SqlDataType::Int64)], vec!["region"]),
                            late_policy: None,
                        },
                    ],
                }),
            });
            cases
        }

        async fn oracle_final_rows(
            case: &Case,
            catalogs: &[VelorixRelationCatalogV1],
            source: &SourceState,
            corpus: &Corpus,
        ) -> Result<Vec<Map<String, Value>>, DynError> {
            let rows = match case.family {
                "fixed_window" => {
                    if case.label.contains("_window_first_") {
                        let inputs = corpus_input_catalogs(case.family, catalogs)?;
                        oracle_snapshot(
                            "SELECT date_bin(INTERVAL '2' MINUTE, event_time, TIMESTAMP '1970-01-01 00:00:00') AS window_start, customer_id, SUM(amount) AS total FROM orders GROUP BY window_start, customer_id",
                            &inputs,
                            source,
                        )
                        .await?
                    } else {
                        return Ok(corpus
                            .workloads
                            .iter()
                            .find(|workload| workload.id == "fixed_window")
                            .ok_or("corpus has no fixed_window final fixture")?
                            .expected_final
                            .clone());
                    }
                }
                "ranking" => {
                    let inputs = corpus_input_catalogs(case.family, catalogs)?;
                    oracle_snapshot(&case.sql[0], &inputs, source).await?
                }
                "chained_view" => {
                    if let CasePlan::Explicit(dag) = &case.plan {
                        let context = SessionContext::new();
                        for catalog in catalogs {
                            let rows = source[&catalog.relation_schema.relation_id]
                                .values()
                                .cloned()
                                .map(|row| (row, 1))
                                .collect::<Vec<_>>();
                            let batch = catalog_batch(catalog, &rows, false)?;
                            context.register_table(
                                &catalog.datafusion_registration.name,
                                Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?),
                            )?;
                        }
                        let mut final_rows = None;
                        for stage in &dag.stages {
                            let frame = context.sql(&stage.oracle_sql).await?;
                            let schema = Arc::new(frame.schema().as_arrow().clone());
                            let batches = frame.collect().await?;
                            if stage.name == dag.final_stage {
                                let mut rows = Vec::new();
                                for batch in &batches {
                                    rows.extend(canonical_record_batch(batch)?);
                                }
                                final_rows = Some(rows);
                            }
                            context.register_table(
                                &stage.name,
                                Arc::new(MemTable::try_new(schema, vec![batches])?),
                            )?;
                        }
                        return final_rows
                            .ok_or("missing DAG final oracle stage")?
                            .into_iter()
                            .map(|row| serde_json::from_str(&row).map_err(Into::into))
                            .collect();
                    }
                    let CasePlan::TwoStage { flat_total } = &case.plan else {
                        return Err("chained view requires a DAG".into());
                    };
                    let statements = case
                        .sql
                        .iter()
                        .map(|statement| {
                            let (head, query) = statement.split_once(" AS ")?;
                            let name = head.strip_prefix("CREATE MATERIALIZED VIEW ")?;
                            Some((name.to_string(), query.to_string()))
                        })
                        .collect::<Option<Vec<_>>>()
                        .ok_or("invalid generated materialized-view statement")?;
                    if statements.len() != 2 {
                        return Err("expected exactly two generated views".into());
                    }
                    let original = oracle_chained_snapshot(&statements, catalogs, source).await?;
                    // Cross-check the original staged SQL against a direct base-table
                    // join. No materialized output or intermediate oracle table is reused.
                    let flat_sql = format!(
                        "SELECT c.region AS region, {flat_total} AS total \
                         FROM customers c JOIN orders o ON c.customer_id = o.customer_id \
                         GROUP BY c.region"
                    );
                    let flat = oracle_snapshot(&flat_sql, catalogs, source).await?;
                    if bag_digest(&original)? != bag_digest(&flat)? {
                        return Err(format!("staged SQL disagrees with {flat_sql}").into());
                    }
                    original
                }
                family => return Err(format!("unknown generated family {family}").into()),
            };
            rows.into_iter()
                .map(|row| serde_json::from_str(&row.row).map_err(Into::into))
                .collect()
        }
    }
}
