type ExplainViewSettings = BTreeMap<
    usize,
    (
        datafusion::common::config::SqlParserOptions,
        Option<datafusion::common::config::ConfigTimeZone>,
    ),
>;

// The caller has already checked table generations and prepared the leaf providers.
// Bind views in a private catalog; publish only names used by the original query.
async fn explain_view_providers_56(
    history: &[EarlierStatement],
    inner: &str,
    tables: ExplainProviders56,
    settings: &ExplainViewSettings,
) -> Result<ExplainProviders56, String> {
    use datafusion::logical_expr::{DdlStatement, LogicalPlan};
    use datafusion::sql::parser::Statement as DfStatement;

    let Statement::Query(query) = parse_one(inner).map_err(|e| e.reason)? else {
        return Err("expected a single read-only EXPLAIN input".into());
    };
    if !readonly_statement(inner) {
        return Err("unsafe EXPLAIN input".into());
    }
    let roots = slt_source_dependencies::source_dependencies(&query)?;
    let mut views = active_view_definitions(history);
    let mut pending = roots.clone();
    let mut leaves = BTreeMap::new();
    let mut ordered = BTreeMap::new();
    while let Some(source) = pending.pop() {
        let name = source.to_ascii_lowercase();
        let Some(active) = views.get(&name) else {
            leaves.insert(name, None);
            continue;
        };
        if ordered
            .insert(active.statement_index, name.clone())
            .is_some()
        {
            continue;
        }
        if !view_setup_supported(&active.definition) {
            return Err(format!("unsupported EXPLAIN view: {name}"));
        }
        for dep in slt_source_dependencies::source_dependencies(&active.definition.query)? {
            // Each edge must point backwards, ruling out cycles and rebinding
            // an older view to a newer replacement of its dependency.
            if views
                .get(&dep.to_ascii_lowercase())
                .is_some_and(|other| other.statement_index >= active.statement_index)
            {
                return Err(format!("unverified EXPLAIN view binding: {name} -> {dep}"));
            }
            pending.push(dep);
        }
    }

    for (source, provider) in tables {
        let name = source.to_ascii_lowercase();
        let Some(slot) = leaves.get_mut(&name) else {
            continue;
        };
        if slot.replace(provider).is_some() {
            return Err(format!("duplicate EXPLAIN input: {name}"));
        }
    }
    let context = SessionContext::new();
    for (name, provider) in leaves {
        let provider = provider.ok_or_else(|| format!("missing verified EXPLAIN input: {name}"))?;
        context
            .register_table(name.as_str(), provider)
            .map_err(|e| format!("EXPLAIN input {name}: {e}"))?;
    }

    for (index, name) in ordered {
        // Bind each view with settings from its DDL, not the final query.
        let (parser, zone) = settings
            .get(&index)
            .ok_or("missing CREATE VIEW session state")?;
        {
            let state = context.state_ref();
            let mut state = state.write();
            let config = state.config_mut().options_mut();
            config.sql_parser = parser.clone();
            config.execution.time_zone = zone.clone();
        }
        // Pass the validated AST, never a SQL history string. DF's CREATE VIEW
        // path preserves aliases, coercions and the unoptimized view plan.
        let active = views.remove(&name).expect("selected active view");
        let statement = DfStatement::Statement(Box::new(Statement::CreateView(active.definition)));
        let plan = context
            .state()
            .statement_to_plan(statement)
            .await
            .map_err(|e| format!("planning EXPLAIN view {name}: {e}"))?;
        if !matches!(&plan, LogicalPlan::Ddl(DdlStatement::CreateView(v)) if v.name.table() == name)
        {
            return Err(format!("unexpected plan for EXPLAIN view: {name}"));
        }
        context
            .execute_logical_plan(plan)
            .await
            .map_err(|e| format!("registering EXPLAIN view {name}: {e}"))?;
    }

    let mut providers = Vec::with_capacity(roots.len());
    for name in roots {
        let name = name.to_ascii_lowercase();
        let provider = context
            .table_provider(name.as_str())
            .await
            .map_err(|e| format!("resolving EXPLAIN source {name}: {e}"))?;
        providers.push((name, provider));
    }
    Ok(providers)
}

#[tokio::test]
async fn explain_views_preserve_providers_and_bind_only_reachable_definitions() {
    use arrow::array::UInt16Array;
    use datafusion::{catalog::TableProvider, datasource::MemTable, logical_expr::TableType};

    let batch = RecordBatch::try_from_iter([
        (
            "EventDate",
            Arc::new(UInt16Array::from(vec![1])) as ArrayRef,
        ),
        ("id", Arc::new(Int32Array::from(vec![7])) as ArrayRef),
    ])
    .unwrap();
    let raw: Arc<dyn TableProvider> =
        Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap());
    let history = generation_history(&[
        r#"CREATE VIEW hits AS SELECT * EXCEPT ("EventDate"),
           CAST(CAST("EventDate" AS INTEGER) AS DATE) AS "EventDate" FROM hits_raw"#,
        r#"CREATE VIEW projected (d) AS SELECT "EventDate" FROM hits"#,
        "CREATE VIEW unused AS SELECT * FROM unverified",
        "CREATE VIEW shadowed AS SELECT random()",
    ]);
    let inner = "WITH shadowed AS (SELECT d FROM projected)
                 SELECT d, id FROM shadowed CROSS JOIN hits_raw";
    let providers = explain_view_providers_56(
        &history,
        inner,
        vec![("hits_raw".into(), Arc::clone(&raw))],
        &BTreeMap::from([(0, Default::default()), (1, Default::default())]),
    )
    .await
    .unwrap();
    assert_eq!(providers.len(), 2);
    let context = SessionContext::new();
    for (name, provider) in providers {
        match name.as_str() {
            "hits_raw" => assert!(Arc::ptr_eq(&provider, &raw)),
            "projected" => {
                assert_eq!(provider.table_type(), TableType::View);
                assert_eq!(provider.schema().field(0).name(), "d");
                assert_eq!(provider.schema().field(0).data_type(), &DataType::Date32);
            }
            _ => panic!("unexpected published source: {name}"),
        }
        context.register_table(name.as_str(), provider).unwrap();
    }
    let plan = context.sql(&format!("EXPLAIN {inner}")).await.unwrap();
    assert!(!plan.collect().await.unwrap().is_empty());
}

#[tokio::test]
async fn explain_view_over_values_needs_no_synthetic_table() {
    // cast.slt:190. Exercise the same untouched EXPLAIN and full TT comparison.
    let history = generation_history(&[
        "CREATE VIEW numeric_udf_ordering AS SELECT column1 AS x
         FROM (VALUES (2.5::DOUBLE), (-1.5::DOUBLE), (NULL::DOUBLE)) ORDER BY x LIMIT 3",
        "SET datafusion.explain.physical_plan_only = true",
    ]);
    let sql = "EXPLAIN SELECT CAST(trunc(x) AS REAL) AS truncated
               FROM numeric_udf_ordering ORDER BY truncated;";
    let expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: vec![
            "physical_plan".into(),
            "01)ProjectionExec: expr=[CAST(trunc(column1@0) AS Float32) as truncated]".into(),
            "02)--SortExec: TopK(fetch=3), expr=[column1@0 ASC NULLS LAST], preserve_partitioning=[false]".into(),
            "03)----DataSourceExec: partitions=1, partition_sizes=[1]".into(),
        ],
    };
    let (outcome, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
    assert_eq!(outcome, "exact_text", "{detail}");
    assert_eq!(detail["input_kind"], "fixture_view");
}

#[tokio::test]
async fn explain_views_reject_unverified_bindings_and_unsafe_definitions() {
    for ddl in [
        "CREATE VIEW v AS SELECT * FROM missing",
        "CREATE VIEW v AS SELECT * FROM other_schema.t",
        "CREATE VIEW v AS SELECT * FROM read_csv('not-a-fixture')",
        "CREATE VIEW v AS SELECT random()",
        "CREATE VIEW v AS SELECT (SELECT unknown_function())",
        "CREATE VIEW v AS SELECT * FROM v",
        "CREATE VIEW v AS SELECT 1; DROP TABLE t",
        "CREATE MATERIALIZED VIEW v AS SELECT 1",
    ] {
        let result = explain_view_providers_56(
            &generation_history(&[ddl]),
            "SELECT * FROM v",
            vec![],
            &BTreeMap::from([(0, Default::default())]),
        )
        .await;
        assert!(result.is_err(), "{ddl}");
    }
    let replaced = generation_history(&[
        "CREATE VIEW base_v AS SELECT 1 AS n",
        "CREATE VIEW v AS SELECT n FROM base_v",
        "CREATE OR REPLACE VIEW base_v AS SELECT 2 AS n",
    ]);
    assert!(
        explain_view_providers_56(&replaced, "SELECT * FROM v", vec![], &BTreeMap::new())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn explain_views_bind_identifiers_at_each_create_not_at_final_reset() {
    let history = generation_history(&[
        "SET datafusion.sql_parser.enable_ident_normalization = false",
        "CREATE VIEW first_v AS SELECT 1 AS Amount",
        "RESET datafusion.sql_parser.enable_ident_normalization",
        r#"CREATE VIEW next_v AS SELECT "Amount" AS Restored FROM first_v"#,
    ]);
    let inner = "SELECT * FROM first_v CROSS JOIN next_v";
    let mut session = ExplainSession56::default();
    let (setup, oracle, _, scoped) =
        relation_scope_with_explain(&history, inner, Some(&mut session))
            .await
            .unwrap();
    let (_, providers) = prepare_explain_providers_56(
        &history,
        setup,
        &oracle,
        inner,
        scoped,
        &session.views,
        &session.write_sizes,
    )
    .await
    .unwrap();
    let context = SessionContext::new();
    for (name, provider) in providers {
        context.register_table(name.as_str(), provider).unwrap();
    }
    let first = context.table_provider("first_v").await.unwrap();
    assert_eq!(first.schema().field(0).name(), "Amount");
    let next = context.table_provider("next_v").await.unwrap();
    assert_eq!(next.schema().field(0).name(), "restored");
    assert!(context.sql("SELECT amount FROM first_v").await.is_err());
    assert!(context.sql(r#"SELECT "Amount" FROM first_v"#).await.is_ok());
    assert!(context.sql("SELECT restored FROM next_v").await.is_ok());
}
