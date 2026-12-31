// Independent serving-path diagnostic. A matching plan is NOT an admitted
// materialized view and must never increase the native execution counters.
type PlanCheck = (&'static str, serde_json::Value);

#[derive(Default)]
struct ExplainSession56 {
    views: ExplainViewSettings,
    write_sizes: Vec<usize>,
    default_parser: bool,
    options: velorix_runtime::runtime_contract::ExplainOptions,
    policy: velorix_core::query::QueryPolicy,
}

impl ExplainSession56 {
    fn capture(&mut self, context: &SessionContext) -> Result<(), String> {
        // Only transfer typed, bounded settings. Don't share catalogs, runtime
        // handles or storage configuration with the session used for replay.
        let state = context.state();
        let config = state.config_options();
        let partitions = state.config().target_partitions();
        let batch_size = state.config().batch_size();
        if !(1..=1024).contains(&partitions) || !(1..=1_048_576).contains(&batch_size) {
            return Err("EXPLAIN execution settings exceed local fixture limits".into());
        }
        self.policy.target_partitions = std::num::NonZeroUsize::new(partitions);
        self.policy.batch_size = std::num::NonZeroUsize::new(batch_size);
        self.default_parser = config.sql_parser.dialect == datafusion::common::config::Dialect::Generic
            && config.sql_parser.recursion_limit.get()
                == datafusion::common::config::SqlParserOptions::default().recursion_limit.get();
        // Snapshot the effective sections after replay, including independent RESETs.
        self.options.optimizer = Some(Box::new(config.optimizer.clone()));
        self.options.explain = Some(config.explain.clone());
        self.options.parquet_pushdown_filters = Some(config.execution.parquet.pushdown_filters);
        self.options.collect_statistics = Some(config.execution.collect_statistics);
        self.options.enable_recursive_ctes = Some(config.execution.enable_recursive_ctes);
        self.options
            .use_row_number_estimates_to_optimize_partitioning = Some(
            config
                .execution
                .use_row_number_estimates_to_optimize_partitioning,
        );
        self.options.enable_subquery_sort_elimination =
            Some(config.sql_parser.enable_subquery_sort_elimination);
        self.options.time_zone = Some(config.execution.time_zone.clone());
        Ok(())
    }
}

type ExplainProviders56 = Vec<(String, Arc<dyn datafusion::catalog::TableProvider>)>;

include!("slt_explain_batches.inc.rs");
include!("slt_explain_dictionary.inc.rs");
include!("slt_explain_parse_error.inc.rs");

// Keep the original DataFusion memory provider: rebuilding arrays from SLT
// cells loses allocation capacities, including those of validity buffers.
// Only substitute it after checking the independently adapted table in order.
async fn verify_explain_values_provider_56(
    table: &SltTable,
    provider: &Arc<dyn datafusion::catalog::TableProvider>,
) -> Result<(), String> {
    let schema = provider.schema();
    let expected = slt_source_schema(table);
    if schema.fields().len() != expected.fields().len()
        || schema
            .fields()
            .iter()
            .zip(expected.fields().iter())
            .any(|(field, column)| {
                !field.name().eq_ignore_ascii_case(column.name())
                    || field.data_type() != column.data_type()
                    || (!column.is_nullable() && field.is_nullable())
            })
    {
        return Err(format!("EXPLAIN VALUES schema mismatch for {}", table.name));
    }
    let batches = SessionContext::new()
        .read_table(provider.clone())
        .map_err(|e| e.to_string())?
        .collect()
        .await
        .map_err(|e| e.to_string())?;
    // Compare VALUES as the adapter prepares them, not as query results:
    // DATE/TIME/TIMESTAMP retain epoch units, and floats retain their bits.
    // Keep the verified DF provider itself (including its physical buffers).
    if decode_slt_rows(&batches, RowPurpose::Constant)? != table.rows {
        return Err(format!("EXPLAIN VALUES row mismatch for {}", table.name));
    }
    Ok(())
}

// A literal false filter on a simple scan produces no batches in DF56.
// Row count alone cannot distinguish this from a written zero-length batch.
fn explain_false_scan_56(query: &datafusion::sql::sqlparser::ast::Query) -> bool {
    use datafusion::sql::sqlparser::ast::TableFactor;
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    let ([SelectItem::Wildcard(options)], [from]) =
        (select.projection.as_slice(), select.from.as_slice())
    else {
        return false;
    };
    query.with.is_none()
        && query.limit_clause.is_none()
        && query.fetch.is_none()
        && query.order_by.is_none()
        && query.pipe_operators.is_empty()
        && options.to_string().is_empty()
        && from.joins.is_empty()
        && matches!(&from.relation, TableFactor::Table { name, args: None, .. }
            if simple_relation_name(name).is_some())
        && matches!(&select.group_by, GroupByExpr::Expressions(keys, _) if keys.is_empty())
        && matches!(&select.selection, Some(Expr::Value(v)) if matches!(v.value, SqlValue::Boolean(false)))
}

// Choose the scan from the declarations, never from expected strings. A
// scratch COPY cannot be opened as a file: the existing adapter reconstructs
// its data in memory. Views retain their SQL boundaries in the target plan.
async fn prepare_explain_providers_56(
    history: &[EarlierStatement],
    setup: Vec<String>,
    oracle: &[String],
    inner: &str,
    scoped: String,
    settings: &ExplainViewSettings,
    write_sizes: &[usize],
) -> Result<(&'static str, ExplainProviders56), String> {
    use datafusion::sql::parser::{DFParser, Statement as Df};
    use datafusion::sql::sqlparser::ast::TableObject;
    let uses_views = scoped != inner;
    if let Some((kind, tables)) = keyed_providers_at_writes(&setup, write_sizes, oracle).await? {
        return if uses_views {
            let views = explain_view_providers_56(history, inner, tables, settings).await?;
            Ok(("fixture_view", views))
        } else {
            Ok((kind, tables))
        };
    }
    if let Some(tables) = explain_series_56::providers(&setup, write_sizes)? {
        if uses_views {
            return Err("EXPLAIN series does not support view sources".into());
        }
        return Ok(("series_fixture", tables));
    }
    let mut pinned = Vec::new();
    let mut scratch = Vec::new();
    // Track the live scoped generation, not the whole history. An initial
    // INSERT SELECT folded into CTAS is a producer too, even with zero rows.
    let mut plain_tables = BTreeMap::new();
    let mut false_scans = BTreeSet::new();
    let mut values_layout = BTreeMap::new();
    // Match the catalog's statement and byte limits. Nonliteral, inferred
    // and subsequently modified tables stay on their existing adapter paths.
    let bounded_catalog =
        setup.len() <= 32 && setup.iter().map(String::len).sum::<usize>() <= 64 * 1024;
    let mut typed_values = Vec::new();
    for (index, sql) in setup.iter().enumerate() {
        let mut statements = DFParser::parse_sql(sql).map_err(|e| e.to_string())?;
        if statements.len() != 1 {
            return Err("expected one EXPLAIN setup statement".into());
        }
        match statements.pop_front() {
            Some(Df::Statement(stmt)) => match stmt.as_ref() {
                Statement::CreateTable(create)
                    if create.query.is_none() && ordinary_create_shape_supported(create) =>
                {
                    let name = simple_relation_name(&create.name)
                        .ok_or("unsupported EXPLAIN declaration name")?;
                    plain_tables.insert(name, ExplainWrites56::new(index));
                }
                Statement::CreateTable(create)
                    if !create.columns.is_empty()
                        && create.query.as_deref().is_some_and(bare_values_query) =>
                {
                    if let Some(name) = simple_relation_name(&create.name) {
                        values_layout.insert(name.clone(), write_sizes[index]);
                        if bounded_catalog
                            && !contains_remote_location(sql)
                            && matches!(explain_catalog_56::declaration(create), Ok(None))
                        {
                            typed_values.push((name, Df::Statement(stmt), write_sizes[index]));
                        }
                    }
                }
                // A folded INSERT SELECT is not an original CTAS.
                Statement::CreateTable(create)
                    if create.query.as_deref().is_some_and(explain_false_scan_56)
                        && oracle.contains(sql) =>
                {
                    if let Some(name) = simple_relation_name(&create.name) {
                        false_scans.insert(name);
                    }
                }
                Statement::Insert(insert) => {
                    let target = match &insert.table {
                        TableObject::TableName(name) => simple_relation_name(name),
                        _ => None,
                    }
                    .ok_or("unsupported EXPLAIN insert target")?;
                    false_scans.remove(&target);
                    values_layout.remove(&target.to_ascii_lowercase());
                    if let Some(writes) = plain_tables.get_mut(&target) {
                        if !modeled_insert_source(stmt.as_ref()).is_some_and(bare_values_query) {
                            return Err("expected plain EXPLAIN INSERT INTO ... VALUES".into());
                        }
                        writes.inserts.push(index);
                    }
                }
                _ => {}
            },
            Some(Df::CreateExternalTable(create)) => {
                if matches!(create.locations.as_slice(), [path] if path.starts_with("test_files/scratch/"))
                {
                    scratch.push(sql.clone());
                } else {
                    pinned.push(sql.clone());
                }
            }
            _ => {}
        }
    }
    // Keep the actual scan and footer statistics even for mixed setups.
    // An unverified producer is not interchangeable with a decoded batch.
    let external = !pinned.is_empty() || !scratch.is_empty();
    let mut scans = if !pinned.is_empty() {
        explain_fixture_providers_56(&pinned).await?
    } else {
        Vec::new()
    };
    if !scratch.is_empty() {
        scans.extend(explain_scratch_providers_56(history, &scratch).await?);
    }
    let mut used_values_provider = false;
    let tables = if external && scans.len() == setup.len() {
        scans
    } else if setup.is_empty() {
        Vec::new()
    } else {
        let mut blocks = setup
            .into_iter()
            .map(|sql| SlTBlock::Statement {
                header: "statement ok".to_string(),
                sql,
            })
            .collect::<Vec<_>>();
        blocks.push(SlTBlock::TypedQuery {
            header: "query TT nosort".to_string(),
            sql: scoped,
            expected: vec![],
            raw_expected: vec![],
        });
        let case = adapt_inventory_blocks(&blocks, history, oracle, &mut vec![])
            .await
            .map_err(|e| e.reason)?;
        // An INSERT invalidates the create-only snapshot. Keep sizes paired
        // with their original writes when filtering mixed, scoped histories.
        let (statements, sizes): (Vec<_>, Vec<_>) = typed_values
            .into_iter()
            .filter(|(name, _, _)| values_layout.contains_key(name))
            .map(|(_, statement, size)| (statement, size))
            .unzip();
        // The catalog also caps the combined literal stream at 1024 rows.
        // Larger validated inputs keep their existing batch representation;
        // once selected, a failed replay must never fall back to that path.
        let values_rows = case
            .tables
            .iter()
            .filter(|table| values_layout.contains_key(&table.name.to_ascii_lowercase()))
            .map(|table| table.rows.len())
            .sum::<usize>();
        let mut retained = if statements.is_empty() || values_rows > 1024 {
            ExplainProviders56::new()
        } else {
            explain_catalog_56::providers(statements, &sizes).await?
        };
        let mut providers = ExplainProviders56::new();
        for table in &case.tables {
            // The adapter validates the mixed setup, but replacing an ordered
            // file with its decoded batch would erase scan metadata.
            if table.external {
                let pos = scans
                    .iter()
                    .position(|(name, _)| name.eq_ignore_ascii_case(&table.name))
                    .ok_or("missing verified external source in mixed EXPLAIN setup")?;
                providers.push(scans.swap_remove(pos));
                continue;
            }
            if let Some(pos) = retained
                .iter()
                .position(|(name, _)| name.eq_ignore_ascii_case(&table.name))
            {
                let (name, provider) = retained.swap_remove(pos);
                verify_explain_values_provider_56(table, &provider).await?;
                providers.push((name, provider));
                used_values_provider = true;
                continue;
            }
            let batches = match plain_tables.remove(&table.name.to_ascii_lowercase()) {
                Some(writes) => writes.batches(&blocks, table, write_sizes)?,
                None if false_scans.contains(&table.name.to_ascii_lowercase()) => {
                    // The adapter has independently compared CTAS schema and
                    // rows with DF. Never discard an unexpected nonempty result.
                    if !table.rows.is_empty() {
                        return Err(format!("nonempty false-filter CTAS: {}", table.name));
                    }
                    Vec::new()
                }
                None => {
                    let batch = slt_oracle_source_batch(table);
                    let physical =
                        explain_dictionary_batch_56(&blocks, &table.name, &batch).await?;
                    let batch = physical.unwrap_or(batch);
                    match values_layout.get(&table.name.to_ascii_lowercase()) {
                        Some(&size) if batch.num_rows() > size => (0..batch.num_rows())
                            .step_by(size)
                            .map(|start| batch.slice(start, size.min(batch.num_rows() - start)))
                            .collect(),
                        _ => vec![batch],
                    }
                }
            };
            // Preserve the schema even when the producer emitted no batches.
            let schema = batches.first().map_or_else(
                || slt_oracle_source_batch(table).schema(),
                RecordBatch::schema,
            );
            let provider = datafusion::datasource::MemTable::try_new(schema, vec![batches])
                .map_err(|e| e.to_string())?;
            providers.push((table.name.clone(), Arc::new(provider)));
        }
        if !plain_tables.is_empty() {
            return Err("unresolved plain EXPLAIN declaration".into());
        }
        if !retained.is_empty() {
            return Err("unresolved typed VALUES declaration".into());
        }
        if !scans.is_empty() {
            return Err("unresolved external source in mixed EXPLAIN setup".into());
        }
        providers
    };
    if uses_views {
        let views = explain_view_providers_56(history, inner, tables, settings).await?;
        Ok(("fixture_view", views))
    } else if external || used_values_provider {
        Ok(("fixture_provider", tables))
    } else {
        Ok(("published_batches", tables))
    }
}

#[tokio::test]
async fn explain_literal_false_ctas_retains_df56_empty_scan_layout() {
    // subquery_projection.slt:310, with independent relation names.
    let steps = [
        "CREATE TABLE lhs (id INT NOT NULL) AS VALUES (1), (2), (4)",
        "CREATE TABLE rhs (id INT NOT NULL) AS VALUES (1), (2)",
        "CREATE TABLE filtered (id INT NOT NULL) AS SELECT * FROM rhs WHERE false",
    ];
    let sql = "EXPLAIN SELECT id, NULLIF(id, 1) IN (SELECT id FROM filtered) AS m FROM lhs";
    let ctx = SessionContext::new_with_config(
        datafusion::prelude::SessionConfig::new().with_target_partitions(4),
    );
    for step in steps {
        ctx.sql(step).await.unwrap().collect().await.unwrap();
    }
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let results = render_explain_56(&batches).unwrap();
    assert!(results.iter().any(|s| s.contains("partition_sizes=[0]")));
    let expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results,
    };
    let (status, detail) = check_explain_56(
        &generation_history(&steps),
        sql,
        &expected,
        None,
        None,
        None,
    )
    .await;
    assert_eq!(status, "exact_text", "{detail}");

    for sql in [
        "VALUES (1) LIMIT 0",
        "SELECT * FROM rhs WHERE false LIMIT 0",
        "SELECT * FROM rhs WHERE id = 99",
        "SELECT COUNT(*) FROM rhs WHERE false",
    ] {
        let Statement::Query(query) = parse_one(sql).unwrap() else {
            panic!("expected query");
        };
        assert!(!explain_false_scan_56(&query), "{sql}");
    }
}

#[tokio::test]
async fn explain_typed_values_preserves_datafusion_memory_statistics() {
    let ten = "CREATE TABLE t (a INT) AS VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10)";
    let wide = "CREATE TABLE t (id INT, pk INT, val INT) AS VALUES \
        (1,1,10),(2,1,20),(3,1,30),(4,1,40),(5,2,5),\
        (6,2,15),(7,2,25),(8,3,100),(9,3,50),(10,3,75)";
    let nullable = "CREATE TABLE t (a INT) AS VALUES (1), (NULL)";
    // group_by.slt:2477,2512. The timestamp is present in the table even
    // when projection pushdown removes it from the final scan.
    let sales = "CREATE TABLE sales_global (zip_code INT, country VARCHAR(3), sn INT, \
        ts TIMESTAMP, currency VARCHAR(3), amount FLOAT) AS VALUES \
        (0, 'GRC', 0, '2022-01-01 06:00:00'::timestamp, 'EUR', 30.0), \
        (1, 'FRA', 1, '2022-01-01 08:00:00'::timestamp, 'EUR', 50.0), \
        (1, 'TUR', 2, '2022-01-01 11:30:00'::timestamp, 'TRY', 75.0), \
        (1, 'FRA', 3, '2022-01-02 12:00:00'::timestamp, 'EUR', 200.0), \
        (1, 'TUR', 4, '2022-01-03 10:00:00'::timestamp, 'TRY', 100.0), \
        (0, 'GRC', 4, '2022-01-03 10:00:00'::timestamp, 'EUR', 80.0)";
    let stats = "SET datafusion.explain.show_statistics = true";
    let small = "SET datafusion.execution.batch_size = 3";
    let reset = "RESET datafusion.execution.batch_size";
    for (steps, sql, marker) in [
        (
            vec![sales, "SET datafusion.execution.target_partitions = 1"],
            "EXPLAIN SELECT country, (ARRAY_AGG(amount ORDER BY amount ASC)) AS amounts \
             FROM sales_global GROUP BY country",
            "projection=[country, amount]",
        ),
        (
            vec![small, sales, reset, stats],
            "EXPLAIN SELECT * FROM sales_global",
            "partition_sizes=[2]",
        ),
        (
            vec![ten],
            "EXPLAIN FORMAT TREE SELECT a FROM t WHERE a > 3 LIMIT 5",
            "bytes:",
        ),
        (vec![wide], "EXPLAIN FORMAT TREE SELECT * FROM t", "bytes:"),
        (
            vec![stats, nullable],
            "EXPLAIN SELECT CAST(a AS BIGINT) FROM t",
            "Null=Exact(1)",
        ),
        (
            vec![small, ten, reset, stats],
            "EXPLAIN SELECT * FROM t",
            "partition_sizes=[4]",
        ),
        (
            vec![
                "CREATE TABLE u (b INT) AS VALUES (1), (2)",
                small,
                ten,
                reset,
                stats,
            ],
            "EXPLAIN SELECT a FROM t UNION ALL SELECT b FROM u",
            "Bytes=Exact(",
        ),
    ] {
        // Use the same version's real DDL, not a byte formula tied to one
        // Arrow layout, target architecture or allocator.
        let oracle = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(4),
        );
        for step in &steps {
            oracle.sql(step).await.unwrap().collect().await.unwrap();
        }
        let batches = oracle.sql(sql).await.unwrap().collect().await.unwrap();
        let results = render_explain_56(&batches).unwrap();
        assert!(results.iter().any(|s| s.contains(marker)), "{results:?}");
        let expected = QueryExpect::Results {
            types: vec![SltType('T'), SltType('T')],
            sort_mode: None,
            result_mode: None,
            label: None,
            results,
        };
        let (status, detail) = check_explain_56(
            &generation_history(&steps),
            sql,
            &expected,
            None,
            None,
            None,
        )
        .await;
        assert_eq!(status, "exact_text", "{steps:?}: {detail}");
        assert_eq!(detail["input_kind"], "fixture_provider");
    }
}

#[tokio::test]
async fn explain_typed_values_rejects_one_nanosecond_drift() {
    let ctx = SessionContext::new();
    ctx.sql(
        "CREATE TABLE t (ts TIMESTAMP) AS VALUES \
             ('1969-12-31 23:59:59.999999999'::timestamp), (NULL), \
             ('1970-01-01 00:00:00.000000001'::timestamp)",
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    let provider = ctx.table_provider("t").await.unwrap();
    let mut table = SltTable {
        name: "t".into(),
        columns: vec!["ts".into()],
        types: vec![SltColumnType::TimestampNanosecond],
        nullable: vec![true],
        rows: vec![
            vec![SltValue::Integer(-1)],
            vec![SltValue::Null],
            vec![SltValue::Integer(1)],
        ],
        external: false,
    };
    verify_explain_values_provider_56(&table, &provider)
        .await
        .unwrap();
    table.rows[2][0] = SltValue::Integer(0);
    assert_eq!(
        verify_explain_values_provider_56(&table, &provider)
            .await
            .unwrap_err(),
        "EXPLAIN VALUES row mismatch for t"
    );
}

#[tokio::test]
async fn explain_typed_values_checks_schema_order_and_later_writes() {
    let ddl = "CREATE TABLE t (a INT) AS VALUES (1), (NULL), (1)";
    let oracle = SessionContext::new();
    oracle.sql(ddl).await.unwrap().collect().await.unwrap();
    let provider = oracle.table_provider("t").await.unwrap();
    let mut table = SltTable {
        name: "t".into(),
        columns: vec!["a".into()],
        types: vec![SltColumnType::Int32],
        nullable: vec![true],
        rows: vec![
            vec![SltValue::Integer(1)],
            vec![SltValue::Null],
            vec![SltValue::Integer(1)],
        ],
        external: false,
    };
    verify_explain_values_provider_56(&table, &provider)
        .await
        .unwrap();
    table.rows.swap(0, 1);
    assert!(
        verify_explain_values_provider_56(&table, &provider)
            .await
            .is_err()
    );
    table.rows.swap(0, 1);
    table.types[0] = SltColumnType::Integer;
    assert!(
        verify_explain_values_provider_56(&table, &provider)
            .await
            .is_err()
    );
    table.types[0] = SltColumnType::Int32;

    let history = generation_history(&[ddl, "INSERT INTO t VALUES (2)"]);
    let inner = "SELECT * FROM t";
    let mut session = ExplainSession56::default();
    let (setup, oracle, _, scoped) =
        relation_scope_with_explain(&history, inner, Some(&mut session))
            .await
            .unwrap();
    let (_, tables) = prepare_explain_providers_56(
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
    let batches = SessionContext::new()
        .read_table(tables[0].1.clone())
        .unwrap()
        .collect()
        .await
        .unwrap();
    table.rows.push(vec![SltValue::Integer(2)]);
    assert_eq!(read_slt_rows(&batches).unwrap(), table.rows);
}

struct ExplainReport {
    out: BufWriter<fs::File>,
    counts: BTreeMap<&'static str, usize>,
}

impl ExplainReport {
    fn create(path: &Path) -> Self {
        Self {
            out: BufWriter::new(fs::File::create_new(path).expect("new EXPLAIN evidence file")),
            counts: BTreeMap::new(),
        }
    }

    fn record(&mut self, (outcome, detail): PlanCheck, mut entry: serde_json::Value) {
        *self.counts.entry(outcome).or_default() += 1;
        entry["kind"] = json!("explain");
        entry["outcome"] = json!(outcome);
        entry["detail"] = detail;
        emit(&mut self.out, entry);
    }

    fn finish(mut self) -> bool {
        let total = self.counts.values().sum::<usize>();
        emit(
            &mut self.out,
            json!({
                "kind":"explain_summary", "profile":"datafusion_default_56.0.0",
                "scope":"isolated_serving_path_not_native_admission", "qualification":false,
                "counts":self.counts, "total":total
            }),
        );
        self.out.flush().unwrap();
        println!("EXPLAIN: {:?}", self.counts);
        assert_eq!(total, 2262, "incomplete default DF56 EXPLAIN inventory");
        ["exact_text", "matched_plan_error", "matched_parse_error"]
            .into_iter()
            .filter_map(|outcome| self.counts.get(outcome))
            .sum::<usize>() == total
    }
}

fn explain_prefix(sql: &str) -> bool {
    let sql = sql.trim_start();
    sql.get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("explain"))
        && !sql[7..].starts_with(|c: char| c.is_alphanumeric() || c == '_')
}

#[tokio::test]
async fn plan_text_replays_execution_settings_without_using_expected_rows() {
    let history = [
        "SET datafusion.execution.target_partitions = 2",
        "SET datafusion.execution.batch_size = 16",
        "SET datafusion.optimizer.repartition_joins = false",
        "SET datafusion.optimizer.preserve_file_partitions = 5",
    ]
    .map(|sql| EarlierStatement {
        sql: sql.into(),
        usable: true,
        expected: StatementExpect::Ok,
    });
    let mut session = ExplainSession56::default();
    relation_scope_with_explain(&history, "SELECT 1", Some(&mut session))
        .await
        .unwrap();
    assert_eq!(session.policy.target_partitions.unwrap().get(), 2);
    assert_eq!(session.policy.batch_size.unwrap().get(), 16);
    let optimizer = session.options.optimizer.as_ref().unwrap();
    assert!(!optimizer.repartition_joins);
    assert_eq!(optimizer.preserve_file_partitions, 5);
    let expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: vec![
            "logical_plan".into(),
            "01)Projection: Int64(1)".into(),
            "02)--EmptyRelation: rows=1".into(),
            "physical_plan".into(),
            "01)ProjectionExec: expr=[1 as Int64(1)]".into(),
            "02)--PlaceholderRowExec".into(),
        ],
    };
    let (status, detail) =
        check_explain_56(&history, "EXPLAIN SELECT 1", &expected, None, None, None).await;
    assert_eq!(status, "exact_text", "{detail}");
    assert_eq!(detail["input_kind"], "constant");
    assert_eq!(detail["partitions"], 2);
}

#[tokio::test]
async fn plan_text_replays_aggregate_repartition_and_reset() {
    use datafusion::datasource::MemTable;
    use velorix_runtime::runtime_contract::{acquire_query_permit, explain_table_providers};

    // Two input partitions force a real merge even for this tiny in-memory fixture.
    let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let batch = RecordBatch::try_from_iter([("k", values)]).unwrap();
    let table = Arc::new(
        MemTable::try_new(batch.schema(), vec![vec![batch.clone()], vec![batch]]).unwrap(),
    );
    let history = generation_history(&[
        "CREATE TABLE amounts (k BIGINT) AS VALUES (1), (2), (1), (2)",
        "SET datafusion.optimizer.repartition_joins = false",
        "SET datafusion.execution.target_partitions = 2",
        "SET datafusion.explain.physical_plan_only = true",
        "SET datafusion.optimizer.repartition_aggregations = false",
        "RESET datafusion.optimizer.repartition_aggregations",
    ]);
    let partitioned = [
        "physical_plan",
        "01)AggregateExec: mode=FinalPartitioned, gby=[k@0 as k], aggr=[]",
        "02)--RepartitionExec: partitioning=Hash([k@0], 2), input_partitions=2",
        "03)----AggregateExec: mode=Partial, gby=[k@0 as k], aggr=[]",
        "04)------DataSourceExec: partitions=2, partition_sizes=[1, 1]",
    ];
    let coalesced = [
        "physical_plan",
        "01)AggregateExec: mode=Final, gby=[k@0 as k], aggr=[]",
        "02)--CoalescePartitionsExec",
        "03)----AggregateExec: mode=Partial, gby=[k@0 as k], aggr=[]",
        "04)------DataSourceExec: partitions=2, partition_sizes=[1, 1]",
    ];
    let inner = "SELECT DISTINCT k FROM amounts";
    for (end, expected) in [(4, partitioned), (5, coalesced), (6, partitioned)] {
        let mut session = ExplainSession56::default();
        relation_scope_with_explain(&history[..end], inner, Some(&mut session))
            .await
            .unwrap();
        let ExplainSession56 {
            policy, options, ..
        } = session;
        assert!(!options.optimizer.as_ref().unwrap().repartition_joins);
        let permit = acquire_query_permit(policy, None).unwrap();
        let batches = explain_table_providers(
            vec![("amounts".into(), table.clone())],
            &format!("EXPLAIN {inner}"),
            policy,
            &permit,
            options,
        )
        .await
        .unwrap();
        assert_eq!(
            render_explain_56(&batches).unwrap(),
            expected,
            "prefix {end}"
        );
    }
}

#[tokio::test]
async fn explain_provider_binding_checks_setup_and_query_identifier_modes() {
    let disable = "SET datafusion.sql_parser.enable_ident_normalization = false";
    let reset = "RESET datafusion.sql_parser.enable_ident_normalization";
    let keyed = "CREATE TABLE t (X INT PRIMARY KEY)";
    let external = "CREATE EXTERNAL TABLE t (X INT PRIMARY KEY) STORED AS CSV \
                    LOCATION '../../testing/items.csv'";
    let sql = "EXPLAIN SELECT DISTINCT x FROM t";
    let expected = QueryExpect::Error(sqllogictest::ExpectedError::Empty);
    for statements in [
        vec![disable, keyed, reset],
        vec![disable, external, reset],
        vec![keyed, disable, "INSERT INTO t (X) VALUES (1)", reset],
        vec![keyed, disable],
    ] {
        let history = generation_history(&statements);
        let (status, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
        assert_eq!(status, "setup_blocked", "{statements:?}: {detail}");
        assert_eq!(
            detail,
            "explain_provider_identifier_normalization_unsupported"
        );
    }
}

#[tokio::test]
async fn recursive_explain_respects_execution_setting_and_reset() {
    let sql = "EXPLAIN WITH RECURSIVE steps AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM steps WHERE n < 3) SELECT * FROM steps";
    let history = generation_history(&[
        "SET datafusion.execution.enable_recursive_ctes = false",
        "RESET datafusion.execution.enable_recursive_ctes",
    ]);
    let expected = QueryExpect::Error(sqllogictest::ExpectedError::Empty);
    let (status, detail) = check_explain_56(&history[..1], sql, &expected, None, None, None).await;
    assert_eq!(status, "matched_plan_error", "{detail}");
    assert!(
        detail["actual"]
            .as_str()
            .unwrap()
            .contains("Recursive CTEs are not enabled"),
        "{detail}"
    );
    let (status, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
    assert_eq!(status, "missing_plan_error", "{detail}");
}

#[tokio::test]
async fn plan_error_must_come_from_the_original_datafusion_statement() {
    let expected = QueryExpect::Error(sqllogictest::ExpectedError::Empty);
    let check = |sql| check_explain_56(&[], sql, &expected, None, None, None);
    let (outcome, detail) = check("EXPLAIN SELECT $1").await;
    assert_ne!(outcome, "matched_plan_error", "{detail}");
    let (outcome, detail) = check("EXPLAIN SELECT 1 AS duplicate, 2 AS duplicate").await;
    assert_eq!(outcome, "matched_plan_error", "{detail}");
}

#[tokio::test]
async fn explain_only_unwritten_ddl_has_zero_batches() {
    let ddl = "CREATE TABLE t (n INT)";
    let insert = "INSERT INTO t VALUES (1)";
    let expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: vec![
            "logical_plan TableScan: t projection=[n]".into(),
            "physical_plan DataSourceExec: partitions=1, partition_sizes=[0]".into(),
        ],
    };
    // Use the same SQL and expectation throughout. A zero-row CTAS still
    // publishes its batch; a write to a retired generation does not count.
    for (setup, bare) in [
        (vec![ddl], true),
        (vec![ddl, insert, "DROP TABLE t", ddl], true),
        (vec![ddl, insert], false),
        (vec!["CREATE TABLE t (n INT) AS VALUES (1) LIMIT 0"], false),
    ] {
        let history = generation_history(&setup);
        let (status, detail) = check_explain_56(
            &history,
            "EXPLAIN SELECT * FROM t",
            &expected,
            None,
            None,
            None,
        )
        .await;
        if bare {
            assert_eq!(status, "exact_text", "{setup:?}: {detail}");
        } else {
            assert_eq!(status, "text_mismatch", "{setup:?}: {detail}");
            assert_eq!(
                detail["actual"],
                json!([
                    "logical_plan TableScan: t projection=[n]",
                    "physical_plan DataSourceExec: partitions=1, partition_sizes=[1]"
                ]),
                "{setup:?}"
            );
        }
    }
}

#[tokio::test]
async fn plan_text_requires_every_original_line_in_order() {
    let history = [EarlierStatement {
        sql: "CREATE TABLE amounts AS VALUES (1), (2)".into(),
        usable: true,
        expected: StatementExpect::Ok,
    }];
    let sql = "EXPLAIN SELECT * FROM amounts";
    let mut expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: vec![
            "logical_plan TableScan: amounts projection=[column1]".to_owned(),
            "physical_plan DataSourceExec: partitions=1, partition_sizes=[1]".to_owned(),
        ],
    };
    let (outcome, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
    assert_eq!(outcome, "exact_text", "{detail}");
    let mut logical = history.to_vec();
    logical.push(EarlierStatement {
        sql: "SET datafusion.explain.logical_plan_only = true".into(),
        usable: true,
        expected: StatementExpect::Ok,
    });
    let (outcome, detail) = check_explain_56(&logical, sql, &expected, None, None, None).await;
    assert_eq!(outcome, "text_mismatch", "{detail}");
    assert_eq!(
        detail["actual"],
        json!(["logical_plan TableScan: amounts projection=[column1]"])
    );
    logical.push(EarlierStatement {
        sql: "RESET datafusion.explain.logical_plan_only".into(),
        usable: true,
        expected: StatementExpect::Ok,
    });
    let (outcome, detail) = check_explain_56(&logical, sql, &expected, None, None, None).await;
    assert_eq!(outcome, "exact_text", "{detail}");
    if let QueryExpect::Results { results, .. } = &mut expected {
        results.reverse();
    }
    let (outcome, _) = check_explain_56(&history, sql, &expected, None, None, None).await;
    assert_eq!(outcome, "text_mismatch");
    let (outcome, _) = check_explain_56(
        &history,
        "EXPLAIN ANALYZE SELECT * FROM amounts",
        &expected,
        None,
        None,
        None,
    )
    .await;
    assert_eq!(outcome, "analyze_unsupported");
}

// Isolation is a dependency proof, not evidence that any COPY succeeded.
// Check omitted query records as well as the ordinary statement history.
// Never open a prefix path, submit a COPY or inspect its expected count.
#[derive(Default)]
struct IndependentCopyIo56 {
    next: usize,
    history_len: usize,
    bytes: usize,
    targets: BTreeSet<String>,
    // Native history slot -> original query record. These are reservations,
    // not statement COPYs or producers verified by the strict prefix.
    query_copy_slots: BTreeMap<usize, usize>,
    blocked: bool,
}

impl IndependentCopyIo56 {
    fn accepts(&mut self, records: &[Record<SltType>], history: &[EarlierStatement]) -> bool {
        if self.blocked || records.len() < self.next {
            return false;
        }
        // A panic or an incomplete delta must not leave a reusable proof.
        self.blocked = true;
        for (index, record) in records.iter().enumerate().skip(self.next) {
            if self.observe(index, record, history).is_none() {
                return false;
            }
        }
        if self.history_len != history.len() {
            return false;
        }
        self.blocked = false;
        self.next = records.len();
        !self.targets.is_empty()
    }

    fn observe(
        &mut self,
        index: usize,
        record: &Record<SltType>,
        history: &[EarlierStatement],
    ) -> Option<()> {
        use datafusion::sql::parser::{CopyToSource, Statement as Df};
        let (sql, query) = match record {
            Record::Statement { conditions, .. } | Record::Query { conditions, .. }
                if skipped_by_condition(conditions) =>
            {
                return Some(());
            }
            Record::Statement {
                sql,
                connection: Connection::Default,
                retry: None,
                ..
            } => (sql, false),
            Record::Query {
                sql,
                connection: Connection::Default,
                retry: None,
                ..
            } => (sql, true),
            Record::Comment { .. }
            | Record::Newline
            | Record::HashThreshold { .. }
            | Record::Control(Control::SortMode(_) | Control::ResultMode(_)) => return Some(()),
            _ => return None,
        };
        // Statements (including explicit COPY) already have a replay path.
        // Match the original history in order, without replanning its reads.
        if !query
            || (history
                .get(self.history_len)
                .is_some_and(|item| item.sql == *sql)
                && safe_setup(sql))
        {
            let item = history.get(self.history_len)?;
            if !item.usable || item.sql != *sql {
                return None;
            }
            self.history_len += 1;
            return Some(());
        }
        // The native diagnostic keeps only the FIRST taint. Once we account
        // for it, never let a later mutation hide behind that first COPY.
        if !self.query_copy_slots.is_empty()
            && (sql.len() > explain_copy_history_56::MAX_STATEMENT_BYTES
                || (session_mutation_reason(sql).is_some() && !scratch_parquet_relation_copy_56(sql)))
        {
            return None;
        }
        if !sql
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .any(|token| {
                token.eq_ignore_ascii_case("copy")
                    || token.eq_ignore_ascii_case("set")
                    || token.eq_ignore_ascii_case("reset")
            })
        {
            return Some(());
        }
        self.bytes = self.bytes.checked_add(sql.len())?;
        if sql.len() > explain_copy_history_56::MAX_STATEMENT_BYTES
            || self.bytes > explain_copy_history_56::MAX_SQL_BYTES
            || contains_remote_location(sql)
        {
            return None;
        }
        let copy = match explain_single_56(sql)? {
            Df::CopyTo(copy) => copy,
            Df::Statement(stmt) if matches!(stmt.as_ref(), Statement::Query(_)) => return Some(()),
            Df::Explain(_) => return Some(()),
            _ => return None,
        };
        let path = isolated_scratch_path_56(&copy.target, true)?;
        let ext = if copy.target.ends_with('/') {
            // A directory has no inferable suffix. Reserve its entire subtree.
            let format = copy.stored_as.as_deref()?;
            ["csv", "parquet", "json", "arrow"]
                .into_iter()
                .find(|ext| format.eq_ignore_ascii_case(ext))?
        } else {
            path.rsplit_once('.')?.1
        };
        if self.targets.len() >= explain_copy_history_56::MAX_COPIES
            || !self.disjoint(&copy.target)
            || !copy.partitioned_by.is_empty()
            || copy
                .stored_as
                .as_ref()
                .is_some_and(|f| !f.eq_ignore_ascii_case(ext))
            || copy.options.len() > 1
            || copy.options.iter().any(|(key, value)| match ext {
                "csv" => {
                    !key.eq_ignore_ascii_case("format.has_header")
                        || !(matches!(value, SqlValue::Boolean(_))
                            || matches!(value, SqlValue::SingleQuotedString(s)
                            if s.eq_ignore_ascii_case("true") || s.eq_ignore_ascii_case("false")))
                }
                "parquet" => {
                    !key.eq_ignore_ascii_case("format.compression")
                        || !matches!(value, SqlValue::SingleQuotedString(s)
                        if s.eq_ignore_ascii_case("uncompressed"))
                }
                _ => true,
            })
        {
            return None;
        }
        match &copy.source {
            CopyToSource::Relation(name) => {
                simple_relation_name(name)?;
                // The native runner now records this DF-only query spelling.
                // Consume its exact slot, but still reserve the path below:
                // no independent plan may read this unverified output.
                if scratch_parquet_relation_copy_56(sql) {
                    let item = history.get(self.history_len)?;
                    if !item.usable || item.sql != *sql || item.expected != StatementExpect::Ok
                        || !matches!(record, Record::Query {
                            expected: QueryExpect::Results { types, label: None, .. }, ..
                        } if types.as_slice() == [SltType('I')])
                    {
                        return None;
                    }
                    self.query_copy_slots.insert(self.history_len, index);
                    self.history_len += 1;
                }
            }
            CopyToSource::Query(input) => {
                // Inspect only. A series may describe billions of output
                // rows: never plan, evaluate, or infer a count from it.
                let text = input.to_string();
                if session_mutation_reason(&text).is_some() {
                    return None;
                }
                isolated_statement_56(&parse_one(&text).ok()?, false)?;
            }
        }
        self.targets.insert(path.to_ascii_lowercase()).then_some(())
    }

    fn disjoint(&self, location: &str) -> bool {
        let Some(root) = isolated_scratch_path_56(location, false) else {
            return false;
        };
        let root = root.to_ascii_lowercase();
        self.targets.iter().all(|target| {
            !Path::new(target).starts_with(&root) && !Path::new(&root).starts_with(target)
        })
    }
}

// Canonical scratch components only. A Hive assignment is one complete
// directory component, not a wildcard or a textual prefix.
fn isolated_scratch_path_56(path: &str, output: bool) -> Option<&str> {
    let relative = path.strip_prefix("test_files/scratch/")?;
    let root = relative.strip_suffix('/').unwrap_or(relative);
    let mut parts = root.rsplit('/');
    let leaf = parts.next()?;
    let plain = |s: &str| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    };
    let directory = |s: &str| {
        plain(s)
            || s.split_once('=').is_some_and(|(k, v)| {
                scratch_component_56(k)
                    && scratch_component_56(v)
                    && v != "__HIVE_DEFAULT_PARTITION__"
            })
    };
    if !parts.all(directory) {
        return None;
    }
    if let Some((stem, ext)) = leaf.rsplit_once('.') {
        if relative != root || !plain(stem) || !matches!(ext, "csv" | "parquet" | "arrow" | "json")
        {
            return None;
        }
    } else if (output && relative == root) || !directory(leaf) {
        return None;
    }
    Some(root)
}

// Omitted COPY sources are never submitted. Only allow read-shaped inputs
// without file functions. Bound constant folding on the actual EXPLAIN.
fn isolated_statement_56(stmt: &Statement, planned: bool) -> Option<()> {
    use datafusion::sql::sqlparser::ast::{Query, TableFactor, Visit, Visitor};
    use std::ops::ControlFlow;

    struct LocalOnly(bool, bool);
    impl Visitor for LocalOnly {
        type Break = ();

        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            fn read_body(body: &SetExpr) -> bool {
                match body {
                    SetExpr::Select(select) => select.into.is_none(),
                    SetExpr::Values(_) | SetExpr::Query(_) => true,
                    SetExpr::SetOperation { left, right, .. } => {
                        read_body(left) && read_body(right)
                    }
                    _ => false,
                }
            }
            // Only a single root recursive CTE can be gated by the captured
            // disabled setting below. Never admit nested WITH expansion.
            let root = std::mem::take(&mut self.1);
            if !read_body(&query.body)
                || (self.0
                    && query
                        .with
                        .as_ref()
                        .is_some_and(|with| !root || !with.recursive || with.cte_tables.len() != 1))
                || !query.locks.is_empty()
                || query.for_clause.is_some()
                || query.settings.is_some()
                || query.format_clause.is_some()
                || !query.pipe_operators.is_empty()
            {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }

        fn pre_visit_table_factor(&mut self, table: &TableFactor) -> ControlFlow<()> {
            match table {
                TableFactor::Derived { .. } | TableFactor::NestedJoin { .. } => {}
                TableFactor::UNNEST { .. } if !self.0 => {}
                TableFactor::Table {
                    name, args: None, ..
                } if name.0.iter().all(|part| {
                    part.as_ident()
                        .is_some_and(|id| scratch_component_56(&id.value))
                }) => {}
                TableFactor::Table {
                    name,
                    args: Some(_),
                    ..
                } if !self.0
                    && matches!(
                        simple_relation_name(name).as_deref(),
                        Some("range" | "generate_series" | "unnest")
                    ) => {}
                _ => return ControlFlow::Break(()),
            }
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            use datafusion::sql::sqlparser::ast::{
                FunctionArg, FunctionArgExpr, FunctionArguments,
            };
            let Expr::Function(f) = expr else {
                return ControlFlow::Continue(());
            };
            match simple_relation_name(&f.name).as_deref() {
                Some(
                    "count" | "sum" | "avg" | "min" | "max" | "array_agg" | "row_number" | "rank"
                    | "dense_rank" | "abs" | "floor" | "ceil" | "length" | "date_part"
                    | "date_trunc" | "date_bin" | "sqrt" | "to_unixtime" | "nullif",
                ) => {}
                Some("arrow_cast") if self.0 => {
                    // Only fixed-width timestamp destinations; never parse
                    // an arbitrary user-controlled Arrow type here.
                    let FunctionArguments::List(args) = &f.args else {
                        return ControlFlow::Break(());
                    };
                    if !matches!(args.args.as_slice(),
                        [_, FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v)))]
                        if matches!(&v.value, SqlValue::SingleQuotedString(s)
                            if matches!(s.as_str(), "Timestamp(Second, None)" | "Timestamp(Millisecond, None)"
                                | "Timestamp(Microsecond, None)" | "Timestamp(Nanosecond, None)")))
                    {
                        return ControlFlow::Break(());
                    }
                }
                Some("arrow_cast" | "generate_series" | "range" | "unnest" | "upper")
                    if !self.0 => {}
                _ => return ControlFlow::Break(()),
            }
            ControlFlow::Continue(())
        }
    }
    if !matches!(stmt, Statement::Query(_)) {
        return None;
    }
    stmt.visit(&mut LocalOnly(planned, true))
        .is_continue()
        .then_some(())
}

fn isolated_path_component_56(part: &str) -> bool {
    !part.is_empty()
        && !part.starts_with('.')
        && !part.ends_with('.')
        && part
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

// Resolve only leading parent components within the pinned workspace.
// Embedded traversal, URI syntax, globbing and scratch aliases are ambiguous.
fn isolated_fixture_path_56(mut location: &str) -> Option<PathBuf> {
    if ![
        "data/",
        "../core/tests/",
        "../../testing/data/",
        "../../parquet-testing/data/",
    ]
    .iter()
    .any(|base| location.starts_with(base))
    {
        return None;
    }
    let mut path = PathBuf::from("datafusion/sqllogictest");
    while let Some(rest) = location.strip_prefix("../") {
        if !path.pop() {
            return None;
        }
        location = rest;
    }
    for part in location.split('/') {
        if !isolated_path_component_56(part) || part.eq_ignore_ascii_case("scratch") {
            return None;
        }
        path.push(part);
    }
    Some(path)
}

// Only the target of a non-ANALYZE plan may contain this volatile scalar.
// This is a leaf check for the read-only visitor, not approval of its parent
// expression, sibling functions, setup statements or a query to execute.
fn explain_random_call_56(function: &datafusion::sql::sqlparser::ast::Function) -> bool {
    use datafusion::{logical_expr::Volatility, sql::sqlparser::ast::FunctionArguments};

    let FunctionArguments::List(args) = &function.args else {
        return false;
    };
    if simple_relation_name(&function.name).as_deref() != Some("random")
        || function.uses_odbc_syntax
        || !matches!(function.parameters, FunctionArguments::None)
        || function.filter.is_some()
        || function.null_treatment.is_some()
        || function.over.is_some()
        || !function.within_group.is_empty()
        || args.duplicate_treatment.is_some()
        || !args.args.is_empty()
        || !args.clauses.is_empty()
    {
        return false;
    }
    static BUILTIN: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *BUILTIN.get_or_init(|| {
        let state = SessionContext::new().state();
        state.scalar_functions().get("random").is_some_and(|f| {
            f.name() == "random" && f.signature().volatility == Volatility::Volatile
        }) && !state.aggregate_functions().contains_key("random")
            && !state.window_functions().contains_key("random")
            && !state.higher_order_functions().contains_key("random")
    })
}

#[tokio::test]
async fn explain_random_preserves_distinct_volatile_calls_and_exact_plan_text() {
    // DataFusion 56 cse.slt:25, "Common volatile expression".
    let history = generation_history(&["CREATE TABLE IF NOT EXISTS t1(a DOUBLE, b DOUBLE)"]);
    let sql = "EXPLAIN SELECT
    a + random() AS c1,
    a + random() AS c2
FROM t1";
    let mut expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: vec![
            "logical_plan".into(),
            "01)Projection: t1.a + random() AS c1, t1.a + random() AS c2".into(),
            "02)--TableScan: t1 projection=[a]".into(),
            "physical_plan".into(),
            "01)ProjectionExec: expr=[a@0 + random() as c1, a@0 + random() as c2]".into(),
            "02)--DataSourceExec: partitions=1, partition_sizes=[0]".into(),
        ],
    };
    let (status, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
    assert_eq!(status, "exact_text", "{detail}");
    if let QueryExpect::Results { results, .. } = &mut expected {
        results[1].push(' ');
    }
    let (status, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
    assert_eq!(status, "text_mismatch", "{detail}");
}

#[tokio::test]
async fn explain_random_exception_never_authorizes_execution_or_other_calls() {
    let query = "SELECT random()";
    assert!(!safe_query(query));
    assert!(relation_scope(&[], query).await.is_err());
    assert!(ExplainScope56::capture(&[], query).await.is_ok());
    for sql in [
        "SELECT random(1)",
        "SELECT schema_name.random()",
        r#"SELECT "random"()"#,
        "SELECT random() OVER ()",
        "SELECT random() FILTER (WHERE true)",
        "SELECT random(), unregistered_udf()",
        "SELECT random() + (SELECT nextval('seq'))",
        "SELECT random(), uuid()",
        "SELECT random() INTO dst",
        "INSERT INTO dst SELECT random()",
    ] {
        assert!(ExplainScope56::capture(&[], sql).await.is_err(), "{sql}");
    }
    let expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: vec![],
    };
    for (sql, rejected) in [
        (query, "unsupported_statement"),
        ("EXPLAIN ANALYZE SELECT random()", "analyze_unsupported"),
        ("EXPLAIN SELECT random(); SELECT 1", "not_single_statement"),
        (
            "EXPLAIN SELECT random(), unregistered_udf()",
            "setup_blocked",
        ),
    ] {
        let (status, detail) = check_explain_56(&[], sql, &expected, None, None, None).await;
        assert_eq!(status, rejected, "{sql}: {detail}");
    }
}

struct ExplainScope56 {
    session: ExplainSession56,
    setup: Vec<String>,
    oracle: Vec<String>,
    taint: Option<PriorSetupTaint>,
    scoped: String,
    // Providers must see the very same prefix used for dependency capture.
    isolated_history: Option<Vec<EarlierStatement>>,
}

impl ExplainScope56 {
    async fn capture(history: &[EarlierStatement], inner: &str) -> Result<Self, String> {
        let mut session = ExplainSession56::default();
        let (setup, oracle, taint, scoped) =
            relation_scope_with_explain(history, inner, Some(&mut session)).await?;
        Ok(Self {
            session,
            setup,
            oracle,
            taint,
            scoped,
            isolated_history: None,
        })
    }
}

async fn independent_explain_scope_56(
    io: &mut IndependentCopyIo56,
    records: &[Record<SltType>],
    history: &[EarlierStatement],
    sql: &str,
    tainted: bool,
    first_taint: Option<&serde_json::Value>,
) -> Option<ExplainScope56> {
    use datafusion::sql::parser::Statement as Df;
    let first_copy = match (tainted, first_taint) {
        (false, None) => None,
        (true, Some(cause)) if cause["kind"] == "unsafe_query"
            && cause["reason"]["kind"] == "persistent_mutation" =>
        {
            let index = usize::try_from(cause["record_index"].as_u64()?).ok()?;
            let Record::Query { sql, .. } = records.get(index)? else {
                return None;
            };
            if !scratch_parquet_relation_copy_56(sql) {
                return None;
            }
            Some(index)
        }
        _ => return None,
    };
    if sql.len() > explain_copy_history_56::MAX_STATEMENT_BYTES
        || !io.accepts(records, history)
        || io.query_copy_slots.values().next().copied() != first_copy
    {
        return None;
    }
    let target = explain_single_56(sql)?;
    let inner = explain_read_input_56(&target)?;
    let statement = parse_one(&inner).ok()?;
    isolated_statement_56(&statement, true)?;
    let Statement::Query(query) = &statement else {
        return None;
    };
    if query.with.is_some()
        && !slt_source_dependencies::source_dependencies(query)
            .ok()?
            .is_empty()
    {
        return None;
    }
    // Omit only the witnessed query slots. Preserve statement COPYs, session
    // settings, generations and order; never alter native or strict history.
    let isolated_history = if first_copy.is_some() {
        if history.len() > explain_copy_history_56::MAX_RECORDS
            || history.iter().try_fold(0usize, |n, item| n.checked_add(item.sql.len()))?
                > explain_copy_history_56::MAX_SQL_BYTES
        {
            return None;
        }
        Some(history.iter().enumerate()
            .filter(|(slot, _)| !io.query_copy_slots.contains_key(slot))
            .map(|(_, item)| item.clone())
            .collect::<Vec<_>>())
    } else {
        None
    };
    let mut scope = ExplainScope56::capture(isolated_history.as_deref().unwrap_or(history), &inner)
        .await.ok()?;
    scope.isolated_history = isolated_history;
    if query.with.is_some()
        && (scope.session.options.enable_recursive_ctes != Some(false)
            || !scope.setup.is_empty()
            || scope.scoped != inner)
    {
        return None;
    }
    // Scope expands views, follows transitive CTAS inputs and retains settings
    // at their original positions. Inspect both streams, not just target refs.
    for statement in scope.setup.iter().chain(&scope.oracle) {
        match explain_single_56(statement)? {
            Df::CreateExternalTable(create) => {
                let [location] = create.locations.as_slice() else {
                    return None;
                };
                if location.starts_with("test_files/scratch/") {
                    if !io.disjoint(location) {
                        return None;
                    }
                    // Keep the declaration in setup. The normal scratch
                    // provider must prove every recorded producer and scan.
                    continue;
                }
                let path = isolated_fixture_path_56(location)?;
                if !datafusion_fixture_policy::MANIFEST.lines().any(|line| {
                    line.split_once('\t')
                        .is_some_and(|(file, _)| path == Path::new(file))
                }) {
                    return None;
                }
            }
            Df::Statement(_) | Df::Reset(_) => {}
            _ => return None,
        }
    }
    Some(scope)
}

#[tokio::test]
async fn explain_copy_directory_isolation_requires_disabled_recursive_ctes() {
    let copy = "query I\nCOPY (WITH RECURSIVE r AS (SELECT upper('a') AS s \
        UNION ALL SELECT upper(s) FROM r) SELECT * FROM r LIMIT 10) \
        TO 'test_files/scratch/demo/out/' STORED AS CSV OPTIONS ('format.has_header' 'true');\n----\n1\n\n";
    let set = "SET datafusion.execution.enable_recursive_ctes = false;";
    let reset = "RESET datafusion.execution.enable_recursive_ctes;";
    let sql = "EXPLAIN WITH RECURSIVE numbers AS (SELECT 1 AS n UNION ALL \
        SELECT n + 1 FROM numbers WHERE n < 10) SELECT * FROM numbers;";
    let script = format!("{copy}statement count 0\n{set}\n\nstatement ok\n{reset}\n");
    let records = sqllogictest::parse::<SltType>(&script).unwrap();
    let mut history = generation_history(&[set, reset]);
    history[0].expected = StatementExpect::Count(0);
    let mut io = IndependentCopyIo56::default();
    let before_reset = records
        .iter()
        .position(|record| matches!(record, Record::Statement { sql, .. } if sql == reset))
        .unwrap();
    let prefix = &records[..before_reset];
    let scope = independent_explain_scope_56(&mut io, prefix, &history[..1], sql, false, None)
        .await
        .unwrap();
    assert!(io.disjoint("test_files/scratch/demo/outside/data.csv"));
    for path in ["demo/", "demo/out", "demo/out/", "demo/OUT/part.csv"] {
        assert!(!io.disjoint(&format!("test_files/scratch/{path}")));
    }
    let expected = QueryExpect::Error(sqllogictest::ExpectedError::Empty);
    let (status, detail) =
        check_explain_scope_56(&history[..1], sql, &expected, None, None, None, Some(scope)).await;
    assert_eq!(status, "matched_plan_error", "{detail}");
    assert!(
        detail["actual"]
            .as_str()
            .unwrap()
            .contains("Recursive CTEs are not enabled")
    );
    for other in [
        "EXPLAIN WITH x AS (SELECT 1) SELECT * FROM x",
        "EXPLAIN WITH RECURSIVE x AS (WITH y AS (SELECT 1) SELECT * FROM y) SELECT * FROM x",
        "EXPLAIN WITH RECURSIVE x AS (SELECT 1), y AS (SELECT * FROM x) SELECT * FROM y",
    ] {
        assert!(
            independent_explain_scope_56(&mut io, prefix, &history[..1], other, false, None)
                .await
                .is_none()
        );
    }
    assert!(
        independent_explain_scope_56(&mut io, &records, &history, sql, false, None)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn explain_copy_isolation_distinguishes_recorded_partitions_from_omitted_outputs() {
    let recorded =
        "COPY (SELECT 1 AS id) TO 'test_files/scratch/fact/p=A/data.parquet' STORED AS PARQUET;";
    let ddl = "CREATE EXTERNAL TABLE fact (id BIGINT) STORED AS PARQUET PARTITIONED BY (p STRING) LOCATION 'test_files/scratch/fact/';";
    let script = format!(
        "statement ok\n{recorded}\n\nstatement ok\n{ddl}\n\n\
         query I\nCOPY (SELECT i FROM generate_series(1, 10000000) AS t(i)) \
         TO 'test_files/scratch/facts/p=A/data.parquet' STORED AS PARQUET \
         OPTIONS ('format.compression' 'uncompressed');\n----\n10000000\n"
    );
    let records = sqllogictest::parse::<SltType>(&script).unwrap();
    let history = generation_history(&[recorded, ddl]);
    let mut io = IndependentCopyIo56::default();
    let scope = independent_explain_scope_56(
        &mut io,
        &records,
        &history,
        "EXPLAIN SELECT * FROM fact",
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(scope.setup, [ddl]);
    assert_eq!(io.targets.len(), 1);
    assert!(io.disjoint("test_files/scratch/facts/p=AA/"));
    for path in [
        "facts",
        "facts/",
        "facts/p=A/",
        "facts/p=A/data.parquet",
        "facts/../fact/",
    ] {
        assert!(
            !io.disjoint(&format!("test_files/scratch/{path}")),
            "{path}"
        );
    }
    let overlapping = script.replace("facts/p=A/", "fact/p=B/");
    let records = sqllogictest::parse::<SltType>(&overlapping).unwrap();
    assert!(
        independent_explain_scope_56(
            &mut IndependentCopyIo56::default(),
            &records,
            &history,
            "EXPLAIN SELECT * FROM fact",
            false,
            None,
        )
        .await
        .is_none()
    );
}

#[tokio::test]
async fn explain_copy_isolation_keeps_settings_and_requires_independent_inputs() {
    let setting = "SET datafusion.explain.logical_plan_only = true";
    let local = "CREATE TABLE amounts AS VALUES (1), (2)";
    let external = "CREATE EXTERNAL TABLE src (n INT) STORED AS CSV LOCATION 'test_files/scratch/demo/input.csv'";
    let snapshot = "CREATE TABLE snapshot AS SELECT * FROM src";
    let script = format!(
        "statement ok\n{setting}\n\nstatement ok\n{local}\n\n\
         query I\nCOPY (VALUES (1)) TO 'test_files/scratch/demo/input.csv'\n----\n999\n\n\
         statement ok\n{external}\n\nstatement ok\n{snapshot}\n"
    );
    let records = sqllogictest::parse::<SltType>(&script).unwrap();
    let history = generation_history(&[setting, local, external, snapshot]);
    let mut io = IndependentCopyIo56::default();
    let sql = "EXPLAIN SELECT * FROM amounts";
    let scope = independent_explain_scope_56(&mut io, &records, &history, sql, false, None)
        .await
        .expect("unverified COPY count cannot select the independent plan");
    assert_eq!(scope.setup, [local]);
    let expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: vec!["logical_plan TableScan: amounts projection=[column1]".into()],
    };
    let (status, detail) =
        check_explain_scope_56(&history, sql, &expected, None, None, None, Some(scope)).await;
    assert_eq!(status, "exact_text", "{detail}");
    assert_eq!(detail["logical_plan_only"], true);
    let taint = json!({"kind":"unsafe_query"});
    for (target, tainted, cause) in [
        (sql, true, None),
        (sql, false, Some(&taint)),
        ("EXPLAIN SELECT * FROM src", false, None),
        ("EXPLAIN SELECT * FROM snapshot", false, None),
        ("EXPLAIN SELECT * FROM amounts CROSS JOIN src", false, None),
        (
            "EXPLAIN SELECT length(repeat('x', 1000000000))",
            false,
            None,
        ),
    ] {
        assert!(
            independent_explain_scope_56(&mut io, &records, &history, target, tainted, cause)
                .await
                .is_none(),
            "{target}"
        );
    }
    for path in [
        "test_files/scratch/../input.csv",
        "s3://bucket/input.csv",
        "/tmp/input.csv",
    ] {
        let bad = script.replacen("test_files/scratch/demo/input.csv", path, 1);
        let prefix = sqllogictest::parse::<SltType>(&bad).unwrap();
        assert!(
            !IndependentCopyIo56::default().accepts(&prefix, &history),
            "{path}"
        );
    }
    assert!(!IndependentCopyIo56::default().accepts(&records, &history[1..]));
}

#[tokio::test]
async fn explain_isolation_reserves_native_relation_copy_queries_but_keeps_statement_copies() {
    let local = "CREATE TABLE amounts AS VALUES (1), (2)";
    let copy = "COPY amounts TO 'test_files/scratch/demo/out.parquet' STORED AS PARQUET";
    let next = "COPY amounts TO 'test_files/scratch/demo/next.parquet' STORED AS PARQUET";
    let recorded = "COPY amounts TO 'test_files/scratch/demo/other.parquet' STORED AS PARQUET";
    let setting = "SET datafusion.explain.logical_plan_only = true";
    let external = "CREATE EXTERNAL TABLE src STORED AS PARQUET LOCATION 'test_files/scratch/demo/out.parquet'";
    let snapshot = "CREATE TABLE snapshot AS SELECT * FROM src";
    // A wrong COPY count cannot authorize its output or disqualify an
    // independent plan. A statement using the same spelling stays in setup.
    let script = format!(
        "statement ok\n{local}\n\nquery I\n{copy}\n----\n999\n\n\
         statement ok\n{setting}\n\nstatement ok\n{recorded}\n\n\
         query I\n{next}\n----\n2\n\nstatement ok\n{external}\n\nstatement ok\n{snapshot}\n"
    );
    let records = sqllogictest::parse::<SltType>(&script).unwrap();
    let history = generation_history(&[local, copy, setting, recorded, next, external, snapshot]);
    let index_of = |text: &str| records.iter().position(|r| {
        matches!(r, Record::Query { sql, .. } if sql == text)
    }).unwrap();
    let taint = json!({
        "record_index": index_of(copy), "kind": "unsafe_query",
        "reason": session_mutation_reason(copy).unwrap()
    });
    let target = "EXPLAIN SELECT * FROM amounts";
    let mut io = IndependentCopyIo56::default();
    let first = independent_explain_scope_56(
        &mut io, &records[..index_of(next)], &history[..4], target, true, Some(&taint),
    ).await.unwrap();
    assert_eq!(first.setup, [local]);
    let scope = independent_explain_scope_56(
        &mut io, &records, &history, target, true, Some(&taint),
    ).await.unwrap();
    assert_eq!(
        scope.isolated_history.as_ref().unwrap().iter()
            .map(|s| s.sql.as_str()).collect::<Vec<_>>(),
        [local, setting, recorded, external, snapshot]
    );
    assert!(!io.disjoint("test_files/scratch/demo/next.parquet"));
    assert!(!io.disjoint("test_files/scratch/demo/"));
    assert!(io.disjoint("test_files/scratch/demo/other.parquet"));
    let expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: vec!["logical_plan TableScan: amounts projection=[column1]".into()],
    };
    let (status, detail) = check_explain_scope_56(
        &history, target, &expected, None, None, None, Some(scope),
    ).await;
    assert_eq!(status, "exact_text", "{detail}");
    for dependent in ["EXPLAIN SELECT * FROM src", "EXPLAIN SELECT * FROM snapshot"] {
        assert!(independent_explain_scope_56(
            &mut io, &records, &history, dependent, true, Some(&taint),
        ).await.is_none());
    }
    let mut wrong = taint.clone();
    wrong["record_index"] = json!(index_of(next));
    assert!(independent_explain_scope_56(
        &mut io, &records, &history, target, true, Some(&wrong),
    ).await.is_none());
    let mut missing = history.clone();
    missing.remove(1);
    assert!(!IndependentCopyIo56::default().accepts(&records, &missing));
    for tail in [
        "query I\nDELETE FROM amounts\n----\n2\n",
        "connection other\n\nquery I\nSELECT 1\n----\n1\n",
        "query I\nCOPY amounts TO 'test_files/scratch/demo/out.parquet' STORED AS PARQUET\n----\n2\n",
    ] {
        let bad = sqllogictest::parse::<SltType>(&format!("{script}\n{tail}")).unwrap();
        assert!(independent_explain_scope_56(
            &mut IndependentCopyIo56::default(), &bad, &history, target, true, Some(&taint),
        ).await.is_none(), "{tail}");
    }
}

async fn check_explain_56(
    history: &[EarlierStatement],
    sql: &str,
    expected: &QueryExpect<SltType>,
    global_sort: Option<SortMode>,
    global_result: Option<ResultMode>,
    unavailable: Option<&str>,
) -> PlanCheck {
    check_explain_scope_56(
        history,
        sql,
        expected,
        global_sort,
        global_result,
        unavailable,
        None,
    )
    .await
}

async fn check_explain_scope_56(
    history: &[EarlierStatement],
    sql: &str,
    expected: &QueryExpect<SltType>,
    global_sort: Option<SortMode>,
    global_result: Option<ResultMode>,
    unavailable: Option<&str>,
    isolated: Option<ExplainScope56>,
) -> PlanCheck {
    use datafusion::sql::parser::{DFParser, Statement as DfStatement};
    use velorix_core::query::QueryPolicy;
    use velorix_runtime::runtime_contract::{
        acquire_query_permit, explain_constant_query, explain_table_providers,
        extract_explain_plan_tables,
    };
    let mut parsed = match DFParser::parse_sql(sql) {
        Ok(parsed) if parsed.len() == 1 => parsed,
        Ok(_) => return ("not_single_statement", json!(null)),
        Err(e) => {
            if unavailable.is_none() && isolated.is_none() {
                if let Some(detail) = matched_explain_parse_error_56(history, sql, expected, &e).await {
                    return ("matched_parse_error", detail);
                }
            }
            return ("parse_error", json!(e.to_string()));
        }
    };
    let Some(DfStatement::Explain(plan)) = parsed.pop_front() else {
        return ("unsupported_statement", json!(null));
    };
    if plan.options.analyze {
        return (
            "analyze_unsupported",
            json!("requires instrumented execution"),
        );
    }
    if let Some(reason) = unavailable {
        return ("session_blocked", json!(reason));
    }
    let mut rowsort = false;
    let results = match expected {
        QueryExpect::Results {
            types,
            results,
            sort_mode,
            result_mode,
            ..
        } => {
            let sort = sort_mode.or(global_sort).unwrap_or(SortMode::NoSort);
            rowsort = sort == SortMode::RowSort;
            if types.iter().map(|t| t.0).collect::<String>() != "TT"
                || !matches!(sort, SortMode::NoSort | SortMode::RowSort)
                || result_mode.or(global_result).unwrap_or(ResultMode::RowWise)
                    != ResultMode::RowWise
            {
                return ("expectation_blocked", json!("expected ordered TT results"));
            }
            if results.iter().any(|line| line.contains("<slt:ignore>")) {
                return (
                    "nonliteral_expectation",
                    json!("wildcard is not an exact string"),
                );
            }
            Some(results)
        }
        QueryExpect::Error(_) => None,
    };
    let refs = match extract_explain_plan_tables(sql, QueryPolicy::default()) {
        Ok(names) => names,
        Err(e) => return ("read_rejected", json!(e.to_string())),
    };
    // Only use the unwrapped statement to prepare validated relations.
    // The query given to the product is always the untouched original EXPLAIN.
    let inner = plan.statement.to_string();
    let ExplainScope56 {
        session,
        setup,
        oracle,
        taint,
        scoped,
        isolated_history,
    } = match isolated {
        Some(scope) => scope,
        None => match ExplainScope56::capture(history, &inner).await {
            Ok(scope) => scope,
            Err(e) => return ("setup_blocked", json!(e)),
        },
    };
    let ExplainSession56 {
        policy,
        options,
        views,
        write_sizes,
        ..
    } = session;
    let (logical_plan_only, physical_plan_only) = options
        .explain
        .as_ref()
        .map(|explain| (explain.logical_plan_only, explain.physical_plan_only))
        .unwrap_or_default();
    let permit = acquire_query_permit(policy, None).expect("default policy");
    let (input_kind, planned) = if refs.is_empty() {
        (
            "constant",
            explain_constant_query(sql, policy, &permit, options).await,
        )
    } else {
        let (kind, tables) = match prepare_explain_providers_56(
            isolated_history.as_deref().unwrap_or(history),
            setup,
            &oracle,
            &inner,
            scoped,
            &views,
            &write_sizes,
        )
        .await
        {
            Ok(inputs) => inputs,
            Err(reason) => return ("setup_blocked", json!(reason)),
        };
        if refs
            .iter()
            .any(|name| !tables.iter().any(|(t, _)| t.eq_ignore_ascii_case(name)))
        {
            return ("setup_blocked", json!("incomplete input catalog"));
        }
        (
            kind,
            explain_table_providers(tables, sql, policy, &permit, options).await,
        )
    };
    let batches = match planned {
        Ok(batches) => batches,
        Err(velorix_core::query::QueryError::Engine(error))
            if results.is_none()
                && error.is::<velorix_runtime::runtime_contract::ExplainPlanningError>() =>
        {
            let QueryExpect::Error(expected_error) = expected else {
                unreachable!()
            };
            let message = format!("DataFusion error: {error}");
            let outcome = if expected_error.is_match(&message, None) {
                "matched_plan_error"
            } else {
                "plan_error_mismatch"
            };
            return (
                outcome,
                json!({"expected":format!("{expected_error:?}"), "actual":message, "input_kind":input_kind}),
            );
        }
        Err(e) => return ("planning_failed", json!(e.to_string())),
    };
    let mut actual = match render_explain_56(&batches) {
        Ok(actual) => actual,
        Err(e) => return ("format_failed", json!(e)),
    };
    if rowsort {
        actual.sort();
    }
    let outcome = match results {
        Some(expected) if &actual == expected => "exact_text",
        Some(_) => "text_mismatch",
        None => "missing_plan_error",
    };
    (
        outcome,
        json!({
            "actual":actual, "expected":results, "tables":refs,
            "input_kind":input_kind, "partitions":policy.target_partitions, "batch_size":policy.batch_size,
            "rowsort":rowsort,
            "logical_plan_only":logical_plan_only,
            "physical_plan_only":physical_plan_only,
            "first_setup_taint":taint.map(|item| item.reason)
        }),
    )
}

#[tokio::test]
async fn explain_scratch_parquet_projects_struct_field_from_verified_copy() {
    let history = generation_history(&[
        "SET datafusion.execution.target_partitions = 1",
        "COPY (SELECT column1 AS x, column2 AS s FROM VALUES (1, {k: 7}), (2, {k: 9})) \
         TO 'test_files/scratch/explain56/pair.parquet' STORED AS PARQUET",
        "CREATE EXTERNAL TABLE pairs STORED AS PARQUET \
         LOCATION 'test_files/scratch/explain56/pair.parquet'",
        "SET datafusion.explain.logical_plan_only = true",
    ]);
    let sql = "EXPLAIN SELECT x, s['k'] FROM pairs";
    let logical = [
        "logical_plan",
        r#"01)Projection: pairs.x, get_field(pairs.s, Utf8("k"))"#,
        "02)--TableScan: pairs projection=[x, s]",
    ];
    let expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: logical.into_iter().map(String::from).collect(),
    };

    // Deliberately omit the physical row until logical_plan_only takes effect.
    let (status, detail) = check_explain_56(&history[..3], sql, &expected, None, None, None).await;
    assert_eq!(status, "text_mismatch", "{detail}");
    assert_eq!(detail["input_kind"], "fixture_provider");
    let physical = "physical_plan DataSourceExec: file_groups={1 group: \
                    [[WORKSPACE_ROOT/datafusion/sqllogictest/test_files/scratch/explain56/pair.parquet]]}, \
                    projection=[x, get_field(s@1, k) as pairs.s[k]], file_type=parquet";
    assert_eq!(
        detail["actual"],
        json!([logical[0], logical[1], logical[2], physical])
    );

    let (status, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
    assert_eq!(status, "exact_text", "{detail}");
    assert_eq!(detail["input_kind"], "fixture_provider");
    assert_eq!(detail["logical_plan_only"], true);
}

#[tokio::test]
async fn explain_scratch_parquet_blocks_malformed_overwrite_and_unverified_paths() {
    let copy = "COPY (SELECT column1 AS x, column2 AS s FROM VALUES (1, {k: 7}), (2, {k: 9})) \
                TO 'test_files/scratch/explain56/pair.parquet' STORED AS PARQUET";
    let declare = "CREATE EXTERNAL TABLE pairs STORED AS PARQUET \
                   LOCATION 'test_files/scratch/explain56/pair.parquet'";
    let malformed = "COPY (SELECT 3 AS x) TO 'test_files/scratch/explain56/pair.parquet' STORED AS";
    let sibling = declare.replace("pair.parquet", "pair.parquet.other.parquet");
    let traversal = declare.replace("pair.parquet", "sub/../pair.parquet");
    let sql = "EXPLAIN SELECT x FROM pairs";
    let expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: vec!["logical_plan TableScan: pairs projection=[x]".into()],
    };
    let logical_only = "SET datafusion.explain.logical_plan_only = true";
    for statements in [
        vec![copy, malformed, declare, logical_only],
        vec![copy, &sibling, logical_only],
        vec![copy, &traversal, logical_only],
    ] {
        let history = generation_history(&statements);
        let (status, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
        assert_eq!(status, "setup_blocked", "{statements:?}: {detail}");
    }
}
