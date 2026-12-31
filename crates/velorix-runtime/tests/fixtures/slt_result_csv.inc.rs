// Result queries only. The ordinary relation scope has already checked the catalog.
// Revisit raw records: a query COPY and its expected count can be absent from
// EarlierStatement. Never dispatch the COPY, open a path, or consult FileBindings.
mod result_csv_56 {
    use super::*;
    use datafusion::sql::parser::Statement as Df;

    pub(super) fn requested(setup: &[(String, bool)]) -> bool {
        setup.iter().any(|(sql, _)| {
            matches!(explain_single_56(sql), Some(Df::CreateExternalTable(t))
                if t.file_type.eq_ignore_ascii_case("CSV")
                    && t.locations.iter().any(|p| p.starts_with("test_files/scratch/")))
        })
    }

    fn copy_count(expected: &QueryExpect<SltType>, rows: usize) -> bool {
        matches!(expected, QueryExpect::Results { types, results, label: None, .. }
            if types.as_slice() == [SltType('I')]
                && matches!(results.as_slice(), [count] if *count == rows.to_string()))
    }

    // DFParser and the product parser must agree about what is being
    // discarded. A failed parse is not evidence of a read-only statement.
    fn proven_read(sql: &str, stmt: &Statement) -> bool {
        matches!(stmt, Statement::Query(_))
            && safe_query(sql)
            && parse_one(sql).ok().as_ref() == Some(stmt)
            && !explain_prior_recursive_56(stmt)
            && session_mutation_reason(sql).is_none()
    }

    // Without an outer ORDER BY the normal inventory compares bags. That
    // cannot demonstrate which rows a file scan selected under LIMIT.
    // Only the outer sort is validated by the result path; reject nested
    // slices even when an unrelated outer ORDER BY exists.
    fn check_result(sql: &str, header: &str) -> Result<(), AdapterBlocked> {
        use datafusion::sql::sqlparser::ast::{OrderByKind, Query, Select, Visit, Visitor};
        use std::ops::ControlFlow;

        struct Slices {
            seen_root: bool,
        }
        impl Visitor for Slices {
            type Break = ();

            fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
                let nested = std::mem::replace(&mut self.seen_root, true);
                if (query.limit_clause.is_some() || query.fetch.is_some())
                    && (nested || !matches!(query.order_by.as_ref().map(|o| &o.kind),
                        Some(OrderByKind::Expressions(keys)) if !keys.is_empty()))
                {
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            }

            fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
                if select.top.is_some() {
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            }
        }

        if sql.len() > 16 * 1024 {
            return Err(blocked(sql, "scratch CSV: oversized query"));
        }
        let Some(Df::Statement(stmt)) = explain_single_56(sql) else {
            return Err(blocked(sql, "scratch CSV: expected one SELECT"));
        };
        if !proven_read(sql, &stmt) {
            return Err(blocked(sql, "scratch CSV: unverified result query"));
        }
        if stmt.visit(&mut Slices { seen_root: false }).is_break()
            || (query_has_order_by(sql) && parse_sort_mode(header, sql)? != QuerySortMode::NoSort)
        {
            return Err(blocked(sql, "scratch CSV: unverified slice or output order"));
        }
        Ok(())
    }

    fn history(prefix: &[Record<SltType>]) -> Result<Vec<EarlierStatement>, String> {
        if prefix.len() > 2048 {
            return Err("scratch CSV: prefix too long".into());
        }
        let mut bytes = 0;
        let mut fixtures = Vec::new();
        let mut live = BTreeSet::new();
        let mut writers = BTreeSet::new();
        let mut readers = BTreeSet::new();
        for record in prefix {
            let (sql, query) = match record {
                Record::Statement { sql, conditions, connection: Connection::Default,
                    retry: None, expected: StatementExpect::Ok, .. }
                    if conditions.is_empty() => (sql, None),
                Record::Query { sql, conditions, connection: Connection::Default,
                    retry: None, expected, .. }
                    if conditions.is_empty() => (sql, Some(expected)),
                Record::Comment { .. } | Record::Newline | Record::HashThreshold { .. }
                | Record::Control(Control::SortMode(_) | Control::ResultMode(_)) => continue,
                _ => return Err("scratch CSV: unsupported prefix record".into()),
            };
            if sql.len() > 16 * 1024 || bytes + sql.len() > 256 * 1024 {
                return Err("scratch CSV: prefix SQL limit".into());
            }
            bytes += sql.len();
            let statement = explain_single_56(sql).ok_or("scratch CSV: unverified statement")?;
            match statement {
                Df::CopyTo(copy) => {
                    let rows = explain_csv_copy_rows_56(sql)?;
                    if query.is_some_and(|expected| !copy_count(expected, rows))
                        || writers.len() >= 8 || !writers.insert(copy.target)
                    {
                        return Err("scratch CSV: invalid count, duplicate or excess COPY".into());
                    }
                }
                Df::CreateExternalTable(t) if query.is_none() => {
                    let [path] = t.locations.as_slice() else {
                        return Err("scratch CSV: expected one path".into());
                    };
                    let name = simple_relation_name(&t.name).ok_or("scratch CSV: invalid name")?;
                    if !live.insert(name) {
                        return Err("scratch CSV: conflicting table".into());
                    }
                    // A path that merely looks unrelated does not prove an
                    // external declaration inert. Require a verified writer.
                    if !t.file_type.eq_ignore_ascii_case("CSV") || t.columns.is_empty()
                        || !writers.contains(path) || !readers.insert(path.clone())
                    {
                        return Err("scratch CSV: missing prior COPY or ambiguous reader".into());
                    }
                }
                Df::Statement(stmt) => match stmt.as_ref() {
                    Statement::Query(_) if query.is_some() && proven_read(sql, &stmt) => continue,
                    // Only pre-export, catalog-checked local generations may
                    // be pruned. Never skip an INSERT or a later writer.
                    Statement::CreateTable(t) if writers.is_empty() && query.is_none()
                        && ordinary_create_shape_supported(t)
                        && t.query.as_ref().is_none_or(|body| {
                            proven_read(&body.to_string(), &Statement::Query(body.clone()))
                        }) => {
                        let name = simple_relation_name(&t.name).ok_or("scratch CSV: invalid table")?;
                        if !live.insert(name) {
                            return Err("scratch CSV: shadowed table".into());
                        }
                        continue;
                    }
                    Statement::Drop { names, object_type: datafusion::sql::sqlparser::ast::ObjectType::Table, .. }
                        if writers.is_empty() && query.is_none() && names.len() == 1
                            && parse_one(&format!("DROP TABLE {}", names[0])).ok().as_ref()
                                == Some(stmt.as_ref()) => {
                        let name = simple_relation_name(&names[0]).ok_or("scratch CSV: invalid DROP")?;
                        if !live.remove(&name) {
                            return Err("scratch CSV: unknown DROP".into());
                        }
                        continue;
                    }
                    // Keep the actual SET at its original position. csv_providers
                    // replays it and checks the effective options against defaults
                    // before constructing any object. Plan/display knobs are not
                    // CSV options; changed batch size, parser or type settings
                    // must not silently disappear. The result oracles separately
                    // replay the scoped settings, never the COPY statements.
                    Statement::Set(_) if query.is_none() && writers.is_empty()
                        && explain_plan_setting_56(sql) => {}
                    _ => return Err("scratch CSV: unsupported statement".into()),
                },
                Df::Explain(_) if query.is_some() && explain_read_input_56(&statement)
                    .and_then(|inner| parse_one(&inner).ok())
                    .is_some_and(|inner| !explain_prior_recursive_56(&inner)) => continue,
                _ => return Err("scratch CSV: unsupported history".into()),
            }
            fixtures.push(EarlierStatement {
                sql: sql.clone(),
                expected: StatementExpect::Ok,
                usable: true,
            });
        }
        if writers.is_empty() || writers != readers || !bounded_setup(&fixtures) {
            return Err("scratch CSV: incomplete or oversized fixture set".into());
        }
        Ok(fixtures)
    }

    async fn snapshot((name, provider): &SltCsvListing) -> Result<SltTable, String> {
        let schema = provider.schema();
        let mut types = Vec::new();
        for field in schema.fields() {
            let kind = ctas_arrow_type(field.data_type())
                .filter(|kind| kind.arrow_type() == *field.data_type())
                .ok_or("scratch CSV: unsupported physical column")?;
            types.push(kind);
        }
        let ctx = SessionContext::new();
        let plan = provider.scan(&ctx.state(), None, &[], None).await.map_err(|e| e.to_string())?;
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await.map_err(|e| e.to_string())?;
        Ok(SltTable {
            name: name.clone(),
            columns: schema.fields().iter().map(|f| f.name().clone()).collect(),
            nullable: schema.fields().iter().map(|f| f.is_nullable()).collect(),
            types,
            // Keep Date32 as epoch days, not rendered result strings.
            rows: decode_slt_rows(&batches, RowPurpose::Fixture)?,
            external: true,
        })
    }

    pub(super) async fn adapt(
        blocks: &[SlTBlock],
        prefix: &[Record<SltType>],
        providers: &mut Vec<SltCsvListing>,
    ) -> Result<AdaptedCase, AdapterBlocked> {
        providers.clear();
        let Some((SlTBlock::TypedQuery { sql, header, .. }, setup)) = blocks.split_last() else {
            return Err(blocked("", "scratch CSV: expected result query"));
        };
        check_result(sql, header)?;
        let fail = |reason: String| blocked(sql, &reason);
        let mut declarations = Vec::new();
        for block in setup {
            let SlTBlock::Statement { sql: ddl, header } = block else {
                return Err(blocked(sql, "scratch CSV: unsupported setup"));
            };
            if header != "statement ok" || !is_external_setup(ddl) {
                return Err(blocked(sql, "scratch CSV: mixed setup"));
            }
            declarations.push(ddl.clone());
        }
        let fixtures = history(prefix).map_err(fail)?;
        // Validates exact path/format/options, literal bounds, schema and
        // a full reader round trip (including NULLs, order and duplicates).
        let listings = pinned_explain_56::csv_providers(&fixtures, &declarations)
            .await.map_err(fail)?;
        if listings.len() != declarations.len() || listings.is_empty() {
            return Err(blocked(sql, "scratch CSV: incomplete listing set"));
        }
        let mut prepared = BTreeMap::new();
        for (ddl, listing) in declarations.into_iter().zip(&listings) {
            prepared.insert(ddl, snapshot(listing).await.map_err(fail)?);
        }
        let mut case = adapt_blocks_with_prepared_ctas(blocks, None, &prepared)?;
        if required_slt_tables(&case.query_sql, &case.tables)?.is_empty() {
            return Err(blocked(sql, "scratch CSV: result must read a listing"));
        }
        // Direct callers also need the checked settings. The inventory
        // replaces this with its scoped oracle setup, not an appended copy.
        case.setup_sql.splice(
            ..0,
            fixtures.iter().take_while(|f| explain_plan_setting_56(&f.sql)).map(|f| f.sql.clone()),
        );
        *providers = listings;
        Ok(case)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        const COPY: &str = "COPY (VALUES (3), (1), (1), (2)) \
            TO 'test_files/scratch/results/items.csv' STORED AS CSV";
        const DDL: &str = "CREATE EXTERNAL TABLE items (n BIGINT) STORED AS CSV \
            LOCATION 'test_files/scratch/results/items.csv'";
        const SELECT: &str = "SELECT n FROM items ORDER BY n";

        fn records(script: &str) -> Vec<Record<SltType>> {
            sqllogictest::parse::<SltType>(script).unwrap()
        }

        fn prefix() -> String {
            format!("query I\n{COPY}\n----\n4\n\nstatement ok\n{DDL}\n\n")
        }

        async fn prepare(
            script: &str,
            ddl: &str,
            providers: &mut Vec<SltCsvListing>,
        ) -> Result<AdaptedCase, AdapterBlocked> {
            let blocks = [
                SlTBlock::Statement {
                    header: "statement ok".into(),
                    sql: ddl.into(),
                },
                SlTBlock::TypedQuery {
                    header: "query I nosort".into(),
                    sql: SELECT.into(),
                    expected: Vec::new(),
                    raw_expected: Vec::new(),
                },
            ];
            adapt(&blocks, &records(script), providers).await
        }

        #[tokio::test]
        async fn listing_oracle_and_native_read_the_original_rows() {
            let mut providers = Vec::new();
            let case = prepare(&prefix(), DDL, &mut providers).await.unwrap();
            let attempts = NativeAttempts::default();
            let oracle = SessionContext::new();
            let rows = execute_native_case_with_sources(&case, oracle.clone(), &attempts, &providers)
                .await
                .unwrap();
            assert!(attempts.native.get() && attempts.admission.get() && attempts.execution.get());
            assert_eq!(rows, [1, 1, 2, 3].map(|n| vec![SltValue::Integer(n)]));
            let table = oracle.table_provider("items").await.unwrap();
            assert!(Arc::ptr_eq(&table, &providers[0].1));
            let plan = table.scan(&oracle.state(), None, &[], None).await.unwrap();
            let display = datafusion::physical_plan::displayable(plan.as_ref()).one_line().to_string();
            for token in ["DataSourceExec", "test_files/scratch/results/items.csv"] {
                assert!(display.contains(token), "{display}");
            }
        }

        #[tokio::test]
        async fn dates_remain_physical_on_native_input() {
            use arrow::array::{Array, Date32Array};
            let ddl = DDL.replace("n BIGINT", "n BIGINT, d DATE");
            let script = prefix().replace(DDL, &ddl).replace(
                "(3), (1), (1), (2)",
                "(3, '1969-12-31'), (1, NULL), (1, '1970-01-01'), (2, '1970-01-02')",
            );
            let case = prepare(&script, &ddl, &mut Vec::new()).await.unwrap();
            let batch = slt_source_batch(&case.tables[0]);
            let dates = batch.column(1).as_any().downcast_ref::<Date32Array>().unwrap();
            assert_eq!(dates.len(), 4);
            assert_eq!(dates.value(0), -1);
            assert!(dates.is_null(1));
            assert_eq!(dates.value(2), 0);
            assert_eq!(dates.value(3), 1);
        }

        #[tokio::test]
        async fn raw_copy_count_and_order_gate_inventory_credit() {
            // STORED AS is DF syntax: the COPY need not be in EarlierStatement.
            let fixture = format!(
                "{}query I\n{SELECT}\n----\n1\n1\n2\n3\n\nquery I\n{SELECT}\n----\n3\n2\n1\n1\n",
                prefix()
            );
            let rows = ordered_dag_records(&fixture, 1).await;
            assert_eq!(rows.len(), 3, "{rows:?}");
            assert_eq!(rows[0]["outcome"], "adapter_blocked");
            assert_eq!(rows[0]["native_attempted"], false);
            assert_eq!(rows[1]["outcome"], "isolated_pass", "{rows:?}");
            assert_eq!(rows[1]["selection_path"], "isolated_relation_scope");
            assert_eq!(rows[1]["in_memory_csv_tables"], json!(["items"]));
            assert!(rows[1]["fixture_manifest"].is_null());
            assert_eq!(rows[2]["outcome"], "failed", "{rows:?}");
            assert!(rows[2]["detail"].as_str().unwrap().starts_with("official_expectation_mismatch:"));
            for row in &rows[1..] {
                assert_eq!(row["native_admission_attempted"], true);
                assert_eq!(row["native_query_execution_attempted"], true);
            }

            let wrong = fixture.replacen("----\n4\n", "----\n3\n", 1);
            let blocked = ordered_dag_records(&wrong, 0).await;
            assert_eq!(blocked.len(), 3);
            for row in &blocked[1..] {
                assert_eq!(row["outcome"], "adapter_blocked", "{row}");
                assert!(row["detail"].as_str().unwrap().contains("invalid count"), "{row}");
                assert_eq!(row["native_attempted"], false);
                assert_eq!(row["native_admission_attempted"], false);
                assert_eq!(row["native_query_execution_attempted"], false);
            }
        }

        #[test]
        fn pruned_records_require_positive_read_proof() {
            let benign = "statement ok\nCREATE TABLE spare (id BIGINT)\n\n\
                query I\nSELECT 1\n----\n1\n\nquery TT\nEXPLAIN SELECT 1\n----\nx y\n\n\
                statement ok\nDROP TABLE spare\n\n";
            assert!(history(&records(&format!("{benign}{}", prefix()))).is_ok());
            for prior in [
                "query I\nSELECT (SELECT unknown_function(1))\n----\n1",
                "query I\nWITH q AS (SELECT random()) SELECT * FROM q\n----\n1",
                "query I\nSELECT 1 INTO hidden\n----\n1",
                "query I\nSELECT 1; SELECT 2\n----\n1",
                "query TT\nEXPLAIN ANALYZE SELECT 1\n----\nx y",
                "query TT\nEXPLAIN COPY (VALUES (1)) TO 'test_files/scratch/other.csv'\n----\nx y",
                "query TT\nEXPLAIN SELECT (SELECT unknown_function())\n----\nx y",
                "statement ok\nCREATE TABLE spare AS SELECT (SELECT unknown_function())",
                "statement ok\nCREATE TABLE spare (id BIGINT DEFAULT unknown_function())",
                "statement ok\nCREATE TABLE spare (id BIGINT)\n\nstatement ok\nDROP TABLE spare CASCADE",
                "statement ok\nCREATE EXTERNAL TABLE spare STORED AS CSV LOCATION 'other.csv'",
                "statement ok\nSET datafusion.sql_parser.default_null_ordering = nulls_first",
                "statement ok\nSET datafusion.catalog.has_header = false",
                "statement ok\nDELETE FROM items",
                "skipif Other\nstatement ok\nCREATE TABLE spare (id BIGINT)",
                "connection other",
            ] {
                let script = format!("{prior}\n\n{}", prefix());
                assert!(history(&records(&script)).is_err(), "{prior}");
            }
        }

        #[tokio::test]
        async fn settings_are_checked_at_construction_and_invalid_inputs_leave_no_listing() {
            let setting = "SET datafusion.execution.target_partitions = 1";
            let script = format!("statement ok\n{setting}\n\n{}", prefix());
            let fixtures = history(&records(&script)).unwrap();
            assert_eq!(fixtures[0].sql, setting);
            let mut providers = Vec::new();
            let case = prepare(&script, DDL, &mut providers).await.unwrap();
            assert_eq!(case.setup_sql, [setting, DDL]);
            assert_eq!(providers.len(), 1);
            let incompatible = script.replace(setting, "SET datafusion.execution.batch_size = 2");
            let error = prepare(&incompatible, DDL, &mut providers).await.unwrap_err();
            assert!(error.reason.contains("unsupported session setting"), "{error:?}");
            assert!(providers.is_empty());

            for input in [
                format!("statement ok\n{DDL}\n\n"),
                format!("statement ok\n{DDL}\n\nstatement ok\n{COPY}\n\n"),
                format!("{}statement ok\n{COPY}\n\n", prefix()),
                format!("{}statement ok\n{DDL}\n\n", prefix()),
                format!("{}statement ok\n{setting}\n\n", prefix()),
                prefix().replace("query I", "query I rowsort label-count"),
                prefix().replace("query I", "query T"),
                prefix().replace("results/items.csv", "../items.csv"),
                prefix().replace(COPY, &format!("{COPY} OPTIONS ('format.has_header' false)")),
                prefix().replace("(3), (1)", "(3), (abs(1))"),
                prefix().replace("results/items.csv", "results/items.csv?x"),
            ] {
                assert!(prepare(&input, DDL, &mut providers).await.is_err(), "{input}");
                assert!(providers.is_empty());
            }
        }

        #[test]
        fn producer_bounds_are_checked_before_scanning() {
            let rows = vec!["(1)"; 65].join(", ");
            let wide = vec!["1"; 17].join(", ");
            for values in [rows, format!("({wide})")] {
                let sql = format!("COPY (VALUES {values}) TO 'test_files/scratch/results/items.csv'");
                let script = format!("statement ok\n{sql}\n\nstatement ok\n{DDL}\n\n");
                assert!(history(&records(&script)).is_err());
            }
            let oversized = format!("query I\nSELECT 1 /*{}*/\n----\n1\n\n{}", "x".repeat(16 * 1024), prefix());
            assert!(history(&records(&oversized)).is_err());
        }

        #[test]
        fn limit_must_keep_a_verifiable_outer_order() {
            let header = "query I nosort";
            check_result("SELECT n FROM items ORDER BY n LIMIT 2", header).unwrap();
            for sql in [
                "SELECT n FROM items LIMIT 2",
                "SELECT n FROM items OFFSET 1",
                "SELECT n FROM items FETCH FIRST 2 ROWS ONLY",
                "SELECT n FROM (SELECT n FROM items LIMIT 2) t ORDER BY n",
                "WITH t AS (SELECT n FROM items ORDER BY n LIMIT 2) SELECT n FROM t ORDER BY n",
                "SELECT n FROM items WHERE n IN (SELECT n FROM items LIMIT 1) ORDER BY n",
            ] {
                assert!(check_result(sql, header).is_err(), "{sql}");
            }
            assert!(check_result("SELECT n FROM items ORDER BY n LIMIT 2", "query I rowsort").is_err());
        }
    }
}
