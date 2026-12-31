// Plan-only prefix proof. History ends immediately before this CREATE.
// Never execute the derived DDL or publish a provider to the native catalog.
async fn explain_derived_table_56(history: &[EarlierStatement], sql: &str) -> Option<String> {
    explain_derived_56::verify(history, sql).await
}

mod explain_derived_56 {
    use super::*;
    use arrow::compute::{cast, concat_batches};
    use datafusion::{
        logical_expr::LogicalPlan,
        prelude::SessionConfig,
        sql::{
            parser::Statement as Df,
            sqlparser::ast::{
                FunctionArg, FunctionArgExpr, FunctionArguments, Ident, Query, Set, TableFactor,
            },
        },
    };

    struct Column {
        input: String,
        output: String,
        cast: Option<DataType>,
    }

    enum Shape {
        DoubleCsv,
        Project(Vec<Column>),
    }

    include!("slt_explain_physical.inc.rs");

    fn plain(id: &Ident) -> Option<String> {
        (id.quote_style.is_none() && scratch_component_56(&id.value))
            .then(|| id.value.to_ascii_lowercase())
    }

    // Construct only the whitelist model, not executable SQL. Comparing the
    // entire statement below rejects function modifiers, joins, CTEs, extra
    // set arms, explicit target columns and every unmodeled CREATE option.
    fn projection(item: &SelectItem) -> Option<(String, Column)> {
        if let SelectItem::UnnamedExpr(Expr::Identifier(id)) = item {
            let input = plain(id)?;
            return Some((
                id.to_string(),
                Column {
                    output: input.clone(),
                    input,
                    cast: None,
                },
            ));
        }
        let SelectItem::ExprWithAlias {
            expr: Expr::Function(f),
            alias,
        } = item
        else {
            return None;
        };
        if simple_relation_name(&f.name)? != "arrow_cast" {
            return None;
        }
        let FunctionArguments::List(args) = &f.args else {
            return None;
        };
        let [
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(id))),
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))),
        ] = args.args.as_slice()
        else {
            return None;
        };
        let SqlValue::SingleQuotedString(target) = &value.value else {
            return None;
        };
        let ty = match target.as_str() {
            "Date32" => DataType::Date32,
            "Date64" => DataType::Date64,
            "Dictionary(Int32, Utf8)" => {
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
            }
            _ => return None,
        };
        let column = Column {
            input: plain(id)?,
            output: plain(alias)?,
            cast: Some(ty),
        };
        Some((format!("{}({id}, '{target}') AS {alias}", f.name), column))
    }

    fn shape(stmt: &Statement, query: &Query) -> Option<(String, Shape)> {
        let Statement::CreateTable(table) = stmt else {
            return None;
        };
        let (body, union) = match query.body.as_ref() {
            SetExpr::SetOperation { left, .. } => (left.as_ref(), true),
            body => (body, false),
        };
        let SetExpr::Select(select) = body else {
            return None;
        };
        let TableFactor::Table { name, .. } = &select.from.first()?.relation else {
            return None;
        };
        let source = simple_relation_name(name)?;
        let (model, shape) = if union {
            (
                format!("SELECT * FROM {name} UNION ALL SELECT * FROM {name}"),
                Shape::DoubleCsv,
            )
        } else {
            if !(1..=16).contains(&select.projection.len()) {
                return None;
            }
            let mut names = BTreeSet::new();
            let mut fields = Vec::new();
            let mut columns = Vec::new();
            for item in &select.projection {
                let (field, column) = projection(item)?;
                if !names.insert(column.output.clone()) {
                    return None;
                }
                fields.push(field);
                columns.push(column);
            }
            if !columns.iter().any(|c| c.cast.is_some()) {
                return None;
            }
            (
                format!("SELECT {} FROM {name}", fields.join(", ")),
                Shape::Project(columns),
            )
        };
        let model = parse_one(&format!("CREATE TABLE {} AS {model}", table.name)).ok()?;
        (model == *stmt).then_some((source, shape))
    }

    // Require a unique live declaration. Do not infer provenance from a name
    // mentioned in an INSERT, a dropped generation or a path substring.
    fn source_sql<'a>(
        prefix: &'a [EarlierStatement],
        source: &str,
        target: &str,
    ) -> Option<&'a EarlierStatement> {
        let mut found = None;
        for item in prefix {
            let name = match explain_single_56(&item.sql)? {
                Df::CreateExternalTable(table) => simple_relation_name(&table.name)?,
                Df::Statement(stmt) => match stmt.as_ref() {
                    Statement::CreateTable(table) => simple_relation_name(&table.name)?,
                    // Never replay parser, coercion, time-zone or CSV settings
                    // as though the private session had its default semantics.
                    Statement::Set(Set::SingleAssignment {
                        scope: None,
                        hivevar: false,
                        variable,
                        values,
                        ..
                    }) if matches!(values.as_slice(), [Expr::Value(_) | Expr::Identifier(_)])
                        && matches!(
                            variable.to_string().to_ascii_lowercase().as_str(),
                            "datafusion.explain.format"
                                | "datafusion.explain.logical_plan_only"
                                | "datafusion.explain.physical_plan_only"
                                | "datafusion.execution.target_partitions"
                        ) =>
                    {
                        continue;
                    }
                    _ => return None,
                },
                Df::CopyTo(_) => continue,
                _ => return None,
            };
            if name == target || (name == source && found.replace(item).is_some()) {
                return None;
            }
        }
        found
    }

    async fn input(
        ctx: &SessionContext,
        prefix: &[EarlierStatement],
        source: &str,
        ddl: &EarlierStatement,
        shape: &Shape,
    ) -> Option<RecordBatch> {
        let (tables, expected) = match (shape, explain_single_56(&ddl.sql)?) {
            (Shape::DoubleCsv, Df::CreateExternalTable(table))
                if table.file_type.eq_ignore_ascii_case("CSV")
                    && matches!(table.locations.as_slice(), [p] if p.starts_with("test_files/scratch/")) =>
            {
                // Resolves COPY provenance and actually decodes the sealed
                // bytes, comparing the declared reader's rows with VALUES.
                let tables = explain_scratch_providers_56(prefix, std::slice::from_ref(&ddl.sql))
                    .await
                    .ok()?;
                (tables, None)
            }
            (Shape::Project(_), Df::Statement(stmt)) => {
                let Statement::CreateTable(table) = stmt.as_ref() else {
                    return None;
                };
                let query = table.query.as_deref()?;
                let SetExpr::Values(values) = query.body.as_ref() else {
                    return None;
                };
                let rows = values.rows.len();
                if !(1..=64).contains(&rows)
                    || !(1..=16).contains(&table.columns.len())
                    || !ordinary_create_shape_supported(table)
                    || !bare_values_query(query)
                    || !ctas_values_are_literals(&query.body)
                {
                    return None;
                }
                // The catalog independently checks all cells, columns and
                // the memory-only DDL plan before producing typed rows.
                let tables = explain_catalog_56::providers(
                    vec![Df::Statement(stmt)],
                    &[ctx.state().config().batch_size()],
                )
                .await
                .ok()?;
                (tables, Some(rows))
            }
            _ => return None,
        };
        let [(name, provider)] = tables.as_slice() else {
            return None;
        };
        if name != source || !(1..=16).contains(&provider.schema().fields().len()) {
            return None;
        }
        let batches = ctx
            .read_table(provider.clone())
            .ok()?
            .collect()
            .await
            .ok()?;
        let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        if !(1..=64).contains(&rows) || expected.is_some_and(|n| n != rows) {
            return None;
        }
        decode_slt_rows(&batches, RowPurpose::Fixture).ok()?;
        concat_batches(&provider.schema(), &batches).ok()
    }

    fn declared_projection_input(column: &Column, ty: &DataType) -> bool {
        matches!(
            (column.cast.as_ref(), ty),
            (None, _)
                | (Some(DataType::Date32), DataType::Int32)
                | (Some(DataType::Date64), DataType::Int64)
                | (Some(DataType::Dictionary(..)), DataType::Utf8 | DataType::Utf8View)
        )
    }

    // Check physical types as well as values. Undo only lossless conversions:
    // dates retain their original epoch units and dictionary keys are decoded
    // before comparison, including nulls and duplicate strings.
    fn projection_matches(
        columns: &[Column],
        input: &RecordBatch,
        out: &RecordBatch,
    ) -> Option<()> {
        if out.num_columns() != columns.len() || out.num_rows() != input.num_rows() {
            return None;
        }
        for (i, column) in columns.iter().enumerate() {
            let src = input.column_by_name(&column.input)?;
            let dst = out.column(i);
            if out.schema().field(i).name() != &column.output
                || dst.data_type() != column.cast.as_ref().unwrap_or(src.data_type())
            {
                return None;
            }
            let equal = match (column.cast.as_ref(), src.data_type()) {
                (None, _) => dst.to_data() == src.to_data(),
                (Some(DataType::Date32), DataType::Int32)
                | (Some(DataType::Date64 | DataType::Timestamp(_, None)), DataType::Int64)
                | (Some(DataType::Float16 | DataType::Float32 | DataType::Float64), DataType::Float64) => {
                    cast(dst, src.data_type()).ok()?.to_data() == src.to_data()
                }
                (Some(DataType::Date32 | DataType::Date64), DataType::Utf8 | DataType::Utf8View) => {
                    // Only canonical dates survive the round trip. A typed
                    // DATE widened to Date64 must also be exactly midnight.
                    let days = cast(dst, &DataType::Date32).ok()?;
                    cast(&days, dst.data_type()).ok()?.to_data() == dst.to_data()
                        && cast(&days, &DataType::Utf8).ok()?.to_data()
                            == cast(src, &DataType::Utf8).ok()?.to_data()
                }
                (Some(DataType::Dictionary(..)), DataType::Utf8 | DataType::Utf8View) => {
                    cast(dst, &DataType::Utf8).ok()?.to_data()
                        == cast(src, &DataType::Utf8).ok()?.to_data()
                }
                _ => false,
            };
            if !equal {
                return None;
            }
        }
        Some(())
    }

    pub(super) async fn verify(prefix: &[EarlierStatement], sql: &str) -> Option<String> {
        if sql.len() > 16 * 1024
            || !bounded_setup(prefix)
            || prefix.iter().any(|item| {
                !item.usable || item.expected != StatementExpect::Ok || item.sql.len() > 16 * 1024
            })
        {
            return None;
        }
        let Df::Statement(stmt) = explain_single_56(sql)? else {
            return None;
        };
        let Statement::CreateTable(table) = stmt.as_ref() else {
            return None;
        };
        let target = simple_relation_name(&table.name)?;
        let query = table.query.as_ref()?;
        let (source, shape) = shape(&stmt, query)?;
        let ddl = source_sql(prefix, &source, &target)?;
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        let batch = input(&ctx, prefix, &source, ddl, &shape).await?;
        if let Shape::Project(columns) = &shape {
            for col in columns {
                let ty = batch.column_by_name(&col.input)?.data_type();
                if !declared_projection_input(col, ty) {
                    return None;
                }
            }
        }
        if ctx.register_batch(&source, batch.clone()).ok()?.is_some() {
            return None;
        }
        let plan = ctx
            .state()
            .statement_to_plan(Df::Statement(Box::new(Statement::Query(query.clone()))))
            .await
            .ok()?;
        if !matches!(
            (&shape, &plan),
            (Shape::DoubleCsv, LogicalPlan::Union(_))
                | (Shape::Project(_), LogicalPlan::Projection(_))
        ) {
            return None;
        }
        let actual = ctx
            .execute_logical_plan(plan)
            .await
            .ok()?
            .collect()
            .await
            .ok()?;
        match shape {
            Shape::DoubleCsv => {
                if actual
                    .iter()
                    .any(|b| b.schema().fields() != batch.schema().fields())
                    || actual.iter().map(RecordBatch::num_rows).sum::<usize>()
                        != 2 * batch.num_rows()
                {
                    return None;
                }
                let mut expected = read_slt_rows(&[batch]).ok()?;
                expected.extend_from_within(..);
                if !ctas_typed_bags_match(&read_slt_rows(&actual).ok()?, &expected) {
                    return None;
                }
            }
            Shape::Project(columns) => {
                let out = concat_batches(&actual.first()?.schema(), &actual).ok()?;
                projection_matches(&columns, &batch, &out)?;
            }
        }
        Some(target)
    }
}

#[cfg(test)]
mod explain_derived_tests_56 {
    use super::*;

    const FORMAT: &str = r#"SET datafusion.explain.format = "tree";"#;
    const COPY: &str = "COPY (VALUES (1, 'a'), (1, 'a'), (NULL, 'b')) \
        TO 'test_files/scratch/demo/derived.csv'";
    const CSV: &str = "CREATE EXTERNAL TABLE src (id INT, s TEXT) STORED AS CSV \
        LOCATION 'test_files/scratch/demo/derived.csv'";
    const UNION: &str = "CREATE TABLE twice AS SELECT * FROM src UNION ALL SELECT * FROM src";
    const TYPED: &str = "CREATE TABLE src (d INT, ms BIGINT, v DECIMAL(5,2), s VARCHAR) AS VALUES \
        (1, 86400000, 1.23, 'abc'), (2, 172800000, 456.00, 'def'), \
        (NULL, 259200000, 789.000, 'ghi'), (3, NULL, -123.12, 'jkl')";
    const PROJECT: &str = "CREATE TABLE dates AS SELECT arrow_cast(d, 'Date32') AS d, \
        arrow_cast(ms, 'Date64') AS ms, v, arrow_cast(s, 'Dictionary(Int32, Utf8)') AS s FROM src";

    const INLINE: &str = "CREATE TABLE days AS SELECT c.id, arrow_cast(c.day_text, 'Date32') AS d, \
        arrow_cast(c.ticks, 'Date64') AS ms FROM (VALUES \
        (1, '2025-01-01', 1735732800000), (2, '1969-12-31', -43200000), \
        (2, '1969-12-31', -43200000), (3, NULL, NULL)) AS c(id, day_text, ticks)";
    const EPOCH: &str = "CREATE TABLE clocks AS SELECT arrow_cast(0, 'Timestamp(ns)') AS nanos, \
        arrow_cast(-123, 'Timestamp(ms)') AS millis";

    #[tokio::test]
    async fn physical_catalog_checks_identifier_mode_at_write_and_final_read() {
        let disable = "SET datafusion.sql_parser.enable_ident_normalization = false";
        let reset = "RESET datafusion.sql_parser.enable_ident_normalization";
        let inner = "SELECT NANOS FROM clocks";
        let sql = "EXPLAIN SELECT NANOS FROM clocks";
        let reason = "explain_provider_identifier_normalization_unsupported";

        // Keep the relation spelling identical: only the column changes case.
        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(4),
        );
        for step in [EPOCH, disable] {
            ctx.sql(step).await.unwrap().collect().await.unwrap();
        }
        assert!(ctx.sql(inner).await.is_err());
        ctx.sql(reset).await.unwrap().collect().await.unwrap();
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let expected = QueryExpect::Results {
            types: vec![SltType('T'), SltType('T')],
            sort_mode: None,
            result_mode: None,
            label: None,
            results: render_explain_56(&batches).unwrap(),
        };
        for steps in [vec![EPOCH, disable], vec![disable, EPOCH, reset]] {
            let history = generation_history(&steps);
            assert_eq!(ExplainScope56::capture(&history, inner).await.err().as_deref(), Some(reason));
            let (status, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
            assert_eq!(status, "setup_blocked", "{steps:?}: {detail}");
            assert_eq!(detail, reason);
        }

        // Also exercise provider replay independently of the scope guard.
        let size = ctx.state().config().batch_size();
        let setup = [EPOCH.to_owned()];
        let oracle = [EPOCH, disable].map(String::from);
        let blocked = keyed_providers_at_writes(&setup, &[size], &oracle).await;
        assert_eq!(blocked.err().as_deref(), Some(reason));

        let history = generation_history(&[EPOCH, disable, reset]);
        let (status, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
        assert_eq!(status, "exact_text", "{detail}");
        assert_eq!(detail["input_kind"], "physical_fixture");
    }

    #[tokio::test]
    async fn physical_catalog_matches_original_df56_projections_and_join() {
        let small = "SET datafusion.execution.batch_size = 2";
        let reset = "RESET datafusion.execution.batch_size";
        let one = "SET datafusion.execution.target_partitions = 1";
        let two = "SET datafusion.execution.target_partitions = 2";
        let date_filter = "EXPLAIN SELECT id FROM days WHERE arrow_cast(d, 'Date64') = arrow_cast(-86400000, 'Date64')";
        let other = TYPED.replace("src", "other_src").replace("5,2", "10,2");
        let second = PROJECT.replace("dates", "other_dates").replace("src", "other_src");
        for (steps, sql) in [
            (vec![INLINE], date_filter),
            (vec![small, INLINE, reset], date_filter),
            (vec![one, small, INLINE, reset, two], date_filter),
            (
                vec![two, "SET datafusion.execution.batch_size = 1", INLINE, reset, one],
                date_filter,
            ),
            (
                vec![EPOCH],
                "EXPLAIN SELECT * FROM clocks WHERE CAST(nanos AS TIMESTAMP(3)) > arrow_cast(1000, 'Timestamp(ms)')",
            ),
            (
                vec![TYPED, PROJECT, &other, &second, small],
                "EXPLAIN SELECT * FROM dates a JOIN other_dates b ON a.ms = b.ms",
            ),
            (
                vec![one, TYPED, PROJECT, &other, &second, two, small],
                "EXPLAIN SELECT * FROM dates a JOIN other_dates b ON a.ms = b.ms",
            ),
        ] {
            let ctx = SessionContext::new_with_config(
                datafusion::prelude::SessionConfig::new().with_target_partitions(4),
            );
            for step in &steps {
                ctx.sql(step).await.unwrap().collect().await.unwrap();
            }
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            let expected = QueryExpect::Results {
                types: vec![SltType('T'), SltType('T')],
                sort_mode: None,
                result_mode: None,
                label: None,
                results: render_explain_56(&batches).unwrap(),
            };
            let history = generation_history(&steps);
            let (status, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
            assert_eq!(status, "exact_text", "{sql}: {detail}");
            assert_eq!(detail["input_kind"], "physical_fixture", "{sql}: {detail}");
        }
    }

    #[tokio::test]
    async fn physical_catalog_retains_subday_ticks_nulls_and_units() {
        use arrow::{array::Date64Array, datatypes::TimeUnit};
        let floats = "CREATE TABLE weights AS SELECT label, arrow_cast(x, 'Float16') AS small, \
            arrow_cast(x, 'Float32') AS medium, arrow_cast(x, 'Float64') AS large \
            FROM (VALUES ('a', 11.0), ('b', 7.0), ('c', NULL)) AS v(label, x)";
        let typed = "CREATE TABLE calendar AS SELECT arrow_cast(DATE '2024-05-01', 'Date64') AS d, \
            arrow_cast(1700000000, 'Timestamp(Second, None)') AS seconds";
        let setup = [INLINE, EPOCH, typed, floats].map(String::from);
        // This raw row-order check requires a serial scan, unlike the plan
        // comparisons above which exercise DF56's parallel write behavior.
        let oracle = [
            "SET datafusion.execution.target_partitions = 1",
            "SET datafusion.execution.batch_size = 2",
            INLINE,
            "SET datafusion.execution.batch_size = 4",
            EPOCH,
            typed,
            floats,
        ].map(String::from);
        let (kind, tables) = keyed_providers_at_writes(&setup, &[2, 4, 4, 4], &oracle)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(kind, "physical_fixture");
        let provider = |name: &str| tables.iter().find(|(n, _)| n == name).unwrap().1.clone();
        let days = provider("days");
        assert_eq!(days.schema().field(1).data_type(), &DataType::Date32);
        let batches = SessionContext::new().read_table(days).unwrap().collect().await.unwrap();
        let ticks = batches.iter().flat_map(|batch| {
            batch.column(2).as_any().downcast_ref::<Date64Array>().unwrap().iter()
        }).collect::<Vec<_>>();
        assert_eq!(ticks, [Some(1735732800000), Some(-43200000), Some(-43200000), None]);
        for (name, index, ty) in [
            ("clocks", 0, DataType::Timestamp(TimeUnit::Nanosecond, None)),
            ("clocks", 1, DataType::Timestamp(TimeUnit::Millisecond, None)),
            ("calendar", 0, DataType::Date64),
            ("calendar", 1, DataType::Timestamp(TimeUnit::Second, None)),
            ("weights", 1, DataType::Float16),
            ("weights", 2, DataType::Float32),
            ("weights", 3, DataType::Float64),
        ] {
            assert_eq!(provider(name).schema().field(index).data_type(), &ty);
        }
    }

    #[tokio::test]
    async fn physical_catalog_refuses_unverified_sources_and_cast_neighbors() {
        let oversized = vec!["(0)"; 65].join(", ");
        for ddl in [
            format!("CREATE TABLE t AS SELECT arrow_cast(x, 'Date64') AS d FROM (VALUES {oversized}) AS v(x)"),
            "CREATE TABLE t AS SELECT arrow_cast(x, 'Date64') AS d FROM read_csv('local.csv')".into(),
            INLINE.replace("c.id,", "random() AS x,"),
            INLINE.replace("c.ticks,", "DISTINCT c.ticks,"),
            INLINE.replace("c.ticks,", "other.ticks,"),
            INLINE.replace("AS ms", "AS id"),
            INLINE.replace("1735732800000", "(SELECT 1)"),
            INLINE.replace("1735732800000", "random()"),
            INLINE.replace("day_text, ticks)", "day_text, day_text)"),
            format!("{INLINE} LIMIT 1"),
            EPOCH.replace("arrow_cast(0", "arrow_cast(random()"),
            EPOCH.replace("arrow_cast(0", "other.arrow_cast(0"),
            EPOCH.replace("Timestamp(ns)", "Timestamp(Nanosecond, Some(\"UTC\"))"),
            format!("{EPOCH} FROM unknown"),
            format!("{EPOCH} WHERE false"),
            format!("{EPOCH} UNION ALL SELECT 1, 2"),
        ] {
            let providers = explain_keyed_catalog_56(std::slice::from_ref(&ddl)).await.unwrap();
            assert!(providers.is_none(), "{ddl}");
        }
        for steps in [
            vec![PROJECT, TYPED],
            vec![TYPED, TYPED, PROJECT],
            vec![TYPED, "INSERT INTO src VALUES (1, 0, 1, 'x')", PROJECT],
            vec![TYPED, "DROP TABLE src", PROJECT],
            vec![INLINE, "INSERT INTO days VALUES (4, NULL, NULL)"],
        ] {
            let setup = steps.iter().map(|s| s.to_string()).collect::<Vec<_>>();
            assert!(explain_keyed_catalog_56(&setup).await.unwrap().is_none(), "{steps:?}");
        }
        let rounded = "CREATE TABLE t AS SELECT arrow_cast(x, 'Float16') AS f \
            FROM (VALUES (1.1)) AS v(x)";
        assert!(explain_keyed_catalog_56(&[rounded.into()]).await.is_err());
        let setup = [INLINE.to_owned()];
        assert!(keyed_providers_at_writes(&setup, &[2], &setup).await.is_err());
        assert!(keyed_providers_at_writes(&setup, &[2], &[]).await.is_err());
        assert!(explain_keyed_catalog_56(&[format!("{EPOCH}; DROP TABLE clocks")]).await.is_err());
    }

    #[tokio::test]
    async fn derived_copy_history_verifies_both_decimal_widths_and_encoded_values() {
        let other = "CREATE TABLE src (d INT, ms BIGINT, v DECIMAL(10,2), s VARCHAR) AS VALUES \
            (1, 86400000, -123.12, 'abc'), (NULL, NULL, 100000.00, 'abcdefg'), \
            (NULL, 259200000, 0.00, 'qwerty'), (3, NULL, 789.000, 'qwe')";
        for ddl in [TYPED, other] {
            let history = generation_history(&[FORMAT, ddl]);
            assert_eq!(
                explain_derived_table_56(&history, PROJECT).await.as_deref(),
                Some("dates")
            );
        }
        let history =
            generation_history(&["CREATE TABLE words (w TEXT) AS VALUES ('abc'), (NULL), ('abc')"]);
        let sql = "CREATE TABLE encoded AS SELECT \
            arrow_cast(w, 'Dictionary(Int32, Utf8)') AS label FROM words";
        assert_eq!(
            explain_derived_table_56(&history, sql).await.as_deref(),
            Some("encoded")
        );
    }

    #[tokio::test]
    async fn derived_copy_history_keeps_typed_and_csv_sources_distinct() {
        let mut history = generation_history(&[
            FORMAT,
            "COPY (VALUES (1, 'foo', 1, '2023-01-01'), (2, 'bar', 2, '2023-01-02'), \
             (3, 'baz', 3, '2023-01-03')) TO 'test_files/scratch/demo/events.csv'",
            "CREATE EXTERNAL TABLE events (id INT, label TEXT, n BIGINT, day_col DATE) \
             STORED AS CSV LOCATION 'test_files/scratch/demo/events.csv'",
            "COPY (SELECT * FROM events) TO 'test_files/scratch/demo/other.parquet'",
            "CREATE EXTERNAL TABLE other STORED AS PARQUET \
             LOCATION 'test_files/scratch/demo/other.parquet'",
            TYPED,
        ]);
        assert_eq!(
            explain_derived_table_56(&history, PROJECT).await.as_deref(),
            Some("dates")
        );
        history.extend(generation_history(&[PROJECT]));
        let union = UNION.replace("src", "events");
        assert_eq!(
            explain_derived_table_56(&history, &union).await.as_deref(),
            Some("twice")
        );
        for source in ["other", "dates", "src"] {
            let sql = UNION.replace("src", source);
            assert!(explain_derived_table_56(&history, &sql).await.is_none());
        }
    }

    #[tokio::test]
    async fn derived_copy_history_requires_a_real_csv_and_preserves_the_double_bag() {
        let history = generation_history(&[FORMAT, COPY, CSV]);
        assert_eq!(
            explain_derived_table_56(&history, UNION).await.as_deref(),
            Some("twice")
        );
        for ddl in [
            CSV.replace("id INT", "id INT NOT NULL"),
            CSV.replace("s TEXT", "s INT"),
            CSV.replace("demo/", "../"),
            CSV.replace("demo/", "missing/"),
            CSV.replace("AS CSV", "AS PARQUET"),
        ] {
            let history = generation_history(&[COPY, &ddl]);
            assert!(
                explain_derived_table_56(&history, UNION).await.is_none(),
                "{ddl}"
            );
        }
        for sql in [
            UNION.replace("UNION ALL", "UNION"),
            UNION.replace("UNION ALL", "EXCEPT ALL"),
            UNION.replace("TABLE twice", "TABLE IF NOT EXISTS twice"),
            UNION.replace("TABLE twice", "TABLE twice (id INT, s TEXT)"),
            UNION.replace("SELECT *", "SELECT id"),
            format!("{UNION} LIMIT 3"),
            format!("{UNION} UNION ALL SELECT * FROM src"),
            format!("{UNION}; DROP TABLE src"),
            "CREATE TABLE twice AS SELECT * FROM src UNION ALL SELECT * FROM other".into(),
        ] {
            assert!(
                explain_derived_table_56(&history, &sql).await.is_none(),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn derived_copy_history_rejects_unsafe_cast_neighbors_and_stale_bindings() {
        let history = generation_history(&[TYPED]);
        for sql in [
            PROJECT.replace("Date32", "Timestamp(Nanosecond, None)"),
            PROJECT.replace("Date32", "Date64"),
            PROJECT.replace("arrow_cast(d,", "arrow_cast(missing,"),
            PROJECT.replace("arrow_cast(d,", "arrow_cast(random(),"),
            PROJECT.replace("arrow_cast(d,", "arrow_cast(DISTINCT d,"),
            PROJECT.replace("arrow_cast(s,", "arrow_cast(repeat(s, 1000000000),"),
            PROJECT.replace("arrow_cast(s,", "other.arrow_cast(s,"),
            PROJECT.replace(" AS ms,", " AS d,"),
            PROJECT.replace(" FROM src", " FROM src JOIN other ON true"),
            PROJECT.replace(" FROM src", " FROM src WHERE d > 0"),
            PROJECT.replace(" FROM src", " FROM 'file:///tmp/unverified.csv'"),
            PROJECT.replace("TABLE dates", "TABLE src"),
            format!("{PROJECT}; SELECT 1"),
        ] {
            assert!(
                explain_derived_table_56(&history, &sql).await.is_none(),
                "{sql}"
            );
        }
        for prefix in [
            vec![TYPED, TYPED],
            vec![TYPED, "DROP TABLE src"],
            vec![TYPED, "CREATE TABLE dates (id INT)"],
            vec![TYPED, "INSERT INTO src VALUES (1, 2, 3, 'b')"],
            vec![
                "SET datafusion.sql_parser.enable_ident_normalization = false",
                TYPED,
            ],
            vec!["CREATE TABLE src (d INT) AS VALUES (random())"],
            vec![COPY, CSV],
        ] {
            let history = generation_history(&prefix);
            assert!(explain_derived_table_56(&history, PROJECT).await.is_none());
        }
        let mut history = generation_history(&[TYPED]);
        history[0].usable = false;
        assert!(explain_derived_table_56(&history, PROJECT).await.is_none());
        history[0].usable = true;
        history[0].expected = StatementExpect::Count(0);
        assert!(explain_derived_table_56(&history, PROJECT).await.is_none());
    }
}
