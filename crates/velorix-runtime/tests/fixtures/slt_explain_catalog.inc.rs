// EXPLAIN only. A published Arrow batch cannot carry a SQL key. Keep the
// original DataFusion provider instead; this is not native setup admission.
fn explain_keyed_create_56(table: &datafusion::sql::sqlparser::ast::CreateTable) -> bool {
    matches!(explain_catalog_56::declaration(table), Ok(Some(_)))
}

#[cfg(test)]
async fn explain_keyed_catalog_56(setup: &[String]) -> Result<Option<ExplainProviders56>, String> {
    let size = SessionContext::new().state().config().batch_size();
    Ok(keyed_providers_at_writes(setup, &vec![size; setup.len()], setup)
        .await?
        .map(|(_, tables)| tables))
}

async fn keyed_providers_at_writes(
    setup: &[String],
    sizes: &[usize],
    oracle: &[String],
) -> Result<Option<(&'static str, ExplainProviders56)>, String> {
    if setup.len() != sizes.len() || sizes.iter().any(|size| !(1..=1_048_576).contains(size)) {
        return Err("invalid EXPLAIN write settings".into());
    }
    use datafusion::sql::parser::{DFParser, Statement as Df};

    let mut statements = Vec::new();
    let mut keyed = false;
    let mut projected_cast = false;
    for sql in setup {
        let mut parsed = DFParser::parse_sql(sql).map_err(|e| e.to_string())?;
        if parsed.len() != 1 {
            return Err("expected one EXPLAIN setup statement".into());
        }
        let statement = parsed.pop_front().unwrap();
        if let Df::Statement(stmt) = &statement {
            if let Statement::CreateTable(table) = stmt.as_ref() {
                projected_cast |= table.query.as_ref().is_some_and(|query| {
                    matches!(query.body.as_ref(), SetExpr::Select(select)
                        if select.projection.iter().any(|item| matches!(
                            item, SelectItem::ExprWithAlias { expr, .. }
                                if ctas_arrow_cast_args(expr).is_some()
                        )))
                });
                keyed |= !table.constraints.is_empty()
                    || table.columns.iter().any(|c| {
                        c.options.iter().any(|o| {
                            matches!(
                                o.option,
                                ColumnOption::PrimaryKey(_) | ColumnOption::Unique(_)
                            )
                        })
                    });
            }
        }
        statements.push(statement);
    }
    let bounded = setup.len() <= 32 && setup.iter().map(String::len).sum::<usize>() <= 64 * 1024;
    if !keyed {
        // The same private catalog boundary also retains physical types that
        // cannot be represented by a published SLT batch. Never retry a failed
        // native admission here: choose from the whole scoped AST up front.
        if projected_cast && bounded && !setup.iter().any(|sql| contains_remote_location(sql)) {
            let providers =
                explain_derived_56::physical_providers(statements, setup, sizes, oracle).await?;
            return Ok(providers.map(|tables| ("physical_fixture", tables)));
        }
        return Ok(None);
    }
    if !bounded || setup.iter().any(|sql| contains_remote_location(sql)) {
        return Err("keyed EXPLAIN setup exceeds local fixture limits".into());
    }
    let tables = explain_catalog_56::providers(statements, sizes).await?;
    Ok(Some(("keyed_fixture", tables)))
}

mod explain_catalog_56 {
    use super::*;
    use datafusion::{
        common::Constraint,
        logical_expr::{DdlStatement, LogicalPlan},
        sql::{
            parser::Statement as Df,
            sqlparser::ast::{CreateTable, Ident, Query, TableConstraint, TableObject},
        },
    };

    fn local(id: &Ident) -> bool {
        id.quote_style.is_none()
            && !id.value.is_empty()
            && id
                .value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    }

    fn literal(expr: &Expr) -> bool {
        match expr {
            Expr::Value(_) | Expr::TypedString(_) => safe_ctas_constant(expr),
            Expr::UnaryOp {
                expr,
                op: UnaryOperator::Plus | UnaryOperator::Minus,
            } => {
                matches!(expr.as_ref(), Expr::Value(v) if matches!(v.value, SqlValue::Number(_, _)))
            }
            // group_by.slt and window.slt use '...'::timestamp.
            Expr::Cast {
                expr: input,
                data_type,
                ..
            } => {
                matches!(input.as_ref(), Expr::Value(v)
                    if matches!(v.value, SqlValue::SingleQuotedString(_)))
                    && data_type.to_string() == "TIMESTAMP"
                    && safe_ctas_constant(expr)
            }
            _ => false,
        }
    }

    fn literal_rows(query: &Query, width: usize) -> Option<usize> {
        let SetExpr::Values(values) = query.body.as_ref() else {
            return None;
        };
        (bare_values_query(query)
            && !values.rows.is_empty()
            && values
                .rows
                .iter()
                .all(|row| row.len() == width && row.iter().all(literal)))
        .then_some(values.rows.len())
    }

    // Model just ordinary columns and one plain inline or table key. Compare
    // the whole AST to reject unmodeled flags, options and index modifiers.
    // The model is never planned; only the original validated AST is used.
    pub(super) fn declaration(table: &CreateTable) -> Result<Option<Constraint>, &'static str> {
        const INVALID: &str = "unsupported keyed EXPLAIN declaration";
        simple_relation_name(&table.name).ok_or(INVALID)?;
        if table.columns.is_empty() || table.columns.len() > 64 {
            return Err(INVALID);
        }
        if let Some(query) = table.query.as_deref() {
            literal_rows(query, table.columns.len()).ok_or(INVALID)?;
        }

        let mut names = BTreeMap::new();
        let mut fields = Vec::new();
        let mut key = None;
        for (i, column) in table.columns.iter().enumerate() {
            let ty = column.data_type.to_string();
            if !local(&column.name)
                || names
                    .insert(column.name.value.to_ascii_lowercase(), i)
                    .is_some()
                || !literal_table_declared_type(&ty)
                    .is_some_and(|kind| !matches!(kind, SltColumnType::List(_)))
            {
                return Err(INVALID);
            }
            let mut field = format!("{} {ty}", column.name);
            let mut nullability_seen = false;
            for option in &column.options {
                match &option.option {
                    ColumnOption::NotNull if !nullability_seen => {
                        field.push_str(" NOT NULL");
                        nullability_seen = true;
                    }
                    ColumnOption::PrimaryKey(_) if key.is_none() => {
                        field.push_str(" PRIMARY KEY");
                        key = Some(Constraint::PrimaryKey(vec![i]));
                    }
                    ColumnOption::Unique(_) if key.is_none() => {
                        field.push_str(" UNIQUE");
                        key = Some(Constraint::Unique(vec![i]));
                    }
                    _ => return Err(INVALID),
                }
            }
            fields.push(field);
        }
        for constraint in &table.constraints {
            let (kind, columns) = match constraint {
                TableConstraint::PrimaryKey(c) => ("PRIMARY KEY", &c.columns),
                TableConstraint::Unique(c) => ("UNIQUE", &c.columns),
                _ => return Err(INVALID),
            };
            if key.is_some() || columns.is_empty() {
                return Err(INVALID);
            }
            let mut indices = Vec::new();
            let mut labels = Vec::new();
            for column in columns {
                let Expr::Identifier(id) = &column.column.expr else {
                    return Err(INVALID);
                };
                let &index = names.get(&id.value.to_ascii_lowercase()).ok_or(INVALID)?;
                if !local(id) || indices.contains(&index) {
                    return Err(INVALID);
                }
                indices.push(index);
                labels.push(id.value.as_str());
            }
            fields.push(format!("{kind} ({})", labels.join(", ")));
            key = Some(if kind == "PRIMARY KEY" {
                Constraint::PrimaryKey(indices)
            } else {
                Constraint::Unique(indices)
            });
        }
        let model = format!("CREATE TABLE {} ({})", table.name, fields.join(", "));
        let Ok(Statement::CreateTable(mut ordinary)) = parse_one(&model) else {
            return Err(INVALID);
        };
        ordinary.query = table.query.clone();
        let modeled: &CreateTable = &ordinary;
        if modeled != table {
            return Err(INVALID);
        }
        Ok(key)
    }

    // DF stores optimizer metadata but need not enforce it on MemTable
    // writes. Check actual post-coercion keys across all batches and INSERTs.
    fn verify_rows(batches: &[RecordBatch], key: &Constraint) -> Result<(), String> {
        let (primary, indices) = match key {
            Constraint::PrimaryKey(indices) => (true, indices),
            Constraint::Unique(indices) => (false, indices),
        };
        let mut seen = BTreeSet::new();
        for row in decode_slt_rows(batches, RowPurpose::Fixture)? {
            let mut tuple = Vec::with_capacity(indices.len());
            for &i in indices {
                let value = row.get(i).ok_or("EXPLAIN key index out of bounds")?;
                // The fixture decoder rejects NaN, but preserves IEEE bits.
                // Opposite signed zeros are equal for SQL uniqueness.
                tuple.push(match value {
                    SltValue::Float32(b) if f32::from_bits(*b) == 0.0 => SltValue::Float32(0),
                    SltValue::Float64(b) if f64::from_bits(*b) == 0.0 => SltValue::Float64(0),
                    other => other.clone(),
                });
            }
            if tuple.contains(&SltValue::Null) {
                if primary {
                    return Err("NULL in EXPLAIN primary key".into());
                }
                continue;
            }
            if !seen.insert(tuple) {
                return Err("duplicate EXPLAIN key".into());
            }
        }
        Ok(())
    }

    pub(super) async fn providers(
        statements: Vec<Df>,
        sizes: &[usize],
    ) -> Result<ExplainProviders56, String> {
        providers_in(SessionContext::new(), statements, sizes).await
    }

    pub(super) async fn providers_in(
        ctx: SessionContext,
        statements: Vec<Df>,
        sizes: &[usize],
    ) -> Result<ExplainProviders56, String> {
        let mut tables = BTreeMap::new();
        let mut checked = Vec::new();
        let mut rows = 0;
        // Validate the complete scoped stream before creating any provider.
        for statement in statements {
            let Df::Statement(stmt) = &statement else {
                return Err("non-local keyed EXPLAIN setup".into());
            };
            let (name, create) = match stmt.as_ref() {
                Statement::CreateTable(table) => {
                    let key = declaration(table)?;
                    let name = simple_relation_name(&table.name).ok_or("invalid EXPLAIN table")?;
                    let columns = table
                        .columns
                        .iter()
                        .map(|c| c.name.value.to_ascii_lowercase())
                        .collect::<BTreeSet<_>>();
                    let width = columns.len();
                    if tables.insert(name.clone(), (columns, key)).is_some() {
                        return Err("duplicate EXPLAIN table".into());
                    }
                    if let Some(query) = table.query.as_deref() {
                        rows += literal_rows(query, width).ok_or("invalid EXPLAIN VALUES")?;
                    }
                    (name, true)
                }
                Statement::Insert(insert) => {
                    let TableObject::TableName(target) = &insert.table else {
                        return Err("invalid EXPLAIN INSERT target".into());
                    };
                    let name = simple_relation_name(target).ok_or("invalid EXPLAIN target")?;
                    let (columns, _) = tables.get(&name).ok_or("EXPLAIN INSERT before CREATE")?;
                    let named = insert
                        .columns
                        .iter()
                        .map(|c| c.to_string().to_ascii_lowercase())
                        .collect::<BTreeSet<_>>();
                    if !named.is_empty()
                        && (insert.columns.len() != columns.len() || &named != columns)
                    {
                        return Err("unsupported EXPLAIN INSERT columns".into());
                    }
                    rows += modeled_insert_source(stmt)
                        .and_then(|q| literal_rows(q, columns.len()))
                        .ok_or("expected literal EXPLAIN INSERT")?;
                    (name, false)
                }
                _ => return Err("unsupported keyed EXPLAIN statement".into()),
            };
            if rows > 1024 {
                return Err("keyed EXPLAIN row limit".into());
            }
            checked.push((name, create, statement));
        }

        for ((name, create, statement), &size) in checked.into_iter().zip(sizes) {
            if ctx.state().config().batch_size() != size {
                ctx.sql(&format!("SET datafusion.execution.batch_size = {size}"))
                    .await
                    .map_err(|e| e.to_string())?;
            }
            let plan = ctx
                .state()
                .statement_to_plan(statement)
                .await
                .map_err(|e| e.to_string())?;
            match &plan {
                LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(t))
                    if create && t.name.table() == name => {}
                LogicalPlan::Dml(d) if !create && d.table_name.table() == name => {}
                _ => return Err("unexpected keyed EXPLAIN setup plan".into()),
            }
            let result = ctx
                .execute_logical_plan(plan)
                .await
                .map_err(|e| e.to_string())?;
            result.collect().await.map_err(|e| e.to_string())?;
        }
        let mut providers = ExplainProviders56::new();
        for (name, (_, key)) in tables {
            let provider = ctx
                .table_provider(name.as_str())
                .await
                .map_err(|e| e.to_string())?;
            let constraints = provider.constraints().map(|c| &c[..]).unwrap_or_default();
            if constraints != key.as_slice() {
                return Err(format!("EXPLAIN constraints not preserved for {name}"));
            }
            if let Some(key) = key {
                let batches = ctx
                    .read_table(provider.clone())
                    .map_err(|e| e.to_string())?
                    .collect()
                    .await
                    .map_err(|e| e.to_string())?;
                verify_rows(&batches, &key)?;
            }
            providers.push((name, provider));
        }
        Ok(providers)
    }
}

#[tokio::test]
async fn explain_keyed_distinct_matches_original_plans_without_native_admission() {
    // functional_dependencies.slt:64,77. Nullable UNIQUE may repeat NULL;
    // unlike PRIMARY KEY it must not eliminate the DISTINCT.
    for (ddl, sql, lines) in [
        (
            "CREATE TABLE t_pk (x INT, y INT, PRIMARY KEY (x)) AS VALUES (1, 10), (2, 20);",
            "EXPLAIN SELECT DISTINCT x FROM t_pk;",
            vec!["logical_plan TableScan: t_pk projection=[x]"],
        ),
        (
            "CREATE TABLE t_uniq (x INT UNIQUE, y INT) AS VALUES (NULL, 2), (NULL, 1), (1, 3);",
            "EXPLAIN SELECT DISTINCT x FROM t_uniq;",
            vec![
                "logical_plan",
                "01)Aggregate: groupBy=[[t_uniq.x]], aggr=[[]]",
                "02)--TableScan: t_uniq projection=[x]",
            ],
        ),
    ] {
        assert!(!safe_setup(ddl));
        let history = generation_history(&[
            "SET datafusion.sql_parser.enable_ident_normalization = false;",
            "RESET datafusion.sql_parser.enable_ident_normalization;",
            "set datafusion.explain.logical_plan_only = true;",
            "set datafusion.execution.target_partitions = 4;",
            ddl,
        ]);
        let expected = QueryExpect::Results {
            types: vec![SltType('T'), SltType('T')],
            sort_mode: None,
            result_mode: None,
            label: None,
            results: lines.into_iter().map(String::from).collect(),
        };
        let (outcome, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
        assert_eq!(outcome, "exact_text", "{detail}");
        assert_eq!(detail["input_kind"], "keyed_fixture");
    }
}

#[tokio::test]
async fn explain_keyed_catalog_preserves_empty_tables_and_ordered_literal_loads() {
    use datafusion::common::Constraint;
    let tables = explain_keyed_catalog_56(&[
        "CREATE TABLE a (id INT PRIMARY KEY, ts TIMESTAMP, tag VARCHAR(3))".into(),
        "CREATE TABLE b (id INT, name STRING, PRIMARY KEY(id))".into(),
        "INSERT INTO a (tag, id, ts) VALUES ('EUR', 1, '2022-01-01 06:00:00'::timestamp)".into(),
        "CREATE TABLE c (k INT NOT NULL, v INT, UNIQUE(v, k))
         AS VALUES (1, NULL), (1, NULL), (1, 1)"
            .into(),
        "INSERT INTO a VALUES (2, TIMESTAMP '2024-01-01 09:00:01', 'TRY')".into(),
        "CREATE TABLE d (x INT) AS VALUES (1), (1)".into(),
        "CREATE TABLE e (id INT, tag INT UNIQUE) AS VALUES (1, NULL), (2, NULL), (3, 4)".into(),
    ])
    .await
    .unwrap()
    .unwrap();
    assert_eq!(tables.len(), 5);
    let ctx = SessionContext::new();
    for (name, provider) in tables {
        let (key, count) = match name.as_str() {
            "a" => (Some(Constraint::PrimaryKey(vec![0])), 2),
            "b" => (Some(Constraint::PrimaryKey(vec![0])), 0),
            "c" => (Some(Constraint::Unique(vec![1, 0])), 3),
            "d" => (None, 2),
            "e" => (Some(Constraint::Unique(vec![1])), 3),
            _ => panic!("unexpected table: {name}"),
        };
        assert_eq!(
            provider.constraints().map(|c| &c[..]).unwrap_or_default(),
            key.as_slice()
        );
        let rows = ctx.read_table(provider).unwrap().collect().await.unwrap();
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), count);
    }
}

#[tokio::test]
async fn explain_keyed_catalog_blocks_unmodeled_and_invalid_keys() {
    let ddl = "CREATE TABLE t (x INT PRIMARY KEY)";
    for setup in [
        vec!["CREATE TABLE t (x INT PRIMARY KEY) AS SELECT 1"],
        vec!["CREATE TABLE t (x INT UNIQUE DEFAULT 1)"],
        vec!["CREATE TABLE t (x INT, UNIQUE (x, x))"],
        vec!["CREATE TABLE t (x INT, PRIMARY KEY (missing))"],
        vec!["CREATE TABLE t (x INT PRIMARY KEY) AS VALUES (NULL)"],
        vec!["CREATE TABLE t (x DOUBLE UNIQUE) AS VALUES (0.0), (-0.0)"],
        vec!["CREATE TABLE t (x FLOAT PRIMARY KEY) AS VALUES (0.0), (-0.0)"],
        vec![ddl, "INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (1)"],
        vec!["INSERT INTO t VALUES (1)", ddl],
        vec![ddl, ddl],
        vec![ddl, "INSERT INTO t VALUES (random())"],
        vec![ddl, "INSERT INTO t VALUES ((SELECT 1))"],
        vec![ddl, "INSERT INTO t VALUES (1); DROP TABLE t"],
        vec![ddl, "CREATE TABLE u AS SELECT * FROM t"],
        vec![
            ddl,
            "CREATE EXTERNAL TABLE u STORED AS CSV LOCATION 'untrusted.csv'",
        ],
        vec![ddl, "DROP TABLE t"],
    ] {
        let input = setup.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert!(explain_keyed_catalog_56(&input).await.is_err(), "{setup:?}");
    }
    assert!(
        explain_keyed_catalog_56(&["CREATE TABLE plain (x INT)".into()])
            .await
            .unwrap()
            .is_none()
    );
}
