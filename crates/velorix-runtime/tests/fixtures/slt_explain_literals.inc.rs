// EXPLAIN setup only. The caller owns COPY provenance and destination validation.
// Plan only the checked SELECT in a fresh default session, never the COPY.
async fn explain_parquet_literal_56(source: &str) -> Result<Vec<u8>, String> {
    use datafusion::parquet::arrow::ArrowWriter;

    let fixture = explain_literals_56::check(source)?;
    let ctx = SessionContext::new();
    let plan = ctx
        .state()
        .statement_to_plan(fixture.statement)
        .await
        .map_err(|e| format!("literal SELECT planning: {e}"))?;
    if !explain_literals_56::local_plan(&plan, fixture.rows, fixture.width) {
        return Err("unexpected EXPLAIN literal plan".into());
    }

    let frame = ctx
        .execute_logical_plan(plan)
        .await
        .map_err(|e| e.to_string())?;
    let batches = frame.collect().await.map_err(|e| e.to_string())?;
    let [batch] = batches.as_slice() else {
        return Err("expected one EXPLAIN literal batch".into());
    };
    if batch.num_rows() != fixture.rows
        || batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name())
            .ne(&fixture.names)
    {
        return Err("EXPLAIN literal batch shape mismatch".into());
    }
    let mut writer =
        ArrowWriter::try_new(Vec::new(), batch.schema(), None).map_err(|e| e.to_string())?;
    writer.write(batch).map_err(|e| e.to_string())?;
    let bytes = writer.into_inner().map_err(|e| e.to_string())?;
    if bytes.len() > 1024 * 1024 {
        return Err("EXPLAIN literal Parquet byte limit".into());
    }
    Ok(bytes)
}

mod explain_literals_56 {
    use super::*;
    use datafusion::{
        logical_expr::{Expr as LogicalExpr, LogicalPlan},
        sql::{
            parser::Statement as Df,
            sqlparser::ast::{DataType as SqlType, Ident, TableFactor, TimezoneInfo},
        },
    };

    const MAX_COLUMNS: usize = 16;
    const INVALID: &str = "expected aliased literals or columnN over bare VALUES";

    pub(super) struct Fixture {
        pub(super) statement: Df,
        pub(super) rows: usize,
        // Zero marks SELECT without FROM.
        pub(super) width: usize,
        pub(super) names: Vec<String>,
    }

    fn simple(id: &Ident) -> bool {
        matches!(id.quote_style, None | Some('"'))
            && (1..=64).contains(&id.value.len())
            && id
                .value
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_')
    }

    // NULL does not establish a type, including at a nested field. Other rows
    // must agree on the entire ordered shape; do not coerce unlike fixtures.
    enum Shape {
        Unknown,
        Atom(&'static str),
        Struct(Vec<(String, Self)>),
    }

    fn literal(expr: &Expr, shape: &mut Shape, depth: usize) -> Result<(), &'static str> {
        const DIFFERENT: &str = "inconsistent EXPLAIN literal types or struct fields";
        let kind = match expr {
            Expr::Dictionary(fields) => {
                if depth >= 4 || !(1..=MAX_COLUMNS).contains(&fields.len()) {
                    return Err("EXPLAIN literal struct limit");
                }
                if matches!(shape, Shape::Unknown) {
                    let mut seen = BTreeSet::new();
                    let mut children = Vec::new();
                    for field in fields {
                        if !simple(&field.key) || !seen.insert(field.key.value.to_ascii_lowercase())
                        {
                            return Err("invalid or duplicate EXPLAIN struct field");
                        }
                        children.push((field.key.value.clone(), Shape::Unknown));
                    }
                    *shape = Shape::Struct(children);
                }
                let Shape::Struct(children) = shape else {
                    return Err(DIFFERENT);
                };
                if fields.len() != children.len() {
                    return Err(DIFFERENT);
                }
                for (field, (name, child)) in fields.iter().zip(children) {
                    if !simple(&field.key) || field.key.value != *name {
                        return Err(DIFFERENT);
                    }
                    literal(&field.value, child, depth + 1)?;
                }
                return Ok(());
            }
            Expr::TypedString(s) if matches!(s.value.value, SqlValue::SingleQuotedString(_)) => {
                match s.data_type {
                    SqlType::Date => "date",
                    SqlType::Timestamp(None, TimezoneInfo::None) => "timestamp",
                    _ => return Err(INVALID),
                }
            }
            Expr::Value(v) => match &v.value {
                SqlValue::Null => return Ok(()),
                SqlValue::SingleQuotedString(_) => "text",
                SqlValue::Number(n, false) if n.len() <= 32 && n.parse::<i64>().is_ok() => {
                    "integer"
                }
                SqlValue::Number(n, false)
                    if n.len() <= 32
                        && n.contains(['.', 'e', 'E'])
                        && n.parse::<f64>().is_ok_and(f64::is_finite) =>
                {
                    "float"
                }
                _ => return Err(INVALID),
            },
            Expr::UnaryOp {
                op: UnaryOperator::Minus | UnaryOperator::Plus,
                expr: number,
            } if matches!(number.as_ref(), Expr::Value(v)
                if matches!(v.value, SqlValue::Number(..))) =>
            {
                return literal(number, shape, depth);
            }
            _ => return Err(INVALID),
        };
        match shape {
            Shape::Unknown => *shape = Shape::Atom(kind),
            Shape::Atom(previous) if *previous == kind => {}
            _ => return Err(DIFFERENT),
        }
        Ok(())
    }

    pub(super) fn check(source: &str) -> Result<Fixture, String> {
        if source.len() > 8192 {
            return Err("EXPLAIN literal SQL byte limit".into());
        }
        let mut statements = Parser::new(&GenericDialect {})
            .with_recursion_limit(32)
            .try_with_sql(source)
            .and_then(|mut parser| parser.parse_statements())
            .map_err(|e| format!("EXPLAIN literal SQL: {e}"))?;
        if statements.len() != 1 {
            return Err("expected exactly one EXPLAIN literal SELECT".into());
        }
        let Some(Statement::Query(query)) = statements.pop() else {
            return Err(INVALID.into());
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            return Err(INVALID.into());
        };
        if !(1..=MAX_COLUMNS).contains(&select.projection.len()) || select.from.len() > 1 {
            return Err(INVALID.into());
        }

        // Compare the complete AST, filling only two slots in a plain SELECT.
        // This also rejects options on either query, joins, aliases on VALUES,
        // SELECT INTO, filters, ordering, CTEs and set operations.
        let template = if select.from.is_empty() {
            "SELECT 1"
        } else {
            "SELECT 1 FROM (VALUES (0))"
        };
        let Ok(Statement::Query(mut model)) = parse_one(template) else {
            return Err(INVALID.into());
        };
        let SetExpr::Select(plain) = model.body.as_mut() else {
            return Err(INVALID.into());
        };
        let (rows, width) = if let Some(from) = select.from.first() {
            let TableFactor::Derived { subquery, .. } = &from.relation else {
                return Err(INVALID.into());
            };
            let TableFactor::Derived { subquery: bare, .. } = &mut plain.from[0].relation else {
                return Err(INVALID.into());
            };
            let (SetExpr::Values(values), SetExpr::Values(slot)) =
                (subquery.body.as_ref(), bare.body.as_mut())
            else {
                return Err(INVALID.into());
            };
            let width = values.rows.first().map_or(0, |row| row.len());
            if !(1..=64).contains(&values.rows.len()) || !(1..=MAX_COLUMNS).contains(&width) {
                return Err("EXPLAIN VALUES dimensions out of bounds".into());
            }
            let mut shapes = [const { Shape::Unknown }; MAX_COLUMNS];
            for row in &values.rows {
                if row.len() != width {
                    return Err("ragged EXPLAIN VALUES".into());
                }
                for (cell, shape) in row.iter().zip(&mut shapes) {
                    literal(cell, shape, 0)?;
                }
            }
            slot.rows.clone_from(&values.rows);
            (values.rows.len(), width)
        } else {
            (1, 0)
        };

        let mut names = Vec::new();
        for item in &select.projection {
            let SelectItem::ExprWithAlias { expr, alias } = item else {
                return Err(INVALID.into());
            };
            let name = if alias.quote_style.is_some() {
                alias.value.clone()
            } else {
                alias.value.to_ascii_lowercase()
            };
            if !simple(alias) || names.contains(&name) {
                return Err("invalid or duplicate EXPLAIN output name".into());
            }
            names.push(name);
            if width == 0 {
                literal(expr, &mut Shape::Unknown, 0)?;
            } else if !matches!(expr, Expr::Identifier(id) if id.quote_style.is_none()
                && (1..=width).any(|i| id.value.eq_ignore_ascii_case(&format!("column{i}"))))
            {
                return Err(INVALID.into());
            }
        }
        plain.projection.clone_from(&select.projection);
        if model != query {
            return Err(INVALID.into());
        }
        Ok(Fixture {
            statement: Df::Statement(Box::new(Statement::Query(query))),
            rows,
            width,
            names,
        })
    }

    // Only the planner can introduce named_struct (from {...}) or casts
    // (typed literals / NULL coercion). SQL function calls and casts never pass.
    fn constant(expr: &LogicalExpr) -> bool {
        use LogicalExpr::{Alias, Cast, Literal, Negative, ScalarFunction};

        match expr {
            Literal(..) => true,
            // DF can preserve a coerced NULL name with an internal alias.
            Alias(a) => constant(&a.expr),
            Cast(cast) => constant(&cast.expr),
            Negative(inner) => constant(inner),
            ScalarFunction(f) => f.name() == "named_struct" && f.args.iter().all(constant),
            _ => false,
        }
    }

    fn leaves(ty: &DataType) -> usize {
        match ty {
            DataType::Struct(fields) => fields.iter().map(|f| leaves(f.data_type())).sum(),
            _ => 1,
        }
    }

    pub(super) fn local_plan(plan: &LogicalPlan, rows: usize, width: usize) -> bool {
        use LogicalExpr::{Alias, Column};

        let LogicalPlan::Projection(p) = plan else {
            return false;
        };
        // Repeated projections multiply the number of Parquet column writers.
        let fields = p.schema.fields();
        if fields.iter().map(|f| leaves(f.data_type())).sum::<usize>() > 64 {
            return false;
        }
        match p.input.as_ref() {
            LogicalPlan::EmptyRelation(e) => {
                width == 0
                    && e.produce_one_row
                    && p.expr
                        .iter()
                        .all(|e| matches!(e, Alias(a) if constant(&a.expr)))
            }
            LogicalPlan::Values(v) => {
                width != 0
                    && v.values.len() == rows
                    && v.values
                        .iter()
                        .all(|r| r.len() == width && r.iter().all(constant))
                    && p.expr
                        .iter()
                        .all(|e| matches!(e, Alias(a) if matches!(a.expr.as_ref(), Column(_))))
            }
            _ => false,
        }
    }
}

#[tokio::test]
async fn explain_literal_parquet_preserves_structs_and_parent_nulls() {
    use arrow::array::StructArray;
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    async fn read(sql: &str) -> RecordBatch {
        let bytes = explain_parquet_literal_56(sql).await.unwrap();
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap();
        let batch = reader.next().unwrap().unwrap();
        assert!(reader.next().is_none());
        batch
    }

    let batch = read(
        "SELECT column2 AS s, column1 AS id FROM VALUES
         (1, {outer: {inner: 10, name: 'one'}, extra: 'x'}), (2, NULL),
         (3, {outer: {inner: 30, name: 'three'}, extra: 'z'})",
    )
    .await;
    assert_eq!(batch.schema().field(0).name(), "s");
    let s = batch
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(s.column_names(), ["outer", "extra"]);
    assert!(s.is_null(1));
    let nested = s.column(0).as_any().downcast_ref::<StructArray>().unwrap();
    let inner = nested
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!((inner.value(0), inner.value(2)), (10, 30));
    let id = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(id.values().as_ref(), &[1, 2, 3]);

    let one = read("SELECT 1 AS id, {value: 100, label: 'alpha'} AS s").await;
    assert_eq!(one.num_rows(), 1);
    assert!(matches!(one.column(1).data_type(), DataType::Struct(_)));

    let events = read(
        r#"SELECT column1 AS "date", column2 AS "timestamp" FROM (VALUES
           (DATE '2025-01-03', TIMESTAMP '2025-01-03 01:00:00'))"#,
    )
    .await;
    assert_eq!(events.column(0).data_type(), &DataType::Date32);
    assert!(matches!(
        events.column(1).data_type(),
        DataType::Timestamp(_, None)
    ));
}

#[test]
fn explain_literal_parquet_rejects_before_planning() {
    for source in [
        "SELECT random() AS x",
        "SELECT named_struct('x', 1) AS s",
        "SELECT {x: {y: now()}} AS s",
        "SELECT (SELECT 1) AS x",
        "SELECT 1 + 2 AS x",
        "SELECT 1::int AS x",
        "SELECT 1 AS x; SELECT 2 AS y",
        "SELECT 1 AS x INTO t",
        "COPY (SELECT 1 AS x) TO 'out.parquet'",
        "SELECT column1 AS x FROM 'file.parquet'",
        "SELECT column1 AS x FROM generate_series(1, 9)",
        "SELECT column1 AS x FROM (VALUES (1)) v",
        "SELECT column1 AS x FROM (VALUES (1)) JOIN t ON true",
        "SELECT column1 AS x FROM (VALUES (1) LIMIT 1)",
        "SELECT column1 AS x FROM VALUES (1) WHERE true",
        "SELECT column1 AS x FROM VALUES (1) ORDER BY 1",
        "SELECT 1 AS x UNION ALL SELECT 2",
        "SELECT column1 AS x FROM VALUES (1, random())",
        "SELECT column2 AS x FROM VALUES (1)",
        "SELECT column1 AS x FROM VALUES (1), (1, 2)",
        "SELECT column1 AS x FROM VALUES ({k: 1}), ({k: 'x'})",
        "SELECT column1 AS x FROM VALUES ({x: 1, y: 2}), ({y: 1, x: 2})",
        "SELECT {x: 1, x: 2} AS s",
        "SELECT 1 AS x, 2 AS X",
        "SELECT {a: {b: {c: {d: {e: 1}}}}} AS s",
    ] {
        assert!(explain_literals_56::check(source).is_err(), "{source}");
    }
    for source in [
        format!("SELECT '{}' AS s", "x".repeat(8192)),
        format!("SELECT column1 AS x FROM VALUES {}(1)", "(1),".repeat(64)),
        format!("SELECT column1 AS x FROM VALUES ({}1)", "1,".repeat(16)),
    ] {
        assert!(explain_literals_56::check(&source).is_err());
    }
}
