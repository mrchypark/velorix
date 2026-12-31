// An unused CTAS is a prerequisite, not an input to manufacture for Velorix.
// Admit a closed, immutable fixture language only. The type-check session and
// independent query oracle both execute *all* original statements in order.
mod strict_prefix {
    use super::*;
    use datafusion::sql::{
        parser::Statement as DfStatement,
        sqlparser::ast::{FunctionArg, FunctionArgExpr, FunctionArguments, Ident, TableFactor},
    };

    fn plain(id: &Ident) -> bool {
        id.quote_style.is_none()
            && (1..=64).contains(&id.value.len())
            && id
                .value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    }

    // At most one fixed extent (outermost); do not send arbitrary Arrow type
    // strings, recursive widths, dictionaries or extension types to arrow_cast.
    fn list_type(mut ty: &str) -> bool {
        for level in 0..4 {
            let Some(inner) = ty.strip_suffix(')') else {
                return false;
            };
            if let Some(child) = inner
                .strip_prefix("List(")
                .or_else(|| inner.strip_prefix("LargeList("))
            {
                ty = child;
            } else if let Some((width, child)) = inner
                .strip_prefix("FixedSizeList(")
                .and_then(|s| s.split_once(", "))
            {
                if level != 0 || !width.parse::<u8>().is_ok_and(|n| (1..=16).contains(&n)) {
                    return false;
                }
                ty = child;
            } else {
                return false;
            }
            if matches!(ty, "Int64" | "Float64" | "Boolean" | "Utf8") {
                return true;
            }
        }
        false
    }

    fn call(expr: &Expr) -> Option<(String, &[FunctionArg])> {
        let Expr::Function(f) = expr else { return None };
        let FunctionArguments::List(args) = &f.args else {
            return None;
        };
        if f.uses_odbc_syntax
            || !matches!(f.parameters, FunctionArguments::None)
            || f.filter.is_some()
            || f.null_treatment.is_some()
            || f.over.is_some()
            || !f.within_group.is_empty()
            || args.duplicate_treatment.is_some()
            || !args.clauses.is_empty()
        {
            return None;
        }
        Some((simple_relation_name(&f.name)?, &args.args))
    }

    fn list_cast(expr: &Expr) -> Option<&Expr> {
        let (
            name,
            [
                FunctionArg::Unnamed(FunctionArgExpr::Expr(input)),
                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(target))),
            ],
        ) = call(expr)?
        else {
            return None;
        };
        (name == "arrow_cast"
            && matches!(&target.value, SqlValue::SingleQuotedString(ty) if list_type(ty)))
        .then_some(input)
    }

    fn literal(expr: &Expr, depth: usize) -> bool {
        if depth > 6 {
            return false;
        }
        match expr {
            Expr::Value(v) => match &v.value {
                SqlValue::Null | SqlValue::Boolean(_) => true,
                SqlValue::SingleQuotedString(s) => s.len() <= 128,
                SqlValue::Number(n, false) => {
                    n.len() <= 32 && n.parse::<f64>().is_ok_and(f64::is_finite)
                }
                _ => false,
            },
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } => {
                matches!(expr.as_ref(), Expr::Value(v) if matches!(v.value, SqlValue::Number(..)))
                    && literal(expr, depth + 1)
            }
            Expr::Array(a) => {
                !a.named && a.elem.len() <= 32 && a.elem.iter().all(|e| literal(e, depth + 1))
            }
            Expr::Function(_) => {
                if let Some(input) = list_cast(expr) {
                    return depth == 0 && literal(input, depth + 1);
                }
                call(expr).is_some_and(|(name, args)| {
                    name == "make_array" && args.len() <= 32 && args.iter().all(|arg| {
                        matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) if literal(e, depth + 1))
                    })
                })
            }
            _ => false,
        }
    }

    // Rebuild only a whitelist model for AST equality. Never execute it.
    // In particular a second FROM, JOIN, table function, WHERE, CTE, UNION,
    // INTO, LIMIT, window, ordering or any other clause cannot slip through.
    fn projection(
        stmt: &Statement,
        select: &datafusion::sql::sqlparser::ast::Select,
    ) -> Option<String> {
        let Statement::CreateTable(table) = stmt else {
            return None;
        };
        let TableFactor::Table { name, .. } = &select.from.first()?.relation else {
            return None;
        };
        let source = simple_relation_name(name)?;
        if !(1..=16).contains(&select.projection.len()) {
            return None;
        }
        let mut fields = Vec::new();
        for field in &select.projection {
            match field {
                SelectItem::UnnamedExpr(Expr::Identifier(id)) if plain(id) => {}
                SelectItem::ExprWithAlias { expr, alias }
                    if plain(alias)
                        && matches!(list_cast(expr), Some(Expr::Identifier(id)) if plain(id)) => {}
                _ => return None,
            }
            fields.push(field.to_string());
        }
        let model = format!(
            "CREATE TABLE {} AS SELECT {} FROM {name}",
            table.name,
            fields.join(", ")
        );
        (parse_one(&model).ok()? == *stmt).then_some(source)
    }

    struct Entry {
        name: String,
        source: Option<String>,
    }

    fn catalog(history: &[EarlierStatement]) -> Option<Vec<Entry>> {
        if !(1..=96).contains(&history.len())
            || history.iter().map(|item| item.sql.len()).sum::<usize>() > 64 * 1024
        {
            return None;
        }
        let mut names = BTreeSet::new();
        let mut bases = BTreeSet::new();
        let mut entries = Vec::new();
        let mut has_array = false;
        for item in history {
            // Only original default-connection, non-retried statement-ok DDL.
            if !item.usable
                || item.expected != StatementExpect::Ok
                || item.sql.len() > 8192
                || contains_remote_location(&item.sql)
            {
                return None;
            }
            let DfStatement::Statement(stmt) = explain_single_56(&item.sql)? else {
                return None;
            };
            let Statement::CreateTable(table) = stmt.as_ref() else {
                return None;
            };
            let name = simple_relation_name(&table.name)?;
            if name.len() > 64
                || !names.insert(name.clone())
                || !ordinary_create_shape_supported(table)
                || table.columns.iter().any(|c| {
                    !plain(&c.name)
                        || !c.options.is_empty()
                        || !matches!(
                            c.data_type.to_string().as_str(),
                            "INT" | "BIGINT" | "FLOAT" | "VARCHAR" | "BOOLEAN"
                        )
                })
            {
                return None;
            }
            let query = table.query.as_deref()?;
            let source = match query.body.as_ref() {
                SetExpr::Values(values) if bare_values_query(query) => {
                    let width = values.rows.first()?.len();
                    if !(1..=16).contains(&width)
                        || values.rows.len() > 32
                        || (!table.columns.is_empty() && table.columns.len() != width)
                    {
                        return None;
                    }
                    for row in &values.rows {
                        if row.len() != width || !row.iter().all(|e| literal(e, 0)) {
                            return None;
                        }
                        has_array |= row
                            .iter()
                            .any(|e| matches!(e, Expr::Array(_) | Expr::Function(_)));
                    }
                    bases.insert(name.clone());
                    None
                }
                SetExpr::Select(select) => {
                    // Only a direct projection of a prior VALUES table. No
                    // recursive amplification even across the longest prefix.
                    let source = projection(&stmt, select)?;
                    if !bases.contains(&source) {
                        return None;
                    }
                    Some(source)
                }
                _ => return None,
            };
            entries.push(Entry { name, source });
        }
        has_array.then_some(entries)
    }

    // Planning is not proof. Match the active native and oracle sequences
    // against a fresh dependency closure of the *original* query. The scope
    // helper may have re-rendered VALUES; compare complete ASTs, not names.
    pub(super) fn prepare(
        case: &mut AdaptedCase,
        history: &[EarlierStatement],
        sql: &str,
        active: &[(String, bool)],
        oracle: &[String],
    ) -> Option<BTreeSet<String>> {
        if case.query_sql != sql
            || case.setup_sql.as_slice() != oracle
            || active.len() != oracle.len()
            || active
                .iter()
                .zip(oracle)
                .any(|((s, clean), o)| !*clean || s != o)
            || case.tables.iter().any(|t| t.external)
        {
            return None;
        }
        let entries = catalog(history)?;
        let Statement::Query(query) = parse_one(sql).ok()? else {
            return None;
        };
        let mut required = slt_source_dependencies::source_dependencies(&query)
            .ok()?
            .into_iter()
            .map(|name| name.to_ascii_lowercase())
            .collect::<BTreeSet<_>>();
        let mut scoped = oracle.iter().rev();
        let mut targets = BTreeSet::new();
        for (entry, item) in entries.into_iter().zip(history).rev() {
            if !required.remove(&entry.name) {
                continue;
            }
            if parse_one(scoped.next()?).ok()? != parse_one(&item.sql).ok()? {
                return None;
            }
            if let Some(source) = entry.source {
                required.insert(source);
            }
            targets.insert(entry.name);
        }
        if !required.is_empty()
            || scoped.next().is_some()
            || targets.len() != case.tables.len()
            || targets
                != case
                    .tables
                    .iter()
                    .map(|t| t.name.to_ascii_lowercase())
                    .collect::<BTreeSet<_>>()
        {
            return None;
        }
        case.setup_sql = history.iter().map(|item| item.sql.clone()).collect();
        Some(targets)
    }
}

#[tokio::test]
async fn strict_array_prefix_replays_unused_arrays_and_active_rows_in_order() {
    let rows = ordered_dag_records(
        "statement ok\nCREATE TABLE items AS VALUES (make_array([1,2], [3,4])), (NULL);\n\n\
         statement ok\nCREATE TABLE wide AS SELECT arrow_cast(column1, 'LargeList(List(Int64))') AS column1 FROM items;\n\n\
         statement ok\nCREATE TABLE active (id BIGINT) AS VALUES (1), (1), (NULL);\n\n\
         query B\nSELECT array_has([], 1);\n----\nfalse\n\n\
         query I\nSELECT count(*) FROM active;\n----\n3\n",
        0,
    )
    .await;
    assert_eq!(rows.len(), 2);
    for row in &rows {
        assert_eq!(row["selection_path"], "verified_immutable_prefix", "{row}");
        assert_eq!(row["outcome"], "passed", "{row}");
        assert_eq!(row["prior_query_unverified"], false);
        assert_eq!(row["prior_setup_unverified"], false);
        assert!(row["prior_setup_taint"].is_null());
        assert_eq!(row["verified_setup_statements"], 3);
        assert_eq!(row["native_query_execution_attempted"], true);
    }
    assert_eq!(rows[0]["verified_active_tables"], json!([]));
    assert_eq!(rows[1]["verified_active_tables"], json!(["active"]));
}

#[tokio::test]
async fn strict_array_prefix_failed_unused_projection_keeps_taint() {
    let rows = ordered_dag_records(
        "statement ok\nCREATE TABLE items AS VALUES ([1, 2]);\n\n\
         statement ok\nCREATE TABLE bad AS SELECT missing FROM items;\n\n\
         query I\nSELECT 1;\n----\n1\n\nquery I\nSELECT 2;\n----\n2\n",
        0,
    )
    .await;
    assert_eq!(rows[0]["outcome"], "adapter_blocked", "{}", rows[0]);
    assert_eq!(rows[0]["selection_path"], "unverified_immutable_prefix");
    assert_eq!(rows[0]["prior_setup_taint"]["reason"], "unrelated_create");
    assert_eq!(rows[0]["native_query_execution_attempted"], false);
    assert_eq!(rows[1]["prior_query_unverified"], true);
    assert_eq!(rows[1]["outcome"], "isolated_pass");
}

#[tokio::test]
async fn strict_array_prefix_never_promotes_after_a_failed_query() {
    let rows = ordered_dag_records(
        "statement ok\nCREATE TABLE items AS VALUES (make_array(1, NULL));\n\n\
         query I\nSELECT 1;\n----\n2\n\nquery I\nSELECT 2;\n----\n2\n",
        1,
    )
    .await;
    assert_eq!(rows[0]["outcome"], "failed");
    assert_eq!(rows[1]["outcome"], "isolated_pass");
    assert_eq!(rows[1]["prior_query_unverified"], true);
    assert_eq!(rows[1]["prior_setup_unverified"], true);
}

#[test]
fn strict_array_prefix_rejects_unsafe_or_unbounded_neighbors() {
    let first = "CREATE TABLE items AS VALUES (make_array(1, 2))";
    let mut case = adapt_blocks(&parse_slt("query I\nSELECT 1;\n----\n1\n").unwrap()).unwrap();
    let sql = case.query_sql.clone();
    for extra in [
        "CREATE TABLE other AS VALUES (my_udf(1))",
        "CREATE TABLE other AS VALUES (make_array(random()))",
        "CREATE TABLE other AS VALUES (arrow_cast([1], 'FixedSizeList(99999999, Int64)'))",
        "CREATE TABLE other AS VALUES (arrow_cast([1], 'List(FixedSizeList(8, Int64))'))",
        "CREATE TABLE other AS VALUES ((SELECT 1))",
        "CREATE TABLE other AS SELECT column1 FROM items LIMIT 1",
        "CREATE TABLE other AS SELECT column1 FROM items CROSS JOIN items t",
        "CREATE TABLE other AS SELECT column1 FROM read_csv('local.csv')",
        "CREATE TABLE other AS SELECT arrow_cast(column1, 'List(Int64)') AS a FROM missing",
        "CREATE TABLE other AS SELECT column1 FROM items; DROP TABLE items",
        "CREATE TABLE other AS VALUES (1); SET TIME ZONE 'UTC'",
        "CREATE TABLE ITEMS AS VALUES (1)",
        "CREATE TABLE IF NOT EXISTS other AS VALUES (1)",
        "CREATE EXTERNAL TABLE x STORED AS CSV LOCATION 'local.csv'",
        "CREATE VIEW hidden AS SELECT * FROM items",
        "INSERT INTO items VALUES ([1])",
        "DROP TABLE items",
    ] {
        let history = generation_history(&[first, extra]);
        assert!(
            strict_prefix::prepare(&mut case, &history, &sql, &[], &[]).is_none(),
            "{extra}"
        );
        assert!(case.setup_sql.is_empty());
    }
    let mut history = generation_history(&[first]);
    history[0].usable = false;
    assert!(strict_prefix::prepare(&mut case, &history, &sql, &[], &[]).is_none());
    history[0].usable = true;
    history[0].expected = StatementExpect::Count(1);
    assert!(strict_prefix::prepare(&mut case, &history, &sql, &[], &[]).is_none());
}

#[tokio::test]
async fn strict_array_prefix_rejects_pruned_dependencies_and_typed_drift() {
    let mut case = adapt_blocks(
        &parse_slt(
            "statement ok\nCREATE TABLE active (id BIGINT) AS VALUES (7), (7), (NULL);\n\n\
             query I\nSELECT count(*) FROM active;\n----\n3\n",
        )
        .unwrap(),
    )
    .unwrap();
    let original = case.setup_sql.clone();
    let active = vec![(original[0].clone(), true)];
    let sql = case.query_sql.clone();
    let history = generation_history(&[
        "CREATE TABLE unused AS VALUES (arrow_cast([1, 2], 'FixedSizeList(2, Int64)'))",
        &original[0],
    ]);
    let tables = std::mem::take(&mut case.tables);
    case.setup_sql.clear();
    assert!(strict_prefix::prepare(&mut case, &history, &sql, &[], &[]).is_none());
    case.tables = tables;
    case.setup_sql.clone_from(&original);
    let mut changed = history.clone();
    changed[1].sql = changed[1].sql.replace('7', "8");
    assert!(strict_prefix::prepare(&mut case, &changed, &sql, &active, &original).is_none());
    let targets = strict_prefix::prepare(&mut case, &history, &sql, &active, &original).unwrap();
    assert_eq!(
        case.setup_sql,
        history.iter().map(|s| s.sql.clone()).collect::<Vec<_>>()
    );
    case.tables[0].rows.remove(0);
    let result = validate_official_types_with_prefix(
        &case,
        &[SltType('I')],
        &NativeAttempts::default(),
        &history,
        Some(&targets),
    )
    .await;
    assert!(matches!(result, Err(OfficialTypeError::Mismatch(reason))
        if ctas_adaptation_mismatch(&reason)));
}

#[test]
fn strict_array_prefix_allows_long_ordered_internal_load_but_not_a_forward_read() {
    let mut history = generation_history(&[
        "CREATE TABLE values(a INT, d FLOAT, e VARCHAR) AS VALUES (1, 1.1, 'a'), (NULL, 2.2, '')",
        "CREATE TABLE arrays AS VALUES (make_array([[1]], [[2]]), -2), (NULL, 3)",
        "CREATE TABLE wide AS SELECT arrow_cast(column1, 'LargeList(LargeList(List(Int64)))') AS column1, column2 FROM arrays",
    ]);
    for i in 3..71 {
        history.push(EarlierStatement {
            sql: format!("CREATE TABLE a{i} AS VALUES (arrow_cast(make_array(1, 2), 'FixedSizeList(2, Int64)'))"),
            expected: StatementExpect::Ok,
            usable: true,
        });
    }
    let mut case = adapt_blocks(&parse_slt("query I\nSELECT 1;\n----\n1\n").unwrap()).unwrap();
    let sql = case.query_sql.clone();
    history.swap(1, 2);
    assert!(strict_prefix::prepare(&mut case, &history, &sql, &[], &[]).is_none());
    history.swap(1, 2);
    let targets = strict_prefix::prepare(&mut case, &history, &sql, &[], &[]).unwrap();
    assert!(targets.is_empty());
    assert!(
        case.setup_sql
            .iter()
            .eq(history.iter().map(|item| &item.sql))
    );
}
