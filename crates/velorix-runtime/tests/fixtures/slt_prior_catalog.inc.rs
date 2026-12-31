// Only for the planner of a prior expected error. Neither the caller's catalog
// nor the replay of the final query is evidence of what existed at this point.
async fn historical_error_catalog_56(
    history: &[EarlierStatement],
    session: &SessionContext,
    refs: &BTreeSet<String>,
) -> Result<SessionContext, String> {
    use datafusion::{
        common::TableReference,
        datasource::MemTable,
        sql::{parser::Statement as Df, sqlparser::ast::ObjectType},
    };
    use prior_catalog_56::*;

    // Start the historical parser at the SLT defaults. In particular, a SET
    // between CREATE and the error must not change the schema of the CREATE.
    let effective = session.state().config().clone();
    if effective.options().catalog.location.is_some() {
        return Err("prior planning requires a local in-memory catalog".into());
    }
    let mut initial = effective.clone();
    initial.options_mut().sql_parser = Default::default();
    initial.options_mut().execution.time_zone = None;
    let planner = SessionContext::new_with_config(initial);
    // None reserves an external name. Never plan its declaration or load it.
    let mut live = BTreeMap::<String, Option<arrow::datatypes::SchemaRef>>::new();
    for item in history {
        if !item.usable {
            return Err("unverified prior catalog history".into());
        }
        let state = planner.state();
        let parser = &state.config_options().sql_parser;
        let statement = state
            .sql_to_statement(&item.sql, &parser.dialect)
            .map_err(|e| format!("prior catalog parse: {e}"))?;
        let name = |object| local_name(object, parser.enable_ident_normalization);
        let ok = item.expected == StatementExpect::Ok;
        match &statement {
            Df::Reset(_) => setting(&planner, item, statement).await?,
            Df::CreateExternalTable(t)
                if ok && !t.temporary && !t.or_replace && !t.if_not_exists && !t.unbounded =>
            {
                let key = name(&t.name)?;
                if live.insert(key, None).is_some() {
                    return Err("ambiguous prior external declaration".into());
                }
            }
            Df::Statement(stmt) => match stmt.as_ref() {
                Statement::Set(_) => setting(&planner, item, statement).await?,
                Statement::CreateTable(t) if ok => {
                    let key = name(&t.name)?;
                    if live
                        .get(&key)
                        .is_some_and(|old| !t.or_replace || old.is_none())
                    {
                        return Err(format!("conflicting prior CREATE: {key}"));
                    }
                    let schema = local_schema(&planner, &statement, t, &key).await?;
                    live.insert(key, Some(schema));
                }
                Statement::Drop {
                    object_type: ObjectType::Table,
                    names,
                    if_exists,
                    ..
                } if ok && names.len() == 1 => {
                    let key = name(&names[0])?;
                    let clause = if *if_exists { "IF EXISTS " } else { "" };
                    let plain = parse_one(&format!("DROP TABLE {clause}{}", names[0]))
                        .map_err(|e| e.reason)?;
                    if plain != **stmt || (live.remove(&key).is_none() && !if_exists) {
                        return Err(format!("unsupported or missing prior DROP: {key}"));
                    }
                }
                // The caller checks expectations. A prior read has no catalog
                // effect, but only when the independent guard saw the same AST.
                Statement::Query(_)
                    if safe_query(&item.sql)
                        && parse_one(&item.sql).ok().as_ref() == Some(stmt.as_ref()) => {}
                _ => return Err("unverified prior catalog effect".into()),
            },
            _ => return Err("unsupported prior catalog statement".into()),
        }
    }
    let current = planner.state();
    if current.config_options().sql_parser != effective.options().sql_parser
        || current.config_options().execution.time_zone != effective.options().execution.time_zone
    {
        return Err("prior catalog session settings disagree".into());
    }

    let catalog = SessionContext::new_with_config(effective);
    for key in refs {
        let schema = live
            .remove(key)
            .flatten()
            .ok_or_else(|| format!("no verified local prior schema for {key}"))?;
        let empty = MemTable::try_new(schema, vec![vec![]]).map_err(|e| e.to_string())?;
        catalog
            .register_table(TableReference::bare(key.clone()), Arc::new(empty))
            .map_err(|e| e.to_string())?;
    }
    Ok(catalog)
}

mod prior_catalog_56 {
    use super::*;
    use datafusion::{
        common::{
            config::{ConfigField, Dialect},
            TableReference,
        },
        logical_expr::{DdlStatement, Expr as PlanExpr, LogicalPlan, Statement as PlanStatement},
        sql::{
            parser::Statement as Df,
            sqlparser::ast::{CreateTable, Ident, ObjectName, Query, Set, TableFactor},
        },
    };

    pub(super) fn local_name(name: &ObjectName, normalize: bool) -> Result<String, String> {
        let folded = simple_relation_name(name).ok_or("expected one unquoted local table name")?;
        Ok(if normalize { folded } else { name.to_string() })
    }

    // Apply only scalar parser/time-zone options on the private config. No SQL
    // statement, not even a SET, is dispatched to the execution engine.
    pub(super) async fn setting(
        ctx: &SessionContext,
        item: &EarlierStatement,
        statement: Df,
    ) -> Result<(), String> {
        if let Df::Statement(stmt) = &statement {
            if !matches!(stmt.as_ref(), Statement::Set(Set::SingleAssignment {
                scope: None, hivevar: false, values, ..
            }) if matches!(values.as_slice(), [Expr::Value(_) | Expr::Identifier(_)]))
            {
                return Err("unsupported prior SET".into());
            }
        }
        let plan = ctx.state().statement_to_plan(statement).await;
        if let (StatementExpect::Error(expected), Err(e)) = (&item.expected, &plan) {
            let error = format!("DataFusion error: {}", e.strip_backtrace());
            if null_order_setting(&item.sql) && expected.is_match(&error, None) {
                return Ok(());
            }
        }
        let (key, value) = match plan.map_err(|e| e.to_string())? {
            LogicalPlan::Statement(PlanStatement::SetVariable(s)) => (s.variable, Some(s.value)),
            LogicalPlan::Statement(PlanStatement::ResetVariable(s)) => (s.variable, None),
            _ => return Err("unexpected prior setting plan".into()),
        };
        if item.expected != StatementExpect::Ok
            || !matches!(
                key.as_str(),
                "datafusion.sql_parser.dialect"
                    | "datafusion.sql_parser.default_null_ordering"
                    | "datafusion.sql_parser.enable_ident_normalization"
                    | "datafusion.sql_parser.parse_float_as_decimal"
                    | "datafusion.sql_parser.map_string_types_to_utf8view"
                    | "datafusion.execution.time_zone"
            )
        {
            return Err(format!("unsupported prior setting: {key}"));
        }
        let state = ctx.state_ref();
        let mut state = state.write();
        let config = state.config_mut().options_mut();
        match value {
            Some(value) => config.set(&key, &value),
            None => config.reset(&key),
        }
        .map_err(|e| e.to_string())?;
        if !matches!(
            config.sql_parser.dialect,
            Dialect::Generic | Dialect::PostgreSQL
        ) {
            return Err("unsupported prior catalog dialect".into());
        }
        Ok(())
    }

    fn ident(id: &Ident) -> bool {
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
                op: UnaryOperator::Plus | UnaryOperator::Minus,
                expr,
            } => matches!(expr.as_ref(), Expr::Value(v) if matches!(v.value, SqlValue::Number(..))),
            _ => false,
        }
    }

    // Fill only validated slots in a plain AST model. The model is never
    // planned. No CTE, table scan, join, nested expression query or SELECT INTO.
    fn closed_query(query: &Query, depth: usize) -> bool {
        if depth > 12 {
            return false;
        }
        if let SetExpr::Values(v) = query.body.as_ref() {
            let width = v.rows.first().map_or(0, |row| row.len());
            return bare_values_query(query)
                && (1..=64).contains(&width)
                && v.rows.len() <= 1024
                && v.rows
                    .iter()
                    .all(|row| row.len() == width && row.iter().all(literal));
        }
        let SetExpr::Select(select) = query.body.as_ref() else {
            return false;
        };
        if !(1..=64).contains(&select.projection.len()) || select.from.len() > 1 {
            return false;
        }
        let template = if select.from.is_empty() {
            "SELECT *"
        } else {
            "SELECT * FROM (VALUES (0))"
        };
        let Ok(Statement::Query(mut model)) = parse_one(template) else {
            return false;
        };
        let SetExpr::Select(plain) = model.body.as_mut() else {
            return false;
        };
        if let Some(from) = select.from.first() {
            let TableFactor::Derived {
                subquery, alias, ..
            } = &from.relation
            else {
                return false;
            };
            if !closed_query(subquery, depth + 1)
                || alias.as_ref().is_some_and(|a| {
                    !ident(&a.name)
                        || a.at.is_some()
                        || a.columns
                            .iter()
                            .any(|c| !ident(&c.name) || c.data_type.is_some())
                })
            {
                return false;
            }
            let TableFactor::Derived {
                subquery: slot,
                alias: label,
                ..
            } = &mut plain.from[0].relation
            else {
                return false;
            };
            slot.clone_from(subquery);
            label.clone_from(alias);
        }
        for item in &select.projection {
            let expr = match item {
                SelectItem::Wildcard(_)
                    if !select.from.is_empty() && item == &plain.projection[0] =>
                {
                    continue
                }
                SelectItem::ExprWithAlias { expr, alias } if ident(alias) => expr,
                SelectItem::UnnamedExpr(expr) => expr,
                _ => return false,
            };
            // The only possible qualifier here is the single derived input;
            // the planner must still resolve it against the actual alias.
            let column = match expr {
                Expr::Identifier(id) => ident(id),
                Expr::CompoundIdentifier(ids) => ids.len() == 2 && ids.iter().all(ident),
                _ => false,
            };
            if !literal(expr) && (select.from.is_empty() || !column) {
                return false;
            }
        }
        plain.projection.clone_from(&select.projection);
        model.as_ref() == query
    }

    fn pure_expr(expr: &PlanExpr, columns: bool) -> bool {
        match expr {
            PlanExpr::Literal(..) => true,
            PlanExpr::Column(_) => columns,
            PlanExpr::Alias(a) => pure_expr(&a.expr, columns),
            PlanExpr::Cast(c) => pure_expr(&c.expr, columns),
            PlanExpr::Negative(e) => pure_expr(e, columns),
            _ => false,
        }
    }

    fn closed_plan(plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::EmptyRelation(_) => true,
            LogicalPlan::Values(v) => v.values.iter().flatten().all(|e| pure_expr(e, false)),
            LogicalPlan::SubqueryAlias(a) => closed_plan(&a.input),
            LogicalPlan::Projection(p) => {
                p.expr.iter().all(|e| pure_expr(e, true)) && closed_plan(&p.input)
            }
            _ => false,
        }
    }

    pub(super) async fn local_schema(
        ctx: &SessionContext,
        original: &Df,
        table: &CreateTable,
        key: &str,
    ) -> Result<arrow::datatypes::SchemaRef, String> {
        let mut create = table.clone();
        create.or_replace = false;
        if create.columns.is_empty() {
            if !ordinary_create_shape_supported(&create)
                || !create.query.as_deref().is_some_and(|q| closed_query(q, 0))
            {
                return Err("expected closed prior CTAS".into());
            }
        } else if create.query.is_some()
            || !matches!(explain_catalog_56::declaration(&create), Ok(None))
        {
            return Err("unsupported prior table declaration".into());
        }
        let state = ctx.state();
        let plan = state
            .statement_to_plan(original.clone())
            .await
            .map_err(|e| e.to_string())?;
        let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(t)) = plan else {
            return Err("unexpected prior CREATE plan".into());
        };
        if t.name != TableReference::bare(key)
            || t.temporary
            || t.if_not_exists
            || t.or_replace != table.or_replace
            || !t.constraints.is_empty()
            || !t.column_defaults.is_empty()
            || !closed_plan(&t.input)
        {
            return Err("unverified prior CREATE input".into());
        }
        // DF registers the optimized input schema, without its qualifiers.
        let input = state.optimize(&t.input).map_err(|e| e.to_string())?;
        let mut names = BTreeSet::new();
        if !closed_plan(&input)
            || !input
                .schema()
                .fields()
                .iter()
                .all(|f| names.insert(f.name()))
        {
            return Err("ambiguous or unsafe prior schema".into());
        }
        Ok(input.schema().inner().clone())
    }
}

#[cfg(test)]
mod historical_catalog_tests_56 {
    use super::*;
    use datafusion::{
        common::{config::Dialect, TableReference},
        datasource::MemTable,
        prelude::SessionConfig,
    };

    #[tokio::test]
    async fn historical_catalog_preserves_projection_types_without_rows_or_leaks() {
        let mut config = SessionConfig::new().with_target_partitions(4);
        config.options_mut().sql_parser.dialect = Dialect::PostgreSQL;
        let session = SessionContext::new_with_config(config);
        let mut history = generation_history(&[
            "SET datafusion.sql_parser.default_null_ordering = 'nulls_first'",
            "SET datafusion.sql_parser.default_null_ordering = null",
            "SET datafusion.sql_parser.default_null_ordering = 'nulls_max'",
            "CREATE EXTERNAL TABLE other STORED AS CSV LOCATION 'not-opened.csv'",
            "SELECT a FROM other WHERE a > 100",
            "CREATE TABLE prior AS VALUES (0)",
            "DROP TABLE prior",
            "CREATE TABLE Events AS SELECT true AS stale",
            "CREATE OR REPLACE TABLE events AS SELECT column1 AS value, column2 AS time FROM (SELECT * FROM (VALUES (1, TIMESTAMP '2022-01-01 00:00:30'), (2, TIMESTAMP '2022-01-02 00:00:00')) AS sq) AS sq",
            "SELECT * FROM events SORT BY time",
            "SET datafusion.sql_parser.dialect = 'PostgreSQL'",
        ]);
        history[1].expected = StatementExpect::Error(sqllogictest::ExpectedError::Multiline(
            "DataFusion error: Error during planning: Unsupported value Null".into(),
        ));
        let sort = history.len() - 2;
        history[sort].expected = StatementExpect::Error(sqllogictest::ExpectedError::Multiline(
            "DataFusion error: This feature is not implemented: SORT BY".into(),
        ));
        let refs = BTreeSet::from(["events".into()]);
        let catalog = historical_error_catalog_56(&history, &session, &refs)
            .await
            .unwrap();
        assert_eq!(
            catalog.state().config_options().entries(),
            session.state().config_options().entries()
        );
        let provider = catalog.table_provider("events").await.unwrap();
        let schema = provider.schema();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "value");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).name(), "time");
        assert_eq!(
            schema.field(1).data_type(),
            &DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None)
        );
        let table = provider.downcast_ref::<MemTable>().unwrap();
        assert_eq!(table.batches.len(), 1);
        assert!(table.batches[0].read().await.is_empty());
        assert!(!catalog.table_exist("other").unwrap());
        assert!(!catalog.table_exist("prior").unwrap());
        assert!(!session.table_exist("events").unwrap());
    }

    #[tokio::test]
    async fn historical_catalog_uses_create_settings_not_later_resets() {
        let session = SessionContext::new();
        let history = generation_history(&[
            "SET datafusion.sql_parser.enable_ident_normalization = false",
            "SET datafusion.sql_parser.parse_float_as_decimal = true",
            "CREATE TABLE X AS SELECT 1.25 AS Price",
            "RESET datafusion.sql_parser.enable_ident_normalization",
            "RESET datafusion.sql_parser.parse_float_as_decimal",
            "CREATE TABLE x (k INT NOT NULL)",
        ]);
        let refs = BTreeSet::from(["X".into(), "x".into()]);
        let catalog = historical_error_catalog_56(&history, &session, &refs)
            .await
            .unwrap();
        let upper = catalog
            .table_provider(TableReference::bare("X"))
            .await
            .unwrap()
            .schema();
        let lower = catalog.table_provider("x").await.unwrap().schema();
        assert_eq!(upper.field(0).name(), "Price");
        assert!(matches!(
            upper.field(0).data_type(),
            DataType::Decimal128(_, 2)
        ));
        assert_eq!(lower.field(0).data_type(), &DataType::Int32);
        assert!(!lower.field(0).is_nullable());
    }

    #[tokio::test]
    async fn historical_catalog_blocks_unsafe_sources_effects_and_stale_bindings() {
        let session = SessionContext::new();
        let refs = BTreeSet::from(["t".into()]);
        let create = "CREATE TABLE t AS SELECT 1 AS k";
        for sql in [
            "DROP TABLE t",
            "DROP TABLE IF EXISTS t",
            "DROP TABLE missing",
            "DROP TABLE t CASCADE",
            "DROP TABLE t, other",
            "DROP TABLE public.t",
            "DROP TABLE \"t\"",
            "CREATE TABLE t AS VALUES (2)",
            "CREATE OR REPLACE TABLE t AS SELECT k FROM t",
            "CREATE OR REPLACE TABLE t AS SELECT * FROM read_parquet('forbidden')",
            "CREATE OR REPLACE TABLE t AS SELECT (SELECT 1)",
            "CREATE OR REPLACE TABLE t AS SELECT random() AS k",
            "CREATE OR REPLACE TABLE t AS SELECT * FROM (VALUES (random())) AS x",
            "CREATE OR REPLACE TABLE t AS SELECT * FROM (VALUES (1)) AS v WHERE false",
            "CREATE OR REPLACE TABLE t AS SELECT 1 INTO other",
            "CREATE OR REPLACE TABLE t AS SELECT 2; DROP TABLE t",
            "CREATE OR REPLACE TABLE t (k INT DEFAULT 1)",
            "CREATE OR REPLACE TABLE public.t AS SELECT 1",
            "INSERT INTO t VALUES (1)",
            "ALTER TABLE t RENAME TO other",
            "SELECT k INTO other FROM t",
            "SET datafusion.sql_parser.dialect = 'Spark'",
        ] {
            let history = generation_history(&[create, sql]);
            assert!(
                historical_error_catalog_56(&history, &session, &refs)
                    .await
                    .is_err(),
                "{sql}"
            );
        }
        for (index, mut history) in [
            (0, generation_history(&[create])),
            (1, generation_history(&[create, "DROP TABLE t", create])),
        ] {
            history[index].expected = StatementExpect::Error(sqllogictest::ExpectedError::Empty);
            assert!(historical_error_catalog_56(&history, &session, &refs)
                .await
                .is_err());
            history[index].expected = StatementExpect::Count(0);
            assert!(historical_error_catalog_56(&history, &session, &refs)
                .await
                .is_err());
            history[index].expected = StatementExpect::Ok;
            history[index].usable = false;
            assert!(historical_error_catalog_56(&history, &session, &refs)
                .await
                .is_err());
        }
        for sql in [
            "CREATE EXTERNAL TABLE t STORED AS CSV LOCATION 'not-opened.csv'",
            "CREATE TABLE \"t\" AS SELECT 1 AS k",
            "CREATE TABLE public.t AS SELECT 1 AS k",
        ] {
            assert!(
                historical_error_catalog_56(&generation_history(&[sql]), &session, &refs)
                    .await
                    .is_err(),
                "{sql}"
            );
        }
    }
}
