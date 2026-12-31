// The default parser and session parser may disagree about a prior error.
// Never dispatch that SQL: only the error from the verified stage is evidence.
async fn verify_prior_error_56(
    history: &[EarlierStatement],
    item: &EarlierStatement,
    oracle: &SessionContext,
) -> Result<(), String> {
    use datafusion::{
        common::{config::Dialect, TableReference},
        error::DataFusionError,
        sql::{parser::DFParserBuilder, sqlparser::dialect::dialect_from_str},
    };

    let StatementExpect::Error(expected) = &item.expected else {
        return Err("prior_statement_parse_unsupported".into());
    };
    if !item.usable {
        return Err("prior_condition_connection_or_retry_unsupported".into());
    }
    let state = oracle.state();
    let options = &state.config_options().sql_parser;
    if options.dialect == Dialect::Spark {
        return Err("prior_statement_spark_unsupported".into());
    }
    // Use the session's parser settings, but retain the statement count:
    // sql_to_statement's zero/multiple-statement errors are not parse failures.
    let dialect =
        dialect_from_str(options.dialect.as_ref()).ok_or("prior_statement_unknown_dialect")?;
    let parsed = DFParserBuilder::new(item.sql.as_str())
        .with_dialect(dialect.as_ref())
        .with_recursion_limit(options.recursion_limit.get())
        .build()
        .and_then(|mut parser| parser.parse_statements());
    let error = match parsed {
        // Includes EXPLAIN option validation, even when the variant is Plan.
        Err(error) => error,
        Ok(statements) if statements.len() != 1 => return Err("prior_multiple_statements".into()),
        Ok(mut statements) if statements.front().is_some_and(prior_literal_explain_56) => {
            // Some option conflicts are diagnosed only by the planner. Check
            // the inner literal query first so a bad input cannot stand in for
            // the required option error. Never execute EXPLAIN or its input.
            let outer = statements.pop_front().unwrap();
            let datafusion::sql::parser::Statement::Explain(explain) = &outer else {
                unreachable!()
            };
            let isolated = SessionContext::new_with_config(state.config().clone());
            let planner = isolated.state();
            planner
                .statement_to_plan(explain.statement.as_ref().clone())
                .await
                .map_err(|err| format!("prior_explain_invalid_input: {err}"))?;
            match planner.statement_to_plan(outer).await {
                Err(err)
                    if matches!(
                        err.find_root(),
                        DataFusionError::Plan(_) | DataFusionError::NotImplemented(_)
                    ) =>
                {
                    err
                }
                _ => return Err("prior_explain_option_error_unverified".into()),
            }
        }
        Ok(mut statements) => {
            let statement = statements.pop_front().unwrap();
            let Some((table, column)) =
                prior_order_input_56(&statement, options.enable_ident_normalization)
            else {
                return Err(format!(
                    "prior_statement_parse_failed_outside_parser: sql={:?}",
                    item.sql
                ));
            };
            let refs = BTreeSet::from([table.clone()]);
            let catalog = historical_error_catalog_56(history, oracle, &refs).await?;
            // USING can be rejected before the sort key is bound. An absent
            // column must not produce a false match, even for 'statement error'.
            let provider = catalog
                .table_provider(TableReference::bare(table.as_str()))
                .await
                .map_err(|e| e.to_string())?;
            if provider.schema().field_with_name(&column).is_err() {
                return Err(format!(
                    "prior_statement_missing_sort_key: {table}.{column}"
                ));
            }
            let Err(error) = catalog.state().statement_to_plan(statement).await else {
                return Err(format!(
                    "prior_statement_parse_expectation_unverified: sql={:?}, planning succeeded",
                    item.sql
                ));
            };
            if !matches!(error.find_root(), DataFusionError::NotImplemented(_)) {
                return Err(format!(
                    "prior_statement_parse_failed_outside_parser: sql={:?}, actual={}",
                    item.sql,
                    error.strip_backtrace()
                ));
            }
            error
        }
    };
    let actual = format!("DataFusion error: {}", error.strip_backtrace());
    if !expected.is_match(&actual, None) {
        return Err(format!(
            "prior_statement_parse_expectation_unverified: sql={:?}, actual={actual:?}",
            item.sql
        ));
    }
    Ok(())
}

fn prior_literal_explain_56(stmt: &datafusion::sql::parser::Statement) -> bool {
    use datafusion::sql::parser::Statement as Df;
    let Df::Explain(explain) = stmt else {
        return false;
    };
    let Df::Statement(input) = explain.statement.as_ref() else {
        return false;
    };
    let Statement::Query(query) = input.as_ref() else {
        return false;
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    if !matches!(
        select.projection.as_slice(),
        [SelectItem::UnnamedExpr(Expr::Value(_))]
    ) {
        return false;
    }
    let Ok(Statement::Query(mut model)) = parse_one("SELECT 1") else {
        return false;
    };
    let SetExpr::Select(plain) = model.body.as_mut() else {
        return false;
    };
    plain.projection.clone_from(&select.projection);
    &model == query
}

// A closed AST shape for PostgreSQL ORDER BY USING. The model is only a
// whitelist; the planner receives the original, unmodified session AST.
fn prior_order_input_56(
    statement: &datafusion::sql::parser::Statement,
    normalize: bool,
) -> Option<(String, String)> {
    use datafusion::sql::{
        parser::Statement as Df,
        sqlparser::ast::{OrderByKind, OrderBySort, TableFactor},
    };
    let Df::Statement(inner) = statement else {
        return None;
    };
    let Statement::Query(query) = inner.as_ref() else {
        return None;
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let TableFactor::Table { name, .. } = &select.from.first()?.relation else {
        return None;
    };
    let folded = simple_relation_name(name)?;
    let order = query.order_by.as_ref()?;
    let OrderByKind::Expressions(keys) = &order.kind else {
        return None;
    };
    let [key] = keys.as_slice() else { return None };
    let Expr::Identifier(column) = &key.expr else {
        return None;
    };
    if column.quote_style.is_some()
        || order.interpolate.is_some()
        || key.with_fill.is_some()
        || !matches!(key.options.sort, Some(OrderBySort::Using(_)))
    {
        return None;
    }

    let Statement::Query(mut model) = parse_one("SELECT * FROM input").ok()? else {
        return None;
    };
    let SetExpr::Select(plain) = model.body.as_mut() else {
        return None;
    };
    let TableFactor::Table { name: slot, .. } = &mut plain.from[0].relation else {
        return None;
    };
    slot.clone_from(name);
    model.order_by.clone_from(&query.order_by);
    if &model != query {
        return None;
    }
    Some(if normalize {
        (folded, column.value.to_ascii_lowercase())
    } else {
        (name.to_string(), column.value.clone())
    })
}

#[tokio::test]
async fn prior_parser_56_checks_each_explain_option_diagnostic() {
    use datafusion::common::config::Dialect;
    let mut config = datafusion::prelude::SessionConfig::new();
    config.options_mut().sql_parser.dialect = Dialect::PostgreSQL;
    let oracle = SessionContext::new_with_config(config);
    for (sql, diagnostic) in [
        (
            "EXPLAIN (BUFFERS) SELECT 1;",
            "DataFusion error: This feature is not implemented: EXPLAIN option BUFFERS is not supported by DataFusion",
        ),
        (
            "EXPLAIN (LEVEL dev) SELECT 1;",
            "DataFusion error: Error during planning: EXPLAIN option LEVEL requires ANALYZE",
        ),
        (
            "EXPLAIN (COSTS maybe) SELECT 1;",
            "DataFusion error: Error during planning: expected boolean for EXPLAIN option costs, got 'maybe'",
        ),
    ] {
        // The pinned single-line patterns are not exact multiline errors.
        // In particular, DF56 appends a METRICS hint to the BUFFERS message.
        let expectation = |pattern: &str| {
            let script = format!("statement error {pattern}\n{sql}\n");
            let records = sqllogictest::parse::<SltType>(&script).unwrap();
            let Record::Statement { expected, .. } = &records[0] else {
                panic!("expected an SLT statement");
            };
            expected.clone()
        };
        let mut item = EarlierStatement {
            sql: sql.into(),
            expected: expectation(diagnostic),
            usable: true,
        };
        verify_prior_error_56(&[], &item, &oracle)
            .await
            .unwrap();
        item.expected =
            expectation("DataFusion error: Error during planning: unknown EXPLAIN option: FOO");
        assert!(
            verify_prior_error_56(&[], &item, &oracle)
                .await
                .is_err(),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn prior_parser_56_any_error_cannot_authorize_planning_or_incomplete_inputs() {
    use datafusion::common::config::Dialect;
    let mut config = datafusion::prelude::SessionConfig::new();
    config.options_mut().sql_parser.dialect = Dialect::PostgreSQL;
    let oracle = SessionContext::new_with_config(config);
    let history = generation_history(&[
        "CREATE TABLE t AS VALUES (1)",
        "SET datafusion.sql_parser.dialect = 'PostgreSQL'",
    ]);
    let failure = |sql: &str| EarlierStatement {
        sql: sql.into(),
        expected: StatementExpect::Error(sqllogictest::ExpectedError::Empty),
        usable: true,
    };
    verify_prior_error_56(
        &history,
        &failure("SELECT * FROM t ORDER BY column1 USING <;"),
        &oracle,
    )
    .await
    .unwrap();
    for sql in [
        "SELECT 1;",
        "SELECT 1; SELECT 2;",
        "EXPLAIN ANALYZE SELECT * FROM absent;",
        "SELECT * FROM absent ORDER BY column1 USING <;",
        "SELECT * FROM t ORDER BY missing USING <;",
        "SELECT * FROM t ORDER BY random() USING <;",
        "SELECT * FROM t ORDER BY column1 USING <; DROP TABLE t;",
        "WITH x AS (SELECT * FROM t) SELECT * FROM x ORDER BY column1 USING <;",
    ] {
        assert!(
            verify_prior_error_56(&history, &failure(sql), &oracle)
                .await
                .is_err(),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn prior_parser_56_does_not_certify_spark_parse_failures() {
    let mut config = datafusion::prelude::SessionConfig::new();
    config.options_mut().sql_parser.dialect = datafusion::common::config::Dialect::Spark;
    let oracle = SessionContext::new_with_config(config);
    let item = EarlierStatement {
        sql: "CREATE EXTERNAL TABLE missing_location STORED AS CSV".into(),
        expected: StatementExpect::Error(sqllogictest::ExpectedError::Empty),
        usable: true,
    };
    assert_eq!(
        verify_prior_error_56(&[], &item, &oracle)
            .await
            .unwrap_err(),
        "prior_statement_spark_unsupported"
    );
}
