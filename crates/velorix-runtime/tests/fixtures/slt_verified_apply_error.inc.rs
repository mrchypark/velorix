// A stateless projection reports an ExternalRuntime string for both scalar
// failures and infrastructure failures. Never certify the envelope alone.
mod verified_apply_error {
    use super::*;
    use datafusion::{
        common::DataFusionError,
        logical_expr::LogicalPlan,
        sql::sqlparser::ast::{FunctionArg, FunctionArgExpr, ObjectType},
    };
    use sqllogictest::ExpectedError;
    use velorix_core::standing_program::StandingProgramRuntimeError as RuntimeError;

    const EVALUATION: &str = "stateless expression evaluation failed: ";

    fn scalar(expr: &Expr) -> bool {
        match expr {
            Expr::Value(v) => matches!(
                v.value,
                SqlValue::Null | SqlValue::Number(_, false) | SqlValue::SingleQuotedString(_)
            ),
            Expr::UnaryOp { op: UnaryOperator::Minus, expr } => {
                matches!(expr.as_ref(), Expr::Value(v) if matches!(v.value, SqlValue::Number(_, false)))
            }
            _ => false,
        }
    }

    fn literal_array(expr: &Expr) -> bool {
        matches!(expr, Expr::Array(a) if a.elem.len() <= 32 && a.elem.iter().all(scalar))
    }

    fn literal_arg(arg: &FunctionArg) -> bool {
        let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg else {
            return false;
        };
        if scalar(expr) || literal_array(expr) {
            return true;
        }
        // No dynamic Arrow type, nested producer or arbitrary inner function.
        let Some((name, [FunctionArg::Unnamed(FunctionArgExpr::Expr(array)),
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(ty)))])) =
            plain_array_call(expr)
        else {
            return false;
        };
        name == "arrow_cast"
            && literal_array(array)
            && matches!(&ty.value, SqlValue::SingleQuotedString(s) if s == "LargeList(Float64)")
    }

    fn bounded_projection(sql: &str) -> bool {
        if sql.len() > 1024
            || !safe_query(sql)
            || velorix_core::view_plan::source_free_df_projection_sql(sql).is_err()
        {
            return false;
        }
        let Ok(Statement::Query(query)) = parse_one(sql) else {
            return false;
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            return false;
        };
        let [SelectItem::UnnamedExpr(expr)] = select.projection.as_slice() else {
            return false;
        };
        let Some((name, args)) = plain_array_call(expr) else {
            return false;
        };
        matches!(
            name.as_str(),
            "array_add" | "array_subtract" | "array_distance" | "cosine_distance"
                | "inner_product" | "array_position" | "array_positions" | "array_pop_back"
                | "array_pop_front" | "regexp_count" | "regexp_instr" | "regexp_like"
        ) && (1..=5).contains(&args.len()) && args.iter().all(literal_arg)
    }

    // An empty scoped setup alone does not prove a default session: a SET
    // may have been omitted. Never replay this history or clear its taint.
    fn default_context(history: &[EarlierStatement]) -> bool {
        history.iter().all(|item| {
            item.usable && match parse_one(&item.sql) {
                Ok(Statement::CreateTable(_) | Statement::Insert(_)) => {
                    item.expected == StatementExpect::Ok && safe_setup(&item.sql)
                }
                Ok(Statement::Drop { object_type: ObjectType::Table, .. }) => {
                    item.expected == StatementExpect::Ok
                }
                Ok(Statement::Query(_)) => {
                    matches!(item.expected, StatementExpect::Error(_)) && safe_query(&item.sql)
                }
                _ => false,
            }
        })
    }

    async fn execution_error(sql: &str) -> Option<DataFusionError> {
        let ctx = SessionContext::new();
        let state = ctx.state();
        let logical = state.create_logical_plan(sql).await.ok()?;
        let LogicalPlan::Projection(projection) = &logical else {
            return None;
        };
        if projection.expr.len() != 1
            || !matches!(projection.input.as_ref(), LogicalPlan::EmptyRelation(e) if e.produce_one_row)
        {
            return None;
        }
        // In particular, errors from constant folding during optimization
        // cannot stand in for an execution error, even with identical text.
        let physical = state.create_physical_plan(&logical).await.ok()?;
        datafusion::physical_plan::collect(physical, ctx.task_ctx()).await.err()
    }

    fn agrees(native: &str, oracle: &DataFusionError, expected: &ExpectedError) -> bool {
        let DataFusionError::Execution(payload) = oracle else {
            return false;
        };
        let diagnostic = oracle.strip_backtrace();
        if native != diagnostic || payload.is_empty() {
            return false;
        }
        let driver = format!("DataFusion error: {diagnostic}");
        // Only literal diagnostic prefixes in this subset. A wildcard, empty
        // expectation or match on the generic driver prefix is not evidence.
        match expected {
            ExpectedError::Inline(pattern) => {
                let prefix = pattern.as_str();
                let prefix = prefix.strip_prefix("DataFusion error: ").unwrap_or(prefix);
                let prefix = prefix.strip_prefix("Execution error: ").unwrap_or(prefix);
                !prefix.trim().is_empty()
                    && payload.starts_with(prefix)
                    && expected.is_match(&driver, None)
            }
            ExpectedError::Multiline(text) => text == &driver && expected.is_match(&driver, None),
            _ => false,
        }
    }

    pub(super) async fn check(
        case: &AdaptedCase,
        expected: &ExpectedError,
        result: &ProductErrorResult,
        history: &[EarlierStatement],
    ) -> bool {
        let Err(("runtime_apply", error)) = result else {
            return false;
        };
        let Some(RuntimeError::ExternalRuntime { reason }) = error.downcast_ref::<RuntimeError>()
        else {
            return false;
        };
        let Some(native) = reason.strip_prefix(EVALUATION) else {
            return false;
        };
        if !native.starts_with("Execution error: ")
            || !case.tables.is_empty()
            || !case.setup_sql.is_empty()
            || matches!(expected, ExpectedError::Empty)
            || !bounded_projection(&case.query_sql)
            || !default_context(history)
        {
            return false;
        }
        matches!(
            AssertUnwindSafe(execution_error(&case.query_sql)).catch_unwind().await,
            Ok(Some(oracle)) if agrees(native, &oracle, expected)
        )
    }

    const ADD: &str = "SELECT array_add([1.0, 2.0], [10.0, 20.0, 30.0]);";
    const PREFIX: &str = "array_add requires both list inputs to have the same length per row";

    #[tokio::test]
    async fn confirms_only_independently_executed_default_scalars() {
        let fixture = format!(
            "query error {PREFIX}\n{ADD}\n\n\
             query error array_subtract requires both list inputs to have the same length per row\n\
             SELECT array_subtract([1.0, 2.0], [10.0, 20.0, 30.0]);\n\n\
             query error DataFusion error: Execution error: Regular expression did not compile: regex parse error:\n\
             SELECT regexp_count('abc', 'a(b');\n"
        );
        let rows = ordered_dag_records(&fixture, 0).await;
        assert_eq!(rows.len(), 3);
        for row in rows {
            assert_eq!(row["outcome"], "passed", "{row}");
            assert_eq!(row["native_admission_attempted"], true);
            assert_eq!(row["native_query_execution_attempted"], true);
            assert_eq!(
                row["detail"],
                "constant_scalar_error_and_independent_execution_match_official_expected"
            );
        }
    }

    #[tokio::test]
    async fn never_clears_isolation_or_borrows_a_session() {
        let query = format!("query error {PREFIX}\n{ADD}\n");
        let rows = ordered_dag_records(
            &format!("statement ok\nCREATE TABLE t (n INT);\n\n{query}"),
            0,
        ).await;
        assert_eq!(rows[0]["outcome"], "isolated_pass", "{}", rows[0]);
        assert_eq!(rows[0]["prior_setup_unverified"], true);

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("suite");
        fs::create_dir_all(root.join("spark")).unwrap();
        fs::write(root.join("spark/apply.slt"), &query).unwrap();
        fs::write(
            root.join("setting.slt"),
            format!("statement ok\nSET datafusion.sql_parser.dialect = 'generic';\n\n{query}"),
        ).unwrap();
        let counts = inventory(&root, &dir.path().join("report.jsonl")).await.unwrap();
        assert_eq!(counts.get("adapter_blocked"), Some(&2), "{counts:?}");
    }

    #[tokio::test]
    async fn rejects_wrong_or_vacuous_expectations_and_preserves_prior_failure() {
        let rows = ordered_dag_records(
            &format!(
                "query error wrong payload\n{ADD}\n\nquery error .*\n{ADD}\n\n\
                 query error\n{ADD}\n\nquery error {PREFIX}\n{ADD}\n"
            ),
            0,
        ).await;
        assert_eq!(rows.len(), 4);
        for row in &rows[..3] {
            assert_eq!(row["outcome"], "adapter_blocked", "{row}");
        }
        assert_eq!(rows[3]["outcome"], "isolated_pass");
        assert_eq!(rows[3]["prior_query_unverified"], true);
    }

    #[tokio::test]
    async fn requires_typed_apply_and_complete_execution_diagnostic() {
        let mut case = adapt_blocks(&[SlTBlock::Query {
            header: "query II".into(),
            sql: ADD.into(),
            expected: Vec::new(),
        }]).unwrap();
        let result = product_error_case(&case, &NativeAttempts::default()).await;
        let Err(("runtime_apply", error)) = &result else {
            panic!("unexpected native result: {result:?}");
        };
        let Record::Query { expected: QueryExpect::Error(expected), .. } =
            sqllogictest::parse::<SltType>(&format!("query error {PREFIX}\n{ADD}\n"))
                .unwrap().remove(0)
        else {
            panic!("missing expectation");
        };
        assert!(check(&case, &expected, &result, &[]).await);
        let fake = |stage: &'static str, reason: String| -> ProductErrorResult {
            Err((stage, RuntimeError::ExternalRuntime { reason }.into()))
        };
        let native = format!("Execution error: {PREFIX}, got 2 and 3 at row 0");
        for bad in [
            Ok(()),
            Err(("runtime_apply", DynError::from(error.to_string()))),
            fake("admission", format!("{EVALUATION}{native}")),
            fake("runtime_create", format!("{EVALUATION}{native}")),
            fake("runtime_snapshot", format!("{EVALUATION}{native}")),
            fake("runtime_apply", native.clone()),
            fake("runtime_apply", format!("{EVALUATION}{native} extra")),
            fake("runtime_apply", format!("{EVALUATION}weight array must match batch row count")),
        ] {
            assert!(!check(&case, &expected, &bad, &[]).await, "{bad:?}");
        }
        assert!(!agrees(&native, &DataFusionError::Plan(native.clone()), &expected));
        case.setup_sql.push("SELECT 1".into());
        assert!(!check(&case, &expected, &result, &[]).await);
        case.setup_sql.clear();
        case.query_sql = "SELECT array_add([1.0], [2.0]);".into();
        assert!(!check(&case, &expected, &result, &[]).await);
        case.query_sql = "SELECT array_add([1]);".into();
        assert!(!check(&case, &expected, &result, &[]).await);
    }

    #[test]
    fn excludes_other_scopes_and_producers() {
        for sql in [
            "SELECT array_pop_back(NULL) FROM t",
            "SELECT array_pop_back(NULL), array_pop_front(NULL)",
            "SELECT array_pop_back(NULL) WHERE false",
            "SELECT array_pop_back(NULL) OVER ()",
            "SELECT array_pop_back((SELECT NULL))",
            "SELECT array_pop_back(range(1000000))",
            "SELECT array_pop_back([random()])",
            "SELECT array_distance([1], arrow_cast([1], 'Int64'))",
            "SELECT array_pop_back(NULL); DELETE FROM t",
            "DELETE FROM t",
        ] {
            assert!(!bounded_projection(sql), "{sql}");
        }
        for sql in ["DELETE FROM t", "RESET datafusion.sql_parser.dialect", "SET x = 1"] {
            assert!(!default_context(&[EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            }]));
        }
    }
}
