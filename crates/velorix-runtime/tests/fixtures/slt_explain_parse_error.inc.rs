// DF56 can reject FORMAT before returning an AST (including Configuration
// errors). Never dispatch the suffix or use a repaired SQL string as evidence.
async fn matched_explain_parse_error_56(
    history: &[EarlierStatement],
    sql: &str,
    expected: &QueryExpect<SltType>,
    parsed: &datafusion::error::DataFusionError,
) -> Option<serde_json::Value> {
    use datafusion::{error::DataFusionError, sql::parser::Statement as Df};
    use velorix_core::query::QueryError;
    use velorix_runtime::runtime_contract::{
        acquire_query_permit, explain_constant_query, extract_sql_referenced_tables,
    };

    fn kind(error: &DataFusionError) -> Option<&'static str> {
        // DFParser::expected attaches a span diagnostic to the SQL error.
        // Inspect only that transparent wrapper, never arbitrary error chains.
        // Message comparisons below still use the original outer errors.
        let cause = match error {
            DataFusionError::Diagnostic(_, source) => source.as_ref(),
            _ => error,
        };
        match cause {
            DataFusionError::SQL(..) if error.to_string().starts_with(
                "SQL error: ParserError(\"Expected: an explain format such as TREE, found: ",
            ) => Some("sql_parser"),
            DataFusionError::Configuration(reason)
                if reason.starts_with("Invalid explain format. ") => Some("configuration"),
            _ => None,
        }
    }

    let QueryExpect::Error(expected @ sqllogictest::ExpectedError::Inline(pattern)) = expected
    else {
        return None;
    };
    let parse_kind = kind(parsed)?;
    // A parse failure cannot establish single-statement or read-only status.
    // Admit only a single bare option followed by a separately checked query.
    let (verb, rest) = sql.trim_start().split_once(char::is_whitespace)?;
    let (option, rest) = rest.trim_start().split_once(char::is_whitespace)?;
    let (value, suffix) = rest.trim_start().split_once(char::is_whitespace)?;
    if !verb.eq_ignore_ascii_case("explain")
        || !option.eq_ignore_ascii_case("format")
        || !value.bytes().all(|b| match parse_kind {
            "sql_parser" => b.is_ascii_digit(),
            _ => b.is_ascii_alphabetic(),
        })
    {
        return None;
    }
    let suffix = suffix.trim();
    if suffix.strip_suffix(';').unwrap_or(suffix).contains(';') {
        return None;
    }
    let Df::Statement(inner) = explain_single_56(suffix)? else {
        return None;
    };
    if !matches!(inner.as_ref(), Statement::Query(_)) {
        return None;
    }
    let inner = inner.to_string();
    let scope = ExplainScope56::capture(history, &inner).await.ok()?;
    let session = scope.session;
    if !session.default_parser
        || !scope.setup.is_empty()
        || scope.scoped != inner
        || !extract_sql_referenced_tables(&inner, session.policy)
            .ok()?
            .is_empty()
    {
        return None;
    }

    // Both product admission and the serving path must fail in the parser
    // itself, not policy validation, local read checks or the planner.
    let QueryError::Engine(admission) = extract_sql_referenced_tables(sql, session.policy).err()?
    else {
        return None;
    };
    let admission = admission.downcast_ref::<DataFusionError>()?;
    if kind(admission)? != parse_kind || admission.to_string() != parsed.to_string() {
        return None;
    }
    let permit = acquire_query_permit(session.policy, None).ok()?;
    let QueryError::Engine(product) =
        explain_constant_query(sql, session.policy, &permit, session.options)
            .await
            .err()?
    else {
        return None;
    };
    let product = product.downcast_ref::<DataFusionError>()?;
    if kind(product)? != parse_kind || product.to_string() != parsed.to_string() {
        return None;
    }

    // DF56's FORMAT expectations are literal regexes. Reject even a matching
    // substring, wildcard or alternation; require the entire escaped message.
    let actual = format!("DataFusion error: {product}");
    let mut literal = String::new();
    for c in actual.chars() {
        if r"\.^$|?*+()[]{}".contains(c) {
            literal.push('\\');
        }
        literal.push(c);
    }
    if pattern.as_str() != literal || !expected.is_match(&actual, None) {
        return None;
    }
    Some(json!({
        "expected":format!("{expected:?}"), "actual":actual, "parse_kind":parse_kind,
        "input_kind":"constant", "first_setup_taint":scope.taint.map(|item| item.reason)
    }))
}

#[tokio::test]
async fn explain_format_requires_exact_product_parse_error_and_replayed_session() {
    fn expectation(pattern: &str) -> QueryExpect<SltType> {
        sqllogictest::parse::<SltType>(&format!("query error {pattern}\nSELECT 1\n"))
            .unwrap()
            .into_iter()
            .find_map(|record| match record {
                Record::Query { expected, .. } => Some(expected),
                _ => None,
            })
            .unwrap()
    }

    let number = expectation(concat!(
        r#"DataFusion error: SQL error: ParserError\("Expected: an explain format "#,
        r#"such as TREE, found: 123 at Line: 1, Column: 16"\)"#,
    ));
    let sql = "explain format 123 select * from values (1);";
    let (status, detail) = check_explain_56(&[], sql, &number, None, None, None).await;
    assert_eq!(status, "matched_parse_error", "{detail}");
    assert_eq!(detail["parse_kind"], "sql_parser");
    assert_eq!(detail["input_kind"], "constant");
    assert_eq!(
        detail["actual"],
        r#"DataFusion error: SQL error: ParserError("Expected: an explain format such as TREE, found: 123 at Line: 1, Column: 16")"#
    );

    let sql = "explain format json select * from values (1);";
    let pattern = concat!(
        r"DataFusion error: Invalid or Unsupported Configuration: Invalid explain format\. ",
        r"Expected 'indent', 'tree', 'pgjson' or 'graphviz'\. Got 'json'",
    );
    let expected = expectation(pattern);
    let history = generation_history(&[
        "SET datafusion.explain.format = \"tree\"",
        "SET datafusion.explain.format = \"indent\"",
    ]);
    let (status, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
    assert_eq!(status, "matched_parse_error", "{detail}");
    assert_eq!(detail["parse_kind"], "configuration");

    let foo = expectation(&pattern.replace("'json'", "'foo'"));
    let (status, detail) = check_explain_56(
        &history, "explain format foo select * from values (1);", &foo, None, None, None,
    ).await;
    assert_eq!(status, "matched_parse_error", "{detail}");

    for wrong in [
        number,
        QueryExpect::Error(sqllogictest::ExpectedError::Empty),
        foo,
        expectation(&pattern.replace("'json'", "'.*'")),
        expectation("DataFusion error: Invalid or Unsupported Configuration"),
    ] {
        let (status, detail) = check_explain_56(&[], sql, &wrong, None, None, None).await;
        assert_eq!(status, "parse_error", "{detail}");
    }
    for bad in [
        "explain format json select 1; select 2",
        "explain format json drop table t",
        "explain format json select * from t",
        "explain format json select (",
    ] {
        let (status, detail) = check_explain_56(&[], bad, &expected, None, None, None).await;
        assert_ne!(status, "matched_parse_error", "{bad}: {detail}");
    }
    let unavailable = Some("unreplayed_session_state");
    let (status, detail) = check_explain_56(&[], sql, &expected, None, None, unavailable).await;
    assert_eq!(status, "parse_error", "{detail}");
    let mut unusable = history;
    unusable[0].usable = false;
    let dialect = generation_history(&["SET datafusion.sql_parser.dialect = 'PostgreSQL'"]);
    let invalid = generation_history(&["SET datafusion.explain.format = 'invalid'"]);
    for prefix in [&unusable, &dialect, &invalid] {
        let (status, detail) = check_explain_56(prefix, sql, &expected, None, None, None).await;
        assert_eq!(status, "parse_error", "{detail}");
    }
}
