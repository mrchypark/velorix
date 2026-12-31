include!("slt_explain_copy_history.inc.rs");
include!("slt_explain_copy_history_tests.inc.rs");

#[tokio::test]
async fn explain_partition_estimates_replay_set_reset_and_reject_invalid_values() {
    const KEY: &str = "datafusion.execution.use_row_number_estimates_to_optimize_partitioning";
    let default = SessionContext::new()
        .state()
        .config_options()
        .execution
        .use_row_number_estimates_to_optimize_partitioning;
    let set = format!("SET {KEY} = {}", !default);
    let reset = format!("RESET {KEY}");
    let history = generation_history(&[&set, &reset]);
    for (prefix, expected) in [(0, default), (1, !default), (2, default)] {
        let mut session = ExplainSession56::default();
        relation_scope_with_explain(&history[..prefix], "SELECT 1", Some(&mut session))
            .await
            .unwrap();
        assert_eq!(
            session
                .options
                .use_row_number_estimates_to_optimize_partitioning,
            Some(expected)
        );
    }

    let invalid = format!("SET {KEY} = 'not_a_boolean'");
    let mut session = ExplainSession56::default();
    let history = generation_history(&[&set, &invalid]);
    assert!(
        relation_scope_with_explain(&history, "SELECT 1", Some(&mut session))
            .await
            .is_err()
    );
    assert_eq!(
        session
            .options
            .use_row_number_estimates_to_optimize_partitioning,
        None
    );
}

fn explain_single_56(sql: &str) -> Option<datafusion::sql::parser::Statement> {
    let mut statements = datafusion::sql::parser::DFParser::parse_sql(sql).ok()?;
    if statements.len() != 1 {
        return None;
    }
    statements.pop_front()
}

// DataFusion owns the EXPLAIN grammar. Require the inner query to
// round-trip through the independent read-only checker; a parse failure
// is not evidence of purity (session_mutation_reason can return None).
fn explain_read_input_56(statement: &datafusion::sql::parser::Statement) -> Option<String> {
    use datafusion::sql::parser::Statement as Df;
    let Df::Explain(plan) = statement else {
        return None;
    };
    let Df::Statement(inner) = plan.statement.as_ref() else {
        return None;
    };
    if plan.options.analyze || !matches!(inner.as_ref(), Statement::Query(_)) {
        return None;
    }
    let text = inner.to_string();
    (safe_query(&text)
        && parse_one(&text).ok().as_ref() == Some(inner.as_ref())
        && session_mutation_reason(&text).is_none())
    .then_some(text)
}

// The ordinary read-only proof does not bound recursion. Inspect every query
// node, including derived tables, CTE bodies and expression subqueries. Only
// the separate, whole-statement counter model may admit a recursive prefix.
fn explain_prior_recursive_56(statement: &Statement) -> bool {
    use datafusion::sql::sqlparser::ast::{Query, Visit, Visitor};
    use std::ops::ControlFlow;

    struct RecursiveWith;
    impl Visitor for RecursiveWith {
        type Break = ();

        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            if query.with.as_ref().is_some_and(|with| with.recursive) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
    }
    statement.visit(&mut RecursiveWith).is_break()
}

// Prior query records only. Neither the statement nor a reconstructed model
// goes to a planner. In particular an EXPLAIN of a sink does not create a
// file, establish a producer, or authorize a later read of its destination.
fn explain_inert_prior_56(
    statement: &datafusion::sql::parser::Statement,
    expected: &QueryExpect<SltType>,
) -> Option<()> {
    use datafusion::sql::parser::{CopyToSource, Statement as Df};

    let Df::Explain(plan) = statement else {
        return None;
    };
    if plan.options.analyze
        || !matches!(expected, QueryExpect::Results { types, label: None, .. }
            if types.as_slice() == [SltType('T'), SltType('T')])
    {
        return None;
    }
    match plan.statement.as_ref() {
        Df::CopyTo(copy) => {
            let (stem, extension) = copy
                .target
                .strip_prefix("test_files/scratch/")?
                .rsplit_once('.')?;
            let CopyToSource::Query(query) = &copy.source else {
                return None;
            };
            let SetExpr::Values(values) = query.body.as_ref() else {
                return None;
            };
            let width = values.rows.first()?.len();
            (matches!(extension, "csv" | "json" | "arrow")
                && stem.split('/').all(scratch_component_56)
                && copy.options.is_empty()
                && copy.partitioned_by.is_empty()
                && copy.stored_as.is_none()
                && bare_values_query(query)
                && values.rows.len() <= 64
                && (1..=16).contains(&width)
                && values.rows.iter().all(|row| {
                    row.len() == width
                        && row.iter().all(|cell| {
                            matches!(cell, Expr::Value(v) if matches!(&v.value,
                                SqlValue::Number(_, false) | SqlValue::SingleQuotedString(_)))
                        })
                }))
            .then_some(())
        }
        Df::Statement(inner) => {
            // A closed integer counter, not arbitrary recursive SQL. Check
            // the full AST so no extra branch, call, source or clause can
            // hide behind the recursive reference (explain_tree.slt:1573).
            let Statement::Query(query) = inner.as_ref() else {
                return None;
            };
            let with = query.with.as_ref()?;
            let [cte] = with.cte_tables.as_slice() else {
                return None;
            };
            let SetExpr::SetOperation { left, right, .. } = cte.query.body.as_ref() else {
                return None;
            };
            let (SetExpr::Select(seed), SetExpr::Select(step)) = (left.as_ref(), right.as_ref())
            else {
                return None;
            };
            let [SelectItem::ExprWithAlias { alias, .. }] = seed.projection.as_slice() else {
                return None;
            };
            let Expr::BinaryOp { right, .. } = step.selection.as_ref()? else {
                return None;
            };
            let Expr::Value(value) = right.as_ref() else {
                return None;
            };
            let SqlValue::Number(limit, false) = &value.value else {
                return None;
            };
            let name = &cte.alias.name;
            if !with.recursive
                || !limit.parse::<u16>().is_ok_and(|n| (1..=1024).contains(&n))
                || [name, alias].iter().any(|id| {
                    id.quote_style.is_some() || !scratch_component_56(&id.value)
                })
            {
                return None;
            }
            let model = parse_one(&format!(
                "WITH RECURSIVE {name} AS (SELECT 1 AS {alias} UNION ALL \
                 SELECT {alias} + 1 AS {alias} FROM {name} WHERE {alias} < {limit}) \
                 SELECT * FROM {name}"
            ))
            .ok()?;
            (&model == inner.as_ref()).then_some(())
        }
        _ => None,
    }
}

// Only accept literal settings whose effective values ExplainSession56
// transfers. This is a closed grammar, not a test for a key prefix. The
// settings are effects: retain even repeated SETs and RESETs in the oracle.
fn explain_plan_setting_56(sql: &str) -> bool {
    let sql = sql.trim();
    let sql = sql
        .strip_suffix(';')
        .unwrap_or(sql)
        .trim_end()
        .to_ascii_lowercase();
    let Some((verb, rest)) = sql.split_once(char::is_whitespace) else {
        return false;
    };
    let (key, value) = match verb {
        "set" => match rest.split_once('=') {
            Some((key, value)) => (key.trim(), Some(value.trim())),
            None => return false,
        },
        "reset" => (rest.trim(), None),
        _ => return false,
    };
    match key {
        "datafusion.explain.format" => matches!(
            value,
            None | Some("tree" | "\"tree\"" | "'tree'" | "indent" | "'indent'")
        ),
        "datafusion.explain.tree_maximum_render_width" => matches!(value, None | Some("0" | "60")),
        "datafusion.explain.analyze_level" => matches!(value, None | Some("summary" | "dev")),
        "datafusion.explain.show_statistics"
        | "datafusion.explain.logical_plan_only"
        | "datafusion.explain.physical_plan_only"
        | "datafusion.execution.collect_statistics"
        | "datafusion.execution.parquet.pushdown_filters"
        | "datafusion.execution.use_row_number_estimates_to_optimize_partitioning"
        | "datafusion.optimizer.prefer_hash_join"
        | "datafusion.optimizer.prefer_existing_sort"
        | "datafusion.optimizer.join_reordering"
        | "datafusion.optimizer.repartition_joins"
        | "datafusion.optimizer.repartition_sorts"
        | "datafusion.optimizer.enable_physical_uncorrelated_scalar_subquery"
        | "datafusion.optimizer.enable_round_robin_repartition"
        | "datafusion.optimizer.enable_sort_pushdown"
        | "datafusion.optimizer.enable_join_dynamic_filter_pushdown"
        | "datafusion.optimizer.enable_topk_dynamic_filter_pushdown"
        | "datafusion.optimizer.enable_aggregate_dynamic_filter_pushdown"
        | "datafusion.optimizer.enable_dynamic_filter_pushdown" => {
            matches!(value, None | Some("true" | "false"))
        }
        "datafusion.execution.target_partitions" => {
            matches!(value, None | Some("1" | "2" | "3" | "4" | "8"))
        }
        "datafusion.execution.batch_size" => matches!(
            value,
            None | Some("1" | "2" | "3" | "4" | "10" | "40" | "128" | "8192")
        ),
        "datafusion.optimizer.hash_join_single_partition_threshold"
        | "datafusion.optimizer.hash_join_single_partition_threshold_rows" => {
            matches!(value, None | Some("0" | "1"))
        }
        "datafusion.optimizer.preserve_file_partitions" => matches!(value, None | Some("0" | "1" | "10")),
        "datafusion.optimizer.subset_repartition_threshold" => matches!(value, None | Some("1" | "4")),
        "datafusion.optimizer.max_passes" => matches!(value, None | Some("0" | "1" | "3")),
        _ => false,
    }
}

// A plan-only gate for an unsafe_query prefix. The caller retains the original
// first_session_taint, prior_query_unverified, and all normal admission gates.
// Pass the *entire* expanded records[..index], not a slice starting at the
// first taint: history alone omits some queries and all non-SQL effects.
async fn explain_session_replayable(
    prefix: &[Record<SltType>],
    history: &[EarlierStatement],
    sql: &str,
) -> bool {
    use datafusion::sql::parser::Statement as Df;

    if prefix.len() > explain_copy_history_56::MAX_RECORDS
        || sql.len() > explain_copy_history_56::MAX_STATEMENT_BYTES
    {
        return false;
    }
    let Some(inner) = explain_single_56(sql)
        .as_ref()
        .and_then(explain_read_input_56)
    else {
        return false;
    };
    enum Effect<'a> {
        Write(Box<Statement>),
        Setting(&'a str),
    }
    let mut remaining = history.iter().peekable();
    let mut effects = Vec::new();
    let mut saw_query = false;
    let mut bytes = sql.len();
    for record in prefix {
        let (text, statement_expect) = match record {
            Record::Statement { conditions, .. } | Record::Query { conditions, .. }
                if skipped_by_condition(conditions) =>
            {
                continue;
            }
            Record::Statement {
                sql,
                connection: Connection::Default,
                retry: None,
                expected,
                ..
            } => (sql, Some(expected)),
            Record::Query {
                sql,
                connection: Connection::Default,
                retry: None,
                ..
            } => {
                saw_query = true;
                (sql, None)
            }
            Record::Comment { .. }
            | Record::Newline
            | Record::HashThreshold { .. }
            | Record::Control(Control::SortMode(_) | Control::ResultMode(_)) => continue,
            // Includes, substitution, connections, retries, system/let,
            // halt and unknown controls cannot be certified by SQL replay.
            _ => return false,
        };
        bytes = bytes.saturating_add(text.len());
        if text.len() > explain_copy_history_56::MAX_STATEMENT_BYTES
            || bytes > explain_copy_history_56::MAX_SQL_BYTES
        {
            return false;
        }
        let Some(parsed) = explain_single_56(text) else {
            return false;
        };
        let readonly = match &parsed {
            Df::Explain(plan) => {
                let ordinary = matches!(plan.statement.as_ref(), Df::Statement(stmt)
                    if !explain_prior_recursive_56(stmt));
                (ordinary && explain_read_input_56(&parsed).is_some())
                    || matches!(record, Record::Query { expected, .. }
                        if explain_inert_prior_56(&parsed, expected).is_some())
            }
            Df::Statement(stmt) => {
                let trimmed = text.trim();
                let describe = matches!(stmt.as_ref(), Statement::ExplainTable { .. })
                    && trimmed.strip_suffix(';').unwrap_or(trimmed)
                        .split_once(char::is_whitespace)
                        .is_some_and(|(verb, name)| {
                            verb.eq_ignore_ascii_case("describe") && scratch_component_56(name.trim())
                        });
                (safe_query(text) || describe)
                    && !explain_prior_recursive_56(stmt)
                    && parse_one(text).ok().as_ref() == Some(stmt.as_ref())
                    && session_mutation_reason(text).is_none()
            }
            _ => false,
        };
        if readonly && statement_expect.is_none() && remaining.peek().is_none_or(|s| s.sql != *text)
        {
            continue;
        }
        let Some(item) = remaining.next() else {
            return false;
        };
        if !item.usable
            || item.sql != *text
            || statement_expect.unwrap_or(&StatementExpect::Ok) != &item.expected
            || matches!(item.expected, StatementExpect::Error(_))
        {
            return false;
        }
        if readonly {
            continue;
        }
        if matches!(record, Record::Query { expected: QueryExpect::Error(_), .. }) {
            return false;
        }

        // DF56 parses RESET separately. Require a successful statement
        // expectation and an exact value grammar before any oracle replay.
        if matches!(&parsed, Df::Reset(_))
            || matches!(&parsed, Df::Statement(stmt)
                if matches!(stmt.as_ref(), Statement::Set(_) | Statement::Reset(_)))
        {
            if !matches!(
                statement_expect,
                Some(StatementExpect::Ok | StatementExpect::Count(0))
            )
                || !explain_plan_setting_56(text)
            {
                return false;
            }
            effects.push(Effect::Setting(text));
            continue;
        }

        // Never infer replay from the absence of a mutation reason. In
        // particular COPY is omitted by relation_scope, and EXECUTE may
        // reference an arbitrary prepared statement. Allow only local literal
        // setup and the existing validated initial INSERT SELECT path.
        let Df::Statement(stmt) = parsed else {
            return false;
        };
        if parse_one(text).ok().as_ref() != Some(stmt.as_ref()) {
            return false;
        }
        if literal_setup(item).is_none() {
            let Statement::Insert(insert) = stmt.as_ref() else {
                return false;
            };
            if initial_insert_select(&insert.table.to_string(), item).is_none() {
                return false;
            }
        }
        effects.push(Effect::Write(stmt));
    }
    if !saw_query || remaining.next().is_some() {
        return false;
    }

    // Scope can succeed after pruning unrelated writes or old generations.
    // Compare the entire ordered oracle stream (including duplicate writes
    // and settings that may precede a pruned write or an intervening RESET),
    // not just first_setup_taint. CREATE may have been re-rendered, and an
    // initial INSERT SELECT remains separate only on the oracle side.
    let Ok(scope) = ExplainScope56::capture(history, &inner).await else {
        return false;
    };
    scope.scoped == inner
        && scope.taint.is_none_or(|t| {
            matches!(
                t.reason,
                "preceding_readonly_query"
                    | "preceding_non_analyzed_explain"
                    | "read_only_metadata_statement"
                    | "oracle_only_session_setting"
            )
        })
        && scope.oracle.len() == effects.len()
        && scope.oracle
            .iter()
            .zip(effects)
            .all(|(replay, original)| match original {
                Effect::Write(stmt) => parse_one(replay).ok().as_ref() == Some(stmt.as_ref()),
                Effect::Setting(sql) => replay.as_str() == sql,
            })
}

#[tokio::test]
async fn explain_session_prior_plans_are_not_producers_or_verified_results() {
    let counter = "EXPLAIN WITH RECURSIVE nodes AS (SELECT 1 AS id UNION ALL \
        SELECT id + 1 AS id FROM nodes WHERE id < 10) SELECT * FROM nodes";
    let copy = "EXPLAIN COPY (VALUES (1, 'foo', 1, '2023-01-01'), (2, 'bar', 2, '2023-01-02')) \
        TO 'test_files/scratch/demo/1.csv';";
    let target = "EXPLAIN SELECT 1";
    for prior in [
        counter.to_owned(),
        copy.to_owned(),
        copy.replace(".csv", ".arrow"),
        copy.replace(".csv", ".json"),
    ] {
        let script = format!("query TT\n{prior}\n----\nnot a verified plan\n");
        let records = sqllogictest::parse::<SltType>(&script).unwrap();
        assert!(explain_session_replayable(&records, &[], target).await, "{prior}");
        let history = generation_history(&[&prior]);
        assert!(explain_session_replayable(&records, &history, target).await, "{prior}");
        assert!(ExplainScope56::capture(&history, "SELECT 1").await.unwrap().oracle.is_empty());
        if prior.starts_with("EXPLAIN COPY") {
            assert!(!explain_session_replayable(&records, &history, &prior).await);
        }
    }
    for prior in [
        copy.replace("EXPLAIN ", ""),
        copy.replace("EXPLAIN ", "EXPLAIN ANALYZE "),
        copy.replace("'foo'", "nextval('s')"),
        copy.replace("'bar'", "(SELECT 1)"),
        copy.replace("'bar'", "$1"),
        copy.replace("demo/", "../"),
        copy.replace("test_files/scratch/", "s3://"),
        copy.replace(";", " OPTIONS ('format.has_header' 'true');"),
        format!("{copy} DROP TABLE t"),
        counter.replace("id + 1", "set_config('k', 'v', false)"),
        counter.replace("id + 1", "id + 0"),
        counter.replace("id < 10", "id < 1000000000"),
        counter.replace("SELECT * FROM", "SELECT * INTO written FROM"),
    ] {
        let script = format!("query TT\n{prior}\n----\n");
        let records = sqllogictest::parse::<SltType>(&script).unwrap();
        assert!(!explain_session_replayable(&records, &[], target).await, "{prior}");
    }
}

#[tokio::test]
async fn explain_session_rejects_recursive_reads_below_the_root() {
    use datafusion::sql::parser::Statement as Df;

    let nested = "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL \
        SELECT n + 0 FROM r WHERE n < 10) SELECT * FROM r";
    let bounded = "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL \
        SELECT n + 1 AS n FROM r WHERE n < 10) SELECT * FROM r";
    for query in [
        format!("SELECT * FROM ({nested}) x"),
        format!("SELECT ({nested})"),
        format!("WITH a AS ({nested}) SELECT * FROM a"),
        format!("SELECT * FROM ({bounded}) x"),
    ] {
        let prior = format!("EXPLAIN {query}");
        let Some(Df::Explain(plan)) = explain_single_56(&prior) else {
            panic!("expected a parsed EXPLAIN: {prior}");
        };
        let Df::Statement(inner) = plan.statement.as_ref() else {
            panic!("expected an inner SQL statement: {prior}");
        };
        assert!(explain_prior_recursive_56(inner), "{prior}");
        let script = format!("query TT\n{prior}\n----\n");
        let records = sqllogictest::parse::<SltType>(&script).unwrap();
        let history = generation_history(&[&prior]);
        for prefix in [&history[..], &history[..0]] {
            assert!(!explain_session_replayable(&records, prefix, "EXPLAIN SELECT 1").await, "{prior}");
        }
    }
    let script = "query TT\nEXPLAIN SELECT * FROM (SELECT 1 AS n) x\n----\n";
    let records = sqllogictest::parse::<SltType>(script).unwrap();
    assert!(explain_session_replayable(&records, &[], "EXPLAIN SELECT 1").await);
}

#[tokio::test]
async fn explain_session_preserves_setting_order_and_exact_text_after_reset() {
    let create = "CREATE TABLE amounts AS VALUES (1), (2)";
    let set = "SET datafusion.explain.logical_plan_only = true";
    let reset = "RESET datafusion.explain.logical_plan_only;";
    let describe = "DESCRIBE amounts;";
    let target = "EXPLAIN SELECT * FROM amounts";
    let script = format!(
        "statement ok\n{create}\n\nquery TTT\n{describe}\n----\n\n\
         statement count 0\n{set}\n\nquery TT\n{target}\n----\n\n"
    );
    let mut history = generation_history(&[create, set, reset]);
    history[1].expected = StatementExpect::Count(0);
    let mut expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: vec!["logical_plan TableScan: amounts projection=[column1]".into()],
    };
    let records = sqllogictest::parse::<SltType>(&script).unwrap();
    assert!(explain_session_replayable(&records, &history[..2], target).await);
    let (status, detail) = check_explain_56(&history[..2], target, &expected, None, None, None).await;
    assert_eq!(status, "exact_text", "{detail}");

    let records = sqllogictest::parse::<SltType>(&format!("{script}statement ok\n{reset}\n")).unwrap();
    assert!(!explain_session_replayable(&records, &history[..2], target).await);
    assert!(explain_session_replayable(&records, &history, target).await);
    let (status, _) = check_explain_56(&history, target, &expected, None, None, None).await;
    assert_eq!(status, "text_mismatch");
    if let QueryExpect::Results { results, .. } = &mut expected {
        results.push("physical_plan DataSourceExec: partitions=1, partition_sizes=[1]".into());
    }
    let (status, detail) = check_explain_56(&history, target, &expected, None, None, None).await;
    assert_eq!(status, "exact_text", "{detail}");
    history.swap(1, 2);
    assert!(!explain_session_replayable(&records, &history, target).await);
}

#[tokio::test]
async fn explain_session_tree_settings_do_not_mask_unsafe_history() {
    let settings = [
        "set datafusion.explain.format = \"tree\";",
        "SET datafusion.explain.tree_maximum_render_width = 0",
        "SET datafusion.explain.tree_maximum_render_width = 60",
        "set datafusion.optimizer.prefer_hash_join = false;",
        "SET datafusion.explain.show_statistics = true;",
        "RESET datafusion.explain.show_statistics;",
        "RESET datafusion.optimizer.prefer_hash_join;",
        "RESET datafusion.explain.format;",
        "RESET datafusion.explain.tree_maximum_render_width;",
    ];
    let target = "EXPLAIN SELECT 1";
    let mut script = String::from("query TT\nEXPLAIN SELECT 1\n----\n\n");
    for sql in settings {
        script.push_str(&format!("statement ok\n{sql}\n\n"));
    }
    let records = sqllogictest::parse::<SltType>(&script).unwrap();
    let mut history = generation_history(&settings);
    assert!(explain_session_replayable(&records, &history, target).await);
    history[0].expected = StatementExpect::Count(1);
    let bad_count = script.replacen("statement ok", "statement count 1", 1);
    let records = sqllogictest::parse::<SltType>(&bad_count).unwrap();
    assert!(!explain_session_replayable(&records, &history, target).await);
    history[0].expected = StatementExpect::Ok;
    for sql in [
        "SET datafusion.explain.tree_maximum_render_width = 999999999",
        "SET datafusion.optimizer.prefer_hash_join = nextval('s')",
        "SET datafusion.explain.show_statistics = 'maybe'",
        "SET datafusion.execution.batch_size = 0",
        "SET datafusion.sql_parser.dialect = 'PostgreSQL'",
        "RESET ALL",
        "RESET datafusion.explain.format; DROP TABLE t",
        "DESCRIBE 's3://bucket/file'",
        "CREATE TABLE pruned (n INT)",
        "COPY (VALUES (1)) TO 'test_files/scratch/demo/data.csv'",
        "EXECUTE p(1)",
    ] {
        let records = sqllogictest::parse::<SltType>(&format!("{script}statement ok\n{sql}\n")).unwrap();
        let mut invalid = history.clone();
        invalid.extend(generation_history(&[sql]));
        assert!(!explain_session_replayable(&records, &invalid, target).await, "{sql}");
    }
}

#[tokio::test]
async fn explain_session_requires_the_complete_ordered_load() {
    let statements = [
        "CREATE TABLE src (n INT)",
        "INSERT INTO src VALUES (1)",
        "CREATE TABLE dst (n INT)",
        "INSERT INTO dst SELECT n FROM src",
    ];
    let history = generation_history(&statements);
    let script = format!(
        "statement ok\n{}\n\nstatement ok\n{}\n\nstatement ok\n{}\n\nquery I\n{}\n----\n\n",
        statements[0], statements[1], statements[2], statements[3]
    );
    let records = sqllogictest::parse::<SltType>(&script).unwrap();
    let target = "EXPLAIN SELECT n FROM dst";
    assert!(explain_session_replayable(&records, &history, target).await);
    assert!(!explain_session_replayable(&records, &history[..3], target).await);
    assert!(!explain_session_replayable(&records, &history, "EXPLAIN SELECT n FROM src").await);
    let mut reordered = history.clone();
    reordered.swap(1, 2);
    assert!(!explain_session_replayable(&records, &reordered, target).await);
    let duplicate = format!("{script}query I\n{}\n----\n", statements[3]);
    let records = sqllogictest::parse::<SltType>(&duplicate).unwrap();
    assert!(!explain_session_replayable(&records, &history, target).await);

    // A real query-form write must still be present between the settings;
    // the SET taint must not conceal its omission or a second write.
    let set = "SET datafusion.execution.batch_size = 2;";
    let reset = "RESET datafusion.execution.batch_size;";
    let with_settings = format!("statement ok\n{set}\n\n{script}statement ok\n{reset}\n");
    let records = sqllogictest::parse::<SltType>(&with_settings).unwrap();
    let mut ordered = generation_history(&[set]);
    ordered.extend(history);
    ordered.extend(generation_history(&[reset]));
    assert!(explain_session_replayable(&records, &ordered, target).await);
    ordered.remove(4);
    assert!(!explain_session_replayable(&records, &ordered, target).await);
}

#[tokio::test]
async fn explain_session_checks_even_unrecorded_later_effects() {
    let target = "EXPLAIN SELECT 1";
    let prefix = "query TT\nEXPLAIN SELECT 1\n----\n\n";
    let records = sqllogictest::parse::<SltType>(prefix).unwrap();
    assert!(explain_session_replayable(&records, &[], target).await);
    assert!(!explain_session_replayable(&records, &[], "EXPLAIN ANALYZE SELECT 1").await);
    for suffix in [
        "query I\nSELECT 1; DELETE FROM t\n----\n",
        "query I\nSELECT (\n----\n",
        "query I\nSELECT 1 INTO t\n----\n",
        "query I\nEXPLAIN ANALYZE DELETE FROM t\n----\n",
        "query I\nEXECUTE p(1)\n----\n",
        "query I\nCOPY t TO 'test_files/scratch/t.parquet'\n----\n",
        "system ok\necho never-executed\n",
        "halt\n",
    ] {
        let records = sqllogictest::parse::<SltType>(&format!("{prefix}{suffix}")).unwrap();
        assert!(
            !explain_session_replayable(&records, &[], target).await,
            "{suffix}"
        );
    }
}

#[tokio::test]
async fn explain_session_does_not_equate_scope_success_with_replay() {
    let target = "EXPLAIN SELECT 1";
    let copy = "COPY (SELECT 1) TO 'test_files/scratch/unreplayed.parquet'";
    let history = generation_history(&[copy]);
    let records = sqllogictest::parse::<SltType>(&format!("query I\n{copy}\n----\n")).unwrap();
    let (_, oracle, taint, _) = relation_scope(&history, "SELECT 1").await.unwrap();
    assert!(oracle.is_empty());
    assert_eq!(taint.unwrap().reason, "unrelated_copy_to");
    assert!(!explain_session_replayable(&records, &history, target).await);

    let read = "EXPLAIN SELECT 1";
    let mut records = sqllogictest::parse::<SltType>(&format!("query TT\n{read}\n----\n")).unwrap();
    let history = generation_history(&[read]);
    assert!(explain_session_replayable(&records, &history, target).await);
    records.push(Record::Control(Control::Substitution(true)));
    records.push(Record::Control(Control::Substitution(false)));
    assert!(!explain_session_replayable(&records, &history, target).await);
}
