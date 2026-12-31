// DF56 dml_delete.slt: the query reporting the affected count stays blocked.
// Reconstruct inputs for subsequent reads only, never product-input DELETE.
struct LiteralDelete {
    start: usize,
    at: usize,
    table: String,
    filter: String,
    count: usize,
}

fn local_delete_predicate(expr: &Expr) -> bool {
    use BinaryOperator::{And, Eq, Gt, GtEq, Lt, LtEq, NotEq, Or};

    match expr {
        Expr::Identifier(id) => id.quote_style.is_none(),
        Expr::Value(value) => matches!(
            value.value,
            SqlValue::Number(_, _) | SqlValue::Boolean(_) | SqlValue::Null
        ),
        Expr::Nested(inner) | Expr::IsNull(inner) | Expr::IsNotNull(inner) => {
            local_delete_predicate(inner)
        }
        Expr::InList { expr, list, .. } => {
            local_delete_predicate(expr) && list.iter().all(local_delete_predicate)
        }
        Expr::BinaryOp {
            left,
            op: And | Or | Eq | NotEq | Gt | GtEq | Lt | LtEq,
            right,
        } => local_delete_predicate(left) && local_delete_predicate(right),
        _ => false,
    }
}

// History excludes intervening reads and trivia. Bound the whole rescan too,
// leaving room for multiple generations of the DF56 fixture.
const MAX_DELETE_PREFIX_RECORDS: usize = 512;
const MAX_DELETE_PREFIX_SQL_BYTES: usize = 128 * 1024;

// Check the expanded stream, not just history: omitted SQL, connection changes
// and non-SQL effects must not disappear. One live literal table at a time,
// with an explicit DROP between generations. No settings, retries or errors.
fn literal_delete_prefix(
    records: &[Record<SltType>],
    history: &[EarlierStatement],
    query: &str,
) -> Option<Vec<LiteralDelete>> {
    use datafusion::sql::parser::{DFParser, Statement as Df};
    use datafusion::sql::sqlparser::ast::{FromTable, TableFactor};

    if records.len() > MAX_DELETE_PREFIX_RECORDS || !bounded_setup(history) || !safe_query(query) {
        return None;
    }
    let mut remaining = MAX_DELETE_PREFIX_SQL_BYTES;
    let mut steps = Vec::<LiteralDelete>::new();
    let mut active = None;
    let mut next = 0;
    for record in records {
        let (sql, result) = match record {
            Record::Comment { .. } | Record::Newline => continue,
            Record::Statement {
                conditions,
                connection: Connection::Default,
                retry: None,
                expected: StatementExpect::Ok,
                sql,
                ..
            } if conditions.is_empty() => (sql, None),
            Record::Query {
                conditions,
                connection: Connection::Default,
                retry: None,
                expected: QueryExpect::Results { types, results, .. },
                sql,
                ..
            } if conditions.is_empty() => (sql, Some((types, results))),
            _ => return None,
        };
        remaining = remaining.checked_sub(sql.len())?;
        let stmt = parse_one(sql).ok()?;
        let mut parsed = DFParser::parse_sql(sql).ok()?;
        let Df::Statement(df) = parsed.pop_front()? else {
            return None;
        };
        if !parsed.is_empty() || df.as_ref() != &stmt {
            return None;
        }
        if result.is_some() && safe_query(sql) && session_mutation_reason(sql).is_none() {
            continue;
        }
        let at = next;
        let item = history.get(at)?;
        if !item.usable || item.expected != StatementExpect::Ok || item.sql != *sql {
            return None;
        }
        next += 1;
        match (&stmt, result) {
            (Statement::CreateTable(create), None) if active.is_none() => {
                literal_setup(item)?;
                active = Some((at, simple_relation_name(&create.name)?));
            }
            (Statement::Insert(_), None) => {
                active.as_ref()?;
                literal_setup(item)?;
            }
            (Statement::Delete(delete), Some((types, results))) => {
                let (start, table) = active.as_ref()?;
                let FromTable::WithFromKeyword(from) = &delete.from else {
                    return None;
                };
                let [target] = from.as_slice() else {
                    return None;
                };
                let TableFactor::Table { name, .. } = &target.relation else {
                    return None;
                };
                // Fold only for binding. Preserve the original unquoted spelling
                // for the structural check, including across DROP generations.
                if simple_relation_name(name)? != *table {
                    return None;
                }
                let [count] = results.as_slice() else {
                    return None;
                };
                let affected = count.parse::<usize>().ok()?;
                if types.as_slice() != [SltType('I')] || *count != affected.to_string() {
                    return None;
                }
                if let Some(previous) = steps.last().filter(|step| step.start == *start) {
                    if previous.at + 1 != at {
                        return None;
                    }
                } else {
                    let targets = simple_prefix_targets(&history[*start..at])?;
                    if targets.len() != 1 || !targets.contains(table) {
                        return None;
                    }
                }
                let clause = if let Some(expr) = &delete.selection {
                    if !local_delete_predicate(expr) {
                        return None;
                    }
                    format!(" WHERE {expr}")
                } else {
                    String::new()
                };
                // Whole-AST equality excludes aliases, USING, RETURNING, LIMIT,
                // multi-target deletes and any future unmodeled clauses.
                if parse_one(&format!("DELETE FROM {name}{clause}")).ok()? != stmt {
                    return None;
                }
                steps.push(LiteralDelete {
                    start: *start,
                    at,
                    table: table.clone(),
                    filter: format!("SELECT * FROM {table}{clause}"),
                    count: affected,
                });
            }
            (Statement::Drop { names, .. }, None) => {
                let (_, table) = active.take()?;
                let [name] = names.as_slice() else {
                    return None;
                };
                if steps.last()?.at + 1 != at
                    || simple_relation_name(name)? != table
                    || parse_one(&format!("DROP TABLE {name}")).ok()? != stmt
                {
                    return None;
                }
            }
            _ => return None,
        }
    }
    let last = steps.last()?;
    if next != history.len() || last.at + 1 != next {
        return None;
    }
    let Statement::Query(read) = parse_one(query).ok()? else {
        return None;
    };
    let sources = slt_source_dependencies::source_dependencies(&read).ok()?;
    (sources.len() == 1 && sources.iter().all(|s| s.eq_ignore_ascii_case(&last.table)))
        .then_some(steps)
}

async fn adapt_delete_prefix(
    history: &[EarlierStatement],
    steps: &[LiteralDelete],
    query: SlTBlock,
) -> Result<AdaptedCase, AdapterBlocked> {
    let mut snapshot: Option<AdaptedCase> = None;
    let oracle = SessionContext::new();
    let mut next = 0;
    for step in steps {
        let targets = BTreeSet::from([step.table.clone()]);
        let mut case = if next == step.at {
            // Consecutive DELETEs filter the last verified snapshot, not the
            // original VALUES, with the preceding DELETEs in the oracle setup.
            let mut previous = snapshot
                .take()
                .ok_or_else(|| blocked(&step.filter, "missing prior snapshot"))?;
            previous.query_sql = step.filter.clone();
            previous
        } else {
            let probe = SlTBlock::TypedQuery {
                header: "query ?".into(),
                sql: step.filter.clone(),
                expected: Vec::new(),
                raw_expected: Vec::new(),
            };
            adapt_simple_prefix(&history[step.start..step.at], &targets, probe).await?
        };
        let [table] = case.tables.as_slice() else {
            return Err(blocked(&step.filter, "expected one local delete target"));
        };
        case.expected_types = table
            .types
            .iter()
            .map(|ty| match ty.arrow_type() {
                kind if kind.is_integer() => Ok('I'),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok('T'),
                DataType::Boolean => Ok('B'),
                _ => Err(blocked(&step.filter, "unsupported delete fixture type")),
            })
            .collect::<Result<String, _>>()?;
        // Use the native positive predicate, not NOT(predicate): UNKNOWN
        // survives DELETE. Subtract exact typed multiplicities in source order.
        let removed = AssertUnwindSafe(execute_native_case(&case))
            .catch_unwind()
            .await
            .map_err(|_| ctas_runtime_failure(&step.filter, "delete filter", "panic"))?
            .map_err(|error| {
                let reason = error.to_string();
                if native_error_outcome(&reason, SortMode::NoSort) == "failed" {
                    ctas_runtime_failure(&step.filter, "delete filter", reason)
                } else {
                    blocked(&step.filter, &format!("delete filter: {reason}"))
                }
            })?;
        if removed.len() != step.count {
            return Err(blocked(&step.filter, "delete affected count mismatch"));
        }
        let mut counts = BTreeMap::new();
        for row in removed {
            *counts.entry(row).or_insert(0usize) += 1;
        }
        case.tables[0].rows.retain(|row| {
            if let Some(n) = counts.get_mut(row).filter(|n| **n > 0) {
                *n -= 1;
                return false;
            }
            true
        });
        if counts.values().any(|n| *n != 0) {
            return Err(ctas_runtime_failure(
                &step.filter,
                "delete filter",
                "not a typed sub-bag",
            ));
        }

        // Replay the original SQL in order, checking each affected count as
        // well as the schema and exact bag, even before a DROP or COUNT(*).
        for (index, item) in history.iter().enumerate().take(step.at + 1).skip(next) {
            let fail = |error: datafusion::error::DataFusionError| {
                blocked(&item.sql, &format!("original delete setup: {error}"))
            };
            let response = oracle
                .sql(&item.sql)
                .await
                .map_err(fail)?
                .collect()
                .await
                .map_err(fail)?;
            if index == step.at {
                let rows = decode_slt_rows(&response, RowPurpose::Constant)
                    .map_err(|error| blocked(&item.sql, &error))?;
                let count = match rows.as_slice() {
                    [row] => match row.as_slice() {
                        [SltValue::Unsigned(n)] => usize::try_from(*n).ok(),
                        [SltValue::Integer(n)] => usize::try_from(*n).ok(),
                        _ => None,
                    },
                    _ => None,
                };
                if count != Some(step.count) {
                    return Err(blocked(&item.sql, "original DELETE count unverified"));
                }
            }
        }
        next = step.at + 1;
        compare_setup_tables(&case, &oracle, &targets).await?;
        case.setup_sql = history[..=step.at].iter().map(|s| s.sql.clone()).collect();
        snapshot = Some(case);
    }
    let mut case = snapshot.ok_or_else(|| blocked("", "missing delete prefix"))?;
    let SlTBlock::TypedQuery {
        header,
        sql,
        expected,
        raw_expected,
    } = query
    else {
        return Err(blocked("", "expected typed read after delete"));
    };
    (
        case.query_sql,
        case.expected,
        case.expected_raw,
        case.expected_types,
        case.sort_mode,
    ) = adapt_query_block(&case.tables, &header, &sql, expected, raw_expected)?;
    Ok(case)
}

#[cfg(test)]
mod delete_prefix_tests {
    use super::*;

    async fn queries(script: &str) -> Vec<serde_json::Value> {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("suite");
        fs::create_dir(&root).unwrap();
        fs::write(root.join("local.slt"), script).unwrap();
        let report = dir.path().join("report.jsonl");
        inventory(&root, &report).await.unwrap();
        fs::read_to_string(report)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .filter(|row| row["kind"] == "query")
            .collect()
    }

    #[tokio::test]
    async fn delete_counts_remain_blocked_and_reads_keep_the_first_taint() {
        // DF56 dml_delete.slt, records 5–12, including the intervening DROP.
        let rows = queries(
            "statement ok\nCREATE TABLE test_delete AS VALUES (1, 'a'), (2, 'b'), (3, 'c');\n\n\
             query I\nDELETE FROM test_delete WHERE column1 > 1;\n----\n2\n\n\
             query IT rowsort\nSELECT * FROM test_delete;\n----\n1 a\n\n\
             statement ok\nDROP TABLE test_delete;\n\n\
             statement ok\nCREATE TABLE test_delete_all AS VALUES (1, 'x'), (2, 'y'), (3, 'z');\n\n\
             query I\nDELETE FROM test_delete_all;\n----\n3\n\n\
             query I\nSELECT COUNT(*) FROM test_delete_all;\n----\n0\n",
        )
        .await;
        assert_eq!(rows.len(), 4);
        for i in [0, 2] {
            assert_eq!(rows[i]["outcome"], "adapter_blocked");
            assert_eq!(rows[i]["native_attempted"], false);
            let read = &rows[i + 1];
            assert_eq!(read["outcome"], "isolated_pass", "{read}");
            assert_eq!(read["native_query_execution_attempted"], true);
            assert_eq!(read["prior_query_unverified"], true);
            assert_eq!(
                read["first_session_taint"]["record_index"],
                rows[0]["index"]
            );
            assert_eq!(read["first_session_taint"]["reason"]["kind"], "delete");
        }
    }

    #[tokio::test]
    async fn delete_filter_preserves_unknown_and_duplicates_and_checks_the_count() {
        let script = "statement ok\nCREATE TABLE t (n BIGINT);\n\n\
                      statement ok\nINSERT INTO t VALUES (NULL),(1),(1),(2),(2);\n\n\
                      query I\nDELETE FROM t WHERE n > 1;\n----\n2\n\n\
                      query I rowsort\nSELECT n FROM t;\n----\n1\n1\nNULL\n";
        let rows = queries(script).await;
        assert_eq!(rows[1]["outcome"], "isolated_pass", "{}", rows[1]);
        let wrong = queries(&script.replace("----\n2", "----\n1")).await;
        assert_eq!(wrong[1]["outcome"], "adapter_blocked");
        assert_eq!(wrong[1]["native_query_execution_attempted"], false);
        assert_eq!(
            wrong[1]["detail"],
            "adapter: delete affected count mismatch"
        );
    }

    #[tokio::test]
    async fn repeated_deletes_use_verified_survivors_not_the_initial_fixture() {
        let rows = queries(
            "statement ok\nCREATE TABLE t AS VALUES (1),(2),(3),(4);\n\n\
             query I\nDELETE FROM t WHERE column1 = 1;\n----\n1\n\n\
             query I\nDELETE FROM t WHERE column1 < 3;\n----\n1\n\n\
             query I rowsort\nSELECT * FROM t;\n----\n3\n4\n",
        )
        .await;
        assert_eq!(rows[2]["outcome"], "isolated_pass", "{}", rows[2]);
        assert_eq!(
            rows[2]["first_session_taint"]["record_index"],
            rows[0]["index"]
        );
    }

    #[test]
    fn delete_prefix_bounds_expanded_records_and_intervening_read_bytes() {
        let create = "CREATE TABLE t AS VALUES (1)";
        let delete = "DELETE FROM t";
        let read = "SELECT * FROM t";
        let history = generation_history(&[create, delete]);
        let mut records = sqllogictest::parse::<SltType>(&format!(
            "statement ok\n{create}\n\nquery I\n{delete}\n----\n1\n\nquery I\n{read}\n----\n"
        ))
        .unwrap();
        let last_read = |records: &mut [Record<SltType>], extra: usize| {
            let Record::Query { sql, .. } = records
                .iter_mut()
                .rfind(|record| matches!(record, Record::Query { .. }))
                .unwrap()
            else {
                unreachable!()
            };
            *sql = format!("{read}{}", " ".repeat(extra));
        };
        let padding = MAX_DELETE_PREFIX_SQL_BYTES - create.len() - delete.len() - read.len();
        last_read(&mut records, padding);
        assert!(literal_delete_prefix(&records, &history, read).is_some());
        last_read(&mut records, padding + 1);
        assert!(literal_delete_prefix(&records, &history, read).is_none());
        last_read(&mut records, 0);
        records.resize_with(MAX_DELETE_PREFIX_RECORDS, || Record::Newline);
        assert!(literal_delete_prefix(&records, &history, read).is_some());
        records.push(Record::Newline);
        assert!(literal_delete_prefix(&records, &history, read).is_none());
    }

    #[test]
    fn delete_prefix_folds_only_unquoted_targets_across_generations() {
        let create = "CREATE TABLE Test AS VALUES (1)";
        let delete = "DELETE FROM TeST";
        let read = "SELECT * FROM TEST";
        for (drop, accepted) in [
            ("DROP TABLE TEST", true),
            ("DROP TABLE \"test\"", false),
            ("DROP TABLE other", false),
            ("DROP TABLE IF EXISTS TEST", false),
        ] {
            let history = generation_history(&[create, delete, drop, create, delete]);
            let records = sqllogictest::parse::<SltType>(&format!(
                "statement ok\n{create}\n\nquery I\n{delete}\n----\n1\n\n\
                 statement ok\n{drop}\n\nstatement ok\n{create}\n\nquery I\n{delete}\n----\n1\n"
            ))
            .unwrap();
            assert_eq!(
                literal_delete_prefix(&records, &history, read).is_some(),
                accepted,
                "{drop}"
            );
        }
    }

    #[test]
    fn delete_prefix_rejects_unmodeled_effects_and_incomplete_history() {
        let create = "CREATE TABLE t AS VALUES (1), (2)";
        let delete = "DELETE FROM t WHERE column1 = 2";
        let read = "SELECT * FROM t";
        let prefix = |sql: &str| {
            sqllogictest::parse::<SltType>(&format!(
                "statement ok\n{create}\n\nquery I\n{sql}\n----\n1\n"
            ))
            .unwrap()
        };
        let history = generation_history(&[create, delete]);
        let mut records = prefix(delete);
        assert!(literal_delete_prefix(&records, &history, read).is_some());
        assert!(literal_delete_prefix(&records, &history[..1], read).is_none());
        assert!(literal_delete_prefix(&records, &history, "SELECT * FROM other").is_none());
        records.push(Record::Control(Control::Substitution(true)));
        records.push(Record::Control(Control::Substitution(false)));
        assert!(literal_delete_prefix(&records, &history, read).is_none());
        for sql in [
            "DELETE FROM other",
            "DELETE FROM \"t\"",
            "DELETE FROM T AS alias_t",
            "DELETE FROM T alias_t",
            "DELETE FROM t RETURNING column1",
            "DELETE FROM t WHERE random() > 0.5",
            "DELETE FROM t WHERE column1 IN (SELECT n FROM other)",
            "DELETE FROM t; DROP TABLE t",
            "UPDATE t SET column1 = 2",
        ] {
            let history = generation_history(&[create, sql]);
            assert!(
                literal_delete_prefix(&prefix(sql), &history, read).is_none(),
                "{sql}"
            );
        }
    }
}
