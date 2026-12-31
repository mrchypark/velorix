// Positions in the scoped setup, which becomes the adapter's statement prefix
// one-for-one. Repeated identical INSERTs are distinct writes.
struct ExplainWrites56 {
    ddl: usize,
    inserts: Vec<usize>,
}

impl ExplainWrites56 {
    fn new(ddl: usize) -> Self {
        Self {
            ddl,
            inserts: Vec::new(),
        }
    }

    // Only called after adapt_inventory_blocks has accepted the whole setup.
    // The ordinary adapter appends typed rows in statement order, including
    // canonicalizing explicit column lists. Replay each write through that same
    // decoder, without file bindings, a SQL executor or the target expectation.
    fn batches(
        &self,
        blocks: &[SlTBlock],
        table: &SltTable,
        write_sizes: &[usize],
    ) -> Result<Vec<RecordBatch>, String> {
        // One size per scoped statement; the trailing adapter query is not a write.
        if blocks.len().checked_sub(1) != Some(write_sizes.len()) || self.ddl >= write_sizes.len() {
            return Err("invalid EXPLAIN write settings".into());
        }

        let mut remaining = table.rows.as_slice();
        let mut batches = Vec::with_capacity(self.inserts.len());
        for &index in &self.inserts {
            let size = write_sizes
                .get(index)
                .copied()
                .filter(|size| (1..=1_048_576).contains(size))
                .ok_or("invalid EXPLAIN INSERT batch size")?;
            // The adapter requires a terminal query; it is parsed, not run.
            let replay = adapt_blocks_with_bindings(
                &[
                    blocks[self.ddl].clone(),
                    blocks[index].clone(),
                    SlTBlock::Query {
                        header: "query I".into(),
                        sql: "SELECT 1".into(),
                        expected: Vec::new(),
                    },
                ],
                None,
            )
            .map_err(|e| e.reason)?;
            let [write] = replay.tables.as_slice() else {
                return Err("expected one EXPLAIN write target".into());
            };
            if write.external
                || write.name != table.name
                || write.columns != table.columns
                || write.types != table.types
                || write.nullable != table.nullable
                || write.rows.is_empty()
            {
                return Err(format!("invalid EXPLAIN write for {}", table.name));
            }
            // Bag equality would hide reordering across batch boundaries.
            remaining = remaining
                .strip_prefix(write.rows.as_slice())
                .ok_or_else(|| format!("EXPLAIN write order differs for {}", table.name))?;
            // A short final batch stays with this INSERT. A later write can
            // have a different batch size, even for identical SQL.
            let batch = slt_oracle_source_batch(write);
            for start in (0..batch.num_rows()).step_by(size) {
                batches.push(batch.slice(start, size.min(batch.num_rows() - start)));
            }
        }
        if !remaining.is_empty() {
            return Err(format!("unaccounted EXPLAIN rows for {}", table.name));
        }
        Ok(batches)
    }
}

#[tokio::test]
async fn explain_plain_values_tracks_live_writes_not_row_count() {
    let ddl = "CREATE TABLE t (n INT)";
    let one = "INSERT INTO t VALUES (1)";
    let two = "INSERT INTO t VALUES (1), (1)";
    let expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: vec![
            "logical_plan TableScan: t projection=[n]".into(),
            "physical_plan DataSourceExec: partitions=1, partition_sizes=[2]".into(),
        ],
    };
    // Same data, SQL and expectation, different producers.
    for (setup, count) in [
        (vec![ddl, "INSERT INTO t VALUES (1), (1), (1)"], 1),
        (vec![ddl, two, one], 2),
        (vec![ddl, one, one, one], 3),
        (vec![ddl, one, "DROP TABLE t", ddl, two, one], 2),
        (vec!["CREATE TABLE t (n INT) AS VALUES (1)", one, one], 1),
    ] {
        let (status, detail) = check_explain_56(
            &generation_history(&setup),
            "EXPLAIN SELECT * FROM t",
            &expected,
            None,
            None,
            None,
        )
        .await;
        let outcome = if count == 2 {
            "exact_text"
        } else {
            "text_mismatch"
        };
        assert_eq!(status, outcome, "{setup:?}: {detail}");
        assert_eq!(
            detail["actual"][1],
            format!("physical_plan DataSourceExec: partitions=1, partition_sizes=[{count}]"),
            "{setup:?}: {detail}"
        );
    }
    let (status, detail) = check_explain_56(
        &generation_history(&[ddl, one, "INSERT INTO t VALUES (1) RETURNING n"]),
        "EXPLAIN SELECT * FROM t",
        &expected,
        None,
        None,
        None,
    )
    .await;
    assert_eq!(status, "setup_blocked", "{detail}");
}

#[test]
fn explain_plain_values_requires_exact_ordered_adapter_replay() {
    let statement = |sql: &str| SlTBlock::Statement {
        header: "statement ok".into(),
        sql: sql.into(),
    };
    let mut blocks = [
        statement("CREATE TABLE t (a INT, b INT)"),
        statement("CREATE TABLE other_table (a INT)"),
        statement("INSERT INTO t (b, a) VALUES (NULL, 3), (2, 1)"),
        statement("INSERT INTO other_table VALUES (4)"),
        statement("INSERT INTO t VALUES (1, 2)"),
        SlTBlock::Query {
            header: "query I".into(),
            sql: "SELECT a FROM t".into(),
            expected: Vec::new(),
        },
    ];
    let mut case = adapt_blocks_with_bindings(&blocks, None).unwrap();
    let table = &mut case.tables[0];
    let writes = ExplainWrites56 {
        ddl: 0,
        inserts: vec![2, 4],
    };
    let sizes = [1, 1, 2, 1, 2];
    let batches = writes.batches(&blocks, table, &sizes).unwrap();
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].num_rows(), 2);
    assert_eq!(batches[1].num_rows(), 1);
    assert_eq!(read_slt_rows(&batches).unwrap(), table.rows);
    assert_eq!(table.rows[0], vec![SltValue::Integer(3), SltValue::Null]);

    table.rows.swap(0, 2);
    assert!(writes.batches(&blocks, table, &sizes).is_err());
    table.rows.swap(0, 2);
    blocks[4] = statement("INSERT INTO t VALUES (1, 2) RETURNING a");
    assert!(writes.batches(&blocks, table, &sizes).is_err());
}

#[test]
fn explain_plain_inserts_split_at_each_verified_write_size() {
    let statement = |sql: &str| SlTBlock::Statement {
        header: "statement ok".into(),
        sql: sql.into(),
    };
    let insert = "INSERT INTO t VALUES (1), (2), (NULL), (4), (5)";
    let mut blocks = vec![statement("CREATE TABLE t (n INT)")];
    let mut writes = ExplainWrites56::new(0);
    let mut sizes = vec![8];
    for (size, expected) in [(3, vec![3, 2]), (2, vec![3, 2, 2, 2, 1])] {
        writes.inserts.push(blocks.len());
        blocks.push(statement(insert));
        sizes.push(size);
        blocks.push(SlTBlock::Query {
            header: "query I".into(),
            sql: "SELECT n FROM t".into(),
            expected: Vec::new(),
        });
        let case = adapt_blocks_with_bindings(&blocks, None).unwrap();
        let table = &case.tables[0];
        let batches = writes.batches(&blocks, table, &sizes).unwrap();
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(read_slt_rows(&batches).unwrap(), table.rows);
        for bad in [0, 1_048_577] {
            let mut invalid = sizes.clone();
            *invalid.last_mut().unwrap() = bad;
            assert!(writes.batches(&blocks, table, &invalid).is_err());
        }
        assert!(writes.batches(&blocks, table, &sizes[1..]).is_err());
        blocks.pop();
    }
}

async fn assert_explain_write_batches_56(prefix: &[&str], count: usize) {
    // Cross-check the layout with a real DF56 in-memory table, not
    // just the replay provider that constructed the observed plan.
    let sql = "EXPLAIN SELECT * FROM t";
    let oracle = SessionContext::new();
    for step in prefix {
        oracle.sql(step).await.unwrap().collect().await.unwrap();
    }
    let full = oracle.sql(sql).await.unwrap().collect().await.unwrap();
    let lines = render_explain_56(&full).unwrap();
    assert_eq!(
        lines[1],
        format!("physical_plan DataSourceExec: partitions=1, partition_sizes=[{count}]"),
        "{prefix:?}"
    );
    let expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: lines,
    };
    let (status, detail) = check_explain_56(
        &generation_history(prefix),
        sql,
        &expected,
        None,
        None,
        None,
    )
    .await;
    assert_eq!(status, "exact_text", "{prefix:?}: {detail}");
}

#[tokio::test]
async fn explain_plain_insert_batch_sizes_survive_reset_and_repeated_sql() {
    let ddl = "CREATE TABLE t (n INT)";
    let insert = "INSERT INTO t VALUES (1), (2), (3)";
    let small = "SET datafusion.execution.batch_size = 2";
    let reset = "RESET datafusion.execution.batch_size";
    assert_explain_write_batches_56(&[ddl, small, insert, reset], 2).await;
    assert_explain_write_batches_56(&[ddl, small, insert, reset, insert], 3).await;
    assert_explain_write_batches_56(&[ddl, insert, small], 1).await;
}

#[tokio::test]
async fn explain_typed_values_uses_write_batch_size_across_reset_and_recreation() {
    let small = "SET datafusion.execution.batch_size = 2";
    let reset = "RESET datafusion.execution.batch_size";
    for ddl in [
        "CREATE TABLE t (x INT) AS VALUES (1), (2), (3), (4), (5)",
        "CREATE TABLE t (x INT PRIMARY KEY) AS VALUES (1), (2), (3), (4), (5)",
    ] {
        for (prefix, count) in [
            (vec![small, ddl, reset], 3),
            (vec![ddl, small], 1),
            (vec![small, ddl, reset, "DROP TABLE t", ddl], 1),
        ] {
            assert_explain_write_batches_56(&prefix, count).await;
        }
    }
}

// Plan-only, one-partition integer producers. Do not execute INSERT SELECT
// or resolve a table function through a session. These are not literal rows
// for the keyed catalog, and never enter native or COPY replay.
mod explain_series_56 {
    use super::*;
    use datafusion::sql::{
        parser::Statement as Df,
        sqlparser::ast::{FunctionArg, FunctionArgExpr, Ident, TableFactor, TableObject},
    };

    struct Series {
        target: String,
        rows: usize,
        constant: Option<i32>,
    }

    fn local(id: &Ident) -> bool {
        id.quote_style.is_none()
            && !id.value.is_empty()
            && id
                .value
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_')
    }

    fn projected(item: &SelectItem) -> Option<&Expr> {
        match item {
            SelectItem::UnnamedExpr(expr) => Some(expr),
            SelectItem::ExprWithAlias { expr, alias } if local(alias) => Some(expr),
            _ => None,
        }
    }

    fn int_literal(expr: &Expr) -> Option<i32> {
        let (value, negative) = match expr {
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } => (expr.as_ref(), true),
            _ => (expr, false),
        };
        let Expr::Value(value) = value else {
            return None;
        };
        let SqlValue::Number(n, false) = &value.value else {
            return None;
        };
        let n = n.parse::<i64>().ok()?;
        i32::try_from(if negative { n.checked_neg()? } else { n }).ok()
    }

    fn series(sql: &str, size: usize) -> Option<Series> {
        if sql.len() > 1024 || !(1..=1_048_576).contains(&size) || contains_remote_location(sql) {
            return None;
        }
        let Df::Statement(stmt) = explain_single_56(sql)? else {
            return None;
        };
        let Statement::Insert(insert) = stmt.as_ref() else {
            return None;
        };
        let TableObject::TableName(name) = &insert.table else {
            return None;
        };
        let target = simple_relation_name(name)?;
        let query = modeled_insert_source(&stmt)?;
        let SetExpr::Select(select) = query.body.as_ref() else {
            return None;
        };
        let TableFactor::Table {
            name,
            args: Some(args),
            alias: Some(alias),
            ..
        } = &select.from.first()?.relation
        else {
            return None;
        };
        let exclusive = match simple_relation_name(name)?.as_str() {
            "range" => true,
            "generate_series" => false,
            _ => return None,
        };
        let [column] = alias.columns.as_slice() else {
            return None;
        };
        let [first, second] = select.projection.as_slice() else {
            return None;
        };
        if !insert.columns.is_empty()
            || alias.at.is_some()
            || !local(&alias.name)
            || column.data_type.is_some()
            || !local(&column.name)
        {
            return None;
        }
        let bound = |expr: &Expr| {
            let matches_column =
                |id: &Ident| local(id) && id.value.eq_ignore_ascii_case(&column.name.value);
            match expr {
                Expr::Identifier(id) => matches_column(id),
                Expr::CompoundIdentifier(parts) => matches!(parts.as_slice(), [relation, id]
                    if local(relation) && relation.value.eq_ignore_ascii_case(&alias.name.value)
                        && matches_column(id)),
                _ => false,
            }
        };
        // INSERT maps columns positionally, but a duplicate name can make
        // the SELECT fail before a batch exists. Account for an unaliased
        // source column as well as explicit (case-folded) aliases.
        let output_name = |item: &SelectItem| match item {
            SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.to_ascii_lowercase()),
            SelectItem::UnnamedExpr(expr) if bound(expr) => {
                Some(column.name.value.to_ascii_lowercase())
            }
            _ => None,
        };
        if !bound(projected(first)?) || output_name(first) == output_name(second) {
            return None;
        }
        let second = projected(second)?;
        let constant = if bound(second) {
            None
        } else {
            Some(int_literal(second)?)
        };
        let [
            _,
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(end))),
        ] = args.args.as_slice()
        else {
            return None;
        };
        let SqlValue::Number(end, false) = &end.value else {
            return None;
        };
        let end = end.parse::<usize>().ok()?;
        // modeled_insert_source checks the write envelope. Rebuild the entire
        // source, importing only the bound projection and plain table alias.
        let Statement::Query(mut model) =
            parse_one(&format!("SELECT * FROM {name}(1, {end})")).ok()?
        else {
            return None;
        };
        let SetExpr::Select(plain) = model.body.as_mut() else {
            return None;
        };
        let TableFactor::Table { alias: input, .. } = &mut plain.from[0].relation else {
            return None;
        };
        *input = Some(alias.clone());
        plain.projection.clone_from(&select.projection);
        let rows = end.checked_sub(usize::from(exclusive))?;
        (model.as_ref() == query && (1..=30_000).contains(&rows) && rows.div_ceil(size) <= 10_000)
            .then_some(Series {
                target,
                rows,
                constant,
            })
    }

    // Plain positional INT pairs only. No defaults, namespaced identifiers,
    // generated columns, constraints, CTAS or conditional declarations.
    fn pair(sql: &str) -> Option<(String, Arc<Schema>)> {
        let statement = parse_one(sql).ok()?;
        let Statement::CreateTable(table) = &statement else {
            return None;
        };
        let name = simple_relation_name(&table.name)?;
        let [a, b] = table.columns.as_slice() else {
            return None;
        };
        let (x, y) = (&a.name, &b.name);
        if x.quote_style.is_some()
            || y.quote_style.is_some()
            || x.value.eq_ignore_ascii_case(&y.value)
            || [x, y].iter().any(|id| {
                !id.value
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_')
            })
            || statement != parse_one(&format!("CREATE TABLE {name} ({x} INT, {y} INT)")).ok()?
        {
            return None;
        }
        let fields =
            [x, y].map(|id| Field::new(id.value.to_ascii_lowercase(), DataType::Int32, true));
        Some((name, Arc::new(Schema::new(fields.to_vec()))))
    }

    pub(super) fn eligible(
        prior: &[EarlierStatement],
        item: &EarlierStatement,
        key: &str,
        size: usize,
    ) -> bool {
        if !item.usable
            || item.expected != StatementExpect::Ok
            || series(&item.sql, size).is_none_or(|s| s.target != key)
        {
            return false;
        }
        // Also prove the type of a pruned prior generation. Only another
        // plain pair declaration may intervene before the first write.
        for ddl in prior.iter().rev().take(2) {
            if !ddl.usable || ddl.expected != StatementExpect::Ok || ddl.sql.len() > 1024 {
                return false;
            }
            let Some((target, _)) = pair(&ddl.sql) else {
                return false;
            };
            if target == key {
                return true;
            }
        }
        false
    }

    fn singleton(sql: &str) -> Option<(String, i32, i32)> {
        fn int(expr: &Expr) -> Option<i32> {
            let Expr::Value(value) = expr else {
                return None;
            };
            let SqlValue::Number(n, false) = &value.value else {
                return None;
            };
            n.parse().ok()
        }
        let statement = parse_one(sql).ok()?;
        let Statement::Insert(insert) = &statement else {
            return None;
        };
        let TableObject::TableName(name) = &insert.table else {
            return None;
        };
        let target = simple_relation_name(name)?;
        let SetExpr::Values(values) = modeled_insert_source(&statement)?.body.as_ref() else {
            return None;
        };
        let mut cells = values.rows.first()?.iter();
        let (a, b) = (int(cells.next()?)?, int(cells.next()?)?);
        let model = parse_one(&format!("INSERT INTO {target} VALUES ({a}, {b})")).ok()?;
        (model == statement).then_some((target, a, b))
    }

    pub(super) fn providers(
        setup: &[String],
        sizes: &[usize],
    ) -> Result<Option<ExplainProviders56>, String> {
        if setup.len() != sizes.len() {
            return Err("missing series write settings".into());
        }
        let Some((index, source)) = setup
            .iter()
            .enumerate()
            .find_map(|(i, sql)| series(sql, sizes[i]).map(|s| (i, s)))
        else {
            return Ok(None);
        };
        // A single bounded producer and optionally one empty or singleton
        // local peer. Reject mixed, duplicate and reordered writes.
        if setup.len() > 4
            || setup
                .iter()
                .any(|sql| sql.len() > 1024 || contains_remote_location(sql))
        {
            return Err("EXPLAIN series setup exceeds local fixture limits".into());
        }
        let mut tables = BTreeMap::new();
        for (i, sql) in setup.iter().enumerate() {
            if let Some((name, schema)) = pair(sql) {
                if tables.len() >= 2 || tables.insert(name, (schema, Vec::new())).is_some() {
                    return Err("duplicate or excess EXPLAIN series table".into());
                }
                continue;
            }
            let (target, rows, peer) = if i == index {
                (source.target.clone(), source.rows, None)
            } else {
                let (name, x, y) = singleton(sql).ok_or("unsupported EXPLAIN series peer write")?;
                if name == source.target {
                    return Err("multiple EXPLAIN series writes".into());
                }
                (name, 1, Some((x, y)))
            };
            let (schema, batches) = tables
                .get_mut(&target)
                .ok_or("missing EXPLAIN series table")?;
            if !batches.is_empty() || !(1..=1_048_576).contains(&sizes[i]) {
                return Err("invalid EXPLAIN series write".into());
            }
            // The table function emits the batch size in force at INSERT,
            // not the batch size at EXPLAIN. Keep the short final batch.
            for start in (0..rows).step_by(sizes[i]) {
                let end = rows.min(start + sizes[i]);
                let keys = (start..end).map(|n| (n + 1) as i32);
                let first =
                    Int32Array::from_iter_values(keys.clone().map(|k| peer.map_or(k, |p| p.0)));
                let second = Int32Array::from_iter_values(
                    keys.map(|k| peer.map_or(source.constant.unwrap_or(k), |p| p.1)),
                );
                batches.push(
                    RecordBatch::try_new(schema.clone(), vec![Arc::new(first), Arc::new(second)])
                        .map_err(|e| e.to_string())?,
                );
            }
        }
        let mut providers = ExplainProviders56::new();
        for (name, (schema, batches)) in tables {
            let table = datafusion::datasource::MemTable::try_new(schema, vec![batches])
                .map_err(|e| e.to_string())?;
            providers.push((name, Arc::new(table)));
        }
        Ok(Some(providers))
    }
}

#[tokio::test]
async fn series_inserts_preserve_original_df56_join_plans_and_write_batches() {
    let mut steps = vec![
        "set datafusion.execution.target_partitions = 1;",
        "set datafusion.execution.batch_size = 3;",
        "CREATE TABLE t1 (k INT, v INT);",
        "CREATE TABLE t2 (k INT, v INT);",
        "INSERT INTO t1\n  SELECT value AS k, value AS v\n  FROM range(1, 10001) AS t(value);",
        "INSERT INTO t2 VALUES (1, 1);",
    ];
    // Original DF56 joins.slt SQL and TT lines. No trimming or normalization.
    let cases = [
        (
            r#"explain
SELECT *
FROM t1
LEFT ANTI JOIN t2 ON t1.k = t2.k
ORDER BY t1.k
LIMIT 2;"#,
            vec![
                "logical_plan",
                "01)Sort: t1.k ASC NULLS LAST, fetch=2",
                "02)--LeftAnti Join: t1.k = t2.k",
                "03)----TableScan: t1 projection=[k, v]",
                "04)----TableScan: t2 projection=[k]",
                "physical_plan",
                "01)SortExec: TopK(fetch=2), expr=[k@0 ASC NULLS LAST], preserve_partitioning=[false]",
                "02)--HashJoinExec: mode=CollectLeft, join_type=RightAnti, on=[(k@0, k@0)]",
                "03)----DataSourceExec: partitions=1, partition_sizes=[1]",
                "04)----DataSourceExec: partitions=1, partition_sizes=[3334]",
            ],
        ),
        (
            r#"EXPLAIN
SELECT *
FROM t1
JOIN t2 ON k1 = k2"#,
            vec![
                "physical_plan",
                "01)HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(k2@0, k1@0)], projection=[k1@2, v1@3, k2@0, v2@1]",
                "02)--DataSourceExec: partitions=1, partition_sizes=[0]",
                "03)--DataSourceExec: partitions=1, partition_sizes=[10000]",
            ],
        ),
    ];
    for (i, (sql, lines)) in cases.into_iter().enumerate() {
        if i == 1 {
            steps.extend([
                "DROP TABLE t1;",
                "DROP TABLE t2;",
                "CREATE TABLE t1 (k1 int, v1 int);",
                "CREATE TABLE t2 (k2 int, v2 int);",
                "INSERT INTO t1 SELECT i AS k, 1 FROM generate_series(1, 30000) t(i);",
                "set datafusion.explain.physical_plan_only = true;",
            ]);
        }
        let mut history = generation_history(&steps);
        let expected = QueryExpect::Results {
            types: vec![SltType('T'), SltType('T')],
            sort_mode: None,
            result_mode: None,
            label: None,
            results: lines.into_iter().map(str::to_owned).collect(),
        };
        let (status, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
        assert_eq!(status, "exact_text", "{detail}");
        assert_eq!(detail["input_kind"], "series_fixture");
        if i == 0 {
            history.extend(generation_history(&[
                "set datafusion.execution.batch_size = 7;",
            ]));
            let (status, detail) =
                check_explain_56(&history, sql, &expected, None, None, None).await;
            assert_eq!(status, "exact_text", "{detail}");
            assert_eq!(detail["batch_size"], 7);
            let mut changed = expected;
            let QueryExpect::Results { results, .. } = &mut changed else {
                unreachable!()
            };
            results[1].push(' ');
            let (status, _) = check_explain_56(&history, sql, &changed, None, None, None).await;
            assert_eq!(status, "text_mismatch");
        }
    }
}

#[tokio::test]
async fn series_writes_cannot_authorize_unbounded_or_native_setup() {
    let ddl = "CREATE TABLE src (k INT, v INT)";
    let insert = "INSERT INTO src SELECT i AS k, 1 FROM generate_series(1, 30000) t(i)";
    let one = "SET datafusion.execution.target_partitions = 1";
    let query = "SELECT * FROM src";
    let history = generation_history(&[one, ddl, insert]);
    assert!(relation_scope(&history, query).await.is_err());
    for bad in [
        insert.replace("30000", "30001"),
        insert.replace("30000", "0"),
        insert.replace("30000", "2 + 1"),
        insert.replace("1, 30000", "1, 2, 0"),
        insert.replace("generate_series", "public.generate_series"),
        insert.replace("i AS k", "random() AS k"),
        insert.replace("i AS k", "other.i AS k"),
        insert.replace("i AS k", "missing AS k"),
        insert.replace("k, 1 FROM", "k, i AS K FROM"),
        insert.replace("i AS k, 1", "i, t.i"),
        insert.replace("i AS k, 1", "i, 1 AS i"),
        insert.replace("k, 1 FROM", "k, t.missing FROM"),
        insert.replace("k, 1 FROM", "k, 2147483648 FROM"),
        insert.replace("t(i)", "t(i, extra)"),
        insert.replace("1, 30000", "2, 30000"),
        format!("{insert} WHERE false"),
        format!("{insert} CROSS JOIN src"),
        format!("{insert} RETURNING k"),
        format!("{insert}; DELETE FROM src"),
    ] {
        let steps = generation_history(&[one, ddl, &bad]);
        assert!(
            ExplainScope56::capture(&steps, query).await.is_err(),
            "{bad}"
        );
    }
    for prefix in [
        vec![ddl, insert],
        vec![one, "CREATE TABLE src (k INT, v TEXT)", insert],
        vec![one, "SET datafusion.execution.batch_size = 1", ddl, insert],
        vec![one, ddl, insert, insert],
    ] {
        let steps = generation_history(&prefix);
        assert!(
            ExplainScope56::capture(&steps, query).await.is_err(),
            "{prefix:?}"
        );
    }
}

#[tokio::test]
async fn series_providers_preserve_integer_pairs_and_endpoint_semantics() {
    for (source, constant) in [
        (
            "SELECT value AS k, value AS v FROM range(1, 6) AS t(value)",
            None,
        ),
        (
            "SELECT i AS k, i AS v FROM generate_series(1, 5) t(i)",
            None,
        ),
        ("SELECT i AS k, 1 FROM generate_series(1, 5) t(i)", Some(1)),
        (
            "SELECT seq.n AS left_id, n AS copy_id FROM range(1, 6) AS seq(n)",
            None,
        ),
        (
            "SELECT num, src.num AS copy_id FROM generate_series(1, 5) src(num)",
            None,
        ),
        (
            "SELECT pos AS idx, -17 AS amount FROM generate_series(1, 5) ranks(pos)",
            Some(-17),
        ),
        (
            "SELECT p.row_id, 42 AS tag FROM range(1, 6) p(row_id)",
            Some(42),
        ),
    ] {
        let setup = [
            "CREATE TABLE pairs (x INT, y INT)".to_owned(),
            format!("INSERT INTO pairs {source}"),
        ];
        let providers = explain_series_56::providers(&setup, &[7, 2])
            .unwrap()
            .unwrap();
        let [(name, provider)] = providers.as_slice() else {
            panic!("missing provider")
        };
        assert_eq!(name, "pairs");
        let batches = SessionContext::new()
            .read_table(provider.clone())
            .unwrap()
            .collect()
            .await
            .unwrap();
        let expected: SltRows = (1..=5)
            .map(|k| {
                vec![
                    SltValue::Integer(k),
                    SltValue::Integer(constant.unwrap_or(k)),
                ]
            })
            .collect();
        assert_eq!(
            decode_slt_rows(&batches, RowPurpose::Constant).unwrap(),
            expected
        );
    }
}
