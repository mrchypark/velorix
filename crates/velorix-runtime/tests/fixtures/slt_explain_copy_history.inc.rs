// The native prefix deliberately omits some queries (including some DF COPY
// spellings). Reconstruct a separate plan-only prefix from the original SLT
// records. Never publish this state to native admission or execute COPY.
mod explain_copy_history_56 {
    use super::*;
    use datafusion::sql::{
        parser::{CopyToSource, Statement as Df},
        sqlparser::ast::{ObjectName, Query, TableFactor, Visit, Visitor},
    };
    use std::ops::ControlFlow;

    // Expanded records include reads and trivia that never enter setup. Also
    // charge every history walk (including the one handed to the planner), not
    // just the distinct SQL strings. Limits apply across incremental calls.
    pub(super) const MAX_RECORDS: usize = 1024;
    pub(super) const MAX_SQL_BYTES: usize = 128 * 1024;
    pub(super) const MAX_STATEMENT_BYTES: usize = 16 * 1024;
    pub(super) const MAX_COPIES: usize = 32;
    // A sealed file cannot be overwritten and need not occupy an open
    // producer slot. Keep a separate lifetime cap even after DROP; neither
    // path reservations nor verified counts expire with the table.
    const MAX_LIFETIME_COPIES: usize = 2 * MAX_COPIES;
    // Charge the larger of the SQL size and a fixed parsing cost *per
    // statement*. Long runs of short DDL need not pay for a full-sized
    // statement every visit. The byte cap still bounds cumulative parsing,
    // including at most 32768 visits, and tiny prefixes cannot be handed
    // to the planner arbitrarily often.
    const MIN_VISIT_BYTES: usize = 64;
    const MAX_HISTORY_WALKS: usize = 1024;
    const MAX_HISTORY_BYTES: usize = 2 * 1024 * 1024;

    pub(super) struct Prefix {
        first: usize,
        next: usize,
        bytes: usize,
        state: Option<Replay>,
    }

    #[derive(Default)]
    struct Replay {
        prior_analyze: bool,
        row_group_size: Option<usize>,
        verified_scratch: BTreeSet<String>,
        history: Vec<EarlierStatement>,
        history_bytes: usize,
        walk_cost: usize,
        walks: usize,
        visited_bytes: usize,
        copies: BTreeSet<usize>,
        targets: BTreeMap<String, usize>,
        csv_exports: BTreeSet<String>,
        unused_only: BTreeSet<String>,
        // A schema reservation is not a verified file or a row source.
        schema_only_stream: Option<String>,
        sealed: BTreeSet<String>,
        // Only a decoded, checked scratch CSV can supply a derived COPY.
        // Other declarations reserve names but confer no read authority.
        tables: BTreeMap<String, Option<usize>>,
    }

    impl Prefix {
        pub(super) fn new(records: &[Record<SltType>]) -> Option<Self> {
            let first = records.iter().position(|record| {
                matches!(record, Record::Query { sql, conditions, .. }
                    if !skipped_by_condition(conditions)
                    && sql.split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                        .any(|word| word.eq_ignore_ascii_case("copy"))
                    && (sql.len() > MAX_STATEMENT_BYTES
                        || sql.trim_start().get(..4).is_some_and(|s| s.eq_ignore_ascii_case("copy"))
                        || matches!(explain_single_56(sql), Some(Df::CopyTo(_)))))
            })?;
            Some(Self {
                first,
                next: 0,
                bytes: 0,
                state: Some(Replay::default()),
            })
        }

        pub(super) fn starts_before(&self, index: usize) -> bool {
            self.first < index
        }

        pub(super) async fn replay(
            &mut self,
            records: &[Record<SltType>],
            sql: &str,
            first_taint: Option<&serde_json::Value>,
        ) -> Option<(&[EarlierStatement], bool)> {
            if records.len() > MAX_RECORDS || records.len() < self.next {
                return None;
            }
            // Preflight the entire delta before any parsing or fixture work.
            // Each EXPLAIN is charged here and as a read if it reappears in
            // the next prefix: both passes parse it.
            self.charge_sql(sql)?;
            for record in &records[self.next..] {
                if let Record::Query { sql, .. } | Record::Statement { sql, .. } = record {
                    self.charge_sql(sql)?;
                }
            }
            let target = explain_single_56(sql)?;
            let references = bounded_plan(&target)?;
            // Consume each original record at most once. A bad prefix stays
            // invalid, even if the target or producer is subsequently dropped.
            let mut state = self.state.take()?;
            for (index, record) in records.iter().enumerate().skip(self.next) {
                AssertUnwindSafe(Box::pin(state.observe(index, record)))
                    .catch_unwind()
                    .await
                    .ok()??;
            }
            if let Some(taint) = first_taint {
                let index = usize::try_from(taint["record_index"].as_u64()?).ok()?;
                if taint["kind"] != "unsafe_query" || !state.copies.contains(&index) {
                    return None;
                }
            }
            if !state.copies.contains(&self.first) {
                return None;
            }
            self.next = records.len();
            let state = self.state.insert(state);
            if !references.is_disjoint(&state.unused_only)
                || state.schema_only_stream.as_ref().is_some_and(|name| references.contains(name))
            {
                return None;
            }
            state.charge_history()?;
            Some((&state.history, state.prior_analyze))
        }

        fn charge_sql(&mut self, sql: &str) -> Option<()> {
            self.bytes = self.bytes.checked_add(sql.len())?;
            (sql.len() <= MAX_STATEMENT_BYTES && self.bytes <= MAX_SQL_BYTES).then_some(())
        }
    }

    impl Replay {
        fn is_sealed(&self, target: &str) -> bool {
            self.sealed.iter().any(|path| target.starts_with(path))
        }

        fn charge_history(&mut self) -> Option<()> {
            self.walks = self.walks.checked_add(1)?;
            self.visited_bytes = self.visited_bytes.checked_add(self.walk_cost)?;
            (self.walks <= MAX_HISTORY_WALKS && self.visited_bytes <= MAX_HISTORY_BYTES)
                .then_some(())
        }

        fn push_history(&mut self, sql: String, expected: StatementExpect) -> Option<()> {
            self.history_bytes = self.history_bytes.checked_add(sql.len())?;
            self.walk_cost = self.walk_cost.checked_add(sql.len().max(MIN_VISIT_BYTES))?;
            if self.history_bytes > 64 * 1024 {
                return None;
            }
            self.history.push(EarlierStatement { sql, expected, usable: true });
            Some(())
        }

        async fn observe(&mut self, index: usize, record: &Record<SltType>) -> Option<()> {
            let (sql, query) = match record {
                Record::Statement { conditions, .. } | Record::Query { conditions, .. }
                    if skipped_by_condition(conditions) =>
                {
                    return Some(());
                }
                Record::Statement {
                    sql,
                    connection: Connection::Default,
                    retry: None,
                    expected: StatementExpect::Ok,
                    ..
                } => (sql, None),
                Record::Statement {
                    sql,
                    connection: Connection::Default,
                    retry: None,
                    expected: StatementExpect::Count(0),
                    ..
                } if counted_pushdown_setting(sql) => (sql, None),
                Record::Query {
                    sql,
                    connection: Connection::Default,
                    retry: None,
                    expected,
                    ..
                } => (sql, Some(expected)),
                Record::Comment { .. }
                | Record::Newline
                | Record::HashThreshold { .. }
                | Record::Control(Control::SortMode(_) | Control::ResultMode(_)) => {
                    return Some(());
                }
                _ => return None,
            };
            let parsed = explain_single_56(sql)?;
            // After a schema-only stream declaration no executed query, COPY,
            // further external declaration or derived snapshot may depend on
            // its contents. Keep only non-executing plans and local effects.
            if self.schema_only_stream.is_some()
                && (matches!(&parsed, Df::CreateExternalTable(_) | Df::CopyTo(_))
                    || (query.is_some()
                        && !matches!(&parsed, Df::Explain(plan) if !plan.options.analyze)))
            {
                return None;
            }
            let expected_count = if let Some(expected) = query {
                match &parsed {
                    Df::Explain(plan) if plan.options.analyze => {
                        // Only a prior read over verified scratch providers. Never
                        // execute ANALYZE, trust its metrics, or add it to setup.
                        let Df::Statement(inner) = plan.statement.as_ref() else {
                            return None;
                        };
                        let Statement::Query(query) = inner.as_ref() else {
                            return None;
                        };
                        let text = inner.to_string();
                        let refs = bounded_read(inner)?;
                        if !matches!(expected, QueryExpect::Results { types, label: None, .. }
                            if types.as_slice() == [SltType('T'), SltType('T')])
                            || query.with.is_some()
                            || refs.is_empty()
                            || !refs.is_subset(&self.verified_scratch)
                            || !safe_query(&text)
                            || parse_one(&text).ok().as_ref() != Some(inner.as_ref())
                            || session_mutation_reason(&text).is_some()
                        {
                            return None;
                        }
                        self.prior_analyze = true;
                        return Some(());
                    }
                    Df::Explain(_) => {
                        // Prior plan only: return before recording any effect.
                        // In particular, EXPLAIN COPY cannot reserve a path,
                        // supply a count or account for a COPY taint.
                        return bounded_plan(&parsed)
                            .map(|_| ())
                            .or_else(|| inert_series_plan(&parsed, expected))
                            .or_else(|| super::explain_inert_prior_56(&parsed, expected));
                    }
                    Df::Statement(stmt) => {
                        return (bounded_read(stmt.as_ref()).is_some()
                            && safe_query(sql)
                            && parse_one(sql).ok().as_ref() == Some(stmt.as_ref())
                            && session_mutation_reason(sql).is_none())
                        .then_some(());
                    }
                    Df::CopyTo(_) => {}
                    _ => return None,
                }
                let QueryExpect::Results {
                    types,
                    results,
                    label: None,
                    ..
                } = expected
                else {
                    return None;
                };
                let [count] = results.as_slice() else {
                    return None;
                };
                if types.as_slice() != [SltType('I')]
                    || count.len() > 2
                    || !count.parse::<usize>().is_ok_and(|n| (1..=64).contains(&n))
                {
                    return None;
                }
                Some(count)
            } else {
                None
            };
            let expected = match record {
                Record::Statement { expected, .. } => expected.clone(),
                _ => StatementExpect::Ok,
            };
            // A COPY option belongs to the writer, not to the next reader.
            // Lower it only in this private plan history. Both the count probe
            // and later provider replay must see the very same writer state.
            let restore = if matches!(&parsed, Df::CopyTo(c)
                if scratch_target_56(&c.target) && !c.options.is_empty())
            {
                let (base, size) = row_group_copy(sql, &parsed)?;
                self.push_history(format!("SET {ROW_GROUP} = {size}"), StatementExpect::Ok)?;
                self.push_history(base, expected)?;
                Some(match self.row_group_size {
                    Some(n) => format!("SET {ROW_GROUP} = {n}"),
                    None => format!("RESET {ROW_GROUP}"),
                })
            } else {
                self.push_history(sql.clone(), expected)?;
                None
            };
            match parsed {
                Df::CopyTo(copy) => {
                    let expected = expected_count?;
                    if self.copies.len() >= MAX_LIFETIME_COPIES
                        || self
                            .targets
                            .keys()
                            .filter(|target| !self.is_sealed(target))
                            .count()
                            >= MAX_COPIES
                        || self.targets.contains_key(&copy.target)
                        || self.is_sealed(&copy.target)
                    {
                        return None;
                    }
                    let csv_rows = match &copy.source {
                        CopyToSource::Query(query) => self.csv_scan_rows(query),
                        _ => None,
                    };
                    let rows = if copy.target.ends_with(".csv") {
                        explain_csv_copy_rows_56(sql).ok()?
                    } else if let Some(rows) = csv_rows {
                        // A plain star scan preserves every decoded row, with
                        // duplicates. This proves only the count, never the
                        // availability of a reader for the destination format.
                        let (stem, format) = copy
                            .target
                            .strip_prefix("test_files/scratch/")?
                            .rsplit_once('.')?;
                        if !matches!(format, "parquet" | "json" | "arrow")
                            || !stem.split('/').all(scratch_component_56)
                            || !copy.options.is_empty()
                            || !copy.partitioned_by.is_empty()
                            || copy
                                .stored_as
                                .as_ref()
                                .is_some_and(|s| !s.eq_ignore_ascii_case(format))
                        {
                            return None;
                        }
                        self.csv_exports.insert(copy.target.clone());
                        rows
                    } else if self.history.len() == self.copies.len() + 1 {
                        // No declarations or settings yet. Distinct earlier
                        // exports cannot affect an independent literal source.
                        explain_scratch_copy_rows_56(std::slice::from_ref(self.history.last()?))
                            .await
                            .ok()?
                    } else {
                        self.charge_history()?;
                        explain_scratch_copy_rows_56(&self.history).await.ok()?
                    };
                    if *expected != rows.to_string() {
                        return None;
                    }
                    if let Some(sql) = restore {
                        self.push_history(sql, StatementExpect::Ok)?;
                    }
                    self.targets.insert(copy.target, rows);
                    self.copies.insert(index);
                }
                Df::CreateExternalTable(mut create) => {
                    let name = simple_relation_name(&create.name)?;
                    if create.temporary
                        || create.or_replace
                        || create.if_not_exists
                        || self.tables.contains_key(&name)
                    {
                        return None;
                    }
                    normalize_scratch_roots_56(&mut create);
                    let [path] = create.locations.as_slice() else {
                        return None;
                    };
                    let mut rows = None;
                    if path.starts_with("test_files/scratch/") {
                        // Scope pruning must not hide an invalid declaration.
                        // Validate each provider at declaration time, including
                        // WITH ORDER, aliases and the actual scratch contents.
                        self.charge_history()?;
                        if self.csv_exports.contains(path) {
                            let (_, prior) = self.history.split_last()?;
                            let count = super::explain_csv_export_56(prior, sql).await?;
                            if self.targets.get(path) != Some(&count) {
                                return None;
                            }
                            // This validates setup, not a provider for a read.
                            self.unused_only.insert(name.clone());
                        } else {
                            let csv = create.file_type.eq_ignore_ascii_case("CSV");
                            if !csv && !create.file_type.eq_ignore_ascii_case("PARQUET") {
                                return None;
                            }
                            let providers = explain_scratch_providers_56(
                                &self.history,
                                std::slice::from_ref(sql),
                            )
                            .await
                            .ok()?;
                            if !matches!(providers.as_slice(), [(key, _)] if key == &name) {
                                return None;
                            }
                            self.verified_scratch.insert(name.clone());
                            if csv {
                                rows = Some(*self.targets.get(path)?);
                            }
                        }
                        self.sealed.insert(path.clone());
                    } else if !pinned_stream(&create, path) {
                        // Retain the original declaration in history. Only
                        // its typed catalog effect is known; no provider is
                        // created and no path is passed to storage.
                        ordered_stream_schema(&create, path)?;
                        self.schema_only_stream = Some(name.clone());
                    }
                    self.tables.insert(name, rows);
                }
                Df::Statement(stmt) => match stmt.as_ref() {
                    Statement::CreateTable(_) => {
                        let name = self.checked_local_table(stmt, sql).await?;
                        self.tables.insert(name, None);
                    }
                    Statement::Drop { names, .. } => {
                        let [name] = names.as_slice() else {
                            return None;
                        };
                        let key = simple_relation_name(name)?;
                        if self.schema_only_stream.as_ref() == Some(&key) {
                            return None;
                        }
                        if parse_one(&format!("DROP TABLE {name}")).ok().as_ref()
                            != Some(stmt.as_ref())
                        {
                            return None;
                        }
                        self.tables.remove(&key)?;
                        self.verified_scratch.remove(&key);
                        self.unused_only.remove(&key);
                    }
                    Statement::Set(_) | Statement::Reset(_)
                        if plan_setting(sql, &mut self.row_group_size) => {}
                    _ => return None,
                },
                Df::Reset(_) if plan_setting(sql, &mut self.row_group_size) => {}
                _ => return None,
            }
            Some(())
        }

        async fn checked_local_table(&mut self, mut stmt: Box<Statement>, sql: &str) -> Option<String> {
            let Statement::CreateTable(table) = stmt.as_mut() else {
                return None;
            };
            let name = simple_relation_name(&table.name)?;
            if self.tables.contains_key(&name) {
                return None;
            }
            // The complete live catalog proves this CREATE cannot be a
            // no-op. Normalize only the private validation AST, never history.
            if table.if_not_exists {
                if table.columns.is_empty() || !table.query.as_deref().is_some_and(bare_values_query) {
                    return None;
                }
                table.if_not_exists = false;
            }
            if let Some(query) = table.query.as_deref() {
                if !bare_values_query(query) {
                    if self.schema_only_stream.is_some() {
                        return None;
                    }
                    // No expression binding, coercion or aliasing: exactly the
                    // schema and rows already compared by the CSV provider.
                    if ordinary_create_shape_supported(table)
                        && table.columns.is_empty()
                        && self.csv_scan_rows(query).is_some()
                    {
                        return Some(name);
                    }
                    self.charge_history()?;
                    let (_, prior) = self.history.split_last()?;
                    let checked = super::explain_derived_table_56(prior, sql).await?;
                    return (checked == name).then_some(name);
                }
                let SetExpr::Values(values) = query.body.as_ref() else {
                    return None;
                };
                if !ordinary_create_shape_supported(table)
                    || !(1..=64).contains(&values.rows.len())
                    || values.rows.iter().any(|row| !(1..=16).contains(&row.len()))
                {
                    return None;
                }
                if table.columns.is_empty() {
                    if !ctas_values_are_literals(&query.body) {
                        return None;
                    }
                    let (_, _, rows) = prepare_ctas_values(&query.body, sql, None).ok()?;
                    return (rows.len() == values.rows.len()).then_some(name);
                }
            }
            // The catalog checks the entire literal grammar and binds a
            // memory-only table, including declared casts and nullability.
            if table.columns.is_empty() || !ordinary_create_shape_supported(table) {
                return None;
            }
            let tables = explain_catalog_56::providers(
                vec![Df::Statement(stmt)],
                &[datafusion::prelude::SessionConfig::new().batch_size()],
            )
            .await
            .ok()?;
            matches!(tables.as_slice(), [(key, _)] if key == &name).then_some(name)
        }

        fn csv_scan_rows(&self, query: &Query) -> Option<usize> {
            let SetExpr::Select(select) = query.body.as_ref() else {
                return None;
            };
            let TableFactor::Table { name, .. } = &select.from.first()?.relation else {
                return None;
            };
            let rows = self.tables.get(&simple_relation_name(name)?)?.as_ref()?;
            let Statement::Query(model) = parse_one(&format!("SELECT * FROM {name}")).ok()? else {
                return None;
            };
            (model.as_ref() == query).then_some(*rows)
        }
    }

    // DF56 unbounded CSV streams declare their schema and ordering without
    // inferring either from the path. Check a closed, ordered scalar schema
    // for a single local leaf outside scratch (explain_tree.slt:1305). The
    // model is parsed only; it never supplies a table, path or expected rows.
    fn ordered_stream_schema(
        create: &datafusion::sql::parser::CreateExternalTable,
        path: &str,
    ) -> Option<()> {
        let (leaf, suffix) = path.strip_prefix("./")?.rsplit_once('.')?;
        if !scratch_component_56(leaf)
            || !matches!(suffix, "csv" | "parquet")
            || !create.unbounded
            || !create.file_type.eq_ignore_ascii_case("CSV")
            || !create.options.is_empty()
            || !create.constraints.is_empty()
            || !create.table_partition_cols.is_empty()
            || !(1..=16).contains(&create.columns.len())
        {
            return None;
        }
        let mut names = BTreeSet::new();
        let mut columns = Vec::new();
        let mut order = Vec::new();
        for column in &create.columns {
            let id = &column.name;
            let ty = column.data_type.to_string();
            if id.quote_style != Some('"')
                || !scratch_component_56(&id.value)
                || !names.insert(id.value.to_ascii_lowercase())
                || !matches!(ty.as_str(), "DATE" | "VARCHAR" | "TIMESTAMP")
            {
                return None;
            }
            columns.push(format!("{id} {ty}"));
            order.push(id.to_string());
        }
        let Df::CreateExternalTable(model) = explain_single_56(&format!(
            "CREATE UNBOUNDED EXTERNAL TABLE stream_schema ({}) \
             STORED AS CSV WITH ORDER ({}) LOCATION './local.csv'",
            columns.join(", "),
            order.join(", ")
        ))? else {
            return None;
        };
        (create.columns == model.columns && create.order_exprs == model.order_exprs).then_some(())
    }

    // Never open unrelated pinned files. Only reserve a manifest-backed,
    // explicitly typed CSV stream. A selected scan still needs the ordinary
    // fixture provider's digest, schema and ordering checks.
    fn pinned_stream(create: &datafusion::sql::parser::CreateExternalTable, path: &str) -> bool {
        use datafusion::sql::sqlparser::ast::OrderBySort;

        let mut root = PathBuf::from("datafusion/sqllogictest");
        let mut relative = path;
        while let Some(rest) = relative.strip_prefix("../") {
            if !root.pop() {
                return false;
            }
            relative = rest;
        }
        if !create.unbounded
            || !create.file_type.eq_ignore_ascii_case("CSV")
            || !create.table_partition_cols.is_empty()
            || !create.constraints.is_empty()
            || !(1..=64).contains(&create.columns.len())
            || !matches!(create.options.as_slice(), [(k, SqlValue::SingleQuotedString(v))]
                if k.eq_ignore_ascii_case("format.has_header") && v.eq_ignore_ascii_case("true"))
            || !relative.ends_with(".csv")
            || relative
                .split('/')
                .any(|part| matches!(part, "" | "." | ".." | "scratch"))
        {
            return false;
        }
        root.push(relative);
        if !datafusion_fixture_policy::MANIFEST.lines().any(|line| {
            line.split_once('\t')
                .is_some_and(|(file, _)| root == Path::new(file))
        }) {
            return false;
        }
        let mut names = BTreeSet::new();
        create.columns.iter().all(|column| {
            column.name.quote_style.is_none()
                && names.insert(column.name.value.to_ascii_lowercase())
                && parse_column_type(&column.data_type.to_string()).is_some()
                && column.options.len() <= 1
                && column.options.iter().all(|o| {
                    o.name.is_none()
                        && matches!(o.option, ColumnOption::Null | ColumnOption::NotNull)
                })
        }) && create.order_exprs.iter().flatten().all(|order| {
            order.with_fill.is_none()
                && !matches!(order.options.sort, Some(OrderBySort::Using(_)))
                && matches!(&order.expr, Expr::Identifier(id)
                    if id.quote_style.is_none() && names.contains(&id.value.to_ascii_lowercase()))
        })
    }

    // Prior records only. Prove that this is a non-executing EXPLAIN, not
    // that its plan or expected output is correct. Never append it to setup
    // or pass the series (or the structural model) to a planner.
    fn inert_series_plan(statement: &Df, expected: &QueryExpect<SltType>) -> Option<()> {
        use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr};

        fn endpoint(arg: &FunctionArg) -> Option<u16> {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))) = arg else {
                return None;
            };
            let SqlValue::Number(n, false) = &value.value else {
                return None;
            };
            n.parse().ok().filter(|&v| v <= 1024)
        }

        let Df::Explain(plan) = statement else {
            return None;
        };
        if plan.options.analyze
            || !matches!(expected, QueryExpect::Results { types, .. }
                if types.as_slice() == [SltType('T'), SltType('T')])
        {
            return None;
        }
        let Df::Statement(inner) = plan.statement.as_ref() else {
            return None;
        };
        let Statement::Query(query) = inner.as_ref() else {
            return None;
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            return None;
        };
        let TableFactor::Table {
            name,
            args: Some(args),
            alias,
            ..
        } = &select.from.first()?.relation
        else {
            return None;
        };
        let [start, end] = args.args.as_slice() else {
            return None;
        };
        if simple_relation_name(name)? != "generate_series"
            || args.settings.is_some()
            || endpoint(end)?.checked_sub(endpoint(start)?)? >= 1024
            || alias.as_ref().is_some_and(|a| {
                a.at.is_some()
                    || a.name.quote_style.is_some()
                    || a.columns.len() > 1
                    || a.columns
                        .iter()
                        .any(|c| c.data_type.is_some() || c.name.quote_style.is_some())
            })
        {
            return None;
        }

        // Keep the bounded function policy, and forbid any additional query
        // hidden in a projection, including a function's subquery argument.
        struct Projection;
        impl Visitor for Projection {
            type Break = ();

            fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
                ControlFlow::Break(())
            }
        }
        bounded_read(inner)?;
        let text = inner.to_string();
        if select.projection.visit(&mut Projection).is_break()
            || parse_one(&text).ok().as_ref() != Some(inner.as_ref())
            || session_mutation_reason(&text).is_some()
        {
            return None;
        }

        // Only the projection, numeric bounds, name casing and plain alias
        // may vary. Full AST equality rejects joins, INTO, CTEs, modifiers,
        // additional sources, filters, set operations and query-level options.
        let Statement::Query(mut model) = parse_one("SELECT * FROM generate_series(0, 1)").ok()?
        else {
            return None;
        };
        let SetExpr::Select(plain) = model.body.as_mut() else {
            return None;
        };
        let TableFactor::Table {
            name: model_name,
            args: Some(model_args),
            alias: model_alias,
            ..
        } = &mut plain.from[0].relation
        else {
            return None;
        };
        model_name.clone_from(name);
        model_args.args.clone_from(&args.args);
        model_alias.clone_from(alias);
        plain.projection.clone_from(&select.projection);
        (&model == query).then_some(())
    }

    fn bounded_plan(statement: &Df) -> Option<BTreeSet<String>> {
        let Df::Explain(plan) = statement else {
            return None;
        };
        let Df::Statement(inner) = plan.statement.as_ref() else {
            return None;
        };
        let names = bounded_read(inner.as_ref())?;
        explain_read_input_56(statement)?;
        Some(names)
    }

    // Volatility checks do not bound constant folding. Inspect every call,
    // including nested arguments and subqueries, before handing EXPLAIN to
    // the planner. Unknown functions and aliases fail closed.
    fn bounded_read(statement: &Statement) -> Option<BTreeSet<String>> {
        #[derive(Default)]
        struct Budget {
            ctes: BTreeSet<String>,
            references: BTreeSet<String>,
        }

        impl Visitor for Budget {
            type Break = ();

            fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
                // DF can inline every use. Disallow recursion and shadowing;
                // a single global set is conservative across lexical scopes.
                if let Some(with) = &query.with {
                    if with.recursive {
                        return ControlFlow::Break(());
                    }
                    for cte in &with.cte_tables {
                        let alias = &cte.alias.name;
                        if alias.quote_style.is_some()
                            || self.ctes.len() >= 16
                            || !self.ctes.insert(alias.value.to_ascii_lowercase())
                        {
                            return ControlFlow::Break(());
                        }
                    }
                }
                ControlFlow::Continue(())
            }

            fn pre_visit_relation(&mut self, name: &ObjectName) -> ControlFlow<()> {
                let Some(key) = simple_relation_name(name) else {
                    return ControlFlow::Break(());
                };
                if !self.references.insert(key.clone()) && self.ctes.contains(&key) {
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            }

            fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
                let Expr::Function(f) = expr else {
                    return ControlFlow::Continue(());
                };
                match simple_relation_name(&f.name).as_deref() {
                    Some(
                        "count" | "sum" | "avg" | "min" | "max" | "array_agg" | "row_number"
                        | "rank" | "dense_rank" | "abs" | "floor" | "ceil" | "length" | "date_part"
                        | "date_trunc" | "date_bin" | "from_unixtime",
                    ) => ControlFlow::Continue(()),
                    _ => ControlFlow::Break(()),
                }
            }
        }
        let mut budget = Budget::default();
        statement
            .visit(&mut budget)
            .is_continue()
            .then_some(budget.references)
    }

    // Only these SET/RESET forms have a zero-count expectation in the
    // dynamic filter prefix. Preserve it for replay_session_setting.
    pub(super) fn counted_pushdown_setting(sql: &str) -> bool {
        matches!(
            sql.trim()
                .trim_end_matches(';')
                .trim()
                .to_ascii_lowercase()
                .as_str(),
            "set datafusion.execution.parquet.pushdown_filters = true"
                | "set datafusion.execution.parquet.pushdown_filters = false"
                | "reset datafusion.execution.parquet.pushdown_filters"
        )
    }

    const ROW_GROUP: &str = "datafusion.execution.parquet.max_row_group_size";

    fn row_group_size(value: &str) -> Option<usize> {
        if !value.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        value.parse().ok().filter(|n| (1..=1_048_576).contains(n))
    }

    // Only an explicit, terminal option on a local table scan. Reparse the
    // untouched prefix and check every COPY field; the scratch writer still
    // proves the full scan shape, ordering and typed source generation.
    fn row_group_copy(sql: &str, parsed: &Df) -> Option<(String, usize)> {
        let Df::CopyTo(copy) = parsed else {
            return None;
        };
        let [(key, SqlValue::SingleQuotedString(value))] = copy.options.as_slice() else {
            return None;
        };
        let CopyToSource::Query(query) = &copy.source else {
            return None;
        };
        if key != "format.max_row_group_size"
            || !copy.partitioned_by.is_empty()
            || copy.stored_as.as_ref().is_some_and(|s| !s.eq_ignore_ascii_case("parquet"))
            || !matches!(query.body.as_ref(), SetExpr::Select(select)
                if matches!(select.from.first().map(|f| &f.relation), Some(TableFactor::Table { .. })))
        {
            return None;
        }
        let size = row_group_size(value)?;
        let base = sql[..sql.to_ascii_lowercase().rfind("options")?].trim_end();
        let Df::CopyTo(plain) = explain_single_56(base)? else {
            return None;
        };
        if !plain.options.is_empty()
            || !plain.partitioned_by.is_empty()
            || plain.target != copy.target
            || plain.stored_as != copy.stored_as
            || !matches!(&plain.source, CopyToSource::Query(other) if other == query)
        {
            return None;
        }
        Some((base.to_owned(), size))
    }

    // Preserve the original setting for ordered replay and provider checks.
    // No key-only fallback: a rejected value must not reach the oracle.
    fn plan_setting(sql: &str, current_row_group: &mut Option<usize>) -> bool {
        let sql = sql.trim();
        let normalized = sql.strip_suffix(';').unwrap_or(sql).trim_end().to_ascii_lowercase();
        let Some((verb, rest)) = normalized.split_once(char::is_whitespace) else {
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
            // Keep the stricter iteration budget for COPY histories.
            "datafusion.optimizer.max_passes" => matches!(value, None | Some("0")),
            "datafusion.execution.parquet.enable_page_index" => {
                matches!(value, None | Some("true" | "false"))
            }
            ROW_GROUP => {
                *current_row_group = match value {
                    Some(v) => match row_group_size(v) {
                        Some(n) => Some(n),
                        None => return false,
                    },
                    None => None,
                };
                true
            }
            "datafusion.execution.target_partitions" if value == Some("32") => true,
            _ => super::explain_plan_setting_56(sql),
        }
    }
}
