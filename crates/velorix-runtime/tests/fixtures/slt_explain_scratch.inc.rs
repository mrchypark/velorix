include!("slt_explain_parquet.inc.rs");
include!("slt_explain_integer_parts.inc.rs");

type ExplainScratchInput56 = (
    String,
    BTreeMap<String, Vec<u8>>,
    datafusion::prelude::SessionConfig,
);

fn scratch_component_56(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn scratch_root_56(path: &str) -> bool {
    path.strip_prefix("test_files/scratch/")
        .and_then(|s| s.strip_suffix('/').or_else(|| s.strip_suffix(".parquet")))
        .is_some_and(|s| s.split('/').all(scratch_component_56))
}

// A bare component can only denote a directory: every accepted COPY leaf
// must end in .parquet. Normalize the parsed declaration (never the source
// SQL or COPY target) before comparing aliases or constructing listing URLs.
fn normalize_scratch_roots_56(create: &mut datafusion::sql::parser::CreateExternalTable) {
    if !create.file_type.eq_ignore_ascii_case("PARQUET") {
        return;
    }
    for path in &mut create.locations {
        if path
            .strip_prefix("test_files/scratch/")
            .is_some_and(|s| s.split('/').all(scratch_component_56))
        {
            path.push('/');
        }
    }
}

// A COPY may name a concrete Hive leaf, never a pattern or a partition writer.
// Its directory structure is checked against every alias at declaration time.
fn scratch_target_56(path: &str) -> bool {
    let Some(stem) = path
        .strip_prefix("test_files/scratch/")
        .and_then(|s| s.strip_suffix(".parquet"))
    else {
        return false;
    };
    let mut parts = stem.rsplit('/');
    parts.next().is_some_and(scratch_component_56)
        && parts.all(|part| {
            scratch_component_56(part)
                || part.split_once('=').is_some_and(|(key, value)| {
                    scratch_component_56(key)
                        && scratch_component_56(value)
                        && value != "__HIVE_DEFAULT_PARTITION__"
                })
        })
}

// Require one directory per declared key, in order. Do not let the listing
// provider silently skip a malformed part or infer a different partition type.
fn scratch_member_56(create: &datafusion::sql::parser::CreateExternalTable, file: &str) -> bool {
    let [root] = create.locations.as_slice() else {
        return false;
    };
    if !scratch_root_56(root) || !scratch_target_56(file) {
        return false;
    }
    let keys = &create.table_partition_cols;
    if keys.len() > 8 {
        return false;
    }
    if !root.ends_with('/') {
        return keys.is_empty() && file == root;
    }
    let Some(relative) = file.strip_prefix(root) else {
        return false;
    };
    let mut parts = relative.split('/');
    let mut seen = BTreeSet::new();
    for key in keys {
        let Some((name, value)) = parts.next().and_then(|part| part.split_once('=')) else {
            return false;
        };
        if name != key || name.bytes().any(|b| b.is_ascii_uppercase()) || !seen.insert(name) {
            return false;
        }
        let mut columns = create
            .columns
            .iter()
            .filter(|c| c.name.value.eq_ignore_ascii_case(name));
        let Some(column) = columns.next() else {
            return false;
        };
        if columns.next().is_some()
            || column.name.quote_style.is_some()
            || !column.options.is_empty()
        {
            return false;
        }
        match parse_column_type(&column.data_type.to_string()) {
            Some(SltColumnType::Text) => {}
            Some(SltColumnType::Int32) if value.parse::<i32>().is_ok() => {}
            Some(SltColumnType::Integer) if value.parse::<i64>().is_ok() => {}
            _ => return false,
        }
    }
    parts.count() == 1 && (keys.is_empty() || create.columns.len() > keys.len())
}

#[derive(Default)]
struct ScratchLocation56 {
    indices: Vec<usize>,
    sealed: bool,
    inferred: bool,
    parts: BTreeMap<String, Vec<u8>>,
}

struct ScratchReplay56 {
    locations: BTreeMap<String, ScratchLocation56>,
    configs: Vec<datafusion::prelude::SessionConfig>,
}

// The query-I gate sees the prefix ending at COPY, before any declaration.
// Use the same history and producer checks as a scan, without inventing a DDL.
async fn explain_scratch_copy_rows_56(history: &[EarlierStatement]) -> Result<usize, String> {
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use datafusion::sql::parser::{DFParser, Statement as Df};

    let last = history.last().ok_or("scratch parquet: missing COPY")?;
    if last.sql.len() > 64 * 1024 {
        return Err("scratch parquet: oversized statement".into());
    }
    let mut parsed = DFParser::parse_sql(&last.sql).map_err(|e| e.to_string())?;
    let Some(Df::CopyTo(copy)) = parsed.pop_front() else {
        return Err("scratch parquet: expected final COPY".into());
    };
    let mut replay = scratch_replay_56(history, &[], Some(&copy.target)).await?;
    let bytes = replay
        .locations
        .remove(&copy.target)
        .and_then(|mut input| input.parts.remove(&copy.target))
        .ok_or("scratch parquet: missing COPY snapshot")?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .map_err(|e| e.to_string())?;
    usize::try_from(reader.metadata().file_metadata().num_rows()).map_err(|e| e.to_string())
}

async fn scratch_replay_56(
    history: &[EarlierStatement],
    setup: &[String],
    probe: Option<&str>,
) -> Result<ScratchReplay56, String> {
    use datafusion::sql::parser::{CopyToSource, CreateExternalTable, DFParser, Statement as Df};
    use datafusion::sql::sqlparser::ast::{TableFactor, TableObject};

    const MAX_TABLES: usize = 32;
    const MAX_PARTS: usize = 32;

    fn single(sql: &str) -> Result<Df, String> {
        if sql.len() > 64 * 1024 {
            return Err("scratch parquet: oversized statement".into());
        }
        let mut statements = DFParser::parse_sql(sql).map_err(|e| e.to_string())?;
        if statements.len() != 1 {
            return Err("scratch parquet: expected one statement".into());
        }
        let mut statement = statements.pop_front().unwrap();
        if let Df::CreateExternalTable(create) = &mut statement {
            normalize_scratch_roots_56(create);
        }
        Ok(statement)
    }

    // The provider validates the individual scalar fields. Keep the original
    // declaration intact, including its explicit schema, for DF to plan.
    fn location(create: &CreateExternalTable) -> Result<&str, String> {
        let [path] = create.locations.as_slice() else {
            return Err("scratch parquet: expected one location".into());
        };
        if !create.file_type.eq_ignore_ascii_case("PARQUET") {
            return Err(format!(
                "scratch: unsupported file format: {}",
                create.file_type
            ));
        }
        if !scratch_root_56(path) {
            return Err("scratch parquet: invalid file or directory path".into());
        }
        if !create.options.is_empty() {
            return Err("scratch parquet: unsupported reader options".into());
        }
        if !create.constraints.is_empty()
            || create.order_exprs.iter().flatten().any(|order| {
                !matches!(order.expr, Expr::Identifier(_)) || order.with_fill.is_some()
            })
            || create.if_not_exists
            || create.or_replace
            || create.temporary
            || create.unbounded
        {
            return Err("scratch parquet: unsupported declaration modifiers or ordering".into());
        }
        Ok(path)
    }

    // Allow only settings immaterial to checked local rows, plus row-group
    // size and statistics for writers which apply them at COPY time.
    fn producer_options(
        ctx: &SessionContext,
        configurable_writer: bool,
    ) -> BTreeMap<String, Option<String>> {
        ctx.state()
            .config_options()
            .entries()
            .into_iter()
            .filter(|entry| {
                if configurable_writer
                    && entry.key == "datafusion.execution.parquet.statistics_enabled"
                {
                    return false;
                }
                !matches!(
                    entry.key.as_str(),
                    "datafusion.execution.target_partitions"
                        | "datafusion.execution.collect_statistics"
                        | "datafusion.execution.parquet.enable_page_index"
                        | "datafusion.execution.parquet.max_row_group_size"
                        | "datafusion.execution.parquet.pushdown_filters"
                        | "datafusion.explain.analyze_level"
                        | "datafusion.explain.show_statistics"
                        | "datafusion.optimizer.enable_topk_dynamic_filter_pushdown"
                        | "datafusion.optimizer.enable_join_dynamic_filter_pushdown"
                        | "datafusion.optimizer.enable_aggregate_dynamic_filter_pushdown"
                        | "datafusion.optimizer.repartition_file_min_size"
                        | "datafusion.optimizer.hash_join_single_partition_threshold"
                        | "datafusion.optimizer.hash_join_single_partition_threshold_rows"
                        | "datafusion.runtime.list_files_cache_limit"
                        | "datafusion.explain.logical_plan_only"
                        | "datafusion.explain.physical_plan_only"
                        | "datafusion.optimizer.enable_round_robin_repartition"
                        | "datafusion.optimizer.enable_sort_pushdown"
                        | "datafusion.optimizer.repartition_joins"
                        | "datafusion.optimizer.repartition_aggregations"
                        | "datafusion.optimizer.repartition_windows"
                        | "datafusion.optimizer.repartition_file_scans"
                        | "datafusion.optimizer.preserve_file_partitions"
                )
            })
            .map(|entry| (entry.key, entry.value))
            .collect()
    }

    fn overlaps(a: &str, b: &str) -> bool {
        a.starts_with(b) || b.starts_with(a)
    }

    if setup.is_empty() != probe.is_some() || setup.len() > MAX_TABLES {
        return Err("scratch parquet: invalid declaration count".into());
    }
    let mut locations = BTreeMap::<String, ScratchLocation56>::new();
    if let Some(path) = probe {
        locations.entry(path.to_owned()).or_default();
    }
    let mut names = BTreeMap::new();
    let mut configs = vec![None; setup.len()];
    for (index, sql) in setup.iter().enumerate() {
        let Df::CreateExternalTable(create) = single(sql)? else {
            return Err("scratch parquet: expected an external table".into());
        };
        let name = simple_relation_name(&create.name).ok_or("scratch parquet: invalid name")?;
        let path = location(&create)?;
        if names.insert(name, index).is_some()
            || locations
                .keys()
                .any(|prior| prior != path && overlaps(prior, path))
        {
            return Err("scratch parquet: conflicting name or location".into());
        }
        locations
            .entry(path.to_owned())
            .or_default()
            .indices
            .push(index);
    }

    // Parse even statements that do not contain the raw path. Substring tests
    // miss aliases, escaped targets and extra statements after a semicolon.
    // Only an unmodified generation created under modeled settings can
    // supply a typed batch. A later write cannot change an earlier snapshot.
    let mut locals = BTreeMap::new();
    let mut external = BTreeSet::new();
    let ctx = SessionContext::new();
    let defaults = producer_options(&ctx, false);
    let writer_defaults = producer_options(&ctx, true);
    let dialect = ctx.state().config_options().sql_parser.dialect;
    let mut declarations = 0;
    let mut count = 0;
    for item in history {
        let counted_setting = item.expected == StatementExpect::Count(0)
            && explain_copy_history_56::counted_pushdown_setting(&item.sql);
        if !item.usable || (item.expected != StatementExpect::Ok && !counted_setting) {
            return Err("scratch parquet: unverified history".into());
        }
        let statement = single(&item.sql)?;
        if matches!(&statement, Df::Reset(_))
            || matches!(&statement, Df::Statement(stmt) if matches!(stmt.as_ref(), Statement::Set(_) | Statement::Reset(_)))
        {
            let (replayed, _) = replay_session_setting(&ctx, item).await?;
            if !replayed || ctx.state().config_options().sql_parser.dialect != dialect {
                return Err("scratch parquet: unsupported session setting or dialect".into());
            }
            continue;
        }
        match statement {
            Df::CreateExternalTable(create) => {
                let name =
                    simple_relation_name(&create.name).ok_or("scratch parquet: invalid name")?;
                if let Some(&index) = names.get(&name) {
                    if setup[index] != item.sql || configs[index].is_some() {
                        return Err("scratch parquet: ambiguous declaration".into());
                    }
                    configs[index] = Some(ctx.state().config().clone());
                } else if locals.contains_key(&name)
                    || !external.insert(name)
                    || create.locations.iter().any(|path| {
                        !scratch_root_56(path)
                            || locations
                                .keys()
                                .any(|root| root != path && overlaps(root, path))
                    })
                {
                    return Err("scratch parquet: conflicting external history".into());
                }
                // A scoped-out alias also seals its location against later writes.
                if create
                    .locations
                    .iter()
                    .any(|path| locations.contains_key(path))
                {
                    let path = location(&create)?;
                    let input = locations.get_mut(path).unwrap();
                    declarations += 1;
                    if declarations > MAX_TABLES {
                        return Err("scratch parquet: too many declarations".into());
                    }
                    if input.parts.is_empty() {
                        return Err(format!(
                            "scratch parquet: no prior COPY in history for {path}"
                        ));
                    }
                    if !input
                        .parts
                        .keys()
                        .all(|file| scratch_member_56(&create, file))
                    {
                        return Err(format!(
                            "scratch parquet: invalid partition layout for {path}"
                        ));
                    }
                    input.sealed = true;
                    input.inferred |= create.columns.is_empty();
                }
            }
            Df::CopyTo(copy) => {
                if !scratch_target_56(&copy.target) {
                    return Err("scratch parquet: unsafe COPY path".into());
                }
                let Some((_, input)) = locations.iter_mut().find(|(root, _)| {
                    copy.target == **root
                        || (root.ends_with('/') && copy.target.starts_with(root.as_str()))
                }) else {
                    continue;
                };
                count += 1;
                if input.sealed || input.parts.contains_key(&copy.target) {
                    return Err(format!(
                        "scratch parquet: late or duplicate COPY: {}",
                        copy.target
                    ));
                }
                if !copy.options.is_empty()
                    || !copy.partitioned_by.is_empty()
                    || copy
                        .stored_as
                        .as_ref()
                        .is_some_and(|s| !s.eq_ignore_ascii_case("PARQUET"))
                    || count > MAX_PARTS
                {
                    return Err("scratch parquet: unsupported COPY or part limit".into());
                }
                let integers = explain_integer_parts_56::candidate(&copy.source);
                if integers.is_some() && item.sql.len() > explain_integer_parts_56::MAX_SQL_BYTES {
                    return Err("scratch VALUES COPY byte limit".into());
                }
                // Match the writer dispatch in explain_parquet_56::scan. A
                // table FROM must pass its full scan check or fail; it cannot
                // fall through to the literal writer with default properties.
                let configurable = integers.is_some()
                    || match &copy.source {
                        CopyToSource::Relation(_) => true,
                        CopyToSource::Query(query) => matches!(query.body.as_ref(),
                            SetExpr::Select(select) if matches!(
                                select.from.first().map(|from| &from.relation),
                                Some(TableFactor::Table { .. })
                            )
                        ),
                    };
                let expected = if configurable {
                    &writer_defaults
                } else {
                    &defaults
                };
                if !(1..=1024).contains(&ctx.state().config().target_partitions())
                    || &producer_options(&ctx, configurable) != expected
                {
                    return Err("scratch parquet: unsupported COPY settings".into());
                }
                let bytes = match integers {
                    Some(query) => explain_integer_parts_56::snapshot(query, &ctx).await,
                    None => explain_parquet_56::snapshot(&copy.source, &locals, &ctx).await,
                }
                .map_err(|e| format!("scratch parquet: COPY for {}: {e}", copy.target))?;
                input.parts.insert(copy.target, bytes);
            }
            Df::Statement(stmt) => match *stmt {
                Statement::CreateTable(table) => {
                    let key = simple_relation_name(&table.name).ok_or("invalid local table")?;
                    if table.if_not_exists
                        || table.or_replace
                        || names.contains_key(&key)
                        || external.contains(&key)
                        || locals.contains_key(&key)
                    {
                        return Err("scratch parquet: conflicting local table".into());
                    }
                    // In-memory VALUES rows do not depend on Parquet writer
                    // settings. Bind those only when a COPY reads this generation.
                    let supported = (1..=1024).contains(&ctx.state().config().target_partitions())
                        && producer_options(&ctx, true) == writer_defaults;
                    locals.insert(
                        key,
                        supported.then(|| Box::new(Statement::CreateTable(table))),
                    );
                }
                Statement::Drop {
                    object_type: datafusion::sql::sqlparser::ast::ObjectType::Table,
                    names: dropped,
                    ..
                } => {
                    for name in dropped {
                        let key = simple_relation_name(&name).ok_or("invalid DROP target")?;
                        if names.contains_key(&key) {
                            return Err("scratch parquet: conflicting DROP".into());
                        }
                        locals.remove(&key);
                        external.remove(&key);
                    }
                }
                Statement::Insert(insert) => {
                    let TableObject::TableName(name) = &insert.table else {
                        return Err("scratch parquet: unsupported INSERT".into());
                    };
                    let key = simple_relation_name(name).ok_or("invalid INSERT target")?;
                    let Some(source) = locals.get_mut(&key) else {
                        return Err("scratch parquet: nonlocal INSERT".into());
                    };
                    *source = None;
                }
                _ => return Err("scratch parquet: unsupported history".into()),
            },
            _ => return Err("scratch parquet: unsupported history".into()),
        }
    }
    let configs = configs
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or("scratch parquet: missing declaration")?;
    Ok(ScratchReplay56 { locations, configs })
}

// Called after relation/session scoping on the scratch subset, including mixed setups.
async fn explain_scratch_inputs_56(
    history: &[EarlierStatement],
    setup: &[String],
) -> Result<Vec<ExplainScratchInput56>, String> {
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let ScratchReplay56 { locations, configs } = scratch_replay_56(history, setup, None).await?;
    let mut objects = vec![BTreeMap::new(); setup.len()];
    let mut remaining = 32_usize * 1024 * 1024;
    for input in locations.into_values() {
        let mut files = BTreeMap::new();
        let mut schema = None;
        for (path, bytes) in input.parts {
            // Charge every returned copy before cloning the shared snapshot.
            remaining = remaining
                .checked_sub(bytes.len() * input.indices.len())
                .ok_or("scratch parquet: total byte limit")?;
            let bytes = bytes::Bytes::from(bytes);
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
                .map_err(|e| e.to_string())?;
            if input.inferred && schema.as_ref().is_some_and(|s| s != reader.schema()) {
                return Err("scratch parquet: inconsistent directory schemas".into());
            }
            schema = Some(reader.schema().clone());
            drop(reader);
            files.insert(path, Vec::from(bytes));
        }
        let (&first, aliases) = input.indices.split_first().expect("selected location");
        for &alias in aliases {
            objects[alias] = files.clone();
        }
        objects[first] = files;
    }
    Ok(setup
        .iter()
        .cloned()
        .zip(objects)
        .zip(configs)
        .map(|((sql, files), config)| (sql, files, config))
        .collect())
}

#[cfg(test)]
mod explain_scratch_tests_56 {
    use super::*;

    const FILE: &str = "test_files/scratch/demo/one.parquet";
    const COPY: &str = "COPY (SELECT column1 AS id, column2 AS s FROM VALUES \
        (1, {value: 100, label: 'alpha'}), (2, {value: 200, label: 'beta'})) \
        TO 'test_files/scratch/demo/one.parquet' STORED AS PARQUET;";
    const DDL: &str = "CREATE EXTERNAL TABLE one STORED AS PARQUET\n\
        LOCATION 'test_files/scratch/demo/one.parquet';";
    const DIR: &str = "CREATE EXTERNAL TABLE many STORED AS PARQUET \
        LOCATION 'test_files/scratch/demo/parts/'";
    const PART: &str = "COPY (SELECT 1 AS id, {value: 100} AS s) \
        TO 'test_files/scratch/demo/parts/a.parquet'";

    async fn reject(statements: &[&str], ddl: &str) {
        let history = generation_history(statements);
        assert!(
            explain_scratch_inputs_56(&history, &[ddl.to_owned()])
                .await
                .is_err(),
            "{statements:?}"
        );
    }

    #[tokio::test]
    async fn preserves_declarations_and_individual_objects() {
        let second = PART
            .replace("1 AS", "2 AS")
            .replace("a.parquet", "b.parquet");
        let history = generation_history(&[COPY, DDL, &second, PART, DIR]);
        let setup = [DIR.to_owned(), DDL.to_owned()];
        let inputs = explain_scratch_inputs_56(&history, &setup).await.unwrap();
        assert_eq!(inputs.len(), 2);
        assert_eq!(inputs[0].0, DIR);
        assert_eq!(inputs[1].0, DDL);
        assert_eq!(inputs[1].1.len(), 1);
        assert!(inputs[1].1[FILE].starts_with(b"PAR1"));
        let parts = &inputs[0].1;
        assert_eq!(parts.len(), 2);
        assert_ne!(
            parts["test_files/scratch/demo/parts/a.parquet"],
            parts["test_files/scratch/demo/parts/b.parquet"]
        );
    }

    #[tokio::test]
    async fn bare_directory_and_slash_alias_share_one_sealed_snapshot() {
        use datafusion::physical_plan::collect;

        let bare = DIR.replace("parts/", "parts").replace("many", "bare");
        let sibling = PART.replace("parts/", "parts_extra/");
        let history = generation_history(&[&sibling, PART, &bare, DIR]);
        let setup = [bare.clone(), DIR.to_owned()];
        let inputs = explain_scratch_inputs_56(&history, &setup).await.unwrap();
        assert_eq!(inputs[0].0, bare);
        assert_eq!(inputs[0].1.len(), 1);
        assert_eq!(inputs[0].1, inputs[1].1);
        let ctx = SessionContext::new();
        for (_, table) in pinned_explain_56::generated(inputs).await.unwrap() {
            let plan = table.scan(&ctx.state(), None, &[], None).await.unwrap();
            let batches = collect(plan, ctx.task_ctx()).await.unwrap();
            assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        }

        let late = PART.replace("a.parquet", "b.parquet");
        reject(&[PART, &bare, &late, DIR], DIR).await;
        reject(&[PART, DIR, &late, &bare], &bare).await;
        reject(&[&sibling, &bare], &bare).await;
        for invalid in [
            "parts//",
            "parts/..",
            "parts%2F",
            "parts/*",
            "parts.parquet/",
        ] {
            let ddl = bare.replace("parts", invalid);
            reject(&[PART, &ddl], &ddl).await;
        }
    }

    #[tokio::test]
    async fn distinguishes_missing_producers_from_unsupported_readers() {
        let bare = DIR.replace("parts/", "parts");
        for (ddl, reason) in [
            (bare.clone(), "no prior COPY in history"),
            (bare.replace("PARQUET", "CSV"), "unsupported file format"),
            (
                format!("{bare} OPTIONS ('binary_as_string' 'true')"),
                "unsupported reader options",
            ),
        ] {
            let history = generation_history(&[&ddl]);
            let Err(error) = explain_scratch_inputs_56(&history, &[ddl]).await else {
                panic!("accepted declaration without a verified producer");
            };
            assert!(error.contains(reason), "{error}");
        }
    }

    #[tokio::test]
    async fn hive_scan_reads_verified_partition_values_and_keeps_file_order() {
        use datafusion::physical_plan::{collect, displayable};

        let ddl = "CREATE EXTERNAL TABLE events (id BIGINT) STORED AS PARQUET \
            PARTITIONED BY (region STRING, bucket INT) WITH ORDER (region ASC, id DESC) \
            LOCATION 'test_files/scratch/events/'";
        let a = "COPY (SELECT column1 AS id FROM (VALUES (3), (1))) \
            TO 'test_files/scratch/events/region=A/bucket=7/data.parquet'";
        let b = a.replace("region=A/bucket=7", "region=B/bucket=8");
        let history = generation_history(&[
            "SET datafusion.optimizer.enable_round_robin_repartition = false",
            "SET datafusion.execution.target_partitions = 2",
            a,
            &b,
            ddl,
        ]);
        let inputs = explain_scratch_inputs_56(&history, &[ddl.into()])
            .await
            .unwrap();
        assert_eq!(inputs[0].1.len(), 2);
        let tables = pinned_explain_56::generated(inputs).await.unwrap();
        let ctx = SessionContext::new();
        let plan = tables[0]
            .1
            .scan(&ctx.state(), None, &[], None)
            .await
            .unwrap();
        let text = displayable(plan.as_ref()).one_line().to_string();
        assert!(text.contains("file_type=parquet"), "{text}");
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            for i in 0..batch.num_rows() {
                let value = |key| {
                    arrow::util::display::array_value_to_string(
                        batch.column_by_name(key).unwrap().as_ref(),
                        i,
                    )
                    .unwrap()
                };
                rows.push((value("region"), value("bucket"), value("id")));
            }
        }
        // Scan partitions may arrive in either order. Keep each file's row order.
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            rows,
            [
                ("A", "7", "3"),
                ("A", "7", "1"),
                ("B", "8", "3"),
                ("B", "8", "1")
            ]
            .map(|(r, b, id)| (r.to_owned(), b.to_owned(), id.to_owned()))
        );
    }

    #[tokio::test]
    async fn hive_layout_rejects_unaccounted_parts_and_unverified_writes() {
        let ddl = "CREATE EXTERNAL TABLE events (id BIGINT) STORED AS PARQUET \
            PARTITIONED BY (region STRING, bucket INT) LOCATION 'test_files/scratch/events/'";
        let a = "COPY (SELECT 1 AS id) TO 'test_files/scratch/events/region=A/bucket=7/a.parquet'";
        for bad in [
            "bucket=8/region=B",
            "region=B/bucket=bad",
            "region=B/bucket=2147483648",
            "region=__HIVE_DEFAULT_PARTITION__/bucket=8",
            "region=B/bucket=8/extra=1",
            "region=B",
            "region=B/bucket=8%2F9",
            "region=B/../bucket=8",
        ] {
            reject(&[a, &a.replace("region=A/bucket=7", bad), ddl], ddl).await;
        }
        let b = a.replace("region=A", "region=B");
        reject(&[a, ddl, &b], ddl).await;
        reject(&[a, a, ddl], ddl).await;
        reject(&[a, &b.replace("1 AS", "random() AS"), ddl], ddl).await;
        let alias = DIR.replace("demo/parts/", "events/");
        reject(&[a, ddl, &alias], ddl).await;
        let mut history = generation_history(&[a, &b, ddl]);
        history[1].usable = false;
        assert!(
            explain_scratch_inputs_56(&history, &[ddl.into()])
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn requires_unique_ordered_statement_ok_provenance() {
        let setup = [DDL.to_owned()];
        for rows in [
            &[DDL][..],
            &[COPY],
            &[DDL, COPY],
            &[COPY, COPY, DDL],
            &[COPY, DDL, COPY],
            &[COPY, DDL, DDL],
            &[COPY, DDL, "DROP TABLE one"],
            &["CREATE TABLE ONE (id INT)", COPY, DDL],
        ] {
            reject(rows, DDL).await;
        }
        for i in 0..2 {
            let mut history = generation_history(&[COPY, DDL]);
            history[i].usable = false;
            assert!(explain_scratch_inputs_56(&history, &setup).await.is_err());
            history[i].usable = true;
            history[i].expected = StatementExpect::Count(0);
            assert!(explain_scratch_inputs_56(&history, &setup).await.is_err());
        }
    }

    #[tokio::test]
    async fn rejects_path_aliases_options_and_unmodeled_sources() {
        for path in [
            "/test_files/scratch/a.parquet",
            "s3://bucket/test_files/scratch/a.parquet",
            "test_files/scratch/demo/../a.parquet",
            "test_files/scratch/demo//a.parquet",
            "test_files/scratch/demo%2Fa.parquet",
        ] {
            let ddl = DDL.replace(FILE, path);
            reject(&[&COPY.replace(FILE, path), &ddl], &ddl).await;
            reject(&[COPY, &COPY.replace(FILE, path), DDL], DDL).await;
        }
        for ddl in [
            DDL.replace("TABLE one", "TABLE IF NOT EXISTS one"),
            DDL.replace(';', " OPTIONS ('format.skip_metadata' 'true')"),
            format!("{DDL} SELECT 2"),
        ] {
            reject(&[COPY, &ddl], &ddl).await;
        }
        for copy in [
            PART.replace("parts/", "parts_extra/"),
            PART.replace("parts/", "parts/sub/"),
            PART.replace("100", "random()"),
            format!("{PART} STORED AS CSV"),
            format!("{PART} PARTITIONED BY (id)"),
            format!("{PART} OPTIONS ('format.compression' 'snappy')"),
            format!("{PART}; SELECT 2"),
        ] {
            reject(&[&copy, DIR], DIR).await;
        }
        let other = PART
            .replace("a.parquet", "b.parquet")
            .replace("AS id", "AS x");
        reject(&[PART, &other, DIR], DIR).await;
        reject(&[PART, DIR, &PART.replace("a.parquet", "b.parquet")], DIR).await;
    }

    #[tokio::test]
    async fn rejects_unverified_generations_and_non_scan_copy_queries() {
        let create = "CREATE TABLE src (id INT) AS VALUES (1)";
        for source in ["src", "(SELECT * FROM src ORDER BY id ASC NULLS LAST)"] {
            let copy = format!("COPY {source} TO '{FILE}'");
            reject(&[create, "INSERT INTO src VALUES (2)", &copy, DDL], DDL).await;
            reject(&[create, "DROP TABLE src", &copy, DDL], DDL).await;
            reject(&[&copy, DDL], DDL).await;
        }
        for source in [
            "(SELECT id AS id FROM src)",
            "(SELECT * FROM src WHERE id = 1)",
            "(SELECT * FROM src ORDER BY id LIMIT 1)",
            "(SELECT * FROM src ORDER BY random())",
            "(SELECT * FROM src ORDER BY id, id)",
            "(SELECT * FROM src ORDER BY absent)",
            "(SELECT * FROM src CROSS JOIN src AS t)",
            "(SELECT * FROM src UNION ALL SELECT * FROM src)",
            "(WITH src AS (VALUES (9)) SELECT * FROM src)",
            "(SELECT * FROM src AS t)",
            "(SELECT * FROM public.src)",
        ] {
            let copy = format!("COPY {source} TO '{FILE}'");
            reject(&[create, &copy, DDL], DDL).await;
            let mixed = generation_history(&[create, &copy, DDL, PART, DIR]);
            assert!(
                explain_scratch_inputs_56(&mixed, &[DDL.into(), DIR.into()])
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn aliases_share_files_but_capture_settings_in_declaration_order() {
        let second = DDL.replace("TABLE one", "TABLE second_alias");
        let third = DDL.replace("TABLE one", "TABLE third_alias");
        let history = generation_history(&[
            "SET datafusion.execution.target_partitions = 1",
            "SET datafusion.execution.parquet.pushdown_filters = false",
            "SET datafusion.optimizer.repartition_joins = false",
            "SET datafusion.explain.logical_plan_only = true",
            COPY,
            DDL,
            "SET datafusion.execution.target_partitions = 2",
            "SET datafusion.execution.parquet.pushdown_filters = true",
            &second,
            "RESET datafusion.execution.parquet.pushdown_filters",
            "SET datafusion.execution.target_partitions = 3",
            &third,
            "SET datafusion.execution.target_partitions = 4",
        ]);
        let setup = [third.clone(), DDL.into(), second.clone()];
        let inputs = explain_scratch_inputs_56(&history, &setup).await.unwrap();
        assert_eq!(inputs.len(), 3);
        for (index, partitions) in [3, 1, 2].into_iter().enumerate() {
            assert_eq!(inputs[index].0, setup[index]);
            assert_eq!(inputs[index].1, inputs[0].1);
            assert_eq!(inputs[index].2.target_partitions(), partitions);
        }
        let pushdown = |index: usize| inputs[index].2.options().execution.parquet.pushdown_filters;
        assert!(!pushdown(1));
        assert!(pushdown(2));
        assert_eq!(
            pushdown(0),
            SessionContext::new()
                .state()
                .config_options()
                .execution
                .parquet
                .pushdown_filters
        );

        // Relation scoping may retain only the last alias.
        let scoped = explain_scratch_inputs_56(&history, &[third]).await.unwrap();
        assert_eq!(scoped[0].1, inputs[0].1);
        assert_eq!(scoped[0].2.target_partitions(), 3);
        assert!(
            explain_scratch_inputs_56(&history, &[DDL.into(), DDL.into()])
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn heterogeneous_parts_require_explicit_schema_and_seal_on_first_alias() {
        let a = "COPY (SELECT 1 AS id) TO 'test_files/scratch/demo/parts/a.parquet'";
        let b = "COPY (SELECT 2 AS x) TO 'test_files/scratch/demo/parts/b.parquet'";
        let typed = DIR.replace("TABLE many", "TABLE many (id BIGINT, x BIGINT)");
        let alias = typed.replace("TABLE many", "TABLE more");
        let setup = [typed.clone(), alias.clone()];
        let history = generation_history(&[a, b, &typed, &alias]);
        let inputs = explain_scratch_inputs_56(&history, &setup).await.unwrap();
        assert_eq!(inputs[0].0, typed);
        assert_eq!(inputs[0].1.len(), 2);
        assert_eq!(inputs[0].1, inputs[1].1);
        reject(&[a, b, DIR, &alias], &alias).await;
        for statements in [
            [a, &typed, b, &alias],
            [a, a, &typed, &alias],
            [a, &typed, &alias, b],
        ] {
            let history = generation_history(&statements);
            assert!(explain_scratch_inputs_56(&history, &setup).await.is_err());
            reject(&statements, &alias).await;
        }
        let nested = DDL.replace(FILE, "test_files/scratch/demo/parts/a.parquet");
        let history = generation_history(&[a, &typed, &nested]);
        assert!(
            explain_scratch_inputs_56(&history, &[typed, nested])
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn integer_parts_use_real_copy_schema_rows_and_writer_settings() {
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let scan = "SET datafusion.optimizer.repartition_file_min_size = 1";
        let stats = "SET datafusion.explain.show_statistics = true";
        let disable = "SET datafusion.execution.parquet.statistics_enabled = 'none'";
        let reset = "RESET datafusion.execution.parquet.statistics_enabled";
        let create = "CREATE TABLE numbers (n INT) AS VALUES (3), (3), (-2)";
        for (source, ty, name) in [
            ("numbers", DataType::Int32, "n"),
            ("(VALUES (3), (3), (-2))", DataType::Int64, "column1"),
            (
                "(SELECT * FROM (VALUES (3), (3), (-2)) t(n))",
                DataType::Int64,
                "n",
            ),
            (
                "(SELECT CAST(n AS TINYINT) AS n FROM (VALUES (3), (3), (-2)) AS t(n))",
                DataType::Int8,
                "n",
            ),
        ] {
            let copy = format!("COPY {source} TO '{FILE}' STORED AS PARQUET");
            let history = generation_history(&[scan, stats, create, disable, &copy, reset, DDL]);
            assert_eq!(
                explain_scratch_copy_rows_56(&history[..5]).await.unwrap(),
                3
            );
            let inputs = explain_scratch_inputs_56(&history, &[DDL.into()])
                .await
                .unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(
                inputs[0].1[FILE].clone(),
            ))
            .unwrap();
            assert!(
                reader
                    .metadata()
                    .row_group(0)
                    .column(0)
                    .statistics()
                    .is_none()
            );
            assert_eq!(reader.schema().field(0).name(), name);
            assert_eq!(reader.schema().field(0).data_type(), &ty);
            let batch = reader.build().unwrap().next().unwrap().unwrap();
            let values = arrow::compute::cast(batch.column(0), &DataType::Int64).unwrap();
            assert_eq!(
                values
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .unwrap()
                    .values()
                    .as_ref(),
                &[3, 3, -2]
            );
        }
        reject(&[disable, COPY, reset, DDL], DDL).await;
    }

    #[tokio::test]
    async fn table_copy_uses_statistics_at_write_for_both_scan_spellings() {
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let disable = "SET datafusion.execution.parquet.statistics_enabled = 'none'";
        let reset = "RESET datafusion.execution.parquet.statistics_enabled";
        let create = "CREATE TABLE numbers (n INT) AS VALUES (2), (1)";
        for source in [
            "numbers",
            "(SELECT * FROM numbers)",
            "(SELECT * FROM numbers ORDER BY n)",
        ] {
            let copy = format!("COPY {source} TO '{FILE}' STORED AS PARQUET");
            for (before, after, has_stats) in [(disable, reset, false), (reset, disable, true)] {
                let history = generation_history(&[disable, create, before, &copy, after, DDL]);
                let inputs = explain_scratch_inputs_56(&history, &[DDL.into()])
                    .await
                    .unwrap();
                let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(
                    inputs[0].1[FILE].clone(),
                ))
                .unwrap();
                let group = reader.metadata().row_group(0);
                assert_eq!(group.num_rows(), 2);
                assert_eq!(
                    group.column(0).statistics().is_some(),
                    has_stats,
                    "{source}"
                );
            }
        }
        let filtered = format!("COPY (SELECT * FROM numbers WHERE n = 1) TO '{FILE}'");
        reject(&[disable, create, &filtered, reset, DDL], DDL).await;
    }

    #[tokio::test]
    async fn integer_parts_reject_oversized_input_before_normalization() {
        // Whitespace disappears in Display; a rendered-length check alone
        // would accept this otherwise valid integer part.
        let padding = " ".repeat(explain_integer_parts_56::MAX_SQL_BYTES);
        for source in [
            format!("VALUES ({padding}1)"),
            format!("SELECT * FROM (VALUES ({padding}1)) v(n)"),
        ] {
            let copy = format!("COPY ({source}) TO '{FILE}'");
            let history = generation_history(&[&copy, DDL]);
            assert!(matches!(
                explain_scratch_inputs_56(&history, &[DDL.into()]).await,
                Err(reason) if reason.contains("scratch VALUES COPY byte limit")
            ));
        }
    }

    #[tokio::test]
    async fn integer_parts_reject_nonliteral_or_unbounded_queries_before_planning() {
        for source in [
            "VALUES (random())",
            "VALUES ((SELECT 1))",
            "VALUES (NULL)",
            "SELECT * FROM (VALUES (1, NULL), (2, NULL)) t(a,b)",
            "VALUES (1), (2, 3)",
            "VALUES (1) LIMIT 1",
            "SELECT * FROM (VALUES (1)) t(a) WHERE false",
            "SELECT * FROM (VALUES (1)) t(a) JOIN other ON true",
            "SELECT * FROM (VALUES (1)) t(a,b)",
            "SELECT * FROM (VALUES (1,2)) t(a,A)",
            "SELECT CAST(random() AS INT) AS a FROM (VALUES (1)) t(a)",
            "SELECT * FROM (SELECT * FROM 'https://example.invalid/a') t(a)",
            &format!("VALUES {}", ["(1)"; 65].join(",")),
            &format!("VALUES ({}1)", "1+".repeat(64)),
            &format!("SELECT * FROM (VALUES ({}1)) t(a)", "1+".repeat(64)),
            &format!(
                "SELECT CAST({}a AS INT) AS a FROM (VALUES (1)) t(a)",
                "1+".repeat(64)
            ),
        ] {
            let copy = format!("COPY ({source}) TO '{FILE}'");
            reject(&[&copy, DDL], DDL).await;
        }
    }

    #[tokio::test]
    async fn checks_effective_producer_settings_at_copy_not_at_declaration() {
        let batch = "SET datafusion.execution.batch_size = 7";
        let reset = "RESET datafusion.execution.batch_size";
        reject(&[batch, COPY, reset, DDL], DDL).await;
        let history = generation_history(&[batch, reset, COPY, batch, DDL, reset]);
        let inputs = explain_scratch_inputs_56(&history, &[DDL.into()])
            .await
            .unwrap();
        assert_eq!(inputs[0].2.batch_size(), 7);
        for setting in [
            "SET datafusion.execution.target_partitions = 1025",
            "SET datafusion.execution.parquet.max_row_group_size = 9",
            "SET datafusion.sql_parser.enable_ident_normalization = false",
            "SET datafusion.sql_parser.dialect = 'spark'",
            "SET datafusion.unknown = true",
            "SET datafusion.execution.target_partitions = 1; SELECT 2",
            "RESET datafusion.execution.batch_size; SELECT 2",
        ] {
            reject(&[setting, COPY, DDL], DDL).await;
        }
        for setting in ["SET datafusion.execution.target_partitions = 1", reset] {
            let mut history = generation_history(&[setting, COPY, DDL]);
            history[0].usable = false;
            assert!(
                explain_scratch_inputs_56(&history, &[DDL.into()])
                    .await
                    .is_err()
            );
            history[0].usable = true;
            history[0].expected = StatementExpect::Count(0);
            assert!(
                explain_scratch_inputs_56(&history, &[DDL.into()])
                    .await
                    .is_err()
            );
        }
    }
}
