// Test-only: build native listing and stream scans, never execute setup strings
// or hand the fixture cache (even a verified path) to a filesystem provider.
async fn explain_fixture_providers_56(
    setup: &[String],
) -> Result<Vec<(String, Arc<dyn datafusion::catalog::TableProvider>)>, String> {
    let bindings = datafusion_fixture_policy::FileBindings::from_environment()
        .ok_or("EXPLAIN fixtures require VELORIX_SLT_FIXTURE_ROOT")?;
    let bindings = pinned_explain_56::with_explain_csv_pins(bindings);
    pinned_explain_56::providers(setup, &bindings).await
}

// Keep scratch inputs out of FileBindings, including on validation failure.
async fn explain_scratch_providers_56(
    history: &[EarlierStatement],
    setup: &[String],
) -> Result<ExplainProviders56, String> {
    use datafusion::sql::parser::{DFParser, Statement as Df};
    if let Some(sql) = setup.first() {
        let mut parsed = DFParser::parse_sql(sql).map_err(|e| e.to_string())?;
        if matches!(parsed.pop_front(), Some(Df::CreateExternalTable(create))
            if create.file_type.eq_ignore_ascii_case("CSV"))
        {
            return pinned_explain_56::csv_providers(history, setup).await;
        }
    }
    let inputs = explain_scratch_inputs_56(history, setup).await?;
    pinned_explain_56::generated(inputs).await
}

fn explain_csv_copy_rows_56(sql: &str) -> Result<usize, String> {
    pinned_explain_56::csv_copy_rows(sql)
}

mod pinned_explain_56 {
    use super::{
        ExplainProviders56, datafusion_fixture_policy::FileBindings, simple_relation_name,
    };
    use datafusion::{
        catalog::{
            ScanArgs, ScanResult, Session, TableProvider,
            stream::{StreamConfig, StreamProvider, StreamTable},
        },
        common::{Constraints, Result as DfResult, Statistics},
        execution::object_store::ObjectStoreUrl,
        logical_expr::{DdlStatement, Expr, LogicalPlan, TableProviderFilterPushDown, TableType},
        physical_plan::{DisplayFormatType, ExecutionPlan},
        prelude::SessionContext,
        sql::{
            parser::{DFParser, Statement},
            sqlparser::ast::{
                ColumnOption, Expr as SqlExpr, OrderBySort, PrimaryKeyConstraint, TableConstraint,
            },
        },
    };
    use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};
    use std::{collections::BTreeSet, sync::Arc};

    // ListingTable resolves its store in the *scanning* session. Carry the
    // snapshot across the catalog boundary, without replacing file:// or
    // sharing the setup session's runtime, optimizer or execution settings.
    #[derive(Debug)]
    struct PinnedScan {
        table: Arc<dyn TableProvider>,
        url: ObjectStoreUrl,
        store: Arc<dyn ObjectStore>,
    }

    #[async_trait::async_trait]
    impl TableProvider for PinnedScan {
        fn schema(&self) -> arrow::datatypes::SchemaRef {
            self.table.schema()
        }

        fn table_type(&self) -> TableType {
            self.table.table_type()
        }

        fn constraints(&self) -> Option<&Constraints> {
            self.table.constraints()
        }

        fn get_table_definition(&self) -> Option<&str> {
            self.table.get_table_definition()
        }

        fn get_column_default(&self, column: &str) -> Option<&Expr> {
            self.table.get_column_default(column)
        }

        fn supports_skip_pushdown(&self) -> bool {
            self.table.supports_skip_pushdown()
        }

        fn statistics(&self) -> Option<Statistics> {
            self.table.statistics()
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> DfResult<Vec<TableProviderFilterPushDown>> {
            self.table.supports_filters_pushdown(filters)
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&[usize]>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> DfResult<Arc<dyn ExecutionPlan>> {
            let args = ScanArgs::default()
                .with_projection(projection)
                .with_filters(Some(filters))
                .with_limit(limit);
            Ok(self.scan_with_args(state, args).await?.into_inner())
        }

        async fn scan_with_args<'a>(
            &self,
            state: &dyn Session,
            args: ScanArgs<'a>,
        ) -> DfResult<ScanResult> {
            state
                .runtime_env()
                .register_object_store(self.url.as_ref(), self.store.clone());
            // Forward the original projection, filters, limits and statistics
            // requests. The file source derives projected orderings itself.
            self.table.scan_with_args(state, args).await
        }
    }

    // DF's default stream factory opens a local path, not an object-store
    // URL. Replace only its byte source, not the StreamTable or its scan.
    #[derive(Debug)]
    struct PinnedCsv {
        schema: arrow::datatypes::SchemaRef,
        bytes: bytes::Bytes,
        header: bool,
        batch_size: usize,
    }

    impl StreamProvider for PinnedCsv {
        fn schema(&self) -> &arrow::datatypes::SchemaRef {
            &self.schema
        }

        fn reader(&self) -> DfResult<Box<dyn arrow::array::RecordBatchReader>> {
            let reader = arrow::csv::ReaderBuilder::new(self.schema.clone())
                .with_header(self.header)
                .with_batch_size(self.batch_size)
                .build(std::io::Cursor::new(self.bytes.clone()))?;
            Ok(Box::new(reader))
        }

        fn writer(&self) -> DfResult<Box<dyn arrow::array::RecordBatchWriter>> {
            Err(datafusion::error::DataFusionError::NotImplemented(
                "read-only EXPLAIN fixture".into(),
            ))
        }

        fn stream_write_display(
            &self,
            _: DisplayFormatType,
            f: &mut std::fmt::Formatter<'_>,
        ) -> std::fmt::Result {
            f.write_str("read-only EXPLAIN fixture")
        }
    }

    // This is a virtual object key, not a pathname to open. Keep SLT display
    // normalization in the renderer. FileBindings is the sole read authority.
    fn object_key(bindings: &FileBindings, location: &str) -> Result<String, String> {
        let mut path = bindings.workspace.clone();
        let mut rest = location;
        while let Some(tail) = rest.strip_prefix("../") {
            if !path.pop() {
                return Err("fixture escapes workspace root".into());
            }
            rest = tail;
        }
        for part in rest.strip_suffix('/').unwrap_or(rest).split('/') {
            if matches!(part, "" | "." | ".." | "scratch")
                || !part
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-=".contains(&c))
            {
                return Err("unsupported fixture location".into());
            }
            path.push(part);
        }
        // The in-memory filesystem is rooted at the SLT workspace token.
        Ok(format!("WORKSPACE_ROOT/{}", path.display()))
    }

    // DF lowers keys to column indices. Reject index decorations, expressions
    // and enforcement modifiers rather than silently discarding them.
    fn plain_primary_key(key: &PrimaryKeyConstraint) -> bool {
        let mut names = BTreeSet::new();
        key.name.is_none()
            && key.index_name.is_none()
            && key.index_type.is_none()
            && key.index_options.is_empty()
            && key.include.is_empty()
            && key.characteristics.is_none()
            && key.columns.iter().all(|item| {
                let SqlExpr::Identifier(id) = &item.column.expr else {
                    return false;
                };
                let name = if id.quote_style.is_some() {
                    id.value.clone()
                } else {
                    id.value.to_ascii_lowercase()
                };
                names.insert(name)
                    && item.operator_class.is_none()
                    && item.column.options.sort.is_none()
                    && item.column.options.nulls_first.is_none()
                    && item.column.with_fill.is_none()
            })
    }

    fn declaration(sql: &str) -> Result<(String, Statement), String> {
        let mut statements = DFParser::parse_sql(sql).map_err(|e| e.to_string())?;
        let Some(Statement::CreateExternalTable(create)) = statements.pop_front() else {
            return Err("expected CREATE EXTERNAL TABLE".into());
        };
        let name = simple_relation_name(&create.name).ok_or("unsupported fixture table name")?;
        let format = create.file_type.to_ascii_uppercase();
        if !statements.is_empty()
            || create.locations.is_empty()
            || !matches!(format.as_str(), "CSV" | "ARROW" | "PARQUET" | "JSON")
            || create.or_replace
            || create.temporary
            || create.order_exprs.iter().flatten().any(|order| {
                order.with_fill.is_some()
                    || matches!(order.options.sort, Some(OrderBySort::Using(_)))
                    || !matches!(order.expr, SqlExpr::Identifier(_))
            })
        {
            return Err("unsupported external fixture declaration".into());
        }
        if create.unbounded
            && (format != "CSV"
                || create.locations.len() != 1
                || create.columns.is_empty()
                || !create.table_partition_cols.is_empty())
        {
            return Err("stream fixture requires one CSV file and an explicit schema".into());
        }
        let mut has_key = false;
        for constraint in &create.constraints {
            let TableConstraint::PrimaryKey(key) = constraint else {
                return Err("unsupported fixture table constraint".into());
            };
            if has_key || key.columns.is_empty() || !plain_primary_key(key) {
                return Err("unsupported fixture primary key".into());
            }
            has_key = true;
        }
        for opt in create.columns.iter().flat_map(|column| &column.options) {
            match &opt.option {
                ColumnOption::Null | ColumnOption::NotNull => {}
                ColumnOption::PrimaryKey(key) if !has_key && opt.name.is_none() => {
                    if !key.columns.is_empty() || !plain_primary_key(key) {
                        return Err("unsupported fixture primary key".into());
                    }
                    has_key = true;
                }
                _ => return Err("unsupported fixture column option".into()),
            }
        }
        // Only reader options implemented by the selected DF source. Never
        // let OPTIONS change the store or switch a listing to a file stream.
        let mut seen = BTreeSet::new();
        for (key, _) in &create.options {
            let key = key.to_ascii_lowercase();
            if format != "CSV"
                || (create.unbounded && key != "format.has_header")
                || !matches!(
                    key.as_str(),
                    "format.has_header"
                        | "format.delimiter"
                        | "format.quote"
                        | "format.escape"
                        | "format.comment"
                        | "format.double_quote"
                        | "format.newlines_in_values"
                        | "format.null_regex"
                        | "format.terminator"
                )
                || !seen.insert(key.clone())
            {
                return Err(format!("unsupported or duplicate fixture option: {key}"));
            }
        }
        Ok((name, Statement::CreateExternalTable(create)))
    }

    pub(super) async fn providers(
        setup: &[String],
        bindings: &FileBindings,
    ) -> Result<ExplainProviders56, String> {
        if setup.is_empty() {
            return Err("missing external fixture declaration".into());
        }
        let mut declarations = setup
            .iter()
            .map(|sql| declaration(sql))
            .collect::<Result<Vec<_>, _>>()?;
        let (ctx, url, store) = snapshot(SessionContext::new())?;
        let mut names = BTreeSet::new();
        let mut loaded = BTreeSet::new();
        for (name, statement) in &mut declarations {
            let Statement::CreateExternalTable(create) = statement else {
                return Err("expected external fixture".into());
            };
            // IF NOT EXISTS has no effect in a fresh catalog with unique
            // names. Never skip a second declaration or its validation.
            if !names.insert(name.clone()) {
                return Err(format!("duplicate fixture table: {name}"));
            }
            // files() expands only complete manifest directories. A pinned
            // directory stays a directory for partition discovery/pruning.
            let files = bindings.files(&create.locations)?;
            for location in &mut create.locations {
                let key = object_key(bindings, location)?;
                let directory = !files.contains(location);
                if create.unbounded && directory {
                    return Err("stream fixture cannot read a directory".into());
                }
                if !directory && location.ends_with('/') {
                    return Err("file fixture used as a directory".into());
                }
                let suffix = if directory { "/" } else { "" };
                *location = format!("{}{key}{suffix}", url.as_str());
            }
            for file in files {
                let key = object_key(bindings, &file)?;
                if loaded.insert(key.clone()) {
                    let bytes = bindings.read(&file)?;
                    store
                        .put(&Path::parse(key).map_err(|e| e.to_string())?, bytes.into())
                        .await
                        .map_err(|e| e.to_string())?;
                }
            }
        }
        scans(ctx, url, store, declarations).await
    }

    fn snapshot(
        ctx: SessionContext,
    ) -> Result<(SessionContext, ObjectStoreUrl, Arc<dyn ObjectStore>), String> {
        let url = ObjectStoreUrl::parse(format!("velorix-slt://{}", ctx.session_id()))
            .map_err(|e| e.to_string())?;
        Ok((ctx, url, Arc::new(InMemory::new())))
    }

    include!("slt_explain_csv.inc.rs");

    // WITH ORDER is a promise about each file, not a request to sort it.
    // Check the original COPY bytes before handing that promise to the optimizer.
    fn verify_scratch_metadata(
        create: &datafusion::sql::parser::CreateExternalTable,
        bytes: bytes::Bytes,
    ) -> Result<(), String> {
        use arrow::compute::{SortColumn, SortOptions, lexsort_to_indices, take};
        use arrow::datatypes::DataType;
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let partitions = &create.table_partition_cols;
        if partitions.is_empty() && create.order_exprs.is_empty() {
            return Ok(());
        }
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(|e| e.to_string())?;
        if reader.schema().fields().iter().any(|field| {
            partitions
                .iter()
                .any(|key| field.name().eq_ignore_ascii_case(key))
        }) {
            return Err("scratch partition column also present in Parquet data".into());
        }
        if create.order_exprs.is_empty() {
            return Ok(());
        }
        // Limit work per alias: at most 16 literal columns plus 8 Hive keys.
        if create.order_exprs.len() > 8
            || create
                .order_exprs
                .iter()
                .any(|group| !(1..=24).contains(&group.len()))
        {
            return Err("unsupported scratch ordering dimensions".into());
        }
        // The literal writer produces at most 64 rows in a single batch.
        let mut batches = reader.build().map_err(|e| e.to_string())?;
        let batch = batches
            .next()
            .ok_or("empty ordered scratch file")?
            .map_err(|e| e.to_string())?;
        if batches.next().is_some() || batch.num_rows() > 64 {
            return Err("unexpected ordered scratch batch layout".into());
        }
        for group in &create.order_exprs {
            let mut keys = Vec::new();
            for order in group {
                let SqlExpr::Identifier(id) = &order.expr else {
                    return Err("expected scratch order column".into());
                };
                let name = &id.value;
                if id.quote_style.is_some() || name.bytes().any(|b| b.is_ascii_uppercase()) {
                    return Err("expected plain lowercase scratch order column".into());
                }
                // A validated Hive key is constant within this file.
                if partitions.contains(name) {
                    continue;
                }
                let values = batch
                    .column_by_name(name)
                    .ok_or("missing scratch order column")?;
                if !create.columns.is_empty() {
                    let declared = create
                        .columns
                        .iter()
                        .find(|column| column.name.value == *name)
                        .and_then(|c| super::literal_table_declared_type(&c.data_type.to_string()))
                        .ok_or("undeclared scratch order column")?
                        .arrow_type();
                    if values.data_type() != &declared
                        && !matches!(
                            (values.data_type(), declared),
                            (DataType::Utf8, DataType::Utf8View)
                        )
                    {
                        return Err("unsupported scratch order column coercion".into());
                    }
                }
                if values.null_count() > 0 && order.options.nulls_first.is_none() {
                    return Err("nullable scratch order requires explicit NULL placement".into());
                }
                keys.push(SortColumn {
                    values: values.clone(),
                    options: Some(SortOptions {
                        descending: matches!(order.options.sort, Some(OrderBySort::Desc)),
                        nulls_first: order.options.nulls_first.unwrap_or(false),
                    }),
                });
            }
            if keys.is_empty() {
                continue;
            }
            let indices = lexsort_to_indices(&keys, None).map_err(|e| e.to_string())?;
            // Compare keys, not indices: equal keys may be permuted by the sort.
            for key in keys {
                let sorted =
                    take(key.values.as_ref(), &indices, None).map_err(|e| e.to_string())?;
                if sorted.to_data() != key.values.to_data() {
                    return Err("scratch file violates declared WITH ORDER".into());
                }
            }
        }
        Ok(())
    }

    type ScratchFiles = std::collections::BTreeMap<String, Vec<u8>>;
    type ScratchInput = (String, ScratchFiles, datafusion::prelude::SessionConfig);

    // Only the caller's validated COPY snapshot, never FileBindings or a local path.
    pub(super) async fn generated(inputs: Vec<ScratchInput>) -> Result<ExplainProviders56, String> {
        use super::{SltColumnType, literal_table_declared_type};

        const ROOT: &str = "WORKSPACE_ROOT/datafusion/sqllogictest/";
        if inputs.is_empty() {
            return Err("missing scratch declaration".into());
        }
        let mut declarations = Vec::with_capacity(inputs.len());
        let mut names = BTreeSet::new();
        let mut roots = std::collections::BTreeMap::<String, &ScratchFiles>::new();
        for (sql, files, _) in &inputs {
            let (name, statement) = declaration(sql)?;
            let Statement::CreateExternalTable(mut create) = statement else {
                return Err("expected external fixture".into());
            };
            super::normalize_scratch_roots_56(&mut create);
            let [location] = create.locations.as_slice() else {
                return Err("expected one scratch location".into());
            };
            if !create.file_type.eq_ignore_ascii_case("PARQUET")
                || create.if_not_exists
                || create.unbounded
                || create.columns.iter().any(|column| {
                    !column.options.is_empty()
                        || matches!(
                            literal_table_declared_type(&column.data_type.to_string()),
                            None | Some(SltColumnType::List(_))
                        )
                })
                || !create.options.is_empty()
                || !create.constraints.is_empty()
                || files.is_empty()
            {
                return Err("expected plain scratch Parquet declaration".into());
            }
            if !names.insert(name.clone()) {
                return Err(format!("duplicate scratch table: {name}"));
            }
            // Aliases may differ in schema and config, but must describe exactly
            // the same snapshot. Compare borrowed maps before moving any bytes.
            if let Some(previous) = roots.get(location) {
                if *previous != files {
                    return Err(format!("conflicting scratch snapshot: {location}"));
                }
            } else {
                let path = std::path::Path::new(location);
                if roots.keys().any(|other| {
                    path.starts_with(other) || std::path::Path::new(other).starts_with(path)
                }) {
                    return Err(format!("overlapping scratch location: {location}"));
                }
                roots.insert(location.clone(), files);
            }
            for (file, bytes) in files {
                if !super::scratch_member_56(&create, file)
                    || bytes.len() < 12
                    || !bytes.starts_with(b"PAR1")
                    || !bytes.ends_with(b"PAR1")
                {
                    return Err(format!("invalid scratch Parquet object: {file}"));
                }
            }
            declarations.push((name, create));
        }

        let mut result = ExplainProviders56::with_capacity(inputs.len());
        for ((name, mut create), (_, files, config)) in declarations.into_iter().zip(inputs) {
            let (ctx, url, store) = snapshot(SessionContext::new_with_config(config))?;
            for (file, bytes) in files {
                let bytes = bytes::Bytes::from(bytes);
                verify_scratch_metadata(&create, bytes.clone())
                    .map_err(|e| format!("scratch parquet: {file}: {e}"))?;
                let key = Path::parse(format!("{ROOT}{file}")).map_err(|e| e.to_string())?;
                store
                    .put(&key, bytes.into())
                    .await
                    .map_err(|e| e.to_string())?;
            }
            let location = &mut create.locations[0];
            *location = format!("{}{ROOT}{location}", url.as_str());
            let statement = Statement::CreateExternalTable(create);
            result.extend(scans(ctx, url, store, vec![(name, statement)]).await?);
        }
        Ok(result)
    }

    async fn scans(
        ctx: SessionContext,
        url: ObjectStoreUrl,
        store: Arc<dyn ObjectStore>,
        declarations: Vec<(String, Statement)>,
    ) -> Result<ExplainProviders56, String> {
        ctx.register_object_store(url.as_ref(), store.clone());
        let state = ctx.state();
        let mut result = ExplainProviders56::new();
        for (name, statement) in declarations {
            // Do not stringify the declaration: that loses typed columns,
            // options and the boundaries between independent WITH ORDERs.
            let plan = state
                .statement_to_plan(statement)
                .await
                .map_err(|e| e.to_string())?;
            let LogicalPlan::Ddl(DdlStatement::CreateExternalTable(cmd)) = plan else {
                return Err("expected external table plan".into());
            };
            if cmd.unbounded {
                let [location] = cmd.locations.as_slice() else {
                    return Err("expected one stream fixture".into());
                };
                let key = location
                    .strip_prefix(url.as_str())
                    .ok_or("invalid stream fixture URL")?;
                let bytes = store
                    .get(&Path::parse(key).map_err(|e| e.to_string())?)
                    .await
                    .map_err(|e| e.to_string())?
                    .bytes()
                    .await
                    .map_err(|e| e.to_string())?;
                let header = match cmd.options.get("format.has_header") {
                    None => false,
                    Some(value) => value
                        .to_ascii_lowercase()
                        .parse::<bool>()
                        .map_err(|e| e.to_string())?,
                };
                let source = PinnedCsv {
                    schema: cmd.schema.inner().clone(),
                    bytes,
                    header,
                    batch_size: state.config().batch_size(),
                };
                let config = StreamConfig::new(Arc::new(source))
                    .with_order(cmd.order_exprs.clone())
                    .with_constraints(cmd.constraints.clone());
                result.push((name, Arc::new(StreamTable::new(Arc::new(config)))));
                continue;
            }
            let table = ctx
                .table_factory(&cmd.file_type)
                .ok_or("missing fixture table factory")?
                .create(&state, &cmd)
                .await
                .map_err(|e| e.to_string())?;
            let provider = PinnedScan {
                table,
                url: url.clone(),
                store: store.clone(),
            };
            result.push((name, Arc::new(provider)));
        }
        Ok(result)
    }

    #[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
    mod tests {
        use super::*;
        use crate::runner::datafusion_fixture_policy::sha256_hex;
        use arrow::{array::Int32Array, datatypes::DataType, record_batch::RecordBatch};
        use datafusion::physical_plan::{collect, displayable};
        use std::fs;

        fn fixture(name: &str, bytes: &[u8]) -> (tempfile::TempDir, FileBindings) {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, bytes).unwrap();
            let bindings = FileBindings {
                root: root.path().into(),
                workspace: "datafusion/sqllogictest".into(),
                manifest: format!("{name}\t{}\t{}\n", bytes.len(), sha256_hex(bytes)),
            };
            (root, bindings)
        }

        #[tokio::test]
        async fn projected_csv_keeps_order_groups_and_only_scans_verified_bytes() {
            let name = "datafusion/core/tests/data/window_2.csv";
            let (root, bindings) = fixture(name, b"a|b|c\n1|2|3\n");
            let sql = "CREATE EXTERNAL TABLE T (a INT NOT NULL, b INT, c BIGINT)
                STORED AS CSV WITH ORDER (a ASC) WITH ORDER (b ASC) WITH ORDER (c ASC)
                LOCATION '../core/tests/data/window_2.csv'
                OPTIONS ('format.has_header' 'true', 'format.delimiter' '|')";
            let mut tables = providers(&[sql.into()], &bindings).await.unwrap();
            let (table_name, table) = tables.pop().unwrap();
            assert_eq!(table_name, "t");
            assert!(!table.schema().field(0).is_nullable());
            assert_eq!(table.schema().field(2).data_type(), &DataType::Int64);

            fs::write(root.path().join(name), b"a|b|c\n9|8|7\n").unwrap();
            let error = providers(&[sql.into()], &bindings).await.unwrap_err();
            assert!(error.contains("SHA-256 mismatch"), "{error}");

            let ctx = SessionContext::new();
            let plan = table
                .scan(&ctx.state(), Some(&[0, 2]), &[], None)
                .await
                .unwrap();
            let text = displayable(plan.as_ref()).one_line().to_string();
            for part in [
                "DataSourceExec: file_groups=",
                "WORKSPACE_ROOT/datafusion/core/tests/data/window_2.csv",
                "projection=[a, c]",
                "a@0 ASC",
                "c@1 ASC",
                "has_header=true",
            ] {
                assert!(text.contains(part), "missing {part} in {text}");
            }
            let batches = collect(plan, ctx.task_ctx()).await.unwrap();
            let a = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(a.value(0), 1);
        }

        #[tokio::test]
        async fn conditional_csv_keeps_inline_and_composite_keys_for_grouping() {
            use datafusion::common::Constraint;

            let (_root, bindings) = fixture("testing/items.tbl", b"1|2|3|\n");
            let reader = "STORED AS CSV WITH ORDER (a, b) WITH ORDER (c)
                LOCATION '../../testing/items.tbl'
                OPTIONS ('format.delimiter' '|', 'format.has_header' 'false')";
            let setup = [
                format!(
                    "CREATE EXTERNAL TABLE IF NOT EXISTS items
                     (a INT, b INT, c INT PRIMARY KEY, extra VARCHAR) {reader}"
                ),
                format!(
                    "CREATE EXTERNAL TABLE IF NOT EXISTS pairs
                     (a INT, b INT, c INT, extra VARCHAR, PRIMARY KEY (b, a)) {reader}"
                ),
            ];
            let tables = providers(&setup, &bindings).await.unwrap();
            assert_eq!(tables.len(), 2);
            let ctx = SessionContext::new();
            for ((name, table), indices) in tables.into_iter().zip([vec![2], vec![1, 0]]) {
                assert_eq!(
                    table.constraints().unwrap(),
                    &Constraints::new_unverified(vec![Constraint::PrimaryKey(indices)])
                );
                ctx.register_table(name.as_str(), table).unwrap();
            }
            // Both plans need the declared functional dependency. Collecting
            // also checks that the non-default file suffix and delimiter work.
            for sql in [
                "SELECT c, b, SUM(a) FROM items GROUP BY c",
                "SELECT b, a, c FROM pairs GROUP BY b, a",
            ] {
                let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
                assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
            }
        }

        #[tokio::test]
        async fn unbounded_csv_uses_ordered_native_stream_over_verified_snapshot() {
            use datafusion::common::Constraint;

            let name = "testing/events.csv";
            let (root, bindings) = fixture(name, b"a,b,c\n1,2,3\n");
            let sql = "CREATE UNBOUNDED EXTERNAL TABLE events
                (a INT NOT NULL, b INT, c INT PRIMARY KEY)
                STORED AS CSV WITH ORDER (a ASC, b DESC) WITH ORDER (c ASC)
                LOCATION '../../testing/events.csv' OPTIONS ('format.has_header' 'true')";
            let tables = providers(&[sql.into()], &bindings).await.unwrap();
            let table = &tables[0].1;
            assert_eq!(
                table.constraints().unwrap(),
                &Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![2])])
            );
            assert!(!table.schema().field(0).is_nullable());
            fs::write(root.path().join(name), b"a,b,c\n9,8,7\n").unwrap();
            let err = providers(&[sql.into()], &bindings).await.unwrap_err();
            assert!(err.contains("SHA-256 mismatch"), "{err}");

            let ctx = SessionContext::new();
            let plan = table
                .scan(&ctx.state(), Some(&[2, 0, 1]), &[], Some(1))
                .await
                .unwrap();
            let text = displayable(plan.as_ref()).one_line().to_string();
            for part in [
                "StreamingTableExec",
                "infinite_source=true",
                "a@1 ASC",
                "b@2 DESC",
                "c@0 ASC",
                "fetch=1",
            ] {
                assert!(text.contains(part), "missing {part} in {text}");
            }
            let batches = collect(plan, ctx.task_ctx()).await.unwrap();
            let c = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(c.value(0), 3);
        }

        #[tokio::test]
        async fn stream_without_options_reads_the_first_record() {
            let (_root, bindings) = fixture("testing/ordered.csv", b"42\n");
            let sql = "CREATE UNBOUNDED EXTERNAL TABLE events (n INT)
                STORED AS CSV WITH ORDER (n DESC) LOCATION '../../testing/ordered.csv'";
            let tables = providers(&[sql.into()], &bindings).await.unwrap();
            let ctx = SessionContext::new();
            let plan = tables[0]
                .1
                .scan(&ctx.state(), None, &[], None)
                .await
                .unwrap();
            let batches = collect(plan, ctx.task_ctx()).await.unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        }

        #[tokio::test]
        async fn json_schema_is_inferred_from_verified_bytes() {
            let (_root, bindings) = fixture("testing/items.json", b"{\"id\":1}\n");
            let sql = "CREATE EXTERNAL TABLE items STORED AS JSON
                LOCATION '../../testing/items.json'";
            let tables = providers(&[sql.into()], &bindings).await.unwrap();
            let ctx = SessionContext::new();
            let table = &tables[0].1;
            assert_eq!(table.schema().field(0).name(), "id");
            let plan = table.scan(&ctx.state(), None, &[], None).await.unwrap();
            let batches = collect(plan, ctx.task_ctx()).await.unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        }

        fn parquet_bytes() -> Vec<u8> {
            use datafusion::parquet::arrow::ArrowWriter;

            let batch = RecordBatch::try_from_iter([(
                "id",
                Arc::new(Int32Array::from(vec![1, 2])) as arrow::array::ArrayRef,
            )])
            .unwrap();
            let mut bytes = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            bytes
        }

        #[tokio::test]
        async fn scratch_aliases_require_identical_snapshots_and_plain_schemas() {
            const DIR: &str = "test_files/scratch/alias/";
            const FILE: &str = "test_files/scratch/alias/one.parquet";
            let bytes = parquet_bytes();
            let input = |table: &str, location: &str, collect_stats: bool| {
                (
                    format!(
                        "CREATE EXTERNAL TABLE {table} STORED AS PARQUET LOCATION '{location}'"
                    ),
                    ScratchFiles::from([(FILE.to_owned(), bytes.clone())]),
                    datafusion::prelude::SessionConfig::new()
                        .with_collect_statistics(collect_stats),
                )
            };
            let inferred = || input("t", FILE, false);
            let explicit = || input("u(a varchar, b int, c float)", FILE, true);
            let tables = generated(vec![inferred(), explicit()]).await.unwrap();
            assert_eq!(tables[0].1.schema().field(0).name(), "id");
            assert_eq!(tables[1].1.schema().fields().len(), 3);
            assert_eq!(tables[1].1.schema().field(0).name(), "a");

            let bare = DIR.trim_end_matches('/');
            let mut incomplete = input("v", bare, true);
            incomplete
                .1
                .insert(format!("{DIR}two.parquet"), bytes.clone());
            let err = generated(vec![input("u", DIR, false), incomplete])
                .await
                .unwrap_err();
            assert!(err.contains("conflicting scratch snapshot"), "{err}");

            let mut changed = explicit();
            changed.1.get_mut(FILE).unwrap()[4] ^= 1;
            for other in [
                changed,
                input("T", FILE, true),
                input("u", DIR, true),
                input("u(a int PRIMARY KEY)", FILE, true),
                input("u(a int NOT NULL)", FILE, true),
                input("u(a int DEFAULT 1)", FILE, true),
                input("u(a int[])", FILE, true),
            ] {
                assert!(generated(vec![inferred(), other]).await.is_err());
            }
        }

        #[tokio::test]
        async fn scratch_order_is_verified_per_file_not_synthesized() {
            const FILE: &str = "test_files/scratch/ordered/part.parquet";
            let bytes = super::super::explain_parquet_literal_56(
                "SELECT column1 AS id, column2 AS n FROM (VALUES (1, 5), (1, NULL), (2, 7))",
            )
            .await
            .unwrap();
            let input = |order: &str| {
                (
                    format!(
                        "CREATE EXTERNAL TABLE t (id BIGINT, n BIGINT) STORED AS PARQUET \
                         WITH ORDER ({order}) LOCATION '{FILE}'"
                    ),
                    ScratchFiles::from([(FILE.to_owned(), bytes.clone())]),
                    datafusion::prelude::SessionConfig::new(),
                )
            };
            let tables = generated(vec![input("id ASC, n DESC NULLS LAST")])
                .await
                .unwrap();
            let ctx = SessionContext::new();
            let plan = tables[0]
                .1
                .scan(&ctx.state(), None, &[], None)
                .await
                .unwrap();
            let text = displayable(plan.as_ref()).one_line().to_string();
            assert!(text.contains("id@0 ASC"), "{text}");
            assert!(text.contains("n@1 DESC NULLS LAST"), "{text}");
            for invalid in [
                "id DESC",
                "id, n DESC NULLS FIRST",
                "id, n DESC",
                "id) WITH ORDER (n ASC NULLS LAST",
                "unknown",
                "id + 1",
            ] {
                assert!(generated(vec![input(invalid)]).await.is_err(), "{invalid}");
            }
        }

        #[tokio::test]
        async fn scratch_provider_rechecks_partition_layout_and_shadowing() {
            let input = |key: &str, path: &str| {
                (
                    format!(
                        "CREATE EXTERNAL TABLE t (v INT) STORED AS PARQUET \
                         PARTITIONED BY ({key} INT) LOCATION 'test_files/scratch/parts/'"
                    ),
                    ScratchFiles::from([(
                        format!("test_files/scratch/parts/{path}/part.parquet"),
                        parquet_bytes(),
                    )]),
                    datafusion::prelude::SessionConfig::new(),
                )
            };
            for path in ["other=1", "k=x", "k=1/k=2", "k=1/.."] {
                assert!(generated(vec![input("k", path)]).await.is_err(), "{path}");
            }
            let err = generated(vec![input("id", "id=1")]).await.unwrap_err();
            assert!(err.contains("also present in Parquet data"), "{err}");
        }

        #[tokio::test]
        async fn native_parquet_scan_uses_footer_statistics() {
            use datafusion::common::stats::Precision;

            let bytes = parquet_bytes();
            let (_root, bindings) = fixture("testing/t.parquet", &bytes);
            let sql =
                "CREATE EXTERNAL TABLE p STORED AS PARQUET LOCATION '../../testing/t.parquet'";
            let tables = providers(&[sql.into()], &bindings).await.unwrap();
            let ctx = SessionContext::new_with_config(
                datafusion::prelude::SessionConfig::new().with_collect_statistics(true),
            );
            let plan = tables[0]
                .1
                .scan(&ctx.state(), None, &[], None)
                .await
                .unwrap();
            use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
            let stats = StatisticsContext::new()
                .compute(plan.as_ref(), &StatisticsArgs::new())
                .unwrap();
            assert_eq!(stats.num_rows, Precision::Exact(2));
        }

        #[tokio::test]
        async fn directory_scan_is_limited_to_complete_manifest_members() {
            let (root, mut bindings) = fixture("testing/parts/a.csv", b"1\n");
            let sql = "CREATE EXTERNAL TABLE t (a INT) STORED AS CSV
                LOCATION '../../testing/parts' OPTIONS ('format.has_header' 'false')";
            fs::write(root.path().join("testing/parts/unlisted.csv"), b"2\n").unwrap();
            assert!(providers(&[sql.into()], &bindings).await.is_err());
            bindings
                .manifest
                .push_str("# directory\ttesting/parts\t1\n");
            let stream = sql.replace("CREATE EXTERNAL", "CREATE UNBOUNDED EXTERNAL");
            assert!(providers(&[stream], &bindings).await.is_err());
            let tables = providers(&[sql.into()], &bindings).await.unwrap();
            let ctx = SessionContext::new();
            let plan = tables[0]
                .1
                .scan(&ctx.state(), None, &[], None)
                .await
                .unwrap();
            let batches = collect(plan, ctx.task_ctx()).await.unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        }

        #[tokio::test]
        async fn rejects_mixed_setup_unsafe_options_and_unverified_locations() {
            let (_root, bindings) = fixture("testing/a.csv", b"1\n");
            let sql =
                "CREATE EXTERNAL TABLE t (a INT) STORED AS CSV LOCATION '../../testing/a.csv'";
            let stream = sql.replace("CREATE EXTERNAL", "CREATE UNBOUNDED EXTERNAL");
            let guarded = sql.replace("TABLE t", "TABLE IF NOT EXISTS t");
            for setup in [
                vec![guarded.clone(), guarded.clone()],
                vec![sql.replace("a INT", "a INT, PRIMARY KEY (missing)")],
                vec![sql.replace("a INT", "a INT PRIMARY KEY, b INT PRIMARY KEY")],
                vec![sql.replace("a INT", "a INT, CHECK (a > 0)")],
                vec![sql.replace("a INT", "a INT, PRIMARY KEY (a DESC)")],
                vec![sql.replace("a INT", "a INT, PRIMARY KEY (a, A)")],
                vec![sql.replace("a INT", "a INT, PRIMARY KEY (a) INCLUDE (a)")],
                vec![sql.replace("a INT", "a INT, FOREIGN KEY (a) REFERENCES s(a)")],
                vec![format!("{stream} OPTIONS ('format.has_header' 'yes')")],
                vec![format!("{stream} OPTIONS ('format.delimiter' '|')")],
                vec![format!("{stream} OPTIONS ('aws.region' 'somewhere')")],
                vec![stream.replace(" (a INT)", "")],
                vec![stream.replace("AS CSV", "AS PARQUET")],
                vec![format!("{stream} PARTITIONED BY (a)")],
                vec![],
                vec![sql.into(), "SELECT 1".into()],
                vec![format!("{sql}; DROP TABLE t")],
                vec![sql.into(), sql.into()],
                vec![format!("{sql} OPTIONS ('unbounded' 'true')")],
                vec![format!("{sql} WITH ORDER (a + 1)")],
                vec![sql.replace("a INT", "a INT DEFAULT 1")],
            ] {
                assert!(providers(&setup, &bindings).await.is_err(), "{setup:?}");
            }
            for location in [
                "../../testing/unlisted.csv",
                "test_files/scratch/a.csv",
                "../../testing/scratch/../a.csv",
                "/testing/a.csv",
                "../../../testing/a.csv",
                "file:///testing/a.csv",
                "https://example.invalid/a.csv",
                "s3://bucket/a.csv",
                "../../testing/*.csv",
            ] {
                for declaration in [sql, stream.as_str(), guarded.as_str()] {
                    let setup = [declaration.replace("../../testing/a.csv", location)];
                    assert!(providers(&setup, &bindings).await.is_err(), "{location}");
                }
            }
        }
    }
}
