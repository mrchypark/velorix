// Extra inputs from the 56.0.0 source archive, not generated TPC-H .tbl data.
// Keep the normal FileBindings checks (including duplicate matches) and the
// in-memory listing provider. Never treat a missing pin as a scratch COPY.
const EXPLAIN_CSV_PINS_56: &str = include_str!("datafusion-56.0.0-explain-csv.tsv");

pub(super) fn with_explain_csv_pins(mut bindings: FileBindings) -> FileBindings {
    if !bindings.manifest.is_empty() && !bindings.manifest.ends_with('\n') {
        bindings.manifest.push('\n');
    }
    bindings.manifest.push_str(EXPLAIN_CSV_PINS_56);
    bindings
}

// Only a checked VALUES source is executable. Neither COPY nor the original
// LOCATION is ever passed to an execution context or a filesystem.
struct CsvCopy {
    path: String,
    header: bool,
    values: Statement,
    rows: usize,
    width: usize,
}

fn csv_path(path: &str) -> bool {
    path.strip_prefix("test_files/scratch/")
        .and_then(|p| p.strip_suffix(".csv"))
        .is_some_and(|stem| stem.split('/').all(super::scratch_component_56))
}

// A subsequent export from this table can be part of the same plan-only
// prefix. Session replay checks its count separately. Its destination must be
// disjoint; it can never contribute bytes to a CSV scan.
fn other_scratch_file(path: &str, format: Option<&str>) -> bool {
    path.strip_prefix("test_files/scratch/")
        .and_then(|p| p.rsplit_once('.'))
        .is_some_and(|(stem, ext)| {
            matches!(ext, "json" | "parquet" | "arrow")
                && format.is_none_or(|f| f.eq_ignore_ascii_case(ext))
                && stem.split('/').all(super::scratch_component_56)
        })
}

fn csv_header(options: &[(String, super::SqlValue)]) -> Result<bool, String> {
    use super::SqlValue;
    match options {
        [] => Ok(true),
        [(key, value)] if key.eq_ignore_ascii_case("format.has_header") => match value {
            SqlValue::Boolean(header) => Ok(*header),
            SqlValue::SingleQuotedString(s) => s
                .to_ascii_lowercase()
                .parse()
                .map_err(|_| "scratch CSV: invalid format.has_header".into()),
            _ => Err("scratch CSV: invalid format.has_header".into()),
        },
        _ => Err("scratch CSV: unsupported or duplicate option".into()),
    }
}

fn csv_statement(sql: &str) -> Result<Statement, String> {
    if sql.len() > 16 * 1024 {
        return Err("scratch CSV: oversized statement".into());
    }
    let mut parsed = DFParser::parse_sql(sql).map_err(|e| e.to_string())?;
    if parsed.len() != 1 {
        return Err("scratch CSV: expected one statement".into());
    }
    Ok(parsed.pop_front().unwrap())
}

fn checked_csv_copy(statement: Statement) -> Result<CsvCopy, String> {
    use super::{SetExpr, SqlValue, Statement as Sql, UnaryOperator, bare_values_query};
    use datafusion::sql::parser::CopyToSource;

    let Statement::CopyTo(copy) = statement else {
        return Err("scratch CSV: expected COPY".into());
    };
    if !csv_path(&copy.target)
        || !copy.partitioned_by.is_empty()
        || copy
            .stored_as
            .as_ref()
            .is_some_and(|s| !s.eq_ignore_ascii_case("CSV"))
    {
        return Err("scratch CSV: invalid COPY target or format".into());
    }
    let header = csv_header(&copy.options)?;
    let CopyToSource::Query(query) = copy.source else {
        return Err("scratch CSV: COPY requires a VALUES query".into());
    };
    let SetExpr::Values(values) = query.body.as_ref() else {
        return Err("scratch CSV: expected VALUES".into());
    };
    let rows = values.rows.len();
    let width = values.rows.first().map_or(0, |r| r.len());
    if !bare_values_query(&query) || !(1..=64).contains(&rows) || !(1..=16).contains(&width) {
        return Err("scratch CSV: expected bounded bare VALUES".into());
    }
    // Nulls can take their type from a sibling row. Do not rely on implicit
    // SQL casts to make mixed columns, expressions or parameters look literal.
    let mut kinds = vec![None; width];
    for row in &values.rows {
        if row.len() != width {
            return Err("scratch CSV: ragged VALUES".into());
        }
        for (cell, kind) in row.iter().zip(&mut kinds) {
            let value = match cell {
                SqlExpr::UnaryOp {
                    op: UnaryOperator::Minus | UnaryOperator::Plus,
                    expr,
                } if matches!(expr.as_ref(), SqlExpr::Value(v)
                    if matches!(v.value, SqlValue::Number(..))) =>
                {
                    expr.as_ref()
                }
                other => other,
            };
            let SqlExpr::Value(value) = value else {
                return Err("scratch CSV: expected literal cell".into());
            };
            let ty = match &value.value {
                SqlValue::Null => continue,
                SqlValue::Boolean(_) => "bool",
                SqlValue::Number(n, false) if n.parse::<i64>().is_ok() => "integer",
                SqlValue::Number(n, false)
                    if n.contains(['.', 'e', 'E'])
                        && n.parse::<f64>().is_ok_and(f64::is_finite) =>
                {
                    "float"
                }
                SqlValue::SingleQuotedString(s)
                    if !s.is_empty() && !s.contains(['\r', '\n', '\0']) =>
                {
                    "text"
                }
                _ => return Err("scratch CSV: unsupported literal".into()),
            };
            if kind.replace(ty).is_some_and(|old| old != ty) {
                return Err("scratch CSV: inconsistent VALUES types".into());
            }
        }
    }
    if kinds.contains(&None) {
        return Err("scratch CSV: untyped NULL column".into());
    }
    Ok(CsvCopy {
        path: copy.target,
        header,
        values: Statement::Statement(Box::new(Sql::Query(query))),
        rows,
        width,
    })
}

// The session gate compares this with query I's original expected count.
// EarlierStatement alone does not retain that expectation.
pub(super) fn csv_copy_rows(sql: &str) -> Result<usize, String> {
    Ok(checked_csv_copy(csv_statement(sql)?)?.rows)
}

struct CsvObject {
    header: bool,
    bytes: bytes::Bytes,
    rows: super::SltRows,
}

async fn csv_object(ctx: &SessionContext, copy: CsvCopy) -> Result<CsvObject, String> {
    let plan = ctx
        .state()
        .statement_to_plan(copy.values)
        .await
        .map_err(|e| e.to_string())?;
    if !matches!(&plan, LogicalPlan::Values(values)
        if values.values.len() == copy.rows && values.schema.fields().len() == copy.width)
    {
        return Err("scratch CSV: unexpected VALUES plan".into());
    }
    let batches = ctx
        .execute_logical_plan(plan)
        .await
        .map_err(|e| e.to_string())?
        .collect()
        .await
        .map_err(|e| e.to_string())?;
    let rows = super::read_slt_rows(&batches)?;
    if rows.len() != copy.rows || rows.iter().any(|row| row.len() != copy.width) {
        return Err("scratch CSV: incorrect COPY result shape".into());
    }
    let mut bytes = Vec::new();
    {
        let mut writer = arrow::csv::WriterBuilder::new()
            .with_header(copy.header)
            .build(&mut bytes);
        for batch in &batches {
            writer.write(batch).map_err(|e| e.to_string())?;
        }
    }
    if bytes.is_empty() || bytes.len() > 1024 * 1024 {
        return Err("scratch CSV: invalid object size".into());
    }
    Ok(CsvObject {
        header: copy.header,
        bytes: bytes.into(),
        rows,
    })
}

async fn csv_scan(
    sql: &str,
    object: &CsvObject,
    config: datafusion::prelude::SessionConfig,
) -> Result<ExplainProviders56, String> {
    let (name, statement) = declaration(sql)?;
    let Statement::CreateExternalTable(mut create) = statement else {
        return Err("scratch CSV: expected external table".into());
    };
    let [path] = create.locations.as_mut_slice() else {
        return Err("scratch CSV: expected one location".into());
    };
    if !csv_path(path)
        || !create.file_type.eq_ignore_ascii_case("CSV")
        || create.unbounded
        || create.if_not_exists
        || !create.constraints.is_empty()
        || !create.table_partition_cols.is_empty()
        || !create.order_exprs.is_empty()
        || csv_header(&create.options)? != object.header
        || (!create.columns.is_empty() && create.columns.len() != object.rows[0].len())
    {
        return Err("scratch CSV: unsupported declaration or mismatched COPY".into());
    }
    let mut names = BTreeSet::new();
    let mut dates = Vec::new();
    for (index, column) in create.columns.iter().enumerate() {
        let date = matches!(
            column.data_type,
            datafusion::sql::sqlparser::ast::DataType::Date
        );
        if column.name.quote_style.is_some()
            || !super::scratch_component_56(&column.name.value)
            || !names.insert(column.name.value.to_ascii_lowercase())
            || (!date && super::parse_column_type(&column.data_type.to_string()).is_none())
            || column.options.len() > 1
            || column.options.iter().any(|o| {
                o.name.is_some() || !matches!(o.option, ColumnOption::Null | ColumnOption::NotNull)
            })
        {
            return Err("scratch CSV: unsupported column or constraint".into());
        }
        if date {
            // Accept only literal ISO calendar dates, never epoch integers,
            // timestamps, or an extended year. The real reader validates the
            // calendar and read_slt_rows below compares its exact ISO rendering.
            for row in &object.rows {
                match &row[index] {
                    super::SltValue::Null => {}
                    super::SltValue::Text(s)
                        if s.len() == 10
                            && s.bytes().enumerate().all(|(i, b)| match i {
                                4 | 7 => b == b'-',
                                _ => b.is_ascii_digit(),
                            }) => {}
                    _ => return Err("scratch CSV: DATE requires YYYY-MM-DD".into()),
                }
            }
            dates.push(index);
        }
    }
    let (ctx, url, store) = snapshot(SessionContext::new_with_config(config))?;
    let key = Path::parse(format!("WORKSPACE_ROOT/datafusion/sqllogictest/{path}"))
        .map_err(|e| e.to_string())?;
    store
        .put(&key, object.bytes.clone().into())
        .await
        .map_err(|e| e.to_string())?;
    *path = format!("{}{key}", url.as_str());
    let ddl = Statement::CreateExternalTable(create);
    let providers = scans(ctx.clone(), url, store, vec![(name, ddl)]).await?;

    // Planning a listing alone need not decode even one record. Exercise the
    // actual registered CSV reader and compare typed cells, nulls, order and
    // multiplicity, then return the listing (never the decoded batches).
    let table = &providers[0].1;
    let schema = table.schema();
    if dates.iter().any(|&i| {
        schema.fields().get(i).map(|f| f.data_type()) != Some(&arrow::datatypes::DataType::Date32)
    }) {
        return Err("scratch CSV: DATE requires a Date32 scan".into());
    }
    let scan = table
        .scan(&ctx.state(), None, &[], None)
        .await
        .map_err(|e| e.to_string())?;
    let actual = datafusion::physical_plan::collect(scan, ctx.task_ctx())
        .await
        .map_err(|e| e.to_string())?;
    if super::read_slt_rows(&actual)? != object.rows
        || actual.iter().any(|batch| {
            schema
                .fields()
                .iter()
                .zip(batch.columns())
                .any(|(f, c)| !f.is_nullable() && c.null_count() != 0)
        })
    {
        return Err("scratch CSV: COPY data or row count does not match declared schema".into());
    }
    Ok(providers)
}

pub(super) async fn csv_providers(
    history: &[super::EarlierStatement],
    setup: &[String],
) -> Result<ExplainProviders56, String> {
    use super::{Statement as Sql, StatementExpect};
    use std::collections::BTreeMap;

    if setup.is_empty() || setup.len() > history.len() || !super::bounded_setup(history) {
        return Err("scratch CSV: invalid history size".into());
    }
    let ctx = SessionContext::new();
    // Preserve planner and statistics settings but reject changes to the
    // parser, VALUES types or the default CSV header policy.
    let relevant_options = || {
        ctx.state()
            .config_options()
            .entries()
            .into_iter()
            .filter(|e| {
                !e.key.starts_with("datafusion.explain.")
                    && !e.key.starts_with("datafusion.optimizer.")
                    && !e.key.starts_with("datafusion.execution.parquet.")
                    && !matches!(
                        e.key.as_str(),
                        "datafusion.execution.target_partitions"
                            | "datafusion.execution.collect_statistics"
                    )
            })
            .collect::<Vec<_>>()
    };
    let defaults = relevant_options();
    let mut objects = BTreeMap::new();
    let mut names = BTreeSet::new();
    let mut other_tables = BTreeSet::new();
    let mut exports = BTreeSet::new();
    let mut csv_sources = Vec::new();
    let mut available = BTreeMap::new();
    for item in history {
        if !item.usable || item.expected != StatementExpect::Ok {
            return Err("scratch CSV: unverified history".into());
        }
        let statement = csv_statement(&item.sql)?;
        if matches!(&statement, Statement::Reset(_))
            || matches!(&statement, Statement::Statement(s)
                if matches!(s.as_ref(), Sql::Set(_) | Sql::Reset(_)))
        {
            if !super::replay_session_setting(&ctx, item).await?.0
                || relevant_options() != defaults
                || !(1..=1024).contains(&ctx.state().config().target_partitions())
            {
                return Err("scratch CSV: unsupported session setting".into());
            }
            continue;
        }
        match statement {
            Statement::CopyTo(copy)
                if other_scratch_file(&copy.target, copy.stored_as.as_deref())
                    && copy.options.is_empty()
                    && copy.partitioned_by.is_empty() =>
            {
                let datafusion::sql::parser::CopyToSource::Query(query) = copy.source else {
                    return Err("scratch CSV: unsupported export source".into());
                };
                if !csv_sources.contains(&Sql::Query(query)) || !exports.insert(copy.target) {
                    return Err("scratch CSV: unverified or repeated export".into());
                }
            }
            Statement::CopyTo(_) => {
                let copy = checked_csv_copy(statement)?;
                if objects.contains_key(&copy.path) {
                    return Err("scratch CSV: duplicate or late COPY".into());
                }
                objects.insert(copy.path.clone(), csv_object(&ctx, copy).await?);
            }
            Statement::CreateExternalTable(create) => {
                let [path] = create.locations.as_slice() else {
                    return Err("scratch CSV: expected a single file".into());
                };
                let name = simple_relation_name(&create.name).ok_or("scratch CSV: invalid name")?;
                if !names.insert(name.clone()) {
                    return Err("scratch CSV: duplicate declaration".into());
                }
                // Reserve unrelated external names without opening a fixture.
                // Only CSV declarations matching a prior COPY enter available.
                let unrelated = !path.contains([':', '\\'])
                    && !path.starts_with('/')
                    && !path.split('/').any(|part| part == "scratch");
                if unrelated
                    || (other_scratch_file(path, Some(&create.file_type)) && exports.contains(path))
                {
                    other_tables.insert(name);
                    continue;
                }
                let object = objects.get(path).ok_or("scratch CSV: missing prior COPY")?;
                // Even an alias pruned by relation_scope must be valid.
                let config = ctx.state().config().clone();
                let tables = csv_scan(&item.sql, object, config).await?;
                // Compare the entire AST; this model is never executed.
                let source = super::parse_one(&format!("SELECT * FROM {}", create.name))
                    .map_err(|e| e.reason)?;
                csv_sources.push(source);
                available.insert(&item.sql, tables);
            }
            // Other local generations are checked by prefix replay. Track
            // their names to prevent shadowing; never execute their SQL.
            Statement::Statement(stmt) => match *stmt {
                Sql::CreateTable(table) => {
                    let name = simple_relation_name(&table.name).ok_or("invalid table name")?;
                    if table.if_not_exists || table.or_replace || !names.insert(name.clone()) {
                        return Err("scratch CSV: conflicting local table".into());
                    }
                    other_tables.insert(name);
                }
                Sql::Drop {
                    object_type: datafusion::sql::sqlparser::ast::ObjectType::Table,
                    names: dropped,
                    ..
                } => {
                    for name in dropped {
                        let key = simple_relation_name(&name).ok_or("invalid DROP target")?;
                        if !other_tables.remove(&key) {
                            return Err("scratch CSV: conflicting DROP".into());
                        }
                        names.remove(&key);
                    }
                }
                _ => return Err("scratch CSV: unsupported statement".into()),
            },
            _ => return Err("scratch CSV: unsupported history".into()),
        }
    }
    let mut result = ExplainProviders56::new();
    for sql in setup {
        result.extend(
            available
                .remove(sql)
                .ok_or("scratch CSV: missing declaration")?,
        );
    }
    Ok(result)
}

#[cfg(test)]
mod csv_tests {
    use super::super::{
        SltValue, StatementExpect, explain_csv_copy_rows_56, explain_scratch_providers_56,
        generation_history, read_slt_rows,
    };
    use datafusion::{
        physical_plan::{collect, displayable},
        prelude::SessionContext,
    };

    #[test]
    fn explain_csv_pins_are_disjoint_and_do_not_authorize_generated_tables() {
        use crate::runner::datafusion_fixture_policy::{MANIFEST, sha256_hex};

        let pins = super::EXPLAIN_CSV_PINS_56;
        assert_eq!(
            sha256_hex(pins.as_bytes()),
            "1d22cd3e10c7328f0e73de006837504d48643b21714ecb4650efdf825d2df84f"
        );
        let mut paths = std::collections::BTreeSet::new();
        for line in pins.lines().filter(|line| !line.starts_with('#')) {
            let fields = line.split('\t').collect::<Vec<_>>();
            assert_eq!(fields.len(), 3);
            let path = fields[0];
            assert!(paths.insert(path));
            assert!(path.ends_with(".csv") && !path.contains(".."));
            assert!(!MANIFEST.lines().any(|row| {
                row.split_once('\t').is_some_and(|(name, _)| name == path)
            }));
            assert!((1..=2048).contains(&fields[1].parse::<usize>().unwrap()));
            assert_eq!(fields[2].len(), 64);
            assert!(fields[2].bytes().all(|b| b.is_ascii_hexdigit()));
        }
        assert_eq!(paths.len(), 6);
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[tokio::test]
    async fn explain_csv_uses_only_checked_archive_bytes_and_keeps_duplicate_rows() {
        use crate::runner::datafusion_fixture_policy::MANIFEST;
        use std::{fs, os::unix::fs::symlink};

        let root = tempfile::tempdir().unwrap();
        let bindings = super::with_explain_csv_pins(super::FileBindings {
            root: root.path().into(),
            workspace: "datafusion/sqllogictest".into(),
            manifest: MANIFEST.into(),
        });
        let path = root
            .path()
            .join("datafusion/core/tests/data/recursive_cte/closure.csv");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let setup = [String::from(
            "CREATE EXTERNAL TABLE closure STORED AS CSV \
             LOCATION '../core/tests/data/recursive_cte/closure.csv' \
             OPTIONS ('format.has_header' 'true')",
        )];
        let bytes = b"start,end\n1,2\n2,3\n2,4\n2,4\n4,1";
        assert!(super::providers(&setup, &bindings).await.is_err());
        fs::write(&path, bytes).unwrap();
        let mut tables = super::providers(&setup, &bindings).await.unwrap();
        let (_, table) = tables.pop().unwrap();
        for location in [
            "test_files/tpch/data/lineitem.tbl",
            "../core/tests/tpch-csv/nation.csv",
            "../core/tests/data/recursive_cte",
        ] {
            assert!(bindings.read(location).unwrap_err().contains("not listed"));
        }
        let duplicate = super::with_explain_csv_pins(bindings.clone());
        let error = super::providers(&setup, &duplicate).await.unwrap_err();
        assert!(error.contains("duplicate"), "{error}");
        let mut changed = *bytes;
        changed[0] = b'S';
        fs::write(&path, changed).unwrap();
        let error = super::providers(&setup, &bindings).await.unwrap_err();
        assert!(error.contains("SHA-256"), "{error}");
        fs::write(&path, &bytes[1..]).unwrap();
        let error = super::providers(&setup, &bindings).await.unwrap_err();
        assert!(error.contains("size"), "{error}");
        fs::remove_file(&path).unwrap();
        let other = root.path().join("unlisted.csv");
        fs::write(&other, bytes).unwrap();
        symlink(other, &path).unwrap();
        assert!(super::providers(&setup, &bindings).await.is_err());

        let ctx = SessionContext::new();
        let plan = table.scan(&ctx.state(), None, &[], None).await.unwrap();
        let display = displayable(plan.as_ref()).one_line().to_string();
        let key = "WORKSPACE_ROOT/datafusion/core/tests/data/recursive_cte/closure.csv";
        assert!(display.contains(key), "{display}");
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let rows = read_slt_rows(&batches).unwrap();
        let expected = [[1, 2], [2, 3], [2, 4], [2, 4], [4, 1]]
            .map(|pair| pair.map(SltValue::Integer).to_vec());
        assert_eq!(rows, expected);
    }

    const COPY: &str = "COPY (VALUES (4, 'x,y'), (-2, 'a\"b'), (4, 'x,y')) \
        TO 'test_files/scratch/demo/input.csv' STORED AS CSV OPTIONS ('format.has_header' 'false')";
    const DDL: &str = "CREATE EXTERNAL TABLE items (id INT NOT NULL, tag VARCHAR) STORED AS CSV \
        LOCATION 'test_files/scratch/demo/input.csv' OPTIONS ('format.has_header' 'false')";

    #[tokio::test]
    async fn scratch_csv_projects_real_listing_and_preserves_quoted_duplicate_rows() {
        assert_eq!(explain_csv_copy_rows_56(COPY).unwrap(), 3);
        let history = generation_history(&[COPY, DDL]);
        let mut tables = explain_scratch_providers_56(&history, &[DDL.into()])
            .await
            .unwrap();
        let (name, table) = tables.pop().unwrap();
        assert_eq!(name, "items");
        let ctx = SessionContext::new();
        let plan = table
            .scan(&ctx.state(), Some(&[1]), &[], None)
            .await
            .unwrap();
        let display = displayable(plan.as_ref()).one_line().to_string();
        for token in [
            "DataSourceExec",
            "WORKSPACE_ROOT/datafusion/sqllogictest/test_files/scratch/demo/input.csv",
            "projection=[tag]",
            "has_header=false",
        ] {
            assert!(display.contains(token), "{display}");
        }
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        assert_eq!(
            read_slt_rows(&batches).unwrap(),
            ["x,y", "a\"b", "x,y"].map(|s| vec![SltValue::Text(s.into())])
        );
    }

    #[tokio::test]
    async fn scratch_csv_declared_date_preserves_iso_days_and_nulls() {
        use arrow::{array::Date32Array, datatypes::DataType};
        let copy = "COPY (VALUES (1, '1969-12-31'), (2, NULL), (3, '2000-02-29')) \
                    TO 'test_files/scratch/days.csv'";
        let ddl = "CREATE EXTERNAL TABLE dates (id INT, d DATE) STORED AS CSV \
                   LOCATION 'test_files/scratch/days.csv'";
        let history = generation_history(&[copy, ddl]);
        let tables = explain_scratch_providers_56(&history, &[ddl.into()])
            .await
            .unwrap();
        let table = &tables[0].1;
        assert_eq!(table.schema().field(1).data_type(), &DataType::Date32);
        let ctx = SessionContext::new();
        let plan = table
            .scan(&ctx.state(), Some(&[1]), &[], None)
            .await
            .unwrap();
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let days = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .unwrap()
                    .iter()
            })
            .collect::<Vec<_>>();
        assert_eq!(days, [Some(-1), None, Some(11016)]);
        let required = ddl.replace("d DATE", "d DATE NOT NULL");
        let history = generation_history(&[copy, &required]);
        assert!(
            explain_scratch_providers_56(&history, &[required])
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn scratch_csv_date_rejects_noncanonical_and_invalid_days() {
        let ddl = "CREATE EXTERNAL TABLE dates (d DATE) STORED AS CSV \
                   LOCATION 'test_files/scratch/days.csv'";
        for value in [
            "0",
            "'2023-02-29'",
            "'2024-02-30'",
            "'2024-2-09'",
            "'2024/02/09'",
            "' 2024-02-09'",
            "'2024-02-09T00:00:00'",
        ] {
            let copy = format!("COPY (VALUES ({value})) TO 'test_files/scratch/days.csv'");
            let history = generation_history(&[&copy, ddl]);
            assert!(
                explain_scratch_providers_56(&history, &[ddl.into()])
                    .await
                    .is_err(),
                "{value}"
            );
        }
    }

    #[tokio::test]
    async fn scratch_csv_checks_default_header_and_keeps_exports_disjoint() {
        let copy = "COPY (VALUES (1, 'one'), (2, 'two')) TO 'test_files/scratch/list.csv'";
        let ddl = "CREATE EXTERNAL TABLE src (n BIGINT, label VARCHAR) STORED AS CSV \
                   LOCATION 'test_files/scratch/list.csv'";
        let other = "CREATE EXTERNAL TABLE dst STORED AS JSON \
                     LOCATION 'test_files/scratch/list.json'";
        let history = generation_history(&[
            "SET datafusion.execution.target_partitions = 1",
            "CREATE TABLE unused (id INT)",
            "DROP TABLE unused",
            copy,
            ddl,
            "COPY (SELECT * FROM src) TO 'test_files/scratch/list.json'",
            other,
        ]);
        let providers = explain_scratch_providers_56(&history, &[ddl.into()])
            .await
            .unwrap();
        assert!(matches!(providers.as_slice(), [(name, _)] if name == "src"));
        assert!(
            explain_scratch_providers_56(&history, &[ddl.into(), other.into()])
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn scratch_csv_rejects_ambiguous_producers_and_invalid_readers() {
        for bad in [
            COPY.replace("demo/", "../"),
            COPY.replace("test_files/", "file:///test_files/"),
            COPY.replace("input.csv", "*.csv"),
            COPY.replace("AS CSV", "AS PARQUET"),
            COPY.replace("format.has_header", "format.delimiter"),
            COPY.replace("-2", "now()"),
            COPY.replace("-2", "(SELECT 2)"),
            COPY.replace("-2", "'2'"),
            COPY.replace("-2,", ""),
            COPY.replace(") TO", " LIMIT 1) TO"),
            format!("{COPY}; SELECT 1"),
        ] {
            assert!(explain_csv_copy_rows_56(&bad).is_err(), "{bad}");
        }
        for bad in [
            DDL.replace("false", "true"),
            DDL.replace("'false'", "'false', 'format.has_header' 'false'"),
            DDL.replace("tag VARCHAR", "tag INT"),
            DDL.replace("tag VARCHAR", "id VARCHAR"),
            DDL.replace(", tag VARCHAR", ""),
            DDL.replace("NOT NULL", "PRIMARY KEY"),
            DDL.replace("LOCATION", "WITH ORDER (id ASC) LOCATION"),
            DDL.replace("input.csv", "unknown.csv"),
            DDL.replace("AS CSV", "AS PARQUET"),
        ] {
            let history = generation_history(&[COPY, &bad]);
            assert!(
                explain_scratch_providers_56(&history, &[bad])
                    .await
                    .is_err()
            );
        }
        for bad in [COPY.replace("-2", "NULL"), COPY.replace("-2", "2147483648")] {
            let history = generation_history(&[&bad, DDL]);
            assert!(
                explain_scratch_providers_56(&history, &[DDL.into()])
                    .await
                    .is_err()
            );
        }
        let mut unusable = generation_history(&[COPY, DDL]);
        unusable[0].usable = false;
        let mut wrong = generation_history(&[COPY, DDL]);
        wrong[0].expected = StatementExpect::Count(3);
        for history in [
            unusable,
            wrong,
            generation_history(&[DDL, COPY]),
            generation_history(&[COPY, COPY, DDL]),
            generation_history(&[COPY, DDL, COPY]),
            generation_history(&[COPY, DDL, DDL]),
            generation_history(&[COPY, DDL, "DROP TABLE items"]),
        ] {
            assert!(
                explain_scratch_providers_56(&history, &[DDL.into()])
                    .await
                    .is_err()
            );
        }
    }
}
