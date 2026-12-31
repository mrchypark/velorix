// Declaration-time proof only. The prefix owns COPY expectations and must
// keep these tables in unused_only: no scan provider escapes this check.
async fn explain_csv_export_56(history: &[EarlierStatement], sql: &str) -> Option<usize> {
    explain_exports_56::validate(history, sql).await
}

mod explain_exports_56 {
    use super::{
        EarlierStatement, StatementExpect, bounded_setup, explain_scratch_providers_56,
        explain_single_56, ordinary_create_shape_supported, parse_one, read_slt_rows,
        replay_session_setting, scratch_component_56, simple_relation_name,
    };
    use arrow::{datatypes::DataType, record_batch::RecordBatch};
    use datafusion::{
        common::config::ParquetOptions,
        parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
        physical_plan::collect,
        prelude::SessionContext,
        sql::{
            parser::{CopyToSource, CreateExternalTable, Statement as Df},
            sqlparser::ast::{Query, SetExpr, Statement, TableFactor},
        },
    };
    use std::{
        collections::{BTreeMap, BTreeSet},
        io::{Cursor, Write},
        sync::Arc,
    };

    const MAX_BYTES: usize = 1024 * 1024;
    const MAX_SQL: usize = 16 * 1024;
    const ROW_GROUP_KEY: &str = "datafusion.execution.parquet.max_row_group_size";

    fn format_of(path: &str) -> Option<&str> {
        let (stem, ext) = path.strip_prefix("test_files/scratch/")?.rsplit_once('.')?;
        (matches!(ext, "json" | "arrow" | "parquet") && stem.split('/').all(scratch_component_56))
            .then_some(ext)
    }

    fn inferred_location(ddl: &CreateExternalTable) -> Option<&str> {
        let [path] = ddl.locations.as_slice() else {
            return None;
        };
        (ddl.file_type.eq_ignore_ascii_case(format_of(path)?)
            && !ddl.if_not_exists
            && !ddl.or_replace
            && !ddl.temporary
            && !ddl.unbounded
            && ddl.columns.is_empty()
            && ddl.constraints.is_empty()
            && ddl.options.is_empty()
            && ddl.order_exprs.is_empty()
            && ddl.table_partition_cols.is_empty())
        .then_some(path)
    }

    fn star_source(query: &Query) -> Option<String> {
        let SetExpr::Select(select) = query.body.as_ref() else {
            return None;
        };
        let TableFactor::Table { name, .. } = &select.from.first()?.relation else {
            return None;
        };
        let key = simple_relation_name(name)?;
        let Statement::Query(model) = parse_one(&format!("SELECT * FROM {name}")).ok()? else {
            return None;
        };
        (model.as_ref() == query).then_some(key)
    }

    struct Export {
        name: String,
        csv_index: usize,
        parquet: ParquetOptions,
    }

    // Bind both the source generation and the writer options at COPY time.
    // A later SET or RESET cannot change an already written file.
    async fn source(history: &[EarlierStatement], name: &str, path: &str) -> Option<Export> {
        let ctx = SessionContext::new();
        let mut names = BTreeSet::from([name.to_owned()]);
        let mut csv = BTreeMap::new();
        let mut exports = BTreeMap::<String, Option<Export>>::new();
        for (index, item) in history.iter().enumerate() {
            if !item.usable || item.expected != StatementExpect::Ok || item.sql.len() > MAX_SQL {
                return None;
            }
            let statement = explain_single_56(&item.sql)?;
            if matches!(&statement, Df::Reset(_))
                || matches!(&statement, Df::Statement(stmt)
                    if matches!(stmt.as_ref(), Statement::Set(_) | Statement::Reset(_)))
            {
                // The CSV provider checks settings through its own declaration.
                // Beyond that prefix only the modeled writer knob may change.
                if !csv.is_empty() {
                    let (_, rest) = item
                        .sql
                        .trim()
                        .trim_end_matches(';')
                        .split_once(char::is_whitespace)?;
                    let key = rest.split('=').next()?.trim();
                    if !key.eq_ignore_ascii_case(ROW_GROUP_KEY) {
                        return None;
                    }
                }
                if !replay_session_setting(&ctx, item).await.ok()?.0 {
                    return None;
                }
                continue;
            }
            match statement {
                Df::CreateExternalTable(ddl) => {
                    let key = simple_relation_name(&ddl.name)?;
                    if !names.insert(key.clone()) {
                        return None;
                    }
                    if ddl.file_type.eq_ignore_ascii_case("CSV") {
                        csv.insert(key, index);
                    } else {
                        // Consume the declaration once, retaining the key
                        // so a later COPY cannot overwrite this generation.
                        exports.get_mut(inferred_location(&ddl)?)?.take()?;
                    }
                }
                Df::CopyTo(copy) if copy.target.ends_with(".csv") && csv.is_empty() => {
                    // Checked by the original CSV provider below.
                }
                Df::CopyTo(copy) => {
                    let ext = format_of(&copy.target)?;
                    let CopyToSource::Query(query) = copy.source else {
                        return None;
                    };
                    let key = star_source(&query)?;
                    let export = Export {
                        csv_index: *csv.get(&key)?,
                        name: key,
                        parquet: ctx.state().config_options().execution.parquet.clone(),
                    };
                    if !copy.options.is_empty()
                        || !copy.partitioned_by.is_empty()
                        || copy
                            .stored_as
                            .as_ref()
                            .is_some_and(|f| !f.eq_ignore_ascii_case(ext))
                        || exports.insert(copy.target, Some(export)).is_some()
                    {
                        return None;
                    }
                }
                // explain_tree also takes a local snapshot between exports.
                Df::Statement(stmt) => {
                    let Statement::CreateTable(table) = stmt.as_ref() else {
                        return None;
                    };
                    let key = simple_relation_name(&table.name)?;
                    let src = star_source(table.query.as_deref()?)?;
                    if !ordinary_create_shape_supported(table)
                        || !table.columns.is_empty()
                        || !names.insert(key)
                        || !csv.contains_key(&src)
                    {
                        return None;
                    }
                }
                _ => return None,
            }
        }
        exports.remove(path)?
    }

    pub(super) async fn validate(history: &[EarlierStatement], sql: &str) -> Option<usize> {
        if sql.len() > MAX_SQL || !bounded_setup(history) {
            return None;
        }
        let Df::CreateExternalTable(ddl) = explain_single_56(sql)? else {
            return None;
        };
        let path = inferred_location(&ddl)?;
        let export = source(history, &simple_relation_name(&ddl.name)?, path).await?;
        let index = export.csv_index;
        let providers = explain_scratch_providers_56(
            &history[..=index],
            std::slice::from_ref(&history[index].sql),
        )
        .await
        .ok()?;
        let [(key, table)] = providers.as_slice() else {
            return None;
        };
        let schema = table.schema();
        if key != &export.name || !(1..=16).contains(&schema.fields().len()) {
            return None;
        }
        let ctx = SessionContext::new();
        let scan = table.scan(&ctx.state(), None, &[], None).await.ok()?;
        let batches = collect(scan, ctx.task_ctx()).await.ok()?;
        let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        if !(1..=64).contains(&rows)
            || batches.iter().any(|b| b.schema() != schema)
            || batches
                .iter()
                .map(RecordBatch::get_array_memory_size)
                .sum::<usize>()
                > MAX_BYTES
        {
            return None;
        }
        let batch = arrow::compute::concat_batches(&schema, &batches).ok()?;
        let decoded = round_trip(format_of(path)?, &batch, &export.parquet)?;
        (read_slt_rows(&decoded).ok()? == read_slt_rows(&batches).ok()?).then_some(rows)
    }

    // Bound the sink itself, not just a completed serialization.
    #[derive(Default)]
    struct Buffer(Vec<u8>);

    impl Write for Buffer {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            if data.len() > MAX_BYTES - self.0.len() {
                return Err(std::io::Error::other("scratch export too large"));
            }
            self.0.extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn parquet_bytes(batch: &RecordBatch, parquet: &ParquetOptions) -> Option<bytes::Bytes> {
        if !(1..=1_048_576).contains(&parquet.max_row_group_size) {
            return None;
        }
        let properties = parquet.into_writer_properties_builder().ok()?.build();
        let mut bytes = Buffer::default();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).ok()?;
        writer.write(batch).ok()?;
        writer.close().ok()?;
        Some(bytes.0.into())
    }

    fn round_trip(
        ext: &str,
        batch: &RecordBatch,
        parquet: &ParquetOptions,
    ) -> Option<Vec<RecordBatch>> {
        let schema = batch.schema();
        let mut bytes = Buffer::default();
        let decoded = match ext {
            "arrow" => {
                {
                    let mut writer =
                        arrow::ipc::writer::FileWriter::try_new(&mut bytes, &schema).ok()?;
                    writer.write(batch).ok()?;
                    writer.finish().ok()?;
                }
                arrow::ipc::reader::FileReader::try_new(Cursor::new(bytes.0), None)
                    .ok()?
                    .collect::<Result<Vec<_>, _>>()
                    .ok()?
            }
            "parquet" => ParquetRecordBatchReaderBuilder::try_new(parquet_bytes(batch, parquet)?)
                .ok()?
                .build()
                .ok()?
                .collect::<Result<Vec<_>, _>>()
                .ok()?,
            "json" => {
                {
                    let mut writer = arrow::json::LineDelimitedWriter::new(&mut bytes);
                    writer.write(batch).ok()?;
                    writer.finish().ok()?;
                }
                // The declaration has no schema. Do not read with the CSV
                // types: JSON widens integers and represents DATE as text.
                let (inferred, count) =
                    arrow::json::reader::infer_json_schema(Cursor::new(&bytes.0), Some(65)).ok()?;
                if count != batch.num_rows() || inferred.fields().len() != batch.num_columns() {
                    return None;
                }
                let mut projection = Vec::new();
                for field in schema.fields() {
                    let index = inferred.index_of(field.name()).ok()?;
                    let expected = match field.data_type() {
                        DataType::Int32 | DataType::Int64 => DataType::Int64,
                        DataType::Utf8 | DataType::Utf8View | DataType::Date32 => DataType::Utf8,
                        DataType::Boolean => DataType::Boolean,
                        DataType::Float64 => DataType::Float64,
                        _ => return None,
                    };
                    if inferred.field(index).data_type() != &expected {
                        return None;
                    }
                    projection.push(index);
                }
                return arrow::json::ReaderBuilder::new(Arc::new(inferred))
                    .with_strict_mode(true)
                    .build(Cursor::new(bytes.0))
                    .ok()?
                    .map(|b| b.ok()?.project(&projection).ok())
                    .collect();
            }
            _ => return None,
        };
        decoded
            .iter()
            .all(|b| b.schema() == schema)
            .then_some(decoded)
    }

    #[cfg(test)]
    mod tests {
        use super::super::{
            SltType, explain_copy_history_56::Prefix, explain_csv_export_56, generation_history,
        };
        use super::{
            Buffer, DataType, MAX_BYTES, ParquetRecordBatchReaderBuilder, ROW_GROUP_KEY,
            RecordBatch, Write, parquet_bytes, round_trip, source,
        };

        const VALUES: &str = "COPY (VALUES (1, 'foo', 1, '2023-01-01'), \
            (2, 'b,ar', 2, NULL), (1, 'foo', 1, '2023-01-01')) \
            TO 'test_files/scratch/demo/src.csv'";
        const CSV: &str = "CREATE EXTERNAL TABLE src \
            (int_col INT, string_col TEXT, bigint_col BIGINT, date_col DATE) \
            STORED AS CSV LOCATION 'test_files/scratch/demo/src.csv'";
        const COPY: &str = "COPY (SELECT * FROM src) TO 'test_files/scratch/demo/out.json'";
        const DDL: &str = "CREATE EXTERNAL TABLE dst STORED AS JSON \
            LOCATION 'test_files/scratch/demo/out.json'";
        const PARQUET_COPY: &str =
            "COPY (SELECT * FROM src) TO 'test_files/scratch/demo/out.parquet'";
        const PARQUET_DDL: &str = "CREATE EXTERNAL TABLE dst STORED AS PARQUET \
            LOCATION 'test_files/scratch/demo/out.parquet'";

        #[tokio::test]
        async fn unused_parquet_export_checks_writer_bounds_even_for_constant_plan() {
            for (size, allowed) in [(0, false), (1, true), (1_048_576, true), (1_048_577, false)] {
                let script = format!(
                    "statement ok\nSET {ROW_GROUP_KEY} = {size};\n\n\
                     query I\n{VALUES};\n----\n3\n\nstatement ok\n{CSV};\n\n\
                     query I\n{PARQUET_COPY};\n----\n3\n\nstatement ok\n{PARQUET_DDL};\n"
                );
                let records = sqllogictest::parse::<SltType>(&script).unwrap();
                let mut prefix = Prefix::new(&records).unwrap();
                assert_eq!(
                    prefix
                        .replay(&records, "EXPLAIN SELECT 1", None)
                        .await
                        .is_some(),
                    allowed,
                    "row group size {size}"
                );
            }
        }

        #[tokio::test]
        async fn parquet_footer_uses_copy_time_settings_not_declaration_settings() {
            use arrow::array::{ArrayRef, Int32Array};
            use std::sync::Arc;

            let two = "SET datafusion.execution.parquet.max_row_group_size = 2";
            let oversized = "SET datafusion.execution.parquet.max_row_group_size = 1048577";
            let reset = "RESET datafusion.execution.parquet.max_row_group_size";
            let history = generation_history(&[VALUES, CSV, two, PARQUET_COPY, reset]);
            let export = source(&history, "dst", "test_files/scratch/demo/out.parquet")
                .await
                .unwrap();
            let values = Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef;
            let batch = RecordBatch::try_from_iter([("n", values)]).unwrap();
            let bytes = parquet_bytes(&batch, &export.parquet).unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
            assert_eq!(reader.metadata().num_row_groups(), 2);
            assert_eq!(reader.metadata().row_group(0).num_rows(), 2);
            assert_eq!(reader.metadata().row_group(1).num_rows(), 1);

            let invalid = generation_history(&[VALUES, CSV, oversized, PARQUET_COPY, reset]);
            assert_eq!(explain_csv_export_56(&invalid, PARQUET_DDL).await, None);
            let valid =
                generation_history(&[VALUES, CSV, oversized, reset, PARQUET_COPY, oversized]);
            assert_eq!(explain_csv_export_56(&valid, PARQUET_DDL).await, Some(3));
        }

        #[tokio::test]
        async fn tree_exports_decode_typed_rows_in_original_setup_order() {
            let mut history =
                generation_history(&["SET datafusion.explain.format = \"tree\"", VALUES, CSV]);
            for ext in ["parquet", "json", "arrow"] {
                let copy = COPY.replace(".json", &format!(".{ext}"));
                let ddl = DDL
                    .replace("dst", &format!("dst_{ext}"))
                    .replace(".json", &format!(".{ext}"))
                    .replace("JSON", ext);
                history.extend(generation_history(&[&copy]));
                assert_eq!(
                    explain_csv_export_56(&history, &ddl).await,
                    Some(3),
                    "{ext}"
                );
                history.extend(generation_history(&[&ddl]));
                if ext == "parquet" {
                    history.extend(generation_history(&[
                        "CREATE TABLE snap AS SELECT * FROM src",
                    ]));
                }
            }
        }

        #[tokio::test]
        async fn only_bare_inferred_external_declarations_are_valid() {
            let history = generation_history(&[VALUES, CSV, COPY]);
            for invalid in [
                DDL.replace("dst", "SRC"),
                DDL.replace("dst", "db.dst"),
                DDL.replace("dst", "IF NOT EXISTS dst"),
                DDL.replace("dst", "dst (int_col INT PRIMARY KEY)"),
                DDL.replace("dst", "dst (int_col INT)"),
                DDL.replace("EXTERNAL", "UNBOUNDED EXTERNAL"),
                DDL.replace("JSON", "ARROW"),
                DDL.replace("LOCATION", "WITH ORDER (int_col ASC) LOCATION"),
                DDL.replace("demo/", "../"),
                DDL.replace("out.json", "other.json"),
                format!("{DDL} OPTIONS ('format.compression' 'gzip')"),
                format!("{DDL}; SELECT 1"),
            ] {
                assert_eq!(
                    explain_csv_export_56(&history, &invalid).await,
                    None,
                    "{invalid}"
                );
            }
        }

        #[tokio::test]
        async fn missing_ambiguous_or_modified_producers_cannot_certify_an_export() {
            for bad in [
                COPY.replace("src)", "missing)"),
                COPY.replace("src)", "src LIMIT 1)"),
                COPY.replace('*', "int_col"),
                COPY.replace("demo/", "../"),
                format!("{COPY} STORED AS PARQUET"),
                format!("{COPY} OPTIONS ('format.compression' 'gzip')"),
                format!("{COPY}; DROP TABLE src"),
            ] {
                let history = generation_history(&[VALUES, CSV, &bad]);
                assert_eq!(explain_csv_export_56(&history, DDL).await, None, "{bad}");
            }
            for history in [
                generation_history(&[CSV, COPY]),
                generation_history(&[VALUES, COPY, CSV]),
                generation_history(&[VALUES, CSV, COPY, COPY]),
                generation_history(&[VALUES, CSV, COPY, DDL, COPY]),
                generation_history(&[VALUES, CSV, "DROP TABLE src", COPY]),
                generation_history(&[VALUES, &CSV.replace("date_col DATE", "date_col INT"), COPY]),
            ] {
                assert_eq!(explain_csv_export_56(&history, DDL).await, None);
            }
            let mut history = generation_history(&[VALUES, CSV, COPY]);
            history[2].usable = false;
            assert_eq!(explain_csv_export_56(&history, DDL).await, None);
        }

        #[tokio::test]
        async fn validated_export_is_not_an_explain_input() {
            let script = format!(
                "query I\n{VALUES};\n----\n3\n\nstatement ok\n{CSV};\n\n\
                 query I\n{COPY};\n----\n3\n\nstatement ok\n{DDL};\n"
            );
            let records = sqllogictest::parse::<SltType>(&script).unwrap();
            let mut prefix = Prefix::new(&records).unwrap();
            for (sql, allowed) in [
                ("EXPLAIN SELECT * FROM src", true),
                ("EXPLAIN SELECT * FROM dst", false),
                ("EXPLAIN SELECT * FROM (SELECT * FROM dst) AS nested", false),
                ("EXPLAIN SELECT 1", true),
            ] {
                assert_eq!(
                    prefix.replay(&records, sql, None).await.is_some(),
                    allowed,
                    "{sql}"
                );
            }
        }

        #[test]
        fn json_cannot_infer_a_missing_nullable_column_from_the_source_schema() {
            let batch = RecordBatch::try_from_iter([
                ("id", arrow::array::new_null_array(&DataType::Int32, 1)),
                ("tag", arrow::array::new_null_array(&DataType::Utf8, 1)),
            ])
            .unwrap();
            assert!(round_trip("json", &batch, &Default::default()).is_none());
        }

        #[test]
        fn export_buffer_rejects_overflow_before_appending_bytes() {
            let mut buffer = Buffer::default();
            buffer.write_all(&[1]).unwrap();
            assert!(buffer.write_all(&vec![0; MAX_BYTES]).is_err());
            assert_eq!(buffer.0, [1]);
        }
    }
}
