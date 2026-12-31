// EXPLAIN only. Never submit COPY, its target, or an arbitrary SELECT to a
// session. A table source is a single checked, in-memory VALUES generation.
mod explain_parquet_56 {
    use super::*;
    use arrow::compute::{SortColumn, SortOptions, lexsort_to_indices, take_record_batch};
    use datafusion::{
        parquet::{arrow::ArrowWriter, file::metadata::SortingColumn},
        sql::{
            parser::{CopyToSource, Statement as Df},
            sqlparser::ast::{OrderByExpr, OrderByKind, OrderBySort, TableFactor},
        },
    };

    // Match the whole query, not just a table name found somewhere in FROM.
    // Other SELECTs must pass the separate, closed literal projection grammar.
    fn scan(source: &CopyToSource) -> Result<Option<(String, &[OrderByExpr])>, String> {
        const INVALID: &str = "expected SELECT * FROM local_table [ORDER BY columns]";
        let query = match source {
            CopyToSource::Relation(name) => {
                return Ok(Some((simple_relation_name(name).ok_or(INVALID)?, &[])));
            }
            CopyToSource::Query(query) => query,
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            return Ok(None);
        };
        let Some(TableFactor::Table { name, .. }) = select.from.first().map(|t| &t.relation) else {
            return Ok(None);
        };
        let key = simple_relation_name(name).ok_or(INVALID)?;
        let Ok(Statement::Query(mut model)) = parse_one("SELECT * FROM input") else {
            return Err(INVALID.into());
        };
        let SetExpr::Select(plain) = model.body.as_mut() else {
            return Err(INVALID.into());
        };
        let TableFactor::Table { name: slot, .. } = &mut plain.from[0].relation else {
            return Err(INVALID.into());
        };
        slot.clone_from(name);
        model.order_by.clone_from(&query.order_by);
        if &model != query {
            return Err(INVALID.into());
        }
        let Some(order) = &query.order_by else {
            return Ok(Some((key, &[])));
        };
        let OrderByKind::Expressions(keys) = &order.kind else {
            return Err(INVALID.into());
        };
        if order.interpolate.is_some() || !(1..=16).contains(&keys.len()) {
            return Err(INVALID.into());
        }
        Ok(Some((key, keys)))
    }

    async fn typed_batch(statement: &Statement, name: &str) -> Result<RecordBatch, String> {
        const INVALID: &str = "expected bounded typed CREATE TABLE AS VALUES";
        let Statement::CreateTable(table) = statement else {
            return Err(INVALID.into());
        };
        let Some(SetExpr::Values(values)) = table.query.as_ref().map(|q| q.body.as_ref()) else {
            return Err(INVALID.into());
        };
        let rows = values.rows.len();
        if !(1..=64).contains(&rows)
            || !(1..=16).contains(&table.columns.len())
            || simple_relation_name(&table.name).as_deref() != Some(name)
            || !ordinary_create_shape_supported(table)
        {
            return Err(INVALID.into());
        }

        // Reuse the catalog's full literal/column checks and memory-only DDL
        // plan guard. Read post-coercion values, not the untyped VALUES rows.
        let ctx = SessionContext::new();
        let providers = explain_catalog_56::providers(
            vec![Df::Statement(Box::new(statement.clone()))],
            &[ctx.state().config().batch_size()],
        )
        .await?;
        let [(actual, provider)] = providers.as_slice() else {
            return Err(INVALID.into());
        };
        if actual != name {
            return Err(INVALID.into());
        }
        let batches = ctx
            .read_table(provider.clone())
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())?;
        if batches.iter().map(RecordBatch::num_rows).sum::<usize>() != rows {
            return Err("typed scratch row count mismatch".into());
        }
        decode_slt_rows(&batches, RowPurpose::Fixture)?;
        arrow::compute::concat_batches(&provider.schema(), &batches).map_err(|e| e.to_string())
    }

    fn ordered(
        batch: RecordBatch,
        order: &[OrderByExpr],
    ) -> Result<(RecordBatch, Option<Vec<SortingColumn>>), String> {
        if order.is_empty() {
            return Ok((batch, None));
        }
        let mut keys = Vec::new();
        let mut metadata = Vec::new();
        let mut seen = BTreeSet::new();
        for key in order {
            let Expr::Identifier(id) = &key.expr else {
                return Err("expected scratch COPY sort column".into());
            };
            let name = id.value.to_ascii_lowercase();
            if id.quote_style.is_some()
                || key.with_fill.is_some()
                || matches!(key.options.sort, Some(OrderBySort::Using(_)))
                || !seen.insert(name.clone())
            {
                return Err("unsupported scratch COPY ordering".into());
            }
            let index = batch.schema().index_of(&name).map_err(|e| e.to_string())?;
            let values = batch.column(index).clone();
            if values.null_count() > 0 && key.options.nulls_first.is_none() {
                return Err("nullable scratch COPY sort requires explicit NULL placement".into());
            }
            let descending = matches!(key.options.sort, Some(OrderBySort::Desc));
            // Default nulls_max; non-default SQL parser settings are rejected.
            let nulls_first = key.options.nulls_first.unwrap_or(descending);
            keys.push(SortColumn {
                values,
                options: Some(SortOptions {
                    descending,
                    nulls_first,
                }),
            });
            // Only flat scalar columns reach this path, so Arrow and Parquet
            // leaf indices agree. Never derive metadata from the reader DDL.
            metadata.push(SortingColumn {
                column_idx: index as i32,
                descending,
                nulls_first,
            });
        }
        let indices = lexsort_to_indices(&keys, None).map_err(|e| e.to_string())?;
        let sorted = take_record_batch(&batch, &indices).map_err(|e| e.to_string())?;
        Ok((sorted, Some(metadata)))
    }

    pub(super) async fn snapshot(
        source: &CopyToSource,
        locals: &BTreeMap<String, Option<Box<Statement>>>,
        ctx: &SessionContext,
    ) -> Result<Vec<u8>, String> {
        let state = ctx.state();
        let parquet = &state.config_options().execution.parquet;
        let Some((name, order)) = scan(source)? else {
            let CopyToSource::Query(query) = source else {
                return Err("expected literal COPY query".into());
            };
            if parquet.max_row_group_size
                != datafusion::common::config::ParquetOptions::default().max_row_group_size
            {
                return Err("unsupported literal COPY row group setting".into());
            }
            return explain_parquet_literal_56(&query.to_string()).await;
        };
        if !(1..=1_048_576).contains(&parquet.max_row_group_size) {
            return Err("unsupported scratch COPY row group size".into());
        }
        let statement = locals
            .get(&name)
            .and_then(Option::as_deref)
            .ok_or("missing or modified local scratch source")?;
        let (batch, sorting) = ordered(typed_batch(statement, &name).await?, order)?;
        let properties = parquet
            .into_writer_properties_builder()
            .map_err(|e| e.to_string())?
            .set_sorting_columns(sorting)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties))
            .map_err(|e| e.to_string())?;
        writer.write(&batch).map_err(|e| e.to_string())?;
        let bytes = writer.into_inner().map_err(|e| e.to_string())?;
        if bytes.len() > 1024 * 1024 {
            return Err("typed scratch Parquet byte limit".into());
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod explain_typed_parquet_tests_56 {
    use super::*;
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    const CREATE: &str = "CREATE TABLE sorted_data(id INT, value INT, name VARCHAR) AS VALUES \
        (3, 30, 'c'), (1, 10, 'a'), (2, 20, 'b')";
    const FILE: &str = "test_files/scratch/sort_pushdown/sorted_data.parquet";
    const COPY: &str = "COPY (SELECT * FROM sorted_data ORDER BY id ASC) \
        TO 'test_files/scratch/sort_pushdown/sorted_data.parquet'";
    const DDL: &str = "CREATE EXTERNAL TABLE sorted_parquet(id INT, value INT, name VARCHAR) \
        STORED AS PARQUET LOCATION 'test_files/scratch/sort_pushdown/sorted_data.parquet' \
        WITH ORDER (id ASC)";

    #[tokio::test]
    async fn typed_copy_sort_pushdown_uses_real_parquet_scan() {
        // DataFusion 56 sort_pushdown.slt, test 1.1. The expected rows are
        // supplied only to the existing exact-text comparator.
        let history = generation_history(&[
            "SET datafusion.execution.target_partitions = 4",
            "SET datafusion.execution.parquet.pushdown_filters = true",
            "SET datafusion.optimizer.enable_sort_pushdown = true",
            "CREATE TABLE sorted_data(id INT, value INT, name VARCHAR) AS VALUES \
            (1, 100, 'a'), (2, 200, 'b'), (3, 300, 'c'), (4, 400, 'd'), (5, 500, 'e'), \
            (6, 600, 'f'), (7, 700, 'g'), (8, 800, 'h'), (9, 900, 'i'), (10, 1000, 'j')",
            COPY,
            DDL,
        ]);
        let plan = r#"logical_plan
01)Sort: sorted_parquet.id DESC NULLS FIRST, fetch=3
02)--TableScan: sorted_parquet projection=[id, value, name]
physical_plan
01)SortExec: TopK(fetch=3), expr=[id@0 DESC], preserve_partitioning=[false]
02)--DataSourceExec: file_groups={1 group: [[WORKSPACE_ROOT/datafusion/sqllogictest/test_files/scratch/sort_pushdown/sorted_data.parquet]]}, projection=[id, value, name], file_type=parquet, predicate=DynamicFilter [ empty ], sort_order_for_reorder=[id@0 DESC], reverse_row_groups=true, dynamic_rg_pruning=eligible"#;
        let expected = QueryExpect::Results {
            types: vec![SltType('T'), SltType('T')],
            sort_mode: None,
            result_mode: None,
            label: None,
            results: plan.lines().map(String::from).collect(),
        };
        let sql = "EXPLAIN SELECT * FROM sorted_parquet ORDER BY id DESC LIMIT 3;";
        let (status, detail) = check_explain_56(&history, sql, &expected, None, None, None).await;
        assert_eq!(status, "exact_text", "{detail}");
        assert_eq!(detail["input_kind"], "fixture_provider");
    }

    #[tokio::test]
    async fn typed_copy_uses_sorted_snapshot_and_writer_settings_at_copy_time() {
        let history = generation_history(&[
            "SET datafusion.execution.target_partitions = 4",
            "SET datafusion.execution.parquet.pushdown_filters = true",
            "SET datafusion.optimizer.enable_sort_pushdown = true",
            CREATE,
            "SET datafusion.execution.parquet.max_row_group_size = 2",
            COPY,
            "RESET datafusion.execution.parquet.max_row_group_size",
            "INSERT INTO sorted_data VALUES (4, 40, 'd')",
            "DROP TABLE sorted_data",
            "CREATE TABLE sorted_data(id INT) AS VALUES (99)",
            DDL,
        ]);
        assert_eq!(
            explain_scratch_copy_rows_56(&history[..6]).await.unwrap(),
            3
        );
        let inputs = explain_scratch_inputs_56(&history, &[DDL.into()])
            .await
            .unwrap();
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(inputs[0].1[FILE].clone()))
                .unwrap();
        assert_eq!(reader.schema().field(0).data_type(), &DataType::Int32);
        assert_eq!(reader.metadata().num_row_groups(), 2);
        assert_eq!(reader.metadata().row_group(0).num_rows(), 2);
        for group in reader.metadata().row_groups() {
            let keys = group.sorting_columns().unwrap();
            assert_eq!(keys.len(), 1);
            assert_eq!(keys[0].column_idx, 0);
            assert!(!keys[0].descending);
            assert!(!keys[0].nulls_first);
        }
        let tables = pinned_explain_56::generated(inputs).await.unwrap();
        let ctx = SessionContext::new();
        let batches = ctx
            .read_table(tables[0].1.clone())
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            render_slt_rows(&read_slt_rows(&batches).unwrap()),
            ["1 10 a", "2 20 b", "3 30 c"]
        );
    }

    #[tokio::test]
    async fn typed_copy_multikey_order_preserves_duplicates_and_nulls() {
        let ddl = DDL.replace("id ASC", "name ASC NULLS LAST, id DESC");
        let copy = COPY.replace("id ASC", "name ASC NULLS LAST, id DESC");
        let history = generation_history(&[
            "CREATE TABLE sorted_data(id INT, value INT, name VARCHAR) AS VALUES \
             (4, 40, NULL), (1, 10, 'b'), (2, 20, 'a'), (2, 20, 'a'), (3, 30, 'b')",
            &copy,
            &ddl,
        ]);
        let inputs = explain_scratch_inputs_56(&history, &[ddl]).await.unwrap();
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(inputs[0].1[FILE].clone()))
                .unwrap();
        let keys = reader.metadata().row_group(0).sorting_columns().unwrap();
        assert_eq!(keys.len(), 2);
        assert_eq!(keys[0].column_idx, 2);
        assert!(!keys[0].nulls_first);
        assert_eq!(keys[1].column_idx, 0);
        assert!(keys[1].descending);
        let batches = reader
            .build()
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            render_slt_rows(&read_slt_rows(&batches).unwrap()),
            ["2 20 a", "2 20 a", "3 30 b", "1 10 b", "4 40 NULL"]
        );
        pinned_explain_56::generated(inputs).await.unwrap();
    }

    #[tokio::test]
    async fn typed_copy_metadata_follows_producer_not_external_order_claim() {
        for source in [
            "sorted_data",
            "(SELECT * FROM sorted_data ORDER BY id DESC)",
        ] {
            let copy = format!("COPY {source} TO '{FILE}'");
            let history = generation_history(&[CREATE, &copy, DDL]);
            let inputs = explain_scratch_inputs_56(&history, &[DDL.into()])
                .await
                .unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(
                inputs[0].1[FILE].clone(),
            ))
            .unwrap();
            let keys = reader.metadata().row_group(0).sorting_columns();
            if source == "sorted_data" {
                assert!(keys.is_none());
            } else {
                assert!(keys.unwrap()[0].descending);
            }
            assert!(pinned_explain_56::generated(inputs).await.is_err());
        }
    }

    #[tokio::test]
    async fn typed_copy_rejects_bad_generations_settings_and_writes_even_for_counts() {
        let unsafe_path = COPY.replace(FILE, "test_files/scratch/../other.parquet");
        let wrong_format = format!("{COPY} STORED AS CSV");
        let over_limit = format!(
            "CREATE TABLE sorted_data(id INT) AS VALUES {}",
            ["(1)"; 65].join(", ")
        );
        for statements in [
            vec![CREATE, COPY, COPY],
            vec![CREATE, COPY, DDL, COPY],
            vec![CREATE, &unsafe_path],
            vec![CREATE, &wrong_format],
            vec![CREATE, "INSERT INTO sorted_data VALUES (4, 40, 'd')", COPY],
            vec![CREATE, "DROP TABLE sorted_data", COPY],
            vec![
                "CREATE TABLE sorted_data(id INT) AS VALUES (random())",
                COPY,
            ],
            vec!["CREATE TABLE sorted_data(id INT) AS SELECT 1", COPY],
            vec!["CREATE TABLE sorted_data(id INT) AS VALUES (NULL)", COPY],
            vec![&over_limit, COPY],
            vec![
                "SET datafusion.sql_parser.enable_ident_normalization = false",
                CREATE,
                "RESET datafusion.sql_parser.enable_ident_normalization",
                COPY,
            ],
        ] {
            let history = generation_history(&statements);
            assert!(
                explain_scratch_copy_rows_56(&history).await.is_err(),
                "{statements:?}"
            );
        }
    }
}
