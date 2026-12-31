// The native catalog stores dictionary text as its value type. Only EXPLAIN
// needs the original encoding for DataFusion's literal coercion.
fn explain_dictionary_values_56(
    setup: &[SlTBlock],
    name: &str,
    batch: &RecordBatch,
) -> Option<datafusion::sql::parser::Statement> {
    use datafusion::sql::parser::Statement as Df;

    let [prefix @ .., SlTBlock::TypedQuery { .. }] = setup else {
        return None;
    };
    // Cheap negative filter only: safe_text_dictionary requires this spelling.
    if !prefix.iter().any(
        |block| matches!(block, SlTBlock::Statement { sql, .. } if sql.contains("Dictionary(")),
    ) {
        return None;
    }

    let mut source = None;
    for block in prefix {
        let SlTBlock::Statement { sql, .. } = block else {
            return None;
        };
        // Require a declaration-only prefix. Even a write that leaves the
        // same rows, or a DROP followed by identical DDL, invalidates replay.
        let Statement::CreateTable(create) = parse_one(sql).ok()? else {
            return None;
        };
        if !ordinary_create_shape_supported(&create) {
            return None;
        }
        if !simple_relation_name(&create.name)?.eq_ignore_ascii_case(name) {
            continue;
        }
        if source.is_some() || !create.columns.is_empty() {
            return None;
        }
        let query = create.query?;
        let SetExpr::Values(values) = query.body.as_ref() else {
            return None;
        };
        if !bare_values_query(&query)
            || values_width(&query.body, sql).ok()? != batch.num_columns()
            || values.rows.len() != batch.num_rows()
            || !values
                .rows
                .iter()
                .all(|row| row.iter().all(safe_ctas_constant))
        {
            return None;
        }
        source = Some(Df::Statement(Box::new(Statement::Query(query))));
    }
    source
}

async fn explain_dictionary_batch_56(
    setup: &[SlTBlock],
    name: &str,
    batch: &datafusion::arrow::record_batch::RecordBatch,
) -> Result<Option<datafusion::arrow::record_batch::RecordBatch>, String> {
    use datafusion::{arrow::compute::cast, logical_expr::LogicalPlan};

    let Some(statement) = explain_dictionary_values_56(setup, name, batch) else {
        return Ok(None);
    };
    // Plan the checked VALUES AST, never the DDL, setup SQL or final query.
    let ctx = SessionContext::new();
    let plan = ctx
        .state()
        .statement_to_plan(statement)
        .await
        .map_err(|e| format!("EXPLAIN dictionary VALUES planning: {e}"))?;
    if !matches!(&plan, LogicalPlan::Values(_)) {
        return Ok(None);
    }
    let frame = ctx
        .execute_logical_plan(plan)
        .await
        .map_err(|e| e.to_string())?;
    let batches = frame.collect().await.map_err(|e| e.to_string())?;
    let [typed] = batches.as_slice() else {
        return Ok(None);
    };
    if typed.num_rows() != batch.num_rows() || typed.num_columns() != batch.num_columns() {
        return Ok(None);
    }

    // Validate every column in order, including null positions and duplicate
    // rows. A dictionary may have a valid key pointing at a null value.
    let mut retained = false;
    for (i, array) in typed.columns().iter().enumerate() {
        let adapted = batch.column(i);
        let original = typed.schema();
        let field = original.field(i);
        let decoded = match array.data_type() {
            DataType::Dictionary(_, value)
                if ctas_arrow_type(array.data_type()).is_some()
                    && value.as_ref() == adapted.data_type() =>
            {
                retained = true;
                cast(array, value).map_err(|e| e.to_string())?
            }
            DataType::Dictionary(_, _) => return Ok(None),
            _ => Arc::clone(array),
        };
        if field.clone().with_data_type(decoded.data_type().clone()) != *batch.schema().field(i)
            || decoded.to_data() != adapted.to_data()
        {
            return Ok(None);
        }
    }
    Ok(retained.then(|| typed.clone()))
}

#[tokio::test]
async fn explain_preserves_only_verified_dictionary_values_encoding() {
    let ddl = "CREATE TABLE t AS VALUES (arrow_cast('1', 'Dictionary(Int32, Utf8)')), (arrow_cast('2', 'Dictionary(Int32, Utf8)'))";
    let expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: vec![
            "logical_plan".into(),
            r#"01)Filter: t.column1 = Dictionary(Int32, Utf8("1"))"#.into(),
            "02)--TableScan: t projection=[column1]".into(),
            "physical_plan".into(),
            "01)FilterExec: column1@0 = 1".into(),
            "02)--DataSourceExec: partitions=1, partition_sizes=[1]".into(),
        ],
    };
    for condition in ["column1 = '1'", "'1' = column1"] {
        let sql = format!("EXPLAIN SELECT * FROM t WHERE {condition}");
        let (status, detail) = check_explain_56(
            &generation_history(&[ddl]),
            &sql,
            &expected,
            None,
            None,
            None,
        )
        .await;
        assert_eq!(status, "exact_text", "{detail}");
    }
    let table = |sql: &str| SlTBlock::Statement {
        header: "statement ok".into(),
        sql: sql.into(),
    };
    let batch = RecordBatch::try_from_iter([(
        "column1",
        Arc::new(datafusion::arrow::array::StringArray::from(vec!["2", "1"]))
            as datafusion::arrow::array::ArrayRef,
    )])
    .unwrap();
    for prefix in [
        vec![ddl],
        vec![ddl, ddl],
        vec![ddl, "INSERT INTO t VALUES ('1')"],
        vec!["CREATE TABLE t AS VALUES (arrow_cast(random(), 'Dictionary(Int32, Utf8)')), ('2')"],
    ] {
        let mut setup: Vec<_> = prefix.iter().map(|s| table(s)).collect();
        setup.push(SlTBlock::TypedQuery {
            header: "query TT".into(),
            sql: "SELECT * FROM t".into(),
            expected: vec![],
            raw_expected: vec![],
        });
        if prefix.len() != 1 || prefix[0] != ddl {
            assert!(explain_dictionary_values_56(&setup, "t", &batch).is_none());
        }
        assert!(
            explain_dictionary_batch_56(&setup, "t", &batch)
                .await
                .unwrap()
                .is_none()
        );
    }
}
