use super::*;

#[tokio::test]
async fn fixed_list_input_reaches_the_native_scalar_query() {
    let ddl = "CREATE TABLE items AS VALUES
        (arrow_cast(make_array(1, 2, 3), 'FixedSizeList(3, Int64)'), 1),
        (arrow_cast([3, 4, 5], 'FixedSizeList(3, Int64)'), 2),
        (arrow_cast([1, 2, 3], 'FixedSizeList(3, Int64)'), 1)";
    let query = "SELECT array_has(column1, column2) FROM items";
    let fixture = format!("statement ok\n{ddl}\n\nquery B rowsort\n{query}\n----\nfalse\ntrue\ntrue\n");
    let blocks = parse_slt(&fixture).unwrap();
    // The synchronous path has no original-DDL proof.
    assert!(adapt_blocks(&blocks).is_err());
    let case = adapt_blocks_with_native_ctas(&blocks).await.unwrap();
    assert_eq!(case.setup_sql, [ddl]);
    assert_eq!(case.query_sql, query);
    let table = &case.tables[0];
    assert_eq!(table.types[0].arrow_type(), DataType::new_list(DataType::Int64, true));
    assert_eq!(table.rows.len(), 3);
    assert_eq!(table.rows[0], table.rows[2]);
    let rows = execute_case(&case).await.unwrap();
    assert!(ctas_typed_bags_match(&rows, &case.expected));
}

#[tokio::test]
async fn unread_layout_and_duplicate_bag_are_both_proved() {
    let ddl = "CREATE TABLE items AS VALUES
        (1, arrow_cast([[1, NULL], []], 'LargeList(List(Int64))'), arrow_cast(['NULL', NULL], 'FixedSizeList(2, Utf8)')),
        (1, arrow_cast(NULL, 'LargeList(List(Int64))'), NULL)";
    let fixture = format!("statement ok\n{ddl}\n\nquery I\nSELECT column1 FROM items\n----\n1\n1\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap()).await.unwrap();
    let Statement::CreateTable(create) = parse_one(ddl).unwrap() else { panic!("CTAS") };
    let layouts = staged_list_layouts(&create.query.unwrap().body, ddl).unwrap();
    let settings = CtasSettings::default();
    let mut table = case.tables[0].clone();
    assert_eq!(table.rows[0][1].render(), "[[1, NULL], []]");
    assert_eq!(table.rows[1][1], SltValue::Null);
    let mut wrong = layouts.clone();
    wrong.insert(2, DataType::LargeList(Arc::new(Field::new("item", DataType::Utf8, true))));
    let err = verify_values_with_layouts(ddl, &settings, &table, None, &wrong).await.unwrap_err();
    assert!(err.reason.starts_with(CTAS_SCHEMA_MISMATCH), "{err:?}");
    let SltValue::List(items, _) = &mut table.rows[0][2] else { panic!("list") };
    items.swap(0, 1); // The display string alone cannot distinguish these.
    let err = verify_values_with_layouts(ddl, &settings, &table, None, &layouts).await.unwrap_err();
    assert!(ctas_adaptation_mismatch(&err.reason), "{err:?}");
}

#[tokio::test]
async fn typed_empty_and_null_arrays_remain_distinct() {
    let ddl = "CREATE TABLE items (id INT, xs BIGINT[]) AS VALUES
        (1, make_array(10)), (2, CAST(make_array() AS BIGINT[])), (3, NULL::BIGINT[])";
    let fixture = format!("statement ok\n{ddl}\n\nquery I\nSELECT id FROM items\n----\n1\n2\n3\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap()).await.unwrap();
    assert_eq!(render_slt_rows(&case.tables[0].rows), ["1 [10]", "2 []", "3 NULL"]);
}

#[tokio::test]
async fn list_layouts_do_not_authorize_other_expressions_or_lossy_shapes() {
    for values in [
        "(arrow_cast([1], 'FixedSizeList(2, Int64)'))",
        "(arrow_cast([1, 2], 'FixedSizeList(1, Int64)'))",
        "(arrow_cast(NULL, 'FixedSizeList(99999999, Int64)'))",
        "(arrow_cast([NULL], 'List(FixedSizeList(99999999, Int64))'))",
        "(arrow_cast([128], 'LargeList(Int8)'))",
        "(arrow_cast([1], 'LargeList(Int64)')), ([2])",
        "(arrow_cast([1], 'FixedSizeList(1, Int64)')), (arrow_cast([2, 3], 'FixedSizeList(2, Int64)'))",
        "(arrow_cast([random()], 'LargeList(Float64)'))",
        "(arrow_cast([hidden], 'LargeList(Int64)'))",
        "(arrow_cast(make_array((SELECT 1)), 'FixedSizeList(1, Int64)'))",
        "(arrow_cast(make_array(DISTINCT 1), 'LargeList(Int64)'))",
        "(arrow_cast([1], 'LargeList(Int64)') OVER ())",
        "(other.arrow_cast([1], 'LargeList(Int64)'))",
        "(CAST(make_array(random()) AS BIGINT[]))",
        "(TRY_CAST([1] AS BIGINT[]))",
    ] {
        let ddl = format!("CREATE TABLE items AS VALUES {values}");
        let fixture = format!("statement ok\n{ddl}\n\nquery I\nSELECT 1 FROM items\n----\n1\n");
        let blocks = parse_slt(&fixture).unwrap();
        let Err(error) = adapt_blocks_with_native_ctas(&blocks).await else {
            panic!("unexpectedly staged {ddl}")
        };
        assert!(error.reason.contains("unsafe CTAS VALUES"), "{ddl}: {error:?}");
    }
}
