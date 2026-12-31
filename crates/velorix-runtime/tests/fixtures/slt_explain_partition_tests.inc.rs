// DataFusion 56 projection_pushdown.slt:631-678 (7.1). Only the SET varies.
async fn check_scratch_partition_sort_56(setting: &str) -> PlanCheck {
    let history = generation_history(&[
        setting,
        "COPY (SELECT 1 as id, {value: 100, label: 'alpha'} as s)\n\
         TO 'test_files/scratch/projection_pushdown/multi/part1.parquet'\n\
         STORED AS PARQUET;",
        "COPY (SELECT 2 as id, {value: 200, label: 'beta'} as s)\n\
         TO 'test_files/scratch/projection_pushdown/multi/part2.parquet'\n\
         STORED AS PARQUET;",
        "COPY (SELECT 3 as id, {value: 150, label: 'gamma'} as s)\n\
         TO 'test_files/scratch/projection_pushdown/multi/part3.parquet'\n\
         STORED AS PARQUET;",
        "COPY (SELECT 4 as id, {value: 300, label: 'delta'} as s)\n\
         TO 'test_files/scratch/projection_pushdown/multi/part4.parquet'\n\
         STORED AS PARQUET;",
        "COPY (SELECT 5 as id, {value: 250, label: 'epsilon'} as s)\n\
         TO 'test_files/scratch/projection_pushdown/multi/part5.parquet'\n\
         STORED AS PARQUET;",
        "CREATE EXTERNAL TABLE multi_struct STORED AS PARQUET\n\
         LOCATION 'test_files/scratch/projection_pushdown/multi/';",
    ]);
    let sql = "EXPLAIN SELECT id, s['value'] FROM multi_struct ORDER BY id;";
    let plan = r#"logical_plan
01)Sort: multi_struct.id ASC NULLS LAST
02)--Projection: multi_struct.id, get_field(multi_struct.s, Utf8("value"))
03)----TableScan: multi_struct projection=[id, s]
physical_plan
01)SortPreservingMergeExec: [id@0 ASC NULLS LAST]
02)--SortExec: expr=[id@0 ASC NULLS LAST], preserve_partitioning=[true]
03)----DataSourceExec: file_groups={3 groups: [[WORKSPACE_ROOT/datafusion/sqllogictest/test_files/scratch/projection_pushdown/multi/part1.parquet, WORKSPACE_ROOT/datafusion/sqllogictest/test_files/scratch/projection_pushdown/multi/part2.parquet], [WORKSPACE_ROOT/datafusion/sqllogictest/test_files/scratch/projection_pushdown/multi/part3.parquet, WORKSPACE_ROOT/datafusion/sqllogictest/test_files/scratch/projection_pushdown/multi/part4.parquet], [WORKSPACE_ROOT/datafusion/sqllogictest/test_files/scratch/projection_pushdown/multi/part5.parquet]]}, projection=[id, get_field(s@1, value) as multi_struct.s[value]], file_type=parquet, sort_order_for_reorder=[id@0 ASC NULLS LAST]"#;
    let expected = QueryExpect::Results {
        types: vec![SltType('T'), SltType('T')],
        sort_mode: None,
        result_mode: None,
        label: None,
        results: plan.lines().map(String::from).collect(),
    };
    check_explain_56(&history, sql, &expected, None, None, None).await
}

#[tokio::test]
async fn explain_scratch_parquet_five_files_four_partitions_matches_three_groups() {
    let (status, detail) =
        check_scratch_partition_sort_56("SET datafusion.execution.target_partitions = 4;").await;
    assert_eq!(status, "exact_text", "{detail}");
    assert_eq!(detail["input_kind"], "fixture_provider");
    assert_eq!(detail["partitions"], 4);
}

#[tokio::test]
async fn explain_scratch_parquet_single_partition_does_not_match_three_groups() {
    let (status, detail) =
        check_scratch_partition_sort_56("SET datafusion.execution.target_partitions = 1;").await;
    assert_eq!(status, "text_mismatch", "{detail}");
    assert_eq!(detail["input_kind"], "fixture_provider");
    assert_eq!(detail["partitions"], 1);
    assert_eq!(
        detail["actual"][5],
        "01)SortExec: expr=[id@0 ASC NULLS LAST], preserve_partitioning=[false]"
    );
    assert!(
        detail["actual"][6]
            .as_str()
            .unwrap()
            .starts_with("02)--DataSourceExec: file_groups={1 group: [["),
        "{detail}"
    );
}
