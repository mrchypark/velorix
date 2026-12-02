use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use arrow::{
    array::{Array, ArrayRef, Int32Array, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use datafusion::{
    prelude::SessionContext,
    sql::sqlparser::{
        ast::{
            ColumnOption, Expr, GroupByExpr, SelectItem, SetExpr, Statement, UnaryOperator,
            Value as SqlValue,
        },
        dialect::GenericDialect,
        parser::Parser,
    },
};
use sqllogictest::{ColumnType, Record};
use velorix_core::{
    relation::{
        ArrowPhysicalTypeV1, RelationColumnV1, RelationOperationV1, RelationSemanticRoleV1,
        VelorixLogicalTypeV1, VelorixRelationCatalogV1, VelorixRelationSchemaV1,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
    },
    standing_program::{
        BuiltinRuntimeIdentity, EpochIdempotencyKey, NativeCodePolicy, RelationInputBatch,
        RelationInputEncodingV1, ScopedViewId, SnapshotPageRequest, StandingProgramIdentity,
        StandingProgramRuntime,
    },
    view_contract::{
        catalog_input_relation_schema, stable_bytes_hash, ColumnSchema, RelationSchema, SqlDataType,
    },
    view_plan::lower_supported_sql_to_logical_plan,
};
use velorix_runtime::materialized_view_runtime::{
    create_standing_runtime_with_logical_plan_and_catalogs,
    create_standing_runtime_with_logical_plan_and_catalogs_with_limits, restore_standing_runtime,
    restore_standing_runtime_with_limits, RuntimeResourceLimits, CRATE_NAME,
};

const FIXTURE: &str = include_str!("fixtures/datafusion_ddl_users.slt");

type DynError = Box<dyn std::error::Error + Send + Sync>;

type IntRows = Vec<Vec<i64>>;
type SltRows = Vec<Vec<SltValue>>;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum SltValue {
    Integer(i64),
    Text(String),
    Null,
}

impl SltValue {
    fn render(&self) -> String {
        match self {
            Self::Integer(value) => value.to_string(),
            Self::Text(value) if value.is_empty() => "(empty)".into(),
            Self::Text(value) => value.clone(),
            Self::Null => "NULL".into(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SltColumnType {
    Integer,
    Int32,
    Text,
}

#[derive(Clone, Debug)]
enum SlTBlock {
    Statement {
        header: String,
        sql: String,
    },
    Query {
        header: String,
        sql: String,
        expected: IntRows,
    },
    TypedQuery {
        header: String,
        sql: String,
        expected: SltRows,
        raw_expected: Vec<String>,
    },
    ExpectedError {
        header: String,
        sql: String,
        expected_message: String,
    },
    Blocked(AdapterBlocked),
}

#[derive(Clone, Debug)]
struct AdapterBlocked {
    sql: String,
    reason: String,
}

#[derive(Clone, Debug)]
struct IntTable {
    name: String,
    columns: Vec<String>,
    nullable: Vec<bool>,
    rows: IntRows,
}

#[derive(Clone, Debug)]
struct SltTable {
    name: String,
    columns: Vec<String>,
    types: Vec<SltColumnType>,
    nullable: Vec<bool>,
    rows: SltRows,
}

#[derive(Debug)]
struct AdaptedCase {
    table: SltTable,
    setup_sql: Vec<String>,
    query_sql: String,
    expected: SltRows,
    expected_raw: Vec<String>,
    expected_types: String,
    sort_mode: QuerySortMode,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum QuerySortMode {
    NoSort,
    RowSort,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct FixtureCounts {
    pass: usize,
    reject: usize,
    mismatch: usize,
    adapter_blocked: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FixtureOutcome {
    Pass,
    Reject,
    Mismatch,
    AdapterBlocked,
}

#[derive(Debug)]
struct FixtureRecord {
    outcome: FixtureOutcome,
    sql: String,
    detail: String,
    rows: Option<IntRows>,
    values: Option<SltRows>,
}

#[derive(Debug, Default)]
struct FixtureReport {
    counts: FixtureCounts,
    records: Vec<FixtureRecord>,
    query_block_count: Option<usize>,
    unclassified_query_headers: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct OfficialSltType(char);

impl ColumnType for OfficialSltType {
    fn from_char(value: char) -> Option<Self> {
        Some(Self(value))
    }

    fn to_char(&self) -> char {
        self.0
    }
}

#[tokio::test]
async fn fixed_public_slt_integer_table_and_select_match_official_rows() {
    let report = run_slt_fixture(FIXTURE).await;
    assert_eq!(report.counts.pass, 1);
    assert_eq!(report.counts.reject, 0);
    assert_eq!(report.counts.mismatch, 0);
    assert_eq!(report.counts.adapter_blocked, 0);
    assert_eq!(report.query_block_count, Some(1));
    println!(
        "OFFICIAL_SLT_COUNTS pass={} reject={} mismatch={} adapter_blocked={}",
        report.counts.pass,
        report.counts.reject,
        report.counts.mismatch,
        report.counts.adapter_blocked
    );
    assert_eq!(report.records[0].rows, Some(vec![vec![1, 2], vec![2, 3]]));
}

#[tokio::test]
#[ignore = "requires DATAFUSION_SLT_ROOT pointing at DataFusion 55.1.0 test_files"]
async fn external_slt_root_interface_runs_and_classifies_each_fixture() {
    let root = std::env::var_os("DATAFUSION_SLT_ROOT")
        .map(PathBuf::from)
        .expect("set DATAFUSION_SLT_ROOT before explicitly running the ignored suite test");
    let mut paths = Vec::new();
    collect_slt_paths(&root, &mut paths).unwrap();
    paths.sort();
    assert!(
        !paths.is_empty(),
        "DATAFUSION_SLT_ROOT contains no .slt files: {}",
        root.display()
    );
    let mut total = FixtureCounts::default();
    let mut total_query_blocks = Some(0_usize);
    let mut incomplete_files = 0;
    for path in &paths {
        let source = fs::read_to_string(path).unwrap();
        let official_records = sqllogictest::parse_file::<OfficialSltType>(path);
        let official_query_count = official_records.as_ref().ok().map(|records| {
            records
                .iter()
                .filter(|record| matches!(record, Record::Query { .. }))
                .count()
        });
        let mut report = if official_records.is_ok() {
            run_slt_fixture(&source).await
        } else {
            let mut report = FixtureReport {
                query_block_count: None,
                unclassified_query_headers: source
                    .lines()
                    .filter(|line| line.trim_start().starts_with("query "))
                    .count(),
                ..FixtureReport::default()
            };
            record_outcome(
                &mut report,
                FixtureOutcome::AdapterBlocked,
                source.clone(),
                "official SQLLogicTest parser failed; query_count=unknown".into(),
                None,
            );
            report
        };
        if let (Some(official), Some(adapter)) = (official_query_count, report.query_block_count) {
            if official != adapter {
                report.counts.mismatch += 1;
                report.records.push(FixtureRecord {
                    outcome: FixtureOutcome::Mismatch,
                    sql: source.clone(),
                    detail: format!(
                        "official parser found {official} query records; adapter parsed {adapter}"
                    ),
                    rows: None,
                    values: None,
                });
            }
        }
        total.pass += report.counts.pass;
        total.reject += report.counts.reject;
        total.mismatch += report.counts.mismatch;
        total.adapter_blocked += report.counts.adapter_blocked;
        if let Some(file_queries) = official_query_count {
            if let Some(total_queries) = total_query_blocks.as_mut() {
                *total_queries += file_queries;
            }
        } else {
            total_query_blocks = None;
            incomplete_files += 1;
        }
        println!(
            "SLT_FILE {} query_blocks={} unclassified_query_headers={} pass={} reject={} mismatch={} adapter_blocked={}",
            path.display(),
            official_query_count.map_or_else(|| "unknown".into(), |count| count.to_string()),
            report.unclassified_query_headers,
            report.counts.pass,
            report.counts.reject,
            report.counts.mismatch,
            report.counts.adapter_blocked
        );
        for record in report
            .records
            .iter()
            .filter(|record| record.outcome != FixtureOutcome::Pass)
        {
            println!(
                "SLT_CASE {:?} SQL={:?} detail={}",
                record.outcome, record.sql, record.detail
            );
        }
    }
    println!(
        "DATAFUSION_SLT_SUITE files={} query_blocks={} incomplete_files={} pass={} reject={} mismatch={} adapter_blocked={}",
        paths.len(),
        total_query_blocks.map_or_else(|| "unknown".into(), |count| count.to_string()),
        incomplete_files,
        total.pass,
        total.reject,
        total.mismatch,
        total.adapter_blocked
    );
    assert_suite_has_no_mismatches(total).unwrap();
}

fn assert_suite_has_no_mismatches(counts: FixtureCounts) -> Result<(), String> {
    if counts.mismatch == 0 {
        Ok(())
    } else {
        Err(format!(
            "SLT suite has {} result mismatches",
            counts.mismatch
        ))
    }
}

async fn run_slt_fixture(source: &str) -> FixtureReport {
    let mut report = FixtureReport::default();
    let blocks = match parse_slt(source) {
        Ok(blocks) => blocks,
        Err(blocked) => {
            report.query_block_count = None;
            report.unclassified_query_headers = source
                .lines()
                .filter(|line| line.trim_start().starts_with("query "))
                .count();
            let unclassified_query_headers = report.unclassified_query_headers;
            record_outcome(
                &mut report,
                FixtureOutcome::AdapterBlocked,
                source.to_string(),
                format!(
                    "{}; query_count=unknown; observed_query_headers={}",
                    blocked.reason, unclassified_query_headers
                ),
                None,
            );
            return report;
        }
    };
    report.query_block_count = Some(
        blocks
            .iter()
            .filter(|block| {
                matches!(block, SlTBlock::Query { .. } | SlTBlock::TypedQuery { .. })
                    || matches!(block, SlTBlock::ExpectedError { header, .. } if header.starts_with("query error"))
                    || matches!(block, SlTBlock::Blocked(blocked) if blocked.reason.starts_with("expected rows are outside the supported SQLLogicTest subset"))
            })
            .count(),
    );
    let mut setup = Vec::new();
    let mut setup_consumed_at_last_query = 0;
    let mut prerequisite_blocked = false;
    for block in blocks {
        match block {
            block @ SlTBlock::Statement { .. } => setup.push(block),
            block @ (SlTBlock::Query { .. } | SlTBlock::TypedQuery { .. }) => {
                let query_sql = slt_block_query_sql(&block).unwrap().to_string();
                setup_consumed_at_last_query = setup.len();
                if prerequisite_blocked {
                    record_outcome(
                        &mut report,
                        FixtureOutcome::AdapterBlocked,
                        query_sql,
                        "a previous setup directive was adapter_blocked".into(),
                        None,
                    );
                    continue;
                }
                let mut prefix = setup.clone();
                prefix.push(block);
                match adapt_blocks(&prefix) {
                    Err(blocked) => {
                        if blocked.sql != query_sql {
                            prerequisite_blocked = true;
                        }
                        record_outcome(
                            &mut report,
                            FixtureOutcome::AdapterBlocked,
                            query_sql,
                            format!(
                                "setup/adaptation failed at {:?}: {}",
                                blocked.sql, blocked.reason
                            ),
                            None,
                        );
                    }
                    Ok(case) => match execute_case(&case).await {
                        Ok(rows) => record_value_outcome(
                            &mut report,
                            FixtureOutcome::Pass,
                            case.query_sql,
                            "DataFusion and official expected rows matched".into(),
                            Some(rows),
                        ),
                        Err(error) => {
                            let detail = error.to_string();
                            let outcome = if detail.starts_with("ADMISSION_REJECT:") {
                                FixtureOutcome::Reject
                            } else if detail.starts_with("ORACLE_BLOCKED:")
                                || detail.starts_with("OUTPUT_BLOCKED:")
                            {
                                FixtureOutcome::AdapterBlocked
                            } else {
                                FixtureOutcome::Mismatch
                            };
                            record_outcome(&mut report, outcome, case.query_sql, detail, None);
                        }
                    },
                }
            }
            SlTBlock::ExpectedError {
                header,
                sql,
                expected_message,
            } => {
                let kind = if header.starts_with("query error") {
                    "query"
                } else {
                    "statement"
                };
                if kind == "query" {
                    setup_consumed_at_last_query = setup.len();
                }
                record_outcome(
                    &mut report,
                    FixtureOutcome::AdapterBlocked,
                    sql,
                    format!(
                        "expected {kind} error checking is outside the runtime adapter subset; expected fragment: {expected_message}"
                    ),
                    None,
                );
                if kind == "statement" {
                    prerequisite_blocked = true;
                }
            }
            SlTBlock::Blocked(blocked) => {
                let blocks_following_setup = !blocked
                    .reason
                    .starts_with("expected rows are outside the supported SQLLogicTest subset");
                record_outcome(
                    &mut report,
                    FixtureOutcome::AdapterBlocked,
                    blocked.sql,
                    blocked.reason,
                    None,
                );
                if blocks_following_setup {
                    prerequisite_blocked = true;
                }
            }
        }
    }
    for block in setup.into_iter().skip(setup_consumed_at_last_query) {
        if let SlTBlock::Statement { sql, .. } = block {
            record_outcome(
                &mut report,
                FixtureOutcome::AdapterBlocked,
                sql,
                "trailing statement has no following query to validate its effect".into(),
                None,
            );
        }
    }
    report
}

fn record_outcome(
    report: &mut FixtureReport,
    outcome: FixtureOutcome,
    sql: String,
    detail: String,
    rows: Option<IntRows>,
) {
    let values = rows.as_ref().map(|rows| {
        rows.iter()
            .map(|row| row.iter().copied().map(SltValue::Integer).collect())
            .collect()
    });
    record_value_outcome(report, outcome, sql, detail, values);
}

fn record_value_outcome(
    report: &mut FixtureReport,
    outcome: FixtureOutcome,
    sql: String,
    detail: String,
    values: Option<SltRows>,
) {
    match outcome {
        FixtureOutcome::Pass => report.counts.pass += 1,
        FixtureOutcome::Reject => report.counts.reject += 1,
        FixtureOutcome::Mismatch => report.counts.mismatch += 1,
        FixtureOutcome::AdapterBlocked => report.counts.adapter_blocked += 1,
    }
    report.records.push(FixtureRecord {
        outcome,
        sql,
        detail,
        rows: values.as_ref().and_then(|values| {
            values
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|value| match value {
                            SltValue::Integer(value) => Some(*value),
                            SltValue::Text(_) | SltValue::Null => None,
                        })
                        .collect::<Option<Vec<_>>>()
                })
                .collect::<Option<Vec<_>>>()
        }),
        values,
    });
}

fn slt_block_query_sql(block: &SlTBlock) -> Option<&str> {
    match block {
        SlTBlock::Query { sql, .. } | SlTBlock::TypedQuery { sql, .. } => Some(sql),
        _ => None,
    }
}

fn collect_slt_paths(root: &Path, output: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in fs::read_dir(root)? {
        let path = entry?.path();
        if path.is_dir() {
            collect_slt_paths(&path, output)?;
        } else if path.extension().is_some_and(|extension| extension == "slt") {
            output.push(path);
        }
    }
    Ok(())
}

async fn execute_case(case: &AdaptedCase) -> Result<SltRows, DynError> {
    let catalog = register_slt_relation(&case.table);
    let input_schema = catalog_input_relation_schema(&catalog)
        .map_err(|error| format!("RUNTIME_SETUP: {error}"))?;
    // The independent oracle runs each original setup statement and query
    // without rewriting their SQL text.
    let oracle = SessionContext::new();
    for sql in &case.setup_sql {
        oracle
            .sql(sql)
            .await
            .map_err(|error| format!("ORACLE_BLOCKED: setup {sql:?}: {error}"))?
            .collect()
            .await
            .map_err(|error| format!("ORACLE_BLOCKED: setup {sql:?}: {error}"))?;
    }
    let oracle_dataframe = oracle
        .sql(&case.query_sql)
        .await
        .map_err(|error| format!("ORACLE_BLOCKED: query {:?}: {error}", case.query_sql))?;
    validate_slt_output_types(
        &case.expected_types,
        &oracle_dataframe
            .schema()
            .fields()
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>(),
    )?;
    let output_schema =
        output_relation_schema(&input_schema, oracle_dataframe.schema(), &case.query_sql)
            .map_err(|error| format!("ORACLE_BLOCKED: output schema: {error}"))?;
    let oracle_batches = oracle_dataframe
        .collect()
        .await
        .map_err(|error| format!("ORACLE_BLOCKED: query {:?}: {error}", case.query_sql))?;
    let oracle_rows = read_slt_rows(&oracle_batches)
        .map_err(|error| format!("ORACLE_BLOCKED: result conversion: {error}"))?;
    if !output_schema.primary_key.is_empty() {
        let mut key_values = BTreeSet::new();
        if oracle_rows
            .iter()
            .any(|row| !key_values.insert(row[0].clone()))
        {
            return Err("ORACLE_BLOCKED: inferred output primary key is not unique".into());
        }
    }
    let plan = lower_supported_sql_to_logical_plan(
        &case.query_sql,
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .map_err(|error| format!("ADMISSION_REJECT: {error}"))?;
    let identity = standing_identity(&case.query_sql, &output_schema.relation_id);
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&catalog),
        plan,
        std::slice::from_ref(&input_schema),
        std::slice::from_ref(&output_schema),
    )
    .map_err(|error| format!("RUNTIME_SETUP: {error}"))?;
    let ingest = RelationInputBatch {
        encoding: RelationInputEncodingV1::SourceRelationV1,
        relation_id: catalog.relation_schema.relation_id.clone(),
        relation_version: catalog.relation_schema.relation_version.clone(),
        stream_id: "datafusion-slt-adapter".into(),
        partition_id: 0,
        schema_fingerprint: catalog.schema_fingerprint.to_string(),
        start_offset_inclusive: 0,
        end_offset_exclusive: case.table.rows.len() as u64,
        event_time_watermark: None,
        batches: vec![slt_source_batch(&case.table)],
    };
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("datafusion-slt-adapter-epoch-1").unwrap(),
            vec![ingest],
        )
        .map_err(|error| format!("RUNTIME_INGEST: {error}"))?;
    let actual_rows = snapshot_slt_rows(
        runtime.as_ref(),
        &identity,
        &identity.view_ids[0],
        &output_schema,
        &case.expected_types,
        1,
    )
    .map_err(|error| format!("RUNTIME_SNAPSHOT: {error}"))?;

    let actual_rows = apply_slt_sort_mode(actual_rows, case.sort_mode);
    let oracle_rows = apply_slt_sort_mode(oracle_rows, case.sort_mode);
    // Keep the upstream expected rows exactly as written. The SLT rowsort
    // directive orders returned values by their rendered text representation.
    let expected_rows = case.expected_raw.clone();
    let actual_rendered_rows = render_slt_rows(&actual_rows);
    if actual_rows != oracle_rows {
        return Err(
            format!("runtime/DataFusion mismatch: {actual_rows:?} vs {oracle_rows:?}").into(),
        );
    }
    if actual_rendered_rows != expected_rows {
        return Err(
            format!("runtime/SLT mismatch: {actual_rendered_rows:?} vs {expected_rows:?}").into(),
        );
    }
    Ok(actual_rows)
}

fn apply_sort_mode(mut rows: IntRows, sort_mode: QuerySortMode) -> IntRows {
    if sort_mode == QuerySortMode::RowSort {
        rows.sort_by_key(|row| row.iter().map(i64::to_string).collect::<Vec<_>>());
    }
    rows
}

fn apply_slt_sort_mode(mut rows: SltRows, sort_mode: QuerySortMode) -> SltRows {
    if sort_mode == QuerySortMode::RowSort {
        rows.sort_by_key(|row| row.iter().map(SltValue::render).collect::<Vec<_>>());
    }
    rows
}

fn render_slt_rows(rows: &SltRows) -> Vec<String> {
    rows.iter()
        .map(|row| {
            row.iter()
                .map(SltValue::render)
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

fn validate_slt_output_types(expected: &str, actual: &[DataType]) -> Result<(), DynError> {
    if expected.len() != actual.len() {
        return Err(format!(
            "SLT_TYPE_MISMATCH: expected {} output columns, DataFusion inferred {}",
            expected.len(),
            actual.len()
        )
        .into());
    }
    for (ordinal, (expected, actual)) in expected.chars().zip(actual).enumerate() {
        let matches = match expected {
            'I' => matches!(
                actual,
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
            ),
            'T' => matches!(
                actual,
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
            ),
            _ => false,
        };
        if !matches {
            return Err(format!(
                "SLT_TYPE_MISMATCH: column {} has SQLLogicTest type {expected} but Arrow type {actual}",
                ordinal + 1
            )
            .into());
        }
    }
    Ok(())
}

fn slt_rows(rows: &[&[i64]]) -> SltRows {
    rows.iter()
        .map(|row| row.iter().copied().map(SltValue::Integer).collect())
        .collect()
}

#[test]
fn unsupported_slt_sql_is_adapter_blocked_with_original_text() {
    let original = "DELETE FROM users WHERE column1 = 1;";
    let blocked = classify_statement(original).unwrap_err();
    assert_eq!(blocked.sql, original);
    assert!(blocked.reason.contains("CREATE TABLE or INSERT VALUES"));
    println!("adapter_blocked {} :: {}", blocked.reason, blocked.sql);

    let include = "include shared_setup.slt";
    let parsed = parse_slt(include).unwrap();
    let SlTBlock::Blocked(blocked) = &parsed[0] else {
        panic!("unsupported include was not classified adapter_blocked");
    };
    assert_eq!(blocked.sql, include);
}

#[tokio::test]
async fn insert_column_list_reorders_values_and_uses_table_view_identity() {
    let fixture = "statement ok\nCREATE TABLE accounts (column1 BIGINT NOT NULL, column2 BIGINT NOT NULL);\n\nstatement ok\nINSERT INTO accounts (column2, column1) VALUES (20, 10), (40, 30);\n\nquery II rowsort\nSELECT * FROM accounts;\n----\n10 20\n30 40\n";
    let blocks = parse_slt(fixture).unwrap();
    let case = adapt_blocks(&blocks).unwrap();
    assert_eq!(case.table.name, "accounts");
    assert_eq!(case.table.rows, slt_rows(&[&[10, 20], &[30, 40]]));
    assert_eq!(case.sort_mode, QuerySortMode::RowSort);
    assert_eq!(case.expected, slt_rows(&[&[10, 20], &[30, 40]]));
    assert_eq!(
        execute_case(&case).await.unwrap(),
        slt_rows(&[&[10, 20], &[30, 40]])
    );
}

#[tokio::test]
async fn source_weight_columns_are_preserved_without_internal_name_collision() {
    let fixture = "statement ok\nCREATE TABLE items (id BIGINT NOT NULL, _weight BIGINT NOT NULL, _weight_1 TEXT NOT NULL);\n\nstatement ok\nINSERT INTO items VALUES (1, 42, 'source'), (2, 7, 'other');\n\nquery IIT rowsort\nSELECT id, _weight, _weight_1 FROM items;\n----\n1 42 source\n2 7 other\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    let catalog = register_slt_relation(&case.table);
    assert_eq!(catalog.relation_schema.weight_column_id, "_weight_2");
    assert_eq!(
        slt_source_batch(&case.table).schema().field(3).name(),
        "_weight_2"
    );
    assert_eq!(execute_case(&case).await.unwrap(), case.table.rows);
}

#[test]
fn integer_input_preserves_arrow_types_nulls_duplicates_and_overflow() {
    let fixture = "statement ok\nCREATE TABLE items (id INTEGER, amount INTEGER);\n\nstatement ok\nINSERT INTO items VALUES (1, NULL), (1, -2147483648), (2, 2147483647);\n\nquery II rowsort\nSELECT * FROM items;\n----\n1 -2147483648\n1 NULL\n2 2147483647\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(
        case.table.types,
        vec![SltColumnType::Int32, SltColumnType::Int32]
    );
    let catalog = register_slt_relation(&case.table);
    assert!(catalog.relation_schema.primary_key_column_ids.is_empty());
    assert_eq!(
        catalog.relation_schema.columns[0].physical_arrow_type,
        ArrowPhysicalTypeV1::Int32
    );
    let batch = slt_source_batch(&case.table);
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Int32);
    assert_eq!(batch.schema().field(1).data_type(), &DataType::Int32);
    assert_eq!(
        slt_oracle_source_batch(&case.table)
            .schema()
            .field(1)
            .data_type(),
        &DataType::Int32
    );
    for value in ["2147483648", "-2147483649"] {
        let sql = format!("INSERT INTO items VALUES (1, {value})");
        let Statement::Insert(insert) = parse_one(&sql).unwrap() else {
            panic!("expected INSERT")
        };
        let error = values_from_set_expr(
            &insert.source.unwrap().body,
            &sql,
            &case.table.types,
            &case.table.nullable,
        )
        .unwrap_err();
        assert!(error.reason.contains("Int32 range"));
    }
}

#[tokio::test]
async fn integer_group_key_retracts_and_restores_with_bigint_sum() {
    let fixture = "statement ok\nCREATE TABLE items (id INTEGER NOT NULL, amount BIGINT NOT NULL);\n\nstatement ok\nINSERT INTO items VALUES (1, 10), (2, 20);\n\nquery II rowsort\nSELECT id, SUM(amount) AS total FROM items GROUP BY id;\n----\n1 10\n2 20\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    let catalog = register_slt_relation(&case.table);
    let input = catalog_input_relation_schema(&catalog).unwrap();
    let oracle = SessionContext::new();
    for sql in &case.setup_sql {
        oracle.sql(sql).await.unwrap().collect().await.unwrap();
    }
    let frame = oracle.sql(&case.query_sql).await.unwrap();
    let output = output_relation_schema(&input, frame.schema(), &case.query_sql).unwrap();
    let plan = lower_supported_sql_to_logical_plan(
        &case.query_sql,
        std::slice::from_ref(&catalog),
        &output,
    )
    .unwrap();
    let identity = standing_identity(&case.query_sql, &output.relation_id);
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&catalog),
        plan,
        &[input],
        std::slice::from_ref(&output),
    )
    .unwrap();
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("int32-insert").unwrap(),
            vec![slt_relation_delta(&catalog, &case.table, &[1, 1], 0, 2)],
        )
        .unwrap();
    let mut runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    let deleted = SltTable {
        rows: vec![case.table.rows[0].clone()],
        ..case.table.clone()
    };
    runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("int32-retract").unwrap(),
            vec![slt_relation_delta(&catalog, &deleted, &[-1], 2, 3)],
        )
        .unwrap();
    let rows = snapshot_slt_rows(
        runtime.as_ref(),
        &identity,
        &identity.view_ids[0],
        &output,
        "II",
        2,
    )
    .unwrap();
    assert_eq!(rows, slt_rows(&[&[2, 20]]));
}

#[tokio::test]
async fn ctas_values_infers_text_nulls_and_preserves_duplicate_bag_rows() {
    let fixture = "statement ok\nCREATE TABLE items AS VALUES (1, 'alpha', NULL), (1, 'alpha', NULL), (2, 'beta', 7);\n\nquery ITI rowsort\nSELECT * FROM items;\n----\n1 alpha NULL\n1 alpha NULL\n2 beta 7\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(
        case.table.types,
        vec![
            SltColumnType::Integer,
            SltColumnType::Text,
            SltColumnType::Integer
        ]
    );
    assert_eq!(case.table.nullable, vec![false, false, true]);
    assert!(register_slt_relation(&case.table)
        .relation_schema
        .primary_key_column_ids
        .is_empty());
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    assert_eq!(report.records[0].values, Some(case.table.rows));
}

#[tokio::test]
async fn ctas_values_supports_one_nullable_text_column() {
    let fixture = "statement ok\nCREATE TABLE labels AS VALUES ('alpha'), (NULL), ('beta');\n\nquery T rowsort\nSELECT column1 FROM labels;\n----\nNULL\nalpha\nbeta\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(case.table.types, vec![SltColumnType::Text]);
    assert_eq!(case.table.nullable, vec![true]);
    assert!(register_slt_relation(&case.table)
        .relation_schema
        .primary_key_column_ids
        .is_empty());
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
}

#[test]
fn ctas_values_rejects_ambiguous_or_mixed_types() {
    for sql in [
        "CREATE TABLE t AS VALUES (NULL), (NULL)",
        "CREATE TABLE t AS VALUES (1), ('one')",
    ] {
        let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
            panic!("expected CTAS")
        };
        assert!(infer_values_schema(&create.query.unwrap().body, sql).is_err());
    }
}

#[tokio::test]
async fn projected_non_key_values_remain_a_bag() {
    let fixture = "statement ok\nCREATE TABLE items AS VALUES (1, 'same'), (2, 'same');\n\nquery T rowsort\nSELECT column2 FROM items;\n----\nsame\nsame\n";
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
}

#[tokio::test]
async fn text_varchar_null_and_empty_rendering_match_datafusion_and_slt() {
    let fixture = "statement ok\nCREATE TABLE users (id BIGINT NOT NULL, label VARCHAR);\n\nstatement ok\nINSERT INTO users VALUES (1, 'alpha'), (2, NULL), (3, '');\n\nquery IT rowsort\nSELECT id, label FROM users WHERE label IS NOT NULL;\n----\n1 alpha\n3 (empty)\n\nquery IT rowsort\nSELECT id, label FROM users WHERE label IS NULL;\n----\n2 NULL\n";
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.query_block_count, Some(2));
    assert_eq!(report.counts.pass, 2);
    assert_eq!(report.counts.reject, 0);
    assert_eq!(report.counts.mismatch, 0);
    assert_eq!(report.counts.adapter_blocked, 0);
    assert_eq!(
        report.records[0].values,
        Some(vec![
            vec![SltValue::Integer(1), SltValue::Text("alpha".into())],
            vec![SltValue::Integer(3), SltValue::Text(String::new())],
        ])
    );
    assert_eq!(
        report.records[1].values,
        Some(vec![vec![SltValue::Integer(2), SltValue::Null]])
    );
    assert_eq!(
        parse_slt_expected_rows("T", &["(empty)".into(), "NULL".into()]).unwrap(),
        vec![vec![SltValue::Text(String::new())], vec![SltValue::Null]]
    );
}

#[tokio::test]
async fn lowercase_null_text_expectation_is_not_coerced_to_sql_null() {
    let literal_text = "statement ok\nCREATE TABLE users (id BIGINT NOT NULL, label TEXT);\n\nstatement ok\nINSERT INTO users VALUES (1, 'null');\n\nquery IT nosort\nSELECT id, label FROM users;\n----\n1 null\n";
    let blocks = parse_slt(literal_text).unwrap();
    let SlTBlock::TypedQuery { raw_expected, .. } = blocks.last().unwrap() else {
        panic!("parsed query must retain the original expected row");
    };
    assert_eq!(raw_expected, &["1 null"]);
    let literal_report = run_slt_fixture(literal_text).await;
    assert_eq!(literal_report.counts.pass, 1);
    assert_eq!(
        literal_report.records[0].values,
        Some(vec![vec![
            SltValue::Integer(1),
            SltValue::Text("null".into())
        ]])
    );

    let sql_null = "statement ok\nCREATE TABLE users (id BIGINT NOT NULL, label TEXT);\n\nstatement ok\nINSERT INTO users VALUES (1, NULL);\n\nquery IT nosort\nSELECT id, label FROM users;\n----\n1 null\n";
    let null_report = run_slt_fixture(sql_null).await;
    assert_eq!(null_report.counts.pass, 0);
    assert_eq!(null_report.counts.mismatch, 1);
    assert!(null_report.records[0]
        .detail
        .contains("runtime/SLT mismatch"));
    assert_eq!(
        parse_slt_expected_rows("IT", &["1 null".into()]).unwrap(),
        vec![vec![SltValue::Integer(1), SltValue::Text("null".into())]]
    );
}

#[tokio::test]
async fn slt_query_type_code_must_match_inferred_output_even_for_empty_results() {
    let text_as_integer = "statement ok\nCREATE TABLE users (id BIGINT NOT NULL, label TEXT);\n\nstatement ok\nINSERT INTO users VALUES (1, '1');\n\nquery I nosort\nSELECT label FROM users;\n----\n1\n";
    let report = run_slt_fixture(text_as_integer).await;
    assert_eq!(report.counts.pass, 0);
    assert_eq!(report.counts.mismatch, 1);
    assert!(report.records[0].detail.contains("SLT_TYPE_MISMATCH"));

    let integer_as_text_empty = "statement ok\nCREATE TABLE users (id BIGINT NOT NULL, label TEXT);\n\nstatement ok\nINSERT INTO users VALUES (1, 'one');\n\nquery T rowsort\nSELECT id FROM users WHERE id < 0;\n----\n";
    let report = run_slt_fixture(integer_as_text_empty).await;
    assert_eq!(report.counts.pass, 0);
    assert_eq!(report.counts.mismatch, 1);
    assert!(report.records[0].detail.contains("SLT_TYPE_MISMATCH"));

    let legacy_untyped = [
        SlTBlock::Statement {
            header: "statement ok".into(),
            sql: "CREATE TABLE users (id BIGINT NOT NULL, label TEXT);".into(),
        },
        SlTBlock::Statement {
            header: "statement ok".into(),
            sql: "INSERT INTO users VALUES (1, '1');".into(),
        },
        SlTBlock::Query {
            header: "query T nosort".into(),
            sql: "SELECT label FROM users;".into(),
            expected: vec![vec![1]],
        },
    ];
    assert!(adapt_blocks(&legacy_untyped)
        .unwrap_err()
        .reason
        .contains("expected cell value does not match"));
}

#[tokio::test]
async fn mixed_type_insert_reordering_validates_each_value_against_its_named_column() {
    let reordered = "statement ok\nCREATE TABLE users (id BIGINT NOT NULL, label VARCHAR);\n\nstatement ok\nINSERT INTO users (label, id) VALUES ('alpha', 1), (NULL, 2);\n\nquery IT rowsort\nSELECT id, label FROM users;\n----\n1 alpha\n2 NULL\n";
    let report = run_slt_fixture(reordered).await;
    assert_eq!(report.counts.pass, 1);
    assert_eq!(report.counts.adapter_blocked, 0);
    assert_eq!(
        report.records[0].values,
        Some(vec![
            vec![SltValue::Integer(1), SltValue::Text("alpha".into())],
            vec![SltValue::Integer(2), SltValue::Null],
        ])
    );

    let wrong_types = "statement ok\nCREATE TABLE users (id BIGINT NOT NULL, label VARCHAR);\n\nstatement ok\nINSERT INTO users (label, id) VALUES (1, 'alpha');\n\nquery IT rowsort\nSELECT id, label FROM users;\n----\n1 alpha\n";
    let blocked = adapt_blocks(&parse_slt(wrong_types).unwrap()).unwrap_err();
    assert!(blocked
        .reason
        .contains("does not match the declared column type"));
}

#[tokio::test]
async fn text_and_nullable_ctas_match_datafusion() {
    let fixture = "statement ok\nCREATE TABLE users AS VALUES (1, 'alpha'), (2, NULL);\n\nquery IT rowsort\nSELECT * FROM users;\n----\n1 alpha\n2 NULL\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(
        case.table.types,
        vec![SltColumnType::Integer, SltColumnType::Text]
    );
    assert_eq!(case.table.nullable, vec![false, true]);
    assert_eq!(execute_case(&case).await.unwrap(), case.table.rows);
}

#[test]
fn all_null_ctas_column_is_explicitly_adapter_blocked() {
    let sql = "CREATE TABLE users AS VALUES (1, NULL);";
    let blocked = adapt_blocks(&[
        SlTBlock::Statement {
            header: "statement ok".into(),
            sql: sql.into(),
        },
        SlTBlock::Query {
            header: "query IT rowsort".into(),
            sql: "SELECT * FROM users;".into(),
            expected: Vec::new(),
        },
    ])
    .unwrap_err();
    assert_eq!(blocked.sql, sql);
    assert!(blocked.reason.contains("all-NULL VALUES column"));
}

#[tokio::test]
async fn nullable_text_insert_update_retraction_and_checkpoint_match_datafusion() {
    let sql = "SELECT id, label FROM users";
    let mut source = SltTable {
        name: "users".into(),
        columns: vec!["id".into(), "label".into()],
        types: vec![SltColumnType::Integer, SltColumnType::Text],
        nullable: vec![false, true],
        rows: vec![
            vec![SltValue::Integer(1), SltValue::Text("alpha".into())],
            vec![SltValue::Integer(2), SltValue::Null],
        ],
    };
    let catalog = register_slt_relation(&source);
    let input_schema = catalog_input_relation_schema(&catalog).unwrap();
    let oracle = SessionContext::new();
    oracle
        .register_batch("users", slt_oracle_source_batch(&source))
        .unwrap();
    let oracle_query = oracle.sql(sql).await.unwrap();
    let output_schema = output_relation_schema(&input_schema, oracle_query.schema(), sql).unwrap();
    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();
    let identity = standing_identity(sql, &output_schema.relation_id);
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&catalog),
        plan,
        std::slice::from_ref(&input_schema),
        std::slice::from_ref(&output_schema),
    )
    .unwrap();
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("slt-text-insert-epoch-1").unwrap(),
            vec![slt_relation_delta(&catalog, &source, &[1, 1], 0, 2)],
        )
        .unwrap();
    assert_eq!(
        snapshot_slt_rows(
            runtime.as_ref(),
            &identity,
            &identity.view_ids[0],
            &output_schema,
            "IT",
            1
        )
        .unwrap(),
        datafusion_slt_query_rows(&source, sql).await
    );

    let update = SltTable {
        name: "users".into(),
        columns: source.columns.clone(),
        types: source.types.clone(),
        nullable: source.nullable.clone(),
        rows: vec![
            vec![SltValue::Integer(1), SltValue::Text("alpha".into())],
            vec![SltValue::Integer(1), SltValue::Text("beta".into())],
            vec![SltValue::Integer(3), SltValue::Text(String::new())],
        ],
    };
    runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("slt-text-update-epoch-2").unwrap(),
            vec![slt_relation_delta(&catalog, &update, &[-1, 1, 1], 2, 5)],
        )
        .unwrap();
    source.rows = vec![
        vec![SltValue::Integer(1), SltValue::Text("beta".into())],
        vec![SltValue::Integer(2), SltValue::Null],
        vec![SltValue::Integer(3), SltValue::Text(String::new())],
    ];
    assert_eq!(
        snapshot_slt_rows(
            runtime.as_ref(),
            &identity,
            &identity.view_ids[0],
            &output_schema,
            "IT",
            2
        )
        .unwrap(),
        datafusion_slt_query_rows(&source, sql).await
    );
    let checkpoint = runtime.checkpoint().unwrap();
    let mut restored = restore_standing_runtime(checkpoint).unwrap();

    let retract = SltTable {
        name: source.name.clone(),
        columns: source.columns.clone(),
        types: source.types.clone(),
        nullable: source.nullable.clone(),
        rows: vec![vec![SltValue::Integer(1), SltValue::Text("beta".into())]],
    };
    restored
        .apply_changes(
            3,
            EpochIdempotencyKey::new("slt-text-retract-epoch-3").unwrap(),
            vec![slt_relation_delta(&catalog, &retract, &[-1], 5, 6)],
        )
        .unwrap();
    source.rows.retain(|row| row[0] != SltValue::Integer(1));
    assert_eq!(
        snapshot_slt_rows(
            restored.as_ref(),
            &identity,
            &identity.view_ids[0],
            &output_schema,
            "IT",
            3
        )
        .unwrap(),
        datafusion_slt_query_rows(&source, sql).await
    );
}

#[tokio::test]
async fn sequential_queries_observe_only_prior_setup_and_inserts() {
    let fixture = "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n\nstatement ok\nINSERT INTO users VALUES (2,3);\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n2 3\n";
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 2);
    assert_eq!(report.counts.reject, 0);
    assert_eq!(report.counts.mismatch, 0);
    assert_eq!(report.counts.adapter_blocked, 0);
    assert_eq!(report.query_block_count, Some(2));
    assert_eq!(report.records[0].rows, Some(vec![vec![1, 2]]));
    assert_eq!(report.records[1].rows, Some(vec![vec![1, 2], vec![2, 3]]));
}

#[tokio::test]
async fn expected_errors_nulls_and_non_integer_types_are_blocked_with_source_sql() {
    let expected_error = "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery error invalid\nSELECT * FROM missing_table;\n";
    let error_report = run_slt_fixture(expected_error).await;
    assert_eq!(error_report.counts.adapter_blocked, 1);
    assert_eq!(error_report.query_block_count, Some(1));
    assert_eq!(error_report.records[0].sql, "SELECT * FROM missing_table;");
    assert!(error_report.records[0]
        .detail
        .contains("expected fragment: invalid"));

    let expected_statement_error =
        "statement error already exists\nCREATE TABLE users AS VALUES(3,4);\n";
    let statement_error_report = run_slt_fixture(expected_statement_error).await;
    assert_eq!(statement_error_report.counts.adapter_blocked, 1);
    assert_eq!(
        statement_error_report.records[0].sql,
        "CREATE TABLE users AS VALUES(3,4);"
    );
    assert!(statement_error_report.records[0]
        .detail
        .contains("expected fragment: already exists"));

    let null_fixture = "statement ok\nCREATE TABLE users (column1 BIGINT NOT NULL, column2 BIGINT NOT NULL);\n\nstatement ok\nINSERT INTO users VALUES (1, NULL), (2, 3);\n\nquery II rowsort\nSELECT * FROM users WHERE column2 IS NOT NULL;\n----\n2 3\n";
    let null_report = run_slt_fixture(null_fixture).await;
    assert!(null_report.counts.adapter_blocked >= 1);
    assert!(null_report.records.iter().any(|record| {
        record.sql == "SELECT * FROM users WHERE column2 IS NOT NULL;"
            && record
                .detail
                .contains("INSERT INTO users VALUES (1, NULL), (2, 3);")
    }));

    let text_type = "statement ok\nCREATE TABLE users (column1 BIGINT NOT NULL, column2 BOOLEAN NOT NULL);\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n";
    let type_report = run_slt_fixture(text_type).await;
    assert!(type_report.counts.adapter_blocked >= 1);
    assert!(type_report.records.iter().any(|record| {
        record.sql == "SELECT * FROM users;" && record.detail.contains("CREATE TABLE users")
    }));

    let narrow_integer = "statement ok\nCREATE TABLE users (column1 INTEGER NOT NULL, column2 INTEGER NOT NULL);\n\nstatement ok\nINSERT INTO users VALUES (1, 2);\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n";
    let narrow_report = run_slt_fixture(narrow_integer).await;
    assert_eq!(
        narrow_report.counts.reject, 1,
        "{:?}",
        narrow_report.records
    );
    assert!(narrow_report.records[0]
        .detail
        .starts_with("ADMISSION_REJECT:"));
}

#[test]
fn oracle_text_arrow_representations_preserve_values_and_nulls() {
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![Some("alpha"), None, Some("")])),
        Arc::new(arrow::array::StringViewArray::from(vec![
            Some("alpha"),
            None,
            Some(""),
        ])),
        Arc::new(arrow::array::LargeStringArray::from(vec![
            Some("alpha"),
            None,
            Some(""),
        ])),
    ];
    for array in arrays {
        validate_slt_output_types("T", &[array.data_type().clone()]).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "label",
            array.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
        assert_eq!(
            read_slt_rows(&[batch]).unwrap(),
            vec![
                vec![SltValue::Text("alpha".into())],
                vec![SltValue::Null],
                vec![SltValue::Text(String::new())],
            ]
        );
    }
}

#[tokio::test]
async fn integer_filter_projection_and_group_aggregates_use_inferred_output_schema() {
    let fixture = "statement ok\nCREATE TABLE users AS VALUES(1,10),(2,10),(3,20);\n\nquery II rowsort\nSELECT column1, column2 + 1 AS adjusted FROM users WHERE column2 >= 10;\n----\n1 11\n2 11\n3 21\n\nquery III rowsort\nSELECT column2, SUM(column1) AS total, COUNT(*) AS n FROM users GROUP BY column2;\n----\n10 3 2\n20 3 1\n";
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.query_block_count, Some(2));
    assert_eq!(report.counts.pass, 2, "{:?}", report.records);
    assert_eq!(report.counts.mismatch, 0, "{:?}", report.records);
    assert_eq!(
        report.records[0].rows,
        Some(vec![vec![1, 11], vec![2, 11], vec![3, 21]])
    );
    assert_eq!(
        report.records[1].rows,
        Some(vec![vec![10, 3, 2], vec![20, 3, 1]])
    );
}

#[tokio::test]
async fn grouped_scalar_projection_preserves_duplicate_bag_rows() {
    let setup_sql = "CREATE TABLE foo AS VALUES (1,2),(2,1);";
    let query_sql = "select column1 + column2 from foo group by column1, column2";
    let oracle = SessionContext::new();
    oracle
        .sql(setup_sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let dataframe = oracle.sql(query_sql).await.unwrap();
    let oracle_rows = read_int_rows(&dataframe.clone().collect().await.unwrap()).unwrap();
    assert_eq!(oracle_rows, vec![vec![3], vec![3]]);

    let fixture =
        format!("statement ok\n{setup_sql}\n\nquery I rowsort\n{query_sql};\n----\n3\n3\n");
    let report = run_slt_fixture(&fixture).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    assert_eq!(report.counts.adapter_blocked, 0, "{:?}", report.records);
    assert_eq!(report.records[0].rows, Some(vec![vec![3], vec![3]]));
}

#[tokio::test]
async fn grouped_projection_tracks_retractions_pagination_and_checkpoint_restore() {
    let sql = "select column1 + column2 AS column1 from foo group by column1, column2";
    let mut source = IntTable {
        name: "foo".into(),
        columns: vec!["column1".into(), "column2".into()],
        nullable: vec![false, false],
        rows: vec![vec![1, 2], vec![2, 1]],
    };
    let catalog = register_integer_relation(&source);
    let input_schema = catalog_input_relation_schema(&catalog).unwrap();
    let oracle = SessionContext::new();
    oracle
        .register_batch("foo", oracle_source_batch(&source))
        .unwrap();
    let oracle_query = oracle.sql(sql).await.unwrap();
    let output_schema = output_relation_schema(&input_schema, oracle_query.schema(), sql).unwrap();
    assert!(output_schema.primary_key.is_empty());
    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();
    let identity = standing_identity(sql, &output_schema.relation_id);
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&catalog),
        plan,
        std::slice::from_ref(&input_schema),
        std::slice::from_ref(&output_schema),
    )
    .unwrap();

    let initial_rows = datafusion_group_oracle(&source.rows).await;
    assert_eq!(initial_rows, vec![vec![3], vec![3]]);
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("grouped-projection-epoch-1").unwrap(),
            vec![relation_delta(&catalog, &source, &[1, 1], 0, 2)],
        )
        .unwrap();
    assert_eq!(
        apply_sort_mode(
            snapshot_rows(
                runtime.as_ref(),
                &identity,
                &identity.view_ids[0],
                &output_schema,
                1
            )
            .unwrap(),
            QuerySortMode::RowSort,
        ),
        apply_sort_mode(initial_rows.clone(), QuerySortMode::RowSort)
    );

    let inserted = vec![vec![3, 3]];
    let insert_delta = IntTable {
        rows: inserted.clone(),
        ..source.clone()
    };
    runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("grouped-projection-epoch-2").unwrap(),
            vec![relation_delta(&catalog, &insert_delta, &[1], 2, 3)],
        )
        .unwrap();
    source.rows.extend(inserted);

    let update_delta = IntTable {
        rows: vec![vec![3, 3], vec![4, 2]],
        ..source.clone()
    };
    let updated = runtime
        .apply_changes(
            3,
            EpochIdempotencyKey::new("grouped-projection-epoch-3").unwrap(),
            vec![relation_delta(&catalog, &update_delta, &[-1, 1], 3, 5)],
        )
        .unwrap();
    source.rows.retain(|row| row != &[3, 3]);
    source.rows.push(vec![4, 2]);
    let update_records = updated.output_deltas[0].delta.net_rows().unwrap();
    assert_eq!(
        update_records.len(),
        2,
        "same visible result still retracts and inserts by group identity"
    );
    assert_eq!(
        update_records
            .iter()
            .map(|row| row.weight)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([-1, 1])
    );
    let after_update_oracle = datafusion_group_oracle(&source.rows).await;
    assert_eq!(
        apply_sort_mode(after_update_oracle.clone(), QuerySortMode::RowSort),
        vec![vec![3], vec![3], vec![6]]
    );

    let page_one = runtime
        .materialized_view_page(
            ScopedViewId {
                tenant_id: identity.tenant_id.clone(),
                program_id: identity.program_id.clone(),
                view_id: identity.view_ids[0].clone(),
            },
            SnapshotPageRequest {
                committed_epoch: Some(3),
                page_token: None,
                max_rows: Some(1),
            },
        )
        .unwrap();
    assert_eq!(read_int_rows(&page_one.batches).unwrap().len(), 1);
    let token = page_one.next_page_token.clone().unwrap();
    let page_two = runtime
        .materialized_view_page(
            ScopedViewId {
                tenant_id: identity.tenant_id.clone(),
                program_id: identity.program_id.clone(),
                view_id: identity.view_ids[0].clone(),
            },
            SnapshotPageRequest {
                committed_epoch: Some(3),
                page_token: Some(token),
                max_rows: Some(1),
            },
        )
        .unwrap();
    assert_eq!(read_int_rows(&page_two.batches).unwrap().len(), 1);

    let checkpoint = runtime.checkpoint().unwrap();
    let mut restored = restore_standing_runtime(checkpoint).unwrap();
    assert_eq!(
        apply_sort_mode(
            snapshot_rows(
                restored.as_ref(),
                &identity,
                &identity.view_ids[0],
                &output_schema,
                3
            )
            .unwrap(),
            QuerySortMode::RowSort,
        ),
        apply_sort_mode(after_update_oracle, QuerySortMode::RowSort)
    );

    let retract_one = IntTable {
        rows: vec![vec![1, 2]],
        ..source.clone()
    };
    restored
        .apply_changes(
            4,
            EpochIdempotencyKey::new("grouped-projection-epoch-4").unwrap(),
            vec![relation_delta(&catalog, &retract_one, &[-1], 5, 6)],
        )
        .unwrap();
    source.rows.retain(|row| row != &[1, 2]);
    assert_eq!(
        apply_sort_mode(
            snapshot_rows(
                restored.as_ref(),
                &identity,
                &identity.view_ids[0],
                &output_schema,
                4
            )
            .unwrap(),
            QuerySortMode::RowSort,
        ),
        apply_sort_mode(
            datafusion_group_oracle(&source.rows).await,
            QuerySortMode::RowSort
        )
    );

    let retract_two = IntTable {
        rows: vec![vec![2, 1]],
        ..source.clone()
    };
    restored
        .apply_changes(
            5,
            EpochIdempotencyKey::new("grouped-projection-epoch-5").unwrap(),
            vec![relation_delta(&catalog, &retract_two, &[-1], 6, 7)],
        )
        .unwrap();
    source.rows.retain(|row| row != &[2, 1]);
    assert_eq!(
        apply_sort_mode(
            snapshot_rows(
                restored.as_ref(),
                &identity,
                &identity.view_ids[0],
                &output_schema,
                5
            )
            .unwrap(),
            QuerySortMode::RowSort,
        ),
        apply_sort_mode(
            datafusion_group_oracle(&source.rows).await,
            QuerySortMode::RowSort
        )
    );
}

#[tokio::test]
async fn grouped_checkpoint_restore_applies_expansion_budget_per_retained_row() {
    let sql = "select column1 + column2 AS column1 from foo group by column1, column2";
    let source = IntTable {
        name: "foo".into(),
        columns: vec!["column1".into(), "column2".into()],
        nullable: vec![false, false],
        rows: vec![vec![1, 2], vec![4, 5]],
    };
    let catalog = register_integer_relation(&source);
    let input_schema = catalog_input_relation_schema(&catalog).unwrap();
    let oracle = SessionContext::new();
    oracle
        .register_batch("foo", oracle_source_batch(&source))
        .unwrap();
    let dataframe = oracle.sql(sql).await.unwrap();
    let output_schema = output_relation_schema(&input_schema, dataframe.schema(), sql).unwrap();
    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();
    let identity = standing_identity(sql, &output_schema.relation_id);
    let limits = RuntimeResourceLimits {
        max_expansion_rows: 1,
        ..RuntimeResourceLimits::default()
    };
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs_with_limits(
        &identity,
        std::slice::from_ref(&catalog),
        plan,
        std::slice::from_ref(&input_schema),
        std::slice::from_ref(&output_schema),
        limits,
    )
    .unwrap();
    for (epoch, row, offset) in [(1, vec![1, 2], (0, 1)), (2, vec![4, 5], (1, 2))] {
        let batch_table = IntTable {
            rows: vec![row],
            ..source.clone()
        };
        runtime
            .apply_changes(
                epoch,
                EpochIdempotencyKey::new(format!("grouped-budget-epoch-{epoch}")).unwrap(),
                vec![relation_delta(
                    &catalog,
                    &batch_table,
                    &[1],
                    offset.0,
                    offset.1,
                )],
            )
            .unwrap();
    }
    let checkpoint = runtime.checkpoint().unwrap();
    let restored = restore_standing_runtime_with_limits(checkpoint, limits).unwrap();
    let oracle_rows = apply_sort_mode(
        read_int_rows(&dataframe.collect().await.unwrap()).unwrap(),
        QuerySortMode::RowSort,
    );
    assert_eq!(oracle_rows, vec![vec![3], vec![9]]);
    assert_eq!(
        apply_sort_mode(
            snapshot_rows(
                restored.as_ref(),
                &identity,
                &identity.view_ids[0],
                &output_schema,
                2,
            )
            .unwrap(),
            QuerySortMode::RowSort,
        ),
        apply_sort_mode(oracle_rows, QuerySortMode::RowSort)
    );
}

#[tokio::test]
async fn parse_failure_reports_unknown_query_total_and_preserves_full_source() {
    let source = "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery II rowsort\nSELECT * FROM users;\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n";
    let report = run_slt_fixture(source).await;
    assert_eq!(report.query_block_count, None);
    assert_eq!(report.unclassified_query_headers, 2);
    assert_eq!(report.counts.adapter_blocked, 1);
    assert_eq!(report.records[0].sql, source);
    assert!(report.records[0].detail.contains("query_count=unknown"));
}

#[tokio::test]
async fn input_delete_is_never_applied_and_is_reported_as_adapter_blocked() {
    let fixture = "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n\nstatement ok\nDELETE FROM users WHERE column1 = 1;\n\nquery II rowsort\nSELECT * FROM users;\n----\n";
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 1);
    assert!(report.counts.adapter_blocked >= 1);
    assert!(report.records.iter().any(|record| {
        record.sql == "SELECT * FROM users;" && record.detail.contains("DELETE FROM users")
    }));
}

#[tokio::test]
async fn trailing_statement_after_last_query_is_reported() {
    let fixture = "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n\nstatement ok\nINSERT INTO users VALUES (2,3);\n";
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 1);
    assert_eq!(report.counts.adapter_blocked, 1);
    assert!(report.records.iter().any(|record| {
        record.sql == "INSERT INTO users VALUES (2,3);"
            && record.detail.contains("trailing statement")
    }));
}

#[test]
fn suite_mismatch_count_fails_the_test() {
    let result = assert_suite_has_no_mismatches(FixtureCounts {
        mismatch: 1,
        ..FixtureCounts::default()
    });
    assert_eq!(result.unwrap_err(), "SLT suite has 1 result mismatches");
}

#[tokio::test]
async fn setup_failure_record_preserves_the_query_sql() {
    let fixture = "statement ok\nCREATE TABLE users (column1 BIGINT NOT NULL, column2 BOOLEAN NOT NULL);\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n";
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.adapter_blocked, 1);
    assert_eq!(report.records[0].sql, "SELECT * FROM users;");
    assert!(report.records[0].detail.contains("CREATE TABLE users"));
}

#[tokio::test]
async fn unsupported_query_does_not_block_a_later_independent_query() {
    let fixture = "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery II valuesort\nSELECT * FROM users;\n----\n1 2\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n";
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.adapter_blocked, 1);
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    assert_eq!(report.query_block_count, Some(2));
    assert_eq!(report.records[0].sql, "SELECT * FROM users;");
    assert!(report.records[0].detail.contains("valuesort"));
    assert_eq!(report.records[1].outcome, FixtureOutcome::Pass);
}

#[test]
fn integer_result_conversion_classifies_null_and_uint64_overflow_without_panicking() {
    let uint_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::UInt64,
        false,
    )]));
    let over_i64 = RecordBatch::try_new(
        uint_schema,
        vec![Arc::new(arrow::array::UInt64Array::from(vec![u64::MAX]))],
    )
    .unwrap();
    assert!(read_int_rows(&[over_i64])
        .unwrap_err()
        .contains("exceeds i64::MAX"));

    let null_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        true,
    )]));
    let null_batch =
        RecordBatch::try_new(null_schema, vec![Arc::new(Int64Array::from(vec![None]))]).unwrap();
    assert!(read_int_rows(&[null_batch])
        .unwrap_err()
        .contains("NULL integer output"));
}

#[test]
fn sort_directives_control_result_order_instead_of_unconditional_numeric_sort() {
    let input = vec![vec![2, 3], vec![1, 2]];
    assert_eq!(apply_sort_mode(input.clone(), QuerySortMode::NoSort), input);
    assert_eq!(
        apply_sort_mode(input, QuerySortMode::RowSort),
        vec![vec![1, 2], vec![2, 3]]
    );

    let nosort = "statement ok\nCREATE TABLE users AS VALUES(2,3),(1,2);\n\nquery II nosort\nSELECT * FROM users;\n----\n2 3\n1 2\n";
    let case = adapt_blocks(&parse_slt(nosort).unwrap()).unwrap();
    assert_eq!(case.sort_mode, QuerySortMode::NoSort);
    assert_eq!(case.expected, slt_rows(&[&[2, 3], &[1, 2]]));

    let unsupported = "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery II valuesort\nSELECT * FROM users;\n----\n1 2\n";
    let blocked = adapt_blocks(&parse_slt(unsupported).unwrap()).unwrap_err();
    assert_eq!(blocked.sql, "SELECT * FROM users;");
    assert!(blocked.reason.contains("sort mode valuesort"));
}

#[tokio::test]
async fn rowsort_uses_datafusion_rendered_strings_and_preserves_bad_expected_order() {
    let values = vec![vec![2, 0], vec![10, 0]];
    assert_eq!(
        apply_sort_mode(values, QuerySortMode::RowSort),
        vec![vec![10, 0], vec![2, 0]],
        "rowsort compares rendered integer strings: \"10\" precedes \"2\""
    );

    let correct = "statement ok\nCREATE TABLE numbers AS VALUES(2,0),(10,0);\n\nquery II rowsort\nSELECT * FROM numbers;\n----\n10 0\n2 0\n";
    let correct_case = adapt_blocks(&parse_slt(correct).unwrap()).unwrap();
    assert_eq!(
        execute_case(&correct_case).await.unwrap(),
        slt_rows(&[&[10, 0], &[2, 0]])
    );

    let incorrectly_numeric_sorted = "statement ok\nCREATE TABLE numbers AS VALUES(2,0),(10,0);\n\nquery II rowsort\nSELECT * FROM numbers;\n----\n2 0\n10 0\n";
    let incorrect_case = adapt_blocks(&parse_slt(incorrectly_numeric_sorted).unwrap()).unwrap();
    assert_eq!(
        incorrect_case.expected,
        slt_rows(&[&[2, 0], &[10, 0]]),
        "the adapter must preserve the source fixture's expected order"
    );
    let mismatch = execute_case(&incorrect_case).await.unwrap_err();
    assert!(mismatch.to_string().contains("runtime/SLT mismatch"));
}

fn parse_slt(text: &str) -> Result<Vec<SlTBlock>, AdapterBlocked> {
    let lines = text.lines().collect::<Vec<_>>();
    let mut blocks = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        let header = lines[index].trim();
        if header.starts_with("statement error") || header.starts_with("query error") {
            let start = index + 1;
            let mut end = start;
            while end < lines.len() && !lines[end].trim().is_empty() {
                end += 1;
            }
            let sql = lines[start..end].join("\n");
            let expected_message = header
                .split_once("error")
                .map(|(_, message)| message.trim().to_string())
                .unwrap_or_default();
            blocks.push(SlTBlock::ExpectedError {
                header: header.to_string(),
                sql,
                expected_message,
            });
            index = end + 1;
        } else if header.starts_with("statement ") {
            let start = index + 1;
            let mut end = start;
            while end < lines.len() && !lines[end].trim().is_empty() {
                end += 1;
            }
            let sql = lines[start..end].join("\n");
            blocks.push(SlTBlock::Statement {
                header: header.to_string(),
                sql,
            });
            index = end + 1;
        } else if header.starts_with("query ") {
            let start = index + 1;
            let mut separator = None;
            for cursor in start..lines.len() {
                let candidate = lines[cursor].trim();
                if candidate == "----" {
                    separator = Some(cursor);
                    break;
                }
                if cursor > start
                    && (candidate.starts_with("statement ")
                        || candidate.starts_with("query ")
                        || candidate.starts_with("include ")
                        || candidate.starts_with("skipif ")
                        || candidate.starts_with("onlyif "))
                {
                    return Err(AdapterBlocked {
                        sql: lines[start..cursor].join("\n"),
                        reason: "query block has no ---- separator before the next SLT block"
                            .into(),
                    });
                }
            }
            let separator = separator.ok_or_else(|| AdapterBlocked {
                sql: lines[start..].join("\n"),
                reason: "query block has no ---- expected-row separator".into(),
            })?;
            let sql = lines[start..separator].join("\n");
            let mut end = separator + 1;
            while end < lines.len() && !lines[end].trim().is_empty() {
                end += 1;
            }
            let raw_expected = lines[separator + 1..end]
                .iter()
                .map(|line| (*line).to_string())
                .collect::<Vec<_>>();
            match parse_slt_expected_rows(
                header.split_whitespace().nth(1).unwrap_or_default(),
                &raw_expected,
            ) {
                Ok(expected) => blocks.push(SlTBlock::TypedQuery {
                    header: header.to_string(),
                    sql,
                    expected,
                    raw_expected,
                }),
                Err(blocked) => blocks.push(SlTBlock::Blocked(AdapterBlocked {
                    sql,
                    reason: format!(
                        "expected rows are outside the supported SQLLogicTest subset; original expected text: {:?}; {}",
                        &lines[separator + 1..end],
                        blocked.reason
                    ),
                })),
            }
            index = end + 1;
        } else if header.starts_with("include ")
            || header.starts_with("skipif ")
            || header.starts_with("onlyif ")
        {
            blocks.push(SlTBlock::Blocked(AdapterBlocked {
                sql: header.to_string(),
                reason: "SLT include/condition directive is outside this fixed-file subset".into(),
            }));
            index += 1;
        } else if !header.is_empty() && !header.starts_with('#') {
            blocks.push(SlTBlock::Blocked(AdapterBlocked {
                sql: header.to_string(),
                reason: "unrecognized SLT record is outside this fixed-file subset".into(),
            }));
            index += 1;
        } else {
            index += 1;
        }
    }
    Ok(blocks)
}

fn parse_expected_row(line: &str, header: &str) -> Result<Vec<SltValue>, AdapterBlocked> {
    let type_code = header.split_whitespace().nth(1).unwrap_or_default();
    let cells = line.split_whitespace().collect::<Vec<_>>();
    if cells.len() != type_code.len() {
        return Err(blocked(
            line,
            "expected row width differs from query type code",
        ));
    }
    type_code
        .chars()
        .zip(cells)
        .map(|(kind, cell)| {
            if cell == "(empty)" && kind == 'T' {
                return Ok(SltValue::Text(String::new()));
            }
            if cell == "NULL" {
                return Ok(SltValue::Null);
            }
            match kind {
                'I' => cell
                    .parse::<i64>()
                    .map(SltValue::Integer)
                    .map_err(|_| blocked(line, "expected integer output is malformed")),
                'T' => Ok(SltValue::Text(cell.to_string())),
                _ => Err(blocked(
                    line,
                    &format!("SQLLogicTest output type {kind} is outside this adapter subset"),
                )),
            }
        })
        .collect()
}

fn parse_slt_expected_rows(type_code: &str, lines: &[String]) -> Result<SltRows, AdapterBlocked> {
    let header = format!("query {type_code}");
    lines
        .iter()
        .map(|line| parse_expected_row(line, &header))
        .collect()
}

fn adapt_blocks(blocks: &[SlTBlock]) -> Result<AdaptedCase, AdapterBlocked> {
    let mut table: Option<SltTable> = None;
    let mut setup_sql = Vec::new();
    let mut query = None;
    for block in blocks {
        if query.is_some() {
            if let SlTBlock::Statement { sql, .. } = block {
                return Err(blocked(
                    sql,
                    "setup statement after the single query is outside this adapter subset",
                ));
            }
        }
        match block {
            SlTBlock::Blocked(blocked) => {
                return Err(AdapterBlocked {
                    sql: blocked.sql.clone(),
                    reason: blocked.reason.clone(),
                });
            }
            SlTBlock::ExpectedError {
                sql,
                expected_message,
                ..
            } => {
                return Err(blocked(
                    sql,
                    &format!(
                        "expected-error block is not supported; expected fragment: {expected_message}"
                    ),
                ));
            }
            SlTBlock::Statement { header, sql } => {
                if header != "statement ok" {
                    return Err(AdapterBlocked {
                        sql: sql.clone(),
                        reason: format!("statement directive is outside subset: {header}"),
                    });
                }
                let statement = parse_one(sql)?;
                match statement {
                    Statement::CreateTable(create) => {
                        if table.is_some() {
                            return Err(blocked(sql, "only one source table is supported"));
                        }
                        let name = final_name(&create.name.to_string());
                        let (columns, types, nullable, rows) = if let Some(query) =
                            create.query.as_deref()
                        {
                            if !create.columns.is_empty() {
                                return Err(blocked(
                                    sql,
                                    "CTAS with explicit columns is outside subset",
                                ));
                            }
                            let (types, nullable) = infer_values_schema(query.body.as_ref(), sql)?;
                            let values =
                                values_from_set_expr(query.body.as_ref(), sql, &types, &nullable)?;
                            let width = types.len();
                            (
                                (1..=width).map(|i| format!("column{i}")).collect(),
                                types,
                                nullable,
                                values,
                            )
                        } else {
                            if create.columns.is_empty() {
                                return Err(blocked(sql, "CREATE TABLE needs supported columns"));
                            }
                            let definitions = create
                                .columns
                                .iter()
                                .map(|column| {
                                    let column_type =
                                        parse_column_type(&column.data_type.to_string())
                                            .ok_or_else(|| {
                                                blocked(
                                            sql,
                                            "only integer, TEXT, and VARCHAR columns are supported",
                                        )
                                            })?;
                                    Ok((
                                        column.name.value.clone(),
                                        column_type,
                                        !column.options.iter().any(|option| {
                                            matches!(&option.option, ColumnOption::NotNull)
                                        }),
                                    ))
                                })
                                .collect::<Result<Vec<_>, _>>()?;
                            let mut columns = Vec::new();
                            let mut types = Vec::new();
                            let mut nullable = Vec::new();
                            for (column, column_type, is_nullable) in definitions {
                                columns.push(column);
                                types.push(column_type);
                                nullable.push(is_nullable);
                            }
                            (columns, types, nullable, Vec::new())
                        };
                        table = Some(SltTable {
                            name,
                            columns,
                            types,
                            nullable,
                            rows,
                        });
                        setup_sql.push(sql.clone());
                    }
                    Statement::Insert(insert) => {
                        let target = final_name(&insert.table.to_string());
                        let Some(current) = table.as_mut() else {
                            return Err(blocked(sql, "INSERT precedes CREATE TABLE"));
                        };
                        if target != current.name {
                            return Err(blocked(sql, "INSERT target differs from created table"));
                        }
                        let query = insert
                            .source
                            .as_deref()
                            .ok_or_else(|| blocked(sql, "INSERT has no VALUES source"))?;
                        let target_positions = if insert.columns.is_empty() {
                            (0..current.columns.len()).collect::<Vec<_>>()
                        } else {
                            if insert.columns.len() != current.columns.len() {
                                return Err(blocked(
                                    sql,
                                    "partial INSERT column lists are outside this adapter subset",
                                ));
                            }
                            insert
                                .columns
                                .iter()
                                .map(|column| {
                                    let name = final_name(&column.to_string());
                                    current
                                        .columns
                                        .iter()
                                        .position(|candidate| candidate.eq_ignore_ascii_case(&name))
                                        .ok_or_else(|| {
                                            blocked(sql, "INSERT names an unknown table column")
                                        })
                                })
                                .collect::<Result<Vec<_>, _>>()?
                        };
                        let mut unique_positions = target_positions.clone();
                        unique_positions.sort_unstable();
                        unique_positions.dedup();
                        if unique_positions.len() != current.columns.len() {
                            return Err(blocked(
                                sql,
                                "INSERT column list must name each table column exactly once",
                            ));
                        }
                        let source_types = target_positions
                            .iter()
                            .map(|position| current.types[*position])
                            .collect::<Vec<_>>();
                        let source_nullable = target_positions
                            .iter()
                            .map(|position| current.nullable[*position])
                            .collect::<Vec<_>>();
                        let mut values = values_from_set_expr(
                            query.body.as_ref(),
                            sql,
                            &source_types,
                            &source_nullable,
                        )?;
                        if values.iter().any(|row| row.len() != current.columns.len()) {
                            return Err(blocked(sql, "INSERT VALUES width differs from table"));
                        }
                        if target_positions
                            .iter()
                            .enumerate()
                            .any(|(source, target)| source != *target)
                        {
                            for row in &mut values {
                                let mut canonical_row = vec![SltValue::Null; current.columns.len()];
                                for (value, target) in row.iter().zip(&target_positions) {
                                    canonical_row[*target] = value.clone();
                                }
                                *row = canonical_row;
                            }
                        }
                        current.rows.extend(values);
                        setup_sql.push(sql.clone());
                    }
                    _ => {
                        return Err(blocked(
                            sql,
                            "only CREATE TABLE or INSERT VALUES is supported",
                        ));
                    }
                }
            }
            SlTBlock::Query {
                header,
                sql,
                expected,
            } => {
                if query.is_some() {
                    return Err(blocked(sql, "only one SELECT query is supported"));
                }
                let expected = expected
                    .iter()
                    .map(|row| row.iter().copied().map(SltValue::Integer).collect())
                    .collect::<SltRows>();
                let expected_raw = render_slt_rows(&expected);
                query = Some(adapt_query_block(
                    table.as_ref(),
                    header,
                    sql,
                    expected,
                    expected_raw,
                )?);
            }
            SlTBlock::TypedQuery {
                header,
                sql,
                expected,
                raw_expected,
            } => {
                if query.is_some() {
                    return Err(blocked(sql, "only one SELECT query is supported"));
                }
                query = Some(adapt_query_block(
                    table.as_ref(),
                    header,
                    sql,
                    expected.clone(),
                    raw_expected.clone(),
                )?);
            }
        }
    }
    let table = table.ok_or_else(|| blocked("", "fixture has no supported CREATE TABLE"))?;
    if table.rows.is_empty() {
        return Err(blocked("", "fixture has no rows to ingest"));
    }
    if table
        .rows
        .iter()
        .any(|row| row.len() != table.columns.len())
    {
        return Err(blocked("", "source VALUES width differs from table"));
    }
    let (query_sql, expected, expected_raw, expected_types, sort_mode) =
        query.ok_or_else(|| blocked("", "fixture has no supported SELECT"))?;
    Ok(AdaptedCase {
        table,
        setup_sql,
        query_sql,
        expected,
        expected_raw,
        expected_types,
        sort_mode,
    })
}

fn adapt_query_block(
    table: Option<&SltTable>,
    header: &str,
    sql: &str,
    expected: SltRows,
    raw_expected: Vec<String>,
) -> Result<(String, SltRows, Vec<String>, String, QuerySortMode), AdapterBlocked> {
    let type_code = header.split_whitespace().nth(1).unwrap_or_default();
    if type_code.is_empty() || !type_code.chars().all(|kind| matches!(kind, 'I' | 'T')) {
        return Err(blocked(
            sql,
            "only integer and text SQLLogicTest output types are supported",
        ));
    }
    if expected.iter().any(|row| row.len() != type_code.len())
        || expected.len() != raw_expected.len()
    {
        return Err(blocked(
            sql,
            "expected row width or count differs from preserved SLT output",
        ));
    }
    if expected.iter().any(|row| {
        row.iter().zip(type_code.chars()).any(|(value, kind)| {
            !matches!(value, SltValue::Null)
                && !matches!(
                    (kind, value),
                    ('I', SltValue::Integer(_)) | ('T', SltValue::Text(_))
                )
        })
    }) {
        return Err(blocked(
            sql,
            "expected cell value does not match its SQLLogicTest type code",
        ));
    }
    let sort_mode = parse_sort_mode(header, sql)?;
    let table = table.ok_or_else(|| blocked(sql, "SELECT precedes table setup"))?;
    validate_single_table_select(sql, &table.name)?;
    Ok((
        sql.to_string(),
        expected,
        raw_expected,
        type_code.to_string(),
        sort_mode,
    ))
}

fn parse_sort_mode(header: &str, sql: &str) -> Result<QuerySortMode, AdapterBlocked> {
    let tokens = header.split_whitespace().collect::<Vec<_>>();
    match tokens.get(2).copied() {
        None | Some("nosort") => Ok(QuerySortMode::NoSort),
        Some("rowsort") => Ok(QuerySortMode::RowSort),
        Some(mode) => Err(blocked(
            sql,
            &format!("SLT sort mode {mode} is unsupported"),
        )),
    }
}

fn classify_statement(sql: &str) -> Result<Statement, AdapterBlocked> {
    let statement = parse_one(sql)?;
    if matches!(statement, Statement::CreateTable(_) | Statement::Insert(_)) {
        Ok(statement)
    } else {
        Err(blocked(
            sql,
            "only CREATE TABLE or INSERT VALUES is supported",
        ))
    }
}

fn parse_one(sql: &str) -> Result<Statement, AdapterBlocked> {
    let statements = Parser::parse_sql(&GenericDialect {}, sql)
        .map_err(|error| blocked(sql, &format!("SQL parse failed: {error}")))?;
    if statements.len() != 1 {
        return Err(blocked(
            sql,
            "exactly one SQL statement is required per SLT block",
        ));
    }
    Ok(statements.into_iter().next().unwrap())
}

fn infer_values_schema(
    set: &SetExpr,
    sql: &str,
) -> Result<(Vec<SltColumnType>, Vec<bool>), AdapterBlocked> {
    let SetExpr::Values(values) = set else {
        return Err(blocked(sql, "only VALUES row sources are supported"));
    };
    let width = values.rows.first().map_or(0, |row| row.len());
    if width == 0 || values.rows.iter().any(|row| row.len() != width) {
        return Err(blocked(sql, "VALUES rows must have equal positive width"));
    }
    let mut types = vec![None; width];
    let mut nullable = vec![false; width];
    for row in &values.rows {
        for (index, expr) in row.iter().enumerate() {
            let kind = match expr {
                Expr::Value(value) => match &value.value {
                    SqlValue::Number(number, _) if number.parse::<i64>().is_ok() => {
                        Some(SltColumnType::Integer)
                    }
                    SqlValue::SingleQuotedString(_) => Some(SltColumnType::Text),
                    SqlValue::Null => {
                        nullable[index] = true;
                        None
                    }
                    _ => return Err(blocked(sql, "unsupported CTAS VALUES literal")),
                },
                _ => return Err(blocked(sql, "CTAS VALUES expressions must be literals")),
            };
            if let Some(kind) = kind {
                if types[index].is_some_and(|existing| existing != kind) {
                    return Err(blocked(
                        sql,
                        "mixed CTAS VALUES column types are unsupported",
                    ));
                }
                types[index] = Some(kind);
            }
        }
    }
    let types = types
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| blocked(sql, "cannot infer the type of an all-NULL VALUES column"))?;
    Ok((types, nullable))
}

fn values_from_set_expr(
    set: &SetExpr,
    original_sql: &str,
    column_types: &[SltColumnType],
    nullable: &[bool],
) -> Result<SltRows, AdapterBlocked> {
    let SetExpr::Values(values) = set else {
        return Err(blocked(
            original_sql,
            "only VALUES row sources are supported",
        ));
    };
    values
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .enumerate()
                .map(|(index, expr)| {
                    let kind = column_types
                        .get(index)
                        .copied()
                        .unwrap_or(SltColumnType::Integer);
                    let is_nullable = nullable.get(index).copied().unwrap_or(false);
                    let value = match expr {
                        Expr::Value(value) => match &value.value {
                            SqlValue::Number(number, _) if matches!(kind, SltColumnType::Integer | SltColumnType::Int32) => {
                                number.parse::<i64>().map(SltValue::Integer).map_err(|_| {
                                    blocked(
                                        original_sql,
                                        "only signed 64-bit integer literals are supported",
                                    )
                                })
                            }
                            SqlValue::SingleQuotedString(text) if kind == SltColumnType::Text => {
                                Ok(SltValue::Text(text.clone()))
                            }
                            SqlValue::Null => Ok(SltValue::Null),
                            _ => Err(blocked(
                                original_sql,
                                "VALUES literal does not match the declared column type",
                            )),
                        },
                        Expr::UnaryOp { op, expr } if matches!(op, UnaryOperator::Minus | UnaryOperator::Plus) && matches!(kind, SltColumnType::Integer | SltColumnType::Int32) => {
                            let Expr::Value(value) = expr.as_ref() else {
                                return Err(blocked(original_sql, "integer literal expected"));
                            };
                            let SqlValue::Number(number, _) = &value.value else {
                                return Err(blocked(original_sql, "integer literal expected"));
                            };
                            let magnitude = number.parse::<i128>().map_err(|_| blocked(original_sql, "integer literal out of range"))?;
                            let signed = if matches!(op, UnaryOperator::Minus) { -magnitude } else { magnitude };
                            i64::try_from(signed).map(SltValue::Integer).map_err(|_| blocked(original_sql, "integer literal out of range"))
                        }
                        _ => Err(blocked(
                            original_sql,
                            "VALUES expressions must be integer, text, or NULL literals",
                        )),
                    }?;
                    if kind == SltColumnType::Int32
                        && matches!(value, SltValue::Integer(number) if i32::try_from(number).is_err())
                    {
                        return Err(blocked(original_sql, "INTEGER literal out of Int32 range"));
                    }
                    if value == SltValue::Null && !is_nullable {
                        return Err(blocked(original_sql, "NULL supplied for a NOT NULL column"));
                    }
                    Ok(value)
                })
                .collect()
        })
        .collect()
}

fn validate_single_table_select(sql: &str, table: &str) -> Result<(), AdapterBlocked> {
    let statement = parse_one(sql)?;
    let Statement::Query(query) = statement else {
        return Err(blocked(sql, "expected one SELECT query"));
    };
    let Some(select) = query.body.as_select() else {
        return Err(blocked(sql, "only a plain SELECT is supported"));
    };
    if select.from.len() != 1 {
        return Err(blocked(
            sql,
            "only a plain SELECT from the single registered table is supported",
        ));
    }
    let table_factor = &select.from[0].relation;
    if final_name(&table_factor.to_string()) != table {
        return Err(blocked(sql, "SELECT must read the single registered table"));
    }
    Ok(())
}

fn parse_column_type(data_type: &str) -> Option<SltColumnType> {
    if data_type.eq_ignore_ascii_case("BIGINT") {
        Some(SltColumnType::Integer)
    } else if data_type.eq_ignore_ascii_case("INTEGER") || data_type.eq_ignore_ascii_case("INT") {
        Some(SltColumnType::Int32)
    } else if data_type.eq_ignore_ascii_case("TEXT")
        || data_type.eq_ignore_ascii_case("VARCHAR")
        || data_type.to_ascii_uppercase().starts_with("VARCHAR(")
    {
        Some(SltColumnType::Text)
    } else {
        None
    }
}

fn final_name(name: &str) -> String {
    name.rsplit('.')
        .next()
        .unwrap_or(name)
        .trim_matches('"')
        .to_string()
}

fn blocked(sql: &str, reason: &str) -> AdapterBlocked {
    AdapterBlocked {
        sql: sql.to_string(),
        reason: reason.to_string(),
    }
}

fn register_integer_relation(table: &IntTable) -> VelorixRelationCatalogV1 {
    let ids = table.columns.clone();
    register_integer_relation_with_column_ids(table, &ids)
}

fn register_integer_relation_with_column_ids(
    table: &IntTable,
    column_ids: &[String],
) -> VelorixRelationCatalogV1 {
    assert_eq!(table.columns.len(), column_ids.len());
    let columns = table
        .columns
        .iter()
        .enumerate()
        .map(|(ordinal, name)| RelationColumnV1 {
            column_id: column_ids[ordinal].clone(),
            name: name.clone(),
            logical_type: VelorixLogicalTypeV1::Int64,
            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
            nullable: table.nullable[ordinal],
            ordinal: ordinal as u32,
            semantic_role: RelationSemanticRoleV1::Value,
        })
        .chain(std::iter::once(RelationColumnV1 {
            column_id: "_weight".into(),
            name: "_weight".into(),
            logical_type: VelorixLogicalTypeV1::Int64,
            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
            nullable: false,
            ordinal: table.columns.len() as u32,
            semantic_role: RelationSemanticRoleV1::Weight,
        }))
        .collect();
    VelorixRelationCatalogV1::from_relation_schema(
        VelorixRelationSchemaV1 {
            relation_id: table.name.clone(),
            relation_name: table.name.clone(),
            relation_version: "slt-v1".into(),
            columns,
            primary_key_column_ids: vec![column_ids[0].clone()],
            weight_column_id: "_weight".into(),
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
        },
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap()
}

fn slt_weight_column_name(columns: &[String]) -> String {
    let mut name = "_weight".to_string();
    let mut suffix = 0;
    while columns
        .iter()
        .any(|column| column.eq_ignore_ascii_case(&name))
    {
        suffix += 1;
        name = format!("_weight_{suffix}");
    }
    name
}

fn register_slt_relation(table: &SltTable) -> VelorixRelationCatalogV1 {
    let weight_column = slt_weight_column_name(&table.columns);
    let mut keys = BTreeSet::new();
    let unique_key = !table.nullable[0]
        && table
            .rows
            .iter()
            .all(|row| row[0] != SltValue::Null && keys.insert(&row[0]));
    let columns = table
        .columns
        .iter()
        .zip(&table.types)
        .zip(&table.nullable)
        .enumerate()
        .map(|(ordinal, ((name, kind), nullable))| {
            let (logical_type, physical_arrow_type) = match kind {
                SltColumnType::Integer => (VelorixLogicalTypeV1::Int64, ArrowPhysicalTypeV1::Int64),
                SltColumnType::Int32 => (VelorixLogicalTypeV1::Int32, ArrowPhysicalTypeV1::Int32),
                SltColumnType::Text => (VelorixLogicalTypeV1::Utf8, ArrowPhysicalTypeV1::Utf8),
            };
            RelationColumnV1 {
                column_id: name.clone(),
                name: name.clone(),
                logical_type,
                physical_arrow_type,
                nullable: *nullable,
                ordinal: ordinal as u32,
                semantic_role: RelationSemanticRoleV1::Value,
            }
        })
        .chain(std::iter::once(RelationColumnV1 {
            column_id: weight_column.clone(),
            name: weight_column.clone(),
            logical_type: VelorixLogicalTypeV1::Int64,
            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
            nullable: false,
            ordinal: table.columns.len() as u32,
            semantic_role: RelationSemanticRoleV1::Weight,
        }))
        .collect();
    VelorixRelationCatalogV1::from_relation_schema(
        VelorixRelationSchemaV1 {
            relation_id: table.name.clone(),
            relation_name: table.name.clone(),
            relation_version: "slt-v1".into(),
            columns,
            primary_key_column_ids: if unique_key {
                vec![table.columns[0].clone()]
            } else {
                Vec::new()
            },
            weight_column_id: weight_column,
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
        },
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap()
}

fn slt_source_batch(table: &SltTable) -> RecordBatch {
    slt_source_batch_with_weights(table, &vec![1; table.rows.len()])
}

fn slt_source_batch_with_weights(table: &SltTable, weights: &[i64]) -> RecordBatch {
    assert_eq!(table.rows.len(), weights.len());
    let mut fields = table
        .columns
        .iter()
        .zip(&table.types)
        .zip(&table.nullable)
        .map(|((name, kind), nullable)| {
            Field::new(
                name,
                match kind {
                    SltColumnType::Integer => DataType::Int64,
                    SltColumnType::Int32 => DataType::Int32,
                    SltColumnType::Text => DataType::Utf8,
                },
                *nullable,
            )
        })
        .collect::<Vec<_>>();
    fields.push(Field::new(
        slt_weight_column_name(&table.columns),
        DataType::Int64,
        false,
    ));
    let mut arrays = table
        .columns
        .iter()
        .enumerate()
        .map(|(index, _)| match table.types[index] {
            SltColumnType::Int32 => Arc::new(Int32Array::from(
                table
                    .rows
                    .iter()
                    .map(|row| match &row[index] {
                        SltValue::Integer(value) => {
                            Some(i32::try_from(*value).expect("validated Int32 value"))
                        }
                        SltValue::Null => None,
                        SltValue::Text(_) => unreachable!("value validated against integer schema"),
                    })
                    .collect::<Vec<_>>(),
            )) as Arc<dyn Array>,
            SltColumnType::Integer => Arc::new(Int64Array::from(
                table
                    .rows
                    .iter()
                    .map(|row| match &row[index] {
                        SltValue::Integer(value) => Some(*value),
                        SltValue::Null => None,
                        SltValue::Text(_) => unreachable!("value validated against integer schema"),
                    })
                    .collect::<Vec<_>>(),
            )) as Arc<dyn Array>,
            SltColumnType::Text => Arc::new(StringArray::from(
                table
                    .rows
                    .iter()
                    .map(|row| match &row[index] {
                        SltValue::Text(value) => Some(value.as_str()),
                        SltValue::Null => None,
                        SltValue::Integer(_) => unreachable!("value validated against text schema"),
                    })
                    .collect::<Vec<_>>(),
            )) as Arc<dyn Array>,
        })
        .collect::<Vec<_>>();
    arrays.push(Arc::new(Int64Array::from(weights.to_vec())) as Arc<dyn Array>);
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

fn slt_relation_delta(
    catalog: &VelorixRelationCatalogV1,
    table: &SltTable,
    weights: &[i64],
    start: u64,
    end: u64,
) -> RelationInputBatch {
    RelationInputBatch {
        encoding: RelationInputEncodingV1::SourceRelationV1,
        relation_id: catalog.relation_schema.relation_id.clone(),
        relation_version: catalog.relation_schema.relation_version.clone(),
        stream_id: "datafusion-slt-text-lifecycle".into(),
        partition_id: 0,
        schema_fingerprint: catalog.schema_fingerprint.to_string(),
        start_offset_inclusive: start,
        end_offset_exclusive: end,
        event_time_watermark: None,
        batches: vec![slt_source_batch_with_weights(table, weights)],
    }
}

fn slt_oracle_source_batch(table: &SltTable) -> RecordBatch {
    let fields = table
        .columns
        .iter()
        .zip(&table.types)
        .zip(&table.nullable)
        .map(|((name, kind), nullable)| {
            Field::new(
                name,
                match kind {
                    SltColumnType::Integer => DataType::Int64,
                    SltColumnType::Int32 => DataType::Int32,
                    SltColumnType::Text => DataType::Utf8,
                },
                *nullable,
            )
        })
        .collect::<Vec<_>>();
    let arrays = table
        .columns
        .iter()
        .enumerate()
        .map(|(index, _)| match table.types[index] {
            SltColumnType::Int32 => Arc::new(Int32Array::from(
                table
                    .rows
                    .iter()
                    .map(|row| match &row[index] {
                        SltValue::Integer(value) => {
                            Some(i32::try_from(*value).expect("validated Int32 value"))
                        }
                        SltValue::Null => None,
                        SltValue::Text(_) => unreachable!("value validated against integer schema"),
                    })
                    .collect::<Vec<_>>(),
            )) as Arc<dyn Array>,
            SltColumnType::Integer => Arc::new(Int64Array::from(
                table
                    .rows
                    .iter()
                    .map(|row| match &row[index] {
                        SltValue::Integer(value) => Some(*value),
                        SltValue::Null => None,
                        SltValue::Text(_) => unreachable!("value validated against integer schema"),
                    })
                    .collect::<Vec<_>>(),
            )) as Arc<dyn Array>,
            SltColumnType::Text => Arc::new(StringArray::from(
                table
                    .rows
                    .iter()
                    .map(|row| match &row[index] {
                        SltValue::Text(value) => Some(value.as_str()),
                        SltValue::Null => None,
                        SltValue::Integer(_) => unreachable!("value validated against text schema"),
                    })
                    .collect::<Vec<_>>(),
            )) as Arc<dyn Array>,
        })
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

async fn datafusion_slt_query_rows(table: &SltTable, sql: &str) -> SltRows {
    let context = SessionContext::new();
    context
        .register_batch(&table.name, slt_oracle_source_batch(table))
        .unwrap();
    let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
    read_slt_rows(&batches).unwrap()
}

fn source_batch_with_weights(table: &IntTable, weights: &[i64]) -> RecordBatch {
    assert_eq!(table.rows.len(), weights.len());
    let mut fields = table
        .columns
        .iter()
        .zip(&table.nullable)
        .map(|(name, nullable)| Field::new(name, DataType::Int64, *nullable))
        .collect::<Vec<_>>();
    fields.push(Field::new("_weight", DataType::Int64, false));
    let columns = (0..table.columns.len())
        .map(|index| {
            Arc::new(Int64Array::from_iter_values(
                table.rows.iter().map(|row| row[index]),
            )) as Arc<dyn Array>
        })
        .chain(std::iter::once(
            Arc::new(Int64Array::from(weights.to_vec())) as Arc<dyn Array>,
        ))
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

fn relation_delta(
    catalog: &VelorixRelationCatalogV1,
    table: &IntTable,
    weights: &[i64],
    start: u64,
    end: u64,
) -> RelationInputBatch {
    RelationInputBatch {
        encoding: RelationInputEncodingV1::SourceRelationV1,
        relation_id: catalog.relation_schema.relation_id.clone(),
        relation_version: catalog.relation_schema.relation_version.clone(),
        stream_id: "grouped-projection-conformance".into(),
        partition_id: 0,
        schema_fingerprint: catalog.schema_fingerprint.to_string(),
        start_offset_inclusive: start,
        end_offset_exclusive: end,
        event_time_watermark: None,
        batches: vec![source_batch_with_weights(table, weights)],
    }
}

fn oracle_source_batch(table: &IntTable) -> RecordBatch {
    let fields = table
        .columns
        .iter()
        .map(|name| Field::new(name, DataType::Int64, false))
        .collect::<Vec<_>>();
    let arrays = (0..table.columns.len())
        .map(|index| {
            Arc::new(Int64Array::from_iter_values(
                table.rows.iter().map(|row| row[index]),
            )) as Arc<dyn Array>
        })
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

async fn datafusion_query_rows(table: &IntTable, sql: &str) -> IntRows {
    let context = SessionContext::new();
    context
        .register_batch(&table.name, oracle_source_batch(table))
        .unwrap();
    let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
    read_int_rows(&batches).unwrap()
}

async fn datafusion_group_oracle(rows: &IntRows) -> IntRows {
    let table = IntTable {
        name: "foo".into(),
        columns: vec!["column1".into(), "column2".into()],
        nullable: vec![false, false],
        rows: rows.clone(),
    };
    let context = SessionContext::new();
    context
        .register_batch("foo", oracle_source_batch(&table))
        .unwrap();
    let batches = context
        .sql("select column1 + column2 AS column1 from foo group by column1, column2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    read_int_rows(&batches).unwrap()
}

#[tokio::test]
async fn global_group_keeps_one_constant_row_across_empty_input_changes_and_restore() {
    let sql = "SELECT 7 AS singleton FROM foo GROUP BY ()";
    // DataFusion rejects the empty-tuple syntax, so use an aggregate-over-empty
    // subquery that has the same one-row cardinality for this constant projection.
    let oracle_sql =
        "SELECT 7 AS singleton FROM (SELECT COUNT(*) AS row_count FROM foo) AS global_seed";
    let mut source = IntTable {
        name: "foo".into(),
        columns: vec!["row_id".into(), "reading".into()],
        nullable: vec![false, false],
        rows: Vec::new(),
    };
    let catalog = register_integer_relation_with_column_ids(
        &source,
        &["row_key".into(), "reading_value".into()],
    );
    let input_schema = catalog_input_relation_schema(&catalog).unwrap();
    let oracle = SessionContext::new();
    oracle
        .register_batch("foo", oracle_source_batch(&source))
        .unwrap();
    let dataframe = oracle.sql(oracle_sql).await.unwrap();
    let output_schema = output_relation_schema(&input_schema, dataframe.schema(), sql).unwrap();
    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();
    let identity = standing_identity(sql, &output_schema.relation_id);
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&catalog),
        plan,
        std::slice::from_ref(&input_schema),
        std::slice::from_ref(&output_schema),
    )
    .unwrap();

    let oracle_rows = read_int_rows(&dataframe.collect().await.unwrap()).unwrap();
    assert_eq!(oracle_rows, vec![vec![7]]);
    assert_eq!(
        snapshot_rows(
            runtime.as_ref(),
            &identity,
            &identity.view_ids[0],
            &output_schema,
            0,
        )
        .unwrap(),
        oracle_rows
    );

    let inserted = IntTable {
        rows: vec![vec![1, 10], vec![2, 20]],
        ..source.clone()
    };
    let insert = runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("global-group-insert").unwrap(),
            vec![relation_delta(&catalog, &inserted, &[1, 1], 0, 2)],
        )
        .unwrap();
    assert!(insert.output_deltas[0].delta.net_rows().unwrap().is_empty());
    source.rows = inserted.rows;
    let expected = datafusion_query_rows(&source, oracle_sql).await;
    assert_eq!(expected, vec![vec![7]]);
    assert_eq!(
        snapshot_rows(
            runtime.as_ref(),
            &identity,
            &identity.view_ids[0],
            &output_schema,
            1,
        )
        .unwrap(),
        expected
    );

    let deleted = IntTable {
        rows: source.rows.clone(),
        ..source.clone()
    };
    let delete = runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("global-group-delete-all").unwrap(),
            vec![relation_delta(&catalog, &deleted, &[-1, -1], 2, 4)],
        )
        .unwrap();
    assert!(delete.output_deltas[0].delta.net_rows().unwrap().is_empty());
    source.rows.clear();
    let checkpoint = runtime.checkpoint().unwrap();
    let mut restored = restore_standing_runtime(checkpoint).unwrap();
    let expected = datafusion_query_rows(&source, oracle_sql).await;
    assert_eq!(expected, vec![vec![7]]);
    assert_eq!(
        snapshot_rows(
            restored.as_ref(),
            &identity,
            &identity.view_ids[0],
            &output_schema,
            2,
        )
        .unwrap(),
        expected
    );

    let reinserted = IntTable {
        rows: vec![vec![3, 30]],
        ..source.clone()
    };
    restored
        .apply_changes(
            3,
            EpochIdempotencyKey::new("global-group-reinsert-after-restore").unwrap(),
            vec![relation_delta(&catalog, &reinserted, &[1], 4, 5)],
        )
        .unwrap();
    source.rows = reinserted.rows;
    let expected = datafusion_query_rows(&source, oracle_sql).await;
    assert_eq!(expected, vec![vec![7]]);
    assert_eq!(
        snapshot_rows(
            restored.as_ref(),
            &identity,
            &identity.view_ids[0],
            &output_schema,
            3,
        )
        .unwrap(),
        expected
    );
}

#[tokio::test]
async fn grouped_projection_binds_relation_column_ids_through_retraction_and_restore() {
    let sql = "SELECT reading AS output_value FROM foo GROUP BY reading";
    let mut source = IntTable {
        name: "foo".into(),
        columns: vec!["row_id".into(), "reading".into()],
        nullable: vec![false, false],
        rows: Vec::new(),
    };
    let catalog = register_integer_relation_with_column_ids(
        &source,
        &["row_key".into(), "reading_value".into()],
    );
    let input_schema = catalog_input_relation_schema(&catalog).unwrap();
    let oracle = SessionContext::new();
    oracle
        .register_batch("foo", oracle_source_batch(&source))
        .unwrap();
    let dataframe = oracle.sql(sql).await.unwrap();
    let output_schema = output_relation_schema(&input_schema, dataframe.schema(), sql).unwrap();
    let typed_plan =
        velorix_core::view_plan::validate_supported_typed_map_sql(sql, &catalog).unwrap();
    assert_eq!(typed_plan.group_key_column_ids, ["reading_value"]);
    assert_eq!(typed_plan.input_column_ids, ["row_key", "reading_value"]);
    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();
    let identity = standing_identity(sql, &output_schema.relation_id);
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&catalog),
        plan,
        std::slice::from_ref(&input_schema),
        std::slice::from_ref(&output_schema),
    )
    .unwrap();

    let inserted = IntTable {
        rows: vec![vec![1, 2], vec![2, 2], vec![3, 3]],
        ..source.clone()
    };
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("renamed-group-key-insert").unwrap(),
            vec![relation_delta(&catalog, &inserted, &[1, 1, 1], 0, 3)],
        )
        .unwrap();
    source.rows = inserted.rows;
    let expected = apply_sort_mode(
        datafusion_query_rows(&source, sql).await,
        QuerySortMode::RowSort,
    );
    assert_eq!(expected, vec![vec![2], vec![3]]);
    assert_eq!(
        apply_sort_mode(
            snapshot_rows(
                runtime.as_ref(),
                &identity,
                &identity.view_ids[0],
                &output_schema,
                1,
            )
            .unwrap(),
            QuerySortMode::RowSort,
        ),
        expected
    );

    let retract_one = IntTable {
        rows: vec![vec![1, 2]],
        ..source.clone()
    };
    runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("renamed-group-key-retract-one").unwrap(),
            vec![relation_delta(&catalog, &retract_one, &[-1], 3, 4)],
        )
        .unwrap();
    source.rows.retain(|row| row != &[1, 2]);
    let checkpoint = runtime.checkpoint().unwrap();
    let mut restored = restore_standing_runtime(checkpoint).unwrap();
    let expected = apply_sort_mode(
        datafusion_query_rows(&source, sql).await,
        QuerySortMode::RowSort,
    );
    assert_eq!(expected, vec![vec![2], vec![3]]);
    assert_eq!(
        apply_sort_mode(
            snapshot_rows(
                restored.as_ref(),
                &identity,
                &identity.view_ids[0],
                &output_schema,
                2,
            )
            .unwrap(),
            QuerySortMode::RowSort,
        ),
        expected
    );

    let retract_last_group_member = IntTable {
        rows: vec![vec![2, 2]],
        ..source.clone()
    };
    let changes = restored
        .apply_changes(
            3,
            EpochIdempotencyKey::new("renamed-group-key-retract-last").unwrap(),
            vec![relation_delta(
                &catalog,
                &retract_last_group_member,
                &[-1],
                4,
                5,
            )],
        )
        .unwrap();
    source.rows.retain(|row| row != &[2, 2]);
    assert_eq!(changes.output_deltas[0].delta.net_rows().unwrap().len(), 1);
    let expected = apply_sort_mode(
        datafusion_query_rows(&source, sql).await,
        QuerySortMode::RowSort,
    );
    assert_eq!(expected, vec![vec![3]]);
    assert_eq!(
        apply_sort_mode(
            snapshot_rows(
                restored.as_ref(),
                &identity,
                &identity.view_ids[0],
                &output_schema,
                3,
            )
            .unwrap(),
            QuerySortMode::RowSort,
        ),
        expected
    );
}

fn standing_identity(sql: &str, view_id: &str) -> StandingProgramIdentity {
    StandingProgramIdentity {
        tenant_id: "datafusion-slt".into(),
        program_id: "fixed-integer-adapter".into(),
        view_ids: vec![view_id.into()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: format!("sha256:{}", "1".repeat(64)),
        output_schema_hash: format!("sha256:{}", "2".repeat(64)),
        planner_identity: "velorix-logical-view-planner@1".into(),
        builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
            name: CRATE_NAME.into(),
            version: env!("CARGO_PKG_VERSION").into(),
        }],
        runtime_capabilities: vec!["materialized-view-runtime-v1".into()],
        runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
        checkpoint_codec_identity: "velorix-standing-program-checkpoint-v1".into(),
        native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
    }
}

fn snapshot_rows(
    runtime: &(dyn StandingProgramRuntime + Send),
    identity: &StandingProgramIdentity,
    view_id: &str,
    _schema: &RelationSchema,
    epoch: u64,
) -> Result<IntRows, DynError> {
    let page = runtime.materialized_view_page(
        ScopedViewId {
            tenant_id: identity.tenant_id.clone(),
            program_id: identity.program_id.clone(),
            view_id: view_id.into(),
        },
        SnapshotPageRequest {
            committed_epoch: Some(epoch),
            page_token: None,
            max_rows: None,
        },
    )?;
    read_int_rows(&page.batches).map_err(|error| format!("OUTPUT_BLOCKED: {error}").into())
}

fn snapshot_slt_rows(
    runtime: &(dyn StandingProgramRuntime + Send),
    identity: &StandingProgramIdentity,
    view_id: &str,
    _schema: &RelationSchema,
    expected_types: &str,
    epoch: u64,
) -> Result<SltRows, DynError> {
    let page = runtime.materialized_view_page(
        ScopedViewId {
            tenant_id: identity.tenant_id.clone(),
            program_id: identity.program_id.clone(),
            view_id: view_id.into(),
        },
        SnapshotPageRequest {
            committed_epoch: Some(epoch),
            page_token: None,
            max_rows: None,
        },
    )?;
    for batch in &page.batches {
        validate_slt_output_types(
            expected_types,
            &batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.data_type().clone())
                .collect::<Vec<_>>(),
        )?;
    }
    read_slt_rows(&page.batches).map_err(|error| format!("OUTPUT_BLOCKED: {error}").into())
}

fn read_int_rows(batches: &[RecordBatch]) -> Result<IntRows, String> {
    batches.iter().try_fold(Vec::new(), |mut rows, batch| {
        let batch_rows = (0..batch.num_rows())
            .map(|row| {
                (0..batch.num_columns())
                    .map(|column| integer_value(batch.column(column).as_ref(), row))
                    .collect::<Result<Vec<_>, _>>()
            })
            .collect::<Result<Vec<_>, _>>()?;
        rows.extend(batch_rows);
        Ok(rows)
    })
}

fn read_slt_rows(batches: &[RecordBatch]) -> Result<SltRows, String> {
    batches.iter().try_fold(Vec::new(), |mut rows, batch| {
        let batch_rows = (0..batch.num_rows())
            .map(|row| {
                (0..batch.num_columns())
                    .map(|column| {
                        let array = batch.column(column).as_ref();
                        if array.is_null(row) {
                            return Ok(SltValue::Null);
                        }
                        if let Some(strings) = array.as_any().downcast_ref::<StringArray>() {
                            return Ok(SltValue::Text(strings.value(row).to_string()));
                        }
                        if let Some(strings) = array
                            .as_any()
                            .downcast_ref::<arrow::array::StringViewArray>()
                        {
                            return Ok(SltValue::Text(strings.value(row).to_string()));
                        }
                        if let Some(strings) = array
                            .as_any()
                            .downcast_ref::<arrow::array::LargeStringArray>()
                        {
                            return Ok(SltValue::Text(strings.value(row).to_string()));
                        }
                        integer_value(array, row).map(SltValue::Integer)
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .collect::<Result<Vec<_>, _>>()?;
        rows.extend(batch_rows);
        Ok(rows)
    })
}

fn integer_value(array: &dyn Array, row: usize) -> Result<i64, String> {
    if array.is_null(row) {
        return Err(format!("NULL integer output at row {row}"));
    }
    macro_rules! signed {
        ($ty:ty) => {
            if let Some(values) = array.as_any().downcast_ref::<$ty>() {
                return Ok(values.value(row) as i64);
            }
        };
    }
    macro_rules! unsigned {
        ($ty:ty) => {
            if let Some(values) = array.as_any().downcast_ref::<$ty>() {
                return i64::try_from(values.value(row))
                    .map_err(|_| format!("integer output at row {row} exceeds i64::MAX"));
            }
        };
    }
    signed!(arrow::array::Int8Array);
    signed!(arrow::array::Int16Array);
    signed!(arrow::array::Int32Array);
    signed!(Int64Array);
    unsigned!(arrow::array::UInt8Array);
    unsigned!(arrow::array::UInt16Array);
    unsigned!(arrow::array::UInt32Array);
    unsigned!(arrow::array::UInt64Array);
    Err(format!(
        "unsupported integer output type {:?}",
        array.data_type()
    ))
}

fn output_relation_schema(
    input: &RelationSchema,
    schema: &datafusion::common::DFSchema,
    sql: &str,
) -> Result<RelationSchema, String> {
    if schema.fields().is_empty() {
        return Err("query has no output columns".into());
    }
    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            let data_type = match field.data_type() {
                DataType::Int8 => SqlDataType::Int8,
                DataType::Int16 => SqlDataType::Int16,
                DataType::Int32 => SqlDataType::Int32,
                DataType::Int64 => SqlDataType::Int64,
                DataType::UInt8 => SqlDataType::UInt8,
                DataType::UInt16 => SqlDataType::UInt16,
                DataType::UInt32 => SqlDataType::UInt32,
                DataType::UInt64 => SqlDataType::UInt64,
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => SqlDataType::Utf8,
                other => return Err(format!("unsupported output type {other}")),
            };
            Ok(ColumnSchema {
                name: field.name().clone(),
                data_type,
                nullable: field.is_nullable(),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let key_name = columns[0].name.clone();
    let mut output = input.clone();
    output.relation_id = format!("{}_output", input.relation_id);
    output.relation_name = format!("{}_output", input.relation_name);
    output.relation_version = "v1".into();
    output.schema_fingerprint = format!("sha256:{}", "0".repeat(64));
    output.columns = columns;
    output.primary_key = match (sql_has_group_by(sql), sql_has_aggregate_projection(sql)) {
        (true, false) => Vec::new(),
        (true, true) => vec![key_name],
        (false, true) => Vec::new(),
        (false, false) if sql_projects_first_input_key(sql, input) => vec![key_name],
        (false, false) => Vec::new(),
    };
    Ok(output)
}

fn sql_projects_first_input_key(sql: &str, input: &RelationSchema) -> bool {
    let [key] = input.primary_key.as_slice() else {
        return false;
    };
    let Ok(Statement::Query(query)) = parse_one(sql) else {
        return false;
    };
    let Some(select) = query.body.as_select() else {
        return false;
    };
    match select.projection.first() {
        Some(SelectItem::Wildcard(_)) => input
            .columns
            .first()
            .is_some_and(|column| &column.name == key),
        Some(SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }) => {
            match expr {
                Expr::Identifier(name) => name.value.eq_ignore_ascii_case(key),
                Expr::CompoundIdentifier(names) => names
                    .last()
                    .is_some_and(|name| name.value.eq_ignore_ascii_case(key)),
                _ => false,
            }
        }
        _ => false,
    }
}

fn sql_has_aggregate_projection(sql: &str) -> bool {
    let Ok(Statement::Query(query)) = parse_one(sql) else {
        return false;
    };
    query.body.as_select().is_some_and(|select| {
        select.projection.iter().any(|item| {
            let expr = match item {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
                _ => return false,
            };
            let Expr::Function(function) = expr else {
                return false;
            };
            matches!(
                function.name.to_string().to_ascii_uppercase().as_str(),
                "SUM" | "COUNT" | "MIN" | "MAX" | "AVG"
            )
        })
    })
}

fn sql_has_group_by(sql: &str) -> bool {
    let Ok(Statement::Query(query)) = parse_one(sql) else {
        return false;
    };
    query.body.as_select().is_some_and(|select| {
        matches!(&select.group_by, GroupByExpr::Expressions(expressions, _) if !expressions.is_empty())
    })
}
