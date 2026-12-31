#[cfg(test)]
#[path = "support/datafusion_fixture_policy.rs"]
mod datafusion_fixture_policy;

#[path = "support/slt_source_dependencies.rs"]
mod slt_source_dependencies;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use arrow::{
    array::{Array, ArrayRef, Int32Array, Int64Array, StringArray},
    datatypes::{DataType, Decimal128Type, DecimalType, Field, Schema},
    record_batch::RecordBatch,
    util::display::{ArrayFormatter, FormatOptions},
};
use datafusion::{
    prelude::SessionContext,
    sql::sqlparser::{
        ast::{
            BinaryOperator, CastKind, ColumnOption, Expr, GroupByExpr, SelectItem, SetExpr,
            Statement, UnaryOperator, Value as SqlValue,
        },
        dialect::GenericDialect,
        parser::Parser,
    },
};
use sqllogictest::{ColumnType, Record};
use velorix_core::{
    relation::{
        ArrowPhysicalTypeV1, DictionaryKeyTypeV1, RelationColumnV1, RelationOperationV1,
        RelationSemanticRoleV1, VelorixLogicalTypeV1, VelorixRelationCatalogV1,
        VelorixRelationSchemaV1, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
    },
    standing_program::{
        BuiltinRuntimeIdentity, EpochIdempotencyKey, NativeCodePolicy, RelationInputBatch,
        RelationInputEncodingV1, ScopedViewId, SnapshotPageRequest, StandingProgramIdentity,
        StandingProgramRuntime,
    },
    view_contract::{
        catalog_input_relation_schema, stable_bytes_hash, ColumnSchema, RelationSchema, SqlDataType,
    },
    view_plan::{
        generic_dag::infer_generic_dag_output_columns, lower_supported_sql_to_logical_plan,
        supported_singleton_aggregate_output_columns, supported_typed_map_output_columns,
        supported_view_plan_aggregate_outputs, supported_view_plan_group_keys,
        validate_supported_constant_sql, validate_supported_filter_project_sql,
        validate_supported_typed_join_project_sql, validate_supported_typed_map_sql,
        validate_supported_view_sql, OutputSortKey, SupportedAggregateInputRelationSide,
        SupportedAggregateOutputIdentity, SupportedJoinKind, VelorixLogicalViewExecutionV1,
        VelorixLogicalViewPlanV1, ViewPlanError,
    },
};
use velorix_runtime::materialized_view_runtime::{
    create_standing_runtime_with_logical_plan_and_catalogs,
    create_standing_runtime_with_logical_plan_and_catalogs_with_limits,
    create_standing_runtime_with_sql_and_catalogs, restore_standing_runtime,
    restore_standing_runtime_with_limits, validate_native_dag_capability, RuntimeResourceLimits,
    CRATE_NAME,
};

const FIXTURE: &str = include_str!("fixtures/datafusion_ddl_users.slt");

type DynError = Box<dyn std::error::Error + Send + Sync>;

type IntRows = Vec<Vec<i64>>;
type SltRows = Vec<Vec<SltValue>>;
type DeclaredCtasData = (Vec<String>, Vec<SltColumnType>, Vec<bool>, SltRows);

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum SltValue {
    Boolean(bool),
    Integer(i64),
    Unsigned(u64),
    Float32(u32),
    Float64(u64),
    Decimal(i128, i8),
    Binary(Vec<u8>),
    // Arrow display is the SLT wire representation, not an equality key:
    // a null element and the string "NULL" can render identically.
    List(Vec<SltValue>, String),
    Struct(Vec<SltValue>, String),
    Text(String),
    Null,
}

impl SltValue {
    fn render(&self) -> String {
        self.render_profile(false)
    }

    fn render_profile(&self, spark: bool) -> String {
        match self {
            Self::Boolean(value) => value.to_string(),
            Self::Integer(value) => value.to_string(),
            Self::Unsigned(value) => value.to_string(),
            Self::Float32(bits) => render_slt_float(f32::from_bits(*bits)),
            // DataFusion 56 engines/conversion.rs: spark_f64_to_str.
            Self::Float64(bits) if spark => render_slt_float_digits(f64::from_bits(*bits), 15),
            Self::Float64(bits) => render_slt_float(f64::from_bits(*bits)),
            // DataFusion 56 arrow_decimal_to_str uses the result array's scale
            // in both profiles. Spark's ROUND keeps its input scale in the UDF,
            // not by padding an already reduced result in the formatter.
            Self::Decimal(unscaled, scale) => {
                Decimal128Type::format_decimal(*unscaled, u8::MAX, *scale)
            }
            // Hex is the SLT wire representation only. Keep bytes for oracle
            // comparison, CTAS re-registration and all subsequent operations.
            Self::Binary(bytes) => hex::encode(bytes),
            Self::List(_, display) | Self::Struct(_, display) => display.clone(),
            Self::Text(value) if value.is_empty() => "(empty)".into(),
            Self::Text(value) => value.trim_end_matches('\n').replace('\0', "\\0"),
            Self::Null => "NULL".into(),
        }
    }
}

// Adapted from Apache DataFusion 55.1.0 (Apache-2.0),
// sqllogictest/engines/conversion.rs: f32/f64_to_str
// and big_decimal_to_str; keep BigDecimal pinned to the existing 0.4.10 lock entry.
fn render_slt_float(value: impl std::fmt::Display) -> String {
    render_slt_float_digits(value, 12)
}

fn render_slt_float_digits(value: impl std::fmt::Display, digits: i64) -> String {
    let text = value.to_string();
    match text.as_str() {
        "NaN" => "NaN".into(),
        "inf" => "Infinity".into(),
        "-inf" => "-Infinity".into(),
        _ => text
            .parse::<bigdecimal::BigDecimal>()
            .expect("finite float Display must be a decimal")
            .round(digits)
            .normalized()
            .to_plain_string(),
    }
}

fn slt_runtime_rows_match(actual: &SltRows, oracle: &SltRows) -> bool {
    actual.len() == oracle.len()
        && actual.iter().zip(oracle).all(|(actual, oracle)| {
            actual.len() == oracle.len()
                && actual
                    .iter()
                    .zip(oracle)
                    .all(|(actual, oracle)| match (actual, oracle) {
                        (SltValue::Float32(_), SltValue::Float32(_))
                        | (SltValue::Float64(_), SltValue::Float64(_)) => {
                            actual.render() == oracle.render()
                        }
                        _ => actual == oracle,
                    })
        })
}

fn slt_runtime_rows_match_unordered(actual: &SltRows, oracle: &SltRows) -> bool {
    let actual = apply_slt_sort_mode(actual.clone(), QuerySortMode::RowSort);
    let oracle = apply_slt_sort_mode(oracle.clone(), QuerySortMode::RowSort);
    slt_runtime_rows_match(&actual, &oracle)
}

fn ordered_snapshot_policy_difference(
    actual: &SltRows,
    expected: &SltRows,
    ordered_sql_result: bool,
) -> Option<String> {
    if !ordered_sql_result
        || slt_runtime_rows_match(actual, expected)
        || !slt_runtime_rows_match_unordered(actual, expected)
    {
        return None;
    }

    let render_rows = |rows: &SltRows| {
        rows.iter()
            .map(|row| row.iter().map(SltValue::render).collect::<Vec<_>>())
            .collect::<Vec<_>>()
    };
    Some(format!(
        "POLICY_DIFFERENCE:{}",
        serde_json::json!({
            "kind": "materialized_snapshot_order_is_not_sql_order",
            "rows_equal_as_unordered_multiset": true,
            "snapshot_order": "canonical materialized key order",
            "public_api_order_by_verified": false,
            "snapshot_rows": render_rows(actual),
            "expected_sql_rows": render_rows(expected),
        })
    ))
}

fn ctas_typed_bags_match(native: &SltRows, oracle: &SltRows) -> bool {
    let mut native = native.clone();
    let mut oracle = oracle.clone();
    native.sort();
    oracle.sort();
    native == oracle
}

fn ctas_adaptation_mismatch(reason: &str) -> bool {
    reason.starts_with("CTAS_NATIVE_ORACLE_MISMATCH:")
}

const CTAS_RUNTIME_FAILURE: &str = "CTAS_NATIVE_RUNTIME_FAILURE:";

fn ctas_adaptation_failed(reason: &str) -> bool {
    ctas_adaptation_mismatch(reason) || reason.starts_with(CTAS_RUNTIME_FAILURE)
}

fn ctas_runtime_failure(sql: &str, stage: &str, error: impl std::fmt::Display) -> AdapterBlocked {
    blocked(sql, &format!("{CTAS_RUNTIME_FAILURE} {stage}: {error}"))
}

// Both runtime builders mark unsupported SQL explicitly. A failure to create
// an admitted runtime must not be reported as an unsupported prerequisite.
fn ctas_creation_error(sql: &str, reason: &str) -> AdapterBlocked {
    if reason.starts_with("ADMISSION_REJECT:") {
        blocked(sql, &format!("native CTAS admission: {reason}"))
    } else if reason.starts_with("ADAPTER_BLOCKED:") {
        blocked(sql, reason)
    } else {
        ctas_runtime_failure(sql, "creation", reason)
    }
}

const CTAS_SCHEMA_MISMATCH: &str =
    "CTAS_NATIVE_ORACLE_MISMATCH: native CTAS schema differs from original oracle table";

#[test]
fn ctas_schema_disagreement_is_failure_not_unsupported_preparation() {
    assert!(ctas_adaptation_mismatch(CTAS_SCHEMA_MISMATCH));
    assert!(ctas_adaptation_failed(CTAS_SCHEMA_MISMATCH));
    for (reason, is_mismatch) in [
        (
            "CTAS_NATIVE_ORACLE_MISMATCH: native and oracle row bags differ",
            true,
        ),
        ("native CTAS admission: unsupported", false),
        ("unsupported native CTAS output type", false),
        ("oracle CTAS: unsupported statement", false),
    ] {
        assert_eq!(ctas_adaptation_mismatch(reason), is_mismatch, "{reason}");
        assert_eq!(ctas_adaptation_failed(reason), is_mismatch, "{reason}");
    }
}

#[test]
fn ctas_creation_preserves_runtime_failure_without_promoting_admission_rejection() {
    let sql = "CREATE TABLE prepared AS SELECT 1 AS n";
    let error = ctas_creation_error(sql, "RUNTIME_SETUP: invalid projection");
    assert_eq!(error.sql, sql);
    assert!(ctas_adaptation_failed(&error.reason));
    assert!(!ctas_adaptation_mismatch(&error.reason));
    assert_eq!(
        error.reason,
        "CTAS_NATIVE_RUNTIME_FAILURE: creation: RUNTIME_SETUP: invalid projection"
    );
    let unsupported = ctas_creation_error(sql, "ADMISSION_REJECT: unsupported function");
    assert!(!ctas_adaptation_failed(&unsupported.reason));
}

#[test]
fn native_ctas_output_contract_violations_are_runtime_failures() {
    let sql = "CREATE TABLE prepared AS SELECT 1 AS n";
    let (_, schema, _) = source_free_runtime("SELECT 1 AS n").unwrap();
    let batch = |values: ArrayRef| RecordBatch::try_from_iter([("n", values)]).unwrap();
    let valid = batch(Arc::new(Int64Array::from(vec![1])));
    validate_native_ctas_output(sql, &schema, &[valid]).unwrap();
    for (bad, detail) in [
        (
            batch(Arc::new(StringArray::from(vec!["1"]))),
            "physical schema: SLT_TYPE_MISMATCH:",
        ),
        (
            batch(Arc::new(Int64Array::from(vec![None::<i64>]))),
            "nullability: native CTAS: non-nullable column 0 contains NULL",
        ),
    ] {
        let error = validate_native_ctas_output(sql, &schema, &[bad]).unwrap_err();
        assert_eq!(error.sql, sql);
        assert!(ctas_adaptation_failed(&error.reason));
        assert!(error.reason.starts_with(CTAS_RUNTIME_FAILURE));
        assert!(error.reason.contains(detail), "{}", error.reason);
    }
}

#[tokio::test]
async fn fixture_fails_on_ctas_initialization_but_blocks_unsupported_setup() {
    let fixture = |expr: &str| {
        format!("statement ok\nCREATE TABLE prepared AS SELECT {expr} AS n;\n\nquery I\nSELECT n FROM prepared;\n----\n1\n")
    };
    let report = run_slt_fixture(&fixture("abs((-128)::TINYINT)")).await;
    assert_eq!(report.counts.mismatch, 1, "{:?}", report.records);
    assert_eq!(report.counts.adapter_blocked, 0);
    assert!(report.records[0]
        .detail
        .contains("CTAS_NATIVE_RUNTIME_FAILURE: initialization: integer overflow in ABS for Int8"));
    assert!(assert_suite_has_no_mismatches(report.counts).is_err());

    let unsupported = run_slt_fixture(&fixture("random()")).await;
    assert_eq!(
        unsupported.counts.adapter_blocked, 1,
        "{:?}",
        unsupported.records
    );
    assert_eq!(unsupported.counts.mismatch, 0);
    assert!(unsupported.records[0]
        .detail
        .contains("native CTAS admission: ADMISSION_REJECT:"));
}

#[test]
fn ctas_typed_bags_preserve_values_nulls_and_multiplicity() {
    let one = vec![vec![SltValue::Integer(1)]];
    assert!(!ctas_typed_bags_match(
        &one,
        &vec![vec![SltValue::Integer(2)]]
    ));
    assert!(!ctas_typed_bags_match(
        &vec![vec![SltValue::Null]],
        &vec![vec![SltValue::Text("NULL".into())]]
    ));
    assert!(ctas_typed_bags_match(&Vec::new(), &Vec::new()));
    assert!(!ctas_typed_bags_match(
        &vec![one[0].clone(), one[0].clone()],
        &one
    ));
    assert!(ctas_typed_bags_match(
        &vec![one[0].clone(), vec![SltValue::Null], one[0].clone()],
        &vec![one[0].clone(), one[0].clone(), vec![SltValue::Null]]
    ));
    assert!(ctas_adaptation_mismatch(
        "CTAS_NATIVE_ORACLE_MISMATCH: values"
    ));
    assert!(!ctas_adaptation_mismatch(
        "native CTAS admission: unsupported"
    ));
}

#[tokio::test]
async fn ctas_typed_bag_comparison_uses_original_values_setup() {
    let setup =
        "CREATE TABLE prepared AS VALUES (1, 'NULL'), (1, CAST(NULL AS VARCHAR)), (1, 'NULL');";
    let source = format!(
        "statement ok\n{setup}\n\nquery IT rowsort\nSELECT * FROM prepared;\n----\n1 NULL\n1 NULL\n1 NULL\n"
    );
    let case = adapt_blocks(&parse_slt(&source).unwrap()).unwrap();
    let oracle = SessionContext::new();
    oracle.sql(setup).await.unwrap().collect().await.unwrap();
    let batches = oracle
        .table("prepared")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let oracle_rows = read_slt_rows(&batches).unwrap();
    assert!(ctas_typed_bags_match(&case.tables[0].rows, &oracle_rows));
    let mut wrong = case.tables[0].rows.clone();
    wrong[0][0] = SltValue::Integer(2);
    assert!(!ctas_typed_bags_match(&wrong, &oracle_rows));
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum SltColumnType {
    List(Box<SltColumnType>),
    // Only positional DF56 STRUCT fields c0, c1, ... with exact nullability.
    Struct(Vec<(SltColumnType, bool)>),
    Date32,
    Date64,
    Time32Second,
    Time32Millisecond,
    Time64Microsecond,
    Time64Nanosecond,
    TimestampNanosecond,
    NativeTimestamp(arrow::datatypes::TimeUnit, Option<Arc<str>>),
    Boolean,
    Integer,
    Int8,
    Int16,
    Int32,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    Decimal128 { precision: u8, scale: u8 },
    Binary,
    FixedSizeBinary(i32),
    BinaryView,
    LargeBinary,
    Text,
    LargeText,
    TextView,
    TextDictionary(DataType),
}

impl SltColumnType {
    fn arrow_type(&self) -> DataType {
        match self {
            Self::List(element) => {
                DataType::List(Arc::new(Field::new("item", element.arrow_type(), true)))
            }
            Self::Struct(fields) => DataType::Struct(
                fields
                    .iter()
                    .enumerate()
                    .map(|(i, (kind, nullable))| {
                        Field::new(format!("c{i}"), kind.arrow_type(), *nullable)
                    })
                    .collect::<Vec<_>>()
                    .into(),
            ),
            Self::Boolean => DataType::Boolean,
            Self::Date32 => DataType::Date32,
            Self::Date64 => DataType::Date64,
            Self::Time32Second => DataType::Time32(arrow::datatypes::TimeUnit::Second),
            Self::Time32Millisecond => DataType::Time32(arrow::datatypes::TimeUnit::Millisecond),
            Self::Time64Microsecond => DataType::Time64(arrow::datatypes::TimeUnit::Microsecond),
            Self::Time64Nanosecond => DataType::Time64(arrow::datatypes::TimeUnit::Nanosecond),
            Self::NativeTimestamp(unit, zone) => DataType::Timestamp(*unit, zone.clone()),
            Self::TimestampNanosecond => {
                DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None)
            }
            Self::Integer => DataType::Int64,
            Self::Int8 => DataType::Int8,
            Self::Int16 => DataType::Int16,
            Self::Int32 => DataType::Int32,
            Self::UInt8 => DataType::UInt8,
            Self::UInt16 => DataType::UInt16,
            Self::UInt32 => DataType::UInt32,
            Self::UInt64 => DataType::UInt64,
            Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Decimal128 { precision, scale } => {
                DataType::Decimal128(*precision, i8::try_from(*scale).expect("decimal scale"))
            }
            Self::Binary => DataType::Binary,
            Self::FixedSizeBinary(width) => DataType::FixedSizeBinary(*width),
            Self::BinaryView => DataType::BinaryView,
            Self::LargeBinary => DataType::LargeBinary,
            Self::Text => DataType::Utf8,
            Self::LargeText => DataType::LargeUtf8,
            Self::TextView => DataType::Utf8View,
            Self::TextDictionary(ty) => ty.clone(),
        }
    }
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
    external: bool,
}

#[derive(Debug)]
struct AdaptedCase {
    tables: Vec<SltTable>,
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
                match adapt_blocks_with_native_ctas(&prefix).await {
                    Err(blocked) => {
                        if blocked.sql != query_sql {
                            prerequisite_blocked = true;
                        }
                        record_outcome(
                            &mut report,
                            if ctas_adaptation_failed(&blocked.reason) {
                                FixtureOutcome::Mismatch
                            } else {
                                FixtureOutcome::AdapterBlocked
                            },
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
                            } else if detail.starts_with("ADAPTER_BLOCKED:")
                                || detail.starts_with("UNSUPPORTED_CONFIGURATION:")
                                || detail.starts_with("ORACLE_BLOCKED:")
                                || detail.starts_with("OUTPUT_BLOCKED:")
                                || detail.starts_with("RUNTIME_SNAPSHOT: OUTPUT_BLOCKED:")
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
                            _ => None,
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
    let actual_rows = execute_native_case(case).await?;
    let actual_rendered_rows = render_slt_rows(&actual_rows);
    let ordered_sql_result =
        case.sort_mode == QuerySortMode::NoSort && query_has_order_by(&case.query_sql);
    if !slt_expected_rows_match(
        &actual_rows,
        &case.expected,
        &case.expected_raw,
        &case.expected_types,
        case.sort_mode == QuerySortMode::NoSort && !query_has_order_by(&case.query_sql),
    ) {
        if let Some(evidence) =
            ordered_snapshot_policy_difference(&actual_rows, &case.expected, ordered_sql_result)
        {
            return Err(evidence.into());
        }
        return Err(format!(
            "runtime/SLT mismatch: {actual_rendered_rows:?} vs {:?}",
            case.expected_raw
        )
        .into());
    }
    Ok(actual_rows)
}

fn expected_real_key(raw: &str, expected: &SltValue) -> String {
    raw.parse::<bigdecimal::BigDecimal>()
        .map(|value| value.normalized().to_plain_string())
        .unwrap_or_else(|_| expected.render())
}

fn slt_expected_rows_match(
    actual: &[Vec<SltValue>],
    expected: &[Vec<SltValue>],
    raw: &[String],
    types: &str,
    unordered: bool,
) -> bool {
    if actual.len() != expected.len() || expected.len() != raw.len() {
        return false;
    }
    let mut actual_order = (0..actual.len()).collect::<Vec<_>>();
    let mut expected_order = (0..expected.len()).collect::<Vec<_>>();
    if unordered {
        actual_order.sort_by_cached_key(|index| slt_row_order_key(&actual[*index]));
        // R covers both floats and decimals. Only floats use normalized keys.
        let decimal_columns = (0..types.len())
            .map(|i| {
                actual
                    .iter()
                    .any(|row| matches!(row.get(i), Some(SltValue::Decimal(..))))
            })
            .collect::<Vec<_>>();
        expected_order.sort_by_cached_key(|index| {
            expected[*index]
                .iter()
                .zip(raw[*index].split_whitespace())
                .zip(types.chars())
                .zip(&decimal_columns)
                .map(|(((value, cell), kind), decimal)| {
                    if *decimal {
                        cell.to_owned()
                    } else if kind == 'R' {
                        expected_real_key(cell, value)
                    } else {
                        value.render()
                    }
                })
                .collect::<Vec<_>>()
        });
    }
    actual_order
        .into_iter()
        .zip(expected_order)
        .all(|(actual_index, expected_index)| {
            let actual = &actual[actual_index];
            let expected = &expected[expected_index];
            let raw = &raw[expected_index];
            let cells: Vec<_> = raw.split_whitespace().collect();
            if actual.len() != types.len()
                || expected.len() != types.len()
                || cells.len() != types.len()
            {
                return false;
            }
            actual
                .iter()
                .zip(expected)
                .zip(cells)
                .zip(types.chars())
                .all(
                    |(((actual, expected), raw), kind)| match (kind, expected, actual) {
                        (
                            'R',
                            SltValue::Float64(_),
                            SltValue::Float32(_) | SltValue::Float64(_),
                        ) => actual.render() == expected_real_key(raw, expected),
                        ('R', SltValue::Float64(_), SltValue::Decimal(..)) => {
                            actual.render() == raw
                        }
                        ('R', SltValue::Null, SltValue::Null) => true,
                        ('R', _, _) => false,
                        _ => actual.render() == raw,
                    },
                )
        })
}

fn slt_row_order_key(row: &[SltValue]) -> Vec<String> {
    row.iter().map(SltValue::render).collect()
}

#[test]
fn decimal_rendering_uses_arrow_result_scale_in_normal_and_spark_profiles() {
    use arrow::array::Decimal128Array;

    for (precision, scale, unscaled, expected) in [
        (2, 0, 3, "3"),
        (2, 1, 30, "3.0"),
        (2, 1, -30, "-3.0"),
        (10, 1, 0, "0.0"),
        (10, 2, 235, "2.35"),
        (10, 3, 2350, "2.350"),
        (38, 18, 1_000_000_000_000_000_010, "1.000000000000000010"),
    ] {
        let array = Decimal128Array::from(vec![Some(unscaled), None])
            .with_precision_and_scale(precision, scale)
            .unwrap();
        let batch = RecordBatch::try_from_iter([("n", Arc::new(array) as ArrayRef)]).unwrap();
        let rows = read_slt_rows(&[batch]).unwrap();
        for spark in [false, true] {
            assert_eq!(rows[0][0].render_profile(spark), expected);
            assert_eq!(rows[1][0].render_profile(spark), "NULL");
        }
    }
}

#[test]
fn float_normalization_follows_session_not_function_name() {
    let value = SltValue::Float64(std::f64::consts::FRAC_PI_4.to_bits());
    assert_eq!(value.render(), "0.785398163397");
    assert_eq!(value.render_profile(true), "0.785398163397448");
    let adjacent = SltValue::Float64(4.140000000000001_f64.to_bits());
    assert_eq!(adjacent.render_profile(true), "4.140000000000001");
    assert_eq!(adjacent.render(), "4.14");
}

#[test]
fn slt_expected_rows_normalize_only_real_values() {
    let check = |types: &str, raw: &str, actual: Vec<SltValue>| {
        let raw = vec![raw.to_string()];
        let expected = parse_slt_expected_rows(types, &raw).unwrap();
        let before = raw.clone();
        let matches = slt_expected_rows_match(&[actual], &expected, &raw, types, false);
        assert_eq!(raw, before);
        matches
    };
    assert!(check(
        "IR",
        "6 2.0",
        vec![SltValue::Integer(6), SltValue::Float64(2.0_f64.to_bits())]
    ));
    assert!(check(
        "R",
        "2.0",
        vec![SltValue::Float32(2.0_f32.to_bits())]
    ));
    assert!(check("R", "NULL", vec![SltValue::Null]));
    assert!(!check(
        "R",
        "NULL",
        vec![SltValue::Float64(0.0_f64.to_bits())]
    ));
    assert!(!check(
        "R",
        "2.000000000001",
        vec![SltValue::Float64(2.0_f64.to_bits())]
    ));
    assert!(!check(
        "R",
        "2.0000000000001",
        vec![SltValue::Float64(2.0_f64.to_bits())]
    ));
    assert!(!check("I", "02", vec![SltValue::Integer(2)]));
    assert!(!check("T", "2.0", vec![SltValue::Text("2".into())]));
}

#[tokio::test]
async fn source_free_slt_cases_use_native_runtime_and_restore() {
    for fixture in [
        "query IB rowsort\nSELECT n, n IN (2, NULL) AS matched FROM (VALUES (1), (2), (2), (NULL)) AS v(n);\n----\n1 NULL\n2 true\n2 true\nNULL NULL\n",
        "query BBBBB\nSELECT 1 IN (NULL,1,1) AS a, 1 NOT IN (NULL,2) AS b, NULL IN (NULL) AS c, 1 NOT IN (2,3) AS d, 1 IN (2,3) AS e;\n----\ntrue NULL NULL true false\n",
        "query I\nSELECT 1;\n----\n1\n",
        "query T\nSELECT lower('ABC');\n----\nabc\n",
        "query I\nSELECT CAST(NULL AS BIGINT);\n----\nNULL\n",
        "query II\nSELECT count(1 + 1), sum(2);\n----\n1 2\n",
        "query I\nSELECT count(*);\n----\n1\n",
        "query I\nSELECT count(NULL);\n----\n0\n",
        "query I\nSELECT sum(CAST(NULL AS BIGINT));\n----\nNULL\n",
        "query ?\nSELECT 1;\n----\n1\n",
        "query ?\nSELECT lower('ABC');\n----\nabc\n",
        "query I label-4\nSELECT 1;\n----\n1\n",
        "query I rowsort\nSELECT n FROM (SELECT 1 AS n UNION ALL SELECT 2) AS v;\n----\n1\n2\n",
        "query I rowsort\nVALUES (1), (1), (NULL);\n----\n1\n1\nNULL\n",
        "query IT rowsort\nSELECT * FROM (VALUES (1, 'x'), (1, 'x'), (NULL, 'y')) AS v(n, label);\n----\n1 x\n1 x\nNULL y\n",
        "query I rowsort\nSELECT * FROM (VALUES (1), (2)) AS v(n) WHERE false;\n----\n",
        "query IR\nSELECT SUM(n), AVG(n) FROM (VALUES (1), (2), (3)) AS v(n);\n----\n6 2.0\n",
        "query R\nselect quantile_cont(col0, 0.75 order by col0)\nfrom values (1, 3), (2, 2), (3, 1) t(col0, col1);\n----\n2.5\n",
        "query R\nselect quantile_cont(col0, 0.75 order by col0 desc)\nfrom values (1, 3), (2, 2), (3, 1) t(col0, col1);\n----\n1.5\n",
        "query R\nselect quantile_cont(0.75 order by col0)\nfrom values (1, 3), (2, 2), (3, 1) t(col0, col1);\n----\n2.5\n",
        "query R\nselect quantile_cont(0.75 order by col0 desc)\nfrom values (1, 3), (2, 2), (3, 1) t(col0, col1);\n----\n1.5\n",
        "query R\nselect quantile_cont(0.75) within group (order by col0)\nfrom values (1), (2), (3) t(col0);\n----\n2.5\n",
    ] {
        let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
        assert!(
            required_slt_tables(&case.query_sql, &case.tables)
                .unwrap()
                .is_empty()
        );
        execute_case(&case)
            .await
            .unwrap_or_else(|error| panic!("{fixture}: {error}"));
    }
    for sql in ["SELECT missing", "SELECT t.missing", "SELECT random()"] {
        let fixture = format!("query I\n{sql};\n----\n1\n");
        let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
        let error = execute_native_case(&case).await.unwrap_err().to_string();
        assert!(error.starts_with("ADMISSION_REJECT:"), "{sql}: {error}");
    }
    assert!(required_slt_tables("SELECT x FROM missing", &[]).is_err());
}

#[test]
fn slt_accepts_any_date_and_timestamp_expectations() {
    for (fixture, expected_types, arrow_types) in [
        ("query ?\nSELECT 1;\n----\n1\n", "?", vec![DataType::Int64]),
        (
            "query D\nSELECT DATE '2001-09-28';\n----\n2001-09-28\n",
            "D",
            vec![DataType::Date32],
        ),
        (
            "query P\nSELECT TIMESTAMP '2000-01-01 00:00:00';\n----\n2000-01-01T00:00:00\n",
            "P",
            vec![DataType::Timestamp(
                arrow::datatypes::TimeUnit::Nanosecond,
                None,
            )],
        ),
    ] {
        let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
        assert_eq!(case.expected_types, expected_types);
        validate_slt_output_types(&case.expected_types, &arrow_types).unwrap();
    }
}

#[test]
fn source_free_derived_values_routing_keeps_table_and_join_guards() {
    for sql in [
        "SELECT * FROM (VALUES (1), (2)) AS v(n)",
        "SELECT * FROM (VALUES (1), (2)) AS v(n) WHERE false",
    ] {
        assert!(required_slt_tables(sql, &[]).unwrap().is_empty(), "{sql}");
    }
    for sql in [
        "SELECT * FROM missing",
        "SELECT * FROM (VALUES (1)) AS v(n) JOIN missing ON true",
    ] {
        assert!(required_slt_tables(sql, &[]).is_err(), "{sql}");
    }
}

#[test]
fn source_free_dependencies_do_not_claim_native_capability() {
    for sql in [
        "SELECT quantile_cont(x, 0.5) FILTER (WHERE x > 0) FROM (VALUES (1)) t(x)",
        "SELECT percentile_cont(x, 1 / 3) FROM (VALUES (1)) t(x)",
        "SELECT percentile_cont(x, CAST(0.5 AS DOUBLE)) FROM (VALUES (1)) t(x)",
        "SELECT quantile_cont(DISTINCT x, 0.5) FROM (VALUES (1)) t(x)",
        "SELECT * FROM (VALUES (1)) AS v(n) JOIN (VALUES (2)) AS w(n) ON true",
    ] {
        assert!(required_slt_tables(sql, &[]).unwrap().is_empty(), "{sql}");
        let error = match source_free_runtime(sql) {
            Ok(_) => panic!("unexpected native admission: {sql}"),
            Err(error) => error.to_string(),
        };
        assert!(error.starts_with("ADMISSION_REJECT:"), "{sql}: {error}");
    }
}

#[tokio::test]
async fn source_free_select_into_uses_native_input_and_original_oracle() {
    let setup = "SELECT * INTO cpu\nFROM (VALUES\n    ('host0', 90.1),\n    ('host1', 90.2),\n    ('host1', 90.4)\n  ) AS cpu (host, usage);";
    let fixture = format!("statement ok\n{setup}\n\nquery T\nSELECT host FROM cpu;\n----\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    assert_eq!(case.setup_sql, [setup]);
    assert_eq!(case.tables[0].columns, ["host", "usage"]);
    assert_eq!(
        case.tables[0].types,
        [SltColumnType::Text, SltColumnType::Float64]
    );
    assert_eq!(case.tables[0].rows.len(), 3);
    assert!(case.tables[0].rows.iter().any(|row| row
        == &vec![
            SltValue::Text("host0".into()),
            SltValue::Float64(90.1_f64.to_bits())
        ]));

    let setup = "SELECT * INTO items FROM (VALUES (1, 'x'), (1, 'x'), (NULL, 'y')) AS v(n, label);";
    let fixture = format!(
        "statement ok\n{setup}\n\nquery IT rowsort\nSELECT n, label FROM items;\n----\n1 x\n1 x\nNULL y\n"
    );
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    assert_eq!(case.setup_sql, [setup]);
    assert_eq!(case.tables[0].rows.len(), 3);
    execute_case(&case).await.unwrap();

    let setup = "SELECT * INTO empty_t FROM (VALUES (1)) AS v(n) WHERE false;";
    let fixture =
        format!("statement ok\n{setup}\n\nquery I rowsort\nSELECT n FROM empty_t;\n----\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    assert!(case.tables[0].rows.is_empty());
    let fixture = "statement ok\nSELECT * INTO appended FROM (VALUES (1)) AS v(n);\n\nstatement ok\nINSERT INTO appended VALUES (2);\n\nquery I rowsort\nSELECT n FROM appended;\n----\n1\n2\n";
    let case = adapt_blocks_with_native_ctas(&parse_slt(fixture).unwrap())
        .await
        .unwrap();
    assert_eq!(case.tables[0].rows.len(), 2);
    execute_case(&case).await.unwrap();
    for setup in [
        "SELECT * INTO t FROM absent;",
        "SELECT * INTO t FROM (VALUES (1)) v(n) JOIN absent ON true;",
        "SELECT * INTO schema.t FROM (VALUES (1)) v(n);",
        "SELECT random() INTO t;",
    ] {
        assert!(select_into_source(setup).is_err(), "{setup}");
    }
}

#[tokio::test]
async fn source_free_ctas_select_prepares_native_rows_without_rewriting_query() {
    let fixture = "statement ok\nCREATE TABLE prepared AS SELECT 1 AS n, CAST(NULL AS BIGINT) AS missing;\n\nquery II\nSELECT n, missing FROM prepared;\n----\n1 NULL\n";
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 1, "{report:?}");
    assert_eq!(report.records[0].sql, "SELECT n, missing FROM prepared;");
    assert_eq!(report.counts.adapter_blocked, 0);
}

#[tokio::test]
async fn original_unaliased_union_count_uses_native_dag_and_oracle() {
    let sql = "SELECT COUNT(*) FROM (\n    SELECT a from t\n    UNION ALL\n    SELECT a from t\n)";
    let fixture =
        format!("statement ok\nCREATE table t as SELECT 1 as a\n\nquery I\n{sql}\n----\n2\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    assert_eq!(case.query_sql, sql);
    let tables = required_slt_tables(&case.query_sql, &case.tables).unwrap();
    assert_eq!(tables.len(), 1);
    assert_eq!(tables[0].columns, ["a"]);
    assert_eq!(tables[0].rows, vec![vec![SltValue::Integer(1)]]);
    let catalogs = tables
        .iter()
        .map(|table| register_slt_relation(table))
        .collect::<Vec<_>>();
    let columns = infer_generic_dag_output_columns(sql, &catalogs).unwrap();
    assert_eq!(columns.len(), 1);
    assert_eq!(columns[0].data_type, SqlDataType::Int64);
    assert!(!columns[0].nullable);
    let oracle = SessionContext::new();
    for setup in &case.setup_sql {
        oracle.sql(setup).await.unwrap().collect().await.unwrap();
    }
    let frame = oracle.sql(sql).await.unwrap();
    let oracle_schema = oracle_query_schema(&frame).unwrap();
    validate_native_oracle_schema(&columns, &oracle_schema).unwrap();
    assert_eq!(columns[0].nullable, oracle_schema.fields()[0].is_nullable());
    let input = catalog_input_relation_schema(&catalogs[0]).unwrap();
    let mut output = output_relation_schema(&input, &oracle_schema, sql).unwrap();
    output.columns = columns;
    output.primary_key.clear();
    let plan = lower_supported_sql_to_logical_plan(sql, &catalogs, &output).unwrap();
    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::NativeDag { .. }
    ));
    assert_eq!(
        execute_case(&case).await.unwrap(),
        vec![vec![SltValue::Integer(2)]]
    );
}

#[tokio::test]
async fn source_free_ctas_later_null_insert_requires_oracle_agreement() {
    let setup = "CREATE TABLE prepared AS SELECT 1 AS n;";
    let insert = "INSERT INTO prepared VALUES (NULL);";
    let oracle = SessionContext::new();
    oracle.sql(setup).await.unwrap().collect().await.unwrap();
    let oracle_table = oracle.table("prepared").await.unwrap();
    let oracle_schema = oracle_query_schema(&oracle_table).unwrap();
    let oracle_rows = read_slt_rows(&oracle_table.collect().await.unwrap()).unwrap();
    let fixture = format!("statement ok\n{setup}\n\nquery I\nSELECT n FROM prepared;\n----\n1\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .expect("native CTAS setup must succeed independently of the later INSERT");
    assert_eq!(case.setup_sql, vec![setup]);
    assert_eq!(case.query_sql, "SELECT n FROM prepared;");
    assert_eq!(case.tables.len(), 1);
    assert_eq!(case.tables[0].columns, vec!["n"]);
    assert_eq!(case.tables[0].types, vec![SltColumnType::Integer]);
    assert_eq!(
        case.tables[0].nullable,
        vec![oracle_schema.fields()[0].is_nullable()]
    );
    assert_eq!(case.tables[0].rows, vec![vec![SltValue::Integer(1)]]);
    assert!(ctas_typed_bags_match(&case.tables[0].rows, &oracle_rows));
    assert_eq!(
        execute_native_case(&case).await.unwrap(),
        vec![vec![SltValue::Integer(1)]]
    );
    let valid_insert = "INSERT INTO prepared VALUES (2);";
    oracle
        .sql(valid_insert)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let actual_rows = read_slt_rows(
        &oracle
            .table("prepared")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(ctas_typed_bags_match(
        &actual_rows,
        &vec![vec![SltValue::Integer(1)], vec![SltValue::Integer(2)]]
    ));
    let Statement::Insert(valid_parsed) = parse_one(valid_insert).unwrap() else {
        panic!("expected INSERT")
    };
    assert_eq!(
        values_from_set_expr(
            valid_parsed
                .source
                .as_ref()
                .expect("INSERT source")
                .body
                .as_ref(),
            valid_insert,
            &case.tables[0].types,
            &case.tables[0].nullable,
        )
        .expect("adapter must accept the matching non-NULL value"),
        vec![vec![SltValue::Integer(2)]]
    );
    let oracle_insert = match oracle.sql(insert).await {
        Ok(frame) => frame.collect().await.map(|_| ()),
        Err(error) => Err(error),
    };
    let oracle_error =
        oracle_insert.expect_err("original oracle INSERT is expected to reject NULL");
    assert!(!oracle_error.to_string().is_empty());
    assert!(
        !oracle_schema.fields()[0].is_nullable(),
        "oracle table must report the constraint tested here; original INSERT error: {oracle_error}"
    );
    let Statement::Insert(parsed) = parse_one(insert).unwrap() else {
        panic!("expected INSERT")
    };
    let source = parsed.source.as_ref().expect("INSERT source");
    let blocked = values_from_set_expr(
        source.body.as_ref(),
        insert,
        &case.tables[0].types,
        &case.tables[0].nullable,
    )
    .expect_err("adapter must reject the original NULL at its source-value constraint");
    assert_eq!(blocked.sql, insert);
    assert_eq!(blocked.reason, "NULL supplied for a NOT NULL column");
}

#[tokio::test]
async fn derived_values_ctas_prepares_native_rows() {
    let sql = "CREATE TABLE prepared AS SELECT * FROM (VALUES (1), (1)) AS v(n);";
    let fixture = format!("statement ok\n{sql}\n\nquery I\nSELECT n FROM prepared;\n----\n1\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    assert_eq!(case.tables[0].columns, ["n"]);
    assert_eq!(case.tables[0].rows, vec![vec![SltValue::Integer(1)]; 2]);
}

#[tokio::test]
async fn inline_values_ctas_registers_dictionary_projection_with_original_layout() {
    // functions.slt: upper, lower and trim read the projected dictionaries,
    // not the plain strings in the private VALUES input.
    let create = "CREATE TABLE labels AS SELECT \
        arrow_cast(column1, 'Dictionary(Int32, Utf8)') AS label, \
        arrow_cast(column2, 'Dictionary(Int32, Utf8)') AS padded, \
        column1 AS plain FROM (VALUES ('Bar', '  x  '), (NULL, NULL), ('Bar', '  x  '));";
    let query = "SELECT upper(label), arrow_typeof(upper(label)), \
        lower(label), arrow_typeof(lower(label)), btrim(padded), arrow_typeof(btrim(padded)), \
        arrow_typeof(plain) FROM labels";
    let fixture = format!(
        "statement ok\n{create}\n\nquery T\nSELECT plain FROM labels;\n----\nBar\nNULL\nBar\n"
    );
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    assert_eq!(case.setup_sql, [create]);
    assert_eq!(case.tables.len(), 1);
    let table = &case.tables[0];
    let catalog = register_slt_relation(table);
    let native = slt_source_batch(table);
    velorix_core::relation::validate_record_batch_matches_catalog(&catalog, &native).unwrap();
    let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    for index in [0, 1] {
        assert_eq!(native.column(index).data_type(), &dictionary);
        assert_eq!(native.column(index).null_count(), 1);
        assert_eq!(
            catalog.relation_schema.columns[index].physical_arrow_type,
            ArrowPhysicalTypeV1::DictionaryUtf8 {
                key_type: DictionaryKeyTypeV1::Int32,
                ordered: false,
            }
        );
    }
    assert_eq!(native.column(2).data_type(), &DataType::Utf8);
    assert_eq!(
        read_slt_rows(&[slt_oracle_source_batch(table)]).unwrap(),
        table.rows
    );

    // Check the adapter's re-registered Arrow batch independently of the
    // product scalar planner. The original CTAS was checked above by adaptation.
    let oracle = SessionContext::new();
    oracle.sql(create).await.unwrap().collect().await.unwrap();
    let original = oracle.sql(query).await.unwrap().collect().await.unwrap();
    let registered = datafusion_slt_query_rows(table, query).await;
    assert!(ctas_typed_bags_match(
        &registered,
        &read_slt_rows(&original).unwrap()
    ));
}

#[tokio::test]
async fn inline_values_timestamp_ctas_uses_private_input_and_original_oracle() {
    // datetime/timestamps.slt:3655, including a duplicate and a NULL.
    let create = "CREATE TABLE ts_bounds AS SELECT \
        arrow_cast(column1, 'Timestamp(Nanosecond, None)') AS ts \
        FROM (VALUES ('1969-12-31T23:59:59.999999999'), (NULL), \
        ('1969-12-31T23:59:59.999999999'));";
    let fixture = format!("statement ok\n{create}\n\nquery I\nSELECT 1;\n----\n1\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    assert_eq!(case.setup_sql, [create]);
    assert_eq!(case.tables.len(), 1);
    let table = &case.tables[0];
    assert_eq!(table.name, "ts_bounds");
    assert_eq!(table.types, [SltColumnType::TimestampNanosecond]);
    assert!(ctas_typed_bags_match(
        &table.rows,
        &vec![
            vec![SltValue::Integer(-1)],
            vec![SltValue::Null],
            vec![SltValue::Integer(-1)],
        ]
    ));
}

#[tokio::test]
async fn inline_values_ctas_binds_zone_before_reset() {
    let create = "CREATE TABLE shifted AS SELECT v.ts::timestamptz::timestamp AS ts \
        FROM (VALUES (TIMESTAMP '2024-01-15 12:00:00')) AS v(ts)";
    let blocks = parse_slt(&format!(
        "statement ok\n{create}\n\nquery P\nSELECT ts FROM shifted;\n----\n2024-01-15T19:00:00\n"
    ))
    .unwrap();
    let history = [
        "SET TIME ZONE = 'America/Denver'".to_string(),
        create.to_string(),
        "RESET TIMEZONE".to_string(),
    ];
    let case =
        adapt_blocks_with_generated_tables(&blocks, BTreeMap::new(), &BTreeMap::new(), &history)
            .await
            .unwrap();
    let batch = slt_oracle_source_batch(&case.tables[0]);
    assert_eq!(
        render_slt_rows(&read_slt_rows(&[batch]).unwrap()),
        ["2024-01-15T19:00:00"]
    );
}

#[test]
fn inline_values_ctas_rejects_unsafe_inputs_and_preserves_boundaries() {
    for sql in [
        "SELECT column1 FROM (VALUES (random()))",
        "SELECT column1 FROM (VALUES (1 / 0))",
        "SELECT a FROM (VALUES (1)) AS v(a, b)",
        "SELECT a FROM (VALUES (1, 2)) AS v(a, A)",
    ] {
        assert!(inline_ctas_values(sql, Some("UTC"), &[]).is_err(), "{sql}");
    }
    for sql in [
        "SELECT column1 FROM (VALUES (1) LIMIT 0)",
        "SELECT column1 FROM (VALUES (1)) JOIN missing ON true",
        "SELECT (SELECT x FROM missing) FROM (VALUES (1))",
        "SELECT column1 FROM (VALUES (1)), (VALUES (2))",
    ] {
        assert!(
            inline_ctas_values(sql, None, &[]).unwrap().is_none(),
            "{sql}"
        );
    }
    let decimal = ["SET datafusion.sql_parser.parse_float_as_decimal = true".to_string()];
    let error =
        inline_ctas_values("SELECT column1 FROM (VALUES (1.2))", None, &decimal).unwrap_err();
    assert!(error.reason.contains("decimal mode"));
}

#[tokio::test]
async fn declared_ctas_binds_native_batches_and_checks_original_oracle() {
    for sql in [
        "create table cpu (host string, usage float) as select * from (values\n('host0', 90.1),\n('host1', 90.2),\n('host1', 90.4)\n);",
        "create table cpu (host string, usage float) as select * from (values\n  ('host0', 90.2),\n  ('host1', 90.1),\n  ('host1', 90.5),\n  ('host0', 90.5),\n  ('host1', 90.0),\n  ('host1', 90.3),\n  ('host0', 87.9),\n  ('host1', 89.3)\n);",
    ] {
        let fixture = format!("statement ok\n{sql}\n\nquery T\nSELECT host FROM cpu;\n----\n");
        let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
            .await
            .unwrap();
        let table = &case.tables[0];
        assert_eq!(table.columns, ["host", "usage"]);
        assert_eq!(
            table.types,
            [SltColumnType::TextView, SltColumnType::Float32]
        );
        assert_eq!(table.nullable, [true, true]);
        assert!(
            table
                .rows
                .iter()
                .all(|row| matches!(row[1], SltValue::Float32(_)))
        );
    }
    let sql = "CREATE TABLE renamed (label TEXT NOT NULL, amount FLOAT) AS SELECT * FROM (VALUES ('x', 0.123456789), ('x', 0.123456789), ('y', NULL)) AS v(old_label, old_amount);";
    let fixture = format!("statement ok\n{sql}\n\nquery T\nSELECT label FROM renamed;\n----\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    let table = &case.tables[0];
    assert_eq!(table.columns, ["label", "amount"]);
    assert_eq!(
        table.types,
        [SltColumnType::TextView, SltColumnType::Float32]
    );
    assert_eq!(table.nullable, [false, true]);
    assert_eq!(
        table
            .rows
            .iter()
            .filter(|row| row[0] == SltValue::Text("x".into())
                && row[1] == SltValue::Float32((0.123456789_f64 as f32).to_bits()))
            .count(),
        2
    );
    assert!(table
        .rows
        .iter()
        .any(|row| row[0] == SltValue::Text("y".into()) && row[1] == SltValue::Null));
    let empty = "CREATE TABLE empty_t (label TEXT, amount FLOAT) AS SELECT * FROM (VALUES ('x', 1.5)) AS v(a, b) WHERE false;";
    let fixture = format!("statement ok\n{empty}\n\nquery T\nSELECT label FROM empty_t;\n----\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    assert!(case.tables[0].rows.is_empty());
    assert_eq!(
        case.tables[0].types,
        [SltColumnType::TextView, SltColumnType::Float32]
    );
}

#[tokio::test]
async fn declared_ctas_rejects_width_null_and_invalid_cast() {
    for sql in [
        "CREATE TABLE bad (x TEXT) AS SELECT * FROM (VALUES ('x', 1.5)) AS v(a, b);",
        "CREATE TABLE bad (x TEXT NOT NULL) AS SELECT * FROM (VALUES ('x'), (NULL)) AS v(a);",
        "CREATE TABLE bad (x FLOAT) AS SELECT * FROM (VALUES ('not-a-number')) AS v(a);",
        "CREATE TABLE bad (x DATE) AS SELECT * FROM (VALUES ('2020-01-01')) AS v(a);",
    ] {
        let fixture = format!("statement ok\n{sql}\n\nquery T\nSELECT x FROM bad;\n----\n");
        assert!(
            adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
                .await
                .is_err(),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn source_free_ctas_staged_guards_and_empty_result() {
    let fixture = "statement ok\nCREATE TABLE prepared AS SELECT 1 AS n WHERE false;\n\nquery I rowsort\nSELECT n FROM prepared;\n----\n";
    let case = adapt_blocks_with_native_ctas(&parse_slt(fixture).unwrap())
        .await
        .unwrap();
    assert_eq!(case.query_sql, "SELECT n FROM prepared;");
    assert_eq!(
        case.setup_sql,
        vec!["CREATE TABLE prepared AS SELECT 1 AS n WHERE false;"]
    );
    assert!(case.tables[0].rows.is_empty());
    for sql in [
        "CREATE TABLE prepared AS SELECT random() AS n;",
        "CREATE TABLE prepared AS SELECT n FROM absent;",
        "CREATE TABLE prepared (n BIGINT DEFAULT 1) AS SELECT 1 AS n;",
    ] {
        let fixture = format!("statement ok\n{sql}\n\nquery I\nSELECT n FROM prepared;\n----\n1\n");
        assert!(
            adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
                .await
                .is_err(),
            "{sql}"
        );
    }
    let expected_error = "statement error rejected\nCREATE TABLE prepared AS SELECT 1 AS n;\n\nquery I\nSELECT n FROM prepared;\n----\n1\n";
    assert!(
        adapt_blocks_with_native_ctas(&parse_slt(expected_error).unwrap())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn source_free_oracle_nullability_is_conservative_without_changing_values() {
    let sql = "SELECT lower('ABC')";
    let native = validate_supported_constant_sql(sql).unwrap();
    let frame = SessionContext::new().sql(sql).await.unwrap();
    let schema = oracle_query_schema(&frame).unwrap();
    let field = &schema.fields()[0];
    eprintln!(
        "lower metadata: native={:?} nullable={}, oracle={:?} nullable={}",
        native.output_columns[0].data_type,
        native.output_columns[0].nullable,
        field.data_type(),
        field.is_nullable()
    );
    assert_eq!(
        native.output_columns[0].data_type,
        slt_output_data_type(field.data_type()).unwrap()
    );
    assert!(!native.output_columns[0].nullable);
    assert!(!field.is_nullable());
    let null = vec![vec![SltValue::Null]];
    let text = vec![vec![SltValue::Text("NULL".into())]];
    assert_eq!(render_slt_rows(&null), render_slt_rows(&text));
    assert!(!slt_runtime_rows_match(&null, &text));
    assert!(validate_source_free_nullability(&null, std::iter::once(false), "test").is_err());
    assert!(validate_source_free_nullability(&null, std::iter::once(true), "test").is_ok());

    for (sql, raw, expected) in [
        ("SELECT lower('')", "(empty)", SltValue::Text(String::new())),
        ("SELECT CAST(NULL AS VARCHAR)", "NULL", SltValue::Null),
        ("SELECT 'NULL'", "NULL", SltValue::Text("NULL".into())),
    ] {
        let fixture = format!("query T\n{sql};\n----\n{raw}\n");
        let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
        let rows = execute_native_case(&case)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(rows, vec![vec![expected]], "{sql}");
    }
}

#[derive(Default)]
struct NativeAttempts {
    native: std::cell::Cell<bool>,
    admission: std::cell::Cell<bool>,
    execution: std::cell::Cell<bool>,
}

impl NativeAttempts {
    fn admission(&self) {
        self.native.set(true);
        self.admission.set(true);
    }
    fn execution(&self) {
        self.native.set(true);
        self.execution.set(true);
    }
}

async fn execute_native_case(case: &AdaptedCase) -> Result<SltRows, DynError> {
    execute_native_case_tracked(case, &NativeAttempts::default()).await
}

async fn execute_native_case_tracked(
    case: &AdaptedCase,
    attempts: &NativeAttempts,
) -> Result<SltRows, DynError> {
    execute_native_case_with_oracle_tracked(case, SessionContext::new(), attempts).await
}

fn oracle_query_schema(
    frame: &datafusion::dataframe::DataFrame,
) -> Result<datafusion::common::DFSchema, String> {
    let (state, plan) = frame.clone().into_parts();
    let analyzed = state
        .analyzer()
        .execute_and_check(plan, state.config_options().as_ref(), |_, _| {})
        .map_err(|error| error.to_string())?;
    // Decimal simplification may change precision and scale (e.g. x * 0).
    // Compare against the plan DataFusion executes, not its pre-folding type.
    if analyzed
        .schema()
        .fields()
        .iter()
        .any(|f| matches!(f.data_type(), DataType::Decimal128(_, _)))
    {
        return state
            .optimize(&analyzed)
            .map(|p| p.schema().as_ref().clone())
            .map_err(|e| e.to_string());
    }
    Ok(analyzed.schema().as_ref().clone())
}

type SltSourceRuntime = (
    StandingProgramIdentity,
    RelationSchema,
    Box<dyn StandingProgramRuntime + Send>,
);

struct PreparedSourceFree {
    runtime: SltSourceRuntime,
    dag_order: Option<Vec<OutputSortKey>>,
}

fn source_free_runtime(sql: &str) -> Result<SltSourceRuntime, DynError> {
    source_free_runtime_tracked(sql, &[], &NativeAttempts::default()).map(|p| p.runtime)
}

fn source_free_runtime_tracked(
    sql: &str,
    setup: &[String],
    attempts: &NativeAttempts,
) -> Result<PreparedSourceFree, DynError> {
    attempts.admission();
    let decimal = decimal_literal_mode(setup)?
        && !velorix_core::view_plan::decimal_values_feed_only_float_math(sql);
    let zone = session_type_zone(setup)?;
    source_free_runtime_with_options(sql, decimal, zone)
}

fn source_free_runtime_with_options(
    sql: &str,
    decimal: bool,
    zone: Option<&str>,
) -> Result<PreparedSourceFree, DynError> {
    let output_columns =
        match velorix_core::view_plan::validate_constant_sql_with_options(sql, decimal, zone) {
            Ok(plan) => plan.output_columns,
            Err(error) if decimal || zone.is_some() => {
                return Err(format!("ADMISSION_REJECT: {error}").into())
            }
            Err(_) => {
                velorix_core::view_plan::generic_dag::infer_generic_dag_output_columns(sql, &[])
                    .map_err(|error| format!("ADMISSION_REJECT: {error}"))?
            }
        };
    let view_id = format!("slt_constant_{}", stable_bytes_hash(sql.as_bytes()));
    let schema = RelationSchema {
        relation_id: view_id.clone(),
        relation_name: "slt_constant_output".into(),
        relation_version: "v1".into(),
        schema_fingerprint: stable_bytes_hash(&serde_json::to_vec(&output_columns)?),
        columns: output_columns,
        primary_key: Vec::new(),
    };
    let plan = if decimal || zone.is_some() {
        velorix_core::view_plan::lower_constant_sql_with_options(sql, &schema, decimal, zone)
    } else {
        lower_supported_sql_to_logical_plan(sql, &[], &schema)
    }
    .map_err(|error| format!("ADMISSION_REJECT: {error}"))?;
    instantiate_source_free(sql, schema, plan)
}

fn instantiate_source_free(
    sql: &str,
    schema: RelationSchema,
    plan: velorix_core::view_plan::VelorixLogicalViewPlanV1,
) -> Result<PreparedSourceFree, DynError> {
    let catalogs: &[VelorixRelationCatalogV1] = &[];
    let input_schemas: &[RelationSchema] = &[];
    let output_schemas = std::slice::from_ref(&schema);
    let mut identity = standing_identity(sql, &schema.relation_id);
    identity.input_catalog_hash = stable_bytes_hash(&serde_json::to_vec(catalogs)?);
    identity.output_schema_hash = stable_bytes_hash(&serde_json::to_vec(output_schemas)?);
    let dag_order = match &plan.execution {
        VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            identity.checkpoint_codec_identity = "velorix-materialized-view-state-v1".into();
            Some(plan.output_order.clone())
        }
        _ => None,
    };
    let runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        catalogs,
        plan,
        input_schemas,
        output_schemas,
    )
    .map_err(|error| format!("RUNTIME_SETUP: {error}"))?;
    Ok(PreparedSourceFree {
        runtime: (identity, schema, runtime),
        dag_order,
    })
}

#[test]
fn source_free_identity_is_bound_to_real_catalog_and_output_schema() {
    let sql = "SELECT 1";
    let (identity, schema, _) = source_free_runtime(sql).expect("valid native identity");
    assert_eq!(identity.sql_hash, stable_bytes_hash(sql.as_bytes()));
    assert_eq!(identity.input_catalog_hash, stable_bytes_hash(b"[]"));
    assert_eq!(
        identity.output_schema_hash,
        stable_bytes_hash(&serde_json::to_vec(&[&schema]).unwrap())
    );
    for field in ["input", "output"] {
        let mut invalid = identity.clone();
        if field == "input" {
            invalid.input_catalog_hash = stable_bytes_hash(b"wrong catalog");
        } else {
            invalid.output_schema_hash = stable_bytes_hash(b"wrong schema");
        }
        let error = create_standing_runtime_with_sql_and_catalogs(
            &invalid,
            &[],
            sql,
            &[],
            std::slice::from_ref(&schema),
        )
        .err()
        .expect("tampered identity must fail");
        assert!(error.contains("generic_runtime_state"), "{field}: {error}");
    }
}

#[test]
fn arrow_numeric_literals_preserve_width_and_value_after_restore() {
    let sql = "SELECT arrow_cast(-128,'Int8') AS a, arrow_cast(32767,'Int16') AS b,
        arrow_cast(-2147483648,'Int32') AS c, arrow_cast(255,'UInt8') AS d,
        arrow_cast(65535,'UInt16') AS e, arrow_cast(4294967295,'UInt32') AS f,
        arrow_cast('18446744073709551615','UInt64') AS g,
        arrow_cast(2.5,'Float32') AS h, arrow_cast(NULL,'Int8') AS i";
    let (identity, schema, mut runtime) = source_free_runtime(sql).unwrap();
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("numeric-literals").unwrap(),
            vec![],
        )
        .unwrap();
    let restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    for instance in [runtime.as_ref(), restored.as_ref()] {
        let rows = snapshot_slt_rows(
            instance,
            &identity,
            &identity.view_ids[0],
            &schema,
            "IIIIIIIRI",
            1,
        )
        .unwrap();
        assert_eq!(
            render_slt_rows(&rows),
            ["-128 32767 -2147483648 255 65535 4294967295 18446744073709551615 2.5 NULL"]
        );
    }
}

#[test]
fn source_free_values_uses_native_dag_checkpoint_identity() {
    let sql = "SELECT SUM(n), AVG(n) FROM (VALUES (1), (2), (3)) AS v(n)";
    let (identity, schema, mut runtime) = source_free_runtime(sql).expect("native DAG identity");
    assert_eq!(
        identity.checkpoint_codec_identity,
        "velorix-materialized-view-state-v1"
    );
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("values-identity").unwrap(),
            vec![],
        )
        .unwrap();
    let checkpoint = runtime.checkpoint().unwrap();
    assert!(restore_standing_runtime(checkpoint).is_ok());
    let mut invalid = identity;
    invalid.checkpoint_codec_identity = "velorix-standing-program-checkpoint-v1".into();
    let error = create_standing_runtime_with_sql_and_catalogs(
        &invalid,
        &[],
        sql,
        &[],
        std::slice::from_ref(&schema),
    )
    .err()
    .expect("wrong native DAG codec must be rejected");
    assert!(error.contains("native_dag_state"), "{error}");
}

async fn plan_source_free_case(
    sql: &str,
    setup: &[String],
    attempts: &NativeAttempts,
) -> Result<SltSourceRuntime, DynError> {
    prepare_source_free_case(sql, setup, attempts)
        .await
        .map(|p| p.runtime)
}

async fn prepare_source_free_case(
    sql: &str,
    setup: &[String],
    attempts: &NativeAttempts,
) -> Result<PreparedSourceFree, DynError> {
    let rejected = match source_free_runtime_tracked(sql, setup, attempts) {
        Err(e) if e.to_string().starts_with("ADMISSION_REJECT:") => e,
        result => return result,
    };
    if decimal_literal_mode(setup)?
        || session_type_zone(setup)?.is_some()
        || velorix_core::view_plan::source_free_df_projection_sql(sql).is_err()
    {
        return Err(rejected);
    }
    let view_id = format!("slt_constant_{}", stable_bytes_hash(sql.as_bytes()));
    let plan = velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view(
        sql, &[], &view_id, Default::default()
    ).await.map_err(|e| format!("ADMISSION_REJECT: {e}"))?.ok_or(rejected)?;
    let VelorixLogicalViewExecutionV1::NativeDag {
        plan: dag,
        catalogs,
    } = &plan.execution
    else {
        return Err("RUNTIME_SETUP: expected source-free native DAG".into());
    };
    if !catalogs.is_empty() || !plan.input_relations.is_empty() {
        return Err("RUNTIME_SETUP: unexpected source dependency".into());
    }
    instantiate_source_free(sql, dag.output_schema.clone(), plan)
}

#[tokio::test]
async fn materialized_lists_recover_without_reappending_the_seed() {
    let sql = "SELECT [1, NULL, 3] AS items, array_remove([1], 1) AS empty_list,
               CAST(NULL AS BIGINT[]) AS absent, [[1], [2, NULL]] AS nested,
               array_length([4, 4]) AS n";
    let (identity, schema, mut runtime) =
        plan_source_free_case(sql, &[], &NativeAttempts::default())
            .await
            .unwrap();
    for epoch in [1, 2] {
        runtime
            .apply_changes(
                epoch,
                EpochIdempotencyKey::new(format!("list-{epoch}")).unwrap(),
                vec![],
            )
            .unwrap();
        runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
        let rows = snapshot_slt_rows(
            runtime.as_ref(),
            &identity,
            &identity.view_ids[0],
            &schema,
            "????I",
            epoch,
        )
        .unwrap();
        assert_eq!(
            render_slt_rows(&rows),
            ["[1, NULL, 3] [] NULL [[1], [2, NULL]] 2"]
        );
    }
}

#[tokio::test]
async fn source_free_numeric_large_list_matches_original_oracle_and_restores() {
    let sql = "SELECT array_concat([1], arrow_cast([NULL, 3], 'LargeList(Int64)')) AS xs, \
               arrow_typeof(array_concat([1], arrow_cast([NULL, 3], 'LargeList(Int64)'))) AS ty, \
               arrow_cast([1.5], 'LargeList(Float64)') AS floats, \
               array_pop_back(arrow_cast([1.5], 'LargeList(Float64)')) AS emptied, \
               arrow_cast(NULL, 'LargeList(Int64)') AS absent";
    let fixture = format!("query ?T???\n{sql}\n----\n");
    let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
    assert_eq!(case.query_sql, sql);
    let attempts = NativeAttempts::default();
    let rows = execute_native_case_tracked(&case, &attempts).await.unwrap();
    assert!(attempts.admission.get() && attempts.execution.get());
    assert_eq!(
        render_slt_rows(&rows),
        ["[1, NULL, 3] LargeList(Int64) [1.5] [] NULL"]
    );

    let frame = SessionContext::new().sql(sql).await.unwrap();
    let oracle = oracle_query_schema(&frame).unwrap();
    assert!(matches!(
        oracle.field(0).data_type(),
        DataType::LargeList(_)
    ));
    let batches = frame.collect().await.unwrap();
    assert_eq!(rows, read_slt_rows(&batches).unwrap());
    assert!(decode_slt_rows(&batches, RowPurpose::Fixture).is_err());
    assert!(decode_slt_rows(&batches, RowPurpose::Constant).is_err());

    let (_, mut schema, _) = plan_source_free_case(sql, &[], &NativeAttempts::default())
        .await
        .unwrap();
    validate_native_oracle_schema(&schema.columns, &oracle).unwrap();
    // Only the oracle may return i64 offsets, never a materialized snapshot.
    assert!(validate_slt_physical_schema(&schema, batches[0].schema().as_ref()).is_err());
    schema.columns[0].data_type = SqlDataType::Array {
        element_type: Box::new(SqlDataType::Int32),
    };
    let error = validate_native_oracle_schema(&schema.columns, &oracle).unwrap_err();
    assert!(error.to_string().starts_with("SLT_TYPE_MISMATCH:"));
}

#[tokio::test]
async fn source_free_list_replacements_and_nested_layouts_match_original_oracle() {
    for (sql, expected) in [
        (
            "SELECT array_replace([3, NULL, NULL], NULL, 5) AS first_match, \
                    list_replace_n(arrow_cast([1, 1, 1], 'LargeList(Int64)'), 1, 2, 2) AS two_matches, \
                    array_replace_all([3, NULL, NULL], NULL, 5) AS all_matches, \
                    array_replace_n(arrow_cast([1, 2], 'FixedSizeList(2, Int64)'), 1, 0, 3) AS pair",
            "[3, 5, NULL] [2, 2, 1] [3, 5, 5] [0, 2]",
        ),
        (
            "SELECT array_slice(arrow_cast(['h', NULL, 'y'], 'LargeList(Utf8)'), 1, 2) AS letters, \
                    arrow_cast([1, NULL], 'FixedSizeList(2, Int64)') AS pair, \
                    arrow_cast([[1], [2, NULL]], 'LargeList(List(Int64))') AS nested, \
                    arrow_cast([[true], [false, NULL]], 'List(LargeList(Boolean))') AS flags",
            "[h, NULL] [1, NULL] [[1], [2, NULL]] [[true], [false, NULL]]",
        ),
    ] {
        let fixture = format!("query ????\n{sql}\n----\n");
        let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
        assert_eq!(case.query_sql, sql);
        let attempts = NativeAttempts::default();
        let rows = execute_native_case_tracked(&case, &attempts).await.unwrap();
        assert!(attempts.admission.get() && attempts.execution.get());
        assert_eq!(render_slt_rows(&rows), [expected]);
        let frame = SessionContext::new().sql(sql).await.unwrap();
        assert_eq!(rows, read_slt_rows(&frame.collect().await.unwrap()).unwrap());
    }
}

#[tokio::test]
async fn nested_oracle_text_keeps_literal_null_distinct_from_null() {
    let sql = "SELECT arrow_cast([['NULL', NULL], [NULL, 'NULL']], 'LargeList(List(Utf8))') AS xs";
    let fixture = format!("query ?\n{sql}\n----\n");
    let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
    let rows = execute_native_case(&case).await.unwrap();
    assert_eq!(render_slt_rows(&rows), ["[[NULL, NULL], [NULL, NULL]]"]);
    let SltValue::List(children, _) = &rows[0][0] else {
        panic!("expected nested list");
    };
    let SltValue::List(first, _) = &children[0] else {
        panic!("expected text list");
    };
    assert_eq!(first, &[SltValue::Text("NULL".into()), SltValue::Null]);
    let mut changed = rows.clone();
    if let SltValue::List(items, _) = &mut changed[0][0] {
        items.swap(0, 1);
    }
    assert_eq!(render_slt_rows(&rows), render_slt_rows(&changed));
    assert!(!slt_runtime_rows_match(&rows, &changed));
}

#[test]
fn oracle_list_layouts_require_bounded_supported_children() {
    let large = |ty| DataType::LargeList(Arc::new(Field::new("item", ty, true)));
    let fixed = |ty, width| DataType::FixedSizeList(Arc::new(Field::new("item", ty, true)), width);
    for element in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Float32,
        DataType::Float64,
        DataType::Utf8,
        DataType::Utf8View,
        DataType::Boolean,
    ] {
        let canonical = DataType::new_list(DataType::new_list(element.clone(), true), true);
        for ty in [
            large(DataType::new_list(element.clone(), true)),
            large(large(element.clone())),
            DataType::new_list(large(element.clone()), true),
            fixed(large(element.clone()), 2),
            large(fixed(element, 2)),
        ] {
            assert_eq!(
                slt_output_data_type(&ty).unwrap(),
                slt_canonical_output_type(&canonical).unwrap()
            );
            assert!(slt_canonical_output_type(&ty).is_err());
            assert!(ctas_arrow_type(&ty).is_none());
            validate_slt_output_types("?", std::slice::from_ref(&ty)).unwrap();
            assert!(validate_slt_output_types("T", &[ty]).is_err());
        }
    }
    let mut deepest = DataType::Utf8View;
    for _ in 0..SLT_MAX_LIST_DEPTH {
        deepest = large(deepest);
    }
    assert!(slt_output_data_type(&deepest).is_ok());
    for ty in [
        DataType::new_list(deepest, true),
        large(DataType::Null),
        large(DataType::LargeUtf8),
        large(DataType::Float16),
        large(DataType::Decimal128(8, 2)),
        large(DataType::new_list(DataType::Binary, true)),
        large(DataType::new_list(DataType::Utf8, false)),
        DataType::new_list(large(DataType::Date32), true),
        DataType::LargeList(Arc::new(Field::new("other", DataType::Int64, true))),
        fixed(DataType::Int64, 0),
        fixed(DataType::Int64, -1),
        fixed(DataType::Int64, i32::MAX),
        fixed(large(DataType::Decimal128(8, 2)), 1),
    ] {
        assert!(slt_output_data_type(&ty).is_err(), "{ty}");
        assert!(validate_slt_output_types("?", &[ty]).is_err());
    }

    let nested = DataType::new_list(large(DataType::Utf8), true);
    let invalid = large(DataType::new_list(DataType::Binary, true));
    for len in [0, 1] {
        let batch = |ty| {
            RecordBatch::try_from_iter([("xs", arrow::array::new_null_array(ty, len))]).unwrap()
        };
        assert!(read_slt_rows(&[batch(&invalid)]).is_err());
        assert_eq!(read_slt_rows(&[batch(&nested)]).unwrap().len(), len);
        for purpose in [RowPurpose::Fixture, RowPurpose::Constant] {
            assert!(decode_slt_rows(&[batch(&nested)], purpose).is_err());
        }
    }
}

async fn execute_source_free_case(
    case: &AdaptedCase,
    oracle: SessionContext,
    attempts: &NativeAttempts,
) -> Result<SltRows, DynError> {
    let PreparedSourceFree {
        runtime: (identity, output_schema, mut runtime),
        dag_order,
    } = prepare_source_free_case(&case.query_sql, &case.setup_sql, attempts).await?;
    for sql in &case.setup_sql {
        if !is_external_setup(sql) {
            oracle
                .sql(sql)
                .await
                .map_err(|error| format!("ORACLE_BLOCKED: setup {sql:?}: {error}"))?
                .collect()
                .await
                .map_err(|error| format!("ORACLE_BLOCKED: setup {sql:?}: {error}"))?;
        }
    }
    let frame = oracle
        .sql(&case.query_sql)
        .await
        .map_err(|error| format!("ORACLE_BLOCKED: query {:?}: {error}", case.query_sql))?;
    let oracle_schema = oracle_query_schema(&frame)
        .map_err(|error| format!("ORACLE_BLOCKED: query schema: {error}"))?;
    let oracle_types = oracle_schema
        .fields()
        .iter()
        .map(|field| field.data_type().clone())
        .collect::<Vec<_>>();
    validate_slt_output_types(&case.expected_types, &oracle_types)?;
    validate_native_oracle_schema(&output_schema.columns, &oracle_schema)?;
    let ordered_dag = match dag_order {
        Some(keys) => {
            validate_dag_output_order(&case.query_sql, &keys, &output_schema.columns, &frame)?
        }
        None => None,
    };

    attempts.execution();
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("slt-constant-epoch-1").unwrap(),
            vec![],
        )
        .map_err(|error| format!("RUNTIME_INGEST: {error}"))?;
    let actual = snapshot_slt_rows(
        runtime.as_ref(),
        &identity,
        &identity.view_ids[0],
        &output_schema,
        &case.expected_types,
        1,
    )
    .map_err(|error| format!("RUNTIME_SNAPSHOT: {error}"))?;
    validate_source_free_nullability(
        &actual,
        output_schema.columns.iter().map(|column| column.nullable),
        "RUNTIME_SNAPSHOT",
    )?;
    let restored = restore_standing_runtime(
        runtime
            .checkpoint()
            .map_err(|error| format!("RUNTIME_SNAPSHOT: {error}"))?,
    )
    .map_err(|error| format!("RUNTIME_SNAPSHOT: {error}"))?;
    let restored_rows = snapshot_slt_rows(
        restored.as_ref(),
        &identity,
        &identity.view_ids[0],
        &output_schema,
        &case.expected_types,
        1,
    )
    .map_err(|error| format!("RUNTIME_SNAPSHOT: {error}"))?;
    validate_source_free_nullability(
        &restored_rows,
        output_schema.columns.iter().map(|column| column.nullable),
        "RUNTIME_SNAPSHOT",
    )?;
    if actual != restored_rows {
        return Err("RUNTIME_SNAPSHOT: constant rows changed after restore".into());
    }
    let oracle_batches = frame
        .collect()
        .await
        .map_err(|error| format!("ORACLE_BLOCKED: query {:?}: {error}", case.query_sql))?;
    let oracle_rows = read_slt_rows(&oracle_batches)
        .map_err(|error| format!("ORACLE_BLOCKED: result conversion: {error}"))?;
    validate_source_free_nullability(
        &oracle_rows,
        oracle_schema
            .fields()
            .iter()
            .map(|field| field.is_nullable()),
        "ORACLE_BLOCKED",
    )?;
    if let Some(ordinals) = ordered_dag {
        return checked_ordered_dag_rows(actual, &oracle_rows, &ordinals, case.sort_mode);
    }
    let unordered = case.sort_mode == QuerySortMode::NoSort && !query_has_order_by(&case.query_sql);
    let actual_for_compare = apply_slt_sort_mode(actual.clone(), case.sort_mode);
    let oracle_for_compare = apply_slt_sort_mode(oracle_rows.clone(), case.sort_mode);
    let matches = if unordered {
        slt_runtime_rows_match_unordered(&actual_for_compare, &oracle_for_compare)
    } else {
        slt_runtime_rows_match(&actual_for_compare, &oracle_for_compare)
    };
    if !matches {
        if let Some(evidence) =
            ordered_snapshot_policy_difference(&actual, &oracle_rows, !unordered)
        {
            return Err(evidence.into());
        }
        return Err(format!("runtime/DataFusion mismatch: {actual:?} vs {oracle_rows:?}").into());
    }
    Ok(actual_for_compare)
}

fn validate_native_oracle_schema(
    columns: &[ColumnSchema],
    oracle_schema: &datafusion::common::DFSchema,
) -> Result<(), DynError> {
    if oracle_schema.fields().len() != columns.len() {
        return Err(format!(
            "SLT_TYPE_MISMATCH: native output width {} differs from oracle {}",
            columns.len(),
            oracle_schema.fields().len()
        )
        .into());
    }
    // Oracle nullability can be conservative; actual nulls are compared separately.
    for (index, (field, column)) in oracle_schema.fields().iter().zip(columns).enumerate() {
        let oracle_type = slt_output_data_type(field.data_type())
            .map_err(|error| format!("ORACLE_BLOCKED: {error}"))?;
        if oracle_type != column.data_type {
            return Err(format!("SLT_TYPE_MISMATCH: column {index} native type {:?} nullable={} differs from oracle type {:?} nullable={}", column.data_type, column.nullable, field.data_type(), field.is_nullable()).into());
        }
    }
    Ok(())
}

fn validate_source_free_nullability(
    rows: &SltRows,
    nullability: impl Iterator<Item = bool>,
    source: &str,
) -> Result<(), DynError> {
    let columns = nullability.collect::<Vec<_>>();
    for row in rows {
        if row.len() != columns.len() {
            return Err(format!("{source}: result width differs from declared schema").into());
        }
        for (index, (value, nullable)) in row.iter().zip(&columns).enumerate() {
            if matches!(value, SltValue::Null) && !nullable {
                return Err(format!("{source}: non-nullable column {index} contains NULL").into());
            }
        }
    }
    Ok(())
}

async fn execute_native_case_with_oracle(
    case: &AdaptedCase,
    oracle: SessionContext,
) -> Result<SltRows, DynError> {
    execute_native_case_with_oracle_tracked(case, oracle, &NativeAttempts::default()).await
}

fn has_list_input(catalog: &VelorixRelationCatalogV1) -> bool {
    catalog
        .relation_schema
        .columns
        .iter()
        .any(|column| matches!(column.physical_arrow_type, ArrowPhysicalTypeV1::List { .. }))
}

// Only widen the post-core admission path for actual IN subqueries. IN lists,
// strings, comments and other subqueries keep their existing routing.
fn needs_bound_dag(sql: &str, catalogs: &[VelorixRelationCatalogV1]) -> Result<bool, DynError> {
    use datafusion::sql::sqlparser::ast::visit_expressions;
    use std::ops::ControlFlow;

    if matches!(catalogs, [catalog] if has_list_input(catalog)) {
        return Ok(true);
    }
    let statement = parse_one(sql).map_err(|e| format!("ADMISSION_REJECT: {}", e.reason))?;
    Ok(visit_expressions(&statement, |expr| match expr {
        Expr::InSubquery { .. } => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break())
}

// Use the same admission boundary for queries, CTAS and expected errors.
// Never retry a rejected IN as a scalar expression or an ordinary anti join.
async fn plan_bound_dag(
    sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    view_id: &str,
    core_error: ViewPlanError,
) -> Result<(RelationSchema, VelorixLogicalViewPlanV1), DynError> {
    use velorix_core::view_plan::generic_dag::{
        GenericDagJoinKindV1, GenericDagNodeKindV1 as Kind,
    };
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;

    let plan = Box::pin(try_plan_datafusion_generic_dag_view(
        sql,
        catalogs,
        view_id,
        RuntimeResourceLimits::default(),
    ))
    .await
    .map_err(|error| format!("ADMISSION_REJECT: {error}"))?
    .ok_or_else(|| format!("ADMISSION_REJECT: {core_error}"))?;
    let VelorixLogicalViewExecutionV1::NativeDag {
        plan: dag,
        catalogs: embedded,
    } = &plan.execution
    else {
        return Err("RUNTIME_SETUP: expected bound native DAG".into());
    };
    if plan.view_sql != sql
        || dag.view_sql != sql
        || embedded.as_slice() != catalogs
        || dag.output_schema.relation_id != view_id
    {
        return Err("RUNTIME_SETUP: native DAG binding mismatch".into());
    }
    if matches!(catalogs, [catalog] if has_list_input(catalog)) {
        let direct = matches!(dag.nodes.as_slice(), [scan, project, output]
            if matches!(scan.kind, Kind::Scan { .. })
                && matches!(project.kind, Kind::DataFusionProject { .. })
                && matches!(output.kind, Kind::Output { .. }));
        check_list_adapter_scope(direct, &dag.output_schema.columns)?;
    } else if !dag.nodes.iter().any(|node| {
        matches!(
            &node.kind,
            Kind::Join {
                join_kind: GenericDagJoinKindV1::LeftInMark,
                ..
            }
        )
    }) {
        return Err("ADMISSION_REJECT: IN subquery requires a native LeftInMark".into());
    }
    Ok((dag.output_schema.clone(), plan))
}

// The public planner has already admitted and bound this plan. Limitations of
// this test harness are neither negative admission evidence nor runtime errors.
fn check_list_adapter_scope(direct: bool, columns: &[ColumnSchema]) -> Result<(), DynError> {
    if !direct {
        return Err(
            "ADAPTER_BLOCKED: list adapter requires a direct scan/project/output DAG".into(),
        );
    }
    if columns.iter().any(|column| {
        matches!(
            column.data_type,
            SqlDataType::Array { .. } | SqlDataType::Struct { .. } | SqlDataType::Map { .. }
        )
    }) {
        return Err("ADAPTER_BLOCKED: list adapter requires scalar output".into());
    }
    Ok(())
}

// The typed-map and generic DAG timestamp constructors are zone-naive, even
// when the timestamp is buried in a predicate with no temporal output.
// Match calls, not identifiers, comments or string literals.
fn bound_timestamp_call(sql: &str) -> Result<bool, DynError> {
    use datafusion::sql::sqlparser::ast::visit_expressions;
    use std::ops::ControlFlow;

    if !sql.to_ascii_lowercase().contains("to_timestamp") {
        return Ok(false);
    }
    let statement = parse_one(sql).map_err(|e| format!("ADMISSION_REJECT: {}", e.reason))?;
    Ok(visit_expressions(&statement, |expr| {
        let Expr::Function(call) = expr else {
            return ControlFlow::Continue(());
        };
        let Some(name) = call.name.0.last().and_then(|part| part.as_ident()) else {
            return ControlFlow::Continue(());
        };
        match name.value.to_ascii_lowercase().as_str() {
            "to_timestamp"
            | "to_timestamp_seconds"
            | "to_timestamp_millis"
            | "to_timestamp_micros"
            | "to_timestamp_nanos" => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        }
    })
    .is_break())
}

async fn plan_zoned_bound_timestamp(
    sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    inputs: &[RelationSchema],
    view_id: &str,
    zone: &str,
) -> Result<(RelationSchema, VelorixLogicalViewPlanV1), DynError> {
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_scalar_view;

    let ([catalog], [input]) = (catalogs, inputs) else {
        return Err("ADMISSION_REJECT: session timestamp requires one bound relation".into());
    };
    if has_list_input(catalog) {
        return Err("ADMISSION_REJECT: list DAG cannot bind a session timestamp".into());
    }
    let planned = try_plan_datafusion_scalar_view(
        sql,
        catalog,
        view_id,
        Some(zone),
        RuntimeResourceLimits::default(),
    )
    .await
    .map_err(|e| format!("ADMISSION_REJECT: {e}"))?
    .ok_or("ADMISSION_REJECT: no zone-aware scalar plan for bound timestamp")?;
    let schema = planned.output_schema;
    let plan = velorix_core::view_plan::build_datafusion_scalar_logical_plan(
        sql,
        input,
        &schema,
        planned.backend_id,
        planned.projection_sql,
        planned.filter_sql,
        planned.session_time_zone,
    )
    .map_err(|e| format!("ADMISSION_REJECT: {e}"))?;
    Ok((schema, plan))
}

fn bound_runtime_inputs(
    tables: &[&SltTable],
) -> Result<(Vec<VelorixRelationCatalogV1>, Vec<RelationSchema>), DynError> {
    let catalogs = tables
        .iter()
        .map(|table| register_slt_relation(table))
        .collect::<Vec<_>>();
    let input_schemas = catalogs
        .iter()
        .map(catalog_input_relation_schema)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| format!("RUNTIME_SETUP: {error}"))?;
    Ok((catalogs, input_schemas))
}

// One registered input can supply both scans. DataFusion's display name
// for COUNT(*) need not be the public column ID of the admitted aggregate.
fn singleton_join_count_column(
    sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    oracle: &datafusion::common::DFSchema,
) -> Result<Option<ColumnSchema>, DynError> {
    use velorix_core::view_plan::{
        supported_join_view_plan_is_self_join, supported_join_view_plan_is_singleton,
        validate_supported_join_view_sql, LogicalPlanAggregateFunctionV1,
    };

    if catalogs.len() != 1 {
        return Ok(None);
    }
    let Ok(join) = validate_supported_join_view_sql(sql, catalogs) else {
        return Ok(None);
    };
    let [aggregate] = join.aggregate_outputs.as_slice() else {
        return Ok(None);
    };
    if !supported_join_view_plan_is_self_join(&join)
        || !supported_join_view_plan_is_singleton(&join)
        || aggregate.function != LogicalPlanAggregateFunctionV1::Count
    {
        return Ok(None);
    }

    let column = ColumnSchema {
        name: aggregate.output_column_id.clone(),
        data_type: SqlDataType::Int64,
        nullable: false,
    };
    validate_native_oracle_schema(std::slice::from_ref(&column), oracle)?;
    let field = &oracle.fields()[0];
    if field.is_nullable() != column.nullable {
        return Err("SLT_TYPE_MISMATCH: singleton join count nullability differs".into());
    }
    let query = projection_query(sql)?;
    let mut projection = query.as_ref();
    while let SetExpr::Query(inner) = projection.body.as_ref() {
        projection = inner.as_ref();
    }
    validate_projection_aliases(
        projection,
        &[column.name.as_str()],
        &[field.name().as_str()],
    )
    .map_err(|error| format!("SLT_TYPE_MISMATCH: singleton join projection: {error}"))?;
    Ok(Some(column))
}

async fn execute_native_case_with_oracle_tracked(
    case: &AdaptedCase,
    oracle: SessionContext,
    attempts: &NativeAttempts,
) -> Result<SltRows, DynError> {
    execute_native_case_with_sources(case, oracle, attempts, &[]).await
}

type SltCsvListing = (String, Arc<dyn datafusion::catalog::TableProvider>);

// A checked CSV listing must not become a MemTable in either oracle.
// The inventory supplies a complete set or none, never a partial override.
fn register_slt_fixture(
    oracle: &SessionContext,
    table: &SltTable,
    csv: &[SltCsvListing],
) -> Result<(), String> {
    if csv.is_empty() {
        oracle
            .register_batch(&table.name, slt_oracle_source_batch(table))
            .map_err(|e| e.to_string())?;
    } else {
        let (_, provider) = csv
            .iter()
            .find(|(name, _)| name == &table.name)
            .ok_or("scratch CSV: missing listing")?;
        if oracle
            .register_table(table.name.as_str(), provider.clone())
            .map_err(|e| e.to_string())?
            .is_some()
        {
            return Err("scratch CSV: duplicate oracle table".into());
        }
    }
    Ok(())
}

async fn execute_native_case_with_sources(
    case: &AdaptedCase,
    oracle: SessionContext,
    attempts: &NativeAttempts,
    csv: &[SltCsvListing],
) -> Result<SltRows, DynError> {
    let tables = required_slt_tables(&case.query_sql, &case.tables)
        .map_err(|error| format!("ADAPTER_BLOCKED: {}", error.reason))?;
    if tables.is_empty() {
        return execute_source_free_case(case, oracle, attempts).await;
    }
    let (catalogs, input_schemas) = bound_runtime_inputs(&tables)?;
    let catalog = catalogs
        .first()
        .ok_or("ADAPTER_BLOCKED: query has no registered sources")?;
    let input_schema = input_schemas
        .first()
        .ok_or("ADAPTER_BLOCKED: query has no input schemas")?;
    // External setup uses verified in-memory rows; the oracle evaluates the original query.
    for table in &case.tables {
        if table.external {
            register_slt_fixture(&oracle, table, csv)
                .map_err(|error| format!("ORACLE_BLOCKED: fixture registration: {error}"))?;
        }
    }
    for sql in &case.setup_sql {
        if is_external_setup(sql) {
            continue;
        }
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
    let oracle_schema = oracle_query_schema(&oracle_dataframe)
        .map_err(|error| format!("ORACLE_BLOCKED: query schema: {error}"))?;
    let oracle_types = oracle_schema
        .fields()
        .iter()
        .map(|field| field.data_type().clone())
        .collect::<Vec<_>>();
    validate_slt_output_types(&case.expected_types, &oracle_types)?;
    let mut output_schema = output_relation_schema(input_schema, &oracle_schema, &case.query_sql)
        .map_err(|error| format!("ORACLE_BLOCKED: output schema: {error}"))?;
    attempts.admission();
    let mut zoned_plan = None;
    let timestamp_zone = if bound_timestamp_call(&case.query_sql)? {
        session_type_zone(&case.setup_sql)?
    } else {
        None
    };
    if let Some(zone) = timestamp_zone {
        let (schema, plan) = plan_zoned_bound_timestamp(
            &case.query_sql,
            &catalogs,
            &input_schemas,
            &output_schema.relation_id,
            zone,
        )
        .await?;
        validate_native_oracle_schema(&schema.columns, &oracle_schema)?;
        if schema
            .columns
            .iter()
            .zip(oracle_schema.fields())
            .any(|(native, oracle)| native.nullable != oracle.is_nullable())
        {
            return Err("ORACLE_BLOCKED: native and oracle output nullability differs".into());
        }
        validate_join_projection_aliases(
            &case.query_sql,
            &schema
                .columns
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            &oracle_schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
        )?;
        output_schema = schema;
        zoned_plan = Some(plan);
    } else if let Some(column) =
        singleton_join_count_column(&case.query_sql, &catalogs, &oracle_schema)?
    {
        output_schema.columns = vec![column];
        output_schema.primary_key.clear();
    } else if catalogs.len() == 1 {
        if let Ok(plan) = validate_supported_view_sql(&case.query_sql, catalog) {
            if plan.aggregate_output_identity == Some(SupportedAggregateOutputIdentity::Singleton) {
                let columns = supported_singleton_aggregate_output_columns(&plan, catalog)
                    .map_err(|error| format!("ADMISSION_REJECT: output schema: {error}"))?;
                validate_native_oracle_schema(&columns, &oracle_schema)?;
                if columns
                    .iter()
                    .zip(&output_schema.columns)
                    .any(|(native, oracle)| native.nullable != oracle.nullable)
                {
                    return Err(
                        "ORACLE_BLOCKED: native and oracle output nullability differs".into(),
                    );
                }
                let statement = parse_one(&case.query_sql).map_err(|error| {
                    format!(
                        "ADMISSION_REJECT: accepted singleton projection parse failed for {:?}: {}",
                        case.query_sql, error.reason
                    )
                })?;
                let Statement::Query(query) = statement else {
                    return Err(
                        "ADMISSION_REJECT: accepted singleton requires a query projection".into(),
                    );
                };
                let select = query
                    .body
                    .as_select()
                    .ok_or("ADMISSION_REJECT: accepted singleton requires a SELECT projection")?;
                if select.projection.len() != columns.len() {
                    return Err(
                        "ADMISSION_REJECT: accepted singleton projection width differs".into(),
                    );
                }
                for ((item, native), oracle) in select
                    .projection
                    .iter()
                    .zip(&columns)
                    .zip(&output_schema.columns)
                {
                    match item {
                        SelectItem::ExprWithAlias { alias, .. } => {
                            if native.name != alias.value || oracle.name != alias.value {
                                return Err("ORACLE_BLOCKED: explicit output alias differs".into());
                            }
                        }
                        SelectItem::UnnamedExpr(_) => {}
                        _ => {
                            return Err(
                                "ADMISSION_REJECT: accepted singleton projection is not scalar"
                                    .into(),
                            );
                        }
                    }
                }
                output_schema.columns = columns;
                output_schema.primary_key.clear();
            } else {
                let keys = supported_view_plan_group_keys(&plan);
                let aggregates = supported_view_plan_aggregate_outputs(&plan);
                let names = keys
                    .iter()
                    .map(|key| key.output_column_id.as_str())
                    .chain(
                        aggregates
                            .iter()
                            .map(|aggregate| aggregate.output_column_id.as_str()),
                    )
                    .collect::<Vec<_>>();
                let statement = parse_one(&case.query_sql).map_err(|error| {
                    format!(
                        "ADMISSION_REJECT: grouped projection parse: {}",
                        error.reason
                    )
                })?;
                let Statement::Query(query) = statement else {
                    return Err("ADMISSION_REJECT: grouped query required".into());
                };
                let select = query
                    .body
                    .as_select()
                    .ok_or("ADMISSION_REJECT: grouped SELECT required")?;
                if names.len() != output_schema.columns.len()
                    || select.projection.len() != names.len()
                {
                    return Err("ADMISSION_REJECT: grouped projection width differs".into());
                }
                for ((item, column), name) in select
                    .projection
                    .iter()
                    .zip(&mut output_schema.columns)
                    .zip(names)
                {
                    match item {
                        SelectItem::ExprWithAlias { alias, .. }
                            if alias.value != name || column.name != alias.value =>
                        {
                            return Err("ORACLE_BLOCKED: explicit output alias differs".into());
                        }
                        SelectItem::ExprWithAlias { .. } | SelectItem::UnnamedExpr(_) => {}
                        _ => {
                            return Err("ADMISSION_REJECT: grouped projection is not scalar".into());
                        }
                    }
                    column.name = name.to_owned();
                }
                output_schema.primary_key =
                    keys.into_iter().map(|key| key.output_column_id).collect();
            }
        }
        // Core selects the legacy filter/project lowering before typed-map. Only
        // hand off the typed-map public schema when that legacy validator rejects
        // this SQL and typed-map accepts it; this keeps existing keyed T/R paths
        // and aggregate output handling intact.
        if validate_supported_filter_project_sql(&case.query_sql, catalog).is_err()
            && validate_supported_view_sql(&case.query_sql, catalog).is_err()
        {
            if let Ok(typed_map) = validate_supported_typed_map_sql(&case.query_sql, catalog) {
                let columns = supported_typed_map_output_columns(&typed_map);
                validate_native_oracle_schema(&columns, &oracle_schema)?;
                if columns
                    .iter()
                    .zip(&output_schema.columns)
                    .any(|(native, oracle)| native.nullable != oracle.nullable)
                {
                    return Err(
                        "ORACLE_BLOCKED: native and oracle output nullability differs".into(),
                    );
                }
                let statement = parse_one(&case.query_sql).map_err(|error| {
                    format!(
                        "ADMISSION_REJECT: typed-map projection parse failed for {:?}: {}",
                        case.query_sql, error.reason
                    )
                })?;
                let Statement::Query(query) = statement else {
                    return Err("ADMISSION_REJECT: typed-map requires a query projection".into());
                };
                let select = query
                    .body
                    .as_select()
                    .ok_or("ADMISSION_REJECT: typed-map requires a SELECT projection")?;
                let wildcard_width = catalog
                    .relation_schema
                    .columns
                    .iter()
                    .filter(|column| column.column_id != catalog.relation_schema.weight_column_id)
                    .count();
                let mut ordinal = 0;
                for item in &select.projection {
                    match item {
                        SelectItem::ExprWithAlias { alias, .. } => {
                            let (Some(native), Some(oracle)) =
                                (columns.get(ordinal), output_schema.columns.get(ordinal))
                            else {
                                return Err(
                                    "ADMISSION_REJECT: typed-map projection width differs".into()
                                );
                            };
                            if native.name != alias.value || oracle.name != alias.value {
                                return Err("ORACLE_BLOCKED: explicit output alias differs".into());
                            }
                            ordinal += 1;
                        }
                        SelectItem::UnnamedExpr(_) => ordinal += 1,
                        SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                            ordinal += wildcard_width
                        }
                        _ => {
                            return Err(
                                "ADMISSION_REJECT: typed-map projection is not scalar".into()
                            );
                        }
                    }
                }
                if ordinal != columns.len() {
                    return Err("ADMISSION_REJECT: typed-map projection width differs".into());
                }
                output_schema.columns = columns;
                output_schema.primary_key.clear();
            }
        }
    } else if let Ok(join) = validate_supported_typed_join_project_sql(&case.query_sql, &catalogs) {
        if join.projection.len() != output_schema.columns.len() {
            return Err("ADMISSION_REJECT: typed join projection width differs".into());
        }
        validate_join_projection_aliases(
            &case.query_sql,
            &join
                .projection
                .iter()
                .map(|column| column.output_name.as_str())
                .collect::<Vec<_>>(),
            &output_schema
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
        )?;
        for (column, projection) in output_schema.columns.iter_mut().zip(&join.projection) {
            column.name = projection.output_name.clone();
            if projection.expression.is_none() && projection.coalesce_right_column_id.is_none() {
                let relation_id = if projection.side == SupportedAggregateInputRelationSide::Left {
                    &join.left_relation_id
                } else {
                    &join.right_relation_id
                };
                let source = catalogs
                    .iter()
                    .find(|catalog| &catalog.relation_schema.relation_id == relation_id)
                    .ok_or("ADMISSION_REJECT: typed join relation missing")?;
                let source_column = source
                    .relation_schema
                    .columns
                    .iter()
                    .find(|source_column| source_column.column_id == projection.column_id)
                    .ok_or("ADMISSION_REJECT: typed join column missing")?;
                let source_schema = input_schemas
                    .iter()
                    .find(|schema| &schema.relation_id == relation_id)
                    .ok_or("ADMISSION_REJECT: typed join input schema missing")?;
                let source_type = source_schema
                    .columns
                    .iter()
                    .find(|source| source.name == source_column.name)
                    .ok_or("ADMISSION_REJECT: typed join public column missing")?;
                let nullable = source_column.nullable
                    || join.join_kind == SupportedJoinKind::Full
                    || (join.join_kind == SupportedJoinKind::Left
                        && projection.side == SupportedAggregateInputRelationSide::Right);
                if column.data_type != source_type.data_type {
                    return Err(format!(
                        "SLT_TYPE_MISMATCH: native join type {:?} differs from oracle {:?}",
                        source_type.data_type, column.data_type
                    )
                    .into());
                }
                if column.nullable != nullable {
                    return Err(
                        "ORACLE_BLOCKED: native and oracle join output nullability differs".into(),
                    );
                }
                column.data_type = source_type.data_type.clone();
                column.nullable = nullable;
            }
        }
        output_schema.primary_key.clear();
    }
    let plan = match zoned_plan.map_or_else(
        || lower_supported_sql_to_logical_plan(&case.query_sql, &catalogs, &output_schema),
        Ok,
    ) {
        Ok(plan) => plan,
        Err(error @ ViewPlanError::UnsupportedShape { .. }) => {
            match infer_generic_dag_output_columns(&case.query_sql, &catalogs) {
                Ok(columns) => {
                    validate_native_oracle_schema(&columns, &oracle_schema)?;
                    if columns
                        .iter()
                        .zip(oracle_schema.fields())
                        .any(|(native, oracle)| native.nullable != oracle.is_nullable())
                    {
                        return Err(
                            "ORACLE_BLOCKED: native and oracle output nullability differs".into(),
                        );
                    }
                    validate_dag_projection_names(
                        &case.query_sql,
                        &columns
                            .iter()
                            .map(|column| column.name.as_str())
                            .collect::<Vec<_>>(),
                        &oracle_schema
                            .fields()
                            .iter()
                            .map(|field| field.name().as_str())
                            .collect::<Vec<_>>(),
                        &oracle,
                    )
                    .await?;
                    output_schema.columns = columns;
                    output_schema.primary_key.clear();
                    output_schema.schema_fingerprint = stable_bytes_hash(&serde_json::to_vec(&(
                        &output_schema.relation_id,
                        &output_schema.relation_name,
                        &output_schema.relation_version,
                        &output_schema.columns,
                        &output_schema.primary_key,
                    ))?);
                    let plan = lower_supported_sql_to_logical_plan(
                        &case.query_sql,
                        &catalogs,
                        &output_schema,
                    )
                    .map_err(|error| format!("ADMISSION_REJECT: {error}"))?;
                    if !matches!(
                        &plan.execution,
                        VelorixLogicalViewExecutionV1::NativeDag { .. }
                    ) {
                        return Err(
                            "ADMISSION_REJECT: inferred generic output did not select NativeDag"
                                .into(),
                        );
                    }
                    plan
                }
                Err(_) if needs_bound_dag(&case.query_sql, &catalogs)? => {
                    if session_type_zone(&case.setup_sql)?.is_some()
                        || decimal_literal_mode(&case.setup_sql)?
                    {
                        return Err(format!("ADMISSION_REJECT: {error}").into());
                    }
                    let (schema, plan) = plan_bound_dag(
                        &case.query_sql,
                        &catalogs,
                        &output_schema.relation_id,
                        error,
                    )
                    .await?;
                    validate_native_oracle_schema(&schema.columns, &oracle_schema)?;
                    for (column, field) in schema.columns.iter().zip(oracle_schema.fields()) {
                        if column.nullable != field.is_nullable() {
                            return Err(format!(
                                "SLT_TYPE_MISMATCH: bound DAG output {column:?} differs from oracle {field:?}"
                            )
                            .into());
                        }
                    }
                    // As for core DAGs, check explicit aliases against both plans.
                    // Unaliased display names may include a planner-local qualifier.
                    validate_dag_projection_names(
                        &case.query_sql,
                        &schema
                            .columns
                            .iter()
                            .map(|column| column.name.as_str())
                            .collect::<Vec<_>>(),
                        &oracle_schema
                            .fields()
                            .iter()
                            .map(|field| field.name().as_str())
                            .collect::<Vec<_>>(),
                        &oracle,
                    )
                    .await?;
                    output_schema = schema;
                    plan
                }
                Err(_) if catalogs.len() == 1 => {
                    match velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_scalar_view(
                        &case.query_sql,
                        &catalogs[0],
                        &output_schema.relation_id,
                        session_type_zone(&case.setup_sql)?,
                        RuntimeResourceLimits::default(),
                    )
                    .await
                    .map_err(|df_err| format!("ADMISSION_REJECT: {df_err}"))?
                    {
                        Some(planned) => {
                            validate_native_oracle_schema(
                                &planned.output_schema.columns,
                                &oracle_schema,
                            )?;
                            output_schema.columns = planned.output_schema.columns.clone();
                            output_schema.primary_key.clear();
                            output_schema.schema_fingerprint =
                                planned.output_schema.schema_fingerprint.clone();
                            velorix_core::view_plan::build_datafusion_scalar_logical_plan(
                                &case.query_sql,
                                &input_schemas[0],
                                &output_schema,
                                planned.backend_id,
                                planned.projection_sql,
                                planned.filter_sql,
                                planned.session_time_zone,
                            )
                            .map_err(|df_err| format!("ADMISSION_REJECT: {df_err}"))?
                        }
                        None => return Err(format!("ADMISSION_REJECT: {error}").into()),
                    }
                }
                Err(_) => return Err(format!("ADMISSION_REJECT: {error}").into()),
            }
        }
        Err(error) => return Err(format!("ADMISSION_REJECT: {error}").into()),
    };
    let mut identity = standing_identity(&case.query_sql, &output_schema.relation_id);
    let mut ordered_dag = None;
    if let VelorixLogicalViewExecutionV1::NativeDag { plan: dag, .. } = &plan.execution {
        ordered_dag = validate_dag_output_order(
            &case.query_sql,
            &dag.output_order,
            &output_schema.columns,
            &oracle_dataframe,
        )?;
        validate_native_dag_capability(
            &plan,
            &catalogs,
            &output_schema,
            RuntimeResourceLimits::default(),
        )
        .map_err(|error| format!("ADMISSION_REJECT: {error}"))?;
        identity.input_catalog_hash = if catalogs.len() == 1 {
            catalogs[0].schema_fingerprint.to_string()
        } else {
            stable_bytes_hash(&serde_json::to_vec(&input_schemas)?)
        };
        identity.output_schema_hash = stable_bytes_hash(&serde_json::to_vec(&[&output_schema])?);
        identity.checkpoint_codec_identity = "velorix-materialized-view-state-v1".into();
    } else if let VelorixLogicalViewExecutionV1::DataFusionScalar {
        session_time_zone, ..
    } = &plan.execution
    {
        identity.input_catalog_hash = catalogs[0].schema_fingerprint.to_string();
        identity.output_schema_hash = stable_bytes_hash(&serde_json::to_vec(&[&output_schema])?);
        configure_scalar_identity(&mut identity, session_time_zone.as_deref());
    }
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        &catalogs,
        plan,
        &input_schemas,
        std::slice::from_ref(&output_schema),
    )
    .map_err(|error| format!("RUNTIME_SETUP: {error}"))?;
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
            .any(|row| !key_values.insert(row[..output_schema.primary_key.len()].to_vec()))
        {
            return Err("ORACLE_BLOCKED: inferred output primary key is not unique".into());
        }
    }
    let ingest = tables
        .iter()
        .zip(&catalogs)
        .enumerate()
        .map(|(index, (table, catalog))| RelationInputBatch {
            encoding: RelationInputEncodingV1::SourceRelationV1,
            relation_id: catalog.relation_schema.relation_id.clone(),
            relation_version: catalog.relation_schema.relation_version.clone(),
            stream_id: format!("datafusion-slt-adapter-{index}"),
            partition_id: 0,
            schema_fingerprint: catalog.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: table.rows.len() as u64,
            event_time_watermark: None,
            batches: vec![slt_source_batch(table)],
        })
        .collect();
    attempts.execution();
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("datafusion-slt-adapter-epoch-1").unwrap(),
            ingest,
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

    if let Some(ordinals) = ordered_dag {
        return checked_ordered_dag_rows(actual_rows, &oracle_rows, &ordinals, case.sort_mode);
    }
    let unordered = case.sort_mode == QuerySortMode::NoSort && !query_has_order_by(&case.query_sql);
    let actual_for_compare = apply_slt_sort_mode(actual_rows.clone(), case.sort_mode);
    let oracle_for_compare = apply_slt_sort_mode(oracle_rows.clone(), case.sort_mode);
    let matches = if unordered {
        slt_runtime_rows_match_unordered(&actual_for_compare, &oracle_for_compare)
    } else {
        slt_runtime_rows_match(&actual_for_compare, &oracle_for_compare)
    };
    if !matches {
        if let Some(evidence) =
            ordered_snapshot_policy_difference(&actual_rows, &oracle_rows, !unordered)
        {
            return Err(evidence.into());
        }
        return Err(
            format!("runtime/DataFusion mismatch: {actual_rows:?} vs {oracle_rows:?}").into(),
        );
    }
    Ok(apply_slt_sort_mode(actual_rows, case.sort_mode))
}

// Compare the native binding to the oracle's resolved sort, not to the
// expected rows. Even an empty result can hide a different session NULL order.
fn validate_dag_output_order(
    sql: &str,
    keys: &[OutputSortKey],
    columns: &[ColumnSchema],
    frame: &datafusion::dataframe::DataFrame,
) -> Result<Option<Vec<usize>>, DynError> {
    use datafusion::{
        logical_expr::{Expr, LogicalPlan},
        sql::sqlparser::ast::OrderByKind,
    };

    let Ok(Statement::Query(query)) = parse_one(sql) else {
        return Err("ORACLE_BLOCKED: cannot inspect DAG output ordering".into());
    };
    let Some(order) = &query.order_by else {
        if !keys.is_empty() {
            return Err("SLT_ORDER_MISMATCH: native sort keys without SQL ORDER BY".into());
        }
        return Ok(None);
    };
    let OrderByKind::Expressions(items) = &order.kind else {
        return Err("ORACLE_BLOCKED: expected explicit DAG sort keys".into());
    };
    // Only a direct outer LIMIT may wrap the sort that selects ranked rows.
    // Never search nested plans for a convenient sort.
    let (state, plan) = frame.clone().into_parts();
    let sort_input = match (&plan, query.limit_clause.is_some() || query.fetch.is_some()) {
        (LogicalPlan::Limit(limit), true) => limit.input.as_ref(),
        (_, false) => &plan,
        _ => return Err("SLT_ORDER_MISMATCH: missing outer DataFusion limit".into()),
    };
    let LogicalPlan::Sort(sort) = sort_input else {
        return Err("SLT_ORDER_MISMATCH: expected DataFusion Sort or Limit over Sort".into());
    };
    if sort.fetch.is_some() {
        return Err("SLT_ORDER_MISMATCH: unexpected truncating DataFusion sort".into());
    }
    if keys.is_empty() || keys.len() != sort.expr.len() || keys.len() != items.len() {
        return Err("SLT_ORDER_MISMATCH: missing or extra native sort keys".into());
    }
    let implicit_nulls = items.iter().any(|item| item.options.nulls_first.is_none());
    let unsupported_setting = if implicit_nulls {
        state
            .config_options()
            .entries()
            .into_iter()
            .find(|entry| entry.key == "datafusion.sql_parser.default_null_ordering")
            .ok_or("ORACLE_BLOCKED: missing DataFusion default_null_ordering")?
            .value
            .filter(|value| !value.is_empty() && !value.eq_ignore_ascii_case("nulls_max"))
    } else {
        None
    };
    let mut ordinals = Vec::with_capacity(keys.len());
    for ((key, oracle), item) in keys.iter().zip(&sort.expr).zip(items) {
        let Expr::Column(column) = &oracle.expr else {
            return Err("ORACLE_BLOCKED: DAG sort key is not a resolved output column".into());
        };
        let ordinal = sort
            .input
            .schema()
            .index_of_column(column)
            .map_err(|error| format!("ORACLE_BLOCKED: DAG sort column: {error}"))?;
        let explicit = item.options.nulls_first;
        ordinals.push(ordinal);
        if columns.get(ordinal).is_none_or(|c| c.name != key.column)
            || key.descending == oracle.asc
            || key.nulls_first != explicit.unwrap_or(key.descending)
            || ((explicit.is_some() || unsupported_setting.is_none())
                && key.nulls_first != oracle.nulls_first)
        {
            return Err(format!(
                "SLT_ORDER_MISMATCH: native={key:?}, DataFusion ordinal={ordinal}, sort={oracle:?}"
            )
            .into());
        }
    }
    // A coincidentally matching direction or a null-free input is not proof
    // that the native planner replayed the oracle's session configuration.
    if let Some(value) = unsupported_setting {
        return Err(format!(
            "UNSUPPORTED_CONFIGURATION: native DAG cannot replay datafusion.sql_parser.default_null_ordering={value:?} for implicit NULL placement"
        )
        .into());
    }
    Ok(Some(ordinals))
}

fn checked_ordered_dag_rows(
    actual: SltRows,
    oracle: &SltRows,
    ordinals: &[usize],
    mode: QuerySortMode,
) -> Result<SltRows, DynError> {
    // Equal SQL keys need not have the same physical tie-breaker in two
    // engines. Never sort across different keys, even for SLT rowsort.
    let same_key = |a: &Vec<SltValue>, b: &Vec<SltValue>| {
        ordinals
            .iter()
            .all(|&i| a.get(i).is_some_and(|v| Some(v) == b.get(i)))
    };
    if ordinals.is_empty()
        || actual.len() != oracle.len()
        || !actual.iter().zip(oracle).all(|(a, b)| same_key(a, b))
    {
        return Err(
            format!("SLT_ORDER_MISMATCH: snapshot={actual:?}, DataFusion={oracle:?}").into(),
        );
    }
    if !slt_runtime_rows_match(&actual, oracle) {
        for (left, right) in actual.chunk_by(same_key).zip(oracle.chunk_by(same_key)) {
            if !slt_runtime_rows_match_unordered(&left.to_vec(), &right.to_vec()) {
                return Err(
                    format!("runtime/DataFusion mismatch: {actual:?} vs {oracle:?}").into(),
                );
            }
        }
    }
    Ok(apply_slt_sort_mode(actual, mode))
}

// A plain star over an inlined view inherits the derived SELECT's fields,
// in order. The DAG names an unnamed expression by its SQL spelling, whereas
// DataFusion names the bound expression (including resolved qualifiers).
// Bind both to the same source ordinal; never strip qualifiers from names.
async fn validate_dag_projection_names(
    sql: &str,
    native: &[&str],
    oracle: &[&str],
    context: &SessionContext,
) -> Result<(), DynError> {
    use datafusion::sql::sqlparser::ast::{Query, TableFactor};

    fn wildcard_source(query: &Query) -> Option<&Query> {
        let select = query.body.as_select()?;
        let ([SelectItem::Wildcard(options)], [from]) =
            (select.projection.as_slice(), select.from.as_slice())
        else {
            return None;
        };
        let TableFactor::Derived {
            lateral: false,
            subquery,
            alias,
            sample: None,
        } = &from.relation
        else {
            return None;
        };
        if query.with.is_some()
            || !from.joins.is_empty()
            || !options.to_string().is_empty()
            || alias.as_ref().is_some_and(|a| !a.columns.is_empty())
        {
            return None;
        }
        Some(subquery)
    }

    let query = projection_query(sql)?;
    let fallback = || validate_projection_aliases(&query, native, oracle);
    let Some(source) = wildcard_source(&query) else {
        return fallback();
    };
    let Some(select) = source.body.as_select() else {
        return fallback();
    };
    let mut generated = false;
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(Expr::Function(_)) => generated = true,
            SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. } => {}
            _ => return fallback(),
        }
    }
    if !generated {
        return fallback();
    }
    // Plan only the inner query in the already bound session. No collection,
    // and no oracle name is substituted into the native output schema.
    let plan = context
        .state()
        .create_logical_plan(&source.to_string())
        .await
        .map_err(|error| format!("ORACLE_BLOCKED: derived wildcard source: {error}"))?;
    let fields = plan.schema().fields();
    if native.len() != select.projection.len()
        || oracle.len() != native.len()
        || fields.len() != native.len()
    {
        return Err(format!(
            "ORACLE_BLOCKED: derived wildcard width differs: native={native:?}, oracle={oracle:?}, source={fields:?}"
        ).into());
    }
    for (index, item) in select.projection.iter().enumerate() {
        let bound = fields[index].name().as_str();
        let native_matches = match item {
            SelectItem::UnnamedExpr(expr @ Expr::Function(_)) => native[index] == expr.to_string(),
            _ => native[index] == bound,
        };
        if !native_matches || oracle[index] != bound {
            return Err(format!(
                "ORACLE_BLOCKED: expanded output names or order differ at {index}: native={native:?}, oracle={oracle:?}, source={item}, bound={bound:?}"
            ).into());
        }
    }
    Ok(())
}

fn validate_join_projection_aliases(
    sql: &str,
    native: &[&str],
    oracle: &[&str],
) -> Result<(), DynError> {
    validate_projection_aliases(projection_query(sql)?.as_ref(), native, oracle)
}

fn projection_query(sql: &str) -> Result<Box<datafusion::sql::sqlparser::ast::Query>, DynError> {
    let Statement::Query(query) = parse_one(sql).map_err(|error| {
        format!(
            "ADMISSION_REJECT: typed join projection parse: {}",
            error.reason
        )
    })?
    else {
        return Err("ADMISSION_REJECT: typed join requires a query".into());
    };
    Ok(query)
}

fn validate_projection_aliases(
    query: &datafusion::sql::sqlparser::ast::Query,
    native: &[&str],
    oracle: &[&str],
) -> Result<(), DynError> {
    let select = query
        .body
        .as_select()
        .ok_or("ADMISSION_REJECT: typed join requires SELECT")?;
    if select.projection.iter().any(|item| {
        matches!(
            item,
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
        )
    }) {
        if native.is_empty() || native != oracle {
            return Err(format!(
                "ORACLE_BLOCKED: expanded output names or order differ: native={native:?}, oracle={oracle:?}"
            ).into());
        }
        return Ok(());
    }
    if select.projection.len() != native.len() || native.len() != oracle.len() {
        return Err("ADMISSION_REJECT: typed join projection width differs".into());
    }
    for ((item, native), oracle) in select.projection.iter().zip(native).zip(oracle) {
        if let SelectItem::ExprWithAlias { alias, .. } = item {
            if alias.value != *native || alias.value != *oracle {
                return Err("ORACLE_BLOCKED: explicit output alias differs".into());
            }
        }
    }
    Ok(())
}

#[test]
fn single_source_wildcard_expansion_checks_names_and_order() {
    let sql = "SELECT a AS a1, b AS b1, * EXCEPT(a) FROM t";
    let expected = ["a1", "b1", "b", "c", "d"];
    assert!(validate_join_projection_aliases(sql, &expected, &expected).is_ok());
    assert!(
        validate_join_projection_aliases(sql, &["a1", "b1", "b", "d", "c"], &expected).is_err()
    );
    assert!(
        validate_join_projection_aliases(sql, &["a1", "b1", "a", "b", "c", "d"], &expected)
            .is_err()
    );
}

#[tokio::test]
async fn inlined_view_star_binds_generated_aggregate_names_at_the_source() {
    // select.slt:1798 after the inventory expands v into a derived table.
    let sql = "SELECT * FROM (SELECT count(id) FROM users) v";
    let fixture = format!(
        "statement ok\ncreate table users (id int, name varchar);\n\n\
         statement ok\ninsert into users values (1, 'Tom');\n\n\
         query I\n{sql}\n----\n1\n"
    );
    let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
    let catalog = register_slt_relation(&case.tables[0]);
    let columns = infer_generic_dag_output_columns(sql, &[catalog]).unwrap();
    assert_eq!(columns[0].name, "count(id)");
    let context = SessionContext::new();
    for setup in &case.setup_sql {
        context.sql(setup).await.unwrap().collect().await.unwrap();
    }
    let frame = context.sql(sql).await.unwrap();
    let schema = oracle_query_schema(&frame).unwrap();
    assert_eq!(schema.fields()[0].name(), "count(users.id)");
    assert_eq!(
        execute_case(&case).await.unwrap(),
        vec![vec![SltValue::Integer(1)]]
    );
}

#[tokio::test]
async fn derived_star_rejects_wrong_binding_alias_width_and_order() {
    let context = SessionContext::new();
    context
        .sql("CREATE TABLE t (a BIGINT, b BIGINT)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let sql = "SELECT * FROM (SELECT count(a), count(b), max(a) AS largest FROM t AS s) v";
    let native = ["count(a)", "count(b)", "largest"];
    let oracle = ["count(s.a)", "count(s.b)", "largest"];
    validate_dag_projection_names(sql, &native, &oracle, &context)
        .await
        .unwrap();
    for wrong in [
        ["count(b)", "count(a)", "largest"],
        ["count(a)", "count(b)", "renamed"],
        ["count(a)", "max(b)", "largest"],
    ] {
        assert!(
            validate_dag_projection_names(sql, &wrong, &oracle, &context)
                .await
                .is_err()
        );
    }
    for wrong in [
        ["count(s.b)", "count(s.a)", "largest"],
        ["count(s.a)", "count(s.b)", "renamed"],
        ["count(t.a)", "count(t.b)", "largest"],
    ] {
        assert!(
            validate_dag_projection_names(sql, &native, &wrong, &context)
                .await
                .is_err()
        );
    }
    assert!(
        validate_dag_projection_names(sql, &native[..2], &oracle, &context)
            .await
            .is_err()
    );
    assert!(
        validate_dag_projection_names(sql, &native[..2], &oracle[..2], &context)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn unaliased_self_join_count_uses_native_name_and_preserves_multiplicity() {
    // DF56 pg_compat_timestamptz.slt:223. The duplicated instant contributes
    // four matches, not two. Replay the original setup for the oracle too.
    let create = "CREATE TABLE tstz_utc AS
SELECT column1 AS id, column2::timestamptz AS ts
FROM (VALUES
  (1, '2024-07-01T00:00:00Z'),
  (2, '2024-07-01T06:00:00Z'),
  (3, '2024-07-01T12:00:00Z'),
  (3, '2024-07-01T12:00:00Z'),
  (4, '2024-07-01T18:00:00Z'));";
    let sql = "SELECT count(*) FROM tstz_utc l JOIN tstz_utc r ON l.ts = r.ts";
    let history = vec![
        "SET datafusion.execution.time_zone = '+00:00';".to_string(),
        create.to_string(),
    ];
    let blocks = parse_slt(&format!(
        "statement ok\n{create}\n\nquery I\n{sql}\n----\n7\n"
    ))
    .unwrap();
    let mut case =
        adapt_blocks_with_generated_tables(&blocks, BTreeMap::new(), &BTreeMap::new(), &history)
            .await
            .unwrap();
    case.setup_sql = history;
    assert_eq!(case.query_sql, sql);
    assert_eq!(case.tables.len(), 1);
    assert_eq!(
        execute_case(&case).await.unwrap(),
        [vec![SltValue::Integer(7)]]
    );
}

#[tokio::test]
async fn self_join_count_checks_explicit_alias_and_oracle_contract() {
    let sql = "SELECT COUNT(*) AS pairs FROM items a INNER JOIN items b ON a.k = b.k";
    let fixture = format!(
        "statement ok\nCREATE TABLE items (k BIGINT NOT NULL);\n\n\
         statement ok\nINSERT INTO items VALUES (5), (5), (9);\n\n\
         query I\n{sql}\n----\n5\n"
    );
    let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
    assert_eq!(
        execute_case(&case).await.unwrap(),
        [vec![SltValue::Integer(5)]]
    );
    let catalogs = [register_slt_relation(&case.tables[0])];
    let oracle = SessionContext::new();
    for wrong in [
        "SELECT 1 AS other",
        "SELECT CAST(1 AS INT) AS pairs",
        "SELECT CAST(NULL AS BIGINT) AS pairs",
        "SELECT 1 AS pairs, 2 AS extra",
    ] {
        let frame = oracle.sql(wrong).await.unwrap();
        let schema = oracle_query_schema(&frame).unwrap();
        let error = singleton_join_count_column(sql, &catalogs, &schema).unwrap_err();
        assert!(
            error.to_string().starts_with("SLT_TYPE_MISMATCH:"),
            "{error}"
        );
    }
}

#[test]
fn join_explicit_alias_must_match_native_and_oracle() {
    let sql = "SELECT l.payload AS label, r.payload FROM l JOIN r ON l.id = r.id";
    assert!(
        validate_join_projection_aliases(sql, &["label", "payload"], &["label", "payload"]).is_ok()
    );
    assert!(
        validate_join_projection_aliases(sql, &["other", "payload"], &["label", "payload"])
            .is_err()
    );
    assert!(
        validate_join_projection_aliases(sql, &["label", "payload"], &["other", "payload"])
            .is_err()
    );
}

#[tokio::test]
async fn unsupported_native_query_is_rejected_before_oracle_evaluation() {
    let fixture = "statement ok\nCREATE TABLE users (column1 BIGINT);\n\nstatement ok\nINSERT INTO users VALUES (1);\n\nquery I\nSELECT column1 FROM users;\n----\n1\n";
    let mut case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    case.query_sql = "SELECT oracle_error(column1) FROM users".into();

    let oracle = SessionContext::new();
    oracle
        .register_batch("users", slt_oracle_source_batch(&case.tables[0]))
        .unwrap();
    oracle.register_udf(datafusion::logical_expr::create_udf(
        "oracle_error",
        vec![DataType::Int64],
        DataType::Int64,
        datafusion::logical_expr::Volatility::Immutable,
        Arc::new(|_| {
            Err(datafusion::common::DataFusionError::Execution(
                "intentional oracle evaluation error".into(),
            ))
        }),
    ));
    assert!(oracle
        .sql(&case.query_sql)
        .await
        .unwrap()
        .collect()
        .await
        .is_err());

    let oracle = SessionContext::new();
    oracle.register_udf(datafusion::logical_expr::create_udf(
        "oracle_error",
        vec![DataType::Int64],
        DataType::Int64,
        datafusion::logical_expr::Volatility::Immutable,
        Arc::new(|_| {
            Err(datafusion::common::DataFusionError::Execution(
                "intentional oracle evaluation error".into(),
            ))
        }),
    ));
    let error = execute_native_case_with_oracle(&case, oracle)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.starts_with("ADMISSION_REJECT:"), "{error}");
}

#[tokio::test]
async fn unaliased_global_sum_expression_uses_native_public_schema() {
    let duplicate_setup = "statement ok\nCREATE TABLE sum_simplify_t (column1 BIGINT);\n\nstatement ok\nINSERT INTO sum_simplify_t VALUES (2), (2), (NULL);";
    // DataFusion 55.1.0 aggregates_simplify.slt: original setup, query and expected value.
    let original_setup = "statement ok\nCREATE TABLE sum_simplify_t AS VALUES (1, 100), (1, 200), (2, 100), (NULL, NULL);";
    for (setup, sql, name, expected) in [
        (
            duplicate_setup,
            "SELECT SUM(column1+1) FROM sum_simplify_t",
            "sum",
            6,
        ),
        (
            duplicate_setup,
            "SELECT SUM(column1+1) AS total FROM sum_simplify_t",
            "total",
            6,
        ),
        (
            original_setup,
            "SELECT SUM(column1 + 1) FROM sum_simplify_t;",
            "sum",
            7,
        ),
    ] {
        let fixture = format!("{setup}\n\nquery I\n{sql}\n----\n{expected}\n");
        let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
        assert!(!case.tables[0].external);
        assert_eq!(case.query_sql, sql);
        assert_eq!(case.expected_raw, [expected.to_string()]);
        assert!(case.tables[0].nullable[0]);
        assert_eq!(case.tables[0].types[0], SltColumnType::Integer);
        if expected == 6 {
            assert_eq!(
                case.tables[0].rows,
                vec![
                    vec![SltValue::Integer(2)],
                    vec![SltValue::Integer(2)],
                    vec![SltValue::Null]
                ]
            );
        }
        let catalog = register_slt_relation(&case.tables[0]);
        assert!(catalog.relation_schema.primary_key_column_ids.is_empty());
        let plan = validate_supported_view_sql(&case.query_sql, &catalog).unwrap();
        assert_eq!(
            plan.aggregate_output_identity,
            Some(SupportedAggregateOutputIdentity::Singleton)
        );
        let columns = supported_singleton_aggregate_output_columns(&plan, &catalog).unwrap();
        assert_eq!(
            columns,
            vec![ColumnSchema {
                name: name.into(),
                data_type: SqlDataType::Int64,
                nullable: true
            }]
        );
        assert_eq!(
            execute_case(&case).await.unwrap(),
            vec![vec![SltValue::Integer(expected)]]
        );
    }
}

fn apply_sort_mode(mut rows: IntRows, sort_mode: QuerySortMode) -> IntRows {
    if sort_mode == QuerySortMode::RowSort {
        rows.sort_by_key(|row| row.iter().map(i64::to_string).collect::<Vec<_>>());
    }
    rows
}

fn apply_slt_sort_mode(mut rows: SltRows, sort_mode: QuerySortMode) -> SltRows {
    if sort_mode == QuerySortMode::RowSort {
        // SLT orders by display. Break display ties by the same typed equality
        // as slt_runtime_rows_match, not by insertion order or raw float bits.
        rows.sort_by_cached_key(|row| {
            let typed = row
                .iter()
                .map(|value| match value {
                    SltValue::Float32(_) => SltValue::Float32(0),
                    SltValue::Float64(_) => SltValue::Float64(0),
                    other => other.clone(),
                })
                .collect::<Vec<_>>();
            (slt_row_order_key(row), typed)
        });
    }
    rows
}

fn query_has_order_by(sql: &str) -> bool {
    matches!(parse_one(sql), Ok(Statement::Query(query)) if query.order_by.is_some())
}

#[test]
fn ordered_materialized_snapshot_mismatch_is_explicit_policy_evidence() {
    let actual = vec![
        vec![SltValue::Text("a".into()), SltValue::Integer(1)],
        vec![SltValue::Text("b".into()), SltValue::Integer(3)],
        vec![SltValue::Text("c".into()), SltValue::Integer(4)],
    ];
    let expected = vec![
        vec![SltValue::Text("c".into()), SltValue::Integer(4)],
        vec![SltValue::Text("b".into()), SltValue::Integer(3)],
        vec![SltValue::Text("a".into()), SltValue::Integer(1)],
    ];

    let evidence = ordered_snapshot_policy_difference(&actual, &expected, true).unwrap();
    assert!(evidence.starts_with("POLICY_DIFFERENCE:"));
    assert!(evidence.contains("\"rows_equal_as_unordered_multiset\":true"));
    assert!(evidence.contains("\"public_api_order_by_verified\":false"));
    assert!(ordered_snapshot_policy_difference(&actual, &expected, false).is_none());
    assert!(ordered_snapshot_policy_difference(&actual, &actual, true).is_none());
    let different_rows = vec![expected[0].clone()];
    assert!(ordered_snapshot_policy_difference(&actual, &different_rows, true).is_none());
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
        let logical =
            slt_output_data_type(actual).map_err(|error| format!("OUTPUT_BLOCKED: {error}"))?;
        let matches = match expected {
            '?' => true,
            'B' => matches!(actual, DataType::Boolean),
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
            'T' => logical == SqlDataType::Utf8,
            'R' => matches!(
                actual,
                DataType::Float32 | DataType::Float64 | DataType::Decimal128(_, _)
            ),
            'D' => matches!(
                actual,
                DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_)
            ),
            'P' => matches!(actual, DataType::Timestamp(_, _)),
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
fn slt_real_format_matches_pinned_datafusion_conversion() {
    for (value, expected) in [
        (1.2345678901234, "1.234567890123"),
        (1.2345678901236, "1.234567890124"),
        (-1.2345678901236, "-1.234567890124"),
        (0.0000000000004, "0"),
        (1e20, "100000000000000000000"),
        (-0.0, "0"),
        (f64::NAN, "NaN"),
        (-f64::NAN, "NaN"),
        (f64::INFINITY, "Infinity"),
        (f64::NEG_INFINITY, "-Infinity"),
    ] {
        assert_eq!(SltValue::Float64(value.to_bits()).render(), expected);
    }
    let value = 0.12345679f32;
    assert_eq!(SltValue::Float32(value.to_bits()).render(), "0.12345679");
    assert_ne!(render_slt_float(value), render_slt_float(f64::from(value)));
    assert_eq!(render_slt_float(f32::NAN), "NaN");
    assert_eq!(render_slt_float(f32::INFINITY), "Infinity");
    assert_eq!(render_slt_float(f32::NEG_INFINITY), "-Infinity");
}

#[tokio::test]
async fn source_free_literal_similar_to_matches_df56_and_restores() {
    // DF56 strings.slt:83–101,263–266. SQL treats dot and anchors literally.
    for (value, pattern, positive, negative) in [
        ("'a.'", "'a.'", "true", "false"),
        ("'ab'", "'a.'", "false", "true"),
        ("'^x$'", "'^x$'", "true", "false"),
        ("'x'", "'^x$'", "false", "true"),
        ("'a'", "NULL", "NULL", "NULL"),
        ("NULL", "'a.'", "NULL", "NULL"),
    ] {
        for (op, expected) in [("SIMILAR TO", positive), ("NOT SIMILAR TO", negative)] {
            let sql = format!("SELECT {value} {op} {pattern};");
            let fixture = format!("query B\n{sql}\n----\n{expected}\n");
            let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
            assert_eq!(case.query_sql, sql);
            // Require actual native admission through the shared source-free
            // projection planner, not just success from the reference engine.
            let (_, schema, _) = plan_source_free_case(&sql, &[], &NativeAttempts::default())
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert_eq!(schema.columns[0].data_type, SqlDataType::Bool, "{sql}");
            let rows = execute_case(&case)
                .await
                .unwrap_or_else(|error| panic!("{fixture}: {error}"));
            assert_eq!(rows, case.expected, "{sql}");
        }
    }
}

#[tokio::test]
async fn post_aggregate_null_median_matches_df56_and_restores() {
    let sql = "select median(NULL), arrow_typeof(median(NULL));";
    let fixture = format!("query ?T\n{sql}\n----\nNULL Null\n");
    let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
    assert_eq!(execute_case(&case).await.unwrap(), case.expected);
    let (identity, schema, mut runtime) = source_free_runtime(sql).unwrap();
    assert_eq!(schema.columns[0].data_type, SqlDataType::Null);
    assert!(schema.columns[0].nullable);
    runtime
        .apply_changes(1, EpochIdempotencyKey::new("median-null").unwrap(), vec![])
        .unwrap();
    let restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    let rows = snapshot_slt_rows(
        restored.as_ref(),
        &identity,
        &identity.view_ids[0],
        &schema,
        "?T",
        1,
    )
    .unwrap();
    assert_eq!(rows, case.expected);
}

#[tokio::test]
async fn post_aggregate_signed_zero_group_matches_df56() {
    let sql = "SELECT a, 1.0 / a AS inv, COUNT(*)\nFROM (SELECT 0.0 AS a UNION ALL SELECT -0.0 UNION ALL SELECT 0.0)\nGROUP BY a;";
    let fixture = format!("query RRI rowsort\n{sql}\n----\n0 Infinity 3\n");
    let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
    let rows = execute_case(&case).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][1], SltValue::Float64(f64::INFINITY.to_bits()));
}

#[tokio::test]
async fn source_free_null_percentile_matches_df56_and_rejects_legacy_real_header() {
    // DF56 aggregate.slt:10015–10018, plus other valid percentile literals.
    for percentile in ["0.5", "0.25", "0.75", "0.0", "1.0"] {
        let expr = format!("percentile_cont(null, {percentile})");
        let sql = format!("select {expr}, arrow_typeof({expr});");
        let fixture = format!("query ?T\n{sql}\n----\nNULL Null\n");
        let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
        assert_eq!(case.query_sql, sql);
        let (_, schema, _) =
            source_free_runtime(&sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(schema.columns[0].data_type, SqlDataType::Null, "{sql}");
        assert!(schema.columns[0].nullable, "{sql}");
        assert_eq!(schema.columns[1].data_type, SqlDataType::Utf8, "{sql}");
        let rows = execute_case(&case)
            .await
            .unwrap_or_else(|error| panic!("{fixture}: {error}"));
        assert_eq!(rows, case.expected, "{sql}");
    }

    // DF55 aggregate.slt:8820 used R. Only the header changes here: the
    // single aggregate itself must execute successfully with DF56's Null type.
    let sql = "select percentile_cont(null, 0.5);";
    let (_, schema, _) = source_free_runtime(sql).unwrap();
    assert_eq!(schema.columns[0].data_type, SqlDataType::Null);
    let fixture = format!("query ?\n{sql}\n----\nNULL\n");
    let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
    assert_eq!(execute_case(&case).await.unwrap(), case.expected);
    let legacy = fixture.replacen("query ?", "query R", 1);
    let case = adapt_blocks(&parse_slt(&legacy).unwrap()).unwrap();
    let error = execute_case(&case).await.unwrap_err().to_string();
    assert!(
        error
            .starts_with("SLT_TYPE_MISMATCH: column 1 has SQLLogicTest type R but Arrow type Null"),
        "{error}"
    );
}

#[tokio::test]
async fn untyped_null_percentile_matches_datafusion_56_schema_and_slt_header() {
    // DataFusion 56.0.0 aggregate.slt:10016. Check the adapter independently
    // of product admission: a nullable Float64 is not an Arrow Null column.
    for (sql, header, expected) in [
        ("select percentile_cont(null, 0.5);", "?", "NULL"),
        (
            "select percentile_cont(null, 0.5), arrow_typeof(percentile_cont(null, 0.5));",
            "?T",
            "NULL Null",
        ),
    ] {
        let fixture = format!("query {header}\n{sql}\n----\n{expected}\n");
        let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
        let frame = SessionContext::new().sql(sql).await.unwrap();
        let schema = oracle_query_schema(&frame).unwrap();
        assert_eq!(schema.field(0).data_type(), &DataType::Null);
        let types = schema
            .fields()
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        validate_slt_output_types(&case.expected_types, &types).unwrap();
        assert!(validate_slt_output_types(&header.replace('?', "R"), &types).is_err());
        let mut columns = vec![ColumnSchema {
            name: "p".into(),
            data_type: SqlDataType::Null,
            nullable: true,
        }];
        if header == "?T" {
            columns.push(ColumnSchema {
                name: "ty".into(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            });
        }
        validate_native_oracle_schema(&columns, &schema).unwrap();
        columns[0].data_type = SqlDataType::Float64;
        assert!(validate_native_oracle_schema(&columns, &schema).is_err());
        let rows = read_slt_rows(&frame.collect().await.unwrap()).unwrap();
        assert_eq!(rows, case.expected);
        assert_eq!(render_slt_rows(&rows), [expected]);
    }
}

#[test]
fn folded_null_predicates_survive_restore() {
    let sql = "SELECT coalesce(NULL, NULL) IS NULL AS a, least(NULL, NULL) IS NOT NULL AS b";
    let (identity, schema, mut runtime) = source_free_runtime(sql).unwrap();
    runtime
        .apply_changes(1, EpochIdempotencyKey::new("null-tests").unwrap(), vec![])
        .unwrap();
    let restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    for instance in [runtime.as_ref(), restored.as_ref()] {
        let rows = snapshot_slt_rows(instance, &identity, &identity.view_ids[0], &schema, "BB", 1)
            .unwrap();
        assert_eq!(
            rows,
            vec![vec![SltValue::Boolean(true), SltValue::Boolean(false)]]
        );
    }
}

#[test]
fn physical_null_requires_nullable_fields_even_without_rows() {
    let (_, mut expected, _) = source_free_runtime("SELECT coalesce(NULL, NULL) AS n").unwrap();
    let empty = |nullable| {
        RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
            "n",
            DataType::Null,
            nullable,
        )])))
    };
    let valid = empty(true);
    validate_slt_physical_schema(&expected, valid.schema().as_ref()).unwrap();
    assert!(validate_slt_physical_schema(&expected, empty(false).schema().as_ref()).is_err());
    expected.columns[0].nullable = false;
    assert!(validate_slt_physical_schema(&expected, valid.schema().as_ref()).is_err());
}

#[tokio::test]
async fn null_output_is_not_a_wildcard_or_a_real_by_default() {
    let frame = SessionContext::new()
        .sql("SELECT NULL AS p, 'NULL' AS s")
        .await
        .unwrap();
    let schema = oracle_query_schema(&frame).unwrap();
    assert_eq!(schema.field(0).data_type(), &DataType::Null);
    let rows = read_slt_rows(&frame.collect().await.unwrap()).unwrap();
    assert_eq!(
        rows,
        vec![vec![SltValue::Null, SltValue::Text("NULL".into())]]
    );
    validate_slt_output_types("?", &[DataType::Null]).unwrap();
    for header in ["R", "I", "T", "B", "P", "D"] {
        assert!(validate_slt_output_types(header, &[DataType::Null]).is_err());
    }
    let actual = SessionContext::new()
        .sql("SELECT NULL AS unrelated, percentile_cont(NULL, 0.75) AS p")
        .await
        .unwrap();
    let schema = oracle_query_schema(&actual).unwrap();
    assert_eq!(schema.field(0).data_type(), &DataType::Null);
    assert_eq!(schema.field(1).data_type(), &DataType::Null);
}

#[test]
fn slt_real_comparison_keeps_value_kinds_and_physical_types() {
    let rows = |value| vec![vec![value]];
    assert!(slt_runtime_rows_match(
        &rows(SltValue::Float64(1.2345678901231f64.to_bits())),
        &rows(SltValue::Float64(1.2345678901234f64.to_bits()))
    ));
    for (actual, oracle) in [
        (
            SltValue::Float32(1f32.to_bits()),
            SltValue::Float64(1f64.to_bits()),
        ),
        (SltValue::Null, SltValue::Text("NULL".into())),
        (SltValue::Integer(1), SltValue::Unsigned(1)),
        (SltValue::Float64(1f64.to_bits()), SltValue::Integer(1)),
        (
            SltValue::Float64(1.234567890123f64.to_bits()),
            SltValue::Float64(1.234567890124f64.to_bits()),
        ),
    ] {
        assert!(!slt_runtime_rows_match(&rows(actual), &rows(oracle)));
    }
    for data_type in [DataType::Float32, DataType::Float64] {
        validate_slt_output_types("R", std::slice::from_ref(&data_type)).unwrap();
        assert!(validate_slt_output_types("I", &[data_type])
            .unwrap_err()
            .to_string()
            .contains("SLT_TYPE_MISMATCH"));
    }
    assert!(validate_slt_output_types("R", &[DataType::Int64])
        .unwrap_err()
        .to_string()
        .contains("SLT_TYPE_MISMATCH"));
    validate_slt_output_types("R", &[DataType::Decimal128(10, 2)]).unwrap();
    assert!(validate_slt_output_types("T", &[DataType::Decimal128(10, 2)]).is_err());
    let expected = register_slt_relation(&SltTable {
        name: "items".into(),
        columns: vec!["value".into()],
        types: vec![SltColumnType::Float32],
        nullable: vec![true],
        rows: vec![vec![SltValue::Null]],
        external: false,
    });
    // The output contract must distinguish even all-NULL Float32/Float64 columns.
    let schema = catalog_input_relation_schema(&expected).unwrap();
    validate_slt_physical_schema(
        &schema,
        &Schema::new(vec![Field::new("value", DataType::Float32, true)]),
    )
    .unwrap();
    for data_type in [DataType::Float64, DataType::Int32] {
        assert!(validate_slt_physical_schema(
            &schema,
            &Schema::new(vec![Field::new("value", data_type, true)])
        )
        .is_err());
    }
}

#[tokio::test]
async fn real_projection_preserves_original_expectations_and_rejects_wrong_digits_and_types() {
    let fixture = "statement ok\nCREATE TABLE readings (id BIGINT NOT NULL, reading DOUBLE);\n\nstatement ok\nINSERT INTO readings VALUES (1, 1.2345678901234), (2, NULL);\n\nquery IR rowsort\nSELECT id, reading FROM readings;\n----\n1 1.234567890123\n2 NULL\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(case.expected_raw, ["1 1.234567890123", "2 NULL"]);
    assert!(matches!(case.expected[0][1], SltValue::Float64(_)));
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    assert_eq!(report.counts.reject, 0, "{:?}", report.records);
    for (fixture, error) in [
        (
            fixture.replace("1 1.234567890123\n", "1 1.234567890124\n"),
            "runtime/SLT mismatch",
        ),
        (fixture.replace("query IR", "query RR"), "SLT_TYPE_MISMATCH"),
    ] {
        let report = run_slt_fixture(&fixture).await;
        assert_eq!(report.counts.pass, 0);
        assert_eq!(report.counts.mismatch, 1, "{:?}", report.records);
        assert!(
            report.records[0].detail.contains(error),
            "{:?}",
            report.records
        );
    }
    let fixture = "statement ok\nCREATE TABLE readings (reading REAL);\n\nstatement ok\nINSERT INTO readings VALUES (0.12345679);\n\nquery R nosort\nSELECT reading FROM readings;\n----\n0.12345679\n";
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    let wrong = fixture.replace("----\n0.12345679", "----\n0.123456791043");
    let report = run_slt_fixture(&wrong).await;
    assert_eq!(report.counts.pass, 0);
    assert_eq!(report.counts.mismatch, 1, "{:?}", report.records);
}

#[test]
fn real_expectation_parsing_preserves_protocol_boundaries() {
    let expected = ["18446744073709551615 1.2345678901234".into()];
    let rows = parse_slt_expected_rows("IR", &expected).unwrap();
    assert_eq!(rows[0][0], SltValue::Unsigned(u64::MAX));
    assert_eq!(expected[0], "18446744073709551615 1.2345678901234");
    assert!(parse_slt_expected_rows("I", &["18446744073709551616".into()]).is_err());
    assert!(parse_slt_expected_rows("R", &["not-a-real".into()]).is_err());
    assert_eq!(
        parse_slt_expected_rows("BBB", &["true false NULL".into()]).unwrap(),
        vec![vec![
            SltValue::Boolean(true),
            SltValue::Boolean(false),
            SltValue::Null,
        ]]
    );
    assert!(parse_slt_expected_rows("B", &["TRUE".into()]).is_err());
    assert!(parse_slt_expected_rows("B", &["null".into()]).is_err());
    assert_eq!(
        parse_slt_expected_rows("T", &["null".into()]).unwrap(),
        vec![vec![SltValue::Text("null".into())]]
    );
    for code in ["D", "P", "?"] {
        assert_eq!(
            parse_slt_expected_rows(code, &["1".into()]).unwrap(),
            vec![vec![SltValue::Text("1".into())]]
        );
    }
    assert!(parse_slt_expected_rows("F", &["1".into()]).is_err());
}

#[tokio::test]
async fn official_boolean_without_order_by_matches_as_a_bag() {
    let official_record = "statement ok\nCREATE TABLE test_boolean(c1 boolean) AS VALUES (false), (null), (true);\n\nquery B\nSELECT NOT c1 FROM test_boolean\n----\ntrue\nNULL\nfalse\n";
    let official_report = run_slt_fixture(official_record).await;
    assert_eq!(
        official_report.counts.pass, 1,
        "{:?}",
        official_report.records
    );
    assert_eq!(
        official_report.counts.reject, 0,
        "{:?}",
        official_report.records
    );
    assert_eq!(
        official_report.counts.mismatch, 0,
        "{:?}",
        official_report.records
    );
    assert_eq!(
        official_report.counts.adapter_blocked, 0,
        "{:?}",
        official_report.records
    );
    assert_eq!(
        official_report.records[0].detail,
        "DataFusion and official expected rows matched"
    );
}

#[tokio::test]
async fn arrow_cast_on_computed_int32_keeps_inferred_nullability() {
    let fixture = "statement ok\nCREATE TABLE names (a TEXT NOT NULL, b TEXT);\n\nstatement ok\nINSERT INTO names VALUES ('A', NULL), ('B', 'C');\n\nquery II rowsort\nSELECT arrow_cast(ascii(a), 'Int32') AS x, arrow_cast(ascii(b), 'Int32') AS y FROM names;\n----\n65 NULL\n66 67\n";
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
}

#[tokio::test]
async fn ordered_map_retains_duplicates_and_explicit_null_placement() {
    let fixture = "statement ok\nCREATE TABLE samples (n INTEGER, label TEXT);\n\nstatement ok\nINSERT INTO samples VALUES (2,'x'),(NULL,'a'),(2,NULL),(1,'z'),(2,'x');\n\nquery IT\nSELECT n AS rank_key, label FROM samples ORDER BY rank_key DESC NULLS LAST, 2 ASC NULLS FIRST;\n----\n2 NULL\n2 x\n2 x\n1 z\nNULL a\n";
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
}

#[tokio::test]
async fn ordered_dag_union_preserves_duplicates_and_resolves_nulls_per_key() {
    let setup = "statement ok\nCREATE TABLE samples (n BIGINT, label TEXT);\n\n\
                 statement ok\nINSERT INTO samples VALUES (2,'x'),(NULL,'a'),(2,NULL),(10,'z');";
    let query = "SELECT n AS rank_key, label FROM \
                 (SELECT n, label FROM samples UNION ALL SELECT n, label FROM samples) AS pairs";
    for (order, expected) in [
        (
            "rank_key DESC, 2 ASC",
            "NULL a\nNULL a\n10 z\n10 z\n2 x\n2 x\n2 NULL\n2 NULL",
        ),
        (
            "rank_key DESC NULLS LAST, 2 ASC NULLS FIRST",
            "10 z\n10 z\n2 NULL\n2 NULL\n2 x\n2 x\nNULL a\nNULL a",
        ),
    ] {
        let sql = format!("{query} ORDER BY {order};");
        let fixture = format!("{setup}\n\nquery IT\n{sql}\n----\n{expected}\n");
        let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
        assert_eq!(case.query_sql, sql);
        let rows = execute_case(&case).await.unwrap();
        assert_eq!(render_slt_rows(&rows).join("\n"), expected, "{sql}");
    }
}

#[tokio::test]
async fn ordered_dag_limit_requires_the_immediate_sort_and_all_rank_keys() {
    use datafusion::logical_expr::LogicalPlan;

    let base = "SELECT k, ts FROM (VALUES (1, 9), (2, 9), (3, 7)) AS t(k, ts)";
    let order = "ORDER BY ts DESC NULLS LAST, 1 ASC NULLS FIRST";
    let sql = format!("{base} {order} LIMIT 1 OFFSET 1");
    let columns = infer_generic_dag_output_columns(base, &[]).unwrap();
    let keys = velorix_core::view_plan::generic_dag::bind_output_order(&sql, &columns).unwrap();
    let ctx = SessionContext::new();
    let frame = ctx.sql(&sql).await.unwrap();
    assert!(matches!(
        frame.logical_plan(),
        LogicalPlan::Limit(limit) if matches!(limit.input.as_ref(), LogicalPlan::Sort(_))
    ));
    let check = |keys: &[OutputSortKey]| validate_dag_output_order(&sql, keys, &columns, &frame);
    assert_eq!(check(&keys).unwrap(), Some(vec![1, 0]));
    assert!(check(&keys[..1]).is_err());
    let mut wrong = keys.clone();
    wrong.swap(0, 1);
    assert!(check(&wrong).is_err());
    let mut wrong = keys.clone();
    wrong[1].descending = true;
    assert!(check(&wrong).is_err());
    let mut wrong = keys.clone();
    wrong[1].nulls_first = false;
    assert!(check(&wrong).is_err());
    for other in [format!("{base} LIMIT 1"), format!("{base} {order}")] {
        let other_frame = ctx.sql(&other).await.unwrap();
        assert!(validate_dag_output_order(&sql, &keys, &columns, &other_frame).is_err());
    }
}

#[tokio::test]
async fn ordered_dag_rejects_incorrect_keys_even_when_all_values_tie() {
    let sql = "SELECT a, b FROM (VALUES (1, 1), (1, 1)) AS t(a, b) ORDER BY 2 DESC NULLS LAST";
    let prepared = prepare_source_free_case(sql, &[], &NativeAttempts::default())
        .await
        .unwrap();
    let keys = prepared.dag_order.expect("native DAG");
    let columns = &prepared.runtime.1.columns;
    let frame = SessionContext::new().sql(sql).await.unwrap();
    let check = |keys: &[OutputSortKey]| validate_dag_output_order(sql, keys, columns, &frame);
    assert_eq!(check(&keys).unwrap(), Some(vec![1]));
    assert!(check(&[]).is_err());
    let mut wrong = keys[0].clone();
    wrong.column = "a".into();
    assert!(check(&[wrong]).is_err());
    let mut wrong = keys[0].clone();
    wrong.descending = false;
    assert!(check(&[wrong]).is_err());
    let mut wrong = keys[0].clone();
    wrong.nulls_first = true;
    assert!(check(&[wrong]).is_err());
}

#[test]
fn ordered_dag_snapshot_mismatch_is_not_a_bag_or_policy_difference() {
    let oracle = vec![vec![SltValue::Null], vec![SltValue::Integer(2)]];
    let reversed = vec![oracle[1].clone(), oracle[0].clone()];
    for mode in [QuerySortMode::NoSort, QuerySortMode::RowSort] {
        let error = checked_ordered_dag_rows(reversed.clone(), &oracle, &[0], mode).unwrap_err();
        assert!(error.to_string().starts_with("SLT_ORDER_MISMATCH:"));
    }
}

#[test]
fn ordered_dag_only_permits_permutations_within_exact_key_ties() {
    use SltValue::{Integer as I, Null};
    let rows = vec![
        vec![I(1), Null, I(2)],
        vec![I(1), Null, I(3)],
        vec![I(1), I(5), I(2)],
    ];
    let check = |actual| checked_ordered_dag_rows(actual, &rows, &[0, 1], QuerySortMode::RowSort);
    let mut changed = rows.clone();
    changed.swap(0, 1);
    assert_eq!(
        check(changed.clone()).unwrap(),
        vec![rows[2].clone(), rows[0].clone(), rows[1].clone()]
    );
    assert_eq!(
        checked_ordered_dag_rows(changed.clone(), &rows, &[0, 1], QuerySortMode::NoSort).unwrap(),
        changed
    );
    changed.swap(1, 2);
    assert!(check(changed).is_err());
    let mut duplicate = rows.clone();
    duplicate[1] = duplicate[0].clone();
    assert!(check(duplicate).is_err());
    assert!(check(rows[1..].to_vec()).is_err());
}

#[tokio::test]
async fn typed_map_wildcard_and_aliased_boolean_expression_preserve_columns() {
    let fixture = "statement ok\nCREATE TABLE flags (flag BOOLEAN, n INTEGER) AS VALUES (TRUE, 1), (NULL, 2);\n\nquery BIB rowsort\nSELECT *, flag IS NULL AS missing FROM flags;\n----\nNULL 2 true\ntrue 1 false\n";
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    assert_eq!(report.counts.mismatch, 0, "{:?}", report.records);
}

#[tokio::test]
async fn synthetic_rowsort_keyless_boolean_bag_reaches_materialized_runtime() {
    let keyless_bag = "statement ok\nCREATE TABLE flags (flag BOOLEAN, label TEXT);\n\nstatement ok\nINSERT INTO flags VALUES (FALSE, 'null'), (TRUE, NULL), (NULL, 'null'), (FALSE, 'null');\n\nquery BT rowsort\nSELECT flag, label FROM flags;\n----\nNULL null\nfalse null\nfalse null\ntrue NULL\n";
    let blocks = parse_slt(keyless_bag).unwrap();
    let case = adapt_blocks(&blocks[..3]).unwrap();
    let catalog = register_slt_relation(&case.tables[0]);
    assert!(catalog.relation_schema.primary_key_column_ids.is_empty());
    let bag_report = run_slt_fixture(keyless_bag).await;
    assert_eq!(bag_report.counts.pass, 1, "{:?}", bag_report.records);
    assert_eq!(bag_report.counts.reject, 0, "{:?}", bag_report.records);
    assert_eq!(bag_report.counts.mismatch, 0, "{:?}", bag_report.records);
    assert_eq!(
        bag_report.counts.adapter_blocked, 0,
        "{:?}",
        bag_report.records
    );
    assert_eq!(
        bag_report.records[0].values,
        Some(vec![
            vec![SltValue::Null, SltValue::Text("null".into())],
            vec![SltValue::Boolean(false), SltValue::Text("null".into())],
            vec![SltValue::Boolean(false), SltValue::Text("null".into())],
            vec![SltValue::Boolean(true), SltValue::Null],
        ])
    );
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
    assert_eq!(case.tables[0].name, "accounts");
    assert_eq!(case.tables[0].rows, slt_rows(&[&[10, 20], &[30, 40]]));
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
    let catalog = register_slt_relation(&case.tables[0]);
    assert_eq!(catalog.relation_schema.weight_column_id, "_weight_2");
    assert_eq!(
        slt_source_batch(&case.tables[0]).schema().field(3).name(),
        "_weight_2"
    );
    assert_eq!(execute_case(&case).await.unwrap(), case.tables[0].rows);
}

#[test]
fn integer_input_preserves_arrow_types_nulls_duplicates_and_overflow() {
    let fixture = "statement ok\nCREATE TABLE items (id INTEGER, amount INTEGER);\n\nstatement ok\nINSERT INTO items VALUES (1, NULL), (1, -2147483648), (2, 2147483647);\n\nquery II rowsort\nSELECT * FROM items;\n----\n1 -2147483648\n1 NULL\n2 2147483647\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(
        case.tables[0].types,
        vec![SltColumnType::Int32, SltColumnType::Int32]
    );
    let catalog = register_slt_relation(&case.tables[0]);
    assert!(catalog.relation_schema.primary_key_column_ids.is_empty());
    assert_eq!(
        catalog.relation_schema.columns[0].physical_arrow_type,
        ArrowPhysicalTypeV1::Int32
    );
    let batch = slt_source_batch(&case.tables[0]);
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Int32);
    assert_eq!(batch.schema().field(1).data_type(), &DataType::Int32);
    assert_eq!(
        slt_oracle_source_batch(&case.tables[0])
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
            &case.tables[0].types,
            &case.tables[0].nullable,
        )
        .unwrap_err();
        assert!(error.reason.contains("Int32 range"));
    }
}

#[tokio::test]
async fn integer_group_key_retracts_and_restores_with_bigint_sum() {
    let fixture = "statement ok\nCREATE TABLE items (id INTEGER NOT NULL, amount BIGINT NOT NULL);\n\nstatement ok\nINSERT INTO items VALUES (1, 10), (2, 20);\n\nquery II rowsort\nSELECT id, SUM(amount) AS total FROM items GROUP BY id;\n----\n1 10\n2 20\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    let catalog = register_slt_relation(&case.tables[0]);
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
            vec![slt_relation_delta(&catalog, &case.tables[0], &[1, 1], 0, 2)],
        )
        .unwrap();
    let mut runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    let deleted = SltTable {
        rows: vec![case.tables[0].rows[0].clone()],
        ..case.tables[0].clone()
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
        case.tables[0].types,
        vec![
            SltColumnType::Integer,
            SltColumnType::Text,
            SltColumnType::Integer
        ]
    );
    assert_eq!(case.tables[0].nullable, vec![false, false, true]);
    assert!(register_slt_relation(&case.tables[0])
        .relation_schema
        .primary_key_column_ids
        .is_empty());
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    assert_eq!(report.records[0].values, Some(case.tables[0].rows.clone()));
}

#[test]
fn ctas_constant_expressions_use_common_types_and_preserve_bags() {
    let fixture = "statement ok\nCREATE TABLE t AS VALUES \
(CAST(1 AS INTEGER), CAST('true' AS BOOLEAN), CAST('7' AS BIGINT), -(2 + 3), 'x'), \
(CAST(1 AS INTEGER), CAST('true' AS BOOLEAN), CAST('7' AS BIGINT), -(2 + 3), 'x'), \
(CAST(2 AS BIGINT), CAST(NULL AS BOOLEAN), NULL, 4 * 2, '');\n\n\
query IBIIT rowsort\nSELECT * FROM t;\n----\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    let table = &case.tables[0];
    assert_eq!(
        table.types,
        vec![
            SltColumnType::Integer,
            SltColumnType::Boolean,
            SltColumnType::Integer,
            SltColumnType::Integer,
            SltColumnType::Text
        ]
    );
    assert_eq!(table.rows[0], table.rows[1]);
    assert_eq!(
        table.rows[0],
        vec![
            SltValue::Integer(1),
            SltValue::Boolean(true),
            SltValue::Integer(7),
            SltValue::Integer(-5),
            SltValue::Text("x".into())
        ]
    );
    assert_eq!(
        table.rows[2],
        vec![
            SltValue::Integer(2),
            SltValue::Null,
            SltValue::Null,
            SltValue::Integer(8),
            SltValue::Text(String::new())
        ]
    );
    assert!(table.nullable[1]);
    assert!(table.nullable[2]);
}

#[test]
fn ctas_constant_expressions_respect_declared_types_and_nullability() {
    let fixture = "statement ok\nCREATE TABLE t (n INTEGER NOT NULL, label TEXT) \
AS VALUES (CAST('1' AS INTEGER) + CAST(2 AS INTEGER), CAST(NULL AS TEXT));\n\n\
query IT\nSELECT * FROM t;\n----\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(
        case.tables[0].types,
        vec![SltColumnType::Int32, SltColumnType::TextView]
    );
    assert_eq!(case.tables[0].nullable, vec![false, true]);
    assert_eq!(
        case.tables[0].rows,
        vec![vec![SltValue::Integer(3), SltValue::Null]]
    );
    let invalid = fixture.replace(
        "CAST('1' AS INTEGER) + CAST(2 AS INTEGER)",
        "CAST(NULL AS INTEGER)",
    );
    assert!(adapt_blocks(&parse_slt(&invalid).unwrap()).is_err());
}

#[test]
fn ctas_constant_numeric_widths_and_mixed_arithmetic() {
    let sql = "CREATE TABLE t AS VALUES \
        (CAST(12 AS SMALLINT), CAST(3 AS INTEGER), CAST(1.5 AS DOUBLE)), \
        (CAST(NULL AS SMALLINT), CAST(2 AS INTEGER), CAST(2 AS INTEGER) + CAST(0.5 AS DOUBLE))";
    let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
        panic!("CTAS")
    };
    let (types, nullable, rows) =
        prepare_ctas_values(&create.query.unwrap().body, sql, None).unwrap();
    assert_eq!(
        types,
        vec![
            SltColumnType::Int16,
            SltColumnType::Int32,
            SltColumnType::Float64
        ]
    );
    assert!(nullable[0]);
    assert_eq!(
        rows[0],
        vec![
            SltValue::Integer(12),
            SltValue::Integer(3),
            SltValue::Float64(1.5_f64.to_bits())
        ]
    );
    assert_eq!(
        rows[1],
        vec![
            SltValue::Null,
            SltValue::Integer(2),
            SltValue::Float64(2.5_f64.to_bits())
        ]
    );
}

#[test]
fn ctas_arrow_cast_accepts_only_constant_scalar_conversions() {
    let sql = "CREATE TABLE t AS VALUES (arrow_cast(-128, 'Int8'), arrow_cast(2 + 3, 'UInt64'))";
    let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
        panic!("CTAS")
    };
    let (types, _, rows) = prepare_ctas_values(&create.query.unwrap().body, sql, None).unwrap();
    assert_eq!(types, vec![SltColumnType::Int8, SltColumnType::UInt64]);
    assert_eq!(
        rows,
        vec![vec![SltValue::Integer(-128), SltValue::Unsigned(5)]]
    );
}

#[test]
fn ctas_arrow_cast_preserves_boundaries_and_nan_without_converting_to_null() {
    let sql = "CREATE TABLE t AS VALUES (arrow_cast(-9223372036854775808, 'Int64'), arrow_cast('18446744073709551615', 'UInt64'), arrow_cast('NAN', 'Float64'), arrow_cast(NULL, 'Float32'))";
    let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
        panic!("CTAS")
    };
    let (_, _, rows) = prepare_ctas_values(&create.query.unwrap().body, sql, None).unwrap();
    assert_eq!(rows[0][0], SltValue::Integer(i64::MIN));
    assert_eq!(rows[0][1], SltValue::Unsigned(u64::MAX));
    assert!(matches!(rows[0][2], SltValue::Float64(bits) if f64::from_bits(bits).is_nan()));
    assert_eq!(rows[0][3], SltValue::Null);
}

#[test]
fn ctas_constant_expressions_reject_invalid_and_unsafe_neighbors() {
    for expr in [
        "CAST('not-an-int' AS INTEGER)",
        "1 / 0",
        "random()",
        "(SELECT 1)",
        "unknown_name",
        "TRY_CAST('1' AS INTEGER)",
        "CAST(NULL AS INTEGER[])",
        "arrow_cast(random(), 'Int64')",
        "arrow_cast(1, lower('Int64'))",
        "arrow_cast(1, 'List(Int64)')",
        "arrow_cast(1, 'Dictionary(Int8, Int32)')",
        "arrow_cast(1, 'Dictionary(Float32, Utf8)')",
        "arrow_cast(1, 'Int64') OVER ()",
    ] {
        let sql = format!("CREATE TABLE t AS VALUES (1), ({expr})");
        let Statement::CreateTable(create) = parse_one(&sql).unwrap() else {
            panic!("CTAS")
        };
        assert!(
            prepare_ctas_values(&create.query.unwrap().body, &sql, None).is_err(),
            "{expr}"
        );
    }
    let sql = "CREATE TABLE t AS VALUES (CAST(1 AS INTEGER) + 2)";
    let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
        panic!("CTAS")
    };
    assert_eq!(
        prepare_ctas_values(&create.query.unwrap().body, sql, None)
            .unwrap()
            .2,
        vec![vec![SltValue::Integer(3)]]
    );
}

#[tokio::test]
async fn explicit_ctas_values_matches_declared_cross_type_schema_and_nullability() {
    let fixture = "statement ok\nCREATE TABLE items (flag BOOLEAN, amount INTEGER, label TEXT NOT NULL) AS VALUES (TRUE, 7, 'same'), (TRUE, NULL, 'same'), (FALSE, 9, 'other'), (TRUE, 7, 'same');\n\nquery BIT rowsort\nSELECT flag, amount, label FROM items;\n----\nfalse 9 other\ntrue 7 same\ntrue 7 same\ntrue NULL same\n";
    let adapted = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(
        adapted.tables[0].types,
        vec![
            SltColumnType::Boolean,
            SltColumnType::Int32,
            SltColumnType::TextView
        ]
    );
    assert_eq!(adapted.tables[0].columns, vec!["flag", "amount", "label"]);
    assert_eq!(adapted.tables[0].nullable, vec![true, true, false]);
    assert!(register_slt_relation(&adapted.tables[0])
        .relation_schema
        .primary_key_column_ids
        .is_empty());
    let report = run_slt_fixture(fixture).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    assert_eq!(report.counts.reject, 0, "{:?}", report.records);
    assert_eq!(report.counts.mismatch, 0, "{:?}", report.records);
}

#[test]
fn explicit_ctas_all_null_values_uses_declared_type() {
    let fixture = "statement ok\nCREATE TABLE flags (flag BOOLEAN) AS VALUES (NULL), (NULL);\n\nquery B rowsort\nSELECT flag FROM flags;\n----\nNULL\nNULL\n";
    let adapted = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(adapted.tables[0].types, vec![SltColumnType::Boolean]);
    assert_eq!(adapted.tables[0].nullable, vec![true]);
    assert_eq!(
        adapted.tables[0].rows,
        vec![vec![SltValue::Null], vec![SltValue::Null]]
    );
}

#[tokio::test]
async fn declared_values_limit_zero_keeps_schema_and_original_oracle_setup() {
    let setup =
        "CREATE TABLE samples (n INT NOT NULL, label TEXT) AS VALUES (-1, 'a'), (2, NULL) LIMIT 0;";
    let fixture =
        format!("statement ok\n{setup}\n\nquery IT rowsort\nSELECT n, label FROM samples;\n----\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    assert_eq!(case.setup_sql, [setup]);
    let table = &case.tables[0];
    assert_eq!(table.columns, ["n", "label"]);
    assert_eq!(table.types, [SltColumnType::Int32, SltColumnType::TextView]);
    assert_eq!(table.nullable, [false, true]);
    assert!(table.rows.is_empty());
    assert!(execute_case(&case).await.unwrap().is_empty());

    let fixture = "statement ok\nCREATE TABLE items (v INT) AS VALUES (1) LIMIT 0;\n\nstatement ok\nINSERT INTO items VALUES (7), (7);\n\nquery I rowsort\nSELECT v FROM items;\n----\n7\n7\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(case.tables[0].rows.len(), 2);
    execute_case(&case).await.unwrap();
}

#[test]
fn declared_values_limit_zero_validates_before_discarding_rows() {
    for (setup, reason) in [
        ("(v INT) AS VALUES (1), (2, 3)", "equal positive width"),
        ("(v INT, x INT) AS VALUES (1)", "column width"),
        ("(v INT NOT NULL) AS VALUES (1), (NULL)", "NOT NULL"),
        ("(v INT) AS VALUES (1), (2147483648)", "Int32 range"),
        ("(v INT) AS VALUES (1), ('bad')", "declared column type"),
        ("(v BOOLEAN) AS VALUES (TRUE), (1)", "incompatible"),
        (
            "(v DATE) AS VALUES ('not-a-date')",
            "invalid temporal literal",
        ),
    ] {
        let sql = format!("CREATE TABLE t {setup} LIMIT 0;");
        let fixture = format!("statement ok\n{sql}\n\nquery I\nSELECT v FROM t;\n----\n");
        let error = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap_err();
        assert_eq!(error.sql, sql);
        assert!(error.reason.contains(reason), "{error:?}");
    }
}

#[test]
fn declared_values_limit_zero_does_not_expand_other_shapes_or_insert() {
    for setup in [
        "AS VALUES (1) LIMIT 0",
        "(v INT) AS VALUES (1) LIMIT 1",
        "(v INT) AS VALUES (1) LIMIT 0 OFFSET 0",
        "(v INT) AS VALUES (1) ORDER BY 1 LIMIT 0",
        "(v INT) AS VALUES (1) LIMIT 0 + 0",
        "(v INT) AS VALUES (1) LIMIT 0.0",
        "(v INT) AS VALUES (1) LIMIT -0",
        "(v INT) AS VALUES (1), (?) LIMIT 0",
        "(v INT) AS VALUES (1), (2 + 3) LIMIT 0",
        "(v INT) AS VALUES (1), (random()) LIMIT 0",
        "(v INT) AS VALUES ((SELECT 1)) LIMIT 0",
        "(v INT UNIQUE) AS VALUES (1) LIMIT 0",
        "(v INT DEFAULT 1) AS VALUES (1) LIMIT 0",
        "(v INT, V INT) AS VALUES (1, 2) LIMIT 0",
        "(v JSON) AS VALUES (NULL) LIMIT 0",
    ] {
        let sql = format!("CREATE TABLE t {setup};");
        let Statement::CreateTable(create) = parse_one(&sql).unwrap() else {
            panic!("expected CREATE TABLE: {sql}");
        };
        assert!(!ordinary_create_shape_supported(&create), "{sql}");
    }
    let insert = "INSERT INTO t VALUES (2) LIMIT 0;";
    let statement = parse_one(insert).unwrap();
    assert!(!bare_values_query(
        modeled_insert_source(&statement).unwrap()
    ));
    let fixture = format!(
        "statement ok\nCREATE TABLE t (v INT);\n\nstatement ok\n{insert}\n\nquery I\nSELECT v FROM t;\n----\n"
    );
    let error = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap_err();
    assert_eq!(error.sql, insert);
    assert!(error.reason.contains("only plain INSERT"), "{error:?}");
}

#[test]
fn explicit_ctas_values_rejects_declared_schema_mismatches() {
    for sql in [
        "CREATE TABLE t (flag BOOLEAN, amount TEXT) AS VALUES (TRUE, 1)",
        "CREATE TABLE t (flag BOOLEAN) AS VALUES (1)",
        "CREATE TABLE t (flag BOOLEAN NOT NULL) AS VALUES (NULL)",
        "CREATE TABLE t (flag BOOLEAN, amount INTEGER) AS VALUES (TRUE)",
        "CREATE TABLE t (flag BOOLEAN PRIMARY KEY) AS VALUES (TRUE)",
    ] {
        let fixture = format!("statement ok\n{sql};\n");
        let blocks = parse_slt(&fixture).unwrap();
        assert!(adapt_blocks(&blocks).is_err(), "accepted {sql:?}");
    }
}

#[tokio::test]
async fn ctas_values_supports_one_nullable_text_column() {
    let fixture = "statement ok\nCREATE TABLE labels AS VALUES ('alpha'), (NULL), ('beta');\n\nquery T rowsort\nSELECT column1 FROM labels;\n----\nNULL\nalpha\nbeta\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(case.tables[0].types, vec![SltColumnType::Text]);
    assert_eq!(case.tables[0].nullable, vec![true]);
    assert!(register_slt_relation(&case.tables[0])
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
        assert!(prepare_ctas_values(&create.query.unwrap().body, sql, None).is_err());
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
    assert_eq!(
        blocked.sql,
        "INSERT INTO users (label, id) VALUES (1, 'alpha');"
    );
    assert!(blocked
        .reason
        .contains("numeric literal out of range or incompatible with declared type"));
}

#[tokio::test]
async fn text_and_nullable_ctas_match_datafusion() {
    let fixture = "statement ok\nCREATE TABLE users AS VALUES (1, 'alpha'), (2, NULL);\n\nquery IT rowsort\nSELECT * FROM users;\n----\n1 alpha\n2 NULL\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(
        case.tables[0].types,
        vec![SltColumnType::Integer, SltColumnType::Text]
    );
    assert_eq!(case.tables[0].nullable, vec![false, true]);
    assert_eq!(execute_case(&case).await.unwrap(), case.tables[0].rows);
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

#[test]
fn typed_catalog_never_infers_a_primary_key_from_rows() {
    let mut table = SltTable {
        name: "users".into(),
        columns: vec!["id".into(), "label".into()],
        types: vec![SltColumnType::Integer, SltColumnType::Text],
        nullable: vec![true, false],
        rows: Vec::new(),
        external: false,
    };
    for rows in [
        vec![],
        vec![vec![SltValue::Integer(1), SltValue::Text("a".into())]],
        vec![
            vec![SltValue::Integer(1), SltValue::Text("a".into())],
            vec![SltValue::Integer(1), SltValue::Text("b".into())],
        ],
        vec![vec![SltValue::Null, SltValue::Text("a".into())]],
    ] {
        table.rows = rows;
        for external in [false, true] {
            table.external = external;
            assert!(register_slt_relation(&table)
                .relation_schema
                .primary_key_column_ids
                .is_empty());
        }
    }
    table.external = false;
    table.nullable[0] = false;
    table.rows = vec![
        vec![SltValue::Integer(1), SltValue::Text("a".into())],
        vec![SltValue::Integer(2), SltValue::Text("b".into())],
    ];
    assert!(register_slt_relation(&table)
        .relation_schema
        .primary_key_column_ids
        .is_empty());
    table.types[0] = SltColumnType::Float64;
    table.rows = vec![
        vec![
            SltValue::Float64(0.0f64.to_bits()),
            SltValue::Text("a".into()),
        ],
        vec![
            SltValue::Float64((-0.0f64).to_bits()),
            SltValue::Text("b".into()),
        ],
    ];
    assert!(register_slt_relation(&table)
        .relation_schema
        .primary_key_column_ids
        .is_empty());
}

#[tokio::test]
async fn typed_keyless_projection_retains_later_duplicate_rows() {
    let sql = "SELECT id, label FROM users";
    let mut source = SltTable {
        name: "users".into(),
        columns: vec!["id".into(), "label".into()],
        types: vec![SltColumnType::Integer, SltColumnType::Text],
        nullable: vec![false, false],
        rows: vec![vec![SltValue::Integer(1), SltValue::Text("alpha".into())]],
        external: false,
    };
    let catalog = register_slt_relation(&source);
    assert!(catalog.relation_schema.primary_key_column_ids.is_empty());
    let input = catalog_input_relation_schema(&catalog).unwrap();
    let oracle = SessionContext::new();
    oracle
        .register_batch("users", slt_oracle_source_batch(&source))
        .unwrap();
    let query = oracle.sql(sql).await.unwrap();
    let output = output_relation_schema(&input, query.schema(), sql).unwrap();
    assert!(output.primary_key.is_empty());
    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output).unwrap();
    let identity = standing_identity(sql, &output.relation_id);
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&catalog),
        plan,
        std::slice::from_ref(&input),
        std::slice::from_ref(&output),
    )
    .unwrap();
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("typed-bag-first").unwrap(),
            vec![slt_relation_delta(&catalog, &source, &[1], 0, 1)],
        )
        .unwrap();
    let added = SltTable {
        rows: vec![
            source.rows[0].clone(),
            vec![SltValue::Integer(1), SltValue::Text("beta".into())],
        ],
        ..source.clone()
    };
    runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("typed-bag-more").unwrap(),
            vec![slt_relation_delta(&catalog, &added, &[1, 1], 1, 3)],
        )
        .unwrap();
    source.rows.extend(added.rows);
    let actual = snapshot_slt_rows(
        runtime.as_ref(),
        &identity,
        &identity.view_ids[0],
        &output,
        "IT",
        2,
    )
    .unwrap();
    assert_eq!(
        apply_slt_sort_mode(actual, QuerySortMode::RowSort),
        apply_slt_sort_mode(
            datafusion_slt_query_rows(&source, sql).await,
            QuerySortMode::RowSort
        )
    );
    assert_eq!(source.rows.len(), 3);
}

#[tokio::test]
async fn nullable_text_insert_update_retraction_and_checkpoint_match_datafusion() {
    let sql = "SELECT id, label FROM users";
    let mut source = SltTable {
        name: "users".into(),
        columns: vec!["id".into(), "label".into()],
        types: vec![SltColumnType::Integer, SltColumnType::Text],
        nullable: vec![false, true],
        external: false,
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
        external: source.external,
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
        external: source.external,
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

    let text_type = "statement ok\nCREATE TABLE users (column1 BIGINT NOT NULL, column2 INTERVAL NOT NULL);\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n";
    let type_report = run_slt_fixture(text_type).await;
    assert!(type_report.counts.adapter_blocked >= 1);
    assert!(type_report.records.iter().any(|record| {
        record.sql == "SELECT * FROM users;"
            && record.detail.contains("CREATE TABLE users")
            && record.detail.to_ascii_lowercase().contains("unsupported")
    }));

    let narrow_integer = "statement ok\nCREATE TABLE users (column1 INTEGER NOT NULL, column2 INTEGER NOT NULL);\n\nstatement ok\nINSERT INTO users VALUES (1, 2);\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n";
    let narrow_report = run_slt_fixture(narrow_integer).await;
    assert_eq!(narrow_report.counts.pass, 1, "{:?}", narrow_report.records);
    assert_eq!(
        narrow_report.counts.reject, 0,
        "{:?}",
        narrow_report.records
    );
    assert_eq!(narrow_report.records[0].sql, "SELECT * FROM users;");
    assert_eq!(narrow_report.records[0].rows, Some(vec![vec![1, 2]]));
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
async fn empty_date_ddl_preserves_native_type_and_rejects_untyped_days() {
    let ddl = "statement ok\nCREATE TABLE dates (d DATE NOT NULL, optional_date DATE);\n\n";
    let query = "query DD\nSELECT * FROM dates;\n----\n";
    let fixture = format!("{ddl}{query}");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    let batch = slt_oracle_source_batch(&case.tables[0]);
    assert_eq!(batch.num_rows(), 0);
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Date32);
    assert!(!batch.schema().field(0).is_nullable());
    assert!(batch.schema().field(1).is_nullable());
    let report = run_slt_fixture(&fixture).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    for row in ["1, NULL", "NULL, NULL", "'invalid', NULL"] {
        let invalid = format!("{ddl}statement ok\nINSERT INTO dates VALUES ({row});\n\n{query}");
        assert!(
            adapt_blocks_with_native_ctas(&parse_slt(&invalid).unwrap())
                .await
                .is_err(),
            "{row}"
        );
    }
}

#[tokio::test]
async fn setup_failure_record_preserves_the_query_sql() {
    let fixture = "statement ok\nCREATE TABLE users (column1 BIGINT NOT NULL, column2 INTERVAL NOT NULL);\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n";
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

#[test]
fn unordered_query_rows_compare_as_a_bag_but_order_by_remains_strict() {
    let expected = vec![
        vec![SltValue::Integer(1), SltValue::Null],
        vec![SltValue::Integer(2), SltValue::Text("x".into())],
        vec![SltValue::Integer(1), SltValue::Null],
    ];
    let raw = vec!["1 NULL".into(), "2 x".into(), "1 NULL".into()];
    let reordered = vec![
        expected[1].clone(),
        expected[2].clone(),
        expected[0].clone(),
    ];
    assert!(slt_expected_rows_match(
        &reordered, &expected, &raw, "IT", true
    ));
    assert!(!slt_expected_rows_match(
        &[
            expected[1].clone(),
            expected[0].clone(),
            vec![SltValue::Integer(2), SltValue::Null],
        ],
        &expected,
        &raw,
        "IT",
        true
    ));
    assert!(!slt_expected_rows_match(
        &reordered, &expected, &raw, "IT", false
    ));

    assert!(!query_has_order_by("SELECT value FROM t"));
    assert!(query_has_order_by("SELECT value FROM t ORDER BY value"));
}

#[tokio::test]
async fn no_order_by_fixture_uses_multiset_comparison_without_rewriting_expectations() {
    let unordered = "statement ok\nCREATE TABLE numbers AS VALUES (2), (1);\n\nquery I nosort\nSELECT * FROM numbers;\n----\n2\n1\n";
    let report = run_slt_fixture(unordered).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    assert!(slt_expected_rows_match(
        report.records[0].values.as_ref().unwrap(),
        &slt_rows(&[&[2], &[1]]),
        &["2".into(), "1".into()],
        "I",
        true,
    ));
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
                'B' => match cell {
                    "true" => Ok(SltValue::Boolean(true)),
                    "false" => Ok(SltValue::Boolean(false)),
                    _ => Err(blocked(
                        line,
                        "expected Boolean output must be true, false, or NULL",
                    )),
                },
                'I' => cell.parse::<i64>().map(SltValue::Integer).or_else(|_| {
                    cell.parse::<u64>()
                        .map(SltValue::Unsigned)
                        .map_err(|_| blocked(line, "expected integer output is malformed"))
                }),
                'T' => Ok(SltValue::Text(cell.to_string())),
                '?' | 'D' | 'P' => Ok(SltValue::Text(cell.to_string())),
                'R' => cell
                    .parse::<f64>()
                    .map(|value| SltValue::Float64(value.to_bits()))
                    .map_err(|_| blocked(line, "expected real output is malformed")),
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

fn is_external_setup(sql: &str) -> bool {
    use datafusion::sql::parser::{DFParser, Statement as DFStatement};
    DFParser::parse_sql(sql).is_ok_and(|statements| {
        statements.len() == 1
            && matches!(
                statements.front(),
                Some(DFStatement::CreateExternalTable(_))
            )
    })
}

#[tokio::test]
async fn location_lists_and_complete_directories_preserve_bag_counts() {
    let root = tempfile::tempdir().unwrap();
    let mut bindings = datafusion_fixture_policy::FileBindings {
        root: root.path().into(),
        workspace: PathBuf::new(),
        manifest: "# directory\tparts\t3\n".into(),
    };
    std::fs::create_dir(root.path().join("parts")).unwrap();
    for n in 0..3 {
        let file = format!("parts/{n}.csv");
        let bytes = b"1\n1\n";
        std::fs::write(root.path().join(&file), bytes).unwrap();
        bindings.manifest.push_str(&format!(
            "{file}\t4\t{}\n",
            datafusion_fixture_policy::sha256_hex(bytes)
        ));
    }
    let sql = |location: &str| {
        format!("CREATE EXTERNAL TABLE items (n INT) STORED AS CSV LOCATION {location} OPTIONS ('format.has_header' 'false');")
    };
    for (location, count) in [("'parts'", 6), ("('parts/0.csv', 'parts/2.csv')", 4)] {
        let source = format!(
            "statement ok\n{}\n\nquery I\nSELECT count(*) FROM items;\n----\n{count}\n",
            sql(location)
        );
        let case =
            adapt_blocks_with_bindings(&parse_slt(&source).unwrap(), Some(&bindings)).unwrap();
        assert_eq!(
            execute_case(&case).await.unwrap(),
            vec![vec![SltValue::Integer(count)]]
        );
    }
    for location in [
        "('parts', 'parts/0.csv')",
        "('parts/0.csv', 'parts/./0.csv')",
        "'../parts'",
    ] {
        assert!(load_external_table(&sql(location), &bindings).is_err());
    }
    bindings.manifest = bindings.manifest.replace("parts\t3", "parts\t4");
    assert!(load_external_table(&sql("'parts'"), &bindings).is_err());
}

#[tokio::test]
async fn partitioned_csv_binds_manifest_members_and_rejects_invalid_keys() {
    let root = tempfile::tempdir().unwrap();
    let mut bindings = datafusion_fixture_policy::FileBindings {
        root: root.path().into(),
        workspace: PathBuf::new(),
        manifest: String::new(),
    };
    let payload = b"7\n7\n";
    bindings.manifest.push_str("# directory\tfiles\t2\n");
    for part in ["zone=b/shard=2", "zone=a/shard=1"] {
        let member = format!("files/{part}/rows.csv");
        std::fs::create_dir_all(root.path().join("files").join(part)).unwrap();
        std::fs::write(root.path().join(&member), payload).unwrap();
        bindings.manifest.push_str(&format!(
            "{member}\t{}\t{}\n",
            payload.len(),
            datafusion_fixture_policy::sha256_hex(payload)
        ));
    }
    std::fs::write(
        root.path().join("files/zone=a/shard=1/unlisted.csv"),
        b"99\n",
    )
    .unwrap();
    let create="CREATE EXTERNAL TABLE items (shard INT, n BIGINT, zone STRING) STORED AS CSV LOCATION 'files/' PARTITIONED BY (zone, shard) OPTIONS ('format.has_header' 'false');";
    let source=format!("statement ok\n{create}\n\nquery ITI rowsort\nSELECT n, zone, shard FROM items;\n----\n7 a 1\n7 a 1\n7 b 2\n7 b 2\n");
    let case = adapt_blocks_with_bindings(&parse_slt(&source).unwrap(), Some(&bindings)).unwrap();
    assert_eq!(case.tables[0].columns, ["n", "zone", "shard"]);
    assert_eq!(case.tables[0].rows.len(), 4);
    assert_eq!(execute_case(&case).await.unwrap(), case.tables[0].rows);
    for invalid in [
        "shard=2147483648",
        "wrong=1",
        "shard=__HIVE_DEFAULT_PARTITION__",
        "x/shard=1",
    ] {
        let mut bad = bindings.clone();
        bad.manifest = bad.manifest.replace("shard=1", invalid);
        assert!(load_external_table(create, &bad).is_err(), "{invalid}");
    }
    std::fs::write(root.path().join("files/zone=b/shard=2/rows.csv"), b"8\n7\n").unwrap();
    assert!(load_external_table(create, &bindings).is_err());
}

#[tokio::test]
async fn external_fixture_csv_and_parquet_reach_native_runtime() {
    let root = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![Some(10), None])),
        ],
    )
    .unwrap();
    let mut parquet = Vec::new();
    {
        let mut writer =
            datafusion::parquet::arrow::ArrowWriter::try_new(&mut parquet, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    let mut file_bytes = Vec::new();
    let mut stream_bytes = Vec::new();
    {
        let mut writer =
            arrow::ipc::writer::FileWriter::try_new(&mut file_bytes, &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        let mut stream =
            arrow::ipc::writer::StreamWriter::try_new(&mut stream_bytes, &batch.schema()).unwrap();
        stream.write(&batch).unwrap();
        stream.finish().unwrap();
    }
    for (file, format, options, bytes) in [
        ("file.arrow", "ARROW", "", file_bytes),
        ("stream.arrow", "ARROW", "", stream_bytes),
        (
            "synthetic.csv",
            "CSV",
            "OPTIONS ('format.has_header' 'true')",
            b"id,amount\n1,10\n2,\n".to_vec(),
        ),
        ("synthetic.parquet", "PARQUET", "", parquet),
    ] {
        std::fs::write(root.path().join(file), &bytes).unwrap();
        let bindings = datafusion_fixture_policy::FileBindings {
            root: root.path().into(),
            workspace: PathBuf::new(),
            manifest: format!(
                "{file}\t{}\t{}\n",
                bytes.len(),
                datafusion_fixture_policy::sha256_hex(&bytes)
            ),
        };
        let source = format!(
            "statement ok\nCREATE EXTERNAL TABLE items (id BIGINT NOT NULL, amount BIGINT) STORED AS {format} LOCATION '{file}' {options};\n\nquery II rowsort\nSELECT id, amount FROM items;\n----\n1 10\n2 NULL\n"
        );
        let case =
            adapt_blocks_with_bindings(&parse_slt(&source).unwrap(), Some(&bindings)).unwrap();
        assert_eq!(case.tables[0].columns, ["id", "amount"]);
        assert_eq!(case.tables[0].nullable, [false, true]);
        assert_eq!(case.query_sql, "SELECT id, amount FROM items;");
        assert_eq!(case.tables[0].rows[1][1], SltValue::Null);
        assert!(register_slt_relation(&case.tables[0])
            .relation_schema
            .primary_key_column_ids
            .is_empty());
        assert_eq!(execute_case(&case).await.unwrap(), case.tables[0].rows);
        let inferred = source.replace("(id BIGINT NOT NULL, amount BIGINT) ", "");
        let inferred = adapt_blocks_with_bindings(&parse_slt(&inferred).unwrap(), Some(&bindings));
        if matches!(format, "PARQUET" | "ARROW") {
            let inferred = inferred.unwrap();
            assert_eq!(inferred.tables[0].nullable, [false, true]);
            assert_eq!(inferred.tables[0].types, case.tables[0].types);
            assert_eq!(execute_case(&inferred).await.unwrap(), case.tables[0].rows);
        } else {
            assert!(inferred.is_err());
        }
    }
}

#[tokio::test]
#[ignore = "requires pinned fixtures; exercised by the SQL corpus CI job"]
async fn pinned_csv_preserves_types_and_matches_native_projection() {
    let bindings =
        datafusion_fixture_policy::FileBindings::from_environment().unwrap_or_else(|| {
            datafusion_fixture_policy::FileBindings {
                root: PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                    .join("../../target/datafusion-slt-55.1.0/fixtures"),
                workspace: "datafusion/sqllogictest".into(),
                manifest: datafusion_fixture_policy::MANIFEST.into(),
            }
        });
    let create = "CREATE EXTERNAL TABLE aggregate_test_100 (c1 VARCHAR NOT NULL, c2 TINYINT NOT NULL, c3 SMALLINT NOT NULL, c4 SMALLINT, c5 INT, c6 BIGINT NOT NULL, c7 SMALLINT NOT NULL, c8 INT NOT NULL, c9 BIGINT UNSIGNED NOT NULL, c10 VARCHAR NOT NULL, c11 FLOAT NOT NULL, c12 DOUBLE NOT NULL, c13 VARCHAR NOT NULL) STORED AS CSV LOCATION '../../testing/data/csv/aggregate_test_100.csv' OPTIONS ('format.has_header' 'true');";
    let table = load_external_table(create, &bindings)
        .expect("pinned aggregate CSV must be available and valid");
    assert_eq!(table.rows.len(), 100);
    assert_eq!(
        table.types,
        vec![
            SltColumnType::Text,
            SltColumnType::Int8,
            SltColumnType::Int16,
            SltColumnType::Int16,
            SltColumnType::Int32,
            SltColumnType::Integer,
            SltColumnType::Int16,
            SltColumnType::Int32,
            SltColumnType::UInt64,
            SltColumnType::Text,
            SltColumnType::Float32,
            SltColumnType::Float64,
            SltColumnType::Text
        ]
    );
    assert_eq!(
        table.nullable,
        vec![
            false, false, false, true, true, false, false, false, false, false, false, false, false
        ]
    );
    assert_eq!(table.rows[0][8], SltValue::Unsigned(1491205016));
    assert_eq!(
        table.rows[1][9],
        SltValue::Text("11720144131976083864".into())
    );
    let batch = slt_oracle_source_batch(&table);
    assert_eq!(
        read_slt_rows(std::slice::from_ref(&batch)).unwrap(),
        table.rows
    );
    let catalog = register_slt_relation(&table);
    assert!(catalog.relation_schema.primary_key_column_ids.is_empty());
    assert_eq!(
        catalog
            .relation_schema
            .columns
            .iter()
            .take(13)
            .map(|column| column.physical_arrow_type.clone())
            .collect::<Vec<_>>(),
        vec![
            ArrowPhysicalTypeV1::Utf8,
            ArrowPhysicalTypeV1::Int8,
            ArrowPhysicalTypeV1::Int16,
            ArrowPhysicalTypeV1::Int16,
            ArrowPhysicalTypeV1::Int32,
            ArrowPhysicalTypeV1::Int64,
            ArrowPhysicalTypeV1::Int16,
            ArrowPhysicalTypeV1::Int32,
            ArrowPhysicalTypeV1::UInt64,
            ArrowPhysicalTypeV1::Utf8,
            ArrowPhysicalTypeV1::Float32,
            ArrowPhysicalTypeV1::Float64,
            ArrowPhysicalTypeV1::Utf8
        ]
    );
    for (field, column) in batch
        .schema()
        .fields()
        .iter()
        .zip(&catalog.relation_schema.columns)
    {
        assert_eq!(
            field.data_type(),
            &table.types[column.ordinal as usize].arrow_type()
        );
        assert_eq!(column.nullable, table.nullable[column.ordinal as usize]);
    }
    let mut expected = table
        .rows
        .iter()
        .map(|row| vec![row[1].clone()])
        .collect::<SltRows>();
    expected = apply_slt_sort_mode(expected, QuerySortMode::RowSort);
    let case = AdaptedCase {
        tables: vec![table],
        setup_sql: vec![create.into()],
        query_sql: "SELECT c2 FROM aggregate_test_100".into(),
        expected_raw: render_slt_rows(&expected),
        expected,
        expected_types: "I".into(),
        sort_mode: QuerySortMode::RowSort,
    };
    execute_case(&case)
        .await
        .expect("typed pinned CSV projection must match native runtime and oracle");
}

#[tokio::test]
#[ignore = "requires pinned fixtures; exercised by the SQL corpus CI job"]
async fn pinned_core_csv_preserves_types_and_matches_native_projection() {
    let bindings =
        datafusion_fixture_policy::FileBindings::from_environment().unwrap_or_else(|| {
            datafusion_fixture_policy::FileBindings {
                root: PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                    .join("../../target/datafusion-slt-55.1.0/fixtures"),
                workspace: "datafusion/sqllogictest".into(),
                manifest: datafusion_fixture_policy::MANIFEST.into(),
            }
        });
    let create = "CREATE EXTERNAL TABLE aggregate_simple (c1 FLOAT NOT NULL, c2 DOUBLE NOT NULL, c3 BOOLEAN NOT NULL) STORED AS CSV LOCATION '../core/tests/data/aggregate_simple.csv' OPTIONS ('format.has_header' 'true');";
    let table = load_external_table(create, &bindings)
        .expect("pinned aggregate-simple CSV must be available and valid");
    assert_eq!(table.rows.len(), 15);
    assert_eq!(
        table.types,
        vec![
            SltColumnType::Float32,
            SltColumnType::Float64,
            SltColumnType::Boolean
        ]
    );
    assert_eq!(
        table.rows.last().unwrap(),
        &vec![
            SltValue::Float32(0.00005_f32.to_bits()),
            SltValue::Float64(0.000000000005_f64.to_bits()),
            SltValue::Boolean(true)
        ]
    );
    let expected = apply_slt_sort_mode(
        table
            .rows
            .iter()
            .map(|row| vec![row[2].clone()])
            .collect::<SltRows>(),
        QuerySortMode::RowSort,
    );
    let case = AdaptedCase {
        tables: vec![table],
        setup_sql: vec![create.into()],
        query_sql: "SELECT c3 FROM aggregate_simple".into(),
        expected_raw: render_slt_rows(&expected),
        expected,
        expected_types: "B".into(),
        sort_mode: QuerySortMode::RowSort,
    };
    execute_case(&case)
        .await
        .expect("typed pinned core CSV must match the native runtime");

    let window_create = "CREATE EXTERNAL TABLE annotated_data (a0 INTEGER, a INTEGER, b INTEGER, c INTEGER, d INTEGER) STORED AS CSV WITH ORDER (a ASC NULLS FIRST, b ASC, c ASC) LOCATION '../core/tests/data/window_2.csv' OPTIONS ('format.has_header' 'true');";
    let window = load_external_table(window_create, &bindings)
        .expect("pinned ordered window CSV must be available and valid");
    assert_eq!(window.rows.len(), 100);
    assert_eq!(
        window.rows[0],
        vec![
            SltValue::Integer(1),
            SltValue::Integer(0),
            SltValue::Integer(0),
            SltValue::Integer(0),
            SltValue::Integer(0)
        ]
    );
    assert_eq!(window.nullable, vec![true; 5]);
}

#[test]
fn numeric_types_preserve_boundaries_nulls_and_reject_nonfinite_values() {
    let Statement::CreateTable(create) =
        parse_one("CREATE TABLE x AS VALUES (9223372036854775808)").unwrap()
    else {
        panic!("expected CREATE TABLE")
    };
    let (types, _, rows) = prepare_ctas_values(&create.query.unwrap().body, "", None).unwrap();
    assert_eq!(types, vec![SltColumnType::UInt64]);
    assert_eq!(rows, vec![vec![SltValue::Unsigned(9223372036854775808)]]);
    for (kind, good, bad) in [
        (SltColumnType::Int8, "-128", "128"),
        (SltColumnType::Int16, "32767", "32768"),
        (SltColumnType::Int32, "2147483647", "2147483648"),
        (
            SltColumnType::Integer,
            "9223372036854775807",
            "9223372036854775808",
        ),
        (SltColumnType::UInt8, "255", "256"),
        (SltColumnType::UInt16, "65535", "65536"),
        (SltColumnType::UInt32, "4294967295", "4294967296"),
        (
            SltColumnType::UInt64,
            "18446744073709551615",
            "18446744073709551616",
        ),
        (SltColumnType::Float32, "1.5", "1e100"),
        (SltColumnType::Float64, "1.5", "1e999"),
    ] {
        assert!(parse_numeric_literal(good, &kind, "").is_ok(), "{kind:?}");
        assert!(parse_numeric_literal(bad, &kind, "").is_err(), "{kind:?}");
    }
    assert_eq!(
        parse_numeric_literal("18446744073709551615", &SltColumnType::UInt64, "").unwrap(),
        SltValue::Unsigned(u64::MAX)
    );
    assert!(parse_numeric_literal("-1", &SltColumnType::UInt64, "").is_err());
    assert_eq!(
        parse_expected_row("18446744073709551615", "query I rowsort").unwrap(),
        vec![SltValue::Unsigned(u64::MAX)]
    );
    for kind in [SltColumnType::Float32, SltColumnType::Float64] {
        assert!(parse_numeric_literal("NaN", &kind, "").is_err());
        assert!(parse_numeric_literal("inf", &kind, "").is_err());
    }
    let table = SltTable {
        name: "typed".into(),
        columns: vec!["n".into(), "u".into(), "f".into(), "d".into()],
        types: vec![
            SltColumnType::Int8,
            SltColumnType::UInt64,
            SltColumnType::Float32,
            SltColumnType::Float64,
        ],
        nullable: vec![true; 4],
        rows: vec![
            vec![
                SltValue::Integer(-128),
                SltValue::Unsigned(u64::MAX),
                SltValue::Float32(1.5f32.to_bits()),
                SltValue::Float64((-2.5f64).to_bits()),
            ],
            vec![SltValue::Null; 4],
        ],
        external: true,
    };
    assert_eq!(
        read_slt_rows(&[slt_source_batch(&table)])
            .unwrap()
            .iter()
            .map(|row| row[..4].to_vec())
            .collect::<SltRows>(),
        table.rows
    );
    let bad = RecordBatch::try_from_iter(vec![(
        "f",
        Arc::new(arrow::array::Float64Array::from(vec![f64::NAN])) as ArrayRef,
    )])
    .unwrap();
    assert!(
        decode_slt_rows(std::slice::from_ref(&bad), RowPurpose::Fixture)
            .unwrap_err()
            .contains("non-finite")
    );
    let result = read_slt_rows(&[bad]).unwrap();
    assert_eq!(render_slt_rows(&result), ["NaN"]);
    assert!(slt_runtime_rows_match(
        &result,
        &vec![vec![SltValue::Float64((-f64::NAN).to_bits())]]
    ));
    for other in [
        SltValue::Null,
        SltValue::Float64(f64::INFINITY.to_bits()),
        SltValue::Float32(f32::NAN.to_bits()),
    ] {
        assert!(!slt_runtime_rows_match(&result, &vec![vec![other]]));
    }
    let infinities = RecordBatch::try_from_iter(vec![(
        "f",
        Arc::new(arrow::array::Float64Array::from(vec![
            f64::NEG_INFINITY,
            f64::INFINITY,
        ])) as ArrayRef,
    )])
    .unwrap();
    assert_eq!(
        read_slt_rows(&[infinities]).unwrap(),
        vec![
            vec![SltValue::Float64(f64::NEG_INFINITY.to_bits())],
            vec![SltValue::Float64(f64::INFINITY.to_bits())],
        ]
    );
}

#[test]
fn csv_numeric_ranges_and_nulls_are_checked() {
    let root = tempfile::tempdir().unwrap();
    for (content, valid) in [
        ("n,u,f\n,18446744073709551615,1.5\n", true),
        ("n,u,f\n128,1,1.5\n", false),
        ("n,u,f\n1,18446744073709551616,1.5\n", false),
        ("n,u,f\n1,1,NaN\n", false),
    ] {
        let bytes = content.as_bytes();
        std::fs::write(root.path().join("types.csv"), bytes).unwrap();
        let bindings = datafusion_fixture_policy::FileBindings {
            root: root.path().into(),
            workspace: PathBuf::new(),
            manifest: format!(
                "types.csv\t{}\t{}\n",
                bytes.len(),
                datafusion_fixture_policy::sha256_hex(bytes)
            ),
        };
        let sql = "CREATE EXTERNAL TABLE typed (n TINYINT, u BIGINT UNSIGNED NOT NULL, f FLOAT NOT NULL) STORED AS CSV LOCATION 'types.csv' OPTIONS ('format.has_header' 'true');";
        let result = load_external_table(sql, &bindings);
        if valid {
            let table = result.unwrap();
            assert_eq!(
                table.rows,
                vec![vec![
                    SltValue::Null,
                    SltValue::Unsigned(u64::MAX),
                    SltValue::Float32(1.5f32.to_bits())
                ]]
            );
        } else {
            assert!(result.is_err(), "unexpectedly accepted {content:?}");
        }
    }
}

#[test]
fn external_fixture_preserves_temporal_units_and_nulls() {
    let root = tempfile::tempdir().unwrap();
    let bytes = b"d,t\n1969-12-31,1969-12-31T23:59:59.999999999\n,1970-01-01T00:00:00.000000001\n";
    std::fs::write(root.path().join("dates.csv"), bytes).unwrap();
    let bindings = datafusion_fixture_policy::FileBindings {
        root: root.path().into(),
        workspace: PathBuf::new(),
        manifest: format!(
            "dates.csv\t{}\t{}\n",
            bytes.len(),
            datafusion_fixture_policy::sha256_hex(bytes)
        ),
    };
    let table = load_external_table("CREATE EXTERNAL TABLE items (d DATE, t TIMESTAMP NOT NULL) STORED AS CSV LOCATION 'dates.csv' OPTIONS ('format.has_header' 'true');", &bindings).unwrap();
    assert_eq!(
        table.rows,
        vec![
            vec![SltValue::Integer(-1), SltValue::Integer(-1)],
            vec![SltValue::Null, SltValue::Integer(1)]
        ]
    );
    let batch = slt_oracle_source_batch(&table);
    assert_eq!(batch.column(0).data_type(), &DataType::Date32);
    assert_eq!(
        batch.column(1).data_type(),
        &DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None)
    );
    assert_eq!(
        decode_slt_rows(&[batch], RowPurpose::Fixture).unwrap(),
        table.rows
    );
}

#[test]
fn external_fixture_accepts_and_validates_declared_order_columns() {
    let root = tempfile::tempdir().unwrap();
    let bytes = b"id\n1\n";
    std::fs::write(root.path().join("ordered.csv"), bytes).unwrap();
    let bindings = datafusion_fixture_policy::FileBindings {
        root: root.path().into(),
        workspace: PathBuf::new(),
        manifest: format!(
            "ordered.csv\t{}\t{}\n",
            bytes.len(),
            datafusion_fixture_policy::sha256_hex(bytes)
        ),
    };
    let valid = "CREATE EXTERNAL TABLE items (id BIGINT NOT NULL) STORED AS CSV WITH ORDER (id ASC) LOCATION 'ordered.csv' OPTIONS ('format.has_header' 'true');";
    let table = load_external_table(valid, &bindings).unwrap();
    assert_eq!(table.rows, vec![vec![SltValue::Integer(1)]]);
    let invalid = valid.replace("WITH ORDER (id ASC)", "WITH ORDER (missing ASC)");
    assert!(load_external_table(&invalid, &bindings)
        .unwrap_err()
        .reason
        .contains("undeclared column"));
}

#[test]
fn external_fixture_csv_combines_delimiter_quote_escape_and_header() {
    let root = tempfile::tempdir().unwrap();
    let bytes = b"id|label\n7|~a|b!~c~\n";
    std::fs::write(root.path().join("quoted.csv"), bytes).unwrap();
    let bindings = datafusion_fixture_policy::FileBindings {
        root: root.path().into(),
        workspace: PathBuf::new(),
        manifest: format!(
            "quoted.csv\t{}\t{}\n",
            bytes.len(),
            datafusion_fixture_policy::sha256_hex(bytes)
        ),
    };
    let sql = "CREATE EXTERNAL TABLE items (id BIGINT, label VARCHAR) STORED AS CSV LOCATION 'quoted.csv' OPTIONS ('format.delimiter' '|', 'format.quote' '~', 'format.escape' '!', 'format.has_header' 'true')";
    let table = load_external_table(sql, &bindings).unwrap();
    assert_eq!(
        table.rows,
        vec![vec![SltValue::Integer(7), SltValue::Text("a|b~c".into())]]
    );
    for invalid in ["", "||", "λ"] {
        assert!(
            load_external_table(&sql.replace("'|'", &format!("'{invalid}'")), &bindings).is_err()
        );
    }
}

#[test]
fn external_fixture_rejects_bad_options_nulls_and_declared_types_as_setup() {
    let root = tempfile::tempdir().unwrap();
    let parquet_bytes = |schema: Arc<Schema>, values: Vec<Arc<dyn Array>>| {
        let batch = RecordBatch::try_new(schema.clone(), values).unwrap();
        let mut bytes = Vec::new();
        let mut writer =
            datafusion::parquet::arrow::ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        bytes
    };
    let int64_nullable = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let int32_nonnull = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let cases = [
        (
            "csv_null",
            "CSV",
            "OPTIONS ('format.has_header' 'true')",
            "id BIGINT NOT NULL, other BIGINT",
            b"id,other\n,1\n".to_vec(),
            "NULL",
        ),
        (
            "csv_type",
            "CSV",
            "",
            "id BIGINT",
            b"not-an-integer\n".to_vec(),
            "Error while parsing value 'not-an-integer' as type 'Int64' for column 0",
        ),
        (
            "parquet_null",
            "PARQUET",
            "",
            "id BIGINT NOT NULL",
            parquet_bytes(
                int64_nullable.clone(),
                vec![Arc::new(Int64Array::from(vec![None]))],
            ),
            "NULL",
        ),
        (
            "parquet_type",
            "PARQUET",
            "",
            "id BIGINT",
            parquet_bytes(int32_nonnull, vec![Arc::new(Int32Array::from(vec![1]))]),
            "schema differs",
        ),
        (
            "unknown_option",
            "CSV",
            "OPTIONS ('format.unknown' 'true')",
            "id BIGINT",
            b"1\n".to_vec(),
            "unsupported CSV option",
        ),
        (
            "duplicate_option",
            "CSV",
            "OPTIONS ('format.has_header' 'true', 'format.has_header' 'false')",
            "id BIGINT",
            b"id\n1\n".to_vec(),
            "duplicate CSV options",
        ),
        (
            "unsupported_type",
            "CSV",
            "",
            "id INTERVAL",
            b"2020-01-01\n".to_vec(),
            "unsupported declared type",
        ),
    ];

    for (file, format, options, columns, bytes, expected_reason) in cases {
        std::fs::write(root.path().join(file), &bytes).unwrap();
        let bindings = datafusion_fixture_policy::FileBindings {
            root: root.path().into(),
            workspace: PathBuf::new(),
            manifest: format!(
                "{file}\t{}\t{}\n",
                bytes.len(),
                datafusion_fixture_policy::sha256_hex(&bytes)
            ),
        };
        let setup = format!(
            "CREATE EXTERNAL TABLE items ({columns}) STORED AS {format} LOCATION '{file}' {options};"
        );
        let blocks = [SlTBlock::Statement {
            header: "statement ok".into(),
            sql: setup.clone(),
        }];
        let error = adapt_blocks_with_bindings(&blocks, Some(&bindings)).unwrap_err();
        assert_eq!(error.sql, setup, "{file}");
        assert!(error.reason.contains("fixture setup"), "{file}: {error:?}");
        assert!(
            error
                .reason
                .to_ascii_lowercase()
                .contains(&expected_reason.to_ascii_lowercase()),
            "{file}: {error:?}"
        );
    }
}

#[test]
fn external_fixture_setup_failure_is_not_a_query_error() {
    let root = tempfile::tempdir().unwrap();
    let bindings = datafusion_fixture_policy::FileBindings {
        root: root.path().into(),
        workspace: PathBuf::new(),
        manifest:
            "missing.csv\t3\tba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\n"
                .into(),
    };
    let setup =
        "CREATE EXTERNAL TABLE items (id BIGINT NOT NULL) STORED AS CSV LOCATION 'missing.csv';";
    let blocks = vec![
        SlTBlock::Statement {
            header: "statement ok".into(),
            sql: setup.into(),
        },
        SlTBlock::Query {
            header: "query I rowsort".into(),
            sql: "SELECT * FROM items".into(),
            expected: vec![],
        },
    ];
    let error = adapt_blocks_with_bindings(&blocks, Some(&bindings)).unwrap_err();
    assert_eq!(error.sql, setup);
    assert!(error.reason.contains("fixture setup"));
    assert!(error.reason.contains("missing"));
}

fn load_external_table(
    sql: &str,
    bindings: &datafusion_fixture_policy::FileBindings,
) -> Result<SltTable, AdapterBlocked> {
    use datafusion::sql::parser::{DFParser, Statement as DFStatement};
    let fail = |reason: &str| blocked(sql, &format!("fixture setup: {reason}"));
    let mut parsed = DFParser::parse_sql(sql).map_err(|error| fail(&error.to_string()))?;
    let Some(DFStatement::CreateExternalTable(create)) = parsed.pop_front() else {
        return Err(fail("expected one CREATE EXTERNAL TABLE"));
    };
    if !parsed.is_empty()
        || create.locations.is_empty()
        || (!create.table_partition_cols.is_empty() && create.locations.len() != 1)
        || (create.columns.is_empty()
            && !create.file_type.eq_ignore_ascii_case("PARQUET")
            && !create.file_type.eq_ignore_ascii_case("ARROW"))
        || create.if_not_exists
        || create.or_replace
        || create.temporary
        || create.unbounded
        || !create.constraints.is_empty()
    {
        return Err(fail("unsupported external table declaration"));
    }
    let name = create.name.to_string();
    if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return Err(fail("external table name must be unqualified"));
    }
    if create.table_partition_cols.is_empty() {
        let mut combined: Option<SltTable> = None;
        let mut data = create.clone();
        for file in bindings.files(&create.locations).map_err(|e| fail(&e))? {
            data.locations = vec![file];
            let mut table = load_fixture_file(sql, bindings, &data, name.clone())?;
            if let Some(existing) = &mut combined {
                if existing.columns != table.columns
                    || existing.types != table.types
                    || existing.nullable != table.nullable
                {
                    return Err(fail("inconsistent multi-file fixture schema"));
                }
                existing.rows.append(&mut table.rows);
            } else {
                combined = Some(table);
            }
        }
        return combined.ok_or_else(|| fail("empty fixture list"));
    }
    if !create.order_exprs.is_empty() {
        return Err(fail("partitioned fixture ordering is not verified"));
    }
    let mut data = create.clone();
    let mut keys = Vec::new();
    for key in &create.table_partition_cols {
        let index = data
            .columns
            .iter()
            .position(|column| column.name.value.eq_ignore_ascii_case(key))
            .ok_or_else(|| fail("missing or repeated partition column"))?;
        let column = data.columns.remove(index);
        if !column
            .options
            .iter()
            .all(|o| matches!(o.option, ColumnOption::Null | ColumnOption::NotNull))
            || data
                .columns
                .iter()
                .any(|c| c.name.value.eq_ignore_ascii_case(key))
        {
            return Err(fail("unsupported or ambiguous partition column"));
        }
        let kind = parse_column_type(&column.data_type.to_string())
            .ok_or_else(|| fail("unsupported partition type"))?;
        keys.push((column.name.value, kind));
    }
    if data.columns.is_empty() {
        return Err(fail("partitioned fixture requires declared data columns"));
    }
    let root = &create.locations[0];
    let mut combined: Option<SltTable> = None;
    for member in bindings.partition_members(root).map_err(|e| fail(&e))? {
        let components = member.split('/').collect::<Vec<_>>();
        if components.len() != keys.len() + 1 {
            return Err(fail("wrong partition depth"));
        }
        let mut values = Vec::new();
        for ((key, kind), component) in keys.iter().zip(components) {
            let (name, value) = component
                .split_once('=')
                .ok_or_else(|| fail("missing partition value"))?;
            if name != key
                || value.is_empty()
                || value.contains('%')
                || value == "__HIVE_DEFAULT_PARTITION__"
            {
                return Err(fail("invalid or unsupported partition path"));
            }
            values.push(match kind {
                SltColumnType::Text => SltValue::Text(value.to_owned()),
                SltColumnType::Boolean => SltValue::Boolean(
                    value
                        .parse()
                        .map_err(|_| fail("invalid boolean partition"))?,
                ),
                _ => parse_numeric_literal(value, kind, sql)?,
            });
        }
        data.locations[0] = format!("{}/{member}", root.trim_end_matches('/'));
        let mut table = load_fixture_file(sql, bindings, &data, name.clone())?;
        for row in &mut table.rows {
            row.extend_from_slice(&values);
        }
        if let Some(existing) = &mut combined {
            existing.rows.append(&mut table.rows);
        } else {
            combined = Some(table);
        }
    }
    let mut table = combined.ok_or_else(|| fail("empty partition directory"))?;
    for (key, kind) in keys {
        table.columns.push(key);
        table.types.push(kind);
        table.nullable.push(false);
    }
    Ok(table)
}

fn load_fixture_file(
    sql: &str,
    bindings: &datafusion_fixture_policy::FileBindings,
    create: &datafusion::sql::parser::CreateExternalTable,
    name: String,
) -> Result<SltTable, AdapterBlocked> {
    let fail = |reason: &str| blocked(sql, &format!("fixture setup: {reason}"));
    let bytes = bindings
        .read(&create.locations[0])
        .map_err(|error| fail(&error))?;
    decode_fixture_file(sql, create, name, bytes)
}

fn decode_fixture_file(
    sql: &str,
    create: &datafusion::sql::parser::CreateExternalTable,
    name: String,
    bytes: Vec<u8>,
) -> Result<SltTable, AdapterBlocked> {
    decode_fixture_bytes(sql, create, name, bytes, false)
}

// Generic SQL parsing stops at STORED AS. Recognize this DF-only spelling
// as a mutation for history tracking, NOT as an executable query or proof
// of a successful COPY. The producer must still resolve to a verified local
// generation at its position in history, before the external declaration.
fn scratch_parquet_relation_copy_56(sql: &str) -> bool {
    use datafusion::sql::parser::{CopyToSource, DFParser, Statement as Df};

    if sql.len() > 4096 {
        return false;
    }
    let Ok(mut statements) = DFParser::parse_sql(sql) else {
        return false;
    };
    let Some(Df::CopyTo(copy)) = statements.pop_front() else {
        return false;
    };
    let CopyToSource::Relation(name) = &copy.source else {
        return false;
    };
    let component =
        |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    statements.is_empty()
        && component(&name.to_string())
        && copy.options.is_empty()
        && copy.partitioned_by.is_empty()
        && copy
            .stored_as
            .as_deref()
            .is_some_and(|t| t.eq_ignore_ascii_case("PARQUET"))
        && copy
            .target
            .strip_prefix("test_files/scratch/")
            .and_then(|path| path.strip_suffix(".parquet"))
            .is_some_and(|stem| stem.split('/').all(component))
}

// Scratch Parquet COPY only. The caller still owns the verified producer
// history, safe_query gate, native CTAS/oracle check and Arrow output sort.
// The text passed to CTAS must be exactly the input minus a top-level ORDER
// BY: never trust a textual split inside a literal, subquery or window.
fn scratch_parquet_projection_56(
    query: &datafusion::sql::sqlparser::ast::Query,
    scan: &str,
) -> bool {
    use datafusion::sql::sqlparser::ast::{
        FunctionArg, FunctionArgExpr, Ident, OrderByKind, OrderBySort, TableFactor,
    };

    fn simple(id: &Ident) -> bool {
        id.quote_style.is_none()
            && (1..=64).contains(&id.value.len())
            && id
                .value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    }

    // No clocks, implicit zone/decimal conversions or user functions in
    // newly admitted COPYs. Empty arrays must still type-check in CTAS.
    fn literal(expr: &Expr, depth: usize) -> bool {
        match expr {
            Expr::Value(v) => match &v.value {
                SqlValue::Number(n, false) => n.parse::<i64>().is_ok(),
                SqlValue::Boolean(_) | SqlValue::SingleQuotedString(_) | SqlValue::Null => true,
                _ => false,
            },
            Expr::UnaryOp {
                op: UnaryOperator::Minus | UnaryOperator::Plus,
                expr,
            } => {
                matches!(expr.as_ref(), Expr::Value(v)
                    if matches!(&v.value, SqlValue::Number(n, false) if n.parse::<i64>().is_ok()))
            }
            Expr::Array(a) if depth < 4 && a.elem.len() <= 64 => {
                a.elem.iter().all(|e| literal(e, depth + 1))
            }
            _ => false,
        }
    }

    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    if (select.from.is_empty() || query.order_by.is_some())
        && (scan.len() > 8192 || !(1..=16).contains(&select.projection.len()))
    {
        return false;
    }
    let Ok(Statement::Query(mut input)) = parse_one(scan) else {
        return false;
    };
    if input.order_by.is_some() {
        return false;
    }
    input.order_by.clone_from(&query.order_by);
    if input.as_ref() != query {
        return false;
    }
    let mut names = BTreeSet::new();
    let template = if select.from.is_empty() {
        if query.order_by.is_some()
            || !select.projection.iter().all(|item| {
                matches!(item, SelectItem::ExprWithAlias { expr, alias }
                    if simple(alias) && names.insert(alias.value.to_ascii_lowercase())
                        && literal(expr, 0))
            })
            || select.selection.as_ref().is_some_and(
                |e| !matches!(e, Expr::Value(v) if matches!(v.value, SqlValue::Boolean(_))),
            )
        {
            return false;
        }
        "SELECT 1"
    } else {
        let [from] = select.from.as_slice() else {
            return false;
        };
        let TableFactor::Derived {
            subquery,
            lateral: false,
            alias,
            sample,
        } = &from.relation
        else {
            return false;
        };
        let SetExpr::Values(values) = subquery.body.as_ref() else {
            return false;
        };
        if !from.joins.is_empty() || !bare_values_query(subquery) {
            return false;
        }
        let Some(order) = &query.order_by else {
            // Keep the existing unordered derived-VALUES path unchanged.
            return values
                .rows
                .iter()
                .flat_map(|row| row.iter())
                .all(safe_ctas_constant);
        };
        let width = values.rows.first().map_or(0, |row| row.len());
        if sample.is_some()
            || select.selection.is_some()
            || !(1..=16).contains(&width)
            || !(1..=64).contains(&values.rows.len())
            || values
                .rows
                .iter()
                .any(|row| row.len() != width || !row.iter().all(|cell| literal(cell, 0)))
        {
            return false;
        }
        let mut fields = BTreeSet::new();
        if let Some(alias) = alias {
            if !simple(&alias.name)
                || alias.at.is_some()
                || (!alias.columns.is_empty() && alias.columns.len() != width)
                || !alias.columns.iter().all(|col| {
                    col.data_type.is_none()
                        && simple(&col.name)
                        && fields.insert(col.name.value.to_ascii_lowercase())
                })
            {
                return false;
            }
        }
        if fields.is_empty() {
            fields.extend((1..=width).map(|i| format!("column{i}")));
        }
        if matches!(select.projection.as_slice(), [SelectItem::Wildcard(opts)] if opts.to_string().is_empty())
        {
            names = fields;
        } else {
            let column = |id: &Ident| simple(id) && fields.contains(&id.value.to_ascii_lowercase());
            for item in &select.projection {
                let output = match item {
                    SelectItem::UnnamedExpr(Expr::Identifier(id)) if column(id) => id,
                    SelectItem::ExprWithAlias { expr: Expr::Identifier(id), alias }
                        if column(id) && (alias.value.eq_ignore_ascii_case(&id.value) || !column(alias)) => alias,
                    SelectItem::ExprWithAlias { expr: call @ Expr::Function(f), alias }
                        if f.name.to_string().eq_ignore_ascii_case("concat")
                            && !column(alias)
                            && plain_ctas_args(call).is_some_and(|args| {
                                (1..=16).contains(&args.len()) && args.iter().all(|arg| {
                                    matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(id))) if column(id))
                                })
                            }) => alias,
                    _ => return false,
                };
                if !simple(output) || !names.insert(output.value.to_ascii_lowercase()) {
                    return false;
                }
            }
        }
        let OrderByKind::Expressions(keys) = &order.kind else {
            return false;
        };
        if order.interpolate.is_some() || !(1..=16).contains(&keys.len())
            || !keys.iter().all(|key| {
                key.with_fill.is_none()
                    && !matches!(key.options.sort, Some(OrderBySort::Using(_)))
                    && matches!(&key.expr, Expr::Identifier(id) if simple(id) && names.remove(&id.value))
            })
        {
            return false;
        }
        "SELECT * FROM (VALUES (0))"
    };
    let Ok(Statement::Query(mut model)) = parse_one(template) else {
        return false;
    };
    let SetExpr::Select(plain) = model.body.as_mut() else {
        return false;
    };
    plain.projection.clone_from(&select.projection);
    plain.selection.clone_from(&select.selection);
    plain.from.clone_from(&select.from);
    model.order_by.clone_from(&query.order_by);
    model.as_ref() == query
}

// Only combine already decoded parts of the same verified scratch directory.
// With inferred schemas, require the first part to establish the complete
// field order. A missing field makes that field nullable even for an empty
// part. Never infer casts, rename fields or pad a declared schema here.
fn append_scratch_parquet_part_56(
    table: &mut SltTable,
    part: &mut SltTable,
    inferred: bool,
) -> Result<(), &'static str> {
    const INVALID: &str = "inconsistent directory schemas";
    if !table.external
        || !part.external
        || table.name != part.name
        || table.columns.len() != table.types.len()
        || table.columns.len() != table.nullable.len()
        || part.columns.len() != part.types.len()
        || part.columns.len() != part.nullable.len()
        || part.rows.iter().any(|row| row.len() != part.columns.len())
    {
        return Err(INVALID);
    }
    if table.columns == part.columns && table.types == part.types && table.nullable == part.nullable
    {
        table.rows.append(&mut part.rows);
        return Ok(());
    }
    if !inferred || part.columns.is_empty() || part.columns.len() > table.columns.len() {
        return Err(INVALID);
    }
    let mut indices = Vec::with_capacity(part.columns.len());
    for (i, name) in part.columns.iter().enumerate() {
        let index = table
            .columns
            .iter()
            .position(|n| n == name)
            .ok_or(INVALID)?;
        if table.types[index] != part.types[i] || indices.contains(&index) {
            return Err(INVALID);
        }
        indices.push(index);
    }
    let mut nullable = vec![true; table.columns.len()];
    for (&index, &flag) in indices.iter().zip(&part.nullable) {
        nullable[index] = table.nullable[index] || flag;
    }
    table.nullable = nullable;
    for row in part.rows.drain(..) {
        let mut aligned = vec![SltValue::Null; table.columns.len()];
        for (&index, value) in indices.iter().zip(row) {
            aligned[index] = value;
        }
        table.rows.push(aligned);
    }
    Ok(())
}

#[cfg(test)]
mod scratch_parquet_tests_56 {
    use super::*;
    use datafusion::sql::parser::{DFParser, Statement as Df};

    fn accepted(source: &str) -> bool {
        let Ok(Statement::Query(query)) = parse_one(source) else {
            return false;
        };
        let scan = source
            .split_once(" ORDER BY ")
            .map_or(source, |(scan, _)| scan);
        scratch_parquet_projection_56(&query, scan)
    }

    #[test]
    fn relation_copy_history_recognizes_only_single_local_parquet_destinations() {
        let sql = "COPY src TO 'test_files/scratch/export/part_1.parquet' STORED AS PARQUET;";
        assert!(scratch_parquet_relation_copy_56(sql));
        for other in [
            sql.replace("src", "public.src"),
            sql.replace("src", "(SELECT * FROM src)"),
            sql.replace("export/", "../"),
            sql.replace("export/", "export//"),
            sql.replace("part_1", "*"),
            sql.replace("test_files/", "s3://bucket/"),
            sql.replace("PARQUET", "JSON"),
            sql.replace(';', " PARTITIONED BY (id);"),
            sql.replace(';', " OPTIONS ('format.compression' 'snappy');"),
            format!("{sql} SELECT 1"),
        ] {
            assert!(!scratch_parquet_relation_copy_56(&other), "{other}");
        }
    }

    #[test]
    fn only_projected_local_keys_can_be_sorted_after_ctas() {
        for source in [
            "SELECT * FROM (VALUES ([1,2], 2), ([], 1)) ORDER BY column2",
            "SELECT * FROM (VALUES ('a','1'),('a0','1')) AS t(a,b) ORDER BY a",
            "SELECT concat(a,b) AS c, a, b FROM (VALUES ('a','1')) AS t(a,b) ORDER BY c, a, b",
            "SELECT column1 AS k FROM (VALUES (1), (NULL)) ORDER BY k DESC NULLS FIRST",
            "SELECT column1 AS k FROM (VALUES (1), (1))",
        ] {
            assert!(accepted(source), "{source}");
        }
        for source in [
            "SELECT 1 AS id, 2 AS ID",
            "SELECT 1 AS id WHERE random() > 0",
            "SELECT now() AS ts",
            "SELECT 1.2 AS n",
            "SELECT 'x ORDER BY y' AS label",
            "SELECT (SELECT 1) AS id",
            "SELECT 1 AS id INTO other",
            "WITH t AS (SELECT 1) SELECT 1 AS id",
            "SELECT * FROM read_parquet('x') ORDER BY id",
            "SELECT * FROM (VALUES (random())) ORDER BY column1",
            "SELECT * FROM (VALUES (1)) ORDER BY column1 LIMIT 1",
            "SELECT * FROM (VALUES (1)) ORDER BY column1, column1",
            "SELECT * FROM (VALUES (1)) ORDER BY random()",
            "SELECT * FROM (VALUES (1)) ORDER BY 1",
            "SELECT a FROM (VALUES (1,2)) AS t(a,b) ORDER BY b",
            "SELECT a AS b FROM (VALUES (1,2)) AS t(a,b) ORDER BY b",
            "SELECT concat(a, random()) AS c FROM (VALUES ('a')) AS t(a) ORDER BY c",
        ] {
            assert!(!accepted(source), "{source}");
        }
    }

    // Exercise real native CTAS, its oracle, and the in-memory Parquet codec.
    // No COPY or external declaration is executed.
    async fn part(source: &str) -> SltTable {
        const DDL: &str =
            "CREATE EXTERNAL TABLE dst STORED AS PARQUET LOCATION 'test_files/scratch/parts/'";
        assert!(accepted(source));
        let blocks = parse_slt(&format!(
            "statement ok\nCREATE TABLE copy_input AS {source};\n\nquery I\nSELECT * FROM copy_input;\n----\n"
        )).unwrap();
        let case = adapt_blocks_with_native_ctas(&blocks).await.unwrap();
        let [table] = case.tables.as_slice() else {
            panic!("expected one local table")
        };
        assert!(!table.external);
        let batch = slt_oracle_source_batch(table);
        let mut writer =
            datafusion::parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), None)
                .unwrap();
        writer.write(&batch).unwrap();
        let Some(Df::CreateExternalTable(create)) = DFParser::parse_sql(DDL).unwrap().pop_front()
        else {
            panic!("expected one external declaration")
        };
        decode_fixture_bytes(
            DDL,
            &create,
            "dst".into(),
            writer.into_inner().unwrap(),
            true,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn inferred_missing_fields_are_nullable_even_for_an_empty_part() {
        let mut table = part("SELECT 1 AS id, 10 AS c").await;
        let mut empty = part("SELECT 1 AS id WHERE FALSE").await;
        assert!(empty.rows.is_empty());
        assert_eq!(empty.columns, ["id"]);
        assert!(append_scratch_parquet_part_56(&mut table, &mut empty, false).is_err());
        append_scratch_parquet_part_56(&mut table, &mut empty, true).unwrap();
        assert_eq!(table.nullable, [false, true]);
        let mut sparse = part("SELECT 2 AS id").await;
        append_scratch_parquet_part_56(&mut table, &mut sparse, true).unwrap();
        let mut reversed = part("SELECT 10 AS c, 1 AS id").await;
        append_scratch_parquet_part_56(&mut table, &mut reversed, true).unwrap();
        assert_eq!(table.columns, ["id", "c"]);
        assert_eq!(
            table.rows,
            [
                vec![SltValue::Integer(1), SltValue::Integer(10)],
                vec![SltValue::Integer(2), SltValue::Null],
                vec![SltValue::Integer(1), SltValue::Integer(10)],
            ]
        );
        for source in ["SELECT 3 AS other", "SELECT true AS id"] {
            let mut bad = part(source).await;
            assert!(append_scratch_parquet_part_56(&mut table, &mut bad, true).is_err());
            assert_eq!(bad.rows.len(), 1);
            assert_eq!(table.rows.len(), 3);
            assert_eq!(table.nullable, [false, true]);
        }
    }
}

fn decode_fixture_bytes(
    sql: &str,
    create: &datafusion::sql::parser::CreateExternalTable,
    name: String,
    bytes: Vec<u8>,
    generated_parquet: bool,
) -> Result<SltTable, AdapterBlocked> {
    let fail = |reason: &str| blocked(sql, &format!("fixture setup: {reason}"));
    let mut columns = Vec::new();
    let mut types = Vec::new();
    let mut nullable = Vec::new();
    let mut fields = Vec::new();
    for column in &create.columns {
        if !column
            .options
            .iter()
            .all(|option| matches!(&option.option, ColumnOption::Null | ColumnOption::NotNull))
        {
            return Err(fail("unsupported column option"));
        }
        let kind = match column.data_type.to_string().to_ascii_uppercase().as_str() {
            "DATE" => SltColumnType::Date32,
            "TIMESTAMP" => SltColumnType::TimestampNanosecond,
            other => parse_column_type(other)
                .ok_or_else(|| fail(&format!("unsupported declared type {}", column.data_type)))?,
        };
        let is_nullable = !column
            .options
            .iter()
            .any(|option| matches!(&option.option, ColumnOption::NotNull));
        let data_type = kind.arrow_type();
        fields.push(Field::new(&column.name.value, data_type, is_nullable));
        columns.push(column.name.value.clone());
        types.push(kind);
        nullable.push(is_nullable);
    }
    let bytes = bytes::Bytes::from(bytes);
    let binary = if create.file_type.eq_ignore_ascii_case("PARQUET")
        || create.file_type.eq_ignore_ascii_case("ARROW")
    {
        if !create.options.is_empty() {
            return Err(fail("unsupported external format or options"));
        }
        let cursor = std::io::Cursor::new(bytes.clone());
        let (source_schema, batches) = if create.file_type.eq_ignore_ascii_case("PARQUET") {
            let builder =
                datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                    bytes.clone(),
                )
                .map_err(|error| fail(&error.to_string()))?;
            let reader = builder.build().map_err(|error| fail(&error.to_string()))?;
            (
                arrow::record_batch::RecordBatchReader::schema(&reader),
                reader.collect::<Result<Vec<_>, _>>(),
            )
        } else if bytes.starts_with(b"ARROW1") {
            let reader = arrow::ipc::reader::FileReader::try_new(cursor, None)
                .map_err(|error| fail(&error.to_string()))?;
            (reader.schema(), reader.collect::<Result<Vec<_>, _>>())
        } else {
            let reader = arrow::ipc::reader::StreamReader::try_new(cursor, None)
                .map_err(|error| fail(&error.to_string()))?;
            (reader.schema(), reader.collect::<Result<Vec<_>, _>>())
        };
        let mut batches = batches.map_err(|error| fail(&error.to_string()))?;
        if create.columns.is_empty() {
            // Read the verified schema even for a stream without batches.
            for field in source_schema.fields() {
                let kind = ctas_arrow_type(field.data_type())
                    .filter(|kind| !matches!(kind, SltColumnType::TextDictionary(_)))
                    .filter(|kind| kind.arrow_type() == *field.data_type())
                    .ok_or_else(|| {
                        fail(&format!(
                            "unsupported binary fixture field type {}",
                            field.data_type()
                        ))
                    })?;
                if field.name().is_empty()
                    || columns
                        .iter()
                        .any(|name| name.eq_ignore_ascii_case(field.name()))
                {
                    return Err(fail("empty or ambiguous binary fixture column name"));
                }
                columns.push(field.name().clone());
                types.push(kind);
                nullable.push(field.is_nullable());
                fields.push(field.as_ref().clone());
            }
            if columns.is_empty() {
                return Err(fail("empty binary fixture schema"));
            }
        } else if generated_parquet {
            // Parquet directory members can omit nullable fields or store
            // them in different orders. Never infer a positional mapping.
            let schema = Arc::new(Schema::new(fields.clone()));
            let mut seen = std::collections::BTreeSet::new();
            for field in source_schema.fields() {
                if !seen.insert(field.name()) || !columns.contains(field.name()) {
                    return Err(fail("ambiguous or undeclared Parquet field"));
                }
            }
            if columns
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != columns.len()
            {
                return Err(fail("duplicate declared Parquet field"));
            }
            // Validate the physical schema even for a file with no row groups.
            if batches.is_empty() {
                batches.push(RecordBatch::new_empty(source_schema.clone()));
            }
            for batch in &mut batches {
                let mut arrays = Vec::new();
                for field in &fields {
                    let array = match batch.column_by_name(field.name()) {
                        None if field.is_nullable() => {
                            arrow::array::new_null_array(field.data_type(), batch.num_rows())
                        }
                        Some(array) if array.data_type() == field.data_type() => array.clone(),
                        Some(array)
                            if matches!(
                                (array.data_type(), field.data_type()),
                                (DataType::Int64, DataType::Int32)
                                    | (DataType::Utf8View, DataType::Utf8)
                            ) =>
                        {
                            let cast = arrow::compute::cast(array, field.data_type())
                                .map_err(|e| fail(&e.to_string()))?;
                            if cast.null_count() != array.null_count() {
                                return Err(fail("lossy Parquet field cast"));
                            }
                            cast
                        }
                        _ => return Err(fail("incompatible or missing required Parquet field")),
                    };
                    arrays.push(array);
                }
                *batch = RecordBatch::try_new(schema.clone(), arrays)
                    .map_err(|e| fail(&e.to_string()))?;
            }
        } else if source_schema.fields().len() != fields.len()
            || source_schema
                .fields()
                .iter()
                .zip(&fields)
                .any(|(a, b)| a.name() != b.name() || a.data_type() != b.data_type())
        {
            return Err(fail("fixture schema differs from declared schema"));
        }
        Some(batches)
    } else {
        None
    };
    for order_group in &create.order_exprs {
        for order in order_group {
            let Expr::Identifier(column) = &order.expr else {
                return Err(fail("external table order must name a declared column"));
            };
            if !columns
                .iter()
                .any(|declared| declared.eq_ignore_ascii_case(&column.value))
            {
                return Err(fail("external table order names an undeclared column"));
            }
        }
    }
    let schema = Arc::new(Schema::new(fields));
    let batches = if create.file_type.eq_ignore_ascii_case("CSV") {
        let mut reader = arrow::csv::ReaderBuilder::new(schema.clone());
        let mut seen = std::collections::BTreeSet::new();
        for (key, value) in &create.options {
            let key = key.to_ascii_lowercase();
            if !seen.insert(key.clone()) {
                return Err(fail("duplicate CSV options"));
            }
            let SqlValue::SingleQuotedString(value) = value else {
                return Err(fail("expected a quoted CSV option"));
            };
            let byte = || match value.as_bytes() {
                [b] if b.is_ascii() => Ok(*b),
                _ => Err(fail(&format!("{key} requires one ASCII byte"))),
            };
            reader = match key.as_str() {
                "format.has_header" => reader.with_header(
                    value
                        .to_ascii_lowercase()
                        .parse()
                        .map_err(|_| fail("invalid CSV header option"))?,
                ),
                "format.delimiter" => reader.with_delimiter(byte()?),
                "format.quote" => reader.with_quote(byte()?),
                "format.escape" => reader.with_escape(byte()?),
                _ => return Err(fail(&format!("unsupported CSV option {key}"))),
            };
        }
        reader
            .build(std::io::Cursor::new(bytes))
            .map_err(|error| fail(&error.to_string()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| fail(&error.to_string()))?
    } else {
        binary.ok_or_else(|| fail("unsupported external format or options"))?
    };
    let mut declared_batches = Vec::new();
    for batch in batches {
        if batch.num_columns() != columns.len()
            || batch
                .schema()
                .fields()
                .iter()
                .zip(schema.fields())
                .any(|(actual, declared)| {
                    actual.name() != declared.name() || actual.data_type() != declared.data_type()
                })
        {
            return Err(fail("fixture schema differs from declared schema"));
        }
        if batch
            .columns()
            .iter()
            .zip(&nullable)
            .any(|(array, nullable)| !nullable && array.null_count() != 0)
        {
            return Err(fail("fixture contains NULL in a NOT NULL column"));
        }
        declared_batches.push(
            RecordBatch::try_new(schema.clone(), batch.columns().to_vec())
                .map_err(|error| fail(&error.to_string()))?,
        );
    }
    let rows =
        decode_slt_rows(&declared_batches, RowPurpose::Fixture).map_err(|error| fail(&error))?;
    Ok(SltTable {
        name,
        columns,
        types,
        nullable,
        rows,
        external: true,
    })
}

fn adapt_blocks(blocks: &[SlTBlock]) -> Result<AdaptedCase, AdapterBlocked> {
    adapt_blocks_with_bindings(
        blocks,
        datafusion_fixture_policy::FileBindings::from_environment().as_ref(),
    )
}

fn select_into_source(sql: &str) -> Result<Option<(String, String)>, AdapterBlocked> {
    let Statement::Query(mut query) = parse_one(sql)? else {
        return Ok(None);
    };
    let SetExpr::Select(select) = query.body.as_mut() else {
        return Ok(None);
    };
    let Some(into) = select.into.take() else {
        return Ok(None);
    };
    let target_ident = match into.targets.as_slice() {
        [Expr::Identifier(ident)] => ident.clone(),
        _ => return Err(blocked(sql, "unsupported SELECT INTO target")),
    };
    let name = target_ident.value.clone();
    if into.temporary
        || into.unlogged
        || name.is_empty()
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(blocked(sql, "unsupported SELECT INTO target"));
    }
    let inner = query.to_string();
    validate_supported_constant_sql(&inner)
        .map_err(|error| blocked(sql, &format!("native SELECT INTO admission: {error}")))?;
    Ok(Some((name, inner)))
}

fn bind_ctas_declared_batches(
    sql: &str,
    create: &datafusion::sql::sqlparser::ast::CreateTable,
    native_schema: &RelationSchema,
    batches: Vec<RecordBatch>,
) -> Result<DeclaredCtasData, AdapterBlocked> {
    let mut columns = Vec::new();
    let mut types = Vec::new();
    let mut nullable = Vec::new();
    if !create.columns.is_empty() && create.columns.len() != native_schema.columns.len() {
        return Err(blocked(
            sql,
            "explicit CTAS column width differs from native output",
        ));
    }
    for (index, source) in native_schema.columns.iter().enumerate() {
        if let Some(column) = create.columns.get(index) {
            columns.push(column.name.value.clone());
            types.push(
                declared_table_type(&column.data_type.to_string())
                    .ok_or_else(|| blocked(sql, "unsupported explicit CTAS column type"))?,
            );
            nullable.push(
                !column
                    .options
                    .iter()
                    .any(|option| matches!(&option.option, ColumnOption::NotNull)),
            );
        } else {
            columns.push(source.name.clone());
            let arrow_type = match &source.data_type {
                SqlDataType::Bool => DataType::Boolean,
                SqlDataType::Int8 => DataType::Int8,
                SqlDataType::Int16 => DataType::Int16,
                SqlDataType::Int32 => DataType::Int32,
                SqlDataType::Int64 => DataType::Int64,
                SqlDataType::UInt8 => DataType::UInt8,
                SqlDataType::UInt16 => DataType::UInt16,
                SqlDataType::UInt32 => DataType::UInt32,
                SqlDataType::UInt64 => DataType::UInt64,
                SqlDataType::Float32 => DataType::Float32,
                SqlDataType::Float64 => DataType::Float64,
                SqlDataType::Utf8
                | SqlDataType::Date
                | SqlDataType::Time
                | SqlDataType::Timestamp { .. }
                | SqlDataType::Decimal { .. }
                | SqlDataType::Binary { .. }
                | SqlDataType::Varbinary
                | SqlDataType::Array { .. } => {
                    // Logical types alone do not identify temporal units,
                    // offsets, views or dictionary keys. Check even empty
                    // batches before any declared-column coercion can run.
                    let physical = batches
                        .first()
                        .and_then(|batch| batch.columns().get(index))
                        .ok_or_else(|| blocked(sql, "missing native CTAS physical type"))?
                        .data_type();
                    if batches.iter().any(|batch| {
                        batch.columns().get(index).map(|a| a.data_type()) != Some(physical)
                    }) {
                        return Err(ctas_runtime_failure(
                            sql,
                            "physical schema",
                            "inconsistent native CTAS physical type",
                        ));
                    }
                    if slt_canonical_output_type(physical).as_ref() != Ok(&source.data_type) {
                        return Err(ctas_runtime_failure(
                            sql,
                            "physical schema",
                            "native CTAS physical type differs from logical schema",
                        ));
                    }
                    physical.clone()
                }
                _ => return Err(blocked(sql, "unsupported native CTAS output type")),
            };
            types.push(
                ctas_select_arrow_type(&arrow_type)
                    .ok_or_else(|| blocked(sql, "unsupported native CTAS output type"))?,
            );
            nullable.push(source.nullable);
        }
    }
    let fields = columns
        .iter()
        .zip(&types)
        .zip(&nullable)
        .map(|((name, kind), nullable)| Field::new(name, kind.arrow_type(), *nullable))
        .collect::<Vec<_>>();
    let output_schema = Arc::new(Schema::new(fields));
    let mut converted = Vec::with_capacity(batches.len());
    for batch in batches {
        if batch.num_columns() != types.len() {
            return Err(ctas_runtime_failure(
                sql,
                "physical schema",
                "native CTAS batch width mismatch",
            ));
        }
        let mut arrays = Vec::with_capacity(types.len());
        for (index, ((array, kind), is_nullable)) in batch
            .columns()
            .iter()
            .zip(&types)
            .zip(&nullable)
            .enumerate()
        {
            let target = kind.arrow_type();
            let result = if array.data_type() == &target {
                Arc::clone(array)
            } else if matches!(array.data_type(), DataType::FixedSizeBinary(_))
                || matches!(target, DataType::FixedSizeBinary(_))
            {
                return Err(blocked(sql, "unsupported fixed-width binary CTAS coercion"));
            } else {
                if !arrow::compute::can_cast_types(array.data_type(), &target) {
                    return Err(blocked(sql, "unsupported explicit CTAS cast"));
                }
                let options = arrow::compute::CastOptions {
                    safe: false,
                    ..Default::default()
                };
                arrow::compute::cast_with_options(array.as_ref(), &target, &options)
                    .map_err(|error| blocked(sql, &format!("explicit CTAS cast failed: {error}")))?
            };
            if !is_nullable && result.null_count() != 0 {
                return Err(blocked(
                    sql,
                    &format!("explicit CTAS NOT NULL column {index} contains NULL"),
                ));
            }
            arrays.push(result);
        }
        converted.push(
            RecordBatch::try_new(output_schema.clone(), arrays)
                .map_err(|error| blocked(sql, &format!("explicit CTAS batch: {error}")))?,
        );
    }
    let rows = decode_slt_rows(&converted, RowPurpose::Constant)
        .map_err(|error| blocked(sql, &format!("explicit CTAS rows: {error}")))?;
    Ok((columns, types, nullable, rows))
}

fn configure_scalar_identity(
    identity: &mut StandingProgramIdentity,
    session_time_zone: Option<&str>,
) {
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::scalar_planner_identity;
    identity.checkpoint_codec_identity =
        velorix_core::view_plan::DATAFUSION_SCALAR_STATE_CODEC_V1.to_string();
    identity.planner_identity = scalar_planner_identity(session_time_zone);
    identity.builtin_runtime_identities = vec![BuiltinRuntimeIdentity {
        name: "datafusion-stateless-physical-expr".to_string(),
        version: "56.0.0".to_string(),
    }];
}

async fn table_backed_ctas_runtime(
    sql: &str,
    tables: &[&SltTable],
    session_time_zone: Option<&str>,
) -> Result<(SltSourceRuntime, Vec<RelationInputBatch>), DynError> {
    if let Some(zone) = session_time_zone {
        if bound_timestamp_call(sql)? {
            return zoned_ctas_runtime(sql, tables, zone).await;
        }
    }
    // Bound CTAS with decimal parsing enabled is rejected at CREATE time.
    table_backed_runtime_tracked(
        sql,
        tables,
        session_time_zone,
        false,
        &NativeAttempts::default(),
    )
    .await
}

async fn zoned_ctas_runtime(
    sql: &str,
    tables: &[&SltTable],
    zone: &str,
) -> Result<(SltSourceRuntime, Vec<RelationInputBatch>), DynError> {
    let (catalogs, inputs) = bound_runtime_inputs(tables)?;
    let view_id = format!("slt_ctas_{}", stable_bytes_hash(sql.as_bytes()));
    let (schema, plan) =
        plan_zoned_bound_timestamp(sql, &catalogs, &inputs, &view_id, zone).await?;
    instantiate_bound_runtime(sql, tables, catalogs, inputs, schema, plan)
}

// CTAS and expected errors both need the product to infer the schema without
// consulting an oracle, including when core inference defers to DataFusion.
async fn table_backed_runtime_tracked(
    sql: &str,
    tables: &[&SltTable],
    session_time_zone: Option<&str>,
    decimal_literals: bool,
    attempts: &NativeAttempts,
) -> Result<(SltSourceRuntime, Vec<RelationInputBatch>), DynError> {
    let (catalogs, input_schemas) = bound_runtime_inputs(tables)?;
    let view_id = format!("slt_ctas_{}", stable_bytes_hash(sql.as_bytes()));
    attempts.admission();
    let (schema, plan) =
        match velorix_core::view_plan::generic_dag::infer_generic_dag_output_columns(sql, &catalogs)
        {
            Ok(output_columns) => {
                let schema = RelationSchema {
                    relation_id: view_id.clone(),
                    relation_name: "slt_ctas_output".into(),
                    relation_version: "v1".into(),
                    schema_fingerprint: stable_bytes_hash(&serde_json::to_vec(&output_columns)?),
                    columns: output_columns,
                    primary_key: Vec::new(),
                };
                let plan = lower_supported_sql_to_logical_plan(sql, &catalogs, &schema)
                    .map_err(|error| format!("ADMISSION_REJECT: {error}"))?;
                (schema, plan)
            }
            Err(error) if needs_bound_dag(sql, &catalogs)? => {
                if session_time_zone.is_some() || decimal_literals {
                    return Err(format!("ADMISSION_REJECT: {error}").into());
                }
                plan_bound_dag(sql, &catalogs, &view_id, error).await?
            }
            Err(error) if catalogs.len() == 1 => {
                use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_scalar_view;
                let planned = try_plan_datafusion_scalar_view(
                    sql,
                    &catalogs[0],
                    &view_id,
                    session_time_zone,
                    RuntimeResourceLimits::default(),
                )
                .await
                .map_err(|e| format!("ADMISSION_REJECT: {e}"))?
                .ok_or_else(|| format!("ADMISSION_REJECT: {error}"))?;
                let schema = planned.output_schema;
                let plan = velorix_core::view_plan::build_datafusion_scalar_logical_plan(
                    sql,
                    &input_schemas[0],
                    &schema,
                    planned.backend_id,
                    planned.projection_sql,
                    planned.filter_sql,
                    planned.session_time_zone,
                )
                .map_err(|e| format!("ADMISSION_REJECT: {e}"))?;
                (schema, plan)
            }
            Err(e) => return Err(format!("ADMISSION_REJECT: {e}").into()),
        };
    instantiate_bound_runtime(sql, tables, catalogs, input_schemas, schema, plan)
}

fn instantiate_bound_runtime(
    sql: &str,
    tables: &[&SltTable],
    catalogs: Vec<VelorixRelationCatalogV1>,
    input_schemas: Vec<RelationSchema>,
    schema: RelationSchema,
    plan: VelorixLogicalViewPlanV1,
) -> Result<(SltSourceRuntime, Vec<RelationInputBatch>), DynError> {
    let output_schemas = std::slice::from_ref(&schema);
    let mut identity = standing_identity(sql, &schema.relation_id);
    identity.input_catalog_hash = stable_bytes_hash(&serde_json::to_vec(&catalogs)?);
    identity.output_schema_hash = stable_bytes_hash(&serde_json::to_vec(output_schemas)?);

    if let VelorixLogicalViewExecutionV1::DataFusionScalar {
        session_time_zone, ..
    } = &plan.execution
    {
        identity.input_catalog_hash = catalogs[0].schema_fingerprint.to_string();
        configure_scalar_identity(&mut identity, session_time_zone.as_deref());
    } else if matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::NativeDag { .. }
    ) {
        identity.input_catalog_hash = if catalogs.len() == 1 {
            catalogs[0].schema_fingerprint.to_string()
        } else {
            stable_bytes_hash(&serde_json::to_vec(&input_schemas)?)
        };
        identity.checkpoint_codec_identity = "velorix-materialized-view-state-v1".into();
    }
    let runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        &catalogs,
        plan,
        &input_schemas,
        output_schemas,
    )
    .map_err(|error| format!("RUNTIME_SETUP: {error}"))?;
    let ingest = tables
        .iter()
        .zip(&catalogs)
        .enumerate()
        .map(|(index, (table, catalog))| RelationInputBatch {
            encoding: RelationInputEncodingV1::SourceRelationV1,
            relation_id: catalog.relation_schema.relation_id.clone(),
            relation_version: catalog.relation_schema.relation_version.clone(),
            stream_id: format!("slt-ctas-input-{index}"),
            partition_id: 0,
            schema_fingerprint: catalog.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: table.rows.len() as u64,
            event_time_watermark: None,
            batches: vec![slt_source_batch(table)],
        })
        .collect();
    Ok(((identity, schema, runtime), ingest))
}

async fn adapt_blocks_with_native_ctas(blocks: &[SlTBlock]) -> Result<AdaptedCase, AdapterBlocked> {
    adapt_blocks_with_generated_tables(blocks, BTreeMap::new(), &BTreeMap::new(), &[]).await
}

// In a constant CTAS projection, arrow_cast(x, 'Decimal128(p,s)') and
// CAST(x AS DECIMAL(p,s)) specify the same Arrow target. Only lower aliased
// literals: the spelling of an unnamed expression is its column name. The
// product still plans and executes the projection; the oracle gets the
// original CREATE, never this SQL or its result.
fn native_decimal_ctas_projection(sql: &str) -> Option<String> {
    use datafusion::sql::sqlparser::ast::{DataType as SqlType, ExactNumberInfo};

    if !sql.contains("Decimal128(") {
        return None;
    }
    let Statement::Query(mut query) = parse_one(sql).ok()? else {
        return None;
    };
    let SetExpr::Select(select) = query.body.as_mut() else {
        return None;
    };
    if query.with.is_some() || !select.from.is_empty() {
        return None;
    }
    let mut changed = false;
    for item in &mut select.projection {
        let SelectItem::ExprWithAlias { expr, .. } = item else {
            return None;
        };
        if !safe_ctas_constant(expr) {
            return None;
        }
        let Some((input, name)) = ctas_arrow_cast_args(expr) else {
            continue;
        };
        let Some((precision, scale)) = ctas_decimal_arrow_type(name) else {
            continue;
        };
        if !ctas_literal(input) {
            continue;
        }
        *expr = Expr::Cast {
            kind: CastKind::Cast,
            expr: Box::new(input.clone()),
            data_type: SqlType::Decimal(ExactNumberInfo::PrecisionAndScale(
                precision.into(),
                scale.into(),
            )),
            format: None,
        };
        changed = true;
    }
    changed.then(|| query.to_string())
}

// Only the input bag is staged. Keep the projection and predicate in the
// product planner, and never register the private input in the fixture or
// the oracle. The latter still sees the original CREATE ... SELECT.
#[derive(Debug)]
struct InlineCtasValues {
    bound: String,
    table: SltTable,
    proof: Option<String>,
}

fn inline_ctas_values(
    sql: &str,
    zone: Option<&str>,
    prior_setup: &[String],
) -> Result<Option<InlineCtasValues>, AdapterBlocked> {
    use datafusion::sql::sqlparser::ast::TableFactor;

    let Statement::Query(mut query) = parse_one(sql)? else {
        return Ok(None);
    };
    let dependencies = slt_source_dependencies::source_dependencies(&query);
    if query.with.is_some() || !matches!(dependencies, Ok(names) if names.is_empty()) {
        return Ok(None);
    }
    let SetExpr::Select(select) = query.body.as_mut() else {
        return Ok(None);
    };
    let [from] = select.from.as_mut_slice() else {
        return Ok(None);
    };
    let TableFactor::Derived {
        lateral: false,
        subquery,
        alias,
        sample: None,
    } = &from.relation
    else {
        return Ok(None);
    };
    if !from.joins.is_empty() || !bare_values_query(subquery) {
        return Ok(None);
    }
    if decimal_literal_mode(prior_setup).map_err(|e| blocked(sql, &e.to_string()))? {
        return Err(blocked(sql, "inline VALUES requires default decimal mode"));
    }
    let width = values_width(&subquery.body, sql)?;
    let mut columns = (1..=width)
        .map(|i| format!("column{i}"))
        .collect::<Vec<_>>();
    let mut alias = alias.clone();
    if let Some(alias) = &mut alias {
        if alias.at.is_some() || alias.name.quote_style.is_some() {
            return Ok(None);
        }
        if !alias.columns.is_empty() {
            let mut seen = BTreeSet::new();
            if alias.columns.len() != width {
                return Err(blocked(sql, "inline VALUES alias width mismatch"));
            }
            for (name, column) in columns.iter_mut().zip(alias.columns.drain(..)) {
                *name = column.name.value.to_ascii_lowercase();
                if column.data_type.is_some()
                    || column.name.quote_style.is_some()
                    || !seen.insert(name.clone())
                {
                    return Err(blocked(sql, "unsupported inline VALUES column alias"));
                }
            }
        }
    }
    let (types, nullable, rows) =
        prepare_ctas_values_with_options(&subquery.body, sql, None, zone, false, None)?;
    let table = SltTable {
        name: "slt_inline_values".into(),
        columns,
        types,
        nullable,
        rows,
        external: false,
    };
    // The CTAS projection can prune an input column. Check the entire
    // validated VALUES factor, including aliases, before binding that private
    // input. This probe never replaces the original CTAS or the final query.
    let proof = table
        .types
        .iter()
        .any(nested_values_type)
        .then(|| format!("SELECT * FROM {}", from.relation));
    let Statement::Query(template) = parse_one("SELECT * FROM slt_inline_values")? else {
        unreachable!()
    };
    let mut relation = template.body.as_select().unwrap().from[0].relation.clone();
    let TableFactor::Table { alias: target, .. } = &mut relation else {
        unreachable!()
    };
    *target = alias;
    from.relation = relation;
    let bound = query.to_string();
    required_slt_tables(&bound, std::slice::from_ref(&table))?;
    Ok(Some(InlineCtasValues {
        bound,
        table,
        proof,
    }))
}

fn validate_native_ctas_output(
    sql: &str,
    schema: &RelationSchema,
    batches: &[RecordBatch],
) -> Result<(), AdapterBlocked> {
    for batch in batches {
        validate_slt_physical_schema(schema, batch.schema().as_ref())
            .map_err(|error| ctas_runtime_failure(sql, "physical schema", error))?;
    }
    let rows =
        read_slt_rows(batches).map_err(|error| ctas_runtime_failure(sql, "output rows", error))?;
    validate_source_free_nullability(
        &rows,
        schema.columns.iter().map(|c| c.nullable),
        "native CTAS",
    )
    .map_err(|error| ctas_runtime_failure(sql, "nullability", error))
}

async fn adapt_blocks_with_generated_tables(
    blocks: &[SlTBlock],
    mut prepared: BTreeMap<String, SltTable>,
    original_loads: &BTreeMap<String, [&str; 2]>,
    ordered_setup: &[String],
) -> Result<AdaptedCase, AdapterBlocked> {
    use datafusion::sql::sqlparser::ast::Spanned;
    let bindings = datafusion_fixture_policy::FileBindings::from_environment();
    for (block_index, block) in blocks.iter().enumerate() {
        let SlTBlock::Statement { header, sql } = block else {
            continue;
        };
        if header != "statement ok" || is_external_setup(sql) {
            continue;
        }
        let (create, inner) = if let Some((name, inner)) = select_into_source(sql)? {
            use datafusion::sql::sqlparser::ast::{
                helpers::stmt_create_table::CreateTableBuilder, Ident, ObjectName,
            };
            let target = ObjectName::from(vec![Ident::new(&name)]);
            (CreateTableBuilder::new(target).build(), inner)
        } else {
            let Statement::CreateTable(create) = parse_one(sql)? else {
                continue;
            };
            let Some(query) = create.query.as_deref() else {
                continue;
            };
            if matches!(query.body.as_ref(), SetExpr::Values(_)) {
                // Only this pass may stage a local VALUES generation.
                if prepared.contains_key(sql) {
                    return Err(blocked(sql, "duplicate or preseeded CTAS VALUES"));
                }
                let settings = ctas_settings_before(&mut ordered_setup.iter(), sql)?;
                if !settings.decimal_enabled()
                    && !values_need_oracle_check(&query.body)
                    && !declares_list(&create)
                    && !create
                        .columns
                        .iter()
                        .any(|c| declared_zoned_timestamp(&c.data_type))
                {
                    continue;
                }
                if !ordinary_create_shape_supported(&create) {
                    return Err(blocked(sql, "unsupported session CTAS VALUES shape"));
                }
                let layouts = staged_list_layouts(&query.body, sql)?;
                let table =
                    prepare_values_table_with_layouts(&create, sql, &settings, Some(&layouts))?;
                if layouts.is_empty() {
                    verify_session_values(sql, &settings, &table).await?;
                } else {
                    verify_values_with_layouts(sql, &settings, &table, None, &layouts).await?;
                }
                prepared.insert(sql.clone(), table);
                continue;
            }
            if !matches!(query.body.as_ref(), SetExpr::Select(_)) {
                continue;
            }
            if !ordinary_create_shape_supported(&create) {
                return Err(blocked(
                    sql,
                    "unsupported ordinary CREATE TABLE shape outside the modeled subset",
                ));
            }
            let start = query.span().start;
            let line = usize::try_from(start.line)
                .map_err(|_| blocked(sql, "invalid CTAS query location"))?;
            let column = usize::try_from(start.column)
                .map_err(|_| blocked(sql, "invalid CTAS query location"))?;
            if line == 0 || column == 0 {
                return Err(blocked(sql, "missing CTAS query location"));
            }
            let mut offset = 0usize;
            let mut found = None;
            for (index, text) in sql.split_inclusive('\n').enumerate() {
                if index + 1 == line {
                    found = text
                        .char_indices()
                        .nth(column - 1)
                        .map(|(position, _)| offset + position);
                    break;
                }
                offset += text.len();
            }
            let start = found.ok_or_else(|| blocked(sql, "invalid CTAS query location"))?;
            let inner = sql[start..].to_string();
            (create, inner)
        };
        // Bind at CREATE (or the original INSERT SELECT), never at the final
        // query. Decimal parsing and the time zone both affect the result.
        let original = original_loads.get(sql).map_or(sql.as_str(), |pair| pair[1]);
        let settings = ctas_settings_before(&mut ordered_setup.iter(), original)?;
        let zone = settings.zone.as_ref().and_then(|setting| setting.zone);
        let decimal = settings.decimal_enabled();
        let mut prefix_case: Option<AdaptedCase> = None;
        let projection = native_decimal_ctas_projection(&inner);
        let source_free = source_free_runtime_with_options(
            projection.as_deref().unwrap_or(&inner),
            decimal,
            zone,
        )
        .map(|p| p.runtime);
        let inline = match &source_free {
            // No bound/table planner below accepts the decimal parser option.
            // Do not retry an unsupported projection under default settings.
            Err(error) if decimal => return Err(ctas_creation_error(sql, &error.to_string())),
            Err(error) if error.to_string().starts_with("ADMISSION_REJECT:") => {
                let before = ordered_setup
                    .iter()
                    .position(|item| item == original)
                    .unwrap_or(ordered_setup.len());
                inline_ctas_values(&inner, zone, &ordered_setup[..before])
                    .map_err(|e| blocked(sql, &e.reason))?
            }
            _ => None,
        };
        let inline_values = inline.is_some();
        let ((identity, schema, mut runtime), ingest) = match (source_free, inline) {
            (Ok(source_free), _) => (source_free, Vec::new()),
            (
                Err(_),
                Some(InlineCtasValues {
                    bound,
                    table,
                    proof,
                }),
            ) => {
                if let Some(probe) = proof {
                    verify_values_probe(sql, &settings, &table, Some(&probe)).await?;
                }
                // A zone can affect nested casts as well as timestamp calls.
                let tables = [&table];
                match zone {
                    Some(zone) => zoned_ctas_runtime(&bound, &tables, zone).await,
                    None => table_backed_ctas_runtime(&bound, &tables, None).await,
                }
                .map_err(|err| ctas_creation_error(sql, &err.to_string()))?
            }
            (Err(error), None) => {
                let msg = error.to_string();
                let maybe_prefix = if msg.starts_with("ADMISSION_REJECT:")
                    && (msg
                        .contains("generic DAG source must match exactly one registered relation")
                        || msg.contains("session type timezone requires a source-free SELECT"))
                    && block_index > 0
                {
                    let mut prefix_blocks = blocks[..block_index].to_vec();
                    prefix_blocks.push(SlTBlock::Query {
                        header: "query I".into(),
                        sql: "SELECT 1".into(),
                        expected: Vec::new(),
                    });
                    adapt_blocks_with_prepared_ctas(&prefix_blocks, bindings.as_ref(), &prepared)
                        .ok()
                } else {
                    None
                };
                if let Some(prefix) = maybe_prefix {
                    let req = required_slt_tables(&inner, &prefix.tables)
                        .map_err(|err| blocked(sql, &err.reason))?;
                    if !req.is_empty() {
                        let result = table_backed_ctas_runtime(&inner, &req, zone)
                            .await
                            .map_err(|err| ctas_creation_error(sql, &err.to_string()))?;
                        prefix_case = Some(prefix);
                        result
                    } else {
                        return Err(ctas_creation_error(sql, &msg));
                    }
                } else {
                    return Err(ctas_creation_error(sql, &msg));
                }
            }
        };
        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("slt-ctas-epoch-1").unwrap(),
                ingest,
            )
            .map_err(|error| ctas_runtime_failure(sql, "initialization", error))?;
        let page = runtime
            .materialized_view_page(
                ScopedViewId {
                    tenant_id: identity.tenant_id.clone(),
                    program_id: identity.program_id.clone(),
                    view_id: identity.view_ids[0].clone(),
                },
                SnapshotPageRequest {
                    committed_epoch: Some(1),
                    page_token: None,
                    max_rows: None,
                },
            )
            .map_err(|error| ctas_runtime_failure(sql, "snapshot", error))?;
        if page.next_page_token.is_some() {
            return Err(ctas_runtime_failure(
                sql,
                "snapshot",
                "native CTAS output is unexpectedly paginated",
            ));
        }
        validate_native_ctas_output(sql, &schema, &page.batches)?;
        let (columns, mut types, nullable, rows) =
            bind_ctas_declared_batches(sql, &create, &schema, page.batches)?;
        // SQL strings have a logical type, but CTAS re-registration also needs the
        // physical layout of the original SELECT. Infer it without executing a query.
        // Inline VALUES has no prefix tables. Analyze the original SELECT, not
        // the private input rewrite, even when the snapshot has no rows.
        if create.columns.is_empty() && (inline_values || prefix_case.is_some()) {
            let planner = SessionContext::new();
            for setting in settings.replay() {
                planner
                    .sql(setting)
                    .await
                    .map_err(|e| blocked(sql, &format!("CTAS planner setting: {e}")))?
                    .collect()
                    .await
                    .map_err(|e| blocked(sql, &format!("CTAS planner setting: {e}")))?;
            }
            for table in prefix_case.iter().flat_map(|prefix| &prefix.tables) {
                let empty = RecordBatch::new_empty(slt_source_schema(table));
                planner
                    .register_batch(&table.name, empty)
                    .map_err(|e| blocked(sql, &e.to_string()))?;
            }
            let state = planner.state();
            let plan = state
                .create_logical_plan(&inner)
                .await
                .map_err(|e| blocked(sql, &e.to_string()))?;
            let plan = state
                .analyzer()
                .execute_and_check(plan, state.config_options().as_ref(), |_, _| {})
                .map_err(|e| blocked(sql, &e.to_string()))?;
            for (kind, field) in types.iter_mut().zip(plan.schema().fields()) {
                if !matches!(
                    kind,
                    SltColumnType::Text | SltColumnType::TextView | SltColumnType::LargeText
                ) {
                    continue;
                }
                match ctas_arrow_type(field.data_type()) {
                    Some(physical @ SltColumnType::LargeText)
                    | Some(physical @ SltColumnType::TextView)
                    | Some(physical @ SltColumnType::TextDictionary(_)) => *kind = physical,
                    _ => {}
                }
            }
        }
        let oracle = SessionContext::new();
        if let Some(prefix) = &prefix_case {
            for table in &prefix.tables {
                if table.external {
                    oracle
                        .register_batch(&table.name, slt_oracle_source_batch(table))
                        .map_err(|error| {
                            blocked(sql, &format!("oracle CTAS fixture setup: {error}"))
                        })?;
                }
            }
        }
        // A positional load is lowered to a declared CTAS only for the native
        // runtime. CTAS can inherit SELECT nullability, whereas INSERT targets
        // the existing table's declared schema. Replay the original pair for
        // the target and for any such table consumed by later CTAS statements.
        // Consume history in order: identical INSERTs may straddle a SET.
        let mut history = ordered_setup.iter();
        for setup in prefix_case
            .iter()
            .flat_map(|prefix| &prefix.setup_sql)
            .chain(std::iter::once(sql))
        {
            if is_external_setup(setup) {
                continue;
            }
            let single = [setup.as_str()];
            let statements = original_loads
                .get(setup)
                .map_or(single.as_slice(), |pair| pair.as_slice());
            for &statement in statements {
                let settings = ctas_settings_before(&mut history, statement)?;
                for statement in settings.replay().chain(std::iter::once(statement)) {
                    oracle
                        .sql(statement)
                        .await
                        .map_err(|error| blocked(sql, &format!("oracle CTAS setup: {error}")))?
                        .collect()
                        .await
                        .map_err(|error| blocked(sql, &format!("oracle CTAS setup: {error}")))?;
                }
            }
        }
        let name = final_name(&create.name.to_string());
        let frame = oracle
            .table(name.as_str())
            .await
            .map_err(|error| blocked(sql, &format!("oracle CTAS table: {error}")))?;
        let oracle_schema = oracle_query_schema(&frame).map_err(|error| blocked(sql, &error))?;
        if oracle_schema.fields().len() != columns.len()
            || oracle_schema
                .fields()
                .iter()
                .zip(&columns)
                .zip(&types)
                .zip(&nullable)
                .any(|(((field, name), kind), nullable)| {
                    field.name() != name
                        || field.is_nullable() != *nullable
                        || ctas_select_arrow_type(field.data_type()).as_ref() != Some(kind)
                })
        {
            return Err(blocked(sql, &format!(
                "{CTAS_SCHEMA_MISMATCH}: {name} native names={columns:?} types={types:?} nullable={nullable:?}, oracle={:?}",
                oracle_schema.fields()
            )));
        }
        let oracle_batches = frame
            .collect()
            .await
            .map_err(|error| blocked(sql, &format!("oracle CTAS rows: {error}")))?;
        let oracle_rows = decode_slt_rows(&oracle_batches, RowPurpose::Constant)
            .map_err(|error| blocked(sql, &format!("oracle CTAS rows: {error}")))?;
        if !ctas_typed_bags_match(&rows, &oracle_rows) {
            return Err(blocked(
                sql,
                &format!("CTAS_NATIVE_ORACLE_MISMATCH: native={rows:?}, oracle={oracle_rows:?}"),
            ));
        }
        prepared.insert(
            sql.clone(),
            SltTable {
                name,
                columns,
                types,
                nullable,
                rows,
                external: false,
            },
        );
    }
    adapt_blocks_with_prepared_ctas(blocks, bindings.as_ref(), &prepared)
}

#[tokio::test]
async fn table_backed_ctas_uses_native_runtime_and_oracle() {
    let fixture = "statement ok\nCREATE TABLE base (id BIGINT, label TEXT);\n\n\
statement ok\nINSERT INTO base VALUES (1, 'a'), (2, 'b');\n\n\
statement ok\nCREATE TABLE derived AS SELECT id, UPPER(label) AS up FROM base;\n\n\
query IT rowsort\nSELECT id, up FROM derived;\n----\n1 A\n2 B\n";
    let case = adapt_blocks_with_native_ctas(&parse_slt(fixture).unwrap())
        .await
        .expect("table-backed CTAS should prepare via native runtime");
    assert_eq!(case.tables.len(), 2);
    assert_eq!(case.tables[1].name, "derived");
    assert_eq!(case.tables[1].columns, ["id", "up"]);
    assert_eq!(case.tables[1].rows.len(), 2);
}

#[test]
fn binary_slt_round_trip_preserves_layout_bytes_nulls_and_multiplicity() {
    let bytes = SltValue::Binary(vec![0, 0xff, 0x80, 0]);
    let rows = vec![
        vec![bytes.clone()],
        vec![SltValue::Binary(vec![])],
        vec![SltValue::Null],
        vec![SltValue::Binary(vec![0xfe; 32])], // out-of-line BinaryView
        vec![bytes],
    ];
    assert_eq!(rows[0][0].render(), "00ff8000");
    assert_eq!(rows[1][0].render(), "");
    assert_eq!(rows[2][0].render(), "NULL");
    for ty in [
        DataType::Binary,
        DataType::LargeBinary,
        DataType::BinaryView,
    ] {
        let kind = ctas_arrow_type(&ty).unwrap();
        assert_eq!(kind.arrow_type(), ty);
        assert_eq!(slt_output_data_type(&ty).unwrap(), SqlDataType::Varbinary);
        validate_slt_output_types("?", std::slice::from_ref(&ty)).unwrap();
        assert!(validate_slt_output_types("T", std::slice::from_ref(&ty)).is_err());
        let array = slt_values_array(&kind, rows.iter().map(|row| &row[0]));
        assert_eq!(array.data_type(), &ty);
        let batches = [RecordBatch::try_from_iter([("payload", array)]).unwrap()];
        assert_eq!(read_slt_rows(&batches).unwrap(), rows);
        for purpose in [RowPurpose::Constant, RowPurpose::Fixture] {
            assert_eq!(decode_slt_rows(&batches, purpose).unwrap(), rows);
        }
    }
    for wrong in [
        SltValue::Text("00ff8000".into()),
        SltValue::Binary(vec![0, 0xff, 0x81, 0]),
        SltValue::Null,
    ] {
        let mut changed = rows.clone();
        changed[0][0] = wrong;
        assert!(!ctas_typed_bags_match(&rows, &changed));
        assert!(!slt_runtime_rows_match(&rows, &changed));
    }
}

#[test]
fn binary_ctas_values_preserve_hex_and_reject_invalid_or_unsupported_literals() {
    let prepare = |sql: &str| {
        let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
            panic!("expected CTAS")
        };
        prepare_ctas_values(&create.query.unwrap().body, sql, None)
    };
    let (types, _, rows) =
        prepare("CREATE TABLE t AS VALUES (X'FF01'), (X'ABC'), (X'000'), (NULL)").unwrap();
    assert_eq!(types, [SltColumnType::Binary]);
    assert_eq!(
        rows,
        [
            vec![SltValue::Binary(vec![0xff, 1])],
            vec![SltValue::Binary(vec![0x0a, 0xbc])],
            vec![SltValue::Binary(vec![0, 0])],
            vec![SltValue::Null],
        ]
    );
    assert!(prepare("CREATE TABLE t AS VALUES (X'Z')").is_err());
    assert!(
        prepare("CREATE TABLE t AS VALUES (arrow_cast(X'000102', 'FixedSizeBinary(3)'))").is_err()
    );
    assert!(ctas_arrow_type(&DataType::FixedSizeBinary(3)).is_none());
}

#[test]
fn fixed_binary_preserves_width_nulls_and_raw_bytes_without_coercion() {
    for width in [1, 3, 17] {
        let ty = DataType::FixedSizeBinary(width);
        let kind = ctas_select_arrow_type(&ty).unwrap();
        assert_eq!(kind.arrow_type(), ty);
        let length = width as u32;
        assert_eq!(
            slt_catalog_types(&kind).unwrap(),
            (
                VelorixLogicalTypeV1::Binary { length },
                ArrowPhysicalTypeV1::FixedSizeBinary { length }
            )
        );
        assert_eq!(
            slt_output_data_type(&ty).unwrap(),
            SqlDataType::Binary { length }
        );
        validate_slt_output_types("?", std::slice::from_ref(&ty)).unwrap();
        assert!(validate_slt_output_types("T", std::slice::from_ref(&ty)).is_err());
        let bytes = SltValue::Binary(vec![0xff; width as usize]);
        for values in [
            vec![],
            vec![SltValue::Null, SltValue::Null],
            vec![
                SltValue::Null,
                bytes.clone(),
                SltValue::Binary(vec![0; width as usize]),
                bytes,
            ],
        ] {
            let array = slt_values_array(&kind, values.iter());
            assert_eq!(array.data_type(), &ty);
            let batch = RecordBatch::try_from_iter([("payload", array)]).unwrap();
            let expected = values
                .into_iter()
                .map(|value| vec![value])
                .collect::<SltRows>();
            assert_eq!(
                read_slt_rows(std::slice::from_ref(&batch)).unwrap(),
                expected
            );
            assert_eq!(
                decode_slt_rows(&[batch], RowPurpose::Constant).unwrap(),
                expected
            );
        }
    }
    for width in [-1, 0] {
        let ty = DataType::FixedSizeBinary(width);
        assert!(ctas_select_arrow_type(&ty).is_none());
        assert!(slt_output_data_type(&ty).is_err());
        assert_eq!(
            slt_catalog_types(&SltColumnType::FixedSizeBinary(width)),
            Err(ty)
        );
        assert!(fixed_binary_array(width, std::iter::once(&SltValue::Null)).is_err());
    }
    for bad in [
        SltValue::Binary(vec![]),
        SltValue::Binary(vec![1, 2]),
        SltValue::Binary(vec![0, 1, 2, 3]),
        SltValue::Text("000102".into()),
    ] {
        assert!(fixed_binary_array(3, [&SltValue::Null, &bad].into_iter()).is_err());
    }
}

#[test]
fn fixed_binary_ctas_width_layout_and_nullability_errors_remain_failures() {
    let sql = "CREATE TABLE t AS SELECT arrow_cast(column1, 'FixedSizeBinary(3)') AS payload FROM t_source";
    let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
        panic!("expected CTAS")
    };
    let (_, mut schema, _) = source_free_runtime("SELECT 1 AS payload").unwrap();
    schema.columns[0].data_type = SqlDataType::Binary { length: 3 };
    schema.columns[0].nullable = false;
    let empty = |ty| {
        RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
            "payload", ty, false,
        )])))
    };
    let valid = empty(DataType::FixedSizeBinary(3));
    validate_native_ctas_output(sql, &schema, std::slice::from_ref(&valid)).unwrap();
    let declared_sql = "CREATE TABLE t (payload VARCHAR) AS SELECT arrow_cast(column1, 'FixedSizeBinary(3)') FROM t_source";
    let Statement::CreateTable(declared) = parse_one(declared_sql).unwrap() else {
        panic!("expected declared CTAS")
    };
    let error = bind_ctas_declared_batches(declared_sql, &declared, &schema, vec![valid.clone()])
        .unwrap_err();
    assert_eq!(error.reason, "unsupported fixed-width binary CTAS coercion");
    for wrong in [
        DataType::FixedSizeBinary(2),
        DataType::Binary,
        DataType::BinaryView,
    ] {
        let bad = empty(wrong);
        let error =
            validate_native_ctas_output(sql, &schema, std::slice::from_ref(&bad)).unwrap_err();
        assert!(error.reason.starts_with(CTAS_RUNTIME_FAILURE));
        for batches in [vec![bad.clone()], vec![valid.clone(), bad]] {
            let error = bind_ctas_declared_batches(sql, &create, &schema, batches).unwrap_err();
            assert!(error.reason.starts_with(CTAS_RUNTIME_FAILURE));
        }
    }
    let nulls = fixed_binary_array(3, std::iter::once(&SltValue::Null)).unwrap();
    let batch = RecordBatch::try_from_iter([("payload", nulls)]).unwrap();
    let error = validate_native_ctas_output(sql, &schema, &[batch]).unwrap_err();
    assert!(error.reason.starts_with(CTAS_RUNTIME_FAILURE));
    assert!(error.reason.contains("non-nullable column 0 contains NULL"));
    schema.columns[0].data_type = SqlDataType::Varbinary;
    let error = validate_native_ctas_output(sql, &schema, &[valid]).unwrap_err();
    assert!(error.reason.starts_with(CTAS_RUNTIME_FAILURE));
}

#[tokio::test]
async fn fixed_binary_ctas_registers_exact_width_and_executes_bound_scan() {
    // DataFusion 56 binary.slt:89/100/107. The second stage must read the
    // registered CTAS, not the variable-width source or a hex string.
    let fixture = r#"statement ok
CREATE TABLE t_source AS VALUES
  (X'000102', X'000102'),
  (X'003102', X'000102'),
  (NULL,      X'000102'),
  (X'FF0102', X'000102'),
  (X'000102', X'000102');

statement ok
CREATE TABLE t AS SELECT
  arrow_cast(column1, 'FixedSizeBinary(3)') as "column1",
  arrow_cast(column2, 'FixedSizeBinary(3)') as "column2"
FROM t_source;

query ?T
SELECT column1, arrow_typeof(column1) FROM t;
----
000102 FixedSizeBinary(3)
003102 FixedSizeBinary(3)
NULL FixedSizeBinary(3)
ff0102 FixedSizeBinary(3)
000102 FixedSizeBinary(3)
"#;
    let case = adapt_blocks_with_native_ctas(&parse_slt(fixture).unwrap())
        .await
        .unwrap();
    let table = &case.tables[1];
    assert_eq!(table.columns, ["column1", "column2"]);
    assert_eq!(
        table.types,
        [
            SltColumnType::FixedSizeBinary(3),
            SltColumnType::FixedSizeBinary(3)
        ]
    );
    let key = SltValue::Binary(vec![0, 1, 2]);
    let expected = [
        key.clone(),
        SltValue::Binary(vec![0, 0x31, 2]),
        SltValue::Null,
        SltValue::Binary(vec![0xff, 1, 2]),
        key.clone(),
    ]
    .into_iter()
    .map(|value| vec![value, key.clone()])
    .collect::<SltRows>();
    assert!(ctas_typed_bags_match(&table.rows, &expected));
    let batch = slt_oracle_source_batch(table);
    assert!(batch
        .columns()
        .iter()
        .all(|a| a.data_type() == &DataType::FixedSizeBinary(3)));
    assert_eq!(read_slt_rows(&[batch]).unwrap(), table.rows);
    let tables = required_slt_tables(&case.query_sql, &case.tables).unwrap();
    assert_eq!(tables.len(), 1);
    assert_eq!(tables[0].name, "t");
    let catalog = register_slt_relation(tables[0]);
    let input = catalog_input_relation_schema(&catalog).unwrap();
    assert_eq!(input.columns.len(), 2);
    for (index, column) in input.columns.iter().enumerate() {
        let registered = &catalog.relation_schema.columns[index];
        assert_eq!(
            registered.logical_type,
            VelorixLogicalTypeV1::Binary { length: 3 }
        );
        assert_eq!(
            registered.physical_arrow_type,
            ArrowPhysicalTypeV1::FixedSizeBinary { length: 3 }
        );
        assert_eq!(column.data_type, SqlDataType::Binary { length: 3 });
        assert_eq!(column.nullable, table.nullable[index]);
    }
    let native = slt_source_batch(table);
    velorix_core::relation::validate_record_batch_matches_catalog(&catalog, &native).unwrap();
    assert_eq!(native.column(0).null_count(), 1);
    assert_eq!(native.column(1).null_count(), 0);
    let mut wrong = table.clone();
    wrong.rows.clear();
    wrong.types[0] = SltColumnType::FixedSizeBinary(2);
    let wrong_batch = slt_source_batch(&wrong);
    assert!(
        velorix_core::relation::validate_record_batch_matches_catalog(&catalog, &wrong_batch)
            .is_err()
    );
    let actual = execute_case(&case).await.unwrap();
    let typed = expected
        .into_iter()
        .map(|row| vec![row[0].clone(), SltValue::Text("FixedSizeBinary(3)".into())])
        .collect();
    assert!(ctas_typed_bags_match(&actual, &typed));

    // binary.slt:133: the source binds, but comparing two different fixed
    // widths must fail at planning, not at fixture preparation or ingest.
    let sql = "SELECT column1, column1 = arrow_cast(X'0102', 'FixedSizeBinary(2)') FROM t";
    let tables = required_slt_tables(sql, &case.tables).unwrap();
    let Err(error) = table_backed_ctas_runtime(sql, &tables, None).await else {
        panic!("comparison of distinct fixed widths was admitted");
    };
    let reason = error.to_string();
    assert!(reason.starts_with("ADMISSION_REJECT:"), "{reason}");
    assert!(
        reason.contains("Cannot infer common argument type for comparison operation FixedSizeBinary(3) = FixedSizeBinary(2)"),
        "{reason}"
    );
}

#[test]
fn inferred_text_ctas_requires_one_physical_layout_across_all_batches() {
    let sql = "CREATE TABLE t AS SELECT label FROM src";
    let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
        panic!("expected CTAS")
    };
    let (_, mut schema, _) = source_free_runtime("SELECT 1 AS label").unwrap();
    schema.columns[0].data_type = SqlDataType::Utf8;
    let empty =
        |ty| RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new("label", ty, false)])));
    let dictionary = |key| DataType::Dictionary(Box::new(key), Box::new(DataType::Utf8));
    for (first, other) in [
        (DataType::Utf8, DataType::LargeUtf8),
        (DataType::Utf8View, DataType::Utf8),
        (DataType::Utf8, dictionary(DataType::Int32)),
        (dictionary(DataType::Int8), dictionary(DataType::Int32)),
    ] {
        let batches = vec![empty(first.clone()), empty(first.clone())];
        let (_, types, _, rows) =
            bind_ctas_declared_batches(sql, &create, &schema, batches).unwrap();
        assert_eq!(types[0].arrow_type(), first);
        assert!(rows.is_empty());
        let mixed = vec![empty(first), empty(other)];
        let error = bind_ctas_declared_batches(sql, &create, &schema, mixed).unwrap_err();
        assert!(error.reason.starts_with(CTAS_RUNTIME_FAILURE));
        assert!(error
            .reason
            .contains("inconsistent native CTAS physical type"));
    }
    let populated =
        RecordBatch::try_from_iter([("label", Arc::new(StringArray::from(vec!["x"])) as ArrayRef)])
            .unwrap();
    let mixed = vec![populated, empty(DataType::Utf8View)];
    let error = bind_ctas_declared_batches(sql, &create, &schema, mixed).unwrap_err();
    assert!(error.reason.starts_with(CTAS_RUNTIME_FAILURE));
}

#[test]
fn binary_ctas_never_relabels_inconsistent_native_batches() {
    let sql = "CREATE TABLE t AS SELECT arrow_cast('x', 'Binary') AS payload";
    let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
        panic!("expected CTAS")
    };
    let (_, mut schema, _) = source_free_runtime("SELECT 1 AS payload").unwrap();
    schema.columns[0].data_type = SqlDataType::Varbinary;
    let batch = |ty| {
        RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
            "payload", ty, false,
        )])))
    };
    let error = validate_native_ctas_output(sql, &schema, &[batch(DataType::Utf8)]).unwrap_err();
    assert!(error.reason.starts_with(CTAS_RUNTIME_FAILURE));
    let error = bind_ctas_declared_batches(
        sql,
        &create,
        &schema,
        vec![batch(DataType::Binary), batch(DataType::LargeBinary)],
    )
    .unwrap_err();
    assert!(error.reason.starts_with(CTAS_RUNTIME_FAILURE));
    assert!(error
        .reason
        .contains("inconsistent native CTAS physical type"));
}

#[tokio::test]
async fn table_backed_binary_ctas_checks_native_rows_before_catalog_registration() {
    let fixture = "statement ok\nCREATE TABLE t_source AS VALUES ('Foo'), (NULL), (''), ('台灣'), ('Foo');\n\n\
statement ok\nCREATE TABLE t AS SELECT arrow_cast(column1, 'Binary') AS payload FROM t_source;\n\n\
query ?\nSELECT payload FROM t;\n----\n";
    let case = adapt_blocks_with_native_ctas(&parse_slt(fixture).unwrap())
        .await
        .unwrap();
    let table = &case.tables[1];
    let catalog = register_slt_relation(table);
    let column = &catalog.relation_schema.columns[0];
    assert_eq!(column.logical_type, VelorixLogicalTypeV1::Varbinary);
    assert_eq!(column.physical_arrow_type, ArrowPhysicalTypeV1::Binary);
    assert_eq!(
        slt_source_batch(table).column(0).data_type(),
        &DataType::Binary
    );
    let expected = ["Foo", "", "台灣", "Foo"]
        .into_iter()
        .map(|s| vec![SltValue::Binary(s.as_bytes().to_vec())])
        .chain(std::iter::once(vec![SltValue::Null]))
        .collect::<SltRows>();
    assert!(ctas_typed_bags_match(&table.rows, &expected));
    assert_eq!(
        read_slt_rows(&[slt_oracle_source_batch(table)]).unwrap(),
        table.rows
    );
}

#[tokio::test]
async fn binary_slt_mixed_ctas_keeps_large_offsets_until_native_catalog_boundary() {
    // binary.slt:205 setup. A source-free probe lets us inspect the checked
    // CTAS even though V1 cannot yet register its LargeBinary input.
    let fixture =
        "statement ok\nCREATE TABLE t_source AS VALUES ('Foo'), (NULL), ('Bar'), ('FooBar');\n\n\
statement ok\nCREATE TABLE t AS SELECT arrow_cast(column1, 'Binary') AS \"binary\", \
arrow_cast(column1, 'LargeBinary') AS \"largebinary\" FROM t_source;\n\n\
query I\nSELECT 1;\n----\n1\n";
    let case = adapt_blocks_with_native_ctas(&parse_slt(fixture).unwrap())
        .await
        .unwrap();
    let table = &case.tables[1];
    assert_eq!(
        table.types,
        [SltColumnType::Binary, SltColumnType::LargeBinary]
    );
    let batch = slt_oracle_source_batch(table);
    assert_eq!(batch.column(0).data_type(), &DataType::Binary);
    assert_eq!(batch.column(1).data_type(), &DataType::LargeBinary);
    assert_eq!(read_slt_rows(&[batch]).unwrap(), table.rows);
    let error = required_slt_tables("SELECT binary FROM t", &case.tables).unwrap_err();
    assert!(error
        .reason
        .contains("unsupported native catalog physical type LargeBinary"));
    assert!(!ctas_adaptation_failed(&error.reason));
    assert_eq!(
        slt_catalog_types(&SltColumnType::BinaryView),
        Err(DataType::BinaryView)
    );
}

#[tokio::test]
async fn table_backed_ctas_string_slt_probe() {
    let fixture = "statement ok\ncreate table test_source as values\n\
  ('Andrew', 'X', 'datafusion📊🔥', '🔥'),\n\
  (NULL, '%', NULL, NULL);\n\n\
statement ok\ncreate table test_substr_base (\n\
    col1 VARCHAR\n\
) as values ('foo'), ('hello🌏世界'), ('');\n\n\
statement ok\ncreate table test_datetime_base as values\n\
  ('2024-08-09T12:13:14', '2024-08-09', '12:13:14'),\n\
  (NULL, NULL, NULL);\n\n\
statement ok\ncreate table test_basic_operator as\n\
select\n\
    arrow_cast(column1, 'Utf8') as ascii_1,\n\
    arrow_cast(column2, 'Utf8') as ascii_2,\n\
    arrow_cast(column3, 'Utf8') as unicode_1,\n\
    arrow_cast(column4, 'Utf8') as unicode_2\n\
from test_source;\n\n\
statement ok\ncreate table test_substr as\n\
select arrow_cast(col1, 'Utf8') as c1 from test_substr_base;\n\n\
statement ok\ncreate table test_datetime as\n\
select\n\
  arrow_cast(column1, 'Utf8') as ts,\n\
  arrow_cast(column2, 'Utf8') as d,\n\
  arrow_cast(column3, 'Utf8') as t\n\
from test_datetime_base;\n\n\
query TTTT\nSELECT ascii_1, ascii_2, unicode_1, unicode_2 FROM test_basic_operator;\n----\n\
Andrew X datafusion📊🔥 🔥\n";
    let blocks = parse_slt(fixture).unwrap();
    let case = adapt_blocks_with_native_ctas(&blocks)
        .await
        .expect("string.slt table-backed CTAS should prepare");
    assert_eq!(case.tables.len(), 6);
}

#[test]
fn multiple_table_setup_routes_inserts_to_named_tables() {
    let fixture = "statement ok\nCREATE TABLE a (id BIGINT, payload TEXT);\n\n\
statement ok\nCREATE TABLE b (id BIGINT, payload TEXT);\n\n\
statement ok\nINSERT INTO a VALUES (1, 'x'), (1, 'x'), (NULL, 'n');\n\n\
statement ok\nINSERT INTO b VALUES (1, 'y'), (NULL, 'z');\n\n\
query TT rowsort\nSELECT a.payload, b.payload FROM a JOIN b ON a.id = b.id;\n----\nx y\nx y\n";
    let blocks = parse_slt(fixture).unwrap();
    let case = adapt_blocks(&blocks).unwrap();
    assert_eq!(case.tables[0].rows.len(), 3);
    assert_eq!(case.tables[1].rows.len(), 2);
    let mut missing = blocks.clone();
    if let SlTBlock::Statement { sql, .. } = &mut missing[3] {
        *sql = "INSERT INTO missing VALUES (1, 'y')".into();
    }
    assert!(adapt_blocks(&missing)
        .unwrap_err()
        .reason
        .contains("INSERT target has no CREATE TABLE"));
}

#[tokio::test]
async fn keyless_two_table_joins_execute_with_duplicates_and_nulls() {
    let setup = "statement ok\nCREATE TABLE a (id BIGINT, left_payload TEXT);\n\n\
statement ok\nCREATE TABLE b (id BIGINT, right_payload TEXT);\n\n\
statement ok\nINSERT INTO a VALUES (1, 'x'), (1, 'x'), (NULL, 'n'), (2, 'u');\n\n\
statement ok\nINSERT INTO b VALUES (1, 'y'), (1, 'y'), (NULL, 'z');\n\n";
    for (join, expected) in [
        ("JOIN", "x y\nx y\nx y\nx y"),
        ("LEFT JOIN", "n NULL\nu NULL\nx y\nx y\nx y\nx y"),
    ] {
        let fixture = format!(
            "{setup}query TT rowsort\nSELECT a.left_payload, b.right_payload FROM a {join} b ON a.id = b.id;\n----\n{expected}\n"
        );
        let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
        assert!(case.tables.iter().all(|table| {
            register_slt_relation(table)
                .relation_schema
                .primary_key_column_ids
                .is_empty()
        }));
        execute_case(&case)
            .await
            .unwrap_or_else(|error| panic!("{join} native execution failed: {error}"));
    }
}

#[tokio::test]
async fn keyless_left_join_uses_query_order_not_declaration_or_name_order() {
    let fixture = "statement ok\nCREATE TABLE a_right (id BIGINT, right_payload TEXT);\n\n\
statement ok\nCREATE TABLE z_left (id BIGINT, left_payload TEXT);\n\n\
statement ok\nINSERT INTO a_right VALUES (1, 'y'), (1, 'y'), (NULL, 'wrong');\n\n\
statement ok\nINSERT INTO z_left VALUES (1, 'x'), (1, 'x'), (1, NULL), (NULL, 'n'), (2, 'u');\n\n\
query TT rowsort\nSELECT z_left.left_payload, a_right.right_payload FROM z_left LEFT JOIN a_right ON z_left.id = a_right.id;\n----\nNULL y\nNULL y\nn NULL\nu NULL\nx y\nx y\nx y\nx y\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    let tables = required_slt_tables(&case.query_sql, &case.tables).unwrap();
    assert_eq!(
        tables
            .iter()
            .map(|table| table.name.as_str())
            .collect::<Vec<_>>(),
        ["z_left", "a_right"]
    );
    let catalogs = tables
        .iter()
        .map(|table| register_slt_relation(table))
        .collect::<Vec<_>>();
    assert!(catalogs
        .iter()
        .all(|catalog| catalog.relation_schema.primary_key_column_ids.is_empty()));
    let plan = validate_supported_typed_join_project_sql(&case.query_sql, &catalogs)
        .unwrap_or_else(|error| panic!("native admission rejected keyless nullable join: {error}"));
    assert_eq!(plan.left_relation_id, "z_left");
    assert_eq!(plan.right_relation_id, "a_right");
    execute_case(&case)
        .await
        .expect("reverse-order native LEFT JOIN must match DataFusion and the expected bag");
}

#[tokio::test]
async fn typed_right_join_preserves_original_projection_order_and_unmatched_rows() {
    for (projection, types, rows) in [
        (
            "*",
            "ITIT",
            "1 x 1 y\n1 x 1 y\nNULL NULL 2 z\nNULL NULL NULL n",
        ),
        (
            "b.*, a.payload AS label",
            "ITT",
            "1 y x\n1 y x\n2 z NULL\nNULL n NULL",
        ),
        ("a.*", "IT", "1 x\n1 x\nNULL NULL\nNULL NULL"),
    ] {
        let fixture=format!("statement ok\nCREATE TABLE a (id INT, payload TEXT);\n\nstatement ok\nCREATE TABLE b (fk INT, item TEXT);\n\nstatement ok\nINSERT INTO a VALUES (1,'x'),(1,'x'),(NULL,'unused');\n\nstatement ok\nINSERT INTO b VALUES (1,'y'),(2,'z'),(NULL,'n');\n\nquery {types} rowsort\nSELECT {projection} FROM a RIGHT OUTER JOIN b ON a.id = b.fk;\n----\n{rows}\n");
        let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
        execute_case(&case)
            .await
            .unwrap_or_else(|e| panic!("{projection}: {e}"));
    }
}

#[tokio::test]
async fn typed_join_wildcards_preserve_order_nulls_and_duplicate_matches() {
    for (projection, types, rows) in [
        ("*", "ITIT", "1 x 1 y\n1 x 1 y\nNULL n NULL NULL"),
        (
            "b.*, a.payload AS label",
            "ITT",
            "1 y x\n1 y x\nNULL NULL n",
        ),
        ("a.*", "IT", "1 x\n1 x\nNULL n"),
    ] {
        let fixture=format!("statement ok\nCREATE TABLE a (id INT, payload TEXT);\n\nstatement ok\nCREATE TABLE b (fk INT, item TEXT);\n\nstatement ok\nINSERT INTO a VALUES (1,'x'),(NULL,'n');\n\nstatement ok\nINSERT INTO b VALUES (1,'y'),(1,'y'),(NULL,'z');\n\nquery {types} rowsort\nSELECT {projection} FROM a LEFT JOIN b ON a.id = b.fk;\n----\n{rows}\n");
        let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
        execute_case(&case)
            .await
            .unwrap_or_else(|e| panic!("{projection}: {e}"));
    }
}

#[tokio::test]
async fn keyless_left_join_accepts_an_empty_right_input() {
    let fixture = "statement ok\nCREATE TABLE a (id BIGINT, left_payload TEXT);\n\n\
statement ok\nCREATE TABLE b (id BIGINT, right_payload TEXT);\n\n\
statement ok\nINSERT INTO a VALUES (1, 'x');\n\n\
query TT rowsort\nSELECT a.left_payload, b.right_payload FROM a LEFT JOIN b ON a.id = b.id;\n----\nx NULL\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert!(case.tables[1].rows.is_empty());
    execute_case(&case)
        .await
        .expect("empty input must be sent through native execution");
}

fn adapt_blocks_with_bindings(
    blocks: &[SlTBlock],
    bindings: Option<&datafusion_fixture_policy::FileBindings>,
) -> Result<AdaptedCase, AdapterBlocked> {
    adapt_blocks_with_prepared_ctas(blocks, bindings, &BTreeMap::new())
}

fn adapt_blocks_with_prepared_ctas(
    blocks: &[SlTBlock],
    bindings: Option<&datafusion_fixture_policy::FileBindings>,
    prepared: &BTreeMap<String, SltTable>,
) -> Result<AdaptedCase, AdapterBlocked> {
    let mut tables: Vec<SltTable> = Vec::new();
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
                if is_external_setup(sql) {
                    let table = if let Some(table) = prepared.get(sql).filter(|t| t.external) {
                        table.clone()
                    } else {
                        let bindings =
                            bindings.ok_or_else(|| blocked(sql, "fixture root not configured"))?;
                        load_external_table(sql, bindings)?
                    };
                    if tables
                        .iter()
                        .any(|existing| existing.name.eq_ignore_ascii_case(&table.name))
                    {
                        return Err(blocked(sql, "duplicate source table"));
                    }
                    tables.push(table);
                    setup_sql.push(sql.clone());
                    continue;
                }
                if let Some((name, _)) = select_into_source(sql)? {
                    if tables
                        .iter()
                        .any(|table| table.name.eq_ignore_ascii_case(&name))
                    {
                        return Err(blocked(sql, "duplicate source table"));
                    }
                    let table = prepared.get(sql).ok_or_else(|| {
                        blocked(sql, "SELECT INTO requires staged native preparation")
                    })?;
                    tables.push(table.clone());
                    setup_sql.push(sql.clone());
                    continue;
                }
                let statement = parse_one(sql)?;
                match statement {
                    Statement::CreateTable(create) => {
                        if !ordinary_create_shape_supported(&create) {
                            return Err(blocked(
                                sql,
                                "unsupported ordinary CREATE TABLE shape outside the modeled subset",
                            ));
                        }
                        let name = final_name(&create.name.to_string());
                        if tables
                            .iter()
                            .any(|existing| existing.name.eq_ignore_ascii_case(&name))
                        {
                            return Err(blocked(sql, "duplicate source table"));
                        }
                        if create
                            .query
                            .as_deref()
                            .is_some_and(|query| matches!(query.body.as_ref(), SetExpr::Select(_)))
                        {
                            let table = prepared.get(sql).ok_or_else(|| {
                                blocked(
                                    sql,
                                    "source-free CTAS SELECT requires staged native preparation",
                                )
                            })?;
                            tables.push(table.clone());
                            setup_sql.push(sql.clone());
                            continue;
                        }
                        if create.query.is_some() {
                            let table = match prepared.get(sql).filter(|table| !table.external) {
                                Some(table) => table.clone(),
                                None => prepare_ctas_values_table(
                                    &create,
                                    sql,
                                    &CtasSettings::default(),
                                )?,
                            };
                            tables.push(table);
                            setup_sql.push(sql.clone());
                            continue;
                        }
                        if create.columns.is_empty() {
                            return Err(blocked(sql, "CREATE TABLE needs supported columns"));
                        }
                        let definitions = create
                            .columns
                            .iter()
                            .map(|column| {
                                let column_type =
                                    literal_table_declared_type(&column.data_type.to_string())
                                        .ok_or_else(|| {
                                            blocked(sql, "unsupported declared column type")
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
                        tables.push(SltTable {
                            name,
                            columns,
                            types,
                            nullable,
                            rows: Vec::new(),
                            external: false,
                        });
                        setup_sql.push(sql.clone());
                    }
                    Statement::Insert(ref insert) => {
                        let query = modeled_insert_source(&statement)
                            .filter(|query| bare_values_query(query))
                            .ok_or_else(|| {
                                blocked(sql, "only plain INSERT INTO ... VALUES is supported")
                            })?;
                        let target = final_name(&insert.table.to_string());
                        let Some(current) = tables
                            .iter_mut()
                            .find(|table| table.name.eq_ignore_ascii_case(&target))
                        else {
                            return Err(blocked(sql, "INSERT target has no CREATE TABLE"));
                        };
                        if current.external {
                            return Err(blocked(sql, "INSERT after external setup is unsupported"));
                        }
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
                            .map(|position| current.types[*position].clone())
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
                    &tables,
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
                    &tables,
                    header,
                    sql,
                    expected.clone(),
                    raw_expected.clone(),
                )?);
            }
        }
    }
    for table in &tables {
        if table
            .rows
            .iter()
            .any(|row| row.len() != table.columns.len())
        {
            return Err(blocked("", "source VALUES width differs from table"));
        }
    }
    let (query_sql, expected, expected_raw, expected_types, sort_mode) =
        query.ok_or_else(|| blocked("", "fixture has no supported SELECT"))?;
    Ok(AdaptedCase {
        tables,
        setup_sql,
        query_sql,
        expected,
        expected_raw,
        expected_types,
        sort_mode,
    })
}

fn adapt_query_block(
    tables: &[SltTable],
    header: &str,
    sql: &str,
    expected: SltRows,
    raw_expected: Vec<String>,
) -> Result<(String, SltRows, Vec<String>, String, QuerySortMode), AdapterBlocked> {
    let type_code = header.split_whitespace().nth(1).unwrap_or_default();
    if type_code.is_empty()
        || !type_code
            .chars()
            .all(|kind| matches!(kind, '?' | 'B' | 'D' | 'I' | 'P' | 'T' | 'R'))
    {
        return Err(blocked(
            sql,
            "only Any, Boolean, date, integer, timestamp, text, and real SQLLogicTest output types are supported",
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
                    ('?', _)
                        | ('I', SltValue::Integer(_) | SltValue::Unsigned(_))
                        | ('T', SltValue::Text(_))
                        | ('B', SltValue::Boolean(_))
                        | ('D' | 'P', SltValue::Text(_))
                        | ('R', SltValue::Float32(_) | SltValue::Float64(_))
                )
        })
    }) {
        return Err(blocked(
            sql,
            "expected cell value does not match its SQLLogicTest type code",
        ));
    }
    let sort_mode = parse_sort_mode(header, sql)?;
    required_slt_tables(sql, tables)?;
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
        Some(label) if label.starts_with("label-") => Ok(QuerySortMode::NoSort),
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

// Only the target, optional column list and source are modeled. Check the
// entire INSERT before either consuming VALUES or lowering an initial SELECT.
fn modeled_insert_source(statement: &Statement) -> Option<&datafusion::sql::sqlparser::ast::Query> {
    let Statement::Insert(insert) = statement else {
        return None;
    };
    let datafusion::sql::sqlparser::ast::TableObject::TableName(name) = &insert.table else {
        return None;
    };
    let name = name.to_string();
    if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return None;
    }
    let Statement::Insert(mut modeled) = parse_one("INSERT INTO t VALUES (0)").ok()? else {
        return None;
    };
    modeled.table = insert.table.clone();
    modeled.columns = insert.columns.clone();
    modeled.source = insert.source.clone();
    if &modeled != insert {
        return None;
    }
    insert.source.as_deref()
}

fn bare_values_query(query: &datafusion::sql::sqlparser::ast::Query) -> bool {
    use datafusion::sql::sqlparser::ast::SetExpr;

    matches!(query.body.as_ref(), SetExpr::Values(_))
        && query.with.is_none()
        && query.order_by.is_none()
        && query.limit_clause.is_none()
        && query.fetch.is_none()
        && query.locks.is_empty()
        && query.for_clause.is_none()
        && query.settings.is_none()
        && query.format_clause.is_none()
        && query.pipe_operators.is_empty()
}

fn declared_literal_values_limit_zero(
    create: &datafusion::sql::sqlparser::ast::CreateTable,
) -> bool {
    use datafusion::sql::sqlparser::ast::LimitClause;

    let Some(query) = create.query.as_deref() else {
        return false;
    };
    let Some(LimitClause::LimitOffset {
        limit: Some(Expr::Value(limit)),
        offset: None,
        limit_by,
    }) = &query.limit_clause
    else {
        return false;
    };
    let SetExpr::Values(values) = query.body.as_ref() else {
        return false;
    };
    if create.columns.is_empty()
        || !limit_by.is_empty()
        || !matches!(&limit.value, SqlValue::Number(n, false) if n == "0")
        || !ctas_values_are_literals(&query.body)
        // Expr::Value also represents placeholders, which are not constants.
        || !values
            .rows
            .iter()
            .flat_map(|row| row.iter())
            .all(safe_ctas_constant)
    {
        return false;
    }
    // Only this CTAS form may remove a limit for the shape check. Keep the
    // original SQL for the oracle and the bare VALUES guard shared by INSERT.
    let mut body = query.clone();
    body.limit_clause = None;
    let mut names = BTreeSet::new();
    bare_values_query(&body)
        && create.columns.iter().all(|column| {
            column.name.quote_style.is_none()
                && names.insert(column.name.value.to_ascii_lowercase())
                && column.options.iter().all(|option| option.name.is_none())
        })
}

fn ordinary_create_shape_supported(create: &datafusion::sql::sqlparser::ast::CreateTable) -> bool {
    use datafusion::sql::sqlparser::ast::{
        helpers::stmt_create_table::CreateTableBuilder, ColumnOption,
    };

    // Builder equality admits only modeled fields and fails closed as the AST grows.
    let modeled = CreateTableBuilder::new(create.name.clone())
        .columns(create.columns.clone())
        .query(create.query.clone());
    if CreateTableBuilder::from(create.clone()) != modeled {
        return false;
    }

    let values_ctas = create.query.as_deref().is_some_and(bare_values_query)
        || declared_literal_values_limit_zero(create);
    let name = create.name.to_string();
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        && (create.query.is_some() || !create.columns.is_empty())
        && create
            .query
            .as_deref()
            .is_none_or(|query| values_ctas || matches!(query.body.as_ref(), SetExpr::Select(_)))
        && create.columns.iter().all(|column| {
            let name = column.data_type.to_string();
            let supported = if values_ctas || create.query.is_none() {
                literal_table_declared_type(&name).is_some()
                    || (create.query.as_deref().is_some_and(bare_values_query)
                        && declared_zoned_timestamp(&column.data_type))
            } else {
                declared_table_type(&name).is_some()
            };
            if !supported {
                return false;
            }
            let mut nullability_seen = false;
            column.options.iter().all(|option| match &option.option {
                ColumnOption::Null | ColumnOption::NotNull if !nullability_seen => {
                    nullability_seen = true;
                    true
                }
                _ => false,
            })
        })
}

#[test]
fn ordinary_create_shape_guard_checks_parser_and_adapter_acceptance() {
    use datafusion::sql::sqlparser::ast::helpers::stmt_create_table::CreateTableBuilder;

    for fixture in [
        "statement ok\nCREATE TABLE users (id BIGINT);\n\nstatement ok\nINSERT INTO users VALUES (1);\n\nquery I\nSELECT id FROM users;\n----\n1\n",
        "statement ok\nCREATE TABLE users (id BIGINT) AS VALUES (1), (2);\n\nquery I rowsort\nSELECT id FROM users;\n----\n1\n2\n",
    ] {
        let blocks = parse_slt(fixture).unwrap();
        if let SlTBlock::Statement { sql, .. } = &blocks[0] {
            let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
                panic!("expected CREATE TABLE AST: {sql}");
            };
            let modeled = CreateTableBuilder::new(create.name.clone())
                .columns(create.columns.clone())
                .query(create.query.clone());
            assert_eq!(CreateTableBuilder::from(create.clone()), modeled, "{sql}");
            assert!(ordinary_create_shape_supported(&create), "{sql}");
        }
        let case = adapt_blocks(&blocks).unwrap();
        let expected_rows = if fixture.contains("AS VALUES (1), (2)") {
            2
        } else {
            1
        };
        assert_eq!(case.tables[0].rows.len(), expected_rows, "{fixture}");
    }

    for setup in [
        "CREATE OR REPLACE TABLE users (id BIGINT) AS VALUES (1);",
        "CREATE TEMPORARY TABLE users (id BIGINT) AS VALUES (1);",
        "CREATE TABLE users (id BIGINT) OPTIONS (location = 'not-read') AS VALUES (1);",
        "CREATE TABLE users AS VALUES (1), (2) LIMIT 1;",
    ] {
        // unwrap makes parser acceptance part of the regression; no Session runs SQL.
        let Statement::CreateTable(create) = parse_one(setup).unwrap() else {
            panic!("expected CREATE TABLE AST: {setup}");
        };
        assert!(!ordinary_create_shape_supported(&create), "{setup}");
        let fixture = format!("statement ok\n{setup}\n\nquery I\nSELECT id FROM users;\n----\n1\n");
        let error = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap_err();
        assert!(
            error.reason.contains("ordinary CREATE TABLE shape"),
            "{error:?}"
        );
    }
}

#[test]
fn sql_string_alias_maps_to_text_without_changing_float_width() {
    assert_eq!(parse_column_type("STRING"), Some(SltColumnType::Text));
    assert_eq!(parse_column_type("FLOAT"), Some(SltColumnType::Float32));
    assert_eq!(parse_column_type("DOUBLE"), Some(SltColumnType::Float64));
    assert_eq!(
        parse_column_type("DECIMAL(10, 4)"),
        Some(SltColumnType::Decimal128 {
            precision: 10,
            scale: 4,
        })
    );
}

#[tokio::test]
async fn registered_numeric_round_preserves_precision_and_nullable_scales() {
    for fixture in [
        "statement ok\nCREATE TABLE measurements (v BIGINT, dp INT);\n\nstatement ok\nINSERT INTO measurements VALUES (125,-1), (-125,-1), (9007199254740993,0), (50,NULL), (NULL,1);\n\nquery I rowsort\nSELECT ROUND(v,dp) AS rounded FROM measurements;\n----\n-130\n130\n9007199254740993\nNULL\nNULL\n",
        "statement ok\nCREATE TABLE measurements (v DECIMAL(12,3)) AS VALUES (12.345),(-12.345),(NULL);\n\nquery R rowsort\nSELECT ROUND(v,2) AS rounded FROM measurements;\n----\n-12.35\n12.35\nNULL\n"
    ] {
        let case=adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
        execute_case(&case).await.unwrap_or_else(|e|panic!("{}: {e}",case.query_sql));
    }
}

#[tokio::test]
async fn decimal_arrow_ctas_runs_native_projection_against_unmodified_create() {
    let create = "CREATE TABLE numeric_types AS SELECT \
        arrow_cast(1, 'Int8') AS tiny, arrow_cast(1.25, 'Decimal128(5, 2)') AS decimal, \
        arrow_cast('10000000000000000000.01', 'Decimal128(22,2)') AS precise, \
        arrow_cast(NULL, 'Decimal128(38,0)') AS missing;";
    let query = "SELECT precise FROM numeric_types;";
    let blocks = parse_slt(&format!(
        "statement ok\n{create}\n\nquery R\n{query}\n----\n10000000000000000000.01\n"
    ))
    .unwrap();
    let case = adapt_blocks_with_native_ctas(&blocks).await.unwrap();
    assert_eq!(case.setup_sql, [create]);
    assert_eq!(case.query_sql, query);
    let table = &case.tables[0];
    assert_eq!(table.columns, ["tiny", "decimal", "precise", "missing"]);
    assert_eq!(table.types[0], SltColumnType::Int8);
    assert_eq!(table.types[1].arrow_type(), DataType::Decimal128(5, 2));
    assert_eq!(table.types[2].arrow_type(), DataType::Decimal128(22, 2));
    assert_eq!(table.types[3].arrow_type(), DataType::Decimal128(38, 0));
    assert_eq!(
        table.rows,
        [vec![
            SltValue::Integer(1),
            SltValue::Decimal(125, 2),
            SltValue::Decimal(1000000000000000000001, 2),
            SltValue::Null,
        ]]
    );
}

#[tokio::test]
async fn decimal_arrow_values_preserve_full_width_and_inline_bags() {
    let create = "CREATE TABLE amounts (n DECIMAL(38,0)) AS VALUES \
        (arrow_cast('-99999999999999999999999999999999999999', 'Decimal128(38,0)')), \
        (arrow_cast('99999999999999999999999999999999999999', 'Decimal128(38,0)')), (NULL);";
    let fixture = format!("statement ok\n{create}\n\nquery I\nSELECT 1;\n----\n1\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    let table = &case.tables[0];
    let max = 10_i128.pow(38) - 1;
    assert_eq!(table.types[0].arrow_type(), DataType::Decimal128(38, 0));
    assert_eq!(
        table.rows,
        [
            vec![SltValue::Decimal(-max, 0)],
            vec![SltValue::Decimal(max, 0)],
            vec![SltValue::Null],
        ]
    );
    let mut wrong = table.clone();
    wrong.rows[1][0] = SltValue::Decimal(max - 1, 0);
    let error = verify_session_values(create, &CtasSettings::default(), &wrong)
        .await
        .unwrap_err();
    assert!(ctas_adaptation_mismatch(&error.reason));

    let create = "CREATE TABLE amounts AS SELECT * FROM (VALUES \
        ('a', arrow_cast(11, 'Decimal128(10, 2)')), ('b', NULL), \
        ('a', arrow_cast(11, 'Decimal128(10, 2)'))) AS t(label, amount);";
    let fixture = format!("statement ok\n{create}\n\nquery I\nSELECT 1;\n----\n1\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    assert_eq!(case.setup_sql, [create]);
    let table = &case.tables[0];
    assert_eq!(table.types[1].arrow_type(), DataType::Decimal128(10, 2));
    let row = vec![SltValue::Text("a".into()), SltValue::Decimal(1100, 2)];
    assert!(ctas_typed_bags_match(
        &table.rows,
        &vec![
            row.clone(),
            vec![SltValue::Text("b".into()), SltValue::Null],
            row
        ]
    ));
}

#[test]
fn decimal_arrow_ctas_only_lowers_exact_aliased_literal_targets() {
    for sql in [
        "SELECT arrow_cast(1, 'Decimal128(5, 2)')",
        "SELECT arrow_cast(1, 'Decimal128(5, 2)') AS x FROM t",
        "SELECT arrow_cast(random(), 'Decimal128(5, 2)') AS x",
        "SELECT arrow_cast(1, 'Decimal128(5, 2)') OVER () AS x",
        "SELECT arrow_cast(1, 'Decimal128(5, 2)') FILTER (WHERE false) AS x",
        "SELECT arrow_cast(1 + 2, 'Decimal128(5, 2)') AS x",
    ] {
        assert!(native_decimal_ctas_projection(sql).is_none(), "{sql}");
    }
    for target in [
        "Decimal128(0,0)",
        "Decimal128(39,1)",
        "Decimal128(5,6)",
        "Decimal128(10,-1)",
        "Decimal128(10,2) extra",
        "Decimal256(38,0)",
        "Decimal64(10,2)",
        "Decimal32(5,2)",
    ] {
        assert!(ctas_decimal_arrow_type(target).is_none(), "{target}");
        let sql = format!("SELECT arrow_cast(1, '{target}') AS amount");
        assert!(native_decimal_ctas_projection(&sql).is_none(), "{sql}");
    }
}

#[tokio::test]
async fn decimal_ctas_fixture_preserves_scale_nulls_and_sign() {
    let fixture = "statement ok\nCREATE TABLE prices (amount DECIMAL(10,4)) AS VALUES (0.0001), (-0.5000), (NULL);\n\nquery R rowsort\nSELECT amount FROM prices;\n----\n-0.5000\nNULL\n0.0001\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(
        case.tables[0].types,
        [SltColumnType::Decimal128 {
            precision: 10,
            scale: 4,
        }]
    );
    assert_eq!(
        case.tables[0].rows,
        [
            vec![SltValue::Decimal(1, 4)],
            vec![SltValue::Decimal(-5000, 4)],
            vec![SltValue::Null],
        ]
    );
    let catalog = register_slt_relation(&case.tables[0]);
    assert_eq!(
        catalog.relation_schema.columns[0].physical_arrow_type,
        ArrowPhysicalTypeV1::Decimal128 {
            precision: 10,
            scale: 4,
        }
    );
    assert_eq!(
        read_slt_rows(&[slt_oracle_source_batch(&case.tables[0])]).unwrap(),
        case.tables[0].rows
    );
    assert_eq!(
        datafusion_slt_query_rows(&case.tables[0], "SELECT amount FROM prices ORDER BY amount")
            .await,
        [
            vec![SltValue::Decimal(-5000, 4)],
            vec![SltValue::Decimal(1, 4)],
            vec![SltValue::Null],
        ]
    );
}

fn ctas_values_are_literals(set: &SetExpr) -> bool {
    let SetExpr::Values(values) = set else {
        return false;
    };
    values
        .rows
        .iter()
        .flat_map(|row| row.iter())
        .all(ctas_literal)
}

fn ctas_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Value(_) => true,
        Expr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr,
        } => {
            matches!(expr.as_ref(), Expr::Value(value) if matches!(value.value, SqlValue::Number(_, _)))
        }
        _ => false,
    }
}

fn ctas_timestamp_type(ty: &datafusion::sql::sqlparser::ast::DataType) -> bool {
    matches!(
        ty,
        datafusion::sql::sqlparser::ast::DataType::Timestamp(None, _)
    )
}

fn declared_zoned_timestamp(ty: &datafusion::sql::sqlparser::ast::DataType) -> bool {
    use datafusion::sql::sqlparser::ast::{DataType as SqlType, TimezoneInfo};
    matches!(
        ty,
        SqlType::Timestamp(None, TimezoneInfo::Tz | TimezoneInfo::WithTimeZone)
    )
}

fn ctas_decimal_arrow_type(name: &str) -> Option<(u8, u8)> {
    if name.len() > 64 || !name.starts_with("Decimal128(") || !name.ends_with(')') {
        return None;
    }
    let SltColumnType::Decimal128 { precision, scale } =
        ctas_arrow_type(&name.parse::<DataType>().ok()?)?
    else {
        return None;
    };
    Some((precision, scale))
}

fn plain_ctas_args(expr: &Expr) -> Option<&[datafusion::sql::sqlparser::ast::FunctionArg]> {
    use datafusion::sql::sqlparser::ast::FunctionArguments;
    let Expr::Function(call) = expr else {
        return None;
    };
    let FunctionArguments::List(args) = &call.args else {
        return None;
    };
    (!call.uses_odbc_syntax
        && matches!(call.parameters, FunctionArguments::None)
        && call.filter.is_none()
        && call.null_treatment.is_none()
        && call.over.is_none()
        && call.within_group.is_empty()
        && args.duplicate_treatment.is_none()
        && args.clauses.is_empty())
    .then_some(args.args.as_slice())
}

fn ctas_arrow_cast_args(expr: &Expr) -> Option<(&Expr, &str)> {
    use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr};
    if !matches!(expr, Expr::Function(call) if call.name.to_string().eq_ignore_ascii_case("arrow_cast"))
    {
        return None;
    }
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(input)), FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(target)))] =
        plain_ctas_args(expr)?
    else {
        return None;
    };
    let SqlValue::SingleQuotedString(name) = &target.value else {
        return None;
    };
    Some((input, name))
}

fn ctas_timestamp_arrow_type(name: &str) -> bool {
    name.len() <= 192
        && name.starts_with("Timestamp(")
        && name.parse::<DataType>().is_ok_and(|ty| {
            matches!(
                ty,
                DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, _)
            ) && ctas_values_arrow_type(&ty).is_some()
        })
}

// Keep the literal input contract narrower than the native SELECT output
// contract: no reinterpretation of seconds, milliseconds or microseconds.
fn ctas_values_arrow_type(ty: &DataType) -> Option<SltColumnType> {
    if let DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, Some(zone)) = ty {
        if zone.len() > 128 || zone.parse::<arrow::array::timezone::Tz>().is_err() {
            return None;
        }
        return ctas_select_arrow_type(ty);
    }
    ctas_arrow_type(ty).or_else(|| positional_values_type(ty, 0))
}

// Keep this separate from the external-file and SELECT CTAS type mappings.
// A positional struct has no SQL field declarations. Require its exact Arrow
// layout, including field names, metadata, list children and child nullability.
fn positional_values_type(ty: &DataType, depth: usize) -> Option<SltColumnType> {
    fn build(ty: &DataType, depth: usize, remaining: &mut usize) -> Option<SltColumnType> {
        if depth > SLT_MAX_LIST_DEPTH || *remaining == 0 {
            return None;
        }
        *remaining -= 1;
        match ty {
            DataType::Struct(fields) if (1..=32).contains(&fields.len()) => {
                let columns = fields
                    .iter()
                    .map(|field| {
                        Some((
                            build(field.data_type(), depth + 1, remaining)?,
                            field.is_nullable(),
                        ))
                    })
                    .collect::<Option<Vec<_>>>()?;
                Some(SltColumnType::Struct(columns))
            }
            DataType::List(field) => Some(SltColumnType::List(Box::new(build(
                field.data_type(),
                depth + 1,
                remaining,
            )?))),
            DataType::Int64 => Some(SltColumnType::Integer),
            DataType::Utf8 => Some(SltColumnType::Text),
            DataType::Utf8View => Some(SltColumnType::TextView),
            _ => None,
        }
    }
    let mut remaining = velorix_core::view_contract::MAX_SQL_TYPE_NODES.checked_sub(depth)?;
    let kind = build(ty, depth, &mut remaining)?;
    (kind.arrow_type() == *ty).then_some(kind)
}

fn values_contain(set: &SetExpr, predicate: impl Fn(&Expr) -> bool) -> bool {
    use datafusion::sql::sqlparser::ast::visit_expressions;
    use std::ops::ControlFlow;
    visit_expressions(set, |expr| {
        if predicate(expr) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}

fn struct_constructor(expr: &Expr) -> bool {
    matches!(expr, Expr::Struct { .. })
        || matches!(expr, Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("struct"))
}

fn checked_nested_constructor(expr: &Expr) -> bool {
    matches!(expr, Expr::Array(_))
        || matches!(expr, Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("make_array"))
        || struct_constructor(expr)
        || ctas_arrow_cast_args(expr).is_some_and(|(input, ty)| typed_empty_or_null_list(input, ty))
        || staged_list_cast(expr).is_some()
}

fn nested_values_type(kind: &SltColumnType) -> bool {
    matches!(kind, SltColumnType::List(_) | SltColumnType::Struct(_))
}

// An all-NULL column need not contain a constructor at all.
fn declares_list(create: &datafusion::sql::sqlparser::ast::CreateTable) -> bool {
    create.columns.iter().any(|column| {
        matches!(
            literal_table_declared_type(&column.data_type.to_string()),
            Some(SltColumnType::List(_))
        )
    })
}

// DF56 uses a typed empty list alongside nonempty lists and NULL parents.
// Never interpret an arbitrary Arrow type string or scalar as a list.
fn typed_empty_or_null_list(input: &Expr, target: &str) -> bool {
    use datafusion::sql::sqlparser::ast::FunctionArguments;
    matches!(target, "List(Int64)" | "List(Utf8)")
        && match input {
            Expr::Value(v) => v.value == SqlValue::Null,
            Expr::Array(array) => array.elem.is_empty(),
            Expr::Function(f) => {
                f.name.to_string().eq_ignore_ascii_case("make_array")
                    && matches!(&f.args, FunctionArguments::List(args) if args.args.is_empty())
                    && safe_ctas_constant(input)
            }
            _ => false,
        }
}

// Only direct VALUES cells, never arbitrary expressions inside a cast. Count
// fixed slots before planning: even a NULL parent can allocate child storage.
fn list_literal_matches(expr: &Expr, ty: &DataType) -> bool {
    use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr};
    if matches!(expr, Expr::Value(v) if v.value == SqlValue::Null) {
        return !matches!(ty, DataType::FixedSizeList(..));
    }
    let (child, width) = match ty {
        DataType::List(field) | DataType::LargeList(field) => (field, None),
        DataType::FixedSizeList(field, n) => (field, Some(*n as usize)),
        _ => {
            return match ty {
                DataType::Boolean => {
                    matches!(expr, Expr::Value(v) if matches!(v.value, SqlValue::Boolean(_)))
                }
                DataType::Utf8 | DataType::Utf8View => {
                    matches!(expr, Expr::Value(v) if matches!(v.value, SqlValue::SingleQuotedString(_)))
                }
                _ => {
                    (ty.is_integer() || matches!(ty, DataType::Float32 | DataType::Float64))
                        && ctas_literal(expr)
                        && ctas_arrow_type(ty).is_some_and(|kind| {
                            parse_numeric_literal(&expr.to_string(), &kind, "").is_ok()
                        })
                }
            };
        }
    };
    let fits = |n| width.is_none_or(|w| w == n);
    let valid = |e: &Expr| list_literal_matches(e, child.data_type());
    match expr {
        Expr::Array(a) => fits(a.elem.len()) && a.elem.iter().all(valid),
        Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("make_array") => {
            plain_ctas_args(expr).is_some_and(|args| {
                fits(args.len()) && args.iter().all(|arg| {
                    matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) if valid(e))
                })
            })
        }
        _ => false,
    }
}

// Accept one outer layout conversion, with canonical nullable List children.
// Parse a bounded grammar, not arbitrary Arrow type strings from the corpus.
fn staged_list_cast(expr: &Expr) -> Option<DataType> {
    use datafusion::sql::sqlparser::ast::{ArrayElemTypeDef, DataType as SqlType};
    let (input, ty) = if let Expr::Cast {
        kind: CastKind::Cast | CastKind::DoubleColon,
        expr: input,
        data_type: ty @ SqlType::Array(ArrayElemTypeDef::SquareBracket(_, None)),
        format: None,
        ..
    } = expr
    {
        let ty = declared_table_type(&ty.to_string())?.arrow_type();
        let (depth, leaf) = slt_list_shape(&ty, false).ok()?;
        if depth == 0
            || !(leaf.is_integer()
                || matches!(
                    leaf,
                    DataType::Float32 | DataType::Float64 | DataType::Utf8View | DataType::Boolean
                ))
        {
            return None;
        }
        (input.as_ref(), ty)
    } else {
        let (input, name) = ctas_arrow_cast_args(expr)?;
        if name.len() > 192 {
            return None;
        }
        let (outer, inner) = name.strip_suffix(')')?.split_once('(')?;
        let (width, mut leaf) = match outer {
            "List" | "LargeList" => (None, inner),
            "FixedSizeList" => {
                let (n, item) = inner.split_once(',')?;
                let width = n.parse::<i32>().ok()?;
                if !(1..=256).contains(&width) || n != width.to_string() {
                    return None;
                }
                (Some(width), item.trim())
            }
            _ => return None,
        };
        let mut depth = 1;
        while let Some(inner) = leaf.strip_prefix("List(") {
            depth += 1;
            if depth > SLT_MAX_LIST_DEPTH {
                return None;
            }
            leaf = inner.strip_suffix(')')?;
        }
        if !matches!(
            leaf,
            "Int8"
                | "Int16"
                | "Int32"
                | "Int64"
                | "UInt8"
                | "UInt16"
                | "UInt32"
                | "UInt64"
                | "Float32"
                | "Float64"
                | "Boolean"
                | "Utf8"
                | "Utf8View"
        ) {
            return None;
        }
        let mut item = leaf.parse::<DataType>().ok()?;
        for _ in 1..depth {
            item = DataType::new_list(item, true);
        }
        let field = Arc::new(Field::new("item", item, true));
        let ty = match width {
            Some(n) => DataType::FixedSizeList(field, n),
            None if outer == "LargeList" => DataType::LargeList(field),
            None => DataType::List(field),
        };
        (input, ty)
    };
    list_literal_matches(input, &ty).then_some(ty)
}

// Only the asynchronous staging pass can authorize these casts. Keep the
// original layout for proof; the V1 catalog represents arrays as List.
fn staged_list_layouts(
    set: &SetExpr,
    sql: &str,
) -> Result<BTreeMap<usize, DataType>, AdapterBlocked> {
    let mut layouts = BTreeMap::new();
    let SetExpr::Values(values) = set else {
        return Err(blocked(sql, "expected CTAS VALUES"));
    };
    let width = values_width(set, sql)?;
    let unsafe_cast = || blocked(sql, "unsupported or unsafe CTAS VALUES expression");
    for row in &values.rows {
        for (i, expr) in row.iter().enumerate() {
            let Some(ty) = staged_list_cast(expr) else {
                continue;
            };
            if safe_ctas_constant(expr) {
                continue;
            }
            if sql.len() > 32 * 1024 || values.rows.len() > 64 || width > 16 {
                return Err(unsafe_cast());
            }
            if matches!(ty, DataType::LargeList(_) | DataType::FixedSizeList(..))
                && layouts
                    .insert(i, ty.clone())
                    .is_some_and(|previous| previous != ty)
            {
                return Err(unsafe_cast());
            }
        }
    }
    for (&i, ty) in &layouts {
        if !values.rows.iter().all(|row| {
            matches!(&row[i], Expr::Value(v) if v.value == SqlValue::Null)
                || staged_list_cast(&row[i]).as_ref() == Some(ty)
        }) {
            return Err(unsafe_cast());
        }
    }
    Ok(layouts)
}

// No field aliases, typed constructors, subqueries, casts, UDFs or spreads.
// The analyzer still has to infer concrete, catalog-representable types.
fn positional_literal(expr: &Expr, depth: usize) -> bool {
    use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr, FunctionArguments};
    if depth > SLT_MAX_LIST_DEPTH {
        return false;
    }
    let child = |e: &Expr| positional_literal(e, depth + 1);
    match expr {
        Expr::Value(v) => match &v.value {
            SqlValue::Number(n, false) => n.parse::<i64>().is_ok(),
            SqlValue::SingleQuotedString(_) | SqlValue::Null => true,
            _ => false,
        },
        Expr::Nested(e) => child(e),
        Expr::Array(a) => a.elem.len() <= 32 && a.elem.iter().all(child),
        Expr::Struct { values, fields, .. } => {
            fields.is_empty() && (1..=32).contains(&values.len()) && values.iter().all(child)
        }
        Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("struct") => {
            let FunctionArguments::List(args) = &f.args else {
                return false;
            };
            !f.uses_odbc_syntax
                && matches!(f.parameters, FunctionArguments::None)
                && f.filter.is_none()
                && f.null_treatment.is_none()
                && f.over.is_none()
                && f.within_group.is_empty()
                && args.duplicate_treatment.is_none()
                && args.clauses.is_empty()
                && (1..=32).contains(&args.args.len())
                && args.args.iter().all(
                    |arg| matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) if child(e)),
                )
        }
        _ => false,
    }
}

fn safe_ctas_constant(expr: &Expr) -> bool {
    use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr};
    match expr {
        Expr::Struct { .. } => positional_literal(expr, 0),
        Expr::Array(array) => array.elem.iter().all(safe_ctas_constant),
        Expr::TypedString(typed) => {
            matches!(typed.value.value, SqlValue::SingleQuotedString(_))
                && (ctas_timestamp_type(&typed.data_type)
                    || matches!(typed.data_type.to_string().as_str(), "DATE" | "TIME"))
        }
        Expr::Function(f) => {
            let Some(args) = plain_ctas_args(expr) else {
                return false;
            };
            let name = f.name.to_string();
            if name.eq_ignore_ascii_case("struct") {
                return positional_literal(expr, 0);
            }
            if name.eq_ignore_ascii_case("make_array") {
                return args.iter().all(|arg| {
                    matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(input)) if safe_ctas_constant(input))
                });
            }
            if name.eq_ignore_ascii_case("to_timestamp_nanos") {
                let [FunctionArg::Unnamed(FunctionArgExpr::Expr(input))] = args else {
                    return false;
                };
                // Only signed integer epochs, not strings, formats or clocks.
                let magnitude = match input {
                    Expr::UnaryOp {
                        op: UnaryOperator::Plus | UnaryOperator::Minus,
                        expr,
                    } => expr.as_ref(),
                    other => other,
                };
                return matches!(magnitude, Expr::Value(v) if matches!(v.value, SqlValue::Number(_, false)))
                    && input.to_string().parse::<i64>().is_ok();
            }
            let Some((input, target)) = ctas_arrow_cast_args(expr) else {
                return false;
            };
            if typed_empty_or_null_list(input, target) {
                return true;
            }
            (matches!(
                target,
                "Int8"
                    | "Int16"
                    | "Int32"
                    | "Int64"
                    | "UInt8"
                    | "UInt16"
                    | "UInt32"
                    | "UInt64"
                    | "Float32"
                    | "Float64"
                    | "Boolean"
                    | "Utf8"
                    | "LargeUtf8"
                    | "Utf8View"
                    | "Binary"
                    | "LargeBinary"
                    | "BinaryView"
            ) || safe_text_dictionary(target)
                || checked_ctas_arrow_target(target))
                && safe_ctas_constant(input)
        }
        Expr::Value(value) => matches!(
            value.value,
            SqlValue::Number(_, _)
                | SqlValue::Boolean(_)
                | SqlValue::SingleQuotedString(_)
                | SqlValue::HexStringLiteral(_)
                | SqlValue::Null
        ),
        Expr::Nested(expr) => safe_ctas_constant(expr),
        Expr::UnaryOp { op, expr } => {
            matches!(op, UnaryOperator::Plus | UnaryOperator::Minus) && safe_ctas_constant(expr)
        }
        Expr::BinaryOp { left, op, right } => {
            matches!(
                op,
                BinaryOperator::Plus
                    | BinaryOperator::Minus
                    | BinaryOperator::Multiply
                    | BinaryOperator::Divide
                    | BinaryOperator::Modulo
            ) && safe_ctas_constant(left)
                && safe_ctas_constant(right)
        }
        Expr::Cast {
            kind,
            expr,
            data_type,
            format,
            ..
        } => {
            matches!(kind, CastKind::Cast | CastKind::DoubleColon)
                && format.is_none()
                && (ctas_timestamp_type(data_type)
                    || literal_table_declared_type(&data_type.to_string())
                        .is_some_and(|kind| !matches!(kind, SltColumnType::List(_))))
                && safe_ctas_constant(expr)
        }
        _ => false,
    }
}

const SLT_MAX_LIST_DEPTH: usize = velorix_core::view_contract::MAX_SQL_TYPE_NESTING_DEPTH;

// A checked native SELECT can produce additional physical layouts. This does not
// authorize new VALUES casts, external fixture types or nested layouts.
fn ctas_select_arrow_type(data_type: &DataType) -> Option<SltColumnType> {
    use arrow::datatypes::TimeUnit;
    match data_type {
        DataType::Date64 => Some(SltColumnType::Date64),
        DataType::Time32(TimeUnit::Second) => Some(SltColumnType::Time32Second),
        DataType::Time32(TimeUnit::Millisecond) => Some(SltColumnType::Time32Millisecond),
        DataType::Time64(TimeUnit::Microsecond) => Some(SltColumnType::Time64Microsecond),
        DataType::Timestamp(unit, zone) if *unit != TimeUnit::Nanosecond || zone.is_some() => {
            if zone
                .as_deref()
                .is_some_and(|name| name.parse::<arrow::array::timezone::Tz>().is_err())
            {
                return None;
            }
            Some(SltColumnType::NativeTimestamp(*unit, zone.clone()))
        }
        DataType::FixedSizeBinary(width) if *width > 0 => {
            Some(SltColumnType::FixedSizeBinary(*width))
        }
        _ => ctas_arrow_type(data_type),
    }
}

fn ctas_arrow_type(data_type: &DataType) -> Option<SltColumnType> {
    ctas_arrow_type_at_depth(data_type, 0)
}

fn ctas_arrow_type_at_depth(data_type: &DataType, depth: usize) -> Option<SltColumnType> {
    // The relation catalog allows at most 16 nested levels and uses a
    // nullable "item" field. Never silently change the child layout.
    if depth > SLT_MAX_LIST_DEPTH {
        return None;
    }
    Some(match data_type {
        DataType::List(field) => {
            let element = ctas_arrow_type_at_depth(field.data_type(), depth + 1)?;
            let kind = SltColumnType::List(Box::new(element));
            return (kind.arrow_type() == *data_type).then_some(kind);
        }
        DataType::Date32 => SltColumnType::Date32,
        DataType::Time64(arrow::datatypes::TimeUnit::Nanosecond) => SltColumnType::Time64Nanosecond,
        DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None) => {
            SltColumnType::TimestampNanosecond
        }
        DataType::Boolean => SltColumnType::Boolean,
        DataType::Int8 => SltColumnType::Int8,
        DataType::Int16 => SltColumnType::Int16,
        DataType::Int32 => SltColumnType::Int32,
        DataType::Int64 => SltColumnType::Integer,
        DataType::UInt8 => SltColumnType::UInt8,
        DataType::UInt16 => SltColumnType::UInt16,
        DataType::UInt32 => SltColumnType::UInt32,
        DataType::UInt64 => SltColumnType::UInt64,
        DataType::Float32 => SltColumnType::Float32,
        DataType::Float64 => SltColumnType::Float64,
        DataType::Decimal128(precision, scale) if (1..=38).contains(precision) => {
            let scale = u8::try_from(*scale).ok()?;
            if scale > *precision {
                return None;
            }
            SltColumnType::Decimal128 {
                precision: *precision,
                scale,
            }
        }
        DataType::Dictionary(key, value)
            if depth == 0
                && key.is_integer()
                && matches!(
                    value.as_ref(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ) =>
        {
            SltColumnType::TextDictionary(data_type.clone())
        }
        DataType::Binary => SltColumnType::Binary,
        DataType::LargeBinary => SltColumnType::LargeBinary,
        DataType::BinaryView => SltColumnType::BinaryView,
        DataType::Utf8 => SltColumnType::Text,
        DataType::LargeUtf8 => SltColumnType::LargeText,
        DataType::Utf8View => SltColumnType::TextView,
        _ => return None,
    })
}

fn checked_ctas_arrow_target(name: &str) -> bool {
    matches!(name, "Date32" | "Time64(Nanosecond)")
        || ctas_timestamp_arrow_type(name)
        || ctas_decimal_arrow_type(name).is_some()
}

fn values_need_oracle_check(set: &SetExpr) -> bool {
    values_contain(set, |expr| {
        checked_nested_constructor(expr)
            || match expr {
                Expr::TypedString(typed) => ctas_timestamp_type(&typed.data_type),
                Expr::Cast { data_type, .. } => ctas_timestamp_type(data_type),
                Expr::Function(call) => {
                    call.name
                        .to_string()
                        .eq_ignore_ascii_case("to_timestamp_nanos")
                        || ctas_arrow_cast_args(expr)
                            .is_some_and(|(_, name)| checked_ctas_arrow_target(name))
                }
                _ => false,
            }
    })
}

// Validate the full input, not just the columns or rows the final query
// happens to expose. Never substitute oracle rows for the prepared bag.
async fn verify_session_values(
    sql: &str,
    settings: &CtasSettings<'_>,
    table: &SltTable,
) -> Result<(), AdapterBlocked> {
    verify_values_probe(sql, settings, table, None).await
}

async fn verify_values_probe(
    sql: &str,
    settings: &CtasSettings<'_>,
    table: &SltTable,
    inline: Option<&str>,
) -> Result<(), AdapterBlocked> {
    verify_values_with_layouts(sql, settings, table, inline, &BTreeMap::new()).await
}

fn canonical_values_list(ty: &DataType) -> Option<SltColumnType> {
    let (DataType::LargeList(child) | DataType::FixedSizeList(child, _)) = ty else {
        return None;
    };
    ctas_arrow_type(&DataType::List(child.clone()))
}

async fn verify_values_with_layouts(
    sql: &str,
    settings: &CtasSettings<'_>,
    table: &SltTable,
    inline: Option<&str>,
    layouts: &BTreeMap<usize, DataType>,
) -> Result<(), AdapterBlocked> {
    let oracle = SessionContext::new();
    let fail = |error: datafusion::error::DataFusionError| {
        blocked(sql, &format!("oracle CTAS VALUES: {error}"))
    };
    for statement in settings.replay().chain(inline.is_none().then_some(sql)) {
        oracle
            .sql(statement)
            .await
            .map_err(fail)?
            .collect()
            .await
            .map_err(fail)?;
    }
    let frame = match inline {
        Some(probe) => oracle.sql(probe).await.map_err(fail)?,
        None => oracle.table(table.name.as_str()).await.map_err(fail)?,
    };
    let schema = oracle_query_schema(&frame).map_err(|e| blocked(sql, &e))?;
    let native = slt_oracle_source_batch(table);
    // Compare the *original* physical fields, not merely their SQL types.
    // A layout is supplied only after checking every cell and the analyzed
    // schema against the explicit target. Never infer one from the oracle.
    let actual = decode_slt_rows(std::slice::from_ref(&native), RowPurpose::Constant)
        .map_err(|e| blocked(sql, &e))?;
    let mut purpose = RowPurpose::Constant;
    let restored = if layouts.is_empty() {
        native
    } else {
        let mut fields = native.schema().fields().to_vec();
        let mut columns = native.columns().to_vec();
        let options = arrow::compute::CastOptions {
            safe: false,
            ..Default::default()
        };
        for (&i, ty) in layouts {
            if i >= columns.len() || canonical_values_list(ty).as_ref() != table.types.get(i) {
                return Err(blocked(sql, CTAS_SCHEMA_MISMATCH));
            }
            let array = arrow::compute::cast_with_options(columns[i].as_ref(), ty, &options)
                .map_err(|e| ctas_runtime_failure(sql, "VALUES list round-trip", e))?;
            fields[i] = Arc::new(
                fields[i]
                    .as_ref()
                    .clone()
                    .with_data_type(array.data_type().clone()),
            );
            columns[i] = array;
        }
        purpose = RowPurpose::Result;
        let restored = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .map_err(|e| ctas_runtime_failure(sql, "VALUES list reconstruction", e))?;
        let rows = decode_slt_rows(std::slice::from_ref(&restored), purpose)
            .map_err(|e| ctas_runtime_failure(sql, "VALUES list decoding", e))?;
        if rows != actual {
            return Err(blocked(
                sql,
                "CTAS_NATIVE_ORACLE_MISMATCH: VALUES list round-trip",
            ));
        }
        restored
    };
    if schema.fields() != restored.schema().fields() {
        return Err(blocked(
            sql,
            &format!(
                "{CTAS_SCHEMA_MISMATCH}: VALUES native={:?}, oracle={:?}",
                restored.schema().fields(),
                schema.fields()
            ),
        ));
    }
    let batches = frame.collect().await.map_err(fail)?;
    // Read original strides/offsets directly. A cast of the oracle to List
    // would repeat the conversion under test and could mask lost elements.
    let expected = decode_slt_rows(&batches, purpose).map_err(|e| blocked(sql, &e))?;
    if !ctas_typed_bags_match(&actual, &expected) || !ctas_typed_bags_match(&table.rows, &actual) {
        return Err(blocked(sql, "CTAS_NATIVE_ORACLE_MISMATCH: session VALUES"));
    }
    Ok(())
}

fn prepare_ctas_values_table(
    create: &datafusion::sql::sqlparser::ast::CreateTable,
    sql: &str,
    settings: &CtasSettings<'_>,
) -> Result<SltTable, AdapterBlocked> {
    prepare_values_table_with_layouts(create, sql, settings, None)
}

fn prepare_values_table_with_layouts(
    create: &datafusion::sql::sqlparser::ast::CreateTable,
    sql: &str,
    settings: &CtasSettings<'_>,
    layouts: Option<&BTreeMap<usize, DataType>>,
) -> Result<SltTable, AdapterBlocked> {
    let query = create
        .query
        .as_deref()
        .ok_or_else(|| blocked(sql, "missing CTAS VALUES"))?;
    let zone = settings.zone.as_ref().and_then(|s| s.zone);
    let decimal = settings.decimal_enabled();
    let (types, nullable, values) = if create.columns.is_empty() {
        prepare_ctas_values_with_options(query.body.as_ref(), sql, None, zone, decimal, layouts)?
    } else {
        if layouts.is_some_and(|layouts| !layouts.is_empty()) {
            return Err(blocked(sql, "explicit CTAS cannot change the list layout"));
        }
        let width = values_width(query.body.as_ref(), sql)?;
        if create.columns.len() != width {
            return Err(blocked(
                sql,
                "explicit CTAS column width must match VALUES width",
            ));
        }
        let mut declared_types = Vec::with_capacity(width);
        let mut declared_nullable = Vec::with_capacity(width);
        for column in &create.columns {
            let declared_type = if declared_zoned_timestamp(&column.data_type) {
                // DF56 binds TIMESTAMPTZ to the CREATE-time session zone.
                // Without a zone it is a naive nanosecond timestamp.
                ctas_values_arrow_type(&DataType::Timestamp(
                    arrow::datatypes::TimeUnit::Nanosecond,
                    zone.map(Into::into),
                ))
            } else {
                literal_table_declared_type(&column.data_type.to_string())
            }
            .ok_or_else(|| blocked(sql, "unsupported explicit CTAS column type"))?;
            let mut option_nullability = None;
            for option in &column.options {
                let option_nullable = match &option.option {
                    ColumnOption::Null => true,
                    ColumnOption::NotNull => false,
                    _ => {
                        return Err(blocked(
                            sql,
                            "explicit CTAS supports only NULL or NOT NULL column options",
                        ));
                    }
                };
                if option_nullability.replace(option_nullable).is_some() {
                    return Err(blocked(
                        sql,
                        "explicit CTAS has conflicting or repeated nullability options",
                    ));
                }
            }
            let is_nullable = option_nullability.unwrap_or(true);
            declared_types.push(declared_type);
            declared_nullable.push(is_nullable);
        }
        let values = if query.limit_clause.is_some() {
            // The CREATE guard permits only literal VALUES LIMIT 0 here.
            // Check every cell against its declared type before discarding
            // the bag, including NULLs and out-of-range values in later rows.
            values_from_set_expr(
                query.body.as_ref(),
                sql,
                &declared_types,
                &declared_nullable,
            )?;
            Vec::new()
        } else if ctas_values_are_literals(query.body.as_ref())
            && !declared_types.iter().any(|ty| {
                matches!(
                    ty,
                    SltColumnType::Date32
                        | SltColumnType::Time64Nanosecond
                        | SltColumnType::TimestampNanosecond
                        | SltColumnType::NativeTimestamp(..)
                )
            })
        {
            values_from_set_expr(
                query.body.as_ref(),
                sql,
                &declared_types,
                &declared_nullable,
            )?
        } else {
            let (physical, _, rows) = prepare_ctas_values_with_options(
                query.body.as_ref(),
                sql,
                Some((&declared_types, &declared_nullable)),
                zone,
                decimal,
                layouts,
            )?;
            // A decoded integer no longer identifies its epoch unit or zone.
            // Never rebuild it under a different declared physical layout.
            if physical != declared_types {
                return Err(blocked(
                    sql,
                    "CTAS VALUES differ from declared physical types",
                ));
            }
            rows
        };
        (declared_types, declared_nullable, values)
    };
    let width = types.len();
    let columns = if create.columns.is_empty() {
        (1..=width).map(|i| format!("column{i}")).collect()
    } else {
        create
            .columns
            .iter()
            .map(|column| column.name.value.clone())
            .collect()
    };
    Ok(SltTable {
        name: final_name(&create.name.to_string()),
        columns,
        types,
        nullable,
        rows: values,
        external: false,
    })
}

fn prepare_ctas_values(
    set: &SetExpr,
    sql: &str,
    declared: Option<(&[SltColumnType], &[bool])>,
) -> Result<(Vec<SltColumnType>, Vec<bool>, SltRows), AdapterBlocked> {
    prepare_ctas_values_with_options(set, sql, declared, None, false, None)
}

fn prepare_ctas_values_with_options(
    set: &SetExpr,
    sql: &str,
    declared: Option<(&[SltColumnType], &[bool])>,
    zone: Option<&str>,
    decimal: bool,
    layouts: Option<&BTreeMap<usize, DataType>>,
) -> Result<(Vec<SltColumnType>, Vec<bool>, SltRows), AdapterBlocked> {
    use datafusion::{
        common::DFSchema,
        logical_expr::{LogicalPlan, LogicalPlanBuilder},
    };

    let SetExpr::Values(values) = set else {
        return Err(blocked(sql, "only VALUES row sources are supported"));
    };
    values_width(set, sql)?;
    if values_contain(set, struct_constructor)
        && (declared.is_some()
            || sql.len() > 8192
            || values.rows.len() > 32
            || values
                .rows
                .iter()
                .any(|row| row.len() > 16 || !row.iter().all(|expr| positional_literal(expr, 0))))
    {
        return Err(blocked(
            sql,
            "unsupported or unsafe CTAS VALUES struct literal",
        ));
    }
    if !values.rows.iter().flat_map(|row| row.iter()).all(|expr| {
        safe_ctas_constant(expr) || (layouts.is_some() && staged_list_cast(expr).is_some())
    }) {
        return Err(blocked(sql, "unsupported or unsafe CTAS VALUES expression"));
    }
    let failure =
        |error: &dyn std::fmt::Display| blocked(sql, &format!("CTAS VALUES preparation: {error}"));
    let mut config = datafusion::prelude::SessionConfig::new();
    config.options_mut().sql_parser.parse_float_as_decimal = decimal;
    if let Some(zone) = zone {
        config.options_mut().execution.time_zone = Some(zone.parse().map_err(|e| failure(&e))?);
    }
    let state = SessionContext::new_with_config(config).state();
    let empty = DFSchema::empty();
    let rows = values
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|expr| {
                    state
                        .create_logical_expr(&expr.to_string(), &empty)
                        .map_err(|error| failure(&error))
                })
                .collect::<Result<Vec<_>, _>>()
        })
        .collect::<Result<Vec<_>, _>>()?;
    let layout = |i: usize| layouts.and_then(|types| types.get(&i));
    for (i, expr) in rows.iter().flat_map(|row| row.iter().enumerate()) {
        let physical = state
            .create_physical_expr(expr.clone(), &empty)
            .map_err(|error| failure(&error))?;
        let data_type = physical
            .data_type(&Schema::empty())
            .map_err(|error| failure(&error))?;
        // Empty and all-null list literals acquire their element type from
        // sibling rows. The final schema below still requires a concrete type.
        let mut leaf = &data_type;
        for _ in 0..SLT_MAX_LIST_DEPTH {
            let DataType::List(child) = leaf else { break };
            if child.name() != "item" || !child.is_nullable() || !child.metadata().is_empty() {
                break;
            }
            leaf = child.data_type();
        }
        let untyped = leaf == &DataType::Null;
        if !untyped && ctas_values_arrow_type(&data_type).is_none() && layout(i) != Some(&data_type)
        {
            return Err(blocked(
                sql,
                &format!("unsupported CTAS VALUES physical type {data_type}"),
            ));
        }
    }
    let plan = if let Some((types, nullable)) = declared {
        if types.len() != nullable.len() {
            return Err(blocked(sql, "invalid declared CTAS schema"));
        }
        let fields = types
            .iter()
            .zip(nullable)
            .enumerate()
            .map(|(i, (kind, nullable))| {
                Field::new(format!("column{}", i + 1), kind.arrow_type(), *nullable)
            })
            .collect::<Vec<_>>();
        let schema = DFSchema::try_from(Schema::new(fields)).map_err(|error| failure(&error))?;
        LogicalPlanBuilder::values_with_schema(rows, &Arc::new(schema))
    } else {
        LogicalPlanBuilder::values(rows)
    }
    .and_then(|builder| builder.build())
    .map_err(|error| failure(&error))?;
    let plan = state
        .analyzer()
        .execute_and_check(plan, state.config_options().as_ref(), |_, _| {})
        .map_err(|error| failure(&error))?;
    let LogicalPlan::Values(values) = plan else {
        return Err(blocked(sql, "CTAS preparation did not produce VALUES"));
    };
    let types = values
        .schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            if let Some(ty) = layout(i) {
                if field.data_type() != ty {
                    return Err(blocked(sql, CTAS_SCHEMA_MISMATCH));
                }
                return canonical_values_list(ty)
                    .ok_or_else(|| blocked(sql, "unsupported VALUES list layout"));
            }
            if field.data_type() == &DataType::Null {
                return Err(blocked(
                    sql,
                    "cannot infer the type of an all-NULL VALUES column",
                ));
            }
            ctas_values_arrow_type(field.data_type()).ok_or_else(|| {
                blocked(
                    sql,
                    &format!(
                        "unsupported CTAS VALUES physical type {}",
                        field.data_type()
                    ),
                )
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let nullable = values
        .schema
        .fields()
        .iter()
        .map(|field| field.is_nullable())
        .collect::<Vec<_>>();
    let input =
        RecordBatch::try_from_iter(vec![("_", Arc::new(Int32Array::from(vec![0])) as ArrayRef)])
            .map_err(|error| failure(&error))?;
    // arrow_cast is a planning-only UDF. Lower it after VALUES coercion
    // so the declared schema still controls each cell's final type.
    let simplifier = datafusion::optimizer::simplify_expressions::ExprSimplifier::new(
        datafusion::logical_expr::simplify::SimplifyContext::builder()
            .with_schema(Arc::new(empty.clone()))
            .with_config_options(Arc::clone(state.config_options()))
            .build(),
    );
    let mut prepared = Vec::with_capacity(values.values.len());
    for row in values.values {
        let mut prepared_row = Vec::with_capacity(row.len());
        for (index, expr) in row.into_iter().enumerate() {
            let expr = simplifier.simplify(expr).map_err(|error| failure(&error))?;
            let physical = state
                .create_physical_expr(expr, &empty)
                .map_err(|error| failure(&error))?;
            let array = physical
                .evaluate(&input)
                .and_then(|value| value.into_array(1))
                .map_err(|error| failure(&error))?;
            let matches_type = match layout(index) {
                Some(ty) => array.data_type() == ty,
                None => ctas_values_arrow_type(array.data_type()).as_ref() == Some(&types[index]),
            };
            if !matches_type {
                return Err(blocked(
                    sql,
                    "CTAS expression type does not match inferred column",
                ));
            }
            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                array.data_type().clone(),
                true,
            )]));
            let batch =
                RecordBatch::try_new(schema, vec![array]).map_err(|error| failure(&error))?;
            // Explicit SQL constants can include NaN. Keep their exact Arrow
            // bits without relaxing fixture ingestion or result comparison.
            let purpose = if layout(index).is_some() {
                RowPurpose::Result
            } else {
                RowPurpose::Constant
            };
            let value = decode_slt_rows(&[batch], purpose)
                .map_err(|error| failure(&error))?
                .remove(0)
                .remove(0);
            if value == SltValue::Null && !nullable[index] {
                return Err(blocked(sql, "NULL supplied for a NOT NULL column"));
            }
            prepared_row.push(value);
        }
        prepared.push(prepared_row);
    }
    Ok((types, nullable, prepared))
}

fn values_width(set: &SetExpr, sql: &str) -> Result<usize, AdapterBlocked> {
    let SetExpr::Values(values) = set else {
        return Err(blocked(sql, "only VALUES row sources are supported"));
    };
    let width = values.rows.first().map_or(0, |row| row.len());
    if width == 0 || values.rows.iter().any(|row| row.len() != width) {
        return Err(blocked(sql, "VALUES rows must have equal positive width"));
    }
    Ok(width)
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
    if column_types.is_empty()
        || values
            .rows
            .iter()
            .any(|row| row.len() != column_types.len())
    {
        return Err(blocked(
            original_sql,
            "VALUES rows must match the positive declared column width",
        ));
    }
    if column_types
        .iter()
        .any(|kind| matches!(kind, SltColumnType::FixedSizeBinary(_)))
    {
        return Err(blocked(
            original_sql,
            "VALUES insertion into a fixed-size binary CTAS is unsupported",
        ));
    }
    if column_types.iter().any(|kind| {
        matches!(
            kind,
            SltColumnType::List(_)
                | SltColumnType::Binary
                | SltColumnType::BinaryView
                | SltColumnType::LargeBinary
        )
    }) {
        // Use the same constant-only, declared-schema coercion as CTAS.
        // In particular, [] and [NULL] still need the declared element type.
        let (types, _, rows) =
            prepare_ctas_values(set, original_sql, Some((column_types, nullable)))?;
        if types != column_types {
            return Err(blocked(original_sql, "VALUES differ from declared schema"));
        }
        return Ok(rows);
    }
    values
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .enumerate()
                .map(|(index, expr)| {
                    let kind = &column_types[index];
                    let is_nullable = nullable.get(index).copied().unwrap_or(false);
                    let value = match expr {
                        Expr::Value(value) => match &value.value {
                            SqlValue::Number(number, _) => {
                                parse_numeric_literal(number, kind, original_sql)
                            }
                            SqlValue::Boolean(value) if *kind == SltColumnType::Boolean => {
                                Ok(SltValue::Boolean(*value))
                            }
                            SqlValue::SingleQuotedString(text)
                                if matches!(
                                    kind,
                                    SltColumnType::Date32
                                        | SltColumnType::Time64Nanosecond
                                        | SltColumnType::TimestampNanosecond
                                ) =>
                            {
                                let literal = StringArray::from(vec![text.as_str()]);
                                let array = arrow::compute::cast_with_options(
                                    &literal,
                                    &kind.arrow_type(),
                                    &arrow::compute::CastOptions {
                                        safe: false,
                                        ..Default::default()
                                    },
                                )
                                .map_err(|error| {
                                    blocked(
                                        original_sql,
                                        &format!("invalid temporal literal: {error}"),
                                    )
                                })?;
                                if array.is_null(0) {
                                    return Err(blocked(original_sql, "invalid temporal literal"));
                                }
                                decode_slt_value(array.as_ref(), 0, RowPurpose::Constant)
                                    .map_err(|error| blocked(original_sql, &error))
                            }
                            SqlValue::SingleQuotedString(text)
                                if matches!(
                                    kind,
                                    SltColumnType::Text
                                        | SltColumnType::TextView
                                        | SltColumnType::LargeText
                                        | SltColumnType::TextDictionary(_)
                                ) =>
                            {
                                Ok(SltValue::Text(text.clone()))
                            }
                            SqlValue::Null => Ok(SltValue::Null),
                            _ => Err(blocked(
                                original_sql,
                                "VALUES literal does not match the declared column type",
                            )),
                        },
                        Expr::UnaryOp { op, expr }
                            if matches!(op, UnaryOperator::Minus | UnaryOperator::Plus) =>
                        {
                            let Expr::Value(value) = expr.as_ref() else {
                                return Err(blocked(original_sql, "integer literal expected"));
                            };
                            let SqlValue::Number(number, _) = &value.value else {
                                return Err(blocked(original_sql, "integer literal expected"));
                            };
                            let signed = if matches!(op, UnaryOperator::Minus) {
                                format!("-{number}")
                            } else {
                                number.clone()
                            };
                            parse_numeric_literal(&signed, kind, original_sql)
                        }
                        _ => Err(blocked(
                            original_sql,
                            "VALUES expressions must be integer, text, or NULL literals",
                        )),
                    }?;
                    if value == SltValue::Null && !is_nullable {
                        return Err(blocked(original_sql, "NULL supplied for a NOT NULL column"));
                    }
                    Ok(value)
                })
                .collect()
        })
        .collect()
}

fn parse_decimal128_text(value: &str, precision: u8, scale: u8) -> Option<i128> {
    let (negative, digits) = match value.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, value.strip_prefix('+').unwrap_or(value)),
    };
    let (whole, fractional) = digits.split_once('.').unwrap_or((digits, ""));
    if fractional.len() > usize::from(scale)
        || !fractional.bytes().all(|byte| byte.is_ascii_digit())
        || (!whole.is_empty() && !whole.bytes().all(|byte| byte.is_ascii_digit()))
    {
        return None;
    }
    let whole = if whole.is_empty() { "0" } else { whole };
    let factor = 10_i128.checked_pow(u32::from(scale))?;
    let mut magnitude = whole.parse::<i128>().ok()?.checked_mul(factor)?;
    if !fractional.is_empty() {
        let mut fraction = fractional.to_string();
        fraction.extend(std::iter::repeat_n(
            '0',
            usize::from(scale) - fractional.len(),
        ));
        magnitude = magnitude.checked_add(fraction.parse::<i128>().ok()?)?;
    }
    if magnitude.unsigned_abs().to_string().len() > usize::from(precision) {
        return None;
    }
    if negative {
        magnitude.checked_neg()
    } else {
        Some(magnitude)
    }
}

fn parse_numeric_literal(
    number: &str,
    kind: &SltColumnType,
    sql: &str,
) -> Result<SltValue, AdapterBlocked> {
    let invalid = || {
        blocked(
            sql,
            if *kind == SltColumnType::Int32 {
                "INTEGER literal out of Int32 range"
            } else {
                "numeric literal out of range or incompatible with declared type"
            },
        )
    };
    macro_rules! signed {
        ($ty:ty) => {
            number
                .parse::<$ty>()
                .map(|v| SltValue::Integer(i64::from(v)))
                .map_err(|_| invalid())
        };
    }
    macro_rules! unsigned {
        ($ty:ty) => {
            number
                .parse::<$ty>()
                .map(|v| SltValue::Unsigned(u64::from(v)))
                .map_err(|_| invalid())
        };
    }
    match *kind {
        SltColumnType::Int8 => signed!(i8),
        SltColumnType::Int16 => signed!(i16),
        SltColumnType::Int32 => signed!(i32),
        SltColumnType::Integer => signed!(i64),
        SltColumnType::UInt8 => unsigned!(u8),
        SltColumnType::UInt16 => unsigned!(u16),
        SltColumnType::UInt32 => unsigned!(u32),
        SltColumnType::UInt64 => unsigned!(u64),
        SltColumnType::Float32 => number
            .parse::<f32>()
            .ok()
            .filter(|v| v.is_finite())
            .map(|v| SltValue::Float32(v.to_bits()))
            .ok_or_else(invalid),
        SltColumnType::Float64 => number
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
            .map(|v| SltValue::Float64(v.to_bits()))
            .ok_or_else(invalid),
        SltColumnType::Decimal128 { precision, scale } => {
            parse_decimal128_text(number, precision, scale)
                .map(|n| SltValue::Decimal(n, scale as i8))
                .ok_or_else(invalid)
        }
        SltColumnType::Boolean
        | SltColumnType::Binary
        | SltColumnType::FixedSizeBinary(_)
        | SltColumnType::BinaryView
        | SltColumnType::LargeBinary
        | SltColumnType::Date32
        | SltColumnType::Date64
        | SltColumnType::Time32Second
        | SltColumnType::Time32Millisecond
        | SltColumnType::Time64Microsecond
        | SltColumnType::NativeTimestamp(..)
        | SltColumnType::Time64Nanosecond
        | SltColumnType::TimestampNanosecond
        | SltColumnType::List(_)
        | SltColumnType::Struct(_) => Err(invalid()),
        SltColumnType::Text
        | SltColumnType::TextView
        | SltColumnType::LargeText
        | SltColumnType::TextDictionary(_) => Err(invalid()),
    }
}

fn required_slt_tables<'a>(
    sql: &str,
    tables: &'a [SltTable],
) -> Result<Vec<&'a SltTable>, AdapterBlocked> {
    let Statement::Query(query) = parse_one(sql)? else {
        return Err(blocked(sql, "expected one SELECT query"));
    };
    let names = slt_source_dependencies::source_dependencies(&query)
        .map_err(|reason| blocked(sql, reason))?;
    names
        .iter()
        .map(|name| {
            let table = tables
                .iter()
                .find(|table| table.name.eq_ignore_ascii_case(name))
                .ok_or_else(|| blocked(sql, "SELECT references an unregistered table"))?;
            // Only a referenced source needs a native catalog. CTAS must first
            // finish checking its actual output against the original oracle.
            for (index, kind) in table.types.iter().enumerate() {
                slt_catalog_types(kind).map_err(|ty| {
                    blocked(
                        sql,
                        &format!("unsupported native catalog physical type {ty} for {name}"),
                    )
                })?;
                // Combining batches or appending rows can exhaust a narrow
                // key space even when every individual dictionary was valid.
                if let SltColumnType::TextDictionary(ty) = kind {
                    text_dictionary_array(ty, table.rows.iter().map(|row| &row[index]))
                        .map_err(|error| blocked(sql, &format!("dictionary input: {error}")))?;
                }
            }
            Ok(table)
        })
        .collect()
}

fn declared_table_type(mut name: &str) -> Option<SltColumnType> {
    let mut depth = 0;
    while let Some(base) = name.strip_suffix("[]") {
        depth += 1;
        if depth > SLT_MAX_LIST_DEPTH {
            return None;
        }
        name = base.trim_end();
    }
    if name.contains(['[', ']']) {
        return None;
    }
    let mut kind = match parse_column_type(name)? {
        SltColumnType::Text => SltColumnType::TextView,
        other => other,
    };
    for _ in 0..depth {
        kind = SltColumnType::List(Box::new(kind));
    }
    Some(kind)
}

fn parse_column_type(data_type: &str) -> Option<SltColumnType> {
    let normalized = data_type.to_ascii_uppercase();
    let kind = normalized.trim();
    let decimal = kind
        .strip_prefix("DECIMAL(")
        .or_else(|| kind.strip_prefix("NUMERIC("))
        .and_then(|rest| rest.strip_suffix(')'))
        .and_then(|rest| rest.split_once(','))
        .and_then(|(precision, scale)| {
            Some((
                precision.trim().parse::<u8>().ok()?,
                scale.trim().parse::<u8>().ok()?,
            ))
        })
        .filter(|(precision, scale)| (1..=38).contains(precision) && scale <= precision);
    if kind == "TIME" {
        Some(SltColumnType::Time64Nanosecond)
    } else if kind == "TIMESTAMP" {
        Some(SltColumnType::TimestampNanosecond)
    } else if matches!(kind, "BOOLEAN" | "BOOL") {
        Some(SltColumnType::Boolean)
    } else if let Some((precision, scale)) = decimal {
        Some(SltColumnType::Decimal128 { precision, scale })
    } else if matches!(kind, "TINYINT UNSIGNED" | "UTINYINT") {
        Some(SltColumnType::UInt8)
    } else if matches!(kind, "SMALLINT UNSIGNED" | "USMALLINT") {
        Some(SltColumnType::UInt16)
    } else if matches!(kind, "INT UNSIGNED" | "INTEGER UNSIGNED" | "UINT") {
        Some(SltColumnType::UInt32)
    } else if matches!(kind, "BIGINT UNSIGNED" | "UBIGINT") {
        Some(SltColumnType::UInt64)
    } else if kind == "TINYINT" {
        Some(SltColumnType::Int8)
    } else if kind == "SMALLINT" {
        Some(SltColumnType::Int16)
    } else if kind == "FLOAT" || kind == "REAL" {
        Some(SltColumnType::Float32)
    } else if kind == "DOUBLE" || kind == "DOUBLE PRECISION" {
        Some(SltColumnType::Float64)
    } else if data_type.eq_ignore_ascii_case("BIGINT") {
        Some(SltColumnType::Integer)
    } else if data_type.eq_ignore_ascii_case("INTEGER") || data_type.eq_ignore_ascii_case("INT") {
        Some(SltColumnType::Int32)
    } else if data_type.eq_ignore_ascii_case("TEXT")
        || data_type.eq_ignore_ascii_case("STRING")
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

fn slt_catalog_types(
    kind: &SltColumnType,
) -> Result<(VelorixLogicalTypeV1, ArrowPhysicalTypeV1), DataType> {
    Ok(match kind {
        SltColumnType::Struct(fields) => {
            use velorix_core::relation::{ArrowStructFieldV1, VelorixStructFieldV1};
            let mut logical = Vec::with_capacity(fields.len());
            let mut physical = Vec::with_capacity(fields.len());
            for (i, (kind, nullable)) in fields.iter().enumerate() {
                let (logical_type, physical_arrow_type) = slt_catalog_types(kind)?;
                logical.push(VelorixStructFieldV1 {
                    name: format!("c{i}"),
                    logical_type,
                    nullable: *nullable,
                });
                physical.push(ArrowStructFieldV1 {
                    name: format!("c{i}"),
                    physical_arrow_type,
                    nullable: *nullable,
                });
            }
            (
                VelorixLogicalTypeV1::Struct { fields: logical },
                ArrowPhysicalTypeV1::Struct { fields: physical },
            )
        }
        SltColumnType::List(element) => {
            let (logical, physical) = slt_catalog_types(element)?;
            (
                VelorixLogicalTypeV1::Array {
                    element_type: Box::new(logical),
                },
                ArrowPhysicalTypeV1::List {
                    element_type: Box::new(physical),
                },
            )
        }
        SltColumnType::Boolean => (VelorixLogicalTypeV1::Bool, ArrowPhysicalTypeV1::Boolean),
        SltColumnType::Integer => (VelorixLogicalTypeV1::Int64, ArrowPhysicalTypeV1::Int64),
        SltColumnType::Int8 => (VelorixLogicalTypeV1::Int8, ArrowPhysicalTypeV1::Int8),
        SltColumnType::Int16 => (VelorixLogicalTypeV1::Int16, ArrowPhysicalTypeV1::Int16),
        SltColumnType::Int32 => (VelorixLogicalTypeV1::Int32, ArrowPhysicalTypeV1::Int32),
        SltColumnType::Date32 => (VelorixLogicalTypeV1::Date, ArrowPhysicalTypeV1::Date32),
        SltColumnType::NativeTimestamp(arrow::datatypes::TimeUnit::Nanosecond, zone) => {
            let timezone = zone.as_deref().map(str::to_owned);
            (
                VelorixLogicalTypeV1::Timestamp {
                    timezone: timezone.clone(),
                },
                ArrowPhysicalTypeV1::TimestampNanosecond { timezone },
            )
        }
        // Catalog V1 cannot register these units. Never rescale the input
        // or claim a nanosecond layout simply because the SQL type matches.
        SltColumnType::Date64
        | SltColumnType::Time32Second
        | SltColumnType::Time32Millisecond
        | SltColumnType::Time64Microsecond
        | SltColumnType::NativeTimestamp(..) => return Err(kind.arrow_type()),
        SltColumnType::Time64Nanosecond => (
            VelorixLogicalTypeV1::Time,
            ArrowPhysicalTypeV1::Time64Nanosecond,
        ),
        SltColumnType::TimestampNanosecond => (
            VelorixLogicalTypeV1::Timestamp { timezone: None },
            ArrowPhysicalTypeV1::TimestampNanosecond { timezone: None },
        ),
        SltColumnType::UInt8 => (VelorixLogicalTypeV1::UInt8, ArrowPhysicalTypeV1::UInt8),
        SltColumnType::UInt16 => (VelorixLogicalTypeV1::UInt16, ArrowPhysicalTypeV1::UInt16),
        SltColumnType::UInt32 => (VelorixLogicalTypeV1::UInt32, ArrowPhysicalTypeV1::UInt32),
        SltColumnType::UInt64 => (VelorixLogicalTypeV1::UInt64, ArrowPhysicalTypeV1::UInt64),
        SltColumnType::Float32 => (VelorixLogicalTypeV1::Float32, ArrowPhysicalTypeV1::Float32),
        SltColumnType::Float64 => (VelorixLogicalTypeV1::Float64, ArrowPhysicalTypeV1::Float64),
        SltColumnType::Decimal128 { precision, scale } => (
            VelorixLogicalTypeV1::Decimal {
                precision: *precision,
                scale: *scale,
            },
            ArrowPhysicalTypeV1::Decimal128 {
                precision: *precision,
                scale: *scale,
            },
        ),
        SltColumnType::Binary => (VelorixLogicalTypeV1::Varbinary, ArrowPhysicalTypeV1::Binary),
        SltColumnType::FixedSizeBinary(width) if *width > 0 => {
            let length = *width as u32;
            (
                VelorixLogicalTypeV1::Binary { length },
                ArrowPhysicalTypeV1::FixedSizeBinary { length },
            )
        }
        // Never substitute variable-width Binary for a different Arrow layout.
        SltColumnType::FixedSizeBinary(_)
        | SltColumnType::BinaryView
        | SltColumnType::LargeBinary => return Err(kind.arrow_type()),
        SltColumnType::Text => (VelorixLogicalTypeV1::Utf8, ArrowPhysicalTypeV1::Utf8),
        SltColumnType::LargeText => (VelorixLogicalTypeV1::Utf8, ArrowPhysicalTypeV1::LargeUtf8),
        SltColumnType::TextView => (VelorixLogicalTypeV1::Utf8, ArrowPhysicalTypeV1::Utf8View),
        SltColumnType::TextDictionary(ty) => {
            let DataType::Dictionary(key, value) = ty else {
                return Err(ty.clone());
            };
            let key_type = match (key.as_ref(), value.as_ref()) {
                (DataType::Int8, DataType::Utf8) => DictionaryKeyTypeV1::Int8,
                (DataType::Int16, DataType::Utf8) => DictionaryKeyTypeV1::Int16,
                (DataType::Int32, DataType::Utf8) => DictionaryKeyTypeV1::Int32,
                (DataType::Int64, DataType::Utf8) => DictionaryKeyTypeV1::Int64,
                (DataType::UInt8, DataType::Utf8) => DictionaryKeyTypeV1::UInt8,
                (DataType::UInt16, DataType::Utf8) => DictionaryKeyTypeV1::UInt16,
                (DataType::UInt32, DataType::Utf8) => DictionaryKeyTypeV1::UInt32,
                (DataType::UInt64, DataType::Utf8) => DictionaryKeyTypeV1::UInt64,
                _ => return Err(ty.clone()),
            };
            (
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::DictionaryUtf8 {
                    key_type,
                    ordered: false,
                },
            )
        }
    })
}

fn register_slt_relation(table: &SltTable) -> VelorixRelationCatalogV1 {
    let weight_column = slt_weight_column_name(&table.columns);
    let columns = table
        .columns
        .iter()
        .zip(&table.types)
        .zip(&table.nullable)
        .enumerate()
        .map(|(ordinal, ((name, kind), nullable))| {
            let (logical_type, physical_arrow_type) =
                slt_catalog_types(kind).expect("required_slt_tables checked the catalog layout");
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
            primary_key_column_ids: Vec::new(),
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
    let source = slt_oracle_source_batch(table);
    let mut fields = source
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect::<Vec<_>>();
    fields.push(Field::new(
        slt_weight_column_name(&table.columns),
        DataType::Int64,
        false,
    ));
    let mut arrays = source.columns().to_vec();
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

fn slt_source_schema(table: &SltTable) -> Arc<Schema> {
    let fields = table
        .columns
        .iter()
        .zip(&table.types)
        .zip(&table.nullable)
        .map(|((name, kind), nullable)| Field::new(name, kind.arrow_type(), *nullable))
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

fn slt_oracle_source_batch(table: &SltTable) -> RecordBatch {
    let arrays = table
        .columns
        .iter()
        .enumerate()
        .map(|(index, _)| slt_column_array(table, index))
        .collect();
    RecordBatch::try_new(slt_source_schema(table), arrays).unwrap()
}

fn slt_column_array(table: &SltTable, index: usize) -> ArrayRef {
    slt_values_array(
        &table.types[index],
        table.rows.iter().map(|row| &row[index]),
    )
}

fn fixed_binary_array<'a>(
    width: i32,
    values: impl Iterator<Item = &'a SltValue>,
) -> Result<ArrayRef, String> {
    if width <= 0 {
        return Err(format!("invalid FixedSizeBinary width {width}"));
    }
    // The schema supplies the width even for empty and entirely NULL batches.
    // Append directly: no string decoding, padding, truncation or safe casts.
    let mut builder = arrow::array::FixedSizeBinaryBuilder::with_capacity(0, width);
    for value in values {
        match value {
            SltValue::Binary(bytes) => builder
                .append_value(bytes)
                .map_err(|error| format!("invalid FixedSizeBinary({width}) cell: {error}"))?,
            SltValue::Null => builder.append_null(),
            _ => return Err(format!("expected FixedSizeBinary({width}) cell")),
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn text_dictionary_array<'a>(
    ty: &DataType,
    values: impl Iterator<Item = &'a SltValue>,
) -> Result<ArrayRef, arrow::error::ArrowError> {
    let strings = StringArray::from_iter(values.map(|value| match value {
        SltValue::Text(text) => Some(text.as_str()),
        SltValue::Null => None,
        _ => unreachable!("value validated against column type"),
    }));
    arrow::compute::cast_with_options(
        &strings,
        ty,
        &arrow::compute::CastOptions {
            safe: false,
            ..Default::default()
        },
    )
}

fn slt_values_array<'a>(
    kind: &SltColumnType,
    values: impl Iterator<Item = &'a SltValue>,
) -> ArrayRef {
    use arrow::array::*;
    macro_rules! array {
        ($array:ty, $variant:ident, $convert:expr) => {{
            Arc::new(<$array>::from(
                values
                    .map(|value| match value {
                        SltValue::$variant(value) => Some(($convert)(*value)),
                        SltValue::Null => None,
                        _ => unreachable!("value validated against column type"),
                    })
                    .collect::<Vec<_>>(),
            )) as ArrayRef
        }};
    }
    match *kind {
        SltColumnType::Struct(ref fields) => {
            let DataType::Struct(layout) = kind.arrow_type() else {
                unreachable!()
            };
            let mut children = vec![Vec::new(); fields.len()];
            let mut valid = Vec::new();
            for value in values {
                match value {
                    SltValue::Struct(items, _) if items.len() == fields.len() => {
                        valid.push(true);
                        for (child, item) in children.iter_mut().zip(items) {
                            child.push(item);
                        }
                    }
                    SltValue::Null => {
                        valid.push(false);
                        for child in &mut children {
                            child.push(&SltValue::Null);
                        }
                    }
                    _ => unreachable!("value validated against positional struct"),
                }
            }
            let columns = fields
                .iter()
                .zip(children)
                .map(|((kind, _), items)| slt_values_array(kind, items.into_iter()))
                .collect();
            Arc::new(StructArray::new(
                layout,
                columns,
                Some(arrow::buffer::NullBuffer::from(valid)),
            ))
        }
        SltColumnType::List(ref element) => {
            let mut children: Vec<&SltValue> = Vec::new();
            let mut valid = Vec::new();
            let offsets =
                arrow::buffer::OffsetBuffer::<i32>::from_lengths(values.map(|value| match value {
                    SltValue::List(items, _) => {
                        valid.push(true);
                        children.extend(items);
                        items.len()
                    }
                    SltValue::Null => {
                        valid.push(false);
                        0
                    }
                    _ => unreachable!("value validated against column type"),
                }));
            Arc::new(ListArray::new(
                Arc::new(Field::new("item", element.arrow_type(), true)),
                offsets,
                slt_values_array(element, children.into_iter()),
                Some(arrow::buffer::NullBuffer::from(valid)),
            ))
        }
        SltColumnType::Boolean => array!(BooleanArray, Boolean, |v| v),
        SltColumnType::Int8 => array!(Int8Array, Integer, |v| i8::try_from(v).unwrap()),
        SltColumnType::Int16 => array!(Int16Array, Integer, |v| i16::try_from(v).unwrap()),
        SltColumnType::Int32 => array!(Int32Array, Integer, |v| i32::try_from(v).unwrap()),
        SltColumnType::Date32 => array!(Date32Array, Integer, |v| i32::try_from(v).unwrap()),
        SltColumnType::Date64 => array!(Date64Array, Integer, |v| v),
        SltColumnType::Time32Second => {
            array!(Time32SecondArray, Integer, |v| i32::try_from(v).unwrap())
        }
        SltColumnType::Time32Millisecond => {
            array!(Time32MillisecondArray, Integer, |v| i32::try_from(v)
                .unwrap())
        }
        SltColumnType::Time64Microsecond => array!(Time64MicrosecondArray, Integer, |v| v),
        SltColumnType::Time64Nanosecond => array!(Time64NanosecondArray, Integer, |v| v),
        SltColumnType::TimestampNanosecond => array!(TimestampNanosecondArray, Integer, |v| v),
        SltColumnType::NativeTimestamp(unit, ref zone) => {
            use arrow::datatypes::TimeUnit;
            let ticks = values.map(|value| match value {
                SltValue::Integer(v) => Some(*v),
                SltValue::Null => None,
                _ => unreachable!("native CTAS timestamp must contain epoch ticks"),
            });
            match unit {
                TimeUnit::Second => {
                    Arc::new(TimestampSecondArray::from_iter(ticks).with_timezone_opt(zone.clone()))
                }
                TimeUnit::Millisecond => Arc::new(
                    TimestampMillisecondArray::from_iter(ticks).with_timezone_opt(zone.clone()),
                ),
                TimeUnit::Microsecond => Arc::new(
                    TimestampMicrosecondArray::from_iter(ticks).with_timezone_opt(zone.clone()),
                ),
                TimeUnit::Nanosecond => Arc::new(
                    TimestampNanosecondArray::from_iter(ticks).with_timezone_opt(zone.clone()),
                ),
            }
        }
        SltColumnType::Integer => array!(Int64Array, Integer, |v| v),
        SltColumnType::UInt8 => array!(UInt8Array, Unsigned, |v| u8::try_from(v).unwrap()),
        SltColumnType::UInt16 => array!(UInt16Array, Unsigned, |v| u16::try_from(v).unwrap()),
        SltColumnType::UInt32 => array!(UInt32Array, Unsigned, |v| u32::try_from(v).unwrap()),
        SltColumnType::UInt64 => array!(UInt64Array, Unsigned, |v| v),
        SltColumnType::Float32 => array!(Float32Array, Float32, f32::from_bits),
        SltColumnType::Float64 => array!(Float64Array, Float64, f64::from_bits),
        SltColumnType::Decimal128 { precision, scale } => Arc::new(
            Decimal128Array::from(
                values
                    .map(|value| match value {
                        SltValue::Decimal(value, actual_scale) if *actual_scale == scale as i8 => {
                            Some(*value)
                        }
                        SltValue::Null => None,
                        _ => unreachable!("value validated against column type"),
                    })
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(precision, i8::try_from(scale).unwrap())
            .unwrap(),
        ),
        SltColumnType::FixedSizeBinary(width) => {
            fixed_binary_array(width, values).expect("fixed binary rows validated during CTAS")
        }
        SltColumnType::Binary | SltColumnType::BinaryView | SltColumnType::LargeBinary => {
            let bytes = values.map(|value| match value {
                SltValue::Binary(value) => Some(value.as_slice()),
                SltValue::Null => None,
                _ => unreachable!("value validated against column type"),
            });
            match kind {
                SltColumnType::LargeBinary => Arc::new(LargeBinaryArray::from_iter(bytes)),
                SltColumnType::BinaryView => Arc::new(BinaryViewArray::from_iter(bytes)),
                _ => Arc::new(BinaryArray::from_iter(bytes)),
            }
        }
        SltColumnType::TextDictionary(ref ty) => text_dictionary_array(ty, values)
            .expect("required_slt_tables checked dictionary encoding"),
        SltColumnType::Text | SltColumnType::TextView | SltColumnType::LargeText => {
            let strings = values
                .map(|value| match value {
                    SltValue::Text(value) => Some(value.as_str()),
                    SltValue::Null => None,
                    _ => unreachable!("value validated against column type"),
                })
                .collect::<Vec<_>>();
            if *kind == SltColumnType::LargeText {
                Arc::new(arrow::array::LargeStringArray::from(strings))
            } else if *kind == SltColumnType::TextView {
                Arc::new(StringViewArray::from(strings))
            } else {
                Arc::new(StringArray::from(strings))
            }
        }
    }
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
    schema: &RelationSchema,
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
        validate_slt_physical_schema(schema, batch.schema().as_ref())?;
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

fn validate_slt_physical_schema(
    expected: &RelationSchema,
    actual: &Schema,
) -> Result<(), DynError> {
    if expected.columns.len() != actual.fields().len() {
        return Err("SLT_TYPE_MISMATCH: runtime output column count differs from oracle".into());
    }
    for (column, field) in expected.columns.iter().zip(actual.fields()) {
        if column.data_type == SqlDataType::Null && (!column.nullable || !field.is_nullable()) {
            return Err(format!(
                "SLT_TYPE_MISMATCH: Null column {} requires nullable native and Arrow fields",
                column.name
            )
            .into());
        }
        if slt_canonical_output_type(field.data_type()).as_ref() != Ok(&column.data_type) {
            return Err(format!(
                "SLT_TYPE_MISMATCH: runtime column {} has Arrow type {} but oracle requires {:?}",
                column.name,
                field.data_type(),
                column.data_type
            )
            .into());
        }
    }
    Ok(())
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
    decode_slt_rows(batches, RowPurpose::Result)
}

#[derive(Clone, Copy)]
enum RowPurpose {
    Result,
    Fixture,
    Constant,
}

fn decode_slt_rows(batches: &[RecordBatch], purpose: RowPurpose) -> Result<SltRows, String> {
    batches.iter().try_fold(Vec::new(), |mut rows, batch| {
        // Check even empty batches and NULL parents before descending into values.
        for array in batch.columns() {
            slt_list_shape(array.data_type(), matches!(purpose, RowPurpose::Result))?;
        }
        let batch_rows = (0..batch.num_rows())
            .map(|row| {
                batch
                    .columns()
                    .iter()
                    .map(|array| decode_slt_value(array.as_ref(), row, purpose))
                    .collect::<Result<Vec<_>, _>>()
            })
            .collect::<Result<Vec<_>, _>>()?;
        rows.extend(batch_rows);
        Ok(rows)
    })
}

fn decode_slt_list(
    array: &dyn Array,
    row: usize,
    children: ArrayRef,
    purpose: RowPurpose,
) -> Result<SltValue, String> {
    let items = (0..children.len())
        .map(|index| decode_slt_value(children.as_ref(), index, purpose))
        .collect::<Result<Vec<_>, _>>()?;
    let options = FormatOptions::default().with_null("NULL");
    let formatter = ArrayFormatter::try_new(array, &options)
        .map_err(|error| format!("format list output: {error}"))?;
    Ok(SltValue::List(items, formatter.value(row).to_string()))
}

fn decode_slt_value(
    array: &dyn Array,
    row: usize,
    purpose: RowPurpose,
) -> Result<SltValue, String> {
    // Explicit constants and computed results carry Arrow float bits. Keep
    // external fixture admission separate from SQL result normalization.
    let allow_nan = !matches!(purpose, RowPurpose::Fixture);
    if let DataType::FixedSizeBinary(width) = array.data_type() {
        if *width <= 0 {
            return Err(format!("invalid FixedSizeBinary width {width}"));
        }
        let values = array
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
            .ok_or("invalid FixedSizeBinary array")?;
        return Ok(if values.is_null(row) {
            SltValue::Null
        } else {
            SltValue::Binary(values.value(row).to_vec())
        });
    }
    // NullArray has no physical validity bitmap: every slot is logically NULL.
    if array.data_type() == &DataType::Null || array.is_null(row) {
        return Ok(SltValue::Null);
    }
    if let Some(values) = array.as_any().downcast_ref::<arrow::array::BinaryArray>() {
        return Ok(SltValue::Binary(values.value(row).to_vec()));
    }
    if let Some(values) = array
        .as_any()
        .downcast_ref::<arrow::array::LargeBinaryArray>()
    {
        return Ok(SltValue::Binary(values.value(row).to_vec()));
    }
    if let Some(values) = array
        .as_any()
        .downcast_ref::<arrow::array::BinaryViewArray>()
    {
        return Ok(SltValue::Binary(values.value(row).to_vec()));
    }
    if let Some(lists) = array.as_any().downcast_ref::<arrow::array::ListArray>() {
        return decode_slt_list(array, row, lists.value(row), purpose);
    }
    if let Some(values) = array.as_any().downcast_ref::<arrow::array::StructArray>() {
        let items = values
            .columns()
            .iter()
            .map(|child| decode_slt_value(child.as_ref(), row, purpose))
            .collect::<Result<Vec<_>, _>>()?;
        let options = FormatOptions::default().with_null("NULL");
        let formatter = ArrayFormatter::try_new(array, &options)
            .map_err(|error| format!("format struct output: {error}"))?;
        return Ok(SltValue::Struct(items, formatter.value(row).to_string()));
    }
    // Decode the original oracle offsets and fixed strides at every level.
    // Casting here would repeat the very conversion the oracle must check.
    if matches!(purpose, RowPurpose::Result) {
        if let Some(lists) = array
            .as_any()
            .downcast_ref::<arrow::array::LargeListArray>()
        {
            return decode_slt_list(array, row, lists.value(row), purpose);
        }
        if let Some(lists) = array
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeListArray>()
        {
            return decode_slt_list(array, row, lists.value(row), purpose);
        }
    }
    if let Some(strings) = array.as_any().downcast_ref::<StringArray>() {
        return Ok(SltValue::Text(strings.value(row).to_string()));
    }
    if let Some(values) = array.as_any().downcast_ref::<arrow::array::BooleanArray>() {
        return Ok(SltValue::Boolean(values.value(row)));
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
    if let arrow::datatypes::DataType::Dictionary(_, value_type) = array.data_type() {
        if matches!(
            value_type.as_ref(),
            arrow::datatypes::DataType::Utf8
                | arrow::datatypes::DataType::LargeUtf8
                | arrow::datatypes::DataType::Utf8View
        ) {
            let cast = arrow::compute::cast(array, &arrow::datatypes::DataType::Utf8)
                .map_err(|e| format!("dictionary string cast failed: {e}"))?;
            if let Some(strings) = cast.as_any().downcast_ref::<StringArray>() {
                if strings.is_null(row) {
                    return Ok(SltValue::Null);
                }
                return Ok(SltValue::Text(strings.value(row).to_string()));
            }
        }
    }
    macro_rules! unsigned {
        ($ty:ty) => {
            if let Some(values) = array.as_any().downcast_ref::<$ty>() {
                return Ok(SltValue::Unsigned(u64::from(values.value(row))));
            }
        };
    }
    unsigned!(arrow::array::UInt8Array);
    unsigned!(arrow::array::UInt16Array);
    unsigned!(arrow::array::UInt32Array);
    unsigned!(arrow::array::UInt64Array);
    if let Some(values) = array.as_any().downcast_ref::<arrow::array::Float32Array>() {
        let value = values.value(row);
        return if !allow_nan && value.is_nan() {
            Err(format!("non-finite Float32 value at row {row}"))
        } else {
            Ok(SltValue::Float32(value.to_bits()))
        };
    }
    if let Some(values) = array.as_any().downcast_ref::<arrow::array::Float64Array>() {
        let value = values.value(row);
        return if !allow_nan && value.is_nan() {
            Err(format!("non-finite Float64 value at row {row}"))
        } else {
            Ok(SltValue::Float64(value.to_bits()))
        };
    }
    // Keep physical epoch units on input; only render dates when comparing results.
    if matches!(purpose, RowPurpose::Fixture | RowPurpose::Constant) {
        use arrow::datatypes::TimeUnit;
        macro_rules! ticks {
            ($ty:ident) => {{
                let values = array
                    .as_any()
                    .downcast_ref::<arrow::array::$ty>()
                    .ok_or_else(|| format!("invalid {} array", array.data_type()))?;
                return Ok(SltValue::Integer(values.value(row).into()));
            }};
        }
        match array.data_type() {
            DataType::Date32 => ticks!(Date32Array),
            DataType::Date64 => ticks!(Date64Array),
            DataType::Time32(TimeUnit::Second) => ticks!(Time32SecondArray),
            DataType::Time32(TimeUnit::Millisecond) => ticks!(Time32MillisecondArray),
            DataType::Time64(TimeUnit::Microsecond) => ticks!(Time64MicrosecondArray),
            DataType::Time64(TimeUnit::Nanosecond) => ticks!(Time64NanosecondArray),
            DataType::Timestamp(TimeUnit::Second, _) => ticks!(TimestampSecondArray),
            DataType::Timestamp(TimeUnit::Millisecond, _) => ticks!(TimestampMillisecondArray),
            DataType::Timestamp(TimeUnit::Microsecond, _) => ticks!(TimestampMicrosecondArray),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => ticks!(TimestampNanosecondArray),
            _ => {}
        }
    }
    if let DataType::Decimal128(_, scale) = array.data_type() {
        let decimal = array
            .as_any()
            .downcast_ref::<arrow::array::Decimal128Array>()
            .ok_or("invalid Decimal128 array")?;
        return Ok(SltValue::Decimal(decimal.value(row), *scale));
    }
    if matches!(
        array.data_type(),
        DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
    ) {
        let formatter = ArrayFormatter::try_new(array, &FormatOptions::default())
            .map_err(|error| format!("format typed output: {error}"))?;
        return Ok(SltValue::Text(formatter.value(row).to_string()));
    }
    integer_value(array, row).map(SltValue::Integer)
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

// Only a terminal oracle result may contain noncanonical list layouts.
// Mirror the bounded source-free cast surface, not every Arrow scalar that
// happens to have a SQL representation (e.g. dictionary strings or decimals).
fn slt_list_shape(mut ty: &DataType, oracle: bool) -> Result<(usize, &DataType), String> {
    let mut depth = 0;
    let mut converted = false;
    let mut standard_fields = true;
    loop {
        let child = match ty {
            DataType::List(child) => child,
            DataType::LargeList(child) if oracle => {
                converted = true;
                child
            }
            DataType::FixedSizeList(child, width)
                if oracle
                    && *width > 0
                    && *width as usize <= velorix_core::view_contract::MAX_SQL_TYPE_NODES =>
            {
                converted = true;
                child
            }
            DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_) => return Err("unsupported list layout".into()),
            _ => break,
        };
        depth += 1;
        if depth > SLT_MAX_LIST_DEPTH {
            return Err("list output exceeds maximum nesting depth".into());
        }
        standard_fields &=
            child.name() == "item" && child.is_nullable() && child.metadata().is_empty();
        ty = child.data_type();
    }
    if matches!(ty, DataType::Struct(_))
        && (!standard_fields || positional_values_type(ty, depth).is_none())
    {
        return Err("unsupported positional struct layout".into());
    }
    if converted {
        let supported = ty.is_integer()
            || matches!(
                ty,
                DataType::Float32
                    | DataType::Float64
                    | DataType::Boolean
                    | DataType::Utf8
                    | DataType::Utf8View
            );
        if !standard_fields || !supported {
            return Err("unsupported oracle list child".into());
        }
    }
    Ok((depth, ty))
}

fn slt_output_data_type(data_type: &DataType) -> Result<SqlDataType, String> {
    slt_output_type_for_layout(data_type, true)
}

fn slt_canonical_output_type(data_type: &DataType) -> Result<SqlDataType, String> {
    slt_output_type_for_layout(data_type, false)
}

fn slt_output_type_for_layout(data_type: &DataType, oracle: bool) -> Result<SqlDataType, String> {
    let (depth, leaf) = slt_list_shape(data_type, oracle)?;
    let mut ty = slt_scalar_output_type(leaf)?;
    for _ in 0..depth {
        ty = SqlDataType::Array {
            element_type: Box::new(ty),
        };
    }
    Ok(ty)
}

fn slt_scalar_output_type(data_type: &DataType) -> Result<SqlDataType, String> {
    match data_type {
        // slt_list_shape validated the complete positional layout before
        // descending, even for empty batches or a NULL parent.
        DataType::Struct(fields) => Ok(SqlDataType::Struct {
            fields: fields
                .iter()
                .map(|field| {
                    Ok(velorix_core::view_contract::SqlStructField {
                        name: field.name().clone(),
                        data_type: slt_canonical_output_type(field.data_type())?,
                        nullable: field.is_nullable(),
                    })
                })
                .collect::<Result<Vec<_>, String>>()?,
        }),
        DataType::Null => Ok(SqlDataType::Null),
        DataType::Boolean => Ok(SqlDataType::Bool),
        DataType::Int8 => Ok(SqlDataType::Int8),
        DataType::Int16 => Ok(SqlDataType::Int16),
        DataType::Int32 => Ok(SqlDataType::Int32),
        DataType::Int64 => Ok(SqlDataType::Int64),
        DataType::UInt8 => Ok(SqlDataType::UInt8),
        DataType::UInt16 => Ok(SqlDataType::UInt16),
        DataType::UInt32 => Ok(SqlDataType::UInt32),
        DataType::UInt64 => Ok(SqlDataType::UInt64),
        DataType::Float32 => Ok(SqlDataType::Float32),
        DataType::Float64 => Ok(SqlDataType::Float64),
        DataType::Decimal128(precision, scale) if *scale >= 0 => Ok(SqlDataType::Decimal {
            precision: *precision,
            scale: *scale as u8,
        }),
        DataType::FixedSizeBinary(width) if *width > 0 => Ok(SqlDataType::Binary {
            length: *width as u32,
        }),
        DataType::Binary | DataType::BinaryView | DataType::LargeBinary => {
            Ok(SqlDataType::Varbinary)
        }
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => Ok(SqlDataType::Utf8),
        DataType::Dictionary(_, value_type)
            if matches!(
                value_type.as_ref(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) =>
        {
            Ok(SqlDataType::Utf8)
        }
        DataType::Date32 | DataType::Date64 => Ok(SqlDataType::Date),
        DataType::Time32(_) | DataType::Time64(_) => Ok(SqlDataType::Time),
        DataType::Timestamp(_, timezone) => Ok(SqlDataType::Timestamp {
            timezone: timezone.as_deref().map(str::to_owned),
        }),
        other => Err(format!("unsupported output type {other}")),
    }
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
            let data_type = slt_canonical_output_type(field.data_type())?;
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

#[tokio::test]
async fn grouped_int8_float64_min_max_unaliased_and_aliased() {
    let f = |value: f64| SltValue::Float64(value.to_bits());
    let table = SltTable {
        name: "aggregate_test_100".into(),
        columns: vec!["c2".into(), "c12".into()],
        types: vec![SltColumnType::Int8, SltColumnType::Float64],
        nullable: vec![false, true],
        rows: vec![
            vec![SltValue::Integer(1), f(1.5)],
            vec![SltValue::Integer(1), f(1.5)],
            vec![SltValue::Integer(1), f(3.5)],
            vec![SltValue::Integer(1), SltValue::Null],
            vec![SltValue::Integer(2), f(-2.0)],
            vec![SltValue::Integer(2), SltValue::Null],
        ],
        external: true,
    };
    let expected = vec![
        vec![SltValue::Integer(1), f(1.5), f(3.5)],
        vec![SltValue::Integer(2), f(-2.0), f(-2.0)],
    ];
    for sql in [
        "SELECT c2, MIN(c12), MAX(c12) FROM aggregate_test_100 GROUP BY c2",
        "SELECT c2 AS grp, MIN(c12) AS lo, MAX(c12) AS hi FROM aggregate_test_100 GROUP BY c2",
    ] {
        let case = AdaptedCase {
            tables: vec![table.clone()],
            setup_sql: vec![],
            query_sql: sql.into(),
            expected: expected.clone(),
            expected_raw: render_slt_rows(&expected),
            expected_types: "IRR".into(),
            sort_mode: QuerySortMode::RowSort,
        };
        assert_eq!(execute_case(&case).await.unwrap(), expected, "{sql}");
    }
}

#[tokio::test]
async fn grouped_aggregate_uses_the_full_composite_group_key() {
    let fixture = r#"statement ok
CREATE TABLE metrics (g TINYINT NOT NULL, label TEXT NOT NULL, reading DOUBLE) AS VALUES
    (1, 'east', 1.5), (1, 'east', NULL), (1, 'west', 4.5),
    (2, 'east', 2.5), (1, 'west', 4.5), (3, 'south', NULL);

query ITRR rowsort
SELECT g, label, MIN(reading), MAX(reading) FROM metrics GROUP BY g, label;
----
1 east 1.5 1.5
1 west 4.5 4.5
2 east 2.5 2.5
3 south NULL NULL
"#;
    let report = run_slt_fixture(fixture).await;

    assert_eq!(report.query_block_count, Some(1));
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    assert_eq!(report.counts.reject, 0, "{:?}", report.records);
    assert_eq!(report.counts.mismatch, 0, "{:?}", report.records);
    assert_eq!(report.counts.adapter_blocked, 0, "{:?}", report.records);
}

async fn check_join(
    runtime: &(dyn StandingProgramRuntime + Send),
    identity: &StandingProgramIdentity,
    output: &RelationSchema,
    sql: &str,
    left: &SltTable,
    right: &SltTable,
    epoch: u64,
) {
    let oracle = SessionContext::new();
    oracle
        .register_batch("l", slt_oracle_source_batch(left))
        .unwrap();
    oracle
        .register_batch("r", slt_oracle_source_batch(right))
        .unwrap();
    let mut expected =
        read_slt_rows(&oracle.sql(sql).await.unwrap().collect().await.unwrap()).unwrap();
    let mut actual = snapshot_slt_rows(
        runtime,
        identity,
        &identity.view_ids[0],
        output,
        "IIIIIIIRT",
        epoch,
    )
    .unwrap();
    expected.sort();
    actual.sort();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn typed_join_full_payload_survives_retraction_and_arrow_restart() {
    let columns = ["k", "i8", "i16", "i32", "u8", "u16", "u32", "u64", "f32"];
    let types = vec![
        SltColumnType::Text,
        SltColumnType::Int8,
        SltColumnType::Int16,
        SltColumnType::Int32,
        SltColumnType::UInt8,
        SltColumnType::UInt16,
        SltColumnType::UInt32,
        SltColumnType::UInt64,
        SltColumnType::Float32,
    ];
    let row = |key: &str| {
        vec![
            SltValue::Text(key.into()),
            SltValue::Integer(i8::MIN.into()),
            SltValue::Integer(i16::MAX.into()),
            SltValue::Integer(i32::MIN.into()),
            SltValue::Unsigned(u8::MAX.into()),
            SltValue::Unsigned(u16::MAX.into()),
            SltValue::Unsigned(u32::MAX.into()),
            SltValue::Unsigned(u64::MAX),
            SltValue::Float32(1.25_f32.to_bits()),
        ]
    };
    let table = |name: &str, rows: SltRows| SltTable {
        name: name.into(),
        columns: columns.iter().map(|s| (*s).into()).collect(),
        types: types.clone(),
        nullable: vec![false, true, true, true, true, true, true, true, true],
        rows,
        external: false,
    };
    let mut null_row = row("unmatched");
    for value in &mut null_row[1..] {
        *value = SltValue::Null;
    }
    let mut left = table("l", vec![row("match"), row("match"), null_row.clone()]);
    let mut right = table("r", vec![row("match")]);
    let catalogs = vec![register_slt_relation(&left), register_slt_relation(&right)];
    let inputs = catalogs
        .iter()
        .map(catalog_input_relation_schema)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let sql = "SELECT l.i8, l.i16, l.i32, l.u8, l.u16, l.u32, l.u64, l.f32, r.k FROM l LEFT JOIN r ON l.k = r.k";
    let oracle = SessionContext::new();
    oracle
        .register_batch("l", slt_oracle_source_batch(&left))
        .unwrap();
    oracle
        .register_batch("r", slt_oracle_source_batch(&right))
        .unwrap();
    let frame = oracle.sql(sql).await.unwrap();
    let mut output = output_relation_schema(&inputs[0], frame.schema(), sql).unwrap();
    let join = validate_supported_typed_join_project_sql(sql, &catalogs).unwrap();
    for (column, projection) in output.columns.iter_mut().zip(&join.projection) {
        column.name = projection.output_name.clone();
    }
    output.primary_key.clear();
    let plan = lower_supported_sql_to_logical_plan(sql, &catalogs, &output).unwrap();
    let identity = standing_identity(sql, &output.relation_id);
    let mut invalid_inputs = inputs.clone();
    invalid_inputs[0].columns[1].data_type = SqlDataType::Int64;
    assert!(create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        &catalogs,
        plan.clone(),
        &invalid_inputs,
        std::slice::from_ref(&output),
    )
    .is_err());
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        &catalogs,
        plan,
        &inputs,
        std::slice::from_ref(&output),
    )
    .unwrap();
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("initial").unwrap(),
            vec![
                slt_relation_delta(&catalogs[0], &left, &[1, 1, 1], 0, 3),
                slt_relation_delta(&catalogs[1], &right, &[1], 0, 1),
            ],
        )
        .unwrap();
    check_join(runtime.as_ref(), &identity, &output, sql, &left, &right, 1).await;
    let retract = table("l", vec![row("match")]);
    runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("retract").unwrap(),
            vec![slt_relation_delta(&catalogs[0], &retract, &[-1], 3, 4)],
        )
        .unwrap();
    left.rows.remove(0);
    check_join(runtime.as_ref(), &identity, &output, sql, &left, &right, 2).await;
    let mut checkpoint = runtime.checkpoint().unwrap();
    let state = &mut checkpoint.state_payload.as_mut().unwrap().payload;
    *state =
        velorix_core::arrow_state::ArrowState::from_ipc(state.as_bytes(), state.len()).unwrap();
    let mut runtime = restore_standing_runtime(checkpoint).unwrap();
    let late = table("r", vec![row("unmatched")]);
    runtime
        .apply_changes(
            3,
            EpochIdempotencyKey::new("late").unwrap(),
            vec![slt_relation_delta(&catalogs[1], &late, &[1], 1, 2)],
        )
        .unwrap();
    right.rows.push(row("unmatched"));
    check_join(runtime.as_ref(), &identity, &output, sql, &left, &right, 3).await;
}

#[test]
fn source_dependency_shapes_and_safety() {
    for (sql, expected) in [
        ("SELECT * FROM a, b, a", vec!["a", "b"]),
        (
            "SELECT * FROM a UNION ALL SELECT * FROM b UNION ALL SELECT * FROM a",
            vec!["a", "b"],
        ),
        (
            "SELECT * FROM (SELECT * FROM b) d JOIN a ON d.id = a.id",
            vec!["b", "a"],
        ),
        ("SELECT (SELECT MAX(id) FROM b) FROM a", vec!["b", "a"]),
        (
            "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b)",
            vec!["a", "b"],
        ),
        (
            "SELECT * FROM a WHERE id IN (SELECT id FROM b)",
            vec!["a", "b"],
        ),
        (
            "SELECT (SELECT MAX(id) FROM b) FROM a WHERE EXISTS (SELECT 1 FROM c) UNION ALL SELECT id FROM d",
            vec!["b", "a", "c", "d"],
        ),
        (
            "WITH first AS (SELECT * FROM base), second AS (SELECT * FROM first JOIN later_base ON true) SELECT * FROM second",
            vec!["base", "later_base"],
        ),
        (
            "WITH base AS (SELECT * FROM base JOIN seed ON true) SELECT * FROM base",
            vec!["base", "seed"],
        ),
        (
            "WITH outer_cte AS (SELECT * FROM base) SELECT * FROM (SELECT * FROM outer_cte) nested",
            vec!["base"],
        ),
        (
            "WITH outer_cte AS (SELECT * FROM outer_base) SELECT * FROM (WITH outer_cte AS (SELECT * FROM inner_base) SELECT * FROM outer_cte) nested JOIN outer_cte outer_ref ON true",
            vec!["outer_base", "inner_base"],
        ),
        (
            "SELECT * FROM (WITH same_name AS (SELECT * FROM left_base) SELECT * FROM same_name) l JOIN (WITH same_name AS (SELECT * FROM right_base) SELECT * FROM same_name) r ON true",
            vec!["left_base", "right_base"],
        ),
        (
            "WITH RECURSIVE tree AS (SELECT * FROM anchor UNION ALL SELECT * FROM tree JOIN step ON true) SELECT * FROM tree",
            vec!["anchor", "step"],
        ),
        (
            "WITH RECURSIVE first AS (SELECT * FROM second), second AS (SELECT * FROM anchor) SELECT * FROM first",
            vec!["anchor"],
        ),
        (
            "WITH unknown_cte AS (SELECT * FROM missing_base) SELECT * FROM unknown_cte",
            vec!["missing_base"],
        ),
    ] {
        let Statement::Query(query) = parse_one(sql).unwrap() else {
            panic!("query")
        };
        assert_eq!(
            slt_source_dependencies::source_dependencies(&query).unwrap(),
            expected,
            "{sql}"
        );
    }
    for sql in [
        "WITH unused AS (SELECT * FROM base) SELECT 1",
        "WITH x AS (SELECT * FROM read_parquet('file.parquet')) SELECT * FROM x",
        "SELECT * FROM read_parquet('file.parquet')",
        "SELECT * FROM schema.a",
    ] {
        let Statement::Query(query) = parse_one(sql).unwrap() else {
            panic!("query")
        };
        assert!(
            slt_source_dependencies::source_dependencies(&query).is_err(),
            "{sql}"
        );
    }
    let fixture = "statement ok\nCREATE TABLE a (id BIGINT);\n\nquery I\nSELECT id FROM a UNION ALL SELECT id FROM missing;\n----\n1\n";
    assert!(adapt_blocks(&parse_slt(fixture).unwrap())
        .unwrap_err()
        .reason
        .contains("unregistered table"));
}

#[tokio::test]
async fn source_dependency_native_union_distinct_executes_original_query() {
    let fixture = "statement ok\nCREATE TABLE scores (user_id TEXT, score BIGINT);\n\nstatement ok\nINSERT INTO scores VALUES ('alice', 10), ('alice', 10), ('carol', 7), ('nil', NULL);\n\nquery TI rowsort\nSELECT user_id, score FROM scores WHERE score > 0 UNION DISTINCT SELECT user_id, score FROM scores WHERE score >= 10;\n----\nalice 10\ncarol 7\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    assert_eq!(
        required_slt_tables(&case.query_sql, &case.tables)
            .unwrap()
            .len(),
        1
    );
    execute_case(&case)
        .await
        .expect("native UNION DISTINCT must match the original SQL bag");
}

#[test]
fn source_dependency_blocks_missing_and_unsafe_tables() {
    let table = SltTable {
        name: "a".into(),
        columns: vec!["id".into()],
        types: vec![SltColumnType::Integer],
        nullable: vec![true],
        rows: vec![],
        external: false,
    };
    assert_eq!(
        required_slt_tables(
            "SELECT oracle_error(id) FROM a",
            std::slice::from_ref(&table)
        )
        .unwrap()
        .len(),
        1
    );
    for sql in [
        "SELECT * FROM a, missing",
        "SELECT * FROM read_parquet('file.parquet')",
        "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM read_parquet('file.parquet'))",
    ] {
        assert!(
            required_slt_tables(sql, std::slice::from_ref(&table)).is_err(),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn source_dependency_union_all_keeps_both_input_bags() {
    let fixture = "statement ok\nCREATE TABLE input_a (lo BIGINT);\n\nstatement ok\nCREATE TABLE input_b (lo BIGINT);\n\nstatement ok\nINSERT INTO input_a VALUES (1), (1), (NULL);\n\nstatement ok\nINSERT INTO input_b VALUES (1), (NULL), (2);\n\nquery I rowsort\nSELECT lo AS value FROM input_a UNION ALL SELECT lo FROM input_b;\n----\n1\n1\n1\n2\nNULL\nNULL\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    let names = required_slt_tables(&case.query_sql, &case.tables).unwrap();
    assert_eq!(
        names
            .iter()
            .map(|table| table.name.as_str())
            .collect::<Vec<_>>(),
        ["input_a", "input_b"]
    );
    execute_case(&case)
        .await
        .expect("native UNION ALL must preserve both input bags");
}
#[test]
fn source_dependency_rejects_quoted_names() {
    for (sql, expected) in [
        (
            r#"WITH "quoted" AS (SELECT * FROM base) SELECT * FROM "quoted""#,
            "adapter_preparation_quoted_cte_unsupported",
        ),
        (
            "WITH plain AS (SELECT * FROM base) SELECT * FROM \"plain\"",
            "adapter_preparation_unquoted_relation_required",
        ),
        (
            "SELECT * FROM \"physical\"",
            "adapter_preparation_unquoted_relation_required",
        ),
    ] {
        let Statement::Query(query) = parse_one(sql).unwrap() else {
            panic!("query")
        };
        assert_eq!(
            slt_source_dependencies::source_dependencies(&query).unwrap_err(),
            expected,
            "{sql}"
        );
    }
}

#[test]
fn slt_text_dictionary_preserves_logical_type_nulls_and_duplicates() {
    use arrow::array::StringDictionaryBuilder;
    use arrow::datatypes::Int32Type;
    let mut builder = StringDictionaryBuilder::<Int32Type>::new();
    builder.append("x").unwrap();
    builder.append_null();
    builder.append("x").unwrap();
    let batch = RecordBatch::try_from_iter([(
        "label",
        Arc::new(builder.finish()) as arrow::array::ArrayRef,
    )])
    .unwrap();
    let types = [batch.column(0).data_type().clone()];
    validate_slt_output_types("T", &types).unwrap();
    assert!(validate_slt_output_types("I", &types).is_err());
    assert!(validate_slt_output_types("T", &[DataType::Int64]).is_err());
    assert_eq!(
        read_slt_rows(&[batch]).unwrap(),
        vec![
            vec![SltValue::Text("x".into())],
            vec![SltValue::Null],
            vec![SltValue::Text("x".into())]
        ]
    );
}

#[tokio::test]
async fn ctas_preserves_physical_string_types_in_scalar_execution() {
    for fixture in [
        "statement ok\nCREATE TABLE t (c VARCHAR) AS VALUES ('a'), (NULL);\n\nquery T rowsort\nSELECT arrow_typeof(c) FROM t;\n----\nUtf8View\nUtf8View\n",
        "statement ok\nCREATE TABLE t AS VALUES ('a', arrow_cast('b', 'Utf8View'));\n\nquery TT\nSELECT arrow_typeof(column1), arrow_typeof(column2) FROM t;\n----\nUtf8 Utf8View\n",
    ] {
        let report = run_slt_fixture(fixture).await;
        assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    }
}

#[test]
fn decimal_real_preserves_digits_beyond_float_and_rounding_boundaries() {
    let actual = vec![vec![SltValue::Decimal(900719925474099300000000000001, 14)]];
    for (cell, matched) in [
        ("9007199254740993.00000000000001", true),
        ("9007199254740993.00000000000002", false),
    ] {
        let raw = vec![cell.to_string()];
        let expected = parse_slt_expected_rows("R", &raw).unwrap();
        assert_eq!(
            slt_expected_rows_match(&actual, &expected, &raw, "R", false),
            matched
        );
    }
    assert_eq!(SltValue::Decimal(-5000, 4).render(), "-0.5000");
    assert_eq!(SltValue::Decimal(10, 6).render(), "0.000010");
    assert_eq!(
        SltValue::Decimal(0, 38).render(),
        format!("0.{}", "0".repeat(38))
    );
}

#[test]
fn decimal_real_requires_exact_scale_in_ordered_and_unordered_results() {
    let actual = vec![vec![SltValue::Decimal(12300, 4)]];
    let other_scale = vec![vec![SltValue::Decimal(123, 2)]];
    assert!(!slt_runtime_rows_match(&actual, &other_scale));
    assert!(!slt_runtime_rows_match_unordered(&actual, &other_scale));
    for cell in ["1.2300", "1.23", "1.23000", "1.2301"] {
        let raw = [cell.to_owned()];
        let expected = parse_slt_expected_rows("R", &raw).unwrap();
        for unordered in [false, true] {
            assert_eq!(
                slt_expected_rows_match(&actual, &expected, &raw, "R", unordered),
                cell == "1.2300"
            );
        }
    }
}

#[test]
fn unordered_decimal_expectations_keep_distinct_low_digits_and_duplicates() {
    let raw = ["1.00000000000002", "1.00000000000001", "1.00000000000002"].map(String::from);
    let expected = parse_slt_expected_rows("R", &raw).unwrap();
    let row = |n| vec![SltValue::Decimal(n, 14)];
    let lo = row(100000000000001);
    let hi = row(100000000000002);
    let actual = [lo.clone(), hi.clone(), hi.clone()];
    assert!(slt_expected_rows_match(&actual, &expected, &raw, "R", true));
    assert!(!slt_expected_rows_match(
        &actual, &expected, &raw, "R", false
    ));
    assert!(!slt_expected_rows_match(
        &[lo.clone(), lo, hi],
        &expected,
        &raw,
        "R",
        true
    ));
}

#[tokio::test]
async fn decimal_oracle_schema_matches_executed_precision_and_scale() {
    for sql in [
        "SELECT n * 0 FROM (VALUES (CAST(1 AS DECIMAL(9,2)))) AS t(n)",
        "SELECT n * 0 FROM (VALUES (arrow_cast(1, 'UInt64'))) AS t(n)",
        "SELECT round(n, 2::int) FROM (VALUES (CAST(2.345 AS DECIMAL(10,3)))) AS t(n)",
    ] {
        let frame = SessionContext::new().sql(sql).await.unwrap();
        let expected = oracle_query_schema(&frame).unwrap();
        let batches = frame.collect().await.unwrap();
        assert_eq!(batches[0].num_rows(), 1);
        assert!(matches!(
            expected.field(0).data_type(),
            DataType::Decimal128(_, _)
        ));
        assert_eq!(
            expected.field(0).data_type(),
            batches[0].column(0).data_type(),
            "{sql}"
        );
    }
}

// Only accepted setup statements are supplied by relation_scope. Retain the
// original SET/RESET for independent oracle replay, never an oracle result.
struct ZoneSetting<'a> {
    sql: &'a str,
    zone: Option<&'a str>,
}

#[derive(Default)]
struct CtasSettings<'a> {
    zone: Option<ZoneSetting<'a>>,
    // Keep false/RESET distinct from no change when replaying a prefix.
    decimal: Option<(&'a str, bool)>,
}

impl<'a> CtasSettings<'a> {
    fn decimal_enabled(&self) -> bool {
        matches!(self.decimal, Some((_, true)))
    }

    fn replay(&self) -> impl Iterator<Item = &'a str> {
        self.zone
            .as_ref()
            .map(|s| s.sql)
            .into_iter()
            .chain(self.decimal.map(|(sql, _)| sql))
    }
}

fn ctas_settings_before<'a>(
    setup: &mut std::slice::Iter<'a, String>,
    statement: &str,
) -> Result<CtasSettings<'a>, AdapterBlocked> {
    let mut current = CtasSettings::default();
    for item in setup {
        if item == statement {
            return Ok(current);
        }
        if let Some(setting) = zone_change(item).map_err(|e| blocked(item, e))? {
            current.zone = Some(setting);
        }
        if let Some(enabled) = decimal_mode_change(item).map_err(|e| blocked(item, e))? {
            current.decimal = Some((item, enabled));
        }
    }
    if current.zone.is_some() || current.decimal.is_some() {
        return Err(blocked(
            statement,
            "missing statement in CTAS session history",
        ));
    }
    Ok(current)
}

fn zone_change(statement: &str) -> Result<Option<ZoneSetting<'_>>, &'static str> {
    let sql = statement.trim();
    let sql = sql.strip_suffix(';').unwrap_or(sql).trim_end();
    let command = sql
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or_default();
    if !command.eq_ignore_ascii_case("SET")
        && !command.eq_ignore_ascii_case("RESET")
        && !sql.starts_with("--")
        && !sql.starts_with("/*")
        && !sql.starts_with(';')
    {
        return Ok(None);
    }
    // DF56 set_variable.slt:148-203,287-305 and datetime/timestamps.slt:2509.
    // Normalize only the key: '+08' and '+08:00' are distinct type labels.
    let (head, value) = sql
        .split_once('\'')
        .map_or((sql, None), |(key, tail)| (key, tail.strip_suffix('\'')));
    let key = head
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    // Ignore unrelated settings, not ambiguous syntax that might hide a
    // zone assignment. In particular, RESET ALL cannot inherit the old zone.
    if !key.contains("zone") && key != "reset all" {
        if key.contains("/*") || key.contains("--") || key.starts_with(';') {
            let lower = sql.to_ascii_lowercase();
            if lower.contains("zone") || lower.contains("reset") {
                return Err("ambiguous session setting");
            }
        } else if key == "set" || key == "reset" {
            return Err("missing session setting name");
        }
        return Ok(None);
    }
    if matches!(
        key.as_str(),
        "reset datafusion.execution.time_zone" | "reset timezone"
    ) && head == sql
    {
        return Ok(Some(ZoneSetting {
            sql: statement,
            zone: None,
        }));
    }
    let name = key
        .strip_suffix('=')
        .or_else(|| key.strip_suffix(" to"))
        .map(str::trim_end);
    if !matches!(
        name,
        Some("set datafusion.execution.time_zone" | "set time zone" | "set timezone")
    ) {
        return Err("unsupported timezone setting");
    }
    let zone = value.ok_or("invalid timezone setting")?;
    if zone.len() > 128 || zone.parse::<arrow::array::timezone::Tz>().is_err() {
        return Err("invalid timezone setting");
    }
    Ok(Some(ZoneSetting {
        sql: statement,
        zone: Some(zone),
    }))
}

fn session_type_zone(setup: &[String]) -> Result<Option<&str>, DynError> {
    let mut zone = None;
    for statement in setup {
        if let Some(setting) =
            zone_change(statement).map_err(|e| format!("ADAPTER_BLOCKED: {e}"))?
        {
            zone = setting.zone;
        }
    }
    Ok(zone)
}

#[tokio::test]
async fn timezone_aliases_match_df56_session_in_statement_order() {
    let oracle = SessionContext::new();
    let mut history = Vec::new();
    for (sql, expected) in [
        (
            "SET datafusion.execution.time_zone = 'America/Denver'",
            Some("America/Denver"),
        ),
        ("SET TIME ZONE = '+08'", Some("+08")),
        ("SET TIME ZONE = '+0800'", Some("+0800")),
        ("SET TIMEZONE = '+07:00'", Some("+07:00")),
        (
            "SET datafusion.catalog.information_schema = true",
            Some("+07:00"),
        ),
        ("RESET timezone", None),
        ("set timezone to '+07';", Some("+07")),
        ("SET TimeZone = 'UTC';", Some("UTC")),
        ("RESET datafusion.execution.time_zone", None),
    ] {
        oracle.sql(sql).await.unwrap().collect().await.unwrap();
        let configured = oracle
            .state()
            .config_options()
            .entries()
            .into_iter()
            .find(|entry| entry.key == "datafusion.execution.time_zone")
            .unwrap()
            .value;
        assert_eq!(configured.as_deref(), expected, "{sql}");
        history.push(sql.to_string());
        assert_eq!(session_type_zone(&history).unwrap(), expected, "{sql}");
    }
}

#[test]
fn unknown_timezone_changes_cannot_inherit_an_earlier_zone() {
    let previous = "SET TIMEZONE = 'UTC'";
    for sql in [
        "SET TIME ZONE = 'Asia/Taipei2'",
        "SET TIMEZONE = DEFAULT",
        "SET TIMEZONE TO 'UTC' trailing",
        "SET LOCAL TIME ZONE = 'Asia/Taipei'",
        "SET /* ' */ TIMEZONE = 'UTC'",
        "RESET TIMEZONE extra",
        "RESET ALL",
    ] {
        let history = [
            previous.to_string(),
            sql.to_string(),
            "CREATE TABLE t AS SELECT 1".into(),
        ];
        assert!(session_type_zone(&history).is_err(), "{sql}");
        assert!(
            ctas_settings_before(&mut history.iter(), &history[2]).is_err(),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn source_free_ctas_binds_zone_at_creation_before_reset() {
    // In New York midnight equals 05:00Z in January. Replaying both sides
    // in the default zone would agree on an incorrect empty table.
    let create = "CREATE TABLE zoned_snapshot AS SELECT 1 AS id WHERE \
                  to_timestamp('1970-01-01T00:00:00') = to_timestamp('1970-01-01T05:00:00Z')";
    let blocks = parse_slt(&format!(
        "statement ok\n{create}\n\nquery I\nSELECT id FROM zoned_snapshot;\n----\n1\n"
    ))
    .unwrap();
    let history = [
        "SET datafusion.execution.time_zone = 'UTC'".to_string(),
        "SET TIME ZONE = 'America/New_York'".to_string(),
        create.to_string(),
        "RESET TIMEZONE".to_string(),
    ];
    let case =
        adapt_blocks_with_generated_tables(&blocks, BTreeMap::new(), &BTreeMap::new(), &history)
            .await
            .unwrap();
    assert_eq!(case.tables[0].rows, vec![vec![SltValue::Integer(1)]]);
    assert_eq!(session_type_zone(&history).unwrap(), None);
}

#[tokio::test]
async fn bound_timestamp_filter_matches_oracle_at_query_and_ctas_time() {
    let source = "CREATE TABLE ticks AS VALUES (1), (2)";
    let zone = "SET TIME ZONE = 'America/New_York'";
    // Midnight in January is 05:00Z. The integer output hides any loss of
    // zone from schema checks; the predicate must still retain the first row.
    let select = "SELECT t.column1 AS id FROM ticks AS t WHERE t.column1 = 1 AND \
                  to_timestamp('1970-01-01T00:00:00') = to_timestamp('1970-01-01T05:00:00Z')";
    let blocks = parse_slt(&format!(
        "statement ok\n{source}\n\nquery I\n{select}\n----\n1\n"
    ))
    .unwrap();
    let mut case = adapt_blocks(&blocks).unwrap();
    case.setup_sql.push(zone.into());
    let expected = vec![vec![SltValue::Integer(1)]];
    assert_eq!(execute_case(&case).await.unwrap(), expected);
    case.setup_sql.push("SET TIMEZONE = 'UTC'".into());
    assert!(execute_native_case(&case).await.unwrap().is_empty());

    let create = format!("CREATE TABLE captured AS {select}");
    let blocks = parse_slt(&format!(
        "statement ok\n{source}\n\nstatement ok\n{create}\n\nquery I\nSELECT id FROM captured\n----\n1\n"
    ))
    .unwrap();
    let history = vec![source.into(), zone.into(), create, "RESET TIMEZONE".into()];
    let mut snapshot =
        adapt_blocks_with_generated_tables(&blocks, BTreeMap::new(), &BTreeMap::new(), &history)
            .await
            .unwrap();
    snapshot.setup_sql = history;
    assert_eq!(execute_case(&snapshot).await.unwrap(), expected);
}

#[tokio::test]
async fn bound_timestamp_projection_uses_session_or_rejects_unplannable_shape() {
    let blocks = parse_slt(
        "statement ok\nCREATE TABLE ticks AS VALUES ('2024-07-01T12:00:00')\n\n\
         query B\nSELECT TO_TIMESTAMP(t.column1) = to_timestamp('2024-07-01T16:00:00Z') \
         AS same_instant FROM ticks t\n----\ntrue\n",
    )
    .unwrap();
    let mut case = adapt_blocks(&blocks).unwrap();
    case.setup_sql
        .push("SET TIMEZONE TO 'America/New_York'".into());
    assert_eq!(
        execute_case(&case).await.unwrap(),
        vec![vec![SltValue::Boolean(true)]]
    );

    // ORDER BY cannot be represented by the stateless scalar planner. Never
    // retry a zone-naive plan just because it can produce the requested sort.
    case.query_sql.push_str(" ORDER BY same_instant");
    let attempts = NativeAttempts::default();
    let error = execute_native_case_tracked(&case, &attempts)
        .await
        .unwrap_err();
    assert!(
        error.to_string().starts_with("ADMISSION_REJECT:"),
        "{error}"
    );
    assert!(attempts.admission.get() && !attempts.execution.get());
    assert!(!bound_timestamp_call("SELECT 'to_timestamp(x)' AS to_timestamp FROM ticks").unwrap());
}

#[tokio::test]
async fn bound_ctas_honors_timezone_alias_between_source_and_snapshot() {
    let source = "CREATE TABLE naive AS VALUES (TIMESTAMP '2024-01-15 12:00:00')";
    let create = "CREATE TABLE shifted AS SELECT column1::timestamptz::timestamp AS ts FROM naive";
    let blocks = parse_slt(&format!(
        "statement ok\n{source}\n\nstatement ok\n{create}\n\nquery P\nSELECT ts FROM shifted;\n----\n2024-01-15T19:00:00\n"
    ))
    .unwrap();
    let history = [
        source.to_string(),
        "SET TIMEZONE = 'America/Denver'".to_string(),
        create.to_string(),
        "SET TIMEZONE = 'UTC'".to_string(),
    ];
    let case =
        adapt_blocks_with_generated_tables(&blocks, BTreeMap::new(), &BTreeMap::new(), &history)
            .await
            .unwrap();
    let batch = slt_oracle_source_batch(&case.tables[1]);
    assert_eq!(
        render_slt_rows(&read_slt_rows(&[batch]).unwrap()),
        ["2024-01-15T19:00:00"]
    );
}

fn decimal_mode_change(statement: &str) -> Result<Option<bool>, &'static str> {
    const KEY: &str = "datafusion.sql_parser.parse_float_as_decimal";
    let sql = statement.trim();
    let sql = sql.strip_suffix(';').unwrap_or(sql).trim_end();
    let verb = sql
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or_default();
    if !verb.eq_ignore_ascii_case("SET")
        && !verb.eq_ignore_ascii_case("RESET")
        && !sql.starts_with("--")
        && !sql.starts_with("/*")
        && !sql.starts_with(';')
    {
        return Ok(None);
    }
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("parse_float_as_decimal") {
        return Ok(None);
    }
    let invalid = "unknown decimal parser setting";
    let rest = lower[verb.len()..].trim_start();
    let tail = rest.strip_prefix(KEY).ok_or(invalid)?.trim_start();
    if verb.eq_ignore_ascii_case("RESET") && tail.is_empty() {
        return Ok(Some(false));
    }
    if !verb.eq_ignore_ascii_case("SET") {
        return Err(invalid);
    }
    match tail.strip_prefix('=').ok_or(invalid)?.trim() {
        "true" | "'true'" => Ok(Some(true)),
        "false" | "'false'" => Ok(Some(false)),
        _ => Err(invalid),
    }
}

fn decimal_literal_mode(setup: &[String]) -> Result<bool, DynError> {
    let mut enabled = false;
    for statement in setup {
        if let Some(value) =
            decimal_mode_change(statement).map_err(|error| format!("ADAPTER_BLOCKED: {error}"))?
        {
            enabled = value;
        }
    }
    Ok(enabled)
}

#[tokio::test]
async fn explicit_decimal_cast_preserves_precision_type_and_checkpoint() {
    let sql = "SELECT CAST('10000000000000000000.01' AS DECIMAL(22,2)) AS exact_val, CAST(CAST(-1.25 AS DECIMAL(5,2)) AS DECIMAL(4,1)) AS rounded, CAST(NULL AS DECIMAL(5,4)) AS missing";
    let frame = SessionContext::new().sql(sql).await.unwrap();
    let oracle_schema = oracle_query_schema(&frame).unwrap();
    let oracle = frame.collect().await.unwrap();
    let expected = read_slt_rows(&oracle).unwrap();
    assert_eq!(
        expected,
        vec![vec![
            SltValue::Decimal(1000000000000000000001, 2),
            SltValue::Decimal(-13, 1),
            SltValue::Null
        ]]
    );
    let (identity, schema, mut runtime) = source_free_runtime(sql).unwrap();
    validate_native_oracle_schema(&schema.columns, &oracle_schema).unwrap();
    runtime
        .apply_changes(1, EpochIdempotencyKey::new("decimal-cast").unwrap(), vec![])
        .unwrap();
    let restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    for instance in [runtime.as_ref(), restored.as_ref()] {
        assert_eq!(
            snapshot_slt_rows(
                instance,
                &identity,
                &identity.view_ids[0],
                &schema,
                "RRR",
                1
            )
            .unwrap(),
            expected
        );
    }
}

#[tokio::test]
async fn source_free_ctas_captures_decimal_mode_before_reset() {
    let exact = "CREATE TABLE prices AS SELECT 1.25 AS price, 10000000000000000000.01 AS precise";
    let floats = "CREATE TABLE quotes AS SELECT 1.25 AS price";
    let history = [
        "SET datafusion.sql_parser.parse_float_as_decimal = true;".to_string(),
        exact.to_string(),
        "RESET datafusion.sql_parser.parse_float_as_decimal;".to_string(),
        floats.to_string(),
    ];
    let blocks = parse_slt(&format!(
        "statement ok\n{exact}\n\nstatement ok\n{floats}\n\nquery R\nSELECT price FROM prices;\n----\n1.25\n"
    )).unwrap();
    let case =
        adapt_blocks_with_generated_tables(&blocks, BTreeMap::new(), &BTreeMap::new(), &history)
            .await
            .unwrap();
    assert_eq!(
        case.tables[0].rows,
        [vec![
            SltValue::Decimal(125, 2),
            SltValue::Decimal(1000000000000000000001, 2),
        ]]
    );
    assert_eq!(
        case.tables[1].rows,
        [vec![SltValue::Float64(1.25_f64.to_bits())]]
    );
    let mut cursor = history.iter();
    let before = ctas_settings_before(&mut cursor, exact).unwrap();
    assert_eq!(before.replay().collect::<Vec<_>>(), [history[0].as_str()]);
    let after = ctas_settings_before(&mut cursor, floats).unwrap();
    assert_eq!(after.replay().collect::<Vec<_>>(), [history[2].as_str()]);
}

#[tokio::test]
async fn decimal_ctas_values_check_the_original_schema_even_for_unread_columns() {
    let create = "CREATE TABLE readings AS VALUES (TIMESTAMP '1970-01-01 00:00:00', 1.25)";
    let history = [
        "SET datafusion.sql_parser.parse_float_as_decimal = true".to_string(),
        create.to_string(),
        "RESET datafusion.sql_parser.parse_float_as_decimal".to_string(),
    ];
    let blocks = parse_slt(&format!(
        "statement ok\n{create}\n\nquery I\nSELECT count(*) FROM readings;\n----\n1\n"
    ))
    .unwrap();
    let case =
        adapt_blocks_with_generated_tables(&blocks, BTreeMap::new(), &BTreeMap::new(), &history)
            .await
            .unwrap();
    let table = &case.tables[0];
    assert_eq!(
        table.rows,
        [vec![SltValue::Integer(0), SltValue::Decimal(125, 2)]]
    );
    let error = verify_session_values(create, &CtasSettings::default(), table)
        .await
        .unwrap_err();
    assert!(error.reason.starts_with(CTAS_SCHEMA_MISMATCH));
}

#[tokio::test]
async fn decimal_ctas_does_not_retry_an_unsupported_query_in_default_mode() {
    let create = "CREATE TABLE t AS SELECT * FROM (VALUES (1.25))";
    let blocks = parse_slt(&format!(
        "statement ok\n{create}\n\nquery I\nSELECT count(*) FROM t;\n----\n1\n"
    ))
    .unwrap();
    let history = [
        "SET datafusion.sql_parser.parse_float_as_decimal = true".to_string(),
        create.to_string(),
    ];
    let error =
        adapt_blocks_with_generated_tables(&blocks, BTreeMap::new(), &BTreeMap::new(), &history)
            .await
            .unwrap_err();
    assert!(error
        .reason
        .starts_with("native CTAS admission: ADMISSION_REJECT:"));
    for invalid in [
        "SET datafusion.sql_parser.parse_float_as_decimal = unknown",
        "RESET datafusion.sql_parser.parse_float_as_decimal extra",
        "SET datafusion.sql_parser.parse_float_as_decimal = true; SELECT 1",
    ] {
        let history = [invalid.to_string(), create.to_string()];
        assert!(ctas_settings_before(&mut history.iter(), create).is_err());
    }
}

#[tokio::test]
async fn decimal_parser_setting_replays_and_restores_without_losing_low_digits() {
    let setup = "SET datafusion.sql_parser.parse_float_as_decimal = true;";
    let fixture = "query RR\nSELECT 10000000000000000000.01, -10000000000000000000.01;\n----\n10000000000000000000.01 -10000000000000000000.01\n";
    let mut case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    case.setup_sql.push(setup.into());
    let actual = execute_native_case(&case).await.unwrap();
    assert_eq!(
        actual,
        vec![vec![
            SltValue::Decimal(1000000000000000000001, 2),
            SltValue::Decimal(-1000000000000000000001, 2)
        ]]
    );
    case.setup_sql
        .push("SET datafusion.sql_parser.parse_float_as_decimal = false".into());
    let actual = execute_native_case(&case).await.unwrap();
    assert!(matches!(actual[0][0], SltValue::Float64(_)));
    assert!(!decimal_literal_mode(&[
        setup.into(),
        "RESET datafusion.sql_parser.parse_float_as_decimal".into()
    ])
    .unwrap());
}

fn safe_text_dictionary(name: &str) -> bool {
    name.len() <= 64
        && name.starts_with("Dictionary(")
        && name
            .parse::<DataType>()
            .is_ok_and(|ty| matches!(ctas_arrow_type(&ty), Some(SltColumnType::TextDictionary(_))))
}

#[test]
fn ctas_text_dictionaries_preserve_nulls_and_duplicate_values() {
    for key in [
        "Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64",
    ] {
        let sql = format!(
            "CREATE TABLE t AS VALUES (arrow_cast('A', 'Dictionary({key}, Utf8)')), \
             (arrow_cast(NULL, 'Dictionary({key}, Utf8)')), \
             (arrow_cast('A', 'Dictionary({key}, Utf8)'))"
        );
        let Statement::CreateTable(create) = parse_one(&sql).unwrap() else {
            panic!("CTAS")
        };
        let (types, _, rows) =
            prepare_ctas_values(&create.query.unwrap().body, &sql, None).unwrap();
        let ty: DataType = format!("Dictionary({key}, Utf8)").parse().unwrap();
        assert_eq!(types[0].arrow_type(), ty);
        let array = slt_values_array(&types[0], rows.iter().map(|row| &row[0]));
        assert_eq!(array.data_type(), &ty);
        assert!(array.is_null(1));
        assert!(slt_catalog_types(&types[0]).is_ok());
        assert_eq!(
            rows,
            vec![
                vec![SltValue::Text("A".into())],
                vec![SltValue::Null],
                vec![SltValue::Text("A".into())]
            ]
        );
    }
}

#[tokio::test]
async fn unsigned_dictionary_group_by_inputs_keep_their_catalog_key_width() {
    // group_by.slt: grouping key, COUNT argument and COUNT DISTINCT argument.
    for key in ["UInt8", "UInt16", "UInt32", "UInt64"] {
        let ty: DataType = format!("Dictionary({key}, Utf8)").parse().unwrap();
        let create = format!(
            "CREATE TABLE t AS VALUES \
             (1, arrow_cast('A', '{ty}')), (2, arrow_cast('B', '{ty}')), \
             (2, arrow_cast('A', '{ty}')), (4, arrow_cast('A', '{ty}')), \
             (1, arrow_cast('C', '{ty}')), (1, arrow_cast('A', '{ty}'));"
        );
        for (types, query, expected) in [
            (
                "TI",
                "SELECT column2, count(column1) FROM t GROUP BY column2",
                "A 4\nB 1\nC 1",
            ),
            (
                "II",
                "SELECT column1, count(column2) FROM t GROUP BY column1",
                "1 3\n2 2\n4 1",
            ),
            (
                "II",
                "SELECT column1, count(distinct column2) FROM t GROUP BY column1",
                "1 2\n2 2\n4 1",
            ),
        ] {
            let fixture = format!(
                "statement ok\n{create}\n\nquery {types} rowsort\n{query}\n----\n{expected}\n"
            );
            let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
            assert_eq!(case.query_sql, query);
            let table = &case.tables[0];
            let catalog = register_slt_relation(table);
            let batch = slt_source_batch(table);
            assert_eq!(batch.column(1).data_type(), &ty);
            velorix_core::relation::validate_record_batch_matches_catalog(&catalog, &batch)
                .unwrap();
            let rows = datafusion_slt_query_rows(table, query).await;
            assert!(
                ctas_typed_bags_match(&rows, &case.expected),
                "{key}: {query}"
            );
        }
    }
}

#[test]
fn dictionary_layouts_outside_the_catalog_are_not_relabelled_as_plain_text() {
    for value in [DataType::LargeUtf8, DataType::Utf8View] {
        let ty = DataType::Dictionary(Box::new(DataType::Int32), Box::new(value));
        let kind = ctas_select_arrow_type(&ty).unwrap();
        assert_eq!(kind.arrow_type(), ty);
        assert_eq!(slt_catalog_types(&kind), Err(ty));
    }
}

#[test]
fn dictionary_valid_key_may_reference_a_null_value() {
    use arrow::array::DictionaryArray;
    use arrow::datatypes::Int32Type;
    let dictionary = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![0, 1]),
        Arc::new(StringArray::from(vec![None, Some("")])),
    )
    .unwrap();
    let batch = RecordBatch::try_from_iter([("label", Arc::new(dictionary) as ArrayRef)]).unwrap();
    assert_eq!(
        read_slt_rows(&[batch]).unwrap(),
        vec![vec![SltValue::Null], vec![SltValue::Text(String::new())]]
    );
}

fn literal_table_declared_type(name: &str) -> Option<SltColumnType> {
    match name.to_ascii_uppercase().as_str() {
        "DATE" => Some(SltColumnType::Date32),
        _ => declared_table_type(name),
    }
}

#[test]
fn timestamp_values_arrow_type_keeps_exact_zone_and_nanoseconds() {
    assert!(ctas_timestamp_arrow_type(
        "Timestamp(Nanosecond, Some(\"+05:30\"))"
    ));
    assert!(ctas_timestamp_arrow_type("Timestamp(Nanosecond, None)"));
}

#[tokio::test]
async fn mixed_temporal_values_keep_date_time_epoch_and_decimal_layouts() {
    let create = "CREATE TABLE readings (d DATE, t TIME, ts TIMESTAMP, n DECIMAL(10,2)) \
        AS VALUES (arrow_cast(-1, 'Date32'), arrow_cast(86399999999999, 'Time64(Nanosecond)'), \
        to_timestamp_nanos(-1), arrow_cast('0.01', 'Decimal128(10,2)')), \
        (NULL, NULL, to_timestamp_nanos(1527018806000000001), NULL);";
    let fixture = format!("statement ok\n{create}\n\nquery I\nSELECT 1;\n----\n1\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    assert_eq!(case.setup_sql, [create]);
    let table = &case.tables[0];
    assert_eq!(
        table.types,
        [
            SltColumnType::Date32,
            SltColumnType::Time64Nanosecond,
            SltColumnType::TimestampNanosecond,
            SltColumnType::Decimal128 {
                precision: 10,
                scale: 2
            },
        ]
    );
    assert_eq!(
        table.rows,
        [
            vec![
                SltValue::Integer(-1),
                SltValue::Integer(86_399_999_999_999),
                SltValue::Integer(-1),
                SltValue::Decimal(1, 2),
            ],
            vec![
                SltValue::Null,
                SltValue::Null,
                SltValue::Integer(1_527_018_806_000_000_001),
                SltValue::Null,
            ],
        ]
    );
    velorix_core::relation::validate_record_batch_matches_catalog(
        &register_slt_relation(table),
        &slt_source_batch(table),
    )
    .unwrap();
}

#[tokio::test]
async fn declared_timestamptz_values_bind_before_reset_even_for_plain_strings() {
    for ty in ["TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE"] {
        let create = format!(
            "CREATE TABLE events (ts {ty}, id INT) AS VALUES \
             ('1970-01-01T04:59:59.999999999+05:00', 1), (NULL, 2);"
        );
        let history = [
            "SET TIME ZONE = '+05:00'".to_string(),
            create.clone(),
            "RESET datafusion.execution.time_zone".to_string(),
        ];
        let blocks = parse_slt(&format!(
            "statement ok\n{create}\n\nquery I\nSELECT 1;\n----\n1\n"
        ))
        .unwrap();
        let case = adapt_blocks_with_generated_tables(
            &blocks,
            BTreeMap::new(),
            &BTreeMap::new(),
            &history,
        )
        .await
        .unwrap();
        let table = &case.tables[0];
        assert_eq!(
            table.types[0].arrow_type(),
            DataType::Timestamp(
                arrow::datatypes::TimeUnit::Nanosecond,
                Some("+05:00".into())
            )
        );
        assert_eq!(
            table.rows,
            [
                vec![SltValue::Integer(-1), SltValue::Integer(1)],
                vec![SltValue::Null, SltValue::Integer(2)],
            ]
        );
        let settings = ctas_settings_before(&mut history.iter(), &create).unwrap();
        let mut wrong = table.clone();
        wrong.types[0] = SltColumnType::TimestampNanosecond;
        let error = verify_session_values(&create, &settings, &wrong)
            .await
            .unwrap_err();
        assert!(error.reason.starts_with(CTAS_SCHEMA_MISMATCH));
    }
}

#[test]
fn temporal_values_reject_unsupported_units_expressions_and_declarations() {
    for expr in [
        "to_timestamp_nanos('now')",
        "to_timestamp_nanos(1.5)",
        "to_timestamp_nanos(9223372036854775808)",
        "to_timestamp_nanos(1, 'format')",
        "to_timestamp_nanos(random())",
        "to_timestamp_nanos(1) OVER ()",
        "arrow_cast(1, 'Time32(Second)')",
        "arrow_cast(1, 'Time64(Microsecond)')",
        "arrow_cast(1, 'Date64')",
    ] {
        let sql = format!("CREATE TABLE t AS VALUES ({expr})");
        let Statement::CreateTable(create) = parse_one(&sql).unwrap() else {
            panic!("CTAS")
        };
        let error = prepare_ctas_values(&create.query.unwrap().body, &sql, None).unwrap_err();
        assert!(error.reason.contains("unsafe CTAS"), "{expr}: {error:?}");
    }
    for sql in [
        "CREATE TABLE t (ts TIMESTAMPTZ)",
        "CREATE TABLE t (ts TIMESTAMPTZ) AS SELECT NULL",
        "CREATE TABLE t (ts TIMESTAMP(3) WITH TIME ZONE) AS VALUES (NULL)",
    ] {
        let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
            panic!("CREATE")
        };
        assert!(!ordinary_create_shape_supported(&create), "{sql}");
    }
}

#[tokio::test]
async fn timestamp_values_bind_create_zone_and_check_the_entire_oracle_bag() {
    let create = "CREATE TABLE events AS VALUES \
        ('2024-07-01 12:00:00'::timestamptz), \
        (TIMESTAMP WITH TIME ZONE '2024-01-15 12:00:00'), \
        ('2024-07-01 12:00:00'::timestamptz), (NULL)";
    let blocks = parse_slt(&format!(
        "statement ok\n{create}\n\nquery I\nSELECT count(*) FROM events;\n----\n4\n"
    ))
    .unwrap();
    for (zone, summer, winter) in [
        ("America/Denver", 1_719_856_800_i64, 1_705_345_200_i64),
        ("+05:30", 1_719_815_400_i64, 1_705_300_200_i64),
    ] {
        let history = [
            format!("SET datafusion.execution.time_zone = '{zone}'"),
            create.to_string(),
            "RESET datafusion.execution.time_zone".to_string(),
        ];
        let case = adapt_blocks_with_generated_tables(
            &blocks,
            BTreeMap::new(),
            &BTreeMap::new(),
            &history,
        )
        .await
        .unwrap();
        let table = &case.tables[0];
        assert_eq!(
            table.types[0].arrow_type(),
            DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, Some(zone.into()))
        );
        assert_eq!(
            register_slt_relation(table).relation_schema.columns[0].physical_arrow_type,
            ArrowPhysicalTypeV1::TimestampNanosecond {
                timezone: Some(zone.to_owned())
            }
        );
        let ticks = |seconds| vec![SltValue::Integer(seconds * 1_000_000_000_i64)];
        assert_eq!(
            table.rows,
            [
                ticks(summer),
                ticks(winter),
                ticks(summer),
                vec![SltValue::Null]
            ]
        );
        let settings = ctas_settings_before(&mut history.iter(), create).unwrap();
        let mut wrong = table.clone();
        wrong.rows.pop();
        let error = verify_session_values(create, &settings, &wrong)
            .await
            .unwrap_err();
        assert!(error.reason.contains("CTAS_NATIVE_ORACLE_MISMATCH"));
        wrong.types[0] = SltColumnType::TimestampNanosecond;
        let error = verify_session_values(create, &settings, &wrong)
            .await
            .unwrap_err();
        assert!(error.reason.contains(CTAS_SCHEMA_MISMATCH));
    }
}

#[test]
fn typed_temporal_ctas_preserves_epoch_and_explicit_offsets_without_session_zone() {
    let prepare = |sql: &str| {
        let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
            panic!("expected CTAS")
        };
        prepare_ctas_values(&create.query.unwrap().body, sql, None)
    };
    let (types, _, rows) = prepare("CREATE TABLE t AS VALUES (DATE '1969-12-31', TIMESTAMP '1970-01-01 00:00:00.000000001'), (NULL, NULL)").unwrap();
    assert_eq!(
        types,
        [SltColumnType::Date32, SltColumnType::TimestampNanosecond]
    );
    assert_eq!(
        rows,
        vec![
            vec![SltValue::Integer(-1), SltValue::Integer(1)],
            vec![SltValue::Null, SltValue::Null]
        ]
    );
    let (types, _, rows) = prepare(
        "CREATE TABLE t AS VALUES (TIMESTAMP WITH TIME ZONE '1970-01-01 05:30:00+05:30'), \
         ('1969-12-31T23:59:59.999999999Z'::timestamptz)",
    )
    .unwrap();
    assert_eq!(types, [SltColumnType::TimestampNanosecond]);
    assert_eq!(
        rows,
        [vec![SltValue::Integer(0)], vec![SltValue::Integer(-1)]]
    );
    for expr in [
        "TIMESTAMP WITH TIME ZONE 'not-a-date'",
        "random()::timestamptz",
        "TRY_CAST('bad' AS TIMESTAMP WITH TIME ZONE)",
        "arrow_cast('1970-01-01', 'Timestamp(Nanosecond, Some(\"Invalid/Zone\"))')",
        "arrow_cast('1970-01-01', 'Timestamp(Millisecond, None)')",
    ] {
        assert!(
            prepare(&format!("CREATE TABLE t AS VALUES ({expr})")).is_err(),
            "{expr}"
        );
    }
    assert!(prepare("CREATE TABLE t AS VALUES (DATE 'not-a-date')").is_err());
}

#[tokio::test]
async fn list_values_round_trip_through_the_catalog_and_array_position() {
    let setup = "CREATE TABLE items AS VALUES
        (make_array(NULL, 2, 2), 2, [1, 2]),
        (make_array(3, 4, 5), 5, [3, 4]),
        (NULL, 2, NULL),
        (make_array(NULL, 2, 2), 2, [1, 2])";
    let query = "SELECT array_position(column1, column2) FROM items";
    let fixture = format!("statement ok\n{setup};\n\nquery I\n{query};\n----\n2\n3\nNULL\n2\n");
    let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
    let table = &case.tables[0];
    let catalog = register_slt_relation(table);
    let batch = slt_oracle_source_batch(table);
    assert_eq!(
        catalog.relation_schema.columns[0].physical_arrow_type,
        ArrowPhysicalTypeV1::List {
            element_type: Box::new(ArrowPhysicalTypeV1::Int64)
        }
    );
    assert_eq!(
        batch.column(0).data_type(),
        &DataType::new_list(DataType::Int64, true)
    );
    let restored = read_slt_rows(&[batch]).unwrap();
    assert_eq!(restored, table.rows);
    assert_eq!(restored[0][0].render(), "[NULL, 2, 2]");
    assert_eq!(restored[2][0], SltValue::Null);
    let oracle = SessionContext::new();
    oracle.sql(setup).await.unwrap().collect().await.unwrap();
    let original = oracle
        .sql("SELECT * FROM items")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(ctas_typed_bags_match(
        &restored,
        &read_slt_rows(&original).unwrap()
    ));
    let positions = datafusion_slt_query_rows(table, query).await;
    assert_eq!(render_slt_rows(&positions), ["2", "3", "NULL", "2"]);
}

// DataFusion 56 array/array_has.slt:109 and :920 (inventory indices 103 and 221).
#[tokio::test]
async fn bound_list_array_has_uses_original_queries_and_typed_bags() {
    let inferred = "statement ok
CREATE TABLE array_has_table_1D
AS VALUES
  (make_array(1, 2), 1, make_array(1,2,3), make_array(1,3), make_array(1,3,5), make_array(2,4,6,8,1,3,5)),
  (make_array(3, 4, 5), 2, make_array(1,2,3,4), make_array(2,5), make_array(2,4,6), make_array(1,3,5))
;

query BBB
select array_has(column1, column2),
       array_has_all(column3, column4),
       array_has_any(column5, column6)
from array_has_table_1D;
----
true true true
false false false
";
    let declared = "statement ok
create table array_has_int_needle (arr int[], needle int) as values
  ([1, 2, 3], 2), ([4, 5, 6], 9), (NULL, 5), ([7, NULL, 9], NULL),
  ([7, NULL, 9], 7), ([0, NULL], 0), ([NULL, 5], 0), ([], 1), ([NULL, NULL], 3);

query B
select array_has(arr, needle) from array_has_int_needle;
----
true
false
NULL
NULL
true
true
false
false
false
";
    for (fixture, element) in [(inferred, DataType::Int64), (declared, DataType::Int32)] {
        let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
        assert_eq!(
            case.tables[0].types[0].arrow_type(),
            DataType::new_list(element, true)
        );
        let rows = execute_case(&case).await.unwrap();
        assert!(ctas_typed_bags_match(&rows, &case.expected));
    }
}

#[tokio::test]
async fn bound_unnest_carries_unread_struct_through_signed_checkpoint_restore() {
    let sql = "SELECT unnest(column1) FROM nested_input";
    let retained = "([7, NULL, 7], struct(1, 2))";
    let seed = format!("{retained}, ([8], NULL)");
    let ddl = format!("CREATE TABLE nested_input AS VALUES {seed}");
    let fixture = format!("statement ok\n{ddl}\n\nquery I rowsort\n{sql}\n----\n7\n7\n8\nNULL\n");
    let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
        .await
        .unwrap();
    assert_eq!(case.setup_sql, [ddl]);
    assert_eq!(case.query_sql, sql);
    let tables = required_slt_tables(&case.query_sql, &case.tables).unwrap();
    assert_eq!(tables.len(), 1);
    let table = tables[0];
    assert_eq!(table.columns, ["column1", "column2"]);
    assert_eq!(
        table.types,
        [
            SltColumnType::List(Box::new(SltColumnType::Integer)),
            SltColumnType::Struct(vec![(SltColumnType::Integer, true); 2]),
        ]
    );
    assert!(table.nullable[1]);
    let catalog = register_slt_relation(table);
    let input = catalog_input_relation_schema(&catalog).unwrap();
    let physical = velorix_core::relation::datafusion_schema_from_catalog(&catalog).unwrap();
    let ((identity, schema, mut runtime), ingest) =
        table_backed_ctas_runtime(&case.query_sql, &tables, None)
            .await
            .unwrap();
    assert_eq!(
        identity.checkpoint_codec_identity,
        "velorix-materialized-view-state-v1"
    );
    assert_eq!(schema.columns.len(), 1);
    assert_eq!(schema.columns[0].data_type, SqlDataType::Int64);
    assert_eq!(ingest[0].batches[0].schema().fields(), physical.fields());

    // Replace a NULL parent with two valid structs whose children are both NULL.
    // Only the full source row, not the UNNEST projection, distinguishes them.
    let change = |rows: SltRows, weights: &[i64], start: u64| {
        let delta = SltTable {
            rows,
            ..table.clone()
        };
        let batch = slt_source_batch_with_weights(&delta, weights);
        assert_eq!(batch.schema().fields(), physical.fields());
        RelationInputBatch {
            start_offset_inclusive: start,
            end_offset_exclusive: start + weights.len() as u64,
            batches: vec![batch],
            ..ingest[0].clone()
        }
    };
    let parent = table.rows[1].clone();
    assert_eq!(parent[1], SltValue::Null);
    let mut children = parent.clone();
    children[1] = SltValue::Struct(vec![SltValue::Null; 2], "{c0: NULL, c1: NULL}".into());
    let update = change(vec![parent.clone(), children.clone()], &[-1, 2], 2);
    let structs = update.batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::StructArray>()
        .unwrap();
    assert!(structs.is_null(0) && structs.is_valid(1));
    assert!(structs.columns().iter().all(|child| child.is_null(1)));
    let stale = change(vec![parent], &[-1], 4);
    let remove = change(vec![children], &[-2], 4);

    // Rebuild each oracle from SQL alone, never from the runtime's Arrow inputs.
    let child_sql = "([8], struct(CAST(NULL AS BIGINT), CAST(NULL AS BIGINT)))";
    let updated = format!("{retained}, {child_sql}, {child_sql}");
    for (epoch, changes, values, count) in [
        (1, ingest, seed.as_str(), 4),
        (2, vec![update], updated.as_str(), 5),
        (3, vec![remove], retained, 3),
    ] {
        let key = EpochIdempotencyKey::new(format!("nested-{epoch}")).unwrap();
        runtime.apply_changes(epoch, key, changes).unwrap();
        let oracle = SessionContext::new();
        oracle
            .sql(&format!("CREATE TABLE nested_input AS VALUES {values}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let frame = oracle.sql(sql).await.unwrap();
        validate_native_oracle_schema(&schema.columns, frame.schema()).unwrap();
        let expected = read_slt_rows(&frame.collect().await.unwrap()).unwrap();
        assert_eq!(expected.len(), count);
        if epoch == 1 {
            assert!(ctas_typed_bags_match(&expected, &case.expected));
        }
        let check = |runtime: &(dyn StandingProgramRuntime + Send)| {
            assert_eq!(
                runtime.input_schemas().as_slice(),
                std::slice::from_ref(&input)
            );
            let actual =
                snapshot_slt_rows(runtime, &identity, &schema.relation_id, &schema, "I", epoch)
                    .unwrap();
            assert!(
                ctas_typed_bags_match(&actual, &expected),
                "epoch {epoch}: {actual:?} != {expected:?}"
            );
        };
        check(runtime.as_ref());
        runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
        check(runtime.as_ref());
        if epoch == 2 {
            // A collapsed or discarded sibling would incorrectly allow this retraction.
            let mut probe = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
            let key = EpochIdempotencyKey::new("stale-parent").unwrap();
            let error = probe
                .apply_changes(3, key, vec![stale.clone()])
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("row retraction has no matching multiplicity"),
                "{error}"
            );
        }
    }
}

#[tokio::test]
async fn bound_list_ctas_uses_native_dag_and_recovers_scalar_output() {
    let fixture = "statement ok\nCREATE TABLE items (arr INT[], n INT) AS VALUES
        ([NULL, 5], 0), ([0, NULL], 0), (NULL, 2), ([], 1);

query B
SELECT array_has(arr, n) AS found FROM items;
----
false
true
NULL
false
";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    let tables = required_slt_tables(&case.query_sql, &case.tables).unwrap();
    let ((identity, schema, mut runtime), ingest) =
        table_backed_ctas_runtime(&case.query_sql, &tables, None)
            .await
            .unwrap();
    assert_eq!(
        identity.checkpoint_codec_identity,
        "velorix-materialized-view-state-v1"
    );
    assert_eq!(schema.columns[0].name, "found");
    assert_eq!(schema.columns[0].data_type, SqlDataType::Bool);
    runtime
        .apply_changes(1, EpochIdempotencyKey::new("list-ctas").unwrap(), ingest)
        .unwrap();
    let restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    let rows = snapshot_slt_rows(
        restored.as_ref(),
        &identity,
        &schema.relation_id,
        &schema,
        "B",
        1,
    )
    .unwrap();
    assert!(ctas_typed_bags_match(&rows, &case.expected));
    let Err(failure) = table_backed_ctas_runtime("SELECT arr FROM items", &tables, None).await
    else {
        panic!("list-valued projection must not fall through to standalone scalar");
    };
    assert!(
        failure.to_string().starts_with("ADMISSION_REJECT:"),
        "{failure}"
    );
}

#[test]
fn nested_lists_keep_typed_children_empty_lists_and_nulls_distinct() {
    let text = SltColumnType::List(Box::new(SltColumnType::Text));
    let nested = SltColumnType::List(Box::new(text));
    let ty = nested.arrow_type();
    assert_eq!(ctas_arrow_type(&ty), Some(nested.clone()));
    validate_slt_output_types("?", std::slice::from_ref(&ty)).unwrap();
    assert!(validate_slt_output_types("T", &[ty]).is_err());
    let list = |items| SltValue::List(items, String::new());
    let input = [
        list(vec![list(vec![SltValue::Null])]),
        list(vec![list(vec![SltValue::Text("NULL".into())])]),
        list(vec![]),
        SltValue::Null,
    ];
    let batch =
        RecordBatch::try_from_iter([("v", slt_values_array(&nested, input.iter()))]).unwrap();
    let rows = read_slt_rows(&[batch]).unwrap();
    assert_eq!(
        render_slt_rows(&rows),
        ["[[NULL]]", "[[NULL]]", "[]", "NULL"]
    );
    assert!(!slt_runtime_rows_match(
        &vec![rows[0].clone()],
        &vec![rows[1].clone()]
    ));
    let left = vec![rows[0].clone(), rows[1].clone(), rows[0].clone()];
    let right = vec![rows[1].clone(), rows[0].clone(), rows[0].clone()];
    assert!(!slt_runtime_rows_match(&left, &right));
    assert!(slt_runtime_rows_match_unordered(&left, &right));
    assert!(slt_runtime_rows_match(
        &apply_slt_sort_mode(left.clone(), QuerySortMode::RowSort),
        &apply_slt_sort_mode(right.clone(), QuerySortMode::RowSort)
    ));
    assert!(!slt_runtime_rows_match_unordered(
        &left,
        &vec![rows[1].clone(), rows[0].clone(), rows[1].clone()]
    ));
    assert!(ordered_snapshot_policy_difference(&left, &right, true).is_some());
    assert_ne!(rows[2], rows[3]);
    assert!(ctas_arrow_type(&DataType::new_list(DataType::Int64, false)).is_none());
    assert!(slt_output_data_type(&DataType::new_list(DataType::Float16, true)).is_err());
}

#[test]
fn declared_array_values_preserve_element_width_and_distinguish_empty_from_null() {
    for setup in [
        "CREATE TABLE items (arr INT[], needle INT) AS VALUES",
        "CREATE TABLE items (arr INT[], needle INT);\n\nstatement ok\nINSERT INTO items VALUES",
    ] {
        let fixture = format!("statement ok\n{setup} ([NULL, 5], 0), ([], 1), (NULL, 5), ([NULL, NULL], 3);\n\nquery B\nSELECT array_has(arr, needle) FROM items;\n----\nfalse\nfalse\nNULL\nfalse\n");
        let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
        let batch = slt_oracle_source_batch(&case.tables[0]);
        assert_eq!(
            batch.column(0).data_type(),
            &DataType::new_list(DataType::Int32, true)
        );
        assert_eq!(
            render_slt_rows(&read_slt_rows(&[batch]).unwrap()),
            ["[NULL, 5] 0", "[] 1", "NULL 5", "[NULL, NULL] 3"]
        );
    }
    assert_eq!(
        declared_table_type("TEXT[][]").unwrap().arrow_type(),
        DataType::new_list(DataType::new_list(DataType::Utf8View, true), true)
    );
    assert!(declared_table_type("INT[3]").is_none());
    assert!(declared_table_type(&format!("INT{}", "[]".repeat(SLT_MAX_LIST_DEPTH + 1))).is_none());
}

#[test]
fn positional_struct_layout_requires_the_original_names_widths_and_nullability() {
    let positional =
        |name: &str, ty, nullable| DataType::Struct(vec![Field::new(name, ty, nullable)].into());
    let ty = positional("c0", DataType::Int64, false);
    let kind = ctas_values_arrow_type(&ty).unwrap();
    assert_eq!(kind.arrow_type(), ty);
    assert_ne!(kind.arrow_type(), positional("c0", DataType::Int64, true));
    assert!(ctas_arrow_type(&ty).is_none()); // no new external fixture types
    for bad in [
        DataType::Struct(Default::default()),
        positional("named", DataType::Int64, true),
        positional("c0", DataType::Int32, true),
        positional("c0", DataType::Null, true),
        positional("c0", DataType::new_list(DataType::Int64, false), true),
        DataType::new_list(ty.clone(), false),
    ] {
        assert!(ctas_values_arrow_type(&bad).is_none(), "{bad}");
        assert!(slt_output_data_type(&bad).is_err(), "{bad}");
    }
    let mut deep = ty;
    for _ in 0..SLT_MAX_LIST_DEPTH {
        deep = DataType::new_list(deep, true);
    }
    assert!(ctas_values_arrow_type(&deep).is_none());
    assert!(slt_output_data_type(&deep).is_err());
}

#[tokio::test]
async fn unnest_values_preserve_nested_structs_and_check_unread_fields() {
    // DF56 unnest.slt:20,27. Do not project out neighboring struct columns
    // when the product query only needs one list.
    for (ddl, sql, width) in [
        (
            "CREATE TABLE nested_unnest_table AS VALUES
             (struct('a', 'b', struct('c')), (struct('a', 'b', [10,20])), [struct('a', 'b')]),
             (struct('d', 'e', struct('f')), (struct('x', 'y', [30,40,50])), null);",
            "select unnest(column3) as struct_elem from nested_unnest_table;",
            3,
        ),
        (
            "CREATE TABLE recursive_unnest_table AS VALUES
             (struct([1], 'a'), [[[1],[2]],[[1,1]]], [struct([1],[[1,2]])]),
             (struct([2], 'b'), [[[3,4],[5]],[[null,6],null,[7,8]]], [struct([2],[[3],[4]])]);",
            "select unnest(unnest(unnest(column2))) from recursive_unnest_table;",
            3,
        ),
        (
            "CREATE TABLE mixed AS VALUES ([1], struct(1,2)), ([1], null), ([1], struct(1,2));",
            "select unnest(column1) from mixed;",
            2,
        ),
    ] {
        let blocks = [
            SlTBlock::Statement {
                header: "statement ok".into(),
                sql: ddl.into(),
            },
            SlTBlock::TypedQuery {
                header: "query ?".into(),
                sql: sql.into(),
                expected: vec![],
                raw_expected: vec![],
            },
        ];
        let case = adapt_blocks_with_native_ctas(&blocks).await.unwrap();
        assert_eq!(case.setup_sql, [ddl]);
        assert_eq!(case.query_sql, sql);
        let table = &case.tables[0];
        assert_eq!(table.columns.len(), width);
        let catalog = register_slt_relation(table);
        let physical = velorix_core::relation::datafusion_schema_from_catalog(&catalog).unwrap();
        let batch = slt_oracle_source_batch(table);
        assert_eq!(table.nullable.len(), width);
        for (i, &nullable) in table.nullable.iter().enumerate() {
            assert_eq!(physical.field(i).data_type(), batch.column(i).data_type());
            assert_eq!(physical.field(i).is_nullable(), nullable);
        }
        assert_eq!(read_slt_rows(&[batch]).unwrap(), table.rows);
        if width == 2 {
            assert_eq!(table.rows[0], table.rows[2]);
            assert_eq!(table.rows[1][1], SltValue::Null);
            assert_eq!(table.rows[0][1].render(), "{c0: 1, c1: 2}");
        }
        let mut wrong = table.clone();
        // Change one unread cell; never accept just the queried projection.
        let index = if width == 2 { 1 } else { 0 };
        wrong.rows[0][index] = table.rows[1][index].clone();
        let error = verify_session_values(ddl, &CtasSettings::default(), &wrong)
            .await
            .unwrap_err();
        assert!(ctas_adaptation_mismatch(&error.reason), "{error:?}");
    }
}

#[tokio::test]
async fn list_values_require_full_bag_proof_even_for_an_unread_column() {
    for ddl in [
        "CREATE TABLE items AS VALUES (1, [2, NULL]), (1, [2, NULL]), (1, [3])",
        "CREATE TABLE items AS VALUES (1, make_array(2, NULL)), (1, make_array(3))",
        "CREATE TABLE items AS VALUES (1, [[2], [NULL, 3]]), (1, [[4]])",
        "CREATE TABLE items (id BIGINT, xs INT[]) AS VALUES (1, NULL), (1, NULL)",
    ] {
        let Statement::CreateTable(create) = parse_one(ddl).unwrap() else {
            panic!("expected CTAS")
        };
        assert!(
            declares_list(&create)
                || values_need_oracle_check(&create.query.as_ref().unwrap().body),
            "{ddl}"
        );
        let sql = if create.columns.is_empty() {
            "SELECT column1 FROM items"
        } else {
            "SELECT id FROM items"
        };
        let SetExpr::Values(values) = create.query.as_ref().unwrap().body.as_ref() else {
            panic!("expected VALUES")
        };
        let expected = "1\n".repeat(values.rows.len());
        let fixture = format!("statement ok\n{ddl}\n\nquery I\n{sql}\n----\n{expected}");
        let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
            .await
            .unwrap();
        assert_eq!(case.query_sql, sql);
        assert_eq!(case.setup_sql, [ddl]);
        let mut wrong = case.tables[0].clone();
        assert_eq!(wrong.rows.len(), values.rows.len());
        assert!(wrong.types.iter().any(nested_values_type));
        if create.columns.is_empty() {
            wrong.rows[0][1] = wrong.rows.last().unwrap()[1].clone();
        } else {
            // A parent NULL and an empty list are distinct, even without
            // any non-NULL sample from which to infer the element type.
            wrong.rows[0][1] = SltValue::List(Vec::new(), "[]".into());
        }
        let err = verify_session_values(ddl, &CtasSettings::default(), &wrong)
            .await
            .unwrap_err();
        assert!(ctas_adaptation_mismatch(&err.reason), "{ddl}: {err:?}");
    }
}

#[tokio::test]
async fn inline_list_proof_precedes_pruning_and_keeps_aliases() {
    let sql = "SELECT id FROM (VALUES (1, [1]), (1, [2])) AS src(id, xs) WHERE id = 1";
    let mut input = inline_ctas_values(sql, None, &[]).unwrap().unwrap();
    let probe = input.proof.as_deref().unwrap();
    let settings = CtasSettings::default();
    verify_values_probe(sql, &settings, &input.table, Some(probe))
        .await
        .unwrap();
    input.table.rows[0][1] = input.table.rows[1][1].clone();
    let err = verify_values_probe(sql, &settings, &input.table, Some(probe))
        .await
        .unwrap_err();
    assert!(ctas_adaptation_mismatch(&err.reason), "{err:?}");
}

#[tokio::test]
async fn unnest_typed_empty_values_do_not_conflate_null_parents_or_children() {
    let ddl = "CREATE TABLE lists AS VALUES
        (arrow_cast(make_array(), 'List(Int64)'), arrow_cast(make_array(), 'List(Utf8)')),
        ([1, NULL], ['a', NULL]), (NULL, NULL);";
    let Statement::CreateTable(create) = parse_one(ddl).unwrap() else {
        panic!("CTAS")
    };
    let settings = CtasSettings::default();
    let table = prepare_ctas_values_table(&create, ddl, &settings).unwrap();
    assert_eq!(
        render_slt_rows(&table.rows),
        ["[] []", "[1, NULL] [a, NULL]", "NULL NULL"]
    );
    verify_session_values(ddl, &settings, &table).await.unwrap();
    let sql = "SELECT column1 AS id, column2 AS xs FROM (VALUES
        (100, [[1, 2, 3], NULL, [4, 5]]),
        (200, [[7], arrow_cast(make_array(), 'List(Int64)')]),
        (300, NULL))";
    let nested = inline_ctas_values(sql, None, &[]).unwrap().unwrap();
    assert_eq!(nested.table.rows[1][1].render(), "[[7], []]");
    assert_eq!(nested.table.rows[2][1], SltValue::Null);
}

#[test]
fn array_constant_guards_reject_nonliteral_children_and_modifiers() {
    // GenericDialect rejects the unquoted keyword before the CTAS guard.
    let sql = "CREATE TABLE items AS VALUES (other.struct(1, 2))";
    let error = parse_one(sql).unwrap_err();
    assert_eq!(error.sql, sql);
    assert!(error.reason.starts_with("SQL parse failed:"), "{error:?}");
    assert!(error.reason.contains("Expected: ), found: ("), "{error:?}");

    for expr in [
        "[random()]",
        "make_array(1, (SELECT 2))",
        "make_array(unknown_name)",
        "make_array(DISTINCT 1)",
        "make_array(1) OVER ()",
        "other.make_array(1)",
        "struct(1, random())",
        "[struct(1, nextval('seq'))]",
        "struct(1, (SELECT 1))",
        "struct(1, hidden)",
        r#"other."struct"(1, 2)"#,
        "named_struct('x', 1)",
        "arrow_cast(make_array(random()), 'List(Int64)')",
        "arrow_cast(make_array(), 'FixedSizeList(9999999, Int64)')",
        "arrow_cast(make_array(), 'List(Int64)') OVER ()",
    ] {
        let sql = format!("CREATE TABLE items AS VALUES ({expr})");
        let statement = parse_one(&sql).unwrap_or_else(|error| panic!("{expr}: {error:?}"));
        let Statement::CreateTable(create) = statement else {
            panic!("expected CTAS for {expr}")
        };
        let error = prepare_ctas_values(&create.query.unwrap().body, &sql, None).unwrap_err();
        assert!(error.reason.contains("unsafe CTAS"), "{expr}: {error:?}");
    }
}

#[test]
fn temporal_input_preserves_subseconds_and_time_results_follow_slt_d() {
    use arrow::datatypes::TimeUnit;
    let fixture = "statement ok\nCREATE TABLE times (t TIME, ts TIMESTAMP);\n\n\
statement ok\nINSERT INTO times VALUES ('00:00:00.000000001', '1969-12-31 23:59:59.999999999'), (NULL, NULL);\n\n\
query DP\nSELECT t, ts FROM times;\n----\n00:00:00.000000001 1969-12-31T23:59:59.999999999\nNULL NULL\n";
    let case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
    let table = &case.tables[0];
    assert_eq!(table.rows[0], [SltValue::Integer(1), SltValue::Integer(-1)]);
    let batch = slt_oracle_source_batch(table);
    assert_eq!(
        batch.column(0).data_type(),
        &DataType::Time64(TimeUnit::Nanosecond)
    );
    let rows = read_slt_rows(&[batch]).unwrap();
    assert_eq!(
        render_slt_rows(&rows),
        [
            "00:00:00.000000001 1969-12-31T23:59:59.999999999",
            "NULL NULL"
        ]
    );
    let invalid = fixture.replace("00:00:00.000000001", "not-a-time");
    assert!(adapt_blocks(&parse_slt(&invalid).unwrap()).is_err());
    let seconds = arrow::array::Time32SecondArray::from(vec![Some(79283), None]);
    let batch = RecordBatch::try_from_iter([("v", Arc::new(seconds) as ArrayRef)]).unwrap();
    let ty = batch.column(0).data_type();
    validate_slt_output_types("D", std::slice::from_ref(ty)).unwrap();
    assert!(validate_slt_output_types("I", std::slice::from_ref(ty)).is_err());
    assert_eq!(
        render_slt_rows(&read_slt_rows(&[batch]).unwrap()),
        ["22:01:23", "NULL"]
    );
    let zoned = DataType::Timestamp(TimeUnit::Nanosecond, Some("Europe/Berlin".into()));
    assert_eq!(
        slt_output_data_type(&zoned).unwrap(),
        SqlDataType::Timestamp {
            timezone: Some("Europe/Berlin".into())
        }
    );
    assert!(ctas_arrow_type(&zoned).is_none());
    assert!(ctas_arrow_type(&DataType::Timestamp(TimeUnit::Microsecond, None)).is_none());
}

#[tokio::test]
async fn date_part_and_extract_arrow_cast_times_match_df56_and_restore() {
    // DF56 datetime/date_part.slt: scalar time casts at inventory indices
    // 113–125, 127–139, 141–153, 155–159, 164–166 and 174–179.
    async fn check(sql: String, kind: &str, expected: &str) {
        let fixture = format!("query {kind}\n{sql}\n----\n{expected}\n");
        let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
        assert_eq!(case.query_sql, sql);
        execute_case(&case)
            .await
            .unwrap_or_else(|error| panic!("{fixture}: {error}"));
    }

    for (time, target, millis, micros, nanos, epoch) in [
        (
            "23:32:50",
            "Time32(Second)",
            "50000",
            "50000000",
            "50000000000",
            "84770",
        ),
        (
            "23:32:50.123",
            "Time32(Millisecond)",
            "50123",
            "50123000",
            "50123000000",
            "84770.123",
        ),
        (
            "23:32:50.123456",
            "Time64(Microsecond)",
            "50123",
            "50123456",
            "50123456000",
            "84770.123456",
        ),
        (
            "23:32:50.123456789",
            "Time64(Nanosecond)",
            "50123",
            "50123456",
            "50123456789",
            "84770.123456789",
        ),
    ] {
        let cast = format!("arrow_cast('{time}'::time, '{target}')");
        for (part, expected) in [
            ("hour", "23"),
            ("minute", "32"),
            ("second", "50"),
            ("millisecond", millis),
            ("microsecond", micros),
        ] {
            check(format!("SELECT date_part('{part}', {cast})"), "I", expected).await;
            check(format!("SELECT extract({part} from {cast})"), "I", expected).await;
        }
        if target == "Time64(Nanosecond)" {
            check(format!("SELECT extract(us from {cast})"), "I", micros).await;
            check(
                format!("SELECT date_part('nanosecond', {cast})"),
                "I",
                nanos,
            )
            .await;
        } else {
            check(
                format!("SELECT extract(nanosecond from {cast})"),
                "I",
                nanos,
            )
            .await;
        }
        check(format!("SELECT date_part('epoch', {cast})"), "R", epoch).await;
        check(format!("SELECT extract(epoch from {cast})"), "R", epoch).await;
    }
}

#[tokio::test]
async fn native_select_ctas_preserves_temporal_units_zones_and_duplicate_ticks() {
    use arrow::datatypes::TimeUnit;
    let fixture = "statement ok\nCREATE TABLE clocks AS VALUES \
        ('1970-01-01T00:00:00.123456789'), (NULL), ('1970-01-01T00:00:00.123456789');\n\n\
statement ok\nCREATE TABLE instants AS SELECT \
        arrow_cast(column1, 'Timestamp(Nanosecond, Some(\"UTC\"))') AS ns, \
        arrow_cast(column1, 'Timestamp(µs)') AS us FROM clocks;\n\n\
query I\nSELECT 1;\n----\n1\n";
    let case = adapt_blocks_with_native_ctas(&parse_slt(fixture).unwrap())
        .await
        .unwrap();
    let table = case.tables.iter().find(|t| t.name == "instants").unwrap();
    let batch = slt_oracle_source_batch(table);
    assert_eq!(table.columns, ["ns", "us"]);
    assert_eq!(table.nullable, [true, true]);
    assert_eq!(
        batch.column(0).data_type(),
        &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
    );
    assert_eq!(
        batch.column(1).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, None)
    );
    let pair = vec![SltValue::Integer(123456789), SltValue::Integer(123456)];
    assert!(ctas_typed_bags_match(
        &table.rows,
        &vec![pair.clone(), vec![SltValue::Null; 2], pair],
    ));
    assert_eq!(
        decode_slt_rows(&[batch], RowPurpose::Constant).unwrap(),
        table.rows
    );
    assert_eq!(
        slt_catalog_types(&table.types[0]).unwrap(),
        (
            VelorixLogicalTypeV1::Timestamp {
                timezone: Some("UTC".into())
            },
            ArrowPhysicalTypeV1::TimestampNanosecond {
                timezone: Some("UTC".into())
            },
        )
    );
    assert_eq!(
        slt_catalog_types(&table.types[1]),
        Err(DataType::Timestamp(TimeUnit::Microsecond, None))
    );
}

#[test]
fn native_select_ctas_temporal_layouts_round_trip_without_scaling() {
    use arrow::datatypes::TimeUnit::*;
    let mut layouts = vec![
        (DataType::Date64, -86_400_000),
        (DataType::Time32(Second), 86_399),
        (DataType::Time32(Millisecond), 86_399_999),
        (DataType::Time64(Microsecond), 86_399_999_999),
        (DataType::Time64(Nanosecond), 86_399_999_999_999),
    ];
    for unit in [Second, Millisecond, Microsecond, Nanosecond] {
        for zone in [None, Some("America/Denver".into()), Some("+00:00".into())] {
            layouts.push((DataType::Timestamp(unit, zone), -1));
        }
    }
    for (ty, ticks) in layouts {
        let kind = ctas_select_arrow_type(&ty).unwrap();
        assert_eq!(kind.arrow_type(), ty);
        for cells in [
            vec![],
            vec![SltValue::Null],
            vec![SltValue::Integer(ticks), SltValue::Null],
        ] {
            let array = slt_values_array(&kind, cells.iter());
            assert_eq!(array.data_type(), &ty);
            let batch = RecordBatch::try_from_iter([("v", array)]).unwrap();
            assert_eq!(
                decode_slt_rows(&[batch], RowPurpose::Constant).unwrap(),
                cells
                    .into_iter()
                    .map(|cell| vec![cell])
                    .collect::<SltRows>(),
            );
        }
    }
    for invalid in [
        DataType::Time32(Microsecond),
        DataType::Time64(Second),
        DataType::Timestamp(Second, Some(" ".into())),
    ] {
        assert!(ctas_select_arrow_type(&invalid).is_none());
    }
}

#[test]
fn native_select_ctas_keeps_exact_decimal_coefficients_and_nulls() {
    let sql = "CREATE TABLE t AS SELECT v FROM src";
    let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
        panic!("expected CTAS")
    };
    let (_, mut schema, _) = source_free_runtime("SELECT 1 AS v").unwrap();
    schema.columns[0].data_type = SqlDataType::Decimal {
        precision: 38,
        scale: 6,
    };
    schema.columns[0].nullable = true;
    let coefficient = -12345678901234567890123456789012345678_i128;
    let array = arrow::array::Decimal128Array::from(vec![Some(coefficient), None])
        .with_precision_and_scale(38, 6)
        .unwrap();
    let batch = RecordBatch::try_from_iter([("v", Arc::new(array) as ArrayRef)]).unwrap();
    validate_native_ctas_output(sql, &schema, std::slice::from_ref(&batch)).unwrap();
    let (_, types, nullable, rows) =
        bind_ctas_declared_batches(sql, &create, &schema, vec![batch]).unwrap();
    assert_eq!(types[0].arrow_type(), DataType::Decimal128(38, 6));
    assert_eq!(nullable, [true]);
    assert_eq!(
        rows,
        [
            vec![SltValue::Decimal(coefficient, 6)],
            vec![SltValue::Null]
        ]
    );
    assert!(ctas_select_arrow_type(&DataType::Decimal128(5, 6)).is_none());
    assert!(ctas_select_arrow_type(&DataType::Decimal128(5, -1)).is_none());
}

#[test]
fn native_select_ctas_checks_temporal_and_decimal_metadata_on_empty_batches() {
    use arrow::datatypes::TimeUnit;
    let sql = "CREATE TABLE t AS SELECT v FROM src";
    let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
        panic!("expected CTAS")
    };
    let (_, mut schema, _) = source_free_runtime("SELECT 1 AS v").unwrap();
    let empty =
        |ty| RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new("v", ty, false)])));
    for (ty, wrong) in [
        (DataType::Decimal128(19, 5), DataType::Decimal128(19, 4)),
        (DataType::Decimal128(19, 5), DataType::Decimal128(20, 5)),
        (
            DataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
            DataType::Timestamp(TimeUnit::Second, Some("+00:00".into())),
        ),
    ] {
        schema.columns[0].data_type = slt_output_data_type(&ty).unwrap();
        let (_, types, _, rows) =
            bind_ctas_declared_batches(sql, &create, &schema, vec![empty(ty.clone())]).unwrap();
        assert_eq!(types[0].arrow_type(), ty);
        assert!(rows.is_empty());
        let error =
            bind_ctas_declared_batches(sql, &create, &schema, vec![empty(wrong)]).unwrap_err();
        assert!(error.reason.starts_with(CTAS_RUNTIME_FAILURE));
    }
    schema.columns[0].data_type = SqlDataType::Time;
    let mixed = vec![
        empty(DataType::Time32(TimeUnit::Second)),
        empty(DataType::Time64(TimeUnit::Microsecond)),
    ];
    let error = bind_ctas_declared_batches(sql, &create, &schema, mixed).unwrap_err();
    assert!(error.reason.starts_with(CTAS_RUNTIME_FAILURE));
}

#[tokio::test]
async fn table_backed_timestamp_ctas_registers_epochs_not_display_strings() {
    let fixture = "statement ok\nCREATE TABLE ts_data(ts BIGINT, value INT) AS VALUES (1599572549190855123, 1), (NULL, 2);\n\n\
statement ok\nCREATE TABLE ts_data_nanos AS SELECT arrow_cast(ts, 'Timestamp(ns)') AS ts, value FROM ts_data;\n\n\
query P rowsort\nSELECT ts FROM ts_data_nanos;\n----\n2020-09-08T13:42:29.190855123\nNULL\n";
    let case = adapt_blocks_with_native_ctas(&parse_slt(fixture).unwrap())
        .await
        .unwrap();
    let table = case
        .tables
        .iter()
        .find(|table| table.name == "ts_data_nanos")
        .unwrap();
    assert_eq!(table.types[0], SltColumnType::TimestampNanosecond);
    assert!(table
        .rows
        .iter()
        .any(|row| row[0] == SltValue::Integer(1599572549190855123)));
    assert!(table.rows.iter().any(|row| row[0] == SltValue::Null));
    let rows = read_slt_rows(&[slt_oracle_source_batch(table)]).unwrap();
    assert!(rows
        .iter()
        .any(|row| row[0].render() == "2020-09-08T13:42:29.190855123"));
}

#[tokio::test]
async fn zoned_relation_filter_and_projection_survive_restore_and_next_ingest() {
    let mut table = SltTable {
        name: "clock_input".into(),
        columns: vec!["ts".into()],
        types: vec![SltColumnType::TimestampNanosecond],
        nullable: vec![false],
        rows: vec![vec![SltValue::Integer(1_705_320_000_000_000_000)]],
        external: false,
    };
    let sql = "SELECT ts::timestamptz::timestamp AS shifted FROM clock_input WHERE ts::timestamptz::timestamp > ts";
    let ((identity, schema, mut runtime), inputs) =
        table_backed_ctas_runtime(sql, &[&table], Some("America/Denver"))
            .await
            .unwrap();
    let mut next = inputs.clone();
    runtime
        .apply_changes(1, EpochIdempotencyKey::new("winter").unwrap(), inputs)
        .unwrap();
    let checkpoint = runtime.checkpoint().unwrap();
    let mut wrong = checkpoint.clone();
    wrong.identity.planner_identity =
        velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::scalar_planner_identity(
            Some("UTC"),
        );
    assert!(restore_standing_runtime(wrong).is_err());
    let mut restored = restore_standing_runtime(checkpoint).unwrap();
    table.rows = vec![vec![SltValue::Integer(1_719_835_200_000_000_000)]];
    next[0].batches = vec![slt_source_batch(&table)];
    next[0].start_offset_inclusive = 1;
    next[0].end_offset_exclusive = 2;
    restored
        .apply_changes(2, EpochIdempotencyKey::new("summer").unwrap(), next)
        .unwrap();
    let rows = snapshot_slt_rows(
        restored.as_ref(),
        &identity,
        &schema.relation_id,
        &schema,
        "P",
        2,
    )
    .unwrap();
    assert_eq!(
        render_slt_rows(&rows),
        ["2024-01-15T19:00:00", "2024-07-01T18:00:00"]
    );
}

#[tokio::test]
async fn scalar_filter_binds_only_the_visible_table_qualifier() {
    let setup = "statement ok\nCREATE TABLE dates (dt date) AS VALUES (DATE '2024-01-23'), (DATE '2023-11-30');\n\n";
    for (source, qualifier) in [("dates t", "t"), ("dates", "dates")] {
        let report = run_slt_fixture(&format!("{setup}query D\nSELECT {qualifier}.dt FROM {source} WHERE arrow_cast('2024-01-01', 'Utf8View') < {qualifier}.dt;\n----\n2024-01-23\n")).await;
        assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    }
    let catalog = register_slt_relation(&SltTable {
        name: "dates".into(),
        columns: vec!["dt".into()],
        types: vec![SltColumnType::Date32],
        nullable: vec![true],
        rows: vec![],
        external: false,
    });
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_scalar_view;
    let plan = try_plan_datafusion_scalar_view(
        r#"SELECT "T".* FROM dates AS "T" WHERE "T".dt IS NOT NULL"#,
        &catalog,
        "qualified_star",
        None,
        Default::default(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(plan.output_schema.columns.len(), 1);
    assert_eq!(plan.output_schema.columns[0].name, "dt");
    let report = run_slt_fixture(&format!("{setup}query D\nSELECT t.* FROM dates t WHERE arrow_cast('2024-01-01', 'Utf8View') < t.dt;\n----\n2024-01-23\n")).await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    for qualifier in ["dates", "__velorix_input", r#""T""#] {
        for sql in [
            format!("SELECT {qualifier}.* FROM dates t"),
            format!("SELECT {qualifier}.dt FROM dates t"),
            format!("SELECT t.dt FROM dates t WHERE {qualifier}.dt IS NULL"),
        ] {
            let plan = try_plan_datafusion_scalar_view(
                &sql,
                &catalog,
                "bad_alias",
                None,
                Default::default(),
            )
            .await
            .unwrap();
            assert!(plan.is_none(), "{sql}");
        }
    }
}

#[test]
fn ctas_temporal_values_keep_signed_epoch_and_nanosecond_precision() {
    let sql = "CREATE TABLE t AS VALUES ('1969-12-31'::date, '1969-12-31T23:59:59.999999999'::timestamp), (NULL, NULL), ('1970-01-01'::date, '1970-01-01T00:00:00.000000001'::timestamp)";
    let Statement::CreateTable(create) = parse_one(sql).unwrap() else {
        panic!("CTAS")
    };
    let (types, _, rows) = prepare_ctas_values(&create.query.unwrap().body, sql, None).unwrap();
    assert_eq!(
        types,
        [SltColumnType::Date32, SltColumnType::TimestampNanosecond]
    );
    assert_eq!(
        rows,
        vec![
            vec![SltValue::Integer(-1), SltValue::Integer(-1)],
            vec![SltValue::Null, SltValue::Null],
            vec![SltValue::Integer(0), SltValue::Integer(1)]
        ]
    );
    assert!(literal_table_declared_type("TIMESTAMPTZ").is_none());
}

#[tokio::test]
async fn in_list_uses_arrow_float_equality_and_null_probe_short_circuit() {
    let setup = "statement ok\nCREATE TABLE t AS VALUES (1, 'NaN'::double, 'NaN'::double), (2, '-NaN'::double, 'NaN'::double), (3, 3.0, 3.0);\n\n";
    for query in [
        "query I rowsort\nSELECT column1 FROM t WHERE column2 IN (column3, 7.0);\n----\n1\n3\n",
        "query I rowsort\nSELECT column1 FROM t WHERE NULL IN (column2, column2 + 1);\n----\n",
    ] {
        let report = run_slt_fixture(&format!("{setup}{query}")).await;
        assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    }
}

#[tokio::test]
async fn fixed_string_arguments_infer_bare_null_and_count_unicode_scalars() {
    let setup = "statement ok\nCREATE TABLE t AS VALUES (1, '한🙂'), (2, ''), (3, NULL);\n\n";
    for query in [
        "query I rowsort\nSELECT levenshtein(column2, '한글') FROM t;\n----\n1\n2\nNULL\n",
        "query I\nSELECT levenshtein('kitten', 'sitting');\n----\n3\n",
        "query I\nSELECT levenshtein(NULL, NULL);\n----\nNULL\n",
        "query I\nSELECT character_length(NULL);\n----\nNULL\n",
    ] {
        let report = run_slt_fixture(&format!("{setup}{query}")).await;
        assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    }
}

#[tokio::test]
async fn large_string_distance_and_position_match_oracle_width() {
    let report = run_slt_fixture("statement ok\nCREATE TABLE src AS VALUES ('ab'), ('abc');\n\nstatement ok\nCREATE TABLE t AS SELECT arrow_cast(column1, 'LargeUtf8') AS s FROM src;\n\nquery III rowsort\nSELECT levenshtein(s, 'abc'), strpos(s, 'b'), levenshtein(s, NULL) FROM t;\n----\n0 2 NULL\n1 2 NULL\n").await;
    assert_eq!(report.counts.pass, 1, "{:?}", report.records);
}

#[tokio::test]
async fn sql_integer_cast_literals_preserve_width_limits_and_nulls() {
    for query in [
        "query III\nSELECT CAST(-128 AS TINYINT), 32767::SMALLINT, NULL::TINYINT;\n----\n-128 32767 NULL\n",
        "query IIII\nSELECT 255::TINYINT UNSIGNED, 65535::SMALLINT UNSIGNED, 4294967295::INTEGER UNSIGNED, '18446744073709551615'::BIGINT UNSIGNED;\n----\n255 65535 4294967295 18446744073709551615\n",
    ] {
        let report = run_slt_fixture(query).await;
        assert_eq!(report.counts.pass, 1, "{:?}", report.records);
    }
    for expr in [
        "128::tinyint",
        "cast(-1 as smallint unsigned)",
        "65536::smallint unsigned",
    ] {
        let report = run_slt_fixture(&format!("query I\nSELECT {expr};\n----\n0\n")).await;
        assert!(
            report.records[0].detail.contains("out-of-range"),
            "{:?}",
            report.records
        );
    }
}

#[tokio::test]
async fn substring_null_controls_are_not_omitted_arguments() {
    for query in [
        "query TTTT\nSELECT substr('abc', 2), substr('abc', 2, NULL), substr('abc', CAST(NULL AS INT), -1), substring(NULL FROM 2);\n----\nbc NULL NULL NULL\n",
        "statement ok\nCREATE TABLE src AS VALUES (1, '한🙂z', 2, 1), (2, 'abc', NULL, -1), (3, 'abc', 1, NULL);\n\nquery IT rowsort\nSELECT column1, substr(column2, column3, column4) AS piece FROM src;\n----\n1 🙂\n2 NULL\n3 NULL\n"
    ] {
        let report = run_slt_fixture(query).await;
        assert_eq!(report.counts.pass,1,"{:?}",report.records);
    }
}

#[tokio::test]
async fn composite_join_null_safety_tracks_sorted_keys_and_preserved_side() {
    let setup = "statement ok\nCREATE TABLE a (x INT, y INT, label TEXT);\n\nstatement ok\nCREATE TABLE b (i INT, j INT, item TEXT);\n\nstatement ok\nINSERT INTO a VALUES(1,NULL,'a'),(1,NULL,'a'),(NULL,2,'b');\n\nstatement ok\nINSERT INTO b VALUES(1,NULL,'c'),(NULL,2,'d');\n\n";
    for (join, condition, rows) in [
        (
            "INNER",
            "(b.j IS NOT DISTINCT FROM a.y) AND a.x = b.i",
            "a c\na c",
        ),
        (
            "RIGHT",
            "(a.y IS NOT DISTINCT FROM b.j) AND a.x = b.i",
            "NULL d\na c\na c",
        ),
        (
            "FULL",
            "(a.y IS NOT DISTINCT FROM b.j) AND a.x = b.i",
            "NULL d\na c\na c\nb NULL",
        ),
        (
            "LEFT",
            "(a.y IS NOT DISTINCT FROM b.j) AND (b.i IS NOT DISTINCT FROM a.x)",
            "a c\na c\nb d",
        ),
        ("LEFT", "a.y = b.j AND a.x = b.i", "a NULL\na NULL\nb NULL"),
    ] {
        let fixture=format!("{setup}query TT rowsort\nSELECT a.label, b.item FROM a {join} JOIN b ON {condition};\n----\n{rows}\n");
        let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
        execute_case(&case)
            .await
            .unwrap_or_else(|e| panic!("{join}: {e}"));
    }
}

#[cfg(test)]
mod slt_safe_values_q {
    include!("fixtures/slt_safe_values_q.inc.rs");
}
