#[allow(dead_code)]
mod runner {
    include!("datafusion_slt_adapter.rs");
    mod inventory_runner {
        use super::*;
        include!("fixtures/slt_generation_tests.inc.rs");
        include!("fixtures/slt_delete_prefix.inc.rs");
        include!("fixtures/slt_explain_format.inc.rs");
        include!("fixtures/slt_explain_catalog.inc.rs");
        include!("fixtures/slt_explain_literals.inc.rs");
        include!("fixtures/slt_explain_scratch.inc.rs");
        include!("fixtures/slt_explain_providers.inc.rs");
        include!("fixtures/slt_explain_derived.inc.rs");
        include!("fixtures/slt_explain_exports.inc.rs");
        include!("fixtures/slt_explain_views.inc.rs");
        include!("fixtures/slt_explain_session.inc.rs");
        include!("fixtures/slt_explain_inventory.inc.rs");
        include!("fixtures/slt_explain_partition_tests.inc.rs");
        include!("fixtures/slt_prior_catalog.inc.rs");
        include!("fixtures/slt_prior_error.inc.rs");
        include!("fixtures/slt_prior_error_tests.inc.rs");
        include!("fixtures/slt_verified_apply_error.inc.rs");
        include!("fixtures/slt_strict_prefix.inc.rs");
        include!("fixtures/slt_prefix_batches.inc.rs");
        include!("fixtures/slt_result_csv.inc.rs");
        use futures::FutureExt;
        use serde_json::json;
        use sha2::{Digest, Sha256};
        use sqllogictest::{
            ColumnType, Condition, Connection, Control, Injected, QueryExpect, Record, ResultMode,
            SortMode, StatementExpect,
        };
        use std::{
            collections::{BTreeMap, BTreeSet},
            fs,
            io::{BufWriter, Write},
            panic::AssertUnwindSafe,
            path::{Path, PathBuf},
        };

        #[derive(Clone, Debug, Eq, PartialEq)]
        struct SltType(char);
        impl ColumnType for SltType {
            fn from_char(value: char) -> Option<Self> {
                Some(Self(value))
            }
            fn to_char(&self) -> char {
                self.0
            }
        }

        #[derive(Clone)]
        struct ResultRows {
            types: Vec<SltType>,
            rows: Vec<Vec<String>>,
        }

        impl sqllogictest::DB for ResultRows {
            type Error = std::io::Error;
            type ColumnType = SltType;

            fn run(&mut self, _sql: &str) -> Result<sqllogictest::DBOutput<SltType>, Self::Error> {
                Ok(sqllogictest::DBOutput::Rows {
                    types: self.types.clone(),
                    rows: self.rows.clone(),
                })
            }
        }

        async fn official_rows_match(
            record: &Record<SltType>,
            actual: Vec<Vec<String>>,
            sort: SortMode,
            result_mode: ResultMode,
            hash_threshold: u64,
        ) -> Result<bool, &'static str> {
            let Record::Query {
                expected:
                    QueryExpect::Results {
                        types,
                        label: _,
                        results,
                        ..
                    },
                ..
            } = record
            else {
                return Err("unsupported official expectation");
            };
            if types.is_empty()
                || types
                    .iter()
                    .any(|kind| !matches!(kind.0, '?' | 'B' | 'D' | 'I' | 'P' | 'T' | 'R'))
            {
                return Err("unsupported official result type");
            }
            if actual.iter().any(|row| row.len() != types.len()) {
                return Err("actual row width does not match official types");
            }
            let threshold =
                usize::try_from(hash_threshold).map_err(|_| "hash threshold out of range")?;
            let output = ResultRows {
                types: types.clone(),
                rows: actual.clone(),
            };
            let mut runner =
                sqllogictest::Runner::new(move || std::future::ready(Ok(output.clone())));
            runner.add_label("Datafusion");
            runner.with_hash_threshold(threshold);
            runner
                .run_async(Record::Control(Control::SortMode(sort)))
                .await
                .map_err(|_| "unable to set official sort mode")?;
            runner
                .run_async(Record::Control(Control::ResultMode(result_mode)))
                .await
                .map_err(|_| "unable to set official result mode")?;
            match runner.run_async(record.clone()).await {
                Ok(_) => Ok(true),
                Err(error)
                    if matches!(
                        error.kind(),
                        sqllogictest::TestErrorKind::QueryResultMismatch { .. }
                    ) =>
                {
                    Ok(official_whitespace_only_text_rows_match(
                        types,
                        results,
                        &actual,
                        sort,
                        result_mode,
                    ) || official_rowsort_matches_as_a_bag(
                        types,
                        results,
                        &actual,
                        sort,
                        result_mode,
                    ))
                }
                Err(_) => Err("official runner could not verify result"),
            }
        }

        fn official_comparison_sort(sql: &str, sort: SortMode) -> SortMode {
            if sort == SortMode::NoSort && !query_has_order_by(sql) {
                SortMode::RowSort
            } else {
                sort
            }
        }

        fn official_whitespace_only_text_rows_match(
            types: &[SltType],
            expected: &[String],
            actual: &[Vec<String>],
            sort: SortMode,
            result_mode: ResultMode,
        ) -> bool {
            types.iter().all(|kind| kind.0 == 'T')
                && (sort == SortMode::NoSort || (sort == SortMode::RowSort && expected.len() == 1))
                && result_mode == ResultMode::RowWise
                && expected.len() == actual.len()
                && actual.iter().all(|row| row.len() == types.len())
                && actual
                    .iter()
                    .flatten()
                    .any(|value| !value.is_empty() && value.trim().is_empty())
                && expected
                    .iter()
                    .zip(actual)
                    .all(|(expected, row)| expected == &row.join(" "))
        }

        fn official_rowsort_matches_as_a_bag(
            types: &[SltType],
            expected: &[String],
            actual: &[Vec<String>],
            sort: SortMode,
            result_mode: ResultMode,
        ) -> bool {
            if sort != SortMode::RowSort || result_mode != ResultMode::RowWise {
                return false;
            }
            let types_str = types.iter().map(|kind| kind.0).collect::<String>();
            let actual_lines = actual.iter().map(|row| row.join(" ")).collect::<Vec<_>>();
            // R also represents Decimal128. At this point the Arrow type is
            // gone: reparsing either side as f64 can erase scale or low digits.
            // A row-sort retry may change order only, never numeric spelling.
            if types_str.contains('R') {
                let mut actual_sorted = actual_lines;
                let mut expected_sorted = expected.to_vec();
                actual_sorted.sort_unstable();
                expected_sorted.sort_unstable();
                return actual_sorted == expected_sorted;
            }
            if let (Ok(actual_rows), Ok(expected_rows)) = (
                parse_slt_expected_rows(&types_str, &actual_lines),
                parse_slt_expected_rows(&types_str, expected),
            ) {
                return slt_expected_rows_match(
                    &actual_rows,
                    &expected_rows,
                    expected,
                    &types_str,
                    true,
                );
            }
            // Text values may contain embedded spaces, which prevents whitespace
            // column splitting in `parse_slt_expected_rows`. Fall back to exact
            // multiset equality on rendered lines (trimming trailing whitespace,
            // matching SLT expectation line parsing).
            if expected.len() != actual.len()
                || actual.iter().any(|row| row.len() != types.len())
                || !types
                    .iter()
                    .all(|kind| matches!(kind.0, 'T' | 'B' | 'I' | 'P' | 'D' | '?'))
            {
                return false;
            }
            let mut actual_sorted = actual_lines
                .iter()
                .map(|line| line.trim_end())
                .collect::<Vec<_>>();
            let mut expected_sorted = expected
                .iter()
                .map(|line| line.trim_end())
                .collect::<Vec<_>>();
            actual_sorted.sort_unstable();
            expected_sorted.sort_unstable();
            actual_sorted == expected_sorted
        }

        // A non-ANSI Spark ABS may wrap the minimum signed value to itself.
        // Only diagnose a profile gap for the same width as the checked error.
        fn expects_wrapped_abs(detail: &str, results: &[String]) -> bool {
            let min = match detail.strip_prefix("RUNTIME_INGEST: integer overflow in ABS for ") {
                Some("Int8") => i64::from(i8::MIN),
                Some("Int16") => i64::from(i16::MIN),
                Some("Int32") => i64::from(i32::MIN),
                Some("Int64") => i64::MIN,
                _ => return false,
            };
            results
                .iter()
                .flat_map(|row| row.split_whitespace())
                .any(|v| v.parse::<i64>() == Ok(min))
        }

        #[test]
        fn checked_abs_keeps_unrelated_errors_visible() {
            let error = "RUNTIME_INGEST: integer overflow in ABS for Int16";
            assert!(expects_wrapped_abs(error, &["1 -32768".into()]));
            assert!(!expects_wrapped_abs(error, &["-128".into()]));
            assert!(!expects_wrapped_abs(
                "RUNTIME_INGEST: invalid state",
                &["-32768".into()]
            ));
        }

        fn unreplayed_session_type_mismatch_outcome(
            required_session: Option<&serde_json::Value>,
        ) -> &'static str {
            if required_session.is_some_and(|session| session["replayed"] == false) {
                "adapter_blocked"
            } else {
                "failed"
            }
        }

        fn failure_classification(sql: &str, detail: &str) -> Option<&'static str> {
            if detail.starts_with("required_session_profile_unreplayed:") {
                return Some("harness_required_session_unreplayed");
            }
            if ordered_snapshot_policy_evidence(detail) {
                return Some("oracle_order_policy_difference");
            }
            if !detail.starts_with("runtime/DataFusion mismatch:") {
                return None;
            }
            // Match the complete ordered evidence, not just the differing percentile.
            // Never fall through to scalar rounding rules for a partial grouped result.
            if sql == "SELECT c1, percentile_cont(0.95) WITHIN GROUP (ORDER BY c3) FROM aggregate_test_100 GROUP BY c1 ORDER BY c1" {
                return (detail == concat!(
                    "runtime/DataFusion mismatch: ",
                    "[[Text(\"a\"), Float64(4634274385308418047)], ",
                    "[Text(\"b\"), Float64(4634485491540951040)], ",
                    "[Text(\"c\"), Float64(4638003928749834239)], ",
                    "[Text(\"d\"), Float64(4638376883093975859)], ",
                    "[Text(\"e\"), Float64(4637581716284768256)]] vs ",
                    "[[Text(\"a\"), Float64(4634274385308418048)], ",
                    "[Text(\"b\"), Float64(4634485491540951040)], ",
                    "[Text(\"c\"), Float64(4638003928749834240)], ",
                    "[Text(\"d\"), Float64(4638376882953238371)], ",
                    "[Text(\"e\"), Float64(4637581716284768256)]]"
                ))
                .then_some("oracle_numeric_policy_difference");
            }
            let lower = sql.to_ascii_lowercase();
            let bits = detail
                .split("Float64(")
                .skip(1)
                .filter_map(|part| part.split_once(')')?.0.parse::<u64>().ok())
                .collect::<Vec<_>>();
            // Exact rational arithmetic (Velorix) vs DataFusion f64 rounding on
            // pinned aggregate_test_100 queries. Match exact bit pairs only so
            // unrelated mismatches remain execution failures.
            if lower.contains("median(c6)")
                && lower.contains("aggregate_test_100")
                && bits == [4_877_184_587_735_480_327, 4_877_184_587_735_480_326]
            {
                return Some("oracle_numeric_policy_difference");
            }
            if lower.contains("percentile_cont(0.05)")
                && lower.contains("order by c3 desc")
                && lower.contains("aggregate_test_100")
                && bits == [4_638_010_965_624_252_006, 4_638_010_965_483_514_518]
            {
                return Some("oracle_numeric_policy_difference");
            }
            if !lower.contains("percentile_cont") {
                return None;
            }
            let values = bits.into_iter().map(f64::from_bits).collect::<Vec<_>>();
            if values.len() != 2 {
                return None;
            }
            let integer = values.iter().copied().find(|value| value.fract() == 0.0)?;
            let rounded = values.iter().copied().find(|value| value.fract() != 0.0)?;
            let difference = (integer - rounded).abs();
            (integer.is_finite()
                && rounded.is_finite()
                && (0.000009..=0.000011).contains(&difference)
                && ((rounded * 100_000.0) - (rounded * 100_000.0).round()).abs() < 1e-7)
                .then_some("oracle_numeric_policy_difference")
        }

        fn expected_error_policy_difference(
            sql: &str,
            expected: &sqllogictest::ExpectedError,
        ) -> Option<String> {
            let expected = expected.to_string();
            let sql = sql.to_ascii_lowercase();
            let kind = if expected.contains("Invalid interval arithmetic operation:")
                && sql.contains("interval")
                && (sql.contains('*') || sql.contains('/'))
            {
                "oracle_rejects_interval_scalar_arithmetic"
            } else if expected.contains("exceeds the maximum supported precision: 76")
                || expected.contains("exceeds the minimum supported scale: \\-128")
            {
                "oracle_rejects_wider_decimal_literal"
            } else {
                return None;
            };
            Some(json!({"kind": kind, "expected_error": expected}).to_string())
        }

        fn policy_difference_outcome(classification: Option<&'static str>) -> Option<&'static str> {
            match classification {
                Some("oracle_numeric_policy_difference") => {
                    Some("oracle_numeric_policy_difference")
                }
                Some("oracle_order_policy_difference") => Some("oracle_order_policy_difference"),
                _ => None,
            }
        }

        fn aggregate_file_counts(
            totals: &mut BTreeMap<String, usize>,
            file_counts: &BTreeMap<&str, usize>,
        ) {
            for (outcome, count) in file_counts {
                *totals.entry((*outcome).to_owned()).or_default() += *count;
            }
        }

        fn ordered_snapshot_policy_evidence(detail: &str) -> bool {
            let Some(payload) = detail.strip_prefix("POLICY_DIFFERENCE:") else {
                return false;
            };
            let Ok(payload) = serde_json::from_str::<serde_json::Value>(payload) else {
                return false;
            };
            if payload["kind"] != "materialized_snapshot_order_is_not_sql_order"
                || payload["rows_equal_as_unordered_multiset"] != true
                || payload["snapshot_order"] != "canonical materialized key order"
                || payload["public_api_order_by_verified"] != false
            {
                return false;
            }
            let (Some(snapshot_rows), Some(expected_rows)) = (
                payload["snapshot_rows"].as_array(),
                payload["expected_sql_rows"].as_array(),
            ) else {
                return false;
            };
            let rows_are_strings = |rows: &[serde_json::Value]| {
                rows.iter().all(|row| {
                    row.as_array()
                        .is_some_and(|values| values.iter().all(serde_json::Value::is_string))
                })
            };
            if !rows_are_strings(snapshot_rows) || !rows_are_strings(expected_rows) {
                return false;
            }
            let mut snapshot_rows = snapshot_rows.clone();
            let mut expected_rows = expected_rows.clone();
            snapshot_rows.sort_by_key(serde_json::Value::to_string);
            expected_rows.sort_by_key(serde_json::Value::to_string);
            snapshot_rows == expected_rows
                && payload["snapshot_rows"] != payload["expected_sql_rows"]
        }

        #[test]
        fn harness_whitespace_text_expectation_matches_exact_rendering_only() {
            let record =
                sqllogictest::parse::<SltType>("query TT\nselect '   ', '|'\n----\n    |\n")
                    .unwrap()
                    .into_iter()
                    .find(|record| matches!(record, Record::Query { .. }))
                    .unwrap();
            let expected = vec!["    |".to_string()];
            assert!(official_whitespace_only_text_rows_match(
                &[SltType('T'), SltType('T')],
                &expected,
                &[vec!["   ".into(), "|".into()]],
                SortMode::NoSort,
                ResultMode::RowWise,
            ));
            assert!(official_whitespace_only_text_rows_match(
                &[SltType('T'), SltType('T')],
                &expected,
                &[vec!["   ".into(), "|".into()]],
                SortMode::RowSort,
                ResultMode::RowWise,
            ));
            assert!(!official_whitespace_only_text_rows_match(
                &[SltType('T'), SltType('T')],
                &expected,
                &[vec!["  ".into(), "|".into()]],
                SortMode::NoSort,
                ResultMode::RowWise,
            ));
            assert!(futures::executor::block_on(official_rows_match(
                &record,
                vec![vec!["   ".into(), "|".into()]],
                SortMode::NoSort,
                ResultMode::RowWise,
                0,
            ))
            .unwrap());
        }

        #[test]
        fn harness_blocks_unreplayed_spark_type_mismatches() {
            let unreplayed = serde_json::json!({"profile":"spark", "replayed":false});
            let replayed = serde_json::json!({"profile":"spark", "replayed":true});
            assert_eq!(
                unreplayed_session_type_mismatch_outcome(Some(&unreplayed)),
                "adapter_blocked"
            );
            assert_eq!(
                unreplayed_session_type_mismatch_outcome(Some(&replayed)),
                "failed"
            );
            assert_eq!(unreplayed_session_type_mismatch_outcome(None), "failed");
        }

        #[test]
        fn pinned_aggregate_rounding_differences_require_the_exact_bits() {
            for (sql, native, oracle) in [
                (
                    "SELECT median(c6) FROM aggregate_test_100",
                    4_877_184_587_735_480_327_u64,
                    4_877_184_587_735_480_326_u64,
                ),
                (
                    "SELECT percentile_cont(0.05) WITHIN GROUP (ORDER BY c3 DESC) FROM aggregate_test_100",
                    4_638_010_965_624_252_006,
                    4_638_010_965_483_514_518,
                ),
            ] {
                let mismatch = |bits| {
                    format!("runtime/DataFusion mismatch: [[Float64({native})]] vs [[Float64({bits})]]")
                };
                assert_eq!(
                    failure_classification(sql, &mismatch(oracle)),
                    Some("oracle_numeric_policy_difference")
                );
                assert_eq!(failure_classification(sql, &mismatch(oracle ^ 2)), None);
                assert_eq!(failure_classification("SELECT 1", &mismatch(oracle)), None);
            }
        }

        #[test]
        fn grouped_percentile_policy_requires_exact_ordered_typed_evidence() {
            let sql = "SELECT c1, percentile_cont(0.95) WITHIN GROUP (ORDER BY c3) FROM aggregate_test_100 GROUP BY c1 ORDER BY c1";
            // Pinned CSV, c3 ascending. For rank 1 + 19*(n-1)/20:
            // c1  n   rank   floor/ceil values
            // a  21  20      65/65
            // b  19  18.10   68/68
            // c  21  20     118/118
            // d  18  17.15  123/125
            // e  21  20     112/112
            // d: 123 + 2*3/20 = 123.3. DF56 truncates the binary64 fraction
            // to millionths before interpolation. Native a and c are one ULP low.
            let weight = ((0.95_f64 * 17.0).fract() * 1_000_000.0).trunc();
            assert_eq!(weight, 149_999.0);
            let rows = |values: [f64; 5]| -> SltRows {
                ["a", "b", "c", "d", "e"]
                    .into_iter()
                    .zip(values)
                    .map(|(key, value)| {
                        vec![
                            SltValue::Text(key.into()),
                            SltValue::Float64(value.to_bits()),
                        ]
                    })
                    .collect()
            };
            let actual = rows([
                65.0_f64.next_down(),
                68.0,
                118.0_f64.next_down(),
                123.3,
                112.0,
            ]);
            let oracle = rows([65.0, 68.0, 118.0, 123.0 + 2.0 * weight / 1_000_000.0, 112.0]);
            let detail =
                checked_ordered_dag_rows(actual.clone(), &oracle, &[0], QuerySortMode::NoSort)
                    .unwrap_err()
                    .to_string();
            let outcome = |query: &str, error: &str| {
                policy_difference_outcome(failure_classification(query, error))
                    .unwrap_or_else(|| native_error_outcome(error, SortMode::NoSort))
            };
            assert_eq!(outcome(sql, &detail), "oracle_numeric_policy_difference");
            assert_eq!(outcome(&sql.replace("0.95", "0.94"), &detail), "failed");
            for changed in [
                detail.replacen("Text(\"a\")", "Text(\"z\")", 1),
                detail.replace("Text(\"b\")", "Text(\"x\")"),
                detail.replace("4638376883093975859", "4638376883093975858"),
                detail.replace("4638376882953238371", "4638376882953238372"),
                detail.replace("Float64(", "Integer("),
                format!("SLT_ORDER_MISMATCH: snapshot={actual:?}, DataFusion={oracle:?}"),
                format!("{detail} extra"),
            ] {
                assert_eq!(outcome(sql, &changed), "failed", "{changed}");
            }
            let mut reordered = actual;
            reordered.swap(0, 1);
            let changed = format!("runtime/DataFusion mismatch: {reordered:?} vs {oracle:?}");
            assert_eq!(outcome(sql, &changed), "failed");
        }

        #[test]
        fn harness_reports_percentile_policy_difference_without_rewriting_detail() {
            let detail = format!(
                "runtime/DataFusion mismatch: [[Float64({})]] vs [[Float64({})]]",
                22.0f64.to_bits(),
                21.99999f64.to_bits()
            );
            assert_eq!(
                failure_classification(
                    "SELECT percentile_cont(0.3) WITHIN GROUP (ORDER BY v)",
                    &detail
                ),
                Some("oracle_numeric_policy_difference")
            );
            assert_eq!(failure_classification("SELECT sum(v)", &detail), None);
            assert_eq!(
                failure_classification(
                    "SELECT percentile_cont(0.3) WITHIN GROUP (ORDER BY v)",
                    "runtime/DataFusion mismatch: [[Float64(0)]] vs [[Float64(0)]]"
                ),
                None
            );
        }

        #[test]
        fn harness_separates_only_oracle_interval_arithmetic_error_policy() {
            let expected = sqllogictest::ExpectedError::Multiline(
                "Invalid interval arithmetic operation: Interval(MonthDayNano) * Interval(MonthDayNano)"
                    .into(),
            );
            let detail =
                expected_error_policy_difference("SELECT interval '1 day' * 21", &expected)
                    .unwrap();
            let payload: serde_json::Value = serde_json::from_str(&detail).unwrap();
            assert_eq!(payload["kind"], "oracle_rejects_interval_scalar_arithmetic");
            assert!(expected_error_policy_difference("SELECT 1 * 2", &expected).is_none());
            let other = sqllogictest::ExpectedError::Empty;
            assert!(
                expected_error_policy_difference("SELECT interval '1 day' * 21", &other).is_none()
            );

            let decimal = sqllogictest::ExpectedError::Multiline(
                "Decimal precision 77 exceeds the maximum supported precision: 76".into(),
            );
            let detail = expected_error_policy_difference("SELECT -1e-77", &decimal).unwrap();
            let payload: serde_json::Value = serde_json::from_str(&detail).unwrap();
            assert_eq!(payload["kind"], "oracle_rejects_wider_decimal_literal");
        }

        #[test]
        fn harness_classifies_only_structured_order_policy_evidence_separately() {
            let detail = format!(
                "POLICY_DIFFERENCE:{}",
                serde_json::json!({
                    "kind": "materialized_snapshot_order_is_not_sql_order",
                    "rows_equal_as_unordered_multiset": true,
                    "snapshot_order": "canonical materialized key order",
                    "public_api_order_by_verified": false,
                    "snapshot_rows": [["a"], ["b"]],
                    "expected_sql_rows": [["b"], ["a"]],
                })
            );
            let classification =
                failure_classification("SELECT value FROM t ORDER BY value LIMIT 2", &detail);
            assert_eq!(classification, Some("oracle_order_policy_difference"));
            assert_eq!(
                policy_difference_outcome(classification),
                Some("oracle_order_policy_difference")
            );
            let mut file_counts = BTreeMap::new();
            file_counts.insert("oracle_order_policy_difference", 1);
            let mut summary = BTreeMap::new();
            aggregate_file_counts(&mut summary, &file_counts);
            assert_eq!(summary.get("oracle_order_policy_difference"), Some(&1));
            assert_eq!(summary.get("failed"), None);

            let identical_rows = format!(
                "POLICY_DIFFERENCE:{}",
                serde_json::json!({
                    "kind": "materialized_snapshot_order_is_not_sql_order",
                    "rows_equal_as_unordered_multiset": true,
                    "snapshot_order": "canonical materialized key order",
                    "public_api_order_by_verified": false,
                    "snapshot_rows": [["a"], ["b"]],
                    "expected_sql_rows": [["a"], ["b"]],
                })
            );
            let unequal_multiset = format!(
                "POLICY_DIFFERENCE:{}",
                serde_json::json!({
                    "kind": "materialized_snapshot_order_is_not_sql_order",
                    "rows_equal_as_unordered_multiset": true,
                    "snapshot_order": "canonical materialized key order",
                    "public_api_order_by_verified": false,
                    "snapshot_rows": [["a"], ["b"]],
                    "expected_sql_rows": [["a"], ["c"]],
                })
            );
            for invalid in [
                "POLICY_DIFFERENCE:not-json",
                "POLICY_DIFFERENCE:{}",
                identical_rows.as_str(),
                unequal_multiset.as_str(),
                "generic error mentioning POLICY_DIFFERENCE without a valid payload",
            ] {
                assert_eq!(failure_classification("SELECT 1", invalid), None);
            }
            assert_eq!(
                policy_difference_outcome(Some("oracle_numeric_policy_difference")),
                Some("oracle_numeric_policy_difference")
            );
            assert_eq!(policy_difference_outcome(None), None);
        }

        #[derive(Debug)]
        enum OfficialTypeError {
            Unavailable(String),
            Mismatch(String),
            Admission(String),
            Runtime(String),
        }

        impl OfficialTypeError {
            fn into_report(self, session: Option<&serde_json::Value>) -> (&'static str, String) {
                match self {
                    Self::Runtime(error) => ("failed", error),
                    Self::Admission(error) => ("admission_rejected", error),
                    Self::Unavailable(error) => (
                        "adapter_blocked",
                        format!("official_type_or_setup_blocked: {error}"),
                    ),
                    Self::Mismatch(error)
                        if unreplayed_session_type_mismatch_outcome(session) == "adapter_blocked" =>
                    {
                        (
                            "adapter_blocked",
                            format!("required_session_profile_unreplayed: generic oracle type check: {error}"),
                        )
                    }
                    Self::Mismatch(error) => ("failed", format!("official_type_mismatch: {error}")),
                }
            }
        }

        // Planning constructs the runtime before the execution panic boundary.
        async fn check_source_free_plan(
            plan: impl std::future::Future<Output = Result<SltSourceRuntime, DynError>>,
        ) -> Result<(), OfficialTypeError> {
            match AssertUnwindSafe(plan).catch_unwind().await {
                Ok(Ok(_)) => Ok(()),
                Ok(Err(error)) => {
                    let error = error.to_string();
                    Err(if error.starts_with("ADMISSION_REJECT:") {
                        OfficialTypeError::Admission(error)
                    } else if error.starts_with("RUNTIME_SETUP:") {
                        OfficialTypeError::Runtime(error)
                    } else {
                        OfficialTypeError::Unavailable(error)
                    })
                }
                Err(payload) => {
                    let message = payload
                        .downcast_ref::<String>()
                        .map(String::as_str)
                        .or_else(|| payload.downcast_ref::<&str>().copied())
                        .unwrap_or("non-string panic payload");
                    Err(OfficialTypeError::Runtime(format!(
                        "RUNTIME_SETUP: source-free planning panicked: {message}"
                    )))
                }
            }
        }

        #[tokio::test]
        async fn source_free_preflight_preserves_stage_and_isolates_panics() {
            let session = json!({"replayed": false});
            let panic = check_source_free_plan(async { panic!("invalid projection") })
                .await
                .unwrap_err();
            assert_eq!(
                panic.into_report(Some(&session)),
                (
                    "failed",
                    "RUNTIME_SETUP: source-free planning panicked: invalid projection".into()
                )
            );
            for (message, outcome) in [
                ("RUNTIME_SETUP: schema mismatch", "failed"),
                (
                    "ADMISSION_REJECT: unsupported expression",
                    "admission_rejected",
                ),
                (
                    "ADAPTER_BLOCKED: unknown decimal parser setting",
                    "adapter_blocked",
                ),
            ] {
                let error = check_source_free_plan(async { Err(message.into()) })
                    .await
                    .unwrap_err();
                let (actual, detail) = error.into_report(Some(&session));
                assert_eq!(actual, outcome);
                assert!(detail.ends_with(message), "{detail}");
            }
            check_source_free_plan(plan_source_free_case(
                "SELECT 1",
                &[],
                &NativeAttempts::default(),
            ))
            .await
            .unwrap();
        }

        fn native_error_outcome(detail: &str, sort: SortMode) -> &'static str {
            if detail.starts_with("ADMISSION_REJECT:") {
                "admission_rejected"
            } else if detail.starts_with("ADAPTER_BLOCKED:")
                || detail.starts_with("UNSUPPORTED_CONFIGURATION:")
                || detail.starts_with("ORACLE_BLOCKED:")
                || detail.starts_with("OUTPUT_BLOCKED:")
                || detail.starts_with("RUNTIME_SNAPSHOT: OUTPUT_BLOCKED:")
                || (sort == SortMode::ValueSort
                    && detail.starts_with("runtime/DataFusion mismatch:"))
            {
                "adapter_blocked"
            } else {
                "failed"
            }
        }

        #[test]
        fn list_scope_limits_are_not_native_rejections_or_ctas_failures() {
            let scalar = ColumnSchema {
                name: "id".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            };
            check_list_adapter_scope(true, std::slice::from_ref(&scalar)).unwrap();
            let list = ColumnSchema {
                name: "xs".into(),
                data_type: SqlDataType::Array {
                    element_type: Box::new(SqlDataType::Int64),
                },
                nullable: true,
            };
            for error in [
                check_list_adapter_scope(false, &[scalar]).unwrap_err(),
                check_list_adapter_scope(true, &[list]).unwrap_err(),
            ] {
                let message = error.to_string();
                assert_eq!(
                    native_error_outcome(&message, SortMode::NoSort),
                    "adapter_blocked"
                );
                let ctas = ctas_creation_error("CREATE TABLE x AS SELECT xs FROM t", &message);
                assert_eq!(ctas.reason, message);
                assert!(!ctas_adaptation_failed(&ctas.reason));
                let result = product_plan_error(error);
                assert_eq!(result.0, "adapter");
                assert_eq!(
                    classify_expected_error_result(
                        &sqllogictest::ExpectedError::Empty,
                        Err(result)
                    )
                    .0,
                    "adapter_blocked"
                );
            }
            assert_eq!(
                native_error_outcome("ADMISSION_REJECT: unsupported", SortMode::NoSort),
                "admission_rejected"
            );
            assert_eq!(
                native_error_outcome(
                    "RUNTIME_SETUP: list projection binding mismatch",
                    SortMode::NoSort
                ),
                "failed"
            );
        }

        #[test]
        fn recognized_source_free_schema_mismatches_are_failures() {
            let native = vec![ColumnSchema {
                name: "x".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            }];
            let schema =
                |fields| datafusion::common::DFSchema::try_from(Schema::new(fields)).unwrap();
            for oracle in [
                schema(vec![Field::new("x", DataType::Utf8, true)]),
                schema(vec![Field::new("x", DataType::Binary, true)]),
                schema(vec![Field::new("x", DataType::BinaryView, true)]),
                schema(vec![Field::new("x", DataType::LargeBinary, true)]),
                schema(vec![
                    Field::new("x", DataType::Int64, true),
                    Field::new("y", DataType::Int64, true),
                ]),
            ] {
                let detail = validate_native_oracle_schema(&native, &oracle)
                    .unwrap_err()
                    .to_string();
                assert!(detail.starts_with("SLT_TYPE_MISMATCH:"), "{detail}");
                assert_eq!(native_error_outcome(&detail, SortMode::NoSort), "failed");
            }
            let unsupported = schema(vec![Field::new(
                "x",
                DataType::Struct(Default::default()),
                true,
            )]);
            let detail = validate_native_oracle_schema(&native, &unsupported)
                .unwrap_err()
                .to_string();
            assert!(detail.starts_with("ORACLE_BLOCKED:"), "{detail}");
            assert_eq!(
                native_error_outcome(&detail, SortMode::NoSort),
                "adapter_blocked"
            );
        }

        async fn validate_official_types(
            case: &AdaptedCase,
            types: &[SltType],
        ) -> Result<(), OfficialTypeError> {
            validate_official_types_tracked(case, types, &NativeAttempts::default(), &[]).await
        }

        // Count the response to the original statement, not the rows later
        // materialized by a CTAS or by the following INSERT.
        fn validate_zero_count_response(
            history: &[EarlierStatement],
            sql: &str,
            batches: &[RecordBatch],
        ) -> Result<(), String> {
            if batches.iter().any(|batch| batch.num_rows() != 0)
                && history
                    .iter()
                    .any(|item| item.expected == StatementExpect::Count(0) && item.sql == sql)
            {
                return Err(format!("statement count 0 returned rows: {sql}"));
            }
            Ok(())
        }

        async fn validate_official_types_tracked(
            case: &AdaptedCase,
            types: &[SltType],
            attempts: &NativeAttempts,
            history: &[EarlierStatement],
        ) -> Result<(), OfficialTypeError> {
            validate_official_types_with_prefix(case, types, attempts, history, None)
                .await
                .map(|_| ())
        }

        async fn validate_official_types_with_prefix(
            case: &AdaptedCase,
            types: &[SltType],
            attempts: &NativeAttempts,
            history: &[EarlierStatement],
            targets: Option<&BTreeSet<String>>,
        ) -> Result<Vec<String>, OfficialTypeError> {
            validate_official_types_with_sources(case, types, attempts, history, targets, &[]).await
        }

        async fn validate_official_types_with_sources(
            case: &AdaptedCase,
            types: &[SltType],
            attempts: &NativeAttempts,
            history: &[EarlierStatement],
            targets: Option<&BTreeSet<String>>,
            csv: &[SltCsvListing],
        ) -> Result<Vec<String>, OfficialTypeError> {
            let mut verified_tables = Vec::new();
            let oracle = SessionContext::new();
            let tables = required_slt_tables(&case.query_sql, &case.tables)
                .map_err(|error| OfficialTypeError::Unavailable(error.reason))?;
            if tables.is_empty() {
                check_source_free_plan(plan_source_free_case(
                    &case.query_sql,
                    &case.setup_sql,
                    attempts,
                ))
                .await?;
            }
            // The oracle also needs verified fixtures read only by setup (for
            // example, an INSERT SELECT whose target is the final query input).
            for table in &case.tables {
                if !table.external {
                    continue;
                }
                register_slt_fixture(&oracle, table, csv)
                    .map_err(OfficialTypeError::Unavailable)?;
            }
            for sql in &case.setup_sql {
                if is_external_setup(sql) {
                    continue;
                }
                let batches = oracle
                    .sql(sql)
                    .await
                    .map_err(|error| OfficialTypeError::Unavailable(error.to_string()))?
                    .collect()
                    .await
                    .map_err(|error| OfficialTypeError::Unavailable(error.to_string()))?;
                validate_zero_count_response(history, sql, &batches)
                    .map_err(OfficialTypeError::Mismatch)?;
            }
            if let Some(targets) = targets {
                // A pruned dependency is not evidence that an unused CTAS ran
                // correctly. Check every original table against independently
                // constructed typed fixtures, including empty and nested rows.
                verified_tables = Box::pin(verify_inactive_setup_56(history, &oracle))
                    .await
                    .map_err(|reason| {
                        if ctas_adaptation_mismatch(&reason) {
                            OfficialTypeError::Mismatch(reason)
                        } else {
                            OfficialTypeError::Unavailable(reason)
                        }
                    })?;
                compare_setup_tables(case, &oracle, targets)
                    .await
                    .map_err(|error| {
                        if ctas_adaptation_failed(&error.reason) {
                            OfficialTypeError::Mismatch(error.reason)
                        } else {
                            OfficialTypeError::Unavailable(error.reason)
                        }
                    })?;
            }
            let frame = oracle
                .sql(&case.query_sql)
                .await
                .map_err(|error| OfficialTypeError::Unavailable(error.to_string()))?;
            let schema = oracle_query_schema(&frame).map_err(OfficialTypeError::Unavailable)?;
            let fields = schema.fields();
            if fields.len() != types.len() {
                return Err(OfficialTypeError::Mismatch(
                    "official type count differs from query schema".into(),
                ));
            }
            for (field, expected) in fields.iter().zip(types) {
                slt_output_data_type(field.data_type()).map_err(OfficialTypeError::Unavailable)?;
                let compatible = match validate_slt_output_types(
                    &expected.0.to_string(),
                    std::slice::from_ref(field.data_type()),
                ) {
                    Ok(()) => true,
                    Err(error) if error.to_string().starts_with("OUTPUT_BLOCKED:") => {
                        return Err(OfficialTypeError::Unavailable(error.to_string()))
                    }
                    Err(_) => false,
                };
                if !compatible {
                    return Err(OfficialTypeError::Mismatch(format!(
                        "official type {} differs from query output {:?}",
                        expected.0,
                        field.data_type()
                    )));
                }
            }
            Ok(verified_tables)
        }

        #[tokio::test]
        async fn official_expectations_preserve_sort_modes_values_and_hashes() {
            let record = |expected: &str| {
                sqllogictest::parse::<SltType>(&format!("query IT\nSELECT 1\n----\n{expected}\n"))
                    .unwrap()
                    .into_iter()
                    .find(|record| matches!(record, Record::Query { .. }))
                    .unwrap()
            };
            let actual = vec![
                vec!["2".into(), "hello world".into()],
                vec!["10".into(), "NULL".into()],
                vec!["3".into(), "(empty)".into()],
            ];
            let ordered = record("10 NULL\n2 hello world\n3 (empty)");
            assert!(official_rows_match(
                &ordered,
                actual.clone(),
                SortMode::RowSort,
                ResultMode::RowWise,
                0
            )
            .await
            .unwrap());
            assert!(!official_rows_match(
                &ordered,
                actual.clone(),
                SortMode::NoSort,
                ResultMode::RowWise,
                0
            )
            .await
            .unwrap());
            let values = record("(empty)\n10\n2\n3\nNULL\nhello world");
            assert!(official_rows_match(
                &values,
                actual.clone(),
                SortMode::ValueSort,
                ResultMode::ValueWise,
                0
            )
            .await
            .unwrap());
            let wrong = record("(empty)\n10\n2\n3\nNULL\nwrong");
            assert!(!official_rows_match(
                &wrong,
                actual,
                SortMode::ValueSort,
                ResultMode::ValueWise,
                0
            )
            .await
            .unwrap());
            let null_case = record("1 null");
            assert!(!official_rows_match(
                &null_case,
                vec![vec!["1".into(), "NULL".into()]],
                SortMode::NoSort,
                ResultMode::RowWise,
                0
            )
            .await
            .unwrap());
            let numeric = vec![vec!["3".into(), "1".into()], vec!["4".into(), "2".into()]];
            let hash = record("4 values hashing to 302c28003d487124d97c242de94da856");
            assert!(official_rows_match(
                &hash,
                numeric.clone(),
                SortMode::ValueSort,
                ResultMode::RowWise,
                1
            )
            .await
            .unwrap());
            let wrong_count = record("5 values hashing to 302c28003d487124d97c242de94da856");
            assert!(!official_rows_match(
                &wrong_count,
                numeric.clone(),
                SortMode::ValueSort,
                ResultMode::RowWise,
                1
            )
            .await
            .unwrap());
            assert!(!official_rows_match(
                &hash,
                numeric,
                SortMode::ValueSort,
                ResultMode::RowWise,
                4
            )
            .await
            .unwrap());
            assert!(official_rows_match(
                &record("<slt:ignore>"),
                vec![vec!["x".into(), "y".into()]],
                SortMode::NoSort,
                ResultMode::RowWise,
                0
            )
            .await
            .unwrap());
        }

        #[tokio::test]
        async fn official_rows_ignore_order_only_when_sql_has_no_order_by() {
            let record = |sql: &str| {
                sqllogictest::parse::<SltType>(&format!("query I\n{sql}\n----\n1\n2\n"))
                    .unwrap()
                    .into_iter()
                    .find(|record| matches!(record, Record::Query { .. }))
                    .unwrap()
            };
            let actual = vec![vec!["2".into()], vec!["1".into()]];

            let unordered_sql = "SELECT value FROM t";
            assert!(official_rows_match(
                &record(unordered_sql),
                actual.clone(),
                official_comparison_sort(unordered_sql, SortMode::NoSort),
                ResultMode::RowWise,
                0,
            )
            .await
            .unwrap());

            let ordered_sql = "SELECT value FROM t ORDER BY value";
            assert!(!official_rows_match(
                &record(ordered_sql),
                actual,
                official_comparison_sort(ordered_sql, SortMode::NoSort),
                ResultMode::RowWise,
                0,
            )
            .await
            .unwrap());
        }

        #[tokio::test]
        async fn official_ignore_marker_uses_pinned_runner_and_checks_fixed_fragments() {
            let record = |expected: &str| {
                sqllogictest::parse::<SltType>(&format!("query T\nSELECT 1\n----\n{expected}\n"))
                    .unwrap()
                    .into_iter()
                    .find(|record| matches!(record, Record::Query { .. }))
                    .unwrap()
            };
            for (expected, actual, matches) in [
                ("<slt:ignore>", "any text", true),
                ("Data<slt:ignore>", "DataFusion", true),
                ("<slt:ignore>Fusion", "DataFusion", true),
                (
                    "<slt:ignore>Data<slt:ignore>Fusion",
                    "Apache DataFusion",
                    true,
                ),
                ("Data<slt:ignore>", "Other", false),
                ("<slt:ignore>Fusion", "DataFuture", false),
                (
                    "<slt:ignore>Data<slt:ignore>Fusion",
                    "Apache DataFuture",
                    false,
                ),
            ] {
                assert_eq!(
                    official_rows_match(
                        &record(expected),
                        vec![vec![actual.into()]],
                        SortMode::NoSort,
                        ResultMode::RowWise,
                        0,
                    )
                    .await
                    .unwrap(),
                    matches,
                    "expected={expected:?}, actual={actual:?}",
                );
            }
        }

        #[tokio::test]
        async fn official_ignore_hash_snapshot_obeys_pinned_runner() {
            let record = |expected: &str| {
                sqllogictest::parse::<SltType>(&format!("query II\nSELECT 1\n----\n{expected}\n"))
                    .unwrap()
                    .into_iter()
                    .find(|record| matches!(record, Record::Query { .. }))
                    .unwrap()
            };
            let rows = vec![vec!["3".into(), "1".into()], vec!["4".into(), "2".into()]];
            for (expected, threshold, matched) in [
                (
                    "4 values hashing to 00000000000000000000000000000000",
                    1,
                    false,
                ),
                ("4 values hashing to <slt:ignore>NOT_A_DIGEST", 1, false),
                // A wildcard over a digest follows upstream and does not prove its value.
                ("4 values hashing to <slt:ignore>", 1, true),
                // At the threshold the runner still compares the unhashed rows.
                ("3<slt:ignore>4", 4, true),
            ] {
                assert_eq!(
                    official_rows_match(
                        &record(expected),
                        rows.clone(),
                        SortMode::NoSort,
                        ResultMode::RowWise,
                        threshold,
                    )
                    .await
                    .unwrap(),
                    matched,
                    "expected={expected:?}, threshold={threshold}",
                );
            }
        }

        #[tokio::test]
        async fn official_decimal_casts_preserve_scale_and_type_text() {
            for sql in [
                "select arrow_typeof(cast(1.23 as decimal(10,4))),\n       cast(1.23 as decimal(10,4));",
                "select arrow_typeof(cast(cast(1.23 as decimal(10,3)) as decimal(10,4))),\n       cast(cast(1.23 as decimal(10,3)) as decimal(10,4));",
            ] {
                let record = sqllogictest::parse::<SltType>(&format!(
                    "query TR\n{sql}\n----\nDecimal128(10, 4) 1.2300\n"
                ))
                .unwrap()
                .into_iter()
                .find(|record| matches!(record, Record::Query { .. }))
                .unwrap();
                let batches = SessionContext::new().sql(sql).await.unwrap().collect().await.unwrap();
                let rows = read_slt_rows(&batches).unwrap();
                assert_eq!(rows, [vec![
                    SltValue::Text("Decimal128(10, 4)".into()),
                    SltValue::Decimal(12300, 4),
                ]]);
                let mut actual = vec![slt_row_order_key(&rows[0])];
                assert_eq!(actual[0], ["Decimal128(10, 4)", "1.2300"]);
                for (value, matched) in [("1.2300", true), ("1.23", false), ("1.2301", false)] {
                    actual[0][1] = value.into();
                    assert_eq!(
                        official_rows_match(&record, actual.clone(), SortMode::RowSort, ResultMode::RowWise, 0)
                            .await.unwrap(),
                        matched
                    );
                }
            }
        }

        #[test]
        fn official_real_bag_never_round_trips_decimal_digits_through_float() {
            let expected = ["9007199254740993.0001".into(), "1.2300".into()];
            let matches = |first: &str, second: &str| {
                official_rowsort_matches_as_a_bag(
                    &[SltType('R')],
                    &expected,
                    &[vec![first.into()], vec![second.into()]],
                    SortMode::RowSort,
                    ResultMode::RowWise,
                )
            };
            assert!(matches("1.2300", "9007199254740993.0001"));
            assert!(!matches("1.23", "9007199254740993.0001"));
            assert!(!matches("1.2300", "9007199254740993.0002"));
        }

        #[tokio::test]
        async fn official_real_expectations_use_existing_runner_sort_and_hash() {
            let record = |expected: &str| {
                sqllogictest::parse::<SltType>(&format!("query RR\nSELECT 1\n----\n{expected}\n"))
                    .unwrap()
                    .into_iter()
                    .find(|record| matches!(record, Record::Query { .. }))
                    .unwrap()
            };
            let actual = vec![vec![3.0f64, 1.0], vec![4.0, 2.0]]
                .into_iter()
                .map(|row| {
                    row.into_iter()
                        .map(|value| SltValue::Float64(value.to_bits()).render())
                        .collect()
                })
                .collect::<Vec<Vec<String>>>();
            for (expected, sort, threshold) in [
                ("3 1\n4 2", SortMode::RowSort, 0),
                ("1\n2\n3\n4", SortMode::ValueSort, 0),
                (
                    "4 values hashing to 302c28003d487124d97c242de94da856",
                    SortMode::ValueSort,
                    1,
                ),
            ] {
                let record = record(expected);
                assert!(official_rows_match(
                    &record,
                    actual.clone(),
                    sort,
                    ResultMode::RowWise,
                    threshold
                )
                .await
                .unwrap());
                let Record::Query {
                    expected: QueryExpect::Results { results, .. },
                    ..
                } = record
                else {
                    unreachable!()
                };
                assert_eq!(
                    results,
                    expected.lines().map(str::to_string).collect::<Vec<_>>()
                );
            }
            assert!(!official_rows_match(
                &record("3.000000000001 1\n4 2"),
                actual.clone(),
                SortMode::RowSort,
                ResultMode::RowWise,
                0
            )
            .await
            .unwrap());
            assert!(!official_rows_match(
                &record("5 values hashing to 302c28003d487124d97c242de94da856"),
                actual,
                SortMode::ValueSort,
                ResultMode::RowWise,
                1
            )
            .await
            .unwrap());
        }

        #[tokio::test]
        async fn official_boolean_expectations_use_runner_sort_and_hash() {
            let record = |expected: &str| {
                sqllogictest::parse::<SltType>(&format!(
                    "query B\nSELECT flag FROM flags\n----\n{expected}\n"
                ))
                .unwrap()
                .into_iter()
                .find(|record| matches!(record, Record::Query { .. }))
                .unwrap()
            };
            let actual = vec![vec!["true".into()], vec!["false".into()]];
            let sorted = record("false\ntrue");
            assert!(official_rows_match(
                &sorted,
                actual.clone(),
                SortMode::RowSort,
                ResultMode::RowWise,
                0
            )
            .await
            .unwrap());
            assert!(official_rows_match(
                &sorted,
                actual.clone(),
                SortMode::ValueSort,
                ResultMode::ValueWise,
                0
            )
            .await
            .unwrap());
            assert!(!official_rows_match(
                &sorted,
                actual.clone(),
                SortMode::NoSort,
                ResultMode::RowWise,
                0
            )
            .await
            .unwrap());
            let hash = record("2 values hashing to fe3e51f952bf004b80367082239c8386");
            assert!(official_rows_match(
                &hash,
                actual.clone(),
                SortMode::ValueSort,
                ResultMode::RowWise,
                1
            )
            .await
            .unwrap());
            let wrong = record("3 values hashing to fe3e51f952bf004b80367082239c8386");
            assert!(!official_rows_match(
                &wrong,
                actual,
                SortMode::ValueSort,
                ResultMode::RowWise,
                1
            )
            .await
            .unwrap());
        }

        #[tokio::test]
        async fn inventory_sorted_boolean_truth_uses_native_output() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("bool.slt"), "statement ok\nCREATE TABLE flags (flag BOOLEAN) AS VALUES (FALSE), (NULL), (TRUE);\n\nquery B rowsort\nSELECT flag IS TRUE FROM flags;\n----\nfalse\nfalse\ntrue\n").unwrap();
            let counts = inventory(&root, &dir.path().join("report.jsonl"))
                .await
                .unwrap();
            assert_eq!(counts.get("passed"), Some(&1));
            assert_eq!(counts.get("adapter_blocked"), None);
            assert_eq!(counts.get("admission_rejected"), None);
        }

        #[tokio::test]
        async fn inventory_boolean_without_order_by_matches_as_a_bag() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("bool.slt"), "statement ok\nCREATE TABLE test_boolean(c1 boolean) AS VALUES (false), (null), (true);\n\nquery B\nSELECT NOT c1 FROM test_boolean\n----\ntrue\nNULL\nfalse\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("passed"), Some(&1));
            assert_eq!(counts.get("failed"), None);
            let output = fs::read_to_string(report).unwrap();
            assert!(output.contains("\"outcome\":\"passed\""), "{output}");
        }

        #[tokio::test]
        async fn strings_similar_to_literal_dot_keeps_df55_expectations_as_failures() {
            // strings.slt 55.1.0:75,86 (official55L). DF56 removed these two
            // queries; its SIMILAR TO treats '.' literally, not as regex any.
            // Keep both SQL strings and the original ten inputs independent of
            // the installed corpus, and never derive expected rows from DF.
            const SETUP: &str = "statement ok\nCREATE TABLE test(s TEXT) AS VALUES
  ('p1'), ('p1e1'), ('p1m1e1'), ('P1'), ('P1e1'), ('P1m1e1'),
  ('e1'), ('p2'), ('p2e1'), ('p2m1e1');";
            for (sql, df55, df56) in [
                (
                    "SELECT s FROM test WHERE s SIMILAR TO 'p[12].*';",
                    &["p1", "p1e1", "p1m1e1", "p2", "p2e1", "p2m1e1"][..],
                    &["p1", "p2"][..],
                ),
                (
                    "SELECT s FROM test WHERE s NOT SIMILAR TO 'p[12].*';",
                    &["P1", "P1e1", "P1m1e1", "e1"][..],
                    &[
                        "P1", "P1e1", "P1m1e1", "e1", "p1e1", "p1m1e1", "p2e1", "p2m1e1",
                    ][..],
                ),
            ] {
                // One fresh suite per comparison: an earlier failure must not
                // turn the next check into an isolated pass.
                for (expected, outcome) in [(df56, "passed"), (df55, "failed")] {
                    let dir = tempfile::tempdir().unwrap();
                    let root = dir.path().join("suite");
                    fs::create_dir(&root).unwrap();
                    fs::write(
                        root.join("strings.slt"),
                        format!(
                            "{SETUP}\n\nquery T rowsort\n{sql}\n----\n{}\n",
                            expected.join("\n")
                        ),
                    )
                    .unwrap();
                    let report = dir.path().join("report.jsonl");
                    let result = inventory(&root, &report).await;
                    let queries = fs::read_to_string(report)
                        .unwrap()
                        .lines()
                        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                        .filter(|row| row["kind"] == "query")
                        .collect::<Vec<_>>();
                    let [query] = queries.as_slice() else {
                        panic!("{queries:?}")
                    };
                    assert_eq!(query["sql"], sql);
                    assert_eq!(query["native_admission_attempted"], true, "{query}");
                    assert_eq!(query["native_query_execution_attempted"], true, "{query}");
                    assert_eq!(query["outcome"], outcome, "{query}");
                    if outcome == "passed" {
                        assert_eq!(result.unwrap().get("passed"), Some(&1));
                        assert_eq!(
                            query["detail"],
                            "runtime_and_independent_datafusion_match_official_expected"
                        );
                    } else {
                        assert!(result.unwrap_err().contains("1 execution failures"));
                        let actual = df56.iter().map(|s| [*s]).collect::<Vec<_>>();
                        assert_eq!(query["detail"], format!("official_expectation_mismatch: actual={actual:?}, expected={df55:?}"));
                    }
                }
            }
        }

        #[tokio::test]
        async fn inventory_real_projection_uses_original_expectations() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            let fixture = "statement ok\nCREATE TABLE readings (id BIGINT NOT NULL, reading DOUBLE);\n\nstatement ok\nINSERT INTO readings VALUES (1, 1.2345678901234), (2, NULL);\n\nquery IR rowsort\nSELECT id, reading FROM readings;\n----\n1 1.234567890123\n2 NULL\n";
            fs::write(root.join("real.slt"), fixture).unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("passed"), Some(&1));
            assert_eq!(counts.get("admission_rejected"), None);
            fs::write(
                root.join("real.slt"),
                fixture.replace("1 1.234567890123\n", "1 1.234567890124\n"),
            )
            .unwrap();
            let report = dir.path().join("wrong.jsonl");
            assert!(inventory(&root, &report)
                .await
                .unwrap_err()
                .contains("1 execution failures"));
            assert!(fs::read_to_string(report)
                .unwrap()
                .contains("official_expectation_mismatch"));
        }

        #[tokio::test]
        async fn inventory_checks_valuesort_and_hash_against_original_expectations() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            let fixture = "statement ok\nCREATE TABLE users AS VALUES(1,2),(3,4);\n\ncontrol resultmode valuewise\n\nquery II valuesort\nSELECT * FROM users;\n----\n1\n2\n3\n4\n\nhash-threshold 1\n\nquery II valuesort\nSELECT * FROM users;\n----\n4 values hashing to 302c28003d487124d97c242de94da856\n";
            fs::write(root.join("values.slt"), fixture).unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("passed"), Some(&2));
            assert_eq!(counts.get("adapter_blocked"), None);

            fs::write(
                root.join("values.slt"),
                fixture.replace("4 values hashing to", "5 values hashing to"),
            )
            .unwrap();
            let bad_report = dir.path().join("bad.jsonl");
            assert!(inventory(&root, &bad_report).await.is_err());
            assert!(fs::read_to_string(bad_report)
                .unwrap()
                .contains("official_expectation_mismatch"));
        }
        fn discover(root: &Path, paths: &mut Vec<PathBuf>) -> std::io::Result<()> {
            for entry in fs::read_dir(root)? {
                let path = entry?.path();
                if path.is_dir() {
                    discover(&path, paths)?;
                } else if path.extension().is_some_and(|extension| extension == "slt") {
                    paths.push(path);
                }
            }
            Ok(())
        }

        const OFFICIAL_MANIFEST_SHA256: &str =
            "e5852e6fb863941fd7eb1229d2a09458d473c6c733786d4cb5d4a0927f0d3573";
        const OFFICIAL_FILE_COUNT: usize = 504;

        // DataFusion 56.0.0, commit 7e7ae72a820e2bf87da1205b96639fba334ed2f7.
        // Archive SHA-256: 389c06969e9c44093715ec67884317eabac476f3664aaca09b2ba775589cb008.
        // sha256sum paths relative to pinned/, C-sorted roots followed by
        // separately C-sorted include parts. Parts are never inventory roots.
        const OFFICIAL_56_MANIFEST_SHA256: &str =
            "197ea666e8d7cef6a5b407ce38466c81fef6cc1a6949a0b65e0fff479cca9297";
        const OFFICIAL_56_ROOT_COUNT: usize = 546;
        const OFFICIAL_56_PART_COUNT: usize = 54;

        fn corpus_sha256_hex(bytes: &[u8]) -> String {
            Sha256::digest(bytes)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect()
        }

        fn validate_corpus(
            root: &Path,
            manifest_path: &Path,
            manifest_sha256: &str,
            expected_file_count: usize,
            manifest_root: &Path,
        ) -> Result<(), String> {
            // The historical 55.1.0 manifest pins only .slt roots.
            validate_corpus_files(
                root,
                manifest_path,
                manifest_sha256,
                expected_file_count,
                0,
                manifest_root,
            )
        }

        fn validate_corpus_files(
            root: &Path,
            manifest_path: &Path,
            manifest_sha256: &str,
            expected_roots: usize,
            expected_parts: usize,
            manifest_root: &Path,
        ) -> Result<(), String> {
            let root = root.canonicalize().map_err(|error| error.to_string())?;
            let manifest = fs::read(manifest_path).map_err(|error| error.to_string())?;
            if corpus_sha256_hex(&manifest) != manifest_sha256 {
                return Err("official corpus manifest digest mismatch".into());
            }
            let contents = std::str::from_utf8(&manifest)
                .map_err(|_| "official corpus manifest is not UTF-8")?;
            let mut expected = BTreeMap::new();
            for line in contents.lines() {
                let (digest, relative) = line
                    .split_once("  ")
                    .ok_or("malformed official corpus manifest line")?;
                if digest.len() != 64
                    || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
                    || relative.is_empty()
                    || Path::new(relative).is_absolute()
                    || Path::new(relative)
                        .components()
                        .any(|part| !matches!(part, std::path::Component::Normal(_)))
                {
                    return Err(format!(
                        "invalid official corpus path or digest: {relative}"
                    ));
                }
                let relative = Path::new(relative)
                    .strip_prefix(manifest_root)
                    .map_err(|_| format!("manifest path is outside declared root: {relative}"))?;
                if expected
                    .insert(relative.to_path_buf(), digest.to_ascii_lowercase())
                    .is_some()
                {
                    return Err(format!(
                        "duplicate official corpus path: {}",
                        relative.display()
                    ));
                }
            }
            let expected_file_count = expected_roots + expected_parts;
            if expected.len() != expected_file_count {
                return Err(format!(
                    "official corpus manifest has {} files, expected {expected_file_count}",
                    expected.len()
                ));
            }
            let parts = expected.keys().filter(|path| is_slt_part(path)).count();
            if parts != expected_parts {
                return Err(format!(
                    "official corpus manifest has {parts} include parts, expected {expected_parts}"
                ));
            }

            let mut discovered = Vec::new();
            discover_official(&root, &mut discovered, expected_parts != 0)?;
            let mut actual_paths = BTreeSet::new();
            for path in discovered {
                let canonical = path.canonicalize().map_err(|error| error.to_string())?;
                let relative = canonical
                    .strip_prefix(&root)
                    .map_err(|_| format!("official corpus path escapes root: {}", path.display()))?
                    .to_path_buf();
                actual_paths.insert(relative);
            }
            let expected_paths: BTreeSet<_> = expected.keys().cloned().collect();
            if actual_paths != expected_paths {
                let extra: Vec<_> = actual_paths.difference(&expected_paths).collect();
                let missing: Vec<_> = expected_paths.difference(&actual_paths).collect();
                return Err(format!(
                    "official corpus file set mismatch; extra={extra:?}, missing={missing:?}"
                ));
            }
            for (relative, expected_digest) in expected {
                let path = root.join(&relative);
                let canonical = path.canonicalize().map_err(|error| error.to_string())?;
                if !canonical.starts_with(&root) {
                    return Err(format!(
                        "official corpus path escapes root: {}",
                        relative.display()
                    ));
                }
                let bytes = fs::read(canonical).map_err(|error| error.to_string())?;
                let actual_digest = corpus_sha256_hex(&bytes);
                if actual_digest != expected_digest {
                    return Err(format!(
                        "official corpus digest mismatch: {}",
                        relative.display()
                    ));
                }
            }
            Ok(())
        }

        fn validate_official_corpus(root: &Path) -> Result<(), String> {
            let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/datafusion-55.1.0.files.sha256");
            validate_corpus(
                root,
                &manifest,
                OFFICIAL_MANIFEST_SHA256,
                OFFICIAL_FILE_COUNT,
                Path::new("datafusion/sqllogictest/test_files"),
            )
        }

        fn validate_official_corpus_56(root: &Path) -> Result<(), String> {
            let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/datafusion-56.0.0.files.sha256");
            validate_corpus_files(
                root,
                &manifest,
                OFFICIAL_56_MANIFEST_SHA256,
                OFFICIAL_56_ROOT_COUNT,
                OFFICIAL_56_PART_COUNT,
                Path::new("datafusion/sqllogictest/test_files"),
            )
        }

        fn is_slt_part(path: &Path) -> bool {
            path.file_name()
                .is_some_and(|name| name.as_encoded_bytes().ends_with(b".slt.part"))
        }

        fn discover_official(
            root: &Path,
            paths: &mut Vec<PathBuf>,
            include_parts: bool,
        ) -> Result<(), String> {
            for entry in fs::read_dir(root).map_err(|error| error.to_string())? {
                let entry = entry.map_err(|error| error.to_string())?;
                let kind = entry.file_type().map_err(|error| error.to_string())?;
                let path = entry.path();
                if kind.is_symlink() {
                    return Err(format!(
                        "official corpus contains symlink: {}",
                        path.display()
                    ));
                }
                if kind.is_dir() {
                    discover_official(&path, paths, include_parts)?;
                } else if include_parts && !kind.is_file() {
                    return Err(format!(
                        "official corpus contains non-file: {}",
                        path.display()
                    ));
                } else if kind.is_file()
                    && (path.extension().is_some_and(|extension| extension == "slt")
                        || (include_parts && is_slt_part(&path)))
                {
                    paths.push(path);
                }
            }
            Ok(())
        }

        #[test]
        fn official_56_manifest_pins_roots_and_parts() {
            let manifest = include_str!("fixtures/datafusion-56.0.0.files.sha256");
            assert_eq!(
                corpus_sha256_hex(manifest.as_bytes()),
                OFFICIAL_56_MANIFEST_SHA256
            );
            let mut lines = manifest.lines();
            for (count, suffix) in [
                (OFFICIAL_56_ROOT_COUNT, ".slt"),
                (OFFICIAL_56_PART_COUNT, ".slt.part"),
            ] {
                for _ in 0..count {
                    assert!(lines.next().unwrap().ends_with(suffix));
                }
            }
            assert!(lines.next().is_none());
        }

        #[test]
        fn official_56_provenance_checks_includes_without_running_them_as_roots() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir_all(root.join("answers")).unwrap();
            let main = root.join("main.slt");
            let part = root.join("answers/q1.slt.part");
            let manifest = dir.path().join("manifest.sha256");
            let source = b"include ./answers/q*.slt.part\n";
            let answer = b"query I\nSELECT 1;\n----\n1\n";
            fs::write(&main, source).unwrap();
            fs::write(&part, answer).unwrap();
            let rows = format!(
                "{}  suite/main.slt\n{}  suite/answers/q1.slt.part\n",
                corpus_sha256_hex(source),
                corpus_sha256_hex(answer)
            );
            fs::write(&manifest, &rows).unwrap();
            let digest = corpus_sha256_hex(rows.as_bytes());
            let check =
                || validate_corpus_files(&root, &manifest, &digest, 1, 1, Path::new("suite"));
            check().unwrap();
            let mut roots = Vec::new();
            discover(&root, &mut roots).unwrap();
            assert_eq!(roots, [main]);
            let extra = root.join("answers/q2.slt.part");
            fs::write(&extra, answer).unwrap();
            assert!(check().unwrap_err().contains("file set mismatch"));
            fs::remove_file(extra).unwrap();
            fs::write(&part, "changed").unwrap();
            assert!(check().unwrap_err().contains("digest mismatch"));
            fs::remove_file(&part).unwrap();
            assert!(check().unwrap_err().contains("file set mismatch"));
            std::os::unix::fs::symlink(&manifest, &part).unwrap();
            assert!(check().unwrap_err().contains("symlink"));
        }

        #[test]
        fn official_corpus_provenance_handles_pinned_test_files_root() {
            fn fixture(pinned_root_layout: bool) -> (tempfile::TempDir, PathBuf, PathBuf) {
                let dir = tempfile::tempdir().unwrap();
                let root = if pinned_root_layout {
                    dir.path().join("pinned/datafusion/sqllogictest/test_files")
                } else {
                    dir.path().join("root/datafusion")
                };
                fs::create_dir_all(&root).unwrap();
                let manifest = dir.path().join("manifest.sha256");
                let mut rows = String::new();
                for index in 0..OFFICIAL_FILE_COUNT {
                    let relative = format!("test_{index:03}.slt");
                    let path = root.join(&relative);
                    let contents = format!("fixture {index}");
                    fs::write(&path, &contents).unwrap();
                    let manifest_path = if pinned_root_layout {
                        format!("datafusion/sqllogictest/test_files/{relative}")
                    } else {
                        format!("datafusion/{relative}")
                    };
                    rows.push_str(&format!(
                        "{}  {manifest_path}\n",
                        corpus_sha256_hex(contents.as_bytes())
                    ));
                }
                // Test manifests use the production integrity check by substituting only the pinned hash.
                fs::write(&manifest, rows).unwrap();
                (dir, root, manifest)
            }

            fn check(root: &Path, manifest: &Path, manifest_root: &Path) -> Result<(), String> {
                let bytes = fs::read(manifest).map_err(|error| error.to_string())?;
                let digest = corpus_sha256_hex(&bytes);
                validate_corpus(root, manifest, &digest, OFFICIAL_FILE_COUNT, manifest_root)
            }

            let (_dir, root, manifest) = fixture(false);
            fs::write(root.join("test_000.slt"), "changed").unwrap();
            assert!(check(&root, &manifest, Path::new("datafusion"))
                .unwrap_err()
                .contains("digest mismatch"));

            let (_dir, root, manifest) = fixture(false);
            fs::write(root.join("extra.slt"), "extra").unwrap();
            assert!(check(&root, &manifest, Path::new("datafusion"))
                .unwrap_err()
                .contains("file set mismatch"));

            let (_dir, root, manifest) = fixture(false);
            fs::remove_file(root.join("test_000.slt")).unwrap();
            assert!(check(&root, &manifest, Path::new("datafusion"))
                .unwrap_err()
                .contains("file set mismatch"));

            let (_dir, root, manifest) = fixture(false);
            let outside = root.parent().unwrap().join("outside.slt");
            fs::write(&outside, "outside").unwrap();
            fs::remove_file(root.join("test_000.slt")).unwrap();
            std::os::unix::fs::symlink(&outside, root.join("test_000.slt")).unwrap();
            assert!(check(&root, &manifest, Path::new("datafusion"))
                .unwrap_err()
                .contains("symlink"));

            let (_dir, root, manifest) = fixture(true);
            check(
                &root,
                &manifest,
                Path::new("datafusion/sqllogictest/test_files"),
            )
            .unwrap();
        }
        fn emit(out: &mut impl Write, record: serde_json::Value) {
            writeln!(out, "{record}").unwrap();
        }

        fn skipped_by_condition(conditions: &[Condition]) -> bool {
            conditions.iter().any(|condition| match condition {
                Condition::OnlyIf { label } => label != "Datafusion",
                Condition::SkipIf { label } => label == "Datafusion",
            })
        }

        fn contains_remote_location(sql: &str) -> bool {
            let lowercase = sql.to_ascii_lowercase();
            ["gs://", "gcs://", "s3://", "http://", "https://"]
                .iter()
                .any(|scheme| lowercase.contains(scheme))
        }

        fn safe_setup(sql: &str) -> bool {
            if contains_remote_location(sql) {
                return false;
            }
            match parse_one(sql) {
                Ok(Statement::CreateTable(table)) => ordinary_create_shape_supported(&table),
                Ok(Statement::Query(_)) => matches!(select_into_source(sql), Ok(Some(_))),
                Ok(statement @ Statement::Insert(_)) => {
                    modeled_insert_source(&statement).is_some_and(bare_values_query)
                }
                _ => false,
            }
        }

        fn required_file_session(root_file: &Path) -> Option<serde_json::Value> {
            // Upstream configures the root file's session before expanding its includes.
            root_file.starts_with("spark").then(|| {
                json!({
                    "origin": "upstream_root_file_path",
                    "root_file": root_file.display().to_string(),
                    "profile": "spark",
                    "dialect": "Spark",
                    "function_registry": "datafusion_spark",
                    "result_normalization": "spark",
                    "replayed": false,
                })
            })
        }

        fn generic_dialect_setting(sql: &str) -> bool {
            let sql = sql.trim().trim_end_matches(';').trim();
            if sql.eq_ignore_ascii_case("RESET datafusion.sql_parser.dialect") {
                return true;
            }
            let Some((left, right)) = sql.split_once('=') else {
                return false;
            };
            left.trim()
                .eq_ignore_ascii_case("SET datafusion.sql_parser.dialect")
                && (right.trim().eq_ignore_ascii_case("generic")
                    || right.trim().eq_ignore_ascii_case("'generic'"))
        }

        fn null_order_setting(sql: &str) -> bool {
            let sql = sql.trim().trim_end_matches(';').trim();
            if sql.eq_ignore_ascii_case("RESET datafusion.sql_parser.default_null_ordering") {
                return true;
            }
            let Some((left, right)) = sql.split_once('=') else {
                return false;
            };
            left.trim()
                .eq_ignore_ascii_case("SET datafusion.sql_parser.default_null_ordering")
                && [
                    "'nulls_min'",
                    "'nulls_max'",
                    "'nulls_first'",
                    "'nulls_last'",
                    "''",
                    "null",
                ]
                .iter()
                .any(|value| right.trim().eq_ignore_ascii_case(value))
        }

        fn readonly_statement(sql: &str) -> bool {
            readonly_statement_reason(sql).is_ok()
        }

        fn readonly_statement_reason(sql: &str) -> Result<(), serde_json::Value> {
            readonly_reason_for_target(sql, ReadTarget::General)
        }

        #[derive(Clone, Copy)]
        enum ReadTarget {
            General,
            Explain,
            InventoryArrays,
        }

        // Plan inspection only. A lazy table generator takes literals; a scalar
        // generator inside lateral UNNEST must depend on a column, not a large
        // constant list that the optimizer could evaluate while planning.
        fn explain_local_factor_56(factor: &datafusion::sql::sqlparser::ast::TableFactor) -> bool {
            use datafusion::sql::sqlparser::ast::{
                DataType as SqlType, FunctionArg, FunctionArgExpr, TableFactor,
            };

            fn literal(arg: &FunctionArg) -> bool {
                let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg else {
                    return false;
                };
                match expr {
                    Expr::Value(v) => matches!(v.value, SqlValue::Number(..) | SqlValue::Null),
                    Expr::UnaryOp {
                        op: UnaryOperator::Minus | UnaryOperator::Plus,
                        expr,
                    } => {
                        matches!(expr.as_ref(), Expr::Value(v) if matches!(v.value, SqlValue::Number(..)))
                    }
                    Expr::TypedString(s) => {
                        matches!(s.data_type, SqlType::Date | SqlType::Timestamp(..))
                    }
                    Expr::Cast {
                        expr,
                        data_type: SqlType::Date | SqlType::Timestamp(..),
                        format: None,
                        ..
                    } => {
                        matches!(expr.as_ref(), Expr::Value(v) if matches!(v.value, SqlValue::Null | SqlValue::SingleQuotedString(_)))
                    }
                    Expr::Interval(i) => {
                        matches!(i.value.as_ref(), Expr::Value(v) if matches!(v.value, SqlValue::SingleQuotedString(_)))
                    }
                    _ => false,
                }
            }

            match factor {
                TableFactor::Table {
                    name,
                    args: Some(args),
                    with_hints,
                    version: None,
                    with_ordinality: false,
                    partitions,
                    json_path: None,
                    sample: None,
                    index_hints,
                    ..
                } => {
                    matches!(
                        simple_relation_name(name).as_deref(),
                        Some("range" | "generate_series")
                    ) && with_hints.is_empty()
                        && partitions.is_empty()
                        && index_hints.is_empty()
                        && args.settings.is_none()
                        && (1..=3).contains(&args.args.len())
                        && args.args.iter().all(literal)
                }
                TableFactor::UNNEST {
                    array_exprs,
                    with_offset: false,
                    with_offset_alias: None,
                    with_ordinality: false,
                    ..
                } => {
                    let [input] = array_exprs.as_slice() else {
                        return false;
                    };
                    unnest_column(input)
                        || matches!(input, Expr::Array(a) if a.elem.len() <= 32 && safe_ctas_constant(input))
                        || matches!(plain_array_call(input),
                            Some((name, [
                                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(start))),
                                FunctionArg::Unnamed(FunctionArgExpr::Expr(end)),
                            ])) if name == "generate_series"
                                && matches!(start.value, SqlValue::Number(..))
                                && unnest_column(end))
                }
                _ => false,
            }
        }

        // DF56 unnest.slt:961 projects a singleton array of the series column.
        // This does not grant the execution adapter's wider array grammar.
        fn explain_singleton_unnest_56(expr: &Expr) -> bool {
            use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr};
            let Some((name, [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Array(array)))])) =
                plain_array_call(expr)
            else {
                return false;
            };
            name == "unnest" && matches!(array.elem.as_slice(), [column] if unnest_column(column))
        }

        fn readonly_reason_for_target(
            sql: &str,
            target: ReadTarget,
        ) -> Result<(), serde_json::Value> {
            use datafusion::logical_expr::Volatility;
            use datafusion::sql::sqlparser::ast::{Query, Select, TableFactor, Visit, Visitor};
            use std::ops::ControlFlow;
            use std::sync::OnceLock;

            fn builtin_is_readonly(name: &str) -> bool {
                static BUILTINS: OnceLock<BTreeMap<String, bool>> = OnceLock::new();
                let builtins = BUILTINS.get_or_init(|| {
                    let state = SessionContext::new().state();
                    let mut functions = BTreeMap::new();
                    for (name, safe) in state
                        .scalar_functions()
                        .iter()
                        .map(|(name, f)| (name, f.signature().volatility != Volatility::Volatile))
                        .chain(state.aggregate_functions().iter().map(|(name, f)| {
                            (name, f.signature().volatility != Volatility::Volatile)
                        }))
                        .chain(state.window_functions().iter().map(|(name, f)| {
                            (name, f.signature().volatility != Volatility::Volatile)
                        }))
                    {
                        functions
                            .entry(name.to_ascii_lowercase())
                            .and_modify(|registered_safe| *registered_safe &= safe)
                            .or_insert(safe);
                    }
                    functions
                });
                builtins.get(&name.to_ascii_lowercase()).copied() == Some(true)
            }

            fn readonly_body(body: &SetExpr) -> bool {
                match body {
                    SetExpr::Select(_) | SetExpr::Values(_) | SetExpr::Query(_) => true,
                    SetExpr::SetOperation { left, right, .. } => {
                        readonly_body(left) && readonly_body(right)
                    }
                    _ => false,
                }
            }

            struct Readonly {
                target: ReadTarget,
            }
            impl Visitor for Readonly {
                type Break = serde_json::Value;

                fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
                    if readonly_body(&query.body)
                        && !(matches!(self.target, ReadTarget::InventoryArrays)
                            && query.with.as_ref().is_some_and(|with| with.recursive))
                        && query.locks.is_empty()
                        && query.for_clause.is_none()
                        && query.settings.is_none()
                        && query.format_clause.is_none()
                        && query.pipe_operators.is_empty()
                    {
                        ControlFlow::Continue(())
                    } else {
                        ControlFlow::Break(
                            json!({"kind":"query_shape", "unsupported_body":!readonly_body(&query.body), "locks":!query.locks.is_empty(), "for_clause":query.for_clause.is_some(), "settings":query.settings.is_some(), "format_clause":query.format_clause.is_some(), "pipe_operators":!query.pipe_operators.is_empty()}),
                        )
                    }
                }

                fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Self::Break> {
                    if select.into.is_none() && select.lateral_views.is_empty() {
                        ControlFlow::Continue(())
                    } else {
                        ControlFlow::Break(
                            json!({"kind":"select_shape", "into":select.into.is_some(), "lateral_views":!select.lateral_views.is_empty()}),
                        )
                    }
                }

                fn pre_visit_table_factor(
                    &mut self,
                    table: &TableFactor,
                ) -> ControlFlow<Self::Break> {
                    if matches!(
                        table,
                        TableFactor::Table { args: None, .. } | TableFactor::Derived { .. }
                    ) || (matches!(self.target, ReadTarget::Explain)
                        && explain_local_factor_56(table))
                    {
                        ControlFlow::Continue(())
                    } else {
                        ControlFlow::Break(
                            json!({"kind":"table_factor", "variant":format!("{:?}", std::mem::discriminant(table))}),
                        )
                    }
                }

                fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
                    // Check the whole producer tree, including derived tables,
                    // VALUES, scalar subqueries and CTEs. Volatility alone
                    // cannot bound a list generated behind an identifier.
                    let arrays = matches!(self.target, ReadTarget::InventoryArrays);
                    if arrays && !bounded_unnest_producer(expr) {
                        return ControlFlow::Break(json!({"kind":"unnest_unbounded_producer"}));
                    }
                    if let Expr::Function(function) = expr {
                        let name = function.name.to_string();
                        let allowed = if is_unnest_function(expr) {
                            (arrays && inventory_unnest_call(expr, 3))
                                || (matches!(self.target, ReadTarget::Explain)
                                    && explain_singleton_unnest_56(expr))
                        } else {
                            builtin_is_readonly(&name)
                                || (matches!(self.target, ReadTarget::Explain)
                                    && explain_random_call_56(function))
                        };
                        return if allowed {
                            ControlFlow::Continue(())
                        } else {
                            ControlFlow::Break(json!({"kind":"function", "node":name}))
                        };
                    }
                    ControlFlow::Continue(())
                }
            }

            fn readonly(
                statement: &Statement,
                target: ReadTarget,
            ) -> Result<(), serde_json::Value> {
                match statement {
                    Statement::Query(query) => match query.visit(&mut Readonly { target }) {
                        ControlFlow::Continue(()) => Ok(()),
                        ControlFlow::Break(reason) => Err(reason),
                    },
                    Statement::Explain {
                        analyze: false,
                        options: None,
                        statement,
                        ..
                    } => readonly(statement, ReadTarget::General),
                    Statement::ShowVariable { .. } => {
                        Err(json!({"kind":"metadata_read","operation":"show_variable"}))
                    }
                    Statement::ExplainTable { .. } => {
                        Err(json!({"kind":"metadata_read","operation":"describe_table"}))
                    }
                    meta if metadata_read(meta) => {
                        Err(json!({"kind":"metadata_read","operation":"show_catalog_metadata"}))
                    }
                    _ => Err(
                        json!({"kind":"statement", "variant":format!("{:?}", std::mem::discriminant(statement))}),
                    ),
                }
            }
            let statement = parse_one(sql).map_err(|error| {
                let mut chars = error.reason.chars();
                let node: String = chars.by_ref().take(512).collect();
                json!({"kind":"parse_error", "node":node, "truncated":chars.next().is_some()})
            })?;
            readonly(&statement, target)
        }

        fn metadata_read(statement: &datafusion::sql::sqlparser::ast::Statement) -> bool {
            use datafusion::sql::sqlparser::ast::Statement;
            matches!(
                statement,
                Statement::ExplainTable { .. }
                    | Statement::ShowFunctions { .. }
                    | Statement::ShowVariable { .. }
                    | Statement::ShowStatus { .. }
                    | Statement::ShowVariables { .. }
                    | Statement::ShowCreate { .. }
                    | Statement::ShowColumns { .. }
                    | Statement::ShowCatalogs { .. }
                    | Statement::ShowDatabases { .. }
                    | Statement::ShowProcessList { .. }
                    | Statement::ShowSchemas { .. }
                    | Statement::ShowObjects(_)
                    | Statement::ShowTables { .. }
                    | Statement::ShowViews { .. }
                    | Statement::ShowCollation { .. }
                    | Statement::ShowCharset(_)
            )
        }
        // UPDATE results are not native SQL passes. Only a subsequent read can
        // consume this fixture, and only as an isolated match. Check the original
        // expanded stream as well as history (which omits controls and some SQL).
        mod update_session {
            use super::*;

            pub(super) struct Step {
                start: usize,
                at: usize,
                table: String,
                filter: String,
                changes: BTreeMap<String, SqlValue>,
                count: usize,
            }

            pub(super) fn prefix(
                records: &[Record<SltType>],
                history: &[EarlierStatement],
                query: &str,
            ) -> Option<Vec<Step>> {
                use datafusion::sql::parser::Statement as Df;

                if records.len() > 256 || !bounded_setup(history) || !safe_query(query) {
                    return None;
                }
                let mut bytes = (64 * 1024_usize).checked_sub(query.len())?;
                let mut steps = Vec::<Step>::new();
                let mut start = 0;
                let mut next = 0;
                for record in records {
                    let (sql, result) = match record {
                        Record::Comment { .. } | Record::Newline => continue,
                        Record::Statement {
                            conditions,
                            connection: Connection::Default,
                            retry: None,
                            expected: StatementExpect::Ok,
                            sql,
                            ..
                        } if conditions.is_empty() => (sql, None),
                        Record::Query {
                            conditions,
                            connection: Connection::Default,
                            retry: None,
                            expected:
                                QueryExpect::Results {
                                    types,
                                    results,
                                    label: None,
                                    ..
                                },
                            sql,
                            ..
                        } if conditions.is_empty() => (sql, Some((types, results))),
                        _ => return None,
                    };
                    bytes = bytes.checked_sub(sql.len())?;
                    let Df::Statement(stmt) = explain_single_56(sql)? else {
                        return None;
                    };
                    if parse_one(sql).ok()? != *stmt {
                        return None;
                    }
                    if result.is_some() && matches!(*stmt, Statement::Query(_)) {
                        let last = steps.last().filter(|step| step.start == start)?;
                        if *stmt != parse_one(&format!("SELECT * FROM {}", last.table)).ok()? {
                            return None;
                        }
                        continue;
                    }
                    let at = next;
                    let item = history.get(at)?;
                    if !item.usable || item.expected != StatementExpect::Ok || item.sql != *sql {
                        return None;
                    }
                    next += 1;
                    // Exactly one literal load and one UPDATE per generation.
                    // A DROP cannot erase a bad write or count from an older one.
                    if let Some(last) = steps.last().filter(|step| step.start == start) {
                        if result.is_some()
                            || *stmt != parse_one(&format!("DROP TABLE {}", last.table)).ok()?
                        {
                            return None;
                        }
                        start = next;
                        continue;
                    }
                    let Some((types, results)) = result else {
                        literal_setup(item)?;
                        continue;
                    };
                    let Statement::Update(update) = stmt.as_ref() else {
                        return None;
                    };
                    let targets = simple_prefix_targets(&history[start..at])?;
                    let table = targets.first()?.clone();
                    let [count] = results.as_slice() else {
                        return None;
                    };
                    let affected = count.parse::<usize>().ok()?;
                    if targets.len() != 1
                        || types.as_slice() != [SltType('I')]
                        || *count != affected.to_string()
                        || !(1..=16).contains(&update.assignments.len())
                    {
                        return None;
                    }
                    let mut changes = BTreeMap::new();
                    let mut assignments = Vec::new();
                    for assignment in &update.assignments {
                        let name = assignment.target.to_string();
                        let Expr::Value(value) = &assignment.value else {
                            return None;
                        };
                        if !scratch_component_56(&name)
                            || !matches!(
                                value.value,
                                SqlValue::Number(_, false)
                                    | SqlValue::SingleQuotedString(_)
                                    | SqlValue::Boolean(_)
                                    | SqlValue::Null
                            )
                            || changes
                                .insert(name.to_ascii_lowercase(), value.value.clone())
                                .is_some()
                        {
                            return None;
                        }
                        assignments.push(format!("{name} = {}", assignment.value));
                    }
                    let clause = match &update.selection {
                        Some(expr) if local_delete_predicate(expr) => format!(" WHERE {expr}"),
                        Some(_) => return None,
                        None => String::new(),
                    };
                    // Whole AST equality excludes aliases, FROM, RETURNING,
                    // tuple targets and every other unmodeled clause.
                    let model = format!("UPDATE {table} SET {}{clause}", assignments.join(", "));
                    if parse_one(&model).ok()? != *stmt {
                        return None;
                    }
                    steps.push(Step {
                        start,
                        at,
                        filter: format!("SELECT * FROM {table}{clause}"),
                        table,
                        changes,
                        count: affected,
                    });
                }
                let last = steps.last()?;
                if next != history.len() || last.at + 1 != next {
                    return None;
                }
                // Only a complete table snapshot, not an arbitrary projection,
                // join, expression or subsequent mutation, is a supported read.
                (parse_one(query).ok()?
                    == parse_one(&format!("SELECT * FROM {}", last.table)).ok()?)
                .then_some(steps)
            }

            #[tokio::test]
            async fn update_results_stay_blocked_and_full_snapshots_stay_isolated() {
                let script =
                    "statement ok\nCREATE TABLE t AS VALUES (1, 'a'), (2, 'b'), (2, 'b');\n\n\
                    query I\nUPDATE t SET column2 = 'updated' WHERE column1 = 2;\n----\n2\n\n\
                    query IT rowsort\nSELECT * FROM t;\n----\n1 a\n2 updated\n2 updated\n\n\
                    statement ok\nDROP TABLE t;\n\n\
                    statement ok\nCREATE TABLE t(id INT, v INT, name VARCHAR);\n\n\
                    statement ok\nINSERT INTO t VALUES (1, NULL, 'a'), (2, 8, 'b');\n\n\
                    query I\nUPDATE t SET name = 'changed', v = 9 WHERE v > 1;\n----\n1\n\n\
                    query IIT rowsort\nSELECT * FROM t;\n----\n1 NULL a\n2 9 changed\n";
                let rows = ordered_dag_records(script, 0).await;
                assert_eq!(rows.len(), 4);
                for index in [0, 2] {
                    assert_eq!(rows[index]["outcome"], "adapter_blocked");
                    assert_eq!(rows[index]["native_attempted"], false);
                    let read = &rows[index + 1];
                    assert_eq!(read["outcome"], "isolated_pass", "{read}");
                    assert_eq!(read["selection_path"], "isolated_update_prefix");
                    assert_eq!(read["native_query_execution_attempted"], true);
                    assert_eq!(
                        read["first_session_taint"]["record_index"],
                        rows[0]["index"]
                    );
                    assert_eq!(read["prior_query_unverified"], true);
                }
                let bad = ordered_dag_records(&script.replace("----\n2\n", "----\n1\n"), 0).await;
                for index in [1, 3] {
                    assert_eq!(bad[index]["outcome"], "adapter_blocked");
                    assert_eq!(
                        bad[index]["detail"],
                        "adapter: update affected count mismatch"
                    );
                    assert_eq!(bad[index]["native_query_execution_attempted"], false);
                }
            }

            #[tokio::test]
            async fn update_prefix_requires_the_entire_default_literal_session() {
                let script = "statement ok\nCREATE TABLE t AS VALUES (1), (2);\n\n\
                    query I\nUPDATE t SET column1 = 3;\n----\n2\n\n\
                    query I rowsort\nSELECT * FROM t;\n----\n3\n3\n";
                let rows = ordered_dag_records(script, 0).await;
                assert_eq!(rows[1]["outcome"], "isolated_pass", "{}", rows[1]);
                for bad in [
                    script.replace("= 3;", "= column1 + 1;"),
                    script.replace("= 3;", "= 3 RETURNING column1;"),
                    script.replace("= 3;", "= 3, column1 = 4;"),
                    script.replace("= 3;", "= 3 WHERE column1 = nextval('s');"),
                    script.replace("query I rowsort", "statement ok\nSET datafusion.execution.target_partitions = 1;\n\nquery I rowsort"),
                    script.replace("query I rowsort", "connection other\n\nquery I rowsort"),
                    script.replace("SELECT *", "SELECT column1"),
                ] {
                    let rows = ordered_dag_records(&bad, 0).await;
                    assert_eq!(rows[1]["outcome"], "adapter_blocked", "{bad}");
                    assert_eq!(rows[1]["native_query_execution_attempted"], false);
                }
            }

            fn apply(
                step: &Step,
                table: &mut SltTable,
                matched: SltRows,
            ) -> Result<(), AdapterBlocked> {
                if matched.len() != step.count {
                    return Err(blocked(&step.filter, "update affected count mismatch"));
                }
                let mut replacements = Vec::new();
                for (name, value) in &step.changes {
                    let index = table
                        .columns
                        .iter()
                        .position(|c| c.eq_ignore_ascii_case(name))
                        .ok_or_else(|| blocked(&step.filter, "unknown update column"))?;
                    let kind = &table.types[index];
                    let replacement = match (value, kind.arrow_type()) {
                        (SqlValue::Number(n, false), ty) if ty.is_integer() => {
                            parse_numeric_literal(n, kind, &step.filter)?
                        }
                        (
                            SqlValue::SingleQuotedString(s),
                            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                        ) => SltValue::Text(s.clone()),
                        (SqlValue::Boolean(b), DataType::Boolean) => SltValue::Boolean(*b),
                        (SqlValue::Null, _) if table.nullable[index] => SltValue::Null,
                        _ => return Err(blocked(&step.filter, "unsupported update assignment")),
                    };
                    replacements.push((index, replacement));
                }
                // Use positive matches only: UNKNOWN is not TRUE. Consume row
                // multiplicities before applying all assignments simultaneously.
                let mut counts = BTreeMap::new();
                for row in matched {
                    *counts.entry(row).or_insert(0_usize) += 1;
                }
                for row in &mut table.rows {
                    if let Some(n) = counts.get_mut(&*row).filter(|n| **n > 0) {
                        *n -= 1;
                        for (index, value) in &replacements {
                            row[*index] = value.clone();
                        }
                    }
                }
                if counts.values().any(|n| *n != 0) {
                    return Err(ctas_runtime_failure(
                        &step.filter,
                        "update filter",
                        "not a typed sub-bag",
                    ));
                }
                Ok(())
            }

            pub(super) async fn adapt(
                history: &[EarlierStatement],
                steps: &[Step],
                query: SlTBlock,
            ) -> Result<AdaptedCase, AdapterBlocked> {
                let oracle = SessionContext::new();
                let mut snapshot = None;
                let mut next = 0;
                for step in steps {
                    let targets = BTreeSet::from([step.table.clone()]);
                    let probe = SlTBlock::TypedQuery {
                        header: "query ? rowsort".into(),
                        sql: step.filter.clone(),
                        expected: Vec::new(),
                        raw_expected: Vec::new(),
                    };
                    let mut case =
                        adapt_simple_prefix(&history[step.start..step.at], &targets, probe).await?;
                    let [table] = case.tables.as_slice() else {
                        return Err(blocked(&step.filter, "expected one local update target"));
                    };
                    if table.rows.len() > 256 || table.columns.len() > 16 {
                        return Err(blocked(&step.filter, "update fixture too large"));
                    }
                    case.expected_types = table
                        .types
                        .iter()
                        .map(|ty| match ty.arrow_type() {
                            kind if kind.is_integer() => Ok('I'),
                            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok('T'),
                            DataType::Boolean => Ok('B'),
                            _ => Err(blocked(&step.filter, "unsupported update fixture type")),
                        })
                        .collect::<Result<String, _>>()?;
                    let matched = AssertUnwindSafe(execute_native_case(&case))
                        .catch_unwind()
                        .await
                        .map_err(|_| ctas_runtime_failure(&step.filter, "update filter", "panic"))?
                        .map_err(|error| {
                            let reason = error.to_string();
                            if native_error_outcome(&reason, SortMode::RowSort) == "failed" {
                                ctas_runtime_failure(&step.filter, "update filter", reason)
                            } else {
                                blocked(&step.filter, &format!("update filter: {reason}"))
                            }
                        })?;
                    apply(step, &mut case.tables[0], matched)?;

                    // Independent original SQL, including DROP and recreate. Never
                    // borrow oracle rows or the SLT count to construct the fixture.
                    for (index, item) in history.iter().enumerate().take(step.at + 1).skip(next) {
                        let fail = |error: datafusion::error::DataFusionError| {
                            blocked(&item.sql, &format!("original update setup: {error}"))
                        };
                        let batches = oracle
                            .sql(&item.sql)
                            .await
                            .map_err(fail)?
                            .collect()
                            .await
                            .map_err(fail)?;
                        if index == step.at {
                            let rows = decode_slt_rows(&batches, RowPurpose::Constant)
                                .map_err(|e| blocked(&item.sql, &e))?;
                            let count = match rows.as_slice() {
                                [row] => match row.as_slice() {
                                    [SltValue::Unsigned(n)] => usize::try_from(*n).ok(),
                                    [SltValue::Integer(n)] => usize::try_from(*n).ok(),
                                    _ => None,
                                },
                                _ => None,
                            };
                            if count != Some(step.count) {
                                return Err(blocked(&item.sql, "original UPDATE count unverified"));
                            }
                        }
                    }
                    compare_setup_tables(&case, &oracle, &targets).await?;
                    next = step.at + 1;
                    snapshot = Some(case);
                }
                let mut case = snapshot.ok_or_else(|| blocked("", "missing update prefix"))?;
                case.setup_sql = history.iter().map(|s| s.sql.clone()).collect();
                let SlTBlock::TypedQuery {
                    header,
                    sql,
                    expected,
                    raw_expected,
                } = query
                else {
                    return Err(blocked("", "expected typed read after update"));
                };
                (
                    case.query_sql,
                    case.expected,
                    case.expected_raw,
                    case.expected_types,
                    case.sort_mode,
                ) = adapt_query_block(&case.tables, &header, &sql, expected, raw_expected)?;
                Ok(case)
            }
        }

        fn session_mutation_reason(sql: &str) -> Option<serde_json::Value> {
            use datafusion::sql::sqlparser::ast::{Expr, Query, Select, Statement, Visit, Visitor};
            use std::ops::ControlFlow;

            fn may_contain_state_mutation(sql: &str) -> bool {
                sql.split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
                    .any(|token| {
                        matches!(
                            token.to_ascii_lowercase().as_str(),
                            "insert"
                                | "update"
                                | "delete"
                                | "merge"
                                | "truncate"
                                | "create"
                                | "alter"
                                | "drop"
                                | "set"
                                | "reset"
                                | "use"
                                | "start"
                                | "begin"
                                | "commit"
                                | "rollback"
                                | "savepoint"
                                | "release"
                                | "transaction"
                                | "lock"
                                | "unlock"
                                | "for"
                                | "into"
                                | "pragma"
                                | "discard"
                                | "cache"
                                | "uncache"
                                | "declare"
                                | "open"
                                | "close"
                                | "attach"
                                | "detach"
                                | "copy"
                                | "directory"
                                | "load"
                                | "unload"
                                | "optimize"
                                | "vacuum"
                                | "install"
                                | "call"
                                | "execute"
                                | "grant"
                                | "deny"
                                | "revoke"
                                | "comment"
                                | "rename"
                                | "nextval"
                                | "currval"
                                | "setval"
                                | "set_config"
                        )
                    })
            }

            struct StateEffects;
            impl Visitor for StateEffects {
                type Break = serde_json::Value;

                fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
                    if !query.locks.is_empty() || query.for_clause.is_some() {
                        ControlFlow::Break(json!({"kind":"query_lock"}))
                    } else {
                        ControlFlow::Continue(())
                    }
                }

                fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Self::Break> {
                    if select.into.is_some() {
                        ControlFlow::Break(json!({"kind":"select_into"}))
                    } else {
                        ControlFlow::Continue(())
                    }
                }

                fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
                    if let Expr::Function(function) = expr {
                        let name = function
                            .name
                            .to_string()
                            .rsplit('.')
                            .next()
                            .unwrap_or_default()
                            .trim_matches('"')
                            .to_ascii_lowercase();
                        if matches!(
                            name.as_str(),
                            "nextval" | "currval" | "setval" | "set_config"
                        ) {
                            return ControlFlow::Break(
                                json!({"kind":"stateful_function", "name":name}),
                            );
                        }
                    }
                    ControlFlow::Continue(())
                }

                fn pre_visit_statement(
                    &mut self,
                    statement: &Statement,
                ) -> ControlFlow<Self::Break> {
                    let kind = match statement {
                        Statement::Insert(_) => Some("insert"),
                        Statement::Update(_) => Some("update"),
                        Statement::Delete(_) => Some("delete"),
                        Statement::Merge(_) => Some("merge"),
                        Statement::Truncate(_) => Some("truncate"),
                        Statement::Set(_) | Statement::Use(_) => Some("session_setting"),
                        Statement::AlterSession { .. }
                        | Statement::Pragma { .. }
                        | Statement::Reset(_)
                        | Statement::Discard { .. }
                        | Statement::Cache { .. }
                        | Statement::UNCache { .. }
                        | Statement::Declare { .. }
                        | Statement::Open(_)
                        | Statement::Close { .. } => Some("session_state"),
                        Statement::StartTransaction { .. }
                        | Statement::Commit { .. }
                        | Statement::Rollback { .. }
                        | Statement::Savepoint { .. }
                        | Statement::ReleaseSavepoint { .. } => Some("transaction"),
                        Statement::LockTables { .. }
                        | Statement::UnlockTables
                        | Statement::Lock(_) => Some("lock"),
                        Statement::CreateTable(_)
                        | Statement::CreateView(_)
                        | Statement::CreateVirtualTable { .. }
                        | Statement::CreateIndex(_)
                        | Statement::CreateRole(_)
                        | Statement::CreateSecret { .. }
                        | Statement::CreateServer(_)
                        | Statement::CreatePolicy(_)
                        | Statement::CreateConnector(_)
                        | Statement::CreateOperator(_)
                        | Statement::CreateOperatorFamily(_)
                        | Statement::CreateOperatorClass(_)
                        | Statement::CreateExtension(_)
                        | Statement::CreateCollation(_)
                        | Statement::CreateFunction(_)
                        | Statement::CreateTrigger(_)
                        | Statement::CreateProcedure { .. }
                        | Statement::CreateMacro { .. }
                        | Statement::CreateStage { .. }
                        | Statement::CreateSchema { .. }
                        | Statement::CreateDatabase { .. }
                        | Statement::CreateSequence { .. }
                        | Statement::CreateType { .. }
                        | Statement::CreateDomain(_)
                        | Statement::CreateUser(_)
                        | Statement::AlterTable(_)
                        | Statement::AlterView { .. }
                        | Statement::AlterSchema(_)
                        | Statement::AlterIndex { .. }
                        | Statement::AlterFunction(_)
                        | Statement::AlterType(_)
                        | Statement::AlterCollation(_)
                        | Statement::AlterOperator(_)
                        | Statement::AlterOperatorFamily(_)
                        | Statement::AlterOperatorClass(_)
                        | Statement::AlterRole { .. }
                        | Statement::AlterPolicy(_)
                        | Statement::AlterConnector { .. }
                        | Statement::AlterUser(_)
                        | Statement::Drop { .. }
                        | Statement::DropFunction(_)
                        | Statement::DropDomain(_)
                        | Statement::DropProcedure { .. }
                        | Statement::DropSecret { .. }
                        | Statement::DropPolicy(_)
                        | Statement::DropConnector { .. }
                        | Statement::DropExtension(_)
                        | Statement::DropOperator(_)
                        | Statement::DropOperatorFamily(_)
                        | Statement::DropOperatorClass(_)
                        | Statement::DropTrigger(_)
                        | Statement::RenameTable(_)
                        | Statement::Comment { .. }
                        | Statement::Grant(_)
                        | Statement::Deny(_)
                        | Statement::Revoke(_) => Some("catalog_mutation"),
                        Statement::AttachDatabase { .. }
                        | Statement::AttachDuckDBDatabase { .. }
                        | Statement::DetachDuckDBDatabase { .. }
                        | Statement::Copy { .. }
                        | Statement::CopyIntoSnowflake { .. }
                        | Statement::Directory { .. }
                        | Statement::LoadData { .. }
                        | Statement::Unload { .. }
                        | Statement::OptimizeTable { .. }
                        | Statement::Vacuum(_)
                        | Statement::Load { .. }
                        | Statement::Install { .. }
                        | Statement::Call(_)
                        | Statement::Execute { .. } => Some("persistent_mutation"),
                        s if metadata_read(s) => None,
                        Statement::Query(_) => None,
                        _ => Some("unclassified_statement"),
                    };
                    if let Some(kind) = kind {
                        ControlFlow::Break(json!({"kind":kind}))
                    } else {
                        ControlFlow::Continue(())
                    }
                }
            }

            fn statement_reason(
                statement: &Statement,
                may_contain_mutation: bool,
            ) -> Option<serde_json::Value> {
                match statement {
                    // Plain EXPLAIN plans the inner statement, but does not apply
                    // it to the session. This does not authorize its execution.
                    Statement::Explain {
                        analyze: false,
                        options: None,
                        ..
                    } => None,
                    Statement::Explain { statement, .. } => {
                        statement_reason(statement, may_contain_mutation)
                    }
                    Statement::Query(_) if !may_contain_mutation => None,
                    Statement::Query(query) => match query.visit(&mut StateEffects) {
                        ControlFlow::Break(reason) => Some(reason),
                        ControlFlow::Continue(()) => None,
                    },
                    _ => match statement.visit(&mut StateEffects) {
                        ControlFlow::Break(reason) => Some(reason),
                        ControlFlow::Continue(()) if metadata_read(statement) => None,
                        ControlFlow::Continue(()) => Some(json!({"kind":"unrecognized_statement"})),
                    },
                }
            }

            let may_contain_mutation = may_contain_state_mutation(sql);
            let first_token = sql
                .split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
                .find(|token| !token.is_empty())
                .unwrap_or_default()
                .to_ascii_lowercase();
            if first_token == "copy" && scratch_parquet_relation_copy_56(sql) {
                return Some(json!({"kind": "persistent_mutation"}));
            }
            if !may_contain_mutation
                && matches!(
                    first_token.as_str(),
                    "select" | "with" | "table" | "values" | "explain"
                )
            {
                return None;
            }
            let statement = parse_one(sql).ok()?;
            statement_reason(&statement, may_contain_mutation)
        }

        #[derive(Clone)]
        struct EarlierStatement {
            sql: String,
            expected: StatementExpect,
            usable: bool,
        }

        impl EarlierStatement {
            // Only CREATE TABLE consumes this additional expectation. In particular
            // INSERT counts are DML results, not the size of an empty DDL response.
            fn accepts_create(&self) -> bool {
                matches!(
                    self.expected,
                    StatementExpect::Ok | StatementExpect::Count(0)
                )
            }
        }

        #[derive(Clone)]
        struct ActiveView {
            statement_index: usize,
            definition: datafusion::sql::sqlparser::ast::CreateView,
        }

        fn simple_relation_name(
            name: &datafusion::sql::sqlparser::ast::ObjectName,
        ) -> Option<String> {
            (name.0.len() == 1)
                .then(|| {
                    name.0[0]
                        .as_ident()
                        .filter(|ident| {
                            ident.quote_style.is_none()
                                && !ident.value.is_empty()
                                && ident
                                    .value
                                    .bytes()
                                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                        })
                        .map(|ident| ident.value.to_ascii_lowercase())
                })
                .flatten()
        }

        fn view_setup_supported(view: &datafusion::sql::sqlparser::ast::CreateView) -> bool {
            use datafusion::sql::sqlparser::ast::CreateTableOptions;
            !view.or_alter
                && !view.materialized
                && !view.secure
                && !view.temporary
                && !view.if_not_exists
                && !view.with_no_schema_binding
                && !view.copy_grants
                && view.to.is_none()
                && view.params.is_none()
                && view.cluster_by.is_empty()
                && view.comment.is_none()
                && matches!(view.options, CreateTableOptions::None)
                && view
                    .columns
                    .iter()
                    .all(|column| column.data_type.is_none() && column.options.is_none())
                && simple_relation_name(&view.name).is_some()
                && safe_query(&view.query.to_string())
        }

        fn active_view_definitions(history: &[EarlierStatement]) -> BTreeMap<String, ActiveView> {
            use datafusion::sql::sqlparser::ast::{ObjectType, Statement};
            let mut views = BTreeMap::new();
            for (statement_index, item) in history.iter().enumerate() {
                if !item.usable {
                    continue;
                }
                let Ok(statement) = parse_one(&item.sql) else {
                    continue;
                };
                let succeeded = matches!(item.expected, StatementExpect::Ok);
                match statement {
                    Statement::CreateView(view) => {
                        if succeeded {
                            if let Some(name) = simple_relation_name(&view.name) {
                                views.insert(
                                    name,
                                    ActiveView {
                                        statement_index,
                                        definition: view,
                                    },
                                );
                            }
                        }
                    }
                    Statement::Drop {
                        object_type: ObjectType::View,
                        names,
                        ..
                    } if succeeded => {
                        for name in names {
                            if let Some(name) = simple_relation_name(&name) {
                                views.remove(&name);
                            }
                        }
                    }
                    Statement::CreateTable(table) if item.accepts_create() => {
                        if let Some(name) = simple_relation_name(&table.name) {
                            views.remove(&name);
                        }
                    }
                    Statement::Query(_) if succeeded => {
                        if let Ok(Some((name, _))) = select_into_source(&item.sql) {
                            views.remove(&name.to_ascii_lowercase());
                        }
                    }
                    _ => {}
                }
            }
            views
        }

        struct ExpandActiveViews<'a> {
            views: &'a BTreeMap<String, ActiveView>,
            used: BTreeSet<String>,
            active: Vec<String>,
            cte_scope: Vec<BTreeSet<String>>,
        }

        fn apply_view_column_aliases(
            query: &mut datafusion::sql::sqlparser::ast::Query,
            columns: &[datafusion::sql::sqlparser::ast::ViewColumnDef],
        ) -> Result<(), String> {
            use datafusion::sql::sqlparser::ast::{SelectItem, SetExpr};
            if columns.is_empty() {
                return Ok(());
            }
            let SetExpr::Select(select) = query.body.as_mut() else {
                return Err(format!(
                    "required_view_columns_require_select_projection: {query}"
                ));
            };
            if select.projection.len() != columns.len() {
                return Err(format!("required_view_column_count_mismatch: {query}"));
            }
            for (item, column) in select.projection.iter_mut().zip(columns) {
                match item {
                    SelectItem::UnnamedExpr(expr) => {
                        *item = SelectItem::ExprWithAlias {
                            expr: std::mem::replace(
                                expr,
                                datafusion::sql::sqlparser::ast::Expr::Value(
                                    datafusion::sql::sqlparser::ast::Value::Null.into(),
                                ),
                            ),
                            alias: column.name.clone(),
                        };
                    }
                    SelectItem::ExprWithAlias { alias, .. } => {
                        *alias = column.name.clone();
                    }
                    SelectItem::ExprWithAliases { .. }
                    | SelectItem::QualifiedWildcard(_, _)
                    | SelectItem::Wildcard(_) => {
                        return Err(format!(
                            "required_view_columns_require_explicit_projection: {query}"
                        ));
                    }
                }
            }
            Ok(())
        }

        impl datafusion::sql::sqlparser::ast::VisitorMut for ExpandActiveViews<'_> {
            type Break = String;

            fn pre_visit_query(
                &mut self,
                query: &mut datafusion::sql::sqlparser::ast::Query,
            ) -> std::ops::ControlFlow<Self::Break> {
                self.cte_scope.push(
                    query
                        .with
                        .as_ref()
                        .into_iter()
                        .flat_map(|with| &with.cte_tables)
                        .map(|cte| cte.alias.name.value.to_ascii_lowercase())
                        .collect(),
                );
                std::ops::ControlFlow::Continue(())
            }

            fn post_visit_query(
                &mut self,
                _query: &mut datafusion::sql::sqlparser::ast::Query,
            ) -> std::ops::ControlFlow<Self::Break> {
                self.cte_scope.pop();
                std::ops::ControlFlow::Continue(())
            }

            fn pre_visit_table_factor(
                &mut self,
                factor: &mut datafusion::sql::sqlparser::ast::TableFactor,
            ) -> std::ops::ControlFlow<Self::Break> {
                use datafusion::sql::sqlparser::ast::VisitMut as _;
                use datafusion::sql::sqlparser::ast::{TableAlias, TableFactor};
                let TableFactor::Table {
                    name,
                    alias,
                    args: None,
                    with_hints,
                    version,
                    with_ordinality,
                    partitions,
                    json_path,
                    sample,
                    index_hints,
                } = factor
                else {
                    return std::ops::ControlFlow::Continue(());
                };
                let Some(key) = simple_relation_name(name) else {
                    return std::ops::ControlFlow::Continue(());
                };
                let source_name = name.0[0]
                    .as_ident()
                    .cloned()
                    .expect("simple relation name has an identifier");
                if self
                    .cte_scope
                    .iter()
                    .rev()
                    .any(|scope| scope.contains(&key))
                {
                    return std::ops::ControlFlow::Continue(());
                }
                let Some(active) = self.views.get(&key).cloned() else {
                    return std::ops::ControlFlow::Continue(());
                };
                if !with_hints.is_empty()
                    || version.is_some()
                    || *with_ordinality
                    || !partitions.is_empty()
                    || json_path.is_some()
                    || sample.is_some()
                    || !index_hints.is_empty()
                {
                    return std::ops::ControlFlow::Break(format!(
                        "required_view_use_modifier_unsupported: {}",
                        active.definition
                    ));
                }
                if !view_setup_supported(&active.definition) {
                    return std::ops::ControlFlow::Break(format!(
                        "required_view_definition_unsupported: {}",
                        active.definition
                    ));
                }
                if self.active.iter().any(|name| name == &key) {
                    return std::ops::ControlFlow::Break(format!(
                        "required_view_dependency_cycle: {}",
                        active.definition
                    ));
                }

                self.used.insert(key.clone());
                self.active.push(key.clone());
                let mut query = (*active.definition.query).clone();
                let outer_ctes = std::mem::take(&mut self.cte_scope);
                let nested = query.visit(self);
                self.cte_scope = outer_ctes;
                self.active.pop();
                if let std::ops::ControlFlow::Break(error) = nested {
                    return std::ops::ControlFlow::Break(error);
                }
                if let Err(error) =
                    apply_view_column_aliases(&mut query, &active.definition.columns)
                {
                    return std::ops::ControlFlow::Break(error);
                }

                let alias = alias.take().or_else(|| {
                    Some(TableAlias {
                        explicit: false,
                        name: source_name,
                        columns: Vec::new(),
                        at: None,
                    })
                });
                *factor = TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(query),
                    alias,
                    sample: None,
                };
                std::ops::ControlFlow::Continue(())
            }
        }

        fn expand_active_views(
            query: &mut datafusion::sql::sqlparser::ast::Query,
            views: &BTreeMap<String, ActiveView>,
        ) -> Result<BTreeSet<String>, String> {
            use datafusion::sql::sqlparser::ast::VisitMut;
            let mut expander = ExpandActiveViews {
                views,
                used: BTreeSet::new(),
                active: Vec::new(),
                cte_scope: Vec::new(),
            };
            match query.visit(&mut expander) {
                std::ops::ControlFlow::Continue(()) => Ok(expander.used),
                std::ops::ControlFlow::Break(error) => Err(error),
            }
        }

        #[derive(Clone, Debug)]
        struct PriorSetupTaint {
            /// Zero-based position in the prior-statement history slice.
            statement_index: usize,
            sql: String,
            reason: &'static str,
        }

        fn retain_first_setup_taint(
            first: &mut Option<PriorSetupTaint>,
            statement_index: usize,
            item: &EarlierStatement,
            reason: &'static str,
        ) {
            first.get_or_insert_with(|| PriorSetupTaint {
                statement_index,
                sql: item.sql.clone(),
                reason,
            });
        }

        fn session_setting_replay_outcome(
            expected: &StatementExpect,
            actual: Result<(), String>,
            state_unchanged: bool,
            sql: &str,
        ) -> Result<(bool, bool), String> {
            match (expected, actual) {
                (StatementExpect::Ok, Ok(())) => Ok((true, true)),
                (StatementExpect::Count(0), Ok(())) => Ok((true, true)),
                (StatementExpect::Error(expected), Err(error))
                    if expected.is_match(&error, None) =>
                {
                    Ok((false, !state_unchanged))
                }
                (expected, actual) => Err(format!(
                    "session_setting_expectation_unverified: sql={sql:?}, expected={expected:?}, actual={actual:?}"
                )),
            }
        }

        async fn replay_session_setting(
            oracle: &SessionContext,
            item: &EarlierStatement,
        ) -> Result<(bool, bool), String> {
            let before = oracle.state().config_options().entries();
            let actual = match oracle.sql(&item.sql).await {
                Ok(frame) => frame
                    .collect()
                    .await
                    .map(|_| ())
                    .map_err(|error| format!("DataFusion error: {}", error.strip_backtrace())),
                Err(error) => Err(format!("DataFusion error: {}", error.strip_backtrace())),
            };
            let after = oracle.state().config_options().entries();
            session_setting_replay_outcome(&item.expected, actual, before == after, &item.sql)
        }

        // COPY is not a Velorix query. Reproduce only its fixture side effect,
        // from the relation snapshot at COPY time. Never dispatch a COPY or
        // let a corpus path reach a filesystem or an object-store client.
        async fn generated_parquet(
            history: &[EarlierStatement],
            declaration: &str,
        ) -> Result<Option<SltTable>, AdapterBlocked> {
            use datafusion::sql::parser::{CopyToSource, DFParser, Statement as Df};
            let fail = |reason: &str| blocked(declaration, &format!("scratch parquet: {reason}"));
            let Ok(mut parsed) = DFParser::parse_sql(declaration) else {
                return Ok(None);
            };
            let Some(Df::CreateExternalTable(create)) = parsed.pop_front() else {
                return Ok(None);
            };
            let [location] = create.locations.as_slice() else {
                return Ok(None);
            };
            let directory = location.ends_with('/');
            if !location.starts_with("test_files/scratch/")
                || (!directory && !location.ends_with(".parquet"))
                || !create.file_type.eq_ignore_ascii_case("PARQUET")
            {
                return Ok(None);
            }
            let simple = |s: &str| {
                !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            };
            if !parsed.is_empty()
                || !create.table_partition_cols.is_empty()
                || create.if_not_exists
                || create.or_replace
                || create.temporary
                || create.unbounded
                || !create.constraints.is_empty()
                || !simple(&create.name.to_string())
                || location
                    .strip_suffix('/')
                    .unwrap_or(location)
                    .split('/')
                    .any(|s| s.is_empty() || s == "." || s == "..")
            {
                return Err(fail("unsupported external declaration"));
            }
            let mut producers = BTreeMap::new();
            for (i, item) in history.iter().enumerate() {
                if !item.sql.contains(location) {
                    continue;
                }
                let Ok(mut parsed) = DFParser::parse_sql(&item.sql) else {
                    return Err(fail("unparsed statement references scratch path"));
                };
                let Some(Df::CopyTo(copy)) = parsed.pop_front() else {
                    continue;
                };
                if directory {
                    let Some(file) = copy.target.strip_prefix(location) else {
                        continue;
                    };
                    if file.contains('/') || !file.ends_with(".parquet") {
                        return Err(fail("unverified directory member"));
                    }
                } else if copy.target != *location {
                    continue;
                }
                if producers.contains_key(&copy.target)
                    || !parsed.is_empty()
                    || !item.usable
                    || item.expected != StatementExpect::Ok
                    || !copy.options.is_empty()
                    || !copy.partitioned_by.is_empty()
                    || copy
                        .stored_as
                        .as_ref()
                        .is_some_and(|t| !t.eq_ignore_ascii_case("PARQUET"))
                {
                    return Err(fail("ambiguous or unsupported producer"));
                }
                let source = match copy.source {
                    CopyToSource::Query(query) => query.to_string(),
                    CopyToSource::Relation(name) if simple(&name.to_string()) => {
                        format!("SELECT * FROM {name}")
                    }
                    _ => return Err(fail("expected simple copy source")),
                };
                producers.insert(copy.target, (i, source));
            }
            let mut combined: Option<SltTable> = None;
            for (i, source) in producers.into_values() {
                if !history[i + 1..].iter().any(|s| s.sql == declaration) {
                    return Err(fail("declaration precedes producer"));
                }
                let mut part =
                    replay_parquet_part(&history[..i], declaration, &create, &source).await?;
                if let Some(table) = &mut combined {
                    append_scratch_parquet_part_56(table, &mut part, create.columns.is_empty())
                        .map_err(fail)?;
                } else {
                    combined = Some(part);
                }
            }
            Ok(combined)
        }

        async fn replay_parquet_part(
            history: &[EarlierStatement],
            declaration: &str,
            create: &datafusion::sql::parser::CreateExternalTable,
            source: &str,
        ) -> Result<SltTable, AdapterBlocked> {
            let fail = |reason: &str| blocked(declaration, &format!("scratch parquet: {reason}"));
            let simple = |s: &str| {
                !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            };
            let (scan, order) = source.split_once(" ORDER BY ").unwrap_or((source, ""));
            let simple_scan = scan.strip_prefix("SELECT * FROM ").filter(|s| simple(s));
            let mut original = Vec::new();
            let (name, setup, query) = if let Some(name) = simple_scan {
                let (setup, oracle, _, _) =
                    relation_scope(history, scan).await.map_err(|e| fail(&e))?;
                if setup.iter().chain(&oracle).any(|s| is_external_setup(s)) {
                    return Err(fail("external source is not a local COPY snapshot"));
                }
                original = oracle;
                (name, setup, scan)
            } else {
                // Reuse native CTAS and its independent oracle for a local
                // derived VALUES source. Never execute COPY or open its path.
                let Statement::Query(parsed) = parse_one(source)? else {
                    return Err(fail("expected query"));
                };
                if !safe_query(source) || !scratch_parquet_projection_56(&parsed, scan) {
                    return Err(fail("expected simple scan or local VALUES projection"));
                }
                (
                    "copy_input",
                    vec![format!("CREATE TABLE copy_input AS {scan}")],
                    "SELECT * FROM copy_input",
                )
            };
            let mut blocks = setup
                .into_iter()
                .map(|sql| SlTBlock::Statement {
                    header: "statement ok".into(),
                    sql,
                })
                .collect::<Vec<_>>();
            blocks.push(SlTBlock::TypedQuery {
                header: "query I".into(),
                sql: query.into(),
                expected: vec![],
                raw_expected: vec![],
            });
            let case = if simple_scan.is_some() {
                adapt_blocks(&blocks)?
            } else {
                adapt_blocks_with_native_ctas(&blocks).await?
            };
            let [table] = case.tables.as_slice() else {
                return Err(fail("expected one input"));
            };
            if !table.name.eq_ignore_ascii_case(name) || table.external {
                return Err(fail("expected local input"));
            }
            // The synchronous simple-scan adapter does not stage CTAS. Verify
            // its full local input before using it as a scratch file producer.
            if simple_scan.is_some() {
                verify_setup_tables(
                    &case,
                    &original,
                    history,
                    &BTreeSet::from([table.name.clone()]),
                )
                .await?;
            }
            let mut batch = slt_oracle_source_batch(table);
            if !order.is_empty() {
                use arrow::compute::{
                    lexsort_to_indices, take_record_batch, SortColumn, SortOptions,
                };
                let mut keys = vec![];
                for part in order.split(", ") {
                    let mut tokens = part.split_whitespace();
                    let key = tokens
                        .next()
                        .filter(|s| simple(s))
                        .ok_or_else(|| fail("invalid order column"))?;
                    let descending = match tokens.next() {
                        None | Some("ASC") => false,
                        Some("DESC") => true,
                        _ => return Err(fail("unsupported order")),
                    };
                    let nulls_first = match tokens.collect::<Vec<_>>().as_slice() {
                        [] => None,
                        ["NULLS", "FIRST"] => Some(true),
                        ["NULLS", "LAST"] => Some(false),
                        _ => return Err(fail("unsupported order options")),
                    };
                    let values = batch
                        .column_by_name(key)
                        .ok_or_else(|| fail("missing order column"))?
                        .clone();
                    if values.null_count() != 0 && nulls_first.is_none() {
                        return Err(fail("nullable order requires session NULL ordering"));
                    }
                    keys.push(SortColumn {
                        values,
                        options: Some(SortOptions {
                            descending,
                            nulls_first: nulls_first.unwrap_or(false),
                        }),
                    });
                }
                let indices = lexsort_to_indices(&keys, None).map_err(|e| fail(&e.to_string()))?;
                batch = take_record_batch(&batch, &indices).map_err(|e| fail(&e.to_string()))?;
            }
            let mut writer =
                datafusion::parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), None)
                    .map_err(|e| fail(&e.to_string()))?;
            writer.write(&batch).map_err(|e| fail(&e.to_string()))?;
            let bytes = writer.into_inner().map_err(|e| fail(&e.to_string()))?;
            decode_fixture_bytes(declaration, create, create.name.to_string(), bytes, true)
        }

        // Only prepare_explain_providers_56 consumes this result. In particular
        // no query SQL or executable AdaptedCase escapes a catalog-only probe.
        struct ExplainFixtureTables56 {
            tables: Vec<SltTable>,
        }

        async fn adapt_inventory_blocks(
            blocks: &[SlTBlock],
            history: &[EarlierStatement],
            oracle_setup: &[String],
            generated: &mut Vec<String>,
        ) -> Result<ExplainFixtureTables56, AdapterBlocked> {
            let Some((SlTBlock::TypedQuery { sql, .. }, setup)) = blocks.split_last() else {
                return Err(blocked("", "expected EXPLAIN fixture request"));
            };
            let Statement::Query(query) = parse_one(sql)? else {
                return Err(blocked(sql, "expected EXPLAIN query"));
            };
            let deps = slt_source_dependencies::source_dependencies_with_local_factors(
                &query,
                explain_local_factor_56,
            )
            .map_err(|reason| blocked(sql, reason))?;
            if !deps.has_local_factors {
                let case =
                    adapt_native_inventory_blocks(blocks, history, oracle_setup, generated).await?;
                return Ok(ExplainFixtureTables56 {
                    tables: case.tables,
                });
            }

            // A local plan operator is not a native table. Validate the whole
            // scoped query before binding its single literal VALUES fixture.
            // Never use a failed native admission as permission to retry.
            let reject = || {
                blocked(
                    sql,
                    "EXPLAIN local operator requires one literal VALUES source",
                )
            };
            readonly_reason_for_target(sql, ReadTarget::Explain).map_err(|_| reject())?;
            let ([name], [SlTBlock::Statement { sql: ddl, .. }]) = (deps.names.as_slice(), setup)
            else {
                return Err(reject());
            };
            let Statement::CreateTable(create) = parse_one(ddl)? else {
                return Err(reject());
            };
            if !safe_setup(ddl)
                || !oracle_setup.contains(ddl)
                || !simple_relation_name(&create.name).is_some_and(|n| n.eq_ignore_ascii_case(name))
                || !create.query.as_deref().is_some_and(|q| {
                    bare_values_query(q)
                        && matches!(q.body.as_ref(), SetExpr::Values(v)
                        if (1..=1024).contains(&v.rows.len())
                            && v.rows.iter().flat_map(|row| row.iter()).all(safe_ctas_constant))
                })
            {
                return Err(reject());
            }

            // The adapter requires a query block to check column types and
            // bindings. This is a non-executed catalog check, not the plan:
            // the serving path still receives the original untouched EXPLAIN.
            let mut catalog = setup.to_vec();
            catalog.push(SlTBlock::TypedQuery {
                header: "query TT nosort".into(),
                sql: format!("SELECT * FROM {name}"),
                expected: vec![],
                raw_expected: vec![],
            });
            let case =
                adapt_native_inventory_blocks(&catalog, history, oracle_setup, generated).await?;
            if !matches!(case.tables.as_slice(), [t] if !t.external && t.name.eq_ignore_ascii_case(name))
            {
                return Err(reject());
            }
            Ok(ExplainFixtureTables56 {
                tables: case.tables,
            })
        }

        async fn adapt_native_inventory_blocks(
            blocks: &[SlTBlock],
            history: &[EarlierStatement],
            oracle_setup: &[String],
            generated: &mut Vec<String>,
        ) -> Result<AdaptedCase, AdapterBlocked> {
            let mut prepared = BTreeMap::new();
            for block in blocks {
                if let SlTBlock::Statement { sql, .. } = block {
                    if is_external_setup(sql) {
                        if let Some(table) = generated_parquet(history, sql).await? {
                            generated.push(table.name.clone());
                            prepared.insert(sql.clone(), table);
                        }
                    }
                }
            }
            let mut original_loads = BTreeMap::new();
            for pair in oracle_setup.windows(2) {
                let (ddl, insert) = (&pair[0], &pair[1]);
                if !insert
                    .split_whitespace()
                    .next()
                    .is_some_and(|word| word.eq_ignore_ascii_case("INSERT"))
                {
                    continue;
                }
                let Some(original) = history
                    .windows(2)
                    .find(|items| items[0].sql == *ddl && items[1].sql == *insert)
                else {
                    continue;
                };
                let Ok(Statement::CreateTable(table)) = parse_one(ddl) else {
                    continue;
                };
                let Some(key) = simple_relation_name(&table.name) else {
                    continue;
                };
                if table.query.is_none() {
                    if let Some((ctas, _)) = initial_load_ctas(&key, &original[0], &original[1]) {
                        original_loads.insert(ctas, [ddl.as_str(), insert.as_str()]);
                    }
                }
            }
            let case =
                adapt_blocks_with_generated_tables(blocks, prepared, &original_loads, oracle_setup)
                    .await?;
            verify_insert_select_setup(&case, oracle_setup, history).await?;
            Ok(case)
        }

        // aggregate_skip_partial.slt populates an empty, explicitly typed table
        // in the very next statement. Only that first positional load can use
        // the native declared-CTAS path. Keep the SELECT text intact, including
        // literals, and reject INSERT modifiers rather than discarding them.
        fn initial_insert_select<'a>(
            target: &str,
            item: &'a EarlierStatement,
        ) -> Option<(&'a str, String)> {
            if !item.usable || item.expected != StatementExpect::Ok {
                return None;
            }
            let mut source = item.sql.trim_start();
            for token in ["INSERT", "INTO", target] {
                let (word, rest) = source.split_once(char::is_whitespace)?;
                if !word.eq_ignore_ascii_case(token) {
                    return None;
                }
                source = rest.trim_start();
            }
            let statement = parse_one(&item.sql).ok()?;
            let Statement::Insert(ref insert) = statement else {
                return None;
            };
            let Statement::Query(query) = parse_one(source).ok()? else {
                return None;
            };
            if !insert.columns.is_empty()
                || modeled_insert_source(&statement)? != query.as_ref()
                || !matches!(query.body.as_ref(), SetExpr::Select(_))
                || !safe_query(source)
            {
                return None;
            }
            let dependencies = slt_source_dependencies::source_dependencies(&query).ok()?;
            let [input] = dependencies.as_slice() else {
                return None;
            };
            (!input.eq_ignore_ascii_case(target)).then(|| (source, input.to_ascii_lowercase()))
        }

        fn initial_load_ctas(
            key: &str,
            create: &EarlierStatement,
            insert: &EarlierStatement,
        ) -> Option<(String, String)> {
            if !create.usable || !create.accepts_create() {
                return None;
            }
            let (source, input) = initial_insert_select(key, insert)?;
            let ddl = create.sql.trim().trim_end_matches(';');
            let ctas = format!("{ddl}\nAS {source}");
            (safe_setup(&create.sql) && safe_setup(&ctas)).then_some((ctas, input))
        }

        // In addition to validating the initial snapshot, replay the complete
        // scoped history, including settings and later writes, in order. A
        // final projection cannot mask schema, NULL or multiplicity differences.
        async fn verify_insert_select_setup(
            case: &AdaptedCase,
            setup: &[String],
            history: &[EarlierStatement],
        ) -> Result<(), AdapterBlocked> {
            let targets = setup
                .iter()
                .filter_map(|sql| {
                    // Recognize a leading comment before INSERT too.
                    let Statement::Insert(insert) = parse_one(sql).ok()? else {
                        return None;
                    };
                    let name = insert.table.to_string().to_ascii_lowercase();
                    let nested = case.tables.iter().any(|t| {
                        !t.external
                            && t.name.eq_ignore_ascii_case(&name)
                            && t.types.iter().any(nested_values_type)
                    });
                    (nested
                        || matches!(insert.source.as_deref()?.body.as_ref(), SetExpr::Select(_)))
                    .then_some(name)
                })
                .collect::<BTreeSet<_>>();
            if targets.is_empty() {
                return Ok(());
            }
            verify_setup_tables(case, setup, history, &targets).await
        }

        fn bounded_setup(history: &[EarlierStatement]) -> bool {
            const MAX_STATEMENTS: usize = 32;
            const MAX_SQL_BYTES: usize = 64 * 1024;
            history.len() <= MAX_STATEMENTS
                && history.iter().map(|item| item.sql.len()).sum::<usize>() <= MAX_SQL_BYTES
        }

        fn literal_setup(item: &EarlierStatement) -> Option<Statement> {
            if !item.usable || !safe_setup(&item.sql) {
                return None;
            }
            let statement = classify_statement(&item.sql).ok()?;
            match &statement {
                Statement::CreateTable(create) if item.accepts_create() => {
                    if create.query.as_deref().is_some_and(|query| {
                        !bare_values_query(query) || !ctas_values_are_literals(&query.body)
                    }) {
                        return None;
                    }
                }
                Statement::Insert(insert) if item.expected == StatementExpect::Ok => {
                    if !ctas_values_are_literals(&insert.source.as_deref()?.body) {
                        return None;
                    }
                }
                _ => return None,
            }
            Some(statement)
        }

        // An unreferenced table is still a prerequisite. Only offer a complete
        // replay for a small, append-only history of local literal fixtures.
        // In particular, a clean first CREATE says nothing about later records.
        fn simple_prefix_targets(history: &[EarlierStatement]) -> Option<BTreeSet<String>> {
            if history.is_empty() || !bounded_setup(history) {
                return None;
            }
            let mut targets = BTreeSet::new();
            for item in history {
                match literal_setup(item)? {
                    Statement::CreateTable(create) => {
                        if !targets.insert(simple_relation_name(&create.name)?) {
                            return None;
                        }
                    }
                    Statement::Insert(insert) => {
                        let datafusion::sql::sqlparser::ast::TableObject::TableName(name) =
                            &insert.table
                        else {
                            return None;
                        };
                        if !targets.contains(&simple_relation_name(name)?) {
                            return None;
                        }
                    }
                    _ => return None,
                }
            }
            Some(targets)
        }

        // The settings oracle has no tables, and dependency pruning may have
        // removed the very table being dropped. Replay the unfiltered prefix,
        // including earlier DROP outcomes, in a separate local session.
        async fn verify_expected_drop(history: &[EarlierStatement]) -> Result<(), String> {
            if !bounded_setup(history) {
                return Err("prior_drop_prefix_unverified: replay limit".into());
            }
            let oracle = SessionContext::new();
            for (index, item) in history.iter().enumerate() {
                let drop_table = matches!(
                    parse_one(&item.sql),
                    Ok(Statement::Drop {
                        object_type: datafusion::sql::sqlparser::ast::ObjectType::Table,
                        names,
                        cascade: false,
                        restrict: false,
                        purge: false,
                        temporary: false,
                        ..
                    }) if names.len() == 1 && simple_relation_name(&names[0]).is_some()
                );
                if !item.usable || (!drop_table && literal_setup(item).is_none()) {
                    return Err(format!("prior_drop_prefix_unverified: statement {index}"));
                }
                let actual = match oracle.sql(&item.sql).await {
                    Ok(frame) => frame.collect().await,
                    Err(error) => Err(error),
                };
                match (&item.expected, actual) {
                    (StatementExpect::Ok, Ok(_)) => {}
                    (StatementExpect::Count(0), Ok(batches))
                        if batches.iter().all(|batch| batch.num_rows() == 0) => {}
                    (StatementExpect::Error(expected), Err(error))
                        if drop_table && expected.is_match(&error.to_string(), None) => {}
                    (StatementExpect::Error(_), _) => {
                        return Err("prior_drop_expectation_unverified".into());
                    }
                    _ => return Err(format!("prior_drop_prefix_unverified: statement {index}")),
                }
            }
            Ok(())
        }

        async fn adapt_simple_prefix(
            history: &[EarlierStatement],
            targets: &BTreeSet<String>,
            query: SlTBlock,
        ) -> Result<AdaptedCase, AdapterBlocked> {
            let mut blocks = history
                .iter()
                .map(|item| SlTBlock::Statement {
                    header: "statement ok".into(),
                    sql: item.sql.clone(),
                })
                .collect::<Vec<_>>();
            blocks.push(query);
            // No external bindings or generated sources on this path. Both
            // replays must use the entire original (not scoped) SQL sequence.
            let case = adapt_blocks_with_bindings(&blocks, None)?;
            if case
                .setup_sql
                .iter()
                .ne(history.iter().map(|item| &item.sql))
            {
                return Err(blocked(&case.query_sql, "incomplete simple setup replay"));
            }
            verify_setup_tables(&case, &case.setup_sql, history, targets).await?;
            Ok(case)
        }

        async fn verify_setup_tables(
            case: &AdaptedCase,
            setup: &[String],
            history: &[EarlierStatement],
            targets: &BTreeSet<String>,
        ) -> Result<(), AdapterBlocked> {
            let oracle = SessionContext::new();
            let fail = |error: datafusion::error::DataFusionError| {
                blocked(&case.query_sql, &format!("original setup: {error}"))
            };
            for table in case.tables.iter().filter(|table| table.external) {
                oracle
                    .register_batch(&table.name, slt_oracle_source_batch(table))
                    .map_err(fail)?;
            }
            for sql in setup {
                if !is_external_setup(sql) {
                    let response = oracle
                        .sql(sql)
                        .await
                        .map_err(fail)?
                        .collect()
                        .await
                        .map_err(fail)?;
                    validate_zero_count_response(history, sql, &response).map_err(|reason| {
                        blocked(sql, &format!("CTAS_NATIVE_ORACLE_MISMATCH: {reason}"))
                    })?;
                }
            }
            compare_setup_tables(case, &oracle, targets).await
        }

        async fn compare_setup_tables(
            case: &AdaptedCase,
            oracle: &SessionContext,
            targets: &BTreeSet<String>,
        ) -> Result<(), AdapterBlocked> {
            let fail = |error: datafusion::error::DataFusionError| {
                blocked(&case.query_sql, &format!("original setup: {error}"))
            };
            for name in targets {
                let table = case
                    .tables
                    .iter()
                    .find(|table| table.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| blocked(name, "missing native setup target"))?;
                let frame = oracle.table(name.as_str()).await.map_err(fail)?;
                let schema = oracle_query_schema(&frame).map_err(|error| blocked(name, &error))?;
                let native_schema = slt_oracle_source_batch(table).schema();
                if schema.fields() != native_schema.fields() {
                    return Err(blocked(
                        name,
                        &format!(
                            "{CTAS_SCHEMA_MISMATCH}: original setup {name} native={:?}, oracle={:?}",
                            native_schema.fields(),
                            schema.fields()
                        ),
                    ));
                }
                let batches = frame.collect().await.map_err(fail)?;
                // Setup rows are typed inputs, not formatted query results.
                let rows = decode_slt_rows(&batches, RowPurpose::Constant)
                    .map_err(|error| blocked(name, &error))?;
                if !ctas_typed_bags_match(&table.rows, &rows) {
                    return Err(blocked(
                        name,
                        &format!("CTAS_NATIVE_ORACLE_MISMATCH: original setup rows for {name}"),
                    ));
                }
            }
            Ok(())
        }

        // Dependency discovery and the native fixture catalog use folded keys.
        // They may narrow the candidates, but cannot prove that two references
        // designate the same relation. Check each spelling at its statement's
        // actual SET/RESET state, before handing any SQL to that catalog.
        #[derive(Clone, Default)]
        struct ScopedRelationNames {
            bindings: BTreeMap<String, String>,
            case_sensitive: bool,
        }

        impl ScopedRelationNames {
            fn after_setting(&mut self, oracle: &SessionContext) {
                self.case_sensitive = !oracle
                    .state()
                    .config_options()
                    .sql_parser
                    .enable_ident_normalization;
            }

            fn bind(&mut self, name: &str) -> Result<(), String> {
                let folded = name.to_ascii_lowercase();
                let resolved = if self.case_sensitive {
                    name
                } else {
                    folded.as_str()
                };
                if let Some(bound) = self.bindings.get(&folded) {
                    if bound != resolved {
                        return Err(format!(
                            "relation_identifier_mismatch: {resolved:?} differs from {bound:?}"
                        ));
                    }
                } else {
                    self.bindings.insert(folded.clone(), resolved.to_owned());
                }
                Ok(())
            }

            fn references(
                &self,
                query: &datafusion::sql::sqlparser::ast::Query,
            ) -> Result<(), String> {
                use datafusion::sql::sqlparser::ast::Visit;
                use std::ops::ControlFlow;

                if !self.case_sensitive && self.bindings.iter().all(|(key, name)| key == name) {
                    return Ok(());
                }
                // Inspect every reference, not just the first spelling retained
                // by case-insensitive dependency deduplication (e.g. UNION).
                // Local names must not become bindings in later statements.
                match query.visit(&mut self.clone()) {
                    ControlFlow::Continue(()) => Ok(()),
                    ControlFlow::Break(error) => Err(error),
                }
            }
        }

        impl datafusion::sql::sqlparser::ast::Visitor for ScopedRelationNames {
            type Break = String;

            fn pre_visit_query(
                &mut self,
                query: &datafusion::sql::sqlparser::ast::Query,
            ) -> std::ops::ControlFlow<Self::Break> {
                if let Some(with) = &query.with {
                    for cte in &with.cte_tables {
                        if let Err(error) = self.bind(&cte.alias.name.value) {
                            return std::ops::ControlFlow::Break(error);
                        }
                    }
                }
                std::ops::ControlFlow::Continue(())
            }

            fn pre_visit_relation(
                &mut self,
                name: &datafusion::sql::sqlparser::ast::ObjectName,
            ) -> std::ops::ControlFlow<Self::Break> {
                use std::ops::ControlFlow;
                let [part] = name.0.as_slice() else {
                    return ControlFlow::Break("qualified_relation_unsupported".into());
                };
                let Some(id) = part.as_ident().filter(|id| id.quote_style.is_none()) else {
                    return ControlFlow::Break(
                        "adapter_preparation_unquoted_relation_required".into(),
                    );
                };
                match self.bind(&id.value) {
                    Ok(()) => ControlFlow::Continue(()),
                    Err(error) => ControlFlow::Break(error),
                }
            }
        }

        // A discarded local schema need not have a native type mapping. This
        // is NOT permission to execute it: allow only plain declarations with
        // optional constant VALUES, never options, external sources or SELECT.
        fn discardable_local_create(
            item: &EarlierStatement,
            table: &datafusion::sql::sqlparser::ast::CreateTable,
        ) -> bool {
            use datafusion::sql::sqlparser::ast::{
                helpers::stmt_create_table::CreateTableBuilder, ColumnOption,
            };
            item.expected == StatementExpect::Ok
                && !contains_remote_location(&item.sql)
                && !table.columns.is_empty()
                && table.columns.iter().all(|column| {
                    column.options.len() <= 1
                        && column.options.iter().all(|option| {
                            matches!(option.option, ColumnOption::Null | ColumnOption::NotNull)
                        })
                })
                && table.query.as_deref().is_none_or(|query| {
                    bare_values_query(query)
                        && matches!(query.body.as_ref(), SetExpr::Values(values)
                            if values.rows.iter().all(|row| row.len() == table.columns.len()
                                && row.iter().all(safe_ctas_constant)))
                })
                && CreateTableBuilder::from(table.clone())
                    == CreateTableBuilder::new(table.name.clone())
                        .columns(table.columns.clone())
                        .query(table.query.clone())
        }

        async fn relation_scope(
            history: &[EarlierStatement],
            query: &str,
        ) -> Result<(Vec<String>, Vec<String>, Option<PriorSetupTaint>, String), String> {
            relation_scope_with_explain(history, query, None).await
        }

        async fn relation_scope_with_explain(
            history: &[EarlierStatement],
            query: &str,
            mut explain: Option<&mut ExplainSession56>,
        ) -> Result<(Vec<String>, Vec<String>, Option<PriorSetupTaint>, String), String> {
            use datafusion::sql::parser::{DFParser, Statement as DFStatement};
            let validation = readonly_reason_for_target(
                query,
                if explain.is_some() {
                    ReadTarget::Explain
                } else {
                    ReadTarget::General
                },
            );
            let unnest = validation.is_err() && explain.is_none() && inventory_unnest_query(query);
            if (validation.is_err() || !matches!(parse_one(query), Ok(Statement::Query(_))))
                && !unnest
                && !bounded_array_lambda::eligible(history, query)
            {
                let reason = validation
                    .err()
                    .unwrap_or_else(|| serde_json::json!({"kind":"non_query_statement"}));
                return Err(format!("query_outside_safe_local_subset: {reason}"));
            }
            let Statement::Query(mut parsed) = parse_one(query).map_err(|error| error.reason)?
            else {
                return Err("query_parse".into());
            };
            let views = active_view_definitions(history);
            let used_views = expand_active_views(&mut parsed, &views)?;
            let product_query = if used_views.is_empty() {
                query.to_string()
            } else {
                let expanded = parsed.to_string();
                if unnest && !inventory_unnest_query(&expanded) {
                    return Err("unbounded_unnest_view_source".into());
                }
                expanded
            };
            let sources = if explain.is_some() {
                slt_source_dependencies::source_dependencies_with_local_factors(
                    &parsed,
                    explain_local_factor_56,
                )?
                .names
            } else {
                slt_source_dependencies::source_dependencies(&parsed)?
            };
            let mut required = sources
                .into_iter()
                .map(|name| name.to_ascii_lowercase())
                .collect::<BTreeSet<_>>();
            let simple_relation = |name: &datafusion::sql::sqlparser::ast::ObjectName| {
                if name.0.len() != 1 {
                    return false;
                }
                let name = name.to_string();
                !name.is_empty()
                    && name
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            };
            // Expand transitive source dependencies for CTAS SELECT statements
            // so table-backed CTAS setup is replayed with its base relations.
            let mut pending = required.clone();
            // CTAS reads a snapshot. A transitive-only input is not required
            // at query time, and later generations must never replace it.
            let mut last_read: BTreeMap<_, _> = required
                .iter()
                .cloned()
                .map(|key| (key, history.len()))
                .collect();
            let mut first_read = last_read.clone();
            let mut initial_loads = BTreeMap::new();
            // A CREATE alone is not a boundary (duplicates and conditional
            // creates still need the previous catalog). Look behind each
            // selected plain CREATE for a successful, single-table DROP.
            let mut awaiting_drop = BTreeMap::new();
            let mut generation_start = BTreeMap::new();
            for (index, item) in history.iter().enumerate().rev() {
                if pending.is_empty() && awaiting_drop.is_empty() {
                    break;
                }
                if !item.usable || !item.accepts_create() {
                    continue;
                }
                let Ok(mut stmts) = DFParser::parse_sql(&item.sql) else {
                    continue;
                };
                if stmts.len() != 1 {
                    continue;
                }
                if let DFStatement::Statement(stmt) = stmts.pop_front().unwrap() {
                    if let Statement::Drop {
                        object_type: datafusion::sql::sqlparser::ast::ObjectType::Table,
                        names,
                        cascade: false,
                        restrict: false,
                        purge: false,
                        temporary: false,
                        ..
                    } = stmt.as_ref()
                    {
                        if item.expected != StatementExpect::Ok || names.len() != 1 {
                            continue;
                        }
                        let Some(key) = simple_relation_name(&names[0]) else {
                            continue;
                        };
                        // A conditional creation cannot inherit across a DROP.
                        pending.remove(&key);
                        if let Some(create) = awaiting_drop.remove(&key) {
                            generation_start.insert(key, create);
                        }
                        continue;
                    }
                    if let Statement::CreateTable(table) = *stmt {
                        if !simple_relation(&table.name) {
                            continue;
                        }
                        let key = table.name.to_string().to_ascii_lowercase();
                        // IF NOT EXISTS may be a no-op. Find the original CTAS.
                        if !pending.contains(&key) || table.if_not_exists {
                            continue;
                        }
                        if !table.or_replace {
                            awaiting_drop.insert(key.clone(), index);
                        }
                        // accepts_create() above already checked the DDL expectation.
                        if table.query.is_none() {
                            if let Some((ctas, input)) = history
                                .get(index + 1)
                                .and_then(|next| initial_load_ctas(&key, item, next))
                            {
                                initial_loads.insert(index + 1, (key.clone(), ctas));
                                first_read.insert(input.clone(), index + 1);
                                last_read.entry(input.clone()).or_insert(index + 1);
                                if required.insert(input.clone()) {
                                    pending.insert(input);
                                }
                            }
                        }
                        if let Some(ctas_query) = table.query.as_deref() {
                            // An unresolvable source is not a source-free snapshot.
                            let deps = slt_source_dependencies::source_dependencies(ctas_query)?;
                            if !deps.is_empty()
                                && !matches!(ctas_query.body.as_ref(), SetExpr::Select(_))
                            {
                                return Err("required_create_unsupported".into());
                            }
                            for dep in deps {
                                let dep_key = dep.to_ascii_lowercase();
                                first_read.insert(dep_key.clone(), index);
                                last_read.entry(dep_key.clone()).or_insert(index);
                                if required.insert(dep_key.clone()) {
                                    pending.insert(dep_key);
                                }
                            }
                        }
                        pending.remove(&key);
                    }
                }
            }
            // A CTAS (including an initial INSERT SELECT) can discover an
            // earlier read after the reverse scan has found a candidate cut.
            if generation_start
                .iter()
                .any(|(key, start)| *start > first_read[key])
            {
                return Err("multiple_required_snapshot_generations".into());
            }
            let oracle = if explain.is_some() {
                // The upstream SLT harness fixes its starting partition count
                // independently of the host. SET/RESET can subsequently change it.
                SessionContext::new_with_config(
                    datafusion::prelude::SessionConfig::new().with_target_partitions(4),
                )
            } else {
                SessionContext::new()
            };
            // Keep each effective write's batch size attached to its generation.
            // A later SET or RESET must not repartition existing SQL fixtures.
            let mut table_setup = Vec::<(String, String, usize)>::new();
            let explain_layout = explain.is_some();
            let write_size = || {
                if explain_layout {
                    oracle.state().config().batch_size()
                } else {
                    0
                }
            };
            let mut oracle_setup = Vec::<(Option<String>, String)>::new();
            let mut first_setup_taint = None;
            let mut created = BTreeSet::new();
            let mut dropped = BTreeSet::new();
            let mut identifiers = ScopedRelationNames::default();
            // Provider replay uses default identifier normalization. Remember the
            // oracle's mode at each required write, even across a later RESET.
            let mut provider_setup = false;
            let mut case_sensitive_setup = false;
            for (statement_index, item) in history.iter().enumerate() {
                // Keep validating the catalog prefix, including identifiers,
                // expectations and the DROP that records isolation taint.
                let in_scope = |key: &str| {
                    last_read
                        .get(key)
                        .is_some_and(|end| statement_index <= *end)
                };
                let needed = |key: &str| {
                    in_scope(key)
                        && generation_start
                            .get(key)
                            .is_none_or(|start| statement_index >= *start)
                };
                if !item.usable {
                    return Err("prior_condition_connection_or_retry_unsupported".into());
                }
                if generic_dialect_setting(&item.sql) || null_order_setting(&item.sql) {
                    let before = oracle
                        .state()
                        .config_options()
                        .sql_parser
                        .default_null_ordering
                        .clone();
                    let actual = match oracle.sql(&item.sql).await {
                        Ok(frame) => frame.collect().await.map(|_| ()).map_err(|error| {
                            format!("DataFusion error: {}", error.strip_backtrace())
                        }),
                        Err(error) => Err(format!("DataFusion error: {}", error.strip_backtrace())),
                    };
                    match (&item.expected, actual) {
                        (StatementExpect::Ok | StatementExpect::Count(0), Ok(())) => {
                            oracle_setup.push((None, item.sql.clone()))
                        }
                        (StatementExpect::Error(expected), Err(error))
                            if expected.is_match(&error, None)
                                && oracle
                                    .state()
                                    .config_options()
                                    .sql_parser
                                    .default_null_ordering
                                    == before => {}
                        (expected, actual) => {
                            return Err(format!(
                                "session_setting_expectation_unverified: sql={:?}, expected={expected:?}, actual={actual:?}",
                                item.sql
                            ));
                        }
                    }
                    if null_order_setting(&item.sql) {
                        retain_first_setup_taint(
                            &mut first_setup_taint,
                            statement_index,
                            item,
                            "oracle_only_default_null_ordering",
                        );
                    }
                    continue;
                }
                let mut parsed = match DFParser::parse_sql(&item.sql) {
                    Ok(parsed) => parsed,
                    Err(_) => {
                        verify_prior_error_56(&history[..statement_index], item, &oracle).await?;
                        continue;
                    }
                };
                if parsed.len() != 1 {
                    return Err("prior_multiple_statements".into());
                }
                if matches!(item.expected, StatementExpect::Error(_))
                    && parsed.front().is_some_and(prior_literal_explain_56)
                {
                    verify_prior_error_56(&history[..statement_index], item, &oracle).await?;
                    continue;
                }
                match parsed.pop_front().unwrap() {
                    DFStatement::Reset(_) => {
                        let (replay, tainted) = replay_session_setting(&oracle, item).await?;
                        identifiers.after_setting(&oracle);
                        if replay {
                            oracle_setup.push((None, item.sql.clone()));
                        }
                        if tainted {
                            retain_first_setup_taint(
                                &mut first_setup_taint,
                                statement_index,
                                item,
                                "oracle_only_session_setting",
                            );
                        }
                    }
                    DFStatement::Explain(_) if session_mutation_reason(&item.sql).is_none() => {
                        retain_first_setup_taint(
                            &mut first_setup_taint,
                            statement_index,
                            item,
                            "preceding_readonly_query",
                        )
                    }
                    DFStatement::Explain(explain) if !explain.options.analyze => {
                        retain_first_setup_taint(
                            &mut first_setup_taint,
                            statement_index,
                            item,
                            "preceding_non_analyzed_explain",
                        )
                    }
                    DFStatement::CopyTo(_) => retain_first_setup_taint(
                        &mut first_setup_taint,
                        statement_index,
                        item,
                        "unrelated_copy_to",
                    ),
                    DFStatement::CreateExternalTable(table) => {
                        let name = table.name.to_string();
                        if table.name.0.len() != 1 || !simple_relation(&table.name) {
                            return Err("prior_qualified_relation_unsupported".into());
                        }
                        if in_scope(&name.to_ascii_lowercase()) {
                            if item.expected != StatementExpect::Ok {
                                return Err("required_external_setup_unsupported".into());
                            }
                            let key = name.to_ascii_lowercase();
                            identifiers.bind(&name)?;
                            if needed(&key) {
                                provider_setup = true;
                                case_sensitive_setup |= identifiers.case_sensitive;
                            }
                            table_setup.push((key.clone(), item.sql.clone(), write_size()));
                            oracle_setup.push((Some(key.clone()), item.sql.clone()));
                            created.insert(key.clone());
                            dropped.remove(&key);
                        } else {
                            retain_first_setup_taint(
                                &mut first_setup_taint,
                                statement_index,
                                item,
                                "unrelated_create",
                            );
                        }
                    }
                    DFStatement::Statement(statement) => match *statement {
                        ref meta
                            if metadata_read(meta)
                                && session_mutation_reason(&item.sql).is_none() =>
                        {
                            retain_first_setup_taint(
                                &mut first_setup_taint,
                                statement_index,
                                item,
                                "read_only_metadata_statement",
                            )
                        }
                        Statement::Set(_) | Statement::Reset(_) => {
                            let (replay, tainted) = replay_session_setting(&oracle, item).await?;
                            identifiers.after_setting(&oracle);
                            if replay {
                                oracle_setup.push((None, item.sql.clone()));
                            }
                            if tainted {
                                retain_first_setup_taint(
                                    &mut first_setup_taint,
                                    statement_index,
                                    item,
                                    "oracle_only_session_setting",
                                );
                            }
                        }
                        Statement::CreateView(view) => {
                            let Some(name) = simple_relation_name(&view.name) else {
                                retain_first_setup_taint(
                                    &mut first_setup_taint,
                                    statement_index,
                                    item,
                                    "unrelated_create_view",
                                );
                                continue;
                            };
                            // Final-query expansion cannot prove a snapshot's view binding.
                            if needed(&name) && first_read[&name] < history.len() {
                                return Err("snapshot_view_binding_unverified".into());
                            }
                            let selected = used_views.contains(&name)
                                && views.get(&name).is_some_and(|active| {
                                    active.statement_index == statement_index
                                });
                            if selected {
                                if let Some(session) = explain.as_deref_mut() {
                                    let state = oracle.state();
                                    let opts = state.config_options();
                                    session.views.insert(
                                        statement_index,
                                        (opts.sql_parser.clone(), opts.execution.time_zone.clone()),
                                    );
                                }
                                identifiers.bind(&view.name.to_string())?;
                                identifiers.references(&view.query)?;
                                if item.expected != StatementExpect::Ok
                                    || !view_setup_supported(&view)
                                {
                                    return Err(format!(
                                        "required_view_definition_unsupported: {}",
                                        item.sql
                                    ));
                                }
                                // Inlining uses final definitions. Each direct source
                                // must already have that identity at CREATE VIEW;
                                // later writes are fine, a different object is not.
                                let sources =
                                    slt_source_dependencies::source_dependencies(&view.query)?;
                                for source in sources {
                                    let key = source.to_ascii_lowercase();
                                    if let Some(nested) = views.get(&key) {
                                        if nested.statement_index >= statement_index {
                                            return Err("required_view_binding_unverified".into());
                                        }
                                    } else if created.contains(&key) && needed(&key) {
                                        let first =
                                            first_read.entry(key).or_insert(statement_index);
                                        *first = (*first).min(statement_index);
                                    } else {
                                        return Err("required_view_binding_unverified".into());
                                    }
                                }
                            } else {
                                retain_first_setup_taint(
                                    &mut first_setup_taint,
                                    statement_index,
                                    item,
                                    "unrelated_create_view",
                                );
                            }
                        }
                        Statement::Drop {
                            object_type: datafusion::sql::sqlparser::ast::ObjectType::View,
                            ..
                        } => retain_first_setup_taint(
                            &mut first_setup_taint,
                            statement_index,
                            item,
                            "view_drop_history",
                        ),
                        Statement::CreateTable(table) => {
                            let name = table.name.to_string();
                            if !simple_relation(&table.name) {
                                return Err("prior_qualified_relation_unsupported".into());
                            }
                            let key = name.to_ascii_lowercase();
                            if in_scope(&key) {
                                identifiers.bind(&name)?;
                                if let Some(query) = table.query.as_deref() {
                                    identifiers.references(query)?;
                                    // The reverse walk did not inspect retired CTAS.
                                    if !needed(&key) {
                                        let _ =
                                            slt_source_dependencies::source_dependencies(query)?;
                                    }
                                }
                                if !needed(&key) && discardable_local_create(item, &table) {
                                    if !created.insert(key.clone()) {
                                        return Err("required_create_target_already_exists".into());
                                    }
                                    dropped.remove(&key);
                                    continue;
                                }
                                let mut replay_create = table.clone();
                                replay_create.if_not_exists = false;
                                // A literal replacement is independent of the preceding bag.
                                // Keep the original SQL in the oracle, not in native CREATE.
                                if table.or_replace {
                                    if first_read[&key] < statement_index {
                                        return Err("multiple_required_snapshot_generations".into());
                                    }
                                    if table.if_not_exists
                                        || table
                                            .query
                                            .as_deref()
                                            .is_some_and(|q| !bare_values_query(q) || !matches!(q.body.as_ref(), SetExpr::Values(v) if v.rows.iter().flat_map(|row|row.iter()).all(safe_ctas_constant)))
                                    {
                                        return Err("required_replace_shape_unsupported".into());
                                    }
                                    replay_create.or_replace = false;
                                }
                                if table.if_not_exists
                                    && table.query.as_deref().is_some_and(|query| {
                                        matches!(query.body.as_ref(), SetExpr::Select(_))
                                    })
                                {
                                    return Err(
                                        "required_create_if_not_exists_select_unsupported".into()
                                    );
                                }
                                let replay_sql = if table.query.as_deref().is_some_and(|query| {
                                    matches!(query.body.as_ref(), SetExpr::Select(_))
                                        || (!table.or_replace
                                            && !table.if_not_exists
                                            && (bare_values_query(query)
                                                || declared_literal_values_limit_zero(&table))
                                            && (declares_list(&table)
                                                || values_contain(
                                                    &query.body,
                                                    checked_nested_constructor,
                                                )))
                                }) {
                                    item.sql.clone()
                                } else {
                                    Statement::CreateTable(replay_create).to_string()
                                };
                                let counted = item.expected == StatementExpect::Count(0);
                                // SQL constraints affect DataFusion's plan. Only the
                                // isolated plan path can preserve them in a provider;
                                // never widen native materialization admission here.
                                let keyed_plan = explain.is_some()
                                    && !contains_remote_location(&item.sql)
                                    && explain_keyed_create_56(&table);
                                if !item.accepts_create()
                                    || (!keyed_plan
                                        && (!safe_setup(&replay_sql)
                                            || (counted && !safe_setup(&item.sql))))
                                {
                                    return Err("required_create_unsupported".into());
                                }
                                if table.or_replace && created.remove(&key) {
                                    if required.len() != 1 {
                                        return Err("replacement_dependencies_unverified".into());
                                    }
                                    retain_first_setup_taint(
                                        &mut first_setup_taint,
                                        statement_index,
                                        item,
                                        "pruned_replaced_generation",
                                    );
                                    table_setup.retain(|(relation, _, _)| relation != &key);
                                    oracle_setup.retain(|(relation, _)| {
                                        relation.as_deref() != Some(key.as_str())
                                    });
                                }
                                if created.contains(&key) {
                                    if table.if_not_exists {
                                        // The original CREATE was not replayed or validated.
                                        retain_first_setup_taint(
                                            &mut first_setup_taint,
                                            statement_index,
                                            item,
                                            "skipped_existing_if_not_exists",
                                        );
                                        continue;
                                    }
                                    return Err("required_create_target_already_exists".into());
                                }
                                if needed(&key) {
                                    provider_setup |= keyed_plan;
                                    case_sensitive_setup |= identifiers.case_sensitive;
                                }
                                table_setup.push((key.clone(), replay_sql.clone(), write_size()));
                                oracle_setup.push((
                                    Some(key.clone()),
                                    if table.or_replace
                                        || counted
                                        || initial_loads.contains_key(&(statement_index + 1))
                                    {
                                        item.sql.clone()
                                    } else {
                                        replay_sql
                                    },
                                ));
                                created.insert(key.clone());
                                dropped.remove(&key);
                            } else {
                                retain_first_setup_taint(
                                    &mut first_setup_taint,
                                    statement_index,
                                    item,
                                    "unrelated_create",
                                );
                            }
                        }
                        Statement::Insert(insert) => {
                            let datafusion::sql::sqlparser::ast::TableObject::TableName(target) =
                                &insert.table
                            else {
                                return Err("prior_table_function_unsupported".into());
                            };
                            let name = target.to_string();
                            if target.0.len() != 1 || !simple_relation(target) {
                                return Err("prior_qualified_relation_unsupported".into());
                            }
                            let key = name.to_ascii_lowercase();
                            if in_scope(&key) {
                                identifiers.bind(&name)?;
                                if let Some(query) = insert.source.as_deref() {
                                    identifiers.references(query)?;
                                }
                                if needed(&key) {
                                    case_sensitive_setup |= identifiers.case_sensitive;
                                }
                                if let Some((key, ctas)) = initial_loads.get(&statement_index) {
                                    let Some((prior, sql, size)) = table_setup.last_mut() else {
                                        return Err("required_insert_before_create".into());
                                    };
                                    if prior != key || !name.eq_ignore_ascii_case(key) {
                                        return Err("required_insert_unsupported".into());
                                    }
                                    *sql = ctas.clone();
                                    *size = write_size();
                                    oracle_setup.push((Some(key.clone()), item.sql.clone()));
                                    continue;
                                }
                                // Only plan diagnostics may model a local integer series.
                                // Never submit this source to native setup or SQL execution.
                                let series = explain_layout
                                    && oracle.state().config().target_partitions() == 1
                                    && !identifiers.case_sensitive
                                    && explain_series_56::eligible(
                                        &history[..statement_index],
                                        item,
                                        &key,
                                        write_size(),
                                    );
                                if (!safe_setup(&item.sql) && !series)
                                    || item.expected != StatementExpect::Ok
                                {
                                    return Err("required_insert_unsupported".into());
                                }
                                if !created.contains(&key) {
                                    return Err("required_insert_before_create".into());
                                }
                                if needed(&key) {
                                    provider_setup |= series;
                                    table_setup.push((key.clone(), item.sql.clone(), write_size()));
                                    oracle_setup.push((Some(key), item.sql.clone()));
                                } else if !series
                                    && !matches!(
                                        insert.source.as_deref().map(|q| q.body.as_ref()),
                                        Some(SetExpr::Values(values)) if values.rows.iter()
                                            .flat_map(|row| row.iter()).all(safe_ctas_constant)
                                    )
                                {
                                    return Err("required_insert_unsupported".into());
                                }
                            } else {
                                retain_first_setup_taint(
                                    &mut first_setup_taint,
                                    statement_index,
                                    item,
                                    "unrelated_insert",
                                );
                            }
                        }
                        Statement::Drop {
                            object_type,
                            if_exists,
                            names,
                            cascade,
                            restrict,
                            purge,
                            temporary,
                            ..
                        } if matches!(
                            object_type,
                            datafusion::sql::sqlparser::ast::ObjectType::Table
                        ) && names.len() == 1
                            && !cascade
                            && !restrict
                            && !purge
                            && !temporary =>
                        {
                            let name = names[0].to_string();
                            if names[0].0.len() != 1 || !simple_relation(&names[0]) {
                                return Err("prior_qualified_relation_unsupported".into());
                            }
                            if matches!(&item.expected, StatementExpect::Error(_)) {
                                verify_expected_drop(&history[..=statement_index]).await?;
                                continue;
                            }
                            let key = name.to_ascii_lowercase();
                            if in_scope(&key) {
                                if !matches!(
                                    item.expected,
                                    StatementExpect::Ok | StatementExpect::Count(0)
                                ) {
                                    return Err("prior_drop_expectation_unverified".into());
                                }
                                if first_read[&key] < statement_index {
                                    return Err("multiple_required_snapshot_generations".into());
                                }
                                if created.remove(&key) {
                                    identifiers.bind(&name)?;
                                    identifiers.bindings.remove(&key);
                                    // Earlier generations are pruned from replay. Their
                                    // statement outcomes are therefore not verified.
                                    retain_first_setup_taint(
                                        &mut first_setup_taint,
                                        statement_index,
                                        item,
                                        "pruned_required_generation",
                                    );
                                    table_setup.retain(|(relation, _, _)| relation != &key);
                                    oracle_setup.retain(|(relation, _)| {
                                        relation.as_deref() != Some(key.as_str())
                                    });
                                    dropped.insert(key);
                                } else if !if_exists {
                                    return Err("required_drop_missing_without_if_exists".into());
                                }
                            } else {
                                retain_first_setup_taint(
                                    &mut first_setup_taint,
                                    statement_index,
                                    item,
                                    "unrelated_drop",
                                );
                            }
                        }
                        Statement::Query(query) if matches!(query.body.as_ref(), SetExpr::Select(select) if select.into.is_some()) =>
                        {
                            if item.expected != StatementExpect::Ok || !safe_setup(&item.sql) {
                                return Err(format!(
                                    "prior_session_or_mutation_unsupported: {}",
                                    item.sql
                                ));
                            }
                            let (name, _) = select_into_source(&item.sql)
                                .map_err(|_| {
                                    format!("prior_session_or_mutation_unsupported: {}", item.sql)
                                })?
                                .ok_or_else(|| {
                                    format!("prior_session_or_mutation_unsupported: {}", item.sql)
                                })?;
                            let key = name.to_ascii_lowercase();
                            if in_scope(&key) {
                                identifiers.bind(&name)?;
                                identifiers.references(&query)?;
                                if !created.insert(key.clone()) {
                                    return Err("required_create_target_already_exists".into());
                                }
                                dropped.remove(&key);
                                if needed(&key) {
                                    case_sensitive_setup |= identifiers.case_sensitive;
                                }
                                table_setup.push((key.clone(), item.sql.clone(), write_size()));
                                oracle_setup.push((Some(key), item.sql.clone()));
                            } else {
                                retain_first_setup_taint(
                                    &mut first_setup_taint,
                                    statement_index,
                                    item,
                                    "unrelated_select_into",
                                );
                            }
                        }
                        _ if session_mutation_reason(&item.sql).is_none() => {
                            retain_first_setup_taint(
                                &mut first_setup_taint,
                                statement_index,
                                item,
                                "preceding_readonly_query",
                            )
                        }
                        _ => {
                            return Err(format!(
                                "prior_session_or_mutation_unsupported: {}",
                                item.sql
                            ))
                        }
                    },
                    _ => {
                        return Err(format!(
                            "prior_session_or_mutation_unsupported: {}",
                            item.sql
                        ))
                    }
                }
            }
            if used_views.is_empty() {
                identifiers.references(&parsed)?;
            } else if let Statement::Query(original) = parse_one(query).map_err(|e| e.reason)? {
                identifiers.references(&original)?;
            }
            if !required.is_subset(&created) && required.iter().any(|name| dropped.contains(name)) {
                return Err("target_drop_state_unverified".into());
            }
            if !required.is_subset(&created) {
                return Err("required_setup_missing".into());
            }
            if let Some(session) = explain {
                // A physical CTAS is a provider only for a fully modeled live
                // setup. Do not classify arbitrary arrow_cast queries as such
                // or give them the keyed CREATE exception to safe_setup.
                if (case_sensitive_setup || identifiers.case_sensitive)
                    && (provider_setup || explain_derived_56::uses_physical_catalog(&table_setup))
                {
                    return Err("explain_provider_identifier_normalization_unsupported".into());
                }
                session.capture(&oracle)?;
                for (_, _, size) in &table_setup {
                    if !(1..=1_048_576).contains(size) {
                        return Err("EXPLAIN write batch size exceeds fixture limits".into());
                    }
                    session.write_sizes.push(*size);
                }
            }
            if unnest
                && table_setup
                    .iter()
                    .any(|(_, sql, _)| !bounded_unnest_setup(sql))
            {
                return Err("unbounded_unnest_setup_source".into());
            }
            Ok((
                table_setup.into_iter().map(|(_, sql, _)| sql).collect(),
                oracle_setup.into_iter().map(|(_, sql)| sql).collect(),
                first_setup_taint,
                product_query,
            ))
        }

        fn safe_query(sql: &str) -> bool {
            readonly_statement(sql) && matches!(parse_one(sql), Ok(Statement::Query(_)))
        }

        // UNNEST is a planner expression, not a scalar UDF. Admit only simple
        // expression calls on the inventory path. The same visitor still checks
        // every child, sibling, subquery and table factor. No FROM function,
        // setup, view definition or EXPLAIN gets this exception.
        fn inventory_unnest_query(sql: &str) -> bool {
            sql.len() <= 2048
                && sql.to_ascii_lowercase().contains("unnest")
                && matches!(parse_one(sql), Ok(Statement::Query(_)))
                && readonly_reason_for_target(sql, ReadTarget::InventoryArrays).is_ok()
        }

        fn plain_array_call(
            expr: &Expr,
        ) -> Option<(String, &[datafusion::sql::sqlparser::ast::FunctionArg])> {
            use datafusion::sql::sqlparser::ast::FunctionArguments;
            let Expr::Function(f) = expr else { return None };
            let FunctionArguments::List(args) = &f.args else {
                return None;
            };
            if f.uses_odbc_syntax
                || !matches!(f.parameters, FunctionArguments::None)
                || f.filter.is_some()
                || f.null_treatment.is_some()
                || f.over.is_some()
                || !f.within_group.is_empty()
                || args.duplicate_treatment.is_some()
                || !args.clauses.is_empty()
            {
                return None;
            }
            Some((simple_relation_name(&f.name)?, &args.args))
        }

        fn is_unnest_function(expr: &Expr) -> bool {
            matches!(expr, Expr::Function(f) if f.name.0.last()
                .and_then(|part| part.as_ident())
                .is_some_and(|id| id.value.eq_ignore_ascii_case("unnest")
                    || id.value.eq_ignore_ascii_case("unnest_outer")))
        }

        // This is an additional restriction, never permission to execute setup.
        // Table creation and INSERT still pass their normal shape, provenance,
        // constant-input and native admission checks. Inspect only live sources.
        fn bounded_unnest_setup(sql: &str) -> bool {
            if is_external_setup(sql) {
                return true; // fixture policy applies; no SQL producer here
            }
            let source = match parse_one(sql) {
                Ok(Statement::CreateTable(table)) => table.query.map(|q| q.to_string()),
                Ok(Statement::Insert(insert)) => insert.source.map(|q| q.to_string()),
                Ok(Statement::Query(_)) => match select_into_source(sql) {
                    Ok(Some((_, source))) => Some(source),
                    _ => return false,
                },
                _ => return false,
            };
            source.is_none_or(|source| {
                readonly_reason_for_target(&source, ReadTarget::InventoryArrays).is_ok()
            })
        }

        // Readonly visits children even for permitted functions. Keep the
        // producer subset closed: a new immutable UDF is not a size guarantee.
        // In particular a derived column, alias or CTE cannot launder range,
        // generate_series, array_resize, or a dynamic Arrow layout.
        fn bounded_unnest_producer(expr: &Expr) -> bool {
            match expr {
                Expr::Array(a) => a.elem.len() <= 32 && safe_ctas_constant(expr),
                Expr::Struct { values, .. } => values.len() <= 32,
                Expr::Cast { data_type, .. } => {
                    safe_ctas_constant(expr)
                        || literal_table_declared_type(&data_type.to_string()).is_some()
                }
                Expr::BinaryOp {
                    op: BinaryOperator::StringConcat,
                    ..
                } => false,
                Expr::Function(f) => {
                    let Some(name) = simple_relation_name(&f.name) else {
                        return false;
                    };
                    match name.as_str() {
                        "unnest" | "unnest_outer" => true, // checked separately, including depth
                        "make_array" | "struct" => {
                            plain_array_call(expr).is_some_and(|(_, args)| {
                                args.len() <= 32
                                    && args.iter().all(|arg| {
                                        use datafusion::sql::sqlparser::ast::{
                                            FunctionArg, FunctionArgExpr,
                                        };
                                        matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                                    if safe_ctas_constant(e))
                                    })
                            })
                        }
                        "arrow_cast" => {
                            safe_ctas_constant(expr)
                                || bounded_array_lambda::typed_literal(expr)
                                || bounded_unnest_column_call(expr)
                        }
                        "array_agg" => {
                            plain_array_call(expr).is_some_and(|(_, args)| args.len() == 1)
                        }
                        "named_struct" => {
                            plain_array_call(expr).is_some_and(|(_, args)| args.len() <= 64)
                        }
                        "array_remove" | "get_field" | "arrow_typeof" | "length" | "count"
                        | "sum" | "min" | "max" | "avg" | "abs" | "upper" | "lower" | "trim"
                        | "round" | "floor" | "ceil" | "coalesce" | "nullif" => true,
                        _ => safe_ctas_constant(expr),
                    }
                }
                _ => true,
            }
        }

        fn unnest_column(expr: &Expr) -> bool {
            match expr {
                Expr::Identifier(id) => id.quote_style.is_none(),
                Expr::CompoundIdentifier(ids) => {
                    ids.len() == 2 && ids.iter().all(|id| id.quote_style.is_none())
                }
                _ => false,
            }
        }

        fn bounded_unnest_column_call(expr: &Expr) -> bool {
            use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr};
            let Some((
                f,
                [FunctionArg::Unnamed(FunctionArgExpr::Expr(column)), FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value)))],
            )) = plain_array_call(expr)
            else {
                return false;
            };
            unnest_column(column)
                && match (f.as_str(), &value.value) {
                    ("array_remove", SqlValue::Number(n, false)) => n.parse::<i64>().is_ok(),
                    ("arrow_cast", SqlValue::SingleQuotedString(ty)) => matches!(
                        ty.as_str(),
                        "LargeList(Int64)"
                            | "FixedSizeList(2, Int64)"
                            | "ListView(Int64)"
                            | "LargeListView(Int64)"
                    ),
                    _ => false,
                }
        }

        // Only a single, literal positional field access on a previously
        // bounded UNNEST. Compare the whole accessor AST, not rendered SQL.
        fn unnest_field(expr: &Expr, depth: usize) -> bool {
            let Expr::CompoundFieldAccess { root, .. } = expr else {
                return false;
            };
            inventory_unnest_call(root, depth)
                && ["SELECT x['c0']", "SELECT x['c1']"].iter().any(|template| {
                    let Ok(Statement::Query(query)) = parse_one(template) else {
                        return false;
                    };
                    let Some(select) = query.body.as_select() else {
                        return false;
                    };
                    let [SelectItem::UnnamedExpr(access)] = select.projection.as_slice() else {
                        return false;
                    };
                    let mut access = access.clone();
                    let Expr::CompoundFieldAccess { root: key, .. } = &mut access else {
                        return false;
                    };
                    key.clone_from(root);
                    &access == expr
                })
        }

        fn inventory_unnest_call(expr: &Expr, depth: usize) -> bool {
            use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr};
            let Some((name, [FunctionArg::Unnamed(FunctionArgExpr::Expr(input))])) =
                plain_array_call(expr)
            else {
                return false;
            };
            if depth == 0 || !matches!(name.as_str(), "unnest" | "unnest_outer") {
                return false;
            }
            match input {
                _ if unnest_column(input) => true,
                Expr::CompoundFieldAccess { .. } => unnest_field(input, depth - 1),
                Expr::Array(a) => a.elem.len() <= 32 && safe_ctas_constant(input),
                Expr::Struct { values, .. } => {
                    values.len() <= 32 && values.iter().all(safe_ctas_constant)
                }
                Expr::Function(_) => match plain_array_call(input) {
                    Some((f, args)) if matches!(f.as_str(), "struct" | "make_array") => {
                        args.len() <= 32
                            && args.iter().all(|arg| {
                                matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                                if safe_ctas_constant(e))
                            })
                    }
                    Some((
                        f,
                        [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(_)))],
                    )) if f == "array_agg" => true,
                    _ => {
                        bounded_unnest_column_call(input)
                            || inventory_unnest_call(input, depth - 1)
                            || bounded_array_lambda::typed_literal(input)
                    }
                },
                _ => false,
            }
        }

        // Only for inventory queries, never a general exemption for setup, views or UDFs.
        // The oracle parses arrows in the recorded dialect; the product still gets the
        // original SQL and may reject it. SET remains an oracle-only setup taint.
        mod bounded_array_lambda {
            use super::*;
            use datafusion::{
                logical_expr::Volatility,
                sql::sqlparser::{
                    ast::{
                        visit_expressions, FunctionArg, FunctionArgExpr, LambdaSyntax,
                        OneOrManyWithParens,
                    },
                    dialect::DatabricksDialect,
                },
            };
            use std::ops::ControlFlow;

            fn call(expr: &Expr) -> Option<(String, &[FunctionArg])> {
                let (name, args) = plain_array_call(expr)?;
                static REVIEWED: std::sync::OnceLock<BTreeSet<String>> = std::sync::OnceLock::new();
                let reviewed = REVIEWED.get_or_init(|| {
                    let state = SessionContext::new().state();
                    [
                        "array_transform",
                        "array_filter",
                        "array_any_match",
                        "array_first",
                        "list_first",
                        "list_filter",
                        "list_any_match",
                        "any_match",
                        "arrow_cast",
                        "make_array",
                        "length",
                    ]
                    .into_iter()
                    .filter(|&name| {
                        let scalar = state.scalar_functions().get(name);
                        let higher = state.higher_order_functions().get(name);
                        !state.aggregate_functions().contains_key(name)
                            && !state.window_functions().contains_key(name)
                            && if matches!(name, "length" | "arrow_cast" | "make_array") {
                                higher.is_none()
                                    && scalar.is_some_and(|f| {
                                        f.signature().volatility == Volatility::Immutable
                                    })
                            } else {
                                scalar.is_none()
                                    && higher.is_some_and(|f| {
                                        f.signature().volatility == Volatility::Immutable
                                    })
                            }
                    })
                    .map(String::from)
                    .collect()
                });
                reviewed.contains(&name).then_some((name, args))
            }

            fn small_number(expr: &Expr) -> bool {
                matches!(expr, Expr::Value(v) if matches!(&v.value, SqlValue::Number(n, false)
                    if n.parse::<u8>().is_ok_and(|i| i <= 10)))
            }

            fn literal_array(expr: &Expr, depth: usize) -> bool {
                let Expr::Array(a) = expr else { return false };
                depth > 0
                    && !a.named
                    && a.elem.len() <= 10
                    && a.elem.iter().all(|e| {
                        small_number(e)
                            || literal_array(e, depth - 1)
                            || matches!(e, Expr::Value(v) if matches!(v.value, SqlValue::Null)
                            || matches!(&v.value, SqlValue::SingleQuotedString(s)
                                if s.len() <= 10 && s.bytes().all(|b| b.is_ascii_alphabetic())))
                    })
            }

            fn null(expr: &Expr) -> bool {
                matches!(expr, Expr::Value(v) if matches!(v.value, SqlValue::Null))
            }

            fn empty_array(expr: &Expr) -> bool {
                matches!(call(expr), Some((name, [])) if name == "make_array")
            }

            // Never parse a user-specified Arrow type or use it to allocate an
            // array here. Only allow fixed list layouts and bounded literals.
            pub(super) fn typed_literal(expr: &Expr) -> bool {
                let Some((
                    name,
                    [FunctionArg::Unnamed(FunctionArgExpr::Expr(input)), FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(ty)))],
                )) = call(expr)
                else {
                    return false;
                };
                if name != "arrow_cast" {
                    return false;
                }
                let SqlValue::SingleQuotedString(ty) = &ty.value else {
                    return false;
                };
                match ty.as_str() {
                    "List(Int32)"
                    | "LargeList(Int32)"
                    | "ListView(Int32)"
                    | "LargeListView(Int32)"
                    | "ListView(Int64)"
                    | "LargeListView(Int64)"
                    | "ListView(Utf8)"
                    | "LargeListView(Utf8)" => {
                        null(input) || empty_array(input) || literal_array(input, 1)
                    }
                    _ => false,
                }
            }

            fn bound(expr: &Expr, name: &str) -> bool {
                matches!(expr, Expr::Identifier(i) if i.quote_style.is_none() && i.value == name)
            }

            fn predicate(expr: &Expr, name: &str) -> bool {
                match expr {
                    Expr::Value(v) => matches!(v.value, SqlValue::Boolean(_)),
                    Expr::IsNull(e) | Expr::IsNotNull(e) => bound(e, name),
                    Expr::BinaryOp {
                        left,
                        op: BinaryOperator::Or,
                        right,
                    } => {
                        matches!(left.as_ref(), Expr::IsNull(e) if bound(e, name))
                            && predicate(right, name)
                    }
                    Expr::BinaryOp {
                        left,
                        op: BinaryOperator::Gt,
                        right,
                    } => {
                        small_number(right)
                            && (bound(left, name)
                                || matches!(call(left),
                            Some((f, [FunctionArg::Unnamed(FunctionArgExpr::Expr(e))]))
                                if f == "length" && bound(e, name)))
                    }
                    Expr::BinaryOp {
                        left,
                        op: BinaryOperator::Eq,
                        right,
                    } => {
                        small_number(right)
                            && matches!(left.as_ref(),
                            Expr::BinaryOp { left, op: BinaryOperator::Modulo, right }
                                if bound(left, name) && small_number(right)
                                    && matches!(right.as_ref(), Expr::Value(v) if matches!(&v.value, SqlValue::Number(n, _) if n == "2")))
                    }
                    _ => false,
                }
            }

            fn array_call(expr: &Expr, scope: &[&str], remaining: usize) -> bool {
                if remaining == 0 {
                    return false;
                }
                let Some((
                    function,
                    [FunctionArg::Unnamed(FunctionArgExpr::Expr(input)), FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Lambda(lambda)))],
                )) = call(expr)
                else {
                    return false;
                };
                let OneOrManyWithParens::One(param) = &lambda.params else {
                    return false;
                };
                let name = param.name.value.as_str();
                if !matches!(lambda.syntax, LambdaSyntax::Arrow)
                    || param.data_type.is_some()
                    || param.name.quote_style.is_some()
                    || name.len() != 1
                    || !name.as_bytes()[0].is_ascii_lowercase()
                    || scope.contains(&name)
                {
                    return false;
                }
                // No free columns, captures, shadowing or array generation in a body.
                let valid_input = match scope.last() {
                    Some(outer) => bound(input, outer),
                    None => {
                        literal_array(input, 3)
                            || null(input)
                            || typed_literal(input)
                            || array_call(input, scope, remaining - 1)
                    }
                };
                if !valid_input {
                    return false;
                }
                match function.as_str() {
                    "array_filter" | "array_first" | "array_any_match" | "list_filter"
                    | "list_first" | "list_any_match" | "any_match" => {
                        predicate(&lambda.body, name)
                    }
                    "array_transform" => match lambda.body.as_ref() {
                        Expr::BinaryOp {
                            left,
                            op: BinaryOperator::Multiply | BinaryOperator::Plus,
                            right,
                        } => bound(left, name) && (small_number(right) || bound(right, name)),
                        inner @ Expr::Function(_) => {
                            let mut nested = scope.to_vec();
                            nested.push(name);
                            array_call(inner, &nested, remaining - 1)
                        }
                        _ => false,
                    },
                    _ => false,
                }
            }

            fn projection(statement: &Statement) -> Option<&Expr> {
                let Statement::Query(query) = statement else {
                    return None;
                };
                let select = query.body.as_select()?;
                let [SelectItem::UnnamedExpr(expr)] = select.projection.as_slice() else {
                    return None;
                };
                // Compare the complete shell, including clauses added in future parser versions.
                let Statement::Query(mut shell) = parse_one("SELECT 1").ok()? else {
                    return None;
                };
                let SetExpr::Select(template) = shell.body.as_mut() else {
                    return None;
                };
                template.projection.clone_from(&select.projection);
                (shell.as_ref() == query.as_ref()).then_some(expr)
            }

            pub(super) fn eligible(history: &[EarlierStatement], sql: &str) -> bool {
                let [setting, rest @ ..] = history else {
                    return false;
                };
                if sql.len() > 256 || !sql.contains("->") || !setting.usable
                    || setting.expected != StatementExpect::Ok
                    || !setting.sql.trim().eq_ignore_ascii_case("set datafusion.sql_parser.dialect = databricks;")
                    || !rest.iter().all(|item| item.usable && item.expected == StatementExpect::Ok
                        && matches!(parse_one(&item.sql), Ok(Statement::CreateTable(t))
                            if t.query.as_deref().is_some_and(|q| bare_values_query(q)
                                && matches!(q.body.as_ref(), SetExpr::Values(v)
                                    if v.rows.iter().flat_map(|row| row.iter()).all(safe_ctas_constant))))) {
                    return false;
                }
                let Ok(statements) = Parser::parse_sql(&DatabricksDialect {}, sql) else {
                    return false;
                };
                let [statement] = statements.as_slice() else {
                    return false;
                };
                if !projection(statement).is_some_and(|expr| array_call(expr, &[], 3)) {
                    return false;
                }
                // GenericDialect can parse -> as an operator. Check its independent
                // tree too, without substituting the oracle AST for the product AST.
                let Ok(product) = parse_one(sql) else {
                    return false;
                };
                let Some(expr) = projection(&product) else {
                    return false;
                };
                visit_expressions(expr, |e| match e {
                    Expr::Array(_)
                    | Expr::Identifier(_)
                    | Expr::Value(_)
                    | Expr::Lambda(_)
                    | Expr::BinaryOp { .. }
                    | Expr::IsNull(_)
                    | Expr::IsNotNull(_) => ControlFlow::Continue(()),
                    Expr::Function(_) if typed_literal(e) || empty_array(e) => {
                        ControlFlow::Continue(())
                    }
                    Expr::Function(_)
                        if call(e).is_some_and(|(f, _)| {
                            !matches!(f.as_str(), "arrow_cast" | "make_array")
                        }) =>
                    {
                        ControlFlow::Continue(())
                    }
                    _ => ControlFlow::Break(()),
                })
                .is_continue()
            }
        }

        #[tokio::test]
        async fn explain_series_matches_original_df56_text_only_in_plan_mode() {
            // DF56 table_functions.slt:154,544. Check the complete harness, not
            // just the runtime extractor or a rewritten SELECT.
            for name in ["generate_series", "range"] {
                let inner = format!("SELECT * FROM {name}(1, 5)");
                let sql = format!("EXPLAIN {inner}");
                let mut expected = QueryExpect::Results {
                    types: vec![SltType('T'), SltType('T')],
                    sort_mode: None,
                    result_mode: None,
                    label: None,
                    results: vec![
                        format!("logical_plan TableScan: {name}() projection=[value]"),
                        format!("physical_plan LazyMemoryExec: partitions=1, batch_generators=[{name}: start=1, end=5, batch_size=8192]"),
                    ],
                };
                let (status, detail) =
                    check_explain_56(&[], &sql, &expected, None, None, None).await;
                assert_eq!(status, "exact_text", "{detail}");
                assert_eq!(detail["input_kind"], "constant");
                assert_eq!(detail["tables"], json!([]));
                assert!(!safe_query(&inner));
                assert!(relation_scope(&[], &inner).await.is_err());
                let ctas = generation_history(&[&format!("CREATE TABLE t AS {inner}")]);
                assert!(relation_scope(&ctas, "SELECT * FROM t").await.is_err());
                assert!(ExplainScope56::capture(&ctas, "SELECT * FROM t")
                    .await
                    .is_err());

                if let QueryExpect::Results { results, .. } = &mut expected {
                    results[1].push(' ');
                }
                let (status, _) = check_explain_56(&[], &sql, &expected, None, None, None).await;
                assert_eq!(status, "text_mismatch");
                let (status, _) = check_explain_56(
                    &[],
                    &sql,
                    &expected,
                    None,
                    None,
                    Some("unreplayed_session_state"),
                )
                .await;
                assert_eq!(status, "session_blocked");
            }
        }

        #[tokio::test]
        async fn explain_local_sources_preserve_real_dependencies_and_taint() {
            for inner in [
                "WITH s AS (SELECT * FROM generate_series(10)) SELECT count(*) FROM s",
                "SELECT * FROM range(DATE '1992-09-01', NULL::DATE, INTERVAL '1' MONTH)",
                "SELECT * FROM generate_series(3, 1, -1) UNION ALL SELECT * FROM range(1, 4)",
                "SELECT unnest(array[value]) FROM range(1, 5)",
                "SELECT * FROM UNNEST([1, 2])",
            ] {
                let scope = ExplainScope56::capture(&[], inner).await.unwrap();
                assert_eq!(scope.scoped, inner);
                assert!(scope.setup.is_empty() && scope.oracle.is_empty());
                assert!(relation_scope(&[], inner).await.is_err(), "{inner}");
            }
            let history = generation_history(&["SELECT 1", "CREATE TABLE src (n INT)"]);
            for inner in [
                "SELECT * FROM src s WHERE EXISTS (SELECT 1 FROM range(3, 8) r WHERE s.n > r.value)",
                "SELECT * FROM range(1, 5) r JOIN src s ON r.value = s.n",
                "SELECT * FROM src s CROSS JOIN LATERAL (SELECT * FROM UNNEST(generate_series(1, s.n))) AS u(i)",
                "SELECT * FROM (SELECT [n] AS xs FROM src) s, UNNEST(s.xs)",
            ] {
                assert!(ExplainScope56::capture(&[], inner).await.is_err(), "{inner}");
                let scope = ExplainScope56::capture(&history, inner).await.unwrap();
                assert_eq!(scope.scoped, inner);
                assert_eq!(scope.setup.len(), 1);
                assert_eq!(scope.taint.unwrap().reason, "preceding_readonly_query");
                assert!(relation_scope(&history, inner).await.is_err(), "{inner}");
            }
            for inner in [
                "SELECT * FROM range(1, 5) r CROSS JOIN range t",
                "SELECT * FROM range t CROSS JOIN range(1, 5) r",
                "WITH s AS (SELECT * FROM range(1, 5)) SELECT * FROM s CROSS JOIN range t",
            ] {
                let Statement::Query(query) = parse_one(inner).unwrap() else {
                    panic!()
                };
                assert!(slt_source_dependencies::source_dependencies(&query).is_err());
                assert_eq!(
                    slt_source_dependencies::source_dependencies_with_local_factors(
                        &query,
                        explain_local_factor_56,
                    )
                    .unwrap()
                    .names,
                    ["range"]
                );
            }
        }

        #[tokio::test]
        async fn explain_local_join_keeps_original_range_and_literal_table_in_the_plan() {
            let history = generation_history(&[
                "SET datafusion.explain.logical_plan_only = true",
                "CREATE TABLE pb_l(id INT, v INT) AS VALUES (1, 1), (2, 2)",
            ]);
            let sql = "EXPLAIN SELECT count(*) FROM pb_l l JOIN range(3, 8) r ON l.v < r.value;";
            let expected = QueryExpect::Results {
                types: vec![SltType('T'), SltType('T')],
                sort_mode: None,
                result_mode: None,
                label: None,
                results: [
                    "logical_plan",
                    "01)Projection: count(Int64(1)) AS count(*)",
                    "02)--Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]",
                    "03)----Projection:",
                    "04)------Inner Join:  Filter: CAST(l.v AS Int64) < r.value",
                    "05)--------SubqueryAlias: l",
                    "06)----------TableScan: pb_l projection=[v]",
                    "07)--------SubqueryAlias: r",
                    "08)----------TableScan: range() projection=[value]",
                ]
                .map(String::from)
                .to_vec(),
            };
            let (status, detail) =
                check_explain_56(&history, sql, &expected, None, None, None).await;
            assert_eq!(status, "exact_text", "{detail}");
            assert_eq!(detail["tables"], json!(["pb_l"]));
            assert_eq!(detail["first_setup_taint"], "oracle_only_session_setting");
        }

        #[tokio::test]
        async fn explain_local_operators_bind_only_checked_literal_inputs() {
            for (ddl, sql) in [
                ("CREATE TABLE src(n INT) AS VALUES (1), (2)",
                 "SELECT * FROM src s CROSS JOIN LATERAL (SELECT * FROM UNNEST(generate_series(1, s.n))) AS u(i)"),
                ("CREATE TABLE src AS VALUES ([1,2]), ([3])",
                 "SELECT * FROM src s, UNNEST(s.column1)"),
            ] {
                let history = generation_history(&[ddl]);
                let scope = ExplainScope56::capture(&history, sql).await.unwrap();
                let blocks = [
                    SlTBlock::Statement { header: "statement ok".into(), sql: scope.setup[0].clone() },
                    SlTBlock::TypedQuery {
                        header: "query TT nosort".into(), sql: sql.into(),
                        expected: vec![], raw_expected: vec![],
                    },
                ];
                let inputs = adapt_inventory_blocks(&blocks, &history, &scope.oracle, &mut vec![]).await.unwrap();
                assert_eq!(inputs.tables.len(), 1);
                assert_eq!(inputs.tables[0].name, "src");
                assert_eq!(inputs.tables[0].rows.len(), 2);
                assert!(adapt_inventory_blocks(&blocks, &history, &[], &mut vec![]).await.is_err());
                assert!(adapt_native_inventory_blocks(&blocks, &history, &scope.oracle, &mut vec![]).await.is_err());
            }
        }

        #[tokio::test]
        async fn explain_local_sources_reject_unsafe_neighbors_and_bad_history() {
            for inner in [
                "SELECT * FROM public.range(1, 2)",
                "SELECT * FROM range(1, random())",
                "SELECT * FROM range(1, (SELECT 2))",
                "SELECT * FROM generate_series(1, $1)",
                "SELECT * FROM generate_series(1, 2, 3, 4)",
                "SELECT * FROM range(1, 5) CROSS JOIN read_csv('private.csv')",
                "SELECT * FROM UNNEST((SELECT [1]))",
                "SELECT * FROM UNNEST(generate_series(1, 1000000000))",
                "SELECT * FROM UNNEST([nextval('s')])",
                "SELECT unnest(array[value, value]) FROM range(1, 5)",
                "SELECT unnest(array[random()]) FROM range(1, 5)",
                "SELECT nextval('s') FROM range(1, 5)",
                "SELECT * INTO dst FROM range(1, 5)",
                "SELECT * FROM range(1, 5); DELETE FROM dst",
            ] {
                assert!(
                    ExplainScope56::capture(&[], inner).await.is_err(),
                    "{inner}"
                );
            }
            let history = generation_history(&["SET datafusion.execution.batch_size = 'invalid'"]);
            assert!(
                ExplainScope56::capture(&history, "SELECT * FROM range(1, 5)")
                    .await
                    .is_err()
            );
        }

        #[test]
        fn inventory_unnest_keeps_children_and_ordinary_setup_closed() {
            for sql in [
                "SELECT UNNEST([1, 2, NULL])",
                "SELECT unnest(unnest([[1], [2]]))",
                "SELECT id, unnest_outer(xs) AS x FROM int_lists ORDER BY id, x",
                "SELECT unnest(struct(1, 2, 3)) AS ignored_alias",
                "SELECT unnest(array_remove(column1, 12)) FROM unnest_table",
                "SELECT unnest(arrow_cast(t.xs, 'LargeList(Int64)')) FROM t",
                "SELECT unnest(arrow_cast(xs, 'FixedSizeList(2, Int64)')) FROM t",
                "SELECT unnest(arrow_cast(xs, 'ListView(Int64)')) FROM t",
                "SELECT unnest(arrow_cast(xs, 'LargeListView(Int64)')) FROM t",
                "SELECT unnest(unnest(column3)['c0']) FROM recursive_unnest_table",
                "SELECT unnest(unnest(unnest(column3)['c1'])) FROM recursive_unnest_table",
            ] {
                assert!(!safe_query(sql), "{sql}");
                assert!(inventory_unnest_query(sql), "{sql}");
            }
            for sql in [
                "SELECT * FROM unnest([1, 2])",
                "SELECT public.unnest([1])",
                "SELECT \"unnest\"([1])",
                "SELECT unnest(DISTINCT xs) FROM t",
                "SELECT unnest(xs) OVER () FROM t",
                "SELECT unnest([nextval('seq')])",
                "SELECT unnest(unnest(unnest(unnest([[[[1]]]]))))",
                "SELECT unnest(arrow_cast([1], 'FixedSizeList(1000000, Int32)'))",
                "SELECT unnest(arrow_cast(xs, 'FixedSizeList(1000000, Int64)')) FROM t",
                "SELECT unnest(arrow_cast(xs, layout)) FROM t",
                "SELECT unnest(arrow_cast(range(1000000), 'LargeList(Int64)'))",
                "SELECT unnest(array_remove(xs, random())) FROM t",
                "SELECT unnest(array_remove(xs, 1) OVER ()) FROM t",
                "SELECT unnest(array_remove(xs, 1)), unknown_function(1) FROM t",
                "SELECT unnest(unnest(xs)[random()]) FROM t",
                "SELECT unnest(unnest(xs)['c0'][1]) FROM t",
                "SELECT unnest(unnest(unnest(unnest(xs)['c1']))) FROM t",
                "SELECT unnest([1]), (SELECT random())",
                "SELECT unnest([1]) INTO copied",
                "SELECT unnest([1]) FROM read_parquet('x')",
                "SELECT unnest(range(0, 1000000000))",
                "SELECT unnest(unknown_function(1))",
                "SELECT unnest([1]); SET datafusion.execution.batch_size = 1",
                "EXPLAIN SELECT unnest([1])",
            ] {
                assert!(!inventory_unnest_query(sql), "{sql}");
            }
        }

        #[tokio::test]
        async fn inventory_unnest_checks_producers_before_either_engine_runs() {
            for sql in [
                "SELECT unnest(xs) FROM (SELECT range(0, 1000000000) AS xs) t",
                "WITH t(xs) AS (VALUES (range(1000000000))) SELECT unnest_outer(xs) FROM t",
                "WITH a AS (SELECT generate_series(1, 999999999) AS xs), b AS (SELECT * FROM a) SELECT unnest(b.xs) FROM b",
                "SELECT unnest(xs) FROM (SELECT [1] AS xs UNION ALL SELECT range(999999999)) t",
                "SELECT unnest(xs) FROM (SELECT array_resize([1], 999999999) AS xs) t",
                "SELECT unnest(xs) FROM (SELECT arrow_cast([1], 'FixedSizeList(999999999, Int64)') AS xs) t",
                "SELECT unnest(xs) FROM (SELECT [1] AS xs) t WHERE EXISTS (SELECT range(999999999))",
                "SELECT unnest(xs) FROM (SELECT array_remove(range(999999999), 1) AS xs) t",
                "SELECT unnest(xs) FROM (SELECT [1,2] AS xs) t WHERE random() > 0",
            ] {
                // Only parse these intentionally oversized sources.
                assert!(!safe_query(sql), "{sql}");
                assert!(!inventory_unnest_query(sql), "{sql}");
                assert!(relation_scope(&[], sql).await.is_err(), "{sql}");
            }
            for sql in [
                "SELECT unnest(column1) FROM (SELECT * FROM (VALUES ([1,2,3]), ([4,5,6])) LIMIT 1 OFFSET 1)",
                "SELECT unnest(t.xs) FROM (SELECT make_array(1, 2) AS xs) t",
                "SELECT upper(label), unnest(xs) FROM (SELECT 'a' AS label, [1] AS xs) t",
                "WITH t(xs) AS (VALUES ([1,2]), ([3])) SELECT unnest_outer(xs) FROM t",
                "WITH g AS (SELECT k, array_agg(v) AS vs FROM t GROUP BY k) SELECT k, unnest(vs) FROM g",
                "WITH g AS (SELECT array_agg(named_struct('id', v)) AS rs FROM t) SELECT unnest(rs) FROM g",
                "SELECT id, unnest_outer(ys) FROM (SELECT id, unnest(xs) AS ys FROM t) ORDER BY id",
            ] {
                assert!(inventory_unnest_query(sql), "{sql}");
                assert!(!safe_query(sql), "{sql}");
            }
            // The new bounds are specific to the inventory UNNEST exception.
            assert!(safe_query("SELECT range(1, 3)"));
        }

        #[tokio::test]
        async fn inventory_unnest_rechecks_expanded_views_and_live_setup_only() {
            let sql = "SELECT unnest(xs) FROM v";
            for ddl in [
                "CREATE VIEW v AS SELECT range(0, 1000) AS xs",
                "CREATE TABLE v AS SELECT range(0, 1000) AS xs",
            ] {
                let history = generation_history(&[ddl]);
                let reason = relation_scope(&history, sql).await.unwrap_err();
                assert!(reason.starts_with("unbounded_unnest_"), "{ddl}: {reason}");
            }
            let ddl = "CREATE TABLE v AS VALUES ([1]), (make_array(2)), (NULL);";
            let history =
                generation_history(&["CREATE TABLE other AS SELECT range(0, 1000) AS xs", ddl]);
            let original = "SELECT unnest(column1) FROM v";
            let (native, oracle, taint, product) =
                relation_scope(&history, original).await.unwrap();
            assert_eq!(native, [ddl]);
            assert_eq!(oracle, [ddl]);
            assert_eq!(product, original);
            assert_eq!(taint.unwrap().reason, "unrelated_create");
        }

        #[tokio::test]
        async fn inventory_unnest_values_reaches_admission_without_losing_taint() {
            let unused = "CREATE TABLE other AS VALUES (struct('a', [1, 2]));";
            let ddl = "CREATE TABLE unnest_table\nAS VALUES\n\
                ([1,2,3], [7], 1, [13, 14], struct(1,2)),\n\
                ([4,5], [8,9,10], 2, [15, 16], struct(3,4)),\n\
                ([6], [11,12], 3, null, null),\n\
                ([12], [null, 42, null], null, null, struct(7,8)),\n\
                -- null array to verify the preserve_nulls option\n\
                (null, null, 4, [17, 18], null)\n;";
            let sql = "select unnest(column1) from unnest_table;";
            let history = generation_history(&[unused, ddl]);
            let (native, oracle, taint, product) = relation_scope(&history, sql).await.unwrap();
            assert_eq!(native, [ddl]);
            assert_eq!(oracle, [ddl]);
            assert_eq!(product, sql);
            assert_eq!(taint.unwrap().sql, unused);

            let rows = ordered_dag_records(
                &format!(
                    "statement ok\n{unused}\n\nstatement ok\n{ddl}\n\n\
                     query I\nSELECT unknown_function(1);\n----\n1\n\n\
                     query I\n{sql}\n----\n1\n2\n3\n4\n5\n6\n12\n"
                ),
                0,
            )
            .await;
            let row = &rows[1];
            assert_eq!(row["sql"], sql);
            assert_eq!(row["prior_query_unverified"], true);
            assert_eq!(row["prior_setup_taint"]["sql"], unused);
            assert_eq!(row["native_admission_attempted"], true, "{row}");
            // This tests routing, not engine support. A successful execution
            // cannot certify either the prior query or the unrelated CREATE.
            if row["native_query_execution_attempted"] == true {
                assert_eq!(row["outcome"], "isolated_pass", "{row}");
            } else {
                assert_eq!(row["outcome"], "admission_rejected", "{row}");
            }
        }

        #[tokio::test]
        async fn inventory_array_reads_preserve_unverified_query_and_setting() {
            let setting = "set datafusion.sql_parser.dialect = databricks;";
            let unnest = "SELECT unnest([1, 2, 3]);";
            let lambda =
                "SELECT array_first(arrow_cast([NULL, 2], 'List(Int32)'), x -> x IS NULL);";
            let rows = ordered_dag_records(
                &format!(
                    "statement ok\n{setting}\n\nquery I\nSELECT unknown_function(1);\n----\n1\n\nquery I\n{unnest}\n----\n1\n2\n3\n\nquery I\n{lambda}\n----\nNULL\n"
                ),
                0,
            )
            .await;
            assert_eq!(rows.len(), 3);
            assert_eq!(rows[0]["outcome"], "adapter_blocked");
            for (row, sql) in rows[1..].iter().zip([unnest, lambda]) {
                assert_eq!(row["sql"], sql);
                assert_eq!(row["prior_query_unverified"], true);
                assert_eq!(row["prior_setup_unverified"], true);
                assert_eq!(row["prior_setup_taint"]["statement_index"], 0);
                assert_eq!(row["prior_setup_taint"]["sql"], setting);
                assert_eq!(
                    row["prior_setup_taint"]["reason"],
                    "oracle_only_session_setting"
                );
                assert_eq!(row["native_admission_attempted"], true, "{row}");
            }
            assert_eq!(rows[1]["outcome"], "isolated_pass", "{}", rows[1]);
            assert_eq!(rows[1]["native_query_execution_attempted"], true);
            assert_eq!(
                rows[1]["detail"],
                "runtime_and_oracle_match; prior_state_unverified"
            );
            assert_eq!(rows[2]["outcome"], "admission_rejected", "{}", rows[2]);
            assert_eq!(rows[2]["native_query_execution_attempted"], false);
        }

        #[tokio::test]
        async fn inventory_unnest_does_not_bypass_a_prior_mutation() {
            let rows = ordered_dag_records(
                "query I\nDELETE FROM users;\n----\n\nquery I\nSELECT unnest([1]);\n----\n1\n",
                0,
            )
            .await;
            assert_eq!(rows[1]["detail"], "unreplayed_session_state");
            assert_eq!(rows[1]["first_session_taint"]["reason"]["kind"], "delete");
            assert_eq!(rows[1]["prior_query_unverified"], true);
            assert_eq!(rows[1]["native_admission_attempted"], false);
        }

        #[tokio::test]
        async fn bounded_array_lambdas_preserve_original_sql_and_dialect_taint() {
            let history = [
                "set datafusion.sql_parser.dialect = databricks;",
                "CREATE TABLE t (list array<int>, number int) AS VALUES ([1, 50], 10);",
            ]
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            });
            for sql in [
                "SELECT array_filter(arrow_cast(NULL, 'List(Int32)'), x -> x > 0);",
                "SELECT array_first(arrow_cast(make_array(), 'List(Int32)'), x -> x > 0);",
                "SELECT array_any_match(arrow_cast([1, 2], 'LargeList(Int32)'), x -> x > 1);",
                "SELECT array_transform(NULL, x -> x * 2);",
                "SELECT array_any_match([1, 2, NULL], x -> x > 5);",
                "SELECT array_first(['a', 'bb', 'ccc'], x -> length(x) > 1);",
                "SELECT array_filter([[NULL], [1], NULL], v -> v IS NOT NULL);",
                "SELECT array_transform(array_filter([1, 2, 3, 4, 5, 6], v -> v % 2 = 0), v -> v * v);",
                "SELECT array_transform([[[1], [2], [3]]], a -> array_transform(a, b -> array_transform(b, c -> c*2)));",
            ] {
                assert!(!safe_query(sql), "no global exemption: {sql}");
                assert!(!bounded_array_lambda::eligible(&[], sql));
                assert!(bounded_array_lambda::eligible(&history, sql), "{sql}");
                let (tables, oracle, taint, original) = relation_scope(&history, sql).await.unwrap();
                assert!(tables.is_empty());
                assert_eq!(oracle, [history[0].sql.clone()]);
                let taint = taint.unwrap();
                assert_eq!(taint.statement_index, 0);
                assert_eq!(taint.reason, "oracle_only_session_setting");
                assert_eq!(original, sql);
            }
            let mut reset = history;
            reset[1].sql = "RESET datafusion.sql_parser.dialect".into();
            assert!(!bounded_array_lambda::eligible(
                &reset,
                "SELECT array_filter([1], x -> x > 0)"
            ));
        }

        #[test]
        fn bounded_array_lambdas_fail_closed_on_unsafe_children_and_scope() {
            let history = [EarlierStatement {
                sql: "set datafusion.sql_parser.dialect = databricks;".into(),
                expected: StatementExpect::Ok,
                usable: true,
            }];
            for sql in [
                "SELECT array_first(arrow_cast([random()], 'List(Int32)'), x -> x > 0)",
                "SELECT array_first(arrow_cast([1], 'FixedSizeList(1000000, Int32)'), x -> true)",
                "SELECT array_filter(arrow_cast(make_array(nextval('seq')), 'List(Int32)'), x -> true)",
                "SELECT array_filter(arrow_cast([1], target), x -> true)",
                "SELECT array_filter(public.arrow_cast([1], 'List(Int32)'), x -> true)",
                "SELECT array_transform(arrow_cast([1], 'List(Int32)'), x -> random())",
                "SELECT array_filter([random()], x -> x > 0)",
                "SELECT array_transform([1], v -> async_abs(v))",
                "SELECT array_transform([1], v -> v * nextval('seq'))",
                "SELECT array_filter([1], x -> unknown_function(x) > 0)",
                "SELECT array_any_match([1], x -> now() > 0)",
                "SELECT array_filter([1], x -> x > other) FROM t",
                "SELECT array_filter([1], x -> x > 0) FROM t",
                "SELECT array_filter([1], x -> x > 0) WHERE random() > 0",
                "SELECT array_transform([[1]], x -> array_transform(x, x -> x + 1))",
                "SELECT array_transform([[1]], x -> array_transform(x, y -> y + x))",
                "SELECT array_transform([1], (v,i) -> v + i)",
                "SELECT array_transform([1], x -> repeat('a', x))",
                "SELECT array_transform([1], x -> x * 1000000)",
                "SELECT array_transform([1,2,3,4,5,6,7,8,9,10,1], x -> x + 1)",
                "SELECT array_transform([[[[1]]]], x -> x + 1)",
                "SELECT array_transform(array_transform(array_transform(array_transform([1], x -> x+1), x -> x+1), x -> x+1), x -> x+1)",
                "SELECT public.array_first([1], x -> x > 0)",
                "SELECT array_first([1], x -> x > 0); DROP TABLE t",
            ] {
                assert!(!bounded_array_lambda::eligible(&history, sql), "{sql}");
            }
        }

        #[test]
        fn native_query_gate_uses_readonly_visitor() {
            for sql in [
                "SELECT MIN(column2), MAX(column2), AVG(column2) FROM users",
                "SELECT COALESCE(column2, 0) FROM users",
                "SELECT DATE '2020-01-01' FROM users",
                "SELECT 1",
                "WITH c AS (SELECT * FROM users) SELECT * FROM c",
                "SELECT * FROM users UNION ALL SELECT * FROM users",
                "SELECT * FROM users JOIN other ON users.id = other.id",
                "SELECT make_array(1, 2, 3) @> make_array(1, 3)",
                "SELECT 1 | 2, 3 ^ 1",
                "SELECT STRUCT(1 AS a, 2 AS b)",
            ] {
                assert!(safe_query(sql), "{sql}");
            }
            for sql in [
                "EXPLAIN SELECT * FROM users",
                "COPY users TO 'out.csv'",
                "DELETE FROM users",
                "SELECT * INTO copied FROM users",
                "SELECT unknown_function(column2) FROM users",
                "SELECT custom.abs(column2) FROM users",
                "SELECT random() FROM users",
                "SELECT COALESCE(random(), 0) FROM users",
                "SELECT * FROM read_parquet('gs://private/data')",
                "SELECT read_parquet('gs://private/data') FROM users",
                "SELECT (SELECT COUNT(*) FROM read_parquet('gs://private/data')) FROM users",
            ] {
                assert!(!safe_query(sql), "{sql}");
            }
        }

        #[tokio::test]
        async fn relation_scope_reports_unsupported_or_missing_preparation() {
            for (sql, expected) in [
                ("SELECT * FROM a, b", "required_setup_missing"),
                (
                    "SELECT * FROM a JOIN b ON a.id = b.id",
                    "required_setup_missing",
                ),
                (
                    "SELECT * FROM (SELECT * FROM a) x",
                    "required_setup_missing",
                ),
                (
                    "SELECT * FROM a UNION ALL SELECT * FROM b",
                    "required_setup_missing",
                ),
                (
                    "WITH c AS (SELECT * FROM a) SELECT * FROM c",
                    "required_setup_missing",
                ),
            ] {
                assert!(safe_query(sql), "{sql}");
                assert_eq!(
                    relation_scope(&[], sql).await.unwrap_err(),
                    expected,
                    "{sql}"
                );
            }
        }

        #[tokio::test]
        async fn initial_insert_select_keeps_aggregate_fixture_and_settings_in_order() {
            let load = "INSERT INTO aggregate_test_100_null
SELECT
  c2,
  c5,
  CASE WHEN c1 = 'e' THEN NULL ELSE c3 END as c3,
  CASE WHEN c1 = 'a' THEN NULL ELSE c11 END as c11
FROM aggregate_test_100;";
            let history = [
                "CREATE EXTERNAL TABLE aggregate_test_100 STORED AS CSV LOCATION 'fixture.csv';",
                "set datafusion.execution.target_partitions = 2;",
                "set datafusion.execution.batch_size = 4;",
                "CREATE TABLE aggregate_test_100_null (c2 TINYINT NOT NULL, c5 INT NOT NULL, c3 SMALLINT, c11 FLOAT);",
                load,
                "reset datafusion.execution.batch_size;",
            ]
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            });
            let query = "SELECT c2, count(c3), count(c11) FROM aggregate_test_100_null GROUP BY c2 ORDER BY c2;";
            let (native, oracle, taint, product) = relation_scope(&history, query).await.unwrap();
            assert_eq!(native.len(), 2);
            assert_eq!(native[0], history[0].sql);
            assert!(native[1].ends_with(load.split_once('\n').unwrap().1));
            assert_eq!(oracle, history.each_ref().map(|item| item.sql.clone()));
            assert_eq!(product, query);
            let taint = taint.unwrap();
            assert_eq!(taint.statement_index, 1);
            assert_eq!(taint.reason, "oracle_only_session_setting");
        }

        #[tokio::test]
        async fn initial_insert_select_checks_declared_schema_not_projection_nullability() {
            let history = [
                "CREATE TABLE src (k TINYINT NOT NULL, id INT, score SMALLINT NOT NULL, reading FLOAT NOT NULL);",
                "INSERT INTO src VALUES (1,7,2,0.5),(1,7,2,0.5),(2,8,3,1.25);",
                "CREATE TABLE copied (g TINYINT NOT NULL, n INT NOT NULL, s SMALLINT, r FLOAT);",
                "INSERT INTO copied SELECT k, id, CASE WHEN k = 1 THEN NULL ELSE score END AS s, CASE WHEN k = 2 THEN NULL ELSE reading END AS r FROM src;",
            ]
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            });
            let query = "SELECT n FROM copied;";
            let (native, oracle, _, _) = relation_scope(&history, query).await.unwrap();
            assert_eq!(
                &oracle[2..],
                &[history[2].sql.clone(), history[3].sql.clone()]
            );
            let mut blocks = native
                .into_iter()
                .map(|sql| SlTBlock::Statement {
                    header: "statement ok".into(),
                    sql,
                })
                .collect::<Vec<_>>();
            blocks.push(SlTBlock::Query {
                header: "query I".into(),
                sql: query.into(),
                expected: Vec::new(),
            });
            let mut case =
                adapt_native_inventory_blocks(&blocks, &history, &oracle, &mut Vec::new())
                    .await
                    .unwrap();
            let index = case.tables.iter().position(|t| t.name == "copied").unwrap();
            let target = &case.tables[index];
            assert_eq!(target.columns, ["g", "n", "s", "r"]);
            assert_eq!(
                target.types,
                [
                    SltColumnType::Int8,
                    SltColumnType::Int32,
                    SltColumnType::Int16,
                    SltColumnType::Float32,
                ]
            );
            assert_eq!(target.nullable, [false, false, true, true]);
            assert_eq!(target.rows.len(), 3);
            assert_eq!(
                target
                    .rows
                    .iter()
                    .filter(|row| row[2] == SltValue::Null)
                    .count(),
                2
            );
            assert_eq!(
                target
                    .rows
                    .iter()
                    .filter(|row| row[3] == SltValue::Null)
                    .count(),
                1
            );

            // Even if the final query returns the same values, schema drift fails.
            case.tables[index].nullable[1] = true;
            let error = verify_insert_select_setup(&case, &oracle, &history)
                .await
                .unwrap_err();
            assert!(error.reason.starts_with(CTAS_SCHEMA_MISMATCH));
            case.tables[index].nullable[1] = false;
            case.tables[index].types[1] = SltColumnType::Integer;
            let error = verify_insert_select_setup(&case, &oracle, &history)
                .await
                .unwrap_err();
            assert!(error.reason.starts_with(CTAS_SCHEMA_MISMATCH));
        }

        #[tokio::test]
        async fn initial_insert_select_rejects_actual_null_in_required_target() {
            let history = [
                "CREATE TABLE base (id BIGINT) AS VALUES (1), (NULL);",
                "CREATE TABLE copied (n BIGINT NOT NULL);",
                "INSERT INTO copied SELECT id FROM base;",
            ]
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            });
            let query = "SELECT n FROM copied;";
            let (native, oracle, _, _) = relation_scope(&history, query).await.unwrap();
            let script = format!(
                "statement ok\n{}\n\nstatement ok\n{}\n\nquery I\n{query}\n----\n",
                native[0], native[1]
            );
            let error = adapt_native_inventory_blocks(
                &parse_slt(&script).unwrap(),
                &history,
                &oracle,
                &mut Vec::new(),
            )
            .await
            .unwrap_err();
            assert!(
                error.reason.contains("NOT NULL column 0 contains NULL"),
                "{error:?}"
            );
        }

        #[tokio::test]
        async fn initial_insert_select_checks_original_bag_and_snapshot() {
            let history = [
                "CREATE TABLE base (id BIGINT) AS VALUES (1), (1), (NULL);",
                "CREATE TABLE copied (n BIGINT);",
                "INSERT INTO copied SELECT id FROM base;",
                "INSERT INTO base VALUES (9);",
            ]
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            });
            let query = "SELECT n FROM copied;";
            let (native, oracle, taint, _) = relation_scope(&history, query).await.unwrap();
            assert_eq!(taint.unwrap().reason, "unrelated_insert");
            assert_eq!(
                oracle,
                [
                    native[0].clone(),
                    history[1].sql.clone(),
                    history[2].sql.clone()
                ]
            );
            let script = format!(
                "statement ok\n{}\n\nstatement ok\n{}\n\nquery I rowsort\n{query}\n----\n1\n1\nNULL\n",
                native[0], native[1]
            );
            let mut case = adapt_native_inventory_blocks(
                &parse_slt(&script).unwrap(),
                &history,
                &oracle,
                &mut Vec::new(),
            )
            .await
            .unwrap();
            case.setup_sql = oracle.clone();
            validate_official_types(&case, &[SltType('I')])
                .await
                .unwrap();
            execute_case(&case).await.unwrap();
            let target = case.tables.iter_mut().find(|t| t.name == "copied").unwrap();
            assert_eq!(target.rows.len(), 3);
            target.rows.pop().unwrap();
            let error = verify_insert_select_setup(&case, &oracle, &history)
                .await
                .unwrap_err();
            assert!(ctas_adaptation_mismatch(&error.reason));
        }

        #[tokio::test]
        async fn initial_insert_select_compares_temporal_epochs_not_rendered_text() {
            let values =
                "(DATE '1969-12-31', TIMESTAMP '1969-12-31 23:59:59.999999999'), (NULL, NULL)";
            let fixture = format!(
                "statement ok\nCREATE TABLE copied (d DATE, ts TIMESTAMP) AS VALUES {values};\n\nquery I\nSELECT COUNT(*) FROM copied;\n----\n2\n"
            );
            let mut case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
            let setup = [
                format!("CREATE TABLE base (d DATE, ts TIMESTAMP) AS VALUES {values};"),
                "CREATE TABLE copied (d DATE, ts TIMESTAMP);".into(),
                "INSERT INTO copied SELECT d, ts FROM base;".into(),
            ];
            assert_eq!(
                case.tables[0].rows[0],
                [SltValue::Integer(-1), SltValue::Integer(-1)]
            );
            verify_insert_select_setup(&case, &setup, &[])
                .await
                .unwrap();
            case.tables[0].rows[0][1] = SltValue::Integer(0);
            let error = verify_insert_select_setup(&case, &setup, &[])
                .await
                .unwrap_err();
            assert!(ctas_adaptation_mismatch(&error.reason));
        }

        #[tokio::test]
        async fn initial_insert_select_checks_zero_count_on_original_create_only() {
            let mut history = [
                "CREATE TABLE base (id BIGINT) AS VALUES (1), (2);",
                "create table copied (n bigint);",
                "INSERT INTO copied SELECT id FROM base;",
            ]
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            });
            history[1].expected = StatementExpect::Count(0);
            let query = "SELECT n FROM copied;";
            let (native, oracle, taint, _) = relation_scope(&history, query).await.unwrap();
            assert!(taint.is_none());
            assert_eq!(native.len(), 2);
            assert_eq!(oracle[1], history[1].sql);
            assert_eq!(oracle[2], history[2].sql);
            let fixture = format!(
                "statement ok\n{}\n\nstatement ok\n{}\n\nquery I rowsort\n{query}\n----\n1\n2\n",
                native[0], native[1]
            );
            let mut case = adapt_native_inventory_blocks(
                &parse_slt(&fixture).unwrap(),
                &history,
                &oracle,
                &mut Vec::new(),
            )
            .await
            .unwrap();
            case.setup_sql = oracle;
            validate_official_types_tracked(
                &case,
                &[SltType('I')],
                &NativeAttempts::default(),
                &history,
            )
            .await
            .unwrap();
            execute_case(&case).await.unwrap();

            let nonempty = [slt_oracle_source_batch(&case.tables[1])];
            assert!(validate_zero_count_response(&history, &history[1].sql, &nonempty).is_err());
            assert!(validate_zero_count_response(&history, &history[2].sql, &nonempty).is_ok());
            history[1].expected = StatementExpect::Count(1);
            assert!(matches!(relation_scope(&history, query).await,
                Err(reason) if reason == "required_create_unsupported"));
        }

        #[tokio::test]
        async fn initial_insert_select_rejects_nonempty_or_unsafe_loads() {
            let statement = |sql: &str| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            };
            for sql in [
                "INSERT INTO t (n) SELECT id FROM src",
                "INSERT INTO t SELECT n FROM t",
                "INSERT INTO t SELECT id FROM src RETURNING n",
                "INSERT INTO t SELECT random() FROM src",
                "INSERT INTO t SELECT * FROM read_parquet('s3://private/x')",
                "INSERT INTO t SELECT id FROM src; DROP TABLE src",
            ] {
                assert!(
                    initial_insert_select("t", &statement(sql)).is_none(),
                    "{sql}"
                );
            }
            let mut load = statement("INSERT INTO t SELECT id FROM src");
            let mut history = vec![
                statement("CREATE TABLE src (id BIGINT) AS VALUES (1)"),
                statement("CREATE TABLE t (n BIGINT)"),
                statement("INSERT INTO t VALUES (2)"),
                load.clone(),
            ];
            assert!(matches!(relation_scope(&history, "SELECT n FROM t").await,
                Err(reason) if reason == "required_insert_unsupported"));
            history[2] = statement("SET datafusion.execution.batch_size = 1");
            assert!(matches!(relation_scope(&history, "SELECT n FROM t").await,
                Err(reason) if reason == "required_insert_unsupported"));
            load.expected = StatementExpect::Count(0);
            assert!(initial_insert_select("t", &load).is_none());
        }

        #[tokio::test]
        async fn zero_count_create_preserves_original_sql_and_ctas_dependencies() {
            let history = [
                "create table users (id bigint) as values (1), (2);",
                "create table copied as select id from users;",
            ]
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Count(0),
                usable: true,
            });
            let (setup, oracle, taint, _) = relation_scope(&history, "SELECT id FROM copied")
                .await
                .unwrap();
            assert_eq!(setup.len(), 2);
            assert_eq!(oracle, history.each_ref().map(|item| item.sql.clone()));
            assert!(taint.is_none());

            let mut bad = vec![history[0].clone()];
            bad[0].expected = StatementExpect::Count(1);
            assert_eq!(
                relation_scope(&bad, "SELECT id FROM users")
                    .await
                    .err()
                    .as_deref(),
                Some("required_create_unsupported")
            );
            bad[0].expected = StatementExpect::Count(0);
            bad.push(EarlierStatement {
                sql: "INSERT INTO users VALUES (1)".into(),
                expected: StatementExpect::Count(0),
                usable: true,
            });
            assert_eq!(
                relation_scope(&bad, "SELECT id FROM users")
                    .await
                    .err()
                    .as_deref(),
                Some("required_insert_unsupported")
            );
        }

        #[tokio::test]
        async fn zero_count_create_checks_ddl_output_not_inserted_rows() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("count.slt"),
                "statement count 0\ncreate table users (id bigint) as values (1), (2);\n\nquery I rowsort\nSELECT id FROM users;\n----\n1\n2\n",
            )
            .unwrap();
            let counts = inventory(&root, &dir.path().join("report.jsonl"))
                .await
                .unwrap();
            assert_eq!(counts.get("passed"), Some(&1));
        }

        #[tokio::test]
        async fn relation_scope_replays_expected_error_drop_without_pruning() {
            let history = vec![
                EarlierStatement {
                    sql: "CREATE TABLE users AS VALUES (1)".into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                },
                EarlierStatement {
                    sql: "DROP TABLE missing".into(),
                    expected: StatementExpect::Error(sqllogictest::parser::ExpectedError::Empty),
                    usable: true,
                },
            ];
            let (setup, oracle, taint, _) = relation_scope(&history, "SELECT * FROM users")
                .await
                .unwrap();
            assert_eq!(setup, ["CREATE TABLE users AS VALUES (1)"]);
            assert_eq!(oracle, setup);
            assert!(taint.is_none());
        }

        #[tokio::test]
        async fn relation_scope_accepts_expected_parser_errors_without_replay() {
            let history = vec![
                EarlierStatement {
                    sql: "CREATE EXTERNAL TABLE missing_location STORED AS CSV".into(),
                    expected: StatementExpect::Error(sqllogictest::parser::ExpectedError::Empty),
                    usable: true,
                },
                EarlierStatement {
                    sql: "CREATE TABLE users AS VALUES (1)".into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                },
            ];
            let (setup, oracle, taint, _) = relation_scope(&history, "SELECT * FROM users")
                .await
                .unwrap();
            assert_eq!(setup, ["CREATE TABLE users AS VALUES (1)"]);
            assert_eq!(oracle, setup);
            assert!(taint.is_none());

            let history = vec![EarlierStatement {
                sql: "CREATE EXTERNAL TABLE missing_location STORED AS CSV".into(),
                expected: StatementExpect::Ok,
                usable: true,
            }];
            assert_eq!(
                relation_scope(&history, "SELECT 1").await.unwrap_err(),
                "prior_statement_parse_unsupported"
            );
        }

        #[tokio::test]
        async fn relation_scope_inlines_required_views_through_the_relation_path() {
            let history = [
                "CREATE TABLE source_rows (id BIGINT, label TEXT) AS VALUES (1, 'a'), (2, 'b')",
                "INSERT INTO source_rows VALUES (3, 'c')",
                "CREATE VIEW projected (renamed_id, renamed_label) AS SELECT id, label FROM source_rows",
                "CREATE VIEW nested_view AS SELECT renamed_id FROM projected",
            ]
            .into_iter()
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            })
            .collect::<Vec<_>>();
            let (setup, oracle, taint, product_query) = relation_scope(
                &history,
                "SELECT nested_view.renamed_id FROM nested_view ORDER BY nested_view.renamed_id",
            )
            .await
            .unwrap();
            assert_eq!(
                setup,
                history[..2]
                    .iter()
                    .map(|item| item.sql.clone())
                    .collect::<Vec<_>>()
            );
            assert_eq!(oracle, setup);
            assert!(taint.is_none());
            let Statement::Query(parsed) = parse_one(&product_query).unwrap() else {
                panic!("expanded view query must remain a query");
            };
            assert_eq!(
                slt_source_dependencies::source_dependencies(&parsed)
                    .unwrap()
                    .into_iter()
                    .map(|name| name.to_ascii_lowercase())
                    .collect::<BTreeSet<_>>(),
                BTreeSet::from(["source_rows".into()])
            );
        }

        #[tokio::test]
        async fn relation_scope_uses_the_last_replaced_view_without_affecting_unrelated_queries() {
            let history = [
                "CREATE TABLE source_rows (id BIGINT) AS VALUES (1), (2)",
                "CREATE VIEW current_view AS SELECT id FROM source_rows WHERE id = 1",
                "CREATE OR REPLACE VIEW current_view AS SELECT id FROM source_rows WHERE id = 2",
                "CREATE VIEW unused_view AS SELECT id FROM source_rows",
            ]
            .into_iter()
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            })
            .collect::<Vec<_>>();
            let (setup, _, taint, product_query) =
                relation_scope(&history, "SELECT id FROM current_view")
                    .await
                    .unwrap();
            assert_eq!(setup, [history[0].sql.clone()]);
            assert_eq!(taint.unwrap().reason, "unrelated_create_view");
            assert!(product_query.contains("id = 2"));
            assert!(!product_query.contains("id = 1"));
        }

        #[tokio::test]
        async fn relation_scope_treats_view_drop_history_as_isolating_setup() {
            let history = [
                "CREATE TABLE source_rows (id BIGINT) AS VALUES (1)",
                "DROP VIEW IF EXISTS current_view",
            ]
            .into_iter()
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            })
            .collect::<Vec<_>>();
            let (setup, _, taint, _) = relation_scope(&history, "SELECT id FROM source_rows")
                .await
                .unwrap();
            assert_eq!(setup, [history[0].sql.clone()]);
            assert_eq!(taint.unwrap().reason, "view_drop_history");
            assert!(relation_scope(&history, "SELECT id FROM current_view")
                .await
                .unwrap_err()
                .contains("required_setup_missing"));
        }

        #[tokio::test]
        async fn relation_scope_keeps_view_names_shadowed_by_ctes_and_unsafe_views_fail_closed() {
            let history = [
                "CREATE TABLE source_rows (id BIGINT) AS VALUES (1)",
                "CREATE VIEW current_view AS SELECT id FROM source_rows",
            ]
            .into_iter()
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            })
            .collect::<Vec<_>>();
            let (setup, _, taint, product_query) = relation_scope(
                &history,
                "WITH current_view AS (SELECT 9 AS id) SELECT id FROM current_view",
            )
            .await
            .unwrap();
            assert!(setup.is_empty());
            assert_eq!(taint.unwrap().reason, "unrelated_create");
            assert!(product_query
                .to_ascii_lowercase()
                .contains("with current_view"));

            let unsafe_history = [EarlierStatement {
                sql: "CREATE VIEW current_view AS SELECT * FROM read_parquet('gs://private/data')"
                    .into(),
                expected: StatementExpect::Ok,
                usable: true,
            }];
            let error = relation_scope(&unsafe_history, "SELECT * FROM current_view")
                .await
                .unwrap_err();
            assert!(error.starts_with("required_view_definition_unsupported:"));
        }

        #[tokio::test]
        async fn inventory_executes_a_required_view_as_an_inline_relation_query() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("view.slt"),
                "statement ok\nCREATE TABLE source_rows (id BIGINT) AS VALUES (1), (2);\n\nstatement ok\nCREATE VIEW projected (renamed_id) AS SELECT id FROM source_rows;\n\nquery I rowsort\nSELECT renamed_id FROM projected;\n----\n1\n2\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            let output = fs::read_to_string(&report).unwrap();
            assert_eq!(counts.get("passed"), Some(&1), "{output}");
            assert_eq!(counts.get("adapter_blocked"), None, "{output}");
        }

        #[tokio::test]
        async fn inventory_min_uses_original_native_query() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("min.slt"), "statement ok\nCREATE TABLE users (value BIGINT) AS VALUES (1), (2);\n\nquery I\nSELECT MIN(value) FROM users;\n----\n1\n").unwrap();
            let counts = inventory(&root, &dir.path().join("report.jsonl"))
                .await
                .unwrap();
            assert_eq!(counts.get("passed"), Some(&1));
            assert_eq!(counts.get("adapter_blocked"), None);
            assert_eq!(counts.get("admission_rejected"), None);
        }

        // Preserve the concrete apply error until independent verification.
        // A stage label and a matching diagnostic alone are not evidence.
        type ProductErrorResult = Result<(), (&'static str, DynError)>;

        fn product_plan_error(error: DynError) -> (&'static str, DynError) {
            let detail = error.to_string();
            let stage = if detail.starts_with("ADAPTER_BLOCKED:") {
                "adapter"
            } else if detail.starts_with("ADMISSION_REJECT:") {
                "admission"
            } else {
                "runtime_create"
            };
            (stage, error)
        }

        async fn product_error_case(
            case: &AdaptedCase,
            attempts: &NativeAttempts,
        ) -> ProductErrorResult {
            use velorix_core::standing_program::StandingProgramRuntimeError as RuntimeError;
            let tables = required_slt_tables(&case.query_sql, &case.tables)
                .map_err(|error| ("adapter", DynError::from(error.reason)))?;
            if tables.is_empty() {
                let (identity, output_schema, mut runtime) =
                    plan_source_free_case(&case.query_sql, &case.setup_sql, attempts)
                        .await
                        .map_err(product_plan_error)?;
                attempts.execution();
                runtime
                    .apply_changes(
                        1,
                        EpochIdempotencyKey::new("slt-error-constant").unwrap(),
                        vec![],
                    )
                    .map_err(|error| {
                        let stage = match error {
                            RuntimeError::IntegerAbsOverflow { .. }
                            | RuntimeError::IntegerRoundOverflow { .. }
                            | RuntimeError::ScalarUtf8OffsetOverflow { .. }
                            | RuntimeError::ZeroToNegativePower => "constant_scalar_evaluation",
                            _ => "runtime_apply",
                        };
                        (stage, DynError::from(error))
                    })?;
                runtime
                    .materialized_view_page(
                        ScopedViewId {
                            tenant_id: identity.tenant_id.clone(),
                            program_id: identity.program_id.clone(),
                            view_id: output_schema.relation_id,
                        },
                        SnapshotPageRequest {
                            committed_epoch: Some(1),
                            page_token: None,
                            max_rows: None,
                        },
                    )
                    .map_err(|error| ("runtime_snapshot", DynError::from(error)))?;
                return Ok(());
            }
            let zone = session_type_zone(&case.setup_sql).map_err(|error| ("adapter", error))?;
            let decimal =
                decimal_literal_mode(&case.setup_sql).map_err(|error| ("adapter", error))?;
            let ((identity, output_schema, mut runtime), ingests) =
                table_backed_runtime_tracked(&case.query_sql, &tables, zone, decimal, attempts)
                    .await
                    .map_err(product_plan_error)?;
            attempts.execution();
            runtime
                .apply_changes(
                    1,
                    EpochIdempotencyKey::new("slt-error-epoch").unwrap(),
                    ingests,
                )
                .map_err(|error| ("runtime_apply", DynError::from(error)))?;
            runtime
                .materialized_view_page(
                    ScopedViewId {
                        tenant_id: identity.tenant_id.clone(),
                        program_id: identity.program_id.clone(),
                        view_id: output_schema.relation_id,
                    },
                    SnapshotPageRequest {
                        committed_epoch: Some(1),
                        page_token: None,
                        max_rows: None,
                    },
                )
                .map_err(|error| ("runtime_snapshot", DynError::from(error)))?;
            Ok(())
        }

        // Only a typed scalar error from application of an input-free plan
        // can take this path. Require a matching independent execution error:
        // a planning, setup, checkpoint or snapshot failure never qualifies.
        async fn verified_constant_error(
            case: &AdaptedCase,
            expected: &sqllogictest::ExpectedError,
            result: &ProductErrorResult,
        ) -> bool {
            use arrow::error::ArrowError;
            use datafusion::common::DataFusionError;
            use velorix_core::standing_program::StandingProgramRuntimeError as RuntimeError;

            let Err(("constant_scalar_evaluation", error)) = result else {
                return false;
            };
            let Some(native) = error.downcast_ref::<RuntimeError>() else {
                return false;
            };
            if matches!(expected, sqllogictest::ExpectedError::Empty)
                || !case.setup_sql.is_empty()
                || !case.tables.is_empty()
                || !safe_query(&case.query_sql)
            {
                return false;
            }
            let message = native.to_string();
            match native {
                RuntimeError::ZeroToNegativePower => {}
                RuntimeError::IntegerAbsOverflow { .. }
                | RuntimeError::IntegerRoundOverflow { .. }
                | RuntimeError::ScalarUtf8OffsetOverflow { .. }
                    if expected.is_match(&message, None) => {}
                _ => return false,
            }
            let Ok(frame) = SessionContext::new().sql(&case.query_sql).await else {
                return false;
            };
            let Err(oracle) = frame.collect().await else {
                return false;
            };
            if matches!(native, RuntimeError::ZeroToNegativePower) {
                // Only supply the SLT driver's prefix. Both the error kind and
                // the entire compute diagnostic must come from DataFusion.
                let DataFusionError::ArrowError(source, _) = &oracle else {
                    return false;
                };
                return matches!(source.as_ref(), ArrowError::ComputeError(payload)
                    if payload == &message)
                    && expected.is_match(
                        &format!("DataFusion error: {}", oracle.strip_backtrace()),
                        None,
                    );
            }
            expected.is_match(&oracle.to_string(), None)
        }

        fn admission_error_matches(expected: &sqllogictest::ExpectedError, error: &str) -> bool {
            // Only the stateless planner wraps a DataFusion diagnostic this way.
            // Match its complete payload in SLT's driver format, but report the
            // original product error, including its admission context.
            const PLANNER: &str = concat!(
                "ADMISSION_REJECT: external standing runtime error: ",
                "stateless expression planning failed: ",
            );
            match error.strip_prefix(PLANNER) {
                Some(message) => expected.is_match(&format!("DataFusion error: {message}"), None),
                None => expected.is_match(error, None),
            }
        }

        fn classify_expected_error_result(
            expected: &sqllogictest::ExpectedError,
            result: ProductErrorResult,
        ) -> (&'static str, String) {
            match result.map_err(|(stage, error)| (stage, error.to_string())) {
                Ok(()) => ("failed", "expected_error_but_runtime_succeeded".into()),
                Err(("runtime_create", error)) if error.starts_with("RUNTIME_SETUP:") => {
                    ("failed", error)
                }
                Err(("admission", error)) if admission_error_matches(expected, &error) => {
                    ("admission_rejected", error)
                }
                Err(("admission", error)) => (
                    "adapter_blocked",
                    format!(
                        "expected_error_mismatch_at_admission: expected={expected}, actual={error}"
                    ),
                ),
                Err((stage, error)) if expected.is_match(&error, None) => (
                    "adapter_blocked",
                    format!("expected_error_origin_unverified_at_{stage}: {error}"),
                ),
                Err((stage, error)) => (
                    "adapter_blocked",
                    format!(
                        "expected_error_mismatch_at_{stage}: expected={expected}, actual={error}"
                    ),
                ),
            }
        }

        #[test]
        fn parser_preserves_repeated_includes_and_conditions() {
            let dir = tempfile::tempdir().unwrap();
            fs::write(
                dir.path().join("part.slt"),
                "skipif datafusion\nquery I rowsort\nSELECT 1;\n----\n1\n",
            )
            .unwrap();
            fs::write(
                dir.path().join("root.slt"),
                "include part.slt\n\ninclude part.slt\n",
            )
            .unwrap();
            let records = sqllogictest::parse_file::<SltType>(dir.path().join("root.slt")).unwrap();
            let queries = records
                .iter()
                .filter_map(|record| match record {
                    Record::Query {
                        loc,
                        conditions,
                        sql,
                        expected,
                        ..
                    } => Some((loc, conditions, sql, expected)),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 2);
            assert_eq!(queries[0].0.file(), queries[1].0.file());
            assert_eq!(queries[0].0.line(), queries[1].0.line());
            assert_ne!(queries[0].0.to_string(), queries[1].0.to_string());
            assert_eq!(queries[0].1.len(), 1);
            assert_eq!(queries[0].2, "SELECT 1;");
            assert!(matches!(queries[0].3, QueryExpect::Results { .. }));
        }

        #[tokio::test]
        async fn inventory_fails_on_parse_error_and_keeps_the_report() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("good.slt"), "query I\nSELECT 1;\n----\n1\n").unwrap();
            fs::write(root.join("bad.slt"), "not-a-valid-directive\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let error = inventory(&root, &report).await.unwrap_err();
            assert!(error.contains("1 parse failures"), "{error}");
            let output = fs::read_to_string(report).unwrap();
            assert!(output.contains("\"root\":\"bad.slt\""));
            assert!(output.contains("\"parse_failed\":1"));
            assert!(output.contains("\"parse_success\":1"));
        }

        #[tokio::test]
        async fn inventory_reports_exact_percentile_policy_difference_as_its_own_outcome() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("percentile-policy.slt"),
                "query R\nSELECT percentile_cont(0.3) WITHIN GROUP (ORDER BY v) FROM (VALUES (10), (20), (30), (40), (50)) as t (v)\n----\n21.99999\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("oracle_numeric_policy_difference"), Some(&1));
            assert_eq!(counts.get("passed"), None);
            assert_eq!(counts.get("failed"), None);
            let query = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .find(|record| record["kind"] == "query")
                .unwrap();
            assert_eq!(query["outcome"], "oracle_numeric_policy_difference");
            assert_eq!(
                query["failure_classification"],
                "oracle_numeric_policy_difference"
            );
            assert!(query["detail"]
                .as_str()
                .unwrap()
                .contains("runtime/DataFusion mismatch"));
        }

        #[tokio::test]
        async fn inventory_refuses_to_replace_existing_report() {
            let dir = tempfile::tempdir().unwrap();
            let report = dir.path().join("report.jsonl");
            fs::write(&report, "previous evidence\n").unwrap();
            let error = inventory(dir.path(), &report).await.unwrap_err();
            assert!(error.contains("cannot create new report"), "{error}");
            assert_eq!(fs::read_to_string(report).unwrap(), "previous evidence\n");
        }

        #[test]
        fn readonly_ctes_and_subqueries_reject_side_effects() {
            for sql in [
                "WITH c AS (SELECT 1 AS n UNION ALL SELECT 2) SELECT n FROM c",
                "SELECT * FROM (SELECT 1 AS n) AS nested",
                "SELECT (SELECT 1) AS n",
                "SELECT MIN(c12) FROM aggregate_test_100 ORDER BY MIN(c12)",
                "SELECT arrow_typeof(c1), arrow_typeof(c2) FROM test LIMIT 1",
                "EXPLAIN SELECT c2, SUM(c3) AS total_sal FROM aggregate_test_100 GROUP BY c2 ORDER BY total_sal, abs(c2)",
                "select acos(0), acos(0.5), acos(1)",
                "select sqrt(4), lower('HELLO')",
                "select quantile_cont(col0, 0.75 order by col0) from values (1, 3), (2, 2), (3, 1) t(col0, col1)",
                "SELECT STRUCT(1, 2)",
                "SELECT STRUCT(1, 2)[1]",
                "SELECT current_date",
                "select now()",
                "select cast(now() as date) = current_date()",
            ] {
                assert!(readonly_statement(sql), "{sql}");
            }
            for sql in [
                "WITH c AS (DELETE FROM users RETURNING id) SELECT * FROM c",
                "SELECT * INTO copied FROM users",
                "WITH c AS (SELECT unknown_function(1)) SELECT * FROM c",
                "select format_string('Hello World %s', 'DataFusion')",
                "select acos(unknown_function(1))",
                "select random()",
                "select custom.abs(1)",
                "SELECT * FROM read_parquet('gs://private/data')",
                "SELECT 1 FOR UPDATE",
                "EXPLAIN ANALYZE SELECT unknown_function(1)",
                "SET datafusion.execution.batch_size = 7",
            ] {
                assert!(!readonly_statement(sql), "{sql}");
            }
        }

        #[test]
        fn readonly_truth_predicates_visit_children() {
            for predicate in [
                "IS TRUE",
                "IS FALSE",
                "IS NOT TRUE",
                "IS NOT FALSE",
                "IS UNKNOWN",
                "IS NOT UNKNOWN",
            ] {
                for value in ["TRUE", "flag", "sqrt(4) = 2"] {
                    let sql = format!("SELECT ({value}) {predicate} FROM users");
                    assert!(readonly_statement(&sql), "{sql}");
                }
                for value in ["random()", "unknown_function(1)", "custom.abs(1)"] {
                    let sql = format!("SELECT ({value}) {predicate} FROM users");
                    parse_one(&sql).unwrap();
                    assert!(!readonly_statement(&sql), "{sql}");
                }
                for value in ["flag", "NOT flag", "(flag = TRUE) IS FALSE"] {
                    let sql = format!("SELECT ({value}) {predicate} FROM users");
                    assert!(safe_query(&sql), "{sql}");
                }
                for value in ["random()", "unknown_function(1)", "custom.abs(1)"] {
                    let sql = format!("SELECT ({value}) {predicate} FROM users");
                    assert!(!safe_query(&sql), "{sql}");
                }
            }
        }

        #[test]
        fn readonly_expression_nodes_visit_children() {
            use datafusion::sql::sqlparser::ast::{Expr, SelectItem};

            let array_sql = "SELECT ARRAY[1, 2][1]";
            let Statement::Query(query) = parse_one(array_sql).unwrap() else {
                panic!("expected array query");
            };
            assert!(matches!(
                &query.body.as_select().unwrap().projection[0],
                SelectItem::UnnamedExpr(Expr::CompoundFieldAccess { root, .. })
                    if matches!(root.as_ref(), Expr::Array(_))
            ));
            assert!(readonly_statement(array_sql), "{array_sql}");

            for (sql, matches_node) in [
                ("SELECT STRUCT<INT, INT>(1, 2)", "struct"),
                ("SELECT OVERLAY('abcd' PLACING 'X' FROM 2 FOR 1)", "overlay"),
            ] {
                let Statement::Query(query) = parse_one(sql).unwrap() else {
                    panic!("expected query: {sql}");
                };
                let SelectItem::UnnamedExpr(expr) = &query.body.as_select().unwrap().projection[0]
                else {
                    panic!("expected expression: {sql}");
                };
                assert!(
                    matches!(
                        (matches_node, expr),
                        ("struct", Expr::Struct { .. }) | ("overlay", Expr::Overlay { .. })
                    ),
                    "unexpected AST for {sql}: {expr:?}"
                );
                assert!(readonly_statement(sql), "{sql}");
            }
            for sql in [
                "SELECT COALESCE(current_date, current_date)",
                "SELECT STRUCT(now(), 2)",
                "SELECT OVERLAY('abcd' PLACING 'x' FROM CAST(now() AS INT))",
            ] {
                assert!(readonly_statement(sql), "{sql}");
            }
            for sql in [
                "SELECT STRUCT(random(), 2)[1]",
                "SELECT STRUCT<INT, INT>(random(), 2)",
                "SELECT OVERLAY('abcd' PLACING random() FROM 2)",
                "SELECT OVERLAY('abcd' PLACING 'X' FROM unknown_function(2))",
            ] {
                assert!(!readonly_statement(sql), "{sql}");
            }

            let substring_sql = "SELECT substr('alphabet', -3)";
            let Statement::Query(query) = parse_one(substring_sql).unwrap() else {
                panic!("expected substring query");
            };
            assert!(matches!(
                &query.body.as_select().unwrap().projection[0],
                SelectItem::UnnamedExpr(Expr::Substring {
                    shorthand: true,
                    ..
                })
            ));
            assert!(readonly_statement(substring_sql), "{substring_sql}");

            let distinct_sql = "SELECT 'alpha' IS DISTINCT FROM 'beta'";
            let Statement::Query(query) = parse_one(distinct_sql).unwrap() else {
                panic!("expected distinctness query");
            };
            assert!(matches!(
                &query.body.as_select().unwrap().projection[0],
                SelectItem::UnnamedExpr(Expr::IsDistinctFrom(_, _))
            ));
            assert!(readonly_statement(distinct_sql), "{distinct_sql}");

            let between_sql = "EXPLAIN SELECT c3 FROM t WHERE c3 BETWEEN 10 AND 20";
            let Statement::Explain { statement, .. } = parse_one(between_sql).unwrap() else {
                panic!("expected explain statement");
            };
            let Statement::Query(query) = statement.as_ref() else {
                panic!("expected explained query");
            };
            assert!(matches!(
                &query.body.as_select().unwrap().selection,
                Some(Expr::Between { .. })
            ));
            assert!(readonly_statement(between_sql), "{between_sql}");

            for sql in [
                "SELECT ARRAY[unknown_function(1), 2][1]",
                "SELECT substr(random(), -3)",
                "SELECT 'alpha' IS DISTINCT FROM unknown_function('beta')",
                "SELECT 'alpha' IS NOT DISTINCT FROM custom.abs(1)",
                "EXPLAIN SELECT c3 FROM t WHERE c3 BETWEEN random() AND 20",
                "EXPLAIN SELECT c3 FROM t WHERE c3 BETWEEN 10 AND unknown_function(20)",
                "SELECT ARRAY[random()][1]",
                "COPY users TO '/tmp/users.csv'",
            ] {
                parse_one(sql).unwrap();
                assert!(!readonly_statement(sql), "{sql}");
            }
        }

        #[test]
        fn readonly_structural_sql_nodes_use_pinned_ast_and_visit_children() {
            use datafusion::sql::sqlparser::ast::{Expr, GroupByExpr, SelectItem};

            let cube_sql = "SELECT c1, c2, AVG(c3) FROM aggregate_test_100 GROUP BY CUBE (c1, c2) ORDER BY c1, c2";
            let Statement::Query(cube_query) = parse_one(cube_sql).unwrap() else {
                panic!("expected query");
            };
            let cube_select = cube_query.body.as_select().unwrap();
            assert!(matches!(
                &cube_select.group_by,
                GroupByExpr::Expressions(exprs, _)
                    if matches!(exprs.as_slice(), [Expr::Cube(_)])
            ));
            assert!(readonly_statement(cube_sql), "{cube_sql}");

            for (sql, expected) in [
                ("SELECT c1 FROM t GROUP BY ROLLUP(c1, c2)", "rollup"),
                (
                    "SELECT c1 FROM t GROUP BY GROUPING SETS ((c1), (c2))",
                    "grouping sets",
                ),
            ] {
                let Statement::Query(query) = parse_one(sql).unwrap() else {
                    panic!("expected query for {expected}");
                };
                assert!(matches!(
                    &query.body.as_select().unwrap().group_by,
                    GroupByExpr::Expressions(exprs, _)
                        if matches!(
                            (expected, exprs.as_slice()),
                            ("rollup", [Expr::Rollup(_)]) | ("grouping sets", [Expr::GroupingSets(_)])
                        )
                ));
                assert!(readonly_statement(sql), "{sql}");
            }

            let interval_sql = "SELECT\n ts,\n COUNT(*) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND INTERVAL '2 DAY' FOLLOWING) AS cnt1,\n COUNT(*) OVER (ORDER BY ts RANGE BETWEEN '0 DAY' PRECEDING AND '0' DAY FOLLOWING) as cnt2,\n COUNT(*) OVER (ORDER BY ts RANGE BETWEEN '5' SECOND PRECEDING AND CURRENT ROW) as cnt3\n FROM t\n ORDER BY ts";
            let Statement::Query(interval_query) = parse_one(interval_sql).unwrap() else {
                panic!("expected query");
            };
            let interval_text = interval_query.to_string();
            assert!(
                interval_text.contains("INTERVAL '1' DAY"),
                "{interval_text}"
            );
            assert!(readonly_statement(interval_sql), "{interval_sql}");

            let extract_sql =
                "SELECT EXTRACT(\"'''year'''\" FROM  timestamp '2020-09-08T12:00:00+00:00')";
            let Statement::Query(extract_query) = parse_one(extract_sql).unwrap() else {
                panic!("expected query");
            };
            assert!(matches!(
                &extract_query.body.as_select().unwrap().projection[0],
                SelectItem::UnnamedExpr(Expr::Extract { .. })
            ));
            assert!(readonly_statement(extract_sql), "{extract_sql}");

            for sql in [
                "SELECT 'abc' LIKE 'a%'",
                "SELECT 'Abc' ILIKE 'a%'",
                "SELECT 'abc' SIMILAR TO 'a%'",
                "SELECT 'abc' NOT LIKE 'x%' ESCAPE '!'",
            ] {
                let Statement::Query(query) = parse_one(sql).unwrap() else {
                    panic!("expected query");
                };
                assert!(matches!(
                    &query.body.as_select().unwrap().projection[0],
                    SelectItem::UnnamedExpr(
                        Expr::Like { .. } | Expr::ILike { .. } | Expr::SimilarTo { .. }
                    )
                ));
                assert!(readonly_statement(sql), "{sql}");
            }

            for sql in [
                "SELECT c1 FROM t GROUP BY CUBE(unknown_function(c1), c2)",
                "SELECT c1 FROM t GROUP BY ROLLUP(random(), c2)",
                "SELECT c1 FROM t GROUP BY GROUPING SETS ((schema.unknown_function(c1)), (c2))",
                "SELECT 'abc' LIKE unknown_function('a%')",
                "SELECT 'abc' ILIKE random()",
                "SELECT 'abc' SIMILAR TO schema.unknown_function('a%')",
                "SELECT EXTRACT(YEAR FROM unknown_function(ts)) FROM t",
                "SELECT EXTRACT(YEAR FROM schema.unknown_function(ts)) FROM t",
                "SELECT COUNT(*) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW), random() FROM t",
            ] {
                parse_one(sql).unwrap();
                assert!(!readonly_statement(sql), "{sql}");
            }
        }

        #[test]
        fn session_mutation_classifier_ignores_unsupported_read_only_shapes() {
            for sql in [
                "SELECT unknown_function(1)",
                "SELECT 1 << 2",
                "SELECT * FROM read_csv('missing.csv')",
                "SELECT 1 SETTINGS max_threads = 2",
                "TABLE users",
                "EXPLAIN ANALYZE SELECT 1",
                "SELECT (",
            ] {
                assert!(session_mutation_reason(sql).is_none(), "{sql}");
            }
        }

        #[test]
        fn session_mutation_classifier_skips_visitor_for_deep_read_only_or_chain() {
            let sql = format!("SELECT 1 WHERE {}", vec!["1 = 1"; 4096].join(" OR "));
            assert!(session_mutation_reason(&sql).is_none());
        }

        #[test]
        fn session_mutation_classifier_finds_known_stateful_functions_only() {
            for sql in [
                "SELECT nextval('seq')",
                "SELECT currval('seq')",
                "SELECT setval('seq', 2)",
                "SELECT set_config('timezone', 'UTC', true)",
                "EXPLAIN ANALYZE SELECT nextval('seq')",
                "EXPLAIN ANALYZE SELECT set_config('timezone', 'UTC', true)",
            ] {
                assert!(session_mutation_reason(sql).is_some(), "{sql}");
            }
            for sql in ["SELECT random()", "SELECT unknown_function(1)"] {
                // This mutation check is intentionally narrow; an unknown user function still
                // needs independent admission and oracle evidence before claiming SQL support.
                assert!(session_mutation_reason(sql).is_none(), "{sql}");
            }
        }

        #[test]
        fn expected_error_session_setting_taints_if_config_changed() {
            let expected = StatementExpect::Error(sqllogictest::parser::ExpectedError::Empty);
            assert_eq!(
                session_setting_replay_outcome(
                    &expected,
                    Err("expected failure".into()),
                    false,
                    "SET datafusion.execution.batch_size = 7",
                )
                .unwrap(),
                (false, true)
            );
            assert_eq!(
                session_setting_replay_outcome(
                    &expected,
                    Err("expected failure".into()),
                    true,
                    "SET datafusion.execution.batch_size = 7",
                )
                .unwrap(),
                (false, false)
            );
        }

        #[test]
        fn successful_zero_count_session_setting_is_replayable() {
            assert_eq!(
                session_setting_replay_outcome(
                    &StatementExpect::Count(0),
                    Ok(()),
                    true,
                    "SET datafusion.execution.batch_size = 7",
                )
                .unwrap(),
                (true, true)
            );
        }

        #[test]
        fn session_mutation_classifier_finds_writes_and_session_state() {
            for sql in [
                "INSERT INTO users VALUES (1)",
                "UPDATE users SET id = 1",
                "DELETE FROM users",
                "MERGE INTO users USING other ON users.id = other.id WHEN MATCHED THEN DELETE",
                "TRUNCATE TABLE users",
                "CREATE TABLE users (id INT)",
                "ALTER TABLE users ADD COLUMN name TEXT",
                "DROP TABLE users",
                "SELECT 1 INTO copied",
                "WITH c AS (DELETE FROM users RETURNING id) SELECT * FROM c",
                "EXPLAIN ANALYZE DELETE FROM users",
                "SET timezone = 'UTC'",
                "USE other_schema",
                "BEGIN",
                "COMMIT",
                "ROLLBACK",
                "SAVEPOINT checkpoint",
                "RELEASE SAVEPOINT checkpoint",
                "LOCK TABLE users IN EXCLUSIVE MODE",
                "SELECT * FROM users FOR SHARE",
                "SELECT * FROM users FOR UPDATE",
                "RENAME TABLE users TO archived_users",
            ] {
                assert!(session_mutation_reason(sql).is_some(), "{sql}");
            }
        }

        #[test]
        fn readonly_in_list_and_array_sort_require_registered_immutable_functions() {
            use datafusion::logical_expr::Volatility;

            let state = SessionContext::new().state();
            assert_eq!(
                state
                    .scalar_functions()
                    .get("array_sort")
                    .expect("nested_expressions registers array_sort")
                    .signature()
                    .volatility,
                Volatility::Immutable
            );
            assert_eq!(
                state
                    .aggregate_functions()
                    .get("any_value")
                    .expect("default aggregate registry includes any_value")
                    .signature()
                    .volatility,
                Volatility::Immutable
            );

            let original = "SELECT\n  COUNT(DISTINCT x) as distinct_count,\n  array_sort(ARRAY_AGG(y IGNORE NULLS)) as y_agg\nFROM (VALUES\n  (1, 10),\n  (1, 20),\n  (2, 30),\n  (3, NULL),\n  (3, 40),\n  (NULL, 50)\n) AS t(x, y)";
            assert!(readonly_statement(original), "{original}");
            assert!(readonly_statement(
                "SELECT any_value(x) FROM users WHERE x IN (1, 2)"
            ));
            for sql in [
                "SELECT any_value(x) FROM users WHERE x IN (unknown_function(1))",
                "SELECT any_value(x) FROM users WHERE x IN (random())",
                "SELECT array_sort(ARRAY_AGG(unknown_function(y))) FROM users",
                "SELECT array_sort(ARRAY_AGG(random())) FROM users",
            ] {
                assert!(!readonly_statement(sql), "{sql}");
            }
        }

        #[tokio::test]
        async fn unsupported_original_array_sort_query_reaches_admission_without_taint() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            let original = "SELECT\n  COUNT(DISTINCT x) as distinct_count,\n  array_sort(ARRAY_AGG(y IGNORE NULLS)) as y_agg\nFROM (VALUES\n  (1, 10),\n  (1, 20),\n  (2, 30),\n  (3, NULL),\n  (3, 40),\n  (NULL, 50)\n) AS t(x, y)";
            fs::write(
                root.join("scope.slt"),
                format!("statement ok\nCREATE TABLE users AS VALUES (1), (2);\n\nquery I?\n{original}\n----\n3 [10, 20, 30, 40, 50]\n\nquery I\nSELECT COUNT(*) FROM users;\n----\n2\n"),
            )
            .unwrap();

            let report = dir.path().join("report.jsonl");
            inventory(&root, &report).await.unwrap();
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();

            assert_eq!(queries.len(), 2);
            assert_eq!(queries[0]["sql"], original);
            let expected = queries[0]["expected"].as_str().unwrap();
            assert!(expected.contains("SltType('I')"), "{expected}");
            assert!(expected.contains("SltType('?')"), "{expected}");
            assert_eq!(queries[0]["outcome"], "admission_rejected");
            assert_eq!(queries[0]["native_admission_attempted"], true);
            assert_eq!(queries[0]["native_query_execution_attempted"], false);
            assert_eq!(queries[1]["sql"], "SELECT COUNT(*) FROM users;");
            assert_eq!(queries[1]["outcome"], "isolated_pass");
            assert_eq!(queries[1]["prior_setup_unverified"].as_bool(), Some(false));
            assert!(queries[1]["prior_setup_taint"].is_null());
            assert!(queries[1].get("first_session_taint").is_none());
        }

        #[test]
        fn readonly_ceil_and_floor_use_pinned_parser_ast_and_visit_children() {
            let sql = "select ceil(1.6), floor(1.6)";
            let Statement::Query(query) = parse_one(sql).unwrap() else {
                panic!("expected query");
            };
            let select = query.body.as_select().unwrap();
            assert!(matches!(
                &select.projection[0],
                SelectItem::UnnamedExpr(Expr::Ceil { .. })
            ));
            assert!(matches!(
                &select.projection[1],
                SelectItem::UnnamedExpr(Expr::Floor { .. })
            ));
            assert!(readonly_statement(sql), "{sql}");

            for sql in [
                "SELECT CEIL(unknown_function(1))",
                "SELECT FLOOR(custom.abs(1))",
                "SELECT CEIL(random())",
                "EXPLAIN ANALYZE SELECT CEIL(1.6)",
            ] {
                parse_one(sql).unwrap();
                assert!(!readonly_statement(sql), "{sql}");
            }
            let stable = "SELECT FLOOR(now())";
            parse_one(stable).unwrap();
            assert!(readonly_statement(stable), "{stable}");
        }

        #[tokio::test]
        async fn original_ceil_query_verifies_unused_table_before_followup() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("scope.slt"),
                "statement ok\nCREATE TABLE users AS VALUES(1);\n\nquery RRR rowsort\nselect ceil(1.6), ceil(1.5), ceil(1.4);\n----\n2 2 2\n\nquery I\nSELECT * FROM users;\n----\n1\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            inventory(&root, &report).await.unwrap();
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();

            assert_eq!(queries.len(), 2);
            assert_eq!(queries[0]["sql"], "select ceil(1.6), ceil(1.5), ceil(1.4);");
            assert_eq!(queries[0]["outcome"], "passed");
            assert_eq!(queries[0]["selection_path"], "verified_simple_prefix");
            assert!(queries[0]["prior_setup_taint"].is_null());
            assert_eq!(queries[1]["sql"], "SELECT * FROM users;");
            assert_eq!(queries[1]["outcome"], "passed");
            assert_eq!(queries[1]["prior_query_unverified"], false);
            assert_ne!(queries[1]["detail"], "unreplayed_session_state");
            assert!(queries[1].get("first_session_taint").is_none());
        }

        #[test]
        fn readonly_compound_access_checks_base_indices_and_fields() {
            let sql = "EXPLAIN SELECT a, ARRAY_AGG(c ORDER BY c)[1] as result\n                        FROM multiple_ordered_table\n                        GROUP BY a;";
            let Statement::Explain { statement, .. } = parse_one(sql).unwrap() else {
                panic!("expected EXPLAIN");
            };
            let Statement::Query(query) = *statement else {
                panic!("expected inner query");
            };
            assert!(matches!(
                &query.body.as_select().unwrap().projection[1],
                SelectItem::ExprWithAlias {
                    expr: Expr::CompoundFieldAccess { .. },
                    ..
                }
            ));
            for sql in [
                sql,
                "SELECT ARRAY_AGG(c ORDER BY c)[1] FROM users",
                "EXPLAIN SELECT payload[abs(-1) + 1].field FROM users",
                "SELECT payload[1:3:1][1].field FROM users",
                "EXPLAIN SELECT payload[now()] FROM users",
            ] {
                parse_one(sql).unwrap();
                assert!(readonly_statement(sql), "{sql}");
            }
            for sql in [
                "EXPLAIN SELECT unknown_function(c)[1] FROM users",
                "EXPLAIN SELECT ARRAY_AGG(unknown_function(c))[1] FROM users",
                "EXPLAIN SELECT payload[unknown_function(1)] FROM users",
                "EXPLAIN SELECT payload[random()] FROM users",
                "EXPLAIN SELECT payload[1].unknown_function(1) FROM users",
                "EXPLAIN SELECT payload[1].random() FROM users",
                "EXPLAIN SELECT payload[unknown_function(1):3] FROM users",
                "EXPLAIN SELECT payload[1:unknown_function(3)] FROM users",
                "EXPLAIN SELECT payload[1:3:unknown_function(1)] FROM users",
                "EXPLAIN ANALYZE SELECT ARRAY_AGG(c)[1] FROM users",
                "EXPLAIN INSERT INTO users VALUES (1)",
                "EXPLAIN SELECT payload[1] INTO copied FROM users",
                "EXPLAIN WITH c AS (DELETE FROM users RETURNING id) SELECT * FROM c",
            ] {
                parse_one(sql).unwrap();
                assert!(!readonly_statement(sql), "{sql}");
            }
        }

        #[tokio::test]
        async fn original_array_agg_explain_leaves_followups_isolated() {
            for sql in [
                "EXPLAIN SELECT a, ARRAY_AGG(c ORDER BY c)[1] as result\n                        FROM multiple_ordered_table\n                        GROUP BY a;",
                "EXPLAIN SELECT a, ARRAY_AGG(c ORDER BY c)[unknown_function(1)] as result FROM multiple_ordered_table GROUP BY a;",
            ] {
                let dir = tempfile::tempdir().unwrap();
                let root = dir.path().join("suite");
                fs::create_dir(&root).unwrap();
                fs::write(
                    root.join("scope.slt"),
                    format!("statement ok\nCREATE TABLE users AS VALUES(1);\n\nquery TT\n{sql}\n----\nunsupported plan\n\nquery I\nSELECT * FROM users;\n----\n1\n"),
                )
                .unwrap();
                let report = dir.path().join("report.jsonl");
                inventory(&root, &report).await.unwrap();
                let output = fs::read_to_string(report).unwrap();
                let queries = output
                    .lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                    .filter(|record| record["kind"] == "query")
                    .collect::<Vec<_>>();
                assert_eq!(queries.len(), 2);
                assert_eq!(queries[0]["sql"], sql);
                assert_eq!(queries[0]["outcome"], "adapter_blocked");
                assert!(queries[0]["detail"]
                    .as_str()
                    .is_some_and(|detail| detail.starts_with("query_outside_safe_local_subset:")));
                assert_eq!(queries[1]["sql"], "SELECT * FROM users;");
                assert_eq!(queries[1]["outcome"], "isolated_pass");
                assert_ne!(queries[1]["detail"], "unreplayed_session_state");
                assert!(queries[1].get("first_session_taint").is_none());
            }
        }

        #[tokio::test]
        async fn planning_a_write_does_not_apply_it_or_authorize_execution() {
            for sql in [
                "EXPLAIN DELETE FROM users",
                "EXPLAIN INSERT INTO users VALUES (3,4)",
                "EXPLAIN SELECT nextval('seq')",
            ] {
                assert!(!readonly_statement(sql), "{sql}");
                assert!(session_mutation_reason(sql).is_none(), "{sql}");
            }
            assert!(
                session_mutation_reason("EXPLAIN ANALYZE INSERT INTO users VALUES (3,4)").is_some()
            );
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("scope.slt"),"statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery TT\nEXPLAIN INSERT INTO users VALUES (3,4);\n----\nplan not_executed\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            assert_eq!(counts.get("isolated_pass"), Some(&1));
        }

        #[tokio::test]
        async fn metadata_queries_are_unverified_but_do_not_mutate_the_session() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("scope.slt"),"statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery TT\nSHOW datafusion.execution.batch_size;\n----\ndatafusion.execution.batch_size 1\n\nquery T\nDESCRIBE users;\n----\nunknown\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("adapter_blocked"), Some(&2));
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            assert!(!fs::read_to_string(report)
                .unwrap()
                .contains("unreplayed_session_state"));
        }
        #[tokio::test]
        async fn prior_readonly_cte_leaves_later_query_isolated() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("scope.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery I\nWITH c AS (SELECT 1 AS n UNION ALL SELECT 2) SELECT n FROM c;\n----\n1\n2\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 2);
            assert_eq!(counts.get("admission_rejected"), Some(&1));
            assert_eq!(counts.get("adapter_blocked"), None);
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            assert_eq!(counts.get("passed"), None);
            assert_eq!(queries[0]["outcome"], "admission_rejected");
            assert_eq!(queries[0]["native_admission_attempted"], true);
            assert_eq!(queries[0]["native_query_execution_attempted"], false);
            assert!(queries[0].get("first_session_taint").is_none());
            assert_eq!(queries[1]["outcome"], "isolated_pass");
            assert_eq!(queries[1]["prior_setup_unverified"].as_bool(), Some(false));
            assert!(queries[1]["prior_setup_taint"].is_null());
            assert!(queries[1].get("first_session_taint").is_none());
        }

        #[test]
        fn readonly_concat_visits_both_operands() {
            assert!(readonly_statement("SELECT 'a' || 'b'"));
            assert!(!readonly_statement("SELECT unknown_function(1) || 'b'"));
            assert!(!readonly_statement("SELECT 'a' || unknown_function(1)"));
            assert!(!readonly_statement(
                "SELECT 'a' || CAST(random() AS VARCHAR)"
            ));
            assert!(readonly_statement("SELECT 1 << 2"));
        }

        #[tokio::test]
        async fn concat_matches_native_and_first_taint_explains_rejection() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("concat.slt"),
                "query T\nSELECT 'a' || 'b';\n----\nab\n",
            )
            .unwrap();
            fs::write(root.join("isolated.slt"), "query R\nSELECT cot(1);\n----\n0.6420926159343306\n\nquery I\nSELECT 1;\n----\n1\n").unwrap();
            fs::write(
                root.join("shift.slt"),
                "query I\nSELECT 1 << 2;\n----\n4\n\nquery I\nSELECT 1;\n----\n1\n",
            )
            .unwrap();
            fs::write(root.join("unknown.slt"), "query T\nSELECT 'a' || unknown_function(1);\n----\na\n\nquery I\nSELECT 1;\n----\n1\n").unwrap();
            let marker = "diagnostic_marker_".repeat(200);
            fs::write(root.join("bounded.slt"), format!("query T\nSELECT * FROM read_csv('{marker}');\n----\nx\n\nquery I\nSELECT 1;\n----\n1\n")).unwrap();
            fs::write(
                root.join("bad.slt"),
                "query I\nSELECT ( ;\n----\n1\n\nquery I\nSELECT 1;\n----\n1\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            inventory(&root, &report).await.unwrap();
            let rows = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "query")
                .collect::<Vec<_>>();
            let concat = rows.iter().find(|row| row["root"] == "concat.slt").unwrap();
            assert_eq!(concat["outcome"], "passed");
            let isolated = rows
                .iter()
                .find(|row| row["root"] == "isolated.slt" && row["sql"] == "SELECT 1;")
                .unwrap();
            assert_eq!(isolated["outcome"], "isolated_pass");
            let bounded = rows
                .iter()
                .find(|row| row["root"] == "bounded.slt" && row["sql"] == "SELECT 1;")
                .unwrap();
            assert_ne!(bounded["detail"], "unreplayed_session_state");
            assert!(bounded.get("first_session_taint").is_none());
            for root in ["shift.slt", "unknown.slt", "bad.slt"] {
                let later = rows
                    .iter()
                    .find(|row| row["root"] == root && row["sql"] == "SELECT 1;")
                    .unwrap();
                assert_ne!(later["detail"], "unreplayed_session_state");
                assert!(later.get("first_session_taint").is_none());
            }
        }

        #[tokio::test]
        async fn unsupported_readonly_query_does_not_taint_registered_table_followup() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("scope.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery T\nSELECT OVERLAY('abcd' PLACING 'X' FROM 2 FOR 1);\n----\naXcd\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            assert_eq!(counts.get("passed"), None);
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .filter(|line| line.contains("\"kind\":\"query\""))
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 2);
            assert!(matches!(
                queries[0]["outcome"].as_str(),
                Some("adapter_blocked" | "admission_rejected")
            ));
            assert_eq!(queries[1]["outcome"], "isolated_pass");
            assert_eq!(
                queries[1]["source_preparation_scope"],
                "registered_relations_from_query_dependencies"
            );
            assert!(queries[1].get("first_session_taint").is_none());
        }

        #[tokio::test]
        async fn prior_builtin_and_unknown_function_queries_are_isolated_without_taint() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("scope.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery R\nselect cot(1);\n----\n0.6420926159343306\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n\nquery R\nselect unknown_function(0);\n----\n0\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("isolated_pass"), Some(&2));
            assert_eq!(counts.get("passed"), None);
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            assert_eq!(counts.get("admission_rejected"), Some(&1));
            let output = fs::read_to_string(report).unwrap();
            let queries = output
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 4);
            assert_eq!(queries[0]["sql"], "select cot(1);");
            assert_eq!(queries[0]["outcome"], "admission_rejected");
            assert_eq!(queries[1]["outcome"], "isolated_pass");
            assert_eq!(queries[2]["outcome"], "adapter_blocked");
            assert!(queries[2]["detail"]
                .as_str()
                .is_some_and(|detail| detail.starts_with("query_outside_safe_local_subset:")));
            assert_eq!(queries[3]["outcome"], "isolated_pass");
            assert_ne!(queries[3]["detail"], "unreplayed_session_state");
            assert!(queries[3].get("first_session_taint").is_none());
        }

        #[tokio::test]
        async fn explain_analyze_of_readonly_select_does_not_taint_followup() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("plain.slt"),
                "statement ok\nCREATE TABLE users AS VALUES(1);\n\nquery I\nEXPLAIN SELECT 1;\n----\n1\n\nquery I\nSELECT * FROM users;\n----\n1\n",
            )
            .unwrap();
            fs::write(
                root.join("analyze.slt"),
                "statement ok\nCREATE TABLE users AS VALUES(1);\n\nquery I\nEXPLAIN ANALYZE SELECT 1;\n----\n1\n\nquery I\nSELECT * FROM users;\n----\n1\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            inventory(&root, &report).await.unwrap();
            let output = fs::read_to_string(report).unwrap();
            let records = output
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            let plain_followup = records
                .iter()
                .find(|record| {
                    record["root"] == "plain.slt" && record["sql"] == "SELECT * FROM users;"
                })
                .unwrap();
            assert_ne!(plain_followup["detail"], "unreplayed_session_state");
            assert!(plain_followup.get("first_session_taint").is_none());
            let analyze_followup = records
                .iter()
                .find(|record| {
                    record["root"] == "analyze.slt" && record["sql"] == "SELECT * FROM users;"
                })
                .unwrap();
            assert_ne!(analyze_followup["detail"], "unreplayed_session_state");
            assert!(analyze_followup.get("first_session_taint").is_none());
            let analyze = records
                .iter()
                .find(|record| {
                    record["root"] == "analyze.slt" && record["sql"] == "EXPLAIN ANALYZE SELECT 1;"
                })
                .unwrap();
            assert_eq!(analyze["index"], 1);
            assert_eq!(analyze["line"], 4);
            assert!(analyze["first_session_taint"].is_null());
        }

        #[tokio::test]
        async fn official_rowsort_compares_multi_column_rows_as_a_bag() {
            let record = sqllogictest::parse::<SltType>(
                "query IT rowsort\nSELECT n, label FROM items\n----\n1 x\n2 y\n2 y\n",
            )
            .unwrap()
            .into_iter()
            .find(|record| matches!(record, Record::Query { .. }))
            .unwrap();
            let actual = vec![
                vec!["2".into(), "y".into()],
                vec!["1".into(), "x".into()],
                vec!["2".into(), "y".into()],
            ];
            assert!(official_rows_match(
                &record,
                actual.clone(),
                SortMode::RowSort,
                ResultMode::RowWise,
                0,
            )
            .await
            .unwrap());
            assert!(!official_rows_match(
                &record,
                vec![vec!["3".into(), "z".into()]],
                SortMode::RowSort,
                ResultMode::RowWise,
                0,
            )
            .await
            .unwrap());
        }

        #[tokio::test]
        async fn taint_diagnostics_keep_first_cause_and_ignore_skipped_or_halted_records() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("first-cause.slt"),
                "query I\nDELETE FROM users;\n----\n0\n\nquery I\nDELETE FROM users;\n----\n0\n\nquery I\nSELECT 3;\n----\n3\n",
            )
            .unwrap();
            fs::write(
                root.join("skipped.slt"),
                "skipif Datafusion\nsystem ok\necho skipped\n\nquery I\nSELECT 1;\n----\n1\n",
            )
            .unwrap();
            fs::write(
                root.join("halted.slt"),
                "halt\nsystem ok\necho halted\n\nquery I\nSELECT 1;\n----\n1\n",
            )
            .unwrap();

            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("parse_failed"), Some(&0));
            assert_eq!(counts.get("parse_success"), Some(&3));
            assert_eq!(counts.get("queries"), Some(&5));
            assert_eq!(counts.get("adapter_blocked"), Some(&3));
            assert_eq!(counts.get("passed"), Some(&1));
            assert_eq!(counts.get("not_run"), Some(&1));

            let records = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            let unsafe_queries = records
                .iter()
                .filter(|record| record["root"] == "first-cause.slt")
                .collect::<Vec<_>>();
            assert_eq!(unsafe_queries.len(), 3);
            assert_eq!(unsafe_queries[0]["sql"], "DELETE FROM users;");
            assert_eq!(unsafe_queries[0]["index"], 0);
            assert_eq!(unsafe_queries[0]["line"], 1);
            assert_eq!(unsafe_queries[0]["outcome"], "adapter_blocked");
            assert!(unsafe_queries[0]["detail"]
                .as_str()
                .is_some_and(|detail| detail.starts_with("query_outside_safe_local_subset:")));
            for blocked in &unsafe_queries[1..] {
                assert_eq!(blocked["outcome"], "adapter_blocked");
                assert_eq!(blocked["detail"], "unreplayed_session_state");
                assert_eq!(blocked["first_session_taint"]["record_index"], 0);
                assert_eq!(blocked["first_session_taint"]["kind"], "unsafe_query");
                assert!(blocked["first_session_taint"]["location"]["source"]
                    .as_str()
                    .unwrap()
                    .ends_with("first-cause.slt"));
                assert_eq!(blocked["first_session_taint"]["location"]["line"], 1);
                assert_eq!(
                    blocked["first_session_taint"]["location"]["source"],
                    unsafe_queries[0]["source"]
                );
            }
            let skipped_query = records
                .iter()
                .find(|record| record["root"] == "skipped.slt")
                .unwrap();
            assert_eq!(skipped_query["sql"], "SELECT 1;");
            assert_eq!(skipped_query["outcome"], "passed");
            assert!(skipped_query.get("first_session_taint").is_none());
            let halted_query = records
                .iter()
                .find(|record| record["root"] == "halted.slt")
                .unwrap();
            assert_eq!(halted_query["outcome"], "not_run");
            assert_eq!(halted_query["detail"], "halt");
            assert!(halted_query.get("first_session_taint").is_none());
        }

        #[tokio::test]
        async fn source_free_scope_preserves_prior_setup_taint() {
            let (tables, oracle, taint, _) = relation_scope(&[], "SELECT 1").await.unwrap();
            assert!(tables.is_empty() && oracle.is_empty() && taint.is_none());
            let derived = "SELECT * FROM (VALUES (1), (2)) AS v(n)";
            let (tables, oracle, taint, _) = relation_scope(&[], derived).await.unwrap();
            assert!(tables.is_empty() && oracle.is_empty() && taint.is_none());
            assert!(
                relation_scope(&[], "SELECT * FROM (VALUES (1)) v(n) JOIN missing ON true")
                    .await
                    .is_err()
            );
            let history = vec![EarlierStatement {
                sql: "CREATE TABLE unrelated AS VALUES (99)".into(),
                expected: StatementExpect::Ok,
                usable: true,
            }];
            let (tables, _, taint, _) = relation_scope(&history, "SELECT 1").await.unwrap();
            assert!(tables.is_empty());
            assert_eq!(taint.unwrap().reason, "unrelated_create");
            let original = "SELECT quantile_cont(col0, 0.75 ORDER BY col0) FROM VALUES (1, 3), (2, 2), (3, 1) t(col0, col1)";
            let (tables, _, taint, _) = relation_scope(&history, original).await.unwrap();
            assert!(tables.is_empty());
            let taint = taint.unwrap();
            assert_eq!(taint.statement_index, 0);
            assert_eq!(taint.reason, "unrelated_create");
            assert_eq!(taint.sql, history[0].sql);
            assert!(relation_scope(&[], "SELECT * FROM missing").await.is_err());
            assert!(!safe_query("SELECT random()"));
        }

        #[tokio::test]
        async fn prior_function_registration_cannot_be_scoped_away() {
            let history = vec![EarlierStatement {
                sql: "CREATE FUNCTION abs(x BIGINT) RETURNS BIGINT RETURN x".into(),
                expected: StatementExpect::Ok,
                usable: true,
            }];
            assert!(relation_scope(&history, "SELECT * FROM users")
                .await
                .is_err());
        }

        #[tokio::test]
        async fn relation_scope_keeps_first_readonly_prerequisite_taint() {
            let history = ["SELECT 1", "CREATE TABLE users AS VALUES (1)"]
                .into_iter()
                .map(|sql| EarlierStatement {
                    sql: sql.into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                })
                .collect::<Vec<_>>();
            let (_, _, taint, _) = relation_scope(&history, "SELECT * FROM users")
                .await
                .unwrap();
            let taint = taint.unwrap();
            assert_eq!(taint.statement_index, 0);
            assert_eq!(taint.sql, "SELECT 1");
            assert_eq!(taint.reason, "preceding_readonly_query");
        }

        #[tokio::test]
        async fn relation_scope_collects_join_sources_and_only_replays_required_tables() {
            let history = [
                "CREATE TABLE left_rows (id BIGINT, label TEXT) AS VALUES (1, 'a'), (1, NULL)",
                "CREATE TABLE unrelated AS VALUES (99)",
                "CREATE TABLE right_rows (id BIGINT, tag TEXT) AS VALUES (1, 'x'), (1, 'x')",
                "INSERT INTO left_rows VALUES (2, 'b')",
            ]
            .into_iter()
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            })
            .collect::<Vec<_>>();
            let (setup, oracle, first_taint, _) = relation_scope(
                &history,
                "SELECT l.id, l.label, r.tag FROM left_rows AS l INNER JOIN right_rows r ON l.id = r.id",
            )
            .await
            .unwrap();
            assert_eq!(setup.len(), 3);
            assert_eq!(oracle, setup);
            assert!(!setup.iter().any(|sql| sql.contains("unrelated")));
            let taint = first_taint.unwrap();
            assert_eq!(taint.statement_index, 1);
            assert_eq!(taint.sql, "CREATE TABLE unrelated AS VALUES (99)");
            assert_eq!(taint.reason, "unrelated_create");
        }

        #[tokio::test]
        async fn relation_scope_replays_all_union_branches() {
            let history = [
                "CREATE TABLE input_b (lo BIGINT) AS VALUES (1), (NULL)",
                "CREATE TABLE ignored (lo BIGINT) AS VALUES (9)",
                "CREATE TABLE input_a (lo BIGINT) AS VALUES (1), (1), (NULL)",
            ]
            .into_iter()
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            })
            .collect::<Vec<_>>();
            let (setup, oracle, first_taint, _) = relation_scope(
                &history,
                "SELECT lo FROM input_a UNION ALL SELECT lo FROM input_b",
            )
            .await
            .unwrap();
            assert_eq!(setup.len(), 2);
            assert_eq!(setup, oracle);
            assert!(setup[0].contains("input_b") && setup[1].contains("input_a"));
            let taint = first_taint.unwrap();
            assert_eq!(taint.statement_index, 1);
            assert_eq!(taint.sql, "CREATE TABLE ignored (lo BIGINT) AS VALUES (9)");
            assert_eq!(taint.reason, "unrelated_create");
        }

        #[tokio::test]
        async fn relation_scope_keeps_unsupported_shapes_fail_closed() {
            let history = ["CREATE TABLE users AS VALUES (1)"]
                .into_iter()
                .map(|sql| EarlierStatement {
                    sql: sql.into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                })
                .collect::<Vec<_>>();
            for query in [
                "SELECT * FROM schema.users",
                "SELECT * FROM read_parquet('file.parquet')",
            ] {
                assert!(relation_scope(&history, query).await.is_err(), "{query}");
            }

            for sql in [
                "DROP TABLE schema.users",
                "DROP TABLE users CASCADE",
                "DROP TABLE users RESTRICT",
                "DROP TABLE users PURGE",
                "DROP TEMPORARY TABLE users",
            ] {
                let mut history = history.clone();
                history.push(EarlierStatement {
                    sql: sql.into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                });
                assert!(
                    relation_scope(&history, "SELECT * FROM users")
                        .await
                        .is_err(),
                    "{sql}"
                );
            }
        }

        #[tokio::test]
        async fn native_inventory_executes_sorted_inner_and_left_join_fixtures() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            let cases = [
                (
                    "inner.slt",
                    "statement ok\nCREATE TABLE left_rows (id BIGINT, label TEXT);\n\nstatement ok\nINSERT INTO left_rows VALUES (1, 'a'), (1, NULL), (2, 'b'), (3, 'orphan');\n\nstatement ok\nCREATE TABLE right_rows (id BIGINT, tag TEXT);\n\nstatement ok\nINSERT INTO right_rows VALUES (1, 'x'), (1, 'x'), (2, NULL);\n\nquery ITT rowsort\nSELECT l.id, l.label, r.tag FROM left_rows AS l INNER JOIN right_rows AS r ON l.id = r.id;\n----\n1 NULL x\n1 NULL x\n1 a x\n1 a x\n2 b NULL\n",
                ),
                (
                    "left.slt",
                    "statement ok\nCREATE TABLE left_rows (id BIGINT, label TEXT);\n\nstatement ok\nINSERT INTO left_rows VALUES (1, 'a'), (1, NULL), (2, 'b'), (3, 'orphan');\n\nstatement ok\nCREATE TABLE right_rows (id BIGINT, tag TEXT);\n\nstatement ok\nINSERT INTO right_rows VALUES (1, 'x'), (1, 'x'), (2, NULL);\n\nquery ITT rowsort\nSELECT l.id, l.label, r.tag FROM left_rows AS l LEFT JOIN right_rows AS r ON l.id = r.id;\n----\n1 NULL x\n1 NULL x\n1 a x\n1 a x\n2 b NULL\n3 orphan NULL\n",
                ),
            ];
            for (name, fixture) in cases {
                fs::write(root.join(name), fixture).unwrap();
            }
            let report = dir.path().join("report.jsonl");
            let result = inventory(&root, &report).await;
            let counts = result.unwrap_or_else(|error| {
                panic!(
                    "{error}: {}",
                    fs::read_to_string(&report).unwrap_or_default()
                )
            });
            assert_eq!(counts.get("passed"), Some(&2));
            assert_eq!(counts.get("adapter_blocked"), None);
            assert_eq!(counts.get("failed"), None);
        }

        #[tokio::test]
        async fn inventory_replays_setup_for_each_query_in_order() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("ordered.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2),(2,3);\n\nquery II rowsort\nselect * from users;\n----\n1 2\n2 3\n\nskipif Datafusion\nquery II rowsort\nselect * from users;\n----\n9 9\n\nquery II rowsort\nselect * from users;\n----\n1 2\n2 3\n\nstatement ok\nINSERT INTO users VALUES (3,4);\n\nquery II rowsort\nselect * from users;\n----\n1 2\n2 3\n3 4\n\nquery error missing\nselect * from absent;\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("passed"), Some(&3));
            assert_eq!(counts.get("skipped_condition"), Some(&1));
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            assert_eq!(counts.get("queries"), Some(&5));
            let records = fs::read_to_string(report).unwrap();
            let query = records
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .find(|record| record["sql"] == "select * from absent;")
                .unwrap();
            assert_eq!(query["outcome"], "adapter_blocked");
            assert_eq!(query["detail"], "required_setup_missing");
        }

        #[tokio::test]
        async fn unreplayed_file_session_keeps_spark_matches_isolated() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir_all(root.join("spark")).unwrap();
            let query = "query I\nSELECT 1;\n----\n1\n";
            fs::write(root.join("ordinary.slt"), query).unwrap();
            fs::write(
                root.join("spark/matches.slt"),
                format!(
                    "{query}\nstatement ok\nSET datafusion.sql_parser.dialect = 'generic';\n\n{query}"
                ),
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("passed"), Some(&1));
            assert_eq!(counts.get("isolated_pass"), Some(&2));
            assert_eq!(counts.get("failed"), None);
            assert_eq!(counts.get("adapter_blocked"), None);
            let output = fs::read_to_string(report).unwrap();
            let queries = output
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 3);
            for row in queries {
                assert_eq!(row["sql"], "SELECT 1;");
                if row["root"] == "ordinary.slt" {
                    assert_eq!(row["outcome"], "passed");
                    assert!(row.get("required_session").is_none());
                    assert!(row.get("session_profile_taint").is_none());
                } else {
                    assert_eq!(row["root"], "spark/matches.slt");
                    assert_eq!(row["outcome"], "isolated_pass");
                    assert_eq!(row["required_session"]["profile"], "spark");
                    assert_eq!(row["required_session"]["origin"], "upstream_root_file_path");
                    assert_eq!(row["required_session"]["root_file"], "spark/matches.slt");
                    assert_eq!(row["required_session"]["dialect"], "Spark");
                    assert_eq!(
                        row["required_session"]["function_registry"],
                        "datafusion_spark"
                    );
                    assert_eq!(row["required_session"]["result_normalization"], "spark");
                    assert_eq!(row["required_session"]["replayed"], false);
                    assert_eq!(
                        row["session_profile_taint"]["kind"],
                        "unreplayed_required_session"
                    );
                    assert_eq!(row["prior_setup_unverified"], false);
                    assert!(row["detail"]
                        .as_str()
                        .unwrap()
                        .starts_with("runtime_and_oracle_match;"));
                }
            }
        }

        #[tokio::test]
        async fn spark_concat_executed_mismatches_remain_failures() {
            for (sql, actual) in [
                ("SELECT concat('Spark', 'SQL', NULL);", "SparkSQL"),
                ("SELECT concat('red', 'blue', NULL);", "redblue"),
            ] {
                let dir = tempfile::tempdir().unwrap();
                let root = dir.path().join("suite");
                fs::create_dir_all(root.join("spark/string")).unwrap();
                fs::write(
                    root.join("spark/string/concat.slt"),
                    format!("query T\n{sql}\n----\nNULL\n"),
                )
                .unwrap();
                let report = dir.path().join("report.jsonl");
                assert!(inventory(&root, &report).await.is_err(), "{sql}");
                let query = fs::read_to_string(report)
                    .unwrap()
                    .lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                    .find(|row| row["kind"] == "query")
                    .unwrap();
                assert_eq!(query["sql"], sql);
                assert_eq!(query["required_session"]["profile"], "spark");
                assert_eq!(query["required_session"]["replayed"], false);
                assert_eq!(query["native_admission_attempted"], true, "{query}");
                assert_eq!(query["native_query_execution_attempted"], true, "{query}");
                assert_eq!(query["outcome"], "failed", "{query}");
                assert_eq!(
                    query["detail"],
                    format!(
                        r#"official_expectation_mismatch: actual=[["{actual}"]], expected=["NULL"]"#
                    )
                );
            }
        }

        #[tokio::test]
        async fn generic_power_domain_requires_the_independent_compute_error() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir_all(root.join("spark")).unwrap();
            // DF56 math.slt:1095, then a different expectation for the same
            // native failure. The Spark profile must not borrow generic proof.
            let generic = "query error DataFusion error: Arrow error: Compute error: zero raised to a negative power is undefined\nSELECT pow(0, -0.5)\n";
            fs::write(
                root.join("math.slt"),
                format!(
                    "{generic}\nquery error DataFusion error: Arrow error: Compute error: division by zero\nSELECT power(0.0, -1.0)\n"
                ),
            )
            .unwrap();
            fs::write(root.join("spark/math.slt"), generic).unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("passed"), Some(&1), "{counts:?}");
            assert_eq!(counts.get("adapter_blocked"), Some(&2), "{counts:?}");
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 3);
            for row in queries {
                assert_eq!(row["native_query_execution_attempted"], true, "{row}");
                if row["root"] == "math.slt" && row["line"] == 1 {
                    assert_eq!(row["outcome"], "passed", "{row}");
                    assert_eq!(
                        row["detail"],
                        "constant_scalar_error_and_independent_execution_match_official_expected"
                    );
                } else {
                    assert_eq!(row["outcome"], "adapter_blocked", "{row}");
                }
            }
        }

        #[tokio::test]
        async fn power_domain_text_or_unrelated_oracle_result_is_not_proof() {
            use velorix_core::standing_program::StandingProgramRuntimeError as RuntimeError;
            let mut case = adapt_blocks(&[SlTBlock::Query {
                header: "query R".into(),
                sql: "SELECT pow(0.0, -1.0);".into(),
                expected: Vec::new(),
            }])
            .unwrap();
            let result = product_error_case(&case, &NativeAttempts::default()).await;
            let Err((stage, error)) = &result else {
                panic!("expected power domain error")
            };
            assert_eq!(
                error.downcast_ref::<RuntimeError>(),
                Some(&RuntimeError::ZeroToNegativePower)
            );
            let expected = sqllogictest::ExpectedError::Multiline(
                "DataFusion error: Arrow error: Compute error: zero raised to a negative power is undefined".into()
            );
            let text_only = Err((*stage, DynError::from(error.to_string())));
            assert!(!verified_constant_error(&case, &expected, &text_only).await);
            let wrong_stage = Err((
                "runtime_apply",
                DynError::from(RuntimeError::ZeroToNegativePower),
            ));
            assert!(!verified_constant_error(&case, &expected, &wrong_stage).await);
            assert!(
                !verified_constant_error(&case, &sqllogictest::ExpectedError::Empty, &result).await
            );
            case.query_sql = "SELECT pow(2.0, -1.0)".into();
            assert!(!verified_constant_error(&case, &expected, &result).await);
        }

        #[tokio::test]
        async fn spark_arithmetic_keeps_runtime_and_expected_error_failures() {
            const POW_ERROR: &str = "RUNTIME_INGEST: zero raised to a negative power is undefined";
            const FACTORIAL_ERROR: &str =
                "Error during planning: Failed to coerce arguments to satisfy a call to 'factorial' function";
            const UNEXPECTED_SUCCESS: &str = "expected_error_but_runtime_succeeded";
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir_all(root.join("spark/math")).unwrap();
            fs::write(
                root.join("spark/math/pow.slt"),
                "query R\nSELECT pow(0.0, -1.0);\n----\nInfinity\n\n\
                 query R\nSELECT pow(0.0,-1.0);\n----\nInfinity\n",
            )
            .unwrap();
            fs::write(
                root.join("spark/math/factorial.slt"),
                format!(
                    "query error {FACTORIAL_ERROR}\nSELECT factorial(5::BIGINT);\n\n\
                     query error {FACTORIAL_ERROR}\nSELECT factorial(6::BIGINT);\n"
                ),
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let error = inventory(&root, &report).await.unwrap_err();
            assert!(
                error.contains("0 parse failures and 4 execution failures"),
                "{error}"
            );
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 4);
            for (sql, detail) in [
                ("SELECT pow(0.0, -1.0);", POW_ERROR),
                ("SELECT pow(0.0,-1.0);", POW_ERROR),
                ("SELECT factorial(5::BIGINT);", UNEXPECTED_SUCCESS),
                ("SELECT factorial(6::BIGINT);", UNEXPECTED_SUCCESS),
            ] {
                let row = queries.iter().find(|row| row["sql"] == sql).unwrap();
                assert_eq!(row["required_session"]["profile"], "spark");
                assert_eq!(row["required_session"]["replayed"], false);
                assert_eq!(row["native_admission_attempted"], true, "{row}");
                assert_eq!(row["native_query_execution_attempted"], true, "{row}");
                assert_eq!(row["outcome"], "failed", "{row}");
                assert_eq!(row["detail"], detail, "{row}");
                assert!(row.get("failure_classification").is_none(), "{row}");
            }
        }

        #[tokio::test]
        async fn file_session_isolation_preserves_failures_and_unsafe_taint() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir_all(root.join("spark")).unwrap();
            fs::write(
                root.join("spark/mismatch.slt"),
                "query I\nSELECT 1;\n----\n2\n",
            )
            .unwrap();
            fs::write(
                root.join("spark/unsafe.slt"),
                "query I\nEXPLAIN ANALYZE SELECT 1;\n----\n1\n\nstatement ok\nSET datafusion.sql_parser.dialect = 'generic';\n\nquery I\nSELECT 1;\n----\n1\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            assert!(inventory(&root, &report).await.is_err());
            let output = fs::read_to_string(report).unwrap();
            let queries = output
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 3);
            let mismatch = queries
                .iter()
                .find(|row| row["root"] == "spark/mismatch.slt")
                .unwrap();
            assert_eq!(mismatch["outcome"], "failed");
            assert!(mismatch["detail"]
                .as_str()
                .unwrap()
                .starts_with("official_expectation_mismatch:"));
            let unsafe_followup = queries
                .iter()
                .find(|row| row["root"] == "spark/unsafe.slt" && row["sql"] == "SELECT 1;")
                .unwrap();
            assert_eq!(unsafe_followup["outcome"], "isolated_pass");
            assert_ne!(unsafe_followup["detail"], "unreplayed_session_state");
            assert!(unsafe_followup.get("first_session_taint").is_none());
            for row in queries {
                assert_eq!(row["required_session"]["profile"], "spark");
                assert_eq!(row["required_session"]["replayed"], false);
                assert_eq!(
                    row["session_profile_taint"]["kind"],
                    "unreplayed_required_session"
                );
            }
        }

        #[tokio::test]
        async fn dialect_settings_are_replayed_for_isolated_queries() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("settings.slt"), "statement ok\nSET datafusion.sql_parser.dialect = 'generic';\n\nstatement ok\nCREATE TABLE users AS VALUES(1,2),(2,3);\n\nquery II rowsort\nselect * from users;\n----\n1 2\n2 3\n\nstatement ok\nRESET datafusion.sql_parser.dialect;\n\nquery II rowsort\nselect * from users;\n----\n1 2\n2 3\n\nstatement ok\nSET datafusion.sql_parser.dialect = 'postgresql';\n\nquery II rowsort\nselect * from users;\n----\n1 2\n2 3\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("passed"), Some(&2));
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            let output = fs::read_to_string(report).unwrap();
            assert!(output.contains("SET datafusion.sql_parser.dialect = 'generic'"));
            assert!(output.contains("RESET datafusion.sql_parser.dialect"));
            assert!(!output.contains("setup_unavailable_or_unsafe"));
        }

        #[tokio::test]
        async fn identifier_normalization_does_not_execute_a_different_table_for_expected_errors() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("relation_case.slt"),
                r#"statement ok
SET datafusion.sql_parser.enable_ident_normalization = false;

statement ok
CREATE TABLE Ledger AS SELECT 1 AS amount;

query error DataFusion error: Error during planning: table 'datafusion\.public\.ledger' not found
SELECT * FROM ledger;

query I
SELECT * FROM Ledger;
----
1

query error DataFusion error: Error during planning: table 'datafusion\.public\.Ledger' not found
SELECT * FROM Ledger;
"#,
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            // The final expectation is deliberately wrong. A successful exact
            // lookup must still fail it, never satisfy it through the adapter.
            let error = inventory(&root, &report).await.unwrap_err();
            assert!(error.contains("1 execution failures"), "{error}");
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 3);
            let missing = &queries[0];
            assert_eq!(missing["sql"], "SELECT * FROM ledger;");
            assert!(missing["expected"].as_str().unwrap().contains("not found"));
            assert_eq!(missing["outcome"], "adapter_blocked", "{missing}");
            assert!(missing["detail"]
                .as_str()
                .unwrap()
                .contains("relation_identifier_mismatch"));
            assert_eq!(missing["native_attempted"], false);
            assert_eq!(queries[1]["outcome"], "isolated_pass", "{}", queries[1]);
            assert_eq!(queries[1]["native_query_execution_attempted"], true);
            assert_eq!(queries[2]["outcome"], "failed", "{}", queries[2]);
            assert_eq!(queries[2]["detail"], "expected_error_but_runtime_succeeded");
        }

        #[tokio::test]
        async fn relation_names_bind_at_each_statement_across_set_and_reset() {
            let history = [
                "CREATE TABLE Mixed AS VALUES (1)",
                "SET datafusion.sql_parser.enable_ident_normalization = false",
                "CREATE TABLE UpperCase AS VALUES (2)",
                "CREATE TABLE saved AS SELECT * FROM UpperCase",
                "RESET datafusion.sql_parser.enable_ident_normalization",
            ]
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            });
            for (length, sql) in [
                (1, "SELECT * FROM MIXED"),
                (2, "SELECT * FROM mixed"),
                (3, "SELECT * FROM UpperCase"),
                (5, "SELECT * FROM MIXED"),
                (5, "SELECT * FROM SAVED"),
            ] {
                let (_, _, _, original) = relation_scope(&history[..length], sql).await.unwrap();
                assert_eq!(original, sql);
            }
            for (length, sql) in [
                (2, "SELECT * FROM Mixed"),
                (3, "SELECT * FROM uppercase"),
                (
                    3,
                    "SELECT * FROM UpperCase UNION ALL SELECT * FROM uppercase",
                ),
                (3, "WITH Src AS (SELECT 1) SELECT * FROM src"),
                (5, "SELECT * FROM UpperCase"),
            ] {
                let error = relation_scope(&history[..length], sql).await.unwrap_err();
                assert!(
                    error.contains("relation_identifier_mismatch"),
                    "{sql}: {error}"
                );
            }
            for (statement, target) in [
                ("CREATE TABLE bad AS SELECT * FROM uppercase", "bad"),
                ("INSERT INTO uppercase VALUES (3)", "UpperCase"),
                ("DROP TABLE uppercase", "UpperCase"),
            ] {
                let mut prior = history[..3].to_vec();
                prior.push(EarlierStatement {
                    sql: statement.into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                });
                let error = relation_scope(&prior, &format!("SELECT * FROM {target}"))
                    .await
                    .unwrap_err();
                assert!(
                    error.contains("relation_identifier_mismatch"),
                    "{statement}: {error}"
                );
            }
        }

        #[tokio::test]
        async fn generic_session_setting_is_replayed_for_isolated_queries() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("setting.slt"),
                "statement ok\nCREATE TABLE users (id BIGINT) AS VALUES (1), (2);\n\nstatement ok\nSET datafusion.execution.batch_size = 1;\n\nquery I rowsort\nSELECT id FROM users;\n----\n1\n2\n\nstatement ok\nRESET datafusion.execution.batch_size;\n\nquery I rowsort\nSELECT id FROM users;\n----\n1\n2\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("isolated_pass"), Some(&2));
            assert_eq!(counts.get("passed"), None);
            let output = fs::read_to_string(report).unwrap();
            let queries = output
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 2);
            for query in queries {
                assert_eq!(query["outcome"], "isolated_pass");
                assert_eq!(query["prior_setup_taint"]["statement_index"], 1);
                assert_eq!(
                    query["prior_setup_taint"]["reason"],
                    "oracle_only_session_setting"
                );
            }
        }

        #[tokio::test]
        async fn utc_epoch_cast_matches_pg_compat_without_clearing_session_taint() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            // DataFusion 56 pg_compat_timestamptz.slt, records 68 and 69.
            fs::write(
                root.join("utc_epochs.slt"),
                "statement ok\nSET datafusion.execution.time_zone = '+00:00';\n\n\
                 query P\nSELECT to_timestamp(1719792000)::timestamp\n----\n2024-07-01T00:00:00\n\n\
                 query P\nSELECT to_timestamp(0)::timestamp\n----\n1970-01-01T00:00:00\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("queries"), Some(&2));
            assert_eq!(counts.get("isolated_pass"), Some(&2));
            assert_eq!(counts.get("passed"), None);
            for line in fs::read_to_string(report).unwrap().lines() {
                let row: serde_json::Value = serde_json::from_str(line).unwrap();
                if row["kind"] == "query" {
                    assert_eq!(row["native_query_execution_attempted"], true, "{row}");
                    assert_eq!(row["outcome"], "isolated_pass", "{row}");
                    assert_eq!(
                        row["prior_setup_taint"]["reason"],
                        "oracle_only_session_setting"
                    );
                }
            }
        }

        #[tokio::test]
        async fn constant_to_timestamp_follows_session_zone_changes_and_reset() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            // DataFusion 56 to_timestamp_timezone.slt:54,60,66,73,83,93,98,103.
            fs::write(
                root.join("constant_zones.slt"),
                r#"statement ok
SET datafusion.execution.time_zone = 'America/New_York';

query P
SELECT to_timestamp('2020-09-08T13:42:29');
----
2020-09-08T13:42:29-04:00

query P
SELECT to_timestamp('2020-09-08T13:42:29Z');
----
2020-09-08T09:42:29-04:00

query P
SELECT to_timestamp('2020-09-08T13:42:29+05:00');
----
2020-09-08T04:42:29-04:00

query T
SELECT arrow_typeof(to_timestamp('2020-09-08T13:42:29Z'));
----
Timestamp(ns, "America/New_York")

statement ok
SET datafusion.execution.time_zone = '+05:30';

query P
SELECT to_timestamp('2020-09-08T13:42:29');
----
2020-09-08T13:42:29+05:30

statement ok
RESET datafusion.execution.time_zone

query P
SELECT to_timestamp('2020-09-08T13:42:29');
----
2020-09-08T13:42:29

query P
SELECT to_timestamp('2020-09-08T13:42:29Z');
----
2020-09-08T13:42:29

query P
SELECT to_timestamp('2020-09-08T13:42:29+05:00');
----
2020-09-08T08:42:29
"#,
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("queries"), Some(&8));
            assert_eq!(counts.get("isolated_pass"), Some(&8));
            for line in fs::read_to_string(report).unwrap().lines() {
                let row: serde_json::Value = serde_json::from_str(line).unwrap();
                if row["kind"] == "query" {
                    assert_eq!(row["native_query_execution_attempted"], true, "{row}");
                    assert_eq!(row["outcome"], "isolated_pass", "{row}");
                }
            }
        }

        #[tokio::test]
        async fn relation_casts_follow_ordered_session_zones_without_promoting_isolated_matches() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            // DataFusion 56 datetime/timestamps_timezone.slt:450,456,480,709.
            // A cast back to naive displays UTC, not the original wall time.
            fs::write(root.join("zones.slt"), r#"statement ok
RESET datafusion.execution.time_zone

statement ok
CREATE TABLE naive_col AS VALUES ('2024-07-01 12:00:00'::timestamp), ('2024-01-15 12:00:00'::timestamp)

statement ok
SET datafusion.execution.time_zone = 'America/Denver'

query PP rowsort
SELECT column1 AS orig, column1::timestamptz::timestamp AS roundtrip FROM naive_col
----
2024-01-15T12:00:00 2024-01-15T19:00:00
2024-07-01T12:00:00 2024-07-01T18:00:00

query B rowsort
SELECT column1 = column1::timestamptz::timestamp AS eq FROM naive_col
----
false
false

statement ok
CREATE TABLE denver_snapshot AS SELECT column1::timestamptz::timestamp AS shifted FROM naive_col

statement ok
SET datafusion.execution.time_zone = '+00:00'

query B rowsort
SELECT column1 = column1::timestamptz::timestamp AS eq FROM naive_col
----
true
true

query P rowsort
SELECT shifted FROM denver_snapshot
----
2024-01-15T19:00:00
2024-07-01T18:00:00

statement ok
SET datafusion.execution.time_zone = '+05:00'

statement ok
CREATE TABLE issue_25941_t2 AS VALUES (TIMESTAMP '2024-01-01 10:00:00')

query P
SELECT column1::timestamptz FROM issue_25941_t2
----
2024-01-01T10:00:00+05:00

statement ok
RESET datafusion.execution.time_zone

query P
SELECT column1::timestamptz FROM issue_25941_t2
----
2024-01-01T10:00:00
"#).unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("queries"), Some(&6));
            assert_eq!(counts.get("isolated_pass"), Some(&6));
            for line in fs::read_to_string(report).unwrap().lines() {
                let row: serde_json::Value = serde_json::from_str(line).unwrap();
                if row["kind"] == "query" {
                    assert_eq!(row["native_query_execution_attempted"], true, "{row}");
                    assert_eq!(row["outcome"], "isolated_pass", "{row}");
                }
            }
        }

        #[tokio::test]
        async fn null_ordering_provenance_keeps_matches_isolated_through_reset() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            let query = "query I\nSELECT 1;\n----\n1\n";
            let setting = "SET datafusion.sql_parser.default_null_ordering = 'nulls_max';";
            fs::write(root.join("clean.slt"), query).unwrap();
            fs::write(
                root.join("setting.slt"),
                format!("statement ok\n{setting}\n\n{query}\nstatement ok\nRESET datafusion.sql_parser.default_null_ordering;\n\nstatement ok\nSET datafusion.sql_parser.dialect = 'generic';\n\n{query}"),
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 3);
            for row in queries {
                assert_eq!(row["sql"], "SELECT 1;");
                if row["root"] == "clean.slt" {
                    assert_eq!(row["outcome"], "passed");
                    assert_eq!(row["prior_setup_unverified"], false);
                    assert!(row["prior_setup_taint"].is_null());
                } else {
                    assert_eq!(row["root"], "setting.slt");
                    assert_eq!(row["outcome"], "isolated_pass");
                    assert_eq!(row["prior_setup_unverified"], true);
                    assert_eq!(row["prior_setup_taint"]["statement_index"], 0);
                    assert_eq!(row["prior_setup_taint"]["sql"], setting);
                    assert_eq!(
                        row["prior_setup_taint"]["reason"],
                        "oracle_only_default_null_ordering"
                    );
                }
            }
            assert_eq!(counts.get("passed"), Some(&1));
            assert_eq!(counts.get("isolated_pass"), Some(&2));
        }

        async fn ordered_dag_records(fixture: &str, failures: usize) -> Vec<serde_json::Value> {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("order.slt"), fixture).unwrap();
            let report = dir.path().join("report.jsonl");
            let result = inventory(&root, &report).await;
            if failures == 0 {
                result.unwrap();
            } else {
                let error = result.unwrap_err();
                assert!(
                    error.ends_with(&format!("and {failures} execution failures")),
                    "{error}"
                );
            }
            fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "query")
                .collect()
        }

        #[tokio::test]
        async fn inventory_in_subqueries_preserve_marks_order_and_attempts() {
            // DF56 mark_join_matrix.slt:90,108. The duplicate build key must
            // not multiply matches, and a NULL build key prevents TRUE NOT IN.
            let positive =
                "SELECT l.k, l.v FROM mk_l l\nWHERE l.v > 35 OR l.k IN (SELECT r.k FROM mk_r r);";
            let negative =
                "SELECT l.k, l.v FROM mk_l l\nWHERE l.v > 35 OR l.k NOT IN (SELECT r.k FROM mk_r r);";
            let projected = r#"SELECT v, k IN (SELECT k FROM mk_r) AS "isMember",
       k NOT IN (SELECT k FROM mk_r WHERE k IS NOT NULL) AS missing
FROM mk_l ORDER BY v DESC NULLS LAST;"#;
            let empty = "SELECT v FROM mk_l WHERE k NOT IN (SELECT k FROM mk_r WHERE k < 0);";
            let fixture = format!(
                "statement ok\nCREATE TABLE mk_l(k INT, v INT) AS VALUES (1, 10), (2, 20), (3, 30), (4, 40), (NULL, 50);\n\n\
                 statement ok\nCREATE TABLE mk_r(k INT) AS VALUES (1), (2), (2), (NULL);\n\n\
                 query II rowsort\n{positive}\n----\n1 10\n2 20\n4 40\nNULL 50\n\n\
                 query II rowsort\n{negative}\n----\n4 40\nNULL 50\n\n\
                 query IBB\n{projected}\n----\n50 NULL NULL\n40 NULL true\n30 NULL true\n20 true false\n10 true false\n\n\
                 query I rowsort\n{empty}\n----\n10\n20\n30\n40\n50\n"
            );
            let rows = ordered_dag_records(&fixture, 0).await;
            assert_eq!(rows.len(), 4);
            for (row, sql) in rows.iter().zip([positive, negative, projected, empty]) {
                assert_eq!(row["sql"], sql);
                assert_eq!(row["native_admission_attempted"], true, "{row}");
                assert_eq!(row["native_query_execution_attempted"], true, "{row}");
                assert_eq!(row["outcome"], "passed", "{row}");
            }
        }

        #[tokio::test]
        async fn in_subquery_product_admission_without_oracle_fails_closed() {
            let fixture = "statement ok\nCREATE TABLE probes(k BIGINT) AS VALUES (1), (NULL);\n\n\
                           statement ok\nCREATE TABLE keys_rhs(k BIGINT) AS VALUES (1), (NULL);\n\n\
                           query B rowsort\nSELECT k IN (SELECT k FROM keys_rhs) AS m FROM probes;\n----\nNULL\ntrue\n";
            let mut case = adapt_blocks_with_native_ctas(&parse_slt(fixture).unwrap())
                .await
                .unwrap();
            let attempts = NativeAttempts::default();
            product_error_case(&case, &attempts).await.unwrap();
            assert!(attempts.admission.get() && attempts.execution.get());

            for setting in [
                "SET datafusion.execution.time_zone = '+00:00';",
                "SET datafusion.sql_parser.parse_float_as_decimal = true;",
            ] {
                case.setup_sql.push(setting.into());
                let attempts = NativeAttempts::default();
                let (stage, error) = product_error_case(&case, &attempts).await.unwrap_err();
                assert_eq!(stage, "admission", "{setting}: {error}");
                assert!(attempts.admission.get() && !attempts.execution.get());
                case.setup_sql.pop();
            }
            for sql in [
                "SELECT k IN (SELECT r.k FROM keys_rhs r WHERE r.k = p.k) AS m FROM probes p",
                "SELECT (k, k) IN (SELECT k, k + 1 FROM keys_rhs) AS m FROM probes",
                "SELECT k NOT IN (SELECT CAST(k AS INT) FROM keys_rhs) AS m FROM probes",
            ] {
                case.query_sql = sql.into();
                let attempts = NativeAttempts::default();
                let (stage, error) = product_error_case(&case, &attempts).await.unwrap_err();
                assert_eq!(stage, "admission", "{sql}: {error}");
                assert!(attempts.admission.get() && !attempts.execution.get());
            }
        }

        #[tokio::test]
        async fn ordered_dag_blocks_order_slt_nondefault_implicit_nulls_in_both_directions() {
            // DF56 order.slt:84-146. Some directions happen to agree with
            // nulls_max, but the native DAG cannot replay the session setting.
            let sql = "SELECT * FROM (VALUES (1, 'one'), (2, 'two'), (null, 'three')) \
                       AS t (num,letter) ORDER BY num";
            for (setting, asc, desc) in [
                (
                    "nulls_min",
                    "NULL three\n1 one\n2 two",
                    "2 two\n1 one\nNULL three",
                ),
                (
                    "nulls_first",
                    "NULL three\n1 one\n2 two",
                    "NULL three\n2 two\n1 one",
                ),
                (
                    "nulls_last",
                    "1 one\n2 two\nNULL three",
                    "2 two\n1 one\nNULL three",
                ),
            ] {
                let fixture = format!(
                    "statement ok\nset datafusion.sql_parser.default_null_ordering = '{setting}';\n\n\
                     query IT\n{sql}\n----\n{asc}\n\nquery IT\n{sql} DESC\n----\n{desc}\n"
                );
                let queries = ordered_dag_records(&fixture, 0).await;
                assert_eq!(queries.len(), 2);
                for row in queries {
                    assert_eq!(row["outcome"], "adapter_blocked", "{row}");
                    let detail = row["detail"].as_str().unwrap();
                    assert!(detail.starts_with("UNSUPPORTED_CONFIGURATION:"), "{row}");
                    assert!(detail.contains(setting), "{row}");
                    assert_eq!(row["native_query_execution_attempted"], false);
                }
            }
        }

        #[tokio::test]
        async fn ordered_dag_checks_session_null_order_even_without_null_rows() {
            let setting = "SET datafusion.sql_parser.default_null_ordering = 'nulls_min';";
            let sql = "SELECT n FROM (VALUES (2), (10), (2)) AS t(n) ORDER BY n";
            let fixture = format!(
                "statement ok\n{setting}\n\n\
                 query I\n{sql};\n----\n2\n2\n10\n\n\
                 query I\n{sql} NULLS LAST;\n----\n2\n2\n10\n\n\
                 statement ok\nSET datafusion.sql_parser.default_null_ordering = '';\n\n\
                 query I\n{sql};\n----\n2\n2\n10\n\n\
                 statement ok\nRESET datafusion.sql_parser.default_null_ordering;\n\n\
                 query I\n{sql};\n----\n2\n2\n10\n"
            );
            let queries = ordered_dag_records(&fixture, 0).await;
            assert_eq!(queries.len(), 4);
            assert_eq!(queries[0]["outcome"], "adapter_blocked", "{queries:?}");
            assert!(queries[0]["detail"]
                .as_str()
                .unwrap()
                .starts_with("UNSUPPORTED_CONFIGURATION:"));
            assert_eq!(queries[0]["native_query_execution_attempted"], false);
            for row in &queries[1..] {
                assert_eq!(row["outcome"], "isolated_pass", "{row}");
                assert_eq!(row["native_query_execution_attempted"], true);
                assert_eq!(row["prior_setup_taint"]["sql"], setting);
                assert_eq!(
                    row["prior_setup_taint"]["reason"],
                    "oracle_only_default_null_ordering"
                );
            }
        }

        #[tokio::test]
        async fn ordered_dag_inventory_rejects_reversed_official_rows() {
            let sql = "SELECT n FROM (VALUES (2), (10)) AS t(n) ORDER BY 1 DESC;";
            let fixture = format!("query I\n{sql}\n----\n10\n2\n\nquery I\n{sql}\n----\n2\n10\n");
            let queries = ordered_dag_records(&fixture, 1).await;
            assert_eq!(queries.len(), 2);
            assert_eq!(queries[0]["outcome"], "passed", "{queries:?}");
            assert_eq!(queries[1]["outcome"], "failed", "{queries:?}");
            assert!(queries[1]["detail"]
                .as_str()
                .unwrap()
                .starts_with("official_expectation_mismatch:"));
        }

        #[tokio::test]
        async fn null_ordering_provenance_expected_error_is_oracle_only() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            let setting = "SET datafusion.sql_parser.default_null_ordering = null;";
            fs::write(
                root.join("expected-error.slt"),
                format!("statement error DataFusion error: Error during planning: Unsupported value Null\n{setting}\n\nquery I\nSELECT 1;\n----\n1\n"),
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            let query = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .find(|row| row["kind"] == "query")
                .unwrap();
            assert_eq!(query["outcome"], "isolated_pass");
            assert_eq!(query["prior_setup_taint"]["statement_index"], 0);
            assert_eq!(query["prior_setup_taint"]["sql"], setting);
            assert_eq!(
                query["prior_setup_taint"]["reason"],
                "oracle_only_default_null_ordering"
            );
            assert_eq!(counts.get("passed"), None);
            assert_eq!(counts.get("isolated_pass"), Some(&1));
        }

        #[tokio::test]
        async fn null_ordering_provenance_skipped_settings_do_not_taint() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("skipped.slt"),
                "skipif Datafusion\nstatement ok\nSET datafusion.sql_parser.default_null_ordering = 'nulls_max';\n\nonlyif other_engine\nstatement error DataFusion error: Error during planning: Unsupported value Null\nSET datafusion.sql_parser.default_null_ordering = null;\n\nquery I\nSELECT 1;\n----\n1\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            let rows = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .collect::<Vec<_>>();
            let statements = rows
                .iter()
                .filter(|row| row["kind"] == "statement")
                .collect::<Vec<_>>();
            assert_eq!(statements.len(), 2);
            for statement in statements {
                assert_eq!(statement["condition_evaluation"], "skipped");
            }
            let query = rows.iter().find(|row| row["kind"] == "query").unwrap();
            assert_eq!(query["outcome"], "passed");
            assert_eq!(query["prior_statements"], 0);
            assert_eq!(query["prior_setup_unverified"], false);
            assert!(query["prior_setup_taint"].is_null());
            assert_eq!(counts.get("passed"), Some(&1));
            assert_eq!(counts.get("isolated_pass"), None);
        }

        #[tokio::test]
        async fn null_ordering_provenance_preserves_original_row_failure() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            let setting = "SET datafusion.sql_parser.default_null_ordering = 'nulls_max';";
            fs::write(
                root.join("mismatch.slt"),
                format!("statement ok\n{setting}\n\nquery I\nSELECT 1;\n----\n2\n"),
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let error = inventory(&root, &report).await.unwrap_err();
            assert!(error.contains("1 execution failures"), "{error}");
            let query = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .find(|row| row["kind"] == "query")
                .unwrap();
            assert_eq!(query["outcome"], "failed");
            assert!(query["detail"]
                .as_str()
                .unwrap()
                .starts_with("official_expectation_mismatch:"));
            assert_eq!(query["prior_setup_taint"]["sql"], setting);
            assert_eq!(
                query["prior_setup_taint"]["reason"],
                "oracle_only_default_null_ordering"
            );
        }

        #[tokio::test]
        async fn ambiguous_ctas_bindings_block_even_count_only_queries() {
            for (ddl, from, projection, reason) in [
                (
                    &[
                        "CREATE TABLE src(n BIGINT) AS VALUES (7)",
                        "CREATE TABLE a AS SELECT n FROM src",
                        "DROP TABLE src",
                        "CREATE TABLE src(n BIGINT) AS VALUES (99)",
                        "CREATE TABLE b AS SELECT n FROM src",
                        "CREATE TABLE IF NOT EXISTS b(n BIGINT)",
                    ][..],
                    "a CROSS JOIN b",
                    ("II", "a.n, b.n", "7 99"),
                    "multiple_required_snapshot_generations",
                ),
                (
                    &[
                        "CREATE TABLE t(n BIGINT) AS VALUES (7)",
                        "CREATE OR REPLACE VIEW t AS SELECT 99 AS n",
                        "CREATE TABLE snapshot AS SELECT n FROM t",
                    ][..],
                    "snapshot",
                    ("I", "n", "99"),
                    "snapshot_view_binding_unverified",
                ),
            ] {
                for (types, expr, rows) in [projection, ("I", "COUNT(*)", "1")] {
                    let dir = tempfile::tempdir().unwrap();
                    let root = dir.path().join("suite");
                    fs::create_dir(&root).unwrap();
                    let setup = ddl.join(";\n\nstatement ok\n");
                    let sql = format!("SELECT {expr} FROM {from}");
                    let script =
                        format!("statement ok\n{setup};\n\nquery {types}\n{sql};\n----\n{rows}\n");
                    fs::write(root.join("snapshot.slt"), script).unwrap();
                    let report = dir.path().join("report.jsonl");
                    let counts = inventory(&root, &report).await.unwrap();
                    let log = fs::read_to_string(report).unwrap();
                    assert_eq!(counts.get("queries"), Some(&1), "{log}");
                    assert_eq!(counts.get("adapter_blocked"), Some(&1), "{log}");
                    assert!(log.contains(reason), "{log}");
                }
            }
        }

        #[tokio::test]
        async fn ctas_replays_only_the_generation_visible_when_copied() {
            let statements = [
                "CREATE TABLE src AS VALUES (7);",
                "CREATE TABLE snapshot AS SELECT column1 AS n FROM src;",
                "DROP TABLE src;",
                "CREATE TABLE src AS VALUES (99);",
            ];
            let history = statements
                .iter()
                .map(|s| EarlierStatement {
                    sql: (*s).into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                })
                .collect::<Vec<_>>();
            let (setup, oracle, taint, _) = relation_scope(&history, "SELECT n FROM snapshot")
                .await
                .unwrap();
            assert_eq!(setup.len(), 2);
            assert_eq!(oracle.len(), 2);
            assert_eq!(taint.unwrap().reason, "unrelated_drop");
            assert!(
                matches!(relation_scope(&history,"SELECT n FROM snapshot CROSS JOIN src").await, Err(reason) if reason=="multiple_required_snapshot_generations")
            );
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            let mut script = String::new();
            for sql in statements {
                script.push_str(&format!("statement ok\n{sql}\n\n"));
            }
            script.push_str("query I\nSELECT n FROM snapshot;\n----\n7\n");
            fs::write(root.join("snapshot.slt"), script).unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(
                counts.get("isolated_pass"),
                Some(&1),
                "{}",
                fs::read_to_string(report).unwrap()
            );
        }

        #[tokio::test]
        async fn source_free_select_into_is_pruned_only_after_drop() {
            let sqls = [
                "CREATE TABLE cpu (host STRING, usage FLOAT) AS SELECT * FROM (VALUES ('a', 1.5));",
                "DROP TABLE cpu;",
                "SELECT * INTO cpu FROM (VALUES ('a', 1.5)) AS v(host, usage);",
                "DROP TABLE cpu;",
                "CREATE TABLE cpu (host STRING, usage FLOAT) AS SELECT * FROM (VALUES ('b', 2.5));",
            ];
            let history = sqls
                .iter()
                .map(|sql| EarlierStatement {
                    sql: (*sql).into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                })
                .collect::<Vec<_>>();
            let (setup, oracle, taint, _) = relation_scope(&history, "SELECT host FROM cpu")
                .await
                .unwrap();
            assert_eq!(setup, [sqls[4]]);
            assert_eq!(oracle, [sqls[4]]);
            let taint = taint.unwrap();
            assert_eq!(taint.statement_index, 1);
            assert_eq!(taint.reason, "pruned_required_generation");
            let (setup, oracle, taint, _) = relation_scope(&history[..3], "SELECT host FROM cpu")
                .await
                .unwrap();
            assert_eq!(setup, [sqls[2]]);
            assert_eq!(oracle, [sqls[2]]);
            assert_eq!(taint.unwrap().reason, "pruned_required_generation");
            for mutation in [
                "SELECT * INTO cpu FROM existing;",
                "SELECT * INTO cpu FROM (VALUES (1)) AS v(n) JOIN existing ON true;",
            ] {
                let unsafe_history = vec![EarlierStatement {
                    sql: mutation.into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                }];
                assert!(relation_scope(&unsafe_history, "SELECT * FROM cpu")
                    .await
                    .unwrap_err()
                    .starts_with("prior_session_or_mutation_unsupported:"));
            }
            let history = vec![EarlierStatement {
                sql: sqls[2].into(),
                expected: StatementExpect::Ok,
                usable: true,
            }];
            let (_, _, taint, _) = relation_scope(&history, "SELECT 1").await.unwrap();
            assert_eq!(taint.unwrap().reason, "unrelated_select_into");
        }

        #[tokio::test]
        async fn live_select_into_is_replayed_as_original_setup() {
            let setup = "SELECT * INTO t FROM (VALUES (1), (1), (NULL)) AS v(n);";
            let history = vec![EarlierStatement {
                sql: setup.into(),
                expected: StatementExpect::Ok,
                usable: true,
            }];
            let (tables, oracle, taint, _) =
                relation_scope(&history, "SELECT n FROM t").await.unwrap();
            assert_eq!(tables, [setup]);
            assert_eq!(oracle, [setup]);
            assert!(taint.is_none());
            let fixture = format!(
                "statement ok\n{setup}\n\nquery I rowsort\nSELECT n FROM t;\n----\n1\n1\nNULL\n"
            );
            let case = adapt_blocks_with_native_ctas(&parse_slt(&fixture).unwrap())
                .await
                .unwrap();
            assert_eq!(case.setup_sql, [setup]);
            execute_case(&case).await.unwrap();
            let unexpected = vec![EarlierStatement {
                sql: setup.into(),
                expected: StatementExpect::Count(1),
                usable: true,
            }];
            assert!(relation_scope(&unexpected, "SELECT n FROM t")
                .await
                .is_err());
        }

        #[tokio::test]
        async fn pruned_select_into_followup_is_isolated() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("into.slt"), "statement ok\nCREATE TABLE t AS VALUES (1);\n\nstatement ok\nDROP TABLE t;\n\nstatement ok\nSELECT * INTO t FROM (VALUES (2)) AS v(n);\n\nstatement ok\nDROP TABLE t;\n\nstatement ok\nCREATE TABLE t AS VALUES (3);\n\nquery I\nSELECT column1 FROM t;\n----\n3\n").unwrap();
            let report = dir.path().join("report.jsonl");
            inventory(&root, &report).await.unwrap();
            let query = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .find(|row| row["kind"] == "query")
                .unwrap();
            assert_eq!(query["outcome"], "isolated_pass");
            assert_eq!(query["prior_setup_taint"]["statement_index"], 1);
            assert_eq!(
                query["prior_setup_taint"]["reason"],
                "pruned_required_generation"
            );
            assert_eq!(query["prior_setup_unverified"], true);
        }

        #[tokio::test]
        async fn clean_multiple_tables_replay_in_order_but_unknown_mutation_blocks() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("multiple.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nstatement ok\nCREATE TABLE other AS VALUES(9,9);\n\nstatement ok\nINSERT INTO users VALUES(2,3);\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n2 3\n\nstatement ok\nUPDATE users SET column2 = 4 WHERE column1 = 1;\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 4\n2 3\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("queries"), Some(&2));
            assert_eq!(counts.get("isolated_pass"), None);
            assert_eq!(counts.get("passed"), Some(&1));
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            let output = fs::read_to_string(report).unwrap();
            assert!(output.contains("all_prefix_tables_verified"));
            assert!(output.contains("prior_session_or_mutation_unsupported"));
        }

        #[tokio::test]
        async fn query_block_insert_replays_for_isolated_followup() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("query-insert.slt"),
                "statement ok\nCREATE TABLE users (id BIGINT);\n\nquery I\nINSERT INTO users VALUES (7);\n----\n\nquery I\nSELECT id FROM users;\n----\n7\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            assert_eq!(counts.get("passed"), None);
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 2);
            assert_eq!(queries[0]["outcome"], "adapter_blocked");
            assert_eq!(queries[0]["native_attempted"], false);
            assert_eq!(queries[0]["native_query_execution_attempted"], false);
            assert_eq!(queries[1]["outcome"], "isolated_pass");
            assert_eq!(queries[1]["prior_query_unverified"], true);
            assert_eq!(queries[1]["prior_setup_unverified"], false);
            assert!(queries[1]["prior_setup_taint"].is_null());
            assert!(queries[1].get("first_session_taint").is_none());
        }

        #[tokio::test]
        async fn query_block_delete_still_taints_followup() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("query-delete.slt"),
                "statement ok\nCREATE TABLE users (id BIGINT) AS VALUES (7);\n\nquery I\nDELETE FROM users;\n----\n\nquery I\nSELECT id FROM users;\n----\n7\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("adapter_blocked"), Some(&2));
            assert_eq!(counts.get("passed"), None);
            let followup = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .find(|record| {
                    record["kind"] == "query" && record["sql"] == "SELECT id FROM users;"
                })
                .unwrap();
            assert_eq!(followup["detail"], "unreplayed_session_state");
            assert_eq!(followup["first_session_taint"]["kind"], "unsafe_query");
        }

        #[tokio::test]
        async fn unrelated_external_table_and_session_settings_remain_isolated() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("scope.slt"), "statement ok\nCREATE EXTERNAL TABLE other STORED AS PARQUET LOCATION 'gs://never-read/data';\n\nstatement ok\nSET datafusion.sql_parser.default_null_ordering = 'nulls_max';\n\nstatement error DataFusion error: Error during planning: Unsupported value Null\nSET datafusion.sql_parser.default_null_ordering = null;\n\nstatement ok\nCREATE TABLE foo AS VALUES (1,2),(3,4);\n\nquery II rowsort\nSELECT * FROM foo;\n----\n1 2\n3 4\n\nstatement ok\nSET datafusion.execution.batch_size = 7;\n\nquery II rowsort\nSELECT * FROM foo;\n----\n1 2\n3 4\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("isolated_pass"), Some(&2));
            assert_eq!(counts.get("adapter_blocked"), None);
            let output = fs::read_to_string(report).unwrap();
            assert!(output.contains("prior_setup_unverified"));
            assert!(!output.contains("prior_session_or_mutation_unsupported"));
        }

        #[tokio::test]
        async fn scoped_replay_does_not_ignore_target_external_relation() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("target.slt"), "statement ok\nCREATE EXTERNAL TABLE foo STORED AS PARQUET LOCATION 'gs://never-read/data';\n\nquery II rowsort\nSELECT * FROM foo;\n----\n1 2\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            assert!(fs::read_to_string(report).unwrap().contains("adapter:"));
        }

        #[tokio::test]
        async fn scoped_relation_blocks_unknown_required_external_at_adapter() {
            let setup = "CREATE EXTERNAL TABLE foo (id BIGINT NOT NULL) STORED AS CSV LOCATION 'missing.csv';";
            let history = ["CREATE TABLE unrelated AS VALUES (1);", setup]
                .into_iter()
                .map(|sql| EarlierStatement {
                    sql: sql.into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                })
                .collect::<Vec<_>>();
            let (setup, _, first_taint, _) =
                relation_scope(&history, "SELECT * FROM foo").await.unwrap();
            assert_eq!(first_taint.unwrap().reason, "unrelated_create");
            let mut blocks = setup
                .into_iter()
                .map(|sql| SlTBlock::Statement {
                    header: "statement ok".into(),
                    sql,
                })
                .collect::<Vec<_>>();
            blocks.push(SlTBlock::Query {
                header: "query I".into(),
                sql: "SELECT * FROM foo".into(),
                expected: Vec::new(),
            });
            let root = tempfile::tempdir().unwrap();
            let bindings = datafusion_fixture_policy::FileBindings {
                root: root.path().into(),
                workspace: "datafusion/sqllogictest".into(),
                manifest: datafusion_fixture_policy::MANIFEST.into(),
            };
            let error = adapt_blocks_with_bindings(&blocks, Some(&bindings)).unwrap_err();
            assert!(error.reason.contains("not listed in the manifest"));
        }

        #[tokio::test]
        #[ignore = "requires pinned fixtures; run explicitly"]
        async fn scoped_pinned_external_and_mixed_inputs_use_verified_batches() {
            let bindings = datafusion_fixture_policy::FileBindings::from_environment()
                .expect("set VELORIX_SLT_FIXTURE_ROOT to the pinned fixture root");
            let external = "CREATE EXTERNAL TABLE aggregate_test_100 (c1 VARCHAR NOT NULL, c2 TINYINT NOT NULL, c3 SMALLINT NOT NULL, c4 SMALLINT, c5 INT, c6 BIGINT NOT NULL, c7 SMALLINT NOT NULL, c8 INT NOT NULL, c9 BIGINT UNSIGNED NOT NULL, c10 VARCHAR NOT NULL, c11 FLOAT NOT NULL, c12 DOUBLE NOT NULL, c13 VARCHAR NOT NULL) STORED AS CSV LOCATION '../../testing/data/csv/aggregate_test_100.csv' OPTIONS ('format.has_header' 'true');";
            let second = external.replace("aggregate_test_100 (", "other_fixture (");
            let history = [
                external,
                second.as_str(),
                "CREATE TABLE local_rows (id BIGINT) AS VALUES (1)",
            ]
            .into_iter()
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            })
            .collect::<Vec<_>>();
            for (query, count, isolated) in [
                ("SELECT COUNT(*) FROM aggregate_test_100", 1, true),
                (
                    "SELECT a.c1 FROM aggregate_test_100 a JOIN other_fixture b ON a.c1 = b.c1",
                    2,
                    true,
                ),
                (
                    "SELECT a.c1 FROM aggregate_test_100 a JOIN local_rows b ON a.c6 = b.id",
                    2,
                    true,
                ),
            ] {
                let (setup, oracle, actual_taint, _) =
                    relation_scope(&history, query).await.unwrap();
                assert_eq!(setup.len(), count);
                assert_eq!(actual_taint.is_some(), isolated);
                let mut blocks = setup
                    .into_iter()
                    .map(|sql| SlTBlock::Statement {
                        header: "statement ok".into(),
                        sql,
                    })
                    .collect::<Vec<_>>();
                blocks.push(SlTBlock::TypedQuery {
                    header: if count == 1 {
                        "query I nosort"
                    } else {
                        "query T rowsort"
                    }
                    .into(),
                    sql: query.into(),
                    expected: Vec::new(),
                    raw_expected: Vec::new(),
                });
                let mut case = adapt_blocks_with_bindings(&blocks, Some(&bindings)).unwrap();
                case.setup_sql = oracle;
                if count == 1 {
                    let types = [SltType('I')];
                    validate_official_types(&case, &types).await.unwrap();
                    let rows = execute_native_case(&case).await.unwrap();
                    assert_eq!(rows[0][0].render(), "100");
                } else {
                    validate_official_types(&case, &[SltType('T')])
                        .await
                        .unwrap();
                    execute_native_case(&case).await.unwrap();
                }
            }
        }

        #[tokio::test]
        async fn source_free_query_with_verified_setup_keeps_clean_prefix() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("prior.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery I\nSELECT 1;\n----\n1\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("adapter_blocked"), None);
            assert_eq!(counts.get("isolated_pass"), None);
            assert_eq!(counts.get("passed"), Some(&2));
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 2);
            assert_eq!(queries[0]["sql"], "SELECT 1;");
            assert_eq!(queries[0]["selection_path"], "verified_simple_prefix");
            for query in queries {
                assert_eq!(query["outcome"], "passed", "{query}");
                assert_eq!(query["prior_query_unverified"], false);
                assert_eq!(query["prior_setup_unverified"], false);
                assert!(query["prior_setup_taint"].is_null());
            }
        }

        #[test]
        fn simple_prefix_requires_closed_literal_history() {
            let statement = |sql: &str| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            };
            let create = statement("CREATE TABLE t (id BIGINT)");
            for sql in [
                "CREATE TABLE t (id BIGINT)",
                "CREATE EXTERNAL TABLE u STORED AS CSV LOCATION 'missing.csv'",
                "CREATE TABLE u AS SELECT * FROM t",
                "INSERT INTO u VALUES (1)",
                "INSERT INTO t SELECT 1",
                "INSERT INTO t VALUES (1) RETURNING id",
                "INSERT INTO t VALUES (random())",
                "UPDATE t SET id = 2",
                "DROP TABLE t",
                "SET datafusion.sql_parser.dialect = 'generic'",
            ] {
                assert!(
                    simple_prefix_targets(&[create.clone(), statement(sql)]).is_none(),
                    "{sql}"
                );
            }
            let mut history = vec![create];
            history.extend((0..31).map(|_| statement("INSERT INTO t VALUES (1)")));
            assert!(simple_prefix_targets(&history).is_some());
            history.push(statement("INSERT INTO t VALUES (1)"));
            assert!(simple_prefix_targets(&history).is_none());
        }

        #[tokio::test]
        async fn simple_prefix_checks_included_unused_inserts_and_original_counts() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("init.slt.part"),
                "statement count 0\nCREATE TABLE unused (a BIGINT, b BIGINT);\n\n\
                 statement ok\nCREATE TABLE users (id BIGINT);\n\n\
                 statement ok\nINSERT INTO unused (b, a) VALUES (7, NULL), (7, NULL);\n\n\
                 statement ok\nINSERT INTO users VALUES (1);\n",
            )
            .unwrap();
            fs::write(
                root.join("root.slt"),
                "include init.slt.part\n\nquery I\nSELECT id FROM users;\n----\n1\n\n\
                 statement ok\nINSERT INTO unused VALUES (2, 3);\n\n\
                 query I\nSELECT 1;\n----\n1\n\n\
                 query II rowsort\nSELECT a, b FROM unused;\n----\n2 3\nNULL 7\nNULL 7\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("include_expansions"), Some(&1));
            assert_eq!(counts.get("queries"), Some(&3));
            assert_eq!(counts.get("passed"), Some(&3));
            assert_eq!(counts.get("isolated_pass"), None);
            assert_eq!(counts.get("adapter_blocked"), None);
            for row in fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "query")
            {
                assert_eq!(row["selection_path"], "verified_simple_prefix", "{row}");
                assert_eq!(row["native_query_execution_attempted"], true);
                assert!(row["prior_setup_taint"].is_null());
            }
        }

        #[tokio::test]
        async fn simple_prefix_detects_drift_even_in_an_unused_table() {
            let mut case = adapt_blocks(
                &parse_slt(
                    "statement ok\nCREATE TABLE unused (id BIGINT);\n\n\
                     statement ok\nINSERT INTO unused VALUES (NULL), (7), (7);\n\n\
                     query I\nSELECT 1;\n----\n1\n",
                )
                .unwrap(),
            )
            .unwrap();
            let history = case
                .setup_sql
                .iter()
                .map(|sql| EarlierStatement {
                    sql: sql.clone(),
                    usable: true,
                    expected: StatementExpect::Ok,
                })
                .collect::<Vec<_>>();
            let targets = simple_prefix_targets(&history).unwrap();
            assert_eq!(targets, BTreeSet::from(["unused".to_string()]));
            verify_setup_tables(&case, &case.setup_sql, &history, &targets)
                .await
                .unwrap();
            case.tables[0].rows.pop().unwrap();
            let error = verify_setup_tables(&case, &case.setup_sql, &history, &targets)
                .await
                .unwrap_err();
            assert!(ctas_adaptation_mismatch(&error.reason));
            case.tables[0].columns[0] = "wrong".into();
            let error = verify_setup_tables(&case, &case.setup_sql, &history, &targets)
                .await
                .unwrap_err();
            assert!(error.reason.starts_with(CTAS_SCHEMA_MISMATCH));
        }

        #[tokio::test]
        async fn simple_prefix_blocks_unadaptable_unused_table_and_keeps_first_taint() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("invalid.slt"),
                "statement ok\nCREATE TABLE unused (id BIGINT);\n\n\
                 statement ok\nINSERT INTO unused VALUES (1, 2);\n\n\
                 query I\nSELECT 1;\n----\n1\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("queries"), Some(&1));
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            assert_eq!(counts.get("passed"), None);
            assert_eq!(counts.get("isolated_pass"), None);
            let row = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .find(|row| row["kind"] == "query")
                .unwrap();
            assert_eq!(row["prior_setup_taint"]["statement_index"], 0);
            assert_eq!(row["prior_setup_taint"]["reason"], "unrelated_create");
            assert_eq!(row["selection_path"], "unverified_simple_prefix");
            assert_eq!(row["native_query_execution_attempted"], false);
        }

        #[tokio::test]
        async fn simple_prefix_never_clears_unverified_history() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            let create = "CREATE TABLE unused (id BIGINT);";
            let query = "query I\nSELECT 1;\n----\n1\n";
            for (file, expectation, extra) in [
                ("bad_count", "count 1", ""),
                (
                    "dml_count",
                    "ok",
                    "statement count 0\nINSERT INTO unused VALUES (1);\n\n",
                ),
                (
                    "setting",
                    "ok",
                    "statement ok\nSET datafusion.execution.target_partitions = 1;\n\n",
                ),
                (
                    "prior",
                    "ok",
                    "query T\nSHOW datafusion.execution.batch_size;\n----\nunknown\n\n",
                ),
            ] {
                fs::write(
                    root.join(format!("{file}.slt")),
                    format!("statement {expectation}\n{create}\n\n{extra}{query}"),
                )
                .unwrap();
            }
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("queries"), Some(&5));
            assert_eq!(counts.get("passed"), None);
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            assert_eq!(counts.get("isolated_pass"), Some(&4));
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "query" && row["sql"] == "SELECT 1;")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 4);
            for row in queries {
                assert_eq!(row["outcome"], "isolated_pass", "{row}");
                assert_eq!(row["prior_query_unverified"], row["root"] == "prior.slt");
                assert_eq!(row["prior_setup_unverified"], true);
                assert_eq!(row["prior_setup_taint"]["statement_index"], 0);
                assert_eq!(row["prior_setup_taint"]["sql"], create);
                assert_eq!(row["prior_setup_taint"]["reason"], "unrelated_create");
            }
        }

        #[tokio::test]
        async fn unrelated_drop_is_isolated_and_target_drop_is_blocked() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("drop.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nstatement ok\nDROP TABLE other;\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n\nstatement ok\nDROP TABLE users;\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            assert!(fs::read_to_string(report)
                .unwrap()
                .contains("target_drop_state_unverified"));
        }

        #[tokio::test]
        async fn literal_replacement_discards_prior_rows_and_preserves_nulls() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("replacement.slt"), "statement ok\nCREATE OR REPLACE TABLE t (id INT) AS VALUES (1), (2), (NULL);\n\nquery B\nSELECT id IN (1, NULL) FROM t WHERE id = 2;\n----\nNULL\n\nstatement ok\nCREATE OR REPLACE TABLE t (n BIGINT) AS VALUES (4), (4);\n\nquery I rowsort\nSELECT n FROM t;\n----\n4\n4\n").unwrap();
            let report = dir.path().join("out.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(
                counts.get("passed"),
                Some(&1),
                "{}",
                fs::read_to_string(&report).unwrap()
            );
            assert_eq!(counts.get("isolated_pass"), Some(&1));
        }

        #[tokio::test]
        async fn target_drop_recreate_replaces_schema_and_bag_state() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("recreate.slt"),
                "statement ok\nDROP TABLE IF EXISTS users;\n\nstatement ok\nCREATE TABLE users (id BIGINT) AS VALUES (1), (1), (2);\n\nstatement ok\nCREATE TABLE IF NOT EXISTS users (id BIGINT) AS VALUES (99);\n\nquery I rowsort\nSELECT id FROM users;\n----\n1\n1\n2\n\nstatement ok\nDROP TABLE users;\n\nstatement ok\nCREATE TABLE IF NOT EXISTS users (label TEXT) AS VALUES ('new'), ('new'), (NULL);\n\nstatement ok\nINSERT INTO users VALUES ('tail');\n\nquery T rowsort\nSELECT label FROM users;\n----\nNULL\nnew\nnew\ntail\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("isolated_pass"), Some(&2));
            assert_eq!(counts.get("passed"), None);
            assert_eq!(counts.get("adapter_blocked"), None);
            let query_records = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            for record in query_records {
                assert_eq!(record["prior_setup_unverified"], true);
                assert_eq!(record["prior_setup_taint"]["statement_index"], 2);
                assert_eq!(
                    record["prior_setup_taint"]["reason"],
                    "skipped_existing_if_not_exists"
                );
                assert_eq!(
                    record["prior_setup_taint"]["sql"],
                    "CREATE TABLE IF NOT EXISTS users (id BIGINT) AS VALUES (99);"
                );
            }
        }

        #[tokio::test]
        async fn pruned_invalid_old_insert_never_claims_faithful_pass() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("invalid-old-generation.slt"),
                "statement ok\nCREATE TABLE users (id BIGINT);\n\nstatement ok\nINSERT INTO users VALUES (CAST('not-an-int' AS BIGINT));\n\nstatement ok\nDROP TABLE users;\n\nstatement ok\nCREATE TABLE users (id BIGINT) AS VALUES (7);\n\nquery I rowsort\nSELECT id FROM users;\n----\n7\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            assert_eq!(counts.get("passed"), None);
            let query_record = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .find(|record| record["kind"] == "query")
                .unwrap();
            assert_eq!(query_record["prior_setup_unverified"], true);
            assert_eq!(query_record["prior_setup_taint"]["statement_index"], 2);
            assert_eq!(
                query_record["prior_setup_taint"]["sql"],
                "DROP TABLE users;"
            );
            assert_eq!(
                query_record["prior_setup_taint"]["reason"],
                "pruned_required_generation"
            );
            assert!(query_record["line"].as_u64().unwrap() > 8);
        }

        #[tokio::test]
        async fn dropping_one_required_relation_preserves_other_relation_bag() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("multi-relation.slt"),
                "statement ok\nCREATE TABLE left_rows (id BIGINT) AS VALUES (1);\n\nstatement ok\nCREATE TABLE right_rows (id BIGINT, tag TEXT) AS VALUES (7, 'a'), (7, 'a'), (7, NULL);\n\nstatement ok\nDROP TABLE left_rows;\n\nstatement ok\nCREATE TABLE left_rows (id BIGINT) AS VALUES (7);\n\nquery IT rowsort\nSELECT l.id, r.tag FROM left_rows AS l JOIN right_rows AS r ON l.id = r.id;\n----\n7 NULL\n7 a\n7 a\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            assert_eq!(counts.get("passed"), None);
            assert_eq!(counts.get("adapter_blocked"), None);
        }

        #[tokio::test]
        async fn scoped_insert_checks_the_whole_statement_before_reading_values() {
            let create = "CREATE TABLE t (id BIGINT)";
            let query = "SELECT id FROM t WHERE id = 1";
            let statement = |sql: &str| EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Ok,
                usable: true,
            };
            for sql in [
                "INSERT INTO t VALUES (1), (2) LIMIT 1",
                "INSERT INTO t VALUES (1), (2) OFFSET 1",
                "INSERT INTO t VALUES (1), (2) ORDER BY 1",
                "INSERT INTO t VALUES (1), (2) RETURNING id",
            ] {
                // A filter could hide a wrong input bag from the final oracle.
                assert!(matches!(parse_one(sql), Ok(Statement::Insert(_))), "{sql}");
                let history = [statement(create), statement(sql)];
                assert!(simple_prefix_targets(&history).is_none(), "{sql}");
                assert_eq!(
                    relation_scope(&history, query).await.unwrap_err(),
                    "required_insert_unsupported",
                    "{sql}"
                );
                let blocks = parse_slt(&format!(
                    "statement ok\n{create}\n\nstatement ok\n{sql}\n\nquery I\n{query}\n----\n1\n"
                ))
                .unwrap();
                let error = adapt_blocks_with_bindings(&blocks, None).unwrap_err();
                assert_eq!(error.sql, sql);
                assert!(error.reason.contains("only plain INSERT"), "{sql}");
            }
        }

        #[tokio::test]
        async fn expected_drop_requires_the_complete_original_table_state() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            let setup = "statement count 0\nCREATE TABLE t (id BIGINT);\n\n\
                         statement ok\nINSERT INTO t (id) VALUES (1), (2);\n\n";
            let query = "query I rowsort\nSELECT id FROM t;\n----\n1\n2\n";
            for (file, prefix, target) in [
                ("existing", "", "t"),
                ("absent", "", "missing"),
                (
                    "unrelated",
                    "statement ok\nCREATE TABLE other AS VALUES (1);\n\n",
                    "other",
                ),
                (
                    "unresolved",
                    "statement ok\nCREATE TABLE other AS SELECT 1;\n\n",
                    "missing",
                ),
                (
                    "invalid",
                    "statement ok\nINSERT INTO t VALUES (1, 2);\n\n",
                    "missing",
                ),
            ] {
                fs::write(
                    root.join(format!("{file}.slt")),
                    format!("{setup}{prefix}statement error\nDROP TABLE {target};\n\n{query}"),
                )
                .unwrap();
            }
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("queries"), Some(&5));
            assert_eq!(counts.get("passed"), Some(&1));
            assert_eq!(counts.get("adapter_blocked"), Some(&4));
            for line in fs::read_to_string(report).unwrap().lines() {
                let row: serde_json::Value = serde_json::from_str(line).unwrap();
                if row["kind"] != "query" {
                    continue;
                }
                let reason = match row["root"].as_str().unwrap() {
                    "absent.slt" => {
                        assert_eq!(row["outcome"], "passed", "{row}");
                        assert_eq!(row["native_query_execution_attempted"], true);
                        continue;
                    }
                    "existing.slt" | "unrelated.slt" => "prior_drop_expectation_unverified",
                    "unresolved.slt" | "invalid.slt" => "prior_drop_prefix_unverified",
                    _ => panic!("unexpected query: {row}"),
                };
                assert_eq!(row["outcome"], "adapter_blocked", "{row}");
                assert_eq!(row["native_attempted"], false, "{row}");
                assert!(row["detail"].as_str().unwrap().contains(reason), "{row}");
            }
        }

        #[tokio::test]
        async fn expected_error_drop_is_replayed_before_followup() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("expected-drop-error.slt"),
                "statement error\nDROP TABLE absent;\n\nstatement ok\nCREATE TABLE users AS VALUES (1);\n\nquery I\nSELECT * FROM users;\n----\n1\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("adapter_blocked"), None);
            assert_eq!(counts.get("passed"), Some(&1));
            assert!(!fs::read_to_string(report)
                .unwrap()
                .contains("unreplayed_session_state"));
        }

        #[tokio::test]
        async fn integer_projection_uses_adapter_output_schema() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("projection.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2),(2,3);\n\nquery I rowsort\nselect column1 from users;\n----\n1\n2\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(
                counts.get("passed").copied().unwrap_or(0)
                    + counts.get("admission_rejected").copied().unwrap_or(0),
                1
            );
        }

        #[tokio::test]
        async fn signed_zero_predicates_compare_both_zeros_and_order_nan() {
            // DataFusion 56 simplify_predicates.slt:343–362. Keep the NaN row:
            // a comparison error on it fails ingestion even for an empty result.
            let fixture = "statement ok
CREATE TABLE signed_zero(label VARCHAR, f DOUBLE) AS VALUES
  ('positive zero', 0.0),
  ('negative zero', -0.0),
  ('NaN', arrow_cast('NaN', 'Float64'));

query T rowsort
SELECT label FROM signed_zero WHERE f = -0.0 AND f >= 0.0;
----
negative zero
positive zero

query T
SELECT label FROM signed_zero WHERE f = 0.0 AND f != -0.0;
----

query T
SELECT label FROM signed_zero WHERE f > -0.0 AND f >= 0.0;
----
NaN
";
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("signed_zero.slt"), fixture).unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            let output = fs::read_to_string(report).unwrap();
            assert_eq!(counts.get("passed"), Some(&3), "{output}");
            let queries = output
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 3);
            for query in queries {
                assert_eq!(query["native_query_execution_attempted"], true, "{query}");
                assert_eq!(query["outcome"], "passed", "{query}");
            }
        }

        #[tokio::test]
        async fn inventory_runs_filtered_projection_and_group_aggregate() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("mixed.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,10),(2,10),(3,20);\n\nquery II rowsort\nSELECT column1, column2 + 1 AS adjusted FROM users WHERE column2 >= 10;\n----\n1 11\n2 11\n3 21\n\nquery III rowsort\nSELECT column2, SUM(column1) AS total, COUNT(*) AS n FROM users GROUP BY column2;\n----\n10 3 2\n20 3 1\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("passed"), Some(&2));
        }

        #[tokio::test]
        #[ignore = "explicit full public suite inventory"]
        async fn official_suite_inventory() {
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(
                    "../../target/datafusion-slt-55.1.0/pinned/datafusion/sqllogictest/test_files",
                )
                .canonicalize()
                .expect("extract pinned DataFusion 55.1.0 test_files first");
            validate_official_corpus(&root)
                .expect("pinned DataFusion 55.1.0 corpus provenance check failed");
            let report = PathBuf::from(
            std::env::var_os("VELORIX_SLT_REPORT")
                .expect("set VELORIX_SLT_REPORT to a new absolute path or a path relative to the test working directory"),
        );
            let totals = inventory(&root, &report)
                .await
                .expect("SLT inventory failed");
            assert!(totals.get("passed").copied().unwrap_or(0) >= 1);
        }

        #[tokio::test]
        #[ignore = "explicit full public DataFusion 56.0.0 suite inventory"]
        async fn official_suite_inventory_56() {
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(
                    "../../target/datafusion-slt-56.0.0/pinned/datafusion/sqllogictest/test_files",
                )
                .canonicalize()
                .expect("extract pinned DataFusion 56.0.0 test_files first");
            validate_official_corpus_56(&root)
                .expect("pinned DataFusion 56.0.0 corpus provenance check failed");
            let report = PathBuf::from(
                std::env::var_os("VELORIX_SLT_REPORT")
                    .expect("set VELORIX_SLT_REPORT to a new report path"),
            );
            let mut plans = std::env::var_os("VELORIX_SLT_EXPLAIN_REPORT")
                .map(|path| ExplainReport::create(Path::new(&path)));
            let inventory_result = inventory_impl(&root, &report, None, None, plans.as_mut()).await;
            // Always flush both reports. Never mask an original inventory failure
            // with the independent plan-string gate.
            let plans_complete = plans.is_none_or(ExplainReport::finish);
            let totals = inventory_result.expect("SLT inventory failed");
            assert!(
                plans_complete,
                "unverified EXPLAIN strings or expected errors"
            );
            assert_eq!(totals.get("root_files"), Some(&OFFICIAL_56_ROOT_COUNT));
            assert_eq!(totals.get("parse_success"), Some(&OFFICIAL_56_ROOT_COUNT));
            assert!(totals.get("passed").copied().unwrap_or(0) >= 1);
        }

        #[tokio::test]
        #[ignore = "explicit pinned single-file diagnostic; not a corpus gate"]
        async fn official_single_root_diagnostic() {
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(
                    "../../target/datafusion-slt-55.1.0/pinned/datafusion/sqllogictest/test_files",
                )
                .canonicalize()
                .unwrap();
            validate_official_corpus(&root).unwrap();
            let only = std::env::var("VELORIX_SLT_SINGLE_ROOT").unwrap();
            let report = PathBuf::from(std::env::var_os("VELORIX_SLT_REPORT").unwrap());
            let totals = inventory_filtered(&root, &report, Some(&only))
                .await
                .unwrap();
            assert_eq!(totals.get("root_files"), Some(&1));
            assert_eq!(totals.get("parse_success"), Some(&1));
            assert!(totals.get("queries").copied().unwrap_or(0) > 0);
        }

        fn pinned_root_56(only: &str) -> bool {
            // Exact manifest spelling, not Path equality (which normalizes e.g. "//").
            only.ends_with(".slt")
                && include_str!("fixtures/datafusion-56.0.0.files.sha256")
                    .lines()
                    .take(OFFICIAL_56_ROOT_COUNT)
                    .any(|line| {
                        line.split_once("  datafusion/sqllogictest/test_files/")
                            .is_some_and(|(_, name)| name == only)
                    })
        }

        #[test]
        fn single_root_56_requires_one_exact_manifest_root() {
            assert!(pinned_root_56("array/array_filter.slt"));
            for invalid in [
                "",
                "/array/array_filter.slt",
                "../array/array_filter.slt",
                "array/./array_filter.slt",
                "array//array_filter.slt",
                "array/*.slt",
                "array/not_in_manifest.slt",
                "array/array_filter.slt\narray/array_first.slt",
                "tpch/plans/q9.slt.part",
            ] {
                assert!(!pinned_root_56(invalid), "{invalid:?}");
            }
        }

        #[tokio::test]
        #[ignore = "explicit pinned DataFusion 56.0.0 single-file diagnostic; not a corpus gate"]
        async fn official_single_root_diagnostic_56() {
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(
                    "../../target/datafusion-slt-56.0.0/pinned/datafusion/sqllogictest/test_files",
                )
                .canonicalize()
                .expect("extract pinned DataFusion 56.0.0 test_files first");
            validate_official_corpus_56(&root)
                .expect("pinned DataFusion 56.0.0 corpus provenance check failed");
            let only = std::env::var("VELORIX_SLT_SINGLE_ROOT").expect("set one pinned .slt root");
            assert!(pinned_root_56(&only), "not a pinned 56.0.0 root: {only:?}");
            let report = PathBuf::from(
                std::env::var_os("VELORIX_SLT_REPORT").expect("set a new report path"),
            );
            let mut plans = std::env::var_os("VELORIX_SLT_EXPLAIN_REPORT")
                .map(|path| ExplainReport::create(Path::new(&path)));
            let result = inventory_impl(&root, &report, Some(&only), None, plans.as_mut()).await;
            // A focused replay is useful for comparing prior errors, but never
            // emit the complete-corpus summary or assert qualification here.
            if let Some(mut plans) = plans {
                plans.out.flush().unwrap();
                println!(
                    "single-root EXPLAIN diagnostics for {only}: {:?}",
                    plans.counts
                );
            }
            let totals = result.unwrap();
            assert_eq!(totals.get("root_files"), Some(&1));
            assert_eq!(totals.get("parse_success"), Some(&1));
            assert!(totals.get("queries").copied().unwrap_or(0) > 0);
        }

        #[tokio::test]
        #[ignore = "explicit public order.slt reproduction"]
        async fn official_order_relation_case() {
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(
                    "../../target/datafusion-slt-55.1.0/pinned/datafusion/sqllogictest/test_files",
                )
                .canonicalize()
                .unwrap();
            let report = PathBuf::from(
                std::env::var_os("VELORIX_SLT_REPORT").expect("set a new absolute report path"),
            );
            inventory_filtered(&root, &report, Some("order.slt"))
                .await
                .unwrap();
            let output = fs::read_to_string(report).unwrap();
            for line in [438, 466] {
                let found = output
                    .lines()
                    .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                    .any(|row| {
                        row["kind"] == "query"
                            && row["line"] == line
                            && row["outcome"] == "isolated_pass"
                    });
                assert!(
                    found,
                    "official order.slt query at {line} was not an isolated pass"
                );
            }
        }

        #[tokio::test]
        async fn occurrence_selector_rejects_invalid_and_marks_omitted_history() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("root");
            fs::create_dir(&root).unwrap();
            let source = b"query I\nSELECT 1;\n----\n1\n\nquery I\nSELECT 1;\n----\n1\n\nquery R\nSELECT random();\n----\n0\n";
            fs::write(root.join("one.slt"), source).unwrap();
            let hash = corpus_sha256_hex(source);
            let chosen = Occurrence {
                root: "one.slt",
                index: 1,
                line: 6,
                sha256: &hash,
            };
            let summary = inventory_occurrences(
                &root,
                &dir.path().join("partial.jsonl"),
                std::slice::from_ref(&chosen),
            )
            .await
            .unwrap();
            assert_eq!(summary.get("occurrence_seen"), Some(&2));
            assert_eq!(summary.get("occurrence_selected"), Some(&1));
            assert_eq!(summary.get("occurrence_omitted"), Some(&1));
            assert_eq!(summary.get("unscanned_raw_records"), Some(&1));
            let report = fs::read_to_string(dir.path().join("partial.jsonl")).unwrap();
            let rows: Vec<serde_json::Value> = report
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            let selected = rows
                .iter()
                .find(|row| row["kind"] == "query" && row["index"] == 1)
                .unwrap();
            assert_ne!(
                selected["outcome"], "passed",
                "omitted earlier query cannot be faithful"
            );
            assert!(rows.iter().any(|row| row["kind"] == "partial_scope"));
            assert!(
                inventory_occurrences(&root, &dir.path().join("empty.jsonl"), &[])
                    .await
                    .is_err()
            );
            let wrong_hash = Occurrence {
                sha256: "wrong",
                ..chosen.clone()
            };
            assert!(
                inventory_occurrences(&root, &dir.path().join("hash.jsonl"), &[wrong_hash])
                    .await
                    .is_err()
            );
            let included = b"include missing.slt\n";
            fs::write(root.join("included.slt"), included).unwrap();
            let included_hash = corpus_sha256_hex(included);
            let include_case = Occurrence {
                root: "included.slt",
                index: 0,
                line: 1,
                sha256: &included_hash,
            };
            assert!(inventory_occurrences(
                &root,
                &dir.path().join("include.jsonl"),
                &[include_case]
            )
            .await
            .is_err());
            assert!(inventory_occurrences(
                &root,
                &dir.path().join("duplicate.jsonl"),
                &[chosen.clone(), chosen.clone()]
            )
            .await
            .is_err());
            let wrong = Occurrence {
                line: 7,
                ..chosen.clone()
            };
            assert!(
                inventory_occurrences(&root, &dir.path().join("wrong.jsonl"), &[wrong])
                    .await
                    .is_err()
            );
            let unknown = Occurrence {
                root: "missing.slt",
                ..chosen
            };
            assert!(
                inventory_occurrences(&root, &dir.path().join("missing.jsonl"), &[unknown])
                    .await
                    .is_err()
            );
            let unsafe_source =
                b"query I\nDELETE FROM items;\n----\n0\n\nquery I\nSELECT 1;\n----\n1\n";
            fs::write(root.join("unsafe.slt"), unsafe_source).unwrap();
            let unsafe_hash = corpus_sha256_hex(unsafe_source);
            let unsafe_chosen = Occurrence {
                root: "unsafe.slt",
                index: 1,
                line: 6,
                sha256: &unsafe_hash,
            };
            let unsafe_totals =
                inventory_occurrences(&root, &dir.path().join("unsafe.jsonl"), &[unsafe_chosen])
                    .await
                    .unwrap();
            assert_eq!(unsafe_totals.get("occurrence_blocked"), Some(&1));
            assert_eq!(unsafe_totals.get("occurrence_executed"), Some(&0));
            let unsafe_report = fs::read_to_string(dir.path().join("unsafe.jsonl")).unwrap();
            let unsafe_rows: Vec<serde_json::Value> = unsafe_report
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            let selected = unsafe_rows
                .iter()
                .find(|row| row["kind"] == "query" && row["index"] == 1)
                .unwrap();
            assert_eq!(selected["detail"], "unreplayed_session_state");
            assert_eq!(selected["first_session_taint"]["record_index"], 0);
            assert_eq!(selected["native_query_execution_attempted"], false);
            assert!(unsafe_rows
                .iter()
                .any(|row| row["kind"] == "partial_execution"
                    && row["status"] == "no_native_query_executed"
                    && row["qualification"] == false));
            let skip_source = b"skipif Datafusion\nquery I\nSELECT 1;\n----\n1\n";
            fs::write(root.join("skip.slt"), skip_source).unwrap();
            let skip_hash = corpus_sha256_hex(skip_source);
            let skip_case = Occurrence {
                root: "skip.slt",
                index: 1,
                line: 2,
                sha256: &skip_hash,
            };
            let skip_totals =
                inventory_occurrences(&root, &dir.path().join("skip.jsonl"), &[skip_case])
                    .await
                    .unwrap();
            assert_eq!(skip_totals.get("occurrence_skipped"), Some(&1));
            assert_eq!(skip_totals.get("occurrence_executed"), Some(&0));
            let skip_report = fs::read_to_string(dir.path().join("skip.jsonl")).unwrap();
            assert!(skip_report.contains("no_native_query_executed"));
            let snap = b"query I\nSELECT 1;\n----\n1\n";
            fs::write(root.join("snapshot.slt"), snap).unwrap();
            let snap_hash = corpus_sha256_hex(snap);
            let snap_cases = [Occurrence {
                root: "snapshot.slt",
                index: 0,
                line: 1,
                sha256: &snap_hash,
            }];
            let prepared = prepare_occurrences(&root, &snap_cases).unwrap();
            fs::write(root.join("snapshot.slt"), b"include never-open.slt\n").unwrap();
            inventory_prepared(&root, &dir.path().join("snapshot.jsonl"), prepared)
                .await
                .unwrap();
            let report = fs::read_to_string(dir.path().join("snapshot.jsonl")).unwrap();
            let records: Vec<serde_json::Value> = report
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            let query = records.iter().find(|row| row["kind"] == "query").unwrap();
            assert_eq!(query["sql"], "SELECT 1;");
            assert_eq!(
                records
                    .iter()
                    .find(|row| row["kind"] == "partial_scope")
                    .unwrap()["occurrences"][0]["sha256"],
                snap_hash
            );
        }

        #[tokio::test]
        #[ignore = "explicit partial original SLT ignore-marker diagnostic"]
        async fn official_ignore_marker_seven_occurrences() {
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(
                    "../../target/datafusion-slt-55.1.0/pinned/datafusion/sqllogictest/test_files",
                )
                .canonicalize()
                .unwrap();
            let report = PathBuf::from(
                std::env::var_os("VELORIX_SLT_REPORT").expect("set a new report path"),
            );
            let cases = [
                (5, 25),
                (6, 30),
                (7, 35),
                (8, 40),
                (9, 45),
                (10, 50),
                (11, 55),
            ]
            .map(|(index, line)| Occurrence {
                root: "slt_features.slt",
                index,
                line,
                sha256: "0d2031a5d786f8a79a56524283622e8cd3b03db3c3dc04a9310a2042a0181eaa",
            });
            let prepared = prepare_occurrences(&root, &cases).unwrap();
            let records = &prepared.roots.get("slt_features.slt").unwrap().records;
            let original = cases
                .iter()
                .map(|case| match &records[case.index] {
                    Record::Query { sql, expected, .. } => (sql.clone(), format!("{expected:?}")),
                    _ => panic!("selected occurrence is not a query"),
                })
                .collect::<Vec<_>>();
            let result = inventory_prepared(&root, &report, prepared).await;
            let rows = fs::read_to_string(&report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .collect::<Vec<_>>();
            let partial = rows
                .iter()
                .find(|row| row["kind"] == "partial_execution")
                .unwrap();
            assert_eq!(partial["qualification"], false);
            let selected_rows = rows
                .iter()
                .filter(|row| row["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(selected_rows.len(), cases.len());
            for (case, (sql, expected)) in cases.iter().zip(&original) {
                let row = selected_rows
                    .iter()
                    .find(|row| {
                        row["root"] == case.root && row["index"].as_u64() == Some(case.index as u64)
                    })
                    .expect("missing selected query");
                assert_eq!(row["line"].as_u64(), Some(case.line as u64));
                assert_eq!(row["sql"].as_str(), Some(sql.as_str()));
                assert_eq!(row["expected"].as_str(), Some(expected.as_str()));
                assert!(row.get("first_omitted_query").is_some());
                assert!(row.get("prior_setup_taint").is_some());
                assert!(row["first_omitted_query"].is_null());
                assert!(row["prior_setup_taint"].is_null());
                assert_eq!(row["prior_setup_unverified"], false);
                assert!(row
                    .get("first_session_taint")
                    .is_none_or(serde_json::Value::is_null));
                assert!(row
                    .get("session_profile_taint")
                    .is_none_or(serde_json::Value::is_null));
                assert_eq!(row["selection_path"], "strict_prefix_dependency_filtered");
                assert_eq!(
                    row["outcome"], "passed",
                    "{}:{}: {}",
                    case.root, case.index, row["detail"]
                );
                let native = row["native_attempted"].as_bool().unwrap();
                let admission = row["native_admission_attempted"].as_bool().unwrap();
                let execution = row["native_query_execution_attempted"].as_bool().unwrap();
                assert!(native && admission && execution);
                eprintln!(
                    "{}:{} outcome={} detail={} native={} admission={} execution={} setup_taint={} session_taint={} first_omitted={}",
                    case.root,
                    case.index,
                    row["outcome"],
                    row["detail"],
                    native,
                    admission,
                    execution,
                    row["prior_setup_taint"],
                    row["first_session_taint"],
                    row["first_omitted_query"]
                );
            }
            let totals = result.unwrap();
            assert_eq!(totals.get("occurrence_selected"), Some(&7));
            assert_eq!(totals.get("occurrence_executed"), Some(&7));
            assert_eq!(totals.get("passed"), Some(&7));
            assert_eq!(totals.get("occurrence_omitted"), Some(&0));
            assert!(totals.get("unscanned_raw_records").copied().unwrap_or(0) > 0);
        }

        #[tokio::test]
        #[ignore = "explicit partial original quantile VALUES diagnostic"]
        async fn official_quantile_values_five_occurrences() {
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(
                    "../../target/datafusion-slt-55.1.0/pinned/datafusion/sqllogictest/test_files",
                )
                .canonicalize()
                .unwrap();
            let report = PathBuf::from(
                std::env::var_os("VELORIX_SLT_REPORT").expect("set a new report path"),
            );
            let cases =
                [(13, 128), (14, 134), (15, 140), (16, 146), (17, 152)].map(|(index, line)| {
                    Occurrence {
                        root: "aggregate.slt",
                        index,
                        line,
                        sha256: "44cfc7980db9c87d6fe7b99bdbb1b0e6abc5432fd65eef3492d1c0059502a57d",
                    }
                });
            let prepared = prepare_occurrences(&root, &cases).unwrap();
            let original_records = &prepared.roots.get("aggregate.slt").unwrap().records;
            let original = cases
                .iter()
                .map(|case| match &original_records[case.index] {
                    Record::Query { sql, expected, .. } => (sql.clone(), format!("{expected:?}")),
                    _ => panic!("selected occurrence is not a query"),
                })
                .collect::<Vec<_>>();
            let result = inventory_prepared(&root, &report, prepared).await;
            let rows = fs::read_to_string(&report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .collect::<Vec<_>>();
            let partial = rows
                .iter()
                .find(|row| row["kind"] == "partial_execution")
                .unwrap();
            assert_eq!(partial["qualification"], false);
            let selected_rows = rows
                .iter()
                .filter(|row| row["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(selected_rows.len(), cases.len());
            for (case, (sql, expected)) in cases.iter().zip(&original) {
                let row = selected_rows
                    .iter()
                    .find(|row| {
                        row["root"] == case.root && row["index"].as_u64() == Some(case.index as u64)
                    })
                    .expect("missing selected query");
                assert_eq!(row["line"].as_u64(), Some(case.line as u64));
                assert_eq!(row["sql"].as_str(), Some(sql.as_str()));
                assert_eq!(row["expected"].as_str(), Some(expected.as_str()));
                assert!(row.get("first_omitted_query").is_some());
                assert!(row.get("prior_setup_taint").is_some());
                let native = row["native_attempted"].as_bool().unwrap();
                let admission = row["native_admission_attempted"].as_bool().unwrap();
                let execution = row["native_query_execution_attempted"].as_bool().unwrap();
                assert!(!execution || (native && admission));
                if row["outcome"] == "admission_rejected" {
                    assert!(native && admission && !execution);
                }
                if row["outcome"] == "passed" || row["outcome"] == "isolated_pass" {
                    assert!(execution);
                }
                if !row["first_omitted_query"].is_null() || row["prior_setup_unverified"] == true {
                    assert_ne!(row["outcome"], "passed");
                }
                if row["detail"] == "unreplayed_session_state" {
                    assert!(row["first_session_taint"].is_object());
                }
                eprintln!(
                    "{}:{} outcome={} detail={} native={} admission={} execution={} setup_taint={} session_taint={} first_omitted={}",
                    case.root,
                    case.index,
                    row["outcome"],
                    row["detail"],
                    native,
                    admission,
                    execution,
                    row["prior_setup_taint"],
                    row["first_session_taint"],
                    row["first_omitted_query"]
                );
            }
            assert_eq!(result.unwrap().get("occurrence_selected"), Some(&5));
        }

        #[tokio::test]
        #[ignore = "explicit partial original CTAS diagnostic"]
        async fn official_ctas_three_occurrences() {
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(
                    "../../target/datafusion-slt-55.1.0/pinned/datafusion/sqllogictest/test_files",
                )
                .canonicalize()
                .unwrap();
            let report = PathBuf::from(
                std::env::var_os("VELORIX_SLT_REPORT").expect("set a new report path"),
            );
            let cases = [
                Occurrence {
                    root: "union.slt",
                    index: 30,
                    line: 172,
                    sha256: "f16df8c52ccb0d9e6ad7580e289f152f45a80fff6a8a941b581c0d47573f83c4",
                },
                Occurrence {
                    root: "aggregate.slt",
                    index: 342,
                    line: 1500,
                    sha256: "44cfc7980db9c87d6fe7b99bdbb1b0e6abc5432fd65eef3492d1c0059502a57d",
                },
                Occurrence {
                    root: "aggregate.slt",
                    index: 353,
                    line: 1547,
                    sha256: "44cfc7980db9c87d6fe7b99bdbb1b0e6abc5432fd65eef3492d1c0059502a57d",
                },
            ];
            let totals = inventory_occurrences(&root, &report, &cases).await.unwrap();
            assert_eq!(totals.get("occurrence_selected"), Some(&3));
        }

        #[tokio::test]
        #[ignore = "explicit partial original CTAS and live SELECT INTO diagnostic"]
        async fn official_ctas_and_live_into_five_occurrences() {
            let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join(
                    "../../target/datafusion-slt-55.1.0/pinned/datafusion/sqllogictest/test_files",
                )
                .canonicalize()
                .unwrap();
            let report = PathBuf::from(
                std::env::var_os("VELORIX_SLT_REPORT").expect("set a new report path"),
            );
            let cases = [
                Occurrence {
                    root: "union.slt",
                    index: 30,
                    line: 172,
                    sha256: "f16df8c52ccb0d9e6ad7580e289f152f45a80fff6a8a941b581c0d47573f83c4",
                },
                Occurrence {
                    root: "aggregate.slt",
                    index: 342,
                    line: 1500,
                    sha256: "44cfc7980db9c87d6fe7b99bdbb1b0e6abc5432fd65eef3492d1c0059502a57d",
                },
                Occurrence {
                    root: "aggregate.slt",
                    index: 346,
                    line: 1518,
                    sha256: "44cfc7980db9c87d6fe7b99bdbb1b0e6abc5432fd65eef3492d1c0059502a57d",
                },
                Occurrence {
                    root: "aggregate.slt",
                    index: 347,
                    line: 1524,
                    sha256: "44cfc7980db9c87d6fe7b99bdbb1b0e6abc5432fd65eef3492d1c0059502a57d",
                },
                Occurrence {
                    root: "aggregate.slt",
                    index: 353,
                    line: 1547,
                    sha256: "44cfc7980db9c87d6fe7b99bdbb1b0e6abc5432fd65eef3492d1c0059502a57d",
                },
            ];
            let prepared = prepare_occurrences(&root, &cases).unwrap();
            let records = &prepared.roots.get("aggregate.slt").unwrap().records;
            let Some(Record::Statement {
                loc: setup_location,
                sql: original_setup,
                ..
            }) = records.get(345)
            else {
                panic!("missing original SELECT INTO")
            };
            assert_eq!(setup_location.line().to_string(), "1510");
            let Some(Record::Query {
                sql: original_query,
                ..
            }) = records.get(347)
            else {
                panic!("missing original global MEDIAN")
            };
            let original_setup = original_setup.clone();
            let original_query = original_query.clone();
            let totals = inventory_prepared(&root, &report, prepared).await;
            let records = fs::read_to_string(&report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["kind"] == "query")
                .collect::<Vec<_>>();
            for case in &cases {
                let row = records
                    .iter()
                    .find(|row| row["root"] == case.root && row["index"] == case.index)
                    .expect("missing selected record");
                eprintln!(
                    "{}:{} outcome={} detail={} native_attempted={} setup_taint={} session_taint={} first_omitted={}",
                    case.root,
                    case.index,
                    row["outcome"],
                    row["detail"],
                    row["native_query_execution_attempted"],
                    row["prior_setup_taint"],
                    row["first_session_taint"],
                    row["first_omitted_query"]
                );
            }
            let history = [EarlierStatement {
                sql: original_setup.clone(),
                expected: StatementExpect::Ok,
                usable: true,
            }];
            let (native_setup, oracle_setup, taint, _) =
                relation_scope(&history, &original_query).await.unwrap();
            assert_eq!(native_setup, std::slice::from_ref(&original_setup));
            assert_eq!(oracle_setup, std::slice::from_ref(&original_setup));
            assert!(taint.is_none());
            let blocks = [
                SlTBlock::Statement {
                    header: "statement ok".into(),
                    sql: original_setup.clone(),
                },
                SlTBlock::TypedQuery {
                    header: "query R".into(),
                    sql: original_query,
                    expected: Vec::new(),
                    raw_expected: Vec::new(),
                },
            ];
            let staged = adapt_blocks_with_native_ctas(&blocks).await.unwrap();
            assert_eq!(staged.setup_sql, [original_setup]);
            assert_eq!(staged.tables.len(), 1);
            assert_eq!(
                staged.tables[0].types,
                [SltColumnType::Text, SltColumnType::Float64]
            );
            assert_eq!(totals.unwrap().get("occurrence_selected"), Some(&5));
        }

        async fn inventory(root: &Path, report: &Path) -> Result<BTreeMap<String, usize>, String> {
            inventory_filtered(root, report, None).await
        }

        #[derive(Clone)]
        struct Occurrence<'a> {
            root: &'a str,
            index: usize,
            line: usize,
            sha256: &'a str,
        }

        struct PreparedRoot {
            sha256: String,
            records: Vec<Record<SltType>>,
        }

        struct PreparedSelection<'a> {
            occurrences: Vec<Occurrence<'a>>,
            roots: BTreeMap<String, PreparedRoot>,
        }

        fn prepare_occurrences<'a>(
            root: &Path,
            occurrences: &[Occurrence<'a>],
        ) -> Result<PreparedSelection<'a>, String> {
            if occurrences.is_empty() {
                return Err("empty occurrence selector".into());
            }
            let mut keys = BTreeSet::new();
            let mut roots = BTreeMap::<String, PreparedRoot>::new();
            for occurrence in occurrences {
                if !keys.insert((occurrence.root, occurrence.index)) {
                    return Err("duplicate occurrence selector".into());
                }
                let relative = Path::new(occurrence.root);
                if relative.components().count() != 1
                    || !matches!(
                        relative.components().next(),
                        Some(std::path::Component::Normal(_))
                    )
                {
                    return Err("unsupported occurrence root".into());
                }
                if !roots.contains_key(occurrence.root) {
                    let path = root.join(relative);
                    if path
                        .symlink_metadata()
                        .map_err(|e| e.to_string())?
                        .file_type()
                        .is_symlink()
                    {
                        return Err("symlink occurrence root".into());
                    }
                    let bytes = fs::read(&path).map_err(|e| e.to_string())?;
                    let sha256 = corpus_sha256_hex(&bytes);
                    if sha256 != occurrence.sha256 {
                        return Err("occurrence source hash mismatch".into());
                    }
                    let raw = std::str::from_utf8(&bytes).map_err(|e| e.to_string())?;
                    let records = sqllogictest::parse_with_name::<SltType>(
                        raw,
                        path.to_string_lossy().into_owned(),
                    )
                    .map_err(|e| e.to_string())?;
                    if records
                        .iter()
                        .any(|record| matches!(record, Record::Include { .. }))
                    {
                        return Err("included roots are unsupported for partial selection".into());
                    }
                    roots.insert(occurrence.root.to_owned(), PreparedRoot { sha256, records });
                }
                let prepared_root = roots.get(occurrence.root).expect("root was prepared");
                if prepared_root.sha256 != occurrence.sha256 {
                    return Err("occurrence source hash mismatch".into());
                }
                match prepared_root.records.get(occurrence.index) {
                    Some(Record::Query { loc, .. })
                        if loc.line().to_string() == occurrence.line.to_string() => {}
                    _ => return Err("occurrence identity mismatch".into()),
                }
            }
            Ok(PreparedSelection {
                occurrences: occurrences.to_vec(),
                roots,
            })
        }

        async fn inventory_prepared(
            root: &Path,
            report: &Path,
            prepared: PreparedSelection<'_>,
        ) -> Result<BTreeMap<String, usize>, String> {
            inventory_impl(root, report, None, Some(prepared), None).await
        }

        async fn inventory_occurrences(
            root: &Path,
            report: &Path,
            occurrences: &[Occurrence<'_>],
        ) -> Result<BTreeMap<String, usize>, String> {
            let prepared = prepare_occurrences(root, occurrences)?;
            inventory_prepared(root, report, prepared).await
        }

        async fn inventory_filtered(
            root: &Path,
            report: &Path,
            only: Option<&str>,
        ) -> Result<BTreeMap<String, usize>, String> {
            inventory_impl(root, report, only, None, None).await
        }

        async fn inventory_impl(
            root: &Path,
            report: &Path,
            only: Option<&str>,
            mut prepared: Option<PreparedSelection<'_>>,
            mut plan_report: Option<&mut ExplainReport>,
        ) -> Result<BTreeMap<String, usize>, String> {
            let occurrence_snapshot = prepared.as_ref().map(|item| item.occurrences.clone());
            let occurrences = occurrence_snapshot.as_deref();
            let file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(report)
                .map_err(|error| {
                    format!("cannot create new report {}: {error}", report.display())
                })?;
            let mut out = BufWriter::new(file);
            let mut paths = Vec::new();
            if let Some(items) = occurrences {
                let roots = items.iter().map(|item| item.root).collect::<BTreeSet<_>>();
                paths.extend(roots.into_iter().map(|name| root.join(name)));
            } else {
                discover(root, &mut paths).unwrap();
            }
            if let Some(only) = only {
                emit(
                    &mut out,
                    json!({"kind":"partial_scope","complete_corpus":false,"single_root":only}),
                );
                paths.retain(|path| {
                    path.strip_prefix(root)
                        .is_ok_and(|relative| relative == Path::new(only))
                });
            }
            if let Some(occurrences) = occurrences {
                paths.retain(|path| {
                    path.strip_prefix(root).is_ok_and(|relative| {
                        occurrences
                            .iter()
                            .any(|item| relative == Path::new(item.root))
                    })
                });
                emit(
                    &mut out,
                    json!({"kind":"partial_scope", "complete_corpus":false,
                    "occurrences":occurrences.iter().map(|item| json!({"root":item.root,"index":item.index,"line":item.line,"sha256":item.sha256})).collect::<Vec<_>>() }),
                );
            }
            paths.sort();
            let mut totals = BTreeMap::<String, usize>::new();
            totals.insert("root_files".into(), paths.len());
            totals.insert("parse_success".into(), 0);
            totals.insert("parse_failed".into(), 0);
            if occurrences.is_some() {
                totals.insert("occurrence_seen".into(), 0);
                totals.insert("occurrence_selected".into(), 0);
                totals.insert("occurrence_omitted".into(), 0);
                totals.insert("occurrence_executed".into(), 0);
                totals.insert("occurrence_skipped".into(), 0);
                totals.insert("occurrence_blocked".into(), 0);
                totals.insert("occurrence_admission_rejected".into(), 0);
                totals.insert("unscanned_raw_records".into(), 0);
            }
            let mut seen = BTreeSet::new();
            let mut canonical_sources = BTreeMap::<String, PathBuf>::new();
            for path in paths {
                let root_file = path
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .to_string();
                let required_session = required_file_session(Path::new(&root_file));
                let parsed = if let Some(prepared) = prepared.as_mut() {
                    Ok(prepared
                        .roots
                        .remove(&root_file)
                        .ok_or_else(|| "prepared root missing".to_string())?
                        .records)
                } else {
                    sqllogictest::parse_file::<SltType>(&path).map_err(|error| error.to_string())
                };
                let records = match parsed {
                    Ok(records) => {
                        *totals.entry("parse_success".into()).or_default() += 1;
                        records
                    }
                    Err(error) => {
                        *totals.entry("parse_failed".into()).or_default() += 1;
                        emit(
                            &mut out,
                            json!({"kind":"file", "root":root_file, "parse":"failed", "error":error.to_string(), "query_count":"unknown"}),
                        );
                        continue;
                    }
                };
                let mut file_counts = BTreeMap::<&str, usize>::new();
                let mut include_stack = Vec::<String>::new();
                let mut prior_statements = Vec::<(String, bool)>::new();
                let mut oracle_setup = Vec::<String>::new();
                let mut history = Vec::<EarlierStatement>::new();
                let mut plan_copies = plan_report
                    .as_ref()
                    .and_then(|_| explain_copy_history_56::Prefix::new(&records));
                let mut independent_copy_io = IndependentCopyIo56::default();
                let mut generic_settings = 0_usize;
                let mut tainted = false;
                let mut first_session_taint = None;
                let mut prior_query_unverified = false;
                let mut first_omitted_query = None;
                let mut halted = false;
                let mut global_sort = None;
                let mut global_result = None;
                let mut hash_threshold = 0;
                let last_selected = occurrences.and_then(|items| {
                    items
                        .iter()
                        .filter(|item| item.root == root_file)
                        .map(|item| item.index)
                        .max()
                });
                for (index, record) in records.iter().enumerate() {
                    if last_selected.is_some_and(|last| index > last) {
                        *totals.entry("unscanned_raw_records".into()).or_default() +=
                            records.len() - index;
                        break;
                    }
                    match record {
                        Record::Include { loc, filename } => {
                            *file_counts.entry("include_directives").or_default() += 1;
                            emit(
                                &mut out,
                                json!({"kind":"include", "root":root_file, "location":loc.to_string(), "pattern":filename, "expansion":"parser_attempted", "stack":include_stack}),
                            );
                        }
                        Record::Injected(Injected::BeginInclude(name)) => {
                            *file_counts.entry("include_expansions").or_default() += 1;
                            include_stack.push(name.clone());
                        }
                        Record::Injected(Injected::EndInclude(_)) => {
                            include_stack.pop();
                        }
                        Record::Statement {
                            loc,
                            conditions,
                            connection,
                            sql,
                            expected,
                            retry,
                        } => {
                            *file_counts.entry("statements").or_default() += 1;
                            if !conditions.is_empty() {
                                *file_counts.entry("conditional_statements").or_default() += 1;
                            }
                            if matches!(expected, StatementExpect::Error(_)) {
                                *file_counts.entry("statement_expect_error").or_default() += 1;
                            }
                            let skipped = skipped_by_condition(conditions);
                            let setting = generic_dialect_setting(sql);
                            let clean = *connection == Connection::Default
                                && (*expected == StatementExpect::Ok
                                    || (setting && *expected == StatementExpect::Count(0)))
                                && retry.is_none()
                                && (safe_setup(sql) || setting);
                            if !skipped && !halted {
                                history.push(EarlierStatement {
                                    sql: sql.clone(),
                                    expected: expected.clone(),
                                    usable: *connection == Connection::Default && retry.is_none(),
                                });
                                oracle_setup.push(sql.clone());
                                if setting && clean {
                                    generic_settings += 1;
                                    *file_counts.entry("generic_dialect_settings").or_default() +=
                                        1;
                                } else {
                                    prior_statements.push((sql.clone(), clean));
                                }
                            }
                            emit(
                                &mut out,
                                json!({"kind":"statement", "root":root_file, "index":index, "source":loc.file(), "line":loc.line(), "location":loc.to_string(), "include_stack":include_stack, "sql":sql, "conditions":format!("{conditions:?}"), "condition_evaluation":if halted {"halted"} else if skipped {"skipped"} else {"eligible"}, "connection":format!("{connection:?}"), "expected":format!("{expected:?}"), "retry":format!("{retry:?}"), "setup_status":if setting && clean && !skipped && !halted {"generic_dialect_deferred_to_oracle"} else {"not_replayed_in_shared_session"}, "create_or_insert_syntax_candidate":classify_statement(sql).is_ok()}),
                            );
                        }
                        Record::Query {
                            loc,
                            conditions,
                            connection,
                            sql,
                            expected,
                            retry,
                        } => {
                            *file_counts.entry("queries").or_default() += 1;
                            if !conditions.is_empty() {
                                *file_counts.entry("conditional_queries").or_default() += 1;
                            }
                            match expected {
                                QueryExpect::Error(_) => {
                                    *file_counts.entry("query_expect_error").or_default() += 1
                                }
                                QueryExpect::Results { .. } => {
                                    *file_counts.entry("query_expect_results").or_default() += 1
                                }
                            }
                            let source_path = canonical_sources
                                .entry(loc.file().to_string())
                                .or_insert_with(|| {
                                    if occurrences.is_some() {
                                        PathBuf::from(loc.file())
                                    } else {
                                        Path::new(loc.file())
                                            .canonicalize()
                                            .unwrap_or_else(|_| PathBuf::from(loc.file()))
                                    }
                                })
                                .clone();
                            let source = (source_path, loc.line());
                            let duplicate = !seen.insert(source);
                            if duplicate {
                                *file_counts.entry("repeated_source_query").or_default() += 1;
                            }
                            let skipped = skipped_by_condition(conditions);
                            if let Some(occurrences) = occurrences {
                                *totals.entry("occurrence_seen".into()).or_default() += 1;
                                if !occurrences.iter().any(|item| {
                                    item.root == root_file
                                        && item.index == index
                                        && item.line.to_string() == loc.line().to_string()
                                }) {
                                    *totals.entry("occurrence_omitted".into()).or_default() += 1;
                                    if !halted && !skipped {
                                        prior_query_unverified = true;
                                        first_omitted_query.get_or_insert_with(|| json!({"record_index":index, "location":{"source":loc.file(), "line":loc.line()}, "kind":"omitted_query_unverified"}));
                                        if let Some(reason) = session_mutation_reason(sql) {
                                            tainted = true;
                                            first_session_taint.get_or_insert_with(|| json!({"record_index":index, "location":{"source":loc.file(), "line":loc.line()}, "kind":"unsafe_query", "reason":reason}));
                                        }
                                    }
                                    continue;
                                }
                                *totals.entry("occurrence_selected".into()).or_default() += 1;
                            }
                            if let Some(plans) = plan_report.as_deref_mut() {
                                if required_session.is_none() && explain_prefix(sql) {
                                    let mut plan_history = history.as_slice();
                                    let mut isolated = None;
                                    let mut prior_analyze = false;
                                    let unavailable = if halted || skipped {
                                        Some("halted_or_skipped")
                                    } else if *connection != Connection::Default || retry.is_some()
                                    {
                                        Some("connection_or_retry")
                                    } else if let Some(copies) = plan_copies
                                        .as_mut()
                                        .filter(|copies| copies.starts_before(index))
                                    {
                                        isolated = AssertUnwindSafe(Box::pin(
                                            independent_explain_scope_56(
                                                &mut independent_copy_io,
                                                &records[..index],
                                                &history,
                                                sql,
                                                tainted,
                                                first_session_taint.as_ref(),
                                            ),
                                        ))
                                        .catch_unwind()
                                        .await
                                        .ok()
                                        .flatten();
                                        // Isolation never advances strict COPY replay. A later
                                        // dependent plan still has to prove the full prefix.
                                        if isolated.is_some() {
                                            None
                                        } else if let Some((verified, analyzed)) = copies
                                            .replay(
                                                &records[..index],
                                                sql,
                                                first_session_taint.as_ref(),
                                            )
                                            .await
                                        {
                                            prior_analyze = analyzed;
                                            plan_history = verified;
                                            None
                                        } else {
                                            Some("unreplayed_session_state")
                                        }
                                    } else if tainted
                                        && !(first_session_taint
                                            .as_ref()
                                            .is_some_and(|t| t["kind"] == "unsafe_query")
                                            && explain_session_replayable(
                                                &records[..index],
                                                &history,
                                                sql,
                                            )
                                            .await)
                                    {
                                        Some("unreplayed_session_state")
                                    } else {
                                        None
                                    };
                                    let scoped_isolation = isolated.is_some() || prior_analyze;
                                    let check = AssertUnwindSafe(check_explain_scope_56(
                                        plan_history,
                                        sql,
                                        expected,
                                        global_sort,
                                        global_result,
                                        unavailable,
                                        isolated,
                                    ))
                                    .catch_unwind()
                                    .await
                                    .unwrap_or_else(|_| {
                                        ("panic", json!("plan diagnostic panicked"))
                                    });
                                    plans.record(check, json!({
                                        "root":root_file, "index":index, "source":loc.file(),
                                        "line":loc.line(), "sql":sql, "prior_query_unverified":prior_query_unverified,
                                        "first_session_taint":first_session_taint,
                                        "scoped_isolation":scoped_isolation,
                                    }));
                                }
                            }
                            let query_safe = !halted
                                && !skipped
                                && (!tainted || occurrences.is_none())
                                && (safe_query(sql)
                                    || (!tainted
                                        && required_session.is_none()
                                        && matches!(expected, QueryExpect::Results { .. })
                                        && (inventory_unnest_query(sql)
                                            || bounded_array_lambda::eligible(&history, sql))));
                            let base_selected =
                                query_safe && *connection == Connection::Default && retry.is_none();
                            let strict_selected =
                                base_selected && prior_statements.iter().all(|(_, clean)| *clean);
                            let mut active_setup = prior_statements.clone();
                            let mut active_oracle_setup = oracle_setup.clone();
                            let session_isolated =
                                prior_query_unverified || required_session.is_some() || tainted;
                            let mut first_setup_taint = None;
                            let mut scope_error = None;
                            let mut scoped_selected = false;
                            let mut scoped_query = sql.to_string();
                            if base_selected {
                                match relation_scope(&history, sql).await {
                                    Ok((table_setup, scoped_oracle, taint, product_query)) => {
                                        active_setup = table_setup
                                            .into_iter()
                                            .map(|sql| (sql, true))
                                            .collect();
                                        active_oracle_setup = scoped_oracle;
                                        first_setup_taint = taint;
                                        scoped_query = product_query;
                                        scoped_selected = true;
                                    }
                                    Err(error) => scope_error = Some(error),
                                }
                            }
                            // A DELETE result is never a product query. Only a complete,
                            // independently checked local prefix can supply a later read.
                            let delete_prefix = if base_selected
                                && !scoped_selected
                                && tainted
                                && required_session.is_none()
                                && matches!(expected, QueryExpect::Results { .. })
                                && first_session_taint
                                    .as_ref()
                                    .is_some_and(|t| t["reason"]["kind"] == "delete")
                            {
                                literal_delete_prefix(&records[..index], &history, sql)
                            } else {
                                None
                            };
                            let update_prefix = if base_selected
                                && !scoped_selected
                                && tainted
                                && required_session.is_none()
                                && matches!(expected, QueryExpect::Results { sort_mode, .. }
                                    if sort_mode.or(global_sort) == Some(SortMode::RowSort))
                                && first_session_taint
                                    .as_ref()
                                    .is_some_and(|t| t["reason"]["kind"] == "update")
                            {
                                update_session::prefix(&records[..index], &history, sql)
                            } else {
                                None
                            };
                            let selected = scoped_selected
                                || delete_prefix.is_some()
                                || update_prefix.is_some();
                            let mut attempted_prefix = false;
                            let mut immutable_targets = None;
                            let mut immutable_proof = None;
                            let mut generated_tables = Vec::new();
                            let mut csv_providers = Vec::new();
                            let attempts = NativeAttempts::default();
                            let mut outcome = "adapter_blocked";
                            let mut detail = if halted {
                                outcome = "not_run";
                                "halt".to_string()
                            } else if skipped {
                                outcome = "skipped_condition";
                                "Datafusion_label_condition".to_string()
                            } else if tainted {
                                "unreplayed_session_state".to_string()
                            } else if !query_safe {
                                let reason = readonly_statement_reason(sql)
                                    .err()
                                    .unwrap_or_else(|| json!({"kind":"non_query_statement"}));
                                format!("query_outside_safe_local_subset: {reason}")
                            } else if *connection != Connection::Default {
                                "named_connection_unsupported".to_string()
                            } else if retry.is_some() {
                                "retry_unsupported".to_string()
                            } else if let Some(error) = &scope_error {
                                if prior_statements.iter().any(|(_, clean)| !clean) {
                                    format!("setup_unavailable_or_unsafe: {error}")
                                } else {
                                    error.clone()
                                }
                            } else {
                                "query_expectation_unsupported".to_string()
                            };
                            if selected {
                                if let QueryExpect::Results {
                                    types,
                                    sort_mode,
                                    result_mode,
                                    label: _,
                                    results,
                                } = expected
                                {
                                    let effective_sort =
                                        sort_mode.or(global_sort).unwrap_or(SortMode::NoSort);
                                    let effective_result = result_mode
                                        .or(global_result)
                                        .unwrap_or(ResultMode::RowWise);
                                    if !types.is_empty()
                                        && types.iter().all(|t| {
                                            matches!(t.0, '?' | 'B' | 'D' | 'I' | 'P' | 'T' | 'R')
                                        })
                                    {
                                        {
                                            let prefix_targets = match first_setup_taint.as_ref() {
                                                Some(PriorSetupTaint {
                                                    reason: "unrelated_create" | "unrelated_insert",
                                                    ..
                                                }) if !session_isolated => {
                                                    simple_prefix_targets(&history)
                                                }
                                                _ => None,
                                            };
                                            let query_block = SlTBlock::TypedQuery {
                                                header: format!(
                                                    "query {} {}",
                                                    types.iter().map(|t| t.0).collect::<String>(),
                                                    if effective_sort != SortMode::NoSort {
                                                        "rowsort"
                                                    } else {
                                                        "nosort"
                                                    }
                                                ),
                                                sql: scoped_query.clone(),
                                                expected: Vec::new(),
                                                raw_expected: Vec::new(),
                                            };
                                            let adapted = if let Some(steps) = &delete_prefix {
                                                Box::pin(adapt_delete_prefix(
                                                    &history,
                                                    steps,
                                                    query_block,
                                                ))
                                                .await
                                            } else if let Some(steps) = &update_prefix {
                                                Box::pin(update_session::adapt(
                                                    &history,
                                                    steps,
                                                    query_block,
                                                ))
                                                .await
                                            } else if let Some(targets) = &prefix_targets {
                                                attempted_prefix = true;
                                                adapt_simple_prefix(&history, targets, query_block)
                                                    .await
                                            } else {
                                                let mut blocks = active_setup
                                                    .iter()
                                                    .map(|(sql, _)| SlTBlock::Statement {
                                                        header: "statement ok".into(),
                                                        sql: sql.clone(),
                                                    })
                                                    .collect::<Vec<_>>();
                                                blocks.push(query_block);
                                                if result_csv_56::requested(&active_setup) {
                                                    if required_session.is_some()
                                                        || tainted
                                                        || scoped_query != *sql
                                                        || !safe_query(sql)
                                                    {
                                                        Err(blocked(sql, "scratch CSV: unsupported session or query"))
                                                    } else {
                                                        Box::pin(result_csv_56::adapt(
                                                            &blocks,
                                                            &records[..index],
                                                            &mut csv_providers,
                                                        ))
                                                        .await
                                                    }
                                                } else {
                                                    adapt_native_inventory_blocks(
                                                        &blocks,
                                                        &history,
                                                        &active_oracle_setup,
                                                        &mut generated_tables,
                                                    )
                                                    .await
                                                }
                                            };
                                            match adapted {
                                                Ok(mut case) => {
                                                    if attempted_prefix {
                                                        first_setup_taint = None;
                                                    } else if delete_prefix.is_none()
                                                        && update_prefix.is_none()
                                                    {
                                                        if csv_providers.is_empty()
                                                            && strict_selected
                                                            && !session_isolated
                                                            && matches!(
                                                                first_setup_taint.as_ref(),
                                                                Some(PriorSetupTaint {
                                                                    reason: "unrelated_create",
                                                                    ..
                                                                })
                                                            )
                                                        {
                                                            immutable_targets =
                                                                strict_prefix::prepare(
                                                                    &mut case,
                                                                    &history,
                                                                    sql,
                                                                    &active_setup,
                                                                    &active_oracle_setup,
                                                                );
                                                        }
                                                        if immutable_targets.is_none() {
                                                            case.setup_sql =
                                                                active_oracle_setup.clone();
                                                        }
                                                    }
                                                    let check =
                                                        validate_official_types_with_sources(
                                                            &case,
                                                            types,
                                                            &attempts,
                                                            &history,
                                                            immutable_targets.as_ref(),
                                                            &csv_providers,
                                                        );
                                                    let checked = if immutable_targets.is_some() {
                                                        AssertUnwindSafe(Box::pin(check))
                                                            .catch_unwind()
                                                            .await
                                                            .unwrap_or_else(|_| {
                                                                Err(OfficialTypeError::Runtime(
                                                                    "immutable_prefix_panicked"
                                                                        .into(),
                                                                ))
                                                            })
                                                    } else {
                                                        check.await
                                                    };
                                                    if let (Some(_), Ok(tables)) =
                                                        (&immutable_targets, &checked)
                                                    {
                                                        immutable_proof = Some(tables.clone());
                                                        first_setup_taint = None;
                                                    }
                                                    let isolated = session_isolated
                                                        || !csv_providers.is_empty()
                                                        || first_setup_taint.is_some();
                                                    match checked {
                                                        Err(error) => {
                                                            (outcome, detail) = error.into_report(
                                                                required_session.as_ref(),
                                                            );
                                                        }
                                                        Ok(_) => {
                                                            case.expected_raw = results.clone();
                                                            match AssertUnwindSafe(
                                                                execute_native_case_with_sources(
                                                                    &case,
                                                                    SessionContext::new(),
                                                                    &attempts,
                                                                    &csv_providers,
                                                                ),
                                                            )
                                                            .catch_unwind()
                                                            .await
                                                            {
                                                                Ok(Ok(rows)) => {
                                                                    let spark = required_session.as_ref().and_then(|s| s.get("result_normalization")).and_then(serde_json::Value::as_str) == Some("spark");
                                                                    let rendered: Vec<Vec<String>> =
                                                                        rows.iter()
                                                                            .map(|row| {
                                                                                row.iter()
                                                                            .map(|value| value.render_profile(spark))
                                                                            .collect()
                                                                            })
                                                                            .collect();
                                                                    match official_rows_match(
                                                                        record,
                                                                        rendered.clone(),
                                                                        official_comparison_sort(
                                                                            sql,
                                                                            effective_sort,
                                                                        ),
                                                                        effective_result,
                                                                        hash_threshold,
                                                                    )
                                                                    .await
                                                                    {
                                                                        Ok(true) => {
                                                                            outcome = if isolated {
                                                                                "isolated_pass"
                                                                            } else {
                                                                                "passed"
                                                                            };
                                                                            detail = if required_session.is_some() {
                                                                                "runtime_and_oracle_match; required_file_session_unreplayed"
                                                                            } else if isolated {
                                                                                "runtime_and_oracle_match; prior_state_unverified"
                                                                            } else {
                                                                                "runtime_and_independent_datafusion_match_official_expected"
                                                                            }.into();
                                                                        }
                                                                        Ok(false) => {
                                                                            outcome = "failed";
                                                                            detail = format!("official_expectation_mismatch: actual={rendered:?}, expected={results:?}");
                                                                        }
                                                                        Err(error) => {
                                                                            detail = format!(
                                                                                "official_expectation_blocked: {error}"
                                                                            );
                                                                        }
                                                                    }
                                                                }
                                                                Ok(Err(error)) => {
                                                                    detail = error.to_string();
                                                                    if required_session.as_ref().is_some_and(|s| {
                                                                        s.get("profile")
                                                                            .and_then(serde_json::Value::as_str)
                                                                            == Some("spark")
                                                                    }) && (detail.starts_with("RUNTIME_INGEST: Overflow while rounding ")
                                                                        || expects_wrapped_abs(&detail, results))
                                                                    {
                                                                        detail = format!(
                                                                            "required_session_profile_unreplayed: spark arithmetic profile not reproduced by checked runtime ({detail})"
                                                                        );
                                                                        outcome = "adapter_blocked";
                                                                    } else {
                                                                        outcome = native_error_outcome(
                                                                            &detail,
                                                                            effective_sort,
                                                                        );
                                                                    }
                                                                }
                                                                Err(_) => {
                                                                    outcome = "failed";
                                                                    detail =
                                                                    "runtime_or_adapter_panicked"
                                                                        .into();
                                                                }
                                                            }
                                                        }
                                                    }
                                                }
                                                Err(error) => {
                                                    if ctas_adaptation_failed(&error.reason) {
                                                        outcome = "failed";
                                                    }
                                                    detail = format!("adapter: {}", error.reason);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            if let QueryExpect::Error(expected_error) = expected {
                                if selected {
                                    let mut blocks = active_setup
                                        .iter()
                                        .map(|(sql, _)| SlTBlock::Statement {
                                            header: "statement ok".into(),
                                            sql: sql.clone(),
                                        })
                                        .collect::<Vec<_>>();
                                    blocks.push(SlTBlock::Query {
                                        header: "query II rowsort".into(),
                                        sql: scoped_query.clone(),
                                        expected: Vec::new(),
                                    });
                                    match adapt_native_inventory_blocks(
                                        &blocks,
                                        &history,
                                        &active_oracle_setup,
                                        &mut generated_tables,
                                    )
                                    .await
                                    {
                                        Err(error) => {
                                            if ctas_adaptation_failed(&error.reason) {
                                                outcome = "failed";
                                            }
                                            detail =
                                                format!("expected_error_adapter: {}", error.reason);
                                        }
                                        Ok(case) => {
                                            match AssertUnwindSafe(product_error_case(
                                                &case, &attempts,
                                            ))
                                            .catch_unwind()
                                            .await
                                            {
                                                Err(_) => {
                                                    outcome = "failed";
                                                    detail = "runtime_or_adapter_panicked".into();
                                                }
                                                Ok(result) => {
                                                    if required_session.is_none()
                                                        && active_oracle_setup.is_empty()
                                                        && case.query_sql == *sql
                                                        && (verified_constant_error(
                                                            &case,
                                                            expected_error,
                                                            &result,
                                                        )
                                                        .await
                                                            || (!tainted
                                                                && generic_settings == 0
                                                                && attempts.admission.get()
                                                                && attempts.execution.get()
                                                                && verified_apply_error::check(
                                                                    &case,
                                                                    expected_error,
                                                                    &result,
                                                                    &history,
                                                                )
                                                                .await))
                                                    {
                                                        outcome = if session_isolated
                                                            || first_setup_taint.is_some()
                                                        {
                                                            "isolated_pass"
                                                        } else {
                                                            "passed"
                                                        };
                                                        detail = "constant_scalar_error_and_independent_execution_match_official_expected".into();
                                                    } else if let Some(policy) =
                                                        result.as_ref().ok().and_then(|_| {
                                                            expected_error_policy_difference(
                                                                sql,
                                                                expected_error,
                                                            )
                                                        })
                                                    {
                                                        outcome = "oracle_error_policy_difference";
                                                        detail = policy;
                                                    } else {
                                                        (outcome, detail) =
                                                            classify_expected_error_result(
                                                                expected_error,
                                                                result,
                                                            );
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            let failure_classification = failure_classification(sql, &detail);
                            if let Some(policy_outcome) =
                                policy_difference_outcome(failure_classification)
                            {
                                outcome = policy_outcome;
                            }
                            *file_counts.entry(outcome).or_default() += 1;
                            if occurrences.is_some() {
                                if attempts.execution.get() {
                                    *totals.entry("occurrence_executed".into()).or_default() += 1;
                                }
                                if outcome == "not_run" || outcome == "skipped_condition" {
                                    *totals.entry("occurrence_skipped".into()).or_default() += 1;
                                }
                                if outcome == "adapter_blocked" {
                                    *totals.entry("occurrence_blocked".into()).or_default() += 1;
                                }
                                if outcome == "admission_rejected" {
                                    *totals
                                        .entry("occurrence_admission_rejected".into())
                                        .or_default() += 1;
                                }
                            }
                            let prior_setup_taint_record = first_setup_taint.as_ref().map(|taint| json!({"statement_index":taint.statement_index, "sql":taint.sql, "reason":taint.reason}));
                            let mut query_record = json!({"kind":"query", "root":root_file, "index":index, "source":loc.file(), "line":loc.line(), "location":loc.to_string(), "include_stack":include_stack, "duplicate_source_occurrence":duplicate, "sql":sql, "conditions":format!("{conditions:?}"), "condition_label":"Datafusion", "condition_evaluation":if skipped {"skipped"} else {"eligible"}, "connection":format!("{connection:?}"), "expected":format!("{expected:?}"), "retry":format!("{retry:?}"), "selection_path":if selected && strict_selected {"strict_prefix_dependency_filtered"} else if selected {"isolated_relation_scope"} else {"not_selected"}, "dialect":if selected {"generic_product_parser; generic_settings_replayed_in_oracle_for_executed_results"} else {"not_replayed"}, "generic_settings_before_query":generic_settings, "prior_statements":prior_statements.len(), "fixture_manifest":if active_setup.iter().any(|(setup, _)| is_external_setup(setup)) {Some("datafusion-local-files.tsv")} else {None}, "prior_query_unverified":prior_query_unverified, "prior_setup_unverified":first_setup_taint.is_some(), "prior_setup_taint":prior_setup_taint_record, "outcome":outcome, "detail":detail});
                            if !generated_tables.is_empty() {
                                if active_setup
                                    .iter()
                                    .filter(|(s, _)| is_external_setup(s))
                                    .count()
                                    == generated_tables.len()
                                {
                                    query_record["fixture_manifest"] = json!(null);
                                }
                                query_record["in_memory_parquet_tables"] = json!(generated_tables);
                            }
                            if csv_providers.is_empty() && result_csv_56::requested(&active_setup) {
                                query_record["fixture_manifest"] = json!(null);
                            }
                            if !csv_providers.is_empty() {
                                query_record["selection_path"] = json!("isolated_relation_scope");
                                query_record["fixture_manifest"] = json!(null);
                                query_record["in_memory_csv_tables"] = json!(csv_providers
                                    .iter()
                                    .map(|(name, _)| name)
                                    .collect::<Vec<_>>());
                            }
                            if let Some(targets) = &immutable_targets {
                                if let Some(verified) = immutable_proof {
                                    query_record["selection_path"] =
                                        json!("verified_immutable_prefix");
                                    query_record["verified_setup_statements"] =
                                        json!(verified.len());
                                    query_record["verified_setup_tables"] = json!(verified);
                                    query_record["verified_active_tables"] = json!(targets);
                                    query_record["source_preparation_scope"] =
                                        json!("original_ctas_replay_and_verified_active_tables");
                                } else {
                                    query_record["selection_path"] =
                                        json!("unverified_immutable_prefix");
                                    query_record["source_preparation_scope"] =
                                        json!("complete_prefix_not_verified");
                                }
                            } else if attempted_prefix && first_setup_taint.is_none() {
                                query_record["selection_path"] = json!("verified_simple_prefix");
                                query_record["source_preparation_scope"] =
                                    json!("all_prefix_tables_verified");
                            } else if attempted_prefix {
                                query_record["selection_path"] = json!("unverified_simple_prefix");
                                query_record["source_preparation_scope"] =
                                    json!("full_prefix_replay_blocked");
                            } else if scoped_query == *sql {
                                query_record["source_preparation_scope"] =
                                    json!("registered_relations_from_query_dependencies");
                            } else {
                                query_record["source_preparation_scope"] =
                                    json!("query_dependencies_with_test_fixture_view_inlining");
                            }
                            query_record["native_attempted"] = json!(attempts.native.get());
                            query_record["native_admission_attempted"] =
                                json!(attempts.admission.get());
                            query_record["native_query_execution_attempted"] =
                                json!(attempts.execution.get());
                            if occurrences.is_some() {
                                query_record["first_omitted_query"] = first_omitted_query
                                    .clone()
                                    .unwrap_or(serde_json::Value::Null);
                            }
                            if let Some(required_session) = &required_session {
                                query_record["required_session"] = required_session.clone();
                                query_record["session_profile_taint"] = json!({
                                    "kind": "unreplayed_required_session",
                                    "profile": required_session["profile"],
                                    "root_file": root_file,
                                });
                            }
                            if delete_prefix.is_some() {
                                query_record["selection_path"] = json!("isolated_delete_prefix");
                                query_record["source_preparation_scope"] =
                                    json!("literal_tables_with_native_delete_filter");
                            }
                            if update_prefix.is_some() {
                                query_record["selection_path"] = json!("isolated_update_prefix");
                                query_record["source_preparation_scope"] =
                                    json!("literal_tables_with_native_update_filter");
                            }
                            if detail == "unreplayed_session_state"
                                || delete_prefix.is_some()
                                || update_prefix.is_some()
                            {
                                query_record["first_session_taint"] = first_session_taint
                                    .clone()
                                    .expect("tainted session has a recorded first cause");
                            }
                            if let Some(classification) = failure_classification {
                                query_record["failure_classification"] = json!(classification);
                            }
                            emit(&mut out, query_record);
                            if !halted && !skipped && outcome != "passed" {
                                prior_query_unverified = true;
                            }
                            if !halted && !skipped {
                                let replayable_setup =
                                    matches!(expected, QueryExpect::Results { .. })
                                        && *connection == Connection::Default
                                        && retry.is_none()
                                        && safe_setup(sql);
                                if replayable_setup {
                                    history.push(EarlierStatement {
                                        sql: sql.clone(),
                                        expected: StatementExpect::Ok,
                                        usable: true,
                                    });
                                    oracle_setup.push(sql.clone());
                                } else if let Some(reason) = session_mutation_reason(sql) {
                                    if !matches!(expected, QueryExpect::Error(_))
                                        || attempts.execution.get()
                                    {
                                        if matches!(expected, QueryExpect::Results { .. })
                                            && *connection == Connection::Default
                                            && retry.is_none()
                                        {
                                            history.push(EarlierStatement {
                                                sql: sql.clone(),
                                                expected: StatementExpect::Ok,
                                                usable: true,
                                            });
                                        }
                                        tainted = true;
                                        first_session_taint.get_or_insert_with(|| json!({"record_index":index, "location":{"source":loc.file(), "line":loc.line()}, "kind":"unsafe_query", "reason":reason}));
                                    }
                                }
                            }
                        }
                        Record::Control(Control::SortMode(mode)) => global_sort = Some(*mode),
                        Record::Control(Control::ResultMode(mode)) => global_result = Some(*mode),
                        Record::Control(Control::Substitution(on)) => {
                            if *on && !halted && !tainted {
                                tainted = true;
                                first_session_taint = Some(
                                    json!({"record_index":index, "location":{"source":root_file, "line":null}, "kind":"substitution_enabled"}),
                                );
                            }
                        }
                        Record::HashThreshold { threshold, .. } => hash_threshold = *threshold,
                        Record::Halt { .. } => halted = true,
                        Record::System {
                            loc, conditions, ..
                        }
                        | Record::Let {
                            loc, conditions, ..
                        } => {
                            if !halted && !skipped_by_condition(conditions) && !tainted {
                                tainted = true;
                                first_session_taint = Some(
                                    json!({"record_index":index, "location":{"source":loc.file(), "line":loc.line()}, "kind":if matches!(record, Record::System { .. }) {"system"} else {"let"}}),
                                );
                            }
                        }
                        Record::Connection(_) if !halted && !tainted => {
                            tainted = true;
                            first_session_taint = Some(
                                json!({"record_index":index, "location":{"source":root_file, "line":null}, "kind":"connection"}),
                            );
                        }
                        _ => {}
                    }
                }
                aggregate_file_counts(&mut totals, &file_counts);
                emit(
                    &mut out,
                    json!({"kind":"file", "root":root_file, "parse":"ok", "counts":file_counts, "remaining_include_depth":include_stack.len()}),
                );
            }
            if occurrences.is_some() {
                emit(
                    &mut out,
                    json!({"kind":"partial_execution", "qualification":false,
                    "status":if totals.get("occurrence_executed").copied().unwrap_or(0) == 0 {"no_native_query_executed"} else {"native_query_execution_attempted"}}),
                );
            }
            emit(&mut out, json!({"kind":"summary", "counts":totals}));
            out.flush().unwrap();
            if let Some(occurrences) = occurrences {
                if totals.get("occurrence_selected").copied().unwrap_or(0) != occurrences.len() {
                    return Err("occurrence selection incomplete".into());
                }
            }
            println!("report={} counts={totals:?}", report.display());
            let parse_failed = totals.get("parse_failed").copied().unwrap_or(0);
            let failed = totals.get("failed").copied().unwrap_or(0);
            if parse_failed != 0 || failed != 0 {
                return Err(format!(
                    "SLT inventory has {parse_failed} parse failures and {failed} execution failures"
                ));
            }
            Ok(totals)
        }
        #[test]
        fn setup_gate_rejects_external_storage() {
            assert!(safe_setup("CREATE TABLE users AS VALUES (1,2),(2,3);"));
            assert!(safe_setup("INSERT INTO users VALUES (3,4);"));
            for setup in [
                "CREATE OR REPLACE TABLE users (id BIGINT) AS VALUES (1);",
                "CREATE TEMPORARY TABLE users (id BIGINT) AS VALUES (1);",
                "CREATE TABLE users (id BIGINT) OPTIONS (location = 'not-read') AS VALUES (1);",
                "CREATE TABLE users AS VALUES (1), (2) LIMIT 1;",
            ] {
                assert!(!safe_setup(setup), "{setup}");
            }
            assert!(!safe_setup(
                "CREATE EXTERNAL TABLE t (x INT) STORED AS PARQUET LOCATION 'gs://example/private';"
            ));
            assert!(!safe_setup(
                "INSERT INTO users SELECT * FROM external_source;"
            ));
            assert!(safe_query(
                "SELECT column1, SUM(column2) AS total FROM users WHERE column2 > 1 GROUP BY column1"
            ));
            assert!(!safe_query(
                "SELECT read_parquet('gs://private/data') FROM users"
            ));
            assert!(safe_query(
                "SELECT * FROM users JOIN other ON users.id = other.id"
            ));
        }

        #[tokio::test]
        async fn oversized_utf8_result_requires_both_native_and_oracle_execution_errors() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir_all(&root).unwrap();
            fs::write(root.join("bounds.slt"), "query error lpad requested length 2147483648 too large\nSELECT lpad('a', 2147483648, 'b');\n\nquery error unrelated error\nSELECT rpad('x', 2147483648, 'y');\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(
                counts.get("passed"),
                Some(&1),
                "{}",
                fs::read_to_string(&report).unwrap()
            );
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
        }

        #[tokio::test]
        async fn expected_error_reports_actual_admission_and_execution_boundaries() {
            let unsupported =
                "SELECT * FROM (VALUES (1)) AS a(n) JOIN (VALUES (2)) AS b(n) ON true";
            let fixture = format!("query II\n{unsupported};\n----\n1 2\n");
            let case = adapt_blocks(&parse_slt(&fixture).unwrap()).unwrap();
            let attempts = NativeAttempts::default();
            let result = product_error_case(&case, &attempts).await;
            let expected = sqllogictest::ExpectedError::Empty;
            assert_eq!(
                classify_expected_error_result(&expected, result).0,
                "admission_rejected"
            );
            assert!(attempts.native.get() && attempts.admission.get());
            assert!(!attempts.execution.get());

            let success = "query I\nSELECT * FROM (VALUES (1)) AS v(n);\n----\n1\n";
            let case = adapt_blocks(&parse_slt(success).unwrap()).unwrap();
            let attempts = NativeAttempts::default();
            let result = product_error_case(&case, &attempts).await;
            assert_eq!(
                classify_expected_error_result(&expected, result).0,
                "failed"
            );
            assert!(attempts.native.get() && attempts.admission.get() && attempts.execution.get());

            let mut blocked = adapt_blocks(&parse_slt(success).unwrap()).unwrap();
            blocked
                .setup_sql
                .push("SELECT * FROM no_such_oracle_table".into());
            let attempts = NativeAttempts::default();
            assert!(execute_native_case_tracked(&blocked, &attempts)
                .await
                .is_err());
            assert!(attempts.native.get() && attempts.admission.get());
            assert!(!attempts.execution.get());
        }

        #[tokio::test]
        async fn oracle_setup_failure_before_admission_does_not_claim_native_attempt() {
            let fixture =
                "statement ok\nCREATE TABLE t (n BIGINT);\n\nquery I\nSELECT n FROM t;\n----\n1\n";
            let mut case = adapt_blocks(&parse_slt(fixture).unwrap()).unwrap();
            case.setup_sql = vec!["SELECT * FROM no_such_oracle_table".into()];
            let attempts = NativeAttempts::default();
            assert!(execute_native_case_tracked(&case, &attempts).await.is_err());
            assert!(!attempts.native.get());
            assert!(!attempts.admission.get());
            assert!(!attempts.execution.get());
        }

        #[tokio::test]
        async fn selected_expected_error_does_not_report_execution_on_rejected_admission() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            let source = b"query error\nSELECT * FROM (VALUES (1)) AS a(n) JOIN (VALUES (2)) AS b(n) ON true;\n";
            fs::write(root.join("join.slt"), source).unwrap();
            let hash = corpus_sha256_hex(source);
            let selected = Occurrence {
                root: "join.slt",
                index: 0,
                line: 1,
                sha256: &hash,
            };
            let report = dir.path().join("report.jsonl");
            let totals = inventory_occurrences(&root, &report, &[selected])
                .await
                .unwrap();
            assert_eq!(totals.get("occurrence_executed"), Some(&0));
            assert_eq!(totals.get("occurrence_admission_rejected"), Some(&1));
            let rows: Vec<serde_json::Value> = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            let query = rows.iter().find(|row| row["kind"] == "query").unwrap();
            assert_eq!(query["outcome"], "admission_rejected");
            assert_eq!(query["native_attempted"], true);
            assert_eq!(query["native_admission_attempted"], true);
            assert_eq!(query["native_query_execution_attempted"], false);
            assert!(rows.iter().any(|row| row["kind"] == "partial_execution"
                && row["status"] == "no_native_query_executed"));
        }

        #[tokio::test]
        async fn expected_error_checks_bound_stateless_planning_and_execution() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            // binary.slt:133, a mismatched expectation, and an admitted control.
            fs::write(
                root.join("width.slt"),
                r#"statement ok
CREATE TABLE t_source AS VALUES (X'000102'), (X'003102');

statement ok
CREATE TABLE t AS SELECT arrow_cast(column1, 'FixedSizeBinary(3)') AS "column1" FROM t_source;

query error DataFusion error: Error during planning: Cannot infer common argument type for comparison operation FixedSizeBinary\(3\) = FixedSizeBinary\(2\)
SELECT column1, column1 = arrow_cast(X'0102', 'FixedSizeBinary(2)') FROM t

query error DataFusion error: Error during planning: Cannot infer common argument type for comparison operation FixedSizeBinary\(3\) = FixedSizeBinary\(1\)
SELECT column1, column1 = arrow_cast(X'0102', 'FixedSizeBinary(2)') FROM t

query error
SELECT column1, column1 = arrow_cast(X'000102', 'FixedSizeBinary(3)') FROM t
"#,
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let error = inventory(&root, &report).await.unwrap_err();
            assert!(error.contains("1 execution failures"), "{error}");
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 3);
            for query in &queries[..2] {
                assert_eq!(query["native_admission_attempted"], true, "{query}");
                assert_eq!(query["native_query_execution_attempted"], false, "{query}");
                assert!(query["detail"].as_str().unwrap().contains(
                    "stateless expression planning failed: Error during planning: Cannot infer common argument type for comparison operation FixedSizeBinary(3) = FixedSizeBinary(2)"
                ), "{query}");
            }
            assert_eq!(
                queries[0]["outcome"], "admission_rejected",
                "{}",
                queries[0]
            );
            assert_eq!(queries[1]["outcome"], "adapter_blocked", "{}", queries[1]);
            assert!(queries[1]["detail"]
                .as_str()
                .unwrap()
                .starts_with("expected_error_mismatch_at_admission:"));
            assert_eq!(queries[2]["native_query_execution_attempted"], true);
            assert_eq!(queries[2]["outcome"], "failed");
            assert_eq!(queries[2]["detail"], "expected_error_but_runtime_succeeded");
        }

        #[tokio::test]
        async fn inventory_fails_ctas_initialization_for_results_and_expected_errors() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("ctas.slt"),
                "statement ok\nCREATE TABLE prepared AS SELECT abs((-128)::TINYINT) AS n;\n\n\
                 query I\nSELECT n FROM prepared;\n----\n1\n\n\
                 query error integer overflow\nSELECT n FROM prepared;\n\n\
                 statement ok\nCREATE TABLE unsupported AS SELECT random() AS n;\n\n\
                 query R\nSELECT n FROM unsupported;\n----\n0\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let error = inventory(&root, &report).await.unwrap_err();
            assert!(error.contains("2 execution failures"), "{error}");
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 3);
            for query in &queries[..2] {
                assert_eq!(query["outcome"], "failed", "{query}");
                assert!(query["detail"].as_str().unwrap().contains(
                    "CTAS_NATIVE_RUNTIME_FAILURE: initialization: integer overflow in ABS for Int8"
                ), "{query}");
                assert_eq!(query["native_query_execution_attempted"], false);
            }
            assert_eq!(queries[2]["outcome"], "adapter_blocked", "{}", queries[2]);
            assert!(queries[2]["detail"]
                .as_str()
                .unwrap()
                .contains("native CTAS admission: ADMISSION_REJECT:"));
        }

        #[tokio::test]
        async fn inventory_expected_errors_separate_unsupported_mismatch_and_success() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("errors.slt"),
                "query error this-error-does-not-exist\nSELECT * FROM (VALUES (1)) AS a(n) JOIN (VALUES (2)) AS b(n) ON true;\n\nquery error\nSELECT 1;\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let error = inventory(&root, &report).await.unwrap_err();
            assert!(error.contains("1 execution failures"), "{error}");
            let queries = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 2);
            assert_eq!(queries[0]["outcome"], "adapter_blocked");
            assert!(queries[0]["detail"]
                .as_str()
                .unwrap()
                .starts_with("expected_error_mismatch_at_admission:"));
            assert_eq!(queries[1]["outcome"], "failed");
            assert_eq!(queries[1]["detail"], "expected_error_but_runtime_succeeded");
        }

        #[test]
        fn expected_error_never_accepts_unverified_runtime_failures() {
            let expected = sqllogictest::ExpectedError::Empty;
            let setup = "RUNTIME_SETUP: invalid projection";
            assert_eq!(
                classify_expected_error_result(&expected, Err(("runtime_create", setup.into()))),
                ("failed", setup.into())
            );
            for stage in [
                "runtime_create",
                "runtime_apply",
                "runtime_snapshot",
                "adapter",
            ] {
                let error = "the runtime failed";
                assert!(expected.is_match(error, None));
                let (outcome, detail) =
                    classify_expected_error_result(&expected, Err((stage, error.into())));
                assert_eq!(outcome, "adapter_blocked");
                assert!(detail.contains(stage));
                assert!(detail.contains(error));
            }
            let (outcome, _) = classify_expected_error_result(&expected, Ok(()));
            assert_eq!(outcome, "failed");
            let (outcome, _) =
                classify_expected_error_result(&expected, Err(("admission", "unsupported".into())));
            assert_eq!(outcome, "admission_rejected");

            let mismatch = sqllogictest::ExpectedError::Multiline("different error".into());
            let (outcome, detail) =
                classify_expected_error_result(&mismatch, Err(("admission", "unsupported".into())));
            assert_eq!(outcome, "adapter_blocked");
            assert!(detail.starts_with("expected_error_mismatch_at_admission:"));
        }

        #[tokio::test]
        async fn official_type_validation_uses_analyzed_case_schema() {
            let source = "statement ok\nCREATE TABLE t_int AS VALUES (1), (5), (325), (499), (1000);\n\nquery T rowsort\nSELECT CASE WHEN column1 > 500 THEN column1 ELSE 'small' END FROM t_int;\n----\n1000\nsmall\nsmall\nsmall\nsmall\n";
            let mut case = adapt_blocks(&parse_slt(source).unwrap()).unwrap();
            assert_eq!(case.expected_types, "T");
            validate_official_types(&case, &[SltType('T')])
                .await
                .unwrap();

            let oracle = SessionContext::new();
            oracle
                .sql(&case.setup_sql[0])
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let frame = oracle.sql(&case.query_sql).await.unwrap();
            assert_eq!(frame.schema().fields()[0].data_type(), &DataType::Utf8);
            assert_eq!(
                oracle_query_schema(&frame).unwrap().field(0).data_type(),
                &DataType::Utf8
            );

            case.query_sql = "SELECT column1 FROM t_int".into();
            case.expected_types = "I".into();
            validate_official_types(&case, &[SltType('I')])
                .await
                .unwrap();
            let numeric = oracle.sql(&case.query_sql).await.unwrap();
            assert_eq!(
                oracle_query_schema(&numeric).unwrap().field(0).data_type(),
                &DataType::Int64
            );
        }

        #[tokio::test]
        async fn official_type_validation_uses_analyzed_union_schema() {
            let source = "statement ok\nCREATE TABLE t_int AS VALUES (1), (5), (325), (499), (1000);\n\nstatement ok\nCREATE TABLE t_str AS VALUES ('one'), ('two'), ('three');\n\nquery T rowsort\nSELECT column1 FROM t_int UNION ALL SELECT column1 FROM t_str;\n----\n1\n1000\n325\n499\n5\none\nthree\ntwo\n";
            let case = adapt_blocks(&parse_slt(source).unwrap()).unwrap();
            assert_eq!(case.expected_types, "T");
            validate_official_types(&case, &[SltType('T')])
                .await
                .unwrap();

            let oracle = SessionContext::new();
            for sql in &case.setup_sql {
                oracle.sql(sql).await.unwrap().collect().await.unwrap();
            }
            let frame = oracle.sql(&case.query_sql).await.unwrap();
            assert_eq!(frame.schema().fields()[0].data_type(), &DataType::Utf8);
            assert_eq!(
                oracle_query_schema(&frame).unwrap().field(0).data_type(),
                &DataType::Utf8
            );
        }

        #[tokio::test]
        async fn analyzed_oracle_schema_does_not_evaluate_immutable_udf() {
            use std::sync::atomic::{AtomicBool, Ordering};

            let called = Arc::new(AtomicBool::new(false));
            let observed = Arc::clone(&called);
            let oracle = SessionContext::new();
            oracle.register_udf(datafusion::logical_expr::create_udf(
                "schema_probe_error",
                vec![],
                DataType::Int64,
                datafusion::logical_expr::Volatility::Immutable,
                Arc::new(move |_| {
                    observed.store(true, Ordering::SeqCst);
                    Err(datafusion::common::DataFusionError::Execution(
                        "schema probe must not execute the query".into(),
                    ))
                }),
            ));
            let frame = oracle.sql("SELECT schema_probe_error()").await.unwrap();
            assert_eq!(
                oracle_query_schema(&frame).unwrap().field(0).data_type(),
                &DataType::Int64
            );
            assert!(!called.load(Ordering::SeqCst));
        }

        #[tokio::test]
        async fn official_type_mismatch_is_failure_but_oracle_failure_is_unavailable() {
            let source = "statement ok\nCREATE TABLE users AS VALUES (1,2);\n\nquery IT rowsort\nSELECT * FROM users;\n----\n1 2\n";
            let mut case = adapt_blocks(&parse_slt(source).unwrap()).unwrap();
            let types = [SltType('I'), SltType('T')];
            assert!(matches!(
                validate_official_types(&case, &types).await,
                Err(OfficialTypeError::Mismatch(_))
            ));
            case.setup_sql = vec!["CREATE TABLE users AS SELECT * FROM missing_table".into()];
            assert!(matches!(
                validate_official_types(&case, &types).await,
                Err(OfficialTypeError::Unavailable(_))
            ));
            let decimal = "statement ok\nCREATE TABLE prices (amount DECIMAL(10,4)) AS VALUES (0.0001);\n\nquery R\nSELECT amount FROM prices;\n----\n0.0001\n";
            let case = adapt_blocks(&parse_slt(decimal).unwrap()).unwrap();
            assert!(validate_official_types(&case, &[SltType('R')])
                .await
                .is_ok());

            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("wrong_type.slt"), source).unwrap();
            let report = dir.path().join("report.jsonl");
            let error = inventory(&root, &report).await.unwrap_err();
            assert!(error.contains("1 execution failures"), "{error}");
            let output = fs::read_to_string(report).unwrap();
            assert!(output.contains("\"outcome\":\"failed\""));
            assert!(output.contains("official_type_mismatch"));
        }

        #[tokio::test]
        async fn inventory_checks_expected_errors_against_the_runtime() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("expected.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2),(2,3);\n\nquery error should_fail\nselect * from users;\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let error = inventory(&root, &report).await.unwrap_err();
            assert!(error.contains("1 execution failures"), "{error}");
            assert!(fs::read_to_string(report)
                .unwrap()
                .contains("expected_error_but_runtime_succeeded"));
        }

        #[tokio::test]
        async fn inventory_attempts_included_queries_with_prior_setup() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("part.slt.part"),
                "query II rowsort\nselect * from users;\n----\n1 2\n2 3\n",
            )
            .unwrap();
            fs::write(
                root.join("root.slt"),
                "statement ok\nCREATE TABLE users AS VALUES(1,2),(2,3);\n\ninclude part.slt.part\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("passed"), Some(&1));
            assert_eq!(counts.get("include_expansions"), Some(&1));
        }

        #[tokio::test]
        async fn inventory_accepts_any_date_timestamp_and_labeled_expectations() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("types.slt"),
                "query ?\nSELECT 1;\n----\n1\n\nquery I label-value\nSELECT 2;\n----\n2\n\nquery D\nSELECT DATE '2001-09-28';\n----\n2001-09-28\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            inventory(&root, &report).await.unwrap();
            let output = fs::read_to_string(report).unwrap();
            let queries = output
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 3);
            assert_eq!(queries[0]["outcome"], "passed");
            assert_eq!(queries[1]["outcome"], "passed");
            assert_eq!(queries[2]["outcome"], "passed");
            assert_ne!(queries[2]["detail"], "expectation_format_unsupported");
        }

        #[tokio::test]
        async fn unsupported_expectation_still_attempts_adapter() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("root.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2),(2,3);\n\nquery I rowsort\nselect read_parquet('gs://private/data') from users;\n----\n2\n3\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            let output = fs::read_to_string(report).unwrap();
            assert!(output.contains("query_outside_safe_local_subset"));
        }

        #[tokio::test]
        async fn isolated_scope_ignores_unrelated_copy_and_metadata_statements() {
            let history = vec![
                EarlierStatement {
                    sql: "COPY (SELECT 1) TO 'test_files/scratch/ignored.parquet';".into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                },
                EarlierStatement {
                    sql: "DESCRIBE missing_table".into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                },
            ];
            let (product_setup, oracle_setup, taint, _) =
                relation_scope(&history, "SELECT 1").await.unwrap();
            assert!(product_setup.is_empty());
            assert!(oracle_setup.is_empty());
            assert_eq!(taint.unwrap().reason, "unrelated_copy_to");
        }

        #[tokio::test]
        async fn isolated_scope_keeps_required_unsupported_mutations_fail_closed() {
            let history = vec![
                EarlierStatement {
                    sql: "CREATE TABLE users (id BIGINT) AS VALUES (1);".into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                },
                EarlierStatement {
                    sql: "UPDATE users SET id = 2;".into(),
                    expected: StatementExpect::Ok,
                    usable: true,
                },
            ];
            let error = relation_scope(&history, "SELECT * FROM users")
                .await
                .unwrap_err();
            assert!(error.starts_with("prior_session_or_mutation_unsupported:"));
        }

        #[tokio::test]
        async fn scratch_directory_keeps_all_parts_and_copy_is_not_a_pass() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("parts.slt"),
                "statement ok
CREATE TABLE src (id INT) AS VALUES (1),(NULL),(1);

query I
COPY src TO 'test_files/scratch/parts/a.parquet';
----
3

query I
COPY (SELECT * FROM src ORDER BY id ASC NULLS LAST) TO 'test_files/scratch/parts/b.parquet';
----
3

statement ok
CREATE EXTERNAL TABLE dst (id INT) STORED AS PARQUET LOCATION 'test_files/scratch/parts/';

query I rowsort
SELECT id FROM dst;
----
1
1
1
1
NULL
NULL
",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            inventory(&root, &report).await.unwrap();
            let records: Vec<serde_json::Value> = fs::read_to_string(report)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|r| r["kind"] == "query")
                .collect();
            assert_eq!(records.len(), 3);
            assert_eq!(records[0]["outcome"], "adapter_blocked");
            assert_eq!(records[1]["outcome"], "adapter_blocked");
            assert_eq!(records[2]["outcome"], "isolated_pass", "{}", records[2]);
            assert_eq!(records[2]["in_memory_parquet_tables"], json!(["dst"]));
            assert!(records[2]["fixture_manifest"].is_null());
        }

        #[tokio::test]
        async fn parquet_directory_preserves_sparse_projected_values() {
            let dir = format!("test_files/scratch/sparse_{}/", std::process::id());
            let external = format!("CREATE EXTERNAL TABLE dst (a VARCHAR, b INT, c FLOAT) STORED AS PARQUET LOCATION '{dir}'");
            let mut history = [
                format!("COPY (SELECT column1 AS b, column2 AS a FROM (VALUES (7,'x'),(7,'x'))) TO '{dir}1.parquet' STORED AS PARQUET"),
                format!("COPY (SELECT column1 AS b FROM (VALUES (9))) TO '{dir}2.parquet' STORED AS PARQUET"),
                external.clone(),
            ].map(|sql| EarlierStatement { sql,usable:true,expected:StatementExpect::Ok });
            let table = generated_parquet(&history, &external)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(table.rows.len(), 3);
            assert_eq!(table.rows[0], table.rows[1]);
            assert_eq!(table.rows[0][1], SltValue::Integer(7));
            assert_eq!(
                table.rows[2],
                vec![SltValue::Null, SltValue::Integer(9), SltValue::Null]
            );
            history[1].sql = history[1].sql.replace("(9)", "(2147483648)");
            assert!(generated_parquet(&history, &external).await.is_err());
            assert!(!Path::new(&dir).exists());
        }

        #[tokio::test]
        async fn scratch_parquet_concat_preserves_df56_ctas_and_sorts_the_final_projection() {
            // monotonic_projection_test.slt:200-241. Source order by c is the
            // reverse of the requested output order by (a, b).
            let path =
                "test_files/scratch/monotonic_projection_test/concat_equality_ordered.parquet";
            let copy = format!(
                "COPY (SELECT concat(a, b) AS c, a, b
                 FROM (VALUES ('a0', '1'), ('a', '1')) AS t(a, b)
                 ORDER BY c, a, b) TO '{path}';"
            );
            let ddl = format!(
                "CREATE EXTERNAL TABLE concat_equality_ordered (c VARCHAR, a VARCHAR, b VARCHAR)
                 STORED AS PARQUET WITH ORDER (c, a, b) LOCATION '{path}';"
            );
            let history = [copy, ddl.clone()].map(|sql| EarlierStatement {
                sql,
                usable: true,
                expected: StatementExpect::Ok,
            });
            let query =
                "SELECT a, b FROM concat_equality_ordered WHERE c = concat(a, b) ORDER BY a, b;";
            let blocks = parse_slt(&format!(
                "statement ok\n{ddl}\n\nquery TT\n{query}\n----\na 1\na0 1\n"
            ))
            .unwrap();
            let mut generated = Vec::new();
            let case = adapt_native_inventory_blocks(&blocks, &history, &[ddl], &mut generated)
                .await
                .unwrap();
            assert_eq!(generated, ["concat_equality_ordered"]);
            assert_eq!(case.tables[0].columns, ["c", "a", "b"]);
            assert_eq!(case.tables[0].rows[0][0], SltValue::Text("a01".into()));
            assert_eq!(case.tables[0].rows[1][0], SltValue::Text("a1".into()));
            assert_eq!(case.query_sql, query);
            assert_eq!(execute_case(&case).await.unwrap(), case.expected);
        }

        #[tokio::test]
        async fn scratch_parquet_uses_pre_copy_rows_and_never_writes_the_target() {
            let target = format!(
                "test_files/scratch/verify_{}/data.parquet",
                std::process::id()
            );
            let create = "CREATE TABLE src (id INT, label VARCHAR) AS VALUES (1,'first'),(2,'second'),(1,'first')";
            let copy = format!("COPY (SELECT * FROM src ORDER BY id DESC) TO '{target}'");
            let external = format!("CREATE EXTERNAL TABLE dst (id INT, label VARCHAR) STORED AS PARQUET LOCATION '{target}' WITH ORDER (id DESC)");
            let mut history = [
                create,
                &copy,
                "INSERT INTO src VALUES (3,'later')",
                &external,
            ]
            .into_iter()
            .map(|sql| EarlierStatement {
                sql: sql.into(),
                usable: true,
                expected: StatementExpect::Ok,
            })
            .collect::<Vec<_>>();
            let table = generated_parquet(&history, &external)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(table.rows.len(), 3);
            assert_eq!(table.rows[0][0], SltValue::Integer(2));
            assert_eq!(table.rows[1], table.rows[2]);
            history.push(history[1].clone());
            assert!(generated_parquet(&history, &external).await.is_err());
            history.pop();
            history[1].sql = copy.replace("id DESC", "random()");
            assert!(generated_parquet(&history, &external).await.is_err());
            assert!(!Path::new(&target).exists());
        }

        #[tokio::test]
        async fn inventory_resumes_independent_query_after_unrelated_copy_taint() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            let copy_target = dir.path().join("ignored.parquet");
            fs::write(
                root.join("copy.slt"),
                format!(
                    "statement ok\nCREATE TABLE users (id BIGINT) AS VALUES (1), (2);\n\nquery I\nCOPY (SELECT * FROM users) TO '{}';\n----\n2\n\nquery I rowsort\nSELECT id FROM users;\n----\n1\n2\n",
                    copy_target.display()
                ),
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            let output = fs::read_to_string(report).unwrap();
            let queries = output
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 2);
            assert_eq!(queries[0]["outcome"], "adapter_blocked");
            assert_eq!(queries[1]["outcome"], "isolated_pass");
            assert_eq!(queries[1]["prior_query_unverified"], true);
        }

        #[tokio::test]
        async fn inventory_keeps_required_query_block_mutation_fail_closed() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(
                root.join("update.slt"),
                "statement ok\nCREATE TABLE users (id BIGINT) AS VALUES (1), (2);\n\nquery I\nUPDATE users SET id = 2 WHERE id = 1;\n----\n1\n\nquery I rowsort\nSELECT id FROM users;\n----\n2\n2\n",
            )
            .unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("failed"), None);
            let output = fs::read_to_string(report).unwrap();
            let queries = output
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|record| record["kind"] == "query")
                .collect::<Vec<_>>();
            assert_eq!(queries.len(), 2);
            assert_eq!(queries[1]["detail"], "unreplayed_session_state");
            assert_eq!(
                queries[1]["first_session_taint"]["reason"]["kind"],
                "update"
            );
        }

        #[tokio::test]
        async fn cte_source_preparation_reaches_native_admission_and_reports_outcome() {
            let oracle = SessionContext::new();
            oracle
                .sql("CREATE TABLE users (value BIGINT) AS VALUES (1), (2);")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let rows = oracle
        .sql("WITH picked AS (SELECT value FROM users WHERE value > 1) SELECT value FROM picked")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
            assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 1);

            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("cte.slt"), "statement ok\nCREATE TABLE users (value BIGINT) AS VALUES (1), (2);\n\nquery I rowsort\nWITH picked AS (SELECT value FROM users WHERE value > 1) SELECT value FROM picked;\n----\n2\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            let text = fs::read_to_string(report).unwrap();
            let record = text
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .find(|record| record["kind"] == "query")
                .unwrap();
            eprintln!(
                "CTE inventory outcome: {}: {}",
                record["outcome"], record["detail"]
            );
            assert!(matches!(
                record["outcome"].as_str(),
                Some("passed" | "isolated_pass")
            ));
            assert_eq!(counts.get("admission_rejected"), None);
            assert_eq!(counts.get("failed"), None);
            assert_eq!(counts.get("adapter_blocked"), None);
        }
    }
}
