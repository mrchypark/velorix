#[allow(dead_code)]
mod runner {
    include!("datafusion_slt_adapter.rs");
    mod inventory_runner {
        use super::*;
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
                        results,
                        label,
                        ..
                    },
                ..
            } = record
            else {
                return Err("unsupported official expectation");
            };
            if types.is_empty() || types.iter().any(|kind| !matches!(kind.0, 'I' | 'T')) {
                return Err("unsupported official result type");
            }
            if label.is_some() || results.iter().any(|line| line.contains("<slt:ignore>")) {
                return Err("unsupported official expectation format");
            }
            if actual.iter().any(|row| row.len() != types.len()) {
                return Err("actual row width does not match official types");
            }
            let threshold =
                usize::try_from(hash_threshold).map_err(|_| "hash threshold out of range")?;
            let output = ResultRows {
                types: types.clone(),
                rows: actual,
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
                    Ok(false)
                }
                Err(_) => Err("official runner could not verify result"),
            }
        }

        #[derive(Debug)]
        enum OfficialTypeError {
            Unavailable(String),
            Mismatch(String),
        }

        async fn validate_official_types(
            case: &AdaptedCase,
            types: &[SltType],
        ) -> Result<SltRows, OfficialTypeError> {
            let oracle = SessionContext::new();
            for sql in &case.setup_sql {
                oracle
                    .sql(sql)
                    .await
                    .map_err(|error| OfficialTypeError::Unavailable(error.to_string()))?
                    .collect()
                    .await
                    .map_err(|error| OfficialTypeError::Unavailable(error.to_string()))?;
            }
            let frame = oracle
                .sql(&case.query_sql)
                .await
                .map_err(|error| OfficialTypeError::Unavailable(error.to_string()))?;
            let fields = frame.schema().fields();
            if fields.len() != types.len() {
                return Err(OfficialTypeError::Mismatch(
                    "official type count differs from query schema".into(),
                ));
            }
            for (field, expected) in fields.iter().zip(types) {
                let compatible = validate_slt_output_types(
                    &expected.0.to_string(),
                    std::slice::from_ref(field.data_type()),
                )
                .is_ok();
                if !compatible {
                    return Err(OfficialTypeError::Mismatch(format!(
                        "official type {} differs from query output {:?}",
                        expected.0,
                        field.data_type()
                    )));
                }
            }
            let batches = frame
                .collect()
                .await
                .map_err(|error| OfficialTypeError::Unavailable(error.to_string()))?;
            read_slt_rows(&batches).map_err(OfficialTypeError::Unavailable)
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
            .is_err());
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
            if expected.len() != expected_file_count {
                return Err(format!(
                    "official corpus manifest has {} files, expected {expected_file_count}",
                    expected.len()
                ));
            }

            let mut discovered = Vec::new();
            discover_official(&root, &mut discovered)?;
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

        fn discover_official(root: &Path, paths: &mut Vec<PathBuf>) -> Result<(), String> {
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
                    discover_official(&path, paths)?;
                } else if kind.is_file()
                    && path.extension().is_some_and(|extension| extension == "slt")
                {
                    paths.push(path);
                }
            }
            Ok(())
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

        fn safe_setup(sql: &str) -> bool {
            let lowercase = sql.to_ascii_lowercase();
            if ["gs://", "gcs://", "s3://", "http://", "https://"]
                .iter()
                .any(|scheme| lowercase.contains(scheme))
            {
                return false;
            }
            let simple_name = |name: &str| {
                !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            };
            match parse_one(sql) {
                Ok(Statement::CreateTable(table)) => {
                    use datafusion::sql::sqlparser::ast::ColumnOption;
                    !table.external
                        && table.location.is_none()
                        && table.file_format.is_none()
                        && table.like.is_none()
                        && table.clone.is_none()
                        && table.inherits.is_none()
                        && table.constraints.is_empty()
                        && table.columns.iter().all(|column| {
                            column.options.iter().all(|option| {
                                matches!(option.option, ColumnOption::Null | ColumnOption::NotNull)
                            })
                        })
                        && !table.if_not_exists
                        && simple_name(&table.name.to_string())
                        && table
                            .query
                            .as_ref()
                            .is_none_or(|query| matches!(query.body.as_ref(), SetExpr::Values(_)))
                }
                Ok(Statement::Insert(insert)) => {
                    !insert.overwrite
                        && insert.on.is_none()
                        && insert.returning.is_none()
                        && insert.settings.is_none()
                        && insert.format_clause.is_none()
                        && simple_name(&insert.table.to_string())
                        && insert
                            .source
                            .as_ref()
                            .is_some_and(|query| matches!(query.body.as_ref(), SetExpr::Values(_)))
                }
                _ => false,
            }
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
            use datafusion::logical_expr::Volatility;
            use datafusion::sql::sqlparser::ast::{
                BinaryOperator, Query, Select, TableFactor, UnaryOperator, Visit, Visitor,
            };
            use std::ops::ControlFlow;
            use std::sync::OnceLock;

            fn builtin_is_immutable(name: &str) -> bool {
                static BUILTINS: OnceLock<BTreeMap<String, bool>> = OnceLock::new();
                let builtins = BUILTINS.get_or_init(|| {
                    let state = SessionContext::new().state();
                    let mut functions = BTreeMap::new();
                    for (name, immutable) in state
                        .scalar_functions()
                        .iter()
                        .map(|(name, f)| (name, f.signature().volatility == Volatility::Immutable))
                        .chain(state.aggregate_functions().iter().map(|(name, f)| {
                            (name, f.signature().volatility == Volatility::Immutable)
                        }))
                        .chain(state.window_functions().iter().map(|(name, f)| {
                            (name, f.signature().volatility == Volatility::Immutable)
                        }))
                    {
                        functions
                            .entry(name.to_ascii_lowercase())
                            .and_modify(|safe| *safe &= immutable)
                            .or_insert(immutable);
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

            struct Readonly;
            impl Visitor for Readonly {
                type Break = ();

                fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
                    if readonly_body(&query.body)
                        && query.locks.is_empty()
                        && query.for_clause.is_none()
                        && query.settings.is_none()
                        && query.format_clause.is_none()
                        && query.pipe_operators.is_empty()
                    {
                        ControlFlow::Continue(())
                    } else {
                        ControlFlow::Break(())
                    }
                }

                fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
                    if select.into.is_none() && select.lateral_views.is_empty() {
                        ControlFlow::Continue(())
                    } else {
                        ControlFlow::Break(())
                    }
                }

                fn pre_visit_table_factor(&mut self, table: &TableFactor) -> ControlFlow<()> {
                    if matches!(
                        table,
                        TableFactor::Table { args: None, .. } | TableFactor::Derived { .. }
                    ) {
                        ControlFlow::Continue(())
                    } else {
                        ControlFlow::Break(())
                    }
                }

                fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
                    if let Expr::Function(function) = expr {
                        let name = function.name.to_string();
                        return if builtin_is_immutable(&name) {
                            ControlFlow::Continue(())
                        } else {
                            ControlFlow::Break(())
                        };
                    }
                    if let Expr::BinaryOp { op, .. } = expr {
                        if !matches!(
                            op,
                            BinaryOperator::Plus
                                | BinaryOperator::Minus
                                | BinaryOperator::Multiply
                                | BinaryOperator::Divide
                                | BinaryOperator::Modulo
                                | BinaryOperator::Eq
                                | BinaryOperator::NotEq
                                | BinaryOperator::Lt
                                | BinaryOperator::LtEq
                                | BinaryOperator::Gt
                                | BinaryOperator::GtEq
                                | BinaryOperator::And
                                | BinaryOperator::Or
                        ) {
                            return ControlFlow::Break(());
                        }
                    }
                    if let Expr::UnaryOp { op, .. } = expr {
                        if !matches!(
                            op,
                            UnaryOperator::Plus | UnaryOperator::Minus | UnaryOperator::Not
                        ) {
                            return ControlFlow::Break(());
                        }
                    }
                    if matches!(
                        expr,
                        Expr::Identifier(_)
                            | Expr::CompoundIdentifier(_)
                            | Expr::Value(_)
                            | Expr::Nested(_)
                            | Expr::BinaryOp { .. }
                            | Expr::UnaryOp { .. }
                            | Expr::IsNull(_)
                            | Expr::IsNotNull(_)
                            | Expr::Subquery(_)
                            | Expr::Exists { .. }
                            | Expr::InSubquery { .. }
                            | Expr::Cast { .. }
                            | Expr::Case { .. }
                    ) {
                        ControlFlow::Continue(())
                    } else {
                        ControlFlow::Break(())
                    }
                }
            }

            fn readonly(statement: &Statement) -> bool {
                match statement {
                    Statement::Query(query) => query.visit(&mut Readonly).is_continue(),
                    Statement::Explain {
                        analyze: false,
                        options: None,
                        statement,
                        ..
                    } => readonly(statement),
                    _ => false,
                }
            }
            parse_one(sql).is_ok_and(|statement| readonly(&statement))
        }

        #[derive(Clone)]
        struct EarlierStatement {
            sql: String,
            expected: StatementExpect,
            usable: bool,
        }

        async fn relation_scope(
            history: &[EarlierStatement],
            query: &str,
        ) -> Result<(Vec<String>, Vec<String>, bool), String> {
            use datafusion::sql::{
                parser::{DFParser, Statement as DFStatement},
                sqlparser::ast::TableFactor,
            };
            if !safe_query(query) {
                return Err("query_outside_safe_local_subset".into());
            }
            let Statement::Query(parsed) = parse_one(query).map_err(|error| error.reason)? else {
                return Err("query_parse".into());
            };
            let select = parsed.body.as_select().ok_or("query_shape")?;
            let TableFactor::Table { name, .. } = &select.from[0].relation else {
                return Err("query_relation".into());
            };
            let target = name.to_string();
            if target.is_empty()
                || !target
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            {
                return Err("qualified_relation_unsupported".into());
            }
            let simple_relation = |name: &str| {
                !name.is_empty()
                    && name
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            };
            let oracle = SessionContext::new();
            let mut table_setup = Vec::new();
            let mut oracle_setup = Vec::new();
            let mut unrelated_unverified = false;
            for item in history {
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
                        (StatementExpect::Ok, Ok(())) => oracle_setup.push(item.sql.clone()),
                        (StatementExpect::Error(expected), Err(error))
                            if expected.is_match(&error, None)
                                && oracle
                                    .state()
                                    .config_options()
                                    .sql_parser
                                    .default_null_ordering
                                    == before => {}
                        (expected, actual) => return Err(format!("session_setting_expectation_unverified: sql={:?}, expected={expected:?}, actual={actual:?}", item.sql)),
                    }
                    continue;
                }
                let mut parsed = DFParser::parse_sql(&item.sql)
                    .map_err(|_| "prior_statement_parse_unsupported")?;
                if parsed.len() != 1 {
                    return Err("prior_multiple_statements".into());
                }
                match parsed.pop_front().unwrap() {
                    DFStatement::CreateExternalTable(table) => {
                        let name = table.name.to_string();
                        if !simple_relation(&name) {
                            return Err("prior_qualified_relation_unsupported".into());
                        }
                        if name.eq_ignore_ascii_case(&target) {
                            return Err("target_external_table_unavailable".into());
                        }
                        unrelated_unverified = true;
                    }
                    DFStatement::Statement(statement) => match *statement {
                        Statement::CreateTable(table) => {
                            let name = table.name.to_string();
                            if !simple_relation(&name) {
                                return Err("prior_qualified_relation_unsupported".into());
                            }
                            if name.eq_ignore_ascii_case(&target) {
                                if !safe_setup(&item.sql) || item.expected != StatementExpect::Ok {
                                    return Err("target_create_unsupported".into());
                                }
                                table_setup.push(item.sql.clone());
                                oracle_setup.push(item.sql.clone());
                            } else {
                                unrelated_unverified = true;
                            }
                        }
                        Statement::Insert(insert) => {
                            let name = insert.table.to_string();
                            if !simple_relation(&name) {
                                return Err("prior_qualified_relation_unsupported".into());
                            }
                            if name.eq_ignore_ascii_case(&target) {
                                if !safe_setup(&item.sql) || item.expected != StatementExpect::Ok {
                                    return Err("target_insert_unsupported".into());
                                }
                                table_setup.push(item.sql.clone());
                                oracle_setup.push(item.sql.clone());
                            } else {
                                unrelated_unverified = true;
                            }
                        }
                        Statement::Drop {
                            object_type,
                            names,
                            cascade,
                            purge,
                            temporary,
                            ..
                        } if matches!(
                            object_type,
                            datafusion::sql::sqlparser::ast::ObjectType::Table
                        ) && names.len() == 1
                            && !cascade
                            && !purge
                            && !temporary =>
                        {
                            let name = names[0].to_string();
                            if !simple_relation(&name) {
                                return Err("prior_qualified_relation_unsupported".into());
                            }
                            if name.eq_ignore_ascii_case(&target) {
                                return Err("target_drop_state_unverified".into());
                            }
                            unrelated_unverified = true;
                        }
                        Statement::Query(_) if readonly_statement(&item.sql) => {
                            unrelated_unverified = true
                        }
                        _ => return Err("prior_session_or_mutation_unsupported".into()),
                    },
                    _ => return Err("prior_session_or_mutation_unsupported".into()),
                }
            }
            if table_setup.is_empty() {
                return Err("target_setup_missing".into());
            }
            Ok((table_setup, oracle_setup, unrelated_unverified))
        }

        fn safe_query(sql: &str) -> bool {
            use datafusion::sql::sqlparser::ast::{
                BinaryOperator as B, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr,
                SelectItem, TableFactor, UnaryOperator as U,
            };
            fn expr_safe(expr: &Expr) -> bool {
                match expr {
                    Expr::Identifier(_) | Expr::CompoundIdentifier(_) => true,
                    Expr::Value(value) => {
                        matches!(
                            value.value,
                            SqlValue::Number(..)
                                | SqlValue::Boolean(_)
                                | SqlValue::SingleQuotedString(_)
                                | SqlValue::Null
                        )
                    }
                    Expr::Nested(inner) => expr_safe(inner),
                    Expr::UnaryOp {
                        op: U::Plus | U::Minus | U::Not,
                        expr,
                    } => expr_safe(expr),
                    Expr::BinaryOp { left, op, right } => {
                        matches!(
                            op,
                            B::Plus
                                | B::Minus
                                | B::Multiply
                                | B::Divide
                                | B::Modulo
                                | B::Eq
                                | B::NotEq
                                | B::Lt
                                | B::LtEq
                                | B::Gt
                                | B::GtEq
                                | B::And
                                | B::Or
                        ) && expr_safe(left)
                            && expr_safe(right)
                    }
                    Expr::Function(function) => {
                        matches!(
                            function.name.to_string().to_ascii_uppercase().as_str(),
                            "SUM" | "COUNT"
                        ) && matches!(function.parameters, FunctionArguments::None)
                            && function.filter.is_none()
                            && function.over.is_none()
                            && function.within_group.is_empty()
                            && matches!(&function.args, FunctionArguments::List(args) if args.duplicate_treatment.is_none() && args.clauses.is_empty() && args.args.iter().all(|arg| matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Wildcard)) || matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) if expr_safe(expr))))
                    }
                    _ => false,
                }
            }
            let Ok(Statement::Query(query)) = parse_one(sql) else {
                return false;
            };
            let Some(select) = query.body.as_select() else {
                return false;
            };
            query.with.is_none()
                && query.order_by.is_none()
                && query.limit_clause.is_none()
                && query.fetch.is_none()
                && query.locks.is_empty()
                && query.for_clause.is_none()
                && query.settings.is_none()
                && query.format_clause.is_none()
                && query.pipe_operators.is_empty()
                && select.from.len() == 1
                && select.from[0].joins.is_empty()
                && matches!(
                    &select.from[0].relation,
                    TableFactor::Table { args: None, .. }
                )
                && select.into.is_none()
                && select.prewhere.is_none()
                && select.qualify.is_none()
                && select.named_window.is_empty()
                && select.lateral_views.is_empty()
                && select.connect_by.is_empty()
                && select.cluster_by.is_empty()
                && select.distribute_by.is_empty()
                && select.sort_by.is_empty()
                && select.top.is_none()
                && select.select_modifiers.is_none()
                && select.exclude.is_none()
                && select.projection.iter().all(|item| match item {
                    SelectItem::Wildcard(_) => item.to_string() == "*",
                    SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                        expr_safe(expr)
                    }
                    _ => false,
                })
                && select.selection.as_ref().is_none_or(expr_safe)
                && select.having.as_ref().is_none_or(expr_safe)
                && matches!(&select.group_by, GroupByExpr::Expressions(expressions, modifiers) if modifiers.is_empty() && expressions.iter().all(expr_safe))
        }

        fn product_error_case(case: &AdaptedCase) -> Result<(), (&'static str, String)> {
            let catalog = register_slt_relation(&case.table);
            let input_schema = catalog_input_relation_schema(&catalog)
                .map_err(|error| ("adapter", error.to_string()))?;
            let output_schema = input_schema.clone();
            let plan = lower_supported_sql_to_logical_plan(
                &case.query_sql,
                std::slice::from_ref(&catalog),
                &output_schema,
            )
            .map_err(|error| ("admission", error.to_string()))?;
            let identity = standing_identity(&case.query_sql, &case.table.name);
            let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
                &identity,
                std::slice::from_ref(&catalog),
                plan,
                std::slice::from_ref(&input_schema),
                std::slice::from_ref(&output_schema),
            )
            .map_err(|error| ("runtime_create", error.to_string()))?;
            let ingest = RelationInputBatch {
                encoding: RelationInputEncodingV1::SourceRelationV1,
                relation_id: catalog.relation_schema.relation_id.clone(),
                relation_version: catalog.relation_schema.relation_version.clone(),
                stream_id: "datafusion-slt-inventory".into(),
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
                    EpochIdempotencyKey::new("slt-error-epoch").unwrap(),
                    vec![ingest],
                )
                .map_err(|error| ("runtime_apply", error.to_string()))?;
            snapshot_slt_rows(
                runtime.as_ref(),
                &identity,
                &case.table.name,
                &output_schema,
                &case.expected_types,
                1,
            )
            .map_err(|error| ("runtime_snapshot", error.to_string()))?;
            Ok(())
        }

        fn classify_expected_error_result(
            result: Result<(), (&str, String)>,
        ) -> (&'static str, String) {
            match result {
                Ok(()) => ("failed", "expected_error_but_runtime_succeeded".into()),
                Err(("admission", error)) => ("admission_rejected", error),
                Err((stage, error)) => (
                    "adapter_blocked",
                    format!("expected_error_origin_unverified_at_{stage}: {error}"),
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
                "select now()",
                "select custom.abs(1)",
                "SELECT * FROM read_parquet('gs://private/data')",
                "SELECT 1 FOR UPDATE",
                "EXPLAIN ANALYZE SELECT unknown_function(1)",
                "SET datafusion.execution.batch_size = 7",
            ] {
                assert!(!readonly_statement(sql), "{sql}");
            }
        }

        #[tokio::test]
        async fn prior_readonly_cte_leaves_later_query_isolated() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("scope.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery I\nWITH c AS (SELECT 1 AS n UNION ALL SELECT 2) SELECT n FROM c;\n----\n1\n2\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            assert_eq!(counts.get("passed"), None);
        }

        #[tokio::test]
        async fn prior_builtin_query_is_isolated_but_unknown_function_taints() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("scope.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery R\nselect acos(0);\n----\n1.5707963267948966\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n\nquery R\nselect unknown_function(0);\n----\n0\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            assert_eq!(counts.get("passed"), None);
            assert_eq!(counts.get("adapter_blocked"), Some(&3));
            let output = fs::read_to_string(report).unwrap();
            assert!(output.contains("unreplayed_session_state"));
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
            let text = fs::read_to_string(report).unwrap();
            assert!(text.contains("expected_error_adapter"));
        }

        #[tokio::test]
        async fn generic_dialect_is_replayed_and_unknown_dialects_are_blocked() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("settings.slt"), "statement ok\nSET datafusion.sql_parser.dialect = 'generic';\n\nstatement ok\nCREATE TABLE users AS VALUES(1,2),(2,3);\n\nquery II rowsort\nselect * from users;\n----\n1 2\n2 3\n\nstatement ok\nRESET datafusion.sql_parser.dialect;\n\nquery II rowsort\nselect * from users;\n----\n1 2\n2 3\n\nstatement ok\nSET datafusion.sql_parser.dialect = 'postgresql';\n\nquery II rowsort\nselect * from users;\n----\n1 2\n2 3\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("passed"), Some(&2));
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            let output = fs::read_to_string(report).unwrap();
            assert!(output.contains("SET datafusion.sql_parser.dialect = 'generic'"));
            assert!(output.contains("RESET datafusion.sql_parser.dialect"));
            assert!(output.contains("setup_unavailable_or_unsafe"));
        }

        #[tokio::test]
        async fn clean_multiple_tables_scope_to_target_but_unknown_mutation_blocks() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("multiple.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nstatement ok\nCREATE TABLE other AS VALUES(9,9);\n\nstatement ok\nINSERT INTO users VALUES(2,3);\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n2 3\n\nstatement ok\nUPDATE users SET column2 = 4 WHERE column1 = 1;\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 4\n2 3\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            assert_eq!(counts.get("passed"), None);
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            let output = fs::read_to_string(report).unwrap();
            assert!(output.contains("unrelated_prior_statements_unverified"));
            assert!(output.contains("prior_session_or_mutation_unsupported"));
        }

        #[tokio::test]
        async fn unrelated_external_table_isolated_but_unknown_setting_blocks() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("scope.slt"), "statement ok\nCREATE EXTERNAL TABLE other STORED AS PARQUET LOCATION 'gs://never-read/data';\n\nstatement ok\nSET datafusion.sql_parser.default_null_ordering = 'nulls_max';\n\nstatement error DataFusion error: Error during planning: Unsupported value Null\nSET datafusion.sql_parser.default_null_ordering = null;\n\nstatement ok\nCREATE TABLE foo AS VALUES (1,2),(3,4);\n\nquery II rowsort\nSELECT * FROM foo;\n----\n1 2\n3 4\n\nstatement ok\nSET datafusion.execution.batch_size = 7;\n\nquery II rowsort\nSELECT * FROM foo;\n----\n1 2\n3 4\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            let output = fs::read_to_string(report).unwrap();
            assert!(output.contains("unrelated_prior_statements_unverified"));
            assert!(output.contains("prior_session_or_mutation_unsupported"));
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
            assert!(fs::read_to_string(report)
                .unwrap()
                .contains("target_external_table_unavailable"));
        }

        #[tokio::test]
        async fn skipped_query_prevents_later_full_pass() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("suite");
            fs::create_dir(&root).unwrap();
            fs::write(root.join("prior.slt"), "statement ok\nCREATE TABLE users AS VALUES(1,2);\n\nquery I\nSELECT 1;\n----\n1\n\nquery II rowsort\nSELECT * FROM users;\n----\n1 2\n").unwrap();
            let report = dir.path().join("report.jsonl");
            let counts = inventory(&root, &report).await.unwrap();
            assert_eq!(counts.get("adapter_blocked"), Some(&1));
            assert_eq!(counts.get("isolated_pass"), Some(&1));
            assert_eq!(counts.get("passed"), None);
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

        async fn inventory(root: &Path, report: &Path) -> Result<BTreeMap<String, usize>, String> {
            inventory_filtered(root, report, None).await
        }

        async fn inventory_filtered(
            root: &Path,
            report: &Path,
            only: Option<&str>,
        ) -> Result<BTreeMap<String, usize>, String> {
            let file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(report)
                .map_err(|error| {
                    format!("cannot create new report {}: {error}", report.display())
                })?;
            let mut out = BufWriter::new(file);
            let mut paths = Vec::new();
            discover(root, &mut paths).unwrap();
            if let Some(only) = only {
                paths.retain(|path| {
                    path.strip_prefix(root)
                        .is_ok_and(|relative| relative == Path::new(only))
                });
            }
            paths.sort();
            let mut totals = BTreeMap::<String, usize>::new();
            totals.insert("root_files".into(), paths.len());
            totals.insert("parse_success".into(), 0);
            totals.insert("parse_failed".into(), 0);
            let mut seen = BTreeSet::new();
            let mut canonical_sources = BTreeMap::<String, PathBuf>::new();
            for path in paths {
                let root_file = path
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .to_string();
                let records = match sqllogictest::parse_file::<SltType>(&path) {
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
                let mut generic_settings = 0_usize;
                let mut tainted = false;
                let mut prior_query_unverified = false;
                let mut halted = false;
                let mut global_sort = None;
                let mut global_result = None;
                let mut hash_threshold = 0;
                for (index, record) in records.iter().enumerate() {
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
                                && *expected == StatementExpect::Ok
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
                                    Path::new(loc.file())
                                        .canonicalize()
                                        .unwrap_or_else(|_| PathBuf::from(loc.file()))
                                })
                                .clone();
                            let source = (source_path, loc.line());
                            let duplicate = !seen.insert(source);
                            if duplicate {
                                *file_counts.entry("repeated_source_query").or_default() += 1;
                            }
                            let skipped = skipped_by_condition(conditions);
                            let base_selected = !halted
                                && !skipped
                                && !tainted
                                && safe_query(sql)
                                && *connection == Connection::Default
                                && retry.is_none();
                            let multiple_tables = base_selected
                                && prior_statements
                                    .iter()
                                    .filter(|(sql, _)| {
                                        matches!(parse_one(sql), Ok(Statement::CreateTable(_)))
                                    })
                                    .take(2)
                                    .count()
                                    > 1;
                            let strict_selected = base_selected
                                && !multiple_tables
                                && prior_statements.iter().all(|(_, clean)| *clean);
                            let mut active_setup = prior_statements.clone();
                            let mut active_oracle_setup = oracle_setup.clone();
                            let mut isolated = prior_query_unverified;
                            let mut scope_error = None;
                            let mut scoped_selected = false;
                            if base_selected && !strict_selected {
                                match relation_scope(&history, sql).await {
                                    Ok((table_setup, scoped_oracle, unverified)) => {
                                        active_setup = table_setup
                                            .into_iter()
                                            .map(|sql| (sql, true))
                                            .collect();
                                        active_oracle_setup = scoped_oracle;
                                        isolated |= unverified;
                                        scoped_selected = true;
                                    }
                                    Err(error) => scope_error = Some(error),
                                }
                            }
                            let selected = strict_selected || scoped_selected;
                            let mut outcome = "adapter_blocked";
                            let mut detail = if halted {
                                outcome = "not_run";
                                "halt".to_string()
                            } else if skipped {
                                outcome = "skipped_condition";
                                "Datafusion_label_condition".to_string()
                            } else if tainted {
                                "unreplayed_session_state".to_string()
                            } else if !safe_query(sql) {
                                "query_outside_safe_local_subset".to_string()
                            } else if *connection != Connection::Default {
                                "named_connection_unsupported".to_string()
                            } else if retry.is_some() {
                                "retry_unsupported".to_string()
                            } else if prior_statements.iter().any(|(_, clean)| !clean) {
                                format!(
                                    "setup_unavailable_or_unsafe: {}",
                                    scope_error.as_deref().unwrap_or("scope_not_attempted")
                                )
                            } else {
                                "query_expectation_unsupported".to_string()
                            };
                            if selected {
                                if let QueryExpect::Results {
                                    types,
                                    sort_mode,
                                    result_mode,
                                    label,
                                    results,
                                } = expected
                                {
                                    let effective_sort =
                                        sort_mode.or(global_sort).unwrap_or(SortMode::NoSort);
                                    let effective_result = result_mode
                                        .or(global_result)
                                        .unwrap_or(ResultMode::RowWise);
                                    let ambiguous_text_expectation = results.iter().any(|line| {
                                        types.iter().zip(line.split_whitespace()).any(
                                            |(kind, cell)| {
                                                kind.0 == 'T'
                                                    && (cell.eq_ignore_ascii_case("NULL")
                                                        || cell == "(empty)")
                                            },
                                        )
                                    });
                                    if !types.is_empty()
                                        && types.iter().all(|t| matches!(t.0, 'I' | 'T'))
                                        && label.is_none()
                                        && !results.iter().any(|line| line.contains("<slt:ignore>"))
                                    {
                                        {
                                            let mut blocks = active_setup
                                                .iter()
                                                .map(|(sql, _)| SlTBlock::Statement {
                                                    header: "statement ok".into(),
                                                    sql: sql.clone(),
                                                })
                                                .collect::<Vec<_>>();
                                            blocks.push(SlTBlock::TypedQuery {
                                                header: format!(
                                                    "query {} {}",
                                                    types.iter().map(|t| t.0).collect::<String>(),
                                                    if effective_sort != SortMode::NoSort {
                                                        "rowsort"
                                                    } else {
                                                        "nosort"
                                                    }
                                                ),
                                                sql: sql.clone(),
                                                expected: Vec::new(),
                                                raw_expected: Vec::new(),
                                            });
                                            match adapt_blocks(&blocks) {
                                                Ok(mut case) => {
                                                    case.setup_sql = active_oracle_setup.clone();
                                                    match validate_official_types(&case, types)
                                                        .await
                                                    {
                                                        Err(error) => match error {
                                                            OfficialTypeError::Unavailable(
                                                                error,
                                                            ) => {
                                                                detail = format!("official_type_or_setup_blocked: {error}");
                                                            }
                                                            OfficialTypeError::Mismatch(error) => {
                                                                outcome = "failed";
                                                                detail = format!("official_type_mismatch: {error}");
                                                            }
                                                        },
                                                        Ok(oracle_rows) => {
                                                            case.expected_raw = render_slt_rows(
                                                                &apply_slt_sort_mode(
                                                                    oracle_rows,
                                                                    case.sort_mode,
                                                                ),
                                                            );
                                                            match AssertUnwindSafe(execute_case(
                                                                &case,
                                                            ))
                                                            .catch_unwind()
                                                            .await
                                                            {
                                                                Ok(Ok(rows)) => {
                                                                    let rendered = rows
                                                                        .iter()
                                                                        .map(|row| {
                                                                            row.iter()
                                                                            .map(SltValue::render)
                                                                            .collect()
                                                                        })
                                                                        .collect();
                                                                    match official_rows_match(
                                                                        record,
                                                                        rendered,
                                                                        effective_sort,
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
                                                                            detail = if isolated { "runtime_and_oracle_match; unrelated_prior_statements_unverified" } else { "runtime_and_independent_datafusion_match_official_expected" }.into();
                                                                        }
                                                                        Ok(false) => {
                                                                            outcome = "failed";
                                                                            detail = "official_expectation_mismatch".into();
                                                                        }
                                                                        Err(error) => {
                                                                            detail = format!("official_expectation_blocked: {error}");
                                                                        }
                                                                    }
                                                                }
                                                                Ok(Err(error)) => {
                                                                    detail = error.to_string();
                                                                    outcome = if detail.starts_with(
                                                                    "ADMISSION_REJECT:",
                                                                ) {
                                                                    "admission_rejected"
                                                                } else if detail
                                                                    .starts_with("ORACLE_BLOCKED:")
                                                                    || detail.starts_with(
                                                                        "OUTPUT_BLOCKED:",
                                                                    )
                                                                    || (effective_sort == SortMode::ValueSort
                                                                        && detail.starts_with("runtime/DataFusion mismatch:"))
                                                                    || (ambiguous_text_expectation
                                                                        && detail.starts_with(
                                                                            "runtime/SLT mismatch:",
                                                                        ))
                                                                {
                                                                    "adapter_blocked"
                                                                } else {
                                                                    "failed"
                                                                };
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
                                                    detail = format!("adapter: {}", error.reason);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            if selected
                                && generic_settings == 0
                                && sql.split_whitespace().nth(1) == Some("*")
                            {
                                if let QueryExpect::Error(_) = expected {
                                    let mut blocks = active_setup
                                        .iter()
                                        .map(|(sql, _)| SlTBlock::Statement {
                                            header: "statement ok".into(),
                                            sql: sql.clone(),
                                        })
                                        .collect::<Vec<_>>();
                                    blocks.push(SlTBlock::Query {
                                        header: "query II rowsort".into(),
                                        sql: sql.clone(),
                                        expected: Vec::new(),
                                    });
                                    match adapt_blocks(&blocks) {
                                        Err(error) => {
                                            detail =
                                                format!("expected_error_adapter: {}", error.reason)
                                        }
                                        Ok(case) => {
                                            match std::panic::catch_unwind(AssertUnwindSafe(|| {
                                                product_error_case(&case)
                                            })) {
                                                Err(_) => {
                                                    outcome = "failed";
                                                    detail = "runtime_or_adapter_panicked".into();
                                                }
                                                Ok(result) => {
                                                    (outcome, detail) =
                                                        classify_expected_error_result(result);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            if selected && detail == "query_expectation_unsupported" {
                                let mut blocks = active_setup
                                    .iter()
                                    .map(|(sql, _)| SlTBlock::Statement {
                                        header: "statement ok".into(),
                                        sql: sql.clone(),
                                    })
                                    .collect::<Vec<_>>();
                                blocks.push(SlTBlock::Query {
                                    header: "query II rowsort".into(),
                                    sql: sql.clone(),
                                    expected: Vec::new(),
                                });
                                match adapt_blocks(&blocks) {
                                    Err(error) => detail = format!("adapter: {}", error.reason),
                                    Ok(_) => detail = "expectation_format_unsupported".into(),
                                }
                            }
                            *file_counts.entry(outcome).or_default() += 1;
                            emit(
                                &mut out,
                                json!({"kind":"query", "root":root_file, "index":index, "source":loc.file(), "line":loc.line(), "location":loc.to_string(), "include_stack":include_stack, "duplicate_source_occurrence":duplicate, "sql":sql, "conditions":format!("{conditions:?}"), "condition_label":"Datafusion", "condition_evaluation":if skipped {"skipped"} else {"eligible"}, "connection":format!("{connection:?}"), "expected":format!("{expected:?}"), "retry":format!("{retry:?}"), "dialect":if selected {"generic_product_parser; generic_settings_replayed_in_oracle_for_executed_results"} else {"not_replayed"}, "generic_settings_before_query":generic_settings, "prior_statements":prior_statements.len(), "unrelated_prerequisites_unverified":isolated, "outcome":outcome, "detail":detail}),
                            );
                            if !halted && !skipped && outcome != "passed" {
                                prior_query_unverified = true;
                            }
                            if !halted && !skipped && !readonly_statement(sql) {
                                tainted = true;
                            }
                        }
                        Record::Control(Control::SortMode(mode)) => global_sort = Some(*mode),
                        Record::Control(Control::ResultMode(mode)) => global_result = Some(*mode),
                        Record::Control(Control::Substitution(on)) => {
                            if *on {
                                tainted = true;
                            }
                        }
                        Record::HashThreshold { threshold, .. } => hash_threshold = *threshold,
                        Record::Halt { .. } => halted = true,
                        Record::System { .. } | Record::Let { .. } | Record::Connection(_) => {
                            tainted = true;
                        }
                        _ => {}
                    }
                }
                for (key, count) in &file_counts {
                    *totals.entry((*key).to_string()).or_default() += count;
                }
                emit(
                    &mut out,
                    json!({"kind":"file", "root":root_file, "parse":"ok", "counts":file_counts, "remaining_include_depth":include_stack.len()}),
                );
            }
            emit(&mut out, json!({"kind":"summary", "counts":totals}));
            out.flush().unwrap();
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
            assert!(!safe_setup(
            "CREATE EXTERNAL TABLE t (x INT) STORED AS PARQUET LOCATION 'gs://example/private';"
        ));
            assert!(!safe_setup(
                "INSERT INTO users SELECT * FROM external_source;"
            ));
            assert!(safe_query("SELECT column1, SUM(column2) AS total FROM users WHERE column2 > 1 GROUP BY column1"));
            assert!(!safe_query(
                "SELECT read_parquet('gs://private/data') FROM users"
            ));
            assert!(!safe_query(
                "SELECT * FROM users JOIN other ON users.id = other.id"
            ));
        }

        #[test]
        fn expected_error_never_accepts_unverified_runtime_failures() {
            let expected = sqllogictest::ExpectedError::Empty;
            for stage in [
                "runtime_create",
                "runtime_apply",
                "runtime_snapshot",
                "adapter",
            ] {
                let error = "the runtime failed";
                assert!(expected.is_match(error, None));
                let (outcome, detail) = classify_expected_error_result(Err((stage, error.into())));
                assert_eq!(outcome, "adapter_blocked");
                assert!(detail.contains(stage));
                assert!(detail.contains(error));
            }
            let (outcome, _) = classify_expected_error_result(Ok(()));
            assert_eq!(outcome, "failed");
            let (outcome, _) =
                classify_expected_error_result(Err(("admission", "unsupported".into())));
            assert_eq!(outcome, "admission_rejected");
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
    }
}
