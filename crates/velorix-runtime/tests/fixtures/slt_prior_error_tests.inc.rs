mod prior_error_tests_56 {
    use super::*;

    const CREATE: &str = "create or replace table t as select column1 as value, column2 as time from (select * from (values
  (1, timestamp '2022-01-01 00:00:30'),
  (2, timestamp '2022-01-01 01:00:10'),
  (3, timestamp '2022-01-02 00:00:20')
) as sq) as sq";
    const POSTGRES: &str = "set datafusion.sql_parser.dialect = 'PostgreSQL';";
    const RESET: &str = "reset datafusion.sql_parser.dialect;";
    const DROP: &str = "drop table t;";
    const USING: &str = "select * from t ORDER BY time USING <;";
    const USING_ERROR: &str =
        "DataFusion error: This feature is not implemented: ORDER BY USING is not supported: <";

    // Use the SLT parser's actual matcher, including regex escaping in the corpus.
    fn failure(sql: &str, pattern: &str) -> EarlierStatement {
        let script = format!("statement error {pattern}\n{sql}\n");
        let records = sqllogictest::parse::<SltType>(&script).unwrap();
        let Record::Statement { sql, expected, .. } = &records[0] else {
            panic!("expected an SLT statement");
        };
        EarlierStatement {
            sql: sql.clone(),
            expected: expected.clone(),
            usable: true,
        }
    }

    // Original DF56 plan, independent of external fixture bindings.
    async fn assert_later_plan(history: &[EarlierStatement]) {
        let records = sqllogictest::parse::<SltType>(
            "query TT
EXPLAIN (COSTS OFF) SELECT 1;
----
logical_plan
01)Projection: Int64(1)
02)--EmptyRelation: rows=1
physical_plan
01)ProjectionExec: expr=[1 as Int64(1)]
02)--PlaceholderRowExec
",
        )
        .unwrap();
        let Record::Query { sql, expected, .. } = &records[0] else {
            panic!("expected an SLT query");
        };
        let (status, detail) = check_explain_56(history, sql, expected, None, None, None).await;
        assert_eq!(status, "exact_text", "{detail}");
    }

    #[tokio::test]
    async fn order_by_using_sees_the_replacement_before_reset_and_drop() {
        let mut history = generation_history(&[CREATE]);
        history.push(failure(
            "select * from t SORT BY time;",
            "DataFusion error: This feature is not implemented: SORT BY",
        ));
        history.extend(generation_history(&[POSTGRES]));
        history.push(failure(USING, USING_ERROR));
        history.extend(generation_history(&[RESET]));
        for sql in [
            "SELECT DISTINCT value FROM t ORDER BY time;",
            "SELECT DISTINCT date_trunc('hour', time)  FROM t ORDER BY time;",
        ] {
            history.push(failure(
                sql,
                r"DataFusion error: Error during planning: For SELECT DISTINCT, ORDER BY expressions t\.time must appear in select list",
            ));
        }
        history.extend(generation_history(&[DROP]));
        assert_later_plan(&history).await;

        // Scope the original next SELECT without opening its CSV. The disposable
        // catalog must not leak t or replay any of the rejected statements.
        let external = "CREATE EXTERNAL TABLE multiple_ordered_table (
  a0 INTEGER,
  a INTEGER,
  b INTEGER,
  c INTEGER,
  d INTEGER
)
STORED AS CSV
WITH ORDER (a ASC)
WITH ORDER (b ASC)
WITH ORDER (c ASC)
LOCATION '../core/tests/data/window_2.csv'
OPTIONS ('format.has_header' 'true');";
        history.extend(generation_history(&[external]));
        let query = "SELECT (b+a+c) AS result\nFROM multiple_ordered_table\nORDER BY result;";
        let (setup, oracle, taint, original) = relation_scope(&history, query).await.unwrap();
        assert_eq!(setup, [external]);
        assert_eq!(oracle, [POSTGRES, RESET, external]);
        assert_eq!(taint.unwrap().sql, CREATE);
        assert_eq!(original, query);
    }

    #[tokio::test]
    async fn order_by_using_requires_the_matching_error_and_a_live_historical_table() {
        let mut wrong_error = generation_history(&[CREATE, POSTGRES]);
        wrong_error.push(failure(USING, "ORDER BY USING is not supported: >"));
        assert!(relation_scope(&wrong_error, "SELECT 1").await.is_err());

        let mut wrong_table = generation_history(&[CREATE, POSTGRES]);
        wrong_table.push(failure(
            "select * from missing ORDER BY time USING <;",
            USING_ERROR,
        ));
        assert!(relation_scope(&wrong_table, "SELECT 1").await.is_err());

        // Neither the dropped generation nor the future replacement is live
        // at the failing statement, even though both have exactly the right schema.
        let mut gap = generation_history(&[CREATE, DROP, POSTGRES]);
        gap.push(failure(USING, USING_ERROR));
        gap.extend(generation_history(&[RESET, CREATE]));
        assert!(relation_scope(&gap, "SELECT 1").await.is_err());
    }

    #[tokio::test]
    async fn dialect_specific_prior_error_cannot_authorize_a_write() {
        // Even an any-error expectation cannot admit a write through the
        // PostgreSQL reparse. Both targets are session-local, never file paths.
        for sql in [
            "select * into copied from t ORDER BY time USING <;",
            "create table copied as select * from t ORDER BY time USING <;",
        ] {
            let mut history = generation_history(&[CREATE, POSTGRES]);
            history.push(EarlierStatement {
                sql: sql.into(),
                expected: StatementExpect::Error(sqllogictest::ExpectedError::Empty),
                usable: true,
            });
            assert!(relation_scope(&history, "SELECT 1").await.is_err(), "{sql}");
        }
    }

    #[tokio::test]
    async fn unknown_explain_option_is_checked_before_the_next_plan() {
        let mut history = generation_history(&[POSTGRES]);
        history.push(failure(
            "EXPLAIN (FOO) SELECT 1;",
            "DataFusion error: Error during planning: unknown EXPLAIN option: FOO",
        ));
        let (setup, oracle, _, _) = relation_scope(&history, "SELECT 1").await.unwrap();
        assert!(setup.is_empty());
        assert_eq!(oracle, [POSTGRES]);
        assert_later_plan(&history).await;

        history.push(failure(
            "EXPLAIN (BAR) SELECT 1;",
            "DataFusion error: Error during planning: unknown EXPLAIN option: FOO",
        ));
        assert!(relation_scope(&history, "SELECT 1").await.is_err());
    }
}
