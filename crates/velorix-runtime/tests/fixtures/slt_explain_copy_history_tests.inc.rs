#[cfg(test)]
mod explain_copy_history_tests_56 {
    use super::{
        explain_copy_history_56::{
            MAX_COPIES, MAX_RECORDS, MAX_SQL_BYTES, MAX_STATEMENT_BYTES, Prefix,
        },
        *,
    };

    const COPY: &str = "query I\nCOPY (VALUES (1,'a'), (1,'a'), (2,'b')) \
        TO 'test_files/scratch/demo/input.csv';\n----\n3\n\n";
    const CSV: &str = "statement ok\nCREATE EXTERNAL TABLE src (n INT, s TEXT) \
        STORED AS CSV LOCATION 'test_files/scratch/demo/input.csv';\n\n";
    const PLAN: &str = "EXPLAIN SELECT n FROM src";

    async fn accepted(script: &str) -> bool {
        accepted_for(script, PLAN).await
    }

    async fn accepted_for(script: &str, plan: &str) -> bool {
        let records = sqllogictest::parse::<SltType>(script).unwrap();
        let Some(mut prefix) = Prefix::new(&records) else {
            return false;
        };
        prefix.replay(&records, plan, None).await.is_some()
    }

    #[tokio::test]
    async fn unrelated_ctas_must_be_proven_even_for_constant_plans() {
        for ddl in [
            "CREATE TABLE bad AS SELECT missing_column",
            "CREATE TABLE bad AS SELECT missing_column FROM src",
            "CREATE TABLE bad AS SELECT * FROM unknown_table",
            "CREATE TABLE bad AS SELECT * FROM src WHERE n > 0",
            "CREATE TABLE bad AS SELECT * FROM src UNION ALL SELECT * FROM missing",
            "CREATE TABLE bad (n INT) AS SELECT * FROM src",
            "CREATE TABLE bad (n INT) AS VALUES (1, 2)",
            "CREATE TABLE bad (n INT) AS VALUES (1 / 0)",
            "CREATE TABLE bad AS VALUES (unknown_column)",
        ] {
            let script = format!("{COPY}{CSV}statement ok\n{ddl};\n");
            assert!(!accepted_for(&script, "EXPLAIN SELECT 1").await, "{ddl}");
        }
        let valid = format!(
            "{COPY}{CSV}statement ok\nCREATE TABLE snapshot AS SELECT * FROM src;\n\n\
             statement ok\nCREATE TABLE typed (n INT) AS VALUES (1), (2);\n\n\
             statement ok\nCREATE TABLE inferred AS VALUES (1), (2);\n"
        );
        assert!(accepted_for(&valid, "EXPLAIN SELECT 1").await);
    }

    #[tokio::test]
    async fn derived_helpers_bind_the_prior_generation_not_the_current_create() {
        let script = format!(
            "{COPY}{CSV}statement ok\nCREATE TABLE dates (day_id INT) AS VALUES (1), (2);\n\n\
             statement ok\nCREATE TABLE casted AS SELECT arrow_cast(day_id, 'Date32') AS d \
             FROM dates;\n\nstatement ok\nCREATE TABLE doubled AS SELECT * FROM src \
             UNION ALL SELECT * FROM src;\n"
        );
        assert!(accepted_for(&script, "EXPLAIN SELECT 1").await);
        let missing = script.replace("arrow_cast(day_id", "arrow_cast(bad_id");
        assert!(!accepted_for(&missing, "EXPLAIN SELECT 1").await);
    }

    #[tokio::test]
    async fn unused_scratch_declarations_still_require_verified_providers() {
        let copy = "query I\nCOPY (SELECT 1 AS id) TO 'test_files/scratch/demo/p.parquet';\n\
                    ----\n1\n\n";
        let ddl = "statement ok\nCREATE EXTERNAL TABLE p STORED AS PARQUET \
                   LOCATION 'test_files/scratch/demo/p.parquet' WITH ORDER (id ASC);\n\n";
        let valid = format!("{copy}{ddl}");
        assert!(accepted_for(&valid, "EXPLAIN SELECT 1").await);
        let bad = ddl.replace("id ASC", "missing_column ASC");
        for script in [
            format!("{copy}{bad}"),
            format!("{valid}{}", bad.replace("TABLE p ", "TABLE alias_p ")),
            format!("{copy}{bad}statement ok\nDROP TABLE p;\n"),
            format!(
                "{COPY}{CSV}statement ok\nCREATE EXTERNAL TABLE other STORED AS CSV \
                     LOCATION 'unverified.csv';\n"
            ),
        ] {
            assert!(!accepted_for(&script, "EXPLAIN SELECT 1").await, "{script}");
        }
    }

    #[tokio::test]
    async fn typed_stream_reserves_a_name_but_never_a_source_or_provider() {
        let stream = r#"CREATE UNBOUNDED EXTERNAL TABLE data (
            "date" DATE, "ticker" VARCHAR, "time" TIMESTAMP,
        ) STORED AS CSV WITH ORDER ("date", "ticker", "time") LOCATION './a.parquet';"#;
        let prior = r#"EXPLAIN SELECT * FROM data WHERE ticker = 'A' ORDER BY "date", "time";"#;
        let create = "CREATE TABLE IF NOT EXISTS t1 (a INT) AS VALUES (1), (2);";
        let script = format!(
            "{COPY}statement ok\nCREATE TABLE t1 (n INT);\n\nstatement ok\nDROP TABLE t1;\n\n\
             statement ok\n{stream}\n\nquery TT\n{prior}\n----\n\n\
             query TT\nEXPLAIN WITH RECURSIVE nodes AS (SELECT 1 AS id UNION ALL \
             SELECT id + 1 AS id FROM nodes WHERE id < 10) SELECT * FROM nodes\n----\n\n\
             query TT\nEXPLAIN COPY (VALUES (1, 'foo')) TO 'test_files/scratch/demo/1.json';\n----\n\n\
             statement ok\n{create}\n"
        );
        let records = sqllogictest::parse::<SltType>(&script).unwrap();
        let index = records.iter().position(|r| {
            matches!(r, Record::Query { sql, .. } if sql == prior)
        }).unwrap();
        let mut prefix = Prefix::new(&records).unwrap();
        let taint = json!({"kind":"unsafe_query", "record_index":0});
        assert!(prefix.replay(&records[..index], prior, Some(&taint)).await.is_none());
        let target = "EXPLAIN SELECT count(*) FROM t1";
        let (history, isolated) = prefix.replay(&records, target, Some(&taint)).await.unwrap();
        assert!(!isolated);
        assert_eq!(history.len(), 5);
        assert_eq!(history[3].sql, stream);
        assert_eq!(history[4].sql, create);
        for dependent in [
            "EXPLAIN SELECT * FROM DATA",
            "EXPLAIN SELECT * FROM (SELECT * FROM data) x",
            "EXPLAIN SELECT 1 WHERE EXISTS (SELECT 1 FROM data)",
        ] {
            assert!(prefix.replay(&records, dependent, Some(&taint)).await.is_none());
        }
        let duplicate = script.replace("statement ok\nDROP TABLE t1;\n\n", "");
        assert!(!accepted_for(&duplicate, target).await);
        assert!(!accepted_for(&script.replace("VALUES (1), (2)", "SELECT 1"), target).await);
    }

    #[tokio::test]
    async fn schema_only_stream_rejects_unproven_declarations_and_later_effects() {
        let stream = r#"CREATE UNBOUNDED EXTERNAL TABLE events ("d" DATE, "s" VARCHAR)
            STORED AS CSV WITH ORDER ("d", "s") LOCATION './feed.csv'"#;
        let script = format!("{COPY}statement ok\n{stream}\n\n");
        let target = "EXPLAIN SELECT 1";
        assert!(accepted_for(&script, target).await);
        for bad in [
            stream.replace("UNBOUNDED ", ""),
            stream.replace("./feed.csv", "../feed.csv"),
            stream.replace("./feed.csv", "s3://bucket/feed.csv"),
            stream.replace("./feed.csv", "./test_files/scratch/demo/input.csv"),
            stream.replace("AS CSV", "AS PARQUET"),
            stream.replace("DATE", "DATE DEFAULT CURRENT_DATE"),
            stream.replace("\"s\"", "\"d\""),
            stream.replace("WITH ORDER (\"d\", \"s\")", "WITH ORDER (\"x\")"),
            format!("{stream} OPTIONS ('format.has_header' 'true')"),
        ] {
            assert!(!accepted_for(&script.replace(stream, &bad), target).await, "{bad}");
        }
        for effect in [
            "query I\nSELECT 1 FROM events\n----\n1\n",
            "query TT\nEXPLAIN ANALYZE SELECT * FROM events\n----\n",
            "query I\nCOPY events TO 'test_files/scratch/demo/feed.csv'\n----\n1\n",
            "statement ok\nCREATE TABLE snapshot AS SELECT * FROM events\n",
            "statement ok\nCREATE TABLE IF NOT EXISTS events (a INT) AS VALUES (1)\n",
            "statement ok\nDROP TABLE events\n",
        ] {
            assert!(!accepted_for(&format!("{script}{effect}"), target).await, "{effect}");
        }
    }

    #[tokio::test]
    async fn bounded_series_is_inert_only_when_observing_prior_explain() {
        let rolling = "EXPLAIN SELECT v1, SUM(v1) OVER (ORDER BY v1 ROWS BETWEEN \
                       1 PRECEDING AND CURRENT ROW) AS rolling_sum \
                       FROM generate_series(1, 1000) AS t1(v1);";
        for prior in [rolling, "EXPLAIN SELECT * FROM generate_series(1, 100)"] {
            let script = format!("{COPY}{CSV}query TT\n{prior}\n----\nnot a verified plan\n");
            let records = sqllogictest::parse::<SltType>(&script).unwrap();
            let index = records
                .iter()
                .rposition(|r| matches!(r, Record::Query { .. }))
                .unwrap();
            let taint = json!({"kind":"unsafe_query", "record_index":0});
            let mut prefix = Prefix::new(&records).unwrap();
            // The target is still rejected. Its unverified result never
            // becomes setup, nor does the original COPY disappear.
            assert!(
                prefix
                    .replay(&records[..index], prior, Some(&taint))
                    .await
                    .is_none()
            );
            let (history, isolated) = prefix.replay(&records, PLAN, Some(&taint)).await.unwrap();
            assert!(!isolated);
            assert_eq!(history.len(), 2);
            assert!(history[0].sql.starts_with("COPY"));
            assert!(history[1].sql.starts_with("CREATE EXTERNAL TABLE"));
            assert!(!accepted(&script.replace("----\n3", "----\n2")).await);
            assert!(!accepted(&format!("{script}\nsystem ok\necho never-executed\n")).await);
        }
    }

    #[tokio::test]
    async fn prior_explain_copy_is_neither_a_producer_nor_a_taint_witness() {
        let counter = "EXPLAIN WITH RECURSIVE nodes AS (SELECT 1 AS id UNION ALL \
            SELECT id + 1 AS id FROM nodes WHERE id < 10) SELECT * FROM nodes";
        let sink = "EXPLAIN COPY (VALUES (1, 'a')) TO 'test_files/scratch/demo/planned.csv';";
        let prior = format!("query TT\n{sink}\n----\nnot a verified result\n\n");
        let only_plan = sqllogictest::parse::<SltType>(&prior).unwrap();
        assert!(Prefix::new(&only_plan).is_none());

        let script = format!("{COPY}{CSV}query TT\n{counter}\n----\n\n{prior}");
        let records = sqllogictest::parse::<SltType>(&script).unwrap();
        let index = records
            .iter()
            .position(|r| matches!(r, Record::Query { sql, .. } if sql == sink))
            .unwrap();
        let mut prefix = Prefix::new(&records).unwrap();
        let taint = json!({"kind":"unsafe_query", "record_index":0});
        // A plan rejected as a target can still be observed as inert later.
        assert!(prefix.replay(&records[..index], sink, Some(&taint)).await.is_none());
        let (history, isolated) = prefix.replay(&records, PLAN, Some(&taint)).await.unwrap();
        assert!(!isolated);
        assert_eq!(history.len(), 2);
        assert!(history[0].sql.starts_with("COPY "));
        assert!(history[1].sql.starts_with("CREATE EXTERNAL TABLE "));
        let wrong = json!({"kind":"unsafe_query", "record_index":index});
        assert!(prefix.replay(&records, PLAN, Some(&wrong)).await.is_none());

        // The missing file cannot be read, but a later genuine COPY to
        // the very same name must still prove its own row count.
        let declaration = CSV.replace("input.csv", "planned.csv");
        assert!(!accepted(&format!("{COPY}{prior}{declaration}")).await);
        let real = COPY.replace("input.csv", "planned.csv");
        assert!(accepted(&format!("{prior}{real}{declaration}")).await);
        let bad = real.replace("----\n3", "----\n1");
        assert!(!accepted(&format!("{prior}{bad}{declaration}")).await);
    }

    #[tokio::test]
    async fn prior_sink_exception_rejects_actual_writes_and_unsafe_variants() {
        let sink = "EXPLAIN COPY (VALUES (1, 'a')) TO 'test_files/scratch/demo/out.json';";
        for prior in [
            sink.replace("EXPLAIN ", ""),
            sink.replace("EXPLAIN ", "EXPLAIN ANALYZE "),
            sink.replace("VALUES (1, 'a')", "SELECT * FROM src"),
            sink.replace("'a'", "nextval('s')"),
            sink.replace("demo/", "../"),
            sink.replace("test_files/scratch/", "s3://"),
            sink.replace(";", " OPTIONS ('format.compression' 'gzip');"),
            format!("{sink} COPY (VALUES (2)) TO 'test_files/scratch/demo/b.csv'"),
            "EXPLAIN WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL \
                SELECT n + 0 AS n FROM r WHERE n < 10) SELECT * FROM r".to_owned(),
            "EXPLAIN SELECT * FROM (WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL \
                SELECT n + 0 FROM r WHERE n < 10) SELECT * FROM r) x".to_owned(),
            "EXPLAIN SELECT * FROM (WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL \
                SELECT n + 1 AS n FROM r WHERE n < 10) SELECT * FROM r) x".to_owned(),
        ] {
            let script = format!("{COPY}query TT\n{prior}\n----\n\n");
            assert!(!accepted_for(&script, "EXPLAIN SELECT 1").await, "{prior}");
        }
        for record in [
            format!("query I\n{sink}\n----\n1\n"),
            format!("statement ok\n{sink}\n"),
        ] {
            assert!(!accepted_for(&format!("{COPY}{record}"), "EXPLAIN SELECT 1").await);
        }
    }

    #[tokio::test]
    async fn prior_series_rejects_execution_other_sources_and_unbounded_shapes() {
        for prior in [
            "SELECT * FROM generate_series(1, 100)",
            "EXPLAIN ANALYZE SELECT * FROM generate_series(1, 100)",
            "EXPLAIN SELECT * FROM generate_series(1, 2); DELETE FROM src",
            "EXPLAIN SELECT * INTO t FROM generate_series(1, 2)",
            "EXPLAIN SELECT * FROM public.generate_series(1, 2)",
            "EXPLAIN SELECT * FROM other_series(1, 2)",
            "EXPLAIN SELECT * FROM generate_series(1, 1000000000)",
            "EXPLAIN SELECT * FROM generate_series(0, 1024)",
            "EXPLAIN SELECT * FROM generate_series(2, 1)",
            "EXPLAIN SELECT * FROM generate_series(1, 2, 0)",
            "EXPLAIN SELECT * FROM generate_series(1, 1 + 1)",
            "EXPLAIN SELECT * FROM generate_series(1, nextval('s'))",
            "EXPLAIN SELECT * FROM generate_series(1, 2) CROSS JOIN src",
            "EXPLAIN SELECT (SELECT 1) FROM generate_series(1, 2)",
            "EXPLAIN SELECT repeat('x', 1000000000) FROM generate_series(1, 2)",
            "EXPLAIN SELECT * FROM generate_series(1, 2) UNION ALL SELECT 1",
        ] {
            let script = format!("{COPY}query TT\n{prior}\n----\n");
            assert!(!accepted_for(&script, "EXPLAIN SELECT 1").await, "{prior}");
        }
    }

    #[tokio::test]
    async fn cte_reuse_is_rejected_before_plan_expansion() {
        let once = "EXPLAIN WITH a AS (SELECT 1 AS n), b AS (SELECT * FROM a) SELECT * FROM b";
        assert!(accepted_for(COPY, once).await);
        let twice = "EXPLAIN WITH a AS (SELECT 1 AS n) SELECT * FROM a UNION ALL SELECT * FROM A";
        assert!(!accepted_for(COPY, twice).await);
        let nested = "EXPLAIN WITH a AS (SELECT 1 AS n) SELECT * FROM a \
                      WHERE n IN (SELECT n FROM a)";
        assert!(!accepted_for(COPY, nested).await);
        let mut chain = "EXPLAIN WITH t0 AS (SELECT 1 AS n)".to_owned();
        for i in 0..14 {
            chain.push_str(&format!(
                ", t{} AS (SELECT * FROM t{i} UNION ALL SELECT * FROM t{i})",
                i + 1
            ));
        }
        chain.push_str(" SELECT * FROM t14");
        assert!(!accepted_for(COPY, &chain).await);
        let prior = format!("{COPY}query TT\n{chain}\n----\n");
        assert!(!accepted_for(&prior, "EXPLAIN SELECT 1").await);
    }

    #[tokio::test]
    async fn expanding_calls_are_blocked_before_constant_folding() {
        // These are parsed by the gate only; do not plan or evaluate them.
        for sql in [
            "EXPLAIN SELECT length(repeat('x', 1000000000))",
            "EXPLAIN SELECT (SELECT RePeAt('x', 1000000000))",
            "EXPLAIN SELECT lpad('x', 1000000000, 'x')",
            "EXPLAIN SELECT array_repeat(1, 1000000000)",
            "EXPLAIN SELECT range(0, 1000000000)",
        ] {
            assert!(!accepted_for(COPY, sql).await, "{sql}");
        }
        let prior = format!("{COPY}query I\nSELECT length(repeat('x', 1000000000))\n----\n1\n");
        assert!(!accepted_for(&prior, "EXPLAIN SELECT 1").await);
        assert!(accepted_for(COPY, "EXPLAIN SELECT length('x')").await);
    }

    #[tokio::test]
    async fn replay_bounds_include_ignored_records_and_incremental_reads() {
        let mut records = sqllogictest::parse::<SltType>(COPY).unwrap();
        let mut prefix = Prefix::new(&records).unwrap();
        records.resize_with(MAX_RECORDS, || Record::Newline);
        assert!(prefix.replay(&records, PLAN, None).await.is_some());
        records.push(Record::Newline);
        assert!(prefix.replay(&records, PLAN, None).await.is_none());

        let mut records = sqllogictest::parse::<SltType>(COPY).unwrap();
        let mut prefix = Prefix::new(&records).unwrap();
        let padding = "x".repeat(MAX_STATEMENT_BYTES - 12);
        let read = format!("query T\nSELECT '{padding}'\n----\nx\n");
        for _ in 0..MAX_SQL_BYTES / MAX_STATEMENT_BYTES - 1 {
            records.extend(sqllogictest::parse::<SltType>(&read).unwrap());
            assert!(prefix.replay(&records, PLAN, None).await.is_some());
        }
        records.extend(sqllogictest::parse::<SltType>(&read).unwrap());
        assert!(prefix.replay(&records, PLAN, None).await.is_none());
        let oversized = format!("EXPLAIN SELECT 1{}", " ".repeat(MAX_STATEMENT_BYTES));
        assert!(!accepted_for(COPY, &oversized).await);
    }

    #[tokio::test]
    async fn replay_charges_short_and_large_history_walks_across_targets() {
        let setting = "statement ok\nSET datafusion.execution.target_partitions = 1;\n\n";
        let short = format!("{COPY}{}", setting.repeat(63));
        let records = sqllogictest::parse::<SltType>(&short).unwrap();
        let mut prefix = Prefix::new(&records).unwrap();
        // Reusing a verified prefix still charges every visit, including
        // settings. Small statements fit many walks, but not infinitely many.
        for _ in 0..80 {
            let (history, _) = prefix.replay(&records, PLAN, None).await.unwrap();
            assert_eq!(history.len(), 64);
        }
        for _ in 0..512 {
            if prefix.replay(&records, PLAN, None).await.is_none() {
                return;
            }
        }
        panic!("short history escaped the cumulative parsing budget");
    }

    #[tokio::test]
    async fn long_statements_still_consume_the_full_history_byte_budget() {
        let setting = format!(
            "statement ok\nSET datafusion.execution.target_partitions{}= 1;\n\n",
            " ".repeat(8192)
        );
        let script = format!("{COPY}{}", setting.repeat(6));
        let records = sqllogictest::parse::<SltType>(&script).unwrap();
        let mut prefix = Prefix::new(&records).unwrap();
        assert!(prefix.replay(&records, PLAN, None).await.is_some());
        for _ in 0..48 {
            if prefix.replay(&records, PLAN, None).await.is_none() {
                return;
            }
        }
        panic!("large history escaped the cumulative parsing budget");
    }

    #[tokio::test]
    async fn sealed_copy_frees_only_an_open_slot_not_the_path() {
        let mut script = format!("{COPY}{CSV}statement ok\nDROP TABLE src;\n\n");
        for i in 0..MAX_COPIES {
            script.push_str(&COPY.replace("input.csv", &format!("open_{i}.csv")));
        }
        assert!(accepted_for(&script, "EXPLAIN SELECT 1").await);
        let extra = COPY.replace("input.csv", "extra.csv");
        assert!(!accepted_for(&format!("{script}{extra}"), "EXPLAIN SELECT 1").await);
        let reused = format!("{COPY}{CSV}statement ok\nDROP TABLE src;\n\n{COPY}");
        assert!(!accepted_for(&reused, "EXPLAIN SELECT 1").await);
    }

    #[tokio::test]
    async fn bounded_time_buckets_reject_nested_expansion_and_mutation() {
        let script = format!("{COPY}{CSV}");
        let sql = "EXPLAIN SELECT date_trunc('hour', from_unixtime(n)) FROM src";
        assert!(accepted_for(&script, sql).await);
        let bin = "EXPLAIN SELECT date_bin(INTERVAL '1 minute', from_unixtime(n)) FROM src";
        assert!(accepted_for(&script, bin).await);
        for arg in ["repeat('0', 1000000000)", "nextval('s')"] {
            assert!(!accepted_for(&script, &bin.replace("time(n)", &format!("time({arg})"))).await);
        }
    }

    #[tokio::test]
    async fn copy_budget_is_shared_across_formats_and_replay_calls() {
        let mut script = String::new();
        for i in 0..MAX_COPIES {
            script.push_str(&COPY.replace("input.csv", &format!("input_{i}.csv")));
        }
        let mut records = sqllogictest::parse::<SltType>(&script).unwrap();
        let mut prefix = Prefix::new(&records).unwrap();
        assert!(prefix.replay(&records, PLAN, None).await.is_some());
        let extra = "query I\nCOPY (SELECT 1 AS id) TO 'test_files/scratch/demo/more.parquet';\n\
                     ----\n1\n";
        records.extend(sqllogictest::parse::<SltType>(extra).unwrap());
        assert!(prefix.replay(&records, PLAN, None).await.is_none());
        assert!(!accepted(&format!("{script}{COPY}")).await);
    }

    #[tokio::test]
    async fn explain_copy_counts_cover_ordered_history_and_derived_files() {
        let mut script =
            format!("statement ok\nSET datafusion.explain.format = \"tree\";\n\n{COPY}{CSV}");
        for ext in ["parquet", "json", "arrow"] {
            script.push_str(&format!(
                "query I\nCOPY (SELECT * FROM src) TO 'test_files/scratch/demo/out.{ext}'\n\
                 ----\n3\n\nstatement ok\nCREATE EXTERNAL TABLE out_{ext} STORED AS {ext} \
                 LOCATION 'test_files/scratch/demo/out.{ext}';\n\n"
            ));
        }
        let records = sqllogictest::parse::<SltType>(&script).unwrap();
        let first = records
            .iter()
            .position(|record| matches!(record, Record::Query { .. }))
            .unwrap();
        let taint = json!({
            "kind":"unsafe_query", "reason":{"kind":"persistent_mutation"}, "record_index":first
        });
        let mut prefix = Prefix::new(&records).unwrap();
        assert!(!prefix.starts_before(first));
        assert!(prefix.starts_before(first + 1));
        let (history, isolated) = prefix.replay(&records, PLAN, Some(&taint)).await.unwrap();
        assert!(!isolated);
        assert_eq!(history.len(), 9);
        assert_eq!(
            history.iter().filter(|s| s.sql.starts_with("COPY")).count(),
            4
        );
        assert!(
            history
                .iter()
                .all(|s| s.usable && s.expected == StatementExpect::Ok)
        );
        assert_eq!(taint["record_index"], first);
        for ext in ["parquet", "json", "arrow"] {
            let target = format!("EXPLAIN SELECT * FROM out_{ext}");
            assert!(
                prefix
                    .replay(&records, &target, Some(&taint))
                    .await
                    .is_none()
            );
        }
        assert!(prefix.replay(&records, PLAN, Some(&taint)).await.is_some());
        assert!(!accepted(&script.replace("out.json'\n----\n3", "out.json'\n----\n2")).await);
        assert!(!accepted(&script.replace("SELECT * FROM src", "SELECT * FROM src LIMIT 1")).await);
        assert!(!accepted(&script.replace("input.csv';\n----\n3", "input.csv';\n----\n2")).await);
    }

    #[tokio::test]
    async fn prior_analyze_is_isolated_and_preserves_exact_dynamic_filter_plan() {
        // DF56 dynamic_filter_pushdown_config.slt:110. Only the required
        // fixture is included. Prior metrics are deliberately unverified.
        let script = r#"
statement ok
CREATE TABLE test_data(id INT, value INT, name VARCHAR) AS VALUES
(1, 100, 'a'),
(2, 200, 'b'),
(3, 300, 'c'),
(4, 400, 'd'),
(5, 500, 'e'),
(6, 600, 'f'),
(7, 700, 'g'),
(8, 800, 'h'),
(9, 900, 'i'),
(10, 1000, 'j');

query I
COPY test_data TO 'test_files/scratch/dynamic_filter_pushdown_config/test_data.parquet' STORED AS PARQUET;
----
10

statement ok
CREATE EXTERNAL TABLE test_parquet(id INT, value INT, name VARCHAR)
STORED AS PARQUET
LOCATION 'test_files/scratch/dynamic_filter_pushdown_config/test_data.parquet';

statement ok
set datafusion.explain.analyze_level = summary;

query TT
EXPLAIN ANALYZE SELECT id, value AS v, value + id as name FROM test_parquet where value > 3 ORDER BY v DESC LIMIT 3;
----
<slt:ignore>

statement ok
set datafusion.explain.analyze_level = dev;

query III
SELECT id, value AS v, value + id as name FROM test_parquet where value > 3 ORDER BY v DESC LIMIT 3;
----
10 1000 1010
9 900 909
8 800 808

# Disable TopK dynamic filter pushdown
statement ok
SET datafusion.optimizer.enable_topk_dynamic_filter_pushdown = false;

query TT
EXPLAIN SELECT * FROM test_parquet ORDER BY value DESC LIMIT 3;
----
logical_plan
01)Sort: test_parquet.value DESC NULLS FIRST, fetch=3
02)--TableScan: test_parquet projection=[id, value, name]
physical_plan
01)SortExec: TopK(fetch=3), expr=[value@1 DESC], preserve_partitioning=[false]
02)--DataSourceExec: file_groups={1 group: [[WORKSPACE_ROOT/datafusion/sqllogictest/test_files/scratch/dynamic_filter_pushdown_config/test_data.parquet]]}, projection=[id, value, name], file_type=parquet, sort_order_for_reorder=[value@1 DESC], reverse_row_groups=true
"#;
        let records = sqllogictest::parse::<SltType>(script).unwrap();
        let index = records
            .iter()
            .rposition(|r| matches!(r, Record::Query { .. }))
            .unwrap();
        let (target, prior) = (&records[index], &records[..index]);
        let Record::Query { sql, expected, .. } = target else {
            panic!("expected a plan query");
        };
        let mut prefix = Prefix::new(&records).unwrap();
        let (history, isolated) = prefix.replay(prior, sql, None).await.unwrap();
        assert!(isolated);
        assert_eq!(history.len(), 6);
        assert!(!history.iter().any(|s| s.sql.starts_with("EXPLAIN")));
        let check = check_explain_56(history, sql, expected, None, None, None).await;
        assert_eq!(check.0, "exact_text", "{}", check.1);

        let QueryExpect::Results { results, .. } = expected else {
            panic!("expected TT results");
        };
        let mut results = results.clone();
        results.last_mut().unwrap().push(' ');
        let whitespace = QueryExpect::Results {
            types: vec![SltType('T'), SltType('T')],
            sort_mode: None,
            result_mode: None,
            label: None,
            results,
        };
        let check = check_explain_56(history, sql, &whitespace, None, None, None).await;
        assert_eq!(check.0, "text_mismatch");
        let analyze = "EXPLAIN ANALYZE SELECT * FROM test_parquet";
        let check = check_explain_56(history, analyze, expected, None, None, None).await;
        assert_eq!(check.0, "analyze_unsupported");
        assert!(prefix.replay(prior, analyze, None).await.is_none());
    }

    #[tokio::test]
    async fn prior_analyze_requires_a_bounded_read_of_verified_inputs() {
        for body in [
            "DELETE FROM src",
            "SELECT n INTO dst FROM src",
            "SELECT n FROM src; DROP TABLE src",
            "SELECT random() FROM src",
            "SELECT repeat('x', 99999999) FROM src",
            "SELECT * FROM missing",
            "SELECT * FROM generate_series(1, 10)",
            "SELECT * FROM src WHERE EXISTS (SELECT 1 FROM unknown_table)",
        ] {
            let script = format!("{COPY}{CSV}query TT\nEXPLAIN ANALYZE {body}\n----\nx\n");
            assert!(!accepted(&script).await, "{body}");
        }
        let read = "query TT\nEXPLAIN ANALYZE SELECT n FROM src\n----\nx\n";
        assert!(accepted(&format!("{COPY}{CSV}{read}")).await);
        assert!(
            !accepted(&format!(
                "{COPY}{CSV}statement ok\nDROP TABLE src\n\n{read}"
            ))
            .await
        );
    }

    #[tokio::test]
    async fn ordered_copy_with_row_group_options_matches_the_exact_df56_plan() {
        // sort_pushdown.slt:1652–1689, with the effective settings at COPY.
        let script = r#"
statement ok
SET datafusion.execution.target_partitions = 1;

statement ok
SET datafusion.optimizer.enable_sort_pushdown = true;

statement ok
SET datafusion.execution.parquet.pushdown_filters = true;

statement ok
SET datafusion.execution.parquet.enable_page_index = false;

statement ok
CREATE TABLE rg_desc_high(id INT, value INT) AS VALUES (10, 100), (8, 801), (8, 802), (8, 803);

statement ok
CREATE TABLE rg_desc_low(id INT, value INT) AS VALUES (3, 300), (2, 200), (1, 100);

query I
COPY (SELECT * FROM rg_desc_high ORDER BY id DESC)
TO 'test_files/scratch/sort_pushdown/rg_desc/b_high.parquet'
OPTIONS ('format.max_row_group_size' '2');
----
4

query I
COPY (SELECT * FROM rg_desc_low ORDER BY id DESC)
TO 'test_files/scratch/sort_pushdown/rg_desc/a_low.parquet'
OPTIONS ('format.max_row_group_size' '2');
----
3

statement ok
CREATE EXTERNAL TABLE rg_desc_parquet(id INT, value INT)
STORED AS PARQUET
LOCATION 'test_files/scratch/sort_pushdown/rg_desc/'
WITH ORDER (id DESC);

query TT
EXPLAIN SELECT id FROM rg_desc_parquet ORDER BY id DESC;
----
logical_plan
01)Sort: rg_desc_parquet.id DESC NULLS FIRST
02)--TableScan: rg_desc_parquet projection=[id]
physical_plan DataSourceExec: file_groups={1 group: [[WORKSPACE_ROOT/datafusion/sqllogictest/test_files/scratch/sort_pushdown/rg_desc/b_high.parquet, WORKSPACE_ROOT/datafusion/sqllogictest/test_files/scratch/sort_pushdown/rg_desc/a_low.parquet]]}, projection=[id], output_ordering=[id@0 DESC], file_type=parquet
"#;
        let records = sqllogictest::parse::<SltType>(script).unwrap();
        let index = records.iter().rposition(|r| matches!(r, Record::Query { .. })).unwrap();
        let Record::Query { sql, expected, .. } = &records[index] else {
            panic!("expected plan");
        };
        let mut prefix = Prefix::new(&records).unwrap();
        let (history, isolated) = prefix.replay(&records[..index], sql, None).await.unwrap();
        assert!(!isolated);
        let check = check_explain_56(history, sql, expected, None, None, None).await;
        assert_eq!(check.0, "exact_text", "{}", check.1);
    }

    #[tokio::test]
    async fn copy_writer_override_is_scoped_to_one_snapshot() {
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let key = "datafusion.execution.parquet.max_row_group_size";
        let root = "test_files/scratch/demo/groups/";
        let ddl = format!(
            "CREATE EXTERNAL TABLE src(n INT) STORED AS PARQUET LOCATION '{root}' WITH ORDER (n DESC);"
        );
        let default = SessionContext::new().state().config_options().execution.parquet.max_row_group_size;
        for (reset, expected_size) in [(false, 3), (true, default)] {
            let restore = if reset {
                format!("statement ok\nRESET {key};\n\n")
            } else {
                String::new()
            };
            let script = format!(
                "statement ok\nCREATE TABLE nums(n INT) AS VALUES (4), (3), (2), (1);\n\n\
                 statement ok\nSET {key} = 3;\n\n{restore}\
                 query I\nCOPY (SELECT * FROM nums ORDER BY n DESC) TO '{root}a.parquet'\n\
                 OPTIONS ('format.max_row_group_size' '2');\n----\n4\n\n\
                 query I\nCOPY (SELECT * FROM nums ORDER BY n DESC) TO '{root}b.parquet';\n----\n4\n\n\
                 statement ok\n{ddl}\n"
            );
            let records = sqllogictest::parse::<SltType>(&script).unwrap();
            let mut prefix = Prefix::new(&records).unwrap();
            let (history, isolated) = prefix.replay(&records, PLAN, None).await.unwrap();
            assert!(!isolated);
            let inputs = explain_scratch_inputs_56(history, std::slice::from_ref(&ddl)).await.unwrap();
            assert_eq!(inputs[0].2.options().execution.parquet.max_row_group_size, expected_size);
            for (file, size) in [("a", 2), ("b", expected_size.min(4))] {
                let path = format!("{root}{file}.parquet");
                let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(
                    inputs[0].1[&path].clone(),
                )).unwrap();
                assert_eq!(reader.metadata().row_group(0).num_rows(), size as i64);
            }
            for bad in [
                script.replace("'2'", "'0'"),
                script.replace("'2'", "'1048577'"),
                script.replace("'2'", "'2', 'format.compression' 'gzip'"),
                script.replace("----\n4", "----\n3"),
                script.replace("ORDER BY n DESC", "WHERE n > 0"),
            ] {
                assert!(!accepted(&bad).await, "{bad}");
            }
        }
    }

    #[tokio::test]
    async fn copy_history_retains_bounded_plan_settings_and_independent_resets() {
        let settings = [
            "SET datafusion.explain.show_statistics = true;",
            "SET datafusion.optimizer.hash_join_single_partition_threshold = 1;",
            "SET datafusion.explain.tree_maximum_render_width = 60;",
            "RESET datafusion.explain.show_statistics;",
            "RESET datafusion.explain.tree_maximum_render_width;",
            "RESET datafusion.optimizer.hash_join_single_partition_threshold;",
            "SET datafusion.execution.parquet.max_row_group_size = 128;",
            "RESET datafusion.execution.parquet.max_row_group_size;",
        ];
        let mut script = format!("{COPY}{CSV}");
        for sql in settings {
            script.push_str(&format!("statement ok\n{sql}\n\n"));
        }
        let records = sqllogictest::parse::<SltType>(&script).unwrap();
        let mut prefix = Prefix::new(&records).unwrap();
        let (history, _) = prefix.replay(&records, PLAN, None).await.unwrap();
        assert!(history[2..].iter().map(|s| s.sql.as_str()).eq(settings));
        for bad in [
            "SET datafusion.explain.show_statistics = nextval('s')",
            "SET datafusion.explain.tree_maximum_render_width = 999999999",
            "SET datafusion.execution.parquet.max_row_group_size = 0",
            "SET datafusion.execution.parquet.enable_page_index = 1",
            "SET datafusion.execution.target_partitions = 1025",
            "SET datafusion.optimizer.max_passes = 3",
            "RESET datafusion.explain.show_statistics; DROP TABLE src",
            "RESET ALL",
        ] {
            assert!(!accepted(&format!("{script}statement ok\n{bad}\n")).await, "{bad}");
        }
    }

    #[tokio::test]
    async fn dynamic_settings_preserve_counts_and_reject_invalid_values() {
        let settings = "statement count 0\n\
            SET datafusion.execution.parquet.pushdown_filters = true;\n\n\
            statement count 0\nRESET datafusion.execution.parquet.pushdown_filters;\n\n\
            statement ok\nSET datafusion.optimizer.max_passes = 0;\n\n\
            statement ok\nSET datafusion.optimizer.join_reordering = false;\n\n\
            statement ok\nRESET datafusion.optimizer.max_passes;\n\n\
            statement ok\nRESET datafusion.optimizer.join_reordering;\n\n\
            statement ok\nSET datafusion.optimizer.enable_join_dynamic_filter_pushdown = false;\n";
        let script = format!(
            "query I\nCOPY (SELECT 1 AS n) TO 'test_files/scratch/demo/src.parquet';\n\
             ----\n1\n\nstatement ok\nCREATE EXTERNAL TABLE src STORED AS PARQUET \
             LOCATION 'test_files/scratch/demo/src.parquet';\n\n{settings}"
        );
        let records = sqllogictest::parse::<SltType>(&script).unwrap();
        let mut prefix = Prefix::new(&records).unwrap();
        let (history, isolated) = prefix.replay(&records, PLAN, None).await.unwrap();
        assert!(!isolated);
        assert_eq!(history[2].expected, StatementExpect::Count(0));
        assert_eq!(history[3].expected, StatementExpect::Count(0));
        ExplainScope56::capture(history, "SELECT n FROM src")
            .await
            .unwrap();
        explain_scratch_providers_56(history, std::slice::from_ref(&history[1].sql))
            .await
            .unwrap();
        assert!(!accepted(&script.replace("count 0", "count 1")).await);
        for bad in [
            "SET datafusion.explain.analyze_level = bogus",
            "SET datafusion.optimizer.max_passes = 999999",
            "SET datafusion.optimizer.enable_join_dynamic_filter_pushdown = 1",
            "SET datafusion.optimizer.join_reordering = true; DROP TABLE src",
            "RESET datafusion.optimizer",
        ] {
            assert!(
                !accepted(&format!("{COPY}statement ok\n{bad}\n")).await,
                "{bad}"
            );
        }
    }

    #[tokio::test]
    async fn explain_copy_retains_strict_comparison_and_rejects_later_effects() {
        let script = "statement ok\nSET datafusion.execution.target_partitions = 1;\n\n\
            statement ok\nCREATE TABLE t (id INT) AS VALUES (2), (1), (2);\n\n\
            query I\nCOPY (SELECT * FROM t ORDER BY id ASC) \
            TO 'test_files/scratch/demo/sorted.parquet';\n----\n3\n\n\
            statement ok\nCREATE EXTERNAL TABLE src (id INT) STORED AS PARQUET \
            LOCATION 'test_files/scratch/demo/sorted.parquet' WITH ORDER (id ASC);\n\n\
            statement ok\nSET datafusion.explain.logical_plan_only = true;\n\n";
        let sql = "EXPLAIN SELECT * FROM src";
        let mut records = sqllogictest::parse::<SltType>(script).unwrap();
        let mut prefix = Prefix::new(&records).unwrap();
        // No native history entry is required. An omitted COPY is recovered
        // solely from the original record, not from the target expectation.
        let (history, isolated) = prefix.replay(&records, sql, None).await.unwrap();
        assert!(!isolated);
        assert_eq!(history.len(), 5);
        let mut expected = QueryExpect::Results {
            types: vec![SltType('T'), SltType('T')],
            sort_mode: None,
            result_mode: None,
            label: None,
            results: vec!["logical_plan TableScan: src projection=[id]".into()],
        };
        let check = check_explain_56(history, sql, &expected, None, None, None).await;
        assert_eq!(check.0, "exact_text", "{}", check.1);
        if let QueryExpect::Results { results, .. } = &mut expected {
            results[0].push_str(" unexpected");
        }
        let check = check_explain_56(history, sql, &expected, None, None, None).await;
        assert_eq!(check.0, "text_mismatch", "{}", check.1);
        records.extend(sqllogictest::parse::<SltType>("query I\nSELECT 1\n----\n1\n").unwrap());
        assert_eq!(prefix.replay(&records, sql, None).await.unwrap().0.len(), 5);
        records.push(Record::Control(Control::Substitution(true)));
        assert!(prefix.replay(&records, sql, None).await.is_none());
        records.push(Record::Control(Control::Substitution(false)));
        assert!(prefix.replay(&records, sql, None).await.is_none());
        assert!(!accepted(&script.replace("----\n3", "----\n4")).await);
    }

    #[tokio::test]
    async fn explain_copy_never_bypasses_another_taint_or_bad_expectation() {
        for bad in [
            COPY.replace("query I", "query T"),
            COPY.replace("----\n3", "----\n"),
            COPY.replace("----\n3", "----\n3\n3"),
            COPY.replace("----\n3", "----\n03"),
            COPY.replace("demo/", "../"),
            COPY.replace("test_files/scratch/", "s3://"),
            COPY.replace("(2,'b')", "(nextval('s'),'b')"),
            format!("{COPY}{COPY}"),
            format!("{COPY}query I\nDELETE FROM src;\n----\n0\n"),
            format!("{COPY}statement ok\nSET datafusion.sql_parser.dialect = 'Hive';\n"),
            format!("query I\nUPDATE t SET x=1;\n----\n1\n\n{COPY}"),
            format!("{COPY}query I\nSELECT 1; DROP TABLE src;\n----\n1\n"),
            format!("{COPY}system ok\necho never-executed\n"),
            format!("{COPY}statement ok\nCOPY src TO 'test_files/scratch/demo/b.csv';\n"),
            format!(
                "{COPY}{CSV}statement ok\nDROP TABLE src;\n\nquery I\n\
                     COPY (SELECT * FROM src) TO 'test_files/scratch/demo/y.json';\n----\n3\n"
            ),
        ] {
            assert!(!accepted(&bad).await, "{bad}");
        }
        let records = sqllogictest::parse::<SltType>(COPY).unwrap();
        let mut prefix = Prefix::new(&records).unwrap();
        for target in [
            "SELECT 1",
            "EXPLAIN ANALYZE SELECT 1",
            "EXPLAIN DELETE FROM src",
        ] {
            assert!(prefix.replay(&records, target, None).await.is_none());
        }
        let other = json!({"kind":"system","record_index":0});
        assert!(prefix.replay(&records, PLAN, Some(&other)).await.is_none());
    }
}
