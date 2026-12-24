#![cfg(feature = "rhiza-backend")]

use std::collections::BTreeMap;

use tempfile::tempdir;
use velorix_meta::rhiza_kv::RhizaKvStore;
use velorix_meta::rhiza_sql_store::{
    RhizaSqlStateStore, RowMap, SqlCommitOutcome, VELORIX_META_CLOCK_TABLE,
};

#[tokio::test]
async fn kv_put_if_absent_and_cas_persist_across_restart() {
    let d = tempdir().unwrap();
    let p = d.path().display().to_string();
    {
        let kv = RhizaKvStore::open(p.clone(), "kv-test").await.unwrap();
        assert_eq!(kv.get("k").await.unwrap(), None);
        assert!(kv.put_if_absent("r1", "k", b"v1".to_vec()).await.unwrap());
        assert!(!kv.put_if_absent("r2", "k", b"v2".to_vec()).await.unwrap());
        assert!(kv
            .compare_and_set("r3", "k", Some(b"v1".to_vec()), b"v2".to_vec())
            .await
            .unwrap());
        assert!(!kv
            .compare_and_set("r4", "k", Some(b"v1".to_vec()), b"v3".to_vec())
            .await
            .unwrap());
        assert_eq!(kv.get("k").await.unwrap(), Some(b"v2".to_vec()));
        kv.close().await.unwrap();
    }
    let kv = RhizaKvStore::open(p, "kv-test").await.unwrap();
    assert_eq!(kv.get("k").await.unwrap(), Some(b"v2".to_vec()));
    kv.close().await.unwrap();
}

#[tokio::test]
async fn sql_state_store_commits_diffs_detects_cas_conflict_and_persists() {
    let d = tempdir().unwrap();
    let p = d.path().display().to_string();
    {
        let kv = RhizaKvStore::open(p.clone(), "sql-state-test")
            .await
            .unwrap();
        let store = RhizaSqlStateStore::new(kv.clone());
        assert_eq!(store.clock().await.unwrap(), None);

        let mut rows_v1: RowMap = BTreeMap::new();
        rows_v1.insert(
            ("relation_catalogs".into(), r#"["orders","v1"]"#.into()),
            r#"{"id":"orders"}"#.into(),
        );
        let clock1 = match store
            .commit_diff(0, 1, 1, &BTreeMap::new(), &rows_v1, "sql-req-1")
            .await
            .unwrap()
        {
            SqlCommitOutcome::Applied(c) => c,
            other => panic!("expected Applied, got {other:?}"),
        };
        assert_eq!(clock1.generation, 1);
        assert_eq!(clock1.logical_tick, 1);

        // Stale generation=0 must fail atomically as Conflict without mutating entries.
        let mut stale_rows = rows_v1.clone();
        stale_rows.insert(
            ("relation_catalogs".into(), r#"["stale","v1"]"#.into()),
            r#"{"id":"stale"}"#.into(),
        );
        assert_eq!(
            store
                .commit_diff(0, 2, 1, &BTreeMap::new(), &stale_rows, "sql-req-stale")
                .await
                .unwrap(),
            SqlCommitOutcome::Conflict
        );
        assert_eq!(store.load_entries().await.unwrap(), rows_v1);

        // Concurrent writers racing on generation=1: exactly one wins.
        let mut left_rows = rows_v1.clone();
        left_rows.insert(
            ("relation_catalogs".into(), r#"["left","v1"]"#.into()),
            r#"{"id":"left"}"#.into(),
        );
        let mut right_rows = rows_v1.clone();
        right_rows.insert(
            ("relation_catalogs".into(), r#"["right","v1"]"#.into()),
            r#"{"id":"right"}"#.into(),
        );
        let left = RhizaSqlStateStore::new(kv.clone());
        let right = RhizaSqlStateStore::new(kv.clone());
        let (l, r) = tokio::join!(
            left.commit_diff(1, 2, 2, &rows_v1, &left_rows, "sql-race-l"),
            right.commit_diff(1, 2, 2, &rows_v1, &right_rows, "sql-race-r"),
        );
        let outcomes = [l.unwrap(), r.unwrap()];
        assert_eq!(
            outcomes
                .iter()
                .filter(|o| matches!(o, SqlCommitOutcome::Applied(_)))
                .count(),
            1
        );
        assert_eq!(
            outcomes
                .iter()
                .filter(|o| matches!(o, SqlCommitOutcome::Conflict))
                .count(),
            1
        );
        drop(left);
        drop(right);
        drop(store);
        kv.close().await.unwrap();
    }

    let kv = RhizaKvStore::open(p, "sql-state-test").await.unwrap();
    let reopened = RhizaSqlStateStore::new(kv.clone());
    let clock = reopened.clock().await.unwrap().expect("clock persisted");
    assert_eq!(clock.generation, 2);
    let entries = reopened.load_entries().await.unwrap();
    assert_eq!(entries.len(), 2);

    // Zero-consensus watch_tables on velorix_meta_clock wakes on next commit.
    let mut watch = kv
        .watch_tables(vec![VELORIX_META_CLOCK_TABLE.into()], 8)
        .await
        .unwrap();
    let mut rows_v3 = entries.clone();
    rows_v3.remove(&("relation_catalogs".into(), r#"["orders","v1"]"#.into()));
    assert!(matches!(
        reopened
            .commit_diff(2, 3, 2, &entries, &rows_v3, "sql-req-del")
            .await
            .unwrap(),
        SqlCommitOutcome::Applied(_)
    ));
    let tip = tokio::time::timeout(std::time::Duration::from_secs(5), watch.recv())
        .await
        .expect("watch_tables timed out")
        .expect("watch_tables closed");
    assert!(tip >= 1);
    assert_eq!(reopened.load_entries().await.unwrap(), rows_v3);
    drop(watch);
    drop(reopened);
    for _ in 0..40 {
        if let Ok(()) = kv.clone().close().await {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[tokio::test]
#[ignore = "manual perf benchmark"]
async fn bench_rhiza_054_sql_diff_vs_kv_full_blob() {
    use std::time::Instant;

    let d_sql = tempdir().unwrap();
    let kv_sql = RhizaKvStore::open_config(
        rhizadb::Config::new(d_sql.path())
            .node_id("bench-sql")
            .local(),
    )
    .await
    .unwrap();
    let sql_store = RhizaSqlStateStore::new(kv_sql.clone());

    let d_kv = tempdir().unwrap();
    let kv_blob = RhizaKvStore::open_config(
        rhizadb::Config::new(d_kv.path())
            .node_id("bench-kv")
            .local(),
    )
    .await
    .unwrap();

    // Seed 150 realistic catalog entries (~500 bytes each = ~75 KiB total state).
    let payload_pad = "x".repeat(420);
    let mut base_rows: RowMap = BTreeMap::new();
    let mut cur_gen = 0u64;
    for chunk_idx in 0..10 {
        let mut next_rows = base_rows.clone();
        for j in 0..15 {
            let i = chunk_idx * 15 + j;
            next_rows.insert(
                ("relation_catalogs".into(), format!(r#"["rel_{i}","v1"]"#)),
                format!(r#"{{"id":"rel_{i}","schema":"{payload_pad}"}}"#),
            );
        }
        sql_store
            .commit_diff(
                cur_gen,
                cur_gen + 1,
                1,
                &base_rows,
                &next_rows,
                format!("seed-sql-{chunk_idx}"),
            )
            .await
            .unwrap();
        cur_gen += 1;
        base_rows = next_rows;
    }
    // Seed KV full-blob (split into 64KiB pages + manifest, mirroring old RhizaKvSnapshot).
    let full_json = serde_json::to_vec(&base_rows.iter().collect::<Vec<_>>()).unwrap();
    let page_size = 64 * 1024;
    let mut prev_root: Option<Vec<u8>>;
    {
        let mut page_idx = 0usize;
        for chunk in full_json.chunks(page_size) {
            kv_blob
                .put_if_absent(
                    format!("seed-p-{page_idx}"),
                    format!("p/0/{page_idx}"),
                    chunk.to_vec(),
                )
                .await
                .unwrap();
            page_idx += 1;
        }
        let manifest = format!(
            r#"{{"gen":1,"pages":{page_idx},"len":{}}}"#,
            full_json.len()
        )
        .into_bytes();
        kv_blob
            .compare_and_set("seed-root", "root", None, manifest.clone())
            .await
            .unwrap();
        prev_root = Some(manifest);
    }

    // Benchmark 1: 100 single-entry updates over a 150-entry (~75 KiB) state.
    let mut cur_rows = base_rows.clone();
    let t_sql = Instant::now();
    for step in 1..=100u64 {
        let mut next_rows = cur_rows.clone();
        next_rows.insert(
            (
                "standing_runtime_checkpoints".into(),
                r#"["t","p","v1"]"#.into(),
            ),
            format!(r#"{{"epoch":{step},"digest":"sha256:{step:064x}"}}"#),
        );
        sql_store
            .commit_diff(
                cur_gen,
                cur_gen + 1,
                1,
                &cur_rows,
                &next_rows,
                format!("sql-upd-{step}"),
            )
            .await
            .unwrap();
        cur_gen += 1;
        cur_rows = next_rows;
    }
    let sql_write_ms = t_sql.elapsed().as_secs_f64() * 1000.0;

    let mut cur_kv_rows = base_rows.clone();
    let t_kv = Instant::now();
    for step in 1..=100u64 {
        cur_kv_rows.insert(
            (
                "standing_runtime_checkpoints".into(),
                r#"["t","p","v1"]"#.into(),
            ),
            format!(r#"{{"epoch":{step},"digest":"sha256:{step:064x}"}}"#),
        );
        let blob = serde_json::to_vec(&cur_kv_rows.iter().collect::<Vec<_>>()).unwrap();
        let mut page_idx = 0usize;
        for chunk in blob.chunks(page_size) {
            kv_blob
                .put_if_absent(
                    format!("kv-p-{step}-{page_idx}"),
                    format!("p/{step}/{page_idx}"),
                    chunk.to_vec(),
                )
                .await
                .unwrap();
            page_idx += 1;
        }
        let manifest = format!(
            r#"{{"gen":{},"pages":{page_idx},"len":{}}}"#,
            step + 1,
            blob.len()
        )
        .into_bytes();
        kv_blob
            .compare_and_set(
                format!("kv-root-{step}"),
                "root",
                prev_root.clone(),
                manifest.clone(),
            )
            .await
            .unwrap();
        prev_root = Some(manifest);
    }
    let kv_write_ms = t_kv.elapsed().as_secs_f64() * 1000.0;

    // Benchmark 2: 200 linearizable root/clock freshness checks.
    let t_sql_clk = Instant::now();
    for _ in 0..200 {
        let _ = sql_store.clock().await.unwrap();
    }
    let sql_clk_ms = t_sql_clk.elapsed().as_secs_f64() * 1000.0;

    let t_kv_root = Instant::now();
    for _ in 0..200 {
        let _ = kv_blob.get("root").await.unwrap();
    }
    let kv_root_ms = t_kv_root.elapsed().as_secs_f64() * 1000.0;

    // Benchmark 3: 50 full-state reloads (SQL local entries vs KV linearizable page gets).
    let t_sql_reload = Instant::now();
    for _ in 0..50 {
        let _ = sql_store.clock().await.unwrap();
        let _ = sql_store.load_entries().await.unwrap();
    }
    let sql_reload_ms = t_sql_reload.elapsed().as_secs_f64() * 1000.0;

    let t_kv_reload = Instant::now();
    for _ in 0..50 {
        let _ = kv_blob.get("root").await.unwrap();
        let _ = kv_blob.get("p/100/0").await.unwrap();
        let _ = kv_blob.get("p/100/1").await.unwrap();
    }
    let kv_reload_ms = t_kv_reload.elapsed().as_secs_f64() * 1000.0;

    // Benchmark 4: Zero-consensus QUIC ephemeral wakeup latency (50 round-trips).
    let mut eph_sub = kv_sql.subscribe_ephemeral("bench.root", 64).await.unwrap();
    let t_eph = Instant::now();
    for i in 0..50u64 {
        kv_sql
            .ephemeral_publish("bench.root", i.to_le_bytes().to_vec())
            .await
            .unwrap();
        let _ = eph_sub.recv().await.unwrap();
    }
    let eph_ms = t_eph.elapsed().as_secs_f64() * 1000.0;

    // Benchmark 5: Zero-consensus WatchTables wakeup latency (20 commits).
    let mut tbl_sub = kv_sql
        .watch_tables(vec![VELORIX_META_CLOCK_TABLE.into()], 64)
        .await
        .unwrap();
    let t_wt = Instant::now();
    for step in 101..=120u64 {
        let mut next_rows = cur_rows.clone();
        next_rows.insert(
            (
                "standing_runtime_checkpoints".into(),
                r#"["t","p","v1"]"#.into(),
            ),
            format!(r#"{{"epoch":{step},"digest":"sha256:{step:064x}"}}"#),
        );
        sql_store
            .commit_diff(
                cur_gen,
                cur_gen + 1,
                1,
                &cur_rows,
                &next_rows,
                format!("sql-wt-{step}"),
            )
            .await
            .unwrap();
        cur_gen += 1;
        let _ = tbl_sub.recv().await.unwrap();
        cur_rows = next_rows;
    }
    let wt_ms = t_wt.elapsed().as_secs_f64() * 1000.0;

    println!("=== RHIZA 0.54.0 BENCHMARK (150 entries / ~75 KiB state, release) ===");
    println!(
        "WRITE_100_SQL_DIFF_MS={sql_write_ms:.2} ({:.2} ms/op, {:.0} ops/s)",
        sql_write_ms / 100.0,
        100_000.0 / sql_write_ms
    );
    println!(
        "WRITE_100_KV_BLOB_MS={kv_write_ms:.2} ({:.2} ms/op, {:.0} ops/s)",
        kv_write_ms / 100.0,
        100_000.0 / kv_write_ms
    );
    println!("WRITE_SPEEDUP={:.2}x", kv_write_ms / sql_write_ms);
    println!(
        "CLOCK_200_SQL_MS={sql_clk_ms:.2} ({:.3} ms/op)",
        sql_clk_ms / 200.0
    );
    println!(
        "ROOT_200_KV_MS={kv_root_ms:.2} ({:.3} ms/op)",
        kv_root_ms / 200.0
    );
    println!(
        "RELOAD_50_SQL_LOCAL_MS={sql_reload_ms:.2} ({:.3} ms/op)",
        sql_reload_ms / 50.0
    );
    println!(
        "RELOAD_50_KV_PAGES_MS={kv_reload_ms:.2} ({:.3} ms/op)",
        kv_reload_ms / 50.0
    );
    println!(
        "EPHEMERAL_50_WAKEUP_MS={eph_ms:.2} ({:.3} ms/op)",
        eph_ms / 50.0
    );
    println!(
        "WATCH_TABLES_20_COMMIT_WAKEUP_MS={wt_ms:.2} ({:.3} ms/op)",
        wt_ms / 20.0
    );

    drop(eph_sub);
    drop(tbl_sub);
    drop(sql_store);
    kv_blob.close().await.unwrap();
    for _ in 0..40 {
        if let Ok(()) = kv_sql.clone().close().await {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}
