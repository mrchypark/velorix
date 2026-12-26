#![cfg(feature = "rhiza-backend")]

use std::collections::BTreeMap;

use serde_json::json;
use tempfile::tempdir;
use velorix_meta::rhiza_kv::{
    RhizaKvError, RhizaKvStore, WriteDurability, MAX_REPLICATED_MUTATION_BYTES,
};
use velorix_meta::rhiza_sql_store::{
    RhizaSqlStateStore, RowMap, SqlCommitOutcome, VELORIX_META_CLOCK_TABLE,
};

#[tokio::test]
async fn sql_state_store_commits_scoped_diffs_detects_cas_conflict_and_persists() {
    let d = tempdir().unwrap();
    let p = d.path().display().to_string();
    {
        let kv = RhizaKvStore::open(p.clone(), "sql-state-test")
            .await
            .unwrap();
        let store = RhizaSqlStateStore::new(kv.clone());
        assert_eq!(store.clock().await.unwrap(), None);

        let key_orders = (
            "relation_catalogs".to_string(),
            r#"["orders","v1"]"#.to_string(),
        );
        let mut rows_v1: RowMap = BTreeMap::new();
        rows_v1.insert(key_orders.clone(), r#"{"id":"orders"}"#.into());
        let (clock0, before0) = store
            .load_scoped(std::slice::from_ref(&key_orders), &[], &[])
            .await
            .unwrap();
        assert_eq!(clock0, None);
        assert!(before0.is_empty());

        let clock1 = match store
            .commit_scoped_diff(clock0, true, 1, 1, &before0, &rows_v1, &[], "sql-req-1")
            .await
            .unwrap()
        {
            SqlCommitOutcome::Applied(c) => c,
            other => panic!("expected Applied, got {other:?}"),
        };
        assert_eq!(clock1.generation, 1);
        assert_eq!(clock1.logical_tick, 1);

        // Stale strict-tick clock=None must fail atomically as Conflict without mutating entries.
        let mut stale_rows = rows_v1.clone();
        stale_rows.insert(
            ("relation_catalogs".into(), r#"["stale","v1"]"#.into()),
            r#"{"id":"stale"}"#.into(),
        );
        assert_eq!(
            store
                .commit_scoped_diff(
                    None,
                    true,
                    2,
                    1,
                    &before0,
                    &stale_rows,
                    &[],
                    "sql-req-stale"
                )
                .await
                .unwrap(),
            SqlCommitOutcome::Conflict
        );

        let (clock_loaded, loaded_v1) = store
            .load_scoped(std::slice::from_ref(&key_orders), &[], &[])
            .await
            .unwrap();
        assert_eq!(clock_loaded, Some(clock1));
        assert_eq!(loaded_v1.len(), 1);
        assert_eq!(loaded_v1[&key_orders].value_json, r#"{"id":"orders"}"#);

        // Concurrent writers racing on the same per-row rev with strict_tick_cas: exactly one wins.
        let mut left_rows = rows_v1.clone();
        left_rows.insert(key_orders.clone(), r#"{"id":"orders","rev":"left"}"#.into());
        let mut right_rows = rows_v1.clone();
        right_rows.insert(
            key_orders.clone(),
            r#"{"id":"orders","rev":"right"}"#.into(),
        );
        let left = RhizaSqlStateStore::new(kv.clone());
        let right = RhizaSqlStateStore::new(kv.clone());
        let (l, r) = tokio::join!(
            left.commit_scoped_diff(
                Some(clock1),
                true,
                2,
                2,
                &loaded_v1,
                &left_rows,
                &[],
                "sql-race-l",
            ),
            right.commit_scoped_diff(
                Some(clock1),
                true,
                2,
                2,
                &loaded_v1,
                &right_rows,
                &[],
                "sql-race-r",
            ),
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
    let key_orders = (
        "relation_catalogs".to_string(),
        r#"["orders","v1"]"#.to_string(),
    );
    let (clock_loaded, entries) = reopened
        .load_scoped(std::slice::from_ref(&key_orders), &[], &[])
        .await
        .unwrap();
    assert_eq!(clock_loaded, Some(clock));
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[&key_orders].rev, 2);

    // Oversized SQL batch fails closed with RequestTooLarge before hitting Raft.
    let mut big = rhizadb::ManagedSqlStatement::new(
        "INSERT INTO velorix_meta_entries (section, entry_key, value_json, scope_key, rev) VALUES (?, ?, ?, ?, 1)",
    );
    big.args = vec![
        json!("relation_catalogs"),
        json!(r#"["big","v1"]"#),
        json!("x".repeat(MAX_REPLICATED_MUTATION_BYTES)),
        json!(""),
    ];
    assert!(matches!(
        kv.sql_execute_batch("sql-too-large", vec![big], Some(WriteDurability::Async))
            .await,
        Err(RhizaKvError::RequestTooLarge { .. })
    ));

    // Zero-consensus watch_tables on velorix_meta_clock wakes on next delete commit.
    let mut watch = kv
        .watch_tables(vec![VELORIX_META_CLOCK_TABLE.into()], 8)
        .await
        .unwrap();
    let rows_v3: RowMap = BTreeMap::new();
    assert!(matches!(
        reopened
            .commit_scoped_diff(
                Some(clock),
                false,
                3,
                2,
                &entries,
                &rows_v3,
                &[],
                "sql-req-del",
            )
            .await
            .unwrap(),
        SqlCommitOutcome::Applied(_)
    ));
    let tip = tokio::time::timeout(std::time::Duration::from_secs(5), watch.recv())
        .await
        .expect("watch_tables timed out")
        .expect("watch_tables closed");
    assert!(tip >= 1);
    let (_, after_del) = reopened
        .load_scoped(std::slice::from_ref(&key_orders), &[], &[])
        .await
        .unwrap();
    assert!(after_del.is_empty());

    watch.close().await;
    drop(reopened);
    kv.close().await.unwrap();
}
