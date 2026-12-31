use super::{bounded_demand_requests::post, *};
use crate::example_fixtures::public_relation_registration;

// Child of tests.rs so the authoritative fixture is shared, not reimplemented.
#[tokio::test]
async fn authoritative_staged_families_backfill_and_restart_preserve_rows() {
    async fn rows(router: &Router, view: &str) -> Vec<Value> {
        let response = post(
            router,
            &format!("/v1/views/{view}/query"),
            json!({}),
            StatusCode::OK,
        )
        .await;
        let mut rows = response["rows"].as_array().unwrap().clone();
        rows.sort_by_key(Value::to_string);
        rows
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta: Arc<dyn MetaStore> =
        Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let state = test_authoritative_api_state_with_store(store.clone(), "stage-owner", meta.clone())
        .await
        .with_experimental_advanced_view_features(true);
    let router = app(state.clone());
    post(
        &router,
        "/v1/relations",
        public_relation_registration(&test_scores_catalog()),
        StatusCode::CREATED,
    )
    .await;
    post(
        &router,
        "/v1/relations/scores/ingest",
        json!({
        "relation_version":"2026-05-24.v1", "stream_id":"stage-stream", "partition_id":0,
        "start_offset_inclusive":0,"rows":[
            {"user_id":"a","score":2},
            {"user_id":"b","score":3},
            {"user_id":"c","score":5}
        ]}),
        StatusCode::CREATED,
    )
    .await;
    let stages = [
        (
            "stage_map",
            vec![("scores", "2026-05-24.v1")],
            "SELECT user_id, score, to_timestamp(score) AS ts FROM scores WHERE score IS NOT NULL",
            3,
        ),
        (
            "stage_ordered",
            vec![("stage_map", "v1")],
            "SELECT user_id, score, LAG(score) OVER (ORDER BY ts) AS previous FROM stage_map",
            3,
        ),
        (
            "stage_series",
            vec![("stage_map", "v1")],
            "SELECT m.user_id, m.score, s.tick FROM stage_map m CROSS JOIN LATERAL generate_series(1, 2, 1) AS s(tick)",
            6,
        ),
        (
            "stage_union",
            vec![("stage_map", "v1"), ("stage_series", "v1")],
            "SELECT user_id, score FROM stage_map UNION ALL SELECT user_id, score FROM stage_series",
            9,
        ),
        (
            "stage_groups",
            vec![("stage_union", "v1")],
            "SELECT user_id, SUM(score) AS total, COUNT(*) AS n FROM stage_union GROUP BY user_id",
            3,
        ),
        (
            "stage_join",
            vec![("stage_map", "v1"), ("stage_groups", "v1")],
            "SELECT m.user_id, m.score, g.total, g.n FROM stage_map m JOIN stage_groups g ON m.user_id = g.user_id",
            3,
        ),
    ];
    let mut snapshots = Vec::new();
    for (view, inputs, sql, expected_count) in &stages {
        let refs = inputs
            .iter()
            .map(|(id, version)| json!({"relation_id":id,"relation_version":version}))
            .collect::<Vec<_>>();
        post(&router, "/v1/views", json!({"view_id":view,"input_relation_refs":refs,"sql":sql,"response_formats":["json"]}), StatusCode::CREATED).await;
        let active = tests::read_test_active_view(&state, view).await.unwrap();
        assert!(
            read_latest_standing_runtime_checkpoint_header(
                &state,
                active_standing_runtime_identity(&active).unwrap(),
                view,
            )
            .await
            .unwrap()
            .is_none(),
            "declaration must not backfill {view}"
        );
        // Physical inputs need source cuts; published inputs need producer cursors.
        // Calling the same endpoint twice must neither confuse them nor replay rows.
        for _ in 0..2 {
            post(
                &router,
                &format!("/v1/views/{view}/backfill"),
                json!({"batch_limit":10}),
                StatusCode::OK,
            )
            .await;
        }
        let actual = rows(&router, view).await;
        assert_eq!(actual.len(), *expected_count, "{view}");
        snapshots.push(actual);
    }
    let mut expected_join = vec![
        json!({"user_id":"a","score":2,"total":6,"n":3}),
        json!({"user_id":"b","score":3,"total":9,"n":3}),
        json!({"user_id":"c","score":5,"total":15,"n":3}),
    ];
    expected_join.sort_by_key(Value::to_string);
    assert_eq!(snapshots[5], expected_join);
    let mut expected_ordered = vec![
        json!({"user_id":"a","score":2,"previous":null}),
        json!({"user_id":"b","score":3,"previous":2}),
        json!({"user_id":"c","score":5,"previous":3}),
    ];
    expected_ordered.sort_by_key(Value::to_string);
    assert_eq!(snapshots[1], expected_ordered);
    // This fixture restarts the same process; lease takeover has dedicated tests.
    let runtime_owner = state.owner_id.clone();
    drop(router);
    drop(state);
    let mut restored = test_authoritative_api_state_with_store(store, "stage-owner", meta)
        .await
        .with_experimental_advanced_view_features(true);
    restored.owner_id = runtime_owner;
    assert_eq!(
        restored
            .restore_standing_program_runtimes_from_active_views()
            .await
            .unwrap(),
        stages.len()
    );
    let router = app(restored);
    for ((view, _, _, _), expected) in stages.iter().zip(snapshots) {
        assert_eq!(rows(&router, view).await, expected, "restored {view}");
        post(
            &router,
            &format!("/v1/views/{view}/backfill"),
            json!({"batch_limit":10}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(rows(&router, view).await, expected, "backfilled {view}");
    }
}

#[tokio::test]
async fn authoritative_replay_skips_covered_payload_gets_but_rejects_uncovered_corruption() {
    let counts = ObjectStoreAccessCounts::default();
    let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let store: Arc<dyn ObjectStore> =
        Arc::new(CountingObjectStore::new(backing.clone(), counts.clone()));
    let meta: Arc<dyn MetaStore> =
        Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let state = test_authoritative_api_state_with_store(store, "skip-owner", meta.clone()).await;
    let router = app(state.clone());
    let catalog = test_scores_catalog();
    let response = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        public_relation_registration(&catalog),
    )
    .await;
    assert_eq!(response.0, StatusCode::CREATED, "{response:?}");
    let catalog = read_relation_catalog(&state, "scores", "2026-05-24.v1")
        .await
        .unwrap();
    let response = call_json(&router, Method::POST, "/v1/views", json!({
        "view_id":"skip_total","input_relation_id":"scores","input_relation_version":"2026-05-24.v1",
        "sql":"SELECT user_id, SUM(score) AS total, COUNT(*) AS n FROM scores GROUP BY user_id"
    })).await;
    assert_eq!(response.0, StatusCode::CREATED, "{response:?}");
    let mut first_plan = None;
    for offset in 0..2 {
        let response = call_json(
            &router,
            Method::POST,
            "/v1/relations/scores/ingest",
            json!({
                "relation_version":"2026-05-24.v1","stream_id":"skip-stream","partition_id":0,
                "start_offset_inclusive":offset,"rows":[{"user_id":"a","score":3}]
            }),
        )
        .await;
        assert_eq!(response.0, StatusCode::CREATED, "{response:?}");
        let response = post(
            &router,
            "/v1/views/skip_total/backfill",
            json!({"batch_limit":10}),
            StatusCode::OK,
        )
        .await;
        assert_eq!(response["materialization"]["complete"], true);
        if offset == 0 {
            let active = tests::read_test_active_view(&state, "skip_total")
                .await
                .unwrap();
            let identity = active_standing_runtime_identity(&active).unwrap();
            let record = read_latest_standing_runtime_checkpoint(&state, identity, "skip_total")
                .await
                .unwrap()
                .unwrap();
            first_plan = Some(standing_runtime_replay_plan_from_record_ref(&record));
        }
    }
    let active = tests::read_test_active_view(&state, "skip_total")
        .await
        .unwrap();
    let identity = active_standing_runtime_identity(&active).unwrap();
    let record = read_latest_standing_runtime_checkpoint(&state, identity, "skip_total")
        .await
        .unwrap()
        .unwrap();
    let latest_plan = standing_runtime_replay_plan_from_record_ref(&record);
    let cut = meta
        .capture_relation_ingest_source_cut(CaptureRelationIngestSourceCutRequest {
            authority: RelationPartitionAuthorityKey {
                namespace: "unit-authoritative".into(),
                relation_id: "scores".into(),
                stream_id: "skip-stream".into(),
                partition_id: 0,
            },
            relation_version: "2026-05-24.v1".into(),
            schema_fingerprint: catalog.schema_fingerprint.to_string(),
        })
        .await
        .unwrap();
    let publications = &cut.partitions[0].publications;
    assert_eq!(publications.len(), 2);
    counts.clear();
    let batches = recovery::read_replay_ingest_batches_with_coverage(
        &state,
        &active,
        &latest_plan,
        None,
        true,
    )
    .await
    .unwrap();
    assert!(batches.is_empty());
    assert!(!counts
        .get_paths()
        .iter()
        .any(|path| publications.iter().any(|p| p.object_key == *path)));
    counts.clear();
    let batches = recovery::read_replay_ingest_batches_with_coverage(
        &state,
        &active,
        first_plan.as_ref().unwrap(),
        None,
        true,
    )
    .await
    .unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(
        counts
            .get_paths()
            .iter()
            .filter(|path| **path == publications[0].object_key)
            .count(),
        0
    );
    assert_eq!(
        counts
            .get_paths()
            .iter()
            .filter(|path| **path == publications[1].object_key)
            .count(),
        1
    );
    backing
        .put(
            &Path::from(publications[1].object_key.as_str()),
            bytes::Bytes::from_static(b"corrupt").into(),
        )
        .await
        .unwrap();
    counts.clear();
    let result = recovery::read_replay_ingest_batches_with_coverage(
        &state,
        &active,
        first_plan.as_ref().unwrap(),
        None,
        true,
    )
    .await;
    assert!(
        result.is_err(),
        "uncovered payload corruption must fail closed"
    );
    assert_eq!(
        counts
            .get_paths()
            .iter()
            .filter(|path| **path == publications[1].object_key)
            .count(),
        1
    );
}

// Publish through the real fenced writer, then stop before applying to a view.
async fn publish_recovery_input(state: &ApiState, partition_id: u32, offset: u64) -> String {
    let catalog = read_relation_catalog(state, "scores", "2026-05-24.v1")
        .await
        .unwrap();
    let request = IngestRowsRequest {
        relation_id: "scores".into(),
        relation_version: "2026-05-24.v1".into(),
        stream_id: "recovery-stream".into(),
        partition_id,
        start_offset_inclusive: offset,
        event_time_watermark: None,
        row_format: None,
        rows: vec![json!({"user_id":"oak","score":3})],
    };
    let prepared = prepare_ingest_batch_with_catalog(state, request, catalog, None).unwrap();
    let publisher = state
        .relation_ingest_publisher(&prepared.catalog, &prepared.request)
        .await
        .unwrap();
    publisher.start().await.unwrap();
    publisher
        .publish(offset, prepared.end_offset_exclusive, prepared.envelope)
        .await
        .unwrap()
        .object_key
        .to_string()
}

async fn replay_fixture(
    store: Arc<dyn ObjectStore>,
    meta: Arc<dyn MetaStore>,
) -> (ApiState, ActiveMaterializedView) {
    let state = test_authoritative_api_state_with_store(store, "replay-owner", meta).await;
    let router = app(state.clone());
    post(
        &router,
        "/v1/relations",
        public_relation_registration(&test_scores_catalog()),
        StatusCode::CREATED,
    )
    .await;
    post(
        &router,
        "/v1/views",
        json!({
            "view_id":"replay_total","input_relation_id":"scores",
            "input_relation_version":"2026-05-24.v1",
            "sql":"SELECT user_id, SUM(score) AS total, COUNT(*) AS n FROM scores GROUP BY user_id"
        }),
        StatusCode::CREATED,
    )
    .await;
    let active = read_test_active_view(&state, "replay_total").await.unwrap();
    // Exercise eager recovery, not the separate demand scheduler.
    let _ = ensure_standing_runtime_for_active_view(&state, &active)
        .await
        .unwrap();
    (state, active)
}

fn staging_gets(counts: &ObjectStoreAccessCounts) -> Vec<String> {
    counts
        .get_paths()
        .into_iter()
        .filter(|key| key.starts_with("v1/ingest-staging/"))
        .collect()
}

#[tokio::test]
async fn bounded_recovery_discovers_new_partition_and_only_reads_selected_payloads() {
    let counts = ObjectStoreAccessCounts::default();
    let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let store: Arc<dyn ObjectStore> =
        Arc::new(CountingObjectStore::new(backing.clone(), counts.clone()));
    let meta: Arc<dyn MetaStore> =
        Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let (state, active) = replay_fixture(store.clone(), meta.clone()).await;
    publish_recovery_input(&state, 0, 0).await;
    let initial = recovery::replay_committed_ingest_into_standing_runtime_limited(
        &state,
        &active,
        &StandingRuntimeReplayPlan::default(),
        Some(1),
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!((initial.applied_batches, initial.remaining_batches), (1, 0));
    let identity = active_standing_runtime_identity(&active).unwrap();
    let before = read_latest_standing_runtime_checkpoint(&state, identity, "replay_total")
        .await
        .unwrap()
        .unwrap();
    let p0 = standing_runtime_replay_plan_from_record_ref(&before);
    assert!(!replay_plan_covers_replayed_batch(
        &p0,
        "scores",
        "2026-05-24.v1",
        "recovery-stream",
        1,
        1
    ));

    // Publish out of partition order. A bad payload in the next window must
    // fail when selected, not during progress or an earlier limited step.
    publish_recovery_input(&state, 2, 0).await;
    let mut p1 = Vec::new();
    for offset in 0..32 {
        p1.push(publish_recovery_input(&state, 1, offset).await);
    }
    backing
        .put(
            &Path::from(p1[2].as_str()),
            bytes::Bytes::from_static(b"bad").into(),
        )
        .await
        .unwrap();
    let owner = state.owner_id.clone();
    drop(state);
    let mut fresh = test_authoritative_api_state_with_store(store, "replay-owner", meta).await;
    fresh.owner_id = owner;
    counts.clear();
    let progress = recovery::committed_backfill_progress(&fresh, &active)
        .await
        .unwrap();
    assert_eq!(
        (progress.total_batches, progress.remaining_batches),
        (34, 33)
    );
    assert!(staging_gets(&counts).is_empty());
    let step = recovery::replay_committed_ingest_into_standing_runtime_limited(
        &fresh,
        &active,
        &p0,
        Some(1),
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!((step.applied_batches, step.remaining_batches), (1, 32));
    let after = read_latest_standing_runtime_checkpoint(&fresh, identity, "replay_total")
        .await
        .unwrap()
        .unwrap();
    let plan = standing_runtime_replay_plan_from_record_ref(&after);
    assert!(replay_plan_covers_replayed_batch(
        &plan,
        "scores",
        "2026-05-24.v1",
        "recovery-stream",
        1,
        1
    ));
    assert!(!replay_plan_covers_replayed_batch(
        &plan,
        "scores",
        "2026-05-24.v1",
        "recovery-stream",
        1,
        2
    ));
    let progress = recovery::committed_backfill_progress(&fresh, &active)
        .await
        .unwrap();
    assert_eq!(
        (progress.processed_batches, progress.remaining_batches),
        (2, 32)
    );
    assert_eq!(staging_gets(&counts), &p1[..1]);

    counts.clear();
    // Reuse the stale caller plan; durable coverage must win. Both selected
    // objects are checked before either batch can advance the checkpoint.
    let bad = recovery::replay_committed_ingest_into_standing_runtime_limited(
        &fresh,
        &active,
        &p0,
        Some(2),
        None,
        None,
    )
    .await;
    assert!(bad.is_err());
    assert_eq!(staging_gets(&counts), &p1[1..3]);
    let unchanged = read_latest_standing_runtime_checkpoint(&fresh, identity, "replay_total")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.checkpoint_key, after.checkpoint_key);
}

#[tokio::test]
async fn bounded_replay_rejects_a_later_partition_hole_before_any_payload_get() {
    let counts = ObjectStoreAccessCounts::default();
    let store = Arc::new(CountingObjectStore::new(
        Arc::new(InMemory::new()),
        counts.clone(),
    ));
    let meta = Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let (state, active) = replay_fixture(store, meta).await;
    publish_recovery_input(&state, 0, 0).await;
    publish_recovery_input(&state, 1, 0).await;
    publish_recovery_input(&state, 1, 2).await;
    counts.clear();
    let error = recovery::replay_committed_ingest_into_standing_runtime_limited(
        &state,
        &active,
        &StandingRuntimeReplayPlan::default(),
        Some(1),
        None,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        error.message.contains("reservation hole"),
        "{}",
        error.message
    );
    assert!(staging_gets(&counts).is_empty());
    let identity = active_standing_runtime_identity(&active).unwrap();
    assert!(
        read_latest_standing_runtime_checkpoint(&state, identity, "replay_total")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn authoritative_rankings_follow_late_score_corrections_across_recovery() {
    async fn ingest_and_advance(router: &Router, offset: u64, rows: Value) {
        post(
            router,
            "/v1/relations/scores/ingest",
            json!({
                "relation_version":"2026-05-24.v1", "stream_id":"ranking-stream",
                "partition_id":0, "start_offset_inclusive":offset, "rows":rows
            }),
            StatusCode::CREATED,
        )
        .await;
        for view in ["score_totals", "score_rankings"] {
            let response = post(
                router,
                &format!("/v1/views/{view}/backfill"),
                json!({"batch_limit":10}),
                StatusCode::OK,
            )
            .await;
            assert_eq!(response["materialization"]["complete"], true, "{view}");
        }
    }

    async fn assert_rankings(router: &Router, expected: &[(&str, i64, u64, u64, u64)]) {
        let response = post(
            router,
            "/v1/views/score_rankings/query",
            json!({}),
            StatusCode::OK,
        )
        .await;
        let mut actual = response["rows"].as_array().unwrap().clone();
        actual.sort_by_key(|row| row["rn"].as_u64().unwrap());
        let expected = expected
            .iter()
            .map(|(user, total, rn, rk, dr)| {
                json!({"user_id":user, "total":total, "rn":rn, "rk":rk, "dr":dr})
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta: Arc<dyn MetaStore> =
        Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let state = test_authoritative_api_state_with_store(store.clone(), "rank-owner", meta.clone())
        .await
        .with_experimental_advanced_view_features(true);
    let owner = state.owner_id.clone();
    let router = app(state);
    post(
        &router,
        "/v1/relations",
        public_relation_registration(&test_scores_catalog()),
        StatusCode::CREATED,
    )
    .await;
    // Only ROW_NUMBER breaks ties; the other windows must retain peer groups.
    for (view, input, version, sql) in [
        (
            "score_totals",
            "scores",
            "2026-05-24.v1",
            "SELECT user_id, SUM(score) AS total FROM scores GROUP BY user_id",
        ),
        (
            "score_rankings",
            "score_totals",
            "v1",
            "SELECT user_id, total,
                    ROW_NUMBER() OVER (ORDER BY total DESC, user_id ASC) AS rn,
                    RANK() OVER (ORDER BY total DESC) AS rk,
                    DENSE_RANK() OVER (ORDER BY total DESC) AS dr
             FROM score_totals",
        ),
    ] {
        post(
            &router,
            "/v1/views",
            json!({
                "view_id":view, "sql":sql, "response_formats":["json"],
                "input_relation_refs":[{"relation_id":input,"relation_version":version}]
            }),
            StatusCode::CREATED,
        )
        .await;
    }

    ingest_and_advance(
        &router,
        0,
        json!([
            {"user_id":"b","score":10}, {"user_id":"a","score":10},
            {"user_id":"c","score":7}, {"user_id":"d","score":4}
        ]),
    )
    .await;
    assert_rankings(
        &router,
        &[
            ("a", 10, 1, 1, 1),
            ("b", 10, 2, 1, 1),
            ("c", 7, 3, 3, 2),
            ("d", 4, 4, 4, 3),
        ],
    )
    .await;

    // A late contribution moves c ahead of both peers, shifting their ranks.
    ingest_and_advance(&router, 4, json!([{"user_id":"c","score":5}])).await;
    let corrected = [
        ("c", 12, 1, 1, 1),
        ("a", 10, 2, 2, 2),
        ("b", 10, 3, 2, 2),
        ("d", 4, 4, 4, 3),
    ];
    assert_rankings(&router, &corrected).await;
    drop(router);

    let mut restored = test_authoritative_api_state_with_store(store, "rank-owner", meta)
        .await
        .with_experimental_advanced_view_features(true);
    restored.owner_id = owner;
    assert_eq!(
        restored
            .restore_standing_program_runtimes_from_active_views()
            .await
            .unwrap(),
        2
    );
    let router = app(restored);
    assert_rankings(&router, &corrected).await;

    // Reuse c's recovered sum and move it into a different peer group.
    ingest_and_advance(&router, 5, json!([{"user_id":"c","score":-8}])).await;
    assert_rankings(
        &router,
        &[
            ("a", 10, 1, 1, 1),
            ("b", 10, 2, 1, 1),
            ("c", 4, 3, 3, 2),
            ("d", 4, 4, 3, 2),
        ],
    )
    .await;
}
