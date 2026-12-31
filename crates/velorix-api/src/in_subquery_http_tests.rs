use super::native_dag_lifecycle_tests::demand_rows;
use super::*;
use velorix_core::view_plan::generic_dag::{GenericDagJoinKindV1, GenericDagNodeKindV1};
use velorix_core::view_plan::SupportedSemiAntiJoinKindV1;

const FLAGS: &str = "membership_flags";
const HITS: &str = "membership_hits";
const MISSES: &str = "membership_misses";
const RHS: &str = "SELECT r.k FROM candidates r WHERE r.enabled = 1";
const PLAIN_IN: &str =
    "SELECT p.probe_id, p.k FROM probes p WHERE p.k IN (SELECT r.k FROM candidates r)";
const PLAIN_NOT_IN: &str =
    "SELECT p.probe_id, p.k FROM probes p WHERE p.k NOT IN (SELECT r.k FROM candidates r)";
const PROBES: &str = "/v1/relations/probes/ingest";
const CANDIDATES: &str = "/v1/relations/candidates/ingest";

async fn register_inputs(router: &Router, [probe_nullable, candidate_nullable]: [bool; 2]) {
    use VelorixLogicalTypeV1::{Int64, Utf8};

    let probes = public_catalog_fixture(&test_relation_catalog_for_e2e(
        "probes",
        &[("probe_id", Utf8, false), ("k", Int64, probe_nullable)],
    ));
    let mut candidates = public_catalog_fixture(&test_relation_catalog_for_e2e(
        "candidates",
        &[
            ("row_id", Utf8, false),
            ("k", Int64, candidate_nullable),
            ("enabled", Int64, false),
            ("event_time", Int64, false),
        ],
    ));
    candidates.relation_schema.event_time_column_id = Some("event_time".into());
    for mut catalog in [probes, candidates] {
        catalog.relation_schema.relation_version = "v1".into();
        let response = call_json(
            router,
            Method::POST,
            "/v1/relations",
            json!({"catalog":catalog}),
        )
        .await;
        assert_eq!(response.0, StatusCode::CREATED, "{response:?}");
    }
}

fn view_request(view: &str, sql: &str) -> Value {
    json!({
        "view_id":view, "sql":sql, "source_kind":"standing_view", "response_formats":["json"],
        "input_relation_refs":[
            {"relation_id":"probes","relation_version":"v1"},
            {"relation_id":"candidates","relation_version":"v1"}
        ]
    })
}

async fn declare(state: &ApiState, router: &Router, view: &str, sql: &str) {
    let response = call_json(router, Method::POST, "/v1/views", view_request(view, sql)).await;
    assert_eq!(response.0, StatusCode::CREATED, "{sql}: {response:?}");
    if view == FLAGS {
        let columns = response.1["output_relations"][0]["columns"]
            .as_array()
            .unwrap();
        assert_eq!(columns.len(), 3, "{sql}: {columns:?}");
        for (column, name) in columns[1..].iter().zip(["hit", "miss"]) {
            assert_eq!(column["name"], name);
            assert_eq!(column["data_type"], json!({"kind":"bool"}));
            assert_eq!(column["nullable"], true);
        }
    }
    let active = read_test_active_view(state, view).await.unwrap();
    assert_eq!(active.spec.sql, sql);
    let logical = active
        .runtime
        .as_ref()
        .unwrap()
        .logical_plan
        .as_ref()
        .unwrap();
    assert_eq!(logical.view_sql, sql);
    let plan = match &logical.execution {
        // Only a standalone positive WHERE IN can discard UNKNOWN like FALSE.
        VelorixLogicalViewExecutionV1::TwoInputSemiAntiJoinProject { plan } if sql == PLAIN_IN => {
            assert_eq!(plan.join_kind, SupportedSemiAntiJoinKindV1::Semi, "{sql}");
            assert_eq!(plan.left_input_relation_id, "probes");
            assert_eq!(plan.right_input_relation_id, "candidates");
            assert_eq!(plan.left_join_key_column_id, "k");
            assert_eq!(plan.right_join_key_column_id, "k");
            return;
        }
        VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => plan,
        _ => panic!("expected a nullable IN mark for {sql}"),
    };
    let mut marks = 0;
    for node in &plan.nodes {
        if let GenericDagNodeKindV1::Join {
            left,
            join_kind,
            left_keys,
            right_keys,
            filter_sql,
            filter_backend_id,
            ..
        } = &node.kind
        {
            assert_eq!(*join_kind, GenericDagJoinKindV1::LeftInMark, "{sql}");
            assert_eq!((left_keys.len(), right_keys.len()), (1, 1), "{sql}");
            assert!(filter_sql.is_none() && filter_backend_id.is_none(), "{sql}");
            let input = plan.nodes.iter().find(|n| &n.node_id == left).unwrap();
            let (mark, preserved) = node.fields.split_last().unwrap();
            assert_eq!(preserved.len(), input.fields.len(), "{sql}");
            for (output, source) in preserved.iter().zip(&input.fields) {
                assert_eq!(output.name, source.name, "{sql}");
                assert_eq!(output.data_type, source.data_type, "{sql}");
                assert_eq!(output.nullable, source.nullable, "{sql}");
                assert_eq!(
                    output.physical_arrow_type, source.physical_arrow_type,
                    "{sql}"
                );
            }
            assert_eq!(mark.data_type, SqlDataType::Bool, "{sql}");
            assert!(mark.nullable, "{sql}");
            assert!(mark.physical_arrow_type.is_none(), "{sql}");
            marks += 1;
        }
    }
    assert!(marks > 0, "missing IN mark for {sql}");
}

fn candidate(id: &str, k: Option<i64>, enabled: i64, time: i64) -> Value {
    json!({"row_id":id, "k":k, "enabled":enabled, "event_time":time})
}

fn batch(path: &str, offset: u64, rows: Value) -> Value {
    let stream = if path == CANDIDATES {
        "candidates"
    } else {
        "probes"
    };
    let mut body = json!({
        "relation_version":"v1", "partition_id":0, "start_offset_inclusive":offset,
        "stream_id":stream, "rows":rows
    });
    if path == CANDIDATES {
        body["event_time_watermark"] = json!({
            "event_time_column_id":"event_time", "max_observed_event_time_ns":100, "watermark_ns":100
        });
    }
    body
}

async fn append(router: &Router, path: &str, offset: u64, rows: Value) {
    let response = call_json(router, Method::POST, path, batch(path, offset, rows)).await;
    assert_eq!(
        response.0,
        StatusCode::CREATED,
        "{path} at {offset}: {response:?}"
    );
}

async fn assert_bag(router: &Router, view: &str, phase: &str, mut expected: Vec<Value>) {
    let rows = demand_rows(router, view, phase).await;
    let mut actual = rows.as_array().unwrap().clone();
    actual.sort_by_key(Value::to_string);
    expected.sort_by_key(Value::to_string);
    assert_eq!(actual, expected, "{view}: {phase}");
}

// Supply the SQL truth table explicitly; UNKNOWN belongs in neither WHERE result.
async fn check(router: &Router, phase: &str, marks: [Option<bool>; 4]) {
    let mut flags = Vec::new();
    let mut hits = Vec::new();
    let mut misses = Vec::new();
    for (id, hit) in ["a", "b", "c", "d"].into_iter().zip(marks) {
        flags.push(json!({"probe_id":id, "hit":hit, "miss":hit.map(|value| !value)}));
        match hit {
            Some(true) => hits.push(json!({"probe_id":id})),
            Some(false) => misses.push(json!({"probe_id":id})),
            None => {}
        }
    }
    assert_bag(router, FLAGS, phase, flags).await;
    assert_bag(router, HITS, phase, hits).await;
    assert_bag(router, MISSES, phase, misses).await;
}

async fn checkpoint(meta: &dyn MetaStore) -> StandingRuntimeCheckpointPointer {
    meta.read_standing_runtime_checkpoint("default", FLAGS, FLAGS)
        .await
        .unwrap()
        .unwrap()
}

fn is_input(path: &str) -> bool {
    path.starts_with("v1/ingest-staging/") || path.starts_with("v1/ingest/")
}

async fn insert_probes(router: &Router) {
    append(
        router,
        PROBES,
        0,
        json!([
            {"probe_id":"a","k":7}, {"probe_id":"b","k":8},
            {"probe_id":"c","k":null}, {"probe_id":"d","k":7}
        ]),
    )
    .await;
}

#[tokio::test]
async fn public_in_and_not_in_recover_late_null_duplicates_and_pending_retractions() {
    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(
        Arc::new(InMemory::new()),
        counts.clone(),
    ));
    let (state, clock) = test_api_state_with_in_memory_meta(store.clone(), "in-mark", false).await;
    let state = state.with_experimental_advanced_view_features(false);
    let meta = Arc::clone(state.meta_store.as_ref().unwrap());
    let owner = state.owner_id.clone();
    let router = app(state.clone());
    register_inputs(&router, [true, true]).await;
    let projections = format!(
        "SELECT p.probe_id, p.k IN ({RHS}) AS hit, p.k NOT IN ({RHS}) AS miss FROM probes p"
    );
    declare(&state, &router, FLAGS, &projections).await;
    for (view, op) in [(HITS, "IN"), (MISSES, "NOT IN")] {
        let sql = format!("SELECT p.probe_id FROM probes p WHERE p.k {op} ({RHS})");
        declare(&state, &router, view, &sql).await;
    }

    let yes = Some(true);
    let no = Some(false);
    insert_probes(&router).await;
    check(&router, "empty, even for a NULL probe", [no; 4]).await;
    let first = candidate("r1", Some(7), 1, 100);
    let second = candidate("r2", Some(7), 1, 100);
    append(&router, CANDIDATES, 0, json!([first, second])).await;
    check(&router, "two matches per 7", [yes, no, None, yes]).await;

    let active = read_test_active_view(&state, FLAGS).await.unwrap();
    let identity = active_standing_runtime_identity(&active).unwrap();
    let header = read_latest_standing_runtime_checkpoint_header(&state, identity, FLAGS)
        .await
        .unwrap()
        .unwrap();
    assert!(header
        .checkpoint
        .input_event_time_frontiers
        .iter()
        .any(|f| {
            f.relation_id == "candidates"
                && f.stream_id == "candidates"
                && f.event_time_column_id == "event_time"
                && f.watermark_ns == 100
        }));
    let late = candidate("late", None, 1, 50);
    append(&router, CANDIDATES, 2, json!([late])).await;
    check(&router, "late NULL", [yes, None, None, yes]).await;
    let saved = checkpoint(meta.as_ref()).await;
    let history: BTreeSet<_> = counts
        .get_paths()
        .into_iter()
        .filter(|path| is_input(path))
        .collect();
    assert!(
        history.len() >= 3,
        "missing initial input reads: {history:?}"
    );

    // Commit an input without querying. The checkpoint must still contain both
    // copies of 7 and the late NULL; only this pending update needs replay.
    let changed = candidate("r1", Some(8), 1, 100);
    let pending = json!([{"operation":"update", "before":first, "after":changed}]);
    append(&router, CANDIDATES, 3, pending.clone()).await;
    assert_eq!(checkpoint(meta.as_ref()).await, saved);
    drop(router);
    drop(state);
    clock.set_partition_authority_clock_for_test(60_000).await;
    counts.clear();
    let restarted = restart_test_api_state_with_store(meta.clone(), owner, store, FLAGS, true)
        .await
        .with_experimental_advanced_view_features(false);
    assert_eq!(
        restarted
            .restore_standing_program_runtimes_from_active_views()
            .await
            .unwrap(),
        3
    );
    let router = app(restarted);
    assert_eq!(checkpoint(meta.as_ref()).await, saved);
    let startup = counts.get_paths();
    assert!(
        startup.iter().all(|path| !is_input(path)),
        "startup replay: {startup:?}"
    );
    counts.clear();
    let both = [yes, yes, None, yes];
    check(&router, "restored plus pending update", both).await;
    let reads = counts.get_paths();
    assert!(
        counts
            .get_object_bytes()
            .iter()
            .any(|(path, bytes)| path == &saved.checkpoint_key && *bytes > 0),
        "missing checkpoint read: {reads:?}"
    );
    assert!(
        reads.iter().any(|path| is_input(path)),
        "missing pending input: {reads:?}"
    );
    assert!(
        reads.iter().all(|path| !history.contains(path)),
        "replayed history: {reads:?}"
    );
    let recovered = checkpoint(meta.as_ref()).await;
    assert!(recovered.logical_epoch > saved.logical_epoch);

    for (offset, rows) in [(2, json!([late])), (3, pending)] {
        let retry = call_json(
            &router,
            Method::POST,
            CANDIDATES,
            batch(CANDIDATES, offset, rows),
        )
        .await;
        assert_eq!(retry.0, StatusCode::OK, "{retry:?}");
        assert_eq!(retry.1["outcome"], "duplicate", "{retry:?}");
    }
    counts.clear();
    check(&router, "retried late row and correction", both).await;
    assert_eq!(checkpoint(meta.as_ref()).await, recovered);
    assert!(counts.get_paths().iter().all(|path| !is_input(path)));

    // Each public update consumes two offsets: -before, +after. Disabling
    // a candidate retracts it from the subquery, not from the input table.
    for (offset, row, phase, marks) in [
        (5, second, "last 7 removed", [None, yes, None, None]),
        (7, late, "last NULL removed", [no, yes, None, no]),
        (9, changed, "filtered RHS empty again", [no; 4]),
    ] {
        let mut disabled = row.clone();
        disabled["enabled"] = json!(0);
        append(
            &router,
            CANDIDATES,
            offset,
            json!([{"operation":"update", "before":row, "after":disabled}]),
        )
        .await;
        check(&router, phase, marks).await;
    }

    append(
        &router,
        CANDIDATES,
        11,
        json!([candidate("r3", Some(8), 1, 100)]),
    )
    .await;
    append(
        &router,
        PROBES,
        4,
        json!([{
            "operation":"update", "before":{"probe_id":"c","k":null}, "after":{"probe_id":"c","k":8}
        }]),
    )
    .await;
    check(&router, "both inputs continue", [no, yes, yes, no]).await;
}

#[tokio::test]
async fn public_plain_where_in_and_boolean_combinations_use_nullable_marks() {
    let state =
        test_public_api_state_with_store(Arc::new(InMemory::new()), "plain-in", false).await;
    let router = app(state.clone());
    register_inputs(&router, [true, true]).await;
    // Include a primary key and a value so the simple predicates also exercise
    // the admission boundary with the specialized semi/anti planner.
    declare(&state, &router, HITS, PLAIN_IN).await;
    declare(&state, &router, MISSES, PLAIN_NOT_IN).await;
    declare(
        &state,
        &router,
        "negated",
        "SELECT p.probe_id, p.k FROM probes p WHERE NOT (p.k IN (SELECT r.k FROM candidates r))",
    )
    .await;
    declare(
        &state,
        &router,
        "combined",
        "SELECT p.probe_id, p.k FROM probes p WHERE \
         (p.k IN (SELECT r.k FROM candidates r) AND p.probe_id <> 'd') OR p.probe_id = 'c'",
    )
    .await;
    insert_probes(&router).await;
    append(
        &router,
        CANDIDATES,
        0,
        json!([
            candidate("r1", Some(7), 1, 100),
            candidate("r2", None, 1, 100),
            candidate("r3", Some(7), 1, 100)
        ]),
    )
    .await;
    let a = json!({"probe_id":"a","k":7});
    let c = json!({"probe_id":"c","k":null});
    let d = json!({"probe_id":"d","k":7});
    assert_bag(&router, HITS, "plain IN", vec![a.clone(), d]).await;
    assert_bag(&router, "combined", "UNKNOWN OR TRUE", vec![a, c]).await;
    for view in [MISSES, "negated"] {
        assert_bag(&router, view, "NULL rules out NOT IN", vec![]).await;
    }
    append(
        &router,
        CANDIDATES,
        3,
        json!([{
            "operation":"update",
            "before":candidate("r2", None, 1, 100),
            "after":candidate("r2", Some(9), 1, 100)
        }]),
    )
    .await;
    for view in [MISSES, "negated"] {
        assert_bag(
            &router,
            view,
            "only the non-NULL miss survives",
            vec![json!({"probe_id":"b","k":8})],
        )
        .await;
    }
}

#[tokio::test]
async fn public_plain_not_in_requires_a_mark_if_either_key_is_nullable() {
    for (probe, key) in [(None, Some(7)), (Some(8), None)] {
        let state =
            test_public_api_state_with_store(Arc::new(InMemory::new()), "one-null", false).await;
        let router = app(state.clone());
        register_inputs(&router, [probe.is_none(), key.is_none()]).await;
        declare(&state, &router, MISSES, PLAIN_NOT_IN).await;

        let row = json!({"probe_id":"a", "k":probe});
        append(&router, PROBES, 0, json!([row])).await;
        assert_bag(&router, MISSES, "empty RHS", vec![row]).await;
        append(
            &router,
            CANDIDATES,
            0,
            json!([candidate("r1", key, 1, 100)]),
        )
        .await;
        assert_bag(&router, MISSES, "one NULL makes NOT IN unknown", vec![]).await;
    }
}

#[tokio::test]
async fn public_in_subquery_rejects_unsupported_shapes_before_activation() {
    let state =
        test_public_api_state_with_store(Arc::new(InMemory::new()), "reject-in", false).await;
    let router = app(state.clone());
    register_inputs(&router, [true, true]).await;
    for (view, predicate) in [
        (
            "correlated",
            "p.k IN (SELECT r.k FROM candidates r WHERE r.row_id = p.probe_id)",
        ),
        ("outer_projection", "p.k IN (SELECT p.k FROM candidates r)"),
        (
            "two_outputs",
            "p.k NOT IN (SELECT r.k, r.enabled FROM candidates r)",
        ),
        (
            "tuple_probe",
            "(p.k, p.probe_id) IN (SELECT r.k, r.row_id FROM candidates r)",
        ),
        (
            "different_types",
            "p.k IN (SELECT r.row_id FROM candidates r)",
        ),
        (
            "different_widths",
            "p.k NOT IN (SELECT CAST(r.k AS INT) FROM candidates r)",
        ),
    ] {
        let sql = format!("SELECT p.probe_id, p.k FROM probes p WHERE {predicate}");
        let (status, body) =
            call_json(&router, Method::POST, "/v1/views", view_request(view, &sql)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{sql}: {body}");
        assert!(
            body["error"].as_str().is_some_and(|s| !s.trim().is_empty()),
            "{sql}: {body}"
        );
    }
    assert!(list_test_active_views(&state).await.unwrap().is_empty());
}
