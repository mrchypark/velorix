//! Synthetic correctness and I/O checks for schema-bound materialized pages.
use super::*;
use crate::example_fixtures::public_relation_registration;
use crate::materialized_output_pages as pages;
use velorix_core::delta::{DeltaKey, DeltaRecord, DeltaValue};

fn page_fixture() -> (RuntimeCheckpoint, RelationSchema, ObjectKey) {
    let schema = RelationSchema {
        relation_id: "left_table".into(),
        relation_name: "left_table".into(),
        relation_version: "synthetic-v1".into(),
        schema_fingerprint: stable_bytes_hash(b"synthetic-right_table-floats"),
        columns: vec![
            ColumnSchema {
                name: "id".into(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "amount".into(),
                data_type: SqlDataType::Float64,
                nullable: true,
            },
        ],
        primary_key: vec!["id".into()],
    };
    let mut checkpoint = test_runtime_checkpoint(Vec::new());
    let payload = json!({"output_schema":schema});
    let payload = velorix_core::arrow_state::to_state(&payload).unwrap();
    checkpoint.state_root.content_hash = stable_bytes_hash(payload.as_bytes());
    checkpoint.state_payload.as_mut().unwrap().payload = payload;
    let key = ObjectKey::standing_runtime_checkpoint(
        &checkpoint.identity.tenant_id,
        &checkpoint.identity.program_id,
        &schema.relation_id,
        checkpoint.logical_epoch,
        &checkpoint.state_root.content_hash,
    )
    .unwrap();
    (checkpoint, schema, key)
}

fn float_row(id: &str, value: Value, weight: i64) -> DeltaRecord {
    DeltaRecord::new(
        DeltaKey::from_json(json!({"id":id})),
        DeltaValue::from_json(json!({"amount":value})),
        weight,
    )
}

#[test]
fn materialized_ipc_preserves_difficult_floats_weights_nulls_and_rejects_padding() {
    let (checkpoint, schema, key) = page_fixture();
    let values = [
        f64::from_bits(0x3fd5555555555555),
        f64::from_bits(0x3ff0000000000001),
        f64::from_bits(0x0010000000000001),
        9007199254740992.0,
        -1.2345678901234567e-200,
    ];
    for (i, value) in values.into_iter().enumerate() {
        let publication = pages::publication(
            &checkpoint,
            &schema.relation_id,
            &key,
            DeltaBatch::from_records([
                float_row(&format!("item-{i}"), json!(value), 601),
                float_row(&format!("item-{i}"), json!(value), -1),
                float_row("null", Value::Null, 3),
            ]),
        )
        .unwrap();
        assert_eq!(publication.manifest_record.output_row_count, 603);
        assert_eq!(publication.page_records.len(), 2);
        for (key, page) in &publication.page_records {
            let bytes = pages::encode_page(page).unwrap();
            assert_eq!(stable_bytes_hash(&bytes), page.page_content_hash);
            assert!(serde_json::from_slice::<Value>(&bytes).is_err());
            let restored = pages::decode_page(&bytes, pages::CODEC).unwrap();
            pages::validate_page(key, &restored).unwrap();
            assert_eq!(
                pages::validate_page_binding(&publication.manifest_record, &restored).unwrap(),
                pages::validate_page_binding(&publication.manifest_record, page).unwrap()
            );
            let mut padded = bytes;
            padded.push(0);
            assert!(pages::decode_page(&padded, pages::CODEC).is_err());
        }
    }
}

#[test]
fn materialized_page_binding_recomputes_stats_and_accepts_absent_legacy_stats() {
    let (checkpoint, schema, key) = page_fixture();
    let publication = pages::publication(
        &checkpoint,
        &schema.relation_id,
        &key,
        DeltaBatch::from_records([
            float_row("item", json!(7.5), 1),
            float_row("missing", Value::Null, 2),
        ]),
    )
    .unwrap();
    let page = &publication.page_records[0].1;
    let mut wrong = publication.manifest_record.clone();
    wrong.published_output["page_stats"][0][1]["nulls"] = json!(0);
    assert!(pages::validate_page_binding(&wrong, page).is_err());
    wrong
        .published_output
        .as_object_mut()
        .unwrap()
        .remove("page_stats");
    pages::validate_page_binding(&wrong, page).unwrap();
    let mut wrong_schema = publication.manifest_record;
    wrong_schema.published_output["schema"]["columns"][1]["nullable"] = json!(false);
    assert!(pages::validate_checkpoint_binding(&wrong_schema, &checkpoint).is_err());
}

async fn request_rows(router: &Router, view: &str, sql: &str) -> Vec<Value> {
    let result = call_json(
        router,
        Method::POST,
        &format!("/v1/views/{view}/query"),
        json!({"sql":sql}),
    )
    .await;
    assert_eq!(result.0, StatusCode::OK, "{}", result.1);
    result.1["rows"].as_array().unwrap().clone()
}

async fn register(router: &Router, relation: &str, columns: &[(&str, VelorixLogicalTypeV1, bool)]) {
    let result = call_json(
        router,
        Method::POST,
        "/v1/relations",
        public_relation_registration(&test_relation_catalog_for_e2e(relation, columns)),
    )
    .await;
    assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
}

async fn create(router: &Router, view: &str, sql: &str, join: bool) {
    let mut request = json!({"view_id":view,"sql":sql,"input_relation_id":"left_table",
        "input_relation_version":"2026-08-14.v1","response_formats":["json"]});
    if join {
        request["input_relation_id"] = json!("");
        request["input_relation_version"] = json!("");
        request["input_relation_refs"] = json!([
            {"relation_id":"left_table","relation_version":"2026-08-14.v1"},
            {"relation_id":"right_table","relation_version":"2026-08-14.v1"}]);
    }
    let result = call_json(router, Method::POST, "/v1/views", request).await;
    assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
}

async fn activate(router: &Router, view: &str) {
    for _ in 0..32 {
        let activated = call_json(
            router,
            Method::POST,
            &format!("/v1/views/{view}/backfill"),
            json!({}),
        )
        .await;
        if activated.0 == StatusCode::ACCEPTED {
            continue;
        }
        assert_eq!(activated.0, StatusCode::OK, "{}", activated.1);
        return;
    }
    panic!("backfill did not complete for {view}");
}

fn data_page_reads(counts: &ObjectStoreAccessCounts) -> usize {
    counts
        .get_paths()
        .iter()
        .filter(|key| key.starts_with("v1/standing-runtime-output-pages/"))
        .count()
}

#[tokio::test]
async fn materialized_public_runtime_normalizes_filter_projection_group_and_two_schema_join() {
    let state = tests::with_initialized_active_view_meta_store(
        test_api_state().await,
        Arc::new(tests::DurableCapabilityMetaStore::new(
            InMemoryMetaStore::default(),
        )),
    )
    .await;
    let router = app(state);
    register(
        &router,
        "left_table",
        &[
            ("key_col", VelorixLogicalTypeV1::Utf8, false),
            ("amount", VelorixLogicalTypeV1::Int64, false),
        ],
    )
    .await;
    register(
        &router,
        "right_table",
        &[
            ("key_col", VelorixLogicalTypeV1::Utf8, false),
            ("value_col", VelorixLogicalTypeV1::Int64, false),
        ],
    )
    .await;
    create(
        &router,
        "projected_output",
        "select key_col, amount from left_table where amount > 5",
        false,
    )
    .await;
    create(&router, "grouped_output", "select key_col, sum(amount) as total, count(*) as count, min(amount) as minimum, max(amount) as maximum, avg(amount) as average from left_table group by key_col", false).await;
    create(&router, "joined_output", "select i.key_col, sum(o.amount) as sum, count(*) as count from left_table o join right_table i on o.key_col = i.key_col group by i.key_col", true).await;
    let result = call_json(&router, Method::POST, "/v1/relations/ingest", json!({"batches":[
        {"relation_id":"left_table","relation_version":"2026-08-14.v1","stream_id":"left_table-stream","partition_id":0,"start_offset_inclusive":0,
         "rows":[{"key_col":"k1","amount":10},{"key_col":"k1","amount":6},{"key_col":"k2","amount":2}]}
    ]})).await;
    assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
    let result = call_json(&router, Method::POST, "/v1/relations/ingest", json!({"batches":[
        {"relation_id":"right_table","relation_version":"2026-08-14.v1","stream_id":"right_table-stream","partition_id":0,"start_offset_inclusive":0,
         "rows":[{"key_col":"k1","value_col":3}]}
    ]})).await;
    assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
    for view in ["projected_output", "grouped_output", "joined_output"] {
        activate(&router, view).await;
    }
    assert_eq!(
        request_rows(
            &router,
            "projected_output",
            "SELECT count(*) AS count FROM projected_output"
        )
        .await,
        vec![json!({"count":2})]
    );
    assert_eq!(
        request_rows(
            &router,
            "grouped_output",
            "SELECT * FROM grouped_output WHERE key_col='k1'"
        )
        .await,
        vec![json!({"key_col":"k1","total":16,"count":2,"minimum":6,"maximum":10,"average":8.0})]
    );
    assert_eq!(
        request_rows(&router, "joined_output", "SELECT * FROM joined_output").await,
        vec![json!({"key_col":"k1","sum":16,"count":2})]
    );
}

#[tokio::test]
async fn materialized_public_large_snapshot_prunes_and_keeps_count_cte_null_and_unknown_residuals_complete(
) {
    let counts = ObjectStoreAccessCounts::default();
    let store = Arc::new(CountingObjectStore::new(
        Arc::new(InMemory::new()),
        counts.clone(),
    ));
    let (state, _meta_store) =
        test_api_state_with_uninitialized_active_registry(store, "materialized-page-owner").await;
    let state = state
        .with_standing_runtime_budget_limits(100_000, 16 * 1024 * 1024)
        .with_inline_small_checkpoint_artifacts(false);
    let router = app(state.clone());
    register(
        &router,
        "left_table",
        &[
            ("key_col", VelorixLogicalTypeV1::Utf8, false),
            ("amount", VelorixLogicalTypeV1::Int64, true),
        ],
    )
    .await;
    create(
        &router,
        "row_output",
        "select key_col, amount from left_table",
        false,
    )
    .await;
    let rows = (0..10017)
        .map(|i| {
            json!({"key_col":format!("k{i:05}"),
        "amount":if i==0 {Value::Null} else {json!(i)}})
        })
        .collect::<Vec<_>>();
    for (index, chunk) in rows.chunks(5000).enumerate() {
        let result = call_json(
            &router,
            Method::POST,
            "/v1/ingest",
            json!({"relation_id":"left_table",
            "relation_version":"2026-08-14.v1","stream_id":"large-left_table","partition_id":0,
            "start_offset_inclusive":index * 5000,"rows":chunk}),
        )
        .await;
        assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
    }
    activate(&router, "row_output").await;
    let router = &router;
    for sql in [
        "SELECT count(*) AS count FROM row_output",
        "WITH selected AS (SELECT * FROM row_output) SELECT count(*) AS count FROM selected",
    ] {
        counts.clear();
        assert_eq!(
            request_rows(router, "row_output", sql).await,
            vec![json!({"count":10017})]
        );
        assert_eq!(data_page_reads(&counts), 2);
        assert!(!counts
            .get_paths()
            .iter()
            .any(|path| path.starts_with("v1/standing-runtime-state-payloads/")));
    }
    for (predicate, count, max_pages) in [
        ("key_col='k10016'", 1, 1),
        ("key_col='k10016' AND abs(amount)>0", 1, 1),
        ("key_col='k10016' OR amount IS NULL", 2, 2),
        ("key_col='missing' AND amount>0", 0, 0),
        ("amount IS NULL", 1, 1),
        ("key_col='missing' OR abs(amount)>0", 10016, 2),
    ] {
        counts.clear();
        let sql = format!("SELECT count(*) AS count FROM row_output WHERE {predicate}");
        assert_eq!(
            request_rows(router, "row_output", &sql).await,
            vec![json!({"count":count})]
        );
        assert!(
            data_page_reads(&counts) <= max_pages,
            "{predicate}: {:?}",
            counts.get_paths()
        );
        assert!(!counts
            .get_paths()
            .iter()
            .any(|path| path.starts_with("v1/standing-runtime-state-payloads/")));
    }
}

#[test]
fn materialized_ipc_rejects_extra_metadata_and_disagreement_between_typed_rows_and_bag() {
    let (checkpoint, schema, key) = page_fixture();
    let publication = pages::publication(
        &checkpoint,
        &schema.relation_id,
        &key,
        DeltaBatch::from_records([float_row("item", json!(1.2345678901234567), 1)]),
    )
    .unwrap();
    let bytes = pages::encode_page(&publication.page_records[0].1).unwrap();
    let batch = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(&bytes), None)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    for extra_metadata in [false, true] {
        let mut metadata = batch.schema().metadata().clone();
        let mut columns = batch.columns().to_vec();
        if extra_metadata {
            metadata.insert("unbound", "extra");
        } else {
            columns[1] = Arc::new(arrow::array::Float64Array::from(vec![9.0]));
        }
        let altered = RecordBatch::try_new(
            Arc::new(arrow::datatypes::Schema::new_with_metadata(
                batch.schema().fields().clone(),
                metadata,
            )),
            columns,
        )
        .unwrap();
        let mut bytes = Vec::new();
        {
            let mut writer =
                arrow::ipc::writer::StreamWriter::try_new(&mut bytes, altered.schema().as_ref())
                    .unwrap();
            writer.write(&altered).unwrap();
            writer.finish().unwrap();
        }
        assert!(pages::decode_page(&bytes, pages::CODEC).is_err());
    }
}

#[tokio::test]
async fn materialized_float_ipc_cache_revalidates_warm_and_disk_reopened_bytes() {
    use crate::materialized_read_cache::{
        MaterializedReadCache, MaterializedReadCacheConfig, MaterializedReadCacheKey,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (checkpoint, schema, key) = page_fixture();
    let publication = pages::publication(
        &checkpoint,
        &schema.relation_id,
        &key,
        DeltaBatch::from_records([float_row(
            "item",
            json!(f64::from_bits(0x3ff0000000000001)),
            2,
        )]),
    )
    .unwrap();
    let (page_key, page) = &publication.page_records[0];
    let bytes = pages::encode_page(page).unwrap();
    let cache_key = MaterializedReadCacheKey {
        store_id: "synthetic-memory-store".into(),
        namespace: "synthetic".into(),
        tenant_id: checkpoint.identity.tenant_id.clone(),
        program_id: checkpoint.identity.program_id.clone(),
        output_id: schema.relation_id.clone(),
        object_path: page_key.as_str().into(),
        content_hash: page.page_content_hash.clone(),
        codec: pages::CODEC.into(),
        checkpoint_epoch: checkpoint.logical_epoch,
        root_hash: publication.manifest_record.output_content_hash.clone(),
    };
    let directory = tempfile::tempdir().unwrap();
    let config = MaterializedReadCacheConfig {
        directory: directory.path().into(),
        memory_bytes: 64 * 1024,
        disk_bytes: 8 * 1024 * 1024,
    };
    let fetched = AtomicUsize::new(0);
    let validated = AtomicUsize::new(0);
    let validator = |bytes: &[u8]| {
        validated.fetch_add(1, Ordering::SeqCst);
        let restored = pages::decode_page(bytes, pages::CODEC)?;
        pages::validate_page(page_key, &restored)?;
        pages::validate_page_binding(&publication.manifest_record, &restored).map(|_| ())
    };
    let cache = MaterializedReadCache::open(config.clone()).await.unwrap();
    for _ in 0..2 {
        let restored = cache
            .read_through(
                cache_key.clone(),
                || async {
                    fetched.fetch_add(1, Ordering::SeqCst);
                    Ok(bytes.clone())
                },
                validator,
            )
            .await
            .unwrap();
        assert_eq!(restored, bytes);
    }
    assert_eq!(fetched.load(Ordering::SeqCst), 1);
    cache.close().await.unwrap();
    drop(cache);
    let cache = MaterializedReadCache::open(config).await.unwrap();
    assert_eq!(cache.get(&cache_key, validator).await.unwrap(), bytes);
    assert!(validated.load(Ordering::SeqCst) >= 3);
    cache.close().await.unwrap();
}

#[test]
fn materialized_ipc_reads_persisted_float_bytes_in_fresh_process() {
    const CHILD_PATH: &str = "VELORIX_SYNTHETIC_MATERIALIZED_IPC_CHILD";
    if let Ok(path) = std::env::var(CHILD_PATH) {
        let path = std::path::PathBuf::from(path);
        let bytes = std::fs::read(&path).unwrap();
        let record = pages::decode_page(&bytes, pages::CODEC).unwrap();
        assert_eq!(record.row_count, 2);
        std::fs::write(path.with_extension("verified"), stable_bytes_hash(&bytes)).unwrap();
        return;
    }
    let (checkpoint, schema, key) = page_fixture();
    let publication = pages::publication(
        &checkpoint,
        &schema.relation_id,
        &key,
        DeltaBatch::from_records([float_row(
            "item",
            json!(f64::from_bits(0x0010000000000001)),
            2,
        )]),
    )
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("right_table.arrow");
    std::fs::write(
        &path,
        pages::encode_page(&publication.page_records[0].1).unwrap(),
    )
    .unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact").arg("tests::materialized_output_pages_tests::materialized_ipc_reads_persisted_float_bytes_in_fresh_process")
        .arg("--nocapture").env(CHILD_PATH,&path).status().unwrap();
    assert!(status.success());
    assert_eq!(
        std::fs::read_to_string(path.with_extension("verified"))
            .expect("the selected child test must validate the persisted IPC page"),
        stable_bytes_hash(&std::fs::read(&path).unwrap())
    );
}

#[test]
fn materialized_predicate_ast_rejects_nested_reads_and_preserves_unknown_coercions() {
    use velorix_core::query::{materialized_page_predicate, PagePredicate, QueryBindValue};
    let (_, mut schema, _) = page_fixture();
    schema.columns[1].data_type = SqlDataType::Int64;
    for sql in [
        "WITH selected AS (SELECT * FROM left_table) SELECT * FROM selected WHERE id='item'",
        "SELECT (SELECT count(*) FROM left_table) FROM left_table WHERE id='item'",
        "SELECT * FROM left_table a JOIN left_table b ON a.id=b.id WHERE a.id='item'",
        "SELECT * FROM left_table WHERE id='item' UNION SELECT * FROM left_table",
        "SELECT * FROM (SELECT * FROM left_table) p WHERE id='item'",
    ] {
        assert!(
            materialized_page_predicate(sql, &schema, &[]).is_none(),
            "{sql}"
        );
    }
    for condition in [
        "amount BETWEEN 0.0 AND 9007199254740992",
        "amount='7'",
        "NOT(id='item')",
    ] {
        assert!(
            matches!(
                materialized_page_predicate(
                    &format!("SELECT * FROM left_table WHERE {condition}"),
                    &schema,
                    &[]
                ),
                Some(PagePredicate::Unknown)
            ),
            "{condition}"
        );
    }
    let filtered = materialized_page_predicate(
        "SELECT * FROM left_table WHERE id=$1 AND abs(amount)>0",
        &schema,
        &[QueryBindValue::Utf8("item".into())],
    )
    .unwrap();
    assert!(
        matches!(filtered,PagePredicate::And(_,unknown) if matches!(*unknown,PagePredicate::Unknown))
    );
    assert!(matches!(
        materialized_page_predicate(
            "SELECT * FROM left_table WHERE id=$1",
            &schema,
            &[QueryBindValue::Int64(7)]
        ),
        Some(PagePredicate::Unknown)
    ));
}

#[tokio::test]
async fn materialized_public_cursor_preserves_rows_and_rejects_old_epoch_after_signed_update() {
    let state = tests::with_initialized_active_view_meta_store(
        test_api_state().await,
        Arc::new(tests::DurableCapabilityMetaStore::new(
            InMemoryMetaStore::default(),
        )),
    )
    .await;
    let router = app(state);
    register(
        &router,
        "left_table",
        &[
            ("key_col", VelorixLogicalTypeV1::Utf8, false),
            ("amount", VelorixLogicalTypeV1::Int64, false),
        ],
    )
    .await;
    create(
        &router,
        "copied_output",
        "select key_col, amount from left_table",
        false,
    )
    .await;
    let ingest = |offset, rows| {
        json!({"relation_id":"left_table","relation_version":"2026-08-14.v1",
        "stream_id":"weighted-left_table","partition_id":0,"start_offset_inclusive":offset,"rows":rows})
    };
    let result = call_json(
        &router,
        Method::POST,
        "/v1/ingest",
        ingest(
            0,
            json!([
        {"key_col":"k1","amount":10},
        {"key_col":"k1_other","amount":10},
        {"key_col":"k2","amount":20}]),
        ),
    )
    .await;
    assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
    let uri = "/v1/views/copied_output/outputs/copied_output/query";
    activate(&router, "copied_output").await;
    let first = call_json(&router, Method::POST, uri, json!({"max_rows":1})).await;
    assert_eq!(first.0, StatusCode::OK, "{}", first.1);
    assert_eq!(first.1["rows"], json!([{"key_col":"k1","amount":10}]));
    let request = json!({"max_rows":2,"page_token":first.1["next_page_token"],"committed_epoch":first.1["logical_epoch"]});
    let rest = call_json(&router, Method::POST, uri, request.clone()).await;
    assert_eq!(rest.0, StatusCode::OK, "{}", rest.1);
    assert_eq!(
        rest.1["rows"],
        json!([{"key_col":"k1_other","amount":10},{"key_col":"k2","amount":20}])
    );
    let result = call_json(
        &router,
        Method::POST,
        "/v1/ingest",
        ingest(
            3,
        json!([{"operation":"update","before":{"key_col":"k1","amount":10},"after":{"key_col":"k1","amount":12}}]),
        ),
    )
    .await;
    assert_eq!(result.0, StatusCode::CREATED, "{}", result.1);
    assert_eq!(
        request_rows(
            &router,
            "copied_output",
            "SELECT count(*) AS count, sum(amount) AS sum FROM copied_output"
        )
        .await,
        vec![json!({"count":3,"sum":42})]
    );
    let stale = call_json(&router, Method::POST, uri, request).await;
    assert_eq!(stale.0, StatusCode::OK, "{}", stale.1);
    assert_eq!(stale.1["logical_epoch"], first.1["logical_epoch"]);
    assert_eq!(
        stale.1["rows"],
        json!([{"key_col":"k1_other","amount":10},{"key_col":"k2","amount":20}])
    );
    let mismatched = call_json(
        &router,
        Method::POST,
        uri,
        json!({
            "max_rows": 2,
            "page_token": first.1["next_page_token"],
            "epoch": first.1["logical_epoch"].as_u64().unwrap() + 1,
        }),
    )
    .await;
    assert_eq!(mismatched.0, StatusCode::BAD_REQUEST, "{}", mismatched.1);
}

// Standalone synthetic fixtures; these do not load external harnesses or workloads.
fn publication_checkpoint(
    key_type: SqlDataType,
    key_value: Value,
    weight: i64,
) -> RuntimeCheckpoint {
    use velorix_core::standing_program::DurableStateRoot;
    let schema = RelationSchema {
        relation_id: "synthetic_output".into(),
        relation_name: "synthetic_output".into(),
        relation_version: "synthetic-v1".into(),
        schema_fingerprint: stable_bytes_hash(format!("synthetic-{key_type:?}").as_bytes()),
        columns: vec![
            ColumnSchema {
                name: "k".into(),
                data_type: key_type,
                nullable: false,
            },
            ColumnSchema {
                name: "v".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["k".into()],
    };
    let output = if weight == 0 {
        DeltaBatch::default()
    } else {
        DeltaBatch::from_records([DeltaRecord::new(
            DeltaKey::from_json(key_value),
            DeltaValue::from_json(json!({"v":17})),
            weight,
        )])
    };
    let payload = json!({"schema_version":1,"output_schema":schema,"published_output":output});
    let payload = velorix_core::arrow_state::to_state(&payload).unwrap();
    RuntimeCheckpoint {
        identity: StandingProgramIdentity {
            tenant_id: "synthetic_tenant".into(),
            program_id: "synthetic_program".into(),
            view_ids: vec!["synthetic_output".into()],
            sql_hash: stable_bytes_hash(b"synthetic-plan"),
            input_catalog_hash: stable_bytes_hash(b"synthetic-catalog"),
            output_schema_hash: stable_bytes_hash(b"synthetic-schema"),
            planner_identity: "velorix-logical-view-planner-v1".into(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: "velorix-runtime".into(),
                version: "test".into(),
            }],
            runtime_capabilities: vec!["materialized-view-runtime".into()],
            runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
            checkpoint_codec_identity: "velorix-standing-program-checkpoint-v1".into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        },
        logical_epoch: 1,
        input_frontiers: vec![RelationFrontier {
            relation_id: "synthetic_input".into(),
            relation_version: "synthetic-v1".into(),
            stream_id: "synthetic_stream".into(),
            partition_id: 0,
            committed_offset_exclusive: 1,
        }],
        input_event_time_frontiers: Vec::new(),
        output_frontiers: vec![ViewFrontier {
            view_id: "synthetic_output".into(),
            committed_epoch: 1,
        }],
        checkpoint_codec_identity: "velorix-standing-program-checkpoint-v1".into(),
        state_root: DurableStateRoot {
            object_key: "synthetic-state".into(),
            content_hash: stable_bytes_hash(payload.as_bytes()),
        },
        state_payload: Some(RuntimeCheckpointStatePayload {
            codec_identity: "velorix-standing-program-checkpoint-v1".into(),
            payload,
        }),
        output_manifest_refs: Vec::new(),
        owner_epoch: None,
        input_coverage: None,
        causal_cut: None,
    }
}

fn publication_key(checkpoint: &RuntimeCheckpoint) -> ObjectKey {
    ObjectKey::standing_runtime_checkpoint(
        &checkpoint.identity.tenant_id,
        &checkpoint.identity.program_id,
        "synthetic_output",
        checkpoint.logical_epoch,
        &checkpoint.state_root.content_hash,
    )
    .unwrap()
}

async fn publication_state(store: Arc<dyn ObjectStore>, meta: Arc<InMemoryMetaStore>) -> ApiState {
    let authority = validate_operator_authority(
        ObjectStoreAuthorityRef {
            store_id: "synthetic_store".into(),
            namespace: "synthetic_namespace".into(),
        },
        store,
        "memory",
        "synthetic-publication",
    )
    .await
    .unwrap();
    let wrapped_meta: Arc<dyn MetaStore> =
        Arc::new(tests::DurableCapabilityMetaStore::from_arc(meta.clone()));
    let state = ApiState::from_validated_authority_with_ingest_admission_startup(
        authority,
        "synthetic-owner",
        false,
    )
    .await
    .unwrap()
    .with_view_bootstrap_meta_store(meta.clone())
    .with_meta_store(wrapped_meta.clone())
    .with_authoritative_relation_ingest(
        "synthetic-owner",
        "synthetic_namespace",
        "synthetic_store",
        "memory",
        "synthetic-publication",
        30_000,
    )
    .unwrap();
    tests::with_initialized_active_view_meta_store(state, wrapped_meta).await
}

fn publication_schema(checkpoint: &RuntimeCheckpoint) -> RelationSchema {
    let payload: Value =
        velorix_core::arrow_state::from_state(&checkpoint.state_payload.as_ref().unwrap().payload)
            .unwrap();
    serde_json::from_value(payload["output_schema"].clone()).unwrap()
}

#[tokio::test]
async fn publication_checkpoint_future_has_bounded_inline_size() {
    let checkpoint = publication_checkpoint(SqlDataType::Int32, json!(7), 1);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let state = publication_state(store, Arc::new(InMemoryMetaStore::default())).await;
    let future = persist_standing_runtime_checkpoint(
        &state,
        "synthetic_output",
        &checkpoint,
        &[],
        StandingRuntimeCheckpointPersistContext::new(None, Vec::new(), None),
        None,
    );
    let bytes = std::mem::size_of_val(&future);
    eprintln!("checkpoint publication inline future: {bytes} bytes");
    // This future is embedded in ingest and recovery; reserve under 1% of a 2 MiB stack.
    assert!(
        bytes <= 19 * 1024,
        "checkpoint publication future uses {bytes} bytes"
    );
}

#[test]
fn publication_scalar_key_matrix_preserves_native_ipc_including_empty_snapshots() {
    for (key_type, value) in [
        (SqlDataType::Int8, json!(-128)),
        (SqlDataType::Int16, json!(-32768)),
        (SqlDataType::Int32, json!(i32::MIN)),
        (SqlDataType::Int64, json!(i64::MIN)),
        (SqlDataType::UInt8, json!(u8::MAX)),
        (SqlDataType::UInt16, json!(u16::MAX)),
        (SqlDataType::UInt32, json!(u32::MAX)),
        (SqlDataType::UInt64, json!(u64::MAX)),
        (SqlDataType::Float32, json!(1.25)),
        (
            SqlDataType::Float32,
            json!(f32::from_bits(0x3dcccccd) as f64),
        ),
        (SqlDataType::Float64, json!(1.25)),
        (SqlDataType::Bool, json!(true)),
        (SqlDataType::Utf8, json!("synthetic-key")),
        (SqlDataType::Char { length: Some(1) }, json!("x")),
        (
            SqlDataType::Uuid,
            json!("00000000-0000-0000-0000-000000000001"),
        ),
        (SqlDataType::Binary { length: 2 }, json!("0x0102")),
        (SqlDataType::Varbinary, json!("0x0102")),
        (SqlDataType::Date, json!(1)),
        (SqlDataType::Time, json!(42)),
        (SqlDataType::Timestamp { timezone: None }, json!(42)),
        (
            SqlDataType::Timestamp {
                timezone: Some("UTC".into()),
            },
            json!(42),
        ),
        (
            SqlDataType::Decimal {
                precision: 10,
                scale: 2,
            },
            json!("1.25"),
        ),
        (SqlDataType::Json, json!({"synthetic":7})),
        (SqlDataType::Json, json!("synthetic-key")),
    ] {
        for weight in [0, 1] {
            let checkpoint = publication_checkpoint(key_type.clone(), value.clone(), weight);
            let schema = publication_schema(&checkpoint);
            let encoded_schema =
                velorix_runtime::materialized_view_runtime::materialized_canonical_output_batch(
                    &schema,
                    &DeltaBatch::default(),
                )
                .unwrap()
                .schema();
            assert_eq!(
                arrow_schema_from_incremental_relation_schema(&schema).unwrap(),
                encoded_schema,
                "{key_type:?}"
            );
            let key = publication_key(&checkpoint);
            let publication = pages::checkpoint_publication(&checkpoint, "synthetic_output", &key)
                .unwrap_or_else(|error| panic!("{key_type:?}: {}", error.message))
                .unwrap();
            assert_eq!(publication.manifest_record.output_encoding, pages::CODEC);
            assert_eq!(
                publication.manifest_record.output_row_count,
                weight as usize
            );
            pages::validate_checkpoint_binding(&publication.manifest_record, &checkpoint).unwrap();
            for (key, page) in &publication.page_records {
                let bytes = pages::encode_page(page).unwrap();
                let restored = pages::decode_page(&bytes, pages::CODEC).unwrap_or_else(|error| {
                    panic!("{key_type:?}, weight {weight}: {}", error.message)
                });
                pages::validate_page(key, &restored).unwrap();
                assert_eq!(
                    pages::validate_page_binding(&publication.manifest_record, &restored).unwrap(),
                    pages::validate_page_binding(&publication.manifest_record, page).unwrap(),
                );
            }
        }
    }
}

#[test]
fn publication_rejects_invalid_typed_keys_and_negative_bags() {
    for (key_type, key) in [
        (SqlDataType::Int32, json!(i64::MAX)),
        (SqlDataType::UInt32, json!(-1)),
        (SqlDataType::Float32, json!(f64::MAX)),
        (SqlDataType::Binary { length: 2 }, json!("0x01")),
        (SqlDataType::Varbinary, json!("0xzz")),
        (SqlDataType::Int64, Value::Null),
    ] {
        for weight in [1, 8192 * 512 + 1] {
            let checkpoint = publication_checkpoint(key_type.clone(), key.clone(), weight);
            assert!(pages::checkpoint_publication(
                &checkpoint,
                "synthetic_output",
                &publication_key(&checkpoint)
            )
            .is_err());
        }
    }
    let checkpoint = publication_checkpoint(SqlDataType::Int64, json!(1), -1);
    assert!(pages::checkpoint_publication(
        &checkpoint,
        "synthetic_output",
        &publication_key(&checkpoint)
    )
    .is_err());
}

#[test]
fn publication_page_capacity_boundary_retains_eligible_index() {
    for count in [8192 * 8192 - 1, 8192 * 8192] {
        let checkpoint = publication_checkpoint(SqlDataType::Int64, json!(1), count);
        let publication = pages::checkpoint_publication(
            &checkpoint,
            "synthetic_output",
            &publication_key(&checkpoint),
        )
        .unwrap()
        .unwrap();
        assert_eq!(publication.manifest_record.output_row_count, count as usize);
        assert_eq!(publication.page_records.len(), 8192);
        pages::validate_checkpoint_binding(&publication.manifest_record, &checkpoint).unwrap();
    }
}

#[tokio::test]
async fn publication_above_page_capacity_preserves_bag_checkpoint_pointer_and_bounded_pages() {
    let meta = Arc::new(InMemoryMetaStore::default());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let state = publication_state(store.clone(), meta.clone()).await;
    let checkpoint = publication_checkpoint(SqlDataType::Int64, json!(1), 8192 * 8192 + 1);
    assert!(pages::checkpoint_publication(
        &checkpoint,
        "synthetic_output",
        &publication_key(&checkpoint)
    )
    .unwrap()
    .is_none());
    let owner = state
        .acquire_standing_runtime_owner(&checkpoint.identity, "synthetic_output")
        .await
        .unwrap()
        .unwrap();
    persist_standing_runtime_checkpoint(
        &state,
        "synthetic_output",
        &checkpoint,
        &[],
        StandingRuntimeCheckpointPersistContext::new(None, Vec::new(), Some(owner)),
        None,
    )
    .await
    .unwrap();
    let pointer = meta
        .read_standing_runtime_checkpoint(
            "synthetic_tenant",
            "synthetic_program",
            "synthetic_output",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        pointer.checkpoint_key,
        publication_key(&checkpoint).as_str()
    );
    assert!(pointer.output_manifest_refs.is_empty());
    let restarted = publication_state(store, meta).await;
    let restored = read_latest_standing_runtime_checkpoint(
        &restarted,
        &checkpoint.identity,
        "synthetic_output",
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(restored.checkpoint.state_payload, checkpoint.state_payload);
    let schema = publication_schema(&restored.checkpoint);
    let output: DeltaBatch = serde_json::from_value(
        standing_runtime_checkpoint_published_output(&restored.checkpoint).unwrap(),
    )
    .unwrap();
    assert_eq!(output.records().len(), 1);
    assert_eq!(output.records()[0].weight, 8192 * 8192 + 1);
    let scoped = ScopedViewId {
        tenant_id: "synthetic_tenant".into(),
        program_id: "synthetic_program".into(),
        view_id: "synthetic_output".into(),
    };
    let first = velorix_runtime::materialized_view_runtime::materialized_delta_to_page(
        &schema,
        &output,
        scoped.clone(),
        1,
        SnapshotPageRequest {
            max_rows: Some(3),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    assert_eq!(first.batches[0].num_rows(), 3);
    let second = velorix_runtime::materialized_view_runtime::materialized_delta_to_page(
        &schema,
        &output,
        scoped.clone(),
        1,
        SnapshotPageRequest {
            max_rows: Some(3),
            page_token: first.next_page_token.clone(),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    assert_eq!(second.batches[0].num_rows(), 3);
    assert_ne!(first.next_page_token, second.next_page_token);
    assert!(
        velorix_runtime::materialized_view_runtime::materialized_delta_to_page(
            &schema,
            &output,
            scoped,
            2,
            SnapshotPageRequest {
                max_rows: Some(3),
                page_token: first.next_page_token,
                ..Default::default()
            },
            None,
        )
        .is_err()
    );
    let error = super::super::query_serving::legacy_materialized_page(
        &restarted,
        "synthetic_output",
        &checkpoint.identity,
        "synthetic_output",
        &schema,
        SnapshotPageRequest {
            max_rows: Some(3),
            ..Default::default()
        },
        false,
        QueryPolicy {
            memory_limit_bytes: Some(1024),
            ..Default::default()
        },
        0,
        0,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn publication_duplicate_and_orphan_reuse_original_descriptor_bytes() {
    for published in [false, true] {
        let meta = Arc::new(InMemoryMetaStore::default());
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let state = publication_state(store.clone(), meta.clone()).await;
        let checkpoint = publication_checkpoint(SqlDataType::Int32, json!(7), 1);
        let owner = state
            .acquire_standing_runtime_owner(&checkpoint.identity, "synthetic_output")
            .await
            .unwrap()
            .unwrap();
        let (state_key, payload) =
            standing_runtime_state_payload_record_for_checkpoint(&checkpoint, "synthetic_output")
                .unwrap();
        persist_standing_runtime_state_payload(&state, &state_key, &payload)
            .await
            .unwrap();
        // This is the base-version publication: durable state, no native manifest ref.
        let record = StandingRuntimeCheckpointRecord {
            demand_materialization: None,
            published_input_bootstrap: None,
            schema_version: 1,
            record_kind: "standing_runtime_checkpoint_v1".into(),
            view_id: "synthetic_output".into(),
            checkpoint_key: publication_key(&checkpoint).as_str().into(),
            previous_checkpoint: None,
            checkpoint: standing_runtime_checkpoint_with_durable_publication_refs(
                &checkpoint,
                None,
                &[],
                &state_key,
            ),
            replay_checkpoints: Vec::new(),
            output_event_time_watermarks: Vec::new(),
            delta_checkpoint: None,
            inline_output_manifest: None,
            inline_output_deltas: None,
            inline_output_pages: None,
            manifest_hash: String::new(),
        };
        let original =
            checkpoint_record::encode(&record, checkpoint_record::MAX_ENCODED_RECORD_BYTES)
                .unwrap();
        let path = Path::from(record.checkpoint_key.clone());
        store
            .put_opts(&path, original.clone().into(), PutMode::Create.into())
            .await
            .unwrap();
        if published {
            publish_standing_runtime_checkpoint_pointer(
                &state,
                None,
                standing_runtime_checkpoint_pointer_from_record(&record),
                Some(owner.clone()),
                None,
            )
            .await
            .unwrap();
        }
        persist_standing_runtime_checkpoint(
            &state,
            "synthetic_output",
            &checkpoint,
            &[],
            StandingRuntimeCheckpointPersistContext::new(None, Vec::new(), Some(owner.clone())),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            store
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            original.as_slice()
        );
        let pointer = meta
            .read_standing_runtime_checkpoint(
                "synthetic_tenant",
                "synthetic_program",
                "synthetic_output",
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pointer.manifest_hash, stable_bytes_hash(&original));
        assert!(pointer.output_manifest_refs.is_empty());
        let restored = read_latest_standing_runtime_checkpoint(
            &state,
            &checkpoint.identity,
            "synthetic_output",
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(restored.checkpoint.state_payload, checkpoint.state_payload);
        let mut conflict = checkpoint.clone();
        conflict.owner_epoch = Some(9);
        let error = persist_standing_runtime_checkpoint(
            &state,
            "synthetic_output",
            &conflict,
            &[],
            StandingRuntimeCheckpointPersistContext::new(None, Vec::new(), Some(owner)),
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(error.status, StatusCode::CONFLICT);
        assert_eq!(
            store
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            original.as_slice()
        );
        assert_eq!(
            meta.read_standing_runtime_checkpoint(
                "synthetic_tenant",
                "synthetic_program",
                "synthetic_output"
            )
            .await
            .unwrap()
            .unwrap(),
            pointer
        );
    }
}

fn publication_catalog(
    logical_type: VelorixLogicalTypeV1,
    physical_type: ArrowPhysicalTypeV1,
) -> VelorixRelationCatalogV1 {
    use velorix_core::relation::CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID;
    VelorixRelationCatalogV1::from_relation_schema(
        VelorixRelationSchemaV1 {
            relation_id: "synthetic_input".into(),
            relation_name: "synthetic_input".into(),
            relation_version: "synthetic-v1".into(),
            columns: vec![
                RelationColumnV1 {
                    column_id: "k".into(),
                    name: "k".into(),
                    logical_type,
                    physical_arrow_type: physical_type,
                    nullable: false,
                    ordinal: 0,
                    semantic_role: RelationSemanticRoleV1::PrimaryKey,
                },
                RelationColumnV1 {
                    column_id: "v".into(),
                    name: "v".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 1,
                    semantic_role: RelationSemanticRoleV1::Value,
                },
                RelationColumnV1 {
                    column_id: "weight".into(),
                    name: "weight".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 2,
                    semantic_role: RelationSemanticRoleV1::Weight,
                },
            ],
            primary_key_column_ids: vec!["k".into()],
            weight_column_id: "weight".into(),
            allowed_operations: vec![
                RelationOperationV1::Insert,
                RelationOperationV1::Update,
                RelationOperationV1::Delete,
            ],
            event_time_column_id: None,
        },
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap()
}

#[test]
fn publication_admission_rejects_nested_keys_and_keeps_value_type_rules() {
    let catalog = publication_catalog(
        VelorixLogicalTypeV1::Array {
            element_type: Box::new(VelorixLogicalTypeV1::Int64),
        },
        ArrowPhysicalTypeV1::List {
            element_type: Box::new(ArrowPhysicalTypeV1::Int64),
        },
    );
    let error = validate_supported_filter_project_sql("select k,v from synthetic_input", &catalog)
        .unwrap_err();
    assert!(error.to_string().contains("primary key type"));
    let mut schema = publication_catalog(VelorixLogicalTypeV1::Int32, ArrowPhysicalTypeV1::Int32)
        .relation_schema;
    schema.columns[1].logical_type = VelorixLogicalTypeV1::Int32;
    schema.columns[1].physical_arrow_type = ArrowPhysicalTypeV1::Int32;
    let catalog = VelorixRelationCatalogV1::from_relation_schema(
        schema,
        velorix_core::relation::CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap();
    assert!(
        validate_supported_filter_project_sql("select k,v from synthetic_input", &catalog).is_err()
    );
}

#[tokio::test]
async fn publication_primitive_keys_admit_ingest_publish_and_restore() {
    for (logical, physical, value) in [
        (
            VelorixLogicalTypeV1::Int32,
            ArrowPhysicalTypeV1::Int32,
            json!(-7),
        ),
        (
            VelorixLogicalTypeV1::UInt32,
            ArrowPhysicalTypeV1::UInt32,
            json!(u32::MAX),
        ),
        (
            VelorixLogicalTypeV1::Float32,
            ArrowPhysicalTypeV1::Float32,
            json!(1.25),
        ),
        (
            VelorixLogicalTypeV1::Timestamp {
                timezone: Some("UTC".into()),
            },
            ArrowPhysicalTypeV1::TimestampNanosecond {
                timezone: Some("UTC".into()),
            },
            json!(42),
        ),
    ] {
        let timezone_key = matches!(
            &logical,
            VelorixLogicalTypeV1::Timestamp { timezone: Some(_) }
        );
        let meta = Arc::new(InMemoryMetaStore::default());
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let state = publication_state(store.clone(), meta.clone()).await;
        let router = app(state.clone());
        let catalog = publication_catalog(logical, physical);
        let registered = call_json(
            &router,
            Method::POST,
            "/v1/relations",
            public_relation_registration(&catalog),
        )
        .await;
        assert_eq!(registered.0, StatusCode::CREATED, "{}", registered.1);
        // The filter leaves the seeded business row out of the initial output
        // while retaining a real source frontier for bootstrap recovery.
        let seeded = call_json(&router, Method::POST, "/v1/relations/ingest", json!({"batches":[{
            "relation_id":"synthetic_input","relation_version":"synthetic-v1","stream_id":"synthetic_stream",
            "partition_id":0,"start_offset_inclusive":0,"rows":[{"k":value,"v":0}]
        }]})).await;
        assert_eq!(seeded.0, StatusCode::CREATED, "{}", seeded.1);
        let created = call_json(&router, Method::POST, "/v1/views", json!({
            "view_id":"synthetic_output", "sql":"select k,v from synthetic_input where v > 0",
            "input_relation_id":"synthetic_input", "input_relation_version":"synthetic-v1", "response_formats":["json"]
        })).await;
        if timezone_key {
            // Native IPC preserves UTC; SQL admission still rejects timezone-bearing inputs.
            assert_eq!(created.0, StatusCode::BAD_REQUEST, "{}", created.1);
            let error = created.1["error"].as_str().unwrap();
            assert!(error.contains("spec.input_relations.synthetic_input.k"));
            assert!(error.contains("timezone-bearing timestamps are not supported yet"));
            assert!(error.contains("timezone=UTC"));
            assert!(tests::list_test_active_views(&state)
                .await
                .unwrap()
                .is_empty());
            assert!(meta
                .read_view_bootstrap("default", "synthetic_output", "synthetic_output")
                .await
                .unwrap()
                .is_none());
            assert!(meta
                .read_standing_runtime_checkpoint("default", "synthetic_output", "synthetic_output")
                .await
                .unwrap()
                .is_none());
            let checkpoint_prefix = Path::from(
                "v1/standing-runtime-checkpoints/default/synthetic_output/synthetic_output/epochs",
            );
            assert!(store
                .list(Some(&checkpoint_prefix))
                .try_next()
                .await
                .unwrap()
                .is_none());
            continue;
        }
        assert_eq!(created.0, StatusCode::CREATED, "{}", created.1);
        let activated = call_json(
            &router,
            Method::POST,
            "/v1/views/synthetic_output/backfill",
            json!({}),
        )
        .await;
        assert_eq!(activated.0, StatusCode::OK, "{}", activated.1);
        let initial = call_json(
            &router,
            Method::POST,
            "/v1/views/synthetic_output/query",
            json!({"sql":"select * from synthetic_output"}),
        )
        .await;
        assert_eq!(initial.0, StatusCode::OK, "{}", initial.1);
        assert_eq!(initial.1["rows"], json!([]));
        let ingested = call_json(&router, Method::POST, "/v1/relations/ingest", json!({"batches":[{
            "relation_id":"synthetic_input","relation_version":"synthetic-v1","stream_id":"synthetic_stream",
            "partition_id":0,"start_offset_inclusive":1,"rows":[{"k":value,"v":17},{"operation":"update","before":{"k":value,"v":17},"after":{"k":value,"v":18}}]
        }]})).await;
        assert_eq!(ingested.0, StatusCode::CREATED, "{}", ingested.1);
        let rows = call_json(
            &router,
            Method::POST,
            "/v1/views/synthetic_output/query",
            json!({"sql":"select * from synthetic_output"}),
        )
        .await;
        assert_eq!(rows.0, StatusCode::OK, "{}", rows.1);
        assert_eq!(rows.1["rows"], json!([{"k":value,"v":18}]));
        let restarted = publication_state(store, meta).await;
        restarted
            .restore_standing_program_runtimes_from_active_views()
            .await
            .unwrap();
        let rows = call_json(
            &app(restarted),
            Method::POST,
            "/v1/views/synthetic_output/query",
            json!({"sql":"select * from synthetic_output"}),
        )
        .await;
        assert_eq!(rows.0, StatusCode::OK, "{}", rows.1);
        assert_eq!(rows.1["rows"], json!([{"k":value,"v":18}]));
    }
}

#[tokio::test]
async fn publication_descriptor_collector_bounds_actual_bytes_with_understated_metadata() {
    let store = InMemory::new();
    let path = Path::from("synthetic-descriptor");
    store
        .put_opts(
            &path,
            bytes::Bytes::from_static(b"1234").into(),
            PutMode::Create.into(),
        )
        .await
        .unwrap();
    let mut result = store.get(&path).await.unwrap();
    result.meta.size = 0;
    let error = collect_object_bytes_bounded(result, Some(3))
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    let result = store.get(&path).await.unwrap();
    assert_eq!(
        collect_object_bytes_bounded(result, Some(4)).await.unwrap(),
        b"1234"
    );
}

#[tokio::test]
#[ignore = "1M-group scale verification"]
async fn panel_5m_1m_distinct_groups_chunked_v3_pages_end_to_end() {
    use object_store::local::LocalFileSystem;
    use std::time::Instant;

    const SEC: i64 = 1_000_000_000;
    const PANELS: usize = 100_000;
    const TICKS: usize = 10;
    const BATCH_SIZE: usize = 20_000;
    const BATCHES_PER_TICK: usize = PANELS / BATCH_SIZE;
    const TOTAL_ROWS: usize = PANELS * TICKS;
    const EXPECTED_SUM: i64 = 250_500_000;

    let tmp = tempfile::tempdir().unwrap();
    let store_dir = tmp.path().join("store");
    let cache_dir = tmp.path().join("foyer-v1");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::create_dir_all(&cache_dir).unwrap();

    let store: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&store_dir).unwrap());
    let meta: Arc<dyn MetaStore> =
        Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let cache = materialized_read_cache::MaterializedReadCache::open(
        materialized_read_cache::MaterializedReadCacheConfig {
            directory: cache_dir,
            memory_bytes: 32 * 1024 * 1024,
            disk_bytes: 2 * 1024 * 1024 * 1024,
        },
    )
    .await
    .unwrap();
    let state = test_authoritative_api_state_with_store(store, "scale-panel5m-owner", meta)
        .await
        .with_materialized_read_cache(Arc::new(cache))
        .with_request_limits(16 * 1024 * 1024, 20_000)
        .with_standing_runtime_budget_limits(2_000_000, 512 * 1024 * 1024)
        .with_standing_runtime_hot_state_bytes(4 * 1024 * 1024)
        .unwrap()
        .with_standing_runtime_work_byte_limits(512 * 1024 * 1024, 1024 * 1024 * 1024)
        .unwrap();
    let router = app(state);

    let (st_r, body_r) = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        json!({
            "catalog": {
                "relation_schema": {
                    "relation_id": "load_1m_v4",
                    "relation_name": "load_1m_v4",
                    "relation_version": "v1",
                    "columns": [
                        {"column_id": "device_id", "name": "device_id", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 0},
                        {"column_id": "edge_id", "name": "edge_id", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 1},
                        {"column_id": "timestamp_ns", "name": "timestamp_ns", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 2},
                        {"column_id": "val", "name": "val", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 3}
                    ],
                    "primary_key_column_ids": ["device_id", "timestamp_ns"],
                    "allowed_operations": ["insert"],
                    "event_time_column_id": "timestamp_ns"
                },
                "adapter_id": "incremental-adapter-generic-v1"
            }
        }),
    )
    .await;
    assert!(
        st_r == StatusCode::OK || st_r == StatusCode::CREATED,
        "relation failed: {st_r} {body_r}"
    );

    let t_ingest = Instant::now();
    let mut offset = 0usize;
    let mut max_observed_ts = 0_i64;
    let mut current_wm = 0_i64;
    for t in 0..TICKS {
        let base_ts = (t as i64) * 300 * SEC + 60 * SEC;
        for b in 0..BATCHES_PER_TICK {
            let lo = b * BATCH_SIZE;
            let hi = lo + BATCH_SIZE;
            let rows: Vec<Value> = (lo..hi)
                .map(|i| {
                    json!({
                        "device_id": format!("DEV{i:06}"),
                        "edge_id": format!("edge-{}", i % 16),
                        "timestamp_ns": base_ts + ((i % 120) as i64) * SEC,
                        "val": ((i + t * 7) % 500) + 1
                    })
                })
                .collect();
            let ts_max = base_ts + 119 * SEC;
            max_observed_ts = max_observed_ts.max(ts_max);
            let wm = if b == BATCHES_PER_TICK - 1 {
                let w = if t == TICKS - 1 {
                    4000 * SEC
                } else {
                    ((t + 1) as i64) * 300 * SEC + 10 * SEC
                };
                current_wm = w;
                w
            } else {
                current_wm
            };
            let (st_i, body_i) = call_json(
                &router,
                Method::POST,
                "/v1/relations/load_1m_v4/ingest",
                json!({
                    "relation_id": "load_1m_v4",
                    "relation_version": "v1",
                    "stream_id": "load_1m_v4-s0",
                    "partition_id": 0,
                    "start_offset_inclusive": offset,
                    "event_time_watermark": {
                        "event_time_column_id": "timestamp_ns",
                        "max_observed_event_time_ns": max_observed_ts.max(wm),
                        "watermark_ns": wm
                    },
                    "rows": rows
                }),
            )
            .await;
            assert!(
                st_i == StatusCode::OK || st_i == StatusCode::CREATED,
                "ingest failed at offset {offset}: {st_i} {body_i}"
            );
            offset += BATCH_SIZE;
        }
    }
    println!(
        "INGEST 1,000,000 rows done in {:.2}s",
        t_ingest.elapsed().as_secs_f64()
    );

    let sql = "SELECT device_id, edge_id, window_start, window_end, \
               COUNT(*) AS cnt, SUM(val) AS total, MIN(val) AS min_v, MAX(val) AS max_v \
               FROM TUMBLE(load_1m_v4, timestamp_ns, INTERVAL '300 seconds') \
               GROUP BY device_id, edge_id, window_start, window_end";
    let (st_v, body_v) = call_json(
        &router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id": "v_panel_5m",
            "input_relation_id": "load_1m_v4",
            "input_relation_version": "v1",
            "sql": sql,
            "response_formats": ["json"]
        }),
    )
    .await;
    assert!(
        st_v == StatusCode::OK || st_v == StatusCode::CREATED,
        "view create failed: {st_v} {body_v}"
    );

    let t_bf = Instant::now();
    let mut calls = 0usize;
    loop {
        calls += 1;
        let t_step = Instant::now();
        let (st_b, body_b) = call_json(
            &router,
            Method::POST,
            "/v1/views/v_panel_5m/backfill",
            json!({
                "budget": {
                    "batch_limit": 5,
                    "max_rows": 100_000,
                    "max_bytes": 67_108_864,
                    "max_duration_ms": 180_000
                }
            }),
        )
        .await;
        assert!(
            st_b == StatusCode::OK || st_b == StatusCode::CREATED || st_b == StatusCode::ACCEPTED,
            "backfill #{calls} failed: {st_b} {body_b}"
        );
        let mat = body_b.get("materialization");
        let proc_rows = mat
            .and_then(|m| m.get("processed_rows"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let rem_rows = mat
            .and_then(|m| m.get("remaining_rows"))
            .and_then(Value::as_u64);
        let complete = mat
            .and_then(|m| m.get("complete"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let status = mat
            .and_then(|m| m.get("status"))
            .and_then(Value::as_str)
            .unwrap_or("");
        println!(
            "  BF#{calls}: HTTP {} status={status} proc={proc_rows} rem={rem_rows:?} complete={complete} ({:.2}s)",
            st_b.as_u16(),
            t_step.elapsed().as_secs_f64()
        );
        if complete
            || rem_rows == Some(0)
            || body_b.get("remaining_batches").and_then(Value::as_u64) == Some(0)
            || (st_b == StatusCode::OK
                && body_b.get("outcome").and_then(Value::as_str) == Some("up_to_date"))
        {
            break;
        }
        assert!(calls < 30, "backfill exceeded 30 steps: last={body_b}");
    }
    let bf_s = t_bf.elapsed().as_secs_f64();
    println!("BACKFILL completed in {bf_s:.2}s ({calls} steps)");

    let t_q = Instant::now();
    let (st_p, first_page) = call_json(
        &router,
        Method::POST,
        "/v1/views/v_panel_5m/query",
        json!({"response_format": "json", "max_rows": 10_000}),
    )
    .await;
    let first_ms = t_q.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(
        st_p,
        StatusCode::OK,
        "query page 1 failed: {st_p} {first_page}"
    );
    let epoch = first_page
        .get("logical_epoch")
        .or_else(|| first_page.get("committed_epoch"))
        .or_else(|| first_page.get("epoch"))
        .cloned();
    let mut token = first_page
        .get("next_page_token")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let mut pages = 1usize;
    let mut row_count = 0usize;
    let mut got_cnt = 0_i64;
    let mut got_sum = 0_i64;
    let mut mismatches = 0usize;
    let mut check_rows = |rows: &[Value]| {
        for r in rows {
            row_count += 1;
            let c = r["cnt"].as_i64().unwrap();
            let s = r["total"].as_i64().unwrap();
            got_cnt += c;
            got_sum += s;
            let i: usize = r["device_id"].as_str().unwrap()[3..].parse().unwrap();
            let t = (r["window_start"].as_i64().unwrap() / (300 * SEC)) as usize;
            let exp_v = (((i + t * 7) % 500) + 1) as i64;
            if c != 1
                || s != exp_v
                || r["min_v"].as_i64() != Some(exp_v)
                || r["max_v"].as_i64() != Some(exp_v)
            {
                mismatches += 1;
            }
        }
    };
    check_rows(first_page["rows"].as_array().unwrap());
    while let Some(tok) = token {
        let mut req = json!({"response_format": "json", "page_token": tok, "max_rows": 10_000});
        if let Some(ep) = &epoch {
            req["epoch"] = ep.clone();
        }
        let (st_n, page_body) =
            call_json(&router, Method::POST, "/v1/views/v_panel_5m/query", req).await;
        assert_eq!(
            st_n,
            StatusCode::OK,
            "query page {} failed: {st_n} {page_body}",
            pages + 1
        );
        check_rows(page_body["rows"].as_array().unwrap());
        pages += 1;
        token = page_body
            .get("next_page_token")
            .and_then(Value::as_str)
            .map(str::to_owned);
    }
    let cold_total_ms = t_q.elapsed().as_secs_f64() * 1000.0;

    let t_wp = Instant::now();
    let (st_wp, _) = call_json(
        &router,
        Method::POST,
        "/v1/views/v_panel_5m/query",
        json!({"response_format": "json", "max_rows": 10_000}),
    )
    .await;
    let warm_post_ms = t_wp.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(st_wp, StatusCode::OK);

    let t_wg = Instant::now();
    let resp_wg = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method(Method::GET)
                .uri("/v1/views/v_panel_5m/query?max_rows=10000")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let st_wg = resp_wg.status();
    let _ = axum::body::to_bytes(resp_wg.into_body(), 16 * 1024 * 1024)
        .await
        .unwrap();
    let warm_get_ms = t_wg.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(st_wg, StatusCode::OK);

    fn walk_files(dir: &std::path::Path, out: &mut Vec<(String, u64)>) {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk_files(&p, out);
                } else if let Ok(meta) = p.metadata() {
                    out.push((p.to_string_lossy().into_owned(), meta.len()));
                }
            }
        }
    }
    let mut files = Vec::new();
    walk_files(&store_dir, &mut files);
    let output_pages: Vec<_> = files
        .iter()
        .filter(|(p, _)| p.ends_with(".output-page.arrow"))
        .collect();
    let final_epoch_pages = output_pages
        .iter()
        .filter(|(p, _)| {
            p.contains("epochs/00000000000000000010/") || p.contains("epochs/00000000000000000011/")
        })
        .count();
    let mut state_payloads: Vec<_> = files
        .iter()
        .filter(|(p, _)| p.ends_with(".state-payload.arrow"))
        .collect();
    state_payloads.sort_by(|a, b| a.0.cmp(&b.0));
    let last_state_bytes = state_payloads.last().map(|(_, s)| *s).unwrap_or(0);
    let cold_chunks = files
        .iter()
        .filter(|(p, _)| {
            p.ends_with(".arrow") && p.contains("cold") || p.contains("event-time-state")
        })
        .count();
    println!(
        "[PASS] panel_5m: rows={row_count} pages={pages} cnt={got_cnt} sum={got_sum} mismatches={mismatches} \
         bf={bf_s:.2}s cold_first={first_ms:.1}ms cold_total={cold_total_ms:.1}ms \
         warm_post={warm_post_ms:.1}ms warm_get={warm_get_ms:.1}ms \
         total_output_pages={} final_epoch_pages={final_epoch_pages} \
         last_state_payload_bytes={last_state_bytes} cold_chunks={cold_chunks}",
        output_pages.len()
    );
    assert_eq!(row_count, TOTAL_ROWS);
    assert_eq!(got_cnt, TOTAL_ROWS as i64);
    assert_eq!(got_sum, EXPECTED_SUM);
    assert_eq!(mismatches, 0);
    assert!(
        output_pages.len() >= 100,
        "expected >=100 output pages, got {}",
        output_pages.len()
    );
}

fn cow_bag_checkpoint(
    view_id: &str,
    schema: &RelationSchema,
    logical_epoch: u64,
    salt: &str,
) -> (RuntimeCheckpoint, ObjectKey) {
    let mut checkpoint = test_runtime_checkpoint(Vec::new());
    checkpoint.identity.view_ids = vec![view_id.into()];
    checkpoint.logical_epoch = logical_epoch;
    let payload = json!({
        "runtime_kind": "native_dag_v1",
        "output_schema": schema,
        "salt": salt,
    });
    let payload = velorix_core::arrow_state::to_state(&payload).unwrap();
    checkpoint.state_root.content_hash = stable_bytes_hash(payload.as_bytes());
    checkpoint.state_payload.as_mut().unwrap().payload = payload;
    let key = ObjectKey::standing_runtime_checkpoint(
        &checkpoint.identity.tenant_id,
        &checkpoint.identity.program_id,
        view_id,
        checkpoint.logical_epoch,
        &checkpoint.state_root.content_hash,
    )
    .unwrap();
    (checkpoint, key)
}

fn cow_test_schema(view_id: &str) -> RelationSchema {
    RelationSchema {
        relation_id: view_id.into(),
        relation_name: view_id.into(),
        relation_version: "v1".into(),
        schema_fingerprint: stable_bytes_hash(format!("cow-schema-{view_id}").as_bytes()),
        columns: vec![
            ColumnSchema {
                name: "k".into(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "v".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["k".into()],
    }
}

fn cow_keyed_row(idx: usize, val: i64) -> DeltaRecord {
    let k = format!("k{idx:06}");
    DeltaRecord::new(
        DeltaKey::from_json(json!({"k": k})),
        DeltaValue::from_json(json!({"v": val})),
        1,
    )
}

#[test]
fn general_codec_v4_activates_above_1024_and_roundtrips() {
    let (checkpoint, schema, key) = page_fixture();
    // 513 keyed rows stay on GENERAL_CODEC (512 rows/page -> 2 pages).
    let small = DeltaBatch::from_records(
        (0..513).map(|i| float_row(&format!("k{i:05}"), json!(i as f64), 1)),
    );
    let pub_v3 = pages::publication(&checkpoint, &schema.relation_id, &key, small).unwrap();
    assert_eq!(pub_v3.manifest_record.output_encoding, pages::CODEC);
    assert_eq!(pub_v3.page_records.len(), 2);
    assert_eq!(pub_v3.page_records[0].1.row_count, 512);
    assert_eq!(pub_v3.page_records[1].1.row_count, 1);

    // 2,000 keyed rows activate GENERAL_CODEC_V4 (8,192 rows/page -> 1 page).
    let large = DeltaBatch::from_records(
        (0..2_000).map(|i| float_row(&format!("k{i:05}"), json!(i as f64), 1)),
    );
    let pub_v4 = pages::publication(&checkpoint, &schema.relation_id, &key, large).unwrap();
    assert_eq!(
        pub_v4.manifest_record.output_encoding,
        pages::GENERAL_CODEC_V4
    );
    assert_eq!(pub_v4.manifest_record.schema_version, 6);
    assert_eq!(pub_v4.page_records.len(), 1);
    assert_eq!(pub_v4.page_records[0].1.row_count, 2_000);
    pages::validate_manifest(&pub_v4.manifest_key, &pub_v4.manifest_record).unwrap();
    let (pk, page) = &pub_v4.page_records[0];
    pages::validate_page(pk, page).unwrap();
    let decoded =
        pages::decode_page(&pages::encode_page(page).unwrap(), pages::GENERAL_CODEC_V4).unwrap();
    pages::validate_page_binding(&pub_v4.manifest_record, &decoded).unwrap();

    // 2,000 bag rows activate BAG_CODEC_V3 (8,192 rows/page -> 1 page).
    let bag_schema = cow_test_schema("cow_bag_threshold");
    let (bag_cp, bag_key) = cow_bag_checkpoint("cow_bag_threshold", &bag_schema, 1, "e1");
    let bag_2000 = DeltaBatch::from_records((0..2_000).map(|i| cow_keyed_row(i, i as i64)));
    let bag_v3 = pages::publication(&bag_cp, "cow_bag_threshold", &bag_key, bag_2000).unwrap();
    assert_eq!(bag_v3.manifest_record.output_encoding, pages::BAG_CODEC_V3);
    assert_eq!(bag_v3.page_records.len(), 1);
    assert_eq!(bag_v3.page_records[0].1.row_count, 2_000);

    // 513 bag rows stay on BAG_CODEC v2 (512 rows/page -> 2 pages).
    let bag_513 = DeltaBatch::from_records((0..513).map(|i| cow_keyed_row(i, i as i64)));
    let bag_v2 = pages::publication(&bag_cp, "cow_bag_threshold", &bag_key, bag_513).unwrap();
    assert_eq!(bag_v2.manifest_record.output_encoding, pages::BAG_CODEC);
    assert_eq!(bag_v2.page_records.len(), 2);
}

#[tokio::test]
async fn cow_empty_delta_reuses_all_pages_with_zero_page_puts() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(inner, counts.clone()));
    let tmp = tempfile::tempdir().unwrap();
    let cache = materialized_read_cache::MaterializedReadCache::open(
        materialized_read_cache::MaterializedReadCacheConfig {
            directory: tmp.path().join("foyer"),
            memory_bytes: 16 * 1024 * 1024,
            disk_bytes: 64 * 1024 * 1024,
        },
    )
    .await
    .unwrap();
    let state = test_api_state_with_store(store, "cow-empty-delta", false)
        .await
        .with_materialized_read_cache(Arc::new(cache));
    let schema = cow_test_schema("cow_empty_view");
    let (cp1, key1) = cow_bag_checkpoint("cow_empty_view", &schema, 1, "e1");
    let rows1 = DeltaBatch::from_records((0..9_000).map(|i| cow_keyed_row(i, i as i64)));
    let (m1_key, m1) =
        pages::publish_bag_output_pages(&state, &cp1, "cow_empty_view", &key1, rows1, None)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(m1.pages.len(), 2);
    assert_eq!(m1.output_encoding, pages::BAG_CODEC_V3);
    pages::validate_manifest(&m1_key, &m1).unwrap();

    let puts_before = counts.put_paths.lock().unwrap().len();
    let (cp2, key2) = cow_bag_checkpoint("cow_empty_view", &schema, 2, "e2");
    let (m2_key, m2) =
        pages::reuse_unchanged_manifest_for_empty_delta(&state, &cp2, "cow_empty_view", &key2, &m1)
            .await
            .unwrap()
            .unwrap();
    let new_puts: Vec<_> = counts.put_paths.lock().unwrap()[puts_before..].to_vec();
    let page_puts = new_puts
        .iter()
        .filter(|(p, _)| p.ends_with(".output-page.arrow"))
        .count();
    assert_eq!(
        page_puts, 0,
        "empty delta must perform 0 page PUTs: {new_puts:?}"
    );
    assert_eq!(
        new_puts.len(),
        1,
        "only manifest JSON should be PUT: {new_puts:?}"
    );
    assert_eq!(m2.pages.len(), 2);
    for (p1, p2) in m1.pages.iter().zip(&m2.pages) {
        assert_eq!(p2.page_key, p1.page_key);
        assert_eq!(p2.page_content_hash, p1.page_content_hash);
        assert_eq!(p2.source_logical_epoch, Some(1));
        assert_eq!(
            p2.source_checkpoint_content_hash.as_deref(),
            Some(cp1.state_root.content_hash.as_str())
        );
    }
    pages::validate_manifest(&m2_key, &m2).unwrap();
    for page_ref in &m2.pages {
        let bytes = state
            .store
            .get(&ObjectPath::from(page_ref.page_key.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let decoded = pages::decode_page(&bytes, &page_ref.output_encoding).unwrap();
        pages::validate_page_binding(&m2, &decoded).unwrap();
    }
}

#[tokio::test]
async fn cow_per_page_reuse_skips_unchanged_pages_on_append() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(inner, counts.clone()));
    let tmp = tempfile::tempdir().unwrap();
    let cache = materialized_read_cache::MaterializedReadCache::open(
        materialized_read_cache::MaterializedReadCacheConfig {
            directory: tmp.path().join("foyer"),
            memory_bytes: 32 * 1024 * 1024,
            disk_bytes: 64 * 1024 * 1024,
        },
    )
    .await
    .unwrap();
    let state = test_api_state_with_store(store, "cow-per-page", false)
        .await
        .with_materialized_read_cache(Arc::new(cache));
    let schema = cow_test_schema("cow_append_view");
    let (cp1, key1) = cow_bag_checkpoint("cow_append_view", &schema, 1, "e1");
    let rows1 = DeltaBatch::from_records((0..9_000).map(|i| cow_keyed_row(i, i as i64)));
    let (_m1_key, m1) =
        pages::publish_bag_output_pages(&state, &cp1, "cow_append_view", &key1, rows1, None)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(m1.pages.len(), 2);

    let puts_before = counts.put_paths.lock().unwrap().len();
    let (cp2, key2) = cow_bag_checkpoint("cow_append_view", &schema, 2, "e2");
    // Append 100 rows sorting strictly into page 1 (leaving page 0 untouched).
    let rows2 = DeltaBatch::from_records((0..9_100).map(|i| cow_keyed_row(i, i as i64)));
    let (m2_key, m2) =
        pages::publish_bag_output_pages(&state, &cp2, "cow_append_view", &key2, rows2, Some(&m1))
            .await
            .unwrap()
            .unwrap();
    let new_puts: Vec<_> = counts.put_paths.lock().unwrap()[puts_before..].to_vec();
    let page_puts: Vec<_> = new_puts
        .iter()
        .filter(|(p, _)| p.ends_with(".output-page.arrow"))
        .collect();
    assert_eq!(
        page_puts.len(),
        1,
        "only dirty page 1 should be uploaded: {page_puts:?}"
    );
    assert_eq!(m2.pages.len(), 2);
    assert_eq!(m2.pages[0].page_key, m1.pages[0].page_key);
    assert_eq!(m2.pages[0].source_logical_epoch, Some(1));
    assert_eq!(
        m2.pages[0].source_checkpoint_content_hash.as_deref(),
        Some(cp1.state_root.content_hash.as_str())
    );
    assert_eq!(m2.pages[1].source_logical_epoch, None);
    assert_eq!(m2.pages[1].source_checkpoint_content_hash, None);
    assert_eq!(m2.pages[1].row_count, 9_100 - 8_192);
    pages::validate_manifest(&m2_key, &m2).unwrap();
    for page_ref in &m2.pages {
        let bytes = state
            .store
            .get(&ObjectPath::from(page_ref.page_key.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let decoded = pages::decode_page(&bytes, &page_ref.output_encoding).unwrap();
        pages::validate_page_binding(&m2, &decoded).unwrap();
    }
}

#[tokio::test]
async fn cow_tampered_source_bindings_fail_closed() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let state = test_api_state_with_store(store, "cow-tamper", false).await;
    let schema = cow_test_schema("cow_tamper_view");
    let (cp1, key1) = cow_bag_checkpoint("cow_tamper_view", &schema, 1, "e1");
    let rows1 = DeltaBatch::from_records((0..10).map(|i| cow_keyed_row(i, i as i64)));
    let (_m1_key, m1) =
        pages::publish_bag_output_pages(&state, &cp1, "cow_tamper_view", &key1, rows1, None)
            .await
            .unwrap()
            .unwrap();
    let (cp2, key2) = cow_bag_checkpoint("cow_tamper_view", &schema, 2, "e2");
    let (_m2_key, valid_m2) = pages::reuse_unchanged_manifest_for_empty_delta(
        &state,
        &cp2,
        "cow_tamper_view",
        &key2,
        &m1,
    )
    .await
    .unwrap()
    .unwrap();

    let resign = |mut m: StandingRuntimeOutputManifestRecord| {
        let bytes = serde_json::to_vec(&(
            &m.output_encoding,
            m.schema_version,
            &m.record_kind,
            &m.tenant_id,
            &m.program_id,
            &m.view_id,
            &m.checkpoint_key,
            m.logical_epoch,
            &m.checkpoint_content_hash,
            &m.output_encoding,
            m.output_row_count,
            &m.source_kind,
            &m.pages,
            &m.published_output,
        ))
        .unwrap();
        m.output_content_hash = stable_bytes_hash(&bytes);
        let mk = ObjectKey::standing_runtime_output_manifest(
            &m.tenant_id,
            &m.program_id,
            &m.view_id,
            m.logical_epoch,
            &m.output_content_hash,
        )
        .unwrap();
        (mk, m)
    };

    // (a) source_logical_epoch without source_checkpoint_content_hash
    let mut t = valid_m2.clone();
    t.pages[0].source_checkpoint_content_hash = None;
    let (tk, tm) = resign(t);
    assert!(pages::validate_manifest(&tk, &tm).is_err());

    // (b) source_checkpoint_content_hash without source_logical_epoch
    let mut t = valid_m2.clone();
    t.pages[0].source_logical_epoch = None;
    let (tk, tm) = resign(t);
    assert!(pages::validate_manifest(&tk, &tm).is_err());

    // (c) source_logical_epoch >= manifest.logical_epoch
    let mut t = valid_m2.clone();
    t.pages[0].source_logical_epoch = Some(2);
    let (tk, tm) = resign(t);
    assert!(pages::validate_manifest(&tk, &tm).is_err());

    // (d) empty source_checkpoint_content_hash
    let mut t = valid_m2.clone();
    t.pages[0].source_checkpoint_content_hash = Some(String::new());
    let (tk, tm) = resign(t);
    assert!(pages::validate_manifest(&tk, &tm).is_err());

    // (e) wrong source_checkpoint_content_hash fails page binding check
    let mut t = valid_m2.clone();
    t.pages[0].source_checkpoint_content_hash = Some(stable_bytes_hash(b"wrong-hash"));
    let (tk, tm) = resign(t);
    pages::validate_manifest(&tk, &tm).unwrap();
    let page_bytes = state
        .store
        .get(&ObjectPath::from(tm.pages[0].page_key.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let decoded = pages::decode_page(&page_bytes, &tm.pages[0].output_encoding).unwrap();
    assert!(pages::validate_page_binding(&tm, &decoded).is_err());

    // (f) CoW fields on legacy JSON codec fail closed
    let mut legacy = StandingRuntimeOutputManifestRecord {
        schema_version: 1,
        record_kind: "standing_runtime_output_manifest_v1".into(),
        tenant_id: m1.tenant_id.clone(),
        program_id: m1.program_id.clone(),
        view_id: m1.view_id.clone(),
        checkpoint_key: key2.as_str().into(),
        logical_epoch: 2,
        checkpoint_content_hash: cp2.state_root.content_hash.clone(),
        output_content_hash: String::new(),
        output_encoding: pages::GENERIC_ARROW_CODEC.into(),
        output_row_count: 1,
        source_kind: "standing_runtime_checkpoint_published_output".into(),
        pages: vec![StandingRuntimeOutputPageRef {
            page_index: 0,
            page_key: m1.pages[0].page_key.clone(),
            page_content_hash: m1.pages[0].page_content_hash.clone(),
            row_count: 1,
            output_encoding: pages::GENERIC_ARROW_CODEC.into(),
            source_logical_epoch: Some(1),
            source_checkpoint_content_hash: Some(cp1.state_root.content_hash.clone()),
        }],
        published_output: json!([{"k": "a", "v": 1}]),
    };
    let legacy_bytes = serde_json::to_vec(&legacy.published_output).unwrap();
    legacy.output_content_hash = stable_bytes_hash(&legacy_bytes);
    let legacy_key = ObjectKey::standing_runtime_output_manifest(
        &legacy.tenant_id,
        &legacy.program_id,
        &legacy.view_id,
        legacy.logical_epoch,
        &legacy.output_content_hash,
    )
    .unwrap();
    assert!(validate_standing_runtime_output_manifest_record(&legacy_key, &legacy).is_err());
}

#[tokio::test]
#[ignore = "reproducible multi-view incremental S3/latency benchmark"]
async fn bench_multi_view_incremental_s3_and_latency() {
    use std::time::Instant;

    const SEC: i64 = 1_000_000_000;
    const BASE_DEVICES: usize = 500;
    const BASE_TICKS: usize = 25;
    // Stay within `#[cfg(test)] MAX_LINEAGE_HOPS = 8` (base + 2 inc + empty_delta = 4 ticks * <=2 commits).
    const INC_TICKS: usize = 2;

    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(inner, counts.clone()));
    let meta: Arc<dyn MetaStore> =
        Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let tmp = tempfile::tempdir().unwrap();
    let cache = materialized_read_cache::MaterializedReadCache::open(
        materialized_read_cache::MaterializedReadCacheConfig {
            directory: tmp.path().join("foyer"),
            memory_bytes: 64 * 1024 * 1024,
            disk_bytes: 256 * 1024 * 1024,
        },
    )
    .await
    .unwrap();
    let state = test_authoritative_api_state_with_store(store, "bench-wave1", meta)
        .await
        .with_materialized_read_cache(Arc::new(cache))
        .with_request_limits(16 * 1024 * 1024, 20_000)
        .with_standing_runtime_budget_limits(2_000_000, 512 * 1024 * 1024)
        .with_standing_runtime_hot_state_bytes(16 * 1024 * 1024)
        .unwrap()
        .with_standing_runtime_work_byte_limits(512 * 1024 * 1024, 1024 * 1024 * 1024)
        .unwrap();
    let router = app(state);

    let (st_r, body_r) = call_json(
        &router,
        Method::POST,
        "/v1/relations",
        json!({
            "catalog": {
                "relation_schema": {
                    "relation_id": "telemetry_1m",
                    "relation_name": "telemetry_1m",
                    "relation_version": "v1",
                    "columns": [
                        {"column_id": "device_id", "name": "device_id", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 0},
                        {"column_id": "timestamp_ns", "name": "timestamp_ns", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 1},
                        {"column_id": "power", "name": "power", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 2}
                    ],
                    "primary_key_column_ids": ["device_id", "timestamp_ns"],
                    "allowed_operations": ["insert"],
                    "event_time_column_id": "timestamp_ns"
                },
                "adapter_id": "incremental-adapter-generic-v1"
            }
        }),
    )
    .await;
    assert!(
        st_r == StatusCode::OK || st_r == StatusCode::CREATED,
        "{st_r} {body_r}"
    );

    let views = [
        (
            "v_clean",
            "telemetry_1m",
            "SELECT device_id, timestamp_ns, power FROM telemetry_1m WHERE power >= 0",
        ),
        (
            "v_5m",
            "v_clean",
            "SELECT device_id, window_start, window_end, COUNT(*) AS cnt, SUM(power) AS total_p FROM TUMBLE(v_clean, timestamp_ns, INTERVAL '300 seconds') GROUP BY device_id, window_start, window_end",
        ),
        (
            "v_rollup",
            "v_5m",
            "SELECT device_id, SUM(total_p) AS grand_total, COUNT(*) AS win_cnt FROM v_5m GROUP BY device_id",
        ),
    ];
    for (view_id, input_id, sql) in views {
        let (st, body) = call_json(
            &router,
            Method::POST,
            "/v1/views",
            json!({
                "view_id": view_id,
                "input_relation_id": input_id,
                "input_relation_version": "v1",
                "sql": sql,
                "response_formats": ["json"]
            }),
        )
        .await;
        assert!(
            st == StatusCode::OK || st == StatusCode::CREATED,
            "{view_id}: {st} {body}"
        );
    }

    let snapshot = |counts: &ObjectStoreAccessCounts| -> (usize, u64, usize, usize, u64) {
        let puts = counts.put_paths.lock().unwrap();
        let put_count = puts.len();
        let put_bytes: u64 = puts.iter().map(|(_, len)| *len as u64).sum();
        let page_puts = puts
            .iter()
            .filter(|(p, _)| p.ends_with(".output-page.arrow"))
            .count();
        let state_puts = puts
            .iter()
            .filter(|(p, _)| p.ends_with(".state-payload.arrow"))
            .count();
        let gets = counts.logical.lock().unwrap().get_attempts;
        (put_count, put_bytes, page_puts, state_puts, gets)
    };

    let mut offset = 0usize;
    let ingest_tick = |rows: Vec<Value>, wm: i64, start_offset: usize| {
        let router = router.clone();
        async move {
            let (st, body) = call_json(
                &router,
                Method::POST,
                "/v1/relations/telemetry_1m/ingest",
                json!({
                    "relation_id": "telemetry_1m",
                    "relation_version": "v1",
                    "stream_id": "telemetry_1m-s0",
                    "partition_id": 0,
                    "start_offset_inclusive": start_offset,
                    "event_time_watermark": {
                        "event_time_column_id": "timestamp_ns",
                        "max_observed_event_time_ns": wm,
                        "watermark_ns": wm
                    },
                    "rows": rows
                }),
            )
            .await;
            assert!(
                st == StatusCode::OK || st == StatusCode::CREATED,
                "{st} {body}"
            );
        }
    };
    let query_all = || {
        let router = router.clone();
        async move {
            for (view_id, _, _) in views {
                for _ in 0..10 {
                    let (st, body) = call_json(
                        &router,
                        Method::POST,
                        &format!("/v1/views/{view_id}/query"),
                        json!({"response_format": "json", "max_rows": 1000}),
                    )
                    .await;
                    if st == StatusCode::OK {
                        break;
                    }
                    if st == StatusCode::ACCEPTED {
                        let (st_b, body_b) = call_json(
                            &router,
                            Method::POST,
                            &format!("/v1/views/{view_id}/backfill"),
                            json!({
                                "budget": {
                                    "batch_limit": 20,
                                    "max_rows": 100_000,
                                    "max_bytes": 67_108_864,
                                    "max_duration_ms": 60_000
                                }
                            }),
                        )
                        .await;
                        assert!(
                            st_b == StatusCode::OK
                                || st_b == StatusCode::CREATED
                                || st_b == StatusCode::ACCEPTED,
                            "backfill {view_id}: {st_b} {body_b}"
                        );
                        continue;
                    }
                    panic!("query {view_id}: {st} {body}");
                }
            }
        }
    };

    // Base 25m load (12,500 rows)
    let mut base_rows = Vec::with_capacity(BASE_DEVICES * BASE_TICKS);
    for t in 0..BASE_TICKS {
        let ts = (t as i64) * 60 * SEC + 10 * SEC;
        for d in 0..BASE_DEVICES {
            base_rows.push(json!({
                "device_id": format!("DEV{d:04}"),
                "timestamp_ns": ts,
                "power": ((d + t) % 100) as i64 + 1
            }));
        }
    }
    let s0 = snapshot(&counts);
    let t0 = Instant::now();
    ingest_tick(base_rows, (BASE_TICKS as i64) * 60 * SEC + 20 * SEC, offset).await;
    offset += BASE_DEVICES * BASE_TICKS;
    query_all().await;
    let base_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let s1 = snapshot(&counts);
    println!(
        "BENCH base_25m rows={} elapsed_ms={base_ms:.1} puts={} put_bytes={} page_puts={} state_puts={} gets={}",
        BASE_DEVICES * BASE_TICKS,
        s1.0 - s0.0,
        s1.1 - s0.1,
        s1.2 - s0.2,
        s1.3 - s0.3,
        s1.4 - s0.4,
    );

    // 5 x 1m incremental ticks (500 rows each)
    for t in BASE_TICKS..(BASE_TICKS + INC_TICKS) {
        let ts = (t as i64) * 60 * SEC + 10 * SEC;
        let rows: Vec<Value> = (0..BASE_DEVICES)
            .map(|d| {
                json!({
                    "device_id": format!("DEV{d:04}"),
                    "timestamp_ns": ts,
                    "power": ((d + t) % 100) as i64 + 1
                })
            })
            .collect();
        let before = snapshot(&counts);
        let tick_t0 = Instant::now();
        ingest_tick(rows, ((t + 1) as i64) * 60 * SEC + 20 * SEC, offset).await;
        offset += BASE_DEVICES;
        query_all().await;
        let tick_ms = tick_t0.elapsed().as_secs_f64() * 1000.0;
        let after = snapshot(&counts);
        let state_views: Vec<String> = {
            let puts = counts.put_paths.lock().unwrap();
            puts.iter()
                .skip(before.0)
                .filter(|(p, _)| p.ends_with(".state-payload.arrow"))
                .map(|(p, len)| {
                    let view = p.split('/').nth(4).unwrap_or("?").to_string();
                    format!("{view}:{len}")
                })
                .collect()
        };
        println!(
            "BENCH inc_1m tick={} rows={} elapsed_ms={tick_ms:.1} puts={} put_bytes={} page_puts={} state_puts={} gets={} state_views={state_views:?}",
            t - BASE_TICKS + 1,
            BASE_DEVICES,
            after.0 - before.0,
            after.1 - before.1,
            after.2 - before.2,
            after.3 - before.3,
            after.4 - before.4,
        );
    }

    // Empty-delta tick (all filtered out by power >= 0)
    let neg_rows: Vec<Value> = (0..10)
        .map(|d| {
            json!({
                "device_id": format!("DEV{d:04}"),
                "timestamp_ns": ((BASE_TICKS + INC_TICKS) as i64) * 60 * SEC + 10 * SEC,
                "power": -1
            })
        })
        .collect();
    let before = snapshot(&counts);
    let tick_t0 = Instant::now();
    ingest_tick(
        neg_rows,
        ((BASE_TICKS + INC_TICKS + 1) as i64) * 60 * SEC + 20 * SEC,
        offset,
    )
    .await;
    query_all().await;
    let tick_ms = tick_t0.elapsed().as_secs_f64() * 1000.0;
    let after = snapshot(&counts);
    println!(
        "BENCH empty_delta rows=10_filtered elapsed_ms={tick_ms:.1} puts={} put_bytes={} page_puts={} state_puts={} gets={}",
        after.0 - before.0,
        after.1 - before.1,
        after.2 - before.2,
        after.3 - before.3,
        after.4 - before.4,
    );
}

async fn wave2_setup_relation_and_view(
    router: &axum::Router,
    rel_id: &str,
    view_id: &str,
    sql: &str,
) {
    let (st_r, body_r) = call_json(
        router,
        Method::POST,
        "/v1/relations",
        json!({
            "catalog": {
                "relation_schema": {
                    "relation_id": rel_id,
                    "relation_name": rel_id,
                    "relation_version": "v1",
                    "columns": [
                        {"column_id": "device_id", "name": "device_id", "logical_type": {"kind": "utf8"}, "physical_arrow_type": {"kind": "utf8"}, "nullable": false, "ordinal": 0},
                        {"column_id": "timestamp_ns", "name": "timestamp_ns", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 1},
                        {"column_id": "power", "name": "power", "logical_type": {"kind": "int64"}, "physical_arrow_type": {"kind": "int64"}, "nullable": false, "ordinal": 2}
                    ],
                    "primary_key_column_ids": ["device_id", "timestamp_ns"],
                    "allowed_operations": ["insert"],
                    "event_time_column_id": "timestamp_ns"
                },
                "adapter_id": "incremental-adapter-generic-v1"
            }
        }),
    )
    .await;
    assert!(
        st_r == StatusCode::OK || st_r == StatusCode::CREATED,
        "{rel_id}: {st_r} {body_r}"
    );
    let (st_v, body_v) = call_json(
        router,
        Method::POST,
        "/v1/views",
        json!({
            "view_id": view_id,
            "input_relation_id": rel_id,
            "input_relation_version": "v1",
            "sql": sql,
            "response_formats": ["json"]
        }),
    )
    .await;
    assert!(
        st_v == StatusCode::OK || st_v == StatusCode::CREATED,
        "{view_id}: {st_v} {body_v}"
    );
}

async fn wave2_ingest_and_backfill(
    router: &axum::Router,
    rel_id: &str,
    view_id: &str,
    offset: usize,
    rows: Vec<Value>,
    wm: i64,
) -> Value {
    let (st_i, body_i) = call_json(
        router,
        Method::POST,
        &format!("/v1/relations/{rel_id}/ingest"),
        json!({
            "relation_id": rel_id,
            "relation_version": "v1",
            "stream_id": format!("{rel_id}-s0"),
            "partition_id": 0,
            "start_offset_inclusive": offset,
            "event_time_watermark": {
                "event_time_column_id": "timestamp_ns",
                "max_observed_event_time_ns": wm,
                "watermark_ns": wm
            },
            "rows": rows
        }),
    )
    .await;
    assert!(
        st_i == StatusCode::OK || st_i == StatusCode::CREATED,
        "ingest {rel_id}: {st_i} {body_i}"
    );
    let mut last_body = Value::Null;
    for _ in 0..10 {
        let (st_q, body_q) = call_json(
            router,
            Method::POST,
            &format!("/v1/views/{view_id}/query"),
            json!({"response_format": "json", "max_rows": 1000}),
        )
        .await;
        if st_q == StatusCode::OK {
            return body_q;
        }
        if st_q == StatusCode::ACCEPTED {
            let (st_b, body_b) = call_json(
                router,
                Method::POST,
                &format!("/v1/views/{view_id}/backfill"),
                json!({
                    "budget": {
                        "batch_limit": 20,
                        "max_rows": 100_000,
                        "max_bytes": 67_108_864,
                        "max_duration_ms": 60_000
                    }
                }),
            )
            .await;
            assert!(
                st_b == StatusCode::OK
                    || st_b == StatusCode::CREATED
                    || st_b == StatusCode::ACCEPTED,
                "backfill {view_id}: {st_b} {body_b}"
            );
            last_body = body_b;
            continue;
        }
        panic!("query {view_id}: {st_q} {body_q}");
    }
    panic!("query {view_id} never converged: last_backfill={last_body}");
}

#[tokio::test]
async fn delta_checkpoint_skips_state_payload_puts_and_restores_across_cold_restart() {
    const SEC: i64 = 1_000_000_000;
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(inner, counts.clone()));
    let meta: Arc<dyn MetaStore> =
        Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let state = test_authoritative_api_state_with_store(
        Arc::clone(&store),
        "delta-cp-owner",
        Arc::clone(&meta),
    )
    .await
    .with_checkpoint_full_interval(30)
    .with_standing_runtime_owner_ttl_ms(200);
    let router = app(state.clone());

    let rel_id = "delta_tel";
    let view_id = "v_delta_sum";
    wave2_setup_relation_and_view(
        &router,
        rel_id,
        view_id,
        "SELECT device_id, SUM(power) AS total_p, COUNT(*) AS cnt FROM delta_tel GROUP BY device_id",
    )
    .await;

    let count_state_puts = |c: &ObjectStoreAccessCounts| {
        c.put_paths
            .lock()
            .unwrap()
            .iter()
            .filter(|(p, _)| p.ends_with(".state-payload.arrow"))
            .count()
    };

    // Epoch 1: full checkpoint writes 1 state payload.
    let e1_rows = vec![
        json!({"device_id": "d1", "timestamp_ns": 10 * SEC, "power": 10}),
        json!({"device_id": "d2", "timestamp_ns": 10 * SEC, "power": 20}),
    ];
    let _ = wave2_ingest_and_backfill(&router, rel_id, view_id, 0, e1_rows, 20 * SEC).await;
    let state_puts_after_e1 = count_state_puts(&counts);
    assert_eq!(
        state_puts_after_e1, 1,
        "epoch 1 must persist base state payload"
    );

    // Epochs 2..5: delta checkpoints write ZERO new state payloads.
    for ep in 2u64..=5 {
        let rows = vec![
            json!({"device_id": "d1", "timestamp_ns": (ep as i64) * 10 * SEC, "power": ep as i64 * 10}),
        ];
        let _ = wave2_ingest_and_backfill(
            &router,
            rel_id,
            view_id,
            (ep as usize - 1) + 1,
            rows,
            (ep as i64) * 10 * SEC + 5 * SEC,
        )
        .await;
    }
    assert_eq!(
        count_state_puts(&counts),
        state_puts_after_e1,
        "epochs 2..5 must emit 0 new .state-payload.arrow PUTs"
    );

    let active = read_test_active_view(&state, view_id).await.unwrap();
    let identity = active_standing_runtime_identity(&active).unwrap();
    let head = read_latest_standing_runtime_checkpoint_header(&state, identity, view_id)
        .await
        .unwrap()
        .unwrap();
    let dc = head
        .delta_checkpoint
        .expect("head must be a delta checkpoint");
    assert_eq!(dc.delta_chain_len, 4);
    assert_eq!(dc.base_checkpoint_epoch, 1);

    // Cold restart on a fresh ApiState sharing only store + meta.
    drop(router);
    drop(state);
    tokio::time::sleep(Duration::from_millis(250)).await;
    let restarted = test_authoritative_api_state_with_store(store, "delta-cp-owner", meta)
        .await
        .with_checkpoint_full_interval(30)
        .with_standing_runtime_owner_ttl_ms(200);
    let restarted_router = app(restarted.clone());
    let rows_e6 = vec![json!({"device_id": "d1", "timestamp_ns": 60 * SEC, "power": 60})];
    let body =
        wave2_ingest_and_backfill(&restarted_router, rel_id, view_id, 6, rows_e6, 70 * SEC).await;
    let d1_row = body["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["device_id"] == "d1")
        .unwrap();
    assert_eq!(d1_row["total_p"], json!(10 + 20 + 30 + 40 + 50 + 60));
    assert_eq!(d1_row["cnt"], json!(6));
    assert_eq!(
        count_state_puts(&counts),
        state_puts_after_e1,
        "epoch 6 after cold restart must still stay on delta chain"
    );
}

#[tokio::test]
async fn delta_checkpoint_compacts_to_full_at_configured_interval() {
    const SEC: i64 = 1_000_000_000;
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(inner, counts.clone()));
    let meta: Arc<dyn MetaStore> =
        Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let state = test_authoritative_api_state_with_store(
        Arc::clone(&store),
        "delta-compact-owner",
        Arc::clone(&meta),
    )
    .await
    .with_checkpoint_full_interval(3);
    let router = app(state.clone());
    let rel_id = "compact_tel";
    let view_id = "v_compact_sum";
    wave2_setup_relation_and_view(
        &router,
        rel_id,
        view_id,
        "SELECT device_id, SUM(power) AS total_p FROM compact_tel GROUP BY device_id",
    )
    .await;

    let active = read_test_active_view(&state, view_id).await.unwrap();
    let identity = active_standing_runtime_identity(&active).unwrap();

    let mut expected_chain = Vec::new();
    for (offset, ep) in (1u64..=5).enumerate() {
        let rows = vec![
            json!({"device_id": "d1", "timestamp_ns": (ep as i64) * 10 * SEC, "power": ep as i64}),
        ];
        let _ = wave2_ingest_and_backfill(
            &router,
            rel_id,
            view_id,
            offset,
            rows,
            (ep as i64) * 10 * SEC + 5 * SEC,
        )
        .await;
        let head = read_latest_standing_runtime_checkpoint_header(&state, identity, view_id)
            .await
            .unwrap()
            .unwrap();
        expected_chain.push((
            head.checkpoint.logical_epoch,
            head.delta_checkpoint
                .as_ref()
                .map(|d| (d.delta_chain_len, d.base_checkpoint_epoch)),
        ));
    }
    assert_eq!(expected_chain[0].1, None, "ep 1 full");
    assert_eq!(
        expected_chain[1].1,
        Some((1, expected_chain[0].0)),
        "ep 2 delta len=1"
    );
    assert_eq!(
        expected_chain[2].1,
        Some((2, expected_chain[0].0)),
        "ep 3 delta len=2"
    );
    assert_eq!(
        expected_chain[3].1, None,
        "ep 4 full compaction at interval 3"
    );
    assert_eq!(
        expected_chain[4].1,
        Some((1, expected_chain[3].0)),
        "ep 5 delta len=1 based on ep 4"
    );
}

#[tokio::test]
async fn delta_checkpoint_tampered_chain_or_missing_base_fails_closed() {
    const SEC: i64 = 1_000_000_000;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta: Arc<dyn MetaStore> =
        Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let state = test_authoritative_api_state_with_store(
        Arc::clone(&store),
        "delta-tamper-owner",
        Arc::clone(&meta),
    )
    .await
    .with_checkpoint_full_interval(10);
    let router = app(state.clone());
    let rel_id = "tamper_tel";
    let view_id = "v_tamper_sum";
    wave2_setup_relation_and_view(
        &router,
        rel_id,
        view_id,
        "SELECT device_id, SUM(power) AS total_p FROM tamper_tel GROUP BY device_id",
    )
    .await;

    let _ = wave2_ingest_and_backfill(
        &router,
        rel_id,
        view_id,
        0,
        vec![json!({"device_id": "d1", "timestamp_ns": 10 * SEC, "power": 5})],
        15 * SEC,
    )
    .await;
    let _ = wave2_ingest_and_backfill(
        &router,
        rel_id,
        view_id,
        1,
        vec![json!({"device_id": "d1", "timestamp_ns": 20 * SEC, "power": 7})],
        25 * SEC,
    )
    .await;

    let active = read_test_active_view(&state, view_id).await.unwrap();
    let identity = active_standing_runtime_identity(&active).unwrap();
    let mut head = read_latest_standing_runtime_checkpoint_header(&state, identity, view_id)
        .await
        .unwrap()
        .unwrap();
    assert!(head.delta_checkpoint.is_some());

    // Delete base `.state-payload.arrow`: hydration must fail closed.
    let base_payload_path = ObjectPath::from(
        head.delta_checkpoint
            .as_ref()
            .unwrap()
            .base_state_payload_key
            .as_str(),
    );
    store.delete(&base_payload_path).await.unwrap();
    assert!(
        checkpoint_publication::hydrate_standing_runtime_checkpoint_state_payload(
            &state, &mut head
        )
        .await
        .is_err()
    );

    // Tampered delta_chain_len == 0 must also fail closed.
    head.delta_checkpoint.as_mut().unwrap().delta_chain_len = 0;
    assert!(
        checkpoint_publication::hydrate_standing_runtime_checkpoint_state_payload(
            &state, &mut head
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn bag_codec_v4_append_tail_pages_reuses_previous_pages_with_zero_full_scan_and_compacts_on_retraction(
) {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(inner, counts.clone()));
    let state = test_api_state_with_store(store, "bag-v4-append", false).await;
    let schema = cow_test_schema("bag_v4_view");
    let expected_index = pages::page_index_for_runtime_kind("native_dag_v1", schema.clone());

    // Epoch 1: 9,000 rows -> 2 BAG_CODEC_V3 pages (8,192 + 808).
    let (cp1, key1) = cow_bag_checkpoint("bag_v4_view", &schema, 1, "e1");
    let rows1 = DeltaBatch::from_records((0..9_000).map(|i| cow_keyed_row(i, i as i64)));
    let (_m1_key, m1) =
        pages::publish_bag_output_pages(&state, &cp1, "bag_v4_view", &key1, rows1, None)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(m1.output_encoding, pages::BAG_CODEC_V3);
    assert_eq!(m1.pages.len(), 2);

    // Epoch 2: append 100 positive rows -> BAG_CODEC_V4 tail page reusing pages 0 and 1.
    let puts_before = counts.put_paths.lock().unwrap().len();
    let (cp2, key2) = cow_bag_checkpoint("bag_v4_view", &schema, 2, "e2");
    let delta_pos = DeltaBatch::from_records((9_000..9_100).map(|i| cow_keyed_row(i, i as i64)));
    let (m2_key, m2, deferred_manifest, deferred_pages) = pages::append_bag_delta_pages_with_index(
        &state,
        &cp2,
        "bag_v4_view",
        &key2,
        &m1,
        &expected_index,
        &delta_pos,
        false,
    )
    .await
    .unwrap()
    .expect("positive delta must append as BAG_CODEC_V4");
    assert!(deferred_manifest.is_none());
    assert!(deferred_pages.is_empty());
    assert_eq!(m2.output_encoding, pages::BAG_CODEC_V4);
    assert_eq!(m2.output_row_count, 9_100);
    assert_eq!(m2.pages.len(), 3);
    assert_eq!(m2.pages[0].page_key, m1.pages[0].page_key);
    assert_eq!(m2.pages[1].page_key, m1.pages[1].page_key);
    assert_eq!(m2.pages[2].output_encoding, pages::BAG_CODEC_V4);
    assert_eq!(m2.pages[2].row_count, 100);
    pages::validate_manifest(&m2_key, &m2).unwrap();
    let new_puts: Vec<_> = counts.put_paths.lock().unwrap()[puts_before..].to_vec();
    let page_puts = new_puts
        .iter()
        .filter(|(p, _)| p.ends_with(".output-page.arrow"))
        .count();
    assert_eq!(
        page_puts, 1,
        "only the 100-row tail page should be uploaded: {new_puts:?}"
    );
    for page_ref in &m2.pages {
        let bytes = state
            .store
            .get(&ObjectPath::from(page_ref.page_key.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let decoded = pages::decode_page(&bytes, &page_ref.output_encoding).unwrap();
        pages::validate_page_binding(&m2, &decoded).unwrap();
    }

    // Epoch 3: append out-of-order key (lower than previous tail) -> still valid BAG_CODEC_V4.
    let (cp3, key3) = cow_bag_checkpoint("bag_v4_view", &schema, 3, "e3");
    let delta_ooo = DeltaBatch::from_records([cow_keyed_row(99_999, 1), cow_keyed_row(0, 1)]);
    let (m3_key, m3, _, _) = pages::append_bag_delta_pages_with_index(
        &state,
        &cp3,
        "bag_v4_view",
        &key3,
        &m2,
        &expected_index,
        &delta_ooo,
        false,
    )
    .await
    .unwrap()
    .expect("out-of-order positive delta must append");
    assert_eq!(m3.pages.len(), 4);
    assert_eq!(m3.output_row_count, 9_102);
    pages::validate_manifest(&m3_key, &m3).unwrap();

    // Retraction delta must decline append (Ok(None)) so caller compacts.
    let (cp4, key4) = cow_bag_checkpoint("bag_v4_view", &schema, 4, "e4");
    let mut retract = cow_keyed_row(0, 1);
    retract.weight = -1;
    let delta_ret = DeltaBatch::from_records([retract]);
    assert!(pages::append_bag_delta_pages_with_index(
        &state,
        &cp4,
        "bag_v4_view",
        &key4,
        &m3,
        &expected_index,
        &delta_ret,
        false,
    )
    .await
    .unwrap()
    .is_none());

    // After 64 tail pages, append must decline (Ok(None)) to trigger compaction.
    let mut current = m3;
    let mut epoch = 4u64;
    let mut declined = false;
    while epoch <= 70 {
        let (cp, key) = cow_bag_checkpoint("bag_v4_view", &schema, epoch, &format!("e{epoch}"));
        let d = DeltaBatch::from_records([cow_keyed_row(10_000 + epoch as usize, epoch as i64)]);
        match pages::append_bag_delta_pages_with_index(
            &state,
            &cp,
            "bag_v4_view",
            &key,
            &current,
            &expected_index,
            &d,
            false,
        )
        .await
        .unwrap()
        {
            Some((_, next, _, _)) => current = next,
            None => {
                declined = true;
                break;
            }
        }
        epoch += 1;
    }
    assert!(
        declined,
        "must decline append once tail-page cap (64) is reached"
    );
}

#[tokio::test]
async fn inline_checkpoint_artifacts_reduce_incremental_tick_to_single_put_and_survive_cold_restart(
) {
    const SEC: i64 = 1_000_000_000;
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(inner, counts.clone()));
    let meta: Arc<dyn MetaStore> =
        Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let state = test_authoritative_api_state_with_store(
        Arc::clone(&store),
        "inline-cp-owner",
        Arc::clone(&meta),
    )
    .await
    .with_checkpoint_full_interval(30)
    .with_inline_small_checkpoint_artifacts(true)
    .with_standing_runtime_owner_ttl_ms(200);
    let router = app(state.clone());
    let rel_id = "inline_tel";
    let view_id = "v_inline_sum";
    wave2_setup_relation_and_view(
        &router,
        rel_id,
        view_id,
        "SELECT device_id, SUM(power) AS total_p, COUNT(*) AS cnt FROM inline_tel GROUP BY device_id",
    )
    .await;

    let _ = wave2_ingest_and_backfill(
        &router,
        rel_id,
        view_id,
        0,
        vec![json!({"device_id": "d1", "timestamp_ns": 10 * SEC, "power": 10})],
        15 * SEC,
    )
    .await;

    // Incremental tick 2 must write exactly 1 S3 object (`.checkpoint.arrow` only).
    let puts_before = counts.put_paths.lock().unwrap().len();
    let body = wave2_ingest_and_backfill(
        &router,
        rel_id,
        view_id,
        1,
        vec![json!({"device_id": "d1", "timestamp_ns": 20 * SEC, "power": 25})],
        25 * SEC,
    )
    .await;
    let new_puts: Vec<_> = counts.put_paths.lock().unwrap()[puts_before..].to_vec();
    let cp_puts: Vec<_> = new_puts
        .iter()
        .filter(|(p, _)| p.contains(&format!("/{view_id}/")))
        .collect();
    assert_eq!(
        cp_puts.len(),
        1,
        "incremental tick with inline small artifacts must perform 1 view PUT: {cp_puts:?}"
    );
    assert!(
        cp_puts[0].0.ends_with(".checkpoint.arrow"),
        "single view PUT must be .checkpoint.arrow: {cp_puts:?}"
    );
    let d1_row = body["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["device_id"] == "d1")
        .unwrap();
    assert_eq!(d1_row["total_p"], json!(35));
    assert_eq!(d1_row["cnt"], json!(2));

    // Cold restart on a fresh ApiState (empty inline cache & empty foyer) must still serve.
    drop(router);
    drop(state);
    tokio::time::sleep(Duration::from_millis(250)).await;
    let restarted = test_authoritative_api_state_with_store(store, "inline-cp-owner", meta)
        .await
        .with_checkpoint_full_interval(30)
        .with_inline_small_checkpoint_artifacts(true)
        .with_standing_runtime_owner_ttl_ms(200);
    let restarted_router = app(restarted);
    let (st, qbody) = call_json(
        &restarted_router,
        Method::POST,
        &format!("/v1/views/{view_id}/query"),
        json!({"response_format": "json", "max_rows": 100}),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{qbody}");
    let d1_after = qbody["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["device_id"] == "d1")
        .unwrap();
    assert_eq!(d1_after["total_p"], json!(35));
    assert_eq!(d1_after["cnt"], json!(2));
}

#[tokio::test]
async fn inline_checkpoint_artifacts_tampered_bytes_fail_closed() {
    const SEC: i64 = 1_000_000_000;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta: Arc<dyn MetaStore> =
        Arc::new(DurableCapabilityMetaStore::new(InMemoryMetaStore::default()));
    let state = test_authoritative_api_state_with_store(
        Arc::clone(&store),
        "inline-tamper-owner",
        Arc::clone(&meta),
    )
    .await
    .with_checkpoint_full_interval(30)
    .with_inline_small_checkpoint_artifacts(true);
    let router = app(state.clone());
    let rel_id = "inline_tamper_tel";
    let view_id = "v_inline_tamper";
    wave2_setup_relation_and_view(
        &router,
        rel_id,
        view_id,
        "SELECT device_id, SUM(power) AS total_p FROM inline_tamper_tel GROUP BY device_id",
    )
    .await;
    let _ = wave2_ingest_and_backfill(
        &router,
        rel_id,
        view_id,
        0,
        vec![json!({"device_id": "d1", "timestamp_ns": 10 * SEC, "power": 5})],
        15 * SEC,
    )
    .await;

    let active = read_test_active_view(&state, view_id).await.unwrap();
    let identity = active_standing_runtime_identity(&active).unwrap();
    let head = read_latest_standing_runtime_checkpoint_header(&state, identity, view_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        head.inline_output_deltas.is_some()
            || head.inline_output_manifest.is_some()
            || head.inline_output_pages.is_some(),
        "expected inline artifacts on small checkpoint"
    );

    if let Some(deltas) = head.inline_output_deltas.as_deref() {
        let mut tampered = head.clone();
        let mut bad_deltas = deltas.to_vec();
        bad_deltas[0].bytes.push(0xFF);
        tampered.inline_output_deltas = Some(bad_deltas.into_boxed_slice());
        assert!(
            checkpoint_publication::validate_and_register_inline_checkpoint_artifacts(
                &state, &tampered
            )
            .is_err(),
            "tampered inline delta must fail closed"
        );
    }
    if let Some(pages) = head.inline_output_pages.as_deref() {
        let mut tampered = head.clone();
        let mut bad_pages = pages.to_vec();
        bad_pages[0].bytes.push(0xEE);
        tampered.inline_output_pages = Some(bad_pages.into_boxed_slice());
        assert!(
            checkpoint_publication::validate_and_register_inline_checkpoint_artifacts(
                &state, &tampered
            )
            .is_err(),
            "tampered inline page must fail closed"
        );
    }
    if let Some(manifest) = head.inline_output_manifest.as_deref() {
        let mut tampered = head.clone();
        let mut bad_manifest = manifest.clone();
        bad_manifest.output_row_count = bad_manifest.output_row_count.saturating_add(1);
        tampered.inline_output_manifest = Some(Box::new(bad_manifest));
        assert!(
            checkpoint_publication::validate_and_register_inline_checkpoint_artifacts(
                &state, &tampered
            )
            .is_err(),
            "tampered inline manifest must fail closed"
        );
    }
}
