use super::*;
use std::time::{SystemTime, UNIX_EPOCH};

const ENDPOINT_ENV: &str = "VELORIX_TEST_LOCAL_S3_ENDPOINT";
const BUCKET_ENV: &str = "VELORIX_TEST_LOCAL_S3_BUCKET";
const PREFIX_ENV: &str = "VELORIX_TEST_LOCAL_S3_PREFIX";

#[tokio::test]
#[ignore = "requires an explicitly configured local Floci S3 endpoint, bucket, and prefix"]
async fn stale_meta_cas_keeps_winner_with_real_local_s3_objects() {
    let endpoint = required_local_env(ENDPOINT_ENV);
    let bucket = required_local_env(BUCKET_ENV);
    let configured_prefix = required_local_env(PREFIX_ENV);
    let endpoint_addr = endpoint
        .strip_prefix("http://")
        .and_then(|authority| authority.parse::<std::net::SocketAddr>().ok())
        .expect("local S3 endpoint must be an explicit loopback socket address");
    assert!(
        endpoint_addr.ip().is_loopback(),
        "{ENDPOINT_ENV} must be an explicit loopback HTTP endpoint"
    );
    let proxy_configured = [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
    ]
    .iter()
    .any(|name| std::env::var(name).is_ok_and(|value| !value.trim().is_empty()));
    if proxy_configured {
        let no_proxy = std::env::var("NO_PROXY")
            .or_else(|_| std::env::var("no_proxy"))
            .unwrap_or_default();
        let endpoint_ip = endpoint_addr.ip().to_string();
        assert!(
            no_proxy
                .split(',')
                .map(str::trim)
                .any(|host| host == "*" || host == endpoint_ip),
            "local endpoint must be excluded by NO_PROXY when proxy environment is set"
        );
    }
    let configured_prefix = configured_prefix.trim_matches('/');
    assert!(
        !configured_prefix.is_empty(),
        "{PREFIX_ENV} must not be empty"
    );

    let run_prefix = format!(
        "{configured_prefix}/run-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock must be after Unix epoch")
            .as_nanos()
    );
    eprintln!("owned local S3 test prefix: {run_prefix}");

    let s3: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_region("us-east-1")
            .with_bucket_name(bucket)
            .with_access_key_id("local-test-access-key")
            .with_secret_access_key("local-test-secret-key")
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()
            .expect("explicit local S3 adapter configuration must be valid"),
    );
    let scoped_store: Arc<dyn ObjectStore> = Arc::new(PrefixStore::new(
        Arc::clone(&s3),
        ObjectPath::from(run_prefix.clone()),
    ));
    let meta = Arc::new(InMemoryMetaStore::default());
    let state = test_api_state_with_store(Arc::clone(&scoped_store), "test-owner", false)
        .await
        .with_meta_store(Arc::clone(&meta) as Arc<dyn MetaStore>);

    let mut baseline = test_runtime_checkpoint(Vec::new());
    baseline.identity.tenant_id = "tenant".into();
    baseline.identity.program_id = "program".into();
    baseline.identity.view_ids = vec!["view".into()];
    baseline.input_frontiers[0].relation_id = "relation".into();
    baseline.input_frontiers[0].stream_id = "stream".into();
    baseline.output_frontiers[0].view_id = "view".into();
    baseline.validate_identity(&baseline.identity).unwrap();
    let view_id = "view";
    let owner = state
        .acquire_standing_runtime_owner(&baseline.identity, view_id)
        .await
        .unwrap()
        .expect("local test metadata store must grant ownership");

    persist_standing_runtime_checkpoint(
        &state,
        view_id,
        &baseline,
        &[],
        StandingRuntimeCheckpointPersistContext::new(None, Vec::new(), Some(owner.clone())),
        None,
    )
    .await
    .unwrap();
    let baseline_record =
        read_latest_standing_runtime_checkpoint(&state, &baseline.identity, view_id)
            .await
            .unwrap()
            .expect("baseline pointer must be published");
    let baseline_key = baseline_record.checkpoint_key.clone();

    let winner = advanced_test_runtime_checkpoint(&baseline, 1, "winner");
    persist_standing_runtime_checkpoint(
        &state,
        view_id,
        &winner,
        &[],
        StandingRuntimeCheckpointPersistContext::new(
            Some(baseline_record.clone()),
            Vec::new(),
            Some(owner.clone()),
        ),
        None,
    )
    .await
    .unwrap();
    let winner_pointer = meta
        .read_standing_runtime_checkpoint(
            &baseline.identity.tenant_id,
            &baseline.identity.program_id,
            view_id,
        )
        .await
        .unwrap()
        .expect("winner pointer must be authoritative");

    let loser = advanced_test_runtime_checkpoint(&baseline, 2, "loser");
    let loser_key = ObjectKey::standing_runtime_checkpoint(
        &loser.identity.tenant_id,
        &loser.identity.program_id,
        view_id,
        loser.logical_epoch,
        &loser.state_root.content_hash,
    )
    .unwrap();
    let conflict = persist_standing_runtime_checkpoint(
        &state,
        view_id,
        &loser,
        &[],
        StandingRuntimeCheckpointPersistContext::new(
            Some(baseline_record.clone()),
            Vec::new(),
            Some(owner),
        ),
        None,
    )
    .await
    .unwrap_err();
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    assert_eq!(
        conflict.message,
        format!(
            "standing runtime checkpoint publish conflict for `tenant/program/view` at epoch {}",
            loser.logical_epoch
        )
    );

    let loser_record_path = ObjectPath::from(format!("{run_prefix}/{}", loser_key.as_str()));
    let loser_bytes = s3
        .get(&loser_record_path)
        .await
        .expect("stale loser checkpoint record must have reached local S3")
        .bytes()
        .await
        .unwrap();
    let persisted_loser =
        checkpoint_record::decode(&loser_bytes, state.max_standing_runtime_state_payload_bytes)
            .unwrap();
    assert_eq!(
        persisted_loser.checkpoint.logical_epoch,
        loser.logical_epoch
    );
    assert_eq!(
        persisted_loser.checkpoint.state_root.content_hash,
        loser.state_root.content_hash
    );
    let loser_state_path = ObjectPath::from(format!(
        "{run_prefix}/{}",
        ObjectKey::standing_runtime_state_payload(
            &loser.identity.tenant_id,
            &loser.identity.program_id,
            view_id,
            loser.logical_epoch,
            &loser.state_root.content_hash,
        )
        .unwrap()
        .as_str()
    ));
    assert!(!s3
        .get(&loser_state_path)
        .await
        .expect("stale loser state payload must have reached local S3")
        .bytes()
        .await
        .unwrap()
        .is_empty());

    let active_pointer = meta
        .read_standing_runtime_checkpoint(
            &baseline.identity.tenant_id,
            &baseline.identity.program_id,
            view_id,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(active_pointer, winner_pointer);
    assert_eq!(active_pointer.logical_epoch, winner.logical_epoch);
    assert_eq!(active_pointer.previous_checkpoint_key, baseline_key);

    // A fresh ApiState in this test process reads the winner from S3; this is not an OS restart.
    let recovered = test_api_state_with_store(
        Arc::new(PrefixStore::new(
            Arc::clone(&s3),
            ObjectPath::from(run_prefix),
        )),
        "test-owner-recovered",
        false,
    )
    .await
    .with_meta_store(meta as Arc<dyn MetaStore>);
    let recovered_record =
        read_latest_standing_runtime_checkpoint(&recovered, &baseline.identity, view_id)
            .await
            .unwrap()
            .expect("authoritative recovery must hydrate the winner from local S3");
    assert_eq!(
        recovered_record.checkpoint.logical_epoch,
        winner.logical_epoch
    );
    assert_eq!(
        recovered_record.checkpoint.state_root.content_hash,
        winner.state_root.content_hash
    );
    assert!(recovered_record.checkpoint.state_payload.is_some());
    drop(recovered);
    drop(state);
    let cleanup = delete_owned_s3_prefix(scoped_store.as_ref()).await;
    eprintln!(
        "{}",
        json!({"owned_prefix_cleanup_ok":cleanup.is_ok(), "error":cleanup.as_ref().err()})
    );
    assert!(cleanup.is_ok(), "owned prefix cleanup failed: {cleanup:?}");
}

async fn delete_owned_s3_prefix(store: &dyn ObjectStore) -> Result<(), String> {
    let mut objects = store.list(None);
    let mut paths = Vec::new();
    while let Some(item) = objects.next().await {
        paths.push(item.map_err(|error| error.to_string())?.location);
    }
    drop(objects);
    for path in paths {
        store
            .delete(&path)
            .await
            .map_err(|error| error.to_string())?;
    }
    if let Some(item) = store.list(None).next().await {
        return match item {
            Ok(_) => Err("owned prefix still contains an object".to_string()),
            Err(error) => Err(error.to_string()),
        };
    }
    Ok(())
}

#[tokio::test]
async fn owned_prefix_cleanup_does_not_remove_neighbors() {
    let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let owned = ObjectPath::from("root/run-1/item");
    let neighbor = ObjectPath::from("root/run-10/item");
    let outside = ObjectPath::from("other/item");
    for path in [&owned, &neighbor, &outside] {
        inner
            .put(path, object_store::PutPayload::from_static(b"value"))
            .await
            .unwrap();
    }
    let scoped = PrefixStore::new(Arc::clone(&inner), ObjectPath::from("root/run-1"));
    delete_owned_s3_prefix(&scoped).await.unwrap();
    assert!(matches!(
        inner.get(&owned).await,
        Err(object_store::Error::NotFound { .. })
    ));
    assert!(inner.get(&neighbor).await.is_ok());
    assert!(inner.get(&outside).await.is_ok());
}

fn required_local_env(name: &str) -> String {
    let value = std::env::var(name).unwrap_or_else(|_| panic!("{name} is required"));
    assert!(!value.trim().is_empty(), "{name} must not be empty");
    value
}

#[tokio::test]
#[ignore = "requires explicit isolated local Floci S3 endpoint, bucket, and prefix"]
async fn sourcefree_published_dag_observes_local_s3_reads_across_api_states() {
    run_sourcefree_s3_observation(false).await;
}

#[tokio::test]
#[ignore = "requires explicit isolated local Floci S3 endpoint, bucket, and prefix"]
async fn sourcefree_published_dag_compares_foyer_off_and_on() {
    run_sourcefree_s3_observation(false).await;
    run_sourcefree_s3_observation(true).await;
}

async fn run_sourcefree_s3_observation(cache_enabled: bool) {
    use futures::FutureExt as _;
    let endpoint = required_local_env(ENDPOINT_ENV);
    let bucket = required_local_env(BUCKET_ENV);
    let prefix = required_local_env(PREFIX_ENV);
    let addr = endpoint
        .strip_prefix("http://")
        .and_then(|authority| authority.parse::<std::net::SocketAddr>().ok())
        .expect("endpoint must be explicit loopback HTTP socket");
    assert!(addr.ip().is_loopback());
    for key in [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
    ] {
        assert!(
            std::env::var(key)
                .ok()
                .is_none_or(|value| value.trim().is_empty()),
            "proxy environment is not permitted"
        );
    }
    let prefix = prefix.trim_matches('/');
    assert!(!prefix.is_empty());
    let run_prefix = format!(
        "{prefix}/dag-{}-{}-{}",
        if cache_enabled { "on" } else { "off" },
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    eprintln!("owned local S3 test prefix: {run_prefix}");
    let s3: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_region("us-east-1")
            .with_bucket_name(bucket)
            .with_access_key_id("local-test-access-key")
            .with_secret_access_key("local-test-secret-key")
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()
            .unwrap(),
    );
    let scoped: Arc<dyn ObjectStore> = Arc::new(PrefixStore::new(s3, ObjectPath::from(run_prefix)));
    let counts = ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(CountingObjectStore::new(scoped, counts.clone()));
    let cache_dir = cache_enabled.then(|| tempfile::tempdir().unwrap());
    let mut cache: Option<Arc<materialized_read_cache::MaterializedReadCache>> = None;
    let mut cache_intermediate_close_error: Option<String> = None;
    let test_result = std::panic::AssertUnwindSafe(async {
    let mut state = test_public_api_state_with_store(store.clone(), "s3-dag-owner", false).await;
    if let Some(dir) = &cache_dir {
        let opened = Arc::new(materialized_read_cache::MaterializedReadCache::open(
            materialized_read_cache::MaterializedReadCacheConfig {
                directory: dir.path().to_owned(), memory_bytes: 1024 * 1024, disk_bytes: 8 * 1024 * 1024,
            },
        ).await.unwrap());
        state = state.with_materialized_read_cache(opened.clone());
        cache = Some(opened);
    }
    let meta = Arc::clone(state.meta_store.as_ref().unwrap());
    let router = app(state.clone());
    for body in [
        json!({"view_id":"dag_base","sql":"VALUES (1), (1), (CAST(NULL AS BIGINT))"}),
            json!({"view_id":"dag_top","input_relation_id":"dag_base","input_relation_version":"v1","sql":"SELECT column1 FROM dag_base","response_formats":["json","arrow"]}),
    ] {
        let (status, response) = call_json(&router, Method::POST, "/v1/views", body).await;
        assert_eq!(status, StatusCode::CREATED, "{response}");
    }
    for view in ["dag_base", "dag_top"] {
        assert!(meta
            .read_standing_runtime_checkpoint("default", view, view)
            .await
            .unwrap()
            .is_none());
    }
    let observe =
        |label: &str, elapsed: std::time::Duration, before: (usize, usize, usize, u64, LogicalObjectStoreCounts)| {
            let logical = counts.logical_snapshot();
            let paths = counts.get_paths();
            let gets = paths.len();
            let mut get_prefixes = std::collections::BTreeMap::<String, usize>::new();
            for path in &paths[before.0..] {
                let prefix = path.split('/').take(2).collect::<Vec<_>>().join("/");
                *get_prefixes.entry(prefix).or_default() += 1;
            }
            let lists = counts.list_prefixes().len();
            let sizes = counts.get_object_bytes();
            let size_sum: u64 = sizes.iter().map(|(_, size)| *size).sum();
            eprintln!(
                "{}",
                json!({"stage":label, "cache_mode":if cache_enabled {"on"} else {"off"},
            "cache_memory_bytes":if cache_enabled {1024 * 1024} else {0},
            "cache_disk_bytes":if cache_enabled {8 * 1024 * 1024} else {0},
            "get_path_prefix_histogram":get_prefixes,
            "wall_elapsed_ns":elapsed.as_nanos().to_string(),
            "payload_get_attempts":gets - before.0, "list_method_calls":lists - before.1,
            "successful_get_metadata_entries":sizes.len() - before.2,
            "successful_get_full_object_metadata_size_sum":size_sum - before.3,
            "put_attempts":logical.put_attempts.checked_sub(before.4.put_attempts).expect("counter reset"),
            "put_attempt_bytes":logical.put_attempt_bytes.checked_sub(before.4.put_attempt_bytes).expect("counter reset"),
            "head_attempts":logical.head_attempts.checked_sub(before.4.head_attempts).expect("counter reset"),
            "logical_get_attempts":logical.get_attempts.checked_sub(before.4.get_attempts).expect("counter reset"),
            "logical_list_calls":logical.list_calls.checked_sub(before.4.list_calls).expect("counter reset"),
            "logical_list_offset_calls":logical.list_offset_calls.checked_sub(before.4.list_offset_calls).expect("counter reset"),
            "logical_list_delimiter_calls":logical.list_delimiter_calls.checked_sub(before.4.list_delimiter_calls).expect("counter reset"),
            "delete_stream_calls":logical.delete_stream_calls.checked_sub(before.4.delete_stream_calls).expect("counter reset"),
            "delete_paths_consumed":logical.delete_paths_consumed.checked_sub(before.4.delete_paths_consumed).expect("counter reset"),
            "copy_attempts":logical.copy_attempts.checked_sub(before.4.copy_attempts).expect("counter reset"),
            "multipart_starts":logical.multipart_starts.checked_sub(before.4.multipart_starts).expect("counter reset"),
            "delivered_bytes":null,
            "sdk_retries":null,"cpu":null,"rss":null})
            );
        };
    let snap = || {
        let sizes = counts.get_object_bytes();
        (
            counts.get_paths().len(),
            counts.list_prefixes().len(),
            sizes.len(),
            sizes.iter().map(|(_, size)| *size).sum::<u64>(),
            counts.logical_snapshot(),
        )
    };
    let expected = vec![
        json!({"column1":1}),
        json!({"column1":1}),
        json!({"column1":null}),
    ];
    let check_rows = |body: Value| {
        let mut actual = body["rows"].as_array().unwrap().clone();
        let mut expected = expected.clone();
        actual.sort_by_key(Value::to_string);
        expected.sort_by_key(Value::to_string);
        assert_eq!(actual, expected);
    };
    let before = snap();
    let started = std::time::Instant::now();
    let result = sourcefree_dag_query_until_complete(&router, "dag_top").await;
    observe("initial_compute", started.elapsed(), before);
    check_rows(result);
    let base = meta
        .read_standing_runtime_checkpoint("default", "dag_base", "dag_base")
        .await
        .unwrap()
        .unwrap();
    assert!(base.no_input_cut.is_some());
    assert!(!base.output_manifest_refs.is_empty());
    let top = meta
        .read_standing_runtime_checkpoint("default", "dag_top", "dag_top")
        .await
        .unwrap()
        .unwrap();
    assert!(top.no_input_cut.is_none());
    assert!(top
        .published_input_bootstrap
        .as_ref()
        .is_some_and(|progress| progress.is_complete()));
    let active = read_test_active_view(&state, "dag_top").await.unwrap();
    let record = read_latest_standing_runtime_checkpoint(
        &state,
        active_standing_runtime_identity(&active).unwrap(),
        "dag_top",
    )
    .await
    .unwrap()
    .unwrap();
    let control = meta
        .read_view_bootstrap("default", "dag_top", "dag_top")
        .await
        .unwrap()
        .unwrap();
    let binding = view_admission::published_relation_binding_for_active_view(&active)
        .unwrap()
        .unwrap();
    demand_materialization::validate_source_free_completed_control(
        &control, &active, &record, &binding,
    )
    .unwrap();
    let before = snap();
    let started = std::time::Instant::now();
    let result = sourcefree_dag_query_until_complete(&router, "dag_top").await;
    observe("same_state_reuse", started.elapsed(), before);
    check_rows(result);
    assert_eq!(
        meta.read_standing_runtime_checkpoint("default", "dag_top", "dag_top")
            .await
            .unwrap()
            .unwrap(),
        top
    );
    drop(router);
    drop(state);
    if let Some(old) = cache.as_ref().cloned() {
        cache_intermediate_close_error = Some("cache close before reopen did not complete".into());
        if let Err(error) = old.close().await {
            cache_intermediate_close_error = Some(error.to_string());
            panic!("cache close before reopen failed: {error}");
        }
        cache_intermediate_close_error = None;
        drop(cache.take());
        drop(old);
        let dir = cache_dir.as_ref().unwrap();
        cache = Some(Arc::new(materialized_read_cache::MaterializedReadCache::open(
            materialized_read_cache::MaterializedReadCacheConfig {
                directory: dir.path().to_owned(), memory_bytes: 1024 * 1024, disk_bytes: 8 * 1024 * 1024,
            },
        ).await.unwrap()));
    }
    let before = snap();
    let started = std::time::Instant::now();
    let mut restarted = restart_test_api_state_with_store(
        meta.clone(),
        "s3-dag-owner".into(),
        store.clone(),
        "s3-dag-cold",
        false,
    )
    .await;
    observe("cold_state_construction", started.elapsed(), before);
    if let Some(opened) = &cache {
        restarted = restarted.with_materialized_read_cache(opened.clone());
    }
    let before = snap();
    let started = std::time::Instant::now();
    let result = sourcefree_dag_query_until_complete(&app(restarted.clone()), "dag_top").await;
    observe("cold_first_query_same_process", started.elapsed(), before);
    check_rows(result);
    assert_eq!(
        meta.read_standing_runtime_checkpoint("default", "dag_top", "dag_top")
            .await
            .unwrap()
            .unwrap(),
        top
    );
        // These checks are outside every measured interval.
        for view in ["dag_base", "dag_top"] {
            let active = read_test_active_view(&restarted, view).await.unwrap();
            let checkpoint = read_latest_standing_runtime_checkpoint(
                &restarted,
                active_standing_runtime_identity(&active).unwrap(),
                view,
            )
            .await
            .unwrap()
            .unwrap();
            let body_key = &checkpoint.checkpoint.state_root.object_key;
            assert!(body_key.ends_with(".state-payload.arrow"));
            let body = store
                .get(&ObjectPath::from(body_key.clone()))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            assert!(body.starts_with(&[255; 4]));
            let decoded = checkpoint_arrow::decode(
                &body,
                restarted.max_standing_runtime_state_payload_bytes,
            )
            .unwrap();
            assert_eq!(decoded.view_id, view);
            assert_eq!(decoded.logical_epoch, checkpoint.checkpoint.logical_epoch);
            assert_eq!(Some(decoded.payload), checkpoint.checkpoint.state_payload);
        }
        let response = app(restarted.clone())
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/views/dag_top/query")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "application/vnd.apache.arrow.stream")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get(header::CONTENT_TYPE).unwrap(), "application/vnd.apache.arrow.stream");
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let reader =
            arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
        assert_eq!(reader.schema().fields().len(), 1);
        let field = reader.schema().field(0).clone();
        assert_eq!(field.name(), "column1");
        assert_eq!(field.data_type(), &arrow::datatypes::DataType::Int64);
        assert!(field.is_nullable());
        let mut values = Vec::new();
        for batch in reader {
            let batch = batch.unwrap();
            let array = batch.column(0).as_any().downcast_ref::<arrow::array::Int64Array>().unwrap();
            for i in 0..array.len() {
                values.push(if arrow::array::Array::is_null(array, i) { None } else { Some(array.value(i)) });
            }
        }
        values.sort();
        assert_eq!(values, vec![None, Some(1), Some(1)]);
    }).catch_unwind().await;
    let cache_close_result = if let Some(opened) = cache.take() {
        let result = opened.close().await.map_err(|error| error.to_string());
        drop(opened);
        result
    } else {
        Ok(())
    };
    let cache_dir_result = if let Some(dir) = cache_dir {
        dir.close().map_err(|error| error.to_string())
    } else {
        Ok(())
    };
    eprintln!(
        "{}",
        json!({"cache_close_ok":cache_intermediate_close_error.is_none() && cache_close_result.is_ok(),
            "cache_intermediate_close_error":cache_intermediate_close_error.as_ref(),
            "cache_cleanup_close_ok":cache_close_result.is_ok(),
            "cache_cleanup_close_error":cache_close_result.as_ref().err(),
            "cache_dir_cleanup_ok":cache_dir_result.is_ok(),
            "cache_close_error":cache_intermediate_close_error.as_ref().or_else(|| cache_close_result.as_ref().err()),
            "cache_dir_cleanup_error":cache_dir_result.as_ref().err(), "foyer_disk_hit_proven":false})
    );
    let cleanup_result = delete_owned_s3_prefix(store.as_ref()).await;
    eprintln!(
        "{}",
        json!({"owned_prefix_cleanup_ok":cleanup_result.is_ok(), "error":cleanup_result.as_ref().err()})
    );
    if let Err(panic) = test_result {
        std::panic::resume_unwind(panic);
    }
    assert!(
        cache_close_result.is_ok(),
        "cache close failed: {cache_close_result:?}"
    );
    assert!(
        cache_dir_result.is_ok(),
        "cache directory cleanup failed: {cache_dir_result:?}"
    );
    assert!(
        cleanup_result.is_ok(),
        "owned prefix cleanup failed: {cleanup_result:?}"
    );
}
