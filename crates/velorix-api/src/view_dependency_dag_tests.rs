use super::*;
use crate::example_fixtures::public_relation_registration;
use axum::http::Method;
use tower::ServiceExt;
use velorix_control::meta_admin::InMemoryMetaStore;
use velorix_core::relation::*;

async fn post(router: &Router, path: &str, body: Value, expected: StatusCode) -> Value {
    let (status, value) = post_unchecked(router, path, body).await;
    assert_eq!(status, expected, "{path}: {value}");
    value
}

async fn post_unchecked(router: &Router, path: &str, body: Value) -> (StatusCode, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(path)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    (status, value)
}

fn catalog(name: &str) -> VelorixRelationCatalogV1 {
    VelorixRelationCatalogV1::from_relation_schema(
        VelorixRelationSchemaV1 {
            relation_id: name.into(),
            relation_name: name.into(),
            relation_version: "v1".into(),
            columns: ["item", "reading", "delta"]
                .into_iter()
                .enumerate()
                .map(|(ordinal, name)| RelationColumnV1 {
                    column_id: name.into(),
                    name: name.into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: name == "reading",
                    ordinal: ordinal as u32,
                    semantic_role: if name == "delta" {
                        RelationSemanticRoleV1::Weight
                    } else {
                        RelationSemanticRoleV1::Value
                    },
                })
                .collect(),
            primary_key_column_ids: Vec::new(),
            weight_column_id: "delta".into(),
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

#[tokio::test]
async fn active_view_read_snapshot_reuses_validated_records_and_refreshes_per_operation() {
    let counts = crate::tests::ObjectStoreAccessCounts::default();
    let store: Arc<dyn ObjectStore> = Arc::new(crate::tests::CountingObjectStore::new(
        Arc::new(object_store::memory::InMemory::new()),
        counts.clone(),
    ));
    let cache_dir = tempfile::tempdir().unwrap();
    let cache = Arc::new(
        materialized_read_cache::MaterializedReadCache::open(
            materialized_read_cache::MaterializedReadCacheConfig {
                directory: cache_dir.path().to_owned(),
                memory_bytes: 1024 * 1024,
                disk_bytes: 8 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let state = crate::tests::test_api_state_with_store(store, "snapshot-owner", false).await;
    let meta_store = Arc::new(InMemoryMetaStore::default());
    let state = state.with_meta_store(meta_store.clone());
    meta_store
        .import_active_view_registry(ImportActiveViewRegistryRequestV1 {
            scope: view_dependencies::active_view_registry_scope(&state),
            records: vec![],
        })
        .await
        .unwrap();
    let router = app(state.clone());
    post(
        &router,
        "/v1/relations",
        public_relation_registration(&catalog("snapshot_source")),
        StatusCode::CREATED,
    )
    .await;
    post(
        &router,
        "/v1/views",
        json!({
            "view_id":"snapshot_view",
            "input_relation_id":"snapshot_source",
            "input_relation_version":"v1",
            "sql":"SELECT item, reading FROM snapshot_source WHERE reading IS NOT NULL",
            "response_formats":["json"]
        }),
        StatusCode::CREATED,
    )
    .await;
    post(
        &router,
        "/v1/relations",
        public_relation_registration(&catalog("unrelated_source")),
        StatusCode::CREATED,
    )
    .await;
    post(
        &router,
        "/v1/views",
        json!({
            "view_id":"unrelated_view",
            "input_relation_id":"unrelated_source",
            "input_relation_version":"v1",
            "sql":"SELECT item, reading FROM unrelated_source WHERE reading IS NOT NULL",
            "response_formats":["json"]
        }),
        StatusCode::CREATED,
    )
    .await;
    let state = state.with_materialized_read_cache(cache.clone());

    counts.clear();
    let first = ActiveViewReadSnapshot::load(&state).await.unwrap();
    for _ in 0..3 {
        view_dependency_edges_from_snapshot(first.views()).unwrap();
    }
    assert!(counts.list_prefixes().is_empty());
    let paths = counts.get_paths();
    assert_eq!(
        paths
            .iter()
            .filter(|path| path.ends_with("active.json"))
            .count(),
        0,
        "mutable active pointers are served by one Meta snapshot"
    );
    assert_eq!(
        paths
            .iter()
            .filter(|path| path.contains("spec-sha256"))
            .count(),
        2
    );

    let active = first.views().first().unwrap();
    view_dependencies::update_active_view_lifecycle_admin(
        &state,
        "snapshot_view",
        &active.spec_hash,
        MaterializedViewLifecycleStatus::standing_runtime_deploying(None),
    )
    .await
    .unwrap();
    counts.clear();
    let second = ActiveViewReadSnapshot::load(&state).await.unwrap();
    assert_eq!(
        second.views()[0].lifecycle.deployment_status,
        MaterializedViewDeploymentStatus::Deploying
    );
    assert!(counts.list_prefixes().is_empty());
    assert_eq!(
        counts
            .get_paths()
            .iter()
            .filter(|path| path.ends_with("active.json"))
            .count(),
        0,
        "next operation sees the external Meta update without an S3 pointer read"
    );
    assert_eq!(
        counts
            .get_paths()
            .iter()
            .filter(|path| path.contains("spec-sha256"))
            .count(),
        0,
        "a second operation must reuse only the immutable spec bytes"
    );
    let error = demand_materialization::demand_root_from_snapshot(active, &second).unwrap_err();
    assert!(error.message.contains("changed after it was read"));

    let registry = state.view_registry().unwrap();
    let record = second.records.get("snapshot_view").unwrap().record.clone();
    let key =
        active_view_spec_cache_key(&state, &registry, &record.view_id, &record.spec_hash).unwrap();
    let mut other_authority = key.clone();
    other_authority.store_id.push_str("-other");
    let mut other_namespace = key.clone();
    other_namespace.namespace.push_str("-other");
    assert!(cache
        .get(&other_authority, |_| Ok::<(), ()>(()))
        .await
        .is_none());
    assert!(cache
        .get(&other_namespace, |_| Ok::<(), ()>(()))
        .await
        .is_none());

    // A corrupt cache entry is discarded and refetched from the authoritative
    // immutable object; it can never be returned as a spec.
    cache
        .insert(key, b"corrupt cached spec".to_vec(), |_| Ok::<(), ()>(()))
        .unwrap();
    counts.clear();
    let recovered = ActiveViewReadSnapshot::load(&state).await.unwrap();
    assert_eq!(recovered.views()[0].spec.view_id, "snapshot_view");
    assert_eq!(
        counts
            .get_paths()
            .iter()
            .filter(|path| path.contains("spec-sha256"))
            .count(),
        1,
        "corrupt cached bytes must miss and reload the verified spec"
    );

    counts.clear();
    let closure = ActiveViewReadSnapshot::load_demand_closure(&state, "snapshot_view")
        .await
        .unwrap();
    assert_eq!(closure.views().len(), 1);
    assert_eq!(closure.views()[0].spec.view_id, "snapshot_view");
    assert!(counts.list_prefixes().is_empty());
    assert!(counts
        .get_paths()
        .iter()
        .all(|path| !path.ends_with("active.json")));
    assert_eq!(
        counts
            .get_paths()
            .iter()
            .filter(|path| path.contains("spec-sha256"))
            .count(),
        0
    );

    // Query entry points take a new Meta snapshot while resolving unchanged
    // immutable specs through the validated Foyer cache.
    counts.clear();
    let queried = view_dependencies::read_active_cached(&state, "snapshot_view")
        .await
        .unwrap();
    assert_eq!(
        queried.lifecycle.deployment_status,
        MaterializedViewDeploymentStatus::Deploying
    );
    assert_eq!(
        counts
            .get_paths()
            .iter()
            .filter(|path| path.ends_with("active.json"))
            .count(),
        0,
        "every request refreshes mutable records from Meta, not S3"
    );
    assert_eq!(
        counts
            .get_paths()
            .iter()
            .filter(|path| path.contains("spec-sha256"))
            .count(),
        0,
        "an unchanged immutable spec should reuse the validated cache"
    );

    let mut refreshed_spec = second.views()[0].spec.clone();
    refreshed_spec.sql.push_str(" /* next request spec */");
    let refreshed_spec_hash = view_spec_hash(&refreshed_spec).unwrap();
    let versioned = second.records.get("snapshot_view").unwrap();
    let previous_runtime = versioned.record.runtime.as_ref().unwrap();
    let refreshed_runtime = view_admission::materialized_view_runtime_binding_for_spec(
        &[catalog("snapshot_source")],
        &refreshed_spec,
        &previous_runtime.input_bindings,
        None,
        velorix_runtime::materialized_view_runtime::RuntimeResourceLimits::default(),
    )
    .unwrap();
    registry
        .register_with_api_metadata_runtime_execution(
            &refreshed_spec,
            versioned.record.api.clone(),
            refreshed_runtime,
            versioned.record.lifecycle.clone(),
        )
        .await
        .unwrap();
    let mut refreshed_record = versioned.record.clone();
    refreshed_record.spec_hash = refreshed_spec_hash.clone();
    assert!(matches!(
        meta_store
            .compare_exchange_active_view_record(CompareExchangeActiveViewRecordRequestV1 {
                scope: view_dependencies::active_view_registry_scope(&state),
                view_id: "snapshot_view".into(),
                expected_generation: versioned.generation,
                record: refreshed_record,
                owner: None,
            })
            .await
            .unwrap(),
        CompareExchangeActiveViewRecordOutcomeV1::Updated(_)
    ));
    counts.clear();
    let (refreshed, _) = ActiveViewReadSnapshot::load_one(&state, "snapshot_view")
        .await
        .unwrap();
    assert_eq!(refreshed.spec_hash, refreshed_spec_hash);
    assert_eq!(refreshed.spec.sql, refreshed_spec.sql);
    assert_eq!(
        counts
            .get_paths()
            .iter()
            .filter(|path| path.contains("spec-sha256"))
            .count(),
        1,
        "the next request follows a changed Meta spec hash and loads its immutable spec"
    );
    cache.close().await.unwrap();
}
