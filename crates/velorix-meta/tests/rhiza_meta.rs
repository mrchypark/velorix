#![cfg(feature = "rhiza-backend")]

use tempfile::tempdir;
use velorix_meta::rhiza_kv::RhizaKvStore;
use velorix_meta::rhiza_meta::RhizaKvMetaStore;
use velorix_meta::{
    AcquirePartitionAuthorityOutcome, AcquirePartitionAuthorityRequest,
    AcquireRelationPartitionAuthorityOutcome, AcquireRelationPartitionAuthorityRequest,
    AcquireStandingRuntimeOwnerOutcome, AcquireStandingRuntimeOwnerRequest,
    ActiveViewRegistryReadRequestV1, ActiveViewRegistryScopeV1,
    CaptureRelationIngestSourceCutsRequest, CommitIngestRangeOutcome,
    ImportActiveViewRegistryRequestV1, IngestRangeReservation, IngestSourceRelationIdentityV1,
    MetaStore, PartitionAuthorityKey, PartitionCheckpointPointer, PublishIngestReservationOutcome,
    PublishPartitionCheckpointPointerRequest, PublishRelationIngestReservationRequest,
    PublishStandingRuntimeCheckpointOutcome, PublishStandingRuntimeCheckpointRequest,
    ReacquireStandingRuntimeOwnerRequest, RelationPartitionAuthorityKey, ReserveIngestRangeOutcome,
    ReserveRelationAuthoritativeIngestRangeRequest, StandingRuntimeCheckpointPointer,
    StandingRuntimeOwnerToken, StoreRelationCatalogOutcome,
};
use velorix_storage::materialized_view_registry::ActiveMaterializedViewRecord;

mod common;

#[tokio::test]
async fn active_view_registry_survives_rhiza_sql_restart() {
    let directory = tempdir().unwrap();
    let store = RhizaKvMetaStore::open(directory.path().display().to_string(), "active-registry")
        .await
        .unwrap();
    let scope = ActiveViewRegistryScopeV1 {
        authority_store_id: "store-a".into(),
        namespace: "namespace-a".into(),
    };
    let record = ActiveMaterializedViewRecord {
        schema_version: 3,
        view_id: "view-a".into(),
        spec_hash: "sha256:spec".into(),
        execution_mode: None,
        api: None,
        artifact: None,
        runtime: None,
        lifecycle: None,
    };
    store
        .import_active_view_registry(ImportActiveViewRegistryRequestV1 {
            scope: scope.clone(),
            records: vec![record.clone()],
        })
        .await
        .unwrap();
    drop(store);

    let reopened =
        RhizaKvMetaStore::open(directory.path().display().to_string(), "active-registry")
            .await
            .unwrap();
    let snapshot = reopened
        .read_active_view_registry_snapshot(ActiveViewRegistryReadRequestV1 { scope })
        .await
        .unwrap();
    assert!(snapshot.imported);
    assert_eq!(snapshot.records.len(), 1);
    assert_eq!(snapshot.records[0].generation, 1);
    assert_eq!(snapshot.records[0].record, record);
}

fn standing_runtime_checkpoint_pointer(
    epoch: u64,
    hash_seed: &str,
) -> StandingRuntimeCheckpointPointer {
    let hash = format!("{hash_seed:0<64}");
    StandingRuntimeCheckpointPointer {
        no_input_cut: None,
        tenant_id: "tenant".to_string(),
        program_id: "program".to_string(),
        view_id: "view".to_string(),
        checkpoint_key: format!(
            "v1/standing-runtime-checkpoints/tenant/program/view/epochs/{epoch:020}/sha256/{hash}.checkpoint.arrow"
        ),
        logical_epoch: epoch,
        content_hash: format!("sha256:{hash}"),
        manifest_hash: format!("sha256:{hash}"),
        output_manifest_refs: Vec::new(),
        bootstrap_generation: 0,
        plan_hash: String::new(),
        coverage_hash: String::new(),
        input_coverage: None,
        published_input_bootstrap: None,
        previous_checkpoint_key: String::new(),
        previous_manifest_hash: String::new(),
    }
}

fn standing_runtime_owner_token(
    claim: velorix_meta::StandingRuntimeOwnerClaim,
) -> StandingRuntimeOwnerToken {
    StandingRuntimeOwnerToken {
        tenant_id: claim.tenant_id,
        program_id: claim.program_id,
        view_id: claim.view_id,
        owner_id: claim.owner_id,
        owner_epoch: claim.owner_epoch,
    }
}

fn reservation() -> IngestRangeReservation {
    IngestRangeReservation {
        stream_id: "orders-stream".into(),
        partition_id: 0,
        start_offset_inclusive: 0,
        end_offset_exclusive: 10,
        batch_key: "orders-batch-0".into(),
        payload_digest: "sha256:payload".into(),
        relation_id: "orders".into(),
        relation_version: "v1".into(),
        schema_fingerprint: "sha256:schema".into(),
        writer_epoch: 1,
    }
}

#[tokio::test]
async fn catalog_reserve_commit_and_reopen_are_durable() {
    let directory = tempdir().unwrap();
    let path = directory.path().display().to_string();
    let store = RhizaKvMetaStore::open(path.clone(), "meta-a")
        .await
        .unwrap();
    let capabilities = store.read_meta_store_capabilities().await.unwrap();
    assert_eq!(
        capabilities.standing_runtime_fencing.backend_name,
        "rhiza-kv"
    );
    assert!(
        capabilities
            .standing_runtime_fencing
            .durable_monotonic_owner_epoch
    );
    assert!(
        !capabilities
            .standing_runtime_fencing
            .authoritative_backend_time
    );
    assert!(
        !capabilities
            .standing_runtime_fencing
            .bounded_wall_clock_failover
    );
    assert!(
        !capabilities
            .standing_runtime_fencing
            .production_multi_writer_safe
    );
    assert!(capabilities.partition_authority.durable_across_restart);
    assert!(!capabilities.partition_authority.production_safe);
    assert_eq!(
        capabilities.partition_authority.authority_clock_kind,
        velorix_meta::ROOT_CAS_AUTHORITY_CLOCK_KIND,
    );
    assert!(
        capabilities
            .standing_runtime_fencing
            .multi_writer_fencing_safe
    );
    assert!(
        !capabilities
            .standing_runtime_fencing
            .production_multi_writer_safe
    );
    let catalog = common::orders_relation_catalog("v1");

    assert_eq!(
        store.store_relation_catalog(catalog.clone()).await.unwrap(),
        StoreRelationCatalogOutcome::Created
    );
    let range = reservation();
    assert_eq!(
        store.reserve_ingest_range(range.clone()).await.unwrap(),
        ReserveIngestRangeOutcome::Reserved
    );
    assert_eq!(
        store.commit_ingest_range(range.clone()).await.unwrap(),
        CommitIngestRangeOutcome::Committed
    );
    drop(store);

    let reopened = RhizaKvMetaStore::open(path, "meta-a").await.unwrap();
    let batch = reopened
        .read_demand_metadata_batch(velorix_meta::ReadDemandMetadataBatchRequest {
            source_cuts: None,
            relation_catalogs: vec![velorix_meta::DemandRelationCatalogLookup {
                relation_id: "orders".into(),
                relation_version: "v1".into(),
            }],
            standing_runtime_checkpoint: None,
        })
        .await
        .unwrap();
    assert_eq!(batch.relation_catalogs, vec![catalog.clone()]);
    assert_eq!(
        reopened
            .read_relation_catalog("orders", "v1")
            .await
            .unwrap(),
        catalog
    );
    assert_eq!(
        reopened.reserve_ingest_range(range.clone()).await.unwrap(),
        ReserveIngestRangeOutcome::Duplicate
    );
    assert_eq!(
        reopened.commit_ingest_range(range).await.unwrap(),
        CommitIngestRangeOutcome::Duplicate
    );
}

#[tokio::test]
async fn concurrent_clients_single_native_node_fence_the_other() {
    let directory = tempdir().unwrap();
    let path = directory.path().display().to_string();
    let kv = RhizaKvStore::open(path, "meta-b").await.unwrap();
    // Construct two separate RhizaKvMetaStore wrappers with independent
    // stripes/tick_lock so concurrent writes exercise real Rhiza SQL CAS races.
    let first = RhizaKvMetaStore::new(kv.clone());
    let second = RhizaKvMetaStore::new(kv);
    let request = |owner: &str| AcquireStandingRuntimeOwnerRequest {
        tenant_id: "tenant".into(),
        program_id: "program".into(),
        view_id: "view".into(),
        owner_id: owner.into(),
        ttl_ms: 30_000,
    };

    let (left, right) = tokio::join!(
        first.acquire_standing_runtime_owner(request("owner-a")),
        second.acquire_standing_runtime_owner(request("owner-b")),
    );
    let outcomes = [left.unwrap(), right.unwrap()];
    let acquired = outcomes
        .iter()
        .find_map(|outcome| match outcome {
            AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => {
                Some(standing_runtime_owner_token(claim.clone()))
            }
            _ => None,
        })
        .unwrap();
    let renewed = first
        .renew_standing_runtime_owner(acquired.clone(), 30_000)
        .await
        .unwrap();
    assert_eq!(standing_runtime_owner_token(renewed), acquired);
    let mut foreign = acquired.clone();
    foreign.owner_id = "foreign".into();
    assert!(matches!(
        second.renew_standing_runtime_owner(foreign, 30_000).await,
        Err(velorix_meta::MetaStoreError::StandingRuntimeOwnerMismatch)
    ));
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, AcquireStandingRuntimeOwnerOutcome::Acquired(_)))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, AcquireStandingRuntimeOwnerOutcome::Conflict(_)))
            .count(),
        1
    );
}

#[tokio::test]
async fn explicit_standing_owner_reacquire_advances_epoch_and_cas_fences_stale_claim() {
    let directory = tempdir().unwrap();
    let store = RhizaKvMetaStore::open(
        directory.path().display().to_string(),
        "meta-standing-reacquire",
    )
    .await
    .unwrap();
    let scope = AcquireStandingRuntimeOwnerRequest {
        tenant_id: "tenant".into(),
        program_id: "program".into(),
        view_id: "view".into(),
        owner_id: "process-a-nonce".into(),
        ttl_ms: 30_000,
    };
    let endpoint_a = "https://runtime.example".to_string();
    let initial = match store
        .acquire_standing_runtime_owner_with_endpoint(scope.clone(), endpoint_a.clone())
        .await
        .unwrap()
    {
        AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => claim,
        other => panic!("unexpected initial owner result: {other:?}"),
    };

    let mut competing_request = scope.clone();
    competing_request.owner_id = "process-b-nonce".into();
    assert!(matches!(
        store
            .acquire_standing_runtime_owner_with_endpoint(
                competing_request.clone(),
                "https://runtime.example".into(),
            )
            .await
            .unwrap(),
        AcquireStandingRuntimeOwnerOutcome::Conflict(current)
            if current == initial
    ));

    let reacquire = |owner_id: &str, owner_endpoint: &str| ReacquireStandingRuntimeOwnerRequest {
        expected_current: initial.clone(),
        owner_id: owner_id.into(),
        owner_endpoint: owner_endpoint.into(),
        ttl_ms: 30_000,
    };
    let second_store = store.clone();
    let (left, right) = tokio::join!(
        store.reacquire_standing_runtime_owner(reacquire(
            "process-b-nonce",
            "https://runtime.example",
        )),
        second_store.reacquire_standing_runtime_owner(reacquire(
            "process-c-nonce",
            "https://runtime.example",
        )),
    );
    let outcomes = [left.unwrap(), right.unwrap()];
    let winner = outcomes
        .iter()
        .find_map(|outcome| match outcome {
            AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => Some(claim.clone()),
            _ => None,
        })
        .expect("one expected-claim CAS must win");
    assert_eq!(winner.owner_epoch, initial.owner_epoch + 1);
    assert_ne!(winner.owner_id, initial.owner_id);
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, AcquireStandingRuntimeOwnerOutcome::Acquired(_)))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, AcquireStandingRuntimeOwnerOutcome::Conflict(_)))
            .count(),
        1
    );

    let old_token = standing_runtime_owner_token(initial.clone());
    assert!(matches!(
        store
            .renew_standing_runtime_owner(old_token.clone(), 30_000)
            .await,
        Err(velorix_meta::MetaStoreError::StandingRuntimeOwnerMismatch)
    ));
    let stale_publish = store
        .publish_standing_runtime_checkpoint(PublishStandingRuntimeCheckpointRequest {
            expected_previous: None,
            candidate: standing_runtime_checkpoint_pointer(1, "a"),
            owner: old_token,
            expected_relation_source_cuts: None,
        })
        .await;
    assert!(
        matches!(
            stale_publish,
            Err(velorix_meta::MetaStoreError::StandingRuntimeOwnerMismatch)
        ),
        "stale owner publish result: {stale_publish:?}"
    );

    let stale_expected = store
        .reacquire_standing_runtime_owner(reacquire("process-d-nonce", "https://runtime.example"))
        .await
        .unwrap();
    assert!(matches!(
        stale_expected,
        AcquireStandingRuntimeOwnerOutcome::Conflict(current) if current == winner
    ));

    // Cross-endpoint explicit CAS takeover models a stateless Deployment pod
    // replacement taking over a dead pod IP's claim while fencing the old owner.
    let cross_endpoint = store
        .reacquire_standing_runtime_owner(ReacquireStandingRuntimeOwnerRequest {
            expected_current: winner.clone(),
            owner_id: "process-e-replacement".into(),
            owner_endpoint: "http://10.42.0.209:8080".into(),
            ttl_ms: 30_000,
        })
        .await
        .unwrap();
    let replacement = match cross_endpoint {
        AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => claim,
        other => panic!("expected cross-endpoint takeover to succeed: {other:?}"),
    };
    assert_eq!(replacement.owner_epoch, winner.owner_epoch + 1);
    assert_eq!(replacement.owner_id, "process-e-replacement");
    assert_eq!(
        replacement.owner_endpoint.as_deref(),
        Some("http://10.42.0.209:8080")
    );
    let stale_winner_token = standing_runtime_owner_token(winner);
    assert!(matches!(
        store
            .renew_standing_runtime_owner(stale_winner_token.clone(), 30_000)
            .await,
        Err(velorix_meta::MetaStoreError::StandingRuntimeOwnerMismatch)
    ));
    let stale_winner_publish = store
        .publish_standing_runtime_checkpoint(PublishStandingRuntimeCheckpointRequest {
            expected_previous: None,
            candidate: standing_runtime_checkpoint_pointer(1, "b"),
            owner: stale_winner_token,
            expected_relation_source_cuts: None,
        })
        .await;
    assert!(
        matches!(
            stale_winner_publish,
            Err(velorix_meta::MetaStoreError::StandingRuntimeOwnerMismatch)
        ),
        "stale winner publish result: {stale_winner_publish:?}"
    );
}

#[tokio::test]
async fn native_takeover_fences_stale_owner_and_reopens_with_new_epoch() {
    let directory = tempdir().unwrap();
    let path = directory.path().display().to_string();
    let store = RhizaKvMetaStore::open(path.clone(), "meta-takeover")
        .await
        .unwrap();
    let owner_a = match store
        .acquire_standing_runtime_owner(AcquireStandingRuntimeOwnerRequest {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            owner_id: "owner-a".into(),
            ttl_ms: 2,
        })
        .await
        .unwrap()
    {
        AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => standing_runtime_owner_token(claim),
        other => panic!("unexpected initial owner outcome: {other:?}"),
    };

    // Rhiza uses an operation-driven logical tick (+1 per mutation), not
    // wall-clock time. With ttl_ms=2: after 1 tick the lease is still held;
    // after 2 ticks it expires and takeover succeeds.
    let still_held = store
        .acquire_standing_runtime_owner(AcquireStandingRuntimeOwnerRequest {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            owner_id: "owner-b".into(),
            ttl_ms: 30_000,
        })
        .await
        .unwrap();
    assert!(matches!(
        still_held,
        AcquireStandingRuntimeOwnerOutcome::Conflict(_)
    ));

    let owner_b = match store
        .acquire_standing_runtime_owner(AcquireStandingRuntimeOwnerRequest {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            owner_id: "owner-b".into(),
            ttl_ms: 30_000,
        })
        .await
        .unwrap()
    {
        AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => standing_runtime_owner_token(claim),
        other => panic!("expired owner did not permit takeover: {other:?}"),
    };
    assert_eq!(owner_b.owner_epoch, owner_a.owner_epoch + 1);

    let candidate = standing_runtime_checkpoint_pointer(1, "a");
    let stale = store
        .publish_standing_runtime_checkpoint(PublishStandingRuntimeCheckpointRequest {
            expected_previous: None,
            candidate: candidate.clone(),
            owner: owner_a,
            expected_relation_source_cuts: None,
        })
        .await;
    assert!(
        matches!(
            &stale,
            Err(velorix_meta::MetaStoreError::StandingRuntimeOwnerMismatch)
        ),
        "stale owner result: {stale:?}"
    );
    assert_eq!(
        store
            .read_standing_runtime_checkpoint("tenant", "program", "view")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .publish_standing_runtime_checkpoint(PublishStandingRuntimeCheckpointRequest {
                expected_previous: None,
                candidate: candidate.clone(),
                owner: owner_b.clone(),
                expected_relation_source_cuts: None,
            })
            .await
            .unwrap(),
        PublishStandingRuntimeCheckpointOutcome::Published
    );
    drop(store);

    let reopened = RhizaKvMetaStore::open(path, "meta-takeover").await.unwrap();
    let recovered_owner = reopened
        .read_standing_runtime_owner("tenant", "program", "view")
        .await
        .unwrap()
        .expect("new owner survives reopen");
    assert_eq!(recovered_owner.owner_epoch, owner_b.owner_epoch);
    assert_eq!(
        reopened
            .read_standing_runtime_checkpoint("tenant", "program", "view")
            .await
            .unwrap(),
        Some(candidate)
    );
}

#[tokio::test]
async fn guarded_source_cut_publish_rejects_after_rhiza_reopen_without_pointer_change() {
    let directory = tempdir().unwrap();
    let path = directory.path().display().to_string();
    let store = RhizaKvMetaStore::open(path.clone(), "meta-source-cut")
        .await
        .unwrap();
    let relation_key = RelationPartitionAuthorityKey {
        namespace: "default".into(),
        relation_id: "orders".into(),
        stream_id: "orders-stream".into(),
        partition_id: 0,
    };
    let relation_authority = match store
        .acquire_relation_partition_authority(AcquireRelationPartitionAuthorityRequest {
            key: relation_key,
            owner_id: "writer".into(),
            current_token: None,
            ttl_ms: 30_000,
        })
        .await
        .unwrap()
    {
        AcquireRelationPartitionAuthorityOutcome::Acquired(token) => token,
        other => panic!("unexpected relation authority outcome: {other:?}"),
    };
    let first_range = reservation();
    assert_eq!(
        store
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: first_range.clone(),
                    authority: relation_authority.clone(),
                },
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Reserved
    );
    assert_eq!(
        store
            .publish_relation_ingest_reservation(PublishRelationIngestReservationRequest {
                reservation: first_range,
                authority: relation_authority.clone(),
                request_id: "relation-request-1".into(),
                request_digest: "sha256:request-1".into(),
                object_key: "objects/relation-1".into(),
                object_digest: "sha256:object-1".into(),
            })
            .await
            .unwrap(),
        PublishIngestReservationOutcome::Committed
    );
    let cuts = store
        .capture_relation_ingest_source_cuts(CaptureRelationIngestSourceCutsRequest {
            namespace: "default".into(),
            relations: vec![IngestSourceRelationIdentityV1 {
                relation_id: "orders".into(),
                relation_version: "v1".into(),
                relation_generation: 1,
                schema_fingerprint: "sha256:schema".into(),
            }],
        })
        .await
        .unwrap();
    let owner = match store
        .acquire_standing_runtime_owner(AcquireStandingRuntimeOwnerRequest {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            owner_id: "owner".into(),
            ttl_ms: 30_000,
        })
        .await
        .unwrap()
    {
        AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => standing_runtime_owner_token(claim),
        other => panic!("unexpected owner outcome: {other:?}"),
    };
    let first_pointer = standing_runtime_checkpoint_pointer(1, "a");
    assert_eq!(
        store
            .publish_standing_runtime_checkpoint(PublishStandingRuntimeCheckpointRequest {
                expected_previous: None,
                candidate: first_pointer.clone(),
                owner: owner.clone(),
                expected_relation_source_cuts: Some(cuts.clone()),
            })
            .await
            .unwrap(),
        PublishStandingRuntimeCheckpointOutcome::Published
    );
    drop(store);

    let reopened = RhizaKvMetaStore::open(path, "meta-source-cut")
        .await
        .unwrap();
    let mut second_range = reservation();
    second_range.start_offset_inclusive = 10;
    second_range.end_offset_exclusive = 20;
    second_range.batch_key = "orders-batch-1".into();
    second_range.payload_digest = "sha256:payload-1".into();
    assert_eq!(
        reopened
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: second_range.clone(),
                    authority: relation_authority,
                },
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Reserved
    );
    assert_eq!(
        reopened
            .publish_relation_ingest_reservation(PublishRelationIngestReservationRequest {
                reservation: second_range,
                authority: match reopened
                    .read_relation_partition_authority(&RelationPartitionAuthorityKey {
                        namespace: "default".into(),
                        relation_id: "orders".into(),
                        stream_id: "orders-stream".into(),
                        partition_id: 0,
                    })
                    .await
                    .unwrap()
                {
                    Some(token) => token,
                    None => panic!("relation authority did not survive reopen"),
                },
                request_id: "relation-request-2".into(),
                request_digest: "sha256:request-2".into(),
                object_key: "objects/relation-2".into(),
                object_digest: "sha256:object-2".into(),
            })
            .await
            .unwrap(),
        PublishIngestReservationOutcome::Committed
    );
    let mut second_pointer = standing_runtime_checkpoint_pointer(2, "b");
    second_pointer.previous_checkpoint_key = first_pointer.checkpoint_key.clone();
    second_pointer.previous_manifest_hash = first_pointer.manifest_hash.clone();
    assert_eq!(
        reopened
            .publish_standing_runtime_checkpoint(PublishStandingRuntimeCheckpointRequest {
                expected_previous: Some(first_pointer.clone()),
                candidate: second_pointer,
                owner,
                expected_relation_source_cuts: Some(cuts),
            })
            .await
            .unwrap(),
        PublishStandingRuntimeCheckpointOutcome::SourceCutChanged
    );
    assert_eq!(
        reopened
            .read_standing_runtime_checkpoint("tenant", "program", "view")
            .await
            .unwrap(),
        Some(first_pointer)
    );
}

#[tokio::test]
async fn stale_partition_token_is_rejected_without_publishing_checkpoint() {
    let directory = tempdir().unwrap();
    let kv = RhizaKvStore::open(directory.path().display().to_string(), "meta-c")
        .await
        .unwrap();
    let store = RhizaKvMetaStore::new(kv);
    let key = PartitionAuthorityKey {
        namespace: "ns".into(),
        view_id: "view".into(),
        stream_id: "stream".into(),
        partition_id: 0,
    };
    let token = match store
        .acquire_partition_authority(AcquirePartitionAuthorityRequest {
            key: key.clone(),
            owner_id: "owner".into(),
            current_token: None,
            ttl_ms: 2,
        })
        .await
        .unwrap()
    {
        AcquirePartitionAuthorityOutcome::Acquired(token) => token,
        other => panic!("unexpected outcome: {other:?}"),
    };
    // Operation-driven logical clock: after 1 tick ttl_ms=2 is still held.
    let still_held = store
        .acquire_partition_authority(AcquirePartitionAuthorityRequest {
            key: key.clone(),
            owner_id: "replacement".into(),
            current_token: None,
            ttl_ms: 30_000,
        })
        .await
        .unwrap();
    assert!(matches!(
        still_held,
        AcquirePartitionAuthorityOutcome::Conflict(_)
    ));
    // After the 2nd logical tick ttl_ms=2 expires and takeover succeeds.
    let replacement = match store
        .acquire_partition_authority(AcquirePartitionAuthorityRequest {
            key: key.clone(),
            owner_id: "replacement".into(),
            current_token: None,
            ttl_ms: 30_000,
        })
        .await
        .unwrap()
    {
        AcquirePartitionAuthorityOutcome::Acquired(token) => token,
        other => panic!("unexpected outcome: {other:?}"),
    };
    assert_eq!(replacement.owner_epoch, token.owner_epoch + 1);
    let before_failed_publish = store.clock().await.unwrap();
    let candidate = PartitionCheckpointPointer {
        key: key.clone(),
        checkpoint_key: "checkpoint-1".into(),
    };
    let error = store
        .publish_partition_checkpoint_pointer(PublishPartitionCheckpointPointerRequest {
            expected_previous: None,
            candidate: candidate.clone(),
            authority: token.clone(),
        })
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        velorix_meta::MetaStoreError::PartitionAuthorityInvalidToken
    ));
    assert!(store
        .read_partition_checkpoint_pointer(&key)
        .await
        .unwrap()
        .is_none());
    assert_eq!(store.clock().await.unwrap(), before_failed_publish);
    assert_eq!(
        store
            .publish_partition_checkpoint_pointer(PublishPartitionCheckpointPointerRequest {
                expected_previous: None,
                candidate,
                authority: replacement,
            })
            .await
            .unwrap(),
        velorix_meta::PublishPartitionCheckpointPointerOutcome::Published
    );
}

#[tokio::test]
async fn rhiza_partition_authority_reacquire_with_identical_inputs_after_conflict_and_expiry_issues_fresh_epoch(
) {
    let directory = tempdir().unwrap();
    let kv = RhizaKvStore::open(directory.path().display().to_string(), "reacquire-fresh")
        .await
        .unwrap();
    let store = RhizaKvMetaStore::new(kv);
    let key = PartitionAuthorityKey {
        namespace: "ns".into(),
        view_id: "view".into(),
        stream_id: "stream".into(),
        partition_id: 0,
    };

    // Acquire for worker-a with ttl_ms=2 (operation-driven logical clock).
    let token_a = match store
        .acquire_partition_authority(AcquirePartitionAuthorityRequest {
            key: key.clone(),
            owner_id: "worker-a".into(),
            current_token: None,
            ttl_ms: 2,
        })
        .await
        .unwrap()
    {
        AcquirePartitionAuthorityOutcome::Acquired(token) => token,
        other => panic!("unexpected outcome: {other:?}"),
    };

    // Identical acquisition request for worker-b conflicts while worker-a holds the lease.
    let worker_b_request = AcquirePartitionAuthorityRequest {
        key: key.clone(),
        owner_id: "worker-b".into(),
        current_token: None,
        ttl_ms: 2,
    };
    let conflict = store
        .acquire_partition_authority(worker_b_request.clone())
        .await
        .unwrap();
    assert!(matches!(
        conflict,
        AcquirePartitionAuthorityOutcome::Conflict(_)
    ));

    // Reopen Rhiza store to confirm no stale deterministic request result persists across restart.
    drop(store);
    let kv = RhizaKvStore::open(directory.path().display().to_string(), "reacquire-fresh")
        .await
        .unwrap();
    let store = RhizaKvMetaStore::new(kv);

    // Worker-a's ttl_ms=2 expired after the 2nd tick; exact same worker-b request must succeed with a higher epoch.
    let token_b1 = match store
        .acquire_partition_authority(worker_b_request.clone())
        .await
        .unwrap()
    {
        AcquirePartitionAuthorityOutcome::Acquired(token) => token,
        other => panic!("expected fresh acquisition after conflict, got: {other:?}"),
    };
    assert!(token_b1.owner_epoch > token_a.owner_epoch);

    // Expire worker-b's lease (ttl_ms=2) via two unrelated lease ticks on another partition.
    let other_key = PartitionAuthorityKey {
        namespace: "ns".into(),
        view_id: "view".into(),
        stream_id: "stream".into(),
        partition_id: 1,
    };
    for _ in 0..2 {
        let _ = store
            .acquire_partition_authority(AcquirePartitionAuthorityRequest {
                key: other_key.clone(),
                owner_id: "ticker".into(),
                current_token: None,
                ttl_ms: 1,
            })
            .await
            .unwrap();
    }

    // Exact same worker-b request after prior success and expiry must issue an even higher epoch.
    let token_b2 = match store
        .acquire_partition_authority(worker_b_request)
        .await
        .unwrap()
    {
        AcquirePartitionAuthorityOutcome::Acquired(token) => token,
        other => panic!("expected fresh acquisition after expiry, got: {other:?}"),
    };
    assert!(token_b2.owner_epoch > token_b1.owner_epoch);
    assert_ne!(token_b2, token_b1);

    // Previous expired token must be rejected on publish.
    let err = store
        .publish_partition_checkpoint_pointer(PublishPartitionCheckpointPointerRequest {
            expected_previous: None,
            candidate: PartitionCheckpointPointer {
                key: key.clone(),
                checkpoint_key: "stale-attempt".into(),
            },
            authority: token_b1,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        velorix_meta::MetaStoreError::PartitionAuthorityInvalidToken
    ));
    assert!(store
        .read_partition_checkpoint_pointer(&key)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn relation_reservation_takeover_is_fenced_and_preserves_committed_ranges() {
    let directory = tempdir().unwrap();
    let store = RhizaKvMetaStore::open_config(
        rhizadb::Config::new(directory.path())
            .node_id("retry-fence")
            .local(),
    )
    .await
    .unwrap();
    let key = RelationPartitionAuthorityKey {
        namespace: "default".into(),
        relation_id: "orders".into(),
        stream_id: "orders-stream".into(),
        partition_id: 0,
    };
    let first = match store
        .acquire_relation_partition_authority(AcquireRelationPartitionAuthorityRequest {
            key: key.clone(),
            owner_id: "writer".into(),
            current_token: None,
            ttl_ms: 30_000,
        })
        .await
        .unwrap()
    {
        AcquireRelationPartitionAuthorityOutcome::Acquired(token) => token,
        other => panic!("{other:?}"),
    };
    let committed = reservation();
    assert_eq!(
        store
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: committed.clone(),
                    authority: first.clone(),
                }
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Reserved
    );
    assert_eq!(
        store
            .publish_relation_ingest_reservation(PublishRelationIngestReservationRequest {
                reservation: committed.clone(),
                authority: first.clone(),
                request_id: "req".into(),
                request_digest: "digest".into(),
                object_key: "object".into(),
                object_digest: "object-digest".into(),
            })
            .await
            .unwrap(),
        PublishIngestReservationOutcome::Committed
    );
    let mut uncommitted = committed.clone();
    uncommitted.start_offset_inclusive = 10;
    uncommitted.end_offset_exclusive = 20;
    uncommitted.batch_key = "orders-batch-1".into();
    assert_eq!(
        store
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: uncommitted.clone(),
                    authority: first.clone(),
                }
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Reserved
    );
    let next = match store
        .reacquire_relation_partition_authority(AcquireRelationPartitionAuthorityRequest {
            key,
            owner_id: "writer".into(),
            current_token: Some(first.clone()),
            ttl_ms: 30_000,
        })
        .await
        .unwrap()
    {
        AcquireRelationPartitionAuthorityOutcome::Acquired(token) => token,
        other => panic!("{other:?}"),
    };
    assert_eq!(next.owner_epoch, first.owner_epoch + 1);
    assert_eq!(
        store
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: committed.clone(),
                    authority: next.clone(),
                },
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Conflict,
    );
    assert_eq!(
        store
            .publish_relation_ingest_reservation(PublishRelationIngestReservationRequest {
                reservation: committed.clone(),
                authority: next.clone(),
                request_id: "req".into(),
                request_digest: "digest".into(),
                object_key: "object".into(),
                object_digest: "object-digest".into(),
            })
            .await
            .unwrap(),
        PublishIngestReservationOutcome::InvalidAuthority,
    );
    assert_eq!(
        store
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: uncommitted.clone(),
                    authority: first,
                }
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Conflict
    );
    let mut next_uncommitted = uncommitted;
    next_uncommitted.writer_epoch = next.owner_epoch;
    let mut changed = next_uncommitted.clone();
    changed.payload_digest = "sha256:changed".into();
    assert_eq!(
        store
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: changed,
                    authority: next.clone(),
                }
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Conflict
    );
    let mut next_committed = committed.clone();
    next_committed.writer_epoch = next.owner_epoch;
    assert_eq!(
        store
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: next_committed,
                    authority: next.clone(),
                }
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Conflict
    );
    assert_eq!(
        store
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: next_uncommitted.clone(),
                    authority: next.clone(),
                }
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Reserved
    );
    assert_eq!(
        store
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: next_uncommitted,
                    authority: next,
                }
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Duplicate
    );
    let persisted = store
        .read_relation_authoritative_ingest_publication("req")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.reservation, committed);
}

#[tokio::test]
async fn grpc_rejects_compact_record_without_activation_headroom_before_persistence() {
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Server;
    use velorix_core::standing_program::{
        BuiltinRuntimeIdentity, NativeCodePolicy, StandingProgramIdentity,
    };
    use velorix_meta::{
        proto::velorix_meta_server::VelorixMetaServer, CreateActiveViewRecordRequestV1,
        GrpcMetaStore, MetaGrpcService, MetaStoreError, MAX_META_GRPC_MESSAGE_BYTES,
    };
    use velorix_storage::materialized_view_registry::{
        MaterializedViewApiMetadata, MaterializedViewExecutionMode, MaterializedViewRuntimeBinding,
    };

    let identity = StandingProgramIdentity {
        tenant_id: "tenant".into(),
        program_id: "program".into(),
        view_ids: vec!["view".into()],
        sql_hash: format!("sha256:{}", "a".repeat(64)),
        input_catalog_hash: format!("sha256:{}", "b".repeat(64)),
        output_schema_hash: format!("sha256:{}", "c".repeat(64)),
        planner_identity: "velorix-logical-view-planner".into(),
        builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
            name: "materialized_view_runtime".into(),
            version: "builtin-v1".into(),
        }],
        runtime_capabilities: vec!["materialized_view_runtime".into()],
        runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
        checkpoint_codec_identity: "velorix-materialized-view-state-v1".into(),
        native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
    };
    identity.validate().unwrap();
    let mut record = ActiveMaterializedViewRecord {
        schema_version: 3,
        view_id: "view".into(),
        spec_hash: format!("velorix-view-spec-sha256-v1:{}", "d".repeat(64)),
        execution_mode: Some(MaterializedViewExecutionMode::StandingRuntime),
        api: Some(MaterializedViewApiMetadata {
            description: Some(String::new()),
            ..Default::default()
        }),
        artifact: None,
        runtime: Some(MaterializedViewRuntimeBinding {
            runtime_kind: "materialized_view_runtime".into(),
            runtime_version: "builtin-v1".into(),
            standing_program_identity: identity,
            logical_plan: None,
            published_relations: Vec::new(),
            input_bindings: Vec::new(),
        }),
        lifecycle: None,
    };
    // Create and its snapshot fit the RPC, but activation must resend this
    // record with a checkpoint and owner. Pad metadata, not identity fields.
    let record_bytes = MAX_META_GRPC_MESSAGE_BYTES - 512;
    let padding = record_bytes - serde_json::to_vec(&record).unwrap().len();
    record.api.as_mut().unwrap().description = Some("x".repeat(padding));
    assert_eq!(serde_json::to_vec(&record).unwrap().len(), record_bytes);
    let scope = ActiveViewRegistryScopeV1 {
        authority_store_id: "store".into(),
        namespace: "tenant".into(),
    };
    let request = CreateActiveViewRecordRequestV1 {
        scope: scope.clone(),
        record,
    };
    assert!(serde_json::to_vec(&request).unwrap().len() <= MAX_META_GRPC_MESSAGE_BYTES - 256);

    // No bootstrap yet: exercise the create batch's own SQL preflight,
    // not the projected cost of a future promotion or a native Rhiza limit.
    let directory = tempdir().unwrap();
    let store = RhizaKvMetaStore::open(directory.path().display().to_string(), "grpc-headroom")
        .await
        .unwrap();
    let before = store.clock().await.unwrap();
    let service = VelorixMetaServer::new(MetaGrpcService::new(store.clone()))
        .max_decoding_message_size(MAX_META_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_META_GRPC_MESSAGE_BYTES);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            })
            .await
    });
    let client = GrpcMetaStore::connect(endpoint).await.unwrap();
    let result = client.create_active_view_record(request).await;
    drop(client);
    shutdown.send(()).unwrap();
    server.await.unwrap().unwrap();

    let after = store.clock().await.unwrap();
    let snapshot = store
        .read_active_view_registry_snapshot(ActiveViewRegistryReadRequestV1 { scope })
        .await
        .unwrap();
    store.close().await.unwrap();
    match result {
        Err(MetaStoreError::RhizaMutationTooLarge {
            operation,
            estimated_bytes,
            preflight_limit_bytes,
            ..
        }) => {
            assert_eq!(operation, "create_active_view_record");
            assert_eq!(preflight_limit_bytes, 79 * 1024);
            assert!(estimated_bytes >= record_bytes);
        }
        Err(error) => panic!("expected SQL preflight rejection, got {error:?}"),
        Ok(_) => panic!("admitted a record without activation headroom"),
    }
    assert_eq!(after, before);
    assert!(!snapshot.imported);
    assert_eq!(snapshot.snapshot_revision, 0);
    assert!(snapshot.records.is_empty());
}

#[tokio::test]
async fn incompressible_active_view_rejection_preserves_registry_across_reopen() {
    use velorix_meta::{
        CreateActiveViewRecordOutcomeV1, CreateActiveViewRecordRequestV1, MetaStoreError,
    };

    // #97: unlike the repeated bytes in the multi-record test below, this single
    // value must still exceed the command budget after the store's zstd encoding.
    fn incompressible_suffix() -> String {
        const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        let mut state = 0x97ab_41c5_6e83_2df1_u64;
        (0..180 * 1024)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                ALPHABET[(state % ALPHABET.len() as u64) as usize] as char
            })
            .collect()
    }

    let directory = tempdir().unwrap();
    let path = directory.path().display().to_string();
    let kv = RhizaKvStore::open(path.clone(), "meta-avr-oversize")
        .await
        .unwrap();
    let store = RhizaKvMetaStore::new(kv.clone());
    let scope = ActiveViewRegistryScopeV1 {
        authority_store_id: "store-a".into(),
        namespace: "issue-97".into(),
    };
    let original = ActiveMaterializedViewRecord {
        schema_version: 3,
        view_id: "original".into(),
        spec_hash: format!("velorix-view-spec-sha256-v1:{}", "a".repeat(64)),
        execution_mode: None,
        api: None,
        artifact: None,
        runtime: None,
        lifecycle: None,
    };
    let created = store
        .create_active_view_record(CreateActiveViewRecordRequestV1 {
            scope: scope.clone(),
            record: original.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(
        created,
        CreateActiveViewRecordOutcomeV1::Created(_)
    ));
    let read = || ActiveViewRegistryReadRequestV1 {
        scope: scope.clone(),
    };
    let committed = store
        .read_active_view_registry_snapshot(read())
        .await
        .unwrap();
    assert!(committed.imported);
    assert_eq!(committed.snapshot_revision, 1);
    assert_eq!(committed.records.len(), 1);
    assert_eq!(committed.records[0].generation, 1);
    assert_eq!(committed.records[0].record, original);

    let oversized = ActiveMaterializedViewRecord {
        view_id: "oversized".into(),
        spec_hash: format!("velorix-view-spec-sha256-v1:{}", incompressible_suffix()),
        ..original
    };
    match store
        .create_active_view_record(CreateActiveViewRecordRequestV1 {
            scope: scope.clone(),
            record: oversized,
        })
        .await
    {
        Err(MetaStoreError::RhizaMutationTooLarge {
            operation,
            estimated_bytes,
            ..
        }) => {
            assert_eq!(operation, "create_active_view_record");
            assert!(estimated_bytes > 128 * 1024, "estimate: {estimated_bytes}");
        }
        Err(error) => panic!("expected RhizaMutationTooLarge, got {error:?}"),
        Ok(_) => panic!("oversized active view was not rejected"),
    }
    assert_eq!(
        store
            .read_active_view_registry_snapshot(read())
            .await
            .unwrap(),
        committed
    );

    drop(store);
    kv.close().await.unwrap();
    let reopened = RhizaKvMetaStore::open(path, "meta-avr-oversize")
        .await
        .unwrap();
    assert_eq!(
        reopened
            .read_active_view_registry_snapshot(read())
            .await
            .unwrap(),
        committed
    );
}

#[tokio::test]
async fn normalized_active_view_registry_exceeds_128kib_and_migrates_legacy_row() {
    use serde_json::json;
    use velorix_meta::CreateActiveViewRecordOutcomeV1;
    use velorix_meta::CreateActiveViewRecordRequestV1;

    let directory = tempdir().unwrap();
    let path = directory.path().display().to_string();
    let kv = RhizaKvStore::open(path.clone(), "meta-avr-norm")
        .await
        .unwrap();
    let scope = ActiveViewRegistryScopeV1 {
        authority_store_id: "s3://velorix-data/velorix-ha".into(),
        namespace: "velorix-ha".into(),
    };
    let make_large_view = |id: &str| ActiveMaterializedViewRecord {
        schema_version: 3,
        view_id: id.into(),
        spec_hash: format!("velorix-view-spec-sha256-v1:{}", "a".repeat(35 * 1024)),
        execution_mode: None,
        api: None,
        artifact: None,
        runtime: None,
        lifecycle: None,
    };

    let store_a = RhizaKvMetaStore::new(kv.clone());
    let store_b = RhizaKvMetaStore::new(kv.clone());
    // Seed 6 views totaling >210 KiB across one namespace (past Rhiza's 128 KiB
    // per-command limit that rejected the 3rd view in monolithic storage).
    for i in 0..4 {
        let rec = make_large_view(&format!("view-{i}"));
        let outcome = store_a
            .create_active_view_record(CreateActiveViewRecordRequestV1 {
                scope: scope.clone(),
                record: rec,
            })
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            CreateActiveViewRecordOutcomeV1::Created(_)
        ));
    }
    let (r4, r5) = tokio::join!(
        store_a.create_active_view_record(CreateActiveViewRecordRequestV1 {
            scope: scope.clone(),
            record: make_large_view("view-4"),
        }),
        store_b.create_active_view_record(CreateActiveViewRecordRequestV1 {
            scope: scope.clone(),
            record: make_large_view("view-5"),
        }),
    );
    assert!(matches!(
        r4.unwrap(),
        CreateActiveViewRecordOutcomeV1::Created(_)
    ));
    assert!(matches!(
        r5.unwrap(),
        CreateActiveViewRecordOutcomeV1::Created(_)
    ));

    // Seed a legacy monolithic `active_view_registries` row for a separate scope
    // and verify ensure_schema() splits it into normalized rows and deletes it.
    let legacy_scope = ActiveViewRegistryScopeV1 {
        authority_store_id: "s3://velorix-data/legacy".into(),
        namespace: "legacy-ns".into(),
    };
    let legacy_rec = ActiveMaterializedViewRecord {
        schema_version: 3,
        view_id: "legacy-view".into(),
        spec_hash: "velorix-view-spec-sha256-v1:legacy".into(),
        execution_mode: None,
        api: None,
        artifact: None,
        runtime: None,
        lifecycle: None,
    };
    let legacy_state = json!({
        "initialized": true,
        "snapshot_revision": 7,
        "records": {
            "legacy-view": {
                "generation": 2,
                "record": legacy_rec
            }
        }
    });
    let mut legacy_stmt = rhizadb::ManagedSqlStatement::new(
        "INSERT INTO velorix_meta_entries (section, entry_key, value_json, scope_key, rev) \
         VALUES ('active_view_registries', ?, ?, '', 1)",
    );
    legacy_stmt.args = vec![
        json!(serde_json::to_string(&legacy_scope).unwrap()),
        json!(serde_json::to_string(&legacy_state).unwrap()),
    ];
    legacy_stmt.expected_rows_affected = Some(1);
    assert!(kv
        .sql_execute_batch("seed-legacy-avr", vec![legacy_stmt], None)
        .await
        .unwrap());

    drop(store_a);
    drop(store_b);
    kv.close().await.unwrap();

    let reopened = RhizaKvMetaStore::open(path, "meta-avr-norm").await.unwrap();
    let snap = reopened
        .read_active_view_registry_snapshot(ActiveViewRegistryReadRequestV1 { scope })
        .await
        .unwrap();
    assert!(snap.imported);
    assert_eq!(snap.snapshot_revision, 6);
    assert_eq!(snap.records.len(), 6);
    for (i, entry) in snap.records.iter().enumerate() {
        assert_eq!(entry.record.view_id, format!("view-{i}"));
        assert_eq!(entry.generation, 1);
    }

    let legacy_snap = reopened
        .read_active_view_registry_snapshot(ActiveViewRegistryReadRequestV1 {
            scope: legacy_scope,
        })
        .await
        .unwrap();
    assert!(legacy_snap.imported);
    assert_eq!(legacy_snap.snapshot_revision, 7);
    assert_eq!(legacy_snap.records.len(), 1);
    assert_eq!(legacy_snap.records[0].generation, 2);
    assert_eq!(legacy_snap.records[0].record, legacy_rec);
}

#[tokio::test]
async fn view_bootstrap_lifecycle_promotes_with_active_view_record_on_rhiza() {
    use velorix_core::standing_program::{
        RuntimeCheckpointInputCoverageV1, RuntimeCheckpointPartitionCoverageV1,
        RuntimeCheckpointRelationCoverageV1, RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1,
    };
    use velorix_meta::{
        BeginViewBootstrapOutcome, BeginViewBootstrapRequest, FixViewBootstrapActivationCutOutcome,
        FixViewBootstrapActivationCutRequest, IngestSourceCutV1, PromoteViewBootstrapOutcome,
        PromoteViewBootstrapRequest, PromoteViewBootstrapWithActiveViewRecordRequestV1,
    };

    let dir = tempdir().unwrap();
    let path = dir.path().display().to_string();
    let store = RhizaKvMetaStore::open(path.clone(), "meta-bootstrap")
        .await
        .unwrap();
    let scope = ActiveViewRegistryScopeV1 {
        authority_store_id: "store-boot".into(),
        namespace: "ns-boot".into(),
    };
    let catalog = common::orders_relation_catalog("v1");
    assert_eq!(
        store.store_relation_catalog(catalog.clone()).await.unwrap(),
        StoreRelationCatalogOutcome::Created
    );
    let range = IngestRangeReservation {
        stream_id: "orders-boot-stream".into(),
        partition_id: 0,
        start_offset_inclusive: 0,
        end_offset_exclusive: 5,
        batch_key: "orders-boot-batch-0".into(),
        payload_digest: "sha256:boot-payload".into(),
        relation_id: catalog.relation_schema.relation_id.clone(),
        relation_version: catalog.relation_schema.relation_version.clone(),
        schema_fingerprint: catalog.schema_fingerprint.to_string(),
        writer_epoch: 1,
    };
    assert_eq!(
        store.reserve_ingest_range(range.clone()).await.unwrap(),
        ReserveIngestRangeOutcome::Reserved
    );
    assert_eq!(
        store.commit_ingest_range(range).await.unwrap(),
        CommitIngestRangeOutcome::Committed
    );

    let pointer_for_cut =
        |epoch: u64, seed: &str, view_generation: u64, plan_hash: &str, cut: &IngestSourceCutV1| {
            let mut pointer = standing_runtime_checkpoint_pointer(epoch, seed);
            let coverage = RuntimeCheckpointInputCoverageV1 {
                schema_version: RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1,
                view_generation,
                plan_hash: plan_hash.to_string(),
                input_catalog_epoch: cut.input_catalog_epoch,
                relations: cut
                    .relations
                    .iter()
                    .map(|relation| RuntimeCheckpointRelationCoverageV1 {
                        relation_id: relation.relation.relation_id.clone(),
                        relation_version: relation.relation.relation_version.clone(),
                        relation_generation: relation.relation.relation_generation,
                        schema_fingerprint: relation.relation.schema_fingerprint.clone(),
                        partitions: relation
                            .partitions
                            .iter()
                            .map(|partition| RuntimeCheckpointPartitionCoverageV1 {
                                stream_id: partition.stream_id.clone(),
                                stream_generation: partition.stream_generation,
                                partition_id: partition.partition_id,
                                partition_generation: partition.partition_generation,
                                covered_from_offset_inclusive: partition.base_offset_inclusive,
                                processed_offset_exclusive: partition.committed_offset_exclusive,
                            })
                            .collect(),
                    })
                    .collect(),
            };
            pointer.bootstrap_generation = view_generation;
            pointer.plan_hash = plan_hash.to_string();
            pointer.coverage_hash = coverage.stable_hash().unwrap();
            pointer.input_coverage = Some(coverage);
            pointer
        };

    let plan_hash = "velorix-logical-view-plan-sha256-v1:boot".to_string();
    let started = match store
        .begin_view_bootstrap(BeginViewBootstrapRequest {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            plan_hash: plan_hash.clone(),
            view_spec_json: br#"{"view":"boot"}"#.to_vec(),
            relations: vec![IngestSourceRelationIdentityV1 {
                relation_id: catalog.relation_schema.relation_id.clone(),
                relation_version: catalog.relation_schema.relation_version.clone(),
                relation_generation: velorix_meta::INGEST_SOURCE_IDENTITY_GENERATION_V1,
                schema_fingerprint: catalog.schema_fingerprint.to_string(),
            }],
            view_inputs: Vec::new(),
            expected_graph_revision: 0,
        })
        .await
        .unwrap()
    {
        BeginViewBootstrapOutcome::Created(control) => control,
        other => panic!("expected Created, got {other:?}"),
    };
    let owner = match store
        .acquire_standing_runtime_owner(AcquireStandingRuntimeOwnerRequest {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            owner_id: "owner-boot".into(),
            ttl_ms: 30_000,
        })
        .await
        .unwrap()
    {
        AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => standing_runtime_owner_token(claim),
        other => panic!("expected Acquired, got {other:?}"),
    };
    let checkpoint = pointer_for_cut(
        1,
        "b",
        started.bootstrap_generation,
        &plan_hash,
        &started.bootstrap_cut,
    );
    assert!(matches!(
        store
            .publish_standing_runtime_checkpoint(PublishStandingRuntimeCheckpointRequest {
                expected_previous: None,
                candidate: checkpoint.clone(),
                owner: owner.clone(),
                expected_relation_source_cuts: None,
            })
            .await
            .unwrap(),
        PublishStandingRuntimeCheckpointOutcome::Published
    ));

    let fixed = store
        .fix_view_bootstrap_activation_cut(FixViewBootstrapActivationCutRequest {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            bootstrap_generation: started.bootstrap_generation,
            plan_hash: plan_hash.clone(),
            owner: owner.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(
        fixed,
        FixViewBootstrapActivationCutOutcome::Fixed(_)
    ));

    let initial_record = ActiveMaterializedViewRecord {
        schema_version: 3,
        view_id: "view".into(),
        spec_hash: "velorix-view-spec-sha256-v1:1".into(),
        execution_mode: None,
        api: None,
        artifact: None,
        runtime: None,
        lifecycle: None,
    };
    store
        .import_active_view_registry(ImportActiveViewRegistryRequestV1 {
            scope: scope.clone(),
            records: vec![initial_record.clone()],
        })
        .await
        .unwrap();
    let promoted_record = ActiveMaterializedViewRecord {
        spec_hash: "velorix-view-spec-sha256-v1:2".into(),
        ..initial_record
    };
    let promoted = store
        .promote_view_bootstrap_with_active_view_record(
            PromoteViewBootstrapWithActiveViewRecordRequestV1 {
                bootstrap: PromoteViewBootstrapRequest {
                    tenant_id: "tenant".into(),
                    program_id: "program".into(),
                    view_id: "view".into(),
                    bootstrap_generation: started.bootstrap_generation,
                    plan_hash,
                    checkpoint,
                    owner,
                },
                scope: scope.clone(),
                expected_generation: 1,
                record: promoted_record.clone(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(promoted, PromoteViewBootstrapOutcome::Promoted(_)));
    drop(store);

    let reopened = RhizaKvMetaStore::open(path, "meta-bootstrap")
        .await
        .unwrap();
    let snap = reopened
        .read_active_view_registry_snapshot(ActiveViewRegistryReadRequestV1 { scope })
        .await
        .unwrap();
    assert_eq!(snap.records.len(), 1);
    assert_eq!(snap.records[0].generation, 2);
    assert_eq!(snap.records[0].record, promoted_record);
}
