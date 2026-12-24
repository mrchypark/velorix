use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};

use async_trait::async_trait;
use bytes::Bytes;
use object_store::memory::InMemory;
use velorix_control::operator_authority::{
    validate_operator_authority, ObjectStoreAuthorityRef, OperatorAuthorityStartupComponents,
};
use velorix_control::relation_ingest_publisher::{
    deterministic_request_digest, deterministic_request_id, RelationIngestPublisher,
    RelationIngestPublisherConfig, RelationIngestPublisherError, RelationIngestScope,
};
use velorix_core::relation::VelorixRelationCatalogV1;
use velorix_meta::{
    AcquireRelationPartitionAuthorityOutcome, AcquireRelationPartitionAuthorityRequest,
    AcquireStandingRuntimeOwnerOutcome, AcquireStandingRuntimeOwnerRequest, InMemoryMetaStore,
    IngestRangeReservation, MetaStore, MetaStoreCapabilities, MetaStoreError,
    PublishIngestReservationOutcome, PublishRelationIngestReservationRequest,
    PublishStandingRuntimeCheckpointOutcome, PublishStandingRuntimeCheckpointRequest,
    RelationAuthoritativeIngestPublication, RelationPartitionAuthorityKey,
    RelationPartitionAuthorityToken, ReserveIngestRangeOutcome,
    ReserveRelationAuthoritativeIngestRangeRequest, StandingRuntimeCheckpointPointer,
    StandingRuntimeOwnerClaim, StoreRelationCatalogOutcome,
};
use velorix_storage::object_key::ObjectKey;

fn config(owner_id: &str) -> RelationIngestPublisherConfig {
    RelationIngestPublisherConfig {
        namespace: "default".into(),
        relation_id: "orders".into(),
        relation_version: "v1".into(),
        schema_fingerprint: "sha256:schema".into(),
        stream_id: "orders-stream".into(),
        partition_id: 0,
        owner_id: owner_id.into(),
        authority_ttl_ms: 100,
    }
}

fn scope() -> RelationIngestScope {
    RelationIngestScope {
        namespace: "default".into(),
        relation_id: "orders".into(),
        relation_version: "v1".into(),
        schema_fingerprint: "sha256:schema".into(),
        stream_id: "orders-stream".into(),
        partition_id: 0,
    }
}

async fn startup_components() -> OperatorAuthorityStartupComponents {
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let validated = validate_operator_authority(
        ObjectStoreAuthorityRef {
            store_id: "test-store".into(),
            namespace: "default".into(),
        },
        store,
        "in-memory-test",
        "v1/test-capability-probes",
    )
    .await
    .unwrap();
    OperatorAuthorityStartupComponents::from_validated_authority(validated)
}

async fn publisher(meta: Arc<FaultMeta>, owner_id: &str) -> RelationIngestPublisher {
    let startup = startup_components().await;
    RelationIngestPublisher::new(meta, &startup, config(owner_id)).unwrap()
}

#[derive(Clone, Copy)]
enum FaultMode {
    PassThrough,
    CommitThenErrorOnce,
    AbsentThenRetry,
    MismatchOnRead,
    ResponseLossTwice,
    RaceAfterExpiredAuthorityRead,
    IgnoreExplicitReacquire,
}

struct FaultMeta {
    inner: Arc<InMemoryMetaStore>,
    mode: FaultMode,
    supports_relation: bool,
    publish_calls: AtomicUsize,
    takeover_on_publication_read: AtomicBool,
    takeover_epoch: AtomicUsize,
}

impl FaultMeta {
    fn new(mode: FaultMode) -> Self {
        Self {
            inner: Arc::new(InMemoryMetaStore::default()),
            mode,
            supports_relation: true,
            publish_calls: AtomicUsize::new(0),
            takeover_on_publication_read: AtomicBool::new(false),
            takeover_epoch: AtomicUsize::new(0),
        }
    }

    fn unsupported() -> Self {
        Self {
            inner: Arc::new(InMemoryMetaStore::default()),
            mode: FaultMode::PassThrough,
            supports_relation: false,
            publish_calls: AtomicUsize::new(0),
            takeover_on_publication_read: AtomicBool::new(false),
            takeover_epoch: AtomicUsize::new(0),
        }
    }

    fn calls(&self) -> usize {
        self.publish_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl MetaStore for FaultMeta {
    async fn read_meta_store_capabilities(&self) -> Result<MetaStoreCapabilities, MetaStoreError> {
        let mut capabilities = self.inner.read_meta_store_capabilities().await?;
        if self.supports_relation {
            capabilities.relation_ingest.durable_across_restart = true;
        }
        Ok(capabilities)
    }

    async fn store_relation_catalog(
        &self,
        catalog: VelorixRelationCatalogV1,
    ) -> Result<StoreRelationCatalogOutcome, MetaStoreError> {
        self.inner.store_relation_catalog(catalog).await
    }

    async fn read_relation_catalog(
        &self,
        relation_id: &str,
        relation_version: &str,
    ) -> Result<VelorixRelationCatalogV1, MetaStoreError> {
        self.inner
            .read_relation_catalog(relation_id, relation_version)
            .await
    }

    async fn reserve_ingest_range(
        &self,
        reservation: IngestRangeReservation,
    ) -> Result<ReserveIngestRangeOutcome, MetaStoreError> {
        self.inner.reserve_ingest_range(reservation).await
    }

    async fn acquire_standing_runtime_owner(
        &self,
        request: AcquireStandingRuntimeOwnerRequest,
    ) -> Result<AcquireStandingRuntimeOwnerOutcome, MetaStoreError> {
        self.inner.acquire_standing_runtime_owner(request).await
    }

    async fn acquire_standing_runtime_owner_with_endpoint(
        &self,
        request: AcquireStandingRuntimeOwnerRequest,
        owner_endpoint: String,
    ) -> Result<AcquireStandingRuntimeOwnerOutcome, MetaStoreError> {
        self.inner
            .acquire_standing_runtime_owner_with_endpoint(request, owner_endpoint)
            .await
    }

    async fn read_standing_runtime_owner(
        &self,
        tenant_id: &str,
        program_id: &str,
        view_id: &str,
    ) -> Result<Option<StandingRuntimeOwnerClaim>, MetaStoreError> {
        self.inner
            .read_standing_runtime_owner(tenant_id, program_id, view_id)
            .await
    }

    async fn publish_standing_runtime_checkpoint(
        &self,
        request: PublishStandingRuntimeCheckpointRequest,
    ) -> Result<PublishStandingRuntimeCheckpointOutcome, MetaStoreError> {
        self.inner
            .publish_standing_runtime_checkpoint(request)
            .await
    }

    async fn read_standing_runtime_checkpoint(
        &self,
        tenant_id: &str,
        program_id: &str,
        view_id: &str,
    ) -> Result<Option<StandingRuntimeCheckpointPointer>, MetaStoreError> {
        self.inner
            .read_standing_runtime_checkpoint(tenant_id, program_id, view_id)
            .await
    }

    async fn read_view_dependency_graph_revision(
        &self,
        tenant_id: &str,
    ) -> Result<u64, MetaStoreError> {
        self.inner
            .read_view_dependency_graph_revision(tenant_id)
            .await
    }

    async fn acquire_relation_partition_authority(
        &self,
        request: AcquireRelationPartitionAuthorityRequest,
    ) -> Result<AcquireRelationPartitionAuthorityOutcome, MetaStoreError> {
        self.inner
            .acquire_relation_partition_authority(request)
            .await
    }

    async fn reacquire_relation_partition_authority(
        &self,
        request: AcquireRelationPartitionAuthorityRequest,
    ) -> Result<AcquireRelationPartitionAuthorityOutcome, MetaStoreError> {
        if matches!(self.mode, FaultMode::IgnoreExplicitReacquire) {
            return self
                .inner
                .acquire_relation_partition_authority(request)
                .await;
        }
        self.inner
            .reacquire_relation_partition_authority(request)
            .await
    }

    async fn read_relation_partition_authority(
        &self,
        key: &RelationPartitionAuthorityKey,
    ) -> Result<Option<RelationPartitionAuthorityToken>, MetaStoreError> {
        let observed = self.inner.read_relation_partition_authority(key).await?;
        if observed.is_none() && matches!(self.mode, FaultMode::RaceAfterExpiredAuthorityRead) {
            let _ = self
                .inner
                .acquire_relation_partition_authority(AcquireRelationPartitionAuthorityRequest {
                    key: key.clone(),
                    owner_id: "writer-b".into(),
                    current_token: None,
                    ttl_ms: 100,
                })
                .await?;
        }
        Ok(observed)
    }

    async fn reserve_relation_authoritative_ingest_range(
        &self,
        request: ReserveRelationAuthoritativeIngestRangeRequest,
    ) -> Result<ReserveIngestRangeOutcome, MetaStoreError> {
        self.inner
            .reserve_relation_authoritative_ingest_range(request)
            .await
    }

    async fn publish_relation_ingest_reservation(
        &self,
        request: PublishRelationIngestReservationRequest,
    ) -> Result<PublishIngestReservationOutcome, MetaStoreError> {
        let call = self.publish_calls.fetch_add(1, Ordering::SeqCst) + 1;
        let outcome = match self.mode {
            FaultMode::CommitThenErrorOnce if call == 1 => {
                self.inner
                    .publish_relation_ingest_reservation(request)
                    .await?;
                return Err(MetaStoreError::Remote("response lost".into()));
            }
            FaultMode::AbsentThenRetry if call == 1 => {
                return Err(MetaStoreError::Remote(
                    "request did not reach metadata".into(),
                ));
            }
            FaultMode::ResponseLossTwice if call <= 2 => {
                if call == 2 {
                    self.inner
                        .publish_relation_ingest_reservation(request)
                        .await?;
                }
                return Err(MetaStoreError::Remote("response lost".into()));
            }
            _ => {
                self.inner
                    .publish_relation_ingest_reservation(request)
                    .await?
            }
        };
        Ok(outcome)
    }

    async fn read_relation_authoritative_ingest_publication(
        &self,
        request_id: &str,
    ) -> Result<Option<RelationAuthoritativeIngestPublication>, MetaStoreError> {
        let publication = self
            .inner
            .read_relation_authoritative_ingest_publication(request_id)
            .await?;
        if self
            .takeover_on_publication_read
            .swap(false, Ordering::SeqCst)
        {
            let record = publication
                .as_ref()
                .expect("committed publication required");
            let current = self
                .inner
                .read_relation_partition_authority(&record.authority_key)
                .await?
                .expect("active authority required");
            let outcome = self
                .inner
                .reacquire_relation_partition_authority(AcquireRelationPartitionAuthorityRequest {
                    key: current.key.clone(),
                    owner_id: current.owner_id.clone(),
                    current_token: Some(current.clone()),
                    ttl_ms: 100,
                })
                .await?;
            let next = match outcome {
                AcquireRelationPartitionAuthorityOutcome::Acquired(next) => next,
                other => panic!("expected test takeover: {other:?}"),
            };
            assert_eq!(next.owner_epoch, current.owner_epoch + 1);
            self.takeover_epoch
                .store(next.owner_epoch as usize, Ordering::SeqCst);
        }
        if matches!(self.mode, FaultMode::MismatchOnRead) {
            Ok(publication.map(|mut publication| {
                publication.object_digest = "sha256:mismatch".into();
                publication
            }))
        } else {
            Ok(publication)
        }
    }
}

async fn fault_publisher(meta: Arc<FaultMeta>) -> RelationIngestPublisher {
    let startup = startup_components().await;
    RelationIngestPublisher::new(meta, &startup, config("writer-a")).unwrap()
}

#[test]
fn request_identity_is_deterministic_and_payload_bound() {
    let first = deterministic_request_id(&scope(), 0, 10, "sha256:a").unwrap();
    assert_eq!(
        first,
        deterministic_request_id(&scope(), 0, 10, "sha256:a").unwrap()
    );
    assert_ne!(
        first,
        deterministic_request_id(&scope(), 0, 10, "sha256:b").unwrap()
    );
    assert_ne!(
        deterministic_request_digest(&scope(), 0, 10, "sha256:a").unwrap(),
        deterministic_request_digest(&scope(), 1, 11, "sha256:a").unwrap()
    );
}

#[tokio::test]
async fn response_loss_after_commit_reads_back_exact_publication() {
    let meta = Arc::new(FaultMeta::new(FaultMode::CommitThenErrorOnce));
    let publisher = fault_publisher(Arc::clone(&meta)).await;
    publisher.start().await.unwrap();
    publisher
        .publish(0, 10, Bytes::from_static(b"loss-after-commit"))
        .await
        .unwrap();
    assert_eq!(meta.calls(), 1);
}

#[tokio::test]
async fn absent_response_retries_same_request_once() {
    let meta = Arc::new(FaultMeta::new(FaultMode::AbsentThenRetry));
    let publisher = fault_publisher(Arc::clone(&meta)).await;
    publisher.start().await.unwrap();
    publisher
        .publish(0, 10, Bytes::from_static(b"retry"))
        .await
        .unwrap();
    assert_eq!(meta.calls(), 2);
}

#[tokio::test]
async fn mismatched_readback_is_a_conflict() {
    let meta = Arc::new(FaultMeta::new(FaultMode::MismatchOnRead));
    let publisher = fault_publisher(Arc::clone(&meta)).await;
    publisher.start().await.unwrap();
    assert!(matches!(
        publisher
            .publish(0, 10, Bytes::from_static(b"mismatch"))
            .await,
        Err(RelationIngestPublisherError::PublicationMismatch { .. })
    ));
    assert_eq!(meta.calls(), 1);
}

#[tokio::test]
async fn second_response_loss_still_succeeds_from_full_readback() {
    let meta = Arc::new(FaultMeta::new(FaultMode::ResponseLossTwice));
    let publisher = fault_publisher(Arc::clone(&meta)).await;
    publisher.start().await.unwrap();
    publisher
        .publish(0, 10, Bytes::from_static(b"twice-loss"))
        .await
        .unwrap();
    assert_eq!(meta.calls(), 2);
}

#[tokio::test]
async fn success_exact_retry_and_pre_publish_staging_invisibility() {
    let meta = Arc::new(FaultMeta::new(FaultMode::PassThrough));
    let publisher = publisher(Arc::clone(&meta), "writer-a").await;
    publisher.start().await.unwrap();
    let first = publisher
        .publish(0, 10, Bytes::from_static(b"payload"))
        .await
        .unwrap();
    assert!(first.object_key.as_str().starts_with("v1/ingest-staging/"));
    assert!(publisher.session().token().await.is_some());
    let retry = publisher
        .publish(0, 10, Bytes::from_static(b"payload"))
        .await
        .unwrap();
    assert_eq!(retry.reservation, first.reservation);
    assert_eq!(retry.request_id, first.request_id);
    assert_eq!(retry.object_key, first.object_key);
    assert_eq!(retry.outcome, PublishIngestReservationOutcome::Duplicate);

    assert!(publisher.list_committed().await.unwrap().is_empty());
    let staging = ObjectKey::parse_ingest_staging(first.object_key.as_str()).unwrap();
    assert_eq!(staging.1.stream_id, "orders-stream");
    assert!(publisher.session().token().await.is_some());
}

#[tokio::test]
async fn different_digest_is_a_conflict_and_owner_is_required() {
    let meta = Arc::new(FaultMeta::new(FaultMode::PassThrough));
    let publisher = publisher(Arc::clone(&meta), "writer-a").await;
    publisher.start().await.unwrap();
    publisher
        .publish(0, 10, Bytes::from_static(b"payload-a"))
        .await
        .unwrap();
    assert!(matches!(
        publisher
            .publish(0, 10, Bytes::from_static(b"payload-b"))
            .await,
        Err(RelationIngestPublisherError::RangeConflict { .. })
    ));
    assert!(matches!(
        RelationIngestPublisher::new(
            meta.clone() as Arc<dyn MetaStore>,
            &startup_components().await,
            config(""),
        ),
        Err(RelationIngestPublisherError::InvalidConfig { field: "owner_id" })
    ));
}

#[tokio::test]
async fn capability_absence_fails_closed_at_startup() {
    let meta = Arc::new(FaultMeta::unsupported());
    let startup = startup_components().await;
    let publisher = RelationIngestPublisher::new(meta, &startup, config("writer-a")).unwrap();
    assert!(matches!(
        publisher.start().await,
        Err(RelationIngestPublisherError::UnsupportedRelationIngestCapability { .. })
    ));
}

#[tokio::test]
async fn stale_takeover_clears_old_session() {
    let meta = Arc::new(FaultMeta::new(FaultMode::PassThrough));
    let first = publisher(Arc::clone(&meta), "writer-a").await;
    first.start().await.unwrap();
    meta.inner.set_partition_authority_clock_for_test(101).await;
    let second = publisher(Arc::clone(&meta), "writer-b").await;
    second.start().await.unwrap();
    assert!(matches!(
        first.renew().await,
        Err(RelationIngestPublisherError::AuthorityConflict { .. })
    ));
    assert!(first.session().token().await.is_none());
    assert!(matches!(
        first.publish(0, 10, Bytes::from_static(b"stale")).await,
        Err(RelationIngestPublisherError::NotStarted)
    ));
}

#[tokio::test]
async fn explicit_restart_reacquire_advances_epoch_and_fences_old_publisher() {
    let meta = Arc::new(FaultMeta::new(FaultMode::PassThrough));
    let old = publisher(Arc::clone(&meta), "writer-a").await;
    let old_token = old.start().await.unwrap();

    let restarted = publisher(Arc::clone(&meta), "writer-a").await;
    assert!(matches!(
        restarted.start().await,
        Err(RelationIngestPublisherError::AuthorityConflict { .. })
    ));
    let new_token = restarted.start_after_restart().await.unwrap();
    assert_eq!(new_token.owner_epoch, old_token.owner_epoch + 1);
    assert!(matches!(
        restarted.start_after_restart().await,
        Err(RelationIngestPublisherError::RestartReacquireAlreadyAttempted)
    ));

    assert!(matches!(
        old.publish(0, 10, Bytes::from_static(b"stale")).await,
        Err(RelationIngestPublisherError::AuthorityLost { .. })
    ));

    assert!(matches!(
        old.renew().await,
        Err(RelationIngestPublisherError::AuthorityConflict { .. })
    ));
    assert!(old.session().token().await.is_none());
}

#[tokio::test]
async fn restart_startup_without_existing_token_acquires_initial_authority() {
    let meta = Arc::new(FaultMeta::new(FaultMode::PassThrough));
    let publisher = publisher(Arc::clone(&meta), "writer-new").await;
    let token = publisher.start_after_restart().await.unwrap();
    assert_eq!(token.owner_id, "writer-new");
    assert_eq!(token.owner_epoch, 1);
}

#[tokio::test]
async fn restart_reacquires_expired_same_owner_through_ordinary_cas_acquire() {
    let meta = Arc::new(FaultMeta::new(FaultMode::PassThrough));
    let first = publisher(Arc::clone(&meta), "writer-a").await;
    let old = first.start().await.unwrap();
    meta.inner
        .set_partition_authority_clock_for_test(old.expires_at_unix_ms)
        .await;

    let restarted = publisher(Arc::clone(&meta), "writer-a").await;
    let next = restarted.start_after_restart().await.unwrap();
    assert_eq!(next.owner_epoch, old.owner_epoch + 1);
}

#[tokio::test]
async fn expiry_read_race_with_new_active_owner_fails_closed() {
    let meta = Arc::new(FaultMeta::new(FaultMode::RaceAfterExpiredAuthorityRead));
    let first = publisher(Arc::clone(&meta), "writer-a").await;
    let old = first.start().await.unwrap();
    meta.inner
        .set_partition_authority_clock_for_test(old.expires_at_unix_ms)
        .await;

    let restarted = publisher(Arc::clone(&meta), "writer-a").await;
    assert!(matches!(
        restarted.start_after_restart().await,
        Err(RelationIngestPublisherError::AuthorityConflict { current })
            if current.owner_id == "writer-b"
    ));
}

#[tokio::test]
async fn restart_reacquire_rejects_old_server_renewal_response() {
    let meta = Arc::new(FaultMeta::new(FaultMode::IgnoreExplicitReacquire));
    let original = publisher(Arc::clone(&meta), "writer-a").await;
    let old_token = original.start().await.unwrap();

    let restarted = publisher(Arc::clone(&meta), "writer-a").await;
    assert!(matches!(
        restarted.start_after_restart().await,
        Err(RelationIngestPublisherError::AuthorityLost { .. })
    ));
    assert!(restarted.session().token().await.is_none());
    assert_eq!(
        meta.inner
            .read_relation_partition_authority(&RelationPartitionAuthorityKey {
                namespace: "default".into(),
                relation_id: "orders".into(),
                stream_id: "orders-stream".into(),
                partition_id: 0,
            })
            .await
            .unwrap()
            .unwrap()
            .owner_epoch,
        old_token.owner_epoch,
        "a legacy Renewed response must not be accepted as a new fence"
    );
}

#[tokio::test]
async fn committed_retry_after_restart_preserves_fence_and_rejects_changed_content() {
    let meta = Arc::new(FaultMeta::new(FaultMode::PassThrough));
    let startup = startup_components().await;
    let old = RelationIngestPublisher::new(meta.clone(), &startup, config("writer-a")).unwrap();
    let old_token = old.start().await.unwrap();
    let original = old
        .publish(0, 1, Bytes::from_static(b"same-bytes"))
        .await
        .unwrap();
    assert_eq!(original.outcome, PublishIngestReservationOutcome::Committed);
    let restarted =
        RelationIngestPublisher::new(meta.clone(), &startup, config("writer-a")).unwrap();
    let current = restarted.start_after_restart().await.unwrap();
    assert_eq!(current.owner_epoch, old_token.owner_epoch + 1);
    assert!(matches!(
        old.publish(0, 1, Bytes::from_static(b"same-bytes")).await,
        Err(RelationIngestPublisherError::AuthorityLost { .. })
    ));
    let duplicate = restarted
        .publish(0, 1, Bytes::from_static(b"same-bytes"))
        .await
        .unwrap();
    assert_eq!(
        duplicate.outcome,
        PublishIngestReservationOutcome::Duplicate
    );
    assert_eq!(duplicate.reservation, original.reservation);
    assert_eq!(duplicate.object_key, original.object_key);
    assert_eq!(duplicate.request_id, original.request_id);
    assert_eq!(duplicate.reservation.writer_epoch, old_token.owner_epoch);
    assert!(matches!(
        restarted
            .publish(0, 1, Bytes::from_static(b"changed-bytes"))
            .await,
        Err(RelationIngestPublisherError::RangeConflict { .. })
    ));
    assert_eq!(
        meta.inner
            .read_relation_partition_authority(&current.key)
            .await
            .unwrap(),
        Some(current)
    );
}

#[tokio::test]
async fn restart_safely_adopts_uncommitted_same_content_reservation() {
    use sha2::{Digest, Sha256};
    let meta = Arc::new(FaultMeta::new(FaultMode::PassThrough));
    let startup = startup_components().await;
    let old = RelationIngestPublisher::new(meta.clone(), &startup, config("writer-a")).unwrap();
    let token = old.start().await.unwrap();
    let payload = Bytes::from_static(b"uncommitted");
    let digest = format!(
        "sha256:{}",
        Sha256::digest(&payload)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    );
    let reservation = IngestRangeReservation {
        stream_id: "orders-stream".into(),
        partition_id: 0,
        start_offset_inclusive: 0,
        end_offset_exclusive: 1,
        batch_key: ObjectKey::ingest_batch("orders-stream", 0, 0, 1)
            .unwrap()
            .to_string(),
        payload_digest: digest,
        relation_id: "orders".into(),
        relation_version: "v1".into(),
        schema_fingerprint: "sha256:schema".into(),
        writer_epoch: token.owner_epoch,
    };
    assert_eq!(
        meta.inner
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation,
                    authority: token
                }
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Reserved
    );
    let restarted =
        RelationIngestPublisher::new(meta.clone(), &startup, config("writer-a")).unwrap();
    let authority = restarted.start_after_restart().await.unwrap();
    assert!(matches!(
        old.publish(0, 1, payload.clone()).await,
        Err(RelationIngestPublisherError::AuthorityLost { .. })
    ));
    assert!(matches!(
        restarted
            .publish(0, 1, Bytes::from_static(b"different"))
            .await,
        Err(RelationIngestPublisherError::RangeConflict { .. })
    ));
    let result = restarted.publish(0, 1, payload).await.unwrap();
    assert_eq!(result.outcome, PublishIngestReservationOutcome::Committed);
    assert_eq!(result.reservation.writer_epoch, authority.owner_epoch);
    assert_eq!(meta.calls(), 1);
}

#[tokio::test]
async fn committed_retry_rejects_missing_or_corrupt_staged_object() {
    use object_store::{path::Path, ObjectStoreExt};
    for missing in [true, false] {
        let meta = Arc::new(FaultMeta::new(FaultMode::PassThrough));
        let startup = startup_components().await;
        let old = RelationIngestPublisher::new(meta.clone(), &startup, config("writer-a")).unwrap();
        old.start().await.unwrap();
        let committed = old
            .publish(0, 1, Bytes::from_static(b"same-bytes"))
            .await
            .unwrap();
        let next =
            RelationIngestPublisher::new(meta.clone(), &startup, config("writer-a")).unwrap();
        next.start_after_restart().await.unwrap();
        let path = Path::from(committed.object_key.as_str());
        if missing {
            startup.store().delete(&path).await.unwrap();
        } else {
            startup
                .store()
                .put(&path, Bytes::from_static(b"corrupted").into())
                .await
                .unwrap();
        }
        assert!(
            matches!(
                next.publish(0, 1, Bytes::from_static(b"same-bytes")).await,
                Err(RelationIngestPublisherError::Storage(_))
            ),
            "missing={missing}"
        );
        assert_eq!(
            meta.calls(),
            1,
            "retry must not publish or replace the object"
        );
        let persisted = meta
            .inner
            .read_relation_authoritative_ingest_publication(&committed.request_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.object_digest, committed.object_digest);
    }
}

#[tokio::test]
async fn committed_retry_rejects_takeover_during_publication_read() {
    let meta = Arc::new(FaultMeta::new(FaultMode::PassThrough));
    let startup = startup_components().await;
    let old = RelationIngestPublisher::new(meta.clone(), &startup, config("writer-a")).unwrap();
    old.start().await.unwrap();
    let committed = old
        .publish(0, 1, Bytes::from_static(b"same-bytes"))
        .await
        .unwrap();
    let next = RelationIngestPublisher::new(meta.clone(), &startup, config("writer-a")).unwrap();
    let current = next.start_after_restart().await.unwrap();
    meta.takeover_on_publication_read
        .store(true, Ordering::SeqCst);
    assert!(matches!(
        next.publish(0, 1, Bytes::from_static(b"same-bytes")).await,
        Err(RelationIngestPublisherError::AuthorityLost { .. })
    ));
    assert!(
        !meta.takeover_on_publication_read.load(Ordering::SeqCst),
        "fault was not consumed"
    );
    assert_eq!(
        meta.takeover_epoch.load(Ordering::SeqCst),
        current.owner_epoch as usize + 1
    );
    assert!(next.session().token().await.is_none());
    assert_eq!(meta.calls(), 1);
    let persisted = meta
        .inner
        .read_relation_authoritative_ingest_publication(&committed.request_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.reservation, committed.reservation);
}

#[tokio::test]
async fn current_authority_cannot_reserve_or_publish_with_old_writer_epoch() {
    let meta = Arc::new(FaultMeta::new(FaultMode::PassThrough));
    let startup = startup_components().await;
    let old = RelationIngestPublisher::new(meta.clone(), &startup, config("writer-a")).unwrap();
    let old_token = old.start().await.unwrap();
    let committed = old
        .publish(0, 1, Bytes::from_static(b"same-bytes"))
        .await
        .unwrap();
    let next = RelationIngestPublisher::new(meta.clone(), &startup, config("writer-a")).unwrap();
    let current = next.start_after_restart().await.unwrap();
    assert_eq!(current.owner_epoch, old_token.owner_epoch + 1);
    assert_eq!(
        meta.inner
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: committed.reservation.clone(),
                    authority: current.clone(),
                }
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Conflict
    );
    assert_eq!(
        meta.inner
            .publish_relation_ingest_reservation(PublishRelationIngestReservationRequest {
                reservation: committed.reservation.clone(),
                authority: current.clone(),
                request_id: committed.request_id.clone(),
                request_digest: committed.request_digest.clone(),
                object_key: committed.object_key.to_string(),
                object_digest: committed.object_digest.clone(),
            })
            .await
            .unwrap(),
        PublishIngestReservationOutcome::InvalidAuthority
    );
    let persisted = meta
        .inner
        .read_relation_authoritative_ingest_publication(&committed.request_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.reservation, committed.reservation);
    assert_eq!(
        meta.inner
            .read_relation_partition_authority(&current.key)
            .await
            .unwrap(),
        Some(current)
    );
}
