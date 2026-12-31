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

mod staging_races {
    use super::*;
    use futures::{stream::BoxStream, FutureExt};
    use object_store::{
        path::Path, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
        ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
        Result as ObjectStoreResult,
    };
    use tokio::sync::Barrier;
    use velorix_control::relation_ingest_publisher::PublishedRelationIngest;

    const PAYLOAD: &[u8] = b"paused-stage";

    #[derive(Debug)]
    struct PausedStore {
        inner: InMemory,
        armed: AtomicBool,
        fail_put: AtomicBool,
        gate: Barrier,
    }

    impl std::fmt::Display for PausedStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("paused-staging")
        }
    }

    impl PausedStore {
        async fn pause_once(&self, path: &Path) {
            if path.as_ref().starts_with("v1/ingest-staging/")
                && self.armed.swap(false, Ordering::SeqCst)
            {
                self.gate.wait().await;
                self.gate.wait().await;
            }
        }

        async fn publish_during(
            &self,
            publisher: &RelationIngestPublisher,
            during: impl std::future::Future<Output = ()>,
        ) -> Result<PublishedRelationIngest, RelationIngestPublisherError> {
            self.armed.store(true, Ordering::SeqCst);
            // The two rendezvous, not the watchdog, determine the ordering.
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                let (result, ()) = tokio::join!(
                    publisher.publish(0, 10, Bytes::from_static(PAYLOAD)),
                    async {
                        self.gate.wait().await;
                        during.await;
                        self.gate.wait().await;
                    }
                );
                result
            })
            .await
            .expect("staging or renewal deadlocked")
        }
    }

    #[async_trait]
    impl ObjectStore for PausedStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjectStoreResult<PutResult> {
            self.pause_once(location).await;
            if self.fail_put.swap(false, Ordering::SeqCst) {
                return Err(object_store::Error::NotSupported {
                    source: "injected staging failure".into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> ObjectStoreResult<GetResult> {
            self.pause_once(location).await;
            self.inner.get_opts(location, options).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> ObjectStoreResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, ObjectStoreResult<Path>>,
        ) -> BoxStream<'static, ObjectStoreResult<Path>> {
            self.inner.delete_stream(locations)
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> ObjectStoreResult<()> {
            self.inner.copy_opts(from, to, options).await
        }

        async fn rename_opts(
            &self,
            from: &Path,
            to: &Path,
            options: RenameOptions,
        ) -> ObjectStoreResult<()> {
            self.inner.rename_opts(from, to, options).await
        }
    }

    async fn setup(
        mode: FaultMode,
    ) -> (
        Arc<FaultMeta>,
        Arc<PausedStore>,
        OperatorAuthorityStartupComponents,
    ) {
        let meta = Arc::new(FaultMeta::new(mode));
        let store = Arc::new(PausedStore {
            inner: InMemory::new(),
            armed: AtomicBool::new(false),
            fail_put: AtomicBool::new(false),
            gate: Barrier::new(2),
        });
        let validated = validate_operator_authority(
            ObjectStoreAuthorityRef {
                store_id: "test-store".into(),
                namespace: "default".into(),
            },
            store.clone(),
            "in-memory-test",
            "v1/test-capability-probes",
        )
        .await
        .unwrap();
        let startup = OperatorAuthorityStartupComponents::from_validated_authority(validated);
        (meta, store, startup)
    }

    #[tokio::test]
    async fn renewal_during_put_and_committed_get_keeps_exact_publication() {
        let (meta, store, startup) = setup(FaultMode::AbsentThenRetry).await;
        let writer = RelationIngestPublisher::new(meta.clone(), &startup, config("a")).unwrap();
        let first = writer.start().await.unwrap();
        let other = writer.clone();
        let committed = store
            .publish_during(&writer, async {
                // Another publish must still queue, even across clones.
                assert!(other
                    .publish(10, 20, Bytes::from_static(b"next"))
                    .now_or_never()
                    .is_none());
                meta.inner.set_partition_authority_clock_for_test(75).await;
                let renewed = other.renew().await.unwrap();
                assert_eq!(renewed.owner_epoch, first.owner_epoch);
                assert!(renewed.expires_at_unix_ms > first.expires_at_unix_ms);
                meta.inner
                    .set_partition_authority_clock_for_test(first.expires_at_unix_ms)
                    .await;
            })
            .await
            .unwrap();
        assert_eq!(
            committed.outcome,
            PublishIngestReservationOutcome::Committed
        );
        assert_eq!(meta.calls(), 2); // First publish was lost before Meta.

        let next = RelationIngestPublisher::new(meta.clone(), &startup, config("a")).unwrap();
        let restarted = next.start_after_restart().await.unwrap();
        assert!(restarted.owner_epoch > first.owner_epoch);
        let duplicate = store
            .publish_during(&next, async {
                meta.inner.set_partition_authority_clock_for_test(150).await;
                let renewed = next.renew().await.unwrap();
                assert!(renewed.expires_at_unix_ms > restarted.expires_at_unix_ms);
            })
            .await
            .unwrap();
        assert_eq!(
            duplicate.outcome,
            PublishIngestReservationOutcome::Duplicate
        );
        assert_eq!(duplicate.request_id, committed.request_id);
        assert_eq!(duplicate.reservation, committed.reservation);
        assert_eq!(meta.calls(), 2);
        let records = meta
            .inner
            .list_relation_authoritative_ingest_publications(&first.key)
            .await
            .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].reservation, committed.reservation);
    }

    #[tokio::test]
    async fn failed_stage_preserves_renewed_authority_for_exact_retry() {
        let (meta, store, startup) = setup(FaultMode::PassThrough).await;
        let writer = RelationIngestPublisher::new(meta.clone(), &startup, config("a")).unwrap();
        let first = writer.start().await.unwrap();
        let mut refreshed = None;
        let result = store
            .publish_during(&writer, async {
                meta.inner.set_partition_authority_clock_for_test(50).await;
                refreshed = Some(writer.renew().await.unwrap());
                store.fail_put.store(true, Ordering::SeqCst);
            })
            .await;
        assert!(matches!(
            result,
            Err(RelationIngestPublisherError::Storage(_))
        ));
        assert_eq!(meta.calls(), 0);
        assert_eq!(writer.session().token().await, refreshed);
        meta.inner
            .set_partition_authority_clock_for_test(first.expires_at_unix_ms)
            .await;
        let retry = writer
            .publish(0, 10, Bytes::from_static(PAYLOAD))
            .await
            .unwrap();
        assert_eq!(retry.outcome, PublishIngestReservationOutcome::Committed);
        assert_eq!(meta.calls(), 1);
    }

    #[tokio::test]
    async fn remote_takeover_during_put_rejects_stale_commit_and_allows_adoption() {
        let (meta, store, startup) = setup(FaultMode::PassThrough).await;
        let old = RelationIngestPublisher::new(meta.clone(), &startup, config("a")).unwrap();
        let next = RelationIngestPublisher::new(meta.clone(), &startup, config("b")).unwrap();
        let first = old.start().await.unwrap();
        let result = store
            .publish_during(&old, async {
                meta.inner
                    .set_partition_authority_clock_for_test(first.expires_at_unix_ms)
                    .await;
                let successor = next.start().await.unwrap();
                assert!(successor.owner_epoch > first.owner_epoch);
            })
            .await;
        assert!(matches!(
            result,
            Err(RelationIngestPublisherError::AuthorityLost { .. })
        ));
        assert!(old.session().token().await.is_none());
        assert!(meta
            .inner
            .list_relation_authoritative_ingest_publications(&first.key)
            .await
            .unwrap()
            .is_empty());
        let adopted = next
            .publish(0, 10, Bytes::from_static(PAYLOAD))
            .await
            .unwrap();
        assert_eq!(adopted.outcome, PublishIngestReservationOutcome::Committed);
        assert!(adopted.reservation.writer_epoch > first.owner_epoch);
    }

    #[tokio::test]
    async fn successor_commits_before_stale_put_resumes() {
        let (meta, store, startup) = setup(FaultMode::PassThrough).await;
        let old = RelationIngestPublisher::new(meta.clone(), &startup, config("a")).unwrap();
        let next = RelationIngestPublisher::new(meta.clone(), &startup, config("b")).unwrap();
        let first = old.start().await.unwrap();
        let publications = || {
            meta.inner
                .list_relation_authoritative_ingest_publications(&first.key)
        };
        let mut committed = Vec::new();
        let result = store
            .publish_during(&old, async {
                meta.inner
                    .set_partition_authority_clock_for_test(first.expires_at_unix_ms)
                    .await;
                let successor = next.start().await.unwrap();
                assert!(successor.owner_epoch > first.owner_epoch);
                let adopted = next
                    .publish(0, 10, Bytes::from_static(PAYLOAD))
                    .await
                    .unwrap();
                assert_eq!(adopted.outcome, PublishIngestReservationOutcome::Committed);
                assert_eq!(adopted.reservation.writer_epoch, successor.owner_epoch);
                committed = publications().await.unwrap();
                assert_eq!(committed.len(), 1);
                assert_eq!(committed[0].reservation, adopted.reservation);
                assert_eq!(committed[0].request_id, adopted.request_id);
            })
            .await;
        assert!(matches!(
            result,
            Err(RelationIngestPublisherError::AuthorityLost { .. })
        ));
        assert!(old.session().token().await.is_none());
        assert_eq!(meta.calls(), 2); // Both publishers reached the Meta fence.
        assert_eq!(publications().await.unwrap(), committed);

        let retry = next
            .publish(0, 10, Bytes::from_static(PAYLOAD))
            .await
            .unwrap();
        assert_eq!(retry.outcome, PublishIngestReservationOutcome::Duplicate);
        assert_eq!(retry.request_id, committed[0].request_id);
        assert_eq!(retry.reservation, committed[0].reservation);
        assert_eq!(publications().await.unwrap(), committed);
    }

    #[tokio::test]
    async fn failed_renewal_or_new_local_epoch_aborts_before_publish_without_clearing_successor() {
        for fail in [true, false] {
            let (meta, store, startup) = setup(FaultMode::PassThrough).await;
            let writer = RelationIngestPublisher::new(meta.clone(), &startup, config("a")).unwrap();
            let first = writer.start().await.unwrap();
            let mut expected = None;
            let result = store
                .publish_during(&writer, async {
                    if fail {
                        // Meta's checked clock + TTL overflows.
                        meta.inner
                            .set_partition_authority_clock_for_test(u64::MAX)
                            .await;
                        assert!(matches!(
                            writer.renew().await,
                            Err(RelationIngestPublisherError::AuthorityLost { .. })
                        ));
                    } else {
                        let next = writer.start_after_restart().await.unwrap();
                        assert!(next.owner_epoch > first.owner_epoch);
                        expected = Some(next);
                    }
                })
                .await;
            assert!(matches!(
                result,
                Err(RelationIngestPublisherError::AuthorityLost { .. })
            ));
            assert_eq!(meta.calls(), 0);
            assert_eq!(writer.session().token().await, expected);
        }
    }
}
