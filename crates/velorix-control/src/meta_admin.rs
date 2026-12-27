//! Narrow metadata administration facade for API control-plane wiring.

pub use velorix_meta::{
    validate_bearer_token, AcquireRelationPartitionAuthorityOutcome,
    AcquireRelationPartitionAuthorityRequest, AcquireStandingRuntimeOwnerOutcome,
    AcquireStandingRuntimeOwnerRequest, ActiveViewRecordVersionV1, ActiveViewRegistryReadRequestV1,
    ActiveViewRegistryScopeV1, ActiveViewRegistrySnapshotV1, BeginViewBootstrapOutcome,
    BeginViewBootstrapRequest, BeginViewDependencyEdgeV1, CaptureIngestSourceCutRequest,
    CaptureRelationIngestSourceCutRequest, CaptureRelationIngestSourceCutsRequest,
    CommitIngestRangeOutcome, CompareExchangeActiveViewRecordOutcomeV1,
    CompareExchangeActiveViewRecordRequestV1, CreateActiveViewRecordOutcomeV1,
    CreateActiveViewRecordRequestV1, DemandRelationCatalogLookup,
    DemandStandingRuntimeCheckpointLookup, FixViewBootstrapActivationCutOutcome,
    FixViewBootstrapActivationCutRequest, GrpcClientTlsConfig, GrpcMetaStore,
    ImportActiveViewRegistryOutcomeV1, ImportActiveViewRegistryRequestV1, InMemoryMetaStore,
    IngestRangeReservation, IngestSourceCutV1, IngestSourceRelationIdentityV1, MetaStore,
    MetaStoreCapabilities, MetaStoreError, PromoteViewBootstrapOutcome,
    PromoteViewBootstrapRequest, PromoteViewBootstrapWithActiveViewRecordRequestV1,
    PublishIngestReservationOutcome, PublishRelationIngestReservationRequest,
    PublishStandingRuntimeCheckpointOutcome, PublishStandingRuntimeCheckpointRequest,
    PublishedInputBootstrapCursorV1, PublishedInputBootstrapProgressV1,
    ReacquireStandingRuntimeOwnerRequest, ReadDemandMetadataBatchRequest,
    ReadDemandMetadataBatchResponse, RelationAuthoritativeIngestPublication,
    RelationIngestCapability, RelationIngestPartitionCutV1, RelationIngestPublicationRefV1,
    RelationIngestSourceCutV1, RelationIngestSourceIdentityCutV1, RelationPartitionAuthorityKey,
    RelationPartitionAuthorityToken, ReserveIngestRangeOutcome,
    ReserveRelationAuthoritativeIngestRangeRequest, StandingRuntimeCheckpointPointer,
    StandingRuntimeFencingCapability, StandingRuntimeOwnerClaim, StandingRuntimeOwnerToken,
    StoreRelationCatalogOutcome, ViewBootstrapControlV1, ViewBootstrapLifecycleV1,
    INGEST_SOURCE_IDENTITY_GENERATION_V1, MAX_META_GRPC_MESSAGE_BYTES,
    PUBLISHED_INPUT_BOOTSTRAP_SCHEMA_VERSION_V1, RELATION_INGEST_SOURCE_CUT_SCHEMA_VERSION_V1,
    ROOT_CAS_AUTHORITY_CLOCK_KIND, STANDING_RUNTIME_BACKEND_TIME_SOURCE_RAFT_REPLICATED,
    STANDING_RUNTIME_FENCING_CAPABILITY_SCHEMA_VERSION,
    STANDING_RUNTIME_LEASE_AUTHORITY_KIND_RAFT_REPLICATED_TIME,
    STANDING_RUNTIME_LEASE_EXPIRY_SEMANTICS_BACKEND_WALL_CLOCK_TTL,
    STANDING_RUNTIME_LEASE_EXPIRY_SEMANTICS_OPERATION_DRIVEN_LOGICAL,
    STANDING_RUNTIME_OUTPUT_COMMIT_REF_PREFIX, STANDING_RUNTIME_OUTPUT_DELTA_REF_PREFIX,
    STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX,
    STANDING_RUNTIME_OWNER_SCOPE_KIND_TENANT_PROGRAM_VIEW,
};

/// gRPC server surface used by in-process test harnesses. The API crate
/// depends on this facade instead of the metadata crate directly, so the
/// crate boundary stays intact while tests can still host a local server.
pub use velorix_meta::{proto, MetaGrpcService};

#[cfg(feature = "rhiza-backend")]
pub use velorix_meta::rhiza_meta::RhizaKvMetaStore;
