use std::{
    convert::Infallible,
    future::{ready, Ready},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Barrier,
    },
    task::{Context, Poll},
    time::Duration,
};

#[cfg(feature = "rhiza-backend")]
use tempfile::TempDir;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::{http, Service};
use tonic::{metadata::MetadataValue, transport::Server, Request};
use velorix_core::standing_program::{
    RuntimeCheckpointInputCoverageV1, RuntimeCheckpointPartitionCoverageV1,
    RuntimeCheckpointRelationCoverageV1, RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1,
};
#[cfg(feature = "rhiza-backend")]
use velorix_meta::GrpcClientTlsConfig;
use velorix_meta::{
    proto::{
        velorix_meta_server::{VelorixMeta, VelorixMetaServer},
        AcquireStandingRuntimeOwnerRequest as ProtoAcquireStandingRuntimeOwnerRequest,
        BeginViewBootstrapRequest as ProtoBeginViewBootstrapRequest,
        CaptureIngestSourceCutRequest as ProtoCaptureIngestSourceCutRequest,
        PublishStandingRuntimeCheckpointRequest,
        ReadDemandMetadataBatchRequest as ProtoReadDemandMetadataBatchRequest,
        ReadMetaStoreCapabilitiesRequest, ReadRelationCatalogRequest,
        ReadStandingRuntimeCheckpointRequest, ReadStandingRuntimeOwnerRequest,
        ReadViewBootstrapRequest as ProtoReadViewBootstrapRequest, ReserveIngestRangeRequest,
        StandingRuntimeCheckpointPointer as ProtoCheckpointPointer,
        StandingRuntimeOwnerToken as ProtoOwnerToken, StoreRelationCatalogRequest,
    },
    validate_bearer_token, AcquireRelationPartitionAuthorityOutcome,
    AcquireRelationPartitionAuthorityRequest, AcquireStandingRuntimeOwnerOutcome,
    BeginViewBootstrapOutcome, BeginViewBootstrapRequest, CaptureIngestSourceCutRequest,
    CaptureRelationIngestSourceCutRequest, CaptureRelationIngestSourceCutsRequest,
    CommitIngestRangeOutcome, DemandRelationCatalogLookup, FixViewBootstrapActivationCutOutcome,
    FixViewBootstrapActivationCutRequest, GrpcMetaStore, InMemoryMetaStore, IngestRangeReservation,
    IngestSourceRelationIdentityV1, MetaGrpcService, MetaStore, PartitionAuthorityKey,
    PartitionCheckpointPointer, PromoteViewBootstrapOutcome, PromoteViewBootstrapRequest,
    PublishIngestReservationOutcome, PublishIngestReservationRequest,
    PublishPartitionCheckpointPointerOutcome, PublishPartitionCheckpointPointerRequest,
    PublishRelationIngestReservationRequest, PublishStandingRuntimeCheckpointOutcome,
    ReadDemandMetadataBatchRequest, RelationPartitionAuthorityKey,
    ReserveAuthoritativeIngestRangeRequest, ReserveIngestRangeOutcome,
    ReserveRelationAuthoritativeIngestRangeRequest, StandingRuntimeCheckpointPointer,
    StandingRuntimeOwnerToken, StoreRelationCatalogOutcome,
};
#[cfg(feature = "rhiza-backend")]
use velorix_meta::{rhiza_kv::RhizaKvStore, rhiza_meta::RhizaKvMetaStore};

mod common;

/// Simulates an old metadata server: it advertises the service but has no
/// guarded-publication method, so the client must fail closed on UNIMPLEMENTED
/// instead of retrying through the ordinary publication RPC.
#[derive(Clone)]
struct LegacyMetaService {
    guarded_calls: Arc<AtomicUsize>,
    ordinary_calls: Arc<AtomicUsize>,
}

impl Service<http::Request<tonic::body::Body>> for LegacyMetaService {
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        if request
            .uri()
            .path()
            .ends_with("/PublishStandingRuntimeCheckpointGuarded")
        {
            self.guarded_calls.fetch_add(1, Ordering::SeqCst);
        } else if request
            .uri()
            .path()
            .ends_with("/PublishStandingRuntimeCheckpoint")
        {
            self.ordinary_calls.fetch_add(1, Ordering::SeqCst);
        }
        ready(Ok(http::Response::builder()
            .status(http::StatusCode::OK)
            .header("content-type", "application/grpc")
            .header("grpc-status", "12")
            .body(tonic::body::Body::empty())
            .expect("legacy gRPC status response")))
    }
}

impl tonic::server::NamedService for LegacyMetaService {
    const NAME: &'static str = "velorix.meta.v1.VelorixMeta";
}

#[tokio::test]
async fn grpc_service_exposes_meta_store_capabilities() {
    let service = MetaGrpcService::new(InMemoryMetaStore::default());

    let response = service
        .read_meta_store_capabilities(Request::new(ReadMetaStoreCapabilitiesRequest {}))
        .await
        .unwrap()
        .into_inner();
    let capability = response
        .standing_runtime_fencing
        .expect("capability should be present");

    assert_eq!(capability.backend_name, "in-memory");
    assert!(!capability.production_multi_writer_safe);
    assert!(capability.linearizable_owner_lease);
}

#[cfg(feature = "rhiza-backend")]
#[tokio::test]
async fn grpc_rhiza_backend_requires_bearer_and_executes_linearizable_store_path() {
    let directory = TempDir::new().unwrap();
    let kv = RhizaKvStore::open(directory.path().display().to_string(), "grpc-rhiza-node")
        .await
        .unwrap();
    let endpoint = {
        let service =
            MetaGrpcService::with_bearer_token(RhizaKvMetaStore::new(kv), "grpc-rhiza-secret")
                .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            Server::builder()
                .add_service(VelorixMetaServer::new(service))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        format!("http://{addr}")
    };

    let unauthenticated = GrpcMetaStore::connect(endpoint.clone()).await.unwrap();
    let error = unauthenticated
        .read_meta_store_capabilities()
        .await
        .unwrap_err();
    let error_debug = format!("{error:?}");
    assert!(
        matches!(
        error,
        velorix_meta::MetaStoreError::Remote(message)
            if message.to_ascii_lowercase().contains("authentication")
        ),
        "unexpected unauthenticated response: {error_debug}"
    );

    let authenticated = GrpcMetaStore::connect_with_bearer_token(endpoint, "grpc-rhiza-secret")
        .await
        .unwrap();
    let capabilities = authenticated.read_meta_store_capabilities().await.unwrap();
    assert_eq!(
        capabilities.standing_runtime_fencing.backend_name,
        "rhiza-kv"
    );
    assert!(
        !capabilities
            .standing_runtime_fencing
            .production_multi_writer_safe
    );
    assert!(
        capabilities
            .standing_runtime_fencing
            .multi_writer_fencing_safe
    );
    assert!(
        !capabilities
            .standing_runtime_fencing
            .bounded_wall_clock_failover
    );
    assert!(
        !capabilities
            .standing_runtime_fencing
            .production_bounded_failover_safe
    );
    assert_eq!(
        authenticated
            .store_relation_catalog(common::orders_relation_catalog("v1"))
            .await
            .unwrap(),
        velorix_meta::StoreRelationCatalogOutcome::Created
    );
    let cuts = authenticated
        .capture_relation_ingest_source_cuts(CaptureRelationIngestSourceCutsRequest {
            namespace: "default".into(),
            relations: vec![IngestSourceRelationIdentityV1 {
                relation_id: "orders".into(),
                relation_version: "v1".into(),
                relation_generation: 1,
                schema_fingerprint: common::orders_relation_catalog("v1")
                    .schema_fingerprint
                    .to_string(),
            }],
        })
        .await
        .unwrap();
    assert_eq!(cuts.len(), 1);
    assert_eq!(cuts[0].relation.relation_id, "orders");
    assert!(cuts[0].cut.partitions.is_empty());
}

#[cfg(feature = "rhiza-backend")]
#[tokio::test]
async fn grpc_rhiza_backend_native_mtls_requires_trusted_client_identity() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    use rcgen::{
        BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
        KeyUsagePurpose,
    };

    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages.push(KeyUsagePurpose::KeyCertSign);
    ca_params.key_usages.push(KeyUsagePurpose::DigitalSignature);
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Box::leak(Box::new(Issuer::new(ca_params, ca_key)));

    let mut server_params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    server_params
        .extended_key_usages
        .push(ExtendedKeyUsagePurpose::ServerAuth);
    let server_key = KeyPair::generate().unwrap();
    let server_cert = server_params.signed_by(&server_key, issuer).unwrap();

    let mut client_params = CertificateParams::new(vec!["client".to_string()]).unwrap();
    client_params
        .extended_key_usages
        .push(ExtendedKeyUsagePurpose::ClientAuth);
    let client_key = KeyPair::generate().unwrap();
    let client_cert = client_params.signed_by(&client_key, issuer).unwrap();

    let other_client =
        rcgen::generate_simple_self_signed(vec!["wrong-client".to_string()]).unwrap();
    let directory = TempDir::new().unwrap();
    let kv = RhizaKvStore::open(directory.path().display().to_string(), "grpc-mtls-rhiza")
        .await
        .unwrap();
    let service =
        MetaGrpcService::with_bearer_token(RhizaKvMetaStore::new(kv), "grpc-mtls-secret").unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_identity = tonic::transport::Identity::from_pem(
        format!("{}\n{}", server_cert.pem(), ca_cert.pem()),
        server_key.serialize_pem(),
    );
    let ca_pem = ca_cert.pem();
    tokio::spawn(async move {
        Server::builder()
            .tls_config(
                tonic::transport::ServerTlsConfig::new()
                    .identity(server_identity)
                    .client_ca_root(tonic::transport::Certificate::from_pem(ca_pem)),
            )
            .unwrap()
            .add_service(VelorixMetaServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let endpoint = format!("https://localhost:{}/", addr.port());
    let ca_pem = ca_cert.pem().into_bytes();

    let no_client = match GrpcMetaStore::connect_with_tls(
        endpoint.clone(),
        GrpcClientTlsConfig {
            domain_name: "localhost".into(),
            ca_cert_pem: ca_pem.clone(),
            client_cert_pem: None,
            client_key_pem: None,
        },
    )
    .await
    {
        Ok(store) => store.read_meta_store_capabilities().await,
        Err(error) => Err(error),
    };
    assert!(
        no_client.is_err(),
        "mTLS must reject a client without identity"
    );

    let wrong_client = match GrpcMetaStore::connect_with_tls(
        endpoint.clone(),
        GrpcClientTlsConfig {
            domain_name: "localhost".into(),
            ca_cert_pem: ca_pem.clone(),
            client_cert_pem: Some(other_client.cert.pem().into_bytes()),
            client_key_pem: Some(other_client.signing_key.serialize_pem().into_bytes()),
        },
    )
    .await
    {
        Ok(store) => store.read_meta_store_capabilities().await,
        Err(error) => Err(error),
    };
    assert!(
        wrong_client.is_err(),
        "mTLS must reject an untrusted client identity"
    );

    let client = GrpcMetaStore::connect_with_bearer_token_and_tls(
        endpoint.clone(),
        "grpc-mtls-secret",
        GrpcClientTlsConfig {
            domain_name: "localhost".into(),
            ca_cert_pem: ca_pem,
            client_cert_pem: Some(format!("{}\n{}", client_cert.pem(), ca_cert.pem()).into_bytes()),
            client_key_pem: Some(client_key.serialize_pem().into_bytes()),
        },
    )
    .await
    .unwrap();
    let capabilities = client.read_meta_store_capabilities().await.unwrap();
    assert_eq!(
        capabilities.standing_runtime_fencing.backend_name,
        "rhiza-kv"
    );
    // The replacement transport must retain the trusted CA, client identity,
    // domain, endpoint, and application bearer token, including through Arc.
    let isolated = std::sync::Arc::new(client.clone())
        .isolated_owner_renewal_store()
        .await
        .unwrap()
        .expect("gRPC renewal requires independent transport");
    let isolated_capabilities = isolated.read_meta_store_capabilities().await.unwrap();
    assert_eq!(
        isolated_capabilities.standing_runtime_fencing.backend_name,
        "rhiza-kv"
    );
    assert!(
        isolated_capabilities
            .standing_runtime_fencing
            .control_plane_auth_enforced
    );
    assert!(
        capabilities
            .standing_runtime_fencing
            .control_plane_auth_enforced
    );

    // The trusted mTLS identity authenticates the transport only; the
    // application bearer token remains independently mandatory.
    let no_bearer = GrpcMetaStore::connect_with_tls(
        endpoint,
        GrpcClientTlsConfig {
            domain_name: "localhost".into(),
            ca_cert_pem: ca_cert.pem().into_bytes(),
            client_cert_pem: Some(format!("{}\n{}", client_cert.pem(), ca_cert.pem()).into_bytes()),
            client_key_pem: Some(client_key.serialize_pem().into_bytes()),
        },
    )
    .await
    .unwrap();
    let no_bearer_error = no_bearer.read_meta_store_capabilities().await.unwrap_err();
    let no_bearer_message = no_bearer_error.to_string();
    assert!(
        no_bearer_message.contains("authentication credentials")
            || no_bearer_message.contains("bearer token"),
        "trusted mTLS without bearer must be rejected: {no_bearer_message}"
    );
}

#[tokio::test]
async fn grpc_service_stores_reads_catalog_and_reserves_ingest_range() {
    let service = MetaGrpcService::new(InMemoryMetaStore::default());
    let catalog = common::orders_relation_catalog("v1");
    let catalog_json = serde_json::to_vec(&catalog).unwrap();

    let store_response = service
        .store_relation_catalog(Request::new(StoreRelationCatalogRequest {
            catalog_json: catalog_json.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    let read_response = service
        .read_relation_catalog(Request::new(ReadRelationCatalogRequest {
            relation_id: "orders".to_string(),
            relation_version: "v1".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    let batch_response = service
        .read_demand_metadata_batch(Request::new(ProtoReadDemandMetadataBatchRequest {
            request_json: serde_json::to_vec(&ReadDemandMetadataBatchRequest {
                source_cuts: None,
                relation_catalogs: vec![DemandRelationCatalogLookup {
                    relation_id: "orders".into(),
                    relation_version: "v1".into(),
                }],
                standing_runtime_checkpoint: None,
            })
            .unwrap(),
        }))
        .await
        .unwrap()
        .into_inner();
    let batch: velorix_meta::ReadDemandMetadataBatchResponse =
        serde_json::from_slice(&batch_response.response_json).unwrap();
    assert_eq!(batch.relation_catalogs, vec![catalog.clone()]);
    let arbitrary_key = service
        .read_demand_metadata_batch(Request::new(ProtoReadDemandMetadataBatchRequest {
            request_json: br#"{"object_key":"arbitrary"}"#.to_vec(),
        }))
        .await
        .unwrap_err();
    assert_eq!(arbitrary_key.code(), tonic::Code::InvalidArgument);
    let reserve_response = service
        .reserve_ingest_range(Request::new(ReserveIngestRangeRequest {
            stream_id: "orders".to_string(),
            partition_id: 0,
            start_offset_inclusive: 0,
            end_offset_exclusive: 100,
            batch_key:
                "v1/ingest/orders/p=0000000000/00000000000000000000-00000000000000000100.batch"
                    .to_string(),
            payload_digest: "sha256:first".to_string(),
            relation_id: "orders".to_string(),
            relation_version: "v1".to_string(),
            schema_fingerprint: catalog.schema_fingerprint.as_str().to_string(),
            writer_epoch: 7,
        }))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(store_response.outcome, "created");
    assert_eq!(read_response.catalog_json, catalog_json);
    assert_eq!(reserve_response.outcome, "reserved");
}

#[tokio::test]
async fn grpc_service_requires_bearer_token_when_auth_is_configured() {
    let service =
        MetaGrpcService::with_bearer_token(InMemoryMetaStore::default(), "secret").unwrap();
    let unauthenticated = service
        .read_meta_store_capabilities(Request::new(ReadMetaStoreCapabilitiesRequest {}))
        .await
        .unwrap_err();
    assert_eq!(unauthenticated.code(), tonic::Code::Unauthenticated);

    let mut request = Request::new(ReadMetaStoreCapabilitiesRequest {});
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from("Bearer secret").unwrap(),
    );
    let capability = service
        .read_meta_store_capabilities(request)
        .await
        .unwrap()
        .into_inner()
        .standing_runtime_fencing
        .unwrap();
    assert!(capability.control_plane_auth_enforced);
    assert!(!capability.multi_writer_fencing_safe);
    assert!(!capability.bounded_wall_clock_failover);
    assert!(!capability.production_multi_writer_safe);
}

#[tokio::test]
async fn grpc_service_rejects_every_rpc_without_valid_bearer_token() {
    let service =
        MetaGrpcService::with_bearer_token(InMemoryMetaStore::default(), "secret").unwrap();
    let catalog = common::orders_relation_catalog("v1");
    let catalog_json = serde_json::to_vec(&catalog).unwrap();

    assert_eq!(
        service
            .read_meta_store_capabilities(Request::new(ReadMetaStoreCapabilitiesRequest {}))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        service
            .store_relation_catalog(malformed_authorization_request(
                StoreRelationCatalogRequest {
                    catalog_json: catalog_json.clone(),
                }
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        service
            .read_relation_catalog(wrong_bearer_request(ReadRelationCatalogRequest {
                relation_id: "orders".to_string(),
                relation_version: "v1".to_string(),
            }))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        service
            .read_demand_metadata_batch(wrong_bearer_request(ProtoReadDemandMetadataBatchRequest {
                request_json: b"{}".to_vec(),
            }))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        service
            .reserve_ingest_range(wrong_bearer_request(reserve_ingest_range_request(&catalog)))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        service
            .commit_ingest_range(wrong_bearer_request(reserve_ingest_range_request(&catalog)))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        service
            .capture_ingest_source_cut(wrong_bearer_request(ProtoCaptureIngestSourceCutRequest {
                request_json: serde_json::to_vec(&source_cut_request(&catalog)).unwrap(),
            },))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        service
            .begin_view_bootstrap(wrong_bearer_request(ProtoBeginViewBootstrapRequest {
                request_json: serde_json::to_vec(&view_bootstrap_request(&catalog)).unwrap(),
            }))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        service
            .read_view_bootstrap(wrong_bearer_request(ProtoReadViewBootstrapRequest {
                tenant_id: "default".to_string(),
                program_id: "orders-view".to_string(),
                view_id: "orders-view".to_string(),
            }))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        service
            .acquire_standing_runtime_owner(wrong_bearer_request(proto_owner_request("owner-a")))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        service
            .read_standing_runtime_owner(wrong_bearer_request(proto_read_owner_request()))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        service
            .publish_standing_runtime_checkpoint(wrong_bearer_request(
                proto_publish_checkpoint_request(1, "a", "owner-a", 1)
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        service
            .read_standing_runtime_checkpoint(wrong_bearer_request(proto_read_checkpoint_request()))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );

    let store_response = service
        .store_relation_catalog(bearer_request(
            StoreRelationCatalogRequest {
                catalog_json: catalog_json.clone(),
            },
            "secret",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(store_response.outcome, "created");
    service
        .read_relation_catalog(bearer_request(
            ReadRelationCatalogRequest {
                relation_id: "orders".to_string(),
                relation_version: "v1".to_string(),
            },
            "secret",
        ))
        .await
        .unwrap();
    service
        .reserve_ingest_range(bearer_request(
            reserve_ingest_range_request(&catalog),
            "secret",
        ))
        .await
        .unwrap();
    let claim = service
        .acquire_standing_runtime_owner(bearer_request(proto_owner_request("owner-a"), "secret"))
        .await
        .unwrap()
        .into_inner()
        .claim
        .unwrap();
    service
        .read_standing_runtime_owner(bearer_request(proto_read_owner_request(), "secret"))
        .await
        .unwrap();
    service
        .publish_standing_runtime_checkpoint(bearer_request(
            proto_publish_checkpoint_request(1, "a", "owner-a", claim.owner_epoch),
            "secret",
        ))
        .await
        .unwrap();
    service
        .read_standing_runtime_checkpoint(bearer_request(proto_read_checkpoint_request(), "secret"))
        .await
        .unwrap();
}

#[test]
fn bearer_token_validation_rejects_empty_whitespace_and_control_characters() {
    assert!(validate_bearer_token("secret").is_ok());
    assert!(validate_bearer_token("").is_err());
    assert!(validate_bearer_token("   ").is_err());
    assert!(validate_bearer_token(" secret").is_err());
    assert!(validate_bearer_token("sec ret").is_err());
    assert!(validate_bearer_token("secret\n").is_err());
    assert!(MetaGrpcService::with_bearer_token(InMemoryMetaStore::default(), "   ").is_err());
}

#[tokio::test]
async fn grpc_conditional_owner_renewal_retains_epoch_and_rejects_foreign_token() {
    let endpoint = spawn_meta_service().await;
    let store = GrpcMetaStore::connect(endpoint).await.unwrap();
    let acquired = store
        .acquire_standing_runtime_owner(owner_request("renew-owner"))
        .await
        .unwrap();
    let AcquireStandingRuntimeOwnerOutcome::Acquired(claim) = acquired else {
        panic!("expected acquired");
    };
    let token = velorix_meta::StandingRuntimeOwnerToken {
        tenant_id: claim.tenant_id.clone(),
        program_id: claim.program_id.clone(),
        view_id: claim.view_id.clone(),
        owner_id: claim.owner_id.clone(),
        owner_epoch: claim.owner_epoch,
    };
    let renewed = store
        .renew_standing_runtime_owner(token.clone(), 30_000)
        .await
        .unwrap();
    assert_eq!(renewed.owner_epoch, token.owner_epoch);
    assert_eq!(renewed.owner_id, token.owner_id);
    let mut foreign = token;
    foreign.owner_epoch += 1;
    assert!(store
        .renew_standing_runtime_owner(foreign, 30_000)
        .await
        .is_err());
}

#[tokio::test]
async fn grpc_acquire_owner_rejects_non_origin_endpoints() {
    let service = MetaGrpcService::new(InMemoryMetaStore::default());
    for endpoint in [
        "ftp://api.example",
        "http:///missing-host",
        "http://user:pass@api.example",
        "http://api.example/path",
        "http://api.example?route=elsewhere",
        "http://api.example#fragment",
    ] {
        let mut request = proto_owner_request("owner-a");
        request.owner_endpoint = endpoint.to_string();
        let error = service
            .acquire_standing_runtime_owner(Request::new(request))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{endpoint}");
    }
}

#[tokio::test]
async fn grpc_meta_store_round_trips_through_service_endpoint() {
    let endpoint = spawn_meta_service().await;
    let store = GrpcMetaStore::connect(endpoint).await.unwrap();
    let catalog = common::orders_relation_catalog("v1");

    let created = store.store_relation_catalog(catalog.clone()).await.unwrap();
    let read = store.read_relation_catalog("orders", "v1").await.unwrap();
    let capability = store
        .read_meta_store_capabilities()
        .await
        .unwrap()
        .standing_runtime_fencing;

    assert_eq!(created, StoreRelationCatalogOutcome::Created);
    assert_eq!(read, catalog);
    assert_eq!(capability.backend_name, "in-memory");
    assert_eq!(capability.backend_time_source_kind, "process_clock");
    assert_eq!(
        capability.backend_time_blocked_reason,
        "in_memory_process_clock_not_backend_authority"
    );
    assert_eq!(capability.lease_authority_kind, "process_local");
    assert_eq!(capability.lease_expiry_semantics, "process_clock_ttl");
    assert!(!capability.multi_writer_fencing_safe);
    assert!(!capability.bounded_wall_clock_failover);
    assert!(!capability.production_multi_writer_safe);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grpc_meta_store_allows_independent_rpcs_to_enter_concurrently() {
    let (endpoint, entered) = spawn_barrier_meta_service().await;
    let store = Arc::new(GrpcMetaStore::connect(endpoint).await.unwrap());

    let first_store = Arc::clone(&store);
    let first = tokio::spawn(async move { first_store.read_meta_store_capabilities().await });
    let second_store = Arc::clone(&store);
    let second = tokio::spawn(async move { second_store.read_meta_store_capabilities().await });

    let (first, second) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(first, second)
    })
    .await
    .expect("independent RPCs should not be serialized by the client");
    first.unwrap().unwrap();
    second.unwrap().unwrap();
    assert_eq!(entered.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn grpc_meta_store_round_trips_active_registry_and_fenced_bootstrap() {
    let endpoint = spawn_meta_service().await;
    let store = GrpcMetaStore::connect(endpoint).await.unwrap();
    let catalog = common::orders_relation_catalog("v1");
    let reservation = ingest_range_reservation(&catalog);
    let registry_scope = velorix_meta::ActiveViewRegistryScopeV1 {
        authority_store_id: "grpc-authority".to_string(),
        namespace: "grpc-registry".to_string(),
    };
    let runtime_record = velorix_storage::materialized_view_registry::ActiveMaterializedViewRecord {
        schema_version: 3,
        view_id: "orders-view".to_string(),
        spec_hash: "sha256:orders-spec".to_string(),
        execution_mode: Some(
            velorix_storage::materialized_view_registry::MaterializedViewExecutionMode::StandingRuntime,
        ),
        api: None,
        artifact: None,
        runtime: Some(
            velorix_storage::materialized_view_registry::MaterializedViewRuntimeBinding {
                runtime_kind: "materialized_view_runtime".to_string(),
                runtime_version: "v1".to_string(),
                standing_program_identity: velorix_core::standing_program::StandingProgramIdentity {
                    tenant_id: "default".to_string(),
                    program_id: "orders-view".to_string(),
                    view_ids: vec!["orders-view".to_string()],
                    sql_hash: "sql-hash".to_string(),
                    input_catalog_hash: "input-hash".to_string(),
                    output_schema_hash: "output-hash".to_string(),
                    planner_identity: "planner".to_string(),
                    builtin_runtime_identities: vec![],
                    runtime_capabilities: vec![],
                    runtime_compatibility: "v1".to_string(),
                    checkpoint_codec_identity: "v1".to_string(),
                    native_code_policy: velorix_core::standing_program::NativeCodePolicy::DisabledNoExternalDependencies,
                },
                logical_plan: None,
                published_relations: Vec::new(),
                input_bindings: Vec::new(),
            },
        ),
        lifecycle: Some(
            velorix_storage::materialized_view_registry::MaterializedViewLifecycleStatus::
                standing_runtime_deploying(None),
        ),
    };
    assert_eq!(
        store
            .import_active_view_registry(velorix_meta::ImportActiveViewRegistryRequestV1 {
                scope: registry_scope.clone(),
                records: vec![runtime_record.clone()],
            })
            .await
            .unwrap(),
        velorix_meta::ImportActiveViewRegistryOutcomeV1::Imported
    );
    let initial_registry = store
        .read_active_view_registry_snapshot(velorix_meta::ActiveViewRegistryReadRequestV1 {
            scope: registry_scope.clone(),
        })
        .await
        .unwrap();
    assert!(initial_registry.imported);
    assert_eq!(initial_registry.records.len(), 1);
    assert_eq!(initial_registry.records[0].record, runtime_record);
    for other_scope in [
        velorix_meta::ActiveViewRegistryScopeV1 {
            authority_store_id: registry_scope.authority_store_id.clone(),
            namespace: "other-namespace".to_string(),
        },
        velorix_meta::ActiveViewRegistryScopeV1 {
            authority_store_id: "other-authority".to_string(),
            namespace: registry_scope.namespace.clone(),
        },
    ] {
        let isolated = store
            .read_active_view_registry_snapshot(velorix_meta::ActiveViewRegistryReadRequestV1 {
                scope: other_scope,
            })
            .await
            .unwrap();
        assert!(!isolated.imported);
        assert!(isolated.records.is_empty());
    }

    let created_record =
        velorix_storage::materialized_view_registry::ActiveMaterializedViewRecord {
            schema_version: 3,
            view_id: "created-view".to_string(),
            spec_hash: "sha256:created-one".to_string(),
            execution_mode: None,
            api: None,
            artifact: None,
            runtime: None,
            lifecycle: None,
        };
    assert!(matches!(
        store
            .create_active_view_record(velorix_meta::CreateActiveViewRecordRequestV1 {
                scope: registry_scope.clone(),
                record: created_record.clone(),
            })
            .await
            .unwrap(),
        velorix_meta::CreateActiveViewRecordOutcomeV1::Created(versioned)
            if versioned.generation == 1
    ));
    let stale = store
        .compare_exchange_active_view_record(
            velorix_meta::CompareExchangeActiveViewRecordRequestV1 {
                scope: registry_scope.clone(),
                view_id: "created-view".to_string(),
                expected_generation: 9,
                record: velorix_storage::materialized_view_registry::ActiveMaterializedViewRecord {
                    spec_hash: "sha256:stale".to_string(),
                    ..created_record.clone()
                },
                owner: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        stale,
        velorix_meta::CompareExchangeActiveViewRecordOutcomeV1::Conflict
    );
    assert!(matches!(
        store
            .compare_exchange_active_view_record(
                velorix_meta::CompareExchangeActiveViewRecordRequestV1 {
                    scope: registry_scope.clone(),
                    view_id: "created-view".to_string(),
                    expected_generation: 1,
                    record: velorix_storage::materialized_view_registry::ActiveMaterializedViewRecord {
                        spec_hash: "sha256:created-two".to_string(),
                        ..created_record
                    },
                    owner: None,
                },
            )
            .await
            .unwrap(),
        velorix_meta::CompareExchangeActiveViewRecordOutcomeV1::Updated(versioned)
            if versioned.generation == 2
    ));

    assert_eq!(
        store
            .reserve_ingest_range(reservation.clone())
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Reserved
    );
    assert_eq!(
        store.commit_ingest_range(reservation).await.unwrap(),
        CommitIngestRangeOutcome::Committed
    );
    let cut = store
        .capture_ingest_source_cut(source_cut_request(&catalog))
        .await
        .unwrap();

    assert_eq!(cut.input_catalog_epoch, 1);
    assert_eq!(cut.relations.len(), 1);
    assert_eq!(cut.relations[0].partitions.len(), 1);
    assert_eq!(cut.relations[0].partitions[0].base_offset_inclusive, 0);
    assert_eq!(
        cut.relations[0].partitions[0].committed_offset_exclusive,
        100
    );
    let bootstrap = match store
        .begin_view_bootstrap(view_bootstrap_request(&catalog))
        .await
        .unwrap()
    {
        BeginViewBootstrapOutcome::Created(control) => control,
        other => panic!("unexpected bootstrap outcome: {other:?}"),
    };
    assert_eq!(bootstrap.bootstrap_cut, cut);
    assert_eq!(
        store
            .read_view_bootstrap("default", "orders-view", "orders-view")
            .await
            .unwrap(),
        Some(bootstrap.clone())
    );

    let owner = match store
        .acquire_standing_runtime_owner(velorix_meta::AcquireStandingRuntimeOwnerRequest {
            tenant_id: "default".to_string(),
            program_id: "orders-view".to_string(),
            view_id: "orders-view".to_string(),
            owner_id: "owner-a".to_string(),
            ttl_ms: 30_000,
        })
        .await
        .unwrap()
    {
        AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => StandingRuntimeOwnerToken {
            tenant_id: claim.tenant_id,
            program_id: claim.program_id,
            view_id: claim.view_id,
            owner_id: claim.owner_id,
            owner_epoch: claim.owner_epoch,
        },
        other => panic!("unexpected owner outcome: {other:?}"),
    };
    let mut active_runtime_record = runtime_record;
    active_runtime_record.lifecycle = Some(
        velorix_storage::materialized_view_registry::MaterializedViewLifecycleStatus::
            standing_runtime(),
    );
    assert!(store
        .compare_exchange_active_view_record(
            velorix_meta::CompareExchangeActiveViewRecordRequestV1 {
                scope: registry_scope.clone(),
                view_id: "orders-view".to_string(),
                expected_generation: 1,
                record: active_runtime_record.clone(),
                owner: None,
            },
        )
        .await
        .is_err());
    assert!(matches!(
        store
            .compare_exchange_active_view_record(
                velorix_meta::CompareExchangeActiveViewRecordRequestV1 {
                    scope: registry_scope.clone(),
                    view_id: "orders-view".to_string(),
                    expected_generation: 1,
                    record: active_runtime_record.clone(),
                    owner: Some(owner.clone()),
                },
            )
            .await
            .unwrap(),
        velorix_meta::CompareExchangeActiveViewRecordOutcomeV1::Updated(versioned)
            if versioned.generation == 2
    ));
    let mut pointer = checkpoint_pointer(1, "a");
    pointer.program_id = "orders-view".to_string();
    pointer.view_id = "orders-view".to_string();
    pointer.checkpoint_key = format!(
        "v1/standing-runtime-checkpoints/default/orders-view/orders-view/epochs/{:020}/sha256/{}.checkpoint.arrow",
        pointer.logical_epoch,
        pointer.content_hash.strip_prefix("sha256:").unwrap()
    );
    let coverage = RuntimeCheckpointInputCoverageV1 {
        schema_version: RUNTIME_CHECKPOINT_INPUT_COVERAGE_SCHEMA_VERSION_V1,
        view_generation: bootstrap.bootstrap_generation,
        plan_hash: bootstrap.plan_hash.clone(),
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
    pointer.bootstrap_generation = bootstrap.bootstrap_generation;
    pointer.plan_hash = bootstrap.plan_hash.clone();
    pointer.coverage_hash = coverage.stable_hash().unwrap();
    pointer.input_coverage = Some(coverage);
    store
        .publish_standing_runtime_checkpoint(
            velorix_meta::PublishStandingRuntimeCheckpointRequest {
                expected_previous: None,
                candidate: pointer.clone(),
                owner: owner.clone(),
                expected_relation_source_cuts: None,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        store
            .fix_view_bootstrap_activation_cut(FixViewBootstrapActivationCutRequest {
                tenant_id: "default".to_string(),
                program_id: "orders-view".to_string(),
                view_id: "orders-view".to_string(),
                bootstrap_generation: bootstrap.bootstrap_generation,
                plan_hash: bootstrap.plan_hash.clone(),
                owner: owner.clone(),
            })
            .await
            .unwrap(),
        FixViewBootstrapActivationCutOutcome::Fixed(_)
    ));
    assert!(matches!(
        store
            .promote_view_bootstrap_with_active_view_record(
                velorix_meta::PromoteViewBootstrapWithActiveViewRecordRequestV1 {
                    bootstrap: PromoteViewBootstrapRequest {
                        tenant_id: "default".to_string(),
                        program_id: "orders-view".to_string(),
                        view_id: "orders-view".to_string(),
                        bootstrap_generation: bootstrap.bootstrap_generation,
                        plan_hash: bootstrap.plan_hash,
                        checkpoint: pointer,
                        owner,
                    },
                    scope: registry_scope.clone(),
                    expected_generation: 2,
                    record: active_runtime_record,
                },
            )
            .await
            .unwrap(),
        PromoteViewBootstrapOutcome::Promoted(_)
    ));
    let final_registry = store
        .read_active_view_registry_snapshot(velorix_meta::ActiveViewRegistryReadRequestV1 {
            scope: registry_scope,
        })
        .await
        .unwrap();
    assert_eq!(final_registry.records.len(), 2);
    assert!(final_registry
        .records
        .iter()
        .any(|record| { record.record.view_id == "orders-view" && record.generation == 3 }));
}

#[tokio::test]
async fn grpc_meta_store_sends_bearer_token_to_authenticated_service() {
    let endpoint = spawn_authenticated_meta_service("secret").await;
    let unauthenticated = GrpcMetaStore::connect(endpoint.clone()).await.unwrap();
    let error = unauthenticated
        .read_meta_store_capabilities()
        .await
        .unwrap_err();
    assert!(error
        .to_string()
        .to_ascii_lowercase()
        .contains("valid authentication credentials"));

    let authenticated = GrpcMetaStore::connect_with_bearer_token(endpoint, "secret")
        .await
        .unwrap();
    let capability = authenticated
        .read_meta_store_capabilities()
        .await
        .unwrap()
        .standing_runtime_fencing;
    assert!(capability.control_plane_auth_enforced);
}

#[tokio::test]
async fn grpc_meta_store_explicit_standing_owner_reacquire_fences_old_token() {
    let backend = InMemoryMetaStore::default();
    backend.set_partition_authority_clock_for_test(10).await;
    let endpoint = spawn_meta_service_for(backend).await;
    let store = GrpcMetaStore::connect(endpoint).await.unwrap();
    let old_endpoint = "https://runtime.example".to_string();
    let old = match store
        .acquire_standing_runtime_owner_with_endpoint(
            owner_request("process-a"),
            old_endpoint.clone(),
        )
        .await
        .unwrap()
    {
        AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => claim,
        other => panic!("unexpected initial owner claim: {other:?}"),
    };
    let new = match store
        .reacquire_standing_runtime_owner(velorix_meta::ReacquireStandingRuntimeOwnerRequest {
            expected_current: old.clone(),
            owner_id: "process-b".into(),
            owner_endpoint: old_endpoint,
            ttl_ms: 30_000,
        })
        .await
        .unwrap()
    {
        AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => claim,
        other => panic!("unexpected reacquired owner claim: {other:?}"),
    };
    assert_eq!(new.owner_epoch, old.owner_epoch + 1);
    assert_eq!(new.owner_id, "process-b");
    let old_token = StandingRuntimeOwnerToken {
        tenant_id: old.tenant_id.clone(),
        program_id: old.program_id.clone(),
        view_id: old.view_id.clone(),
        owner_id: old.owner_id.clone(),
        owner_epoch: old.owner_epoch,
    };
    assert!(store
        .renew_standing_runtime_owner(old_token.clone(), 30_000)
        .await
        .is_err());
    let stale_publish = store
        .publish_standing_runtime_checkpoint(
            velorix_meta::PublishStandingRuntimeCheckpointRequest {
                expected_previous: None,
                candidate: checkpoint_pointer(1, "a"),
                owner: old_token,
                expected_relation_source_cuts: None,
            },
        )
        .await;
    assert!(stale_publish.is_err());
}

#[tokio::test]
async fn grpc_meta_store_publishes_standing_runtime_checkpoint_pointer() {
    let endpoint = spawn_meta_service().await;
    let store = GrpcMetaStore::connect(endpoint).await.unwrap();
    let mut pointer = checkpoint_pointer(1, "a");
    let output_hash = "b".repeat(64);
    pointer.output_manifest_refs = vec![format!(
        "{}v1/standing-runtime-output-manifests/default/program/view/epochs/00000000000000000001/sha256/{output_hash}.output-manifest.json",
        velorix_meta::STANDING_RUNTIME_OUTPUT_MANIFEST_REF_PREFIX,
    )];
    let owner = match store
        .acquire_standing_runtime_owner(owner_request("owner-a"))
        .await
        .unwrap()
    {
        AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => StandingRuntimeOwnerToken {
            tenant_id: claim.tenant_id,
            program_id: claim.program_id,
            view_id: claim.view_id,
            owner_id: claim.owner_id,
            owner_epoch: claim.owner_epoch,
        },
        other => panic!("unexpected owner outcome: {other:?}"),
    };

    let outcome = store
        .publish_standing_runtime_checkpoint(
            velorix_meta::PublishStandingRuntimeCheckpointRequest {
                expected_previous: None,
                candidate: pointer.clone(),
                owner: owner.clone(),
                expected_relation_source_cuts: None,
            },
        )
        .await
        .unwrap();
    let mut successor = checkpoint_pointer(2, "c");
    successor.previous_checkpoint_key = pointer.checkpoint_key.clone();
    successor.previous_manifest_hash = pointer.manifest_hash.clone();
    let successor_outcome = store
        .publish_standing_runtime_checkpoint(
            velorix_meta::PublishStandingRuntimeCheckpointRequest {
                expected_previous: Some(pointer),
                candidate: successor.clone(),
                owner,
                expected_relation_source_cuts: None,
            },
        )
        .await
        .unwrap();
    let read = store
        .read_standing_runtime_checkpoint("default", "program", "view")
        .await
        .unwrap();

    assert_eq!(outcome, PublishStandingRuntimeCheckpointOutcome::Published);
    assert_eq!(
        successor_outcome,
        PublishStandingRuntimeCheckpointOutcome::Published
    );
    assert_eq!(read, Some(successor));
}

#[tokio::test]
async fn grpc_guarded_checkpoint_preserves_source_changed_outcome_and_pointer() {
    let backend = InMemoryMetaStore::default();
    let endpoint = spawn_meta_service_for(backend.clone()).await;
    let store = GrpcMetaStore::connect(endpoint).await.unwrap();
    let authority_key = RelationPartitionAuthorityKey {
        namespace: "default".into(),
        relation_id: "orders".into(),
        stream_id: "orders".into(),
        partition_id: 0,
    };
    let authority = match store
        .acquire_relation_partition_authority(
            velorix_meta::AcquireRelationPartitionAuthorityRequest {
                key: authority_key,
                owner_id: "writer".into(),
                current_token: None,
                ttl_ms: 30_000,
            },
        )
        .await
        .unwrap()
    {
        velorix_meta::AcquireRelationPartitionAuthorityOutcome::Acquired(token) => token,
        other => panic!("unexpected authority outcome: {other:?}"),
    };
    let identity = IngestSourceRelationIdentityV1 {
        relation_id: "orders".into(),
        relation_version: "v1".into(),
        relation_generation: 1,
        schema_fingerprint: "sha256:schema".into(),
    };
    let publish = |store: &GrpcMetaStore,
                   authority: &velorix_meta::RelationPartitionAuthorityToken,
                   start: u64,
                   end: u64,
                   id: &str| {
        let store = store.clone();
        let authority = authority.clone();
        let id = id.to_string();
        async move {
            let reservation = IngestRangeReservation {
                stream_id: "orders".into(),
                partition_id: 0,
                start_offset_inclusive: start,
                end_offset_exclusive: end,
                batch_key: format!("batch-{id}"),
                payload_digest: format!("sha256:payload-{id}"),
                relation_id: "orders".into(),
                relation_version: "v1".into(),
                schema_fingerprint: "sha256:schema".into(),
                writer_epoch: 1,
            };
            assert_eq!(
                store
                    .reserve_relation_authoritative_ingest_range(
                        ReserveRelationAuthoritativeIngestRangeRequest {
                            reservation: reservation.clone(),
                            authority: authority.clone(),
                        },
                    )
                    .await
                    .unwrap(),
                ReserveIngestRangeOutcome::Reserved
            );
            assert_eq!(
                store
                    .publish_relation_ingest_reservation(PublishRelationIngestReservationRequest {
                        reservation,
                        authority: authority.clone(),
                        request_id: id.clone(),
                        request_digest: format!("sha256:{id}"),
                        object_key: format!("objects/{id}"),
                        object_digest: format!("sha256:object-{id}"),
                    })
                    .await
                    .unwrap(),
                PublishIngestReservationOutcome::Committed
            );
        }
    };
    publish(&store, &authority, 0, 10, "one").await;
    let cuts = store
        .capture_relation_ingest_source_cuts(CaptureRelationIngestSourceCutsRequest {
            namespace: "default".into(),
            relations: vec![identity],
        })
        .await
        .unwrap();
    let owner = match store
        .acquire_standing_runtime_owner(owner_request("owner-a"))
        .await
        .unwrap()
    {
        AcquireStandingRuntimeOwnerOutcome::Acquired(claim) => StandingRuntimeOwnerToken {
            tenant_id: claim.tenant_id,
            program_id: claim.program_id,
            view_id: claim.view_id,
            owner_id: claim.owner_id,
            owner_epoch: claim.owner_epoch,
        },
        other => panic!("unexpected owner outcome: {other:?}"),
    };
    let first = checkpoint_pointer(1, "a");
    assert_eq!(
        store
            .publish_standing_runtime_checkpoint(
                velorix_meta::PublishStandingRuntimeCheckpointRequest {
                    expected_previous: None,
                    candidate: first.clone(),
                    owner: owner.clone(),
                    expected_relation_source_cuts: Some(cuts.clone()),
                },
            )
            .await
            .unwrap(),
        PublishStandingRuntimeCheckpointOutcome::Published
    );
    publish(&store, &authority, 10, 20, "two").await;
    let mut second = checkpoint_pointer(2, "b");
    second.previous_checkpoint_key = first.checkpoint_key.clone();
    second.previous_manifest_hash = first.manifest_hash.clone();
    assert_eq!(
        store
            .publish_standing_runtime_checkpoint(
                velorix_meta::PublishStandingRuntimeCheckpointRequest {
                    expected_previous: Some(first.clone()),
                    candidate: second,
                    owner,
                    expected_relation_source_cuts: Some(cuts),
                },
            )
            .await
            .unwrap(),
        PublishStandingRuntimeCheckpointOutcome::SourceCutChanged
    );
    assert_eq!(
        store
            .read_standing_runtime_checkpoint("default", "program", "view")
            .await
            .unwrap(),
        Some(first)
    );
}

#[tokio::test]
async fn grpc_guarded_checkpoint_fails_closed_against_legacy_server() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let guarded_calls = Arc::new(AtomicUsize::new(0));
    let ordinary_calls = Arc::new(AtomicUsize::new(0));
    let service = LegacyMetaService {
        guarded_calls: Arc::clone(&guarded_calls),
        ordinary_calls: Arc::clone(&ordinary_calls),
    };
    tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let store = GrpcMetaStore::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let expected_relation_source_cuts = vec![velorix_meta::RelationIngestSourceIdentityCutV1 {
        relation: IngestSourceRelationIdentityV1 {
            relation_id: "orders".into(),
            relation_version: "v1".into(),
            relation_generation: 1,
            schema_fingerprint: "sha256:schema".into(),
        },
        cut: velorix_meta::RelationIngestSourceCutV1 {
            schema_version: velorix_meta::RELATION_INGEST_SOURCE_CUT_SCHEMA_VERSION_V1,
            namespace: "default".into(),
            relation_id: "orders".into(),
            partitions: Vec::new(),
        },
    }];
    let error = store
        .publish_standing_runtime_checkpoint(
            velorix_meta::PublishStandingRuntimeCheckpointRequest {
                expected_previous: None,
                candidate: checkpoint_pointer(1, "a"),
                owner: StandingRuntimeOwnerToken {
                    tenant_id: "default".into(),
                    program_id: "program".into(),
                    view_id: "view".into(),
                    owner_id: "owner".into(),
                    owner_epoch: 1,
                },
                expected_relation_source_cuts: Some(expected_relation_source_cuts),
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        velorix_meta::MetaStoreError::UnsupportedCapability(
            "guarded_standing_runtime_checkpoint_source_cut_publish"
        )
    ));
    assert_eq!(guarded_calls.load(Ordering::SeqCst), 1);
    assert_eq!(ordinary_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn grpc_service_rejects_mismatched_standing_runtime_checkpoint_scope() {
    let service = MetaGrpcService::new(InMemoryMetaStore::default());
    let mut pointer = proto_checkpoint_pointer(1, "a");
    pointer.view_id = "other".to_string();
    let owner = proto_owner_token("view", "owner-a", 1);

    let error = service
        .publish_standing_runtime_checkpoint(Request::new(
            PublishStandingRuntimeCheckpointRequest {
                expected_previous: None,
                candidate: Some(pointer),
                owner: Some(owner),
                expected_relation_source_cuts_json: Vec::new(),
            },
        ))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn grpc_partition_authority_round_trips_acquire_renew_and_fenced_pointer_publish() {
    let backend = InMemoryMetaStore::default();
    backend.set_partition_authority_clock_for_test(100).await;
    let endpoint = spawn_meta_service_for(backend.clone()).await;
    let store = GrpcMetaStore::connect(endpoint).await.unwrap();
    let key = PartitionAuthorityKey {
        namespace: "tenant-a".to_string(),
        view_id: "view-a".to_string(),
        stream_id: "orders".to_string(),
        partition_id: 3,
    };

    let acquired = match store
        .acquire_partition_authority(velorix_meta::AcquirePartitionAuthorityRequest {
            key: key.clone(),
            owner_id: "writer-a".to_string(),
            current_token: None,
            ttl_ms: 10,
        })
        .await
        .unwrap()
    {
        velorix_meta::AcquirePartitionAuthorityOutcome::Acquired(token) => token,
        outcome => panic!("expected acquire, got {outcome:?}"),
    };
    assert!(matches!(
        store
            .acquire_partition_authority(velorix_meta::AcquirePartitionAuthorityRequest {
                key: key.clone(),
                owner_id: "writer-a".to_string(),
                current_token: None,
                ttl_ms: 10,
            })
            .await
            .unwrap(),
        velorix_meta::AcquirePartitionAuthorityOutcome::Conflict(_)
    ));
    let renewed = match store
        .acquire_partition_authority(velorix_meta::AcquirePartitionAuthorityRequest {
            key: key.clone(),
            owner_id: "writer-a".to_string(),
            current_token: Some(acquired.clone()),
            ttl_ms: 20,
        })
        .await
        .unwrap()
    {
        velorix_meta::AcquirePartitionAuthorityOutcome::Renewed(token) => token,
        outcome => panic!("expected renew, got {outcome:?}"),
    };
    assert_eq!(
        store.read_partition_authority(&key).await.unwrap(),
        Some(renewed.clone())
    );

    let first = PartitionCheckpointPointer {
        key: key.clone(),
        checkpoint_key: "checkpoints/first".to_string(),
    };
    assert_eq!(
        store
            .publish_partition_checkpoint_pointer(PublishPartitionCheckpointPointerRequest {
                expected_previous: None,
                candidate: first.clone(),
                authority: renewed.clone(),
            })
            .await
            .unwrap(),
        PublishPartitionCheckpointPointerOutcome::Published
    );
    assert_eq!(
        store
            .publish_partition_checkpoint_pointer(PublishPartitionCheckpointPointerRequest {
                expected_previous: None,
                candidate: first.clone(),
                authority: renewed.clone(),
            })
            .await
            .unwrap(),
        PublishPartitionCheckpointPointerOutcome::Duplicate
    );
    assert_eq!(
        store
            .publish_partition_checkpoint_pointer(PublishPartitionCheckpointPointerRequest {
                expected_previous: None,
                candidate: PartitionCheckpointPointer {
                    key: key.clone(),
                    checkpoint_key: "checkpoints/conflict".to_string(),
                },
                authority: renewed.clone(),
            })
            .await
            .unwrap(),
        PublishPartitionCheckpointPointerOutcome::Conflict
    );
    assert_eq!(
        store.read_partition_checkpoint_pointer(&key).await.unwrap(),
        Some(first)
    );

    backend.set_partition_authority_clock_for_test(121).await;
    let takeover = match store
        .acquire_partition_authority(velorix_meta::AcquirePartitionAuthorityRequest {
            key: key.clone(),
            owner_id: "writer-b".to_string(),
            current_token: None,
            ttl_ms: 10,
        })
        .await
        .unwrap()
    {
        velorix_meta::AcquirePartitionAuthorityOutcome::Acquired(token) => token,
        outcome => panic!("expected takeover, got {outcome:?}"),
    };
    assert_ne!(takeover.owner_epoch, renewed.owner_epoch);
    let stale = store
        .publish_partition_checkpoint_pointer(PublishPartitionCheckpointPointerRequest {
            expected_previous: None,
            candidate: PartitionCheckpointPointer {
                key,
                checkpoint_key: "checkpoints/stale".to_string(),
            },
            authority: renewed,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        stale,
        velorix_meta::MetaStoreError::PartitionAuthorityInvalidToken
    ));
    assert!(
        store
            .read_partition_authority_capability()
            .await
            .unwrap()
            .partition_scoped_authority
    );
}

#[tokio::test]
async fn grpc_authoritative_ingest_publication_round_trips_and_recovers() {
    let backend = InMemoryMetaStore::default();
    backend.set_partition_authority_clock_for_test(100).await;
    let endpoint = spawn_meta_service_for(backend).await;
    let store = GrpcMetaStore::connect(endpoint).await.unwrap();
    let key = PartitionAuthorityKey {
        namespace: "tenant-a".to_string(),
        view_id: "view-a".to_string(),
        stream_id: "orders".to_string(),
        partition_id: 0,
    };
    let authority = match store
        .acquire_partition_authority(velorix_meta::AcquirePartitionAuthorityRequest {
            key: key.clone(),
            owner_id: "writer-a".to_string(),
            current_token: None,
            ttl_ms: 100,
        })
        .await
        .unwrap()
    {
        velorix_meta::AcquirePartitionAuthorityOutcome::Acquired(token) => token,
        outcome => panic!("expected acquire, got {outcome:?}"),
    };
    let catalog = common::orders_relation_catalog("v1");
    let reservation = ingest_range_reservation(&catalog);
    assert_eq!(
        store
            .reserve_authoritative_ingest_range(ReserveAuthoritativeIngestRangeRequest {
                reservation: reservation.clone(),
                authority: authority.clone(),
            })
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Reserved
    );
    let request = PublishIngestReservationRequest {
        reservation,
        authority,
        request_id: "publication-one".to_string(),
        request_digest: "sha256:request-one".to_string(),
        object_key: "objects/one".to_string(),
        object_digest: "sha256:object-one".to_string(),
    };
    assert_eq!(
        store
            .publish_ingest_reservation(request.clone())
            .await
            .unwrap(),
        PublishIngestReservationOutcome::Committed
    );
    assert_eq!(
        store
            .publish_ingest_reservation(request.clone())
            .await
            .unwrap(),
        PublishIngestReservationOutcome::Duplicate
    );
    let publication = store
        .read_authoritative_ingest_publication("publication-one")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(publication.object_key, "objects/one");
    assert_eq!(
        store
            .list_authoritative_ingest_publications(&key)
            .await
            .unwrap(),
        vec![publication]
    );
}

#[tokio::test]
async fn grpc_relation_authority_round_trips_scope_fencing_and_publication() {
    let backend = InMemoryMetaStore::default();
    backend.set_partition_authority_clock_for_test(100).await;
    let endpoint = spawn_meta_service_for(backend.clone()).await;
    let store = GrpcMetaStore::connect(endpoint).await.unwrap();
    let key = RelationPartitionAuthorityKey {
        namespace: "tenant-a".into(),
        relation_id: "orders".into(),
        stream_id: "orders-stream".into(),
        partition_id: 2,
    };
    let authority = match store
        .acquire_relation_partition_authority(AcquireRelationPartitionAuthorityRequest {
            key: key.clone(),
            owner_id: "writer-a".into(),
            current_token: None,
            ttl_ms: 10,
        })
        .await
        .unwrap()
    {
        AcquireRelationPartitionAuthorityOutcome::Acquired(token) => token,
        outcome => panic!("expected relation acquire, got {outcome:?}"),
    };
    let reservation = IngestRangeReservation {
        stream_id: "orders-stream".into(),
        partition_id: 2,
        start_offset_inclusive: 0,
        end_offset_exclusive: 10,
        batch_key: "batches/orders-0-10".into(),
        payload_digest: "sha256:orders".into(),
        relation_id: "orders".into(),
        relation_version: "v1".into(),
        schema_fingerprint: "sha256:schema".into(),
        writer_epoch: 1,
    };
    assert_eq!(
        store
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: reservation.clone(),
                    authority: authority.clone(),
                },
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Reserved
    );
    let mut collision = reservation.clone();
    collision.start_offset_inclusive = 10;
    collision.end_offset_exclusive = 20;
    collision.payload_digest = "sha256:other".into();
    assert_eq!(
        store
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: collision,
                    authority: authority.clone(),
                },
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Conflict
    );
    let mut hole = reservation.clone();
    hole.start_offset_inclusive = 10;
    hole.end_offset_exclusive = 20;
    hole.batch_key = "batches/relation-hole".into();
    store
        .reserve_relation_authoritative_ingest_range(
            ReserveRelationAuthoritativeIngestRangeRequest {
                reservation: hole,
                authority: authority.clone(),
            },
        )
        .await
        .unwrap();
    let mut third = reservation.clone();
    third.start_offset_inclusive = 20;
    third.end_offset_exclusive = 30;
    third.batch_key = "batches/relation-third".into();
    store
        .reserve_relation_authoritative_ingest_range(
            ReserveRelationAuthoritativeIngestRangeRequest {
                reservation: third.clone(),
                authority: authority.clone(),
            },
        )
        .await
        .unwrap();
    let request = PublishRelationIngestReservationRequest {
        reservation: reservation.clone(),
        authority: authority.clone(),
        request_id: "relation-publication".into(),
        request_digest: "sha256:request".into(),
        object_key: "objects/relation".into(),
        object_digest: "sha256:object".into(),
    };
    assert_eq!(
        store
            .publish_relation_ingest_reservation(request.clone())
            .await
            .unwrap(),
        PublishIngestReservationOutcome::Committed
    );
    assert_eq!(
        store
            .publish_relation_ingest_reservation(request.clone())
            .await
            .unwrap(),
        PublishIngestReservationOutcome::Duplicate
    );
    let third_request = PublishRelationIngestReservationRequest {
        reservation: third,
        authority: authority.clone(),
        request_id: "relation-publication-third".into(),
        request_digest: "sha256:request-third".into(),
        object_key: "objects/relation-third".into(),
        object_digest: "sha256:object-third".into(),
    };
    assert_eq!(
        store
            .publish_relation_ingest_reservation(third_request)
            .await
            .unwrap(),
        PublishIngestReservationOutcome::Committed
    );
    let publication = store
        .read_relation_authoritative_ingest_publication("relation-publication")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(publication.object_key, "objects/relation");
    let publications = store
        .list_relation_authoritative_ingest_publications(&key)
        .await
        .unwrap();
    assert_eq!(publications.len(), 2);
    assert_eq!(publications[0], publication);
    assert_eq!(publications[1].request_id, "relation-publication-third");
    let cut = store
        .capture_relation_ingest_source_cut(CaptureRelationIngestSourceCutRequest {
            authority: key.clone(),
            relation_version: "v1".into(),
            schema_fingerprint: "sha256:schema".into(),
        })
        .await
        .unwrap();
    assert_eq!(cut.partitions[0].committed_offset_exclusive, 10);
    assert_eq!(cut.partitions[0].publications.len(), 1);
    assert_eq!(
        cut.partitions[0].publications[0].object_key,
        "objects/relation"
    );
    backend.set_partition_authority_clock_for_test(200).await;
    let takeover = store
        .acquire_relation_partition_authority(AcquireRelationPartitionAuthorityRequest {
            key,
            owner_id: "writer-b".into(),
            current_token: None,
            ttl_ms: 10,
        })
        .await
        .unwrap();
    assert!(matches!(
        takeover,
        AcquireRelationPartitionAuthorityOutcome::Acquired(_)
    ));
    let stale_result = store.publish_relation_ingest_reservation(request).await;
    assert!(matches!(
        stale_result,
        Ok(PublishIngestReservationOutcome::InvalidAuthority)
    ));
}

#[tokio::test]
async fn grpc_relation_authority_explicit_reacquire_is_a_separate_fenced_operation() {
    let backend = InMemoryMetaStore::default();
    backend.set_partition_authority_clock_for_test(10).await;
    let endpoint = spawn_meta_service_for(backend).await;
    let store = GrpcMetaStore::connect(endpoint).await.unwrap();
    let key = RelationPartitionAuthorityKey {
        namespace: "tenant-a".into(),
        relation_id: "orders".into(),
        stream_id: "orders-stream".into(),
        partition_id: 0,
    };
    let request = |current_token| AcquireRelationPartitionAuthorityRequest {
        key: key.clone(),
        owner_id: "writer-a".into(),
        current_token,
        ttl_ms: 100,
    };
    let old = match store
        .acquire_relation_partition_authority(request(None))
        .await
        .unwrap()
    {
        AcquireRelationPartitionAuthorityOutcome::Acquired(token) => token,
        other => panic!("unexpected initial acquisition: {other:?}"),
    };
    assert!(matches!(
        store
            .acquire_relation_partition_authority(request(None))
            .await
            .unwrap(),
        AcquireRelationPartitionAuthorityOutcome::Conflict(_)
    ));
    let next = match store
        .reacquire_relation_partition_authority(request(Some(old.clone())))
        .await
        .unwrap()
    {
        AcquireRelationPartitionAuthorityOutcome::Acquired(token) => token,
        other => panic!("unexpected explicit reacquisition: {other:?}"),
    };
    assert_eq!(next.owner_epoch, old.owner_epoch + 1);
    assert!(matches!(
        store
            .reacquire_relation_partition_authority(request(Some(old)))
            .await
            .unwrap(),
        AcquireRelationPartitionAuthorityOutcome::Conflict(_)
    ));
}

#[tokio::test]
async fn grpc_relation_source_cuts_round_trip_relation_wide_publications() {
    let backend = InMemoryMetaStore::default();
    let endpoint = spawn_meta_service_for(backend).await;
    let store = GrpcMetaStore::connect(endpoint).await.unwrap();
    let catalog = common::orders_relation_catalog("v1");
    let schema_fingerprint = catalog.schema_fingerprint.as_str().to_string();
    store.store_relation_catalog(catalog.clone()).await.unwrap();
    let key = RelationPartitionAuthorityKey {
        namespace: "tenant-a".into(),
        relation_id: "orders".into(),
        stream_id: "orders-stream".into(),
        partition_id: 0,
    };
    let authority = match store
        .acquire_relation_partition_authority(AcquireRelationPartitionAuthorityRequest {
            key: key.clone(),
            owner_id: "writer-a".into(),
            current_token: None,
            ttl_ms: 100,
        })
        .await
        .unwrap()
    {
        AcquireRelationPartitionAuthorityOutcome::Acquired(token) => token,
        outcome => panic!("expected relation acquire, got {outcome:?}"),
    };
    let reservation = IngestRangeReservation {
        stream_id: key.stream_id.clone(),
        partition_id: key.partition_id,
        start_offset_inclusive: 0,
        end_offset_exclusive: 10,
        batch_key: "batches/orders-0-10".into(),
        payload_digest: "sha256:orders".into(),
        relation_id: key.relation_id.clone(),
        relation_version: "v1".into(),
        schema_fingerprint: schema_fingerprint.clone(),
        writer_epoch: 1,
    };
    assert_eq!(
        store
            .reserve_relation_authoritative_ingest_range(
                ReserveRelationAuthoritativeIngestRangeRequest {
                    reservation: reservation.clone(),
                    authority: authority.clone(),
                },
            )
            .await
            .unwrap(),
        ReserveIngestRangeOutcome::Reserved
    );
    assert_eq!(
        store
            .publish_relation_ingest_reservation(PublishRelationIngestReservationRequest {
                reservation,
                authority,
                request_id: "orders-publication".into(),
                request_digest: "sha256:request".into(),
                object_key: "objects/orders".into(),
                object_digest: "sha256:object".into(),
            })
            .await
            .unwrap(),
        PublishIngestReservationOutcome::Committed
    );
    let cuts = store
        .capture_relation_ingest_source_cuts(CaptureRelationIngestSourceCutsRequest {
            namespace: "tenant-a".into(),
            relations: vec![IngestSourceRelationIdentityV1 {
                relation_id: "orders".into(),
                relation_version: "v1".into(),
                relation_generation: 1,
                schema_fingerprint: schema_fingerprint.clone(),
            }],
        })
        .await
        .unwrap();
    assert_eq!(cuts.len(), 1);
    assert_eq!(cuts[0].relation.relation_version, "v1");
    assert_eq!(cuts[0].cut.partitions.len(), 1);
    assert_eq!(
        cuts[0].cut.partitions[0].publications[0].object_key,
        "objects/orders"
    );
    let batch = store
        .read_demand_metadata_batch(ReadDemandMetadataBatchRequest {
            source_cuts: Some(CaptureRelationIngestSourceCutsRequest {
                namespace: "tenant-a".into(),
                relations: vec![IngestSourceRelationIdentityV1 {
                    relation_id: "orders".into(),
                    relation_version: "v1".into(),
                    relation_generation: 1,
                    schema_fingerprint,
                }],
            }),
            relation_catalogs: vec![DemandRelationCatalogLookup {
                relation_id: "orders".into(),
                relation_version: "v1".into(),
            }],
            standing_runtime_checkpoint: Some(
                velorix_meta::DemandStandingRuntimeCheckpointLookup {
                    tenant_id: "tenant-a".into(),
                    program_id: "program-a".into(),
                    view_id: "view-a".into(),
                },
            ),
        })
        .await
        .unwrap();
    assert_eq!(batch.source_cuts, Some(cuts));
    assert_eq!(batch.relation_catalogs, vec![catalog]);
    assert!(batch.standing_runtime_checkpoint.is_none());
}

async fn spawn_meta_service() -> String {
    spawn_meta_service_for(InMemoryMetaStore::default()).await
}

async fn spawn_meta_service_for<S>(store: S) -> String
where
    S: MetaStore,
{
    let service = MetaGrpcService::new(store);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(VelorixMetaServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    format!("http://{addr}")
}

async fn spawn_barrier_meta_service() -> (String, Arc<AtomicUsize>) {
    let entered = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(2));
    let interceptor_entered = Arc::clone(&entered);
    let interceptor_barrier = Arc::clone(&barrier);
    let interceptor = move |request: Request<()>| {
        interceptor_entered.fetch_add(1, Ordering::SeqCst);
        interceptor_barrier.wait();
        Ok(request)
    };
    let service = VelorixMetaServer::with_interceptor(
        MetaGrpcService::new(InMemoryMetaStore::default()),
        interceptor,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    (format!("http://{addr}"), entered)
}

async fn spawn_authenticated_meta_service(token: &'static str) -> String {
    let service = MetaGrpcService::with_bearer_token(InMemoryMetaStore::default(), token).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        Server::builder()
            .add_service(VelorixMetaServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    format!("http://{addr}")
}

fn checkpoint_pointer(epoch: u64, hash_seed: &str) -> StandingRuntimeCheckpointPointer {
    let proto = proto_checkpoint_pointer(epoch, hash_seed);
    StandingRuntimeCheckpointPointer {
        no_input_cut: None,
        tenant_id: proto.tenant_id,
        program_id: proto.program_id,
        view_id: proto.view_id,
        checkpoint_key: proto.checkpoint_key,
        logical_epoch: proto.logical_epoch,
        content_hash: proto.content_hash,
        manifest_hash: proto.manifest_hash,
        output_manifest_refs: proto.output_manifest_refs,
        bootstrap_generation: proto.bootstrap_generation,
        plan_hash: proto.plan_hash,
        coverage_hash: proto.coverage_hash,
        input_coverage: None,
        published_input_bootstrap: None,
        previous_checkpoint_key: proto.previous_checkpoint_key,
        previous_manifest_hash: proto.previous_manifest_hash,
    }
}

fn proto_checkpoint_pointer(epoch: u64, hash_seed: &str) -> ProtoCheckpointPointer {
    let hash = format!("{hash_seed:0<64}");
    ProtoCheckpointPointer {
        tenant_id: "default".to_string(),
        program_id: "program".to_string(),
        view_id: "view".to_string(),
        checkpoint_key: format!(
            "v1/standing-runtime-checkpoints/default/program/view/epochs/{epoch:020}/sha256/{hash}.checkpoint.arrow"
        ),
        logical_epoch: epoch,
        content_hash: format!("sha256:{hash}"),
        manifest_hash: format!("sha256:{hash}"),
        output_manifest_refs: Vec::new(),
        bootstrap_generation: 0,
        plan_hash: String::new(),
        coverage_hash: String::new(),
        input_coverage_json: Vec::new(),
        published_input_bootstrap_json: Vec::new(),
        no_input_cut_json: Vec::new(),
        previous_checkpoint_key: String::new(),
        previous_manifest_hash: String::new(),
    }
}

fn owner_request(owner_id: &str) -> velorix_meta::AcquireStandingRuntimeOwnerRequest {
    velorix_meta::AcquireStandingRuntimeOwnerRequest {
        tenant_id: "default".to_string(),
        program_id: "program".to_string(),
        view_id: "view".to_string(),
        owner_id: owner_id.to_string(),
        ttl_ms: 30_000,
    }
}

fn proto_owner_token(view_id: &str, owner_id: &str, owner_epoch: u64) -> ProtoOwnerToken {
    ProtoOwnerToken {
        tenant_id: "default".to_string(),
        program_id: "program".to_string(),
        view_id: view_id.to_string(),
        owner_id: owner_id.to_string(),
        owner_epoch,
    }
}

fn bearer_request<T>(message: T, token: &str) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
    );
    request
}

fn wrong_bearer_request<T>(message: T) -> Request<T> {
    bearer_request(message, "wrong")
}

fn malformed_authorization_request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from("Basic secret").unwrap(),
    );
    request
}

fn reserve_ingest_range_request(
    catalog: &velorix_core::relation::VelorixRelationCatalogV1,
) -> ReserveIngestRangeRequest {
    ReserveIngestRangeRequest {
        stream_id: "orders".to_string(),
        partition_id: 0,
        start_offset_inclusive: 0,
        end_offset_exclusive: 100,
        batch_key: "v1/ingest/orders/p=0000000000/00000000000000000000-00000000000000000100.batch"
            .to_string(),
        payload_digest: "sha256:first".to_string(),
        relation_id: "orders".to_string(),
        relation_version: "v1".to_string(),
        schema_fingerprint: catalog.schema_fingerprint.as_str().to_string(),
        writer_epoch: 7,
    }
}

fn ingest_range_reservation(
    catalog: &velorix_core::relation::VelorixRelationCatalogV1,
) -> IngestRangeReservation {
    IngestRangeReservation {
        stream_id: "orders".to_string(),
        partition_id: 0,
        start_offset_inclusive: 0,
        end_offset_exclusive: 100,
        batch_key: "v1/ingest/orders/p=0000000000/00000000000000000000-00000000000000000100.batch"
            .to_string(),
        payload_digest: "sha256:first".to_string(),
        relation_id: "orders".to_string(),
        relation_version: "v1".to_string(),
        schema_fingerprint: catalog.schema_fingerprint.as_str().to_string(),
        writer_epoch: 7,
    }
}

fn source_cut_request(
    catalog: &velorix_core::relation::VelorixRelationCatalogV1,
) -> CaptureIngestSourceCutRequest {
    CaptureIngestSourceCutRequest {
        relations: vec![IngestSourceRelationIdentityV1 {
            relation_id: "orders".to_string(),
            relation_version: "v1".to_string(),
            relation_generation: 1,
            schema_fingerprint: catalog.schema_fingerprint.as_str().to_string(),
        }],
    }
}

fn view_bootstrap_request(
    catalog: &velorix_core::relation::VelorixRelationCatalogV1,
) -> BeginViewBootstrapRequest {
    BeginViewBootstrapRequest {
        tenant_id: "default".to_string(),
        program_id: "orders-view".to_string(),
        view_id: "orders-view".to_string(),
        plan_hash: "sha256:plan".to_string(),
        view_spec_json: br#"{"view_id":"orders-view"}"#.to_vec(),
        relations: source_cut_request(catalog).relations,
        view_inputs: Vec::new(),
        expected_graph_revision: 0,
    }
}

fn proto_owner_request(owner_id: &str) -> ProtoAcquireStandingRuntimeOwnerRequest {
    ProtoAcquireStandingRuntimeOwnerRequest {
        tenant_id: "default".to_string(),
        program_id: "program".to_string(),
        view_id: "view".to_string(),
        owner_id: owner_id.to_string(),
        ttl_ms: 30_000,
        owner_endpoint: String::new(),
    }
}

fn proto_read_owner_request() -> ReadStandingRuntimeOwnerRequest {
    ReadStandingRuntimeOwnerRequest {
        tenant_id: "default".to_string(),
        program_id: "program".to_string(),
        view_id: "view".to_string(),
    }
}

fn proto_read_checkpoint_request() -> ReadStandingRuntimeCheckpointRequest {
    ReadStandingRuntimeCheckpointRequest {
        tenant_id: "default".to_string(),
        program_id: "program".to_string(),
        view_id: "view".to_string(),
    }
}

fn proto_publish_checkpoint_request(
    epoch: u64,
    hash_seed: &str,
    owner_id: &str,
    owner_epoch: u64,
) -> PublishStandingRuntimeCheckpointRequest {
    PublishStandingRuntimeCheckpointRequest {
        expected_previous: None,
        candidate: Some(proto_checkpoint_pointer(epoch, hash_seed)),
        owner: Some(proto_owner_token("view", owner_id, owner_epoch)),
        expected_relation_source_cuts_json: Vec::new(),
    }
}

#[cfg(feature = "rhiza-backend")]
#[tokio::test]
async fn grpc_watch_root_changes_streams_rhiza_ephemeral_events() {
    let directory = tempfile::tempdir().unwrap();
    let kv = RhizaKvStore::open(
        directory.path().display().to_string(),
        "grpc-rhiza-watch-node",
    )
    .await
    .unwrap();
    let store = RhizaKvMetaStore::new(kv);
    let service = MetaGrpcService::with_bearer_token(store, "grpc-watch-secret").unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let incoming = TcpListenerStream::new(listener);
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(VelorixMetaServer::new(service))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });

    let client =
        GrpcMetaStore::connect_with_bearer_token(format!("http://{address}"), "grpc-watch-secret")
            .await
            .unwrap();
    let mut rx = client.subscribe_root_changes().await.unwrap();
    client
        .store_relation_catalog(common::orders_relation_catalog("v1"))
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut saw_ephemeral = false;
    while std::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let event = tokio::time::timeout(remaining, rx.recv())
            .await
            .expect("timed out waiting for WatchRootChanges gRPC event")
            .expect("WatchRootChanges stream closed");
        assert!(event.logical_tick >= 1);
        if event.operation == "store_relation_catalog" {
            saw_ephemeral = true;
            break;
        }
        assert_eq!(event.operation, "rhiza_table_commit");
    }
    assert!(
        saw_ephemeral,
        "expected store_relation_catalog ephemeral event on WatchRootChanges stream"
    );

    drop(rx);
    server.abort();
}
