use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};
use velorix_k8s::{
    crd::{
        CheckpointRef, ConditionState, ObjectStoreAuthorityRef, RelationVersionRef, StreamStatus,
        VelorixCondition, VelorixStream, VelorixStreamSpec,
    },
    status::{KubernetesStatusError, StreamStatusApi, StreamStatusWriter},
};

#[tokio::test]
async fn stream_status_writer_patches_expected_status_payload() {
    let api = FakeStatusApi::default();
    let writer = StreamStatusWriter::new(api.clone());
    let status = ready_status(7);

    writer
        .write_stream_status(&stream(), status.clone())
        .await
        .unwrap();

    assert_eq!(
        api.writes(),
        vec![StatusWrite {
            namespace: "analytics".to_string(),
            name: "deposits".to_string(),
            patch: json!({ "status": status }),
        }]
    );
}

#[tokio::test]
async fn stream_status_writer_writes_supplied_status_without_reading_stale_existing_status() {
    let api = FakeStatusApi::default();
    let writer = StreamStatusWriter::new(api.clone());
    let mut stream = stream();
    stream.status = Some(ready_status(99));
    let authoritative_status = StreamStatus {
        observed_generation: Some(1),
        last_accepted_relation_schema_fingerprint: None,
        latest_published_checkpoint: None,
        readiness: Some(VelorixCondition {
            type_: "Ready".to_string(),
            status: ConditionState::False,
            reason: "MissingAuthorityRecord".to_string(),
            message: "object-store authority record is not visible".to_string(),
        }),
    };

    writer
        .write_stream_status(&stream, authoritative_status.clone())
        .await
        .unwrap();

    assert_eq!(
        api.writes(),
        vec![StatusWrite {
            namespace: "analytics".to_string(),
            name: "deposits".to_string(),
            patch: json!({ "status": authoritative_status }),
        }]
    );
}

#[tokio::test]
async fn stream_status_writer_rejects_stream_without_namespace() {
    let api = FakeStatusApi::default();
    let writer = StreamStatusWriter::new(api.clone());
    let mut stream = stream();
    stream.metadata.namespace = None;

    let err = writer
        .write_stream_status(&stream, ready_status(7))
        .await
        .unwrap_err();

    assert_eq!(
        err,
        KubernetesStatusError::MissingObjectField {
            field: "metadata.namespace"
        }
    );
    assert!(api.writes().is_empty());
}

#[derive(Clone, Default)]
struct FakeStatusApi {
    writes: Arc<Mutex<Vec<StatusWrite>>>,
}

impl FakeStatusApi {
    fn writes(&self) -> Vec<StatusWrite> {
        self.writes.lock().unwrap().clone()
    }
}

#[async_trait]
impl StreamStatusApi for FakeStatusApi {
    async fn patch_status(
        &self,
        namespace: &str,
        name: &str,
        patch: Value,
    ) -> Result<(), KubernetesStatusError> {
        self.writes.lock().unwrap().push(StatusWrite {
            namespace: namespace.to_string(),
            name: name.to_string(),
            patch,
        });
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct StatusWrite {
    namespace: String,
    name: String,
    patch: Value,
}

fn stream() -> VelorixStream {
    let mut stream = VelorixStream::new(
        "deposits",
        VelorixStreamSpec {
            stream_id: "deposits".to_string(),
            database_id: "analytics".to_string(),
            relation: RelationVersionRef {
                relation_id: "deposits".to_string(),
                relation_version: 1,
                schema_fingerprint: format!("sha256:{}", "1".repeat(64)),
            },
            authority: ObjectStoreAuthorityRef {
                store_id: "primary".to_string(),
                namespace: "analytics".to_string(),
            },
        },
    );
    stream.metadata.namespace = Some("analytics".to_string());
    stream.metadata.generation = Some(1);
    stream
}

fn ready_status(checkpoint_version: u64) -> StreamStatus {
    StreamStatus {
        observed_generation: Some(1),
        last_accepted_relation_schema_fingerprint: Some(format!("sha256:{}", "1".repeat(64))),
        latest_published_checkpoint: Some(CheckpointRef {
            checkpoint_version,
            manifest_digest: format!("sha256:{checkpoint_version:064x}"),
        }),
        readiness: Some(VelorixCondition {
            type_: "Ready".to_string(),
            status: ConditionState::True,
            reason: "AuthorityValidated".to_string(),
            message: "object-store authority and relation catalog records validated".to_string(),
        }),
    }
}

fn mock_status_client<F>(handler: F) -> kube::Client
where
    F: Fn(
            http::Request<kube::client::Body>,
        ) -> futures::future::BoxFuture<'static, (http::StatusCode, Value)>
        + Send
        + Sync
        + 'static,
{
    let handler = Arc::new(handler);
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let handler = Arc::clone(&handler);
        async move {
            let (status, body) = handler(request).await;
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap(),
            )
        }
    });
    kube::client::ClientBuilder::new(service, "default").build()
}

#[tokio::test]
async fn kube_stream_status_api_sends_merge_patch_to_status_subresource() {
    use http_body_util::BodyExt as _;
    use velorix_k8s::status::KubeStreamStatusApi;

    let observed = Arc::new(Mutex::new(None::<(http::Method, String, String, Value)>));
    let observed_clone = Arc::clone(&observed);
    let response_stream = serde_json::to_value(stream()).unwrap();
    let api = KubeStreamStatusApi::new(mock_status_client(move |req| {
        let observed = Arc::clone(&observed_clone);
        let response_stream = response_stream.clone();
        Box::pin(async move {
            let method = req.method().clone();
            let path = req.uri().path().to_string();
            let content_type = req
                .headers()
                .get(http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_string();
            let bytes = req.into_body().collect().await.unwrap().to_bytes();
            let json: Value = serde_json::from_slice(&bytes).unwrap();
            *observed.lock().unwrap() = Some((method, path, content_type, json));
            (http::StatusCode::OK, response_stream)
        })
    }));

    let patch = json!({ "status": ready_status(9) });
    api.patch_status("analytics", "deposits", patch.clone())
        .await
        .unwrap();

    let (method, path, content_type, body) = observed.lock().unwrap().clone().unwrap();
    assert_eq!(method, http::Method::PATCH);
    assert!(
        path.ends_with("/namespaces/analytics/velorixstreams/deposits/status"),
        "unexpected path: {path}"
    );
    assert_eq!(content_type, "application/merge-patch+json");
    assert_eq!(body, patch);
}

#[tokio::test]
async fn kube_stream_status_api_propagates_409_and_500_errors() {
    use velorix_k8s::status::KubeStreamStatusApi;

    for (status, reason) in [
        (http::StatusCode::CONFLICT, "Conflict"),
        (http::StatusCode::INTERNAL_SERVER_ERROR, "InternalError"),
    ] {
        let api = KubeStreamStatusApi::new(mock_status_client(move |_| {
            let body = json!({
                "apiVersion": "v1",
                "kind": "Status",
                "metadata": {},
                "status": "Failure",
                "reason": reason,
                "message": "status patch failed",
                "code": status.as_u16(),
            });
            Box::pin(async move { (status, body) })
        }));
        let err = api
            .patch_status(
                "analytics",
                "deposits",
                json!({ "status": ready_status(1) }),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                KubernetesStatusError::Api {
                    operation: "patch_status",
                    ..
                }
            ),
            "unexpected error for {status}: {err:?}"
        );
    }
}
