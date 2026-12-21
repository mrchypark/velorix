//! Embedded Rhiza KV transport. This is deliberately not an ObjectStore or
//! full MetaStore: it exposes only linearizable single-key operations.
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::{json, Value};
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use thiserror::Error;

/// The consensus layer rejects any replicated mutation whose
/// encoded command exceeds this bound, defined as
/// `MaxReplicatedValueBytes = 128 << 10` at
/// native/pkg/quepaxa/types.go:19 and enforced in native/pkg/network/server.go
/// and native/pkg/quepaxa/core.go. This is the bound on the whole encoded
/// command (key, CAS `expected` value, request metadata), not the bound on a
/// single value.
pub const MAX_REPLICATED_MUTATION_BYTES: usize = 128 * 1024;

#[derive(Debug, Error)]
pub enum RhizaKvError {
    #[error("Rhiza KV operation failed ({code}): {message}")]
    Operation { code: String, message: String },
    #[error("Rhiza KV mutation {request_id} has indeterminate commit state: {detail}")]
    Indeterminate { request_id: String, detail: String },
    #[error("Rhiza KV database still has {0} outstanding references")]
    OutstandingReferences(usize),
    #[error(
        "Rhiza KV request for key {key} would encode to ~{encoded_bytes} bytes, over the {limit}-byte replicated-mutation bound (value {value_bytes} bytes, expected {expected_bytes} bytes)"
    )]
    RequestTooLarge {
        key: String,
        encoded_bytes: usize,
        limit: usize,
        value_bytes: usize,
        expected_bytes: usize,
    },
}

#[derive(Clone)]
pub struct RhizaKvStore {
    db: Arc<rhizadb::App>,
    /// The address the native recovery listener actually bound, when
    /// [`RhizaKvStore::open_operator_managed`] started one. `None` means this
    /// store serves no operator endpoints.
    recovery_address: Option<String>,
    #[cfg(test)]
    get_calls: Arc<AtomicUsize>,
}

impl RhizaKvStore {
    pub async fn open_config(config: rhizadb::Config) -> Result<Self, RhizaKvError> {
        tokio::task::spawn_blocking(move || {
            rhizadb::Db::open(config)
                .map(Self::shared)
                .map_err(|e| RhizaKvError::Operation {
                    code: e.code,
                    message: e.message,
                })
        })
        .await
        .map_err(|e| RhizaKvError::Operation {
            code: "join_error".into(),
            message: e.to_string(),
        })?
    }
    pub async fn open(
        data_dir: impl Into<String> + Send + 'static,
        node_id: impl Into<String> + Send + 'static,
    ) -> Result<Self, RhizaKvError> {
        Self::open_config(rhizadb::Config::new(data_dir.into()).node_id(node_id.into())).await
    }

    /// Open the database from the canonical `RHIZA_*` process environment and
    /// start the private recovery listener before the handle is shared.
    ///
    /// The Rhiza Operator replaces `RHIZA_CLUSTER_ID`, `RHIZA_CLUSTER_MEMBERS`,
    /// `RHIZA_PEER_TOKENS`, `RHIZA_ADMIN_TOKEN`, and
    /// `RHIZA_OBJSTORE_DURABILITY` between generations, so native reads that
    /// environment itself on every process start. This method never constructs a
    /// `rhizadb::Config`, never names a Velorix-owned `RHIZA_*` shadow, and
    /// never mutates the environment at runtime.
    ///
    /// `start_operator` takes `&mut Db`, which is why open and operator startup
    /// share one blocking task: the listener must be running before the handle
    /// is wrapped in `Arc`, and it is closed by the same `Db` that owns the
    /// metadata operations.
    pub async fn open_operator_managed(
        recovery_bind: impl Into<String> + Send + 'static,
    ) -> Result<Self, RhizaKvError> {
        let recovery_bind = recovery_bind.into();
        tokio::task::spawn_blocking(move || {
            let mut db = rhizadb::Db::open_from_env().map_err(operation)?;
            let address = db.start_operator(&recovery_bind).map_err(operation)?;
            eprintln!("rhiza operator recovery listener bound at {address}");
            Ok(Self {
                db: Arc::new(rhizadb::App::Direct(db)),
                recovery_address: Some(address),
                #[cfg(test)]
                get_calls: Arc::new(AtomicUsize::new(0)),
            })
        })
        .await
        .map_err(|e| RhizaKvError::Operation {
            code: "join_error".into(),
            message: format!("Rhiza operator open task failed: {e}"),
        })?
    }

    pub async fn open_managed() -> Result<Self, RhizaKvError> {
        let db = tokio::task::spawn_blocking(rhizadb::App::open_from_env)
            .await
            .map_err(|e| RhizaKvError::Operation {
                code: "join_error".into(),
                message: e.to_string(),
            })?
            .map_err(operation)?;
        if !matches!(db, rhizadb::App::Managed(_)) {
            return Err(RhizaKvError::Operation {
                code: "invalid_config".into(),
                message: "expected managed Rhiza".into(),
            });
        }
        Ok(Self {
            db: Arc::new(db),
            recovery_address: None,
            #[cfg(test)]
            get_calls: Arc::new(AtomicUsize::new(0)),
        })
    }
    pub fn guard_handle(&self) -> std::sync::Weak<rhizadb::App> {
        Arc::downgrade(&self.db)
    }
    pub fn from_db(db: rhizadb::Db) -> Self {
        Self::shared(db)
    }

    fn shared(db: rhizadb::Db) -> Self {
        Self {
            db: Arc::new(rhizadb::App::Direct(db)),
            recovery_address: None,
            #[cfg(test)]
            get_calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    #[cfg(test)]
    pub(crate) fn get_calls(&self) -> usize {
        self.get_calls.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn reset_get_calls(&self) {
        self.get_calls.store(0, Ordering::SeqCst);
    }

    /// The bound address of the native recovery listener, if this store started
    /// one. Native returns the real address, so a `:0` request reports the port
    /// actually in use.
    pub fn recovery_address(&self) -> Option<&str> {
        self.recovery_address.as_deref()
    }

    /// Native local readiness. This is not quorum: the Operator distinguishes
    /// them, and a learner cloning this binary must be able to answer
    /// `/recovery/status` and local readiness before it has a quorum.
    pub async fn ready(&self) -> Result<bool, RhizaKvError> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || db.ready().map_err(operation))
            .await
            .map_err(|e| RhizaKvError::Operation {
                code: "join_error".into(),
                message: format!("Rhiza ready task failed: {e}"),
            })?
    }

    /// Only for content-addressed bytes pinned by a linearizable root.
    /// The caller must check the digest before decoding or caching the record.
    pub(crate) async fn immutable_record(
        &self,
        key: String,
    ) -> Result<Option<Vec<u8>>, RhizaKvError> {
        #[cfg(test)]
        self.get_calls.fetch_add(1, Ordering::SeqCst);
        let db = Arc::clone(&self.db);
        let local = tokio::task::spawn_blocking(move || {
            let read = db.kv_get(key.as_bytes(), "local").map_err(operation)?;
            if read.found {
                return Ok(Some(read.value.unwrap_or_default()));
            }
            // A lagging replica cannot establish absence.
            db.kv_get(key.as_bytes(), "linearizable")
                .map(|r| r.found.then(|| r.value.unwrap_or_default()))
                .map_err(operation)
        });
        local.await.map_err(|e| RhizaKvError::Operation {
            code: "join".into(),
            message: e.to_string(),
        })?
    }

    pub async fn get(
        &self,
        key: impl Into<String> + Send + 'static,
    ) -> Result<Option<Vec<u8>>, RhizaKvError> {
        #[cfg(test)]
        self.get_calls.fetch_add(1, Ordering::SeqCst);
        let db = Arc::clone(&self.db);
        let key = key.into();
        tokio::task::spawn_blocking(move || {
            let rhizadb::App::Direct(db) = db.as_ref() else {
                return db
                    .kv_get(key.as_bytes(), "linearizable")
                    .map(|r| r.found.then(|| r.value.unwrap_or_default()))
                    .map_err(operation);
            };
            let value: Value = db
                .call("kv_get", json!({"key": key, "consistency": "linearizable"}))
                .map_err(|e| RhizaKvError::Operation {
                    code: e.code,
                    message: e.message,
                })?;
            let found = value.get("found").and_then(Value::as_bool).ok_or_else(|| {
                RhizaKvError::Operation {
                    code: "invalid_response".into(),
                    message: "KV response missing found".into(),
                }
            })?;
            if !found {
                return Ok(None);
            }
            // Go's KV response uses `omitempty`, so a found empty value has
            // no `value` field. A present non-string is malformed.
            let Some(encoded) = value.get("value") else {
                return Ok(Some(Vec::new()));
            };
            let encoded = encoded.as_str().ok_or_else(|| RhizaKvError::Operation {
                code: "invalid_response".into(),
                message: "KV response value is not a string".into(),
            })?;
            STANDARD
                .decode(encoded)
                .map(Some)
                .map_err(|e| RhizaKvError::Operation {
                    code: "invalid_response".into(),
                    message: e.to_string(),
                })
        })
        .await
        .map_err(|e| RhizaKvError::Operation {
            code: "join_error".into(),
            message: e.to_string(),
        })?
    }

    pub async fn put_if_absent(
        &self,
        request_id: impl Into<String> + Send + 'static,
        key: impl Into<String> + Send + 'static,
        value: Vec<u8>,
    ) -> Result<bool, RhizaKvError> {
        self.compare_and_set(request_id, key, None, value).await
    }
    pub async fn compare_and_set(
        &self,
        request_id: impl Into<String> + Send + 'static,
        key: impl Into<String> + Send + 'static,
        expected: Option<Vec<u8>>,
        value: Vec<u8>,
    ) -> Result<bool, RhizaKvError> {
        let key = key.into();
        let request_expected = expected.is_some();
        check_mutation_size(&key, value.len(), expected.as_ref().map_or(0, Vec::len))?;
        if matches!(self.db.as_ref(), rhizadb::App::Managed(_)) {
            let db = self.db.clone();
            let request_id = request_id.into();
            let req = rhizadb::ManagedKVRequest {
                request_id: request_id.as_bytes().to_vec(),
                key: key.into_bytes(),
                value: Some(value),
                expected_exists: expected.is_some(),
                expected,
                ttl_ms: 0,
            };
            let id = request_id.clone();
            return tokio::task::spawn_blocking(move || {
                let receipt = db.kv_cas(&req).map_err(|e| RhizaKvError::Indeterminate {
                    request_id: id.clone(),
                    detail: e.error().to_string(),
                })?;
                cas_result(
                    &id,
                    Some(&receipt.status),
                    receipt.error_code.as_deref(),
                    Some(receipt.applied),
                )
            })
            .await
            .map_err(|e| RhizaKvError::Indeterminate {
                request_id,
                detail: e.to_string(),
            })?;
        }
        let expected = expected.map(|v| STANDARD.encode(v)).unwrap_or_default();
        let expected_exists = request_expected;
        self.mutate("kv_cas", request_id, json!({"key": key, "value": STANDARD.encode(value), "expected": expected, "expected_exists": expected_exists})).await
    }
    async fn mutate(
        &self,
        operation: &'static str,
        request_id: impl Into<String> + Send + 'static,
        mut request: Value,
    ) -> Result<bool, RhizaKvError> {
        let db = Arc::clone(&self.db);
        let request_id = request_id.into();
        let join_request_id = request_id.clone();
        request["request_id"] = Value::String(request_id.clone());
        tokio::task::spawn_blocking(move || {
            let rhizadb::App::Direct(db) = db.as_ref() else {
                unreachable!()
            };
            let receipt = match db.call::<rhizadb::MutationReceipt>(operation, request.clone()) {
                Ok(r) => r,
                Err(e)
                    if matches!(
                        e.code.as_str(),
                        "commit_unknown" | "timeout" | "deadline_exceeded" | "invalid_response"
                    ) =>
                {
                    let status = db.request_status("kv", &request_id).map_err(|x| {
                        RhizaKvError::Indeterminate {
                            request_id: request_id.clone(),
                            detail: x.to_string(),
                        }
                    })?;
                    match (status.state.as_str(), status.receipt) {
                        ("committed", Some(r)) if r.status.as_deref() == Some("committed") => r,
                        ("rejected", Some(r)) if r.status.as_deref() == Some("rejected") => {
                            return Err(RhizaKvError::Operation {
                                code: r.error_code.unwrap_or_else(|| "rejected".into()),
                                message: "mutation was rejected".into(),
                            })
                        }
                        _ => {
                            return Err(RhizaKvError::Indeterminate {
                                request_id: request_id.clone(),
                                detail: format!("request status is {}", status.state),
                            })
                        }
                    }
                }
                Err(e) => {
                    return Err(RhizaKvError::Operation {
                        code: e.code,
                        message: e.message,
                    })
                }
            };
            validate_receipt(&request_id, &receipt)
        })
        .await
        .map_err(|e| RhizaKvError::Indeterminate {
            request_id: join_request_id,
            detail: e.to_string(),
        })?
    }
    pub async fn close(self) -> Result<(), RhizaKvError> {
        let db = Arc::try_unwrap(self.db)
            .map_err(|a| RhizaKvError::OutstandingReferences(Arc::strong_count(&a)))?;
        tokio::task::spawn_blocking(move || {
            let mut db = db;
            db.close().map_err(|e| RhizaKvError::Operation {
                code: e.code,
                message: e.message,
            })
        })
        .await
        .map_err(|e| RhizaKvError::Operation {
            code: "join_error".into(),
            message: e.to_string(),
        })?
    }
}

fn operation(e: rhizadb::Error) -> RhizaKvError {
    RhizaKvError::Operation {
        code: e.code,
        message: e.message,
    }
}

/// Base64-encoded length of `bytes` input bytes, rounded up to a 4-byte
/// boundary.
fn base64_len(bytes: usize) -> usize {
    bytes.div_ceil(3) * 4
}

/// Estimated encoded size of a `kv_cas` command: both values base64-encoded,
/// the key, and 1024 bytes of headroom for JSON field names, the request ID,
/// and other request metadata.
fn estimated_mutation_bytes(key: &str, value_bytes: usize, expected_bytes: usize) -> usize {
    base64_len(value_bytes) + base64_len(expected_bytes) + key.len() + 1024
}

/// Reject an oversized replicated mutation up front, so it surfaces as an
/// actionable error rather than the backend's opaque `invalid_request`.
fn check_mutation_size(
    key: &str,
    value_bytes: usize,
    expected_bytes: usize,
) -> Result<(), RhizaKvError> {
    let encoded_bytes = estimated_mutation_bytes(key, value_bytes, expected_bytes);
    if encoded_bytes > MAX_REPLICATED_MUTATION_BYTES {
        return Err(RhizaKvError::RequestTooLarge {
            key: key.to_string(),
            encoded_bytes,
            limit: MAX_REPLICATED_MUTATION_BYTES,
            value_bytes,
            expected_bytes,
        });
    }
    Ok(())
}

fn validate_receipt(
    request_id: &str,
    receipt: &rhizadb::MutationReceipt,
) -> Result<bool, RhizaKvError> {
    // 0.49.2 native/internal/types/value.go: direct and recovered receipts
    // omit false Applied, but always serialize Slot and RetryThroughSlot.
    let applied = receipt.applied.or_else(|| {
        (receipt.slot.is_some() && receipt.retry_through_slot.is_some()).then_some(false)
    });
    cas_result(
        request_id,
        receipt.status.as_deref(),
        receipt.error_code.as_deref(),
        applied,
    )
}

fn cas_result(
    request_id: &str,
    status: Option<&str>,
    error_code: Option<&str>,
    applied: Option<bool>,
) -> Result<bool, RhizaKvError> {
    match status {
        Some("committed") if error_code.is_none() => {
            applied.ok_or_else(|| RhizaKvError::Indeterminate {
                request_id: request_id.into(),
                detail: "incomplete committed CAS receipt".into(),
            })
        }
        Some("rejected") => Err(RhizaKvError::Operation {
            code: error_code.unwrap_or("rejected").into(),
            message: "mutation was rejected".into(),
        }),
        _ => Err(RhizaKvError::Indeterminate {
            request_id: request_id.into(),
            detail: format!("ambiguous CAS receipt: status={status:?}, error_code={error_code:?}"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn base64_upgrade_preserves_binary_kv_wire_fixture() {
        let bytes = [0, 1, 2, 127, 128, 254, 255];
        assert_eq!(STANDARD.encode(bytes), "AAECf4D+/w==");
        assert_eq!(STANDARD.decode("AAECf4D+/w==").unwrap(), bytes);
        assert_eq!(STANDARD.encode([]), "");
        assert_eq!(STANDARD.encode([0]), "AA==");
        assert_eq!(STANDARD.encode([0, 255]), "AP8=");
        assert_eq!(STANDARD.decode("AA==").unwrap(), [0]);
        assert_eq!(STANDARD.decode("AP8=").unwrap(), [0, 255]);
    }

    fn receipt(status: &str, code: Option<&str>) -> rhizadb::MutationReceipt {
        serde_json::from_value(json!({"status": status, "error_code": code})).unwrap()
    }

    #[test]
    fn direct_cas_preserves_omitted_false_only_with_wire_metadata() {
        let mut r = receipt("committed", None);
        assert!(matches!(
            validate_receipt("id", &r),
            Err(RhizaKvError::Indeterminate { .. })
        ));
        r.slot = Some(17);
        r.retry_through_slot = Some(900);
        assert!(!validate_receipt("id", &r).unwrap());
        r.applied = Some(true);
        assert!(validate_receipt("id", &r).unwrap());
    }

    #[test]
    fn managed_cas_distinguishes_conflict_from_uncertainty() {
        assert!(!cas_result("id", Some("committed"), None, Some(false)).unwrap());
        for status in ["unknown", "committed"] {
            assert!(matches!(
                cas_result("id", Some(status), Some("commit_unknown"), Some(false)),
                Err(RhizaKvError::Indeterminate { request_id, .. }) if request_id == "id"
            ));
        }
    }

    #[test]
    fn malformed_and_unknown_receipts_are_indeterminate() {
        assert!(matches!(
            validate_receipt("request", &receipt("", None)),
            Err(RhizaKvError::Indeterminate { request_id, .. }) if request_id == "request"
        ));
        assert!(matches!(
            validate_receipt("request", &receipt("unknown", None)),
            Err(RhizaKvError::Indeterminate { request_id, .. }) if request_id == "request"
        ));
    }

    #[test]
    fn rejected_receipt_preserves_error_code() {
        assert!(matches!(
            validate_receipt("request", &receipt("rejected", Some("precondition_failed"))),
            Err(RhizaKvError::Operation { code, .. }) if code == "precondition_failed"
        ));
    }

    #[test]
    fn base64_len_matches_standard_encoding_boundaries() {
        for (bytes, expected) in [
            (0usize, 0usize),
            (1, 4),
            (2, 4),
            (3, 4),
            (4, 8),
            (5, 8),
            (6, 8),
            (7, 12),
            (9, 12),
            (10, 16),
        ] {
            assert_eq!(base64_len(bytes), expected, "input {bytes} bytes");
            assert_eq!(
                base64_len(bytes),
                STANDARD.encode(vec![0u8; bytes]).len(),
                "input {bytes} bytes"
            );
        }
    }

    #[test]
    fn size_check_accepts_a_small_mutation() {
        let key = "velorix/snapshot/page/0123456789abcdef";
        assert!(estimated_mutation_bytes(key, 1024, 0) <= MAX_REPLICATED_MUTATION_BYTES);
        assert!(check_mutation_size(key, 1024, 0).is_ok());
    }

    #[test]
    fn size_check_rejects_an_oversized_mutation_with_recorded_sizes() {
        let key = "velorix/snapshot/page/ffff";
        let value_bytes = 200 * 1024;
        let expected_bytes = 512;
        let encoded_bytes = base64_len(value_bytes) + base64_len(expected_bytes) + key.len() + 1024;
        assert_eq!(key.len(), 26);
        assert_eq!(encoded_bytes, 274802);
        assert!(encoded_bytes > MAX_REPLICATED_MUTATION_BYTES);
        match check_mutation_size(key, value_bytes, expected_bytes) {
            Err(RhizaKvError::RequestTooLarge {
                key: reported_key,
                encoded_bytes: reported_encoded,
                limit,
                value_bytes: reported_value,
                expected_bytes: reported_expected,
            }) => {
                assert_eq!(reported_key, key);
                assert_eq!(reported_encoded, encoded_bytes);
                assert_eq!(limit, MAX_REPLICATED_MUTATION_BYTES);
                assert_eq!(reported_value, value_bytes);
                assert_eq!(reported_expected, expected_bytes);
            }
            other => panic!("expected RequestTooLarge, got {other:?}"),
        }
    }
}
