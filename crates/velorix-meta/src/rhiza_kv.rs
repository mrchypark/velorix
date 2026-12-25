//! Embedded Rhiza KV transport. This is deliberately not an ObjectStore or
//! full MetaStore: it exposes only linearizable single-key operations.
use base64::{engine::general_purpose::STANDARD, Engine as _};
pub use rhizadb::WriteDurability;
use serde_json::{json, Value};
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::mpsc;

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

/// Asynchronous receiver backed by a Rhiza replicated notification
/// subscription (`db.notify_subscribe`). Dropping this stream stops the
/// background reader task and cleanly unsubscribes from the Rhiza node.
pub struct RhizaNotificationStream {
    rx: mpsc::Receiver<Vec<u8>>,
    stop: Arc<AtomicBool>,
}

impl RhizaNotificationStream {
    /// Receives the next replicated notification payload, or `None` when the
    /// subscription has closed.
    pub async fn recv(&mut self) -> Option<Vec<u8>> {
        self.rx.recv().await
    }
}

impl Drop for RhizaNotificationStream {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

/// Asynchronous receiver backed by a Rhiza zero-consensus local apply
/// materializer tip subscription (`db.watch_tip` or `db.watch_tables`).
/// Emits monotonically increasing applied slots on local commit without any
/// consensus or object-store write overhead.
pub struct RhizaTipStream {
    rx: mpsc::Receiver<u64>,
    stop: Arc<AtomicBool>,
}

impl RhizaTipStream {
    /// Receives the next coalesced applied slot number, or `None` when the
    /// subscription has closed.
    pub async fn recv(&mut self) -> Option<u64> {
        self.rx.recv().await
    }
}

impl Drop for RhizaTipStream {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
    }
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

    async fn run_blocking<T, F>(&self, f: F) -> Result<T, RhizaKvError>
    where
        T: Send + 'static,
        F: FnOnce(&rhizadb::App) -> Result<T, rhizadb::Error> + Send + 'static,
    {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || f(&db).map_err(operation))
            .await
            .map_err(|e| RhizaKvError::Operation {
                code: "join_error".into(),
                message: e.to_string(),
            })?
    }

    /// Native local readiness. This is not quorum: the Operator distinguishes
    /// them, and a learner cloning this binary must be able to answer
    /// `/recovery/status` and local readiness before it has a quorum.
    pub async fn ready(&self) -> Result<bool, RhizaKvError> {
        self.run_blocking(|app| app.ready()).await
    }

    /// Zero-consensus local KV read. Safe for immutable content-addressed
    /// values verified by digest; callers requiring linearizable reads must
    /// use [`Self::get`].
    pub async fn get_local(
        &self,
        key: impl Into<String> + Send + 'static,
    ) -> Result<Option<Vec<u8>>, RhizaKvError> {
        let key = key.into();
        self.run_blocking(move |app| {
            let read = app.kv_get(key.as_bytes(), "local")?;
            Ok(if read.found { read.value } else { None })
        })
        .await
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
        self.put_if_absent_with_durability(request_id, key, value, None)
            .await
    }

    /// Inserts `key` only when absent, optionally overriding per-request
    /// object-store durability (`WriteDurability::Async` or `BeforeAck`).
    pub async fn put_if_absent_with_durability(
        &self,
        request_id: impl Into<String> + Send + 'static,
        key: impl Into<String> + Send + 'static,
        value: Vec<u8>,
        durability: Option<WriteDurability>,
    ) -> Result<bool, RhizaKvError> {
        self.compare_and_set_with_durability(request_id, key, None, value, durability)
            .await
    }

    pub async fn compare_and_set(
        &self,
        request_id: impl Into<String> + Send + 'static,
        key: impl Into<String> + Send + 'static,
        expected: Option<Vec<u8>>,
        value: Vec<u8>,
    ) -> Result<bool, RhizaKvError> {
        self.compare_and_set_with_durability(request_id, key, expected, value, None)
            .await
    }

    /// Atomically updates `key` when its current value matches `expected`,
    /// optionally overriding per-request object-store durability.
    pub async fn compare_and_set_with_durability(
        &self,
        request_id: impl Into<String> + Send + 'static,
        key: impl Into<String> + Send + 'static,
        expected: Option<Vec<u8>>,
        value: Vec<u8>,
        durability: Option<WriteDurability>,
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
        self.mutate_with_durability(
            "kv_cas",
            request_id,
            json!({"key": key, "value": STANDARD.encode(value), "expected": expected, "expected_exists": expected_exists}),
            durability,
        )
        .await
    }

    async fn mutate_with_durability(
        &self,
        operation: &'static str,
        request_id: impl Into<String> + Send + 'static,
        mut request: Value,
        durability: Option<WriteDurability>,
    ) -> Result<bool, RhizaKvError> {
        let db = Arc::clone(&self.db);
        let request_id = request_id.into();
        let join_request_id = request_id.clone();
        request["request_id"] = Value::String(request_id.clone());
        tokio::task::spawn_blocking(move || {
            let rhizadb::App::Direct(db) = db.as_ref() else {
                unreachable!()
            };
            let call_result = match durability {
                Some(dur) => db.call_with_durability::<rhizadb::MutationReceipt>(
                    operation,
                    request.clone(),
                    dur,
                ),
                None => db.call::<rhizadb::MutationReceipt>(operation, request.clone()),
            };
            let receipt = match call_result {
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
    /// Returns Rhiza's live object-store telemetry (`PUT`/`GET`/`HEAD`/`LIST`
    /// counters and availability) for S3 budget and operational diagnostics.
    pub async fn object_store_stats(&self) -> Result<Value, RhizaKvError> {
        self.run_blocking(|app| match app {
            rhizadb::App::Direct(db) => db.object_store_stats(),
            rhizadb::App::Managed(_) => Err(rhizadb::Error {
                code: "unsupported".into(),
                message: "object_store_stats is only available on direct Rhiza handles".into(),
            }),
        })
        .await
    }

    /// Returns the embedded Rhiza node's current cluster membership status.
    pub async fn membership_status(&self) -> Result<rhizadb::MembershipStatus, RhizaKvError> {
        self.run_blocking(|app| match app {
            rhizadb::App::Direct(db) => db.membership_status(),
            rhizadb::App::Managed(_) => Err(rhizadb::Error {
                code: "unsupported".into(),
                message: "membership_status is only available on direct Rhiza handles".into(),
            }),
        })
        .await
    }

    /// Executes a single SQL statement against Rhiza's linearizable SQL engine
    /// with optional per-request [`WriteDurability`].
    pub async fn sql_execute(
        &self,
        request_id: impl Into<String> + Send + 'static,
        sql: impl Into<String> + Send + 'static,
        args: Value,
        durability: Option<WriteDurability>,
    ) -> Result<(), RhizaKvError> {
        let mut stmt = rhizadb::ManagedSqlStatement::new(sql);
        if let Value::Array(items) = args {
            stmt.args = items;
        }
        let applied = self
            .sql_execute_batch(request_id, vec![stmt], durability)
            .await?;
        if applied {
            Ok(())
        } else {
            Err(RhizaKvError::Operation {
                code: "precondition_failed".into(),
                message: "SQL statement precondition failed".into(),
            })
        }
    }

    /// Executes a linearizable or zero-consensus local SQL query against Rhiza.
    pub async fn sql_query(
        &self,
        sql: impl Into<String> + Send + 'static,
        args: Value,
        linearizable: bool,
    ) -> Result<rhizadb::QueryResult, RhizaKvError> {
        #[cfg(test)]
        if linearizable {
            self.get_calls.fetch_add(1, Ordering::SeqCst);
        }
        let sql = sql.into();
        let consistency = if linearizable {
            "linearizable"
        } else {
            "local"
        };
        let mut req = rhizadb::ManagedQueryRequest::new(sql).consistency(consistency);
        if let Value::Array(items) = args {
            req = req.args(items);
        }
        self.run_blocking(move |app| app.query(&req)).await
    }

    /// Executes an atomic multi-statement SQL transaction against Rhiza with
    /// linearizable `commit_unknown` reconciliation.
    ///
    /// Returns `Ok(true)` when the transaction committed, or `Ok(false)` when
    /// a statement precondition (`expected_rows_affected` / `precondition_failed`)
    /// failed and Rhiza rolled back the entire batch.
    pub async fn sql_execute_batch(
        &self,
        request_id: impl Into<String> + Send + 'static,
        statements: Vec<rhizadb::ManagedSqlStatement>,
        durability: Option<WriteDurability>,
    ) -> Result<bool, RhizaKvError> {
        let app = Arc::clone(&self.db);
        let request_id = request_id.into();
        let join_request_id = request_id.clone();
        tokio::task::spawn_blocking(move || match app.as_ref() {
            rhizadb::App::Managed(mdb) => {
                let req = rhizadb::ManagedExecuteRequest::sql(request_id.clone(), "")
                    .statements(statements);
                let result = match durability {
                    Some(dur) => mdb.execute_with_durability(&req, dur),
                    None => mdb.execute(&req),
                };
                match result {
                    Ok(res) => match res.receipt.status.as_deref() {
                        Some("committed") if res.receipt.error_code.is_none() => Ok(true),
                        Some("rejected")
                            if res.receipt.error_code.as_deref() == Some("precondition_failed") =>
                        {
                            Ok(false)
                        }
                        Some("rejected") => Err(RhizaKvError::Operation {
                            code: res.receipt.error_code.unwrap_or_else(|| "rejected".into()),
                            message: "SQL transaction was rejected".into(),
                        }),
                        _ => Err(RhizaKvError::Indeterminate {
                            request_id,
                            detail: "managed SQL response has no valid commit status".into(),
                        }),
                    },
                    Err(e) if e.code == "precondition_failed" => Ok(false),
                    Err(e)
                        if matches!(
                            e.code.as_str(),
                            "commit_unknown" | "timeout" | "deadline_exceeded" | "invalid_response"
                        ) =>
                    {
                        let status = mdb
                            .request_status(rhizadb::MutationKind::Sql, request_id.as_bytes())
                            .map_err(|x| RhizaKvError::Indeterminate {
                                request_id: request_id.clone(),
                                detail: x.to_string(),
                            })?;
                        match (status.state.as_str(), status.receipt) {
                            ("committed", Some(rhizadb::ManagedRequestReceipt::Sql(r)))
                                if r.status.as_deref() == Some("committed")
                                    && r.error_code.is_none() =>
                            {
                                Ok(true)
                            }
                            ("rejected", Some(rhizadb::ManagedRequestReceipt::Sql(r)))
                                if r.status.as_deref() == Some("rejected")
                                    && r.error_code.as_deref() == Some("precondition_failed") =>
                            {
                                Ok(false)
                            }
                            ("rejected", Some(rhizadb::ManagedRequestReceipt::Sql(r)))
                                if r.status.as_deref() == Some("rejected") =>
                            {
                                Err(RhizaKvError::Operation {
                                    code: r.error_code.unwrap_or_else(|| "rejected".into()),
                                    message: "SQL transaction was rejected".into(),
                                })
                            }
                            _ => Err(RhizaKvError::Indeterminate {
                                request_id: request_id.clone(),
                                detail: format!("request status is {}", status.state),
                            }),
                        }
                    }
                    Err(e) => Err(operation(e)),
                }
            }
            rhizadb::App::Direct(db) => {
                let request = json!({
                    "request_id": request_id,
                    "statements": statements,
                });
                let call_result = match durability {
                    Some(dur) => {
                        db.call_with_durability::<rhizadb::MutationReceipt>("execute", request, dur)
                    }
                    None => db.call::<rhizadb::MutationReceipt>("execute", request),
                };
                let receipt = match call_result {
                    Ok(r) => r,
                    Err(e)
                        if matches!(
                            e.code.as_str(),
                            "commit_unknown" | "timeout" | "deadline_exceeded" | "invalid_response"
                        ) =>
                    {
                        let status = db.request_status("sql", &request_id).map_err(|x| {
                            RhizaKvError::Indeterminate {
                                request_id: request_id.clone(),
                                detail: x.to_string(),
                            }
                        })?;
                        match (status.state.as_str(), status.receipt) {
                            ("committed", Some(r))
                                if r.status.as_deref() == Some("committed")
                                    && r.error_code.is_none() =>
                            {
                                r
                            }
                            ("rejected", Some(r)) if r.status.as_deref() == Some("rejected") => r,
                            _ => {
                                return Err(RhizaKvError::Indeterminate {
                                    request_id: request_id.clone(),
                                    detail: format!("request status is {}", status.state),
                                });
                            }
                        }
                    }
                    Err(e) => {
                        return Err(RhizaKvError::Operation {
                            code: e.code,
                            message: e.message,
                        });
                    }
                };
                match receipt.status.as_deref() {
                    Some("committed") if receipt.error_code.is_none() => Ok(true),
                    Some("rejected")
                        if receipt.error_code.as_deref() == Some("precondition_failed") =>
                    {
                        Ok(false)
                    }
                    Some("rejected") => Err(RhizaKvError::Operation {
                        code: receipt.error_code.unwrap_or_else(|| "rejected".into()),
                        message: "SQL transaction was rejected".into(),
                    }),
                    _ => Err(RhizaKvError::Indeterminate {
                        request_id,
                        detail: "SQL transaction response has no valid commit status".into(),
                    }),
                }
            }
        })
        .await
        .map_err(|e| RhizaKvError::Indeterminate {
            request_id: join_request_id,
            detail: e.to_string(),
        })?
    }

    /// Executes a Cypher mutation against Rhiza's native graph engine.
    pub async fn graph_execute(
        &self,
        request_id: impl Into<String> + Send + 'static,
        cypher: impl Into<String> + Send + 'static,
        args: Value,
        durability: Option<WriteDurability>,
    ) -> Result<(), RhizaKvError> {
        let request_id = request_id.into();
        let cypher = cypher.into();
        let join_request_id = request_id.clone();
        let app = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || match app.as_ref() {
            rhizadb::App::Direct(db) => {
                let receipt = match durability {
                    Some(dur) => db.graph_execute_with_durability(&request_id, &cypher, args, dur),
                    None => db.graph_execute(&request_id, &cypher, args),
                }
                .map_err(operation)?;
                validate_receipt(&request_id, &receipt)?;
                Ok(())
            }
            rhizadb::App::Managed(_) => {
                if !matches!(args, Value::Null)
                    && !args.as_object().is_some_and(|map| map.is_empty())
                {
                    return Err(RhizaKvError::Operation {
                        code: "unsupported_managed_graph_args".into(),
                        message: "managed Rhiza graph_execute does not support JSON args".into(),
                    });
                }
                let receipt = match durability {
                    Some(dur) => app.graph_execute_with_durability(&request_id, &cypher, dur),
                    None => app.graph_execute(&request_id, &cypher),
                }
                .map_err(|e| operation(e.into_error()))?;
                receipt.require_committed().map_err(operation)
            }
        })
        .await
        .map_err(|e| RhizaKvError::Indeterminate {
            request_id: join_request_id,
            detail: e.to_string(),
        })?
    }

    /// Evaluates directed reachability in Rhiza's native graph engine (e.g.
    /// view-on-view dependency closure and cycle checks).
    pub async fn graph_reachable_directed(
        &self,
        request: rhizadb::GraphReachableRequest,
        direction: rhizadb::GraphReachableDirection,
    ) -> Result<Value, RhizaKvError> {
        self.run_blocking(move |app| app.graph_reachable_directed(request, direction))
            .await
    }

    /// Executes a read-only Cypher query against Rhiza's native graph engine.
    pub async fn graph_query(
        &self,
        cypher: impl Into<String> + Send + 'static,
        args: Value,
        consistency: impl Into<String> + Send + 'static,
    ) -> Result<rhizadb::QueryResult, RhizaKvError> {
        let cypher = cypher.into();
        let consistency = consistency.into();
        self.run_blocking(move |app| app.graph_query(&cypher, args, &consistency))
            .await
    }

    async fn spawn_subscription<T, F>(
        &self,
        channel_capacity: usize,
        run_loop: F,
    ) -> Result<(mpsc::Receiver<T>, Arc<AtomicBool>), RhizaKvError>
    where
        T: Send + 'static,
        F: FnOnce(
                Arc<rhizadb::App>,
                mpsc::Sender<T>,
                Arc<AtomicBool>,
                tokio::sync::oneshot::Sender<Result<(), RhizaKvError>>,
            ) + Send
            + 'static,
    {
        let db = Arc::clone(&self.db);
        let (tx, rx) = mpsc::channel(channel_capacity.max(1));
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&stop);
        let (init_tx, init_rx) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || run_loop(db, tx, stop_flag, init_tx));
        init_rx.await.map_err(|e| RhizaKvError::Operation {
            code: "join_error".into(),
            message: e.to_string(),
        })??;
        Ok((rx, stop))
    }

    /// Subscribes to zero-consensus local apply tip advances (`db.watch_tip`).
    /// Wakes up with the monotonic applied slot whenever this node commits a
    /// mutation locally.
    pub async fn watch_tip(&self, channel_capacity: usize) -> Result<RhizaTipStream, RhizaKvError> {
        self.watch_tip_inner(None, channel_capacity).await
    }

    /// Subscribes to zero-consensus local apply tip advances filtered to
    /// mutations touching any of `tables` (`db.watch_tables`).
    pub async fn watch_tables(
        &self,
        tables: Vec<String>,
        channel_capacity: usize,
    ) -> Result<RhizaTipStream, RhizaKvError> {
        self.watch_tip_inner(Some(tables), channel_capacity).await
    }

    async fn watch_tip_inner(
        &self,
        tables: Option<Vec<String>>,
        channel_capacity: usize,
    ) -> Result<RhizaTipStream, RhizaKvError> {
        let (rx, stop) = self
            .spawn_subscription(
                channel_capacity,
                move |app, tx, stop_flag, init_tx| match app.as_ref() {
                    rhizadb::App::Direct(db) => {
                        let sub_res = match &tables {
                            Some(t) => {
                                let refs: Vec<&str> = t.iter().map(String::as_str).collect();
                                db.watch_tables(&refs)
                            }
                            None => db.watch_tip(),
                        };
                        drive_subscription(
                            sub_res,
                            tx,
                            stop_flag,
                            init_tx,
                            |sub| sub.recv_timeout(100),
                            |sub| sub.unsubscribe(),
                        );
                    }
                    rhizadb::App::Managed(mdb) => {
                        let sub_res = match &tables {
                            Some(t) => {
                                let refs: Vec<&str> = t.iter().map(String::as_str).collect();
                                mdb.watch_tables(&refs)
                            }
                            None => mdb.watch_tip(),
                        };
                        drive_subscription(
                            sub_res,
                            tx,
                            stop_flag,
                            init_tx,
                            |sub| sub.recv_timeout(100),
                            |sub| sub.unsubscribe(),
                        );
                    }
                },
            )
            .await?;
        Ok(RhizaTipStream { rx, stop })
    }

    /// Publishes a zero-consensus, best-effort QUIC ephemeral message on
    /// `topic` (`db.ephemeral_publish`).
    pub async fn ephemeral_publish(
        &self,
        topic: impl Into<String> + Send + 'static,
        payload: Vec<u8>,
    ) -> Result<(), RhizaKvError> {
        let topic = topic.into();
        self.run_blocking(move |app| match app {
            rhizadb::App::Direct(db) => db.ephemeral_publish(&topic, &payload),
            rhizadb::App::Managed(mdb) => mdb.ephemeral_publish(&topic, &payload),
        })
        .await
    }

    /// Subscribes to zero-consensus QUIC ephemeral messages on `topic`
    /// (`db.ephemeral_subscribe`). Dropping the returned stream unsubscribes
    /// cleanly.
    pub async fn subscribe_ephemeral(
        &self,
        topic: impl Into<String> + Send + 'static,
        channel_capacity: usize,
    ) -> Result<RhizaNotificationStream, RhizaKvError> {
        let topic = topic.into();
        let (rx, stop) = self
            .spawn_subscription(
                channel_capacity,
                move |app, tx, stop_flag, init_tx| match app.as_ref() {
                    rhizadb::App::Direct(db) => drive_subscription(
                        db.ephemeral_subscribe(&topic),
                        tx,
                        stop_flag,
                        init_tx,
                        |sub| sub.recv_timeout(100),
                        |sub| sub.unsubscribe(),
                    ),
                    rhizadb::App::Managed(mdb) => drive_subscription(
                        mdb.ephemeral_subscribe(&topic),
                        tx,
                        stop_flag,
                        init_tx,
                        |sub| sub.recv_timeout(100),
                        |sub| sub.unsubscribe(),
                    ),
                },
            )
            .await?;
        Ok(RhizaNotificationStream { rx, stop })
    }

    /// Returns the cumulative count of dropped QUIC ephemeral messages on this
    /// node (`db.ephemeral_drops`).
    pub async fn ephemeral_drops(&self) -> Result<u64, RhizaKvError> {
        self.run_blocking(|app| match app {
            rhizadb::App::Direct(db) => db.ephemeral_drops(),
            rhizadb::App::Managed(mdb) => mdb.ephemeral_drops(),
        })
        .await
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

fn drive_subscription<S, T>(
    open: Result<S, rhizadb::Error>,
    tx: mpsc::Sender<T>,
    stop_flag: Arc<AtomicBool>,
    init_tx: tokio::sync::oneshot::Sender<Result<(), RhizaKvError>>,
    mut recv: impl FnMut(&mut S) -> Result<T, rhizadb::Error>,
    mut unsubscribe: impl FnMut(&mut S) -> Result<(), rhizadb::Error>,
) {
    let mut sub = match open {
        Ok(sub) => {
            let _ = init_tx.send(Ok(()));
            sub
        }
        Err(err) => {
            let _ = init_tx.send(Err(operation(err)));
            return;
        }
    };
    while !stop_flag.load(Ordering::SeqCst) {
        match recv(&mut sub) {
            Ok(item) => {
                if tx.blocking_send(item).is_err() {
                    break;
                }
            }
            Err(err) if matches!(err.code.as_str(), "timeout" | "deadline_exceeded") => continue,
            Err(_) => break,
        }
    }
    let _ = unsubscribe(&mut sub);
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

    #[tokio::test]
    async fn rhiza_053_readiness_stats_membership_and_notifications_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let store = RhizaKvStore::open_config(
            rhizadb::Config::new(dir.path())
                .node_id("velorix-rhiza-053-test")
                .local(),
        )
        .await
        .unwrap();

        assert!(store.ready().await.unwrap());
        let stats = store.object_store_stats().await.unwrap();
        assert!(
            stats.is_object(),
            "expected object_store_stats JSON object: {stats}"
        );
        // Local single-node mode has no cluster membership state and reports
        // `not_ready` for `membership_status`.
        assert!(matches!(
            store.membership_status().await,
            Err(RhizaKvError::Operation { ref code, .. }) if code == "not_ready"
        ));
        // Zero-consensus WatchTip + WatchTables + SQL + Graph + QUIC ephemeral
        // pub/sub + per-request WriteDurability (v0.54.0).
        let mut tip_stream = store.watch_tip(8).await.unwrap();
        let inserted = store
            .put_if_absent_with_durability(
                "req-async-dur-1",
                "velorix/test/async-key",
                b"v1".to_vec(),
                Some(WriteDurability::Async),
            )
            .await
            .unwrap();
        assert!(inserted);
        let tip = tokio::time::timeout(std::time::Duration::from_secs(5), tip_stream.recv())
            .await
            .expect("watch_tip timed out")
            .expect("watch_tip stream closed");
        assert!(tip >= 1, "expected monotonic tip >= 1, got {tip}");

        store
            .sql_execute(
                "req-sql-ddl-1",
                "CREATE TABLE IF NOT EXISTS velorix_meta_clock (id INTEGER PRIMARY KEY, logical_tick INTEGER NOT NULL)",
                json!([]),
                Some(WriteDurability::Async),
            )
            .await
            .unwrap();
        let mut table_stream = store
            .watch_tables(vec!["velorix_meta_clock".into()], 8)
            .await
            .unwrap();
        store
            .sql_execute(
                "req-sql-ins-1",
                "INSERT INTO velorix_meta_clock (id, logical_tick) VALUES (?, ?)",
                json!([1, 42]),
                Some(WriteDurability::Async),
            )
            .await
            .unwrap();
        let table_tip =
            tokio::time::timeout(std::time::Duration::from_secs(5), table_stream.recv())
                .await
                .expect("watch_tables timed out")
                .expect("watch_tables stream closed");
        assert!(table_tip >= tip);
        let rows = store
            .sql_query(
                "SELECT logical_tick FROM velorix_meta_clock WHERE id = ?",
                json!([1]),
                true,
            )
            .await
            .unwrap();
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(rows.rows[0][0], json!(42));

        assert_eq!(store.ephemeral_drops().await.unwrap(), 0);
        let mut eph_stream = store
            .subscribe_ephemeral("velorix.test.ephemeral", 8)
            .await
            .unwrap();
        store
            .ephemeral_publish("velorix.test.ephemeral", b"ephemeral-054".to_vec())
            .await
            .unwrap();
        let eph_msg = tokio::time::timeout(std::time::Duration::from_secs(5), eph_stream.recv())
            .await
            .expect("ephemeral_subscribe timed out")
            .expect("ephemeral_subscribe stream closed");
        assert_eq!(eph_msg, b"ephemeral-054");

        drop(tip_stream);
        drop(table_stream);
        drop(eph_stream);
        // Allow the blocking subscriber loops to observe drop and release their Arc<Db>.
        for _ in 0..40 {
            if Arc::strong_count(&store.db) == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        store.close().await.unwrap();
    }
}
