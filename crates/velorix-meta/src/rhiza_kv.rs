//! Embedded Rhiza SQL / Graph / PubSub transport backed by `rhizadb::App`.
pub use rhizadb::WriteDurability;
use serde_json::Value;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::mpsc;

/// Rhiza consensus bound (MaxReplicatedValueBytes), not a managed SQL batch budget.
pub const MAX_REPLICATED_MUTATION_BYTES: usize = 128 * 1024;

/// Velorix's conservative preflight limit for estimated managed SQL batch bytes,
/// including envelope headroom. This is not a native Rhiza maximum.
pub(crate) const SQL_BATCH_PREFLIGHT_LIMIT_BYTES: usize = 79 * 1024;

/// Conservative JSON framing headroom added when estimating a SQL batch command.
const SQL_COMMAND_ENVELOPE_HEADROOM_BYTES: usize = 1024;

#[derive(Debug, Error)]
pub enum RhizaKvError {
    #[error("Rhiza KV operation failed ({code}): {message}")]
    Operation { code: String, message: String },
    #[error("Rhiza KV mutation {request_id} has indeterminate commit state: {detail}")]
    Indeterminate { request_id: String, detail: String },
    #[error("Rhiza KV database still has {0} outstanding references")]
    OutstandingReferences(usize),
    #[error(
        "Rhiza SQL batch {request_id} ({statement_count} statements): estimated size of {encoded_bytes} bytes exceeds Velorix's conservative SQL preflight limit of {limit} bytes; batch not submitted"
    )]
    RequestTooLarge {
        request_id: String,
        encoded_bytes: usize,
        limit: usize,
        statement_count: usize,
    },
}

/// Asynchronous receiver backed by a Rhiza zero-consensus local apply
/// materializer tip subscription (`db.watch_tip` or `db.watch_tables`).
/// Emits monotonically increasing applied slots on local commit without any
/// consensus or object-store write overhead.
pub struct RhizaTipStream {
    rx: mpsc::Receiver<u64>,
    stop: Arc<AtomicBool>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl RhizaTipStream {
    /// Receives the next coalesced applied slot number, or `None` when the
    /// subscription has closed.
    pub async fn recv(&mut self) -> Option<u64> {
        self.rx.recv().await
    }

    /// Stops the background subscription loop and waits for it to release its
    /// Rhiza handle.
    pub async fn close(mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for RhizaTipStream {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

/// Asynchronous receiver backed by a Rhiza zero-consensus QUIC ephemeral
/// notification subscription (`app.ephemeral_subscribe`).
pub struct RhizaNotificationStream {
    rx: mpsc::Receiver<Vec<u8>>,
    stop: Arc<AtomicBool>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl RhizaNotificationStream {
    /// Receives the next ephemeral notification payload, or `None` when the
    /// subscription has closed.
    pub async fn recv(&mut self) -> Option<Vec<u8>> {
        self.rx.recv().await
    }

    /// Stops the background subscription loop and waits for it to release its
    /// Rhiza handle.
    pub async fn close(mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for RhizaNotificationStream {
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
    shutdown: Arc<AtomicBool>,
    active_subscriptions: Arc<AtomicUsize>,
    sub_done: Arc<tokio::sync::Notify>,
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
                shutdown: Arc::new(AtomicBool::new(false)),
                active_subscriptions: Arc::new(AtomicUsize::new(0)),
                sub_done: Arc::new(tokio::sync::Notify::new()),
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
            shutdown: Arc::new(AtomicBool::new(false)),
            active_subscriptions: Arc::new(AtomicUsize::new(0)),
            sub_done: Arc::new(tokio::sync::Notify::new()),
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
            shutdown: Arc::new(AtomicBool::new(false)),
            active_subscriptions: Arc::new(AtomicUsize::new(0)),
            sub_done: Arc::new(tokio::sync::Notify::new()),
            #[cfg(test)]
            get_calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn signal_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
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
        let request_id = request_id.into();
        check_sql_batch_size(&request_id, &statements)?;
        let app = Arc::clone(&self.db);
        let join_request_id = request_id.clone();
        tokio::task::spawn_blocking(move || {
            let req =
                rhizadb::ManagedExecuteRequest::sql(request_id.clone(), "").statements(statements);
            let result = match durability {
                Some(dur) => app.execute_with_durability(&req, dur),
                None => app.execute(&req),
            }
            .map_err(rhizadb::ManagedMutationError::into_error);
            match result {
                Ok(res) => interpret_sql_receipt(&request_id, &res.receipt),
                Err(e) if e.code == "precondition_failed" => Ok(false),
                Err(e)
                    if matches!(
                        e.code.as_str(),
                        "commit_unknown" | "timeout" | "deadline_exceeded" | "invalid_response"
                    ) =>
                {
                    let status = app
                        .request_status(rhizadb::MutationKind::Sql, request_id.as_bytes())
                        .map_err(|x| RhizaKvError::Indeterminate {
                            request_id: request_id.clone(),
                            detail: x.to_string(),
                        })?;
                    match (status.state.as_str(), status.receipt) {
                        ("committed", Some(rhizadb::ManagedRequestReceipt::Sql(r)))
                        | ("rejected", Some(rhizadb::ManagedRequestReceipt::Sql(r))) => {
                            interpret_sql_receipt(&request_id, &r)
                        }
                        _ => Err(RhizaKvError::Indeterminate {
                            request_id: request_id.clone(),
                            detail: format!("request status is {}", status.state),
                        }),
                    }
                }
                Err(e) => Err(operation(e)),
            }
        })
        .await
        .map_err(|e| RhizaKvError::Indeterminate {
            request_id: join_request_id,
            detail: e.to_string(),
        })?
    }

    /// Executes a plain Cypher mutation against Rhiza's native graph engine.
    pub async fn graph_execute(
        &self,
        request_id: impl Into<String> + Send + 'static,
        cypher: impl Into<String> + Send + 'static,
        durability: Option<WriteDurability>,
    ) -> Result<(), RhizaKvError> {
        let request_id = request_id.into();
        let cypher = cypher.into();
        let join_request_id = request_id.clone();
        let app = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let receipt = match durability {
                Some(dur) => app.graph_execute_with_durability(&request_id, &cypher, dur),
                None => app.graph_execute(&request_id, &cypher),
            }
            .map_err(|e| operation(e.into_error()))?;
            receipt.require_committed().map_err(operation)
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
    ) -> Result<
        (
            mpsc::Receiver<T>,
            Arc<AtomicBool>,
            tokio::task::JoinHandle<()>,
        ),
        RhizaKvError,
    >
    where
        T: Send + 'static,
        F: FnOnce(
                Arc<rhizadb::App>,
                mpsc::Sender<T>,
                Arc<AtomicBool>,
                Arc<AtomicBool>,
                tokio::sync::oneshot::Sender<Result<(), RhizaKvError>>,
            ) + Send
            + 'static,
    {
        let db = Arc::clone(&self.db);
        let store_shutdown = Arc::clone(&self.shutdown);
        let active_subscriptions = Arc::clone(&self.active_subscriptions);
        let sub_done = Arc::clone(&self.sub_done);
        active_subscriptions.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = mpsc::channel(channel_capacity.max(1));
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&stop);
        let (init_tx, init_rx) = tokio::sync::oneshot::channel();
        let task = tokio::task::spawn_blocking(move || {
            struct SubGuard {
                active: Arc<AtomicUsize>,
                done: Arc<tokio::sync::Notify>,
            }
            impl Drop for SubGuard {
                fn drop(&mut self) {
                    self.active.fetch_sub(1, Ordering::SeqCst);
                    self.done.notify_waiters();
                }
            }
            let _guard = SubGuard {
                active: active_subscriptions,
                done: sub_done,
            };
            run_loop(db, tx, stop_flag, store_shutdown, init_tx);
            // `db` is moved into `run_loop` and dropped before `_guard` drops.
        });
        init_rx.await.map_err(|e| RhizaKvError::Operation {
            code: "join_error".into(),
            message: e.to_string(),
        })??;
        Ok((rx, stop, task))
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
        let (rx, stop, task) = self
            .spawn_subscription(
                channel_capacity,
                move |app, tx, stop_flag, store_shutdown, init_tx| {
                    let sub_res = match &tables {
                        Some(t) => {
                            let refs: Vec<&str> = t.iter().map(String::as_str).collect();
                            app.watch_tables(&refs)
                        }
                        None => app.watch_tip(),
                    };
                    drive_subscription(
                        sub_res,
                        tx,
                        stop_flag,
                        store_shutdown,
                        init_tx,
                        |sub| sub.recv_timeout(100),
                        |sub| sub.unsubscribe(),
                    );
                },
            )
            .await?;
        Ok(RhizaTipStream {
            rx,
            stop,
            task: Some(task),
        })
    }

    /// Publishes a zero-consensus, best-effort QUIC ephemeral message on
    /// `topic` (`app.ephemeral_publish`).
    pub async fn ephemeral_publish(
        &self,
        topic: impl Into<String> + Send + 'static,
        payload: Vec<u8>,
    ) -> Result<(), RhizaKvError> {
        let topic = topic.into();
        self.run_blocking(move |app| app.ephemeral_publish(&topic, &payload))
            .await
    }

    /// Subscribes to zero-consensus QUIC ephemeral messages on `topic`
    /// (`app.ephemeral_subscribe`). Dropping the returned stream unsubscribes
    /// cleanly.
    pub async fn subscribe_ephemeral(
        &self,
        topic: impl Into<String> + Send + 'static,
        channel_capacity: usize,
    ) -> Result<RhizaNotificationStream, RhizaKvError> {
        let topic = topic.into();
        let (rx, stop, task) = self
            .spawn_subscription(
                channel_capacity,
                move |app, tx, stop_flag, store_shutdown, init_tx| {
                    drive_subscription(
                        app.ephemeral_subscribe(&topic),
                        tx,
                        stop_flag,
                        store_shutdown,
                        init_tx,
                        |sub| sub.recv_timeout(100),
                        |sub| sub.unsubscribe(),
                    );
                },
            )
            .await?;
        Ok(RhizaNotificationStream {
            rx,
            stop,
            task: Some(task),
        })
    }

    /// Returns the cumulative count of dropped QUIC ephemeral messages on this
    /// node (`app.ephemeral_drops`).
    pub async fn ephemeral_drops(&self) -> Result<u64, RhizaKvError> {
        self.run_blocking(|app| app.ephemeral_drops()).await
    }

    pub async fn close(self) -> Result<(), RhizaKvError> {
        self.shutdown.store(true, Ordering::SeqCst);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        while Arc::strong_count(&self.db) > 1
            || self.active_subscriptions.load(Ordering::SeqCst) > 0
        {
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::select! {
                _ = self.sub_done.notified() => {}
                _ = tokio::time::sleep(std::time::Duration::from_millis(25)) => {}
            }
        }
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
    store_shutdown: Arc<AtomicBool>,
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
    while !stop_flag.load(Ordering::SeqCst) && !store_shutdown.load(Ordering::SeqCst) {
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

/// Check the serialized statements, request ID and envelope headroom against
/// Velorix's estimated SQL batch budget before submitting to Rhiza.
fn check_sql_batch_size(
    request_id: &str,
    statements: &[rhizadb::ManagedSqlStatement],
) -> Result<(), RhizaKvError> {
    let payload_bytes = serde_json::to_vec(statements).map_err(|e| RhizaKvError::Operation {
        code: "invalid_request".into(),
        message: format!("failed to serialize SQL batch for size check: {e}"),
    })?;
    let encoded_bytes =
        payload_bytes.len() + request_id.len() + SQL_COMMAND_ENVELOPE_HEADROOM_BYTES;
    if encoded_bytes > SQL_BATCH_PREFLIGHT_LIMIT_BYTES {
        return Err(RhizaKvError::RequestTooLarge {
            request_id: request_id.to_string(),
            encoded_bytes,
            limit: SQL_BATCH_PREFLIGHT_LIMIT_BYTES,
            statement_count: statements.len(),
        });
    }
    Ok(())
}

fn interpret_sql_receipt(
    request_id: &str,
    receipt: &rhizadb::MutationReceipt,
) -> Result<bool, RhizaKvError> {
    match receipt.status.as_deref() {
        Some("committed") if receipt.error_code.is_none() => Ok(true),
        Some("rejected") if receipt.error_code.as_deref() == Some("precondition_failed") => {
            Ok(false)
        }
        Some("rejected") => Err(RhizaKvError::Operation {
            code: receipt
                .error_code
                .clone()
                .unwrap_or_else(|| "rejected".into()),
            message: "SQL transaction was rejected".into(),
        }),
        _ => Err(RhizaKvError::Indeterminate {
            request_id: request_id.into(),
            detail: format!(
                "SQL transaction response has no valid commit status: status={:?}, error_code={:?}",
                receipt.status, receipt.error_code
            ),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn receipt(status: &str, code: Option<&str>) -> rhizadb::MutationReceipt {
        serde_json::from_value(json!({"status": status, "error_code": code})).unwrap()
    }

    #[test]
    fn sql_receipt_commits_and_treats_precondition_failed_as_conflict() {
        assert!(interpret_sql_receipt("id", &receipt("committed", None)).unwrap());
        assert!(
            !interpret_sql_receipt("id", &receipt("rejected", Some("precondition_failed")))
                .unwrap()
        );
    }

    #[test]
    fn malformed_and_unknown_receipts_are_indeterminate() {
        for r in [
            receipt("", None),
            receipt("unknown", None),
            receipt("committed", Some("commit_unknown")),
        ] {
            assert!(matches!(
                interpret_sql_receipt("request", &r),
                Err(RhizaKvError::Indeterminate { request_id, .. }) if request_id == "request"
            ));
        }
    }

    #[test]
    fn rejected_receipt_preserves_error_code() {
        assert!(matches!(
            interpret_sql_receipt("request", &receipt("rejected", Some("archive_sealed"))),
            Err(RhizaKvError::Operation { code, .. }) if code == "archive_sealed"
        ));
    }

    #[test]
    fn sql_batch_size_check_accepts_small_and_rejects_oversized() {
        let mut small = rhizadb::ManagedSqlStatement::new(
            "INSERT INTO velorix_meta_entries (section, entry_key, value_json, scope_key, rev) VALUES (?, ?, ?, ?, 1)",
        );
        small.args = vec![json!("s"), json!("k"), json!("v"), json!("")];
        assert!(check_sql_batch_size("req-small", &[small]).is_ok());

        let mut big = rhizadb::ManagedSqlStatement::new(
            "INSERT INTO velorix_meta_entries (section, entry_key, value_json, scope_key, rev) VALUES (?, ?, ?, ?, 1)",
        );
        big.args = vec![
            json!("s"),
            json!("k"),
            json!("x".repeat(MAX_REPLICATED_MUTATION_BYTES)),
            json!(""),
        ];
        match check_sql_batch_size("req-big", &[big]) {
            Err(RhizaKvError::RequestTooLarge {
                request_id,
                encoded_bytes,
                limit,
                statement_count,
            }) => {
                assert_eq!(request_id, "req-big");
                assert!(encoded_bytes > MAX_REPLICATED_MUTATION_BYTES);
                assert_eq!(limit, SQL_BATCH_PREFLIGHT_LIMIT_BYTES);
                assert_eq!(statement_count, 1);
            }
            other => panic!("expected RequestTooLarge, got {other:?}"),
        }
    }

    fn sql_batch_with_value(value: &str) -> [rhizadb::ManagedSqlStatement; 2] {
        [("a", "{}"), ("b", value)].map(|(key, text)| {
            let mut stmt = rhizadb::ManagedSqlStatement::new(
                "INSERT OR IGNORE INTO velorix_meta_entries \
                 (section, entry_key, value_json, scope_key, rev) VALUES (?, ?, ?, ?, 1)",
            );
            stmt.args = vec![json!("s"), json!(key), json!(text), json!("")];
            stmt.expected_rows_affected = Some(1);
            stmt
        })
    }

    #[test]
    fn sql_preflight_accepts_estimates_through_79_kib_including_headroom() {
        let id = "req-boundary";
        let base = serde_json::to_vec(&sql_batch_with_value("")).unwrap().len() + id.len() + 1024;
        // Each unescaped ASCII byte adds exactly one byte to the estimate.
        let padding = 79 * 1024 - base;
        for size in [padding - 1, padding] {
            check_sql_batch_size(id, &sql_batch_with_value(&"x".repeat(size))).unwrap();
        }
        let batch = sql_batch_with_value(&"x".repeat(padding + 1));
        assert!(matches!(
            check_sql_batch_size(id, &batch),
            Err(RhizaKvError::RequestTooLarge {
                encoded_bytes: 80_897,
                limit: 80_896,
                statement_count: 2,
                ..
            })
        ));
    }

    #[test]
    fn sql_preflight_rejects_81920_byte_payload_below_consensus_bound() {
        // Reproduce the escaped JSON value from the local managed SQL probe.
        let id = "00000000-0000-4000-8000-000000000001";
        let quotes = "\"".repeat(64);
        let padding = 81_920 - r#"{"v":""}"#.len() - 2 * quotes.len();
        let value = json!({"v": quotes + &"x".repeat(padding)}).to_string();
        assert_eq!(value.len(), 81_920);

        let batch = sql_batch_with_value(&value);
        let estimate = serde_json::to_vec(&batch).unwrap().len() + id.len() + 1024;
        assert!(estimate < MAX_REPLICATED_MUTATION_BYTES);
        assert!(matches!(
            check_sql_batch_size(id, &batch),
            Err(RhizaKvError::RequestTooLarge {
                encoded_bytes,
                limit: 80_896,
                statement_count: 2,
                ..
            }) if encoded_bytes == estimate
        ));
    }

    #[tokio::test]
    async fn rhiza_readiness_stats_membership_sql_and_ephemeral_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let store = RhizaKvStore::open_config(
            rhizadb::Config::new(dir.path())
                .node_id("velorix-rhiza-055-test")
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
        let mut tip_stream = store.watch_tip(8).await.unwrap();
        store
            .sql_execute(
                "req-sql-ddl-1",
                "CREATE TABLE IF NOT EXISTS velorix_meta_clock (id INTEGER PRIMARY KEY, logical_tick INTEGER NOT NULL)",
                json!([]),
                Some(WriteDurability::Async),
            )
            .await
            .unwrap();
        let tip = tokio::time::timeout(std::time::Duration::from_secs(5), tip_stream.recv())
            .await
            .expect("watch_tip timed out")
            .expect("watch_tip stream closed");
        assert!(tip >= 1, "expected monotonic tip >= 1, got {tip}");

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
            .ephemeral_publish("velorix.test.ephemeral", b"ephemeral-055".to_vec())
            .await
            .unwrap();
        let eph_msg = tokio::time::timeout(std::time::Duration::from_secs(5), eph_stream.recv())
            .await
            .expect("ephemeral_subscribe timed out")
            .expect("ephemeral_subscribe stream closed");
        assert_eq!(eph_msg, b"ephemeral-055");

        tip_stream.close().await;
        table_stream.close().await;
        eph_stream.close().await;
        store.close().await.unwrap();
    }
}
