//! Normalized Rhiza SQL table storage for `RhizaKvMetaStore`.
//!
//! Replaces the legacy 64 KiB KV page-splitting + full-state Arrow IPC snapshot
//! layer with two native Rhiza SQL tables:
//! - `velorix_meta_clock`: single-row optimistic CAS clock (`generation`,
//!   `logical_tick`, `ingest_catalog_epoch`), watched via `db.watch_tables`.
//! - `velorix_meta_entries`: normalized `(section, entry_key, value_json)` rows
//!   updated as minimal per-mutation diffs inside one atomic Rhiza SQL
//!   transaction guarded by `expected_rows_affected = 1` on `velorix_meta_clock`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD, Engine};
use serde::de::{DeserializeOwned, IgnoredAny};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

use crate::rhiza_kv::{RhizaKvError, RhizaKvStore};
use crate::{
    ActiveViewRecordVersionV1, ActiveViewRegistryScopeV1, ActiveViewRegistryStateV1,
    InMemoryMetaState,
};

pub const VELORIX_META_CLOCK_TABLE: &str = "velorix_meta_clock";
pub const VELORIX_META_ENTRIES_TABLE: &str = "velorix_meta_entries";

pub const ACTIVE_VIEW_REGISTRY_HEADS_SECTION: &str = "active_view_registry_heads";
pub const ACTIVE_VIEW_RECORDS_SECTION: &str = "active_view_records";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct ActiveViewRegistryHeadV1 {
    initialized: bool,
    snapshot_revision: u64,
}

pub type RowMap = BTreeMap<(String, String), String>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScopedEntry {
    pub value_json: String,
    pub scope_key: String,
    pub rev: u64,
}

pub type ScopedRowMap = BTreeMap<(String, String), ScopedEntry>;

/// Maximum SQL bind parameters per chunked `load_scoped` query (well under
/// SQLite's default parameter limit).
const MAX_SQL_FILTER_PARAMS: usize = 400;
/// Sentinel `section` name emitted by `load_scoped`'s single-statement
/// `UNION ALL` query so the clock and matching entries come from one snapshot.
const CLOCK_SENTINEL_SECTION: &str = "__velorix_clock__";
/// Maximum retries when a multi-chunk `load_scoped` observes clock drift.
const MAX_LOAD_CLOCK_RETRIES: usize = 8;
/// Target for backfill chunks, leaving room for statement framing and
/// envelope headroom within Velorix's 79 KiB SQL preflight budget.
const MAX_BACKFILL_BATCH_BYTES: usize = 64 * 1024;

// SQL TEXT only. '@' cannot start a JSON value, including a JSON string.
// V1: tag || base64(SHA-256(frame)) || ':' || base64(one sized zstd frame).
// Keep RowMap, scoped snapshots, hashes and equality independent of the codec.
const COMPACT_TAG: &str = "@velorix:zstd:v1:";
const MIN_COMPACT_BYTES: usize = 4 * 1024;
const MAX_VALUE_BYTES: usize = crate::MAX_META_GRPC_MESSAGE_BYTES;
// Activation resends the expanded record alongside the registry scope,
// bootstrap identity, checkpoint and owner. Each is independently stored
// under Velorix's 79 KiB SQL preflight. Budget 128 KiB each for their
// escaped JSON and framing, in addition to the RPC's 256-byte margin.
// This is a write-side admission estimate, not a native Rhiza limit or a
// reduction in the size of previously stored values we can read.
const ACTIVATION_RPC_RESERVE_BYTES: usize = 4 * 128 * 1024;
const MAX_COMPACT_WRITE_BYTES: usize = MAX_VALUE_BYTES - 256 - ACTIVATION_RPC_RESERVE_BYTES;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MetaClockRow {
    pub generation: u64,
    pub logical_tick: u64,
    pub ingest_catalog_epoch: u64,
}

#[derive(Debug, Eq, PartialEq)]
pub enum SqlCommitOutcome {
    Applied(MetaClockRow),
    Conflict,
}

#[derive(Debug, Error)]
pub enum SqlStoreError {
    #[error(transparent)]
    Rhiza(#[from] RhizaKvError),
    // Only the final atomic row batch, never schema initialization or migration.
    #[error("{source}")]
    Commit {
        source: RhizaKvError,
        statement_count: usize,
        changed_value_json_bytes: usize,
    },
    #[error("invalid Rhiza SQL metadata state: {0}")]
    Invalid(String),
}

fn compact_envelope(frame: &[u8]) -> String {
    let checksum = STANDARD.encode(Sha256::digest(frame));
    format!("{COMPACT_TAG}{checksum}:{}", STANDARD.encode(frame))
}

pub(crate) fn sql_value_arg(section: &str, raw: &str) -> Result<Value, SqlStoreError> {
    // Keep oversized values uncompressed so the SQL batch preflight returns
    // RequestTooLarge rather than committing a value too large for its RPC.
    if raw.len() > MAX_COMPACT_WRITE_BYTES {
        return Ok(Value::String(raw.to_owned()));
    }
    // Validate only values being written, without building a JSON tree or
    // changing the bytes used for equality and hashing.
    serde_json::from_str::<IgnoredAny>(raw)
        .map_err(|_| SqlStoreError::Invalid("invalid logical value_json".into()))?;
    // Only active records have an aggregate registry size check. Bootstraps
    // grow during activation, and catalogs can share one demand RPC.
    if section == ACTIVE_VIEW_RECORDS_SECTION && raw.len() >= MIN_COMPACT_BYTES {
        let frame = zstd::bulk::compress(raw.as_bytes(), 3)
            .map_err(|_| SqlStoreError::Invalid("value_json compression failed".into()))?;
        if frame.len() < crate::rhiza_kv::MAX_REPLICATED_MUTATION_BYTES {
            let envelope = compact_envelope(&frame);
            if envelope.len() < raw.len()
                && envelope.len() <= crate::rhiza_kv::MAX_REPLICATED_MUTATION_BYTES
            {
                return Ok(Value::String(envelope));
            }
        }
    }
    Ok(Value::String(raw.to_owned()))
}

fn read_sql_value(section: &str, value: &Value) -> Result<String, SqlStoreError> {
    let invalid = || SqlStoreError::Invalid("invalid SQL value_json encoding".into());
    let stored = value
        .as_str()
        .filter(|s| s.len() <= MAX_VALUE_BYTES)
        .ok_or_else(invalid)?;
    let raw = if let Some(payload) = stored.strip_prefix(COMPACT_TAG) {
        // Bound base64 allocation before decoding. No valid SQL batch could
        // have stored a single envelope larger than the entire command.
        if section != ACTIVE_VIEW_RECORDS_SECTION
            || stored.len() > crate::rhiza_kv::MAX_REPLICATED_MUTATION_BYTES
        {
            return Err(invalid());
        }
        let (checksum, encoded) = payload.split_once(':').ok_or_else(invalid)?;
        let frame = STANDARD.decode(encoded).map_err(|_| invalid())?;
        if STANDARD.encode(Sha256::digest(&frame)) != checksum
            || zstd::zstd_safe::find_frame_compressed_size(&frame).ok() != Some(frame.len())
        {
            return Err(invalid());
        }
        // Bulk decoding uses a caller-bounded output buffer, not a streaming
        // window sized by the frame. Reject unknown sizes and trailing frames.
        let size = zstd::zstd_safe::get_frame_content_size(&frame)
            .map_err(|_| invalid())?
            .and_then(|n| usize::try_from(n).ok())
            .filter(|&n| n <= MAX_VALUE_BYTES && n > stored.len())
            .ok_or_else(invalid)?;
        let bytes = zstd::bulk::decompress(&frame, size).map_err(|_| invalid())?;
        if bytes.len() != size {
            return Err(invalid());
        }
        String::from_utf8(bytes).map_err(|_| invalid())?
    } else {
        stored.to_owned()
    };
    // A damaged tag must not silently become a plain row, even for sections
    // whose consumers use only the key. Never reserialize the logical JSON.
    serde_json::from_str::<IgnoredAny>(&raw).map_err(|_| invalid())?;
    Ok(raw)
}

#[derive(Clone)]
pub struct RhizaSqlStateStore {
    kv: RhizaKvStore,
    schema_ready: Arc<AtomicBool>,
    schema_lock: Arc<tokio::sync::Mutex<()>>,
}

impl RhizaSqlStateStore {
    pub fn new(kv: RhizaKvStore) -> Self {
        Self {
            kv,
            schema_ready: Arc::new(AtomicBool::new(false)),
            schema_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    pub fn kv(&self) -> &RhizaKvStore {
        &self.kv
    }

    #[cfg(test)]
    pub(crate) fn get_calls(&self) -> usize {
        self.kv.get_calls()
    }

    #[cfg(test)]
    pub(crate) fn reset_get_calls(&self) {
        self.kv.reset_get_calls();
    }

    pub fn recovery_address(&self) -> Option<&str> {
        self.kv.recovery_address()
    }

    pub async fn ready(&self) -> Result<bool, SqlStoreError> {
        Ok(self.kv.ready().await?)
    }

    pub async fn close(self) -> Result<(), SqlStoreError> {
        Ok(self.kv.close().await?)
    }

    async fn ensure_schema(&self) -> Result<(), SqlStoreError> {
        if self.schema_ready.load(Ordering::Acquire) {
            return Ok(());
        }
        let _guard = self.schema_lock.lock().await;
        if self.schema_ready.load(Ordering::Acquire) {
            return Ok(());
        }
        let stmts = vec![
            rhizadb::ManagedSqlStatement::new(
                "CREATE TABLE IF NOT EXISTS velorix_meta_clock (\
                    id INTEGER PRIMARY KEY CHECK (id = 1), \
                    generation INTEGER NOT NULL, \
                    logical_tick INTEGER NOT NULL, \
                    ingest_catalog_epoch INTEGER NOT NULL\
                )",
            ),
            rhizadb::ManagedSqlStatement::new(
                "CREATE TABLE IF NOT EXISTS velorix_meta_entries (\
                    section TEXT NOT NULL, \
                    entry_key TEXT NOT NULL, \
                    value_json TEXT NOT NULL, \
                    scope_key TEXT NOT NULL DEFAULT '', \
                    rev INTEGER NOT NULL DEFAULT 1, \
                    PRIMARY KEY (section, entry_key)\
                )",
            ),
        ];
        // Use node-default durability (None) so DDL and migrations are durable
        // even when triggered on a read path with no immediately following write.
        let committed = self
            .kv
            .sql_execute_batch(format!("velorix-meta-ddl-{}", Uuid::now_v7()), stmts, None)
            .await?;
        if !committed {
            return Err(SqlStoreError::Invalid(
                "metadata schema DDL was unexpectedly rejected".into(),
            ));
        }

        // Migrate legacy 3-column velorix_meta_entries (v0.7.0 / v0.8.0) using
        // standard SQL column probes (managed Rhiza blocks PRAGMA table_info).
        let (has_scope, has_rev) = if self
            .kv
            .sql_query(
                "SELECT scope_key, rev FROM velorix_meta_entries LIMIT 0",
                json!([]),
                true,
            )
            .await
            .is_ok()
        {
            (true, true)
        } else {
            let scope_ok = self
                .kv
                .sql_query(
                    "SELECT scope_key FROM velorix_meta_entries LIMIT 0",
                    json!([]),
                    true,
                )
                .await
                .is_ok();
            let rev_ok = self
                .kv
                .sql_query(
                    "SELECT rev FROM velorix_meta_entries LIMIT 0",
                    json!([]),
                    true,
                )
                .await
                .is_ok();
            (scope_ok, rev_ok)
        };
        for (missing, ddl) in [
            (
                !has_scope,
                "ALTER TABLE velorix_meta_entries ADD COLUMN scope_key TEXT NOT NULL DEFAULT ''",
            ),
            (
                !has_rev,
                "ALTER TABLE velorix_meta_entries ADD COLUMN rev INTEGER NOT NULL DEFAULT 1",
            ),
        ] {
            if !missing {
                continue;
            }
            match self
                .kv
                .sql_execute_batch(
                    format!("velorix-meta-migrate-{}", Uuid::now_v7()),
                    vec![rhizadb::ManagedSqlStatement::new(ddl)],
                    None,
                )
                .await
            {
                Ok(true) => {}
                // Safe across concurrent multi-node migration startups.
                Err(RhizaKvError::Operation { ref message, .. })
                    if message.contains("duplicate column name") => {}
                Ok(false) => {
                    return Err(SqlStoreError::Invalid(
                        "metadata schema migration was unexpectedly rejected".into(),
                    ));
                }
                Err(err) => return Err(err.into()),
            }
        }

        // Always verify backfill for indexed sections so a crash between
        // ALTER TABLE and backfill self-heals on the next open.
        let existing = self
            .kv
            .sql_query(
                "SELECT section, entry_key, value_json FROM velorix_meta_entries \
                 WHERE scope_key = '' AND section IN (\
                     'relation_authoritative_ingest_publications', \
                     'relation_authority_reservation_keys', \
                     'relation_reservation_publications', \
                     'authoritative_ingest_publications', \
                     'authoritative_ingest_reservation_keys', \
                     'active_view_records'\
                 )",
                json!([]),
                true,
            )
            .await?;
        let mut backfill = Vec::new();
        for row in existing.rows {
            if row.len() != 3 {
                return Err(SqlStoreError::Invalid(format!(
                    "expected 3 backfill columns, got {}",
                    row.len()
                )));
            }
            let section = parse_str(&row[0], "section")?;
            let entry_key = parse_str(&row[1], "entry_key")?;
            let value_json = read_sql_value(&section, &row[2])?;
            let scope_key = scope_key_for_entry(&section, &entry_key, &value_json)?;
            if !scope_key.is_empty() {
                let mut stmt = rhizadb::ManagedSqlStatement::new(
                    "UPDATE velorix_meta_entries SET scope_key = ? \
                     WHERE section = ? AND entry_key = ? AND scope_key = ''",
                );
                stmt.args = vec![json!(scope_key), json!(section), json!(entry_key)];
                backfill.push(stmt);
            }
        }
        if !backfill.is_empty() {
            let mut idx = 0;
            while idx < backfill.len() {
                let mut chunk = Vec::new();
                let mut chunk_bytes = 0usize;
                while idx < backfill.len() {
                    let est = backfill[idx].sql.len()
                        + backfill[idx]
                            .args
                            .iter()
                            .map(|v| v.to_string().len() + 2)
                            .sum::<usize>()
                        + 64;
                    if !chunk.is_empty() && chunk_bytes + est > MAX_BACKFILL_BATCH_BYTES {
                        break;
                    }
                    chunk_bytes += est;
                    chunk.push(backfill[idx].clone());
                    idx += 1;
                }
                let ok = self
                    .kv
                    .sql_execute_batch(
                        format!("velorix-meta-backfill-{}", Uuid::now_v7()),
                        chunk,
                        None,
                    )
                    .await?;
                if !ok {
                    return Err(SqlStoreError::Invalid(
                        "metadata scope_key backfill was unexpectedly rejected".into(),
                    ));
                }
            }
        }

        // Migrate legacy monolithic `active_view_registries` rows into
        // normalized head + per-view rows. Chunk the writes for Velorix's
        // 79 KiB SQL preflight budget, just like the scope backfill above.
        let legacy_registries = self
            .kv
            .sql_query(
                "SELECT entry_key, value_json FROM velorix_meta_entries \
                 WHERE section = 'active_view_registries'",
                json!([]),
                true,
            )
            .await?;
        for row in legacy_registries.rows {
            if row.len() != 2 {
                return Err(SqlStoreError::Invalid(format!(
                    "expected 2 legacy active_view_registries columns, got {}",
                    row.len()
                )));
            }
            let scope_key_json = parse_str(&row[0], "entry_key")?;
            let val_json = read_sql_value("active_view_registries", &row[1])?;
            let scope: ActiveViewRegistryScopeV1 = serde_json::from_str(&scope_key_json)
                .map_err(|e| SqlStoreError::Invalid(format!("invalid legacy scope key: {e}")))?;
            let registry: ActiveViewRegistryStateV1 = serde_json::from_str(&val_json)
                .map_err(|e| SqlStoreError::Invalid(format!("invalid legacy registry: {e}")))?;
            let head_json = serde_json::to_string(&ActiveViewRegistryHeadV1 {
                initialized: registry.initialized,
                snapshot_revision: registry.snapshot_revision,
            })
            .map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
            let idx_scope = active_view_scope_key(&scope);

            let mut mig_stmts = Vec::new();
            let mut head_stmt = rhizadb::ManagedSqlStatement::new(
                "INSERT OR IGNORE INTO velorix_meta_entries \
                 (section, entry_key, value_json, scope_key, rev) \
                 VALUES (?, ?, ?, '', 1)",
            );
            head_stmt.args = vec![
                json!(ACTIVE_VIEW_REGISTRY_HEADS_SECTION),
                json!(scope_key_json),
                sql_value_arg(ACTIVE_VIEW_REGISTRY_HEADS_SECTION, &head_json)?,
            ];
            mig_stmts.push(head_stmt);

            for (view_id, version) in &registry.records {
                let rec_key_json = entry_key(&(scope.clone(), view_id.clone()))?;
                let rec_val_json = serde_json::to_string(version)
                    .map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
                let mut rec_stmt = rhizadb::ManagedSqlStatement::new(
                    "INSERT OR IGNORE INTO velorix_meta_entries \
                     (section, entry_key, value_json, scope_key, rev) \
                     VALUES (?, ?, ?, ?, 1)",
                );
                rec_stmt.args = vec![
                    json!(ACTIVE_VIEW_RECORDS_SECTION),
                    json!(rec_key_json),
                    sql_value_arg(ACTIVE_VIEW_RECORDS_SECTION, &rec_val_json)?,
                    json!(idx_scope),
                ];
                mig_stmts.push(rec_stmt);
            }

            let mut idx = 0usize;
            while idx < mig_stmts.len() {
                let mut chunk = Vec::new();
                let mut chunk_bytes = 0usize;
                while idx < mig_stmts.len() {
                    let est = mig_stmts[idx].sql.len()
                        + mig_stmts[idx]
                            .args
                            .iter()
                            .map(|v| v.to_string().len() + 2)
                            .sum::<usize>()
                        + 64;
                    if !chunk.is_empty() && chunk_bytes + est > MAX_BACKFILL_BATCH_BYTES {
                        break;
                    }
                    chunk_bytes += est;
                    chunk.push(mig_stmts[idx].clone());
                    idx += 1;
                }
                if idx == mig_stmts.len() {
                    let mut del_stmt = rhizadb::ManagedSqlStatement::new(
                        "DELETE FROM velorix_meta_entries \
                         WHERE section = 'active_view_registries' AND entry_key = ?",
                    );
                    del_stmt.args = vec![json!(scope_key_json)];
                    chunk.push(del_stmt);
                }
                let ok = self
                    .kv
                    .sql_execute_batch(
                        format!("velorix-meta-avr-mig-{}", Uuid::now_v7()),
                        chunk,
                        None,
                    )
                    .await?;
                if !ok {
                    return Err(SqlStoreError::Invalid(
                        "legacy active_view_registries migration was unexpectedly rejected".into(),
                    ));
                }
            }
        }

        let idx_ok = self
            .kv
            .sql_execute_batch(
                format!("velorix-meta-idx-{}", Uuid::now_v7()),
                vec![rhizadb::ManagedSqlStatement::new(
                    "CREATE INDEX IF NOT EXISTS idx_velorix_meta_entries_scope \
                     ON velorix_meta_entries (section, scope_key)",
                )],
                None,
            )
            .await?;
        if !idx_ok {
            return Err(SqlStoreError::Invalid(
                "metadata scope index creation was unexpectedly rejected".into(),
            ));
        }

        self.schema_ready.store(true, Ordering::Release);
        Ok(())
    }

    /// Reads the local materialized logical tick (used only for advisory
    /// `watch_tables` notifications after local apply).
    pub async fn clock_local_tick(&self) -> Result<Option<u64>, SqlStoreError> {
        let result = self
            .kv
            .sql_query(
                "SELECT logical_tick FROM velorix_meta_clock WHERE id = 1",
                json!([]),
                false,
            )
            .await;
        match result {
            Ok(qr) => {
                let Some(row) = qr.rows.first() else {
                    return Ok(None);
                };
                if row.len() != 1 {
                    return Err(SqlStoreError::Invalid(format!(
                        "expected 1 clock tick column, got {}",
                        row.len()
                    )));
                }
                Ok(Some(parse_u64(&row[0], "logical_tick")?))
            }
            Err(RhizaKvError::Operation {
                ref code,
                ref message,
            }) if message.contains("no such table")
                || (!self.schema_ready.load(Ordering::Acquire) && code == "invalid_request") =>
            {
                Ok(None)
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Reads the linearizable metadata clock row (`1` linearizable SQL query).
    /// Returns `Ok(None)` when the schema has not been initialized yet or no
    /// metadata commit has occurred.
    pub async fn clock(&self) -> Result<Option<MetaClockRow>, SqlStoreError> {
        if !self.schema_ready.load(Ordering::Acquire) {
            self.ensure_schema().await?;
        }
        let result = self
            .kv
            .sql_query(
                "SELECT generation, logical_tick, ingest_catalog_epoch \
                 FROM velorix_meta_clock WHERE id = 1",
                json!([]),
                true,
            )
            .await;
        match result {
            Ok(qr) => {
                let Some(row) = qr.rows.first() else {
                    return Ok(None);
                };
                if row.len() != 3 {
                    return Err(SqlStoreError::Invalid(format!(
                        "expected 3 clock columns, got {}",
                        row.len()
                    )));
                }
                let generation = parse_u64(&row[0], "generation")?;
                let logical_tick = parse_u64(&row[1], "logical_tick")?;
                let ingest_catalog_epoch = parse_u64(&row[2], "ingest_catalog_epoch")?;
                Ok(Some(MetaClockRow {
                    generation,
                    logical_tick,
                    ingest_catalog_epoch,
                }))
            }
            Err(RhizaKvError::Operation { ref message, .. })
                if message.contains("no such table") =>
            {
                Ok(None)
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Loads only the requested exact `(section, entry_key)` pairs,
    /// `(section, scope_key)` indexed slices, and `full_sections` together with
    /// `velorix_meta_clock` in linearizable `UNION ALL` SQL queries.
    ///
    /// When all predicates fit in one chunk (the common case), this executes
    /// exactly one linearizable SQL query yielding a single atomic snapshot.
    /// When multiple chunks are needed, every chunk's sentinel clock is checked
    /// for equality and retried up to `MAX_LOAD_CLOCK_RETRIES` times on drift.
    pub async fn load_scoped(
        &self,
        exact_keys: &[(String, String)],
        scopes: &[(String, String)],
        full_sections: &[&str],
    ) -> Result<(Option<MetaClockRow>, ScopedRowMap), SqlStoreError> {
        if exact_keys.is_empty() && scopes.is_empty() && full_sections.is_empty() {
            return Ok((self.clock().await?, BTreeMap::new()));
        }
        if !self.schema_ready.load(Ordering::Acquire) {
            if self.clock().await?.is_none() {
                return Ok((None, BTreeMap::new()));
            }
            self.ensure_schema().await?;
        }

        // Build predicate clauses bounded below SQLite's bind parameter limit.
        let mut clauses: Vec<(String, Vec<Value>)> = Vec::new();
        for (section, entry_key) in exact_keys {
            clauses.push((
                "(section = ? AND entry_key = ?)".to_string(),
                vec![json!(section), json!(entry_key)],
            ));
        }
        for (section, scope_key) in scopes {
            clauses.push((
                "(section = ? AND scope_key = ?)".to_string(),
                vec![json!(section), json!(scope_key)],
            ));
        }
        for section in full_sections {
            clauses.push(("(section = ?)".to_string(), vec![json!(section)]));
        }

        let mut migrated = false;
        'retry: for _ in 0..MAX_LOAD_CLOCK_RETRIES {
            let mut rows = BTreeMap::new();
            let mut snapshot_clock: Option<MetaClockRow> = None;
            let mut idx = 0;
            while idx < clauses.len() {
                let mut sql_parts = Vec::new();
                let mut args = Vec::new();
                while idx < clauses.len()
                    && args.len() + clauses[idx].1.len() <= MAX_SQL_FILTER_PARAMS
                {
                    sql_parts.push(clauses[idx].0.as_str());
                    args.extend(clauses[idx].1.iter().cloned());
                    idx += 1;
                }
                let query = format!(
                    "SELECT '{CLOCK_SENTINEL_SECTION}', '', CAST(generation AS TEXT), \
                     CAST(logical_tick AS TEXT), ingest_catalog_epoch \
                     FROM velorix_meta_clock WHERE id = 1 \
                     UNION ALL \
                     SELECT section, entry_key, value_json, scope_key, rev \
                     FROM velorix_meta_entries WHERE ({})",
                    sql_parts.join(" OR ")
                );
                let result = self.kv.sql_query(query, Value::Array(args), true).await;
                match result {
                    Ok(qr) => {
                        let mut chunk_clock: Option<MetaClockRow> = None;
                        for row in qr.rows {
                            if row.len() != 5 {
                                return Err(SqlStoreError::Invalid(format!(
                                    "expected 5 entry columns, got {}",
                                    row.len()
                                )));
                            }
                            let section = parse_str(&row[0], "section")?;
                            if section == CLOCK_SENTINEL_SECTION {
                                let gen_s = parse_str(&row[2], "generation")?;
                                let tick_s = parse_str(&row[3], "logical_tick")?;
                                let generation = gen_s.parse::<u64>().map_err(|_| {
                                    SqlStoreError::Invalid(format!("invalid generation: {gen_s}"))
                                })?;
                                let logical_tick = tick_s.parse::<u64>().map_err(|_| {
                                    SqlStoreError::Invalid(format!(
                                        "invalid logical_tick: {tick_s}"
                                    ))
                                })?;
                                let ingest_catalog_epoch =
                                    parse_u64(&row[4], "ingest_catalog_epoch")?;
                                chunk_clock = Some(MetaClockRow {
                                    generation,
                                    logical_tick,
                                    ingest_catalog_epoch,
                                });
                                continue;
                            }
                            let entry_key = parse_str(&row[1], "entry_key")?;
                            let value_json = read_sql_value(&section, &row[2])?;
                            let scope_key = parse_str(&row[3], "scope_key")?;
                            let rev = parse_u64(&row[4], "rev")?;
                            rows.insert(
                                (section, entry_key),
                                ScopedEntry {
                                    value_json,
                                    scope_key,
                                    rev,
                                },
                            );
                        }
                        let Some(cc) = chunk_clock else {
                            return Ok((None, BTreeMap::new()));
                        };
                        match snapshot_clock {
                            None => snapshot_clock = Some(cc),
                            Some(prev) if prev == cc => {}
                            Some(_) => continue 'retry,
                        }
                    }
                    Err(RhizaKvError::Operation { ref message, .. })
                        if message.contains("no such table") =>
                    {
                        return Ok((None, BTreeMap::new()));
                    }
                    Err(RhizaKvError::Operation { ref message, .. })
                        if message.contains("no such column") =>
                    {
                        if migrated {
                            return Err(SqlStoreError::Invalid(format!(
                                "metadata schema still missing required column after migration: {message}"
                            )));
                        }
                        // Legacy 3-column table not yet migrated: trigger
                        // schema migration and retry once.
                        migrated = true;
                        self.schema_ready.store(false, Ordering::Release);
                        self.ensure_schema().await?;
                        continue 'retry;
                    }
                    Err(err) => return Err(err.into()),
                }
            }
            return Ok((snapshot_clock, rows));
        }
        Err(SqlStoreError::Invalid(format!(
            "load_scoped could not observe a consistent clock snapshot after {MAX_LOAD_CLOCK_RETRIES} attempts"
        )))
    }

    /// Atomically commits a scoped row diff using per-row `rev` optimistic CAS
    /// (and optional `strict_tick_cas` on `velorix_meta_clock.logical_tick`).
    #[allow(clippy::too_many_arguments)]
    pub async fn commit_scoped_diff(
        &self,
        expected_clock: Option<MetaClockRow>,
        strict_tick_cas: bool,
        new_logical_tick: u64,
        new_ingest_catalog_epoch: u64,
        before_rows: &ScopedRowMap,
        after_rows: &RowMap,
        guarded_read_keys: &[(String, String)],
        request_id: impl Into<String> + Send + 'static,
    ) -> Result<SqlCommitOutcome, SqlStoreError> {
        self.ensure_schema().await?;
        let tick_i64 = i64::try_from(new_logical_tick)
            .map_err(|_| SqlStoreError::Invalid("logical_tick exceeds i64".into()))?;
        let epoch_i64 = i64::try_from(new_ingest_catalog_epoch)
            .map_err(|_| SqlStoreError::Invalid("ingest_catalog_epoch exceeds i64".into()))?;

        let mut statements = Vec::new();
        let (next_generation, next_tick, next_epoch) = match expected_clock {
            None => {
                let mut guard = rhizadb::ManagedSqlStatement::new(
                    "INSERT OR IGNORE INTO velorix_meta_clock \
                     (id, generation, logical_tick, ingest_catalog_epoch) \
                     VALUES (1, 1, ?, ?)",
                );
                guard.args = vec![json!(tick_i64), json!(epoch_i64)];
                guard.expected_rows_affected = Some(1);
                statements.push(guard);
                (1u64, new_logical_tick, new_ingest_catalog_epoch)
            }
            Some(c) if strict_tick_cas => {
                let expected_tick_i64 = i64::try_from(c.logical_tick).map_err(|_| {
                    SqlStoreError::Invalid("expected logical_tick exceeds i64".into())
                })?;
                let next_gen = c
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| SqlStoreError::Invalid("generation overflow".into()))?;
                let mut guard = rhizadb::ManagedSqlStatement::new(
                    "UPDATE velorix_meta_clock \
                     SET generation = generation + 1, \
                         logical_tick = ?, \
                         ingest_catalog_epoch = CASE WHEN ? > ingest_catalog_epoch THEN ? ELSE ingest_catalog_epoch END \
                     WHERE id = 1 AND logical_tick = ?",
                );
                guard.args = vec![
                    json!(tick_i64),
                    json!(epoch_i64),
                    json!(epoch_i64),
                    json!(expected_tick_i64),
                ];
                guard.expected_rows_affected = Some(1);
                statements.push(guard);
                (
                    next_gen,
                    new_logical_tick,
                    c.ingest_catalog_epoch.max(new_ingest_catalog_epoch),
                )
            }
            Some(c) => {
                let next_gen = c
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| SqlStoreError::Invalid("generation overflow".into()))?;
                let mut guard = rhizadb::ManagedSqlStatement::new(
                    "UPDATE velorix_meta_clock \
                     SET generation = generation + 1, \
                         logical_tick = logical_tick + 1, \
                         ingest_catalog_epoch = CASE WHEN ? > ingest_catalog_epoch THEN ? ELSE ingest_catalog_epoch END \
                     WHERE id = 1",
                );
                guard.args = vec![json!(epoch_i64), json!(epoch_i64)];
                guard.expected_rows_affected = Some(1);
                statements.push(guard);
                let next_tick = c
                    .logical_tick
                    .checked_add(1)
                    .ok_or_else(|| SqlStoreError::Invalid("logical_tick overflow".into()))?;
                (
                    next_gen,
                    next_tick,
                    c.ingest_catalog_epoch.max(new_ingest_catalog_epoch),
                )
            }
        };

        // Read-dependency guards ensure rows validated during evaluation (e.g.
        // active owner lease, bootstrap control, or legacy reservation absence)
        // were not mutated or phantom-inserted concurrently.
        let guarded_set: BTreeSet<&(String, String)> = guarded_read_keys.iter().collect();
        for key in &guarded_set {
            match before_rows.get(*key) {
                Some(before) => {
                    if after_rows.get(*key) == Some(&before.value_json) {
                        let rev_i64 = i64::try_from(before.rev)
                            .map_err(|_| SqlStoreError::Invalid("rev exceeds i64".into()))?;
                        let mut stmt = rhizadb::ManagedSqlStatement::new(
                            "UPDATE velorix_meta_entries SET rev = rev \
                             WHERE section = ? AND entry_key = ? AND rev = ?",
                        );
                        stmt.args = vec![json!(key.0), json!(key.1), json!(rev_i64)];
                        stmt.expected_rows_affected = Some(1);
                        statements.push(stmt);
                    }
                }
                None => {
                    if !after_rows.contains_key(*key) {
                        let mut stmt = rhizadb::ManagedSqlStatement::new(
                            "UPDATE velorix_meta_clock SET generation = generation \
                             WHERE id = 1 AND NOT EXISTS (\
                                 SELECT 1 FROM velorix_meta_entries \
                                 WHERE section = ? AND entry_key = ?\
                             )",
                        );
                        stmt.args = vec![json!(key.0), json!(key.1)];
                        stmt.expected_rows_affected = Some(1);
                        statements.push(stmt);
                    }
                }
            }
        }

        // Diagnostics count logical bytes, before compression or SQL escaping.
        let mut changed_value_json_bytes = 0;
        for (key, after_val) in after_rows {
            match before_rows.get(key) {
                Some(before) if before.value_json == *after_val => continue,
                Some(before) => {
                    let rev_i64 = i64::try_from(before.rev)
                        .map_err(|_| SqlStoreError::Invalid("rev exceeds i64".into()))?;
                    let scope_key = scope_key_for_entry(&key.0, &key.1, after_val)?;
                    let mut stmt = rhizadb::ManagedSqlStatement::new(
                        "UPDATE velorix_meta_entries \
                         SET value_json = ?, scope_key = ?, rev = rev + 1 \
                         WHERE section = ? AND entry_key = ? AND rev = ?",
                    );
                    stmt.args = vec![
                        sql_value_arg(&key.0, after_val)?,
                        json!(scope_key),
                        json!(key.0),
                        json!(key.1),
                        json!(rev_i64),
                    ];
                    stmt.expected_rows_affected = Some(1);
                    statements.push(stmt);
                }
                None => {
                    let scope_key = scope_key_for_entry(&key.0, &key.1, after_val)?;
                    let mut stmt = rhizadb::ManagedSqlStatement::new(
                        "INSERT OR IGNORE INTO velorix_meta_entries \
                         (section, entry_key, value_json, scope_key, rev) \
                         VALUES (?, ?, ?, ?, 1)",
                    );
                    stmt.args = vec![
                        json!(key.0),
                        json!(key.1),
                        sql_value_arg(&key.0, after_val)?,
                        json!(scope_key),
                    ];
                    stmt.expected_rows_affected = Some(1);
                    statements.push(stmt);
                }
            }
            changed_value_json_bytes += after_val.len();
        }
        for (key, before) in before_rows {
            if !after_rows.contains_key(key) {
                let rev_i64 = i64::try_from(before.rev)
                    .map_err(|_| SqlStoreError::Invalid("rev exceeds i64".into()))?;
                let mut stmt = rhizadb::ManagedSqlStatement::new(
                    "DELETE FROM velorix_meta_entries \
                     WHERE section = ? AND entry_key = ? AND rev = ?",
                );
                stmt.args = vec![json!(key.0), json!(key.1), json!(rev_i64)];
                stmt.expected_rows_affected = Some(1);
                statements.push(stmt);
            }
        }

        let statement_count = statements.len();
        let applied = self
            .kv
            .sql_execute_batch(request_id, statements, None)
            .await
            .map_err(|source| SqlStoreError::Commit {
                source,
                statement_count,
                changed_value_json_bytes,
            })?;
        if applied {
            Ok(SqlCommitOutcome::Applied(MetaClockRow {
                generation: next_generation,
                logical_tick: next_tick,
                ingest_catalog_epoch: next_epoch,
            }))
        } else {
            Ok(SqlCommitOutcome::Conflict)
        }
    }
}

fn parse_u64(value: &Value, field: &str) -> Result<u64, SqlStoreError> {
    value
        .as_u64()
        .or_else(|| value.as_i64().and_then(|v| u64::try_from(v).ok()))
        .ok_or_else(|| SqlStoreError::Invalid(format!("invalid u64 for {field}: {value}")))
}

fn parse_str(value: &Value, field: &str) -> Result<String, SqlStoreError> {
    value
        .as_str()
        .map(ToOwned::to_owned)
        .ok_or_else(|| SqlStoreError::Invalid(format!("invalid text for {field}: {value}")))
}

fn insert_map<K: Serialize, V: Serialize>(
    rows: &mut RowMap,
    section: &str,
    map: &HashMap<K, V>,
) -> Result<(), SqlStoreError> {
    for (k, v) in map {
        let key_json =
            serde_json::to_string(k).map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
        let val_json =
            serde_json::to_string(v).map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
        rows.insert((section.to_string(), key_json), val_json);
    }
    Ok(())
}

fn insert_set<T: Serialize>(
    rows: &mut RowMap,
    section: &str,
    set: &BTreeSet<T>,
) -> Result<(), SqlStoreError> {
    for item in set {
        let key_json =
            serde_json::to_string(item).map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
        rows.insert((section.to_string(), key_json), "true".to_string());
    }
    Ok(())
}

fn decode_entry<K: DeserializeOwned + Eq + Hash, V: DeserializeOwned>(
    map: &mut HashMap<K, V>,
    key_json: &str,
    val_json: &str,
) -> Result<(), SqlStoreError> {
    let k: K = serde_json::from_str(key_json).map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
    let v: V = serde_json::from_str(val_json).map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
    map.insert(k, v);
    Ok(())
}

pub(crate) fn state_to_rows(state: &InMemoryMetaState) -> Result<RowMap, SqlStoreError> {
    let mut rows = BTreeMap::new();
    insert_map(&mut rows, "relation_catalogs", &state.relation_catalogs)?;
    insert_map(&mut rows, "ingest_reservations", &state.ingest_reservations)?;
    insert_map(&mut rows, "legacy_batch_keys", &state.legacy_batch_keys)?;
    insert_map(
        &mut rows,
        "authoritative_ingest_reservation_keys",
        &state.authoritative_ingest_reservation_keys,
    )?;
    insert_set(
        &mut rows,
        "committed_ingest_batch_keys",
        &state.committed_ingest_batch_keys,
    )?;
    insert_map(
        &mut rows,
        "authoritative_ingest_publications",
        &state.authoritative_ingest_publications,
    )?;
    insert_map(&mut rows, "view_bootstraps", &state.view_bootstraps)?;
    for (scope, registry) in &state.active_view_registries {
        let head_key = entry_key(scope)?;
        let head_val = serde_json::to_string(&ActiveViewRegistryHeadV1 {
            initialized: registry.initialized,
            snapshot_revision: registry.snapshot_revision,
        })
        .map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
        rows.insert(
            (ACTIVE_VIEW_REGISTRY_HEADS_SECTION.to_string(), head_key),
            head_val,
        );
        for (view_id, version) in &registry.records {
            let rec_key = entry_key(&(scope.clone(), view_id.clone()))?;
            let rec_val = serde_json::to_string(version)
                .map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
            rows.insert((ACTIVE_VIEW_RECORDS_SECTION.to_string(), rec_key), rec_val);
        }
    }
    insert_map(
        &mut rows,
        "view_dependency_graph_revisions",
        &state.view_dependency_graph_revisions,
    )?;
    insert_map(
        &mut rows,
        "standing_runtime_owners",
        &state.standing_runtime_owners,
    )?;
    insert_map(
        &mut rows,
        "standing_runtime_checkpoints",
        &state.standing_runtime_checkpoints,
    )?;
    insert_map(
        &mut rows,
        "partition_authorities",
        &state.partition_authorities,
    )?;
    insert_map(
        &mut rows,
        "partition_checkpoint_pointers",
        &state.partition_checkpoint_pointers,
    )?;
    insert_map(
        &mut rows,
        "relation_partition_authorities",
        &state.relation_partition_authorities,
    )?;
    insert_map(
        &mut rows,
        "relation_ingest_reservations",
        &state.relation_ingest_reservations,
    )?;
    insert_map(
        &mut rows,
        "relation_authority_reservation_keys",
        &state.relation_authority_reservation_keys,
    )?;
    insert_map(&mut rows, "relation_batch_keys", &state.relation_batch_keys)?;
    insert_map(
        &mut rows,
        "relation_authoritative_ingest_publications",
        &state.relation_authoritative_ingest_publications,
    )?;
    insert_map(
        &mut rows,
        "relation_reservation_publications",
        &state.relation_reservation_publications,
    )?;
    Ok(rows)
}

pub(crate) fn entry_key<K: Serialize>(key: &K) -> Result<String, SqlStoreError> {
    serde_json::to_string(key).map_err(|e| SqlStoreError::Invalid(e.to_string()))
}

pub(crate) fn active_view_scope_key(scope: &ActiveViewRegistryScopeV1) -> String {
    format!("{}\u{1f}{}", scope.authority_store_id, scope.namespace)
}

pub(crate) fn relation_pub_scope(namespace: &str, relation_id: &str) -> String {
    format!("{namespace}\u{1f}{relation_id}")
}

pub(crate) fn stream_partition_scope(stream_id: &str, partition_id: u32) -> String {
    format!("{stream_id}\u{1f}{partition_id}")
}

pub(crate) fn view_pub_scope(
    namespace: &str,
    view_id: &str,
    stream_id: &str,
    partition_id: u32,
) -> String {
    format!("{namespace}\u{1f}{view_id}\u{1f}{stream_id}\u{1f}{partition_id}")
}

/// Computes the deterministic secondary index `scope_key` for an entry in
/// `velorix_meta_entries`.
pub(crate) fn scope_key_for_entry(
    section: &str,
    key_json: &str,
    value_json: &str,
) -> Result<String, SqlStoreError> {
    match section {
        ACTIVE_VIEW_RECORDS_SECTION => {
            let (scope, _view_id): (ActiveViewRegistryScopeV1, String) =
                serde_json::from_str(key_json)
                    .map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
            Ok(active_view_scope_key(&scope))
        }
        "relation_authoritative_ingest_publications" => {
            let v: Value = serde_json::from_str(value_json)
                .map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
            let ns = v
                .pointer("/authority_key/namespace")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    SqlStoreError::Invalid(
                        "missing authority_key.namespace in relation publication".into(),
                    )
                })?;
            let rel_id = v
                .pointer("/authority_key/relation_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    SqlStoreError::Invalid(
                        "missing authority_key.relation_id in relation publication".into(),
                    )
                })?;
            Ok(relation_pub_scope(ns, rel_id))
        }
        "relation_authority_reservation_keys"
        | "relation_reservation_publications"
        | "authoritative_ingest_reservation_keys" => {
            let k: Value = serde_json::from_str(key_json)
                .map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
            let stream_id = k.get("stream_id").and_then(Value::as_str).ok_or_else(|| {
                SqlStoreError::Invalid("missing stream_id in reservation key".into())
            })?;
            let partition_id = k
                .get("partition_id")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    SqlStoreError::Invalid("missing partition_id in reservation key".into())
                })?;
            Ok(stream_partition_scope(
                stream_id,
                u32::try_from(partition_id)
                    .map_err(|_| SqlStoreError::Invalid("partition_id overflow".into()))?,
            ))
        }
        "authoritative_ingest_publications" => {
            let v: Value = serde_json::from_str(value_json)
                .map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
            let ns = v
                .pointer("/publication/authority_key/namespace")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    SqlStoreError::Invalid("missing authority_key.namespace in publication".into())
                })?;
            let view_id = v
                .pointer("/publication/authority_key/view_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    SqlStoreError::Invalid("missing authority_key.view_id in publication".into())
                })?;
            let stream_id = v
                .pointer("/publication/authority_key/stream_id")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    SqlStoreError::Invalid("missing authority_key.stream_id in publication".into())
                })?;
            let partition_id = v
                .pointer("/publication/authority_key/partition_id")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    SqlStoreError::Invalid(
                        "missing authority_key.partition_id in publication".into(),
                    )
                })?;
            Ok(view_pub_scope(
                ns,
                view_id,
                stream_id,
                u32::try_from(partition_id)
                    .map_err(|_| SqlStoreError::Invalid("partition_id overflow".into()))?,
            ))
        }
        _ => Ok(String::new()),
    }
}

pub(crate) fn scoped_rows_to_state(
    clock: MetaClockRow,
    rows: &ScopedRowMap,
) -> Result<InMemoryMetaState, SqlStoreError> {
    let mut state = InMemoryMetaState {
        partition_authority_now_unix_ms: clock.logical_tick,
        ingest_catalog_epoch: clock.ingest_catalog_epoch,
        ..InMemoryMetaState::default()
    };
    for ((section, key_json), entry) in rows {
        decode_section_entry(&mut state, section, key_json, &entry.value_json)?;
    }
    Ok(state)
}

fn decode_section_entry(
    state: &mut InMemoryMetaState,
    section: &str,
    key_json: &str,
    val_json: &str,
) -> Result<(), SqlStoreError> {
    match section {
        "relation_catalogs" => decode_entry(&mut state.relation_catalogs, key_json, val_json)?,
        "ingest_reservations" => decode_entry(&mut state.ingest_reservations, key_json, val_json)?,
        "legacy_batch_keys" => decode_entry(&mut state.legacy_batch_keys, key_json, val_json)?,
        "authoritative_ingest_reservation_keys" => decode_entry(
            &mut state.authoritative_ingest_reservation_keys,
            key_json,
            val_json,
        )?,
        "committed_ingest_batch_keys" => {
            let item: String = serde_json::from_str(key_json)
                .map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
            state.committed_ingest_batch_keys.insert(item);
        }
        "authoritative_ingest_publications" => decode_entry(
            &mut state.authoritative_ingest_publications,
            key_json,
            val_json,
        )?,
        "view_bootstraps" => decode_entry(&mut state.view_bootstraps, key_json, val_json)?,
        ACTIVE_VIEW_REGISTRY_HEADS_SECTION => {
            let scope: ActiveViewRegistryScopeV1 = serde_json::from_str(key_json)
                .map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
            let head: ActiveViewRegistryHeadV1 = serde_json::from_str(val_json)
                .map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
            let entry = state.active_view_registries.entry(scope).or_default();
            entry.initialized = head.initialized;
            entry.snapshot_revision = head.snapshot_revision;
        }
        ACTIVE_VIEW_RECORDS_SECTION => {
            let (scope, view_id): (ActiveViewRegistryScopeV1, String) =
                serde_json::from_str(key_json)
                    .map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
            let version: ActiveViewRecordVersionV1 = serde_json::from_str(val_json)
                .map_err(|e| SqlStoreError::Invalid(e.to_string()))?;
            state
                .active_view_registries
                .entry(scope)
                .or_default()
                .records
                .insert(view_id, version);
        }
        "active_view_registries" => {
            decode_entry(&mut state.active_view_registries, key_json, val_json)?
        }
        "view_dependency_graph_revisions" => decode_entry(
            &mut state.view_dependency_graph_revisions,
            key_json,
            val_json,
        )?,
        "standing_runtime_owners" => {
            decode_entry(&mut state.standing_runtime_owners, key_json, val_json)?
        }
        "standing_runtime_checkpoints" => {
            decode_entry(&mut state.standing_runtime_checkpoints, key_json, val_json)?
        }
        "partition_authorities" => {
            decode_entry(&mut state.partition_authorities, key_json, val_json)?
        }
        "partition_checkpoint_pointers" => {
            decode_entry(&mut state.partition_checkpoint_pointers, key_json, val_json)?
        }
        "relation_partition_authorities" => decode_entry(
            &mut state.relation_partition_authorities,
            key_json,
            val_json,
        )?,
        "relation_ingest_reservations" => {
            decode_entry(&mut state.relation_ingest_reservations, key_json, val_json)?
        }
        "relation_authority_reservation_keys" => decode_entry(
            &mut state.relation_authority_reservation_keys,
            key_json,
            val_json,
        )?,
        "relation_batch_keys" => decode_entry(&mut state.relation_batch_keys, key_json, val_json)?,
        "relation_authoritative_ingest_publications" => decode_entry(
            &mut state.relation_authoritative_ingest_publications,
            key_json,
            val_json,
        )?,
        "relation_reservation_publications" => decode_entry(
            &mut state.relation_reservation_publications,
            key_json,
            val_json,
        )?,
        other => {
            return Err(SqlStoreError::Invalid(format!(
                "unknown metadata section `{other}`"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_writer_rejects_malformed_json_before_storing_or_compacting() {
        let truncated = format!("{{\"v\":\"{}", "x".repeat(MIN_COMPACT_BYTES));
        for raw in [COMPACT_TAG, "{}[]", truncated.as_str()] {
            assert!(matches!(
                sql_value_arg(ACTIVE_VIEW_RECORDS_SECTION, raw),
                Err(SqlStoreError::Invalid(_))
            ));
        }
    }

    #[test]
    fn compact_writes_reserve_activation_rpc_inputs() {
        let limit = crate::MAX_META_GRPC_MESSAGE_BYTES - 256 - 4 * 128 * 1024;
        let mut raw = format!(r#""{}""#, "x".repeat(limit - 2));
        let stored = sql_value_arg(ACTIVE_VIEW_RECORDS_SECTION, &raw).unwrap();
        assert!(stored.as_str().unwrap().starts_with(COMPACT_TAG));

        // One more byte of valid JSON must reach SQL preflight uncompressed.
        raw.push(' ');
        let plain = sql_value_arg(ACTIVE_VIEW_RECORDS_SECTION, &raw).unwrap();
        assert_eq!(plain.as_str(), Some(raw.as_str()));

        // The new write policy must not strand a previously compacted record.
        let frame = zstd::bulk::compress(raw.as_bytes(), 3).unwrap();
        let previous = Value::String(compact_envelope(&frame));
        assert_eq!(
            read_sql_value(ACTIVE_VIEW_RECORDS_SECTION, &previous).unwrap(),
            raw
        );
    }

    #[test]
    fn compact_values_preserve_json_bytes_and_only_shrink_large_rows() {
        let section = ACTIVE_VIEW_RECORDS_SECTION;
        let small = json!({"literal": COMPACT_TAG}).to_string();
        let mut noise = Vec::new();
        for i in 0..256_u32 {
            noise.extend_from_slice(&Sha256::digest(i.to_le_bytes()));
        }
        let dense = json!(STANDARD.encode(noise)).to_string();
        for raw in [small, dense] {
            let stored = sql_value_arg(section, &raw).unwrap();
            assert_eq!(stored.as_str(), Some(raw.as_str()));
            assert_eq!(read_sql_value(section, &stored).unwrap(), raw);
        }
        let raw = format!(r#"{{ "z": "{}", "a": 1.00 }}"#, "한글".repeat(20_000));
        let stored = sql_value_arg(section, &raw).unwrap();
        let text = stored.as_str().unwrap();
        assert!(text.starts_with(COMPACT_TAG) && text.len() < raw.len());
        assert_eq!(read_sql_value(section, &stored).unwrap(), raw);
        // Previously written, uncompressed rows remain identical on load.
        assert_eq!(read_sql_value(section, &json!(raw)).unwrap(), raw);
        for other in [
            ACTIVE_VIEW_REGISTRY_HEADS_SECTION,
            "view_bootstraps",
            "relation_catalogs",
            "standing_runtime_checkpoints",
            "active_view_registries",
        ] {
            let plain = sql_value_arg(other, &raw).unwrap();
            assert_eq!(plain.as_str(), Some(raw.as_str()));
            assert_eq!(read_sql_value(other, &plain).unwrap(), raw);
            assert!(matches!(
                read_sql_value(other, &stored),
                Err(SqlStoreError::Invalid(_))
            ));
        }
    }

    #[test]
    fn compact_values_reject_corruption_truncation_and_excess_expansion() {
        let raw = json!("x".repeat(MIN_COMPACT_BYTES)).to_string();
        let frame = zstd::bulk::compress(raw.as_bytes(), 3).unwrap();
        let good = compact_envelope(&frame);
        let mut damaged = frame.clone();
        damaged[0] ^= 1;
        let bad_checksum = format!(
            "{COMPACT_TAG}{}:{}",
            STANDARD.encode([0; 32]),
            STANDARD.encode(&frame)
        );
        let invalid_content =
            |bytes: &[u8]| compact_envelope(&zstd::bulk::compress(bytes, 3).unwrap());
        for bad in [
            good.replace("v1:", "v2:"),
            good[1..].to_owned(),
            format!("{good}!"),
            good[..good.len() - 1].to_owned(),
            bad_checksum,
            compact_envelope(&damaged),
            compact_envelope(&frame[..frame.len() - 1]),
            compact_envelope(&[frame.as_slice(), &frame].concat()),
            compact_envelope(&[frame.as_slice(), &[0]].concat()),
            invalid_content(&vec![0xff; MIN_COMPACT_BYTES]),
            invalid_content(&vec![b'x'; MIN_COMPACT_BYTES]),
            invalid_content(json!("x".repeat(MAX_VALUE_BYTES)).to_string().as_bytes()),
            format!(
                "{COMPACT_TAG}{}",
                "A".repeat(crate::rhiza_kv::MAX_REPLICATED_MUTATION_BYTES)
            ),
        ] {
            assert!(matches!(
                read_sql_value(ACTIVE_VIEW_RECORDS_SECTION, &Value::String(bad)),
                Err(SqlStoreError::Invalid(_))
            ));
        }
    }

    fn state_with_bootstrap(sql_bytes: usize) -> InMemoryMetaState {
        let mut state = InMemoryMetaState::default();
        state.view_bootstraps.insert(
            ("tenant".into(), "program".into(), "view".into()),
            crate::ViewBootstrapControlV1 {
                schema_version: crate::VIEW_BOOTSTRAP_CONTROL_SCHEMA_VERSION_V1,
                tenant_id: "tenant".into(),
                program_id: "program".into(),
                view_id: "view".into(),
                bootstrap_generation: crate::INITIAL_VIEW_BOOTSTRAP_GENERATION,
                plan_hash: "plan".into(),
                view_spec_json: serde_json::to_vec(&json!({"sql": "x".repeat(sql_bytes)})).unwrap(),
                lifecycle: crate::ViewBootstrapLifecycleV1::Bootstrapping,
                bootstrap_cut: crate::IngestSourceCutV1 {
                    schema_version: crate::INGEST_SOURCE_CUT_SCHEMA_VERSION_V1,
                    input_catalog_epoch: 1,
                    relations: Vec::new(),
                },
                activation_cut: None,
                active_checkpoint: None,
                view_inputs: Vec::new(),
            },
        );
        state
    }

    #[tokio::test]
    async fn compressible_bootstrap_and_catalog_fail_preflight_without_persistence() {
        use velorix_core::relation::{
            ArrowPhysicalTypeV1, RelationColumnV1, RelationOperationV1, RelationSemanticRoleV1,
            VelorixLogicalTypeV1, VelorixRelationCatalogV1, VelorixRelationSchemaV1,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
        };

        let mut state = state_with_bootstrap(64 * 1024);
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            VelorixRelationSchemaV1 {
                relation_id: "orders".into(),
                relation_name: "orders".into(),
                relation_version: "v1".into(),
                columns: vec![RelationColumnV1 {
                    column_id: "weight".into(),
                    name: "w".repeat(160 * 1024),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 0,
                    semantic_role: RelationSemanticRoleV1::Weight,
                }],
                primary_key_column_ids: vec![],
                weight_column_id: "weight".into(),
                allowed_operations: vec![RelationOperationV1::Insert],
                event_time_column_id: None,
            },
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        state
            .relation_catalogs
            .insert(("orders".into(), "v1".into()), catalog);

        let dir = tempfile::tempdir().unwrap();
        let config = || {
            rhizadb::Config::new(dir.path())
                .node_id("plain-test")
                .local()
        };
        let store = RhizaSqlStateStore::new(RhizaKvStore::open_config(config()).await.unwrap());
        // Submit each row alone: one rejection must not mask the other.
        let rows = state_to_rows(&state).unwrap();
        assert_eq!(rows.len(), 2);
        for (key, raw) in rows {
            assert!(raw.len() > crate::rhiza_kv::MAX_REPLICATED_MUTATION_BYTES);
            // The codec alone would shrink either value well below preflight.
            let compact = sql_value_arg(ACTIVE_VIEW_RECORDS_SECTION, &raw).unwrap();
            assert!(compact.as_str().unwrap().len() < MIN_COMPACT_BYTES);
            let id = key.0.clone();
            let after = RowMap::from([(key, raw)]);
            let result = store
                .commit_scoped_diff(None, true, 1, 1, &ScopedRowMap::new(), &after, &[], id)
                .await;
            assert!(matches!(
                result,
                Err(SqlStoreError::Commit {
                    source: RhizaKvError::RequestTooLarge { .. },
                    ..
                })
            ));
            assert_eq!(store.clock().await.unwrap(), None);
        }
        store.close().await.unwrap();

        let store = RhizaSqlStateStore::new(RhizaKvStore::open_config(config()).await.unwrap());
        assert_eq!(store.clock().await.unwrap(), None);
        // A scoped read with no clock would hide orphaned entries.
        let entries = store
            .kv()
            .sql_query("SELECT section FROM velorix_meta_entries", json!([]), true)
            .await
            .unwrap();
        assert!(entries.rows.is_empty());
        store.close().await.unwrap();
        dir.close().unwrap();
    }

    #[tokio::test]
    async fn compact_active_record_reopen_plain_bootstrap_and_guarded_noop_cas() {
        use velorix_storage::materialized_view_registry::{
            ActiveMaterializedViewRecord, MaterializedViewApiMetadata,
        };

        let dir = tempfile::tempdir().unwrap();
        let config = || {
            rhizadb::Config::new(dir.path())
                .node_id("compact-test")
                .local()
        };
        let store = RhizaSqlStateStore::new(RhizaKvStore::open_config(config()).await.unwrap());
        let mut state = state_with_bootstrap(2 * 1024);
        let scope = ActiveViewRegistryScopeV1 {
            authority_store_id: "store".into(),
            namespace: "ns".into(),
        };
        let version = ActiveViewRecordVersionV1 {
            generation: 1,
            record: ActiveMaterializedViewRecord {
                schema_version: 3,
                view_id: "view".into(),
                spec_hash: format!("velorix-view-spec-sha256-v1:{}", "a".repeat(64)),
                execution_mode: None,
                api: Some(MaterializedViewApiMetadata {
                    description: Some("y".repeat(160 * 1024)),
                    ..Default::default()
                }),
                artifact: None,
                runtime: None,
                lifecycle: None,
            },
        };
        state.active_view_registries.insert(
            scope.clone(),
            ActiveViewRegistryStateV1 {
                initialized: true,
                snapshot_revision: 1,
                records: HashMap::from([("view".into(), version)]),
            },
        );
        let mut rows = state_to_rows(&state).unwrap();
        let bootstrap = (
            "view_bootstraps".to_owned(),
            entry_key(&("tenant", "program", "view")).unwrap(),
        );
        let head = (
            ACTIVE_VIEW_REGISTRY_HEADS_SECTION.to_owned(),
            entry_key(&scope).unwrap(),
        );
        let key = (
            ACTIVE_VIEW_RECORDS_SECTION.to_owned(),
            entry_key(&(&scope, "view")).unwrap(),
        );
        assert!(rows[&key].len() > crate::rhiza_kv::MAX_REPLICATED_MUTATION_BYTES);
        assert!(rows[&bootstrap].len() >= MIN_COMPACT_BYTES);
        let section = "relation_authoritative_ingest_publications";
        let pub_key = (section.to_owned(), r#""publication""#.to_owned());
        let publication = |relation: &str| {
            json!({
                "authority_key": {"namespace": "ns", "relation_id": relation},
                "payload": "y".repeat(8 * 1024)
            })
            .to_string()
        };
        rows.insert(pub_key.clone(), publication("orders"));
        let outcome = store
            .commit_scoped_diff(None, true, 1, 1, &ScopedRowMap::new(), &rows, &[], "insert")
            .await
            .unwrap();
        assert!(matches!(outcome, SqlCommitOutcome::Applied(_)));
        let stored = store
            .kv()
            .sql_query(
                "SELECT section, entry_key, value_json FROM velorix_meta_entries",
                json!([]),
                true,
            )
            .await
            .unwrap();
        assert_eq!(stored.rows.len(), rows.len());
        for row in stored.rows {
            let section = row[0].as_str().unwrap();
            let entry = row[1].as_str().unwrap();
            let value = row[2].as_str().unwrap();
            if section == ACTIVE_VIEW_RECORDS_SECTION {
                assert!(value.starts_with(COMPACT_TAG));
            } else {
                assert_eq!(value, rows[&(section.to_owned(), entry.to_owned())]);
            }
        }
        // Exercise startup backfill for both compact and plain indexed rows.
        store
            .kv()
            .sql_execute(
                "clear-scope",
                "UPDATE velorix_meta_entries SET scope_key = '' WHERE section IN (?, ?)",
                json!([ACTIVE_VIEW_RECORDS_SECTION, section]),
                None,
            )
            .await
            .unwrap();
        store.close().await.unwrap();

        let store = RhizaSqlStateStore::new(RhizaKvStore::open_config(config()).await.unwrap());
        let exact = [bootstrap.clone(), head];
        let scopes = [
            (
                ACTIVE_VIEW_RECORDS_SECTION.to_owned(),
                active_view_scope_key(&scope),
            ),
            (section.to_owned(), relation_pub_scope("ns", "orders")),
        ];
        let (clock, before) = store.load_scoped(&exact, &scopes, &[]).await.unwrap();
        assert_eq!(before.len(), rows.len());
        assert_eq!(before[&key].value_json, rows[&key]);
        assert_eq!(before[&key].scope_key, scopes[0].1);
        assert_eq!(before[&key].rev, 1);
        let (_, views) = store.load_scoped(&exact, &scopes[..1], &[]).await.unwrap();
        let restored = scoped_rows_to_state(clock.unwrap(), &views).unwrap();
        assert_eq!(
            restored.active_view_registries,
            state.active_view_registries
        );
        assert_eq!(restored.view_bootstraps, state.view_bootstraps);
        assert_eq!(before[&bootstrap].value_json, rows[&bootstrap]);

        let guard = std::slice::from_ref(&key);
        let noop = store
            .commit_scoped_diff(clock, false, 2, 1, &before, &rows, guard, "noop")
            .await
            .unwrap();
        let (next, unchanged) = store.load_scoped(&exact, &scopes, &[]).await.unwrap();
        assert_eq!(noop, SqlCommitOutcome::Applied(next.unwrap()));
        assert_eq!(next.unwrap().generation, 2);
        assert_eq!(unchanged, before);

        let registry = state.active_view_registries.get_mut(&scope).unwrap();
        registry.snapshot_revision += 1;
        registry.records.get_mut("view").unwrap().generation += 1;
        let mut changed = state_to_rows(&state).unwrap();
        changed.insert(pub_key.clone(), publication("orders_v2"));
        let updated = store
            .commit_scoped_diff(next, false, 3, 1, &before, &changed, guard, "update")
            .await
            .unwrap();
        // Even a logically unchanged guarded write must detect a stale row
        // revision, independently of strict clock CAS, and roll back its tick.
        let stale = store
            .commit_scoped_diff(next, false, 4, 1, &before, &rows, guard, "stale")
            .await
            .unwrap();
        assert_eq!(stale, SqlCommitOutcome::Conflict);
        let moved = [
            scopes[0].clone(),
            (section.to_owned(), relation_pub_scope("ns", "orders_v2")),
        ];
        let (last, final_rows) = store.load_scoped(&exact, &moved, &[]).await.unwrap();
        assert_eq!(updated, SqlCommitOutcome::Applied(last.unwrap()));
        assert_eq!(final_rows[&key].rev, 2);
        assert_eq!(final_rows[&key].value_json, changed[&key]);
        assert_eq!(final_rows[&pub_key].value_json, changed[&pub_key]);
        assert_eq!(final_rows[&bootstrap], before[&bootstrap]);
        store
            .kv()
            .sql_execute(
                "corrupt-record",
                "UPDATE velorix_meta_entries SET value_json = ? WHERE section = ?",
                json!([COMPACT_TAG, ACTIVE_VIEW_RECORDS_SECTION]),
                None,
            )
            .await
            .unwrap();
        assert!(matches!(
            store.load_scoped(&exact, &moved, &[]).await,
            Err(SqlStoreError::Invalid(_))
        ));
        store.close().await.unwrap();
        dir.close().unwrap();
    }
}
