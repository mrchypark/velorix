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

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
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
/// Maximum estimated JSON bytes per legacy `scope_key` backfill batch
/// (comfortably below Rhiza's 128 KiB replicated command limit).
const MAX_BACKFILL_BATCH_BYTES: usize = 64 * 1024;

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
    #[error("invalid Rhiza SQL metadata state: {0}")]
    Invalid(String),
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
            let value_json = parse_str(&row[2], "value_json")?;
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
        // normalized head + per-view rows so multi-view namespaces stay far
        // below Rhiza's 128 KiB replicated mutation limit.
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
            let val_json = parse_str(&row[1], "value_json")?;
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
                json!(head_json),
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
                    json!(rec_val_json),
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
                            let value_json = parse_str(&row[2], "value_json")?;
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

        for (key, after_val) in after_rows {
            match before_rows.get(key) {
                Some(before) if before.value_json == *after_val => {}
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
                        json!(after_val),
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
                        json!(after_val),
                        json!(scope_key),
                    ];
                    stmt.expected_rows_affected = Some(1);
                    statements.push(stmt);
                }
            }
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

        let applied = self
            .kv
            .sql_execute_batch(request_id, statements, None)
            .await?;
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
