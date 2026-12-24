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
use serde::Serialize;
use serde_json::{json, Value};
use thiserror::Error;
use uuid::Uuid;

use crate::rhiza_kv::{RhizaKvError, RhizaKvStore, WriteDurability};
use crate::InMemoryMetaState;

pub const VELORIX_META_CLOCK_TABLE: &str = "velorix_meta_clock";
pub const VELORIX_META_ENTRIES_TABLE: &str = "velorix_meta_entries";

pub type RowMap = BTreeMap<(String, String), String>;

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
}

impl RhizaSqlStateStore {
    pub fn new(kv: RhizaKvStore) -> Self {
        Self {
            kv,
            schema_ready: Arc::new(AtomicBool::new(false)),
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
                    PRIMARY KEY (section, entry_key)\
                )",
            ),
        ];
        // DDL is idempotent; stage with Async durability so the immediately
        // following commit's node-default durability archives both atomically.
        let committed = self
            .kv
            .sql_execute_batch(
                format!("velorix-meta-ddl-{}", Uuid::now_v7()),
                stmts,
                Some(WriteDurability::Async),
            )
            .await?;
        if !committed {
            return Err(SqlStoreError::Invalid(
                "metadata schema DDL was unexpectedly rejected".into(),
            ));
        }
        self.schema_ready.store(true, Ordering::Release);
        Ok(())
    }

    /// Reads the linearizable metadata clock row (`1` linearizable SQL query).
    /// Returns `Ok(None)` when the schema has not been initialized yet or no
    /// metadata commit has occurred.
    pub async fn clock(&self) -> Result<Option<MetaClockRow>, SqlStoreError> {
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
                self.schema_ready.store(true, Ordering::Release);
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

    /// Loads all normalized metadata rows using a zero-consensus local SQL
    /// query immediately after a linearizable [`Self::clock`] read.
    pub async fn load_entries(&self) -> Result<RowMap, SqlStoreError> {
        let result = self
            .kv
            .sql_query(
                "SELECT section, entry_key, value_json FROM velorix_meta_entries",
                json!([]),
                false,
            )
            .await;
        match result {
            Ok(qr) => {
                let mut rows = BTreeMap::new();
                for row in qr.rows {
                    if row.len() != 3 {
                        return Err(SqlStoreError::Invalid(format!(
                            "expected 3 entry columns, got {}",
                            row.len()
                        )));
                    }
                    let section = parse_str(&row[0], "section")?;
                    let entry_key = parse_str(&row[1], "entry_key")?;
                    let value_json = parse_str(&row[2], "value_json")?;
                    rows.insert((section, entry_key), value_json);
                }
                Ok(rows)
            }
            Err(RhizaKvError::Operation { ref message, .. })
                if message.contains("no such table") =>
            {
                Ok(BTreeMap::new())
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Atomically commits a per-mutation row diff guarded by an optimistic CAS
    /// on `velorix_meta_clock.generation`.
    pub async fn commit_diff(
        &self,
        expected_generation: u64,
        new_logical_tick: u64,
        new_ingest_catalog_epoch: u64,
        before_rows: &RowMap,
        after_rows: &RowMap,
        request_id: impl Into<String> + Send + 'static,
    ) -> Result<SqlCommitOutcome, SqlStoreError> {
        self.ensure_schema().await?;
        let next_generation = expected_generation
            .checked_add(1)
            .ok_or_else(|| SqlStoreError::Invalid("generation overflow".into()))?;
        let next_gen_i64 = i64::try_from(next_generation)
            .map_err(|_| SqlStoreError::Invalid("generation exceeds i64".into()))?;
        let tick_i64 = i64::try_from(new_logical_tick)
            .map_err(|_| SqlStoreError::Invalid("logical_tick exceeds i64".into()))?;
        let epoch_i64 = i64::try_from(new_ingest_catalog_epoch)
            .map_err(|_| SqlStoreError::Invalid("ingest_catalog_epoch exceeds i64".into()))?;

        let mut statements = Vec::new();
        let mut guard = if expected_generation == 0 {
            let mut stmt = rhizadb::ManagedSqlStatement::new(
                "INSERT OR IGNORE INTO velorix_meta_clock \
                 (id, generation, logical_tick, ingest_catalog_epoch) \
                 VALUES (1, ?, ?, ?)",
            );
            stmt.args = vec![json!(next_gen_i64), json!(tick_i64), json!(epoch_i64)];
            stmt
        } else {
            let expected_gen_i64 = i64::try_from(expected_generation)
                .map_err(|_| SqlStoreError::Invalid("expected_generation exceeds i64".into()))?;
            let mut stmt = rhizadb::ManagedSqlStatement::new(
                "UPDATE velorix_meta_clock \
                 SET generation = ?, logical_tick = ?, ingest_catalog_epoch = ? \
                 WHERE id = 1 AND generation = ?",
            );
            stmt.args = vec![
                json!(next_gen_i64),
                json!(tick_i64),
                json!(epoch_i64),
                json!(expected_gen_i64),
            ];
            stmt
        };
        guard.expected_rows_affected = Some(1);
        statements.push(guard);

        for (key, after_val) in after_rows {
            if before_rows.get(key) != Some(after_val) {
                let mut stmt = rhizadb::ManagedSqlStatement::new(
                    "INSERT OR REPLACE INTO velorix_meta_entries \
                     (section, entry_key, value_json) VALUES (?, ?, ?)",
                );
                stmt.args = vec![json!(key.0), json!(key.1), json!(after_val)];
                statements.push(stmt);
            }
        }
        for key in before_rows.keys() {
            if !after_rows.contains_key(key) {
                let mut stmt = rhizadb::ManagedSqlStatement::new(
                    "DELETE FROM velorix_meta_entries WHERE section = ? AND entry_key = ?",
                );
                stmt.args = vec![json!(key.0), json!(key.1)];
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
                logical_tick: new_logical_tick,
                ingest_catalog_epoch: new_ingest_catalog_epoch,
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
    insert_map(
        &mut rows,
        "active_view_registries",
        &state.active_view_registries,
    )?;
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

pub(crate) fn rows_to_state(
    clock: MetaClockRow,
    rows: &RowMap,
) -> Result<InMemoryMetaState, SqlStoreError> {
    let mut state = InMemoryMetaState {
        partition_authority_now_unix_ms: clock.logical_tick,
        ingest_catalog_epoch: clock.ingest_catalog_epoch,
        ..InMemoryMetaState::default()
    };
    for ((section, key_json), val_json) in rows {
        match section.as_str() {
            "relation_catalogs" => decode_entry(&mut state.relation_catalogs, key_json, val_json)?,
            "ingest_reservations" => {
                decode_entry(&mut state.ingest_reservations, key_json, val_json)?
            }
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
            "relation_batch_keys" => {
                decode_entry(&mut state.relation_batch_keys, key_json, val_json)?
            }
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
    }
    Ok(state)
}
