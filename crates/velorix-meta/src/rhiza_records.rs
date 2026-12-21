//! A root contains the two global counters and an ordered vector of record
//! references, never catalog or authority payloads. Only the root CAS commits.
//! Immutable records can be reused across failed CAS attempts and pinned reads.
//! Do not reclaim unreachable keys without accounting for readers and writers.
use crate::{rhiza_kv::RhizaKvStore, rhiza_kv_snapshot::SnapshotError as Error, InMemoryMetaState};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::RwLock;
use uuid::Uuid;
use velorix_core::arrow_state::ArrowState;

const CHUNK: usize = 64 << 10;
const LIMIT: usize = 64 << 20;
const MAGIC: &[u8; 4] = b"VKR1";
type Entry = (String, Value);
type Id = [u8; 32];

#[derive(Clone, Copy)]
struct Reference {
    id: Id,
    bytes: u32,
    expanded: u32,
}
type Cache = HashMap<Arc<Entry>, Reference>;

#[derive(Default)]
pub(crate) struct Records(RwLock<Arc<Cache>>);

fn invalid(e: impl std::fmt::Display) -> Error {
    Error::Invalid(e.to_string())
}
fn key(id: Id, part: usize) -> String {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    format!("velorix/record/{}/{part}", URL_SAFE_NO_PAD.encode(id))
}

impl Reference {
    fn charge(self, budget: &mut usize) -> Result<(), Error> {
        if self.bytes == 0 || self.expanded == 0 {
            return Err(invalid("empty record"));
        }
        *budget = budget
            .checked_sub(self.expanded.max(self.bytes) as usize)
            .ok_or(Error::TooLarge)?;
        Ok(())
    }
    async fn fetch(self, kv: &RhizaKvStore) -> Result<(Arc<Entry>, Self), Error> {
        let mut bytes = Vec::new();
        let size = self.bytes as usize;
        for part in 0..size.div_ceil(CHUNK) {
            let chunk = kv
                .immutable_record(key(self.id, part))
                .await?
                .ok_or_else(|| invalid("missing record"))?;
            if chunk.len() != (size - bytes.len()).min(CHUNK) {
                return Err(invalid("record length"));
            }
            bytes.extend(chunk);
        }
        if Id::from(Sha256::digest(&bytes)) != self.id {
            return Err(invalid("record digest"));
        }
        let arrow = ArrowState::from_ipc(&bytes, self.expanded as usize).map_err(invalid)?;
        if arrow.len() != self.expanded as usize {
            return Err(invalid("record size"));
        }
        Ok((Arc::new(arrow.decode().map_err(invalid)?), self))
    }
}

impl Records {
    pub async fn stage(
        &self,
        kv: &RhizaKvStore,
        state: &InMemoryMetaState,
    ) -> Result<Vec<u8>, Error> {
        let cached = self.0.read().await.clone();
        let mut next = Cache::new();
        let mut index = MAGIC.to_vec();
        index.extend(state.partition_authority_now_unix_ms.to_le_bytes());
        index.extend(state.ingest_catalog_epoch.to_le_bytes());
        let mut budget = LIMIT;
        let Value::Object(fields) = serde_json::to_value(state).map_err(invalid)? else {
            return Err(invalid("state shape"));
        };
        for (family, rows) in fields {
            if matches!(
                family.as_str(),
                "partition_authority_logical_tick" | "ingest_catalog_epoch"
            ) {
                continue;
            }
            let Value::Array(rows) = rows else {
                return Err(invalid("unknown record family type"));
            };
            for row in rows {
                let entry = (family.clone(), row);
                let (entry, r) = if let Some((existing, r)) = cached.get_key_value(&entry) {
                    r.charge(&mut budget)?;
                    (existing.clone(), *r)
                } else {
                    let arrow =
                        ArrowState::from_serializable_bounded(&entry, budget).map_err(invalid)?;
                    let bytes = arrow.as_bytes();
                    let r = Reference {
                        id: Sha256::digest(bytes).into(),
                        bytes: bytes.len().try_into().map_err(|_| Error::TooLarge)?,
                        expanded: arrow.len() as u32,
                    };
                    r.charge(&mut budget)?;
                    for (part, chunk) in bytes.chunks(CHUNK).enumerate() {
                        let k = key(r.id, part);
                        if !kv
                            .put_if_absent(Uuid::now_v7().to_string(), k.clone(), chunk.to_vec())
                            .await?
                            && kv.get(k).await?.as_deref() != Some(chunk)
                        {
                            return Err(invalid("immutable record mismatch"));
                        }
                    }
                    (Arc::new(entry), r)
                };
                index.extend(r.id);
                index.extend(r.bytes.to_le_bytes());
                index.extend(r.expanded.to_le_bytes());
                next.insert(entry, r);
            }
        }
        *self.0.write().await = Arc::new(next);
        Ok(index)
    }

    pub async fn load(&self, kv: &RhizaKvStore, index: &[u8]) -> Result<InMemoryMetaState, Error> {
        if index.len() < 20 || !index.starts_with(MAGIC) || !(index.len() - 20).is_multiple_of(40) {
            return Err(invalid("record index"));
        }
        let cached = self.0.read().await.clone();
        let mut known: HashMap<_, _> = cached
            .iter()
            .map(|(entry, r)| (r.id, (entry.clone(), *r)))
            .collect();
        let mut budget = LIMIT;
        let mut ids = Vec::new();
        for raw in index[20..].as_chunks::<40>().0 {
            let r = Reference {
                id: raw[..32].try_into().unwrap(),
                bytes: u32::from_le_bytes(raw[32..36].try_into().unwrap()),
                expanded: u32::from_le_bytes(raw[36..].try_into().unwrap()),
            };
            r.charge(&mut budget)?;
            ids.push(r.id);
            if let Some((_, old)) = known.get(&r.id) {
                if old.bytes != r.bytes || old.expanded != r.expanded {
                    return Err(invalid("changed record bounds"));
                }
                continue;
            }
            let pair = r.fetch(kv).await?;
            known.insert(pair.1.id, pair);
        }
        let mut state = serde_json::to_value(InMemoryMetaState::default()).map_err(invalid)?;
        state["partition_authority_logical_tick"] =
            u64::from_le_bytes(index[4..12].try_into().unwrap()).into();
        state["ingest_catalog_epoch"] =
            u64::from_le_bytes(index[12..20].try_into().unwrap()).into();
        let mut next = Cache::new();
        for id in ids {
            let (entry, r) = known
                .remove(&id)
                .ok_or_else(|| invalid("duplicate record"))?;
            state
                .get_mut(&entry.0)
                .and_then(Value::as_array_mut)
                .ok_or_else(|| invalid("unknown record family"))?
                .push(entry.1.clone());
            next.insert(entry, r);
        }
        let decoded = serde_json::from_value(state).map_err(invalid)?;
        *self.0.write().await = Arc::new(next);
        Ok(decoded)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn record_index_isolated_versions_and_fail_closed_reads() {
        let dir = tempfile::tempdir().unwrap();
        let kv = RhizaKvStore::open_config(
            rhizadb::Config::new(dir.path())
                .node_id("record-test")
                .local(),
        )
        .await
        .unwrap();
        let records = Records::default();
        let mut s = InMemoryMetaState {
            ingest_catalog_epoch: 9,
            partition_authority_now_unix_ms: 11,
            ..Default::default()
        };
        s.committed_ingest_batch_keys.insert("batch".into());
        s.view_dependency_graph_revisions.insert("v".into(), 1);
        let first = records.stage(&kv, &s).await.unwrap();
        assert_eq!(first.len(), 20 + 2 * 40);
        let reader = Records::default();
        let old = reader.load(&kv, &first).await.unwrap();
        assert_eq!(old.ingest_catalog_epoch, 9);
        assert_eq!(old.partition_authority_now_unix_ms, 11);
        s.view_dependency_graph_revisions.insert("v".into(), 2);
        let second = records.stage(&kv, &s).await.unwrap();
        kv.reset_get_calls();
        let new = reader.load(&kv, &second).await.unwrap();
        assert_eq!(kv.get_calls(), 1);
        assert_eq!(new.view_dependency_graph_revisions["v"], 2);
        assert_eq!(old.view_dependency_graph_revisions["v"], 1);
        s.committed_ingest_batch_keys.clear();
        let third = records.stage(&kv, &s).await.unwrap();
        assert!(reader
            .load(&kv, &third)
            .await
            .unwrap()
            .committed_ingest_batch_keys
            .is_empty());
        let mut broken = first.clone();
        broken[20] ^= 1;
        assert!(reader.load(&kv, &broken).await.is_err());
        assert!(reader.load(&kv, &first[..first.len() - 1]).await.is_err());
        broken = first.clone();
        broken.extend(&first[20..60]);
        assert!(reader.load(&kv, &broken).await.is_err());
        assert!(reader
            .load(&kv, &first)
            .await
            .unwrap()
            .committed_ingest_batch_keys
            .contains("batch"));
        kv.close().await.unwrap();
    }
}
