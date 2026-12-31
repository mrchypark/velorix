//! Disposable caches for immutable objects selected by fresh authoritative metadata.
//! Raw payloads are validated on read; decoded artifacts are admitted only after
//! canonical validation and rebound to fresh authority by their callers.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::{fs::File, future::Future, path::PathBuf};

use anyhow::{ensure, Context};
use foyer::{
    BlockEngineConfig, Cache, DeviceBuilder, FsDeviceBuilder, HybridCache, HybridCacheBuilder,
    HybridCachePolicy, PsyncIoEngineConfig, RecoverMode,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug)]
pub struct MaterializedReadCacheConfig {
    pub directory: PathBuf,
    pub memory_bytes: usize,
    pub disk_bytes: usize,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct MaterializedReadCacheKey {
    pub store_id: String,
    pub namespace: String,
    pub tenant_id: String,
    pub program_id: String,
    pub output_id: String,
    pub object_path: String,
    pub content_hash: String,
    pub codec: String,
    pub checkpoint_epoch: u64,
    pub root_hash: String,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
enum DecodedArtifactKey {
    OutputPage {
        source: MaterializedReadCacheKey,
        schema_fingerprint: String,
    },
    CheckpointRecord {
        source: MaterializedReadCacheKey,
        tenant_id: String,
        program_id: String,
        view_id: String,
        record_codec: String,
    },
}

// Checkpoint output schema is authenticated by the immutable source content
// hash. Keep it out of the lookup key so callers with a different schema
// commitment domain (published relation vs checkpoint identity) can still
// reuse the decoded artifact; any requested checkpoint-schema assertion is
// checked against the decoded record below.

impl DecodedArtifactKey {
    fn weight(&self) -> usize {
        match self {
            Self::OutputPage {
                source,
                schema_fingerprint,
            } => std::mem::size_of::<Self>()
                .saturating_add(source.weight())
                .saturating_add(schema_fingerprint.capacity()),
            Self::CheckpointRecord {
                source,
                tenant_id,
                program_id,
                view_id,
                record_codec,
            } => std::mem::size_of::<Self>()
                .saturating_add(source.weight())
                .saturating_add(tenant_id.capacity())
                .saturating_add(program_id.capacity())
                .saturating_add(view_id.capacity())
                .saturating_add(record_codec.capacity()),
        }
    }
}

enum DecodedArtifact {
    OutputPage(Arc<super::materialized_output_pages::DecodedOutputPage>),
    CheckpointRecord {
        record: Arc<super::StandingRuntimeCheckpointRecord>,
        heap_weight_bytes: usize,
        encoded_size: u64,
        manifest_hash: String,
    },
}

impl DecodedArtifact {
    fn weight(&self) -> usize {
        match self {
            Self::OutputPage(page) => page.cache_weight_bytes(),
            Self::CheckpointRecord {
                heap_weight_bytes, ..
            } => *heap_weight_bytes,
        }
    }
}

impl MaterializedReadCacheKey {
    fn weight(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.store_id.capacity()
            + self.namespace.capacity()
            + self.tenant_id.capacity()
            + self.program_id.capacity()
            + self.output_id.capacity()
            + self.object_path.capacity()
            + self.content_hash.capacity()
            + self.codec.capacity()
            + self.root_hash.capacity()
    }
}

impl MaterializedReadCacheConfig {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            self.memory_bytes > 0 && self.memory_bytes <= isize::MAX as usize,
            "materialized read cache memory capacity must be positive and fit addressable memory"
        );
        ensure!(
            self.disk_bytes >= 8 * 1024 * 1024
                && self.disk_bytes <= isize::MAX as usize
                && self.disk_bytes.is_multiple_of(4096),
            "materialized read cache disk capacity must be at least 8 MiB, addressable and 4 KiB aligned"
        );
        ensure!(
            !self.directory.as_os_str().is_empty(),
            "materialized read cache directory is empty"
        );
        Ok(())
    }
}

const MAX_WARM_META_ENTRIES: usize = 2048;
pub(crate) const MAX_WARM_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const WARM_RESPONSE_CODEC: &str = "warm-http-response-v1";

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct WarmResponseKey {
    pub(crate) view_id: String,
    pub(crate) output_id: Option<String>,
    pub(crate) query_policy_id: Option<String>,
    pub(crate) page_token: Option<String>,
    pub(crate) max_rows: Option<usize>,
    pub(crate) format: &'static str,
}

#[derive(Clone, Debug)]
pub(crate) struct WarmResponseMeta {
    pub(crate) watch_generation: u64,
    pub(crate) foyer_key: MaterializedReadCacheKey,
    pub(crate) content_type: &'static str,
    pub(crate) logical_epoch: Option<u64>,
    pub(crate) next_page_token: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct CachedBytes(bytes::Bytes);

impl serde::Serialize for CachedBytes {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.0.as_ref())
    }
}

impl<'de> serde::Deserialize<'de> for CachedBytes {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = CachedBytes;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("raw cached bytes")
            }
            fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(CachedBytes(bytes::Bytes::copy_from_slice(v)))
            }
            fn visit_byte_buf<E: serde::de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(CachedBytes(bytes::Bytes::from(v)))
            }
        }
        deserializer.deserialize_byte_buf(Visitor)
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct EpochWarmResponseKey {
    pub(crate) view_id: String,
    pub(crate) output_id: Option<String>,
    pub(crate) logical_epoch: u64,
    pub(crate) checkpoint_manifest_hash: String,
    pub(crate) query_policy_hash: String,
    pub(crate) sql: Option<String>,
    pub(crate) scope_sql: Option<String>,
    pub(crate) parameters_json: String,
    pub(crate) page_token: Option<String>,
    pub(crate) max_rows: Option<usize>,
    pub(crate) format: &'static str,
    pub(crate) apply_api_response_schema: bool,
}

impl EpochWarmResponseKey {
    fn weight(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(self.view_id.capacity())
            .saturating_add(self.output_id.as_ref().map_or(0, String::capacity))
            .saturating_add(self.checkpoint_manifest_hash.capacity())
            .saturating_add(self.query_policy_hash.capacity())
            .saturating_add(self.sql.as_ref().map_or(0, String::capacity))
            .saturating_add(self.scope_sql.as_ref().map_or(0, String::capacity))
            .saturating_add(self.parameters_json.capacity())
            .saturating_add(self.page_token.as_ref().map_or(0, String::capacity))
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CachedHttpResponse {
    pub(crate) content_type: &'static str,
    pub(crate) body: bytes::Bytes,
    pub(crate) logical_epoch: Option<u64>,
    pub(crate) next_page_token: Option<String>,
}

impl CachedHttpResponse {
    fn weight(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(self.body.len())
            .saturating_add(self.next_page_token.as_ref().map_or(0, String::capacity))
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct ValidatedSqlCacheKey {
    pub(crate) output: String,
    pub(crate) schema_fingerprint: String,
    pub(crate) scoped_sql: String,
    pub(crate) binds_hash: String,
    pub(crate) query_policy_hash: String,
}

impl ValidatedSqlCacheKey {
    fn weight(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(self.output.capacity())
            .saturating_add(self.schema_fingerprint.capacity())
            .saturating_add(self.scoped_sql.capacity())
            .saturating_add(self.binds_hash.capacity())
            .saturating_add(self.query_policy_hash.capacity())
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct DemandArtifactKeyCacheKey {
    pub(crate) relation_id: String,
    pub(crate) relation_version: String,
    pub(crate) schema_fingerprint: String,
    pub(crate) stream_id: String,
    pub(crate) partition_id: u32,
    pub(crate) object_key: String,
    pub(crate) object_digest: String,
    pub(crate) request_id: String,
    pub(crate) start_offset_inclusive: u64,
    pub(crate) end_offset_exclusive: u64,
}

impl DemandArtifactKeyCacheKey {
    fn weight(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(self.relation_id.capacity())
            .saturating_add(self.relation_version.capacity())
            .saturating_add(self.schema_fingerprint.capacity())
            .saturating_add(self.stream_id.capacity())
            .saturating_add(self.object_key.capacity())
            .saturating_add(self.object_digest.capacity())
            .saturating_add(self.request_id.capacity())
    }
}

type ScopeEligibleColumnsKey = (String, String, String);
type ScopeEligibleColumnsValue = Option<Arc<Vec<String>>>;
type ValidatedRegistrySnapshotKey = (String, String, u64, usize, u64);

pub struct MaterializedReadCache {
    cache: HybridCache<MaterializedReadCacheKey, CachedBytes>,
    decoded_artifacts: Option<Cache<DecodedArtifactKey, DecodedArtifact>>,
    decoded_output_page_capacity_bytes: usize,
    // Memory-only, checkpoint-pinned HTTP response cache covering both plain
    // and SQL-filtered/parameterized queries with zero disk L2 churn.
    epoch_warm_responses: Cache<EpochWarmResponseKey, CachedHttpResponse>,
    // Memory-only cache of SQL queries whose DataFusion logical plan & policy
    // checks already succeeded for a given schema fingerprint + policy hash.
    validated_sql: Cache<ValidatedSqlCacheKey, ()>,
    // Memory-only cache of decoded immutable StandingViewSpec values by spec_hash.
    decoded_view_specs: Cache<MaterializedReadCacheKey, Arc<super::StandingViewSpec>>,
    // Memory-only cache of demand source artifact keys to avoid re-hashing
    // every historical artifact on every query preflight.
    demand_artifact_keys: Cache<DemandArtifactKeyCacheKey, String>,
    // Memory-only cache of eligible scope columns keyed by (view_id, spec_hash, input_fingerprint).
    scope_eligible_columns: Cache<ScopeEligibleColumnsKey, ScopeEligibleColumnsValue>,
    // Memory-only cache of validated ActiveViewRegistrySnapshotV1 size-checks.
    validated_registry_snapshots: Cache<ValidatedRegistrySnapshotKey, ()>,
    // Push-invalidated warm HTTP response index backed by the same HybridCache
    // so response bodies spill directly to foyer disk L2 under WriteOnInsertion.
    watch_generation: AtomicU64,
    watch_active: AtomicBool,
    warm_meta: Mutex<HashMap<WarmResponseKey, WarmResponseMeta>>,
    #[cfg(test)]
    pub(crate) next_warm_lookup_delay_ms: AtomicU64,
    #[cfg(test)]
    pub(crate) epoch_warm_hits: AtomicU64,
    // Foyer owns a directory of writable blocks; concurrent processes cannot share it.
    _directory_lock: File,
}

impl MaterializedReadCache {
    pub const WORK_SUBDIR: &'static str = "foyer-v1";

    pub async fn open(config: MaterializedReadCacheConfig) -> anyhow::Result<Self> {
        config.validate()?;
        std::fs::create_dir_all(&config.directory)
            .context("create materialized read cache directory")?;
        // Operate inside a child subdirectory so root-owned emptyDir mount roots
        // never fail chmod(0700) under non-root container UIDs.
        let work_dir = config.directory.join(Self::WORK_SUBDIR);
        std::fs::create_dir_all(&work_dir)
            .context("create materialized read cache work subdirectory")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&work_dir, std::fs::Permissions::from_mode(0o700))?;
        }
        let directory_lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(work_dir.join(".velorix-cache.lock"))?;
        directory_lock
            .try_lock()
            .context("materialized read cache directory is already in use")?;
        let block_bytes = (config.disk_bytes / 4).min(16 * 1024 * 1024) / 4096 * 4096;
        let device = FsDeviceBuilder::new(&work_dir)
            .with_capacity(config.disk_bytes)
            .build()?;
        // Allocate 1/4 of RAM to decoded artifacts and 3/4 to HybridCache L1 so
        // WriteOnInsertion spills aggressively to foyer disk L2 under tight RAM.
        let decoded_page_memory = (config.memory_bytes / 4).max(1);
        let page_cache_memory = config.memory_bytes.saturating_sub(decoded_page_memory);
        let decoded_artifacts: Option<Cache<DecodedArtifactKey, DecodedArtifact>> =
            (decoded_page_memory > 0).then(|| {
                Cache::builder(decoded_page_memory)
                    .with_name("velorix-materialized-decoded-artifact")
                    .with_shards(4)
                    .with_weighter(|key: &DecodedArtifactKey, artifact: &DecodedArtifact| {
                        key.weight().saturating_add(artifact.weight())
                    })
                    .build()
            });
        let cache = HybridCacheBuilder::new()
            .with_name("velorix-materialized-read")
            .with_policy(HybridCachePolicy::WriteOnInsertion)
            .memory(page_cache_memory)
            .with_shards(4)
            .with_weighter(|key: &MaterializedReadCacheKey, bytes: &CachedBytes| {
                key.weight()
                    .saturating_add(std::mem::size_of::<CachedBytes>())
                    .saturating_add(bytes.0.len())
            })
            .storage()
            .with_io_engine_config(PsyncIoEngineConfig::new())
            .with_engine_config(
                BlockEngineConfig::new(device)
                    .with_block_size(block_bytes)
                    .with_buffer_pool_size(block_bytes)
                    .with_submit_queue_size_threshold(block_bytes)
                    .with_recover_concurrency(1),
            )
            .with_recover_mode(RecoverMode::Quiet)
            .build()
            .await?;
        let epoch_warm_memory = (config.memory_bytes / 8).max(64 * 1024);
        let epoch_warm_responses = Cache::builder(epoch_warm_memory)
            .with_name("velorix-epoch-warm-http")
            .with_shards(4)
            .with_weighter(|key: &EpochWarmResponseKey, value: &CachedHttpResponse| {
                key.weight().saturating_add(value.weight())
            })
            .build();
        let validated_sql = Cache::builder(1024 * 1024)
            .with_name("velorix-validated-sql")
            .with_shards(4)
            .with_weighter(|key: &ValidatedSqlCacheKey, _: &()| key.weight())
            .build();
        let decoded_view_specs = Cache::builder(4 * 1024 * 1024)
            .with_name("velorix-decoded-view-specs")
            .with_shards(4)
            .with_weighter(
                |key: &MaterializedReadCacheKey, _spec: &Arc<super::StandingViewSpec>| {
                    key.weight().saturating_add(4096)
                },
            )
            .build();
        let demand_artifact_keys = Cache::builder(2 * 1024 * 1024)
            .with_name("velorix-demand-artifact-keys")
            .with_shards(4)
            .with_weighter(|key: &DemandArtifactKeyCacheKey, value: &String| {
                key.weight().saturating_add(value.capacity())
            })
            .build();
        let scope_eligible_columns = Cache::builder(1024 * 1024)
            .with_name("velorix-scope-eligible-columns")
            .with_shards(4)
            .with_weighter(
                |key: &ScopeEligibleColumnsKey, value: &ScopeEligibleColumnsValue| {
                    key.0
                        .capacity()
                        .saturating_add(key.1.capacity())
                        .saturating_add(key.2.capacity())
                        .saturating_add(value.as_ref().map_or(0, |cols| cols.len() * 32))
                },
            )
            .build();
        let validated_registry_snapshots = Cache::builder(256 * 1024)
            .with_name("velorix-validated-registry-snapshots")
            .with_shards(4)
            .with_weighter(|key: &ValidatedRegistrySnapshotKey, _: &()| {
                std::mem::size_of::<ValidatedRegistrySnapshotKey>()
                    .saturating_add(key.0.capacity())
                    .saturating_add(key.1.capacity())
            })
            .build();
        Ok(Self {
            cache,
            decoded_artifacts,
            decoded_output_page_capacity_bytes: decoded_page_memory,
            epoch_warm_responses,
            validated_sql,
            decoded_view_specs,
            demand_artifact_keys,
            scope_eligible_columns,
            validated_registry_snapshots,
            watch_generation: AtomicU64::new(1),
            watch_active: AtomicBool::new(false),
            warm_meta: Mutex::new(HashMap::new()),
            #[cfg(test)]
            next_warm_lookup_delay_ms: AtomicU64::new(0),
            #[cfg(test)]
            epoch_warm_hits: AtomicU64::new(0),
            _directory_lock: directory_lock,
        })
    }

    /// Read only previously validated decoded source pages from bounded memory.
    pub(crate) fn decoded_output_page(
        &self,
        source: &MaterializedReadCacheKey,
        schema_fingerprint: &str,
    ) -> Option<Arc<super::materialized_output_pages::DecodedOutputPage>> {
        let key = DecodedArtifactKey::OutputPage {
            source: source.clone(),
            schema_fingerprint: schema_fingerprint.to_owned(),
        };
        self.decoded_artifacts
            .as_ref()?
            .get(&key)
            .and_then(|entry| match entry.value() {
                DecodedArtifact::OutputPage(page) => Some(Arc::clone(page)),
                DecodedArtifact::CheckpointRecord { .. } => None,
            })
    }

    /// Insert only after the source page hash, schema, and row bindings validate.
    pub(crate) fn cache_decoded_output_page(
        &self,
        source: &MaterializedReadCacheKey,
        schema_fingerprint: &str,
        page: Arc<super::materialized_output_pages::DecodedOutputPage>,
    ) {
        let Some(cache) = &self.decoded_artifacts else {
            return;
        };
        cache.insert(
            DecodedArtifactKey::OutputPage {
                source: source.clone(),
                schema_fingerprint: schema_fingerprint.to_owned(),
            },
            DecodedArtifact::OutputPage(page),
        );
    }

    pub(crate) fn decoded_output_page_capacity_bytes(&self) -> usize {
        self.decoded_output_page_capacity_bytes
    }

    #[cfg(test)]
    pub(crate) fn decoded_artifact_usage_bytes(&self) -> usize {
        self.decoded_artifacts
            .as_ref()
            .map_or(0, |cache| cache.usage())
    }

    pub(crate) fn decoded_output_page_weight_bytes(
        &self,
        source: &MaterializedReadCacheKey,
        schema_fingerprint: &str,
        page: &super::materialized_output_pages::DecodedOutputPage,
    ) -> usize {
        DecodedArtifactKey::OutputPage {
            source: source.clone(),
            schema_fingerprint: schema_fingerprint.to_owned(),
        }
        .weight()
        .saturating_add(page.cache_weight_bytes())
    }

    pub(crate) fn decoded_checkpoint_record(
        &self,
        source: &MaterializedReadCacheKey,
        tenant_id: &str,
        program_id: &str,
        view_id: &str,
        expected_output_schema_hash: Option<&str>,
        record_codec: &str,
    ) -> Option<(Arc<super::StandingRuntimeCheckpointRecord>, u64)> {
        self.decoded_checkpoint_record_with_manifest_hash(
            source,
            tenant_id,
            program_id,
            view_id,
            expected_output_schema_hash,
            record_codec,
        )
        .map(|(record, size, _)| (record, size))
    }

    pub(crate) fn decoded_checkpoint_record_with_manifest_hash(
        &self,
        source: &MaterializedReadCacheKey,
        tenant_id: &str,
        program_id: &str,
        view_id: &str,
        expected_output_schema_hash: Option<&str>,
        record_codec: &str,
    ) -> Option<(Arc<super::StandingRuntimeCheckpointRecord>, u64, String)> {
        let key = DecodedArtifactKey::CheckpointRecord {
            source: source.clone(),
            tenant_id: tenant_id.to_owned(),
            program_id: program_id.to_owned(),
            view_id: view_id.to_owned(),
            record_codec: record_codec.to_owned(),
        };
        let cache = self.decoded_artifacts.as_ref()?;
        let started = std::time::Instant::now();
        let result = cache.get(&key).and_then(|entry| match entry.value() {
            DecodedArtifact::CheckpointRecord {
                record,
                encoded_size,
                manifest_hash,
                ..
            } if expected_output_schema_hash.is_none_or(|expected| {
                record.checkpoint.identity.output_schema_hash == expected
            }) =>
            {
                Some((Arc::clone(record), *encoded_size, manifest_hash.clone()))
            }
            DecodedArtifact::OutputPage(_) => None,
            _ => None,
        });
        if std::env::var_os("VELORIX_DEMAND_QUERY_DIAGNOSTICS").is_some() {
            eprintln!(
                "demand_query_stage stage=decoded_checkpoint_cache_lookup elapsed_us={} hit={}",
                started.elapsed().as_micros(),
                usize::from(result.is_some()),
            );
        }
        result
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn cache_decoded_checkpoint_record(
        &self,
        source: &MaterializedReadCacheKey,
        tenant_id: &str,
        program_id: &str,
        view_id: &str,
        record_codec: &str,
        record: Arc<super::StandingRuntimeCheckpointRecord>,
        encoded_size: u64,
        manifest_hash: String,
    ) {
        let Some(cache) = &self.decoded_artifacts else {
            return;
        };
        let Some(decoded_size) =
            super::checkpoint_publication::checkpoint_record_heap_weight(&record)
        else {
            return;
        };
        let heap_weight_bytes = std::mem::size_of::<DecodedArtifact>()
            .saturating_add(std::mem::size_of_val(record.as_ref()))
            .saturating_add(decoded_size)
            .saturating_add(manifest_hash.capacity())
            .saturating_add(usize::try_from(encoded_size).unwrap_or(usize::MAX));
        cache.insert(
            DecodedArtifactKey::CheckpointRecord {
                source: source.clone(),
                tenant_id: tenant_id.to_owned(),
                program_id: program_id.to_owned(),
                view_id: view_id.to_owned(),
                record_codec: record_codec.to_owned(),
            },
            DecodedArtifact::CheckpointRecord {
                record,
                heap_weight_bytes,
                encoded_size,
                manifest_hash,
            },
        );
    }

    /// Invalid disk entries and cache I/O errors are misses, never authoritative errors.
    pub async fn get<E>(
        &self,
        key: &MaterializedReadCacheKey,
        validate: impl Fn(&[u8]) -> Result<(), E>,
    ) -> Option<Vec<u8>> {
        self.get_bytes(key, validate).await.map(|b| b.to_vec())
    }

    /// Zero-copy cache lookup returning a reference-counted [`bytes::Bytes`].
    pub async fn get_bytes<E>(
        &self,
        key: &MaterializedReadCacheKey,
        validate: impl Fn(&[u8]) -> Result<(), E>,
    ) -> Option<bytes::Bytes> {
        let started = std::time::Instant::now();
        let result = match self.cache.get(key).await {
            Ok(Some(entry)) if validate(entry.value().0.as_ref()).is_ok() => {
                Some(entry.value().0.clone())
            }
            Ok(None) => None,
            _ => {
                self.remove(key);
                None
            }
        };
        if std::env::var_os("VELORIX_DEMAND_QUERY_DIAGNOSTICS").is_some() {
            eprintln!(
                "demand_query_stage stage=materialized_read_cache_get elapsed_us={} hit={}",
                started.elapsed().as_micros(),
                usize::from(result.is_some()),
            );
        }
        result
    }

    /// Content hashes can be codec-specific; insertion must use the production validator.
    pub fn insert<E>(
        &self,
        key: MaterializedReadCacheKey,
        bytes: Vec<u8>,
        validate: impl Fn(&[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        validate(&bytes)?;
        self.decoded_view_specs.remove(&key);
        self.cache
            .insert(key, CachedBytes(bytes::Bytes::from(bytes)));
        Ok(())
    }

    /// Insert bytes that the caller has already durably validated or just written to S3.
    pub(crate) async fn insert_validated(
        &self,
        key: MaterializedReadCacheKey,
        bytes: impl Into<bytes::Bytes>,
    ) {
        self.decoded_view_specs.remove(&key);
        self.cache.insert(key, CachedBytes(bytes.into()));
    }

    pub(crate) fn get_epoch_warm_response(
        &self,
        key: &EpochWarmResponseKey,
    ) -> Option<CachedHttpResponse> {
        let entry = self.epoch_warm_responses.get(key)?;
        #[cfg(test)]
        self.epoch_warm_hits.fetch_add(1, Ordering::Relaxed);
        Some(entry.value().clone())
    }

    pub(crate) fn put_epoch_warm_response(
        &self,
        key: EpochWarmResponseKey,
        response: CachedHttpResponse,
    ) {
        if response.body.len() <= MAX_WARM_RESPONSE_BYTES {
            self.epoch_warm_responses.insert(key, response);
        }
    }

    pub(crate) fn set_watch_active(&self, active: bool) {
        let was_active = self.watch_active.swap(active, Ordering::AcqRel);
        if !active && was_active {
            self.bump_watch_generation();
        }
    }

    pub(crate) fn bump_watch_generation(&self) {
        self.watch_generation.fetch_add(1, Ordering::AcqRel);
        let evicted = self
            .warm_meta
            .lock()
            .map(|mut meta| meta.drain().map(|(_, v)| v.foyer_key).collect::<Vec<_>>())
            .unwrap_or_default();
        for foyer_key in evicted {
            self.cache.remove(&foyer_key);
        }
    }

    pub(crate) fn current_watch_generation(&self) -> Option<u64> {
        if !self.watch_active.load(Ordering::Acquire) {
            return None;
        }
        let gen = self.watch_generation.load(Ordering::Acquire);
        self.watch_active.load(Ordering::Acquire).then_some(gen)
    }

    pub(crate) async fn get_warm_response(
        &self,
        key: &WarmResponseKey,
    ) -> Option<(WarmResponseMeta, bytes::Bytes)> {
        let current = self.current_watch_generation()?;
        #[cfg(test)]
        {
            let delay = self.next_warm_lookup_delay_ms.swap(0, Ordering::Relaxed);
            if delay != 0 {
                std::thread::sleep(std::time::Duration::from_millis(delay));
            }
        }
        let meta = self.warm_meta.lock().ok()?.get(key).cloned()?;
        if meta.watch_generation != current {
            return None;
        }
        let bytes = match self.cache.get(&meta.foyer_key).await {
            Ok(Some(entry)) => entry.value().0.clone(),
            Ok(None) => return None,
            Err(_) => {
                self.remove(&meta.foyer_key);
                return None;
            }
        };
        if self.current_watch_generation() != Some(meta.watch_generation) {
            return None;
        }
        Some((meta, bytes))
    }

    pub(crate) fn contains_validated_sql(&self, key: &ValidatedSqlCacheKey) -> bool {
        self.validated_sql.get(key).is_some()
    }

    pub(crate) fn insert_validated_sql(&self, key: ValidatedSqlCacheKey) {
        self.validated_sql.insert(key, ());
    }

    pub(crate) fn decoded_view_spec(
        &self,
        key: &MaterializedReadCacheKey,
    ) -> Option<Arc<super::StandingViewSpec>> {
        self.decoded_view_specs
            .get(key)
            .map(|entry| Arc::clone(entry.value()))
    }

    pub(crate) fn insert_decoded_view_spec(
        &self,
        key: MaterializedReadCacheKey,
        spec: Arc<super::StandingViewSpec>,
    ) {
        self.decoded_view_specs.insert(key, spec);
    }

    pub(crate) fn demand_artifact_key(&self, key: &DemandArtifactKeyCacheKey) -> Option<String> {
        self.demand_artifact_keys
            .get(key)
            .map(|entry| entry.value().clone())
    }

    pub(crate) fn insert_demand_artifact_key(&self, key: DemandArtifactKeyCacheKey, value: String) {
        self.demand_artifact_keys.insert(key, value);
    }

    pub(crate) fn scope_eligible_columns(
        &self,
        key: &ScopeEligibleColumnsKey,
    ) -> Option<ScopeEligibleColumnsValue> {
        self.scope_eligible_columns
            .get(key)
            .map(|entry| entry.value().clone())
    }

    pub(crate) fn insert_scope_eligible_columns(
        &self,
        key: ScopeEligibleColumnsKey,
        value: ScopeEligibleColumnsValue,
    ) {
        self.scope_eligible_columns.insert(key, value);
    }

    pub(crate) fn is_validated_registry_snapshot(
        &self,
        key: &ValidatedRegistrySnapshotKey,
    ) -> bool {
        self.validated_registry_snapshots.get(key).is_some()
    }

    pub(crate) fn insert_validated_registry_snapshot(&self, key: ValidatedRegistrySnapshotKey) {
        self.validated_registry_snapshots.insert(key, ());
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn put_warm_response(
        &self,
        store_id: &str,
        namespace: &str,
        key: WarmResponseKey,
        generation: u64,
        content_type: &'static str,
        logical_epoch: Option<u64>,
        next_page_token: Option<String>,
        body: Vec<u8>,
    ) {
        if body.len() > MAX_WARM_RESPONSE_BYTES
            || self.current_watch_generation() != Some(generation)
        {
            return;
        }
        let content_hash = super::stable_bytes_hash(&body);
        let object_path = format!(
            "warm/{}/{}/{}/{}/{}",
            key.view_id,
            key.output_id.as_deref().unwrap_or("_"),
            key.page_token.as_deref().unwrap_or("_"),
            key.max_rows.map_or("_".to_string(), |v| v.to_string()),
            key.format
        );
        let foyer_key = MaterializedReadCacheKey {
            store_id: store_id.to_owned(),
            namespace: namespace.to_owned(),
            tenant_id: "_warm".into(),
            program_id: "_warm".into(),
            output_id: key.output_id.clone().unwrap_or_default(),
            object_path,
            content_hash,
            codec: WARM_RESPONSE_CODEC.into(),
            checkpoint_epoch: logical_epoch.unwrap_or(0),
            root_hash: generation.to_string(),
        };
        self.cache
            .insert(foyer_key.clone(), CachedBytes(bytes::Bytes::from(body)));
        if self.current_watch_generation() != Some(generation) {
            self.remove(&foyer_key);
            return;
        }
        if let Ok(mut meta) = self.warm_meta.lock() {
            if meta.len() >= MAX_WARM_META_ENTRIES {
                meta.clear();
            }
            meta.insert(
                key,
                WarmResponseMeta {
                    watch_generation: generation,
                    foyer_key,
                    content_type,
                    logical_epoch,
                    next_page_token,
                },
            );
        }
    }

    pub fn remove(&self, key: &MaterializedReadCacheKey) {
        // shortcut: Foyer may retain an in-flight write after remove; validate hits until strict deletion exists.
        self.decoded_view_specs.remove(key);
        self.cache.remove(key);
    }

    pub async fn read_through<E, F, Fut, V>(
        &self,
        key: MaterializedReadCacheKey,
        fetch: F,
        validate: V,
    ) -> Result<Vec<u8>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Vec<u8>, E>>,
        V: Fn(&[u8]) -> Result<(), E>,
    {
        if let Some(bytes) = self.get(&key, &validate).await {
            return Ok(bytes);
        }
        let bytes = fetch().await?;
        self.insert(key, bytes.clone(), validate)?;
        Ok(bytes)
    }

    /// Drop all Arc handles after closing before reopening the same directory.
    pub async fn close(&self) -> anyhow::Result<()> {
        self.cache
            .close()
            .await
            .context("close materialized read cache")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn config(dir: &std::path::Path) -> MaterializedReadCacheConfig {
        MaterializedReadCacheConfig {
            directory: dir.to_owned(),
            memory_bytes: 64 * 1024,
            disk_bytes: 8 * 1024 * 1024,
        }
    }

    fn key() -> MaterializedReadCacheKey {
        MaterializedReadCacheKey {
            store_id: "s3-a".into(),
            namespace: "ns".into(),
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            output_id: "output".into(),
            object_path: "immutable/page".into(),
            content_hash: "verified-hash".into(),
            codec: "verified-object-v1".into(),
            checkpoint_epoch: 7,
            root_hash: "root".into(),
        }
    }

    fn validate(bytes: &[u8]) -> Result<(), &'static str> {
        if bytes == b"verified payload" {
            Ok(())
        } else {
            Err("invalid payload hash/root")
        }
    }

    #[tokio::test]
    async fn memory_hit_and_key_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let cache = MaterializedReadCache::open(config(dir.path()))
            .await
            .unwrap();
        let fetches = AtomicUsize::new(0);
        for _ in 0..2 {
            let bytes = cache
                .read_through(
                    key(),
                    || async {
                        fetches.fetch_add(1, Ordering::Relaxed);
                        Ok(b"verified payload".to_vec())
                    },
                    validate,
                )
                .await
                .unwrap();
            assert_eq!(bytes, b"verified payload");
        }
        assert_eq!(fetches.load(Ordering::Relaxed), 1);
        assert!(cache.cache.memory().get(&key()).is_some());
        for field in 0..10 {
            let mut other = key();
            match field {
                0 => other.store_id.push('x'),
                1 => other.namespace.push('x'),
                2 => other.tenant_id.push('x'),
                3 => other.program_id.push('x'),
                4 => other.output_id.push('x'),
                5 => other.object_path.push('x'),
                6 => other.content_hash.push('x'),
                7 => other.checkpoint_epoch += 1,
                8 => other.codec.push('x'),
                _ => other.root_hash.push('x'),
            }
            assert!(cache.get(&other, validate).await.is_none(), "field {field}");
        }
        let total_limit = 64 * 1024;
        assert!(cache.cache.memory().usage() <= (total_limit * 3) / 4);
        assert!(cache.decoded_artifacts.as_ref().unwrap().usage() <= total_limit / 4);
        cache.close().await.unwrap();
    }

    #[tokio::test]
    async fn decoded_page_capacity_scales_with_configured_memory() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.memory_bytes = 128 * 1024 * 1024;
        let total_limit = cfg.memory_bytes;
        let cache = MaterializedReadCache::open(cfg).await.unwrap();

        assert_eq!(cache.decoded_output_page_capacity_bytes(), total_limit / 4);
        assert!(cache.decoded_output_page_capacity_bytes() > 16 * 1024 * 1024);
        let decoded_usage = cache.decoded_artifacts.as_ref().unwrap().usage();
        let raw_usage = cache.cache.memory().usage();
        assert!(decoded_usage <= total_limit / 4);
        assert!(raw_usage <= (total_limit * 3) / 4);
        assert!(decoded_usage.saturating_add(raw_usage) <= total_limit);
        cache.close().await.unwrap();
    }

    #[tokio::test]
    async fn disk_hit_after_close_reopen_and_remove() {
        let dir = tempfile::tempdir().unwrap();
        let cache = MaterializedReadCache::open(config(dir.path()))
            .await
            .unwrap();
        cache
            .insert(key(), b"verified payload".to_vec(), validate)
            .unwrap();
        cache.close().await.unwrap();
        drop(cache);
        let cache = MaterializedReadCache::open(config(dir.path()))
            .await
            .unwrap();
        assert!(cache.cache.memory().get(&key()).is_none());
        assert_eq!(
            cache.get(&key(), validate).await.unwrap(),
            b"verified payload"
        );
        cache.remove(&key());
        assert!(cache.get(&key(), validate).await.is_none());
        cache.close().await.unwrap();
    }

    #[tokio::test]
    async fn byte_weighted_memory_evicts() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        let limit = cfg.memory_bytes;
        let cache = MaterializedReadCache::open(cfg).await.unwrap();
        for epoch in 0..512 {
            let mut k = key();
            k.checkpoint_epoch = epoch;
            cache
                .insert(k, vec![42; 1024], |_| Ok::<_, ()>(()))
                .unwrap();
        }
        assert!(cache.cache.memory().usage() <= limit);
        let present = (0..512)
            .filter(|epoch| {
                let mut k = key();
                k.checkpoint_epoch = *epoch;
                cache.cache.memory().get(&k).is_some()
            })
            .count();
        assert!(present > 0 && present < 512);
        cache.close().await.unwrap();
    }

    #[tokio::test]
    async fn corrupt_disk_payload_is_miss_and_source_is_validated() {
        let dir = tempfile::tempdir().unwrap();
        let cache = MaterializedReadCache::open(config(dir.path()))
            .await
            .unwrap();
        // Bypass only the helper to simulate a bad disk payload with a valid Foyer checksum.
        cache.cache.insert(
            key(),
            CachedBytes(bytes::Bytes::from_static(b"corrupt payload")),
        );
        cache.close().await.unwrap();
        drop(cache);
        let cache = MaterializedReadCache::open(config(dir.path()))
            .await
            .unwrap();
        assert!(cache.get(&key(), validate).await.is_none());
        let bytes = cache
            .read_through(
                key(),
                || async { Ok(b"verified payload".to_vec()) },
                validate,
            )
            .await
            .unwrap();
        assert_eq!(bytes, b"verified payload");
        let mut source_key = key();
        source_key.object_path.push_str("/invalid-source");
        assert_eq!(
            cache
                .read_through(
                    source_key.clone(),
                    || async { Ok(b"corrupt source".to_vec()) },
                    validate
                )
                .await
                .unwrap_err(),
            "invalid payload hash/root"
        );
        assert!(cache.get(&source_key, validate).await.is_none());
        cache.close().await.unwrap();
    }

    #[tokio::test]
    async fn cache_directory_has_one_writer() {
        let dir = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let cache = MaterializedReadCache::open(config(dir.path()))
            .await
            .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            // Parent mount root stays untouched while the child work dir is locked to 0700.
            assert_eq!(
                std::fs::metadata(dir.path()).unwrap().permissions().mode() & 0o777,
                0o755
            );
            assert_eq!(
                std::fs::metadata(dir.path().join(MaterializedReadCache::WORK_SUBDIR))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
        }
        assert!(MaterializedReadCache::open(config(dir.path()))
            .await
            .is_err());
        cache.close().await.unwrap();
        drop(cache);
        let reopened = MaterializedReadCache::open(config(dir.path()))
            .await
            .unwrap();
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn insert_validated_serves_read_through_without_fetch() {
        let dir = tempfile::tempdir().unwrap();
        let cache = MaterializedReadCache::open(config(dir.path()))
            .await
            .unwrap();
        cache
            .insert_validated(key(), b"verified payload".to_vec())
            .await;
        let fetches = AtomicUsize::new(0);
        let bytes = cache
            .read_through(
                key(),
                || async {
                    fetches.fetch_add(1, Ordering::Relaxed);
                    Ok(b"should not fetch".to_vec())
                },
                validate,
            )
            .await
            .unwrap();
        assert_eq!(bytes, b"verified payload");
        assert_eq!(fetches.load(Ordering::Relaxed), 0);
        cache.close().await.unwrap();
    }

    #[test]
    fn rejects_invalid_capacity_before_opening_directory() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(&dir.path().join("not-created"));
        cfg.memory_bytes = 0;
        assert!(cfg.validate().is_err());
        cfg.memory_bytes = 64 * 1024;
        cfg.disk_bytes = 1024;
        assert!(cfg.validate().is_err());
        cfg.disk_bytes = 8 * 1024 * 1024 + 1;
        assert!(cfg.validate().is_err());
        cfg.disk_bytes = 8 * 1024 * 1024;
        assert!(cfg.validate().is_ok());
        assert!(!cfg.directory.exists());
    }

    #[tokio::test]
    async fn warm_response_requires_active_watch_and_invalidates_immediately() {
        let dir = tempfile::tempdir().unwrap();
        let cache = MaterializedReadCache::open(config(dir.path()))
            .await
            .unwrap();
        let warm_key = WarmResponseKey {
            view_id: "v_real_5m".into(),
            output_id: None,
            query_policy_id: None,
            page_token: None,
            max_rows: Some(100),
            format: "json",
        };
        assert!(cache.current_watch_generation().is_none());
        cache.put_warm_response(
            "s3-a",
            "ns",
            warm_key.clone(),
            1,
            "application/json",
            Some(5),
            None,
            b"{\"rows\":[]}".to_vec(),
        );
        assert!(cache.get_warm_response(&warm_key).await.is_none());

        cache.set_watch_active(true);
        let gen1 = cache.current_watch_generation().expect("watch active");
        cache.put_warm_response(
            "s3-a",
            "ns",
            warm_key.clone(),
            gen1,
            "application/json",
            Some(5),
            None,
            b"{\"rows\":[{\"a\":1}]}".to_vec(),
        );
        let (meta, body) = cache.get_warm_response(&warm_key).await.expect("warm hit");
        assert_eq!(meta.watch_generation, gen1);
        assert_eq!(meta.logical_epoch, Some(5));
        assert_eq!(meta.content_type, "application/json");
        assert_eq!(body.as_ref(), b"{\"rows\":[{\"a\":1}]}");

        // Bump generation (root change push): immediate miss and stale put ignored.
        cache.bump_watch_generation();
        assert!(cache.get_warm_response(&warm_key).await.is_none());
        cache.put_warm_response(
            "s3-a",
            "ns",
            warm_key.clone(),
            gen1,
            "application/json",
            Some(6),
            None,
            b"stale".to_vec(),
        );
        assert!(cache.get_warm_response(&warm_key).await.is_none());

        let gen2 = cache.current_watch_generation().expect("watch active");
        assert!(gen2 > gen1);
        cache.put_warm_response(
            "s3-a",
            "ns",
            warm_key.clone(),
            gen2,
            "application/json",
            Some(7),
            None,
            b"{\"rows\":[{\"a\":2}]}".to_vec(),
        );
        assert!(cache.get_warm_response(&warm_key).await.is_some());

        // Disconnect clears metadata and disables serving.
        cache.set_watch_active(false);
        assert!(cache.current_watch_generation().is_none());
        assert!(cache.get_warm_response(&warm_key).await.is_none());
        cache.close().await.unwrap();
    }
}
