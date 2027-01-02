//! Typed Arrow IPC envelope for persisted output deltas.
use super::*;

const COMPACT_DELTA_ROW_THRESHOLD: usize = 4_096;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct CompactDeltaBytes(Vec<u8>);

impl Serialize for CompactDeltaBytes {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for CompactDeltaBytes {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = CompactDeltaBytes;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("compact delta JSON bytes")
            }
            fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(CompactDeltaBytes(v.to_vec()))
            }
            fn visit_byte_buf<E: serde::de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(CompactDeltaBytes(v))
            }
        }
        deserializer.deserialize_byte_buf(Visitor)
    }
}

#[derive(Deserialize, Serialize)]
struct OutputDeltaArrowEnvelope {
    record: StandingRuntimeOutputDeltaRecord,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delta: Option<DeltaBatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delta_bytes: Option<CompactDeltaBytes>,
}

pub(super) fn encode(
    record: &StandingRuntimeOutputDeltaRecord,
    max_state_bytes: usize,
) -> Result<Vec<u8>, ApiError> {
    encode_with_delta(record, None, max_state_bytes)
}

pub(super) fn encode_with_delta(
    record: &StandingRuntimeOutputDeltaRecord,
    pre_parsed_delta: Option<&DeltaBatch>,
    max_state_bytes: usize,
) -> Result<Vec<u8>, ApiError> {
    let owned_delta;
    let delta: &DeltaBatch = match pre_parsed_delta {
        Some(delta) => delta,
        None => {
            owned_delta = serde_json::from_value(record.output_delta.clone())
                .map_err(|error| ApiError::bad_request(error.to_string()))?;
            &owned_delta
        }
    };
    let mut metadata = record.clone();
    metadata.output_delta = Value::Null;
    let envelope = if delta.records().len() > COMPACT_DELTA_ROW_THRESHOLD {
        let raw =
            serde_json::to_vec(delta).map_err(|error| ApiError::internal(error.to_string()))?;
        if raw.len() > max_state_bytes {
            return Err(ApiError::bad_request(
                "invalid Arrow runtime state: runtime_checkpoint_bytes",
            ));
        }
        OutputDeltaArrowEnvelope {
            record: metadata,
            delta: None,
            delta_bytes: Some(CompactDeltaBytes(raw)),
        }
    } else {
        OutputDeltaArrowEnvelope {
            record: metadata,
            delta: Some(delta.clone()),
            delta_bytes: None,
        }
    };
    let state = velorix_core::arrow_state::ArrowState::from_serializable_bounded(
        &envelope,
        max_state_bytes,
    )
    .map_err(ApiError::bad_request)?;
    let bytes = state.as_bytes().to_vec();
    Ok(bytes)
}

pub(super) fn decode(
    bytes: &[u8],
    max_state_bytes: usize,
) -> Result<StandingRuntimeOutputDeltaRecord, ApiError> {
    let state = velorix_core::arrow_state::ArrowState::from_ipc(bytes, max_state_bytes).map_err(
        |error| ApiError::bad_request(format!("invalid output delta Arrow body: {error}")),
    )?;
    let mut record = state
        .field::<StandingRuntimeOutputDeltaRecord>("record")
        .map_err(ApiError::bad_request)?
        .ok_or_else(|| ApiError::bad_request("invalid Arrow output delta envelope"))?;
    let inline_delta = state
        .field::<DeltaBatch>("delta")
        .map_err(ApiError::bad_request)?;
    let compact_delta = state
        .field::<CompactDeltaBytes>("delta_bytes")
        .map_err(ApiError::bad_request)?;
    let delta = match (inline_delta, compact_delta) {
        (Some(delta), None) => delta,
        (None, Some(raw)) => {
            if raw.0.len() > max_state_bytes {
                return Err(ApiError::bad_request(
                    "invalid Arrow runtime state: runtime_checkpoint_bytes",
                ));
            }
            serde_json::from_slice::<DeltaBatch>(&raw.0)
                .map_err(|error| ApiError::bad_request(error.to_string()))?
        }
        _ => {
            return Err(ApiError::bad_request("invalid Arrow output delta envelope"));
        }
    };
    if !record.output_delta.is_null() {
        return Err(ApiError::bad_request("invalid Arrow output delta envelope"));
    }
    record.output_delta =
        serde_json::to_value(delta).map_err(|error| ApiError::internal(error.to_string()))?;
    record.output_delta.sort_all_objects();
    if encode(&record, max_state_bytes)?.as_slice() != bytes {
        return Err(ApiError::bad_request(
            "output delta Arrow record is not canonically encoded",
        ));
    }
    Ok(record)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_delta_round_trips_and_rejects_corruption() {
        let delta = DeltaBatch::from_records([velorix_core::delta::DeltaRecord {
            key: velorix_core::delta::DeltaKey::from_json(json!("k")),
            value: velorix_core::delta::DeltaValue::from_json(json!("v")),
            weight: -2,
        }]);
        let mut output_delta = serde_json::to_value(&delta).unwrap();
        output_delta.sort_all_objects();
        let record = StandingRuntimeOutputDeltaRecord {
            schema_version: 1,
            record_kind: "standing_runtime_output_delta_v1".into(),
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            logical_epoch: 4,
            schema_fingerprint: "schema".into(),
            delta_content_hash: stable_bytes_hash(&serde_json::to_vec(&output_delta).unwrap()),
            delta_encoding: "velorix-arrow-ipc-zstd3-v1".into(),
            delta_row_count: 1,
            source_kind: "standing_runtime_epoch_output_delta".into(),
            output_delta,
            producer_commit: None,
            output_event_time_watermarks: Vec::new(),
        };
        let bytes = encode(&record, 1024 * 1024).unwrap();
        assert!(serde_json::from_slice::<Value>(&bytes).is_err());
        let restored = decode(&bytes, 1024 * 1024).unwrap();
        assert_eq!(restored.output_delta, record.output_delta);
        assert_eq!(restored.delta_content_hash, record.delta_content_hash);
        assert_eq!(encode(&restored, 1024 * 1024).unwrap(), bytes);
        let mut corrupt = bytes;
        corrupt.push(0);
        assert!(decode(&corrupt, 1024 * 1024).is_err());
    }

    #[test]
    fn parsed_output_delta_cache_hits_rejects_tamper_and_clears() {
        let delta = DeltaBatch::from_records([velorix_core::delta::DeltaRecord {
            key: velorix_core::delta::DeltaKey::from_json(json!("dev-1")),
            value: velorix_core::delta::DeltaValue::from_json(json!({"p": 42})),
            weight: 1,
        }]);
        let mut output_delta = serde_json::to_value(&delta).unwrap();
        output_delta.sort_all_objects();
        let record = StandingRuntimeOutputDeltaRecord {
            schema_version: 1,
            record_kind: "standing_runtime_output_delta_v1".into(),
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            logical_epoch: 7,
            schema_fingerprint: "schema".into(),
            delta_content_hash: stable_bytes_hash(&serde_json::to_vec(&output_delta).unwrap()),
            delta_encoding: "velorix-arrow-ipc-zstd3-v1".into(),
            delta_row_count: 1,
            source_kind: "standing_runtime_epoch_output_delta".into(),
            output_delta,
            producer_commit: None,
            output_event_time_watermarks: Vec::new(),
        };
        let bytes_via_json = encode(&record, 1024 * 1024).unwrap();
        let bytes_via_delta = encode_with_delta(&record, Some(&delta), 1024 * 1024).unwrap();
        assert_eq!(bytes_via_json, bytes_via_delta);

        let cache = ParsedOutputDeltaCache::default();
        let key = "v1/standing-runtime-output-deltas/tenant/program/view/epochs/7/delta.arrow";
        cache.insert(
            key.into(),
            &bytes_via_delta,
            Arc::new(record.clone()),
            Arc::new(delta.clone()),
        );
        let (hit_rec, hit_delta) = cache.get(key, &bytes_via_delta).expect("cache hit");
        assert_eq!(hit_rec.delta_content_hash, record.delta_content_hash);
        assert_eq!(hit_delta.records(), delta.records());
        assert_eq!(cache.stats(), (1, 0, 1));

        // Tampered bytes with the same key must miss cache and fail decode.
        let mut tampered = bytes_via_delta.clone();
        if let Some(last) = tampered.last_mut() {
            *last ^= 0xff;
        }
        assert!(cache.get(key, &tampered).is_none());
        assert!(decode(&tampered, 1024 * 1024).is_err());
        assert_eq!(cache.stats(), (1, 1, 1));

        // Clear forces a cold miss.
        cache.clear();
        assert!(cache.get(key, &bytes_via_delta).is_none());
        assert_eq!(cache.stats(), (1, 2, 0));
    }

    #[test]
    fn large_delta_uses_compact_bytes_and_round_trips() {
        let records = (0..5_000)
            .map(|i| velorix_core::delta::DeltaRecord {
                key: velorix_core::delta::DeltaKey::from_json(json!(format!("k-{i:05}"))),
                value: velorix_core::delta::DeltaValue::from_json(json!({"v": i})),
                weight: 1,
            })
            .collect::<Vec<_>>();
        let delta = DeltaBatch::from_records(records);
        let mut output_delta = serde_json::to_value(&delta).unwrap();
        output_delta.sort_all_objects();
        let record = StandingRuntimeOutputDeltaRecord {
            schema_version: 1,
            record_kind: "standing_runtime_output_delta_v1".into(),
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
            logical_epoch: 10,
            schema_fingerprint: "schema".into(),
            delta_content_hash: stable_bytes_hash(&serde_json::to_vec(&output_delta).unwrap()),
            delta_encoding: "velorix-arrow-ipc-zstd3-v1".into(),
            delta_row_count: 5_000,
            source_kind: "standing_runtime_epoch_output_delta".into(),
            output_delta,
            producer_commit: None,
            output_event_time_watermarks: Vec::new(),
        };
        let bytes = encode(&record, 2 * 1024 * 1024).unwrap();
        let state =
            velorix_core::arrow_state::ArrowState::from_ipc(&bytes, 2 * 1024 * 1024).unwrap();
        assert!(state.field::<DeltaBatch>("delta").unwrap().is_none());
        assert!(state
            .field::<CompactDeltaBytes>("delta_bytes")
            .unwrap()
            .is_some());
        let restored = decode(&bytes, 2 * 1024 * 1024).unwrap();
        assert_eq!(restored.output_delta, record.output_delta);
        assert_eq!(restored.delta_content_hash, record.delta_content_hash);
        assert_eq!(encode(&restored, 2 * 1024 * 1024).unwrap(), bytes);
        let mut corrupt = bytes;
        corrupt.push(0);
        assert!(decode(&corrupt, 2 * 1024 * 1024).is_err());
    }
}
