use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use arrow::{
    array::{Array, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use velorix_core::{
    relation::{
        ArrowPhysicalTypeV1, DataFusionRegistrationModeV1, DataFusionRegistrationV1,
        IncrementalAdapterBindingV1, IncrementalRelationBindingV1, RelationColumnV1,
        RelationOperationV1, RelationSemanticRoleV1, SchemaFingerprintV1, VelorixLogicalTypeV1,
        VelorixRelationCatalogV1, VelorixRelationSchemaV1, VelorixRelationSourceV1,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID, RELATION_SCHEMA_VERSION_V1,
    },
    standing_program::{
        BuiltinRuntimeIdentity, EpochIdempotencyKey, InputEventTimeWatermark, NativeCodePolicy,
        RelationInputBatch, RelationInputEncodingV1, StandingProgramIdentity,
        StandingProgramRuntime,
    },
    view_contract::{
        catalog_input_relation_schema, stable_bytes_hash, ColumnSchema, RelationSchema, SqlDataType,
    },
    view_plan::lower_supported_temporal_join_sql_to_logical_plan_with_options,
};
use velorix_runtime::materialized_view_runtime::{TemporalJoinRuntime, CRATE_NAME};

fn col(
    id: &str,
    logical: VelorixLogicalTypeV1,
    phys: ArrowPhysicalTypeV1,
    nullable: bool,
    ordinal: u32,
    role: RelationSemanticRoleV1,
) -> RelationColumnV1 {
    RelationColumnV1 {
        column_id: id.to_string(),
        name: id.to_string(),
        logical_type: logical,
        physical_arrow_type: phys,
        nullable,
        ordinal,
        semantic_role: role,
    }
}

fn catalog(id: &str, columns: Vec<RelationColumnV1>, et_col: &str) -> VelorixRelationCatalogV1 {
    let schema = VelorixRelationSchemaV1 {
        relation_id: id.to_string(),
        relation_name: id.to_string(),
        relation_version: "v1".to_string(),
        columns,
        primary_key_column_ids: Vec::new(), // non-PK join keys!
        weight_column_id: "delta".to_string(),
        allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
        event_time_column_id: Some(et_col.to_string()),
    };
    let fp = SchemaFingerprintV1::for_relation_schema(&schema).unwrap();
    VelorixRelationCatalogV1 {
        relation_source: VelorixRelationSourceV1::SourceRelation,
        schema_version: RELATION_SCHEMA_VERSION_V1,
        relation_schema: schema,
        schema_fingerprint: fp.clone(),
        datafusion_registration: DataFusionRegistrationV1 {
            name: id.to_string(),
            mode: DataFusionRegistrationModeV1::Table,
        },
        incremental_relation: IncrementalRelationBindingV1 {
            relation_id: id.to_string(),
            schema_fingerprint: fp,
        },
        incremental_adapter: IncrementalAdapterBindingV1 {
            adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.to_string(),
        },
    }
}

fn build_runtime(
    view_id: &str,
    sql: &str,
    left: VelorixRelationCatalogV1,
    right: VelorixRelationCatalogV1,
    output_cols: Vec<ColumnSchema>,
    correction_horizon_ns: Option<i64>,
) -> (
    TemporalJoinRuntime,
    VelorixRelationCatalogV1,
    VelorixRelationCatalogV1,
) {
    let pk: Vec<String> = output_cols.iter().map(|c| c.name.clone()).collect();
    let out_fp = stable_bytes_hash(format!("{view_id}:{pk:?}").as_bytes());
    let output_schema = RelationSchema {
        relation_id: view_id.to_string(),
        relation_name: view_id.to_string(),
        relation_version: "v1".to_string(),
        schema_fingerprint: out_fp.clone(),
        columns: output_cols,
        primary_key: pk,
    };
    let logical_plan = lower_supported_temporal_join_sql_to_logical_plan_with_options(
        sql,
        &[left.clone(), right.clone()],
        &output_schema,
        correction_horizon_ns,
        1_000_000,
        1_000_000,
    )
    .expect("temporal join plan should lower");
    let plan = match &logical_plan.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::TemporalJoin { plan } => {
            *plan.clone()
        }
        other => panic!("unexpected plan execution: {other:?}"),
    };
    let left_in = catalog_input_relation_schema(&left).unwrap();
    let right_in = catalog_input_relation_schema(&right).unwrap();
    let compat = if let Some(ph) = logical_plan.plan_hash.as_deref() {
        format!("temporal-test:{ph}")
    } else {
        "temporal-test".to_string()
    };
    let identity = StandingProgramIdentity {
        tenant_id: "default".to_string(),
        program_id: format!("prog-{view_id}"),
        view_ids: vec![view_id.to_string()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: format!("sha256:{}", "1".repeat(64)),
        output_schema_hash: format!("sha256:{}", "2".repeat(64)),
        planner_identity: "velorix-logical-view-planner@1".to_string(),
        builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
            name: CRATE_NAME.to_string(),
            version: "0.1.0".to_string(),
        }],
        runtime_capabilities: vec!["materialized-view-runtime-v1".to_string()],
        runtime_compatibility: compat,
        checkpoint_codec_identity: "velorix-standing-program-checkpoint-v1".to_string(),
        native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
    };
    let rt = TemporalJoinRuntime::new_with_logical_plan(
        identity,
        vec![left.clone(), right.clone()],
        vec![left_in, right_in],
        output_schema,
        sql.to_string(),
        plan,
        logical_plan,
    )
    .expect("TemporalJoinRuntime init");
    (rt, left, right)
}

fn tel_batch(
    cat: &VelorixRelationCatalogV1,
    seq: u64,
    rows: &[(&str, i64, i64, i64)],
) -> RelationInputBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("device_id", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("delta", DataType::Int64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let max_ts = rows.iter().map(|r| r.1).max().unwrap_or(0);
    let tel_wm = max_ts.max(120);
    RelationInputBatch {
        relation_id: cat.relation_schema.relation_id.clone(),
        relation_version: "v1".to_string(),
        schema_fingerprint: cat.schema_fingerprint.to_string(),
        stream_id: "tel-s1".to_string(),
        partition_id: 0,
        start_offset_inclusive: seq,
        end_offset_exclusive: seq + rows.len() as u64,
        event_time_watermark: Some(InputEventTimeWatermark {
            stream_id: "tel-s1".to_string(),
            partition_id: 0,
            event_time_column_id: "ts".to_string(),
            max_observed_event_time_ns: tel_wm,
            watermark_ns: tel_wm,
        }),
        encoding: RelationInputEncodingV1::SourceRelationV1,
        batches: vec![rb],
    }
}

fn tag_nullable_batch(
    cat: &VelorixRelationCatalogV1,
    seq: u64,
    wm_ns: i64,
    rows: &[(&str, i64, Option<i64>, &str, i64)],
) -> RelationInputBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("device_id", DataType::Utf8, false),
        Field::new("reg_ns", DataType::Int64, false),
        Field::new("unreg_ns", DataType::Int64, true),
        Field::new("pos", DataType::Utf8, false),
        Field::new("delta", DataType::Int64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.4).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    RelationInputBatch {
        relation_id: cat.relation_schema.relation_id.clone(),
        relation_version: "v1".to_string(),
        schema_fingerprint: cat.schema_fingerprint.to_string(),
        stream_id: "tag-s1".to_string(),
        partition_id: 0,
        start_offset_inclusive: seq,
        end_offset_exclusive: seq + rows.len() as u64,
        event_time_watermark: Some(InputEventTimeWatermark {
            stream_id: "tag-s1".to_string(),
            partition_id: 0,
            event_time_column_id: "reg_ns".to_string(),
            max_observed_event_time_ns: wm_ns,
            watermark_ns: wm_ns,
        }),
        encoding: RelationInputEncodingV1::SourceRelationV1,
        batches: vec![rb],
    }
}

fn tag_zero_batch(
    cat: &VelorixRelationCatalogV1,
    seq: u64,
    rows: &[(&str, i64, i64, &str, i64)],
) -> RelationInputBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("device_id", DataType::Utf8, false),
        Field::new("reg_ns", DataType::Int64, false),
        Field::new("unreg_ns", DataType::Int64, false),
        Field::new("pos", DataType::Utf8, false),
        Field::new("delta", DataType::Int64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.4).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let max_ts = rows.iter().map(|r| r.1).max().unwrap_or(0);
    RelationInputBatch {
        relation_id: cat.relation_schema.relation_id.clone(),
        relation_version: "v1".to_string(),
        schema_fingerprint: cat.schema_fingerprint.to_string(),
        stream_id: "tag-s1".to_string(),
        partition_id: 0,
        start_offset_inclusive: seq,
        end_offset_exclusive: seq + rows.len() as u64,
        event_time_watermark: Some(InputEventTimeWatermark {
            stream_id: "tag-s1".to_string(),
            partition_id: 0,
            event_time_column_id: "reg_ns".to_string(),
            max_observed_event_time_ns: max_ts,
            watermark_ns: max_ts,
        }),
        encoding: RelationInputEncodingV1::SourceRelationV1,
        batches: vec![rb],
    }
}

fn collect_rows(batch: &RecordBatch) -> BTreeMap<(String, i64, i64, String, i64), i64> {
    let mut map = BTreeMap::new();
    let dev = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let ts = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let seq = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let pos = batch
        .column(3)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let reg = batch
        .column(4)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    for i in 0..batch.num_rows() {
        let k = (
            dev.value(i).to_string(),
            ts.value(i),
            seq.value(i),
            pos.value(i).to_string(),
            reg.value(i),
        );
        *map.entry(k).or_insert(0) += 1;
    }
    map
}

fn base_left() -> VelorixRelationCatalogV1 {
    catalog(
        "telemetry",
        vec![
            col(
                "device_id",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                0,
                RelationSemanticRoleV1::Value,
            ),
            col(
                "ts",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                1,
                RelationSemanticRoleV1::EventTime,
            ),
            col(
                "seq",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                2,
                RelationSemanticRoleV1::Value,
            ),
            col(
                "delta",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                3,
                RelationSemanticRoleV1::Weight,
            ),
        ],
        "ts",
    )
}

fn base_out_cols() -> Vec<ColumnSchema> {
    vec![
        ColumnSchema {
            name: "device_id".into(),
            data_type: SqlDataType::Utf8,
            nullable: false,
        },
        ColumnSchema {
            name: "ts".into(),
            data_type: SqlDataType::Int64,
            nullable: false,
        },
        ColumnSchema {
            name: "seq".into(),
            data_type: SqlDataType::Int64,
            nullable: false,
        },
        ColumnSchema {
            name: "pos".into(),
            data_type: SqlDataType::Utf8,
            nullable: false,
        },
        ColumnSchema {
            name: "reg_ns".into(),
            data_type: SqlDataType::Int64,
            nullable: false,
        },
    ]
}

#[test]
fn temporal_join_valid_until_nullable_and_simultaneous_bilinear_deltas() {
    let sql = "SELECT l.device_id, l.ts, l.seq, r.pos, r.reg_ns \
        FROM telemetry l ASOF JOIN tag_hist r \
        MATCH_CONDITION (r.reg_ns <= l.ts) \
        ON l.device_id = r.device_id \
        WHERE r.device_id IS NOT NULL AND (r.unreg_ns IS NULL OR l.ts < r.unreg_ns)";
    let right = catalog(
        "tag_hist",
        vec![
            col(
                "device_id",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                0,
                RelationSemanticRoleV1::Value,
            ),
            col(
                "reg_ns",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                1,
                RelationSemanticRoleV1::EventTime,
            ),
            col(
                "unreg_ns",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                true,
                2,
                RelationSemanticRoleV1::Value,
            ),
            col(
                "pos",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                3,
                RelationSemanticRoleV1::Value,
            ),
            col(
                "delta",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                4,
                RelationSemanticRoleV1::Weight,
            ),
        ],
        "reg_ns",
    );
    let (mut rt, lcat, rcat) = build_runtime(
        "v_valid_null",
        sql,
        base_left(),
        right,
        base_out_cols(),
        None,
    );

    // Epoch 1: Simultaneous left + right insert, including an expired tag range [10, 50)
    let c1 = rt
        .apply_changes(
            1,
            EpochIdempotencyKey::new("e1").unwrap(),
            vec![
                tag_nullable_batch(
                    &rcat,
                    0,
                    100,
                    &[
                        ("d1", 10, Some(50), "p_old", 1),
                        ("d1", 100, None, "p_new", 1),
                    ],
                ),
                tel_batch(
                    &lcat,
                    0,
                    &[
                        ("d1", 20, 1, 1),  // matches p_old [10, 50)
                        ("d1", 50, 2, 1),  // expired! (50 >= 50) -> unmatched
                        ("d1", 80, 3, 1),  // expired! (80 >= 50) -> unmatched
                        ("d1", 120, 4, 1), // matches p_new [100, inf)
                    ],
                ),
            ],
        )
        .unwrap();
    let got1 = collect_rows(&c1.output_batches[0].batches[0]);
    let mut exp1 = BTreeMap::new();
    exp1.insert(("d1".into(), 20, 1, "p_old".into(), 10), 1);
    exp1.insert(("d1".into(), 120, 4, "p_new".into(), 100), 1);
    assert_eq!(got1, exp1);

    // Epoch 2: Retroactive tag insert at 70 (fills gap for ts=80) + simultaneous retract of seq=1
    let c2 = rt
        .apply_changes(
            2,
            EpochIdempotencyKey::new("e2").unwrap(),
            vec![
                tag_nullable_batch(&rcat, 2, 100, &[("d1", 70, Some(90), "p_retro", 1)]),
                tel_batch(&lcat, 4, &[("d1", 20, 1, -1)]),
            ],
        )
        .unwrap();
    let got2 = collect_rows(&c2.output_batches[0].batches[0]);
    let mut exp2 = BTreeMap::new();
    exp2.insert(("d1".into(), 80, 3, "p_retro".into(), 70), 1);
    exp2.insert(("d1".into(), 120, 4, "p_new".into(), 100), 1);
    assert_eq!(got2, exp2);

    // Epoch 3: Retract retroactive tag at 70 -> ts=80 becomes unmatched again
    let c3 = rt
        .apply_changes(
            3,
            EpochIdempotencyKey::new("e3").unwrap(),
            vec![tag_nullable_batch(
                &rcat,
                3,
                100,
                &[("d1", 70, Some(90), "p_retro", -1)],
            )],
        )
        .unwrap();
    let got3 = collect_rows(&c3.output_batches[0].batches[0]);
    let mut exp3 = BTreeMap::new();
    exp3.insert(("d1".into(), 120, 4, "p_new".into(), 100), 1);
    assert_eq!(got3, exp3);
}

#[test]
fn temporal_join_zero_unbounded_and_horizon_left_eviction_roundtrip() {
    let sql = "SELECT l.device_id, l.ts, l.seq, r.pos, r.reg_ns \
        FROM telemetry l ASOF JOIN tag_hist r \
        MATCH_CONDITION (r.reg_ns <= l.ts) \
        ON l.device_id = r.device_id \
        WHERE r.device_id IS NOT NULL AND (r.unreg_ns = 0 OR l.ts < r.unreg_ns)";
    let right = catalog(
        "tag_hist",
        vec![
            col(
                "device_id",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                0,
                RelationSemanticRoleV1::Value,
            ),
            col(
                "reg_ns",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                1,
                RelationSemanticRoleV1::EventTime,
            ),
            col(
                "unreg_ns",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                2,
                RelationSemanticRoleV1::Value,
            ),
            col(
                "pos",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                3,
                RelationSemanticRoleV1::Value,
            ),
            col(
                "delta",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                4,
                RelationSemanticRoleV1::Weight,
            ),
        ],
        "reg_ns",
    );
    let horizon = 100i64;
    let (mut rt, lcat, rcat) = build_runtime(
        "v_zero_horizon",
        sql,
        base_left(),
        right,
        base_out_cols(),
        Some(horizon),
    );

    rt.apply_changes(
        1,
        EpochIdempotencyKey::new("e1").unwrap(),
        vec![
            tag_zero_batch(
                &rcat,
                0,
                &[("d1", 10, 0, "p1", 1), ("d2", 10, 150, "p2", 1)],
            ),
            tel_batch(
                &lcat,
                0,
                &[("d1", 50, 1, 1), ("d1", 100, 2, 1), ("d2", 120, 3, 1)],
            ),
        ],
    )
    .unwrap();
    assert_eq!(rt.retained_left_row_count(), 3);

    // Advance watermark to 260 -> cutoff = 160 -> all 3 old left rows evicted, zero retractions!
    let c2 = rt
        .apply_changes(
            2,
            EpochIdempotencyKey::new("e2").unwrap(),
            vec![tel_batch(
                &lcat,
                3,
                &[
                    ("d1", 260, 4, 1),
                    ("d2", 260, 5, 1), // d2 expired at 150 -> unmatched
                ],
            )],
        )
        .unwrap();
    assert_eq!(rt.retained_left_row_count(), 2);
    let got2 = collect_rows(&c2.output_batches[0].batches[0]);
    assert_eq!(
        got2.len(),
        4,
        "evicted historical rows must remain published"
    );
    assert!(got2.contains_key(&("d1".into(), 50, 1, "p1".into(), 10)));
    assert!(got2.contains_key(&("d1".into(), 260, 4, "p1".into(), 10)));

    // Checkpoint & restore preserves horizon, counts, and published rows
    let cp = rt.checkpoint().unwrap();
    let restored = TemporalJoinRuntime::restore(cp).expect("restore should succeed");
    assert_eq!(restored.retained_left_row_count(), 2);
}

#[test]
fn temporal_join_incremental_50k_scale_benchmark() {
    let sql = "SELECT l.device_id, l.ts, l.seq, r.pos, r.reg_ns \
        FROM telemetry l ASOF JOIN tag_hist r \
        MATCH_CONDITION (r.reg_ns <= l.ts) \
        ON l.device_id = r.device_id \
        WHERE r.device_id IS NOT NULL";
    let right = catalog(
        "tag_hist",
        vec![
            col(
                "device_id",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                0,
                RelationSemanticRoleV1::Value,
            ),
            col(
                "reg_ns",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                1,
                RelationSemanticRoleV1::EventTime,
            ),
            col(
                "pos",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                2,
                RelationSemanticRoleV1::Value,
            ),
            col(
                "delta",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                3,
                RelationSemanticRoleV1::Weight,
            ),
        ],
        "reg_ns",
    );
    let (mut rt, lcat, rcat) = build_runtime(
        "v_scale_50k",
        sql,
        base_left(),
        right,
        base_out_cols(),
        Some(10_000),
    );

    let devices: Vec<String> = (0..1000).map(|i| format!("dev_{i:04}")).collect();
    let mut tag_rows = Vec::with_capacity(2000);
    for (i, d) in devices.iter().enumerate() {
        tag_rows.push((d.as_str(), 0i64, "p0", 1i64));
        if i % 5 == 0 {
            tag_rows.push((d.as_str(), 25_000i64, "p1", 1i64));
        }
    }
    let schema_r = Arc::new(Schema::new(vec![
        Field::new("device_id", DataType::Utf8, false),
        Field::new("reg_ns", DataType::Int64, false),
        Field::new("pos", DataType::Utf8, false),
        Field::new("delta", DataType::Int64, false),
    ]));
    let rb_r = RecordBatch::try_new(
        schema_r,
        vec![
            Arc::new(StringArray::from(
                tag_rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                tag_rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                tag_rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                tag_rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    rt.apply_changes(
        1,
        EpochIdempotencyKey::new("tags").unwrap(),
        vec![RelationInputBatch {
            relation_id: rcat.relation_schema.relation_id.clone(),
            relation_version: "v1".to_string(),
            schema_fingerprint: rcat.schema_fingerprint.to_string(),
            stream_id: "tag-s1".to_string(),
            partition_id: 0,
            start_offset_inclusive: 0,
            end_offset_exclusive: tag_rows.len() as u64,
            event_time_watermark: Some(InputEventTimeWatermark {
                stream_id: "tag-s1".to_string(),
                partition_id: 0,
                event_time_column_id: "reg_ns".to_string(),
                max_observed_event_time_ns: 25_000,
                watermark_ns: 25_000,
            }),
            encoding: RelationInputEncodingV1::SourceRelationV1,
            batches: vec![rb_r],
        }],
    )
    .unwrap();

    let total_batches = 50usize;
    let batch_size = 1000usize;
    let mut seq = 0u64;
    let t0 = Instant::now();
    for b in 0..total_batches {
        let mut owned: Vec<(String, i64, i64, i64)> = Vec::with_capacity(batch_size);
        for j in 0..batch_size {
            let idx = b * batch_size + j;
            owned.push((
                devices[idx % devices.len()].clone(),
                idx as i64,
                idx as i64,
                1,
            ));
        }
        let refs: Vec<(&str, i64, i64, i64)> = owned
            .iter()
            .map(|(d, t, s, w)| (d.as_str(), *t, *s, *w))
            .collect();
        rt.apply_changes_delta_only(
            (b + 2) as u64,
            EpochIdempotencyKey::new(format!("b{b}")).unwrap(),
            vec![tel_batch(&lcat, seq, &refs)],
        )
        .unwrap();
        seq += batch_size as u64;
    }
    let elapsed = t0.elapsed();
    let rows_per_s = (total_batches * batch_size) as f64 / elapsed.as_secs_f64();
    let cp_t0 = Instant::now();
    let cp = rt.checkpoint().unwrap();
    let cp_ms = cp_t0.elapsed().as_secs_f64() * 1000.0;
    let cp_bytes = cp.state_payload.as_ref().unwrap().payload.len();
    let rs_t0 = Instant::now();
    let restored = TemporalJoinRuntime::restore(cp).unwrap();
    let rs_ms = rs_t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(
        restored.retained_left_row_count(),
        rt.retained_left_row_count()
    );
    assert!(
        cp_bytes < 10 * 1024 * 1024,
        "expected ZSTD-compressed V3 ArrowState payload < 10 MiB, got {cp_bytes} bytes"
    );
    eprintln!(
        "temporal_join 50k columnar delta-only: elapsed={:.2}ms rows/s={:.0} retained_left={} cp_bytes={} cp_ms={:.2} restore_ms={:.2}",
        elapsed.as_secs_f64() * 1000.0,
        rows_per_s,
        rt.retained_left_row_count(),
        cp_bytes,
        cp_ms,
        rs_ms,
    );
    // Horizon is 10_000 with max ts=49_999 -> cutoff=39_999 -> only ~10_000 hot rows retained!
    assert!(
        rt.retained_left_row_count() <= 10_500,
        "expected bounded hot left state <= 10_500, got {}",
        rt.retained_left_row_count()
    );
}

#[test]
fn temporal_join_v3_malformed_payload_fails_fast_without_json_fallback() {
    struct RawBytes(Vec<u8>);
    impl serde::Serialize for RawBytes {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.serialize_bytes(&self.0)
        }
    }

    #[derive(serde::Serialize)]
    struct MalformedV3 {
        schema_version: u32,
        runtime_kind: &'static str,
        published_ipc: RawBytes,
        unknown_field: &'static str,
    }

    let sql = "SELECT l.device_id, l.ts, l.seq, r.pos, r.reg_ns \
        FROM telemetry l ASOF JOIN tag_hist r \
        MATCH_CONDITION (r.reg_ns <= l.ts) \
        ON l.device_id = r.device_id \
        WHERE r.device_id IS NOT NULL";
    let right = catalog(
        "tag_hist",
        vec![
            col(
                "device_id",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                0,
                RelationSemanticRoleV1::Value,
            ),
            col(
                "reg_ns",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                1,
                RelationSemanticRoleV1::EventTime,
            ),
            col(
                "pos",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                2,
                RelationSemanticRoleV1::Value,
            ),
            col(
                "delta",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                3,
                RelationSemanticRoleV1::Weight,
            ),
        ],
        "reg_ns",
    );
    let (rt, _, _) = build_runtime(
        "v_malformed_v3",
        sql,
        base_left(),
        right,
        base_out_cols(),
        None,
    );
    let mut cp = rt.checkpoint().unwrap();
    let malformed = MalformedV3 {
        schema_version: 3,
        runtime_kind: "temporal_join_v1",
        published_ipc: RawBytes(vec![0xAB; 4 * 1024 * 1024]),
        unknown_field: "trigger_deny_unknown_fields",
    };
    let payload = velorix_core::arrow_state::to_state(&malformed).unwrap();
    cp.state_root.content_hash = stable_bytes_hash(payload.as_bytes());
    cp.state_payload = Some(
        velorix_core::standing_program::RuntimeCheckpointStatePayload {
            codec_identity: cp.checkpoint_codec_identity.clone(),
            payload,
        },
    );

    let t0 = Instant::now();
    let err = match TemporalJoinRuntime::restore(cp) {
        Ok(_) => panic!("malformed V3 payload must fail"),
        Err(err) => err,
    };
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert!(
        matches!(
            err,
            velorix_core::standing_program::StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_checkpoint_payload",
            }
        ),
        "expected InvalidProgramIdentity(generic_checkpoint_payload), got {err:?}"
    );
    assert!(
        elapsed_ms < 500.0,
        "expected fast fail without serde_json::Value byte expansion, took {elapsed_ms:.2}ms"
    );
    eprintln!("malformed V3 fast-fail took {elapsed_ms:.2}ms: {err:?}");
}
