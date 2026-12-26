use std::{hint::black_box, sync::Arc, time::Instant};

use arrow::{
    array::Int64Array,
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
        BuiltinRuntimeIdentity, EpochIdempotencyKey, NativeCodePolicy, RelationInputBatch,
        RelationInputEncodingV1, ScopedViewId, SnapshotPageRequest, StandingProgramIdentity,
    },
    view_contract::{
        catalog_input_relation_schema, stable_bytes_hash, ColumnSchema, RelationSchema, SqlDataType,
    },
};
use velorix_runtime::materialized_view_runtime::{
    create_standing_runtime_with_sql_and_catalogs, CRATE_NAME,
};

fn measurements_catalog() -> VelorixRelationCatalogV1 {
    let relation_schema = VelorixRelationSchemaV1 {
        relation_id: "measurements".to_owned(),
        relation_name: "measurements".to_owned(),
        relation_version: "v1".to_owned(),
        columns: vec![
            RelationColumnV1 {
                column_id: "id".to_owned(),
                name: "id".to_owned(),
                logical_type: VelorixLogicalTypeV1::Int64,
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: false,
                ordinal: 0,
                semantic_role: RelationSemanticRoleV1::PrimaryKey,
            },
            RelationColumnV1 {
                column_id: "amount".to_owned(),
                name: "amount".to_owned(),
                logical_type: VelorixLogicalTypeV1::Int64,
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: false,
                ordinal: 1,
                semantic_role: RelationSemanticRoleV1::Value,
            },
            RelationColumnV1 {
                column_id: "velorix_weight".to_owned(),
                name: "velorix_weight".to_owned(),
                logical_type: VelorixLogicalTypeV1::Int64,
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: false,
                ordinal: 2,
                semantic_role: RelationSemanticRoleV1::Weight,
            },
        ],
        primary_key_column_ids: vec!["id".to_owned()],
        weight_column_id: "velorix_weight".to_owned(),
        allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
        event_time_column_id: None,
    };
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&relation_schema).unwrap();
    VelorixRelationCatalogV1 {
        relation_source: VelorixRelationSourceV1::SourceRelation,
        schema_version: RELATION_SCHEMA_VERSION_V1,
        relation_schema,
        schema_fingerprint: schema_fingerprint.clone(),
        datafusion_registration: DataFusionRegistrationV1 {
            name: "measurements".to_owned(),
            mode: DataFusionRegistrationModeV1::Table,
        },
        incremental_relation: IncrementalRelationBindingV1 {
            relation_id: "measurements".to_owned(),
            schema_fingerprint,
        },
        incremental_adapter: IncrementalAdapterBindingV1 {
            adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.to_owned(),
        },
    }
}

fn input_batch(
    catalog: &VelorixRelationCatalogV1,
    start_offset: u64,
    rows: &[(i64, i64, i64)],
) -> RelationInputBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("velorix_weight", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    RelationInputBatch {
        encoding: RelationInputEncodingV1::SourceRelationV1,
        relation_id: catalog.relation_schema.relation_id.clone(),
        relation_version: catalog.relation_schema.relation_version.clone(),
        stream_id: "measurements-bench".to_owned(),
        partition_id: 0,
        schema_fingerprint: catalog.schema_fingerprint.to_string(),
        start_offset_inclusive: start_offset,
        end_offset_exclusive: start_offset + rows.len() as u64,
        event_time_watermark: None,
        batches: vec![batch],
    }
}

fn main() {
    let sql = "SELECT id, amount FROM measurements ORDER BY amount DESC, id ASC LIMIT 20 OFFSET 10";
    let source = measurements_catalog();
    let input_schema = catalog_input_relation_schema(&source).unwrap();
    let output_schema = RelationSchema {
        relation_id: "ranked_view".to_owned(),
        relation_name: "ranked_view".to_owned(),
        relation_version: "v1".to_owned(),
        schema_fingerprint: stable_bytes_hash(b"ranked_view_v1"),
        columns: vec![
            ColumnSchema {
                name: "id".to_owned(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "amount".to_owned(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: Vec::new(),
    };
    let identity = StandingProgramIdentity {
        tenant_id: "bench".to_owned(),
        program_id: "ranked_map_updates".to_owned(),
        view_ids: vec!["ranked_view".to_owned()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: source.schema_fingerprint.to_string(),
        output_schema_hash: stable_bytes_hash(
            &serde_json::to_vec(std::slice::from_ref(&output_schema)).unwrap(),
        ),
        planner_identity: "velorix-logical-view-planner@1".to_owned(),
        builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
            name: CRATE_NAME.to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
        }],
        runtime_capabilities: vec!["materialized-view-runtime-v1".to_owned()],
        runtime_compatibility: "velorix-materialized-view-runtime-v1".to_owned(),
        checkpoint_codec_identity: "velorix-materialized-view-state-v1".to_owned(),
        native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
    };
    let view_id = ScopedViewId {
        tenant_id: "bench".to_owned(),
        program_id: "ranked_map_updates".to_owned(),
        view_id: "ranked_view".to_owned(),
    };

    for n in [1_000i64, 10_000] {
        let mut runtime = create_standing_runtime_with_sql_and_catalogs(
            &identity,
            std::slice::from_ref(&source),
            sql,
            std::slice::from_ref(&input_schema),
            std::slice::from_ref(&output_schema),
        )
        .unwrap();
        let seed: Vec<(i64, i64, i64)> = (0..n).map(|id| (id, (id * 137) % 997, 1)).collect();
        let start = Instant::now();
        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("initial").unwrap(),
                vec![input_batch(&source, 0, &seed)],
            )
            .unwrap();
        let initial = start.elapsed();
        println!("rank_seed n={n} initial_us={}", initial.as_micros());

        let mut total_apply_ns = 0u128;
        let mut total_page_ns = 0u128;
        let mut total_ckpt_ns = 0u128;
        let rounds = 100i64;
        for i in 0..rounds {
            let id = n + i;
            let amount = if i % 2 == 0 { id + 1000 } else { -id };
            let start = Instant::now();
            runtime
                .apply_changes(
                    i as u64 + 2,
                    EpochIdempotencyKey::new(format!("update-{i}")).unwrap(),
                    vec![input_batch(&source, id as u64, &[(id, amount, 1)])],
                )
                .unwrap();
            total_apply_ns += start.elapsed().as_nanos();

            let start = Instant::now();
            let page = runtime
                .materialized_view_page(
                    view_id.clone(),
                    SnapshotPageRequest {
                        max_rows: Some(20),
                        page_token: None,
                        committed_epoch: None,
                    },
                )
                .unwrap();
            black_box(page);
            total_page_ns += start.elapsed().as_nanos();

            let start = Instant::now();
            black_box(runtime.checkpoint().unwrap());
            total_ckpt_ns += start.elapsed().as_nanos();
        }
        println!(
            "rank_summary n={n} rounds={rounds} avg_apply_us={:.1} avg_page_us={:.1} avg_ckpt_us={:.1}",
            total_apply_ns as f64 / rounds as f64 / 1_000.0,
            total_page_ns as f64 / rounds as f64 / 1_000.0,
            total_ckpt_ns as f64 / rounds as f64 / 1_000.0,
        );
    }
}
