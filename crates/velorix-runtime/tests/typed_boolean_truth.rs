use std::sync::Arc;

use arrow::{
    array::{Array, BooleanArray, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use datafusion::{datasource::MemTable, prelude::SessionContext};
use velorix_core::{
    relation::*,
    standing_program::{
        BuiltinRuntimeIdentity, EpochIdempotencyKey, NativeCodePolicy, RelationInputBatch,
        RelationInputEncodingV1, ScopedViewId, SnapshotPageRequest, StandingProgramIdentity,
    },
    view_contract::{
        catalog_from_published_relation_binding, catalog_input_relation_schema,
        published_relation_binding_v1, stable_bytes_hash, ColumnSchema, PublishedRelationBindingV1,
        RelationSchema, SqlDataType, PUBLISHED_DELTA_WEIGHT_FIELD_V1,
    },
    view_plan::lower_supported_sql_to_logical_plan,
};
use velorix_runtime::materialized_view_runtime::{
    create_standing_runtime_with_logical_plan_and_catalogs, restore_standing_runtime, CRATE_NAME,
};

const SQL: &str = "SELECT source_value IS TRUE AS is_true, source_value IS FALSE AS is_false, source_value IS NOT TRUE AS is_not_true, source_value IS NOT FALSE AS is_not_false, source_value IS UNKNOWN AS is_unknown, source_value IS NOT UNKNOWN AS is_not_unknown FROM truth_input";

fn catalog() -> VelorixRelationCatalogV1 {
    let relation_schema = VelorixRelationSchemaV1 {
        relation_id: "truth_input".into(),
        relation_name: "truth_input".into(),
        relation_version: "v1".into(),
        columns: vec![
            RelationColumnV1 {
                column_id: "id".into(),
                name: "id".into(),
                logical_type: VelorixLogicalTypeV1::Utf8,
                physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                nullable: false,
                ordinal: 0,
                semantic_role: RelationSemanticRoleV1::PrimaryKey,
            },
            RelationColumnV1 {
                column_id: "source_value".into(),
                name: "source_value".into(),
                logical_type: VelorixLogicalTypeV1::Bool,
                physical_arrow_type: ArrowPhysicalTypeV1::Boolean,
                nullable: true,
                ordinal: 1,
                semantic_role: RelationSemanticRoleV1::Value,
            },
            RelationColumnV1 {
                column_id: "delta".into(),
                name: "delta".into(),
                logical_type: VelorixLogicalTypeV1::Int64,
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: false,
                ordinal: 2,
                semantic_role: RelationSemanticRoleV1::Weight,
            },
        ],
        primary_key_column_ids: vec!["id".into()],
        weight_column_id: "delta".into(),
        allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
        event_time_column_id: None,
    };
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&relation_schema).unwrap();
    VelorixRelationCatalogV1 {
        schema_version: RELATION_SCHEMA_VERSION_V1,
        relation_schema,
        schema_fingerprint: schema_fingerprint.clone(),
        relation_source: VelorixRelationSourceV1::SourceRelation,
        datafusion_registration: DataFusionRegistrationV1 {
            name: "truth_input".into(),
            mode: DataFusionRegistrationModeV1::Table,
        },
        incremental_relation: IncrementalRelationBindingV1 {
            relation_id: "truth_input".into(),
            schema_fingerprint,
        },
        incremental_adapter: IncrementalAdapterBindingV1 {
            adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        },
    }
}

fn input_batch(rows: &[(&str, Option<bool>, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("source_value", DataType::Boolean, true),
            Field::new(PUBLISHED_DELTA_WEIGHT_FIELD_V1, DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))) as _,
            Arc::new(BooleanArray::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )) as _,
            Arc::new(arrow::array::Int64Array::from_iter_values(
                rows.iter().map(|row| row.2),
            )) as _,
        ],
    )
    .unwrap()
}

fn input(
    binding: &PublishedRelationBindingV1,
    start: u64,
    end: u64,
    batch: RecordBatch,
) -> RelationInputBatch {
    RelationInputBatch {
        encoding: RelationInputEncodingV1::PublishedRelationDeltaV1 {
            delta_codec_identity: binding.delta_codec_identity.clone(),
            output_schema_hash: binding.output_schema_hash.clone(),
            weight_field_name: PUBLISHED_DELTA_WEIGHT_FIELD_V1.into(),
            weight_field_index: 2,
        },
        relation_id: binding.relation.relation_id.clone(),
        relation_version: binding.relation.relation_version.clone(),
        stream_id: binding.output_stream_id.clone(),
        partition_id: 0,
        schema_fingerprint: binding.relation.schema_fingerprint.clone(),
        start_offset_inclusive: start,
        end_offset_exclusive: end,
        event_time_watermark: None,
        batches: vec![batch],
    }
}

fn standing_identity() -> StandingProgramIdentity {
    StandingProgramIdentity {
        tenant_id: "tenant".into(),
        program_id: "boolean-truth".into(),
        view_ids: vec!["view".into()],
        sql_hash: stable_bytes_hash(SQL.as_bytes()),
        input_catalog_hash: format!("sha256:{}", "1".repeat(64)),
        output_schema_hash: format!("sha256:{}", "2".repeat(64)),
        planner_identity: "velorix-logical-view-planner@1".into(),
        builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
            name: CRATE_NAME.into(),
            version: "0.1.0".into(),
        }],
        runtime_capabilities: vec!["materialized-view-runtime-v1".into()],
        runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
        checkpoint_codec_identity: "velorix-standing-program-checkpoint-v1".into(),
        native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
    }
}

fn output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "view".into(),
        relation_name: "truth_output".into(),
        relation_version: "v1".into(),
        schema_fingerprint: format!("sha256:{}", "2".repeat(64)),
        columns: [
            "is_true",
            "is_false",
            "is_not_true",
            "is_not_false",
            "is_unknown",
            "is_not_unknown",
        ]
        .into_iter()
        .map(|name| ColumnSchema {
            name: name.into(),
            data_type: SqlDataType::Bool,
            nullable: false,
        })
        .collect(),
        primary_key: vec![],
    }
}

async fn assert_runtime_matches_oracle(
    runtime: &dyn velorix_core::standing_program::StandingProgramRuntime,
    source_rows: &[(&str, Option<bool>)],
) {
    let page = runtime
        .materialized_view_page(
            ScopedViewId {
                tenant_id: "tenant".into(),
                program_id: "boolean-truth".into(),
                view_id: "view".into(),
            },
            SnapshotPageRequest::default(),
        )
        .unwrap();
    let actual = &page.batches;
    let schema = actual[0].schema();
    assert_eq!(schema.fields().len(), 6);
    for (field, name) in schema.fields().iter().zip([
        "is_true",
        "is_false",
        "is_not_true",
        "is_not_false",
        "is_unknown",
        "is_not_unknown",
    ]) {
        assert_eq!(field.name(), name);
        assert_eq!(field.data_type(), &DataType::Boolean);
        assert!(!field.is_nullable());
    }

    let source = input_batch(
        &source_rows
            .iter()
            .map(|(id, value)| (*id, *value, 1))
            .collect::<Vec<_>>(),
    );
    let oracle = SessionContext::new();
    oracle
        .register_table(
            "truth_input",
            Arc::new(MemTable::try_new(source.schema(), vec![vec![source]]).unwrap()),
        )
        .unwrap();
    let expected = oracle.sql(SQL).await.unwrap().collect().await.unwrap();
    assert_eq!(truth_rows(actual), truth_rows(&expected));
    assert_eq!(
        truth_rows(actual),
        truth_rows(&[RecordBatch::try_new(
            Arc::new(Schema::new(
                [
                    "is_true",
                    "is_false",
                    "is_not_true",
                    "is_not_false",
                    "is_unknown",
                    "is_not_unknown",
                ]
                .into_iter()
                .map(|name| Field::new(name, DataType::Boolean, false))
                .collect::<Vec<_>>(),
            )),
            (0..6)
                .map(|column| {
                    Arc::new(BooleanArray::from(
                        source_rows
                            .iter()
                            .map(|(_, value)| match (column, value) {
                                (0, Some(true)) | (1, Some(false)) | (4, None) => Some(true),
                                (2, Some(false))
                                | (2, None)
                                | (3, Some(true))
                                | (3, None)
                                | (5, Some(true))
                                | (5, Some(false)) => Some(true),
                                (0, Some(false))
                                | (0, None)
                                | (1, Some(true))
                                | (1, None)
                                | (2, Some(true))
                                | (3, Some(false))
                                | (4, Some(true))
                                | (4, Some(false))
                                | (5, None) => Some(false),
                                _ => unreachable!(),
                            })
                            .collect::<Vec<_>>(),
                    )) as _
                })
                .collect(),
        )
        .unwrap()]),
    );
}

fn truth_rows(batches: &[RecordBatch]) -> Vec<[Option<bool>; 6]> {
    let mut rows = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                std::array::from_fn(|column| {
                    let values = batch
                        .column(column)
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .unwrap();
                    (!values.is_null(row)).then(|| values.value(row))
                })
            })
        })
        .collect::<Vec<_>>();
    rows.sort();
    rows
}

#[tokio::test]
async fn native_boolean_truth_predicates_survive_retractions_and_arrow_restore() {
    let source = catalog();
    let binding = published_relation_binding_v1(
        "producer",
        1,
        "truth-plan",
        &catalog_input_relation_schema(&source).unwrap(),
    )
    .unwrap();
    let catalog = catalog_from_published_relation_binding(&binding).unwrap();
    let output = output_schema();
    let plan =
        lower_supported_sql_to_logical_plan(SQL, std::slice::from_ref(&catalog), &output).unwrap();
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &standing_identity(),
        std::slice::from_ref(&catalog),
        plan,
        &[catalog_input_relation_schema(&catalog).unwrap()],
        std::slice::from_ref(&output),
    )
    .unwrap();

    let mut source_rows = vec![
        ("true-a", Some(true)),
        ("false-a", Some(false)),
        ("null-a", None),
        ("true-b", Some(true)),
    ];
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("initial").unwrap(),
            vec![input(
                &binding,
                0,
                4,
                input_batch(&[
                    ("true-a", Some(true), 1),
                    ("false-a", Some(false), 1),
                    ("null-a", None, 1),
                    ("true-b", Some(true), 1),
                ]),
            )],
        )
        .unwrap();
    assert_runtime_matches_oracle(runtime.as_ref(), &source_rows).await;

    runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("replace").unwrap(),
            vec![input(
                &binding,
                4,
                6,
                input_batch(&[("false-a", Some(false), -1), ("false-a", Some(true), 1)]),
            )],
        )
        .unwrap();
    source_rows[1].1 = Some(true);
    assert_runtime_matches_oracle(runtime.as_ref(), &source_rows).await;

    runtime
        .apply_changes(
            3,
            EpochIdempotencyKey::new("append-after-replacement").unwrap(),
            vec![input(
                &binding,
                6,
                7,
                input_batch(&[("append-after-replacement", None, 1)]),
            )],
        )
        .unwrap();
    source_rows.push(("append-after-replacement", None));
    assert_runtime_matches_oracle(runtime.as_ref(), &source_rows).await;

    let mut runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    assert_runtime_matches_oracle(runtime.as_ref(), &source_rows).await;
    runtime
        .apply_changes(
            4,
            EpochIdempotencyKey::new("continued-update").unwrap(),
            vec![input(&binding, 7, 8, input_batch(&[("null-a", None, -1)]))],
        )
        .unwrap();
    source_rows.retain(|(id, _)| *id != "null-a");
    assert_runtime_matches_oracle(runtime.as_ref(), &source_rows).await;
}
