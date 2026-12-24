use std::sync::Arc;

use arrow::{
    array::{
        ArrayRef, Float32Array, Int16Array, Int32Array, Int64Array, Int8Array, StringArray,
        UInt16Array, UInt32Array, UInt64Array, UInt8Array,
    },
    compute::{concat_batches, sort_to_indices, take},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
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
    view_plan::lower_supported_typed_map_sql_to_logical_plan,
};
use velorix_runtime::materialized_view_runtime::{
    create_standing_runtime_with_logical_plan_and_catalogs, restore_standing_runtime, CRATE_NAME,
};

fn catalog(
    logical: VelorixLogicalTypeV1,
    physical: ArrowPhysicalTypeV1,
) -> VelorixRelationCatalogV1 {
    let columns = vec![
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
            column_id: "internal_value".into(),
            name: "source_value".into(),
            logical_type: logical,
            physical_arrow_type: physical,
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
    ];
    let relation_schema = VelorixRelationSchemaV1 {
        relation_id: "numeric_input".into(),
        relation_name: "numeric_input".into(),
        relation_version: "v1".into(),
        columns,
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
            name: "numeric_input".into(),
            mode: DataFusionRegistrationModeV1::Table,
        },
        incremental_relation: IncrementalRelationBindingV1 {
            relation_id: "numeric_input".into(),
            schema_fingerprint,
        },
        incremental_adapter: IncrementalAdapterBindingV1 {
            adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        },
    }
}

fn input_batch(values: ArrayRef, ids: Vec<&str>, weights: Vec<i64>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("source_value", values.data_type().clone(), true),
        Field::new(PUBLISHED_DELTA_WEIGHT_FIELD_V1, DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(ids)),
            values,
            Arc::new(Int64Array::from(weights)),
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

#[test]
fn numeric_projection_survives_retraction_late_append_and_arrow_restore() {
    macro_rules! case {
        ($logical:ident, $physical:ident, $sql:ident, $array:ident, $low:expr, $high:expr) => {
            (
                VelorixLogicalTypeV1::$logical,
                ArrowPhysicalTypeV1::$physical,
                SqlDataType::$sql,
                Arc::new($array::from(vec![Some($low), None, Some($high)])) as ArrayRef,
            )
        };
    }
    let cases = [
        case!(Int8, Int8, Int8, Int8Array, i8::MIN, i8::MAX),
        case!(Int16, Int16, Int16, Int16Array, i16::MIN, i16::MAX),
        case!(Int32, Int32, Int32, Int32Array, i32::MIN, i32::MAX),
        case!(UInt8, UInt8, UInt8, UInt8Array, u8::MIN, u8::MAX),
        case!(UInt16, UInt16, UInt16, UInt16Array, u16::MIN, u16::MAX),
        case!(UInt32, UInt32, UInt32, UInt32Array, u32::MIN, u32::MAX),
        case!(UInt64, UInt64, UInt64, UInt64Array, u64::MIN, u64::MAX),
        case!(Float32, Float32, Float32, Float32Array, -f32::MAX, f32::MAX),
    ];
    for (logical, physical, sql_type, expected) in cases {
        let source = catalog(logical, physical);
        let binding = published_relation_binding_v1(
            "producer",
            1,
            "test-plan",
            &catalog_input_relation_schema(&source).unwrap(),
        )
        .unwrap();
        let catalog = catalog_from_published_relation_binding(&binding).unwrap();
        let sql = "SELECT source_value AS renamed FROM numeric_input";
        let output = RelationSchema {
            relation_id: "view".into(),
            relation_name: "output".into(),
            relation_version: "v1".into(),
            schema_fingerprint: format!("sha256:{}", "2".repeat(64)),
            columns: vec![ColumnSchema {
                name: "renamed".into(),
                data_type: sql_type,
                nullable: true,
            }],
            primary_key: vec![],
        };
        let identity = StandingProgramIdentity {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_ids: vec!["view".into()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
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
        };
        let plan = lower_supported_typed_map_sql_to_logical_plan(sql, &catalog, &output).unwrap();
        let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
            &identity,
            std::slice::from_ref(&catalog),
            plan,
            &[catalog_input_relation_schema(&catalog).unwrap()],
            &[output],
        )
        .unwrap();
        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("initial").unwrap(),
                vec![input(
                    &binding,
                    0,
                    3,
                    input_batch(expected.clone(), vec!["a", "b", "c"], vec![1, 1, 1]),
                )],
            )
            .unwrap();
        runtime
            .apply_changes(
                2,
                EpochIdempotencyKey::new("retract").unwrap(),
                vec![input(
                    &binding,
                    3,
                    4,
                    input_batch(expected.slice(2, 1), vec!["c"], vec![-1]),
                )],
            )
            .unwrap();
        let page = runtime
            .materialized_view_page(
                ScopedViewId {
                    tenant_id: "tenant".into(),
                    program_id: "program".into(),
                    view_id: "view".into(),
                },
                SnapshotPageRequest::default(),
            )
            .unwrap();
        let batch = concat_batches(&page.batches[0].schema(), &page.batches).unwrap();
        let actual = batch.column(0);
        let after_retraction = expected.slice(0, 2);
        let actual_order = sort_to_indices(actual.as_ref(), None, None).unwrap();
        let expected_order = sort_to_indices(after_retraction.as_ref(), None, None).unwrap();
        assert_eq!(
            take(actual.as_ref(), &actual_order, None).unwrap().as_ref(),
            take(after_retraction.as_ref(), &expected_order, None)
                .unwrap()
                .as_ref()
        );
        let mut checkpoint = runtime.checkpoint().unwrap();
        let state = &mut checkpoint.state_payload.as_mut().unwrap().payload;
        *state =
            velorix_core::arrow_state::ArrowState::from_ipc(state.as_bytes(), state.len()).unwrap();
        let mut runtime = restore_standing_runtime(checkpoint).unwrap();
        runtime
            .apply_changes(
                3,
                EpochIdempotencyKey::new("late").unwrap(),
                vec![input(
                    &binding,
                    4,
                    5,
                    input_batch(expected.slice(2, 1), vec!["late"], vec![1]),
                )],
            )
            .unwrap();
        let page = runtime
            .materialized_view_page(
                ScopedViewId {
                    tenant_id: "tenant".into(),
                    program_id: "program".into(),
                    view_id: "view".into(),
                },
                SnapshotPageRequest::default(),
            )
            .unwrap();
        let schema = page.batches[0].schema();
        let batch = concat_batches(&schema, &page.batches).unwrap();
        let actual = batch.column(0);
        assert_eq!(actual.data_type(), expected.data_type());
        let actual_order = sort_to_indices(actual.as_ref(), None, None).unwrap();
        let expected_order = sort_to_indices(expected.as_ref(), None, None).unwrap();
        assert_eq!(
            take(actual.as_ref(), &actual_order, None).unwrap().as_ref(),
            take(expected.as_ref(), &expected_order, None)
                .unwrap()
                .as_ref()
        );
    }
}

#[test]
fn keyless_cte_bag_survives_retraction_and_arrow_restore() {
    let mut schema =
        catalog(VelorixLogicalTypeV1::Int64, ArrowPhysicalTypeV1::Int64).relation_schema;
    schema.primary_key_column_ids.clear();
    schema.columns[0].semantic_role = RelationSemanticRoleV1::Value;
    let source = VelorixRelationCatalogV1::from_relation_schema(
        schema,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap();
    let binding = published_relation_binding_v1(
        "producer",
        1,
        "test-plan",
        &catalog_input_relation_schema(&source).unwrap(),
    )
    .unwrap();
    let catalog = catalog_from_published_relation_binding(&binding).unwrap();
    let sql = "WITH c1 AS (SELECT source_value AS x, source_value AS copy FROM numeric_input WHERE source_value IS NULL OR source_value > 1), c2 AS (SELECT x AS y, copy FROM c1 WHERE x IS NULL OR x < 3) SELECT d.y AS value FROM (SELECT y FROM c2) AS d WHERE d.y IS NULL OR d.y > 1";
    let output = RelationSchema {
        relation_id: "view".into(),
        relation_name: "output".into(),
        relation_version: "v1".into(),
        schema_fingerprint: format!("sha256:{}", "2".repeat(64)),
        columns: vec![ColumnSchema {
            name: "value".into(),
            data_type: SqlDataType::Int64,
            nullable: true,
        }],
        primary_key: vec![],
    };
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".into(),
        program_id: "program".into(),
        view_ids: vec!["view".into()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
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
    };
    let plan = lower_supported_typed_map_sql_to_logical_plan(sql, &catalog, &output).unwrap();
    assert_eq!(plan.view_sql, sql);
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&catalog),
        plan,
        &[catalog_input_relation_schema(&catalog).unwrap()],
        &[output],
    )
    .unwrap();
    let initial = Arc::new(Int64Array::from(vec![
        Some(2),
        Some(2),
        None,
        Some(1),
        Some(3),
    ]));
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("initial").unwrap(),
            vec![input(
                &binding,
                0,
                5,
                input_batch(initial, vec!["a", "a", "n", "low", "high"], vec![1; 5]),
            )],
        )
        .unwrap();
    runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("retract").unwrap(),
            vec![input(
                &binding,
                5,
                6,
                input_batch(
                    Arc::new(Int64Array::from(vec![Some(2)])),
                    vec!["a"],
                    vec![-1],
                ),
            )],
        )
        .unwrap();
    let mut checkpoint = runtime.checkpoint().unwrap();
    let state = &mut checkpoint.state_payload.as_mut().unwrap().payload;
    *state =
        velorix_core::arrow_state::ArrowState::from_ipc(state.as_bytes(), state.len()).unwrap();
    let mut runtime = restore_standing_runtime(checkpoint).unwrap();
    runtime
        .apply_changes(
            3,
            EpochIdempotencyKey::new("late").unwrap(),
            vec![input(
                &binding,
                6,
                7,
                input_batch(
                    Arc::new(Int64Array::from(vec![Some(2)])),
                    vec!["a"],
                    vec![1],
                ),
            )],
        )
        .unwrap();
    let page = runtime
        .materialized_view_page(
            ScopedViewId {
                tenant_id: "tenant".into(),
                program_id: "program".into(),
                view_id: "view".into(),
            },
            SnapshotPageRequest::default(),
        )
        .unwrap();
    let batch = concat_batches(&page.batches[0].schema(), &page.batches).unwrap();
    let actual = batch.column(0);
    let expected: ArrayRef = Arc::new(Int64Array::from(vec![Some(2), Some(2), None]));
    let actual_order = sort_to_indices(actual.as_ref(), None, None).unwrap();
    let expected_order = sort_to_indices(expected.as_ref(), None, None).unwrap();
    assert_eq!(
        take(actual.as_ref(), &actual_order, None).unwrap().as_ref(),
        take(expected.as_ref(), &expected_order, None)
            .unwrap()
            .as_ref()
    );
}

#[tokio::test]
async fn computed_cte_keyless_bag_matches_datafusion_across_restore() {
    async fn check_oracle(
        sql: &str,
        actual_batches: &[RecordBatch],
        values: Vec<Option<i64>>,
        ids: Vec<&str>,
    ) {
        let context = datafusion::prelude::SessionContext::new();
        let input = input_batch(
            Arc::new(Int64Array::from(values)),
            ids.clone(),
            vec![1; ids.len()],
        )
        .project(&[0, 1])
        .unwrap();
        context.register_batch("numeric_input", input).unwrap();
        let expected_batches = context.sql(sql).await.unwrap().collect().await.unwrap();
        let actual = concat_batches(&actual_batches[0].schema(), actual_batches).unwrap();
        let expected = concat_batches(&expected_batches[0].schema(), &expected_batches).unwrap();
        let actual_values = actual.column(0);
        let expected_values = expected.column(0);
        let actual_order = sort_to_indices(actual_values.as_ref(), None, None).unwrap();
        let expected_order = sort_to_indices(expected_values.as_ref(), None, None).unwrap();
        assert_eq!(
            take(actual_values.as_ref(), &actual_order, None)
                .unwrap()
                .as_ref(),
            take(expected_values.as_ref(), &expected_order, None)
                .unwrap()
                .as_ref()
        );
    }

    let mut schema =
        catalog(VelorixLogicalTypeV1::Int64, ArrowPhysicalTypeV1::Int64).relation_schema;
    schema.primary_key_column_ids.clear();
    schema.columns[0].semantic_role = RelationSemanticRoleV1::Value;
    let source = VelorixRelationCatalogV1::from_relation_schema(
        schema,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap();
    let binding = published_relation_binding_v1(
        "producer",
        1,
        "test-plan",
        &catalog_input_relation_schema(&source).unwrap(),
    )
    .unwrap();
    let catalog = catalog_from_published_relation_binding(&binding).unwrap();
    let sql = "WITH c1 AS (SELECT source_value + 1 AS x FROM numeric_input WHERE source_value IS NULL OR source_value < 10), c2 AS (SELECT x + 1 AS y FROM c1 WHERE x IS NULL OR x > 1) SELECT q.y AS value FROM (SELECT y + 1 AS y FROM c2 WHERE y IS NULL OR y < 6) AS q WHERE q.y IS NULL OR q.y > 2";
    let output = RelationSchema {
        relation_id: "view".into(),
        relation_name: "output".into(),
        relation_version: "v1".into(),
        schema_fingerprint: format!("sha256:{}", "2".repeat(64)),
        columns: vec![ColumnSchema {
            name: "value".into(),
            data_type: SqlDataType::Int64,
            nullable: true,
        }],
        primary_key: vec![],
    };
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".into(),
        program_id: "program".into(),
        view_ids: vec!["view".into()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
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
    };
    let plan = lower_supported_typed_map_sql_to_logical_plan(sql, &catalog, &output).unwrap();
    assert_eq!(plan.view_sql, sql);
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&catalog),
        plan,
        &[catalog_input_relation_schema(&catalog).unwrap()],
        &[output],
    )
    .unwrap();
    let scope = ScopedViewId {
        tenant_id: "tenant".into(),
        program_id: "program".into(),
        view_id: "view".into(),
    };
    let initial_values = vec![Some(2), Some(2), None, Some(0), Some(3)];
    let initial_ids = vec!["a", "a", "n", "low", "other"];
    runtime
        .apply_changes(
            1,
            EpochIdempotencyKey::new("initial").unwrap(),
            vec![input(
                &binding,
                0,
                5,
                input_batch(
                    Arc::new(Int64Array::from(initial_values.clone())),
                    initial_ids.clone(),
                    vec![1; 5],
                ),
            )],
        )
        .unwrap();
    let page = runtime
        .materialized_view_page(scope.clone(), SnapshotPageRequest::default())
        .unwrap();
    check_oracle(
        sql,
        &page.batches,
        initial_values.clone(),
        initial_ids.clone(),
    )
    .await;

    runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("retract").unwrap(),
            vec![input(
                &binding,
                5,
                6,
                input_batch(
                    Arc::new(Int64Array::from(vec![Some(2)])),
                    vec!["a"],
                    vec![-1],
                ),
            )],
        )
        .unwrap();
    let page = runtime
        .materialized_view_page(scope.clone(), SnapshotPageRequest::default())
        .unwrap();
    check_oracle(
        sql,
        &page.batches,
        vec![Some(2), None, Some(0), Some(3)],
        vec!["a", "n", "low", "other"],
    )
    .await;

    let mut checkpoint = runtime.checkpoint().unwrap();
    let payload = &mut checkpoint.state_payload.as_mut().unwrap().payload;
    *payload =
        velorix_core::arrow_state::ArrowState::from_ipc(payload.as_bytes(), payload.len()).unwrap();
    let mut runtime = restore_standing_runtime(checkpoint).unwrap();
    let page = runtime
        .materialized_view_page(scope.clone(), SnapshotPageRequest::default())
        .unwrap();
    check_oracle(
        sql,
        &page.batches,
        vec![Some(2), None, Some(0), Some(3)],
        vec!["a", "n", "low", "other"],
    )
    .await;
    runtime
        .apply_changes(
            3,
            EpochIdempotencyKey::new("append").unwrap(),
            vec![input(
                &binding,
                6,
                7,
                input_batch(
                    Arc::new(Int64Array::from(vec![Some(2)])),
                    vec!["a"],
                    vec![1],
                ),
            )],
        )
        .unwrap();
    let page = runtime
        .materialized_view_page(scope.clone(), SnapshotPageRequest::default())
        .unwrap();
    check_oracle(
        sql,
        &page.batches,
        initial_values.clone(),
        initial_ids.clone(),
    )
    .await;
    // This row must be filtered before the intermediate `source_value + 1` overflows.
    runtime
        .apply_changes(
            4,
            EpochIdempotencyKey::new("filtered_overflow").unwrap(),
            vec![input(
                &binding,
                7,
                8,
                input_batch(
                    Arc::new(Int64Array::from(vec![Some(i64::MAX)])),
                    vec!["filtered"],
                    vec![1],
                ),
            )],
        )
        .unwrap();
    let page = runtime
        .materialized_view_page(scope, SnapshotPageRequest::default())
        .unwrap();
    check_oracle(sql, &page.batches, initial_values, initial_ids).await;
}

#[tokio::test]
async fn int32_arithmetic_matches_datafusion_schema_and_survives_restore() {
    use velorix_core::view_plan::lower_supported_sql_to_logical_plan;

    async fn oracle(sql: &str, ids: Vec<&str>, values: Vec<Option<i32>>) -> RecordBatch {
        let context = datafusion::prelude::SessionContext::new();
        let len = ids.len();
        let source = input_batch(Arc::new(Int32Array::from(values)), ids, vec![1; len])
            .project(&[0, 1])
            .unwrap();
        context.register_batch("numeric_input", source).unwrap();
        let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
        concat_batches(&batches[0].schema(), &batches).unwrap()
    }
    fn compare(sql: &str, actual_batches: &[RecordBatch], expected: &RecordBatch) {
        let actual = concat_batches(&actual_batches[0].schema(), actual_batches).unwrap();
        assert_eq!(actual.num_columns(), expected.num_columns(), "{sql}");
        assert_eq!(actual.num_rows(), expected.num_rows(), "{sql}");
        for (a, e) in actual
            .schema()
            .fields()
            .iter()
            .zip(expected.schema().fields())
        {
            assert_eq!(a.name(), e.name(), "{sql}");
            if !matches!(
                (a.data_type(), e.data_type()),
                (DataType::Utf8, DataType::Utf8View)
            ) {
                assert_eq!(a.data_type(), e.data_type(), "{sql}");
            }
            assert_eq!(a.is_nullable(), e.is_nullable(), "{sql}");
        }
        let actual_order = sort_to_indices(actual.column(0).as_ref(), None, None).unwrap();
        let expected_order = sort_to_indices(expected.column(0).as_ref(), None, None).unwrap();
        for index in 0..actual.num_columns() {
            let actual = take(actual.column(index).as_ref(), &actual_order, None).unwrap();
            let expected = take(expected.column(index).as_ref(), &expected_order, None).unwrap();
            let expected = if actual.data_type() == &DataType::Utf8
                && expected.data_type() == &DataType::Utf8View
            {
                arrow::compute::cast(expected.as_ref(), &DataType::Utf8).unwrap()
            } else {
                expected
            };
            assert_eq!(actual.as_ref(), expected.as_ref(), "{sql}, column {index}",);
        }
    }
    let expressions = [
        ("NULLIF(NULL, NULL)", DataType::Utf8View),
        (
            "NULLIF(CAST(source_value AS VARCHAR), CAST(6 AS VARCHAR))",
            DataType::Utf8,
        ),
        ("NULL + NULL", DataType::Int64),
        ("NULL - NULL", DataType::Int64),
        ("NULL * NULL", DataType::Int64),
        ("NULL / NULL", DataType::Int64),
        ("NULL % NULL", DataType::Int64),
        ("ABS(source_value)", DataType::Int32),
        ("ABS(CAST(source_value AS BIGINT))", DataType::Int64),
        ("source_value + source_value", DataType::Int32),
        ("source_value - source_value", DataType::Int32),
        ("source_value * source_value", DataType::Int32),
        ("source_value / source_value", DataType::Int32),
        ("source_value % source_value", DataType::Int32),
        ("source_value + CAST(2 AS BIGINT)", DataType::Int64),
        ("source_value + CAST(1.5 AS DOUBLE)", DataType::Float64),
        (
            "COALESCE(length(CAST(source_value AS VARCHAR)), CAST(1 AS BIGINT))",
            DataType::Int64,
        ),
        (
            "COALESCE(CAST(source_value AS BIGINT), 0, 1)",
            DataType::Int64,
        ),
        (
            "COALESCE(CAST(source_value AS BIGINT), CAST(NULL AS BIGINT), 1)",
            DataType::Int64,
        ),
    ];
    for (expression, expected_type) in expressions {
        let sql = format!("SELECT id, {expression} AS result FROM numeric_input");
        let initial_ids = vec!["a", "b", "c"];
        let initial_values = vec![Some(-9), None, Some(6)];
        let expected = oracle(&sql, initial_ids.clone(), initial_values.clone()).await;
        if expression.starts_with("NULLIF(CAST(") {
            assert!(
                matches!(
                    expected.column(1).data_type(),
                    DataType::Utf8 | DataType::Utf8View
                ),
                "{sql}"
            );
        } else {
            assert_eq!(
                expected.column(1).data_type(),
                &expected_type,
                "{sql}: DataFusion oracle width"
            );
        }
        if expression.starts_with("COALESCE(") {
            assert!(
                !expected.schema().field(1).is_nullable(),
                "{sql}: DataFusion oracle nullability"
            );
        }
        for (query, fallback) in [
            ("COALESCE(CAST(source_value AS BIGINT), 0, 1)", 0),
            (
                "COALESCE(CAST(source_value AS BIGINT), CAST(NULL AS BIGINT), 1)",
                1,
            ),
        ] {
            if expression == query {
                let ids = expected
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let null_source_row = (0..expected.num_rows())
                    .find(|&index| ids.value(index) == "b")
                    .unwrap();
                assert!(
                    !expected.column(1).is_null(null_source_row),
                    "{sql}: oracle fallback must be non-null"
                );
                let values = expected
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(
                    values.value(null_source_row),
                    fallback,
                    "{sql}: oracle fallback"
                );
            }
        }
        let columns = expected
            .schema()
            .fields()
            .iter()
            .map(|field| ColumnSchema {
                name: field.name().clone(),
                data_type: match field.data_type() {
                    DataType::Utf8 | DataType::Utf8View => SqlDataType::Utf8,
                    DataType::Int32 => SqlDataType::Int32,
                    DataType::Int64 => SqlDataType::Int64,
                    DataType::Float64 => SqlDataType::Float64,
                    other => panic!("{sql}: unsupported oracle output type {other:?}"),
                },
                nullable: field.is_nullable(),
            })
            .collect();
        let source = catalog(VelorixLogicalTypeV1::Int32, ArrowPhysicalTypeV1::Int32);
        let binding = published_relation_binding_v1(
            "producer",
            1,
            "test-plan",
            &catalog_input_relation_schema(&source).unwrap(),
        )
        .unwrap();
        let catalog = catalog_from_published_relation_binding(&binding).unwrap();
        let output = RelationSchema {
            relation_id: "view".into(),
            relation_name: "output".into(),
            relation_version: "v1".into(),
            schema_fingerprint: format!("sha256:{}", "2".repeat(64)),
            columns,
            primary_key: vec![],
        };
        let identity = StandingProgramIdentity {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_ids: vec!["view".into()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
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
        };
        let plan =
            lower_supported_sql_to_logical_plan(&sql, std::slice::from_ref(&catalog), &output)
                .unwrap_or_else(|error| panic!("{sql}: native admission failed: {error}"));
        assert_eq!(plan.view_sql, sql);
        let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
            &identity,
            std::slice::from_ref(&catalog),
            plan,
            &[catalog_input_relation_schema(&catalog).unwrap()],
            &[output],
        )
        .unwrap();
        let scope = ScopedViewId {
            tenant_id: "tenant".into(),
            program_id: "program".into(),
            view_id: "view".into(),
        };
        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("initial").unwrap(),
                vec![input(
                    &binding,
                    0,
                    3,
                    input_batch(
                        Arc::new(Int32Array::from(initial_values)),
                        initial_ids,
                        vec![1; 3],
                    ),
                )],
            )
            .unwrap();
        let page = runtime
            .materialized_view_page(scope.clone(), SnapshotPageRequest::default())
            .unwrap();
        compare(&sql, &page.batches, &expected);
        let mut checkpoint = runtime.checkpoint().unwrap();
        let payload = &mut checkpoint.state_payload.as_mut().unwrap().payload;
        *payload =
            velorix_core::arrow_state::ArrowState::from_ipc(payload.as_bytes(), payload.len())
                .unwrap();
        let mut runtime = restore_standing_runtime(checkpoint).unwrap();
        let page = runtime
            .materialized_view_page(scope.clone(), SnapshotPageRequest::default())
            .unwrap();
        compare(&sql, &page.batches, &expected);
        runtime
            .apply_changes(
                2,
                EpochIdempotencyKey::new("retract").unwrap(),
                vec![input(
                    &binding,
                    3,
                    4,
                    input_batch(
                        Arc::new(Int32Array::from(vec![Some(6)])),
                        vec!["c"],
                        vec![-1],
                    ),
                )],
            )
            .unwrap();
        runtime
            .apply_changes(
                3,
                EpochIdempotencyKey::new("late").unwrap(),
                vec![input(
                    &binding,
                    4,
                    5,
                    input_batch(
                        Arc::new(Int32Array::from(vec![Some(3)])),
                        vec!["late"],
                        vec![1],
                    ),
                )],
            )
            .unwrap();
        let expected = oracle(&sql, vec!["a", "b", "late"], vec![Some(-9), None, Some(3)]).await;
        let page = runtime
            .materialized_view_page(scope, SnapshotPageRequest::default())
            .unwrap();
        compare(&sql, &page.batches, &expected);
    }
}
