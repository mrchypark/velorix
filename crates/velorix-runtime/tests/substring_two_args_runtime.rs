#[allow(dead_code)]
mod tests {
    use arrow::{
        array::{Array, Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use std::sync::Arc;
    use velorix_core::{
        relation::{
            ArrowPhysicalTypeV1, RelationColumnV1, RelationOperationV1, RelationSemanticRoleV1,
            VelorixLogicalTypeV1, VelorixRelationCatalogV1, VelorixRelationSchemaV1,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
        },
        standing_program::{
            BuiltinRuntimeIdentity, EpochIdempotencyKey, NativeCodePolicy, RelationInputBatch,
            RelationInputEncodingV1, ScopedViewId, SnapshotPageRequest, StandingProgramIdentity,
            StandingProgramRuntime,
        },
        view_contract::{
            catalog_input_relation_schema, stable_bytes_hash, ColumnSchema, RelationSchema,
            SqlDataType,
        },
    };
    use velorix_runtime::materialized_view_runtime::{
        create_standing_runtime_with_sql_and_catalogs, restore_standing_runtime,
    };

    #[test]
    fn substring_two_args_sql_update_and_checkpoint_restore() {
        let relation = VelorixRelationSchemaV1 {
            relation_id: "words".into(),
            relation_name: "words".into(),
            relation_version: "v1".into(),
            columns: vec![
                RelationColumnV1 {
                    column_id: "id".into(),
                    name: "id".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 0,
                    semantic_role: RelationSemanticRoleV1::Value,
                },
                RelationColumnV1 {
                    column_id: "body".into(),
                    name: "body".into(),
                    logical_type: VelorixLogicalTypeV1::Utf8,
                    physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                    nullable: true,
                    ordinal: 1,
                    semantic_role: RelationSemanticRoleV1::Value,
                },
                RelationColumnV1 {
                    column_id: "_weight".into(),
                    name: "_weight".into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 2,
                    semantic_role: RelationSemanticRoleV1::Weight,
                },
            ],
            primary_key_column_ids: vec!["id".into()],
            weight_column_id: "_weight".into(),
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
        };
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            relation,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        let input_schema = catalog_input_relation_schema(&catalog).unwrap();
        let output_schema = RelationSchema {
            relation_id: "words".into(),
            relation_name: "words".into(),
            relation_version: "v1".into(),
            schema_fingerprint: format!("sha256:{}", "2".repeat(64)),
            columns: vec![
                ColumnSchema {
                    name: "id".into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
                ColumnSchema {
                    name: "tail".into(),
                    data_type: SqlDataType::Utf8,
                    nullable: true,
                },
            ],
            primary_key: vec!["id".into()],
        };
        let sql = "SELECT id, substring(body FROM 2) AS tail FROM words";
        let identity = StandingProgramIdentity {
            tenant_id: "substring-test".into(),
            program_id: "substring-program".into(),
            view_ids: vec!["words".into()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: format!("sha256:{}", "1".repeat(64)),
            output_schema_hash: format!("sha256:{}", "2".repeat(64)),
            planner_identity: "velorix-logical-view-planner@1".into(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: velorix_runtime::materialized_view_runtime::CRATE_NAME.into(),
                version: env!("CARGO_PKG_VERSION").into(),
            }],
            runtime_capabilities: vec!["materialized-view-runtime-v1".into()],
            runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
            checkpoint_codec_identity: "velorix-standing-program-checkpoint-v1".into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        };
        let mut runtime = create_standing_runtime_with_sql_and_catalogs(
            &identity,
            std::slice::from_ref(&catalog),
            sql,
            &[input_schema],
            std::slice::from_ref(&output_schema),
        )
        .expect("two-argument SUBSTRING must be admitted");

        let input = |offset: u64, rows: &[(i64, Option<&str>, i64)]| {
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("body", DataType::Utf8, true),
                    Field::new("_weight", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                    Arc::new(StringArray::from(
                        rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                    )),
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
                ],
            )
            .unwrap();
            RelationInputBatch {
                encoding: RelationInputEncodingV1::SourceRelationV1,
                relation_id: catalog.relation_schema.relation_id.clone(),
                relation_version: catalog.relation_schema.relation_version.clone(),
                stream_id: "substring-test".into(),
                partition_id: 0,
                schema_fingerprint: catalog.schema_fingerprint.to_string(),
                start_offset_inclusive: offset,
                end_offset_exclusive: offset + rows.len() as u64,
                event_time_watermark: None,
                batches: vec![batch],
            }
        };
        let snapshot = |runtime: &(dyn StandingProgramRuntime + Send), epoch| {
            let page = runtime
                .materialized_view_page(
                    ScopedViewId {
                        tenant_id: identity.tenant_id.clone(),
                        program_id: identity.program_id.clone(),
                        view_id: "words".into(),
                    },
                    SnapshotPageRequest {
                        committed_epoch: Some(epoch),
                        page_token: None,
                        max_rows: None,
                    },
                )
                .unwrap();
            let mut rows = Vec::new();
            for batch in page.batches {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let tails = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for i in 0..batch.num_rows() {
                    rows.push((
                        ids.value(i),
                        (!tails.is_null(i)).then(|| tails.value(i).to_string()),
                    ));
                }
            }
            rows.sort();
            rows
        };
        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("substring-1").unwrap(),
                vec![input(0, &[(1, Some("a한🙂"), 1), (2, None, 1)])],
            )
            .unwrap();
        assert_eq!(
            snapshot(runtime.as_ref(), 1),
            vec![(1, Some("한🙂".into())), (2, None)]
        );
        let mut runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
        assert_eq!(
            snapshot(runtime.as_ref(), 1),
            vec![(1, Some("한🙂".into())), (2, None)]
        );
        let changed = runtime
            .apply_changes(
                2,
                EpochIdempotencyKey::new("substring-2").unwrap(),
                vec![input(2, &[(1, Some("a한🙂"), -1), (1, Some("xyz"), 1)])],
            )
            .unwrap();
        let delta = changed.output_deltas[0].delta.net_rows().unwrap();
        assert!(delta.iter().any(|r| r.key.as_json() == 1
            && r.weight == -1
            && r.value.as_json()["tail"] == "한🙂"));
        assert!(delta
            .iter()
            .any(|r| r.key.as_json() == 1 && r.weight == 1 && r.value.as_json()["tail"] == "yz"));
        assert_eq!(
            snapshot(runtime.as_ref(), 2),
            vec![(1, Some("yz".into())), (2, None)]
        );
        let runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
        assert_eq!(
            snapshot(runtime.as_ref(), 2),
            vec![(1, Some("yz".into())), (2, None)]
        );
    }
}
