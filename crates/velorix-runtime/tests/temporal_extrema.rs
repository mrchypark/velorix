use std::sync::Arc;

use arrow::{
    array::{Date32Array, Int64Array},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use datafusion::prelude::SessionContext;
use velorix_core::{
    arrow_state::ArrowState,
    public_relation::{PublicRelationCatalogV1, PublicRelationColumnV1, PublicRelationSchemaV1},
    relation::{
        datafusion_schema_from_catalog, ArrowPhysicalTypeV1, RelationOperationV1,
        VelorixLogicalTypeV1, VelorixRelationCatalogV1, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
    },
    standing_program::{
        BuiltinRuntimeIdentity, EpochIdempotencyKey, NativeCodePolicy, RelationInputBatch,
        RelationInputEncodingV1, ScopedViewId, SnapshotPageRequest, StandingProgramIdentity,
        StandingProgramRuntime,
    },
    view_contract::{
        catalog_input_relation_schema, stable_bytes_hash, RelationSchema, SqlDataType,
    },
    view_plan::{
        generic_dag::infer_generic_dag_output_columns, VelorixLogicalViewExecutionV1,
        VelorixLogicalViewPlanV1,
    },
};
use velorix_runtime::materialized_view_runtime::{
    create_standing_runtime_with_sql_and_catalogs, restore_standing_runtime, CRATE_NAME,
};

fn dates_catalog() -> VelorixRelationCatalogV1 {
    PublicRelationCatalogV1 {
        adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        relation_schema: PublicRelationSchemaV1 {
            relation_id: "dates".into(),
            relation_name: "dates".into(),
            relation_version: "v1".into(),
            columns: vec![PublicRelationColumnV1 {
                column_id: "value".into(),
                name: "value".into(),
                logical_type: VelorixLogicalTypeV1::Date,
                physical_arrow_type: ArrowPhysicalTypeV1::Date32,
                nullable: true,
                ordinal: 0,
            }],
            primary_key_column_ids: vec![],
            allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
            event_time_column_id: None,
        },
    }
    .into_internal()
    .unwrap()
}

fn admit(sql: &str, catalog: &VelorixRelationCatalogV1) -> Box<dyn StandingProgramRuntime + Send> {
    let catalogs = std::slice::from_ref(catalog);
    let columns = infer_generic_dag_output_columns(sql, catalogs)
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    assert_eq!(columns.len(), 2, "{sql}");
    for column in &columns {
        assert_eq!(column.data_type, SqlDataType::Date, "{sql}");
        assert!(column.nullable, "{sql}");
    }
    let mut output = RelationSchema {
        relation_id: "extrema".into(),
        relation_name: "extrema".into(),
        relation_version: "v1".into(),
        schema_fingerprint: String::new(),
        columns,
        primary_key: vec![],
    };
    output.schema_fingerprint = stable_bytes_hash(
        &serde_json::to_vec(&(
            &output.relation_id,
            &output.relation_name,
            &output.relation_version,
            &output.columns,
            &output.primary_key,
        ))
        .unwrap(),
    );
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".into(),
        program_id: "date-extrema".into(),
        view_ids: vec![output.relation_id.clone()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: catalog.schema_fingerprint.to_string(),
        output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&[&output]).unwrap()),
        planner_identity: "velorix-logical-view-planner@1".into(),
        builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
            name: CRATE_NAME.into(),
            version: env!("CARGO_PKG_VERSION").into(),
        }],
        runtime_capabilities: vec!["materialized-view-runtime-v1".into()],
        runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
        checkpoint_codec_identity: "velorix-materialized-view-state-v1".into(),
        native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
    };
    let runtime = create_standing_runtime_with_sql_and_catalogs(
        &identity,
        catalogs,
        sql,
        &[catalog_input_relation_schema(catalog).unwrap()],
        &[output],
    )
    .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let plan = runtime
        .checkpoint()
        .unwrap()
        .state_payload
        .unwrap()
        .payload
        .field::<VelorixLogicalViewPlanV1>("logical_plan")
        .unwrap()
        .unwrap();
    assert_eq!(plan.view_sql, sql);
    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::NativeDag { .. }
    ));
    runtime
}

type Day = Option<i32>;
type Change = (Day, i64);

// The oracle sees only the independently specified live bag, never the signed changes.
async fn batch_result(sql: &str, live: &[Day]) -> RecordBatch {
    let input = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Date32,
            true,
        )])),
        vec![Arc::new(Date32Array::from(live.to_vec()))],
    )
    .unwrap();
    let context = SessionContext::new();
    context.register_batch("dates", input).unwrap();
    let mut batches = context.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 1, "{sql}");
    let result = batches.pop().unwrap();
    assert_eq!(result.num_rows(), 1, "{sql}");
    result
}

fn check_page(runtime: &dyn StandingProgramRuntime, sql: &str, epoch: u64, expected: &RecordBatch) {
    let identity = runtime.program_identity();
    let page = runtime
        .materialized_view_page(
            ScopedViewId {
                tenant_id: identity.tenant_id.clone(),
                program_id: identity.program_id.clone(),
                view_id: identity.view_ids[0].clone(),
            },
            SnapshotPageRequest {
                committed_epoch: Some(epoch),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(page.logical_epoch, epoch, "{sql}");
    assert!(page.next_page_token.is_none(), "{sql} epoch {epoch}");
    assert_eq!(page.batches.len(), 1, "{sql} epoch {epoch}");
    let actual = &page.batches[0];
    assert_eq!(actual.schema(), expected.schema(), "{sql} epoch {epoch}");
    assert_eq!(actual, expected, "{sql} epoch {epoch}");
}

async fn check_date_extrema(sql: &str) {
    let catalog = dates_catalog();
    let schema = datafusion_schema_from_catalog(&catalog).unwrap();
    let mut runtime = admit(sql, &catalog);
    check_page(runtime.as_ref(), sql, 0, &batch_result(sql, &[]).await);

    let low = Some(-365);
    let middle = Some(-1);
    let high = Some(42);
    // Signed input, then the live bag. Removing one copy must not move either bound.
    let steps: &[(&[Change], &[Day])] = &[
        (&[(None, 1)], &[None]),
        (
            &[(high, 1), (low, 1), (middle, 1), (low, 1), (high, 1)],
            &[None, high, low, middle, low, high],
        ),
        (&[(low, -1), (high, -1)], &[None, low, middle, high]),
        (&[(high, -1)], &[None, low, middle]),
        (&[(low, -1)], &[None, middle]),
        (&[(middle, -1)], &[None]),
        (&[(None, -1)], &[]),
        (&[(Some(0), 1)], &[Some(0)]),
    ];
    let mut offset = 0;
    for (index, &(changes, live)) in steps.iter().enumerate() {
        let epoch = index as u64 + 1;
        let end = offset + changes.len() as u64;
        let (days, weights): (Vec<_>, Vec<_>) = changes.iter().copied().unzip();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Date32Array::from(days)),
                Arc::new(Int64Array::from(weights)),
            ],
        )
        .unwrap();
        let input = RelationInputBatch {
            encoding: RelationInputEncodingV1::SourceRelationV1,
            relation_id: catalog.relation_schema.relation_id.clone(),
            relation_version: catalog.relation_schema.relation_version.clone(),
            stream_id: "dates-stream".into(),
            partition_id: 0,
            schema_fingerprint: catalog.schema_fingerprint.to_string(),
            start_offset_inclusive: offset,
            end_offset_exclusive: end,
            event_time_watermark: None,
            batches: vec![batch],
        };
        runtime
            .apply_changes(
                epoch,
                EpochIdempotencyKey::new(format!("dates-{epoch}")).unwrap(),
                vec![input],
            )
            .unwrap_or_else(|error| panic!("{sql} epoch {epoch}: {error:?}"));
        offset = end;
        let expected = batch_result(sql, live).await;
        check_page(runtime.as_ref(), sql, epoch, &expected);
        if matches!(epoch, 2 | 6 | 7) {
            // Recover duplicate extrema, NULL-only and empty bags from serialized state.
            let mut checkpoint = runtime.checkpoint().unwrap();
            drop(runtime);
            let state = &mut checkpoint.state_payload.as_mut().unwrap().payload;
            *state = ArrowState::from_ipc(state.as_bytes(), state.len()).unwrap();
            runtime = restore_standing_runtime(checkpoint).unwrap();
            check_page(runtime.as_ref(), sql, epoch, &expected);
        }
    }
}

#[tokio::test]
async fn unaliased_date_extrema_match_batch_across_retractions_and_restart() {
    // DataFusion aggregate.slt:5963
    check_date_extrema("SELECT MIN(value), MAX(value) FROM dates").await;
}

#[tokio::test]
async fn aliased_date_extrema_match_batch_across_retractions_and_restart() {
    check_date_extrema("SELECT MIN(value) AS earliest, MAX(value) AS latest FROM dates").await;
}
