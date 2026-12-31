use std::sync::Arc;

use arrow::{
    array::{ArrayRef, Int32Array, Int64Array},
    compute::{concat_batches, lexsort_to_indices, take_record_batch, SortColumn},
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
        ScopedViewId, SnapshotPageRequest, StandingProgramIdentity, StandingProgramRuntime,
    },
    view_contract::{catalog_input_relation_schema, stable_bytes_hash, RelationSchema},
    view_plan::{
        generic_dag::infer_generic_dag_output_columns, VelorixLogicalViewExecutionV1,
        VelorixLogicalViewPlanV1,
    },
};
use velorix_runtime::materialized_view_runtime::{
    create_standing_runtime_with_sql_and_catalogs, restore_standing_runtime, CRATE_NAME,
};

type Row = [Option<i64>; 3];

fn catalog(table: &str, ty: &DataType) -> VelorixRelationCatalogV1 {
    let (logical, physical) = match ty {
        DataType::Int32 => (VelorixLogicalTypeV1::Int32, ArrowPhysicalTypeV1::Int32),
        DataType::Int64 => (VelorixLogicalTypeV1::Int64, ArrowPhysicalTypeV1::Int64),
        DataType::Boolean => (VelorixLogicalTypeV1::Bool, ArrowPhysicalTypeV1::Boolean),
        DataType::Utf8 => (VelorixLogicalTypeV1::Utf8, ArrowPhysicalTypeV1::Utf8),
        _ => unreachable!(),
    };
    PublicRelationCatalogV1 {
        adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        relation_schema: PublicRelationSchemaV1 {
            relation_id: table.into(),
            relation_name: table.into(),
            relation_version: "v1".into(),
            columns: (0..3)
                .map(|ordinal| PublicRelationColumnV1 {
                    column_id: format!("col{ordinal}"),
                    name: format!("col{ordinal}"),
                    logical_type: logical.clone(),
                    physical_arrow_type: physical.clone(),
                    nullable: true,
                    ordinal,
                })
                .collect(),
            primary_key_column_ids: vec![],
            allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
            event_time_column_id: None,
        },
    }
    .into_internal()
    .unwrap()
}

#[derive(Debug)]
enum ExpectedPlan {
    TypedMap,
    NativeDag,
}

fn admit(
    sql: &str,
    catalog: &VelorixRelationCatalogV1,
    expected_plan: ExpectedPlan,
) -> Box<dyn StandingProgramRuntime + Send> {
    let catalogs = std::slice::from_ref(catalog);
    let columns = infer_generic_dag_output_columns(sql, catalogs)
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    let mut output = RelationSchema {
        relation_id: "groups_view".into(),
        relation_name: "groups_view".into(),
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
        program_id: "signed-groups".into(),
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
    match (expected_plan, &plan.execution) {
        (ExpectedPlan::TypedMap, VelorixLogicalViewExecutionV1::TypedMap { plan }) => {
            assert!(!plan.group_key_column_ids.is_empty(), "{sql}");
        }
        (ExpectedPlan::NativeDag, VelorixLogicalViewExecutionV1::NativeDag { .. }) => {}
        (expected, actual) => panic!("{sql}: expected {expected:?}, got {actual:?}"),
    }
    runtime
}

fn columns(ty: &DataType, rows: &[Row]) -> Vec<ArrayRef> {
    (0..3)
        .map(|i| -> ArrayRef {
            let values = rows.iter().map(|row| row[i]);
            match ty {
                DataType::Int32 => Arc::new(Int32Array::from_iter(
                    values.map(|v| v.map(|n| i32::try_from(n).unwrap())),
                )),
                DataType::Int64 => Arc::new(Int64Array::from_iter(values)),
                _ => unreachable!(),
            }
        })
        .collect()
}

fn input(
    catalog: &VelorixRelationCatalogV1,
    offset: u64,
    rows: &[Row],
    weight: i64,
) -> RelationInputBatch {
    let schema = datafusion_schema_from_catalog(catalog).unwrap();
    let mut arrays = columns(schema.field(0).data_type(), rows);
    arrays.push(Arc::new(Int64Array::from(vec![weight; rows.len()])));
    RelationInputBatch::source_relation(
        catalog.relation_schema.relation_id.clone(),
        catalog.relation_schema.relation_version.clone(),
        "groups-stream".into(),
        0,
        catalog.schema_fingerprint.to_string(),
        offset,
        offset + rows.len() as u64,
        None,
        vec![RecordBatch::try_new(schema, arrays).unwrap()],
    )
}

// Sort whole rows, not individual columns or sets: equal projected groups must survive.
fn sorted(batch: RecordBatch) -> RecordBatch {
    let keys: Vec<_> = batch
        .columns()
        .iter()
        .map(|values| SortColumn {
            values: values.clone(),
            options: None,
        })
        .collect();
    let indices = lexsort_to_indices(&keys, None).unwrap();
    take_record_batch(&batch, &indices).unwrap()
}

// DF sees the original SQL and the live source bag, never the signed stream or native schema.
async fn oracle(
    table: &str,
    ty: &DataType,
    sql: &str,
    live: &[Row],
) -> datafusion::error::Result<RecordBatch> {
    let fields = (0..3)
        .map(|i| Field::new(format!("col{i}"), ty.clone(), true))
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns(ty, live))?;
    let ctx = SessionContext::new();
    ctx.register_batch(table, batch)?;
    let frame = ctx.sql(sql).await?;
    let schema = Arc::new(frame.schema().as_arrow().clone());
    let batches = frame.collect().await?;
    Ok(sorted(concat_batches(&schema, &batches)?))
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
    assert!(
        !page.batches.is_empty(),
        "missing schema: {sql} epoch {epoch}"
    );
    for batch in &page.batches {
        assert_eq!(batch.schema(), expected.schema(), "{sql} epoch {epoch}");
    }
    let actual = concat_batches(&page.batches[0].schema(), &page.batches).unwrap();
    assert_eq!(&sorted(actual), expected, "{sql} epoch {epoch}");
}

fn recover(
    runtime: Box<dyn StandingProgramRuntime + Send>,
) -> Box<dyn StandingProgramRuntime + Send> {
    let mut checkpoint = runtime.checkpoint().unwrap();
    drop(runtime);
    let state = &mut checkpoint.state_payload.as_mut().unwrap().payload;
    *state = ArrowState::from_ipc(state.as_bytes(), state.len()).unwrap();
    restore_standing_runtime(checkpoint).unwrap()
}

async fn check(table: &str, ty: &DataType, sql: &str, expected_plan: ExpectedPlan) {
    let catalog = catalog(table, ty);
    let mut runtime = admit(sql, &catalog, expected_plan);
    check_page(
        runtime.as_ref(),
        sql,
        0,
        &oracle(table, ty, sql, &[]).await.unwrap(),
    );

    let high = if *ty == DataType::Int64 {
        1_i64 << 40
    } else {
        82
    };
    let a = [Some(high), Some(-3), Some(7)];
    let b = [Some(high), Some(-3), Some(-7)];
    let c = [Some(-5), Some(high), Some(7)];
    let n = [None; 3];
    // a and b share the first key but not the second in the two-key cases.
    let steps: &[(i64, &[Row], &[Row])] = &[
        (1, &[a, a, b, c, n], &[a, a, b, c, n]),
        (-1, &[a], &[a, b, c, n]),
        (-1, &[a], &[b, c, n]),
        (-1, &[b, c], &[n]),
        (-1, &[n], &[]),
    ];
    let mut offset = 0;
    for (index, &(weight, changes, live)) in steps.iter().enumerate() {
        let epoch = index as u64 + 1;
        runtime
            .apply_changes(
                epoch,
                EpochIdempotencyKey::new(format!("groups-{epoch}")).unwrap(),
                vec![input(&catalog, offset, changes, weight)],
            )
            .unwrap_or_else(|error| panic!("{sql} epoch {epoch}: {error:?}"));
        offset += changes.len() as u64;
        let expected = oracle(table, ty, sql, live).await.unwrap();
        check_page(runtime.as_ref(), sql, epoch, &expected);
        if matches!(epoch, 1 | 5) {
            runtime = recover(runtime);
            check_page(runtime.as_ref(), sql, epoch, &expected);
        }
    }
}

// Original group_by.slt statements, with independent names so one rejection cannot mask another.
macro_rules! original {
    ($name:ident, $table:literal, $sql:literal) => {
        original!($name, $table, $sql, TypedMap);
    };
    // Repeated GROUP BY columns are rejected by TypedMap and lower to NativeDag.
    ($name:ident, $table:literal, $sql:literal, $plan:ident) => {
        #[tokio::test]
        async fn $name() {
            check($table, &DataType::Int32, $sql, ExpectedPlan::$plan).await;
        }
    };
}

original!(
    group_by_41,
    "tab1",
    "SELECT - tab1.col0 * 84 + + 38 AS col2 FROM tab1 GROUP BY tab1.col0"
);
original!(
    group_by_48,
    "tab2",
    "SELECT + cor0.col2 FROM tab2 AS cor0 GROUP BY cor0.col2"
);
original!(
    group_by_69,
    "tab2",
    "SELECT ALL + tab2.col1 / tab2.col1 FROM tab2 GROUP BY col1"
);
original!(
    group_by_97,
    "tab0",
    "SELECT ALL + cor0.col0 FROM tab0 AS cor0 GROUP BY cor0.col0, cor0.col2"
);
original!(
    group_by_276,
    "tab1",
    "SELECT - col0 AS col0 FROM tab1 AS cor0 GROUP BY cor0.col0"
);
original!(
    group_by_466,
    "tab1",
    "SELECT 15 FROM tab1 AS cor0 GROUP BY col2, col2",
    NativeDag
);
original!(
    group_by_567,
    "tab0",
    "SELECT ALL + - ( - tab0.col2 ) AS col0 FROM tab0 GROUP BY tab0.col2"
);
original!(
    group_by_586,
    "tab1",
    "SELECT - - 63 FROM tab1 GROUP BY tab1.col0"
);
original!(
    group_by_925,
    "tab2",
    "SELECT ( + cor0.col1 ) FROM tab2 AS cor0 GROUP BY cor0.col1, cor0.col1",
    NativeDag
);
original!(
    group_by_946,
    "tab2",
    "SELECT - 9 FROM tab2 AS cor0 GROUP BY cor0.col1, cor0.col1, col2",
    NativeDag
);
original!(
    group_by_1012,
    "tab2",
    "SELECT ALL + 35 * 14 AS col1 FROM tab2 GROUP BY tab2.col1"
);
original!(
    group_by_1205,
    "tab2",
    "SELECT cor0.col1 + - cor0.col1 FROM tab2 AS cor0 GROUP BY cor0.col1"
);
original!(
    group_by_1511,
    "tab1",
    "SELECT cor0.col0 + + 87 FROM tab1 AS cor0 GROUP BY cor0.col0"
);

#[tokio::test]
async fn signed_keys_keep_their_width_and_nulls() {
    for ty in [DataType::Int32, DataType::Int64] {
        check(
            "tab1",
            &ty,
            "SELECT +col0, -col2, col0 + -col0 AS zero FROM tab1 GROUP BY col0, col2",
            ExpectedPlan::TypedMap,
        )
        .await;
    }
}

#[tokio::test]
async fn constant_rows_retain_the_full_group_tuple() {
    check(
        "tab1",
        &DataType::Int64,
        "SELECT 15, -9 AS amount FROM tab1 GROUP BY col0, col2",
        ExpectedPlan::TypedMap,
    )
    .await;
}

#[tokio::test]
async fn negation_wraps_minimum_keys_across_checkpoint_restore() {
    for (ty, minimum) in [
        (DataType::Int32, i64::from(i32::MIN)),
        (DataType::Int64, i64::MIN),
    ] {
        let catalog = catalog("tab1", &ty);
        let rows = [[Some(minimum); 3], [Some(7); 3]];
        let filtered = "SELECT -col0 FROM tab1 WHERE col0 > 0 GROUP BY col0";
        let mut runtime = admit(filtered, &catalog, ExpectedPlan::TypedMap);
        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("filtered").unwrap(),
                vec![input(&catalog, 0, &rows, 1)],
            )
            .unwrap();
        check_page(
            runtime.as_ref(),
            filtered,
            1,
            &oracle("tab1", &ty, filtered, &rows).await.unwrap(),
        );

        let sql = "SELECT -col0 FROM tab1 GROUP BY col0";
        let mut runtime = admit(sql, &catalog, ExpectedPlan::TypedMap);
        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("negate").unwrap(),
                vec![input(&catalog, 0, &rows, 1)],
            )
            .unwrap();
        let expected = oracle("tab1", &ty, sql, &rows).await.unwrap();
        // Pin both values and their width independently of the DataFusion oracle.
        let wrapped: ArrayRef = match ty {
            DataType::Int32 => Arc::new(Int32Array::from(vec![i32::MIN, -7])),
            DataType::Int64 => Arc::new(Int64Array::from(vec![i64::MIN, -7])),
            _ => unreachable!(),
        };
        assert_eq!(expected.column(0), &wrapped, "{ty}");
        check_page(runtime.as_ref(), sql, 1, &expected);
        let runtime = recover(runtime);
        check_page(runtime.as_ref(), sql, 1, &expected);
    }
}

#[tokio::test]
async fn checked_group_key_subtraction_rolls_back_where_df56_wraps() {
    let sql = "SELECT col0 - col2 FROM tab1 GROUP BY col0, col2";
    for (ty, minimum) in [
        (DataType::Int32, i64::from(i32::MIN)),
        (DataType::Int64, i64::MIN),
    ] {
        let catalog = catalog("tab1", &ty);
        let rows = [
            [Some(7), None, Some(2)],
            [Some(9), None, Some(1)],
            [Some(minimum), None, Some(1)],
        ];
        let mut runtime = admit(sql, &catalog, ExpectedPlan::TypedMap);
        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("seed").unwrap(),
                vec![input(&catalog, 0, &rows[..1], 1)],
            )
            .unwrap();
        let committed = oracle("tab1", &ty, sql, &rows[..1]).await.unwrap();
        check_page(runtime.as_ref(), sql, 1, &committed);

        // The valid group in the failed batch must not leak into the committed state.
        let native = runtime
            .apply_changes(
                2,
                EpochIdempotencyKey::new("overflow").unwrap(),
                vec![input(&catalog, 1, &rows[1..], 1)],
            )
            .unwrap_err();
        assert!(matches!(native, velorix_core::standing_program::StandingProgramRuntimeError::IntegerArithmeticOverflow), "{ty}: {native}");
        // This is a differential test, not a DataFusion conformance pass.
        // Binary subtraction is checked in the native scalar contract.
        let df = oracle("tab1", &ty, sql, &rows).await.unwrap();
        let wrapped: ArrayRef = match ty {
            DataType::Int32 => Arc::new(Int32Array::from(vec![5, 8, i32::MAX])),
            DataType::Int64 => Arc::new(Int64Array::from(vec![5, 8, i64::MAX])),
            _ => unreachable!(),
        };
        assert_eq!(df.column(0), &wrapped, "{ty}");
        check_page(runtime.as_ref(), sql, 1, &committed);
        let runtime = recover(runtime);
        check_page(runtime.as_ref(), sql, 1, &committed);
    }
}

#[test]
fn signs_on_text_and_boolean_keys_are_not_admitted() {
    for ty in [DataType::Utf8, DataType::Boolean] {
        let catalogs = [catalog("tab1", &ty)];
        for sql in [
            "SELECT +col0 FROM tab1 GROUP BY col0",
            "SELECT -col0 FROM tab1 GROUP BY col0",
        ] {
            assert!(
                infer_generic_dag_output_columns(sql, &catalogs).is_err(),
                "{ty}: {sql}"
            );
        }
    }
}
