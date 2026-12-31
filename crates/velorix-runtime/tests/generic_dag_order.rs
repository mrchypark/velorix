use std::sync::Arc;

use arrow::{
    array::{Array, Float64Array, Int64Array},
    record_batch::RecordBatch,
};
use datafusion::prelude::SessionContext;
use velorix_core::{
    relation::{
        datafusion_schema_from_catalog, ArrowPhysicalTypeV1, RelationColumnV1, RelationOperationV1,
        RelationSemanticRoleV1, VelorixLogicalTypeV1, VelorixRelationCatalogV1,
        VelorixRelationSchemaV1, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
    },
    standing_program::{
        BuiltinRuntimeIdentity, EpochIdempotencyKey, MaterializedViewPage, NativeCodePolicy,
        RelationInputBatch, ScopedViewId, SnapshotPageRequest, StandingProgramIdentity,
        StandingProgramRuntime, StandingProgramRuntimeError,
    },
    view_contract::{catalog_input_relation_schema, stable_bytes_hash, RelationSchema},
    view_plan::{
        generic_dag::{
            build_native_dag_logical_plan, infer_generic_dag_output_columns,
            lower_native_dag_to_logical_plan,
        },
        VelorixLogicalViewExecutionV1, VelorixLogicalViewPlanV1,
    },
};
use velorix_runtime::materialized_view_runtime::{
    create_standing_runtime_with_logical_plan_and_catalogs_with_limits,
    datafusion_scalar_expr::try_plan_datafusion_generic_dag_view, restore_standing_runtime,
    validate_native_dag_capability, RuntimeResourceLimits, CRATE_NAME,
};

type Change = (i64, Option<i64>, i64);
const ORDERED: &str =
    "SELECT id, score FROM ticks ORDER BY score DESC NULLS LAST, id ASC NULLS FIRST";

fn catalog() -> VelorixRelationCatalogV1 {
    let column = |name: &str, ordinal, nullable, semantic_role| RelationColumnV1 {
        column_id: name.into(),
        name: name.into(),
        ordinal,
        logical_type: VelorixLogicalTypeV1::Int64,
        physical_arrow_type: ArrowPhysicalTypeV1::Int64,
        nullable,
        semantic_role,
    };
    VelorixRelationCatalogV1::from_relation_schema(
        VelorixRelationSchemaV1 {
            relation_id: "ticks".into(),
            relation_name: "ticks".into(),
            relation_version: "v1".into(),
            columns: vec![
                column("id", 0, false, RelationSemanticRoleV1::Value),
                column("score", 1, true, RelationSemanticRoleV1::Value),
                column("weight", 2, false, RelationSemanticRoleV1::Weight),
            ],
            primary_key_column_ids: vec![],
            weight_column_id: "weight".into(),
            allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
            event_time_column_id: None,
        },
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap()
}

fn native_plan(sql: &str) -> VelorixLogicalViewPlanV1 {
    let catalogs = [catalog()];
    let columns = infer_generic_dag_output_columns(sql, &catalogs).unwrap();
    let output = RelationSchema {
        relation_id: "scores".into(),
        relation_name: "scores".into(),
        relation_version: "v1".into(),
        schema_fingerprint: stable_bytes_hash(&serde_json::to_vec(&columns).unwrap()),
        columns,
        primary_key: vec![],
    };
    lower_native_dag_to_logical_plan(sql, &catalogs, &output).unwrap()
}

fn runtime(
    logical: VelorixLogicalViewPlanV1,
    limits: RuntimeResourceLimits,
) -> Box<dyn StandingProgramRuntime + Send> {
    runtime_with_catalog(logical, limits, catalog())
}

fn runtime_with_catalog(
    logical: VelorixLogicalViewPlanV1,
    limits: RuntimeResourceLimits,
    catalog: VelorixRelationCatalogV1,
) -> Box<dyn StandingProgramRuntime + Send> {
    let catalogs = std::slice::from_ref(&catalog);
    let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
        panic!("expected native DAG");
    };
    let output = plan.output_schema.clone();
    validate_native_dag_capability(&logical, catalogs, &output, limits).unwrap();
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".into(),
        program_id: "ordered".into(),
        view_ids: vec![output.relation_id.clone()],
        sql_hash: stable_bytes_hash(logical.view_sql.as_bytes()),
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
    create_standing_runtime_with_logical_plan_and_catalogs_with_limits(
        &identity,
        catalogs,
        logical,
        &[catalog_input_relation_schema(&catalog).unwrap()],
        &[output],
        limits,
    )
    .unwrap()
}

fn batch(changes: &[Change]) -> RecordBatch {
    RecordBatch::try_new(
        datafusion_schema_from_catalog(&catalog()).unwrap(),
        vec![
            Arc::new(Int64Array::from_iter_values(changes.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter(changes.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(changes.iter().map(|r| r.2))),
        ],
    )
    .unwrap()
}

fn input(offset: u64, changes: &[Change]) -> Vec<RelationInputBatch> {
    vec![RelationInputBatch::source_relation(
        "ticks".into(),
        "v1".into(),
        "ticks-stream".into(),
        0,
        catalog().schema_fingerprint.to_string(),
        offset,
        offset + changes.len() as u64,
        None,
        vec![batch(changes)],
    )]
}

fn page(
    runtime: &dyn StandingProgramRuntime,
    max_rows: usize,
    page_token: Option<String>,
) -> Result<MaterializedViewPage, StandingProgramRuntimeError> {
    runtime.materialized_view_page(
        ScopedViewId {
            tenant_id: "tenant".into(),
            program_id: "ordered".into(),
            view_id: "scores".into(),
        },
        SnapshotPageRequest {
            committed_epoch: Some(runtime.logical_epoch()),
            page_token,
            max_rows: Some(max_rows),
        },
    )
}

fn rows(batches: &[RecordBatch]) -> Vec<(i64, Option<i64>)> {
    let mut result = vec![];
    for batch in batches {
        assert_eq!(batch.num_columns(), 2);
        let ints = |i| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
        };
        assert_eq!(ints(0).null_count(), 0);
        result.extend(ints(0).values().iter().copied().zip(ints(1).iter()));
    }
    result
}

#[test]
fn weighted_pages_resume_across_restore_but_not_after_a_late_correction() {
    let mut rt = runtime(native_plan(ORDERED), Default::default());
    assert!(rows(&page(&*rt, 2, None).unwrap().batches).is_empty());
    let changes = [
        (4, None, 1),
        (3, Some(4), 1),
        (2, Some(4), 3),
        (1, Some(1), 1),
    ];
    let key = EpochIdempotencyKey::new("initial").unwrap();
    let first = rt
        .apply_changes(1, key.clone(), input(0, &changes))
        .unwrap();
    let expected = [
        (2, Some(4)),
        (2, Some(4)),
        (2, Some(4)),
        (3, Some(4)),
        (1, Some(1)),
        (4, None),
    ];
    assert_eq!(rows(&first.output_batches[0].batches), expected);
    let delta = &first.output_deltas[0].delta;
    assert_eq!(delta.records().len(), 4);
    assert!(delta.records().iter().any(|r| r.weight == 3));
    let checkpoint = rt.checkpoint().unwrap();
    let start = page(&*rt, 2, None).unwrap();
    assert_eq!(rows(&start.batches), expected[..2]);
    assert_eq!(rt.checkpoint().unwrap(), checkpoint);
    let token = start.next_page_token.unwrap();
    rt = restore_standing_runtime(checkpoint).unwrap();
    let replay = rt.apply_changes(1, key, input(0, &changes)).unwrap();
    assert!(replay.output_deltas.is_empty());
    assert_eq!(rows(&replay.output_batches[0].batches), expected);
    let middle = page(&*rt, 2, Some(token.clone())).unwrap();
    assert_eq!(rows(&middle.batches), expected[2..4]);
    let end = page(&*rt, 2, Some(middle.next_page_token.unwrap())).unwrap();
    assert_eq!(rows(&end.batches), expected[4..]);
    assert!(end.next_page_token.is_none());

    let late = rt
        .apply_changes_delta_only(
            2,
            EpochIdempotencyKey::new("late").unwrap(),
            input(4, &[(1, Some(1), -1), (1, Some(9), 1)]),
        )
        .unwrap();
    assert!(late.output_batches.is_empty());
    assert_eq!(late.output_deltas[0].delta.records().len(), 2);
    assert!(page(&*rt, 2, Some(token)).is_err());
    let updated = [
        (1, Some(9)),
        (2, Some(4)),
        (2, Some(4)),
        (2, Some(4)),
        (3, Some(4)),
        (4, None),
    ];
    assert_eq!(rows(&page(&*rt, 6, None).unwrap().batches), updated);
    rt = restore_standing_runtime(rt.checkpoint().unwrap()).unwrap();
    assert_eq!(rows(&page(&*rt, 6, None).unwrap().batches), updated);
}

#[test]
fn complete_ties_preserve_canonical_order_across_batches_and_page_cuts() {
    // More than one physical output chunk; the winning row is in the last
    // chunk of the canonical bag. SQL ties keep the bag's order, not arrival.
    let mut changes: Vec<_> = (0..4096).rev().map(|id| (id, Some(1), 1)).collect();
    changes.push((65535, Some(2), 1));
    let mut canonical = runtime(
        native_plan("SELECT id, score FROM ticks"),
        Default::default(),
    );
    let mut ordered = runtime(
        native_plan("SELECT id, score FROM ticks ORDER BY score DESC"),
        Default::default(),
    );
    let key = EpochIdempotencyKey::new("ties").unwrap();
    let original = canonical
        .apply_changes(1, key.clone(), input(0, &changes))
        .unwrap();
    assert!(original.output_batches[0].batches.len() > 1);
    let mut expected = rows(&original.output_batches[0].batches);
    expected.retain(|row| row.0 != 65535);
    expected.insert(0, (65535, Some(2)));
    let sorted = ordered.apply_changes(1, key, input(0, &changes)).unwrap();
    assert_eq!(
        sorted.output_deltas[0].delta,
        original.output_deltas[0].delta
    );
    assert_eq!(rows(&sorted.output_batches[0].batches), expected);
    let first = page(&*ordered, 2048, None).unwrap();
    let restored = restore_standing_runtime(ordered.checkpoint().unwrap()).unwrap();
    let rest = page(&*restored, 2049, Some(first.next_page_token.unwrap())).unwrap();
    assert_eq!(rows(&first.batches), expected[..2048]);
    assert_eq!(rows(&rest.batches), expected[2048..]);
    assert!(rest.next_page_token.is_none());
}

#[test]
fn large_weight_is_not_expanded_to_sort_a_small_page() {
    let limits = RuntimeResourceLimits {
        max_expansion_rows: 64,
        ..Default::default()
    };
    let mut rt = runtime(native_plan(ORDERED), limits);
    let changes = [(1, None, 1), (2, Some(7), 1_i64 << 34), (3, Some(9), 1)];
    let key = EpochIdempotencyKey::new("heavy").unwrap();
    rt.apply_changes_delta_only(1, key, input(0, &changes))
        .unwrap();
    let first = page(&*rt, 2, None).unwrap();
    assert_eq!(rows(&first.batches), [(3, Some(9)), (2, Some(7))]);
    let next = page(&*rt, 3, Some(first.next_page_token.unwrap())).unwrap();
    assert_eq!(rows(&next.batches), [(2, Some(7)); 3]);
    assert!(matches!(
        page(&*rt, 65, None),
        Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "runtime_expansion_rows"
        })
    ));
}

#[tokio::test]
async fn df_cannot_discard_a_hidden_or_nested_sort() {
    for sql in [
        "SELECT id FROM ticks ORDER BY score",
        "SELECT id, score FROM ticks ORDER BY score + 1",
        "SELECT id FROM (SELECT id, score FROM ticks ORDER BY score) AS sub",
    ] {
        let planned =
            try_plan_datafusion_generic_dag_view(sql, &[catalog()], "scores", Default::default())
                .await
                .unwrap();
        assert!(planned.is_none(), "{sql}");
    }
}

#[test]
fn capability_probe_rejects_retargeted_order_even_without_rows() {
    let mut logical = native_plan(ORDERED);
    let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &mut logical.execution else {
        panic!("expected native DAG");
    };
    let output = plan.output_schema.clone();
    plan.output_order[0].column = "id".into();
    assert!(
        validate_native_dag_capability(&logical, &[catalog()], &output, Default::default())
            .is_err()
    );
}

#[tokio::test]
async fn rehashed_unbounded_sql_cannot_keep_a_generated_limit_rank() {
    let sql = format!("{ORDERED} LIMIT 2 OFFSET 1");
    let logical =
        try_plan_datafusion_generic_dag_view(&sql, &[catalog()], "scores", Default::default())
            .await
            .unwrap()
            .unwrap();
    let VelorixLogicalViewExecutionV1::NativeDag { mut plan, catalogs } = logical.execution else {
        panic!("expected native DAG");
    };
    plan.view_sql = ORDERED.into();
    plan.sql_hash = stable_bytes_hash(ORDERED.as_bytes());
    let err = build_native_dag_logical_plan(*plan, catalogs).unwrap_err();
    assert!(err.to_string().contains("LIMIT rank count"), "{err}");

    let sql = "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM ticks ORDER BY id";
    let logical =
        try_plan_datafusion_generic_dag_view(sql, &[catalog()], "scores", Default::default())
            .await
            .unwrap()
            .unwrap();
    let rt = runtime(logical, Default::default());
    restore_standing_runtime(rt.checkpoint().unwrap()).unwrap();
}

#[tokio::test]
async fn ranked_limit_and_ordered_page_agree_on_signed_zero() {
    let mut schema = catalog().relation_schema;
    schema.columns[1].logical_type = VelorixLogicalTypeV1::Float64;
    schema.columns[1].physical_arrow_type = ArrowPhysicalTypeV1::Float64;
    let catalog = VelorixRelationCatalogV1::from_relation_schema(
        schema,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap();
    let batch = RecordBatch::try_new(
        datafusion_schema_from_catalog(&catalog).unwrap(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Float64Array::from(vec![0.0, -0.0])),
            Arc::new(Int64Array::from(vec![1, 1])),
        ],
    )
    .unwrap();
    for (direction, expected) in [("ASC", 2), ("DESC", 1)] {
        for suffix in ["", " LIMIT 1"] {
            let sql = format!(
                "SELECT id, score FROM ticks ORDER BY score {direction}, id {direction}{suffix}"
            );
            let logical = try_plan_datafusion_generic_dag_view(
                &sql,
                std::slice::from_ref(&catalog),
                "scores",
                Default::default(),
            )
            .await
            .unwrap()
            .unwrap();
            let mut rt = runtime_with_catalog(logical, Default::default(), catalog.clone());
            let input = RelationInputBatch::source_relation(
                "ticks".into(),
                "v1".into(),
                "ticks-stream".into(),
                0,
                catalog.schema_fingerprint.to_string(),
                0,
                2,
                None,
                vec![batch.clone()],
            );
            rt.apply_changes(1, EpochIdempotencyKey::new("zeros").unwrap(), vec![input])
                .unwrap();
            let restored = restore_standing_runtime(rt.checkpoint().unwrap()).unwrap();
            let first = page(&*restored, 1, None).unwrap();
            let ids = first.batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(ids.value(0), expected, "{sql}");
            assert_eq!(first.next_page_token.is_some(), suffix.is_empty(), "{sql}");
        }
    }
}

#[tokio::test]
async fn df_projected_alias_and_ranked_limit_match_exact_order() {
    let changes = [
        (1, Some(4), 1),
        (2, None, 1),
        (3, Some(4), 1),
        (4, Some(9), 1),
    ];
    let ctx = SessionContext::new();
    ctx.register_batch("ticks", batch(&changes).project(&[0, 1]).unwrap())
        .unwrap();
    for suffix in ["", " LIMIT 2 OFFSET 1"] {
        let sql = format!("SELECT id, score AS points FROM ticks ORDER BY points DESC NULLS FIRST, id DESC NULLS LAST{suffix}");
        let oracle = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        let plan =
            try_plan_datafusion_generic_dag_view(&sql, &[catalog()], "scores", Default::default())
                .await
                .unwrap()
                .expect("projected terminal order");
        let mut rt = runtime(plan, Default::default());
        rt.apply_changes(
            1,
            EpochIdempotencyKey::new("df").unwrap(),
            input(0, &changes),
        )
        .unwrap();
        assert_eq!(
            rows(&page(&*rt, 10, None).unwrap().batches),
            rows(&oracle),
            "{sql}"
        );
        let restored = restore_standing_runtime(rt.checkpoint().unwrap()).unwrap();
        assert_eq!(
            rows(&page(&*restored, 10, None).unwrap().batches),
            rows(&oracle),
            "{sql}"
        );
    }
}
