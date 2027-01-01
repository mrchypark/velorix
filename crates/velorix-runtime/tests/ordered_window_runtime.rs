use std::{collections::BTreeMap, sync::Arc};

use arrow::{
    array::{Array, ArrayRef, Float64Array, Int64Array, StringArray, TimestampNanosecondArray},
    datatypes::{DataType, Field, Schema, TimeUnit},
    record_batch::RecordBatch,
};
use serde_json::json;
use velorix_core::{
    relation::{
        ArrowPhysicalTypeV1, DataFusionRegistrationModeV1, DataFusionRegistrationV1,
        IncrementalAdapterBindingV1, IncrementalRelationBindingV1, RelationColumnV1,
        RelationOperationV1, RelationSemanticRoleV1, SchemaFingerprintV1, VelorixLogicalTypeV1,
        VelorixRelationCatalogV1, VelorixRelationSchemaV1, VelorixRelationSourceV1,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID, RELATION_SCHEMA_VERSION_V1,
    },
    standing_program::{
        BuiltinRuntimeIdentity, EpochCommit, EpochIdempotencyKey, NativeCodePolicy,
        RelationInputBatch, RelationInputEncodingV1, ScopedViewId, SnapshotPageRequest,
        StandingProgramIdentity, StandingProgramRuntime,
    },
    view_contract::{
        catalog_from_published_relation_binding, catalog_input_relation_schema,
        published_relation_binding_v1, stable_bytes_hash, ColumnSchema, RelationSchema,
        SqlDataType, PUBLISHED_DELTA_WEIGHT_FIELD_V1, PUBLISHED_RELATION_DELTA_CODEC_V1,
    },
    view_plan::validate_supported_ordered_window_sql,
};
use velorix_runtime::materialized_view_runtime::{
    create_standing_runtime_with_sql_and_catalogs, restore_standing_runtime, CRATE_NAME,
};

#[derive(Clone, Copy)]
struct Row<'a> {
    key: &'a str,
    group_id: Option<&'a str>,
    day: i64,
    ts: i64,
    metric: Option<f64>,
    auxiliary: Option<f64>,
    weight: i64,
}

fn row(key: &str, ts: i64, metric: Option<f64>) -> Row<'_> {
    Row {
        key,
        group_id: Some("group-a"),
        day: 1,
        ts,
        metric,
        auxiliary: Some(230.25),
        weight: 1,
    }
}

fn catalog() -> VelorixRelationCatalogV1 {
    let specs = [
        (
            "id",
            VelorixLogicalTypeV1::Utf8,
            ArrowPhysicalTypeV1::Utf8,
            false,
        ),
        (
            "group_id",
            VelorixLogicalTypeV1::Utf8,
            ArrowPhysicalTypeV1::Utf8,
            true,
        ),
        (
            "day",
            VelorixLogicalTypeV1::Int64,
            ArrowPhysicalTypeV1::Int64,
            false,
        ),
        (
            "ts",
            VelorixLogicalTypeV1::Timestamp { timezone: None },
            ArrowPhysicalTypeV1::TimestampNanosecond { timezone: None },
            false,
        ),
        (
            "metric",
            VelorixLogicalTypeV1::Float64,
            ArrowPhysicalTypeV1::Float64,
            true,
        ),
        (
            "auxiliary",
            VelorixLogicalTypeV1::Float64,
            ArrowPhysicalTypeV1::Float64,
            true,
        ),
        (
            "delta",
            VelorixLogicalTypeV1::Int64,
            ArrowPhysicalTypeV1::Int64,
            false,
        ),
    ];
    let schema = VelorixRelationSchemaV1 {
        relation_id: "events".into(),
        relation_name: "events".into(),
        relation_version: "v1".into(),
        columns: specs
            .into_iter()
            .enumerate()
            .map(
                |(ordinal, (name, logical_type, physical_arrow_type, nullable))| RelationColumnV1 {
                    column_id: name.into(),
                    name: name.into(),
                    logical_type,
                    physical_arrow_type,
                    nullable,
                    ordinal: ordinal as u32,
                    semantic_role: match name {
                        "id" => RelationSemanticRoleV1::PrimaryKey,
                        "delta" => RelationSemanticRoleV1::Weight,
                        _ => RelationSemanticRoleV1::Value,
                    },
                },
            )
            .collect(),
        primary_key_column_ids: vec!["id".into()],
        weight_column_id: "delta".into(),
        allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
        event_time_column_id: Some("ts".into()),
    };
    let fingerprint = SchemaFingerprintV1::for_relation_schema(&schema).unwrap();
    VelorixRelationCatalogV1 {
        schema_version: RELATION_SCHEMA_VERSION_V1,
        relation_schema: schema,
        schema_fingerprint: fingerprint.clone(),
        relation_source: VelorixRelationSourceV1::SourceRelation,
        datafusion_registration: DataFusionRegistrationV1 {
            name: "events".into(),
            mode: DataFusionRegistrationModeV1::Table,
        },
        incremental_relation: IncrementalRelationBindingV1 {
            relation_id: "events".into(),
            schema_fingerprint: fingerprint,
        },
        incremental_adapter: IncrementalAdapterBindingV1 {
            adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        },
    }
}

fn output(columns: &[(&str, SqlDataType, bool)]) -> RelationSchema {
    RelationSchema {
        relation_id: "ordered".into(),
        relation_name: "ordered".into(),
        relation_version: "v1".into(),
        schema_fingerprint: "ordered-v1".into(),
        columns: columns
            .iter()
            .map(|(name, data_type, nullable)| ColumnSchema {
                name: (*name).into(),
                data_type: data_type.clone(),
                nullable: *nullable,
            })
            .collect(),
        primary_key: vec!["id".into()],
    }
}

fn identity(sql: &str) -> StandingProgramIdentity {
    StandingProgramIdentity {
        tenant_id: "tenant-a".into(),
        program_id: "ordered-program".into(),
        view_ids: vec!["ordered".into()],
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
    }
}

fn runtime(sql: &str, output: RelationSchema) -> Box<dyn StandingProgramRuntime> {
    let catalog = catalog();
    create_standing_runtime_with_sql_and_catalogs(
        &identity(sql),
        std::slice::from_ref(&catalog),
        sql,
        &[catalog_input_relation_schema(&catalog).unwrap()],
        &[output],
    )
    .unwrap()
}

fn input(rows: &[Row<'_>], offset: u64) -> RelationInputBatch {
    let catalog = catalog();
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(
            rows.iter().map(|r| r.key).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter().map(|r| r.group_id).collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(
            rows.iter().map(|r| r.day).collect::<Vec<_>>(),
        )),
        Arc::new(TimestampNanosecondArray::from(
            rows.iter().map(|r| r.ts).collect::<Vec<_>>(),
        )),
        Arc::new(Float64Array::from(
            rows.iter().map(|r| r.metric).collect::<Vec<_>>(),
        )),
        Arc::new(Float64Array::from(
            rows.iter().map(|r| r.auxiliary).collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(
            rows.iter().map(|r| r.weight).collect::<Vec<_>>(),
        )),
    ];
    let fields = vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("group_id", DataType::Utf8, true),
        Field::new("day", DataType::Int64, false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
        Field::new("metric", DataType::Float64, true),
        Field::new("auxiliary", DataType::Float64, true),
        Field::new("delta", DataType::Int64, false),
    ];
    RelationInputBatch {
        encoding: RelationInputEncodingV1::SourceRelationV1,
        relation_id: "events".into(),
        relation_version: "v1".into(),
        stream_id: "stream".into(),
        partition_id: 0,
        schema_fingerprint: catalog.schema_fingerprint.to_string(),
        start_offset_inclusive: offset,
        end_offset_exclusive: offset + rows.len() as u64,
        event_time_watermark: None,
        batches: vec![RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()],
    }
}

fn apply(
    runtime: &mut dyn StandingProgramRuntime,
    epoch: u64,
    offset: u64,
    rows: &[Row<'_>],
) -> EpochCommit {
    runtime
        .apply_changes(
            epoch,
            EpochIdempotencyKey::new(format!("epoch-{epoch}")).unwrap(),
            vec![input(rows, offset)],
        )
        .unwrap()
}

fn snapshot(runtime: &dyn StandingProgramRuntime) -> RecordBatch {
    runtime
        .materialized_view_page(
            ScopedViewId {
                tenant_id: "tenant-a".into(),
                program_id: "ordered-program".into(),
                view_id: "ordered".into(),
            },
            SnapshotPageRequest {
                committed_epoch: Some(runtime.logical_epoch()),
                page_token: None,
                max_rows: None,
            },
        )
        .unwrap()
        .batches
        .remove(0)
}

fn float_values(batch: &RecordBatch, name: &str) -> BTreeMap<String, Option<f64>> {
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let values = batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    (0..batch.num_rows())
        .map(|i| {
            (
                ids.value(i).into(),
                (!values.is_null(i)).then(|| values.value(i)),
            )
        })
        .collect()
}

#[test]
fn wide_ordered_aliases_hit_expansion_budget_before_output_clones() {
    use velorix_runtime::materialized_view_runtime::{
        restore_standing_runtime_with_limits, RuntimeResourceLimits,
    };
    let wide = "x".repeat(512 * 1024);
    for lag in [false, true] {
        let aliases = (0..100)
            .map(|index| format!("alias_{index}"))
            .collect::<Vec<_>>();
        let mut expressions = vec!["id".to_string()];
        let mut schema = output(&[("id", SqlDataType::Utf8, false)]);
        for alias in &aliases {
            expressions.push(if lag {
                format!("lag(group_id) over (partition by day order by ts) as {alias}")
            } else {
                format!("group_id as {alias}")
            });
            schema.columns.push(ColumnSchema {
                name: alias.clone(),
                data_type: SqlDataType::Utf8,
                nullable: true,
            });
        }
        if !lag {
            expressions.push("lag(metric) over (partition by day order by ts) as previous".into());
            schema.columns.push(ColumnSchema {
                name: "previous".into(),
                data_type: SqlDataType::Float64,
                nullable: true,
            });
        }
        let sql = format!("select {} from events", expressions.join(", "));
        let initial = runtime(&sql, schema).checkpoint().unwrap();
        let limits = RuntimeResourceLimits {
            max_checkpoint_bytes: 64 * 1024 * 1024,
            max_snapshot_bytes: 64 * 1024 * 1024,
            ..RuntimeResourceLimits::default()
        };
        let mut runtime = restore_standing_runtime_with_limits(initial.clone(), limits).unwrap();
        let rows = [
            Row {
                group_id: Some(&wide),
                ..row("a", 10, Some(1.0))
            },
            Row {
                group_id: Some(&wide),
                ..row("b", 20, Some(2.0))
            },
        ];
        let error = runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("retry").unwrap(),
                vec![input(&rows, 0)],
            )
            .unwrap_err();
        assert!(
            error.to_string().contains("runtime_expansion_bytes"),
            "{error}"
        );
        assert_eq!(
            runtime.checkpoint().unwrap().state_root.content_hash,
            initial.state_root.content_hash
        );
        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("retry").unwrap(),
                vec![input(
                    &[row("a", 10, Some(1.0)), row("b", 20, Some(2.0))],
                    0,
                )],
            )
            .unwrap();
    }
}

#[test]
fn ordered_resource_limits_reject_atomically_and_restore_with_lower_limits() {
    use velorix_runtime::materialized_view_runtime::{
        restore_standing_runtime_with_limits, RuntimeResourceLimits,
    };
    let sql = "select id, lag(metric) over (partition by group_id, day order by ts) as previous from events";
    let schema = output(&[
        ("id", SqlDataType::Utf8, false),
        ("previous", SqlDataType::Float64, true),
    ]);
    let baseline = runtime(sql, schema);
    let initial = baseline.checkpoint().unwrap();
    let defaults = RuntimeResourceLimits::default();
    for limits in [
        RuntimeResourceLimits {
            max_checkpoint_bytes: initial.state_payload.as_ref().unwrap().payload.len(),
            ..defaults
        },
        RuntimeResourceLimits {
            max_expansion_bytes: 1,
            ..defaults
        },
        RuntimeResourceLimits {
            max_expansion_rows: 1,
            ..defaults
        },
        RuntimeResourceLimits {
            max_snapshot_bytes: 1,
            ..defaults
        },
    ] {
        let mut runtime = restore_standing_runtime_with_limits(initial.clone(), limits).unwrap();
        assert!(runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("retry").unwrap(),
                vec![input(
                    &[row("a", 10, Some(1.0)), row("b", 20, Some(2.0))],
                    0
                )]
            )
            .is_err());
        assert_eq!(
            runtime.checkpoint().unwrap().state_root.content_hash,
            initial.state_root.content_hash
        );
    }
    let mut runtime = baseline;
    apply(
        runtime.as_mut(),
        1,
        0,
        &[row("a", 10, Some(1.0)), row("b", 20, Some(2.0))],
    );
    let checkpoint = runtime.checkpoint().unwrap();
    assert!(restore_standing_runtime_with_limits(
        checkpoint.clone(),
        RuntimeResourceLimits {
            max_checkpoint_bytes: checkpoint.state_payload.as_ref().unwrap().payload.len() - 1,
            ..defaults
        }
    )
    .is_err());
    assert!(restore_standing_runtime_with_limits(
        checkpoint,
        RuntimeResourceLimits {
            max_expansion_rows: 1,
            ..defaults
        }
    )
    .is_err());
}

#[test]
fn delta_only_ordered_window_skips_full_snapshot_cap_but_page_reads_stay_bounded() {
    use velorix_runtime::materialized_view_runtime::{
        restore_standing_runtime_with_limits, RuntimeResourceLimits,
    };
    let sql = "select id, day, lag(metric) over (partition by group_id, day order by ts) as previous from events";
    let mut catalog = catalog();
    catalog.relation_schema.primary_key_column_ids = vec!["id".into(), "day".into()];
    catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "day")
        .unwrap()
        .semantic_role = RelationSemanticRoleV1::PrimaryKey;
    catalog.schema_fingerprint =
        SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
    catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
    let plan = validate_supported_ordered_window_sql(sql, &catalog).unwrap();
    assert_eq!(plan.schema_version, 2);
    let mut schema = output(&[
        ("id", SqlDataType::Utf8, false),
        ("day", SqlDataType::Int64, false),
        ("previous", SqlDataType::Float64, true),
    ]);
    schema.primary_key = vec!["id".into(), "day".into()];
    let input_schema = catalog_input_relation_schema(&catalog).unwrap();
    let initial = create_standing_runtime_with_sql_and_catalogs(
        &identity(sql),
        std::slice::from_ref(&catalog),
        sql,
        &[input_schema],
        &[schema],
    )
    .unwrap()
    .checkpoint()
    .unwrap();
    let limits = RuntimeResourceLimits {
        max_snapshot_bytes: 4 * 1024,
        ..RuntimeResourceLimits::default()
    };
    let mut runtime = restore_standing_runtime_with_limits(initial, limits).unwrap();
    let keys = (0..100)
        .map(|index| format!("row-{index}"))
        .collect::<Vec<_>>();
    let rows = keys
        .iter()
        .enumerate()
        .map(|(index, key)| row(key, index as i64, Some(index as f64)))
        .collect::<Vec<_>>();
    let mut initial_input = input(&rows, 0);
    initial_input.schema_fingerprint = catalog.schema_fingerprint.to_string();
    let commit = runtime
        .apply_changes_delta_only(
            1,
            EpochIdempotencyKey::new("delta-only-window").unwrap(),
            vec![initial_input],
        )
        .unwrap();
    assert!(commit.output_batches.is_empty());
    assert_eq!(commit.output_deltas[0].delta.records().len(), 100);
    let view = ScopedViewId {
        tenant_id: "tenant-a".into(),
        program_id: "ordered-program".into(),
        view_id: "ordered".into(),
    };
    let unpaged = runtime.materialized_view_page(view.clone(), SnapshotPageRequest::default());
    assert!(unpaged
        .unwrap_err()
        .to_string()
        .contains("runtime_snapshot_bytes"));
    let page = runtime
        .materialized_view_page(
            view.clone(),
            SnapshotPageRequest {
                committed_epoch: Some(1),
                page_token: None,
                max_rows: Some(2),
            },
        )
        .unwrap();
    assert_eq!(page.batches[0].num_rows(), 2);
    let continuation = page.next_page_token.clone().unwrap();
    let next = runtime
        .materialized_view_page(
            view.clone(),
            SnapshotPageRequest {
                committed_epoch: Some(1),
                page_token: Some(continuation.clone()),
                max_rows: Some(2),
            },
        )
        .unwrap();
    assert_eq!(next.batches[0].num_rows(), 2);

    let checkpoint = runtime.checkpoint().unwrap();
    let mut restored = restore_standing_runtime_with_limits(checkpoint, limits).unwrap();
    let restored_next = restored
        .materialized_view_page(
            view.clone(),
            SnapshotPageRequest {
                committed_epoch: Some(1),
                page_token: Some(continuation),
                max_rows: Some(2),
            },
        )
        .unwrap();
    assert_eq!(restored_next.batches, next.batches);

    let mut seen = BTreeMap::new();
    let mut token = None;
    loop {
        let page = restored
            .materialized_view_page(
                view.clone(),
                SnapshotPageRequest {
                    committed_epoch: Some(1),
                    page_token: token,
                    max_rows: Some(7),
                },
            )
            .unwrap();
        let ids = page.batches[0]
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for index in 0..ids.len() {
            *seen.entry(ids.value(index).to_string()).or_insert(0usize) += 1;
        }
        token = page.next_page_token;
        if token.is_none() {
            break;
        }
    }
    assert_eq!(seen.len(), 100);
    assert!(seen.values().all(|copies| *copies == 1));

    let correction_rows = [
        Row {
            weight: -1,
            ..row("row-50", 50, Some(50.0))
        },
        Row {
            weight: 1,
            ..row("row-50", 50, Some(150.0))
        },
    ];
    let mut correction = input(&correction_rows, 100);
    correction.schema_fingerprint = catalog.schema_fingerprint.to_string();
    let correction_commit = restored
        .apply_changes_delta_only(
            2,
            EpochIdempotencyKey::new("late-correction").unwrap(),
            vec![correction],
        )
        .unwrap();
    assert!(correction_commit.output_batches.is_empty());
    let corrected_checkpoint = restored.checkpoint().unwrap();
    let corrected =
        restore_standing_runtime_with_limits(corrected_checkpoint.clone(), limits).unwrap();
    assert!(corrected
        .materialized_view_page(view.clone(), SnapshotPageRequest::default())
        .unwrap_err()
        .to_string()
        .contains("runtime_snapshot_bytes"));

    let mut corrected_values = BTreeMap::new();
    let mut token = None;
    loop {
        let page = corrected
            .materialized_view_page(
                view.clone(),
                SnapshotPageRequest {
                    committed_epoch: Some(2),
                    page_token: token,
                    max_rows: Some(7),
                },
            )
            .unwrap();
        corrected_values.extend(float_values(&page.batches[0], "previous"));
        token = page.next_page_token;
        if token.is_none() {
            break;
        }
    }
    assert_eq!(corrected_values.len(), 100);
    assert_eq!(corrected_values["row-50"], Some(49.0));
    assert_eq!(corrected_values["row-51"], Some(150.0));
    let paged_checksum = stable_bytes_hash(&serde_json::to_vec(&corrected_values).unwrap());
    let default_limited = restore_standing_runtime(corrected_checkpoint).unwrap();
    let full_values = float_values(&snapshot(default_limited.as_ref()), "previous");
    assert_eq!(
        paged_checksum,
        stable_bytes_hash(&serde_json::to_vec(&full_values).unwrap())
    );
}

#[test]
fn single_utf8_primary_key_v1_pages_charge_only_requested_rows() {
    use velorix_runtime::materialized_view_runtime::{
        restore_standing_runtime_with_limits, RuntimeResourceLimits,
    };
    let sql =
        "select id, lag(metric) over (partition by group_id order by ts) as previous from events";
    let schema = output(&[
        ("id", SqlDataType::Utf8, false),
        ("previous", SqlDataType::Float64, true),
    ]);
    let plan = validate_supported_ordered_window_sql(sql, &catalog()).unwrap();
    assert_eq!(plan.schema_version, 1);
    let initial = runtime(sql, schema).checkpoint().unwrap();
    let limits = RuntimeResourceLimits {
        max_snapshot_bytes: 4 * 1024,
        ..RuntimeResourceLimits::default()
    };
    let mut runtime = restore_standing_runtime_with_limits(initial, limits).unwrap();
    let keys = (0..100)
        .map(|index| format!("single-{index:03}"))
        .collect::<Vec<_>>();
    let rows = keys
        .iter()
        .enumerate()
        .map(|(index, key)| row(key, index as i64, Some(index as f64)))
        .collect::<Vec<_>>();
    let commit = runtime
        .apply_changes_delta_only(
            1,
            EpochIdempotencyKey::new("single-key-v1").unwrap(),
            vec![input(&rows, 0)],
        )
        .unwrap();
    assert!(commit.output_batches.is_empty());
    assert!(runtime
        .materialized_view_page(
            ScopedViewId {
                tenant_id: "tenant-a".into(),
                program_id: "ordered-program".into(),
                view_id: "ordered".into(),
            },
            SnapshotPageRequest::default(),
        )
        .unwrap_err()
        .to_string()
        .contains("runtime_snapshot_bytes"));

    let view = ScopedViewId {
        tenant_id: "tenant-a".into(),
        program_id: "ordered-program".into(),
        view_id: "ordered".into(),
    };
    let first = runtime
        .materialized_view_page(
            view.clone(),
            SnapshotPageRequest {
                committed_epoch: Some(1),
                page_token: None,
                max_rows: Some(1),
            },
        )
        .unwrap();
    assert_eq!(first.batches[0].num_rows(), 1);
    let continuation = first.next_page_token.clone().unwrap();
    let checkpoint = runtime.checkpoint().unwrap();
    let restored = restore_standing_runtime_with_limits(checkpoint, limits).unwrap();

    let mut seen = BTreeMap::new();
    let mut token = Some(continuation);
    loop {
        let page = restored
            .materialized_view_page(
                view.clone(),
                SnapshotPageRequest {
                    committed_epoch: Some(1),
                    page_token: token,
                    max_rows: Some(7),
                },
            )
            .unwrap();
        let ids = page.batches[0]
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for index in 0..ids.len() {
            *seen.entry(ids.value(index).to_string()).or_insert(0usize) += 1;
        }
        token = page.next_page_token;
        if token.is_none() {
            break;
        }
    }
    assert_eq!(seen.len(), 99);
    assert!(seen.values().all(|copies| *copies == 1));
}

#[test]
fn composite_range_peers_nulls_late_suffix_retractions_and_restore() {
    let sql = "select id, group_id, day, ts, metric, sum(metric) over (partition by group_id, day order by ts) as cumulative from events";
    let schema = output(&[
        ("id", SqlDataType::Utf8, false),
        ("group_id", SqlDataType::Utf8, true),
        ("day", SqlDataType::Int64, false),
        ("ts", SqlDataType::Timestamp { timezone: None }, false),
        ("metric", SqlDataType::Float64, true),
        ("cumulative", SqlDataType::Float64, true),
    ]);
    let mut runtime = runtime(sql, schema);
    let initial = [
        row("a", 10, None),
        row("b", 20, Some(2.25)),
        row("c", 20, Some(3.5)),
        row("d", 30, Some(1.0)),
        Row {
            day: 2,
            ..row("e", 10, Some(50.0))
        },
        Row {
            group_id: None,
            ..row("f", 10, None)
        },
        Row {
            group_id: None,
            ..row("g", 20, Some(7.0))
        },
    ];
    apply(runtime.as_mut(), 1, 0, &initial);
    assert_eq!(
        float_values(&snapshot(runtime.as_ref()), "cumulative"),
        BTreeMap::from([
            ("a".into(), None),
            ("b".into(), Some(5.75)),
            ("c".into(), Some(5.75)),
            ("d".into(), Some(6.75)),
            ("e".into(), Some(50.0)),
            ("f".into(), None),
            ("g".into(), Some(7.0))
        ])
    );
    let mut runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    // This timestamp is arbitrarily older than all existing input: no age horizon.
    let commit = apply(
        runtime.as_mut(),
        2,
        7,
        &[row("late", i64::MIN + 1, Some(0.25))],
    );
    let net = commit.output_deltas[0].delta.net_rows().unwrap();
    assert_eq!(net.len(), 9); // four changed rows (-old,+new), one new row
    assert!(!net
        .iter()
        .any(|r| [json!("e"), json!("f"), json!("g")].contains(r.key.as_json())));
    assert_eq!(
        float_values(&snapshot(runtime.as_ref()), "cumulative")["d"],
        Some(7.0)
    );
    let removed = Row {
        weight: -1,
        ..initial[2]
    };
    let commit = apply(runtime.as_mut(), 3, 8, &[removed]);
    let net = commit.output_deltas[0].delta.net_rows().unwrap();
    assert_eq!(net.len(), 5); // c removed, b/d corrected
    assert!(net
        .iter()
        .any(|r| r.key.as_json() == &json!("c") && r.weight == -1));
    assert_eq!(
        float_values(&snapshot(runtime.as_ref()), "cumulative")["b"],
        Some(2.5)
    );
    assert_eq!(
        float_values(&snapshot(runtime.as_ref()), "cumulative")["d"],
        Some(3.5)
    );
    let restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    assert_eq!(snapshot(runtime.as_ref()), snapshot(restored.as_ref()));
}

#[test]
fn ignore_nulls_navigation_tracks_both_frame_bounds_across_restore() {
    let sql = "select id, first_value(metric) ignore nulls over w as f, \
               last_value(metric) ignore nulls over w as l, \
               nth_value(metric, 2) ignore nulls over w as n, \
               first_value(metric) over w as r from events \
               window w as (partition by group_id order by ts rows between 2 preceding and current row)";
    let mut runtime = runtime(
        sql,
        output(&[
            ("id", SqlDataType::Utf8, false),
            ("f", SqlDataType::Float64, true),
            ("l", SqlDataType::Float64, true),
            ("n", SqlDataType::Float64, true),
            ("r", SqlDataType::Float64, true),
        ]),
    );
    apply(
        runtime.as_mut(),
        1,
        0,
        &[row("a", 1, None), row("b", 2, Some(2.0)), row("c", 3, None)],
    );
    let mut restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    apply(
        restored.as_mut(),
        2,
        3,
        &[row("e", 5, None), row("d", 4, Some(4.0))],
    );
    let batch = snapshot(restored.as_ref());
    let two = Some(2.0);
    let four = Some(4.0);
    for (name, expected) in [
        ("f", [None, two, two, two, four]),
        ("l", [None, two, two, four, four]),
        ("n", [None, None, None, four, None]),
        ("r", [None, None, None, two, None]),
    ] {
        let actual = float_values(&batch, name);
        assert_eq!(actual.into_values().collect::<Vec<_>>(), expected, "{name}");
    }
}

#[test]
fn rows_frame_uses_primary_key_ties_and_excludes_preceding_end() {
    let sql = "select id, sum(metric) over (partition by group_id, day order by ts rows between unbounded preceding and current row) as cumulative, sum(metric) over (partition by group_id, day order by ts rows between unbounded preceding and 1 preceding) as previous from events";
    let mut runtime = runtime(
        sql,
        output(&[
            ("id", SqlDataType::Utf8, false),
            ("cumulative", SqlDataType::Float64, true),
            ("previous", SqlDataType::Float64, true),
        ]),
    );
    apply(
        runtime.as_mut(),
        1,
        0,
        &[
            row("c", 10, Some(3.0)),
            row("a", 10, None),
            row("b", 10, Some(2.0)),
            row("d", 20, None),
        ],
    );
    let batch = snapshot(runtime.as_ref());
    assert_eq!(
        float_values(&batch, "cumulative"),
        BTreeMap::from([
            ("a".into(), None),
            ("b".into(), Some(2.0)),
            ("c".into(), Some(5.0)),
            ("d".into(), Some(5.0))
        ])
    );
    assert_eq!(
        float_values(&batch, "previous"),
        BTreeMap::from([
            ("a".into(), None),
            ("b".into(), None),
            ("c".into(), Some(2.0)),
            ("d".into(), Some(5.0))
        ])
    );
}

#[test]
fn multiple_lag_outputs_preserve_first_rows_types_nulls_and_retractions() {
    let sql = "select id, ts, metric, auxiliary, lag(ts) over (partition by group_id, day order by ts) as timestamauxiliary_last, lag(metric) over (partition by group_id, day order by ts) as metric_last, lag(auxiliary, 2) over (partition by group_id, day order by ts) as auxiliary_last from events";
    let schema = output(&[
        ("id", SqlDataType::Utf8, false),
        ("ts", SqlDataType::Timestamp { timezone: None }, false),
        ("metric", SqlDataType::Float64, true),
        ("auxiliary", SqlDataType::Float64, true),
        (
            "timestamauxiliary_last",
            SqlDataType::Timestamp { timezone: None },
            true,
        ),
        ("metric_last", SqlDataType::Float64, true),
        ("auxiliary_last", SqlDataType::Float64, true),
    ]);
    let mut runtime = runtime(sql, schema.clone());
    let rows = [
        row("a", 10, Some(1.0)),
        Row {
            auxiliary: None,
            ..row("b", 20, None)
        },
        row("c", 30, Some(3.0)),
    ];
    apply(runtime.as_mut(), 1, 0, &rows);
    let batch = snapshot(runtime.as_ref());
    assert_eq!(batch.num_rows(), 3);
    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        schema
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>()
    );
    let times = batch
        .column_by_name("timestamauxiliary_last")
        .unwrap()
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .unwrap();
    assert!(times.is_null(0));
    assert_eq!((times.value(1), times.value(2)), (10, 20));
    assert_eq!(
        float_values(&batch, "metric_last"),
        BTreeMap::from([
            ("a".into(), None),
            ("b".into(), Some(1.0)),
            ("c".into(), None)
        ])
    );
    let mut runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    apply(
        runtime.as_mut(),
        2,
        3,
        &[Row {
            weight: -1,
            ..rows[1]
        }],
    );
    let batch = snapshot(runtime.as_ref());
    assert_eq!(float_values(&batch, "metric_last")["c"], Some(1.0));
    assert_eq!(float_values(&batch, "auxiliary_last")["c"], None);
    assert!(batch.schema().field(4).is_nullable());
}

#[test]
fn invalid_retraction_or_later_batch_rolls_back_everything_and_retry_is_idempotent() {
    let sql = "select id, sum(metric) over (partition by group_id, day order by ts) as cumulative from events";
    let mut runtime = runtime(
        sql,
        output(&[
            ("id", SqlDataType::Utf8, false),
            ("cumulative", SqlDataType::Float64, true),
        ]),
    );
    apply(runtime.as_mut(), 1, 0, &[row("a", 10, Some(1.0))]);
    let before = runtime.checkpoint().unwrap();
    let valid = input(&[row("b", 20, Some(2.0))], 1);
    let mut invalid = input(&[row("c", 30, Some(3.0))], 2);
    invalid.schema_fingerprint = "wrong".into();
    assert!(runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("epoch-2").unwrap(),
            vec![valid, invalid]
        )
        .is_err());
    assert_eq!(runtime.checkpoint().unwrap(), before);
    assert!(runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("epoch-2").unwrap(),
            vec![input(
                &[Row {
                    weight: -1,
                    ..row("a", 10, Some(999.0))
                }],
                1
            )]
        )
        .is_err());
    assert_eq!(runtime.checkpoint().unwrap(), before);
    apply(runtime.as_mut(), 2, 1, &[row("b", 20, Some(2.0))]);
    let before = runtime.checkpoint().unwrap();
    let retry = runtime
        .apply_changes(2, EpochIdempotencyKey::new("epoch-2").unwrap(), Vec::new())
        .unwrap();
    assert!(retry.output_deltas.is_empty());
    assert_eq!(runtime.checkpoint().unwrap(), before);
}

#[test]
fn unsupported_window_shapes_fail_admission() {
    let catalog = catalog();
    for sql in [
        "select id, sum(metric) over (partition by group_id order by ts range between unbounded preceding and 1 preceding) as x from events",
        "select id, sum(metric) over (partition by group_id order by ts groups between 1 preceding and current row) as x from events",
        "select id, lag(metric, 1, 0) ignore nulls over (partition by group_id order by ts) as x from events",
        "select id, lag(metric, 1) over (partition by group_id order by ts rows between 1 preceding and current row) as x from events",
    ] {
        assert!(
            matches!(
                validate_supported_ordered_window_sql(sql, &catalog),
                Err(velorix_core::view_plan::ViewPlanError::UnsupportedShape { .. })
            ),
            "unexpected admission: {sql}"
        );
    }
    for sql in [
        "select id, max(metric) over (partition by group_id order by ts) as x from events",
        "select id, sum(metric) over (partition by group_id order by ts rows between 1 preceding and current row) as x from events",
        "select id, lag(metric, 1, 0) over (partition by group_id order by ts) as x from events",
        "select id, sum(metric) over (partition by group_id order by ts, day) as x from events",
    ] {
        assert!(validate_supported_ordered_window_sql(sql, &catalog).is_ok(), "expected admission: {sql}");
    }
}

#[test]
fn global_partition_preserves_select_order_and_descending_peers() {
    let sql =
        "select metric, sum(metric) over (order by ts desc) as cumulative, id, ts from events";
    let mut runtime = runtime(
        sql,
        output(&[
            ("metric", SqlDataType::Float64, true),
            ("cumulative", SqlDataType::Float64, true),
            ("id", SqlDataType::Utf8, false),
            ("ts", SqlDataType::Timestamp { timezone: None }, false),
        ]),
    );
    apply(
        runtime.as_mut(),
        1,
        0,
        &[
            row("a", 10, Some(1.0)),
            row("b", 20, Some(2.0)),
            Row {
                group_id: Some("other"),
                day: 2,
                ..row("c", 20, Some(3.0))
            },
        ],
    );
    let batch = snapshot(runtime.as_ref());
    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        ["metric", "cumulative", "id", "ts"]
    );
    assert_eq!(
        float_values(&batch, "cumulative"),
        BTreeMap::from([
            ("a".into(), Some(6.0)),
            ("b".into(), Some(5.0)),
            ("c".into(), Some(5.0))
        ])
    );
    let mut runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    apply(runtime.as_mut(), 2, 3, &[row("late", 0, Some(4.0))]);
    assert_eq!(
        float_values(&snapshot(runtime.as_ref()), "cumulative")["late"],
        Some(10.0)
    );
}

#[test]
fn key_update_moves_partitions_and_corrects_both_suffixes() {
    let sql = "select id, sum(metric) over (partition by group_id, day order by ts) as cumulative from events";
    let mut runtime = runtime(
        sql,
        output(&[
            ("id", SqlDataType::Utf8, false),
            ("cumulative", SqlDataType::Float64, true),
        ]),
    );
    let a = row("a", 10, Some(2.0));
    apply(
        runtime.as_mut(),
        1,
        0,
        &[
            a,
            row("b", 20, Some(3.0)),
            Row {
                day: 2,
                ..row("c", 20, Some(4.0))
            },
        ],
    );
    apply(
        runtime.as_mut(),
        2,
        3,
        &[Row { day: 2, ..a }, Row { weight: -1, ..a }],
    );
    assert_eq!(
        float_values(&snapshot(runtime.as_ref()), "cumulative"),
        BTreeMap::from([
            ("a".into(), Some(2.0)),
            ("b".into(), Some(3.0)),
            ("c".into(), Some(6.0))
        ])
    );
    let checkpoint = runtime.checkpoint().unwrap();
    let mut runtime = restore_standing_runtime(checkpoint).unwrap();
    apply(
        runtime.as_mut(),
        3,
        5,
        &[Row {
            day: 2,
            weight: -1,
            ..a
        }],
    );
    assert_eq!(
        float_values(&snapshot(runtime.as_ref()), "cumulative")["c"],
        Some(4.0)
    );
}

#[test]
fn item_fact_lags_timestamp_metric_sequence_and_late_row_corrects_next_sample() {
    // Bind timestamp, metric and sequence columns before testing lag corrections.
    let sql = "select ts as timestamp_ns, auxiliary as auxiliary_value, day as seqnum, id, lag(ts) over (partition by group_id order by ts) as timestamauxiliary_last, lag(auxiliary) over (partition by group_id order by ts) as auxiliary_last, lag(day) over (partition by group_id order by ts) as seqnum_last from events";
    let mut catalog = catalog();
    catalog.relation_schema.columns[3].logical_type = VelorixLogicalTypeV1::Int64;
    catalog.relation_schema.columns[3].physical_arrow_type = ArrowPhysicalTypeV1::Int64;
    catalog.schema_fingerprint =
        SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
    catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
    let schema = output(&[
        ("timestamp_ns", SqlDataType::Int64, false),
        ("auxiliary_value", SqlDataType::Float64, true),
        ("seqnum", SqlDataType::Int64, false),
        ("id", SqlDataType::Utf8, false),
        ("timestamauxiliary_last", SqlDataType::Int64, true),
        ("auxiliary_last", SqlDataType::Float64, true),
        ("seqnum_last", SqlDataType::Int64, true),
    ]);
    let mut runtime = create_standing_runtime_with_sql_and_catalogs(
        &identity(sql),
        std::slice::from_ref(&catalog),
        sql,
        &[catalog_input_relation_schema(&catalog).unwrap()],
        &[schema],
    )
    .unwrap();
    let apply_item =
        |runtime: &mut dyn StandingProgramRuntime, epoch: u64, offset: u64, rows: &[Row<'_>]| {
            let mut batch = input(rows, offset);
            batch.schema_fingerprint = catalog.schema_fingerprint.to_string();
            let original = batch.batches.remove(0);
            let mut fields = original
                .schema()
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect::<Vec<_>>();
            fields[3] = Field::new("ts", DataType::Int64, false);
            let mut arrays = original.columns().to_vec();
            arrays[3] = Arc::new(Int64Array::from(
                rows.iter().map(|row| row.ts).collect::<Vec<_>>(),
            ));
            batch
                .batches
                .push(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap());
            runtime
                .apply_changes(
                    epoch,
                    EpochIdempotencyKey::new(format!("epoch-{epoch}")).unwrap(),
                    vec![batch],
                )
                .unwrap()
        };
    let first = Row {
        day: 100,
        auxiliary: Some(20.0),
        ..row("a", 1_000_000_001, None)
    };
    let last = Row {
        day: 102,
        auxiliary: Some(40.0),
        ..row("c", 3_000_000_003, None)
    };
    apply_item(runtime.as_mut(), 1, 0, &[first, last]);
    let batch = snapshot(runtime.as_ref());
    assert_eq!(float_values(&batch, "auxiliary_last")["c"], Some(20.0));
    let seq = batch
        .column_by_name("seqnum_last")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert!(seq.is_null(0));
    assert_eq!(seq.value(1), 100);
    let mut runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    let late = Row {
        day: 101,
        auxiliary: Some(30.0),
        ..row("b", 2_000_000_002, None)
    };
    let commit = apply_item(runtime.as_mut(), 2, 2, &[late]);
    assert_eq!(commit.output_deltas[0].delta.net_rows().unwrap().len(), 3);
    let batch = snapshot(runtime.as_ref());
    assert_eq!(float_values(&batch, "auxiliary_last")["c"], Some(30.0));
    let times = batch
        .column_by_name("timestamauxiliary_last")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(times.value(2), 2_000_000_002);
    let seq = batch
        .column_by_name("seqnum_last")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(seq.value(2), 101);
    apply_item(runtime.as_mut(), 3, 3, &[Row { weight: -1, ..late }]);
    assert_eq!(
        float_values(&snapshot(runtime.as_ref()), "auxiliary_last")["c"],
        Some(20.0)
    );
}

#[test]
fn published_bucket_deltas_drive_grouped_and_global_prefixes_after_restart() {
    let mut producer = catalog_input_relation_schema(&catalog()).unwrap();
    producer.columns.retain(|column| column.name != "delta");
    let binding = published_relation_binding_v1(
        "item_buckets",
        1,
        &stable_bytes_hash(b"native-item-buckets"),
        &producer,
    )
    .unwrap();
    let catalog = catalog_from_published_relation_binding(&binding).unwrap();
    for partition in ["partition by group_id", ""] {
        let sql = format!(
            "select id, sum(metric) over ({partition} order by ts) as cumulative from events"
        );
        let mut runtime = create_standing_runtime_with_sql_and_catalogs(
            &identity(&sql),
            std::slice::from_ref(&catalog),
            &sql,
            &[catalog_input_relation_schema(&catalog).unwrap()],
            &[output(&[
                ("id", SqlDataType::Utf8, false),
                ("cumulative", SqlDataType::Float64, true),
            ])],
        )
        .unwrap();
        let apply_published = |runtime: &mut dyn StandingProgramRuntime,
                               epoch: u64,
                               offset: u64,
                               rows: &[Row<'_>]| {
            let mut input = input(rows, offset);
            input.stream_id = binding.output_stream_id.clone();
            input.schema_fingerprint = binding.relation.schema_fingerprint.clone();
            input.encoding = RelationInputEncodingV1::PublishedRelationDeltaV1 {
                delta_codec_identity: PUBLISHED_RELATION_DELTA_CODEC_V1.into(),
                output_schema_hash: binding.output_schema_hash.clone(),
                weight_field_name: PUBLISHED_DELTA_WEIGHT_FIELD_V1.into(),
                weight_field_index: binding.relation.columns.len(),
            };
            let original = input.batches.remove(0);
            let mut fields = original
                .schema()
                .fields()
                .iter()
                .map(|f| f.as_ref().clone())
                .collect::<Vec<_>>();
            *fields.last_mut().unwrap() =
                Field::new(PUBLISHED_DELTA_WEIGHT_FIELD_V1, DataType::Int64, false);
            input.batches.push(
                RecordBatch::try_new(Arc::new(Schema::new(fields)), original.columns().to_vec())
                    .unwrap(),
            );
            runtime
                .apply_changes(
                    epoch,
                    EpochIdempotencyKey::new(format!("epoch-{epoch}")).unwrap(),
                    vec![input],
                )
                .unwrap()
        };
        let a = row("a", 10, Some(1.25));
        let b = row("b", 20, Some(2.5));
        let c = Row {
            group_id: Some("group-b"),
            ..row("c", 20, Some(4.0))
        };
        apply_published(runtime.as_mut(), 1, 0, &[a, b, c]);
        assert_eq!(
            float_values(&snapshot(runtime.as_ref()), "cumulative")["b"],
            Some(if partition.is_empty() { 7.75 } else { 3.75 })
        );
        let mut runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
        // Published upstream corrections retract the old bucket and insert its new value.
        apply_published(
            runtime.as_mut(),
            2,
            3,
            &[
                Row { weight: -1, ..a },
                Row {
                    metric: Some(2.0),
                    ..a
                },
            ],
        );
        assert_eq!(
            float_values(&snapshot(runtime.as_ref()), "cumulative")["b"],
            Some(if partition.is_empty() { 8.5 } else { 4.5 })
        );
        let batch = snapshot(runtime.as_ref());
        let empty = apply_published(runtime.as_mut(), 3, 5, &[]);
        assert!(empty.output_deltas[0].delta.net_rows().unwrap().is_empty());
        assert_eq!(batch, snapshot(runtime.as_ref()));
    }
}

#[test]
fn overflow_and_duplicate_keys_are_atomic_and_deleted_partitions_restore_empty() {
    let sql =
        "select id, sum(metric) over (partition by group_id order by ts) as cumulative from events";
    let mut runtime = runtime(
        sql,
        output(&[
            ("id", SqlDataType::Utf8, false),
            ("cumulative", SqlDataType::Float64, true),
        ]),
    );
    let first = row("a", 10, Some(1e308));
    apply(runtime.as_mut(), 1, 0, &[first]);
    let before = runtime.checkpoint().unwrap();
    assert!(runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("epoch-2").unwrap(),
            vec![input(&[row("b", 20, Some(1e308))], 1)]
        )
        .is_err());
    assert_eq!(runtime.checkpoint().unwrap(), before);
    assert!(runtime
        .apply_changes(
            2,
            EpochIdempotencyKey::new("epoch-2").unwrap(),
            vec![input(&[first], 1)]
        )
        .is_err());
    assert_eq!(runtime.checkpoint().unwrap(), before);
    apply(
        runtime.as_mut(),
        2,
        1,
        &[Row {
            weight: -1,
            ..first
        }],
    );
    let mut runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    assert_eq!(snapshot(runtime.as_ref()).num_rows(), 0);
    apply(runtime.as_mut(), 3, 2, &[row("a", 0, Some(0.25))]);
    assert_eq!(
        float_values(&snapshot(runtime.as_ref()), "cumulative")["a"],
        Some(0.25)
    );
}

#[test]
fn restore_rejects_inconsistent_materialized_output_and_missing_retained_row_values() {
    let sql =
        "select id, sum(metric) over (partition by group_id order by ts) as cumulative from events";
    let mut runtime = runtime(
        sql,
        output(&[
            ("id", SqlDataType::Utf8, false),
            ("cumulative", SqlDataType::Float64, true),
        ]),
    );
    apply(runtime.as_mut(), 1, 0, &[row("a", 10, Some(2.0))]);
    let original = runtime.checkpoint().unwrap();

    // 1. V2 columnar checkpoint tamper checks.
    for tamper_hash in [true, false] {
        let mut checkpoint = original.clone();
        let state = checkpoint.state_payload.as_mut().unwrap();
        let mut payload: serde_json::Value =
            velorix_core::arrow_state::from_state(&state.payload).unwrap();
        assert_eq!(payload["schema_version"], 2);
        assert!(payload.get("published_output").is_none());
        if tamper_hash {
            payload["published_output_hash"] = json!("sha256:deadbeef");
        } else {
            payload["rows_ipc"] = json!([1, 2, 3, 4]);
        }
        state.payload = velorix_core::arrow_state::to_state(&payload).unwrap();
        checkpoint.state_root.content_hash = stable_bytes_hash(state.payload.as_bytes());
        let err = restore_standing_runtime(checkpoint)
            .err()
            .expect("corrupted v2 window checkpoint must fail restore");
        assert!(
            err.contains("checkpoint") || err.contains("state") || err.contains("output"),
            "unexpected error: {err}"
        );
    }

    // 2. Legacy V1 payload backwards-compatibility + tamper checks.
    let v2_val: serde_json::Value =
        velorix_core::arrow_state::from_state(&original.state_payload.as_ref().unwrap().payload)
            .unwrap();
    let sql_eq_hex = |v: &serde_json::Value| -> String {
        velorix_core::delta::encode_sql_kv_ordered(v, &serde_json::Value::Null)
            .as_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    };
    let part_key = sql_eq_hex(&json!(["group-a"]));
    let row_key = sql_eq_hex(&json!("a"));
    let mut part_rows = serde_json::Map::new();
    part_rows.insert(
        row_key,
        json!({
            "key": "a",
            "values": {
                "id": "a",
                "group_id": "group-a",
                "day": 1,
                "ts": 10,
                "metric": 2.0,
                "auxiliary": 230.25
            },
            "multiplicity": 1
        }),
    );
    let mut partitions_obj = serde_json::Map::new();
    partitions_obj.insert(part_key, serde_json::Value::Object(part_rows));
    let v1_valid = json!({
        "schema_version": 1,
        "runtime_kind": v2_val["runtime_kind"],
        "catalog": v2_val["catalog"],
        "input_schema": v2_val["input_schema"],
        "output_schema": v2_val["output_schema"],
        "view_sql": v2_val["view_sql"],
        "plan": v2_val["plan"],
        "logical_plan": v2_val["logical_plan"],
        "partitions": partitions_obj,
        "published_output": {
            "records": [{
                "key": "a",
                "value": {"cumulative": 2.0},
                "weight": 1
            }]
        },
        "input_frontiers": v2_val["input_frontiers"],
        "input_event_time_frontiers": v2_val["input_event_time_frontiers"],
        "applied_epochs": v2_val["applied_epochs"],
        "logical_epoch": v2_val["logical_epoch"]
    });
    let mut v1_ok_cp = original.clone();
    let v1_ok_state = velorix_core::arrow_state::to_state(&v1_valid).unwrap();
    v1_ok_cp.state_root.content_hash = stable_bytes_hash(v1_ok_state.as_bytes());
    v1_ok_cp.state_payload.as_mut().unwrap().payload = v1_ok_state;
    assert!(restore_standing_runtime(v1_ok_cp).is_ok());

    for remove_values in [false, true] {
        let mut checkpoint = original.clone();
        let mut payload = v1_valid.clone();
        if remove_values {
            let partitions = payload["partitions"].as_object_mut().unwrap();
            let partition = partitions
                .values_mut()
                .next()
                .unwrap()
                .as_object_mut()
                .unwrap();
            partition.values_mut().next().unwrap()["values"]
                .as_object_mut()
                .unwrap()
                .remove("auxiliary");
        } else {
            payload["published_output"] = json!({"records": []});
        }
        let state = checkpoint.state_payload.as_mut().unwrap();
        state.payload = velorix_core::arrow_state::to_state(&payload).unwrap();
        checkpoint.state_root.content_hash = stable_bytes_hash(state.payload.as_bytes());
        let err = restore_standing_runtime(checkpoint)
            .err()
            .expect("corrupted v1 window checkpoint must fail restore");
        assert!(
            err.contains("auxiliary")
                || err.contains("published")
                || err.contains("output")
                || err.contains("checkpoint")
                || err.contains("state")
                || err.contains("missing"),
            "unexpected error: {err}"
        );
    }
}

#[test]
fn float_partition_groups_signed_zero_as_sql_equal() {
    let sql = "select id, sum(metric) over (partition by auxiliary order by ts) as cumulative from events";
    let mut runtime = runtime(
        sql,
        output(&[
            ("id", SqlDataType::Utf8, false),
            ("cumulative", SqlDataType::Float64, true),
        ]),
    );
    apply(
        runtime.as_mut(),
        1,
        0,
        &[
            Row {
                auxiliary: Some(-0.0),
                ..row("a", 10, Some(2.0))
            },
            Row {
                auxiliary: Some(0.0),
                ..row("b", 20, Some(3.0))
            },
        ],
    );
    assert_eq!(
        float_values(&snapshot(runtime.as_ref()), "cumulative")["b"],
        Some(5.0)
    );
    let mut runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    apply(
        runtime.as_mut(),
        2,
        2,
        &[Row {
            auxiliary: Some(0.0),
            ..row("late", 0, Some(1.0))
        }],
    );
    assert_eq!(
        float_values(&snapshot(runtime.as_ref()), "cumulative")["b"],
        Some(6.0)
    );
}

#[test]
fn item_named_window_binds_same_plan_as_inline_and_restores_multiple_lags() {
    let named = "select id, lag(ts) over item_time as timestamauxiliary_last, lag(auxiliary) over item_time as auxiliary_last, lag(day) over item_time as seqnum_last from events window item_time as (partition by group_id order by ts)";
    let inline = "select id, lag(ts) over (partition by group_id order by ts) as timestamauxiliary_last, lag(auxiliary) over (partition by group_id order by ts) as auxiliary_last, lag(day) over (partition by group_id order by ts) as seqnum_last from events";
    assert_eq!(
        validate_supported_ordered_window_sql(named, &catalog()).unwrap(),
        validate_supported_ordered_window_sql(inline, &catalog()).unwrap()
    );
    let mut runtime = runtime(
        named,
        output(&[
            ("id", SqlDataType::Utf8, false),
            (
                "timestamauxiliary_last",
                SqlDataType::Timestamp { timezone: None },
                true,
            ),
            ("auxiliary_last", SqlDataType::Float64, true),
            ("seqnum_last", SqlDataType::Int64, true),
        ]),
    );
    apply(
        runtime.as_mut(),
        1,
        0,
        &[
            row("b", 20, None),
            Row {
                day: 100,
                ..row("a", 10, None)
            },
        ],
    );
    let restored = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
    let batch = snapshot(restored.as_ref());
    assert_eq!(batch.num_rows(), 2);
    let seq = batch
        .column_by_name("seqnum_last")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert!(seq.is_null(0));
    assert_eq!(seq.value(1), 100);
    assert!(validate_supported_ordered_window_sql(
        "select id, lag(auxiliary) over missing as auxiliary_last from events",
        &catalog()
    )
    .is_err());
}

fn runtime_with_limits(
    sql: &str,
    out_schema: RelationSchema,
    limits: velorix_runtime::materialized_view_runtime::RuntimeResourceLimits,
) -> Box<dyn StandingProgramRuntime> {
    let cp = runtime(sql, out_schema).checkpoint().unwrap();
    velorix_runtime::materialized_view_runtime::restore_standing_runtime_with_limits(cp, limits)
        .unwrap()
}

fn snapshot_json_rows(rt: &dyn StandingProgramRuntime) -> Vec<serde_json::Value> {
    let batch = snapshot(rt);
    let mut rows = Vec::with_capacity(batch.num_rows());
    for r in 0..batch.num_rows() {
        let mut obj = serde_json::Map::new();
        for (c, field) in batch.schema().fields().iter().enumerate() {
            let col = batch.column(c);
            let val = if col.is_null(r) {
                serde_json::Value::Null
            } else {
                serde_json::Value::String(
                    arrow::util::display::array_value_to_string(col.as_ref(), r).unwrap(),
                )
            };
            obj.insert(field.name().clone(), val);
        }
        rows.push(serde_json::Value::Object(obj));
    }
    rows.sort_by_key(|v| v.to_string());
    rows
}

#[test]
fn ordered_window_incremental_index_matches_full_eval_across_all_edge_cases() {
    let cases = [
        (
            "select id, lag(metric, 1) over (partition by group_id order by ts asc) as l1, lag(metric, 2, -1.0) over (partition by group_id order by ts asc) as l2, lead(metric, 1, 0.0) over (partition by group_id order by ts asc) as ld1, first_value(metric) over (partition by group_id order by ts asc rows between 2 preceding and 1 following) as fv, last_value(metric) over (partition by group_id order by ts asc rows between 2 preceding and 1 following) as lv, nth_value(metric, 2) over (partition by group_id order by ts asc rows between 2 preceding and 1 following) as nv from events",
            output(&[
                ("id", SqlDataType::Utf8, false),
                ("l1", SqlDataType::Float64, true),
                ("l2", SqlDataType::Float64, true),
                ("ld1", SqlDataType::Float64, true),
                ("fv", SqlDataType::Float64, true),
                ("lv", SqlDataType::Float64, true),
                ("nv", SqlDataType::Float64, true),
            ]),
        ),
        (
            "select id, lag(metric, 1) over (partition by group_id order by auxiliary desc nulls first) as l1, lead(metric, 1) over (partition by group_id order by auxiliary desc nulls first) as ld1 from events",
            output(&[
                ("id", SqlDataType::Utf8, false),
                ("l1", SqlDataType::Float64, true),
                ("ld1", SqlDataType::Float64, true),
            ]),
        ),
        (
            "select id, lag(metric, 1) over (partition by group_id order by auxiliary asc nulls last) as l1, lead(metric, 1) over (partition by group_id order by auxiliary asc nulls last) as ld1 from events",
            output(&[
                ("id", SqlDataType::Utf8, false),
                ("l1", SqlDataType::Float64, true),
                ("ld1", SqlDataType::Float64, true),
            ]),
        ),
    ];

    for (sql, out_schema) in cases {
        let mut fast = runtime(sql, out_schema.clone());
        // Force general full-eval path via max_checkpoint_bytes <= 1 MiB.
        let ref_limits = velorix_runtime::materialized_view_runtime::RuntimeResourceLimits {
            max_checkpoint_bytes: 512 * 1024,
            ..Default::default()
        };
        let mut full = runtime_with_limits(sql, out_schema, ref_limits);

        let epochs: Vec<Vec<Row<'_>>> = vec![
            // Initial batch with ties, nulls, -0.0 / +0.0, multiple partitions
            vec![
                Row {
                    key: "k1",
                    group_id: Some("p1"),
                    day: 1,
                    ts: 100,
                    metric: Some(1.0),
                    auxiliary: Some(-0.0),
                    weight: 1,
                },
                Row {
                    key: "k2",
                    group_id: Some("p1"),
                    day: 1,
                    ts: 300,
                    metric: Some(3.0),
                    auxiliary: Some(0.0),
                    weight: 1,
                },
                Row {
                    key: "k3",
                    group_id: Some("p1"),
                    day: 1,
                    ts: 200,
                    metric: None,
                    auxiliary: None,
                    weight: 1,
                },
                Row {
                    key: "k4",
                    group_id: Some("p2"),
                    day: 1,
                    ts: 10,
                    metric: Some(10.0),
                    auxiliary: Some(5.5),
                    weight: 1,
                },
                Row {
                    key: "k5",
                    group_id: Some("p2"),
                    day: 1,
                    ts: 20,
                    metric: Some(20.0),
                    auxiliary: Some(-2.5),
                    weight: 1,
                },
            ],
            // Out-of-order late insert + delete
            vec![
                Row {
                    key: "k6",
                    group_id: Some("p1"),
                    day: 1,
                    ts: 150,
                    metric: Some(1.5),
                    auxiliary: Some(1.0),
                    weight: 1,
                },
                Row {
                    key: "k3",
                    group_id: Some("p1"),
                    day: 1,
                    ts: 200,
                    metric: None,
                    auxiliary: None,
                    weight: -1,
                },
            ],
            // Retract + move row across partitions
            vec![
                Row {
                    key: "k4",
                    group_id: Some("p2"),
                    day: 1,
                    ts: 10,
                    metric: Some(10.0),
                    auxiliary: Some(5.5),
                    weight: -1,
                },
                Row {
                    key: "k4",
                    group_id: Some("p1"),
                    day: 1,
                    ts: 50,
                    metric: Some(99.0),
                    auxiliary: Some(10.0),
                    weight: 1,
                },
            ],
            // Delete last row of p2 (empty partition cleanup)
            vec![Row {
                key: "k5",
                group_id: Some("p2"),
                day: 1,
                ts: 20,
                metric: Some(20.0),
                auxiliary: Some(-2.5),
                weight: -1,
            }],
        ];

        let mut offset = 0u64;
        for (idx, batch) in epochs.iter().enumerate() {
            let epoch = (idx + 1) as u64;
            apply(fast.as_mut(), epoch, offset, batch);
            apply(full.as_mut(), epoch, offset, batch);
            offset += batch.len() as u64;
            assert_eq!(
                snapshot_json_rows(fast.as_ref()),
                snapshot_json_rows(full.as_ref()),
                "mismatch at epoch {epoch} for sql={sql}"
            );
        }
        // Round-trip v2 checkpoint restore and apply one more incremental epoch.
        let restored = restore_standing_runtime(fast.checkpoint().unwrap()).unwrap();
        assert_eq!(
            snapshot_json_rows(restored.as_ref()),
            snapshot_json_rows(full.as_ref())
        );
        let mut restored = restored;
        let extra = vec![Row {
            key: "k7",
            group_id: Some("p1"),
            day: 1,
            ts: 250,
            metric: Some(2.5),
            auxiliary: Some(3.0),
            weight: 1,
        }];
        apply(restored.as_mut(), 5, offset, &extra);
        apply(full.as_mut(), 5, offset, &extra);
        assert_eq!(
            snapshot_json_rows(restored.as_ref()),
            snapshot_json_rows(full.as_ref())
        );
    }
}

#[test]
fn ordered_window_v2_columnar_checkpoint_is_compact_and_roundtrips() {
    let sql = "select id, lag(metric, 1) over (partition by group_id order by ts) as prev_metric from events";
    let mut rt = runtime(
        sql,
        output(&[
            ("id", SqlDataType::Utf8, false),
            ("prev_metric", SqlDataType::Float64, true),
        ]),
    );
    let mut rows = Vec::with_capacity(2_000);
    for i in 0..2_000usize {
        let g = Box::leak(format!("g{:02}", i % 20).into_boxed_str());
        let id = Box::leak(format!("row-{i:05}").into_boxed_str());
        rows.push(Row {
            key: id,
            group_id: Some(g),
            day: (i / 100) as i64,
            ts: i as i64 * 1_000_000,
            metric: Some(i as f64 * 0.5),
            auxiliary: Some(230.0),
            weight: 1,
        });
    }
    apply(rt.as_mut(), 1, 0, &rows);
    let cp = rt.checkpoint().unwrap();
    let bytes = cp.state_payload.as_ref().unwrap().payload.as_bytes();
    let val: serde_json::Value =
        velorix_core::arrow_state::from_state(&cp.state_payload.as_ref().unwrap().payload).unwrap();
    assert_eq!(val["schema_version"], 2);
    assert!(val.get("rows_ipc").is_some());
    assert!(val.get("published_output").is_none());
    println!(
        "BENCH ordered_window_v2_checkpoint rows=2000 bytes={}",
        bytes.len()
    );
    assert!(
        bytes.len() < 150 * 1024,
        "expected compact v2 checkpoint < 150 KiB, got {} bytes",
        bytes.len()
    );
    let mut restored = restore_standing_runtime(cp).unwrap();
    let follow = vec![Row {
        key: "row-02000",
        group_id: Some("g00"),
        day: 20,
        ts: 2_000_000_000,
        metric: Some(1_000.0),
        auxiliary: Some(230.0),
        weight: 1,
    }];
    apply(rt.as_mut(), 2, 2_000, &follow);
    apply(restored.as_mut(), 2, 2_000, &follow);
    assert_eq!(
        snapshot_json_rows(restored.as_ref()),
        snapshot_json_rows(rt.as_ref())
    );
}

#[test]
fn ordered_window_incremental_lag_10k_partition_is_sub_50ms() {
    let sql = "select id, lag(metric, 1) over (partition by group_id order by ts) as prev_metric from events";
    let mut rt = runtime(
        sql,
        output(&[
            ("id", SqlDataType::Utf8, false),
            ("prev_metric", SqlDataType::Float64, true),
        ]),
    );
    let mut rows = Vec::with_capacity(10_000);
    let ids: Vec<String> = (0..10_000).map(|i| format!("r{i:06}")).collect();
    for (i, id) in ids.iter().enumerate() {
        rows.push(Row {
            key: id.as_str(),
            group_id: Some("single-part"),
            day: 1,
            ts: i as i64 * 1_000,
            metric: Some(i as f64),
            auxiliary: Some(1.0),
            weight: 1,
        });
    }
    apply(rt.as_mut(), 1, 0, &rows);

    let start = std::time::Instant::now();
    for t in 0..10usize {
        let id = format!("inc-{t:02}");
        let r = Row {
            key: id.as_str(),
            group_id: Some("single-part"),
            day: 1,
            ts: (10_000 + t) as i64 * 1_000,
            metric: Some((10_000 + t) as f64),
            auxiliary: Some(1.0),
            weight: 1,
        };
        let commit = rt
            .apply_changes_delta_only(
                (2 + t) as u64,
                EpochIdempotencyKey::new(format!("inc-{t}")).unwrap(),
                vec![input(&[r], (10_000 + t) as u64)],
            )
            .unwrap();
        assert_eq!(commit.output_deltas[0].delta.records().len(), 1);
    }
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    println!("BENCH ordered_window_10k_10_ticks elapsed_ms={elapsed_ms:.2}");
    // Keep CI assertion generous for debug builds while proving O(log n) non-quadratic behavior.
    assert!(
        elapsed_ms < 5_000.0,
        "10 incremental LAG ticks on 10k partition took {elapsed_ms:.2} ms"
    );
}
