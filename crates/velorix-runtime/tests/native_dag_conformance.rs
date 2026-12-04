use std::{collections::BTreeMap, error::Error, sync::Arc};

use arrow::{
    array::{Array, ArrayRef, Float64Array, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use datafusion::{datasource::MemTable, prelude::SessionContext};
use velorix_core::{
    relation::{
        ArrowPhysicalTypeV1, RelationColumnV1, RelationOperationV1, RelationSemanticRoleV1,
        VelorixLogicalTypeV1, VelorixRelationCatalogV1, VelorixRelationSchemaV1,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
    },
    standing_program::{
        BuiltinRuntimeIdentity, EpochIdempotencyKey, NativeCodePolicy, RelationInputBatch,
        ScopedViewId, SnapshotPageRequest, StandingProgramIdentity, StandingProgramRuntime,
    },
    view_contract::{catalog_input_relation_schema, stable_bytes_hash, RelationSchema},
    view_plan::{
        generic_dag::infer_generic_dag_output_columns, lower_supported_sql_to_logical_plan,
        VelorixLogicalViewExecutionV1,
    },
};
use velorix_runtime::materialized_view_runtime::{
    create_standing_runtime_with_logical_plan_and_catalogs, restore_standing_runtime,
    validate_native_dag_capability, RuntimeResourceLimits, CRATE_NAME,
};

type TestResult = Result<(), Box<dyn Error + Send + Sync>>;
type Row = (Option<&'static str>, Option<i64>);
type Change = (Row, i64);

fn catalog() -> VelorixRelationCatalogV1 {
    let column =
        |name: &str, ordinal, logical_type, physical_arrow_type, nullable, semantic_role| {
            RelationColumnV1 {
                column_id: name.into(),
                name: name.into(),
                ordinal,
                logical_type,
                physical_arrow_type,
                nullable,
                semantic_role,
            }
        };
    VelorixRelationCatalogV1::from_relation_schema(
        VelorixRelationSchemaV1 {
            relation_id: "measurements".into(),
            relation_name: "measurements".into(),
            relation_version: "v1".into(),
            columns: vec![
                column(
                    "g",
                    0,
                    VelorixLogicalTypeV1::Utf8,
                    ArrowPhysicalTypeV1::Utf8,
                    true,
                    RelationSemanticRoleV1::Value,
                ),
                column(
                    "v",
                    1,
                    VelorixLogicalTypeV1::Int64,
                    ArrowPhysicalTypeV1::Int64,
                    true,
                    RelationSemanticRoleV1::Value,
                ),
                column(
                    "weight",
                    2,
                    VelorixLogicalTypeV1::Int64,
                    ArrowPhysicalTypeV1::Int64,
                    false,
                    RelationSemanticRoleV1::Weight,
                ),
            ],
            primary_key_column_ids: vec![],
            weight_column_id: "weight".into(),
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
        },
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap()
}

// Negative weights represent internal corrections, not a public DELETE endpoint.
fn batch(changes: &[Change], weighted: bool) -> RecordBatch {
    let mut fields = vec![
        Field::new("g", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
    ];
    let mut arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(
            changes.iter().map(|(row, _)| row.0).collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(
            changes.iter().map(|(row, _)| row.1).collect::<Vec<_>>(),
        )),
    ];
    if weighted {
        fields.push(Field::new("weight", DataType::Int64, false));
        arrays.push(Arc::new(Int64Array::from(
            changes
                .iter()
                .map(|(_, weight)| *weight)
                .collect::<Vec<_>>(),
        )));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Cell {
    Null,
    Text(String),
    Int(i64),
    Float(u64),
}

fn bag(batches: &[RecordBatch], omit_mean: bool) -> BTreeMap<Vec<Cell>, usize> {
    let mut rows = BTreeMap::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let cells = batch
                .columns()
                .iter()
                .enumerate()
                .filter(|(index, _)| !omit_mean || batch.schema().field(*index).name() != "mean")
                .map(|(_, array)| array)
                .map(|array| {
                    if array.is_null(row) {
                        return Cell::Null;
                    }
                    match array.data_type() {
                        DataType::Utf8 => Cell::Text(
                            array
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .unwrap()
                                .value(row)
                                .to_owned(),
                        ),
                        DataType::Int64 => Cell::Int(
                            array
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap()
                                .value(row),
                        ),
                        DataType::Float64 => Cell::Float(
                            array
                                .as_any()
                                .downcast_ref::<Float64Array>()
                                .unwrap()
                                .value(row)
                                .to_bits(),
                        ),
                        other => panic!("unexpected output type {other:?}"),
                    }
                })
                .collect();
            *rows.entry(cells).or_insert(0) += 1;
        }
    }
    rows
}

fn identity(
    sql: &str,
    catalog: &VelorixRelationCatalogV1,
    output: &RelationSchema,
) -> StandingProgramIdentity {
    StandingProgramIdentity {
        tenant_id: "conformance".into(),
        program_id: "native-dag".into(),
        view_ids: vec!["view".into()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: catalog.schema_fingerprint.to_string(),
        output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&[output]).unwrap()),
        planner_identity: "velorix-logical-view-planner@1".into(),
        builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
            name: CRATE_NAME.into(),
            version: env!("CARGO_PKG_VERSION").into(),
        }],
        runtime_capabilities: vec!["materialized-view-runtime-v1".into()],
        runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
        checkpoint_codec_identity: "velorix-materialized-view-state-v1".into(),
        native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
    }
}

async fn compare(
    sql: &str,
    runtime: &(dyn StandingProgramRuntime + Send),
    source: &[Row],
    epoch: u64,
) -> TestResult {
    let context = SessionContext::new();
    let input = batch(
        &source.iter().map(|row| (*row, 1)).collect::<Vec<_>>(),
        false,
    );
    context.register_table(
        "measurements",
        Arc::new(MemTable::try_new(input.schema(), vec![vec![input]])?),
    )?;
    let frame = context.sql(sql).await?;
    let expected_schema = frame.schema().as_arrow().clone();
    let expected = frame.collect().await?;
    let actual = runtime.materialized_view_page(
        ScopedViewId {
            tenant_id: "conformance".into(),
            program_id: "native-dag".into(),
            view_id: "view".into(),
        },
        SnapshotPageRequest {
            committed_epoch: Some(epoch),
            page_token: None,
            max_rows: None,
        },
    )?;
    assert!(
        !actual.batches.is_empty(),
        "runtime must return an output schema"
    );
    for batch in &actual.batches {
        let schema = batch.schema();
        assert_eq!(schema.as_ref(), &expected_schema, "complete Arrow schema");

        assert_eq!(schema.fields().len(), expected_schema.fields().len());
        for (got, want) in schema.fields().iter().zip(expected_schema.fields()) {
            assert_eq!(got.name(), want.name());
            assert_eq!(got.data_type(), want.data_type(), "type of {}", want.name());
            assert_eq!(
                got.is_nullable(),
                want.is_nullable(),
                "nullability of {}",
                want.name()
            );
        }
    }
    let has_mean = expected_schema
        .fields()
        .iter()
        .any(|field| field.name() == "mean");
    assert_eq!(
        bag(&actual.batches, has_mean),
        bag(&expected, has_mean),
        "oracle mismatch at epoch {epoch}: {sql}"
    );
    if has_mean {
        let mut means = BTreeMap::new();
        for batch in &actual.batches {
            let group = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let avg = batch
                .column_by_name("mean")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let key = (!group.is_null(row)).then(|| group.value(row).to_owned());
                let value = (!avg.is_null(row)).then(|| avg.value(row).to_bits());
                assert!(means.insert(key, value).is_none());
            }
        }
        let mut exact = BTreeMap::new();
        if source.iter().any(|row| row.0 == Some("cancel")) {
            exact.insert(
                Some("cancel".to_owned()),
                Some(if epoch < 3 {
                    0x3fd5555555555555
                } else {
                    1.0_f64.to_bits()
                }),
            );
            if epoch == 1 {
                let oracle_mean = expected[0]
                    .column_by_name("mean")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                assert_eq!(
                    oracle_mean.value(0).to_bits(),
                    0.0_f64.to_bits(),
                    "recorded DataFusion cancellation behavior"
                );
            }
        } else if source.iter().any(|row| row.0 == Some("round")) {
            exact.insert(
                Some("round".to_owned()),
                Some(3_002_399_751_580_331.0_f64.to_bits()),
            );
        } else {
            exact.insert(
                Some("a".to_owned()),
                Some(if epoch < 3 {
                    4.0_f64.to_bits()
                } else {
                    6.0_f64.to_bits()
                }),
            );
            exact.insert(
                Some("b".to_owned()),
                Some(if epoch == 1 {
                    9.0_f64.to_bits()
                } else {
                    3.0_f64.to_bits()
                }),
            );
            exact.insert(
                None,
                if epoch < 3 {
                    None
                } else {
                    Some((-2.0_f64).to_bits())
                },
            );
        }
        assert_eq!(means, exact, "exact integer AVG oracle at epoch {epoch}");
    }
    Ok(())
}

async fn run(sql: &str, phases: Vec<Vec<Change>>) -> TestResult {
    let catalog = catalog();
    let catalogs = vec![catalog.clone()];
    let mut output = RelationSchema {
        relation_id: "view".into(),
        relation_name: "view".into(),
        relation_version: "v1".into(),
        schema_fingerprint: String::new(),
        columns: infer_generic_dag_output_columns(sql, &catalogs)?,
        primary_key: vec![],
    };
    output.schema_fingerprint = stable_bytes_hash(&serde_json::to_vec(&(
        &output.relation_id,
        &output.relation_name,
        &output.relation_version,
        &output.columns,
        &output.primary_key,
    ))?);
    let input_schemas = vec![catalog_input_relation_schema(&catalog)?];
    let plan = lower_supported_sql_to_logical_plan(sql, &catalogs, &output)?;
    assert!(
        matches!(
            &plan.execution,
            VelorixLogicalViewExecutionV1::NativeDag { .. }
        ),
        "SQL did not select NativeDag"
    );
    validate_native_dag_capability(&plan, &catalogs, &output, RuntimeResourceLimits::default())?;
    let identity = identity(sql, &catalog, &output);
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        &catalogs,
        plan,
        &input_schemas,
        std::slice::from_ref(&output),
    )?;
    let mut source = Vec::new();
    let mut offset = 0;
    for (index, changes) in phases.iter().enumerate() {
        if index == 2 {
            runtime = restore_standing_runtime(runtime.checkpoint()?)?;
        }
        for (row, weight) in changes {
            if *weight > 0 {
                for _ in 0..*weight {
                    source.push(*row);
                }
            } else {
                for _ in 0..(-*weight) {
                    let position = source
                        .iter()
                        .position(|value| value == row)
                        .expect("retracted row exists");
                    source.remove(position);
                }
            }
        }
        let end = offset + changes.len() as u64;
        let input = RelationInputBatch::source_relation(
            "measurements".into(),
            "v1".into(),
            "measurement-stream".into(),
            0,
            catalog.schema_fingerprint.to_string(),
            offset,
            end,
            None,
            vec![batch(changes, true)],
        );
        let epoch = index as u64 + 1;
        runtime.apply_changes(
            epoch,
            EpochIdempotencyKey::new(format!("epoch-{epoch}"))?,
            vec![input],
        )?;
        offset = end;
        compare(sql, runtime.as_ref(), &source, epoch).await?;
    }
    Ok(())
}

fn phases() -> Vec<Vec<Change>> {
    vec![
        vec![
            ((Some("a"), Some(4)), 2),
            ((Some("a"), None), 1),
            ((Some("b"), Some(9)), 1),
            ((None, None), 1),
        ],
        vec![
            ((Some("a"), Some(4)), -1),
            ((Some("b"), Some(9)), -1),
            ((Some("b"), Some(3)), 1),
        ],
        vec![
            ((Some("a"), Some(7)), 2),
            ((None, None), -1),
            ((None, Some(-2)), 1),
        ],
    ]
}

const MIXED: &str = "SELECT g, COUNT(*) AS n, COUNT(v) AS measured, SUM(v) AS s, MIN(v) AS lo, MAX(v) AS hi, AVG(v) AS mean FROM (SELECT g, v FROM measurements UNION ALL SELECT g, v FROM measurements) u GROUP BY g";

#[tokio::test]
async fn integer_avg_rounds_exact_rational_once() -> TestResult {
    run(
        MIXED,
        vec![
            vec![
                ((Some("round"), Some(9_007_199_254_740_992)), 1),
                ((Some("round"), Some(1)), 1),
                ((Some("round"), Some(0)), 1),
            ],
            vec![
                ((Some("round"), Some(0)), -1),
                ((Some("round"), Some(0)), 1),
            ],
            vec![
                ((Some("round"), Some(1)), -1),
                ((Some("round"), Some(1)), 1),
            ],
        ],
    )
    .await
}

#[tokio::test]
async fn mixed_aggregates_over_union_match_independent_oracles_after_restore() -> TestResult {
    run(MIXED, phases()).await
}

#[tokio::test]
async fn nested_sum_of_group_sums_matches_datafusion_after_restore() -> TestResult {
    run(
        "SELECT SUM(s) AS total FROM (SELECT g, SUM(v) AS s FROM measurements GROUP BY g) t",
        phases(),
    )
    .await
}

#[tokio::test]
async fn integer_avg_cancellation_uses_exact_oracle_and_records_datafusion_difference() -> TestResult
{
    run(
        MIXED,
        vec![
            vec![
                ((Some("cancel"), Some(9_007_199_254_740_992)), 1),
                ((Some("cancel"), Some(1)), 1),
                ((Some("cancel"), Some(-9_007_199_254_740_992)), 1),
            ],
            vec![
                ((Some("cancel"), Some(1)), -1),
                ((Some("cancel"), Some(1)), 1),
            ],
            vec![
                ((Some("cancel"), Some(1)), -1),
                ((Some("cancel"), Some(3)), 1),
            ],
        ],
    )
    .await
}
