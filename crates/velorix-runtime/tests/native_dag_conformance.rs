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

#[path = "native_dag_conformance/in_mark.rs"]
mod in_mark;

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
    Decimal(i128, u8, i8),
    UInt(u64),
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
                        DataType::Int32 => Cell::Int(i64::from(
                            array
                                .as_any()
                                .downcast_ref::<arrow::array::Int32Array>()
                                .unwrap()
                                .value(row),
                        )),
                        DataType::UInt32 => Cell::UInt(u64::from(
                            array
                                .as_any()
                                .downcast_ref::<arrow::array::UInt32Array>()
                                .unwrap()
                                .value(row),
                        )),
                        DataType::UInt64 => Cell::UInt(
                            array
                                .as_any()
                                .downcast_ref::<arrow::array::UInt64Array>()
                                .unwrap()
                                .value(row),
                        ),
                        DataType::Int64 => Cell::Int(
                            array
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap()
                                .value(row),
                        ),
                        DataType::Decimal128(p, s) => Cell::Decimal(
                            array
                                .as_any()
                                .downcast_ref::<arrow::array::Decimal128Array>()
                                .unwrap()
                                .value(row),
                            *p,
                            *s,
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

fn df_dag_catalog(
    id: &str,
    cols: &[(&str, ArrowPhysicalTypeV1, bool)],
) -> VelorixRelationCatalogV1 {
    let mut schema_cols: Vec<RelationColumnV1> = cols
        .iter()
        .enumerate()
        .map(|(idx, (name, ty, nullable))| RelationColumnV1 {
            column_id: (*name).to_owned(),
            name: (*name).to_owned(),
            ordinal: idx as u32,
            logical_type: match ty {
                ArrowPhysicalTypeV1::Utf8 => VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Int32 => VelorixLogicalTypeV1::Int32,
                ArrowPhysicalTypeV1::Int64 => VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Float64 => VelorixLogicalTypeV1::Float64,
                ArrowPhysicalTypeV1::Decimal128 { precision, scale } => {
                    VelorixLogicalTypeV1::Decimal {
                        precision: *precision,
                        scale: *scale,
                    }
                }
                _ => unreachable!(),
            },
            physical_arrow_type: ty.clone(),
            nullable: *nullable,
            semantic_role: RelationSemanticRoleV1::Value,
        })
        .collect();
    schema_cols.push(RelationColumnV1 {
        column_id: "velorix_weight".to_owned(),
        name: "velorix_weight".to_owned(),
        ordinal: schema_cols.len() as u32,
        logical_type: VelorixLogicalTypeV1::Int64,
        physical_arrow_type: ArrowPhysicalTypeV1::Int64,
        nullable: false,
        semantic_role: RelationSemanticRoleV1::Weight,
    });
    VelorixRelationCatalogV1::from_relation_schema(
        VelorixRelationSchemaV1 {
            relation_id: id.to_owned(),
            relation_name: id.to_owned(),
            relation_version: "v1".to_owned(),
            columns: schema_cols,
            primary_key_column_ids: Vec::new(),
            weight_column_id: "velorix_weight".to_owned(),
            allowed_operations: vec![RelationOperationV1::Insert],
            event_time_column_id: None,
        },
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.to_owned(),
    )
    .unwrap()
}

#[tokio::test]
async fn datafusion_generic_dag_joins_cte_union_distinct_match_oracle_and_restore() -> TestResult {
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;

    let customers = df_dag_catalog(
        "customers",
        &[
            ("cid", ArrowPhysicalTypeV1::Int64, true),
            ("region", ArrowPhysicalTypeV1::Utf8, false),
        ],
    );
    let orders = df_dag_catalog(
        "orders",
        &[
            ("cid", ArrowPhysicalTypeV1::Int64, true),
            ("amount", ArrowPhysicalTypeV1::Int64, false),
        ],
    );
    let catalogs = vec![customers.clone(), orders.clone()];
    let input_schemas: Vec<RelationSchema> = catalogs
        .iter()
        .map(|c| catalog_input_relation_schema(c).unwrap())
        .collect();

    let queries = [
        // INNER JOIN + CTE + DataFusion string/CASE expression + GROUP BY + HAVING
        "WITH big_orders AS (SELECT cid, amount FROM orders WHERE amount >= 10) \
         SELECT UPPER(c.region) AS region, SUM(CASE WHEN o.amount > 20 THEN o.amount ELSE 0 END) AS big_sum, COUNT(*) AS cnt \
         FROM customers c INNER JOIN big_orders o ON c.cid = o.cid \
         GROUP BY UPPER(c.region) HAVING COUNT(*) >= 1",
        // LEFT JOIN (tests 0 <-> positive transitions & NULL join keys)
        "SELECT c.cid AS cid, c.region AS region, o.amount AS amount FROM customers c LEFT JOIN orders o ON c.cid = o.cid",
        // FULL OUTER JOIN
        "SELECT COALESCE(c.cid, o.cid) AS cid, c.region AS region, o.amount AS amount FROM customers c FULL OUTER JOIN orders o ON c.cid = o.cid",
        // LEFT SEMI / LEFT ANTI
        "SELECT c.cid AS cid, c.region AS region FROM customers c LEFT SEMI JOIN orders o ON c.cid = o.cid",
        "SELECT c.cid AS cid, c.region AS region FROM customers c LEFT ANTI JOIN orders o ON c.cid = o.cid",
        // UNION DISTINCT + SELECT DISTINCT
        "SELECT region FROM customers UNION SELECT region FROM customers WHERE region = 'north'",
    ];

    let mk_cust_batch = |rows: &[(Option<i64>, &str, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("cid", DataType::Int64, true),
                Field::new("region", DataType::Utf8, false),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    let mk_ord_batch = |rows: &[(Option<i64>, i64, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("cid", DataType::Int64, true),
                Field::new("amount", DataType::Int64, false),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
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
        .unwrap()
    };

    for (q_idx, sql) in queries.iter().enumerate() {
        let view_id = format!("df_dag_view_{q_idx}");
        let logical =
            try_plan_datafusion_generic_dag_view(sql, &catalogs, &view_id, Default::default())
                .await?
                .expect("query must plan via DataFusion generic DAG");
        let output_schema = match &logical.execution {
            velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
                plan.output_schema.clone()
            }
            _ => panic!("expected NativeDag"),
        };
        let identity = StandingProgramIdentity {
            tenant_id: "tenant".to_owned(),
            program_id: format!("program_{q_idx}"),
            view_ids: vec![view_id.clone()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: stable_bytes_hash(&serde_json::to_vec(&input_schemas).unwrap()),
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
        let uses_orders = logical
            .input_relations
            .iter()
            .any(|r| r.relation_id == "orders");
        let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
            &identity,
            &catalogs,
            logical,
            &input_schemas,
            std::slice::from_ref(&output_schema),
        )?;

        // Epoch 1: insert customers (including NULL cid) and orders (cid=1 matches, cid=3 unmatched)
        let e1_c = vec![
            (Some(1), "north", 1),
            (Some(2), "south", 1),
            (None, "west", 1),
        ];
        let e1_o = vec![(Some(1), 25, 1), (Some(3), 15, 1), (None, 30, 1)];
        let e1_batches = if uses_orders {
            vec![
                RelationInputBatch {
                    encoding:
                        velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                    relation_id: "customers".to_owned(),
                    relation_version: "v1".to_owned(),
                    stream_id: "s1".to_owned(),
                    partition_id: 0,
                    schema_fingerprint: customers.schema_fingerprint.to_string(),
                    start_offset_inclusive: 0,
                    end_offset_exclusive: 3,
                    event_time_watermark: None,
                    batches: vec![mk_cust_batch(&e1_c)],
                },
                RelationInputBatch {
                    encoding:
                        velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                    relation_id: "orders".to_owned(),
                    relation_version: "v1".to_owned(),
                    stream_id: "s2".to_owned(),
                    partition_id: 0,
                    schema_fingerprint: orders.schema_fingerprint.to_string(),
                    start_offset_inclusive: 0,
                    end_offset_exclusive: 3,
                    event_time_watermark: None,
                    batches: vec![mk_ord_batch(&e1_o)],
                },
            ]
        } else {
            vec![RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "customers".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "s1".to_owned(),
                partition_id: 0,
                schema_fingerprint: customers.schema_fingerprint.to_string(),
                start_offset_inclusive: 0,
                end_offset_exclusive: 3,
                event_time_watermark: None,
                batches: vec![mk_cust_batch(&e1_c)],
            }]
        };
        runtime.apply_changes(1, EpochIdempotencyKey::new("e1").unwrap(), e1_batches)?;

        // Checkpoint & restore, then Epoch 2: retract order cid=1 (1->0 match transition!), insert order cid=2 (0->1 match transition!)
        let cp = runtime.checkpoint()?;
        let mut restored = restore_standing_runtime(cp)?;
        if uses_orders {
            restored.apply_changes(
                2,
                EpochIdempotencyKey::new("e2").unwrap(),
                vec![RelationInputBatch {
                    encoding:
                        velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                    relation_id: "orders".to_owned(),
                    relation_version: "v1".to_owned(),
                    stream_id: "s2".to_owned(),
                    partition_id: 0,
                    schema_fingerprint: orders.schema_fingerprint.to_string(),
                    start_offset_inclusive: 3,
                    end_offset_exclusive: 5,
                    event_time_watermark: None,
                    batches: vec![mk_ord_batch(&[(Some(1), 25, -1), (Some(2), 30, 1)])],
                }],
            )?;
        } else {
            restored.apply_changes(
                2,
                EpochIdempotencyKey::new("e2").unwrap(),
                vec![RelationInputBatch {
                    encoding:
                        velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                    relation_id: "customers".to_owned(),
                    relation_version: "v1".to_owned(),
                    stream_id: "s1".to_owned(),
                    partition_id: 0,
                    schema_fingerprint: customers.schema_fingerprint.to_string(),
                    start_offset_inclusive: 3,
                    end_offset_exclusive: 4,
                    event_time_watermark: None,
                    batches: vec![mk_cust_batch(&[(None, "west", -1)])],
                }],
            )?;
        }

        // Oracle verification via DataFusion MemTable on final state
        let final_c = if uses_orders {
            mk_cust_batch(&[
                (Some(1), "north", 1),
                (Some(2), "south", 1),
                (None, "west", 1),
            ])
        } else {
            mk_cust_batch(&[(Some(1), "north", 1), (Some(2), "south", 1)])
        };
        let final_o = mk_ord_batch(&[(Some(3), 15, 1), (None, 30, 1), (Some(2), 30, 1)]);
        let ctx = SessionContext::new();
        ctx.register_table(
            "customers",
            Arc::new(MemTable::try_new(
                final_c.schema().project(&[0, 1])?.into(),
                vec![vec![final_c.project(&[0, 1])?]],
            )?),
        )?;
        ctx.register_table(
            "orders",
            Arc::new(MemTable::try_new(
                final_o.schema().project(&[0, 1])?.into(),
                vec![vec![final_o.project(&[0, 1])?]],
            )?),
        )?;
        let expected_batches = ctx.sql(sql).await?.collect().await?;
        let actual_page = restored.materialized_view_page(
            ScopedViewId {
                tenant_id: "tenant".to_owned(),
                program_id: format!("program_{q_idx}"),
                view_id,
            },
            SnapshotPageRequest::default(),
        )?;
        assert_eq!(
            bag(&actual_page.batches, false),
            bag(&expected_batches, false),
            "oracle mismatch for query {q_idx}: {sql}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn phase2_mv_sql_expansion_matches_datafusion_oracle_and_restore() -> TestResult {
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;

    let metrics = df_dag_catalog(
        "metrics",
        &[
            ("grp", ArrowPhysicalTypeV1::Utf8, true),
            ("cat", ArrowPhysicalTypeV1::Utf8, false),
            ("v_i32", ArrowPhysicalTypeV1::Int32, true),
            ("v_f64", ArrowPhysicalTypeV1::Float64, true),
            (
                "v_dec",
                ArrowPhysicalTypeV1::Decimal128 {
                    precision: 18,
                    scale: 2,
                },
                true,
            ),
            ("label", ArrowPhysicalTypeV1::Utf8, true),
        ],
    );
    let tags = df_dag_catalog(
        "tags",
        &[
            ("cat", ArrowPhysicalTypeV1::Utf8, false),
            ("threshold", ArrowPhysicalTypeV1::Int32, false),
        ],
    );
    let catalogs = vec![metrics.clone(), tags.clone()];
    let input_schemas: Vec<RelationSchema> = catalogs
        .iter()
        .map(|c| catalog_input_relation_schema(c).unwrap())
        .collect();

    type MetricRow = (
        Option<&'static str>,
        &'static str,
        Option<i32>,
        Option<f64>,
        Option<i128>,
        Option<&'static str>,
        i64,
    );
    let mk_metrics = |rows: &[MetricRow]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("grp", DataType::Utf8, true),
                Field::new("cat", DataType::Utf8, false),
                Field::new("v_i32", DataType::Int32, true),
                Field::new("v_f64", DataType::Float64, true),
                Field::new("v_dec", DataType::Decimal128(18, 2), true),
                Field::new("label", DataType::Utf8, true),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(arrow::array::Int32Array::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(
                    rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
                Arc::new(
                    arrow::array::Decimal128Array::from(
                        rows.iter().map(|r| r.4).collect::<Vec<_>>(),
                    )
                    .with_precision_and_scale(18, 2)
                    .unwrap(),
                ),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.5).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.6).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    let mk_tags = |rows: &[(&str, i32, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("cat", DataType::Utf8, false),
                Field::new("threshold", DataType::Int32, false),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(arrow::array::Int32Array::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };

    let queries = [
        // 1. Subquery decorrelation & set ops
        (
            "in_subquery",
            "SELECT cat, label FROM metrics WHERE cat IN (SELECT cat FROM tags)",
        ),
        (
            "not_in_subquery",
            "SELECT cat, label FROM metrics WHERE cat NOT IN (SELECT cat FROM tags)",
        ),
        (
            "exists_correlated",
            "SELECT m.cat, m.label FROM metrics m WHERE EXISTS (SELECT 1 FROM tags t WHERE t.cat = m.cat AND t.threshold > 10)",
        ),
        (
            "not_exists_correlated",
            "SELECT m.cat, m.label FROM metrics m WHERE NOT EXISTS (SELECT 1 FROM tags t WHERE t.cat = m.cat)",
        ),
        (
            "scalar_subquery_where",
            "SELECT cat, v_i32 FROM metrics WHERE v_i32 > (SELECT MAX(threshold) FROM tags)",
        ),
        (
            "intersect_cats",
            "SELECT cat FROM metrics INTERSECT SELECT cat FROM tags",
        ),
        (
            "except_cats",
            "SELECT cat FROM metrics EXCEPT SELECT cat FROM tags",
        ),
        // 2. Filtered aggregates
        (
            "filtered_aggs",
            "SELECT grp, \
             SUM(v_i32) FILTER (WHERE cat = 'a') AS sum_a, \
             COUNT(*) FILTER (WHERE v_i32 > 10) AS cnt_gt10, \
             MIN(v_i32) FILTER (WHERE cat = 'a') AS min_a, \
             MAX(v_i32) FILTER (WHERE cat = 'a') AS max_a, \
             AVG(v_i32) FILTER (WHERE cat = 'a') AS avg_a \
             FROM metrics GROUP BY grp",
        ),
        // 3. Non-Int64 aggregate types (Float64, Int32, Decimal128, Utf8 MIN/MAX)
        (
            "float64_aggs",
            "SELECT grp, SUM(v_f64) AS s, AVG(v_f64) AS a, MIN(v_f64) AS mn, MAX(v_f64) AS mx FROM metrics GROUP BY grp",
        ),
        (
            "int32_aggs",
            "SELECT grp, SUM(v_i32) AS s, AVG(v_i32) AS a FROM metrics GROUP BY grp",
        ),
        (
            "decimal_aggs",
            "SELECT grp, SUM(v_dec) AS s, AVG(v_dec) AS a, MIN(v_dec) AS mn, MAX(v_dec) AS mx FROM metrics GROUP BY grp",
        ),
        (
            "utf8_extrema",
            "SELECT grp, MIN(label) AS mn, MAX(label) AS mx FROM metrics GROUP BY grp",
        ),
        // 4. Single-distinct aggregates
        (
            "count_distinct_grouped",
            "SELECT grp, COUNT(DISTINCT v_i32) AS cd FROM metrics GROUP BY grp",
        ),
        (
            "sum_distinct_grouped",
            "SELECT grp, SUM(DISTINCT v_i32) AS sd FROM metrics GROUP BY grp",
        ),
        (
            "avg_distinct_grouped",
            "SELECT grp, AVG(DISTINCT v_i32) AS ad FROM metrics GROUP BY grp",
        ),
        (
            "count_distinct_global",
            "SELECT COUNT(DISTINCT cat) AS cd FROM metrics",
        ),
        // 5. ROLLUP / CUBE / GROUPING SETS
        (
            "rollup",
            "SELECT grp, cat, SUM(v_i32) AS s, COUNT(*) AS c FROM metrics GROUP BY ROLLUP(grp, cat)",
        ),
        (
            "cube",
            "SELECT grp, cat, SUM(v_i32) AS s FROM metrics GROUP BY CUBE(grp, cat)",
        ),
        (
            "grouping_sets",
            "SELECT grp, cat, SUM(v_i32) AS s FROM metrics GROUP BY GROUPING SETS ((grp, cat), (grp), ())",
        ),
    ];

    let e1_m: Vec<MetricRow> = vec![
        (
            Some("g1"),
            "a",
            Some(10),
            Some(1.5),
            Some(1025),
            Some("beta"),
            1,
        ),
        (
            Some("g1"),
            "a",
            Some(10),
            Some(2.5),
            Some(2075),
            Some("alpha"),
            1,
        ),
        (
            Some("g1"),
            "b",
            Some(30),
            Some(1e16),
            Some(500),
            Some("gamma"),
            1,
        ),
        (
            Some("g2"),
            "c",
            Some(5),
            Some(3.0),
            Some(100),
            Some("delta"),
            1,
        ),
        (Some("g2"), "a", None, None, None, None, 1),
    ];
    let e1_t = vec![("a", 8, 1), ("d", 20, 1)];
    // Retract g1/b (removes float 1e16 cancellation risk & max), retract g1/a alpha (changes Utf8 MIN),
    // retract entire g2/c (group removal test on cat='c'), insert new g1/a=40, insert tag 'c'
    let e2_m: Vec<MetricRow> = vec![
        (
            Some("g1"),
            "b",
            Some(30),
            Some(1e16),
            Some(500),
            Some("gamma"),
            -1,
        ),
        (
            Some("g1"),
            "a",
            Some(10),
            Some(2.5),
            Some(2075),
            Some("alpha"),
            -1,
        ),
        (
            Some("g2"),
            "c",
            Some(5),
            Some(3.0),
            Some(100),
            Some("delta"),
            -1,
        ),
        (
            Some("g1"),
            "a",
            Some(40),
            Some(4.5),
            Some(3050),
            Some("zeta"),
            1,
        ),
    ];
    let e2_t = vec![("c", 15, 1), ("d", 20, -1)];
    let final_m: Vec<MetricRow> = vec![
        (
            Some("g1"),
            "a",
            Some(10),
            Some(1.5),
            Some(1025),
            Some("beta"),
            1,
        ),
        (
            Some("g1"),
            "a",
            Some(40),
            Some(4.5),
            Some(3050),
            Some("zeta"),
            1,
        ),
        (Some("g2"), "a", None, None, None, None, 1),
    ];
    let final_t = vec![("a", 8, 1), ("c", 15, 1)];

    let mut failures = Vec::new();
    for (name, sql) in queries {
        let planned =
            match try_plan_datafusion_generic_dag_view(sql, &catalogs, name, Default::default())
                .await
            {
                Ok(Some(p)) => p,
                Ok(None) => {
                    failures.push(format!("{name}: returned Ok(None) (not lowered)"));
                    continue;
                }
                Err(e) => {
                    failures.push(format!("{name}: plan error: {e}"));
                    continue;
                }
            };
        let output_schema = match &planned.execution {
            velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
                plan.output_schema.clone()
            }
            _ => panic!("expected NativeDag"),
        };
        let uses_tags = planned
            .input_relations
            .iter()
            .any(|r| r.relation_id == "tags");
        let id = StandingProgramIdentity {
            tenant_id: "tenant".to_owned(),
            program_id: format!("p2_{name}"),
            view_ids: vec![name.to_owned()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: stable_bytes_hash(&serde_json::to_vec(&input_schemas).unwrap()),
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
        let mut rt = match create_standing_runtime_with_logical_plan_and_catalogs(
            &id,
            &catalogs,
            planned,
            &input_schemas,
            std::slice::from_ref(&output_schema),
        ) {
            Ok(rt) => rt,
            Err(e) => {
                failures.push(format!("{name}: runtime create error: {e}"));
                continue;
            }
        };
        let mut e1_in = vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "metrics".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "sm".to_owned(),
            partition_id: 0,
            schema_fingerprint: metrics.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: e1_m.len() as u64,
            event_time_watermark: None,
            batches: vec![mk_metrics(&e1_m)],
        }];
        if uses_tags {
            e1_in.push(RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "tags".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "st".to_owned(),
                partition_id: 0,
                schema_fingerprint: tags.schema_fingerprint.to_string(),
                start_offset_inclusive: 0,
                end_offset_exclusive: e1_t.len() as u64,
                event_time_watermark: None,
                batches: vec![mk_tags(&e1_t)],
            });
        }
        if let Err(e) = rt.apply_changes(1, EpochIdempotencyKey::new("e1").unwrap(), e1_in) {
            failures.push(format!("{name}: epoch 1 apply error: {e}"));
            continue;
        }
        let cp = match rt.checkpoint() {
            Ok(cp) => cp,
            Err(e) => {
                failures.push(format!("{name}: checkpoint error: {e}"));
                continue;
            }
        };
        let mut restored = match restore_standing_runtime(cp) {
            Ok(rt) => rt,
            Err(e) => {
                failures.push(format!("{name}: restore error: {e}"));
                continue;
            }
        };
        let mut e2_in = vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "metrics".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "sm".to_owned(),
            partition_id: 0,
            schema_fingerprint: metrics.schema_fingerprint.to_string(),
            start_offset_inclusive: e1_m.len() as u64,
            end_offset_exclusive: (e1_m.len() + e2_m.len()) as u64,
            event_time_watermark: None,
            batches: vec![mk_metrics(&e2_m)],
        }];
        if uses_tags {
            e2_in.push(RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "tags".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "st".to_owned(),
                partition_id: 0,
                schema_fingerprint: tags.schema_fingerprint.to_string(),
                start_offset_inclusive: e1_t.len() as u64,
                end_offset_exclusive: (e1_t.len() + e2_t.len()) as u64,
                event_time_watermark: None,
                batches: vec![mk_tags(&e2_t)],
            });
        }
        if let Err(e) = restored.apply_changes(2, EpochIdempotencyKey::new("e2").unwrap(), e2_in) {
            failures.push(format!("{name}: epoch 2 apply error: {e}"));
            continue;
        }
        let ctx = SessionContext::new();
        let fm = mk_metrics(&final_m).project(&[0, 1, 2, 3, 4, 5])?;
        let ft = mk_tags(&final_t).project(&[0, 1])?;
        ctx.register_table(
            "metrics",
            Arc::new(MemTable::try_new(fm.schema(), vec![vec![fm]])?),
        )?;
        ctx.register_table(
            "tags",
            Arc::new(MemTable::try_new(ft.schema(), vec![vec![ft]])?),
        )?;
        let expected_batches = ctx.sql(sql).await?.collect().await?;
        let actual_page = restored.materialized_view_page(
            ScopedViewId {
                tenant_id: "tenant".to_owned(),
                program_id: format!("p2_{name}"),
                view_id: name.to_owned(),
            },
            SnapshotPageRequest::default(),
        )?;
        let actual_bag = bag(&actual_page.batches, false);
        let expected_bag = bag(&expected_batches, false);
        if actual_bag != expected_bag {
            failures.push(format!(
                "{name}: oracle mismatch\n  actual:   {actual_bag:?}\n  expected: {expected_bag:?}"
            ));
        }
    }

    // Fail-closed test: CUBE over 7 columns = 128 > 64 branches must NOT lower to NativeDag
    let wide = df_dag_catalog(
        "wide",
        &[
            ("c1", ArrowPhysicalTypeV1::Utf8, true),
            ("c2", ArrowPhysicalTypeV1::Utf8, true),
            ("c3", ArrowPhysicalTypeV1::Utf8, true),
            ("c4", ArrowPhysicalTypeV1::Utf8, true),
            ("c5", ArrowPhysicalTypeV1::Utf8, true),
            ("c6", ArrowPhysicalTypeV1::Utf8, true),
            ("c7", ArrowPhysicalTypeV1::Utf8, true),
            ("v", ArrowPhysicalTypeV1::Int64, true),
        ],
    );
    let too_wide = try_plan_datafusion_generic_dag_view(
        "SELECT c1, c2, c3, c4, c5, c6, c7, SUM(v) FROM wide GROUP BY CUBE(c1, c2, c3, c4, c5, c6, c7)",
        &[wide],
        "too_wide",
        Default::default(),
    )
    .await?;
    if too_wide.is_some() {
        failures.push("too_wide: expected None/fail-closed for >64 CUBE branches".to_owned());
    }

    assert!(
        failures.is_empty(),
        "Phase 2 MV SQL failures ({}):\n{}",
        failures.len(),
        failures.join("\n")
    );
    Ok(())
}

#[tokio::test]
async fn phase3_multi_distinct_and_filter_distinct_matches_oracle_and_restore() -> TestResult {
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;

    let t = df_dag_catalog(
        "t",
        &[
            ("g", ArrowPhysicalTypeV1::Utf8, true),
            ("cat", ArrowPhysicalTypeV1::Utf8, true),
            ("a", ArrowPhysicalTypeV1::Int64, true),
            ("b", ArrowPhysicalTypeV1::Float64, true),
            (
                "d",
                ArrowPhysicalTypeV1::Decimal128 {
                    precision: 18,
                    scale: 2,
                },
                true,
            ),
        ],
    );
    let catalogs = vec![t.clone()];
    let input_schemas: Vec<RelationSchema> = catalogs
        .iter()
        .map(|c| catalog_input_relation_schema(c).unwrap())
        .collect();

    type TRow = (
        Option<&'static str>,
        Option<&'static str>,
        Option<i64>,
        Option<f64>,
        Option<i128>,
        i64,
    );
    let mk_t = |rows: &[TRow]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("g", DataType::Utf8, true),
                Field::new("cat", DataType::Utf8, true),
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Float64, true),
                Field::new("d", DataType::Decimal128(18, 2), true),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(
                    rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
                Arc::new(
                    arrow::array::Decimal128Array::from(
                        rows.iter().map(|r| r.4).collect::<Vec<_>>(),
                    )
                    .with_precision_and_scale(18, 2)
                    .unwrap(),
                ),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.5).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };

    let e1: Vec<TRow> = vec![
        (Some("x"), Some("a"), Some(10), Some(-0.0), Some(1000), 1),
        (Some("x"), Some("a"), Some(10), Some(0.0), Some(1000), 1),
        (Some("x"), Some("b"), Some(20), Some(1.5), Some(2000), 1),
        (Some("y"), Some("a"), Some(5), None, None, 1),
        (None, Some("a"), Some(7), Some(2.0), Some(3000), 1),
    ];
    let e2: Vec<TRow> = vec![
        (Some("x"), Some("b"), Some(20), Some(1.5), Some(2000), -1),
        (Some("x"), Some("c"), Some(30), Some(3.0), Some(4000), 1),
    ];
    let final_rows: Vec<TRow> = vec![
        (Some("x"), Some("a"), Some(10), Some(-0.0), Some(1000), 1),
        (Some("x"), Some("a"), Some(10), Some(0.0), Some(1000), 1),
        (Some("x"), Some("c"), Some(30), Some(3.0), Some(4000), 1),
        (Some("y"), Some("a"), Some(5), None, None, 1),
        (None, Some("a"), Some(7), Some(2.0), Some(3000), 1),
    ];

    let queries = [
        (
            "multi_distinct_grouped",
            "SELECT g, COUNT(DISTINCT cat) AS dc, COUNT(DISTINCT a) AS da, SUM(DISTINCT a) AS sa, AVG(DISTINCT a) AS aa, COUNT(DISTINCT b) AS db FROM t GROUP BY g",
        ),
        (
            "filter_plus_distinct",
            "SELECT g, SUM(a) FILTER (WHERE cat = 'a') AS sum_a, COUNT(DISTINCT cat) AS dc, COUNT(DISTINCT a) FILTER (WHERE cat = 'a') AS da_a FROM t GROUP BY g",
        ),
        (
            "count_distinct_literal_one",
            "SELECT COUNT(DISTINCT 1) AS c1 FROM t",
        ),
        (
            "decimal_distinct_avg",
            "SELECT g, SUM(DISTINCT d) AS sd, AVG(DISTINCT d) AS ad FROM t GROUP BY g",
        ),
        (
            "rollup_multi_distinct",
            "SELECT g, cat, COUNT(DISTINCT a) AS da, SUM(DISTINCT a) AS sa FROM t GROUP BY ROLLUP(g, cat)",
        ),
    ];

    for (name, sql) in queries {
        let planned =
            try_plan_datafusion_generic_dag_view(sql, &catalogs, name, Default::default())
                .await?
                .unwrap_or_else(|| panic!("{name} must lower to NativeDag"));
        let output_schema = match &planned.execution {
            velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
                plan.output_schema.clone()
            }
            _ => panic!("expected NativeDag"),
        };
        let id = StandingProgramIdentity {
            tenant_id: "tenant".to_owned(),
            program_id: format!("p3_{name}"),
            view_ids: vec![name.to_owned()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: t.schema_fingerprint.to_string(),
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
        let mut rt = create_standing_runtime_with_logical_plan_and_catalogs(
            &id,
            &catalogs,
            planned,
            &input_schemas,
            std::slice::from_ref(&output_schema),
        )?;
        rt.apply_changes(
            1,
            EpochIdempotencyKey::new("e1").unwrap(),
            vec![RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "t".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "s1".to_owned(),
                partition_id: 0,
                schema_fingerprint: t.schema_fingerprint.to_string(),
                start_offset_inclusive: 0,
                end_offset_exclusive: e1.len() as u64,
                event_time_watermark: None,
                batches: vec![mk_t(&e1)],
            }],
        )?;
        let cp = rt.checkpoint()?;
        let mut restored = restore_standing_runtime(cp)?;
        restored.apply_changes(
            2,
            EpochIdempotencyKey::new("e2").unwrap(),
            vec![RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "t".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "s1".to_owned(),
                partition_id: 0,
                schema_fingerprint: t.schema_fingerprint.to_string(),
                start_offset_inclusive: e1.len() as u64,
                end_offset_exclusive: (e1.len() + e2.len()) as u64,
                event_time_watermark: None,
                batches: vec![mk_t(&e2)],
            }],
        )?;
        let ctx = SessionContext::new();
        // DataFusion distinguishes IEEE -0.0 and +0.0 in COUNT(DISTINCT), whereas
        // SQL equality (and Velorix) treats -0.0 == +0.0. Normalize only the
        // oracle input so we verify both Velorix's SQL-standard -0.0 dedup and
        // exact agreement with DataFusion on every other value/query.
        let oracle_rows: Vec<TRow> = final_rows
            .iter()
            .map(|r| {
                (
                    r.0,
                    r.1,
                    r.2,
                    r.3.map(|v| if v == 0.0 { 0.0 } else { v }),
                    r.4,
                    r.5,
                )
            })
            .collect();
        let ft = mk_t(&oracle_rows).project(&[0, 1, 2, 3, 4])?;
        ctx.register_table(
            "t",
            Arc::new(MemTable::try_new(ft.schema(), vec![vec![ft]])?),
        )?;
        let expected_batches = ctx.sql(sql).await?.collect().await?;
        let actual_page = restored.materialized_view_page(
            ScopedViewId {
                tenant_id: "tenant".to_owned(),
                program_id: format!("p3_{name}"),
                view_id: name.to_owned(),
            },
            SnapshotPageRequest::default(),
        )?;
        assert_eq!(
            bag(&actual_page.batches, false),
            bag(&expected_batches, false),
            "oracle mismatch for {name}: {sql}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn phase3_analytic_windows_match_oracle_and_restore() -> TestResult {
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;

    let emp = df_dag_catalog(
        "emp",
        &[
            ("id", ArrowPhysicalTypeV1::Int64, false),
            ("dept", ArrowPhysicalTypeV1::Utf8, false),
            ("salary", ArrowPhysicalTypeV1::Int64, true),
        ],
    );
    let bonus = df_dag_catalog(
        "bonus",
        &[
            ("dept", ArrowPhysicalTypeV1::Utf8, false),
            ("b", ArrowPhysicalTypeV1::Int64, false),
        ],
    );
    let catalogs = vec![emp.clone(), bonus.clone()];
    let input_schemas: Vec<RelationSchema> = catalogs
        .iter()
        .map(|c| catalog_input_relation_schema(c).unwrap())
        .collect();

    let mk_emp = |rows: &[(i64, &str, Option<i64>, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("dept", DataType::Utf8, false),
                Field::new("salary", DataType::Int64, true),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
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
        .unwrap()
    };
    let mk_bonus = |rows: &[(&str, i64, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("dept", DataType::Utf8, false),
                Field::new("b", DataType::Int64, false),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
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
            ],
        )
        .unwrap()
    };

    let e1_emp = vec![
        (1, "a", Some(100), 1),
        (2, "a", Some(100), 2), // multiplicity W = 2 tie
        (3, "a", Some(200), 1),
        (4, "b", Some(50), 1),
        (5, "b", None, 1),
    ];
    let e1_bonus = vec![("a", 10, 1), ("b", 20, 1)];
    let e2_emp = vec![
        (3, "a", Some(200), -1), // retract
        (6, "a", Some(150), 1),
        (7, "b", Some(80), 1),
    ];
    let final_emp = vec![
        (1, "a", Some(100), 1),
        (2, "a", Some(100), 1),
        (2, "a", Some(100), 1),
        (4, "b", Some(50), 1),
        (5, "b", None, 1),
        (6, "a", Some(150), 1),
        (7, "b", Some(80), 1),
    ];
    let final_bonus = vec![("a", 10, 1), ("b", 20, 1)];

    let queries = [
        (
            "ranking_and_running_range",
            "SELECT id, dept, salary, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary ASC, id ASC) AS rn, RANK() OVER (PARTITION BY dept ORDER BY salary ASC) AS rk, DENSE_RANK() OVER (PARTITION BY dept ORDER BY salary ASC) AS dr, SUM(salary) OVER (PARTITION BY dept ORDER BY salary ASC) AS run_sum_range, COUNT(salary) OVER (PARTITION BY dept ORDER BY salary ASC) AS run_cnt_range, AVG(salary) OVER (PARTITION BY dept ORDER BY salary ASC) AS run_avg_range FROM emp",
        ),
        (
            "rows_frame_nav_minmax",
            "SELECT id, dept, salary, LAG(salary, 1, -1) OVER (PARTITION BY dept ORDER BY salary ASC, id ASC) AS prev_s, LEAD(salary, 1) OVER (PARTITION BY dept ORDER BY salary ASC, id ASC) AS next_s, FIRST_VALUE(salary) OVER (PARTITION BY dept ORDER BY salary ASC, id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS fv, LAST_VALUE(salary) OVER (PARTITION BY dept ORDER BY salary ASC, id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS lv, NTH_VALUE(salary, 2) OVER (PARTITION BY dept ORDER BY salary ASC, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS nv, MIN(salary) OVER (PARTITION BY dept ORDER BY salary ASC, id ASC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS wmin, MAX(salary) OVER (PARTITION BY dept ORDER BY salary ASC, id ASC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS wmax FROM emp",
        ),
        (
            "window_over_join",
            "SELECT e.id, e.dept, e.salary + b.b AS total_comp, SUM(e.salary + b.b) OVER (PARTITION BY e.dept ORDER BY e.id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS dept_cum FROM emp e JOIN bonus b ON e.dept = b.dept",
        ),
        (
            "window_over_groupby",
            "SELECT dept, total, RANK() OVER (ORDER BY total DESC) AS dept_rk FROM (SELECT dept, SUM(salary) AS total FROM emp GROUP BY dept) t",
        ),
    ];

    for (name, sql) in queries {
        let uses_bonus = sql.contains("bonus");
        let q_catalogs = if uses_bonus {
            catalogs.clone()
        } else {
            vec![emp.clone()]
        };
        let q_input_schemas: Vec<RelationSchema> = q_catalogs
            .iter()
            .map(|c| catalog_input_relation_schema(c).unwrap())
            .collect();
        let planned =
            try_plan_datafusion_generic_dag_view(sql, &q_catalogs, name, Default::default())
                .await?
                .unwrap_or_else(|| panic!("{name} must lower to NativeDag"));
        let output_schema = match &planned.execution {
            velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
                plan.output_schema.clone()
            }
            _ => panic!("expected NativeDag"),
        };
        let input_catalog_hash = if q_catalogs.len() == 1 {
            q_catalogs[0].schema_fingerprint.to_string()
        } else {
            stable_bytes_hash(&serde_json::to_vec(&q_input_schemas).unwrap())
        };
        let id = StandingProgramIdentity {
            tenant_id: "tenant".to_owned(),
            program_id: format!("p3w_{name}"),
            view_ids: vec![name.to_owned()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash,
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
        let mut rt = create_standing_runtime_with_logical_plan_and_catalogs(
            &id,
            &q_catalogs,
            planned,
            &q_input_schemas,
            std::slice::from_ref(&output_schema),
        )?;
        let mut e1_in = vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "emp".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "se".to_owned(),
            partition_id: 0,
            schema_fingerprint: emp.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: e1_emp.len() as u64,
            event_time_watermark: None,
            batches: vec![mk_emp(&e1_emp)],
        }];
        if uses_bonus {
            e1_in.push(RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "bonus".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "sb".to_owned(),
                partition_id: 0,
                schema_fingerprint: bonus.schema_fingerprint.to_string(),
                start_offset_inclusive: 0,
                end_offset_exclusive: e1_bonus.len() as u64,
                event_time_watermark: None,
                batches: vec![mk_bonus(&e1_bonus)],
            });
        }
        rt.apply_changes(1, EpochIdempotencyKey::new("e1").unwrap(), e1_in)?;
        let cp = rt.checkpoint()?;
        let mut restored = restore_standing_runtime(cp)?;
        restored.apply_changes(
            2,
            EpochIdempotencyKey::new("e2").unwrap(),
            vec![RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "emp".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "se".to_owned(),
                partition_id: 0,
                schema_fingerprint: emp.schema_fingerprint.to_string(),
                start_offset_inclusive: e1_emp.len() as u64,
                end_offset_exclusive: (e1_emp.len() + e2_emp.len()) as u64,
                event_time_watermark: None,
                batches: vec![mk_emp(&e2_emp)],
            }],
        )?;
        let cp2 = restored.checkpoint()?;
        let restored2 = restore_standing_runtime(cp2)?;
        let ctx = SessionContext::new();
        let fe = mk_emp(&final_emp).project(&[0, 1, 2])?;
        ctx.register_table(
            "emp",
            Arc::new(MemTable::try_new(fe.schema(), vec![vec![fe]])?),
        )?;
        if uses_bonus {
            let fb = mk_bonus(&final_bonus).project(&[0, 1])?;
            ctx.register_table(
                "bonus",
                Arc::new(MemTable::try_new(fb.schema(), vec![vec![fb]])?),
            )?;
        }
        let expected_batches = ctx.sql(sql).await?.collect().await?;
        let actual_page = restored2.materialized_view_page(
            ScopedViewId {
                tenant_id: "tenant".to_owned(),
                program_id: format!("p3w_{name}"),
                view_id: name.to_owned(),
            },
            SnapshotPageRequest::default(),
        )?;
        assert_eq!(
            bag(&actual_page.batches, false),
            bag(&expected_batches, false),
            "oracle mismatch for {name}: {sql}"
        );
    }

    // 100x expansion unlocked GROUPS frames and single-key integer/date/timestamp RANGE offset frames.
    let ok_groups = try_plan_datafusion_generic_dag_view(
        "SELECT id, COUNT(*) OVER (PARTITION BY dept ORDER BY salary GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS c FROM emp",
        std::slice::from_ref(&emp),
        "ok_groups",
        Default::default(),
    )
    .await?;
    assert!(ok_groups.is_some(), "GROUPS frame now lowers to NativeDag");
    let ok_range = try_plan_datafusion_generic_dag_view(
        "SELECT id, SUM(salary) OVER (PARTITION BY dept ORDER BY salary RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) AS s FROM emp",
        std::slice::from_ref(&emp),
        "ok_range",
        Default::default(),
    )
    .await?;
    assert!(
        ok_range.is_some(),
        "single-key integer RANGE offset frame now lowers to NativeDag"
    );
    // Multi-key RANGE offset frame must still fail closed.
    let bad_range_multi = try_plan_datafusion_generic_dag_view(
        "SELECT id, SUM(salary) OVER (PARTITION BY dept ORDER BY salary, id RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) AS s FROM emp",
        std::slice::from_ref(&emp),
        "bad_range_multi",
        Default::default(),
    )
    .await?;
    assert!(
        bad_range_multi.is_none(),
        "multi-key RANGE offset frame must fail closed"
    );
    let _ = input_schemas;
    Ok(())
}

fn df_event_time_catalog(
    name: &str,
    event_time_col: &str,
    cols: &[(&str, ArrowPhysicalTypeV1, bool)],
) -> VelorixRelationCatalogV1 {
    let mut columns = Vec::new();
    for (idx, (cname, ty, nullable)) in cols.iter().enumerate() {
        columns.push(RelationColumnV1 {
            column_id: (*cname).to_owned(),
            name: (*cname).to_owned(),
            logical_type: match ty {
                ArrowPhysicalTypeV1::Int64 => VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::TimestampNanosecond { timezone } => {
                    VelorixLogicalTypeV1::Timestamp {
                        timezone: timezone.clone(),
                    }
                }
                ArrowPhysicalTypeV1::Utf8 => VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Float64 => VelorixLogicalTypeV1::Float64,
                ArrowPhysicalTypeV1::Boolean => VelorixLogicalTypeV1::Bool,
                other => panic!("unexpected col type {other:?}"),
            },
            physical_arrow_type: ty.clone(),
            nullable: *nullable,
            ordinal: idx as u32,
            semantic_role: if *cname == event_time_col {
                RelationSemanticRoleV1::EventTime
            } else {
                RelationSemanticRoleV1::Value
            },
        });
    }
    columns.push(RelationColumnV1 {
        column_id: "velorix_weight".to_owned(),
        name: "velorix_weight".to_owned(),
        logical_type: VelorixLogicalTypeV1::Int64,
        physical_arrow_type: ArrowPhysicalTypeV1::Int64,
        nullable: false,
        ordinal: cols.len() as u32,
        semantic_role: RelationSemanticRoleV1::Weight,
    });
    VelorixRelationCatalogV1::from_relation_schema(
        VelorixRelationSchemaV1 {
            relation_id: name.to_owned(),
            relation_name: name.to_owned(),
            relation_version: "v1".to_owned(),
            columns,
            primary_key_column_ids: Vec::new(),
            weight_column_id: "velorix_weight".to_owned(),
            allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
            event_time_column_id: Some(event_time_col.to_owned()),
        },
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.to_owned(),
    )
    .unwrap()
}

#[tokio::test]
async fn phase3_event_time_tumble_hop_and_window_join_match_oracle_and_restore() -> TestResult {
    use velorix_core::standing_program::InputEventTimeWatermark;
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;

    let left = df_event_time_catalog(
        "left_events",
        "ts",
        &[
            ("k", ArrowPhysicalTypeV1::Utf8, false),
            ("ts", ArrowPhysicalTypeV1::Int64, false),
            ("v", ArrowPhysicalTypeV1::Int64, false),
            ("tag", ArrowPhysicalTypeV1::Utf8, false),
        ],
    );
    let right = df_event_time_catalog(
        "right_events",
        "ts",
        &[
            ("k", ArrowPhysicalTypeV1::Utf8, false),
            ("ts", ArrowPhysicalTypeV1::Int64, false),
            ("rv", ArrowPhysicalTypeV1::Int64, false),
        ],
    );
    let mk_left = |rows: &[(&str, i64, i64, &str, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, false),
                Field::new("ts", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
                Field::new("tag", DataType::Utf8, false),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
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
        .unwrap()
    };
    let mk_right = |rows: &[(&str, i64, i64, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, false),
                Field::new("ts", DataType::Int64, false),
                Field::new("rv", DataType::Int64, false),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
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
        .unwrap()
    };
    let mk_id = |name: &str, sql: &str, cats: &[VelorixRelationCatalogV1], out: &RelationSchema| {
        let ins: Vec<RelationSchema> = cats
            .iter()
            .map(|c| catalog_input_relation_schema(c).unwrap())
            .collect();
        let input_catalog_hash = if cats.len() == 1 {
            cats[0].schema_fingerprint.to_string()
        } else {
            stable_bytes_hash(&serde_json::to_vec(&ins).unwrap())
        };
        StandingProgramIdentity {
            tenant_id: "tenant".to_owned(),
            program_id: format!("p3et_{name}"),
            view_ids: vec![name.to_owned()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash,
            output_schema_hash: stable_bytes_hash(
                &serde_json::to_vec(std::slice::from_ref(out)).unwrap(),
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
        }
    };

    // 1. TUMBLE with composite GROUP BY, COUNT(DISTINCT), FILTER, negative timestamp,
    //    watermark-only empty-row advance, and checkpoint restore.
    let tumble_sql = "SELECT k, tag, window_start, window_end, COUNT(DISTINCT v) AS dv, SUM(v) FILTER (WHERE v > 0) AS pos_sum FROM TUMBLE(left_events, ts, INTERVAL '60 seconds') GROUP BY k, tag, window_start, window_end";
    let tumble_plan = try_plan_datafusion_generic_dag_view(
        tumble_sql,
        std::slice::from_ref(&left),
        "tumble_gen",
        Default::default(),
    )
    .await?
    .expect("generalized TUMBLE must lower to NativeDag");
    let tumble_out = match &tumble_plan.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            plan.output_schema.clone()
        }
        _ => panic!("expected NativeDag"),
    };
    let tumble_id = mk_id(
        "tumble_gen",
        tumble_sql,
        std::slice::from_ref(&left),
        &tumble_out,
    );
    let mut rt = create_standing_runtime_with_logical_plan_and_catalogs(
        &tumble_id,
        std::slice::from_ref(&left),
        tumble_plan,
        &[catalog_input_relation_schema(&left).unwrap()],
        std::slice::from_ref(&tumble_out),
    )?;
    // Insert rows at -10s (window [-60s, 0s)) and +10s (window [0s, 60s)) with watermark at -1s (holds BOTH!)
    let s = 1_000_000_000_i64;
    let e1_rows = vec![
        ("a", -10 * s, 10, "t1", 1),
        ("a", -5 * s, 10, "t1", 1),
        ("a", -2 * s, -3, "t1", 1),
        ("a", 10 * s, 20, "t1", 1),
    ];
    rt.apply_changes(
        1,
        EpochIdempotencyKey::new("t-e1").unwrap(),
        vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "left_events".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "sl".to_owned(),
            partition_id: 0,
            schema_fingerprint: left.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: e1_rows.len() as u64,
            event_time_watermark: Some(InputEventTimeWatermark {
                stream_id: "sl".to_owned(),
                partition_id: 0,
                event_time_column_id: "ts".to_owned(),
                max_observed_event_time_ns: 10 * s,
                watermark_ns: -s,
            }),
            batches: vec![mk_left(&e1_rows)],
        }],
    )?;
    let page1 = rt.materialized_view_page(
        ScopedViewId {
            tenant_id: "tenant".to_owned(),
            program_id: "p3et_tumble_gen".to_owned(),
            view_id: "tumble_gen".to_owned(),
        },
        SnapshotPageRequest::default(),
    )?;
    assert_eq!(
        bag(&page1.batches, false).len(),
        0,
        "windows must stay held before watermark"
    );

    // Checkpoint & restore while windows are held, then advance with watermark-only empty-row batch!
    let mut rt = restore_standing_runtime(rt.checkpoint()?)?;
    rt.apply_changes(
        2,
        EpochIdempotencyKey::new("t-e2-wm-only").unwrap(),
        vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "left_events".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "sl".to_owned(),
            partition_id: 0,
            schema_fingerprint: left.schema_fingerprint.to_string(),
            start_offset_inclusive: e1_rows.len() as u64,
            end_offset_exclusive: e1_rows.len() as u64,
            event_time_watermark: Some(InputEventTimeWatermark {
                stream_id: "sl".to_owned(),
                partition_id: 0,
                event_time_column_id: "ts".to_owned(),
                max_observed_event_time_ns: 10 * s,
                watermark_ns: 0,
            }),
            batches: Vec::new(),
        }],
    )?;
    let rt = restore_standing_runtime(rt.checkpoint()?)?;
    let page2 = rt.materialized_view_page(
        ScopedViewId {
            tenant_id: "tenant".to_owned(),
            program_id: "p3et_tumble_gen".to_owned(),
            view_id: "tumble_gen".to_owned(),
        },
        SnapshotPageRequest::default(),
    )?;
    let got2 = bag(&page2.batches, false);
    let mut expected2 = BTreeMap::new();
    expected2.insert(
        vec![
            Cell::Text("a".into()),
            Cell::Text("t1".into()),
            Cell::Int(-60 * s),
            Cell::Int(0),
            Cell::Int(2),  // distinct {10, -3}
            Cell::Int(20), // sum(v) filter (v > 0) = 10 + 10
        ],
        1,
    );
    assert_eq!(got2, expected2, "released negative TUMBLE window mismatch");

    // 2. HOP(slide=60s, size=40s) non-divisible size % slide != 0
    //    ts = 10s lies in [0, 40s) only; ts = 65s lies in [60, 100s) only.
    let hop_sql = "SELECT k, window_start, window_end, SUM(v) AS total FROM HOP(left_events, ts, INTERVAL '60 seconds', INTERVAL '40 seconds') GROUP BY k, window_start, window_end";
    let hop_plan = try_plan_datafusion_generic_dag_view(
        hop_sql,
        std::slice::from_ref(&left),
        "hop_ndiv",
        Default::default(),
    )
    .await?
    .expect("HOP(60s, 40s) must lower to NativeDag");
    let hop_out = match &hop_plan.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            plan.output_schema.clone()
        }
        _ => panic!("expected NativeDag"),
    };
    let hop_id = mk_id("hop_ndiv", hop_sql, std::slice::from_ref(&left), &hop_out);
    let mut hrt = create_standing_runtime_with_logical_plan_and_catalogs(
        &hop_id,
        std::slice::from_ref(&left),
        hop_plan,
        &[catalog_input_relation_schema(&left).unwrap()],
        std::slice::from_ref(&hop_out),
    )?;
    let hop_rows = vec![("a", 10 * s, 5, "t1", 1), ("a", 65 * s, 7, "t1", 1)];
    hrt.apply_changes(
        1,
        EpochIdempotencyKey::new("h-e1").unwrap(),
        vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "left_events".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "sl".to_owned(),
            partition_id: 0,
            schema_fingerprint: left.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: hop_rows.len() as u64,
            event_time_watermark: Some(InputEventTimeWatermark {
                stream_id: "sl".to_owned(),
                partition_id: 0,
                event_time_column_id: "ts".to_owned(),
                max_observed_event_time_ns: 65 * s,
                watermark_ns: 40 * s,
            }),
            batches: vec![mk_left(&hop_rows)],
        }],
    )?;
    let hrt = restore_standing_runtime(hrt.checkpoint()?)?;
    let hpage = hrt.materialized_view_page(
        ScopedViewId {
            tenant_id: "tenant".to_owned(),
            program_id: "p3et_hop_ndiv".to_owned(),
            view_id: "hop_ndiv".to_owned(),
        },
        SnapshotPageRequest::default(),
    )?;
    let mut hexp = BTreeMap::new();
    hexp.insert(
        vec![
            Cell::Text("a".into()),
            Cell::Int(0),
            Cell::Int(40 * s),
            Cell::Int(5),
        ],
        1,
    );
    assert_eq!(bag(&hpage.batches, false), hexp);

    // 3. Window-to-Window Join with staggered watermarks (must hold until BOTH advance past window_end!)
    let wj_sql = "SELECT l.k, l.window_start, l.window_end, l.v + r.rv AS total FROM TUMBLE(left_events, ts, INTERVAL '60 seconds') l INNER JOIN TUMBLE(right_events, ts, INTERVAL '60 seconds') r ON l.k = r.k AND l.window_start = r.window_start AND l.window_end = r.window_end";
    let wj_cats = vec![left.clone(), right.clone()];
    let wj_ins: Vec<RelationSchema> = wj_cats
        .iter()
        .map(|c| catalog_input_relation_schema(c).unwrap())
        .collect();
    let wj_plan =
        try_plan_datafusion_generic_dag_view(wj_sql, &wj_cats, "win_join", Default::default())
            .await?
            .expect("window-to-window INNER JOIN must lower to NativeDag");
    let wj_out = match &wj_plan.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            plan.output_schema.clone()
        }
        _ => panic!("expected NativeDag"),
    };
    let wj_id = mk_id("win_join", wj_sql, &wj_cats, &wj_out);
    let mut wrt = create_standing_runtime_with_logical_plan_and_catalogs(
        &wj_id,
        &wj_cats,
        wj_plan,
        &wj_ins,
        std::slice::from_ref(&wj_out),
    )?;
    let l1 = vec![("a", 10 * s, 3, "t1", 1)];
    let r1 = vec![("a", 20 * s, 4, 1)];
    // Left watermark advances to 60s, right stays at 30s => MUST stay held!
    wrt.apply_changes(
        1,
        EpochIdempotencyKey::new("wj-1").unwrap(),
        vec![
            RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "left_events".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "sl".to_owned(),
                partition_id: 0,
                schema_fingerprint: left.schema_fingerprint.to_string(),
                start_offset_inclusive: 0,
                end_offset_exclusive: 1,
                event_time_watermark: Some(InputEventTimeWatermark {
                    stream_id: "sl".to_owned(),
                    partition_id: 0,
                    event_time_column_id: "ts".to_owned(),
                    max_observed_event_time_ns: 60 * s,
                    watermark_ns: 60 * s,
                }),
                batches: vec![mk_left(&l1)],
            },
            RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "right_events".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "sr".to_owned(),
                partition_id: 0,
                schema_fingerprint: right.schema_fingerprint.to_string(),
                start_offset_inclusive: 0,
                end_offset_exclusive: 1,
                event_time_watermark: Some(InputEventTimeWatermark {
                    stream_id: "sr".to_owned(),
                    partition_id: 0,
                    event_time_column_id: "ts".to_owned(),
                    max_observed_event_time_ns: 30 * s,
                    watermark_ns: 30 * s,
                }),
                batches: vec![mk_right(&r1)],
            },
        ],
    )?;
    let wpage1 = wrt.materialized_view_page(
        ScopedViewId {
            tenant_id: "tenant".to_owned(),
            program_id: "p3et_win_join".to_owned(),
            view_id: "win_join".to_owned(),
        },
        SnapshotPageRequest::default(),
    )?;
    assert_eq!(
        bag(&wpage1.batches, false).len(),
        0,
        "staggered watermark must hold joined window"
    );

    // Advance right watermark to 60s (empty batch) => window releases!
    wrt.apply_changes(
        2,
        EpochIdempotencyKey::new("wj-2").unwrap(),
        vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "right_events".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "sr".to_owned(),
            partition_id: 0,
            schema_fingerprint: right.schema_fingerprint.to_string(),
            start_offset_inclusive: 1,
            end_offset_exclusive: 1,
            event_time_watermark: Some(InputEventTimeWatermark {
                stream_id: "sr".to_owned(),
                partition_id: 0,
                event_time_column_id: "ts".to_owned(),
                max_observed_event_time_ns: 60 * s,
                watermark_ns: 60 * s,
            }),
            batches: Vec::new(),
        }],
    )?;
    let wrt = restore_standing_runtime(wrt.checkpoint()?)?;
    let wpage2 = wrt.materialized_view_page(
        ScopedViewId {
            tenant_id: "tenant".to_owned(),
            program_id: "p3et_win_join".to_owned(),
            view_id: "win_join".to_owned(),
        },
        SnapshotPageRequest::default(),
    )?;
    let mut wexp = BTreeMap::new();
    wexp.insert(
        vec![
            Cell::Text("a".into()),
            Cell::Int(0),
            Cell::Int(60 * s),
            Cell::Int(7),
        ],
        1,
    );
    assert_eq!(bag(&wpage2.batches, false), wexp);

    // 4. P0-10 fail-closed guards
    for (label, bad_sql) in [
        ("reserved_ident", "SELECT k AS __velorix_spoof FROM left_events"),
        ("calendar_interval", "SELECT k, window_start, window_end FROM TUMBLE(left_events, ts, INTERVAL '1 month') GROUP BY k, window_start, window_end"),
        ("hop_fanout", "SELECT k, window_start, window_end FROM HOP(left_events, ts, INTERVAL '1 second', INTERVAL '2000 seconds') GROUP BY k, window_start, window_end"),
        ("win_join_missing_bounds", "SELECT l.k, l.window_start, l.window_end, l.v + r.rv AS total FROM TUMBLE(left_events, ts, INTERVAL '60 seconds') l INNER JOIN TUMBLE(right_events, ts, INTERVAL '60 seconds') r ON l.k = r.k"),
    ] {
        let res = try_plan_datafusion_generic_dag_view(bad_sql, &wj_cats, label, Default::default()).await?;
        assert!(res.is_none(), "{label} must fail closed: {bad_sql}");
    }
    Ok(())
}

#[tokio::test]
async fn right_and_full_outer_join_left_match_transitions_match_oracle_and_restore() -> TestResult {
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;

    let customers = df_dag_catalog(
        "customers",
        &[
            ("cid", ArrowPhysicalTypeV1::Int64, true),
            ("region", ArrowPhysicalTypeV1::Utf8, false),
        ],
    );
    let orders = df_dag_catalog(
        "orders",
        &[
            ("cid", ArrowPhysicalTypeV1::Int64, true),
            ("amount", ArrowPhysicalTypeV1::Int64, false),
        ],
    );
    let mk_cust_batch = |rows: &[(Option<i64>, &str, i64)]| -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("cid", DataType::Int64, true),
            Field::new("region", DataType::Utf8, false),
            Field::new("velorix_weight", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    let mk_ord_batch = |rows: &[(Option<i64>, i64, i64)]| -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("cid", DataType::Int64, true),
            Field::new("amount", DataType::Int64, false),
            Field::new("velorix_weight", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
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
        .unwrap()
    };
    let catalogs = vec![customers.clone(), orders.clone()];
    let input_schemas = vec![
        catalog_input_relation_schema(&customers)?,
        catalog_input_relation_schema(&orders)?,
    ];

    for (name, sql) in [
        (
            "right_join_left_transitions",
            "SELECT c.cid, c.region, o.cid AS ocid, o.amount FROM customers c RIGHT JOIN orders o ON c.cid = o.cid",
        ),
        (
            "full_join_left_transitions",
            "SELECT c.cid, c.region, o.cid AS ocid, o.amount FROM customers c FULL OUTER JOIN orders o ON c.cid = o.cid",
        ),
    ] {
        let planned =
            try_plan_datafusion_generic_dag_view(sql, &catalogs, name, Default::default())
                .await?
                .unwrap_or_else(|| panic!("{name} must lower to NativeDag"));
        let output_schema = match &planned.execution {
            velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
                plan.output_schema.clone()
            }
            _ => panic!("expected NativeDag"),
        };
        let identity = StandingProgramIdentity {
            tenant_id: "tenant".to_owned(),
            program_id: format!("lr_{name}"),
            view_ids: vec![name.to_owned()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: stable_bytes_hash(&serde_json::to_vec(&input_schemas).unwrap()),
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
        let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
            &identity,
            &catalogs,
            planned,
            &input_schemas,
            std::slice::from_ref(&output_schema),
        )?;

        // Epoch 1: right rows arrive first (no matching left rows yet).
        runtime.apply_changes(
            1,
            EpochIdempotencyKey::new("e1").unwrap(),
            vec![RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "orders".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "ord".to_owned(),
                partition_id: 0,
                schema_fingerprint: orders.schema_fingerprint.to_string(),
                start_offset_inclusive: 0,
                end_offset_exclusive: 2,
                event_time_watermark: None,
                batches: vec![mk_ord_batch(&[(Some(1), 50, 1), (Some(2), 75, 1)])],
            }],
        )?;

        // Epoch 2: matching left row cid=1 arrives after right row (0->1 transition must retract (NULL, order)!).
        let mut rt2 = restore_standing_runtime(runtime.checkpoint()?)?;
        rt2.apply_changes(
            2,
            EpochIdempotencyKey::new("e2").unwrap(),
            vec![RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "customers".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "cust".to_owned(),
                partition_id: 0,
                schema_fingerprint: customers.schema_fingerprint.to_string(),
                start_offset_inclusive: 0,
                end_offset_exclusive: 2,
                event_time_watermark: None,
                batches: vec![mk_cust_batch(&[(Some(1), "north", 1), (Some(9), "east", 1)])],
            }],
        )?;

        // Epoch 3: retract left row cid=1 back to zero (1->0 transition must re-emit (NULL, order)!).
        let mut rt3 = restore_standing_runtime(rt2.checkpoint()?)?;
        rt3.apply_changes(
            3,
            EpochIdempotencyKey::new("e3").unwrap(),
            vec![RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "customers".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "cust".to_owned(),
                partition_id: 0,
                schema_fingerprint: customers.schema_fingerprint.to_string(),
                start_offset_inclusive: 2,
                end_offset_exclusive: 3,
                event_time_watermark: None,
                batches: vec![mk_cust_batch(&[(Some(1), "north", -1)])],
            }],
        )?;

        let check_oracle = |rt: &dyn velorix_core::standing_program::StandingProgramRuntime,
                            c_rows: &[(Option<i64>, &str, i64)],
                            o_rows: &[(Option<i64>, i64, i64)],
                            label: &str| {
            let c_batch = mk_cust_batch(c_rows).project(&[0, 1]).unwrap();
            let o_batch = mk_ord_batch(o_rows).project(&[0, 1]).unwrap();
            let actual = rt
                .materialized_view_page(
                    ScopedViewId {
                        tenant_id: "tenant".to_owned(),
                        program_id: format!("lr_{name}"),
                        view_id: name.to_owned(),
                    },
                    SnapshotPageRequest::default(),
                )
                .unwrap();
            let actual_bag = bag(&actual.batches, false);
            (c_batch, o_batch, actual_bag, label.to_owned())
        };

        for (c_batch, o_batch, actual_bag, label) in [
            check_oracle(
                rt2.as_ref(),
                &[(Some(1), "north", 1), (Some(9), "east", 1)],
                &[(Some(1), 50, 1), (Some(2), 75, 1)],
                "epoch2_match",
            ),
            check_oracle(
                rt3.as_ref(),
                &[(Some(9), "east", 1)],
                &[(Some(1), 50, 1), (Some(2), 75, 1)],
                "epoch3_unmatch",
            ),
        ] {
            let ctx = SessionContext::new();
            ctx.register_table(
                "customers",
                Arc::new(MemTable::try_new(c_batch.schema(), vec![vec![c_batch]])?),
            )?;
            ctx.register_table(
                "orders",
                Arc::new(MemTable::try_new(o_batch.schema(), vec![vec![o_batch]])?),
            )?;
            let expected = ctx.sql(sql).await?.collect().await?;
            assert_eq!(
                actual_bag,
                bag(&expected, false),
                "{name} {label} mismatch vs DataFusion oracle"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn analytic_window_decimal_avg_scale_and_exact_integer_avg_match_oracle() -> TestResult {
    use arrow::array::Decimal128Array;
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;

    let metrics = df_dag_catalog(
        "metrics",
        &[
            ("id", ArrowPhysicalTypeV1::Int64, false),
            ("grp", ArrowPhysicalTypeV1::Utf8, false),
            (
                "dec_val",
                ArrowPhysicalTypeV1::Decimal128 {
                    precision: 18,
                    scale: 2,
                },
                true,
            ),
            ("big_i", ArrowPhysicalTypeV1::Int64, true),
        ],
    );
    type MetricRow<'a> = (i64, &'a str, Option<i128>, Option<i64>, i64);
    let mk_metrics = |rows: &[MetricRow<'_>]| -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("grp", DataType::Utf8, false),
            Field::new("dec_val", DataType::Decimal128(18, 2), true),
            Field::new("big_i", DataType::Int64, true),
            Field::new("velorix_weight", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(
                    Decimal128Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.4).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    let rows = vec![
        (1, "a", Some(1000), Some(9_007_199_254_740_992), 1),
        (2, "a", Some(2001), Some(1), 1),
        (3, "a", Some(3000), Some(-9_007_199_254_740_992), 1),
        (4, "b", None, None, 1),
    ];
    let sql = "SELECT id, AVG(dec_val) OVER (PARTITION BY grp) AS dec_avg, AVG(big_i) OVER (PARTITION BY grp) AS int_avg FROM metrics";
    let catalogs = vec![metrics.clone()];
    let input_schemas = vec![catalog_input_relation_schema(&metrics)?];
    let planned =
        try_plan_datafusion_generic_dag_view(sql, &catalogs, "aw_avg", Default::default())
            .await?
            .expect("aw_avg must lower to NativeDag");
    let output_schema = match &planned.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            plan.output_schema.clone()
        }
        _ => panic!("expected NativeDag"),
    };
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".to_owned(),
        program_id: "aw_dec_int_avg".to_owned(),
        view_ids: vec!["aw_avg".to_owned()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: metrics.schema_fingerprint.to_string(),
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
    let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        &catalogs,
        planned,
        &input_schemas,
        std::slice::from_ref(&output_schema),
    )?;
    runtime.apply_changes(
        1,
        EpochIdempotencyKey::new("e1").unwrap(),
        vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "metrics".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "m".to_owned(),
            partition_id: 0,
            schema_fingerprint: metrics.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: rows.len() as u64,
            event_time_watermark: None,
            batches: vec![mk_metrics(&rows)],
        }],
    )?;
    let restored = restore_standing_runtime(runtime.checkpoint()?)?;
    let actual_page = restored.materialized_view_page(
        ScopedViewId {
            tenant_id: "tenant".to_owned(),
            program_id: "aw_dec_int_avg".to_owned(),
            view_id: "aw_avg".to_owned(),
        },
        SnapshotPageRequest::default(),
    )?;

    let ctx = SessionContext::new();
    let plain = mk_metrics(&rows).project(&[0, 1, 2, 3])?;
    ctx.register_table(
        "metrics",
        Arc::new(MemTable::try_new(plain.schema(), vec![vec![plain]])?),
    )?;
    let expected = ctx.sql(sql).await?.collect().await?;
    assert_eq!(bag(&actual_page.batches, false), bag(&expected, false));

    // Confirm exact rational AVG([2^53, 1, -2^53]) = 1/3 (not 0.0 from lossy f64 sum).
    let actual_batch = &actual_page.batches[0];
    let ids = actual_batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let int_avgs = actual_batch
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    let row_1 = (0..actual_batch.num_rows())
        .find(|&i| ids.value(i) == 1)
        .unwrap();
    assert_eq!(
        int_avgs.value(row_1).to_bits(),
        (1.0_f64 / 3.0_f64).to_bits()
    );
    Ok(())
}

#[tokio::test]
async fn watermark_gate_multi_partition_retractions_null_ts_and_output_deltas_match_oracle(
) -> TestResult {
    use velorix_core::standing_program::InputEventTimeWatermark;
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;

    let events = df_event_time_catalog(
        "wm_events",
        "ts",
        &[
            ("k", ArrowPhysicalTypeV1::Utf8, false),
            ("ts", ArrowPhysicalTypeV1::Int64, true),
            ("v", ArrowPhysicalTypeV1::Int64, false),
        ],
    );
    let mk_events = |rows: &[(&str, Option<i64>, i64, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, false),
                Field::new("ts", DataType::Int64, true),
                Field::new("v", DataType::Int64, false),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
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
        .unwrap()
    };

    let sql = "SELECT k, window_start, window_end, SUM(v) AS total, COUNT(*) AS cnt FROM TUMBLE(wm_events, ts, INTERVAL '60 seconds') GROUP BY k, window_start, window_end";
    let planned = try_plan_datafusion_generic_dag_view(
        sql,
        std::slice::from_ref(&events),
        "wm_multi_part",
        Default::default(),
    )
    .await?
    .expect("TUMBLE with nullable event time must lower to NativeDag");
    let output_schema = match &planned.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            plan.output_schema.clone()
        }
        _ => panic!("expected NativeDag"),
    };
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".to_owned(),
        program_id: "wm_multi_part_prog".to_owned(),
        view_ids: vec!["wm_multi_part".to_owned()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: events.schema_fingerprint.to_string(),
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
    let scoped = ScopedViewId {
        tenant_id: "tenant".to_owned(),
        program_id: "wm_multi_part_prog".to_owned(),
        view_id: "wm_multi_part".to_owned(),
    };
    let mut rt = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&events),
        planned,
        &[catalog_input_relation_schema(&events)?],
        std::slice::from_ref(&output_schema),
    )?;
    let s = 1_000_000_000_i64;
    let wm = |partition_id: u32, t: i64| {
        Some(InputEventTimeWatermark {
            stream_id: "wm".to_owned(),
            partition_id,
            event_time_column_id: "ts".to_owned(),
            max_observed_event_time_ns: t,
            watermark_ns: t,
        })
    };

    // Epoch 1: Partition 0 advances past window_end=60s (wm=70s), partition 1 is still at wm=10s.
    // Includes a NULL timestamp row (skipped cleanly) and a row that will be retracted while held.
    let e1_p0 = vec![
        ("a", Some(10 * s), 10, 1),
        ("a", Some(15 * s), 5, 1),
        ("null_k", None, 999, 1),
    ];
    let e1_p1 = vec![("b", Some(20 * s), 30, 1)];
    let d1 = rt.apply_changes(
        1,
        EpochIdempotencyKey::new("wm-e1").unwrap(),
        vec![
            RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "wm_events".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "wm".to_owned(),
                partition_id: 0,
                schema_fingerprint: events.schema_fingerprint.to_string(),
                start_offset_inclusive: 0,
                end_offset_exclusive: e1_p0.len() as u64,
                event_time_watermark: wm(0, 70 * s),
                batches: vec![mk_events(&e1_p0)],
            },
            RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "wm_events".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "wm".to_owned(),
                partition_id: 1,
                schema_fingerprint: events.schema_fingerprint.to_string(),
                start_offset_inclusive: 0,
                end_offset_exclusive: e1_p1.len() as u64,
                event_time_watermark: wm(1, 10 * s),
                batches: vec![mk_events(&e1_p1)],
            },
        ],
    )?;
    assert_eq!(
        rt.materialized_view_page(scoped.clone(), SnapshotPageRequest::default())?
            .batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        0,
        "window [0s, 60s) must stay held while partition 1 watermark is only 10s"
    );
    assert!(
        d1.output_deltas
            .iter()
            .all(|d| d.delta.records().is_empty()),
        "no output_deltas may be emitted while window is held"
    );

    // Epoch 2: Retract ("a", 15s, 5) while held, and advance partition 1 to 70s -> releases [0s, 60s).
    let e2_p0 = vec![("a", Some(15 * s), 5, -1)];
    let d2 = rt.apply_changes(
        2,
        EpochIdempotencyKey::new("wm-e2").unwrap(),
        vec![
            RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "wm_events".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "wm".to_owned(),
                partition_id: 0,
                schema_fingerprint: events.schema_fingerprint.to_string(),
                start_offset_inclusive: e1_p0.len() as u64,
                end_offset_exclusive: (e1_p0.len() + e2_p0.len()) as u64,
                event_time_watermark: wm(0, 70 * s),
                batches: vec![mk_events(&e2_p0)],
            },
            RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "wm_events".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "wm".to_owned(),
                partition_id: 1,
                schema_fingerprint: events.schema_fingerprint.to_string(),
                start_offset_inclusive: e1_p1.len() as u64,
                end_offset_exclusive: e1_p1.len() as u64,
                event_time_watermark: wm(1, 70 * s),
                batches: Vec::new(),
            },
        ],
    )?;
    assert!(
        d2.output_deltas
            .iter()
            .any(|d| !d.delta.records().is_empty()),
        "releasing [0s, 60s) must emit non-empty output_deltas"
    );

    // Epoch 3: Late correction after release (add ("b", 25s, 7) and retract ("a", 10s, 10)).
    let e3_p0 = vec![("a", Some(10 * s), 10, -1)];
    let e3_p1 = vec![("b", Some(25 * s), 7, 1)];
    let d3 = rt.apply_changes(
        3,
        EpochIdempotencyKey::new("wm-e3").unwrap(),
        vec![
            RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "wm_events".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "wm".to_owned(),
                partition_id: 0,
                schema_fingerprint: events.schema_fingerprint.to_string(),
                start_offset_inclusive: (e1_p0.len() + e2_p0.len()) as u64,
                end_offset_exclusive: (e1_p0.len() + e2_p0.len() + e3_p0.len()) as u64,
                event_time_watermark: wm(0, 80 * s),
                batches: vec![mk_events(&e3_p0)],
            },
            RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "wm_events".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "wm".to_owned(),
                partition_id: 1,
                schema_fingerprint: events.schema_fingerprint.to_string(),
                start_offset_inclusive: e1_p1.len() as u64,
                end_offset_exclusive: (e1_p1.len() + e3_p1.len()) as u64,
                event_time_watermark: wm(1, 80 * s),
                batches: vec![mk_events(&e3_p1)],
            },
        ],
    )?;
    assert!(
        d3.output_deltas
            .iter()
            .any(|d| !d.delta.records().is_empty()),
        "post-release late row and retraction must emit output_deltas"
    );

    // Checkpoint restore must validate and produce the exact DataFusion oracle result.
    let restored = restore_standing_runtime(rt.checkpoint()?)?;
    let page = restored.materialized_view_page(scoped, SnapshotPageRequest::default())?;

    // Net multiset after epochs 1-3: only ("b", 20s, 30) and ("b", 25s, 7) (null_k skipped).
    let oracle_rows = vec![("b", Some(20 * s), 30, 1), ("b", Some(25 * s), 7, 1)];
    let plain = mk_events(&oracle_rows).project(&[0, 1, 2])?;
    let ctx = SessionContext::new();
    ctx.register_table(
        "wm_events",
        Arc::new(MemTable::try_new(plain.schema(), vec![vec![plain]])?),
    )?;
    let expected = ctx
        .sql("SELECT k, CAST(0 AS BIGINT) AS window_start, CAST(60000000000 AS BIGINT) AS window_end, SUM(v) AS total, COUNT(*) AS cnt FROM wm_events GROUP BY k")
        .await?
        .collect()
        .await?;
    assert_eq!(bag(&page.batches, false), bag(&expected, false));
    Ok(())
}

#[tokio::test]
async fn native_dag_tumble_3456_17col_checkpoint_under_1mib_and_restores() -> TestResult {
    use velorix_core::standing_program::InputEventTimeWatermark;
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;

    let mut cols: Vec<(&str, ArrowPhysicalTypeV1, bool)> = vec![
        ("k1", ArrowPhysicalTypeV1::Utf8, false),
        ("k2", ArrowPhysicalTypeV1::Utf8, false),
        ("ts", ArrowPhysicalTypeV1::Int64, false),
        ("metric_val", ArrowPhysicalTypeV1::Int64, false),
    ];
    let extra_names: Vec<String> = (0..13).map(|i| format!("attr_{i:02}")).collect();
    for name in &extra_names {
        cols.push((name.as_str(), ArrowPhysicalTypeV1::Utf8, true));
    }
    let catalog = df_event_time_catalog("panel_raw", "ts", &cols);
    let sql = "SELECT k1, k2, window_start, window_end, COUNT(*) AS cnt, SUM(metric_val) AS total FROM TUMBLE(panel_raw, ts, INTERVAL '300 seconds') GROUP BY k1, k2, window_start, window_end";
    let planned = try_plan_datafusion_generic_dag_view(
        sql,
        std::slice::from_ref(&catalog),
        "panel_5m",
        Default::default(),
    )
    .await?
    .expect("3456x17 TUMBLE must lower to NativeDag");
    let output_schema = match &planned.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            plan.output_schema.clone()
        }
        _ => panic!("expected NativeDag"),
    };
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".to_owned(),
        program_id: "panel_5m_compact".to_owned(),
        view_ids: vec!["panel_5m".to_owned()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: catalog.schema_fingerprint.to_string(),
        output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&[&output_schema]).unwrap()),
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
    let mut rt = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&catalog),
        planned,
        &[catalog_input_relation_schema(&catalog)?],
        std::slice::from_ref(&output_schema),
    )?;
    let n = 3456usize;
    let s = 1_000_000_000_i64;
    let k1: Vec<String> = (0..n).map(|i| format!("site-{}", i % 12)).collect();
    let k2: Vec<String> = (0..n).map(|i| format!("dev-{}", i % 8)).collect();
    let ts: Vec<i64> = (0..n).map(|i| (i as i64 % 600) * s).collect();
    let mv: Vec<i64> = (0..n).map(|i| (i as i64 % 97) + 1).collect();
    let mut fields = vec![
        Field::new("k1", DataType::Utf8, false),
        Field::new("k2", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("metric_val", DataType::Int64, false),
    ];
    let mut arrays: Vec<arrow::array::ArrayRef> = vec![
        Arc::new(StringArray::from(k1)),
        Arc::new(StringArray::from(k2)),
        Arc::new(Int64Array::from(ts)),
        Arc::new(Int64Array::from(mv)),
    ];
    for name in &extra_names {
        fields.push(Field::new(name, DataType::Utf8, true));
        let vals: Vec<Option<String>> = (0..n)
            .map(|i| Some(format!("payload-{name}-bucket-{}", i % 32)))
            .collect();
        arrays.push(Arc::new(StringArray::from(vals)));
    }
    fields.push(Field::new("velorix_weight", DataType::Int64, false));
    arrays.push(Arc::new(Int64Array::from(vec![1i64; n])));
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
    rt.apply_changes(
        1,
        EpochIdempotencyKey::new("panel-e1").unwrap(),
        vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "panel_raw".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "s0".to_owned(),
            partition_id: 0,
            schema_fingerprint: catalog.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: n as u64,
            event_time_watermark: Some(InputEventTimeWatermark {
                stream_id: "s0".to_owned(),
                partition_id: 0,
                event_time_column_id: "ts".to_owned(),
                max_observed_event_time_ns: 650 * s,
                watermark_ns: 650 * s,
            }),
            batches: vec![batch],
        }],
    )?;
    let cp = rt.checkpoint()?;
    let payload = &cp.state_payload.as_ref().unwrap().payload;
    let encoded_bytes = payload.as_bytes().len();
    let expanded_bytes = payload.len();
    assert!(
        encoded_bytes < 1024 * 1024,
        "encoded checkpoint exceeded 1 MiB: {encoded_bytes} bytes"
    );
    assert!(
        expanded_bytes < 1024 * 1024,
        "expanded checkpoint exceeded 1 MiB: {expanded_bytes} bytes"
    );
    let scoped = ScopedViewId {
        tenant_id: "tenant".to_owned(),
        program_id: "panel_5m_compact".to_owned(),
        view_id: "panel_5m".to_owned(),
    };
    let expected = rt.materialized_view_page(scoped.clone(), SnapshotPageRequest::default())?;
    let restored = restore_standing_runtime(cp)?;
    let actual = restored.materialized_view_page(scoped, SnapshotPageRequest::default())?;
    assert_eq!(bag(&actual.batches, false), bag(&expected.batches, false));
    Ok(())
}

#[tokio::test]
async fn native_dag_watermark_gate_offloads_evicts_and_hydrates_late_retraction() -> TestResult {
    use std::collections::HashMap;
    use velorix_core::arrow_state::ArrowState;
    use velorix_core::standing_program::InputEventTimeWatermark;
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;

    let events = df_event_time_catalog(
        "wm_cold_events",
        "ts",
        &[
            ("k", ArrowPhysicalTypeV1::Utf8, false),
            ("ts", ArrowPhysicalTypeV1::Int64, false),
            ("v", ArrowPhysicalTypeV1::Int64, false),
        ],
    );
    let mk_events = |rows: &[(&str, i64, i64, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, false),
                Field::new("ts", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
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
        .unwrap()
    };
    let sql = "SELECT k, window_start, window_end, SUM(v) AS total, COUNT(*) AS cnt FROM TUMBLE(wm_cold_events, ts, INTERVAL '60 seconds') GROUP BY k, window_start, window_end";
    let planned = try_plan_datafusion_generic_dag_view(
        sql,
        std::slice::from_ref(&events),
        "wm_cold_out",
        Default::default(),
    )
    .await?
    .expect("TUMBLE must lower to NativeDag");
    let output_schema = match &planned.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            plan.output_schema.clone()
        }
        _ => panic!("expected NativeDag"),
    };
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".to_owned(),
        program_id: "wm_cold_prog".to_owned(),
        view_ids: vec!["wm_cold_out".to_owned()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: events.schema_fingerprint.to_string(),
        output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&[&output_schema]).unwrap()),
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
    let scoped = ScopedViewId {
        tenant_id: "tenant".to_owned(),
        program_id: "wm_cold_prog".to_owned(),
        view_id: "wm_cold_out".to_owned(),
    };
    let mut rt = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&events),
        planned,
        &[catalog_input_relation_schema(&events)?],
        std::slice::from_ref(&output_schema),
    )?;
    let s = 1_000_000_000_i64;
    let wm = |t: i64| {
        Some(InputEventTimeWatermark {
            stream_id: "s".to_owned(),
            partition_id: 0,
            event_time_column_id: "ts".to_owned(),
            max_observed_event_time_ns: t,
            watermark_ns: t,
        })
    };
    let mut e1: Vec<(String, i64, i64, i64)> = vec![
        ("a".to_owned(), 10 * s, 100, 1),
        ("b".to_owned(), 20 * s, 200, 1),
    ];
    for i in 0..200 {
        let h = stable_bytes_hash(format!("wm-row-{i}").as_bytes());
        let h2 = stable_bytes_hash(format!("wm-row-ext-{i}").as_bytes());
        e1.push((format!("{h}-{h2}"), (10 + (i % 40)) * s, i + 1, 1));
    }
    let e1_refs: Vec<(&str, i64, i64, i64)> = e1
        .iter()
        .map(|(k, ts, v, w)| (k.as_str(), *ts, *v, *w))
        .collect();
    rt.apply_changes(
        1,
        EpochIdempotencyKey::new("wmc-e1").unwrap(),
        vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "wm_cold_events".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "s".to_owned(),
            partition_id: 0,
            schema_fingerprint: events.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: e1_refs.len() as u64,
            event_time_watermark: wm(100 * s),
            batches: vec![mk_events(&e1_refs)],
        }],
    )?;
    let hot_cp = rt.checkpoint()?;
    let mut object_store: HashMap<String, ArrowState> = HashMap::new();
    let exported = rt.export_event_time_state()?;
    assert!(!exported.is_empty(), "closed window must export cold chunk");
    let refs: Vec<_> = exported.iter().map(|o| o.reference.clone()).collect();
    for obj in &exported {
        object_store.insert(
            obj.reference.state_root.object_key.clone(),
            obj.payload.clone(),
        );
    }
    rt.stage_event_time_state(&refs)?;
    let staged_cp = rt.checkpoint()?;
    let hot_engine: ArrowState = hot_cp
        .state_payload
        .as_ref()
        .unwrap()
        .payload
        .field("engine")
        .unwrap()
        .unwrap();
    let staged_engine: ArrowState = staged_cp
        .state_payload
        .as_ref()
        .unwrap()
        .payload
        .field("engine")
        .unwrap()
        .unwrap();
    assert!(
        staged_engine.len() < hot_engine.len(),
        "staging cold chunks must shrink inner engine state: hot_len={} staged_len={} refs={:?}",
        hot_engine.len(),
        staged_engine.len(),
        refs,
    );
    assert!(
        staged_engine.has_non_null_field("cold_state_refs"),
        "staged engine must record cold_state_refs"
    );
    assert!(
        !staged_engine.has_non_null_field("watermark_gates_ipc"),
        "staged engine must omit offloaded watermark_gates_ipc"
    );
    rt.acknowledge_event_time_state(&refs)?;

    // Restart from staged checkpoint; output remains readable without hydrating cold state.
    let mut restarted = restore_standing_runtime(staged_cp)?;
    let pre_page =
        restarted.materialized_view_page(scoped.clone(), SnapshotPageRequest::default())?;
    assert_eq!(
        pre_page
            .batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        202
    );

    // Late retraction hits the evicted window -> request -> hydrate -> exact output.
    let e2 = vec![("a", 10 * s, 100, -1)];
    let late_inputs = vec![RelationInputBatch {
        encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
        relation_id: "wm_cold_events".to_owned(),
        relation_version: "v1".to_owned(),
        stream_id: "s".to_owned(),
        partition_id: 0,
        schema_fingerprint: events.schema_fingerprint.to_string(),
        start_offset_inclusive: e1.len() as u64,
        end_offset_exclusive: (e1.len() + e2.len()) as u64,
        event_time_watermark: wm(100 * s),
        batches: vec![mk_events(&e2)],
    }];
    let requests = restarted.event_time_state_requests(&late_inputs)?;
    assert!(
        !requests.is_empty(),
        "late retraction must request cold chunk"
    );
    for req in &requests {
        let key = &req.reference.as_ref().unwrap().state_root.object_key;
        let payload = object_store.get(key).expect("cold chunk in S3 store");
        restarted.hydrate_event_time_state(req, payload)?;
    }
    restarted.apply_changes(2, EpochIdempotencyKey::new("wmc-e2").unwrap(), late_inputs)?;
    let post_page = restarted.materialized_view_page(scoped, SnapshotPageRequest::default())?;
    assert_eq!(
        post_page
            .batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        201
    );
    Ok(())
}

#[tokio::test]
async fn native_dag_group_and_join_bucket_spill_matches_unconstrained_oracle() -> TestResult {
    use std::collections::HashMap;
    use velorix_core::arrow_state::ArrowState;
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;
    use velorix_runtime::materialized_view_runtime::{
        restore_standing_runtime_with_limits, RuntimeResourceLimits,
    };

    let left = df_event_time_catalog(
        "spill_left",
        "ts",
        &[
            ("k", ArrowPhysicalTypeV1::Utf8, false),
            ("ts", ArrowPhysicalTypeV1::Int64, false),
            ("v", ArrowPhysicalTypeV1::Int64, false),
        ],
    );
    let right = df_event_time_catalog(
        "spill_right",
        "ts",
        &[
            ("k", ArrowPhysicalTypeV1::Utf8, false),
            ("ts", ArrowPhysicalTypeV1::Int64, false),
            ("rv", ArrowPhysicalTypeV1::Int64, false),
        ],
    );
    let mk = |rows: &[(String, i64, i64, i64)], vname: &str| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, false),
                Field::new("ts", DataType::Int64, false),
                Field::new(vname, DataType::Int64, false),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(),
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
        .unwrap()
    };
    let sql = "SELECT l.k, SUM(l.v + r.rv) AS total, COUNT(*) AS cnt FROM spill_left l INNER JOIN spill_right r ON l.k = r.k GROUP BY l.k";
    let catalogs = vec![left.clone(), right.clone()];
    let planned =
        try_plan_datafusion_generic_dag_view(sql, &catalogs, "spill_out", Default::default())
            .await?
            .expect("join+group must lower to NativeDag");
    let output_schema = match &planned.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            plan.output_schema.clone()
        }
        _ => panic!("expected NativeDag"),
    };
    let input_schemas: Vec<_> = catalogs
        .iter()
        .map(catalog_input_relation_schema)
        .collect::<Result<_, _>>()?;
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".to_owned(),
        program_id: "spill_prog".to_owned(),
        view_ids: vec!["spill_out".to_owned()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: stable_bytes_hash(&serde_json::to_vec(&input_schemas).unwrap()),
        output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&[&output_schema]).unwrap()),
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
    let scoped = ScopedViewId {
        tenant_id: "tenant".to_owned(),
        program_id: "spill_prog".to_owned(),
        view_id: "spill_out".to_owned(),
    };
    let mut oracle = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        &catalogs,
        planned.clone(),
        &input_schemas,
        std::slice::from_ref(&output_schema),
    )?;
    let tight_limits = RuntimeResourceLimits {
        max_hot_state_bytes: 1024,
        ..RuntimeResourceLimits::default()
    };
    let mut spilled = restore_standing_runtime_with_limits(oracle.checkpoint()?, tight_limits)?;

    let e1_l: Vec<_> = (0..128)
        .map(|i| (format!("key-{i:03}"), i as i64, (i as i64) * 3, 1i64))
        .collect();
    let e1_r: Vec<_> = (0..128)
        .map(|i| (format!("key-{i:03}"), i as i64, (i as i64) * 5, 1i64))
        .collect();
    let batch1 = vec![
        RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "spill_left".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "l".to_owned(),
            partition_id: 0,
            schema_fingerprint: left.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: e1_l.len() as u64,
            event_time_watermark: None,
            batches: vec![mk(&e1_l, "v")],
        },
        RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "spill_right".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "r".to_owned(),
            partition_id: 0,
            schema_fingerprint: right.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: e1_r.len() as u64,
            event_time_watermark: None,
            batches: vec![mk(&e1_r, "rv")],
        },
    ];
    oracle.apply_changes(
        1,
        EpochIdempotencyKey::new("sp-e1").unwrap(),
        batch1.clone(),
    )?;
    spilled.apply_changes(1, EpochIdempotencyKey::new("sp-e1").unwrap(), batch1)?;

    let mut store: HashMap<String, ArrowState> = HashMap::new();
    let mut total_exported = 0usize;
    loop {
        let exported = spilled.export_event_time_state()?;
        if exported.is_empty() {
            break;
        }
        let refs: Vec<_> = exported.iter().map(|o| o.reference.clone()).collect();
        for o in &exported {
            store.insert(o.reference.state_root.object_key.clone(), o.payload.clone());
        }
        spilled.stage_event_time_state(&refs)?;
        spilled.acknowledge_event_time_state(&refs)?;
        total_exported += refs.len();
    }
    assert!(
        total_exported > 0,
        "expected bucket spill under 1 KiB hot budget"
    );

    // Restart spilled runtime from checkpoint and apply updates + retractions touching spilled keys.
    let mut restarted = restore_standing_runtime_with_limits(spilled.checkpoint()?, tight_limits)?;
    let e2_l = vec![
        ("key-005".to_owned(), 5, 15, -1),
        ("key-005".to_owned(), 5, 50, 1),
        ("key-077".to_owned(), 77, 10, 1),
    ];
    let batch2 = vec![RelationInputBatch {
        encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
        relation_id: "spill_left".to_owned(),
        relation_version: "v1".to_owned(),
        stream_id: "l".to_owned(),
        partition_id: 0,
        schema_fingerprint: left.schema_fingerprint.to_string(),
        start_offset_inclusive: e1_l.len() as u64,
        end_offset_exclusive: (e1_l.len() + e2_l.len()) as u64,
        event_time_watermark: None,
        batches: vec![mk(&e2_l, "v")],
    }];
    let requests = restarted.event_time_state_requests(&batch2)?;
    assert!(
        !requests.is_empty(),
        "updates to spilled keys must request hydration"
    );
    for req in &requests {
        let key = &req.reference.as_ref().unwrap().state_root.object_key;
        restarted.hydrate_event_time_state(req, store.get(key).expect("spilled bucket present"))?;
    }
    oracle.apply_changes(
        2,
        EpochIdempotencyKey::new("sp-e2").unwrap(),
        batch2.clone(),
    )?;
    restarted.apply_changes(2, EpochIdempotencyKey::new("sp-e2").unwrap(), batch2)?;

    let expected = oracle.materialized_view_page(scoped.clone(), SnapshotPageRequest::default())?;
    let actual = restarted.materialized_view_page(scoped, SnapshotPageRequest::default())?;
    assert_eq!(bag(&actual.batches, false), bag(&expected.batches, false));
    Ok(())
}

#[tokio::test]
async fn native_dag_100k_panels_tumble_ingest_checkpoint_spill_and_restore() -> TestResult {
    use std::collections::HashMap;
    use velorix_core::arrow_state::ArrowState;
    use velorix_core::standing_program::InputEventTimeWatermark;
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;
    use velorix_runtime::materialized_view_runtime::{
        restore_standing_runtime_with_limits, RuntimeResourceLimits,
    };

    let catalog = df_event_time_catalog(
        "panel_100k_raw",
        "ts",
        &[
            ("device_id", ArrowPhysicalTypeV1::Utf8, false),
            ("edge_id", ArrowPhysicalTypeV1::Utf8, false),
            ("ts", ArrowPhysicalTypeV1::Int64, false),
            ("val", ArrowPhysicalTypeV1::Int64, false),
        ],
    );
    let sql = "SELECT device_id, edge_id, window_start, window_end, COUNT(*) AS cnt, SUM(val) AS total FROM TUMBLE(panel_100k_raw, ts, INTERVAL '300 seconds') GROUP BY device_id, edge_id, window_start, window_end";
    let planned = try_plan_datafusion_generic_dag_view(
        sql,
        std::slice::from_ref(&catalog),
        "panel_100k_5m",
        Default::default(),
    )
    .await?
    .expect("100k panel TUMBLE must lower to NativeDag");
    let output_schema = match &planned.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            plan.output_schema.clone()
        }
        _ => panic!("expected NativeDag"),
    };
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".to_owned(),
        program_id: "panel_100k_prog".to_owned(),
        view_ids: vec!["panel_100k_5m".to_owned()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: catalog.schema_fingerprint.to_string(),
        output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&[&output_schema]).unwrap()),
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
    let scoped = ScopedViewId {
        tenant_id: "tenant".to_owned(),
        program_id: "panel_100k_prog".to_owned(),
        view_id: "panel_100k_5m".to_owned(),
    };
    let limits = RuntimeResourceLimits {
        max_checkpoint_bytes: 64 * 1024 * 1024,
        max_expansion_bytes: 64 * 1024 * 1024,
        max_expansion_rows: 250_000,
        max_snapshot_bytes: 64 * 1024 * 1024,
        max_hot_state_bytes: 2 * 1024 * 1024,
    };
    let base_rt = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&catalog),
        planned,
        &[catalog_input_relation_schema(&catalog)?],
        std::slice::from_ref(&output_schema),
    )?;
    let mut rt = restore_standing_runtime_with_limits(base_rt.checkpoint()?, limits)?;

    let s = 1_000_000_000_i64;
    let total_panels = 100_000usize;
    let batch_size = 10_000usize;
    let mut expected_sum = 0i64;
    for chunk_idx in 0..(total_panels / batch_size) {
        let start = chunk_idx * batch_size;
        let end = start + batch_size;
        let dev: Vec<String> = (start..end).map(|i| format!("DEV{i:06}")).collect();
        let edge: Vec<String> = (start..end).map(|i| format!("edge-{}", i % 16)).collect();
        let ts: Vec<i64> = (start..end).map(|i| (60 + (i % 120) as i64) * s).collect();
        let val: Vec<i64> = (start..end).map(|i| ((i % 500) + 1) as i64).collect();
        expected_sum += val.iter().sum::<i64>();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("device_id", DataType::Utf8, false),
                Field::new("edge_id", DataType::Utf8, false),
                Field::new("ts", DataType::Int64, false),
                Field::new("val", DataType::Int64, false),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(dev)),
                Arc::new(StringArray::from(edge)),
                Arc::new(Int64Array::from(ts)),
                Arc::new(Int64Array::from(val)),
                Arc::new(Int64Array::from(vec![1i64; batch_size])),
            ],
        )?;
        let wm_ns = if chunk_idx + 1 == total_panels / batch_size {
            400 * s
        } else {
            100 * s
        };
        rt.apply_changes_delta_only(
            (chunk_idx + 1) as u64,
            EpochIdempotencyKey::new(format!("p100k-{chunk_idx}")).unwrap(),
            vec![RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "panel_100k_raw".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "s0".to_owned(),
                partition_id: 0,
                schema_fingerprint: catalog.schema_fingerprint.to_string(),
                start_offset_inclusive: start as u64,
                end_offset_exclusive: end as u64,
                event_time_watermark: Some(InputEventTimeWatermark {
                    stream_id: "s0".to_owned(),
                    partition_id: 0,
                    event_time_column_id: "ts".to_owned(),
                    max_observed_event_time_ns: wm_ns,
                    watermark_ns: wm_ns,
                }),
                batches: vec![batch],
            }],
        )?;
    }

    let hot_cp = rt.checkpoint()?;
    let hot_outer = hot_cp.state_payload.as_ref().unwrap().payload.clone();
    let hot_engine: ArrowState = hot_outer.field("engine").unwrap().unwrap();
    assert!(
        hot_outer.as_bytes().len() < 8 * 1024 * 1024,
        "100k encoded checkpoint must be < 8 MiB, got {}",
        hot_outer.as_bytes().len()
    );
    assert!(
        hot_engine.len() < 16 * 1024 * 1024,
        "100k inner expanded state must be < 16 MiB, got {}",
        hot_engine.len()
    );

    // Spill cold chunks under tight 2 MiB hot budget.
    let mut store: HashMap<String, ArrowState> = HashMap::new();
    let mut spilled_count = 0usize;
    loop {
        let exported = rt.export_event_time_state()?;
        if exported.is_empty() {
            break;
        }
        let refs: Vec<_> = exported.iter().map(|o| o.reference.clone()).collect();
        for obj in &exported {
            store.insert(
                obj.reference.state_root.object_key.clone(),
                obj.payload.clone(),
            );
        }
        rt.stage_event_time_state(&refs)?;
        rt.acknowledge_event_time_state(&refs)?;
        spilled_count += refs.len();
    }
    assert!(
        spilled_count > 0,
        "expected cold chunks spilled for 100k panels"
    );
    assert!(!store.is_empty());

    // Restore from spilled checkpoint and paginate through all 100,000 rows.
    let restarted = restore_standing_runtime_with_limits(rt.checkpoint()?, limits)?;
    let mut token = None;
    let mut seen_rows = 0usize;
    let mut seen_sum = 0i64;
    loop {
        let page = restarted.materialized_view_page(
            scoped.clone(),
            SnapshotPageRequest {
                committed_epoch: Some((total_panels / batch_size) as u64),
                max_rows: Some(10_000),
                page_token: token,
            },
        )?;
        for batch in &page.batches {
            seen_rows += batch.num_rows();
            let total_col = batch
                .column(5)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for r in 0..batch.num_rows() {
                seen_sum += total_col.value(r);
            }
        }
        token = page.next_page_token;
        if token.is_none() {
            break;
        }
    }
    assert_eq!(seen_rows, total_panels);
    assert_eq!(seen_sum, expected_sum);
    Ok(())
}

#[tokio::test]
async fn native_dag_tumble_arithmetic_sum_correction_horizon_within_and_past_horizon(
) -> Result<(), Box<dyn std::error::Error>> {
    use arrow::array::Float64Array;
    use std::collections::HashMap;
    use velorix_core::arrow_state::ArrowState;
    use velorix_core::standing_program::InputEventTimeWatermark;
    use velorix_core::view_plan::generic_dag::GenericDagNodeKindV1;
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view_with_correction_horizon;

    let panels = df_event_time_catalog(
        "panel_power",
        "timestamp_ns",
        &[
            ("panel_position", ArrowPhysicalTypeV1::Utf8, false),
            ("timestamp_ns", ArrowPhysicalTypeV1::Int64, false),
            ("v_out", ArrowPhysicalTypeV1::Float64, false),
            ("i_out", ArrowPhysicalTypeV1::Float64, false),
        ],
    );
    let mk_rows = |rows: &[(&str, i64, f64, f64, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("panel_position", DataType::Utf8, false),
                Field::new("timestamp_ns", DataType::Int64, false),
                Field::new("v_out", DataType::Float64, false),
                Field::new("i_out", DataType::Float64, false),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(
                    rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.4).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };

    let s = 1_000_000_000_i64;
    let horizon_ns = 600 * s;

    // Non-windowed query with correction_horizon_ns must fail closed (Ok(None)).
    let non_window = try_plan_datafusion_generic_dag_view_with_correction_horizon(
        "SELECT panel_position, SUM(v_out * i_out) AS sum_p FROM panel_power GROUP BY panel_position",
        std::slice::from_ref(&panels),
        "panel_non_window",
        Default::default(),
        Some(horizon_ns),
    )
    .await?;
    assert!(
        non_window.is_none(),
        "non-windowed SQL must not accept correction_horizon_ns"
    );

    let sql = "SELECT panel_position, window_start, window_end, SUM(v_out * i_out) AS sum_p, COUNT(*) AS cnt FROM TUMBLE(panel_power, timestamp_ns, INTERVAL '300 seconds') GROUP BY panel_position, window_start, window_end";
    let planned = try_plan_datafusion_generic_dag_view_with_correction_horizon(
        sql,
        std::slice::from_ref(&panels),
        "panel_power_corr",
        Default::default(),
        Some(horizon_ns),
    )
    .await?
    .expect("TUMBLE with arithmetic SUM and correction_horizon_ns must lower to NativeDag");
    let (output_schema, gate_horizon) = match &planned.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            let h = plan.nodes.iter().find_map(|n| match &n.kind {
                GenericDagNodeKindV1::WatermarkGate {
                    correction_horizon_ns,
                    ..
                } => *correction_horizon_ns,
                _ => None,
            });
            (plan.output_schema.clone(), h)
        }
        _ => panic!("expected NativeDag"),
    };
    assert_eq!(gate_horizon, Some(horizon_ns));

    let identity = StandingProgramIdentity {
        tenant_id: "tenant".to_owned(),
        program_id: "panel_power_corr_prog".to_owned(),
        view_ids: vec!["panel_power_corr".to_owned()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: panels.schema_fingerprint.to_string(),
        output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&[&output_schema]).unwrap()),
        planner_identity: "velorix-logical-view-planner@1".to_owned(),
        builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
            name: CRATE_NAME.to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
        }],
        runtime_capabilities: vec!["materialized-view-runtime-v1".to_owned()],
        runtime_compatibility: format!(
            "velorix-materialized-view-runtime-v1:{}",
            planned.plan_hash.as_deref().unwrap()
        ),
        checkpoint_codec_identity: "velorix-materialized-view-state-v1".to_owned(),
        native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
    };
    let scoped = ScopedViewId {
        tenant_id: "tenant".to_owned(),
        program_id: "panel_power_corr_prog".to_owned(),
        view_id: "panel_power_corr".to_owned(),
    };
    let mut rt = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&panels),
        planned,
        &[catalog_input_relation_schema(&panels)?],
        std::slice::from_ref(&output_schema),
    )?;
    let wm = |t: i64| {
        Some(InputEventTimeWatermark {
            stream_id: "s".to_owned(),
            partition_id: 0,
            event_time_column_id: "timestamp_ns".to_owned(),
            max_observed_event_time_ns: t,
            watermark_ns: t,
        })
    };
    let read_p1_w0 = |runtime: &(dyn velorix_core::standing_program::StandingProgramRuntime
                            + Send)| {
        let page = runtime
            .materialized_view_page(scoped.clone(), SnapshotPageRequest::default())
            .unwrap();
        let mut found = None;
        for batch in &page.batches {
            let panel = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let wend = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let sum_p = batch
                .column(3)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            let cnt = batch
                .column(4)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for r in 0..batch.num_rows() {
                if panel.value(r) == "P1" && wend.value(r) == 300 * s {
                    found = Some((sum_p.value(r), cnt.value(r)));
                }
            }
        }
        found
    };

    // Epoch 1: emit window [0, 300s) with watermark 400s.
    let e1 = vec![("P1", 60 * s, 20.0, 2.5, 1)];
    rt.apply_changes(
        1,
        EpochIdempotencyKey::new("ppc-e1").unwrap(),
        vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "panel_power".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "s".to_owned(),
            partition_id: 0,
            schema_fingerprint: panels.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: 1,
            event_time_watermark: wm(400 * s),
            batches: vec![mk_rows(&e1)],
        }],
    )?;
    assert_eq!(read_p1_w0(rt.as_ref()), Some((50.0, 1)));

    // Offload closed window [0, 300s) to S3 cold storage and restore.
    let mut object_store: HashMap<String, ArrowState> = HashMap::new();
    let exported = rt.export_event_time_state()?;
    assert!(!exported.is_empty(), "closed window must export cold chunk");
    let refs: Vec<_> = exported.iter().map(|o| o.reference.clone()).collect();
    for obj in &exported {
        object_store.insert(
            obj.reference.state_root.object_key.clone(),
            obj.payload.clone(),
        );
    }
    rt.stage_event_time_state(&refs)?;
    let staged_cp = rt.checkpoint()?;
    rt.acknowledge_event_time_state(&refs)?;
    let mut rt = restore_standing_runtime(staged_cp)?;

    // Epoch 2: late row within horizon (wm=400s, cutoff=-200s < 300s).
    let e2 = vec![("P1", 120 * s, 10.0, 3.0, 1)];
    let e2_inputs = vec![RelationInputBatch {
        encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
        relation_id: "panel_power".to_owned(),
        relation_version: "v1".to_owned(),
        stream_id: "s".to_owned(),
        partition_id: 0,
        schema_fingerprint: panels.schema_fingerprint.to_string(),
        start_offset_inclusive: 1,
        end_offset_exclusive: 2,
        event_time_watermark: wm(400 * s),
        batches: vec![mk_rows(&e2)],
    }];
    let reqs = rt.event_time_state_requests(&e2_inputs)?;
    for req in &reqs {
        let key = &req.reference.as_ref().unwrap().state_root.object_key;
        rt.hydrate_event_time_state(req, object_store.get(key).unwrap())?;
    }
    rt.apply_changes(2, EpochIdempotencyKey::new("ppc-e2").unwrap(), e2_inputs)?;
    assert_eq!(read_p1_w0(rt.as_ref()), Some((80.0, 2)));

    // Epoch 3: advance watermark to 1200s so [0, 300s) is past horizon (cutoff=600s) and pruned.
    let e3 = vec![("P1", 1000 * s, 5.0, 4.0, 1)];
    rt.apply_changes(
        3,
        EpochIdempotencyKey::new("ppc-e3").unwrap(),
        vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "panel_power".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "s".to_owned(),
            partition_id: 0,
            schema_fingerprint: panels.schema_fingerprint.to_string(),
            start_offset_inclusive: 2,
            end_offset_exclusive: 3,
            event_time_watermark: wm(1200 * s),
            batches: vec![mk_rows(&e3)],
        }],
    )?;
    let cp_after_prune = rt.checkpoint()?;
    let eng_after_prune: ArrowState = cp_after_prune
        .state_payload
        .as_ref()
        .unwrap()
        .payload
        .field("engine")
        .unwrap()
        .unwrap();
    let cold_refs_json: serde_json::Value = eng_after_prune
        .field("cold_state_refs")
        .unwrap()
        .unwrap_or_else(|| serde_json::json!({}));
    assert!(
        !cold_refs_json.to_string().contains(":300000000000"),
        "window 300s must be pruned past horizon: {cold_refs_json}"
    );

    // Epoch 4: very late row arriving AFTER [0, 300s) was pruned past horizon.
    // Must not fail with watermark gate retraction underflow and must keep exact output.
    let e4 = vec![("P1", 180 * s, 4.0, 5.0, 1)];
    rt.apply_changes(
        4,
        EpochIdempotencyKey::new("ppc-e4").unwrap(),
        vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "panel_power".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "s".to_owned(),
            partition_id: 0,
            schema_fingerprint: panels.schema_fingerprint.to_string(),
            start_offset_inclusive: 3,
            end_offset_exclusive: 4,
            event_time_watermark: wm(1200 * s),
            batches: vec![mk_rows(&e4)],
        }],
    )?;
    assert_eq!(read_p1_w0(rt.as_ref()), Some((100.0, 3)));
    let cp_after_late = rt.checkpoint()?;
    let eng_after_late: ArrowState = cp_after_late
        .state_payload
        .as_ref()
        .unwrap()
        .payload
        .field("engine")
        .unwrap()
        .unwrap();
    // Epoch 3 added [900s, 1200s) which is still within horizon (cutoff=600s).
    // Assert specifically that pruned window 300s is NOT re-materialized in
    // either cold_state_refs or watermark_gates_ipc!
    let cold_refs_after_late: serde_json::Value = eng_after_late
        .field("cold_state_refs")
        .unwrap()
        .unwrap_or_else(|| serde_json::json!({}));
    assert!(
        !cold_refs_after_late.to_string().contains(":300000000000"),
        "pruned window 300s must not reappear in cold_state_refs: {cold_refs_after_late}"
    );
    let wg_after_late: std::collections::BTreeMap<String, serde_json::Value> = eng_after_late
        .field("watermark_gates_ipc")
        .unwrap()
        .unwrap_or_default();
    for (node_id, gate_val) in &wg_after_late {
        let serialized = gate_val.to_string();
        assert!(
            !serialized.contains("\"300000000000\""),
            "pruned window 300s must not reappear in watermark_gates_ipc[{node_id}]: {serialized}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn native_dag_algebraic_accumulator_exact_under_retractions_and_restore(
) -> Result<(), Box<dyn std::error::Error>> {
    use arrow::array::Float64Array;
    use std::collections::HashMap;
    use velorix_core::arrow_state::ArrowState;
    use velorix_core::standing_program::InputEventTimeWatermark;
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;
    use velorix_runtime::materialized_view_runtime::{
        restore_standing_runtime_with_limits, RuntimeResourceLimits,
    };

    let events = df_event_time_catalog(
        "alg_events",
        "ts",
        &[
            ("k", ArrowPhysicalTypeV1::Utf8, false),
            ("ts", ArrowPhysicalTypeV1::Int64, false),
            ("v", ArrowPhysicalTypeV1::Int64, true),
        ],
    );
    let mk_batch = |rows: &[(&str, i64, Option<i64>, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, false),
                Field::new("ts", DataType::Int64, false),
                Field::new("v", DataType::Int64, true),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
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
        .unwrap()
    };
    let sql = "SELECT k, window_start, window_end, COUNT(*) AS cnt_all, COUNT(v) AS cnt_v, SUM(v) AS sum_v, AVG(v) AS avg_v, MIN(v) AS min_v, MAX(v) AS max_v FROM TUMBLE(alg_events, ts, INTERVAL '60 seconds') GROUP BY k, window_start, window_end";
    let planned = try_plan_datafusion_generic_dag_view(
        sql,
        std::slice::from_ref(&events),
        "alg_out",
        Default::default(),
    )
    .await?
    .expect("algebraic TUMBLE must lower to NativeDag");
    let output_schema = match &planned.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            plan.output_schema.clone()
        }
        _ => panic!("expected NativeDag"),
    };
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".to_owned(),
        program_id: "alg_prog".to_owned(),
        view_ids: vec!["alg_out".to_owned()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: events.schema_fingerprint.to_string(),
        output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&[&output_schema]).unwrap()),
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
    let scoped = ScopedViewId {
        tenant_id: "tenant".to_owned(),
        program_id: "alg_prog".to_owned(),
        view_id: "alg_out".to_owned(),
    };
    let s = 1_000_000_000_i64;
    let wm = |t: i64| {
        Some(InputEventTimeWatermark {
            stream_id: "s".to_owned(),
            partition_id: 0,
            event_time_column_id: "ts".to_owned(),
            max_observed_event_time_ns: t,
            watermark_ns: t,
        })
    };
    let limits = RuntimeResourceLimits {
        max_hot_state_bytes: 1, // Force cold spill on every group bucket.
        ..Default::default()
    };
    let base_rt = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&events),
        planned,
        &[catalog_input_relation_schema(&events)?],
        std::slice::from_ref(&output_schema),
    )?;
    let mut rt = restore_standing_runtime_with_limits(base_rt.checkpoint()?, limits)?;

    let e1 = vec![
        ("a", 10 * s, Some(10), 1),
        ("a", 20 * s, Some(30), 1),
        ("a", 25 * s, None, 1),
        ("a", 30 * s, Some(50), 1),
    ];
    rt.apply_changes(
        1,
        EpochIdempotencyKey::new("alg-e1").unwrap(),
        vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "alg_events".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "s".to_owned(),
            partition_id: 0,
            schema_fingerprint: events.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: e1.len() as u64,
            event_time_watermark: wm(100 * s),
            batches: vec![mk_batch(&e1)],
        }],
    )?;
    // Spill algebraic bucket to cold S3 and restore from checkpoint.
    let mut store: HashMap<String, ArrowState> = HashMap::new();
    let exported = rt.export_event_time_state()?;
    assert!(!exported.is_empty());
    let refs: Vec<_> = exported.iter().map(|o| o.reference.clone()).collect();
    for obj in &exported {
        store.insert(
            obj.reference.state_root.object_key.clone(),
            obj.payload.clone(),
        );
    }
    rt.stage_event_time_state(&refs)?;
    let cp = rt.checkpoint()?;
    rt.acknowledge_event_time_state(&refs)?;
    let mut rt = restore_standing_runtime_with_limits(cp, limits)?;

    // Retract max (50) and one NULL row; hydrate cold bucket first.
    let e2 = vec![("a", 30 * s, Some(50), -1), ("a", 25 * s, None, -1)];
    let e2_in = vec![RelationInputBatch {
        encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
        relation_id: "alg_events".to_owned(),
        relation_version: "v1".to_owned(),
        stream_id: "s".to_owned(),
        partition_id: 0,
        schema_fingerprint: events.schema_fingerprint.to_string(),
        start_offset_inclusive: e1.len() as u64,
        end_offset_exclusive: (e1.len() + e2.len()) as u64,
        event_time_watermark: wm(100 * s),
        batches: vec![mk_batch(&e2)],
    }];
    let reqs = rt.event_time_state_requests(&e2_in)?;
    assert!(!reqs.is_empty());
    for req in &reqs {
        let k = &req.reference.as_ref().unwrap().state_root.object_key;
        rt.hydrate_event_time_state(req, store.get(k).unwrap())?;
    }
    rt.apply_changes(2, EpochIdempotencyKey::new("alg-e2").unwrap(), e2_in)?;

    let page = rt.materialized_view_page(scoped, SnapshotPageRequest::default())?;
    let batch = &page.batches[0];
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(
        batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    ); // cnt_all
    assert_eq!(
        batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    ); // cnt_v
    assert_eq!(
        batch
            .column(5)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        40
    ); // sum_v
    assert_eq!(
        batch
            .column(6)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0),
        20.0
    ); // avg_v
    assert_eq!(
        batch
            .column(7)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        10
    ); // min_v
    assert_eq!(
        batch
            .column(8)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        30
    ); // max_v
    Ok(())
}

#[tokio::test]
async fn native_dag_windowed_group_cold_hydration_only_touches_active_buckets(
) -> Result<(), Box<dyn std::error::Error>> {
    use std::collections::HashMap;
    use velorix_core::arrow_state::ArrowState;
    use velorix_core::standing_program::InputEventTimeWatermark;
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;
    use velorix_runtime::materialized_view_runtime::{
        restore_standing_runtime_with_limits, RuntimeResourceLimits,
    };

    let events = df_event_time_catalog(
        "win_hyd_events",
        "ts",
        &[
            ("k", ArrowPhysicalTypeV1::Utf8, false),
            ("ts", ArrowPhysicalTypeV1::Int64, false),
            ("v", ArrowPhysicalTypeV1::Int64, false),
        ],
    );
    let mk = |rows: &[(String, i64, i64, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, false),
                Field::new("ts", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(),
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
        .unwrap()
    };
    let sql = "SELECT k, window_start, window_end, COUNT(*) AS cnt, SUM(v) AS total FROM TUMBLE(win_hyd_events, ts, INTERVAL '300 seconds') GROUP BY k, window_start, window_end";
    let planned = try_plan_datafusion_generic_dag_view(
        sql,
        std::slice::from_ref(&events),
        "win_hyd_out",
        Default::default(),
    )
    .await?
    .unwrap();
    let output_schema = match &planned.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            plan.output_schema.clone()
        }
        _ => panic!("expected NativeDag"),
    };
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".to_owned(),
        program_id: "win_hyd_prog".to_owned(),
        view_ids: vec!["win_hyd_out".to_owned()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: events.schema_fingerprint.to_string(),
        output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&[&output_schema]).unwrap()),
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
    let s = 1_000_000_000_i64;
    let wm = |t: i64| {
        Some(InputEventTimeWatermark {
            stream_id: "s".to_owned(),
            partition_id: 0,
            event_time_column_id: "ts".to_owned(),
            max_observed_event_time_ns: t,
            watermark_ns: t,
        })
    };
    let limits = RuntimeResourceLimits {
        max_hot_state_bytes: 1,
        max_expansion_rows: 200_000,
        max_expansion_bytes: 128 * 1024 * 1024,
        ..Default::default()
    };
    let base_rt = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&events),
        planned,
        &[catalog_input_relation_schema(&events)?],
        std::slice::from_ref(&output_schema),
    )?;
    let mut rt = restore_standing_runtime_with_limits(base_rt.checkpoint()?, limits)?;
    // 5,000 panels spread across ~1,018 of 1,024 buckets.
    let e1: Vec<(String, i64, i64, i64)> = (0..5_000)
        .map(|i| (format!("P{i:05}"), 60 * s, i as i64 + 1, 1))
        .collect();
    rt.apply_changes_delta_only(
        1,
        EpochIdempotencyKey::new("wh-e1").unwrap(),
        vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "win_hyd_events".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "s".to_owned(),
            partition_id: 0,
            schema_fingerprint: events.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: e1.len() as u64,
            event_time_watermark: wm(400 * s),
            batches: vec![mk(&e1)],
        }],
    )?;
    let mut store: HashMap<String, ArrowState> = HashMap::new();
    let mut total_spilled_grp = 0usize;
    for _ in 0..8 {
        let exported = rt.export_event_time_state()?;
        if exported.is_empty() {
            break;
        }
        let refs: Vec<_> = exported.iter().map(|o| o.reference.clone()).collect();
        for o in &exported {
            if o.reference.window_key.starts_with("grpw:") {
                total_spilled_grp += 1;
            } else {
                assert!(
                    !o.reference.window_key.starts_with("grp:"),
                    "windowed group must use grpw: chunks, got {}",
                    o.reference.window_key
                );
            }
            store.insert(o.reference.state_root.object_key.clone(), o.payload.clone());
        }
        rt.stage_event_time_state(&refs)?;
        rt.acknowledge_event_time_state(&refs)?;
    }
    assert_eq!(
        total_spilled_grp, 16,
        "expected 16 window-partitioned sub-buckets spilled for window 1, got {total_spilled_grp}"
    );
    // Ingest rows in a NEW window (360s) -> must request ZERO grpw: chunks from closed window 1!
    let e_next_win: Vec<(String, i64, i64, i64)> = (0..100)
        .map(|i| (format!("P{i:05}"), 360 * s, i as i64 + 1, 1))
        .collect();
    let next_win_reqs = rt.event_time_state_requests(&[RelationInputBatch {
        encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
        relation_id: "win_hyd_events".to_owned(),
        relation_version: "v1".to_owned(),
        stream_id: "s".to_owned(),
        partition_id: 0,
        schema_fingerprint: events.schema_fingerprint.to_string(),
        start_offset_inclusive: e1.len() as u64,
        end_offset_exclusive: (e1.len() + e_next_win.len()) as u64,
        event_time_watermark: wm(700 * s),
        batches: vec![mk(&e_next_win)],
    }])?;
    assert!(
        next_win_reqs
            .iter()
            .all(|r| !r.window_key.starts_with("grpw:") && !r.window_key.starts_with("grp:")),
        "new window must not re-hydrate closed window group chunks, got {next_win_reqs:?}"
    );
    // Ingest 1 single panel in closed window 1 -> must request AT MOST 2 cold chunks (1 grpw + 1 wg), NOT 16!
    let e2 = vec![("P00042".to_owned(), 60 * s, 99, 1)];
    let reqs = rt.event_time_state_requests(&[RelationInputBatch {
        encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
        relation_id: "win_hyd_events".to_owned(),
        relation_version: "v1".to_owned(),
        stream_id: "s".to_owned(),
        partition_id: 0,
        schema_fingerprint: events.schema_fingerprint.to_string(),
        start_offset_inclusive: e1.len() as u64,
        end_offset_exclusive: (e1.len() + 1) as u64,
        event_time_watermark: wm(400 * s),
        batches: vec![mk(&e2)],
    }])?;
    let grp_reqs = reqs
        .iter()
        .filter(|r| r.window_key.starts_with("grpw:"))
        .count();
    assert_eq!(
        grp_reqs, 1,
        "exact windowed hydration must request exactly 1 group bucket, got {grp_reqs} (total spilled={total_spilled_grp})"
    );
    assert!(reqs.len() <= 2);
    Ok(())
}

#[tokio::test]
async fn native_dag_1m_rows_algebraic_bounded_hot_state_in_ci(
) -> Result<(), Box<dyn std::error::Error>> {
    use std::collections::HashMap;
    use velorix_core::arrow_state::ArrowState;
    use velorix_core::standing_program::InputEventTimeWatermark;
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;
    use velorix_runtime::materialized_view_runtime::{
        restore_standing_runtime_with_limits, RuntimeResourceLimits,
    };

    let panels = 10_000usize;
    let ticks = 100usize; // 10,000 * 100 = 1,000,000 rows!
    let events = df_event_time_catalog(
        "ci_1m_events",
        "ts",
        &[
            ("k", ArrowPhysicalTypeV1::Utf8, false),
            ("ts", ArrowPhysicalTypeV1::Int64, false),
            ("v", ArrowPhysicalTypeV1::Int64, false),
        ],
    );
    let sql = "SELECT k, window_start, window_end, COUNT(*) AS cnt, SUM(v) AS total, MIN(v) AS mn, MAX(v) AS mx FROM TUMBLE(ci_1m_events, ts, INTERVAL '3600 seconds') GROUP BY k, window_start, window_end";
    let planned = try_plan_datafusion_generic_dag_view(
        sql,
        std::slice::from_ref(&events),
        "ci_1m_out",
        Default::default(),
    )
    .await?
    .unwrap();
    let output_schema = match &planned.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            plan.output_schema.clone()
        }
        _ => panic!("expected NativeDag"),
    };
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".to_owned(),
        program_id: "ci_1m_prog".to_owned(),
        view_ids: vec!["ci_1m_out".to_owned()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: events.schema_fingerprint.to_string(),
        output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&[&output_schema]).unwrap()),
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
    let limits = RuntimeResourceLimits {
        max_hot_state_bytes: 512 * 1024,
        max_expansion_rows: 500_000,
        max_expansion_bytes: 256 * 1024 * 1024,
        max_snapshot_bytes: 64 * 1024 * 1024,
        max_checkpoint_bytes: 64 * 1024 * 1024,
    };
    let base_rt = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&events),
        planned,
        &[catalog_input_relation_schema(&events)?],
        std::slice::from_ref(&output_schema),
    )?;
    let mut rt = restore_standing_runtime_with_limits(base_rt.checkpoint()?, limits)?;
    let s = 1_000_000_000_i64;
    let keys: Vec<String> = (0..panels).map(|i| format!("P{i:06}")).collect();
    let weights_arr = Arc::new(Int64Array::from(vec![1_i64; panels]));
    let keys_arr: Arc<dyn arrow::array::Array> = Arc::new(StringArray::from(
        keys.iter().map(String::as_str).collect::<Vec<_>>(),
    ));
    let batch_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("velorix_weight", DataType::Int64, false),
    ]));
    let mut expected_sum = 0_i128;
    let mut offset = 0_u64;
    for t in 0..ticks {
        let ts_val = 60 * s + (t as i64) * 10 * s;
        let vals: Vec<i64> = (0..panels).map(|i| ((i + t) % 500 + 1) as i64).collect();
        expected_sum += vals.iter().map(|&v| i128::from(v)).sum::<i128>();
        let rb = RecordBatch::try_new(
            batch_schema.clone(),
            vec![
                keys_arr.clone(),
                Arc::new(Int64Array::from(vec![ts_val; panels])),
                Arc::new(Int64Array::from(vals)),
                weights_arr.clone(),
            ],
        )
        .unwrap();
        let wm_val = if t + 1 == ticks { 4_000 * s } else { ts_val };
        rt.apply_changes_delta_only(
            (t + 1) as u64,
            EpochIdempotencyKey::new(format!("1m-e{}", t + 1)).unwrap(),
            vec![RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "ci_1m_events".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "s".to_owned(),
                partition_id: 0,
                schema_fingerprint: events.schema_fingerprint.to_string(),
                start_offset_inclusive: offset,
                end_offset_exclusive: offset + panels as u64,
                event_time_watermark: Some(InputEventTimeWatermark {
                    stream_id: "s".to_owned(),
                    partition_id: 0,
                    event_time_column_id: "ts".to_owned(),
                    max_observed_event_time_ns: wm_val,
                    watermark_ns: wm_val,
                }),
                batches: vec![rb],
            }],
        )?;
        offset += panels as u64;
    }
    let cp = rt.checkpoint()?;
    let mut store: HashMap<String, ArrowState> = HashMap::new();
    let exported = rt.export_event_time_state()?;
    for o in &exported {
        store.insert(o.reference.state_root.object_key.clone(), o.payload.clone());
    }
    let restarted = restore_standing_runtime_with_limits(cp, limits)?;
    let scoped = ScopedViewId {
        tenant_id: "tenant".to_owned(),
        program_id: "ci_1m_prog".to_owned(),
        view_id: "ci_1m_out".to_owned(),
    };
    let page = restarted.materialized_view_page(
        scoped,
        SnapshotPageRequest {
            committed_epoch: Some(ticks as u64),
            max_rows: Some(panels),
            page_token: None,
        },
    )?;
    let mut got_rows = 0usize;
    let mut got_cnt = 0_i128;
    let mut got_sum = 0_i128;
    for b in &page.batches {
        got_rows += b.num_rows();
        let cnt = b.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
        let tot = b.column(4).as_any().downcast_ref::<Int64Array>().unwrap();
        let mn = b.column(5).as_any().downcast_ref::<Int64Array>().unwrap();
        let mx = b.column(6).as_any().downcast_ref::<Int64Array>().unwrap();
        for r in 0..b.num_rows() {
            assert!(mn.value(r) <= mx.value(r));
            got_cnt += i128::from(cnt.value(r));
            got_sum += i128::from(tot.value(r));
        }
    }
    assert_eq!(got_rows, panels);
    assert_eq!(got_cnt, (panels * ticks) as i128);
    assert_eq!(got_sum, expected_sum);
    assert!(store.len() <= 256);
    Ok(())
}

#[tokio::test]
#[ignore = "extreme 10,000,000-row release benchmark (100k panels x 100 ticks)"]
async fn native_dag_extreme_10m_rows_100k_panels_100_ticks_benchmark(
) -> Result<(), Box<dyn std::error::Error>> {
    use std::time::Instant;
    use velorix_core::standing_program::InputEventTimeWatermark;
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;
    use velorix_runtime::materialized_view_runtime::{
        restore_standing_runtime_with_limits, RuntimeResourceLimits,
    };

    let panels = 100_000usize;
    let ticks = 100usize; // 10,000,000 rows!
    let events = df_event_time_catalog(
        "bench_10m_events",
        "ts",
        &[
            ("k", ArrowPhysicalTypeV1::Utf8, false),
            ("ts", ArrowPhysicalTypeV1::Int64, false),
            ("v", ArrowPhysicalTypeV1::Int64, false),
        ],
    );
    let sql = "SELECT k, window_start, window_end, COUNT(*) AS cnt, SUM(v) AS total, AVG(v) AS avg_v FROM TUMBLE(bench_10m_events, ts, INTERVAL '3600 seconds') GROUP BY k, window_start, window_end";
    let planned = try_plan_datafusion_generic_dag_view(
        sql,
        std::slice::from_ref(&events),
        "bench_10m_out",
        Default::default(),
    )
    .await?
    .unwrap();
    let output_schema = match &planned.execution {
        velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
            plan.output_schema.clone()
        }
        _ => panic!("expected NativeDag"),
    };
    let identity = StandingProgramIdentity {
        tenant_id: "tenant".to_owned(),
        program_id: "bench_10m_prog".to_owned(),
        view_ids: vec!["bench_10m_out".to_owned()],
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_catalog_hash: events.schema_fingerprint.to_string(),
        output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&[&output_schema]).unwrap()),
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
    let limits = RuntimeResourceLimits {
        max_hot_state_bytes: 16 * 1024 * 1024,
        max_expansion_rows: 2_000_000,
        max_expansion_bytes: 512 * 1024 * 1024,
        max_snapshot_bytes: 128 * 1024 * 1024,
        max_checkpoint_bytes: 128 * 1024 * 1024,
    };
    let base_rt = create_standing_runtime_with_logical_plan_and_catalogs(
        &identity,
        std::slice::from_ref(&events),
        planned,
        &[catalog_input_relation_schema(&events)?],
        std::slice::from_ref(&output_schema),
    )?;
    let mut rt = restore_standing_runtime_with_limits(base_rt.checkpoint()?, limits)?;
    let s = 1_000_000_000_i64;
    let keys: Vec<String> = (0..panels).map(|i| format!("DEV{i:06}")).collect();
    let keys_arr: Arc<dyn arrow::array::Array> = Arc::new(StringArray::from(
        keys.iter().map(String::as_str).collect::<Vec<_>>(),
    ));
    let weights_arr = Arc::new(Int64Array::from(vec![1_i64; panels]));
    let batch_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("velorix_weight", DataType::Int64, false),
    ]));
    let started = Instant::now();
    let mut expected_sum = 0_i128;
    let mut offset = 0_u64;
    let mut tick_ms = Vec::with_capacity(ticks);
    for t in 0..ticks {
        let t0 = Instant::now();
        let ts_val = 60 * s + (t as i64) * 10 * s;
        let vals: Vec<i64> = (0..panels).map(|i| ((i + t) % 500 + 1) as i64).collect();
        expected_sum += vals.iter().map(|&v| i128::from(v)).sum::<i128>();
        let rb = RecordBatch::try_new(
            batch_schema.clone(),
            vec![
                keys_arr.clone(),
                Arc::new(Int64Array::from(vec![ts_val; panels])),
                Arc::new(Int64Array::from(vals)),
                weights_arr.clone(),
            ],
        )
        .unwrap();
        let wm_val = if t + 1 == ticks { 4_000 * s } else { ts_val };
        rt.apply_changes_delta_only(
            (t + 1) as u64,
            EpochIdempotencyKey::new(format!("10m-e{}", t + 1)).unwrap(),
            vec![RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "bench_10m_events".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "s".to_owned(),
                partition_id: 0,
                schema_fingerprint: events.schema_fingerprint.to_string(),
                start_offset_inclusive: offset,
                end_offset_exclusive: offset + panels as u64,
                event_time_watermark: Some(InputEventTimeWatermark {
                    stream_id: "s".to_owned(),
                    partition_id: 0,
                    event_time_column_id: "ts".to_owned(),
                    max_observed_event_time_ns: wm_val,
                    watermark_ns: wm_val,
                }),
                batches: vec![rb],
            }],
        )?;
        offset += panels as u64;
        tick_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
    }
    let ingest_elapsed = started.elapsed();
    let cp_t0 = Instant::now();
    let cp = rt.checkpoint()?;
    let cp_ms = cp_t0.elapsed().as_secs_f64() * 1000.0;
    let cp_bytes = cp.state_payload.as_ref().unwrap().payload.len();
    let exported = rt.export_event_time_state()?;
    let cold_bytes: usize = exported.iter().map(|o| o.payload.len()).sum();

    let restore_t0 = Instant::now();
    let restarted = restore_standing_runtime_with_limits(cp, limits)?;
    let restore_ms = restore_t0.elapsed().as_secs_f64() * 1000.0;

    let scoped = ScopedViewId {
        tenant_id: "tenant".to_owned(),
        program_id: "bench_10m_prog".to_owned(),
        view_id: "bench_10m_out".to_owned(),
    };
    let page = restarted.materialized_view_page(
        scoped,
        SnapshotPageRequest {
            committed_epoch: Some(ticks as u64),
            max_rows: Some(panels),
            page_token: None,
        },
    )?;
    let mut got_rows = 0usize;
    let mut got_cnt = 0_i128;
    let mut got_sum = 0_i128;
    for b in &page.batches {
        got_rows += b.num_rows();
        let cnt = b.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
        let tot = b.column(4).as_any().downcast_ref::<Int64Array>().unwrap();
        let avg = b
            .column(5)
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap();
        for r in 0..b.num_rows() {
            let c = cnt.value(r);
            let t = tot.value(r);
            let a = avg.value(r);
            assert!(a.is_finite());
            assert!((a - (t as f64) / (c as f64)).abs() < 1e-9);
            got_cnt += i128::from(c);
            got_sum += i128::from(t);
        }
    }
    assert_eq!(got_rows, panels);
    assert_eq!(got_cnt, (panels * ticks) as i128);
    assert_eq!(got_sum, expected_sum);

    tick_ms.sort_by(|a, b| a.total_cmp(b));
    let p50 = tick_ms[tick_ms.len() / 2];
    let p95 = tick_ms[(tick_ms.len() * 95) / 100];
    let total_rows = panels * ticks;
    let rows_per_sec = total_rows as f64 / ingest_elapsed.as_secs_f64();
    println!(
        "10M BENCHMARK: rows={total_rows} panels={panels} ticks={ticks} elapsed={:.2}s throughput={:.0} rows/s tick_p50={p50:.1}ms tick_p95={p95:.1}ms checkpoint_bytes={cp_bytes} ({:.2} MiB) checkpoint_ms={cp_ms:.1}ms restore_ms={restore_ms:.1}ms cold_chunks={} cold_bytes={cold_bytes} ({:.2} MiB) exact_sum={got_sum}",
        ingest_elapsed.as_secs_f64(),
        rows_per_sec,
        cp_bytes as f64 / (1024.0 * 1024.0),
        exported.len(),
        cold_bytes as f64 / (1024.0 * 1024.0),
    );
    Ok(())
}

#[tokio::test]
async fn native_dag_query_expansion_100x_matches_datafusion_oracle_under_retractions_and_restore(
) -> TestResult {
    use datafusion::prelude::{SessionConfig, SessionContext};
    use velorix_core::standing_program::InputEventTimeWatermark;
    use velorix_runtime::materialized_view_runtime::datafusion_scalar_expr::try_plan_datafusion_generic_dag_view;

    let events = df_event_time_catalog(
        "qx_events",
        "ts",
        &[
            ("k", ArrowPhysicalTypeV1::Utf8, false),
            ("ts", ArrowPhysicalTypeV1::Int64, false),
            ("v", ArrowPhysicalTypeV1::Int64, true),
            ("f", ArrowPhysicalTypeV1::Float64, true),
            ("flag", ArrowPhysicalTypeV1::Boolean, true),
            ("tag", ArrowPhysicalTypeV1::Utf8, true),
        ],
    );
    let spans = df_dag_catalog(
        "qx_spans",
        &[
            ("k", ArrowPhysicalTypeV1::Utf8, false),
            ("start_ts", ArrowPhysicalTypeV1::Int64, false),
            ("end_ts", ArrowPhysicalTypeV1::Int64, false),
            ("label", ArrowPhysicalTypeV1::Utf8, false),
        ],
    );
    let catalogs = vec![events.clone(), spans.clone()];
    let input_schemas: Vec<RelationSchema> = catalogs
        .iter()
        .map(|c| catalog_input_relation_schema(c).unwrap())
        .collect();

    type EvRow = (
        &'static str,
        i64,
        Option<i64>,
        Option<f64>,
        Option<bool>,
        Option<&'static str>,
        i64,
    );
    let mk_events = |rows: &[EvRow]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, false),
                Field::new("ts", DataType::Int64, false),
                Field::new("v", DataType::Int64, true),
                Field::new("f", DataType::Float64, true),
                Field::new("flag", DataType::Boolean, true),
                Field::new("tag", DataType::Utf8, true),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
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
                Arc::new(Float64Array::from(
                    rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
                Arc::new(arrow::array::BooleanArray::from(
                    rows.iter().map(|r| r.4).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.5).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.6).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    let mk_spans = |rows: &[(&'static str, i64, i64, &'static str, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, false),
                Field::new("start_ts", DataType::Int64, false),
                Field::new("end_ts", DataType::Int64, false),
                Field::new("label", DataType::Utf8, false),
                Field::new("velorix_weight", DataType::Int64, false),
            ])),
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
        .unwrap()
    };

    let s = 1_000_000_000_i64;
    let e1_ev: Vec<EvRow> = vec![
        ("a", 60 * s, Some(10), Some(1.0), Some(true), Some("x"), 1),
        ("a", 120 * s, Some(14), Some(2.0), Some(true), Some("y"), 1),
        ("a", 180 * s, None, Some(3.0), Some(false), None, 1),
        ("b", 60 * s, Some(6), Some(4.0), Some(true), Some("m"), 1),
        ("b", 60 * s, Some(6), Some(4.0), Some(true), Some("m"), 1),
        ("b", 240 * s, Some(12), Some(8.0), Some(true), Some("n"), 1),
    ];
    let e2_ev: Vec<EvRow> = vec![
        // Retract the false flag row on 'a' so BOOL_AND('a') flips false -> true!
        ("a", 180 * s, None, Some(3.0), Some(false), None, -1),
        // Retract one duplicate 'b' row so BIT_XOR('b') flips 12 -> 10!
        ("b", 60 * s, Some(6), Some(4.0), Some(true), Some("m"), -1),
        // Insert new row on 'a'.
        ("a", 300 * s, Some(18), Some(5.0), Some(true), Some("z"), 1),
    ];
    let final_ev: Vec<EvRow> = vec![
        ("a", 60 * s, Some(10), Some(1.0), Some(true), Some("x"), 1),
        ("a", 120 * s, Some(14), Some(2.0), Some(true), Some("y"), 1),
        ("a", 300 * s, Some(18), Some(5.0), Some(true), Some("z"), 1),
        ("b", 60 * s, Some(6), Some(4.0), Some(true), Some("m"), 1),
        ("b", 240 * s, Some(12), Some(8.0), Some(true), Some("n"), 1),
    ];
    let e1_sp = vec![
        ("a", 0, 150 * s, "win1", 1),
        ("b", 100 * s, 300 * s, "win2", 1),
    ];
    let e2_sp = vec![("a", 250 * s, 400 * s, "win3", 1)];
    let final_sp = vec![
        ("a", 0, 150 * s, "win1", 1),
        ("a", 250 * s, 400 * s, "win3", 1),
        ("b", 100 * s, 300 * s, "win2", 1),
    ];

    let norm_batches = |batches: &[RecordBatch]| -> Vec<String> {
        let mut lines = Vec::new();
        for b in batches {
            for r in 0..b.num_rows() {
                let mut cols = Vec::with_capacity(b.num_columns());
                for c in 0..b.num_columns() {
                    let s_val = arrow::util::display::array_value_to_string(b.column(c), r)
                        .unwrap_or_else(|_| "ERR".to_owned());
                    let rounded = if matches!(b.column(c).data_type(), DataType::Float64) {
                        if let Ok(f) = s_val.parse::<f64>() {
                            format!("{f:.6}")
                        } else {
                            s_val
                        }
                    } else {
                        s_val
                    };
                    cols.push(rounded);
                }
                lines.push(cols.join("|"));
            }
        }
        lines.sort();
        lines
    };

    let df_ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(1)
            .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false),
    );
    let drop_w = |rb: RecordBatch| {
        let idxs: Vec<usize> = (0..rb.num_columns() - 1).collect();
        rb.project(&idxs).unwrap()
    };
    df_ctx
        .register_batch("qx_events", drop_w(mk_events(&final_ev)))
        .unwrap();
    df_ctx
        .register_batch("qx_spans", drop_w(mk_spans(&final_sp)))
        .unwrap();

    let oracle_queries: &[(&str, &str)] = &[
        (
            "bool_bit_stats_aggs",
            "SELECT k, BOOL_AND(flag) AS ba, BOOL_OR(flag) AS bo, BIT_AND(v) AS band, BIT_OR(v) AS bor, BIT_XOR(v) AS bxor, VAR_POP(v) AS vp, VAR_SAMP(v) AS vs, STDDEV_POP(v) AS sp, STDDEV_SAMP(v) AS ss, ANY_VALUE(tag) AS av FROM qx_events GROUP BY k",
        ),
        (
            "string_agg_distinct",
            "SELECT k, STRING_AGG(tag, ',') AS tags_all, STRING_AGG(DISTINCT tag, ',') AS tags_dist FROM qx_events GROUP BY k",
        ),
        (
            "percentile_cont_within_group",
            "SELECT k, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f) AS p50 FROM qx_events GROUP BY k",
        ),
        (
            "analytic_ntile_rank_dist",
            "SELECT k, ts, NTILE(2) OVER (PARTITION BY k ORDER BY ts) AS nt, PERCENT_RANK() OVER (PARTITION BY k ORDER BY ts) AS pr, CUME_DIST() OVER (PARTITION BY k ORDER BY ts) AS cd FROM qx_events",
        ),
        (
            "analytic_groups_and_ignore_nulls",
            "SELECT k, ts, COUNT(v) OVER (PARTITION BY k ORDER BY ts GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS gcnt, LAST_VALUE(v) IGNORE NULLS OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lv FROM qx_events",
        ),
        (
            "analytic_range_offset_int",
            "SELECT k, ts, SUM(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 120000000000 PRECEDING AND CURRENT ROW) AS rsum FROM qx_events",
        ),
        (
            "non_equi_left_join",
            "SELECT e.k, e.ts, s.label FROM qx_events e LEFT JOIN qx_spans s ON e.k = s.k AND e.ts >= s.start_ts AND e.ts < s.end_ts",
        ),
        (
            "disjunctive_in_mark_join",
            "SELECT k, ts FROM qx_events WHERE k IN (SELECT k FROM qx_spans WHERE label = 'win2') OR v >= 14",
        ),
        (
            "multi_scalar_subqueries",
            "SELECT k, v, (SELECT MAX(v) FROM qx_events) AS mx, (SELECT MIN(v) FROM qx_events) AS mn FROM qx_events WHERE v >= (SELECT MIN(v) FROM qx_events) AND v <= (SELECT MAX(v) FROM qx_events)",
        ),
        (
            "mixed_values_lookup_join",
            "SELECT e.k, e.v, l.weight FROM qx_events e INNER JOIN (VALUES ('a', 2), ('b', 5)) AS l(k, weight) ON e.k = l.k",
        ),
        (
            "empty_relation_false",
            "SELECT k, v FROM qx_events WHERE FALSE",
        ),
        (
            "distinct_on_latest",
            "SELECT DISTINCT ON (k) k, ts, v FROM qx_events ORDER BY k, ts DESC",
        ),
        (
            "order_by_limit_offset",
            "SELECT k, ts, v FROM qx_events ORDER BY ts ASC, k ASC LIMIT 3 OFFSET 1",
        ),
        (
            "qualify_top1_per_key",
            "SELECT k, ts, v FROM qx_events QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1",
        ),
    ];

    let mut failures = Vec::new();
    for (name, sql) in oracle_queries {
        let planned =
            match try_plan_datafusion_generic_dag_view(sql, &catalogs, name, Default::default())
                .await
            {
                Ok(Some(p)) => p,
                Ok(None) => {
                    failures.push(format!("{name}: Ok(None) (not lowered)"));
                    continue;
                }
                Err(e) => {
                    failures.push(format!("{name}: plan error: {e}"));
                    continue;
                }
            };
        let output_schema = match &planned.execution {
            velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
                plan.output_schema.clone()
            }
            _ => panic!("expected NativeDag"),
        };
        let uses_spans = planned
            .input_relations
            .iter()
            .any(|r| r.relation_id == "qx_spans");
        let id = StandingProgramIdentity {
            tenant_id: "tenant".to_owned(),
            program_id: format!("qx_{name}"),
            view_ids: vec![(*name).to_owned()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: stable_bytes_hash(&serde_json::to_vec(&input_schemas).unwrap()),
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
        let mut rt = match create_standing_runtime_with_logical_plan_and_catalogs(
            &id,
            &catalogs,
            planned,
            &input_schemas,
            std::slice::from_ref(&output_schema),
        ) {
            Ok(r) => r,
            Err(e) => {
                failures.push(format!("{name}: create error: {e}"));
                continue;
            }
        };
        let mut e1_in = vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "qx_events".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "se".to_owned(),
            partition_id: 0,
            schema_fingerprint: events.schema_fingerprint.to_string(),
            start_offset_inclusive: 0,
            end_offset_exclusive: e1_ev.len() as u64,
            event_time_watermark: None,
            batches: vec![mk_events(&e1_ev)],
        }];
        if uses_spans {
            e1_in.push(RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "qx_spans".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "ss".to_owned(),
                partition_id: 0,
                schema_fingerprint: spans.schema_fingerprint.to_string(),
                start_offset_inclusive: 0,
                end_offset_exclusive: e1_sp.len() as u64,
                event_time_watermark: None,
                batches: vec![mk_spans(&e1_sp)],
            });
        }
        if let Err(e) = rt.apply_changes(1, EpochIdempotencyKey::new("e1").unwrap(), e1_in) {
            failures.push(format!("{name}: epoch1 error: {e}"));
            continue;
        }
        let cp = match rt.checkpoint() {
            Ok(c) => c,
            Err(e) => {
                failures.push(format!("{name}: cp error: {e}"));
                continue;
            }
        };
        let mut restored = match restore_standing_runtime(cp) {
            Ok(r) => r,
            Err(e) => {
                failures.push(format!("{name}: restore error: {e}"));
                continue;
            }
        };
        let mut e2_in = vec![RelationInputBatch {
            encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
            relation_id: "qx_events".to_owned(),
            relation_version: "v1".to_owned(),
            stream_id: "se".to_owned(),
            partition_id: 0,
            schema_fingerprint: events.schema_fingerprint.to_string(),
            start_offset_inclusive: e1_ev.len() as u64,
            end_offset_exclusive: (e1_ev.len() + e2_ev.len()) as u64,
            event_time_watermark: None,
            batches: vec![mk_events(&e2_ev)],
        }];
        if uses_spans {
            e2_in.push(RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "qx_spans".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "ss".to_owned(),
                partition_id: 0,
                schema_fingerprint: spans.schema_fingerprint.to_string(),
                start_offset_inclusive: e1_sp.len() as u64,
                end_offset_exclusive: (e1_sp.len() + e2_sp.len()) as u64,
                event_time_watermark: None,
                batches: vec![mk_spans(&e2_sp)],
            });
        }
        if let Err(e) = restored.apply_changes(2, EpochIdempotencyKey::new("e2").unwrap(), e2_in) {
            failures.push(format!("{name}: epoch2 error: {e}"));
            continue;
        }
        let scoped = ScopedViewId {
            tenant_id: "tenant".to_owned(),
            program_id: format!("qx_{name}"),
            view_id: (*name).to_owned(),
        };
        let page = match restored.materialized_view_page(scoped, SnapshotPageRequest::default()) {
            Ok(p) => p,
            Err(e) => {
                failures.push(format!("{name}: page error: {e}"));
                continue;
            }
        };
        let got = norm_batches(&page.batches);
        if *name == "bool_bit_stats_aggs" {
            // ANY_VALUE is non-deterministic across engines; verify all other columns exactly.
            let df_batches = df_ctx.sql(sql).await.unwrap().collect().await.unwrap();
            let want = norm_batches(&df_batches);
            let strip_last = |rows: &[String]| -> Vec<String> {
                rows.iter()
                    .map(|line| {
                        let parts: Vec<&str> = line.split('|').collect();
                        parts[..parts.len() - 1].join("|")
                    })
                    .collect()
            };
            if strip_last(&got) != strip_last(&want) {
                failures.push(format!("{name}: got={got:?} want={want:?}"));
            }
        } else if *name == "string_agg_distinct" {
            // Unordered STRING_AGG(DISTINCT ...) has unspecified order in DataFusion.
            let df_batches = df_ctx.sql(sql).await.unwrap().collect().await.unwrap();
            let want = norm_batches(&df_batches);
            let sort_tokens = |rows: &[String]| -> Vec<String> {
                rows.iter()
                    .map(|line| {
                        let parts: Vec<String> = line
                            .split('|')
                            .enumerate()
                            .map(|(idx, p)| {
                                if idx == 0 {
                                    p.to_owned()
                                } else {
                                    let mut toks: Vec<&str> = p.split(',').collect();
                                    toks.sort();
                                    toks.join(",")
                                }
                            })
                            .collect();
                        parts.join("|")
                    })
                    .collect()
            };
            if sort_tokens(&got) != sort_tokens(&want) {
                failures.push(format!("{name}: got={got:?} want={want:?}"));
            }
        } else {
            let df_batches = df_ctx.sql(sql).await.unwrap().collect().await.unwrap();
            let want = norm_batches(&df_batches);
            if got != want {
                failures.push(format!("{name}: got={got:?} want={want:?}"));
            }
        }
    }

    // 6. CUMULATE + TUMBLE over CTE.
    for (name, sql) in [
        (
            "cumulate_5m_1h",
            "SELECT k, window_start, window_end, COUNT(*) AS cnt, SUM(v) AS sv FROM CUMULATE(qx_events, ts, INTERVAL '300 seconds', INTERVAL '3600 seconds') GROUP BY k, window_start, window_end",
        ),
        (
            "tumble_over_cte",
            "WITH cleaned AS (SELECT k, ts, v FROM qx_events WHERE v IS NOT NULL) SELECT k, window_start, window_end, COUNT(*) AS cnt, SUM(v) AS sv FROM TUMBLE(cleaned, ts, INTERVAL '600 seconds') GROUP BY k, window_start, window_end",
        ),
    ] {
        let planned = try_plan_datafusion_generic_dag_view(sql, std::slice::from_ref(&events), name, Default::default())
            .await?
            .unwrap_or_else(|| panic!("{name} must lower"));
        let output_schema = match &planned.execution {
            velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } => {
                plan.output_schema.clone()
            }
            _ => panic!("expected NativeDag"),
        };
        let id = StandingProgramIdentity {
            tenant_id: "tenant".to_owned(),
            program_id: format!("qx_{name}"),
            view_ids: vec![(*name).to_owned()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: events.schema_fingerprint.to_string(),
            output_schema_hash: stable_bytes_hash(&serde_json::to_vec(std::slice::from_ref(&output_schema)).unwrap()),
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
        let mut rt = create_standing_runtime_with_logical_plan_and_catalogs(
            &id,
            std::slice::from_ref(&events),
            planned,
            std::slice::from_ref(&input_schemas[0]),
            std::slice::from_ref(&output_schema),
        )?;
        let wm = |w| {
            Some(InputEventTimeWatermark {
                stream_id: "se".to_owned(),
                partition_id: 0,
                event_time_column_id: "ts".to_owned(),
                max_observed_event_time_ns: w,
                watermark_ns: w,
            })
        };
        rt.apply_changes(
            1,
            EpochIdempotencyKey::new("e1").unwrap(),
            vec![RelationInputBatch {
                encoding: velorix_core::standing_program::RelationInputEncodingV1::SourceRelationV1,
                relation_id: "qx_events".to_owned(),
                relation_version: "v1".to_owned(),
                stream_id: "se".to_owned(),
                partition_id: 0,
                schema_fingerprint: events.schema_fingerprint.to_string(),
                start_offset_inclusive: 0,
                end_offset_exclusive: e1_ev.len() as u64,
                event_time_watermark: wm(4_000 * s),
                batches: vec![mk_events(&e1_ev)],
            }],
        )?;
        let restored = restore_standing_runtime(rt.checkpoint()?)?;
        let page = restored.materialized_view_page(
            ScopedViewId {
                tenant_id: "tenant".to_owned(),
                program_id: format!("qx_{name}"),
                view_id: name.to_owned(),
            },
            SnapshotPageRequest::default(),
        )?;
        let got = norm_batches(&page.batches);
        assert!(!got.is_empty(), "{name} should emit windowed rows");
        if name == "cumulate_5m_1h" {
            // Event at 60s on 'a' falls in cumulative [0, 300), [0, 600), ..., [0, 3600) => 12 buckets!
            let a_rows = got.iter().filter(|l| l.starts_with("a|")).count();
            assert_eq!(a_rows, 12, "cumulate 5m/1h should produce 12 buckets for 'a': {got:?}");
        }
    }

    // 7. Fail-closed negative cases.
    for (label, sql) in [
        (
            "ntile_zero",
            "SELECT k, NTILE(0) OVER (PARTITION BY k ORDER BY ts) FROM qx_events",
        ),
        (
            "cumulate_fanout_over_1024",
            "SELECT k, window_start, window_end, COUNT(*) FROM CUMULATE(qx_events, ts, INTERVAL '1 second', INTERVAL '2000 seconds') GROUP BY k, window_start, window_end",
        ),
        (
            "cumulate_step_gt_size",
            "SELECT k, window_start, window_end, COUNT(*) FROM CUMULATE(qx_events, ts, INTERVAL '600 seconds', INTERVAL '300 seconds') GROUP BY k, window_start, window_end",
        ),
    ] {
        let res = try_plan_datafusion_generic_dag_view(sql, std::slice::from_ref(&events), label, Default::default()).await?;
        assert!(res.is_none(), "expected fail-closed None for {label}");
    }

    assert!(
        failures.is_empty(),
        "100x query expansion oracle failures ({}):\n{}",
        failures.len(),
        failures.join("\n")
    );
    Ok(())
}
