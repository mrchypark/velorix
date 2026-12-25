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
                ArrowPhysicalTypeV1::Int64 => VelorixLogicalTypeV1::Int64,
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
