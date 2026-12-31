use super::*;
use velorix_core::delta::{encode_kv_ordered, TypedBinaryKey};
use velorix_core::view_plan::{
    lower_supported_typed_join_project_sql_to_logical_plan,
    validate_supported_typed_join_project_sql, SupportedTypedJoinProjectPlanV1,
};

pub struct TwoInputJoinRuntime {
    identity: StandingProgramIdentity,
    catalogs: Vec<VelorixRelationCatalogV1>,
    input_schemas: Vec<RelationSchema>,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedJoinViewPlan,
    logical_plan: VelorixLogicalViewPlanV1,
    execution_binding: JoinExecutionBindingV1,
    comparison_graph: Option<JoinSpecializationComparisonGraph>,
    engine: KeyedAggregateKernel,
    join: JoinOperator,
    published_output_map: BTreeMap<String, DeltaRecord>,
    filtered_aggregate_state_map: BTreeMap<String, DeltaRecord>,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    applied_epochs: BTreeMap<String, LogicalEpoch>,
}

pub(super) fn public_join_delta(
    delta: &DeltaBatch,
    plan: &SupportedJoinViewPlan,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    let outputs = supported_join_view_plan_aggregate_outputs(plan);
    project_aggregate_delta_outputs(delta.clone(), &outputs)?
        .net_rows()
        .map(DeltaBatch::from_records)
        .map_err(|_| invalid_runtime_state())
}

#[cfg(test)]
mod checkpoint_row_cost_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn public_delta_omits_hidden_group_state_and_cancels_metadata_only_changes() {
        let plan: SupportedJoinViewPlan = serde_json::from_value(json!({
            "left_input_relation_id":"orders", "right_input_relation_id":"customers", "join_kind":"full",
            "left_join_key_column_id":"customer_id", "right_join_key_column_id":"customer_id",
            "group_key_relation_id":"orders", "group_key_column_id":"customer_id",
            "sum_value_relation_id":"orders", "sum_value_column_id":"amount", "right_value_column_id":"region"
        })).unwrap();
        let before = json!({"sum": 9, "count": 1, "__velorix_left_join_group_row_count_v1": 1, (sum_qualifying_count_key("sum")): 1});
        let after = json!({"sum": 9, "count": 1, "__velorix_left_join_group_row_count_v1": 2, (sum_qualifying_count_key("sum")): 2});
        let row = |value, weight| {
            DeltaRecord::new(
                DeltaKey::from_json(json!("a")),
                DeltaValue::from_json(value),
                weight,
            )
        };
        let delta = DeltaBatch::from_records(vec![row(before, -1), row(after, 1)]);
        assert!(public_join_delta(&delta, &plan)
            .unwrap()
            .records()
            .is_empty());
        let visible = public_join_delta(&DeltaBatch::from_records(vec![row(json!({"sum":9,"count":1,"__velorix_left_join_group_row_count_v1":1,(sum_qualifying_count_key("sum")):1}),1)]), &plan).unwrap();
        assert_eq!(
            visible.records()[0].value.as_json(),
            &json!({"sum":9,"count":1})
        );
        let null_sum = json!({"sum":0,"count":1,"__velorix_left_join_group_row_count_v1":1,(sum_qualifying_count_key("sum")):0});
        let zero_sum = json!({"sum":0,"count":1,"__velorix_left_join_group_row_count_v1":1,(sum_qualifying_count_key("sum")):1});
        for (old, new, old_value, new_value) in [
            (&null_sum, &zero_sum, Value::Null, json!(0)),
            (&zero_sum, &null_sum, json!(0), Value::Null),
        ] {
            let raw = DeltaBatch::from_records(vec![row(old.clone(), -1), row(new.clone(), 1)]);
            let projected = public_join_delta(&raw, &plan).unwrap();
            assert_eq!(projected.records().len(), 2);
            assert!(projected.records().iter().any(
                |r| r.weight == -1 && r.value.as_json() == &json!({"sum":old_value,"count":1})
            ));
            assert!(
                projected
                    .records()
                    .iter()
                    .any(|r| r.weight == 1
                        && r.value.as_json() == &json!({"sum":new_value,"count":1}))
            );
        }
        let mut avg_plan = plan.clone();
        avg_plan.aggregate_outputs = vec![SupportedAggregateOutput {
            function: LogicalPlanAggregateFunctionV1::Avg,
            input_column_id: Some("amount".into()),
            input_relation_side: Some(SupportedAggregateInputRelationSide::Left),
            input_expression: None,
            output_column_id: "mean".into(),
        }];
        let avg = row(
            json!({"mean":{"kind":FILTERED_INTEGER_AVG_STATE_KIND,"sum":"1","count":"3"},"__velorix_left_join_group_row_count_v1":3}),
            1,
        );
        let projected = public_join_delta(&DeltaBatch::from_records(vec![avg]), &avg_plan).unwrap();
        assert_eq!(
            projected.records()[0].value.as_json()["mean"]
                .as_f64()
                .unwrap()
                .to_bits(),
            (1.0_f64 / 3.0).to_bits()
        );
    }

    #[test]
    fn factory_count_only_zero_group_survives_restore_and_retraction() {
        use arrow::{
            array::{Int64Array, StringArray},
            datatypes::{DataType, Field, Schema},
            record_batch::RecordBatch,
        };
        use std::sync::Arc;
        use velorix_core::{
            relation::{
                RelationOperationV1, VelorixLogicalTypeV1, VelorixRelationSchemaV1,
                CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
            },
            standing_program::{BuiltinRuntimeIdentity, NativeCodePolicy},
            view_contract::ColumnSchema,
        };
        let catalog = |relation: &str, key: &str, value: &str, nullable: bool| {
            let column =
                |name: &str, ordinal, logical, physical, role, nullable| RelationColumnV1 {
                    column_id: name.into(),
                    name: name.into(),
                    ordinal,
                    logical_type: logical,
                    physical_arrow_type: physical,
                    nullable,
                    semantic_role: role,
                };
            VelorixRelationCatalogV1::from_relation_schema(
                VelorixRelationSchemaV1 {
                    relation_id: relation.into(),
                    relation_name: relation.into(),
                    relation_version: "v1".into(),
                    columns: vec![
                        column(
                            key,
                            0,
                            VelorixLogicalTypeV1::Utf8,
                            ArrowPhysicalTypeV1::Utf8,
                            RelationSemanticRoleV1::PrimaryKey,
                            false,
                        ),
                        column(
                            value,
                            1,
                            VelorixLogicalTypeV1::Int64,
                            ArrowPhysicalTypeV1::Int64,
                            RelationSemanticRoleV1::Value,
                            nullable,
                        ),
                        column(
                            "delta",
                            2,
                            VelorixLogicalTypeV1::Int64,
                            ArrowPhysicalTypeV1::Int64,
                            RelationSemanticRoleV1::Weight,
                            false,
                        ),
                    ],
                    primary_key_column_ids: vec![key.into()],
                    weight_column_id: "delta".into(),
                    allowed_operations: vec![RelationOperationV1::Insert],
                    event_time_column_id: None,
                },
                CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
            )
            .unwrap()
        };
        let left = catalog("scores", "user_id", "score", true);
        let right = catalog("accounts", "account_id", "amount", false);
        let catalogs = vec![left.clone(), right.clone()];
        let schemas = catalogs
            .iter()
            .map(|catalog| catalog_input_relation_schema(catalog).unwrap())
            .collect::<Vec<_>>();
        for (filtered, value) in [(true, Some(0)), (false, None)] {
            let sql = if filtered {
                "select a.account_id, count(*) filter (where s.score > 0) as n from scores s join accounts a on s.user_id = a.account_id group by a.account_id"
            } else {
                "select a.account_id, count(s.score) as n from scores s join accounts a on s.user_id = a.account_id group by a.account_id"
            };
            let output = RelationSchema {
                relation_id: "view".into(),
                relation_name: "view".into(),
                relation_version: "v1".into(),
                schema_fingerprint: "view-schema".into(),
                primary_key: vec!["account_id".into()],
                columns: vec![
                    ColumnSchema {
                        name: "account_id".into(),
                        data_type: SqlDataType::Utf8,
                        nullable: false,
                    },
                    ColumnSchema {
                        name: "n".into(),
                        data_type: SqlDataType::Int64,
                        nullable: false,
                    },
                ],
            };
            let plan = lower_supported_sql_to_logical_plan(sql, &catalogs, &output).unwrap();
            let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan } = &plan.execution
            else {
                panic!("COUNT test must use join runtime")
            };
            if filtered {
                assert!(
                    plan.aggregate_filter_exprs.contains_key("n"),
                    "Core must preserve COUNT FILTER"
                );
            }
            let identity = StandingProgramIdentity {
                tenant_id: "tenant".into(),
                program_id: "join-count".into(),
                view_ids: vec!["view".into()],
                sql_hash: stable_bytes_hash(sql.as_bytes()),
                input_catalog_hash: format!("sha256:{}", "1".repeat(64)),
                output_schema_hash: format!("sha256:{}", "2".repeat(64)),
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
            let mut runtime = create_standing_runtime_with_sql_and_catalogs(
                &identity,
                &catalogs,
                sql,
                &schemas,
                &[output],
            )
            .unwrap();
            let input = |catalog: &VelorixRelationCatalogV1,
                         key: &str,
                         column: &str,
                         nullable,
                         start,
                         end,
                         value: Option<i64>,
                         weight| {
                let batch = RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new(key, DataType::Utf8, false),
                        Field::new(column, DataType::Int64, nullable),
                        Field::new("delta", DataType::Int64, false),
                    ])),
                    vec![
                        Arc::new(StringArray::from(vec!["alice"])),
                        Arc::new(Int64Array::from(vec![value])),
                        Arc::new(Int64Array::from(vec![weight])),
                    ],
                )
                .unwrap();
                RelationInputBatch::source_relation(
                    catalog.relation_schema.relation_id.clone(),
                    "v1".into(),
                    format!("{}-stream", catalog.relation_schema.relation_id),
                    0,
                    catalog.schema_fingerprint.to_string(),
                    start,
                    end,
                    None,
                    vec![batch],
                )
            };
            let commit = runtime
                .apply_changes(
                    1,
                    EpochIdempotencyKey::new("count-initial").unwrap(),
                    vec![
                        input(&left, "user_id", "score", true, 0, 1, value, 2),
                        input(&right, "account_id", "amount", false, 0, 1, Some(1), 1),
                    ],
                )
                .unwrap();
            let check = |commit: &EpochCommit| {
                let batch = &commit.output_batches[0].batches[0];
                assert_eq!(batch.num_rows(), 1);
                let count = batch
                    .column_by_name("n")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(count.value(0), 0);
                assert!(!batch.schema().field_with_name("n").unwrap().is_nullable());
            };
            check(&commit);
            runtime = restore_standing_runtime(runtime.checkpoint().unwrap()).unwrap();
            let page = runtime
                .materialized_view_page(
                    ScopedViewId {
                        tenant_id: "tenant".into(),
                        program_id: "join-count".into(),
                        view_id: "view".into(),
                    },
                    SnapshotPageRequest {
                        committed_epoch: Some(1),
                        page_token: None,
                        max_rows: None,
                    },
                )
                .unwrap();
            assert_eq!(page.batches[0].num_rows(), 1);
            let count = page.batches[0]
                .column_by_name("n")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(count.value(0), 0);
            let commit = runtime
                .apply_changes(
                    2,
                    EpochIdempotencyKey::new("count-retract").unwrap(),
                    vec![input(&left, "user_id", "score", true, 1, 2, value, -1)],
                )
                .unwrap();
            check(&commit);
        }
    }

    #[test]
    fn join_runtime_rejects_tampered_group_counts_and_continues_after_restore() {
        use arrow::{
            array::{Float64Array, Int64Array, StringArray},
            datatypes::{DataType, Field, Schema},
            record_batch::RecordBatch,
        };
        use std::sync::Arc;
        use velorix_core::{
            relation::{
                RelationOperationV1, VelorixLogicalTypeV1, VelorixRelationSchemaV1,
                CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
            },
            standing_program::{BuiltinRuntimeIdentity, NativeCodePolicy},
            view_contract::ColumnSchema,
        };
        let catalog = |relation: &str, key: &str, value: &str| {
            let column = |name: &str, ordinal, logical, physical, role| RelationColumnV1 {
                column_id: name.into(),
                name: name.into(),
                ordinal,
                logical_type: logical,
                physical_arrow_type: physical,
                nullable: false,
                semantic_role: role,
            };
            VelorixRelationCatalogV1::from_relation_schema(
                VelorixRelationSchemaV1 {
                    relation_id: relation.into(),
                    relation_name: relation.into(),
                    relation_version: "v1".into(),
                    columns: vec![
                        column(
                            key,
                            0,
                            VelorixLogicalTypeV1::Utf8,
                            ArrowPhysicalTypeV1::Utf8,
                            RelationSemanticRoleV1::PrimaryKey,
                        ),
                        column(
                            value,
                            1,
                            VelorixLogicalTypeV1::Int64,
                            ArrowPhysicalTypeV1::Int64,
                            RelationSemanticRoleV1::Value,
                        ),
                        column(
                            "delta",
                            2,
                            VelorixLogicalTypeV1::Int64,
                            ArrowPhysicalTypeV1::Int64,
                            RelationSemanticRoleV1::Weight,
                        ),
                    ],
                    primary_key_column_ids: vec![key.into()],
                    weight_column_id: "delta".into(),
                    allowed_operations: vec![RelationOperationV1::Insert],
                    event_time_column_id: None,
                },
                CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
            )
            .unwrap()
        };
        let left = catalog("scores", "user_id", "score");
        let right = catalog("accounts", "account_id", "amount");
        let catalogs = vec![left.clone(), right.clone()];
        let sql = "select a.account_id, avg(s.score) filter (where s.score > 0) as mean from scores s join accounts a on s.user_id = a.account_id where a.amount > 0 group by a.account_id";
        let output = RelationSchema {
            relation_id: "view".into(),
            relation_name: "view".into(),
            relation_version: "v1".into(),
            schema_fingerprint: "view-schema".into(),
            primary_key: vec!["account_id".into()],
            columns: vec![
                ColumnSchema {
                    name: "account_id".into(),
                    data_type: SqlDataType::Utf8,
                    nullable: false,
                },
                ColumnSchema {
                    name: "mean".into(),
                    data_type: SqlDataType::Float64,
                    nullable: true,
                },
            ],
        };
        let identity = StandingProgramIdentity {
            tenant_id: "tenant".into(),
            program_id: "join".into(),
            view_ids: vec!["view".into()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: format!("sha256:{}", "1".repeat(64)),
            output_schema_hash: format!("sha256:{}", "2".repeat(64)),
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
        let inputs = catalogs
            .iter()
            .map(|catalog| catalog_input_relation_schema(catalog).unwrap())
            .collect::<Vec<_>>();
        let mut runtime = create_standing_runtime_with_sql_and_catalogs(
            &identity,
            &catalogs,
            sql,
            &inputs,
            std::slice::from_ref(&output),
        )
        .unwrap();
        let input = |catalog: &VelorixRelationCatalogV1,
                     key: &str,
                     value: &str,
                     start,
                     end,
                     ids: Vec<&str>,
                     values: Vec<i64>,
                     weights: Vec<i64>| {
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new(key, DataType::Utf8, false),
                    Field::new(value, DataType::Int64, false),
                    Field::new("delta", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(ids)),
                    Arc::new(Int64Array::from(values)),
                    Arc::new(Int64Array::from(weights)),
                ],
            )
            .unwrap();
            RelationInputBatch::source_relation(
                catalog.relation_schema.relation_id.clone(),
                "v1".into(),
                format!("{}-stream", catalog.relation_schema.relation_id),
                0,
                catalog.schema_fingerprint.to_string(),
                start,
                end,
                None,
                vec![batch],
            )
        };
        let logical =
            lower_supported_join_view_sql_to_logical_plan(sql, &catalogs, &output).unwrap();
        let mut reference =
            create_common_dag_reference_standing_runtime_with_logical_plan_and_catalogs(
                &identity,
                &catalogs,
                logical,
                &inputs,
                std::slice::from_ref(&output),
            )
            .unwrap();
        reference
            .apply_changes(
                1,
                EpochIdempotencyKey::new("reference-initial").unwrap(),
                vec![
                    input(
                        &left,
                        "user_id",
                        "score",
                        0,
                        1,
                        vec!["alice"],
                        vec![5],
                        vec![1],
                    ),
                    input(
                        &right,
                        "account_id",
                        "amount",
                        0,
                        1,
                        vec!["alice"],
                        vec![1],
                        vec![1],
                    ),
                ],
            )
            .unwrap();
        let reference_checkpoint = reference.checkpoint().unwrap();
        assert!(restore_standing_runtime(reference_checkpoint.clone()).is_ok());
        let small_budget = RuntimeResourceLimits {
            max_expansion_rows: 1,
            ..RuntimeResourceLimits::default()
        };
        assert!(
            restore_standing_runtime_with_limits(reference_checkpoint.clone(), small_budget)
                .is_err()
        );
        let original: JoinCheckpointPayload = velorix_core::arrow_state::from_state(
            &reference_checkpoint.state_payload.as_ref().unwrap().payload,
        )
        .unwrap();
        for corruption in [
            "group_count",
            "aggregate",
            "avg_invalid_state",
            "avg_exceeds_group",
            "published",
            "epoch",
        ] {
            let mut bad = original.clone();
            let graph = bad.comparison_graph.as_mut().unwrap();
            if corruption == "epoch" {
                graph.logical_epoch += 1;
            } else if corruption == "published" {
                let node = graph
                    .operators
                    .iter_mut()
                    .find(|node| node.node_id == "publish")
                    .unwrap();
                let NativeOperatorStateV1::Binary { right_state, .. } = &mut node.state else {
                    panic!("publisher state")
                };
                *right_state = DeltaBatch::default();
                bad.published_output = Some(DeltaBatch::default());
            } else {
                let node = graph
                    .operators
                    .iter_mut()
                    .find(|node| node.node_id == "aggregate")
                    .unwrap();
                let NativeOperatorStateV1::Unary { state } = &mut node.state else {
                    panic!("aggregate state")
                };
                let mut rows = state.records().to_vec();
                let mut fields = rows[0].value.as_json().as_object().unwrap().clone();
                if corruption == "group_count" {
                    fields.insert(left_join_group_row_count_key().into(), json!(99));
                } else if corruption == "avg_invalid_state" {
                    fields
                        .get_mut("mean")
                        .unwrap()
                        .as_object_mut()
                        .unwrap()
                        .insert("count".into(), json!("0"));
                } else if corruption == "avg_exceeds_group" {
                    fields
                        .get_mut("mean")
                        .unwrap()
                        .as_object_mut()
                        .unwrap()
                        .insert("count".into(), json!("2"));
                } else {
                    fields.remove("mean");
                }
                rows[0].value = DeltaValue::from_json(Value::Object(fields));
                *state = DeltaBatch::from_records(rows);
                let changed = state.clone();
                let publisher = graph
                    .operators
                    .iter_mut()
                    .find(|node| node.node_id == "publish")
                    .unwrap();
                let NativeOperatorStateV1::Binary {
                    left_state,
                    right_state,
                } = &mut publisher.state
                else {
                    panic!("publisher state")
                };
                *left_state = changed.clone();
                if corruption == "avg_invalid_state"
                    || corruption == "avg_exceeds_group"
                    || corruption == "group_count"
                {
                    *right_state = changed.clone();
                    bad.published_output = Some(changed);
                }
            }
            let state = velorix_core::arrow_state::to_state(&bad).unwrap();
            let mut tampered = reference_checkpoint.clone();
            tampered.state_root.content_hash = stable_bytes_hash(state.as_bytes());
            tampered.state_payload.as_mut().unwrap().payload = state;
            let err = restore_standing_runtime(tampered)
                .err()
                .expect("tampered join checkpoint must fail restore");
            assert!(
                !err.is_empty(),
                "corruption {corruption}: expected diagnostic error"
            );
        }
        let narrow_sql = "select s.user_id as account_id, sum(s.score) as sum, count(*) as count from scores s left join accounts a on s.user_id = a.account_id group by s.user_id";
        let mut narrow_identity = identity.clone();
        narrow_identity.sql_hash = stable_bytes_hash(narrow_sql.as_bytes());
        let mut narrow_output = output.clone();
        narrow_output.columns.truncate(1);
        for name in ["sum", "count"] {
            narrow_output.columns.push(ColumnSchema {
                name: name.into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            });
        }
        let mut narrow = create_standing_runtime_with_sql_and_catalogs(
            &narrow_identity,
            &catalogs,
            narrow_sql,
            &inputs,
            &[narrow_output],
        )
        .unwrap();
        narrow
            .apply_changes(
                1,
                EpochIdempotencyKey::new("narrow-initial").unwrap(),
                vec![
                    input(
                        &left,
                        "user_id",
                        "score",
                        0,
                        1,
                        vec!["alice"],
                        vec![5],
                        vec![1],
                    ),
                    input(
                        &right,
                        "account_id",
                        "amount",
                        0,
                        1,
                        vec!["alice"],
                        vec![1],
                        vec![1],
                    ),
                ],
            )
            .unwrap();
        let narrow_checkpoint = narrow.checkpoint().unwrap();
        assert!(restore_standing_runtime(narrow_checkpoint.clone()).is_ok());
        let err = restore_standing_runtime_with_limits(narrow_checkpoint.clone(), small_budget)
            .err()
            .expect("small budget must reject narrow checkpoint restore");
        assert!(
            err.contains("runtime_expansion_rows")
                || err.contains("limit")
                || err.contains("byte")
                || err.contains("budget")
                || err.contains("checkpoint"),
            "unexpected error: {err}"
        );
        let mut narrow_payload: JoinCheckpointPayload = velorix_core::arrow_state::from_state(
            &narrow_checkpoint.state_payload.as_ref().unwrap().payload,
        )
        .unwrap();
        assert!(narrow_left_count_tracks_group_rows(&narrow_payload.plan, &catalogs).unwrap());
        let mut count_column_plan = narrow_payload.plan.clone();
        count_column_plan.aggregate_outputs =
            supported_join_view_plan_aggregate_outputs(&count_column_plan);
        count_column_plan.aggregate_outputs[1].input_column_id = Some("score".into());
        assert!(!narrow_left_count_tracks_group_rows(&count_column_plan, &catalogs).unwrap());
        let mut rows = narrow_payload.filtered_aggregate_state.records().to_vec();
        let mut fields = rows[0].value.as_json().as_object().unwrap().clone();
        fields.insert("count".into(), json!(99));
        rows[0].value = DeltaValue::from_json(Value::Object(fields));
        narrow_payload.filtered_aggregate_state = DeltaBatch::from_records(rows);
        narrow_payload.published_output = Some(narrow_payload.filtered_aggregate_state.clone());
        let state = velorix_core::arrow_state::to_state(&narrow_payload).unwrap();
        let mut tampered = narrow_checkpoint;
        tampered.state_root.content_hash = stable_bytes_hash(state.as_bytes());
        tampered.state_payload.as_mut().unwrap().payload = state;
        let err = restore_standing_runtime(tampered)
            .err()
            .expect("corrupted narrow count must fail restore");
        assert!(
            err.contains("count") || err.contains("state") || err.contains("checkpoint"),
            "unexpected error: {err}"
        );
        runtime
            .apply_changes(
                1,
                EpochIdempotencyKey::new("join-initial").unwrap(),
                vec![
                    input(
                        &left,
                        "user_id",
                        "score",
                        0,
                        4,
                        vec!["alice", "alice", "alice", "bob"],
                        vec![5, 7, 0, 9],
                        vec![1, 1, 1, 1],
                    ),
                    input(
                        &right,
                        "account_id",
                        "amount",
                        0,
                        2,
                        vec!["alice", "bob"],
                        vec![1, -1],
                        vec![1, 1],
                    ),
                ],
            )
            .unwrap();
        let checkpoint = runtime.checkpoint().unwrap();
        let decoded: JoinCheckpointPayload = velorix_core::arrow_state::from_state(
            &checkpoint.state_payload.as_ref().unwrap().payload,
        )
        .unwrap();
        let mut sum_plan = decoded.plan.clone();
        let mut sum_output = sum_plan.aggregate_outputs[0].clone();
        sum_output.function = LogicalPlanAggregateFunctionV1::Sum;
        sum_output.output_column_id = "total".into();
        sum_plan.aggregate_outputs.push(sum_output);
        let mut sum_rows = decoded.filtered_aggregate_state.net_rows().unwrap();
        let mut fields = sum_rows[0].value.as_json().as_object().unwrap().clone();
        fields.insert("total".into(), json!(0));
        fields.insert(sum_qualifying_count_key("total"), json!(0));
        sum_rows[0].value = DeltaValue::from_json(Value::Object(fields));
        let check_sum = |rows: &[DeltaRecord]| {
            validate_join_group_counts(
                &decoded.left_state,
                &decoded.right_state,
                &DeltaBatch::from_records(rows.to_vec()),
                &sum_plan,
                &catalogs,
                RuntimeResourceLimits::default(),
            )
        };
        assert!(check_sum(&sum_rows).is_ok());
        for bad in [None, Some(json!(-1)), Some(json!(4))] {
            let mut rows = sum_rows.clone();
            let mut fields = rows[0].value.as_json().as_object().unwrap().clone();
            if let Some(bad) = bad {
                fields.insert(sum_qualifying_count_key("total"), bad);
            } else {
                fields.remove(&sum_qualifying_count_key("total"));
            }
            rows[0].value = DeltaValue::from_json(Value::Object(fields));
            let err = check_sum(&rows).expect_err("invalid sum qualifying count must fail");
            assert!(
                matches!(
                    err,
                    StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                        | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. }
                ),
                "unexpected error: {err}"
            );
        }
        let mut sum_only = sum_plan.clone();
        sum_only.aggregate_outputs = vec![sum_plan.aggregate_outputs.last().unwrap().clone()];
        sum_only.aggregate_filter_exprs.clear();
        sum_only.group_key_column_id = "amount".into();
        for (physical, good, bad) in [
            (ArrowPhysicalTypeV1::Int64, json!(0), json!(9)),
            (
                ArrowPhysicalTypeV1::Float64,
                json!({"sum":-0.0,"count":0}),
                json!({"sum":9.0,"count":0}),
            ),
            (
                ArrowPhysicalTypeV1::Decimal128 {
                    precision: 10,
                    scale: 2,
                },
                json!({"sum":"0.00","count":0}),
                json!({"sum":"9.00","count":0}),
            ),
        ] {
            let mut typed_catalogs = catalogs.clone();
            typed_catalogs[0]
                .relation_schema
                .columns
                .iter_mut()
                .find(|column| column.column_id == "score")
                .unwrap()
                .physical_arrow_type = physical;
            for (value, valid) in [(good, true), (bad, false)] {
                let mut rows = sum_rows.clone();
                rows[0].key = DeltaKey::from_json(json!(1));
                let mut fields = rows[0].value.as_json().as_object().unwrap().clone();
                fields.insert("total".into(), value);
                rows[0].value = DeltaValue::from_json(Value::Object(fields));
                assert_eq!(
                    validate_join_group_counts(
                        &decoded.left_state,
                        &decoded.right_state,
                        &DeltaBatch::from_records(rows),
                        &sum_only,
                        &typed_catalogs,
                        RuntimeResourceLimits::default(),
                    )
                    .is_ok(),
                    valid
                );
            }
        }
        for (physical, value, qualifying, valid) in [
            (
                ArrowPhysicalTypeV1::Int64,
                json!({"sum":0,"count":0}),
                0,
                false,
            ),
            (
                ArrowPhysicalTypeV1::Int64,
                json!({"sum":9,"count":1}),
                1,
                false,
            ),
            (ArrowPhysicalTypeV1::Int64, json!(9), 1, true),
            (ArrowPhysicalTypeV1::Float64, json!(0), 0, true),
            (ArrowPhysicalTypeV1::Float64, json!(9), 1, false),
            (
                ArrowPhysicalTypeV1::Decimal128 {
                    precision: 10,
                    scale: 2,
                },
                json!(0),
                0,
                true,
            ),
            (
                ArrowPhysicalTypeV1::Decimal128 {
                    precision: 10,
                    scale: 2,
                },
                json!(9),
                1,
                false,
            ),
        ] {
            let mut typed_catalogs = catalogs.clone();
            typed_catalogs[0]
                .relation_schema
                .columns
                .iter_mut()
                .find(|column| column.column_id == "score")
                .unwrap()
                .physical_arrow_type = physical;
            let mut rows = sum_rows.clone();
            rows[0].key = DeltaKey::from_json(json!(1));
            let mut fields = rows[0].value.as_json().as_object().unwrap().clone();
            fields.insert("total".into(), value);
            fields.insert(sum_qualifying_count_key("total"), json!(qualifying));
            rows[0].value = DeltaValue::from_json(Value::Object(fields));
            assert_eq!(
                validate_join_group_counts(
                    &decoded.left_state,
                    &decoded.right_state,
                    &DeltaBatch::from_records(rows),
                    &sum_only,
                    &typed_catalogs,
                    RuntimeResourceLimits::default(),
                )
                .is_ok(),
                valid
            );
        }
        for (physical, input_value) in [
            (ArrowPhysicalTypeV1::Float64, json!(3.5)),
            (
                ArrowPhysicalTypeV1::Decimal128 {
                    precision: 10,
                    scale: 2,
                },
                json!("3.50"),
            ),
        ] {
            let mut typed_catalogs = catalogs.clone();
            let score = typed_catalogs[0]
                .relation_schema
                .columns
                .iter_mut()
                .find(|column| column.column_id == "score")
                .unwrap();
            score.physical_arrow_type = physical;
            score.nullable = true;
            let mut filtered = sum_only.clone();
            filtered.aggregate_filter_exprs.insert(
                "total".into(),
                JoinPredicateExpr::Atom {
                    predicate: JoinRowPredicate {
                        relation_id: "scores".into(),
                        predicate: RowPredicate {
                            column_id: "score".into(),
                            op: PredicateOp::IsNotNull,
                            literal: Value::Null,
                        },
                    },
                },
            );
            let key = DeltaKey::from_json(json!("alice"));
            let right_value = DeltaValue::from_json(json!(1));
            let make_joined = |left: Value| {
                DeltaRecord::new(
                    key.clone(),
                    join_output_value(&DeltaValue::from_json(left), &right_value).unwrap(),
                    1,
                )
            };
            let (empty, _) = apply_filtered_join_aggregate_delta(
                &DeltaBatch::default(),
                &DeltaBatch::from_records([make_joined(Value::Null)]),
                &filtered,
                &typed_catalogs,
            )
            .unwrap();
            let arrow = velorix_core::arrow_state::to_state(&empty).unwrap();
            let restored: DeltaBatch = velorix_core::arrow_state::from_state(&arrow).unwrap();
            let left = DeltaBatch::from_records([DeltaRecord::new(
                key.clone(),
                DeltaValue::from_json(Value::Null),
                1,
            )]);
            let right =
                DeltaBatch::from_records([DeltaRecord::new(key.clone(), right_value.clone(), 1)]);
            validate_join_group_counts(
                &left,
                &right,
                &restored,
                &filtered,
                &typed_catalogs,
                RuntimeResourceLimits::default(),
            )
            .unwrap();
            let (updated, _) = apply_filtered_join_aggregate_delta(
                &restored,
                &DeltaBatch::from_records([make_joined(input_value.clone())]),
                &filtered,
                &typed_catalogs,
            )
            .unwrap();
            let left_after = DeltaBatch::from_records([
                DeltaRecord::new(key.clone(), DeltaValue::from_json(Value::Null), 1),
                DeltaRecord::new(key.clone(), DeltaValue::from_json(input_value), 1),
            ]);
            validate_join_group_counts(
                &left_after,
                &right,
                &updated,
                &filtered,
                &typed_catalogs,
                RuntimeResourceLimits::default(),
            )
            .unwrap();
            assert_eq!(
                updated.records()[0].value.as_json()[sum_qualifying_count_key("total")],
                json!(1)
            );
        }
        let mut float = Map::new();
        float.insert("total".into(), zeroed_filtered_avg_value());
        for amount in [0.1, 0.2] {
            update_filtered_avg_value(&mut float, "total", amount, 1).unwrap();
        }
        for amount in [0.1, 0.2] {
            update_filtered_avg_value(&mut float, "total", amount, -1).unwrap();
        }
        assert_eq!(float["total"]["count"], json!(0));
        assert_eq!(float["total"]["sum"].as_f64(), Some(0.0));
        let mut decimal = Map::new();
        decimal.insert("total".into(), json!(0));
        update_filtered_decimal_sum(&mut decimal, "total", &[(json!("3.50"), 1)], 10, 2).unwrap();
        update_filtered_decimal_sum(&mut decimal, "total", &[(json!("3.50"), -1)], 10, 2).unwrap();
        assert_eq!(decimal["total"], json!({"sum":"0.00","count":0}));
        let mut transition_plan = sum_plan.clone();
        transition_plan.aggregate_outputs = vec![
            transition_plan.aggregate_outputs.last().unwrap().clone(),
            SupportedAggregateOutput {
                function: LogicalPlanAggregateFunctionV1::Count,
                input_column_id: None,
                input_relation_side: None,
                input_expression: None,
                output_column_id: "n".into(),
            },
        ];
        transition_plan.aggregate_filter_exprs.clear();
        transition_plan.aggregate_filter_exprs.insert(
            "total".into(),
            JoinPredicateExpr::Atom {
                predicate: JoinRowPredicate {
                    relation_id: "scores".into(),
                    predicate: RowPredicate {
                        column_id: "score".into(),
                        op: PredicateOp::GtEq,
                        literal: json!(0),
                    },
                },
            },
        );
        let joined = |value, weight| {
            DeltaRecord::new(
                DeltaKey::from_json(json!("alice")),
                join_output_value(
                    &DeltaValue::from_json(json!(value)),
                    &DeltaValue::from_json(json!(1)),
                )
                .unwrap(),
                weight,
            )
        };
        let (mut state, _) = apply_filtered_join_aggregate_delta(
            &DeltaBatch::default(),
            &DeltaBatch::from_records([joined(-1, 1)]),
            &transition_plan,
            &catalogs,
        )
        .unwrap();
        let total = &transition_plan.aggregate_outputs[0];
        let check_total = |state: &DeltaBatch, expected: Value, qualifying| {
            let fields = state.records()[0].value.as_json().as_object().unwrap();
            assert_eq!(
                fields[&sum_qualifying_count_key("total")],
                json!(qualifying)
            );
            assert_eq!(project_aggregate_value(fields, total).unwrap(), expected);
        };
        check_total(&state, Value::Null, 0);
        (state, _) = apply_filtered_join_aggregate_delta(
            &state,
            &DeltaBatch::from_records([joined(-1, -1), joined(0, 1)]),
            &transition_plan,
            &catalogs,
        )
        .unwrap();
        check_total(&state, json!(0), 1);
        (state, _) = apply_filtered_join_aggregate_delta(
            &state,
            &DeltaBatch::from_records([joined(0, -1), joined(-1, 1)]),
            &transition_plan,
            &catalogs,
        )
        .unwrap();
        check_total(&state, Value::Null, 0);
        let mut null_plan = transition_plan.clone();
        null_plan.aggregate_filter_exprs.clear();
        let mut null_catalogs = catalogs.clone();
        {
            let nullable_left = &mut null_catalogs[0];
            nullable_left
                .relation_schema
                .columns
                .iter_mut()
                .find(|column| column.column_id == "score")
                .unwrap()
                .nullable = true;
            nullable_left.schema_fingerprint =
                velorix_core::relation::SchemaFingerprintV1::for_relation_schema(
                    &nullable_left.relation_schema,
                )
                .unwrap();
            nullable_left.incremental_relation.schema_fingerprint =
                nullable_left.schema_fingerprint.clone();
        }
        assert!(join_needs_group_row_count(&null_plan, &null_catalogs).unwrap());
        let null_record = DeltaRecord::new(
            DeltaKey::from_json(json!("alice")),
            join_output_value(
                &DeltaValue::from_json(Value::Null),
                &DeltaValue::from_json(json!(1)),
            )
            .unwrap(),
            1,
        );
        let (null_state, _) = apply_filtered_join_aggregate_delta(
            &DeltaBatch::default(),
            &DeltaBatch::from_records([null_record]),
            &null_plan,
            &null_catalogs,
        )
        .unwrap();
        check_total(&null_state, Value::Null, 0);
        let plain_sql = "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id";
        let mut plain_identity = identity.clone();
        plain_identity.sql_hash = stable_bytes_hash(plain_sql.as_bytes());
        let mut plain_output = output.clone();
        plain_output.columns[1] = ColumnSchema {
            name: "sum".into(),
            data_type: SqlDataType::Int64,
            nullable: true,
        };
        plain_output.columns.push(ColumnSchema {
            name: "count".into(),
            data_type: SqlDataType::Int64,
            nullable: false,
        });
        let plain_inputs = null_catalogs
            .iter()
            .map(|catalog| catalog_input_relation_schema(catalog).unwrap())
            .collect::<Vec<_>>();
        let logical =
            lower_supported_sql_to_logical_plan(plain_sql, &null_catalogs, &plain_output).unwrap();
        let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan } = &logical.execution
        else {
            panic!("expected specialized join path")
        };
        assert!(join_plan_uses_runtime_aggregate_state_for_catalog(
            plan,
            &null_catalogs[0]
        ));
        assert!(join_plan_preserves_nullable_left_values(&null_catalogs[0], plan).unwrap());
        let mut plain = create_standing_runtime_with_sql_and_catalogs(
            &plain_identity,
            &null_catalogs,
            plain_sql,
            &plain_inputs,
            &[plain_output],
        )
        .unwrap();
        let nullable_input = |value: Option<i64>, weight: i64, start: u64| {
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("user_id", DataType::Utf8, false),
                    Field::new("score", DataType::Int64, true),
                    Field::new("delta", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec!["alice"])),
                    Arc::new(Int64Array::from(vec![value])),
                    Arc::new(Int64Array::from(vec![weight])),
                ],
            )
            .unwrap();
            RelationInputBatch::source_relation(
                "scores".into(),
                "v1".into(),
                "scores-plain-stream".into(),
                0,
                null_catalogs[0].schema_fingerprint.to_string(),
                start,
                start + 1,
                None,
                vec![batch],
            )
        };
        let check_plain = |commit: &EpochCommit, expected: Option<i64>, expected_count: i64| {
            let batch = &commit.output_batches[0].batches[0];
            assert_eq!(batch.num_rows(), 1);
            let sums = batch
                .column_by_name("sum")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let counts = batch
                .column_by_name("count")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            match expected {
                Some(value) => {
                    assert!(!sums.is_null(0));
                    assert_eq!(sums.value(0), value);
                }
                None => assert!(sums.is_null(0)),
            }
            assert_eq!(counts.value(0), expected_count);
        };
        let first = plain
            .apply_changes(
                1,
                EpochIdempotencyKey::new("plain-null-1").unwrap(),
                vec![
                    nullable_input(None, 1, 0),
                    input(
                        &null_catalogs[1],
                        "account_id",
                        "amount",
                        0,
                        1,
                        vec!["alice"],
                        vec![1],
                        vec![1],
                    ),
                ],
            )
            .unwrap();
        check_plain(&first, None, 1);
        plain = restore_standing_runtime(plain.checkpoint().unwrap()).unwrap();
        let second = plain
            .apply_changes(
                2,
                EpochIdempotencyKey::new("plain-null-2").unwrap(),
                vec![nullable_input(Some(0), 1, 1)],
            )
            .unwrap();
        check_plain(&second, Some(0), 2);
        let third = plain
            .apply_changes(
                3,
                EpochIdempotencyKey::new("plain-null-3").unwrap(),
                vec![nullable_input(Some(0), -1, 2)],
            )
            .unwrap();
        check_plain(&third, None, 1);
        validate_join_metadata_aliases(&decoded.plan, &catalogs).unwrap();
        let mut generated = decoded.plan.clone();
        generated.aggregate_outputs[0].output_column_id = "__velorix_count_one".into();
        let filter = generated.aggregate_filter_exprs.remove("mean").unwrap();
        generated
            .aggregate_filter_exprs
            .insert("__velorix_count_one".into(), filter);
        validate_join_metadata_aliases(&generated, &catalogs).unwrap();

        let reserved = left_join_group_row_count_key();
        let mut bad_plan = decoded.plan.clone();
        bad_plan.aggregate_outputs[0].output_column_id = reserved.into();
        let filter = bad_plan.aggregate_filter_exprs.remove("mean").unwrap();
        bad_plan
            .aggregate_filter_exprs
            .insert(reserved.into(), filter);
        assert!(matches!(
            validate_join_metadata_aliases(&bad_plan, &catalogs),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        let error = TwoInputJoinRuntime::new_with_plan(
            identity.clone(),
            catalogs.clone(),
            inputs.clone(),
            decoded.output_schema.clone(),
            decoded.view_sql.clone(),
            bad_plan.clone(),
            decoded.logical_plan.clone(),
        )
        .err()
        .expect("reserved alias must fail at construction");
        assert!(
            error.to_string().contains("reserved_metadata_alias"),
            "{error}"
        );

        let mut bad_payload = decoded.clone();
        bad_payload.plan = bad_plan.clone();
        let state = velorix_core::arrow_state::to_state(&bad_payload).unwrap();
        let mut bad_checkpoint = checkpoint.clone();
        bad_checkpoint.state_root.content_hash = stable_bytes_hash(state.as_bytes());
        bad_checkpoint.state_payload.as_mut().unwrap().payload = state;
        let error = restore_standing_runtime(bad_checkpoint)
            .err()
            .expect("reserved alias must fail on restore");
        assert!(error.contains("reserved_metadata_alias"), "{error}");

        let mut sum_alias_plan = decoded.plan.clone();
        let mut sum_output = sum_alias_plan.aggregate_outputs[0].clone();
        sum_output.function = LogicalPlanAggregateFunctionV1::Sum;
        sum_output.output_column_id = "total".into();
        sum_alias_plan.aggregate_outputs.push(sum_output);
        let alias = sum_qualifying_count_key("total");
        sum_alias_plan.aggregate_outputs[0].output_column_id = alias.clone();
        let filter = sum_alias_plan
            .aggregate_filter_exprs
            .remove("mean")
            .unwrap();
        sum_alias_plan.aggregate_filter_exprs.insert(alias, filter);
        assert!(matches!(
            validate_join_metadata_aliases(&sum_alias_plan, &catalogs),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        let mut singleton = decoded.plan.clone();
        singleton.aggregate_output_identity =
            Some(velorix_core::view_plan::SupportedAggregateOutputIdentity::Singleton);
        let zero = DeltaBatch::from_records([DeltaRecord::new(
            DeltaKey::from_json(singleton_aggregate_key("join_state")),
            DeltaValue::from_json(json!({
                "__velorix_left_join_group_row_count_v1": 0,
                "mean": zeroed_filtered_integer_avg_value(),
            })),
            1,
        )]);
        validate_join_group_counts(
            &DeltaBatch::default(),
            &DeltaBatch::default(),
            &zero,
            &singleton,
            &catalogs,
            RuntimeResourceLimits::default(),
        )
        .unwrap();
        let bad_zero = DeltaBatch::from_records([DeltaRecord::new(
            DeltaKey::from_json(singleton_aggregate_key("join_state")),
            DeltaValue::from_json(json!({
                "__velorix_left_join_group_row_count_v1": 0,
                "mean": {"kind": FILTERED_INTEGER_AVG_STATE_KIND, "sum": "1", "count": "1"},
            })),
            1,
        )]);
        assert!(validate_join_group_counts(
            &DeltaBatch::default(),
            &DeltaBatch::default(),
            &bad_zero,
            &singleton,
            &catalogs,
            RuntimeResourceLimits::default(),
        )
        .is_err());
        let mut rows = decoded.filtered_aggregate_state.net_rows().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].value.as_json()[left_join_group_row_count_key()].as_i64(),
            Some(3)
        );
        for bad in [None, Some(json!(-1)), Some(json!(2)), Some(json!(4))] {
            let mut payload = decoded.clone();
            let mut fields = rows[0].value.as_json().as_object().unwrap().clone();
            match bad {
                Some(value) => {
                    fields.insert(left_join_group_row_count_key().into(), value);
                }
                None => {
                    fields.remove(left_join_group_row_count_key());
                }
            }
            rows[0].value = DeltaValue::from_json(Value::Object(fields));
            payload.filtered_aggregate_state = DeltaBatch::from_records(rows.clone());
            let state = velorix_core::arrow_state::to_state(&payload).unwrap();
            let mut corrupted = checkpoint.clone();
            corrupted.state_root.content_hash = stable_bytes_hash(state.as_bytes());
            corrupted.state_payload.as_mut().unwrap().payload = state;
            let err = restore_standing_runtime(corrupted)
                .err()
                .expect("corrupted left-join group row count must fail restore");
            assert!(
                err.contains("count")
                    || err.contains("state")
                    || err.contains("checkpoint")
                    || err.contains("invalid"),
                "unexpected error: {err}"
            );
            rows = decoded.filtered_aggregate_state.net_rows().unwrap();
        }
        let limits = RuntimeResourceLimits {
            max_expansion_rows: 1,
            ..RuntimeResourceLimits::default()
        };
        let err = restore_standing_runtime_with_limits(checkpoint.clone(), limits)
            .err()
            .expect("max_expansion_rows=1 must reject restore");
        assert!(
            err.contains("expansion")
                || err.contains("row")
                || err.contains("limit")
                || err.contains("budget"),
            "unexpected error: {err}"
        );
        let retained_bound = decoded
            .left_state
            .records()
            .iter()
            .chain(decoded.right_state.records())
            .chain(decoded.filtered_aggregate_state.records())
            .map(|row| restore_join_record_bound(row).unwrap())
            .sum();
        let limits = RuntimeResourceLimits {
            max_expansion_bytes: retained_bound,
            ..RuntimeResourceLimits::default()
        };
        let err = restore_standing_runtime_with_limits(checkpoint.clone(), limits)
            .err()
            .expect("tight max_expansion_bytes must reject restore");
        assert!(
            err.contains("expansion")
                || err.contains("byte")
                || err.contains("limit")
                || err.contains("budget"),
            "unexpected error: {err}"
        );
        runtime = restore_standing_runtime(checkpoint).unwrap();
        let commit = runtime
            .apply_changes(
                2,
                EpochIdempotencyKey::new("join-retract").unwrap(),
                vec![input(
                    &left,
                    "user_id",
                    "score",
                    4,
                    5,
                    vec!["alice"],
                    vec![5],
                    vec![-1],
                )],
            )
            .unwrap();
        let batch = &commit.output_batches[0].batches[0];
        let means = batch
            .column_by_name("mean")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(means.value(0), 7.0);
        let commit = runtime
            .apply_changes(
                3,
                EpochIdempotencyKey::new("join-filter-empty").unwrap(),
                vec![input(
                    &left,
                    "user_id",
                    "score",
                    5,
                    6,
                    vec!["alice"],
                    vec![7],
                    vec![-1],
                )],
            )
            .unwrap();
        let batch = &commit.output_batches[0].batches[0];
        let means = batch
            .column_by_name("mean")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(means.is_null(0));
    }

    #[test]
    fn join_nullability_uses_each_aggregate_filter_and_keeps_counts_nonnull() {
        use velorix_core::view_contract::{
            catalog_from_published_relation_binding, published_relation_binding_v1, ColumnSchema,
            SqlDataType,
        };
        let schema = RelationSchema {
            relation_id: "orders".into(),
            relation_name: "orders".into(),
            relation_version: "v1".into(),
            schema_fingerprint: format!("sha256:{}", "1".repeat(64)),
            primary_key: vec!["customer_id".into()],
            columns: vec![
                ColumnSchema {
                    name: "customer_id".into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
                ColumnSchema {
                    name: "amount".into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
            ],
        };
        let binding = published_relation_binding_v1(
            "orders",
            1,
            &format!("sha256:{}", "2".repeat(64)),
            &schema,
        )
        .unwrap();
        let left = catalog_from_published_relation_binding(&binding).unwrap();
        let mut nullable_left = left.clone();
        nullable_left
            .relation_schema
            .columns
            .iter_mut()
            .find(|column| column.column_id == "amount")
            .unwrap()
            .nullable = true;
        let right = left.clone();
        let mut plan: SupportedJoinViewPlan = serde_json::from_value(json!({
            "left_input_relation_id":"orders", "right_input_relation_id":"customers", "join_kind":"inner",
            "left_join_key_column_id":"customer_id", "right_join_key_column_id":"customer_id",
            "group_key_relation_id":"customers", "group_key_column_id":"customer_id",
            "sum_value_relation_id":"orders", "sum_value_column_id":"amount", "right_value_column_id":"region"
        })).unwrap();
        let predicate = JoinPredicateExpr::Atom {
            predicate: JoinRowPredicate {
                relation_id: "orders".into(),
                predicate: RowPredicate {
                    column_id: "amount".into(),
                    op: PredicateOp::Gt,
                    literal: json!(0),
                },
            },
        };
        for function in [
            LogicalPlanAggregateFunctionV1::Sum,
            LogicalPlanAggregateFunctionV1::Avg,
            LogicalPlanAggregateFunctionV1::Min,
            LogicalPlanAggregateFunctionV1::Max,
        ] {
            let aggregate = SupportedAggregateOutput {
                function,
                input_column_id: Some("amount".into()),
                input_relation_side: Some(SupportedAggregateInputRelationSide::Left),
                input_expression: None,
                output_column_id: "value".into(),
            };
            assert!(!join_aggregate_output_is_nullable(
                &plan, &aggregate, &left, &right
            ));
            assert!(join_aggregate_output_is_nullable(
                &plan,
                &aggregate,
                &nullable_left,
                &right
            ));
            plan.aggregate_filter_exprs
                .insert("other".into(), predicate.clone());
            assert!(!join_aggregate_output_is_nullable(
                &plan, &aggregate, &left, &right
            ));
            plan.aggregate_filter_exprs
                .insert("value".into(), predicate.clone());
            assert!(join_aggregate_output_is_nullable(
                &plan, &aggregate, &left, &right
            ));
            plan.aggregate_filter_exprs.clear();
        }
        for function in [
            LogicalPlanAggregateFunctionV1::Count,
            LogicalPlanAggregateFunctionV1::CountDistinct,
        ] {
            let aggregate = SupportedAggregateOutput {
                function,
                input_column_id: Some("amount".into()),
                input_relation_side: Some(SupportedAggregateInputRelationSide::Left),
                input_expression: None,
                output_column_id: "n".into(),
            };
            plan.aggregate_filter_exprs
                .insert("n".into(), predicate.clone());
            assert!(!join_aggregate_output_is_nullable(
                &plan,
                &aggregate,
                &nullable_left,
                &right
            ));
        }
        plan.aggregate_filter_exprs.clear();
        let mut aggregate = SupportedAggregateOutput {
            function: LogicalPlanAggregateFunctionV1::Avg,
            input_column_id: Some("amount".into()),
            input_relation_side: Some(SupportedAggregateInputRelationSide::Left),
            input_expression: Some(SupportedProjectionExpr::Typed {
                program: Box::new(TypedExprProgramV1 {
                    encoding_version: 1,
                    root: TypedExprNodeV1 {
                        result_type: RuntimeScalarTypeV1::Int64,
                        nullable: true,
                        kind: TypedExprKindV1::Column {
                            column_id: "amount".into(),
                        },
                    },
                }),
                bindings: vec![],
            }),
            output_column_id: "value".into(),
        };
        assert!(join_aggregate_output_is_nullable(
            &plan, &aggregate, &left, &right
        ));
        if let Some(SupportedProjectionExpr::Typed { program, .. }) =
            &mut aggregate.input_expression
        {
            program.root.nullable = false;
        }
        assert!(!join_aggregate_output_is_nullable(
            &plan,
            &aggregate,
            &nullable_left,
            &right
        ));
        plan.aggregate_outputs = vec![SupportedAggregateOutput {
            function: LogicalPlanAggregateFunctionV1::Sum,
            input_column_id: Some("amount".into()),
            input_relation_side: Some(SupportedAggregateInputRelationSide::Left),
            input_expression: Some(SupportedProjectionExpr::Column {
                column_id: "amount".into(),
            }),
            output_column_id: "total".into(),
        }];
        assert!(join_needs_group_row_count(&plan, &[left, right]).unwrap());
    }

    #[test]
    fn inner_join_avg_keeps_group_when_no_input_qualifies_across_restore() {
        use velorix_core::view_contract::{
            catalog_from_published_relation_binding, published_relation_binding_v1, ColumnSchema,
            SqlDataType,
        };
        let catalog = |name: &str, value: &str, data_type: SqlDataType, nullable: bool| {
            let schema = RelationSchema {
                relation_id: name.into(),
                relation_name: name.into(),
                relation_version: "v1".into(),
                schema_fingerprint: format!("sha256:{}", "1".repeat(64)),
                primary_key: vec!["customer_id".into()],
                columns: vec![
                    ColumnSchema {
                        name: "customer_id".into(),
                        data_type: SqlDataType::Int64,
                        nullable: false,
                    },
                    ColumnSchema {
                        name: value.into(),
                        data_type,
                        nullable,
                    },
                ],
            };
            let binding = published_relation_binding_v1(
                name,
                1,
                &format!("sha256:{}", "2".repeat(64)),
                &schema,
            )
            .unwrap();
            catalog_from_published_relation_binding(&binding).unwrap()
        };
        let catalogs = [
            catalog("orders", "amount", SqlDataType::Int64, true),
            catalog("customers", "region", SqlDataType::Utf8, false),
        ];
        for filtered in [false, true] {
            let mut plan: SupportedJoinViewPlan = serde_json::from_value(json!({
                "left_input_relation_id":"orders", "right_input_relation_id":"customers", "join_kind":"inner",
                "left_join_key_column_id":"customer_id", "right_join_key_column_id":"customer_id",
                "group_key_relation_id":"customers", "group_key_column_id":"customer_id",
                "sum_value_relation_id":"orders", "sum_value_column_id":"amount", "right_value_column_id":"region",
                "aggregate_outputs":[{"function":"avg", "input_column_id":"amount", "input_relation_side":"left", "output_column_id":"mean"}]
            })).unwrap();
            if filtered {
                plan.aggregate_filter_exprs.insert(
                    "mean".into(),
                    JoinPredicateExpr::Atom {
                        predicate: JoinRowPredicate {
                            relation_id: "orders".into(),
                            predicate: RowPredicate {
                                column_id: "amount".into(),
                                op: PredicateOp::Gt,
                                literal: json!(0),
                            },
                        },
                    },
                );
            }
            let mut join = new_join_operator();
            let record = |value: Value, weight| {
                DeltaBatch::from_records([DeltaRecord::new(
                    DeltaKey::from_json(json!(1)),
                    DeltaValue::from_json(value),
                    weight,
                )])
            };
            let left = record(if filtered { json!(0) } else { Value::Null }, 1);
            let right = record(json!("north"), 1);
            let first = join
                .prepare_epoch(
                    1,
                    &[(JoinInputSide::Left, &left), (JoinInputSide::Right, &right)],
                )
                .unwrap();
            let joined =
                prepared_join_output_for_plan(&join, &first, SupportedJoinKind::Inner).unwrap();
            let (state, _) = apply_filtered_join_aggregate_delta(
                &DeltaBatch::default(),
                &joined,
                &plan,
                &catalogs,
            )
            .unwrap();
            assert_eq!(state.records().len(), 1);
            assert_eq!(
                project_filtered_avg_value(&state.records()[0].value.as_json()["mean"]).unwrap(),
                Some(Value::Null)
            );
            join.commit_prepared_epoch(first).unwrap();
            let positive = record(json!(3), 1);
            let next = join
                .prepare_epoch(2, &[(JoinInputSide::Left, &positive)])
                .unwrap();
            let joined =
                prepared_join_output_for_plan(&join, &next, SupportedJoinKind::Inner).unwrap();
            let (state, _) =
                apply_filtered_join_aggregate_delta(&state, &joined, &plan, &catalogs).unwrap();
            assert_eq!(
                project_filtered_avg_value(&state.records()[0].value.as_json()["mean"])
                    .unwrap()
                    .unwrap()
                    .as_f64(),
                Some(3.0)
            );
            join.commit_prepared_epoch(next).unwrap();
            let arrow = velorix_core::arrow_state::to_state(&state).unwrap();
            let restored: DeltaBatch = velorix_core::arrow_state::from_state(&arrow).unwrap();
            let retract = record(json!(3), -1);
            let next = join
                .prepare_epoch(3, &[(JoinInputSide::Left, &retract)])
                .unwrap();
            let joined =
                prepared_join_output_for_plan(&join, &next, SupportedJoinKind::Inner).unwrap();
            let (state, _) =
                apply_filtered_join_aggregate_delta(&restored, &joined, &plan, &catalogs).unwrap();
            assert_eq!(state.records().len(), 1);
            assert_eq!(
                project_filtered_avg_value(&state.records()[0].value.as_json()["mean"]).unwrap(),
                Some(Value::Null)
            );
        }
    }

    #[test]
    fn decimal_sum_reuses_checked_128_bit_state() {
        let mut row = Map::new();
        update_filtered_decimal_sum(
            &mut row,
            "total",
            &[(json!("90000000000000000.25"), 1)],
            20,
            2,
        )
        .unwrap();
        update_filtered_decimal_sum(&mut row, "total", &[(json!("1.50"), 1)], 20, 2).unwrap();
        assert_eq!(row["total"]["sum"], json!("90000000000000001.75"));
        let mut row: Map<String, Value> =
            serde_json::from_slice(&serde_json::to_vec(&row).unwrap()).unwrap();
        update_filtered_decimal_sum(&mut row, "total", &[(json!("1.50"), -1)], 20, 2).unwrap();
        let before = row.clone();
        assert!(update_filtered_decimal_sum(
            &mut row,
            "total",
            &[(json!("999999999999999999.99"), 1)],
            20,
            2
        )
        .is_err());
        assert_eq!(row, before);
        update_filtered_decimal_sum(
            &mut row,
            "total",
            &[(json!("90000000000000000.25"), -1)],
            20,
            2,
        )
        .unwrap();
        assert_eq!(row["total"]["count"], json!(0));
    }

    #[test]
    fn decimal_sum_allows_valid_final_value_after_128_bit_intermediate_overflow() {
        let mut wide = Map::new();
        update_filtered_decimal_sum(
            &mut wide,
            "total",
            &[
                (json!("99999999999999999999999999999999999999"), 1),
                (json!("99999999999999999999999999999999999999"), 1),
                (json!("99999999999999999999999999999999999999"), -1),
            ],
            38,
            0,
        )
        .unwrap();
        assert_eq!(
            wide["total"]["sum"],
            json!("99999999999999999999999999999999999999")
        );
        let mut weighted = Map::new();
        update_filtered_decimal_sum(
            &mut weighted,
            "total",
            &[
                (json!("99999999999999999999999999999999999999"), 2),
                (json!("99999999999999999999999999999999999998"), -2),
                (json!("0"), 1),
            ],
            38,
            0,
        )
        .unwrap();
        assert_eq!(weighted["total"]["sum"], json!("2"));
        let mut existing = Map::new();
        update_filtered_decimal_sum(
            &mut existing,
            "total",
            &[(json!("-99999999999999999999999999999999999999"), 1)],
            38,
            0,
        )
        .unwrap();
        update_filtered_decimal_sum(
            &mut existing,
            "total",
            &[(json!("99999999999999999999999999999999999999"), 2)],
            38,
            0,
        )
        .unwrap();
        assert_eq!(
            existing["total"]["sum"],
            json!("99999999999999999999999999999999999999")
        );
    }

    #[test]
    fn decimal_payload_join_state_updates_and_restores_before_admission() {
        use velorix_core::view_contract::{
            catalog_from_published_relation_binding, published_relation_binding_v1, ColumnSchema,
            SqlDataType,
        };
        let schema = RelationSchema {
            relation_id: "orders".into(),
            relation_name: "orders".into(),
            relation_version: "v1".into(),
            schema_fingerprint: format!("sha256:{}", "1".repeat(64)),
            primary_key: vec!["id".into()],
            columns: vec![
                ColumnSchema {
                    name: "id".into(),
                    data_type: SqlDataType::Utf8,
                    nullable: false,
                },
                ColumnSchema {
                    name: "amount".into(),
                    data_type: SqlDataType::Decimal {
                        precision: 20,
                        scale: 2,
                    },
                    nullable: false,
                },
            ],
        };
        let binding = published_relation_binding_v1(
            "orders",
            1,
            &format!("sha256:{}", "2".repeat(64)),
            &schema,
        )
        .unwrap();
        let catalog = catalog_from_published_relation_binding(&binding).unwrap();
        let plan: SupportedJoinViewPlan = serde_json::from_value(json!({
            "left_input_relation_id":"orders", "right_input_relation_id":"customers", "join_kind":"inner",
            "left_join_key_column_id":"id", "right_join_key_column_id":"id", "group_key_relation_id":"customers",
            "group_key_column_id":"region", "sum_value_relation_id":"orders", "sum_value_column_id":"amount",
            "right_value_column_id":"region", "aggregate_outputs":[{"function":"sum", "input_column_id":"amount", "input_relation_side":"left", "output_column_id":"total"}]
        })).unwrap();
        let left = |id, amount, weight| {
            DeltaRecord::new(
                DeltaKey::from_json(json!(id)),
                DeltaValue::from_json(json!(amount)),
                weight,
            )
        };
        let mut join = new_join_operator();
        let initial_left = DeltaBatch::from_records([left("a", "10.25", 1), left("b", "2.50", 1)]);
        let initial_right = DeltaBatch::from_records([left("a", "gold", 1), left("b", "gold", 1)]);
        let prepared = join
            .prepare_epoch(
                1,
                &[
                    (JoinInputSide::Left, &initial_left),
                    (JoinInputSide::Right, &initial_right),
                ],
            )
            .unwrap();
        let joined =
            prepared_join_output_for_plan(&join, &prepared, SupportedJoinKind::Inner).unwrap();
        let (state, _) = apply_filtered_join_aggregate_delta(
            &DeltaBatch::default(),
            &joined,
            &plan,
            std::slice::from_ref(&catalog),
        )
        .unwrap();
        assert_eq!(
            state.records()[0].value.as_json()["total"]["sum"],
            json!("12.75")
        );
        join.commit_prepared_epoch(prepared).unwrap();
        let mut join = restore_join_operator(&join.left_state(), &join.right_state()).unwrap();
        let state: DeltaBatch =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        let update = DeltaBatch::from_records([left("a", "10.25", -1), left("a", "20.50", 1)]);
        let prepared = join
            .prepare_epoch(2, &[(JoinInputSide::Left, &update)])
            .unwrap();
        let joined =
            prepared_join_output_for_plan(&join, &prepared, SupportedJoinKind::Inner).unwrap();
        let (state, _) = apply_filtered_join_aggregate_delta(
            &state,
            &joined,
            &plan,
            std::slice::from_ref(&catalog),
        )
        .unwrap();
        assert_eq!(
            state.records()[0].value.as_json()["total"]["sum"],
            json!("23.00")
        );
        join.commit_prepared_epoch(prepared).unwrap();
        let retract = DeltaBatch::from_records([left("b", "2.50", -1)]);
        let prepared = join
            .prepare_epoch(3, &[(JoinInputSide::Left, &retract)])
            .unwrap();
        let joined =
            prepared_join_output_for_plan(&join, &prepared, SupportedJoinKind::Inner).unwrap();
        let (state, _) = apply_filtered_join_aggregate_delta(
            &state,
            &joined,
            &plan,
            std::slice::from_ref(&catalog),
        )
        .unwrap();
        assert_eq!(
            state.records()[0].value.as_json()["total"]["sum"],
            json!("20.50")
        );
        let joined_row = |amount, weight| {
            DeltaRecord::new(
                DeltaKey::from_json(json!("a")),
                DeltaValue::from_json(
                    join_output_value(
                        &DeltaValue::from_json(json!(amount)),
                        &DeltaValue::from_json(json!("gold")),
                    )
                    .unwrap()
                    .as_json()
                    .clone(),
                ),
                weight,
            )
        };
        let changes = DeltaBatch::from_records([
            joined_row("999999999999999999.99", 1),
            joined_row("20.50", -1),
        ]);
        let (state, _) = apply_filtered_join_aggregate_delta(
            &state,
            &changes,
            &plan,
            std::slice::from_ref(&catalog),
        )
        .unwrap();
        assert_eq!(
            state.records()[0].value.as_json()["total"]["sum"],
            json!("999999999999999999.99")
        );
        let saved = state.clone();
        let overflow = DeltaBatch::from_records([joined_row("0.01", 1)]);
        assert!(apply_filtered_join_aggregate_delta(
            &state,
            &overflow,
            &plan,
            std::slice::from_ref(&catalog)
        )
        .is_err());
        assert_eq!(state, saved);
        let state: DeltaBatch =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        let last = DeltaBatch::from_records([joined_row("999999999999999999.99", -1)]);
        let (state, _) = apply_filtered_join_aggregate_delta(
            &state,
            &last,
            &plan,
            std::slice::from_ref(&catalog),
        )
        .unwrap();
        assert!(state.records().is_empty());
        let mut wide_catalog = catalog;
        let amount = wide_catalog
            .relation_schema
            .columns
            .iter_mut()
            .find(|column| column.column_id == "amount")
            .unwrap();
        amount.physical_arrow_type = ArrowPhysicalTypeV1::Decimal128 {
            precision: 38,
            scale: 0,
        };
        let wide = "99999999999999999999999999999999999999";
        let changes = DeltaBatch::from_records([
            joined_row(wide, 1),
            joined_row(wide, 1),
            joined_row(wide, -1),
        ]);
        let (state, _) = apply_filtered_join_aggregate_delta(
            &DeltaBatch::default(),
            &changes,
            &plan,
            &[wide_catalog],
        )
        .unwrap();
        assert_eq!(
            state.records()[0].value.as_json()["total"]["sum"],
            json!(wide)
        );
    }

    #[derive(Serialize)]
    struct RetainedRows {
        logical_epoch: LogicalEpoch,
        left_state: DeltaBatch,
        right_state: DeltaBatch,
        output: DeltaBatch,
    }

    fn record(key: &str, value: &str, weight: i64) -> DeltaRecord {
        DeltaRecord::new(
            DeltaKey::from_json(serde_json::json!({"key": key})),
            DeltaValue::from_json(serde_json::json!({"value": value})),
            weight,
        )
    }

    fn measured_rows(checkpoint: &RetainedRows) -> usize {
        checkpoint_rows_cost(checkpoint.left_state.records()).unwrap()
            + checkpoint_rows_cost(checkpoint.right_state.records()).unwrap()
            + checkpoint_rows_cost(checkpoint.output.records()).unwrap()
    }

    #[test]
    fn integer_avg_join_keeps_exact_state_across_arrow_roundtrip() {
        use velorix_core::view_contract::{
            catalog_from_published_relation_binding, published_relation_binding_v1, ColumnSchema,
            SqlDataType,
        };
        let schema = RelationSchema {
            relation_id: "orders".into(),
            relation_name: "orders".into(),
            relation_version: "v1".into(),
            schema_fingerprint: format!("sha256:{}", "1".repeat(64)),
            primary_key: vec!["customer_id".into()],
            columns: vec![
                ColumnSchema {
                    name: "customer_id".into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
                ColumnSchema {
                    name: "amount".into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
            ],
        };
        let binding = published_relation_binding_v1(
            "orders",
            1,
            &format!("sha256:{}", "2".repeat(64)),
            &schema,
        )
        .unwrap();
        let catalogs = [catalog_from_published_relation_binding(&binding).unwrap()];
        let plan: SupportedJoinViewPlan = serde_json::from_value(json!({
            "left_input_relation_id":"orders", "right_input_relation_id":"customers", "join_kind":"inner",
            "left_join_key_column_id":"customer_id", "right_join_key_column_id":"customer_id",
            "group_key_relation_id":"customers", "group_key_column_id":"region",
            "sum_value_relation_id":"orders", "sum_value_column_id":"amount", "right_value_column_id":"region",
            "aggregate_outputs":[{"function":"avg", "input_column_id":"amount", "input_relation_side":"left", "output_column_id":"mean"}]
        })).unwrap();
        let mut join = new_join_operator();
        let left = DeltaBatch::from_records([
            DeltaRecord::new(
                DeltaKey::from_json(json!(1)),
                DeltaValue::from_json(json!(9_007_199_254_740_992_i64)),
                1,
            ),
            DeltaRecord::new(
                DeltaKey::from_json(json!(2)),
                DeltaValue::from_json(json!(1)),
                1,
            ),
            DeltaRecord::new(
                DeltaKey::from_json(json!(3)),
                DeltaValue::from_json(json!(-9_007_199_254_740_992_i64)),
                1,
            ),
        ]);
        let right = DeltaBatch::from_records((1..=3).map(|id| {
            DeltaRecord::new(
                DeltaKey::from_json(json!(id)),
                DeltaValue::from_json(json!("north")),
                1,
            )
        }));
        let prepared = join
            .prepare_epoch(
                1,
                &[(JoinInputSide::Left, &left), (JoinInputSide::Right, &right)],
            )
            .unwrap();
        let joined =
            prepared_join_output_for_plan(&join, &prepared, SupportedJoinKind::Inner).unwrap();
        let (state, _) =
            apply_filtered_join_aggregate_delta(&DeltaBatch::default(), &joined, &plan, &catalogs)
                .unwrap();
        assert_eq!(
            project_filtered_avg_value(&state.records()[0].value.as_json()["mean"])
                .unwrap()
                .unwrap()
                .as_f64(),
            Some(1.0 / 3.0)
        );
        let arrow = velorix_core::arrow_state::to_state(&state).unwrap();
        let decoded: DeltaBatch = velorix_core::arrow_state::from_state(&arrow).unwrap();
        validate_join_filtered_avg_checkpoint(
            &decoded,
            &plan,
            &catalogs,
            &supported_join_view_plan_aggregate_outputs(&plan),
        )
        .unwrap();
        let mut float_schema = schema.clone();
        float_schema.columns[1].data_type = SqlDataType::Float64;
        let float_binding = published_relation_binding_v1(
            "orders",
            1,
            &format!("sha256:{}", "2".repeat(64)),
            &float_schema,
        )
        .unwrap();
        let float_catalogs = [catalog_from_published_relation_binding(&float_binding).unwrap()];
        let mut float_join = new_join_operator();
        let float_left = DeltaBatch::from_records([DeltaRecord::new(
            DeltaKey::from_json(json!(1)),
            DeltaValue::from_json(json!(3.5)),
            1,
        )]);
        let float_right = DeltaBatch::from_records([DeltaRecord::new(
            DeltaKey::from_json(json!(1)),
            DeltaValue::from_json(json!("north")),
            1,
        )]);
        let float_epoch = float_join
            .prepare_epoch(
                1,
                &[
                    (JoinInputSide::Left, &float_left),
                    (JoinInputSide::Right, &float_right),
                ],
            )
            .unwrap();
        let float_joined =
            prepared_join_output_for_plan(&float_join, &float_epoch, SupportedJoinKind::Inner)
                .unwrap();
        let (float_state, _) = apply_filtered_join_aggregate_delta(
            &DeltaBatch::default(),
            &float_joined,
            &plan,
            &float_catalogs,
        )
        .unwrap();
        float_join.commit_prepared_epoch(float_epoch).unwrap();
        let encoded = velorix_core::arrow_state::to_state(&float_state).unwrap();
        let restored: DeltaBatch = velorix_core::arrow_state::from_state(&encoded).unwrap();
        validate_join_filtered_avg_checkpoint(
            &restored,
            &plan,
            &float_catalogs,
            &supported_join_view_plan_aggregate_outputs(&plan),
        )
        .unwrap();
        validate_join_group_counts(
            &float_join.left_state(),
            &float_join.right_state(),
            &restored,
            &plan,
            &float_catalogs,
            RuntimeResourceLimits::default(),
        )
        .unwrap();
        let mut float_rows = restored.records().to_vec();
        let mut fields = float_rows[0].value.as_json().as_object().unwrap().clone();
        fields
            .get_mut("mean")
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert("count".into(), json!(2));
        float_rows[0].value = DeltaValue::from_json(Value::Object(fields));
        assert!(validate_join_group_counts(
            &float_join.left_state(),
            &float_join.right_state(),
            &DeltaBatch::from_records(float_rows),
            &plan,
            &float_catalogs,
            RuntimeResourceLimits::default()
        )
        .is_err());
        join.commit_prepared_epoch(prepared).unwrap();
        let retraction = DeltaBatch::from_records([DeltaRecord::new(
            DeltaKey::from_json(json!(2)),
            DeltaValue::from_json(json!(1)),
            -1,
        )]);
        let next = join
            .prepare_epoch(2, &[(JoinInputSide::Left, &retraction)])
            .unwrap();
        let joined = prepared_join_output_for_plan(&join, &next, SupportedJoinKind::Inner).unwrap();
        let (state, _) =
            apply_filtered_join_aggregate_delta(&decoded, &joined, &plan, &catalogs).unwrap();
        assert_eq!(
            project_filtered_avg_value(&state.records()[0].value.as_json()["mean"])
                .unwrap()
                .unwrap()
                .as_f64(),
            Some(0.0)
        );
    }

    #[test]
    fn payload_group_tracks_zero_sum_and_retractions_after_restore() {
        use velorix_core::view_contract::{
            catalog_from_published_relation_binding, published_relation_binding_v1, ColumnSchema,
            SqlDataType,
        };
        let schema = RelationSchema {
            relation_id: "orders".into(),
            relation_name: "orders".into(),
            relation_version: "v1".into(),
            schema_fingerprint: format!("sha256:{}", "1".repeat(64)),
            primary_key: vec!["customer_id".into()],
            columns: vec![
                ColumnSchema {
                    name: "customer_id".into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
                ColumnSchema {
                    name: "amount".into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
            ],
        };
        let binding = published_relation_binding_v1(
            "orders",
            1,
            &format!("sha256:{}", "2".repeat(64)),
            &schema,
        )
        .unwrap();
        let catalogs = [catalog_from_published_relation_binding(&binding).unwrap()];
        let plan: SupportedJoinViewPlan = serde_json::from_value(serde_json::json!({
            "left_input_relation_id": "orders", "right_input_relation_id": "customers",
            "join_kind": "inner", "left_join_key_column_id": "customer_id",
            "right_join_key_column_id": "customer_id", "group_key_relation_id": "customers",
            "group_key_column_id": "region", "sum_value_relation_id": "orders",
            "sum_value_column_id": "amount", "right_value_column_id": "region",
            "aggregate_outputs": [{"function": "sum", "input_column_id": "amount",
                "input_relation_side": "left", "output_column_id": "total"}]
        }))
        .unwrap();
        let mut join = new_join_operator();
        let left = DeltaBatch::from_records([
            DeltaRecord::new(
                DeltaKey::from_json(json!(1)),
                DeltaValue::from_json(json!(10)),
                1,
            ),
            DeltaRecord::new(
                DeltaKey::from_json(json!(2)),
                DeltaValue::from_json(json!(-10)),
                1,
            ),
        ]);
        let right = DeltaBatch::from_records([
            DeltaRecord::new(
                DeltaKey::from_json(json!(1)),
                DeltaValue::from_json(json!("north")),
                1,
            ),
            DeltaRecord::new(
                DeltaKey::from_json(json!(2)),
                DeltaValue::from_json(json!("north")),
                1,
            ),
        ]);
        let prepared = join
            .prepare_epoch(
                1,
                &[(JoinInputSide::Left, &left), (JoinInputSide::Right, &right)],
            )
            .unwrap();
        let joined =
            prepared_join_output_for_plan(&join, &prepared, SupportedJoinKind::Inner).unwrap();
        let (state, _) =
            apply_filtered_join_aggregate_delta(&DeltaBatch::default(), &joined, &plan, &catalogs)
                .unwrap();
        assert_eq!(state.records().len(), 1);
        assert_eq!(state.records()[0].key.as_json(), &json!("north"));
        assert_eq!(state.records()[0].value.as_json()["total"], json!(0));
        join.commit_prepared_epoch(prepared).unwrap();

        let mut restored = restore_join_operator(&join.left_state(), &join.right_state()).unwrap();
        let state: DeltaBatch =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        let retract = DeltaBatch::from_records([DeltaRecord::new(
            DeltaKey::from_json(json!(1)),
            DeltaValue::from_json(json!(10)),
            -1,
        )]);
        let prepared = restored
            .prepare_epoch(2, &[(JoinInputSide::Left, &retract)])
            .unwrap();
        let joined =
            prepared_join_output_for_plan(&restored, &prepared, SupportedJoinKind::Inner).unwrap();
        let (state, _) =
            apply_filtered_join_aggregate_delta(&state, &joined, &plan, &catalogs).unwrap();
        assert_eq!(state.records()[0].value.as_json()["total"], json!(-10));
        restored.commit_prepared_epoch(prepared).unwrap();
        let retract = DeltaBatch::from_records([DeltaRecord::new(
            DeltaKey::from_json(json!(2)),
            DeltaValue::from_json(json!(-10)),
            -1,
        )]);
        let prepared = restored
            .prepare_epoch(3, &[(JoinInputSide::Left, &retract)])
            .unwrap();
        let joined =
            prepared_join_output_for_plan(&restored, &prepared, SupportedJoinKind::Inner).unwrap();
        let (state, _) =
            apply_filtered_join_aggregate_delta(&state, &joined, &plan, &catalogs).unwrap();
        assert!(state.records().is_empty());
    }

    #[test]
    fn left_payload_group_keeps_source_keys_and_null_through_match_and_restore() {
        let plan: SupportedJoinViewPlan = serde_json::from_value(json!({
            "left_input_relation_id": "customers", "right_input_relation_id": "orders",
            "join_kind": "left", "left_join_key_column_id": "customer_id",
            "right_join_key_column_id": "customer_id", "group_key_relation_id": "customers",
            "group_key_column_id": "region", "sum_value_relation_id": "customers",
            "sum_value_column_id": "region", "right_value_column_id": "order_id",
            "aggregate_outputs": [
                {"function": "count", "output_column_id": "all_rows"},
                {"function": "count", "input_column_id": "order_id",
                 "input_relation_side": "right", "output_column_id": "matched_rows"}
            ]
        }))
        .unwrap();
        let row = |key, value, weight| {
            DeltaRecord::new(
                DeltaKey::from_json(key),
                DeltaValue::from_json(value),
                weight,
            )
        };
        let left = DeltaBatch::from_records([
            row(json!("c1"), json!("north"), 1),
            row(json!("c2"), json!("north"), 1),
            row(json!("c3"), Value::Null, 1),
        ]);
        let mut join = new_join_operator();
        let prepared = join
            .prepare_epoch(1, &[(JoinInputSide::Left, &left)])
            .unwrap();
        let joined =
            prepared_join_output_for_plan(&join, &prepared, SupportedJoinKind::Left).unwrap();
        let (mut state, _) =
            apply_filtered_join_aggregate_delta(&DeltaBatch::default(), &joined, &plan, &[])
                .unwrap();
        let counts = |state: &DeltaBatch, key: Value| {
            state
                .records()
                .iter()
                .find(|row| row.key.as_json() == &key)
                .unwrap()
                .value
                .as_json()
                .clone()
        };
        assert_eq!(counts(&state, json!("north"))["all_rows"], json!(2));
        assert_eq!(counts(&state, Value::Null)["all_rows"], json!(1));
        assert_eq!(counts(&state, Value::Null)["matched_rows"], json!(0));
        join.commit_prepared_epoch(prepared).unwrap();

        let right = DeltaBatch::from_records([row(json!("c1"), json!("o1"), 1)]);
        let prepared = join
            .prepare_epoch(2, &[(JoinInputSide::Right, &right)])
            .unwrap();
        let joined =
            prepared_join_output_for_plan(&join, &prepared, SupportedJoinKind::Left).unwrap();
        (state, _) = apply_filtered_join_aggregate_delta(&state, &joined, &plan, &[]).unwrap();
        assert_eq!(counts(&state, json!("north"))["all_rows"], json!(2));
        assert_eq!(counts(&state, json!("north"))["matched_rows"], json!(1));
        join.commit_prepared_epoch(prepared).unwrap();

        let restored = restore_join_operator(&join.left_state(), &join.right_state()).unwrap();
        let state: DeltaBatch =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        let retract = DeltaBatch::from_records([row(json!("c1"), json!("o1"), -1)]);
        let prepared = restored
            .prepare_epoch(3, &[(JoinInputSide::Right, &retract)])
            .unwrap();
        let joined =
            prepared_join_output_for_plan(&restored, &prepared, SupportedJoinKind::Left).unwrap();
        let (state, _) = apply_filtered_join_aggregate_delta(&state, &joined, &plan, &[]).unwrap();
        assert_eq!(counts(&state, json!("north"))["all_rows"], json!(2));
        assert_eq!(counts(&state, json!("north"))["matched_rows"], json!(0));
        assert_eq!(counts(&state, Value::Null)["all_rows"], json!(1));
    }

    #[test]
    fn null_extended_right_columns_and_strict_aggregate_expression() {
        let plan: SupportedJoinViewPlan = serde_json::from_value(json!({
            "left_input_relation_id": "customers", "right_input_relation_id": "orders",
            "join_kind": "left", "left_join_key_column_id": "customer_id",
            "right_join_key_column_id": "customer_id", "group_key_relation_id": "customers",
            "group_key_column_id": "customer_id", "sum_value_relation_id": "customers",
            "sum_value_column_id": "customer_id", "right_value_column_id": "amount",
            "right_value_column_ids": ["amount", "tax"],
            "aggregate_outputs": [{"function": "sum", "input_column_id": "amount",
                "input_relation_side": "right", "output_column_id": "total",
                "input_expression": {"kind": "binary_int64", "op": "add",
                    "left": {"kind": "column", "column_id": "amount"},
                    "right": {"kind": "literal_int64", "value": 10}}}]
        }))
        .unwrap();
        let unmatched = DeltaRecord::new(
            DeltaKey::from_json(json!("c1")),
            unmatched_left_join_output_value(&DeltaValue::from_json(json!("c1"))).unwrap(),
            1,
        );
        assert!(joined_right_predicate_value(&plan, "amount", &unmatched)
            .unwrap()
            .is_null());
        assert!(joined_right_predicate_value(&plan, "tax", &unmatched)
            .unwrap()
            .is_null());
        assert!(matches!(
            joined_right_predicate_value(&plan, "missing", &unmatched),
            Err(StandingProgramRuntimeError::InvalidProgramIdentity { .. }
                | StandingProgramRuntimeError::InvalidProgramIdentityDynamic { .. })
        ));
        let aggregate = &plan.aggregate_outputs[0];
        assert!(
            join_aggregate_input_value(aggregate, &plan, &[], &unmatched)
                .unwrap()
                .is_null()
        );
        assert!(!projection_expr_null_propagates(
            &SupportedProjectionExpr::CoalesceInt64 {
                column_id: "amount".into(),
                fallback: 10,
            }
        ));
    }

    #[test]
    fn left_join_counts_right_values_through_match_retraction_and_restore() {
        let plan: SupportedJoinViewPlan = serde_json::from_value(json!({
            "left_input_relation_id": "customers", "right_input_relation_id": "orders",
            "join_kind": "left", "left_join_key_column_id": "customer_id",
            "right_join_key_column_id": "customer_id", "group_key_relation_id": "customers",
            "group_key_column_id": "customer_id", "sum_value_relation_id": "customers",
            "sum_value_column_id": "customer_id", "right_value_column_id": "order_id",
            "aggregate_outputs": [{"function": "count", "input_column_id": "order_id",
                "input_relation_side": "right", "output_column_id": "order_count"}]
        }))
        .unwrap();
        let row = |value, weight| {
            DeltaBatch::from_records([DeltaRecord::new(
                DeltaKey::from_json(json!("c1")),
                DeltaValue::from_json(value),
                weight,
            )])
        };
        let mut join = new_join_operator();
        let left = row(json!("c1"), 1);
        let prepared = join
            .prepare_epoch(1, &[(JoinInputSide::Left, &left)])
            .unwrap();
        let joined =
            prepared_join_output_for_plan(&join, &prepared, SupportedJoinKind::Left).unwrap();
        let (mut state, _) =
            apply_filtered_join_aggregate_delta(&DeltaBatch::default(), &joined, &plan, &[])
                .unwrap();
        assert_eq!(state.records()[0].value.as_json()["order_count"], json!(0));
        join.commit_prepared_epoch(prepared).unwrap();

        let right = row(json!("o1"), 2);
        let prepared = join
            .prepare_epoch(2, &[(JoinInputSide::Right, &right)])
            .unwrap();
        let joined =
            prepared_join_output_for_plan(&join, &prepared, SupportedJoinKind::Left).unwrap();
        (state, _) = apply_filtered_join_aggregate_delta(&state, &joined, &plan, &[]).unwrap();
        assert_eq!(state.records()[0].value.as_json()["order_count"], json!(2));
        join.commit_prepared_epoch(prepared).unwrap();

        let restored = restore_join_operator(&join.left_state(), &join.right_state()).unwrap();
        let state: DeltaBatch =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        let right = row(json!("o1"), -2);
        let prepared = restored
            .prepare_epoch(3, &[(JoinInputSide::Right, &right)])
            .unwrap();
        let joined =
            prepared_join_output_for_plan(&restored, &prepared, SupportedJoinKind::Left).unwrap();
        let (state, _) = apply_filtered_join_aggregate_delta(&state, &joined, &plan, &[]).unwrap();
        assert_eq!(state.records()[0].value.as_json()["order_count"], json!(0));
    }

    #[test]
    fn row_cost_sum_matches_full_measure_after_signed_updates_and_restore() {
        let mut checkpoint = RetainedRows {
            logical_epoch: 1,
            left_state: DeltaBatch::from_records([record("left-a", "x", 2)]),
            right_state: DeltaBatch::from_records([record("right-a", "y", 1)]),
            output: DeltaBatch::from_records([record("out-a", "z", 2)]),
        };
        let measure = |checkpoint: &RetainedRows| {
            velorix_core::arrow_state::ArrowState::measure_serializable(checkpoint, usize::MAX)
                .unwrap()
        };
        let metadata = RetainedRows {
            logical_epoch: checkpoint.logical_epoch,
            left_state: DeltaBatch::default(),
            right_state: DeltaBatch::default(),
            output: DeltaBatch::default(),
        };
        assert_eq!(
            measure(&checkpoint),
            measure(&metadata) + measured_rows(&checkpoint)
        );

        // Model a signed retraction of one retained row and insertion of a wider row.
        let current_cost = measured_rows(&checkpoint);
        let old_left_cost = checkpoint_rows_cost(checkpoint.left_state.records()).unwrap();
        let old_output_cost = checkpoint_rows_cost(checkpoint.output.records()).unwrap();
        checkpoint.logical_epoch = 2;
        checkpoint.left_state =
            DeltaBatch::from_records([record("left-b-with-more-bytes", "x", 1)]);
        checkpoint.output = DeltaBatch::from_records([record("out-b-with-more-bytes", "z", 1)]);
        let running_cost = adjust_checkpoint_row_cost(
            current_cost,
            old_left_cost + old_output_cost,
            checkpoint_rows_cost(checkpoint.left_state.records()).unwrap()
                + checkpoint_rows_cost(checkpoint.output.records()).unwrap(),
        )
        .unwrap();
        let metadata = RetainedRows {
            logical_epoch: checkpoint.logical_epoch,
            left_state: DeltaBatch::default(),
            right_state: DeltaBatch::default(),
            output: DeltaBatch::default(),
        };
        assert_eq!(
            measure(&checkpoint),
            measure(&metadata) + measured_rows(&checkpoint)
        );
        assert_eq!(running_cost, measured_rows(&checkpoint));

        let restored = RetainedRows {
            logical_epoch: checkpoint.logical_epoch,
            left_state: checkpoint.left_state.clone(),
            right_state: checkpoint.right_state.clone(),
            output: checkpoint.output.clone(),
        };
        assert_eq!(measured_rows(&restored), running_cost);
    }
}

/// Adds the outer-join portion to the inner delta retained by the prepared
/// join.  The sparse token lets this inspect only keys touched by the epoch;
/// no side snapshot or reconstructed join is required.
pub(super) fn can_use_factorized_inner_join_aggregate(
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
) -> bool {
    if plan.join_kind != SupportedJoinKind::Inner
        || !plan.aggregate_filter_exprs.is_empty()
        || join_group_key_is_payload(plan)
        || supported_join_view_plan_is_singleton(plan)
        || plan.top_k.is_some()
    {
        return false;
    }
    if join_needs_group_row_count(plan, catalogs).unwrap_or(true) {
        return false;
    }
    // Single-side predicates are already prefiltered before prepare_overlays_only.
    if let Some(pred) = &plan.predicate_expr {
        fn has_cross_side(expr: &JoinPredicateExpr) -> bool {
            match expr {
                JoinPredicateExpr::Atom { .. }
                | JoinPredicateExpr::ScalarInt64Comparison { .. } => false,
                JoinPredicateExpr::ScalarInt64ExpressionComparison { .. } => true,
                JoinPredicateExpr::And { left, right } | JoinPredicateExpr::Or { left, right } => {
                    has_cross_side(left) || has_cross_side(right)
                }
            }
        }
        if has_cross_side(pred) || pred.contains_or() {
            return false;
        }
    }
    let outputs = supported_join_view_plan_aggregate_outputs(plan);
    if outputs.is_empty() {
        return false;
    }
    outputs.iter().all(|agg| {
        if agg.input_expression.is_some() {
            return false;
        }
        match agg.function {
            LogicalPlanAggregateFunctionV1::Count => true,
            LogicalPlanAggregateFunctionV1::Sum => {
                let Some(col_id) = agg.input_column_id.as_deref() else {
                    return false;
                };
                let cat = match agg.input_relation_side {
                    Some(SupportedAggregateInputRelationSide::Right) => {
                        join_right_catalog(plan, catalogs)
                    }
                    _ => join_left_catalog(plan, catalogs),
                };
                let Ok(cat) = cat else {
                    return false;
                };
                matches!(
                    catalog_column(cat, col_id).map(|c| &c.physical_arrow_type),
                    Ok(ArrowPhysicalTypeV1::Int64)
                )
            }
            _ => false,
        }
    })
}

/// Computes exact per-key inner join `(sum_delta, count_delta)` pairs in
/// `O(|L_k| + |R_k|)` using `arrow::datatypes::i256` for overflow-free products.
/// Used by the non-runtime-state `KeyedAggregateKernel` fast path.
pub(super) fn compute_factorized_inner_join_sum_count_deltas(
    join: &JoinOperator,
    prepared: &velorix_core::operator::PreparedKeyedEquiJoinEpoch,
) -> Result<Vec<(DeltaKey, i128, i128)>, StandingProgramRuntimeError> {
    use arrow::datatypes::i256;
    let mut keys = BTreeMap::<String, DeltaKey>::new();
    for side in [JoinInputSide::Left, JoinInputSide::Right] {
        for key in prepared.touched_keys(side) {
            if !key.as_json().is_null() {
                keys.insert(sql_equality_key(key.as_json()), key);
            }
        }
    }
    let mut deltas = Vec::with_capacity(keys.len());
    for (_key_str, join_key) in keys {
        let mut w_l0 = i128::from(0);
        let mut w_l1 = i128::from(0);
        let mut l_sum0 = i128::from(0);
        let mut l_sum1 = i128::from(0);
        let mut w_r0 = i128::from(0);
        let mut w_r1 = i128::from(0);
        let accum_left = |val: &DeltaValue,
                          weight: i64,
                          w_tot: &mut i128,
                          sum_tot: &mut i128|
         -> Result<(), velorix_core::operator::OperatorError> {
            let w = i128::from(weight);
            *w_tot = w_tot
                .checked_add(w)
                .ok_or(velorix_core::operator::OperatorError::WeightOverflow)?;
            let raw = match val.as_json() {
                Value::Object(map) => map.get("value").unwrap_or(&Value::Null),
                other => other,
            };
            let v = raw
                .as_i64()
                .map(i128::from)
                .ok_or(velorix_core::operator::OperatorError::InvalidAggregateStateValue)?;
            let prod = v
                .checked_mul(w)
                .ok_or(velorix_core::operator::OperatorError::WeightOverflow)?;
            *sum_tot = sum_tot
                .checked_add(prod)
                .ok_or(velorix_core::operator::OperatorError::WeightOverflow)?;
            Ok(())
        };
        join.for_each_prepared_side_record(
            prepared,
            JoinInputSide::Left,
            &join_key,
            false,
            |_k, v, w| accum_left(v, w, &mut w_l0, &mut l_sum0),
        )
        .map_err(|_| invalid_runtime_state())?;
        join.for_each_prepared_side_record(
            prepared,
            JoinInputSide::Left,
            &join_key,
            true,
            |_k, v, w| accum_left(v, w, &mut w_l1, &mut l_sum1),
        )
        .map_err(|_| invalid_runtime_state())?;
        join.for_each_prepared_side_record(
            prepared,
            JoinInputSide::Right,
            &join_key,
            false,
            |_k, _v, w| {
                w_r0 = w_r0
                    .checked_add(i128::from(w))
                    .ok_or(velorix_core::operator::OperatorError::WeightOverflow)?;
                Ok(())
            },
        )
        .map_err(|_| invalid_runtime_state())?;
        join.for_each_prepared_side_record(
            prepared,
            JoinInputSide::Right,
            &join_key,
            true,
            |_k, _v, w| {
                w_r1 = w_r1
                    .checked_add(i128::from(w))
                    .ok_or(velorix_core::operator::OperatorError::WeightOverflow)?;
                Ok(())
            },
        )
        .map_err(|_| invalid_runtime_state())?;
        let count_delta = i256::from_i128(w_l1)
            .checked_mul(i256::from_i128(w_r1))
            .and_then(|after| {
                i256::from_i128(w_l0)
                    .checked_mul(i256::from_i128(w_r0))
                    .and_then(|before| after.checked_sub(before))
            })
            .and_then(|d| d.to_i128())
            .ok_or_else(invalid_runtime_state)?;
        let sum_delta = i256::from_i128(l_sum1)
            .checked_mul(i256::from_i128(w_r1))
            .and_then(|after| {
                i256::from_i128(l_sum0)
                    .checked_mul(i256::from_i128(w_r0))
                    .and_then(|before| after.checked_sub(before))
            })
            .and_then(|d| d.to_i128())
            .ok_or_else(invalid_runtime_state)?;
        if sum_delta != 0 || count_delta != 0 {
            deltas.push((join_key, sum_delta, count_delta));
        }
    }
    Ok(deltas)
}

/// Computes exact per-key inner join aggregate deltas in O(|L_k| + |R_k|)
/// using `arrow::datatypes::i256` for overflow-free intermediate products.
fn apply_factorized_inner_join_aggregate_delta(
    join: &JoinOperator,
    prepared: &velorix_core::operator::PreparedKeyedEquiJoinEpoch,
    rows: &mut BTreeMap<String, DeltaRecord>,
    plan: &SupportedJoinViewPlan,
) -> Result<IncrementalJoinAggregatePatch, StandingProgramRuntimeError> {
    use arrow::datatypes::i256;
    let aggregate_outputs = supported_join_view_plan_aggregate_outputs(plan);
    let mut keys = BTreeMap::<String, DeltaKey>::new();
    for side in [JoinInputSide::Left, JoinInputSide::Right] {
        for key in prepared.touched_keys(side) {
            if !key.as_json().is_null() {
                keys.insert(sql_equality_key(key.as_json()), key);
            }
        }
    }
    let mut before_rows: BTreeMap<String, Option<DeltaRecord>> = BTreeMap::new();
    let result = (|| -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let mut output_delta = Vec::new();
        for (key_str, join_key) in keys {
            let mut w_l0 = i128::from(0);
            let mut w_l1 = i128::from(0);
            let mut w_r0 = i128::from(0);
            let mut w_r1 = i128::from(0);
            // Per-aggregate (before_acc, after_acc) on its own input side.
            let mut l_acc0 = vec![0i128; aggregate_outputs.len()];
            let mut l_acc1 = vec![0i128; aggregate_outputs.len()];
            let mut r_acc0 = vec![0i128; aggregate_outputs.len()];
            let mut r_acc1 = vec![0i128; aggregate_outputs.len()];
            let accum = |side_is_right: bool,
                         after: bool,
                         val: &DeltaValue,
                         weight: i64,
                         w_tot: &mut i128,
                         acc: &mut [i128]|
             -> Result<(), velorix_core::operator::OperatorError> {
                let w = i128::from(weight);
                *w_tot = w_tot
                    .checked_add(w)
                    .ok_or(velorix_core::operator::OperatorError::WeightOverflow)?;
                for (idx, agg) in aggregate_outputs.iter().enumerate() {
                    let agg_right =
                        agg.input_relation_side == Some(SupportedAggregateInputRelationSide::Right);
                    if agg_right != side_is_right
                        && !(agg.function == LogicalPlanAggregateFunctionV1::Count
                            && agg.input_column_id.is_none())
                    {
                        continue;
                    }
                    let col_val = if let Some(col_id) = agg.input_column_id.as_deref() {
                        match val.as_json() {
                            Value::Object(map) => {
                                if let Some(v) = map.get(col_id) {
                                    v
                                } else if !agg_right {
                                    // Single-value left side wrapped in {value: ...}
                                    map.get("value").unwrap_or(&Value::Null)
                                } else {
                                    &Value::Null
                                }
                            }
                            other => other,
                        }
                    } else {
                        val.as_json()
                    };
                    match agg.function {
                        LogicalPlanAggregateFunctionV1::Count if agg.input_column_id.is_none() => {}
                        LogicalPlanAggregateFunctionV1::Count => {
                            if !col_val.is_null() {
                                acc[idx] = acc[idx]
                                    .checked_add(w)
                                    .ok_or(velorix_core::operator::OperatorError::WeightOverflow)?;
                            }
                        }
                        LogicalPlanAggregateFunctionV1::Sum => {
                            if col_val.is_null() {
                                continue;
                            }
                            let v = col_val
                                .as_i64()
                                .map(i128::from)
                                .ok_or(velorix_core::operator::OperatorError::WeightOverflow)?;
                            let prod = v
                                .checked_mul(w)
                                .ok_or(velorix_core::operator::OperatorError::WeightOverflow)?;
                            acc[idx] = acc[idx]
                                .checked_add(prod)
                                .ok_or(velorix_core::operator::OperatorError::WeightOverflow)?;
                        }
                        _ => {}
                    }
                }
                let _ = after;
                Ok(())
            };
            join.for_each_prepared_side_record(
                prepared,
                JoinInputSide::Left,
                &join_key,
                false,
                |_k, v, w| accum(false, false, v, w, &mut w_l0, &mut l_acc0),
            )
            .map_err(|_| invalid_runtime_state())?;
            join.for_each_prepared_side_record(
                prepared,
                JoinInputSide::Left,
                &join_key,
                true,
                |_k, v, w| accum(false, true, v, w, &mut w_l1, &mut l_acc1),
            )
            .map_err(|_| invalid_runtime_state())?;
            join.for_each_prepared_side_record(
                prepared,
                JoinInputSide::Right,
                &join_key,
                false,
                |_k, v, w| accum(true, false, v, w, &mut w_r0, &mut r_acc0),
            )
            .map_err(|_| invalid_runtime_state())?;
            join.for_each_prepared_side_record(
                prepared,
                JoinInputSide::Right,
                &join_key,
                true,
                |_k, v, w| accum(true, true, v, w, &mut w_r1, &mut r_acc1),
            )
            .map_err(|_| invalid_runtime_state())?;

            let w_l0_256 = i256::from_i128(w_l0);
            let w_l1_256 = i256::from_i128(w_l1);
            let w_r0_256 = i256::from_i128(w_r0);
            let w_r1_256 = i256::from_i128(w_r1);
            let pair_after = w_l1_256
                .checked_mul(w_r1_256)
                .ok_or_else(invalid_runtime_state)?;
            let pair_before = w_l0_256
                .checked_mul(w_r0_256)
                .ok_or_else(invalid_runtime_state)?;
            if pair_after == i256::ZERO && pair_before == i256::ZERO {
                continue;
            }
            let pair_delta = pair_after
                .checked_sub(pair_before)
                .ok_or_else(invalid_runtime_state)?;

            before_rows
                .entry(key_str.clone())
                .or_insert_with(|| rows.get(&key_str).cloned());
            let mut value_map = match rows.get(&key_str) {
                Some(existing) => existing
                    .value
                    .as_json()
                    .as_object()
                    .cloned()
                    .ok_or_else(invalid_runtime_state)?,
                None => {
                    let mut m = Map::new();
                    for agg in &aggregate_outputs {
                        m.insert(
                            agg.output_column_id.clone(),
                            Value::Number(JsonNumber::from(0)),
                        );
                    }
                    m
                }
            };
            let mut live = false;
            for (idx, agg) in aggregate_outputs.iter().enumerate() {
                let agg_right =
                    agg.input_relation_side == Some(SupportedAggregateInputRelationSide::Right);
                let delta_256 = match agg.function {
                    LogicalPlanAggregateFunctionV1::Count if agg.input_column_id.is_none() => {
                        pair_delta
                    }
                    _ if agg_right => {
                        let a1 = i256::from_i128(r_acc1[idx])
                            .checked_mul(w_l1_256)
                            .ok_or_else(invalid_runtime_state)?;
                        let a0 = i256::from_i128(r_acc0[idx])
                            .checked_mul(w_l0_256)
                            .ok_or_else(invalid_runtime_state)?;
                        a1.checked_sub(a0).ok_or_else(invalid_runtime_state)?
                    }
                    _ => {
                        let a1 = i256::from_i128(l_acc1[idx])
                            .checked_mul(w_r1_256)
                            .ok_or_else(invalid_runtime_state)?;
                        let a0 = i256::from_i128(l_acc0[idx])
                            .checked_mul(w_r0_256)
                            .ok_or_else(invalid_runtime_state)?;
                        a1.checked_sub(a0).ok_or_else(invalid_runtime_state)?
                    }
                };
                let delta_i128 = delta_256.to_i128().ok_or_else(invalid_runtime_state)?;
                let current = value_map
                    .get(&agg.output_column_id)
                    .map(json_i64_value)
                    .transpose()?
                    .unwrap_or(0);
                let next = i64::try_from(
                    i128::from(current)
                        .checked_add(delta_i128)
                        .ok_or_else(invalid_runtime_state)?,
                )
                .map_err(|_| invalid_runtime_state())?;
                if next != 0 {
                    live = true;
                }
                value_map.insert(
                    agg.output_column_id.clone(),
                    Value::Number(JsonNumber::from(next)),
                );
            }
            let before = before_rows.get(&key_str).and_then(|o| o.as_ref()).cloned();
            let after = if live || pair_after > i256::ZERO {
                let rec =
                    DeltaRecord::new(join_key, DeltaValue::from_json(Value::Object(value_map)), 1);
                rows.insert(key_str, rec.clone());
                Some(rec)
            } else {
                rows.remove(&key_str);
                None
            };
            if before.as_ref() != after.as_ref() {
                if let Some(b) = before {
                    output_delta.push(b.inverse().map_err(|_| invalid_runtime_state())?);
                }
                if let Some(a) = after {
                    output_delta.push(a);
                }
            }
        }
        Ok(DeltaBatch::from_records(output_delta))
    })();
    match result {
        Ok(delta) => Ok((before_rows.into_iter().collect(), delta)),
        Err(err) => {
            rollback_keyed_map(rows, before_rows.into_iter().collect());
            Err(err)
        }
    }
}

fn prepared_join_output_for_plan(
    join: &JoinOperator,
    prepared: &velorix_core::operator::PreparedKeyedEquiJoinEpoch,
    kind: SupportedJoinKind,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if kind == SupportedJoinKind::Inner {
        return prepared
            .output_changes()
            .net_rows()
            .map(DeltaBatch::from_records)
            .map_err(|_| invalid_runtime_state());
    }
    let mut keys = BTreeMap::new();
    for side in [JoinInputSide::Left, JoinInputSide::Right] {
        for key in prepared.touched_keys(side) {
            keys.insert(canonical_json(key.as_json()), key);
        }
    }
    let mut output = prepared.output_changes().records().to_vec();
    for key in keys.into_values() {
        let left_after_weight = join
            .prepared_side_net_weight(prepared, JoinInputSide::Left, &key, true)
            .map_err(|_| invalid_runtime_state())?;
        let right_before_weight = join
            .prepared_side_net_weight(prepared, JoinInputSide::Right, &key, false)
            .map_err(|_| invalid_runtime_state())?;
        let right_after_weight = join
            .prepared_side_net_weight(prepared, JoinInputSide::Right, &key, true)
            .map_err(|_| invalid_runtime_state())?;
        if right_before_weight == 0 {
            join.for_each_prepared_side_record(
                prepared,
                JoinInputSide::Left,
                &key,
                false,
                |rec_key, rec_val, rec_weight| {
                    let value = unmatched_left_join_output_value(rec_val)
                        .map_err(|_| velorix_core::operator::OperatorError::WeightOverflow)?;
                    let weight = rec_weight
                        .checked_mul(-1)
                        .ok_or(velorix_core::operator::OperatorError::WeightOverflow)?;
                    output.push(DeltaRecord::new(rec_key.clone(), value, weight));
                    Ok(())
                },
            )
            .map_err(|_| invalid_runtime_state())?;
        }
        if right_after_weight == 0 {
            join.for_each_prepared_side_record(
                prepared,
                JoinInputSide::Left,
                &key,
                true,
                |rec_key, rec_val, rec_weight| {
                    let value = unmatched_left_join_output_value(rec_val)
                        .map_err(|_| velorix_core::operator::OperatorError::WeightOverflow)?;
                    output.push(DeltaRecord::new(rec_key.clone(), value, rec_weight));
                    Ok(())
                },
            )
            .map_err(|_| invalid_runtime_state())?;
        }
        if kind == SupportedJoinKind::Full {
            let left_before_weight = join
                .prepared_side_net_weight(prepared, JoinInputSide::Left, &key, false)
                .map_err(|_| invalid_runtime_state())?;
            if left_before_weight == 0 {
                join.for_each_prepared_side_record(
                    prepared,
                    JoinInputSide::Right,
                    &key,
                    false,
                    |rec_key, rec_val, rec_weight| {
                        let value = unmatched_right_join_output_value(rec_val)
                            .map_err(|_| velorix_core::operator::OperatorError::WeightOverflow)?;
                        let weight = rec_weight
                            .checked_mul(-1)
                            .ok_or(velorix_core::operator::OperatorError::WeightOverflow)?;
                        output.push(DeltaRecord::new(rec_key.clone(), value, weight));
                        Ok(())
                    },
                )
                .map_err(|_| invalid_runtime_state())?;
            }
            if left_after_weight == 0 {
                join.for_each_prepared_side_record(
                    prepared,
                    JoinInputSide::Right,
                    &key,
                    true,
                    |rec_key, rec_val, rec_weight| {
                        let value = unmatched_right_join_output_value(rec_val)
                            .map_err(|_| velorix_core::operator::OperatorError::WeightOverflow)?;
                        output.push(DeltaRecord::new(rec_key.clone(), value, rec_weight));
                        Ok(())
                    },
                )
                .map_err(|_| invalid_runtime_state())?;
            }
        }
    }
    DeltaBatch::from_records(output)
        .net_rows()
        .map(DeltaBatch::from_records)
        .map_err(|_| invalid_runtime_state())
}

fn validate_join_group_counts(
    left: &DeltaBatch,
    right: &DeltaBatch,
    state: &DeltaBatch,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
    limits: RuntimeResourceLimits,
) -> Result<(), StandingProgramRuntimeError> {
    let track_hidden = join_needs_group_row_count(plan, catalogs)?;
    if !track_hidden && !narrow_left_count_tracks_group_rows(plan, catalogs)? {
        return Ok(());
    }
    let (mut charged_bytes, mut charged_rows) =
        preflight_join_retained_rows(left, right, state, limits)?;
    let mut keys: BTreeMap<String, (Vec<&DeltaRecord>, Vec<&DeltaRecord>)> = BTreeMap::new();
    for row in left.records() {
        if row.weight <= 0 {
            return Err(invalid_checkpoint());
        }
        keys.entry(sql_equality_key(row.key.as_json()))
            .or_default()
            .0
            .push(row);
    }
    for row in right.records() {
        if row.weight <= 0 {
            return Err(invalid_checkpoint());
        }
        keys.entry(sql_equality_key(row.key.as_json()))
            .or_default()
            .1
            .push(row);
    }
    let mut expected = BTreeMap::<String, i64>::new();
    let mut visit = |key: &DeltaKey,
                     left: Option<&DeltaValue>,
                     right: Option<&DeltaValue>,
                     weight: i64|
     -> Result<(), StandingProgramRuntimeError> {
        let mut width = restore_json_bound(key.as_json(), 0)?;
        if let Some(value) = left {
            width = width
                .checked_add(restore_json_bound(value.as_json(), 0)?)
                .ok_or_else(invalid_checkpoint)?;
        }
        if let Some(value) = right {
            width = width
                .checked_add(restore_json_bound(value.as_json(), 0)?)
                .ok_or_else(invalid_checkpoint)?;
        }
        width = width.checked_add(1024).ok_or_else(invalid_checkpoint)?;
        limits.charge_expansion(&mut charged_bytes, &mut charged_rows, width, 1)?;
        let value = match (left, right) {
            (Some(left), Some(right)) => join_output_value(left, right),
            (Some(left), None) => unmatched_left_join_output_value(left),
            (None, Some(right)) => unmatched_right_join_output_value(right),
            (None, None) => return Err(invalid_checkpoint()),
        }
        .map_err(|_| invalid_checkpoint())?;
        let record = DeltaRecord::new(key.clone(), value, weight);
        if let Some(predicate) = &plan.predicate_expr {
            if !join_predicate_expr_matches_joined_record(predicate, plan, catalogs, &record)? {
                return Ok(());
            }
        }
        let key = joined_aggregate_group_key(&record, plan)?;
        let count = expected.entry(sql_equality_key(key.as_json())).or_default();
        *count = count
            .checked_add(record.weight)
            .ok_or_else(invalid_checkpoint)?;
        Ok(())
    };
    for (left, right) in keys.values() {
        if !left.is_empty() && !right.is_empty() {
            for l in left {
                for r in right {
                    let weight = l
                        .weight
                        .checked_mul(r.weight)
                        .ok_or_else(invalid_checkpoint)?;
                    visit(&l.key, Some(&l.value), Some(&r.value), weight)?;
                }
            }
        } else if !left.is_empty() && plan.join_kind != SupportedJoinKind::Inner {
            for l in left {
                visit(&l.key, Some(&l.value), None, l.weight)?;
            }
        } else if !right.is_empty() && plan.join_kind == SupportedJoinKind::Full {
            for r in right {
                visit(&r.key, None, Some(&r.value), r.weight)?;
            }
        }
    }
    let aggregates = supported_join_view_plan_aggregate_outputs(plan);
    let mut seen = BTreeSet::new();
    for row in state.net_rows().map_err(|_| invalid_checkpoint())? {
        if row.weight != 1 {
            return Err(invalid_checkpoint());
        }
        let count = row
            .value
            .as_json()
            .as_object()
            .and_then(|value| {
                value.get(if track_hidden {
                    left_join_group_row_count_key()
                } else {
                    "count"
                })
            })
            .and_then(Value::as_i64)
            .ok_or_else(invalid_checkpoint)?;
        let fields = row
            .value
            .as_json()
            .as_object()
            .ok_or_else(invalid_checkpoint)?;
        if track_hidden {
            for aggregate in aggregates
                .iter()
                .filter(|aggregate| aggregate.function == LogicalPlanAggregateFunctionV1::Sum)
            {
                let qualifying = fields
                    .get(&sum_qualifying_count_key(&aggregate.output_column_id))
                    .and_then(Value::as_i64)
                    .ok_or_else(invalid_checkpoint)?;
                if qualifying < 0 || qualifying > count {
                    return Err(invalid_checkpoint());
                }
                let value = fields
                    .get(&aggregate.output_column_id)
                    .ok_or_else(invalid_checkpoint)?;
                let input_type = if join_group_key_is_payload(plan) {
                    let catalog = if aggregate.input_relation_side
                        == Some(SupportedAggregateInputRelationSide::Right)
                    {
                        join_right_catalog(plan, catalogs)?
                    } else {
                        join_left_catalog(plan, catalogs)?
                    };
                    Some(
                        &catalog_column(
                            catalog,
                            aggregate
                                .input_column_id
                                .as_deref()
                                .ok_or_else(invalid_checkpoint)?,
                        )?
                        .physical_arrow_type,
                    )
                } else {
                    None
                };
                let valid = match input_type {
                    Some(ArrowPhysicalTypeV1::Float64)
                    | Some(ArrowPhysicalTypeV1::Decimal128 { .. }) => {
                        if let Some(state) = value.as_object() {
                            if state.get("count").and_then(Value::as_i64) != Some(qualifying) {
                                false
                            } else if let Some(sum) = state.get("sum") {
                                match input_type {
                                    Some(ArrowPhysicalTypeV1::Float64) => {
                                        sum.as_f64().is_some_and(|sum| {
                                            sum.is_finite() && (qualifying != 0 || sum == 0.0)
                                        })
                                    }
                                    Some(ArrowPhysicalTypeV1::Decimal128 { precision, scale }) => {
                                        sum.as_str()
                                            .and_then(|sum| {
                                                parse_decimal128(sum, *precision, *scale)
                                            })
                                            .is_some_and(|sum| qualifying != 0 || sum == 0)
                                    }
                                    _ => unreachable!(),
                                }
                            } else {
                                false
                            }
                        } else {
                            qualifying == 0 && value.as_i64() == Some(0)
                        }
                    }
                    _ => value
                        .as_i64()
                        .is_some_and(|sum| qualifying != 0 || sum == 0),
                };
                if !valid {
                    return Err(invalid_checkpoint());
                }
            }
        }
        for aggregate in aggregates
            .iter()
            .filter(|aggregate| aggregate.function == LogicalPlanAggregateFunctionV1::Avg)
        {
            if filtered_join_avg_input_is_decimal(aggregate, plan, catalogs)? {
                continue;
            }
            let value = fields
                .get(&aggregate.output_column_id)
                .ok_or_else(invalid_checkpoint)?;
            let object = value.as_object().ok_or_else(invalid_checkpoint)?;
            let qualifying = if filtered_join_avg_input_is_integer(aggregate, plan, catalogs)? {
                validate_filtered_integer_avg_state(value)?;
                parse_canonical_i128_json(object.get("count").ok_or_else(invalid_checkpoint)?)?
            } else {
                validate_filtered_float_avg_state(value)?;
                i128::from(
                    object
                        .get("count")
                        .and_then(Value::as_i64)
                        .ok_or_else(invalid_checkpoint)?,
                )
            };
            if qualifying > i128::from(count) {
                return Err(invalid_checkpoint());
            }
        }
        let key = sql_equality_key(row.key.as_json());
        if !seen.insert(key.clone()) {
            return Err(invalid_checkpoint());
        }
        match expected.remove(&key) {
            Some(want) if count == want && count > 0 => {}
            None if supported_join_view_plan_is_singleton(plan)
                && count == 0
                && key == sql_equality_key(&singleton_aggregate_key("join_state")) => {}
            _ => return Err(invalid_checkpoint()),
        }
    }
    if !expected.is_empty() {
        return Err(invalid_checkpoint());
    }
    Ok(())
}

fn preflight_join_retained_rows(
    left: &DeltaBatch,
    right: &DeltaBatch,
    state: &DeltaBatch,
    limits: RuntimeResourceLimits,
) -> Result<(usize, usize), StandingProgramRuntimeError> {
    limits.validate()?;
    let (mut bytes, mut rows) = (0, 0);
    for row in left
        .records()
        .iter()
        .chain(right.records())
        .chain(state.records())
    {
        let width = restore_join_record_bound(row)?;
        limits.charge_expansion(&mut bytes, &mut rows, width, 1)?;
    }
    Ok((bytes, rows))
}

fn restore_join_record_bound(row: &DeltaRecord) -> Result<usize, StandingProgramRuntimeError> {
    restore_json_bound(row.key.as_json(), 0)?
        .checked_add(restore_json_bound(row.value.as_json(), 0)?)
        .and_then(|size| size.checked_add(1024))
        .ok_or_else(invalid_checkpoint)
}

// Include escaped and hex-encoded keys plus cloned JSON and per-node index overhead.
fn restore_json_bound(value: &Value, depth: usize) -> Result<usize, StandingProgramRuntimeError> {
    if depth > 128 {
        return Err(invalid_checkpoint());
    }
    let add = |a: usize, b: usize| a.checked_add(b).ok_or_else(invalid_checkpoint);
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => Ok(256),
        Value::String(value) => value
            .len()
            .checked_mul(64)
            .and_then(|size| size.checked_add(256))
            .ok_or_else(invalid_checkpoint),
        Value::Array(values) => values.iter().try_fold(256, |size, value| {
            add(size, restore_json_bound(value, depth + 1)?)
        }),
        Value::Object(values) => values.iter().try_fold(256, |size, (key, value)| {
            let key_size = key
                .len()
                .checked_mul(64)
                .and_then(|n| n.checked_add(256))
                .ok_or_else(invalid_checkpoint)?;
            add(add(size, key_size)?, restore_json_bound(value, depth + 1)?)
        }),
    }
}

fn join_records_weight(records: &[DeltaRecord]) -> Result<i64, StandingProgramRuntimeError> {
    records.iter().try_fold(0_i64, |total, row| {
        if row.weight < 0 {
            return Err(invalid_runtime_state());
        }
        total
            .checked_add(row.weight)
            .ok_or_else(invalid_runtime_state)
    })
}

fn checkpoint_row_cost(row: &DeltaRecord) -> Result<usize, StandingProgramRuntimeError> {
    velorix_core::arrow_state::ArrowState::measure_serializable(row, usize::MAX)
        .map_err(|_| invalid_runtime_state())
}

fn checkpoint_rows_cost(rows: &[DeltaRecord]) -> Result<usize, StandingProgramRuntimeError> {
    rows.iter().try_fold(0_usize, |total, row| {
        total
            .checked_add(checkpoint_row_cost(row)?)
            .ok_or_else(invalid_runtime_state)
    })
}

fn adjust_checkpoint_row_cost(
    current: usize,
    removed: usize,
    added: usize,
) -> Result<usize, StandingProgramRuntimeError> {
    current
        .checked_sub(removed)
        .and_then(|cost| cost.checked_add(added))
        .ok_or_else(invalid_runtime_state)
}

impl TwoInputJoinRuntime {
    pub fn new_with_plan(
        identity: StandingProgramIdentity,
        catalogs: Vec<VelorixRelationCatalogV1>,
        input_schemas: Vec<RelationSchema>,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedJoinViewPlan,
        logical_plan: VelorixLogicalViewPlanV1,
    ) -> Result<Self, StandingProgramRuntimeError> {
        Self::new_with_logical_plan(
            identity,
            catalogs,
            input_schemas,
            output_schema,
            view_sql,
            plan,
            logical_plan,
        )
    }

    pub fn new_with_logical_plan(
        identity: StandingProgramIdentity,
        catalogs: Vec<VelorixRelationCatalogV1>,
        input_schemas: Vec<RelationSchema>,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedJoinViewPlan,
        logical_plan: VelorixLogicalViewPlanV1,
    ) -> Result<Self, StandingProgramRuntimeError> {
        Self::new_with_execution_mode(
            identity,
            catalogs,
            input_schemas,
            output_schema,
            view_sql,
            plan,
            logical_plan,
            JoinExecutionModeV1::SelectedSpecialization,
        )
    }

    pub fn new_common_dag_reference_with_logical_plan(
        identity: StandingProgramIdentity,
        catalogs: Vec<VelorixRelationCatalogV1>,
        input_schemas: Vec<RelationSchema>,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedJoinViewPlan,
        logical_plan: VelorixLogicalViewPlanV1,
    ) -> Result<Self, StandingProgramRuntimeError> {
        Self::new_with_execution_mode(
            identity,
            catalogs,
            input_schemas,
            output_schema,
            view_sql,
            plan,
            logical_plan,
            JoinExecutionModeV1::CommonDagReference,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_with_execution_mode(
        identity: StandingProgramIdentity,
        catalogs: Vec<VelorixRelationCatalogV1>,
        input_schemas: Vec<RelationSchema>,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedJoinViewPlan,
        logical_plan: VelorixLogicalViewPlanV1,
        execution_mode: JoinExecutionModeV1,
    ) -> Result<Self, StandingProgramRuntimeError> {
        identity.validate()?;
        validate_builtin_runtime_identity(&identity)?;
        validate_view_sql_hash(&identity, view_sql.as_str())?;
        validate_logical_view_plan(&logical_plan).map_err(|_| {
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "logical_join_view_plan",
            }
        })?;
        validate_join_supported_schemas(&catalogs, &input_schemas, &output_schema, &plan)?;
        validate_join_sql_or_logical_plan(
            view_sql.as_str(),
            &catalogs,
            &output_schema,
            &plan,
            &logical_plan,
        )?;
        validate_join_plan_matches_catalogs(&plan, &catalogs)?;
        let left_catalog = join_left_catalog(&plan, &catalogs)?;
        let value_mode = join_aggregate_value_mode(left_catalog, &plan)?;
        let track_extrema = join_plan_tracks_extrema(&plan);
        let execution_binding =
            bind_join_execution_v1(&logical_plan, execution_mode).map_err(|_| {
                StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "join_execution_binding",
                }
            })?;
        let comparison_graph = if execution_mode == JoinExecutionModeV1::CommonDagReference {
            Some(
                JoinSpecializationComparisonGraph::new(
                    catalogs.clone(),
                    plan.clone(),
                    output_schema.clone(),
                )
                .map_err(|_| {
                    StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "join_execution_binding",
                    }
                })?,
            )
        } else {
            None
        };
        let filtered_aggregate_state_map = BTreeMap::new();
        let published_output = publish_join_aggregate_state(&DeltaBatch::default(), &plan)?;
        let published_output_map = delta_batch_to_keyed_map(&published_output)?;
        Ok(Self {
            identity,
            catalogs,
            input_schemas,
            output_schema,
            view_sql,
            plan,
            logical_plan,
            execution_binding,
            comparison_graph,
            engine: KeyedAggregateKernel::with_aggregate_value_mode_and_extrema(
                value_mode,
                track_extrema,
            ),
            join: new_join_operator(),
            published_output_map,
            filtered_aggregate_state_map,
            input_frontiers: Vec::new(),
            input_event_time_frontiers: Vec::new(),
            applied_epochs: BTreeMap::new(),
        })
    }

    fn published_output_batch(&self) -> DeltaBatch {
        DeltaBatch::from_records(self.published_output_map.values().cloned())
    }

    fn output_schema_fingerprint(&self) -> String {
        self.output_schema.schema_fingerprint.clone()
    }

    fn materialized_batch(&self) -> Result<RecordBatch, StandingProgramRuntimeError> {
        materialized_presorted_delta_refs_to_record_batch(
            &self.output_schema,
            self.published_output_map.values(),
            Some(&supported_join_view_plan_aggregate_outputs(&self.plan)),
        )
    }

    fn materialized_page_batch(
        &self,
        page: SnapshotPageRequest,
    ) -> Result<(RecordBatch, Option<String>), StandingProgramRuntimeError> {
        super::output::keyed_read_page(
            &self.logical_plan,
            &self.output_schema,
            self.engine.logical_epoch(),
            page,
            |page| {
                let published_output = self.published_output_batch();
                materialized_delta_page_batch(
                    &self.output_schema,
                    &published_output,
                    self.engine.logical_epoch(),
                    page,
                    Some(&supported_join_view_plan_aggregate_outputs(&self.plan)),
                )
            },
        )
    }

    fn checkpoint_payload(
        &self,
    ) -> Result<velorix_core::arrow_state::ArrowState, StandingProgramRuntimeError> {
        let published_output = self.published_output_batch();
        let filtered_aggregate_state =
            DeltaBatch::from_records(self.filtered_aggregate_state_map.values().cloned());
        let payload = JoinCheckpointPayload {
            schema_version: CHECKPOINT_PAYLOAD_SCHEMA_VERSION,
            runtime_kind: match self.execution_binding.mode {
                JoinExecutionModeV1::SelectedSpecialization => JOIN_RUNTIME_KIND,
                JoinExecutionModeV1::CommonDagReference => JOIN_COMMON_DAG_REFERENCE_RUNTIME_KIND,
            }
            .to_string(),
            catalogs: self.catalogs.clone(),
            input_schemas: self.input_schemas.clone(),
            output_schema: self.output_schema.clone(),
            view_sql: self.view_sql.clone(),
            plan: self.plan.clone(),
            logical_plan: self.logical_plan.clone(),
            join_key_codec_id: supported_join_key_codec_id(&self.plan).map(str::to_string),
            execution_binding: Some(self.execution_binding.clone()),
            input_frontiers: self.input_frontiers.clone(),
            input_event_time_frontiers: self.input_event_time_frontiers.clone(),
            left_state: self.join.left_state(),
            right_state: self.join.right_state(),
            engine: self.engine.checkpoint_state().to_payload(),
            published_output: Some(published_output),
            filtered_aggregate_state,
            comparison_graph: self
                .comparison_graph
                .as_ref()
                .map(JoinSpecializationComparisonGraph::checkpoint)
                .transpose()
                .map_err(|_| invalid_checkpoint())?,
            applied_epochs: self
                .applied_epochs
                .iter()
                .map(|(idempotency_key, logical_epoch)| GenericAppliedEpoch {
                    idempotency_key: idempotency_key.clone(),
                    logical_epoch: *logical_epoch,
                })
                .collect(),
        };
        velorix_core::arrow_state::to_state(&payload).map_err(|_| invalid_checkpoint())
    }

    fn restore_payload(
        checkpoint: &RuntimeCheckpoint,
        expected_runtime_kind: &str,
    ) -> Result<JoinCheckpointPayload, StandingProgramRuntimeError> {
        let Some(state_payload) = &checkpoint.state_payload else {
            return Err(invalid_checkpoint());
        };
        if state_payload.codec_identity != checkpoint.checkpoint_codec_identity {
            return Err(StandingProgramRuntimeError::CheckpointCodecMismatch {
                expected: checkpoint.checkpoint_codec_identity.clone(),
                actual: state_payload.codec_identity.clone(),
            });
        }
        let payload: JoinCheckpointPayload =
            velorix_core::arrow_state::from_state(&state_payload.payload)
                .map_err(|_| invalid_checkpoint())?;
        if payload.schema_version != CHECKPOINT_PAYLOAD_SCHEMA_VERSION
            || payload.runtime_kind != expected_runtime_kind
        {
            return Err(invalid_checkpoint());
        }
        validate_join_supported_schemas(
            &payload.catalogs,
            &payload.input_schemas,
            &payload.output_schema,
            &payload.plan,
        )?;
        Ok(payload)
    }

    pub fn restore_common_dag_reference(
        checkpoint: RuntimeCheckpoint,
    ) -> Result<Self, StandingProgramRuntimeError> {
        Self::restore_common_dag_reference_with_limits(checkpoint, RuntimeResourceLimits::default())
    }

    pub fn restore_common_dag_reference_with_limits(
        checkpoint: RuntimeCheckpoint,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        Self::restore_for_execution_mode(
            checkpoint,
            JoinExecutionModeV1::CommonDagReference,
            limits,
        )
    }

    pub fn restore_with_limits(
        checkpoint: RuntimeCheckpoint,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        Self::restore_for_execution_mode(
            checkpoint,
            JoinExecutionModeV1::SelectedSpecialization,
            limits,
        )
    }

    fn restore_for_execution_mode(
        checkpoint: RuntimeCheckpoint,
        execution_mode: JoinExecutionModeV1,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        limits.validate()?;
        limits.validate_checkpoint(
            &checkpoint
                .state_payload
                .as_ref()
                .ok_or_else(invalid_checkpoint)?
                .payload,
        )?;
        validate_nonconstant_checkpoint_identity(&checkpoint)?;
        let expected_runtime_kind = match execution_mode {
            JoinExecutionModeV1::SelectedSpecialization => JOIN_RUNTIME_KIND,
            JoinExecutionModeV1::CommonDagReference => JOIN_COMMON_DAG_REFERENCE_RUNTIME_KIND,
        };
        let mut payload = Self::restore_payload(&checkpoint, expected_runtime_kind)?;
        normalize_legacy_join_plan_input_relation_sides(&mut payload.plan);
        validate_join_checkpoint_frontiers(&checkpoint, &payload)?;
        let engine_checkpoint = payload.engine.into_checkpoint();
        if engine_checkpoint.logical_epoch() != checkpoint.logical_epoch
            || payload.input_frontiers != checkpoint.input_frontiers
            || payload.input_event_time_frontiers != checkpoint.input_event_time_frontiers
        {
            return Err(invalid_checkpoint());
        }
        validate_input_event_time_frontiers_for_catalogs(&checkpoint, &payload.catalogs)?;
        validate_view_sql_hash(&checkpoint.identity, payload.view_sql.as_str())?;
        validate_logical_view_plan(&payload.logical_plan).map_err(|_| invalid_checkpoint())?;
        validate_join_sql_or_logical_plan(
            payload.view_sql.as_str(),
            &payload.catalogs,
            &payload.output_schema,
            &payload.plan,
            &payload.logical_plan,
        )
        .map_err(|_| invalid_checkpoint())?;
        validate_join_plan_matches_catalogs(&payload.plan, &payload.catalogs)?;
        if payload.join_key_codec_id.as_deref() != supported_join_key_codec_id(&payload.plan) {
            return Err(invalid_checkpoint());
        }
        let expected_binding = bind_join_execution_v1(&payload.logical_plan, execution_mode)
            .map_err(|_| invalid_checkpoint())?;
        if payload
            .execution_binding
            .as_ref()
            .is_some_and(|binding| binding != &expected_binding)
            || (execution_mode == JoinExecutionModeV1::CommonDagReference
                && payload.execution_binding.is_none())
        {
            return Err(invalid_checkpoint());
        }
        let left_catalog = join_left_catalog(&payload.plan, &payload.catalogs)?;
        let uses_runtime_aggregate_state =
            join_plan_uses_runtime_aggregate_state_for_catalog(&payload.plan, left_catalog);
        let value_mode = join_aggregate_value_mode(left_catalog, &payload.plan)?;
        let track_extrema = join_plan_tracks_extrema(&payload.plan);
        let engine = KeyedAggregateKernel::from_checkpoint_with_aggregate_value_mode_and_extrema(
            engine_checkpoint,
            value_mode,
            track_extrema,
        )
        .map_err(|_| invalid_checkpoint())?;
        if execution_mode == JoinExecutionModeV1::CommonDagReference {
            let graph = payload
                .comparison_graph
                .as_ref()
                .ok_or_else(invalid_checkpoint)?;
            let node = |name: &str| {
                graph
                    .operators
                    .iter()
                    .find(|node| node.node_id == name)
                    .ok_or_else(invalid_checkpoint)
            };
            let NativeOperatorStateV1::Binary {
                left_state,
                right_state,
            } = &node("join")?.state
            else {
                return Err(invalid_checkpoint());
            };
            let NativeOperatorStateV1::Unary { state } = &node("aggregate")?.state else {
                return Err(invalid_checkpoint());
            };
            let NativeOperatorStateV1::Binary {
                left_state: full,
                right_state: visible,
            } = &node("publish")?.state
            else {
                return Err(invalid_checkpoint());
            };
            let (mut bytes, mut rows) =
                preflight_join_retained_rows(left_state, right_state, state, limits)?;
            let published = payload
                .published_output
                .as_ref()
                .ok_or_else(invalid_checkpoint)?;
            for row in full
                .records()
                .iter()
                .chain(visible.records())
                .chain(published.records())
            {
                limits.charge_expansion(
                    &mut bytes,
                    &mut rows,
                    restore_join_record_bound(row)?,
                    1,
                )?;
            }
        } else if uses_runtime_aggregate_state
            && (join_needs_group_row_count(&payload.plan, &payload.catalogs)?
                || narrow_left_count_tracks_group_rows(&payload.plan, &payload.catalogs)?)
        {
            let (mut bytes, mut rows) = preflight_join_retained_rows(
                &payload.left_state,
                &payload.right_state,
                &payload.filtered_aggregate_state,
                limits,
            )?;
            let published = payload
                .published_output
                .as_ref()
                .ok_or_else(invalid_checkpoint)?;
            for row in published.records() {
                limits.charge_expansion(
                    &mut bytes,
                    &mut rows,
                    restore_join_record_bound(row)?,
                    1,
                )?;
            }
        }
        let Some(published_output) = payload.published_output.clone() else {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "published_output",
            });
        };
        let filtered_aggregate_state = if execution_mode
            == JoinExecutionModeV1::SelectedSpecialization
            && uses_runtime_aggregate_state
            && !supported_join_view_plan_is_singleton(&payload.plan)
            && payload.filtered_aggregate_state.records().is_empty()
        {
            published_output.clone()
        } else {
            payload.filtered_aggregate_state
        };
        if execution_mode == JoinExecutionModeV1::SelectedSpecialization
            && uses_runtime_aggregate_state
            && (join_needs_group_row_count(&payload.plan, &payload.catalogs)?
                || narrow_left_count_tracks_group_rows(&payload.plan, &payload.catalogs)?)
        {
            preflight_join_retained_rows(
                &payload.left_state,
                &payload.right_state,
                &filtered_aggregate_state,
                limits,
            )?;
        }
        validate_published_output(&published_output)?;
        validate_published_output(&filtered_aggregate_state)?;
        if execution_mode == JoinExecutionModeV1::SelectedSpecialization
            && uses_runtime_aggregate_state
        {
            super::validate_join_filtered_avg_checkpoint(
                &filtered_aggregate_state,
                &payload.plan,
                &payload.catalogs,
                &supported_join_view_plan_aggregate_outputs(&payload.plan),
            )?;
            validate_join_group_counts(
                &payload.left_state,
                &payload.right_state,
                &filtered_aggregate_state,
                &payload.plan,
                &payload.catalogs,
                limits,
            )?;
        }
        if execution_mode == JoinExecutionModeV1::SelectedSpecialization
            && supported_join_view_plan_is_singleton(&payload.plan)
            && publish_join_aggregate_state(&filtered_aggregate_state, &payload.plan)?
                != published_output
        {
            return Err(invalid_checkpoint());
        }
        if execution_mode == JoinExecutionModeV1::CommonDagReference {
            let graph = payload
                .comparison_graph
                .as_ref()
                .ok_or_else(invalid_checkpoint)?;
            if graph.logical_epoch != checkpoint.logical_epoch {
                return Err(invalid_checkpoint());
            }
            let node = |name: &str| {
                graph
                    .operators
                    .iter()
                    .find(|node| node.node_id == name)
                    .ok_or_else(invalid_checkpoint)
            };
            let NativeOperatorStateV1::Binary {
                left_state,
                right_state,
            } = &node("join")?.state
            else {
                return Err(invalid_checkpoint());
            };
            let NativeOperatorStateV1::Unary { state } = &node("aggregate")?.state else {
                return Err(invalid_checkpoint());
            };
            let NativeOperatorStateV1::Binary {
                left_state: full,
                right_state: visible,
            } = &node("publish")?.state
            else {
                return Err(invalid_checkpoint());
            };
            if state != full || visible != &published_output {
                return Err(invalid_checkpoint());
            }
            let outputs = supported_join_view_plan_aggregate_outputs(&payload.plan);
            let expected_visible = filter_output_delta_for_having(
                full,
                payload.plan.having.as_ref(),
                payload.plan.having_expr.as_ref(),
                &payload.output_schema,
                Some(&outputs),
            )?;
            let expected_visible = apply_top_k_to_published_output(
                expected_visible,
                payload.plan.top_k.as_ref(),
                &outputs,
                &payload.output_schema,
            )?;
            if &expected_visible != visible {
                return Err(invalid_checkpoint());
            }
            validate_published_output(state)?;
            materialized_delta_to_record_batch(&payload.output_schema, visible, Some(&outputs))?;
            super::validate_join_filtered_avg_checkpoint(
                state,
                &payload.plan,
                &payload.catalogs,
                &supported_join_view_plan_aggregate_outputs(&payload.plan),
            )?;
            validate_join_group_counts(
                left_state,
                right_state,
                state,
                &payload.plan,
                &payload.catalogs,
                limits,
            )?;
        }
        let comparison_graph = match execution_mode {
            JoinExecutionModeV1::SelectedSpecialization => {
                if payload.comparison_graph.is_some() {
                    return Err(invalid_checkpoint());
                }
                None
            }
            JoinExecutionModeV1::CommonDagReference => Some(
                JoinSpecializationComparisonGraph::restore(
                    payload.catalogs.clone(),
                    payload.plan.clone(),
                    payload.output_schema.clone(),
                    payload
                        .comparison_graph
                        .as_ref()
                        .ok_or_else(invalid_checkpoint)?,
                )
                .map_err(|_| invalid_checkpoint())?,
            ),
        };
        let mut applied_epochs = payload
            .applied_epochs
            .into_iter()
            .map(|entry| (entry.idempotency_key, entry.logical_epoch))
            .collect();
        retain_recent_applied_epochs(&mut applied_epochs);
        Ok(Self {
            identity: checkpoint.identity,
            catalogs: payload.catalogs,
            input_schemas: payload.input_schemas,
            output_schema: payload.output_schema,
            view_sql: payload.view_sql,
            plan: payload.plan,
            logical_plan: payload.logical_plan,
            execution_binding: expected_binding,
            comparison_graph,
            engine,
            join: restore_join_operator(&payload.left_state, &payload.right_state)?,
            published_output_map: delta_batch_to_keyed_map(&published_output)?,
            filtered_aggregate_state_map: delta_batch_to_keyed_map(&filtered_aggregate_state)?,
            input_frontiers: checkpoint.input_frontiers,
            input_event_time_frontiers: checkpoint.input_event_time_frontiers,
            applied_epochs,
        })
    }
}

impl StandingProgramRuntime for TwoInputJoinRuntime {
    fn program_identity(&self) -> &StandingProgramIdentity {
        &self.identity
    }

    fn input_schemas(&self) -> Vec<RelationSchema> {
        self.input_schemas.clone()
    }

    fn output_schemas(&self) -> Vec<RelationSchema> {
        vec![self.output_schema.clone()]
    }

    fn logical_epoch(&self) -> LogicalEpoch {
        self.engine.logical_epoch()
    }

    fn apply_changes(
        &mut self,
        logical_epoch: LogicalEpoch,
        idempotency_key: EpochIdempotencyKey,
        input_changes: Vec<RelationInputBatch>,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        let idempotency_key_text = idempotency_key.as_str().to_string();
        if let Some(applied_epoch) = self.applied_epochs.get(&idempotency_key_text) {
            if *applied_epoch == logical_epoch {
                return Ok(EpochCommit {
                    logical_epoch,
                    idempotency_key,
                    input_frontiers: self.input_frontiers.clone(),
                    input_event_time_frontiers: self.input_event_time_frontiers.clone(),
                    output_deltas: Vec::new(),
                    output_batches: vec![ViewOutputBatch {
                        view_id: self.identity.view_ids[0].clone(),
                        schema_fingerprint: self.output_schema_fingerprint(),
                        batches: vec![self.materialized_batch()?],
                    }],
                });
            }
            return Err(StandingProgramRuntimeError::IdempotencyKeyConflict {
                idempotency_key: idempotency_key_text,
                first_epoch: *applied_epoch,
                attempted_epoch: logical_epoch,
            });
        }
        if self.execution_binding.mode == JoinExecutionModeV1::CommonDagReference {
            let mut input_frontiers = self.input_frontiers.clone();
            let mut input_event_time_frontiers = self.input_event_time_frontiers.clone();
            for input in &input_changes {
                validate_input_matches_one_schema(
                    input,
                    &self.input_schemas,
                    "generic_join_input_relation",
                )?;
                advance_input_frontier(&mut input_frontiers, input)?;
                advance_input_event_time_frontier(&mut input_event_time_frontiers, input)?;
            }
            // Save checkpoint for rollback on failure
            let graph_checkpoint = self
                .comparison_graph
                .as_ref()
                .ok_or_else(invalid_runtime_state)?
                .checkpoint()
                .map_err(|_| invalid_runtime_state())?;
            let output_delta = match self
                .comparison_graph
                .as_mut()
                .ok_or_else(invalid_runtime_state)?
                .apply_epoch_internal(logical_epoch, input_changes)
            {
                Ok(delta) => delta,
                Err(_) => {
                    // Rollback comparison_graph from checkpoint
                    if let Some(graph) = self.comparison_graph.as_mut() {
                        if let Ok(restored) = JoinSpecializationComparisonGraph::restore(
                            self.catalogs.clone(),
                            self.plan.clone(),
                            self.output_schema.clone(),
                            &graph_checkpoint,
                        ) {
                            *graph = restored;
                        }
                    }
                    return Err(invalid_runtime_state());
                }
            };
            self.engine
                .push_changes(logical_epoch, &DeltaBatch::default())
                .map_err(|_| invalid_runtime_state())?;
            let touched_output_before =
                apply_delta_to_keyed_map(&mut self.published_output_map, &output_delta)?;
            let public_delta = public_join_delta(&output_delta, &self.plan)?;
            let aggregate_outputs = supported_join_view_plan_aggregate_outputs(&self.plan);
            // Validate output before commit
            let output_batches = match materialized_delta_refs_to_record_batch(
                &self.output_schema,
                self.published_output_map.values(),
                Some(&aggregate_outputs),
            ) {
                Ok(batch) => vec![ViewOutputBatch {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema_fingerprint(),
                    batches: vec![batch],
                }],
                Err(err) => {
                    rollback_keyed_map(&mut self.published_output_map, touched_output_before);
                    return Err(err);
                }
            };
            // Commit staged state
            self.input_frontiers = input_frontiers.clone();
            self.input_event_time_frontiers = input_event_time_frontiers.clone();
            self.applied_epochs
                .insert(idempotency_key_text, logical_epoch);
            retain_recent_applied_epochs(&mut self.applied_epochs);
            return Ok(EpochCommit {
                logical_epoch,
                idempotency_key,
                input_frontiers,
                input_event_time_frontiers,
                output_deltas: vec![ViewOutputDelta {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema_fingerprint(),
                    delta: public_delta,
                }],
                output_batches,
            });
        }
        if join_plan_uses_runtime_aggregate_state_for_catalog(
            &self.plan,
            join_left_catalog(&self.plan, &self.catalogs)?,
        ) {
            let self_join = supported_join_view_plan_is_self_join(&self.plan);
            let mut input_frontiers = self.input_frontiers.clone();
            let mut input_event_time_frontiers = self.input_event_time_frontiers.clone();
            let mut join_inputs = Vec::new();
            for input in input_changes {
                validate_input_matches_one_schema(
                    &input,
                    &self.input_schemas,
                    "generic_join_input_relation",
                )?;
                let catalog = join_catalog_for_relation(&self.catalogs, &input.relation_id)?;
                if self_join {
                    if input.relation_id != self.plan.left_input_relation_id {
                        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                            field: "generic_join_input_relation",
                        });
                    }
                    let left_delta = join_left_input_delta_batch(catalog, &self.plan, &input)?;
                    let left_delta =
                        prefilter_delta_batch_for_join_plan(&left_delta, &self.plan, catalog)?;
                    join_inputs.push((JoinInputSide::Left, left_delta));
                    let right_delta = join_right_input_delta_batch(catalog, &self.plan, &input)?;
                    let right_delta =
                        prefilter_delta_batch_for_join_plan(&right_delta, &self.plan, catalog)?;
                    join_inputs.push((JoinInputSide::Right, right_delta));
                } else if input.relation_id == self.plan.left_input_relation_id {
                    let delta = join_left_input_delta_batch(catalog, &self.plan, &input)?;
                    let delta = prefilter_delta_batch_for_join_plan(&delta, &self.plan, catalog)?;
                    join_inputs.push((JoinInputSide::Left, delta));
                } else if input.relation_id == self.plan.right_input_relation_id {
                    let delta = join_right_input_delta_batch(catalog, &self.plan, &input)?;
                    let delta = prefilter_delta_batch_for_join_plan(&delta, &self.plan, catalog)?;
                    join_inputs.push((JoinInputSide::Right, delta));
                } else {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "generic_join_input_relation",
                    });
                }
                advance_input_frontier(&mut input_frontiers, &input)?;
                advance_input_event_time_frontier(&mut input_event_time_frontiers, &input)?;
            }
            let prepared_inputs = join_inputs
                .iter()
                .map(|(side, delta)| (*side, delta))
                .collect::<Vec<_>>();
            let (prepared_join, (touched_agg_before, agg_delta)) =
                if can_use_factorized_inner_join_aggregate(&self.plan, &self.catalogs) {
                    let prepared_join = self
                        .join
                        .prepare_overlays_only(logical_epoch, &prepared_inputs)
                        .map_err(|_| invalid_runtime_state())?;
                    let patch = apply_factorized_inner_join_aggregate_delta(
                        &self.join,
                        &prepared_join,
                        &mut self.filtered_aggregate_state_map,
                        &self.plan,
                    )?;
                    (prepared_join, patch)
                } else {
                    let prepared_join = self
                        .join
                        .prepare_epoch(logical_epoch, &prepared_inputs)
                        .map_err(|_| invalid_runtime_state())?;
                    // Inner-join aggregate maintenance is strictly additive by weight, so
                    // avoid sorting, re-encoding, and cloning all matched pairs via net_rows().
                    let joined_owned;
                    let joined_ref: &DeltaBatch = if self.plan.join_kind == SupportedJoinKind::Inner
                    {
                        prepared_join.output_changes()
                    } else {
                        joined_owned = prepared_join_output_for_plan(
                            &self.join,
                            &prepared_join,
                            self.plan.join_kind,
                        )?;
                        &joined_owned
                    };
                    let joined_changes = filter_joined_delta_batch_for_join_plan_cow(
                        joined_ref,
                        &self.plan,
                        &self.catalogs,
                    )?;
                    let patch = apply_filtered_join_aggregate_delta_incremental(
                        &mut self.filtered_aggregate_state_map,
                        joined_changes.as_ref(),
                        &self.plan,
                        &self.catalogs,
                    )?;
                    (prepared_join, patch)
                };
            let aggregate_outputs = supported_join_view_plan_aggregate_outputs(&self.plan);
            let project = |batch: &DeltaBatch| -> Result<DeltaBatch, StandingProgramRuntimeError> {
                batch
                    .records()
                    .iter()
                    .map(|row| {
                        let value = row
                            .value
                            .as_json()
                            .as_object()
                            .ok_or_else(invalid_runtime_state)?;
                        let projected = aggregate_outputs
                            .iter()
                            .map(|aggregate| {
                                Ok((
                                    aggregate.output_column_id.clone(),
                                    project_aggregate_value(value, aggregate)?,
                                ))
                            })
                            .collect::<Result<Map<_, _>, StandingProgramRuntimeError>>()?;
                        Ok(DeltaRecord::new(
                            row.key.clone(),
                            DeltaValue::from_json(Value::Object(projected)),
                            row.weight,
                        ))
                    })
                    .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()
                    .map(DeltaBatch::from_records)
            };
            let needs_project = join_group_key_is_payload(&self.plan)
                || (self.plan.join_kind == SupportedJoinKind::Left
                    && self.plan.join_key_domain.is_some());
            let (touched_output_before, output_delta) = if self.plan.top_k.is_none()
                && !supported_join_view_plan_is_singleton(&self.plan)
            {
                let visible_delta = match filter_output_delta_for_having(
                    &agg_delta,
                    self.plan.having.as_ref(),
                    self.plan.having_expr.as_ref(),
                    &self.output_schema,
                    Some(&aggregate_outputs),
                ) {
                    Ok(delta) => delta,
                    Err(err) => {
                        rollback_keyed_map(
                            &mut self.filtered_aggregate_state_map,
                            touched_agg_before,
                        );
                        return Err(err);
                    }
                };
                let output_delta = if needs_project {
                    project(&visible_delta).and_then(|b| {
                        b.net_rows()
                            .map(DeltaBatch::from_records)
                            .map_err(|_| invalid_runtime_state())
                    })
                } else {
                    Ok(visible_delta.clone())
                };
                let output_delta = match output_delta {
                    Ok(delta) => delta,
                    Err(err) => {
                        rollback_keyed_map(
                            &mut self.filtered_aggregate_state_map,
                            touched_agg_before,
                        );
                        return Err(err);
                    }
                };
                let touched_output_before = match apply_delta_to_keyed_map(
                    &mut self.published_output_map,
                    &visible_delta,
                ) {
                    Ok(before) => before,
                    Err(err) => {
                        rollback_keyed_map(
                            &mut self.filtered_aggregate_state_map,
                            touched_agg_before,
                        );
                        return Err(err);
                    }
                };
                (touched_output_before, output_delta)
            } else {
                let full_state =
                    DeltaBatch::from_records(self.filtered_aggregate_state_map.values().cloned());
                let visible_output = publish_join_aggregate_state(&full_state, &self.plan)
                    .and_then(|published_state| {
                        filter_output_delta_for_having(
                            &published_state,
                            self.plan.having.as_ref(),
                            self.plan.having_expr.as_ref(),
                            &self.output_schema,
                            Some(&aggregate_outputs),
                        )
                    })
                    .and_then(|filtered| {
                        apply_top_k_to_published_output(
                            filtered,
                            self.plan.top_k.as_ref(),
                            &aggregate_outputs,
                            &self.output_schema,
                        )
                    });
                let visible_output = match visible_output {
                    Ok(v) => v,
                    Err(err) => {
                        rollback_keyed_map(
                            &mut self.filtered_aggregate_state_map,
                            touched_agg_before,
                        );
                        return Err(err);
                    }
                };
                let previous_output = self.published_output_batch();
                let output_delta = if needs_project {
                    project(&previous_output)
                        .and_then(|p| Ok((p, project(&visible_output)?)))
                        .and_then(|(p, v)| p.diff(&v).map_err(|_| invalid_runtime_state()))
                } else {
                    previous_output
                        .diff(&visible_output)
                        .map_err(|_| invalid_runtime_state())
                };
                let output_delta = match output_delta {
                    Ok(d) => d,
                    Err(err) => {
                        rollback_keyed_map(
                            &mut self.filtered_aggregate_state_map,
                            touched_agg_before,
                        );
                        return Err(err);
                    }
                };
                let previous_map = std::mem::take(&mut self.published_output_map);
                match delta_batch_to_keyed_map(&visible_output) {
                    Ok(map) => {
                        self.published_output_map = map;
                    }
                    Err(err) => {
                        self.published_output_map = previous_map;
                        rollback_keyed_map(
                            &mut self.filtered_aggregate_state_map,
                            touched_agg_before,
                        );
                        return Err(err);
                    }
                }
                (
                    previous_map
                        .into_iter()
                        .map(|(k, v)| (k, Some(v)))
                        .collect(),
                    output_delta,
                )
            };
            let public_delta = match public_join_delta(&output_delta, &self.plan) {
                Ok(d) => d,
                Err(err) => {
                    rollback_keyed_map(&mut self.published_output_map, touched_output_before);
                    rollback_keyed_map(&mut self.filtered_aggregate_state_map, touched_agg_before);
                    return Err(err);
                }
            };
            let prepared_engine = match self
                .engine
                .prepare_epoch(logical_epoch, &DeltaBatch::default())
            {
                Ok(pe) => pe,
                Err(_) => {
                    rollback_keyed_map(&mut self.published_output_map, touched_output_before);
                    rollback_keyed_map(&mut self.filtered_aggregate_state_map, touched_agg_before);
                    return Err(invalid_runtime_state());
                }
            };
            // Validate output before commit
            let output_batches = match materialized_delta_refs_to_record_batch(
                &self.output_schema,
                self.published_output_map.values(),
                Some(&aggregate_outputs),
            ) {
                Ok(batch) => vec![ViewOutputBatch {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema_fingerprint(),
                    batches: vec![batch],
                }],
                Err(err) => {
                    rollback_keyed_map(&mut self.published_output_map, touched_output_before);
                    rollback_keyed_map(&mut self.filtered_aggregate_state_map, touched_agg_before);
                    return Err(err);
                }
            };
            // Fence both opaque epochs before either sparse mutation.
            if self.join.validate_prepared_epoch(&prepared_join).is_err()
                || self
                    .engine
                    .validate_prepared_epoch(&prepared_engine)
                    .is_err()
            {
                rollback_keyed_map(&mut self.published_output_map, touched_output_before);
                rollback_keyed_map(&mut self.filtered_aggregate_state_map, touched_agg_before);
                return Err(invalid_runtime_state());
            }
            self.join
                .commit_prepared_epoch(prepared_join)
                .map_err(|_| invalid_runtime_state())?;
            self.engine
                .commit_prepared_epoch(prepared_engine)
                .map_err(|_| invalid_runtime_state())?;
            self.input_frontiers = input_frontiers.clone();
            self.input_event_time_frontiers = input_event_time_frontiers.clone();
            self.applied_epochs
                .insert(idempotency_key_text, logical_epoch);
            retain_recent_applied_epochs(&mut self.applied_epochs);

            return Ok(EpochCommit {
                logical_epoch,
                idempotency_key,
                input_frontiers,
                input_event_time_frontiers,
                output_deltas: vec![ViewOutputDelta {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema_fingerprint(),
                    delta: public_delta,
                }],
                output_batches,
            });
        }
        let mut executor_commit = {
            let mut executor = LogicalPlanExecutor::TwoInputJoin {
                catalogs: &self.catalogs,
                input_schemas: &self.input_schemas,
                plan: &self.plan,
                engine: &mut self.engine,
                join: &mut self.join,
            };
            executor.apply_epoch(
                logical_epoch,
                &self.input_frontiers,
                &self.input_event_time_frontiers,
                input_changes,
            )?
        };
        let prepared_join = executor_commit
            .prepared_join
            .take()
            .ok_or_else(invalid_runtime_state)?;
        let prepared_engine = executor_commit
            .prepared_engine
            .take()
            .ok_or_else(invalid_runtime_state)?;
        let output_delta = filter_output_delta_for_having(
            &executor_commit.output_delta,
            self.plan.having.as_ref(),
            self.plan.having_expr.as_ref(),
            &self.output_schema,
            Some(&supported_join_view_plan_aggregate_outputs(&self.plan)),
        )?;
        if self.plan.top_k.is_some() {
            let previous_output = self.published_output_batch();
            let aggregate_outputs = supported_join_view_plan_aggregate_outputs(&self.plan);
            let staged_engine_state = apply_published_output_delta(
                &self.engine.materialized_state(),
                prepared_engine.output_changes(),
            )?;
            let full_output = filter_output_delta_for_having(
                &staged_engine_state,
                self.plan.having.as_ref(),
                self.plan.having_expr.as_ref(),
                &self.output_schema,
                Some(&aggregate_outputs),
            )?;
            let staged_output = apply_top_k_to_published_output(
                full_output,
                self.plan.top_k.as_ref(),
                &aggregate_outputs,
                &self.output_schema,
            )?;
            // Validate output before commit
            let output_batches = vec![ViewOutputBatch {
                view_id: self.identity.view_ids[0].clone(),
                schema_fingerprint: self.output_schema_fingerprint(),
                batches: vec![materialized_delta_to_record_batch(
                    &self.output_schema,
                    &staged_output,
                    Some(&aggregate_outputs),
                )?],
            }];
            self.join
                .validate_prepared_epoch(&prepared_join)
                .map_err(|_| invalid_runtime_state())?;
            self.engine
                .validate_prepared_epoch(&prepared_engine)
                .map_err(|_| invalid_runtime_state())?;
            self.join
                .commit_prepared_epoch(prepared_join)
                .map_err(|_| invalid_runtime_state())?;
            self.engine
                .commit_prepared_epoch(prepared_engine)
                .map_err(|_| invalid_runtime_state())?;
            // Publish only after output and both state tokens validated.
            self.published_output_map = delta_batch_to_keyed_map(&staged_output)?;
            self.input_frontiers = executor_commit.input_frontiers.clone();
            self.input_event_time_frontiers = executor_commit.input_event_time_frontiers.clone();
            self.applied_epochs
                .insert(idempotency_key_text, logical_epoch);
            retain_recent_applied_epochs(&mut self.applied_epochs);
            Ok(EpochCommit {
                logical_epoch,
                idempotency_key,
                input_frontiers: executor_commit.input_frontiers,
                input_event_time_frontiers: executor_commit.input_event_time_frontiers,
                output_deltas: vec![ViewOutputDelta {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema_fingerprint(),
                    delta: previous_output
                        .diff(&staged_output)
                        .map_err(|_| invalid_runtime_state())?,
                }],
                output_batches,
            })
        } else {
            let aggregate_outputs = supported_join_view_plan_aggregate_outputs(&self.plan);
            let touched_output_before =
                apply_delta_to_keyed_map(&mut self.published_output_map, &output_delta)?;
            // Validate output before commit
            let output_batches = match materialized_delta_refs_to_record_batch(
                &self.output_schema,
                self.published_output_map.values(),
                Some(&aggregate_outputs),
            ) {
                Ok(batch) => vec![ViewOutputBatch {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema_fingerprint(),
                    batches: vec![batch],
                }],
                Err(err) => {
                    rollback_keyed_map(&mut self.published_output_map, touched_output_before);
                    return Err(err);
                }
            };
            if self.join.validate_prepared_epoch(&prepared_join).is_err()
                || self
                    .engine
                    .validate_prepared_epoch(&prepared_engine)
                    .is_err()
            {
                rollback_keyed_map(&mut self.published_output_map, touched_output_before);
                return Err(invalid_runtime_state());
            }
            self.join
                .commit_prepared_epoch(prepared_join)
                .map_err(|_| invalid_runtime_state())?;
            self.engine
                .commit_prepared_epoch(prepared_engine)
                .map_err(|_| invalid_runtime_state())?;
            // Publish only after output and both state tokens validated.
            self.input_frontiers = executor_commit.input_frontiers.clone();
            self.input_event_time_frontiers = executor_commit.input_event_time_frontiers.clone();
            self.applied_epochs
                .insert(idempotency_key_text, logical_epoch);
            retain_recent_applied_epochs(&mut self.applied_epochs);
            Ok(EpochCommit {
                logical_epoch,
                idempotency_key,
                input_frontiers: executor_commit.input_frontiers,
                input_event_time_frontiers: executor_commit.input_event_time_frontiers,
                output_deltas: vec![ViewOutputDelta {
                    view_id: self.identity.view_ids[0].clone(),
                    schema_fingerprint: self.output_schema_fingerprint(),
                    delta: output_delta,
                }],
                output_batches,
            })
        }
    }

    fn materialized_view_page(
        &self,
        view: ScopedViewId,
        page: SnapshotPageRequest,
    ) -> Result<MaterializedViewPage, StandingProgramRuntimeError> {
        if view.tenant_id != self.identity.tenant_id
            || view.program_id != self.identity.program_id
            || !self
                .identity
                .view_ids
                .iter()
                .any(|view_id| view_id == &view.view_id)
        {
            return Err(StandingProgramRuntimeError::UnknownView {
                view_id: view.view_id,
            });
        }

        let (batch, next_page_token) = self.materialized_page_batch(page)?;
        Ok(MaterializedViewPage {
            view,
            logical_epoch: self.engine.logical_epoch(),
            schema_fingerprint: self.output_schema_fingerprint(),
            batches: vec![batch],
            next_page_token,
        })
    }

    fn checkpoint(&self) -> Result<RuntimeCheckpoint, StandingProgramRuntimeError> {
        let payload = self.checkpoint_payload()?;
        let content_hash = stable_bytes_hash(payload.as_bytes());
        Ok(RuntimeCheckpoint {
            identity: self.identity.clone(),
            logical_epoch: self.engine.logical_epoch(),
            input_frontiers: self.input_frontiers.clone(),
            input_event_time_frontiers: self.input_event_time_frontiers.clone(),
            output_frontiers: self
                .identity
                .view_ids
                .iter()
                .map(|view_id| ViewFrontier {
                    view_id: view_id.clone(),
                    committed_epoch: self.engine.logical_epoch(),
                })
                .collect(),
            checkpoint_codec_identity: self.identity.checkpoint_codec_identity.clone(),
            state_root: DurableStateRoot {
                object_key: format!(
                    "v1/state/materialized-view-runtime/{}/checkpoint",
                    self.identity.program_id
                ),
                content_hash,
            },
            state_payload: Some(RuntimeCheckpointStatePayload {
                codec_identity: self.identity.checkpoint_codec_identity.clone(),
                payload,
            }),
            output_manifest_refs: Vec::new(),
            owner_epoch: None,
            input_coverage: None,
            causal_cut: None,
        })
    }

    fn restore(checkpoint: RuntimeCheckpoint) -> Result<Self, StandingProgramRuntimeError> {
        Self::restore_with_limits(checkpoint, RuntimeResourceLimits::default())
    }
}

const TYPED_JOIN_PROJECT_RUNTIME_KIND: &str = "typed_join_project_v1";
const TYPED_JOIN_PROJECT_KEY_CODEC: &str = "velorix-typed-full-row-bag-key-v2";

fn typed_join_scalar(
    value: Option<&Value>,
    column: &RelationColumnV1,
    event_time: bool,
) -> super::RuntimeScalarValue {
    use super::RuntimeScalarValue as Scalar;
    use velorix_core::view_plan::RuntimeScalarTypeV1 as Type;
    let ty = if event_time {
        Type::TimestampNanosecond
    } else {
        match &column.physical_arrow_type {
            ArrowPhysicalTypeV1::Boolean => Type::Boolean,
            ArrowPhysicalTypeV1::Int8 => Type::Int8,
            ArrowPhysicalTypeV1::Int16 => Type::Int16,
            ArrowPhysicalTypeV1::Int32 => Type::Int32,
            ArrowPhysicalTypeV1::UInt8 => Type::UInt8,
            ArrowPhysicalTypeV1::UInt16 => Type::UInt16,
            ArrowPhysicalTypeV1::UInt32 => Type::UInt32,
            ArrowPhysicalTypeV1::UInt64 => Type::UInt64,
            ArrowPhysicalTypeV1::Float32 => Type::Float32,
            ArrowPhysicalTypeV1::Int64 => Type::Int64,
            ArrowPhysicalTypeV1::Float64 => Type::Float64,
            ArrowPhysicalTypeV1::Utf8
            | ArrowPhysicalTypeV1::Utf8View
            | ArrowPhysicalTypeV1::LargeUtf8 => Type::Utf8,
            ArrowPhysicalTypeV1::Date32 => Type::Date32,
            ArrowPhysicalTypeV1::TimestampNanosecond { .. } => Type::TimestampNanosecond,
            _ => Type::Int64,
        }
    };
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Scalar::Null(ty);
    };
    match ty {
        Type::Boolean => value.as_bool().map(Scalar::Boolean),
        Type::Int8 => value
            .as_i64()
            .and_then(|v| i8::try_from(v).ok())
            .map(Scalar::Int8),
        Type::Int16 => value
            .as_i64()
            .and_then(|v| i16::try_from(v).ok())
            .map(Scalar::Int16),
        Type::Int32 => value
            .as_i64()
            .and_then(|v| i32::try_from(v).ok())
            .map(Scalar::Int32),
        Type::UInt8 => value
            .as_u64()
            .and_then(|v| u8::try_from(v).ok())
            .map(Scalar::UInt8),
        Type::UInt16 => value
            .as_u64()
            .and_then(|v| u16::try_from(v).ok())
            .map(Scalar::UInt16),
        Type::UInt32 => value
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .map(Scalar::UInt32),
        Type::UInt64 => value.as_u64().map(Scalar::UInt64),
        Type::Float32 => value
            .as_f64()
            .filter(|v| v.is_finite() && v.abs() <= f64::from(f32::MAX))
            .map(|v| v as f32)
            .map(Scalar::Float32),
        Type::Int64 => value.as_i64().map(Scalar::Int64),
        Type::Float64 => value
            .as_f64()
            .filter(|value| value.is_finite())
            .map(Scalar::Float64),
        Type::Utf8 => value.as_str().map(|value| Scalar::Utf8(value.to_owned())),
        Type::Date32 => value
            .as_i64()
            .and_then(|value| i32::try_from(value).ok())
            .map(Scalar::Date32),
        Type::TimestampNanosecond => value.as_i64().map(Scalar::TimestampNanosecond),
        Type::Null | Type::Decimal128 { .. } => None,
    }
    .unwrap_or(Scalar::Null(ty))
}

// A NULL in any ordinary equality component prevents matching across sides.
// Null-safe components retain NULL as a shared, typed tuple position.
fn typed_join_equality_key(
    values: Vec<Value>,
    side: SupportedAggregateInputRelationSide,
    nulls_equal: &[bool],
) -> Value {
    if values
        .iter()
        .zip(nulls_equal)
        .any(|(value, safe)| value.is_null() && !safe)
    {
        serde_json::json!({"null_side": if side == SupportedAggregateInputRelationSide::Left { "left" } else { "right" }, "tuple": values})
    } else {
        Value::Array(values)
    }
}

pub(super) fn checkpoint_has_typed_join_project_payload(checkpoint: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(checkpoint).as_deref() == Some(TYPED_JOIN_PROJECT_RUNTIME_KIND)
}

/// Typed bag projection over the same sparse internal equijoin used by aggregate joins.
pub struct TypedJoinProjectRuntime {
    limits: RuntimeResourceLimits,
    checkpoint_row_cost: usize,
    identity: StandingProgramIdentity,
    catalogs: Vec<VelorixRelationCatalogV1>,
    input_schemas: Vec<RelationSchema>,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedTypedJoinProjectPlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    join: JoinOperator,
    output: BTreeMap<TypedBinaryKey, DeltaRecord>,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    applied_epochs: BTreeMap<String, LogicalEpoch>,
    logical_epoch: LogicalEpoch,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TypedJoinProjectCheckpoint {
    schema_version: u32,
    runtime_kind: String,
    key_codec: String,
    catalogs: Vec<VelorixRelationCatalogV1>,
    input_schemas: Vec<RelationSchema>,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedTypedJoinProjectPlanV1,
    logical_plan: VelorixLogicalViewPlanV1,
    left_state: DeltaBatch,
    right_state: DeltaBatch,
    output: DeltaBatch,
    logical_epoch: LogicalEpoch,
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    applied_epochs: BTreeMap<String, LogicalEpoch>,
}

impl TypedJoinProjectRuntime {
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_logical_plan_and_limits(
        identity: StandingProgramIdentity,
        catalogs: Vec<VelorixRelationCatalogV1>,
        input_schemas: Vec<RelationSchema>,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedTypedJoinProjectPlanV1,
        logical_plan: VelorixLogicalViewPlanV1,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        limits.validate()?;
        let mut runtime = Self::new_with_logical_plan(
            identity,
            catalogs,
            input_schemas,
            output_schema,
            view_sql,
            plan,
            logical_plan,
        )?;
        runtime.limits = limits;
        runtime.checkpoint()?;
        Ok(runtime)
    }

    pub fn new_with_logical_plan(
        identity: StandingProgramIdentity,
        catalogs: Vec<VelorixRelationCatalogV1>,
        input_schemas: Vec<RelationSchema>,
        output_schema: RelationSchema,
        view_sql: String,
        plan: SupportedTypedJoinProjectPlanV1,
        logical_plan: VelorixLogicalViewPlanV1,
    ) -> Result<Self, StandingProgramRuntimeError> {
        identity.validate()?;
        validate_builtin_runtime_identity(&identity)?;
        validate_view_sql_hash(&identity, &view_sql)?;
        validate_logical_view_plan(&logical_plan).map_err(|_| invalid_runtime_state())?;
        if catalogs.len() != 2
            || input_schemas.len() != 2
            || plan.left_relation_id == plan.right_relation_id
            || !matches!(
                plan.join_kind,
                SupportedJoinKind::Inner | SupportedJoinKind::Left | SupportedJoinKind::Full
            )
            || plan.key_pairs.is_empty()
            || plan.nulls_equal.len() != plan.key_pairs.len()
            || plan.projection.is_empty()
        {
            return Err(invalid_runtime_state());
        }
        for catalog in &catalogs {
            let expected =
                catalog_input_relation_schema(catalog).map_err(|_| invalid_runtime_state())?;
            if !input_schemas.contains(&expected) {
                return Err(invalid_runtime_state());
            }
        }
        let compiled = validate_supported_typed_join_project_sql(&view_sql, &catalogs)
            .map_err(|_| invalid_runtime_state())?;
        let compiled_logical = lower_supported_typed_join_project_sql_to_logical_plan(
            &view_sql,
            &catalogs,
            &output_schema,
        )
        .map_err(|_| invalid_runtime_state())?;
        if compiled != plan || compiled_logical != logical_plan {
            return Err(invalid_runtime_state());
        }
        let runtime = Self {
            limits: RuntimeResourceLimits::default(),
            checkpoint_row_cost: 0,
            identity,
            catalogs,
            input_schemas,
            output_schema,
            view_sql,
            plan,
            logical_plan,
            join: new_join_operator(),
            output: BTreeMap::new(),
            input_frontiers: Vec::new(),
            input_event_time_frontiers: Vec::new(),
            applied_epochs: BTreeMap::new(),
            logical_epoch: 0,
        };
        runtime.validate_schema()?;
        runtime.snapshot_batch(&[])?;
        Ok(runtime)
    }

    fn catalog(
        &self,
        side: SupportedAggregateInputRelationSide,
    ) -> Result<&VelorixRelationCatalogV1, StandingProgramRuntimeError> {
        let id = match side {
            SupportedAggregateInputRelationSide::Left => &self.plan.left_relation_id,
            SupportedAggregateInputRelationSide::Right => &self.plan.right_relation_id,
        };
        self.catalogs
            .iter()
            .find(|catalog| &catalog.relation_schema.relation_id == id)
            .ok_or_else(invalid_runtime_state)
    }

    fn validate_schema(&self) -> Result<(), StandingProgramRuntimeError> {
        for catalog in &self.catalogs {
            if catalog.relation_schema.columns.iter().any(|column| {
                !matches!(
                    column.physical_arrow_type,
                    ArrowPhysicalTypeV1::Boolean
                        | ArrowPhysicalTypeV1::Utf8
                        | ArrowPhysicalTypeV1::Utf8View
                        | ArrowPhysicalTypeV1::LargeUtf8
                        | ArrowPhysicalTypeV1::JsonUtf8
                        | ArrowPhysicalTypeV1::Int8
                        | ArrowPhysicalTypeV1::Int16
                        | ArrowPhysicalTypeV1::Int32
                        | ArrowPhysicalTypeV1::Int64
                        | ArrowPhysicalTypeV1::UInt8
                        | ArrowPhysicalTypeV1::UInt16
                        | ArrowPhysicalTypeV1::UInt32
                        | ArrowPhysicalTypeV1::UInt64
                        | ArrowPhysicalTypeV1::Float32
                        | ArrowPhysicalTypeV1::Float64
                        | ArrowPhysicalTypeV1::Date32
                        | ArrowPhysicalTypeV1::TimestampNanosecond { timezone: None }
                        | ArrowPhysicalTypeV1::Decimal128 { .. }
                )
            }) {
                return Err(invalid_runtime_state());
            }
        }
        let mut referenced = BTreeSet::new();
        for program in self.plan.predicate.iter().chain(
            self.plan
                .projection
                .iter()
                .filter_map(|projection| projection.expression.as_ref()),
        ) {
            referenced.extend(super::typed_expr_column_ids(program));
        }
        let mut bound = BTreeSet::new();
        for binding in &self.plan.bound_columns {
            let catalog = self.catalog(binding.side)?;
            let column = catalog_column(catalog, &binding.column_id)?;
            let side = if binding.side == SupportedAggregateInputRelationSide::Left {
                "left"
            } else {
                "right"
            };
            let nullable = column.nullable
                || self.plan.join_kind == SupportedJoinKind::Full
                || (binding.side == SupportedAggregateInputRelationSide::Right
                    && self.plan.join_kind == SupportedJoinKind::Left);
            if binding.internal_id != format!("__velorix_join_{side}_{}", binding.column_id)
                || binding.nullable != nullable
                || !referenced.contains(&binding.internal_id)
                || !bound.insert(binding.internal_id.as_str())
            {
                return Err(invalid_runtime_state());
            }
        }
        let bound_ids = bound
            .iter()
            .map(|id| (*id).to_owned())
            .collect::<BTreeSet<_>>();
        if referenced != bound_ids {
            return Err(invalid_runtime_state());
        }
        if self.plan.projection.is_empty()
            || !self.output_schema.primary_key.is_empty()
            || self.output_schema.columns.len() != self.plan.projection.len()
        {
            return Err(invalid_runtime_state());
        }
        let mut names = BTreeSet::new();
        for (projection, output) in self.plan.projection.iter().zip(&self.output_schema.columns) {
            if let Some(program) = &projection.expression {
                if output.name != projection.output_name
                    || output.data_type != super::typed_result_sql_data_type(program)?
                    || output.nullable != program.root.nullable
                    || !names.insert(&output.name)
                {
                    return Err(invalid_runtime_state());
                }
                continue;
            }
            let catalog = self.catalog(projection.side)?;
            let column = catalog_column(catalog, &projection.column_id)?;
            let nullable = if let Some(right_id) = &projection.coalesce_right_column_id {
                if projection.side != SupportedAggregateInputRelationSide::Left
                    || !self.plan.key_pairs.iter().any(|pair| {
                        pair.left_column_id == projection.column_id
                            && pair.right_column_id == *right_id
                    })
                {
                    return Err(invalid_runtime_state());
                }
                let right = catalog_column(
                    self.catalog(SupportedAggregateInputRelationSide::Right)?,
                    right_id,
                )?;
                if right.physical_arrow_type != column.physical_arrow_type {
                    return Err(invalid_runtime_state());
                }
                column.nullable || right.nullable
            } else {
                column.nullable
                    || self.plan.join_kind == SupportedJoinKind::Full
                    || (projection.side == SupportedAggregateInputRelationSide::Right
                        && self.plan.join_kind == SupportedJoinKind::Left)
            };
            if column.column_id == catalog.relation_schema.weight_column_id
                || output.name != projection.output_name
                || output.data_type != sql_type_from_catalog_column(column)?
                || output.nullable != nullable
                || !names.insert(&output.name)
            {
                return Err(invalid_runtime_state());
            }
        }
        let left = self.catalog(SupportedAggregateInputRelationSide::Left)?;
        let right = self.catalog(SupportedAggregateInputRelationSide::Right)?;
        for pair in &self.plan.key_pairs {
            let left_column = catalog_column(left, &pair.left_column_id)?;
            let right_column = catalog_column(right, &pair.right_column_id)?;
            if left_column.physical_arrow_type != right_column.physical_arrow_type
                || left_column.column_id == left.relation_schema.weight_column_id
                || right_column.column_id == right.relation_schema.weight_column_id
            {
                return Err(invalid_runtime_state());
            }
        }
        Ok(())
    }

    fn input_delta(
        &self,
        input: &RelationInputBatch,
        side: SupportedAggregateInputRelationSide,
    ) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let catalog = self.catalog(side)?;
        if let Some(empty) = published_input_empty_delta(input, catalog)? {
            return Ok(empty);
        }
        let keys = self
            .plan
            .key_pairs
            .iter()
            .map(|pair| {
                if side == SupportedAggregateInputRelationSide::Left {
                    pair.left_column_id.clone()
                } else {
                    pair.right_column_id.clone()
                }
            })
            .collect::<Vec<_>>();
        // Retain every payload column so distinct source rows keep their bag multiplicity.
        let columns = catalog
            .relation_schema
            .columns
            .iter()
            .filter(|column| column.column_id != catalog.relation_schema.weight_column_id)
            .map(|column| column.column_id.clone())
            .collect::<Vec<_>>();
        let mut records = Vec::new();
        if input.batches.is_empty() {
            return Err(invalid_runtime_state());
        }
        for batch in &input.batches {
            validate_record_batch_matches_catalog(catalog, batch)
                .map_err(|_| invalid_runtime_state())?;
            let weight_column = catalog_column(catalog, &catalog.relation_schema.weight_column_id)?;
            let weights = batch
                .column_by_name(&weight_column.name)
                .and_then(|array| array.as_any().downcast_ref::<Int64Array>())
                .ok_or_else(invalid_runtime_state)?;
            for row in 0..batch.num_rows() {
                if weights.is_null(row) {
                    return Err(invalid_runtime_state());
                }
                let values = columns
                    .iter()
                    .map(|id| {
                        let column = catalog_column(catalog, id)?;
                        Ok((id.clone(), typed_join_arrow_value(batch, column, row)?))
                    })
                    .collect::<Result<Map<_, _>, StandingProgramRuntimeError>>()?;
                records.push(DeltaRecord::new(
                    DeltaKey::from_json(Value::Null),
                    DeltaValue::from_json(Value::Object(values)),
                    weights.value(row),
                ));
            }
        }
        let delta = DeltaBatch::from_records(records);
        let records = delta
            .records()
            .iter()
            .map(|row| {
                let value = row
                    .value
                    .as_json()
                    .as_object()
                    .ok_or_else(invalid_runtime_state)?;
                let key = keys
                    .iter()
                    .map(|id| {
                        let mut atom = value.get(id).cloned().ok_or_else(invalid_runtime_state)?;
                        if matches!(
                            catalog_column(catalog, id)?.physical_arrow_type,
                            ArrowPhysicalTypeV1::Float32 | ArrowPhysicalTypeV1::Float64
                        ) && atom.as_f64() == Some(0.0)
                        {
                            atom = serde_json::json!(0.0);
                        }
                        Ok(atom)
                    })
                    .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?;
                Ok(DeltaRecord::new(
                    DeltaKey::from_json(typed_join_equality_key(key, side, &self.plan.nulls_equal)),
                    row.value.clone(),
                    row.weight,
                ))
            })
            .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?;
        Ok(DeltaBatch::from_records(records))
    }

    fn project(&self, joined: &DeltaBatch) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let records = joined
            .records()
            .iter()
            .map(|row| {
                let joined = row
                    .value
                    .as_json()
                    .as_object()
                    .ok_or_else(invalid_runtime_state)?;
                let get_column = |internal_id: &str| {
                    let binding = self
                        .plan
                        .bound_columns
                        .iter()
                        .find(|binding| binding.internal_id == internal_id)?;
                    let catalog = self.catalog(binding.side).ok()?;
                    let column = catalog_column(catalog, &binding.column_id).ok()?;
                    let side_key = if binding.side == SupportedAggregateInputRelationSide::Left {
                        JOIN_LEFT_VALUE_FIELD
                    } else {
                        JOIN_RIGHT_VALUE_FIELD
                    };
                    let payload = joined.get(side_key)?;
                    let value = if payload.is_null() {
                        None
                    } else {
                        payload.get(&binding.column_id)
                    };
                    Some(typed_join_scalar(
                        value,
                        column,
                        catalog.relation_schema.event_time_column_id.as_deref()
                            == Some(column.column_id.as_str()),
                    ))
                };
                if let Some(predicate) = &self.plan.predicate {
                    match super::evaluate_typed_expr(predicate, &get_column)
                        .map_err(|_| invalid_runtime_state())?
                    {
                        super::RuntimeScalarValue::Boolean(true) => {}
                        super::RuntimeScalarValue::Boolean(false)
                        | super::RuntimeScalarValue::Null(
                            velorix_core::view_plan::RuntimeScalarTypeV1::Boolean,
                        ) => return Ok(None),
                        _ => return Err(invalid_runtime_state()),
                    }
                }
                let mut values = Map::new();
                for projection in &self.plan.projection {
                    if let Some(program) = &projection.expression {
                        let value = super::evaluate_typed_expr(program, &get_column)
                            .map_err(|_| invalid_runtime_state())?;
                        values.insert(
                            projection.output_name.clone(),
                            super::typed_scalar_value_to_json(value)?,
                        );
                        continue;
                    }
                    let side = match projection.side {
                        SupportedAggregateInputRelationSide::Left => JOIN_LEFT_VALUE_FIELD,
                        SupportedAggregateInputRelationSide::Right => JOIN_RIGHT_VALUE_FIELD,
                    };
                    let payload = joined.get(side).ok_or_else(invalid_runtime_state)?;
                    let mut value = if payload.is_null() {
                        Value::Null
                    } else {
                        payload
                            .get(&projection.column_id)
                            .cloned()
                            .ok_or_else(invalid_runtime_state)?
                    };
                    if value.is_null() {
                        if let Some(right_id) = &projection.coalesce_right_column_id {
                            let right = joined
                                .get(JOIN_RIGHT_VALUE_FIELD)
                                .ok_or_else(invalid_runtime_state)?;
                            value = if right.is_null() {
                                Value::Null
                            } else {
                                right
                                    .get(right_id)
                                    .cloned()
                                    .ok_or_else(invalid_runtime_state)?
                            };
                        }
                    }
                    values.insert(projection.output_name.clone(), value);
                }
                Ok(Some(DeltaRecord::new(
                    DeltaKey::from_json(Value::Object(values)),
                    DeltaValue::from_json(Value::Null),
                    row.weight,
                )))
            })
            .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        DeltaBatch::from_records(records)
            .net_rows()
            .map(DeltaBatch::from_records)
            .map_err(|_| invalid_runtime_state())
    }

    fn snapshot_batch(
        &self,
        rows: &[DeltaRecord],
    ) -> Result<RecordBatch, StandingProgramRuntimeError> {
        output::materialized_bag_delta_page_batch(
            &self.output_schema,
            &DeltaBatch::from_records(rows.to_vec()),
            self.logical_epoch,
            SnapshotPageRequest::default(),
        )
        .map(|(batch, _)| batch)
    }

    fn apply(
        &mut self,
        logical_epoch: LogicalEpoch,
        idempotency_key: EpochIdempotencyKey,
        inputs: Vec<RelationInputBatch>,
        snapshot: bool,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        let key = idempotency_key.as_str().to_string();
        if let Some(first_epoch) = self.applied_epochs.get(&key) {
            if *first_epoch != logical_epoch {
                return Err(StandingProgramRuntimeError::IdempotencyKeyConflict {
                    idempotency_key: key,
                    first_epoch: *first_epoch,
                    attempted_epoch: logical_epoch,
                });
            }
            return Ok(EpochCommit {
                logical_epoch,
                idempotency_key,
                input_frontiers: self.input_frontiers.clone(),
                input_event_time_frontiers: self.input_event_time_frontiers.clone(),
                output_deltas: Vec::new(),
                output_batches: if snapshot {
                    vec![ViewOutputBatch {
                        view_id: self.identity.view_ids[0].clone(),
                        schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                        batches: vec![self
                            .snapshot_batch(&self.output.values().cloned().collect::<Vec<_>>())?],
                    }]
                } else {
                    Vec::new()
                },
            });
        }
        if logical_epoch <= self.logical_epoch {
            return Err(StandingProgramRuntimeError::NonMonotonicLogicalEpoch {
                current: self.logical_epoch,
                attempted: logical_epoch,
            });
        }
        let mut frontiers = self.input_frontiers.clone();
        let mut event_frontiers = self.input_event_time_frontiers.clone();
        let mut left = DeltaBatch::default();
        let mut right = DeltaBatch::default();
        for input in &inputs {
            validate_input_matches_one_schema(input, &self.input_schemas, "typed_join_input")?;
            let (side, target) = if input.relation_id == self.plan.left_relation_id {
                (SupportedAggregateInputRelationSide::Left, &mut left)
            } else if input.relation_id == self.plan.right_relation_id {
                (SupportedAggregateInputRelationSide::Right, &mut right)
            } else {
                return Err(invalid_runtime_state());
            };
            *target = target.combine(&self.input_delta(input, side)?);
            advance_input_frontier(&mut frontiers, input)?;
            advance_input_event_time_frontier(&mut event_frontiers, input)?;
        }
        // Consolidation makes same-epoch replacement ordering irrelevant.
        let left = DeltaBatch::from_records(left.net_rows().map_err(|_| invalid_runtime_state())?);
        let right =
            DeltaBatch::from_records(right.net_rows().map_err(|_| invalid_runtime_state())?);
        let prepared = self
            .join
            .prepare_epoch(
                logical_epoch,
                &[(JoinInputSide::Left, &left), (JoinInputSide::Right, &right)],
            )
            .map_err(|_| invalid_runtime_state())?;
        for side in [JoinInputSide::Left, JoinInputSide::Right] {
            for key in prepared.touched_keys(side) {
                let rows = self
                    .join
                    .prepared_side_records(&prepared, side, &key, true)
                    .map_err(|_| invalid_runtime_state())?;
                join_records_weight(&rows)?;
            }
        }
        let delta = self.project(&prepared_join_output_for_plan(
            &self.join,
            &prepared,
            self.plan.join_kind,
        )?)?;
        let mut updates = BTreeMap::new();
        let mut units = Vec::new();
        for row in delta.records() {
            let encoded = encode_kv_ordered(row.key.as_json(), row.value.as_json());
            let weight = self
                .output
                .get(&encoded)
                .map_or(0, |row| row.weight)
                .checked_add(row.weight)
                .ok_or_else(invalid_runtime_state)?;
            if weight < 0 {
                return Err(invalid_runtime_state());
            }
            let mut next = row.clone();
            next.weight = weight;
            updates.insert(encoded, (weight != 0).then_some(next));
            let mut unit = row.clone();
            unit.weight = 1;
            units.push(unit);
        }
        // Type/nullability validation must finish before either retained state changes.
        self.snapshot_batch(&units)?;
        let output_batches = if snapshot {
            let mut rows = self
                .output
                .iter()
                .filter(|(key, _)| !updates.contains_key(*key))
                .map(|(_, row)| row.clone())
                .collect::<Vec<_>>();
            rows.extend(updates.values().filter_map(Clone::clone));
            vec![ViewOutputBatch {
                view_id: self.identity.view_ids[0].clone(),
                schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                batches: vec![self.snapshot_batch(&rows)?],
            }]
        } else {
            Vec::new()
        };
        let mut next_row_cost = self.checkpoint_row_cost;
        for join_side in [JoinInputSide::Left, JoinInputSide::Right] {
            for touched in prepared.touched_keys(join_side) {
                let before = self
                    .join
                    .prepared_side_records(&prepared, join_side, &touched, false)
                    .map_err(|_| invalid_runtime_state())?;
                let after = self
                    .join
                    .prepared_side_records(&prepared, join_side, &touched, true)
                    .map_err(|_| invalid_runtime_state())?;
                next_row_cost = adjust_checkpoint_row_cost(
                    next_row_cost,
                    checkpoint_rows_cost(&before)?,
                    checkpoint_rows_cost(&after)?,
                )?;
            }
        }
        for (encoded, next) in &updates {
            let previous_cost = self
                .output
                .get(encoded)
                .map_or(Ok(0), checkpoint_row_cost)?;
            let next_cost = next.as_ref().map_or(Ok(0), checkpoint_row_cost)?;
            next_row_cost = adjust_checkpoint_row_cost(next_row_cost, previous_cost, next_cost)?;
        }
        let mut applied_epochs = self.applied_epochs.clone();
        applied_epochs.insert(key.clone(), logical_epoch);
        retain_recent_applied_epochs(&mut applied_epochs);
        let metadata =
            self.checkpoint_metadata(logical_epoch, &frontiers, &event_frontiers, applied_epochs);
        let metadata_cost = self.limits.measure_checkpoint_value(&metadata)?;
        self.limits.validate_checkpoint_size(
            metadata_cost
                .checked_add(next_row_cost)
                .ok_or_else(invalid_runtime_state)?,
        )?;
        self.join
            .commit_prepared_epoch(prepared)
            .map_err(|_| invalid_runtime_state())?;
        for (key, row) in updates {
            if let Some(row) = row {
                self.output.insert(key, row);
            } else {
                self.output.remove(&key);
            }
        }
        self.input_frontiers = frontiers.clone();
        self.input_event_time_frontiers = event_frontiers.clone();
        self.logical_epoch = logical_epoch;
        self.applied_epochs.insert(key, logical_epoch);
        retain_recent_applied_epochs(&mut self.applied_epochs);
        self.checkpoint_row_cost = next_row_cost;
        Ok(EpochCommit {
            logical_epoch,
            idempotency_key,
            input_frontiers: frontiers,
            input_event_time_frontiers: event_frontiers,
            output_deltas: vec![ViewOutputDelta {
                view_id: self.identity.view_ids[0].clone(),
                schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                delta,
            }],
            output_batches,
        })
    }
}

impl TypedJoinProjectRuntime {
    pub(super) fn materialized_delta(&self) -> DeltaBatch {
        DeltaBatch::from_records(self.output.values().cloned())
    }

    fn checkpoint_metadata(
        &self,
        logical_epoch: LogicalEpoch,
        input_frontiers: &[RelationFrontier],
        input_event_time_frontiers: &[InputEventTimeFrontier],
        applied_epochs: BTreeMap<String, LogicalEpoch>,
    ) -> TypedJoinProjectCheckpoint {
        TypedJoinProjectCheckpoint {
            schema_version: 1,
            runtime_kind: TYPED_JOIN_PROJECT_RUNTIME_KIND.into(),
            key_codec: TYPED_JOIN_PROJECT_KEY_CODEC.into(),
            catalogs: self.catalogs.clone(),
            input_schemas: self.input_schemas.clone(),
            output_schema: self.output_schema.clone(),
            view_sql: self.view_sql.clone(),
            plan: self.plan.clone(),
            logical_plan: self.logical_plan.clone(),
            left_state: DeltaBatch::default(),
            right_state: DeltaBatch::default(),
            output: DeltaBatch::default(),
            logical_epoch,
            input_frontiers: input_frontiers.to_vec(),
            input_event_time_frontiers: input_event_time_frontiers.to_vec(),
            applied_epochs,
        }
    }

    fn checkpoint_data(&self) -> TypedJoinProjectCheckpoint {
        let mut checkpoint = self.checkpoint_metadata(
            self.logical_epoch,
            &self.input_frontiers,
            &self.input_event_time_frontiers,
            self.applied_epochs.clone(),
        );
        checkpoint.left_state = self.join.left_state();
        checkpoint.right_state = self.join.right_state();
        checkpoint.output = DeltaBatch::from_records(self.output.values().cloned());
        checkpoint
    }
}

impl StandingProgramRuntime for TypedJoinProjectRuntime {
    fn program_identity(&self) -> &StandingProgramIdentity {
        &self.identity
    }
    fn input_schemas(&self) -> Vec<RelationSchema> {
        self.input_schemas.clone()
    }
    fn output_schemas(&self) -> Vec<RelationSchema> {
        vec![self.output_schema.clone()]
    }
    fn logical_epoch(&self) -> LogicalEpoch {
        self.logical_epoch
    }

    fn apply_changes(
        &mut self,
        epoch: LogicalEpoch,
        key: EpochIdempotencyKey,
        inputs: Vec<RelationInputBatch>,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        self.apply(epoch, key, inputs, true)
    }

    fn apply_changes_delta_only(
        &mut self,
        epoch: LogicalEpoch,
        key: EpochIdempotencyKey,
        inputs: Vec<RelationInputBatch>,
    ) -> Result<EpochCommit, StandingProgramRuntimeError> {
        self.apply(epoch, key, inputs, false)
    }

    fn materialized_view_page(
        &self,
        view: ScopedViewId,
        page: SnapshotPageRequest,
    ) -> Result<MaterializedViewPage, StandingProgramRuntimeError> {
        if view.tenant_id != self.identity.tenant_id
            || view.program_id != self.identity.program_id
            || !self.identity.view_ids.contains(&view.view_id)
        {
            return Err(StandingProgramRuntimeError::UnknownView {
                view_id: view.view_id,
            });
        }
        if let Some(requested) = page.committed_epoch {
            if requested != self.logical_epoch {
                return Err(StandingProgramRuntimeError::UnavailableCommittedEpoch {
                    requested,
                    current: self.logical_epoch,
                });
            }
        }
        if page.max_rows == Some(0) {
            return Err(invalid_runtime_state());
        }
        let cursor = page
            .page_token
            .as_ref()
            .map(|token| {
                let (key, value, copy): (Value, Value, i64) =
                    serde_json::from_str(token).map_err(|_| invalid_runtime_state())?;
                let encoded = encode_kv_ordered(&key, &value);
                let row = self
                    .output
                    .get(&encoded)
                    .ok_or_else(invalid_runtime_state)?;
                if copy < 0 || copy >= row.weight {
                    return Err(invalid_runtime_state());
                }
                Ok((encoded, copy))
            })
            .transpose()?;
        let limit = page.max_rows.unwrap_or(usize::MAX);
        let mut rows = Vec::new();
        let mut last = None;
        let mut has_next = false;
        'page: for (encoded, row) in &self.output {
            let start = match &cursor {
                Some((key, _)) if encoded < key => continue,
                Some((key, copy)) if encoded == key => copy + 1,
                _ => 0,
            };
            for copy in start..row.weight {
                if rows.len() == limit {
                    has_next = true;
                    break 'page;
                }
                let mut unit = row.clone();
                unit.weight = 1;
                rows.push(unit);
                last = Some((row.key.as_json(), row.value.as_json(), copy));
            }
        }
        let next_page_token = if has_next {
            Some(
                serde_json::to_string(&last.ok_or_else(invalid_runtime_state)?)
                    .map_err(|_| invalid_runtime_state())?,
            )
        } else {
            None
        };
        Ok(MaterializedViewPage {
            view,
            logical_epoch: self.logical_epoch,
            schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
            batches: vec![self.snapshot_batch(&rows)?],
            next_page_token,
        })
    }

    fn checkpoint(&self) -> Result<RuntimeCheckpoint, StandingProgramRuntimeError> {
        let payload = self.limits.checkpoint_arrow(&self.checkpoint_data())?;
        Ok(RuntimeCheckpoint {
            identity: self.identity.clone(),
            logical_epoch: self.logical_epoch,
            input_frontiers: self.input_frontiers.clone(),
            input_event_time_frontiers: self.input_event_time_frontiers.clone(),
            output_frontiers: self
                .identity
                .view_ids
                .iter()
                .map(|view_id| ViewFrontier {
                    view_id: view_id.clone(),
                    committed_epoch: self.logical_epoch,
                })
                .collect(),
            checkpoint_codec_identity: self.identity.checkpoint_codec_identity.clone(),
            state_root: DurableStateRoot {
                object_key: format!(
                    "v1/state/materialized-view-runtime/{}/checkpoint",
                    self.identity.program_id
                ),
                content_hash: stable_bytes_hash(payload.as_bytes()),
            },
            state_payload: Some(RuntimeCheckpointStatePayload {
                codec_identity: self.identity.checkpoint_codec_identity.clone(),
                payload,
            }),
            output_manifest_refs: Vec::new(),
            owner_epoch: None,
            input_coverage: None,
            causal_cut: None,
        })
    }

    fn restore(checkpoint: RuntimeCheckpoint) -> Result<Self, StandingProgramRuntimeError> {
        Self::restore_with_limits(checkpoint, RuntimeResourceLimits::default())
    }
}

impl TypedJoinProjectRuntime {
    pub fn restore_with_limits(
        checkpoint: RuntimeCheckpoint,
        limits: RuntimeResourceLimits,
    ) -> Result<Self, StandingProgramRuntimeError> {
        limits.validate()?;
        validate_nonconstant_checkpoint_identity(&checkpoint)?;
        let state = checkpoint
            .state_payload
            .as_ref()
            .ok_or_else(invalid_checkpoint)?;
        limits.validate_checkpoint(&state.payload)?;
        if state.codec_identity != checkpoint.checkpoint_codec_identity
            || stable_bytes_hash(state.payload.as_bytes()) != checkpoint.state_root.content_hash
        {
            return Err(invalid_checkpoint());
        }
        let payload: TypedJoinProjectCheckpoint =
            velorix_core::arrow_state::from_state(&state.payload)
                .map_err(|_| invalid_checkpoint())?;
        if payload.schema_version != 1
            || payload.runtime_kind != TYPED_JOIN_PROJECT_RUNTIME_KIND
            || payload.key_codec != TYPED_JOIN_PROJECT_KEY_CODEC
            || payload.logical_epoch != checkpoint.logical_epoch
            || payload.input_frontiers != checkpoint.input_frontiers
            || payload.input_event_time_frontiers != checkpoint.input_event_time_frontiers
        {
            return Err(invalid_checkpoint());
        }
        validate_checkpoint_frontiers_for_schemas(&checkpoint, &payload.input_schemas)?;
        validate_input_event_time_frontiers_for_catalogs(&checkpoint, &payload.catalogs)?;
        let mut runtime = Self::new_with_logical_plan_and_limits(
            checkpoint.identity,
            payload.catalogs,
            payload.input_schemas,
            payload.output_schema,
            payload.view_sql,
            payload.plan,
            payload.logical_plan,
            limits,
        )?;
        for (side, state) in [
            (
                SupportedAggregateInputRelationSide::Left,
                &payload.left_state,
            ),
            (
                SupportedAggregateInputRelationSide::Right,
                &payload.right_state,
            ),
        ] {
            runtime.validate_retained_side(side, state)?;
        }
        // Rebuild only at restore, and reject a checkpoint whose materialized bag disagrees with its sides.
        let prepared = runtime
            .join
            .prepare_epoch(
                payload.logical_epoch,
                &[
                    (JoinInputSide::Left, &payload.left_state),
                    (JoinInputSide::Right, &payload.right_state),
                ],
            )
            .map_err(|_| invalid_checkpoint())?;
        let expected = runtime.project(&prepared_join_output_for_plan(
            &runtime.join,
            &prepared,
            runtime.plan.join_kind,
        )?)?;
        let rows = payload
            .output
            .net_rows()
            .map_err(|_| invalid_checkpoint())?;
        if rows.iter().any(|row| row.weight <= 0)
            || rows != expected.net_rows().map_err(|_| invalid_checkpoint())?
        {
            return Err(invalid_checkpoint());
        }
        let left_cost =
            checkpoint_rows_cost(payload.left_state.records()).map_err(|_| invalid_checkpoint())?;
        let right_cost = checkpoint_rows_cost(payload.right_state.records())
            .map_err(|_| invalid_checkpoint())?;
        let output_cost = checkpoint_rows_cost(&rows).map_err(|_| invalid_checkpoint())?;
        let restored_row_cost = left_cost
            .checked_add(right_cost)
            .and_then(|cost| cost.checked_add(output_cost))
            .ok_or_else(invalid_checkpoint)?;
        let units = rows
            .iter()
            .map(|row| {
                let mut row = row.clone();
                row.weight = 1;
                row
            })
            .collect::<Vec<_>>();
        runtime.snapshot_batch(&units)?;
        runtime
            .join
            .commit_prepared_epoch(prepared)
            .map_err(|_| invalid_checkpoint())?;
        runtime.output = rows
            .into_iter()
            .map(|row| {
                (
                    encode_kv_ordered(row.key.as_json(), row.value.as_json()),
                    row,
                )
            })
            .collect();
        for (key, epoch) in &payload.applied_epochs {
            EpochIdempotencyKey::new(key.clone()).map_err(|_| invalid_checkpoint())?;
            if *epoch == 0 || *epoch > payload.logical_epoch {
                return Err(invalid_checkpoint());
            }
        }
        runtime.applied_epochs = payload.applied_epochs;
        retain_recent_applied_epochs(&mut runtime.applied_epochs);
        runtime.logical_epoch = payload.logical_epoch;
        runtime.input_frontiers = payload.input_frontiers;
        runtime.input_event_time_frontiers = payload.input_event_time_frontiers;
        runtime.checkpoint_row_cost = restored_row_cost;
        let metadata = runtime.checkpoint_metadata(
            runtime.logical_epoch,
            &runtime.input_frontiers,
            &runtime.input_event_time_frontiers,
            runtime.applied_epochs.clone(),
        );
        let metadata_cost = runtime
            .limits
            .measure_checkpoint_value(&metadata)
            .map_err(|_| invalid_checkpoint())?;
        runtime
            .limits
            .validate_checkpoint_size(
                metadata_cost
                    .checked_add(restored_row_cost)
                    .ok_or_else(invalid_checkpoint)?,
            )
            .map_err(|_| invalid_checkpoint())?;
        Ok(runtime)
    }
}

impl TypedJoinProjectRuntime {
    fn validate_retained_side(
        &self,
        side: SupportedAggregateInputRelationSide,
        state: &DeltaBatch,
    ) -> Result<(), StandingProgramRuntimeError> {
        let catalog = self.catalog(side)?;
        let keys = self
            .plan
            .key_pairs
            .iter()
            .map(|pair| {
                if side == SupportedAggregateInputRelationSide::Left {
                    &pair.left_column_id
                } else {
                    &pair.right_column_id
                }
            })
            .collect::<Vec<_>>();
        let mut schema =
            catalog_input_relation_schema(catalog).map_err(|_| invalid_checkpoint())?;
        schema
            .columns
            .retain(|column| column.name != catalog.relation_schema.weight_column_id);
        let first = catalog_column(catalog, keys[0])?;
        let index = schema
            .columns
            .iter()
            .position(|column| column.name == first.name)
            .ok_or_else(invalid_checkpoint)?;
        schema.columns.swap(0, index);
        let rows = state.net_rows().map_err(|_| invalid_checkpoint())?;
        let mut units = Vec::new();
        for row in rows {
            if row.weight <= 0 {
                return Err(invalid_checkpoint());
            }
            let values = row
                .value
                .as_json()
                .as_object()
                .ok_or_else(invalid_checkpoint)?;
            if values.len() != schema.columns.len() {
                return Err(invalid_checkpoint());
            }
            let key = keys
                .iter()
                .map(|id| {
                    let atom = values.get(*id).cloned().ok_or_else(invalid_checkpoint)?;
                    if atom.is_null() && !catalog_column(catalog, id)?.nullable {
                        return Err(invalid_checkpoint());
                    }
                    if matches!(
                        catalog_column(catalog, id)?.physical_arrow_type,
                        ArrowPhysicalTypeV1::Float32 | ArrowPhysicalTypeV1::Float64
                    ) && atom.as_f64() == Some(0.0)
                    {
                        Ok(serde_json::json!(0.0))
                    } else {
                        Ok(atom)
                    }
                })
                .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?;
            if row.key.as_json() != &typed_join_equality_key(key, side, &self.plan.nulls_equal) {
                return Err(invalid_checkpoint());
            }
            let renamed = catalog
                .relation_schema
                .columns
                .iter()
                .filter(|column| column.column_id != catalog.relation_schema.weight_column_id)
                .map(|column| {
                    Ok((
                        column.name.clone(),
                        values
                            .get(&column.column_id)
                            .cloned()
                            .ok_or_else(invalid_checkpoint)?,
                    ))
                })
                .collect::<Result<Map<_, _>, StandingProgramRuntimeError>>()?;
            units.push(DeltaRecord::new(
                DeltaKey::from_json(Value::Object(renamed)),
                DeltaValue::from_json(Value::Null),
                1,
            ));
        }
        schema.primary_key.clear();
        output::materialized_bag_delta_page_batch(
            &schema,
            &DeltaBatch::from_records(units),
            self.logical_epoch,
            SnapshotPageRequest::default(),
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod dictionary_input_tests {
    use super::*;
    use arrow::{
        array::{ArrayRef, DictionaryArray, LargeStringArray, PrimitiveArray},
        datatypes::{
            Int16Type, Int32Type, Int64Type, Int8Type, UInt16Type, UInt32Type, UInt64Type,
            UInt8Type,
        },
    };
    use std::sync::Arc;
    use velorix_core::relation::{DictionaryKeyTypeV1, VelorixLogicalTypeV1};

    fn column(key_type: DictionaryKeyTypeV1) -> RelationColumnV1 {
        RelationColumnV1 {
            column_id: "label".into(),
            name: "label".into(),
            ordinal: 0,
            logical_type: VelorixLogicalTypeV1::Utf8,
            physical_arrow_type: ArrowPhysicalTypeV1::DictionaryUtf8 {
                key_type,
                ordered: false,
            },
            nullable: true,
            semantic_role: RelationSemanticRoleV1::Value,
        }
    }

    macro_rules! batch {
        ($key:ty, $values:expr) => {{
            let keys = PrimitiveArray::<$key>::from(vec![Some(2), Some(0), None, Some(1), Some(2)]);
            let dictionary = DictionaryArray::try_new(keys, Arc::new($values)).unwrap();
            let array: ArrayRef = Arc::new(dictionary);
            RecordBatch::try_from_iter([("label", array)]).unwrap()
        }};
    }

    #[test]
    fn typed_input_resolves_signed_and_unsigned_dictionary_keys_and_both_kinds_of_null() {
        let values = StringArray::from(vec![Some("b"), None, Some("a")]);
        for (key_type, batch) in [
            (DictionaryKeyTypeV1::Int8, batch!(Int8Type, values.clone())),
            (
                DictionaryKeyTypeV1::Int16,
                batch!(Int16Type, values.clone()),
            ),
            (
                DictionaryKeyTypeV1::Int32,
                batch!(Int32Type, values.clone()),
            ),
            (
                DictionaryKeyTypeV1::Int64,
                batch!(Int64Type, values.clone()),
            ),
            (
                DictionaryKeyTypeV1::UInt8,
                batch!(UInt8Type, values.clone()),
            ),
            (
                DictionaryKeyTypeV1::UInt16,
                batch!(UInt16Type, values.clone()),
            ),
            (
                DictionaryKeyTypeV1::UInt32,
                batch!(UInt32Type, values.clone()),
            ),
            (DictionaryKeyTypeV1::UInt64, batch!(UInt64Type, values)),
        ] {
            let mut column = column(key_type);
            let rows = (0..batch.num_rows())
                .map(|row| typed_join_arrow_value(&batch, &column, row).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                Value::Array(rows),
                serde_json::json!(["a", "b", null, null, "a"])
            );
            column.nullable = false;
            for row in [2, 3] {
                assert!(typed_join_arrow_value(&batch, &column, row).is_err());
            }
        }
    }

    #[test]
    fn typed_input_preserves_the_high_bit_of_unsigned_dictionary_keys() {
        let mut values = vec!["low"; 256];
        values[255] = "high";
        let keys = PrimitiveArray::<UInt8Type>::from(vec![u8::MAX]);
        let values = Arc::new(StringArray::from(values));
        let dictionary = DictionaryArray::try_new(keys, values).unwrap();
        let array: ArrayRef = Arc::new(dictionary);
        let batch = RecordBatch::try_from_iter([("label", array)]).unwrap();
        assert_eq!(
            typed_join_arrow_value(&batch, &column(DictionaryKeyTypeV1::UInt8), 0).unwrap(),
            Value::String("high".into())
        );
    }

    #[test]
    fn typed_input_rejects_dictionary_layout_mismatches_even_for_null_keys() {
        let values = StringArray::from(vec!["a", "b", "c"]);
        for (key_type, batch) in [
            (DictionaryKeyTypeV1::Int8, batch!(UInt8Type, values.clone())),
            (
                DictionaryKeyTypeV1::Int16,
                batch!(UInt16Type, values.clone()),
            ),
            (
                DictionaryKeyTypeV1::Int32,
                batch!(UInt32Type, values.clone()),
            ),
            (
                DictionaryKeyTypeV1::Int64,
                batch!(UInt64Type, values.clone()),
            ),
            (DictionaryKeyTypeV1::UInt8, batch!(Int8Type, values.clone())),
            (
                DictionaryKeyTypeV1::UInt16,
                batch!(Int16Type, values.clone()),
            ),
            (
                DictionaryKeyTypeV1::UInt32,
                batch!(Int32Type, values.clone()),
            ),
            (
                DictionaryKeyTypeV1::UInt64,
                batch!(Int64Type, values.clone()),
            ),
            (
                DictionaryKeyTypeV1::UInt32,
                batch!(UInt16Type, values.clone()),
            ),
            (DictionaryKeyTypeV1::Int32, batch!(Int16Type, values)),
            (
                DictionaryKeyTypeV1::Int32,
                batch!(Int32Type, LargeStringArray::from(vec!["a", "b", "c"])),
            ),
        ] {
            let column = column(key_type);
            for row in [0, 2] {
                assert!(typed_join_arrow_value(&batch, &column, row).is_err());
            }
        }
    }
}

// Dictionary indices are batch-local. Group keys, DISTINCT and retained rows
// must use the referenced text, including NULLs in the dictionary itself.
fn dictionary_utf8_value<K: arrow::array::types::ArrowDictionaryKeyType>(
    array: &dyn Array,
    row: usize,
) -> Result<Option<&str>, StandingProgramRuntimeError> {
    let dictionary = array
        .as_any()
        .downcast_ref::<arrow::array::DictionaryArray<K>>()
        .ok_or_else(invalid_runtime_state)?;
    let values = dictionary
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(invalid_runtime_state)?;
    let Some(key) = dictionary.key(row) else {
        return Ok(None);
    };
    if key >= values.len() {
        return Err(invalid_runtime_state());
    }
    Ok((!values.is_null(key)).then(|| values.value(key)))
}

pub(super) fn typed_join_arrow_value(
    batch: &RecordBatch,
    column: &RelationColumnV1,
    row: usize,
) -> Result<Value, StandingProgramRuntimeError> {
    let array = batch
        .column_by_name(&column.name)
        .ok_or_else(invalid_runtime_state)?;
    if let ArrowPhysicalTypeV1::DictionaryUtf8 { key_type, .. } = &column.physical_arrow_type {
        use arrow::datatypes::{
            Int16Type, Int32Type, Int64Type, Int8Type, UInt16Type, UInt32Type, UInt64Type,
            UInt8Type,
        };
        use velorix_core::relation::DictionaryKeyTypeV1;

        let text = match key_type {
            DictionaryKeyTypeV1::Int8 => dictionary_utf8_value::<Int8Type>(array.as_ref(), row),
            DictionaryKeyTypeV1::Int16 => dictionary_utf8_value::<Int16Type>(array.as_ref(), row),
            DictionaryKeyTypeV1::Int32 => dictionary_utf8_value::<Int32Type>(array.as_ref(), row),
            DictionaryKeyTypeV1::Int64 => dictionary_utf8_value::<Int64Type>(array.as_ref(), row),
            DictionaryKeyTypeV1::UInt8 => dictionary_utf8_value::<UInt8Type>(array.as_ref(), row),
            DictionaryKeyTypeV1::UInt16 => dictionary_utf8_value::<UInt16Type>(array.as_ref(), row),
            DictionaryKeyTypeV1::UInt32 => dictionary_utf8_value::<UInt32Type>(array.as_ref(), row),
            DictionaryKeyTypeV1::UInt64 => dictionary_utf8_value::<UInt64Type>(array.as_ref(), row),
        }?;
        return match text {
            Some(text) => Ok(Value::String(text.to_owned())),
            None if column.nullable => Ok(Value::Null),
            None => Err(invalid_runtime_state()),
        };
    }
    if array.is_null(row) {
        return if column.nullable {
            Ok(Value::Null)
        } else {
            Err(invalid_runtime_state())
        };
    }
    macro_rules! primitive {
        ($ty:ty) => {
            array
                .as_any()
                .downcast_ref::<$ty>()
                .ok_or_else(invalid_runtime_state)?
                .value(row)
        };
    }
    Ok(match column.physical_arrow_type {
        ArrowPhysicalTypeV1::Boolean => serde_json::json!(primitive!(BooleanArray)),
        ArrowPhysicalTypeV1::Utf8View => {
            serde_json::json!(primitive!(arrow::array::StringViewArray))
        }
        ArrowPhysicalTypeV1::LargeUtf8 => {
            serde_json::json!(primitive!(arrow::array::LargeStringArray))
        }
        ArrowPhysicalTypeV1::Utf8 | ArrowPhysicalTypeV1::JsonUtf8 => {
            serde_json::json!(primitive!(StringArray))
        }
        ArrowPhysicalTypeV1::Int64 => serde_json::json!(primitive!(Int64Array)),
        ArrowPhysicalTypeV1::Int8 => serde_json::json!(primitive!(arrow::array::Int8Array)),
        ArrowPhysicalTypeV1::Int16 => serde_json::json!(primitive!(arrow::array::Int16Array)),
        ArrowPhysicalTypeV1::Int32 => serde_json::json!(primitive!(arrow::array::Int32Array)),
        ArrowPhysicalTypeV1::UInt8 => serde_json::json!(primitive!(arrow::array::UInt8Array)),
        ArrowPhysicalTypeV1::UInt16 => serde_json::json!(primitive!(arrow::array::UInt16Array)),
        ArrowPhysicalTypeV1::UInt32 => serde_json::json!(primitive!(arrow::array::UInt32Array)),
        ArrowPhysicalTypeV1::UInt64 => serde_json::json!(primitive!(arrow::array::UInt64Array)),
        ArrowPhysicalTypeV1::Float32 => {
            let value = primitive!(arrow::array::Float32Array);
            if !value.is_finite() {
                return Err(invalid_runtime_state());
            }
            serde_json::json!(f64::from(value))
        }
        ArrowPhysicalTypeV1::Float64 => {
            let value = primitive!(arrow::array::Float64Array);
            if !value.is_finite() {
                return Err(invalid_runtime_state());
            }
            serde_json::json!(value)
        }
        ArrowPhysicalTypeV1::Date32 => serde_json::json!(primitive!(Date32Array)),
        ArrowPhysicalTypeV1::TimestampNanosecond { .. } => {
            serde_json::json!(primitive!(TimestampNanosecondArray))
        }
        ArrowPhysicalTypeV1::Decimal128 { .. } => Value::String(
            arrow::util::display::array_value_to_string(array.as_ref(), row)
                .map_err(|_| invalid_runtime_state())?,
        ),
        _ => return Err(invalid_runtime_state()),
    })
}
