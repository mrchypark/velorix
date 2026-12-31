use serde_json::json;
use velorix_core::{
    operator_contract::{
        AcceptedChangelogV1, ChangelogModeV1, NullabilityV1, StateBoundednessV1,
        UniquenessGuaranteeV1,
    },
    relation::{
        ArrowPhysicalTypeV1, DataFusionRegistrationModeV1, DataFusionRegistrationV1,
        IncrementalAdapterBindingV1, IncrementalRelationBindingV1, RelationColumnV1,
        RelationOperationV1, RelationSemanticRoleV1, SchemaFingerprintV1, VelorixLogicalTypeV1,
        VelorixRelationCatalogV1, VelorixRelationSchemaV1, VelorixRelationSourceV1,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
        CATALOG_SINGLE_KEY_SUM_COUNT_INCREMENTAL_ADAPTER_ID, RELATION_SCHEMA_VERSION_V1,
    },
    view_contract::{ColumnSchema, RelationSchema, SqlDataType},
    view_plan::{
        infer_single_key_sum_count_output_schema, logical_view_plan_hash,
        lower_join_chain_to_binary_dag, lower_published_single_key_sum_count_sql,
        lower_supported_filter_project_sql_to_logical_plan,
        lower_supported_join_view_sql_to_logical_plan,
        lower_supported_latest_by_key_sql_to_logical_plan,
        lower_supported_scalar_aggregate_filter_sql_to_logical_plan,
        lower_supported_sql_to_logical_plan,
        lower_supported_three_input_inner_join_count_sql_to_logical_plan_with_policy,
        lower_supported_tumbling_window_sql_to_logical_plan,
        lower_supported_view_sql_to_logical_plan, supported_join_view_plan_key_pairs,
        validate_logical_view_plan, validate_supported_analytic_row_number_sql,
        validate_supported_filter_project_sql, validate_supported_interval_join_sql,
        validate_supported_join_view_sql, validate_supported_latest_by_key_sql,
        validate_supported_recursive_cte_sql, validate_supported_scalar_aggregate_filter_sql,
        validate_supported_temporal_join_sql, validate_supported_tumbling_window_sql,
        validate_supported_view_sql, AggregateOutputPredicateExpr, BuiltinScalarFunctionV1,
        JoinPredicateExpr, LogicalPlanAggregateFunctionV1, LogicalPlanBinaryJoinStepV1,
        LogicalPlanColumnRef, LogicalPlanCompositeJoinEqualityV1, LogicalPlanJoinKeyPairV1,
        LogicalPlanLatestByKeyFunctionV1, LogicalPlanStateKindV1, PlannerRelationInput,
        PredicateOp, RowPredicateExpr, RuntimeScalarTypeV1, ScalarLiteralV1,
        SupportedAggregateInputRelationSide, SupportedAggregateOutputIdentity,
        SupportedAnalyticWindowFunction, SupportedCompositeJoinEqualityV1,
        SupportedEventTimeWindowKind, SupportedJoinKeyDomainV1, SupportedJoinKeyPairV1,
        SupportedJoinKind, SupportedProjectionExpr, SupportedSemiAntiJoinKindV1, TypedExprKindV1,
        TypedExprNodeV1, TypedExprProgramV1, VelorixLogicalViewExecutionV1,
        VelorixLogicalViewPlanNodeV1, VelorixLogicalViewPlanV1, ViewPlanError,
        COMPOSITE_PK_POSITIONAL_JSON_ARRAY_JOIN_KEY_CODEC_V1, INCREMENTAL_BAG_SEMANTICS_VERSION_V1,
        INCREMENTAL_KEY_SEMANTICS_VERSION_V1, LEFT_JOIN_INPUT_INSTANCE_ID_V1,
        LOGICAL_VIEW_PLAN_HASH_PREFIX, LOGICAL_VIEW_PLAN_VERSION_V1, LOGICAL_VIEW_PLAN_VERSION_V2,
        NON_PRIMARY_NON_NULL_SCALAR_JOIN_KEY_CODEC_V1, RIGHT_JOIN_INPUT_INSTANCE_ID_V1,
        SELF_JOIN_ATOMIC_FANOUT_PROTOCOL_V1, THREE_INPUT_LEGACY_SQL_ENCOUNTER_JOIN_ORDER_V1,
        THREE_INPUT_ROOT_FIXED_RIGHT_RELATION_ID_JOIN_ORDER_V1,
    },
};

#[test]
fn single_catalog_dispatch_preserves_candidate_diagnostics() {
    let mut catalog = scores_catalog();
    catalog.incremental_adapter.adapter_id = CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into();
    catalog.relation_schema.primary_key_column_ids.clear();
    catalog.relation_schema.columns[0].semantic_role = RelationSemanticRoleV1::Metadata;
    refresh_catalog_fingerprint(&mut catalog);
    let output = scores_projection_output_schema();
    // These use an explicit test schema, not the original corpus execution schema.
    for sql in [
        "select distinct -score as col2 from scores group by score",
        "select * from scores where score < '5'",
        "select sum(2+1), sum(3) from scores",
        "select score, count() as cnt from scores group by score having count() > 1",
    ] {
        let aggregate =
            lower_supported_view_sql_to_logical_plan(sql, &catalog, &output).unwrap_err();
        let filter = validate_supported_filter_project_sql(sql, &catalog).unwrap_err();
        let (
            ViewPlanError::UnsupportedShape { reason: aggregate },
            ViewPlanError::UnsupportedShape { reason: filter },
        ) = (aggregate, filter)
        else {
            panic!("expected unsupported candidates for {sql}");
        };
        let error =
            lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output)
                .unwrap_err();
        let ViewPlanError::UnsupportedShape { reason } = error else {
            panic!("expected unsupported dispatch for {sql}");
        };
        assert!(
            reason.contains(&format!("aggregate: {aggregate}")),
            "{sql}: {reason}"
        );
        assert!(
            reason.contains(&format!("filter_project: {filter}")),
            "{sql}: {reason}"
        );
        for name in [
            "join: ",
            "latest_by_key: ",
            "tumbling_window: ",
            "analytic_row_number: ",
            "analytic_window_frame: ",
            "typed_map: ",
        ] {
            assert!(reason.contains(name), "{sql}: {reason}");
        }
    }
}

#[test]
fn single_catalog_dispatch_preserves_success_and_error_paths() {
    let catalog = scores_catalog();
    let output = scores_projection_output_schema();
    let sql = "select user_id, score from scores where score > 0";
    let direct =
        lower_supported_filter_project_sql_to_logical_plan(sql, &catalog, &output).unwrap();
    let generic =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output).unwrap();
    assert_eq!(
        logical_view_plan_hash(&generic).unwrap(),
        logical_view_plan_hash(&direct).unwrap()
    );

    let sql = "select distinct score from scores where score > 0";
    let output = scores_distinct_score_output_schema();
    let direct =
        lower_supported_filter_project_sql_to_logical_plan(sql, &catalog, &output).unwrap();
    let generic =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output).unwrap();
    assert_eq!(
        logical_view_plan_hash(&generic).unwrap(),
        logical_view_plan_hash(&direct).unwrap()
    );

    assert!(matches!(
        lower_supported_sql_to_logical_plan("select (", std::slice::from_ref(&catalog), &output),
        Err(ViewPlanError::Parse(_))
    ));
    let mut invalid_catalog = catalog.clone();
    invalid_catalog.schema_version = 0;
    assert!(matches!(
        lower_supported_sql_to_logical_plan(
            "select user_id, score from scores",
            &[invalid_catalog],
            &output
        ),
        Err(ViewPlanError::Relation(_))
    ));

    let sql = "select user_id, score from scores where score > 0";
    let mut bag_output = scores_projection_output_schema();
    bag_output.primary_key.clear();
    assert!(validate_supported_filter_project_sql(sql, &catalog).is_ok());
    assert!(matches!(
        lower_supported_filter_project_sql_to_logical_plan(sql, &catalog, &bag_output),
        Err(ViewPlanError::UnsupportedShape { .. })
    ));
    let generic =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &bag_output)
            .unwrap();
    let VelorixLogicalViewExecutionV1::TypedMap { plan } = &generic.execution else {
        panic!("keyless output must use the typed-map runtime");
    };
    assert_eq!(plan.output_columns, bag_output.columns);
    assert_eq!(generic.output_relation.relation_id, bag_output.relation_id);
    validate_logical_view_plan(&generic).unwrap();
}

#[test]
fn keyless_count_star_needs_no_numeric_payload_and_sum_has_singleton_identity() {
    let mut catalog = scores_with_category_catalog();
    catalog.relation_schema.primary_key_column_ids.clear();
    catalog
        .relation_schema
        .columns
        .retain(|column| column.column_id != "score");
    for (ordinal, column) in catalog.relation_schema.columns.iter_mut().enumerate() {
        column.ordinal = ordinal as u32;
        if column.column_id == "user_id" {
            column.column_id = "observed_day".into();
            column.name = "observed_day".into();
            column.logical_type = VelorixLogicalTypeV1::Date;
            column.physical_arrow_type = ArrowPhysicalTypeV1::Date32;
            column.nullable = true;
            column.semantic_role = RelationSemanticRoleV1::Metadata;
        }
    }
    refresh_catalog_fingerprint(&mut catalog);
    let count = validate_supported_view_sql(
        "select observed_day, category, count(*) as occurrences from scores group by observed_day, category",
        &catalog,
    )
    .unwrap();
    assert_eq!(count.sum_value_column_id, "observed_day");
    assert!(count.aggregate_outputs[0].input_column_id.is_none());
    assert!(matches!(
        count.aggregate_output_identity,
        Some(SupportedAggregateOutputIdentity::GroupKey { .. })
    ));
    for (logical_type, physical_arrow_type) in [
        (VelorixLogicalTypeV1::Utf8, ArrowPhysicalTypeV1::Utf8),
        (
            VelorixLogicalTypeV1::Timestamp { timezone: None },
            ArrowPhysicalTypeV1::TimestampNanosecond { timezone: None },
        ),
    ] {
        catalog.relation_schema.columns[0].logical_type = logical_type;
        catalog.relation_schema.columns[0].physical_arrow_type = physical_arrow_type;
        refresh_catalog_fingerprint(&mut catalog);
        let count = validate_supported_view_sql(
            "select observed_day, category, count(*) as occurrences from scores group by observed_day, category",
            &catalog,
        ).unwrap();
        assert_eq!(count.sum_value_column_id, "observed_day");
        assert!(count.aggregate_outputs[0].input_column_id.is_none());
    }

    let mut catalog = scores_catalog();
    catalog.incremental_adapter.adapter_id = CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into();
    catalog.relation_schema.primary_key_column_ids.clear();
    catalog.relation_schema.columns[0].semantic_role = RelationSemanticRoleV1::Metadata;
    catalog.relation_schema.columns[1].logical_type = VelorixLogicalTypeV1::Float64;
    catalog.relation_schema.columns[1].physical_arrow_type = ArrowPhysicalTypeV1::Float64;
    catalog.relation_schema.columns[1].nullable = true;
    refresh_catalog_fingerprint(&mut catalog);
    let mut output = scores_projection_output_schema();
    output.primary_key.clear();
    output.columns = vec![ColumnSchema {
        name: "total".into(),
        data_type: SqlDataType::Float64,
        nullable: true,
    }];
    let logical = lower_supported_view_sql_to_logical_plan(
        "select sum(score) as total from scores",
        &catalog,
        &output,
    )
    .unwrap();
    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } = &logical.execution else {
        panic!("expected aggregate execution");
    };
    assert_eq!(
        plan.aggregate_output_identity,
        Some(SupportedAggregateOutputIdentity::Singleton)
    );
    assert!(logical.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Aggregate { group_keys, .. } if group_keys.is_empty()
    )));
    validate_logical_view_plan(&logical).unwrap();
}

#[test]
fn keyless_global_nullable_sum_addition_uses_public_output_names() {
    let mut catalog = scores_catalog();
    catalog.incremental_adapter.adapter_id = CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into();
    catalog.relation_schema.primary_key_column_ids.clear();
    catalog.relation_schema.columns[1].column_id = "score_internal".into();
    catalog.relation_schema.columns[1].nullable = true;
    refresh_catalog_fingerprint(&mut catalog);
    let mut output = scores_projection_output_schema();
    output.primary_key.clear();
    output.columns = vec![ColumnSchema {
        name: "total".into(),
        data_type: SqlDataType::Int64,
        nullable: true,
    }];
    let sql = "select sum(score + 1) as total from scores";
    let plan = lower_supported_view_sql_to_logical_plan(sql, &catalog, &output).unwrap();
    assert!(
        matches!(&plan.execution, VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } if plan.aggregate_output_identity == Some(SupportedAggregateOutputIdentity::Singleton) && plan.aggregate_outputs[0].input_expression.is_some())
    );
    let mut keyed_output = output.clone();
    keyed_output.primary_key = vec!["total".into()];
    assert!(lower_supported_view_sql_to_logical_plan(sql, &catalog, &keyed_output).is_err());
    for (sql, name, expression) in [
        ("select sum(score + 1) from scores", "sum", true),
        ("select sum(score + 1) as total from scores", "total", true),
        ("select sum(score) from scores", "sum", false),
    ] {
        let supported = validate_supported_view_sql(sql, &catalog)
            .unwrap_or_else(|error| panic!("aggregate admission failed for {sql:?}: {error}"));
        assert_eq!(
            supported.aggregate_outputs[0].input_column_id.as_deref(),
            Some("score_internal")
        );
        assert_eq!(
            supported.aggregate_outputs[0].input_expression.is_some(),
            expression
        );
        let columns = velorix_core::view_plan::supported_singleton_aggregate_output_columns(
            &supported, &catalog,
        )
        .unwrap_or_else(|error| panic!("public aggregate schema failed for {sql:?}: {error}"));
        assert_eq!(
            columns,
            vec![ColumnSchema {
                name: name.into(),
                data_type: SqlDataType::Int64,
                nullable: true
            }]
        );
        let mut inferred = output.clone();
        inferred.columns = columns;
        let aggregate = lower_supported_view_sql_to_logical_plan(sql, &catalog, &inferred)
            .unwrap_or_else(|error| panic!("aggregate lowering failed for {sql:?}: {error}"));
        assert!(aggregate.nodes.iter().any(|node| matches!(
            node,
            VelorixLogicalViewPlanNodeV1::Aggregate { accumulators, .. }
                if accumulators.iter().any(|accumulator| accumulator.input.as_ref()
                    .is_some_and(|input| input.column_id == "score_internal"))
        )));
        let generic = lower_supported_sql_to_logical_plan(
            sql, std::slice::from_ref(&catalog), &inferred,
        ).unwrap_or_else(|error| panic!("generic lowering failed after aggregate admission/schema/lowering succeeded for {sql:?}: {error}"));
        assert_eq!(generic.output_relation, aggregate.output_relation);
    }
    assert!(
        validate_supported_view_sql("select sum(2 + 1) as total from scores", &catalog).is_err()
    );
    assert!(validate_supported_view_sql("select sum(score - 1) from scores", &catalog).is_err());
}

#[test]
fn global_multi_aggregate_admission_and_schema() {
    let mut catalog = scores_with_adjustment_catalog();
    catalog.incremental_adapter.adapter_id = CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into();
    catalog.relation_schema.columns[2].logical_type = VelorixLogicalTypeV1::Float64;
    catalog.relation_schema.columns[2].physical_arrow_type = ArrowPhysicalTypeV1::Float64;
    catalog.relation_schema.columns[1].nullable = true;
    refresh_catalog_fingerprint(&mut catalog);
    let sql = "select sum(score) as total, count(*) as samples, avg(user_id_adjustment) as mean from scores";
    let plan = validate_supported_view_sql(sql, &catalog).unwrap();
    let columns =
        velorix_core::view_plan::supported_singleton_aggregate_output_columns(&plan, &catalog)
            .unwrap();
    assert_eq!(
        columns
            .iter()
            .map(|c| (&c.data_type, c.nullable))
            .collect::<Vec<_>>(),
        vec![
            (&SqlDataType::Int64, true),
            (&SqlDataType::Int64, false),
            (&SqlDataType::Float64, true)
        ]
    );
    let mut output = scores_projection_output_schema();
    output.primary_key.clear();
    output.columns = columns;
    lower_supported_view_sql_to_logical_plan(sql, &catalog, &output).unwrap();
    let with_expression = validate_supported_view_sql(
        "select sum(score) as total, sum(score + 1) as n from scores",
        &catalog,
    )
    .unwrap();
    assert_eq!(with_expression.aggregate_outputs.len(), 2);
    assert!(with_expression.aggregate_outputs[0]
        .input_expression
        .is_none());
    assert!(with_expression.aggregate_outputs[1]
        .input_expression
        .is_some());
    for invalid in [
        "select sum(score) as total, count(score) as n from scores",
        "select sum(score) as total, sum(score - 1) as n from scores",
        "select sum(score) as total, count(*) filter (where score > 0) as n from scores",
        "select sum(score) as total, count(*) as n from scores having count(*) > 0",
        "select sum(score) as total, min(user_id) as n from scores",
    ] {
        assert!(
            validate_supported_view_sql(invalid, &catalog).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn singleton_value_aggregate_schema_is_nullable_even_for_nonnull_input() {
    let mut catalog = scores_catalog();
    catalog.incremental_adapter.adapter_id = CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into();
    catalog.relation_schema.primary_key_column_ids.clear();
    catalog.relation_schema.columns[0].semantic_role = RelationSemanticRoleV1::Metadata;
    refresh_catalog_fingerprint(&mut catalog);
    for function in ["sum", "min", "max", "avg"] {
        let sql = format!("select {function}(score) as result from scores");
        let plan = validate_supported_view_sql(&sql, &catalog).unwrap();
        let columns =
            velorix_core::view_plan::supported_singleton_aggregate_output_columns(&plan, &catalog)
                .unwrap();
        assert!(columns[0].nullable);
        assert_eq!(
            columns[0].data_type,
            if function == "avg" {
                SqlDataType::Float64
            } else {
                SqlDataType::Int64
            }
        );
        let mut output = scores_projection_output_schema();
        output.primary_key.clear();
        output.columns = columns;
        lower_supported_view_sql_to_logical_plan(&sql, &catalog, &output).unwrap();
        output.columns[0].nullable = false;
        assert!(lower_supported_view_sql_to_logical_plan(&sql, &catalog, &output).is_err());
        output.columns[0].nullable = true;
        output.primary_key = vec!["result".into()];
        assert!(lower_supported_view_sql_to_logical_plan(&sql, &catalog, &output).is_err());
    }
}

#[test]
fn keyless_aggregate_uses_nullable_compound_groups_and_mixed_values() {
    let mut catalog = scores_with_adjustment_catalog();
    catalog.incremental_adapter.adapter_id = CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into();
    catalog.relation_schema.primary_key_column_ids.clear();
    let entity = &mut catalog.relation_schema.columns[0];
    entity.column_id = "entity".into();
    entity.name = "entity".into();
    entity.nullable = true;
    entity.semantic_role = RelationSemanticRoleV1::Metadata;
    let metric = &mut catalog.relation_schema.columns[1];
    metric.physical_arrow_type = ArrowPhysicalTypeV1::Float64;
    metric.logical_type = VelorixLogicalTypeV1::Float64;
    metric.nullable = true;
    let day = &mut catalog.relation_schema.columns[2];
    day.column_id = "observed_day".into();
    day.name = "observed_day".into();
    day.physical_arrow_type = ArrowPhysicalTypeV1::Date32;
    day.logical_type = VelorixLogicalTypeV1::Date;
    day.nullable = true;
    day.semantic_role = RelationSemanticRoleV1::Metadata;
    let ordinal = catalog.relation_schema.columns.len() as u32;
    catalog.relation_schema.columns.push(RelationColumnV1 {
        column_id: "quantity".into(),
        name: "quantity".into(),
        logical_type: VelorixLogicalTypeV1::Int64,
        physical_arrow_type: ArrowPhysicalTypeV1::Int64,
        nullable: true,
        ordinal,
        semantic_role: RelationSemanticRoleV1::Value,
    });
    refresh_catalog_fingerprint(&mut catalog);
    let before = catalog.clone();
    let sql = "select observed_day, entity, avg(score) as mean, count(*) as samples, count(quantity) as measured, min(quantity) as smallest, sum(quantity) as total, approx_quantile(score, 0.5) as median from scores group by observed_day, entity";
    let plan = validate_supported_view_sql(sql, &catalog).unwrap();
    let Some(SupportedAggregateOutputIdentity::GroupKey { group_keys }) =
        &plan.aggregate_output_identity
    else {
        panic!("bag aggregation requires explicit group identity");
    };
    assert_eq!(group_keys.len(), 2);
    assert_eq!(
        group_keys[0].input_column_id.as_deref(),
        Some("observed_day")
    );
    assert_eq!(group_keys[1].input_column_id.as_deref(), Some("entity"));
    assert_eq!(plan.group_key_column_id, "observed_day");
    assert_eq!(plan.aggregate_outputs.len(), 6);
    assert_eq!(catalog, before);

    let single = validate_supported_view_sql(
        "select entity, approx_quantile(score, 0.5) as median from scores group by entity",
        &catalog,
    )
    .unwrap();
    assert!(matches!(
        single.aggregate_output_identity,
        Some(SupportedAggregateOutputIdentity::GroupKey { .. })
    ));
    assert!(validate_supported_view_sql(
        "select entity, approx_quantile(score, 1.5) as median from scores group by entity",
        &catalog,
    )
    .is_err());
}

#[test]
fn typed_join_stars_bind_only_visible_columns_and_merge_using_keys() {
    use velorix_core::view_plan::validate_supported_typed_join_project_sql;
    let inputs = [scores_catalog(), accounts_catalog()];
    let plan = |projection: &str| {
        validate_supported_typed_join_project_sql(
            &format!("SELECT {projection} FROM scores s JOIN accounts a ON s.user_id=a.account_id"),
            &inputs,
        )
    };
    let all = plan("*").unwrap();
    assert_eq!(
        all.projection
            .iter()
            .map(|p| p.output_name.as_str())
            .collect::<Vec<_>>(),
        ["user_id", "score", "account_id", "limit", "tier"]
    );
    for invalid in [
        "unknown.*",
        "scores.*",
        "s.*,s.score",
        "* EXCLUDE (score)",
        "a.*,s.score AS tier",
    ] {
        assert!(plan(invalid).is_err(), "{invalid}");
    }
    let using = validate_supported_typed_join_project_sql(
        "SELECT * FROM scores s FULL JOIN accounts a USING (user_id)",
        &[scores_catalog(), accounts_catalog_with_user_id_key()],
    )
    .unwrap();
    assert_eq!(
        using
            .projection
            .iter()
            .filter(|p| p.output_name == "user_id")
            .count(),
        1
    );
    assert_eq!(
        using.projection[0].coalesce_right_column_id.as_deref(),
        Some("user_id")
    );
}

#[test]
fn typed_join_projection_requires_bag_schema_and_outer_nullability() {
    use velorix_core::view_plan::lower_supported_typed_join_project_sql_to_logical_plan;

    let catalogs = vec![scores_catalog(), accounts_catalog()];
    // The right column may be NULL and repeated; its position proves no key.
    let sql = "select a.account_id as matched_id from scores s left join accounts a on s.user_id = a.account_id";
    let mut output = scores_projection_output_schema();
    output.primary_key.clear();
    output.columns = vec![ColumnSchema {
        name: "matched_id".into(),
        data_type: SqlDataType::Utf8,
        nullable: true,
    }];
    let plan = lower_supported_typed_join_project_sql_to_logical_plan(sql, &catalogs, &output)
        .expect("nullable first projection is a valid bag");
    validate_logical_view_plan(&plan).unwrap();

    output.primary_key = vec!["matched_id".into()];
    assert!(
        lower_supported_typed_join_project_sql_to_logical_plan(sql, &catalogs, &output).is_err()
    );
    output.primary_key.clear();
    output.columns[0].nullable = false;
    assert!(
        lower_supported_typed_join_project_sql_to_logical_plan(sql, &catalogs, &output).is_err()
    );
    output.columns[0].nullable = true;
    output.columns[0].data_type = SqlDataType::Int64;
    assert!(
        lower_supported_typed_join_project_sql_to_logical_plan(sql, &catalogs, &output).is_err()
    );
}

#[test]
fn typed_join_admits_matching_float_keys_without_widening_or_null_restrictions() {
    use velorix_core::view_plan::{
        lower_supported_typed_join_project_sql_to_logical_plan,
        validate_supported_typed_join_project_sql,
    };

    let catalogs_for = |left_type: (VelorixLogicalTypeV1, ArrowPhysicalTypeV1),
                        right_type: (VelorixLogicalTypeV1, ArrowPhysicalTypeV1),
                        nullable: bool| {
        let mut left = scores_catalog();
        let mut right = accounts_catalog();
        for (catalog, (logical, physical)) in [(&mut left, left_type), (&mut right, right_type)] {
            catalog.incremental_adapter.adapter_id = CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into();
            let column = &mut catalog.relation_schema.columns[1];
            column.logical_type = logical;
            column.physical_arrow_type = physical;
            column.nullable = nullable;
            refresh_catalog_fingerprint(catalog);
        }
        vec![left, right]
    };
    for (logical, physical, data_type) in [
        (
            VelorixLogicalTypeV1::Float32,
            ArrowPhysicalTypeV1::Float32,
            SqlDataType::Float32,
        ),
        (
            VelorixLogicalTypeV1::Float64,
            ArrowPhysicalTypeV1::Float64,
            SqlDataType::Float64,
        ),
    ] {
        for nullable in [false, true] {
            let catalogs = catalogs_for(
                (logical.clone(), physical.clone()),
                (logical.clone(), physical.clone()),
                nullable,
            );
            for (join, kind) in [
                ("INNER JOIN", SupportedJoinKind::Inner),
                ("LEFT JOIN", SupportedJoinKind::Left),
                ("FULL OUTER JOIN", SupportedJoinKind::Full),
            ] {
                let sql = format!("SELECT s.score AS left_value, a.limit AS right_value FROM scores s {join} accounts a ON s.score = a.limit");
                let supported = validate_supported_typed_join_project_sql(&sql, &catalogs)
                    .unwrap_or_else(|error| panic!("{sql}: {error}"));
                assert_eq!(supported.join_kind, kind);
                assert_eq!(supported.key_pairs.len(), 1);
                assert_eq!(supported.key_pairs[0].left_column_id, "score");
                assert_eq!(supported.key_pairs[0].right_column_id, "limit");

                let mut output = scores_projection_output_schema();
                output.primary_key.clear();
                output.columns = vec![
                    ColumnSchema {
                        name: "left_value".into(),
                        data_type: data_type.clone(),
                        nullable: nullable || kind == SupportedJoinKind::Full,
                    },
                    ColumnSchema {
                        name: "right_value".into(),
                        data_type: data_type.clone(),
                        nullable: nullable || kind != SupportedJoinKind::Inner,
                    },
                ];
                let direct = lower_supported_typed_join_project_sql_to_logical_plan(
                    &sql, &catalogs, &output,
                )
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
                validate_logical_view_plan(&direct).expect("typed float join DAG");
                let dispatch = lower_supported_sql_to_logical_plan(&sql, &catalogs, &output)
                    .expect("generic admission selects typed float join");
                assert_eq!(dispatch, direct);
            }
            let composite = "SELECT s.score AS left_value, a.limit AS right_value FROM scores s JOIN accounts a ON s.score = a.limit AND s.user_id = a.account_id";
            let plan = validate_supported_typed_join_project_sql(composite, &catalogs)
                .expect("mixed float and UTF8 composite key");
            assert_eq!(plan.key_pairs.len(), 2);
            let mut output = scores_projection_output_schema();
            output.primary_key.clear();
            output.columns = vec![
                ColumnSchema {
                    name: "left_value".into(),
                    data_type: data_type.clone(),
                    nullable,
                },
                ColumnSchema {
                    name: "right_value".into(),
                    data_type: data_type.clone(),
                    nullable,
                },
            ];
            let logical = lower_supported_typed_join_project_sql_to_logical_plan(
                composite, &catalogs, &output,
            )
            .expect("composite float equality DAG");
            validate_logical_view_plan(&logical).expect("composite typed join contract");
            let weight_error = validate_supported_typed_join_project_sql(
                "SELECT s.score FROM scores s JOIN accounts a ON s.delta = a.delta",
                &catalogs,
            )
            .expect_err("weight columns remain invalid equality keys");
            assert!(
                weight_error
                    .to_string()
                    .contains("qualified column must reference a registered relation column"),
                "{weight_error}"
            );
        }
    }

    for (left, right) in [
        (
            (VelorixLogicalTypeV1::Float32, ArrowPhysicalTypeV1::Float32),
            (VelorixLogicalTypeV1::Float64, ArrowPhysicalTypeV1::Float64),
        ),
        (
            (VelorixLogicalTypeV1::Float64, ArrowPhysicalTypeV1::Float64),
            (VelorixLogicalTypeV1::Int64, ArrowPhysicalTypeV1::Int64),
        ),
        (
            (VelorixLogicalTypeV1::Float32, ArrowPhysicalTypeV1::Float32),
            (VelorixLogicalTypeV1::Utf8, ArrowPhysicalTypeV1::Utf8),
        ),
    ] {
        let catalogs = catalogs_for(left, right, true);
        let error = validate_supported_typed_join_project_sql(
            "SELECT s.score FROM scores s JOIN accounts a ON s.score = a.limit",
            &catalogs,
        )
        .expect_err("different physical key types must be rejected");
        assert!(
            error.to_string().contains("matching scalar types"),
            "{error}"
        );
    }
}

#[test]
fn typed_join_projects_narrow_and_unsigned_scalars_without_enabling_arithmetic() {
    use velorix_core::view_plan::{
        lower_supported_typed_join_project_sql_to_logical_plan,
        validate_supported_typed_join_project_sql,
    };
    for (logical, physical, sql_type) in [
        (
            VelorixLogicalTypeV1::Int8,
            ArrowPhysicalTypeV1::Int8,
            SqlDataType::Int8,
        ),
        (
            VelorixLogicalTypeV1::Int16,
            ArrowPhysicalTypeV1::Int16,
            SqlDataType::Int16,
        ),
        (
            VelorixLogicalTypeV1::Int32,
            ArrowPhysicalTypeV1::Int32,
            SqlDataType::Int32,
        ),
        (
            VelorixLogicalTypeV1::UInt8,
            ArrowPhysicalTypeV1::UInt8,
            SqlDataType::UInt8,
        ),
        (
            VelorixLogicalTypeV1::UInt16,
            ArrowPhysicalTypeV1::UInt16,
            SqlDataType::UInt16,
        ),
        (
            VelorixLogicalTypeV1::UInt32,
            ArrowPhysicalTypeV1::UInt32,
            SqlDataType::UInt32,
        ),
        (
            VelorixLogicalTypeV1::UInt64,
            ArrowPhysicalTypeV1::UInt64,
            SqlDataType::UInt64,
        ),
        (
            VelorixLogicalTypeV1::Float32,
            ArrowPhysicalTypeV1::Float32,
            SqlDataType::Float32,
        ),
    ] {
        let mut scores = scores_catalog();
        scores.relation_schema.columns[1].logical_type = logical;
        scores.relation_schema.columns[1].physical_arrow_type = physical;
        refresh_catalog_fingerprint(&mut scores);
        let catalogs = vec![scores, accounts_catalog()];
        let sql = "select s.score from scores s join accounts a on s.user_id = a.account_id";
        let mut output = scores_projection_output_schema();
        output.primary_key.clear();
        output.columns = vec![ColumnSchema {
            name: "score".into(),
            data_type: sql_type,
            nullable: false,
        }];
        lower_supported_typed_join_project_sql_to_logical_plan(sql, &catalogs, &output)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let comparison = "select s.score from scores s join accounts a on s.user_id = a.account_id where s.score = s.score";
        assert!(validate_supported_typed_join_project_sql(comparison, &catalogs).is_ok());
        let arithmetic = "select s.score + s.score as total from scores s join accounts a on s.user_id = a.account_id";
        if output.columns[0].data_type == SqlDataType::Int32 {
            let plan = validate_supported_typed_join_project_sql(arithmetic, &catalogs).unwrap();
            assert_eq!(
                plan.projection[0]
                    .expression
                    .as_ref()
                    .unwrap()
                    .root
                    .result_type,
                velorix_core::view_plan::RuntimeScalarTypeV1::Int32
            );
            output.columns[0].name = "total".into();
            lower_supported_typed_join_project_sql_to_logical_plan(arithmetic, &catalogs, &output)
                .unwrap();
        } else {
            assert!(validate_supported_typed_join_project_sql(arithmetic, &catalogs).is_err());
        }
        let weight = "select s.delta from scores s join accounts a on s.user_id = a.account_id";
        assert!(validate_supported_typed_join_project_sql(weight, &catalogs).is_err());
    }
}

#[test]
fn typed_join_and_aggregate_join_admit_unqualified_on_and_inner_residuals_fail_closed_outer() {
    use velorix_core::view_plan::{
        validate_supported_join_view_sql, validate_supported_typed_join_project_sql,
    };
    let catalogs = vec![scores_catalog(), accounts_catalog()];
    for sql in [
        "select s.user_id, a.tier from scores s join accounts a on user_id = account_id",
        "select s.user_id, a.tier from scores s join accounts a on account_id = user_id",
        "select s.user_id, a.tier from scores s left join accounts a on user_id = account_id",
        "select s.user_id, a.tier from scores s right join accounts a on user_id = account_id",
        "select s.user_id, a.tier from scores s full outer join accounts a on user_id = account_id",
        "select s.user_id, a.tier from scores s join accounts a on user_id is not distinct from account_id",
        "select s.user_id, a.tier from scores s join accounts a on user_id = account_id and tier <> 'free'",
        "select s.user_id, a.tier from scores s join accounts a on user_id = account_id and score > limit where tier <> 'free'",
    ] {
        validate_supported_typed_join_project_sql(sql, &catalogs)
            .unwrap_or_else(|error| panic!("expected admitted typed join for `{sql}`: {error}"));
    }

    let inner_residual = validate_supported_typed_join_project_sql(
        "select s.user_id, a.tier from scores s join accounts a on user_id = account_id and score > limit where tier <> 'free'",
        &catalogs,
    )
    .unwrap();
    assert!(inner_residual.predicate.is_some());

    let same_key_catalogs = vec![scores_catalog(), accounts_catalog_with_user_id_key()];
    for rejected in [
        "select s.user_id, a.tier from scores s join accounts a on bogus.user_id = a.account_id",
        "select s.user_id, a.tier from scores s left join accounts a on user_id = account_id and tier <> 'free'",
        "select s.user_id, a.tier from scores s right join accounts a on user_id = account_id and score > 0",
        "select s.user_id, a.tier from scores s full outer join accounts a on user_id = account_id and tier <> 'free'",
        "select s.user_id, a.tier from scores s join accounts a on user_id = account_id and bogus_col > 0",
        "select s.user_id, a.tier from scores s join accounts a on s.user_id = a.account_id where bogus_col > 0",
    ] {
        assert!(
            matches!(
                validate_supported_typed_join_project_sql(rejected, &catalogs),
                Err(ViewPlanError::UnsupportedShape { .. })
            ),
            "expected fail-closed rejection for `{rejected}`"
        );
    }
    assert!(matches!(
        validate_supported_typed_join_project_sql(
            "select s.user_id, a.tier from scores s join accounts a on user_id = user_id",
            &same_key_catalogs,
        ),
        Err(ViewPlanError::UnsupportedShape { .. })
    ));

    let agg_join = validate_supported_join_view_sql(
        "select s.user_id, sum(s.score) as total, count(*) as cnt from scores s join accounts a on user_id = account_id group by s.user_id",
        &catalogs,
    )
    .unwrap();
    assert_eq!(agg_join.left_join_key_column_id, "user_id");
    assert_eq!(agg_join.right_join_key_column_id, "account_id");
}

#[test]
fn correlated_exists_and_not_exists_lower_to_generic_semi_anti_join_nodes() {
    let catalogs = vec![scores_catalog(), accounts_catalog()];
    let output = scores_projection_output_schema();
    let exists = lower_supported_sql_to_logical_plan(
        "select s.user_id, s.score from scores s where exists (select 1 from accounts a where a.account_id = s.user_id)",
        &catalogs,
        &output,
    )
    .unwrap();
    assert!(exists
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::SemiEquiJoin { .. })));
    assert!(matches!(
        exists.execution,
        VelorixLogicalViewExecutionV1::TwoInputSemiAntiJoinProject { .. }
    ));

    let not_exists = lower_supported_sql_to_logical_plan(
        "select s.user_id, s.score from scores s where not exists (select 1 from accounts a where a.account_id = s.user_id)",
        &catalogs,
        &output,
    )
    .unwrap();
    assert!(not_exists
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::AntiEquiJoin { .. })));
}

#[test]
fn correlated_exists_v1_fails_closed_outside_identical_non_null_scalar_equality() {
    let catalogs = vec![scores_catalog(), accounts_catalog()];
    let output = scores_projection_output_schema();
    // Residual predicates on the correlated subquery are not supported yet.
    assert!(lower_supported_sql_to_logical_plan(
        "select s.user_id, s.score from scores s where exists (select 1 from accounts a where a.account_id = s.user_id and a.limit > 0)",
        &catalogs,
        &output,
    )
    .is_err());
    // Projecting a column (not a literal) from the subquery is rejected.
    assert!(lower_supported_sql_to_logical_plan(
        "select s.user_id, s.score from scores s where exists (select a.limit from accounts a where a.account_id = s.user_id)",
        &catalogs,
        &output,
    )
    .is_err());
    // Phase 7.4: non-primary-key equality on identical non-null scalar
    // columns is now admitted and lowers to a semi-join.
    let lowered = lower_supported_sql_to_logical_plan(
        "select s.user_id, s.score from scores s where exists (select 1 from accounts a where a.limit = s.score)",
        &catalogs,
        &output,
    )
    .expect("non-PK correlation must lower");
    let VelorixLogicalViewExecutionV1::TwoInputSemiAntiJoinProject { plan } = &lowered.execution
    else {
        panic!("expected semi/anti join plan");
    };
    assert_eq!(plan.left_join_key_column_id, "score");
    assert_eq!(plan.right_join_key_column_id, "limit");
}

#[test]
fn n_way_join_chain_lowers_to_a_left_deep_binary_dag() {
    let key = |relation_id: &str| LogicalPlanColumnRef {
        relation_id: relation_id.to_string(),
        input_instance_id: None,
        column_id: "id".to_string(),
    };
    let (nodes, output) = lower_join_chain_to_binary_dag(
        "scan_orders",
        &[
            LogicalPlanBinaryJoinStepV1 {
                node_id: "join_orders_customers".into(),
                right_input: "scan_customers".into(),
                left_key: key("orders"),
                right_key: key("customers"),
                composite_equality: None,
                join_kind: SupportedJoinKind::Inner,
            },
            LogicalPlanBinaryJoinStepV1 {
                node_id: "join_orders_customers_products".into(),
                right_input: "scan_products".into(),
                left_key: key("orders"),
                right_key: key("products"),
                composite_equality: None,
                join_kind: SupportedJoinKind::Inner,
            },
        ],
    )
    .unwrap();

    assert_eq!(output, "join_orders_customers_products");
    assert!(matches!(
        &nodes[0],
        VelorixLogicalViewPlanNodeV1::InnerEquiJoin { left, right, .. }
            if left == "scan_orders" && right == "scan_customers"
    ));
    assert!(matches!(
        &nodes[1],
        VelorixLogicalViewPlanNodeV1::InnerEquiJoin { left, right, .. }
            if left == "join_orders_customers" && right == "scan_products"
    ));
}

#[test]
fn three_input_composite_pk_sql_lowers_to_validated_binary_dag() {
    let catalogs = three_input_composite_join_catalogs();
    let output = three_input_join_count_output_schema();
    let sql = "select s.tenant_id, s.user_id, count(*) as count from scores s join accounts a on s.tenant_id = a.account_tenant_id and s.user_id = a.account_id join profiles p on s.tenant_id = p.account_tenant_id and s.user_id = p.account_id group by s.tenant_id, s.user_id";
    let plan = lower_supported_sql_to_logical_plan(sql, &catalogs, &output).unwrap();
    let VelorixLogicalViewExecutionV1::ThreeInputInnerJoinCount { plan: supported } =
        &plan.execution
    else {
        panic!("expected three-input execution");
    };
    assert_eq!(
        supported.ordered_input_relation_ids,
        ["scores", "accounts", "profiles"]
    );
    assert_eq!(supported.schema_version, 2);
    assert_eq!(
        supported.join_order_policy_id,
        THREE_INPUT_ROOT_FIXED_RIGHT_RELATION_ID_JOIN_ORDER_V1
    );
    assert_eq!(
        supported.root_primary_key_column_ids,
        ["tenant_id", "user_id"]
    );
    assert_eq!(
        supported.root_to_input_pk_permutations,
        [vec![0, 1], vec![1, 0], vec![1, 0]]
    );
    assert_eq!(
        plan.execution_implementation
            .as_ref()
            .unwrap()
            .join_key_codec_id
            .as_deref(),
        Some(COMPOSITE_PK_POSITIONAL_JSON_ARRAY_JOIN_KEY_CODEC_V1)
    );
    assert_eq!(
        plan.nodes
            .iter()
            .filter(|node| matches!(node, VelorixLogicalViewPlanNodeV1::InnerEquiJoin { .. }))
            .count(),
        2
    );

    let mut missing_step = plan.clone();
    missing_step.nodes.retain(|node| {
        !matches!(node, VelorixLogicalViewPlanNodeV1::InnerEquiJoin { node_id, .. } if node_id == "join_2")
    });
    assert!(validate_logical_view_plan(&missing_step).is_err());

    let wider = format!("{sql} having count(*) > 0");
    assert!(lower_supported_sql_to_logical_plan(&wider, &catalogs, &output).is_err());

    let reordered_sql = "select s.tenant_id, s.user_id, count(*) as count from scores s join profiles p on s.tenant_id = p.account_tenant_id and s.user_id = p.account_id join accounts a on s.tenant_id = a.account_tenant_id and s.user_id = a.account_id group by s.tenant_id, s.user_id";
    let reordered = lower_supported_sql_to_logical_plan(reordered_sql, &catalogs, &output).unwrap();
    assert_eq!(reordered.execution, plan.execution);
    assert_eq!(reordered.nodes, plan.nodes);
    assert_eq!(reordered.operator_dag_contract, plan.operator_dag_contract);
    assert_eq!(reordered.state_requirements, plan.state_requirements);
    assert_eq!(
        reordered.execution_implementation,
        plan.execution_implementation
    );
    assert_ne!(reordered.plan_hash, plan.plan_hash);

    let legacy = lower_supported_three_input_inner_join_count_sql_to_logical_plan_with_policy(
        sql,
        &catalogs,
        &output,
        THREE_INPUT_LEGACY_SQL_ENCOUNTER_JOIN_ORDER_V1,
    )
    .unwrap();
    let VelorixLogicalViewExecutionV1::ThreeInputInnerJoinCount { plan: legacy_plan } =
        &legacy.execution
    else {
        panic!("expected legacy three-input execution");
    };
    assert_eq!(legacy_plan.schema_version, 1);
    assert!(legacy_plan.join_order_policy_id.is_empty());
    let legacy_json = serde_json::to_value(&legacy).unwrap();
    assert!(legacy_json["execution"]["plan"]
        .get("join_order_policy_id")
        .is_none());
    let decoded: VelorixLogicalViewPlanV1 = serde_json::from_value(legacy_json).unwrap();
    validate_logical_view_plan(&decoded).unwrap();

    assert!(
        lower_supported_three_input_inner_join_count_sql_to_logical_plan_with_policy(
            sql,
            &catalogs,
            &output,
            "unknown-three-input-policy",
        )
        .is_err()
    );
    let mut tampered_policy = plan.clone();
    let VelorixLogicalViewExecutionV1::ThreeInputInnerJoinCount { plan } =
        &mut tampered_policy.execution
    else {
        unreachable!()
    };
    plan.join_order_policy_id = "unknown-three-input-policy".into();
    assert!(validate_logical_view_plan(&tampered_policy).is_err());
}

#[test]
fn composite_join_equality_has_one_canonical_versioned_representation() {
    let key = |relation_id: &str, column_id: &str| LogicalPlanColumnRef {
        relation_id: relation_id.to_string(),
        input_instance_id: None,
        column_id: column_id.to_string(),
    };
    let equality = LogicalPlanCompositeJoinEqualityV1 {
        schema_version: 1,
        additional_pairs: vec![LogicalPlanJoinKeyPairV1 {
            left_key: key("orders", "tenant_id"),
            right_key: key("customers", "tenant_id"),
        }],
    };
    let (nodes, _) = lower_join_chain_to_binary_dag(
        "scan_orders",
        &[LogicalPlanBinaryJoinStepV1 {
            node_id: "join_orders_customers".into(),
            right_input: "scan_customers".into(),
            left_key: key("orders", "account_id"),
            right_key: key("customers", "account_id"),
            composite_equality: Some(equality.clone()),
            join_kind: SupportedJoinKind::Inner,
        }],
    )
    .unwrap();

    let VelorixLogicalViewPlanNodeV1::InnerEquiJoin {
        left_key,
        right_key,
        composite_equality,
        ..
    } = &nodes[0]
    else {
        panic!("expected inner join");
    };
    assert_eq!(left_key.column_id, "account_id");
    assert_eq!(right_key.column_id, "account_id");
    assert_eq!(composite_equality.as_ref(), Some(&equality));
    let bytes = serde_json::to_vec(&nodes).unwrap();
    let decoded: Vec<VelorixLogicalViewPlanNodeV1> = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
}

#[test]
fn single_key_sum_count_sql_lowers_to_hashed_logical_view_plan() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    assert_eq!(plan.plan_version, LOGICAL_VIEW_PLAN_VERSION_V2);
    assert_eq!(
        plan.key_semantics_version,
        INCREMENTAL_KEY_SEMANTICS_VERSION_V1
    );
    assert_eq!(
        plan.bag_semantics_version,
        INCREMENTAL_BAG_SEMANTICS_VERSION_V1
    );
    assert!(plan
        .plan_hash
        .as_ref()
        .is_some_and(|hash| hash.starts_with(LOGICAL_VIEW_PLAN_HASH_PREFIX)));
    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::SingleKeySumCount { .. }
    ));
    assert!(plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::RelationScan { .. })));
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Aggregate { accumulators, .. }
            if accumulators.iter().any(|acc| acc.function == LogicalPlanAggregateFunctionV1::Sum)
                && accumulators
                    .iter()
                    .any(|acc| acc.function == LogicalPlanAggregateFunctionV1::Count)
    )));
    assert!(plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Output { .. })));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn grouped_aggregate_output_alias_collision_is_case_insensitive() {
    let catalog = scores_with_category_catalog();
    let error = validate_supported_view_sql(
        "select user_id as customer_id, sum(score) as CUSTOMER_ID from scores group by user_id",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(
        error,
        ViewPlanError::UnsupportedShape { reason } if reason.contains("must be unique")
    ));
}

#[test]
fn published_aggregate_aliases_cannot_shadow_group_key_case_insensitively() {
    let input_relation = RelationSchema {
        relation_id: "published_scores".to_string(),
        relation_name: "published_scores".to_string(),
        relation_version: "v1".to_string(),
        schema_fingerprint: format!("sha256:{}", "1".repeat(64)),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "amount".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    };
    let input = PlannerRelationInput::from_published_binding(
        input_relation,
        "published-delta-v1".to_string(),
        "epoch-v1".to_string(),
    );
    let valid_sql =
        "select user_id as customer_key, sum(amount) as total from published_scores group by user_id";
    let valid_output =
        infer_single_key_sum_count_output_schema(valid_sql, &input, "scores_by_user").unwrap();
    assert_eq!(valid_output.primary_key, vec!["customer_key"]);
    assert_eq!(valid_output.columns[0].name, "customer_key");
    lower_published_single_key_sum_count_sql(
        valid_sql,
        &input,
        &valid_output,
        "published-delta-v1",
        "epoch-v1",
    )
    .unwrap();

    let duplicate_aggregate_aliases = "select user_id, sum(amount) as total, count(*) as TOTAL from published_scores group by user_id";
    assert!(infer_single_key_sum_count_output_schema(
        duplicate_aggregate_aliases,
        &input,
        "scores_by_user",
    )
    .is_err());

    let sql = "select user_id as customer_key, sum(amount) as CUSTOMER_KEY from published_scores group by user_id";
    let inferred = infer_single_key_sum_count_output_schema(sql, &input, "scores_by_user");
    assert!(inferred.is_err());

    let output_schema = RelationSchema {
        relation_id: "scores_by_user_output".to_string(),
        relation_name: "scores_by_user_output".to_string(),
        relation_version: "v1".to_string(),
        schema_fingerprint: format!("sha256:{}", "2".repeat(64)),
        columns: vec![
            ColumnSchema {
                name: "customer_key".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "CUSTOMER_KEY".to_string(),
                data_type: SqlDataType::Int64,
                nullable: true,
            },
        ],
        primary_key: vec!["customer_key".to_string()],
    };
    let lowered = lower_published_single_key_sum_count_sql(
        sql,
        &input,
        &output_schema,
        "published-delta-v1",
        "epoch-v1",
    );
    assert!(matches!(
        lowered,
        Err(ViewPlanError::UnsupportedShape { reason })
            if reason.contains("output aliases must be unique")
    ));

    let qualified_sql = "select p.user_id as customer_key, sum(p.amount) as total from published_scores p group by p.user_id";
    let qualified_output =
        infer_single_key_sum_count_output_schema(qualified_sql, &input, "scores_by_user").unwrap();
    lower_published_single_key_sum_count_sql(
        qualified_sql,
        &input,
        &qualified_output,
        "published-delta-v1",
        "epoch-v1",
    )
    .unwrap();

    for (sql, expected_reason) in [
        ("select user_id as customer_key, sum(amount) as total from published_scores where amount > 0 group by user_id", "WHERE"),
        ("select distinct user_id as customer_key, sum(amount) as total from published_scores group by user_id", "DISTINCT"),
        ("select user_id as customer_key, sum(distinct amount) as total from published_scores group by user_id", "DISTINCT"),
        ("select user_id as customer_key, sum(amount) filter (where amount > 0) as total from published_scores group by user_id", "FILTER"),
        ("select user_id as customer_key, sum(amount) as total from wrong_source group by user_id", "FROM relation does not match"),
        ("select wrong.user_id as customer_key, sum(amount) as total from published_scores p group by p.user_id", "first projection must reference"),
        ("select amount as customer_key, sum(amount) as total from published_scores group by user_id", "first projection must reference"),
        ("select user_id || '_x' as customer_key, sum(amount) as total from published_scores group by user_id", "first projection must reference"),
        ("select p.user_id as customer_key, sum(amount) as total from published_scores p group by wrong.user_id", "group key must reference"),
        ("select p.user_id as customer_key, sum(wrong.amount) as total from published_scores p group by p.user_id", "SUM argument must reference"),
        ("select p.user_id as customer_key, count(wrong.amount) as total from published_scores p group by p.user_id", "COUNT argument must reference"),
    ] {
        let inferred = infer_single_key_sum_count_output_schema(sql, &input, "scores_by_user");
        assert!(
            matches!(&inferred, Err(ViewPlanError::UnsupportedShape { reason }) if reason.contains(expected_reason)),
            "unexpected schema inference result for {sql}: {inferred:?}"
        );
        let result = lower_published_single_key_sum_count_sql(
            sql,
            &input,
            &qualified_output,
            "published-delta-v1",
            "epoch-v1",
        );
        assert!(
            matches!(&result, Err(ViewPlanError::UnsupportedShape { reason }) if reason.contains(expected_reason)),
            "unexpected result for {sql}: {result:?}"
        );
    }
}

#[test]
fn aggregate_sql_admits_composite_columns_and_deterministic_scalar_group_keys() {
    let catalog = scores_with_category_catalog();

    let composite = validate_supported_view_sql(
        "select user_id, category, sum(score) as sum, count(*) as count from scores group by user_id, category",
        &catalog,
    )
    .unwrap();
    let Some(SupportedAggregateOutputIdentity::GroupKey {
        group_keys: composite_keys,
    }) = &composite.aggregate_output_identity
    else {
        panic!("expected explicit composite group identity");
    };
    assert_eq!(composite_keys.len(), 2);
    assert_eq!(
        composite_keys[1].input_column_id.as_deref(),
        Some("category")
    );

    let computed = validate_supported_view_sql(
        "select user_id, score / 10 as bucket, sum(score) as sum, count(*) as count from scores group by user_id, bucket",
        &catalog,
    )
    .unwrap();
    let Some(SupportedAggregateOutputIdentity::GroupKey {
        group_keys: computed_keys,
    }) = &computed.aggregate_output_identity
    else {
        panic!("expected explicit computed group identity");
    };
    assert_eq!(computed_keys.len(), 2);
    assert!(matches!(
        computed_keys[1].expression,
        Some(SupportedProjectionExpr::BinaryInt64 { .. })
    ));

    let error = validate_supported_view_sql(
        "select user_id, random() as bucket, sum(score) as sum from scores group by user_id, bucket",
        &catalog,
    )
    .unwrap_err();
    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    for sql in [
        "select user_id as first_key, user_id as second_key, sum(score) as sum from scores group by first_key, second_key",
        "select user_id, score + 1 as category, sum(score) as sum from scores group by user_id, category",
    ] {
        let error = validate_supported_view_sql(sql, &catalog).unwrap_err();
        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    }

    let output_schema = RelationSchema {
        relation_id: "scores_by_user_bucket".to_string(),
        relation_name: "scores_by_user_bucket".to_string(),
        relation_version: "2026-08-10.v1".to_string(),
        schema_fingerprint:
            "sha256:1000000000000000000000000000000000000000000000000000000000000001".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "bucket".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "sum".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string(), "bucket".to_string()],
    };
    let logical = lower_supported_view_sql_to_logical_plan(
        "select user_id, score / 10 as bucket, sum(score) as sum, count(*) as count from scores group by user_id, bucket",
        &catalog,
        &output_schema,
    )
    .unwrap();
    assert!(logical.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Project {
            computed_columns,
            ..
        } if computed_columns.len() == 1
    )));
    validate_logical_view_plan(&logical).unwrap();
}

#[test]
fn global_count_lowers_with_explicit_singleton_output_identity() {
    let catalog = scores_catalog();
    let output_schema = RelationSchema {
        relation_id: "score_count".to_string(),
        relation_name: "score_count".to_string(),
        relation_version: "2026-08-10.v1".to_string(),
        schema_fingerprint:
            "sha256:4000000000000000000000000000000000000000000000000000000000000004".to_string(),
        columns: vec![ColumnSchema {
            name: "count".to_string(),
            data_type: SqlDataType::Int64,
            nullable: false,
        }],
        primary_key: Vec::new(),
    };
    let logical = lower_supported_view_sql_to_logical_plan(
        "select count(*) as count from scores",
        &catalog,
        &output_schema,
    )
    .unwrap();
    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } = &logical.execution else {
        panic!("expected aggregate execution");
    };
    assert_eq!(
        plan.aggregate_output_identity,
        Some(SupportedAggregateOutputIdentity::Singleton)
    );
    assert!(logical.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Aggregate { group_keys, .. } if group_keys.is_empty()
    )));
    let aggregate_contract = logical
        .operator_dag_contract
        .operators
        .iter()
        .find(|operator| operator.operator.kind == "aggregate")
        .unwrap();
    assert_eq!(
        aggregate_contract.outputs[0].uniqueness,
        UniquenessGuaranteeV1::Singleton
    );
    assert!(aggregate_contract.outputs[0].candidate_keys.is_empty());
    validate_logical_view_plan(&logical).unwrap();

    // score is nonnullable, so COUNT(score) is normalized to COUNT(*).
    for (expression, data_type, nullable) in [
        ("count(score)", SqlDataType::Int64, false),
        ("sum(score)", SqlDataType::Int64, true),
        ("min(score)", SqlDataType::Int64, true),
        ("max(score)", SqlDataType::Int64, true),
        ("avg(score)", SqlDataType::Float64, true),
    ] {
        let sql = format!("select {expression} as result from scores");
        let mut output = output_schema.clone();
        output.columns = vec![ColumnSchema {
            name: "result".into(),
            data_type,
            nullable,
        }];
        let logical = lower_supported_view_sql_to_logical_plan(&sql, &catalog, &output)
            .unwrap_or_else(|error| panic!("expected admission for `{sql}`: {error}"));
        let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } = &logical.execution else {
            panic!("expected aggregate execution");
        };
        assert_eq!(
            plan.aggregate_output_identity,
            Some(SupportedAggregateOutputIdentity::Singleton)
        );
        validate_logical_view_plan(&logical).unwrap();
    }

    let multi = validate_supported_view_sql(
        "select sum(score) as total, count(*) as count from scores",
        &catalog,
    )
    .unwrap();
    assert_eq!(
        multi.aggregate_output_identity,
        Some(SupportedAggregateOutputIdentity::Singleton)
    );
    assert_eq!(multi.aggregate_outputs.len(), 2);

    let expression =
        validate_supported_view_sql("select sum(score + 1) as total from scores", &catalog)
            .unwrap();
    assert_eq!(
        expression.aggregate_output_identity,
        Some(SupportedAggregateOutputIdentity::Singleton)
    );
    assert!(expression.aggregate_outputs[0].input_expression.is_some());

    for sql in [
        "select count(*) as count from scores group by grouping sets (())",
        "select sum(score - 1) as total from scores",
        "select sum(score) filter (where score > 0) as total from scores",
    ] {
        let result = validate_supported_view_sql(sql, &catalog);
        assert!(
            matches!(&result, Err(ViewPlanError::UnsupportedShape { .. })),
            "expected fail-closed admission for `{sql}`, got {result:?}"
        );
    }
}

#[test]
fn aggregate_group_key_arity_is_structured_and_hash_visible() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();
    let one_key = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();
    let one_key_hash = logical_view_plan_hash(&one_key).unwrap();
    assert_eq!(
        one_key_hash,
        "velorix-logical-view-plan-sha256-v1:sha256:efbb4bbb1db5d038885bff59de0d959fb24e5e7c8efa6c295f04ba3a03feae8f"
    );

    let mut zero_keys = one_key.clone();
    let mut multiple_keys = one_key.clone();
    for node in &mut zero_keys.nodes {
        if let VelorixLogicalViewPlanNodeV1::Aggregate { group_keys, .. } = node {
            group_keys.clear();
        }
    }
    for node in &mut multiple_keys.nodes {
        if let VelorixLogicalViewPlanNodeV1::Aggregate { group_keys, .. } = node {
            group_keys.push(LogicalPlanColumnRef {
                relation_id: catalog.relation_schema.relation_id.clone(),
                input_instance_id: None,
                column_id: "score".to_string(),
            });
        }
    }

    let key_arity = |plan: &VelorixLogicalViewPlanV1| {
        plan.nodes
            .iter()
            .find_map(|node| match node {
                VelorixLogicalViewPlanNodeV1::Aggregate { group_keys, .. } => {
                    Some(group_keys.len())
                }
                _ => None,
            })
            .unwrap()
    };
    assert_eq!(key_arity(&zero_keys), 0);
    assert_eq!(key_arity(&one_key), 1);
    assert_eq!(key_arity(&multiple_keys), 2);

    let zero_key_hash = logical_view_plan_hash(&zero_keys).unwrap();
    let multiple_key_hash = logical_view_plan_hash(&multiple_keys).unwrap();
    assert_ne!(zero_key_hash, one_key_hash);
    assert_ne!(multiple_key_hash, one_key_hash);
    assert_ne!(zero_key_hash, multiple_key_hash);
}

#[test]
fn single_key_aggregate_sql_accepts_parenthesized_select() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "(select user_id, sum(score) as sum, count(*) as count from scores group by user_id)",
        &catalog,
        &output_schema,
    )
    .unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::SingleKeySumCount { .. }
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn parenthesized_set_operation_stays_fail_closed() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "(select user_id, sum(score) as sum, count(*) as count from scores group by user_id union select user_id, sum(score) as sum, count(*) as count from scores group by user_id)",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn aggregate_set_operation_sql_families_fail_closed_without_logical_plan_fallback() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();
    let cases = [
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id union select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id intersect select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id except select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
    ];

    for sql in cases {
        let error = lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &output_schema,
        )
        .unwrap_err();

        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { .. }),
            "expected fail-closed unsupported admission for SQL `{sql}`, got `{error}`"
        );
    }
}

#[test]
fn single_key_aggregate_sql_accepts_group_by_all() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by all",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(supported.group_key_column_id, "user_id");
    assert_eq!(supported.output_key_column_id, "user_id");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_plain_distinct_grouped_output() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select distinct user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::SingleKeySumCount { .. }
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_distinct_on_group_key_output() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select distinct on (user_id) user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::SingleKeySumCount { .. }
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_rejects_distinct_on_non_group_key() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let error = lower_supported_view_sql_to_logical_plan(
        "select distinct on (score) user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(error.to_string().contains("DISTINCT ON"));
}

#[test]
fn filtered_single_key_sum_count_sql_lowers_to_plan_with_filter_node() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores where score between 0 and 99 group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(
        supported
            .predicate_expr
            .as_ref()
            .expect("WHERE should be admitted")
            .leaf_predicates()
            .len(),
        2
    );
    assert_eq!(
        supported.predicate_expr.as_ref().unwrap().leaf_predicates()[0].op,
        PredicateOp::GtEq
    );
    assert_eq!(
        plan.nodes
            .iter()
            .filter(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { input, .. } if input.starts_with("scan_input") || input.starts_with("filter_input")))
            .count(),
        2
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_lowers_to_materialized_projection_plan() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, score from scores where score > 0",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    assert_eq!(supported.key_column_id, "user_id");
    assert_eq!(supported.output_key_column_id, "user_id");
    assert_eq!(supported.value_columns.len(), 1);
    assert_eq!(supported.value_columns[0].input_column_id, "score");
    assert_eq!(supported.value_columns[0].output_column_id, "score");
    assert!(supported.predicate_expr.is_some());
    assert!(plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { .. })));
    assert!(plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Project { .. })));
    assert!(plan
        .state_requirements
        .iter()
        .any(|state| state.state_kind == LogicalPlanStateKindV1::Projection));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_accepts_plain_select_distinct_when_primary_key_is_output_key() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select distinct user_id, score from scores where score > 0",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    assert_eq!(supported.key_column_id, "user_id");
    assert_eq!(supported.output_key_column_id, "user_id");
    assert_eq!(supported.value_columns.len(), 1);
    assert_eq!(supported.value_columns[0].input_column_id, "score");
    assert!(plan
        .state_requirements
        .iter()
        .any(|state| state.state_kind == LogicalPlanStateKindV1::Projection));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_rejects_plain_select_distinct_without_primary_key_output() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let error = lower_supported_sql_to_logical_plan(
        "select distinct score from scores where score > 0",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(
        error.to_string().contains("primary key"),
        "expected primary-key admission error, got `{error}`"
    );
}

#[test]
fn filter_project_sql_accepts_plain_select_distinct_when_output_key_is_projected_column() {
    let catalog = scores_catalog();
    let output_schema = scores_distinct_score_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select distinct score from scores where score > 0",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    assert_eq!(supported.key_column_id, "user_id");
    assert_eq!(
        supported.output_key_input_column_id.as_deref(),
        Some("score")
    );
    assert_eq!(supported.output_key_column_id, "score");
    assert!(supported.value_columns.is_empty());
    assert!(supported.predicate_expr.is_some());
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_rejects_non_distinct_projection_without_primary_key_output() {
    let catalog = scores_catalog();
    let output_schema = scores_distinct_score_output_schema();

    let error = lower_supported_sql_to_logical_plan(
        "select score from scores where score > 0",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(
        error.to_string().contains("primary key"),
        "expected primary-key admission error, got `{error}`"
    );
}

#[test]
fn filter_project_sql_rejects_plain_select_distinct_with_primary_key_value_duplicate() {
    let catalog = scores_catalog();
    let mut output_schema = scores_projection_output_schema();
    output_schema.schema_fingerprint = "scores-duplicate-key-projection-v1".to_string();
    output_schema.columns[1].name = "user_id_copy".to_string();
    output_schema.columns[1].data_type = SqlDataType::Utf8;

    let error = lower_supported_sql_to_logical_plan(
        "select distinct user_id, user_id as user_id_copy from scores where score > 0",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(
        error.to_string().contains("primary key exactly once"),
        "expected primary-key exact-once admission error, got `{error}`"
    );
}

#[test]
fn filter_project_sql_rejects_distinct_on_filter_project_shape() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let error = lower_supported_sql_to_logical_plan(
        "select distinct on (score) user_id, score from scores where score > 0",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(
        error.to_string().contains("plain SELECT"),
        "expected plain SELECT admission error, got `{error}`"
    );
}

#[test]
fn filter_project_sql_expands_select_star_in_schema_order() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select * from scores where score > 0",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    assert_eq!(supported.key_column_id, "user_id");
    assert_eq!(supported.output_key_column_id, "user_id");
    assert_eq!(
        supported
            .value_columns
            .iter()
            .map(|column| column.input_column_id.as_str())
            .collect::<Vec<_>>(),
        vec!["score"]
    );
    assert_eq!(
        supported
            .value_columns
            .iter()
            .map(|column| column.output_column_id.as_str())
            .collect::<Vec<_>>(),
        vec!["score"]
    );
    assert!(supported.predicate_expr.is_some());
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_expands_qualified_select_star_in_schema_order() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    for sql in [
        "select scores.* from scores where score > 0",
        "select s.* from scores s where s.score > 0",
        "select s.* from (select * from scores) s where s.score > 0",
        "with s as (select * from scores) select s.* from s where s.score > 0",
    ] {
        let plan = lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &output_schema,
        )
        .unwrap();

        let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution
        else {
            panic!("expected filter/project runtime execution for SQL `{sql}`");
        };
        assert_eq!(supported.key_column_id, "user_id");
        assert_eq!(supported.output_key_column_id, "user_id");
        assert_eq!(
            supported
                .value_columns
                .iter()
                .map(|column| column.input_column_id.as_str())
                .collect::<Vec<_>>(),
            vec!["score"]
        );
        assert_eq!(
            supported
                .value_columns
                .iter()
                .map(|column| column.output_column_id.as_str())
                .collect::<Vec<_>>(),
            vec!["score"]
        );
        assert!(supported.predicate_expr.is_some());
        validate_logical_view_plan(&plan).unwrap();
    }
}

#[test]
fn filter_project_qualified_star_cannot_restore_omitted_keys_or_values() {
    let catalog = scores_catalog();
    for sql in [
        "SELECT t.* FROM (SELECT user_id FROM scores) t",
        "SELECT t.* FROM (SELECT score FROM scores) t",
        "WITH t AS (SELECT user_id FROM scores) SELECT t.* FROM t",
        "WITH t AS (SELECT score FROM scores) SELECT s.* FROM t s",
    ] {
        let error = validate_supported_filter_project_sql(sql, &catalog).unwrap_err();
        assert!(
            matches!(&error, ViewPlanError::UnsupportedShape { reason }
                if reason.contains("require identity SELECT * source")),
            "{sql}: {error}"
        );
    }
}

#[test]
fn filter_project_sql_rejects_unsupported_qualified_select_star() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    for sql in [
        "select wrong.* from scores where score > 0",
        "select scores.* from scores s where s.score > 0",
    ] {
        let error = lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &output_schema,
        )
        .unwrap_err();

        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { .. }),
            "expected unsupported admission for SQL `{sql}`, got `{error}`"
        );
    }

    let accounts = accounts_catalog();
    let join_output_schema = join_output_schema();
    let sql = "select s.* from scores s join accounts a on s.user_id = a.account_id";
    let error = lower_supported_sql_to_logical_plan(sql, &[catalog, accounts], &join_output_schema)
        .unwrap_err();

    assert!(
        matches!(error, ViewPlanError::UnsupportedShape { .. }),
        "expected unsupported admission for SQL `{sql}`, got `{error}`"
    );
}

#[test]
fn filter_project_sql_expands_select_star_over_identity_source_filters() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    for sql in [
        "select * from (select * from scores where score > 0) s",
        "with score_source as (select * from scores where score > 0) select * from score_source",
    ] {
        let plan = lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &output_schema,
        )
        .unwrap();

        let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution
        else {
            panic!("expected filter/project runtime execution for SQL `{sql}`");
        };
        assert_eq!(supported.key_column_id, "user_id");
        assert_eq!(supported.output_key_column_id, "user_id");
        assert_eq!(
            supported
                .value_columns
                .iter()
                .map(|column| column.input_column_id.as_str())
                .collect::<Vec<_>>(),
            vec!["score"]
        );
        assert!(supported.predicate_expr.is_some());
        validate_logical_view_plan(&plan).unwrap();
    }
}

#[test]
fn filter_project_sql_rejects_select_star_over_non_identity_sources() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    for sql in [
        "select * from (select user_id, score from scores where score > 0) s",
        "with score_source as (select user_id, score from scores where score > 0) select * from score_source",
        "select * from (select user_id as id, score from scores where score > 0) s",
        "select * from (select user_id, score + 1 from scores where score > 0) s",
    ] {
        let error = lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &output_schema,
        )
        .unwrap_err();

        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { .. }),
            "expected unsupported admission for SQL `{sql}`, got `{error}`"
        );
    }
}

#[test]
fn row_number_sql_lowers_to_analytic_row_number_plan() {
    let catalog = scores_catalog();
    let output_schema = scores_row_number_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores where score > 0",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::AnalyticRowNumber { plan: supported } = &plan.execution
    else {
        panic!("expected analytic row-number runtime execution");
    };
    assert_eq!(supported.key_column_id, "user_id");
    assert_eq!(supported.partition_column_id, "score");
    assert_eq!(supported.order_column_id, "score");
    assert!(supported.order_descending);
    assert_eq!(supported.output_row_number_column_id, "rank");
    assert!(supported.predicate_expr.is_some());
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::RowNumber {
            partition_column,
            order_column,
            descending: true,
            ..
        } if partition_column.column_id == "score" && order_column.column_id == "score"
    )));
    assert!(plan
        .state_requirements
        .iter()
        .any(|state| state.state_kind == LogicalPlanStateKindV1::RowNumber));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn rank_sql_lowers_to_analytic_rank_plan() {
    let catalog = scores_catalog();
    let output_schema = scores_row_number_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, rank() over (partition by score order by score desc) as rank from scores where score > 0",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::AnalyticRowNumber { plan: supported } = &plan.execution
    else {
        panic!("expected analytic rank runtime execution");
    };
    assert_eq!(supported.key_column_id, "user_id");
    assert_eq!(supported.function, SupportedAnalyticWindowFunction::Rank);
    assert_eq!(supported.partition_column_id, "score");
    assert_eq!(supported.order_column_id, "score");
    assert!(supported.order_descending);
    assert_eq!(supported.output_row_number_column_id, "rank");
    assert!(supported.predicate_expr.is_some());
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn dense_rank_sql_lowers_to_analytic_dense_rank_plan() {
    let catalog = scores_catalog();
    let output_schema = scores_row_number_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, dense_rank() over (partition by score order by score desc) as rank from scores where score > 0",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::AnalyticRowNumber { plan: supported } = &plan.execution
    else {
        panic!("expected analytic dense-rank runtime execution");
    };
    assert_eq!(supported.key_column_id, "user_id");
    assert_eq!(
        supported.function,
        SupportedAnalyticWindowFunction::DenseRank
    );
    assert_eq!(supported.partition_column_id, "score");
    assert_eq!(supported.order_column_id, "score");
    assert!(supported.order_descending);
    assert_eq!(supported.output_row_number_column_id, "rank");
    assert!(supported.predicate_expr.is_some());
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn row_number_sql_lowers_wrapped_rank_top_n() {
    let catalog = scores_catalog();
    let output_schema = scores_row_number_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, rank from (select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores where score > 0) ranked where rank <= 2",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::AnalyticRowNumber { plan: supported } = &plan.execution
    else {
        panic!("expected analytic row-number runtime execution");
    };
    assert_eq!(supported.output_row_number_column_id, "rank");
    assert_eq!(supported.rank_limit, Some(2));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn row_number_sql_lowers_wrapped_rank_top_n_with_implicit_primary_key_tie_breaker() {
    let catalog = scores_catalog();
    let output_schema = scores_row_number_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, rank from (select user_id, row_number() over (partition by score order by score desc) as rank from scores where score > 0) ranked where rank <= 2",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::AnalyticRowNumber { plan: supported } = &plan.execution
    else {
        panic!("expected analytic row-number runtime execution");
    };
    assert_eq!(supported.key_column_id, "user_id");
    assert_eq!(supported.order_column_id, "score");
    assert!(supported.order_descending);
    assert_eq!(supported.rank_limit, Some(2));
    assert!(plan.state_requirements.iter().any(|state| state
        .key_columns
        .iter()
        .any(|column| column.column_id == "user_id")));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn row_number_sql_lowers_qualify_rank_equal_one() {
    let catalog = scores_catalog();
    let output_schema = scores_row_number_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores qualify rank = 1",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::AnalyticRowNumber { plan: supported } = &plan.execution
    else {
        panic!("expected analytic row-number runtime execution");
    };
    assert_eq!(supported.rank_limit, Some(1));
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::RowNumber {
            rank_limit: Some(1),
            ..
        }
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn row_number_sql_lowers_qualify_rank_equal_one_with_implicit_primary_key_tie_breaker() {
    let catalog = scores_catalog();
    let output_schema = scores_row_number_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, row_number() over (partition by score order by score asc) as rank from scores qualify rank = 1",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::AnalyticRowNumber { plan: supported } = &plan.execution
    else {
        panic!("expected analytic row-number runtime execution");
    };
    assert!(!supported.order_descending);
    assert_eq!(supported.rank_limit, Some(1));
    assert!(plan.state_requirements.iter().any(|state| state
        .key_columns
        .iter()
        .any(|column| column.column_id == "user_id")));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn row_number_sql_lowers_wrapped_rank_equal_one() {
    let catalog = scores_catalog();
    let output_schema = scores_row_number_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, rank from (select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores) ranked where rank = 1",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::AnalyticRowNumber { plan: supported } = &plan.execution
    else {
        panic!("expected analytic row-number runtime execution");
    };
    assert_eq!(supported.rank_limit, Some(1));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn row_number_sql_accepts_identity_cte_source_filter_and_outer_where() {
    let catalog = scores_catalog();
    let output_schema = scores_row_number_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "with score_source as (select * from scores where user_id <> 'aaron') select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from score_source where user_id <> 'alice'",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::AnalyticRowNumber { plan: supported } = &plan.execution
    else {
        panic!("expected analytic row-number runtime execution");
    };
    let predicates = supported
        .predicate_expr
        .as_ref()
        .expect("CTE and outer WHERE filters should lower to runtime predicate")
        .leaf_predicates();
    assert_eq!(predicates.len(), 2);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn row_number_sql_accepts_derived_source_filter_and_outer_where() {
    let catalog = scores_catalog();
    let output_schema = scores_row_number_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select s.user_id, row_number() over (partition by s.score order by s.score desc, s.user_id asc) as rank from (select * from scores where user_id <> 'aaron') s where s.user_id <> 'alice'",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::AnalyticRowNumber { plan: supported } = &plan.execution
    else {
        panic!("expected analytic row-number runtime execution");
    };
    let predicates = supported
        .predicate_expr
        .as_ref()
        .expect("derived source and outer WHERE filters should lower to runtime predicate")
        .leaf_predicates();
    assert_eq!(predicates.len(), 2);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn row_number_sql_rejects_source_filter_on_non_runtime_visible_column() {
    let catalog = scores_catalog();

    let error = validate_supported_analytic_row_number_sql(
        "select s.user_id, row_number() over (partition by s.score order by s.score desc, s.user_id asc) as rank from (select * from scores where delta > 0) s",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

mod analytic_frame_dispatch {
    use super::*;
    use velorix_core::view_plan::{
        supported_analytic_window_frame_output_columns, supported_ordered_window_output_columns,
        supported_ordered_window_output_primary_key, validate_supported_analytic_window_frame_sql,
        validate_supported_ordered_window_sql, OrderedWindowFrameBoundV1 as Bound,
        OrderedWindowFrameUnitsV1 as Units, OrderedWindowFrameV1, OrderedWindowFunctionV1 as Func,
        OrderedWindowQualifyValueV1, SupportedOrderedWindowPlanV1,
    };

    fn query(call: &str, frame: &str, filters: &str) -> String {
        format!(
            "SELECT user_id, {call} OVER (PARTITION BY user_id_adjustment ORDER BY score {frame}) AS v FROM scores {filters}"
        )
    }

    fn output() -> RelationSchema {
        let mut schema = scores_projection_output_schema();
        schema.columns[1].name = "v".into();
        schema.columns[1].nullable = true;
        schema
    }

    fn ordered(sql: &str) -> SupportedOrderedWindowPlanV1 {
        let catalog = generic_adapter_catalog(scores_with_adjustment_catalog());
        assert!(
            matches!(
                validate_supported_analytic_window_frame_sql(sql, &catalog),
                Err(ViewPlanError::UnsupportedShape { .. })
            ),
            "{sql}"
        );
        let expected = validate_supported_ordered_window_sql(sql, &catalog).unwrap();
        let mut schema = output();
        schema.columns = supported_ordered_window_output_columns(sql, &catalog, &expected).unwrap();
        schema.primary_key =
            supported_ordered_window_output_primary_key(&catalog, &expected).unwrap();
        assert_eq!(schema.primary_key, vec!["user_id".to_string()]);
        assert_eq!(schema.columns[1].name, "v");
        assert!(schema.columns[1].nullable);
        let logical = lower_supported_sql_to_logical_plan(sql, &[catalog], &schema).unwrap();
        validate_logical_view_plan(&logical).unwrap();
        let VelorixLogicalViewExecutionV1::OrderedWindows { plan } = logical.execution else {
            panic!("ordered window lost dispatch for {sql}");
        };
        assert_eq!(*plan, expected);
        *plan
    }

    #[test]
    fn implicit_frame_preserves_peers_and_directional_rows_keep_both_bounds() {
        // Different user IDs can share a score; the key tie-break is not a peer boundary.
        for frame in ["", "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"] {
            let plan = ordered(&query("LAST_VALUE(user_id)", frame, ""));
            assert!(matches!(
                &plan.outputs[0].function,
                Func::LastValue {
                    frame: OrderedWindowFrameV1 {
                        units: Units::Range,
                        start: Bound::UnboundedPreceding,
                        end: Bound::CurrentRow,
                    },
                    ..
                }
            ));
        }
        for (call, frame, start, end) in [
            (
                "FIRST_VALUE(score)",
                "ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING",
                Bound::Following(1),
                Bound::Following(2),
            ),
            (
                "LAST_VALUE(score)",
                "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING",
                Bound::Preceding(2),
                Bound::Preceding(1),
            ),
            (
                "NTH_VALUE(score, 2)",
                "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
                Bound::CurrentRow,
                Bound::UnboundedFollowing,
            ),
            (
                "LAST_VALUE(score)",
                "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                Bound::UnboundedPreceding,
                Bound::CurrentRow,
            ),
        ] {
            let plan = ordered(&query(call, frame, ""));
            let actual = match &plan.outputs[0].function {
                Func::FirstValue { frame, .. }
                | Func::LastValue { frame, .. }
                | Func::NthValue { frame, .. } => *frame,
                _ => panic!("unexpected navigation function"),
            };
            assert_eq!(
                actual,
                OrderedWindowFrameV1 {
                    units: Units::Rows,
                    start,
                    end
                }
            );
        }
        for call in ["FIRST_VALUE(score)", "NTH_VALUE(score, 2)"] {
            let plan = ordered(&query(call, "", ""));
            let frame = match &plan.outputs[0].function {
                Func::FirstValue { frame, .. } | Func::NthValue { frame, .. } => frame,
                _ => panic!("unexpected navigation function"),
            };
            assert_eq!(frame.units, Units::Range);
            assert_eq!(frame.start, Bound::UnboundedPreceding);
            assert_eq!(frame.end, Bound::CurrentRow);
        }
    }

    #[test]
    fn ordered_fallback_keeps_pre_and_post_window_filters_and_null_treatment() {
        let rows = "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW";
        for (tail, pre, post) in [
            ("WHERE score >= 20", true, false),
            ("QUALIFY v = 20", false, true),
            ("WHERE score >= 20 QUALIFY v = 20", true, true),
        ] {
            let plan = ordered(&query("FIRST_VALUE(score)", rows, tail));
            assert_eq!(plan.predicate_expr.is_some(), pre);
            if pre {
                let Some(RowPredicateExpr::Atom { predicate }) = &plan.predicate_expr else {
                    panic!("missing source filter");
                };
                assert_eq!(predicate.column_id, "score");
                assert_eq!(predicate.op, PredicateOp::GtEq);
                assert_eq!(predicate.literal, json!(20));
            }
            assert_eq!(plan.qualify_expr.is_some(), post);
            if let Some(q) = &plan.qualify_expr {
                assert_eq!(q.output_column_id, "v");
                assert_eq!(q.op, PredicateOp::Eq);
                assert_eq!(q.value, OrderedWindowQualifyValueV1::Int(20));
            }
        }
        let lag = ordered(&query(
            "LAG(score, 1)",
            "",
            "WHERE score > 0 QUALIFY v = 20",
        ));
        assert!(lag.predicate_expr.is_some() && lag.qualify_expr.is_some());
        let ignored = ordered(&query("FIRST_VALUE(score) IGNORE NULLS", rows, ""));
        assert!(matches!(
            &ignored.outputs[0].function,
            Func::FirstValue {
                ignore_nulls: true,
                ..
            }
        ));
    }

    #[test]
    fn exact_specializations_match_schema_and_reject_wrong_output() {
        let catalog = generic_adapter_catalog(scores_with_adjustment_catalog());
        for (call, frame, before, after) in [
            ("LAG(score, 1)", "", 0, 0),
            ("LEAD(score, 2)", "", 0, 0),
            (
                "LAG(score, 1)",
                "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
                1,
                0,
            ),
            ("FIRST_VALUE(score)", "ROWS 2 PRECEDING", 2, 0),
            (
                "LAST_VALUE(score)",
                "ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING",
                0,
                2,
            ),
            ("FIRST_VALUE(score)", "ROWS CURRENT ROW", 0, 0),
            (
                "NTH_VALUE(score, 2)",
                "ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING",
                3,
                1,
            ),
        ] {
            let sql = query(call, frame, "");
            let expected = validate_supported_analytic_window_frame_sql(&sql, &catalog).unwrap();
            assert_eq!(
                (expected.frame_preceding, expected.frame_following),
                (before, after)
            );
            let mut schema = output();
            assert_eq!(
                supported_analytic_window_frame_output_columns(&catalog, &expected).unwrap(),
                schema.columns
            );
            let catalogs = std::slice::from_ref(&catalog);
            let logical = lower_supported_sql_to_logical_plan(&sql, catalogs, &schema).unwrap();
            let VelorixLogicalViewExecutionV1::AnalyticWindowFrames { plan } = logical.execution
            else {
                panic!("lost valid specialization for {sql}");
            };
            assert_eq!(*plan, expected);
            schema.columns[1].nullable = false;
            assert!(
                lower_supported_sql_to_logical_plan(&sql, catalogs, &schema).is_err(),
                "{sql}"
            );
            schema.columns[1].nullable = true;
            schema.primary_key = vec!["v".into()];
            assert!(
                lower_supported_sql_to_logical_plan(&sql, catalogs, &schema).is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn invalid_bounds_and_unsupported_modifiers_have_no_lossy_fallback() {
        let catalog = generic_adapter_catalog(scores_with_adjustment_catalog());
        let rows = "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW";
        for (call, frame, tail) in [
            (
                "FIRST_VALUE(score)",
                "ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING",
                "",
            ),
            (
                "LAST_VALUE(score)",
                "ROWS BETWEEN 2 FOLLOWING AND 1 FOLLOWING",
                "",
            ),
            (
                "NTH_VALUE(score, 2)",
                "ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING",
                "",
            ),
            ("LAG(score, 1)", "ROWS 1 FOLLOWING", ""),
            (
                "LEAD(score, 1)",
                "ROWS BETWEEN CURRENT ROW AND 1 PRECEDING",
                "",
            ),
            (
                "FIRST_VALUE(score)",
                "GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW",
                "",
            ),
            (
                "FIRST_VALUE(score)",
                "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
                "",
            ),
            (
                "FIRST_VALUE(score)",
                "ROWS BETWEEN UNBOUNDED FOLLOWING AND UNBOUNDED FOLLOWING",
                "",
            ),
            ("FIRST_VALUE(DISTINCT score)", rows, ""),
            ("FIRST_VALUE(score) FILTER (WHERE score > 10)", rows, ""),
            ("FIRST_VALUE(score) WITHIN GROUP (ORDER BY score)", rows, ""),
            ("FIRST_VALUE(delta)", rows, ""),
            ("FIRST_VALUE(score ORDER BY user_id)", rows, ""),
            ("LAG(score, 1) IGNORE NULLS", "", ""),
            ("FIRST_VALUE(score)", rows, "QUALIFY score = 20"),
            ("FIRST_VALUE(score)", rows, "WHERE absent_column = 1"),
            ("LAG(score, 1)", rows, "WHERE score >= 20"),
            ("LEAD(score, 1)", rows, "QUALIFY v = 20"),
        ] {
            let sql = query(call, frame, tail);
            assert!(
                validate_supported_analytic_window_frame_sql(&sql, &catalog).is_err(),
                "{sql}"
            );
            assert!(
                validate_supported_ordered_window_sql(&sql, &catalog).is_err(),
                "{sql}"
            );
            let error = lower_supported_sql_to_logical_plan(
                &sql,
                std::slice::from_ref(&catalog),
                &output(),
            )
            .unwrap_err();
            match error {
                ViewPlanError::UnsupportedShape { reason } => {
                    assert!(
                        reason.contains("analytic_window_frame: "),
                        "{sql}: {reason}"
                    );
                    assert!(reason.contains("ordered_window: "), "{sql}: {reason}");
                }
                ViewPlanError::Parse(_) => {} // Dialect may reject modifiers before admission.
                other => panic!("{sql}: {other}"),
            }
        }
    }
}

#[test]
fn row_number_sql_rejects_unsupported_window_shapes() {
    let catalog = scores_catalog();

    for sql in [
        "select user_id, row_number() over (partition by score order by score desc) as rank from scores",
        "select user_id, row_number() over (partition by score order by delta desc, user_id asc) as rank from scores",
        "select user_id, row_number() over (partition by score order by score desc, user_id desc) as rank from scores",
        "select user_id, row_number() over (partition by score order by score desc, user_id asc rows between unbounded preceding and current row) as rank from scores",
        "select user_id, dense_rank() over (partition by score order by score desc, user_id asc) as rank from scores",
        "select user_id, rank from (select user_id, dense_rank() over (partition by score order by score desc) as rank from scores) ranked where rank <= 2",
        "select user_id, sum(score) over (partition by score order by score desc, user_id asc) as rank from scores",
        "select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores group by user_id",
        "select user_id, row_number() over (partition by score order by score desc, user_id asc) as user_id from scores",
        "select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores qualify rank = 2",
        "select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores qualify rank > 2",
        "select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores qualify rank between 1 and 2",
        "select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores qualify rank <= 0",
        "select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores qualify score <= 2",
        "select user_id, rank from (select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores) ranked where rank = 2",
        "select user_id, rank from (select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores) ranked where rank > 2",
        "select user_id, rank from (select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores) ranked where rank between 1 and 2",
        "select user_id, rank from (select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores) ranked where rank <= 0",
        "select user_id, rank from (select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores) ranked where score <= 2",
        "select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores union select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores",
        "select s.user_id, row_number() over (partition by s.score order by s.score desc, s.user_id asc) as rank from scores s join accounts a on s.user_id = a.account_id",
    ] {
        let error = validate_supported_analytic_row_number_sql(sql, &catalog).unwrap_err();

        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { .. }),
            "{error}"
        );
    }
}

#[test]
fn row_number_sql_rejects_nullable_partition_or_order_columns() {
    let mut catalog = scores_catalog();
    let score = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "score")
        .unwrap();
    score.nullable = true;
    let schema_fingerprint =
        SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;

    let error = validate_supported_analytic_row_number_sql(
        "select user_id, row_number() over (partition by score order by score desc, user_id asc) as rank from scores",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn filter_project_union_distinct_same_relation_lowers_to_filter_project_plan() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, score from scores where score > 0 union distinct select user_id, score from scores where score >= 10",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project execution");
    };
    assert_eq!(supported.input_relation_id, "scores");
    assert!(supported
        .predicate_expr
        .as_ref()
        .is_some_and(RowPredicateExpr::contains_or));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_union_distinct_unfiltered_branch_lowers_to_unfiltered_projection() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, score from scores union select user_id, score from scores where score > 0",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project execution");
    };
    assert!(supported.predicate_expr.is_none());
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_intersect_distinct_same_relation_lowers_to_filter_project_plan() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, score from scores where score > 0 intersect distinct select user_id, score from scores where score >= 10",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project execution");
    };
    assert_eq!(supported.input_relation_id, "scores");
    assert!(matches!(
        supported.predicate_expr.as_ref(),
        Some(RowPredicateExpr::And { .. })
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_except_distinct_filtered_left_lowers_to_left_and_not_right() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, score from scores where score > 0 except distinct select user_id, score from scores where score >= 10",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project execution");
    };
    assert_eq!(supported.input_relation_id, "scores");
    let Some(RowPredicateExpr::And { left, right }) = supported.predicate_expr.as_ref() else {
        panic!("expected left predicate AND negated right predicate");
    };
    assert!(matches!(
        left.as_ref(),
        RowPredicateExpr::Atom { predicate }
            if predicate.column_id == "score" && predicate.op == PredicateOp::Gt && predicate.literal == json!(0)
    ));
    assert!(matches!(
        right.as_ref(),
        RowPredicateExpr::Atom { predicate }
            if predicate.column_id == "score" && predicate.op == PredicateOp::Lt && predicate.literal == json!(10)
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_except_distinct_unfiltered_left_lowers_to_not_right() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, score from scores except select user_id, score from scores where score >= 10",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project execution");
    };
    assert!(matches!(
        supported.predicate_expr.as_ref(),
        Some(RowPredicateExpr::Atom { predicate })
            if predicate.column_id == "score" && predicate.op == PredicateOp::Lt && predicate.literal == json!(10)
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_unsupported_set_ops_fail_closed() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();
    let cases = [
        "select user_id, score from scores union all select user_id, score from scores",
        "select user_id, score from scores intersect all select user_id, score from scores",
        "select user_id, score from scores except all select user_id, score from scores where score > 0",
        "select user_id, score from scores intersect select user_id, score from scores where score > 0",
        "select user_id, score from scores intersect select user_id, score + 1 as score from scores where score > 0",
        "select user_id, score from scores where score > 0 intersect select account_id, tier from accounts where tier = 'gold'",
        "select user_id, score from scores where score > 0 except select user_id, score from scores",
        "select user_id, score from scores where score > 0 except select user_id, score + 1 as score from scores where score >= 10",
        "select user_id, score from scores where score > 0 except select account_id, tier from accounts where tier = 'gold'",
        "select user_id, score from scores union select user_id, score + 1 as score from scores",
    ];

    for sql in cases {
        let error =
            lower_supported_filter_project_sql_to_logical_plan(sql, &catalog, &output_schema)
                .unwrap_err();
        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { .. }),
            "expected fail-closed unsupported admission for SQL `{sql}`, got `{error}`"
        );
    }
}

#[test]
fn filter_project_sql_accepts_parenthesized_select() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "(select user_id, score from scores where score > 0)",
        &catalog,
        &output_schema,
    )
    .unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::FilterProject { .. }
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn parenthesized_select_cannot_hide_order_by() {
    let catalog = scores_catalog();
    let catalogs = std::slice::from_ref(&catalog);
    let schema = scores_projection_output_schema();
    let select = "SELECT user_id, score FROM scores WHERE score > 0";
    for sql in [
        format!("({select} ORDER BY score DESC)"),
        format!("(({select} ORDER BY score DESC))"),
    ] {
        let err = lower_supported_sql_to_logical_plan(&sql, catalogs, &schema).unwrap_err();
        assert!(matches!(err, ViewPlanError::UnsupportedShape { .. }));
        assert!(err.to_string().contains("ORDER BY"), "{sql}: {err}");
    }

    let plan = validate_supported_filter_project_sql(
        &format!("({select}) ORDER BY score DESC LIMIT 2"),
        &catalog,
    )
    .unwrap();
    let top_k = plan.top_k.unwrap();
    assert!(top_k.descending);
    assert_eq!(top_k.limit, 2);
}

#[test]
fn filter_project_sql_accepts_identity_cte_source_filters() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "with score_source as (select * from scores where score > 0) select user_id, score from score_source where user_id <> 'bob'",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    let predicate_expr = supported
        .predicate_expr
        .as_ref()
        .expect("CTE and outer WHERE filters should lower to runtime predicate");
    assert_eq!(predicate_expr.leaf_predicates().len(), 2);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn anonymous_derived_inputs_keep_their_own_scope() {
    let catalog = scores_catalog();
    let catalogs = std::slice::from_ref(&catalog);
    let mut bag = scores_projection_output_schema();
    bag.primary_key.clear();
    for sql in [
        "select user_id, score from (select user_id, score from scores)",
        "select d.user_id, d.score from (select user_id, score from scores) d",
        "select \"d\".user_id, \"d\".score from (select user_id, score from scores) as \"d\"",
        "select user_id, score from (select user_id, score from (select user_id, score from scores))",
    ] {
        let plan = lower_supported_sql_to_logical_plan(sql, catalogs, &bag)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(plan.view_sql, sql);
        assert!(matches!(&plan.execution, VelorixLogicalViewExecutionV1::TypedMap { .. }));
        validate_logical_view_plan(&plan).unwrap();
    }
    for sql in [
        "select scores.user_id, scores.score from (select user_id, score from scores)",
        "select scan_0.user_id, scan_0.score from (select user_id, score from scores)",
        "select missing.user_id, missing.score from (select user_id, score from scores)",
        "select user_id, score from (select user_id, user_id, score from scores)",
        "select wrong.user_id, wrong.score from (select user_id, score from scores) d",
        "select scores.* from (select user_id, score from scores)",
    ] {
        assert!(
            lower_supported_sql_to_logical_plan(sql, catalogs, &bag).is_err(),
            "{sql}"
        );
    }
    let sql = "select user_id, score from (select user_id, score from scores)";
    let mut wrong_schema = bag.clone();
    wrong_schema.columns[1].data_type = SqlDataType::Utf8;
    assert!(lower_supported_sql_to_logical_plan(sql, catalogs, &wrong_schema).is_err());
    let output = scores_output_schema();
    let sql = "select user_id, sum(score) as sum, count(*) as count from (select * from scores src where src.score > 0) where user_id <> 'bob' group by user_id";
    let plan = lower_supported_sql_to_logical_plan(sql, catalogs, &output).unwrap();
    assert_eq!(plan.view_sql, sql);
    assert!(matches!(
        &plan.execution,
        VelorixLogicalViewExecutionV1::SingleKeySumCount { .. }
    ));
    validate_logical_view_plan(&plan).unwrap();
    for sql in [
        "select scores.user_id, sum(score) as sum, count(*) as count from (select * from scores) group by scores.user_id",
        "select scan_0.user_id, sum(score) as sum, count(*) as count from (select * from scores) group by scan_0.user_id",
        "select user_id, sum(score) as sum, count(*) as count from (select user_id, user_id, score from scores) group by user_id",
        "select user_id, sum(score) as sum, count(*) as count from (select * from scores) group by user_id having sum(scores.score) > 0",
        "select user_id, sum(score) as sum, count(*) as count from (select * from scores) group by user_id order by scores.user_id",
        "select scores.*, sum(score) as sum, count(*) as count from (select * from scores) group by user_id",
    ] {
        assert!(lower_supported_sql_to_logical_plan(sql, catalogs, &output).is_err(), "{sql}");
    }
}

#[test]
fn filter_project_sql_accepts_derived_table_source_filters() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, score from (select * from scores where score > 0) s where s.user_id <> 'bob'",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    let predicate_expr = supported
        .predicate_expr
        .as_ref()
        .expect("derived table and outer WHERE filters should lower to runtime predicate");
    assert_eq!(predicate_expr.leaf_predicates().len(), 2);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn subquery_admission_uses_existing_relational_nodes_or_fails_closed() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();
    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, score from (select * from scores where score > 0) s where s.user_id <> 'bob'",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();
    assert!(plan.nodes.iter().all(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::RelationScan { .. }
            | VelorixLogicalViewPlanNodeV1::Filter { .. }
            | VelorixLogicalViewPlanNodeV1::Project { .. }
            | VelorixLogicalViewPlanNodeV1::Output { .. }
    )));
    validate_logical_view_plan(&plan).unwrap();

    for sql in [
        "select user_id, score from scores where score > (select max(score) from scores)",
        "select s.user_id, s.score from scores s where exists (select 1 from scores t where t.user_id = s.user_id)",
        "select user_id, score from (select user_id, max(score) as score from scores group by user_id) s",
    ] {
        assert!(matches!(
            lower_supported_sql_to_logical_plan(
                sql,
                std::slice::from_ref(&catalog),
                &output_schema,
            ),
            Err(ViewPlanError::UnsupportedShape { .. })
        ));
    }
}

#[test]
fn nullable_membership_uses_keyless_typed_maps_and_rejects_nullable_anti_join() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();
    for sql in [
        "select user_id, score from scores where score in (1, null)",
        "select user_id, score from scores where score not in (1, null)",
    ] {
        let error = lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &output_schema,
        )
        .unwrap_err();
        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
        assert!(
            error.to_string().contains("empty primary key"),
            "{sql}: {error}"
        );
        let mut keyless = output_schema.clone();
        keyless.primary_key.clear();
        let plan =
            lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &keyless)
                .unwrap();
        assert!(matches!(
            plan.execution,
            VelorixLogicalViewExecutionV1::TypedMap { .. }
        ));
    }

    let mut nullable_scores = scores_catalog();
    nullable_scores.relation_schema.columns[1].nullable = true;
    let fingerprint =
        SchemaFingerprintV1::for_relation_schema(&nullable_scores.relation_schema).unwrap();
    nullable_scores.schema_fingerprint = fingerprint.clone();
    nullable_scores.incremental_relation.schema_fingerprint = fingerprint;
    let mut nullable_output = scores_projection_output_schema();
    nullable_output.columns[1].nullable = true;
    for sql in [
        "select user_id, score from scores where score in (1, 2)",
        "select user_id, score from scores where score not in (1, 2)",
    ] {
        let error = lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&nullable_scores),
            &nullable_output,
        )
        .unwrap_err();
        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
        assert!(
            error.to_string().contains("empty primary key"),
            "{sql}: {error}"
        );
        let mut keyless = nullable_output.clone();
        keyless.primary_key.clear();
        let plan = lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&nullable_scores),
            &keyless,
        )
        .unwrap();
        assert!(matches!(
            plan.execution,
            VelorixLogicalViewExecutionV1::TypedMap { .. }
        ));
    }

    let mut nullable_accounts = accounts_catalog();
    nullable_accounts.relation_schema.columns[1].nullable = true;
    let fingerprint =
        SchemaFingerprintV1::for_relation_schema(&nullable_accounts.relation_schema).unwrap();
    nullable_accounts.schema_fingerprint = fingerprint.clone();
    nullable_accounts.incremental_relation.schema_fingerprint = fingerprint;
    // Phase 7.3: nullable IN is admitted (NULL probe never matches in the
    // semi-join), while nullable NOT IN stays fail-closed until null-aware
    // anti-join semantics exist.
    let in_plan = lower_supported_sql_to_logical_plan(
        "select s.user_id, s.score from scores s where s.score in (select a.limit from accounts a)",
        &[catalog.clone(), nullable_accounts.clone()],
        &output_schema,
    )
    .expect("nullable IN must decorrelate to a semi-join");
    let VelorixLogicalViewExecutionV1::TwoInputSemiAntiJoinProject { plan } = &in_plan.execution
    else {
        panic!("expected semi-join plan for nullable IN");
    };
    assert_eq!(plan.join_kind, SupportedSemiAntiJoinKindV1::Semi);
    assert!(matches!(
        lower_supported_sql_to_logical_plan(
            "select s.user_id, s.score from scores s where s.score not in (select a.limit from accounts a)",
            &[catalog.clone(), nullable_accounts.clone()],
            &output_schema,
        ),
        Err(ViewPlanError::UnsupportedShape { .. })
    ));
}

#[test]
fn filter_project_sql_accepts_source_projection_aliases() {
    let catalog = scores_catalog();
    let mut output_schema = scores_projection_output_schema();
    output_schema.columns[0].name = "id".to_string();
    output_schema.columns[1].name = "points".to_string();
    output_schema.primary_key = vec!["id".to_string()];

    for sql in [
        "with src as (select user_id as id, score as points from scores where score > 0) select id, points from src where id <> 'bob'",
        "select s.id, s.points from (select user_id as id, score as points from scores where score > 0) s where s.id <> 'bob'",
    ] {
        let plan = lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &output_schema,
        )
        .unwrap();

        let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution
        else {
            panic!("expected filter/project runtime execution for SQL `{sql}`");
        };
        assert_eq!(supported.key_column_id, "user_id");
        assert_eq!(supported.output_key_column_id, "id");
        assert_eq!(supported.value_columns.len(), 1);
        assert_eq!(supported.value_columns[0].input_column_id, "score");
        assert_eq!(supported.value_columns[0].output_column_id, "points");
        let predicate_expr = supported
            .predicate_expr
            .as_ref()
            .expect("source and outer filters should lower");
        assert_eq!(predicate_expr.leaf_predicates().len(), 2);
        validate_logical_view_plan(&plan).unwrap();
    }
}

#[test]
fn filter_project_sql_accepts_source_projection_alias_scalar_predicates() {
    let catalog = scores_catalog();
    let mut output_schema = scores_projection_output_schema();
    output_schema.columns[0].name = "id".to_string();
    output_schema.columns[1].name = "points".to_string();
    output_schema.primary_key = vec!["id".to_string()];

    let plan = lower_supported_sql_to_logical_plan(
        "with src as (select user_id as id, score as points from scores) select id, points from src where points + 1 > 10 and id <> 'bob'",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    let Some(RowPredicateExpr::And { left, right }) = supported.predicate_expr.as_ref() else {
        panic!("expected combined predicate expression");
    };
    assert!(matches!(
        left.as_ref(),
        RowPredicateExpr::ScalarInt64Comparison {
            comparison_op: PredicateOp::Gt,
            ..
        }
    ));
    assert!(matches!(
        right.as_ref(),
        RowPredicateExpr::Atom { predicate }
            if predicate.column_id == "user_id" && predicate.op == PredicateOp::NotEq
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_accepts_source_projection_alias_expression_predicates() {
    let catalog = scores_with_adjustment_catalog();
    let mut output_schema = scores_projection_output_schema();
    output_schema.columns[0].name = "id".to_string();
    output_schema.columns[1].name = "points".to_string();
    output_schema.primary_key = vec!["id".to_string()];

    let plan = lower_supported_sql_to_logical_plan(
        "with src as (select user_id as id, score as points, user_id_adjustment as adj from scores) select id, points from src where points + adj > 10",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    assert!(matches!(
        supported.predicate_expr.as_ref(),
        Some(RowPredicateExpr::ScalarInt64ExpressionComparison {
            comparison_op: PredicateOp::Gt,
            left,
            right,
        }) if matches!(
            left.as_ref(),
            SupportedProjectionExpr::BinaryInt64 { .. }
        ) && matches!(
            right.as_ref(),
            SupportedProjectionExpr::LiteralInt64 { value: 10 }
        )
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_rejects_source_projection_alias_edges() {
    let catalog = scores_catalog();
    let mut output_schema = scores_projection_output_schema();
    output_schema.columns[0].name = "id".to_string();
    output_schema.columns[1].name = "points".to_string();
    output_schema.primary_key = vec!["id".to_string()];

    for sql in [
        "with src as (select user_id as id, score + 1 as points from scores) select id, points from src",
        "with src as (select user_id as id, score as id from scores) select id, points from src",
        "with src as (select user_id as score, score from scores) select score, score from src",
        "with src as (select user_id as id from scores) select id, points from src",
        "with src as (select user_id as id, score as points from (select * from scores) nested) select id, points from src",
        "with src as (select user_id as id, score as points from scores join accounts on user_id = account_id) select id, points from src",
        "with src as (select user_id as id, score + 1 as points from scores) select id, points from src where points > 10",
        "with src as (select user_id as id, score as points from scores) select id, points from src where score + 1 > 10",
        "with src as (select user_id as id, score as points from scores) select id, points from src where points + 1 > id",
        "with src as (select user_id as id, score as points from scores) select id, points from src where case when points > 0 then points else 0 end > 10",
        "with src as (select user_id as id, score as points from scores) select id, points from src where if(points > 0, points, 0) > 10",
    ] {
        let error = lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &output_schema,
        )
        .unwrap_err();

        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { .. }),
            "expected unsupported admission for SQL `{sql}`, got `{error}`"
        );
    }
}

#[test]
fn filter_project_sql_accepts_inner_source_alias_filters() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let cte_plan = lower_supported_sql_to_logical_plan(
        "with score_source as (select * from scores src where src.score > 0) select user_id, score from score_source where user_id <> 'bob'",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();
    let derived_plan = lower_supported_sql_to_logical_plan(
        "select user_id, score from (select * from scores src where src.score > 0) s where s.user_id <> 'bob'",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    for plan in [cte_plan, derived_plan] {
        let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution
        else {
            panic!("expected filter/project runtime execution");
        };
        assert_eq!(
            supported
                .predicate_expr
                .as_ref()
                .expect("source and outer filters should lower")
                .leaf_predicates()
                .len(),
            2
        );
        validate_logical_view_plan(&plan).unwrap();
    }
}

#[test]
fn single_key_aggregate_sql_accepts_matching_aggregate_filter_predicates() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) filter (where score > 5) as sum, count(*) filter (where score > 5) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    // An aggregate FILTER is evaluated after the group has been retained;
    // lowering it into the source predicate would incorrectly drop groups
    // whose aggregate has no qualifying contributions.
    assert!(supported.predicate_expr.is_none());
    let filter = supported
        .aggregate_filter_exprs
        .get("sum")
        .expect("aggregate FILTER should remain per-output");
    let leaves = filter.leaf_predicates();
    assert_eq!(leaves.len(), 1);
    assert_eq!(leaves[0].column_id, "score");
    assert_eq!(leaves[0].op, PredicateOp::Gt);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_mixed_aggregate_filter_predicates() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) filter (where score > 5) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert!(supported.predicate_expr.is_none());
    assert_eq!(supported.aggregate_filter_exprs.len(), 1);
    assert!(supported.aggregate_filter_exprs.contains_key("sum"));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_different_aggregate_filter_predicates() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) filter (where score > 5) as sum, count(*) filter (where score <= 5) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert!(supported.predicate_expr.is_none());
    assert_eq!(supported.aggregate_filter_exprs.len(), 2);
    assert!(supported.aggregate_filter_exprs.contains_key("sum"));
    assert!(supported.aggregate_filter_exprs.contains_key("count"));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_filtered_count_distinct_with_mixed_filters() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) filter (where score > 5) as sum, count(distinct score) filter (where score > 0) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert!(supported.predicate_expr.is_none());
    assert_eq!(
        supported.aggregate_outputs[1].function,
        LogicalPlanAggregateFunctionV1::CountDistinct
    );
    assert_eq!(supported.aggregate_filter_exprs.len(), 2);
    assert!(supported.aggregate_filter_exprs.contains_key("sum"));
    assert!(supported.aggregate_filter_exprs.contains_key("count"));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_mixed_filters_preserve_nullable_count_column_and_count_star() {
    let mut catalog = scores_catalog();
    catalog.relation_schema.columns[1].nullable = true;
    catalog.schema_fingerprint =
        SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
    catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
    let sql = "select user_id, avg(score) filter (where score > 0) as mean, count(score) filter (where score > 10) as n, count(*) as all_rows from scores where score > -5 group by user_id";
    let plan = validate_supported_view_sql(sql, &catalog).unwrap();
    assert!(plan.predicate_expr.is_some());
    assert_eq!(plan.aggregate_filter_exprs.len(), 2);
    assert!(plan.aggregate_filter_exprs.contains_key("mean"));
    assert!(plan.aggregate_filter_exprs.contains_key("n"));
    let count = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "n")
        .unwrap();
    assert_eq!(count.function, LogicalPlanAggregateFunctionV1::Count);
    assert_eq!(count.input_column_id.as_deref(), Some("score"));
    let count_star = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "all_rows")
        .unwrap();
    assert_eq!(count_star.function, LogicalPlanAggregateFunctionV1::Count);
    assert!(count_star.input_column_id.is_none());
}

#[test]
fn single_key_aggregate_sql_accepts_mixed_min_max_avg_filters() {
    let catalog = scores_catalog();
    let output_schema = scores_min_max_avg_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, min(score) filter (where score > 0) as min_pos, max(score) filter (where score <= 0) as max_nonpos, avg(score) filter (where score > 10) as avg_hi from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert!(supported.predicate_expr.is_none());
    assert_eq!(supported.aggregate_outputs.len(), 3);
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Min
            && aggregate.input_column_id.as_deref() == Some("score")
            && aggregate.output_column_id == "min_pos"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Max
            && aggregate.input_column_id.as_deref() == Some("score")
            && aggregate.output_column_id == "max_nonpos"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Avg
            && aggregate.input_column_id.as_deref() == Some("score")
            && aggregate.output_column_id == "avg_hi"
    }));
    assert_eq!(supported.aggregate_filter_exprs.len(), 3);
    assert!(supported.aggregate_filter_exprs.contains_key("min_pos"));
    assert!(supported.aggregate_filter_exprs.contains_key("max_nonpos"));
    assert!(supported.aggregate_filter_exprs.contains_key("avg_hi"));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_mixed_aggregate_filters_with_having_and_top_k() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) filter (where score > 5) as sum, count(*) as count from scores group by user_id having sum > 0 order by sum desc limit 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert!(supported.predicate_expr.is_none());
    assert_eq!(supported.aggregate_filter_exprs.len(), 1);
    assert!(supported.aggregate_filter_exprs.contains_key("sum"));
    assert!(supported.having_expr.is_some());
    assert_eq!(
        supported.top_k.as_ref().unwrap().order_output_column_id,
        "sum"
    );
    assert_eq!(supported.top_k.as_ref().unwrap().offset, 0);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_order_by_limit_offset_top_k() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores where score > 0 group by user_id order by sum desc, user_id asc limit 2 offset 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    let top_k = supported.top_k.as_ref().unwrap();
    assert_eq!(top_k.order_output_column_id, "sum");
    assert_eq!(
        top_k.tie_breaker_output_column_id.as_deref(),
        Some("user_id")
    );
    assert!(top_k.descending);
    assert_eq!(top_k.limit, 2);
    assert_eq!(top_k.offset, 1);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_rejects_unsupported_limit_offset_shapes() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();
    let cases = [
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id order by sum desc limit 2 offset delta",
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id order by sum desc limit 2 offset -1",
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id order by sum desc limit 1, 2",
    ];

    for sql in cases {
        let error =
            lower_supported_view_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap_err();

        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { .. }),
            "expected fail-closed unsupported admission for SQL `{sql}`, got `{error}`"
        );
    }
}

#[test]
fn filtered_single_key_sum_count_sql_admits_or_without_fake_filter_node() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores where score > 0 or score = -3 group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert!(supported
        .predicate_expr
        .as_ref()
        .is_some_and(RowPredicateExpr::contains_or));
    assert!(!plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { .. })));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_in_and_not_in_predicates() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores where score in (1, 2, 3) and score not in (-1, -2) group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    let predicate = supported
        .predicate_expr
        .as_ref()
        .expect("WHERE should be admitted");
    assert!(predicate.contains_or());
    let leaves = predicate.leaf_predicates();
    assert_eq!(leaves.len(), 5);
    assert_eq!(leaves[0].op, PredicateOp::Eq);
    assert_eq!(leaves[3].op, PredicateOp::NotEq);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_like_and_not_like_predicates() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores where user_id like 'a%' and user_id not like 'admin_%' group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    let leaves = supported
        .predicate_expr
        .as_ref()
        .expect("WHERE should be admitted")
        .leaf_predicates();
    assert_eq!(leaves.len(), 2);
    assert_eq!(leaves[0].op, PredicateOp::Like);
    assert_eq!(leaves[1].op, PredicateOp::NotLike);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_scalar_expression_predicate() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, sum(score) as sum, count(*) as count from scores where 10 < score + 1 group by user_id",
        &catalog,
    )
    .unwrap();

    let Some(RowPredicateExpr::ScalarInt64Comparison {
        comparison_op,
        literal,
        ..
    }) = plan.predicate_expr.as_ref()
    else {
        panic!("expected scalar Int64 predicate expression");
    };
    assert_eq!(*comparison_op, PredicateOp::Gt);
    assert_eq!(*literal, json!(10));
    assert!(plan.predicate.is_none());
}

#[test]
fn single_key_aggregate_sql_accepts_is_not_null_predicates() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores where user_id is not null and score is not null group by user_id having sum(score) is not null",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    let leaves = supported
        .predicate_expr
        .as_ref()
        .expect("WHERE should be admitted")
        .leaf_predicates();
    assert_eq!(leaves.len(), 2);
    assert_eq!(leaves[0].op, PredicateOp::IsNotNull);
    assert_eq!(leaves[1].op, PredicateOp::IsNotNull);
    assert_eq!(
        supported
            .having_expr
            .as_ref()
            .expect("HAVING should be admitted")
            .leaf_predicates()[0]
            .op,
        PredicateOp::IsNotNull
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_is_distinct_from_predicates() {
    let mut catalog = scores_catalog();
    let score = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "score")
        .unwrap();
    score.nullable = true;
    let schema_fingerprint =
        SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(coalesce(score, 0)) as sum, count(*) as count from scores where (score is distinct from 0) or (score is not distinct from null) group by user_id having count(*) is not distinct from 0",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    let leaves = supported
        .predicate_expr
        .as_ref()
        .expect("WHERE should be admitted")
        .leaf_predicates();
    assert_eq!(leaves[0].op, PredicateOp::IsDistinctFrom);
    assert_eq!(leaves[1].op, PredicateOp::IsNotDistinctFrom);
    assert_eq!(
        supported
            .having_expr
            .as_ref()
            .expect("HAVING should be admitted")
            .leaf_predicates()[0]
            .op,
        PredicateOp::IsNotDistinctFrom
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_lowers_having_to_post_aggregate_filter() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id having sum(score) between 11 and 99 and count(*) between 2 and 9",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    let having = supported
        .having
        .as_ref()
        .expect("HAVING should be admitted");
    assert_eq!(having.output_column_id, "sum");
    assert_eq!(having.op, PredicateOp::GtEq);
    assert_eq!(having.literal, json!(11));
    assert_eq!(
        supported
            .having_expr
            .as_ref()
            .expect("HAVING expression should be admitted")
            .leaf_predicates()
            .len(),
        4
    );
    assert_eq!(
        plan.nodes
            .iter()
            .filter(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { input, .. } if input.starts_with("aggregate_sum_count") || input.starts_with("filter_aggregate")))
            .count(),
        4
    );
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Filter { input, predicate, .. }
            if input == "aggregate_sum_count" && predicate.column.column_id == "sum"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_admits_or_having_without_fake_filter_node() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id having sum(score) > 10 or count(*) = 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert!(supported
        .having_expr
        .as_ref()
        .is_some_and(AggregateOutputPredicateExpr::contains_or));
    assert!(!plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Filter { input, .. } if input.starts_with("aggregate_sum_count")
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filtered_projected_single_key_aggregate_sql_lowers_to_projected_accumulators() {
    let catalog = scores_catalog();
    let output_schema = scores_projected_stats_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as total_score, count(*) as score_events, avg(score) as average_score from scores where score > 0 group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    assert!(plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { .. })));
    let aggregate = plan
        .nodes
        .iter()
        .find_map(|node| match node {
            VelorixLogicalViewPlanNodeV1::Aggregate { accumulators, .. } => Some(accumulators),
            _ => None,
        })
        .expect("filtered aggregate plan should include aggregate node");
    assert!(aggregate.iter().any(|acc| {
        acc.function == LogicalPlanAggregateFunctionV1::Sum && acc.output_column_id == "total_score"
    }));
    assert!(aggregate.iter().any(|acc| {
        acc.function == LogicalPlanAggregateFunctionV1::Count
            && acc.output_column_id == "score_events"
    }));
    assert!(aggregate.iter().any(|acc| {
        acc.function == LogicalPlanAggregateFunctionV1::Avg
            && acc.output_column_id == "average_score"
    }));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_multiple_raw_int64_input_columns() {
    let catalog = scores_with_adjustment_catalog();
    let output_schema = scores_multi_input_stats_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum_score, min(user_id_adjustment) as min_adj, max(user_id_adjustment) as max_adj, avg(user_id_adjustment) as avg_adj, count(user_id_adjustment) as count_adj from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(supported.sum_value_column_id, "score");
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Sum
            && aggregate.input_column_id.as_deref() == Some("score")
            && aggregate.output_column_id == "sum_score"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Min
            && aggregate.input_column_id.as_deref() == Some("user_id_adjustment")
            && aggregate.output_column_id == "min_adj"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Max
            && aggregate.input_column_id.as_deref() == Some("user_id_adjustment")
            && aggregate.output_column_id == "max_adj"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Avg
            && aggregate.input_column_id.as_deref() == Some("user_id_adjustment")
            && aggregate.output_column_id == "avg_adj"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Count
            && aggregate.output_column_id == "count_adj"
    }));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_lowers_count_only_projection() {
    let catalog = scores_catalog();
    let output_schema = scores_count_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(supported.sum_value_column_id, "score");
    assert_eq!(supported.aggregate_outputs.len(), 1);
    assert_eq!(
        supported.aggregate_outputs[0].function,
        LogicalPlanAggregateFunctionV1::Count
    );
    assert_eq!(supported.aggregate_outputs[0].output_column_id, "count");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_lowers_non_null_column_count_projection() {
    let catalog = scores_catalog();
    let output_schema = scores_count_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, count(user_id) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(supported.aggregate_outputs.len(), 1);
    assert_eq!(
        supported.aggregate_outputs[0].function,
        LogicalPlanAggregateFunctionV1::Count
    );
    assert_eq!(supported.aggregate_outputs[0].input_column_id, None);
    assert_eq!(supported.aggregate_outputs[0].output_column_id, "count");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_lowers_nullable_column_count_projection() {
    let mut catalog = scores_catalog();
    let score = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "score")
        .unwrap();
    score.nullable = true;
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("nullable score catalog should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;
    let output_schema = scores_count_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, count(score) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(supported.aggregate_outputs.len(), 1);
    assert_eq!(
        supported.aggregate_outputs[0].function,
        LogicalPlanAggregateFunctionV1::Count
    );
    assert_eq!(
        supported.aggregate_outputs[0].input_column_id.as_deref(),
        Some("score")
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_lowers_count_distinct_projection() {
    let catalog = scores_catalog();
    let output_schema = scores_count_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, count(distinct score) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(supported.sum_value_column_id, "score");
    assert_eq!(supported.aggregate_outputs.len(), 1);
    assert_eq!(
        supported.aggregate_outputs[0].function,
        LogicalPlanAggregateFunctionV1::CountDistinct
    );
    assert_eq!(
        supported.aggregate_outputs[0].input_column_id.as_deref(),
        Some("score")
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_binds_having_count_distinct_function_to_projected_output() {
    let catalog = scores_catalog();
    let mut output_schema = scores_output_schema();
    output_schema.columns[2].name = "distinct_scores".to_string();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(distinct score) as distinct_scores from scores group by user_id having count(distinct score) > 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(
        supported.aggregate_outputs[1].function,
        LogicalPlanAggregateFunctionV1::CountDistinct
    );
    assert_eq!(
        supported.aggregate_outputs[1].output_column_id,
        "distinct_scores"
    );
    assert_eq!(
        supported
            .having_expr
            .as_ref()
            .expect("HAVING expression should be admitted")
            .leaf_predicates()[0]
            .output_column_id,
        "distinct_scores"
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_filtered_count_distinct_function_having() {
    let catalog = scores_catalog();
    let output_schema = RelationSchema {
        relation_id: "scores_by_user_distinct".to_string(),
        relation_name: "scores_by_user_distinct".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint: "scores-by-user-distinct-v1".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "filtered_distinct_scores".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "distinct_scores".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    };

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, count(distinct score) filter (where score > 5) as filtered_distinct_scores, count(distinct score) as distinct_scores from scores group by user_id having count(distinct score) filter (where score > 5) > 1",
        &catalog,
        &output_schema,
    )
    .unwrap();
    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(
        supported
            .having_expr
            .as_ref()
            .expect("filtered function HAVING should be admitted")
            .leaf_predicates()[0]
            .output_column_id,
        "filtered_distinct_scores"
    );

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, count(distinct score) filter (where score > 5) as filtered_distinct_scores, count(distinct score) as distinct_scores from scores group by user_id having filtered_distinct_scores > 1",
        &catalog,
        &output_schema,
    )
    .unwrap();
    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(
        supported
            .having_expr
            .as_ref()
            .expect("alias HAVING should be admitted")
            .leaf_predicates()[0]
            .output_column_id,
        "filtered_distinct_scores"
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_rejects_non_matching_filtered_function_having() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "select user_id, count(distinct score) filter (where score > 5) as filtered_distinct_scores from scores group by user_id having count(distinct score) filter (where score > 0) > 1",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn single_key_aggregate_sql_accepts_identity_cte_source() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "with score_source as (select * from scores) select user_id, sum(score) as sum, count(*) as count from score_source group by user_id",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(supported.input_relation_id, "scores");
    assert_eq!(supported.group_key_column_id, "user_id");
    assert_eq!(supported.sum_value_column_id, "score");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_lowers_cte_source_filter_to_runtime_predicate() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "with score_source as (select * from scores where score > 0) select user_id, sum(score) as sum, count(*) as count from score_source group by user_id",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(supported.input_relation_id, "scores");
    assert!(supported.predicate_expr.is_some());
    assert_eq!(
        supported
            .predicate_expr
            .as_ref()
            .expect("CTE filter should lower to runtime predicate")
            .leaf_predicates()
            .len(),
        1
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_derived_table_source_filter() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from (select * from scores where score > 0) s where s.user_id <> 'bob' group by s.user_id",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    let predicates = supported
        .predicate_expr
        .as_ref()
        .expect("derived table and outer WHERE filters should lower to runtime predicate")
        .leaf_predicates();
    assert_eq!(predicates.len(), 2);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_inner_source_alias_filters() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let cte_plan = lower_supported_sql_to_logical_plan(
        "with score_source as (select * from scores src where src.score > 0) select user_id, sum(score) as sum, count(*) as count from score_source group by user_id",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();
    let derived_plan = lower_supported_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from (select * from scores src where src.score > 0) s where s.user_id <> 'bob' group by s.user_id",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: cte } = &cte_plan.execution else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(
        cte.predicate_expr
            .as_ref()
            .expect("CTE source filter should lower")
            .leaf_predicates()
            .len(),
        1
    );
    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: derived } =
        &derived_plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(
        derived
            .predicate_expr
            .as_ref()
            .expect("derived source and outer filters should lower")
            .leaf_predicates()
            .len(),
        2
    );
    validate_logical_view_plan(&cte_plan).unwrap();
    validate_logical_view_plan(&derived_plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_combines_cte_source_and_outer_where_predicates() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "with score_source as (select * from scores where score > 0) select user_id, sum(score) as sum, count(*) as count from score_source where user_id <> 'bob' group by user_id",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    let predicate_expr = supported
        .predicate_expr
        .as_ref()
        .expect("CTE and outer WHERE filters should lower to runtime predicate");
    assert_eq!(predicate_expr.leaf_predicates().len(), 2);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_lowers_to_hashed_logical_view_plan() {
    let orders = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[orders, accounts],
        &output_schema,
    )
    .unwrap();

    assert_eq!(plan.plan_version, LOGICAL_VIEW_PLAN_VERSION_V2);
    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { .. }
    ));
    assert!(plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::InnerEquiJoin { .. })));
    assert!(plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Aggregate { .. })));
    assert!(plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Output { .. })));
    let implementation = plan.execution_implementation.as_ref().unwrap();
    assert_eq!(
        implementation.implementation_id,
        "velorix-keyed-aggregate-join-specialization-v1"
    );
    assert!(implementation
        .physical_operator_dag_hash
        .starts_with("velorix-physical-operator-dag-sha256-v1:sha256:"));
    assert_eq!(implementation.contract_version, 2);
    assert_eq!(
        implementation.output_codec_id,
        "velorix-materialized-output-v1"
    );
    assert_eq!(
        implementation.output_publication_protocol_id,
        "velorix-durable-output-publication-v1"
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn composite_primary_key_inner_join_lowers_every_key_component() {
    let (scores, accounts) = composite_join_catalogs();
    let sql = "select a.account_tenant_id as tenant_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id and s.tenant_id = a.account_tenant_id group by a.account_tenant_id";
    let plan = lower_supported_join_view_sql_to_logical_plan(
        sql,
        &[scores.clone(), accounts.clone()],
        &composite_join_output_schema(),
    )
    .unwrap();
    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.left_join_key_column_id, "tenant_id");
    assert_eq!(supported.right_join_key_column_id, "account_tenant_id");
    assert_eq!(
        supported.composite_equality,
        Some(SupportedCompositeJoinEqualityV1 {
            schema_version: 1,
            additional_pairs: vec![SupportedJoinKeyPairV1 {
                left_column_id: "user_id".into(),
                right_column_id: "account_id".into(),
            }],
        })
    );
    let join = plan
        .nodes
        .iter()
        .find(|node| matches!(node, VelorixLogicalViewPlanNodeV1::InnerEquiJoin { .. }))
        .unwrap();
    let VelorixLogicalViewPlanNodeV1::InnerEquiJoin {
        composite_equality, ..
    } = join
    else {
        unreachable!()
    };
    assert_eq!(
        composite_equality.as_ref().unwrap().additional_pairs.len(),
        1
    );
    assert_eq!(
        plan.execution_implementation
            .as_ref()
            .unwrap()
            .join_key_codec_id
            .as_deref(),
        Some(COMPOSITE_PK_POSITIONAL_JSON_ARRAY_JOIN_KEY_CODEC_V1)
    );
    validate_logical_view_plan(&plan).unwrap();

    let reordered_sql = "select a.account_tenant_id as tenant_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.tenant_id = a.account_tenant_id and s.user_id = a.account_id group by a.account_tenant_id";
    let reordered = lower_supported_join_view_sql_to_logical_plan(
        reordered_sql,
        &[scores.clone(), accounts.clone()],
        &composite_join_output_schema(),
    )
    .unwrap();
    let plan_json: serde_json::Value = serde_json::to_value(&plan).unwrap();
    let reordered_json: serde_json::Value = serde_json::to_value(&reordered).unwrap();
    assert_eq!(plan_json["execution"], reordered_json["execution"]);
    assert_eq!(plan_json["nodes"], reordered_json["nodes"]);

    let partial = validate_supported_join_view_sql(
        "select a.account_tenant_id as tenant_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.tenant_id = a.account_tenant_id group by a.account_tenant_id",
        &[scores.clone(), accounts.clone()],
    )
    .unwrap();
    assert_eq!(partial.left_join_key_column_id, "tenant_id");
    assert_eq!(partial.right_join_key_column_id, "account_tenant_id");

    let mut incompatible_accounts = accounts;
    let tenant = incompatible_accounts
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "account_tenant_id")
        .unwrap();
    tenant.logical_type = VelorixLogicalTypeV1::Int64;
    tenant.physical_arrow_type = ArrowPhysicalTypeV1::Int64;
    let fingerprint =
        SchemaFingerprintV1::for_relation_schema(&incompatible_accounts.relation_schema).unwrap();
    incompatible_accounts.schema_fingerprint = fingerprint.clone();
    incompatible_accounts
        .incremental_relation
        .schema_fingerprint = fingerprint;
    let error =
        validate_supported_join_view_sql(sql, &[scores, incompatible_accounts]).unwrap_err();
    assert!(error.to_string().contains("identical physical Arrow types"));
}

#[test]
fn join_payload_group_accepts_float_and_decimal_sum_at_admission() {
    let accounts = generic_adapter_catalog(accounts_catalog());
    let sql = "select a.tier as bucket, sum(s.score) as sum from scores s join accounts a on s.user_id = a.account_id group by a.tier";
    let scores = generic_adapter_catalog(scores_catalog());
    assert!(validate_supported_join_view_sql(sql, &[scores.clone(), accounts.clone()]).is_ok());
    for (logical, physical) in [
        (VelorixLogicalTypeV1::Float64, ArrowPhysicalTypeV1::Float64),
        (
            VelorixLogicalTypeV1::Decimal {
                precision: 18,
                scale: 2,
            },
            ArrowPhysicalTypeV1::Decimal128 {
                precision: 18,
                scale: 2,
            },
        ),
    ] {
        let mut input = scores.clone();
        let column = input
            .relation_schema
            .columns
            .iter_mut()
            .find(|column| column.column_id == "score")
            .unwrap();
        column.logical_type = logical;
        column.physical_arrow_type = physical;
        let fingerprint = SchemaFingerprintV1::for_relation_schema(&input.relation_schema).unwrap();
        input.schema_fingerprint = fingerprint.clone();
        input.incremental_relation.schema_fingerprint = fingerprint;
        let result = validate_supported_join_view_sql(sql, &[input, accounts.clone()]);
        assert!(result.is_ok(), "{result:?}");
    }
}

#[test]
fn non_primary_scalar_join_admits_duplicate_key_state_and_rejects_unsafe_keys() {
    let scores = generic_adapter_catalog(scores_catalog());
    let accounts = generic_adapter_catalog(accounts_catalog());
    let sql = "select a.limit as bucket, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.score = a.limit group by a.limit";
    let plan = lower_supported_join_view_sql_to_logical_plan(
        sql,
        &[scores.clone(), accounts.clone()],
        &non_primary_join_output_schema(),
    )
    .unwrap();
    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.left_join_key_column_id, "score");
    assert_eq!(supported.right_join_key_column_id, "limit");
    assert_eq!(supported.composite_equality, None);
    assert_eq!(
        supported.join_key_domain,
        Some(SupportedJoinKeyDomainV1::NonPrimaryNonNullScalarV1)
    );
    assert_eq!(
        plan.execution_implementation
            .as_ref()
            .unwrap()
            .join_key_codec_id
            .as_deref(),
        Some(NON_PRIMARY_NON_NULL_SCALAR_JOIN_KEY_CODEC_V1)
    );
    validate_logical_view_plan(&plan).unwrap();

    let mut nullable_accounts = accounts.clone();
    nullable_accounts
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "limit")
        .unwrap()
        .nullable = true;
    let fingerprint =
        SchemaFingerprintV1::for_relation_schema(&nullable_accounts.relation_schema).unwrap();
    nullable_accounts.schema_fingerprint = fingerprint.clone();
    nullable_accounts.incremental_relation.schema_fingerprint = fingerprint;
    let error =
        validate_supported_join_view_sql(sql, &[scores.clone(), nullable_accounts]).unwrap_err();
    assert!(error.to_string().contains("must be non-null"));

    let error = validate_supported_join_view_sql(
        "select a.limit as bucket, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.delta = a.delta group by a.limit",
        &[scores, accounts],
    )
    .unwrap_err();
    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));

    let mut nested_scores = scores_with_category_catalog();
    let category = nested_scores
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "category")
        .unwrap();
    category.logical_type = VelorixLogicalTypeV1::Array {
        element_type: Box::new(VelorixLogicalTypeV1::Utf8),
    };
    category.physical_arrow_type = ArrowPhysicalTypeV1::List {
        element_type: Box::new(ArrowPhysicalTypeV1::Utf8),
    };
    category.nullable = false;
    let fingerprint =
        SchemaFingerprintV1::for_relation_schema(&nested_scores.relation_schema).unwrap();
    nested_scores.schema_fingerprint = fingerprint.clone();
    nested_scores.incremental_relation.schema_fingerprint = fingerprint;
    let mut nested_accounts = generic_adapter_catalog(accounts_catalog());
    let tier = nested_accounts
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "tier")
        .unwrap();
    tier.logical_type = VelorixLogicalTypeV1::Array {
        element_type: Box::new(VelorixLogicalTypeV1::Utf8),
    };
    tier.physical_arrow_type = ArrowPhysicalTypeV1::List {
        element_type: Box::new(ArrowPhysicalTypeV1::Utf8),
    };
    let fingerprint =
        SchemaFingerprintV1::for_relation_schema(&nested_accounts.relation_schema).unwrap();
    nested_accounts.schema_fingerprint = fingerprint.clone();
    nested_accounts.incremental_relation.schema_fingerprint = fingerprint;
    let error = validate_supported_join_view_sql(
        "select a.tier as bucket, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.category = a.tier group by a.tier",
        &[nested_scores, nested_accounts],
    )
    .unwrap_err();
    assert!(error.to_string().contains("scalar primary-key atom types"));
}

#[test]
fn self_join_uses_canonical_scan_instances_independent_of_sql_aliases() {
    let scores = generic_adapter_catalog(scores_catalog());
    let output = self_join_count_output_schema();
    let lower = |sql: &str| {
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&scores), &output).unwrap()
    };
    let first = lower("select count(*) as count from scores l join scores r on l.score = r.score");
    let renamed =
        lower("select count(*) as count from scores x join scores y on x.score = y.score");
    assert_eq!(first.input_relations.len(), 1);
    assert_eq!(first.nodes, renamed.nodes);
    assert_eq!(first.execution, renamed.execution);
    assert_eq!(
        first.execution_implementation,
        renamed.execution_implementation
    );

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan } = &first.execution else {
        panic!("expected self-join execution");
    };
    assert_eq!(
        plan.left_input_instance_id.as_deref(),
        Some(LEFT_JOIN_INPUT_INSTANCE_ID_V1)
    );
    assert_eq!(
        plan.right_input_instance_id.as_deref(),
        Some(RIGHT_JOIN_INPUT_INSTANCE_ID_V1)
    );
    assert_eq!(
        plan.aggregate_output_identity,
        Some(SupportedAggregateOutputIdentity::Singleton)
    );
    assert_eq!(
        first
            .execution_implementation
            .as_ref()
            .unwrap()
            .input_fanout_protocol_id
            .as_deref(),
        Some(SELF_JOIN_ATOMIC_FANOUT_PROTOCOL_V1)
    );
    let (left_key, right_key) = first
        .nodes
        .iter()
        .find_map(|node| match node {
            VelorixLogicalViewPlanNodeV1::InnerEquiJoin {
                left_key,
                right_key,
                ..
            } => Some((left_key, right_key)),
            _ => None,
        })
        .unwrap();
    assert_eq!(left_key.relation_id, right_key.relation_id);
    assert_eq!(
        left_key.input_instance_id.as_deref(),
        Some(LEFT_JOIN_INPUT_INSTANCE_ID_V1)
    );
    assert_eq!(
        right_key.input_instance_id.as_deref(),
        Some(RIGHT_JOIN_INPUT_INSTANCE_ID_V1)
    );
    validate_logical_view_plan(&first).unwrap();

    let mut missing_instance = first;
    let join = missing_instance
        .nodes
        .iter_mut()
        .find(|node| matches!(node, VelorixLogicalViewPlanNodeV1::InnerEquiJoin { .. }))
        .unwrap();
    let VelorixLogicalViewPlanNodeV1::InnerEquiJoin { left_key, .. } = join else {
        unreachable!()
    };
    left_key.input_instance_id = None;
    assert!(validate_logical_view_plan(&missing_instance).is_err());
}

#[test]
fn self_join_fails_closed_outside_the_atomic_global_count_slice() {
    let scores = generic_adapter_catalog(scores_catalog());
    for sql in [
        "select count(*) as count from scores join scores on scores.score = scores.score",
        "select count(*) as count from scores l join scores r on l.score = r.score where l.score > 0",
        "select l.score, count(*) as count from scores l join scores r on l.score = r.score group by l.score",
        "select sum(l.score) as sum from scores l join scores r on l.score = r.score",
        "select count(*) as count from scores l join scores r on l.user_id = r.user_id",
    ] {
        assert!(validate_supported_join_view_sql(sql, std::slice::from_ref(&scores)).is_err(), "{sql}");
    }
}

#[test]
fn legacy_scalar_join_plan_round_trips_without_changing_bytes_or_identity() {
    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores_catalog(), accounts_catalog()],
        &join_output_schema(),
    )
    .unwrap();
    let bytes = serde_json::to_vec(&plan).unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains("composite_equality"));
    assert!(!String::from_utf8_lossy(&bytes).contains("join_key_domain"));
    assert!(!String::from_utf8_lossy(&bytes).contains("join_key_codec_id"));

    let decoded: VelorixLogicalViewPlanV1 = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
    assert_eq!(decoded.plan_hash, plan.plan_hash);
    assert_eq!(
        decoded.execution_implementation,
        plan.execution_implementation
    );
    assert_eq!(
        logical_view_plan_hash(&decoded).unwrap(),
        plan.plan_hash.unwrap()
    );
    validate_logical_view_plan(&decoded).unwrap();
}

#[test]
fn supported_composite_join_keys_reject_noncanonical_or_ambiguous_shapes() {
    let mut plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores_catalog(), accounts_catalog()],
    )
    .unwrap();
    plan.left_join_key_column_id = "account_id".into();
    plan.right_join_key_column_id = "account_id".into();
    plan.composite_equality = Some(SupportedCompositeJoinEqualityV1 {
        schema_version: 1,
        additional_pairs: vec![SupportedJoinKeyPairV1 {
            left_column_id: "tenant_id".into(),
            right_column_id: "tenant_id".into(),
        }],
    });
    assert_eq!(
        supported_join_view_plan_key_pairs(&plan).unwrap(),
        vec![
            SupportedJoinKeyPairV1 {
                left_column_id: "account_id".into(),
                right_column_id: "account_id".into(),
            },
            SupportedJoinKeyPairV1 {
                left_column_id: "tenant_id".into(),
                right_column_id: "tenant_id".into(),
            },
        ]
    );

    let mut malformed = plan.clone();
    malformed
        .composite_equality
        .as_mut()
        .unwrap()
        .schema_version = 2;
    assert!(supported_join_view_plan_key_pairs(&malformed).is_err());

    let mut malformed = plan.clone();
    malformed
        .composite_equality
        .as_mut()
        .unwrap()
        .additional_pairs
        .clear();
    assert!(supported_join_view_plan_key_pairs(&malformed).is_err());

    let mut malformed = plan.clone();
    malformed.left_join_key_column_id = "tenant_id".into();
    assert!(supported_join_view_plan_key_pairs(&malformed).is_err());

    let mut malformed = plan;
    malformed
        .composite_equality
        .as_mut()
        .unwrap()
        .additional_pairs[0]
        .left_column_id = "account_id".into();
    assert!(supported_join_view_plan_key_pairs(&malformed).is_err());
}

#[test]
fn logical_composite_join_keys_reject_unknown_versions_and_wrong_direction() {
    let base = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores_catalog(), accounts_catalog()],
        &join_output_schema(),
    )
    .unwrap();

    let mutate_join = |plan: &mut VelorixLogicalViewPlanV1,
                       equality: LogicalPlanCompositeJoinEqualityV1| {
        let join = plan
            .nodes
            .iter_mut()
            .find(|node| matches!(node, VelorixLogicalViewPlanNodeV1::InnerEquiJoin { .. }))
            .unwrap();
        let VelorixLogicalViewPlanNodeV1::InnerEquiJoin {
            composite_equality, ..
        } = join
        else {
            unreachable!()
        };
        *composite_equality = Some(equality);
    };

    let mut unknown_version = base.clone();
    mutate_join(
        &mut unknown_version,
        LogicalPlanCompositeJoinEqualityV1 {
            schema_version: 2,
            additional_pairs: vec![LogicalPlanJoinKeyPairV1 {
                left_key: LogicalPlanColumnRef {
                    relation_id: "scores".into(),
                    input_instance_id: None,
                    column_id: "z".into(),
                },
                right_key: LogicalPlanColumnRef {
                    relation_id: "accounts".into(),
                    input_instance_id: None,
                    column_id: "z".into(),
                },
            }],
        },
    );
    assert!(validate_logical_view_plan(&unknown_version).is_err());

    let mut wrong_direction = base;
    mutate_join(
        &mut wrong_direction,
        LogicalPlanCompositeJoinEqualityV1 {
            schema_version: 1,
            additional_pairs: vec![LogicalPlanJoinKeyPairV1 {
                left_key: LogicalPlanColumnRef {
                    relation_id: "accounts".into(),
                    input_instance_id: None,
                    column_id: "z".into(),
                },
                right_key: LogicalPlanColumnRef {
                    relation_id: "scores".into(),
                    input_instance_id: None,
                    column_id: "z".into(),
                },
            }],
        },
    );
    assert!(validate_logical_view_plan(&wrong_direction).is_err());
}

#[test]
fn join_execution_specialization_is_persisted_and_tamper_evident() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let left = lower_supported_join_view_sql_to_logical_plan(
        "select s.user_id as account_id, sum(s.score) as sum, count(*) as count from scores s left join accounts a on s.user_id = a.account_id group by s.user_id",
        &[scores.clone(), accounts.clone()],
        &join_output_schema(),
    )
    .unwrap();
    assert_eq!(
        left.execution_implementation
            .as_ref()
            .unwrap()
            .implementation_id,
        "velorix-narrow-left-join-specialization-v1"
    );

    let general = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count, min(s.score) as min_score, max(s.score) as max_score, avg(s.score) as avg_score from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
        &join_stats_output_schema(),
    )
    .unwrap();
    assert_eq!(
        general
            .execution_implementation
            .as_ref()
            .unwrap()
            .implementation_id,
        "velorix-general-aggregate-join-specialization-v1"
    );

    let mut tampered = general.clone();
    tampered
        .execution_implementation
        .as_mut()
        .unwrap()
        .implementation_id = "velorix-generic-dag-v1".to_string();
    assert!(validate_logical_view_plan(&tampered).is_err());

    let mut tampered_publication = general;
    tampered_publication
        .execution_implementation
        .as_mut()
        .unwrap()
        .output_publication_protocol_id = "velorix-durable-output-publication-v2".to_string();
    assert!(validate_logical_view_plan(&tampered_publication).is_err());
}

#[test]
fn two_input_join_sql_accepts_identity_cte_source_filter() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "with positive_scores as (select * from scores where score > 0) select a.account_id, sum(s.score) as sum, count(*) as count from positive_scores s join accounts a on s.user_id = a.account_id where a.limit > 60 group by a.account_id",
        &[scores, accounts],
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    let predicate_expr = supported
        .predicate_expr
        .as_ref()
        .expect("CTE and outer WHERE filters should lower to runtime predicate");
    assert_eq!(predicate_expr.leaf_predicates().len(), 2);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_right_identity_cte_source_filter() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "with eligible_accounts as (select * from accounts where limit > 60) select a.account_id, sum(s.score) as sum, count(*) as count from scores s join eligible_accounts a on s.user_id = a.account_id where s.score > 0 group by a.account_id",
        &[scores, accounts],
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    let predicate_expr = supported
        .predicate_expr
        .as_ref()
        .expect("right CTE and outer WHERE filters should lower to runtime predicate");
    let predicates = predicate_expr.leaf_predicates();
    assert_eq!(predicates.len(), 2);
    assert!(predicates
        .iter()
        .any(|predicate| predicate.relation_id == "accounts"
            && predicate.predicate.column_id == "limit"));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_two_identity_cte_source_filters() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "with positive_scores as (select * from scores where score > 0), eligible_accounts as (select * from accounts where limit > 60) select a.account_id, sum(s.score) as sum, count(*) as count from positive_scores s join eligible_accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    let predicates = supported
        .predicate_expr
        .as_ref()
        .expect("both CTE filters should lower to runtime predicates")
        .leaf_predicates();
    assert_eq!(predicates.len(), 2);
    assert!(predicates
        .iter()
        .any(|predicate| predicate.relation_id == "scores"
            && predicate.predicate.column_id == "score"));
    assert!(predicates
        .iter()
        .any(|predicate| predicate.relation_id == "accounts"
            && predicate.predicate.column_id == "limit"));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_two_derived_table_source_filters() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count from (select * from scores where score > 0) s join (select * from accounts where limit > 60) a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    let predicates = supported
        .predicate_expr
        .as_ref()
        .expect("derived table filters should lower to runtime predicates")
        .leaf_predicates();
    assert_eq!(predicates.len(), 2);
    assert!(predicates
        .iter()
        .any(|predicate| predicate.relation_id == "scores"
            && predicate.predicate.column_id == "score"));
    assert!(predicates
        .iter()
        .any(|predicate| predicate.relation_id == "accounts"
            && predicate.predicate.column_id == "limit"));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_inner_source_alias_filters() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();

    let cte_plan = lower_supported_join_view_sql_to_logical_plan(
        "with positive_scores as (select * from scores src where src.score > 0), eligible_accounts as (select * from accounts acct where acct.limit > 60) select a.account_id, sum(s.score) as sum, count(*) as count from positive_scores s join eligible_accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores.clone(), accounts.clone()],
        &output_schema,
    )
    .unwrap();
    let derived_plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count from (select * from scores src where src.score > 0) s join (select * from accounts acct where acct.limit > 60) a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
        &output_schema,
    )
    .unwrap();

    for plan in [cte_plan, derived_plan] {
        let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } =
            &plan.execution
        else {
            panic!("expected join runtime execution");
        };
        let predicates = supported
            .predicate_expr
            .as_ref()
            .expect("source filters should lower")
            .leaf_predicates();
        assert_eq!(predicates.len(), 2);
        assert!(predicates
            .iter()
            .any(|predicate| predicate.relation_id == "scores"
                && predicate.predicate.column_id == "score"));
        assert!(predicates
            .iter()
            .any(|predicate| predicate.relation_id == "accounts"
                && predicate.predicate.column_id == "limit"));
        validate_logical_view_plan(&plan).unwrap();
    }
}

#[test]
fn two_input_join_sql_accepts_using_primary_key_shape() {
    let scores = scores_catalog();
    let accounts = accounts_catalog_with_user_id_key();
    let output_schema = join_output_schema();

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.user_id as account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a using (user_id) group by a.user_id",
        &[scores, accounts],
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.left_join_key_column_id, "user_id");
    assert_eq!(supported.right_join_key_column_id, "user_id");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_group_by_all() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by all",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.group_key_column_id, "account_id");
    assert_eq!(supported.output_key_column_id, "account_id");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_plain_distinct_grouped_output() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select distinct a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { .. }
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_lowers_having_to_post_aggregate_filter() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id having sum(s.score) > 10 and count(*) > 1",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    let having = supported
        .having
        .as_ref()
        .expect("JOIN HAVING should be admitted");
    assert_eq!(having.output_column_id, "sum");
    assert_eq!(having.op, PredicateOp::Gt);
    assert_eq!(having.literal, json!(10));
    assert_eq!(
        supported
            .having_expr
            .as_ref()
            .expect("JOIN HAVING expression should be admitted")
            .leaf_predicates()
            .len(),
        2
    );
    assert_eq!(
        plan.nodes
            .iter()
            .filter(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { input, .. } if input.starts_with("aggregate_join_sum_count") || input.starts_with("filter_join_aggregate")))
            .count(),
        2
    );
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Filter { input, predicate, .. }
            if input == "aggregate_join_sum_count" && predicate.column.column_id == "sum"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_lowers_min_max_avg_outputs() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_stats_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count, min(s.score) as min_score, max(s.score) as max_score, avg(s.score) as avg_score from scores s join accounts a on s.user_id = a.account_id group by a.account_id having avg(s.score) > 5 and min(s.score) >= 0 and max(s.score) <= 20",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.aggregate_outputs.len(), 5);
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Min
            && aggregate.input_column_id.as_deref() == Some("score")
            && aggregate.output_column_id == "min_score"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Max
            && aggregate.input_column_id.as_deref() == Some("score")
            && aggregate.output_column_id == "max_score"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Avg
            && aggregate.input_column_id.as_deref() == Some("score")
            && aggregate.output_column_id == "avg_score"
    }));
    assert_eq!(
        supported
            .having_expr
            .as_ref()
            .expect("JOIN HAVING expression should be admitted")
            .leaf_predicates()
            .len(),
        3
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn left_join_sql_accepts_left_pk_grouped_left_only_aggregates() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_stats_output_schema();
    let catalogs = [scores.clone(), accounts.clone()];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select s.user_id as account_id, sum(s.score) as sum, count(*) as count, min(s.score) as min_score, max(s.score) as max_score, avg(s.score) as avg_score from scores s left join accounts a on s.user_id = a.account_id group by s.user_id",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(
        supported.group_key_relation_id,
        scores.relation_schema.relation_id
    );
    assert_eq!(supported.group_key_column_id, "user_id");
    assert!(supported.aggregate_outputs.iter().all(|aggregate| {
        aggregate.input_relation_side != Some(SupportedAggregateInputRelationSide::Right)
    }));
    let join = plan
        .operator_dag_contract
        .operators
        .iter()
        .find(|operator| operator.operator.kind == "left_equi_join")
        .expect("LEFT JOIN must derive an operator contract");
    assert_eq!(join.outputs[0].changelog, ChangelogModeV1::GeneralRetract);
    assert!(join.outputs[0].candidate_keys.is_empty());
    assert_eq!(
        join.outputs[0].uniqueness,
        UniquenessGuaranteeV1::NotGuaranteed
    );
    assert!(join.outputs[0]
        .schema
        .columns
        .iter()
        .filter(|column| column
            .column_id
            .starts_with(&format!("{}.", accounts.relation_schema.relation_id)))
        .all(|column| column.nullability == NullabilityV1::Nullable));
    let aggregate = plan
        .operator_dag_contract
        .operators
        .iter()
        .find(|operator| operator.operator.kind == "aggregate")
        .expect("LEFT JOIN aggregate must derive an operator contract");
    assert_eq!(
        aggregate.inputs[0].accepted_changelog,
        AcceptedChangelogV1::GeneralRetract
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn unbounded_left_join_rejects_an_append_only_downstream_edge() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_stats_output_schema();
    let catalogs = [scores, accounts];
    let mut plan = lower_supported_join_view_sql_to_logical_plan(
        "select s.user_id as account_id, sum(s.score) as sum, count(*) as count, min(s.score) as min_score, max(s.score) as max_score, avg(s.score) as avg_score from scores s left join accounts a on s.user_id = a.account_id group by s.user_id",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let join = plan
        .operator_dag_contract
        .operators
        .iter()
        .find(|operator| operator.operator.kind == "left_equi_join")
        .unwrap();
    assert_eq!(join.outputs[0].changelog, ChangelogModeV1::GeneralRetract);
    assert!(matches!(
        join.state.as_ref().unwrap().boundedness,
        StateBoundednessV1::Unbounded
    ));

    let aggregate = plan
        .operator_dag_contract
        .operators
        .iter_mut()
        .find(|operator| operator.operator.kind == "aggregate")
        .unwrap();
    aggregate.inputs[0].accepted_changelog = AcceptedChangelogV1::AppendOnly;

    let error = validate_logical_view_plan(&plan).unwrap_err();
    assert!(error.to_string().contains("incompatible operator edge"));
    assert!(error.to_string().contains("changelog"));
}

#[test]
fn right_join_sql_swaps_operands_and_lowers_to_the_left_join_runtime() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores.clone(), accounts.clone()];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(a.limit) as sum, count(*) as count from scores s right join accounts a on s.user_id = a.account_id group by a.account_id",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.join_kind, SupportedJoinKind::Left);
    assert_eq!(
        supported.left_input_relation_id,
        accounts.relation_schema.relation_id
    );
    assert_eq!(
        supported.right_input_relation_id,
        scores.relation_schema.relation_id
    );
    assert_eq!(
        supported.group_key_relation_id,
        accounts.relation_schema.relation_id
    );
    assert!(supported.predicate_expr.is_none(), "{supported:?}");
    assert!(supported.aggregate_outputs.iter().all(|aggregate| {
        aggregate.input_relation_side != Some(SupportedAggregateInputRelationSide::Right)
    }));
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::LeftEquiJoin { left, right, .. }
            if left == "scan_left" && right == "scan_right"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn full_join_sql_requires_and_lowers_a_coalesced_output_key() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let mut output_schema = join_output_schema();
    output_schema.columns[1].nullable = true;
    let catalogs = [scores.clone(), accounts.clone()];
    let sql = "select coalesce(s.user_id, a.account_id) as account_id, sum(s.score) as sum, count(*) as count from scores s full outer join accounts a on s.user_id = a.account_id group by coalesce(s.user_id, a.account_id)";

    let plan =
        lower_supported_join_view_sql_to_logical_plan(sql, &catalogs, &output_schema).unwrap();
    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.join_kind, SupportedJoinKind::Full);
    assert_eq!(supported.output_key_column_id, "account_id");
    assert_eq!(
        plan.execution_implementation
            .as_ref()
            .unwrap()
            .implementation_id,
        "velorix-full-join-specialization-v1"
    );
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::FullEquiJoin { output_key, .. }
            if output_key.relation_id == output_schema.relation_id
                && output_key.column_id == "account_id"
    )));
    let full_join = plan
        .operator_dag_contract
        .operators
        .iter()
        .find(|operator| operator.operator.kind == "full_equi_join")
        .unwrap();
    assert_eq!(
        full_join.outputs[0].changelog,
        ChangelogModeV1::GeneralRetract
    );
    assert!(full_join.outputs[0].schema.columns.iter().any(|column| {
        column.column_id == format!("{}.account_id", output_schema.relation_id)
            && column.nullability == NullabilityV1::NonNull
    }));
    validate_logical_view_plan(&plan).unwrap();

    let error = lower_supported_join_view_sql_to_logical_plan(
        "select s.user_id as account_id, sum(s.score) as sum, count(*) as count from scores s full outer join accounts a on s.user_id = a.account_id group by s.user_id",
        &catalogs,
        &output_schema,
    )
    .unwrap_err();
    assert!(error.to_string().contains("COALESCE"));
}

#[test]
fn left_join_sql_accepts_left_only_aggregate_filter_predicates() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores.clone(), accounts.clone()];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select s.user_id as account_id, sum(s.score) filter (where s.score > 0) as sum, count(*) as count from scores s left join accounts a on s.user_id = a.account_id group by s.user_id",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.join_kind, SupportedJoinKind::Left);
    assert_eq!(supported.aggregate_filter_exprs.len(), 1);
    let predicates = supported
        .aggregate_filter_exprs
        .get("sum")
        .expect("filtered sum should carry its FILTER predicate")
        .leaf_predicates();
    assert_eq!(predicates.len(), 1);
    assert_eq!(
        predicates[0].relation_id,
        scores.relation_schema.relation_id
    );
    assert_eq!(predicates[0].predicate.column_id, "score");
    assert_eq!(predicates[0].predicate.op, PredicateOp::Gt);
    assert_eq!(predicates[0].predicate.literal, json!(0));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn left_join_sql_accepts_right_aggregate_inputs_and_post_join_filters() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let catalogs = [scores, accounts];

    for (sql, output_schema) in [
        (
            "select s.user_id as account_id, sum(s.score) as sum, count(*) as count, count(a.limit) as count_limit, count(distinct a.limit) as distinct_limits, sum(a.limit) as limit_sum, min(a.limit) as min_limit, max(a.limit) as max_limit, avg(a.limit) as avg_limit from scores s left join accounts a on s.user_id = a.account_id group by s.user_id",
            join_right_stats_output_schema(),
        ),
        (
            "select s.user_id as account_id, sum(s.score) as sum, count(*) as count from scores s left join accounts a on s.user_id = a.account_id where a.limit > 60 group by s.user_id",
            join_output_schema(),
        ),
        (
            "select s.user_id as account_id, sum(s.score) as sum, count(*) as count from scores s left join accounts a on s.user_id = a.account_id where a.limit is null group by s.user_id",
            join_output_schema(),
        ),
        (
            "select s.user_id as account_id, sum(s.score) as sum, count(*) as count, min(s.score) as min_score, max(a.limit) filter (where a.limit > 60) as max_score, avg(s.score) as avg_score from scores s left join accounts a on s.user_id = a.account_id group by s.user_id",
            join_stats_output_schema(),
        ),
        (
            "select s.user_id as account_id, sum(s.score) filter (where s.score > a.limit) as sum, count(*) as count from scores s left join accounts a on s.user_id = a.account_id group by s.user_id",
            join_output_schema(),
        ),
    ] {
        let plan = lower_supported_join_view_sql_to_logical_plan(sql, &catalogs, &output_schema)
            .unwrap();
        let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } =
            &plan.execution
        else {
            panic!("expected join runtime execution");
        };
        assert!(supported.right_value_column_ids.iter().any(|id| id == "limit"));
        if supported.predicate_expr.as_ref().is_some_and(|expr| {
            expr.leaf_predicates()
                .iter()
                .any(|predicate| predicate.relation_id == supported.right_input_relation_id)
        }) {
            assert!(plan.nodes.iter().any(|node| matches!(
                node,
                VelorixLogicalViewPlanNodeV1::Filter { node_id, input, .. }
                    if node_id == "filter_left_join_post_right" && input == "left_equi_join"
            )));
            assert!(!plan.nodes.iter().any(|node| matches!(
                node,
                VelorixLogicalViewPlanNodeV1::Filter { node_id, .. }
                    if node_id.starts_with("filter_join_right")
            )));
        }
        if supported.aggregate_outputs.iter().any(|aggregate| {
            aggregate.input_relation_side == Some(SupportedAggregateInputRelationSide::Right)
        }) {
            let join = plan
                .operator_dag_contract
                .operators
                .iter()
                .find(|operator| operator.operator.kind == "left_equi_join")
                .unwrap();
            assert!(join.outputs[0]
                .schema
                .columns
                .iter()
                .any(|column| column.column_id == "accounts.limit"
                    && column.nullability == NullabilityV1::Nullable));
        }
        validate_logical_view_plan(&plan).unwrap();
    }
}

#[test]
fn left_join_sql_keeps_right_dependent_shapes_fail_closed() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];
    let cases = [
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s left join accounts a on s.user_id = a.account_id group by a.account_id",
        "select s.user_id as account_id, sum(s.score) as sum, count(*) as count from scores s left join accounts a on s.user_id = a.account_id and a.limit > 0 group by s.user_id",
        "select s.user_id as account_id, sum(s.score) as sum, count(*) as count from scores s left join (select * from accounts where limit > 0) a on s.user_id = a.account_id group by s.user_id",
    ];

    for sql in cases {
        let error = lower_supported_join_view_sql_to_logical_plan(sql, &catalogs, &output_schema)
            .unwrap_err();
        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { .. }),
            "expected fail-closed unsupported admission for SQL `{sql}`, got `{error}`"
        );
    }
}

#[test]
fn two_input_join_sql_accepts_filtered_min_max_avg_outputs() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_stats_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count, min(s.score) filter (where s.score > 0) as min_score, max(s.score) filter (where a.limit > 50) as max_score, avg(s.score) filter (where s.score >= 5) as avg_score from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert!(supported.aggregate_filter_exprs.contains_key("min_score"));
    assert!(supported.aggregate_filter_exprs.contains_key("max_score"));
    assert!(supported.aggregate_filter_exprs.contains_key("avg_score"));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_right_side_sum_min_max_avg_outputs() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_right_stats_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count, count(a.limit) as count_limit, count(distinct a.limit) as distinct_limits, sum(a.limit) as limit_sum, min(a.limit) as min_limit, max(a.limit) as max_limit, avg(a.limit) as avg_limit from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Min
            && aggregate.input_column_id.as_deref() == Some("limit")
            && aggregate.output_column_id == "min_limit"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Count
            && aggregate.input_column_id.as_deref() == Some("limit")
            && aggregate.output_column_id == "count_limit"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::CountDistinct
            && aggregate.input_column_id.as_deref() == Some("limit")
            && aggregate.output_column_id == "distinct_limits"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Sum
            && aggregate.input_column_id.as_deref() == Some("limit")
            && aggregate.input_relation_side == Some(SupportedAggregateInputRelationSide::Right)
            && aggregate.output_column_id == "limit_sum"
    }));
    assert_eq!(supported.right_value_column_ids, vec!["limit"]);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_left_side_sum_expression_input() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let supported = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score + 1) as adjusted_sum from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
    )
    .unwrap();

    let adjusted_sum = supported
        .aggregate_outputs
        .iter()
        .find(|aggregate| aggregate.output_column_id == "adjusted_sum")
        .unwrap();
    assert_eq!(adjusted_sum.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(adjusted_sum.input_column_id.as_deref(), Some("score"));
    assert_eq!(
        adjusted_sum.input_relation_side,
        Some(SupportedAggregateInputRelationSide::Left)
    );
    assert!(adjusted_sum.input_expression.is_some());
}

#[test]
fn two_input_join_sql_accepts_right_side_sum_expression_input() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let supported = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, sum(a.limit + 1) as adjusted_sum from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
    )
    .unwrap();

    let adjusted_sum = supported
        .aggregate_outputs
        .iter()
        .find(|aggregate| aggregate.output_column_id == "adjusted_sum")
        .unwrap();
    assert_eq!(adjusted_sum.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(adjusted_sum.input_column_id.as_deref(), Some("limit"));
    assert_eq!(
        adjusted_sum.input_relation_side,
        Some(SupportedAggregateInputRelationSide::Right)
    );
    assert!(adjusted_sum.input_expression.is_some());
    assert_eq!(supported.right_value_column_ids, vec!["limit"]);
}

#[test]
fn two_input_join_sql_binds_computed_function_having_to_projected_output() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let supported = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, sum(a.limit + 1) as adjusted_limit_sum from scores s join accounts a on s.user_id = a.account_id group by a.account_id having sum(a.limit + 1) > 10",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(
        supported.having_expr.as_ref().unwrap().leaf_predicates()[0].output_column_id,
        "adjusted_limit_sum"
    );
}

#[test]
fn two_input_join_sql_rejects_non_matching_computed_function_having() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let error = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, sum(a.limit + 1) as adjusted_limit_sum from scores s join accounts a on s.user_id = a.account_id group by a.account_id having sum(a.limit + 2) > 10",
        &[scores, accounts],
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn two_input_join_sql_accepts_multiple_right_aggregate_input_columns() {
    let scores = scores_catalog();
    let accounts = accounts_multi_value_catalog();

    let supported = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) as count, min(a.limit) as min_limit, max(a.quota) as max_quota, avg(a.quota) as avg_quota from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(supported.right_value_column_ids, vec!["limit", "quota"]);
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Min
            && aggregate.input_column_id.as_deref() == Some("limit")
            && aggregate.output_column_id == "min_limit"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Max
            && aggregate.input_column_id.as_deref() == Some("quota")
            && aggregate.output_column_id == "max_quota"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Avg
            && aggregate.input_column_id.as_deref() == Some("quota")
            && aggregate.output_column_id == "avg_quota"
    }));
}

#[test]
fn two_input_join_sql_binds_right_aggregate_functions_in_having_and_order_by() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_right_stats_output_schema();

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count, count(a.limit) as count_limit, count(distinct a.limit) as distinct_limits, min(a.limit) as min_limit, max(a.limit) as max_limit, avg(a.limit) as avg_limit from scores s join accounts a on s.user_id = a.account_id group by a.account_id having avg(a.limit) > 60 order by max(a.limit) desc limit 1",
        &[scores, accounts],
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(
        supported
            .having
            .as_ref()
            .expect("right aggregate HAVING should bind")
            .output_column_id,
        "avg_limit"
    );
    assert_eq!(
        supported
            .top_k
            .as_ref()
            .expect("right aggregate ORDER BY should bind")
            .order_output_column_id,
        "max_limit"
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_admits_or_having_without_fake_filter_node() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id having sum(s.score) > 10 or count(*) = 1",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert!(supported
        .having_expr
        .as_ref()
        .is_some_and(AggregateOutputPredicateExpr::contains_or));
    assert!(!plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Filter { input, .. } if input.starts_with("aggregate_join_sum_count")
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_lowers_projected_aliases_to_accumulators() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_alias_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id as account, sum(s.score) as total_score, count(1) as score_events from scores s join accounts a on s.user_id = a.account_id group by a.account_id having total_score > 10 and count(1) > 1",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.output_key_column_id, "account");
    assert_eq!(supported.aggregate_outputs.len(), 2);
    assert_eq!(
        supported.aggregate_outputs[0].output_column_id,
        "total_score"
    );
    assert_eq!(
        supported.aggregate_outputs[1].output_column_id,
        "score_events"
    );
    assert_eq!(
        supported.having.as_ref().unwrap().output_column_id,
        "total_score"
    );
    let aggregate = plan
        .nodes
        .iter()
        .find_map(|node| match node {
            VelorixLogicalViewPlanNodeV1::Aggregate { accumulators, .. } => Some(accumulators),
            _ => None,
        })
        .expect("join plan should include aggregate node");
    assert!(aggregate.iter().any(|acc| {
        acc.function == LogicalPlanAggregateFunctionV1::Sum && acc.output_column_id == "total_score"
    }));
    assert!(aggregate.iter().any(|acc| {
        acc.function == LogicalPlanAggregateFunctionV1::Count
            && acc.output_column_id == "score_events"
    }));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_group_by_projected_key_alias() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id as account, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by account",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.group_key_column_id, "account_id");
    assert_eq!(supported.output_key_column_id, "account");
}

#[test]
fn two_input_join_sql_accepts_left_group_by_projected_key_alias() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_left_key_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select s.user_id as user, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by s.user_id",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.group_key_relation_id, "scores");
    assert_eq!(supported.group_key_column_id, "user_id");
    assert_eq!(supported.output_key_column_id, "user");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_rejects_mismatched_projection_and_group_key_sides() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    for sql in [
        "select s.user_id as user, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        "select a.account_id as account, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by s.user_id",
        "select s.score as score, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by s.score",
    ] {
        let error = validate_supported_join_view_sql(sql, &[scores.clone(), accounts.clone()])
            .unwrap_err();
        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    }
}

#[test]
fn two_input_join_sql_accepts_group_by_first_projection_ordinal() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id as account, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by 1",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.group_key_column_id, "account_id");
    assert_eq!(supported.output_key_column_id, "account");
}

#[test]
fn two_input_join_sql_accepts_trailing_order_by_without_changing_materialization() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id as account, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by account",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { .. }
    ));
}

#[test]
fn two_input_join_sql_lowers_order_by_limit_top_k() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id as account, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum desc limit 1",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(
        supported.top_k.as_ref().map(|top_k| (
            top_k.order_output_column_id.as_str(),
            top_k.descending,
            top_k.limit
        )),
        Some(("sum", true, 1))
    );
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 1,
            ..
        } if order_by.column_id == "sum"
    )));
}

#[test]
fn two_input_join_sql_binds_order_by_min_max_avg_functions_to_projected_outputs() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let catalogs = [scores, accounts];

    for (sql, expected_output) in [
        (
            "select a.account_id, sum(s.score) as sum, count(*) as count, min(s.score) as min_score from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by min(s.score) asc limit 1",
            "min_score",
        ),
        (
            "select a.account_id, sum(s.score) as sum, count(*) as count, max(s.score) as max_score from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by max(s.score) desc limit 1",
            "max_score",
        ),
        (
            "select a.account_id, sum(s.score) as sum, count(*) as count, avg(s.score) as avg_score from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by avg(s.score) desc limit 1",
            "avg_score",
        ),
    ] {
        let plan = validate_supported_join_view_sql(sql, &catalogs).unwrap();

        assert_eq!(
            plan.top_k
                .as_ref()
                .map(|top_k| top_k.order_output_column_id.as_str()),
            Some(expected_output)
        );
    }
}

#[test]
fn filter_project_sql_accepts_predicate_on_unprojected_catalog_column() {
    let catalog = scores_with_adjustment_catalog();

    let plan = validate_supported_filter_project_sql(
        "select user_id, score from scores where user_id_adjustment > 0 order by score desc, user_id asc limit 10",
        &catalog,
    )
    .unwrap();

    assert_eq!(
        plan.value_columns
            .iter()
            .map(|column| column.output_column_id.as_str())
            .collect::<Vec<_>>(),
        vec!["score"]
    );
    assert_eq!(
        plan.predicate_expr
            .as_ref()
            .expect("predicate should be admitted")
            .leaf_predicates()
            .first()
            .map(|predicate| predicate.column_id.as_str()),
        Some("user_id_adjustment")
    );
}

#[test]
fn filter_project_sql_rejects_predicate_on_weight_column() {
    let mut catalog = scores_with_adjustment_catalog();
    let old_weight_id = catalog.relation_schema.weight_column_id.clone();
    let weight = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == old_weight_id)
        .unwrap();
    weight.column_id = "__velorix_internal_weight".into();
    weight.name = "__velorix_internal_weight".into();
    catalog.relation_schema.weight_column_id = "__velorix_internal_weight".into();
    refresh_catalog_fingerprint(&mut catalog);
    let error = validate_supported_filter_project_sql(
        "select user_id, score from scores where __velorix_internal_weight = 1",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn filter_project_never_drops_exclusions_while_expanding_a_wildcard() {
    let catalog = scores_catalog();
    for sql in [
        "SELECT * EXCEPT(score) FROM scores",
        "SELECT scores.* EXCEPT(score) FROM scores",
        "SELECT user_id, score FROM (SELECT * EXCEPT(score) FROM scores) t",
        "WITH t AS (SELECT * EXCEPT(score) FROM scores) SELECT user_id, score FROM t",
    ] {
        assert!(
            validate_supported_filter_project_sql(sql, &catalog).is_err(),
            "{sql}"
        );
    }
}

#[test]
fn public_sql_resolution_hides_weight_from_wildcards_projection_and_predicates() {
    let mut catalog = scores_catalog();
    let old_weight_id = catalog.relation_schema.weight_column_id.clone();
    let weight = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == old_weight_id)
        .unwrap();
    weight.column_id = "__velorix_internal_weight".into();
    weight.name = "__velorix_internal_weight".into();
    catalog.relation_schema.weight_column_id = "__velorix_internal_weight".into();
    refresh_catalog_fingerprint(&mut catalog);

    let wildcard = validate_supported_filter_project_sql("select * from scores", &catalog)
        .expect("wildcard should expand to business fields");
    assert_eq!(
        wildcard
            .value_columns
            .iter()
            .map(|column| column.output_column_id.as_str())
            .collect::<Vec<_>>(),
        vec!["score"]
    );
    assert!(validate_supported_filter_project_sql(
        "select user_id, __velorix_internal_weight from scores",
        &catalog
    )
    .is_err());
    assert!(validate_supported_filter_project_sql(
        "select user_id, score from scores where __velorix_internal_weight > 0",
        &catalog
    )
    .is_err());
}

#[test]
fn two_input_join_sql_lowers_left_where_to_pre_join_filter() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id where s.score > 0 and s.score < 100 and a.limit > 60 and a.tier = 'gold' group by a.account_id",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    let predicate = supported
        .predicate
        .as_ref()
        .expect("JOIN WHERE should be admitted");
    assert_eq!(predicate.relation_id, "scores");
    assert_eq!(predicate.predicate.column_id, "score");
    assert_eq!(predicate.predicate.op, PredicateOp::Gt);
    assert_eq!(predicate.predicate.literal, json!(0));
    assert_eq!(supported.right_value_column_id.as_deref(), Some("limit"));
    assert_eq!(supported.right_value_column_ids, vec!["limit", "tier"]);
    assert_eq!(supported.predicates.len(), 3);
    assert_eq!(supported.predicates[0].relation_id, "scores");
    assert_eq!(supported.predicates[0].predicate.column_id, "score");
    assert_eq!(supported.predicates[0].predicate.op, PredicateOp::Lt);
    assert_eq!(supported.predicates[0].predicate.literal, json!(100));
    assert_eq!(supported.predicates[1].relation_id, "accounts");
    assert_eq!(supported.predicates[1].predicate.column_id, "limit");
    assert_eq!(supported.predicates[1].predicate.op, PredicateOp::Gt);
    assert_eq!(supported.predicates[1].predicate.literal, json!(60));
    assert_eq!(supported.predicates[2].relation_id, "accounts");
    assert_eq!(supported.predicates[2].predicate.column_id, "tier");
    assert_eq!(supported.predicates[2].predicate.op, PredicateOp::Eq);
    assert_eq!(supported.predicates[2].predicate.literal, json!("gold"));
    let score_filter_count = plan
        .nodes
        .iter()
        .filter(|node| {
            matches!(
                node,
                VelorixLogicalViewPlanNodeV1::Filter { predicate, .. }
                    if predicate.column.column_id == "score"
            )
        })
        .count();
    assert_eq!(score_filter_count, 2);
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Filter { input, predicate, .. }
            if input == "scan_right" && predicate.column.column_id == "limit"
    )));
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Filter { predicate, .. }
            if predicate.column.column_id == "tier"
    )));
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Filter { input, predicate, .. }
            if input == "scan_left" && predicate.column.column_id == "score"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_shared_aggregate_filter() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let mut output_schema = join_output_schema();
    output_schema.columns[1].nullable = true;
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) filter (where s.score > 5) as sum, count(*) filter (where s.score > 5) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert!(supported.predicate_expr.is_none());
    assert_eq!(supported.aggregate_filter_exprs.len(), 2);
    for name in ["sum", "count"] {
        let leaves = supported.aggregate_filter_exprs[name].leaf_predicates();
        assert_eq!(leaves.len(), 1);
        assert_eq!(leaves[0].relation_id, "scores");
        assert_eq!(leaves[0].predicate.column_id, "score");
        assert_eq!(leaves[0].predicate.op, PredicateOp::Gt);
        assert_eq!(leaves[0].predicate.literal, json!(5));
    }
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn join_aggregate_bookkeeping_aliases_are_rejected_at_admission() {
    let catalogs = [scores_catalog(), accounts_catalog()];
    for join in ["join", "left join"] {
        for alias in [
            "__velorix_left_join_group_row_count_v1",
            "__VELORIX_LEFT_JOIN_GROUP_ROW_COUNT_V1",
            "__velorix_sum_qualifying_count_v1:total",
            "__velorix_single_key_sum_qualifying_count_v1:total",
        ] {
            let sql = format!("select s.user_id, avg(s.score) filter (where s.score > 0) as \"{alias}\" from scores s {join} accounts a on s.user_id = a.account_id group by s.user_id");
            let error = validate_supported_join_view_sql(&sql, &catalogs).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("reserved for runtime bookkeeping"),
                "{error}"
            );
        }
    }
    for alias in ["mean", "__velorix_join_0_0", "__velorix_count_one"] {
        let sql = format!("select s.user_id, avg(s.score) as \"{alias}\" from scores s join accounts a on s.user_id = a.account_id group by s.user_id");
        validate_supported_join_view_sql(&sql, &catalogs).unwrap();
    }
}

#[test]
fn single_and_join_avg_filter_stays_after_where() {
    let single = validate_supported_view_sql(
        "select user_id, avg(score) filter (where score > 10) as mean from scores where score < 0 group by user_id",
        &scores_catalog(),
    ).unwrap();
    assert_eq!(
        single.predicate_expr.as_ref().unwrap().leaf_predicates()[0].op,
        PredicateOp::Lt
    );
    assert_eq!(
        single.aggregate_filter_exprs["mean"].leaf_predicates()[0].op,
        PredicateOp::Gt
    );

    let catalogs = [scores_catalog(), accounts_catalog()];
    let join = validate_supported_join_view_sql(
        "select a.account_id, avg(s.score) filter (where s.score > 10) as mean from scores s join accounts a on s.user_id = a.account_id where s.score < 0 group by a.account_id",
        &catalogs,
    ).unwrap();
    assert_eq!(
        join.predicate_expr.as_ref().unwrap().leaf_predicates()[0]
            .predicate
            .op,
        PredicateOp::Lt
    );
    assert_eq!(
        join.aggregate_filter_exprs["mean"].leaf_predicates()[0]
            .predicate
            .op,
        PredicateOp::Gt
    );

    let right_filter = validate_supported_join_view_sql(
        "select a.account_id, avg(s.score) filter (where a.limit > 10) as mean from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &catalogs,
    ).unwrap();
    assert!(right_filter.predicate_expr.is_none());
    assert!(right_filter
        .right_value_column_ids
        .iter()
        .any(|id| id == "limit"));
    assert_eq!(
        right_filter.aggregate_filter_exprs["mean"].leaf_predicates()[0].relation_id,
        "accounts"
    );
}

#[test]
fn two_input_join_sql_accepts_mixed_aggregate_filters_without_fake_fallback() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) filter (where s.score > 5) as sum, count(*) filter (where s.score > 0) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert!(supported.predicate.is_none());
    assert_eq!(supported.aggregate_filter_exprs.len(), 2);
    assert!(supported.aggregate_filter_exprs.contains_key("sum"));
    assert!(supported.aggregate_filter_exprs.contains_key("count"));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_function_having_on_filtered_aggregate_output() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) filter (where s.score > 5) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id having sum(s.score) filter (where s.score > 5) > 10",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(
        supported
            .having_expr
            .as_ref()
            .expect("filtered function HAVING should be admitted")
            .leaf_predicates()[0]
            .output_column_id,
        "sum"
    );
}

#[test]
fn two_input_join_sql_rejects_non_matching_filtered_function_having() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let catalogs = [scores, accounts];

    let error = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) filter (where s.score > 5) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id having sum(s.score) filter (where s.score > 0) > 10",
        &catalogs,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn two_input_join_sql_accepts_alias_having_on_filtered_aggregate_output() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) filter (where s.score > 5) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id having sum > 10",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(
        supported
            .having_expr
            .as_ref()
            .expect("alias HAVING should be admitted")
            .leaf_predicates()[0]
            .output_column_id,
        "sum"
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_admits_same_relation_or_predicate_without_fake_filter_pushdown() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id where (s.score > 0 or s.score = -3) and a.limit > 60 group by a.account_id",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert!(supported
        .predicate_expr
        .as_ref()
        .is_some_and(JoinPredicateExpr::contains_or));
    let predicates = supported
        .predicate_expr
        .as_ref()
        .expect("JOIN WHERE OR should be preserved")
        .leaf_predicates();
    assert_eq!(predicates.len(), 3);
    assert!(predicates.iter().any(|predicate| {
        predicate.relation_id == "scores"
            && predicate.predicate.column_id == "score"
            && predicate.predicate.op == PredicateOp::Eq
            && predicate.predicate.literal == json!(-3)
    }));
    assert!(predicates.iter().any(|predicate| {
        predicate.relation_id == "accounts"
            && predicate.predicate.column_id == "limit"
            && predicate.predicate.op == PredicateOp::Gt
            && predicate.predicate.literal == json!(60)
    }));
    assert!(
        !plan.nodes.iter().any(|node| matches!(
            node,
            VelorixLogicalViewPlanNodeV1::Filter { predicate, .. }
                if predicate.column.column_id == "score"
        )),
        "logical filter nodes cannot represent OR yet; runtime predicate_expr is authoritative"
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_admits_cross_relation_or_predicate_without_fake_filter_pushdown() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id where s.score > 100 or a.limit > 60 group by a.account_id",
        &catalogs,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert!(supported
        .predicate_expr
        .as_ref()
        .is_some_and(JoinPredicateExpr::contains_or));
    let predicates = supported
        .predicate_expr
        .as_ref()
        .expect("JOIN WHERE OR should be preserved")
        .leaf_predicates();
    assert_eq!(predicates.len(), 2);
    assert!(predicates
        .iter()
        .any(|predicate| predicate.relation_id == "scores"));
    assert!(predicates
        .iter()
        .any(|predicate| predicate.relation_id == "accounts"));
    assert!(
        !plan
            .nodes
            .iter()
            .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { .. })),
        "cross-relation OR must be enforced by runtime joined-row predicate evaluation"
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_same_side_scalar_int64_residual_predicates() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let catalogs = [scores.clone(), accounts.clone()];

    for sql in [
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id where s.score + 1 > 10 group by a.account_id",
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id where 10 < s.score + 1 group by a.account_id",
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id where a.limit + 1 > 60 group by a.account_id",
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id and s.score + 1 > 10 group by a.account_id",
    ] {
        let plan = lower_supported_join_view_sql_to_logical_plan(
            sql,
            &catalogs,
            &join_output_schema(),
        )
        .unwrap();

        validate_logical_view_plan(&plan).unwrap();
    }
}

#[test]
fn two_input_join_sql_accepts_cross_side_scalar_int64_residual_predicates() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let catalogs = [scores.clone(), accounts.clone()];

    for sql in [
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id where s.score + 1 > a.limit group by a.account_id",
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id where a.limit < s.score + 1 group by a.account_id",
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id where s.score + 1 > a.limit + 1 group by a.account_id",
    ] {
        let plan =
            lower_supported_join_view_sql_to_logical_plan(sql, &catalogs, &join_output_schema())
                .unwrap();

        let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } =
            &plan.execution
        else {
            panic!("expected join runtime execution");
        };
        assert!(supported.predicate_expr.is_some());
        assert!(
            !plan
                .nodes
                .iter()
                .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { .. })),
            "cross-side scalar predicates must be enforced after the join"
        );
        validate_logical_view_plan(&plan).unwrap();
    }
}

#[test]
fn two_input_join_sql_rejects_mixed_side_scalar_int64_residual_predicates() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let catalogs = [scores, accounts];

    let sql = "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id where s.score + a.limit > 10 group by a.account_id";
    let error = validate_supported_join_view_sql(sql, &catalogs).unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(
        error
            .to_string()
            .contains("exactly one joined relation side"),
        "expected explicit cross-side scalar predicate rejection for SQL `{sql}`, got `{error}`"
    );
}

#[test]
fn two_input_join_sql_accepts_count_only_projection() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_count_output_schema();

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.sum_value_column_id, "score");
    assert_eq!(supported.aggregate_outputs.len(), 1);
    assert_eq!(
        supported.aggregate_outputs[0].function,
        LogicalPlanAggregateFunctionV1::Count
    );
    assert_eq!(supported.aggregate_outputs[0].output_column_id, "count");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_count_distinct_only_projection() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_distinct_count_output_schema();

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, count(distinct s.score) as distinct_scores from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert_eq!(supported.sum_value_column_id, "score");
    assert_eq!(supported.aggregate_outputs.len(), 1);
    assert_eq!(
        supported.aggregate_outputs[0].function,
        LogicalPlanAggregateFunctionV1::CountDistinct
    );
    assert_eq!(
        supported.aggregate_outputs[0].input_column_id.as_deref(),
        Some("score")
    );
    assert_eq!(
        supported.aggregate_outputs[0].output_column_id,
        "distinct_scores"
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn latest_by_key_sql_lowers_to_project_and_latest_nodes() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select key, arg_max(flag, ts) as flag from item_status where flag = true and ts > 0 group by key",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    assert_eq!(plan.plan_version, LOGICAL_VIEW_PLAN_VERSION_V2);
    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    assert_eq!(supported.key_column_id, "key");
    assert_eq!(supported.value_column_id, "flag");
    assert_eq!(supported.ordering_column_id, "ts");
    assert_eq!(
        supported
            .predicate_expr
            .as_ref()
            .expect("latest WHERE should be admitted")
            .leaf_predicates()
            .len(),
        2
    );
    assert_eq!(
        plan.nodes
            .iter()
            .filter(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { input, .. } if input.starts_with("scan_input") || input.starts_with("filter_latest_input")))
            .count(),
        2
    );
    assert!(plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::LatestByKey { .. })));
    assert!(plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Project { .. })));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn latest_by_key_sql_admits_or_where_without_fake_filter_node() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select key, arg_max(flag, ts) as flag from item_status where flag = true or ts = 110 group by key",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    assert!(supported
        .predicate_expr
        .as_ref()
        .is_some_and(RowPredicateExpr::contains_or));
    assert!(!plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { input, .. } if input.starts_with("scan_input"))));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn latest_by_key_fixture_sql_accepts_arg_max_shape() {
    let catalog = item_status_catalog();

    let plan = validate_supported_latest_by_key_sql(
        "select key, arg_max(flag, ts) as flag from item_status where flag = true group by key",
        &catalog,
    )
    .unwrap();

    assert_eq!(plan.input_relation_id, "item_status");
    assert_eq!(plan.key_column_id, "key");
    assert_eq!(plan.value_column_id, "flag");
    assert_eq!(plan.ordering_column_id, "ts");
    assert_eq!(plan.output_value_column_id, "flag");
    assert!(plan.predicate_expr.is_some());
}

#[test]
fn latest_by_key_sql_rejects_nullable_ordering_column() {
    let mut catalog = item_status_catalog();
    catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "ts")
        .unwrap()
        .nullable = true;
    let schema_fingerprint =
        SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;

    let error = validate_supported_latest_by_key_sql(
        "select key, arg_max(flag, ts) as flag from item_status group by key",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(error.to_string().contains("must be non-nullable"));
}

#[test]
fn latest_by_key_fixture_sql_accepts_arg_min_shape() {
    let catalog = item_status_catalog();

    let plan = validate_supported_latest_by_key_sql(
        "select key, arg_min(flag, ts) as flag from item_status group by key",
        &catalog,
    )
    .unwrap();

    assert_eq!(plan.function, LogicalPlanLatestByKeyFunctionV1::ArgMin);
    assert_eq!(plan.input_relation_id, "item_status");
    assert_eq!(plan.key_column_id, "key");
    assert_eq!(plan.value_column_id, "flag");
    assert_eq!(plan.ordering_column_id, "ts");
    assert_eq!(plan.output_value_column_id, "flag");
}

#[test]
fn latest_by_key_fixture_sql_accepts_arg_max_filter_predicate() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select key, arg_max(flag, ts) filter (where flag = true) as flag from item_status group by key",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    let predicates = supported
        .predicate_expr
        .as_ref()
        .expect("arg_max FILTER should lower to latest input predicate")
        .leaf_predicates();
    assert_eq!(predicates.len(), 1);
    assert_eq!(predicates[0].column_id, "flag");
    assert_eq!(predicates[0].op, PredicateOp::Eq);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn latest_by_key_fixture_sql_combines_where_and_arg_max_filter_predicates() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select key, arg_max(flag, ts) filter (where flag = true) as flag from item_status where ts > 95 group by key",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    let predicates = supported
        .predicate_expr
        .as_ref()
        .expect("WHERE and arg_max FILTER should lower to latest input predicate")
        .leaf_predicates();
    assert_eq!(predicates.len(), 2);
    assert!(predicates
        .iter()
        .any(|predicate| predicate.column_id == "ts" && predicate.op == PredicateOp::Gt));
    assert!(predicates
        .iter()
        .any(|predicate| predicate.column_id == "flag" && predicate.op == PredicateOp::Eq));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn latest_by_key_sql_accepts_identity_cte_source_filters() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "with status_source as (select * from item_status where ts > 95) select key, arg_max(flag, ts) as flag from status_source where flag = true group by key",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    let predicates = supported
        .predicate_expr
        .as_ref()
        .expect("CTE and outer WHERE should lower to latest input predicate")
        .leaf_predicates();
    assert_eq!(predicates.len(), 2);
    assert!(predicates
        .iter()
        .any(|predicate| predicate.column_id == "ts" && predicate.op == PredicateOp::Gt));
    assert!(predicates
        .iter()
        .any(|predicate| predicate.column_id == "flag" && predicate.op == PredicateOp::Eq));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn latest_by_key_sql_accepts_derived_table_source_filters() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select s.key, arg_max(s.flag, s.ts) as flag from (select * from item_status where ts > 95) s where s.flag = true group by s.key",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    let predicates = supported
        .predicate_expr
        .as_ref()
        .expect("derived table and outer WHERE should lower to latest input predicate")
        .leaf_predicates();
    assert_eq!(predicates.len(), 2);
    assert!(predicates
        .iter()
        .any(|predicate| predicate.column_id == "ts" && predicate.op == PredicateOp::Gt));
    assert!(predicates
        .iter()
        .any(|predicate| predicate.column_id == "flag" && predicate.op == PredicateOp::Eq));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn latest_by_key_sql_accepts_inner_source_alias_filters() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let cte_plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "with status_source as (select * from item_status src where src.ts > 95) select key, arg_max(flag, ts) as flag from status_source where flag = true group by key",
        &catalog,
        &output_schema,
    )
    .unwrap();
    let derived_plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select s.key, arg_max(s.flag, s.ts) as flag from (select * from item_status src where src.ts > 95) s where s.flag = true group by s.key",
        &catalog,
        &output_schema,
    )
    .unwrap();

    for plan in [cte_plan, derived_plan] {
        let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
            panic!("expected latest-by-key runtime execution");
        };
        let predicates = supported
            .predicate_expr
            .as_ref()
            .expect("source and outer filters should lower")
            .leaf_predicates();
        assert_eq!(predicates.len(), 2);
        assert!(predicates
            .iter()
            .any(|predicate| predicate.column_id == "ts" && predicate.op == PredicateOp::Gt));
        assert!(predicates
            .iter()
            .any(|predicate| predicate.column_id == "flag" && predicate.op == PredicateOp::Eq));
        validate_logical_view_plan(&plan).unwrap();
    }
}

#[test]
fn latest_by_key_fixture_sql_accepts_relation_alias_qualified_columns() {
    let catalog = item_status_catalog();

    let plan = validate_supported_latest_by_key_sql(
        "select d.key as item, arg_max(d.flag, d.ts) as flag from item_status as d where d.flag = true group by d.key",
        &catalog,
    )
    .unwrap();

    assert_eq!(plan.key_column_id, "key");
    assert_eq!(plan.output_key_column_id, "item");
    assert_eq!(plan.value_column_id, "flag");
    assert_eq!(plan.ordering_column_id, "ts");
    assert_eq!(
        plan.predicate_expr
            .as_ref()
            .expect("qualified latest WHERE should be admitted")
            .leaf_predicates()
            .len(),
        1
    );
}

#[test]
fn latest_by_key_sql_accepts_group_by_projected_key_alias() {
    let catalog = item_status_catalog();
    let mut output_schema = latest_item_status_output_schema();
    output_schema.columns[0].name = "item".to_string();
    output_schema.primary_key = vec!["item".to_string()];

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select key as item, arg_max(flag, ts) as flag from item_status group by item",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    assert_eq!(supported.key_column_id, "key");
    assert_eq!(supported.output_key_column_id, "item");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn latest_by_key_sql_accepts_group_by_first_projection_ordinal() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select key, arg_max(flag, ts) as flag from item_status group by 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    assert_eq!(supported.key_column_id, "key");
    assert_eq!(supported.output_key_column_id, "key");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn latest_by_key_sql_accepts_group_by_all() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select key, arg_max(flag, ts) as flag from item_status group by all",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    assert_eq!(supported.key_column_id, "key");
    assert_eq!(supported.output_key_column_id, "key");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn latest_by_key_sql_accepts_trailing_order_by_without_changing_materialization() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select key, arg_max(flag, ts) as flag from item_status group by key order by key",
        &catalog,
        &output_schema,
    )
    .unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::LatestByKey { .. }
    ));
}

#[test]
fn latest_by_key_sql_lowers_order_by_limit_top_k() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select key, arg_max(flag, ts) as flag from item_status group by key order by key desc limit 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    assert_eq!(
        supported.top_k.as_ref().map(|top_k| (
            top_k.order_output_column_id.as_str(),
            top_k.descending,
            top_k.limit,
            top_k.offset
        )),
        Some(("key", true, 1, 0))
    );
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 1,
            offset: 0,
            ..
        } if order_by.column_id == "key"
    )));
}

#[test]
fn latest_by_key_sql_lowers_order_by_limit_offset_top_k() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select key, arg_max(flag, ts) as flag from item_status group by key order by flag desc limit 2 offset 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    assert_eq!(
        supported.top_k.as_ref().map(|top_k| (
            top_k.order_output_column_id.as_str(),
            top_k.descending,
            top_k.limit,
            top_k.offset
        )),
        Some(("flag", true, 2, 1))
    );
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 2,
            offset: 1,
            ..
        } if order_by.column_id == "flag"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn latest_by_key_sql_lowers_value_alias_order_by_limit_top_k() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select key, arg_max(flag, ts) as flag from item_status group by key order by flag desc limit 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    assert_eq!(
        supported
            .top_k
            .as_ref()
            .map(|top_k| top_k.order_output_column_id.as_str()),
        Some("flag")
    );
}

#[test]
fn latest_by_key_sql_binds_order_by_arg_max_function_to_projected_top_k_output() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select key, arg_max(flag, ts) as flag from item_status group by key order by arg_max(flag, ts) desc limit 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    assert_eq!(
        supported
            .top_k
            .as_ref()
            .map(|top_k| top_k.order_output_column_id.as_str()),
        Some("flag")
    );
}

#[test]
fn latest_by_key_sql_binds_qualified_order_by_arg_max_function_to_projected_top_k_output() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select d.key, arg_max(d.flag, d.ts) as flag from item_status as d group by d.key order by arg_max(d.flag, d.ts) desc limit 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    assert_eq!(
        supported
            .top_k
            .as_ref()
            .map(|top_k| top_k.order_output_column_id.as_str()),
        Some("flag")
    );
}

#[test]
fn latest_by_key_sql_binds_order_by_arg_min_function_to_projected_top_k_output() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();

    let plan = lower_supported_latest_by_key_sql_to_logical_plan(
        "select key, arg_min(flag, ts) as flag from item_status group by key order by arg_min(flag, ts) desc limit 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::LatestByKey { plan: supported } = &plan.execution else {
        panic!("expected latest-by-key runtime execution");
    };
    assert_eq!(
        supported
            .top_k
            .as_ref()
            .map(|top_k| top_k.order_output_column_id.as_str()),
        Some("flag")
    );
}

#[test]
fn latest_by_key_sql_rejects_invalid_order_by_latest_function_top_k() {
    let catalog = item_status_catalog();
    let output_schema = latest_item_status_output_schema();
    let cases = [
        "select key, arg_max(flag, ts) filter (where flag = true) as flag from item_status group by key order by arg_max(flag, ts) desc limit 1",
        "select key, arg_max(flag, ts) as flag from item_status group by key order by arg_max(flag, ts) filter (where flag = true) desc limit 1",
        "select key, arg_max(flag, ts) as flag from item_status group by key order by arg_max(key, ts) desc limit 1",
        "select key, arg_max(flag, ts) as flag from item_status group by key order by arg_max(flag, key) desc limit 1",
        "select key, arg_max(flag, ts) as flag from item_status group by key order by arg_max(not flag, ts) desc limit 1",
        "select key, arg_max(flag, ts) as flag from item_status group by key order by arg_max(flag) desc limit 1",
        "select key, arg_max(flag, ts) as flag from item_status group by key order by arg_max(distinct flag, ts) desc limit 1",
        "select key, arg_max(flag, ts) as flag from item_status group by key order by arg_min(flag, ts) desc limit 1",
        "select key, arg_min(flag, ts) as flag from item_status group by key order by arg_max(flag, ts) desc limit 1",
    ];

    for sql in cases {
        let error =
            lower_supported_latest_by_key_sql_to_logical_plan(sql, &catalog, &output_schema)
                .unwrap_err();

        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    }
}

#[test]
fn latest_by_key_sql_uses_arg_max_columns_without_value_role_cardinality() {
    let mut catalog = item_status_catalog();
    catalog.relation_schema.columns.push(RelationColumnV1 {
        column_id: "debug_score".to_string(),
        name: "debug_score".to_string(),
        logical_type: VelorixLogicalTypeV1::Int64,
        physical_arrow_type: ArrowPhysicalTypeV1::Int64,
        nullable: false,
        ordinal: 4,
        semantic_role: RelationSemanticRoleV1::Value,
    });
    catalog.schema_fingerprint =
        SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
    catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();

    let plan = validate_supported_latest_by_key_sql(
        "select key, arg_max(flag, ts) as flag from item_status group by key",
        &catalog,
    )
    .unwrap();

    assert_eq!(plan.value_column_id, "flag");
    assert_eq!(plan.ordering_column_id, "ts");
}

#[test]
fn logical_view_plan_validation_rejects_tampered_hash() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();
    let mut plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    plan.plan_hash = Some(format!("{LOGICAL_VIEW_PLAN_HASH_PREFIX}:sha256:bad"));

    let error = validate_logical_view_plan(&plan).unwrap_err();
    assert!(matches!(error, ViewPlanError::InvalidLogicalPlan { .. }));
    assert!(error.to_string().contains("hash mismatch"));
}

#[test]
fn logical_view_plan_validation_rejects_tampered_operator_capability() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();
    let mut plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    plan.operator_dag_contract.operators[0].outputs[0].changelog = ChangelogModeV1::AppendOnly;

    let error = validate_logical_view_plan(&plan).unwrap_err();
    assert!(error
        .to_string()
        .contains("operator DAG contract does not match"));
}

#[test]
fn logical_view_plan_admission_rejects_incompatible_changelog_edge() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();
    let mut plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();
    let aggregate = plan
        .operator_dag_contract
        .operators
        .iter_mut()
        .find(|operator| operator.operator.kind == "aggregate")
        .unwrap();
    aggregate.inputs[0].accepted_changelog = AcceptedChangelogV1::AppendOnly;

    let error = validate_logical_view_plan(&plan).unwrap_err();
    assert!(error.to_string().contains("incompatible operator edge"));
    assert!(error.to_string().contains("changelog"));
}

#[test]
fn admitted_stateful_operators_expose_boundedness_classification() {
    let scores = scores_catalog();
    let aggregate = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id order by sum desc limit 1",
        &scores,
        &scores_output_schema(),
    )
    .unwrap();
    let join = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts_catalog()],
        &join_output_schema(),
    )
    .unwrap();
    let purchases = purchases_event_time_catalog();
    let window = lower_supported_tumbling_window_sql_to_logical_plan(
        "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end",
        &purchases,
        &purchases_window_output_schema(),
    )
    .unwrap();

    let states = aggregate
        .operator_dag_contract
        .operators
        .iter()
        .chain(&join.operator_dag_contract.operators)
        .chain(&window.operator_dag_contract.operators)
        .filter_map(|operator| {
            operator
                .state
                .as_ref()
                .map(|state| (operator.operator.kind.as_str(), &state.boundedness))
        })
        .collect::<Vec<_>>();
    assert!(states.iter().any(|(kind, boundedness)| {
        *kind == "top_k" && matches!(boundedness, StateBoundednessV1::Unbounded)
    }));
    assert!(states.iter().any(|(kind, boundedness)| {
        *kind == "inner_equi_join" && matches!(boundedness, StateBoundednessV1::Unbounded)
    }));
    assert!(states.iter().any(|(kind, boundedness)| {
        *kind == "tumbling_window"
            && matches!(boundedness, StateBoundednessV1::WatermarkBounded { .. })
    }));
    assert!(states.iter().all(|(_, boundedness)| matches!(
        boundedness,
        StateBoundednessV1::StaticallyBounded { .. }
            | StateBoundednessV1::RetentionBounded { .. }
            | StateBoundednessV1::WatermarkBounded { .. }
            | StateBoundednessV1::Unbounded
    )));
}

#[test]
fn logical_view_plan_validation_rejects_missing_operator_edge() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();
    let mut plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    plan.operator_dag_contract.edges.pop();

    let error = validate_logical_view_plan(&plan).unwrap_err();
    assert!(error.to_string().contains("every input port"));
}

#[test]
fn logical_view_plan_validation_rejects_disconnected_logical_node() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();
    let mut plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    plan.nodes.insert(
        1,
        VelorixLogicalViewPlanNodeV1::RelationScan {
            node_id: "orphan_scan".to_string(),
            relation: plan.input_relations[0].clone(),
        },
    );

    let error = validate_logical_view_plan(&plan).unwrap_err();
    assert!(error.to_string().contains("outside the output path"));
}

#[test]
fn logical_view_plan_wire_rejects_legacy_plan_without_operator_contract() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();
    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();
    let mut legacy_version = plan.clone();
    legacy_version.plan_version = LOGICAL_VIEW_PLAN_VERSION_V1;
    assert!(validate_logical_view_plan(&legacy_version)
        .unwrap_err()
        .to_string()
        .contains("plan version"));

    let mut json = serde_json::to_value(&plan).unwrap();
    json.as_object_mut()
        .unwrap()
        .remove("operator_dag_contract");

    let error = serde_json::from_value::<velorix_core::view_plan::VelorixLogicalViewPlanV1>(json)
        .unwrap_err();
    assert!(error.to_string().contains("operator_dag_contract"));
}

#[test]
fn logical_view_plan_validation_rejects_unknown_semantics_versions() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();
    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let mut unknown_key = plan.clone();
    unknown_key.key_semantics_version = "unknown-key-semantics".to_string();
    assert!(validate_logical_view_plan(&unknown_key)
        .unwrap_err()
        .to_string()
        .contains("key semantics version"));

    let mut unknown_bag = plan;
    unknown_bag.bag_semantics_version = "unknown-bag-semantics".to_string();
    assert!(validate_logical_view_plan(&unknown_bag)
        .unwrap_err()
        .to_string()
        .contains("bag semantics version"));
}

#[test]
fn single_key_sum_count_fixture_sql_accepts_catalog_backed_shape() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        &catalog,
    )
    .unwrap();

    assert_eq!(plan.input_relation_id, "scores");
    assert_eq!(plan.group_key_column_id, "user_id");
    assert_eq!(plan.sum_value_column_id, "score");
    assert_eq!(plan.predicate, None);
}

#[test]
fn single_key_sum_count_sql_uses_projected_value_column_without_value_semantic_role() {
    let catalog = purchases_catalog_without_value_role();
    let output_schema = purchases_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(amount) as sum, count(*) as count from purchases group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(supported.group_key_column_id, "user_id");
    assert_eq!(supported.sum_value_column_id, "amount");
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Aggregate { accumulators, .. }
            if accumulators.iter().any(|acc| {
                acc.function == LogicalPlanAggregateFunctionV1::Sum
                    && acc
                        .input
                        .as_ref()
                        .is_some_and(|input| input.column_id == "amount")
            })
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_lowers_avg_with_sum_count_accumulators() {
    let catalog = purchases_catalog_without_value_role();
    let output_schema = purchases_avg_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(amount) as total, count(*) as events, avg(amount) as average from purchases group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Aggregate { accumulators, .. }
            if accumulators.iter().any(|acc| {
                acc.function == LogicalPlanAggregateFunctionV1::Sum
                    && acc.output_column_id == "total"
            })
                && accumulators.iter().any(|acc| {
                    acc.function == LogicalPlanAggregateFunctionV1::Count
                        && acc.output_column_id == "events"
                })
                && accumulators.iter().any(|acc| {
                    acc.function == LogicalPlanAggregateFunctionV1::Avg
                        && acc.output_column_id == "average"
                })
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_sum_arithmetic_expression() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, sum(score + 1) as adjusted_sum, count(*) as count from scores group by user_id",
        &catalog,
    )
    .unwrap();

    let adjusted_sum = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "adjusted_sum")
        .unwrap();
    assert_eq!(adjusted_sum.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(adjusted_sum.input_column_id.as_deref(), Some("score"));
    assert!(adjusted_sum.input_expression.is_some());

    let output_schema = RelationSchema {
        relation_id: "adjusted_scores_by_user".to_string(),
        relation_name: "adjusted_scores_by_user".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000008".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "adjusted_sum".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    };
    let logical = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score + 1) as adjusted_sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();
    validate_logical_view_plan(&logical).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_cast_int64_expression() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let logical = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(cast(score as bigint)) as sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } = &logical.execution else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(plan.sum_value_column_id, "score");
    assert!(plan.aggregate_outputs[0].input_expression.is_some());
    validate_logical_view_plan(&logical).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_nested_double_colon_cast_int64_expression() {
    let catalog = scores_catalog();
    let output_schema = RelationSchema {
        relation_id: "adjusted_scores_by_user".to_string(),
        relation_name: "adjusted_scores_by_user".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000008".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "adjusted_sum".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    };

    let logical = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum((score + 1)::bigint) as adjusted_sum, count(*) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } = &logical.execution else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(plan.sum_value_column_id, "score");
    assert!(plan.aggregate_outputs[0].input_expression.is_some());
    validate_logical_view_plan(&logical).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_try_and_safe_cast_int64_expressions() {
    let catalog = scores_catalog();
    let output_schema = RelationSchema {
        relation_id: "cast_scores_by_user".to_string(),
        relation_name: "cast_scores_by_user".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000009".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "try_sum".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "safe_sum".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    };

    let logical = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(try_cast(score as bigint)) as try_sum, sum(safe_cast(score as int64)) as safe_sum from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } = &logical.execution else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(plan.aggregate_outputs.len(), 2);
    assert!(plan
        .aggregate_outputs
        .iter()
        .all(|output| output.input_expression.is_some()));
    validate_logical_view_plan(&logical).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_abs_int64_expression() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, sum(abs(score)) as absolute_sum, count(*) as count from scores group by user_id",
        &catalog,
    )
    .unwrap();

    let absolute_sum = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "absolute_sum")
        .unwrap();
    assert_eq!(absolute_sum.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(absolute_sum.input_column_id.as_deref(), Some("score"));
    assert!(absolute_sum.input_expression.is_some());
}

#[test]
fn single_key_aggregate_sql_accepts_greatest_least_int64_expressions() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, sum(greatest(score, 0)) as positive_floor_sum, sum(least(score, 10)) as capped_sum, count(*) as count from scores group by user_id",
        &catalog,
    )
    .unwrap();

    let positive_floor_sum = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "positive_floor_sum")
        .unwrap();
    assert_eq!(
        positive_floor_sum.function,
        LogicalPlanAggregateFunctionV1::Sum
    );
    assert_eq!(positive_floor_sum.input_column_id.as_deref(), Some("score"));
    assert!(positive_floor_sum.input_expression.is_some());

    let capped_sum = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "capped_sum")
        .unwrap();
    assert_eq!(capped_sum.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(capped_sum.input_column_id.as_deref(), Some("score"));
    assert!(capped_sum.input_expression.is_some());
}

#[test]
fn single_key_aggregate_sql_accepts_coalesce_nullable_int64_expression() {
    let mut catalog = scores_catalog();
    let score = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "score")
        .unwrap();
    score.nullable = true;
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("nullable score catalog should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;

    let plan = validate_supported_view_sql(
        "select user_id, sum(coalesce(score, 0)) as coalesced_sum, count(*) as count from scores group by user_id",
        &catalog,
    )
    .unwrap();

    let coalesced_sum = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "coalesced_sum")
        .unwrap();
    assert_eq!(coalesced_sum.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(coalesced_sum.input_column_id.as_deref(), Some("score"));
    assert!(coalesced_sum.input_expression.is_some());
}

#[test]
fn single_key_aggregate_sql_accepts_case_when_int64_expression() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, sum(case when score > 0 then score else 0 end) as positive_sum, count(*) as count from scores group by user_id",
        &catalog,
    )
    .unwrap();

    let positive_sum = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "positive_sum")
        .unwrap();
    assert_eq!(positive_sum.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(positive_sum.input_column_id.as_deref(), Some("score"));
    assert!(positive_sum.input_expression.is_some());
}

#[test]
fn single_key_aggregate_sql_accepts_case_when_between_and_in_predicates() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, sum(case when score between 1 and 10 then score else 0 end) as bounded_sum, sum(case when score in (5, 7) then score else 0 end) as selected_sum from scores group by user_id",
        &catalog,
    )
    .unwrap();

    let bounded_sum = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "bounded_sum")
        .unwrap();
    assert_eq!(bounded_sum.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(bounded_sum.input_column_id.as_deref(), Some("score"));
    assert!(bounded_sum.input_expression.is_some());

    let selected_sum = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "selected_sum")
        .unwrap();
    assert_eq!(selected_sum.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(selected_sum.input_column_id.as_deref(), Some("score"));
    assert!(selected_sum.input_expression.is_some());
}

#[test]
fn single_key_aggregate_sql_accepts_case_when_distinct_from_null_predicates() {
    let mut catalog = scores_catalog();
    let score = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "score")
        .unwrap();
    score.nullable = true;
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("nullable score catalog should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;

    let plan = validate_supported_view_sql(
        "select user_id, sum(case when score is distinct from null then coalesce(score, 0) else 0 end) as present_sum, sum(case when score is not distinct from null then 1 else 0 end) as null_count from scores group by user_id",
        &catalog,
    )
    .unwrap();

    let present_sum = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "present_sum")
        .unwrap();
    assert_eq!(present_sum.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(present_sum.input_column_id.as_deref(), Some("score"));
    assert!(present_sum.input_expression.is_some());

    let null_count = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "null_count")
        .unwrap();
    assert_eq!(null_count.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(null_count.input_column_id.as_deref(), Some("score"));
    assert!(null_count.input_expression.is_some());
}

#[test]
fn single_key_aggregate_sql_accepts_case_when_is_null_predicates() {
    let mut catalog = scores_catalog();
    let score = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "score")
        .unwrap();
    score.nullable = true;
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("nullable score catalog should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;

    let plan = validate_supported_view_sql(
        "select user_id, sum(case when score is null then 1 else 0 end) as null_count, sum(case when score is not null then coalesce(score, 0) else 0 end) as present_sum from scores group by user_id",
        &catalog,
    )
    .unwrap();

    let null_count = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "null_count")
        .unwrap();
    assert_eq!(null_count.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(null_count.input_column_id.as_deref(), Some("score"));
    let Some(SupportedProjectionExpr::CaseInt64 { predicate, .. }) =
        null_count.input_expression.as_ref()
    else {
        panic!("null_count should use CASE input expression");
    };
    let RowPredicateExpr::Atom { predicate } = predicate else {
        panic!("null_count CASE predicate should be an atom");
    };
    assert_eq!(predicate.op, PredicateOp::IsNull);

    let present_sum = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "present_sum")
        .unwrap();
    assert_eq!(present_sum.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(present_sum.input_column_id.as_deref(), Some("score"));
    let Some(SupportedProjectionExpr::CaseInt64 { predicate, .. }) =
        present_sum.input_expression.as_ref()
    else {
        panic!("present_sum should use CASE input expression");
    };
    let RowPredicateExpr::Atom { predicate } = predicate else {
        panic!("present_sum CASE predicate should be an atom");
    };
    assert_eq!(predicate.op, PredicateOp::IsNotNull);
}

#[test]
fn single_key_aggregate_sql_accepts_if_int64_expression() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, sum(if(score > 0, score, 0)) as positive_sum, count(*) as count from scores group by user_id",
        &catalog,
    )
    .unwrap();

    let positive_sum = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "positive_sum")
        .unwrap();
    assert_eq!(positive_sum.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(positive_sum.input_column_id.as_deref(), Some("score"));
    assert!(positive_sum.input_expression.is_some());
}

#[test]
fn single_key_aggregate_sql_accepts_multi_branch_case_when_int64_expression() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, sum(case when score > 10 then 10 when score > 0 then score else 0 end) as capped_positive_sum, count(*) as count from scores group by user_id",
        &catalog,
    )
    .unwrap();

    let capped_positive_sum = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "capped_positive_sum")
        .unwrap();
    assert_eq!(
        capped_positive_sum.function,
        LogicalPlanAggregateFunctionV1::Sum
    );
    assert_eq!(
        capped_positive_sum.input_column_id.as_deref(),
        Some("score")
    );
    assert!(capped_positive_sum.input_expression.is_some());
}

#[test]
fn single_key_aggregate_sql_accepts_simple_case_when_int64_expression() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, sum(case score when 1 then 10 when 2 then 20 else 0 end) as bucket_sum, count(*) as count from scores group by user_id",
        &catalog,
    )
    .unwrap();

    let bucket_sum = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "bucket_sum")
        .unwrap();
    assert_eq!(bucket_sum.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(bucket_sum.input_column_id.as_deref(), Some("score"));
    assert!(bucket_sum.input_expression.is_some());
}

#[test]
fn single_key_aggregate_sql_accepts_min_max_arithmetic_expression() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, min(score + 1) as smallest, max(score + 1) as largest from scores group by user_id",
        &catalog,
    )
    .unwrap();

    let smallest = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "smallest")
        .unwrap();
    assert_eq!(smallest.function, LogicalPlanAggregateFunctionV1::Min);
    assert_eq!(smallest.input_column_id.as_deref(), Some("score"));
    assert!(smallest.input_expression.is_some());

    let largest = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "largest")
        .unwrap();
    assert_eq!(largest.function, LogicalPlanAggregateFunctionV1::Max);
    assert_eq!(largest.input_column_id.as_deref(), Some("score"));
    assert!(largest.input_expression.is_some());
}

#[test]
fn single_key_aggregate_sql_accepts_avg_arithmetic_expression() {
    let catalog = purchases_catalog_without_value_role();
    let output_schema = RelationSchema {
        relation_id: "adjusted_average_purchases_by_user".to_string(),
        relation_name: "adjusted_average_purchases_by_user".to_string(),
        relation_version: "v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000008".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "average".to_string(),
                data_type: SqlDataType::Float64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    };

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, avg(amount + 1) as average from purchases group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } = plan.execution else {
        panic!("expected single-key aggregate execution");
    };
    let average = plan
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "average")
        .unwrap();
    assert_eq!(average.function, LogicalPlanAggregateFunctionV1::Avg);
    assert_eq!(average.input_column_id.as_deref(), Some("amount"));
    assert!(average.input_expression.is_some());
}

#[test]
fn single_key_aggregate_sql_binds_computed_filtered_function_having() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, sum(score + 1) filter (where score > 0) as adjusted_sum from scores group by user_id having sum(score + 1) filter (where score > 0) > 10",
        &catalog,
    )
    .unwrap();

    assert_eq!(
        plan.having_expr.as_ref().unwrap().leaf_predicates()[0].output_column_id,
        "adjusted_sum"
    );
}

#[test]
fn single_key_aggregate_sql_rejects_non_matching_computed_function_having() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "select user_id, sum(score + 1) as adjusted_sum from scores group by user_id having sum(score + 2) > 10",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn single_key_aggregate_sql_rejects_distinct_value_function_having() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "select user_id, sum(score) as sum from scores group by user_id having sum(distinct score) > 10",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn single_key_aggregate_sql_lowers_order_by_limit_top_k() {
    let catalog = purchases_catalog_without_value_role();
    let output_schema = purchases_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(amount) as sum, count(*) as count from purchases group by user_id order by sum desc limit 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key aggregate execution");
    };
    assert_eq!(
        supported.top_k.as_ref().map(|top_k| (
            top_k.order_output_column_id.as_str(),
            top_k.descending,
            top_k.limit
        )),
        Some(("sum", true, 1))
    );
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 1,
            ..
        } if order_by.column_id == "sum"
    )));
}

#[test]
fn single_key_aggregate_sql_defaults_order_by_top_k_to_ascending() {
    let catalog = purchases_catalog_without_value_role();
    let output_schema = purchases_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(amount) as sum, count(*) as count from purchases group by user_id order by sum limit 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key aggregate execution");
    };
    assert_eq!(
        supported.top_k.as_ref().map(|top_k| top_k.descending),
        Some(false)
    );
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: false,
            limit: 1,
            ..
        } if order_by.column_id == "sum"
    )));
}

#[test]
fn single_key_aggregate_sql_rejects_explicit_null_ordering_top_k() {
    let catalog = purchases_catalog_without_value_role();
    let error = validate_supported_view_sql(
        "select user_id, sum(amount) as sum, count(*) as count from purchases group by user_id order by sum asc nulls first limit 1",
        &catalog,
    )
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("ORDER BY NULLS/WITH FILL is not supported for materialized top-k views"));
}

#[test]
fn sqlparser_upgrade_rejects_unsupported_order_and_cast_forms() {
    let catalog = purchases_catalog_without_value_role();
    for sql in [
        "select user_id, sum(amount) as sum, count(*) as count from purchases group by user_id order by sum using > limit 1",
        "select user_id, sum(amount) as sum, count(*) as count from purchases group by user_id order by sum with fill limit 1",
        "select user_id, cast(amount as bigint array) as amount from purchases",
        "select user_id, cast(amount as bigint format '999') as amount from purchases",
    ] {
        assert!(validate_supported_view_sql(sql, &catalog).is_err(), "must fail closed: {sql}");
    }
}

#[test]
fn single_key_aggregate_sql_lowers_order_by_metric_then_key_top_k() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id order by sum(score) desc, user_id asc limit 10",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key aggregate execution");
    };
    assert_eq!(
        supported.top_k.as_ref().map(|top_k| (
            top_k.order_output_column_id.as_str(),
            top_k.tie_breaker_output_column_id.as_deref(),
            top_k.descending,
            top_k.limit
        )),
        Some(("sum", Some("user_id"), true, 10))
    );
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 10,
            ..
        } if order_by.column_id == "sum"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_rejects_non_key_second_order_by_top_k() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id order by sum desc, count asc limit 10",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(error
        .to_string()
        .contains("materialized top-k key tie-breaker"));
}

#[test]
fn single_key_aggregate_sql_binds_order_by_function_to_projected_top_k_output() {
    let catalog = scores_catalog();
    let mut output_schema = scores_output_schema();
    output_schema.columns[1].name = "total_score".to_string();
    output_schema.columns[2].name = "event_count".to_string();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as total_score, count(*) as event_count from scores group by user_id order by sum(score) desc limit 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key aggregate execution");
    };
    assert_eq!(
        supported
            .top_k
            .as_ref()
            .map(|top_k| top_k.order_output_column_id.as_str()),
        Some("total_score")
    );
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 1,
            ..
        } if order_by.column_id == "total_score"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_binds_order_by_computed_function_to_projected_top_k_output() {
    let catalog = scores_catalog();
    let mut output_schema = scores_output_schema();
    output_schema.columns[1].name = "adjusted_sum".to_string();
    output_schema.columns[2].name = "event_count".to_string();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score + 1) as adjusted_sum, count(*) as event_count from scores group by user_id order by sum(score + 1) desc limit 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key aggregate execution");
    };
    assert_eq!(
        supported
            .top_k
            .as_ref()
            .map(|top_k| top_k.order_output_column_id.as_str()),
        Some("adjusted_sum")
    );
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 1,
            ..
        } if order_by.column_id == "adjusted_sum"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_rejects_ambiguous_order_by_function_top_k() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "select user_id, sum(score) as total_score, sum(score) as duplicate_total_score from scores group by user_id order by sum(score) desc limit 1",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn single_key_aggregate_sql_rejects_ambiguous_order_by_computed_function_top_k() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "select user_id, sum(score + 1) as adjusted_sum, sum(score + 1) as duplicate_adjusted_sum from scores group by user_id order by sum(score + 1) desc limit 1",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn single_key_aggregate_sql_rejects_unprojected_order_by_function_top_k() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "select user_id, count(*) as event_count from scores group by user_id order by sum(score) desc limit 1",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn single_key_aggregate_sql_rejects_unmatched_order_by_computed_function_top_k() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "select user_id, sum(score + 1) as adjusted_sum from scores group by user_id order by sum(score + 2) desc limit 1",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn single_key_aggregate_sql_rejects_distinct_order_by_value_function_top_k() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "select user_id, sum(score) as total_score from scores group by user_id order by sum(distinct score) desc limit 1",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn single_key_aggregate_sql_rejects_order_by_function_for_projected_expression_aggregate_top_k() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "select user_id, sum(abs(score)) as absolute_sum from scores group by user_id order by sum(score) desc limit 1",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn single_key_aggregate_sql_binds_function_order_by_matching_filtered_aggregate_top_k() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, sum(score) filter (where score > 5) as filtered_score from scores group by user_id order by sum(score) filter (where score > 5) desc limit 1",
        &catalog,
    )
    .unwrap();
    assert_eq!(
        plan.top_k
            .as_ref()
            .map(|top_k| top_k.order_output_column_id.as_str()),
        Some("filtered_score")
    );

    let plan = validate_supported_view_sql(
        "select user_id, sum(score) filter (where score > 5) as filtered_score from scores group by user_id order by filtered_score desc limit 1",
        &catalog,
    )
    .unwrap();
    assert_eq!(
        plan.top_k
            .as_ref()
            .map(|top_k| top_k.order_output_column_id.as_str()),
        Some("filtered_score")
    );
}

#[test]
fn single_key_aggregate_sql_binds_matching_filtered_non_sum_order_by_functions() {
    let catalog = scores_catalog();

    for (sql, output_column_id) in [
        (
            "select user_id, count(*) filter (where score > 5) as positives from scores group by user_id order by count(*) filter (where score > 5) desc limit 1",
            "positives",
        ),
        (
            "select user_id, count(distinct score) filter (where score > 5) as distinct_positive_scores from scores group by user_id order by count(distinct score) filter (where score > 5) desc limit 1",
            "distinct_positive_scores",
        ),
        (
            "select user_id, min(score) filter (where score > 5) as min_positive_score from scores group by user_id order by min(score) filter (where score > 5) asc limit 1",
            "min_positive_score",
        ),
        (
            "select user_id, max(score) filter (where score > 5) as max_positive_score from scores group by user_id order by max(score) filter (where score > 5) desc limit 1",
            "max_positive_score",
        ),
        (
            "select user_id, avg(score) filter (where score > 5) as avg_positive_score from scores group by user_id order by avg(score) filter (where score > 5) desc limit 1",
            "avg_positive_score",
        ),
    ] {
        let plan = validate_supported_view_sql(sql, &catalog).unwrap();

        assert_eq!(
            plan.top_k
                .as_ref()
                .map(|top_k| top_k.order_output_column_id.as_str()),
            Some(output_column_id),
            "SQL should bind filtered ORDER BY function to projected output: {sql}"
        );
    }
}

#[test]
fn single_key_aggregate_sql_rejects_function_order_by_non_matching_filtered_aggregate_top_k() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "select user_id, sum(score) filter (where score > 5) as filtered_score from scores group by user_id order by sum(score) filter (where score > 0) desc limit 1",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(error.to_string().contains(
        "materialized top-k ORDER BY aggregate function must reference one projected aggregate output"
    ));
}

#[test]
fn single_key_aggregate_sql_rejects_filtered_order_by_computed_function_top_k() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "select user_id, sum(score + 1) as adjusted_sum from scores group by user_id order by sum(score + 1) filter (where score > 5) desc limit 1",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(error
        .to_string()
        .contains("materialized top-k ORDER BY aggregate function must reference one projected aggregate output"));
}

#[test]
fn single_key_aggregate_sql_rejects_limit_without_order_by() {
    let catalog = purchases_catalog_without_value_role();
    let error = validate_supported_view_sql(
        "select user_id, sum(amount) as total, count(*) as events from purchases group by user_id limit 1",
        &catalog,
    )
    .unwrap_err();

    assert!(error
        .to_string()
        .contains("LIMIT materialized views require ORDER BY"));
}

#[test]
fn single_key_aggregate_sql_accepts_fetch_first_top_k() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id order by sum desc fetch first 1 rows only",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key aggregate execution");
    };
    assert_eq!(supported.top_k.as_ref().unwrap().limit, 1);
    assert_eq!(
        supported.top_k.as_ref().unwrap().order_output_column_id,
        "sum"
    );
}

#[test]
fn single_key_aggregate_sql_lowers_min_max_with_multiset_state_requirement() {
    let catalog = purchases_catalog_without_value_role();
    let output_schema = purchases_min_max_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, min(amount) as smallest, max(amount) as largest from purchases group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Aggregate { accumulators, .. }
            if accumulators.iter().any(|acc| {
                acc.function == LogicalPlanAggregateFunctionV1::Min
                    && acc.output_column_id == "smallest"
            })
                && accumulators.iter().any(|acc| {
                    acc.function == LogicalPlanAggregateFunctionV1::Max
                        && acc.output_column_id == "largest"
                })
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn grouped_integer_avg_accepts_all_widths_and_keeps_sum_closed() {
    let widths = [
        (VelorixLogicalTypeV1::Int8, ArrowPhysicalTypeV1::Int8),
        (VelorixLogicalTypeV1::Int16, ArrowPhysicalTypeV1::Int16),
        (VelorixLogicalTypeV1::Int32, ArrowPhysicalTypeV1::Int32),
        (VelorixLogicalTypeV1::Int64, ArrowPhysicalTypeV1::Int64),
        (VelorixLogicalTypeV1::UInt8, ArrowPhysicalTypeV1::UInt8),
        (VelorixLogicalTypeV1::UInt16, ArrowPhysicalTypeV1::UInt16),
        (VelorixLogicalTypeV1::UInt32, ArrowPhysicalTypeV1::UInt32),
        (VelorixLogicalTypeV1::UInt64, ArrowPhysicalTypeV1::UInt64),
    ];
    for (logical, physical) in widths {
        for nullable in [false, true] {
            let mut catalog = purchases_catalog_without_value_role();
            let column = &mut catalog.relation_schema.columns[1];
            column.logical_type = logical.clone();
            column.physical_arrow_type = physical.clone();
            column.nullable = nullable;
            let fingerprint =
                SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
            catalog.schema_fingerprint = fingerprint.clone();
            catalog.incremental_relation.schema_fingerprint = fingerprint;
            let sql = "select user_id, avg(amount) filter (where user_id = 'alice') as average, count(*) as events from purchases group by user_id";
            let mut output = purchases_avg_output_schema();
            output.columns.remove(1);
            output.columns.swap(1, 2);
            output.columns[1].nullable = true;
            let plan = lower_supported_view_sql_to_logical_plan(sql, &catalog, &output).unwrap();
            let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } =
                &plan.execution
            else {
                panic!("expected grouped aggregate")
            };
            assert!(supported.aggregate_filter_exprs.contains_key("average"));
            assert_eq!(output.columns[1].data_type, SqlDataType::Float64);
            validate_logical_view_plan(&plan).unwrap();
            if physical != ArrowPhysicalTypeV1::Int64 {
                assert!(validate_supported_view_sql(
                    "select user_id, sum(amount) as total from purchases group by user_id",
                    &catalog
                )
                .is_err());
                assert!(validate_supported_view_sql(
                    "select avg(amount) as average from purchases",
                    &catalog
                )
                .is_err());
            }
        }
    }
    for (logical, physical) in [
        (VelorixLogicalTypeV1::Bool, ArrowPhysicalTypeV1::Boolean),
        (VelorixLogicalTypeV1::Utf8, ArrowPhysicalTypeV1::Utf8),
    ] {
        let mut catalog = purchases_catalog_without_value_role();
        catalog.relation_schema.columns[1].logical_type = logical;
        catalog.relation_schema.columns[1].physical_arrow_type = physical;
        let fingerprint =
            SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
        catalog.schema_fingerprint = fingerprint.clone();
        catalog.incremental_relation.schema_fingerprint = fingerprint;
        assert!(validate_supported_view_sql(
            "select user_id, avg(amount) as average from purchases group by user_id",
            &catalog
        )
        .is_err());
    }
}

#[test]
fn join_integer_avg_accepts_all_widths_and_keeps_sum_closed() {
    let widths = [
        (VelorixLogicalTypeV1::Int8, ArrowPhysicalTypeV1::Int8),
        (VelorixLogicalTypeV1::Int16, ArrowPhysicalTypeV1::Int16),
        (VelorixLogicalTypeV1::Int32, ArrowPhysicalTypeV1::Int32),
        (VelorixLogicalTypeV1::Int64, ArrowPhysicalTypeV1::Int64),
        (VelorixLogicalTypeV1::UInt8, ArrowPhysicalTypeV1::UInt8),
        (VelorixLogicalTypeV1::UInt16, ArrowPhysicalTypeV1::UInt16),
        (VelorixLogicalTypeV1::UInt32, ArrowPhysicalTypeV1::UInt32),
        (VelorixLogicalTypeV1::UInt64, ArrowPhysicalTypeV1::UInt64),
    ];
    for (logical, physical) in widths {
        let mut accounts = accounts_catalog();
        accounts.relation_schema.columns[1].logical_type = logical;
        accounts.relation_schema.columns[1].physical_arrow_type = physical.clone();
        let fingerprint =
            SchemaFingerprintV1::for_relation_schema(&accounts.relation_schema).unwrap();
        accounts.schema_fingerprint = fingerprint.clone();
        accounts.incremental_relation.schema_fingerprint = fingerprint;
        let catalogs = [scores_catalog(), accounts];
        let sql = "select a.account_id, sum(s.score) as sum, count(*) as count, avg(a.limit) filter (where s.score > 0) as avg_limit from scores s join accounts a on s.user_id = a.account_id group by a.account_id";
        let mut output = join_decimal_avg_output_schema();
        output.columns[3].nullable = true;
        let plan = lower_supported_join_view_sql_to_logical_plan(sql, &catalogs, &output).unwrap();
        let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } =
            &plan.execution
        else {
            panic!("expected join aggregate")
        };
        assert!(supported.aggregate_filter_exprs.contains_key("avg_limit"));
        assert_eq!(output.columns[3].data_type, SqlDataType::Float64);
        validate_logical_view_plan(&plan).unwrap();
        if physical != ArrowPhysicalTypeV1::Int64 {
            assert!(validate_supported_join_view_sql("select a.account_id, sum(s.score) as sum, count(*) as count, sum(a.limit) as total from scores s join accounts a on s.user_id = a.account_id group by a.account_id", &catalogs).is_err());
        }
    }
    for (logical, physical) in [
        (VelorixLogicalTypeV1::Bool, ArrowPhysicalTypeV1::Boolean),
        (VelorixLogicalTypeV1::Utf8, ArrowPhysicalTypeV1::Utf8),
    ] {
        let mut accounts = accounts_catalog();
        accounts.relation_schema.columns[1].logical_type = logical;
        accounts.relation_schema.columns[1].physical_arrow_type = physical;
        let fingerprint =
            SchemaFingerprintV1::for_relation_schema(&accounts.relation_schema).unwrap();
        accounts.schema_fingerprint = fingerprint.clone();
        accounts.incremental_relation.schema_fingerprint = fingerprint;
        assert!(validate_supported_join_view_sql("select a.account_id, sum(s.score) as sum, count(*) as count, avg(a.limit) as average from scores s join accounts a on s.user_id = a.account_id group by a.account_id", &[scores_catalog(), accounts]).is_err());
    }
}

#[test]
fn single_key_aggregate_sql_accepts_decimal_avg_as_float64_output() {
    let mut catalog = purchases_catalog_without_value_role();
    let amount = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "amount")
        .unwrap();
    amount.logical_type = VelorixLogicalTypeV1::Decimal {
        precision: 12,
        scale: 2,
    };
    amount.physical_arrow_type = ArrowPhysicalTypeV1::Decimal128 {
        precision: 12,
        scale: 2,
    };
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("decimal catalog should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;

    let output_schema = RelationSchema {
        relation_id: "purchases_by_user".to_string(),
        relation_name: "purchases_by_user".to_string(),
        relation_version: "v1".to_string(),
        schema_fingerprint:
            "sha256:00000000000000000000000000000000000000000000000000000000000000da".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "average".to_string(),
                data_type: SqlDataType::Float64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    };

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, avg(amount) as average from purchases group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } = plan.execution else {
        panic!("expected single-key aggregate execution");
    };
    assert!(plan.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Avg
            && aggregate.input_column_id.as_deref() == Some("amount")
            && aggregate.output_column_id == "average"
    }));
}

#[test]
fn single_key_aggregate_sql_rejects_nullable_decimal_value_aggregates() {
    let mut nullable_decimal_catalog = purchases_catalog_without_value_role();
    let amount = nullable_decimal_catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "amount")
        .unwrap();
    amount.logical_type = VelorixLogicalTypeV1::Decimal {
        precision: 12,
        scale: 2,
    };
    amount.physical_arrow_type = ArrowPhysicalTypeV1::Decimal128 {
        precision: 12,
        scale: 2,
    };
    amount.nullable = true;
    let schema_fingerprint =
        SchemaFingerprintV1::for_relation_schema(&nullable_decimal_catalog.relation_schema)
            .expect("nullable decimal catalog should fingerprint");
    nullable_decimal_catalog.schema_fingerprint = schema_fingerprint.clone();
    nullable_decimal_catalog
        .incremental_relation
        .schema_fingerprint = schema_fingerprint;

    for sql in [
        "select user_id, sum(amount) as total from purchases group by user_id",
        "select user_id, avg(amount) as average from purchases group by user_id",
        "select user_id, min(amount) as smallest from purchases group by user_id",
        "select user_id, max(amount) as largest from purchases group by user_id",
    ] {
        let error = validate_supported_view_sql(sql, &nullable_decimal_catalog).unwrap_err();
        assert!(
            error.to_string().contains(
                "nullable Decimal value aggregates require an explicitly supported decimal runtime"
            ),
            "unexpected error for {sql}: {error}"
        );
    }

    let nonnullable_decimal_catalog = {
        let mut catalog = nullable_decimal_catalog;
        catalog.relation_schema.columns[1].nullable = false;
        let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
            .expect("non-nullable decimal catalog should fingerprint");
        catalog.schema_fingerprint = schema_fingerprint.clone();
        catalog.incremental_relation.schema_fingerprint = schema_fingerprint;
        catalog
    };
    for sql in [
        "select user_id, sum(amount) as total from purchases group by user_id",
        "select user_id, avg(amount) as average from purchases group by user_id",
        "select user_id, min(amount) as smallest from purchases group by user_id",
        "select user_id, max(amount) as largest from purchases group by user_id",
    ] {
        validate_supported_view_sql(sql, &nonnullable_decimal_catalog)
            .unwrap_or_else(|error| panic!("non-nullable decimal SQL rejected: {sql}: {error}"));
    }
}

#[test]
fn percentile_families_reject_non_int64_input_columns() {
    let string_catalog = scores_with_category_catalog();
    let mut decimal_catalog = purchases_catalog_without_value_role();
    let amount = decimal_catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "amount")
        .unwrap();
    amount.logical_type = VelorixLogicalTypeV1::Decimal {
        precision: 12,
        scale: 2,
    };
    amount.physical_arrow_type = ArrowPhysicalTypeV1::Decimal128 {
        precision: 12,
        scale: 2,
    };
    let schema_fingerprint =
        SchemaFingerprintV1::for_relation_schema(&decimal_catalog.relation_schema)
            .expect("decimal catalog should fingerprint");
    decimal_catalog.schema_fingerprint = schema_fingerprint.clone();
    decimal_catalog.incremental_relation.schema_fingerprint = schema_fingerprint;

    for (catalog, group_key, input, aggregate) in [
        (&string_catalog, "user_id", "category", "median(category)"),
        (
            &string_catalog,
            "user_id",
            "category",
            "percentile_disc(category, 0.5)",
        ),
        (
            &string_catalog,
            "user_id",
            "category",
            "percentile_cont(category, 0.5)",
        ),
        (&decimal_catalog, "user_id", "amount", "median(amount)"),
        (
            &decimal_catalog,
            "user_id",
            "amount",
            "percentile_disc(amount, 0.5)",
        ),
        (
            &decimal_catalog,
            "user_id",
            "amount",
            "percentile_cont(amount, 0.5)",
        ),
    ] {
        let sql = format!(
            "select {group_key}, {aggregate} as result from {} group by {group_key}",
            catalog.relation_schema.relation_name
        );
        let error = validate_supported_view_sql(&sql, catalog).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("currently supports only Int64 input columns"),
            "expected Int64-only rejection for `{input}` in `{sql}`, got {error}"
        );
    }
}

#[test]
fn tumbling_event_time_aggregate_sql_lowers_to_hashed_logical_view_plan() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') where amount > 0 and event_time >= 0 group by user_id, window_start, window_end having total_amount > 6 and event_count > 0";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    assert_eq!(plan.plan_version, LOGICAL_VIEW_PLAN_VERSION_V2);
    assert!(plan
        .plan_hash
        .as_ref()
        .is_some_and(|hash| hash.starts_with(LOGICAL_VIEW_PLAN_HASH_PREFIX)));
    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert_eq!(supported.input_relation_id, "purchases");
    assert_eq!(supported.group_key_column_id, "user_id");
    assert_eq!(supported.event_time_column_id, "event_time");
    assert_eq!(supported.window_size_ns, 60_000_000_000);
    assert_eq!(
        supported
            .predicate_expr
            .as_ref()
            .expect("window WHERE should be admitted")
            .leaf_predicates()
            .len(),
        2
    );
    assert_eq!(
        plan.nodes
            .iter()
            .filter(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { input, .. } if input.starts_with("scan_input") || input.starts_with("filter_window_input")))
            .count(),
        2
    );
    assert_eq!(
        supported
            .having_expr
            .as_ref()
            .expect("window HAVING should be admitted")
            .leaf_predicates()
            .len(),
        2
    );
    assert_eq!(
        plan.nodes
            .iter()
            .filter(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { input, .. } if input.starts_with("aggregate_tumbling_window") || input.starts_with("filter_window_aggregate")))
            .count(),
        2
    );
    assert!(plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::TumblingWindow { .. })));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_accepts_descriptor_and_bare_event_time_arguments() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let bare_sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end";
    let descriptor_sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, DESCRIPTOR(event_time), interval '60 seconds') group by user_id, window_start, window_end";
    let bare =
        lower_supported_tumbling_window_sql_to_logical_plan(bare_sql, &catalog, &output_schema)
            .unwrap();
    let descriptor = lower_supported_tumbling_window_sql_to_logical_plan(
        descriptor_sql,
        &catalog,
        &output_schema,
    )
    .unwrap();
    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: bare } = bare.execution
    else {
        panic!("expected event-time aggregate plan");
    };
    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: descriptor } =
        descriptor.execution
    else {
        panic!("expected event-time aggregate plan");
    };
    assert_eq!(bare, descriptor);
    assert_eq!(descriptor.event_time_column_id, "event_time");
}

#[test]
fn tumbling_event_time_aggregate_accepts_window_start_without_window_end() {
    let catalog = purchases_event_time_catalog();
    let mut output_schema = purchases_window_output_schema();
    output_schema.columns.remove(2);
    output_schema.columns.remove(3);
    output_schema.primary_key.pop();
    output_schema.schema_fingerprint = format!("sha256:{}", "a".repeat(64));
    let sql = "SELECT user_id, window_start, SUM(amount) AS total_amount FROM TUMBLE(purchases, DESCRIPTOR(event_time), INTERVAL '2' MINUTE) GROUP BY user_id, window_start";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();
    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan } = plan.execution else {
        panic!("expected event-time aggregate plan");
    };
    assert!(plan.window_end_output_column_id.is_empty());
    assert_eq!(plan.window_size_ns, 120_000_000_000);
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_matching_aggregate_filter_predicates() {
    let catalog = purchases_event_time_catalog();
    let mut output_schema = purchases_window_output_schema();
    output_schema.columns[3].nullable = true;
    let sql = "select user_id, window_start, window_end, sum(amount) filter (where amount > 5) as total_amount, count(*) filter (where amount > 5) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert!(supported.predicate_expr.is_none());
    assert_eq!(supported.aggregate_filter_exprs.len(), 2);
    for name in ["total_amount", "event_count"] {
        let leaves = supported.aggregate_filter_exprs[name].leaf_predicates();
        assert_eq!(leaves.len(), 1);
        assert_eq!(leaves[0].column_id, "amount");
        assert_eq!(leaves[0].op, PredicateOp::Gt);
    }
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn window_shared_filters_stay_after_where_for_all_window_kinds() {
    let catalog = purchases_event_time_catalog();
    for window in [
        "TUMBLE(purchases, event_time, INTERVAL '60 seconds')",
        "HOP(purchases, event_time, INTERVAL '30 seconds', INTERVAL '60 seconds')",
        "SESSION(purchases, event_time, INTERVAL '30 seconds')",
    ] {
        let sql = format!("select user_id, window_start, window_end, sum(amount) filter (where amount > 10) as total_amount, count(*) filter (where amount > 10) as event_count from {window} where amount < 0 group by user_id, window_start, window_end");
        let plan = validate_supported_tumbling_window_sql(&sql, &catalog).unwrap();
        assert_eq!(
            plan.predicate_expr.as_ref().unwrap().leaf_predicates()[0].op,
            PredicateOp::Lt,
            "{window}"
        );
        assert_eq!(plan.aggregate_filter_exprs.len(), 2, "{window}");
        for name in ["total_amount", "event_count"] {
            assert_eq!(
                plan.aggregate_filter_exprs[name].leaf_predicates()[0].op,
                PredicateOp::Gt,
                "{window}"
            );
        }
    }
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_identity_cte_source_filters() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "with purchase_source as (select * from purchases where amount > 5) select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchase_source, event_time, interval '60 seconds') where user_id <> 'bob' group by user_id, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    let predicates = supported
        .predicate_expr
        .as_ref()
        .expect("CTE and outer WHERE should lower to window input predicate")
        .leaf_predicates();
    assert_eq!(predicates.len(), 2);
    assert!(predicates
        .iter()
        .any(|predicate| predicate.column_id == "amount" && predicate.op == PredicateOp::Gt));
    assert!(predicates
        .iter()
        .any(|predicate| predicate.column_id == "user_id" && predicate.op == PredicateOp::NotEq));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_derived_table_source_filters() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select p.user_id, window_start, window_end, sum(p.amount) as total_amount, count(*) as event_count from (select * from purchases where amount > 5) p where p.user_id <> 'bob' group by p.user_id, tumble(interval '60 seconds')";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    let predicates = supported
        .predicate_expr
        .as_ref()
        .expect("derived table and outer WHERE should lower to window input predicate")
        .leaf_predicates();
    assert_eq!(predicates.len(), 2);
    assert!(predicates
        .iter()
        .any(|predicate| predicate.column_id == "amount" && predicate.op == PredicateOp::Gt));
    assert!(predicates
        .iter()
        .any(|predicate| predicate.column_id == "user_id" && predicate.op == PredicateOp::NotEq));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_inner_source_alias_filters() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let cte_sql = "with purchase_source as (select * from purchases src where src.amount > 5) select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchase_source, event_time, interval '60 seconds') where user_id <> 'bob' group by user_id, window_start, window_end";
    let derived_sql = "select p.user_id, window_start, window_end, sum(p.amount) as total_amount, count(*) as event_count from (select * from purchases src where src.amount > 5) p where p.user_id <> 'bob' group by p.user_id, tumble(interval '60 seconds')";

    for sql in [cte_sql, derived_sql] {
        let plan =
            lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema)
                .unwrap();
        let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
            &plan.execution
        else {
            panic!("expected tumbling event-time aggregate execution");
        };
        let predicates = supported
            .predicate_expr
            .as_ref()
            .expect("source and outer filters should lower")
            .leaf_predicates();
        assert_eq!(predicates.len(), 2);
        assert!(predicates
            .iter()
            .any(|predicate| predicate.column_id == "amount" && predicate.op == PredicateOp::Gt));
        assert!(predicates.iter().any(
            |predicate| predicate.column_id == "user_id" && predicate.op == PredicateOp::NotEq
        ));
        validate_logical_view_plan(&plan).unwrap();
    }
}

#[test]
fn tumbling_aggregate_aliases_cannot_shadow_group_or_window_outputs() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    for sql in [
        "select user_id as bucket, window_start as BUCKET, window_end, sum(amount) as total_amount from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end",
        "select user_id, window_start, window_end as boundary, sum(amount) as BOUNDARY from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end",
        "select user_id, window_start as boundary, window_end, sum(amount) as BOUNDARY from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end",
        "select user_id, window_start, window_end, sum(amount) as total, count(*) as TOTAL from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end",
    ] {
        assert!(
            lower_supported_tumbling_window_sql_to_logical_plan(
                sql,
                &catalog,
                &output_schema,
            )
            .is_err(),
            "unexpectedly accepted alias collision: {sql}"
        );
    }
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_mixed_aggregate_filter_predicates() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) filter (where amount > 5) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert!(supported.predicate_expr.is_none());
    assert_eq!(supported.aggregate_filter_exprs.len(), 1);
    assert!(supported
        .aggregate_filter_exprs
        .contains_key("total_amount"));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_different_aggregate_filter_predicates() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) filter (where amount > 5) as total_amount, count(*) filter (where amount <= 5) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert!(supported.predicate_expr.is_none());
    assert_eq!(supported.aggregate_filter_exprs.len(), 2);
    assert!(supported
        .aggregate_filter_exprs
        .contains_key("total_amount"));
    assert!(supported.aggregate_filter_exprs.contains_key("event_count"));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_admits_or_where_without_fake_filter_node() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') where amount > 0 or user_id = 'alice' group by user_id, window_start, window_end having total_amount > 6 or event_count = 1";

    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert!(supported
        .predicate_expr
        .as_ref()
        .is_some_and(RowPredicateExpr::contains_or));
    assert!(supported
        .having_expr
        .as_ref()
        .is_some_and(AggregateOutputPredicateExpr::contains_or));
    assert!(!plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { input, .. } if input.starts_with("scan_input"))));
    assert!(!plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Filter { input, .. } if input.starts_with("aggregate_tumbling_window"))));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_arroyo_style_tumble_group_by() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from purchases group by user_id, tumble(interval '60 seconds')";

    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert_eq!(supported.input_relation_id, "purchases");
    assert_eq!(supported.event_time_column_id, "event_time");
    assert_eq!(supported.window_size_ns, 60_000_000_000);
    assert_eq!(supported.window_start_output_column_id, "window_start");
    assert_eq!(supported.window_end_output_column_id, "window_end");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn event_time_window_group_by_accepts_explicit_event_time_column_and_rejects_mismatch() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    for (sql, expected_kind) in [
        (
            "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from purchases group by user_id, tumble(event_time, interval '60 seconds')",
            SupportedEventTimeWindowKind::Tumbling,
        ),
        (
            "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from purchases group by user_id, tumble(descriptor(event_time), interval '60 seconds')",
            SupportedEventTimeWindowKind::Tumbling,
        ),
        (
            "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from purchases group by user_id, hop(event_time, interval '30 seconds', interval '60 seconds')",
            SupportedEventTimeWindowKind::Hopping,
        ),
        (
            "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from purchases group by user_id, session(event_time, interval '30 seconds')",
            SupportedEventTimeWindowKind::Session,
        ),
    ] {
        let plan =
            lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
                .unwrap_or_else(|err| panic!("expected {sql} to lower: {err}"));
        let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
            &plan.execution
        else {
            panic!("expected event-time aggregate execution for {sql}");
        };
        assert_eq!(supported.window_kind, expected_kind, "{sql}");
        assert_eq!(supported.event_time_column_id, "event_time", "{sql}");
        validate_logical_view_plan(&plan).unwrap();
    }
    let mismatched = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from purchases group by user_id, tumble(amount, interval '60 seconds')";
    assert!(lower_supported_sql_to_logical_plan(
        mismatched,
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .is_err());
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_sum_arithmetic_expression() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount + 1) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    let total = supported
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "total_amount")
        .unwrap();
    assert_eq!(total.function, LogicalPlanAggregateFunctionV1::Sum);
    assert_eq!(total.input_column_id.as_deref(), Some("amount"));
    assert!(total.input_expression.is_some());
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn window_sum_nullable_int64_expression_admission_is_scoped_and_checks_extrema() {
    let mut catalog = purchases_event_time_catalog();
    catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "amount")
        .unwrap()
        .nullable = true;
    refresh_catalog_fingerprint(&mut catalog);
    for source in [
        "tumble(purchases, event_time, interval '60 seconds')",
        "hop(purchases, event_time, interval '30 seconds', interval '60 seconds')",
        "session(purchases, event_time, interval '60 seconds')",
    ] {
        for expression in [
            "amount + 1",
            "abs(amount)",
            "coalesce(amount, 0)",
            "case when amount is null then amount + 1 else coalesce(amount, 0) end",
            "greatest(coalesce(amount, 0), 1)",
            "abs(least(coalesce(amount, 0), 1))",
        ] {
            let sql = format!("select user_id, window_start, window_end, sum({expression}) as total, count(*) as n from {source} group by user_id, window_start, window_end");
            let plan = validate_supported_tumbling_window_sql(&sql, &catalog)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert!(
                plan.aggregate_outputs[0].input_expression.is_some(),
                "{sql}"
            );
        }
        for expression in [
            "greatest(amount + 1, 0)",
            "abs(least(amount + 1, 0))",
            "case when amount is null then greatest(amount + 1, 0) else 1 end",
            "greatest(case when amount is null then amount + 1 else 1 end, 0)",
            "cast(amount as double)",
        ] {
            let sql = format!("select user_id, window_start, window_end, sum({expression}) as total, count(*) as n from {source} group by user_id, window_start, window_end");
            assert!(
                validate_supported_tumbling_window_sql(&sql, &catalog).is_err(),
                "{sql}"
            );
        }
        let sql = format!("select user_id, window_start, window_end, avg(amount + 1) as mean, count(*) as n from {source} group by user_id, window_start, window_end");
        assert!(validate_supported_tumbling_window_sql(&sql, &catalog).is_err());
    }
    assert!(validate_supported_view_sql(
        "select user_id, sum(amount + 1) as total from purchases group by user_id",
        &catalog
    )
    .is_err());
    let projection = validate_supported_filter_project_sql(
        "select user_id, amount + 1 as adjusted from purchases",
        &catalog,
    )
    .unwrap();
    assert!(projection.value_columns.is_empty());
    assert_eq!(projection.typed_value_columns.len(), 1);
    let typed = &projection.typed_value_columns[0];
    assert_eq!(typed.output_column_id, "adjusted");
    assert_eq!(typed.program.root.result_type, RuntimeScalarTypeV1::Int64);
    assert!(typed.program.root.nullable);
    assert!(matches!(
        &typed.program.root.kind,
        TypedExprKindV1::Call {
            function: BuiltinScalarFunctionV1::AddInt64,
            ..
        }
    ));
}

#[test]
fn tumbling_event_time_aggregate_sql_binds_computed_function_having_to_projected_output() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount + 1) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end having sum(amount + 1) > 10";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    let total = supported
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "total_amount")
        .unwrap();
    assert!(total.input_expression.is_some());
    assert_eq!(
        supported.having_expr.as_ref().unwrap().leaf_predicates()[0].output_column_id,
        "total_amount"
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_rejects_non_matching_computed_function_having() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount + 1) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end having sum(amount + 2) > 10";

    let error = lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema)
        .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_min_max_arithmetic_expression() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_stats_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count, min(amount + 1) as minimum_amount, max(amount + 1) as maximum_amount, avg(amount) as average_amount from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    for (column_id, function) in [
        ("minimum_amount", LogicalPlanAggregateFunctionV1::Min),
        ("maximum_amount", LogicalPlanAggregateFunctionV1::Max),
    ] {
        let output = supported
            .aggregate_outputs
            .iter()
            .find(|output| output.output_column_id == column_id)
            .unwrap();
        assert_eq!(output.function, function);
        assert_eq!(output.input_column_id.as_deref(), Some("amount"));
        assert!(output.input_expression.is_some());
    }
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_avg_arithmetic_expression() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_stats_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count, min(amount) as minimum_amount, max(amount) as maximum_amount, avg(amount + 1) as average_amount from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    let average = supported
        .aggregate_outputs
        .iter()
        .find(|output| output.output_column_id == "average_amount")
        .unwrap();
    assert_eq!(average.function, LogicalPlanAggregateFunctionV1::Avg);
    assert_eq!(average.input_column_id.as_deref(), Some("amount"));
    assert!(average.input_expression.is_some());
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_mixed_aggregate_filters_with_having_and_top_k() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) filter (where amount > 5) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end having total_amount > 0 order by total_amount desc limit 2";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert!(supported.predicate_expr.is_none());
    assert_eq!(supported.aggregate_filter_exprs.len(), 1);
    assert!(supported
        .aggregate_filter_exprs
        .contains_key("total_amount"));
    assert!(supported.having_expr.is_some());
    assert_eq!(
        supported.top_k.as_ref().unwrap().order_output_column_id,
        "total_amount"
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_subsecond_interval_units() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '500 milliseconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert_eq!(supported.window_size_ns, 500_000_000);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_relation_alias_qualified_columns() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select p.user_id as user, window_start as start_time, window_end as end_time, sum(p.amount) as total_amount, count(1) as event_count from purchases as p where p.amount > 0 group by p.user_id, tumble(interval '60 seconds') having sum(p.amount) > 10 and count(1) > 0";

    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert_eq!(supported.input_relation_id, "purchases");
    assert_eq!(supported.group_key_column_id, "user_id");
    assert_eq!(supported.output_key_column_id, "user");
    assert_eq!(supported.window_start_output_column_id, "start_time");
    assert_eq!(supported.window_end_output_column_id, "end_time");
    assert_eq!(supported.sum_value_column_id, "amount");
    assert_eq!(
        supported
            .predicate_expr
            .as_ref()
            .expect("qualified window WHERE should be admitted")
            .leaf_predicates()
            .len(),
        1
    );
    assert_eq!(
        supported
            .having_expr
            .as_ref()
            .expect("qualified window HAVING should be admitted")
            .leaf_predicates()
            .len(),
        2
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_group_by_projected_key_alias() {
    let catalog = purchases_event_time_catalog();
    let mut output_schema = purchases_window_output_schema();
    output_schema.columns[0].name = "customer".to_string();
    output_schema.primary_key[0] = "customer".to_string();
    let sql = "select user_id as customer, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by customer, window_start, window_end";

    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert_eq!(supported.group_key_column_id, "user_id");
    assert_eq!(supported.output_key_column_id, "customer");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_group_by_all() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by all";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert_eq!(supported.group_key_column_id, "user_id");
    assert_eq!(supported.window_size_ns, 60_000_000_000);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_plain_distinct_grouped_output() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select distinct user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { .. }
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_lowers_count_distinct_projection() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(distinct amount) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected window runtime execution");
    };
    assert_eq!(
        supported.aggregate_outputs[1].function,
        LogicalPlanAggregateFunctionV1::CountDistinct
    );
    assert_eq!(
        supported.aggregate_outputs[1].input_column_id.as_deref(),
        Some("amount")
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_filtered_count_distinct_with_mixed_filters() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) filter (where amount > 5) as total_amount, count(distinct amount) filter (where amount > 0) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected window runtime execution");
    };
    assert_eq!(
        supported.aggregate_outputs[1].function,
        LogicalPlanAggregateFunctionV1::CountDistinct
    );
    assert_eq!(
        supported.aggregate_outputs[1].input_column_id.as_deref(),
        Some("amount")
    );
    assert_eq!(supported.aggregate_filter_exprs.len(), 2);
    assert!(supported
        .aggregate_filter_exprs
        .contains_key("total_amount"));
    assert!(supported.aggregate_filter_exprs.contains_key("event_count"));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_nullable_column_count() {
    let mut catalog = purchases_event_time_catalog();
    let amount = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "amount")
        .unwrap();
    amount.nullable = true;
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("nullable event-time purchases catalog should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(amount) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected window runtime execution");
    };
    assert_eq!(
        supported.aggregate_outputs[1].function,
        LogicalPlanAggregateFunctionV1::Count
    );
    assert_eq!(
        supported.aggregate_outputs[1].input_column_id.as_deref(),
        Some("amount")
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_filtered_nullable_column_count() {
    let mut catalog = purchases_event_time_catalog();
    let amount = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "amount")
        .unwrap();
    amount.nullable = true;
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("nullable event-time purchases catalog should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) filter (where amount > 5) as total_amount, count(amount) filter (where event_time >= 0) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected window runtime execution");
    };
    assert_eq!(
        supported.aggregate_outputs[1].function,
        LogicalPlanAggregateFunctionV1::Count
    );
    assert_eq!(
        supported.aggregate_outputs[1].input_column_id.as_deref(),
        Some("amount")
    );
    assert_eq!(supported.aggregate_filter_exprs.len(), 2);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_group_by_first_projection_ordinal() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by 1, window_start, window_end";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert_eq!(supported.group_key_column_id, "user_id");
    assert_eq!(supported.output_key_column_id, "user_id");
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_accepts_trailing_order_by_without_changing_materialization() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end order by user_id, window_start";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { .. }
    ));
}

#[test]
fn tumbling_event_time_aggregate_sql_lowers_order_by_limit_top_k() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end order by total_amount desc limit 1";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert_eq!(
        supported.top_k.as_ref().map(|top_k| (
            top_k.order_output_column_id.as_str(),
            top_k.descending,
            top_k.limit
        )),
        Some(("total_amount", true, 1))
    );
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 1,
            ..
        } if order_by.column_id == "total_amount"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_lowers_order_by_limit_offset_top_k() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end order by total_amount desc limit 2 offset 1";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    let top_k = supported.top_k.as_ref().unwrap();
    assert_eq!(top_k.order_output_column_id, "total_amount");
    assert!(top_k.descending);
    assert_eq!(top_k.limit, 2);
    assert_eq!(top_k.offset, 1);
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 2,
            offset: 1,
            ..
        } if order_by.column_id == "total_amount"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_rejects_unsupported_limit_offset_shapes() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let cases = [
        "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end order by total_amount desc limit 2 offset event_time",
        "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end order by total_amount desc limit 2 offset -1",
        "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end order by total_amount desc limit 1, 2",
    ];

    for sql in cases {
        let error =
            lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema)
                .unwrap_err();

        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { .. }),
            "{error}"
        );
    }
}

#[test]
fn tumbling_event_time_aggregate_sql_binds_order_by_sum_function_to_projected_top_k_output() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end order by sum(amount) desc limit 1";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert_eq!(
        supported
            .top_k
            .as_ref()
            .map(|top_k| top_k.order_output_column_id.as_str()),
        Some("total_amount")
    );
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 1,
            ..
        } if order_by.column_id == "total_amount"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_binds_filtered_order_by_sum_function_to_projected_top_k_output(
) {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) filter (where amount > 5) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end order by sum(amount) filter (where amount > 5) desc limit 1";

    let plan =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert_eq!(
        supported
            .top_k
            .as_ref()
            .map(|top_k| top_k.order_output_column_id.as_str()),
        Some("total_amount")
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_rejects_function_order_by_filtered_aggregate_top_k() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) filter (where amount > 5) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end order by sum(amount) desc limit 1";

    let error = lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output_schema)
        .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(error.to_string().contains(
        "materialized top-k ORDER BY aggregate function must reference one unfiltered projected aggregate output"
    ));
}

#[test]
fn hopping_event_time_aggregate_sql_lowers_to_window_plan() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from purchases group by user_id, hop(interval '30 seconds', interval '60 seconds')";

    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected event-time aggregate execution");
    };
    assert_eq!(supported.window_kind, SupportedEventTimeWindowKind::Hopping);
    assert_eq!(supported.window_size_ns, 60_000_000_000);
    assert_eq!(supported.hop_slide_ns, Some(30_000_000_000));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn hopping_event_time_aggregate_sql_accepts_from_hop_table_function() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from hop(purchases, event_time, interval '30 seconds', interval '60 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected event-time aggregate execution");
    };
    assert_eq!(supported.window_kind, SupportedEventTimeWindowKind::Hopping);
    assert_eq!(supported.window_size_ns, 60_000_000_000);
    assert_eq!(supported.hop_slide_ns, Some(30_000_000_000));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn session_event_time_aggregate_sql_lowers_to_window_plan() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from purchases group by user_id, session(interval '30 seconds')";

    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected event-time aggregate execution");
    };
    assert_eq!(supported.window_kind, SupportedEventTimeWindowKind::Session);
    assert_eq!(supported.window_size_ns, 30_000_000_000);
    assert_eq!(supported.session_gap_ns, Some(30_000_000_000));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn session_event_time_aggregate_sql_accepts_from_session_table_function() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from session(purchases, event_time, interval '30 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected event-time aggregate execution");
    };
    assert_eq!(supported.window_kind, SupportedEventTimeWindowKind::Session);
    assert_eq!(supported.window_size_ns, 30_000_000_000);
    assert_eq!(supported.session_gap_ns, Some(30_000_000_000));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_lowers_min_max_avg_outputs() {
    let catalog = purchases_event_time_catalog();
    let output_schema = purchases_window_stats_output_schema();
    let sql = "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count, min(amount) as minimum_amount, max(amount) as maximum_amount, avg(amount) as average_amount from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end";

    let plan =
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output_schema)
            .unwrap();

    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &plan.execution
    else {
        panic!("expected tumbling event-time aggregate execution");
    };
    assert_eq!(supported.sum_value_column_id, "amount");
    assert_eq!(supported.aggregate_outputs.len(), 5);
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Sum
            && aggregate.input_column_id.as_deref() == Some("amount")
            && aggregate.output_column_id == "total_amount"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Count
            && aggregate.input_column_id.is_none()
            && aggregate.output_column_id == "event_count"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Min
            && aggregate.input_column_id.as_deref() == Some("amount")
            && aggregate.output_column_id == "minimum_amount"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Max
            && aggregate.input_column_id.as_deref() == Some("amount")
            && aggregate.output_column_id == "maximum_amount"
    }));
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Avg
            && aggregate.input_column_id.as_deref() == Some("amount")
            && aggregate.output_column_id == "average_amount"
    }));
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::Aggregate { accumulators, .. }
            if accumulators
                .iter()
                .any(|acc| acc.function == LogicalPlanAggregateFunctionV1::Min)
                && accumulators
                    .iter()
                    .any(|acc| acc.function == LogicalPlanAggregateFunctionV1::Max)
                && accumulators
                    .iter()
                    .any(|acc| acc.function == LogicalPlanAggregateFunctionV1::Avg)
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn tumbling_event_time_aggregate_sql_requires_declared_event_time_column() {
    let catalog = purchases_catalog_without_value_role();
    let error = validate_supported_tumbling_window_sql(
        "select user_id, window_start, window_end, sum(amount) as total_amount, count(*) as event_count from tumble(purchases, event_time, interval '60 seconds') group by user_id, window_start, window_end",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(error.to_string().contains("event-time column"));
}

fn scores_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_user".to_string(),
        relation_name: "scores_by_user".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000001".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "sum".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    }
}

fn scores_projected_stats_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_user".to_string(),
        relation_name: "scores_by_user".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000007".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "total_score".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "score_events".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "average_score".to_string(),
                data_type: SqlDataType::Float64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    }
}

fn scores_min_max_avg_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_user_stats".to_string(),
        relation_name: "scores_by_user_stats".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000011".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "min_pos".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "max_nonpos".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "avg_hi".to_string(),
                data_type: SqlDataType::Float64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    }
}

fn scores_multi_input_stats_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_user_multi_input_stats".to_string(),
        relation_name: "scores_by_user_multi_input_stats".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint: "scores-multi-input-stats-v1".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "sum_score".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "min_adj".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "max_adj".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "avg_adj".to_string(),
                data_type: SqlDataType::Float64,
                nullable: false,
            },
            ColumnSchema {
                name: "count_adj".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    }
}

fn scores_projection_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "positive_scores".to_string(),
        relation_name: "positive_scores".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint: "scores-projection-v1".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "score".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    }
}

fn scores_distinct_score_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "positive_scores".to_string(),
        relation_name: "positive_scores".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint: "scores-distinct-score-v1".to_string(),
        columns: vec![ColumnSchema {
            name: "score".to_string(),
            data_type: SqlDataType::Int64,
            nullable: false,
        }],
        primary_key: vec!["score".to_string()],
    }
}

fn scores_key_only_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "positive_scores".to_string(),
        relation_name: "positive_scores".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint: "scores-key-only-v1".to_string(),
        columns: vec![ColumnSchema {
            name: "user_id".to_string(),
            data_type: SqlDataType::Utf8,
            nullable: false,
        }],
        primary_key: vec!["user_id".to_string()],
    }
}

fn scores_row_number_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "ranked_scores".to_string(),
        relation_name: "ranked_scores".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint: "scores-row-number-v1".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "rank".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    }
}

fn scores_count_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_user_count".to_string(),
        relation_name: "scores_by_user_count".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:000000000000000000000000000000000000000000000000000000000000000a".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    }
}

fn purchases_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "purchases_by_user".to_string(),
        relation_name: "purchases_by_user".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000003".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "sum".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    }
}

fn scores_computed_projection_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "positive_scores".to_string(),
        relation_name: "positive_scores".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint: "scores-computed-projection-v1".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "normalized_score".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    }
}

fn scores_adjusted_projection_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "positive_scores".to_string(),
        relation_name: "positive_scores".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint: "scores-adjusted-projection-v1".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "adjusted_score".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    }
}

fn scores_duplicate_computed_projection_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "positive_scores".to_string(),
        relation_name: "positive_scores".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint: "scores-duplicate-computed-projection-v1".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "adjusted_score".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "adjusted_score_copy".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    }
}

fn purchases_avg_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "purchase_metrics_by_user".to_string(),
        relation_name: "purchase_metrics_by_user".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000004".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "total".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "events".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "average".to_string(),
                data_type: SqlDataType::Float64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    }
}

fn purchases_min_max_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "purchase_extrema_by_user".to_string(),
        relation_name: "purchase_extrema_by_user".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000005".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "smallest".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "largest".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    }
}

fn purchases_window_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "purchases_by_user_minute".to_string(),
        relation_name: "purchases_by_user_minute".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000008".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "window_start".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "window_end".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "total_amount".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "event_count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec![
            "user_id".to_string(),
            "window_start".to_string(),
            "window_end".to_string(),
        ],
    }
}

fn purchases_window_stats_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "purchases_by_user_minute_stats".to_string(),
        relation_name: "purchases_by_user_minute_stats".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000009".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "window_start".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "window_end".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "total_amount".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "event_count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "minimum_amount".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "maximum_amount".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "average_amount".to_string(),
                data_type: SqlDataType::Float64,
                nullable: false,
            },
        ],
        primary_key: vec![
            "user_id".to_string(),
            "window_start".to_string(),
            "window_end".to_string(),
        ],
    }
}

fn latest_item_status_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "latest_item_status".to_string(),
        relation_name: "latest_item_status".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000007".to_string(),
        columns: vec![
            ColumnSchema {
                name: "key".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "flag".to_string(),
                data_type: SqlDataType::Bool,
                nullable: false,
            },
        ],
        primary_key: vec!["key".to_string()],
    }
}

fn item_status_flag_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "item_enabled_flags".to_string(),
        relation_name: "item_enabled_flags".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint: "item-status-flag-v1".to_string(),
        columns: vec![
            ColumnSchema {
                name: "key".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "enabled_flag".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["key".to_string()],
    }
}

fn join_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_account".to_string(),
        relation_name: "scores_by_account".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000002".to_string(),
        columns: vec![
            ColumnSchema {
                name: "account".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "sum".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["account".to_string()],
    }
}

fn join_decimal_avg_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_account_decimal_avg".to_string(),
        relation_name: "scores_by_account_decimal_avg".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000018".to_string(),
        columns: vec![
            ColumnSchema {
                name: "account_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "sum".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "avg_limit".to_string(),
                data_type: SqlDataType::Float64,
                nullable: false,
            },
        ],
        primary_key: vec!["account_id".to_string()],
    }
}

fn join_count_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_account_count".to_string(),
        relation_name: "scores_by_account_count".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000013".to_string(),
        columns: vec![
            ColumnSchema {
                name: "account_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["account_id".to_string()],
    }
}

fn join_distinct_count_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_account_distinct_count".to_string(),
        relation_name: "scores_by_account_distinct_count".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000014".to_string(),
        columns: vec![
            ColumnSchema {
                name: "account_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "distinct_scores".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["account_id".to_string()],
    }
}

fn join_left_key_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_user".to_string(),
        relation_name: "scores_by_user".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000011".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "sum".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user".to_string()],
    }
}

fn join_alias_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_account_alias".to_string(),
        relation_name: "scores_by_account_alias".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000008".to_string(),
        columns: vec![
            ColumnSchema {
                name: "account_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "total_score".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "score_events".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["account_id".to_string()],
    }
}

fn join_stats_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_account_stats".to_string(),
        relation_name: "scores_by_account_stats".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000009".to_string(),
        columns: vec![
            ColumnSchema {
                name: "account_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "sum".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "min_score".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "max_score".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "avg_score".to_string(),
                data_type: SqlDataType::Float64,
                nullable: false,
            },
        ],
        primary_key: vec!["account_id".to_string()],
    }
}

fn join_right_stats_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_account_limits".to_string(),
        relation_name: "scores_by_account_limits".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:0000000000000000000000000000000000000000000000000000000000000010".to_string(),
        columns: vec![
            ColumnSchema {
                name: "account_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "sum".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "count_limit".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "distinct_limits".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "limit_sum".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "min_limit".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "max_limit".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "avg_limit".to_string(),
                data_type: SqlDataType::Float64,
                nullable: false,
            },
        ],
        primary_key: vec!["account_id".to_string()],
    }
}

#[test]
fn single_key_sum_count_fixture_sql_accepts_single_literal_comparison_filter() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select user_id, sum(score) as sum, count(*) as count from scores where score > -1 group by user_id",
        &catalog,
    )
    .unwrap();

    let predicate = plan.predicate.unwrap();
    assert_eq!(predicate.column_id, "score");
    assert_eq!(predicate.op, PredicateOp::Gt);
    assert_eq!(predicate.literal, json!(-1));
}

#[test]
fn filter_project_sql_accepts_computed_int64_projection() {
    let catalog = scores_catalog();
    let output_schema = scores_computed_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, -score + score / 2 + score % 3 as normalized_score from scores where score > 0",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    let [projection] = supported.value_columns.as_slice() else {
        panic!("expected one projection");
    };
    assert_eq!(projection.output_column_id, "normalized_score");
    assert!(projection.expression.is_some());
    assert_eq!(
        supported.predicate_expr.as_ref().unwrap().leaf_predicates()[0].column_id,
        "score"
    );
}

#[test]
fn filter_project_sql_accepts_scalar_expression_predicate() {
    let catalog = scores_catalog();
    let sql = "select user_id, score from scores where abs(score) > 10";
    assert!(matches!(
        lower_supported_filter_project_sql_to_logical_plan(sql, &catalog, &scores_output_schema()),
        Err(ViewPlanError::UnsupportedShape { .. })
    ));
    let output_schema = scores_projection_output_schema();

    let plan =
        lower_supported_filter_project_sql_to_logical_plan(sql, &catalog, &output_schema).unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    let Some(RowPredicateExpr::ScalarInt64Comparison {
        comparison_op,
        literal,
        ..
    }) = supported.predicate_expr.as_ref()
    else {
        panic!("expected scalar Int64 predicate expression");
    };
    assert_eq!(*comparison_op, PredicateOp::Gt);
    assert_eq!(*literal, json!(10));
}

#[test]
fn filter_project_sql_accepts_scalar_expression_vs_expression_predicate() {
    let catalog = scores_with_adjustment_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, score from scores where score + 1 > user_id_adjustment",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    let Some(RowPredicateExpr::ScalarInt64ExpressionComparison { comparison_op, .. }) =
        supported.predicate_expr.as_ref()
    else {
        panic!("expected scalar Int64 expression comparison predicate");
    };
    assert_eq!(*comparison_op, PredicateOp::Gt);
}

#[test]
fn filter_project_sql_rejects_non_int64_expression_vs_expression_predicate() {
    let catalog = scores_with_adjustment_catalog();
    let output_schema = scores_projection_output_schema();

    let error = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, score from scores where user_id > user_id_adjustment",
        &catalog,
        &output_schema,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn filter_project_sql_accepts_case_projection_over_bool_predicate() {
    let catalog = item_status_catalog();
    let output_schema = item_status_flag_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select key, case when flag = true then 1 else 0 end as enabled_flag from item_status",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    let [projection] = supported.value_columns.as_slice() else {
        panic!("expected one projection");
    };
    assert_eq!(projection.input_column_id, "flag");
    assert_eq!(projection.output_column_id, "enabled_flag");
    let Some(SupportedProjectionExpr::CaseInt64 { predicate, .. }) = &projection.expression else {
        panic!("expected CASE projection expression");
    };
    let predicates = predicate.leaf_predicates();
    let [predicate] = predicates.as_slice() else {
        panic!("expected one CASE predicate");
    };
    assert_eq!(predicate.column_id, "flag");
    assert_eq!(predicate.op, PredicateOp::Eq);
    assert_eq!(predicate.literal, json!(true));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_rejects_case_bool_predicate_non_bool_literals() {
    let catalog = item_status_catalog();
    let output_schema = item_status_flag_output_schema();

    for sql in [
        "select key, case when flag = 1 then 1 else 0 end as enabled_flag from item_status",
        "select key, case when flag = 'true' then 1 else 0 end as enabled_flag from item_status",
    ] {
        let error =
            lower_supported_filter_project_sql_to_logical_plan(sql, &catalog, &output_schema)
                .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("Boolean CASE predicates require Boolean literals"),
            "{error}"
        );
    }
}

#[test]
fn filter_project_sql_accepts_nullable_direct_projection() {
    let mut catalog = scores_catalog();
    let score = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "score")
        .unwrap();
    score.nullable = true;
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("nullable score catalog should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;
    let mut output_schema = scores_projection_output_schema();
    output_schema.columns[1].nullable = true;

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, score from scores where user_id is not null",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    assert_eq!(supported.value_columns[0].input_column_id, "score");
    assert!(supported.value_columns[0].expression.is_none());
}

#[test]
fn keyed_order_requires_a_projected_order_preserving_binding() {
    use velorix_core::view_plan::keyed_output_order;
    let schema = scores_projection_output_schema();
    let bind = |key: &str| {
        keyed_output_order(
            &format!("SELECT user_id, score FROM scores ORDER BY {key} DESC NULLS LAST"),
            &schema,
        )
    };
    let order = bind("CAST(score AS BIGINT)").unwrap();
    assert_eq!(order, bind("2").unwrap());
    assert_eq!(order[0].column, "score");
    assert!(order[0].descending && !order[0].nulls_first);
    for bad in [
        "CAST(user_id AS BIGINT)",
        "CAST(score AS INT)",
        "score + 1",
        "missing",
    ] {
        assert!(bind(bad).is_err(), "{bad}");
        assert!(lower_supported_filter_project_sql_to_logical_plan(
            &format!("SELECT user_id, score FROM scores WHERE score > 0 ORDER BY {bad}"),
            &scores_catalog(),
            &schema,
        )
        .is_err());
    }
    let sql = "SELECT user_id, min(score) AS first, min(score) AS second FROM scores GROUP BY user_id ORDER BY min(score)";
    let mut repeated = schema;
    repeated.columns[1].name = "first".into();
    repeated.columns.push(ColumnSchema {
        name: "second".into(),
        ..repeated.columns[1].clone()
    });
    assert_eq!(
        keyed_output_order(sql, &repeated).unwrap()[0].column,
        "first"
    );
}

#[test]
fn filter_project_sql_accepts_trailing_order_by_without_changing_materialization() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, score from scores where score > 0 order by score desc",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    assert_eq!(supported.value_columns.len(), 1);
    assert!(supported.predicate_expr.is_some());
    assert!(!plan
        .nodes
        .iter()
        .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::TopK { .. })));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_lowers_order_by_limit_top_k() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, score from scores where score > 0 order by score desc limit 2",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    let top_k = supported.top_k.as_ref().expect("top-k should be bound");
    assert_eq!(top_k.order_output_column_id, "score");
    assert!(top_k.descending);
    assert_eq!(top_k.limit, 2);
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 2,
            ..
        } if order_by.column_id == "score"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_lowers_order_by_fetch_first_top_k() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, score from scores where score > 0 order by score desc, user_id asc fetch first 2 rows only",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    let top_k = supported.top_k.as_ref().expect("top-k should be bound");
    assert_eq!(top_k.order_output_column_id, "score");
    assert_eq!(
        top_k.tie_breaker_output_column_id.as_deref(),
        Some("user_id")
    );
    assert!(top_k.descending);
    assert_eq!(top_k.limit, 2);
    assert_eq!(top_k.offset, 0);
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 2,
            offset: 0,
            ..
        } if order_by.column_id == "score"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_lowers_order_by_limit_offset_top_k() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, score from scores where score > 0 order by score desc, user_id asc limit 2 offset 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    let top_k = supported.top_k.as_ref().expect("top-k should be bound");
    assert_eq!(top_k.order_output_column_id, "score");
    assert_eq!(top_k.order_input_column_id.as_deref(), None);
    assert_eq!(
        top_k.tie_breaker_output_column_id.as_deref(),
        Some("user_id")
    );
    assert!(top_k.descending);
    assert_eq!(top_k.limit, 2);
    assert_eq!(top_k.offset, 1);
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 2,
            offset: 1,
            ..
        } if order_by.column_id == "score"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_lowers_order_by_metric_then_key_top_k() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, score from scores where score > 0 order by score desc, user_id asc limit 2",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    let top_k = supported.top_k.as_ref().expect("top-k should be bound");
    assert_eq!(top_k.order_output_column_id, "score");
    assert_eq!(
        top_k.tie_breaker_output_column_id.as_deref(),
        Some("user_id")
    );
    assert!(top_k.descending);
    assert_eq!(top_k.limit, 2);
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_lowers_hidden_input_order_by_limit_top_k() {
    let catalog = scores_catalog();
    let output_schema = scores_key_only_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id from scores where score > 0 order by score desc, user_id asc limit 10",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    assert!(supported.value_columns.is_empty());
    let top_k = supported.top_k.as_ref().expect("top-k should be bound");
    assert_eq!(top_k.order_output_column_id, "score");
    assert_eq!(top_k.order_input_column_id.as_deref(), Some("score"));
    assert_eq!(
        top_k.tie_breaker_output_column_id.as_deref(),
        Some("user_id")
    );
    assert!(top_k.descending);
    assert_eq!(top_k.limit, 10);
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 10,
            ..
        } if order_by.column_id == "score"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_rejects_hidden_nullable_order_by_limit_top_k() {
    let mut catalog = scores_catalog();
    let score = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "score")
        .unwrap();
    score.nullable = true;
    catalog.schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("nullable score catalog should fingerprint");
    catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();
    let output_schema = scores_key_only_output_schema();

    let error = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id from scores where score > 0 order by score desc, user_id asc limit 10",
        &catalog,
        &output_schema,
    )
    .unwrap_err();

    assert!(
        matches!(error, ViewPlanError::UnsupportedShape { .. }),
        "{error}"
    );
    assert!(
        error.to_string().contains("hidden ORDER BY column"),
        "{error}"
    );
}

#[test]
fn filter_project_sql_lowers_computed_order_by_limit_top_k() {
    let catalog = scores_catalog();
    let output_schema = scores_computed_projection_output_schema();

    let plan = lower_supported_filter_project_sql_to_logical_plan(
        "select user_id, -score + score / 2 + score % 3 as normalized_score from scores where score > 0 order by -score + score / 2 + score % 3 desc limit 2",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::FilterProject { plan: supported } = &plan.execution else {
        panic!("expected filter/project runtime execution");
    };
    let top_k = supported.top_k.as_ref().expect("top-k should be bound");
    assert_eq!(top_k.order_output_column_id, "normalized_score");
    assert!(top_k.descending);
    assert_eq!(top_k.limit, 2);
    assert!(plan.nodes.iter().any(|node| matches!(
        node,
        VelorixLogicalViewPlanNodeV1::TopK {
            order_by,
            descending: true,
            limit: 2,
            ..
        } if order_by.column_id == "normalized_score"
    )));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn filter_project_sql_rejects_unmatched_or_ambiguous_computed_order_by_limit_top_k() {
    let catalog = scores_catalog();

    let cases = [
        (
            "select user_id, score + 1 as adjusted_score from scores where score > 0 order by score + 2 desc limit 2",
            scores_adjusted_projection_output_schema(),
        ),
        (
            "select user_id, score + 1 as adjusted_score, score + 1 as adjusted_score_copy from scores where score > 0 order by score + 1 desc limit 2",
            scores_duplicate_computed_projection_output_schema(),
        ),
    ];
    for (sql, output_schema) in cases {
        let error =
            lower_supported_filter_project_sql_to_logical_plan(sql, &catalog, &output_schema)
                .unwrap_err();

        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { .. }),
            "{error}"
        );
        assert!(
            error
                .to_string()
                .contains("filter/project top-k ORDER BY computed expression"),
            "{error}"
        );
    }
}

#[test]
fn filter_project_sql_rejects_unsupported_order_by_limit_top_k_shapes() {
    let catalog = scores_catalog();
    let output_schema = scores_projection_output_schema();

    for sql in [
        "select user_id, score from scores where score > 0 limit 2",
        "select user_id, score from scores where score > 0 order by delta desc limit 2",
        "select user_id, score from scores where score > 0 order by score desc limit 2 offset delta",
        "select user_id, score from scores where score > 0 order by score desc limit 2 offset -1",
        "select user_id, score from scores where score > 0 order by score desc fetch first 2 rows with ties",
        "select user_id, score from scores where score > 0 order by score desc fetch first 50 percent rows only",
        "select user_id, score from scores where score > 0 order by score desc limit 2 fetch first 1 rows only",
    ] {
        let error =
            lower_supported_filter_project_sql_to_logical_plan(sql, &catalog, &output_schema)
                .unwrap_err();

        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { .. }),
            "{error}"
        );
    }
}

#[test]
fn two_input_pk_join_sum_count_fixture_sql_accepts_inner_equi_join_shape() {
    let orders = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[orders, accounts],
    )
    .unwrap();

    assert_eq!(plan.left_input_relation_id, "scores");
    assert_eq!(plan.right_input_relation_id, "accounts");
    assert_eq!(plan.left_join_key_column_id, "user_id");
    assert_eq!(plan.right_join_key_column_id, "account_id");
    assert_eq!(plan.group_key_relation_id, "accounts");
    assert_eq!(plan.group_key_column_id, "account_id");
    assert_eq!(plan.sum_value_relation_id, "scores");
    assert_eq!(plan.sum_value_column_id, "score");
}

#[test]
fn two_input_join_sql_accepts_generic_adapter_catalogs() {
    let scores = generic_adapter_catalog(scores_catalog());
    let accounts = generic_adapter_catalog(accounts_catalog());
    let output_schema = join_output_schema();

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
        &output_schema,
    )
    .unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { .. }
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_on_residual_predicates() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id and a.limit > 60 and s.score >= 5 group by a.account_id",
        &[scores, accounts],
    )
    .unwrap();

    let predicates = plan.predicate_expr.unwrap().leaf_predicates();
    assert_eq!(predicates.len(), 2);
    assert_eq!(predicates[0].relation_id, "accounts");
    assert_eq!(predicates[0].predicate.column_id, "limit");
    assert_eq!(predicates[0].predicate.op, PredicateOp::Gt);
    assert_eq!(predicates[0].predicate.literal, json!(60));
    assert_eq!(predicates[1].relation_id, "scores");
    assert_eq!(predicates[1].predicate.column_id, "score");
    assert_eq!(predicates[1].predicate.op, PredicateOp::GtEq);
    assert_eq!(predicates[1].predicate.literal, json!(5));
}

#[test]
fn two_input_join_sql_combines_on_residual_with_where_predicate() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id and a.limit > 60 where s.score >= 5 group by a.account_id",
        &[scores, accounts],
    )
    .unwrap();

    let predicates = plan.predicate_expr.unwrap().leaf_predicates();
    assert_eq!(predicates.len(), 2);
    assert_eq!(predicates[0].relation_id, "accounts");
    assert_eq!(predicates[0].predicate.column_id, "limit");
    assert_eq!(predicates[1].relation_id, "scores");
    assert_eq!(predicates[1].predicate.column_id, "score");
}

#[test]
fn two_input_join_sql_preserves_using_without_residual_predicate() {
    let scores = scores_catalog();
    let accounts = accounts_catalog_with_user_id_key();

    let plan = validate_supported_join_view_sql(
        "select a.user_id, sum(s.score) as sum, count(*) as count from scores s join accounts a using (user_id) group by a.user_id",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(plan.left_join_key_column_id, "user_id");
    assert_eq!(plan.right_join_key_column_id, "user_id");
    assert!(plan.predicate_expr.is_none());
}

#[test]
fn two_input_join_sql_rejects_on_without_exactly_one_key_equality() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let error = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on a.limit > 60 group by a.account_id",
        &[scores, accounts],
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn two_input_join_sql_deduplicates_repeated_key_equality() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id and s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(plan.left_join_key_column_id, "user_id");
    assert_eq!(plan.right_join_key_column_id, "account_id");
    assert!(plan.predicate_expr.is_none());
}

#[test]
fn two_input_join_sql_rejects_on_or_join_residuals() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let sql = "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id or a.limit > 60 group by a.account_id";
    let error = validate_supported_join_view_sql(sql, &[scores, accounts]).unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn two_input_join_sql_accepts_count_distinct_left_value() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(distinct s.score) as distinct_scores from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(
        plan.aggregate_outputs[0].function,
        LogicalPlanAggregateFunctionV1::Sum
    );
    assert_eq!(
        plan.aggregate_outputs[1].function,
        LogicalPlanAggregateFunctionV1::CountDistinct
    );
    assert_eq!(
        plan.aggregate_outputs[1].input_column_id.as_deref(),
        Some("score")
    );
    assert_eq!(
        plan.aggregate_outputs[1].output_column_id,
        "distinct_scores"
    );
}

#[test]
fn two_input_join_sql_binds_having_count_distinct_function_to_projected_output() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(distinct s.score) as distinct_scores from scores s join accounts a on s.user_id = a.account_id group by a.account_id having count(distinct s.score) > 1",
        &[scores, accounts],
    )
    .unwrap();

    let having = plan.having.unwrap();
    assert_eq!(having.output_column_id, "distinct_scores");
    assert_eq!(having.op, PredicateOp::Gt);
    assert_eq!(having.literal, json!(1));
}

#[test]
fn two_input_join_sql_accepts_filtered_count_distinct_function_having() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(distinct s.score) filter (where s.score > 0) as distinct_scores from scores s join accounts a on s.user_id = a.account_id group by a.account_id having count(distinct s.score) filter (where s.score > 0) > 1",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(plan.having.unwrap().output_column_id, "distinct_scores");
}

#[test]
fn two_input_join_sql_accepts_alias_having_on_filtered_count_distinct_output() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(distinct s.score) filter (where s.score > 0) as distinct_scores from scores s join accounts a on s.user_id = a.account_id group by a.account_id having distinct_scores > 1",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(plan.having.unwrap().output_column_id, "distinct_scores");
}

#[test]
fn two_input_join_sql_rejects_having_count_distinct_left_non_value() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let error = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(distinct s.score) as distinct_scores from scores s join accounts a on s.user_id = a.account_id group by a.account_id having count(distinct s.user_id) > 1",
        &[scores, accounts],
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn left_join_groups_preserved_payload_and_aggregates_nullable_right_values() {
    let mut scores = generic_adapter_catalog(scores_with_category_catalog());
    scores
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "category")
        .unwrap()
        .nullable = true;
    refresh_catalog_fingerprint(&mut scores);
    let mut accounts = generic_adapter_catalog(accounts_catalog());
    accounts
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "limit")
        .unwrap()
        .nullable = true;
    refresh_catalog_fingerprint(&mut accounts);
    let catalogs = [scores, accounts];
    let sql = "select s.category, sum(a.limit + 1) as total, count(*) as rows, count(a.limit) as matched from scores s left join accounts a on s.user_id = a.account_id where s.category = 'x' group by s.category";
    let plan = validate_supported_join_view_sql(sql, &catalogs).unwrap();
    assert_eq!(plan.left_join_key_column_id, "user_id");
    assert_eq!(plan.group_key_column_id, "category");
    assert_eq!(plan.sum_value_column_id, "category");
    assert_eq!(
        plan.aggregate_outputs[0].input_relation_side,
        Some(SupportedAggregateInputRelationSide::Right)
    );
    assert!(plan.aggregate_outputs[0].input_expression.is_some());
    let key_group = validate_supported_join_view_sql(
        "select s.user_id, sum(a.limit) as total from scores s left join accounts a on s.user_id = a.account_id group by s.user_id",
        &catalogs,
    )
    .unwrap();
    assert_eq!(key_group.sum_value_column_id, "user_id");
    assert!(validate_supported_join_view_sql(
        "select s.category, sum(s.score) as total from scores s left join accounts a on s.user_id = a.account_id group by s.category", &catalogs,
    ).is_err());
    assert!(validate_supported_join_view_sql(
        "select a.limit, count(*) as total from scores s left join accounts a on s.user_id = a.account_id group by a.limit", &catalogs,
    ).is_err());
}

#[test]
fn two_input_join_sql_accepts_nullable_left_value_count() {
    let mut scores = scores_catalog();
    let score = scores
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "score")
        .unwrap();
    score.nullable = true;
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&scores.relation_schema)
        .expect("nullable score catalog should fingerprint");
    scores.schema_fingerprint = schema_fingerprint.clone();
    scores.incremental_relation.schema_fingerprint = schema_fingerprint;
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(s.score) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(
        plan.aggregate_outputs[1].function,
        LogicalPlanAggregateFunctionV1::Count
    );
    assert_eq!(
        plan.aggregate_outputs[1].input_column_id.as_deref(),
        Some("score")
    );
}

#[test]
fn two_input_join_sql_binds_having_nullable_left_value_count_function_to_projected_output() {
    let mut scores = scores_catalog();
    let score = scores
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "score")
        .unwrap();
    score.nullable = true;
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&scores.relation_schema)
        .expect("nullable score catalog should fingerprint");
    scores.schema_fingerprint = schema_fingerprint.clone();
    scores.incremental_relation.schema_fingerprint = schema_fingerprint;
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(s.score) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id having count(s.score) > 1",
        &[scores, accounts],
    )
    .unwrap();

    let having = plan.having.unwrap();
    assert_eq!(having.output_column_id, "count");
    assert_eq!(having.op, PredicateOp::Gt);
    assert_eq!(having.literal, json!(1));
}

#[test]
fn two_input_join_sql_binds_having_right_count_functions_to_projected_outputs() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(a.limit) as limit_count, count(distinct a.limit) as distinct_limits from scores s join accounts a on s.user_id = a.account_id group by a.account_id having count(a.limit) > 1 and count(distinct a.limit) > 1",
        &[scores, accounts],
    )
    .unwrap();

    let having = plan.having_expr.unwrap();
    let predicates = having.leaf_predicates();
    assert!(predicates
        .iter()
        .any(|predicate| predicate.output_column_id == "limit_count"));
    assert!(predicates
        .iter()
        .any(|predicate| predicate.output_column_id == "distinct_limits"));
}

#[test]
fn two_input_join_sql_rejects_having_unprojected_right_count_distinct() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let error = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(distinct s.score) as distinct_scores from scores s join accounts a on s.user_id = a.account_id group by a.account_id having count(distinct a.limit) > 1",
        &[scores, accounts],
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn two_input_join_sql_rejects_right_side_and_mismatched_value_aggregates() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let sql = "select a.account_id, sum(s.score) as sum, count(*) as count, avg(s.user_id) as avg_user from scores s join accounts a on s.user_id = a.account_id group by a.account_id";
    let error = validate_supported_join_view_sql(sql, &[scores, accounts]).unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn two_input_join_sql_rejects_cross_side_aggregate_expression_input() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let error = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score + a.limit) as adjusted_sum from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(
        error.to_string().contains(
            "JOIN aggregate input expressions must reference exactly one joined relation side"
        ),
        "unexpected error: {error}"
    );
}

#[test]
fn two_input_join_sql_accepts_decimal_avg_as_float64_output() {
    let scores = scores_catalog();
    let accounts = accounts_decimal_limit_catalog();
    let output_schema = join_decimal_avg_output_schema();

    let plan = lower_supported_join_view_sql_to_logical_plan(
        "select a.account_id, sum(s.score) as sum, count(*) as count, avg(a.limit) as avg_limit from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: supported } = &plan.execution
    else {
        panic!("expected join runtime execution");
    };
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Avg
            && aggregate.input_column_id.as_deref() == Some("limit")
            && aggregate.input_relation_side == Some(SupportedAggregateInputRelationSide::Right)
            && aggregate.output_column_id == "avg_limit"
    }));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn two_input_join_sql_accepts_filtered_count_distinct_left_value() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) filter (where s.score > 5) as sum, count(distinct s.score) filter (where s.score > 0) as distinct_scores from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(
        plan.aggregate_outputs[1].function,
        LogicalPlanAggregateFunctionV1::CountDistinct
    );
    assert_eq!(plan.aggregate_filter_exprs.len(), 2);
    assert!(plan.aggregate_filter_exprs.contains_key("sum"));
    assert!(plan.aggregate_filter_exprs.contains_key("distinct_scores"));
}

#[test]
fn two_input_join_sql_binds_order_by_sum_function_to_projected_output() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(s.score) desc limit 2",
        &[scores, accounts],
    )
    .unwrap();

    let top_k = plan.top_k.unwrap();
    assert_eq!(top_k.order_output_column_id, "sum");
    assert!(top_k.descending);
    assert_eq!(top_k.limit, 2);
}

#[test]
fn two_input_join_sql_binds_order_by_left_computed_sum_function_to_projected_output() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score + 1) as adjusted_sum from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(s.score + 1) desc limit 1",
        &[scores, accounts],
    )
    .unwrap();

    let top_k = plan.top_k.unwrap();
    assert_eq!(top_k.order_output_column_id, "adjusted_sum");
    assert!(top_k.descending);
    assert_eq!(top_k.limit, 1);
}

#[test]
fn two_input_join_sql_binds_order_by_right_computed_sum_function_to_projected_output() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, sum(a.limit + 1) as adjusted_limit_sum from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(a.limit + 1) desc limit 1",
        &[scores, accounts],
    )
    .unwrap();

    let top_k = plan.top_k.unwrap();
    assert_eq!(top_k.order_output_column_id, "adjusted_limit_sum");
    assert!(top_k.descending);
    assert_eq!(top_k.limit, 1);
}

#[test]
fn two_input_join_sql_binds_order_by_count_star_function_to_projected_output() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by count(*) desc limit 1",
        &[scores, accounts],
    )
    .unwrap();

    let top_k = plan.top_k.unwrap();
    assert_eq!(top_k.order_output_column_id, "count");
    assert!(top_k.descending);
    assert_eq!(top_k.limit, 1);
}

#[test]
fn two_input_join_sql_binds_order_by_nullable_count_function_to_projected_output() {
    let mut scores = scores_catalog();
    let score = scores
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "score")
        .unwrap();
    score.nullable = true;
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&scores.relation_schema)
        .expect("nullable score catalog should fingerprint");
    scores.schema_fingerprint = schema_fingerprint.clone();
    scores.incremental_relation.schema_fingerprint = schema_fingerprint;
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(s.score) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by count(s.score) desc limit 1",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(
        plan.aggregate_outputs[1].input_column_id.as_deref(),
        Some("score")
    );
    assert_eq!(plan.top_k.unwrap().order_output_column_id, "count");
}

#[test]
fn two_input_join_sql_rejects_order_by_count_right_column_with_same_id_as_left_value() {
    let mut scores = scores_catalog();
    let score = scores
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "score")
        .unwrap();
    score.nullable = true;
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&scores.relation_schema)
        .expect("nullable score catalog should fingerprint");
    scores.schema_fingerprint = schema_fingerprint.clone();
    scores.incremental_relation.schema_fingerprint = schema_fingerprint;

    let mut accounts = accounts_catalog();
    accounts.relation_schema.columns.push(RelationColumnV1 {
        column_id: "score".to_string(),
        name: "score".to_string(),
        logical_type: VelorixLogicalTypeV1::Int64,
        physical_arrow_type: ArrowPhysicalTypeV1::Int64,
        nullable: true,
        ordinal: 4,
        semantic_role: RelationSemanticRoleV1::Value,
    });
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&accounts.relation_schema)
        .expect("accounts score catalog should fingerprint");
    accounts.schema_fingerprint = schema_fingerprint.clone();
    accounts.incremental_relation.schema_fingerprint = schema_fingerprint;

    let error = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(s.score) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by count(a.score) desc limit 1",
        &[scores.clone(), accounts.clone()],
    )
    .unwrap_err();
    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));

    let error = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(a.score) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by count(s.score) desc limit 1",
        &[scores.clone(), accounts.clone()],
    )
    .unwrap_err();
    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(s.score) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by count(s.score) desc limit 1",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(plan.top_k.unwrap().order_output_column_id, "count");
}

#[test]
fn two_input_join_sql_binds_matching_filtered_order_by_sum_function() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) filter (where s.score > 0) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(s.score) filter (where s.score > 0) desc limit 2",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(plan.top_k.unwrap().order_output_column_id, "sum");
}

#[test]
fn two_input_join_sql_rejects_non_matching_filtered_order_by_sum_function() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let error = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) filter (where s.score > 0) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(s.score) filter (where s.score > 5) desc limit 2",
        &[scores, accounts],
    )
    .unwrap_err();

    assert!(error.to_string().contains(
        "materialized top-k ORDER BY aggregate function must reference one projected aggregate output"
    ));
}

#[test]
fn two_input_join_sql_binds_matching_filtered_order_by_count_function() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) filter (where s.score > 0) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by count(*) filter (where s.score > 0) desc limit 1",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(plan.top_k.unwrap().order_output_column_id, "count");
}

#[test]
fn two_input_join_sql_binds_matching_filtered_non_sum_order_by_functions() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    for (sql, output_column_id) in [
        (
            "select a.account_id, min(s.score) filter (where s.score > 0) as min_score from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by min(s.score) filter (where s.score > 0) asc limit 1",
            "min_score",
        ),
        (
            "select a.account_id, max(s.score) filter (where s.score > 0) as max_score from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by max(s.score) filter (where s.score > 0) desc limit 1",
            "max_score",
        ),
        (
            "select a.account_id, avg(s.score) filter (where s.score > 0) as avg_score from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by avg(s.score) filter (where s.score > 0) desc limit 1",
            "avg_score",
        ),
        (
            "select a.account_id, count(distinct s.score) filter (where s.score > 0) as distinct_scores from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by count(distinct s.score) filter (where s.score > 0) desc limit 1",
            "distinct_scores",
        ),
    ] {
        let plan =
            validate_supported_join_view_sql(sql, &[scores.clone(), accounts.clone()]).unwrap();

        assert_eq!(
            plan.top_k
                .as_ref()
                .map(|top_k| top_k.order_output_column_id.as_str()),
            Some(output_column_id),
            "SQL should bind filtered JOIN ORDER BY function to projected output: {sql}"
        );
    }
}

#[test]
fn two_input_join_sql_rejects_non_matching_filtered_order_by_count_function() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let error = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) filter (where s.score > 0) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by count(*) filter (where s.score > 5) desc limit 1",
        &[scores, accounts],
    )
    .unwrap_err();

    assert!(error.to_string().contains(
        "materialized top-k ORDER BY aggregate function must reference one projected aggregate output"
    ));
}

#[test]
fn two_input_join_sql_accepts_alias_order_by_filtered_sum_output() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) filter (where s.score > 0) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum desc limit 1",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(plan.top_k.unwrap().order_output_column_id, "sum");
}

#[test]
fn two_input_join_sql_rejects_order_by_computed_sum_function_wrong_input() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    for sql in [
        "select a.account_id, sum(s.score + 1) as adjusted_sum from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(s.score + a.limit) desc limit 1",
        "select a.account_id, sum(s.score + 1) as adjusted_sum from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(s.score + 2) desc limit 1",
        "select a.account_id, sum(s.score + 1) as adjusted_sum, sum(s.score + 1) as duplicate_adjusted_sum from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(s.score + 1) desc limit 1",
    ] {
        let error = validate_supported_join_view_sql(sql, &[scores.clone(), accounts.clone()])
            .unwrap_err();

        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    }
}

#[test]
fn two_input_join_sql_rejects_filtered_order_by_computed_sum_function() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    for sql in [
        "select a.account_id, sum(s.score + 1) filter (where s.score > 0) as adjusted_sum from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(s.score + 1) desc limit 1",
        "select a.account_id, sum(s.score + 1) as adjusted_sum from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(s.score + 1) filter (where s.score > 0) desc limit 1",
    ] {
        let error = validate_supported_join_view_sql(sql, &[scores.clone(), accounts.clone()])
            .unwrap_err();

        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    }
}

#[test]
fn two_input_join_sql_rejects_order_by_sum_function_wrong_input() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    for sql in [
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(a.limit) desc limit 2",
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(s.user_id) desc limit 2",
    ] {
        let error = validate_supported_join_view_sql(sql, &[scores.clone(), accounts.clone()])
            .unwrap_err();

        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    }
}

#[test]
fn two_input_join_sql_rejects_order_by_sum_function_distinct_or_expression_input() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();

    for sql in [
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(distinct s.score) desc limit 2",
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by sum(abs(s.score)) desc limit 2",
    ] {
        let error = validate_supported_join_view_sql(sql, &[scores.clone(), accounts.clone()])
            .unwrap_err();

        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    }
}

#[test]
fn two_input_join_sql_binds_order_by_right_count_functions_to_projected_outputs() {
    let accounts = accounts_catalog();
    let scores = scores_catalog();

    for (sql, output_column_id) in [
        (
            "select a.account_id, sum(s.score) as sum, count(a.limit) as limit_count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by count(a.limit) desc limit 1",
            "limit_count",
        ),
        (
            "select a.account_id, sum(s.score) as sum, count(distinct a.limit) as distinct_limits from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by count(distinct a.limit) desc limit 1",
            "distinct_limits",
        ),
    ] {
        let plan =
            validate_supported_join_view_sql(sql, &[scores.clone(), accounts.clone()]).unwrap();

        assert_eq!(
            plan.top_k
                .as_ref()
                .map(|top_k| top_k.order_output_column_id.as_str()),
            Some(output_column_id)
        );
    }
}

#[test]
fn two_input_join_sql_binds_order_by_count_literal_to_projected_count_output() {
    let accounts = accounts_catalog();
    let scores = scores_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by count(1) desc limit 1",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(plan.top_k.unwrap().order_output_column_id, "count");
}

#[test]
fn two_input_join_sql_binds_order_by_count_distinct_left_value_function_to_projected_output() {
    let accounts = accounts_catalog();
    let scores = scores_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(distinct s.score) as distinct_scores from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by count(distinct s.score) desc limit 1",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(
        plan.top_k
            .as_ref()
            .map(|top_k| top_k.order_output_column_id.as_str()),
        Some("distinct_scores")
    );
}

#[test]
fn two_input_join_sql_binds_order_by_non_null_count_function_to_projected_output() {
    let accounts = accounts_catalog();
    let scores = scores_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(s.score) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id order by count(s.score) desc limit 1",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(
        plan.top_k
            .as_ref()
            .map(|top_k| top_k.order_output_column_id.as_str()),
        Some("count")
    );
}

#[test]
fn two_input_join_sum_count_uses_sql_sum_column_without_value_semantic_role() {
    let mut scores = scores_catalog();
    scores.relation_schema.columns[1].semantic_role = RelationSemanticRoleV1::Metadata;
    scores.schema_fingerprint =
        SchemaFingerprintV1::for_relation_schema(&scores.relation_schema).unwrap();
    scores.incremental_relation.schema_fingerprint = scores.schema_fingerprint.clone();
    let accounts = accounts_catalog();

    let plan = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[scores, accounts],
    )
    .unwrap();

    assert_eq!(plan.sum_value_column_id, "score");
}

#[test]
fn two_input_pk_join_sum_count_fixture_sql_rejects_mismatched_join_key_types() {
    let orders = scores_catalog();
    let mut accounts = accounts_catalog();
    accounts.relation_schema.columns[0].logical_type = VelorixLogicalTypeV1::Int64;
    accounts.relation_schema.columns[0].physical_arrow_type = ArrowPhysicalTypeV1::Int64;
    accounts.schema_fingerprint =
        SchemaFingerprintV1::for_relation_schema(&accounts.relation_schema).unwrap();
    accounts.incremental_relation.schema_fingerprint = accounts.schema_fingerprint.clone();

    let error = validate_supported_join_view_sql(
        "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id group by a.account_id",
        &[orders, accounts],
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(error
        .to_string()
        .contains("JOIN ON primary key columns must have identical physical Arrow types"));
}

#[test]
fn single_key_sum_count_fixture_sql_rejects_filter_on_non_runtime_visible_column() {
    let mut catalog = scores_catalog();
    catalog.relation_schema.columns.push(RelationColumnV1 {
        column_id: "status".to_string(),
        name: "status".to_string(),
        logical_type: VelorixLogicalTypeV1::Utf8,
        physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
        nullable: false,
        ordinal: 3,
        semantic_role: RelationSemanticRoleV1::Metadata,
    });
    catalog.schema_fingerprint =
        SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
    catalog.incremental_relation.schema_fingerprint = catalog.schema_fingerprint.clone();

    let error = validate_supported_view_sql(
        "select user_id, sum(score) as sum, count(*) as count from scores where status = 'paid' group by user_id",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(error
        .to_string()
        .contains("WHERE column must be the primary key or value column"));
}

#[test]
fn single_key_sum_count_fixture_sql_rejects_filter_on_weight_column() {
    let catalog = scores_catalog();

    let error = validate_supported_view_sql(
        "select user_id, sum(score) as sum, count(*) as count from scores where delta = 1 group by user_id",
        &catalog,
    )
    .unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
}

#[test]
fn single_key_sum_count_fixture_sql_accepts_relation_alias_qualified_columns() {
    let catalog = scores_catalog();

    let plan = validate_supported_view_sql(
        "select s.user_id as user, sum(s.score) as sum, count(1) as count from scores as s where s.score > 0 group by s.user_id having sum(s.score) > 0 and count(1) > 0",
        &catalog,
    )
    .unwrap();

    assert_eq!(plan.input_relation_id, "scores");
    assert_eq!(plan.group_key_column_id, "user_id");
    assert_eq!(plan.output_key_column_id, "user");
    assert_eq!(plan.sum_value_column_id, "score");
    assert_eq!(
        plan.predicate_expr
            .as_ref()
            .expect("qualified WHERE should be admitted")
            .leaf_predicates()
            .len(),
        1
    );
    assert_eq!(
        plan.having_expr
            .as_ref()
            .expect("qualified HAVING aggregate should be admitted")
            .leaf_predicates()
            .len(),
        2
    );
}

#[test]
fn single_key_aggregate_sql_accepts_trailing_order_by_without_changing_materialization() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id order by user_id",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::SingleKeySumCount { .. }
    ));
}

#[test]
fn single_key_aggregate_sql_accepts_explicit_identity_projection_cte() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "with base as (select user_id, score from scores) select user_id, sum(score) as sum, count(*) as count from base group by user_id",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::SingleKeySumCount { .. }
    ));
}

#[test]
fn single_key_aggregate_sql_accepts_partial_projection_cte() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "with base as (select user_id, score from scores) select user_id, sum(score) as sum, count(*) as count from base group by user_id",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::SingleKeySumCount { .. }
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_partial_projection_derived_source() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from (select user_id, score from scores where score > 0) base group by user_id",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    assert!(matches!(
        plan.execution,
        VelorixLogicalViewExecutionV1::SingleKeySumCount { .. }
    ));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn single_key_aggregate_sql_accepts_source_projection_aliases() {
    let catalog = scores_catalog();
    let mut output_schema = scores_output_schema();
    output_schema.columns[0].name = "customer".to_string();
    output_schema.primary_key = vec!["customer".to_string()];

    let cases = [
        "with base as (select user_id as customer, score as points from scores) select customer, sum(points) as sum, count(*) as count from base group by customer",
        "select customer, sum(points) as sum, count(*) as count from (select user_id as customer, score as points from scores where score > 0) base group by customer",
    ];

    for sql in cases {
        let plan = lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &output_schema,
        )
        .unwrap();

        let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
        else {
            panic!("expected single-key runtime execution for SQL `{sql}`");
        };
        assert_eq!(supported.group_key_column_id, "user_id");
        assert_eq!(supported.output_key_column_id, "customer");
        assert_eq!(supported.sum_value_column_id, "score");
        assert!(supported.aggregate_outputs.iter().any(|aggregate| {
            aggregate.function == LogicalPlanAggregateFunctionV1::Sum
                && aggregate.input_column_id.as_deref() == Some("score")
                && aggregate.output_column_id == "sum"
        }));
        validate_logical_view_plan(&plan).unwrap();
    }
}

#[test]
fn single_key_aggregate_sql_rejects_source_projection_missing_required_columns() {
    let catalog = scores_catalog();

    let cases = [
        (
            "with base as (select score from scores) select user_id, sum(score) as sum, count(*) as count from base group by user_id",
            "aggregate source projection must include the group key column",
        ),
        (
            "with base as (select user_id from scores) select user_id, sum(score) as sum, count(*) as count from base group by user_id",
            "aggregate source projection must include aggregate input columns",
        ),
        (
            "select user_id, sum(score) as sum, count(*) as count from (select user_id from scores) base group by user_id",
            "aggregate source projection must include aggregate input columns",
        ),
    ];

    for (sql, expected_reason) in cases {
        let error = validate_supported_view_sql(sql, &catalog).unwrap_err();

        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
        assert!(
            error.to_string().contains(expected_reason),
            "expected `{expected_reason}` in `{error}` for SQL: {sql}"
        );
    }
}

#[test]
fn single_key_aggregate_sql_rejects_source_projection_alias_edges() {
    let catalog = scores_catalog();

    let cases = [
        (
            "with base as (select user_id as customer, score + 1 as points from scores) select customer, sum(points) as sum, count(*) as count from base group by customer",
            "source projection aliases must map directly to registered columns",
        ),
        (
            "with base as (select user_id as customer, score as customer from scores) select customer, sum(score) as sum, count(*) as count from base group by customer",
            "source projection output names must be unique",
        ),
        (
            "with base as (select user_id as score, score from scores) select score, sum(score) as sum, count(*) as count from base group by score",
            "source projection aliases must not shadow another registered column",
        ),
        (
            "with base as (select user_id as customer from scores) select customer, sum(score) as sum, count(*) as count from base group by customer",
            "aggregate source projection must include aggregate input columns",
        ),
    ];

    for (sql, expected_reason) in cases {
        let error = validate_supported_view_sql(sql, &catalog).unwrap_err();

        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
        assert!(
            error.to_string().contains(expected_reason),
            "expected `{expected_reason}` in `{error}` for SQL: {sql}"
        );
    }
}

#[test]
fn single_key_aggregate_sql_rejects_non_direct_source_projection_columns() {
    let catalog = scores_catalog();

    let cases = [
        "with base as (select user_id as id, score from scores) select user_id, sum(score) as sum, count(*) as count from base group by user_id",
        "with base as (select user_id, score + 1 from scores) select user_id, sum(score) as sum, count(*) as count from base group by user_id",
        "with base as (select user_id, score, score from scores) select user_id, sum(score) as sum, count(*) as count from base group by user_id",
    ];

    for sql in cases {
        let error = validate_supported_view_sql(sql, &catalog).unwrap_err();

        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { .. }),
            "expected unsupported admission for SQL `{sql}`, got `{error}`"
        );
    }
}

#[test]
fn single_key_aggregate_sql_accepts_group_by_projected_key_alias() {
    let catalog = scores_catalog();
    let mut output_schema = scores_output_schema();
    output_schema.columns[0].name = "customer".to_string();
    output_schema.primary_key = vec!["customer".to_string()];

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id as customer, sum(score) as sum, count(*) as count from scores group by customer",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key aggregate execution");
    };
    assert_eq!(supported.group_key_column_id, "user_id");
    assert_eq!(supported.output_key_column_id, "customer");
}

#[test]
fn single_key_aggregate_sql_accepts_group_by_first_projection_ordinal() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(*) as count from scores group by 1",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key aggregate execution");
    };
    assert_eq!(supported.group_key_column_id, "user_id");
    assert_eq!(supported.output_key_column_id, "user_id");
}

#[test]
fn single_key_aggregate_sql_accepts_mixed_nullable_column_count() {
    let mut catalog = scores_catalog();
    let score = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "score")
        .unwrap();
    score.nullable = true;
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("nullable score catalog should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;
    let output_schema = scores_output_schema();

    let plan = lower_supported_view_sql_to_logical_plan(
        "select user_id, sum(score) as sum, count(score) as count from scores group by user_id",
        &catalog,
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(supported.aggregate_outputs.len(), 2);
    assert!(supported.aggregate_outputs.iter().any(|aggregate| {
        aggregate.function == LogicalPlanAggregateFunctionV1::Count
            && aggregate.input_column_id.as_deref() == Some("score")
    }));
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn unsupported_single_input_sql_families_fail_closed_without_logical_plan_fallback() {
    let catalog = scores_catalog();
    let output_schema = scores_output_schema();
    let cases = [
        "select user_id, row_number() over (partition by user_id order by score) as sum, count(*) as count from scores group by user_id",
        "select user_id, sum(score) over (partition by user_id) as sum, count(*) as count from scores group by user_id",
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id order by sum desc, count asc limit 1",
        "select user_id, sum(score) as sum, count(*) as count from scores group by all with rollup",
        "select user_id, sum(score) as sum, count(*) as count from scores group by rollup(user_id)",
        "select user_id, sum(score) as sum, count(*) as count from scores group by cube(user_id)",
        "select user_id, sum(score) as sum, count(*) as count from scores group by grouping sets ((user_id))",
    ];

    for sql in cases {
        let error = lower_supported_sql_to_logical_plan(
            sql,
            std::slice::from_ref(&catalog),
            &output_schema,
        )
        .unwrap_err();

        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { .. }),
            "expected fail-closed unsupported admission for SQL `{sql}`, got `{error}`"
        );
    }
}

#[test]
fn unsupported_join_sql_families_fail_closed_without_logical_plan_fallback() {
    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let output_schema = join_output_schema();
    let catalogs = [scores, accounts];
    let cases = [
        (
            "select a.account_id, sum(s.score) as sum, count(*) as count from scores s full join accounts a on s.user_id = a.account_id group by a.account_id",
            "FULL JOIN first projection must be COALESCE(left_key, right_key)",
        ),
        (
            "select a.account_id, sum(s.score) as sum, count(*) as count from scores s cross join accounts a group by a.account_id",
            "only INNER or narrow LEFT/RIGHT JOIN",
        ),
        (
            "select user_id, sum(score) as sum, count(*) as count from scores natural join accounts group by user_id",
            "JOIN must use one ON equality predicate or USING column",
        ),
        (
            "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id <> a.account_id group by a.account_id",
            "JOIN ON must contain exactly one key equality",
        ),
    ];

    for (sql, expected_reason) in cases {
        let error =
            lower_supported_sql_to_logical_plan(sql, &catalogs, &output_schema).unwrap_err();

        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
        assert!(
            error.to_string().contains(expected_reason),
            "expected `{expected_reason}` in `{error}` for SQL: {sql}"
        );
    }

    let scores = scores_catalog();
    let accounts = accounts_catalog();
    let item_status = item_status_catalog();
    let catalogs = [scores, accounts, item_status];
    let sql = "select a.account_id, sum(s.score) as sum, count(*) as count from scores s join accounts a on s.user_id = a.account_id join item_status d on d.key = a.account_id group by a.account_id";
    let error = lower_supported_sql_to_logical_plan(sql, &catalogs, &output_schema).unwrap_err();

    assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    assert!(
        error
            .to_string()
            .contains("three-input JOIN requires a composite primary key on every input"),
        "expected unsupported three-table join to fail closed in bounded admission for SQL `{sql}`, got `{error}`"
    );
}

#[test]
fn recursive_base_predicates_normalize_literal_left_comparisons() {
    let catalog = generic_adapter_catalog(scores_catalog());
    for (operator, literal_left_operator) in [
        ("<", ">"),
        ("<=", ">="),
        ("=", "="),
        ("<>", "<>"),
        (">", "<"),
        (">=", "<="),
    ] {
        let canonical = format!(
            "with recursive reach as (select user_id, score from scores e where e.score {operator} 5 union distinct select r.user_id, e.score from reach r join scores e on r.user_id = e.user_id where e.score {operator} 5) select user_id, score from reach"
        );
        let literal_left = format!(
            "with recursive reach as (select user_id, score from scores e where 5 {literal_left_operator} e.score union distinct select r.user_id, e.score from reach r join scores e on r.user_id = e.user_id where 5 {literal_left_operator} e.score) select user_id, score from reach"
        );
        let canonical_plan = validate_supported_recursive_cte_sql(&canonical, &catalog).unwrap();
        let literal_left_plan =
            validate_supported_recursive_cte_sql(&literal_left, &catalog).unwrap();
        assert_eq!(
            canonical_plan, literal_left_plan,
            "literal-left normalization mismatch for `{operator}`"
        );
    }
}

#[test]
fn scalar_aggregate_subquery_accepts_plain_aggregate_matrix() {
    let catalogs = [scores_catalog(), accounts_catalog()];
    for (aggregate, expected) in [
        ("count(*)", LogicalPlanAggregateFunctionV1::Count),
        ("count(a.limit)", LogicalPlanAggregateFunctionV1::Count),
        ("count(all a.limit)", LogicalPlanAggregateFunctionV1::Count),
        ("sum(a.limit)", LogicalPlanAggregateFunctionV1::Sum),
        ("sum(all a.limit)", LogicalPlanAggregateFunctionV1::Sum),
        ("min(a.limit)", LogicalPlanAggregateFunctionV1::Min),
        ("max(a.limit)", LogicalPlanAggregateFunctionV1::Max),
        ("avg(a.limit)", LogicalPlanAggregateFunctionV1::Avg),
    ] {
        let sql = format!(
            "select s.user_id, s.score from scores s where s.score > (select {aggregate} from accounts a)"
        );
        let plan = validate_supported_scalar_aggregate_filter_sql(&sql, &catalogs).unwrap();
        assert_eq!(plan.scalar_aggregate.function, expected, "SQL: {sql}");
    }
}

#[test]
fn scalar_aggregate_subquery_rejects_decimal_extrema_until_runtime_supports_them() {
    let catalogs = [scores_catalog(), accounts_decimal_limit_catalog()];
    let count_sql =
        "select s.user_id, s.score from scores s where s.score > (select count(a.limit) from accounts a)";
    let count_plan = validate_supported_scalar_aggregate_filter_sql(count_sql, &catalogs).unwrap();
    assert_eq!(
        count_plan.scalar_aggregate.function,
        LogicalPlanAggregateFunctionV1::Count
    );
    for aggregate in [
        "sum(a.limit)",
        "avg(a.limit)",
        "min(a.limit)",
        "max(a.limit)",
    ] {
        let sql = format!(
            "select s.user_id, s.score from scores s where s.score > (select {aggregate} from accounts a)"
        );
        let error = validate_supported_scalar_aggregate_filter_sql(&sql, &catalogs).unwrap_err();
        assert!(
            error.to_string().contains("Decimal128") && error.to_string().contains("runtime"),
            "expected Decimal128 runtime-boundary rejection for `{sql}`, got `{error}`"
        );
    }
}

#[test]
fn scalar_aggregate_logical_plan_uses_actual_key_and_projection_columns() {
    let catalogs = [scores_catalog(), accounts_catalog()];
    let key_only_sql =
        "select s.user_id from scores s where s.score > (select sum(a.limit) from accounts a)";
    let key_only_plan = lower_supported_scalar_aggregate_filter_sql_to_logical_plan(
        key_only_sql,
        &catalogs,
        &scores_key_only_output_schema(),
    )
    .unwrap();
    let renamed_sql = "select s.user_id, s.score as adjusted_score from scores s where s.score > (select sum(a.limit) from accounts a)";
    let renamed_plan = lower_supported_scalar_aggregate_filter_sql_to_logical_plan(
        renamed_sql,
        &catalogs,
        &scores_adjusted_projection_output_schema(),
    )
    .unwrap();
    let key_project = key_only_plan
        .nodes
        .iter()
        .find(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Project { .. }))
        .unwrap();
    let VelorixLogicalViewPlanNodeV1::Project {
        columns: key_columns,
        computed_columns: key_computed,
        ..
    } = key_project
    else {
        unreachable!();
    };
    assert_eq!(key_columns.len(), 1);
    assert!(key_computed.is_empty());
    let renamed_project = renamed_plan
        .nodes
        .iter()
        .find(|node| matches!(node, VelorixLogicalViewPlanNodeV1::Project { .. }))
        .unwrap();
    let VelorixLogicalViewPlanNodeV1::Project {
        columns: renamed_columns,
        computed_columns: renamed_computed,
        ..
    } = renamed_project
    else {
        unreachable!();
    };
    assert_eq!(
        renamed_columns
            .iter()
            .map(|column| column.column_id.as_str())
            .collect::<Vec<_>>(),
        ["user_id", "score"]
    );
    assert!(renamed_computed.is_empty());
}

#[test]
fn scalar_aggregate_subquery_rejects_function_modifiers_and_argument_metadata() {
    let catalogs = [scores_catalog(), accounts_catalog()];
    for aggregate in [
        "count(distinct a.limit)",
        "sum(a.limit) filter (where a.limit > 0)",
        "sum(a.limit order by a.limit)",
        "sum(a.limit) over ()",
    ] {
        let sql = format!(
            "select s.user_id, s.score from scores s where s.score > (select {aggregate} from accounts a)"
        );
        let error = validate_supported_scalar_aggregate_filter_sql(&sql, &catalogs).unwrap_err();
        assert!(
            error.to_string().contains("modifier"),
            "expected modifier rejection for `{sql}`, got `{error}`"
        );
    }
}

#[test]
fn scalar_aggregate_subquery_rejects_typed_string_projection_until_runtime_supports_it() {
    let catalogs = [scores_catalog(), accounts_catalog()];
    let sql = "select s.user_id, lower(s.user_id) as normalized_user from scores s where s.score > (select sum(a.limit) from accounts a)";
    let error = validate_supported_scalar_aggregate_filter_sql(sql, &catalogs).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("typed/string projections are not supported"),
        "expected typed projection rejection, got {error}"
    );
}

#[test]
fn interval_join_accepts_equivalent_operand_and_conjunct_permutations() {
    let catalogs = vec![
        interval_catalog("left_intervals"),
        interval_catalog("right_intervals"),
    ];
    let canonical = "select l.id, l.window_start from left_intervals l join right_intervals r on l.window_start < r.window_end and l.window_end > r.window_start";
    let rewritten = "select l.id, l.window_start from left_intervals l join right_intervals r on r.window_start < l.window_end and r.window_end > l.window_start";

    let canonical_plan = validate_supported_interval_join_sql(canonical, &catalogs).unwrap();
    let rewritten_plan = validate_supported_interval_join_sql(rewritten, &catalogs).unwrap();
    assert_eq!(canonical_plan, rewritten_plan);

    let mut suffixed_catalogs = catalogs.clone();
    for catalog in &mut suffixed_catalogs {
        catalog.relation_schema.columns[1].column_id = "window_start_time".to_string();
        catalog.relation_schema.columns[1].name = "window_start_time".to_string();
        catalog.relation_schema.columns[2].column_id = "window_end_time".to_string();
        catalog.relation_schema.columns[2].name = "window_end_time".to_string();
        refresh_catalog_fingerprint(catalog);
    }
    let suffixed = "select l.id, l.window_start_time from left_intervals l join right_intervals r on l.window_start_time < r.window_end_time and l.window_end_time > r.window_start_time";
    let suffixed_plan = validate_supported_interval_join_sql(suffixed, &suffixed_catalogs).unwrap();
    assert_eq!(suffixed_plan.left_start_column_id, "window_start_time");
    assert_eq!(suffixed_plan.left_end_column_id, "window_end_time");
}

#[test]
fn interval_join_rejects_reversed_non_overlap_predicates() {
    let catalogs = vec![
        interval_catalog("left_intervals"),
        interval_catalog("right_intervals"),
    ];
    for sql in [
        "select l.id, l.window_start from left_intervals l join right_intervals r on l.window_end < r.window_start and r.window_end < l.window_start",
        "select l.id, l.window_start from left_intervals l join right_intervals r on l.window_start > r.window_end and r.window_start > l.window_end",
    ] {
        let error = validate_supported_interval_join_sql(sql, &catalogs).unwrap_err();
        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    }
}

#[test]
fn interval_join_rejects_where_order_by_and_extra_conditions() {
    let catalogs = vec![
        interval_catalog("left_intervals"),
        interval_catalog("right_intervals"),
    ];
    for sql in [
        "select l.id, l.window_start from left_intervals l join right_intervals r on l.window_start < r.window_end and l.window_end > r.window_start where l.window_start >= 0",
        "select l.id, l.window_start from left_intervals l join right_intervals r on l.window_start < r.window_end and l.window_end > r.window_start order by l.id",
        "select l.id, l.window_start from left_intervals l join right_intervals r on l.window_start < r.window_end and l.window_end > r.window_start and l.id = r.id",
        "select l.id, l.window_start from left_intervals l join right_intervals r on l.window_start < r.window_end and l.window_end > r.window_start and l.window_start < r.window_end",
        "select l.id, l.window_start from left_intervals l join right_intervals l on l.window_start < l.window_end and l.window_end > l.window_start",
        "select l.id, l.window_start from left_intervals l join right_intervals r on l.window_start < r.window_start and l.window_end > r.window_end",
        "select l.id, l.window_start from left_intervals l join right_intervals r on l.window_start <= r.window_end and l.window_end > r.window_start",
        "select l.id, l.window_start from left_intervals l join right_intervals r on l.window_start < r.window_end or l.window_end > r.window_start",
    ] {
        let error = validate_supported_interval_join_sql(sql, &catalogs).unwrap_err();
        assert!(matches!(error, ViewPlanError::UnsupportedShape { .. }));
    }
}

#[test]
fn interval_join_checks_weights_against_their_own_relation() {
    let mut left = interval_catalog("left_intervals");
    left.relation_schema.columns[1].column_id = "left_start".to_string();
    left.relation_schema.columns[1].name = "left_start".to_string();
    left.relation_schema.columns[2].column_id = "left_end".to_string();
    left.relation_schema.columns[2].name = "left_end".to_string();
    refresh_catalog_fingerprint(&mut left);

    let mut right = interval_catalog("right_intervals");
    right.relation_schema.columns[1].column_id = "right_start".to_string();
    right.relation_schema.columns[1].name = "right_start".to_string();
    right.relation_schema.columns[2].column_id = "right_end".to_string();
    right.relation_schema.columns[2].name = "right_end".to_string();
    right.relation_schema.columns[3].column_id = "left_start".to_string();
    right.relation_schema.columns[3].name = "left_start".to_string();
    right.relation_schema.weight_column_id = "left_start".to_string();
    refresh_catalog_fingerprint(&mut right);

    let sql = "select l.id, l.left_start from left_intervals l join right_intervals r on l.left_start < r.right_end and l.left_end > r.right_start";
    let plan = validate_supported_interval_join_sql(sql, &[left, right]).unwrap();
    assert_eq!(plan.left_start_column_id, "left_start");
    assert_eq!(plan.right_end_column_id, "right_end");
}

fn scores_catalog() -> VelorixRelationCatalogV1 {
    let relation_schema = VelorixRelationSchemaV1 {
        relation_id: "scores".to_string(),
        relation_name: "scores".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        columns: vec![
            RelationColumnV1 {
                column_id: "user_id".to_string(),
                name: "user_id".to_string(),
                logical_type: VelorixLogicalTypeV1::Utf8,
                physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                nullable: false,
                ordinal: 0,
                semantic_role: RelationSemanticRoleV1::PrimaryKey,
            },
            RelationColumnV1 {
                column_id: "score".to_string(),
                name: "score".to_string(),
                logical_type: VelorixLogicalTypeV1::Int64,
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: false,
                ordinal: 1,
                semantic_role: RelationSemanticRoleV1::Value,
            },
            RelationColumnV1 {
                column_id: "delta".to_string(),
                name: "delta".to_string(),
                logical_type: VelorixLogicalTypeV1::Int64,
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: false,
                ordinal: 2,
                semantic_role: RelationSemanticRoleV1::Weight,
            },
        ],
        primary_key_column_ids: vec!["user_id".to_string()],
        weight_column_id: "delta".to_string(),
        allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
        event_time_column_id: None,
    };
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&relation_schema).unwrap();

    VelorixRelationCatalogV1 {
        relation_source: VelorixRelationSourceV1::SourceRelation,
        schema_version: RELATION_SCHEMA_VERSION_V1,
        relation_schema,
        schema_fingerprint: schema_fingerprint.clone(),
        datafusion_registration: DataFusionRegistrationV1 {
            name: "scores".to_string(),
            mode: DataFusionRegistrationModeV1::Table,
        },
        incremental_relation: IncrementalRelationBindingV1 {
            relation_id: "scores".to_string(),
            schema_fingerprint,
        },
        incremental_adapter: IncrementalAdapterBindingV1 {
            adapter_id: CATALOG_SINGLE_KEY_SUM_COUNT_INCREMENTAL_ADAPTER_ID.to_string(),
        },
    }
}

#[test]
fn typed_numeric_column_projection_preserves_physical_types() {
    use velorix_core::view_plan::{validate_supported_typed_map_sql, RuntimeScalarTypeV1};
    for (logical, physical, scalar, sql_type) in [
        (
            VelorixLogicalTypeV1::Int8,
            ArrowPhysicalTypeV1::Int8,
            RuntimeScalarTypeV1::Int8,
            SqlDataType::Int8,
        ),
        (
            VelorixLogicalTypeV1::Int16,
            ArrowPhysicalTypeV1::Int16,
            RuntimeScalarTypeV1::Int16,
            SqlDataType::Int16,
        ),
        (
            VelorixLogicalTypeV1::Int32,
            ArrowPhysicalTypeV1::Int32,
            RuntimeScalarTypeV1::Int32,
            SqlDataType::Int32,
        ),
        (
            VelorixLogicalTypeV1::UInt8,
            ArrowPhysicalTypeV1::UInt8,
            RuntimeScalarTypeV1::UInt8,
            SqlDataType::UInt8,
        ),
        (
            VelorixLogicalTypeV1::UInt16,
            ArrowPhysicalTypeV1::UInt16,
            RuntimeScalarTypeV1::UInt16,
            SqlDataType::UInt16,
        ),
        (
            VelorixLogicalTypeV1::UInt32,
            ArrowPhysicalTypeV1::UInt32,
            RuntimeScalarTypeV1::UInt32,
            SqlDataType::UInt32,
        ),
        (
            VelorixLogicalTypeV1::UInt64,
            ArrowPhysicalTypeV1::UInt64,
            RuntimeScalarTypeV1::UInt64,
            SqlDataType::UInt64,
        ),
        (
            VelorixLogicalTypeV1::Float32,
            ArrowPhysicalTypeV1::Float32,
            RuntimeScalarTypeV1::Float32,
            SqlDataType::Float32,
        ),
    ] {
        let mut catalog = scores_catalog();
        let column = &mut catalog.relation_schema.columns[1];
        column.logical_type = logical;
        column.physical_arrow_type = physical;
        column.nullable = true;
        column.column_id = "internal_score".into();
        refresh_catalog_fingerprint(&mut catalog);
        let plan = validate_supported_typed_map_sql("SELECT score AS renamed, score IS NULL AS missing, COALESCE(score, score) AS same FROM scores", &catalog).unwrap();
        assert_eq!(plan.projection[0].root.result_type, scalar);
        assert_eq!(plan.output_columns[0].data_type, sql_type);
        assert!(plan.output_columns[0].nullable);
        assert_eq!(plan.projection[2].root.result_type, scalar);
        let projected =
            validate_supported_typed_map_sql("SELECT score AS projected FROM scores", &catalog)
                .expect("matching catalog metadata must admit a direct narrow-type projection");
        assert_eq!(projected.input_schema.columns[1].data_type, sql_type);
        assert_eq!(projected.output_columns[0].data_type, sql_type);
        assert_eq!(projected.projection[0].root.result_type, scalar);

        for op in ["+", "-", "*", "/", "%"] {
            for (left, right, left_type, right_type) in [
                ("score", "score", scalar, scalar),
                ("score", "1", scalar, RuntimeScalarTypeV1::Int64),
                ("1", "score", RuntimeScalarTypeV1::Int64, scalar),
            ] {
                let sql = format!("SELECT {left} {op} {right} AS invalid FROM scores");
                if scalar == RuntimeScalarTypeV1::Int32 {
                    let plan = validate_supported_typed_map_sql(&sql, &catalog)
                        .expect("Int32 arithmetic must be admitted");
                    let expected = if left_type == RuntimeScalarTypeV1::Int32
                        && right_type == RuntimeScalarTypeV1::Int32
                    {
                        RuntimeScalarTypeV1::Int32
                    } else {
                        RuntimeScalarTypeV1::Int64
                    };
                    assert_eq!(plan.projection[0].root.result_type, expected, "{sql}");
                    continue;
                }
                let rejected = validate_supported_typed_map_sql(&sql, &catalog)
                    .expect_err("narrow-type arithmetic must fail closed during SQL admission");
                match rejected {
                    ViewPlanError::UnsupportedShape { reason } => {
                        assert_eq!(
                            reason,
                            format!("typed scalar arithmetic `{op}` does not support operand types {left_type:?} and {right_type:?}"),
                            "arithmetic must be rejected by scalar type checking, not bad metadata: {sql}"
                        );
                    }
                    other => panic!("unexpected admission error for narrow arithmetic: {other}"),
                }
            }
        }
    }
    for (logical, physical, scalar) in [
        (
            VelorixLogicalTypeV1::Int64,
            ArrowPhysicalTypeV1::Int64,
            RuntimeScalarTypeV1::Int64,
        ),
        (
            VelorixLogicalTypeV1::Float64,
            ArrowPhysicalTypeV1::Float64,
            RuntimeScalarTypeV1::Float64,
        ),
    ] {
        let mut catalog = scores_catalog();
        catalog.relation_schema.columns[1].logical_type = logical;
        catalog.relation_schema.columns[1].physical_arrow_type = physical;
        refresh_catalog_fingerprint(&mut catalog);
        let plan =
            validate_supported_typed_map_sql("SELECT score + score AS sum FROM scores", &catalog)
                .expect("existing Int64 and Float64 addition must remain admitted");
        assert_eq!(plan.projection[0].root.result_type, scalar);
    }
}

fn interval_catalog(relation_id: &str) -> VelorixRelationCatalogV1 {
    let mut catalog = scores_catalog();
    catalog.relation_schema.relation_id = relation_id.to_string();
    catalog.relation_schema.relation_name = relation_id.to_string();
    catalog.relation_schema.primary_key_column_ids = vec!["id".to_string()];
    catalog.relation_schema.columns[0].column_id = "id".to_string();
    catalog.relation_schema.columns[0].name = "id".to_string();
    catalog.relation_schema.columns[1].column_id = "window_start".to_string();
    catalog.relation_schema.columns[1].name = "window_start".to_string();
    catalog.relation_schema.columns.insert(
        2,
        RelationColumnV1 {
            column_id: "window_end".to_string(),
            name: "window_end".to_string(),
            logical_type: VelorixLogicalTypeV1::Int64,
            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
            nullable: false,
            ordinal: 2,
            semantic_role: RelationSemanticRoleV1::Value,
        },
    );
    for (ordinal, column) in catalog.relation_schema.columns.iter_mut().enumerate() {
        column.ordinal = ordinal as u32;
    }
    catalog.datafusion_registration.name = relation_id.to_string();
    catalog.incremental_relation.relation_id = relation_id.to_string();
    catalog.incremental_adapter.adapter_id = CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.to_string();
    refresh_catalog_fingerprint(&mut catalog);
    catalog
}

fn refresh_catalog_fingerprint(catalog: &mut VelorixRelationCatalogV1) {
    let fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
    catalog.schema_fingerprint = fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = fingerprint;
}

fn scores_with_category_catalog() -> VelorixRelationCatalogV1 {
    let mut catalog = scores_catalog();
    catalog.relation_schema.columns[2].ordinal = 3;
    catalog.relation_schema.columns.insert(
        2,
        RelationColumnV1 {
            column_id: "category".to_string(),
            name: "category".to_string(),
            logical_type: VelorixLogicalTypeV1::Utf8,
            physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
            nullable: true,
            ordinal: 2,
            semantic_role: RelationSemanticRoleV1::Metadata,
        },
    );
    let schema_fingerprint =
        SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema).unwrap();
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;
    catalog.incremental_adapter.adapter_id = CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.to_string();
    catalog
}

fn scores_with_adjustment_catalog() -> VelorixRelationCatalogV1 {
    let mut catalog = scores_catalog();
    catalog.relation_schema.columns.insert(
        2,
        RelationColumnV1 {
            column_id: "user_id_adjustment".to_string(),
            name: "user_id_adjustment".to_string(),
            logical_type: VelorixLogicalTypeV1::Int64,
            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
            nullable: false,
            ordinal: 2,
            semantic_role: RelationSemanticRoleV1::Value,
        },
    );
    for (ordinal, column) in catalog.relation_schema.columns.iter_mut().enumerate() {
        column.ordinal = ordinal as u32;
    }
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("adjusted scores catalog should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;
    catalog
}

fn purchases_catalog_without_value_role() -> VelorixRelationCatalogV1 {
    let relation_schema = VelorixRelationSchemaV1 {
        relation_id: "purchases".to_string(),
        relation_name: "purchases".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        columns: vec![
            RelationColumnV1 {
                column_id: "user_id".to_string(),
                name: "user_id".to_string(),
                logical_type: VelorixLogicalTypeV1::Utf8,
                physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                nullable: false,
                ordinal: 0,
                semantic_role: RelationSemanticRoleV1::Metadata,
            },
            RelationColumnV1 {
                column_id: "amount".to_string(),
                name: "amount".to_string(),
                logical_type: VelorixLogicalTypeV1::Int64,
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: false,
                ordinal: 1,
                semantic_role: RelationSemanticRoleV1::Metadata,
            },
            RelationColumnV1 {
                column_id: "delta".to_string(),
                name: "delta".to_string(),
                logical_type: VelorixLogicalTypeV1::Int64,
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: false,
                ordinal: 2,
                semantic_role: RelationSemanticRoleV1::Weight,
            },
        ],
        primary_key_column_ids: vec!["user_id".to_string()],
        weight_column_id: "delta".to_string(),
        allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
        event_time_column_id: None,
    };
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&relation_schema).unwrap();

    VelorixRelationCatalogV1 {
        relation_source: VelorixRelationSourceV1::SourceRelation,
        schema_version: RELATION_SCHEMA_VERSION_V1,
        relation_schema,
        schema_fingerprint: schema_fingerprint.clone(),
        datafusion_registration: DataFusionRegistrationV1 {
            name: "purchases".to_string(),
            mode: DataFusionRegistrationModeV1::Table,
        },
        incremental_relation: IncrementalRelationBindingV1 {
            relation_id: "purchases".to_string(),
            schema_fingerprint,
        },
        incremental_adapter: IncrementalAdapterBindingV1 {
            adapter_id: CATALOG_SINGLE_KEY_SUM_COUNT_INCREMENTAL_ADAPTER_ID.to_string(),
        },
    }
}

fn purchases_event_time_catalog() -> VelorixRelationCatalogV1 {
    let mut catalog = purchases_catalog_without_value_role();
    catalog.relation_schema.columns.insert(
        2,
        RelationColumnV1 {
            column_id: "event_time".to_string(),
            name: "event_time".to_string(),
            logical_type: VelorixLogicalTypeV1::Int64,
            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
            nullable: false,
            ordinal: 2,
            semantic_role: RelationSemanticRoleV1::EventTime,
        },
    );
    for (ordinal, column) in catalog.relation_schema.columns.iter_mut().enumerate() {
        column.ordinal = ordinal as u32;
    }
    catalog.relation_schema.event_time_column_id = Some("event_time".to_string());
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("event-time purchases schema should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;
    catalog
}

fn accounts_catalog() -> VelorixRelationCatalogV1 {
    let relation_schema = VelorixRelationSchemaV1 {
        relation_id: "accounts".to_string(),
        relation_name: "accounts".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        columns: vec![
            RelationColumnV1 {
                column_id: "account_id".to_string(),
                name: "account_id".to_string(),
                logical_type: VelorixLogicalTypeV1::Utf8,
                physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                nullable: false,
                ordinal: 0,
                semantic_role: RelationSemanticRoleV1::PrimaryKey,
            },
            RelationColumnV1 {
                column_id: "limit".to_string(),
                name: "limit".to_string(),
                logical_type: VelorixLogicalTypeV1::Int64,
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: false,
                ordinal: 1,
                semantic_role: RelationSemanticRoleV1::Value,
            },
            RelationColumnV1 {
                column_id: "tier".to_string(),
                name: "tier".to_string(),
                logical_type: VelorixLogicalTypeV1::Utf8,
                physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                nullable: false,
                ordinal: 2,
                semantic_role: RelationSemanticRoleV1::Metadata,
            },
            RelationColumnV1 {
                column_id: "delta".to_string(),
                name: "delta".to_string(),
                logical_type: VelorixLogicalTypeV1::Int64,
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: false,
                ordinal: 3,
                semantic_role: RelationSemanticRoleV1::Weight,
            },
        ],
        primary_key_column_ids: vec!["account_id".to_string()],
        weight_column_id: "delta".to_string(),
        allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
        event_time_column_id: None,
    };
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&relation_schema).unwrap();

    VelorixRelationCatalogV1 {
        relation_source: VelorixRelationSourceV1::SourceRelation,
        schema_version: RELATION_SCHEMA_VERSION_V1,
        relation_schema,
        schema_fingerprint: schema_fingerprint.clone(),
        datafusion_registration: DataFusionRegistrationV1 {
            name: "accounts".to_string(),
            mode: DataFusionRegistrationModeV1::Table,
        },
        incremental_relation: IncrementalRelationBindingV1 {
            relation_id: "accounts".to_string(),
            schema_fingerprint,
        },
        incremental_adapter: IncrementalAdapterBindingV1 {
            adapter_id: CATALOG_SINGLE_KEY_SUM_COUNT_INCREMENTAL_ADAPTER_ID.to_string(),
        },
    }
}

fn accounts_decimal_limit_catalog() -> VelorixRelationCatalogV1 {
    let mut catalog = accounts_catalog();
    let limit = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "limit")
        .unwrap();
    limit.logical_type = VelorixLogicalTypeV1::Decimal {
        precision: 12,
        scale: 2,
    };
    limit.physical_arrow_type = ArrowPhysicalTypeV1::Decimal128 {
        precision: 12,
        scale: 2,
    };
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("decimal account catalog should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;
    catalog
}

fn generic_adapter_catalog(mut catalog: VelorixRelationCatalogV1) -> VelorixRelationCatalogV1 {
    catalog.incremental_adapter.adapter_id = CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.to_string();
    catalog
}

fn accounts_multi_value_catalog() -> VelorixRelationCatalogV1 {
    let mut catalog = accounts_catalog();
    let quota = RelationColumnV1 {
        column_id: "quota".to_string(),
        name: "quota".to_string(),
        logical_type: VelorixLogicalTypeV1::Int64,
        physical_arrow_type: ArrowPhysicalTypeV1::Int64,
        nullable: false,
        ordinal: 3,
        semantic_role: RelationSemanticRoleV1::Value,
    };
    catalog.relation_schema.columns.insert(2, quota);
    for (ordinal, column) in catalog.relation_schema.columns.iter_mut().enumerate() {
        column.ordinal = ordinal as u32;
    }
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("multi-value accounts catalog should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;
    catalog
}

fn accounts_catalog_with_user_id_key() -> VelorixRelationCatalogV1 {
    let mut catalog = accounts_catalog();
    let key = catalog
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "account_id")
        .unwrap();
    key.column_id = "user_id".to_string();
    key.name = "user_id".to_string();
    catalog.relation_schema.primary_key_column_ids = vec!["user_id".to_string()];
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
        .expect("accounts user_id key catalog should fingerprint");
    catalog.schema_fingerprint = schema_fingerprint.clone();
    catalog.incremental_relation.schema_fingerprint = schema_fingerprint;
    catalog
}

fn composite_join_catalogs() -> (VelorixRelationCatalogV1, VelorixRelationCatalogV1) {
    let add_tenant_key = |mut catalog: VelorixRelationCatalogV1| {
        let weight_index = catalog
            .relation_schema
            .columns
            .iter()
            .position(|column| column.column_id == catalog.relation_schema.weight_column_id)
            .unwrap();
        catalog.relation_schema.columns.insert(
            weight_index,
            RelationColumnV1 {
                column_id: "tenant_id".into(),
                name: "tenant_id".into(),
                logical_type: VelorixLogicalTypeV1::Utf8,
                physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                nullable: false,
                ordinal: 0,
                semantic_role: RelationSemanticRoleV1::PrimaryKey,
            },
        );
        for (ordinal, column) in catalog.relation_schema.columns.iter_mut().enumerate() {
            column.ordinal = ordinal as u32;
        }
        catalog
            .relation_schema
            .primary_key_column_ids
            .insert(0, "tenant_id".into());
        let fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
            .expect("composite join catalog should fingerprint");
        catalog.schema_fingerprint = fingerprint.clone();
        catalog.incremental_relation.schema_fingerprint = fingerprint;
        generic_adapter_catalog(catalog)
    };
    let scores = add_tenant_key(scores_catalog());
    let mut accounts = add_tenant_key(accounts_catalog());
    let tenant = accounts
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "tenant_id")
        .unwrap();
    tenant.column_id = "account_tenant_id".into();
    tenant.name = "account_tenant_id".into();
    accounts.relation_schema.primary_key_column_ids =
        vec!["account_id".into(), "account_tenant_id".into()];
    let fingerprint = SchemaFingerprintV1::for_relation_schema(&accounts.relation_schema)
        .expect("renamed composite join catalog should fingerprint");
    accounts.schema_fingerprint = fingerprint.clone();
    accounts.incremental_relation.schema_fingerprint = fingerprint;
    (scores, accounts)
}

fn three_input_composite_join_catalogs() -> Vec<VelorixRelationCatalogV1> {
    let (scores, accounts) = composite_join_catalogs();
    let mut profiles = accounts.clone();
    profiles.relation_schema.relation_id = "profiles".into();
    profiles.relation_schema.relation_name = "profiles".into();
    profiles.datafusion_registration.name = "profiles".into();
    profiles.incremental_relation.relation_id = "profiles".into();
    let fingerprint = SchemaFingerprintV1::for_relation_schema(&profiles.relation_schema)
        .expect("profile composite catalog should fingerprint");
    profiles.schema_fingerprint = fingerprint.clone();
    profiles.incremental_relation.schema_fingerprint = fingerprint;
    vec![scores, accounts, profiles]
}

fn composite_join_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "tenant_scores".into(),
        relation_name: "tenant_scores".into(),
        relation_version: "2026-08-10.v1".into(),
        schema_fingerprint:
            "sha256:00000000000000000000000000000000000000000000000000000000000000c2".into(),
        columns: vec![
            ColumnSchema {
                name: "tenant_id".into(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "sum".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "count".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["tenant_id".into()],
    }
}

fn three_input_join_count_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "three_input_counts".into(),
        relation_name: "three_input_counts".into(),
        relation_version: "2026-08-10.v1".into(),
        schema_fingerprint:
            "sha256:00000000000000000000000000000000000000000000000000000000000000c5".into(),
        columns: vec![
            ColumnSchema {
                name: "tenant_id".into(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "user_id".into(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "count".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["tenant_id".into(), "user_id".into()],
    }
}

fn non_primary_join_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "scores_by_bucket".into(),
        relation_name: "scores_by_bucket".into(),
        relation_version: "2026-08-10.v1".into(),
        schema_fingerprint:
            "sha256:00000000000000000000000000000000000000000000000000000000000000c3".into(),
        columns: vec![
            ColumnSchema {
                name: "bucket".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "sum".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
            ColumnSchema {
                name: "count".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["bucket".into()],
    }
}

fn self_join_count_output_schema() -> RelationSchema {
    RelationSchema {
        relation_id: "self_join_count".into(),
        relation_name: "self_join_count".into(),
        relation_version: "2026-08-10.v1".into(),
        schema_fingerprint:
            "sha256:00000000000000000000000000000000000000000000000000000000000000c4".into(),
        columns: vec![ColumnSchema {
            name: "count".into(),
            data_type: SqlDataType::Int64,
            nullable: false,
        }],
        primary_key: Vec::new(),
    }
}

#[test]
fn select_all_matches_default_bag_admission_across_generic_shapes() {
    fn assert_same_execution(
        all_sql: &str,
        default_sql: &str,
        catalogs: &[VelorixRelationCatalogV1],
        output: &RelationSchema,
    ) {
        let all = lower_supported_sql_to_logical_plan(all_sql, catalogs, output).unwrap();
        let default = lower_supported_sql_to_logical_plan(default_sql, catalogs, output).unwrap();
        assert_eq!(all.execution, default.execution);
        assert_eq!(all.nodes, default.nodes);
        assert_ne!(
            all.view_sql, default.view_sql,
            "the submitted SQL is retained"
        );
    }

    let mut keyless = generic_adapter_catalog(scores_catalog());
    keyless.relation_schema.primary_key_column_ids.clear();
    keyless.relation_schema.columns[0].semantic_role = RelationSemanticRoleV1::Metadata;
    refresh_catalog_fingerprint(&mut keyless);
    let mut scalar_output = scores_projection_output_schema();
    scalar_output.primary_key.clear();
    scalar_output.columns = vec![ColumnSchema {
        name: "next_score".into(),
        data_type: SqlDataType::Int64,
        nullable: false,
    }];
    assert_same_execution(
        "select all score + 1 as next_score from scores",
        "select score + 1 as next_score from scores",
        std::slice::from_ref(&keyless),
        &scalar_output,
    );
    assert!(matches!(
        lower_supported_sql_to_logical_plan(
            "select distinct score + 1 as next_score from scores",
            std::slice::from_ref(&keyless),
            &scalar_output,
        ),
        Err(ViewPlanError::UnsupportedShape { .. })
    ));

    let mut grouped_output = scores_count_output_schema();
    grouped_output.columns[0].name = "score".into();
    grouped_output.columns[0].data_type = SqlDataType::Int64;
    grouped_output.primary_key = vec!["score".into()];
    assert_same_execution(
        "select all score, count(*) as count from scores group by score",
        "select score, count(*) as count from scores group by score",
        std::slice::from_ref(&keyless),
        &grouped_output,
    );

    let keyed = scores_catalog();
    assert_same_execution(
        "select all user_id, score from scores where score > 0",
        "select user_id, score from scores where score > 0",
        std::slice::from_ref(&keyed),
        &scores_projection_output_schema(),
    );
    assert_same_execution(
        "select all user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        "select user_id, sum(score) as sum, count(*) as count from scores group by user_id",
        std::slice::from_ref(&keyed),
        &scores_output_schema(),
    );

    assert!(matches!(
        lower_supported_sql_to_logical_plan(
            "select distinct on (score) user_id, score from scores where score > 0",
            std::slice::from_ref(&keyed),
            &scores_projection_output_schema(),
        ),
        Err(ViewPlanError::UnsupportedShape { .. })
    ));
}

fn item_status_catalog() -> VelorixRelationCatalogV1 {
    let relation_schema = VelorixRelationSchemaV1 {
        relation_id: "item_status".to_string(),
        relation_name: "item_status".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        columns: vec![
            RelationColumnV1 {
                column_id: "key".to_string(),
                name: "key".to_string(),
                logical_type: VelorixLogicalTypeV1::Utf8,
                physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                nullable: false,
                ordinal: 0,
                semantic_role: RelationSemanticRoleV1::PrimaryKey,
            },
            RelationColumnV1 {
                column_id: "flag".to_string(),
                name: "flag".to_string(),
                logical_type: VelorixLogicalTypeV1::Bool,
                physical_arrow_type: ArrowPhysicalTypeV1::Boolean,
                nullable: false,
                ordinal: 1,
                semantic_role: RelationSemanticRoleV1::Value,
            },
            RelationColumnV1 {
                column_id: "ts".to_string(),
                name: "ts".to_string(),
                logical_type: VelorixLogicalTypeV1::Int64,
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: false,
                ordinal: 2,
                semantic_role: RelationSemanticRoleV1::EventTime,
            },
            RelationColumnV1 {
                column_id: "delta".to_string(),
                name: "delta".to_string(),
                logical_type: VelorixLogicalTypeV1::Int64,
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: false,
                ordinal: 3,
                semantic_role: RelationSemanticRoleV1::Weight,
            },
        ],
        primary_key_column_ids: vec!["key".to_string()],
        weight_column_id: "delta".to_string(),
        allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
        event_time_column_id: Some("ts".to_string()),
    };
    let schema_fingerprint = SchemaFingerprintV1::for_relation_schema(&relation_schema).unwrap();

    VelorixRelationCatalogV1 {
        relation_source: VelorixRelationSourceV1::SourceRelation,
        schema_version: RELATION_SCHEMA_VERSION_V1,
        relation_schema,
        schema_fingerprint: schema_fingerprint.clone(),
        datafusion_registration: DataFusionRegistrationV1 {
            name: "item_status".to_string(),
            mode: DataFusionRegistrationModeV1::Table,
        },
        incremental_relation: IncrementalRelationBindingV1 {
            relation_id: "item_status".to_string(),
            schema_fingerprint,
        },
        incremental_adapter: IncrementalAdapterBindingV1 {
            adapter_id: CATALOG_SINGLE_KEY_SUM_COUNT_INCREMENTAL_ADAPTER_ID.to_string(),
        },
    }
}

#[test]
fn aggregate_cte_with_outer_filter_inlines_to_plain_aggregate_plan() {
    let catalog = scores_catalog();
    let output = scores_projected_stats_output_schema();
    // Outer filter on the aggregate output merges into HAVING.
    let sql = "with x as (select user_id, sum(score) as total from scores group by user_id) select user_id, total from x where total > 10";
    let plan = lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output)
        .expect("aggregate CTE with output filter must inline");
    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } = &plan.execution else {
        panic!("expected aggregate plan");
    };
    assert!(
        plan.having_expr.is_some(),
        "aggregate filter must become HAVING"
    );
    assert!(plan.predicate_expr.is_none(), "no inner WHERE expected");

    // Outer filter on the group key merges into the inner WHERE.
    let sql = "with x as (select user_id, sum(score) as total from scores group by user_id) select user_id, total from x where user_id = 'alice'";
    let plan = lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output)
        .expect("aggregate CTE with key filter must inline");
    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } = &plan.execution else {
        panic!("expected aggregate plan");
    };
    assert!(
        plan.predicate_expr.is_some(),
        "key filter must become inner WHERE"
    );
    assert!(plan.having_expr.is_none(), "no HAVING expected");

    // Mixed key OR aggregate filter cannot be split: fail closed.
    let sql = "with x as (select user_id, sum(score) as total from scores group by user_id) select user_id, total from x where user_id = 'alice' or total > 10";
    assert!(
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output).is_err(),
        "mixed OR filter must fail closed"
    );

    // A raw non-key, non-aggregate CTE column cannot be projected.
    let sql = "with x as (select user_id, score, sum(score) as total from scores group by user_id) select user_id, total from x";
    assert!(
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output).is_err(),
        "raw non-key column projection must fail closed"
    );
}

#[test]
fn in_subquery_decorrelates_to_semi_anti_join() {
    let catalogs = vec![scores_catalog(), accounts_catalog()];
    let output = scores_projection_output_schema();
    // IN on the primary key lowers to a semi-join.
    let lowered = lower_supported_sql_to_logical_plan(
        "select s.user_id, s.score from scores s where s.user_id in (select a.account_id from accounts a)",
        &catalogs,
        &output,
    )
    .expect("IN subquery must decorrelate to semi-join");
    let VelorixLogicalViewExecutionV1::TwoInputSemiAntiJoinProject { plan } = &lowered.execution
    else {
        panic!("expected semi/anti join plan for IN");
    };
    assert_eq!(plan.join_kind, SupportedSemiAntiJoinKindV1::Semi);
    assert_eq!(plan.left_join_key_column_id, "user_id");
    assert_eq!(plan.right_join_key_column_id, "account_id");

    // NOT IN on non-null columns lowers to an anti-join.
    let lowered = lower_supported_sql_to_logical_plan(
        "select s.user_id, s.score from scores s where s.user_id not in (select a.account_id from accounts a)",
        &catalogs,
        &output,
    )
    .expect("NOT IN on non-null columns must decorrelate to anti-join");
    let VelorixLogicalViewExecutionV1::TwoInputSemiAntiJoinProject { plan } = &lowered.execution
    else {
        panic!("expected semi/anti join plan for NOT IN");
    };
    assert_eq!(plan.join_kind, SupportedSemiAntiJoinKindV1::Anti);

    // Non-column probe expressions are rejected.
    assert!(
        lower_supported_sql_to_logical_plan(
            "select s.user_id, s.score from scores s where s.score + 1 in (select a.limit from accounts a)",
            &catalogs,
            &output,
        )
        .is_err()
    );
    // Inner WHERE / multi-column projections are rejected.
    assert!(
        lower_supported_sql_to_logical_plan(
            "select s.user_id, s.score from scores s where s.user_id in (select a.account_id from accounts a where a.limit > 0)",
            &catalogs,
            &output,
        )
        .is_err()
    );
}

#[test]
fn in_subquery_specialization_never_rebinds_an_outer_projection_to_the_rhs() {
    let catalogs = [scores_catalog(), accounts_catalog_with_user_id_key()];
    let output = scores_projection_output_schema();
    for op in ["IN", "NOT IN"] {
        let lower = |rhs: &str| {
            lower_supported_sql_to_logical_plan(
                &format!(
                    "SELECT s.user_id, s.score FROM scores s WHERE s.user_id {op} \
                     (SELECT {rhs} FROM accounts a)"
                ),
                &catalogs,
                &output,
            )
        };
        assert!(lower("a.user_id").is_ok());
        for rhs in ["s.user_id", "unknown.user_id", "outer_alias.a.user_id"] {
            assert!(lower(rhs).is_err(), "{op} ({rhs})");
        }
    }
}

/// Phase 6.7 exit gate: verify admitted type representations round-trip
/// through SQL admission without lossy implicit conversion.
#[test]
fn exit_gate_no_lossy_implicit_conversion_across_type_surfaces() {
    let catalog = scores_catalog();
    // String typed projection roundtrip
    let plan = validate_supported_filter_project_sql(
        "select user_id, upper(user_id) as name from scores",
        &catalog,
    )
    .unwrap();
    assert!(plan.value_columns.is_empty());
    assert_eq!(plan.typed_value_columns.len(), 1);
    assert_eq!(plan.typed_value_columns[0].output_column_id, "name");
    // Float typed projection roundtrip
    let plan = validate_supported_filter_project_sql(
        "select user_id, score * 1.0 as score_f from scores",
        &catalog,
    )
    .unwrap();
    assert!(plan.value_columns.is_empty());
    assert_eq!(plan.typed_value_columns.len(), 1);
    // Mixed: int column + typed float
    let plan = validate_supported_filter_project_sql(
        "select user_id, score, score * 1.5 as weighted from scores",
        &catalog,
    )
    .unwrap();
    assert_eq!(plan.value_columns.len(), 1);
    assert_eq!(plan.typed_value_columns.len(), 1);
}

#[test]
fn typed_json_and_float_admission_roundtrips_and_rejects_invalid_paths() {
    use velorix_core::view_plan::{RuntimeScalarTypeV1, SupportedFilterProjectPlan};
    let catalog = scores_catalog();
    let sql = "select user_id, json_valid(user_id) as valid, try_cast(json_extract_string(user_id, '$.active_p') as double) as power, greatest(-try_cast(json_extract_string(user_id, '$.active_p') as double), 0) / 60 as charge, round(coalesce(nullif(score * 1.0, 0), 0.0), 2) as normalized from scores";
    let plan = validate_supported_filter_project_sql(sql, &catalog).unwrap();
    assert_eq!(plan.typed_value_columns.len(), 4);
    assert_eq!(
        plan.typed_value_columns[1].program.root.result_type,
        RuntimeScalarTypeV1::Float64
    );
    assert!(plan.typed_value_columns[1].program.root.nullable);
    assert!(plan.typed_value_columns[2].program.root.nullable);
    assert!(!plan.typed_value_columns[3].program.root.nullable);
    let restored: SupportedFilterProjectPlan =
        serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
    assert_eq!(restored, plan);
    for expr in [
        "json_extract_string(user_id, '$[*]')",
        "json_extract_string(user_id, '$.a[0]')",
        "json_extract_string(user_id, score)",
        "round(score * 1.0, 309)",
        "round(score * 1.0, score)",
    ] {
        assert!(
            validate_supported_filter_project_sql(
                &format!("select user_id, {expr} as value from scores"),
                &catalog
            )
            .is_err(),
            "{expr}"
        );
    }
}

#[test]
fn concat_variadic_arguments_are_type_checked_during_public_admission() {
    let catalog = scores_catalog();

    let plan = validate_supported_filter_project_sql(
        "select user_id, concat(user_id, '-', 'member') as label from scores",
        &catalog,
    )
    .expect("valid multi-argument CONCAT should be admitted");
    assert_eq!(plan.typed_value_columns.len(), 1);

    let error = validate_supported_filter_project_sql(
        "select user_id, concat(user_id, '-', score) as label from scores",
        &catalog,
    )
    .expect_err("CONCAT with a non-string trailing argument must fail closed");
    assert!(
        error
            .to_string()
            .contains("function Concat argument 2 type mismatch"),
        "{error}"
    );

    let error = validate_supported_filter_project_sql(
        "select user_id, concat(user_id, '-', 'a', 'b', 'c', 'd', 'e', score) as label from scores",
        &catalog,
    )
    .expect_err("CONCAT with a non-string eighth argument must fail closed");
    assert!(
        error
            .to_string()
            .contains("function Concat argument 7 type mismatch"),
        "{error}"
    );
}

/// Every public multi-argument scalar admission path must reject a malformed
/// signature before a materialized plan can be produced. Keep this table at
/// the SQL boundary so it covers both parser AST variants and typed-program
/// validation, rather than only constructing IR directly.
#[test]
fn multi_argument_scalar_signatures_fail_closed_during_public_admission() {
    let catalog = scores_catalog();
    let rejects = [
        // SUBSTRING/SUBSTR: text, positive Int64 start, optional Int64 length.
        "select user_id, substring(user_id) as value from scores",
        "select user_id, substring(score, 1) as value from scores",
        "select user_id, substring(user_id, user_id) as value from scores",
        "select user_id, substring(user_id, 1, user_id) as value from scores",
        "select user_id, substring(user_id, 1, 2, 3) as value from scores",
        "select user_id, substring(user_id, 9223372036854775808) as value from scores",
        // TRIM accepts at most one optional string character set.
        "select user_id, trim(user_id, score) as value from scores",
        "select user_id, trim(user_id, '-', '.') as value from scores",
        "select user_id, ltrim(user_id, score) as value from scores",
        "select user_id, rtrim(user_id, score) as value from scores",
        "select user_id, ltrim(user_id, '-', '.') as value from scores",
        "select user_id, rtrim(user_id, '-', '.') as value from scores",
        "select user_id, trim(leading score from user_id) as value from scores",
        "select user_id, trim(trailing score from user_id) as value from scores",
        // Reject invalid COALESCE and IF signatures.
        "select user_id, coalesce(score) as value from scores",
        "select user_id, coalesce(user_id, 0) as value from scores",
        "select user_id, coalesce(score, 'fallback') as value from scores",
        "select user_id, coalesce(score, 0, 1, 2, 3, 4, 5, 6, 7) as value from scores",
        "select user_id, coalesce(score, 9223372036854775808) as value from scores",
        "select user_id, if(user_id, score, 0) as value from scores",
        "select user_id, if(score > 0, user_id, 0) as value from scores",
        "select user_id, if(score > 0, score, user_id) as value from scores",
        "select user_id, if(score > 0, score, 0, 1) as value from scores",
        "select user_id, if(score > 0, score, 9223372036854775808) as value from scores",
        // Compiled UDFs have pinned fixed signatures too.
        "select user_id, vx_clamp(score, 0) as value from scores",
        "select user_id, vx_clamp(user_id, 0, 1) as value from scores",
        "select user_id, vx_clamp(score, user_id, 1) as value from scores",
        "select user_id, vx_clamp(score, 0, user_id) as value from scores",
        "select user_id, vx_clamp(score, 0, 1, 2) as value from scores",
        "select user_id, vx_clamp(score, 0, 9223372036854775808) as value from scores",
    ];
    for sql in rejects {
        assert!(
            validate_supported_filter_project_sql(sql, &catalog).is_err(),
            "malformed multi-argument scalar expression was admitted: {sql}"
        );
    }

    let sql = "select user_id, coalesce(score, 0, 1) as value from scores";
    let plan = validate_supported_filter_project_sql(sql, &catalog).unwrap();
    let program = &plan.typed_value_columns[0].program;
    assert_eq!(
        program.root.result_type,
        velorix_core::view_plan::RuntimeScalarTypeV1::Int64
    );
    assert!(
        matches!(&program.root.kind, velorix_core::view_plan::TypedExprKindV1::Call {
        function: velorix_core::view_plan::BuiltinScalarFunctionV1::CoalesceInt64, args
    } if args.len() == 3)
    );
    program.validate().unwrap();
    let mut nullable = scores_catalog();
    nullable.relation_schema.columns[1].nullable = true;
    refresh_catalog_fingerprint(&mut nullable);
    let plan = validate_supported_filter_project_sql(sql, &nullable).unwrap();
    let program = &plan.typed_value_columns[0].program;
    assert!(!program.root.nullable);
    assert!(
        matches!(&program.root.kind, velorix_core::view_plan::TypedExprKindV1::Call { args, .. } if args[0].nullable)
    );

    // CONCAT is variadic but bounded; test every position, including the
    // upper bound, rather than trusting the first bad argument alone.
    for bad_position in 0..8 {
        let mut args = ["'x'"; 8];
        args[bad_position] = "score";
        let sql = format!(
            "select user_id, concat({}) as value from scores",
            args.join(", ")
        );
        assert!(
            validate_supported_filter_project_sql(&sql, &catalog).is_err(),
            "CONCAT bad argument {bad_position} was admitted"
        );
    }
    for sql in [
        "select user_id, concat() as value from scores",
        "select user_id, concat('a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i') as value from scores",
    ] {
        assert!(
            validate_supported_filter_project_sql(sql, &catalog).is_err(),
            "{sql}"
        );
    }

    // Float GREATEST/LEAST are variadic and bounded independently of their
    // legacy Int64 aggregate/projection forms. Probe each supported position.
    for function in ["greatest", "least"] {
        for bad_position in 0..8 {
            let mut args = ["score * 1.0"; 8];
            args[bad_position] = "user_id";
            let sql = format!(
                "select user_id, {function}({}) as value from scores",
                args.join(", ")
            );
            assert!(
                validate_supported_filter_project_sql(&sql, &catalog).is_err(),
                "{function} bad argument {bad_position} was admitted"
            );
        }
        for sql in [
            format!("select user_id, {function}(score * 1.0) as value from scores"),
            format!(
                "select user_id, {function}(score * 1.0, score * 1.0, score * 1.0, score * 1.0, score * 1.0, score * 1.0, score * 1.0, score * 1.0, score * 1.0) as value from scores"
            ),
        ] {
            assert!(validate_supported_filter_project_sql(&sql, &catalog).is_err(), "{sql}");
        }
    }

    // Explicit NULL controls propagate NULL, unlike an omitted length.
    let mut nullable_score_catalog = scores_catalog();
    nullable_score_catalog.relation_schema.columns[1].nullable = true;
    let fingerprint =
        SchemaFingerprintV1::for_relation_schema(&nullable_score_catalog.relation_schema)
            .expect("nullable score catalog should fingerprint");
    nullable_score_catalog.schema_fingerprint = fingerprint.clone();
    nullable_score_catalog
        .incremental_relation
        .schema_fingerprint = fingerprint;
    assert!(
        validate_supported_filter_project_sql(
            "select user_id, substring(user_id, score) as value from scores",
            &nullable_score_catalog,
        )
        .is_ok(),
        "nullable SUBSTRING start should be admitted"
    );
}

#[test]
fn greatest_least_preserve_integral_types_promote_mixed_inputs_and_remain_nullable() {
    use velorix_core::view_plan::{
        validate_supported_filter_project_sql, BuiltinScalarFunctionV1, RuntimeScalarTypeV1,
        ScalarLiteralV1, TypedExprKindV1,
    };

    let mut catalog = scores_catalog();
    catalog.relation_schema.columns[1].logical_type = VelorixLogicalTypeV1::Int32;
    catalog.relation_schema.columns[1].physical_arrow_type = ArrowPhysicalTypeV1::Int32;
    refresh_catalog_fingerprint(&mut catalog);

    for (name, int32_function, int64_function) in [
        (
            "greatest",
            BuiltinScalarFunctionV1::GreatestInt32,
            BuiltinScalarFunctionV1::GreatestInt64,
        ),
        (
            "least",
            BuiltinScalarFunctionV1::LeastInt32,
            BuiltinScalarFunctionV1::LeastInt64,
        ),
    ] {
        let plan = validate_supported_filter_project_sql(
            &format!("select user_id, {name}(score, score) as value from scores"),
            &catalog,
        )
        .unwrap();
        let root = &plan.typed_value_columns[0].program.root;
        assert_eq!(root.result_type, RuntimeScalarTypeV1::Int32);
        assert!(root.nullable);
        assert!(matches!(
            root.kind,
            TypedExprKindV1::Call { function, .. } if function == int32_function
        ));

        let plan = validate_supported_filter_project_sql(
            &format!("select user_id, {name}(score, 1) as value from scores"),
            &catalog,
        )
        .unwrap();
        let root = &plan.typed_value_columns[0].program.root;
        assert_eq!(root.result_type, RuntimeScalarTypeV1::Int64);
        assert!(root.nullable);
        assert!(matches!(
            root.kind,
            TypedExprKindV1::Call { function, .. } if function == int64_function
        ));

        let plan = validate_supported_filter_project_sql(
            &format!("select user_id, {name}(score, NULL) as value from scores"),
            &catalog,
        )
        .unwrap();
        let root = &plan.typed_value_columns[0].program.root;
        assert_eq!(root.result_type, RuntimeScalarTypeV1::Int32);
        assert!(root.nullable);
        assert!(matches!(
            &root.kind,
            TypedExprKindV1::Call { args, .. }
                if matches!(
                    args[1].kind,
                    TypedExprKindV1::Literal {
                        value: ScalarLiteralV1::Null { data_type: RuntimeScalarTypeV1::Int32 }
                    }
                )
        ));

        let plan = validate_supported_filter_project_sql(
            &format!("select user_id, {name}(score * 1.0, 1) as value from scores"),
            &catalog,
        )
        .unwrap();
        let root = &plan.typed_value_columns[0].program.root;
        assert_eq!(root.result_type, RuntimeScalarTypeV1::Float64);
        assert!(root.nullable);
    }
}

#[test]
fn substring_ast_forms_and_supported_trim_forms_are_admitted_without_sql_rewriting() {
    let catalog = scores_catalog();
    for sql in [
        "select user_id, substring(user_id from 2 for 2) as value from scores",
        "select user_id, substring(user_id for 2) as value from scores",
        "select user_id, substring(user_id, 2, 2) as value from scores",
        "select user_id, trim(user_id) as value from scores",
        "select user_id, trim(user_id, '-') as value from scores",
        "select user_id, ltrim(user_id) as value from scores",
        "select user_id, ltrim(user_id, '-') as value from scores",
        "select user_id, rtrim(user_id) as value from scores",
        "select user_id, rtrim(user_id, '-') as value from scores",
        "select user_id, trim(leading '-' from user_id) as value from scores",
        "select user_id, trim(trailing '-' from user_id) as value from scores",
        "select user_id, trim(both '-' from user_id) as value from scores",
        "select user_id, concat(user_id, 'trim(both from user_id)') as value from scores",
        "select user_id, upper(user_id) as \"trim(both from marker\" from scores",
        "select user_id, trim(user_id) as value from scores -- trim(both from user_id)\n",
    ] {
        let result = validate_supported_filter_project_sql(sql, &catalog);
        assert!(
            result.is_ok(),
            "supported normalized form was rejected: {sql}: {result:?}"
        );
    }
    for (sql, expected) in [
        (
            "select user_id, ltrim(user_id) as value from scores",
            BuiltinScalarFunctionV1::LTrim,
        ),
        (
            "select user_id, rtrim(user_id) as value from scores",
            BuiltinScalarFunctionV1::RTrim,
        ),
        (
            "select user_id, trim(leading '-' from user_id) as value from scores",
            BuiltinScalarFunctionV1::LTrim,
        ),
        (
            "select user_id, trim(trailing '-' from user_id) as value from scores",
            BuiltinScalarFunctionV1::RTrim,
        ),
        (
            "select user_id, trim(both '-' from user_id) as value from scores",
            BuiltinScalarFunctionV1::Trim,
        ),
    ] {
        let plan = validate_supported_filter_project_sql(sql, &catalog).unwrap();
        assert!(
            matches!(
                &plan.typed_value_columns[0].program.root.kind,
                TypedExprKindV1::Call { function, .. } if *function == expected
            ),
            "wrong trim direction for {sql}"
        );
        let restored: velorix_core::view_plan::SupportedFilterProjectPlan =
            serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
        assert!(
            matches!(
                &restored.typed_value_columns[0].program.root.kind,
                TypedExprKindV1::Call { function, .. } if *function == expected
            ),
            "trim direction was not preserved across persisted plan restore for {sql}"
        );
    }
}

#[test]
fn persisted_two_argument_temporal_calls_require_matching_normalized_units() {
    fn literal(value: &str) -> TypedExprNodeV1 {
        TypedExprNodeV1 {
            result_type: RuntimeScalarTypeV1::Utf8,
            nullable: false,
            kind: TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Utf8 {
                    value: value.to_string(),
                },
            },
        }
    }
    fn timestamp() -> TypedExprNodeV1 {
        TypedExprNodeV1 {
            result_type: RuntimeScalarTypeV1::TimestampNanosecond,
            nullable: false,
            kind: TypedExprKindV1::Column {
                column_id: "event_time".to_string(),
            },
        }
    }
    let program = |function, first| TypedExprProgramV1 {
        encoding_version: 1,
        root: TypedExprNodeV1 {
            result_type: match function {
                BuiltinScalarFunctionV1::ExtractYear => RuntimeScalarTypeV1::Int32,
                BuiltinScalarFunctionV1::DateTruncHour => RuntimeScalarTypeV1::TimestampNanosecond,
                _ => unreachable!(),
            },
            nullable: false,
            kind: TypedExprKindV1::Call {
                function,
                args: vec![first, timestamp()],
            },
        },
    };
    assert!(
        program(BuiltinScalarFunctionV1::ExtractYear, literal("year"))
            .validate()
            .is_ok()
    );
    assert!(
        program(BuiltinScalarFunctionV1::DateTruncHour, literal("hour"))
            .validate()
            .is_ok()
    );
    assert!(
        program(BuiltinScalarFunctionV1::DateTruncHour, literal("HOUR"))
            .validate()
            .is_ok(),
        "legacy uppercase checkpoints remain valid"
    );
    for program in [
        program(BuiltinScalarFunctionV1::ExtractYear, literal("month")),
        program(
            BuiltinScalarFunctionV1::ExtractYear,
            TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::Utf8,
                nullable: false,
                kind: TypedExprKindV1::Column {
                    column_id: "unit_column".to_string(),
                },
            },
        ),
    ] {
        assert!(
            program.validate().is_err(),
            "invalid persisted unit was accepted"
        );
    }
}

/// Phase 6.4: AGE_DAYS expression admission and type checking.
#[test]
fn age_days_expression_roundtrips_through_admission() {
    let catalog = scores_catalog();
    let plan = validate_supported_filter_project_sql(
        "select user_id, age_days(score, score) as diff from scores",
        &catalog,
    )
    .unwrap();
    assert_eq!(plan.typed_value_columns.len(), 1);
    assert_eq!(plan.typed_value_columns[0].output_column_id, "diff");
    let program = &plan.typed_value_columns[0].program;
    assert_eq!(program.encoding_version, 1);
}

#[test]
fn probe_temporal_join_admission() {
    // Build two simple catalogs with event_time columns
    use velorix_core::relation::*;
    let mk_catalog = |id: &str| {
        let schema = VelorixRelationSchemaV1 {
            relation_id: id.to_string(),
            relation_name: id.to_string(),
            relation_version: "2026-08-14.v1".to_string(),
            columns: vec![
                RelationColumnV1 {
                    column_id: "id".to_string(),
                    name: "id".to_string(),
                    logical_type: VelorixLogicalTypeV1::Utf8,
                    physical_arrow_type: ArrowPhysicalTypeV1::Utf8,
                    nullable: false,
                    ordinal: 0,
                    semantic_role: RelationSemanticRoleV1::PrimaryKey,
                },
                RelationColumnV1 {
                    column_id: "value".to_string(),
                    name: "value".to_string(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 1,
                    semantic_role: RelationSemanticRoleV1::Value,
                },
                RelationColumnV1 {
                    column_id: "event_time".to_string(),
                    name: "event_time".to_string(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 2,
                    semantic_role: RelationSemanticRoleV1::EventTime,
                },
                RelationColumnV1 {
                    column_id: "delta".to_string(),
                    name: "delta".to_string(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable: false,
                    ordinal: 3,
                    semantic_role: RelationSemanticRoleV1::Weight,
                },
            ],
            primary_key_column_ids: vec!["id".to_string()],
            weight_column_id: "delta".to_string(),
            allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
            event_time_column_id: Some("event_time".to_string()),
        };
        let fp = SchemaFingerprintV1::for_relation_schema(&schema).unwrap();
        VelorixRelationCatalogV1 {
            relation_source: VelorixRelationSourceV1::SourceRelation,
            schema_version: RELATION_SCHEMA_VERSION_V1,
            relation_schema: schema,
            schema_fingerprint: fp.clone(),
            datafusion_registration: DataFusionRegistrationV1 {
                name: id.to_string(),
                mode: DataFusionRegistrationModeV1::Table,
            },
            incremental_relation: IncrementalRelationBindingV1 {
                relation_id: id.to_string(),
                schema_fingerprint: fp,
            },
            incremental_adapter: IncrementalAdapterBindingV1 {
                adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.to_string(),
            },
        }
    };
    let a = mk_catalog("left_t");
    let b = mk_catalog("right_t");
    let catalogs = vec![a, b];
    let sql = "select l.id, l.value, l.event_time, r.value, r.event_time as r_time from left_t l asof join right_t r match_condition (r.event_time <= l.event_time) on l.id = r.id where r.id is not null";
    let result = validate_supported_temporal_join_sql(sql, &catalogs);
    println!("temporal join result: {:?}", result);
    assert!(result.is_ok(), "temporal join should admit: {:?}", result);

    let flipped = "select l.id, l.value, l.event_time, r.value, r.event_time as r_time from left_t l asof join right_t r match_condition (l.event_time >= r.event_time) on r.id = l.id where r.id is not null";
    assert!(validate_supported_temporal_join_sql(flipped, &catalogs).is_ok());
    for rejected in [
        "select l.id, l.value, l.event_time, r.value, r.event_time as r_time from left_t l join right_t r on r.event_time <= l.event_time where r.id is not null",
        "select l.id, l.value, l.event_time, r.value, r.event_time as r_time from left_t l asof join right_t r match_condition (r.event_time <= l.event_time) on l.id = r.id",
        "select l.id, l.value, l.event_time, r.value, r.event_time as r_time from left_t l asof join right_t r match_condition (r.event_time <= l.event_time) on l.id = r.id where l.id is not null",
        "select l.id, l.value, l.event_time, r.value, r.event_time as r_time from left_t l asof join right_t r match_condition (r.event_time <= l.event_time) on l.id = r.id and l.value = r.value where r.id is not null",
        "select l.id, l.value, l.event_time, r.value, r.event_time as r_time from left_t l asof join right_t r match_condition (r.event_time <= l.event_time) on l.value = r.value where r.id is not null",
    ] {
        assert!(
            validate_supported_temporal_join_sql(rejected, &catalogs).is_err(),
            "unsupported temporal syntax unexpectedly admitted: {rejected}"
        );
    }

    let refresh_catalog = |catalog: &mut VelorixRelationCatalogV1| {
        let fingerprint = SchemaFingerprintV1::for_relation_schema(&catalog.relation_schema)
            .expect("test catalog schema should fingerprint");
        catalog.schema_fingerprint = fingerprint.clone();
        catalog.incremental_relation.schema_fingerprint = fingerprint;
    };
    let mut nullable_projection = catalogs.clone();
    nullable_projection[0].relation_schema.columns[1].nullable = true;
    refresh_catalog(&mut nullable_projection[0]);
    assert!(
        validate_supported_temporal_join_sql(sql, &nullable_projection).is_ok(),
        "nullable projected non-key columns should now be admitted"
    );

    for (logical_type, physical_arrow_type) in [
        (VelorixLogicalTypeV1::Int64, ArrowPhysicalTypeV1::Int64),
        (VelorixLogicalTypeV1::Bool, ArrowPhysicalTypeV1::Boolean),
    ] {
        let mut incompatible_keys = catalogs.clone();
        for catalog in &mut incompatible_keys {
            let key = catalog
                .relation_schema
                .columns
                .iter_mut()
                .find(|column| column.column_id == "id")
                .unwrap();
            key.logical_type = logical_type.clone();
            key.physical_arrow_type = physical_arrow_type.clone();
        }
        refresh_catalog(&mut incompatible_keys[0]);
        refresh_catalog(&mut incompatible_keys[1]);
        assert!(validate_supported_temporal_join_sql(sql, &incompatible_keys).is_err());
    }

    let mut nullable_time = catalogs.clone();
    nullable_time[0]
        .relation_schema
        .columns
        .iter_mut()
        .find(|column| column.column_id == "event_time")
        .unwrap()
        .nullable = true;
    refresh_catalog(&mut nullable_time[0]);
    assert!(validate_supported_temporal_join_sql(sql, &nullable_time).is_err());
}

#[test]
fn count_distinct_utf8_input_uses_numeric_runtime_value_column() {
    let catalog = scores_with_category_catalog();
    let output_schema = RelationSchema {
        relation_id: "scores_by_user_category_count".to_string(),
        relation_name: "scores_by_user_category_count".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:000000000000000000000000000000000000000000000000000000000000000b".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "category_count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    };

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, count(distinct category) as category_count from scores group by user_id",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(
        supported.aggregate_outputs[0].function,
        LogicalPlanAggregateFunctionV1::CountDistinct
    );
    assert_eq!(
        supported.aggregate_outputs[0].input_column_id.as_deref(),
        Some("category")
    );
    let runtime_value_column = catalog
        .relation_schema
        .columns
        .iter()
        .find(|c| c.column_id == supported.sum_value_column_id)
        .expect("runtime value column must exist in catalog");
    assert!(
        matches!(
            runtime_value_column.physical_arrow_type,
            ArrowPhysicalTypeV1::Int64 | ArrowPhysicalTypeV1::Decimal128 { .. }
        ),
        "runtime value column must be numeric, got {:?}",
        runtime_value_column.physical_arrow_type
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn count_utf8_input_uses_numeric_runtime_value_column() {
    let catalog = scores_with_category_catalog();
    let output_schema = RelationSchema {
        relation_id: "scores_by_user_category_count".to_string(),
        relation_name: "scores_by_user_category_count".to_string(),
        relation_version: "2026-05-24.v1".to_string(),
        schema_fingerprint:
            "sha256:000000000000000000000000000000000000000000000000000000000000000c".to_string(),
        columns: vec![
            ColumnSchema {
                name: "user_id".to_string(),
                data_type: SqlDataType::Utf8,
                nullable: false,
            },
            ColumnSchema {
                name: "category_count".to_string(),
                data_type: SqlDataType::Int64,
                nullable: false,
            },
        ],
        primary_key: vec!["user_id".to_string()],
    };

    let plan = lower_supported_sql_to_logical_plan(
        "select user_id, count(category) as category_count from scores group by user_id",
        std::slice::from_ref(&catalog),
        &output_schema,
    )
    .unwrap();

    let VelorixLogicalViewExecutionV1::SingleKeySumCount { plan: supported } = &plan.execution
    else {
        panic!("expected single-key runtime execution");
    };
    assert_eq!(
        supported.aggregate_outputs[0].function,
        LogicalPlanAggregateFunctionV1::Count
    );
    assert_eq!(
        supported.aggregate_outputs[0].input_column_id.as_deref(),
        Some("category")
    );
    let runtime_value_column = catalog
        .relation_schema
        .columns
        .iter()
        .find(|c| c.column_id == supported.sum_value_column_id)
        .expect("runtime value column must exist in catalog");
    assert!(
        matches!(
            runtime_value_column.physical_arrow_type,
            ArrowPhysicalTypeV1::Int64 | ArrowPhysicalTypeV1::Decimal128 { .. }
        ),
        "runtime value column must be numeric, got {:?}",
        runtime_value_column.physical_arrow_type
    );
    validate_logical_view_plan(&plan).unwrap();
}

#[test]
fn projected_event_time_window_alias_uses_flat_boundary_schema() {
    let catalog = purchases_event_time_catalog();
    let output = purchases_window_output_schema();
    for (function, kind) in [
        (
            "tumble(interval '60 seconds')",
            SupportedEventTimeWindowKind::Tumbling,
        ),
        (
            "hop(interval '30 seconds', interval '60 seconds')",
            SupportedEventTimeWindowKind::Hopping,
        ),
        (
            "session(interval '30 seconds')",
            SupportedEventTimeWindowKind::Session,
        ),
    ] {
        for projection in [
            format!("{function} as window, user_id"),
            format!("user_id, {function} as window"),
        ] {
            let sql = format!("select {projection}, sum(amount) as total_amount, count(*) as event_count from purchases group by window, user_id");
            let plan =
                lower_supported_sql_to_logical_plan(&sql, std::slice::from_ref(&catalog), &output)
                    .unwrap();
            assert_eq!(plan.view_sql, sql);
            let default_policy_plan = velorix_core::view_plan::lower_supported_tumbling_window_sql_to_logical_plan_with_policy(&sql, &catalog, &output, None).unwrap();
            assert_eq!(plan, default_policy_plan);
            let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
                &plan.execution
            else {
                panic!("expected window execution")
            };
            assert_eq!(supported.window_kind, kind);
            assert_eq!(supported.window_start_output_column_id, "window_start");
            assert_eq!(supported.window_end_output_column_id, "window_end");
            validate_logical_view_plan(&plan).unwrap();
        }
    }
}

#[test]
fn projected_event_time_window_alias_fails_closed() {
    let catalog = purchases_event_time_catalog();
    for sql in [
        "select tumble(interval '0 seconds') as window, user_id, count(*) from purchases group by window, user_id",
        "select tumble(interval '60 seconds') as window, user_id, count(*) from purchases group by user_id",
        "select tumble(interval '60 seconds') as window, user_id, count(*) from purchases group by window, window",
        "select tumble(interval '60 seconds') as window, amount, count(*) from purchases group by window, amount",
        "select tumble(interval '60 seconds') as user_id, user_id, count(*) from purchases group by user_id, user_id",
        "select tumble(interval '60 seconds') as window, user_id as window, count(*) from purchases group by window, user_id",
        "select tumble(interval '60 seconds') as window, user_id, sum(window.start) from purchases group by window, user_id",
        "select tumble(interval '60 seconds') as window, user_id, count(*) from purchases group by window, 1",
        "select hop(interval '40 seconds', interval '60 seconds') as window, user_id, count(*) from purchases group by window, user_id",
        "select tumble(interval '60 seconds') as window, user_id, count(*) from hop(purchases, event_time, interval '30 seconds', interval '60 seconds') group by window, user_id",
    ] {
        assert!(validate_supported_tumbling_window_sql(sql, &catalog).is_err(), "{sql}");
    }
}

#[test]
fn correction_policy_requires_positive_hot_retention_and_fixed_windows_only() {
    use velorix_core::view_plan::{
        validate_supported_tumbling_window_sql_with_policy, LateRowPolicy,
    };
    let catalog = purchases_event_time_catalog();
    for horizon_ns in [0, -1] {
        let error = LateRowPolicy::CorrectWithinHorizon { horizon_ns }
            .validate()
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("hot-state retention must be positive"));
    }
    for horizon_ns in [1, 60_000_000_000, i64::MAX] {
        LateRowPolicy::CorrectWithinHorizon { horizon_ns }
            .validate()
            .unwrap();
    }
    let policy = Some(LateRowPolicy::CorrectWithinHorizon {
        horizon_ns: 60_000_000_000,
    });
    for function in [
        "tumble(interval '60 seconds')",
        "hop(interval '30 seconds', interval '60 seconds')",
    ] {
        let sql = format!("select {function} as window, user_id, sum(amount) as total_amount from purchases group by window, user_id");
        let plan =
            validate_supported_tumbling_window_sql_with_policy(&sql, &catalog, policy).unwrap();
        assert_eq!(plan.late_row_policy, policy);
        let top_k = format!("{sql} order by total_amount desc limit 1");
        assert!(
            validate_supported_tumbling_window_sql_with_policy(&top_k, &catalog, policy).is_err()
        );
    }
    let sql = "select session(interval '30 seconds') as window, user_id, count(*) as event_count from purchases group by window, user_id";
    assert!(validate_supported_tumbling_window_sql_with_policy(sql, &catalog, policy).is_err());
    let encoded = serde_json::to_value(policy).unwrap();
    assert_eq!(
        encoded,
        json!({"correct_within_horizon": {"horizon_ns": 60_000_000_000i64}})
    );
    assert_eq!(
        serde_json::from_value::<Option<LateRowPolicy>>(encoded).unwrap(),
        policy
    );
}

#[test]
fn generic_tumbling_group_key_does_not_require_source_primary_key() {
    let mut schema = purchases_event_time_catalog().relation_schema;
    schema.primary_key_column_ids.clear();
    for column in &mut schema.columns {
        if column.semantic_role == RelationSemanticRoleV1::PrimaryKey {
            column.semantic_role = RelationSemanticRoleV1::Value;
        }
    }
    let catalog = VelorixRelationCatalogV1::from_relation_schema(
        schema,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
    )
    .unwrap();
    let sql = "select p.user_id as account, window_start, window_end, sum(p.amount) as total, count(*) as n from tumble(purchases, event_time, interval '60 seconds') as p group by p.user_id, window_start, window_end";
    let plan = validate_supported_tumbling_window_sql(sql, &catalog).unwrap();
    assert_eq!(plan.group_key_column_id, "user_id");
    assert_eq!(plan.output_key_column_id, "account");
    assert_eq!(plan.aggregate_outputs.len(), 2);
    let wrong_group = sql.replace("group by p.user_id", "group by p.amount");
    assert!(validate_supported_tumbling_window_sql(&wrong_group, &catalog).is_err());
}

#[test]
fn correction_policy_lowering_preserves_sql_identity_and_absent_policy() {
    use velorix_core::view_plan::{
        lower_supported_tumbling_window_sql_to_logical_plan_with_policy, LateRowPolicy,
    };
    let catalog = purchases_event_time_catalog();
    let output = purchases_window_output_schema();
    let sql = "SELECT user_id, window_start, window_end, sum(amount) AS total_amount, count(*) AS event_count FROM tumble(purchases, event_time, interval '60 seconds') GROUP BY user_id, window_start, window_end";
    let legacy =
        lower_supported_tumbling_window_sql_to_logical_plan(sql, &catalog, &output).unwrap();
    let lower = |policy| {
        lower_supported_tumbling_window_sql_to_logical_plan_with_policy(
            sql, &catalog, &output, policy,
        )
        .unwrap()
    };
    assert_eq!(legacy, lower(None));
    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan: supported } =
        &legacy.execution
    else {
        panic!("expected window execution")
    };
    assert_eq!(supported.late_row_policy, None);
    assert_eq!(LateRowPolicy::default(), LateRowPolicy::Reject);
    let strict = lower(Some(LateRowPolicy::Reject));
    let VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate {
        plan: strict_supported,
    } = &strict.execution
    else {
        panic!("expected window execution")
    };
    assert_eq!(
        strict_supported.late_row_policy,
        Some(LateRowPolicy::Reject)
    );
    assert_ne!(strict.plan_hash, legacy.plan_hash);
    let mut stored = serde_json::to_value(&legacy).unwrap();
    stored["execution"]["plan"]
        .as_object_mut()
        .unwrap()
        .remove("late_row_policy");
    assert_eq!(
        serde_json::from_value::<VelorixLogicalViewPlanV1>(stored).unwrap(),
        legacy
    );
    let policy = Some(LateRowPolicy::CorrectWithinHorizon {
        horizon_ns: supported.window_size_ns,
    });
    let corrected = lower(policy);
    assert_eq!(corrected.view_sql, sql);
    assert_eq!(corrected, lower(policy));
    assert_eq!(
        logical_view_plan_hash(&corrected).unwrap(),
        corrected.plan_hash.clone().unwrap()
    );
    assert_ne!(corrected.plan_hash, legacy.plan_hash);
    let encoded = serde_json::to_value(&corrected).unwrap();
    let decoded: VelorixLogicalViewPlanV1 = serde_json::from_value(encoded).unwrap();
    assert_eq!(decoded, corrected);
    validate_logical_view_plan(&decoded).unwrap();
}

#[test]
fn metric_nullable_numeric_multi_input_aggregate_admission() {
    let mut catalog = scores_with_adjustment_catalog();
    for column in &mut catalog.relation_schema.columns {
        if column.column_id == "score" {
            column.nullable = true;
        }
        if column.column_id == "user_id_adjustment" {
            column.nullable = true;
            column.physical_arrow_type = ArrowPhysicalTypeV1::Float64;
            column.logical_type = VelorixLogicalTypeV1::Float64;
        }
    }
    refresh_catalog_fingerprint(&mut catalog);
    let sql = "select user_id, avg(score) as score_mean, min(score) as score_min, count(score) as score_count, avg(user_id_adjustment) as adjustment_mean, sum(user_id_adjustment) as adjustment_total from scores group by user_id";
    let plan = validate_supported_view_sql(sql, &catalog).unwrap();
    assert_eq!(plan.aggregate_outputs.len(), 5);
    assert_eq!(
        plan,
        serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap()
    );
}

#[test]
fn metric_float_approx_quantile_per_output_filter_admission() {
    let mut catalog = scores_catalog();
    catalog.relation_schema.columns[1].nullable = true;
    catalog.relation_schema.columns[1].physical_arrow_type = ArrowPhysicalTypeV1::Float64;
    catalog.relation_schema.columns[1].logical_type = VelorixLogicalTypeV1::Float64;
    refresh_catalog_fingerprint(&mut catalog);
    let sql = "select user_id, approx_quantile(score, 0.5) filter (where user_id = 'eligible') as eligible_rate, approx_quantile(score, 0.5) as full_rate from scores group by user_id";
    let plan = validate_supported_view_sql(sql, &catalog).unwrap();
    assert_eq!(plan.aggregate_filter_exprs.len(), 1);
}

#[test]
fn boolean_truth_predicates_lower_to_nonnullable_three_valued_results() {
    use velorix_core::view_plan::validate_supported_typed_map_sql;

    fn eval_lowered_for_test(node: &TypedExprNodeV1, input: Option<bool>) -> Option<bool> {
        match &node.kind {
            TypedExprKindV1::Column { .. } => input,
            TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Boolean(value),
            } => Some(*value),
            TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Null { .. },
            } => None,
            TypedExprKindV1::Call {
                function: BuiltinScalarFunctionV1::NotBoolean,
                args,
            } => eval_lowered_for_test(&args[0], input).map(|v| !v),
            TypedExprKindV1::Call {
                function: BuiltinScalarFunctionV1::IsNullScalar,
                args,
            } => Some(eval_lowered_for_test(&args[0], input).is_none()),
            TypedExprKindV1::Call {
                function: BuiltinScalarFunctionV1::CoalesceBoolean,
                args,
            } => args
                .iter()
                .find_map(|arg| eval_lowered_for_test(arg, input)),
            other => panic!("unexpected truth predicate node: {other:?}"),
        }
    }

    let cases = [
        ("IS TRUE", [true, false, false]),
        ("IS FALSE", [false, true, false]),
        ("IS NOT TRUE", [false, true, true]),
        ("IS NOT FALSE", [true, false, true]),
        ("IS UNKNOWN", [false, false, true]),
        ("IS NOT UNKNOWN", [true, true, false]),
    ];
    for nullable in [false, true] {
        let mut catalog = scores_catalog();
        let column = &mut catalog.relation_schema.columns[1];
        column.logical_type = VelorixLogicalTypeV1::Bool;
        column.physical_arrow_type = ArrowPhysicalTypeV1::Boolean;
        column.nullable = nullable;
        refresh_catalog_fingerprint(&mut catalog);
        for (predicate, expected) in cases {
            let sql = format!("SELECT score {predicate} AS result FROM scores");
            let plan = validate_supported_typed_map_sql(&sql, &catalog).unwrap();
            assert_eq!(
                plan.projection[0].root.result_type,
                RuntimeScalarTypeV1::Boolean
            );
            assert!(!plan.projection[0].root.nullable);
            assert!(!plan.output_columns[0].nullable);
            let program: TypedExprProgramV1 =
                serde_json::from_slice(&serde_json::to_vec(&plan.projection[0]).unwrap()).unwrap();
            program.validate().unwrap();
            for (input, result) in [Some(true), Some(false), None].into_iter().zip(expected) {
                if input.is_some() || nullable {
                    assert_eq!(
                        eval_lowered_for_test(&program.root, input),
                        Some(result),
                        "{sql} {input:?}"
                    );
                }
            }
            for operand in ["NULL", "(NULL)", "((NULL))"] {
                let null_sql = format!("SELECT {operand} {predicate} AS result FROM scores");
                let null_plan = validate_supported_typed_map_sql(&null_sql, &catalog).unwrap();
                assert_eq!(
                    eval_lowered_for_test(&null_plan.projection[0].root, None),
                    Some(expected[2]),
                    "{null_sql}"
                );
                assert!(!null_plan.projection[0].root.nullable);
            }
            let cast_sql = format!("SELECT CAST(NULL AS BIGINT) {predicate} AS result FROM scores");
            assert!(
                validate_supported_typed_map_sql(&cast_sql, &catalog).is_err(),
                "{cast_sql}"
            );
        }
    }
    let catalog = scores_catalog();
    for (predicate, _) in cases {
        let sql = format!("SELECT score {predicate} AS result FROM scores");
        let err = validate_supported_typed_map_sql(&sql, &catalog).unwrap_err();
        assert!(
            err.to_string()
                .contains("Boolean truth predicate requires a Boolean operand"),
            "{sql}: {err}"
        );
    }
}

#[test]
fn filter_project_key_contract_routes_bag_output_to_typed_map() {
    let mut catalog = scores_catalog();
    catalog.incremental_adapter.adapter_id = CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into();
    let sql = "select user_id, score from scores where score > 0";
    let keyed = scores_projection_output_schema();
    let direct = lower_supported_filter_project_sql_to_logical_plan(sql, &catalog, &keyed)
        .expect("matching keyed output admits filter/project");
    let routed = lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &keyed)
        .expect("common planner admits matching keyed output");
    assert!(matches!(
        &routed.execution,
        VelorixLogicalViewExecutionV1::FilterProject { .. }
    ));
    assert_eq!(routed, direct);
    let mut bag = keyed.clone();
    bag.primary_key.clear();
    assert!(matches!(
        lower_supported_filter_project_sql_to_logical_plan(sql, &catalog, &bag),
        Err(ViewPlanError::UnsupportedShape { .. })
    ));
    let routed = lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &bag)
        .expect("keyless bag must use native typed map");
    assert!(matches!(
        &routed.execution,
        VelorixLogicalViewExecutionV1::TypedMap { .. }
    ));
    validate_logical_view_plan(&routed).expect("typed-map DAG remains valid");
    let mut bad = keyed.clone();
    bad.columns[0].data_type = SqlDataType::Int64;
    assert!(
        lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &bad).is_err()
    );
    bad = keyed;
    bad.columns[0].nullable = true;
    assert!(lower_supported_sql_to_logical_plan(sql, &[catalog], &bad).is_err());
}

#[test]
fn generic_dag_binds_anonymous_union_aggregate_and_rejects_forgery() {
    use velorix_core::view_plan::generic_dag::{
        infer_generic_dag_output_columns, lower_native_dag_to_logical_plan, plan_generic_dag,
        validate_generic_dag_binding, validate_native_dag_runtime_binding, GenericDagNodeKindV1,
    };
    let mut catalog = scores_catalog();
    catalog.relation_schema.relation_id = "t".into();
    catalog.relation_schema.relation_name = "t".into();
    catalog.datafusion_registration.name = "t".into();
    catalog.incremental_relation.relation_id = "t".into();
    catalog.relation_schema.columns[1].column_id = "a".into();
    catalog.relation_schema.columns[1].name = "a".into();
    refresh_catalog_fingerprint(&mut catalog);
    let catalogs = [catalog];
    let mut output = scores_output_schema();
    output.columns = vec![ColumnSchema {
        name: "COUNT(*)".into(),
        data_type: SqlDataType::Int64,
        nullable: false,
    }];
    output.primary_key.clear();
    let sql = "SELECT COUNT(*) FROM (\n    SELECT a from t\n    UNION ALL\n    SELECT a from t\n)";
    let plan = plan_generic_dag(sql, &catalogs, &output).unwrap();
    assert_eq!(
        infer_generic_dag_output_columns(sql, &catalogs).unwrap(),
        output.columns
    );
    let logical = lower_native_dag_to_logical_plan(sql, &catalogs, &output).unwrap();
    validate_logical_view_plan(&logical).unwrap();
    validate_native_dag_runtime_binding(&logical, &catalogs, &output).unwrap();
    assert!(matches!(
        &logical.execution,
        VelorixLogicalViewExecutionV1::NativeDag { .. }
    ));
    assert_eq!(logical.input_relations.len(), 1);
    assert_eq!(logical.view_sql, sql);
    assert_eq!(
        logical
            .execution_implementation
            .as_ref()
            .unwrap()
            .state_codec_id,
        velorix_core::view_plan::NATIVE_DAG_STATE_CODEC_V1
    );
    assert_eq!(
        logical
            .execution_implementation
            .as_ref()
            .unwrap()
            .input_fanout_protocol_id
            .as_deref(),
        Some(velorix_core::view_plan::NATIVE_DAG_INPUT_FANOUT_PROTOCOL_V1)
    );
    assert_eq!(
        logical.operator_dag_contract.operators.len(),
        logical.nodes.len()
    );
    assert_eq!(
        logical.operator_dag_contract.edges.len() + 1,
        logical.nodes.len()
    );
    let mut wrong_output = output.clone();
    wrong_output.schema_fingerprint.push_str("-wrong");
    assert!(validate_native_dag_runtime_binding(&logical, &catalogs, &wrong_output).is_err());
    let mut forged_logical = logical.clone();
    let generic = forged_logical
        .nodes
        .iter_mut()
        .find_map(|node| match node {
            VelorixLogicalViewPlanNodeV1::GenericOperator { inputs, .. } if !inputs.is_empty() => {
                Some(inputs)
            }
            _ => None,
        })
        .unwrap();
    generic[0].fields[0].data_type = SqlDataType::Float64;
    forged_logical.plan_hash = Some(logical_view_plan_hash(&forged_logical).unwrap());
    assert!(validate_logical_view_plan(&forged_logical).is_err());
    assert_eq!(plan.view_sql, sql);
    assert_eq!(plan.input_relations.len(), 1);
    assert_eq!(plan.input_relations[0].relation_id, "t");
    assert_eq!(
        plan.nodes
            .iter()
            .filter(|n| matches!(&n.kind, GenericDagNodeKindV1::Scan { .. }))
            .count(),
        2
    );
    assert_eq!(
        plan.nodes
            .iter()
            .filter(|n| matches!(&n.kind, GenericDagNodeKindV1::UnionAll { .. }))
            .count(),
        1
    );
    assert_eq!(
        plan.nodes
            .iter()
            .filter(|n| matches!(&n.kind, GenericDagNodeKindV1::Aggregate { .. }))
            .count(),
        1
    );
    validate_generic_dag_binding(&plan, sql, &catalogs, &output).unwrap();
    let mut bad_header = plan.clone();
    bad_header.schema_version = 0;
    let error =
        validate_generic_dag_binding(&bad_header, "SELECT (", &catalogs, &output).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unsupported generic DAG schema version"),
        "{error}"
    );
    let mut bad_outer = logical.clone();
    bad_outer.plan_version = 0;
    bad_outer.view_sql = "SELECT (".into();
    let error = validate_logical_view_plan(&bad_outer).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unsupported logical view plan version"),
        "{error}"
    );
    let mut bad_runtime = logical.clone();
    bad_runtime.view_sql = "SELECT (".into();
    let mut wrong_output = output.clone();
    wrong_output.schema_fingerprint.push_str("-wrong");
    let error =
        validate_native_dag_runtime_binding(&bad_runtime, &catalogs, &wrong_output).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("runtime inputs or output differ"),
        "{error}"
    );
    let mut forged = plan.clone();
    let union = forged
        .nodes
        .iter_mut()
        .find(|n| matches!(&n.kind, GenericDagNodeKindV1::UnionAll { .. }))
        .unwrap();
    let GenericDagNodeKindV1::UnionAll { inputs } = &mut union.kind else {
        unreachable!()
    };
    inputs[0] = "other".into();
    assert!(validate_generic_dag_binding(&forged, sql, &catalogs, &output).is_err());
    let mut forged = plan.clone();
    forged.input_relations[0].schema_fingerprint = "forged".into();
    assert!(validate_generic_dag_binding(&forged, sql, &catalogs, &output).is_err());
    let mut forged = plan.clone();
    forged.nodes[0].fields[0].data_type = SqlDataType::Float64;
    assert!(validate_generic_dag_binding(&forged, sql, &catalogs, &output).is_err());
    assert!(
        validate_generic_dag_binding(&plan, "SELECT COUNT(*) FROM t", &catalogs, &output).is_err()
    );

    let mut projection = output.clone();
    projection.columns = vec![ColumnSchema {
        name: "a".into(),
        data_type: SqlDataType::Int64,
        nullable: false,
    }];
    for valid in [
        "SELECT a FROM (SELECT a FROM (SELECT a FROM t))",
        "SELECT d.a FROM (SELECT a FROM (SELECT a FROM t)) d WHERE d.a > 0",
        "SELECT \"d\".a FROM (SELECT a FROM t) AS \"d\"",
        "SELECT \"d\".a FROM (SELECT a FROM t) D",
        "SELECT \"D\".a FROM (SELECT a FROM t) AS \"D\"",
        "SELECT \"a\" FROM \"t\"",
        "SELECT A FROM T",
    ] {
        let plan = plan_generic_dag(valid, &catalogs, &projection)
            .unwrap_or_else(|error| panic!("{valid}: {error}"));
        validate_generic_dag_binding(&plan, valid, &catalogs, &projection).unwrap();
    }
    let mut grouped = output.clone();
    grouped.columns = vec![
        ColumnSchema {
            name: "a".into(),
            data_type: SqlDataType::Int64,
            nullable: false,
        },
        ColumnSchema {
            name: "n".into(),
            data_type: SqlDataType::Int64,
            nullable: false,
        },
    ];
    let grouped_sql =
        "SELECT a, COUNT(*) AS n FROM (SELECT a FROM t UNION ALL SELECT a FROM t) GROUP BY a";
    let grouped_plan = plan_generic_dag(grouped_sql, &catalogs, &grouped).unwrap();
    validate_generic_dag_binding(&grouped_plan, grouped_sql, &catalogs, &grouped).unwrap();
    for invalid in [
        "SELECT t.a FROM (SELECT a FROM t)",
        "SELECT node_0.a FROM (SELECT a FROM t)",
        "SELECT missing.a FROM (SELECT a FROM t) d",
        "SELECT a FROM (SELECT a, a FROM t)",
        "SELECT a FROM (SELECT a FROM t UNION SELECT a FROM t)",
        "SELECT \"D\".a FROM (SELECT a FROM t) D",
        "SELECT D.a FROM (SELECT a FROM t) AS \"D\"",
        "SELECT a FROM \"T\"",
        "SELECT \"A\" FROM t",
    ] {
        assert!(
            plan_generic_dag(invalid, &catalogs, &projection).is_err(),
            "{invalid}"
        );
    }
    let mut named = projection.clone();
    named.columns[0].name = "k".into();
    assert!(plan_generic_dag("SELECT a AS K FROM t", &catalogs, &named).is_ok());
    assert!(plan_generic_dag("SELECT a AS \"K\" FROM t", &catalogs, &named).is_err());
    named.columns[0].name = "K".into();
    assert!(plan_generic_dag("SELECT a AS \"K\" FROM t", &catalogs, &named).is_ok());
}

#[test]
fn generic_dag_orders_projected_aggregate_aliases_and_attests_every_key() {
    use velorix_core::view_plan::{
        generic_dag::{
            infer_generic_dag_output_columns, lower_native_dag_to_logical_plan, plan_generic_dag,
            validate_generic_dag_binding,
        },
        OutputSortKey,
    };

    let catalogs = [scores_catalog()];
    let body =
        r#"SELECT user_id, SUM(score) AS "Total", COUNT(*) AS n FROM scores GROUP BY user_id"#;
    let sql = format!(r#"{body} ORDER BY "Total" DESC NULLS LAST, 3 ASC NULLS FIRST, USER_ID"#);
    let mut output = scores_output_schema();
    output.primary_key.clear();
    output.columns = infer_generic_dag_output_columns(&sql, &catalogs).unwrap();
    let plan = plan_generic_dag(&sql, &catalogs, &output).unwrap();
    assert_eq!(
        plan.output_order,
        [
            OutputSortKey {
                column: "Total".into(),
                descending: true,
                nulls_first: false,
            },
            OutputSortKey {
                column: "n".into(),
                descending: false,
                nulls_first: true,
            },
            OutputSortKey {
                column: "user_id".into(),
                descending: false,
                nulls_first: false,
            },
        ]
    );
    let mut unordered = plan_generic_dag(body, &catalogs, &output).unwrap();
    assert!(unordered.output_order.is_empty());
    assert_eq!(unordered.nodes, plan.nodes);
    unordered.output_order.clone_from(&plan.output_order);
    assert!(validate_generic_dag_binding(&unordered, body, &catalogs, &output).is_err());
    let logical = lower_native_dag_to_logical_plan(&sql, &catalogs, &output).unwrap();
    validate_logical_view_plan(&logical).unwrap();
    for mutation in 0..5 {
        let mut forged = logical.clone();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &mut forged.execution else {
            panic!("expected a native DAG");
        };
        match mutation {
            0 => plan.output_order.clear(),
            1 => plan.output_order[0].column = "n".into(),
            2 => plan.output_order[0].descending = false,
            3 => plan.output_order[0].nulls_first = true,
            _ => plan.output_order.swap(0, 1),
        }
        assert!(validate_generic_dag_binding(plan, &sql, &catalogs, &output).is_err());
        forged.plan_hash = Some(logical_view_plan_hash(&forged).unwrap());
        assert!(validate_logical_view_plan(&forged).is_err());
    }
    let repeated = format!("{body} ORDER BY SUM(score) DESC");
    let order = plan_generic_dag(&repeated, &catalogs, &output)
        .unwrap()
        .output_order;
    assert_eq!(order[0].column, "Total");
    assert!(order[0].descending && order[0].nulls_first);
}

#[test]
fn generic_dag_orders_final_union_and_qualified_join_projection_only() {
    use velorix_core::view_plan::generic_dag::{
        bind_output_order, infer_generic_dag_output_columns, plan_generic_dag,
    };

    let catalogs = [scores_catalog()];
    let sql = "SELECT user_id AS k, score AS v FROM scores UNION ALL \
               SELECT user_id, score FROM scores ORDER BY 2 DESC, k";
    let mut output = scores_projection_output_schema();
    output.primary_key.clear();
    output.columns = infer_generic_dag_output_columns(sql, &catalogs).unwrap();
    let plan = plan_generic_dag(sql, &catalogs, &output).unwrap();
    assert_eq!(plan.output_order[0].column, "v");
    assert_eq!(plan.output_order[1].column, "k");
    assert!(bind_output_order(&sql.replace("2 DESC", "score"), &output.columns).is_err());
    let qualified =
        "SELECT s.user_id AS k, score AS v FROM scores s ORDER BY s.score DESC, user_id";
    let direct = plan_generic_dag(qualified, &catalogs, &output).unwrap();
    assert_eq!(direct.output_order, plan.output_order);
    assert!(bind_output_order(
        &qualified.replace("s.score", "scores.score"),
        &output.columns
    )
    .is_err());
    assert!(bind_output_order(
        "SELECT user_id, score FROM scores ORDER BY v",
        &output.columns
    )
    .is_err());

    // The runtime plans the join. Core rebinds its SQL without flattening
    // left and right references to the same unqualified name.
    let join = "SELECT l.user_id AS k, r.score AS v FROM scores l \
                JOIN scores r ON l.user_id = r.user_id";
    for keys in ["r.score DESC, k", "V DESC, l.user_id", "2 DESC, 1"] {
        let order = bind_output_order(&format!("{join} ORDER BY {keys}"), &output.columns).unwrap();
        assert_eq!(order, plan.output_order);
    }
    for key in ["l.score", "r.user_id", "missing.score", "r.v", "score"] {
        assert!(bind_output_order(&format!("{join} ORDER BY {key}"), &output.columns).is_err());
    }
    let window = "SELECT user_id AS k, ROW_NUMBER() OVER (ORDER BY score) AS v FROM scores";
    assert!(bind_output_order(window, &output.columns)
        .unwrap()
        .is_empty());
}

#[test]
fn generic_dag_rejects_hidden_ambiguous_nested_and_unorderable_keys() {
    use velorix_core::view_plan::generic_dag::{
        bind_output_order, infer_generic_dag_output_columns,
    };

    let catalogs = [scores_catalog()];
    for sql in [
        "SELECT score FROM scores WHERE user_id = 'a' ORDER BY user_id",
        "SELECT score AS a, score AS b FROM scores ORDER BY score",
        "SELECT score AS a, user_id AS A FROM scores ORDER BY a",
        "SELECT score AS \"Mixed\" FROM scores ORDER BY Mixed",
        "SELECT user_id FROM scores GROUP BY user_id ORDER BY SUM(score)",
        "SELECT score FROM scores ORDER BY score + 1",
        "SELECT score FROM scores ORDER BY 0",
        "SELECT score FROM scores ORDER BY -1",
        "SELECT score FROM scores ORDER BY 1.5",
        "SELECT score FROM scores ORDER BY 2",
        "SELECT score FROM scores ORDER BY 18446744073709551616",
        "SELECT score FROM scores ORDER BY 1 LIMIT 1",
        "SELECT score FROM scores ORDER BY 1 OFFSET 1",
        "SELECT score FROM scores ORDER BY 1 FETCH FIRST 1 ROW ONLY",
        "SELECT score FROM (SELECT score FROM scores ORDER BY 1) t ORDER BY score",
        "SELECT score FROM scores UNION ALL (SELECT score FROM scores ORDER BY score)",
    ] {
        assert!(
            infer_generic_dag_output_columns(sql, &catalogs).is_err(),
            "{sql}"
        );
    }
    let mut columns = scores_distinct_score_output_schema().columns;
    assert!(
        bind_output_order("SELECT score FROM scores LIMIT 0", &columns)
            .unwrap()
            .is_empty()
    );
    assert!(bind_output_order("SELECT score FROM scores LIMIT 0.5", &columns).is_err());
    assert_eq!(
        bind_output_order(
            "SELECT score FROM scores ORDER BY score DESC LIMIT 3 OFFSET 1",
            &columns
        )
        .unwrap()[0]
            .column,
        "score"
    );
    for sql in [
        "SELECT score FROM (SELECT score FROM scores ORDER BY score) t",
        "SELECT score FROM (VALUES (1), (2) ORDER BY 1) t(score)",
        "WITH t AS (SELECT score FROM scores ORDER BY score) SELECT score FROM t",
        "SELECT score FROM scores WHERE score IN (SELECT score FROM scores ORDER BY 1)",
        "SELECT score FROM (SELECT score FROM scores LIMIT 2) t ORDER BY 1",
    ] {
        assert!(bind_output_order(sql, &columns).is_err(), "{sql}");
    }
    for ty in [
        SqlDataType::Null,
        SqlDataType::Decimal {
            precision: 39,
            scale: 2,
        },
        SqlDataType::Binary { length: 8 },
        SqlDataType::Array {
            element_type: Box::new(SqlDataType::Int64),
        },
    ] {
        columns[0].data_type = ty;
        assert!(bind_output_order("SELECT score FROM scores ORDER BY 1", &columns).is_err());
    }
}

#[test]
fn generic_dag_values_source_binds_alias_bag_null_and_source_free() {
    use velorix_core::view_plan::generic_dag::{
        generic_dag_is_source_free, infer_generic_dag_output_columns,
        lower_native_dag_to_logical_plan, validate_generic_dag_binding, GenericDagNodeKindV1,
    };
    let sql = "SELECT COUNT(t.x) AS n FROM (VALUES (1, 'a'), (1, 'a'), (NULL, 'b')) AS t(x, y)";
    let mut output = scores_output_schema();
    output.primary_key.clear();
    output.columns = infer_generic_dag_output_columns(sql, &[]).unwrap();
    let logical = lower_native_dag_to_logical_plan(sql, &[], &output).unwrap();
    validate_logical_view_plan(&logical).unwrap();
    let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
        panic!("expected native DAG");
    };
    assert!(generic_dag_is_source_free(plan));
    validate_generic_dag_binding(plan, sql, &[], &output).unwrap();
    let values = plan
        .nodes
        .iter()
        .find_map(|node| match &node.kind {
            GenericDagNodeKindV1::Values { rows } => Some((node, rows)),
            _ => None,
        })
        .unwrap();
    assert_eq!(values.1.len(), 3);
    assert_eq!(values.1[0], values.1[1]);
    assert!(values.0.fields[0].nullable);
    assert!(!values.0.fields[1].nullable);
    let mut forged = logical.clone();
    if let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &mut forged.execution {
        let node = plan
            .nodes
            .iter_mut()
            .find(|node| matches!(&node.kind, GenericDagNodeKindV1::Values { .. }))
            .unwrap();
        let GenericDagNodeKindV1::Values { rows } = &mut node.kind else {
            unreachable!()
        };
        rows.pop();
    }
    assert!(validate_logical_view_plan(&forged).is_err());
}

#[test]
fn generic_dag_source_free_aggregate_uses_one_implicit_row() {
    use velorix_core::view_plan::generic_dag::{
        generic_dag_is_source_free, infer_generic_dag_output_columns,
        lower_native_dag_to_logical_plan, validate_generic_dag_binding, GenericDagNodeKindV1,
    };
    let sql = "SELECT count(1 + 1) AS n, sum(2) AS total";
    assert!(velorix_core::view_plan::validate_supported_constant_sql(sql).is_err());
    let mut output = scores_output_schema();
    output.primary_key.clear();
    output.columns = infer_generic_dag_output_columns(sql, &[]).unwrap();
    assert_eq!(
        output
            .columns
            .iter()
            .map(|column| (column.name.as_str(), &column.data_type, column.nullable))
            .collect::<Vec<_>>(),
        vec![
            ("n", &SqlDataType::Int64, false),
            ("total", &SqlDataType::Int64, true),
        ]
    );
    let logical = lower_native_dag_to_logical_plan(sql, &[], &output).unwrap();
    validate_logical_view_plan(&logical).unwrap();
    let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
        panic!("expected native DAG");
    };
    assert!(generic_dag_is_source_free(plan));
    validate_generic_dag_binding(plan, sql, &[], &output).unwrap();
    let source = plan
        .nodes
        .iter()
        .find_map(|node| match &node.kind {
            GenericDagNodeKindV1::Values { rows } => Some(rows),
            _ => None,
        })
        .unwrap();
    assert_eq!(source.len(), 1);
    assert_eq!(source[0].len(), 1);
    assert!(infer_generic_dag_output_columns("SELECT count(random())", &[]).is_err());
    assert!(infer_generic_dag_output_columns("SELECT NULL", &[]).is_err());

    let derived_sql = "SELECT v.n FROM (SELECT 1 AS n UNION ALL SELECT 2) AS v";
    let mut derived_output = scores_output_schema();
    derived_output.primary_key.clear();
    derived_output.columns = infer_generic_dag_output_columns(derived_sql, &[]).unwrap();
    let derived = lower_native_dag_to_logical_plan(derived_sql, &[], &derived_output).unwrap();
    validate_logical_view_plan(&derived).unwrap();
    let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &derived.execution else {
        panic!("expected source-free derived native DAG");
    };
    assert!(generic_dag_is_source_free(plan));
    validate_generic_dag_binding(plan, derived_sql, &[], &derived_output).unwrap();

    let quoted_sql = "SELECT v.\"X\" FROM (SELECT 1 AS \"X\") AS v";
    let mut quoted_output = scores_output_schema();
    quoted_output.primary_key.clear();
    quoted_output.columns = infer_generic_dag_output_columns(quoted_sql, &[]).unwrap();
    let quoted = lower_native_dag_to_logical_plan(quoted_sql, &[], &quoted_output).unwrap();
    validate_logical_view_plan(&quoted).unwrap();
    assert!(
        infer_generic_dag_output_columns("SELECT v.x FROM (SELECT 1 AS \"X\") AS v", &[]).is_err()
    );
}

#[test]
fn generic_dag_values_rejects_bad_bindings_types_and_budget() {
    use velorix_core::view_plan::generic_dag::infer_generic_dag_output_columns;
    let columns = infer_generic_dag_output_columns(
        "SELECT v.\"X\" FROM (VALUES (CAST(1 AS BIGINT)), (CAST(NULL AS BIGINT))) AS v(\"X\")",
        &[],
    )
    .unwrap();
    assert_eq!(columns[0].name, "X");
    assert_eq!(columns[0].data_type, SqlDataType::Int64);
    assert!(columns[0].nullable);
    for sql in [
        "SELECT t.x FROM (VALUES (1, 2)) t(x)",
        "SELECT t.x FROM (VALUES (1, 2)) t(x, x)",
        "SELECT t.x FROM (VALUES (1), (1, 2)) t(x)",
        "SELECT t.x FROM (VALUES (NULL), (NULL)) t(x)",
        "SELECT t.x FROM (VALUES (1), ('a')) t(x)",
        "SELECT t.x FROM (VALUES (missing)) t(x)",
        "SELECT t.x FROM (VALUES (random())) t(x)",
        "SELECT missing.x FROM (VALUES (1)) t(x)",
        "SELECT v.\"X\" FROM (VALUES (1)) v(x)",
    ] {
        assert!(infer_generic_dag_output_columns(sql, &[]).is_err(), "{sql}");
    }
    let rows = std::iter::repeat_n("(1)", velorix_core::view_contract::MAX_SQL_TYPE_NODES + 1)
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!("SELECT COUNT(*) FROM (VALUES {rows}) t(x)");
    assert!(infer_generic_dag_output_columns(&sql, &[]).is_err());
}

#[test]
fn generic_dag_rejects_interval_literals_with_conflicting_fields() {
    use velorix_core::view_plan::generic_dag::infer_generic_dag_output_columns;
    for sql in [
        "SELECT interval '5 day' hour",
        "SELECT interval '5 day 1' hour",
    ] {
        assert!(infer_generic_dag_output_columns(sql, &[]).is_err(), "{sql}");
    }
}

#[test]
fn generic_dag_values_mixed_with_registered_relation_fails_closed() {
    use velorix_core::view_plan::generic_dag::infer_generic_dag_output_columns;
    let mut catalog = scores_catalog();
    catalog.relation_schema.relation_id = "t".into();
    catalog.relation_schema.relation_name = "t".into();
    catalog.datafusion_registration.name = "t".into();
    catalog.incremental_relation.relation_id = "t".into();
    catalog.relation_schema.columns[1].column_id = "a".into();
    catalog.relation_schema.columns[1].name = "a".into();
    refresh_catalog_fingerprint(&mut catalog);
    let sql = "SELECT a FROM t UNION ALL SELECT v.x AS a FROM (VALUES (1), (1)) v(x)";
    let error = infer_generic_dag_output_columns(sql, &[catalog]).unwrap_err();
    assert!(error
        .to_string()
        .contains("mixed registered relations and VALUES"));
}

#[test]
fn generic_dag_values_constant_expression_capability_matches_runtime() {
    use velorix_core::view_plan::generic_dag::infer_generic_dag_output_columns;
    use velorix_core::view_plan::validate_supported_constant_sql;

    // The existing standalone constant planner retains its own expression support.
    for sql in [
        "VALUES (vx_sign(1))",
        "VALUES (json_valid('{}'))",
        "VALUES (json_extract_string('{}', '$.a'))",
        "VALUES (CASE WHEN json_valid('{}') THEN 1.0 ELSE 0.0 END)",
        "VALUES (CASE WHEN true THEN CAST(2.0 AS DOUBLE) ELSE CAST(3.0 AS DOUBLE) END)",
    ] {
        assert!(validate_supported_constant_sql(sql).is_ok(), "{sql}");
    }
    for (sql, reason) in [
        ("SELECT SUM(x) FROM (VALUES (vx_sign(1))) t(x)", "UDF"),
        ("SELECT x FROM (VALUES (vx_sign(vx_sign(1)))) t(x)", "UDF"),
        ("SELECT x FROM (VALUES (json_valid('{}'))) t(x)", "JSON"),
        (
            "SELECT x FROM (VALUES (json_extract_string('{}', '$.a'))) t(x)",
            "JSON",
        ),
        (
            "SELECT x FROM (VALUES (CASE WHEN json_valid('{}') THEN 1 ELSE 0 END)) t(x)",
            "expression is outside the typed scalar contract",
        ),
        (
            "SELECT x FROM (VALUES (CASE WHEN json_valid('{}') THEN 1.0 ELSE 0.0 END)) t(x)",
            "JSON",
        ),
        (
            "SELECT x FROM (VALUES (CASE WHEN true THEN CAST(2 AS DOUBLE) ELSE CAST(3 AS DOUBLE) END)) t(x)",
            "expression is outside the typed scalar contract",
        ),
    ] {
        let error = infer_generic_dag_output_columns(sql, &[]).unwrap_err();
        assert!(error.to_string().contains(reason), "{sql}: {error}");
    }
    for sql in [
        "SELECT SUM(x) FROM (VALUES (1 + 2), (3)) t(x)",
        "SELECT x FROM (VALUES (CASE WHEN true THEN CAST(2.0 AS DOUBLE) ELSE CAST(3.0 AS DOUBLE) END)) t(x)",
        "SELECT x FROM (VALUES (CAST(1 AS BIGINT))) t(x)",
    ] {
        infer_generic_dag_output_columns(sql, &[])
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

#[test]
fn generic_dag_values_negative_int64_literals_bind_exactly() {
    use velorix_core::view_plan::generic_dag::{
        infer_generic_dag_output_columns, plan_generic_dag, validate_generic_dag_binding,
        GenericDagNodeKindV1,
    };
    use velorix_core::view_plan::{ScalarLiteralV1, TypedExprKindV1};
    let sql =
        "SELECT AVG(v) AS mean FROM (VALUES (9007199254740992), (1), (-9007199254740992)) AS x(v)";
    let mut output = scores_output_schema();
    output.primary_key.clear();
    output.columns = infer_generic_dag_output_columns(sql, &[]).unwrap();
    let plan = plan_generic_dag(sql, &[], &output).unwrap();
    validate_generic_dag_binding(&plan, sql, &[], &output).unwrap();
    let rows = plan
        .nodes
        .iter()
        .find_map(|node| match &node.kind {
            GenericDagNodeKindV1::Values { rows } => Some(rows),
            _ => None,
        })
        .unwrap();
    assert!(matches!(
        &rows[2][0].root.kind,
        TypedExprKindV1::Literal {
            value: ScalarLiteralV1::Int64(-9007199254740992)
        }
    ));
    assert!(infer_generic_dag_output_columns(
        "SELECT AVG(v) FROM (VALUES (-9223372036854775808), (1)) x(v)",
        &[]
    )
    .is_ok());
    assert!(infer_generic_dag_output_columns(
        "SELECT AVG(v) FROM (VALUES (-9223372036854775809)) x(v)",
        &[]
    )
    .is_err());
}

#[test]
fn source_free_negative_float_literals_fold_sign_without_runtime_arithmetic() {
    use velorix_core::view_plan::{
        validate_supported_constant_sql, RuntimeScalarTypeV1, ScalarLiteralV1, TypedExprKindV1,
    };

    for (sql, expected) in [
        ("SELECT -1.79e309 AS value", f64::NEG_INFINITY),
        ("SELECT -2.22e-309 AS value", -2.22e-309_f64),
        ("SELECT -1e-400 AS value", -0.0_f64),
    ] {
        let plan = validate_supported_constant_sql(sql).unwrap();
        let program = &plan.rows[0][0];
        assert_eq!(program.root.result_type, RuntimeScalarTypeV1::Float64);
        let literal = match &program.root.kind {
            TypedExprKindV1::Literal { value } => value,
            other => panic!("negative float literal was not folded: {other:?}"),
        };
        let ScalarLiteralV1::Float64 { canonical_bits } = literal else {
            panic!("negative float literal did not remain Float64: {sql}");
        };
        assert_eq!(
            f64::from_bits(*canonical_bits).to_bits(),
            expected.to_bits(),
            "{sql}"
        );
        program.validate().unwrap();
    }
}

#[test]
fn typed_log_binds_common_width_for_native_columns_and_rejects_stale_types() {
    use velorix_core::view_plan::{
        generic_dag::infer_generic_dag_output_columns, validate_supported_typed_map_plan,
        validate_supported_typed_map_sql,
    };
    let mut catalog = generic_adapter_catalog(scores_catalog());
    let column = &mut catalog.relation_schema.columns[1];
    column.logical_type = VelorixLogicalTypeV1::Float32;
    column.physical_arrow_type = ArrowPhysicalTypeV1::Float32;
    column.nullable = true;
    refresh_catalog_fingerprint(&mut catalog);
    let sql = "SELECT log(4, score) AS int_base, log(2.5, score) AS wide_base, \
               log(score, 10.9) AS wide_value, log(score, score) AS narrow, \
               log(score) AS unary_log, log(NULL, score) AS bare_base, \
               log(NULL::double, score) AS typed_base, log(score, NULL) AS bare_value FROM scores";
    let mut plan = validate_supported_typed_map_sql(sql, &catalog).unwrap();
    validate_supported_typed_map_plan(&plan).unwrap();
    let columns = infer_generic_dag_output_columns(sql, &[catalog]).unwrap();
    assert_eq!(columns, plan.output_columns);
    use SqlDataType::{Float32, Float64};
    let expected = [
        Float64, Float64, Float64, Float32, Float32, Float32, Float64, Float64,
    ];
    assert_eq!(columns.len(), expected.len());
    for (column, data_type) in columns.iter().zip(expected) {
        assert!(column.nullable);
        assert_eq!(column.data_type, data_type);
    }
    plan.projection[0].root.result_type = RuntimeScalarTypeV1::Float32;
    plan.output_columns[0].data_type = SqlDataType::Float32;
    assert!(validate_supported_typed_map_plan(&plan).is_err());
}

#[test]
fn generic_dag_bitwise_aggregates_bind_integer_widths_and_distinct() {
    use velorix_core::view_plan::generic_dag::{
        infer_generic_dag_output_columns, validate_native_dag_runtime_binding,
        GenericDagAggregateV1 as Agg, GenericDagNodeKindV1,
    };
    // DataFusion 55.1.0 aggregate.slt:273-309 exercises both bag and DISTINCT
    // inputs across signed and unsigned columns. XOR must distinguish the two.
    use ArrowPhysicalTypeV1 as P;
    use SqlDataType as S;
    use VelorixLogicalTypeV1 as L;
    for (logical, physical, expected) in [
        (L::Int8, P::Int8, S::Int8),
        (L::Int16, P::Int16, S::Int16),
        (L::Int32, P::Int32, S::Int32),
        (L::Int64, P::Int64, S::Int64),
        (L::UInt8, P::UInt8, S::UInt8),
        (L::UInt16, P::UInt16, S::UInt16),
        (L::UInt32, P::UInt32, S::UInt32),
        (L::UInt64, P::UInt64, S::UInt64),
    ] {
        let mut catalog = generic_adapter_catalog(scores_catalog());
        catalog.relation_schema.columns[1].logical_type = logical;
        catalog.relation_schema.columns[1].physical_arrow_type = physical;
        refresh_catalog_fingerprint(&mut catalog);
        let catalogs = [catalog];
        let sql = "SELECT bit_and(score), bit_or(score), bit_xor(score), \
                   bit_and(DISTINCT score), bit_or(DISTINCT score), bit_xor(DISTINCT score) \
                   FROM scores";
        let mut output = scores_output_schema();
        output.primary_key.clear();
        output.columns = infer_generic_dag_output_columns(sql, &catalogs).unwrap();
        assert_eq!(output.columns.len(), 6);
        assert!(output
            .columns
            .iter()
            .all(|field| field.data_type == expected && field.nullable));
        let logical = lower_supported_sql_to_logical_plan(sql, &catalogs, &output).unwrap();
        validate_native_dag_runtime_binding(&logical, &catalogs, &output).unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected native DAG");
        };
        let aggregates = plan
            .nodes
            .iter()
            .find_map(|node| match &node.kind {
                GenericDagNodeKindV1::Aggregate { aggregates, .. } => Some(aggregates),
                _ => None,
            })
            .unwrap();
        assert!(matches!(
            aggregates.as_slice(),
            [
                Agg::BitAnd {
                    distinct: false,
                    ..
                },
                Agg::BitOr {
                    distinct: false,
                    ..
                },
                Agg::BitXor {
                    distinct: false,
                    ..
                },
                Agg::BitAnd { distinct: true, .. },
                Agg::BitOr { distinct: true, .. },
                Agg::BitXor { distinct: true, .. },
            ]
        ));
    }
}

#[test]
fn generic_dag_bitwise_aggregates_bind_nullable_groups_and_reject_invalid_inputs() {
    use velorix_core::view_plan::generic_dag::{
        infer_generic_dag_output_columns, plan_generic_dag, validate_generic_dag_binding,
        GenericDagNodeKindV1,
    };
    let sql = "SELECT tag, BIT_AND(x) AS a, BIT_OR(x) AS b, BIT_XOR(DISTINCT x) AS c \
               FROM (VALUES ('A', 5), ('A', 5), ('B', CAST(NULL AS BIGINT))) t(tag, x) \
               GROUP BY tag";
    let mut output = scores_output_schema();
    output.primary_key.clear();
    output.columns = infer_generic_dag_output_columns(sql, &[]).unwrap();
    assert_eq!(output.columns[0].data_type, SqlDataType::Utf8);
    assert!(output.columns[1..]
        .iter()
        .all(|field| field.data_type == SqlDataType::Int64 && field.nullable));
    let mut plan = plan_generic_dag(sql, &[], &output).unwrap();
    validate_generic_dag_binding(&plan, sql, &[], &output).unwrap();
    for node in &mut plan.nodes {
        if let GenericDagNodeKindV1::Aggregate { aggregates, .. } = &mut node.kind {
            aggregates.swap(0, 2);
        }
    }
    assert!(validate_generic_dag_binding(&plan, sql, &[], &output).is_err());

    for sql in [
        "SELECT \"BIT_AND\"(1)",
        "SELECT other.bit_and(1)",
        "SELECT bit_and(true)",
        "SELECT bit_or('1')",
        "SELECT bit_xor(DISTINCT 1.5)",
        "SELECT bit_and(NULL)",
        "SELECT bit_or(*)",
        "SELECT bit_xor(1, 2)",
        "SELECT bit_or(missing) FROM (VALUES (1)) t(x)",
        "SELECT bit_and(1) FILTER (WHERE false)",
        "SELECT bit_or(DISTINCT 1) OVER ()",
        "SELECT bit_xor(x ORDER BY x) FROM (VALUES (1)) t(x)",
        "SELECT bit_and(1), sum(DISTINCT 1)",
    ] {
        assert!(infer_generic_dag_output_columns(sql, &[]).is_err(), "{sql}");
    }
}

#[test]
fn generic_dag_percentile_original_values_forms_bind_and_reject_forgery() {
    use velorix_core::view_plan::generic_dag::{
        infer_generic_dag_output_columns, plan_generic_dag, validate_generic_dag_binding,
        GenericDagAggregateV1, GenericDagNodeKindV1,
    };
    let cases = [
        ("select quantile_cont(col0, 0.75 order by col0) from values (1, 3), (2, 2), (3, 1) t(col0, col1);", false),
        ("select quantile_cont(col0, 0.75 order by col0 desc) from values (1, 3), (2, 2), (3, 1) t(col0, col1);", true),
        ("select quantile_cont(0.75 order by col0) from values (1, 3), (2, 2), (3, 1) t(col0, col1);", false),
        ("select quantile_cont(0.75 order by col0 desc) from values (1, 3), (2, 2), (3, 1) t(col0, col1);", true),
        ("select quantile_cont(0.75) within group (order by col0) from values (1), (2), (3) t(col0);", false),
    ];
    for (sql, expected_desc) in cases {
        let mut output = scores_output_schema();
        output.primary_key.clear();
        output.columns = infer_generic_dag_output_columns(sql, &[]).unwrap();
        assert_eq!(output.columns[0].data_type, SqlDataType::Float64);
        assert!(output.columns[0].nullable);
        let plan = plan_generic_dag(sql, &[], &output).unwrap();
        validate_generic_dag_binding(&plan, sql, &[], &output).unwrap();
        let mut bad = plan.clone();
        let aggregate = bad
            .nodes
            .iter_mut()
            .find_map(|node| match &mut node.kind {
                GenericDagNodeKindV1::Aggregate { aggregates, .. } => aggregates.first_mut(),
                _ => None,
            })
            .unwrap();
        let GenericDagAggregateV1::PercentileCont {
            percentile_bits,
            descending,
            ..
        } = aggregate
        else {
            panic!("expected percentile")
        };
        assert_eq!(*percentile_bits, 0.75_f64.to_bits());
        assert_eq!(*descending, expected_desc);
        *percentile_bits = 0.5_f64.to_bits();
        assert!(validate_generic_dag_binding(&bad, sql, &[], &output).is_err());
        let mut bad = plan.clone();
        let aggregate = bad
            .nodes
            .iter_mut()
            .find_map(|node| match &mut node.kind {
                GenericDagNodeKindV1::Aggregate { aggregates, .. } => aggregates.first_mut(),
                _ => None,
            })
            .unwrap();
        let GenericDagAggregateV1::PercentileCont { descending, .. } = aggregate else {
            unreachable!()
        };
        *descending = !*descending;
        assert!(validate_generic_dag_binding(&bad, sql, &[], &output).is_err());
        let mut wrong = output.clone();
        wrong.columns[0].data_type = SqlDataType::Int64;
        assert!(plan_generic_dag(sql, &[], &wrong).is_err());
    }
}

#[test]
fn generic_dag_percentile_type_matrix_group_where_and_fail_closed() {
    use velorix_core::view_plan::generic_dag::infer_generic_dag_output_columns;
    assert!(infer_generic_dag_output_columns(
        "SELECT quantile_cont(t.x, 0.5) FROM (VALUES (1)) t(x)",
        &[]
    )
    .is_ok());
    for (logical, physical, expected) in [
        (
            VelorixLogicalTypeV1::Int8,
            ArrowPhysicalTypeV1::Int8,
            SqlDataType::Float64,
        ),
        (
            VelorixLogicalTypeV1::Int16,
            ArrowPhysicalTypeV1::Int16,
            SqlDataType::Float64,
        ),
        (
            VelorixLogicalTypeV1::Int32,
            ArrowPhysicalTypeV1::Int32,
            SqlDataType::Float64,
        ),
        (
            VelorixLogicalTypeV1::Int64,
            ArrowPhysicalTypeV1::Int64,
            SqlDataType::Float64,
        ),
        (
            VelorixLogicalTypeV1::UInt8,
            ArrowPhysicalTypeV1::UInt8,
            SqlDataType::Float64,
        ),
        (
            VelorixLogicalTypeV1::UInt16,
            ArrowPhysicalTypeV1::UInt16,
            SqlDataType::Float64,
        ),
        (
            VelorixLogicalTypeV1::UInt32,
            ArrowPhysicalTypeV1::UInt32,
            SqlDataType::Float64,
        ),
        (
            VelorixLogicalTypeV1::UInt64,
            ArrowPhysicalTypeV1::UInt64,
            SqlDataType::Float64,
        ),
        (
            VelorixLogicalTypeV1::Float32,
            ArrowPhysicalTypeV1::Float32,
            SqlDataType::Float32,
        ),
        (
            VelorixLogicalTypeV1::Float64,
            ArrowPhysicalTypeV1::Float64,
            SqlDataType::Float64,
        ),
    ] {
        let mut catalog = scores_catalog();
        catalog.relation_schema.columns[1].logical_type = logical;
        catalog.relation_schema.columns[1].physical_arrow_type = physical;
        catalog.relation_schema.columns[1].nullable = true;
        refresh_catalog_fingerprint(&mut catalog);
        for sql in ["SELECT percentile_cont(score, 0) AS p FROM scores", "SELECT quantile_cont(1 ORDER BY score DESC) AS p FROM scores", "SELECT user_id, percentile_cont(score, 0.5) AS p FROM scores WHERE user_id = 'a' GROUP BY user_id"] {
            let columns = infer_generic_dag_output_columns(sql, &[catalog.clone()]).unwrap_or_else(|error| panic!("{sql}: {error}"));
            let output = columns.last().unwrap();
            assert_eq!(output.data_type, expected, "{sql}");
            assert!(output.nullable);
        }
    }
    for sql in [
        "SELECT quantile_cont(x, -0.1) FROM (VALUES (1)) t(x)",
        "SELECT quantile_cont(x, 1.01) FROM (VALUES (1)) t(x)",
        "SELECT quantile_cont(x, 1e999) FROM (VALUES (1)) t(x)",
        "SELECT quantile_cont(x, x) FROM (VALUES (1)) t(x)",
        "SELECT quantile_cont(x, 0.5 ORDER BY y) FROM (VALUES (1, 2)) t(x, y)",
        "SELECT quantile_cont(0.5 ORDER BY x, y) FROM (VALUES (1, 2)) t(x, y)",
        "SELECT quantile_cont(DISTINCT x, 0.5) FROM (VALUES (1)) t(x)",
        "SELECT quantile_cont(x, 0.5) FILTER (WHERE x > 0) FROM (VALUES (1)) t(x)",
        "SELECT quantile_cont(x, 0.5) OVER () FROM (VALUES (1)) t(x)",
        "SELECT quantile_cont(x, 0.5) FROM (VALUES ('a')) t(x)",
        "SELECT quantile_cont(x, 0.5) FROM (VALUES (true)) t(x)",
        "SELECT percentile_cont(+(1.01)) WITHIN GROUP (ORDER BY x NULLS FIRST) FROM (VALUES (1)) t(x)",
        "SELECT percentile_cont(x, 1 / 3) FROM (VALUES (1)) t(x)",
        "SELECT percentile_cont(x, CAST(0.5 AS DOUBLE)) FROM (VALUES (1)) t(x)",
    ] {
        assert!(infer_generic_dag_output_columns(sql, &[]).is_err(), "{sql}");
    }
}

#[test]
fn generic_dag_percentile_null_order_and_nested_literal_binding() {
    use velorix_core::view_plan::generic_dag::{
        infer_generic_dag_output_columns, plan_generic_dag, GenericDagAggregateV1,
        GenericDagNodeKindV1,
    };
    for (sql, expected_desc) in [
        ("SELECT percentile_cont(+((0.5))) WITHIN GROUP (ORDER BY x NULLS FIRST) FROM (VALUES (1), (NULL)) t(x)", false),
        ("SELECT quantile_cont(x, +((0.5)) ORDER BY x DESC NULLS LAST) FROM (VALUES (1), (NULL)) t(x)", true),
    ] {
        let mut output = scores_output_schema();
        output.primary_key.clear();
        output.columns = infer_generic_dag_output_columns(sql, &[]).unwrap();
        let plan = plan_generic_dag(sql, &[], &output).unwrap();
        let aggregate = plan.nodes.iter().find_map(|node| match &node.kind {
            GenericDagNodeKindV1::Aggregate { aggregates, .. } => aggregates.first(),
            _ => None,
        }).unwrap();
        let GenericDagAggregateV1::PercentileCont { percentile_bits, descending, .. } = aggregate else { panic!("expected percentile") };
        assert_eq!(*percentile_bits, 0.5_f64.to_bits());
        assert_eq!(*descending, expected_desc);
    }
}

#[test]
fn arrow_cast_admits_exact_supported_types_and_fails_closed_otherwise() {
    use velorix_core::view_plan::generic_dag::infer_generic_dag_output_columns;
    for (sql, expected) in [
        ("SELECT arrow_cast(1, 'Int64')", SqlDataType::Int64),
        ("SELECT arrow_cast(1, 'Int8')", SqlDataType::Int8),
        ("SELECT arrow_cast(1, 'Int16')", SqlDataType::Int16),
        ("SELECT arrow_cast(1, 'Int32')", SqlDataType::Int32),
        ("SELECT arrow_cast(1, 'UInt8')", SqlDataType::UInt8),
        ("SELECT arrow_cast(1, 'UInt16')", SqlDataType::UInt16),
        ("SELECT arrow_cast(1, 'UInt32')", SqlDataType::UInt32),
        ("SELECT arrow_cast(1, 'UInt64')", SqlDataType::UInt64),
        ("SELECT arrow_cast(1, 'Float32')", SqlDataType::Float32),
        ("SELECT arrow_cast(1.5, 'Float64')", SqlDataType::Float64),
        ("SELECT arrow_cast('ok', 'Utf8')", SqlDataType::Utf8),
        (
            "SELECT arrow_cast('2020-01-01', 'Date32')",
            SqlDataType::Date,
        ),
        ("SELECT CAST('2020-01-01' AS DATE)", SqlDataType::Date),
        (
            "SELECT arrow_cast('2020-09-08T12:00:00', 'Timestamp(ns)')",
            SqlDataType::Timestamp { timezone: None },
        ),
        (
            "SELECT arrow_cast('2020-09-08T12:00:00', 'Timestamp(Nanosecond, None)')",
            SqlDataType::Timestamp { timezone: None },
        ),
    ] {
        let columns = infer_generic_dag_output_columns(sql, &[])
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(columns.len(), 1, "{sql}");
        assert_eq!(columns[0].data_type, expected, "{sql}");
    }
    for rejected in [
        "SELECT arrow_cast('ok', 'Utf8View')",
        "SELECT arrow_cast(1.5, 'Float16')",
        "SELECT arrow_cast(2147483648, 'Int32')",
        "SELECT arrow_cast(-1, 'UInt64')",
        "SELECT arrow_cast(128, 'Int8')",
        "SELECT arrow_cast(1.25, 'Int16')",
        "SELECT arrow_cast(1e100, 'Float32')",
        "SELECT arrow_cast(1, 'Timestamp(ns)')",
        "SELECT arrow_cast(1, 2)",
        "SELECT arrow_cast(1)",
    ] {
        assert!(
            infer_generic_dag_output_columns(rejected, &[]).is_err(),
            "{rejected}"
        );
    }
}

#[test]
fn extract_accepts_quoted_supported_field_names_and_rejects_unknown() {
    use velorix_core::view_plan::generic_dag::infer_generic_dag_output_columns;
    for sql in [
        "SELECT EXTRACT('year' FROM TO_TIMESTAMP_SECONDS(0))",
        "SELECT EXTRACT('quarter' FROM TO_TIMESTAMP_SECONDS(0))",
        "SELECT EXTRACT('epoch' FROM TO_TIMESTAMP_SECONDS(0))",
        "SELECT EXTRACT('nanosecond' FROM TO_TIMESTAMP_SECONDS(0))",
    ] {
        let columns = infer_generic_dag_output_columns(sql, &[])
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(columns.len(), 1, "{sql}");
    }
    assert!(infer_generic_dag_output_columns(
        "SELECT EXTRACT('century' FROM TO_TIMESTAMP_SECONDS(0))",
        &[]
    )
    .is_err());
}

#[test]
fn date_bin_lowers_the_entire_signed_fixed_stride() {
    use velorix_core::view_plan::validate_supported_constant_sql;

    for (stride, expected) in [
        ("INTERVAL '1 day -23 hours 30 minutes'", 5_400_000_000_000),
        ("(INTERVAL '-1 day 25 hours')", 3_600_000_000_000),
        (
            "INTERVAL '23 hours 59 minutes 59 seconds'",
            86_399_000_000_000,
        ),
        ("'1 HOUR -30 minutes +5 us'", 1_800_000_005_000),
        ("INTERVAL '0.000000010 seconds'", 10),
        ("INTERVAL '1 second -0.5 milliseconds'", 999_500_000),
        ("INTERVAL '15' MINUTE", 900_000_000_000),
        ("INTERVAL '9223372036854775 us 807 ns'", i64::MAX),
    ] {
        let sql = format!("SELECT date_bin({stride}, timestamp '2023-01-01 18:18:18')");
        let plan = validate_supported_constant_sql(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let TypedExprKindV1::Call {
            function: BuiltinScalarFunctionV1::DateBinNanoseconds,
            args,
        } = &plan.rows[0][0].root.kind
        else {
            panic!("expected DATE_BIN: {sql}");
        };
        assert_eq!(
            args[0].kind,
            TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Int64(expected),
            },
            "{sql}"
        );
    }
}

#[test]
fn date_bin_rejects_nonpositive_incomplete_and_unrepresentable_strides() {
    use velorix_core::view_plan::validate_supported_constant_sql;

    for stride in [
        "INTERVAL '1 day -25 hours'",
        "'1 day -24 hours'",
        "(INTERVAL '-2 days 47 hours')",
        "INTERVAL '0' SECOND",
    ] {
        let sql = format!("SELECT date_bin({stride}, timestamp '2023-01-01 18:18:18')");
        let error = validate_supported_constant_sql(&sql).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("DATE_BIN stride must be greater than zero"),
            "{sql}: {error}"
        );
    }
    for stride in [
        "INTERVAL '1 day garbage'",
        "INTERVAL '1 day 3'",
        "'1 hour 2 months'",
        "INTERVAL '1 day 1 nanosecond extra'",
        "INTERVAL '1 second 0.1 ns'",
        "INTERVAL '9223372036854775 us 808 ns'",
        "INTERVAL '9223372036854775807 weeks'",
        "INTERVAL '1 day trailing' + INTERVAL '1 hour'",
    ] {
        let sql = format!("SELECT date_bin({stride}, timestamp '2023-01-01 18:18:18')");
        assert!(validate_supported_constant_sql(&sql).is_err(), "{sql}");
    }
}

#[test]
fn typed_string_literals_admit_date_and_timestamp_and_reject_others() {
    use velorix_core::view_plan::generic_dag::infer_generic_dag_output_columns;
    for (sql, expected) in [
        (
            "SELECT TIMESTAMP '2022-08-03 14:38:50Z'",
            SqlDataType::Timestamp { timezone: None },
        ),
        (
            "SELECT DATE_TRUNC('hour', TIMESTAMP '2000-01-01T01:01:01')",
            SqlDataType::Timestamp { timezone: None },
        ),
        (
            "SELECT DATE_PART('hour', TIMESTAMP '2000-01-01T01:01:01')",
            SqlDataType::Int32,
        ),
        (
            "SELECT CAST('2020-09-08T12:00:00Z' AS TIMESTAMP)",
            SqlDataType::Timestamp { timezone: None },
        ),
        (
            "SELECT DATE_TRUNC('hour', '2020-09-08T12:34:56'::timestamp)",
            SqlDataType::Timestamp { timezone: None },
        ),
        (
            "SELECT DATE_BIN('15 minutes', '2022-08-03 14:38:50Z', '1970-01-01T00:00:00Z')",
            SqlDataType::Timestamp { timezone: None },
        ),
        ("SELECT DATE '2024-01-27'", SqlDataType::Date),
    ] {
        let columns = infer_generic_dag_output_columns(sql, &[])
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(columns.len(), 1, "{sql}");
        assert_eq!(columns[0].data_type, expected, "{sql}");
    }
    for rejected in [
        "SELECT TIME '12:00:00'",
        "SELECT TIMESTAMPTZ '2000-01-01T01:01:01Z'",
        "SELECT DATE '1994-01-15' + INTERVAL '1' DAY",
    ] {
        assert!(
            infer_generic_dag_output_columns(rejected, &[]).is_err(),
            "{rejected}"
        );
    }
}

#[test]
fn temporal_join_admits_non_pk_keys_valid_until_and_horizon() {
    use velorix_core::view_plan::validate_supported_temporal_join_sql_with_options;

    let mk_col = |id: &str,
                  logical: VelorixLogicalTypeV1,
                  phys: ArrowPhysicalTypeV1,
                  nullable: bool,
                  ordinal: u32,
                  role: RelationSemanticRoleV1| RelationColumnV1 {
        column_id: id.to_string(),
        name: id.to_string(),
        logical_type: logical,
        physical_arrow_type: phys,
        nullable,
        ordinal,
        semantic_role: role,
    };
    let wrap_catalog = |id: &str, columns: Vec<RelationColumnV1>, et_col: &str| {
        let schema = VelorixRelationSchemaV1 {
            relation_id: id.to_string(),
            relation_name: id.to_string(),
            relation_version: "v1".to_string(),
            columns,
            primary_key_column_ids: Vec::new(), // non-PK join keys!
            weight_column_id: "delta".to_string(),
            allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
            event_time_column_id: Some(et_col.to_string()),
        };
        let fp = SchemaFingerprintV1::for_relation_schema(&schema).unwrap();
        VelorixRelationCatalogV1 {
            relation_source: VelorixRelationSourceV1::SourceRelation,
            schema_version: RELATION_SCHEMA_VERSION_V1,
            relation_schema: schema,
            schema_fingerprint: fp.clone(),
            datafusion_registration: DataFusionRegistrationV1 {
                name: id.to_string(),
                mode: DataFusionRegistrationModeV1::Table,
            },
            incremental_relation: IncrementalRelationBindingV1 {
                relation_id: id.to_string(),
                schema_fingerprint: fp,
            },
            incremental_adapter: IncrementalAdapterBindingV1 {
                adapter_id: CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.to_string(),
            },
        }
    };

    let left = wrap_catalog(
        "telemetry",
        vec![
            mk_col(
                "device_id",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                0,
                RelationSemanticRoleV1::Value,
            ),
            mk_col(
                "ts",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                1,
                RelationSemanticRoleV1::EventTime,
            ),
            mk_col(
                "v_out",
                VelorixLogicalTypeV1::Float64,
                ArrowPhysicalTypeV1::Float64,
                true,
                2,
                RelationSemanticRoleV1::Value,
            ),
            mk_col(
                "delta",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                3,
                RelationSemanticRoleV1::Weight,
            ),
        ],
        "ts",
    );
    let right_nullable_end = wrap_catalog(
        "tag_hist",
        vec![
            mk_col(
                "device_id",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                0,
                RelationSemanticRoleV1::Value,
            ),
            mk_col(
                "reg_ns",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                1,
                RelationSemanticRoleV1::EventTime,
            ),
            mk_col(
                "unreg_ns",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                true,
                2,
                RelationSemanticRoleV1::Value,
            ),
            mk_col(
                "plant_id",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                3,
                RelationSemanticRoleV1::Value,
            ),
            mk_col(
                "delta",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                4,
                RelationSemanticRoleV1::Weight,
            ),
        ],
        "reg_ns",
    );

    let sql_nullable = "SELECT l.device_id, l.ts, l.v_out, r.plant_id, r.reg_ns \
        FROM telemetry l ASOF JOIN tag_hist r \
        MATCH_CONDITION (r.reg_ns <= l.ts) \
        ON l.device_id = r.device_id \
        WHERE r.device_id IS NOT NULL AND (r.unreg_ns IS NULL OR l.ts < r.unreg_ns)";
    let plan = validate_supported_temporal_join_sql_with_options(
        sql_nullable,
        &[left.clone(), right_nullable_end.clone()],
        Some(60_000_000_000),
        2_000_000,
        2_000_000,
    )
    .expect("non-PK nullable valid-until ASOF join should admit");
    assert_eq!(
        plan.right_valid_until_column_id.as_deref(),
        Some("unreg_ns")
    );
    assert!(!plan.right_valid_until_zero_unbounded);
    assert_eq!(plan.correction_horizon_ns, Some(60_000_000_000));
    assert_eq!(plan.resource_contract.max_rows_per_side, 2_000_000);

    // Flipped arms & > form
    let sql_flipped = "SELECT l.device_id, l.ts, r.plant_id \
        FROM telemetry l ASOF JOIN tag_hist r \
        MATCH_CONDITION (l.ts >= r.reg_ns) \
        ON r.device_id = l.device_id \
        WHERE (r.unreg_ns > l.ts OR r.unreg_ns IS NULL) AND r.device_id IS NOT NULL";
    assert!(validate_supported_temporal_join_sql(
        sql_flipped,
        &[left.clone(), right_nullable_end.clone()]
    )
    .is_ok());

    // Zero-unbounded non-nullable Int64 end column
    let right_zero_end = wrap_catalog(
        "tag_hist",
        vec![
            mk_col(
                "device_id",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                0,
                RelationSemanticRoleV1::Value,
            ),
            mk_col(
                "reg_ns",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                1,
                RelationSemanticRoleV1::EventTime,
            ),
            mk_col(
                "unreg_ns",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                2,
                RelationSemanticRoleV1::Value,
            ),
            mk_col(
                "plant_id",
                VelorixLogicalTypeV1::Utf8,
                ArrowPhysicalTypeV1::Utf8,
                false,
                3,
                RelationSemanticRoleV1::Value,
            ),
            mk_col(
                "delta",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
                4,
                RelationSemanticRoleV1::Weight,
            ),
        ],
        "reg_ns",
    );
    let sql_zero = "SELECT l.device_id, l.ts, r.plant_id \
        FROM telemetry l ASOF JOIN tag_hist r \
        MATCH_CONDITION (r.reg_ns <= l.ts) \
        ON l.device_id = r.device_id \
        WHERE r.device_id IS NOT NULL AND (r.unreg_ns = 0 OR l.ts < r.unreg_ns)";
    let plan_zero =
        validate_supported_temporal_join_sql(sql_zero, &[left.clone(), right_zero_end.clone()])
            .expect("zero-unbounded valid-until ASOF join should admit");
    assert!(plan_zero.right_valid_until_zero_unbounded);
    assert_eq!(
        plan_zero.right_valid_until_column_id.as_deref(),
        Some("unreg_ns")
    );

    // Rejections
    assert!(
        validate_supported_temporal_join_sql(sql_nullable, &[left.clone(), right_zero_end])
            .is_err()
    );
    assert!(validate_supported_temporal_join_sql(
        sql_zero,
        &[left.clone(), right_nullable_end.clone()]
    )
    .is_err());
    assert!(validate_supported_temporal_join_sql_with_options(
        sql_nullable,
        &[left, right_nullable_end],
        Some(0),
        1_000_000,
        1_000_000,
    )
    .is_err());
}

mod source_free_df_projection {
    use super::*;
    use velorix_core::{
        view_contract::{stable_bytes_hash, MAX_SQL_TYPE_NESTING_DEPTH},
        view_plan::{
            build_source_free_df_projection,
            generic_dag::{
                build_native_dag_logical_plan, generic_dag_is_source_free,
                validate_generic_dag_binding, validate_native_dag_runtime_binding,
                GenericDagNodeKindV1 as Kind, GenericDagPlanV1,
            },
        },
    };

    const SQL: &str = "SELECT [1, 2] AS items";

    fn output(depth: usize) -> RelationSchema {
        let mut schema = scores_output_schema();
        schema.primary_key.clear();
        schema.columns = vec![ColumnSchema {
            name: "items".into(),
            data_type: (0..depth).fold(SqlDataType::Int64, |element_type, _| SqlDataType::Array {
                element_type: Box::new(element_type),
            }),
            nullable: false,
        }];
        schema
    }

    #[test]
    fn canonical_projection_binds_one_private_row_and_no_catalogs() {
        let output = output(1);
        let logical = build_source_free_df_projection(SQL, &output).unwrap();
        validate_native_dag_runtime_binding(&logical, &[], &output).unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, catalogs } = &logical.execution else {
            panic!("expected native DAG");
        };
        assert!(catalogs.is_empty() && generic_dag_is_source_free(plan));
        validate_generic_dag_binding(plan, SQL, &[], &output).unwrap();
        let [seed, project, sink] = plan.nodes.as_slice() else {
            panic!("expected only seed, projection and output");
        };
        let Kind::Values { rows } = &seed.kind else {
            panic!("expected private seed");
        };
        assert_eq!(seed.fields[0].name, "__empty_one");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].len(), 1);
        assert_eq!(
            rows[0][0].root.kind,
            TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Int64(1)
            }
        );
        let Kind::DataFusionProject {
            input,
            projection_sql,
            ..
        } = &project.kind
        else {
            panic!("expected DataFusion projection");
        };
        assert_eq!(input, &seed.node_id);
        assert_eq!(projection_sql, "[1, 2] AS items");
        assert!(matches!(&sink.kind, Kind::Output { input } if input == &project.node_id));
        assert_eq!(sink.node_id, plan.output_node_id);
        assert_eq!(project.fields[0].data_type, output.columns[0].data_type);
        assert_eq!(
            build_native_dag_logical_plan((**plan).clone(), vec![]).unwrap(),
            logical
        );
    }

    #[test]
    fn ordinary_scalar_sql_cannot_use_the_array_projection_path() {
        let scalar = output(0);
        let sql = "SELECT CAST(array_length([1, 2]) AS BIGINT) AS items";
        build_source_free_df_projection(sql, &scalar).unwrap();
        for sql in [
            "SELECT 1 AS items",
            "SELECT abs(-1) AS items",
            "SELECT 1 + 2 AS items",
            "SELECT length('array_length([1])') AS items",
            "SELECT 1 AS items /* [1] */",
        ] {
            let error = build_source_free_df_projection(sql, &scalar).unwrap_err();
            assert!(
                error.to_string().contains("requires an array"),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn rejects_open_expressions_and_non_projection_clauses() {
        let output = output(1);
        for sql in [
            "SELECT [__empty_one] AS items",
            "SELECT array_append([1], \"__empty_one\") AS items",
            "SELECT [t.x] AS items",
            "SELECT [$1] AS items",
            "SELECT [(SELECT 1)] AS items",
            "SELECT [count(*)] AS items",
            "SELECT [sum(1) OVER ()] AS items",
            "SELECT [1] AS items FROM t",
            "SELECT [1] AS items WHERE false",
            "SELECT DISTINCT [1] AS items",
            "SELECT [1] AS items GROUP BY 1",
            "SELECT [1] AS items ORDER BY 1",
            "SELECT [1] AS items LIMIT 1",
            "SELECT [1] AS items UNION ALL SELECT [2]",
            "SELECT [1] AS items; SELECT [2]",
        ] {
            let error = build_source_free_df_projection(sql, &output).unwrap_err();
            assert!(
                matches!(error, ViewPlanError::UnsupportedShape { .. }),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn rejects_expansion_even_nested_inside_an_array_expression() {
        let output = output(1);
        for expr in [
            "array_length(range(1000000000))",
            "array_length(array_range(1000000000))",
            "array_length(list_range(1000000000))",
            "array_length(generate_series(1, 1000000000))",
            "array_length(array_generate_series(1, 1000000000))",
            "array_length(list_generate_series(1, 1000000000))",
            "array_length(array_fill(1, 1000000000))",
            "array_length(list_fill(1, 1000000000))",
            "array_length(ARRAY_REPEAT(1, 1000000000))",
            "array_length(list_repeat(1, 1000000000))",
            "array_length(array_resize([1], 1000000000))",
            "array_length(list_resize([1], 1000000000))",
            "length(repeat('x', 1000000000))",
            "length(lpad('x', 1000000000))",
            "length(rpad('x', 1000000000))",
            "length(space(1000000000))",
        ] {
            let sql = format!("SELECT [{expr}] AS items");
            let error = build_source_free_df_projection(&sql, &output).unwrap_err();
            assert!(
                error.to_string().contains("closed scalar"),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn rejects_mismatched_keyed_and_over_depth_output() {
        let mut schema = output(1);
        for sql in ["SELECT [1] AS other", "SELECT [1] AS items, [2] AS more"] {
            assert!(
                build_source_free_df_projection(sql, &schema).is_err(),
                "{sql}"
            );
        }
        schema.primary_key.push("items".into());
        assert!(build_source_free_df_projection(SQL, &schema).is_err());

        let depth = MAX_SQL_TYPE_NESTING_DEPTH + 1;
        let sql = format!(
            "SELECT {}1{} AS items",
            "[".repeat(depth),
            "]".repeat(depth)
        );
        let error = build_source_free_df_projection(&sql, &output(depth)).unwrap_err();
        assert!(error.to_string().contains("data_type.depth"), "{error}");
    }

    #[test]
    fn rejects_rehashed_logical_edge_with_unchanged_execution() {
        let output = output(1);
        let mut logical = build_source_free_df_projection(SQL, &output).unwrap();
        let VelorixLogicalViewPlanNodeV1::GenericOperator { inputs, .. } = &mut logical.nodes[1]
        else {
            panic!("expected projection input");
        };
        inputs[0].fields[0].name = "other".into();
        logical.plan_hash = Some(logical_view_plan_hash(&logical).unwrap());
        assert!(validate_logical_view_plan(&logical).is_err());
        assert!(validate_native_dag_runtime_binding(&logical, &[], &output).is_err());
    }

    #[test]
    fn rejects_forged_bindings_even_with_fresh_hashes_and_matching_logical_nodes() {
        let output = output(1);
        let logical = build_source_free_df_projection(SQL, &output).unwrap();
        let reject = |mutate: fn(&mut GenericDagPlanV1)| {
            let mut forged = logical.clone();
            let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &mut forged.execution
            else {
                panic!("expected native DAG");
            };
            mutate(plan);
            forged.view_sql.clone_from(&plan.view_sql);
            plan.sql_hash = stable_bytes_hash(forged.view_sql.as_bytes());
            for (node, actual) in forged.nodes.iter_mut().zip(&plan.nodes) {
                if let VelorixLogicalViewPlanNodeV1::GenericOperator { node, .. } = node {
                    node.as_mut().clone_from(actual);
                }
            }
            assert!(validate_generic_dag_binding(plan, &forged.view_sql, &[], &output).is_err());
            assert!(build_native_dag_logical_plan((**plan).clone(), vec![]).is_err());
            forged.plan_hash = Some(logical_view_plan_hash(&forged).unwrap());
            assert!(validate_logical_view_plan(&forged).is_err());
            assert!(validate_native_dag_runtime_binding(&forged, &[], &output).is_err());
        };
        reject(|plan| plan.view_sql = "SELECT [3, 4] AS items".into());
        reject(|plan| {
            let Kind::DataFusionProject { projection_sql, .. } = &mut plan.nodes[1].kind else {
                unreachable!()
            };
            *projection_sql = "[__empty_one] AS items".into();
        });
        reject(|plan| {
            let Kind::Values { rows } = &mut plan.nodes[0].kind else {
                unreachable!()
            };
            rows[0][0].root.kind = TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Int64(2),
            };
        });
        reject(|plan| {
            let Kind::Values { rows } = &mut plan.nodes[0].kind else {
                unreachable!()
            };
            rows.push(rows[0].clone());
        });
        reject(|plan| {
            let Kind::DataFusionProject { backend_id, .. } = &mut plan.nodes[1].kind else {
                unreachable!()
            };
            backend_id.push_str("-forged");
        });
        reject(|plan| plan.nodes[1].fields[0].nullable = true);
        reject(|plan| plan.output_node_id.clone_from(&plan.nodes[0].node_id));
    }
}

mod bound_array_scan {
    use super::*;
    use velorix_core::{
        view_contract::{catalog_input_relation_schema, stable_bytes_hash},
        view_plan::{
            generic_dag::{
                build_native_dag_logical_plan, validate_generic_dag_binding,
                validate_native_dag_runtime_binding, GenericDagAggregateOutputV1,
                GenericDagAggregateV1, GenericDagFieldIdV1, GenericDagFieldV1,
                GenericDagNodeKindV1 as Kind, GenericDagNodeV1, GenericDagPlanV1,
            },
            LogicalPlanRelationRef,
        },
    };

    const SQL: &str = "SELECT CAST(array_length(score) AS BIGINT) AS n FROM scores";
    const BACKEND: &str = "datafusion-56.0.0-stateless-physical-expr-v1";

    fn fixture(
        physical: ArrowPhysicalTypeV1,
        array_key: bool,
    ) -> (GenericDagPlanV1, VelorixRelationCatalogV1) {
        let mut catalog = generic_adapter_catalog(scores_catalog());
        let score = &mut catalog.relation_schema.columns[1];
        score.logical_type = VelorixLogicalTypeV1::Array {
            element_type: Box::new(VelorixLogicalTypeV1::Utf8),
        };
        score.physical_arrow_type = ArrowPhysicalTypeV1::List {
            element_type: Box::new(physical),
        };
        if array_key {
            catalog
                .relation_schema
                .primary_key_column_ids
                .push("score".into());
        }
        refresh_catalog_fingerprint(&mut catalog);
        let schema = catalog_input_relation_schema(&catalog).unwrap();
        let relation = LogicalPlanRelationRef {
            relation_id: schema.relation_id,
            relation_name: schema.relation_name,
            relation_version: schema.relation_version,
            schema_fingerprint: schema.schema_fingerprint,
        };
        let mut output = scores_output_schema();
        output.primary_key.clear();
        output.columns = vec![ColumnSchema {
            name: "n".into(),
            data_type: SqlDataType::Int64,
            nullable: true,
        }];
        let node = |id: &str, columns: &[ColumnSchema], kind| GenericDagNodeV1 {
            node_id: id.into(),
            fields: columns
                .iter()
                .enumerate()
                .map(|(ordinal, column)| GenericDagFieldV1 {
                    id: GenericDagFieldIdV1 {
                        node_id: id.into(),
                        ordinal: ordinal as u32,
                    },
                    name: column.name.clone(),
                    data_type: column.data_type.clone(),
                    nullable: column.nullable,
                    physical_arrow_type: None,
                })
                .collect(),
            kind,
        };
        let nodes = vec![
            node(
                "scan",
                &schema.columns,
                Kind::Scan {
                    relation: relation.clone(),
                    source_column_ids: vec!["user_id".into(), "score".into()],
                },
            ),
            node(
                "project",
                &output.columns,
                Kind::DataFusionProject {
                    input: "scan".into(),
                    backend_id: BACKEND.into(),
                    projection_sql: "CAST(array_length(score) AS BIGINT) AS n".into(),
                },
            ),
            node(
                "output",
                &output.columns,
                Kind::Output {
                    input: "project".into(),
                },
            ),
        ];
        let plan = GenericDagPlanV1 {
            schema_version: 1,
            view_sql: SQL.into(),
            sql_hash: stable_bytes_hash(SQL.as_bytes()),
            input_relations: vec![relation],
            output_schema: output,
            output_order: Vec::new(),
            output_node_id: "output".into(),
            nodes,
        };
        (plan, catalog)
    }

    #[track_caller]
    fn reject(plan: GenericDagPlanV1, catalog: &VelorixRelationCatalogV1) {
        let catalogs = std::slice::from_ref(catalog);
        assert!(validate_generic_dag_binding(&plan, SQL, catalogs, &plan.output_schema).is_err());
        assert!(build_native_dag_logical_plan(plan, catalogs.to_vec()).is_err());
    }

    #[test]
    fn runtime_dag_rebinds_order_even_when_the_stored_vector_is_empty() {
        use velorix_core::view_plan::generic_dag::bind_output_order;

        let (mut plan, catalog) = fixture(ArrowPhysicalTypeV1::Utf8, false);
        let catalogs = [catalog];
        let validate = |p: &GenericDagPlanV1| {
            validate_generic_dag_binding(p, &p.view_sql, &catalogs, &p.output_schema)
        };
        let sql = format!("{SQL} ORDER BY n DESC NULLS LAST");
        plan.output_order = bind_output_order(&sql, &plan.output_schema.columns).unwrap();
        assert!(validate(&plan).is_err());
        plan.view_sql = sql;
        plan.sql_hash = stable_bytes_hash(plan.view_sql.as_bytes());
        validate(&plan).unwrap();
        let mut forged = plan.clone();
        forged.output_order[0].nulls_first = true;
        assert!(validate(&forged).is_err());
        forged.output_order.clear();
        assert!(validate(&forged).is_err());
        for suffix in [" LIMIT 1", " LIMIT 0", " OFFSET 1"] {
            let mut limited = plan.clone();
            limited.view_sql.push_str(suffix);
            limited.sql_hash = stable_bytes_hash(limited.view_sql.as_bytes());
            assert!(validate(&limited).is_err(), "{suffix}");
        }
        forged.view_sql = SQL.replace("FROM scores", "FROM (SELECT * FROM scores ORDER BY 1) s");
        forged.sql_hash = stable_bytes_hash(forged.view_sql.as_bytes());
        assert!(validate(&forged).is_err());
    }

    #[test]
    fn list_scan_binds_only_the_stateless_projection_input() {
        let (plan, catalog) = fixture(ArrowPhysicalTypeV1::Utf8, false);
        let output = plan.output_schema.clone();
        let catalogs = [catalog];
        validate_generic_dag_binding(&plan, SQL, &catalogs, &output).unwrap();
        let mut logical = build_native_dag_logical_plan(plan, catalogs.to_vec()).unwrap();
        validate_native_dag_runtime_binding(&logical, &catalogs, &output).unwrap();
        let VelorixLogicalViewPlanNodeV1::GenericOperator { inputs, .. } = &mut logical.nodes[1]
        else {
            panic!("expected projection");
        };
        assert!(matches!(
            inputs[0].fields[1].data_type,
            SqlDataType::Array { .. }
        ));
        inputs[0].fields[1].physical_arrow_type = Some(ArrowPhysicalTypeV1::Utf8);
        logical.plan_hash = Some(logical_view_plan_hash(&logical).unwrap());
        assert!(validate_native_dag_runtime_binding(&logical, &catalogs, &output).is_err());
    }

    #[test]
    fn list_scan_requires_exact_catalog_layout_and_non_key_column() {
        for physical in [
            ArrowPhysicalTypeV1::LargeUtf8,
            ArrowPhysicalTypeV1::Utf8View,
        ] {
            let (plan, catalog) = fixture(physical, false);
            reject(plan, &catalog);
        }
        let (plan, catalog) = fixture(ArrowPhysicalTypeV1::Utf8, true);
        reject(plan, &catalog);
        let (plan, catalog) = fixture(ArrowPhysicalTypeV1::Utf8, false);
        let mut forged = plan.clone();
        forged.nodes[0].fields[1].physical_arrow_type = Some(ArrowPhysicalTypeV1::LargeUtf8);
        reject(forged, &catalog);
        let mut forged = plan.clone();
        forged.nodes[0].fields[1].nullable = true;
        reject(forged, &catalog);
        let mut forged = plan.clone();
        forged.nodes[0].fields[1].data_type = SqlDataType::Array {
            element_type: Box::new(SqlDataType::Int64),
        };
        reject(forged, &catalog);
        let mut forged = plan.clone();
        forged.input_relations[0].relation_name.push_str("_other");
        reject(forged, &catalog);
        let mut truncated = plan.clone();
        truncated.nodes[0].fields.truncate(1);
        let Kind::Scan {
            source_column_ids, ..
        } = &mut truncated.nodes[0].kind
        else {
            unreachable!()
        };
        source_column_ids.truncate(1);
        reject(truncated, &catalog);
        let mut forged = plan;
        let Kind::Scan {
            source_column_ids, ..
        } = &mut forged.nodes[0].kind
        else {
            unreachable!()
        };
        source_column_ids.swap(0, 1);
        reject(forged, &catalog);
    }

    #[test]
    fn lists_cannot_bypass_projection_or_reach_filters_aggregates_or_output() {
        let (plan, catalog) = fixture(ArrowPhysicalTypeV1::Utf8, false);
        let mut bypass = plan.clone();
        bypass.nodes[2].kind = Kind::Output {
            input: "scan".into(),
        };
        reject(bypass, &catalog);
        let mut keyed = plan.clone();
        keyed.output_schema.primary_key.push("n".into());
        reject(keyed, &catalog);
        let mut wrong_backend = plan.clone();
        let Kind::DataFusionProject { backend_id, .. } = &mut wrong_backend.nodes[1].kind else {
            unreachable!()
        };
        backend_id.push_str("-other");
        reject(wrong_backend, &catalog);
        let mut wrong_layout = plan.clone();
        wrong_layout.nodes[1].fields[0].physical_arrow_type = Some(ArrowPhysicalTypeV1::Utf8View);
        wrong_layout.nodes[2].fields[0].physical_arrow_type = Some(ArrowPhysicalTypeV1::Utf8View);
        reject(wrong_layout, &catalog);
        let mut terminal = plan.clone();
        let list = plan.nodes[0].fields[1].data_type.clone();
        terminal.nodes[1].fields[0].data_type = list.clone();
        terminal.nodes[2].fields[0].data_type = list.clone();
        terminal.output_schema.columns[0].data_type = list;
        reject(terminal, &catalog);
        let mut filtered = plan.clone();
        let mut filter = filtered.nodes[0].clone();
        filter.node_id = "filter".into();
        for field in &mut filter.fields {
            field.id.node_id.clone_from(&filter.node_id);
        }
        filter.kind = Kind::DataFusionFilter {
            input: "scan".into(),
            backend_id: BACKEND.into(),
            predicate_sql: "array_length(score) > 0".into(),
        };
        let Kind::DataFusionProject { input, .. } = &mut filtered.nodes[1].kind else {
            unreachable!()
        };
        *input = "filter".into();
        filtered.nodes.insert(1, filter);
        reject(filtered, &catalog);
        let mut aggregated = plan;
        aggregated.nodes[1].kind = Kind::Aggregate {
            input: "scan".into(),
            group_keys: vec![],
            aggregates: vec![GenericDagAggregateV1::Count {
                input: None,
                distinct: false,
            }],
            output: vec![GenericDagAggregateOutputV1::Aggregate { index: 0 }],
        };
        reject(aggregated, &catalog);
    }
}
