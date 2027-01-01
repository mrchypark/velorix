use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
};

use crate::materialized_view_runtime::expression_eval::{evaluate_typed_expr, RuntimeScalarValue};
pub(crate) use crate::materialized_view_runtime::scalar_aggregate_filter::ScalarAggregateFilterRuntime as ScalarAggregateFilterRuntimeAlias;
use arrow::{
    array::{Array, BooleanArray, Date32Array, Int64Array, StringArray, TimestampNanosecondArray},
    record_batch::RecordBatch,
    row::{RowConverter, SortField},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number as JsonNumber, Value};
use velorix_core::view_plan::RuntimeScalarTypeV1;
use velorix_core::{
    delta::{DeltaBatch, DeltaKey, DeltaRecord, DeltaValue},
    engine::{
        AggregateValueMode, EngineCheckpointPayload, IncrementalEngine, KeyedAggregateKernel,
        LogicalEpoch, PreparedKeyedAggregateEpoch,
    },
    native_operator::{
        NativeAggregateOperator, NativeAntiJoinOperator, NativeBinaryJoinOperator,
        NativeDeltaOperator, NativeFullJoinOperator, NativeLeftJoinOperator,
        NativeOperatorCheckpointV1, NativeOperatorEdgeV1, NativeOperatorError, NativeOperatorGraph,
        NativeOperatorGraphCheckpointV1, NativeOperatorInputV1, NativeOperatorStateV1,
        NativeProjectOperator, NativeSemiJoinOperator,
    },
    operator::{JoinInputSide, KeyedEquiJoin, OperatorError, PreparedKeyedEquiJoinEpoch},
    relation::{
        arrow_record_batches_to_key_latest_by_delta_batch,
        arrow_record_batches_to_key_multi_value_delta_batch,
        arrow_record_batches_to_key_nullable_value_delta_batch,
        arrow_record_batches_to_key_value_delta_batch,
        arrow_record_batches_to_key_value_delta_batch_skipping_null_values,
        validate_record_batch_matches_catalog, ArrowPhysicalTypeV1, KeyLatestByDeltaBatchInput,
        RelationColumnV1, RelationSemanticRoleV1, VelorixRelationCatalogV1,
        VelorixRelationSourceV1,
    },
    standing_program::{
        DurableStateRoot, EpochCommit, EpochIdempotencyKey, EventTimeStateObject,
        EventTimeStateRef, EventTimeStateRequest, InputEventTimeFrontier, MaterializedViewPage,
        RelationFrontier, RelationInputBatch, RelationInputEncodingV1, RuntimeCheckpoint,
        RuntimeCheckpointStatePayload, ScopedViewId, SnapshotPageRequest, StandingProgramIdentity,
        StandingProgramRuntime, StandingProgramRuntimeError, ViewFrontier, ViewOutputBatch,
        ViewOutputDelta,
    },
    view_contract::{
        catalog_input_relation_schema, stable_bytes_hash, RelationSchema, SqlDataType,
        SqlStructField, PUBLISHED_RELATION_DELTA_CODEC_V1,
    },
    view_plan::{
        lower_supported_analytic_row_number_sql_to_logical_plan,
        lower_supported_filter_project_sql_to_logical_plan,
        lower_supported_join_view_sql_to_logical_plan,
        lower_supported_latest_by_key_sql_to_logical_plan,
        lower_supported_semi_anti_join_sql_to_logical_plan, lower_supported_sql_to_logical_plan,
        lower_supported_three_input_inner_join_count_sql_to_logical_plan_with_policy,
        lower_supported_tumbling_window_sql_to_logical_plan_with_policy,
        lower_supported_view_sql_to_logical_plan, supported_join_key_codec_id,
        supported_join_view_plan_aggregate_outputs, supported_join_view_plan_is_self_join,
        supported_join_view_plan_is_singleton, supported_join_view_plan_key_pairs,
        supported_join_view_plan_predicates, supported_join_view_plan_right_value_column_ids,
        supported_view_plan_aggregate_outputs, supported_view_plan_group_keys,
        supported_view_plan_is_singleton, validate_logical_view_plan,
        validate_supported_analytic_row_number_sql, validate_supported_analytic_window_frame_sql,
        validate_supported_cross_join_sql, validate_supported_filter_project_sql,
        validate_supported_interval_join_sql, validate_supported_join_view_sql,
        validate_supported_latest_by_key_sql, validate_supported_recursive_cte_sql,
        validate_supported_scalar_aggregate_filter_sql, validate_supported_semi_anti_join_sql,
        validate_supported_tumbling_window_sql_with_policy, validate_supported_view_sql,
        AggregateOutputPredicate, AggregateOutputPredicateExpr, CanonicalI128V1, CrossJoinSideV1,
        JoinPredicateExpr, JoinRowPredicate, LateRowPolicy, LogicalPlanAggregateFunctionV1,
        LogicalPlanExecutionImplementationV1, LogicalPlanLatestByKeyFunctionV1, PredicateOp,
        RecursiveBasePredicateV1, RecursiveProjectionItemV1, RowPredicate, RowPredicateExpr,
        ScalarSubqueryComparisonOp, SupportedAggregateInputRelationSide, SupportedAggregateOutput,
        SupportedAnalyticRowNumberPlan, SupportedAnalyticWindowFramePlanV1,
        SupportedAnalyticWindowFunction, SupportedCrossJoinPlanV1, SupportedEventTimeWindowKind,
        SupportedFilterProjectPlan, SupportedIntervalJoinPlanV1, SupportedJoinKeyDomainV1,
        SupportedJoinKind, SupportedJoinViewPlan, SupportedLatestByKeyPlan,
        SupportedProjectionBinaryOp, SupportedProjectionExpr, SupportedRecursiveFixpointPlanV1,
        SupportedScalarAggregateFilterPlanV1, SupportedSemiAntiJoinKindV1,
        SupportedSemiAntiJoinProjectPlanV1, SupportedThreeInputInnerJoinCountPlanV1,
        SupportedTopKPlan, SupportedTumblingWindowPlan, SupportedViewPlan, TypedExprKindV1,
        TypedExprNodeV1, TypedExprProgramV1, VelorixLogicalViewExecutionV1,
        VelorixLogicalViewPlanNodeV1, VelorixLogicalViewPlanV1, WindowNavigationFunctionV1,
        COMPOSITE_PK_POSITIONAL_JSON_ARRAY_JOIN_KEY_CODEC_V1, LEFT_JOIN_INPUT_INSTANCE_ID_V1,
        RIGHT_JOIN_INPUT_INSTANCE_ID_V1, THREE_INPUT_LEGACY_SQL_ENCOUNTER_JOIN_ORDER_V1,
        THREE_INPUT_ROOT_FIXED_RIGHT_RELATION_ID_JOIN_ORDER_V1,
    },
};

pub use crate::runtime_contract::MATERIALIZED_VIEW_RUNTIME_NAME as CRATE_NAME;

mod analytic_row_number;
pub mod analytic_window_frame;
mod checkpoint_common;
mod cross_join;
pub mod datafusion_scalar_expr;
mod event_time_window;
mod exact_integer_avg;
mod exact_percentile;
pub mod expression_eval;
mod filter_project;
mod interval_join;
mod latest_by_key;
mod native_dag_engine;
mod native_dag_runtime;
mod output;
mod recursive_fixpoint;
mod resource_limits;
mod scalar_aggregate_filter;
mod semi_anti_join;
mod set_ops;
mod single_key_aggregate;
mod temporal_join;
mod three_input_join;
mod two_input_join;

pub use analytic_row_number::AnalyticRowNumberRuntime;
pub use cross_join::CrossJoinRuntime;
pub use event_time_window::TumblingEventTimeAggregateRuntime;
pub use filter_project::FilterProjectRuntime;
pub use interval_join::IntervalJoinRuntime;
pub use latest_by_key::LatestByKeyRuntime;
pub use recursive_fixpoint::RecursiveFixpointRuntime;
pub use resource_limits::RuntimeResourceLimits;
pub use semi_anti_join::TwoInputSemiAntiJoinRuntime;
pub use set_ops::materialized_output_timestamp_units;
pub use single_key_aggregate::SingleKeySumCountRuntime;
pub use temporal_join::TemporalJoinRuntime;
pub use three_input_join::ThreeInputInnerJoinCountRuntime;
pub use two_input_join::TwoInputJoinRuntime;

use checkpoint_common::*;
use output::{
    arrow_data_type, materialized_delta_page_batch, materialized_delta_refs_to_record_batch,
    materialized_delta_to_record_batch, materialized_generic_delta_page_batch,
    materialized_generic_delta_refs_to_record_batch, materialized_generic_delta_to_record_batch,
    materialized_presorted_delta_refs_to_record_batch, materialized_tumbling_delta_page_batch,
    materialized_tumbling_delta_to_record_batch, parse_decimal128,
};

const CHECKPOINT_PAYLOAD_SCHEMA_VERSION: u32 = 1;
const FILTER_PROJECT_RUNTIME_KIND: &str = "filter_project";
const SINGLE_KEY_SUM_COUNT_RUNTIME_KIND: &str = "single_key_sum_count";
const ANALYTIC_ROW_NUMBER_RUNTIME_KIND: &str = "analytic_row_number";
const JOIN_RUNTIME_KIND: &str = "two_input_join_sum_count";
const JOIN_COMMON_DAG_REFERENCE_RUNTIME_KIND: &str = "two_input_join_common_dag_reference_v1";
const LATEST_BY_KEY_RUNTIME_KIND: &str = "latest_by_key";
const TUMBLING_WINDOW_RUNTIME_KIND: &str = "tumbling_event_time_aggregate";
const JOIN_LEFT_VALUE_FIELD: &str = "__velorix_join_left_value";
const JOIN_RIGHT_VALUE_FIELD: &str = "__velorix_join_right_value";

type JoinOperator =
    KeyedEquiJoin<fn(&DeltaValue, &DeltaValue) -> Result<DeltaValue, OperatorError>>;

pub fn create_standing_runtime(
    identity: &StandingProgramIdentity,
    _catalog: &VelorixRelationCatalogV1,
    _input_schemas: &[RelationSchema],
    _output_schemas: &[RelationSchema],
) -> Result<Box<dyn StandingProgramRuntime + Send>, String> {
    let _ = identity;
    Err("materialized view runtime requires admitted SQL and logical plan metadata".to_string())
}

pub fn create_standing_runtime_with_sql(
    identity: &StandingProgramIdentity,
    catalog: &VelorixRelationCatalogV1,
    sql: &str,
    input_schemas: &[RelationSchema],
    output_schemas: &[RelationSchema],
) -> Result<Box<dyn StandingProgramRuntime + Send>, String> {
    create_standing_runtime_with_sql_and_catalogs(
        identity,
        std::slice::from_ref(catalog),
        sql,
        input_schemas,
        output_schemas,
    )
}

pub fn create_standing_runtime_with_sql_and_catalogs(
    identity: &StandingProgramIdentity,
    catalogs: &[VelorixRelationCatalogV1],
    sql: &str,
    input_schemas: &[RelationSchema],
    output_schemas: &[RelationSchema],
) -> Result<Box<dyn StandingProgramRuntime + Send>, String> {
    let output_schema =
        only_schema(output_schemas, "output_schemas").map_err(|error| error.to_string())?;
    let logical_plan = if catalogs.is_empty() {
        velorix_core::view_plan::reconstruct_source_free_plan(sql, &output_schema)
    } else {
        lower_supported_sql_to_logical_plan(sql, catalogs, &output_schema)
    }
    .map_err(|error| error.to_string())?;
    create_standing_runtime_with_logical_plan_and_catalogs(
        identity,
        catalogs,
        logical_plan,
        input_schemas,
        output_schemas,
    )
}

pub fn create_standing_runtime_with_logical_plan_and_catalogs(
    identity: &StandingProgramIdentity,
    catalogs: &[VelorixRelationCatalogV1],
    logical_plan: VelorixLogicalViewPlanV1,
    input_schemas: &[RelationSchema],
    output_schemas: &[RelationSchema],
) -> Result<Box<dyn StandingProgramRuntime + Send>, String> {
    create_standing_runtime_with_logical_plan_and_catalogs_with_limits(
        identity,
        catalogs,
        logical_plan,
        input_schemas,
        output_schemas,
        RuntimeResourceLimits::default(),
    )
}

/// Check the same attested Arrow DAG used by the runtime without initializing state.
pub fn validate_native_dag_capability(
    logical_plan: &VelorixLogicalViewPlanV1,
    catalogs: &[VelorixRelationCatalogV1],
    output_schema: &RelationSchema,
    limits: RuntimeResourceLimits,
) -> Result<(), String> {
    native_dag_engine::ArrowDag::from_attested_logical_plan(
        logical_plan,
        catalogs,
        output_schema,
        limits,
    )
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub fn create_standing_runtime_with_logical_plan_and_catalogs_with_limits(
    identity: &StandingProgramIdentity,
    catalogs: &[VelorixRelationCatalogV1],
    logical_plan: VelorixLogicalViewPlanV1,
    input_schemas: &[RelationSchema],
    output_schemas: &[RelationSchema],
    limits: RuntimeResourceLimits,
) -> Result<Box<dyn StandingProgramRuntime + Send>, String> {
    limits.validate().map_err(|error| error.to_string())?;
    let output_schema =
        only_schema(output_schemas, "output_schemas").map_err(|error| error.to_string())?;
    let sql = logical_plan.view_sql.clone();
    match &logical_plan.execution {
        VelorixLogicalViewExecutionV1::DataFusionScalar {
            backend_id,
            projection_sql,
            filter_sql,
            session_time_zone,
            output_schema: plan_output_schema,
            ..
        } => {
            let input_schema = only_schema(input_schemas, "input_schemas")
                .map_err(|error| error.to_string())?;
            if *plan_output_schema != output_schema {
                return Err("DataFusionScalar output schema mismatch".into());
            }
            datafusion_scalar_expr::DataFusionStatelessRuntime::new_from_plan(
                identity.clone(),
                (input_schema.clone(), catalogs.iter().find(|c| c.relation_schema.relation_id == input_schema.relation_id)),
                output_schema.clone(),
                backend_id,
                projection_sql.clone(),
                filter_sql.clone(),
                session_time_zone.clone(),
                limits,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::NativeDag { .. } => {
            native_dag_runtime::NativeDagRuntime::new_with_limits(
                identity.clone(), catalogs.to_vec(), input_schemas.to_vec(),
                output_schema.clone(), logical_plan, limits,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::Constant { .. }
        | VelorixLogicalViewExecutionV1::TypedMap { .. }
        | VelorixLogicalViewExecutionV1::Series { .. }
        | VelorixLogicalViewExecutionV1::UnionAll { .. } => {
            set_ops::SetOpsRuntime::new_with_limits(
                identity.clone(),
                catalogs.to_vec(),
                input_schemas.to_vec(),
                output_schema.clone(),
                logical_plan,
                limits,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::SingleKeySumCount { plan } => {
            let [catalog] = catalogs else {
                return Err(
                    "single-key sum/count runtime requires exactly one relation catalog"
                        .to_string(),
                );
            };
            SingleKeySumCountRuntime::new_with_logical_plan_and_limits(
                identity.clone(),
                catalog.clone(),
                only_schema(input_schemas, "input_schemas").map_err(|error| error.to_string())?,
                output_schema.clone(),
                sql,
                plan.clone(),
                logical_plan,
                limits,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::FilterProject { plan } => {
            let [catalog] = catalogs else {
                return Err(
                    "filter/project runtime requires exactly one relation catalog".to_string(),
                );
            };
            FilterProjectRuntime::new_with_logical_plan(
                identity.clone(),
                catalog.clone(),
                only_schema(input_schemas, "input_schemas").map_err(|error| error.to_string())?,
                output_schema.clone(),
                sql,
                plan.clone(),
                logical_plan,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::LatestByKey { plan } => {
            let [catalog] = catalogs else {
                return Err(
                    "latest-by-key runtime requires exactly one relation catalog".to_string(),
                );
            };
            LatestByKeyRuntime::new_with_logical_plan(
                identity.clone(),
                catalog.clone(),
                only_schema(input_schemas, "input_schemas").map_err(|error| error.to_string())?,
                output_schema.clone(),
                sql,
                plan.clone(),
                logical_plan,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::AnalyticRowNumber { plan } => {
            let [catalog] = catalogs else {
                return Err(
                    "analytic row-number runtime requires exactly one relation catalog".to_string(),
                );
            };
            AnalyticRowNumberRuntime::new_with_logical_plan(
                identity.clone(),
                catalog.clone(),
                only_schema(input_schemas, "input_schemas").map_err(|error| error.to_string())?,
                output_schema.clone(),
                sql,
                plan.clone(),
                logical_plan,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan } => {
            TwoInputJoinRuntime::new_with_logical_plan(
                identity.clone(),
                catalogs.to_vec(),
                input_schemas.to_vec(),
                output_schema.clone(),
                sql,
                *plan.clone(),
                logical_plan,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::ThreeInputInnerJoinCount { .. } => {
            ThreeInputInnerJoinCountRuntime::new_with_logical_plan(
                identity.clone(),
                catalogs.to_vec(),
                input_schemas.to_vec(),
                output_schema.clone(),
                logical_plan,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::TwoInputSemiAntiJoinProject { .. } => {
            TwoInputSemiAntiJoinRuntime::new_with_logical_plan(
                identity.clone(),
                catalogs.to_vec(),
                input_schemas.to_vec(),
                output_schema.clone(),
                logical_plan,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::OrderedWindows { plan } => {
            crate::materialized_view_runtime::analytic_window_frame::OrderedWindowRuntime::new_with_logical_plan_and_limits(
                identity.clone(), catalogs.first().ok_or_else(|| "ordered windows require one catalog".to_string())?.clone(),
                only_schema(input_schemas, "input_schemas").map_err(|error| error.to_string())?.clone(), output_schema.clone(), logical_plan.view_sql.clone(), *plan.clone(), logical_plan, limits,
            ).map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>).map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::TypedJoinProject { plan } => {
            crate::materialized_view_runtime::two_input_join::TypedJoinProjectRuntime::new_with_logical_plan_and_limits(
                identity.clone(), catalogs.to_vec(), input_schemas.to_vec(), output_schema.clone(), logical_plan.view_sql.clone(), *plan.clone(), logical_plan, limits,
            ).map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>).map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::AnalyticWindowFrames { plan } => {
            crate::materialized_view_runtime::analytic_window_frame::AnalyticWindowFrameRuntime::new_with_logical_plan_and_limits(
                identity.clone(),
                catalogs
                    .first()
                    .ok_or_else(|| "analytic window frames require one catalog".to_string())?
                    .clone(),
                only_schema(input_schemas, "input_schemas")
                    .map_err(|error| error.to_string())?
                    .clone(),
                output_schema.clone(),
                *plan.clone(),
                logical_plan,
                limits,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::ScalarAggregateFilter { plan } => {
            ScalarAggregateFilterRuntimeAlias::new_with_logical_plan(
                identity.clone(),
                catalogs.to_vec(),
                input_schemas.to_vec(),
                output_schema.clone(),
                logical_plan.view_sql.clone(),
                *plan.clone(),
                logical_plan,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::IntervalJoin { plan } => {
            IntervalJoinRuntime::new_with_logical_plan(
                identity.clone(),
                catalogs.to_vec(),
                input_schemas.to_vec(),
                output_schema.clone(),
                sql,
                *plan.clone(),
                logical_plan,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::CrossJoin { plan } => {
            CrossJoinRuntime::new_with_logical_plan(
                identity.clone(),
                catalogs.to_vec(),
                input_schemas.to_vec(),
                output_schema.clone(),
                sql,
                *plan.clone(),
                logical_plan,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::TemporalJoin { plan } => {
            if catalogs.len() != 2 {
                return Err(
                    "temporal join runtime requires exactly two relation catalogs".to_string(),
                );
            }
            TemporalJoinRuntime::new_with_logical_plan(
                identity.clone(),
                catalogs.to_vec(),
                input_schemas.to_vec(),
                output_schema.clone(),
                sql,
                *plan.clone(),
                logical_plan,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::RecursiveFixpointV1 { plan } => {
            let [catalog] = catalogs else {
                return Err(
                    "recursive fixpoint runtime requires exactly one relation catalog"
                        .to_string(),
                );
            };
            RecursiveFixpointRuntime::new_with_logical_plan(
                identity.clone(),
                catalog.clone(),
                only_schema(input_schemas, "input_schemas").map_err(|error| error.to_string())?,
                output_schema.clone(),
                sql,
                *plan.clone(),
                logical_plan,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
        VelorixLogicalViewExecutionV1::TumblingEventTimeAggregate { plan } => {
            let [catalog] = catalogs else {
                return Err(
                    "tumbling event-time runtime requires exactly one relation catalog".to_string(),
                );
            };
            TumblingEventTimeAggregateRuntime::new_with_logical_plan(
                identity.clone(),
                catalog.clone(),
                only_schema(input_schemas, "input_schemas").map_err(|error| error.to_string())?,
                output_schema.clone(),
                sql,
                plan.clone(),
                logical_plan,
            )
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string())
        }
    }
}

/// Differential-test backend that binds an already admitted join DAG to the
/// generic native operator graph. It is intentionally not selected by the
/// public runtime factory or any SQL/API/configuration surface.
pub fn create_common_dag_reference_standing_runtime_with_logical_plan_and_catalogs(
    identity: &StandingProgramIdentity,
    catalogs: &[VelorixRelationCatalogV1],
    logical_plan: VelorixLogicalViewPlanV1,
    input_schemas: &[RelationSchema],
    output_schemas: &[RelationSchema],
) -> Result<Box<dyn StandingProgramRuntime + Send>, String> {
    let output_schema =
        only_schema(output_schemas, "output_schemas").map_err(|error| error.to_string())?;
    let VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan } =
        logical_plan.execution.clone()
    else {
        return Err(
            "common DAG reference backend supports admitted two-input joins only".to_string(),
        );
    };
    TwoInputJoinRuntime::new_common_dag_reference_with_logical_plan(
        identity.clone(),
        catalogs.to_vec(),
        input_schemas.to_vec(),
        output_schema,
        logical_plan.view_sql.clone(),
        *plan,
        logical_plan,
    )
    .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
    .map_err(|error| error.to_string())
}

pub fn restore_common_dag_reference_standing_runtime(
    checkpoint: RuntimeCheckpoint,
) -> Result<Box<dyn StandingProgramRuntime + Send>, String> {
    if checkpoint
        .causal_cut
        .as_ref()
        .is_some_and(|cut| cut.no_input.is_some())
    {
        return Err("no-input proof requires a native constant checkpoint".into());
    }
    TwoInputJoinRuntime::restore_common_dag_reference(checkpoint)
        .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
        .map_err(|error| error.to_string())
}

/// Convert schema-normalized canonical output without evaluating source state.
pub fn materialized_canonical_output_batch(
    schema: &RelationSchema,
    rows: &DeltaBatch,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    output::materialized_canonical_output_batch(schema, rows)
}

/// Convert schema-normalized canonical output up to `max_rows` without evaluating source state.
pub fn materialized_canonical_output_batch_with_limit(
    schema: &RelationSchema,
    rows: &DeltaBatch,
    max_rows: usize,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    output::materialized_canonical_output_batch_with_limit(schema, rows, max_rows)
}

pub fn materialized_delta_to_page(
    output_schema: &RelationSchema,
    published_output: &DeltaBatch,
    scoped_view: ScopedViewId,
    logical_epoch: u64,
    page: SnapshotPageRequest,
    aggregate_outputs: Option<&[SupportedAggregateOutput]>,
) -> Result<MaterializedViewPage, StandingProgramRuntimeError> {
    let (batch, next_page_token) = if let Some(aggregate_outputs) = aggregate_outputs {
        materialized_delta_page_batch(
            output_schema,
            published_output,
            logical_epoch,
            page,
            Some(aggregate_outputs),
        )?
    } else {
        materialized_generic_delta_page_batch(output_schema, published_output, logical_epoch, page)?
    };
    Ok(MaterializedViewPage {
        view: scoped_view,
        logical_epoch,
        schema_fingerprint: output_schema.schema_fingerprint.clone(),
        batches: vec![batch],
        next_page_token,
    })
}

fn reject_removed_runtime_kind(kind: Option<&str>) -> Result<(), StandingProgramRuntimeError> {
    if matches!(
        kind,
        Some(
            "native_projection_v1"
                | "native_windowed_fact_v1"
                | "native_rollup_v1"
                | "native_native_rollup_v1"
        )
    ) {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "unsupported legacy specialized runtime checkpoint; rebuild derived data with generic views",
        });
    }
    Ok(())
}

pub fn restore_standing_runtime(
    checkpoint: RuntimeCheckpoint,
) -> Result<Box<dyn StandingProgramRuntime + Send>, String> {
    restore_standing_runtime_with_limits(checkpoint, RuntimeResourceLimits::default())
}

/// Verify the exact native constant checkpoint before its fenced publication.
pub fn verify_no_input_checkpoint(
    checkpoint: &RuntimeCheckpoint,
    generation: u64,
    plan_hash: &str,
) -> Result<velorix_core::standing_program::NoInputCutV1, String> {
    if checkpoint_kind(checkpoint).as_deref() == Some(native_dag_runtime::RUNTIME_KIND) {
        return native_dag_runtime::NativeDagRuntime::verify_no_input_checkpoint(
            checkpoint, generation, plan_hash,
        )
        .map_err(|error| error.to_string());
    }
    set_ops::SetOpsRuntime::verify_no_input_checkpoint(checkpoint, generation, plan_hash)
        .map_err(|error| error.to_string())
}

pub fn restore_standing_runtime_with_limits(
    checkpoint: RuntimeCheckpoint,
    limits: RuntimeResourceLimits,
) -> Result<Box<dyn StandingProgramRuntime + Send>, String> {
    limits.validate().map_err(|error| error.to_string())?;
    // Validate checkpoint payload size to prevent excessive memory allocation
    // during recovery. This bounds recovery time and RSS.
    if let Some(payload) = &checkpoint.state_payload {
        limits
            .validate_checkpoint(&payload.payload)
            .map_err(|e| e.to_string())?;
    }
    let runtime_kind = checkpoint_kind(&checkpoint);
    reject_removed_runtime_kind(runtime_kind.as_deref()).map_err(|error| error.to_string())?;
    if checkpoint
        .causal_cut
        .as_ref()
        .is_some_and(|cut| cut.no_input.is_some())
        && runtime_kind.as_deref() != Some(set_ops::RUNTIME_KIND)
        && runtime_kind.as_deref() != Some(native_dag_runtime::RUNTIME_KIND)
    {
        return Err("no-input proof requires a native constant checkpoint".into());
    }
    if checkpoint.checkpoint_codec_identity
        == datafusion_scalar_expr::DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1
    {
        return datafusion_scalar_expr::DataFusionStatelessRuntime::restore(checkpoint)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if runtime_kind.as_deref() == Some(native_dag_runtime::RUNTIME_KIND) {
        return native_dag_runtime::NativeDagRuntime::restore_with_limits(checkpoint, limits)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if runtime_kind.as_deref() == Some(set_ops::RUNTIME_KIND) {
        return set_ops::SetOpsRuntime::restore_with_limits(checkpoint, limits)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_filter_project_payload(&checkpoint) {
        return FilterProjectRuntime::restore(checkpoint)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_tumbling_window_payload(&checkpoint) {
        return TumblingEventTimeAggregateRuntime::restore(checkpoint)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_analytic_frame_payload(&checkpoint) {
        return crate::materialized_view_runtime::analytic_window_frame::AnalyticWindowFrameRuntime::restore_with_limits(checkpoint, limits)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if runtime_kind.as_deref() == Some("ordered_window") {
        return crate::materialized_view_runtime::analytic_window_frame::OrderedWindowRuntime::restore_with_limits(checkpoint, limits).map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>).map_err(|error| error.to_string());
    }
    if crate::materialized_view_runtime::two_input_join::checkpoint_has_typed_join_project_payload(
        &checkpoint,
    ) {
        return crate::materialized_view_runtime::two_input_join::TypedJoinProjectRuntime::restore_with_limits(
            checkpoint, limits,
        )
        .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
        .map_err(|error| error.to_string());
    }
    if checkpoint_has_scalar_aggregate_filter_payload(&checkpoint) {
        return ScalarAggregateFilterRuntimeAlias::restore(checkpoint)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_latest_by_key_payload(&checkpoint) {
        return LatestByKeyRuntime::restore(checkpoint)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_analytic_row_number_payload(&checkpoint) {
        return AnalyticRowNumberRuntime::restore(checkpoint)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_common_dag_reference_join_payload(&checkpoint) {
        return TwoInputJoinRuntime::restore_common_dag_reference_with_limits(checkpoint, limits)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_join_payload(&checkpoint) {
        return TwoInputJoinRuntime::restore_with_limits(checkpoint, limits)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_three_input_join_payload(&checkpoint) {
        return ThreeInputInnerJoinCountRuntime::restore(checkpoint)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_semi_anti_join_payload(&checkpoint) {
        return TwoInputSemiAntiJoinRuntime::restore(checkpoint)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_interval_join_payload(&checkpoint) {
        return IntervalJoinRuntime::restore(checkpoint)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_temporal_join_payload(&checkpoint) {
        return TemporalJoinRuntime::restore(checkpoint)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_recursive_fixpoint_payload(&checkpoint) {
        return RecursiveFixpointRuntime::restore(checkpoint)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_cross_join_payload(&checkpoint) {
        return CrossJoinRuntime::restore(checkpoint)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    if checkpoint_has_single_key_sum_count_payload(&checkpoint) {
        return SingleKeySumCountRuntime::restore_with_limits(checkpoint, limits)
            .map(|runtime| Box::new(runtime) as Box<dyn StandingProgramRuntime + Send>)
            .map_err(|error| error.to_string());
    }
    // P0-8: reject unknown checkpoint kinds instead of falling through
    // to a default runtime which could silently produce wrong results
    let kind = runtime_kind;
    Err(format!(
        "unrecognized checkpoint runtime kind `{}`: cannot safely restore",
        kind.unwrap_or_else(|| "unknown".to_string())
    ))
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct GenericCheckpointPayload {
    schema_version: u32,
    runtime_kind: String,
    catalog: VelorixRelationCatalogV1,
    input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedViewPlan,
    logical_plan: VelorixLogicalViewPlanV1,
    input_frontiers: Vec<RelationFrontier>,
    #[serde(default)]
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    engine: EngineCheckpointPayload,
    published_output: DeltaBatch,
    #[serde(default)]
    filtered_aggregate_state: DeltaBatch,
    // Runtime aggregate checkpoints need input multiplicity independently of
    // filtered aggregate contributions.  Missing values are intentionally
    // rejected by the runtime restore path rather than defaulted to zero.
    #[serde(default)]
    group_input_counts: Option<DeltaBatch>,
    applied_epochs: Vec<GenericAppliedEpoch>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct GenericAppliedEpoch {
    idempotency_key: String,
    logical_epoch: LogicalEpoch,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct FilterProjectCheckpointPayload {
    schema_version: u32,
    runtime_kind: String,
    catalog: VelorixRelationCatalogV1,
    input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedFilterProjectPlan,
    logical_plan: VelorixLogicalViewPlanV1,
    input_frontiers: Vec<RelationFrontier>,
    #[serde(default)]
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    full_output: Option<DeltaBatch>,
    published_output: DeltaBatch,
    applied_epochs: Vec<GenericAppliedEpoch>,
    logical_epoch: LogicalEpoch,
}

#[derive(Clone, Debug, Default)]
struct LatestByKeyState {
    rows: BTreeMap<String, LatestKeyRows>,
}

#[derive(Clone, Debug)]
struct LatestKeyRows {
    key: Value,
    values: BTreeMap<i128, BTreeMap<String, LatestValueCount>>,
}

#[derive(Clone, Debug)]
struct LatestValueCount {
    value: Value,
    weight: i64,
}

#[derive(Default)]
struct LatestEpochUndoLog {
    outer_keys: BTreeMap<String, Option<Value>>,
    values: BTreeMap<(String, i128, String), Option<LatestValueCount>>,
}

impl LatestEpochUndoLog {
    fn touch(
        &mut self,
        state: &LatestByKeyState,
        record: &DeltaRecord,
    ) -> Result<(), StandingProgramRuntimeError> {
        let key = canonical_json(record.key.as_json());
        let (ordering, value) = latest_delta_record_parts(record)?;
        let value_key = canonical_json(&value);
        self.outer_keys
            .entry(key.clone())
            .or_insert_with(|| state.rows.get(&key).map(|rows| rows.key.clone()));
        self.values
            .entry((key.clone(), ordering, value_key.clone()))
            .or_insert_with(|| {
                state
                    .rows
                    .get(&key)
                    .and_then(|rows| rows.values.get(&ordering))
                    .and_then(|values| values.get(&value_key))
                    .cloned()
            });
        Ok(())
    }

    fn rollback(self, state: &mut LatestByKeyState) {
        let Self { outer_keys, values } = self;
        for ((key, ordering, value_key), before) in values {
            let raw_key = outer_keys
                .get(&key)
                .and_then(Clone::clone)
                .or_else(|| state.rows.get(&key).map(|rows| rows.key.clone()));
            let Some(raw_key) = raw_key else { continue };
            let rows = state
                .rows
                .entry(key.clone())
                .or_insert_with(|| LatestKeyRows {
                    key: raw_key,
                    values: BTreeMap::new(),
                });
            let values = rows.values.entry(ordering).or_default();
            match before {
                Some(value) => {
                    values.insert(value_key, value);
                }
                None => {
                    values.remove(&value_key);
                }
            }
            if values.is_empty() {
                rows.values.remove(&ordering);
            }
        }
        for (key, raw_key) in &outer_keys {
            if raw_key.is_none() {
                state.rows.remove(key);
            }
        }
        for key in outer_keys.keys() {
            if state
                .rows
                .get(key)
                .is_some_and(|rows| rows.values.is_empty())
            {
                state.rows.remove(key);
            }
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct LatestByKeyCheckpointPayload {
    schema_version: u32,
    runtime_kind: String,
    catalog: VelorixRelationCatalogV1,
    input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedLatestByKeyPlan,
    logical_plan: VelorixLogicalViewPlanV1,
    input_frontiers: Vec<RelationFrontier>,
    #[serde(default)]
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    latest_state: Vec<LatestByKeyCheckpointRow>,
    published_output: Option<DeltaBatch>,
    applied_epochs: Vec<GenericAppliedEpoch>,
    logical_epoch: LogicalEpoch,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct LatestByKeyCheckpointRow {
    key: Value,
    ordering: i128,
    value: Value,
    weight: i64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AnalyticRowNumberState {
    rows: BTreeMap<String, AnalyticRowNumberStateRow>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AnalyticRowNumberStateRow {
    key: Value,
    partition_value: Value,
    order_value: Value,
    projected_values: Map<String, Value>,
    weight: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AnalyticRowNumberCheckpointPayload {
    schema_version: u32,
    runtime_kind: String,
    catalog: VelorixRelationCatalogV1,
    input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedAnalyticRowNumberPlan,
    logical_plan: VelorixLogicalViewPlanV1,
    input_frontiers: Vec<RelationFrontier>,
    #[serde(default)]
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    state: AnalyticRowNumberState,
    published_output: DeltaBatch,
    applied_epochs: Vec<GenericAppliedEpoch>,
    logical_epoch: LogicalEpoch,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct TumblingWindowState {
    rows: BTreeMap<String, TumblingWindowStateRow>,
    #[serde(default)]
    published_rows: Option<BTreeMap<Vec<u8>, i64>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    session_events: BTreeMap<String, SessionWindowEvent>,
    /// Monotonic evidence counter of rows dropped by the configured
    /// late-row policy. Persisted so restart reports identical evidence.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    late_rows_dropped: u64,
}

impl Default for TumblingWindowState {
    fn default() -> Self {
        Self {
            rows: BTreeMap::new(),
            published_rows: Some(BTreeMap::new()),
            session_events: BTreeMap::new(),
            late_rows_dropped: 0,
        }
    }
}

/// Epoch-local, first-touch undo data for event-time state. It records only
/// keys changed by the epoch, so rollback cost is proportional to the delta.
#[derive(Default)]
struct TumblingEpochUndoLog {
    rows: BTreeMap<String, Option<TumblingWindowStateRow>>,
    published_rows: BTreeMap<Vec<u8>, Option<i64>>,
    session_events: BTreeMap<String, Option<SessionWindowEvent>>,
    late_rows_dropped: Option<u64>,
}

impl TumblingEpochUndoLog {
    fn touch_row(&mut self, state: &TumblingWindowState, key: &str) {
        self.rows
            .entry(key.to_string())
            .or_insert_with(|| state.rows.get(key).cloned());
    }

    fn touch_session_event(&mut self, state: &TumblingWindowState, key: &str) {
        self.session_events
            .entry(key.to_string())
            .or_insert_with(|| state.session_events.get(key).cloned());
    }

    fn touch_late_rows_dropped(&mut self, state: &TumblingWindowState) {
        self.late_rows_dropped
            .get_or_insert(state.late_rows_dropped);
    }

    fn rollback(self, state: &mut TumblingWindowState) {
        if let Some(rows) = &mut state.published_rows {
            for (key, before) in self.published_rows {
                match before {
                    Some(count) => {
                        rows.insert(key, count);
                    }
                    None => {
                        rows.remove(&key);
                    }
                }
            }
        }
        for (key, before) in self.rows {
            match before {
                Some(row) => {
                    state.rows.insert(key, row);
                }
                None => {
                    state.rows.remove(&key);
                }
            }
        }
        for (key, before) in self.session_events {
            match before {
                Some(event) => {
                    state.session_events.insert(key, event);
                }
                None => {
                    state.session_events.remove(&key);
                }
            }
        }
        if let Some(before) = self.late_rows_dropped {
            state.late_rows_dropped = before;
        }
    }
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct TumblingWindowStateRow {
    group_key: Value,
    window_start_ns: i64,
    window_end_ns: i64,
    #[serde(default)]
    net_count: i64,
    sum_counts: BTreeMap<String, i64>,
    #[serde(default)]
    avg_sums: BTreeMap<String, i64>,
    #[serde(default)]
    avg_counts: BTreeMap<String, i64>,
    #[serde(default)]
    extrema_values: BTreeMap<String, BTreeMap<i64, i64>>,
    values: BTreeMap<String, i64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SessionWindowEvent {
    group_key: Value,
    event_time_ns: i64,
    amount: Option<i64>,
    weight: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct TumblingWindowCheckpointPayload {
    schema_version: u32,
    runtime_kind: String,
    catalog: VelorixRelationCatalogV1,
    input_schema: RelationSchema,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedTumblingWindowPlan,
    logical_plan: VelorixLogicalViewPlanV1,
    input_frontiers: Vec<RelationFrontier>,
    #[serde(default)]
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deferred_demand: Option<event_time_window::DeferredDemandFrontiers>,
    state: TumblingWindowState,
    #[serde(default)]
    cold_state_version: Option<u32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    cold_state_refs: BTreeMap<String, EventTimeStateRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    legacy_replay_before_ns: Option<i64>,
    published_output: DeltaBatch,
    applied_epochs: Vec<GenericAppliedEpoch>,
    logical_epoch: LogicalEpoch,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct JoinCheckpointPayload {
    schema_version: u32,
    runtime_kind: String,
    catalogs: Vec<VelorixRelationCatalogV1>,
    input_schemas: Vec<RelationSchema>,
    output_schema: RelationSchema,
    view_sql: String,
    plan: SupportedJoinViewPlan,
    logical_plan: VelorixLogicalViewPlanV1,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    join_key_codec_id: Option<String>,
    #[serde(default)]
    execution_binding: Option<JoinExecutionBindingV1>,
    input_frontiers: Vec<RelationFrontier>,
    #[serde(default)]
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    left_state: DeltaBatch,
    right_state: DeltaBatch,
    engine: EngineCheckpointPayload,
    #[serde(default)]
    published_output: Option<DeltaBatch>,
    #[serde(default)]
    filtered_aggregate_state: DeltaBatch,
    #[serde(default)]
    comparison_graph: Option<NativeOperatorGraphCheckpointV1>,
    applied_epochs: Vec<GenericAppliedEpoch>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinExecutionModeV1 {
    SelectedSpecialization,
    CommonDagReference,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct JoinExecutionBindingV1 {
    pub mode: JoinExecutionModeV1,
    pub common_logical_dag_hash: String,
    pub implementation: LogicalPlanExecutionImplementationV1,
}

pub fn bind_join_execution_v1(
    logical_plan: &VelorixLogicalViewPlanV1,
    mode: JoinExecutionModeV1,
) -> Result<JoinExecutionBindingV1, String> {
    validate_logical_view_plan(logical_plan).map_err(|error| error.to_string())?;
    if !matches!(
        logical_plan.execution,
        VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { .. }
    ) {
        return Err("join execution binding requires an admitted two-input join plan".to_string());
    }
    let mut common_plan = logical_plan.clone();
    common_plan.plan_hash = None;
    common_plan.execution_implementation = None;
    let common_bytes = serde_json::to_vec(&common_plan).map_err(|error| error.to_string())?;
    let common_logical_dag_hash = format!(
        "velorix-common-logical-dag-sha256-v1:{}",
        stable_bytes_hash(&common_bytes)
    );
    let selected = logical_plan
        .execution_implementation
        .clone()
        .ok_or_else(|| "admitted join plan is missing its selected implementation".to_string())?;
    let implementation = match mode {
        JoinExecutionModeV1::SelectedSpecialization => selected,
        JoinExecutionModeV1::CommonDagReference => {
            let physical_bytes = serde_json::to_vec(&(
                &common_logical_dag_hash,
                "native_binary_or_left_join_v1",
                "native_planned_join_aggregate_v1",
                "native_planned_join_publisher_v1",
            ))
            .map_err(|error| error.to_string())?;
            LogicalPlanExecutionImplementationV1 {
                implementation_id: "velorix-common-dag-join-reference-v1".to_string(),
                state_codec_id: "velorix-native-operator-graph-checkpoint-v1".to_string(),
                physical_operator_dag_hash: format!(
                    "velorix-physical-operator-dag-sha256-v1:{}",
                    stable_bytes_hash(&physical_bytes)
                ),
                ..selected
            }
        }
    };
    Ok(JoinExecutionBindingV1 {
        mode,
        common_logical_dag_hash,
        implementation,
    })
}

struct LogicalPlanExecutorCommit {
    input_frontiers: Vec<RelationFrontier>,
    input_event_time_frontiers: Vec<InputEventTimeFrontier>,
    output_delta: DeltaBatch,
    prepared_join: Option<PreparedKeyedEquiJoinEpoch>,
    prepared_engine: Option<PreparedKeyedAggregateEpoch>,
}

enum LogicalPlanExecutor<'a> {
    LatestByKey {
        catalog: &'a VelorixRelationCatalogV1,
        input_schema: &'a RelationSchema,
        plan: &'a SupportedLatestByKeyPlan,
        latest_state: &'a mut LatestByKeyState,
        undo: &'a mut LatestEpochUndoLog,
        current_logical_epoch: LogicalEpoch,
    },
    TwoInputJoin {
        catalogs: &'a [VelorixRelationCatalogV1],
        input_schemas: &'a [RelationSchema],
        plan: &'a SupportedJoinViewPlan,
        engine: &'a mut KeyedAggregateKernel,
        join: &'a mut JoinOperator,
    },
}

impl LogicalPlanExecutor<'_> {
    fn apply_epoch(
        &mut self,
        logical_epoch: LogicalEpoch,
        current_frontiers: &[RelationFrontier],
        current_event_time_frontiers: &[InputEventTimeFrontier],
        input_changes: Vec<RelationInputBatch>,
    ) -> Result<LogicalPlanExecutorCommit, StandingProgramRuntimeError> {
        match self {
            Self::LatestByKey {
                catalog,
                input_schema,
                plan,
                latest_state,
                undo,
                current_logical_epoch,
            } => {
                if logical_epoch <= *current_logical_epoch {
                    return Err(StandingProgramRuntimeError::NonMonotonicLogicalEpoch {
                        current: *current_logical_epoch,
                        attempted: logical_epoch,
                    });
                }
                let mut combined = DeltaBatch::default();
                let mut input_frontiers = current_frontiers.to_vec();
                let mut input_event_time_frontiers = current_event_time_frontiers.to_vec();
                for input in &input_changes {
                    validate_input_matches_schema(
                        input,
                        input_schema,
                        "latest_by_key_input_relation",
                    )?;
                    advance_input_frontier(&mut input_frontiers, input)?;
                    advance_input_event_time_frontier(&mut input_event_time_frontiers, input)?;
                }
                for input in input_changes {
                    let delta =
                        if let Some(empty_delta) = published_input_empty_delta(&input, catalog)? {
                            empty_delta
                        } else {
                            arrow_record_batches_to_key_latest_by_delta_batch(
                                KeyLatestByDeltaBatchInput {
                                    catalog,
                                    relation_id: &input.relation_id,
                                    relation_version: &input.relation_version,
                                    schema_fingerprint: &input.schema_fingerprint,
                                    key_column_id: &plan.key_column_id,
                                    value_column_id: &plan.value_column_id,
                                    ordering_column_id: &plan.ordering_column_id,
                                    batches: &input.batches,
                                },
                            )
                            .map_err(|_| {
                                StandingProgramRuntimeError::InvalidProgramIdentity {
                                    field: "latest_by_key_input_batch",
                                }
                            })?
                        };
                    let delta = filter_delta_batch_for_latest_plan(&delta, plan, catalog)?;
                    combined = combined.combine(&delta);
                }
                let output_delta = latest_state.apply_delta_with_undo(&combined, plan, undo)?;
                Ok(LogicalPlanExecutorCommit {
                    input_frontiers,
                    input_event_time_frontiers,
                    output_delta,
                    prepared_join: None,
                    prepared_engine: None,
                })
            }
            Self::TwoInputJoin {
                catalogs,
                input_schemas,
                plan,
                engine,
                join,
            } => {
                if logical_epoch <= engine.logical_epoch() {
                    return Err(StandingProgramRuntimeError::NonMonotonicLogicalEpoch {
                        current: engine.logical_epoch(),
                        attempted: logical_epoch,
                    });
                }
                let mut input_frontiers = current_frontiers.to_vec();
                let mut input_event_time_frontiers = current_event_time_frontiers.to_vec();
                let mut join_inputs = Vec::new();
                for input in &input_changes {
                    validate_input_matches_one_schema(
                        input,
                        input_schemas,
                        "generic_join_input_relation",
                    )?;
                    advance_input_frontier(&mut input_frontiers, input)?;
                    advance_input_event_time_frontier(&mut input_event_time_frontiers, input)?;
                }
                for input in input_changes {
                    let catalog = join_catalog_for_relation(catalogs, &input.relation_id)?;
                    if input.relation_id == plan.left_input_relation_id {
                        let delta = join_left_input_delta_batch(catalog, plan, &input)?;
                        let delta = prefilter_delta_batch_for_join_plan(&delta, plan, catalog)?;
                        join_inputs.push((JoinInputSide::Left, delta));
                    } else if input.relation_id == plan.right_input_relation_id {
                        let delta = join_right_input_delta_batch(catalog, plan, &input)?;
                        let delta = prefilter_delta_batch_for_join_plan(&delta, plan, catalog)?;
                        join_inputs.push((JoinInputSide::Right, delta));
                    } else {
                        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                            field: "generic_join_input_relation",
                        });
                    }
                }

                let prepared_inputs = join_inputs
                    .iter()
                    .map(|(side, delta)| (*side, delta))
                    .collect::<Vec<_>>();
                let (prepared_join, prepared_engine) =
                    if two_input_join::can_use_factorized_inner_join_aggregate(plan, catalogs) {
                        let prepared_join = join
                            .prepare_overlays_only(logical_epoch, &prepared_inputs)
                            .map_err(|_| invalid_runtime_state())?;
                        let deltas =
                            two_input_join::compute_factorized_inner_join_sum_count_deltas(
                                join,
                                &prepared_join,
                            )?;
                        let prepared_engine = engine
                            .prepare_factorized_sum_count_epoch(logical_epoch, &deltas)
                            .map_err(|_| invalid_runtime_state())?;
                        (prepared_join, prepared_engine)
                    } else {
                        let prepared_join = join
                            .prepare_epoch(logical_epoch, &prepared_inputs)
                            .map_err(|_| invalid_runtime_state())?;
                        let joined_changes = prepared_join.output_changes().clone();
                        let joined_changes = filter_joined_delta_batch_for_join_plan(
                            &joined_changes,
                            plan,
                            catalogs,
                        )?;
                        let joined_changes =
                            project_joined_delta_batch_to_left_values(&joined_changes)?;
                        let prepared_engine = engine
                            .prepare_epoch(logical_epoch, &joined_changes)
                            .map_err(|_| invalid_runtime_state())?;
                        (prepared_join, prepared_engine)
                    };
                let output_delta = prepared_engine.output_changes().clone();
                Ok(LogicalPlanExecutorCommit {
                    input_frontiers,
                    input_event_time_frontiers,
                    output_delta,
                    prepared_join: Some(prepared_join),
                    prepared_engine: Some(prepared_engine),
                })
            }
        }
    }
}

/// Isolated generic-DAG comparison target for retained aggregate-join
/// specializations. It never publishes output or replaces the selected runtime.
pub struct JoinSpecializationComparisonGraph {
    graph: NativeOperatorGraph,
    catalogs: Vec<VelorixRelationCatalogV1>,
    plan: SupportedJoinViewPlan,
}

impl JoinSpecializationComparisonGraph {
    pub fn new(
        catalogs: Vec<VelorixRelationCatalogV1>,
        plan: SupportedJoinViewPlan,
        output_schema: RelationSchema,
    ) -> Result<Self, String> {
        let mut graph = NativeOperatorGraph::new();
        match plan.join_kind {
            SupportedJoinKind::Inner => graph
                .add_operator(NativeBinaryJoinOperator::new(
                    "join",
                    join_output_value
                        as fn(&DeltaValue, &DeltaValue) -> Result<DeltaValue, OperatorError>,
                ))
                .map_err(|error| error.to_string())?,
            SupportedJoinKind::Left => graph
                .add_operator(NativeLeftJoinOperator::new(
                    "join",
                    join_output_value
                        as fn(&DeltaValue, &DeltaValue) -> Result<DeltaValue, OperatorError>,
                    unmatched_left_join_output_value
                        as fn(&DeltaValue) -> Result<DeltaValue, OperatorError>,
                ))
                .map_err(|error| error.to_string())?,
            SupportedJoinKind::Full => graph
                .add_operator(NativeFullJoinOperator::new(
                    "join",
                    join_output_value
                        as fn(&DeltaValue, &DeltaValue) -> Result<DeltaValue, OperatorError>,
                    unmatched_left_join_output_value
                        as fn(&DeltaValue) -> Result<DeltaValue, OperatorError>,
                    unmatched_right_join_output_value
                        as fn(&DeltaValue) -> Result<DeltaValue, OperatorError>,
                ))
                .map_err(|error| error.to_string())?,
        }
        graph
            .add_operator(NativePlannedJoinAggregateOperator {
                node_id: "aggregate".to_string(),
                catalogs: catalogs.clone(),
                plan: plan.clone(),
                state: DeltaBatch::default(),
            })
            .map_err(|error| error.to_string())?;
        graph
            .add_operator(NativePlannedJoinPublisherOperator {
                node_id: "publish".to_string(),
                output_schema: output_schema.clone(),
                plan: plan.clone(),
                full_state: DeltaBatch::default(),
                published_state: DeltaBatch::default(),
            })
            .map_err(|error| error.to_string())?;
        graph.add_edge(NativeOperatorEdgeV1 {
            from_node_id: "join".to_string(),
            to_node_id: "aggregate".to_string(),
            to_port_id: "input".to_string(),
        });
        graph.add_edge(NativeOperatorEdgeV1 {
            from_node_id: "aggregate".to_string(),
            to_node_id: "publish".to_string(),
            to_port_id: "input".to_string(),
        });
        graph.validate().map_err(|error| error.to_string())?;
        Ok(Self {
            graph,
            catalogs,
            plan,
        })
    }

    pub fn apply_epoch(
        &mut self,
        logical_epoch: LogicalEpoch,
        input_changes: Vec<RelationInputBatch>,
    ) -> Result<DeltaBatch, String> {
        let delta = self.apply_epoch_internal(logical_epoch, input_changes)?;
        two_input_join::public_join_delta(&delta, &self.plan).map_err(|error| error.to_string())
    }

    fn apply_epoch_internal(
        &mut self,
        logical_epoch: LogicalEpoch,
        input_changes: Vec<RelationInputBatch>,
    ) -> Result<DeltaBatch, String> {
        let mut inputs = Vec::new();
        for input in input_changes {
            let catalog = join_catalog_for_relation(&self.catalogs, &input.relation_id)
                .map_err(|error| error.to_string())?;
            let (port_id, delta) = if input.relation_id == self.plan.left_input_relation_id {
                (
                    "left",
                    join_left_input_delta_batch(catalog, &self.plan, &input)
                        .map_err(|error| error.to_string())?,
                )
            } else if input.relation_id == self.plan.right_input_relation_id {
                (
                    "right",
                    join_right_input_delta_batch(catalog, &self.plan, &input)
                        .map_err(|error| error.to_string())?,
                )
            } else {
                return Err("comparison input relation is not in the admitted plan".to_string());
            };
            let delta = prefilter_delta_batch_for_join_plan(&delta, &self.plan, catalog)
                .map_err(|error| error.to_string())?;
            inputs.push(NativeOperatorInputV1 {
                node_id: "join".to_string(),
                port_id: port_id.to_string(),
                batch: delta,
            });
        }
        self.graph
            .apply_epoch(logical_epoch, inputs)
            .map_err(|error| error.to_string())?
            .remove("publish")
            .ok_or_else(|| "comparison graph published output is missing".to_string())
    }

    pub fn checkpoint(&self) -> Result<NativeOperatorGraphCheckpointV1, String> {
        self.graph.checkpoint().map_err(|error| error.to_string())
    }

    pub fn restore(
        catalogs: Vec<VelorixRelationCatalogV1>,
        plan: SupportedJoinViewPlan,
        output_schema: RelationSchema,
        checkpoint: &NativeOperatorGraphCheckpointV1,
    ) -> Result<Self, String> {
        let mut comparison = Self::new(catalogs, plan, output_schema)?;
        comparison
            .graph
            .restore(checkpoint)
            .map_err(|error| error.to_string())?;
        Ok(comparison)
    }
}

struct NativePlannedJoinPublisherOperator {
    node_id: String,
    output_schema: RelationSchema,
    plan: SupportedJoinViewPlan,
    full_state: DeltaBatch,
    published_state: DeltaBatch,
}

impl NativeDeltaOperator for NativePlannedJoinPublisherOperator {
    fn node_id(&self) -> &str {
        &self.node_id
    }

    fn input_ports(&self) -> &[&'static str] {
        &["input"]
    }

    fn apply(
        &mut self,
        port_id: &str,
        input: &DeltaBatch,
    ) -> Result<DeltaBatch, NativeOperatorError> {
        if port_id != "input" {
            return Err(NativeOperatorError::InvalidGraph(
                "planned join publisher accepts only the input port".to_string(),
            ));
        }
        let next_full = apply_published_output_delta(&self.full_state, input)
            .map_err(|error| NativeOperatorError::InvalidGraph(error.to_string()))?;
        let aggregate_outputs = supported_join_view_plan_aggregate_outputs(&self.plan);
        let visible = filter_output_delta_for_having(
            &next_full,
            self.plan.having.as_ref(),
            self.plan.having_expr.as_ref(),
            &self.output_schema,
            Some(&aggregate_outputs),
        )
        .map_err(|error| NativeOperatorError::InvalidGraph(error.to_string()))?;
        let visible = apply_top_k_to_published_output(
            visible,
            self.plan.top_k.as_ref(),
            &aggregate_outputs,
            &self.output_schema,
        )
        .map_err(|error| NativeOperatorError::InvalidGraph(error.to_string()))?;
        let delta = self.published_state.diff(&visible)?;
        self.full_state = next_full;
        self.published_state = visible;
        Ok(DeltaBatch::from_records(delta.net_rows()?))
    }

    fn checkpoint(&self) -> NativeOperatorCheckpointV1 {
        NativeOperatorCheckpointV1 {
            node_id: self.node_id.clone(),
            codec_id: "velorix-native-planned-join-publisher-v1".to_string(),
            codec_version: 1,
            state: NativeOperatorStateV1::Binary {
                left_state: self.full_state.clone(),
                right_state: self.published_state.clone(),
            },
        }
    }

    fn restore(
        &mut self,
        checkpoint: &NativeOperatorCheckpointV1,
    ) -> Result<(), NativeOperatorError> {
        if checkpoint.node_id != self.node_id
            || checkpoint.codec_id != "velorix-native-planned-join-publisher-v1"
            || checkpoint.codec_version != 1
        {
            return Err(NativeOperatorError::InvalidCheckpoint(
                "planned join publisher checkpoint identity does not match".to_string(),
            ));
        }
        let NativeOperatorStateV1::Binary {
            left_state,
            right_state,
        } = &checkpoint.state
        else {
            return Err(NativeOperatorError::InvalidCheckpoint(
                "planned join publisher checkpoint requires binary state".to_string(),
            ));
        };
        validate_published_output(left_state)
            .map_err(|error| NativeOperatorError::InvalidCheckpoint(error.to_string()))?;
        validate_published_output(right_state)
            .map_err(|error| NativeOperatorError::InvalidCheckpoint(error.to_string()))?;
        self.full_state = DeltaBatch::from_records(left_state.net_rows()?);
        self.published_state = DeltaBatch::from_records(right_state.net_rows()?);
        Ok(())
    }
}

struct NativePlannedJoinAggregateOperator {
    node_id: String,
    catalogs: Vec<VelorixRelationCatalogV1>,
    plan: SupportedJoinViewPlan,
    state: DeltaBatch,
}

impl NativeDeltaOperator for NativePlannedJoinAggregateOperator {
    fn node_id(&self) -> &str {
        &self.node_id
    }

    fn input_ports(&self) -> &[&'static str] {
        &["input"]
    }

    fn apply(
        &mut self,
        port_id: &str,
        input: &DeltaBatch,
    ) -> Result<DeltaBatch, NativeOperatorError> {
        if port_id != "input" {
            return Err(NativeOperatorError::InvalidGraph(
                "planned join aggregate accepts only the input port".to_string(),
            ));
        }
        let filtered = filter_joined_delta_batch_for_join_plan(input, &self.plan, &self.catalogs)
            .map_err(|error| NativeOperatorError::InvalidGraph(error.to_string()))?;
        let (next, delta) =
            apply_filtered_join_aggregate_delta(&self.state, &filtered, &self.plan, &self.catalogs)
                .map_err(|error| NativeOperatorError::InvalidGraph(error.to_string()))?;
        self.state = next;
        Ok(delta)
    }

    fn checkpoint(&self) -> NativeOperatorCheckpointV1 {
        NativeOperatorCheckpointV1 {
            node_id: self.node_id.clone(),
            codec_id: "velorix-native-planned-join-aggregate-v1".to_string(),
            codec_version: 1,
            state: NativeOperatorStateV1::Unary {
                state: self.state.clone(),
            },
        }
    }

    fn restore(
        &mut self,
        checkpoint: &NativeOperatorCheckpointV1,
    ) -> Result<(), NativeOperatorError> {
        if checkpoint.node_id != self.node_id
            || checkpoint.codec_id != "velorix-native-planned-join-aggregate-v1"
            || checkpoint.codec_version != 1
        {
            return Err(NativeOperatorError::InvalidCheckpoint(
                "planned join aggregate checkpoint identity does not match".to_string(),
            ));
        }
        let NativeOperatorStateV1::Unary { state } = &checkpoint.state else {
            return Err(NativeOperatorError::InvalidCheckpoint(
                "planned join aggregate checkpoint requires unary state".to_string(),
            ));
        };
        validate_published_output(state)
            .map_err(|error| NativeOperatorError::InvalidCheckpoint(error.to_string()))?;
        self.state = DeltaBatch::from_records(state.net_rows()?);
        Ok(())
    }
}

fn validate_input_matches_schema(
    input: &RelationInputBatch,
    schema: &RelationSchema,
    field: &'static str,
) -> Result<(), StandingProgramRuntimeError> {
    if input.relation_id != schema.relation_id
        || input.relation_version != schema.relation_version
        || input.schema_fingerprint != schema.schema_fingerprint
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity { field });
    }
    Ok(())
}

/// Validates the published-delta input encoding against the runtime catalog
/// descriptor and returns `Some(empty)` when the published input carries no
/// rows (empty producer commits must still advance the consumer frontier).
///
/// Source inputs and non-empty published inputs return `Ok(None)` and proceed
/// through the ordinary arrow-to-delta conversion, whose descriptor schema is
/// layout-compatible with published batches (public columns in binding order
/// plus exactly one private Int64 weight column).
fn published_input_empty_delta(
    input: &RelationInputBatch,
    catalog: &VelorixRelationCatalogV1,
) -> Result<Option<DeltaBatch>, StandingProgramRuntimeError> {
    if let VelorixRelationSourceV1::PublishedViewOutput {
        producer_view_id,
        producer_view_generation,
        output_stream_id,
        output_schema_hash,
    } = &catalog.relation_source
    {
        let valid_encoding = matches!(
            &input.encoding,
            RelationInputEncodingV1::PublishedRelationDeltaV1 {
                output_schema_hash: actual,
                ..
            } if actual == output_schema_hash
        );
        if producer_view_id.is_empty()
            || *producer_view_generation == 0
            || *output_stream_id
                != format!(
                    "view/{producer_view_id}/generation/{producer_view_generation}/output/{}",
                    catalog.relation_schema.relation_id
                )
            || input.stream_id != *output_stream_id
            || !valid_encoding
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "published_input.origin_or_binding",
            });
        }
    }
    let RelationInputEncodingV1::PublishedRelationDeltaV1 {
        delta_codec_identity,
        weight_field_name,
        weight_field_index,
        ..
    } = &input.encoding
    else {
        return Ok(None);
    };
    if delta_codec_identity != PUBLISHED_RELATION_DELTA_CODEC_V1 {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "published_input.delta_codec_identity",
        });
    }
    if weight_field_name.as_str() != catalog.relation_schema.weight_column_id {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "published_input.weight_field_name",
        });
    }
    let expected_weight_index = catalog.relation_schema.columns.len().checked_sub(1).ok_or(
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "published_input.weight_field_index",
        },
    )?;
    if *weight_field_index != expected_weight_index {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "published_input.weight_field_index",
        });
    }
    for batch in &input.batches {
        validate_record_batch_matches_catalog(catalog, batch).map_err(|_| {
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "published_input.batch_schema",
            }
        })?;
        let weight_field = batch.schema().field(*weight_field_index).clone();
        if weight_field.name() != weight_field_name
            || weight_field.data_type() != &arrow::datatypes::DataType::Int64
            || weight_field.is_nullable()
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "published_input.weight_field",
            });
        }
    }
    if input.batches.iter().all(|batch| batch.num_rows() == 0) {
        return Ok(Some(DeltaBatch::default()));
    }
    Ok(None)
}

fn validate_window_input_origin(
    input: &RelationInputBatch,
    catalog: &VelorixRelationCatalogV1,
) -> Result<(), StandingProgramRuntimeError> {
    match (&catalog.relation_source, &input.encoding) {
        (VelorixRelationSourceV1::SourceRelation, RelationInputEncodingV1::SourceRelationV1) => {
            Ok(())
        }
        (
            VelorixRelationSourceV1::PublishedViewOutput {
                output_stream_id,
                output_schema_hash,
                ..
            },
            RelationInputEncodingV1::PublishedRelationDeltaV1 {
                output_schema_hash: actual,
                ..
            },
        ) if output_stream_id == &input.stream_id
            && output_schema_hash == actual
            && input.event_time_watermark.as_ref().is_none_or(|watermark| {
                watermark.stream_id == input.stream_id
                    && watermark.partition_id == input.partition_id
            }) =>
        {
            Ok(())
        }
        _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "published_input.origin_or_binding",
        }),
    }
}

fn single_key_input_delta_batch(
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedViewPlan,
    input: &RelationInputBatch,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if let Some(empty_delta) = published_input_empty_delta(input, catalog)? {
        return Ok(empty_delta);
    }
    if let Some(value_column_ids) = single_key_multi_input_column_ids(plan) {
        return arrow_record_batches_to_key_multi_value_delta_batch(
            catalog,
            &input.relation_id,
            &input.relation_version,
            &input.schema_fingerprint,
            std::slice::from_ref(&plan.group_key_column_id),
            &value_column_ids,
            &input.batches,
        )
        .map_err(
            |_error| StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_input_batch",
            },
        );
    }
    if let Some(count_column_id) = single_key_count_distinct_input_column(plan) {
        if single_key_plan_uses_runtime_aggregate_state(plan, catalog) {
            return arrow_record_batches_to_key_nullable_value_delta_batch(
                catalog,
                &input.relation_id,
                &input.relation_version,
                &input.schema_fingerprint,
                std::slice::from_ref(&plan.group_key_column_id),
                &plan.sum_value_column_id,
                &input.batches,
            )
            .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_input_batch",
            });
        }
        return arrow_record_batches_to_key_value_delta_batch_skipping_null_values(
            catalog,
            &input.relation_id,
            &input.relation_version,
            &input.schema_fingerprint,
            std::slice::from_ref(&plan.group_key_column_id),
            count_column_id,
            &input.batches,
        )
        .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_input_batch",
        });
    }
    if let Some(count_column_id) = single_key_count_only_input_column(plan) {
        if single_key_plan_uses_runtime_aggregate_state(plan, catalog) {
            return arrow_record_batches_to_key_nullable_value_delta_batch(
                catalog,
                &input.relation_id,
                &input.relation_version,
                &input.schema_fingerprint,
                std::slice::from_ref(&plan.group_key_column_id),
                &plan.sum_value_column_id,
                &input.batches,
            )
            .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_input_batch",
            });
        }
        return arrow_record_batches_to_key_nullable_count_delta_batch(
            catalog,
            &input.relation_id,
            &input.relation_version,
            &input.schema_fingerprint,
            &plan.group_key_column_id,
            count_column_id,
            &input.batches,
        );
    }
    if single_key_nullable_value_count_input_column(plan).is_some()
        && !single_key_plan_uses_runtime_aggregate_state(plan, catalog)
    {
        return arrow_record_batches_to_key_value_delta_batch_skipping_null_values(
            catalog,
            &input.relation_id,
            &input.relation_version,
            &input.schema_fingerprint,
            std::slice::from_ref(&plan.group_key_column_id),
            &plan.sum_value_column_id,
            &input.batches,
        )
        .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_input_batch",
        });
    }
    if single_key_sum_coalesce_fallback(plan).is_some() {
        return arrow_record_batches_to_key_nullable_value_delta_batch(
            catalog,
            &input.relation_id,
            &input.relation_version,
            &input.schema_fingerprint,
            std::slice::from_ref(&plan.group_key_column_id),
            &plan.sum_value_column_id,
            &input.batches,
        )
        .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_input_batch",
        });
    }
    if single_key_plan_uses_runtime_aggregate_state(plan, catalog)
        && catalog_column_by_id(catalog, &plan.sum_value_column_id)?.nullable
    {
        return arrow_record_batches_to_key_nullable_value_delta_batch(
            catalog,
            &input.relation_id,
            &input.relation_version,
            &input.schema_fingerprint,
            std::slice::from_ref(&plan.group_key_column_id),
            &plan.sum_value_column_id,
            &input.batches,
        )
        .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_input_batch",
        });
    }
    arrow_record_batches_to_key_value_delta_batch(
        catalog,
        &input.relation_id,
        &input.relation_version,
        &input.schema_fingerprint,
        std::slice::from_ref(&plan.group_key_column_id),
        &plan.sum_value_column_id,
        &input.batches,
    )
    .map_err(
        |_error| StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_input_batch",
        },
    )
}

fn aggregate_group_input_delta_batch(
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedViewPlan,
    input: &RelationInputBatch,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if let Some(empty_delta) = published_input_empty_delta(input, catalog)? {
        return Ok(empty_delta);
    }
    if plan.aggregate_output_identity.is_none()
        && !plan.aggregate_outputs.iter().any(|output| {
            matches!(
                output.function,
                LogicalPlanAggregateFunctionV1::ArgMax { .. }
            )
        })
    {
        return single_key_input_delta_batch(catalog, plan, input);
    }
    let anchor = plan.group_key_column_id.clone();
    let mut value_column_ids = supported_view_plan_aggregate_outputs(plan)
        .into_iter()
        .filter_map(|aggregate| aggregate.input_column_id)
        .collect::<BTreeSet<_>>();
    for aggregate in &plan.aggregate_outputs {
        if let LogicalPlanAggregateFunctionV1::ArgMax {
            ordering_column_ordinal,
        } = aggregate.function
        {
            value_column_ids.insert(
                single_key_aggregate::arg_max_order_column(catalog, ordering_column_ordinal)?
                    .column_id
                    .clone(),
            );
        }
    }
    for key in supported_view_plan_group_keys(plan) {
        if let Some(column_id) = key.input_column_id {
            value_column_ids.insert(column_id);
        }
        if let Some(expression) = key.expression {
            value_column_ids.extend(projection_expr_column_ids(&expression));
        }
    }
    if let Some(predicate_expr) = &plan.predicate_expr {
        value_column_ids.extend(row_predicate_expr_column_ids(predicate_expr));
    }
    if let Some(predicate) = &plan.predicate {
        value_column_ids.insert(predicate.column_id.clone());
    }
    value_column_ids.remove(&anchor);
    value_column_ids.remove(&catalog.relation_schema.weight_column_id);
    // A bag's physical anchor is an ordinary nullable source column, not a PK.
    // Keep the existing adapter for keyed inputs, including its wider type support.
    if catalog.relation_schema.primary_key_column_ids.len() != 1 {
        return single_key_aggregate::bag_input_delta(catalog, plan, input, &value_column_ids);
    }
    if value_column_ids.is_empty() {
        return single_key_aggregate::bag_input_delta(catalog, plan, input, &value_column_ids);
    }
    arrow_record_batches_to_key_multi_value_delta_batch(
        catalog,
        &input.relation_id,
        &input.relation_version,
        &input.schema_fingerprint,
        std::slice::from_ref(&anchor),
        &value_column_ids.into_iter().collect::<Vec<_>>(),
        &input.batches,
    )
    .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
        field: "aggregate_group_input_batch",
    })
}

fn rekey_delta_batch_for_aggregate_group(
    delta: &DeltaBatch,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedViewPlan,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if plan.aggregate_output_identity.is_none() {
        return Ok(delta.clone());
    }
    let anchor = plan.group_key_column_id.clone();
    let group_keys = supported_view_plan_group_keys(plan);
    let mut records = Vec::with_capacity(delta.records().len());
    for record in delta.records() {
        let mut input = record
            .value
            .as_json()
            .as_object()
            .cloned()
            .ok_or_else(invalid_runtime_state)?;
        input.insert(anchor.clone(), record.key.as_json().clone());
        let values = group_keys
            .iter()
            .map(|key| {
                let value = if let Some(column_id) = &key.input_column_id {
                    input
                        .get(column_id)
                        .cloned()
                        .ok_or_else(invalid_runtime_state)?
                } else if let Some(expression) = &key.expression {
                    Value::Number(JsonNumber::from(evaluate_projection_expr(
                        expression, &input, catalog,
                    )?))
                } else {
                    return Err(invalid_runtime_state());
                };
                Ok((key.output_column_id.clone(), value))
            })
            .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?;
        let key = if supported_view_plan_is_singleton(plan) {
            singleton_aggregate_key("state")
        } else if let [(_, value)] = values.as_slice() {
            value.clone()
        } else {
            DeltaValue::from_json(Value::Object(values.into_iter().collect()))
                .as_json()
                .clone()
        };
        records.push(DeltaRecord::new(
            DeltaKey::from_json(key),
            DeltaValue::from_json(Value::Object(input)),
            record.weight,
        ));
    }
    Ok(DeltaBatch::from_records(records))
}

fn singleton_aggregate_key(domain: &str) -> Value {
    serde_json::json!({
        "$velorix_internal_key": {
            "domain": format!("aggregate_singleton_{domain}"),
            "version": 1
        }
    })
}

fn publish_aggregate_state(
    state: &DeltaBatch,
    plan: &SupportedViewPlan,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if !supported_view_plan_is_singleton(plan) {
        return Ok(state.clone());
    }
    let rows = state.net_rows().map_err(|_| invalid_runtime_state())?;
    let value = match rows.as_slice() {
        [] => {
            let aggregate_outputs = supported_view_plan_aggregate_outputs(plan);
            let empty = DeltaRecord::new(
                DeltaKey::from_json(singleton_aggregate_key("state")),
                DeltaValue::from_json(Value::Null),
                1,
            );
            zeroed_filtered_aggregate_record(&empty, &aggregate_outputs, true).value
        }
        [row] if row.weight == 1 => row.value.clone(),
        _ => return Err(invalid_runtime_state()),
    };
    Ok(DeltaBatch::from_records(vec![DeltaRecord::new(
        DeltaKey::from_json(singleton_aggregate_key("publication")),
        value,
        1,
    )]))
}

fn join_right_input_delta_batch(
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedJoinViewPlan,
    input: &RelationInputBatch,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if let Some(empty_delta) = published_input_empty_delta(input, catalog)? {
        return Ok(empty_delta);
    }
    let (_, right_join_key_column_ids) = join_key_column_ids(plan)?;
    let right_value_column_ids = supported_join_view_plan_right_value_column_ids(plan);
    if right_value_column_ids.is_empty() {
        let delta = arrow_record_batches_to_key_value_delta_batch(
            catalog,
            &input.relation_id,
            &input.relation_version,
            &input.schema_fingerprint,
            &right_join_key_column_ids,
            &plan.right_join_key_column_id,
            &input.batches,
        )
        .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_input_batch",
        })?;
        return normalize_composite_join_keys(delta, &right_join_key_column_ids);
    }
    if right_value_column_ids.len() == 1
        && !catalog_column_by_id(catalog, &right_value_column_ids[0])?.nullable
    {
        let delta = arrow_record_batches_to_key_value_delta_batch(
            catalog,
            &input.relation_id,
            &input.relation_version,
            &input.schema_fingerprint,
            &right_join_key_column_ids,
            &right_value_column_ids[0],
            &input.batches,
        )
        .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_input_batch",
        })?;
        return normalize_composite_join_keys(delta, &right_join_key_column_ids);
    }

    let delta = arrow_record_batches_to_key_multi_value_delta_batch(
        catalog,
        &input.relation_id,
        &input.relation_version,
        &input.schema_fingerprint,
        &right_join_key_column_ids,
        &right_value_column_ids,
        &input.batches,
    )
    .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
        field: "generic_join_input_batch",
    })?;
    normalize_composite_join_keys(delta, &right_join_key_column_ids)
}

fn join_left_input_delta_batch(
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedJoinViewPlan,
    input: &RelationInputBatch,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if let Some(empty_delta) = published_input_empty_delta(input, catalog)? {
        return Ok(empty_delta);
    }
    let (left_join_key_column_ids, _) = join_key_column_ids(plan)?;
    if join_plan_preserves_nullable_left_values(catalog, plan)? {
        let delta = arrow_record_batches_to_key_nullable_value_delta_batch(
            catalog,
            &input.relation_id,
            &input.relation_version,
            &input.schema_fingerprint,
            &left_join_key_column_ids,
            &plan.sum_value_column_id,
            &input.batches,
        )
        .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_input_batch",
        })?;
        return normalize_composite_join_keys(delta, &left_join_key_column_ids);
    }
    let convert = if join_nullable_value_count_input_column(catalog, plan)?.is_some() {
        arrow_record_batches_to_key_value_delta_batch_skipping_null_values
    } else {
        arrow_record_batches_to_key_value_delta_batch
    };
    let delta = convert(
        catalog,
        &input.relation_id,
        &input.relation_version,
        &input.schema_fingerprint,
        &left_join_key_column_ids,
        &plan.sum_value_column_id,
        &input.batches,
    )
    .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
        field: "generic_join_input_batch",
    })?;
    normalize_composite_join_keys(delta, &left_join_key_column_ids)
}

fn normalize_composite_join_keys(
    delta: DeltaBatch,
    key_column_ids: &[String],
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if key_column_ids.len() == 1 {
        return Ok(delta);
    }
    let records = delta
        .records()
        .iter()
        .map(|record| {
            let object = record.key.as_json().as_object().ok_or(
                StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_join_input_batch.composite_key",
                },
            )?;
            let values = key_column_ids
                .iter()
                .map(|column_id| {
                    object.get(column_id).cloned().ok_or(
                        StandingProgramRuntimeError::InvalidProgramIdentity {
                            field: "generic_join_input_batch.composite_key",
                        },
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(DeltaRecord::new(
                DeltaKey::from_json(Value::Array(values)),
                record.value.clone(),
                record.weight,
            ))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(DeltaBatch::from_records(records))
}

fn join_nullable_value_count_input_column<'a>(
    catalog: &VelorixRelationCatalogV1,
    plan: &'a SupportedJoinViewPlan,
) -> Result<Option<&'a str>, StandingProgramRuntimeError> {
    for output in supported_join_view_plan_aggregate_outputs(plan) {
        if matches!(
            output.function,
            LogicalPlanAggregateFunctionV1::Count | LogicalPlanAggregateFunctionV1::CountDistinct
        ) && output.input_column_id.as_deref() == Some(plan.sum_value_column_id.as_str())
            && catalog_column_by_id(catalog, &plan.sum_value_column_id)?.nullable
        {
            return Ok(Some(plan.sum_value_column_id.as_str()));
        }
    }
    Ok(None)
}

fn join_plan_preserves_nullable_left_values(
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedJoinViewPlan,
) -> Result<bool, StandingProgramRuntimeError> {
    Ok(
        join_plan_uses_runtime_aggregate_state_for_catalog(plan, catalog)
            && catalog_column_by_id(catalog, &plan.sum_value_column_id)?.nullable,
    )
}

fn validate_input_matches_one_schema(
    input: &RelationInputBatch,
    schemas: &[RelationSchema],
    field: &'static str,
) -> Result<(), StandingProgramRuntimeError> {
    if schemas
        .iter()
        .any(|schema| validate_input_matches_schema(input, schema, field).is_ok())
    {
        Ok(())
    } else {
        Err(StandingProgramRuntimeError::InvalidProgramIdentity { field })
    }
}

fn advance_input_frontier(
    frontiers: &mut Vec<RelationFrontier>,
    input: &RelationInputBatch,
) -> Result<(), StandingProgramRuntimeError> {
    if let Some(frontier) = frontiers.iter_mut().find(|frontier| {
        frontier.relation_id == input.relation_id
            && frontier.relation_version == input.relation_version
            && frontier.stream_id == input.stream_id
            && frontier.partition_id == input.partition_id
    }) {
        if input.start_offset_inclusive != frontier.committed_offset_exclusive {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "input_frontier.offset_range",
            });
        }
        frontier.committed_offset_exclusive = input.end_offset_exclusive;
    } else {
        frontiers.push(RelationFrontier {
            relation_id: input.relation_id.clone(),
            relation_version: input.relation_version.clone(),
            stream_id: input.stream_id.clone(),
            partition_id: input.partition_id,
            committed_offset_exclusive: input.end_offset_exclusive,
        });
    }
    frontiers.sort_by(|left, right| {
        (
            &left.relation_id,
            &left.relation_version,
            &left.stream_id,
            left.partition_id,
        )
            .cmp(&(
                &right.relation_id,
                &right.relation_version,
                &right.stream_id,
                right.partition_id,
            ))
    });
    Ok(())
}

pub fn advance_input_event_time_frontier(
    frontiers: &mut Vec<InputEventTimeFrontier>,
    input: &RelationInputBatch,
) -> Result<(), StandingProgramRuntimeError> {
    let Some(watermark) = &input.event_time_watermark else {
        return Ok(());
    };
    if watermark.stream_id.trim().is_empty() || watermark.event_time_column_id.trim().is_empty() {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "input_event_time_watermark",
        });
    }
    if watermark.watermark_ns > watermark.max_observed_event_time_ns {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "input_event_time_watermark",
        });
    }

    if let Some(frontier) = frontiers.iter_mut().find(|frontier| {
        frontier.relation_id == input.relation_id
            && frontier.relation_version == input.relation_version
            && frontier.schema_fingerprint == input.schema_fingerprint
            && frontier.stream_id == watermark.stream_id
            && frontier.partition_id == watermark.partition_id
    }) {
        if frontier.event_time_column_id != watermark.event_time_column_id
            || watermark.max_observed_event_time_ns < frontier.max_observed_event_time_ns
            || watermark.watermark_ns < frontier.watermark_ns
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "input_event_time_watermark",
            });
        }
        frontier.max_observed_event_time_ns = watermark.max_observed_event_time_ns;
        frontier.watermark_ns = watermark.watermark_ns;
        frontiers.sort_by(|left, right| {
            (
                &left.relation_id,
                &left.relation_version,
                &left.schema_fingerprint,
                &left.stream_id,
                left.partition_id,
                &left.event_time_column_id,
            )
                .cmp(&(
                    &right.relation_id,
                    &right.relation_version,
                    &right.schema_fingerprint,
                    &right.stream_id,
                    right.partition_id,
                    &right.event_time_column_id,
                ))
        });
        return Ok(());
    }

    frontiers.push(InputEventTimeFrontier {
        relation_id: input.relation_id.clone(),
        relation_version: input.relation_version.clone(),
        schema_fingerprint: input.schema_fingerprint.clone(),
        stream_id: watermark.stream_id.clone(),
        partition_id: watermark.partition_id,
        event_time_column_id: watermark.event_time_column_id.clone(),
        max_observed_event_time_ns: watermark.max_observed_event_time_ns,
        watermark_ns: watermark.watermark_ns,
    });
    frontiers.sort_by(|left, right| {
        (
            &left.relation_id,
            &left.relation_version,
            &left.schema_fingerprint,
            &left.stream_id,
            left.partition_id,
            &left.event_time_column_id,
        )
            .cmp(&(
                &right.relation_id,
                &right.relation_version,
                &right.schema_fingerprint,
                &right.stream_id,
                right.partition_id,
                &right.event_time_column_id,
            ))
    });
    Ok(())
}

fn validate_checkpoint_frontiers(
    checkpoint: &RuntimeCheckpoint,
    payload: &GenericCheckpointPayload,
) -> Result<(), StandingProgramRuntimeError> {
    for frontier in &checkpoint.input_frontiers {
        if frontier.relation_id != payload.input_schema.relation_id
            || frontier.relation_version != payload.input_schema.relation_version
        {
            return Err(invalid_checkpoint());
        }
    }
    if checkpoint.output_frontiers.len() != checkpoint.identity.view_ids.len() {
        return Err(invalid_checkpoint());
    }
    for view_id in &checkpoint.identity.view_ids {
        let Some(frontier) = checkpoint
            .output_frontiers
            .iter()
            .find(|frontier| &frontier.view_id == view_id)
        else {
            return Err(invalid_checkpoint());
        };
        if frontier.committed_epoch != checkpoint.logical_epoch {
            return Err(invalid_checkpoint());
        }
    }
    Ok(())
}

fn validate_join_checkpoint_frontiers(
    checkpoint: &RuntimeCheckpoint,
    payload: &JoinCheckpointPayload,
) -> Result<(), StandingProgramRuntimeError> {
    for frontier in &checkpoint.input_frontiers {
        if !payload.input_schemas.iter().any(|schema| {
            schema.relation_id == frontier.relation_id
                && schema.relation_version == frontier.relation_version
        }) {
            return Err(invalid_checkpoint());
        }
    }
    if checkpoint.output_frontiers.len() != checkpoint.identity.view_ids.len() {
        return Err(invalid_checkpoint());
    }
    for view_id in &checkpoint.identity.view_ids {
        let Some(frontier) = checkpoint
            .output_frontiers
            .iter()
            .find(|frontier| &frontier.view_id == view_id)
        else {
            return Err(invalid_checkpoint());
        };
        if frontier.committed_epoch != checkpoint.logical_epoch {
            return Err(invalid_checkpoint());
        }
    }
    Ok(())
}

fn validate_checkpoint_frontiers_for_schemas(
    checkpoint: &RuntimeCheckpoint,
    input_schemas: &[RelationSchema],
) -> Result<(), StandingProgramRuntimeError> {
    for frontier in &checkpoint.input_frontiers {
        if !input_schemas.iter().any(|schema| {
            schema.relation_id == frontier.relation_id
                && schema.relation_version == frontier.relation_version
        }) {
            return Err(invalid_checkpoint());
        }
    }
    if checkpoint.output_frontiers.len() != checkpoint.identity.view_ids.len() {
        return Err(invalid_checkpoint());
    }
    for view_id in &checkpoint.identity.view_ids {
        let Some(frontier) = checkpoint
            .output_frontiers
            .iter()
            .find(|frontier| &frontier.view_id == view_id)
        else {
            return Err(invalid_checkpoint());
        };
        if frontier.committed_epoch != checkpoint.logical_epoch {
            return Err(invalid_checkpoint());
        }
    }
    Ok(())
}

fn validate_input_event_time_frontiers_for_catalogs(
    checkpoint: &RuntimeCheckpoint,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<(), StandingProgramRuntimeError> {
    let mut seen = BTreeSet::new();
    for frontier in &checkpoint.input_event_time_frontiers {
        if frontier.stream_id.trim().is_empty()
            || frontier.event_time_column_id.trim().is_empty()
            || frontier.watermark_ns > frontier.max_observed_event_time_ns
        {
            return Err(invalid_checkpoint());
        }
        if !seen.insert((
            frontier.relation_id.as_str(),
            frontier.relation_version.as_str(),
            frontier.schema_fingerprint.as_str(),
            frontier.stream_id.as_str(),
            frontier.partition_id,
        )) {
            return Err(invalid_checkpoint());
        }
        let Some(catalog) = catalogs.iter().find(|catalog| {
            catalog.relation_schema.relation_id == frontier.relation_id
                && catalog.relation_schema.relation_version == frontier.relation_version
                && catalog.schema_fingerprint.as_str() == frontier.schema_fingerprint
        }) else {
            return Err(invalid_checkpoint());
        };
        let Some(event_time_column_id) = &catalog.relation_schema.event_time_column_id else {
            return Err(invalid_checkpoint());
        };
        if event_time_column_id != &frontier.event_time_column_id {
            return Err(invalid_checkpoint());
        }
        let Some(column) = catalog
            .relation_schema
            .columns
            .iter()
            .find(|column| column.column_id == *event_time_column_id)
        else {
            return Err(invalid_checkpoint());
        };
        match column.physical_arrow_type {
            ArrowPhysicalTypeV1::Int64
            | ArrowPhysicalTypeV1::Date32
            | ArrowPhysicalTypeV1::TimestampNanosecond { .. } => {}
            _ => return Err(invalid_checkpoint()),
        }
    }
    Ok(())
}

fn validate_join_supported_schemas(
    catalogs: &[VelorixRelationCatalogV1],
    inputs: &[RelationSchema],
    output: &RelationSchema,
    plan: &SupportedJoinViewPlan,
) -> Result<(), StandingProgramRuntimeError> {
    let self_join = supported_join_view_plan_is_self_join(plan);
    if (self_join && catalogs.len() != 1) || (!self_join && catalogs.len() != 2) {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity { field: "catalogs" });
    }
    let left_catalog = join_left_catalog(plan, catalogs)?;
    let right_catalog = join_right_catalog(plan, catalogs)?;
    validate_join_metadata_aliases(plan, catalogs)?;
    let expected_inputs = catalogs
        .iter()
        .map(|catalog| {
            catalog.validate().map_err(|_| {
                StandingProgramRuntimeError::InvalidProgramIdentity { field: "catalog" }
            })?;
            catalog_input_relation_schema(catalog).map_err(|_| {
                StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "input_schema",
                }
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    if expected_inputs != inputs {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "input_schemas",
        });
    }
    let aggregate_outputs = supported_join_view_plan_aggregate_outputs(plan);
    if supported_join_view_plan_is_singleton(plan) {
        if output.primary_key.is_empty()
            && output.columns.len() == aggregate_outputs.len()
            && output
                .columns
                .iter()
                .zip(aggregate_outputs.iter())
                .all(|(column, aggregate)| {
                    column.name == aggregate.output_column_id
                        && join_aggregate_output_sql_type(left_catalog, right_catalog, aggregate)
                            .is_ok_and(|data_type| column.data_type == data_type)
                        && !column.nullable
                })
        {
            return Ok(());
        }
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "output_schema",
        });
    }
    let [key, aggregate_columns @ ..] = output.columns.as_slice() else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "output_schema.columns",
        });
    };
    if aggregate_columns.len() != aggregate_outputs.len() {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "output_schema.columns",
        });
    }
    let group_key_catalog = join_catalog_for_relation(catalogs, &plan.group_key_relation_id)?;
    let group_key = catalog_column(group_key_catalog, &plan.group_key_column_id)?;
    let expected_key_type = sql_type_from_catalog_column(group_key)?;
    let expected_key_name = if plan.output_key_column_id.is_empty() {
        group_key.name.clone()
    } else {
        plan.output_key_column_id.clone()
    };
    if output.primary_key != vec![key.name.clone()]
        || key.name != expected_key_name
        || key.data_type != expected_key_type
        || key.nullable != group_key.nullable
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "output_schema",
        });
    }
    for (column, aggregate) in aggregate_columns.iter().zip(aggregate_outputs.iter()) {
        let expected_nullable =
            join_aggregate_output_is_nullable(plan, aggregate, left_catalog, right_catalog);
        if column.name != aggregate.output_column_id
            || column.data_type
                != join_aggregate_output_sql_type(left_catalog, right_catalog, aggregate)?
            || column.nullable != expected_nullable
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "output_schema",
            });
        }
    }
    Ok(())
}

fn validate_join_plan_matches_catalogs(
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<(), StandingProgramRuntimeError> {
    let left = join_left_catalog(plan, catalogs)?;
    let right = join_right_catalog(plan, catalogs)?;
    let same_relation = plan.left_input_relation_id == plan.right_input_relation_id;
    let self_join = supported_join_view_plan_is_self_join(plan);
    if same_relation != self_join
        || (self_join
            && (plan.left_input_instance_id.as_deref() != Some(LEFT_JOIN_INPUT_INSTANCE_ID_V1)
                || plan.right_input_instance_id.as_deref()
                    != Some(RIGHT_JOIN_INPUT_INSTANCE_ID_V1)))
        || (!self_join
            && (plan.left_input_instance_id.is_some()
                || plan.right_input_instance_id.is_some()
                || supported_join_view_plan_is_singleton(plan)))
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.input_instances",
        });
    }
    join_aggregate_value_mode(left, plan)?;
    let (left_join_key_column_ids, right_join_key_column_ids) = join_key_column_ids(plan)?;
    let left_join_key_set = left_join_key_column_ids.iter().collect::<BTreeSet<_>>();
    let right_join_key_set = right_join_key_column_ids.iter().collect::<BTreeSet<_>>();
    let left_primary_key_set = left
        .relation_schema
        .primary_key_column_ids
        .iter()
        .collect::<BTreeSet<_>>();
    let right_primary_key_set = right
        .relation_schema
        .primary_key_column_ids
        .iter()
        .collect::<BTreeSet<_>>();
    let covers_primary_keys =
        left_join_key_set == left_primary_key_set && right_join_key_set == right_primary_key_set;
    let non_primary_scalar = if left_join_key_column_ids.len() == 1 {
        let left_key = catalog_column(left, &left_join_key_column_ids[0])?;
        let right_key = catalog_column(right, &right_join_key_column_ids[0])?;
        !covers_primary_keys
            && matches!(
                plan.join_kind,
                SupportedJoinKind::Inner | SupportedJoinKind::Left
            )
            && left_key.column_id != left.relation_schema.weight_column_id
            && right_key.column_id != right.relation_schema.weight_column_id
            && !left_key.nullable
            && !right_key.nullable
            && supported_runtime_scalar_join_key_atom(&left_key.physical_arrow_type)
            && supported_runtime_scalar_join_key_atom(&right_key.physical_arrow_type)
    } else {
        false
    };
    let expected_join_key_domain =
        non_primary_scalar.then_some(SupportedJoinKeyDomainV1::NonPrimaryNonNullScalarV1);
    if (!covers_primary_keys && !non_primary_scalar)
        || plan.join_key_domain != expected_join_key_domain
        || plan.sum_value_relation_id != left.relation_schema.relation_id
        || (plan.join_kind != SupportedJoinKind::Inner && left_join_key_column_ids.len() > 1)
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan",
        });
    }
    for (left_key, right_key) in left_join_key_column_ids
        .iter()
        .zip(right_join_key_column_ids.iter())
    {
        if catalog_column(left, left_key)?.physical_arrow_type
            != catalog_column(right, right_key)?.physical_arrow_type
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_join_view_plan",
            });
        }
    }
    if !supported_join_view_plan_is_singleton(plan) {
        let group_key_catalog = join_catalog_for_relation(catalogs, &plan.group_key_relation_id)?;
        let group_key = catalog_column(group_key_catalog, &plan.group_key_column_id)?;
        let valid_group_key = (plan.group_key_relation_id == left.relation_schema.relation_id
            && left_join_key_column_ids.contains(&group_key.column_id))
            || (plan.group_key_relation_id == right.relation_schema.relation_id
                && right_join_key_column_ids.contains(&group_key.column_id));
        let right_payload_group = plan.join_kind == SupportedJoinKind::Inner
            && plan.group_key_relation_id == right.relation_schema.relation_id
            && !group_key.nullable
            && !catalog_column(left, &plan.sum_value_column_id)?.nullable
            && supported_join_view_plan_right_value_column_ids(plan).contains(&group_key.column_id);
        let left_payload_group = plan.join_kind == SupportedJoinKind::Left
            && plan.group_key_relation_id == left.relation_schema.relation_id
            && group_key.column_id == plan.sum_value_column_id
            && group_key.column_id != left.relation_schema.weight_column_id
            && supported_runtime_scalar_join_key_atom(&group_key.physical_arrow_type);
        if !valid_group_key && !right_payload_group && !left_payload_group {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_join_view_plan.group_key",
            });
        }
    }
    let aggregate_outputs = supported_join_view_plan_aggregate_outputs(plan);
    if join_group_key_is_payload(plan) {
        for output in &aggregate_outputs {
            if output.function == LogicalPlanAggregateFunctionV1::Sum {
                let catalog = if output.input_relation_side
                    == Some(SupportedAggregateInputRelationSide::Right)
                {
                    right
                } else {
                    left
                };
                let column_id = output
                    .input_column_id
                    .as_deref()
                    .ok_or_else(invalid_runtime_state)?;
                if !matches!(
                    catalog_column(catalog, column_id)?.physical_arrow_type,
                    ArrowPhysicalTypeV1::Int64
                        | ArrowPhysicalTypeV1::Float64
                        | ArrowPhysicalTypeV1::Decimal128 { .. }
                ) {
                    return Err(invalid_runtime_state());
                }
            }
        }
    }
    if self_join
        && (!supported_join_view_plan_is_singleton(plan)
            || plan.join_kind != SupportedJoinKind::Inner
            || plan.composite_equality.is_some()
            || plan.join_key_domain != Some(SupportedJoinKeyDomainV1::NonPrimaryNonNullScalarV1)
            || !plan.aggregate_filter_exprs.is_empty()
            || plan.predicate.is_some()
            || !plan.predicates.is_empty()
            || plan.predicate_expr.is_some()
            || plan.having.is_some()
            || plan.having_expr.is_some()
            || plan.top_k.is_some()
            || !matches!(aggregate_outputs.as_slice(), [output]
                if output.function == LogicalPlanAggregateFunctionV1::Count
                    && output.input_column_id.is_none()
                    && output.input_expression.is_none()
                    && output.input_relation_side.is_none()))
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.self_join",
        });
    }
    if plan.join_kind == SupportedJoinKind::Left
        && plan.group_key_relation_id != plan.left_input_relation_id
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.left_join",
        });
    }
    let right_value_column_ids = supported_join_view_plan_right_value_column_ids(plan);
    for column_id in &right_value_column_ids {
        let column = catalog_column(right, column_id)?;
        if column.column_id == right.relation_schema.weight_column_id {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_join_view_plan.right_value_column",
            });
        }
    }
    let mut output_ids = BTreeSet::new();
    for output in &aggregate_outputs {
        if output.output_column_id.is_empty()
            || !output_ids.insert(output.output_column_id.to_ascii_lowercase())
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_join_view_plan.aggregate_outputs",
            });
        }
        if let Some(expression) = &output.input_expression {
            if !matches!(
                output.function,
                LogicalPlanAggregateFunctionV1::Sum
                    | LogicalPlanAggregateFunctionV1::Avg
                    | LogicalPlanAggregateFunctionV1::Min
                    | LogicalPlanAggregateFunctionV1::Max
            ) {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_join_view_plan.aggregate_outputs.input_expression",
                });
            }
            let Some(input_column_id) = output.input_column_id.as_deref() else {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_join_view_plan.aggregate_outputs.input_expression",
                });
            };
            let columns = projection_expr_column_ids(expression);
            if columns.len() != 1 || columns[0] != input_column_id {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_join_view_plan.aggregate_outputs.input_expression",
                });
            }
            let catalog =
                if output.input_relation_side == Some(SupportedAggregateInputRelationSide::Right) {
                    right
                } else {
                    left
                };
            catalog_column(catalog, input_column_id)?;
        }
        match output.function {
            LogicalPlanAggregateFunctionV1::Sum
            | LogicalPlanAggregateFunctionV1::Avg
            | LogicalPlanAggregateFunctionV1::Min
            | LogicalPlanAggregateFunctionV1::Max
                if join_aggregate_uses_left_value(output, plan) => {}
            LogicalPlanAggregateFunctionV1::Sum
            | LogicalPlanAggregateFunctionV1::Avg
            | LogicalPlanAggregateFunctionV1::Min
            | LogicalPlanAggregateFunctionV1::Max
                if join_aggregate_uses_right_value(output, &right_value_column_ids) => {}
            LogicalPlanAggregateFunctionV1::Count if output.input_column_id.is_none() => {}
            LogicalPlanAggregateFunctionV1::Count
            | LogicalPlanAggregateFunctionV1::CountDistinct
                if join_aggregate_uses_left_value(output, plan) => {}
            LogicalPlanAggregateFunctionV1::Count
            | LogicalPlanAggregateFunctionV1::CountDistinct
                if join_aggregate_uses_right_value(output, &right_value_column_ids) => {}
            _ => {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_join_view_plan.aggregate_outputs",
                });
            }
        }
    }
    for (output_column_id, predicate_expr) in &plan.aggregate_filter_exprs {
        let Some(output) = aggregate_outputs
            .iter()
            .find(|output| output.output_column_id == *output_column_id)
        else {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_join_view_plan.aggregate_filter_exprs",
            });
        };
        if !matches!(
            output.function,
            LogicalPlanAggregateFunctionV1::Sum
                | LogicalPlanAggregateFunctionV1::Count
                | LogicalPlanAggregateFunctionV1::CountDistinct
                | LogicalPlanAggregateFunctionV1::Avg
                | LogicalPlanAggregateFunctionV1::Min
                | LogicalPlanAggregateFunctionV1::Max
                | LogicalPlanAggregateFunctionV1::ApproxQuantile { .. }
        ) {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_join_view_plan.aggregate_filter_exprs",
            });
        }
        for predicate in predicate_expr.leaf_predicates() {
            let catalog = join_catalog_for_relation(catalogs, &predicate.relation_id)?;
            let column = catalog_column(catalog, &predicate.predicate.column_id)?;
            let valid_left = predicate.relation_id == plan.left_input_relation_id
                && (left_join_key_column_ids.contains(&column.column_id)
                    || column.column_id == plan.sum_value_column_id);
            let valid_right = predicate.relation_id == plan.right_input_relation_id
                && (right_join_key_column_ids.contains(&column.column_id)
                    || right_value_column_ids
                        .iter()
                        .any(|column_id| column_id == &column.column_id));
            if !valid_left && !valid_right {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_join_view_plan.aggregate_filter_exprs",
                });
            }
        }
        validate_join_predicate_expr_for_runtime(
            predicate_expr,
            plan,
            catalogs,
            &right_value_column_ids,
            "generic_join_view_plan.aggregate_filter_exprs",
        )?;
    }
    validate_having_predicates_for_outputs(
        plan.having.as_ref(),
        plan.having_expr.as_ref(),
        &aggregate_outputs,
        "generic_join_view_plan.having",
    )?;
    for predicate in supported_join_view_plan_predicates(plan) {
        let catalog = join_catalog_for_relation(catalogs, &predicate.relation_id)?;
        let column = catalog_column(catalog, &predicate.predicate.column_id)?;
        let valid_left = predicate.relation_id == plan.left_input_relation_id
            && (left_join_key_column_ids.contains(&column.column_id)
                || column.column_id == plan.sum_value_column_id);
        let valid_right = predicate.relation_id == plan.right_input_relation_id
            && (right_join_key_column_ids.contains(&column.column_id)
                || right_value_column_ids
                    .iter()
                    .any(|column_id| column_id == &column.column_id));
        if !valid_left && !valid_right {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_join_view_plan.predicate",
            });
        }
    }
    if let Some(predicate_expr) = &plan.predicate_expr {
        validate_join_predicate_expr_for_runtime(
            predicate_expr,
            plan,
            catalogs,
            &right_value_column_ids,
            "generic_join_view_plan.predicate",
        )?;
    }
    Ok(())
}

fn supported_runtime_scalar_join_key_atom(physical_type: &ArrowPhysicalTypeV1) -> bool {
    !matches!(
        physical_type,
        ArrowPhysicalTypeV1::List { .. }
            | ArrowPhysicalTypeV1::Struct { .. }
            | ArrowPhysicalTypeV1::Map { .. }
    )
}

fn join_key_column_ids(
    plan: &SupportedJoinViewPlan,
) -> Result<(Vec<String>, Vec<String>), StandingProgramRuntimeError> {
    let pairs = supported_join_view_plan_key_pairs(plan).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.composite_equality",
        }
    })?;
    Ok((
        pairs
            .iter()
            .map(|pair| pair.left_column_id.clone())
            .collect(),
        pairs
            .iter()
            .map(|pair| pair.right_column_id.clone())
            .collect(),
    ))
}

fn validate_join_predicate_expr_for_runtime(
    predicate_expr: &JoinPredicateExpr,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
    right_value_column_ids: &[String],
    field: &'static str,
) -> Result<(), StandingProgramRuntimeError> {
    match predicate_expr {
        JoinPredicateExpr::Atom { predicate } => validate_join_row_predicate_for_runtime(
            predicate,
            plan,
            catalogs,
            right_value_column_ids,
            field,
        ),
        JoinPredicateExpr::ScalarInt64Comparison {
            relation_id, left, ..
        } => validate_join_scalar_int64_predicate_for_runtime(
            relation_id,
            left,
            plan,
            catalogs,
            right_value_column_ids,
            field,
        ),
        JoinPredicateExpr::ScalarInt64ExpressionComparison {
            left_relation_id,
            left,
            right_relation_id,
            right,
            ..
        } => {
            if left_relation_id == right_relation_id {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity { field });
            }
            validate_join_scalar_int64_predicate_for_runtime(
                left_relation_id,
                left,
                plan,
                catalogs,
                right_value_column_ids,
                field,
            )?;
            validate_join_scalar_int64_predicate_for_runtime(
                right_relation_id,
                right,
                plan,
                catalogs,
                right_value_column_ids,
                field,
            )
        }
        JoinPredicateExpr::And { left, right } | JoinPredicateExpr::Or { left, right } => {
            validate_join_predicate_expr_for_runtime(
                left,
                plan,
                catalogs,
                right_value_column_ids,
                field,
            )?;
            validate_join_predicate_expr_for_runtime(
                right,
                plan,
                catalogs,
                right_value_column_ids,
                field,
            )
        }
    }
}

fn validate_join_row_predicate_for_runtime(
    predicate: &JoinRowPredicate,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
    right_value_column_ids: &[String],
    field: &'static str,
) -> Result<(), StandingProgramRuntimeError> {
    let catalog = join_catalog_for_relation(catalogs, &predicate.relation_id)?;
    let column = catalog_column(catalog, &predicate.predicate.column_id)?;
    if join_predicate_column_is_runtime_visible(
        &predicate.relation_id,
        &column.column_id,
        plan,
        right_value_column_ids,
    ) {
        Ok(())
    } else {
        Err(StandingProgramRuntimeError::InvalidProgramIdentity { field })
    }
}

fn validate_join_scalar_int64_predicate_for_runtime(
    relation_id: &str,
    left: &SupportedProjectionExpr,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
    right_value_column_ids: &[String],
    field: &'static str,
) -> Result<(), StandingProgramRuntimeError> {
    let catalog = join_catalog_for_relation(catalogs, relation_id)?;
    validate_filter_project_projection_expr(catalog, left)
        .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity { field })?;
    let column_ids = projection_expr_column_ids(left);
    let [column_id] = column_ids.as_slice() else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity { field });
    };
    if join_predicate_column_is_runtime_visible(
        relation_id,
        column_id,
        plan,
        right_value_column_ids,
    ) {
        Ok(())
    } else {
        Err(StandingProgramRuntimeError::InvalidProgramIdentity { field })
    }
}

fn join_predicate_column_is_runtime_visible(
    relation_id: &str,
    column_id: &str,
    plan: &SupportedJoinViewPlan,
    right_value_column_ids: &[String],
) -> bool {
    let pairs = supported_join_view_plan_key_pairs(plan).unwrap_or_default();
    let valid_left = relation_id == plan.left_input_relation_id
        && (pairs.iter().any(|pair| pair.left_column_id == column_id)
            || column_id == plan.sum_value_column_id);
    let valid_right = relation_id == plan.right_input_relation_id
        && (pairs.iter().any(|pair| pair.right_column_id == column_id)
            || right_value_column_ids
                .iter()
                .any(|right_column_id| right_column_id == column_id));
    valid_left || valid_right
}

fn join_aggregate_uses_left_value(
    output: &SupportedAggregateOutput,
    plan: &SupportedJoinViewPlan,
) -> bool {
    output.input_column_id.as_deref() == Some(plan.sum_value_column_id.as_str())
        && output
            .input_relation_side
            .unwrap_or(SupportedAggregateInputRelationSide::Left)
            == SupportedAggregateInputRelationSide::Left
}

fn join_aggregate_uses_right_value(
    output: &SupportedAggregateOutput,
    right_value_column_ids: &[String],
) -> bool {
    output.input_relation_side == Some(SupportedAggregateInputRelationSide::Right)
        && output.input_column_id.as_ref().is_some_and(|column_id| {
            right_value_column_ids
                .iter()
                .any(|right| right == column_id)
        })
}

fn validate_join_sql_or_logical_plan(
    view_sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    output_schema: &RelationSchema,
    plan: &SupportedJoinViewPlan,
    logical_plan: &VelorixLogicalViewPlanV1,
) -> Result<(), StandingProgramRuntimeError> {
    match validate_supported_join_view_sql(view_sql, catalogs) {
        Ok(mut compiled_plan) => {
            normalize_legacy_join_plan_input_relation_sides(&mut compiled_plan);
            if compiled_plan != *plan {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_join_view_plan",
                });
            }
            let compiled_logical_plan =
                lower_supported_join_view_sql_to_logical_plan(view_sql, catalogs, output_schema)
                    .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "logical_join_view_plan",
                    })?;
            if compiled_logical_plan != *logical_plan {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "logical_join_view_plan",
                });
            }
            Ok(())
        }
        Err(_) if join_plan_uses_runtime_aggregate_state(plan) => {
            if logical_plan.view_sql != view_sql
                || logical_plan.output_relation.relation_id != output_schema.relation_id
                || logical_plan.output_relation.relation_version != output_schema.relation_version
                || logical_plan.output_relation.schema_fingerprint
                    != output_schema.schema_fingerprint
            {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "logical_join_view_plan",
                });
            }
            match &logical_plan.execution {
                VelorixLogicalViewExecutionV1::TwoInputJoinSumCount { plan: logical_plan } => {
                    if logical_plan.as_ref() == plan {
                        Ok(())
                    } else {
                        Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                            field: "logical_join_view_plan",
                        })
                    }
                }
                _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "logical_join_view_plan",
                }),
            }
        }
        Err(_) => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan",
        }),
    }
}

fn join_left_catalog<'a>(
    plan: &SupportedJoinViewPlan,
    catalogs: &'a [VelorixRelationCatalogV1],
) -> Result<&'a VelorixRelationCatalogV1, StandingProgramRuntimeError> {
    join_catalog_for_relation(catalogs, &plan.left_input_relation_id)
}

fn join_right_catalog<'a>(
    plan: &SupportedJoinViewPlan,
    catalogs: &'a [VelorixRelationCatalogV1],
) -> Result<&'a VelorixRelationCatalogV1, StandingProgramRuntimeError> {
    join_catalog_for_relation(catalogs, &plan.right_input_relation_id)
}

fn join_catalog_for_relation<'a>(
    catalogs: &'a [VelorixRelationCatalogV1],
    relation_id: &str,
) -> Result<&'a VelorixRelationCatalogV1, StandingProgramRuntimeError> {
    catalogs
        .iter()
        .find(|catalog| catalog.relation_schema.relation_id == relation_id)
        .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_catalog",
        })
}

fn new_join_operator() -> JoinOperator {
    KeyedEquiJoin::new(
        join_output_value as fn(&DeltaValue, &DeltaValue) -> Result<DeltaValue, OperatorError>,
    )
}

fn restore_join_operator(
    left_state: &DeltaBatch,
    right_state: &DeltaBatch,
) -> Result<JoinOperator, StandingProgramRuntimeError> {
    let mut join = new_join_operator();
    join.restore_state(left_state, right_state)
        .map_err(|_| invalid_runtime_state())?;
    Ok(join)
}

fn join_output_value(left: &DeltaValue, right: &DeltaValue) -> Result<DeltaValue, OperatorError> {
    Ok(DeltaValue::from_json(serde_json::json!({
        JOIN_LEFT_VALUE_FIELD: left.as_json(),
        JOIN_RIGHT_VALUE_FIELD: right.as_json(),
    })))
}

fn unmatched_left_join_output_value(left: &DeltaValue) -> Result<DeltaValue, OperatorError> {
    join_output_value(left, &DeltaValue::from_json(Value::Null))
}

fn unmatched_right_join_output_value(right: &DeltaValue) -> Result<DeltaValue, OperatorError> {
    join_output_value(&DeltaValue::from_json(Value::Null), right)
}

fn only_schema(
    schemas: &[RelationSchema],
    field: &'static str,
) -> Result<RelationSchema, StandingProgramRuntimeError> {
    let [schema] = schemas else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity { field });
    };
    Ok(schema.clone())
}

fn validate_builtin_runtime_identity(
    identity: &StandingProgramIdentity,
) -> Result<(), StandingProgramRuntimeError> {
    if identity
        .builtin_runtime_identities
        .iter()
        .any(|runtime| runtime.name == CRATE_NAME)
    {
        Ok(())
    } else {
        Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "builtin_runtime_identities",
        })
    }
}

fn validate_supported_schemas(
    catalog: &VelorixRelationCatalogV1,
    input: &RelationSchema,
    output: &RelationSchema,
    plan: &SupportedViewPlan,
) -> Result<(), StandingProgramRuntimeError> {
    catalog
        .validate()
        .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity { field: "catalog" })?;
    let expected_input = catalog_input_relation_schema(catalog).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "input_schema",
        }
    })?;
    if &expected_input != input {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "input_schema",
        });
    }
    let group_keys = supported_view_plan_group_keys(plan);
    if output.columns.len() < group_keys.len() {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "output_schema.columns",
        });
    }
    let (key_columns, aggregate_columns) = output.columns.split_at(group_keys.len());
    if output.primary_key
        != key_columns
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>()
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "output_schema",
        });
    }
    for (output_key, group_key) in key_columns.iter().zip(group_keys.iter()) {
        let (expected_type, expected_nullable) =
            if let Some(input_column_id) = &group_key.input_column_id {
                let input_column = catalog_column(catalog, input_column_id)?;
                (
                    sql_type_from_catalog_column(input_column)?,
                    input_column.nullable,
                )
            } else if group_key.expression.is_some() {
                (SqlDataType::Int64, false)
            } else {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "output_schema",
                });
            };
        if output_key.name != group_key.output_column_id
            || output_key.data_type != expected_type
            || output_key.nullable != expected_nullable
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "output_schema",
            });
        }
    }
    let aggregate_outputs = supported_view_plan_aggregate_outputs(plan);
    if aggregate_columns.len() != aggregate_outputs.len() {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "output_schema.columns",
        });
    }
    for (column, aggregate) in aggregate_columns.iter().zip(aggregate_outputs.iter()) {
        let aggregate_may_be_null = aggregate_output_may_be_null(catalog, plan, aggregate)?;
        if column.name != aggregate.output_column_id
            || column.data_type != aggregate_output_sql_type(catalog, aggregate)?
            || (aggregate_may_be_null && !column.nullable)
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "output_schema",
            });
        }
    }
    Ok(())
}

fn aggregate_output_may_be_null(
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedViewPlan,
    aggregate: &SupportedAggregateOutput,
) -> Result<bool, StandingProgramRuntimeError> {
    if matches!(
        aggregate.function,
        LogicalPlanAggregateFunctionV1::Count | LogicalPlanAggregateFunctionV1::CountDistinct
    ) {
        return Ok(false);
    }
    if supported_view_plan_is_singleton(plan)
        || plan
            .aggregate_filter_exprs
            .iter()
            .any(|(output_id, _)| output_id == &aggregate.output_column_id)
    {
        return Ok(true);
    }
    if let Some(expr) = &aggregate.input_expression {
        return aggregate_expression_may_be_null(catalog, expr);
    }
    aggregate
        .input_column_id
        .as_deref()
        .map(|column_id| catalog_column_by_id(catalog, column_id).map(|column| column.nullable))
        .unwrap_or(Ok(false))
}

fn aggregate_expression_may_be_null(
    catalog: &VelorixRelationCatalogV1,
    expr: &SupportedProjectionExpr,
) -> Result<bool, StandingProgramRuntimeError> {
    match expr {
        SupportedProjectionExpr::Typed { program, .. } => Ok(program.root.nullable),
        SupportedProjectionExpr::Column { column_id } => {
            Ok(catalog_column_by_id(catalog, column_id)?.nullable)
        }
        SupportedProjectionExpr::LiteralInt64 { .. }
        | SupportedProjectionExpr::CoalesceInt64 { .. } => Ok(false),
        SupportedProjectionExpr::BinaryInt64 { left, right, .. } => {
            Ok(aggregate_expression_may_be_null(catalog, left)?
                || aggregate_expression_may_be_null(catalog, right)?)
        }
        SupportedProjectionExpr::AbsInt64 { expr } => {
            aggregate_expression_may_be_null(catalog, expr)
        }
        SupportedProjectionExpr::GreatestInt64 { exprs }
        | SupportedProjectionExpr::LeastInt64 { exprs } => {
            for expr in exprs {
                if aggregate_expression_may_be_null(catalog, expr)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        SupportedProjectionExpr::CaseInt64 {
            then_expr,
            else_expr,
            ..
        } => Ok(aggregate_expression_may_be_null(catalog, then_expr)?
            || aggregate_expression_may_be_null(catalog, else_expr)?),
    }
}

fn validate_filter_project_supported_schemas(
    catalog: &VelorixRelationCatalogV1,
    input: &RelationSchema,
    output: &RelationSchema,
    plan: &SupportedFilterProjectPlan,
) -> Result<(), StandingProgramRuntimeError> {
    catalog
        .validate()
        .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity { field: "catalog" })?;
    let expected_input = catalog_input_relation_schema(catalog).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "input_schema",
        }
    })?;
    if &expected_input != input {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "input_schema",
        });
    }
    let [key, value_columns @ ..] = output.columns.as_slice() else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "output_schema.columns",
        });
    };
    let key_column = catalog_primary_key_column(catalog)?;
    let output_key_input_column = plan
        .output_key_input_column_id
        .as_deref()
        .map(|column_id| catalog_column_by_id(catalog, column_id))
        .transpose()?
        .unwrap_or(key_column);
    let expected_key_name = if plan.output_key_column_id.is_empty() {
        output_key_input_column.name.clone()
    } else {
        plan.output_key_column_id.clone()
    };
    if plan.input_relation_id != catalog.relation_schema.relation_id
        || plan.key_column_id != key_column.column_id
        || output.primary_key != vec![key.name.clone()]
        || key.name != expected_key_name
        || output_key_input_column.column_id == catalog.relation_schema.weight_column_id
        || output_key_input_column.nullable
        || key.data_type != sql_type_from_catalog_column(output_key_input_column)?
        || key.nullable
        || value_columns.len() != plan.value_columns.len() + plan.typed_value_columns.len()
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "filter_project_output_schema",
        });
    }
    let mut output_names = BTreeSet::from([key.name.clone()]);
    for (output_column, projection) in value_columns.iter().zip(plan.value_columns.iter()) {
        let input_column = catalog_column_by_id(catalog, &projection.input_column_id)?;
        if input_column.column_id == catalog.relation_schema.weight_column_id
            || output_column.name != projection.output_column_id
            || !output_names.insert(output_column.name.clone())
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "filter_project_output_schema",
            });
        }
        let expected_type = if let Some(expression) = &projection.expression {
            if input_column.nullable || output_column.nullable {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "filter_project_output_schema",
                });
            }
            validate_filter_project_projection_expr(catalog, expression)?;
            SqlDataType::Int64
        } else {
            if output_column.nullable != input_column.nullable {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "filter_project_output_schema",
                });
            }
            sql_type_from_catalog_column(input_column)?
        };
        if output_column.data_type != expected_type {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "filter_project_output_schema",
            });
        }
    }
    for (output_column, typed_column) in value_columns
        .iter()
        .skip(plan.value_columns.len())
        .zip(plan.typed_value_columns.iter())
    {
        if output_column.name != typed_column.output_column_id
            || !output_names.insert(output_column.name.clone())
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "filter_project_output_schema",
            });
        }
        let program = &typed_column.program;
        program
            .validate()
            .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "filter_project_typed_expression",
            })?;
        let expected_type = typed_result_sql_data_type(program)?;
        if output_column.data_type != expected_type
            || (expected_type == SqlDataType::Null && !output_column.nullable)
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "filter_project_output_schema",
            });
        }
    }
    if let Some(predicate_expr) = &plan.predicate_expr {
        validate_filter_project_predicate_expr_column_references(
            predicate_expr,
            catalog,
            plan,
            key_column,
        )?;
    }
    if let Some(top_k) = &plan.top_k {
        let references_output_key = top_k.order_output_column_id == expected_key_name;
        let references_output_value = plan
            .value_columns
            .iter()
            .any(|column| column.output_column_id == top_k.order_output_column_id);
        let references_hidden_input = if let Some(column_id) = &top_k.order_input_column_id {
            let column = catalog_column_by_id(catalog, column_id)?;
            validate_filter_project_hidden_order_column(catalog, column).is_ok()
        } else {
            false
        };
        if top_k.limit == 0
            || (!references_output_key && !references_output_value && !references_hidden_input)
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "filter_project_top_k",
            });
        }
    }
    Ok(())
}

fn validate_filter_project_projection_expr(
    catalog: &VelorixRelationCatalogV1,
    expr: &SupportedProjectionExpr,
) -> Result<(), StandingProgramRuntimeError> {
    match expr {
        SupportedProjectionExpr::Typed { program, .. } => {
            program.validate().map_err(|_| {
                StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "typed_projection",
                }
            })?;
            for column_id in typed_expr_column_ids(program) {
                let column = catalog_column_by_id(catalog, &column_id)?;
                if column.column_id == catalog.relation_schema.weight_column_id {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "typed_projection",
                    });
                }
            }
            Ok(())
        }
        SupportedProjectionExpr::Column { column_id }
        | SupportedProjectionExpr::CoalesceInt64 { column_id, .. } => {
            validate_filter_project_int64_projection_column(catalog, column_id)
        }
        SupportedProjectionExpr::LiteralInt64 { .. } => Ok(()),
        SupportedProjectionExpr::BinaryInt64 { left, right, .. } => {
            validate_filter_project_projection_expr(catalog, left)?;
            validate_filter_project_projection_expr(catalog, right)
        }
        SupportedProjectionExpr::AbsInt64 { expr } => {
            validate_filter_project_projection_expr(catalog, expr)
        }
        SupportedProjectionExpr::GreatestInt64 { exprs }
        | SupportedProjectionExpr::LeastInt64 { exprs } => {
            for expr in exprs {
                validate_filter_project_projection_expr(catalog, expr)?;
            }
            Ok(())
        }
        SupportedProjectionExpr::CaseInt64 {
            predicate,
            then_expr,
            else_expr,
        } => {
            validate_filter_project_case_predicate_expr(catalog, predicate)?;
            validate_filter_project_projection_expr(catalog, then_expr)?;
            validate_filter_project_projection_expr(catalog, else_expr)
        }
    }
}

fn validate_filter_project_hidden_order_column(
    catalog: &VelorixRelationCatalogV1,
    column: &RelationColumnV1,
) -> Result<(), StandingProgramRuntimeError> {
    if column.column_id == catalog.relation_schema.weight_column_id
        || column.nullable
        || !matches!(
            column.physical_arrow_type,
            ArrowPhysicalTypeV1::Boolean
                | ArrowPhysicalTypeV1::Utf8
                | ArrowPhysicalTypeV1::Utf8View
                | ArrowPhysicalTypeV1::LargeUtf8
                | ArrowPhysicalTypeV1::Int64
                | ArrowPhysicalTypeV1::Float64
                | ArrowPhysicalTypeV1::Decimal128 { .. }
        )
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "filter_project_top_k",
        });
    }
    Ok(())
}

fn validate_filter_project_int64_projection_column(
    catalog: &VelorixRelationCatalogV1,
    column_id: &str,
) -> Result<(), StandingProgramRuntimeError> {
    let column = catalog_column_by_id(catalog, column_id)?;
    if column.column_id == catalog.relation_schema.weight_column_id
        || column.nullable
        || !matches!(column.physical_arrow_type, ArrowPhysicalTypeV1::Int64)
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "filter_project_projection_expr",
        });
    }
    Ok(())
}

fn validate_filter_project_case_predicate_expr(
    catalog: &VelorixRelationCatalogV1,
    predicate_expr: &RowPredicateExpr,
) -> Result<(), StandingProgramRuntimeError> {
    if row_predicate_expr_contains_scalar_int64_comparison(predicate_expr) {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "filter_project_projection_expr",
        });
    }
    for predicate in predicate_expr.leaf_predicates() {
        let column = catalog_column_by_id(catalog, &predicate.column_id)?;
        let boolean_column = matches!(column.physical_arrow_type, ArrowPhysicalTypeV1::Boolean);
        if column.column_id == catalog.relation_schema.weight_column_id
            || !matches!(
                column.physical_arrow_type,
                ArrowPhysicalTypeV1::Int64 | ArrowPhysicalTypeV1::Boolean
            )
            || (boolean_column && !matches!(predicate.op, PredicateOp::Eq | PredicateOp::NotEq))
            || (boolean_column && !predicate.literal.is_boolean())
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "filter_project_projection_expr",
            });
        }
    }
    Ok(())
}

fn validate_latest_supported_schemas(
    catalog: &VelorixRelationCatalogV1,
    input: &RelationSchema,
    output: &RelationSchema,
    plan: &SupportedLatestByKeyPlan,
) -> Result<(), StandingProgramRuntimeError> {
    catalog
        .validate()
        .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity { field: "catalog" })?;
    let expected_input = catalog_input_relation_schema(catalog).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "input_schema",
        }
    })?;
    if &expected_input != input {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "input_schema",
        });
    }
    let [key, value] = output.columns.as_slice() else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "output_schema.columns",
        });
    };
    let key_column = catalog_primary_key_column(catalog)?;
    let value_column = catalog_column_by_id(catalog, &plan.value_column_id)?;
    let ordering_column = catalog_column_by_id(catalog, &plan.ordering_column_id)?;
    if plan.input_relation_id != catalog.relation_schema.relation_id
        || plan.key_column_id != key_column.column_id
        || ordering_column.column_id == catalog.relation_schema.weight_column_id
        || ordering_column.nullable
        || value_column.column_id == catalog.relation_schema.weight_column_id
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "latest_by_key_plan",
        });
    }
    if !matches!(
        ordering_column.physical_arrow_type,
        ArrowPhysicalTypeV1::Int64
            | ArrowPhysicalTypeV1::Date32
            | ArrowPhysicalTypeV1::TimestampNanosecond { .. }
    ) {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "latest_by_key_plan.ordering_column",
        });
    }
    if let Some(predicate_expr) = &plan.predicate_expr {
        validate_row_predicate_expr_column_references(
            predicate_expr,
            false,
            "latest_by_key_plan.predicate.column",
            &mut |column_id| {
                if column_id != key_column.column_id
                    && column_id != value_column.column_id
                    && column_id != ordering_column.column_id
                {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "latest_by_key_plan.predicate.column",
                    });
                }
                Ok(())
            },
        )?;
    }
    let expected_key_type = sql_type_from_catalog_column(key_column)?;
    let expected_value_type = sql_type_from_catalog_column(value_column)?;
    let expected_key_name = if plan.output_key_column_id.is_empty() {
        key_column.name.clone()
    } else {
        plan.output_key_column_id.clone()
    };
    if output.primary_key != vec![key.name.clone()]
        || key.name != expected_key_name
        || key.data_type != expected_key_type
        || key.nullable
        || value.name != plan.output_value_column_id
        || value.data_type != expected_value_type
        || value.nullable != value_column.nullable
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "output_schema",
        });
    }
    Ok(())
}

fn validate_analytic_row_number_supported_schemas(
    catalog: &VelorixRelationCatalogV1,
    input: &RelationSchema,
    output: &RelationSchema,
    plan: &SupportedAnalyticRowNumberPlan,
) -> Result<(), StandingProgramRuntimeError> {
    let expected_input = catalog_input_relation_schema(catalog).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "analytic_row_number_input_schema",
        }
    })?;
    if input != &expected_input || plan.input_relation_id != catalog.relation_schema.relation_id {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "analytic_row_number_input_schema",
        });
    }
    let key_column = catalog_primary_key_column(catalog)?;
    let partition_column = catalog_column_by_id(catalog, &plan.partition_column_id)?;
    let order_column = catalog_column_by_id(catalog, &plan.order_column_id)?;
    if plan.key_column_id != key_column.column_id
        || partition_column.column_id == catalog.relation_schema.weight_column_id
        || order_column.column_id == catalog.relation_schema.weight_column_id
        || partition_column.nullable
        || order_column.nullable
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "analytic_row_number_view_plan",
        });
    }
    if let Some(predicate_expr) = &plan.predicate_expr {
        validate_row_predicate_expr_column_references(
            predicate_expr,
            true,
            "analytic_row_number_predicate",
            &mut |column_id| {
                let column = catalog_column_by_id(catalog, column_id)?;
                if column.column_id == catalog.relation_schema.weight_column_id || column.nullable {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "analytic_row_number_predicate",
                    });
                }
                Ok(())
            },
        )?;
    }
    let output_key = if plan.output_key_column_id.is_empty() {
        key_column.name.as_str()
    } else {
        plan.output_key_column_id.as_str()
    };
    let valid_columns = output.columns.len() == plan.output_columns.len()
        && output
            .columns
            .iter()
            .zip(&plan.output_columns)
            .all(|(column, name)| {
                if column.name != *name {
                    return false;
                }
                if name == &plan.output_row_number_column_id {
                    return column.data_type == SqlDataType::Int64 && !column.nullable;
                }
                plan.projection
                    .iter()
                    .find(|item| item.output_column_id == *name)
                    .and_then(|item| catalog_column_by_id(catalog, &item.input_column_id).ok())
                    .is_some_and(|source| {
                        sql_type_from_catalog_column(source).ok().as_ref()
                            == Some(&column.data_type)
                            && source.nullable == column.nullable
                    })
            });
    if !valid_columns || output.primary_key != vec![output_key.to_string()] {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "analytic_row_number_output_schema",
        });
    }
    Ok(())
}

fn validate_tumbling_supported_schemas(
    catalog: &VelorixRelationCatalogV1,
    input: &RelationSchema,
    output: &RelationSchema,
    plan: &SupportedTumblingWindowPlan,
) -> Result<(), StandingProgramRuntimeError> {
    if let Some(LateRowPolicy::CorrectWithinHorizon { horizon_ns }) = plan.late_row_policy {
        if horizon_ns <= 0
            || plan.window_kind == SupportedEventTimeWindowKind::Session
            || plan.top_k.is_some()
            || plan.retention_contract.is_some()
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "window_correction_policy",
            });
        }
    }
    catalog
        .validate()
        .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity { field: "catalog" })?;
    let expected_input = catalog_input_relation_schema(catalog).map_err(|_| {
        StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "input_schema",
        }
    })?;
    if &expected_input != input {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "input_schema",
        });
    }
    let key_column = catalog_column_by_id(catalog, &plan.group_key_column_id)?;
    let event_time_column = catalog_column_by_id(catalog, &plan.event_time_column_id)?;
    let value_column = catalog_column_by_id(catalog, &plan.sum_value_column_id)?;
    let Some(declared_event_time_column_id) = &catalog.relation_schema.event_time_column_id else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "tumbling_window_plan.event_time_column",
        });
    };
    if plan.input_relation_id != catalog.relation_schema.relation_id
        || plan.group_key_column_id != key_column.column_id
        || declared_event_time_column_id != &plan.event_time_column_id
        || event_time_column.column_id == catalog.relation_schema.weight_column_id
        || plan.window_size_ns <= 0
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "tumbling_window_plan",
        });
    }
    match plan.window_kind {
        SupportedEventTimeWindowKind::Tumbling => {
            if plan.hop_slide_ns.is_some() || plan.session_gap_ns.is_some() {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "tumbling_window_plan.window_kind",
                });
            }
        }
        SupportedEventTimeWindowKind::Hopping | SupportedEventTimeWindowKind::Cumulate => {
            let Some(slide_ns) = plan.hop_slide_ns else {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "tumbling_window_plan.hop_slide_ns",
                });
            };
            if slide_ns <= 0
                || plan.window_size_ns < slide_ns
                || plan.window_size_ns % slide_ns != 0
            {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "tumbling_window_plan.hop_slide_ns",
                });
            }
            if plan.session_gap_ns.is_some() {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "tumbling_window_plan.session_gap_ns",
                });
            }
        }
        SupportedEventTimeWindowKind::Session => {
            if plan.session_gap_ns != Some(plan.window_size_ns) || plan.hop_slide_ns.is_some() {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "tumbling_window_plan.session_gap_ns",
                });
            }
        }
    }
    match event_time_column.physical_arrow_type {
        ArrowPhysicalTypeV1::Int64
        | ArrowPhysicalTypeV1::Date32
        | ArrowPhysicalTypeV1::TimestampNanosecond { .. } => {}
        _ => {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "tumbling_window_plan.event_time_column",
            });
        }
    }
    if !matches!(value_column.physical_arrow_type, ArrowPhysicalTypeV1::Int64) {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "tumbling_window_plan.value_column",
        });
    }
    if plan.aggregate_outputs.iter().any(|output| {
        matches!(
            output.function,
            LogicalPlanAggregateFunctionV1::ArgMax { .. }
                | LogicalPlanAggregateFunctionV1::ApproxQuantile { .. }
        )
    }) {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "tumbling_window_plan.arg_max",
        });
    }
    if let Some(predicate_expr) = &plan.predicate_expr {
        validate_row_predicate_expr_column_references(
            predicate_expr,
            false,
            "tumbling_window_plan.predicate.column",
            &mut |column_id| {
                if column_id != key_column.column_id
                    && column_id != value_column.column_id
                    && column_id != event_time_column.column_id
                {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "tumbling_window_plan.predicate.column",
                    });
                }
                Ok(())
            },
        )?;
    }
    for (output_column_id, predicate_expr) in &plan.aggregate_filter_exprs {
        let Some(output) = plan
            .aggregate_outputs
            .iter()
            .find(|output| output.output_column_id == *output_column_id)
        else {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "tumbling_window_plan.aggregate_filter_exprs",
            });
        };
        if !matches!(
            output.function,
            LogicalPlanAggregateFunctionV1::Sum
                | LogicalPlanAggregateFunctionV1::Avg
                | LogicalPlanAggregateFunctionV1::Min
                | LogicalPlanAggregateFunctionV1::Max
                | LogicalPlanAggregateFunctionV1::Count
                | LogicalPlanAggregateFunctionV1::CountDistinct
        ) || output
            .input_column_id
            .as_ref()
            .is_some_and(|input_column_id| input_column_id != &plan.sum_value_column_id)
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "tumbling_window_plan.aggregate_filter_exprs",
            });
        }
        validate_row_predicate_expr_column_references(
            predicate_expr,
            false,
            "tumbling_window_plan.aggregate_filter_exprs",
            &mut |column_id| {
                if column_id != key_column.column_id
                    && column_id != value_column.column_id
                    && column_id != event_time_column.column_id
                {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "tumbling_window_plan.aggregate_filter_exprs",
                    });
                }
                Ok(())
            },
        )?;
    }
    let expected_key_type = sql_type_from_catalog_column(key_column)?;
    let expected_key_name = if plan.output_key_column_id.is_empty() {
        key_column.name.clone()
    } else {
        plan.output_key_column_id.clone()
    };
    let mut expected_primary_key = Vec::new();
    let mut canonical_columns = Vec::new();
    if !plan.global_window {
        expected_primary_key.push(expected_key_name.clone());
        canonical_columns.push(velorix_core::view_contract::ColumnSchema {
            name: expected_key_name,
            data_type: expected_key_type,
            nullable: false,
        });
    }
    expected_primary_key.push(plan.window_start_output_column_id.clone());
    canonical_columns.push(velorix_core::view_contract::ColumnSchema {
        name: plan.window_start_output_column_id.clone(),
        data_type: SqlDataType::Int64,
        nullable: false,
    });
    if !plan.window_end_output_column_id.is_empty() {
        expected_primary_key.push(plan.window_end_output_column_id.clone());
        canonical_columns.push(velorix_core::view_contract::ColumnSchema {
            name: plan.window_end_output_column_id.clone(),
            data_type: SqlDataType::Int64,
            nullable: false,
        });
    }
    for aggregate in &plan.aggregate_outputs {
        if let Some(input_column_id) = &aggregate.input_column_id {
            if input_column_id != &plan.sum_value_column_id {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "tumbling_window_plan.aggregate_outputs",
                });
            }
        }
        canonical_columns.push(velorix_core::view_contract::ColumnSchema {
            name: aggregate.output_column_id.clone(),
            data_type: aggregate_output_sql_type(catalog, aggregate)?,
            nullable: window_aggregate_output_is_nullable(plan, aggregate, catalog),
        });
    }
    let expected_columns = if plan.output_column_order.is_empty() {
        canonical_columns
    } else {
        let mut ordered = Vec::with_capacity(canonical_columns.len());
        for name in &plan.output_column_order {
            let Some(col) = canonical_columns.iter().find(|c| &c.name == name).cloned() else {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "output_schema.columns",
                });
            };
            ordered.push(col);
        }
        ordered
    };
    if output.primary_key != expected_primary_key || output.columns != expected_columns {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "output_schema",
        });
    }
    validate_having_predicates_for_outputs(
        None,
        plan.having_expr.as_ref(),
        &plan.aggregate_outputs,
        "tumbling_window_plan.having",
    )?;
    Ok(())
}

pub fn window_aggregate_output_is_nullable(
    plan: &SupportedTumblingWindowPlan,
    aggregate: &SupportedAggregateOutput,
    catalog: &VelorixRelationCatalogV1,
) -> bool {
    if matches!(
        aggregate.function,
        LogicalPlanAggregateFunctionV1::Count | LogicalPlanAggregateFunctionV1::CountDistinct
    ) {
        return false;
    }
    if plan
        .aggregate_filter_exprs
        .contains_key(&aggregate.output_column_id)
    {
        return true;
    }
    if let Some(expr) = &aggregate.input_expression {
        return aggregate_expression_may_be_null(catalog, expr).unwrap_or(true);
    }
    aggregate
        .input_column_id
        .as_deref()
        .map(|id| catalog_column_by_id(catalog, id).map_or(true, |column| column.nullable))
        .unwrap_or(true)
}

fn validate_plan_matches_catalog(
    plan: &SupportedViewPlan,
    catalog: &VelorixRelationCatalogV1,
) -> Result<(), StandingProgramRuntimeError> {
    if plan.input_relation_id != catalog.relation_schema.relation_id
        || plan.group_key_column_id == catalog.relation_schema.weight_column_id
        || catalog_column(catalog, &plan.group_key_column_id).is_err()
        || (catalog.relation_schema.primary_key_column_ids.len() == 1
            && plan.group_key_column_id != catalog_primary_key_column(catalog)?.column_id)
        || (catalog.relation_schema.primary_key_column_ids.len() != 1
            && plan.aggregate_output_identity.is_none())
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_view_plan",
        });
    }
    let group_keys = supported_view_plan_group_keys(plan);
    if group_keys.is_empty() && !supported_view_plan_is_singleton(plan) {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_view_plan.group_keys",
        });
    }
    let mut output_ids = BTreeSet::new();
    for key in &group_keys {
        if !output_ids.insert(key.output_column_id.as_str()) {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_view_plan.group_keys",
            });
        }
        match (&key.input_column_id, &key.expression) {
            (Some(column_id), None) => {
                let column = catalog_column(catalog, column_id)?;
                if column.column_id == catalog.relation_schema.weight_column_id {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "generic_view_plan.group_keys",
                    });
                }
            }
            (None, Some(expression)) => {
                validate_filter_project_projection_expr(catalog, expression)?;
                let columns = projection_expr_column_ids(expression);
                if columns.is_empty()
                    || columns
                        .iter()
                        .any(|column_id| column_id == &catalog.relation_schema.weight_column_id)
                {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "generic_view_plan.group_keys",
                    });
                }
            }
            _ => {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.group_keys",
                });
            }
        }
    }
    aggregate_value_mode_for_plan(catalog, plan)?;
    let aggregate_outputs = supported_view_plan_aggregate_outputs(plan);
    let multi_input_column_ids = single_key_multi_input_column_ids(plan);
    for output in &aggregate_outputs {
        aggregate_output_sql_type(catalog, output)?;
        if let Some(expression) = &output.input_expression {
            if multi_input_column_ids.is_some() {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.aggregate_outputs.input_expression",
                });
            }
            if !matches!(
                output.function,
                LogicalPlanAggregateFunctionV1::Sum
                    | LogicalPlanAggregateFunctionV1::Avg
                    | LogicalPlanAggregateFunctionV1::Min
                    | LogicalPlanAggregateFunctionV1::Max
            ) {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.aggregate_outputs.input_expression",
                });
            }
            let columns = projection_expr_column_ids(expression);
            if columns.len() != 1 || columns[0] != plan.sum_value_column_id {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.aggregate_outputs.input_expression",
                });
            }
        }
        if let Some(input_column_id) = &output.input_column_id {
            if matches!(
                output.function,
                LogicalPlanAggregateFunctionV1::Count
                    | LogicalPlanAggregateFunctionV1::CountDistinct
            ) {
                let column = catalog_column(catalog, input_column_id)?;
                if single_key_count_only_input_column(plan).is_none()
                    && single_key_count_distinct_input_column(plan).is_none()
                    && input_column_id != &plan.sum_value_column_id
                    && (multi_input_column_ids.is_none()
                        || column.column_id == catalog.relation_schema.weight_column_id
                        || !matches!(
                            column.physical_arrow_type,
                            ArrowPhysicalTypeV1::Int64 | ArrowPhysicalTypeV1::Float64
                        ))
                {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "generic_view_plan.aggregate_outputs",
                    });
                }
            } else if input_column_id != &plan.sum_value_column_id {
                if multi_input_column_ids.is_none() {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "generic_view_plan.aggregate_outputs",
                    });
                }
                let column = catalog_column(catalog, input_column_id)?;
                if column.column_id == catalog.relation_schema.weight_column_id
                    || !matches!(
                        column.physical_arrow_type,
                        ArrowPhysicalTypeV1::Int64 | ArrowPhysicalTypeV1::Float64
                    )
                {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "generic_view_plan.aggregate_outputs",
                    });
                }
            }
        }
    }
    if let Some(predicate_expr) = &plan.predicate_expr {
        validate_row_predicate_expr_column_references(
            predicate_expr,
            true,
            "generic_view_plan.predicate.column",
            &mut |column_id| {
                let column = catalog_column(catalog, column_id)?;
                if column.column_id != plan.group_key_column_id
                    && column.column_id != plan.sum_value_column_id
                    && (plan.aggregate_output_identity.is_none()
                        || column.column_id == catalog.relation_schema.weight_column_id)
                {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "generic_view_plan.predicate.column",
                    });
                }
                Ok(())
            },
        )?;
    } else if let Some(predicate) = &plan.predicate {
        let column = catalog_column(catalog, &predicate.column_id)?;
        if column.column_id != plan.group_key_column_id
            && column.column_id != plan.sum_value_column_id
            && (plan.aggregate_output_identity.is_none()
                || column.column_id == catalog.relation_schema.weight_column_id)
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_view_plan.predicate.column",
            });
        }
    }
    for (output_column_id, predicate_expr) in &plan.aggregate_filter_exprs {
        let Some(output) = aggregate_outputs
            .iter()
            .find(|output| output.output_column_id == *output_column_id)
        else {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_view_plan.aggregate_filter_exprs",
            });
        };
        if !matches!(
            output.function,
            LogicalPlanAggregateFunctionV1::Sum
                | LogicalPlanAggregateFunctionV1::Count
                | LogicalPlanAggregateFunctionV1::CountDistinct
                | LogicalPlanAggregateFunctionV1::Avg
                | LogicalPlanAggregateFunctionV1::Min
                | LogicalPlanAggregateFunctionV1::Max
                | LogicalPlanAggregateFunctionV1::ApproxQuantile { .. }
        ) {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_view_plan.aggregate_filter_exprs",
            });
        }
        validate_row_predicate_expr_column_references(
            predicate_expr,
            false,
            "generic_view_plan.aggregate_filter_exprs",
            &mut |column_id| {
                let column = catalog_column(catalog, column_id)?;
                if column.column_id != plan.group_key_column_id
                    && column.column_id != plan.sum_value_column_id
                    && !(plan.aggregate_output_identity.is_some()
                        && single_key_retains_predicate_column(plan, column_id))
                {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "generic_view_plan.aggregate_filter_exprs",
                    });
                }
                Ok(())
            },
        )?;
    }
    validate_having_predicates_for_outputs(
        plan.having.as_ref(),
        plan.having_expr.as_ref(),
        &aggregate_outputs,
        "generic_view_plan.having",
    )?;
    Ok(())
}

fn single_key_count_only_input_column(plan: &SupportedViewPlan) -> Option<&str> {
    let [output] = plan.aggregate_outputs.as_slice() else {
        return None;
    };
    if output.function == LogicalPlanAggregateFunctionV1::Count {
        output.input_column_id.as_deref()
    } else {
        None
    }
}

fn single_key_count_distinct_input_column(plan: &SupportedViewPlan) -> Option<&str> {
    let [output] = plan.aggregate_outputs.as_slice() else {
        return None;
    };
    if output.function == LogicalPlanAggregateFunctionV1::CountDistinct {
        output.input_column_id.as_deref()
    } else {
        None
    }
}

fn single_key_multi_input_column_ids(plan: &SupportedViewPlan) -> Option<Vec<String>> {
    let column_ids = supported_view_plan_aggregate_outputs(plan)
        .iter()
        .filter_map(|output| output.input_column_id.clone())
        .collect::<BTreeSet<_>>();
    if column_ids.len() > 1 {
        Some(column_ids.into_iter().collect())
    } else {
        None
    }
}

fn single_key_nullable_value_count_input_column(plan: &SupportedViewPlan) -> Option<&str> {
    plan.aggregate_outputs.iter().find_map(|output| {
        if output.function == LogicalPlanAggregateFunctionV1::Count
            && output.input_column_id.as_deref() == Some(plan.sum_value_column_id.as_str())
        {
            output.input_column_id.as_deref()
        } else {
            None
        }
    })
}

fn single_key_sum_coalesce_fallback(plan: &SupportedViewPlan) -> Option<i64> {
    plan.aggregate_outputs.iter().find_map(|output| {
        if output.function != LogicalPlanAggregateFunctionV1::Sum
            || output.input_column_id.as_deref() != Some(plan.sum_value_column_id.as_str())
        {
            return None;
        }
        match output.input_expression.as_ref()? {
            SupportedProjectionExpr::CoalesceInt64 {
                column_id,
                fallback,
            } if column_id == &plan.sum_value_column_id => Some(*fallback),
            _ => None,
        }
    })
}

fn single_key_plan_uses_runtime_aggregate_state(
    plan: &SupportedViewPlan,
    catalog: &VelorixRelationCatalogV1,
) -> bool {
    plan.aggregate_output_identity.is_some()
        || supported_view_plan_aggregate_outputs(plan)
            .iter()
            .any(|output| {
                output.function == LogicalPlanAggregateFunctionV1::Avg
                    && filtered_avg_input_is_integer(
                        output,
                        plan.sum_value_column_id.as_str(),
                        catalog,
                    )
                    .unwrap_or(true)
            })
        || plan.aggregate_outputs.iter().any(|output| {
            matches!(
                output.function,
                LogicalPlanAggregateFunctionV1::ArgMax { .. }
                    | LogicalPlanAggregateFunctionV1::ApproxQuantile { .. }
            )
        })
        || single_key_multi_input_column_ids(plan).is_some()
        || !plan.aggregate_filter_exprs.is_empty()
        || supported_view_plan_aggregate_outputs(plan)
            .iter()
            .any(|output| {
                output.input_column_id.as_ref().is_some_and(|column_id| {
                    catalog
                        .relation_schema
                        .columns
                        .iter()
                        .find(|column| column.column_id == *column_id)
                        .is_some_and(|column| {
                            column.nullable
                                || column.physical_arrow_type == ArrowPhysicalTypeV1::Float64
                        })
                })
            })
        || supported_view_plan_aggregate_outputs(plan)
            .iter()
            .any(|output| {
                output.input_expression.is_some()
                    || matches!(
                        output.function,
                        LogicalPlanAggregateFunctionV1::PercentileDisc { .. }
                            | LogicalPlanAggregateFunctionV1::PercentileCont { .. }
                    )
            })
}

fn join_plan_uses_runtime_aggregate_state(plan: &SupportedJoinViewPlan) -> bool {
    join_group_key_is_payload(plan)
        || supported_join_view_plan_is_singleton(plan)
        || plan.composite_equality.is_some()
        || matches!(
            plan.join_kind,
            SupportedJoinKind::Left | SupportedJoinKind::Full
        )
        || !plan.aggregate_filter_exprs.is_empty()
        || supported_join_view_plan_aggregate_outputs(plan)
            .iter()
            .any(|output| {
                output.input_expression.is_some()
                    || output.input_relation_side
                        == Some(SupportedAggregateInputRelationSide::Right)
                    || (matches!(
                        output.function,
                        LogicalPlanAggregateFunctionV1::Count
                            | LogicalPlanAggregateFunctionV1::CountDistinct
                    ) && output.input_column_id.is_some())
                    || matches!(
                        output.function,
                        LogicalPlanAggregateFunctionV1::Avg
                            | LogicalPlanAggregateFunctionV1::Min
                            | LogicalPlanAggregateFunctionV1::Max
                    )
            })
}

fn join_plan_uses_runtime_aggregate_state_for_catalog(
    plan: &SupportedJoinViewPlan,
    left_catalog: &VelorixRelationCatalogV1,
) -> bool {
    join_plan_uses_runtime_aggregate_state(plan)
        || (supported_join_view_plan_aggregate_outputs(plan)
            .iter()
            .any(|output| {
                output.function == LogicalPlanAggregateFunctionV1::Sum
                    && output.input_relation_side
                        != Some(SupportedAggregateInputRelationSide::Right)
            })
            && !catalog_column_by_id(left_catalog, &plan.sum_value_column_id)
                .is_ok_and(|column| !column.nullable))
}

fn join_group_key_is_payload(plan: &SupportedJoinViewPlan) -> bool {
    !supported_join_view_plan_is_singleton(plan)
        && ((plan.group_key_relation_id == plan.right_input_relation_id
            && plan.group_key_column_id != plan.right_join_key_column_id
            && !plan.composite_equality.as_ref().is_some_and(|composite| {
                composite
                    .additional_pairs
                    .iter()
                    .any(|pair| pair.right_column_id == plan.group_key_column_id)
            }))
            || (plan.join_kind == SupportedJoinKind::Left
                && plan.group_key_relation_id == plan.left_input_relation_id
                && plan.group_key_column_id != plan.left_join_key_column_id))
}

fn validate_having_predicates_for_outputs(
    having: Option<&AggregateOutputPredicate>,
    having_expr: Option<&AggregateOutputPredicateExpr>,
    aggregate_outputs: &[SupportedAggregateOutput],
    field: &'static str,
) -> Result<(), StandingProgramRuntimeError> {
    let predicates = having_expr
        .map(AggregateOutputPredicateExpr::leaf_predicates)
        .or_else(|| having.cloned().map(|having| vec![having]))
        .unwrap_or_default();
    for predicate in predicates {
        if !aggregate_outputs
            .iter()
            .any(|output| output.output_column_id == predicate.output_column_id)
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity { field });
        }
    }
    Ok(())
}

fn validate_view_sql_hash(
    identity: &StandingProgramIdentity,
    view_sql: &str,
) -> Result<(), StandingProgramRuntimeError> {
    let sql_hash = stable_bytes_hash(view_sql.as_bytes());
    if sql_hash == identity.sql_hash {
        Ok(())
    } else {
        Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_view_sql",
        })
    }
}

fn catalog_column<'a>(
    catalog: &'a VelorixRelationCatalogV1,
    column_id: &str,
) -> Result<&'a velorix_core::relation::RelationColumnV1, StandingProgramRuntimeError> {
    catalog
        .relation_schema
        .columns
        .iter()
        .find(|column| column.column_id == column_id)
        .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_view_plan.predicate",
        })
}

fn single_key_retains_predicate_column(plan: &SupportedViewPlan, column_id: &str) -> bool {
    supported_view_plan_aggregate_outputs(plan)
        .iter()
        .any(|aggregate| aggregate.input_column_id.as_deref() == Some(column_id))
        || supported_view_plan_group_keys(plan).iter().any(|key| {
            key.input_column_id.as_deref() == Some(column_id)
                || key.expression.as_ref().is_some_and(|expression| {
                    projection_expr_column_ids(expression)
                        .iter()
                        .any(|id| id == column_id)
                })
        })
}

fn predicate_matches_record(
    predicate: &RowPredicate,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedViewPlan,
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    let column = catalog_column(catalog, &predicate.column_id)?;
    let actual = if column.column_id == plan.group_key_column_id {
        record
            .value
            .as_json()
            .as_object()
            .and_then(|value| value.get(&column.column_id))
            .unwrap_or(record.key.as_json())
    } else if column.column_id == plan.sum_value_column_id
        || (plan.aggregate_output_identity.is_some()
            && column.column_id != catalog.relation_schema.weight_column_id)
    {
        input_record_column_value(record, &column.column_id)
    } else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_view_plan.predicate.column",
        });
    };
    compare_catalog_scalar(column, actual, predicate.op, &predicate.literal)
}

fn input_record_column_value<'a>(record: &'a DeltaRecord, column_id: &str) -> &'a Value {
    let value = record.value.as_json();
    value
        .as_object()
        .and_then(|object| object.get(column_id))
        .unwrap_or(value)
}

fn predicate_expr_matches_record(
    predicate_expr: &RowPredicateExpr,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedViewPlan,
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    match predicate_expr {
        RowPredicateExpr::Atom { predicate } => {
            predicate_matches_record(predicate, catalog, plan, record)
        }
        RowPredicateExpr::ScalarInt64Comparison {
            left,
            comparison_op,
            literal,
        } => {
            let mut input = record
                .value
                .as_json()
                .as_object()
                .cloned()
                .unwrap_or_default();
            input
                .entry(plan.group_key_column_id.clone())
                .or_insert_with(|| record.key.as_json().clone());
            input
                .entry(plan.sum_value_column_id.clone())
                .or_insert_with(|| {
                    input_record_column_value(record, &plan.sum_value_column_id).clone()
                });
            scalar_int64_comparison_matches_input(left, *comparison_op, literal, &input, catalog)
        }
        RowPredicateExpr::ScalarInt64ExpressionComparison { .. } => {
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_view_plan.predicate",
            })
        }
        RowPredicateExpr::And { left, right } => {
            Ok(predicate_expr_matches_record(left, catalog, plan, record)?
                && predicate_expr_matches_record(right, catalog, plan, record)?)
        }
        RowPredicateExpr::Or { left, right } => {
            Ok(predicate_expr_matches_record(left, catalog, plan, record)?
                || predicate_expr_matches_record(right, catalog, plan, record)?)
        }
    }
}

fn filter_delta_batch_for_plan(
    delta: &DeltaBatch,
    plan: &SupportedViewPlan,
    catalog: &VelorixRelationCatalogV1,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if let Some(predicate_expr) = &plan.predicate_expr {
        let mut records = Vec::new();
        for record in delta.records() {
            if predicate_expr_matches_record(predicate_expr, catalog, plan, record)? {
                records.push(record.clone());
            }
        }
        return Ok(DeltaBatch::from_records(records));
    }
    let Some(predicate) = &plan.predicate else {
        return Ok(delta.clone());
    };
    let mut records = Vec::new();
    for record in delta.records() {
        if predicate_matches_record(predicate, catalog, plan, record)? {
            records.push(record.clone());
        }
    }
    Ok(DeltaBatch::from_records(records))
}

#[cfg(test)]
fn apply_filtered_single_key_aggregate_delta(
    current: &DeltaBatch,
    input: &DeltaBatch,
    plan: &SupportedViewPlan,
    catalog: &VelorixRelationCatalogV1,
) -> Result<(DeltaBatch, DeltaBatch), StandingProgramRuntimeError> {
    let mut rows = BTreeMap::new();
    for row in current.net_rows().map_err(|_| invalid_runtime_state())? {
        if row.weight != 1 {
            return Err(invalid_runtime_state());
        }
        rows.insert(sql_equality_key(row.key.as_json()), row);
    }
    let (_, delta) =
        apply_filtered_single_key_aggregate_delta_incremental(&mut rows, input, plan, catalog)?;
    let next = DeltaBatch::from_records(rows.into_values());
    validate_published_output(&next)?;
    Ok((next, delta))
}

/// Applies filtered single-key aggregate deltas incrementally in O(|dG|) by
/// mutating only touched keys in `rows` and returning an undo patch + delta.
fn apply_filtered_single_key_aggregate_delta_incremental(
    rows: &mut BTreeMap<String, DeltaRecord>,
    input: &DeltaBatch,
    plan: &SupportedViewPlan,
    catalog: &VelorixRelationCatalogV1,
) -> Result<IncrementalJoinAggregatePatch, StandingProgramRuntimeError> {
    let aggregate_outputs = supported_view_plan_aggregate_outputs(plan);
    let mut sum_deltas = BTreeMap::<(String, String), i128>::new();
    let mut before_rows: BTreeMap<String, Option<DeltaRecord>> = BTreeMap::new();
    let result = (|| -> Result<DeltaBatch, StandingProgramRuntimeError> {
        for record in input.records() {
            let mut updates = Vec::new();
            for aggregate in &aggregate_outputs {
                // The singleton planner only admits strict column-plus-literal SUM
                // expressions; a NULL source therefore contributes no value.
                if supported_view_plan_is_singleton(plan)
                    && aggregate.function == LogicalPlanAggregateFunctionV1::Sum
                    && matches!(&aggregate.input_expression, Some(SupportedProjectionExpr::BinaryInt64 { op: SupportedProjectionBinaryOp::Add, left, right }) if matches!((left.as_ref(), right.as_ref()), (SupportedProjectionExpr::Column { .. }, SupportedProjectionExpr::LiteralInt64 { .. }) | (SupportedProjectionExpr::LiteralInt64 { .. }, SupportedProjectionExpr::Column { .. })))
                    && aggregate_input_record_value(aggregate, &plan.sum_value_column_id, record)
                        .is_null()
                {
                    continue;
                }
                let include = match plan
                    .aggregate_filter_exprs
                    .get(aggregate.output_column_id.as_str())
                {
                    Some(predicate_expr) => {
                        predicate_expr_matches_record(predicate_expr, catalog, plan, record)?
                    }
                    None => true,
                };
                if !include {
                    continue;
                }
                // SQL value aggregates ignore NULL contributions. COUNT(*) still
                // counts the source row, while COUNT(column) ignores its NULL
                // argument. Expressions are evaluated separately and may turn a
                // NULL input into a concrete value (for example COALESCE).
                let raw_input_is_null = aggregate.input_expression.is_none()
                    && aggregate.input_column_id.is_some()
                    && aggregate_input_record_value(
                        aggregate,
                        plan.sum_value_column_id.as_str(),
                        record,
                    )
                    .is_null();
                if raw_input_is_null
                    && (matches!(
                        aggregate.function,
                        LogicalPlanAggregateFunctionV1::Sum
                            | LogicalPlanAggregateFunctionV1::Avg
                            | LogicalPlanAggregateFunctionV1::Min
                            | LogicalPlanAggregateFunctionV1::Max
                            | LogicalPlanAggregateFunctionV1::PercentileDisc { .. }
                            | LogicalPlanAggregateFunctionV1::PercentileCont { .. }
                            | LogicalPlanAggregateFunctionV1::ApproxQuantile { .. }
                    ) || (aggregate.function == LogicalPlanAggregateFunctionV1::Count
                        && aggregate.input_column_id.is_some()))
                {
                    continue;
                }
                let update = match aggregate.function {
                    LogicalPlanAggregateFunctionV1::ArgMax {
                        ordering_column_ordinal,
                    } => {
                        let Some(value) = single_key_aggregate::arg_max_input(
                            aggregate,
                            ordering_column_ordinal,
                            plan,
                            catalog,
                            record,
                        )?
                        else {
                            continue;
                        };
                        FilteredAggregateUpdate::Multiset {
                            aggregate: aggregate.clone(),
                            value,
                        }
                    }
                    LogicalPlanAggregateFunctionV1::Sum
                        if aggregate.input_column_id.as_ref().is_some_and(|id| {
                            catalog.relation_schema.columns.iter().any(|column| {
                                column.column_id == *id
                                    && column.physical_arrow_type == ArrowPhysicalTypeV1::Float64
                            })
                        }) =>
                    {
                        FilteredAggregateUpdate::Avg {
                            aggregate: aggregate.clone(),
                            amount: aggregate_input_f64_value(
                                aggregate,
                                plan.sum_value_column_id.as_str(),
                                record,
                                catalog,
                            )?,
                        }
                    }
                    LogicalPlanAggregateFunctionV1::Sum => FilteredAggregateUpdate::AddI64 {
                        aggregate: aggregate.clone(),
                        delta: i128::from(aggregate_input_i64_value(
                            aggregate,
                            plan.sum_value_column_id.as_str(),
                            record,
                            catalog,
                        )?) * i128::from(record.weight),
                        qualifying_count_delta: Some(record.weight),
                    },
                    LogicalPlanAggregateFunctionV1::Avg => {
                        if filtered_avg_input_is_integer(
                            aggregate,
                            plan.sum_value_column_id.as_str(),
                            catalog,
                        )? {
                            let input = filtered_single_avg_input(
                                aggregate,
                                plan.sum_value_column_id.as_str(),
                                record,
                                catalog,
                            )?;
                            if input.is_null() {
                                continue;
                            }
                            FilteredAggregateUpdate::IntegerAvg {
                                aggregate: aggregate.clone(),
                                amount: json_i128_integer(&input)?,
                            }
                        } else {
                            FilteredAggregateUpdate::Avg {
                                aggregate: aggregate.clone(),
                                amount: aggregate_input_f64_value(
                                    aggregate,
                                    plan.sum_value_column_id.as_str(),
                                    record,
                                    catalog,
                                )?,
                            }
                        }
                    }
                    LogicalPlanAggregateFunctionV1::Count => FilteredAggregateUpdate::AddI64 {
                        aggregate: aggregate.clone(),
                        delta: i128::from(record.weight),
                        qualifying_count_delta: None,
                    },
                    LogicalPlanAggregateFunctionV1::CountDistinct => {
                        let input_value = aggregate_input_value(
                            aggregate,
                            plan.sum_value_column_id.as_str(),
                            record,
                            catalog,
                        )?;
                        if input_value.is_null() {
                            continue;
                        }
                        FilteredAggregateUpdate::Multiset {
                            aggregate: aggregate.clone(),
                            value: input_value,
                        }
                    }
                    LogicalPlanAggregateFunctionV1::Min
                    | LogicalPlanAggregateFunctionV1::Max
                    | LogicalPlanAggregateFunctionV1::PercentileDisc { .. }
                    | LogicalPlanAggregateFunctionV1::PercentileCont { .. }
                    | LogicalPlanAggregateFunctionV1::ApproxQuantile { .. } => {
                        FilteredAggregateUpdate::Multiset {
                            aggregate: aggregate.clone(),
                            value: aggregate_input_value(
                                aggregate,
                                plan.sum_value_column_id.as_str(),
                                record,
                                catalog,
                            )?,
                        }
                    }
                };
                updates.push(update);
            }
            if updates.is_empty() {
                continue;
            }

            let key = sql_equality_key(record.key.as_json());
            before_rows
                .entry(key.clone())
                .or_insert_with(|| rows.get(&key).cloned());
            let row = rows.entry(key.clone()).or_insert_with(|| {
                zeroed_filtered_aggregate_record(record, &aggregate_outputs, true)
            });
            let row_value = row
                .value
                .as_json()
                .as_object()
                .cloned()
                .ok_or_else(invalid_runtime_state)?;
            let mut row_value = row_value;
            ensure_single_key_integer_avg_states(
                &mut row_value,
                &aggregate_outputs,
                plan.sum_value_column_id.as_str(),
                catalog,
            )?;
            for update in updates {
                match update {
                    FilteredAggregateUpdate::Multiset {
                        aggregate,
                        value: multiset_value,
                    } => {
                        if matches!(
                            aggregate.function,
                            LogicalPlanAggregateFunctionV1::ApproxQuantile { .. }
                        ) {
                            single_key_aggregate::update_approx_quantile_values(
                                &mut row_value,
                                &aggregate.output_column_id,
                                &multiset_value,
                                record.weight,
                            )?;
                            continue;
                        }
                        update_filtered_multiset_value(
                            &mut row_value,
                            &aggregate.output_column_id,
                            &multiset_value,
                            record.weight,
                        )?;
                    }
                    FilteredAggregateUpdate::AddI64 {
                        aggregate,
                        delta,
                        qualifying_count_delta,
                    } => {
                        if let Some(count_delta) = qualifying_count_delta {
                            let state = row_value
                                .get_mut(&aggregate.output_column_id)
                                .and_then(Value::as_object_mut)
                                .ok_or_else(invalid_runtime_state)?;
                            let entry = sum_deltas
                                .entry((key.clone(), aggregate.output_column_id.clone()))
                                .or_default();
                            *entry = entry.checked_add(delta).ok_or_else(invalid_runtime_state)?;
                            update_hidden_count(state, "count", count_delta)?;
                            continue;
                        }
                        let current = row_value
                            .get(&aggregate.output_column_id)
                            .map(json_i64_value)
                            .transpose()?
                            .unwrap_or_default();
                        let next = i64::try_from(i128::from(current) + delta)
                            .map_err(|_| invalid_runtime_state())?;
                        row_value.insert(
                            aggregate.output_column_id.clone(),
                            Value::Number(JsonNumber::from(next)),
                        );
                    }
                    FilteredAggregateUpdate::Avg { aggregate, amount } => {
                        if aggregate.function == LogicalPlanAggregateFunctionV1::Sum
                            && !row_value
                                .get(&aggregate.output_column_id)
                                .is_some_and(Value::is_object)
                        {
                            row_value.insert(
                                aggregate.output_column_id.clone(),
                                zeroed_filtered_avg_value(),
                            );
                        }
                        update_filtered_avg_value(
                            &mut row_value,
                            &aggregate.output_column_id,
                            amount,
                            record.weight,
                        )?;
                    }
                    FilteredAggregateUpdate::IntegerAvg { aggregate, amount } => {
                        ensure_filtered_integer_avg_state(
                            &mut row_value,
                            &aggregate.output_column_id,
                        )?;
                        update_filtered_integer_avg_value(
                            &mut row_value,
                            &aggregate.output_column_id,
                            amount,
                            record.weight,
                        )?;
                    }
                    FilteredAggregateUpdate::Decimal { .. } => return Err(invalid_runtime_state()),
                }
            }
            row.value = DeltaValue::from_json(Value::Object(row_value));
        }

        for ((key, output), delta) in sum_deltas {
            let row = rows.get_mut(&key).ok_or_else(invalid_runtime_state)?;
            let mut value = row
                .value
                .as_json()
                .as_object()
                .cloned()
                .ok_or_else(invalid_runtime_state)?;
            let state = value
                .get_mut(&output)
                .and_then(Value::as_object_mut)
                .ok_or_else(invalid_runtime_state)?;
            let sum = state
                .get("sum")
                .and_then(Value::as_i64)
                .ok_or_else(invalid_runtime_state)?;
            let next = i64::try_from(
                i128::from(sum)
                    .checked_add(delta)
                    .ok_or_else(invalid_runtime_state)?,
            )
            .map_err(|_| invalid_runtime_state())?;
            state.insert("sum".into(), Value::Number(JsonNumber::from(next)));
            row.value = DeltaValue::from_json(Value::Object(value));
        }
        for key in before_rows.keys() {
            if let Some(row) = rows.get_mut(key) {
                let mut value = row
                    .value
                    .as_json()
                    .as_object()
                    .cloned()
                    .ok_or_else(invalid_runtime_state)?;
                for aggregate in &aggregate_outputs {
                    if let LogicalPlanAggregateFunctionV1::ApproxQuantile { percentile } =
                        aggregate.function
                    {
                        let state = value
                            .get_mut(&aggregate.output_column_id)
                            .ok_or_else(invalid_runtime_state)?;
                        single_key_aggregate::rebuild_approx_quantile(state, percentile)?;
                    }
                }
                row.value = DeltaValue::from_json(Value::Object(value));
            }
        }
        let mut output = Vec::new();
        for (key, before) in &before_rows {
            let after = rows.get(key).cloned();
            if before == &after {
                continue;
            }
            if let Some(before) = before {
                output.push(before.inverse().map_err(|_| invalid_runtime_state())?);
            }
            if let Some(after) = after {
                output.push(after);
            }
        }
        Ok(DeltaBatch::from_records(output))
    })();
    match result {
        Ok(delta) => Ok((before_rows.into_iter().collect(), delta)),
        Err(err) => {
            rollback_keyed_map(rows, before_rows.into_iter().collect());
            Err(err)
        }
    }
}

fn validate_group_input_count_state(
    group_input_counts: &DeltaBatch,
    filtered_state: &DeltaBatch,
    plan: &SupportedViewPlan,
    catalog: &VelorixRelationCatalogV1,
) -> Result<(), StandingProgramRuntimeError> {
    let mut live_keys = BTreeSet::new();
    for row in group_input_counts
        .net_rows()
        .map_err(|_| invalid_checkpoint())?
    {
        if row.weight != 1 {
            return Err(invalid_checkpoint());
        }
        let count = row
            .value
            .as_json()
            .as_object()
            .and_then(|value| value.get("count"))
            .and_then(Value::as_i64)
            .ok_or_else(invalid_checkpoint)?;
        if count <= 0 {
            return Err(invalid_checkpoint());
        }
        if !live_keys.insert(sql_equality_key(row.key.as_json())) {
            return Err(invalid_checkpoint());
        }
    }
    let mut state_keys = BTreeSet::new();
    for row in filtered_state
        .net_rows()
        .map_err(|_| invalid_checkpoint())?
    {
        if row.weight != 1 {
            return Err(invalid_checkpoint());
        }
        let key = sql_equality_key(row.key.as_json());
        validate_single_key_aggregate_group_key(row.key.as_json(), plan, catalog)
            .map_err(|_| invalid_checkpoint())?;
        if !live_keys.contains(&key) {
            return Err(invalid_checkpoint());
        }
        let value = row
            .value
            .as_json()
            .as_object()
            .ok_or_else(invalid_checkpoint)?;
        for aggregate in supported_view_plan_aggregate_outputs(plan) {
            project_aggregate_value(value, &aggregate).map_err(|_| invalid_checkpoint())?;
            if let LogicalPlanAggregateFunctionV1::ApproxQuantile { percentile } =
                aggregate.function
            {
                let state = value
                    .get(&aggregate.output_column_id)
                    .ok_or_else(invalid_checkpoint)?;
                single_key_aggregate::validate_approx_quantile_checkpoint(state, percentile)?;
            }
        }
        if !state_keys.insert(key) {
            return Err(invalid_checkpoint());
        }
    }
    if state_keys != live_keys {
        return Err(invalid_checkpoint());
    }
    Ok(())
}

fn validate_single_key_aggregate_group_key(
    key: &Value,
    plan: &SupportedViewPlan,
    catalog: &VelorixRelationCatalogV1,
) -> Result<(), StandingProgramRuntimeError> {
    let group_keys = supported_view_plan_group_keys(plan);
    if supported_view_plan_is_singleton(plan) {
        if key == &singleton_aggregate_key("state") {
            return Ok(());
        }
        return Err(invalid_checkpoint());
    }
    if group_keys.len() == 1 {
        let group_key = &group_keys[0];
        let expected_type = if let Some(column_id) = &group_key.input_column_id {
            let column = catalog_column(catalog, column_id)?;
            if key.is_null() {
                return if column.nullable {
                    Ok(())
                } else {
                    Err(invalid_checkpoint())
                };
            }
            sql_type_from_catalog_column(column)?
        } else {
            SqlDataType::Int64
        };
        return validate_group_key_value_type(key, &expected_type);
    }
    let object = key.as_object().ok_or_else(invalid_checkpoint)?;
    if object.len() != group_keys.len() {
        return Err(invalid_checkpoint());
    }
    for group_key in group_keys {
        let value = object
            .get(&group_key.output_column_id)
            .ok_or_else(invalid_checkpoint)?;
        let expected_type = if let Some(column_id) = &group_key.input_column_id {
            let column = catalog_column(catalog, column_id)?;
            if value.is_null() {
                if !column.nullable {
                    return Err(invalid_checkpoint());
                }
                continue;
            }
            sql_type_from_catalog_column(column)?
        } else {
            SqlDataType::Int64
        };
        validate_group_key_value_type(value, &expected_type)?;
    }
    Ok(())
}

fn validate_group_key_value_type(
    value: &Value,
    expected_type: &SqlDataType,
) -> Result<(), StandingProgramRuntimeError> {
    let valid = match expected_type {
        SqlDataType::Utf8 | SqlDataType::Char { .. } => value.is_null() || value.is_string(),
        SqlDataType::Int8
        | SqlDataType::Int16
        | SqlDataType::Int32
        | SqlDataType::Int64
        | SqlDataType::Date
        | SqlDataType::Timestamp { .. } => value.is_i64(),
        SqlDataType::Float32 | SqlDataType::Float64 => value.is_number(),
        SqlDataType::Bool => value.is_boolean(),
        SqlDataType::Decimal { .. } => value.is_string(),
        SqlDataType::Json => true,
        _ => true,
    };
    if valid {
        Ok(())
    } else {
        Err(invalid_checkpoint())
    }
}

/// Restores zero-contribution rows for live groups and drops rows only after
/// the source multiplicity reaches zero.
#[cfg(test)]
fn synchronize_filtered_aggregate_groups(
    state: &DeltaBatch,
    group_input_counts: &DeltaBatch,
    plan: &SupportedViewPlan,
    catalog: &VelorixRelationCatalogV1,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    let aggregate_outputs = supported_view_plan_aggregate_outputs(plan);
    let mut rows = BTreeMap::new();
    for row in state.net_rows().map_err(|_| invalid_runtime_state())? {
        if row.weight != 1 {
            return Err(invalid_runtime_state());
        }
        let key = sql_equality_key(row.key.as_json());
        if rows.insert(key, row).is_some() {
            return Err(invalid_runtime_state());
        }
    }
    let mut live_keys = BTreeSet::new();
    for row in group_input_counts
        .net_rows()
        .map_err(|_| invalid_runtime_state())?
    {
        if row.weight != 1 {
            return Err(invalid_runtime_state());
        }
        let count = row
            .value
            .as_json()
            .as_object()
            .and_then(|value| value.get("count"))
            .and_then(Value::as_i64)
            .ok_or_else(invalid_runtime_state)?;
        if count <= 0 {
            return Err(invalid_runtime_state());
        }
        let key = sql_equality_key(row.key.as_json());
        if !live_keys.insert(key.clone()) {
            return Err(invalid_runtime_state());
        }
        rows.entry(key)
            .or_insert_with(|| zeroed_filtered_aggregate_record(&row, &aggregate_outputs, true));
    }
    rows.retain(|key, _| live_keys.contains(key));
    for row in rows.values_mut() {
        let mut value = row
            .value
            .as_json()
            .as_object()
            .cloned()
            .ok_or_else(invalid_runtime_state)?;
        ensure_single_key_integer_avg_states(
            &mut value,
            &aggregate_outputs,
            plan.sum_value_column_id.as_str(),
            catalog,
        )?;
        row.value = DeltaValue::from_json(Value::Object(value));
    }
    let next = DeltaBatch::from_records(rows.into_values());
    validate_published_output(&next)?;
    Ok(next)
}

enum FilteredAggregateUpdate {
    AddI64 {
        aggregate: SupportedAggregateOutput,
        delta: i128,
        qualifying_count_delta: Option<i64>,
    },
    Avg {
        aggregate: SupportedAggregateOutput,
        amount: f64,
    },
    IntegerAvg {
        aggregate: SupportedAggregateOutput,
        amount: i128,
    },
    Decimal {
        aggregate: SupportedAggregateOutput,
        amount: Value,
        precision: u8,
        scale: u8,
    },
    Multiset {
        aggregate: SupportedAggregateOutput,
        value: Value,
    },
}

// A retraction cancels only its own image. Consolidate the previous row
// together with the entire epoch before deciding which image survives.
fn corrected_input_image(
    mut changes: Vec<DeltaRecord>,
    previous: Option<(&Value, &BTreeMap<String, Value>, i64)>,
) -> Result<Option<DeltaRecord>, StandingProgramRuntimeError> {
    if let Some((key, values, weight)) = previous {
        changes.push(DeltaRecord::new(
            DeltaKey::from_json(key.clone()),
            DeltaValue::from_json(Value::Object(
                values.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            )),
            weight,
        ));
    }
    let mut net = DeltaBatch::from_records(changes)
        .net_rows()
        .map_err(|_| invalid_runtime_state())?;
    if net.len() > 1 || net.first().is_some_and(|row| row.weight < 1) {
        return Err(invalid_runtime_state());
    }
    Ok(net.pop())
}

fn delta_batch_to_keyed_map(
    batch: &DeltaBatch,
) -> Result<BTreeMap<String, DeltaRecord>, StandingProgramRuntimeError> {
    let mut map = BTreeMap::new();
    for row in batch.net_rows().map_err(|_| invalid_runtime_state())? {
        if row.weight != 1 {
            return Err(invalid_runtime_state());
        }
        map.insert(sql_equality_key(row.key.as_json()), row);
    }
    Ok(map)
}

fn apply_delta_to_keyed_map(
    rows: &mut BTreeMap<String, DeltaRecord>,
    delta: &DeltaBatch,
) -> Result<Vec<(String, Option<DeltaRecord>)>, StandingProgramRuntimeError> {
    let mut touched_before = BTreeMap::<String, Option<DeltaRecord>>::new();
    // On error the caller never receives the undo log. Roll back even if
    // processing a later record failed before final multiplicity validation.
    if let Err(error) = apply_delta_to_keyed_map_inner(rows, delta, &mut touched_before) {
        rollback_keyed_map(rows, touched_before.into_iter().collect());
        return Err(error);
    }
    Ok(touched_before.into_iter().collect())
}

fn apply_delta_to_keyed_map_inner(
    rows: &mut BTreeMap<String, DeltaRecord>,
    delta: &DeltaBatch,
    touched_before: &mut BTreeMap<String, Option<DeltaRecord>>,
) -> Result<(), StandingProgramRuntimeError> {
    for record in delta.records() {
        let key = sql_equality_key(record.key.as_json());
        touched_before
            .entry(key.clone())
            .or_insert_with(|| rows.get(&key).cloned());
        match rows.get_mut(&key) {
            Some(existing) => {
                if existing.value == record.value {
                    let next_weight = existing
                        .weight
                        .checked_add(record.weight)
                        .ok_or_else(invalid_runtime_state)?;
                    if next_weight == 0 {
                        rows.remove(&key);
                    } else if next_weight < 0 {
                        return Err(invalid_runtime_state());
                    } else {
                        existing.weight = next_weight;
                    }
                } else {
                    let next_weight = existing
                        .weight
                        .checked_add(record.weight)
                        .ok_or_else(invalid_runtime_state)?;
                    if next_weight == 0 {
                        rows.remove(&key);
                    } else if next_weight > 0 {
                        if record.weight > 0 {
                            *existing = DeltaRecord::new(
                                record.key.clone(),
                                record.value.clone(),
                                next_weight,
                            );
                        } else {
                            existing.weight = next_weight;
                        }
                    } else {
                        return Err(invalid_runtime_state());
                    }
                }
            }
            None => {
                if record.weight < 0 {
                    return Err(invalid_runtime_state());
                }
                if record.weight > 0 {
                    rows.insert(key, record.clone());
                }
            }
        }
    }
    if touched_before
        .keys()
        .any(|key| rows.get(key).is_some_and(|row| row.weight != 1))
    {
        return Err(invalid_runtime_state());
    }
    Ok(())
}

#[test]
fn keyed_output_error_restores_earlier_records() {
    let record = |key: &str, weight| {
        DeltaRecord::new(
            DeltaKey::from_json(Value::String(key.into())),
            DeltaValue::from_json(Value::Null),
            weight,
        )
    };
    let mut rows = BTreeMap::new();
    apply_delta_to_keyed_map(&mut rows, &DeltaBatch::from_records([record("a", 1)])).unwrap();
    let before = rows.clone();
    let delta = DeltaBatch::from_records([record("a", -1), record("b", 1), record("absent", -1)]);
    assert!(apply_delta_to_keyed_map(&mut rows, &delta).is_err());
    assert_eq!(rows, before);
}

fn rollback_keyed_map(
    rows: &mut BTreeMap<String, DeltaRecord>,
    before_rows: Vec<(String, Option<DeltaRecord>)>,
) {
    for (key, before) in before_rows {
        match before {
            Some(row) => {
                rows.insert(key, row);
            }
            None => {
                rows.remove(&key);
            }
        }
    }
}

fn apply_filtered_join_aggregate_delta(
    current: &DeltaBatch,
    input: &DeltaBatch,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<(DeltaBatch, DeltaBatch), StandingProgramRuntimeError> {
    let mut rows = delta_batch_to_keyed_map(current)?;
    let (_, delta) =
        apply_filtered_join_aggregate_delta_incremental(&mut rows, input, plan, catalogs)?;
    let next = DeltaBatch::from_records(rows.into_values());
    validate_published_output(&next)?;
    Ok((next, delta))
}

type IncrementalJoinAggregatePatch = (Vec<(String, Option<DeltaRecord>)>, DeltaBatch);

fn apply_filtered_join_aggregate_delta_incremental(
    rows: &mut BTreeMap<String, DeltaRecord>,
    input: &DeltaBatch,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<IncrementalJoinAggregatePatch, StandingProgramRuntimeError> {
    let mut before_rows: BTreeMap<String, Option<DeltaRecord>> = BTreeMap::new();
    let result = apply_filtered_join_aggregate_delta_incremental_inner(
        rows,
        &mut before_rows,
        input,
        plan,
        catalogs,
    );
    match result {
        Ok(delta) => Ok((before_rows.into_iter().collect(), delta)),
        Err(err) => {
            rollback_keyed_map(rows, before_rows.into_iter().collect());
            Err(err)
        }
    }
}

fn apply_filtered_join_aggregate_delta_incremental_inner(
    rows: &mut BTreeMap<String, DeltaRecord>,
    before_rows: &mut BTreeMap<String, Option<DeltaRecord>>,
    input: &DeltaBatch,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    let aggregate_outputs = supported_join_view_plan_aggregate_outputs(plan);
    let mut sum_deltas = BTreeMap::<(String, String), i128>::new();
    type DecimalUpdates = BTreeMap<(String, String), (u8, u8, Vec<(Value, i64)>)>;
    let mut decimal_updates = DecimalUpdates::new();
    let track_group_rows = join_needs_group_row_count(plan, catalogs)?;
    for record in input.records() {
        let extended_left_state = track_group_rows;
        let mut updates = Vec::new();
        for aggregate in &aggregate_outputs {
            let include = match plan
                .aggregate_filter_exprs
                .get(aggregate.output_column_id.as_str())
            {
                Some(predicate_expr) => join_predicate_expr_matches_joined_record(
                    predicate_expr,
                    plan,
                    catalogs,
                    record,
                )?,
                None => true,
            };
            if !include {
                continue;
            }
            let input_value = join_aggregate_input_value(aggregate, plan, catalogs, record)?;
            let integer_avg_input = aggregate.function == LogicalPlanAggregateFunctionV1::Avg
                && filtered_join_avg_input_is_integer(aggregate, plan, catalogs)?;
            let sum_type = if aggregate.function == LogicalPlanAggregateFunctionV1::Sum
                && join_group_key_is_payload(plan)
            {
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
                            .ok_or_else(invalid_runtime_state)?,
                    )?
                    .physical_arrow_type,
                )
            } else {
                None
            };
            let update = match aggregate.function {
                LogicalPlanAggregateFunctionV1::ArgMax { .. }
                | LogicalPlanAggregateFunctionV1::ApproxQuantile { .. } => {
                    return Err(invalid_runtime_state());
                }
                LogicalPlanAggregateFunctionV1::PercentileDisc { .. }
                | LogicalPlanAggregateFunctionV1::PercentileCont { .. } => {
                    FilteredAggregateUpdate::Multiset {
                        aggregate: aggregate.clone(),
                        value: input_value.clone(),
                    }
                }
                LogicalPlanAggregateFunctionV1::Sum if input_value.is_null() => continue,
                LogicalPlanAggregateFunctionV1::Sum
                    if matches!(sum_type, Some(ArrowPhysicalTypeV1::Decimal128 { .. })) =>
                {
                    let Some(ArrowPhysicalTypeV1::Decimal128 { precision, scale }) = sum_type
                    else {
                        unreachable!()
                    };
                    FilteredAggregateUpdate::Decimal {
                        aggregate: aggregate.clone(),
                        amount: input_value.clone(),
                        precision: *precision,
                        scale: *scale,
                    }
                }
                LogicalPlanAggregateFunctionV1::Sum
                    if matches!(sum_type, Some(ArrowPhysicalTypeV1::Float64)) =>
                {
                    FilteredAggregateUpdate::Avg {
                        aggregate: aggregate.clone(),
                        amount: aggregate_sum_as_f64(&input_value)?,
                    }
                }
                LogicalPlanAggregateFunctionV1::Sum => FilteredAggregateUpdate::AddI64 {
                    aggregate: aggregate.clone(),
                    delta: i128::from(json_i64_value(&input_value)?) * i128::from(record.weight),
                    qualifying_count_delta: extended_left_state.then_some(record.weight),
                },
                LogicalPlanAggregateFunctionV1::Count
                    if aggregate.input_column_id.is_some() && input_value.is_null() =>
                {
                    continue;
                }
                LogicalPlanAggregateFunctionV1::Count => FilteredAggregateUpdate::AddI64 {
                    aggregate: aggregate.clone(),
                    delta: i128::from(record.weight),
                    qualifying_count_delta: None,
                },
                LogicalPlanAggregateFunctionV1::CountDistinct if input_value.is_null() => {
                    continue;
                }
                LogicalPlanAggregateFunctionV1::CountDistinct => {
                    FilteredAggregateUpdate::Multiset {
                        aggregate: aggregate.clone(),
                        value: input_value.clone(),
                    }
                }
                LogicalPlanAggregateFunctionV1::Avg if input_value.is_null() => continue,
                LogicalPlanAggregateFunctionV1::Avg if integer_avg_input => {
                    FilteredAggregateUpdate::IntegerAvg {
                        aggregate: aggregate.clone(),
                        amount: json_i128_integer(&input_value)?,
                    }
                }
                LogicalPlanAggregateFunctionV1::Avg => FilteredAggregateUpdate::Avg {
                    aggregate: aggregate.clone(),
                    amount: aggregate_sum_as_f64(&input_value)?,
                },
                LogicalPlanAggregateFunctionV1::Min | LogicalPlanAggregateFunctionV1::Max
                    if input_value.is_null() =>
                {
                    continue;
                }
                LogicalPlanAggregateFunctionV1::Min | LogicalPlanAggregateFunctionV1::Max => {
                    FilteredAggregateUpdate::Multiset {
                        aggregate: aggregate.clone(),
                        value: input_value.clone(),
                    }
                }
            };
            updates.push(update);
        }
        if updates.is_empty() && !extended_left_state {
            continue;
        }

        let aggregate_key = joined_aggregate_group_key(record, plan)?;
        let key = sql_equality_key(aggregate_key.as_json());
        before_rows
            .entry(key.clone())
            .or_insert_with(|| rows.get(&key).cloned());
        let row = rows.entry(key.clone()).or_insert_with(|| {
            let zero = zeroed_filtered_aggregate_record(record, &aggregate_outputs, false);
            let mut value = zero
                .value
                .as_json()
                .as_object()
                .cloned()
                .expect("zero aggregate object");
            if track_group_rows {
                for aggregate in &aggregate_outputs {
                    if aggregate.function == LogicalPlanAggregateFunctionV1::Sum {
                        value.insert(
                            sum_qualifying_count_key(&aggregate.output_column_id),
                            Value::Number(JsonNumber::from(0)),
                        );
                    }
                }
            }
            DeltaRecord::new(
                aggregate_key,
                DeltaValue::from_json(Value::Object(value)),
                zero.weight,
            )
        });
        let value = row
            .value
            .as_json()
            .as_object()
            .cloned()
            .ok_or_else(invalid_runtime_state)?;
        let mut value = value;
        ensure_join_integer_avg_states(&mut value, &aggregate_outputs, plan, catalogs)?;
        if extended_left_state {
            update_hidden_count(&mut value, left_join_group_row_count_key(), record.weight)?;
        }
        for update in updates {
            match update {
                FilteredAggregateUpdate::Multiset {
                    aggregate,
                    value: multiset_value,
                } => {
                    update_filtered_multiset_value(
                        &mut value,
                        &aggregate.output_column_id,
                        &multiset_value,
                        record.weight,
                    )?;
                }
                FilteredAggregateUpdate::AddI64 {
                    aggregate,
                    delta,
                    qualifying_count_delta,
                } => {
                    if aggregate.function == LogicalPlanAggregateFunctionV1::Sum {
                        let entry = sum_deltas
                            .entry((key.clone(), aggregate.output_column_id.clone()))
                            .or_default();
                        *entry = entry.checked_add(delta).ok_or_else(invalid_runtime_state)?;
                        if let Some(count_delta) = qualifying_count_delta {
                            update_hidden_count(
                                &mut value,
                                &sum_qualifying_count_key(&aggregate.output_column_id),
                                count_delta,
                            )?;
                        }
                        continue;
                    }
                    let current = value
                        .get(&aggregate.output_column_id)
                        .map(json_i64_value)
                        .transpose()?
                        .unwrap_or_default();
                    let next = i64::try_from(i128::from(current) + delta)
                        .map_err(|_| invalid_runtime_state())?;
                    value.insert(
                        aggregate.output_column_id.clone(),
                        Value::Number(JsonNumber::from(next)),
                    );
                    if let Some(count_delta) = qualifying_count_delta {
                        update_hidden_count(
                            &mut value,
                            &sum_qualifying_count_key(&aggregate.output_column_id),
                            count_delta,
                        )?;
                    }
                }
                FilteredAggregateUpdate::Avg { aggregate, amount } => {
                    if extended_left_state
                        && aggregate.function == LogicalPlanAggregateFunctionV1::Sum
                    {
                        update_hidden_count(
                            &mut value,
                            &sum_qualifying_count_key(&aggregate.output_column_id),
                            record.weight,
                        )?;
                    }
                    if aggregate.function == LogicalPlanAggregateFunctionV1::Sum
                        && !value
                            .get(&aggregate.output_column_id)
                            .is_some_and(Value::is_object)
                    {
                        value.insert(
                            aggregate.output_column_id.clone(),
                            zeroed_filtered_avg_value(),
                        );
                    }
                    update_filtered_avg_value(
                        &mut value,
                        &aggregate.output_column_id,
                        amount,
                        record.weight,
                    )?;
                }
                FilteredAggregateUpdate::IntegerAvg { aggregate, amount } => {
                    ensure_filtered_integer_avg_state(&mut value, &aggregate.output_column_id)?;
                    update_filtered_integer_avg_value(
                        &mut value,
                        &aggregate.output_column_id,
                        amount,
                        record.weight,
                    )?;
                }
                FilteredAggregateUpdate::Decimal {
                    aggregate,
                    amount,
                    precision,
                    scale,
                } => {
                    if extended_left_state {
                        update_hidden_count(
                            &mut value,
                            &sum_qualifying_count_key(&aggregate.output_column_id),
                            record.weight,
                        )?;
                    }
                    let entry = decimal_updates
                        .entry((key.clone(), aggregate.output_column_id))
                        .or_insert_with(|| (precision, scale, Vec::new()));
                    if entry.0 != precision || entry.1 != scale {
                        return Err(invalid_runtime_state());
                    }
                    entry.2.push((amount, record.weight));
                }
            }
        }
        row.value = DeltaValue::from_json(Value::Object(value));
    }

    for ((key, output), delta) in sum_deltas {
        let row = rows.get_mut(&key).ok_or_else(invalid_runtime_state)?;
        let mut value = row
            .value
            .as_json()
            .as_object()
            .cloned()
            .ok_or_else(invalid_runtime_state)?;
        let current = value
            .get(&output)
            .map(json_i64_value)
            .transpose()?
            .unwrap_or_default();
        let next = i64::try_from(
            i128::from(current)
                .checked_add(delta)
                .ok_or_else(invalid_runtime_state)?,
        )
        .map_err(|_| invalid_runtime_state())?;
        value.insert(output, Value::Number(JsonNumber::from(next)));
        row.value = DeltaValue::from_json(Value::Object(value));
    }
    for ((key, output), (precision, scale, changes)) in decimal_updates {
        let row = rows.get_mut(&key).ok_or_else(invalid_runtime_state)?;
        let mut value = row
            .value
            .as_json()
            .as_object()
            .cloned()
            .ok_or_else(invalid_runtime_state)?;
        update_filtered_decimal_sum(&mut value, &output, &changes, precision, scale)?;
        row.value = DeltaValue::from_json(Value::Object(value));
    }
    for key in before_rows.keys() {
        let row = rows.get(key).ok_or_else(invalid_runtime_state)?;
        if !filtered_aggregate_record_is_live(row, &aggregate_outputs, track_group_rows)? {
            rows.remove(key);
        }
    }

    let mut output = Vec::new();
    for (key, before) in before_rows.iter() {
        let after = rows.get(key).cloned();
        if before.as_ref() == after.as_ref() {
            continue;
        }
        if let Some(before) = before {
            output.push(before.inverse().map_err(|_| invalid_runtime_state())?);
        }
        if let Some(after) = after {
            output.push(after);
        }
    }
    Ok(DeltaBatch::from_records(output))
}

fn joined_aggregate_group_key(
    record: &DeltaRecord,
    plan: &SupportedJoinViewPlan,
) -> Result<DeltaKey, StandingProgramRuntimeError> {
    if supported_join_view_plan_is_singleton(plan) {
        Ok(DeltaKey::from_json(singleton_aggregate_key("join_state")))
    } else if join_group_key_is_payload(plan) {
        let group_key = if plan.group_key_relation_id == plan.left_input_relation_id {
            if plan.group_key_column_id != plan.sum_value_column_id {
                return Err(invalid_runtime_state());
            }
            joined_left_value(record)?
        } else {
            joined_right_predicate_value(plan, &plan.group_key_column_id, record)?
        };
        Ok(DeltaKey::from_json(group_key.clone()))
    } else if plan.composite_equality.is_some() {
        let values = record
            .key
            .as_json()
            .as_array()
            .ok_or_else(invalid_runtime_state)?;
        let pairs =
            supported_join_view_plan_key_pairs(plan).map_err(|_| invalid_runtime_state())?;
        let position = pairs
            .iter()
            .position(|pair| {
                if plan.group_key_relation_id == plan.left_input_relation_id {
                    pair.left_column_id == plan.group_key_column_id
                } else {
                    pair.right_column_id == plan.group_key_column_id
                }
            })
            .ok_or_else(invalid_runtime_state)?;
        Ok(DeltaKey::from_json(
            values
                .get(position)
                .cloned()
                .ok_or_else(invalid_runtime_state)?,
        ))
    } else {
        Ok(record.key.clone())
    }
}

fn publish_join_aggregate_state(
    state: &DeltaBatch,
    plan: &SupportedJoinViewPlan,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if !supported_join_view_plan_is_singleton(plan) {
        return Ok(state.clone());
    }
    let rows = state.net_rows().map_err(|_| invalid_runtime_state())?;
    let value = match rows.as_slice() {
        [] => {
            let aggregate_outputs = supported_join_view_plan_aggregate_outputs(plan);
            let [count] = aggregate_outputs.as_slice() else {
                return Err(invalid_runtime_state());
            };
            let mut value = Map::new();
            value.insert(
                count.output_column_id.clone(),
                Value::Number(JsonNumber::from(0)),
            );
            DeltaValue::from_json(Value::Object(value))
        }
        [row] if row.weight == 1 => row.value.clone(),
        _ => return Err(invalid_runtime_state()),
    };
    Ok(DeltaBatch::from_records(vec![DeltaRecord::new(
        DeltaKey::from_json(singleton_aggregate_key("join_publication")),
        value,
        1,
    )]))
}

fn zeroed_filtered_aggregate_record(
    input: &DeltaRecord,
    aggregate_outputs: &[SupportedAggregateOutput],
    track_sum_qualifying_count: bool,
) -> DeltaRecord {
    let mut value = serde_json::Map::new();
    for aggregate in aggregate_outputs {
        let initial = match aggregate.function {
            LogicalPlanAggregateFunctionV1::ApproxQuantile { percentile } => {
                single_key_aggregate::zeroed_approx_quantile(percentile)
            }
            LogicalPlanAggregateFunctionV1::ArgMax { .. } => Value::Array(Vec::new()),
            LogicalPlanAggregateFunctionV1::CountDistinct => Value::Array(Vec::new()),
            LogicalPlanAggregateFunctionV1::Avg => zeroed_filtered_avg_value(),
            LogicalPlanAggregateFunctionV1::Sum if track_sum_qualifying_count => {
                serde_json::json!({"sum": 0, "count": 0})
            }
            LogicalPlanAggregateFunctionV1::Min
            | LogicalPlanAggregateFunctionV1::Max
            | LogicalPlanAggregateFunctionV1::PercentileDisc { .. }
            | LogicalPlanAggregateFunctionV1::PercentileCont { .. } => Value::Array(Vec::new()),
            _ => Value::Number(JsonNumber::from(0)),
        };
        value.insert(aggregate.output_column_id.clone(), initial);
    }
    DeltaRecord::new(
        input.key.clone(),
        DeltaValue::from_json(Value::Object(value)),
        1,
    )
}

fn filtered_aggregate_record_is_live(
    record: &DeltaRecord,
    aggregate_outputs: &[SupportedAggregateOutput],
    has_group_row_count: bool,
) -> Result<bool, StandingProgramRuntimeError> {
    let value = record
        .value
        .as_json()
        .as_object()
        .ok_or_else(invalid_runtime_state)?;
    if has_group_row_count {
        let group_row_count = value
            .get(left_join_group_row_count_key())
            .ok_or_else(invalid_runtime_state)?;
        let group_row_count = group_row_count.as_i64().ok_or_else(invalid_runtime_state)?;
        if group_row_count < 0 {
            return Err(invalid_runtime_state());
        }
        return Ok(group_row_count > 0);
    }
    for aggregate in aggregate_outputs {
        if let Some(state) = value
            .get(&aggregate.output_column_id)
            .and_then(Value::as_object)
        {
            if state.get("kind").and_then(Value::as_str) == Some(FILTERED_INTEGER_AVG_STATE_KIND) {
                let count = parse_canonical_i128_json(
                    state.get("count").ok_or_else(invalid_runtime_state)?,
                )?;
                if count < 0 {
                    return Err(invalid_runtime_state());
                }
                if count > 0 {
                    return Ok(true);
                }
            }
            if state
                .get("values")
                .and_then(Value::as_array)
                .is_some_and(|values| !values.is_empty())
            {
                return Ok(true);
            }
            if state
                .get("count")
                .and_then(Value::as_i64)
                .is_some_and(|count| count > 0)
            {
                return Ok(true);
            }
            continue;
        }
        match aggregate.function {
            LogicalPlanAggregateFunctionV1::CountDistinct => {
                if value
                    .get(&aggregate.output_column_id)
                    .and_then(Value::as_array)
                    .is_some_and(|values| !values.is_empty())
                {
                    return Ok(true);
                }
            }
            LogicalPlanAggregateFunctionV1::Avg => {
                if value
                    .get(&aggregate.output_column_id)
                    .and_then(Value::as_object)
                    .and_then(|value| value.get("count"))
                    .and_then(Value::as_i64)
                    .is_some_and(|count| count > 0)
                {
                    return Ok(true);
                }
            }
            LogicalPlanAggregateFunctionV1::Min
            | LogicalPlanAggregateFunctionV1::Max
            | LogicalPlanAggregateFunctionV1::ArgMax { .. }
            | LogicalPlanAggregateFunctionV1::PercentileDisc { .. }
            | LogicalPlanAggregateFunctionV1::PercentileCont { .. } => {
                if value
                    .get(&aggregate.output_column_id)
                    .and_then(Value::as_array)
                    .is_some_and(|values| !values.is_empty())
                {
                    return Ok(true);
                }
            }
            _ => {
                if value
                    .get(&aggregate.output_column_id)
                    .map(json_i64_value)
                    .transpose()?
                    .unwrap_or_default()
                    != 0
                {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

/// Nullability represented by the native join aggregate state.
pub fn join_aggregate_output_is_nullable(
    plan: &SupportedJoinViewPlan,
    aggregate: &SupportedAggregateOutput,
    left_catalog: &VelorixRelationCatalogV1,
    right_catalog: &VelorixRelationCatalogV1,
) -> bool {
    let input_nullable = join_aggregate_input_is_nullable(aggregate, left_catalog, right_catalog);
    (left_join_uses_extended_aggregate_state(plan)
        || (plan.join_kind == SupportedJoinKind::Left && join_group_key_is_payload(plan))
        || plan
            .aggregate_filter_exprs
            .contains_key(&aggregate.output_column_id)
        || input_nullable)
        && !matches!(
            aggregate.function,
            LogicalPlanAggregateFunctionV1::Count | LogicalPlanAggregateFunctionV1::CountDistinct
        )
}

fn join_aggregate_input_is_nullable(
    aggregate: &SupportedAggregateOutput,
    left_catalog: &VelorixRelationCatalogV1,
    right_catalog: &VelorixRelationCatalogV1,
) -> bool {
    let catalog =
        if aggregate.input_relation_side == Some(SupportedAggregateInputRelationSide::Right) {
            right_catalog
        } else {
            left_catalog
        };
    match &aggregate.input_expression {
        Some(SupportedProjectionExpr::Typed { program, .. }) => program.root.nullable,
        Some(expression) => join_legacy_expression_nullable(expression, catalog),
        None => aggregate.input_column_id.as_deref().is_none_or(|id| {
            catalog_column_by_id(catalog, id).map_or(true, |column| column.nullable)
        }),
    }
}

fn join_needs_group_row_count(
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<bool, StandingProgramRuntimeError> {
    let uses_state = join_plan_uses_runtime_aggregate_state(plan)
        || join_plan_uses_runtime_aggregate_state_for_catalog(
            plan,
            join_left_catalog(plan, catalogs)?,
        );
    Ok(uses_state && !narrow_left_count_tracks_group_rows(plan, catalogs)?)
}

fn narrow_left_count_tracks_group_rows(
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<bool, StandingProgramRuntimeError> {
    let outputs = supported_join_view_plan_aggregate_outputs(plan);
    if plan.join_kind != SupportedJoinKind::Left
        || join_group_key_is_payload(plan)
        || !plan.aggregate_filter_exprs.is_empty()
        || outputs.len() != 2
        || outputs[0].function != LogicalPlanAggregateFunctionV1::Sum
        || outputs[0].output_column_id != "sum"
        || outputs[0].input_relation_side != Some(SupportedAggregateInputRelationSide::Left)
        || outputs[0].input_expression.is_some()
        || outputs[1].function != LogicalPlanAggregateFunctionV1::Count
        || outputs[1].output_column_id != "count"
        || outputs[1].input_column_id.is_some()
        || outputs[1].input_expression.is_some()
    {
        return Ok(false);
    }
    Ok(!join_aggregate_input_is_nullable(
        &outputs[0],
        join_left_catalog(plan, catalogs)?,
        join_right_catalog(plan, catalogs)?,
    ))
}

fn validate_join_metadata_aliases(
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<(), StandingProgramRuntimeError> {
    if !join_needs_group_row_count(plan, catalogs)? {
        return Ok(());
    }
    let outputs = supported_join_view_plan_aggregate_outputs(plan);
    let has_sum = outputs
        .iter()
        .any(|output| output.function == LogicalPlanAggregateFunctionV1::Sum);
    let sum_prefix = sum_qualifying_count_key("");
    if outputs.iter().any(|output| {
        output.output_column_id == left_join_group_row_count_key()
            || (has_sum && output.output_column_id.starts_with(&sum_prefix))
    }) {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.reserved_metadata_alias",
        });
    }
    Ok(())
}

fn join_legacy_expression_nullable(
    expression: &SupportedProjectionExpr,
    catalog: &VelorixRelationCatalogV1,
) -> bool {
    match expression {
        SupportedProjectionExpr::Typed { program, .. } => program.root.nullable,
        SupportedProjectionExpr::Column { column_id } => {
            catalog_column_by_id(catalog, column_id).map_or(true, |column| column.nullable)
        }
        SupportedProjectionExpr::LiteralInt64 { .. }
        | SupportedProjectionExpr::CoalesceInt64 { .. } => false,
        SupportedProjectionExpr::BinaryInt64 { left, right, .. } => {
            join_legacy_expression_nullable(left, catalog)
                || join_legacy_expression_nullable(right, catalog)
        }
        SupportedProjectionExpr::AbsInt64 { expr } => {
            join_legacy_expression_nullable(expr, catalog)
        }
        SupportedProjectionExpr::CaseInt64 {
            then_expr,
            else_expr,
            ..
        } => {
            join_legacy_expression_nullable(then_expr, catalog)
                || join_legacy_expression_nullable(else_expr, catalog)
        }
        SupportedProjectionExpr::GreatestInt64 { .. }
        | SupportedProjectionExpr::LeastInt64 { .. } => true,
    }
}

fn left_join_uses_extended_aggregate_state(plan: &SupportedJoinViewPlan) -> bool {
    plan.join_kind == SupportedJoinKind::Full
        || (plan.join_kind == SupportedJoinKind::Left
            && (supported_join_view_plan_aggregate_outputs(plan)
                .iter()
                .any(|output| {
                    output.input_relation_side == Some(SupportedAggregateInputRelationSide::Right)
                })
                || plan.aggregate_filter_exprs.values().any(|predicate| {
                    join_predicate_expr_references_relation(
                        predicate,
                        &plan.right_input_relation_id,
                    )
                })
                || plan.predicate_expr.as_ref().is_some_and(|predicate| {
                    join_predicate_expr_references_relation(
                        predicate,
                        &plan.right_input_relation_id,
                    )
                })))
}

fn join_predicate_expr_references_relation(expr: &JoinPredicateExpr, relation_id: &str) -> bool {
    match expr {
        JoinPredicateExpr::Atom { predicate } => predicate.relation_id == relation_id,
        JoinPredicateExpr::ScalarInt64Comparison {
            relation_id: predicate_relation_id,
            ..
        } => predicate_relation_id == relation_id,
        JoinPredicateExpr::ScalarInt64ExpressionComparison {
            left_relation_id,
            right_relation_id,
            ..
        } => left_relation_id == relation_id || right_relation_id == relation_id,
        JoinPredicateExpr::And { left, right } | JoinPredicateExpr::Or { left, right } => {
            join_predicate_expr_references_relation(left, relation_id)
                || join_predicate_expr_references_relation(right, relation_id)
        }
    }
}

fn left_join_group_row_count_key() -> &'static str {
    "__velorix_left_join_group_row_count_v1"
}

fn sum_qualifying_count_key(output_column_id: &str) -> String {
    format!("__velorix_sum_qualifying_count_v1:{output_column_id}")
}

fn single_key_sum_qualifying_count_key(output_column_id: &str) -> String {
    format!("__velorix_single_key_sum_qualifying_count_v1:{output_column_id}")
}

fn update_hidden_count(
    value: &mut serde_json::Map<String, Value>,
    key: &str,
    delta: i64,
) -> Result<(), StandingProgramRuntimeError> {
    let current = value.get(key).and_then(Value::as_i64).unwrap_or_default();
    let next = current
        .checked_add(delta)
        .ok_or_else(invalid_runtime_state)?;
    if next < 0 {
        return Err(invalid_runtime_state());
    }
    value.insert(key.to_string(), Value::Number(JsonNumber::from(next)));
    Ok(())
}

fn update_filtered_multiset_value(
    row: &mut serde_json::Map<String, Value>,
    output_column_id: &str,
    distinct_value: &Value,
    weight: i64,
) -> Result<(), StandingProgramRuntimeError> {
    let mut values = row
        .get(output_column_id)
        .and_then(Value::as_array)
        .ok_or_else(invalid_runtime_state)?
        .iter()
        .map(|entry| {
            let entry = entry.as_object().ok_or_else(invalid_runtime_state)?;
            let value = entry
                .get("value")
                .cloned()
                .ok_or_else(invalid_runtime_state)?;
            let weight = entry
                .get("weight")
                .and_then(Value::as_i64)
                .ok_or_else(invalid_runtime_state)?;
            Ok((sql_equality_key(&value), (value, weight)))
        })
        .collect::<Result<BTreeMap<_, _>, StandingProgramRuntimeError>>()?;
    let key = sql_equality_key(distinct_value);
    let next_weight = values
        .get(&key)
        .map_or(0, |(_, weight)| *weight)
        .checked_add(weight)
        .ok_or_else(invalid_runtime_state)?;
    if next_weight < 0 {
        return Err(invalid_runtime_state());
    }
    if next_weight == 0 {
        values.remove(&key);
    } else {
        let representative = values
            .get(&key)
            .map_or_else(|| distinct_value.clone(), |(value, _)| value.clone());
        values.insert(key, (representative, next_weight));
    }
    row.insert(
        output_column_id.to_string(),
        Value::Array(
            values
                .into_values()
                .map(|(value, weight)| {
                    let mut entry = serde_json::Map::new();
                    entry.insert("value".to_string(), value);
                    entry.insert(
                        "weight".to_string(),
                        Value::Number(JsonNumber::from(weight)),
                    );
                    Value::Object(entry)
                })
                .collect(),
        ),
    );
    Ok(())
}

fn update_filtered_decimal_sum(
    row: &mut Map<String, Value>,
    output_column_id: &str,
    changes: &[(Value, i64)],
    precision: u8,
    scale: u8,
) -> Result<(), StandingProgramRuntimeError> {
    use arrow::datatypes::{i256, Decimal128Type, DecimalType};
    let (mut sum, mut count) = match row.get(output_column_id) {
        None | Some(Value::Number(_))
            if row
                .get(output_column_id)
                .is_none_or(|value| value.as_i64() == Some(0)) =>
        {
            (i256::ZERO, i256::ZERO)
        }
        Some(Value::Object(state)) => {
            let amount = state
                .get("sum")
                .and_then(Value::as_str)
                .and_then(|value| parse_decimal128(value, precision, scale))
                .ok_or_else(invalid_runtime_state)?;
            let count = state
                .get("count")
                .and_then(Value::as_i64)
                .filter(|count| *count >= 0)
                .ok_or_else(invalid_runtime_state)?;
            if count == 0 && amount != 0 {
                return Err(invalid_runtime_state());
            }
            (i256::from_i128(amount), i256::from_i128(i128::from(count)))
        }
        _ => return Err(invalid_runtime_state()),
    };
    for (amount, weight) in changes {
        let amount = amount
            .as_str()
            .and_then(|value| parse_decimal128(value, precision, scale))
            .ok_or_else(invalid_runtime_state)?;
        let weight = i256::from_i128(i128::from(*weight));
        sum = sum
            .checked_add(
                i256::from_i128(amount)
                    .checked_mul(weight)
                    .ok_or_else(invalid_runtime_state)?,
            )
            .ok_or_else(invalid_runtime_state)?;
        count = count
            .checked_add(weight)
            .ok_or_else(invalid_runtime_state)?;
    }
    let sum = sum.to_i128().ok_or_else(invalid_runtime_state)?;
    let count: i64 = count
        .to_i128()
        .and_then(|value| value.try_into().ok())
        .filter(|value| *value >= 0)
        .ok_or_else(invalid_runtime_state)?;
    if sum.unsigned_abs().to_string().len() > usize::from(precision) || (count == 0 && sum != 0) {
        return Err(invalid_runtime_state());
    }
    let next = serde_json::json!({"sum": Decimal128Type::format_decimal(sum, precision, scale as i8), "count": count});
    row.insert(output_column_id.to_string(), next);
    Ok(())
}

fn update_filtered_avg_value(
    row: &mut serde_json::Map<String, Value>,
    output_column_id: &str,
    amount: f64,
    weight: i64,
) -> Result<(), StandingProgramRuntimeError> {
    let current = row
        .get(output_column_id)
        .and_then(Value::as_object)
        .ok_or_else(invalid_runtime_state)?;
    let sum = current
        .get("sum")
        .and_then(Value::as_f64)
        .ok_or_else(invalid_runtime_state)?;
    let count = current
        .get("count")
        .and_then(Value::as_i64)
        .ok_or_else(invalid_runtime_state)?;
    if !amount.is_finite() {
        return Err(invalid_runtime_state());
    }
    let next_sum = sum + amount * weight as f64;
    if !next_sum.is_finite() {
        return Err(invalid_runtime_state());
    }
    let next_count = count
        .checked_add(weight)
        .ok_or_else(invalid_runtime_state)?;
    if next_count < 0 {
        return Err(invalid_runtime_state());
    }
    row.insert(
        output_column_id.to_string(),
        filtered_avg_value(if next_count == 0 { 0.0 } else { next_sum }, next_count)?,
    );
    Ok(())
}

const FILTERED_INTEGER_AVG_STATE_KIND: &str = "integer_avg_canonical_i128_v1";

fn canonical_i128_json(value: i128) -> Value {
    let value = CanonicalI128V1::new(value);
    Value::String(value.value().to_string())
}

fn parse_canonical_i128_json(value: &Value) -> Result<i128, StandingProgramRuntimeError> {
    let encoded = value.as_str().ok_or_else(invalid_runtime_state)?;
    let parsed = encoded
        .parse::<i128>()
        .map_err(|_| invalid_runtime_state())?;
    let canonical = CanonicalI128V1::new(parsed);
    if canonical.value().to_string() != encoded {
        return Err(invalid_runtime_state());
    }
    Ok(canonical.value())
}

fn zeroed_filtered_integer_avg_value() -> Value {
    let mut value = serde_json::Map::new();
    value.insert(
        "kind".to_string(),
        Value::String(FILTERED_INTEGER_AVG_STATE_KIND.to_string()),
    );
    value.insert("sum".to_string(), canonical_i128_json(0));
    value.insert("count".to_string(), canonical_i128_json(0));
    Value::Object(value)
}

fn ensure_filtered_integer_avg_state(
    row: &mut serde_json::Map<String, Value>,
    output_column_id: &str,
) -> Result<(), StandingProgramRuntimeError> {
    match row.get(output_column_id) {
        Some(value) if is_filtered_integer_avg_state(value) => Ok(()),
        Some(value) if is_zeroed_filtered_avg_placeholder(value) => {
            row.insert(
                output_column_id.to_string(),
                zeroed_filtered_integer_avg_value(),
            );
            Ok(())
        }
        None => {
            row.insert(
                output_column_id.to_string(),
                zeroed_filtered_integer_avg_value(),
            );
            Ok(())
        }
        _ => Err(invalid_runtime_state()),
    }
}

fn is_filtered_integer_avg_state(value: &Value) -> bool {
    value
        .as_object()
        .and_then(|object| object.get("kind"))
        .and_then(Value::as_str)
        == Some(FILTERED_INTEGER_AVG_STATE_KIND)
}

fn is_zeroed_filtered_avg_placeholder(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    object.get("kind").is_none()
        && object.get("sum").and_then(Value::as_i64) == Some(0)
        && object.get("count").and_then(Value::as_i64) == Some(0)
}

fn update_filtered_integer_avg_value(
    row: &mut serde_json::Map<String, Value>,
    output_column_id: &str,
    amount: i128,
    weight: i64,
) -> Result<(), StandingProgramRuntimeError> {
    let current = row
        .get(output_column_id)
        .and_then(Value::as_object)
        .filter(|value| {
            value.get("kind").and_then(Value::as_str) == Some(FILTERED_INTEGER_AVG_STATE_KIND)
        })
        .ok_or_else(invalid_runtime_state)?;
    let sum = parse_canonical_i128_json(current.get("sum").ok_or_else(invalid_runtime_state)?)?;
    let count = parse_canonical_i128_json(current.get("count").ok_or_else(invalid_runtime_state)?)?;
    let delta = amount
        .checked_mul(i128::from(weight))
        .ok_or_else(invalid_runtime_state)?;
    let next_sum = sum.checked_add(delta).ok_or_else(invalid_runtime_state)?;
    let next_count = count
        .checked_add(i128::from(weight))
        .filter(|count| *count >= 0)
        .ok_or_else(invalid_runtime_state)?;
    let next_sum = if next_count == 0 {
        if next_sum != 0 {
            return Err(invalid_runtime_state());
        }
        0
    } else {
        next_sum
    };
    let mut next = serde_json::Map::new();
    next.insert(
        "kind".to_string(),
        Value::String(FILTERED_INTEGER_AVG_STATE_KIND.to_string()),
    );
    next.insert("sum".to_string(), canonical_i128_json(next_sum));
    next.insert("count".to_string(), canonical_i128_json(next_count));
    row.insert(output_column_id.to_string(), Value::Object(next));
    Ok(())
}

fn zeroed_filtered_avg_value() -> Value {
    let mut value = serde_json::Map::new();
    value.insert("sum".to_string(), Value::Number(JsonNumber::from(0)));
    value.insert("count".to_string(), Value::Number(JsonNumber::from(0)));
    Value::Object(value)
}

fn filtered_avg_value(sum: f64, count: i64) -> Result<Value, StandingProgramRuntimeError> {
    let mut value = serde_json::Map::new();
    value.insert(
        "sum".to_string(),
        JsonNumber::from_f64(sum)
            .map(Value::Number)
            .ok_or_else(invalid_runtime_state)?,
    );
    value.insert("count".to_string(), Value::Number(JsonNumber::from(count)));
    Ok(Value::Object(value))
}

fn aggregate_input_record_value<'a>(
    aggregate: &SupportedAggregateOutput,
    value_column_id: &str,
    record: &'a DeltaRecord,
) -> &'a Value {
    let input_column_id = aggregate
        .input_column_id
        .as_deref()
        .unwrap_or(value_column_id);
    input_record_column_value(record, input_column_id)
}

fn aggregate_input_i64_value(
    aggregate: &SupportedAggregateOutput,
    value_column_id: &str,
    record: &DeltaRecord,
    catalog: &VelorixRelationCatalogV1,
) -> Result<i64, StandingProgramRuntimeError> {
    let Some(expression) = &aggregate.input_expression else {
        return json_i64_value(aggregate_input_record_value(
            aggregate,
            value_column_id,
            record,
        ));
    };
    let mut input = Map::new();
    input.insert(
        value_column_id.to_string(),
        input_record_column_value(record, value_column_id).clone(),
    );
    evaluate_projection_expr(expression, &input, catalog)
}

fn is_integer_scalar_type(ty: &RuntimeScalarTypeV1) -> bool {
    matches!(
        ty,
        RuntimeScalarTypeV1::Int8
            | RuntimeScalarTypeV1::Int16
            | RuntimeScalarTypeV1::Int32
            | RuntimeScalarTypeV1::Int64
            | RuntimeScalarTypeV1::UInt8
            | RuntimeScalarTypeV1::UInt16
            | RuntimeScalarTypeV1::UInt32
            | RuntimeScalarTypeV1::UInt64
    )
}

fn is_integer_arrow_type(ty: &ArrowPhysicalTypeV1) -> bool {
    matches!(
        ty,
        ArrowPhysicalTypeV1::Int8
            | ArrowPhysicalTypeV1::Int16
            | ArrowPhysicalTypeV1::Int32
            | ArrowPhysicalTypeV1::Int64
            | ArrowPhysicalTypeV1::UInt8
            | ArrowPhysicalTypeV1::UInt16
            | ArrowPhysicalTypeV1::UInt32
            | ArrowPhysicalTypeV1::UInt64
    )
}

fn json_i128_integer(value: &Value) -> Result<i128, StandingProgramRuntimeError> {
    value
        .as_i64()
        .map(i128::from)
        .or_else(|| value.as_u64().map(i128::from))
        .ok_or_else(invalid_runtime_state)
}

fn filtered_single_avg_input(
    aggregate: &SupportedAggregateOutput,
    value_column_id: &str,
    record: &DeltaRecord,
    catalog: &VelorixRelationCatalogV1,
) -> Result<Value, StandingProgramRuntimeError> {
    match &aggregate.input_expression {
        Some(SupportedProjectionExpr::Typed { program, .. }) => {
            let accessor = |id: &str| {
                let physical = catalog_column_by_id(catalog, id)
                    .ok()
                    .map(|column| &column.physical_arrow_type);
                typed_json_value_to_scalar(input_record_column_value(record, id).clone(), physical)
            };
            typed_scalar_value_to_json(
                evaluate_typed_expr(program, &accessor).map_err(|_| invalid_runtime_state())?,
            )
        }
        Some(_) => {
            aggregate_input_i64_value(aggregate, value_column_id, record, catalog).map(Value::from)
        }
        None => Ok(aggregate_input_record_value(aggregate, value_column_id, record).clone()),
    }
}

fn filtered_single_avg_input_is_decimal(
    aggregate: &SupportedAggregateOutput,
    value_column_id: &str,
    catalog: &VelorixRelationCatalogV1,
) -> Result<bool, StandingProgramRuntimeError> {
    if let Some(expression) = &aggregate.input_expression {
        return Ok(
            matches!(expression, SupportedProjectionExpr::Typed { program, .. } if matches!(&program.root.result_type, RuntimeScalarTypeV1::Decimal128 { .. })),
        );
    }
    let id = aggregate
        .input_column_id
        .as_deref()
        .unwrap_or(value_column_id);
    Ok(matches!(
        &catalog_column_by_id(catalog, id)?.physical_arrow_type,
        ArrowPhysicalTypeV1::Decimal128 { .. }
    ))
}

fn filtered_avg_input_is_integer(
    aggregate: &SupportedAggregateOutput,
    value_column_id: &str,
    catalog: &VelorixRelationCatalogV1,
) -> Result<bool, StandingProgramRuntimeError> {
    if let Some(expression) = &aggregate.input_expression {
        return Ok(match expression {
            SupportedProjectionExpr::Typed { program, .. } => {
                is_integer_scalar_type(&program.root.result_type)
            }
            _ => true,
        });
    }
    let input_column_id = aggregate
        .input_column_id
        .as_deref()
        .unwrap_or(value_column_id);
    Ok(is_integer_arrow_type(
        &catalog_column_by_id(catalog, input_column_id)?.physical_arrow_type,
    ))
}

fn ensure_single_key_integer_avg_states(
    row: &mut serde_json::Map<String, Value>,
    aggregates: &[SupportedAggregateOutput],
    value_column_id: &str,
    catalog: &VelorixRelationCatalogV1,
) -> Result<(), StandingProgramRuntimeError> {
    for aggregate in aggregates {
        if aggregate.function == LogicalPlanAggregateFunctionV1::Avg
            && filtered_avg_input_is_integer(aggregate, value_column_id, catalog)?
        {
            ensure_filtered_integer_avg_state(row, &aggregate.output_column_id)?;
        }
    }
    Ok(())
}

fn ensure_join_integer_avg_states(
    row: &mut serde_json::Map<String, Value>,
    aggregates: &[SupportedAggregateOutput],
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<(), StandingProgramRuntimeError> {
    for aggregate in aggregates {
        if aggregate.function == LogicalPlanAggregateFunctionV1::Avg
            && filtered_join_avg_input_is_integer(aggregate, plan, catalogs)?
        {
            ensure_filtered_integer_avg_state(row, &aggregate.output_column_id)?;
        }
    }
    Ok(())
}

pub(super) fn validate_single_key_filtered_avg_checkpoint(
    state: &DeltaBatch,
    plan: &SupportedViewPlan,
    catalog: &VelorixRelationCatalogV1,
    aggregates: &[SupportedAggregateOutput],
) -> Result<(), StandingProgramRuntimeError> {
    validate_filtered_avg_checkpoint_rows(state, aggregates, |aggregate| {
        if filtered_single_avg_input_is_decimal(
            aggregate,
            plan.sum_value_column_id.as_str(),
            catalog,
        )? {
            Ok(None)
        } else {
            filtered_avg_input_is_integer(aggregate, plan.sum_value_column_id.as_str(), catalog)
                .map(Some)
        }
    })
}

pub(super) fn validate_join_filtered_avg_checkpoint(
    state: &DeltaBatch,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
    aggregates: &[SupportedAggregateOutput],
) -> Result<(), StandingProgramRuntimeError> {
    validate_filtered_avg_checkpoint_rows(state, aggregates, |aggregate| {
        if filtered_join_avg_input_is_decimal(aggregate, plan, catalogs)? {
            Ok(None)
        } else {
            filtered_join_avg_input_is_integer(aggregate, plan, catalogs).map(Some)
        }
    })
}

fn validate_filtered_avg_checkpoint_rows(
    state: &DeltaBatch,
    aggregates: &[SupportedAggregateOutput],
    mut expects_integer: impl FnMut(
        &SupportedAggregateOutput,
    ) -> Result<Option<bool>, StandingProgramRuntimeError>,
) -> Result<(), StandingProgramRuntimeError> {
    let rows = state.net_rows().map_err(|_| invalid_runtime_state())?;
    for row in rows {
        if row.weight != 1 {
            return Err(invalid_runtime_state());
        }
        let values = row
            .value
            .as_json()
            .as_object()
            .ok_or_else(invalid_runtime_state)?;
        for aggregate in aggregates
            .iter()
            .filter(|aggregate| aggregate.function == LogicalPlanAggregateFunctionV1::Avg)
        {
            let Some(expects_integer) = expects_integer(aggregate)? else {
                continue;
            };
            let value = values
                .get(aggregate.output_column_id.as_str())
                .ok_or_else(invalid_runtime_state)?;
            if expects_integer {
                validate_filtered_integer_avg_state(value)?;
            } else {
                validate_filtered_float_avg_state(value)?;
            }
        }
    }
    Ok(())
}

fn validate_filtered_integer_avg_state(value: &Value) -> Result<(), StandingProgramRuntimeError> {
    let object = value.as_object().ok_or_else(invalid_runtime_state)?;
    if object.get("kind").and_then(Value::as_str) != Some(FILTERED_INTEGER_AVG_STATE_KIND) {
        return Err(invalid_runtime_state());
    }
    let sum = parse_canonical_i128_json(object.get("sum").ok_or_else(invalid_runtime_state)?)?;
    let count = parse_canonical_i128_json(object.get("count").ok_or_else(invalid_runtime_state)?)?;
    if count < 0 || (count == 0 && sum != 0) {
        return Err(invalid_runtime_state());
    }
    Ok(())
}

fn validate_filtered_float_avg_state(value: &Value) -> Result<(), StandingProgramRuntimeError> {
    let object = value.as_object().ok_or_else(invalid_runtime_state)?;
    let sum = object
        .get("sum")
        .and_then(Value::as_f64)
        .filter(|sum| sum.is_finite())
        .ok_or_else(invalid_runtime_state)?;
    let count = object
        .get("count")
        .and_then(Value::as_i64)
        .ok_or_else(invalid_runtime_state)?;
    if object.get("kind").is_some() || count < 0 || (count == 0 && sum != 0.0) {
        return Err(invalid_runtime_state());
    }
    Ok(())
}

fn aggregate_input_value(
    aggregate: &SupportedAggregateOutput,
    value_column_id: &str,
    record: &DeltaRecord,
    catalog: &VelorixRelationCatalogV1,
) -> Result<Value, StandingProgramRuntimeError> {
    let Some(expression) = &aggregate.input_expression else {
        return Ok(aggregate_input_record_value(aggregate, value_column_id, record).clone());
    };
    let mut input = Map::new();
    input.insert(
        value_column_id.to_string(),
        input_record_column_value(record, value_column_id).clone(),
    );
    Ok(Value::Number(JsonNumber::from(evaluate_projection_expr(
        expression, &input, catalog,
    )?)))
}

fn aggregate_input_f64_value(
    aggregate: &SupportedAggregateOutput,
    value_column_id: &str,
    record: &DeltaRecord,
    catalog: &VelorixRelationCatalogV1,
) -> Result<f64, StandingProgramRuntimeError> {
    let Some(expression) = &aggregate.input_expression else {
        return aggregate_sum_as_f64(aggregate_input_record_value(
            aggregate,
            value_column_id,
            record,
        ));
    };
    let mut input = Map::new();
    input.insert(
        value_column_id.to_string(),
        input_record_column_value(record, value_column_id).clone(),
    );
    Ok(evaluate_projection_expr(expression, &input, catalog)? as f64)
}

fn json_i64_value(value: &Value) -> Result<i64, StandingProgramRuntimeError> {
    value.as_i64().ok_or_else(invalid_runtime_state)
}

fn filter_project_predicate_matches_record(
    predicate: &RowPredicate,
    catalog: &VelorixRelationCatalogV1,
    _plan: &SupportedFilterProjectPlan,
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    let column = catalog_column(catalog, &predicate.column_id)?;
    let actual = if column.column_id == catalog_primary_key_column(catalog)?.column_id {
        record.key.as_json()
    } else {
        record
            .value
            .as_json()
            .as_object()
            .and_then(|object| object.get(column.column_id.as_str()))
            .ok_or_else(invalid_runtime_state)?
    };
    compare_catalog_scalar(column, actual, predicate.op, &predicate.literal)
}

fn filter_project_record_projection_input(
    record: &DeltaRecord,
    catalog: &VelorixRelationCatalogV1,
) -> Result<Map<String, Value>, StandingProgramRuntimeError> {
    let mut input = record
        .value
        .as_json()
        .as_object()
        .cloned()
        .ok_or_else(invalid_runtime_state)?;
    input.insert(
        catalog_primary_key_column(catalog)?.column_id.clone(),
        record.key.as_json().clone(),
    );
    Ok(input)
}

fn filter_project_input_column_ids(plan: &SupportedFilterProjectPlan) -> Vec<String> {
    let mut columns = Vec::new();
    if let Some(output_key_input_column_id) = &plan.output_key_input_column_id {
        push_filter_project_input_column(&mut columns, plan, output_key_input_column_id.clone());
    }
    for projection in &plan.value_columns {
        push_filter_project_input_column(&mut columns, plan, projection.input_column_id.clone());
        if let Some(expression) = &projection.expression {
            for column_id in projection_expr_column_ids(expression) {
                push_filter_project_input_column(&mut columns, plan, column_id);
            }
        }
    }
    if let Some(predicate_expr) = &plan.predicate_expr {
        for column_id in row_predicate_expr_column_ids(predicate_expr) {
            push_filter_project_input_column(&mut columns, plan, column_id);
        }
    }
    for typed_column in &plan.typed_value_columns {
        for column_id in typed_expr_column_ids(&typed_column.program) {
            push_filter_project_input_column(&mut columns, plan, column_id);
        }
    }
    if let Some(order_input_column_id) = plan
        .top_k
        .as_ref()
        .and_then(|top_k| top_k.order_input_column_id.clone())
    {
        push_filter_project_input_column(&mut columns, plan, order_input_column_id);
    }
    columns
}

fn push_filter_project_input_column(
    columns: &mut Vec<String>,
    plan: &SupportedFilterProjectPlan,
    column_id: String,
) {
    if column_id != plan.key_column_id && !columns.iter().any(|column| column == &column_id) {
        columns.push(column_id);
    }
}

fn projection_expr_column_ids(expr: &SupportedProjectionExpr) -> Vec<String> {
    let mut columns = Vec::new();
    collect_projection_expr_column_ids(expr, &mut columns);
    columns
}

fn row_predicate_expr_column_ids(expr: &RowPredicateExpr) -> Vec<String> {
    let mut columns = Vec::new();
    collect_row_predicate_expr_column_ids(expr, &mut columns);
    columns
}

fn collect_row_predicate_expr_column_ids(expr: &RowPredicateExpr, columns: &mut Vec<String>) {
    match expr {
        RowPredicateExpr::Atom { predicate } => {
            if !columns
                .iter()
                .any(|existing| existing == &predicate.column_id)
            {
                columns.push(predicate.column_id.clone());
            }
        }
        RowPredicateExpr::ScalarInt64Comparison { left, .. } => {
            for column_id in projection_expr_column_ids(left) {
                if !columns.iter().any(|existing| existing == &column_id) {
                    columns.push(column_id);
                }
            }
        }
        RowPredicateExpr::ScalarInt64ExpressionComparison { left, right, .. } => {
            for column_id in projection_expr_column_ids(left)
                .into_iter()
                .chain(projection_expr_column_ids(right))
            {
                if !columns.iter().any(|existing| existing == &column_id) {
                    columns.push(column_id);
                }
            }
        }
        RowPredicateExpr::And { left, right } | RowPredicateExpr::Or { left, right } => {
            collect_row_predicate_expr_column_ids(left, columns);
            collect_row_predicate_expr_column_ids(right, columns);
        }
    }
}

fn row_predicate_expr_contains_scalar_int64_comparison(expr: &RowPredicateExpr) -> bool {
    match expr {
        RowPredicateExpr::ScalarInt64Comparison { .. }
        | RowPredicateExpr::ScalarInt64ExpressionComparison { .. } => true,
        RowPredicateExpr::Atom { .. } => false,
        RowPredicateExpr::And { left, right } | RowPredicateExpr::Or { left, right } => {
            row_predicate_expr_contains_scalar_int64_comparison(left)
                || row_predicate_expr_contains_scalar_int64_comparison(right)
        }
    }
}

fn validate_row_predicate_expr_column_references<F>(
    expr: &RowPredicateExpr,
    allow_scalar_int64_comparison: bool,
    field: &'static str,
    validate_column: &mut F,
) -> Result<(), StandingProgramRuntimeError>
where
    F: FnMut(&str) -> Result<(), StandingProgramRuntimeError>,
{
    match expr {
        RowPredicateExpr::Atom { predicate } => validate_column(&predicate.column_id),
        RowPredicateExpr::ScalarInt64Comparison { left, .. } => {
            if !allow_scalar_int64_comparison {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity { field });
            }
            let column_ids = projection_expr_column_ids(left);
            let [column_id] = column_ids.as_slice() else {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity { field });
            };
            validate_column(column_id)
        }
        RowPredicateExpr::ScalarInt64ExpressionComparison { left, right, .. } => {
            if !allow_scalar_int64_comparison {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity { field });
            }
            let column_ids = projection_expr_column_ids(left)
                .into_iter()
                .chain(projection_expr_column_ids(right));
            let mut saw_column = false;
            for column_id in column_ids {
                saw_column = true;
                validate_column(&column_id)?;
            }
            if !saw_column {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity { field });
            }
            Ok(())
        }
        RowPredicateExpr::And { left, right } | RowPredicateExpr::Or { left, right } => {
            validate_row_predicate_expr_column_references(
                left,
                allow_scalar_int64_comparison,
                field,
                validate_column,
            )?;
            validate_row_predicate_expr_column_references(
                right,
                allow_scalar_int64_comparison,
                field,
                validate_column,
            )
        }
    }
}

fn validate_filter_project_predicate_expr_column_references(
    expr: &RowPredicateExpr,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedFilterProjectPlan,
    key_column: &RelationColumnV1,
) -> Result<(), StandingProgramRuntimeError> {
    match expr {
        RowPredicateExpr::Atom { predicate } => validate_filter_project_predicate_column(
            catalog,
            plan,
            key_column,
            &predicate.column_id,
        ),
        RowPredicateExpr::ScalarInt64Comparison { left, .. } => {
            let column_ids = projection_expr_column_ids(left);
            let [column_id] = column_ids.as_slice() else {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "filter_project_predicate",
                });
            };
            validate_filter_project_predicate_column(catalog, plan, key_column, column_id)
        }
        RowPredicateExpr::ScalarInt64ExpressionComparison { left, right, .. } => {
            let column_ids = projection_expr_column_ids(left)
                .into_iter()
                .chain(projection_expr_column_ids(right));
            let mut saw_column = false;
            for column_id in column_ids {
                saw_column = true;
                let column = catalog_column_by_id(catalog, &column_id)?;
                if column.column_id == catalog.relation_schema.weight_column_id
                    || column.nullable
                    || !matches!(column.physical_arrow_type, ArrowPhysicalTypeV1::Int64)
                {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "filter_project_predicate",
                    });
                }
            }
            if !saw_column {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "filter_project_predicate",
                });
            }
            Ok(())
        }
        RowPredicateExpr::And { left, right } | RowPredicateExpr::Or { left, right } => {
            validate_filter_project_predicate_expr_column_references(
                left, catalog, plan, key_column,
            )?;
            validate_filter_project_predicate_expr_column_references(
                right, catalog, plan, key_column,
            )
        }
    }
}

fn validate_filter_project_predicate_column(
    catalog: &VelorixRelationCatalogV1,
    _plan: &SupportedFilterProjectPlan,
    _key_column: &RelationColumnV1,
    column_id: &str,
) -> Result<(), StandingProgramRuntimeError> {
    let column = catalog_column_by_id(catalog, column_id)?;
    if column.column_id == catalog.relation_schema.weight_column_id {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "filter_project_predicate",
        });
    }
    Ok(())
}

fn collect_projection_expr_column_ids(expr: &SupportedProjectionExpr, columns: &mut Vec<String>) {
    match expr {
        SupportedProjectionExpr::Typed { program, .. } => {
            for column_id in typed_expr_column_ids(program) {
                if !columns.contains(&column_id) {
                    columns.push(column_id);
                }
            }
        }
        SupportedProjectionExpr::Column { column_id } => {
            if !columns.iter().any(|existing| existing == column_id) {
                columns.push(column_id.clone());
            }
        }
        SupportedProjectionExpr::LiteralInt64 { .. } => {}
        SupportedProjectionExpr::BinaryInt64 { left, right, .. } => {
            collect_projection_expr_column_ids(left, columns);
            collect_projection_expr_column_ids(right, columns);
        }
        SupportedProjectionExpr::AbsInt64 { expr } => {
            collect_projection_expr_column_ids(expr, columns);
        }
        SupportedProjectionExpr::GreatestInt64 { exprs }
        | SupportedProjectionExpr::LeastInt64 { exprs } => {
            for expr in exprs {
                collect_projection_expr_column_ids(expr, columns);
            }
        }
        SupportedProjectionExpr::CoalesceInt64 { column_id, .. } => {
            if !columns.iter().any(|existing| existing == column_id) {
                columns.push(column_id.clone());
            }
        }
        SupportedProjectionExpr::CaseInt64 {
            predicate,
            then_expr,
            else_expr,
        } => {
            for column_id in row_predicate_expr_column_ids(predicate) {
                if !columns.iter().any(|existing| existing == &column_id) {
                    columns.push(column_id);
                }
            }
            collect_projection_expr_column_ids(then_expr, columns);
            collect_projection_expr_column_ids(else_expr, columns);
        }
    }
}

fn filter_project_predicate_expr_matches_record(
    predicate_expr: &RowPredicateExpr,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedFilterProjectPlan,
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    match predicate_expr {
        RowPredicateExpr::Atom { predicate } => {
            filter_project_predicate_matches_record(predicate, catalog, plan, record)
        }
        RowPredicateExpr::ScalarInt64Comparison {
            left,
            comparison_op,
            literal,
        } => {
            let input = filter_project_record_projection_input(record, catalog)?;
            scalar_int64_comparison_matches_input(left, *comparison_op, literal, &input, catalog)
        }
        RowPredicateExpr::ScalarInt64ExpressionComparison {
            left,
            comparison_op,
            right,
        } => {
            let input = filter_project_record_projection_input(record, catalog)?;
            scalar_int64_expression_comparison_matches_input(
                left,
                *comparison_op,
                right,
                &input,
                catalog,
            )
        }
        RowPredicateExpr::And { left, right } => Ok(filter_project_predicate_expr_matches_record(
            left, catalog, plan, record,
        )?
            && filter_project_predicate_expr_matches_record(right, catalog, plan, record)?),
        RowPredicateExpr::Or { left, right } => Ok(filter_project_predicate_expr_matches_record(
            left, catalog, plan, record,
        )?
            || filter_project_predicate_expr_matches_record(right, catalog, plan, record)?),
    }
}

fn filter_delta_batch_for_filter_project_plan(
    delta: &DeltaBatch,
    plan: &SupportedFilterProjectPlan,
    catalog: &VelorixRelationCatalogV1,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    let Some(predicate_expr) = &plan.predicate_expr else {
        return Ok(delta.clone());
    };
    let mut records = Vec::new();
    for record in delta.records() {
        if filter_project_predicate_expr_matches_record(predicate_expr, catalog, plan, record)? {
            records.push(record.clone());
        }
    }
    Ok(DeltaBatch::from_records(records))
}

fn project_filter_project_delta_batch(
    delta: &DeltaBatch,
    plan: &SupportedFilterProjectPlan,
    catalog: &VelorixRelationCatalogV1,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    let mut records = Vec::new();
    for record in delta.records() {
        let input = record
            .value
            .as_json()
            .as_object()
            .ok_or_else(invalid_runtime_state)?;
        let mut output = Map::new();
        for column in &plan.value_columns {
            let value = if let Some(expression) = &column.expression {
                Value::Number(JsonNumber::from(evaluate_projection_expr(
                    expression, input, catalog,
                )?))
            } else {
                input
                    .get(column.input_column_id.as_str())
                    .cloned()
                    .ok_or_else(invalid_runtime_state)?
            };
            output.insert(column.output_column_id.clone(), value);
        }
        let key_object = record.key.as_json();
        for column in &plan.typed_value_columns {
            let accessor = |column_id: &str| {
                let single_pk = catalog.relation_schema.primary_key_column_ids.as_slice();
                let value = input.get(column_id).cloned().or_else(|| {
                    if key_object.is_object() {
                        key_object.get(column_id).cloned()
                    } else if single_pk.len() == 1 && single_pk[0] == column_id {
                        Some(key_object.clone())
                    } else {
                        None
                    }
                });
                value.and_then(|value| {
                    let is_event_time = catalog
                        .relation_schema
                        .event_time_column_id
                        .as_ref()
                        .is_some_and(|column| column == column_id);
                    let mut scalar = typed_json_value_to_scalar(
                        value,
                        catalog_column_by_id(catalog, column_id)
                            .ok()
                            .map(|column| &column.physical_arrow_type),
                    );
                    if is_event_time {
                        if let Some(RuntimeScalarValue::Int64(ns)) = scalar {
                            scalar = Some(RuntimeScalarValue::TimestampNanosecond(ns));
                        }
                    }
                    scalar
                })
            };
            let value = evaluate_typed_expr(&column.program, &accessor)
                .map_err(|_| invalid_runtime_state())?;
            output.insert(
                column.output_column_id.clone(),
                typed_scalar_value_to_json(value)?,
            );
        }
        if let Some(order_input_column_id) = plan
            .top_k
            .as_ref()
            .and_then(|top_k| top_k.order_input_column_id.as_ref())
        {
            let value = input
                .get(order_input_column_id.as_str())
                .cloned()
                .ok_or_else(invalid_runtime_state)?;
            output.insert(filter_project_hidden_order_value_key().to_string(), value);
        }
        let output_key = if let Some(output_key_input_column_id) = &plan.output_key_input_column_id
        {
            DeltaKey::from_json(
                input
                    .get(output_key_input_column_id.as_str())
                    .cloned()
                    .ok_or_else(invalid_runtime_state)?,
            )
        } else {
            record.key.clone()
        };
        records.push(DeltaRecord::new(
            output_key,
            DeltaValue::from_json(Value::Object(output)),
            record.weight,
        ));
    }
    Ok(DeltaBatch::from_records(records))
}

fn typed_result_sql_data_type(
    program: &TypedExprProgramV1,
) -> Result<SqlDataType, StandingProgramRuntimeError> {
    let data_type = match program.root.result_type {
        RuntimeScalarTypeV1::Null => SqlDataType::Null,
        RuntimeScalarTypeV1::Boolean => SqlDataType::Bool,
        RuntimeScalarTypeV1::Int8 => SqlDataType::Int8,
        RuntimeScalarTypeV1::Int16 => SqlDataType::Int16,
        RuntimeScalarTypeV1::Int32 => SqlDataType::Int32,
        RuntimeScalarTypeV1::UInt8 => SqlDataType::UInt8,
        RuntimeScalarTypeV1::UInt16 => SqlDataType::UInt16,
        RuntimeScalarTypeV1::UInt32 => SqlDataType::UInt32,
        RuntimeScalarTypeV1::UInt64 => SqlDataType::UInt64,
        RuntimeScalarTypeV1::Float32 => SqlDataType::Float32,
        RuntimeScalarTypeV1::Int64 => SqlDataType::Int64,
        RuntimeScalarTypeV1::Float64 => SqlDataType::Float64,
        RuntimeScalarTypeV1::Decimal128 { precision, scale } => SqlDataType::Decimal {
            precision,
            scale: u8::try_from(scale.max(0)).map_err(|_| invalid_runtime_state())?,
        },
        RuntimeScalarTypeV1::Utf8 => SqlDataType::Utf8,
        RuntimeScalarTypeV1::Date32 => SqlDataType::Date,
        RuntimeScalarTypeV1::TimestampNanosecond => SqlDataType::Timestamp { timezone: None },
    };
    Ok(data_type)
}

/// Collects the input column ids referenced by a typed expression program.
fn typed_expr_column_ids(program: &TypedExprProgramV1) -> Vec<String> {
    let mut columns = Vec::new();
    collect_typed_node_column_ids(&program.root, &mut columns);
    columns
}

fn collect_typed_node_column_ids(node: &TypedExprNodeV1, columns: &mut Vec<String>) {
    match &node.kind {
        TypedExprKindV1::Column { column_id } => {
            if !columns.iter().any(|candidate| candidate == column_id) {
                columns.push(column_id.clone());
            }
        }
        TypedExprKindV1::Literal { .. } => {}
        TypedExprKindV1::Call { args, .. } => {
            for arg in args {
                collect_typed_node_column_ids(arg, columns);
            }
        }
        TypedExprKindV1::UdfCall { args, .. } => {
            for arg in args {
                collect_typed_node_column_ids(arg, columns);
            }
        }
    }
}

pub(super) const FLOAT32_POSITIVE_INFINITY_SENTINEL: &str =
    "__velorix_runtime_float32_positive_infinity_v1__";
pub(super) const FLOAT32_NEGATIVE_INFINITY_SENTINEL: &str =
    "__velorix_runtime_float32_negative_infinity_v1__";
pub(super) const FLOAT64_POSITIVE_INFINITY_SENTINEL: &str =
    "__velorix_runtime_float64_positive_infinity_v1__";
pub(super) const FLOAT64_NEGATIVE_INFINITY_SENTINEL: &str =
    "__velorix_runtime_float64_negative_infinity_v1__";

fn decode_nan32(s: &str) -> Option<f32> {
    let v = f32::from_bits(s.strip_prefix("__velorix_nan32:")?.parse().ok()?);
    v.is_nan().then_some(v)
}

fn decode_nan64(s: &str) -> Option<f64> {
    let v = f64::from_bits(s.strip_prefix("__velorix_nan64:")?.parse().ok()?);
    v.is_nan().then_some(v)
}

fn typed_json_value_to_scalar(
    value: Value,
    physical_type: Option<&ArrowPhysicalTypeV1>,
) -> Option<RuntimeScalarValue> {
    if value.is_null() {
        let data_type = match physical_type {
            Some(ArrowPhysicalTypeV1::Boolean) => RuntimeScalarTypeV1::Boolean,
            Some(ArrowPhysicalTypeV1::Int8) => RuntimeScalarTypeV1::Int8,
            Some(ArrowPhysicalTypeV1::Int16) => RuntimeScalarTypeV1::Int16,
            Some(ArrowPhysicalTypeV1::Int32) => RuntimeScalarTypeV1::Int32,
            Some(ArrowPhysicalTypeV1::UInt8) => RuntimeScalarTypeV1::UInt8,
            Some(ArrowPhysicalTypeV1::UInt16) => RuntimeScalarTypeV1::UInt16,
            Some(ArrowPhysicalTypeV1::UInt32) => RuntimeScalarTypeV1::UInt32,
            Some(ArrowPhysicalTypeV1::UInt64) => RuntimeScalarTypeV1::UInt64,
            Some(ArrowPhysicalTypeV1::Float32) => RuntimeScalarTypeV1::Float32,
            Some(ArrowPhysicalTypeV1::Float64) => RuntimeScalarTypeV1::Float64,
            Some(ArrowPhysicalTypeV1::Decimal128 { .. }) => RuntimeScalarTypeV1::Decimal128 {
                precision: 38,
                scale: 0,
            },
            Some(
                ArrowPhysicalTypeV1::Utf8
                | ArrowPhysicalTypeV1::Utf8View
                | ArrowPhysicalTypeV1::LargeUtf8,
            ) => RuntimeScalarTypeV1::Utf8,
            Some(ArrowPhysicalTypeV1::Date32) => RuntimeScalarTypeV1::Date32,
            Some(ArrowPhysicalTypeV1::TimestampNanosecond { .. }) => {
                RuntimeScalarTypeV1::TimestampNanosecond
            }
            _ => RuntimeScalarTypeV1::Int64,
        };
        return Some(RuntimeScalarValue::Null(data_type));
    }
    let scalar = match physical_type {
        Some(ArrowPhysicalTypeV1::Boolean) => value.as_bool().map(RuntimeScalarValue::Boolean),
        Some(ArrowPhysicalTypeV1::Int8) => value
            .as_i64()
            .and_then(|v| i8::try_from(v).ok())
            .map(RuntimeScalarValue::Int8),
        Some(ArrowPhysicalTypeV1::Int16) => value
            .as_i64()
            .and_then(|v| i16::try_from(v).ok())
            .map(RuntimeScalarValue::Int16),
        Some(ArrowPhysicalTypeV1::Int32) => value
            .as_i64()
            .and_then(|v| i32::try_from(v).ok())
            .map(RuntimeScalarValue::Int32),
        Some(ArrowPhysicalTypeV1::UInt8) => value
            .as_u64()
            .and_then(|v| u8::try_from(v).ok())
            .map(RuntimeScalarValue::UInt8),
        Some(ArrowPhysicalTypeV1::UInt16) => value
            .as_u64()
            .and_then(|v| u16::try_from(v).ok())
            .map(RuntimeScalarValue::UInt16),
        Some(ArrowPhysicalTypeV1::UInt32) => value
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .map(RuntimeScalarValue::UInt32),
        Some(ArrowPhysicalTypeV1::UInt64) => value.as_u64().map(RuntimeScalarValue::UInt64),
        Some(ArrowPhysicalTypeV1::Float32) => {
            match value.as_str() {
                Some(FLOAT32_POSITIVE_INFINITY_SENTINEL) => {
                    return Some(RuntimeScalarValue::Float32(f32::INFINITY));
                }
                Some(FLOAT32_NEGATIVE_INFINITY_SENTINEL) => {
                    return Some(RuntimeScalarValue::Float32(f32::NEG_INFINITY));
                }
                Some(s) => return decode_nan32(s).map(RuntimeScalarValue::Float32),
                _ => {}
            }
            value
                .as_f64()
                .filter(|v| v.is_finite() && v.abs() <= f64::from(f32::MAX))
                .map(|v| v as f32)
                .map(RuntimeScalarValue::Float32)
        }
        Some(ArrowPhysicalTypeV1::Float64) => {
            match value.as_str() {
                Some(FLOAT64_POSITIVE_INFINITY_SENTINEL) => {
                    return Some(RuntimeScalarValue::Float64(f64::INFINITY));
                }
                Some(FLOAT64_NEGATIVE_INFINITY_SENTINEL) => {
                    return Some(RuntimeScalarValue::Float64(f64::NEG_INFINITY));
                }
                Some(s) => return decode_nan64(s).map(RuntimeScalarValue::Float64),
                _ => {}
            }
            value.as_f64().map(RuntimeScalarValue::Float64)
        }
        Some(ArrowPhysicalTypeV1::Decimal128 { .. }) => value
            .as_str()
            .and_then(|text| text.parse::<i128>().ok())
            .map(|unscaled| RuntimeScalarValue::Decimal128 { unscaled, scale: 0 }),
        Some(
            ArrowPhysicalTypeV1::Utf8
            | ArrowPhysicalTypeV1::Utf8View
            | ArrowPhysicalTypeV1::LargeUtf8,
        ) => value
            .as_str()
            .map(|text| RuntimeScalarValue::Utf8(text.to_string())),
        Some(ArrowPhysicalTypeV1::Date32) => value
            .as_i64()
            .and_then(|days| i32::try_from(days).ok())
            .map(RuntimeScalarValue::Date32),
        Some(ArrowPhysicalTypeV1::TimestampNanosecond { .. }) => {
            value.as_i64().map(RuntimeScalarValue::TimestampNanosecond)
        }
        _ => value.as_i64().map(RuntimeScalarValue::Int64),
    };
    scalar
}

fn typed_scalar_value_to_json(
    value: RuntimeScalarValue,
) -> Result<Value, StandingProgramRuntimeError> {
    let json = match value {
        RuntimeScalarValue::Null(_) => Value::Null,
        RuntimeScalarValue::Boolean(value) => Value::Bool(value),
        RuntimeScalarValue::Int8(value) => Value::Number(JsonNumber::from(value)),
        RuntimeScalarValue::Int16(value) => Value::Number(JsonNumber::from(value)),
        RuntimeScalarValue::Int32(value) => Value::Number(JsonNumber::from(value)),
        RuntimeScalarValue::UInt8(value) => Value::Number(JsonNumber::from(value)),
        RuntimeScalarValue::UInt16(value) => Value::Number(JsonNumber::from(value)),
        RuntimeScalarValue::UInt32(value) => Value::Number(JsonNumber::from(value)),
        RuntimeScalarValue::UInt64(value) => Value::Number(JsonNumber::from(value)),
        RuntimeScalarValue::Float32(value) => {
            if value.is_infinite() {
                Value::String(
                    if value.is_sign_positive() {
                        FLOAT32_POSITIVE_INFINITY_SENTINEL
                    } else {
                        FLOAT32_NEGATIVE_INFINITY_SENTINEL
                    }
                    .into(),
                )
            } else if value.is_finite() {
                serde_json::to_value(f64::from(value)).map_err(|_| invalid_runtime_state())?
            } else {
                Value::String(format!("__velorix_nan32:{}", value.to_bits()))
            }
        }
        RuntimeScalarValue::Int64(value) => Value::Number(JsonNumber::from(value)),
        RuntimeScalarValue::Float64(value) => {
            if value.is_infinite() {
                Value::String(
                    if value.is_sign_positive() {
                        FLOAT64_POSITIVE_INFINITY_SENTINEL
                    } else {
                        FLOAT64_NEGATIVE_INFINITY_SENTINEL
                    }
                    .into(),
                )
            } else if value.is_finite() {
                serde_json::to_value(value).map_err(|_| invalid_runtime_state())?
            } else {
                Value::String(format!("__velorix_nan64:{}", value.to_bits()))
            }
        }
        RuntimeScalarValue::Decimal128 { unscaled, .. } => Value::String(unscaled.to_string()),
        RuntimeScalarValue::Utf8(value) => Value::String(value),
        RuntimeScalarValue::Date32(value) => Value::Number(JsonNumber::from(value)),
        RuntimeScalarValue::TimestampNanosecond(value) => Value::Number(JsonNumber::from(value)),
    };
    Ok(json)
}

#[cfg(test)]
mod typed_numeric_projection_tests {
    use super::*;

    #[test]
    fn transient_numeric_scalars_preserve_width_nulls_and_bounds() {
        let cases = [
            (ArrowPhysicalTypeV1::Int8, RuntimeScalarValue::Int8(i8::MIN)),
            (
                ArrowPhysicalTypeV1::Int16,
                RuntimeScalarValue::Int16(i16::MAX),
            ),
            (
                ArrowPhysicalTypeV1::Int32,
                RuntimeScalarValue::Int32(i32::MIN),
            ),
            (
                ArrowPhysicalTypeV1::UInt8,
                RuntimeScalarValue::UInt8(u8::MAX),
            ),
            (
                ArrowPhysicalTypeV1::UInt16,
                RuntimeScalarValue::UInt16(u16::MAX),
            ),
            (
                ArrowPhysicalTypeV1::UInt32,
                RuntimeScalarValue::UInt32(u32::MAX),
            ),
            (
                ArrowPhysicalTypeV1::UInt64,
                RuntimeScalarValue::UInt64(u64::MAX),
            ),
            (
                ArrowPhysicalTypeV1::Float32,
                RuntimeScalarValue::Float32(f32::MAX),
            ),
            (
                ArrowPhysicalTypeV1::Float32,
                RuntimeScalarValue::Float32(-f32::MAX),
            ),
        ];
        for (physical, scalar) in cases {
            let ty = scalar.data_type();
            let json = typed_scalar_value_to_json(scalar.clone()).unwrap();
            assert_eq!(
                typed_json_value_to_scalar(json, Some(&physical)),
                Some(scalar)
            );
            assert_eq!(
                typed_json_value_to_scalar(Value::Null, Some(&physical)),
                Some(RuntimeScalarValue::Null(ty))
            );
        }
        assert!(
            typed_json_value_to_scalar(Value::from(128), Some(&ArrowPhysicalTypeV1::Int8))
                .is_none()
        );
        assert!(
            typed_json_value_to_scalar(Value::from(-1), Some(&ArrowPhysicalTypeV1::UInt64))
                .is_none()
        );
        assert!(typed_json_value_to_scalar(
            serde_json::json!(1e100),
            Some(&ArrowPhysicalTypeV1::Float32)
        )
        .is_none());
    }

    #[test]
    fn float_identity_sentinels_preserve_type_sign_and_underflow() {
        let cases = [
            (
                ArrowPhysicalTypeV1::Float32,
                RuntimeScalarValue::Float32(f32::INFINITY),
                FLOAT32_POSITIVE_INFINITY_SENTINEL,
            ),
            (
                ArrowPhysicalTypeV1::Float32,
                RuntimeScalarValue::Float32(f32::NEG_INFINITY),
                FLOAT32_NEGATIVE_INFINITY_SENTINEL,
            ),
            (
                ArrowPhysicalTypeV1::Float64,
                RuntimeScalarValue::Float64(f64::INFINITY),
                FLOAT64_POSITIVE_INFINITY_SENTINEL,
            ),
            (
                ArrowPhysicalTypeV1::Float64,
                RuntimeScalarValue::Float64(f64::NEG_INFINITY),
                FLOAT64_NEGATIVE_INFINITY_SENTINEL,
            ),
        ];
        for (physical, scalar, sentinel) in cases {
            let json = typed_scalar_value_to_json(scalar.clone()).unwrap();
            assert_eq!(json, Value::String(sentinel.into()));
            assert_eq!(
                typed_json_value_to_scalar(json, Some(&physical)),
                Some(scalar)
            );
        }
        assert_ne!(
            FLOAT32_POSITIVE_INFINITY_SENTINEL,
            FLOAT64_POSITIVE_INFINITY_SENTINEL
        );
        assert!(typed_json_value_to_scalar(
            Value::String(FLOAT32_POSITIVE_INFINITY_SENTINEL.into()),
            Some(&ArrowPhysicalTypeV1::Float64)
        )
        .is_none());
        assert!(typed_json_value_to_scalar(
            Value::String(FLOAT64_POSITIVE_INFINITY_SENTINEL.into()),
            Some(&ArrowPhysicalTypeV1::Float32)
        )
        .is_none());
        assert_eq!(
            typed_json_value_to_scalar(
                serde_json::json!(1e-100),
                Some(&ArrowPhysicalTypeV1::Float32)
            ),
            Some(RuntimeScalarValue::Float32(0.0))
        );
        for (physical, scalar) in [
            (
                ArrowPhysicalTypeV1::Float32,
                RuntimeScalarValue::Float32(-0.0),
            ),
            (
                ArrowPhysicalTypeV1::Float64,
                RuntimeScalarValue::Float64(-0.0),
            ),
            (
                ArrowPhysicalTypeV1::Float64,
                RuntimeScalarValue::Float64(f64::from_bits(0xfff8000000000001)),
            ),
            (
                ArrowPhysicalTypeV1::Float32,
                RuntimeScalarValue::Float32(f32::NAN),
            ),
        ] {
            let encoded = typed_scalar_value_to_json(scalar.clone()).unwrap();
            let decoded = typed_json_value_to_scalar(encoded, Some(&physical)).unwrap();
            match (scalar, decoded) {
                (RuntimeScalarValue::Float32(expected), RuntimeScalarValue::Float32(actual)) => {
                    assert_eq!(expected.to_bits(), actual.to_bits());
                }
                (RuntimeScalarValue::Float64(expected), RuntimeScalarValue::Float64(actual)) => {
                    assert_eq!(expected.to_bits(), actual.to_bits());
                }
                values => panic!("float identity type changed: {values:?}"),
            }
        }
        assert!(decode_nan32("__velorix_nan32:0").is_none());
        assert!(decode_nan64("__velorix_nan64:0").is_none());
    }

    #[test]
    fn source_free_overflow_float_constants_round_trip_through_typed_identity() {
        for (sql, expected) in [
            ("SELECT -1.79e309 AS value", f64::NEG_INFINITY),
            ("SELECT 1.79e309 AS value", f64::INFINITY),
            ("SELECT -1e-400 AS value", -0.0_f64),
        ] {
            let plan = velorix_core::view_plan::validate_supported_constant_sql(sql).unwrap();
            let program = &plan.rows[0][0];
            let scalar = evaluate_typed_expr(program, &|_| None).unwrap();
            assert_eq!(scalar, RuntimeScalarValue::Float64(expected), "{sql}");
            let identity_value = typed_scalar_value_to_json(scalar.clone()).unwrap();
            assert_eq!(
                typed_json_value_to_scalar(identity_value, Some(&ArrowPhysicalTypeV1::Float64)),
                Some(scalar),
                "{sql}"
            );
        }
    }
}

fn analytic_row_number_input_column_ids(plan: &SupportedAnalyticRowNumberPlan) -> Vec<String> {
    let mut columns = Vec::new();
    push_analytic_row_number_input_column(&mut columns, plan, plan.partition_column_id.clone());
    push_analytic_row_number_input_column(&mut columns, plan, plan.order_column_id.clone());
    for column in &plan.projection {
        push_analytic_row_number_input_column(&mut columns, plan, column.input_column_id.clone());
    }
    if let Some(predicate_expr) = &plan.predicate_expr {
        for column_id in row_predicate_expr_column_ids(predicate_expr) {
            push_analytic_row_number_input_column(&mut columns, plan, column_id);
        }
    }
    if columns.is_empty() {
        columns.push(plan.key_column_id.clone());
    }
    columns
}

fn push_analytic_row_number_input_column(
    columns: &mut Vec<String>,
    plan: &SupportedAnalyticRowNumberPlan,
    column_id: String,
) {
    if column_id != plan.key_column_id && !columns.iter().any(|column| column == &column_id) {
        columns.push(column_id);
    }
}

fn filter_delta_batch_for_analytic_row_number_plan(
    delta: &DeltaBatch,
    plan: &SupportedAnalyticRowNumberPlan,
    catalog: &VelorixRelationCatalogV1,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    let Some(predicate_expr) = &plan.predicate_expr else {
        return Ok(delta.clone());
    };
    let mut records = Vec::new();
    for record in delta.records() {
        if analytic_row_number_predicate_expr_matches_record(predicate_expr, catalog, record)? {
            records.push(record.clone());
        }
    }
    Ok(DeltaBatch::from_records(records))
}

fn analytic_row_number_predicate_expr_matches_record(
    predicate_expr: &RowPredicateExpr,
    catalog: &VelorixRelationCatalogV1,
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    match predicate_expr {
        RowPredicateExpr::Atom { predicate } => {
            let input = analytic_row_number_record_input(record, catalog)?;
            let actual = input
                .get(predicate.column_id.as_str())
                .ok_or_else(invalid_runtime_state)?;
            let column = catalog_column(catalog, &predicate.column_id)?;
            compare_catalog_scalar(column, actual, predicate.op, &predicate.literal)
        }
        RowPredicateExpr::ScalarInt64Comparison {
            left,
            comparison_op,
            literal,
        } => {
            let input = analytic_row_number_record_input(record, catalog)?;
            scalar_int64_comparison_matches_input(left, *comparison_op, literal, &input, catalog)
        }
        RowPredicateExpr::ScalarInt64ExpressionComparison {
            left,
            comparison_op,
            right,
        } => {
            let input = analytic_row_number_record_input(record, catalog)?;
            scalar_int64_expression_comparison_matches_input(
                left,
                *comparison_op,
                right,
                &input,
                catalog,
            )
        }
        RowPredicateExpr::And { left, right } => Ok(
            analytic_row_number_predicate_expr_matches_record(left, catalog, record)?
                && analytic_row_number_predicate_expr_matches_record(right, catalog, record)?,
        ),
        RowPredicateExpr::Or { left, right } => Ok(
            analytic_row_number_predicate_expr_matches_record(left, catalog, record)?
                || analytic_row_number_predicate_expr_matches_record(right, catalog, record)?,
        ),
    }
}

fn analytic_row_number_record_input(
    record: &DeltaRecord,
    catalog: &VelorixRelationCatalogV1,
) -> Result<Map<String, Value>, StandingProgramRuntimeError> {
    let mut input = record
        .value
        .as_json()
        .as_object()
        .cloned()
        .ok_or_else(invalid_runtime_state)?;
    input.insert(
        catalog_primary_key_column(catalog)?.column_id.clone(),
        record.key.as_json().clone(),
    );
    Ok(input)
}

fn evaluate_projection_expr(
    expr: &SupportedProjectionExpr,
    input: &Map<String, Value>,
    catalog: &VelorixRelationCatalogV1,
) -> Result<i64, StandingProgramRuntimeError> {
    match expr {
        SupportedProjectionExpr::Typed { program, .. } => {
            let _ = (program, input, catalog);
            Err(invalid_runtime_state())
        }
        SupportedProjectionExpr::Column { column_id } => input
            .get(column_id.as_str())
            .and_then(Value::as_i64)
            .ok_or_else(invalid_runtime_state),
        SupportedProjectionExpr::LiteralInt64 { value } => Ok(*value),
        SupportedProjectionExpr::BinaryInt64 { op, left, right } => {
            let left = evaluate_projection_expr(left, input, catalog)?;
            let right = evaluate_projection_expr(right, input, catalog)?;
            match op {
                SupportedProjectionBinaryOp::Add => {
                    left.checked_add(right).ok_or_else(invalid_runtime_state)
                }
                SupportedProjectionBinaryOp::Subtract => {
                    left.checked_sub(right).ok_or_else(invalid_runtime_state)
                }
                SupportedProjectionBinaryOp::Multiply => {
                    left.checked_mul(right).ok_or_else(invalid_runtime_state)
                }
                SupportedProjectionBinaryOp::Divide => {
                    left.checked_div(right).ok_or_else(invalid_runtime_state)
                }
                SupportedProjectionBinaryOp::Modulo => {
                    left.checked_rem(right).ok_or_else(invalid_runtime_state)
                }
            }
        }
        SupportedProjectionExpr::AbsInt64 { expr } => {
            evaluate_projection_expr(expr, input, catalog)?
                .checked_abs()
                .ok_or_else(invalid_runtime_state)
        }
        SupportedProjectionExpr::GreatestInt64 { exprs } => exprs
            .iter()
            .map(|expr| evaluate_projection_expr(expr, input, catalog))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .max()
            .ok_or_else(invalid_runtime_state),
        SupportedProjectionExpr::LeastInt64 { exprs } => exprs
            .iter()
            .map(|expr| evaluate_projection_expr(expr, input, catalog))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .min()
            .ok_or_else(invalid_runtime_state),
        SupportedProjectionExpr::CoalesceInt64 {
            column_id,
            fallback,
        } => match input.get(column_id.as_str()) {
            Some(Value::Null) | None => Ok(*fallback),
            Some(value) => value.as_i64().ok_or_else(invalid_runtime_state),
        },
        SupportedProjectionExpr::CaseInt64 {
            predicate,
            then_expr,
            else_expr,
        } => {
            if projection_predicate_expr_matches_input(predicate, input, catalog)? {
                evaluate_projection_expr(then_expr, input, catalog)
            } else {
                evaluate_projection_expr(else_expr, input, catalog)
            }
        }
    }
}

fn scalar_int64_comparison_matches_input(
    left: &SupportedProjectionExpr,
    comparison_op: PredicateOp,
    literal: &Value,
    input: &Map<String, Value>,
    catalog: &VelorixRelationCatalogV1,
) -> Result<bool, StandingProgramRuntimeError> {
    let column_ids = projection_expr_column_ids(left);
    let [column_id] = column_ids.as_slice() else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "scalar_int64_predicate_expression",
        });
    };
    let column = catalog_column_by_id(catalog, column_id)?;
    let actual = Value::Number(JsonNumber::from(evaluate_projection_expr(
        left, input, catalog,
    )?));
    compare_catalog_scalar(column, &actual, comparison_op, literal)
}

fn scalar_int64_expression_comparison_matches_input(
    left: &SupportedProjectionExpr,
    comparison_op: PredicateOp,
    right: &SupportedProjectionExpr,
    input: &Map<String, Value>,
    catalog: &VelorixRelationCatalogV1,
) -> Result<bool, StandingProgramRuntimeError> {
    let left_column_ids = projection_expr_column_ids(left);
    let right_column_ids = projection_expr_column_ids(right);
    if left_column_ids.is_empty() || right_column_ids.is_empty() {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "scalar_int64_predicate_expression",
        });
    }
    compare_ord(
        i128::from(evaluate_projection_expr(left, input, catalog)?),
        comparison_op,
        i128::from(evaluate_projection_expr(right, input, catalog)?),
    )
}

fn projection_predicate_expr_matches_input(
    predicate_expr: &RowPredicateExpr,
    input: &Map<String, Value>,
    catalog: &VelorixRelationCatalogV1,
) -> Result<bool, StandingProgramRuntimeError> {
    match predicate_expr {
        RowPredicateExpr::Atom { predicate } => {
            let column = catalog_column_by_id(catalog, &predicate.column_id)?;
            let actual = input
                .get(predicate.column_id.as_str())
                .cloned()
                .unwrap_or(Value::Null);
            compare_catalog_scalar(column, &actual, predicate.op, &predicate.literal)
        }
        RowPredicateExpr::ScalarInt64Comparison { .. }
        | RowPredicateExpr::ScalarInt64ExpressionComparison { .. } => {
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "filter_project_projection_expr.predicate",
            })
        }
        RowPredicateExpr::And { left, right } => Ok(projection_predicate_expr_matches_input(
            left, input, catalog,
        )? && projection_predicate_expr_matches_input(
            right, input, catalog,
        )?),
        RowPredicateExpr::Or { left, right } => Ok(projection_predicate_expr_matches_input(
            left, input, catalog,
        )? || projection_predicate_expr_matches_input(
            right, input, catalog,
        )?),
    }
}

fn latest_predicate_matches_record(
    predicate: &RowPredicate,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedLatestByKeyPlan,
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    let column = catalog_column(catalog, &predicate.column_id)?;
    let actual = if column.column_id == catalog_primary_key_column(catalog)?.column_id {
        record.key.as_json()
    } else {
        let object = record
            .value
            .as_json()
            .as_object()
            .ok_or_else(invalid_runtime_state)?;
        if column.column_id == plan.value_column_id {
            object.get("value").ok_or_else(invalid_runtime_state)?
        } else if column.column_id == plan.ordering_column_id {
            object.get("ordering").ok_or_else(invalid_runtime_state)?
        } else {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "latest_by_key_plan.predicate.column",
            });
        }
    };
    compare_catalog_scalar(column, actual, predicate.op, &predicate.literal)
}

fn latest_predicate_expr_matches_record(
    predicate_expr: &RowPredicateExpr,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedLatestByKeyPlan,
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    match predicate_expr {
        RowPredicateExpr::Atom { predicate } => {
            latest_predicate_matches_record(predicate, catalog, plan, record)
        }
        RowPredicateExpr::ScalarInt64Comparison { .. }
        | RowPredicateExpr::ScalarInt64ExpressionComparison { .. } => {
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "latest_by_key_plan.predicate",
            })
        }
        RowPredicateExpr::And { left, right } => Ok(latest_predicate_expr_matches_record(
            left, catalog, plan, record,
        )? && latest_predicate_expr_matches_record(
            right, catalog, plan, record,
        )?),
        RowPredicateExpr::Or { left, right } => Ok(latest_predicate_expr_matches_record(
            left, catalog, plan, record,
        )? || latest_predicate_expr_matches_record(
            right, catalog, plan, record,
        )?),
    }
}

fn filter_delta_batch_for_latest_plan(
    delta: &DeltaBatch,
    plan: &SupportedLatestByKeyPlan,
    catalog: &VelorixRelationCatalogV1,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    let Some(predicate_expr) = &plan.predicate_expr else {
        return Ok(delta.clone());
    };
    let mut records = Vec::new();
    for record in delta.records() {
        if latest_predicate_expr_matches_record(predicate_expr, catalog, plan, record)? {
            records.push(record.clone());
        }
    }
    Ok(DeltaBatch::from_records(records))
}

fn tumbling_predicate_matches_row(
    predicate_expr: &Option<RowPredicateExpr>,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedTumblingWindowPlan,
    group_key: &Value,
    amount: Option<i64>,
    event_time_ns: i64,
) -> Result<bool, StandingProgramRuntimeError> {
    let Some(predicate_expr) = predicate_expr else {
        return Ok(true);
    };
    tumbling_predicate_expr_matches_row(
        predicate_expr,
        catalog,
        plan,
        group_key,
        amount,
        event_time_ns,
    )
}

fn tumbling_predicate_expr_matches_row(
    predicate_expr: &RowPredicateExpr,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedTumblingWindowPlan,
    group_key: &Value,
    amount: Option<i64>,
    event_time_ns: i64,
) -> Result<bool, StandingProgramRuntimeError> {
    match predicate_expr {
        RowPredicateExpr::Atom { predicate } => tumbling_predicate_atom_matches_row(
            predicate,
            catalog,
            plan,
            group_key,
            amount,
            event_time_ns,
        ),
        RowPredicateExpr::ScalarInt64Comparison { .. }
        | RowPredicateExpr::ScalarInt64ExpressionComparison { .. } => {
            Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "tumbling_window_plan.predicate",
            })
        }
        RowPredicateExpr::And { left, right } => Ok(tumbling_predicate_expr_matches_row(
            left,
            catalog,
            plan,
            group_key,
            amount,
            event_time_ns,
        )? && tumbling_predicate_expr_matches_row(
            right,
            catalog,
            plan,
            group_key,
            amount,
            event_time_ns,
        )?),
        RowPredicateExpr::Or { left, right } => Ok(tumbling_predicate_expr_matches_row(
            left,
            catalog,
            plan,
            group_key,
            amount,
            event_time_ns,
        )? || tumbling_predicate_expr_matches_row(
            right,
            catalog,
            plan,
            group_key,
            amount,
            event_time_ns,
        )?),
    }
}

fn tumbling_predicate_atom_matches_row(
    predicate: &RowPredicate,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedTumblingWindowPlan,
    group_key: &Value,
    amount: Option<i64>,
    event_time_ns: i64,
) -> Result<bool, StandingProgramRuntimeError> {
    let column = catalog_column(catalog, &predicate.column_id)?;
    let actual = if column.column_id == plan.group_key_column_id {
        group_key.clone()
    } else if column.column_id == plan.sum_value_column_id {
        amount
            .map(JsonNumber::from)
            .map(Value::Number)
            .unwrap_or(Value::Null)
    } else if column.column_id == plan.event_time_column_id {
        Value::Number(JsonNumber::from(event_time_ns))
    } else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "tumbling_window_plan.predicate.column",
        });
    };
    compare_catalog_scalar(column, &actual, predicate.op, &predicate.literal)
}

fn join_predicate_matches_record(
    predicate: &JoinRowPredicate,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedJoinViewPlan,
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    let column = catalog_column(catalog, &predicate.predicate.column_id)?;
    let actual = if predicate.relation_id == plan.left_input_relation_id
        && column.column_id == plan.sum_value_column_id
    {
        record.value.as_json()
    } else if column.column_id == catalog_primary_key_column(catalog)?.column_id {
        record.key.as_json()
    } else if predicate.relation_id == plan.right_input_relation_id {
        join_right_predicate_value(plan, &column.column_id, record)?
    } else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.predicate.column",
        });
    };
    compare_catalog_scalar(
        column,
        actual,
        predicate.predicate.op,
        &predicate.predicate.literal,
    )
}

fn join_scalar_int64_predicate_expr_matches_record(
    relation_id: &str,
    left: &SupportedProjectionExpr,
    comparison_op: PredicateOp,
    literal: &Value,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedJoinViewPlan,
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    if relation_id != catalog.relation_schema.relation_id {
        return Ok(true);
    }
    let column_ids = projection_expr_column_ids(left);
    let [column_id] = column_ids.as_slice() else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.predicate",
        });
    };
    let actual = join_scalar_int64_record_value(relation_id, column_id, catalog, plan, record)?;
    let mut input = Map::new();
    input.insert(column_id.clone(), actual.clone());
    scalar_int64_comparison_matches_input(left, comparison_op, literal, &input, catalog)
}

fn join_scalar_int64_record_value<'a>(
    relation_id: &str,
    column_id: &str,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedJoinViewPlan,
    record: &'a DeltaRecord,
) -> Result<&'a Value, StandingProgramRuntimeError> {
    if relation_id == plan.left_input_relation_id && column_id == plan.sum_value_column_id {
        return Ok(record.value.as_json());
    }
    if column_id == catalog_primary_key_column(catalog)?.column_id {
        return Ok(record.key.as_json());
    }
    if relation_id == plan.right_input_relation_id {
        return join_right_predicate_value(plan, column_id, record);
    }
    Err(StandingProgramRuntimeError::InvalidProgramIdentity {
        field: "generic_join_view_plan.predicate.column",
    })
}

fn join_right_predicate_value<'a>(
    plan: &SupportedJoinViewPlan,
    column_id: &str,
    record: &'a DeltaRecord,
) -> Result<&'a Value, StandingProgramRuntimeError> {
    let right_value_column_ids = supported_join_view_plan_right_value_column_ids(plan);
    if right_value_column_ids.len() == 1 && right_value_column_ids[0] == column_id {
        if let Some(value) = record
            .value
            .as_json()
            .as_object()
            .and_then(|value| value.get(column_id))
        {
            return Ok(value);
        }
        return Ok(record.value.as_json());
    }
    record
        .value
        .as_json()
        .as_object()
        .and_then(|value| value.get(column_id))
        .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.predicate.column",
        })
}

fn prefilter_delta_batch_for_join_plan(
    delta: &DeltaBatch,
    plan: &SupportedJoinViewPlan,
    catalog: &VelorixRelationCatalogV1,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if plan.join_kind == SupportedJoinKind::Full
        || (plan.join_kind == SupportedJoinKind::Left
            && catalog.relation_schema.relation_id == plan.right_input_relation_id)
    {
        return Ok(delta.clone());
    }
    if let Some(predicate_expr) = &plan.predicate_expr {
        if predicate_expr.contains_or() {
            return Ok(delta.clone());
        }
        let mut records = Vec::new();
        for record in delta.records() {
            if join_predicate_expr_matches_record(predicate_expr, catalog, plan, record)? {
                records.push(record.clone());
            }
        }
        return Ok(DeltaBatch::from_records(records));
    }
    let predicates: Vec<_> = supported_join_view_plan_predicates(plan)
        .into_iter()
        .filter(|predicate| predicate.relation_id == catalog.relation_schema.relation_id)
        .collect();
    if predicates.is_empty() {
        return Ok(delta.clone());
    };
    let mut records = Vec::new();
    for record in delta.records() {
        let mut matches = true;
        for predicate in &predicates {
            if !join_predicate_matches_record(predicate, catalog, plan, record)? {
                matches = false;
                break;
            }
        }
        if matches {
            records.push(record.clone());
        }
    }
    Ok(DeltaBatch::from_records(records))
}

fn filter_joined_delta_batch_for_join_plan(
    delta: &DeltaBatch,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    filter_joined_delta_batch_for_join_plan_cow(delta, plan, catalogs)
        .map(std::borrow::Cow::into_owned)
}

fn filter_joined_delta_batch_for_join_plan_cow<'a>(
    delta: &'a DeltaBatch,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<std::borrow::Cow<'a, DeltaBatch>, StandingProgramRuntimeError> {
    let Some(predicate_expr) = &plan.predicate_expr else {
        return Ok(std::borrow::Cow::Borrowed(delta));
    };
    let mut records = Vec::new();
    for record in delta.records() {
        if join_predicate_expr_matches_joined_record(predicate_expr, plan, catalogs, record)? {
            records.push(record.clone());
        }
    }
    Ok(std::borrow::Cow::Owned(DeltaBatch::from_records(records)))
}

fn project_joined_delta_batch_to_left_values(
    delta: &DeltaBatch,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    delta
        .records()
        .iter()
        .map(|record| {
            Ok(DeltaRecord::new(
                record.key.clone(),
                DeltaValue::from_json(joined_left_value(record)?.clone()),
                record.weight,
            ))
        })
        .collect::<Result<Vec<_>, _>>()
        .map(DeltaBatch::from_records)
}

fn join_predicate_expr_matches_record(
    predicate_expr: &JoinPredicateExpr,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedJoinViewPlan,
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    match predicate_expr {
        JoinPredicateExpr::Atom { predicate } => {
            if predicate.relation_id != catalog.relation_schema.relation_id {
                Ok(true)
            } else {
                join_predicate_matches_record(predicate, catalog, plan, record)
            }
        }
        JoinPredicateExpr::ScalarInt64Comparison {
            relation_id,
            left,
            comparison_op,
            literal,
        } => join_scalar_int64_predicate_expr_matches_record(
            relation_id,
            left,
            *comparison_op,
            literal,
            catalog,
            plan,
            record,
        ),
        JoinPredicateExpr::ScalarInt64ExpressionComparison { .. } => Ok(true),
        JoinPredicateExpr::And { left, right } => Ok(join_predicate_expr_matches_record(
            left, catalog, plan, record,
        )? && join_predicate_expr_matches_record(
            right, catalog, plan, record,
        )?),
        JoinPredicateExpr::Or { left, right } => Ok(join_predicate_expr_matches_record(
            left, catalog, plan, record,
        )? || join_predicate_expr_matches_record(
            right, catalog, plan, record,
        )?),
    }
}

fn join_predicate_expr_matches_joined_record(
    predicate_expr: &JoinPredicateExpr,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    match predicate_expr {
        JoinPredicateExpr::Atom { predicate } => {
            join_predicate_matches_joined_record(predicate, plan, catalogs, record)
        }
        JoinPredicateExpr::ScalarInt64Comparison {
            relation_id,
            left,
            comparison_op,
            literal,
        } => join_scalar_int64_predicate_expr_matches_joined_record(
            relation_id,
            left,
            *comparison_op,
            literal,
            plan,
            catalogs,
            record,
        ),
        JoinPredicateExpr::ScalarInt64ExpressionComparison {
            left_relation_id,
            left,
            comparison_op,
            right_relation_id,
            right,
        } => join_scalar_int64_expression_comparison_matches_joined_record(
            left_relation_id,
            left,
            *comparison_op,
            right_relation_id,
            right,
            plan,
            catalogs,
            record,
        ),
        JoinPredicateExpr::And { left, right } => Ok(join_predicate_expr_matches_joined_record(
            left, plan, catalogs, record,
        )?
            && join_predicate_expr_matches_joined_record(right, plan, catalogs, record)?),
        JoinPredicateExpr::Or { left, right } => Ok(join_predicate_expr_matches_joined_record(
            left, plan, catalogs, record,
        )?
            || join_predicate_expr_matches_joined_record(right, plan, catalogs, record)?),
    }
}

fn join_predicate_matches_joined_record(
    predicate: &JoinRowPredicate,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    let catalog = join_catalog_for_relation(catalogs, &predicate.relation_id)?;
    let column = catalog_column(catalog, &predicate.predicate.column_id)?;
    let actual = if predicate.relation_id == plan.left_input_relation_id
        && column.column_id == plan.sum_value_column_id
    {
        joined_left_value(record)?
    } else if column.column_id == catalog_primary_key_column(catalog)?.column_id {
        record.key.as_json()
    } else if predicate.relation_id == plan.right_input_relation_id {
        joined_right_predicate_value(plan, &column.column_id, record)?
    } else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.predicate.column",
        });
    };
    compare_catalog_scalar(
        column,
        actual,
        predicate.predicate.op,
        &predicate.predicate.literal,
    )
}

fn join_scalar_int64_predicate_expr_matches_joined_record(
    relation_id: &str,
    left: &SupportedProjectionExpr,
    comparison_op: PredicateOp,
    literal: &Value,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    let catalog = join_catalog_for_relation(catalogs, relation_id)?;
    let column_ids = projection_expr_column_ids(left);
    let [column_id] = column_ids.as_slice() else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.predicate",
        });
    };
    let actual =
        join_scalar_int64_joined_record_value(relation_id, column_id, plan, catalog, record)?;
    let mut input = Map::new();
    input.insert(column_id.clone(), actual.clone());
    scalar_int64_comparison_matches_input(left, comparison_op, literal, &input, catalog)
}

#[allow(clippy::too_many_arguments)]
fn join_scalar_int64_expression_comparison_matches_joined_record(
    left_relation_id: &str,
    left: &SupportedProjectionExpr,
    comparison_op: PredicateOp,
    right_relation_id: &str,
    right: &SupportedProjectionExpr,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    let left_catalog = join_catalog_for_relation(catalogs, left_relation_id)?;
    let right_catalog = join_catalog_for_relation(catalogs, right_relation_id)?;
    let left_value = join_scalar_int64_joined_expression_value(
        left_relation_id,
        left,
        plan,
        left_catalog,
        record,
    )?;
    let right_value = join_scalar_int64_joined_expression_value(
        right_relation_id,
        right,
        plan,
        right_catalog,
        record,
    )?;
    let (Some(left_value), Some(right_value)) = (left_value, right_value) else {
        return Ok(false);
    };
    compare_ord(
        i128::from(left_value),
        comparison_op,
        i128::from(right_value),
    )
}

fn join_scalar_int64_joined_expression_value(
    relation_id: &str,
    expression: &SupportedProjectionExpr,
    plan: &SupportedJoinViewPlan,
    catalog: &VelorixRelationCatalogV1,
    record: &DeltaRecord,
) -> Result<Option<i64>, StandingProgramRuntimeError> {
    let column_ids = projection_expr_column_ids(expression);
    let [column_id] = column_ids.as_slice() else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.predicate",
        });
    };
    let actual =
        join_scalar_int64_joined_record_value(relation_id, column_id, plan, catalog, record)?;
    if actual.is_null() {
        return Ok(None);
    }
    let mut input = Map::new();
    input.insert(column_id.clone(), actual.clone());
    evaluate_projection_expr(expression, &input, catalog).map(Some)
}

fn join_scalar_int64_joined_record_value<'a>(
    relation_id: &str,
    column_id: &str,
    plan: &SupportedJoinViewPlan,
    catalog: &VelorixRelationCatalogV1,
    record: &'a DeltaRecord,
) -> Result<&'a Value, StandingProgramRuntimeError> {
    if relation_id == plan.left_input_relation_id && column_id == plan.sum_value_column_id {
        return joined_left_value(record);
    }
    if column_id == catalog_primary_key_column(catalog)?.column_id {
        return Ok(record.key.as_json());
    }
    if relation_id == plan.right_input_relation_id {
        return joined_right_predicate_value(plan, column_id, record);
    }
    Err(StandingProgramRuntimeError::InvalidProgramIdentity {
        field: "generic_join_view_plan.predicate.column",
    })
}

fn joined_left_value(record: &DeltaRecord) -> Result<&Value, StandingProgramRuntimeError> {
    record
        .value
        .as_json()
        .as_object()
        .and_then(|value| value.get(JOIN_LEFT_VALUE_FIELD))
        .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.joined_value.left",
        })
}

fn join_aggregate_input_value<'a>(
    aggregate: &SupportedAggregateOutput,
    plan: &SupportedJoinViewPlan,
    catalogs: &'a [VelorixRelationCatalogV1],
    record: &'a DeltaRecord,
) -> Result<Value, StandingProgramRuntimeError> {
    let side = aggregate
        .input_relation_side
        .unwrap_or(SupportedAggregateInputRelationSide::Left);
    if let Some(expression) = &aggregate.input_expression {
        let Some(column_id) = aggregate.input_column_id.as_deref() else {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_join_view_plan.aggregate_outputs.input_column_id",
            });
        };
        let input_value = match side {
            SupportedAggregateInputRelationSide::Left => joined_left_value(record)?,
            SupportedAggregateInputRelationSide::Right => {
                joined_right_predicate_value(plan, column_id, record)?
            }
        };
        if input_value.is_null() && projection_expr_null_propagates(expression) {
            return Ok(Value::Null);
        }
        let mut input = Map::new();
        input.insert(column_id.to_string(), input_value.clone());
        let catalog = match side {
            SupportedAggregateInputRelationSide::Left => join_left_catalog(plan, catalogs)?,
            SupportedAggregateInputRelationSide::Right => join_right_catalog(plan, catalogs)?,
        };
        if aggregate.function == LogicalPlanAggregateFunctionV1::Avg {
            if let SupportedProjectionExpr::Typed { program, .. } = expression {
                let accessor = |id: &str| {
                    let physical = catalog_column_by_id(catalog, id)
                        .ok()
                        .map(|column| &column.physical_arrow_type);
                    input
                        .get(id)
                        .cloned()
                        .and_then(|value| typed_json_value_to_scalar(value, physical))
                };
                return typed_scalar_value_to_json(
                    evaluate_typed_expr(program, &accessor).map_err(|_| invalid_runtime_state())?,
                );
            }
        }
        return Ok(Value::Number(JsonNumber::from(evaluate_projection_expr(
            expression, &input, catalog,
        )?)));
    }
    match side {
        SupportedAggregateInputRelationSide::Left => joined_left_value(record).cloned(),
        SupportedAggregateInputRelationSide::Right => {
            let Some(column_id) = aggregate.input_column_id.as_deref() else {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_join_view_plan.aggregate_outputs.input_column_id",
                });
            };
            joined_right_predicate_value(plan, column_id, record).cloned()
        }
    }
}

fn filtered_join_avg_input_is_decimal(
    aggregate: &SupportedAggregateOutput,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<bool, StandingProgramRuntimeError> {
    if let Some(expression) = &aggregate.input_expression {
        return Ok(
            matches!(expression, SupportedProjectionExpr::Typed { program, .. } if matches!(&program.root.result_type, RuntimeScalarTypeV1::Decimal128 { .. })),
        );
    }
    let id = aggregate
        .input_column_id
        .as_deref()
        .ok_or_else(invalid_runtime_state)?;
    let catalog =
        if aggregate.input_relation_side == Some(SupportedAggregateInputRelationSide::Right) {
            join_right_catalog(plan, catalogs)?
        } else {
            join_left_catalog(plan, catalogs)?
        };
    Ok(matches!(
        &catalog_column(catalog, id)?.physical_arrow_type,
        ArrowPhysicalTypeV1::Decimal128 { .. }
    ))
}

fn filtered_join_avg_input_is_integer(
    aggregate: &SupportedAggregateOutput,
    plan: &SupportedJoinViewPlan,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<bool, StandingProgramRuntimeError> {
    if let Some(expression) = &aggregate.input_expression {
        return Ok(match expression {
            SupportedProjectionExpr::Typed { program, .. } => {
                is_integer_scalar_type(&program.root.result_type)
            }
            _ => true,
        });
    }
    let column_id = aggregate
        .input_column_id
        .as_deref()
        .ok_or_else(invalid_runtime_state)?;
    let catalog =
        if aggregate.input_relation_side == Some(SupportedAggregateInputRelationSide::Right) {
            join_right_catalog(plan, catalogs)?
        } else {
            join_left_catalog(plan, catalogs)?
        };
    Ok(is_integer_arrow_type(
        &catalog_column(catalog, column_id)?.physical_arrow_type,
    ))
}

// Only strict expressions are known to return NULL for a NULL input. In
// particular, COALESCE and CASE must still run their ordinary evaluation.
fn projection_expr_null_propagates(expression: &SupportedProjectionExpr) -> bool {
    match expression {
        SupportedProjectionExpr::Column { .. } => true,
        SupportedProjectionExpr::BinaryInt64 { left, right, .. } => {
            projection_expr_null_propagates(left) || projection_expr_null_propagates(right)
        }
        SupportedProjectionExpr::AbsInt64 { expr } => projection_expr_null_propagates(expr),
        _ => false,
    }
}

fn joined_right_predicate_value<'a>(
    plan: &SupportedJoinViewPlan,
    column_id: &str,
    record: &'a DeltaRecord,
) -> Result<&'a Value, StandingProgramRuntimeError> {
    let right = record
        .value
        .as_json()
        .as_object()
        .and_then(|value| value.get(JOIN_RIGHT_VALUE_FIELD))
        .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.joined_value.right",
        })?;
    let right_value_column_ids = supported_join_view_plan_right_value_column_ids(plan);
    if right.is_null() && right_value_column_ids.iter().any(|id| id == column_id) {
        return Ok(right);
    }
    if right_value_column_ids.len() == 1 && right_value_column_ids[0] == column_id {
        if let Some(value) = right.as_object().and_then(|value| value.get(column_id)) {
            return Ok(value);
        }
        return Ok(right);
    }
    right
        .as_object()
        .and_then(|value| value.get(column_id))
        .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_join_view_plan.predicate.column",
        })
}

fn filter_output_delta_for_having(
    delta: &DeltaBatch,
    having: Option<&AggregateOutputPredicate>,
    having_expr: Option<&AggregateOutputPredicateExpr>,
    output_schema: &RelationSchema,
    aggregate_outputs: Option<&[SupportedAggregateOutput]>,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if let Some(having_expr) = having_expr {
        let mut records = Vec::new();
        for record in delta.records() {
            if aggregate_output_matches_having_expr(
                having_expr,
                output_schema,
                aggregate_outputs,
                record,
            )? {
                records.push(record.clone());
            }
        }
        return Ok(DeltaBatch::from_records(records));
    }
    let Some(having) = having else {
        return Ok(delta.clone());
    };
    let mut records = Vec::new();
    for record in delta.records() {
        if aggregate_output_matches_having(having, output_schema, aggregate_outputs, record)? {
            records.push(record.clone());
        }
    }
    Ok(DeltaBatch::from_records(records))
}

fn aggregate_output_matches_having_expr(
    having_expr: &AggregateOutputPredicateExpr,
    output_schema: &RelationSchema,
    aggregate_outputs: Option<&[SupportedAggregateOutput]>,
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    match having_expr {
        AggregateOutputPredicateExpr::Atom { predicate } => {
            aggregate_output_matches_having(predicate, output_schema, aggregate_outputs, record)
        }
        AggregateOutputPredicateExpr::And { left, right } => Ok(
            aggregate_output_matches_having_expr(left, output_schema, aggregate_outputs, record)?
                && aggregate_output_matches_having_expr(
                    right,
                    output_schema,
                    aggregate_outputs,
                    record,
                )?,
        ),
        AggregateOutputPredicateExpr::Or { left, right } => Ok(
            aggregate_output_matches_having_expr(left, output_schema, aggregate_outputs, record)?
                || aggregate_output_matches_having_expr(
                    right,
                    output_schema,
                    aggregate_outputs,
                    record,
                )?,
        ),
    }
}

fn aggregate_output_matches_having(
    having: &AggregateOutputPredicate,
    output_schema: &RelationSchema,
    aggregate_outputs: Option<&[SupportedAggregateOutput]>,
    record: &DeltaRecord,
) -> Result<bool, StandingProgramRuntimeError> {
    let column = output_schema
        .columns
        .iter()
        .find(|column| column.name == having.output_column_id)
        .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_view_plan.having.output_column_id",
        })?;
    let value = record.value.as_json();
    let value = value.as_object().ok_or_else(invalid_runtime_state)?;
    let actual = if let Some(aggregate) = aggregate_outputs.and_then(|outputs| {
        outputs
            .iter()
            .find(|output| output.output_column_id == having.output_column_id)
    }) {
        project_aggregate_value(value, aggregate)?
    } else {
        value
            .get(&having.output_column_id)
            .cloned()
            .ok_or_else(invalid_runtime_state)?
    };
    compare_output_scalar(&column.data_type, &actual, having.op, &having.literal)
}

fn compare_output_scalar(
    data_type: &SqlDataType,
    actual: &Value,
    mut op: PredicateOp,
    literal: &Value,
) -> Result<bool, StandingProgramRuntimeError> {
    if let Some(result) = compare_distinct_null_predicate(actual, literal, op) {
        return Ok(result);
    }
    op = non_null_predicate_op(op);
    if let Some(result) = compare_null_predicate(actual, op) {
        return Ok(result);
    }
    // Ordinary SQL comparisons with NULL evaluate to UNKNOWN and therefore
    // do not satisfy HAVING; avoid attempting typed numeric conversion.
    if actual.is_null() {
        return Ok(false);
    }
    match data_type {
        SqlDataType::Int8
        | SqlDataType::Int16
        | SqlDataType::Int32
        | SqlDataType::Int64
        | SqlDataType::Date
        | SqlDataType::Timestamp { .. } => Ok(compare_ord(
            actual_i128(actual)?,
            op,
            literal_i128(literal)?,
        )?),
        SqlDataType::Float32 | SqlDataType::Float64 => {
            Ok(compare_ord(actual_f64(actual)?, op, literal_f64(literal)?)?)
        }
        SqlDataType::Decimal { precision, scale } => Ok(compare_ord(
            decimal_value_i128(actual, *precision, *scale)?,
            op,
            decimal_value_i128(literal, *precision, *scale)?,
        )?),
        SqlDataType::Utf8 | SqlDataType::Char { .. } => match (actual, literal) {
            (Value::String(actual), Value::String(expected)) => {
                compare_string_predicate(actual, op, expected)
            }
            _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_view_plan.having.literal",
            }),
        },
        SqlDataType::Bool => match (actual, literal) {
            (Value::Bool(actual), Value::Bool(expected)) => Ok(match op {
                PredicateOp::Eq => actual == expected,
                PredicateOp::NotEq => actual != expected,
                _ => {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "generic_view_plan.having.op",
                    });
                }
            }),
            _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_view_plan.having.literal",
            }),
        },
        _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_view_plan.having.output_column_id",
        }),
    }
}

impl TumblingWindowState {
    fn closed_delta(
        &self,
        plan: &SupportedTumblingWindowPlan,
        output_schema: &RelationSchema,
        watermark: Option<i64>,
    ) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let Some(watermark) = watermark else {
            return Ok(DeltaBatch::default());
        };
        let mut records = Vec::new();
        for row in self.rows.values().filter(|row| {
            window_row_is_closed(row, plan, watermark) && tumbling_row_is_live(row, plan)
        }) {
            let key =
                tumbling_output_key(&row.group_key, row.window_start_ns, row.window_end_ns, plan);
            let mut value = serde_json::Map::new();
            for aggregate in &plan.aggregate_outputs {
                value.insert(
                    aggregate.output_column_id.clone(),
                    tumbling_project_aggregate_value(row, aggregate),
                );
            }
            let record = DeltaRecord::new(
                DeltaKey::from_json(key),
                DeltaValue::from_json(Value::Object(value)),
                1,
            );
            let passes_having = match plan.having_expr.as_ref() {
                Some(having_expr) => aggregate_output_matches_having_expr(
                    having_expr,
                    output_schema,
                    Some(&plan.aggregate_outputs),
                    &record,
                )?,
                None => true,
            };
            if passes_having {
                records.push(record);
            }
        }
        Ok(DeltaBatch::from_records(records))
    }
}

fn window_row_is_closed(
    row: &TumblingWindowStateRow,
    plan: &SupportedTumblingWindowPlan,
    watermark: i64,
) -> bool {
    match plan.window_kind {
        SupportedEventTimeWindowKind::Tumbling
        | SupportedEventTimeWindowKind::Hopping
        | SupportedEventTimeWindowKind::Cumulate => row.window_end_ns <= watermark,
        SupportedEventTimeWindowKind::Session => row
            .window_end_ns
            .checked_add(plan.session_gap_ns.unwrap_or_default())
            .is_some_and(|close_time| close_time <= watermark),
    }
}

fn tumbling_row_is_live(row: &TumblingWindowStateRow, _plan: &SupportedTumblingWindowPlan) -> bool {
    row.net_count > 0
}

fn tumbling_project_aggregate_value(
    row: &TumblingWindowStateRow,
    aggregate: &SupportedAggregateOutput,
) -> Value {
    match aggregate.function {
        LogicalPlanAggregateFunctionV1::ArgMax { .. }
        | LogicalPlanAggregateFunctionV1::ApproxQuantile { .. } => {
            unreachable!("aggregate is rejected by window admission and restore")
        }
        LogicalPlanAggregateFunctionV1::Sum
            if row
                .sum_counts
                .get(&aggregate.output_column_id)
                .copied()
                .unwrap_or_default()
                == 0 =>
        {
            Value::Null
        }
        LogicalPlanAggregateFunctionV1::Sum | LogicalPlanAggregateFunctionV1::Count => {
            Value::Number(JsonNumber::from(
                row.values
                    .get(&aggregate.output_column_id)
                    .copied()
                    .unwrap_or_default(),
            ))
        }
        LogicalPlanAggregateFunctionV1::CountDistinct => {
            let count = row
                .extrema_values
                .get(&aggregate.output_column_id)
                .map(BTreeMap::len)
                .unwrap_or_default();
            Value::Number(JsonNumber::from(count as i64))
        }
        LogicalPlanAggregateFunctionV1::Avg => {
            let sum = row
                .avg_sums
                .get(&aggregate.output_column_id)
                .copied()
                .unwrap_or_default();
            let count = row
                .avg_counts
                .get(&aggregate.output_column_id)
                .copied()
                .unwrap_or_default();
            if count <= 0 {
                return Value::Null;
            }
            JsonNumber::from_f64(exact_integer_avg::exact_integer_avg(
                i128::from(sum),
                i128::from(count),
            ))
            .map(Value::Number)
            .unwrap_or(Value::Null)
        }
        LogicalPlanAggregateFunctionV1::PercentileDisc { percentile }
        | LogicalPlanAggregateFunctionV1::PercentileCont { percentile } => {
            let multiset = row
                .extrema_values
                .get(&aggregate.output_column_id)
                .cloned()
                .unwrap_or_default()
                .iter()
                .map(|(value, weight)| {
                    let mut entry = serde_json::Map::new();
                    entry.insert("value".to_string(), Value::Number(JsonNumber::from(*value)));
                    entry.insert(
                        "weight".to_string(),
                        Value::Number(JsonNumber::from(*weight)),
                    );
                    Value::Object(entry)
                })
                .collect::<Vec<_>>();
            percentile_value(&multiset, percentile, aggregate.function).unwrap_or(Value::Null)
        }
        LogicalPlanAggregateFunctionV1::Min => row
            .extrema_values
            .get(&aggregate.output_column_id)
            .and_then(|values| values.first_key_value().map(|(value, _)| *value))
            .map(JsonNumber::from)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        LogicalPlanAggregateFunctionV1::Max => row
            .extrema_values
            .get(&aggregate.output_column_id)
            .and_then(|values| values.last_key_value().map(|(value, _)| *value))
            .map(JsonNumber::from)
            .map(Value::Number)
            .unwrap_or(Value::Null),
    }
}

#[cfg(test)]
mod window_exact_avg_tests {
    use super::*;

    #[test]
    fn projects_exact_integer_avg_with_single_final_rounding() {
        let mut row = TumblingWindowStateRow {
            group_key: Value::Null,
            window_start_ns: 0,
            window_end_ns: 1,
            net_count: 3,
            sum_counts: BTreeMap::new(),
            avg_sums: BTreeMap::from([("avg".into(), 9_007_199_254_740_993)]),
            avg_counts: BTreeMap::from([("avg".into(), 3)]),
            extrema_values: BTreeMap::new(),
            values: BTreeMap::new(),
        };
        let aggregate = SupportedAggregateOutput {
            function: LogicalPlanAggregateFunctionV1::Avg,
            input_column_id: None,
            input_relation_side: None,
            input_expression: None,
            output_column_id: "avg".into(),
        };
        assert_eq!(
            tumbling_project_aggregate_value(&row, &aggregate).as_f64(),
            Some(3_002_399_751_580_331.0)
        );
        row.avg_counts.insert("avg".into(), 0);
        assert_eq!(
            tumbling_project_aggregate_value(&row, &aggregate),
            Value::Null
        );
        // Checkpoint validation rejects negative counts; they are not valid AVG inputs.
        row.avg_counts.insert("avg".into(), -1);
        assert_eq!(
            tumbling_project_aggregate_value(&row, &aggregate),
            Value::Null
        );
    }
}

fn update_tumbling_extrema(
    row: &mut TumblingWindowStateRow,
    aggregate: &SupportedAggregateOutput,
    amount: i64,
    weight: i64,
) -> Result<(), StandingProgramRuntimeError> {
    let values = row
        .extrema_values
        .entry(aggregate.output_column_id.clone())
        .or_default();
    let entry = values.entry(amount).or_default();
    *entry = entry
        .checked_add(weight)
        .ok_or_else(invalid_runtime_state)?;
    if *entry < 0 {
        return Err(invalid_runtime_state());
    }
    if *entry == 0 {
        values.remove(&amount);
    }
    Ok(())
}

fn is_published_baseline_slice(input: &RelationInputBatch) -> bool {
    input.encoding.is_published_delta()
        && input.start_offset_inclusive == input.end_offset_exclusive
        && input.event_time_watermark.is_none()
}

fn apply_tumbling_input(
    state: &mut TumblingWindowState,
    undo: &mut TumblingEpochUndoLog,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedTumblingWindowPlan,
    current_event_time_frontiers: &[InputEventTimeFrontier],
    input: &RelationInputBatch,
    selected_windows: Option<&BTreeSet<String>>,
) -> Result<(), StandingProgramRuntimeError> {
    validate_window_input_origin(input, catalog)?;
    if published_input_empty_delta(input, catalog)?.is_some() {
        return Ok(());
    }
    if selected_windows.is_none()
        && !is_published_baseline_slice(input)
        && input
            .event_time_watermark
            .as_ref()
            .is_none_or(|watermark| watermark.event_time_column_id != plan.event_time_column_id)
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "tumbling_event_time_input_batch",
        });
    }
    let current_watermark = current_partition_watermark(current_event_time_frontiers, input);
    let key_column = catalog_column_by_id(catalog, &plan.group_key_column_id)?;
    let value_column = catalog_column_by_id(catalog, &plan.sum_value_column_id)?;
    let event_time_column = catalog_column_by_id(catalog, &plan.event_time_column_id)?;
    let weight_column = catalog_column_by_id(catalog, &catalog.relation_schema.weight_column_id)?;

    if input.encoding.is_published_delta()
        && plan.window_kind == SupportedEventTimeWindowKind::Session
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "published_input.session_unsupported",
        });
    }

    for batch in &input.batches {
        let key_index = batch_column_index(batch, &key_column.name)?;
        let value_index = batch_column_index(batch, &value_column.name)?;
        let event_time_index = batch_column_index(batch, &event_time_column.name)?;
        let weight_index = batch_column_index(batch, &weight_column.name)?;
        let published_rows = if input.encoding.is_published_delta() && selected_windows.is_none() {
            let columns = batch
                .columns()
                .iter()
                .enumerate()
                .filter(|(index, _)| *index != weight_index)
                .map(|(_, column)| column.clone())
                .collect::<Vec<_>>();
            let fields = columns
                .iter()
                .map(|column| SortField::new(column.data_type().clone()))
                .collect();
            let converter = RowConverter::new(fields).map_err(|_| invalid_runtime_state())?;
            Some(
                converter
                    .convert_columns(&columns)
                    .map_err(|_| invalid_runtime_state())?,
            )
        } else {
            None
        };
        for row_index in 0..batch.num_rows() {
            let event_time_ns = batch_event_time_ns(
                batch,
                event_time_index,
                &event_time_column.physical_arrow_type,
                row_index,
            )?;
            let is_late = current_watermark.is_some_and(|watermark| event_time_ns < watermark);
            // Batch watermarks follow their data; expiration uses the committed frontier.
            validate_window_correction_horizon(
                plan,
                min_event_time_watermark(current_event_time_frontiers),
                event_time_ns,
            )?;
            if is_late && input.encoding.is_source() {
                match plan.late_row_policy {
                    Some(LateRowPolicy::Reject) => {
                        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                            field: "tumbling_event_time_input_batch",
                        });
                    }
                    Some(LateRowPolicy::DropWithEvidence) => {
                        undo.touch_late_rows_dropped(state);
                        state.late_rows_dropped = state
                            .late_rows_dropped
                            .checked_add(1)
                            .ok_or_else(invalid_runtime_state)?;
                        continue;
                    }
                    Some(LateRowPolicy::AdmitWithinAllowance { allowance_ns }) => {
                        let admissible_until = current_watermark
                            .map(|watermark| watermark.saturating_sub(allowance_ns))
                            .unwrap_or(i64::MAX);
                        if event_time_ns < admissible_until {
                            undo.touch_late_rows_dropped(state);
                            state.late_rows_dropped = state
                                .late_rows_dropped
                                .checked_add(1)
                                .ok_or_else(invalid_runtime_state)?;
                            continue;
                        }
                    }
                    None | Some(LateRowPolicy::CorrectWithinHorizon { .. }) => {}
                }
            }
            let group_key = if plan.global_window {
                Value::Null
            } else {
                batch_key_value(batch, key_index, &key_column.physical_arrow_type, row_index)?
            };
            let amount = batch_nullable_int64_value(batch, value_index, row_index)?;
            let weight = batch_int64_value(batch, weight_index, row_index)?;
            if weight == 0 {
                continue;
            }
            if let Some(encoded) = &published_rows {
                let key = encoded.row(row_index).as_ref().to_vec();
                let rows = state.published_rows.as_mut().ok_or(
                    StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "published_input.row_membership_unavailable",
                    },
                )?;
                let before = rows.get(&key).copied();
                undo.published_rows.entry(key.clone()).or_insert(before);
                let count = before
                    .unwrap_or(0)
                    .checked_add(weight)
                    .ok_or_else(invalid_runtime_state)?;
                if count < 0 {
                    return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "published_input.row_membership_underflow",
                    });
                }
                if count == 0 {
                    rows.remove(&key);
                } else {
                    rows.insert(key, count);
                }
            }
            if !tumbling_predicate_matches_row(
                &plan.predicate_expr,
                catalog,
                plan,
                &group_key,
                amount,
                event_time_ns,
            )? {
                continue;
            }
            match plan.window_kind {
                SupportedEventTimeWindowKind::Tumbling
                | SupportedEventTimeWindowKind::Hopping
                | SupportedEventTimeWindowKind::Cumulate => {
                    for (window_start_ns, window_end_ns) in
                        fixed_window_assignments(plan, event_time_ns)?
                    {
                        let state_key =
                            window_state_key(&group_key, window_start_ns, window_end_ns);
                        if selected_windows.is_some_and(|keys| !keys.contains(&state_key)) {
                            continue;
                        }
                        undo.touch_row(state, &state_key);
                        let row = window_state_row_mut(
                            state,
                            group_key.clone(),
                            window_start_ns,
                            window_end_ns,
                        );
                        apply_window_row_update(
                            row,
                            catalog,
                            plan,
                            &group_key,
                            amount,
                            event_time_ns,
                            weight,
                        )?;
                    }
                }
                SupportedEventTimeWindowKind::Session => {
                    apply_session_window_update(
                        state,
                        undo,
                        catalog,
                        plan,
                        group_key,
                        event_time_ns,
                        amount,
                        weight,
                    )?;
                }
            }
        }
    }
    Ok(())
}

/// The correction horizon controls hot retention, never admission by age.
fn validate_window_correction_horizon(
    plan: &SupportedTumblingWindowPlan,
    _committed_watermark: Option<i64>,
    event_time_ns: i64,
) -> Result<(), StandingProgramRuntimeError> {
    let Some(LateRowPolicy::CorrectWithinHorizon { horizon_ns }) = plan.late_row_policy else {
        return Ok(());
    };
    if horizon_ns <= 0
        || plan.window_kind == SupportedEventTimeWindowKind::Session
        || plan.top_k.is_some()
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "window_correction_policy",
        });
    }
    fixed_window_assignments(plan, event_time_ns)?;
    Ok(())
}

fn fixed_window_assignments(
    plan: &SupportedTumblingWindowPlan,
    event_time_ns: i64,
) -> Result<Vec<(i64, i64)>, StandingProgramRuntimeError> {
    if plan.window_size_ns <= 0 {
        return Err(invalid_runtime_state());
    }
    match plan.window_kind {
        SupportedEventTimeWindowKind::Tumbling => {
            let window_start_ns = event_time_ns
                .div_euclid(plan.window_size_ns)
                .checked_mul(plan.window_size_ns)
                .ok_or_else(invalid_runtime_state)?;
            let window_end_ns = window_start_ns
                .checked_add(plan.window_size_ns)
                .ok_or_else(invalid_runtime_state)?;
            Ok(vec![(window_start_ns, window_end_ns)])
        }
        SupportedEventTimeWindowKind::Hopping => {
            let slide_ns = plan.hop_slide_ns.ok_or_else(invalid_runtime_state)?;
            if slide_ns <= 0
                || plan.window_size_ns < slide_ns
                || plan.window_size_ns % slide_ns != 0
            {
                return Err(invalid_runtime_state());
            }
            let last_start = event_time_ns
                .div_euclid(slide_ns)
                .checked_mul(slide_ns)
                .ok_or_else(invalid_runtime_state)?;
            let window_count = plan.window_size_ns / slide_ns;
            let mut windows = Vec::with_capacity(window_count as usize);
            for index in 0..window_count {
                let window_start_ns = last_start
                    .checked_sub(
                        index
                            .checked_mul(slide_ns)
                            .ok_or_else(invalid_runtime_state)?,
                    )
                    .ok_or_else(invalid_runtime_state)?;
                let window_end_ns = window_start_ns
                    .checked_add(plan.window_size_ns)
                    .ok_or_else(invalid_runtime_state)?;
                if event_time_ns >= window_start_ns && event_time_ns < window_end_ns {
                    windows.push((window_start_ns, window_end_ns));
                }
            }
            windows.sort_unstable();
            Ok(windows)
        }
        SupportedEventTimeWindowKind::Cumulate => {
            let step_ns = plan.hop_slide_ns.ok_or_else(invalid_runtime_state)?;
            if step_ns <= 0 || plan.window_size_ns < step_ns || plan.window_size_ns % step_ns != 0 {
                return Err(invalid_runtime_state());
            }
            let frame_start = event_time_ns
                .div_euclid(plan.window_size_ns)
                .checked_mul(plan.window_size_ns)
                .ok_or_else(invalid_runtime_state)?;
            let step_count = plan.window_size_ns / step_ns;
            let mut windows = Vec::with_capacity(step_count as usize);
            for k in 1..=step_count {
                let window_end_ns = frame_start
                    .checked_add(k.checked_mul(step_ns).ok_or_else(invalid_runtime_state)?)
                    .ok_or_else(invalid_runtime_state)?;
                if event_time_ns >= frame_start && event_time_ns < window_end_ns {
                    windows.push((frame_start, window_end_ns));
                }
            }
            Ok(windows)
        }
        SupportedEventTimeWindowKind::Session => Err(invalid_runtime_state()),
    }
}

fn window_state_row_mut(
    state: &mut TumblingWindowState,
    group_key: Value,
    window_start_ns: i64,
    window_end_ns: i64,
) -> &mut TumblingWindowStateRow {
    let state_key = window_state_key(&group_key, window_start_ns, window_end_ns);
    state
        .rows
        .entry(state_key)
        .or_insert_with(|| TumblingWindowStateRow {
            group_key,
            window_start_ns,
            window_end_ns,
            net_count: 0,
            sum_counts: BTreeMap::new(),
            avg_sums: BTreeMap::new(),
            avg_counts: BTreeMap::new(),
            extrema_values: BTreeMap::new(),
            values: BTreeMap::new(),
        })
}

fn window_state_key(group_key: &Value, window_start_ns: i64, window_end_ns: i64) -> String {
    canonical_json(&Value::Array(vec![
        group_key.clone(),
        Value::Number(JsonNumber::from(window_start_ns)),
        Value::Number(JsonNumber::from(window_end_ns)),
    ]))
}

fn tumbling_output_key(
    group_key: &Value,
    window_start_ns: i64,
    window_end_ns: i64,
    plan: &SupportedTumblingWindowPlan,
) -> Value {
    let mut key = if plan.global_window {
        Vec::new()
    } else {
        vec![group_key.clone()]
    };
    key.push(Value::Number(JsonNumber::from(window_start_ns)));
    if !plan.window_end_output_column_id.is_empty() {
        key.push(Value::Number(JsonNumber::from(window_end_ns)));
    }
    Value::Array(key)
}

fn tumbling_output_record_state_key(
    record: &DeltaRecord,
    plan: &SupportedTumblingWindowPlan,
) -> Result<(String, i64), StandingProgramRuntimeError> {
    let key = record
        .key
        .as_json()
        .as_array()
        .ok_or_else(invalid_checkpoint)?;
    let (group_key, rest) = if plan.global_window {
        (&Value::Null, key.as_slice())
    } else {
        key.split_first().ok_or_else(invalid_checkpoint)?
    };
    let start = rest
        .first()
        .and_then(Value::as_i64)
        .ok_or_else(invalid_checkpoint)?;
    let expected_rest_len = if plan.window_end_output_column_id.is_empty() {
        1
    } else {
        2
    };
    if rest.len() != expected_rest_len {
        return Err(invalid_checkpoint());
    }
    let end = if plan.window_end_output_column_id.is_empty() {
        if !matches!(
            plan.window_kind,
            SupportedEventTimeWindowKind::Tumbling | SupportedEventTimeWindowKind::Hopping
        ) {
            return Err(invalid_checkpoint());
        }
        start
            .checked_add(plan.window_size_ns)
            .ok_or_else(invalid_checkpoint)?
    } else {
        rest[1].as_i64().ok_or_else(invalid_checkpoint)?
    };
    Ok((window_state_key(group_key, start, end), end))
}

fn tumbling_output_row_key(
    row: &TumblingWindowStateRow,
    plan: &SupportedTumblingWindowPlan,
) -> String {
    canonical_json(&tumbling_output_key(
        &row.group_key,
        row.window_start_ns,
        row.window_end_ns,
        plan,
    ))
}

#[allow(clippy::too_many_arguments)]
fn apply_session_window_update(
    state: &mut TumblingWindowState,
    undo: &mut TumblingEpochUndoLog,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedTumblingWindowPlan,
    group_key: Value,
    event_time_ns: i64,
    amount: Option<i64>,
    weight: i64,
) -> Result<(), StandingProgramRuntimeError> {
    update_session_event_index(
        state,
        undo,
        group_key.clone(),
        event_time_ns,
        amount,
        weight,
    )?;
    rebuild_session_windows_for_group(state, undo, catalog, plan, &group_key)
}

fn update_session_event_index(
    state: &mut TumblingWindowState,
    undo: &mut TumblingEpochUndoLog,
    group_key: Value,
    event_time_ns: i64,
    amount: Option<i64>,
    weight: i64,
) -> Result<(), StandingProgramRuntimeError> {
    let key = canonical_json(&Value::Array(vec![
        group_key.clone(),
        Value::Number(JsonNumber::from(event_time_ns)),
        amount
            .map(JsonNumber::from)
            .map(Value::Number)
            .unwrap_or(Value::Null),
    ]));
    let current_weight = state
        .session_events
        .get(&key)
        .map(|event| event.weight)
        .unwrap_or_default();
    let next_weight = current_weight
        .checked_add(weight)
        .ok_or_else(invalid_runtime_state)?;
    if next_weight < 0 {
        return Err(invalid_runtime_state());
    }
    undo.touch_session_event(state, &key);
    if next_weight == 0 {
        state.session_events.remove(&key);
        return Ok(());
    }
    state.session_events.insert(
        key,
        SessionWindowEvent {
            group_key,
            event_time_ns,
            amount,
            weight: next_weight,
        },
    );
    Ok(())
}

fn rebuild_session_windows_for_group(
    state: &mut TumblingWindowState,
    undo: &mut TumblingEpochUndoLog,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedTumblingWindowPlan,
    group_key: &Value,
) -> Result<(), StandingProgramRuntimeError> {
    let gap_ns = plan.session_gap_ns.ok_or_else(invalid_runtime_state)?;
    state.rows.retain(|key, row| {
        if row.group_key == *group_key {
            undo.rows
                .entry(key.clone())
                .or_insert_with(|| Some(row.clone()));
            false
        } else {
            true
        }
    });

    let mut events = state
        .session_events
        .values()
        .filter(|event| event.group_key == *group_key && event.weight > 0)
        .cloned()
        .collect::<Vec<_>>();
    events.sort_by(|left, right| {
        left.event_time_ns
            .cmp(&right.event_time_ns)
            .then_with(|| left.amount.cmp(&right.amount))
    });

    let mut current: Option<TumblingWindowStateRow> = None;
    for event in events {
        let starts_new_session = current.as_ref().is_some_and(|row| {
            event.event_time_ns > row.window_end_ns.checked_add(gap_ns).unwrap_or(i64::MAX)
        });
        if starts_new_session {
            insert_session_window_row(
                state,
                undo,
                current.take().ok_or_else(invalid_runtime_state)?,
            )?;
        }
        let row = current.get_or_insert_with(|| TumblingWindowStateRow {
            group_key: group_key.clone(),
            window_start_ns: event.event_time_ns,
            window_end_ns: event.event_time_ns,
            net_count: 0,
            sum_counts: BTreeMap::new(),
            avg_sums: BTreeMap::new(),
            avg_counts: BTreeMap::new(),
            extrema_values: BTreeMap::new(),
            values: BTreeMap::new(),
        });
        row.window_end_ns = row.window_end_ns.max(event.event_time_ns);
        apply_window_row_update(
            row,
            catalog,
            plan,
            group_key,
            event.amount,
            event.event_time_ns,
            event.weight,
        )?;
    }
    if let Some(row) = current {
        insert_session_window_row(state, undo, row)?;
    }
    Ok(())
}

fn insert_session_window_row(
    state: &mut TumblingWindowState,
    undo: &mut TumblingEpochUndoLog,
    row: TumblingWindowStateRow,
) -> Result<(), StandingProgramRuntimeError> {
    let state_key = window_state_key(&row.group_key, row.window_start_ns, row.window_end_ns);
    undo.touch_row(state, &state_key);
    if state.rows.insert(state_key, row).is_some() {
        return Err(invalid_runtime_state());
    }
    Ok(())
}

fn apply_window_row_update(
    row: &mut TumblingWindowStateRow,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedTumblingWindowPlan,
    group_key: &Value,
    amount: Option<i64>,
    event_time_ns: i64,
    weight: i64,
) -> Result<(), StandingProgramRuntimeError> {
    row.net_count = row
        .net_count
        .checked_add(weight)
        .ok_or_else(invalid_runtime_state)?;
    for aggregate in &plan.aggregate_outputs {
        if aggregate.function == LogicalPlanAggregateFunctionV1::Sum {
            row.sum_counts
                .entry(aggregate.output_column_id.clone())
                .or_default();
        }
        if !window_aggregate_filter_matches(
            catalog,
            plan,
            aggregate,
            group_key,
            amount,
            event_time_ns,
        )? {
            continue;
        }
        match aggregate.function {
            LogicalPlanAggregateFunctionV1::ArgMax { .. }
            | LogicalPlanAggregateFunctionV1::ApproxQuantile { .. } => {
                return Err(invalid_runtime_state());
            }
            LogicalPlanAggregateFunctionV1::Sum => {
                let Some(amount) = window_aggregate_input_amount(
                    aggregate,
                    plan.sum_value_column_id.as_str(),
                    amount,
                    catalog,
                )?
                else {
                    continue;
                };
                let count = row
                    .sum_counts
                    .entry(aggregate.output_column_id.clone())
                    .or_default();
                *count = count
                    .checked_add(weight)
                    .ok_or_else(invalid_runtime_state)?;
                let entry = row
                    .values
                    .entry(aggregate.output_column_id.clone())
                    .or_default();
                *entry = entry
                    .checked_add(
                        amount
                            .checked_mul(weight)
                            .ok_or_else(invalid_runtime_state)?,
                    )
                    .ok_or_else(invalid_runtime_state)?;
            }
            LogicalPlanAggregateFunctionV1::Count => {
                if aggregate.input_column_id.is_some() && amount.is_none() {
                    continue;
                }
                let entry = row
                    .values
                    .entry(aggregate.output_column_id.clone())
                    .or_default();
                *entry = entry
                    .checked_add(weight)
                    .ok_or_else(invalid_runtime_state)?;
            }
            LogicalPlanAggregateFunctionV1::CountDistinct => {
                let Some(amount) = amount else {
                    continue;
                };
                update_tumbling_extrema(row, aggregate, amount, weight)?;
            }
            LogicalPlanAggregateFunctionV1::Avg => {
                let Some(amount) = window_aggregate_input_amount(
                    aggregate,
                    plan.sum_value_column_id.as_str(),
                    amount,
                    catalog,
                )?
                else {
                    continue;
                };
                let weighted_amount = amount
                    .checked_mul(weight)
                    .ok_or_else(invalid_runtime_state)?;
                let sum = row
                    .avg_sums
                    .entry(aggregate.output_column_id.clone())
                    .or_default();
                *sum = sum
                    .checked_add(weighted_amount)
                    .ok_or_else(invalid_runtime_state)?;
                let count = row
                    .avg_counts
                    .entry(aggregate.output_column_id.clone())
                    .or_default();
                *count = count
                    .checked_add(weight)
                    .ok_or_else(invalid_runtime_state)?;
            }
            LogicalPlanAggregateFunctionV1::Min
            | LogicalPlanAggregateFunctionV1::Max
            | LogicalPlanAggregateFunctionV1::PercentileDisc { .. }
            | LogicalPlanAggregateFunctionV1::PercentileCont { .. } => {
                let Some(amount) = window_aggregate_input_amount(
                    aggregate,
                    plan.sum_value_column_id.as_str(),
                    amount,
                    catalog,
                )?
                else {
                    continue;
                };
                update_tumbling_extrema(row, aggregate, amount, weight)?;
            }
        }
    }
    Ok(())
}

fn window_aggregate_input_amount(
    aggregate: &SupportedAggregateOutput,
    value_column_id: &str,
    amount: Option<i64>,
    catalog: &VelorixRelationCatalogV1,
) -> Result<Option<i64>, StandingProgramRuntimeError> {
    let Some(expression) = &aggregate.input_expression else {
        return Ok(amount);
    };
    let mut input = Map::new();
    input.insert(
        value_column_id.to_string(),
        amount
            .map(JsonNumber::from)
            .map(Value::Number)
            .unwrap_or(Value::Null),
    );
    evaluate_window_nullable_int64(expression, &input, catalog)
}

fn evaluate_window_nullable_int64(
    expression: &SupportedProjectionExpr,
    input: &Map<String, Value>,
    catalog: &VelorixRelationCatalogV1,
) -> Result<Option<i64>, StandingProgramRuntimeError> {
    enum Step<'a> {
        Visit(&'a SupportedProjectionExpr),
        Binary(SupportedProjectionBinaryOp),
        Abs,
        Extreme(usize, bool),
    }
    let mut steps = vec![Step::Visit(expression)];
    let mut values: Vec<Option<i64>> = Vec::new();
    while let Some(step) = steps.pop() {
        match step {
            Step::Visit(expr) => match expr {
                SupportedProjectionExpr::Column { column_id } => {
                    let value = input.get(column_id).ok_or_else(invalid_runtime_state)?;
                    values.push(if value.is_null() {
                        None
                    } else {
                        Some(value.as_i64().ok_or_else(invalid_runtime_state)?)
                    });
                }
                SupportedProjectionExpr::LiteralInt64 { value } => values.push(Some(*value)),
                SupportedProjectionExpr::CoalesceInt64 {
                    column_id,
                    fallback,
                } => {
                    let value = input.get(column_id).ok_or_else(invalid_runtime_state)?;
                    values.push(Some(if value.is_null() {
                        *fallback
                    } else {
                        value.as_i64().ok_or_else(invalid_runtime_state)?
                    }));
                }
                SupportedProjectionExpr::CaseInt64 {
                    predicate,
                    then_expr,
                    else_expr,
                } => {
                    let branch =
                        if projection_predicate_expr_matches_input(predicate, input, catalog)? {
                            then_expr
                        } else {
                            else_expr
                        };
                    steps.push(Step::Visit(branch));
                }
                SupportedProjectionExpr::BinaryInt64 { op, left, right } => {
                    steps.push(Step::Binary(*op));
                    steps.push(Step::Visit(right));
                    steps.push(Step::Visit(left));
                }
                SupportedProjectionExpr::AbsInt64 { expr } => {
                    steps.push(Step::Abs);
                    steps.push(Step::Visit(expr));
                }
                SupportedProjectionExpr::GreatestInt64 { exprs }
                | SupportedProjectionExpr::LeastInt64 { exprs } => {
                    steps.push(Step::Extreme(
                        exprs.len(),
                        matches!(expr, SupportedProjectionExpr::GreatestInt64 { .. }),
                    ));
                    for child in exprs.iter().rev() {
                        steps.push(Step::Visit(child));
                    }
                }
                SupportedProjectionExpr::Typed { .. } => return Err(invalid_runtime_state()),
            },
            Step::Binary(op) => {
                let right = values.pop().ok_or_else(invalid_runtime_state)?;
                let left = values.pop().ok_or_else(invalid_runtime_state)?;
                let value = match (left, right) {
                    (Some(left), Some(right)) => Some(
                        match op {
                            SupportedProjectionBinaryOp::Add => left.checked_add(right),
                            SupportedProjectionBinaryOp::Subtract => left.checked_sub(right),
                            SupportedProjectionBinaryOp::Multiply => left.checked_mul(right),
                            SupportedProjectionBinaryOp::Divide => left.checked_div(right),
                            SupportedProjectionBinaryOp::Modulo => left.checked_rem(right),
                        }
                        .ok_or_else(invalid_runtime_state)?,
                    ),
                    _ => None,
                };
                values.push(value);
            }
            Step::Abs => {
                let value = values.pop().ok_or_else(invalid_runtime_state)?;
                values.push(
                    value
                        .map(|v| v.checked_abs().ok_or_else(invalid_runtime_state))
                        .transpose()?,
                );
            }
            Step::Extreme(count, greatest) => {
                let start = values
                    .len()
                    .checked_sub(count)
                    .ok_or_else(invalid_runtime_state)?;
                let args = values.split_off(start);
                if args.is_empty() || args.iter().any(Option::is_none) {
                    return Err(invalid_runtime_state());
                }
                let mut args = args.into_iter().flatten();
                let first = args.next().ok_or_else(invalid_runtime_state)?;
                values.push(Some(args.fold(first, |a, b| {
                    if greatest {
                        a.max(b)
                    } else {
                        a.min(b)
                    }
                })));
            }
        }
    }
    if values.len() != 1 {
        return Err(invalid_runtime_state());
    }
    values.pop().ok_or_else(invalid_runtime_state)
}

fn window_aggregate_filter_matches(
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedTumblingWindowPlan,
    aggregate: &SupportedAggregateOutput,
    group_key: &Value,
    amount: Option<i64>,
    event_time_ns: i64,
) -> Result<bool, StandingProgramRuntimeError> {
    let Some(predicate_expr) = plan
        .aggregate_filter_exprs
        .get(aggregate.output_column_id.as_str())
    else {
        return Ok(true);
    };
    tumbling_predicate_expr_matches_row(
        predicate_expr,
        catalog,
        plan,
        group_key,
        amount,
        event_time_ns,
    )
}

fn current_partition_watermark(
    frontiers: &[InputEventTimeFrontier],
    input: &RelationInputBatch,
) -> Option<i64> {
    let watermark = input.event_time_watermark.as_ref()?;
    frontiers
        .iter()
        .find(|frontier| {
            frontier.relation_id == input.relation_id
                && frontier.relation_version == input.relation_version
                && frontier.schema_fingerprint == input.schema_fingerprint
                && frontier.stream_id == watermark.stream_id
                && frontier.partition_id == watermark.partition_id
        })
        .map(|frontier| frontier.watermark_ns)
}

fn min_event_time_watermark(frontiers: &[InputEventTimeFrontier]) -> Option<i64> {
    frontiers.iter().map(|frontier| frontier.watermark_ns).min()
}

/// Multi-input watermark combination (Phase 5.2 contract): the effective
/// operator watermark is the minimum over every active partition of every
/// input, so no input can finalize windows while another input is still
/// behind. Idle partitions never advance implicitly (no wall-clock idle
/// policy); a partition without a watermark keeps the effective watermark at
/// its last value, and a new partition without any watermark yet pins the
/// combination to `None` (nothing finalizes).
pub fn combine_multi_input_watermarks(frontiers: &[InputEventTimeFrontier]) -> Option<i64> {
    min_event_time_watermark(frontiers)
}

/// Finalization frontier for the configured late-row policy: `F = W - A`.
/// `None` policy (legacy default) means `A = 0`, so `F = W` exactly.
pub fn finalization_frontier(
    late_row_policy: Option<LateRowPolicy>,
    watermark: Option<i64>,
) -> Option<i64> {
    let allowance = match late_row_policy {
        Some(LateRowPolicy::AdmitWithinAllowance { allowance_ns }) => allowance_ns,
        _ => 0,
    };
    watermark.map(|watermark| watermark.saturating_sub(allowance))
}

fn batch_column_index(
    batch: &RecordBatch,
    column_name: &str,
) -> Result<usize, StandingProgramRuntimeError> {
    batch
        .schema()
        .column_with_name(column_name)
        .map(|(index, _)| index)
        .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "tumbling_event_time_input_batch",
        })
}

fn batch_key_value(
    batch: &RecordBatch,
    column_index: usize,
    physical_type: &ArrowPhysicalTypeV1,
    row_index: usize,
) -> Result<Value, StandingProgramRuntimeError> {
    match physical_type {
        ArrowPhysicalTypeV1::Utf8View => Ok(Value::String(
            batch
                .column(column_index)
                .as_any()
                .downcast_ref::<arrow::array::StringViewArray>()
                .ok_or_else(invalid_runtime_state)?
                .value(row_index)
                .to_string(),
        )),
        ArrowPhysicalTypeV1::LargeUtf8 => Ok(Value::String(
            batch
                .column(column_index)
                .as_any()
                .downcast_ref::<arrow::array::LargeStringArray>()
                .ok_or_else(invalid_runtime_state)?
                .value(row_index)
                .to_string(),
        )),
        ArrowPhysicalTypeV1::Utf8 => Ok(Value::String(
            batch
                .column(column_index)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(invalid_runtime_state)?
                .value(row_index)
                .to_string(),
        )),
        ArrowPhysicalTypeV1::Int64 => Ok(Value::Number(JsonNumber::from(batch_int64_value(
            batch,
            column_index,
            row_index,
        )?))),
        ArrowPhysicalTypeV1::Boolean => Ok(Value::Bool(
            batch
                .column(column_index)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(invalid_runtime_state)?
                .value(row_index),
        )),
        _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "tumbling_window_plan.group_key_column",
        }),
    }
}

fn arrow_record_batches_to_key_nullable_count_delta_batch(
    catalog: &VelorixRelationCatalogV1,
    relation_id: &str,
    relation_version: &str,
    schema_fingerprint: &str,
    key_column_id: &str,
    count_column_id: &str,
    batches: &[RecordBatch],
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if relation_id != catalog.relation_schema.relation_id
        || relation_version != catalog.relation_schema.relation_version
        || schema_fingerprint != catalog.schema_fingerprint.as_str()
    {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_input_batch",
        });
    }
    let key_column = catalog_column_by_id(catalog, key_column_id)?;
    let count_column = catalog_column_by_id(catalog, count_column_id)?;
    let weight_column = catalog_column_by_id(catalog, &catalog.relation_schema.weight_column_id)?;
    let mut records = Vec::new();
    for batch in batches {
        let key_index = batch_column_index(batch, &key_column.name)?;
        let count_index = batch_column_index(batch, &count_column.name)?;
        let weight_index = batch_column_index(batch, &weight_column.name)?;
        for row_index in 0..batch.num_rows() {
            if batch.column(count_index).is_null(row_index) {
                continue;
            }
            let key =
                batch_key_value(batch, key_index, &key_column.physical_arrow_type, row_index)?;
            let weight = batch_int64_value(batch, weight_index, row_index)?;
            records.push(DeltaRecord::new(
                DeltaKey::from_json(key),
                DeltaValue::from_json(Value::Number(JsonNumber::from(0))),
                weight,
            ));
        }
    }
    Ok(DeltaBatch::from_records(records))
}

fn batch_int64_value(
    batch: &RecordBatch,
    column_index: usize,
    row_index: usize,
) -> Result<i64, StandingProgramRuntimeError> {
    Ok(batch
        .column(column_index)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(invalid_runtime_state)?
        .value(row_index))
}

fn batch_nullable_int64_value(
    batch: &RecordBatch,
    column_index: usize,
    row_index: usize,
) -> Result<Option<i64>, StandingProgramRuntimeError> {
    let array = batch
        .column(column_index)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(invalid_runtime_state)?;
    if array.is_null(row_index) {
        Ok(None)
    } else {
        Ok(Some(array.value(row_index)))
    }
}

fn batch_event_time_ns(
    batch: &RecordBatch,
    column_index: usize,
    physical_type: &ArrowPhysicalTypeV1,
    row_index: usize,
) -> Result<i64, StandingProgramRuntimeError> {
    match physical_type {
        ArrowPhysicalTypeV1::Int64 => batch_int64_value(batch, column_index, row_index),
        ArrowPhysicalTypeV1::Date32 => {
            let days = batch
                .column(column_index)
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(invalid_runtime_state)?
                .value(row_index);
            Ok(i64::from(days) * 86_400_000_000_000)
        }
        ArrowPhysicalTypeV1::TimestampNanosecond { .. } => Ok(batch
            .column(column_index)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .ok_or_else(invalid_runtime_state)?
            .value(row_index)),
        _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "tumbling_window_plan.event_time_column",
        }),
    }
}

impl LatestByKeyState {
    fn apply_delta_with_undo(
        &mut self,
        delta: &DeltaBatch,
        plan: &SupportedLatestByKeyPlan,
        undo: &mut LatestEpochUndoLog,
    ) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let mut affected = BTreeMap::new();
        for record in delta.records() {
            let key = canonical_json(record.key.as_json());
            affected
                .entry(key.clone())
                .or_insert_with(|| self.current_record_for_key(&key, plan));
            undo.touch(self, record)?;
            self.apply_record(record)?;
        }
        let mut output = Vec::new();
        for (key, before) in affected {
            let after = self.current_record_for_key(&key, plan);
            if before != after {
                if let Some(before) = before {
                    output.push(before.inverse().map_err(|_| invalid_runtime_state())?);
                }
                if let Some(after) = after {
                    output.push(after);
                }
            }
        }
        Ok(DeltaBatch::from_records(output))
    }

    fn apply_record(&mut self, record: &DeltaRecord) -> Result<(), StandingProgramRuntimeError> {
        let key_canonical = canonical_json(record.key.as_json());
        let (ordering, value) = latest_delta_record_parts(record)?;
        let value_canonical = canonical_json(&value);
        let key_rows = self
            .rows
            .entry(key_canonical.clone())
            .or_insert_with(|| LatestKeyRows {
                key: record.key.as_json().clone(),
                values: BTreeMap::new(),
            });
        let values = key_rows.values.entry(ordering).or_default();
        let entry = values
            .entry(value_canonical.clone())
            .or_insert_with(|| LatestValueCount { value, weight: 0 });
        entry.weight = entry
            .weight
            .checked_add(record.weight)
            .ok_or_else(invalid_runtime_state)?;
        if entry.weight == 0 {
            values.remove(&value_canonical);
        }
        if values.is_empty() {
            key_rows.values.remove(&ordering);
        }
        if key_rows.values.is_empty() {
            self.rows.remove(&key_canonical);
        }
        Ok(())
    }

    fn current_record_for_key(
        &self,
        key_canonical: &str,
        plan: &SupportedLatestByKeyPlan,
    ) -> Option<DeltaRecord> {
        let key_rows = self.rows.get(key_canonical)?;
        let (_ordering, values) = match plan.function {
            LogicalPlanLatestByKeyFunctionV1::ArgMax => key_rows.values.iter().next_back()?,
            LogicalPlanLatestByKeyFunctionV1::ArgMin => key_rows.values.iter().next()?,
        };
        let (_value_canonical, value) = values.iter().rfind(|(_, value)| value.weight > 0)?;
        Some(DeltaRecord::new(
            velorix_core::delta::DeltaKey::from_json(key_rows.key.clone()),
            DeltaValue::from_json(serde_json::json!({
                plan.output_value_column_id.clone(): value.value.clone(),
            })),
            1,
        ))
    }

    fn materialized_delta(&self, plan: &SupportedLatestByKeyPlan) -> DeltaBatch {
        DeltaBatch::from_records(
            self.rows
                .keys()
                .filter_map(|key| self.current_record_for_key(key, plan)),
        )
    }

    fn to_checkpoint_rows(&self) -> Vec<LatestByKeyCheckpointRow> {
        let mut rows = Vec::new();
        for key_rows in self.rows.values() {
            for (ordering, values) in &key_rows.values {
                for value in values.values() {
                    if value.weight != 0 {
                        rows.push(LatestByKeyCheckpointRow {
                            key: key_rows.key.clone(),
                            ordering: *ordering,
                            value: value.value.clone(),
                            weight: value.weight,
                        });
                    }
                }
            }
        }
        rows
    }

    fn from_checkpoint_rows(
        rows: Vec<LatestByKeyCheckpointRow>,
    ) -> Result<Self, StandingProgramRuntimeError> {
        let mut state = Self::default();
        for row in rows {
            if row.weight == 0 {
                return Err(invalid_checkpoint());
            }
            let key_canonical = canonical_json(&row.key);
            let value_canonical = canonical_json(&row.value);
            let key_rows = state
                .rows
                .entry(key_canonical)
                .or_insert_with(|| LatestKeyRows {
                    key: row.key,
                    values: BTreeMap::new(),
                });
            let values = key_rows.values.entry(row.ordering).or_default();
            values.insert(
                value_canonical,
                LatestValueCount {
                    value: row.value,
                    weight: row.weight,
                },
            );
        }
        Ok(state)
    }
}

impl AnalyticRowNumberState {
    fn published_output(
        &self,
        catalog: &VelorixRelationCatalogV1,
        plan: &SupportedAnalyticRowNumberPlan,
    ) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let mut partitions = BTreeMap::<String, Value>::new();
        for row in self.rows.values() {
            if row.weight != 1 {
                return Err(invalid_checkpoint());
            }
            partitions
                .entry(canonical_json(&row.partition_value))
                .or_insert_with(|| row.partition_value.clone());
        }

        let mut output = DeltaBatch::default();
        for partition in partitions.values() {
            output = output.combine(&self.partition_output(catalog, plan, partition)?);
        }
        Ok(DeltaBatch::from_records(
            output.net_rows().map_err(|_| invalid_checkpoint())?,
        ))
    }

    fn apply_delta(
        &mut self,
        delta: &DeltaBatch,
        plan: &SupportedAnalyticRowNumberPlan,
        catalog: &VelorixRelationCatalogV1,
        affected_partitions: &mut BTreeMap<String, Value>,
    ) -> Result<(), StandingProgramRuntimeError> {
        for record in delta.records() {
            let key_canonical = canonical_json(record.key.as_json());
            if let Some(existing) = self.rows.get(&key_canonical) {
                affected_partitions
                    .entry(canonical_json(&existing.partition_value))
                    .or_insert_with(|| existing.partition_value.clone());
            }
            let input = analytic_row_number_record_input(record, catalog)?;
            let partition_value = input
                .get(plan.partition_column_id.as_str())
                .cloned()
                .ok_or_else(invalid_runtime_state)?;
            let order_value = input
                .get(plan.order_column_id.as_str())
                .cloned()
                .ok_or_else(invalid_runtime_state)?;
            affected_partitions
                .entry(canonical_json(&partition_value))
                .or_insert_with(|| partition_value.clone());
            let projected_values = plan
                .projection
                .iter()
                .filter(|column| column.input_column_id != plan.key_column_id)
                .map(|column| {
                    input
                        .get(&column.input_column_id)
                        .cloned()
                        .map(|value| (column.output_column_id.clone(), value))
                        .ok_or_else(invalid_runtime_state)
                })
                .collect::<Result<Map<String, Value>, _>>()?;
            self.apply_record(record, partition_value, order_value, projected_values)?;
        }
        Ok(())
    }

    fn apply_record(
        &mut self,
        record: &DeltaRecord,
        partition_value: Value,
        order_value: Value,
        projected_values: Map<String, Value>,
    ) -> Result<(), StandingProgramRuntimeError> {
        let key_canonical = canonical_json(record.key.as_json());
        let next_weight = self
            .rows
            .get(&key_canonical)
            .map_or(0_i64, |row| row.weight)
            .checked_add(record.weight)
            .ok_or_else(invalid_runtime_state)?;
        if !(0..=1).contains(&next_weight) {
            return Err(invalid_runtime_state());
        }
        if next_weight == 0 {
            self.rows.remove(&key_canonical);
        } else {
            self.rows.insert(
                key_canonical,
                AnalyticRowNumberStateRow {
                    key: record.key.as_json().clone(),
                    partition_value,
                    order_value,
                    projected_values,
                    weight: next_weight,
                },
            );
        }
        Ok(())
    }

    fn partition_output(
        &self,
        catalog: &VelorixRelationCatalogV1,
        plan: &SupportedAnalyticRowNumberPlan,
        partition: &Value,
    ) -> Result<DeltaBatch, StandingProgramRuntimeError> {
        let key_column = catalog_primary_key_column(catalog)?;
        let order_column = catalog_column_by_id(catalog, &plan.order_column_id)?;
        let mut rows = self
            .rows
            .values()
            .filter(|row| row.partition_value == *partition)
            .collect::<Vec<_>>();
        rows.sort_by(|left, right| {
            let ordering =
                compare_row_number_values(order_column, &left.order_value, &right.order_value);
            let ordering = if plan.order_descending {
                ordering.reverse()
            } else {
                ordering
            };
            ordering.then_with(|| compare_row_number_values(key_column, &left.key, &right.key))
        });
        let mut previous_order_value: Option<&Value> = None;
        let mut previous_rank = 0_i64;
        let records = rows
            .into_iter()
            .enumerate()
            .filter_map(|(index, row)| {
                let rank = match plan.function {
                    SupportedAnalyticWindowFunction::RowNumber => (index + 1) as i64,
                    SupportedAnalyticWindowFunction::Rank => {
                        if previous_order_value == Some(&row.order_value) {
                            previous_rank
                        } else {
                            (index + 1) as i64
                        }
                    }
                    SupportedAnalyticWindowFunction::DenseRank => {
                        if previous_order_value == Some(&row.order_value) {
                            previous_rank
                        } else {
                            previous_rank + 1
                        }
                    }
                };
                previous_order_value = Some(&row.order_value);
                previous_rank = rank;
                if plan.rank_limit.is_some_and(|limit| rank > limit as i64) {
                    return None;
                }
                let mut value = row.projected_values.clone();
                value.insert(
                    plan.output_row_number_column_id.clone(),
                    Value::Number(JsonNumber::from(rank)),
                );
                Some(DeltaRecord::new(
                    DeltaKey::from_json(row.key.clone()),
                    DeltaValue::from_json(Value::Object(value)),
                    1,
                ))
            })
            .collect::<Vec<_>>();
        Ok(DeltaBatch::from_records(records))
    }
}

fn validate_analytic_row_number_checkpoint_output(
    state: &AnalyticRowNumberState,
    published_output: &DeltaBatch,
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedAnalyticRowNumberPlan,
) -> Result<(), StandingProgramRuntimeError> {
    let state_output = state.published_output(catalog, plan)?;
    let state_rows = state_output.net_rows().map_err(|_| invalid_checkpoint())?;
    let published_rows = published_output
        .net_rows()
        .map_err(|_| invalid_checkpoint())?;
    if state_rows != published_rows {
        return Err(invalid_checkpoint());
    }
    Ok(())
}

fn latest_delta_record_parts(
    record: &DeltaRecord,
) -> Result<(i128, Value), StandingProgramRuntimeError> {
    let object = record
        .value
        .as_json()
        .as_object()
        .ok_or_else(invalid_runtime_state)?;
    let ordering = object
        .get("ordering")
        .ok_or_else(invalid_runtime_state)
        .and_then(latest_ordering_value)?;
    let value = object
        .get("value")
        .cloned()
        .ok_or_else(invalid_runtime_state)?;
    Ok((ordering, value))
}

fn latest_ordering_value(value: &Value) -> Result<i128, StandingProgramRuntimeError> {
    value
        .as_i64()
        .map(i128::from)
        .ok_or_else(invalid_runtime_state)
}

fn compare_catalog_scalar(
    column: &velorix_core::relation::RelationColumnV1,
    actual: &Value,
    mut op: PredicateOp,
    literal: &Value,
) -> Result<bool, StandingProgramRuntimeError> {
    if let Some(result) = compare_distinct_null_predicate(actual, literal, op) {
        return Ok(result);
    }
    op = non_null_predicate_op(op);
    if let Some(result) = compare_null_predicate(actual, op) {
        return Ok(result);
    }
    if actual.is_null() {
        return Ok(false);
    }
    match &column.physical_arrow_type {
        ArrowPhysicalTypeV1::Int64
        | ArrowPhysicalTypeV1::Date32
        | ArrowPhysicalTypeV1::TimestampNanosecond { .. } => {
            return compare_ord(actual_i128(actual)?, op, literal_i128(literal)?);
        }
        ArrowPhysicalTypeV1::UInt64 => {
            let expected =
                literal
                    .as_i64()
                    .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
                        field: "generic_view_plan.predicate.literal",
                    })?;
            return compare_ord(json_i128_integer(actual)?, op, i128::from(expected));
        }
        ArrowPhysicalTypeV1::Decimal128 { precision, scale } => {
            let actual = decimal_value_i128(actual, *precision, *scale)?;
            let expected = decimal_value_i128(literal, *precision, *scale)?;
            return compare_ord(actual, op, expected);
        }
        ArrowPhysicalTypeV1::Float64 => {
            return compare_ord(actual_f64(actual)?, op, literal_f64(literal)?);
        }
        _ => {}
    }

    match (actual, literal) {
        (Value::Number(actual), Value::Number(expected)) => compare_ord(
            actual.as_i64().ok_or_else(invalid_runtime_state)?,
            op,
            expected
                .as_i64()
                .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.predicate.literal",
                })?,
        ),
        (Value::String(actual), Value::String(expected)) => {
            compare_string_predicate(actual, op, expected)
        }
        (Value::Bool(actual), Value::Bool(expected)) => Ok(match op {
            PredicateOp::Eq => actual == expected,
            PredicateOp::NotEq => actual != expected,
            _ => {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.predicate.op",
                });
            }
        }),
        _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_view_plan.predicate.literal",
        }),
    }
}

fn compare_null_predicate(actual: &Value, op: PredicateOp) -> Option<bool> {
    match op {
        PredicateOp::IsNull => Some(actual.is_null()),
        PredicateOp::IsNotNull => Some(!actual.is_null()),
        _ => None,
    }
}

fn compare_distinct_null_predicate(
    actual: &Value,
    literal: &Value,
    op: PredicateOp,
) -> Option<bool> {
    let null_involved = actual.is_null() || literal.is_null();
    match op {
        PredicateOp::IsDistinctFrom if null_involved => {
            Some(!(actual.is_null() && literal.is_null()))
        }
        PredicateOp::IsNotDistinctFrom if null_involved => {
            Some(actual.is_null() && literal.is_null())
        }
        _ => None,
    }
}

fn non_null_predicate_op(op: PredicateOp) -> PredicateOp {
    match op {
        PredicateOp::IsDistinctFrom => PredicateOp::NotEq,
        PredicateOp::IsNotDistinctFrom => PredicateOp::Eq,
        _ => op,
    }
}

fn actual_i128(value: &Value) -> Result<i128, StandingProgramRuntimeError> {
    value
        .as_i64()
        .map(i128::from)
        .ok_or_else(invalid_runtime_state)
}

fn literal_i128(value: &Value) -> Result<i128, StandingProgramRuntimeError> {
    match value {
        Value::Number(value) => value.as_i64().map(i128::from).ok_or(
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_view_plan.predicate.literal",
            },
        ),
        Value::String(value) => {
            value
                .parse::<i128>()
                .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.predicate.literal",
                })
        }
        _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_view_plan.predicate.literal",
        }),
    }
}

fn actual_f64(value: &Value) -> Result<f64, StandingProgramRuntimeError> {
    value.as_f64().ok_or_else(invalid_runtime_state)
}

fn literal_f64(value: &Value) -> Result<f64, StandingProgramRuntimeError> {
    match value {
        Value::Number(value) => {
            value
                .as_f64()
                .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.predicate.literal",
                })
        }
        Value::String(value) => {
            value
                .parse::<f64>()
                .map_err(|_| StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.predicate.literal",
                })
        }
        _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_view_plan.predicate.literal",
        }),
    }
}

fn decimal_value_i128(
    value: &Value,
    precision: u8,
    scale: u8,
) -> Result<i128, StandingProgramRuntimeError> {
    match value {
        Value::String(value) => parse_decimal128(value, precision, scale).ok_or(
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_view_plan.predicate.literal",
            },
        ),
        Value::Number(value) => {
            let Some(value) = value.as_i64() else {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.predicate.literal",
                });
            };
            let factor = 10_i128.checked_pow(u32::from(scale)).ok_or(
                StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.predicate.literal",
                },
            )?;
            i128::from(value).checked_mul(factor).ok_or(
                StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.predicate.literal",
                },
            )
        }
        _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "generic_view_plan.predicate.literal",
        }),
    }
}

fn compare_ord<T: PartialOrd + PartialEq>(
    actual: T,
    op: PredicateOp,
    expected: T,
) -> Result<bool, StandingProgramRuntimeError> {
    Ok(match op {
        PredicateOp::Eq => actual == expected,
        PredicateOp::NotEq => actual != expected,
        PredicateOp::Gt => actual > expected,
        PredicateOp::GtEq => actual >= expected,
        PredicateOp::Lt => actual < expected,
        PredicateOp::LtEq => actual <= expected,
        PredicateOp::Like
        | PredicateOp::NotLike
        | PredicateOp::IsNull
        | PredicateOp::IsNotNull
        | PredicateOp::IsDistinctFrom
        | PredicateOp::IsNotDistinctFrom => {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_view_plan.predicate.op",
            });
        }
    })
}

fn compare_string_predicate(
    actual: &str,
    op: PredicateOp,
    expected: &str,
) -> Result<bool, StandingProgramRuntimeError> {
    Ok(match op {
        PredicateOp::Eq => actual == expected,
        PredicateOp::NotEq => actual != expected,
        PredicateOp::Gt => actual > expected,
        PredicateOp::GtEq => actual >= expected,
        PredicateOp::Lt => actual < expected,
        PredicateOp::LtEq => actual <= expected,
        PredicateOp::Like => sql_like_matches(actual, expected),
        PredicateOp::NotLike => !sql_like_matches(actual, expected),
        PredicateOp::IsNull
        | PredicateOp::IsNotNull
        | PredicateOp::IsDistinctFrom
        | PredicateOp::IsNotDistinctFrom => {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "generic_view_plan.predicate.op",
            });
        }
    })
}

fn sql_like_matches(actual: &str, pattern: &str) -> bool {
    fn matches_at(actual: &[char], pattern: &[char]) -> bool {
        match pattern.split_first() {
            None => actual.is_empty(),
            Some(('%', rest)) => {
                matches_at(actual, rest)
                    || (!actual.is_empty() && matches_at(&actual[1..], pattern))
            }
            Some(('_', rest)) => !actual.is_empty() && matches_at(&actual[1..], rest),
            Some((expected, rest)) => actual.split_first().is_some_and(|(current, remaining)| {
                current == expected && matches_at(remaining, rest)
            }),
        }
    }
    matches_at(
        &actual.chars().collect::<Vec<_>>(),
        &pattern.chars().collect::<Vec<_>>(),
    )
}

fn catalog_primary_key_column(
    catalog: &VelorixRelationCatalogV1,
) -> Result<&velorix_core::relation::RelationColumnV1, StandingProgramRuntimeError> {
    let [primary_key] = catalog.relation_schema.primary_key_column_ids.as_slice() else {
        return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "catalog.primary_key",
        });
    };
    catalog
        .relation_schema
        .columns
        .iter()
        .find(|column| &column.column_id == primary_key)
        .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "catalog.primary_key",
        })
}

fn catalog_column_by_id<'a>(
    catalog: &'a VelorixRelationCatalogV1,
    column_id: &str,
) -> Result<&'a velorix_core::relation::RelationColumnV1, StandingProgramRuntimeError> {
    catalog
        .relation_schema
        .columns
        .iter()
        .find(|column| column.column_id == column_id)
        .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "relation_column",
        })
}

fn aggregate_value_mode_for_plan(
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedViewPlan,
) -> Result<AggregateValueMode, StandingProgramRuntimeError> {
    if supported_view_plan_aggregate_outputs(plan)
        .iter()
        .all(|output| {
            matches!(
                output.function,
                LogicalPlanAggregateFunctionV1::Count
                    | LogicalPlanAggregateFunctionV1::CountDistinct
            )
        })
    {
        // COUNT does not perform arithmetic on its source column.
        return Ok(AggregateValueMode::Integer);
    }
    if single_key_plan_uses_runtime_aggregate_state(plan, catalog)
        && is_integer_arrow_type(
            &catalog_column(catalog, &plan.sum_value_column_id)?.physical_arrow_type,
        )
    {
        return Ok(AggregateValueMode::Integer);
    }
    aggregate_value_mode_for_column_id(catalog, &plan.sum_value_column_id)
}

fn plan_tracks_extrema(plan: &SupportedViewPlan) -> bool {
    supported_view_plan_aggregate_outputs(plan)
        .iter()
        .any(|output| {
            matches!(
                output.function,
                LogicalPlanAggregateFunctionV1::Min
                    | LogicalPlanAggregateFunctionV1::Max
                    | LogicalPlanAggregateFunctionV1::CountDistinct
            )
        })
}

fn join_plan_tracks_extrema(plan: &SupportedJoinViewPlan) -> bool {
    supported_join_view_plan_aggregate_outputs(plan)
        .iter()
        .any(|output| {
            matches!(
                output.function,
                LogicalPlanAggregateFunctionV1::Min
                    | LogicalPlanAggregateFunctionV1::Max
                    | LogicalPlanAggregateFunctionV1::CountDistinct
            )
        })
}

fn normalize_legacy_join_plan_input_relation_sides(plan: &mut SupportedJoinViewPlan) {
    for output in &mut plan.aggregate_outputs {
        if output.input_relation_side.is_none()
            && output
                .input_column_id
                .as_deref()
                .is_some_and(|column_id| column_id == plan.sum_value_column_id)
        {
            output.input_relation_side = Some(SupportedAggregateInputRelationSide::Left);
        }
    }
}

fn aggregate_value_mode_for_column_id(
    catalog: &VelorixRelationCatalogV1,
    column_id: &str,
) -> Result<AggregateValueMode, StandingProgramRuntimeError> {
    match &catalog_column(catalog, column_id)?.physical_arrow_type {
        ArrowPhysicalTypeV1::Int64 => Ok(AggregateValueMode::Integer),
        // Float plans use generic accumulators; this kernel only tracks epochs.
        ArrowPhysicalTypeV1::Float64 => Ok(AggregateValueMode::Integer),
        ArrowPhysicalTypeV1::Decimal128 { precision, scale } => {
            Ok(AggregateValueMode::Decimal128 {
                precision: *precision,
                scale: *scale,
            })
        }
        _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "catalog.value_column",
        }),
    }
}

fn join_aggregate_value_mode(
    catalog: &VelorixRelationCatalogV1,
    plan: &SupportedJoinViewPlan,
) -> Result<AggregateValueMode, StandingProgramRuntimeError> {
    let column = catalog_column(catalog, &plan.sum_value_column_id)?;
    if column.column_id == catalog.relation_schema.weight_column_id {
        return Err(invalid_runtime_state());
    }
    if join_plan_uses_runtime_aggregate_state_for_catalog(plan, catalog)
        && is_integer_arrow_type(&column.physical_arrow_type)
    {
        return Ok(AggregateValueMode::Integer);
    }
    if join_plan_uses_runtime_aggregate_state_for_catalog(plan, catalog)
        && supported_join_view_plan_aggregate_outputs(plan)
            .iter()
            .all(|output| {
                output.input_column_id.is_none()
                    || output.input_relation_side
                        == Some(SupportedAggregateInputRelationSide::Right)
            })
    {
        Ok(AggregateValueMode::Integer)
    } else {
        aggregate_value_mode_for_column_id(catalog, &plan.sum_value_column_id)
    }
}

fn aggregate_sum_sql_type_for_column_id(
    catalog: &VelorixRelationCatalogV1,
    column_id: &str,
) -> Result<SqlDataType, StandingProgramRuntimeError> {
    match &catalog_column(catalog, column_id)?.physical_arrow_type {
        ArrowPhysicalTypeV1::Int64 => Ok(SqlDataType::Int64),
        ArrowPhysicalTypeV1::Float64 => Ok(SqlDataType::Float64),
        ArrowPhysicalTypeV1::Decimal128 { precision, scale } => Ok(SqlDataType::Decimal {
            precision: *precision,
            scale: *scale,
        }),
        _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
            field: "catalog.value_column",
        }),
    }
}

fn aggregate_output_sql_type(
    catalog: &VelorixRelationCatalogV1,
    output: &SupportedAggregateOutput,
) -> Result<SqlDataType, StandingProgramRuntimeError> {
    match output.function {
        LogicalPlanAggregateFunctionV1::ApproxQuantile { percentile } => {
            let column_id = output
                .input_column_id
                .as_ref()
                .ok_or_else(invalid_runtime_state)?;
            if !percentile.is_finite()
                || !(0.0..=1.0).contains(&percentile)
                || !matches!(
                    catalog_column(catalog, column_id)?.physical_arrow_type,
                    ArrowPhysicalTypeV1::Int64 | ArrowPhysicalTypeV1::Float64
                )
            {
                return Err(invalid_runtime_state());
            }
            Ok(SqlDataType::Float64)
        }
        LogicalPlanAggregateFunctionV1::ArgMax { .. } => {
            let column_id = output
                .input_column_id
                .as_ref()
                .ok_or_else(invalid_runtime_state)?;
            aggregate_sum_sql_type_for_column_id(catalog, column_id)
        }
        LogicalPlanAggregateFunctionV1::Sum => {
            if output.input_expression.is_some() {
                return Ok(SqlDataType::Int64);
            }
            let Some(column_id) = &output.input_column_id else {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.aggregate_outputs.input_column_id",
                });
            };
            aggregate_sum_sql_type_for_column_id(catalog, column_id)
        }
        LogicalPlanAggregateFunctionV1::Count | LogicalPlanAggregateFunctionV1::CountDistinct => {
            Ok(SqlDataType::Int64)
        }
        LogicalPlanAggregateFunctionV1::Avg => {
            let Some(column_id) = &output.input_column_id else {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.aggregate_outputs.input_column_id",
                });
            };
            match &catalog_column(catalog, column_id)?.physical_arrow_type {
                ty if is_integer_arrow_type(ty)
                    || matches!(
                        ty,
                        ArrowPhysicalTypeV1::Float64 | ArrowPhysicalTypeV1::Decimal128 { .. }
                    ) =>
                {
                    Ok(SqlDataType::Float64)
                }
                _ => Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.aggregate_outputs.avg",
                }),
            }
        }
        LogicalPlanAggregateFunctionV1::Min | LogicalPlanAggregateFunctionV1::Max => {
            if output.input_expression.is_some() {
                return Ok(SqlDataType::Int64);
            }
            let Some(column_id) = &output.input_column_id else {
                return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                    field: "generic_view_plan.aggregate_outputs.input_column_id",
                });
            };
            aggregate_sum_sql_type_for_column_id(catalog, column_id)
        }
        LogicalPlanAggregateFunctionV1::PercentileDisc { .. } => Ok(SqlDataType::Int64),
        LogicalPlanAggregateFunctionV1::PercentileCont { .. } => Ok(SqlDataType::Float64),
    }
}

fn join_aggregate_output_sql_type(
    left_catalog: &VelorixRelationCatalogV1,
    right_catalog: &VelorixRelationCatalogV1,
    output: &SupportedAggregateOutput,
) -> Result<SqlDataType, StandingProgramRuntimeError> {
    let catalog = if output.input_relation_side == Some(SupportedAggregateInputRelationSide::Right)
    {
        right_catalog
    } else {
        left_catalog
    };
    aggregate_output_sql_type(catalog, output)
}

fn sql_type_from_catalog_column(
    column: &velorix_core::relation::RelationColumnV1,
) -> Result<SqlDataType, StandingProgramRuntimeError> {
    Ok(match &column.physical_arrow_type {
        ArrowPhysicalTypeV1::Boolean => SqlDataType::Bool,
        ArrowPhysicalTypeV1::Int8 => SqlDataType::Int8,
        ArrowPhysicalTypeV1::Int16 => SqlDataType::Int16,
        ArrowPhysicalTypeV1::Int32 => SqlDataType::Int32,
        ArrowPhysicalTypeV1::Int64 => SqlDataType::Int64,
        ArrowPhysicalTypeV1::UInt8 => SqlDataType::UInt8,
        ArrowPhysicalTypeV1::UInt16 => SqlDataType::UInt16,
        ArrowPhysicalTypeV1::UInt32 => SqlDataType::UInt32,
        ArrowPhysicalTypeV1::UInt64 => SqlDataType::UInt64,
        ArrowPhysicalTypeV1::Float32 => SqlDataType::Float32,
        ArrowPhysicalTypeV1::Float64 => SqlDataType::Float64,
        ArrowPhysicalTypeV1::Decimal128 { precision, scale } => SqlDataType::Decimal {
            precision: *precision,
            scale: *scale,
        },
        ArrowPhysicalTypeV1::Utf8
        | ArrowPhysicalTypeV1::Utf8View
        | ArrowPhysicalTypeV1::LargeUtf8
        | ArrowPhysicalTypeV1::DictionaryUtf8 { .. } => SqlDataType::Utf8,
        ArrowPhysicalTypeV1::Binary => SqlDataType::Varbinary,
        ArrowPhysicalTypeV1::FixedSizeBinary { length } => {
            output::fixed_binary_width(*length)?;
            SqlDataType::Binary { length: *length }
        }
        ArrowPhysicalTypeV1::JsonUtf8 => SqlDataType::Json,
        ArrowPhysicalTypeV1::Date32 => SqlDataType::Date,
        ArrowPhysicalTypeV1::Time64Nanosecond => SqlDataType::Time,
        ArrowPhysicalTypeV1::TimestampNanosecond { timezone } => SqlDataType::Timestamp {
            timezone: timezone.clone(),
        },
        ArrowPhysicalTypeV1::List { element_type } => SqlDataType::Array {
            element_type: Box::new(sql_type_from_arrow_physical_type(element_type)?),
        },
        ArrowPhysicalTypeV1::Struct { fields } => SqlDataType::Struct {
            fields: fields
                .iter()
                .map(|field| {
                    Ok(SqlStructField {
                        name: field.name.clone(),
                        data_type: sql_type_from_arrow_physical_type(&field.physical_arrow_type)?,
                        nullable: field.nullable,
                    })
                })
                .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?,
        },
        ArrowPhysicalTypeV1::Map {
            key_type,
            value_type,
        } => SqlDataType::Map {
            key_type: Box::new(sql_type_from_arrow_physical_type(key_type)?),
            value_type: Box::new(sql_type_from_arrow_physical_type(value_type)?),
        },
    })
}

fn sql_type_from_arrow_physical_type(
    physical_type: &ArrowPhysicalTypeV1,
) -> Result<SqlDataType, StandingProgramRuntimeError> {
    let column = velorix_core::relation::RelationColumnV1 {
        column_id: "__type".to_string(),
        name: "__type".to_string(),
        logical_type: velorix_core::relation::VelorixLogicalTypeV1::Utf8,
        physical_arrow_type: physical_type.clone(),
        nullable: true,
        ordinal: 0,
        semantic_role: RelationSemanticRoleV1::Metadata,
    };
    sql_type_from_catalog_column(&column)
}

fn apply_published_output_delta(
    current: &DeltaBatch,
    output_delta: &DeltaBatch,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    let rows = current
        .combine(output_delta)
        .net_rows()
        .map_err(|_| invalid_runtime_state())?;
    if rows.iter().any(|row| row.weight != 1) {
        return Err(invalid_runtime_state());
    }
    Ok(DeltaBatch::from_records(rows))
}

fn apply_filter_project_full_output_delta(
    current: &DeltaBatch,
    output_delta: &DeltaBatch,
    plan: &SupportedFilterProjectPlan,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if plan.output_key_input_column_id.is_none() {
        return apply_published_output_delta(current, output_delta);
    }
    let rows = current
        .combine(output_delta)
        .net_rows()
        .map_err(|_| invalid_runtime_state())?;
    if rows.iter().any(|row| row.weight < 0) {
        return Err(invalid_runtime_state());
    }
    Ok(DeltaBatch::from_records(rows))
}

fn filter_project_published_output_from_full_output(
    full_output: DeltaBatch,
    plan: &SupportedFilterProjectPlan,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if plan.output_key_input_column_id.is_none() {
        validate_published_output(&full_output)?;
        return Ok(full_output);
    }
    let rows = full_output
        .net_rows()
        .map_err(|_| invalid_runtime_state())?
        .into_iter()
        .map(|mut row| {
            if row.weight < 0 {
                return Err(invalid_runtime_state());
            }
            row.weight = 1;
            Ok(row)
        })
        .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?;
    let published = DeltaBatch::from_records(rows);
    validate_published_output(&published)?;
    Ok(published)
}

fn apply_top_k_to_published_output(
    output: DeltaBatch,
    top_k: Option<&SupportedTopKPlan>,
    aggregate_outputs: &[SupportedAggregateOutput],
    schema: &RelationSchema,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    let Some(top_k) = top_k else {
        return Ok(output);
    };
    let aggregate = aggregate_outputs
        .iter()
        .find(|aggregate| aggregate.output_column_id == top_k.order_output_column_id)
        .ok_or_else(invalid_runtime_state)?;
    rank_top_k(output, top_k, schema, None, |row| {
        let value = row
            .value
            .as_json()
            .as_object()
            .ok_or_else(invalid_runtime_state)?;
        project_aggregate_value(value, aggregate)
    })
}

fn apply_latest_top_k_to_published_output(
    output: DeltaBatch,
    top_k: Option<&SupportedTopKPlan>,
    plan: &SupportedLatestByKeyPlan,
    schema: &RelationSchema,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    let Some(top_k) = top_k else {
        return Ok(output);
    };
    rank_top_k(output, top_k, schema, None, |row| {
        latest_top_k_record_value(row, top_k, plan)
    })
}

fn apply_filter_project_top_k_to_published_output(
    output: DeltaBatch,
    top_k: Option<&SupportedTopKPlan>,
    plan: &SupportedFilterProjectPlan,
    schema: &RelationSchema,
    catalog: &VelorixRelationCatalogV1,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    let Some(top_k) = top_k else {
        return Ok(output);
    };
    // Hidden ORDER BY inputs have no output field. Bind them to the input
    // column even when a projected alias happens to use the same name.
    let hidden = if let Some(id) = &top_k.order_input_column_id {
        let column = catalog_column_by_id(catalog, id)?;
        Some(velorix_core::view_contract::ColumnSchema {
            name: id.clone(),
            data_type: sql_type_from_catalog_column(column)?,
            nullable: column.nullable,
        })
    } else {
        None
    };
    rank_top_k(output, top_k, schema, hidden.as_ref(), |row| {
        filter_project_top_k_record_value(row, top_k, plan)
    })
}

// Encode only the admitted ORDER BY columns, once per candidate. In particular,
// integer and Decimal128 keys must not round through f64, and numeric-looking
// UTF-8 keys must keep their lexical ordering.
fn rank_top_k(
    output: DeltaBatch,
    top_k: &SupportedTopKPlan,
    schema: &RelationSchema,
    hidden: Option<&velorix_core::view_contract::ColumnSchema>,
    metric: impl Fn(&DeltaRecord) -> Result<Value, StandingProgramRuntimeError>,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    let rows = output.net_rows().map_err(|_| invalid_runtime_state())?;
    drop(output);
    if rows.is_empty() {
        return Ok(DeltaBatch::default());
    }
    let field = |name: &str| {
        schema
            .columns
            .iter()
            .find(|column| column.name == name)
            .ok_or_else(invalid_runtime_state)
    };
    let primary = match hidden {
        Some(column) => column,
        None => field(&top_k.order_output_column_id)?,
    };
    let mut values = output::OutputColumnBuilder::new(primary, rows.len())?;
    for row in &rows {
        values.push(&metric(row)?)?;
    }
    let mut columns = vec![values.finish()?];
    if let Some(name) = &top_k.tie_breaker_output_column_id {
        let mut keys = output::OutputColumnBuilder::new(field(name)?, rows.len())?;
        // Window keys follow primary-key order, not SELECT-list order.
        let position = schema.primary_key.iter().position(|id| id == name);
        for row in &rows {
            let key = match row.key.as_json() {
                Value::Array(parts) => position
                    .and_then(|i| parts.get(i))
                    .ok_or_else(invalid_runtime_state)?,
                Value::Object(parts) => parts.get(name).ok_or_else(invalid_runtime_state)?,
                scalar => scalar,
            };
            keys.push(key)?;
        }
        columns.push(keys.finish()?);
    }
    let fields = columns
        .iter()
        .enumerate()
        .map(|(i, column)| {
            // NullsMax: DESC NULLS FIRST for the metric only. The optional
            // secondary key is always ASC NULLS LAST.
            let descending = i == 0 && top_k.descending;
            SortField::new_with_options(
                column.data_type().clone(),
                arrow::compute::SortOptions {
                    descending,
                    nulls_first: descending,
                },
            )
        })
        .collect();
    let converter = RowConverter::new(fields).map_err(|_| invalid_runtime_state())?;
    let encoded = converter
        .convert_columns(&columns)
        .map_err(|_| invalid_runtime_state())?;
    drop(columns);
    let mut order: Vec<_> = (0..rows.len()).collect();
    order.sort_by(|&a, &b| {
        encoded.row(a).cmp(&encoded.row(b)).then_with(|| {
            canonical_json(rows[a].key.as_json()).cmp(&canonical_json(rows[b].key.as_json()))
        })
    });
    let published = DeltaBatch::from_records(
        order
            .into_iter()
            .skip(top_k.offset)
            .take(top_k.limit)
            .map(|index| rows[index].clone()),
    );
    validate_published_output(&published)?;
    Ok(published)
}

fn filter_project_top_k_record_value(
    record: &DeltaRecord,
    top_k: &SupportedTopKPlan,
    plan: &SupportedFilterProjectPlan,
) -> Result<Value, StandingProgramRuntimeError> {
    if top_k.order_input_column_id.is_some() {
        return record
            .value
            .as_json()
            .as_object()
            .and_then(|value| value.get(filter_project_hidden_order_value_key()))
            .cloned()
            .ok_or_else(invalid_runtime_state);
    }
    if top_k.order_output_column_id == plan.output_key_column_id {
        return Ok(record.key.as_json().clone());
    }
    if plan
        .value_columns
        .iter()
        .any(|column| column.output_column_id == top_k.order_output_column_id)
    {
        return record
            .value
            .as_json()
            .as_object()
            .and_then(|value| value.get(&top_k.order_output_column_id))
            .cloned()
            .ok_or_else(invalid_runtime_state);
    }
    Err(invalid_runtime_state())
}

fn strip_filter_project_hidden_order_value(
    output: DeltaBatch,
    plan: &SupportedFilterProjectPlan,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if plan
        .top_k
        .as_ref()
        .is_none_or(|top_k| top_k.order_input_column_id.is_none())
    {
        return Ok(output);
    }
    let records = output
        .records()
        .iter()
        .map(|record| {
            let mut value = record
                .value
                .as_json()
                .as_object()
                .cloned()
                .ok_or_else(invalid_runtime_state)?;
            value.remove(filter_project_hidden_order_value_key());
            Ok(DeltaRecord::new(
                record.key.clone(),
                DeltaValue::from_json(Value::Object(value)),
                record.weight,
            ))
        })
        .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?;
    Ok(DeltaBatch::from_records(records))
}

fn filter_project_hidden_order_value_key() -> &'static str {
    "__velorix_hidden_order_value"
}

fn latest_top_k_record_value(
    record: &DeltaRecord,
    top_k: &SupportedTopKPlan,
    plan: &SupportedLatestByKeyPlan,
) -> Result<Value, StandingProgramRuntimeError> {
    if top_k.order_output_column_id == plan.output_key_column_id {
        return Ok(record.key.as_json().clone());
    }
    if top_k.order_output_column_id == plan.output_value_column_id {
        return record
            .value
            .as_json()
            .as_object()
            .and_then(|value| value.get(&plan.output_value_column_id))
            .cloned()
            .ok_or_else(invalid_runtime_state);
    }
    Err(invalid_runtime_state())
}

fn compare_row_number_values(column: &RelationColumnV1, left: &Value, right: &Value) -> Ordering {
    match &column.physical_arrow_type {
        ArrowPhysicalTypeV1::Int8
        | ArrowPhysicalTypeV1::Int16
        | ArrowPhysicalTypeV1::Int32
        | ArrowPhysicalTypeV1::Int64
        | ArrowPhysicalTypeV1::Date32
        | ArrowPhysicalTypeV1::Time64Nanosecond
        | ArrowPhysicalTypeV1::TimestampNanosecond { .. } => left
            .as_i64()
            .and_then(|left| right.as_i64().map(|right| left.cmp(&right)))
            .unwrap_or(Ordering::Equal),
        ArrowPhysicalTypeV1::UInt8
        | ArrowPhysicalTypeV1::UInt16
        | ArrowPhysicalTypeV1::UInt32
        | ArrowPhysicalTypeV1::UInt64 => left
            .as_u64()
            .and_then(|left| right.as_u64().map(|right| left.cmp(&right)))
            .unwrap_or(Ordering::Equal),
        ArrowPhysicalTypeV1::Decimal128 { .. } => left
            .as_i64()
            .and_then(|left| right.as_i64().map(|right| left.cmp(&right)))
            .unwrap_or(Ordering::Equal),
        ArrowPhysicalTypeV1::Float32 | ArrowPhysicalTypeV1::Float64 => left
            .as_f64()
            .and_then(|left| right.as_f64().and_then(|right| left.partial_cmp(&right)))
            .unwrap_or(Ordering::Equal),
        ArrowPhysicalTypeV1::Utf8
        | ArrowPhysicalTypeV1::Utf8View
        | ArrowPhysicalTypeV1::LargeUtf8
        | ArrowPhysicalTypeV1::DictionaryUtf8 { .. }
        | ArrowPhysicalTypeV1::JsonUtf8 => left.as_str().cmp(&right.as_str()),
        ArrowPhysicalTypeV1::Boolean => left.as_bool().cmp(&right.as_bool()),
        ArrowPhysicalTypeV1::Binary
        | ArrowPhysicalTypeV1::FixedSizeBinary { .. }
        | ArrowPhysicalTypeV1::List { .. }
        | ArrowPhysicalTypeV1::Struct { .. }
        | ArrowPhysicalTypeV1::Map { .. } => canonical_json(left).cmp(&canonical_json(right)),
    }
}

fn validate_published_output(output: &DeltaBatch) -> Result<(), StandingProgramRuntimeError> {
    for row in output.net_rows().map_err(|_| invalid_runtime_state())? {
        if row.weight != 1 {
            return Err(invalid_runtime_state());
        }
    }
    Ok(())
}

fn project_aggregate_value(
    value: &serde_json::Map<String, Value>,
    aggregate: &SupportedAggregateOutput,
) -> Result<Value, StandingProgramRuntimeError> {
    match aggregate.function {
        LogicalPlanAggregateFunctionV1::ApproxQuantile { percentile } => {
            let state = value
                .get(&aggregate.output_column_id)
                .ok_or_else(invalid_runtime_state)?;
            single_key_aggregate::project_approx_quantile(state, percentile)
        }
        LogicalPlanAggregateFunctionV1::ArgMax { .. } => {
            match value.get(&aggregate.output_column_id) {
                Some(Value::Array(values)) => single_key_aggregate::project_arg_max(values),
                Some(projected) => Ok(projected.clone()),
                None => Err(invalid_runtime_state()),
            }
        }
        LogicalPlanAggregateFunctionV1::Sum => {
            if value.contains_key(left_join_group_row_count_key())
                && value
                    .get(&sum_qualifying_count_key(&aggregate.output_column_id))
                    .and_then(Value::as_i64)
                    .is_none()
            {
                return Err(invalid_runtime_state());
            }
            if let Some(state) = value
                .get(&aggregate.output_column_id)
                .and_then(Value::as_object)
            {
                let count = state
                    .get("count")
                    .and_then(Value::as_i64)
                    .ok_or_else(invalid_runtime_state)?;
                if count < 0 {
                    return Err(invalid_runtime_state());
                }
                return if count == 0 {
                    Ok(Value::Null)
                } else {
                    state.get("sum").cloned().ok_or_else(invalid_runtime_state)
                };
            }
            let qualifying_count = if let Some(count) = value
                .get(&single_key_sum_qualifying_count_key(
                    &aggregate.output_column_id,
                ))
                .and_then(Value::as_i64)
            {
                Some(count)
            } else if value.contains_key(left_join_group_row_count_key()) {
                Some(
                    value
                        .get(&sum_qualifying_count_key(&aggregate.output_column_id))
                        .and_then(Value::as_i64)
                        .ok_or_else(invalid_runtime_state)?,
                )
            } else {
                None
            };
            if let Some(qualifying_count) = qualifying_count {
                if qualifying_count == 0 {
                    return Ok(Value::Null);
                }
                if qualifying_count < 0 {
                    return Err(invalid_runtime_state());
                }
            }
            value
                .get(aggregate.output_column_id.as_str())
                .or_else(|| value.get("sum"))
                .cloned()
                .ok_or_else(invalid_runtime_state)
        }
        LogicalPlanAggregateFunctionV1::Count => value
            .get(aggregate.output_column_id.as_str())
            .or_else(|| value.get("count"))
            .cloned()
            .ok_or_else(invalid_runtime_state),
        LogicalPlanAggregateFunctionV1::PercentileDisc { percentile }
        | LogicalPlanAggregateFunctionV1::PercentileCont { percentile } => {
            // Idempotent projection: a multiset array is ranked, while an
            // already-projected scalar (e.g. when HAVING re-projects the
            // published output) passes through unchanged.
            match value.get(aggregate.output_column_id.as_str()) {
                Some(Value::Array(multiset)) => {
                    percentile_value(multiset, percentile, aggregate.function)
                }
                Some(projected) => Ok(projected.clone()),
                None => value
                    .get("median_disc")
                    .or_else(|| value.get("q1_cont"))
                    .or_else(|| value.get("median"))
                    .cloned()
                    .ok_or_else(invalid_runtime_state),
            }
        }
        LogicalPlanAggregateFunctionV1::CountDistinct => {
            if let Some(values) = value
                .get(aggregate.output_column_id.as_str())
                .and_then(Value::as_array)
            {
                return Ok(Value::Number(JsonNumber::from(values.len() as i64)));
            }
            if let Some(values) = value.get("values").and_then(Value::as_array) {
                return Ok(Value::Number(JsonNumber::from(values.len() as i64)));
            }
            value
                .get(aggregate.output_column_id.as_str())
                .cloned()
                .ok_or_else(invalid_runtime_state)
        }
        LogicalPlanAggregateFunctionV1::Avg => {
            if let Some(projected) = value.get(aggregate.output_column_id.as_str()) {
                if let Some(avg) = project_filtered_avg_value(projected)? {
                    return Ok(avg);
                }
                return Ok(projected.clone());
            }
            let sum = aggregate_sum_as_f64(value.get("sum").ok_or_else(invalid_runtime_state)?)?;
            let count = value
                .get("count")
                .and_then(Value::as_i64)
                .ok_or_else(invalid_runtime_state)?;
            if count == 0 {
                return Ok(Value::Null);
            }
            let avg = sum / count as f64;
            JsonNumber::from_f64(avg)
                .map(Value::Number)
                .ok_or_else(invalid_runtime_state)
        }
        LogicalPlanAggregateFunctionV1::Min => {
            if let Some(values) = value
                .get(aggregate.output_column_id.as_str())
                .and_then(Value::as_array)
            {
                return multiset_i64_extreme(values, false);
            }
            value
                .get(aggregate.output_column_id.as_str())
                .or_else(|| value.get("min"))
                .cloned()
                .ok_or_else(invalid_runtime_state)
        }
        LogicalPlanAggregateFunctionV1::Max => {
            if let Some(values) = value
                .get(aggregate.output_column_id.as_str())
                .and_then(Value::as_array)
            {
                return multiset_i64_extreme(values, true);
            }
            value
                .get(aggregate.output_column_id.as_str())
                .or_else(|| value.get("max"))
                .cloned()
                .ok_or_else(invalid_runtime_state)
        }
    }
}

/// Projects aggregate delta records onto their published output columns:
/// engine-canonical keys (`sum`, `count`, `min`, `max`, `values`) are
/// rewritten to the plan's `output_column_id` names, so the published
/// contract exactly matches the public output schema. Without this, an
/// aliased aggregate (e.g. `sum(score) as total`) would publish `{sum, count}`
/// keys that a consumer cannot map to its input columns.
pub(crate) fn project_aggregate_delta_outputs(
    delta: DeltaBatch,
    aggregate_outputs: &[SupportedAggregateOutput],
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    let rows = delta.net_rows().map_err(|_| invalid_runtime_state())?;
    let mut records = Vec::with_capacity(rows.len());
    for row in rows {
        let value = row
            .value
            .as_json()
            .as_object()
            .ok_or_else(invalid_runtime_state)?;
        let mut projected = Map::new();
        for aggregate in aggregate_outputs {
            projected.insert(
                aggregate.output_column_id.clone(),
                project_aggregate_value(value, aggregate)?,
            );
        }
        records.push(DeltaRecord::new(
            row.key,
            DeltaValue::from_json(Value::Object(projected)),
            row.weight,
        ));
    }
    Ok(DeltaBatch::from_records(records))
}

fn project_filtered_avg_value(value: &Value) -> Result<Option<Value>, StandingProgramRuntimeError> {
    let Some(value) = value.as_object() else {
        return Ok(None);
    };
    if value.get("kind").and_then(Value::as_str) == Some(FILTERED_INTEGER_AVG_STATE_KIND) {
        let sum = parse_canonical_i128_json(value.get("sum").ok_or_else(invalid_runtime_state)?)?;
        let count =
            parse_canonical_i128_json(value.get("count").ok_or_else(invalid_runtime_state)?)?;
        if count < 0 || (count == 0 && sum != 0) {
            return Err(invalid_runtime_state());
        }
        if count == 0 {
            return Ok(Some(Value::Null));
        }
        return JsonNumber::from_f64(exact_integer_avg::exact_integer_avg(sum, count))
            .map(Value::Number)
            .map(Some)
            .ok_or_else(invalid_runtime_state);
    }
    let Some(sum) = value.get("sum").and_then(Value::as_f64) else {
        return Ok(None);
    };
    let count = value
        .get("count")
        .and_then(Value::as_i64)
        .ok_or_else(invalid_runtime_state)?;
    if count == 0 {
        return Ok(Some(Value::Null));
    }
    JsonNumber::from_f64(sum / count as f64)
        .map(Value::Number)
        .map(Some)
        .ok_or_else(invalid_runtime_state)
}

fn multiset_i64_extreme(values: &[Value], max: bool) -> Result<Value, StandingProgramRuntimeError> {
    let mut selected: Option<Value> = None;
    for entry in values {
        let entry = entry.as_object().ok_or_else(invalid_runtime_state)?;
        let weight = entry
            .get("weight")
            .and_then(Value::as_i64)
            .ok_or_else(invalid_runtime_state)?;
        if weight <= 0 {
            continue;
        }
        let candidate = entry.get("value").ok_or_else(invalid_runtime_state)?;
        let candidate_number = aggregate_sum_as_f64(candidate)?;
        let replace = match selected.as_ref() {
            Some(current) => {
                let ordering = match (candidate.as_i64(), current.as_i64()) {
                    (Some(left), Some(right)) => left.cmp(&right),
                    _ => candidate_number.total_cmp(&aggregate_sum_as_f64(current)?),
                };
                if max {
                    ordering.is_gt()
                } else {
                    ordering.is_lt()
                }
            }
            None => true,
        };
        if replace {
            selected = Some(candidate.clone());
        }
    }
    Ok(selected.unwrap_or(Value::Null))
}

fn aggregate_sum_as_f64(value: &Value) -> Result<f64, StandingProgramRuntimeError> {
    if let Some(value) = value.as_i64() {
        return Ok(value as f64);
    }
    value
        .as_f64()
        .or_else(|| value.as_str().and_then(|value| value.parse::<f64>().ok()))
        .filter(|value| value.is_finite())
        .ok_or_else(invalid_runtime_state)
}

fn validate_nonconstant_checkpoint_identity(
    checkpoint: &RuntimeCheckpoint,
) -> Result<(), StandingProgramRuntimeError> {
    checkpoint.validate_identity(&checkpoint.identity)?;
    if checkpoint
        .causal_cut
        .as_ref()
        .is_some_and(|cut| cut.no_input.is_some())
    {
        return Err(invalid_checkpoint());
    }
    Ok(())
}

fn invalid_checkpoint() -> StandingProgramRuntimeError {
    StandingProgramRuntimeError::InvalidProgramIdentity {
        field: "generic_checkpoint_payload",
    }
}

fn legacy_single_key_checkpoint_requires_replay() -> StandingProgramRuntimeError {
    StandingProgramRuntimeError::InvalidProgramIdentityDynamic {
        field: "generic_checkpoint_payload:legacy_single_key_group_counts_missing".into(),
    }
}

fn invalid_runtime_state() -> StandingProgramRuntimeError {
    StandingProgramRuntimeError::InvalidProgramIdentity {
        field: "generic_runtime_state",
    }
}

fn checkpoint_kind(checkpoint: &RuntimeCheckpoint) -> Option<String> {
    checkpoint
        .state_payload
        .as_ref()?
        .payload
        .field("runtime_kind")
        .ok()
        .flatten()
}
fn checkpoint_has_join_payload(c: &RuntimeCheckpoint) -> bool {
    matches!(
        checkpoint_kind(c).as_deref(),
        Some(JOIN_RUNTIME_KIND | JOIN_COMMON_DAG_REFERENCE_RUNTIME_KIND)
    )
}
fn checkpoint_has_three_input_join_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref() == Some(three_input_join::THREE_INPUT_JOIN_RUNTIME_KIND)
}
fn checkpoint_has_cross_join_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref() == Some(cross_join::CROSS_JOIN_RUNTIME_KIND)
}
fn checkpoint_has_temporal_join_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref() == Some(temporal_join::TEMPORAL_JOIN_RUNTIME_KIND)
}
fn checkpoint_has_recursive_fixpoint_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref() == Some(recursive_fixpoint::RECURSIVE_FIXPOINT_RUNTIME_KIND)
}
fn checkpoint_has_interval_join_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref() == Some(interval_join::INTERVAL_JOIN_RUNTIME_KIND)
}
fn checkpoint_has_semi_anti_join_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref() == Some(semi_anti_join::SEMI_ANTI_JOIN_RUNTIME_KIND)
}
fn checkpoint_has_common_dag_reference_join_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref() == Some(JOIN_COMMON_DAG_REFERENCE_RUNTIME_KIND)
}
fn checkpoint_has_single_key_sum_count_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref() == Some(SINGLE_KEY_SUM_COUNT_RUNTIME_KIND)
}
fn checkpoint_has_filter_project_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref() == Some(FILTER_PROJECT_RUNTIME_KIND)
}
fn checkpoint_has_analytic_frame_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref() == Some(analytic_window_frame::ANALYTIC_FRAME_RUNTIME_KIND)
}
fn checkpoint_has_scalar_aggregate_filter_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref()
        == Some(scalar_aggregate_filter::SCALAR_AGGREGATE_FILTER_RUNTIME_KIND)
}
fn checkpoint_has_tumbling_window_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref() == Some(TUMBLING_WINDOW_RUNTIME_KIND)
}
fn checkpoint_has_latest_by_key_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref() == Some(LATEST_BY_KEY_RUNTIME_KIND)
}
fn checkpoint_has_analytic_row_number_payload(c: &RuntimeCheckpoint) -> bool {
    checkpoint_kind(c).as_deref() == Some(ANALYTIC_ROW_NUMBER_RUNTIME_KIND)
}
fn sql_equality_key(value: &Value) -> String {
    velorix_core::delta::encode_sql_kv_ordered(value, &Value::Null)
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn canonical_json(value: &Value) -> String {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
            serde_json::to_string(value).expect("serializing JSON scalar cannot fail")
        }
        Value::Array(values) => {
            let items = values.iter().map(canonical_json).collect::<Vec<_>>();
            format!("[{}]", items.join(","))
        }
        Value::Object(object) => {
            let mut fields = object.iter().collect::<Vec<_>>();
            fields.sort_by(|left, right| left.0.cmp(right.0));
            let items = fields
                .into_iter()
                .map(|(key, value)| {
                    format!(
                        "{}:{}",
                        serde_json::to_string(key)
                            .expect("serializing JSON object key cannot fail"),
                        canonical_json(value)
                    )
                })
                .collect::<Vec<_>>();
            format!("{{{}}}", items.join(","))
        }
    }
}

/// Phase 8.2: exact percentile selection over the sorted value multiset.
/// `percentile_disc` returns the input value at the discrete rank
/// `ceil(p * N)`; `percentile_cont` linearly interpolates between the two
/// values bracketing `p * (N - 1)` and returns a Float64. Both are exact
/// for the admitted multiset; retractions adjust multiplicities only.
fn percentile_value(
    values: &[Value],
    percentile: f64,
    function: LogicalPlanAggregateFunctionV1,
) -> Result<Value, StandingProgramRuntimeError> {
    let mut entries = Vec::with_capacity(values.len());
    for entry in values {
        let entry = entry.as_object().ok_or_else(invalid_runtime_state)?;
        let weight = entry
            .get("weight")
            .and_then(Value::as_i64)
            .ok_or_else(invalid_runtime_state)?;
        if weight <= 0 {
            continue;
        }
        let candidate = entry
            .get("value")
            .and_then(Value::as_i64)
            .ok_or_else(invalid_runtime_state)?;
        entries.push((candidate as u64, i128::from(weight)));
    }
    let total: i128 = entries.iter().map(|(_, weight)| weight).sum();
    if total == 0 {
        return Ok(Value::Null);
    }
    match function {
        LogicalPlanAggregateFunctionV1::PercentileDisc { .. } => {
            entries.sort_unstable_by_key(|(bits, _)| *bits as i64);
            let mut remaining = exact_percentile::discrete_rank(total, percentile)
                .ok_or_else(invalid_runtime_state)?;
            for (bits, weight) in entries {
                remaining -= weight;
                if remaining <= 0 {
                    return Ok(Value::from(bits as i64));
                }
            }
            Err(invalid_runtime_state())
        }
        LogicalPlanAggregateFunctionV1::PercentileCont { .. } => {
            // Avoid both signed subtraction overflow and premature endpoint rounding.
            match exact_percentile::percentile(
                &mut entries,
                total,
                RuntimeScalarTypeV1::Int64,
                percentile.to_bits(),
                false,
            ) {
                Ok(RuntimeScalarValue::Float64(value)) => Ok(Value::from(value)),
                _ => Err(invalid_runtime_state()),
            }
        }
        _ => Err(invalid_runtime_state()),
    }
}

#[test]
fn percentile_extreme_signed_endpoints_and_large_multiplicities() {
    for weight in [1, i64::MAX] {
        let entries = [
            serde_json::json!({"value": i64::MAX, "weight": weight}),
            serde_json::json!({"value": i64::MIN, "weight": weight}),
        ];
        let cont = LogicalPlanAggregateFunctionV1::PercentileCont { percentile: 0.5 };
        assert_eq!(
            percentile_value(&entries, 0.5, cont).unwrap(),
            Value::from(-0.5)
        );
        let disc = LogicalPlanAggregateFunctionV1::PercentileDisc { percentile: 0.5 };
        assert_eq!(
            percentile_value(&entries, 0.5, disc).unwrap(),
            Value::from(i64::MIN)
        );
    }
}

/// Recovers already-materialized bag output from its compact,
/// integrity-checked checkpoint for durable publication and consumer bootstrap.
pub fn bag_checkpoint_published_output(
    checkpoint: &RuntimeCheckpoint,
) -> Result<Option<DeltaBatch>, StandingProgramRuntimeError> {
    bag_checkpoint_published_output_with_limits(checkpoint, RuntimeResourceLimits::default())
}

/// Extract an already-attested NativeDag output for checkpoint publication.
/// This does not validate source/output equivalence; restart and read fallback
/// must use full restore. Call only from a trusted publication context.
pub fn native_dag_checkpoint_publication_output_with_limits(
    checkpoint: &RuntimeCheckpoint,
    limits: RuntimeResourceLimits,
) -> Result<DeltaBatch, StandingProgramRuntimeError> {
    if checkpoint
        .state_payload
        .as_ref()
        .and_then(|p| p.payload.field::<String>("runtime_kind").ok().flatten())
        .is_some_and(|k| k == temporal_join::TEMPORAL_JOIN_RUNTIME_KIND)
    {
        let (schema, batches) =
            temporal_join::TemporalJoinRuntime::checkpoint_published_output_batches(
                checkpoint, limits,
            )?;
        let mut records = Vec::new();
        for (rb, weights) in &batches {
            if rb.num_rows() == 0 {
                continue;
            }
            records.extend(native_dag_output_slice_to_delta(
                &schema,
                rb,
                weights,
                0,
                rb.num_rows(),
            )?);
        }
        return Ok(DeltaBatch::from_records(records));
    }
    native_dag_runtime::NativeDagRuntime::checkpoint_published_output(checkpoint, limits)
}

pub type NativeDagOutputBatches = (
    RelationSchema,
    Vec<(arrow::record_batch::RecordBatch, arrow::array::Int64Array)>,
);

pub fn native_dag_checkpoint_output_batches_with_limits(
    checkpoint: &RuntimeCheckpoint,
    limits: RuntimeResourceLimits,
) -> Result<NativeDagOutputBatches, StandingProgramRuntimeError> {
    if checkpoint
        .state_payload
        .as_ref()
        .and_then(|p| p.payload.field::<String>("runtime_kind").ok().flatten())
        .is_some_and(|k| k == temporal_join::TEMPORAL_JOIN_RUNTIME_KIND)
    {
        return temporal_join::TemporalJoinRuntime::checkpoint_published_output_batches(
            checkpoint, limits,
        );
    }
    let (schema, changes) =
        native_dag_runtime::NativeDagRuntime::checkpoint_published_output_batches(
            checkpoint, limits,
        )?;
    Ok((
        schema,
        changes
            .into_iter()
            .map(|change| (change.rows, change.weights))
            .collect(),
    ))
}

/// Extracts output batches directly from a live `NativeDagRuntime` or
/// `TemporalJoinRuntime` without JSON conversion or checkpoint decompression.
pub fn native_dag_live_output_batches(
    runtime: &dyn StandingProgramRuntime,
) -> Option<Result<NativeDagOutputBatches, StandingProgramRuntimeError>> {
    let any = runtime.as_any()?;
    if let Some(native) = any.downcast_ref::<native_dag_runtime::NativeDagRuntime>() {
        return Some(
            native
                .live_output_change_batches()
                .map(|(schema, changes)| {
                    (
                        schema,
                        changes
                            .into_iter()
                            .map(|change| (change.rows, change.weights))
                            .collect(),
                    )
                }),
        );
    }
    if let Some(temporal) = any.downcast_ref::<temporal_join::TemporalJoinRuntime>() {
        return Some(temporal.live_output_change_batches());
    }
    None
}

pub fn native_dag_output_slice_to_delta(
    schema: &RelationSchema,
    batch: &arrow::record_batch::RecordBatch,
    weights: &arrow::array::Int64Array,
    start_row: usize,
    row_count: usize,
) -> Result<Vec<velorix_core::delta::DeltaRecord>, StandingProgramRuntimeError> {
    native_dag_runtime::NativeDagRuntime::output_slice_to_delta(
        schema, batch, weights, start_row, row_count,
    )
}

pub fn bag_checkpoint_published_output_with_limits(
    checkpoint: &RuntimeCheckpoint,
    limits: RuntimeResourceLimits,
) -> Result<Option<DeltaBatch>, StandingProgramRuntimeError> {
    limits.validate()?;
    let payload = checkpoint.state_payload.as_ref().and_then(|payload| {
        payload
            .payload
            .project(&["runtime_kind", "plan", "output_schema", "published_output"])
            .ok()
    });
    let kind = payload
        .as_ref()
        .and_then(|payload| payload.get("runtime_kind"))
        .and_then(Value::as_str)
        .map(str::to_string);
    reject_removed_runtime_kind(kind.as_deref())?;
    if kind.as_deref() == Some("typed_join_project_v1") {
        return two_input_join::TypedJoinProjectRuntime::restore_with_limits(
            checkpoint.clone(),
            limits,
        )
        .map(|runtime| Some(runtime.materialized_delta()));
    }
    if checkpoint.checkpoint_codec_identity
        == datafusion_scalar_expr::DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1
    {
        return datafusion_scalar_expr::DataFusionStatelessRuntime::restore(checkpoint.clone())
            .and_then(|runtime| runtime.materialized_delta())
            .map(Some);
    }
    if kind.as_deref() == Some(native_dag_runtime::RUNTIME_KIND) {
        return native_dag_runtime::NativeDagRuntime::restore_with_limits(
            checkpoint.clone(),
            limits,
        )
        .and_then(|runtime| runtime.materialized_delta())
        .map(Some);
    }
    if kind.as_deref() == Some(set_ops::RUNTIME_KIND) {
        return set_ops::SetOpsRuntime::restore_with_limits(checkpoint.clone(), limits)
            .map(|runtime| Some(runtime.into_materialized_delta()));
    }
    if kind.as_deref() == Some(analytic_window_frame::ORDERED_WINDOW_RUNTIME_KIND)
        && payload
            .as_ref()
            .and_then(|p| p.get("published_output"))
            .is_none()
    {
        if payload
            .as_ref()
            .and_then(|p| p.pointer("/plan/schema_version"))
            .and_then(Value::as_u64)
            .is_some_and(|version| version >= 2)
        {
            return analytic_window_frame::OrderedWindowRuntime::restore_with_limits(
                checkpoint.clone(),
                limits,
            )
            .map(|runtime| Some(runtime.into_materialized_delta()));
        }
        return Ok(None);
    }
    // Every other family publishes its checkpoint `published_output` directly.
    // A payload that does not bind a valid schema/batch keeps the silent legacy
    // JSON path instead of turning the validation failure into an error.
    Ok(generic_checkpoint_published_output(payload.as_ref()))
}

pub fn ordered_window_checkpoint_published_output_with_limits(
    checkpoint: &RuntimeCheckpoint,
    limits: RuntimeResourceLimits,
) -> Result<Option<DeltaBatch>, StandingProgramRuntimeError> {
    limits.validate()?;
    let payload = checkpoint.state_payload.as_ref().and_then(|payload| {
        payload
            .payload
            .project(&["runtime_kind", "published_output"])
            .ok()
    });
    let is_ordered_v2 = payload
        .as_ref()
        .and_then(|p| p.get("runtime_kind"))
        .and_then(Value::as_str)
        == Some(analytic_window_frame::ORDERED_WINDOW_RUNTIME_KIND)
        && payload
            .as_ref()
            .and_then(|p| p.get("published_output"))
            .is_none();
    if !is_ordered_v2 {
        return Ok(None);
    }
    analytic_window_frame::OrderedWindowRuntime::restore_with_limits(checkpoint.clone(), limits)
        .map(|runtime| Some(runtime.into_materialized_delta()))
}

/// The generic extraction rule shared by every non-specialized family: a
/// checkpoint state payload that binds an `output_schema` and a positive-weight
/// `published_output` yields that output for native Arrow publication. Any
/// schema or batch validation failure returns `None` so the legacy JSON path is
/// used.
fn generic_checkpoint_published_output(payload: Option<&Value>) -> Option<DeltaBatch> {
    let payload = payload?;
    match payload.get("runtime_kind").and_then(Value::as_str)? {
        "single_key_sum_count" => {}
        "ordered_window"
            if payload
                .pointer("/plan/schema_version")
                .and_then(Value::as_u64)
                .is_some_and(|version| version >= 2) => {}
        // ordered_window v1 stores a scalar key in the legacy key-first layout.
        _ => return None,
    }
    let schema: RelationSchema =
        serde_json::from_value(payload.get("output_schema")?.clone()).ok()?;
    if schema.columns.is_empty() || schema.schema_fingerprint.is_empty() {
        return None;
    }
    let output: DeltaBatch =
        serde_json::from_value(payload.get("published_output")?.clone()).ok()?;
    // Native publication chunks the consolidated rows; retractions (negative
    // net weight) and overflow cannot be represented and fall back to JSON.
    let rows = output.net_rows().ok()?;
    if rows.iter().any(|row| row.weight <= 0) {
        return None;
    }
    Some(output)
}

/// Converts a validated stored page of at most 512 logical BAG rows.
/// The metadata-bound schema is explicit; no retained checkpoint is decoded.
/// Records must have positive weights and strictly increasing (key, value)
/// order. A weighted pair may occur independently in adjacent stored pages.
pub fn materialized_bag_canonical_batch(
    schema: &RelationSchema,
    rows: &DeltaBatch,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    output::materialized_bag_canonical_batch(schema, rows)
}

pub fn materialized_bag_canonical_batch_with_limit(
    schema: &RelationSchema,
    rows: &DeltaBatch,
    max_rows: usize,
) -> Result<RecordBatch, StandingProgramRuntimeError> {
    output::materialized_bag_canonical_batch_with_limit(schema, rows, max_rows)
}

pub fn materialized_delta_to_page_with_checkpoint(
    schema: &RelationSchema,
    output: &DeltaBatch,
    view: ScopedViewId,
    epoch: u64,
    page: SnapshotPageRequest,
    aggregates: Option<&[SupportedAggregateOutput]>,
    checkpoint: &RuntimeCheckpoint,
) -> Result<MaterializedViewPage, StandingProgramRuntimeError> {
    let payload = checkpoint
        .state_payload
        .as_ref()
        .map(|state| state.payload.project(&["runtime_kind", "plan"]))
        .transpose()
        .map_err(|_| invalid_checkpoint())?;
    materialized_delta_to_page_with_payload(
        schema,
        output,
        view,
        epoch,
        page,
        aggregates,
        payload.as_ref(),
    )
}

/// Convert bounded output using a checkpoint payload parsed once by the caller.
/// The conversion uses only runtime kind and projection metadata; it does not
/// restore or mutate the checkpoint's runtime state.
pub fn materialized_delta_to_page_with_payload(
    schema: &RelationSchema,
    output: &DeltaBatch,
    view: ScopedViewId,
    epoch: u64,
    page: SnapshotPageRequest,
    aggregates: Option<&[SupportedAggregateOutput]>,
    payload: Option<&Value>,
) -> Result<MaterializedViewPage, StandingProgramRuntimeError> {
    let kind = payload
        .as_ref()
        .and_then(|state| state.get("runtime_kind"))
        .and_then(Value::as_str);
    reject_removed_runtime_kind(kind)?;
    let ordered = if kind == Some("ordered_window") {
        Some(
            serde_json::from_value::<velorix_core::view_plan::SupportedOrderedWindowPlanV1>(
                payload
                    .as_ref()
                    .and_then(|state| state.get("plan"))
                    .cloned()
                    .ok_or_else(invalid_checkpoint)?,
            )
            .map_err(|_| invalid_checkpoint())?,
        )
    } else {
        None
    };
    if ordered
        .as_ref()
        .is_some_and(|plan| !matches!(plan.schema_version, 1..=3))
    {
        return Err(invalid_checkpoint());
    }
    if matches!(kind, Some(set_ops::RUNTIME_KIND | "typed_join_project_v1"))
        || (kind == Some(native_dag_runtime::RUNTIME_KIND)
            && schema.columns.iter().any(|column| {
                matches!(column.data_type, SqlDataType::Timestamp { timezone: None })
            }))
        || ordered
            .as_ref()
            .is_some_and(|plan| plan.schema_version >= 2)
    {
        let (batch, next_page_token) =
            output::materialized_bag_delta_page_batch(schema, output, epoch, page)?;
        return Ok(MaterializedViewPage {
            view,
            logical_epoch: epoch,
            schema_fingerprint: schema.schema_fingerprint.clone(),
            batches: vec![batch],
            next_page_token,
        });
    }
    if let Some(plan) = ordered {
        // Legacy v1 stores a scalar key separately from named values, while
        // SELECT may place that key anywhere in the published schema.
        let mut key_first = schema.clone();
        let index = key_first
            .columns
            .iter()
            .position(|column| column.name == plan.output_key_column_id)
            .ok_or_else(invalid_checkpoint)?;
        let key = key_first.columns.remove(index);
        key_first.columns.insert(0, key);
        let (batch, next_page_token) =
            materialized_generic_delta_page_batch(&key_first, output, epoch, page)?;
        let indices = schema
            .columns
            .iter()
            .map(|column| {
                batch
                    .schema()
                    .index_of(&column.name)
                    .map_err(|_| invalid_runtime_state())
            })
            .collect::<Result<Vec<_>, _>>()?;
        let batch = batch
            .project(&indices)
            .map_err(|_| invalid_runtime_state())?;
        return Ok(MaterializedViewPage {
            view,
            logical_epoch: epoch,
            schema_fingerprint: schema.schema_fingerprint.clone(),
            batches: vec![batch],
            next_page_token,
        });
    }
    if kind == Some(TUMBLING_WINDOW_RUNTIME_KIND) {
        let (batch, next_page_token) = materialized_tumbling_delta_page_batch(
            schema,
            output,
            aggregates.ok_or_else(invalid_checkpoint)?,
            epoch,
            page,
        )?;
        return Ok(MaterializedViewPage {
            view,
            logical_epoch: epoch,
            schema_fingerprint: schema.schema_fingerprint.clone(),
            batches: vec![batch],
            next_page_token,
        });
    }
    materialized_delta_to_page(schema, output, view, epoch, page, aggregates)
}

#[cfg(test)]
mod filtered_integer_avg_tests {
    use super::*;

    #[test]
    fn exact_integer_avg_updates_retractions_and_rejects_invalid_states() {
        let mut row = Map::new();
        ensure_filtered_integer_avg_state(&mut row, "mean").unwrap();
        assert_eq!(
            project_filtered_avg_value(&row["mean"]).unwrap(),
            Some(Value::Null)
        );
        for value in [9_007_199_254_740_992_i128, 1, -9_007_199_254_740_992] {
            update_filtered_integer_avg_value(&mut row, "mean", value, 1).unwrap();
        }
        let output = project_filtered_avg_value(&row["mean"]).unwrap().unwrap();
        assert_eq!(
            output.as_f64().unwrap().to_bits(),
            (1.0_f64 / 3.0).to_bits()
        );
        update_filtered_integer_avg_value(&mut row, "mean", 1, -1).unwrap();
        update_filtered_integer_avg_value(&mut row, "mean", 3, 1).unwrap();
        assert_eq!(
            project_filtered_avg_value(&row["mean"])
                .unwrap()
                .unwrap()
                .as_f64(),
            Some(1.0)
        );
        assert!(validate_filtered_integer_avg_state(&row["mean"]).is_ok());
        for bad in [
            serde_json::json!({"sum":0.0,"count":3}),
            serde_json::json!({"kind":FILTERED_INTEGER_AVG_STATE_KIND,"sum":"01","count":"1"}),
            serde_json::json!({"kind":FILTERED_INTEGER_AVG_STATE_KIND,"sum":"1","count":"0"}),
            serde_json::json!({"kind":FILTERED_INTEGER_AVG_STATE_KIND,"sum":"0","count":"-1"}),
        ] {
            assert!(validate_filtered_integer_avg_state(&bad).is_err(), "{bad}");
        }
        assert!(
            validate_filtered_float_avg_state(&serde_json::json!({"sum":3.5,"count":2})).is_ok()
        );
        for zero in [0.0_f64, -0.0] {
            assert!(
                validate_filtered_float_avg_state(&serde_json::json!({"sum":zero,"count":0}))
                    .is_ok()
            );
        }
        assert!(
            validate_filtered_float_avg_state(&serde_json::json!({"sum":0.5,"count":0})).is_err()
        );
    }

    #[test]
    fn exact_integer_avg_rounding_and_all_integer_widths() {
        let mut row = Map::new();
        ensure_filtered_integer_avg_state(&mut row, "mean").unwrap();
        for value in [9_007_199_254_740_992_i128, 1, 0] {
            update_filtered_integer_avg_value(&mut row, "mean", value, 1).unwrap();
        }
        assert_eq!(
            project_filtered_avg_value(&row["mean"])
                .unwrap()
                .unwrap()
                .as_f64(),
            Some(3_002_399_751_580_331.0)
        );
        assert_eq!(
            json_i128_integer(&Value::from(u64::MAX)).unwrap(),
            i128::from(u64::MAX)
        );
        for ty in [
            RuntimeScalarTypeV1::Int8,
            RuntimeScalarTypeV1::Int16,
            RuntimeScalarTypeV1::Int32,
            RuntimeScalarTypeV1::Int64,
            RuntimeScalarTypeV1::UInt8,
            RuntimeScalarTypeV1::UInt16,
            RuntimeScalarTypeV1::UInt32,
            RuntimeScalarTypeV1::UInt64,
        ] {
            assert!(is_integer_scalar_type(&ty));
        }
        for ty in [
            ArrowPhysicalTypeV1::Int8,
            ArrowPhysicalTypeV1::Int16,
            ArrowPhysicalTypeV1::Int32,
            ArrowPhysicalTypeV1::Int64,
            ArrowPhysicalTypeV1::UInt8,
            ArrowPhysicalTypeV1::UInt16,
            ArrowPhysicalTypeV1::UInt32,
            ArrowPhysicalTypeV1::UInt64,
        ] {
            assert!(is_integer_arrow_type(&ty));
        }
        assert!(!is_integer_scalar_type(&RuntimeScalarTypeV1::Float64));
        assert!(!is_integer_arrow_type(&ArrowPhysicalTypeV1::Float64));
    }
}
