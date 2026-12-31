use std::{
    collections::{BTreeSet, HashMap},
    future::Future,
    ops::ControlFlow,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use arrow::{
    array::{
        BinaryBuilder, BooleanArray, BooleanBuilder, Float64Array, Float64Builder, Int32Array,
        Int64Array, Int64Builder, LargeStringArray, ListBuilder, StringArray, StringBuilder,
        StringViewArray, UInt64Array,
    },
    compute::{and_kleene, filter_record_batch, kernels::cmp},
    datatypes::{DataType, Schema},
    record_batch::RecordBatch,
};
use datafusion::{
    catalog::{
        CatalogProvider, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList,
        TableProvider,
    },
    common::{
        config::{ConfigTimeZone, ExplainOptions as DataFusionExplainOptions, OptimizerOptions},
        tree_node::TreeNodeRecursion,
        ScalarValue, TableReference,
    },
    dataframe::DataFrame,
    datasource::{cte_worktable::CteWorkTable, DefaultTableSource, MemTable},
    error::DataFusionError,
    execution::{
        runtime_env::RuntimeEnvBuilder,
        session_state::{SessionState, SessionStateBuilder},
    },
    functions_table::generate_series::GenerateSeriesTable,
    logical_expr::{LogicalPlan, SubqueryAlias, TableSource},
    prelude::{SessionConfig, SessionContext},
    sql::parser::{DFParser, Statement as DFStatement},
    sql::sqlparser::{
        ast::{self, SetExpr, Statement, TableFactor, Visit, Visitor, With},
        dialect::GenericDialect,
        parser::Parser,
    },
};
use futures::TryStreamExt;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use velorix_core::query::{QueryBindValue, QueryError, QueryPolicy, QueryPolicyError};

pub const MATERIALIZED_VIEW_RUNTIME_NAME: &str = "velorix_materialized_view_runtime";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct QueryRuntimeLimits {
    planning_timeout_ms: Option<u64>,
    execution_timeout_ms: Option<u64>,
}

impl QueryRuntimeLimits {
    fn from_policy(policy: QueryPolicy) -> Self {
        Self {
            planning_timeout_ms: policy.planning_timeout_ms,
            execution_timeout_ms: policy.execution_timeout_ms,
        }
    }

    async fn run_planning<T, F>(&self, operation: F) -> Result<T, QueryError>
    where
        F: Future<Output = Result<T, QueryError>>,
    {
        let Some(timeout_ms) = self.planning_timeout_ms else {
            return operation.await;
        };

        run_with_timeout(
            timeout_ms,
            |timeout_ms| QueryPolicyError::PlanningTimeout { timeout_ms },
            operation,
        )
        .await
    }

    async fn run_execution<T, F>(&self, operation: F) -> Result<T, QueryError>
    where
        F: Future<Output = Result<T, QueryError>>,
    {
        let Some(timeout_ms) = self.execution_timeout_ms else {
            return operation.await;
        };

        run_with_timeout(
            timeout_ms,
            |timeout_ms| QueryPolicyError::ExecutionTimeout { timeout_ms },
            operation,
        )
        .await
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct DataFusionSessionFactory {
    batch_size: Option<usize>,
    target_partitions: Option<usize>,
    memory_limit_bytes: Option<u64>,
    spill_limit_bytes: Option<u64>,
}

impl DataFusionSessionFactory {
    fn from_policy(policy: QueryPolicy) -> Self {
        Self {
            batch_size: policy.batch_size.map(|batch_size| batch_size.get()),
            target_partitions: policy
                .target_partitions
                .map(|target_partitions| target_partitions.get()),
            memory_limit_bytes: policy.memory_limit_bytes,
            spill_limit_bytes: policy.spill_limit_bytes,
        }
    }

    fn session_context(self, options: ExplainOptions) -> Result<SessionContext, QueryError> {
        let mut config = SessionConfig::new();
        if let Some(batch_size) = self.batch_size {
            config = config.with_batch_size(batch_size);
        }
        if let Some(target_partitions) = self.target_partitions {
            config = config.with_target_partitions(target_partitions);
        }

        let mut runtime = RuntimeEnvBuilder::new();
        if let Some(memory_limit_bytes) = self.memory_limit_bytes {
            runtime = runtime.with_memory_limit(memory_limit_usize(memory_limit_bytes)?, 1.0);
        }
        if let Some(spill_limit_bytes) = self.spill_limit_bytes {
            runtime = runtime.with_max_temp_directory_size(spill_limit_bytes);
        }
        let runtime_env = runtime.build_arc().map_err(QueryError::engine)?;

        // Cache the pre-initialized SessionState (200+ scalar/aggregate/window
        // functions + optimizer rules) per (batch_size, target_partitions) and
        // fork a fresh isolated catalog + RuntimeEnv for every query.
        let template = cached_session_template(self.batch_size, self.target_partitions, config);
        let catalogs = Arc::new(MemoryCatalogProviderList::new());
        let default_catalog = Arc::new(MemoryCatalogProvider::new());
        let default_schema = Arc::new(datafusion::catalog::MemorySchemaProvider::new());
        default_catalog
            .register_schema("public", default_schema)
            .map_err(QueryError::engine)?;
        catalogs.register_catalog("datafusion".to_string(), default_catalog);

        let mut state = SessionStateBuilder::new_from_existing(template)
            .with_catalog_list(catalogs)
            .with_runtime_env(runtime_env)
            .build();
        // Override only the request fork, never the cached template.
        if options != ExplainOptions::default() {
            let config = state.config_mut().options_mut();
            if let Some(optimizer) = options.optimizer {
                config.optimizer = *optimizer;
            }
            if let Some(explain) = options.explain {
                config.explain = explain;
            }
            if let Some(value) = options.parquet_pushdown_filters {
                config.execution.parquet.pushdown_filters = value;
            }
            if let Some(value) = options.collect_statistics {
                config.execution.collect_statistics = value;
            }
            if let Some(value) = options.use_row_number_estimates_to_optimize_partitioning {
                config
                    .execution
                    .use_row_number_estimates_to_optimize_partitioning = value;
            }
            if let Some(value) = options.enable_recursive_ctes {
                config.execution.enable_recursive_ctes = value;
            }
            if let Some(value) = options.enable_subquery_sort_elimination {
                config.sql_parser.enable_subquery_sort_elimination = value;
            }
            if let Some(zone) = options.time_zone {
                config.execution.time_zone = zone;
            }
        }
        Ok(SessionContext::new_with_state(state))
    }
}

fn cached_session_template(
    batch_size: Option<usize>,
    target_partitions: Option<usize>,
    config: SessionConfig,
) -> SessionState {
    type SessionTemplateCache = Mutex<HashMap<(Option<usize>, Option<usize>), SessionState>>;
    static TEMPLATES: OnceLock<SessionTemplateCache> = OnceLock::new();
    let map = TEMPLATES.get_or_init(|| Mutex::new(HashMap::new()));
    let key = (batch_size, target_partitions);
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(existing) = guard.get(&key) {
        return existing.clone();
    }
    let built = SessionStateBuilder::new_with_default_features()
        .with_config(config)
        .build();
    guard.insert(key, built.clone());
    built
}

#[derive(Clone, Debug)]
pub struct QueryExecutionLimiter {
    permits: Arc<Semaphore>,
    max_concurrent_queries: usize,
}

#[derive(Debug)]
pub struct QueryExecutionPermit {
    _permit: Option<OwnedSemaphorePermit>,
    max_concurrent_queries: Option<usize>,
}

impl QueryExecutionLimiter {
    pub fn from_policy(policy: QueryPolicy) -> Option<Self> {
        policy
            .max_concurrent_queries
            .map(|max_concurrent_queries| Self {
                permits: Arc::new(Semaphore::new(max_concurrent_queries)),
                max_concurrent_queries,
            })
    }

    pub fn max_concurrent_queries(&self) -> usize {
        self.max_concurrent_queries
    }

    fn try_acquire(&self) -> Result<OwnedSemaphorePermit, QueryPolicyError> {
        self.permits.clone().try_acquire_owned().map_err(|_| {
            QueryPolicyError::ConcurrencyLimitExceeded {
                max_concurrent_queries: self.max_concurrent_queries,
            }
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct ProductionQueryRuntime {
    limiter: Option<QueryExecutionLimiter>,
}

impl ProductionQueryRuntime {
    pub fn from_policy(policy: QueryPolicy) -> Self {
        Self {
            limiter: QueryExecutionLimiter::from_policy(policy),
        }
    }

    pub fn compatible_limiter(
        &self,
        policy: QueryPolicy,
    ) -> Result<Option<QueryExecutionLimiter>, QueryError> {
        policy.validate().map_err(QueryError::from)?;
        match (policy.max_concurrent_queries, self.limiter.as_ref()) {
            (Some(max_concurrent_queries), None) => {
                Err(QueryPolicyError::ConcurrencyLimiterRequired {
                    max_concurrent_queries,
                }
                .into())
            }
            (Some(required_max_concurrent_queries), Some(limiter))
                if limiter.max_concurrent_queries() != required_max_concurrent_queries =>
            {
                Err(QueryPolicyError::ConcurrencyLimiterPolicyMismatch {
                    required_max_concurrent_queries,
                    actual_max_concurrent_queries: limiter.max_concurrent_queries(),
                }
                .into())
            }
            (Some(_), Some(limiter)) | (None, Some(limiter)) => Ok(Some(limiter.clone())),
            (None, None) => Ok(None),
        }
    }
}

pub async fn query_record_batches_table_with_bindings_and_policy_and_limiter(
    table_name: &str,
    batches: Vec<RecordBatch>,
    sql: &str,
    bind_values: &[QueryBindValue],
    policy: QueryPolicy,
    limiter: Option<QueryExecutionLimiter>,
) -> Result<Vec<RecordBatch>, QueryError> {
    policy.validate().map_err(QueryError::from)?;
    validate_sql_text_policy(sql, policy).map_err(QueryError::from)?;

    let permit = acquire_query_permit(policy, limiter.as_ref())?;
    query_record_batches_table_with_bindings_and_policy_and_permit(
        table_name,
        batches,
        sql,
        bind_values,
        policy,
        &permit,
    )
    .await
}

fn validate_query_request(
    sql: &str,
    policy: QueryPolicy,
    permit: &QueryExecutionPermit,
) -> Result<(), QueryError> {
    policy.validate().map_err(QueryError::from)?;
    validate_sql_text_policy(sql, policy).map_err(QueryError::from)?;
    if let Some(required) = policy.max_concurrent_queries {
        let actual =
            permit
                .max_concurrent_queries
                .ok_or(QueryPolicyError::ConcurrencyLimiterRequired {
                    max_concurrent_queries: required,
                })?;
        if actual != required {
            return Err(QueryPolicyError::ConcurrencyLimiterPolicyMismatch {
                required_max_concurrent_queries: required,
                actual_max_concurrent_queries: actual,
            }
            .into());
        }
    }
    Ok(())
}

pub async fn query_record_batches_table_with_bindings_and_policy_and_permit(
    table_name: &str,
    batches: Vec<RecordBatch>,
    sql: &str,
    bind_values: &[QueryBindValue],
    policy: QueryPolicy,
    permit: &QueryExecutionPermit,
) -> Result<Vec<RecordBatch>, QueryError> {
    validate_query_request(sql, policy, permit)?;
    let allowed = [table_name];
    if bind_values.is_empty() && is_plain_select_all(sql, table_name) {
        return enforce_passthrough_policy(batches, policy);
    }
    let batch_schema = schema_for_record_batches(&batches)?;
    if let Some(plan) = try_plan_simple_table_query(table_name, &batch_schema, sql, bind_values) {
        return execute_simple_table_query(&plan, batches, policy);
    }
    let context = record_batches_context(table_name, batches, policy)?;
    let limits = QueryRuntimeLimits::from_policy(policy);
    let dataframe = limits
        .run_planning(plan_read_query(
            &context,
            sql,
            bind_values,
            ReadScope::Published(&allowed),
        ))
        .await?;

    collect_with_policy(dataframe, policy, limits).await
}

/// Request-local plan settings. Absent sections leave the policy session untouched.
/// Keep the full execution config, storage and runtime limits out of this snapshot.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ExplainOptions {
    pub optimizer: Option<Box<OptimizerOptions>>,
    pub explain: Option<DataFusionExplainOptions>,
    pub parquet_pushdown_filters: Option<bool>,
    pub collect_statistics: Option<bool>,
    pub use_row_number_estimates_to_optimize_partitioning: Option<bool>,
    pub enable_recursive_ctes: Option<bool>,
    pub enable_subquery_sort_elimination: Option<bool>,
    /// None leaves the fork untouched; Some(None) replays an unset zone after RESET.
    pub time_zone: Option<Option<ConfigTimeZone>>,
}

/// Executes a read-only SQL query across one or more materialized view tables
/// registered in an isolated DataFusion session.
pub async fn query_multi_table_record_batches_with_bindings_and_policy_and_permit(
    tables: Vec<(String, Vec<RecordBatch>)>,
    sql: &str,
    bind_values: &[QueryBindValue],
    policy: QueryPolicy,
    permit: &QueryExecutionPermit,
) -> Result<Vec<RecordBatch>, QueryError> {
    query_multi_table_with_explain_options(
        tables,
        sql,
        bind_values,
        policy,
        permit,
        ExplainOptions::default(),
    )
    .await
}

/// Executes the same policy-checked read with per-request EXPLAIN plan selection.
pub async fn query_multi_table_with_explain_options(
    tables: Vec<(String, Vec<RecordBatch>)>,
    sql: &str,
    bind_values: &[QueryBindValue],
    policy: QueryPolicy,
    permit: &QueryExecutionPermit,
    options: ExplainOptions,
) -> Result<Vec<RecordBatch>, QueryError> {
    validate_query_request(sql, policy, permit)?;
    if tables.is_empty() {
        return Err(QueryError::engine(DataFusionError::Plan(
            "query must reference at least one materialized view".to_string(),
        )));
    }
    let context = DataFusionSessionFactory::from_policy(policy).session_context(options)?;
    let mut allowed_names = Vec::with_capacity(tables.len());
    for (table_name, batches) in tables {
        let schema = schema_for_record_batches(&batches)?;
        let table = MemTable::try_new(schema, vec![batches]).map_err(map_datafusion_error)?;
        context
            .register_table(&table_name, Arc::new(table))
            .map_err(map_datafusion_error)?;
        allowed_names.push(table_name);
    }
    let allowed_refs: Vec<&str> = allowed_names.iter().map(String::as_str).collect();
    let limits = QueryRuntimeLimits::from_policy(policy);
    let dataframe = limits
        .run_planning(plan_read_query(
            &context,
            sql,
            bind_values,
            ReadScope::Published(&allowed_refs),
        ))
        .await?;
    collect_with_policy(dataframe, policy, limits).await
}

/// The original EXPLAIN reached DataFusion's planner. Unlike local admission,
/// scan validation or result collection failures, this error can be compared
/// against a planner error expected by the caller.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct ExplainPlanningError(DataFusionError);

/// Explain a single read over trusted, caller-supplied providers. Planning may
/// consult provider metadata; never construct these providers from HTTP input.
pub async fn explain_table_providers(
    tables: Vec<(String, Arc<dyn TableProvider>)>,
    sql: &str,
    policy: QueryPolicy,
    permit: &QueryExecutionPermit,
    options: ExplainOptions,
) -> Result<Vec<RecordBatch>, QueryError> {
    validate_query_request(sql, policy, permit)?;
    if tables.is_empty() {
        return Err(invalid_read("EXPLAIN requires at least one provider"));
    }
    let limits = QueryRuntimeLimits::from_policy(policy);
    let frame = limits
        .run_planning(async {
            let context = DataFusionSessionFactory::from_policy(policy).session_context(options)?;
            let mut names = Vec::with_capacity(tables.len());
            let mut views = HashMap::new();
            for (name, provider) in tables {
                let reference = TableReference::from(name.as_str());
                if reference.schema().is_some() || reference.table().trim().is_empty() {
                    return Err(invalid_read("expected an unqualified provider name"));
                }
                names.push(reference.table().to_owned());
                if let Some(plan) = provider.get_logical_plan() {
                    views.insert(reference.clone(), plan.into_owned());
                }
                context
                    .register_table(reference, provider)
                    .map_err(map_datafusion_error)?;
            }
            let allowed: Vec<_> = names.iter().map(String::as_str).collect();
            let scope = ReadScope::Providers {
                names: &allowed,
                views: &views,
            };
            plan_read_query(&context, sql, &[], scope).await
        })
        .await?;
    collect_with_policy(frame, policy, limits).await
}

/// Explicit opt-in for EXPLAIN without catalog sources. Local generators
/// and UNNEST do not require a provider. An empty provider or materialized-view
/// list never grants access to this mode.
pub async fn explain_constant_query(
    sql: &str,
    policy: QueryPolicy,
    permit: &QueryExecutionPermit,
    options: ExplainOptions,
) -> Result<Vec<RecordBatch>, QueryError> {
    validate_query_request(sql, policy, permit)?;
    let limits = QueryRuntimeLimits::from_policy(policy);
    let frame = limits
        .run_planning(async {
            let context = DataFusionSessionFactory::from_policy(policy).session_context(options)?;
            plan_read_query(&context, sql, &[], ReadScope::Constant).await
        })
        .await?;
    collect_with_policy(frame, policy, limits).await
}

fn invalid_read(reason: impl Into<String>) -> QueryError {
    QueryError::engine(DataFusionError::Plan(reason.into()))
}

fn parse_read_statement(sql: &str) -> Result<DFStatement, QueryError> {
    let mut statements = DFParser::parse_sql(sql).map_err(map_datafusion_error)?;
    if statements.len() != 1 {
        return Err(invalid_read("query must contain exactly one SQL statement"));
    }
    Ok(statements.pop_front().expect("one statement"))
}

fn checked_read_query(statement: &DFStatement) -> Result<&ast::Query, QueryError> {
    let inner = match statement {
        DFStatement::Explain(explain) if explain.options.analyze => {
            return Err(invalid_read(
                "EXPLAIN ANALYZE executes its input and is not supported",
            ));
        }
        DFStatement::Explain(explain) => explain.statement.as_ref(),
        other => other,
    };
    if let DFStatement::Statement(sql) = inner {
        if let Statement::Query(query) = sql.as_ref() {
            return Ok(query);
        }
    }
    Err(invalid_read(
        "only read-only SELECT/WITH/VALUES queries are supported",
    ))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExplainAccess {
    Published,
    PlanOnly,
}

// These are DF's lazy, in-memory table functions, not arbitrary UDTFs. Keep
// the arguments literal: planning a table function evaluates its arguments.
fn series_argument(arg: &ast::FunctionArg) -> bool {
    use ast::{DataType, Expr, FunctionArg, FunctionArgExpr, UnaryOperator, Value};
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg else {
        return false;
    };
    match expr {
        Expr::Value(v) => matches!(v.value, Value::Number(..) | Value::Null),
        Expr::UnaryOp {
            op: UnaryOperator::Minus | UnaryOperator::Plus,
            expr,
        } => matches!(expr.as_ref(), Expr::Value(v) if matches!(v.value, Value::Number(..))),
        Expr::TypedString(s) => matches!(s.data_type, DataType::Date | DataType::Timestamp(..)),
        Expr::Cast {
            expr,
            data_type: DataType::Date | DataType::Timestamp(..),
            format: None,
            ..
        } => matches!(
            expr.as_ref(),
            Expr::Value(v) if matches!(v.value, Value::Null | Value::SingleQuotedString(_))
        ),
        Expr::Interval(i) => {
            matches!(i.value.as_ref(), Expr::Value(v) if matches!(v.value, Value::SingleQuotedString(_)))
        }
        _ => false,
    }
}

fn series_name(name: &ast::ObjectName) -> Option<&'static str> {
    let [part] = name.0.as_slice() else {
        return None;
    };
    let ident = part.as_ident()?;
    ["generate_series", "range"]
        .into_iter()
        .find(|name| ident_matches_name(ident, name))
}

// Inspect all query bodies (also CTEs, scalar subqueries and set operands)
// before planning against the request-local catalog.
struct ExplainInput {
    access: ExplainAccess,
    series_calls: BTreeSet<&'static str>,
    series_relations: BTreeSet<&'static str>,
}

impl Visitor for ExplainInput {
    type Break = &'static str;

    fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<Self::Break> {
        fn readonly(body: &SetExpr) -> bool {
            match body {
                SetExpr::Select(select) => select.into.is_none(),
                SetExpr::Query(_) | SetExpr::Values(_) => true,
                SetExpr::SetOperation { left, right, .. } => readonly(left) && readonly(right),
                _ => false,
            }
        }
        if !readonly(&query.body) || !query.locks.is_empty() {
            return ControlFlow::Break("EXPLAIN requires a read-only query");
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<Self::Break> {
        if self.access == ExplainAccess::PlanOnly
            && matches!(expr, ast::Expr::Value(v) if matches!(v.value, ast::Value::Placeholder(_)))
        {
            return ControlFlow::Break("EXPLAIN does not accept parameters");
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        match factor {
            TableFactor::Table {
                name, args: None, ..
            } if name.0.len() == 1 => {
                self.series_relations.extend(series_name(name));
                ControlFlow::Continue(())
            }
            TableFactor::Table {
                name,
                args: Some(args),
                with_hints,
                version: None,
                with_ordinality: false,
                partitions,
                json_path: None,
                sample: None,
                index_hints,
                ..
            } if self.access == ExplainAccess::PlanOnly
                && with_hints.is_empty()
                && partitions.is_empty()
                && index_hints.is_empty()
                && args.settings.is_none()
                && (1..=3).contains(&args.args.len())
                && args.args.iter().all(series_argument) =>
            {
                let Some(series) = series_name(name) else {
                    return ControlFlow::Break("EXPLAIN does not support this table function");
                };
                self.series_calls.insert(series);
                ControlFlow::Continue(())
            }
            // UNNEST is a relational operator. Its arguments, including any
            // nested queries, are still visited and subject to the same scope.
            TableFactor::UNNEST {
                with_offset: false,
                with_offset_alias: None,
                with_ordinality: false,
                ..
            } if self.access == ExplainAccess::PlanOnly => ControlFlow::Continue(()),
            TableFactor::Derived { .. } | TableFactor::NestedJoin { .. } => {
                ControlFlow::Continue(())
            }
            _ => ControlFlow::Break("EXPLAIN requires local, unqualified table references"),
        }
    }
}

fn explain_tables(
    statement: &DFStatement,
    query: &ast::Query,
    access: ExplainAccess,
) -> Result<Vec<String>, QueryError> {
    let mut input = ExplainInput {
        access,
        series_calls: BTreeSet::new(),
        series_relations: BTreeSet::new(),
    };
    if let ControlFlow::Break(reason) = query.visit(&mut input) {
        return Err(invalid_read(reason));
    }
    let (tables, _) = datafusion::sql::resolve::resolve_table_references(statement, true)
        .map_err(map_datafusion_error)?;
    // The resolver visits the relation name on Table { args: Some(..) }
    // too. Never discard a real relation merely because a call shares its name.
    Ok(tables
        .into_iter()
        .filter(|t| {
            !input.series_calls.contains(t.table()) || input.series_relations.contains(t.table())
        })
        .map(|t| t.table().to_owned())
        .collect())
}

#[derive(Clone, Copy)]
enum ReadScope<'a> {
    Published(&'a [&'a str]),
    Providers {
        names: &'a [&'a str],
        views: &'a HashMap<TableReference, LogicalPlan>,
    },
    Constant,
}

impl<'a> ReadScope<'a> {
    fn allowed_tables(self) -> &'a [&'a str] {
        match self {
            Self::Published(names) | Self::Providers { names, .. } => names,
            Self::Constant => &[],
        }
    }

    fn allows(self, name: &str) -> bool {
        match self {
            Self::Published(names) => names.iter().any(|t| t.eq_ignore_ascii_case(name)),
            // Both the registration and resolved SQL names are already normalized.
            Self::Providers { names, .. } => names.contains(&name),
            Self::Constant => false,
        }
    }
}

async fn plan_read_query(
    context: &SessionContext,
    sql: &str,
    binds: &[QueryBindValue],
    scope: ReadScope<'_>,
) -> Result<DataFrame, QueryError> {
    let statement = parse_read_statement(sql)?;
    let query = checked_read_query(&statement)?;
    let explaining = matches!(&statement, DFStatement::Explain(_));
    let explain_only = !matches!(scope, ReadScope::Published(_));
    if explain_only && !explaining {
        return Err(invalid_read("expected a plan-only EXPLAIN"));
    }
    if explaining {
        if !binds.is_empty() {
            return Err(invalid_read("EXPLAIN does not accept parameters"));
        }
        let access = if explain_only {
            ExplainAccess::PlanOnly
        } else {
            ExplainAccess::Published
        };
        let names = explain_tables(&statement, query, access)?;
        if (names.is_empty() && !matches!(scope, ReadScope::Constant))
            || names.iter().any(|name| !scope.allows(name))
        {
            return Err(invalid_read(match scope {
                ReadScope::Published(_) => "EXPLAIN requires published materialized views only",
                ReadScope::Providers { .. } => "EXPLAIN requires supplied providers only",
                ReadScope::Constant => "constant EXPLAIN cannot reference tables",
            }));
        }
    }
    // Reuse the checked AST. Do not plan via an EXPLAIN of a rewritten SQL
    // string: aliases and the precise DataFusion plan representation matter.
    let plan = context
        .state()
        .statement_to_plan(statement)
        .await
        .map_err(|error| {
            if explain_only {
                QueryError::engine(ExplainPlanningError(error))
            } else {
                map_datafusion_error(error)
            }
        })?;
    if explaining && !matches!(plan, LogicalPlan::Explain(_)) {
        return Err(invalid_read("expected a plan-only EXPLAIN"));
    }
    let frame = context
        .execute_logical_plan(plan)
        .await
        .map_err(map_datafusion_error)?;
    let frame = apply_bind_values(frame, binds)?;
    validate_logical_plan_scans_only_allowed_tables(frame.logical_plan(), scope)?;
    Ok(frame)
}

/// Parses a single read-only SQL query and returns the deduplicated list of
/// referenced base table names (excluding CTE aliases defined in `WITH`).
/// Reject plan-only factors before a published read can load any snapshots.
pub fn extract_sql_referenced_tables(
    sql: &str,
    policy: QueryPolicy,
) -> Result<Vec<String>, QueryError> {
    extract_read_tables(sql, policy, ExplainAccess::Published)
}

/// Discover dependencies for trusted Rust callers of [`explain_constant_query`]
/// or [`explain_table_providers`] only. Local generators are not dependencies.
/// Published reads must use [`extract_sql_referenced_tables`] instead.
pub fn extract_explain_plan_tables(
    sql: &str,
    policy: QueryPolicy,
) -> Result<Vec<String>, QueryError> {
    extract_read_tables(sql, policy, ExplainAccess::PlanOnly)
}

fn extract_read_tables(
    sql: &str,
    policy: QueryPolicy,
    access: ExplainAccess,
) -> Result<Vec<String>, QueryError> {
    policy.validate().map_err(QueryError::from)?;
    validate_sql_text_policy(sql, policy).map_err(QueryError::from)?;
    let statement = parse_read_statement(sql)?;
    let query = checked_read_query(&statement)?;
    if matches!(statement, DFStatement::Explain(_)) {
        return explain_tables(&statement, query, access);
    }
    if access == ExplainAccess::PlanOnly {
        return Err(invalid_read("expected a plan-only EXPLAIN"));
    }
    let mut ctes = BTreeSet::new();
    let mut tables = Vec::new();
    let mut seen_tables = BTreeSet::new();
    collect_query_table_refs(query, &mut ctes, &mut tables, &mut seen_tables);
    Ok(tables)
}

/// Returns true when `sql` is a plain `SELECT * FROM <table>` (with optional
/// double quotes and trailing semicolon) matching `table_name`.
pub fn is_plain_select_all(sql: &str, table_name: &str) -> bool {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let lower = trimmed.to_ascii_lowercase();
    let Some(after_select) = lower.strip_prefix("select") else {
        return false;
    };
    let rest = after_select.trim_start();
    let Some(after_star) = rest.strip_prefix('*') else {
        return false;
    };
    let rest = after_star.trim_start();
    let Some(after_from) = rest.strip_prefix("from") else {
        return false;
    };
    if !after_from.starts_with(char::is_whitespace) {
        return false;
    }
    let raw_idx = trimmed.len() - after_from.len();
    let target = trimmed[raw_idx..].trim();
    let unquoted = if let Some(inner) = target.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        if inner.contains('"') {
            return false;
        }
        inner
    } else {
        if target.is_empty()
            || target
                .chars()
                .any(|c| c.is_whitespace() || c == ',' || c == ';')
        {
            return false;
        }
        target
    };
    unquoted.eq_ignore_ascii_case(table_name)
}

pub async fn validate_record_batch_table_query_with_bindings_and_policy(
    table_name: &str,
    table_schema: Arc<Schema>,
    sql: &str,
    bind_values: &[QueryBindValue],
    policy: QueryPolicy,
) -> Result<(), QueryError> {
    policy.validate().map_err(QueryError::from)?;
    validate_sql_text_policy(sql, policy).map_err(QueryError::from)?;
    if bind_values.is_empty() && is_plain_select_all(sql, table_name) {
        return Ok(());
    }
    if try_plan_simple_table_query(table_name, &table_schema, sql, bind_values).is_some() {
        return Ok(());
    }

    let input = RecordBatch::new_empty(table_schema);
    let context = record_batches_context(table_name, vec![input], policy)?;
    let limits = QueryRuntimeLimits::from_policy(policy);
    limits
        .run_planning(plan_read_query(
            &context,
            sql,
            bind_values,
            ReadScope::Published(&[table_name]),
        ))
        .await
        .map(|_| ())
}

fn apply_bind_values(
    dataframe: DataFrame,
    bind_values: &[QueryBindValue],
) -> Result<DataFrame, QueryError> {
    if bind_values.is_empty() {
        return Ok(dataframe);
    }
    dataframe
        .with_param_values(
            bind_values
                .iter()
                .map(query_bind_value_to_scalar_value)
                .collect::<Vec<_>>(),
        )
        .map_err(map_datafusion_error)
}

fn query_bind_value_to_scalar_value(value: &QueryBindValue) -> ScalarValue {
    match value {
        QueryBindValue::Utf8(value) => ScalarValue::Utf8(Some(value.clone())),
        QueryBindValue::Json(value) => ScalarValue::Utf8(Some(value.clone())),
        QueryBindValue::Int64(value) => ScalarValue::Int64(Some(*value)),
        QueryBindValue::UInt64(value) => ScalarValue::UInt64(Some(*value)),
        QueryBindValue::Float64(value) => ScalarValue::Float64(Some(*value)),
        QueryBindValue::Boolean(value) => ScalarValue::Boolean(Some(*value)),
        QueryBindValue::Date(value)
        | QueryBindValue::Time(value)
        | QueryBindValue::Timestamp(value)
        | QueryBindValue::Uuid(value)
        | QueryBindValue::Decimal(value) => ScalarValue::Utf8(Some(value.clone())),
        QueryBindValue::Binary(value) => ScalarValue::Binary(Some(value.clone())),
        QueryBindValue::Utf8Array(values) | QueryBindValue::JsonArray(values) => {
            let mut builder = ListBuilder::new(StringBuilder::new());
            for value in values {
                builder.values().append_value(value);
            }
            builder.append(true);
            ScalarValue::List(Arc::new(builder.finish()))
        }
        QueryBindValue::Int64Array(values) => {
            let mut builder = ListBuilder::new(Int64Builder::new());
            for value in values {
                builder.values().append_value(*value);
            }
            builder.append(true);
            ScalarValue::List(Arc::new(builder.finish()))
        }
        QueryBindValue::Float64Array(values) => {
            let mut builder = ListBuilder::new(Float64Builder::new());
            for value in values {
                builder.values().append_value(*value);
            }
            builder.append(true);
            ScalarValue::List(Arc::new(builder.finish()))
        }
        QueryBindValue::BooleanArray(values) => {
            let mut builder = ListBuilder::new(BooleanBuilder::new());
            for value in values {
                builder.values().append_value(*value);
            }
            builder.append(true);
            ScalarValue::List(Arc::new(builder.finish()))
        }
        QueryBindValue::DateArray(values)
        | QueryBindValue::TimeArray(values)
        | QueryBindValue::TimestampArray(values)
        | QueryBindValue::UuidArray(values)
        | QueryBindValue::DecimalArray(values) => {
            let mut builder = ListBuilder::new(StringBuilder::new());
            for value in values {
                builder.values().append_value(value);
            }
            builder.append(true);
            ScalarValue::List(Arc::new(builder.finish()))
        }
        QueryBindValue::BinaryArray(values) => {
            let mut builder = ListBuilder::new(BinaryBuilder::new());
            for value in values {
                builder.values().append_value(value);
            }
            builder.append(true);
            ScalarValue::List(Arc::new(builder.finish()))
        }
    }
}

pub fn acquire_query_permit(
    policy: QueryPolicy,
    limiter: Option<&QueryExecutionLimiter>,
) -> Result<QueryExecutionPermit, QueryError> {
    policy.validate().map_err(QueryError::from)?;
    let permit = match (policy.max_concurrent_queries, limiter) {
        (Some(max_concurrent_queries), None) => Err(QueryPolicyError::ConcurrencyLimiterRequired {
            max_concurrent_queries,
        }
        .into()),
        (Some(required_max_concurrent_queries), Some(limiter))
            if limiter.max_concurrent_queries() != required_max_concurrent_queries =>
        {
            Err(QueryPolicyError::ConcurrencyLimiterPolicyMismatch {
                required_max_concurrent_queries,
                actual_max_concurrent_queries: limiter.max_concurrent_queries(),
            }
            .into())
        }
        (_, Some(limiter)) => limiter.try_acquire().map(Some).map_err(QueryError::from),
        (None, None) => Ok(None),
    }?;
    Ok(QueryExecutionPermit {
        _permit: permit,
        max_concurrent_queries: limiter.map(QueryExecutionLimiter::max_concurrent_queries),
    })
}

async fn collect_with_policy(
    dataframe: DataFrame,
    policy: QueryPolicy,
    limits: QueryRuntimeLimits,
) -> Result<Vec<RecordBatch>, QueryError> {
    let dataframe = match policy
        .max_output_rows
        .and_then(|max_rows| max_rows.checked_add(1))
    {
        // DataFusion requires EXPLAIN at the root. Enforce the same row and
        // byte budgets on its complete batches in collect_record_batches.
        Some(fetch) if !matches!(dataframe.logical_plan(), LogicalPlan::Explain(_)) => dataframe
            .limit(0, Some(fetch))
            .map_err(map_datafusion_error)?,
        _ => dataframe,
    };

    limits
        .run_execution(async { collect_record_batches(dataframe, policy).await })
        .await
}

async fn collect_record_batches(
    dataframe: DataFrame,
    policy: QueryPolicy,
) -> Result<Vec<RecordBatch>, QueryError> {
    let mut output = Vec::new();
    let mut observed_rows = 0usize;
    let mut observed_bytes = 0u64;
    let mut stream = dataframe
        .execute_stream()
        .await
        .map_err(map_datafusion_error)?;
    let schema = stream.schema();

    while let Some(batch) = stream.try_next().await.map_err(map_datafusion_error)? {
        observed_rows = observed_rows.saturating_add(batch.num_rows());
        observed_bytes = observed_bytes.saturating_add(record_batch_memory_size(&batch));

        if let Some(max_rows) = policy.max_output_rows {
            if observed_rows > max_rows {
                return Err(QueryPolicyError::OutputRowsExceeded {
                    observed_rows,
                    max_rows,
                }
                .into());
            }
        }

        if let Some(max_bytes) = policy.max_output_bytes {
            if observed_bytes > max_bytes {
                return Err(QueryPolicyError::OutputBytesExceeded {
                    observed_bytes,
                    max_bytes,
                }
                .into());
            }
        }

        output.push(batch);
    }

    if output.is_empty() {
        output.push(RecordBatch::new_empty(schema));
    }
    Ok(output)
}

fn record_batch_memory_size(batch: &RecordBatch) -> u64 {
    u64::try_from(batch.get_array_memory_size()).unwrap_or(u64::MAX)
}

fn validate_sql_text_policy(sql: &str, policy: QueryPolicy) -> Result<(), QueryPolicyError> {
    if let Some(max_bytes) = policy.max_sql_bytes {
        let actual_bytes = sql.len();
        if actual_bytes > max_bytes {
            return Err(QueryPolicyError::SqlTextTooLarge {
                actual_bytes,
                max_bytes,
            });
        }
    }

    Ok(())
}

fn record_batches_context(
    table_name: &str,
    batches: Vec<RecordBatch>,
    policy: QueryPolicy,
) -> Result<SessionContext, QueryError> {
    let schema = schema_for_record_batches(&batches)?;
    let table = MemTable::try_new(schema, vec![batches]).map_err(map_datafusion_error)?;
    let context = session_context(policy)?;
    context
        .register_table(table_name, Arc::new(table))
        .map_err(map_datafusion_error)?;

    Ok(context)
}

fn schema_for_record_batches(batches: &[RecordBatch]) -> Result<Arc<Schema>, QueryError> {
    let first = batches.first().ok_or_else(|| {
        QueryError::engine(DataFusionError::Plan(
            "materialized view page returned no record batches".to_string(),
        ))
    })?;
    let schema = first.schema();
    for batch in batches.iter().skip(1) {
        if batch.schema() != schema {
            return Err(QueryError::engine(DataFusionError::Plan(
                "materialized view page returned batches with inconsistent schemas".to_string(),
            )));
        }
    }

    Ok(schema)
}

fn enforce_passthrough_policy(
    batches: Vec<RecordBatch>,
    policy: QueryPolicy,
) -> Result<Vec<RecordBatch>, QueryError> {
    let schema = schema_for_record_batches(&batches)?;
    let mut output = Vec::with_capacity(batches.len());
    let mut observed_rows = 0usize;
    let mut observed_bytes = 0u64;
    for batch in batches {
        observed_rows = observed_rows.saturating_add(batch.num_rows());
        observed_bytes = observed_bytes.saturating_add(record_batch_memory_size(&batch));
        if let Some(max_rows) = policy.max_output_rows {
            if observed_rows > max_rows {
                return Err(QueryPolicyError::OutputRowsExceeded {
                    observed_rows,
                    max_rows,
                }
                .into());
            }
        }
        if let Some(max_bytes) = policy.max_output_bytes {
            if observed_bytes > max_bytes {
                return Err(QueryPolicyError::OutputBytesExceeded {
                    observed_bytes,
                    max_bytes,
                }
                .into());
            }
        }
        output.push(batch);
    }
    if output.is_empty() {
        output.push(RecordBatch::new_empty(schema));
    }
    Ok(output)
}

fn collect_query_table_refs(
    query: &ast::Query,
    ctes: &mut BTreeSet<String>,
    tables: &mut Vec<String>,
    seen: &mut BTreeSet<String>,
) {
    let prev_ctes = if let Some(With {
        recursive,
        cte_tables,
        ..
    }) = &query.with
    {
        let mut added = Vec::new();
        for cte in cte_tables {
            let name = cte.alias.name.value.to_ascii_lowercase();
            if *recursive && ctes.insert(name.clone()) {
                added.push(name.clone());
            }
            collect_query_table_refs(&cte.query, ctes, tables, seen);
            if !*recursive && ctes.insert(name.clone()) {
                added.push(name);
            }
        }
        added
    } else {
        Vec::new()
    };
    collect_set_expr_table_refs(&query.body, ctes, tables, seen);
    for name in prev_ctes {
        ctes.remove(&name);
    }
}

fn collect_set_expr_table_refs(
    expr: &SetExpr,
    ctes: &mut BTreeSet<String>,
    tables: &mut Vec<String>,
    seen: &mut BTreeSet<String>,
) {
    match expr {
        SetExpr::Select(select) => {
            for from in &select.from {
                collect_table_factor_refs(&from.relation, ctes, tables, seen);
                for join in &from.joins {
                    collect_table_factor_refs(&join.relation, ctes, tables, seen);
                }
            }
            if let Some(selection) = &select.selection {
                collect_expr_subquery_refs(selection, ctes, tables, seen);
            }
            for item in &select.projection {
                match item {
                    ast::SelectItem::UnnamedExpr(e)
                    | ast::SelectItem::ExprWithAlias { expr: e, .. } => {
                        collect_expr_subquery_refs(e, ctes, tables, seen);
                    }
                    _ => {}
                }
            }
            if let Some(having) = &select.having {
                collect_expr_subquery_refs(having, ctes, tables, seen);
            }
            if let Some(qualify) = &select.qualify {
                collect_expr_subquery_refs(qualify, ctes, tables, seen);
            }
        }
        SetExpr::Query(q) => collect_query_table_refs(q, ctes, tables, seen),
        SetExpr::SetOperation { left, right, .. } => {
            collect_set_expr_table_refs(left, ctes, tables, seen);
            collect_set_expr_table_refs(right, ctes, tables, seen);
        }
        _ => {}
    }
}

fn collect_table_factor_refs(
    factor: &TableFactor,
    ctes: &mut BTreeSet<String>,
    tables: &mut Vec<String>,
    seen: &mut BTreeSet<String>,
) {
    match factor {
        TableFactor::Table { name, .. } => {
            let ident = name.to_string().trim_matches('"').to_string();
            let key = ident.to_ascii_lowercase();
            if !ctes.contains(&key) && seen.insert(key) {
                tables.push(ident);
            }
        }
        TableFactor::Derived { subquery, .. } => {
            collect_query_table_refs(subquery, ctes, tables, seen);
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            collect_table_factor_refs(&table_with_joins.relation, ctes, tables, seen);
            for join in &table_with_joins.joins {
                collect_table_factor_refs(&join.relation, ctes, tables, seen);
            }
        }
        _ => {}
    }
}

fn collect_expr_subquery_refs(
    expr: &ast::Expr,
    ctes: &mut BTreeSet<String>,
    tables: &mut Vec<String>,
    seen: &mut BTreeSet<String>,
) {
    match expr {
        ast::Expr::Subquery(q)
        | ast::Expr::Exists { subquery: q, .. }
        | ast::Expr::InSubquery { subquery: q, .. } => {
            collect_query_table_refs(q, ctes, tables, seen);
        }
        ast::Expr::BinaryOp { left, right, .. } => {
            collect_expr_subquery_refs(left, ctes, tables, seen);
            collect_expr_subquery_refs(right, ctes, tables, seen);
        }
        ast::Expr::UnaryOp { expr: inner, .. }
        | ast::Expr::Nested(inner)
        | ast::Expr::IsNull(inner)
        | ast::Expr::IsNotNull(inner)
        | ast::Expr::IsTrue(inner)
        | ast::Expr::IsNotTrue(inner)
        | ast::Expr::IsFalse(inner)
        | ast::Expr::IsNotFalse(inner)
        | ast::Expr::Cast { expr: inner, .. } => {
            collect_expr_subquery_refs(inner, ctes, tables, seen);
        }
        ast::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                collect_expr_subquery_refs(op, ctes, tables, seen);
            }
            for cw in conditions {
                collect_expr_subquery_refs(&cw.condition, ctes, tables, seen);
                collect_expr_subquery_refs(&cw.result, ctes, tables, seen);
            }
            if let Some(el) = else_result {
                collect_expr_subquery_refs(el, ctes, tables, seen);
            }
        }
        ast::Expr::InList {
            expr: inner, list, ..
        } => {
            collect_expr_subquery_refs(inner, ctes, tables, seen);
            for item in list {
                collect_expr_subquery_refs(item, ctes, tables, seen);
            }
        }
        ast::Expr::Function(func) => {
            if let ast::FunctionArguments::List(arg_list) = &func.args {
                for arg in &arg_list.args {
                    if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                    | ast::FunctionArg::Named {
                        arg: ast::FunctionArgExpr::Expr(e),
                        ..
                    } = arg
                    {
                        collect_expr_subquery_refs(e, ctes, tables, seen);
                    }
                }
            }
            if let Some(filter) = &func.filter {
                collect_expr_subquery_refs(filter, ctes, tables, seen);
            }
        }
        _ => {}
    }
}

fn registered_view_matches(
    views: &HashMap<TableReference, LogicalPlan>,
    alias: &SubqueryAlias,
) -> Result<bool, DataFusionError> {
    let Some(registered) = views.get(&alias.alias) else {
        return Ok(false);
    };
    // DF56 clones the registered plan, preserving schema identity. An alias
    // over a separately planned, structurally identical query is not a view.
    let input = alias.input.as_ref();
    if !matches!(alias.alias, TableReference::Bare { .. })
        || !Arc::ptr_eq(registered.schema(), input.schema())
    {
        return Ok(false);
    }
    // create_relation can discard an unbounded outer ORDER BY when inlining.
    // Only accept that exact input, not a subset of the view's private scans.
    if registered != input {
        let LogicalPlan::Sort(sort) = registered else {
            return Ok(false);
        };
        if sort.fetch.is_some() || sort.input.as_ref() != input {
            return Ok(false);
        }
    }

    // TableScan equality omits its source. Check identities in traversal order,
    // including scans inside expression subqueries, before skipping the view.
    fn sources(plan: &LogicalPlan) -> Result<Vec<Arc<dyn TableSource>>, DataFusionError> {
        let mut sources = Vec::new();
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                sources.push(Arc::clone(&scan.source));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(sources)
    }
    let expected = sources(registered)?;
    let actual = sources(input)?;
    Ok(expected.len() == actual.len()
        && expected.iter().zip(&actual).all(|(a, b)| Arc::ptr_eq(a, b)))
}

// Return whether a real allowed table/view was scanned. A recursive binding is
// local to its step, never a new catalog permission or a provider scan.
fn validate_scan_tree(
    plan: &LogicalPlan,
    scope: ReadScope<'_>,
    binding: Option<&str>,
) -> Result<bool, DataFusionError> {
    let mut scanned = false;
    let explain_only = !matches!(scope, ReadScope::Published(_));
    let mut work_source = None;
    plan.apply_with_subqueries(|node| {
        if let (ReadScope::Providers { views, .. }, LogicalPlan::SubqueryAlias(alias)) =
            (scope, node)
        {
            if registered_view_matches(views, alias)? {
                scanned = true;
                return Ok(TreeNodeRecursion::Jump);
            }
        }
        if let (true, LogicalPlan::RecursiveQuery(query)) = (explain_only, node) {
            scanned |= validate_scan_tree(&query.static_term, scope, None)?;
            scanned |= validate_scan_tree(&query.recursive_term, scope, Some(&query.name))?;
            return Ok(TreeNodeRecursion::Jump);
        }
        if let LogicalPlan::TableScan(scan) = node {
            let name = scan.table_name.table();
            let provider = if explain_only {
                scan.source
                    .downcast_ref::<DefaultTableSource>()
                    .map(|source| source.table_provider.as_ref())
            } else {
                None
            };
            // DF uses a synthetic scan for both series functions. A quoted
            // table with the same spelling is not a generator, and a generator
            // is never evidence that a supplied provider was actually used.
            if provider.is_some_and(|p| p.downcast_ref::<GenerateSeriesTable>().is_some())
                && matches!(scan.table_name, TableReference::Bare { .. })
                && (name.eq_ignore_ascii_case("generate_series()")
                    || name.eq_ignore_ascii_case("range()"))
            {
                return Ok(TreeNodeRecursion::Continue);
            }
            let work = provider.and_then(|p| p.downcast_ref::<CteWorkTable>());
            if let Some(work) = work {
                // DF56 creates one shared source for all self-references. Even
                // an allowed provider name must not mask an unbound work table.
                if binding != Some(name)
                    || work.name() != name
                    || !matches!(scan.table_name, TableReference::Bare { .. })
                    || work_source
                        .as_ref()
                        .is_some_and(|source| !Arc::ptr_eq(source, &scan.source))
                {
                    return Err(DataFusionError::Plan(format!(
                        "unbound recursive work table `{name}`"
                    )));
                }
                work_source = Some(Arc::clone(&scan.source));
                return Ok(TreeNodeRecursion::Continue);
            }
            if !scope.allows(name) {
                return Err(DataFusionError::Plan(format!(
                    "query scans table `{name}` which is not an allowed materialized view"
                )));
            }
            scanned = true;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if binding.is_some() && work_source.is_none() {
        return Err(DataFusionError::Plan(
            "recursive term lacks a bound work table".into(),
        ));
    }
    Ok(scanned)
}

fn validate_logical_plan_scans_only_allowed_tables(
    plan: &LogicalPlan,
    scope: ReadScope<'_>,
) -> Result<(), QueryError> {
    let scanned = validate_scan_tree(plan, scope, None).map_err(map_datafusion_error)?;
    if !scanned && !matches!(scope, ReadScope::Constant) {
        return Err(QueryError::engine(DataFusionError::Plan(format!(
            "query must scan at least one allowed view ({})",
            scope.allowed_tables().join(", ")
        ))));
    }
    Ok(())
}

fn session_context(policy: QueryPolicy) -> Result<SessionContext, QueryError> {
    DataFusionSessionFactory::from_policy(policy).session_context(ExplainOptions::default())
}

fn memory_limit_usize(memory_limit_bytes: u64) -> Result<usize, QueryError> {
    usize::try_from(memory_limit_bytes).map_err(|_| {
        QueryError::engine(DataFusionError::Configuration(
            "memory_limit_bytes exceeds usize".into(),
        ))
    })
}

async fn run_with_timeout<T, F>(
    timeout_ms: u64,
    timeout_error: fn(u64) -> QueryPolicyError,
    operation: F,
) -> Result<T, QueryError>
where
    F: Future<Output = Result<T, QueryError>>,
{
    tokio::time::timeout(Duration::from_millis(timeout_ms), operation)
        .await
        .map_err(|_| QueryError::from(timeout_error(timeout_ms)))?
}

fn map_datafusion_error(error: DataFusionError) -> QueryError {
    QueryError::engine(error)
}

#[derive(Clone, Debug)]
enum SimpleCmpOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl SimpleCmpOp {
    fn flip(self) -> Self {
        match self {
            Self::Eq => Self::Eq,
            Self::NotEq => Self::NotEq,
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
        }
    }
}

#[derive(Clone, Debug)]
enum SimpleLiteral {
    Utf8(String),
    Int32(i32),
    Int64(i64),
    UInt64(u64),
    Float64(f64),
    Boolean(bool),
}

#[derive(Clone, Debug)]
struct SimplePredicate {
    col_idx: usize,
    op: SimpleCmpOp,
    literal: SimpleLiteral,
}

#[derive(Clone, Debug)]
struct SimpleTableQueryPlan {
    projection: Vec<usize>,
    predicates: Vec<SimplePredicate>,
}

fn ident_matches_name(ident: &ast::Ident, expected: &str) -> bool {
    if ident.quote_style.is_some() {
        ident.value == expected
    } else {
        ident.value.eq_ignore_ascii_case(expected)
    }
}

fn resolve_schema_col_index(schema: &Schema, ident: &ast::Ident) -> Option<usize> {
    let mut matched = None;
    for (idx, field) in schema.fields().iter().enumerate() {
        let is_match = if ident.quote_style.is_some() {
            field.name() == &ident.value
        } else {
            field.name().eq_ignore_ascii_case(&ident.value)
        };
        if is_match {
            if matched.is_some() {
                return None;
            }
            matched = Some(idx);
        }
    }
    matched
}

fn resolve_column_expr(
    expr: &ast::Expr,
    table_name: &str,
    alias: Option<&ast::Ident>,
    schema: &Schema,
) -> Option<usize> {
    match expr {
        ast::Expr::Identifier(ident) => resolve_schema_col_index(schema, ident),
        ast::Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            let tbl = &parts[0];
            let tbl_matches = ident_matches_name(tbl, table_name)
                || alias.is_some_and(|a| {
                    if tbl.quote_style.is_some() || a.quote_style.is_some() {
                        tbl.value == a.value
                    } else {
                        tbl.value.eq_ignore_ascii_case(&a.value)
                    }
                });
            if !tbl_matches {
                return None;
            }
            resolve_schema_col_index(schema, &parts[1])
        }
        _ => None,
    }
}

fn parse_simple_literal(expr: &ast::Expr, data_type: &DataType) -> Option<SimpleLiteral> {
    let (negate, value) = match expr {
        ast::Expr::Value(v) => (false, &v.value),
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } => match expr.as_ref() {
            ast::Expr::Value(v) => (true, &v.value),
            _ => return None,
        },
        _ => return None,
    };
    match (data_type, value) {
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            ast::Value::SingleQuotedString(s),
        ) if !negate => Some(SimpleLiteral::Utf8(s.clone())),
        (DataType::Boolean, ast::Value::Boolean(b)) if !negate => Some(SimpleLiteral::Boolean(*b)),
        (DataType::Int64, ast::Value::Number(raw, false)) => {
            let s = if negate {
                format!("-{raw}")
            } else {
                raw.clone()
            };
            s.parse::<i64>().ok().map(SimpleLiteral::Int64)
        }
        (DataType::Int32, ast::Value::Number(raw, false)) => {
            let s = if negate {
                format!("-{raw}")
            } else {
                raw.clone()
            };
            s.parse::<i32>().ok().map(SimpleLiteral::Int32)
        }
        (DataType::UInt64, ast::Value::Number(raw, false)) if !negate => {
            raw.parse::<u64>().ok().map(SimpleLiteral::UInt64)
        }
        (DataType::Float64, ast::Value::Number(raw, false)) => {
            let s = if negate {
                format!("-{raw}")
            } else {
                raw.clone()
            };
            let parsed = s.parse::<f64>().ok()?;
            parsed.is_finite().then_some(SimpleLiteral::Float64(parsed))
        }
        _ => None,
    }
}

fn collect_simple_predicates(
    expr: &ast::Expr,
    table_name: &str,
    alias: Option<&ast::Ident>,
    schema: &Schema,
    out: &mut Vec<SimplePredicate>,
) -> Option<()> {
    match expr {
        ast::Expr::Nested(inner) => {
            collect_simple_predicates(inner, table_name, alias, schema, out)
        }
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            collect_simple_predicates(left, table_name, alias, schema, out)?;
            collect_simple_predicates(right, table_name, alias, schema, out)
        }
        ast::Expr::BinaryOp { left, op, right } => {
            let cmp_op = match op {
                ast::BinaryOperator::Eq => SimpleCmpOp::Eq,
                ast::BinaryOperator::NotEq => SimpleCmpOp::NotEq,
                ast::BinaryOperator::Lt => SimpleCmpOp::Lt,
                ast::BinaryOperator::LtEq => SimpleCmpOp::LtEq,
                ast::BinaryOperator::Gt => SimpleCmpOp::Gt,
                ast::BinaryOperator::GtEq => SimpleCmpOp::GtEq,
                _ => return None,
            };
            if let Some(col_idx) = resolve_column_expr(left, table_name, alias, schema) {
                let literal = parse_simple_literal(right, schema.field(col_idx).data_type())?;
                out.push(SimplePredicate {
                    col_idx,
                    op: cmp_op,
                    literal,
                });
                Some(())
            } else if let Some(col_idx) = resolve_column_expr(right, table_name, alias, schema) {
                let literal = parse_simple_literal(left, schema.field(col_idx).data_type())?;
                out.push(SimplePredicate {
                    col_idx,
                    op: cmp_op.flip(),
                    literal,
                });
                Some(())
            } else {
                None
            }
        }
        _ => None,
    }
}

fn try_plan_simple_table_query(
    table_name: &str,
    schema: &Schema,
    sql: &str,
    bind_values: &[QueryBindValue],
) -> Option<SimpleTableQueryPlan> {
    if !bind_values.is_empty() {
        return None;
    }
    let dialect = GenericDialect {};
    let mut statements = Parser::parse_sql(&dialect, sql).ok()?;
    if statements.len() != 1 {
        return None;
    }
    let Statement::Query(query) = statements.pop()? else {
        return None;
    };
    if query.with.is_some()
        || query.order_by.is_some()
        || query.limit_clause.is_some()
        || query.fetch.is_some()
        || !query.locks.is_empty()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
    {
        return None;
    }
    let SetExpr::Select(select) = *query.body else {
        return None;
    };
    let group_empty = matches!(
        &select.group_by,
        ast::GroupByExpr::Expressions(exprs, mods) if exprs.is_empty() && mods.is_empty()
    );
    if select.distinct.is_some()
        || select.top.is_some()
        || select.into.is_some()
        || !select.lateral_views.is_empty()
        || !group_empty
        || select.having.is_some()
        || select.qualify.is_some()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || !select.named_window.is_empty()
        || select.prewhere.is_some()
        || select.value_table_mode.is_some()
    {
        return None;
    }
    if select.from.len() != 1 {
        return None;
    }
    let table_with_joins = &select.from[0];
    if !table_with_joins.joins.is_empty() {
        return None;
    }
    let TableFactor::Table {
        name,
        alias,
        args: None,
        with_hints,
        version: None,
        with_ordinality: false,
        partitions,
        json_path: None,
        sample: None,
        index_hints,
    } = &table_with_joins.relation
    else {
        return None;
    };
    if !with_hints.is_empty() || !partitions.is_empty() || !index_hints.is_empty() {
        return None;
    }
    if name.0.len() != 1 {
        return None;
    }
    let table_ident = name.0[0].as_ident()?;
    if !ident_matches_name(table_ident, table_name) {
        return None;
    }
    let alias_ident = if let Some(alias) = alias {
        if !alias.columns.is_empty() {
            return None;
        }
        Some(&alias.name)
    } else {
        None
    };

    if select.projection.is_empty() {
        return None;
    }
    let mut projection = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        match item {
            ast::SelectItem::Wildcard(opts) => {
                if opts.opt_ilike.is_some()
                    || opts.opt_exclude.is_some()
                    || opts.opt_except.is_some()
                    || opts.opt_replace.is_some()
                    || opts.opt_rename.is_some()
                {
                    return None;
                }
                projection.extend(0..schema.fields().len());
            }
            ast::SelectItem::UnnamedExpr(expr) => {
                projection.push(resolve_column_expr(expr, table_name, alias_ident, schema)?);
            }
            _ => return None,
        }
    }

    let mut predicates = Vec::new();
    if let Some(selection) = &select.selection {
        collect_simple_predicates(selection, table_name, alias_ident, schema, &mut predicates)?;
    }

    Some(SimpleTableQueryPlan {
        projection,
        predicates,
    })
}

fn eval_simple_cmp(
    col: &dyn arrow::array::Array,
    op: &SimpleCmpOp,
    lit: &SimpleLiteral,
) -> Result<BooleanArray, arrow::error::ArrowError> {
    macro_rules! cmp_with_datum {
        ($rhs:expr) => {{
            let rhs = $rhs;
            match op {
                SimpleCmpOp::Eq => cmp::eq(&col, &rhs),
                SimpleCmpOp::NotEq => cmp::neq(&col, &rhs),
                SimpleCmpOp::Lt => cmp::lt(&col, &rhs),
                SimpleCmpOp::LtEq => cmp::lt_eq(&col, &rhs),
                SimpleCmpOp::Gt => cmp::gt(&col, &rhs),
                SimpleCmpOp::GtEq => cmp::gt_eq(&col, &rhs),
            }
        }};
    }
    match (col.data_type(), lit) {
        (DataType::Utf8, SimpleLiteral::Utf8(s)) => {
            cmp_with_datum!(StringArray::new_scalar(s.as_str()))
        }
        (DataType::LargeUtf8, SimpleLiteral::Utf8(s)) => {
            cmp_with_datum!(LargeStringArray::new_scalar(s.as_str()))
        }
        (DataType::Utf8View, SimpleLiteral::Utf8(s)) => {
            cmp_with_datum!(StringViewArray::new_scalar(s.as_str()))
        }
        (DataType::Int32, SimpleLiteral::Int32(v)) => cmp_with_datum!(Int32Array::new_scalar(*v)),
        (DataType::Int64, SimpleLiteral::Int64(v)) => cmp_with_datum!(Int64Array::new_scalar(*v)),
        (DataType::UInt64, SimpleLiteral::UInt64(v)) => {
            cmp_with_datum!(UInt64Array::new_scalar(*v))
        }
        (DataType::Float64, SimpleLiteral::Float64(v)) => {
            cmp_with_datum!(Float64Array::new_scalar(*v))
        }
        (DataType::Boolean, SimpleLiteral::Boolean(b)) => {
            cmp_with_datum!(BooleanArray::new_scalar(*b))
        }
        _ => Err(arrow::error::ArrowError::ComputeError(
            "mismatched simple predicate column type".into(),
        )),
    }
}

fn execute_simple_table_query(
    plan: &SimpleTableQueryPlan,
    batches: Vec<RecordBatch>,
    policy: QueryPolicy,
) -> Result<Vec<RecordBatch>, QueryError> {
    let schema = schema_for_record_batches(&batches)?;
    let projected_schema = Arc::new(
        schema
            .project(&plan.projection)
            .map_err(|e| QueryError::engine(DataFusionError::ArrowError(Box::new(e), None)))?,
    );
    let mut output = Vec::with_capacity(batches.len());
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let filtered = if plan.predicates.is_empty() {
            batch
        } else {
            let mut mask_opt: Option<BooleanArray> = None;
            for pred in &plan.predicates {
                let step =
                    eval_simple_cmp(batch.column(pred.col_idx).as_ref(), &pred.op, &pred.literal)
                        .map_err(|e| {
                        QueryError::engine(DataFusionError::ArrowError(Box::new(e), None))
                    })?;
                mask_opt = Some(match mask_opt {
                    None => step,
                    Some(prev) => and_kleene(&prev, &step).map_err(|e| {
                        QueryError::engine(DataFusionError::ArrowError(Box::new(e), None))
                    })?,
                });
            }
            let mask = mask_opt.expect("predicates non-empty");
            filter_record_batch(&batch, &mask)
                .map_err(|e| QueryError::engine(DataFusionError::ArrowError(Box::new(e), None)))?
        };
        if filtered.num_rows() == 0 {
            continue;
        }
        let projected = filtered
            .project(&plan.projection)
            .map_err(|e| QueryError::engine(DataFusionError::ArrowError(Box::new(e), None)))?;
        output.push(projected);
    }
    if output.is_empty() {
        output.push(RecordBatch::new_empty(projected_schema));
    }
    enforce_passthrough_policy(output, policy)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uint64_query_bind_maps_to_native_datafusion_scalar() {
        assert_eq!(
            query_bind_value_to_scalar_value(&QueryBindValue::UInt64(u64::MAX)),
            ScalarValue::UInt64(Some(u64::MAX))
        );
    }

    #[tokio::test]
    async fn simple_table_query_fast_path_matches_datafusion_and_falls_back() {
        use arrow::datatypes::Field;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8View, true),
            Field::new("score", DataType::Float64, true),
            Field::new("active", DataType::Boolean, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringViewArray::from(vec![
                    Some("us"),
                    Some("eu"),
                    None,
                    Some("us"),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(10.5),
                    Some(-2.0),
                    Some(5.0),
                    None,
                ])),
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    Some(true),
                    Some(true),
                ])),
            ],
        )
        .unwrap();

        let sql = "SELECT id, score FROM my_view v WHERE v.region = 'us' AND active = true AND score > -1.0";
        let plan = try_plan_simple_table_query("my_view", &schema, sql, &[])
            .expect("simple conjunction should use fast path");
        let fast =
            execute_simple_table_query(&plan, vec![batch.clone()], QueryPolicy::default()).unwrap();
        let df_ctx =
            record_batches_context("my_view", vec![batch.clone()], QueryPolicy::default()).unwrap();
        let df = df_ctx.sql(sql).await.unwrap().collect().await.unwrap();
        assert_eq!(fast.len(), 1);
        assert_eq!(df.len(), 1);
        assert_eq!(fast[0], df[0]);

        // Empty result keeps projected schema.
        let empty_sql = "SELECT region FROM my_view WHERE id > 999";
        let empty_plan = try_plan_simple_table_query("my_view", &schema, empty_sql, &[]).unwrap();
        let empty_fast =
            execute_simple_table_query(&empty_plan, vec![batch.clone()], QueryPolicy::default())
                .unwrap();
        assert_eq!(empty_fast[0].num_rows(), 0);
        assert_eq!(empty_fast[0].schema().fields().len(), 1);
        assert_eq!(empty_fast[0].schema().field(0).name(), "region");

        // Unsupported shapes fall back cleanly to DataFusion (None).
        assert!(try_plan_simple_table_query(
            "my_view",
            &schema,
            "SELECT id FROM my_view WHERE id = 1 OR id = 2",
            &[],
        )
        .is_none());
        assert!(try_plan_simple_table_query(
            "my_view",
            &schema,
            "SELECT id AS x FROM my_view",
            &[],
        )
        .is_none());
        assert!(try_plan_simple_table_query(
            "my_view",
            &schema,
            "SELECT id FROM my_view ORDER BY id",
            &[],
        )
        .is_none());
        assert!(try_plan_simple_table_query(
            "my_view",
            &schema,
            "SELECT id FROM my_view WHERE region = 123",
            &[],
        )
        .is_none());
    }
}

#[cfg(test)]
mod explain_read_tests {
    use super::*;
    use arrow::datatypes::Field;

    const SQL: &str = "EXPLAIN SELECT amount FROM published;";

    fn published_batch() -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "amount",
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(vec![42]))],
        )
        .unwrap()
    }

    async fn read(
        sql: &str,
        binds: &[QueryBindValue],
        policy: QueryPolicy,
    ) -> Result<Vec<RecordBatch>, QueryError> {
        query_record_batches_table_with_bindings_and_policy_and_limiter(
            "published",
            vec![published_batch()],
            sql,
            binds,
            policy,
            None,
        )
        .await
    }

    fn providers() -> Vec<(String, Arc<dyn TableProvider>)> {
        let table = datafusion::datasource::empty::EmptyTable::new(published_batch().schema());
        vec![("published".to_owned(), Arc::new(table))]
    }

    #[tokio::test]
    async fn inlined_views_over_values_and_private_leaves_count_as_provider_scans() {
        let policy = QueryPolicy::default();
        let permit = acquire_query_permit(policy, None).unwrap();
        let context = session_context(policy).unwrap();
        let batch = published_batch();
        context.register_batch("private_leaf", batch).unwrap();
        for definition in [
            "SELECT column1 AS amount FROM (VALUES (42))",
            "SELECT amount FROM private_leaf",
        ] {
            let view = context.sql(definition).await.unwrap().into_view();
            let tables = vec![("published".to_owned(), view)];
            let batches =
                explain_table_providers(tables, SQL, policy, &permit, ExplainOptions::default())
                    .await
                    .unwrap();
            assert_eq!(batches[0].num_rows(), 2, "{definition}");
        }
    }

    #[tokio::test]
    async fn unused_view_and_spoofed_alias_do_not_count_as_a_provider_scan() {
        let policy = QueryPolicy::default();
        let permit = acquire_query_permit(policy, None).unwrap();
        let view = session_context(policy)
            .unwrap()
            .sql("SELECT 42 AS amount")
            .await
            .unwrap()
            .into_view();
        let sql = "EXPLAIN WITH unused AS (SELECT * FROM published)
                   SELECT amount FROM (SELECT 42 AS amount) AS published";
        let err = explain_table_providers(
            vec![("published".to_owned(), view)],
            sql,
            policy,
            &permit,
            ExplainOptions::default(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("must scan at least one"), "{err}");
    }

    #[tokio::test]
    async fn constant_explain_accepts_recursive_work_tables_in_the_step() {
        let policy = QueryPolicy::default();
        let permit = acquire_query_permit(policy, None).unwrap();
        for sql in [
            "EXPLAIN WITH RECURSIVE nodes AS (
                 SELECT 1 AS id UNION ALL SELECT id + 1 AS id FROM nodes WHERE id < 10
             ) SELECT * FROM nodes",
            "EXPLAIN WITH RECURSIVE t(n) AS (
                 SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 10
             ) SELECT * FROM t",
            "EXPLAIN WITH RECURSIVE recursive_cte AS (
                 SELECT 1 AS val UNION ALL (
                     WITH sub_cte AS (SELECT 2 AS val)
                     SELECT 2 AS val FROM recursive_cte CROSS JOIN sub_cte
                     WHERE recursive_cte.val < 2
                 )
             ) SELECT * FROM recursive_cte",
            "EXPLAIN WITH RECURSIVE numbers AS (
                 SELECT 1 AS n UNION ALL SELECT n + 1 FROM numbers WHERE n < 10
             ) SELECT * FROM numbers",
            "EXPLAIN WITH RECURSIVE r AS (
                 SELECT 0 AS k, 0 AS v UNION ALL (SELECT * FROM r ORDER BY v LIMIT 1)
             ) SELECT * FROM r LIMIT 5",
        ] {
            let batches = explain_constant_query(sql, policy, &permit, ExplainOptions::default())
                .await
                .unwrap();
            let plans = batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert!(plans.value(0).contains("RecursiveQuery:"), "{sql}");
        }
    }

    #[tokio::test]
    async fn recursive_explain_requires_a_real_provider_and_does_not_expand_published_reads() {
        let policy = QueryPolicy::default();
        let permit = acquire_query_permit(policy, None).unwrap();
        let sql = "EXPLAIN WITH RECURSIVE r(n) AS (
                       SELECT amount FROM published UNION ALL SELECT n + 1 FROM r WHERE n < 50
                   ) SELECT * FROM r";
        let options = ExplainOptions::default();
        explain_table_providers(providers(), sql, policy, &permit, options.clone())
            .await
            .unwrap();
        let err = read(sql, &[], policy).await.unwrap_err();
        assert!(err.to_string().contains("scans table `r`"), "{err}");
        assert!(
            explain_constant_query(sql, policy, &permit, options.clone())
                .await
                .is_err()
        );

        let unused = "EXPLAIN WITH RECURSIVE unused AS (SELECT * FROM published),
                      r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5)
                      SELECT * FROM r";
        let err = explain_table_providers(providers(), unused, policy, &permit, options)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("must scan at least one"), "{err}");
    }

    #[test]
    fn recursive_binding_checks_type_names_position_and_source_identity() {
        use datafusion::{
            datasource::{empty::EmptyTable, provider_as_source},
            logical_expr::{lit, LogicalPlanBuilder, RecursiveQuery},
        };

        let scan = |name: &str, provider: Arc<dyn TableProvider>| {
            LogicalPlanBuilder::scan(name, provider_as_source(provider), None)
                .unwrap()
                .build()
                .unwrap()
        };
        let work = |name: &str, binding: &str| {
            let table = CteWorkTable::new(binding, published_batch().schema());
            scan(name, Arc::new(table))
        };
        let anchor = LogicalPlanBuilder::values(vec![vec![lit(1_i64)]])
            .unwrap()
            .build()
            .unwrap();
        let recursive = |seed: LogicalPlan, step: LogicalPlan| {
            LogicalPlan::RecursiveQuery(
                RecursiveQuery::try_new("r".into(), Arc::new(seed), Arc::new(step), false).unwrap(),
            )
        };
        let bound = work("r", "r");
        let ordinary = scan("r", Arc::new(EmptyTable::new(published_batch().schema())));
        let union = |other| {
            LogicalPlanBuilder::from(bound.clone())
                .union(other)
                .unwrap()
                .build()
                .unwrap()
        };
        let validate = |plan: &LogicalPlan| {
            validate_logical_plan_scans_only_allowed_tables(plan, ReadScope::Constant)
        };
        let valid = recursive(anchor.clone(), bound.clone());
        validate(&valid).unwrap();
        let providers = ReadScope::Providers {
            names: &["r"],
            views: &HashMap::new(),
        };
        // Neither a genuine self-reference nor a detached work table can
        // satisfy the requirement to scan a provider with the same name.
        assert!(validate_logical_plan_scans_only_allowed_tables(&valid, providers).is_err());
        assert!(validate_logical_plan_scans_only_allowed_tables(&bound, providers).is_err());

        for invalid in [
            bound.clone(),
            recursive(bound.clone(), bound.clone()),
            recursive(anchor.clone(), work("r", "other")),
            recursive(anchor.clone(), work("other", "other")),
            recursive(anchor.clone(), work("public.r", "r")),
            recursive(anchor.clone(), union(ordinary)),
            recursive(anchor, union(work("r", "r"))),
        ] {
            assert!(validate(&invalid).is_err(), "{invalid:?}");
        }
    }

    #[tokio::test]
    async fn sorted_union_view_keeps_its_private_scans_behind_the_registered_alias() {
        let policy = QueryPolicy::default();
        let permit = acquire_query_permit(policy, None).unwrap();
        let context = session_context(policy).unwrap();
        context.register_batch("u1", published_batch()).unwrap();
        context.register_batch("u2", published_batch()).unwrap();
        context
            .sql(
                "CREATE VIEW v1 AS
                 SELECT amount FROM u1 UNION ALL SELECT amount FROM u2 ORDER BY amount",
            )
            .await
            .unwrap();
        let view = context.table_provider("v1").await.unwrap();
        let options = ExplainOptions::default();
        explain_table_providers(
            vec![("v1".into(), Arc::clone(&view))],
            "EXPLAIN SELECT * FROM v1",
            policy,
            &permit,
            options.clone(),
        )
        .await
        .unwrap();
        assert!(explain_table_providers(
            vec![("v1".into(), view)],
            "EXPLAIN SELECT * FROM v1 UNION ALL SELECT * FROM u1",
            policy,
            &permit,
            options,
        )
        .await
        .is_err());
    }

    #[tokio::test]
    async fn view_alias_cannot_hide_a_replaced_source_even_with_the_same_schema() {
        use datafusion::datasource::{empty::EmptyTable, provider_as_source};

        let context = session_context(QueryPolicy::default()).unwrap();
        context
            .register_batch("private", published_batch())
            .unwrap();
        let registered = context
            .table("private")
            .await
            .unwrap()
            .into_unoptimized_plan();
        let mut replaced = registered.clone();
        let LogicalPlan::TableScan(scan) = &mut replaced else {
            panic!("expected a table scan");
        };
        scan.source = provider_as_source(Arc::new(EmptyTable::new(scan.source.schema())));
        assert_eq!(registered, replaced);
        let views = HashMap::from([(TableReference::bare("v1"), registered)]);
        let alias = SubqueryAlias::try_new(Arc::new(replaced), "v1").unwrap();
        assert!(!registered_view_matches(&views, &alias).unwrap());
    }

    #[tokio::test]
    async fn provider_explain_uses_the_supplied_physical_source_and_only_its_names() {
        let policy = QueryPolicy::default();
        let permit = acquire_query_permit(policy, None).unwrap();
        let mut options = ExplainOptions::default();
        options.explain.get_or_insert_default().physical_plan_only = true;
        let batches = explain_table_providers(providers(), SQL, policy, &permit, options.clone())
            .await
            .unwrap();
        assert_eq!(batches[0].num_rows(), 1);
        let plans = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(plans.value(0).contains("EmptyExec"));

        for name in ["", "  ", "public.published"] {
            let mut tables = providers();
            tables[0].0 = name.to_owned();
            assert!(
                explain_table_providers(tables, SQL, policy, &permit, options.clone())
                    .await
                    .is_err()
            );
        }

        for sql in [
            "SELECT amount FROM published",
            "EXPLAIN ANALYZE SELECT * FROM published",
            "EXPLAIN DELETE FROM published",
            "EXPLAIN SELECT * FROM published; SELECT 1",
            "EXPLAIN SELECT $1 FROM published",
            "EXPLAIN SELECT 1",
            "EXPLAIN SELECT * FROM public.published",
            "EXPLAIN SELECT (SELECT 1 FROM other) FROM published",
            "EXPLAIN SELECT * FROM published JOIN public.generate_series(1, 2) g ON true",
            "EXPLAIN SELECT * FROM generate_series(1, 2)",
            "EXPLAIN WITH unused AS (SELECT * FROM published) SELECT * FROM range(1, 5)",
            "EXPLAIN WITH unused AS (SELECT * FROM published) SELECT 1",
        ] {
            assert!(
                explain_table_providers(providers(), sql, policy, &permit, options.clone())
                    .await
                    .is_err(),
                "{sql}"
            );
        }
        assert!(
            explain_table_providers(vec![], SQL, policy, &permit, options)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn constant_explain_is_source_free_and_requires_explicit_opt_in() {
        let policy = QueryPolicy::default();
        let permit = acquire_query_permit(policy, None).unwrap();
        let mut options = ExplainOptions::default();
        options.explain.get_or_insert_default().logical_plan_only = true;
        for sql in [
            "EXPLAIN SELECT 1",
            "EXPLAIN VALUES (1), (2)",
            "EXPLAIN WITH v AS (SELECT '$1' AS s) SELECT s FROM v",
        ] {
            let batches = explain_constant_query(sql, policy, &permit, options.clone())
                .await
                .unwrap();
            assert_eq!(
                batches[0].column(0).as_any().downcast_ref::<StringArray>(),
                Some(&StringArray::from(vec!["logical_plan"]))
            );
            assert!(read(sql, &[], policy).await.is_err(), "{sql}");
            assert!(
                query_multi_table_with_explain_options(
                    vec![],
                    sql,
                    &[],
                    policy,
                    &permit,
                    options.clone(),
                )
                .await
                .is_err(),
                "{sql}"
            );
        }
        for sql in [
            SQL,
            "SELECT 1",
            "EXPLAIN ANALYZE SELECT 1",
            "EXPLAIN CREATE TABLE x AS SELECT 1",
            "EXPLAIN SELECT 1 INTO copied",
            "EXPLAIN SELECT 1; SELECT 2",
            "EXPLAIN SELECT (SELECT 1 FROM published)",
            "EXPLAIN WITH x AS (SELECT * FROM published) SELECT 1",
            "EXPLAIN SELECT * FROM generate_series(1, (SELECT max(amount) FROM published))",
            "EXPLAIN SELECT * FROM UNNEST((SELECT array_agg(amount) FROM published))",
            "EXPLAIN SELECT (SELECT CAST($1 AS INT))",
            "EXPLAIN WITH x AS (SELECT CAST($1 AS INT)) SELECT 1",
            "EXPLAIN VALUES (?)",
        ] {
            assert!(
                explain_constant_query(sql, policy, &permit, options.clone())
                    .await
                    .is_err(),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn series_explain_preserves_df56_plan_text_without_a_catalog() {
        let policy = QueryPolicy::default();
        let permit = acquire_query_permit(policy, None).unwrap();
        for function in ["generate_series", "range"] {
            let sql = format!("EXPLAIN SELECT * FROM {function}(1, 5)");
            assert!(extract_sql_referenced_tables(&sql, policy).is_err());
            assert!(extract_explain_plan_tables(&sql, policy)
                .unwrap()
                .is_empty());
            let batches = explain_constant_query(&sql, policy, &permit, ExplainOptions::default())
                .await
                .unwrap();
            assert_eq!(batches.len(), 1);
            let expected = StringArray::from_iter_values([
                format!("TableScan: {function}() projection=[value]"),
                format!(
                    "LazyMemoryExec: partitions=1, batch_generators=[{function}: start=1, end=5, batch_size=8192]\n"
                ),
            ]);
            assert_eq!(
                batches[0].column(1).as_any().downcast_ref::<StringArray>(),
                Some(&expected)
            );
        }
        for sql in [
            "EXPLAIN WITH s AS (SELECT * FROM generate_series(10)) SELECT count(*) FROM s",
            "EXPLAIN SELECT * FROM range(DATE '1992-09-01', NULL::DATE, INTERVAL '1' MONTH)",
            "EXPLAIN SELECT * FROM generate_series(3, 1, -1) UNION ALL SELECT * FROM range(1, 4)",
            "EXPLAIN SELECT * FROM UNNEST([1, 2])",
        ] {
            assert!(extract_sql_referenced_tables(sql, policy).is_err(), "{sql}");
            assert!(extract_explain_plan_tables(sql, policy).unwrap().is_empty());
            explain_constant_query(sql, policy, &permit, ExplainOptions::default())
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn local_explain_factors_do_not_expand_published_reads() {
        let policy = QueryPolicy::default();
        let permit = acquire_query_permit(policy, None).unwrap();
        for sql in [
            "EXPLAIN SELECT * FROM published JOIN generate_series(1, 2) AS g ON true",
            "EXPLAIN SELECT * FROM published p WHERE EXISTS (SELECT 1 FROM range(1, 5) r WHERE p.amount > r.value)",
            "EXPLAIN SELECT * FROM (SELECT make_array(amount) AS items FROM published) p,
             UNNEST(p.items) AS u(i)",
            "EXPLAIN SELECT amount, i FROM published p CROSS JOIN LATERAL
             (SELECT * FROM UNNEST(generate_series(1, amount))) AS series(i)",
        ] {
            assert!(extract_sql_referenced_tables(sql, policy).is_err(), "{sql}");
            assert_eq!(extract_explain_plan_tables(sql, policy).unwrap(), ["published"]);
            explain_table_providers(providers(), sql, policy, &permit, ExplainOptions::default())
                .await
                .unwrap_or_else(|err| panic!("{sql}: {err}"));
            assert!(read(sql, &[], policy).await.is_err(), "{sql}");
        }
    }

    #[tokio::test]
    async fn series_names_are_not_catalog_permissions() {
        let policy = QueryPolicy::default();
        let permit = acquire_query_permit(policy, None).unwrap();
        for name in ["range", "generate_series", "range()", "generate_series()"] {
            let sql = format!(
                r#"EXPLAIN SELECT * FROM "{name}" t CROSS JOIN range(1, 5) r CROSS JOIN generate_series(1, 2) g"#
            );
            assert_eq!(extract_explain_plan_tables(&sql, policy).unwrap(), [name]);
            assert!(
                explain_constant_query(&sql, policy, &permit, ExplainOptions::default())
                    .await
                    .is_err()
            );
        }
        for sql in [
            "EXPLAIN SELECT * FROM public.range(1, 5)",
            "EXPLAIN SELECT * FROM read_parquet('private.parquet')",
            "EXPLAIN SELECT * FROM UNNEST((SELECT * FROM read_csv('private.csv')))",
            "EXPLAIN SELECT * FROM range(1, 5); DELETE FROM published",
            "EXPLAIN SELECT * FROM range(1, $1)",
            "EXPLAIN SELECT * FROM generate_series(1, random())",
            "EXPLAIN SELECT * FROM range(1, (SELECT 2))",
            "EXPLAIN ANALYZE SELECT * FROM range(1, 5)",
        ] {
            assert!(extract_sql_referenced_tables(sql, policy).is_err(), "{sql}");
            assert!(extract_explain_plan_tables(sql, policy).is_err(), "{sql}");
        }
    }

    #[test]
    fn plan_discovery_requires_one_unparameterized_explain_and_respects_sql_limits() {
        let policy = QueryPolicy::default();
        let plain = "SELECT amount FROM published";
        assert_eq!(
            extract_sql_referenced_tables(plain, policy).unwrap(),
            ["published"]
        );
        assert_eq!(
            extract_sql_referenced_tables(SQL, policy).unwrap(),
            ["published"]
        );
        assert_eq!(
            extract_explain_plan_tables(SQL, policy).unwrap(),
            ["published"]
        );
        for sql in [
            plain,
            "SELECT * FROM range(1, 5)",
            "EXPLAIN SELECT $1 FROM published",
            "EXPLAIN WITH s AS (SELECT $1) SELECT * FROM s",
            "EXPLAIN DELETE FROM published",
            "EXPLAIN SELECT * INTO copy FROM published",
            "EXPLAIN SELECT * FROM published; SELECT 1",
        ] {
            assert!(extract_explain_plan_tables(sql, policy).is_err(), "{sql}");
        }
        let short = QueryPolicy {
            max_sql_bytes: Some(1),
            ..policy
        };
        assert!(matches!(
            extract_explain_plan_tables(SQL, short),
            Err(QueryError::Policy(QueryPolicyError::SqlTextTooLarge { .. }))
        ));
    }

    #[tokio::test]
    async fn explain_only_paths_enforce_permit_sql_and_output_limits() {
        let policy = QueryPolicy::default();
        let permit = acquire_query_permit(policy, None).unwrap();
        let options = ExplainOptions::default();
        let limited = QueryPolicy {
            max_concurrent_queries: Some(1),
            ..policy
        };
        assert!(matches!(
            explain_table_providers(providers(), SQL, limited, &permit, options.clone()).await,
            Err(QueryError::Policy(
                QueryPolicyError::ConcurrencyLimiterRequired { .. }
            ))
        ));
        let short = QueryPolicy {
            max_sql_bytes: Some(1),
            ..policy
        };
        assert!(matches!(
            explain_constant_query("EXPLAIN SELECT 1", short, &permit, options.clone()).await,
            Err(QueryError::Policy(QueryPolicyError::SqlTextTooLarge { .. }))
        ));
        let one_row = QueryPolicy {
            max_output_rows: Some(1),
            ..policy
        };
        for result in [
            explain_table_providers(providers(), SQL, one_row, &permit, options.clone()).await,
            explain_constant_query("EXPLAIN SELECT 1", one_row, &permit, options).await,
        ] {
            assert!(matches!(
                result,
                Err(QueryError::Policy(
                    QueryPolicyError::OutputRowsExceeded { .. }
                ))
            ));
        }
    }

    fn effective_explain_options(context: &SessionContext) -> ExplainOptions {
        let state = context.state();
        let config = state.config_options();
        ExplainOptions {
            optimizer: Some(Box::new(config.optimizer.clone())),
            explain: Some(config.explain.clone()),
            parquet_pushdown_filters: Some(config.execution.parquet.pushdown_filters),
            collect_statistics: Some(config.execution.collect_statistics),
            use_row_number_estimates_to_optimize_partitioning: Some(
                config
                    .execution
                    .use_row_number_estimates_to_optimize_partitioning,
            ),
            enable_recursive_ctes: Some(config.execution.enable_recursive_ctes),
            enable_subquery_sort_elimination: Some(
                config.sql_parser.enable_subquery_sort_elimination,
            ),
            time_zone: Some(config.execution.time_zone.clone()),
        }
    }

    #[tokio::test]
    async fn explain_partition_estimates_override_only_the_requested_fork() {
        let factory = DataFusionSessionFactory::from_policy(QueryPolicy::default());
        let baseline = factory.session_context(ExplainOptions::default()).unwrap();
        let defaults = effective_explain_options(&baseline);
        for value in [false, true] {
            let options = ExplainOptions {
                use_row_number_estimates_to_optimize_partitioning: Some(value),
                ..ExplainOptions::default()
            };
            let fork = factory.session_context(options).unwrap();
            let mut expected = defaults.clone();
            expected.use_row_number_estimates_to_optimize_partitioning = Some(value);
            assert_eq!(effective_explain_options(&fork), expected);
            assert_eq!(effective_explain_options(&baseline), defaults);
            let next = factory.session_context(ExplainOptions::default()).unwrap();
            assert_eq!(effective_explain_options(&next), defaults);
        }
    }

    #[tokio::test]
    async fn explain_optimizer_and_execution_overrides_are_request_local() {
        let factory = DataFusionSessionFactory::from_policy(QueryPolicy::default());
        let effective =
            |options| effective_explain_options(&factory.session_context(options).unwrap());
        let defaults = effective(ExplainOptions::default());
        let mut overrides = defaults.clone();
        let optimizer = overrides.optimizer.as_mut().unwrap();
        optimizer.repartition_aggregations = false;
        optimizer.repartition_joins = false;
        optimizer.prefer_hash_join = false;
        optimizer.repartition_windows = false;
        optimizer.enable_window_limits = false;
        optimizer.enable_piecewise_merge_join = true;
        optimizer.preserve_file_partitions = 17;
        overrides.explain.as_mut().unwrap().physical_plan_only = true;
        overrides.parquet_pushdown_filters = Some(true);
        overrides.collect_statistics = Some(false);
        overrides.enable_recursive_ctes = Some(false);
        overrides.enable_subquery_sort_elimination = Some(false);
        overrides.time_zone = Some(Some("America/Denver".parse().unwrap()));
        assert_eq!(effective(overrides.clone()), overrides);
        assert_eq!(effective(ExplainOptions::default()), defaults);
    }

    async fn assert_replayed_explain(sql: &str, set: &str, reset: &str) {
        use arrow::array::{ArrayRef, TimestampNanosecondArray};

        let policy = QueryPolicy::default();
        let permit = acquire_query_permit(policy, None).unwrap();
        let replay = session_context(policy).unwrap();
        let amounts: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let times: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![2, 1]));
        let batch = RecordBatch::try_from_iter([("amount", amounts), ("ts", times)]).unwrap();
        let table = Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap());
        replay.register_table("published", table.clone()).unwrap();
        let isolated = |options| {
            explain_table_providers(
                vec![("published".into(), table.clone())],
                sql,
                policy,
                &permit,
                options,
            )
        };
        let baseline = replay.sql(sql).await.unwrap().collect().await.unwrap();
        for statement in [set, reset] {
            replay
                .sql(statement)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let options = effective_explain_options(&replay);
            let expected = replay.sql(sql).await.unwrap().collect().await.unwrap();
            if statement == set {
                assert_ne!(expected, baseline, "{statement}");
            } else {
                assert_eq!(expected, baseline, "{statement}");
            }
            assert_eq!(isolated(options).await.unwrap(), expected, "{statement}");
            assert_eq!(isolated(ExplainOptions::default()).await.unwrap(), baseline);
        }
    }

    #[tokio::test]
    async fn explain_replays_subquery_sort_elimination_and_reset() {
        assert_replayed_explain(
            "EXPLAIN SELECT amount FROM (SELECT amount FROM published ORDER BY ts) AS t",
            "SET datafusion.sql_parser.enable_subquery_sort_elimination = false",
            "RESET datafusion.sql_parser.enable_subquery_sort_elimination",
        )
        .await;
    }

    #[tokio::test]
    async fn explain_replays_execution_time_zone_and_reset() {
        assert_replayed_explain(
            "EXPLAIN SELECT ts FROM published WHERE ts = '2024-07-01T18:00:00Z'::timestamptz",
            "SET datafusion.execution.time_zone = 'America/Denver'",
            "RESET datafusion.execution.time_zone",
        )
        .await;
    }

    #[tokio::test]
    async fn explain_checks_base_tables_including_nested_reads_before_planning() {
        let policy = QueryPolicy::default();
        let cte = "EXPLAIN WITH v AS (SELECT amount FROM published) SELECT * FROM v";
        assert_eq!(
            extract_sql_referenced_tables(cte, policy).unwrap(),
            ["published"]
        );
        read(cte, &[], policy).await.unwrap();
        let scalar = "EXPLAIN SELECT (SELECT max(amount) FROM published)";
        assert_eq!(
            extract_sql_referenced_tables(scalar, policy).unwrap(),
            ["published"]
        );
        read(scalar, &[], policy).await.unwrap();

        for sql in [
            "EXPLAIN SELECT 1",
            "EXPLAIN SELECT * FROM unpublished",
            "EXPLAIN SELECT * FROM published UNION ALL SELECT * FROM unpublished",
            "EXPLAIN SELECT (SELECT max(amount) FROM unpublished) FROM published",
            "EXPLAIN WITH v AS (SELECT * FROM unpublished) SELECT * FROM published JOIN v ON true",
        ] {
            let err = read(sql, &[], policy).await.unwrap_err();
            assert!(
                err.to_string()
                    .contains("published materialized views only"),
                "{sql}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn explain_rejects_unsupported_inputs_and_multiple_statements() {
        let policy = QueryPolicy::default();
        for sql in [
            "EXPLAIN ANALYZE SELECT * FROM published",
            "EXPLAIN DELETE FROM published",
            "EXPLAIN SELECT * INTO copied FROM published",
            "EXPLAIN SELECT * FROM public.published",
            "EXPLAIN SELECT * FROM (SELECT * FROM public.published) AS v",
            "EXPLAIN SELECT * FROM published JOIN generate_series(1, 2) AS g ON true",
            "EXPLAIN SELECT * FROM published JOIN unknown_series(1, 2) AS g ON true",
            "EXPLAIN SELECT * FROM published; SELECT * FROM published",
            "SELECT * FROM published; EXPLAIN SELECT * FROM published",
        ] {
            assert!(extract_sql_referenced_tables(sql, policy).is_err(), "{sql}");
            assert!(read(sql, &[], policy).await.is_err(), "{sql}");
        }
        let err = read(
            "EXPLAIN SELECT * FROM published WHERE amount = $1",
            &[QueryBindValue::Int64(42)],
            policy,
        )
        .await
        .unwrap_err();
        assert!(err
            .to_string()
            .contains("EXPLAIN does not accept parameters"));
    }

    #[tokio::test]
    async fn explain_preserves_ordered_schema_and_exact_df56_plan_text_at_row_limit() {
        let policy = QueryPolicy {
            max_output_rows: Some(2),
            ..QueryPolicy::default()
        };
        let expected = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("plan_type", DataType::Utf8, false),
                Field::new("plan", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["logical_plan", "physical_plan"])),
                Arc::new(StringArray::from(vec![
                    "TableScan: published projection=[amount]",
                    "DataSourceExec: partitions=1, partition_sizes=[1]\n",
                ])),
            ],
        )
        .unwrap();
        assert_eq!(read(SQL, &[], policy).await.unwrap(), vec![expected]);
    }

    #[tokio::test]
    async fn explain_options_select_exact_plan_rows_without_leaking_across_requests() {
        let tables = || vec![("published".to_owned(), vec![published_batch()])];
        let policy = QueryPolicy::default();
        let permit = acquire_query_permit(policy, None).unwrap();
        let one_row = QueryPolicy {
            max_output_rows: Some(1),
            ..policy
        };
        let mut logical = ExplainOptions::default();
        logical.explain.get_or_insert_default().logical_plan_only = true;
        let mut physical = ExplainOptions::default();
        physical.explain.get_or_insert_default().physical_plan_only = true;
        let bytes = QueryPolicy {
            max_output_bytes: Some(1),
            ..policy
        };
        assert!(matches!(
            query_multi_table_with_explain_options(
                tables(),
                SQL,
                &[],
                bytes,
                &permit,
                logical.clone(),
            )
            .await,
            Err(QueryError::Policy(
                QueryPolicyError::OutputBytesExceeded { .. }
            ))
        ));

        for sql in [SQL, "EXPLAIN SELECT (SELECT max(amount) FROM published)"] {
            let expected = read(sql, &[], policy).await.unwrap();
            assert_eq!(expected.len(), 1);
            let kinds = StringArray::from(vec!["logical_plan", "physical_plan"]);
            assert_eq!(
                expected[0].column(0).as_any().downcast_ref::<StringArray>(),
                Some(&kinds)
            );

            for (options, index) in [(logical.clone(), 0), (physical.clone(), 1)] {
                let selected = query_multi_table_with_explain_options(
                    tables(),
                    sql,
                    &[],
                    one_row,
                    &permit,
                    options,
                )
                .await
                .unwrap();
                assert_eq!(selected, vec![expected[0].slice(index, 1)]);

                let both = query_multi_table_record_batches_with_bindings_and_policy_and_permit(
                    tables(),
                    sql,
                    &[],
                    policy,
                    &permit,
                )
                .await
                .unwrap();
                assert_eq!(both, expected);
            }
        }
    }

    #[tokio::test]
    async fn explain_enforces_output_limits_without_truncating_the_plan() {
        let rows = QueryPolicy {
            max_output_rows: Some(1),
            ..QueryPolicy::default()
        };
        assert!(matches!(
            read(SQL, &[], rows).await,
            Err(QueryError::Policy(QueryPolicyError::OutputRowsExceeded {
                observed_rows: 2,
                max_rows: 1,
            }))
        ));
        let bytes = QueryPolicy {
            max_output_bytes: Some(1),
            ..QueryPolicy::default()
        };
        assert!(matches!(
            read(SQL, &[], bytes).await,
            Err(QueryError::Policy(QueryPolicyError::OutputBytesExceeded {
                observed_bytes,
                max_bytes: 1,
            })) if observed_bytes > 1
        ));
    }
}
