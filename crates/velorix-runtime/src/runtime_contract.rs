use std::{
    collections::{BTreeSet, HashMap},
    future::Future,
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
    },
    common::ScalarValue,
    dataframe::DataFrame,
    datasource::MemTable,
    error::DataFusionError,
    execution::{
        runtime_env::RuntimeEnvBuilder,
        session_state::{SessionState, SessionStateBuilder},
    },
    logical_expr::LogicalPlan,
    prelude::{SessionConfig, SessionContext},
    sql::sqlparser::{
        ast::{self, SetExpr, Statement, TableFactor, With},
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

    fn session_context(self) -> Result<SessionContext, QueryError> {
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

        let state = SessionStateBuilder::new_from_existing(template)
            .with_catalog_list(catalogs)
            .with_runtime_env(runtime_env)
            .build();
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

pub async fn query_record_batches_table_with_bindings_and_policy_and_permit(
    table_name: &str,
    batches: Vec<RecordBatch>,
    sql: &str,
    bind_values: &[QueryBindValue],
    policy: QueryPolicy,
    permit: &QueryExecutionPermit,
) -> Result<Vec<RecordBatch>, QueryError> {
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
        .run_planning(async {
            let dataframe = context.sql(sql).await.map_err(map_datafusion_error)?;
            let dataframe = apply_bind_values(dataframe, bind_values)?;
            // Validate scanned tables on the unoptimized logical plan so
            // constant-folded predicates (e.g. WHERE false) still succeed and
            // we avoid optimizing the plan twice.
            validate_logical_plan_scans_only_allowed_tables(dataframe.logical_plan(), &allowed)?;
            Ok(dataframe)
        })
        .await?;

    collect_with_policy(dataframe, policy, limits).await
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
    if tables.is_empty() {
        return Err(QueryError::engine(DataFusionError::Plan(
            "query must reference at least one materialized view".to_string(),
        )));
    }
    let context = session_context(policy)?;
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
        .run_planning(async {
            let dataframe = context.sql(sql).await.map_err(map_datafusion_error)?;
            let dataframe = apply_bind_values(dataframe, bind_values)?;
            validate_logical_plan_scans_only_allowed_tables(
                dataframe.logical_plan(),
                &allowed_refs,
            )?;
            Ok(dataframe)
        })
        .await?;
    collect_with_policy(dataframe, policy, limits).await
}

/// Parses a single read-only SQL query and returns the deduplicated list of
/// referenced base table names (excluding CTE aliases defined in `WITH`).
pub fn extract_sql_referenced_tables(
    sql: &str,
    policy: QueryPolicy,
) -> Result<Vec<String>, QueryError> {
    policy.validate().map_err(QueryError::from)?;
    validate_sql_text_policy(sql, policy).map_err(QueryError::from)?;
    let dialect = GenericDialect {};
    let statements = Parser::parse_sql(&dialect, sql)
        .map_err(|e| QueryError::engine(DataFusionError::Plan(format!("invalid SQL: {e}"))))?;
    let [statement] = statements.as_slice() else {
        return Err(QueryError::engine(DataFusionError::Plan(
            "query must contain exactly one SQL statement".to_string(),
        )));
    };
    let Statement::Query(query) = statement else {
        return Err(QueryError::engine(DataFusionError::Plan(
            "only read-only SELECT/WITH/VALUES queries are supported".to_string(),
        )));
    };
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
        .run_planning(async {
            let dataframe = context.sql(sql).await.map_err(map_datafusion_error)?;
            let dataframe = apply_bind_values(dataframe, bind_values)?;
            validate_logical_plan_scans_only_allowed_tables(
                dataframe.logical_plan(),
                &[table_name],
            )?;
            Ok(())
        })
        .await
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
        Some(fetch) => dataframe
            .limit(0, Some(fetch))
            .map_err(map_datafusion_error)?,
        None => dataframe,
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

fn validate_logical_plan_scans_only_allowed_tables(
    plan: &LogicalPlan,
    allowed_tables: &[&str],
) -> Result<(), QueryError> {
    let mut scanned_tables = Vec::new();
    collect_logical_plan_table_scans(plan, &mut scanned_tables);
    if scanned_tables.is_empty() {
        return Err(QueryError::engine(DataFusionError::Plan(format!(
            "query must scan at least one allowed view ({})",
            allowed_tables.join(", ")
        ))));
    }
    for scanned_table in scanned_tables {
        if !allowed_tables
            .iter()
            .any(|allowed| scanned_table.eq_ignore_ascii_case(allowed))
        {
            return Err(QueryError::engine(DataFusionError::Plan(format!(
                "query scans table `{scanned_table}` which is not an allowed materialized view"
            ))));
        }
    }
    Ok(())
}

fn collect_logical_plan_table_scans<'a>(plan: &'a LogicalPlan, scanned_tables: &mut Vec<&'a str>) {
    if let LogicalPlan::TableScan(scan) = plan {
        scanned_tables.push(scan.table_name.table());
    }
    for input in plan.inputs() {
        collect_logical_plan_table_scans(input, scanned_tables);
    }
}

fn session_context(policy: QueryPolicy) -> Result<SessionContext, QueryError> {
    DataFusionSessionFactory::from_policy(policy).session_context()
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
