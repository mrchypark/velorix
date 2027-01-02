//! Stateless vectorized scalar expression boundary powered by Apache DataFusion.
//!
//! This module follows the Arroyo / ArkFlow architecture boundary:
//! - Apache DataFusion handles SQL parsing, type inference, Arrow physical type
//!   support (`LargeUtf8`, `Utf8View`, `Dictionary`, `Decimal128`, arrays,
//!   structs, timestamps with timezones, etc.), and vectorized
//!   `Arc<dyn PhysicalExpr>` evaluation over Arrow `RecordBatch` slices.
//! - Velorix owns all stateful streaming concerns outside this module:
//!   delta/retraction weights, incremental joins/aggregates, event-time
//!   watermarks/windows, `exact_integer_avg`, `exact_percentile`, checkpoint
//!   recovery, and metadata.
//!
//! To prevent silent semantic drift across DataFusion upgrades, every compiled
//! expression carries a deterministic `identity_hash` pinned to
//! [`DATAFUSION_SCALAR_BACKEND_ID`], the input Arrow schema, the output Arrow
//! schema, session time zone and canonical SQL projection/predicate text.

use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray};
use arrow::compute::{concat_batches, filter_record_batch};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::empty::EmptyTable;
use datafusion::logical_expr::{Expr, LogicalPlan, Volatility};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::{SessionConfig, SessionContext};
use thiserror::Error;
use velorix_core::view_contract::stable_bytes_hash;

mod list_expand;

/// Pinned backend identity included in every compiled expression's
/// `identity_hash`. Bump this identifier whenever DataFusion is upgraded or
/// admission rules change so incompatible checkpoints fail closed on restore.
pub const DATAFUSION_SCALAR_BACKEND_ID: &str = "datafusion-56.0.0-stateless-physical-expr-v1";

/// Equal SQL and output types need not imply equal values (e.g. a round trip
/// through TIMESTAMPTZ). Keep the SQL hash tied to the original statement.
pub fn scalar_planner_identity(session_time_zone: Option<&str>) -> String {
    match session_time_zone {
        None => DATAFUSION_SCALAR_BACKEND_ID.to_owned(),
        Some(zone) => format!("{DATAFUSION_SCALAR_BACKEND_ID};time_zone={zone}"),
    }
}

/// Conservative allowlist policy for stateless DataFusion expression execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StatelessExprPolicy {
    /// Maximum input rows evaluated per synchronous `PhysicalExpr::evaluate`
    /// call. Input batches larger than this value are sliced deterministically.
    pub max_batch_rows: usize,
    /// Hard cap on cumulative Arrow buffer bytes retained by output batches
    /// (checked via `Array::get_array_memory_size`).
    pub max_output_bytes: usize,
}

impl Default for StatelessExprPolicy {
    fn default() -> Self {
        Self {
            max_batch_rows: 4_096,
            max_output_bytes: 64 * 1024 * 1024,
        }
    }
}

/// Errors returned when compiling or evaluating a stateless DataFusion
/// expression. Admission errors fail closed before any runtime state mutates.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum StatelessExprError {
    #[error("stateless expression policy invalid: {0}")]
    InvalidPolicy(String),
    #[error("stateless expression rejected during admission: {0}")]
    AdmissionRejected(String),
    #[error("stateless expression planning failed: {0}")]
    PlanningFailed(String),
    #[error("stateless expression evaluation failed: {0}")]
    EvaluationFailed(String),
    #[error("stateless expression input schema mismatch: expected {expected}, got {actual}")]
    SchemaMismatch { expected: String, actual: String },
    #[error("stateless expression output bytes {actual} exceeded limit {limit}")]
    OutputBytesExceeded { actual: usize, limit: usize },
}

/// A single stage of a stateless DataFusion projection. DataFusion's Common
/// Subexpression Elimination (CSE) optimizer may emit stacked `Projection`
/// nodes over a single `TableScan`.
#[derive(Clone)]
struct ProjectionStage {
    output_schema: SchemaRef,
    exprs: Vec<Arc<dyn PhysicalExpr>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProjectionScope {
    Bound,
    ListScan,
    SourceFree,
}

#[derive(Clone)]
struct ListExpansion {
    indices: Vec<usize>,
    pre_schema: SchemaRef,
    // Before optimizer projection pruning: a scan ordinal or a closed literal.
    input_columns: Vec<Option<usize>>,
    // Input slice size is independent of the total permitted fan-out.
    limits: StatelessExprPolicy,
}

impl ListExpansion {
    // Only flat literal arrays or scalar literals reach this path. Count
    // payloads and offsets, not the allocation capacity of a one-row seed
    // multiplied by the number of parents. Direct columns never broadcast.
    fn literal_bytes(
        array: &dyn arrow::array::Array,
        copies: usize,
    ) -> Result<usize, StatelessExprError> {
        use arrow::array::StringArray;
        use arrow::datatypes::DataType;
        let count = array.len().saturating_mul(copies);
        let validity = if array.nulls().is_some() {
            count.div_ceil(8)
        } else {
            0
        };
        let bytes = match array.data_type() {
            DataType::Null => 0,
            DataType::Boolean => count.div_ceil(8),
            DataType::Utf8 => {
                let strings = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(reject_unnest)?;
                let offsets = strings.value_offsets();
                let payload = (offsets[array.len()] - offsets[0]) as usize;
                payload
                    .saturating_mul(copies)
                    .saturating_add(count.saturating_add(1).saturating_mul(4))
            }
            ty => count.saturating_mul(ty.primitive_width().ok_or_else(reject_unnest)?),
        };
        Ok(bytes.saturating_add(validity))
    }

    fn broadcast(
        &self,
        seed: &RecordBatch,
        batch: &RecordBatch,
    ) -> Result<RecordBatch, StatelessExprError> {
        use arrow::array::ListArray;
        use datafusion::common::ScalarValue;
        let copies = batch.num_rows();
        let limit = self.limits.max_output_bytes.min(isize::MAX as usize);
        let check = |actual| {
            if actual > limit {
                Err(StatelessExprError::OutputBytesExceeded { actual, limit })
            } else {
                Ok(())
            }
        };
        // Preflight the complete projection before allocating even the first
        // repeated column. The zip kernel separately checks actual emissions.
        let mut estimate = 0usize;
        for (input, column) in self.input_columns.iter().zip(seed.columns()) {
            let bytes = if let Some(index) = input {
                batch.column(*index).get_array_memory_size()
            } else if let Some(list) = column.as_any().downcast_ref::<ListArray>() {
                let values = list.value(0);
                if values.len().saturating_mul(copies) > self.limits.max_batch_rows {
                    return Err(StatelessExprError::EvaluationFailed(format!(
                        "UNNEST output exceeds {} rows",
                        self.limits.max_batch_rows
                    )));
                }
                Self::literal_bytes(values.as_ref(), copies)?
                    .saturating_add(copies.saturating_add(1).saturating_mul(4))
            } else {
                Self::literal_bytes(column.as_ref(), copies)?
            };
            estimate = estimate.saturating_add(bytes);
            check(estimate)?;
        }

        let mut columns = Vec::with_capacity(seed.num_columns());
        let mut retained = 0usize;
        for (input, column) in self.input_columns.iter().zip(seed.columns()) {
            let array = match input {
                Some(index) => Arc::clone(batch.column(*index)),
                None => ScalarValue::try_from_array(column.as_ref(), 0)
                    .and_then(|literal| literal.to_array_of_size(copies))
                    .map_err(|e| StatelessExprError::EvaluationFailed(e.strip_backtrace()))?,
            };
            retained = retained.saturating_add(array.get_array_memory_size());
            check(retained)?;
            columns.push(array);
        }
        RecordBatch::try_new(Arc::clone(&self.pre_schema), columns)
            .map_err(|e| StatelessExprError::EvaluationFailed(e.to_string()))
    }
}

// Keep DataFusion's physical types throughout SQL evaluation (in particular
// arrow_typeof). The persisted source-free schema uses canonical Utf8 and List.
fn source_free_output_schema(schema: &SchemaRef) -> Result<SchemaRef, StatelessExprError> {
    use arrow::datatypes::{DataType, Field, Schema};
    fn canonical(field: &Field, depth: usize) -> Result<Field, StatelessExprError> {
        if depth > velorix_core::view_contract::MAX_SQL_TYPE_NESTING_DEPTH {
            return Err(StatelessExprError::AdmissionRejected(
                "source-free list output exceeds maximum nesting depth".into(),
            ));
        }
        let ty = match field.data_type() {
            DataType::Utf8View => DataType::Utf8,
            // Core checks literal shapes (including fixed widths) before
            // folding. Convert to List only at the fallible terminal cast;
            // the DAG still requires an exact, representable leaf type.
            DataType::List(child)
            | DataType::LargeList(child)
            | DataType::FixedSizeList(child, 1..) => {
                DataType::List(Arc::new(canonical(child, depth + 1)?))
            }
            _ => return Ok(field.clone()),
        };
        Ok(field.clone().with_data_type(ty))
    }
    let fields = schema
        .fields()
        .iter()
        .map(|field| canonical(field, 0))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

/// Compiled stateless projection (`SELECT <expr1>, <expr2>, ... FROM input`)
/// backed by DataFusion `Arc<dyn PhysicalExpr>`.
#[derive(Clone)]
pub struct CompiledStatelessProjection {
    input_schema: SchemaRef,
    scan_projection: Option<Vec<usize>>,
    output_schema: SchemaRef,
    stages: Vec<ProjectionStage>,
    expansion: Option<ListExpansion>,
    policy: StatelessExprPolicy,
    identity_hash: String,
    canonical_sql: String,
}

impl std::fmt::Debug for CompiledStatelessProjection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledStatelessProjection")
            .field("backend_id", &DATAFUSION_SCALAR_BACKEND_ID)
            .field("identity_hash", &self.identity_hash)
            .field("canonical_sql", &self.canonical_sql)
            .field("policy", &self.policy)
            .field("input_fields", &self.input_schema.fields().len())
            .field("output_fields", &self.output_schema.fields().len())
            .finish()
    }
}

impl CompiledStatelessProjection {
    /// Trace aliases/reordering through the actual compiled projection.
    /// A computation, cast or row expansion needs conservative hydration.
    pub(super) fn direct_input_column(&self, mut ordinal: usize) -> Option<usize> {
        if self.expansion.is_some() {
            return None;
        }
        for stage in self.stages.iter().rev() {
            ordinal = stage
                .exprs
                .get(ordinal)?
                .downcast_ref::<datafusion::physical_expr::expressions::Column>()?
                .index();
        }
        if let Some(projection) = &self.scan_projection {
            ordinal = *projection.get(ordinal)?;
        }
        (ordinal < self.input_schema.fields().len()).then_some(ordinal)
    }

    /// Compiles a stateless SQL projection list against `input_schema` using
    /// DataFusion's SQL planner and physical expression compiler.
    ///
    /// Example: `compile_async(schema, "arrow_cast(s, 'LargeUtf8') AS s_large, s || '!' AS bang", policy)`.
    ///
    /// Only pure, immutable scalar expressions are admitted. Volatile functions
    /// (`random()`, `now()`, `uuid()`, etc.), aggregates, window functions,
    /// subqueries, joins, `LIMIT`, and `ORDER BY` fail closed.
    pub async fn compile_async(
        input_schema: SchemaRef,
        projection_sql: &str,
        policy: StatelessExprPolicy,
    ) -> Result<Self, StatelessExprError> {
        Self::compile_with_zone(input_schema, projection_sql, policy, None).await
    }

    async fn compile_with_zone(
        input_schema: SchemaRef,
        projection_sql: &str,
        policy: StatelessExprPolicy,
        session_time_zone: Option<&str>,
    ) -> Result<Self, StatelessExprError> {
        Self::compile(
            input_schema,
            projection_sql,
            policy,
            session_time_zone,
            ProjectionScope::Bound,
        )
        .await
    }

    /// Only the SQL-bound, direct list scan may change bound row cardinality.
    pub(super) async fn compile_list_async(
        input_schema: SchemaRef,
        projection_sql: &str,
        policy: StatelessExprPolicy,
    ) -> Result<Self, StatelessExprError> {
        use arrow::datatypes::DataType;
        let has_list = input_schema
            .fields()
            .iter()
            .any(|f| matches!(f.data_type(), DataType::List(_)));
        for field in input_schema.fields() {
            if let DataType::Struct(children) = field.data_type() {
                if !has_list || !valid_scan_struct(children) {
                    return Err(StatelessExprError::AdmissionRejected(format!(
                        "unsupported struct layout for list scan column {}",
                        field.name()
                    )));
                }
            }
        }
        Self::compile(
            input_schema,
            projection_sql,
            policy,
            None,
            ProjectionScope::ListScan,
        )
        .await
    }

    pub(super) fn expands_rows(&self) -> bool {
        self.expansion.is_some()
    }

    pub(super) fn limit_expansion(&mut self, rows: usize, bytes: usize) {
        if let Some(expansion) = &mut self.expansion {
            expansion.limits.max_batch_rows = rows;
            expansion.limits.max_output_bytes = bytes.min(self.policy.max_output_bytes);
        }
    }

    /// Use only for the validated, source-free NativeDag projection, both
    /// during admission and when recompiling the persisted plan.
    pub(super) async fn compile_source_free_async(
        input_schema: SchemaRef,
        projection_sql: &str,
        policy: StatelessExprPolicy,
    ) -> Result<Self, StatelessExprError> {
        Self::compile(
            input_schema,
            projection_sql,
            policy,
            None,
            ProjectionScope::SourceFree,
        )
        .await
    }

    async fn compile(
        input_schema: SchemaRef,
        projection_sql: &str,
        policy: StatelessExprPolicy,
        session_time_zone: Option<&str>,
        scope: ProjectionScope,
    ) -> Result<Self, StatelessExprError> {
        validate_policy(policy)?;
        let trimmed = projection_sql.trim();
        if trimmed.is_empty() {
            return Err(StatelessExprError::AdmissionRejected(
                "projection SQL must not be empty".into(),
            ));
        }
        let full_sql = format!("SELECT {trimmed} FROM __velorix_input");
        let ctx = build_stateless_session(Arc::clone(&input_schema), session_time_zone, scope)?;
        let original = checked_logical_plan(&ctx, &full_sql).await?;
        // Preserve DF's original titles (including unaliased UNNEST), types
        // and nullability. Only replace the expression evaluation, not its
        // contract. Never optimize an unsupported plan into an admitted one.
        let mut expansion_spec = None;
        let unoptimized = match &original {
            LogicalPlan::Projection(project)
                if scope != ProjectionScope::Bound
                    && matches!(project.input.as_ref(), LogicalPlan::Unnest(_)) =>
            {
                let source = unnest_source(project.input.as_ref())?;
                if !matches!(source, LogicalPlan::TableScan(scan)
                    if scan.fetch.is_none() && scan.filters.is_empty() && scan.projection.is_none())
                {
                    return Err(reject_unnest());
                }
                let (pre, indices) = unnest_pre_projection(&full_sql, scope)?;
                expansion_spec = Some((indices, Arc::new(project.schema.as_arrow().clone())));
                ctx.state()
                    .statement_to_plan(pre)
                    .await
                    .map_err(|e| StatelessExprError::PlanningFailed(e.strip_backtrace()))?
            }
            _ => original,
        };

        let unoptimized_proj = match unoptimized {
            LogicalPlan::Projection(proj) => match proj.input.as_ref() {
                LogicalPlan::TableScan(_) => proj,
                other => {
                    return Err(StatelessExprError::AdmissionRejected(format!(
                        "stateless projection forbids non-scan input plan: {}",
                        other.display()
                    )));
                }
            },
            other => {
                return Err(StatelessExprError::AdmissionRejected(format!(
                    "expected pure Projection plan, got: {}",
                    other.display()
                )));
            }
        };

        for expr in &unoptimized_proj.expr {
            validate_stateless_expr(expr)?;
            if scope == ProjectionScope::ListScan {
                // Inspect the bound tree before folding or pruning. This also
                // catches a field access or a struct hidden by a scalar cast.
                use datafusion::logical_expr::ExprSchemable;
                let _ = expr
                    .apply(|node| {
                        if matches!(
                            node.get_type(unoptimized_proj.input.schema().as_ref())?,
                            arrow::datatypes::DataType::Struct(_)
                        ) {
                            return Err(datafusion::common::DataFusionError::Plan(
                                "list scan structs must remain unreferenced".into(),
                            ));
                        }
                        Ok(TreeNodeRecursion::Continue)
                    })
                    .map_err(|e| StatelessExprError::AdmissionRejected(e.strip_backtrace()))?;
            }
        }

        let mut input_columns = Vec::new();
        if expansion_spec.is_some() {
            // The SQL guard permits only direct columns and closed literals.
            // Resolve before optimization changes the scan's column order.
            for expr in &unoptimized_proj.expr {
                let Expr::Alias(alias) = expr else {
                    return Err(reject_unnest());
                };
                let input = match alias.expr.as_ref() {
                    Expr::Column(column) => Some(
                        unoptimized_proj
                            .input
                            .schema()
                            .index_of_column(column)
                            .map_err(|_| reject_unnest())?,
                    ),
                    other if other.column_refs().is_empty() => None,
                    _ => return Err(reject_unnest()),
                };
                input_columns.push(input);
            }
        }

        let state = ctx.state();
        let optimized = state
            .optimize(&LogicalPlan::Projection(unoptimized_proj))
            .map_err(|e| StatelessExprError::PlanningFailed(e.strip_backtrace()))?;

        let mut logical_stages = Vec::new();
        let mut cursor = &optimized;
        let (scan_projection, scan_output_schema) = loop {
            match cursor {
                LogicalPlan::Projection(proj) => {
                    logical_stages.push(proj);
                    cursor = proj.input.as_ref();
                }
                LogicalPlan::TableScan(scan) => {
                    break (
                        scan.projection.clone(),
                        Arc::new(scan.projected_schema.as_arrow().clone()),
                    );
                }
                other => {
                    return Err(StatelessExprError::AdmissionRejected(format!(
                        "optimized projection forbids non-scan input plan: {}",
                        other.display()
                    )));
                }
            }
        };
        logical_stages.reverse();

        let mut stages = Vec::with_capacity(logical_stages.len());
        for proj in &logical_stages {
            let stage_input_df_schema = proj.input.schema();
            let stage_output_schema: SchemaRef = Arc::new(proj.schema.as_arrow().clone());
            let mut exprs = Vec::with_capacity(proj.expr.len());
            for expr in &proj.expr {
                let physical = state
                    .create_physical_expr(expr.clone(), stage_input_df_schema)
                    .map_err(|e| StatelessExprError::PlanningFailed(e.strip_backtrace()))?;
                exprs.push(physical);
            }
            stages.push(ProjectionStage {
                output_schema: stage_output_schema,
                exprs,
            });
        }

        // DataFusion's optimizer can fold an identity projection (e.g.
        // `SELECT *` or `SELECT a, b` with no expressions) directly into
        // `TableScan.projection`, leaving zero `Projection` stages.
        let (output_schema, canonical_sql) = match (stages.last(), logical_stages.last()) {
            (Some(stage), Some(logical)) => (
                stage.output_schema.clone(),
                logical
                    .expr
                    .iter()
                    .map(|e| e.to_string())
                    .collect::<Vec<_>>()
                    .join(", "),
            ),
            _ => {
                let sql = scan_output_schema
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                (scan_output_schema, sql)
            }
        };
        let (output_schema, kind) = match scope {
            ProjectionScope::Bound | ProjectionScope::ListScan => (output_schema, "projection"),
            ProjectionScope::SourceFree => (
                source_free_output_schema(&output_schema)?,
                "source-free-projection-utf8view",
            ),
        };
        let (output_schema, canonical_sql, kind, expansion) =
            if let Some((indices, original_schema)) = expansion_spec {
                let (result, kind) = match scope {
                    ProjectionScope::SourceFree => (
                        source_free_output_schema(&original_schema)?,
                        "source-free-list-unnest-v1",
                    ),
                    ProjectionScope::ListScan => (original_schema, "bound-list-unnest-v1"),
                    ProjectionScope::Bound => return Err(reject_unnest()),
                };
                if result.fields().len() != output_schema.fields().len()
                    || result.fields().len() != input_columns.len()
                {
                    return Err(reject_unnest());
                }
                for (i, (before, after)) in output_schema
                    .fields()
                    .iter()
                    .zip(result.fields())
                    .enumerate()
                {
                    let ty = if indices.binary_search(&i).is_ok() {
                        let arrow::datatypes::DataType::List(child) = before.data_type() else {
                            return Err(reject_unnest());
                        };
                        child.data_type()
                    } else {
                        before.data_type()
                    };
                    if ty != after.data_type() {
                        return Err(reject_unnest());
                    }
                }
                let expansion = ListExpansion {
                    indices,
                    pre_schema: output_schema,
                    input_columns,
                    limits: StatelessExprPolicy {
                        max_batch_rows: super::RuntimeResourceLimits::default().max_expansion_rows,
                        max_output_bytes: policy.max_output_bytes,
                    },
                };
                // The scalar optimizer may fold two distinct bindings to the
                // same pre-projection. Bind the original SQL, not its placeholders.
                (result, trimmed.to_owned(), kind, Some(expansion))
            } else {
                (output_schema, canonical_sql, kind, None)
            };
        let identity_hash = compute_identity_hash(
            &input_schema,
            &output_schema,
            &canonical_sql,
            kind,
            session_time_zone,
        );

        Ok(Self {
            input_schema,
            scan_projection,
            output_schema,
            stages,
            expansion,
            policy,
            identity_hash,
            canonical_sql,
        })
    }

    pub fn input_schema(&self) -> &SchemaRef {
        &self.input_schema
    }

    pub fn output_schema(&self) -> &SchemaRef {
        &self.output_schema
    }

    /// Deterministic hash pinned to [`DATAFUSION_SCALAR_BACKEND_ID`], schemas,
    /// and canonical expression text for checkpoint compatibility verification.
    pub fn identity_hash(&self) -> &str {
        &self.identity_hash
    }

    pub fn canonical_sql(&self) -> &str {
        &self.canonical_sql
    }

    /// Synchronously evaluates the compiled projection over `batch` using
    /// vectorized Arrow `PhysicalExpr::evaluate` calls, slicing by
    /// `policy.max_batch_rows` and enforcing `policy.max_output_bytes`.
    pub fn evaluate_batch(&self, batch: &RecordBatch) -> Result<RecordBatch, StatelessExprError> {
        if let Some(expansion) = &self.expansion {
            return self
                .evaluate_expansion(batch, expansion)
                .map(|(rows, _)| rows);
        }
        self.evaluate_scalar(batch, &self.output_schema)
    }

    fn evaluate_expansion(
        &self,
        batch: &RecordBatch,
        expansion: &ListExpansion,
    ) -> Result<(RecordBatch, arrow::array::UInt64Array), StatelessExprError> {
        // A sliced List still retains the entire child buffer. Reuse each
        // direct input whole instead of charging and concatenating its backing
        // storage once per scalar slice. One parent suffices to evaluate all
        // closed literals (including any CSE stages) in their physical types.
        let seed = self.evaluate_scalar(
            &batch.slice(0, batch.num_rows().min(1)),
            &expansion.pre_schema,
        )?;
        let pre = if batch.num_rows() <= 1 {
            seed
        } else {
            expansion.broadcast(&seed, batch)?
        };
        list_expand::expand(
            &pre,
            &expansion.indices,
            Arc::clone(&self.output_schema),
            &expansion.limits,
        )
    }

    fn evaluate_scalar(
        &self,
        batch: &RecordBatch,
        output_schema: &SchemaRef,
    ) -> Result<RecordBatch, StatelessExprError> {
        ensure_schema_matches(&self.input_schema, batch.schema_ref())?;
        if batch.num_rows() == 0 {
            return Ok(RecordBatch::new_empty(Arc::clone(output_schema)));
        }

        let limit = self
            .expansion
            .as_ref()
            .map_or(self.policy.max_output_bytes, |e| e.limits.max_output_bytes);
        let mut total_bytes = 0usize;
        let mut slices = Vec::new();
        let mut offset = 0usize;
        while offset < batch.num_rows() {
            let len = (batch.num_rows() - offset).min(self.policy.max_batch_rows);
            let slice = batch.slice(offset, len);
            let mut current = match &self.scan_projection {
                Some(indices) => slice
                    .project(indices)
                    .map_err(|e| StatelessExprError::EvaluationFailed(e.to_string()))?,
                None => slice,
            };
            for (stage_idx, stage) in self.stages.iter().enumerate() {
                let last = stage_idx + 1 == self.stages.len();
                let schema = if last {
                    output_schema
                } else {
                    &stage.output_schema
                };
                let mut columns: Vec<ArrayRef> = Vec::with_capacity(stage.exprs.len());
                for (index, expr) in stage.exprs.iter().enumerate() {
                    let value = expr
                        .evaluate(&current)
                        .map_err(|e| StatelessExprError::EvaluationFailed(e.strip_backtrace()))?;
                    let mut array = value
                        .into_array(len)
                        .map_err(|e| StatelessExprError::EvaluationFailed(e.strip_backtrace()))?;
                    if last {
                        // Only the explicitly canonicalized final output can
                        // differ from the physical stage. Never cast intermediates.
                        let target = schema.field(index).data_type();
                        let physical = stage.output_schema.field(index).data_type();
                        if physical != target {
                            if array.data_type() != physical {
                                return Err(StatelessExprError::EvaluationFailed(
                                    "source-free physical result type mismatch".into(),
                                ));
                            }
                            array = arrow::compute::cast_with_options(
                                array.as_ref(),
                                target,
                                &arrow::compute::CastOptions {
                                    safe: false,
                                    ..Default::default()
                                },
                            )
                            .map_err(|e| StatelessExprError::EvaluationFailed(e.to_string()))?;
                        }
                        total_bytes = total_bytes.saturating_add(array.get_array_memory_size());
                        if total_bytes > limit {
                            return Err(StatelessExprError::OutputBytesExceeded {
                                actual: total_bytes,
                                limit,
                            });
                        }
                    }
                    columns.push(array);
                }
                current = RecordBatch::try_new(Arc::clone(schema), columns)
                    .map_err(|e| StatelessExprError::EvaluationFailed(e.to_string()))?;
            }
            if self.stages.is_empty() {
                total_bytes = total_bytes.saturating_add(current.get_array_memory_size());
                if total_bytes > limit {
                    return Err(StatelessExprError::OutputBytesExceeded {
                        actual: total_bytes,
                        limit,
                    });
                }
            }
            slices.push(current);
            offset += len;
        }

        if slices.len() == 1 {
            Ok(slices.pop().expect("single slice"))
        } else {
            concat_batches(output_schema, &slices)
                .map_err(|e| StatelessExprError::EvaluationFailed(e.to_string()))
        }
    }

    /// Scalar projections share the original buffer. Each expanded row
    /// inherits its own parent's signed multiplicity, including retractions.
    pub fn evaluate_weighted(
        &self,
        batch: &RecordBatch,
        weights: &arrow::array::Int64Array,
    ) -> Result<(RecordBatch, arrow::array::Int64Array), StatelessExprError> {
        use arrow::array::Array;
        if batch.num_rows() != weights.len() || weights.null_count() != 0 {
            return Err(StatelessExprError::EvaluationFailed(
                "weight array must match batch row count and contain no NULLs".into(),
            ));
        }
        if let Some(expansion) = &self.expansion {
            let (projected, parents) = self.evaluate_expansion(batch, expansion)?;
            let expanded = arrow::compute::take(
                weights,
                &parents,
                Some(arrow::compute::TakeOptions { check_bounds: true }),
            )
            .map_err(|e| StatelessExprError::EvaluationFailed(e.to_string()))?;
            let weights = expanded
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .ok_or_else(|| {
                    StatelessExprError::EvaluationFailed("invalid UNNEST weight type".into())
                })?;
            return Ok((projected, weights.clone()));
        }
        let projected = self.evaluate_scalar(batch, &self.output_schema)?;
        Ok((projected, weights.clone()))
    }

    /// Evaluates the stateless projection over a [`super::native_dag_engine::ChangeBatch`]
    /// so multi-relation joins, aggregates, and window operators can reuse
    /// DataFusion scalar expressions without altering delta semantics.
    pub(crate) fn evaluate_change_batch(
        &self,
        input: &super::native_dag_engine::ChangeBatch,
    ) -> Result<super::native_dag_engine::ChangeBatch, StatelessExprError> {
        let (rows, weights) = self.evaluate_weighted(&input.rows, &input.weights)?;
        super::native_dag_engine::ChangeBatch::new(rows, weights)
            .map_err(StatelessExprError::EvaluationFailed)
    }
}

/// Compiled stateless boolean predicate (`WHERE <expr>`) backed by DataFusion
/// `Arc<dyn PhysicalExpr>`.
#[derive(Clone)]
pub struct CompiledStatelessFilter {
    input_schema: SchemaRef,
    scan_projection: Option<Vec<usize>>,
    predicate: Arc<dyn PhysicalExpr>,
    policy: StatelessExprPolicy,
    identity_hash: String,
    canonical_sql: String,
}

impl std::fmt::Debug for CompiledStatelessFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledStatelessFilter")
            .field("backend_id", &DATAFUSION_SCALAR_BACKEND_ID)
            .field("identity_hash", &self.identity_hash)
            .field("canonical_sql", &self.canonical_sql)
            .field("policy", &self.policy)
            .finish()
    }
}

impl CompiledStatelessFilter {
    pub async fn compile_async(
        input_schema: SchemaRef,
        predicate_sql: &str,
        policy: StatelessExprPolicy,
    ) -> Result<Self, StatelessExprError> {
        Self::compile_with_zone(input_schema, predicate_sql, policy, None).await
    }

    async fn compile_with_zone(
        input_schema: SchemaRef,
        predicate_sql: &str,
        policy: StatelessExprPolicy,
        session_time_zone: Option<&str>,
    ) -> Result<Self, StatelessExprError> {
        validate_policy(policy)?;
        let trimmed = predicate_sql.trim();
        if trimmed.is_empty() {
            return Err(StatelessExprError::AdmissionRejected(
                "filter predicate SQL must not be empty".into(),
            ));
        }
        let full_sql = format!("SELECT * FROM __velorix_input WHERE {trimmed}");
        let ctx = build_stateless_session(
            Arc::clone(&input_schema),
            session_time_zone,
            ProjectionScope::Bound,
        )?;
        let plan = checked_logical_plan(&ctx, &full_sql).await?;

        let filter = match plan {
            LogicalPlan::Filter(f) => match f.input.as_ref() {
                LogicalPlan::TableScan(_) => f,
                other => {
                    return Err(StatelessExprError::AdmissionRejected(format!(
                        "stateless filter forbids non-scan input plan: {}",
                        other.display()
                    )));
                }
            },
            LogicalPlan::Projection(proj) => match proj.input.as_ref() {
                LogicalPlan::Filter(f) if matches!(f.input.as_ref(), LogicalPlan::TableScan(_)) => {
                    f.clone()
                }
                other => {
                    return Err(StatelessExprError::AdmissionRejected(format!(
                        "expected pure Filter plan, got: {}",
                        other.display()
                    )));
                }
            },
            other => {
                return Err(StatelessExprError::AdmissionRejected(format!(
                    "expected pure Filter plan, got: {}",
                    other.display()
                )));
            }
        };

        validate_stateless_expr(&filter.predicate)?;

        let raw_input_schema = Arc::clone(filter.input.schema());
        let state = ctx.state();
        let optimized = state
            .optimize(&LogicalPlan::Filter(filter))
            .map_err(|e| StatelessExprError::PlanningFailed(e.strip_backtrace()))?;
        let (filter_predicate, filter_input_schema, scan_projection) = match optimized {
            LogicalPlan::Filter(f) => match f.input.as_ref() {
                LogicalPlan::TableScan(scan) => (
                    f.predicate.clone(),
                    Arc::clone(f.input.schema()),
                    scan.projection.clone(),
                ),
                other => {
                    return Err(StatelessExprError::AdmissionRejected(format!(
                        "optimized filter plan forbids non-scan input: {}",
                        other.display()
                    )));
                }
            },
            LogicalPlan::EmptyRelation(empty) if !empty.produce_one_row => {
                (datafusion::logical_expr::lit(false), raw_input_schema, None)
            }
            other => {
                return Err(StatelessExprError::AdmissionRejected(format!(
                    "optimized filter plan is not a pure Filter: {}",
                    other.display()
                )));
            }
        };

        let predicate = state
            .create_physical_expr(filter_predicate.clone(), &filter_input_schema)
            .map_err(|e| StatelessExprError::PlanningFailed(e.strip_backtrace()))?;

        let canonical_sql = filter_predicate.to_string();
        let identity_hash = compute_identity_hash(
            &input_schema,
            &input_schema,
            &canonical_sql,
            "filter",
            session_time_zone,
        );

        Ok(Self {
            input_schema,
            scan_projection,
            predicate,
            policy,
            identity_hash,
            canonical_sql,
        })
    }

    pub fn identity_hash(&self) -> &str {
        &self.identity_hash
    }

    pub fn canonical_sql(&self) -> &str {
        &self.canonical_sql
    }

    fn eval_mask(&self, slice: &RecordBatch) -> Result<BooleanArray, StatelessExprError> {
        let eval_input = match &self.scan_projection {
            Some(indices) => slice
                .project(indices)
                .map_err(|e| StatelessExprError::EvaluationFailed(e.to_string()))?,
            None => slice.clone(),
        };
        let array = self
            .predicate
            .evaluate(&eval_input)
            .map_err(|e| StatelessExprError::EvaluationFailed(e.strip_backtrace()))?
            .into_array(slice.num_rows())
            .map_err(|e| StatelessExprError::EvaluationFailed(e.strip_backtrace()))?;
        array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .cloned()
            .ok_or_else(|| {
                StatelessExprError::EvaluationFailed(format!(
                    "filter predicate must evaluate to Boolean, got {}",
                    array.data_type()
                ))
            })
    }

    /// Filters `batch` synchronously using DataFusion's vectorized boolean
    /// evaluation. `NULL` predicate results are treated as `false` per SQL.
    pub fn filter_batch(&self, batch: &RecordBatch) -> Result<RecordBatch, StatelessExprError> {
        ensure_schema_matches(&self.input_schema, batch.schema_ref())?;
        if batch.num_rows() == 0 {
            return Ok(RecordBatch::new_empty(Arc::clone(&self.input_schema)));
        }

        let mut total_bytes = 0usize;
        let mut slices = Vec::new();
        let mut offset = 0usize;
        while offset < batch.num_rows() {
            let len = (batch.num_rows() - offset).min(self.policy.max_batch_rows);
            let slice = batch.slice(offset, len);
            let mask = self.eval_mask(&slice)?;
            let filtered = filter_record_batch(&slice, &mask)
                .map_err(|e| StatelessExprError::EvaluationFailed(e.to_string()))?;
            total_bytes = total_bytes.saturating_add(filtered.get_array_memory_size());
            if total_bytes > self.policy.max_output_bytes {
                return Err(StatelessExprError::OutputBytesExceeded {
                    actual: total_bytes,
                    limit: self.policy.max_output_bytes,
                });
            }
            slices.push(filtered);
            offset += len;
        }

        if slices.len() == 1 {
            Ok(slices.pop().expect("single slice"))
        } else {
            concat_batches(&self.input_schema, &slices)
                .map_err(|e| StatelessExprError::EvaluationFailed(e.to_string()))
        }
    }

    /// Filters both `batch` and its aligned signed delta/retraction `weights`
    /// with the exact same SQL boolean mask (`NULL` predicates drop rows).
    pub fn filter_weighted(
        &self,
        batch: &RecordBatch,
        weights: &arrow::array::Int64Array,
    ) -> Result<(RecordBatch, arrow::array::Int64Array), StatelessExprError> {
        use arrow::array::Array;
        if batch.num_rows() != weights.len() || weights.null_count() != 0 {
            return Err(StatelessExprError::EvaluationFailed(
                "weight array must match batch row count and contain no NULLs".into(),
            ));
        }
        ensure_schema_matches(&self.input_schema, batch.schema_ref())?;
        if batch.num_rows() == 0 {
            return Ok((
                RecordBatch::new_empty(Arc::clone(&self.input_schema)),
                arrow::array::Int64Array::from(Vec::<i64>::new()),
            ));
        }

        let mut total_bytes = 0usize;
        let mut row_slices = Vec::new();
        let mut weight_slices = Vec::new();
        let mut offset = 0usize;
        while offset < batch.num_rows() {
            let len = (batch.num_rows() - offset).min(self.policy.max_batch_rows);
            let slice = batch.slice(offset, len);
            let w_slice = weights.slice(offset, len);
            let mask = self.eval_mask(&slice)?;
            let filtered_rows = filter_record_batch(&slice, &mask)
                .map_err(|e| StatelessExprError::EvaluationFailed(e.to_string()))?;
            let filtered_weights_arr = arrow::compute::filter(&w_slice, &mask)
                .map_err(|e| StatelessExprError::EvaluationFailed(e.to_string()))?;
            let filtered_weights = filtered_weights_arr
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .ok_or_else(|| {
                    StatelessExprError::EvaluationFailed(
                        "filtered weights must remain Int64".into(),
                    )
                })?
                .clone();
            total_bytes = total_bytes
                .saturating_add(filtered_rows.get_array_memory_size())
                .saturating_add(filtered_weights.get_array_memory_size());
            if total_bytes > self.policy.max_output_bytes {
                return Err(StatelessExprError::OutputBytesExceeded {
                    actual: total_bytes,
                    limit: self.policy.max_output_bytes,
                });
            }
            row_slices.push(filtered_rows);
            weight_slices.push(filtered_weights);
            offset += len;
        }

        let out_rows = if row_slices.len() == 1 {
            row_slices.pop().expect("single row slice")
        } else {
            concat_batches(&self.input_schema, &row_slices)
                .map_err(|e| StatelessExprError::EvaluationFailed(e.to_string()))?
        };
        let out_weights = if weight_slices.len() == 1 {
            weight_slices.pop().expect("single weight slice")
        } else {
            let refs: Vec<&dyn Array> = weight_slices.iter().map(|w| w as &dyn Array).collect();
            let combined = arrow::compute::concat(&refs)
                .map_err(|e| StatelessExprError::EvaluationFailed(e.to_string()))?;
            combined
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("Int64 concat")
                .clone()
        };
        Ok((out_rows, out_weights))
    }

    /// Filters a [`super::native_dag_engine::ChangeBatch`] so stateful join,
    /// aggregate, and window operators can delegate stateless predicates to
    /// DataFusion while preserving signed delta/retraction weights.
    pub(crate) fn filter_change_batch(
        &self,
        input: &super::native_dag_engine::ChangeBatch,
    ) -> Result<super::native_dag_engine::ChangeBatch, StatelessExprError> {
        let (rows, weights) = self.filter_weighted(&input.rows, &input.weights)?;
        super::native_dag_engine::ChangeBatch::new(rows, weights)
            .map_err(StatelessExprError::EvaluationFailed)
    }
}

fn validate_policy(policy: StatelessExprPolicy) -> Result<(), StatelessExprError> {
    if policy.max_batch_rows == 0 {
        return Err(StatelessExprError::InvalidPolicy(
            "max_batch_rows must be >= 1".into(),
        ));
    }
    if policy.max_output_bytes == 0 {
        return Err(StatelessExprError::InvalidPolicy(
            "max_output_bytes must be >= 1".into(),
        ));
    }
    Ok(())
}

const MAX_FIXED_BINARY_WIDTH: i32 = 4_096;

fn bounded_binary_type(ty: &arrow::datatypes::DataType) -> bool {
    use arrow::datatypes::DataType;
    match ty {
        DataType::FixedSizeBinary(width) => (1..=MAX_FIXED_BINARY_WIDTH).contains(width),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => bounded_binary_type(field.data_type()),
        DataType::Dictionary(key, value) => bounded_binary_type(key) && bounded_binary_type(value),
        DataType::RunEndEncoded(ends, values) => {
            bounded_binary_type(ends.data_type()) && bounded_binary_type(values.data_type())
        }
        DataType::Struct(fields) => fields.iter().all(|f| bounded_binary_type(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .all(|(_, f)| bounded_binary_type(f.data_type())),
        _ => true,
    }
}

fn check_binary_schema(schema: &SchemaRef) -> Result<(), StatelessExprError> {
    if schema
        .fields()
        .iter()
        .all(|f| bounded_binary_type(f.data_type()))
    {
        Ok(())
    } else {
        Err(StatelessExprError::AdmissionRejected(format!(
            "FixedSizeBinary width must be in 1..={MAX_FIXED_BINARY_WIDTH}"
        )))
    }
}

// Constant folding can materialize even a NULL cast before the batch budget
// applies. Inspect the actual statement we hand to DataFusion, including CTEs,
// predicates and intermediate expressions whose result type hides the cast.
fn bounded_cast_target(expr: &datafusion::sql::sqlparser::ast::Expr) -> bool {
    use datafusion::sql::sqlparser::ast::{
        DataType as SqlType, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Value,
    };
    let bounded_sql_type = |ty: &SqlType| match ty {
        SqlType::Binary(Some(width)) => {
            i32::try_from(*width).is_ok_and(|n| (1..=MAX_FIXED_BINARY_WIDTH).contains(&n))
        }
        _ => true,
    };
    let function = match expr {
        Expr::Cast { data_type, .. } => return bounded_sql_type(data_type),
        Expr::TypedString(typed) => return bounded_sql_type(&typed.data_type),
        Expr::Function(f) => f,
        _ => return true,
    };
    if !function
        .name
        .0
        .last()
        .and_then(|part| part.as_ident())
        .is_some_and(|id| {
            id.value.eq_ignore_ascii_case("arrow_cast")
                || id.value.eq_ignore_ascii_case("arrow_try_cast")
        })
    {
        return true;
    }
    let (FunctionArguments::None, FunctionArguments::List(args)) =
        (&function.parameters, &function.args)
    else {
        return false;
    };
    let [FunctionArg::Unnamed(_), FunctionArg::Unnamed(FunctionArgExpr::Expr(target))] =
        args.args.as_slice()
    else {
        return false;
    };
    let mut target = target;
    while let Expr::Nested(inner) = target {
        target = inner;
    }
    let Expr::Value(literal) = target else {
        return false;
    };
    let name = match &literal.value {
        Value::SingleQuotedString(s) | Value::EscapedStringLiteral(s) => s,
        Value::DollarQuotedString(s) => &s.value,
        _ => return false,
    };
    name.parse::<arrow::datatypes::DataType>()
        .is_ok_and(|ty| bounded_binary_type(&ty))
}

fn checked_statement(sql: &str) -> Result<datafusion::sql::parser::Statement, StatelessExprError> {
    use datafusion::sql::parser::{DFParser, Statement as DFStatement};
    use datafusion::sql::sqlparser::ast::{visit_expressions, Statement};
    use std::ops::ControlFlow;

    let mut statements =
        DFParser::parse_sql(sql).map_err(|e| StatelessExprError::PlanningFailed(e.to_string()))?;
    let Some(DFStatement::Statement(statement)) = statements.pop_front() else {
        return Err(StatelessExprError::AdmissionRejected(
            "expected one query".into(),
        ));
    };
    if !statements.is_empty() || !matches!(statement.as_ref(), Statement::Query(_)) {
        return Err(StatelessExprError::AdmissionRejected(
            "expected one query".into(),
        ));
    }
    if visit_expressions(statement.as_ref(), |expr| {
        if bounded_cast_target(expr) {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    })
    .is_break()
    {
        return Err(StatelessExprError::AdmissionRejected(format!(
            "expected literal Arrow cast type with FixedSizeBinary width in 1..={MAX_FIXED_BINARY_WIDTH}"
        )));
    }
    Ok(DFStatement::Statement(statement))
}

fn reject_unnest() -> StatelessExprError {
    StatelessExprError::AdmissionRejected(
        "UNNEST requires plain list roots over a direct scan with only column or literal siblings"
            .into(),
    )
}

// DF56 inserts one projection for the placeholders below a single zip.
// Never walk through filters, joins, other expansions or optimizer rewrites.
fn unnest_source(input: &LogicalPlan) -> Result<&LogicalPlan, StatelessExprError> {
    let LogicalPlan::Unnest(unnest) = input else {
        return Err(reject_unnest());
    };
    let LogicalPlan::Projection(pre) = unnest.input.as_ref() else {
        return Err(reject_unnest());
    };
    Ok(pre.input.as_ref())
}

// Retain output ordinals, including repeated arguments. Using DF's internal
// placeholder positions instead would lose duplicates and reorder siblings.
fn unnest_pre_projection(
    sql: &str,
    scope: ProjectionScope,
) -> Result<(datafusion::sql::parser::Statement, Vec<usize>), StatelessExprError> {
    use datafusion::sql::parser::Statement as DFStatement;
    use datafusion::sql::sqlparser::ast::{
        Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, SelectItem, SetExpr,
        Statement, UnaryOperator, Value,
    };
    fn literal(expr: &Expr) -> bool {
        match expr {
            Expr::Value(v) => matches!(
                v.value,
                Value::Number(..) | Value::Null | Value::Boolean(_) | Value::SingleQuotedString(_)
            ),
            Expr::UnaryOp {
                op: UnaryOperator::Plus | UnaryOperator::Minus,
                expr,
            } => matches!(expr.as_ref(), Expr::Value(v) if matches!(v.value, Value::Number(..))),
            _ => false,
        }
    }
    let column = |e: &Expr| scope == ProjectionScope::ListScan && matches!(e, Expr::Identifier(_));
    let mut statement = checked_statement(sql)?;
    let DFStatement::Statement(stmt) = &mut statement else {
        return Err(reject_unnest());
    };
    let Statement::Query(query) = stmt.as_mut() else {
        return Err(reject_unnest());
    };
    let SetExpr::Select(select) = query.body.as_mut() else {
        return Err(reject_unnest());
    };
    let mut indices = Vec::new();
    for (index, item) in select.projection.iter_mut().enumerate() {
        let root = match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => return Err(reject_unnest()),
        };
        let expr = match root {
            Expr::Function(f) => {
                let ([part], FunctionArguments::List(args)) = (f.name.0.as_slice(), &f.args) else {
                    return Err(reject_unnest());
                };
                if !part
                    .as_ident()
                    .is_some_and(|id| id.value.eq_ignore_ascii_case("unnest"))
                    || f.filter.is_some()
                    || f.over.is_some()
                    || f.null_treatment.is_some()
                    || !f.within_group.is_empty()
                    || f.uses_odbc_syntax
                    || !matches!(f.parameters, FunctionArguments::None)
                    || args.duplicate_treatment.is_some()
                    || !args.clauses.is_empty()
                {
                    return Err(reject_unnest());
                }
                let [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] = args.args.as_slice()
                else {
                    return Err(reject_unnest());
                };
                if !column(arg) && !matches!(arg, Expr::Array(a) if a.elem.iter().all(literal)) {
                    return Err(reject_unnest());
                }
                indices.push(index);
                arg.clone()
            }
            other if column(other) || literal(other) => other.clone(),
            _ => return Err(reject_unnest()),
        };
        *item = SelectItem::ExprWithAlias {
            expr,
            alias: Ident::new(format!("__velorix_pre_{index}")),
        };
    }
    if indices.is_empty() {
        return Err(reject_unnest());
    }
    Ok((statement, indices))
}

async fn checked_logical_plan(
    ctx: &SessionContext,
    sql: &str,
) -> Result<LogicalPlan, StatelessExprError> {
    ctx.state()
        .statement_to_plan(checked_statement(sql)?)
        .await
        .map_err(|e| StatelessExprError::PlanningFailed(e.strip_backtrace()))
}

fn build_stateless_session(
    input_schema: SchemaRef,
    session_time_zone: Option<&str>,
    scope: ProjectionScope,
) -> Result<SessionContext, StatelessExprError> {
    check_binary_schema(&input_schema)?;
    let mut config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(4_096)
        .set_bool(
            "datafusion.sql_parser.map_string_types_to_utf8view",
            scope == ProjectionScope::SourceFree,
        );
    if let Some(zone) = session_time_zone {
        if zone.len() > 128 {
            return Err(StatelessExprError::AdmissionRejected(
                "invalid session time zone".into(),
            ));
        }
        config.options_mut().execution.time_zone = Some(zone.parse().map_err(|_| {
            StatelessExprError::AdmissionRejected("invalid session time zone".into())
        })?);
    }
    let ctx = SessionContext::new_with_config(config);
    let table = Arc::new(EmptyTable::new(input_schema));
    ctx.register_table("__velorix_input", table)
        .map_err(|e| StatelessExprError::PlanningFailed(e.strip_backtrace()))?;
    Ok(ctx)
}

fn ensure_schema_matches(
    expected: &SchemaRef,
    actual: &SchemaRef,
) -> Result<(), StatelessExprError> {
    let matches = expected.fields().len() == actual.fields().len()
        && expected
            .fields()
            .iter()
            .zip(actual.fields().iter())
            .all(|(e, a)| {
                e.name() == a.name()
                    && e.data_type() == a.data_type()
                    && e.is_nullable() == a.is_nullable()
            });
    if !matches {
        return Err(StatelessExprError::SchemaMismatch {
            expected: expected.to_string(),
            actual: actual.to_string(),
        });
    }
    Ok(())
}

fn compute_identity_hash(
    input_schema: &SchemaRef,
    output_schema: &SchemaRef,
    canonical_sql: &str,
    kind: &str,
    session_time_zone: Option<&str>,
) -> String {
    let payload = serde_json::json!({
        "backend": DATAFUSION_SCALAR_BACKEND_ID,
        "session_time_zone": session_time_zone,
        "kind": kind,
        "input_schema": input_schema.to_string(),
        "output_schema": output_schema.to_string(),
        "canonical_sql": canonical_sql,
    });
    let bytes = serde_json::to_vec(&payload).expect("canonical identity JSON");
    format!("sha256:{}", stable_bytes_hash(&bytes))
}

/// Walks a DataFusion logical expression tree and rejects anything that is not
/// pure, deterministic, and row-local.
fn validate_stateless_expr(expr: &Expr) -> Result<(), StatelessExprError> {
    let mut rejection: Option<String> = None;
    let _ = expr.apply(|node| {
        match node {
            Expr::ScalarFunction(func) => {
                let volatility = func.func.signature().volatility;
                if volatility != Volatility::Immutable {
                    rejection = Some(format!(
                        "non-immutable scalar function `{}` (volatility={volatility:?}) is forbidden",
                        func.name()
                    ));
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
            Expr::AggregateFunction(agg) => {
                rejection = Some(format!(
                    "aggregate function `{}` is outside stateless scalar boundary",
                    agg.func.name()
                ));
                return Ok(TreeNodeRecursion::Stop);
            }
            Expr::WindowFunction(win) => {
                rejection = Some(format!(
                    "window function `{}` is outside stateless scalar boundary",
                    win.fun
                ));
                return Ok(TreeNodeRecursion::Stop);
            }
            Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) => {
                rejection = Some("subqueries are outside stateless scalar boundary".into());
                return Ok(TreeNodeRecursion::Stop);
            }
            Expr::Placeholder(_) => {
                rejection = Some("bind placeholders are outside stateless scalar boundary".into());
                return Ok(TreeNodeRecursion::Stop);
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    });
    if let Some(reason) = rejection {
        Err(StatelessExprError::AdmissionRejected(reason))
    } else {
        Ok(())
    }
}

/// Checkpoint codec identity for [`DataFusionStatelessRuntime`].
pub const DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1: &str = "velorix-datafusion-scalar-state-v1";

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct IpcBytes(Vec<u8>);

impl serde::Serialize for IpcBytes {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> serde::Deserialize<'de> for IpcBytes {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = IpcBytes;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("raw IPC bytes")
            }
            fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(IpcBytes(v.to_vec()))
            }
            fn visit_byte_buf<E: serde::de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(IpcBytes(v))
            }
        }
        deserializer.deserialize_byte_buf(Visitor)
    }
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct DataFusionScalarCheckpointPayload {
    schema_version: u32,
    backend_id: String,
    session_time_zone: Option<String>,
    projection_sql: String,
    filter_sql: Option<String>,
    projection_identity_hash: String,
    filter_identity_hash: Option<String>,
    input_schema: velorix_core::view_contract::RelationSchema,
    output_schema: velorix_core::view_contract::RelationSchema,
    input_arrow_schema_ipc: IpcBytes,
    output_arrow_schema_ipc: IpcBytes,
    output_batches_ipc: IpcBytes,
    applied_keys: Vec<(String, u64)>,
}

/// Standing materialized view runtime powered by DataFusion stateless
/// `PhysicalExpr` projection and filtering.
///
/// Owns epoch monotonicity, idempotency keys, contiguous input frontiers,
/// materialized Arrow output retention, and version-pinned checkpoint/restore.
/// Queries read only committed materialized output (`output_batches`), never
/// recomputing from source batches.
pub struct DataFusionStatelessRuntime {
    identity: velorix_core::standing_program::StandingProgramIdentity,
    input_schema: velorix_core::view_contract::RelationSchema,
    output_schema: velorix_core::view_contract::RelationSchema,
    input_arrow_schema: SchemaRef,
    session_time_zone: Option<String>,
    projection_sql: String,
    filter_sql: Option<String>,
    projection: CompiledStatelessProjection,
    filter: Option<CompiledStatelessFilter>,
    logical_epoch: velorix_core::engine::LogicalEpoch,
    input_frontiers: Vec<velorix_core::standing_program::RelationFrontier>,
    output_batches: Vec<RecordBatch>,
    applied_keys: std::collections::BTreeMap<String, velorix_core::engine::LogicalEpoch>,
}

pub(super) fn format_decimal128(value: i128, scale: i8) -> String {
    if scale <= 0 {
        let factor = 10i128.saturating_pow((-scale) as u32);
        return value.saturating_mul(factor).to_string();
    }
    let scale_u = scale as usize;
    let negative = value < 0;
    let digits = value.unsigned_abs().to_string();
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    if digits.len() <= scale_u {
        out.push_str("0.");
        for _ in 0..(scale_u - digits.len()) {
            out.push('0');
        }
        out.push_str(&digits);
    } else {
        let split = digits.len() - scale_u;
        out.push_str(&digits[..split]);
        out.push('.');
        out.push_str(&digits[split..]);
    }
    out
}

fn arrow_scalar_value_to_json(
    col: &dyn arrow::array::Array,
    row: usize,
) -> Result<serde_json::Value, velorix_core::standing_program::StandingProgramRuntimeError> {
    use arrow::array::*;
    use arrow::datatypes::{DataType, TimeUnit};
    use velorix_core::standing_program::StandingProgramRuntimeError;
    if col.is_null(row) {
        return Ok(serde_json::Value::Null);
    }
    Ok(match col.data_type() {
        DataType::Boolean => serde_json::Value::Bool(
            col.as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(row),
        ),
        DataType::Int8 => {
            serde_json::json!(col.as_any().downcast_ref::<Int8Array>().unwrap().value(row))
        }
        DataType::Int16 => serde_json::json!(col
            .as_any()
            .downcast_ref::<Int16Array>()
            .unwrap()
            .value(row)),
        DataType::Int32 => serde_json::json!(col
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(row)),
        DataType::Int64 => serde_json::json!(col
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(row)),
        DataType::UInt8 => serde_json::json!(col
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap()
            .value(row)),
        DataType::UInt16 => serde_json::json!(col
            .as_any()
            .downcast_ref::<UInt16Array>()
            .unwrap()
            .value(row)),
        DataType::UInt32 => serde_json::json!(col
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap()
            .value(row)),
        DataType::UInt64 => serde_json::json!(col
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(row)),
        DataType::Float32 => serde_json::json!(col
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap()
            .value(row)),
        DataType::Float64 => serde_json::json!(col
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(row)),
        DataType::Utf8 => serde_json::Value::String(
            col.as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(row)
                .to_string(),
        ),
        DataType::LargeUtf8 => serde_json::Value::String(
            col.as_any()
                .downcast_ref::<LargeStringArray>()
                .unwrap()
                .value(row)
                .to_string(),
        ),
        DataType::Utf8View => serde_json::Value::String(
            col.as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .value(row)
                .to_string(),
        ),
        DataType::Date32 => serde_json::json!(col
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap()
            .value(row)),
        DataType::Date64 => serde_json::json!(col
            .as_any()
            .downcast_ref::<Date64Array>()
            .unwrap()
            .value(row)),
        DataType::Time32(TimeUnit::Second) => serde_json::json!(col
            .as_any()
            .downcast_ref::<Time32SecondArray>()
            .unwrap()
            .value(row)),
        DataType::Time32(TimeUnit::Millisecond) => serde_json::json!(col
            .as_any()
            .downcast_ref::<Time32MillisecondArray>()
            .unwrap()
            .value(row)),
        DataType::Time64(TimeUnit::Microsecond) => serde_json::json!(col
            .as_any()
            .downcast_ref::<Time64MicrosecondArray>()
            .unwrap()
            .value(row)),
        DataType::Time64(TimeUnit::Nanosecond) => serde_json::json!(col
            .as_any()
            .downcast_ref::<Time64NanosecondArray>()
            .unwrap()
            .value(row)),
        DataType::Timestamp(TimeUnit::Second, _) => serde_json::json!(col
            .as_any()
            .downcast_ref::<TimestampSecondArray>()
            .unwrap()
            .value(row)),
        DataType::Timestamp(TimeUnit::Millisecond, _) => serde_json::json!(col
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap()
            .value(row)),
        DataType::Timestamp(TimeUnit::Microsecond, _) => serde_json::json!(col
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(row)),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => serde_json::json!(col
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap()
            .value(row)),
        DataType::Binary => serde_json::Value::String(hex::encode(
            col.as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .value(row),
        )),
        DataType::LargeBinary => serde_json::Value::String(hex::encode(
            col.as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .value(row),
        )),
        DataType::BinaryView => serde_json::Value::String(hex::encode(
            col.as_any()
                .downcast_ref::<BinaryViewArray>()
                .unwrap()
                .value(row),
        )),
        DataType::FixedSizeBinary(_) => serde_json::Value::String(hex::encode(
            col.as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap()
                .value(row),
        )),
        DataType::List(_) => {
            let list = col.as_any().downcast_ref::<ListArray>().unwrap();
            let values = list.value(row);
            let mut items = Vec::with_capacity(values.len());
            for i in 0..values.len() {
                items.push(arrow_scalar_value_to_json(values.as_ref(), i)?);
            }
            serde_json::Value::Array(items)
        }
        DataType::LargeList(_) => {
            let list = col.as_any().downcast_ref::<LargeListArray>().unwrap();
            let values = list.value(row);
            let mut items = Vec::with_capacity(values.len());
            for i in 0..values.len() {
                items.push(arrow_scalar_value_to_json(values.as_ref(), i)?);
            }
            serde_json::Value::Array(items)
        }
        DataType::Struct(_) => {
            let s = col.as_any().downcast_ref::<StructArray>().unwrap();
            let mut map = serde_json::Map::new();
            for (field, child) in s.fields().iter().zip(s.columns().iter()) {
                map.insert(
                    field.name().clone(),
                    arrow_scalar_value_to_json(child.as_ref(), row)?,
                );
            }
            serde_json::Value::Object(map)
        }
        DataType::Decimal128(_, scale) => {
            let v = col
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .value(row);
            serde_json::Value::String(format_decimal128(v, *scale))
        }
        DataType::Dictionary(key_type, _) => {
            macro_rules! dictionary_entry {
                ($key:ident) => {{
                    let dict = col
                        .as_any()
                        .downcast_ref::<DictionaryArray<arrow::datatypes::$key>>()
                        .ok_or_else(|| StandingProgramRuntimeError::ExternalRuntime {
                            reason: format!("Dictionary key type mismatch: expected {key_type:?}"),
                        })?;
                    (dict.key(row), dict.values())
                }};
            }
            let (key_index, values) = match key_type.as_ref() {
                DataType::Int8 => dictionary_entry!(Int8Type),
                DataType::Int16 => dictionary_entry!(Int16Type),
                DataType::Int32 => dictionary_entry!(Int32Type),
                DataType::Int64 => dictionary_entry!(Int64Type),
                DataType::UInt8 => dictionary_entry!(UInt8Type),
                DataType::UInt16 => dictionary_entry!(UInt16Type),
                DataType::UInt32 => dictionary_entry!(UInt32Type),
                DataType::UInt64 => dictionary_entry!(UInt64Type),
                other => {
                    return Err(StandingProgramRuntimeError::ExternalRuntime {
                        reason: format!(
                            "unsupported Dictionary key type for DeltaBatch: {other:?}"
                        ),
                    });
                }
            };
            let Some(dict_idx) = key_index else {
                return Ok(serde_json::Value::Null);
            };
            arrow_scalar_value_to_json(values.as_ref(), dict_idx)?
        }
        other => {
            return Err(StandingProgramRuntimeError::ExternalRuntime {
                reason: format!(
                    "unsupported DataFusionScalar output type for DeltaBatch: {other:?}"
                ),
            });
        }
    })
}

impl DataFusionStatelessRuntime {
    #[allow(clippy::too_many_arguments)]
    pub async fn new_async(
        identity: velorix_core::standing_program::StandingProgramIdentity,
        input_schema: velorix_core::view_contract::RelationSchema,
        output_schema: velorix_core::view_contract::RelationSchema,
        input_arrow_schema: SchemaRef,
        projection_sql: String,
        filter_sql: Option<String>,
        session_time_zone: Option<String>,
        policy: StatelessExprPolicy,
    ) -> Result<Self, velorix_core::standing_program::StandingProgramRuntimeError> {
        use velorix_core::standing_program::StandingProgramRuntimeError;
        identity.validate()?;
        if identity.planner_identity != scalar_planner_identity(session_time_zone.as_deref()) {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "datafusion_scalar_planner_identity",
            });
        }
        if identity.checkpoint_codec_identity != DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1 {
            return Err(StandingProgramRuntimeError::CheckpointCodecMismatch {
                expected: DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1.to_string(),
                actual: identity.checkpoint_codec_identity,
            });
        }
        let filter = match &filter_sql {
            Some(sql) => Some(
                CompiledStatelessFilter::compile_with_zone(
                    Arc::clone(&input_arrow_schema),
                    sql,
                    policy,
                    session_time_zone.as_deref(),
                )
                .await
                .map_err(|e| StandingProgramRuntimeError::ExternalRuntime {
                    reason: e.to_string(),
                })?,
            ),
            None => None,
        };
        let projection = CompiledStatelessProjection::compile_with_zone(
            Arc::clone(&input_arrow_schema),
            &projection_sql,
            policy,
            session_time_zone.as_deref(),
        )
        .await
        .map_err(|e| StandingProgramRuntimeError::ExternalRuntime {
            reason: e.to_string(),
        })?;
        Ok(Self {
            identity,
            input_schema,
            output_schema,
            input_arrow_schema,
            session_time_zone,
            projection_sql,
            filter_sql,
            projection,
            filter,
            logical_epoch: 0,
            input_frontiers: Vec::new(),
            output_batches: Vec::new(),
            applied_keys: std::collections::BTreeMap::new(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_from_plan(
        identity: velorix_core::standing_program::StandingProgramIdentity,
        input: (
            velorix_core::view_contract::RelationSchema,
            Option<&velorix_core::relation::VelorixRelationCatalogV1>,
        ),
        output_schema: velorix_core::view_contract::RelationSchema,
        backend_id: &str,
        projection_sql: String,
        filter_sql: Option<String>,
        session_time_zone: Option<String>,
        limits: super::RuntimeResourceLimits,
    ) -> Result<Self, velorix_core::standing_program::StandingProgramRuntimeError> {
        use velorix_core::standing_program::StandingProgramRuntimeError;
        if backend_id != DATAFUSION_SCALAR_BACKEND_ID {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "datafusion_scalar_backend_id",
            });
        }
        let (input_schema, catalog) = input;
        let input_arrow_schema = scalar_input_schema(&input_schema, catalog)?;
        let policy = StatelessExprPolicy {
            max_batch_rows: limits.max_expansion_rows.clamp(1, 4_096),
            max_output_bytes: limits.max_expansion_bytes.max(1),
        };
        Self::compile_sync(Self::new_async(
            identity,
            input_schema,
            output_schema,
            input_arrow_schema,
            projection_sql,
            filter_sql,
            session_time_zone,
            policy,
        ))
    }

    pub fn projection_identity_hash(&self) -> &str {
        self.projection.identity_hash()
    }

    pub fn filter_identity_hash(&self) -> Option<&str> {
        self.filter.as_ref().map(|f| f.identity_hash())
    }

    pub fn output_arrow_schema(&self) -> &SchemaRef {
        self.projection.output_schema()
    }

    fn encode_schema_ipc(
        schema: &SchemaRef,
    ) -> Result<IpcBytes, velorix_core::standing_program::StandingProgramRuntimeError> {
        let empty = RecordBatch::new_empty(Arc::clone(schema));
        Self::encode_batches_ipc(schema, &[empty])
    }

    fn encode_batches_ipc(
        schema: &SchemaRef,
        batches: &[RecordBatch],
    ) -> Result<IpcBytes, velorix_core::standing_program::StandingProgramRuntimeError> {
        let mut buf = Vec::new();
        {
            let options = arrow::ipc::writer::IpcWriteOptions::default()
                .try_with_compression(Some(arrow::ipc::CompressionType::ZSTD))
                .map_err(|e| {
                    velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                        reason: format!("arrow IPC ZSTD init failed: {e}"),
                    }
                })?;
            let mut writer = arrow::ipc::writer::StreamWriter::try_new_with_options(
                &mut buf,
                schema.as_ref(),
                options,
            )
            .map_err(|e| {
                velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                    reason: format!("arrow IPC encode init failed: {e}"),
                }
            })?;
            for batch in batches {
                writer.write(batch).map_err(|e| {
                    velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                        reason: format!("arrow IPC encode write failed: {e}"),
                    }
                })?;
            }
            writer.finish().map_err(|e| {
                velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                    reason: format!("arrow IPC encode finish failed: {e}"),
                }
            })?;
        }
        Ok(IpcBytes(buf))
    }

    fn decode_batches_ipc(
        bytes: &[u8],
    ) -> Result<
        (SchemaRef, Vec<RecordBatch>),
        velorix_core::standing_program::StandingProgramRuntimeError,
    > {
        let reader = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
            .map_err(|e| {
            velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                reason: format!("arrow IPC decode init failed: {e}"),
            }
        })?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for batch in reader {
            let batch = batch.map_err(|e| {
                velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                    reason: format!("arrow IPC decode batch failed: {e}"),
                }
            })?;
            if batch.num_rows() > 0 {
                batches.push(batch);
            }
        }
        Ok((schema, batches))
    }

    pub(super) fn compile_sync<T, F>(
        future: F,
    ) -> Result<T, velorix_core::standing_program::StandingProgramRuntimeError>
    where
        F: std::future::Future<
                Output = Result<T, velorix_core::standing_program::StandingProgramRuntimeError>,
            > + Send,
        T: Send,
    {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            match handle.runtime_flavor() {
                tokio::runtime::RuntimeFlavor::MultiThread => {
                    tokio::task::block_in_place(|| handle.block_on(future))
                }
                _ => std::thread::scope(|s| {
                    s.spawn(|| {
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .map_err(|e| {
                                velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                                    reason: e.to_string(),
                                }
                            })?;
                        rt.block_on(future)
                    })
                    .join()
                    .map_err(|_| {
                        velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                            reason: "datafusion compile thread panicked".into(),
                        }
                    })?
                }),
            }
        } else {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| {
                    velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                        reason: e.to_string(),
                    }
                })?;
            rt.block_on(future)
        }
    }
}

fn scalar_input_schema(
    input: &velorix_core::view_contract::RelationSchema,
    catalog: Option<&velorix_core::relation::VelorixRelationCatalogV1>,
) -> Result<SchemaRef, velorix_core::standing_program::StandingProgramRuntimeError> {
    use arrow::datatypes::DataType;
    use velorix_core::standing_program::StandingProgramRuntimeError;

    // SQL Utf8 loses the physical string layout. Use the catalog's Arrow
    // mapping (including the dictionary key width) for both planning and
    // execution. Checkpoints persist this exact, weight-free schema via IPC.
    let physical = catalog
        .map(velorix_core::relation::datafusion_schema_from_catalog)
        .transpose()
        .map_err(|e| StandingProgramRuntimeError::ExternalRuntime {
            reason: e.to_string(),
        })?;
    let fields = input
        .columns
        .iter()
        .map(|col| {
            let mut dt = sql_data_type_to_arrow(&col.data_type)?;
            if let (DataType::Utf8, Some(schema)) = (&dt, &physical) {
                let field = schema.field_with_name(&col.name).map_err(|e| {
                    StandingProgramRuntimeError::ExternalRuntime {
                        reason: e.to_string(),
                    }
                })?;
                if arrow_data_type_to_sql(field.data_type()).as_ref() != Some(&col.data_type) {
                    return Err(StandingProgramRuntimeError::ExternalRuntime {
                        reason: format!("inconsistent scalar string layout for {}", col.name),
                    });
                }
                dt = field.data_type().clone();
            }
            Ok(arrow::datatypes::Field::new(&col.name, dt, col.nullable))
        })
        .collect::<Result<Vec<_>, StandingProgramRuntimeError>>()?;
    Ok(Arc::new(arrow::datatypes::Schema::new(fields)))
}

fn sql_data_type_to_arrow(
    ty: &velorix_core::view_contract::SqlDataType,
) -> Result<arrow::datatypes::DataType, velorix_core::standing_program::StandingProgramRuntimeError>
{
    use arrow::datatypes::{DataType, TimeUnit};
    use velorix_core::view_contract::SqlDataType;
    Ok(match ty {
        SqlDataType::Bool => DataType::Boolean,
        SqlDataType::Int8 => DataType::Int8,
        SqlDataType::Int16 => DataType::Int16,
        SqlDataType::Int32 => DataType::Int32,
        SqlDataType::Int64 => DataType::Int64,
        SqlDataType::UInt8 => DataType::UInt8,
        SqlDataType::UInt16 => DataType::UInt16,
        SqlDataType::UInt32 => DataType::UInt32,
        SqlDataType::UInt64 => DataType::UInt64,
        SqlDataType::Float32 => DataType::Float32,
        SqlDataType::Float64 => DataType::Float64,
        SqlDataType::Utf8 => DataType::Utf8,
        SqlDataType::Decimal { precision, scale } => DataType::Decimal128(*precision, *scale as i8),
        SqlDataType::Varbinary => DataType::Binary,
        SqlDataType::Binary { .. } => super::output::arrow_data_type(ty)?,
        SqlDataType::Time => DataType::Time64(TimeUnit::Nanosecond),
        SqlDataType::Date => DataType::Date32,
        SqlDataType::Timestamp { timezone: None } => {
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        }
        SqlDataType::Timestamp { timezone: Some(tz) } => {
            DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from(tz.as_str())))
        }
        other => {
            return Err(
                velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                    reason: format!(
                        "unsupported input column type for DataFusionScalar: {other:?}"
                    ),
                },
            );
        }
    })
}

// A raw Arrow input must round-trip through the same bounded child layout
// used to recompile the persisted scan. No nested physical overrides exist.
fn valid_scan_struct(fields: &arrow::datatypes::Fields) -> bool {
    use velorix_core::view_contract::{SqlStructField, MAX_SQL_STRUCT_FIELDS};
    if fields.is_empty() || fields.len() > MAX_SQL_STRUCT_FIELDS {
        return false;
    }
    let children = fields
        .iter()
        .map(|child| {
            Some(SqlStructField {
                name: child.name().clone(),
                data_type: arrow_data_type_to_sql(child.data_type())?,
                nullable: child.is_nullable(),
            })
        })
        .collect::<Option<Vec<_>>>();
    children.is_some_and(|children| {
        matches!(super::native_dag_engine::inactive_struct_type(&children),
            Ok(arrow::datatypes::DataType::Struct(rebuilt)) if rebuilt == *fields)
    })
}

// A NativeDag scan must be reproducible from its logical fields at restore.
// Only top-level string overrides are recorded: never collapse a nested
// Utf8View/LargeUtf8 leaf to Utf8 (or change child nullability).
fn list_scan_input_schema(
    catalog: &velorix_core::relation::VelorixRelationCatalogV1,
    input: &velorix_core::view_contract::RelationSchema,
) -> Result<SchemaRef, velorix_core::standing_program::StandingProgramRuntimeError> {
    use velorix_core::standing_program::StandingProgramRuntimeError;
    use velorix_core::view_contract::SqlDataType;
    let physical =
        velorix_core::relation::datafusion_schema_from_catalog(catalog).map_err(|e| {
            StandingProgramRuntimeError::ExternalRuntime {
                reason: e.to_string(),
            }
        })?;
    let fields = catalog
        .relation_schema
        .columns
        .iter()
        .zip(physical.fields())
        .filter(|(column, _)| column.column_id != catalog.relation_schema.weight_column_id)
        .map(|(_, field)| Arc::clone(field))
        .collect::<Vec<_>>();
    if fields.len() != input.columns.len() {
        return Err(StandingProgramRuntimeError::ExternalRuntime {
            reason: "list scan column count differs from catalog".into(),
        });
    }
    let has_list = input
        .columns
        .iter()
        .any(|c| matches!(c.data_type, SqlDataType::Array { .. }));
    for (column, field) in input.columns.iter().zip(&fields) {
        if &column.name != field.name()
            || column.nullable != field.is_nullable()
            || matches!(column.data_type, SqlDataType::Struct { .. })
                != matches!(field.data_type(), arrow::datatypes::DataType::Struct(_))
        {
            return Err(StandingProgramRuntimeError::ExternalRuntime {
                reason: format!("list scan field mismatch for column {}", column.name),
            });
        }
        if let SqlDataType::Struct { fields: children } = &column.data_type {
            if !has_list
                || super::native_dag_engine::inactive_struct_type(children)
                    .ok()
                    .as_ref()
                    != Some(field.data_type())
            {
                return Err(StandingProgramRuntimeError::ExternalRuntime {
                    reason: format!("noncanonical list scan struct for column {}", column.name),
                });
            }
        }
        if matches!(
            column.data_type,
            SqlDataType::Array { .. } | SqlDataType::Binary { .. }
        ) && super::output::arrow_data_type(&column.data_type)? != *field.data_type()
        {
            return Err(StandingProgramRuntimeError::ExternalRuntime {
                reason: format!("noncanonical list layout for column {}", column.name),
            });
        }
    }
    Ok(Arc::new(arrow::datatypes::Schema::new(fields)))
}

impl velorix_core::standing_program::StandingProgramRuntime for DataFusionStatelessRuntime {
    fn program_identity(&self) -> &velorix_core::standing_program::StandingProgramIdentity {
        &self.identity
    }

    fn input_schemas(&self) -> Vec<velorix_core::view_contract::RelationSchema> {
        vec![self.input_schema.clone()]
    }

    fn output_schemas(&self) -> Vec<velorix_core::view_contract::RelationSchema> {
        vec![self.output_schema.clone()]
    }

    fn logical_epoch(&self) -> velorix_core::engine::LogicalEpoch {
        self.logical_epoch
    }

    fn apply_changes(
        &mut self,
        logical_epoch: velorix_core::engine::LogicalEpoch,
        idempotency_key: velorix_core::standing_program::EpochIdempotencyKey,
        input_changes: Vec<velorix_core::standing_program::RelationInputBatch>,
    ) -> Result<
        velorix_core::standing_program::EpochCommit,
        velorix_core::standing_program::StandingProgramRuntimeError,
    > {
        use velorix_core::standing_program::{
            EpochCommit, RelationFrontier, StandingProgramRuntimeError, ViewOutputBatch,
        };
        let key_str = idempotency_key.as_str().to_string();
        if let Some(&first_epoch) = self.applied_keys.get(&key_str) {
            if first_epoch == logical_epoch {
                return Ok(EpochCommit {
                    logical_epoch: self.logical_epoch,
                    idempotency_key,
                    input_frontiers: self.input_frontiers.clone(),
                    input_event_time_frontiers: Vec::new(),
                    output_deltas: Vec::new(),
                    output_batches: vec![ViewOutputBatch {
                        view_id: self.output_schema.relation_id.clone(),
                        schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                        batches: self.output_batches.clone(),
                    }],
                });
            }
            return Err(StandingProgramRuntimeError::IdempotencyKeyConflict {
                idempotency_key: key_str,
                first_epoch,
                attempted_epoch: logical_epoch,
            });
        }
        if logical_epoch <= self.logical_epoch {
            return Err(StandingProgramRuntimeError::NonMonotonicLogicalEpoch {
                current: self.logical_epoch,
                attempted: logical_epoch,
            });
        }

        let mut next_frontiers = self.input_frontiers.clone();
        let mut staged_batches = Vec::new();
        for input in input_changes {
            if !input.encoding.is_source() {
                return Err(StandingProgramRuntimeError::ExternalRuntime {
                    reason: "signed relation deltas require the weighted DAG runtime".into(),
                });
            }
            if input.relation_id != self.input_schema.relation_id
                || input.relation_version != self.input_schema.relation_version
            {
                return Err(StandingProgramRuntimeError::ExternalRuntime {
                    reason: format!(
                        "unexpected input relation {}:{}",
                        input.relation_id, input.relation_version
                    ),
                });
            }
            if let Some(pos) = next_frontiers.iter().position(|f| {
                f.relation_id == input.relation_id
                    && f.relation_version == input.relation_version
                    && f.stream_id == input.stream_id
                    && f.partition_id == input.partition_id
            }) {
                let committed = next_frontiers[pos].committed_offset_exclusive;
                if input.start_offset_inclusive != committed {
                    return Err(StandingProgramRuntimeError::ExternalRuntime {
                        reason: format!(
                            "non-contiguous offset: expected {committed}, got {}",
                            input.start_offset_inclusive
                        ),
                    });
                }
                next_frontiers[pos].committed_offset_exclusive = input.end_offset_exclusive;
            } else {
                next_frontiers.push(RelationFrontier {
                    relation_id: input.relation_id.clone(),
                    relation_version: input.relation_version.clone(),
                    stream_id: input.stream_id.clone(),
                    partition_id: input.partition_id,
                    committed_offset_exclusive: input.end_offset_exclusive,
                });
            }
            for batch in input.batches {
                // This snapshot is append-only. Never convert a signed change
                // or multiplicity to a single insertion, even on filtered rows.
                let expected_cols = self.input_arrow_schema.fields().len();
                let batch = if batch.num_columns() == expected_cols + 1
                    && matches!(
                        batch.schema().field(expected_cols).name().as_str(),
                        "__velorix_internal_weight" | "_weight"
                    )
                    && batch.schema().field(expected_cols).data_type()
                        == &arrow::datatypes::DataType::Int64
                {
                    let weights = batch
                        .column(expected_cols)
                        .as_any()
                        .downcast_ref::<arrow::array::Int64Array>()
                        .ok_or(StandingProgramRuntimeError::InvalidProgramIdentity {
                            field: "datafusion_scalar_weight",
                        })?;
                    if weights.iter().any(|weight| weight != Some(1)) {
                        return Err(StandingProgramRuntimeError::ExternalRuntime {
                            reason: "non-unit weights require the weighted DAG runtime".into(),
                        });
                    }
                    let indices: Vec<usize> = (0..expected_cols).collect();
                    batch.project(&indices).map_err(|e| {
                        StandingProgramRuntimeError::ExternalRuntime {
                            reason: e.to_string(),
                        }
                    })?
                } else {
                    batch
                };
                let filtered = match &self.filter {
                    Some(filter) => filter.filter_batch(&batch).map_err(|e| {
                        StandingProgramRuntimeError::ExternalRuntime {
                            reason: e.to_string(),
                        }
                    })?,
                    None => batch,
                };
                if filtered.num_rows() == 0 {
                    continue;
                }
                let projected = self.projection.evaluate_batch(&filtered).map_err(|e| {
                    StandingProgramRuntimeError::ExternalRuntime {
                        reason: e.to_string(),
                    }
                })?;
                if projected.num_rows() > 0 {
                    staged_batches.push(projected);
                }
            }
        }

        // Atomic commit: only mutate runtime state after all batches succeed.
        let delta = Self::delta_from_batches(&staged_batches)?;
        self.output_batches.extend(staged_batches);
        self.input_frontiers = next_frontiers;
        self.logical_epoch = logical_epoch;
        self.applied_keys.insert(key_str, logical_epoch);

        Ok(EpochCommit {
            logical_epoch: self.logical_epoch,
            idempotency_key,
            input_frontiers: self.input_frontiers.clone(),
            input_event_time_frontiers: Vec::new(),
            output_deltas: vec![velorix_core::standing_program::ViewOutputDelta {
                view_id: self.output_schema.relation_id.clone(),
                schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                delta,
            }],
            output_batches: vec![ViewOutputBatch {
                view_id: self.output_schema.relation_id.clone(),
                schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
                batches: self.output_batches.clone(),
            }],
        })
    }

    fn materialized_view_page(
        &self,
        view: velorix_core::standing_program::ScopedViewId,
        page: velorix_core::standing_program::SnapshotPageRequest,
    ) -> Result<
        velorix_core::standing_program::MaterializedViewPage,
        velorix_core::standing_program::StandingProgramRuntimeError,
    > {
        use velorix_core::standing_program::{MaterializedViewPage, StandingProgramRuntimeError};
        if view.tenant_id != self.identity.tenant_id
            || view.program_id != self.identity.program_id
            || view.view_id != self.output_schema.relation_id
        {
            return Err(StandingProgramRuntimeError::UnknownView {
                view_id: view.view_id,
            });
        }
        let _ = page;
        Ok(MaterializedViewPage {
            view,
            logical_epoch: self.logical_epoch,
            schema_fingerprint: self.output_schema.schema_fingerprint.clone(),
            batches: self.output_batches.clone(),
            next_page_token: None,
        })
    }

    fn checkpoint(
        &self,
    ) -> Result<
        velorix_core::standing_program::RuntimeCheckpoint,
        velorix_core::standing_program::StandingProgramRuntimeError,
    > {
        use velorix_core::arrow_state::ArrowState;
        use velorix_core::standing_program::{
            DurableStateRoot, RuntimeCheckpoint, RuntimeCheckpointStatePayload, ViewFrontier,
        };
        let input_arrow_schema_ipc = Self::encode_schema_ipc(&self.input_arrow_schema)?;
        let output_arrow_schema_ipc = Self::encode_schema_ipc(self.projection.output_schema())?;
        let output_batches_ipc =
            Self::encode_batches_ipc(self.projection.output_schema(), &self.output_batches)?;
        let payload_struct = DataFusionScalarCheckpointPayload {
            schema_version: 1,
            backend_id: DATAFUSION_SCALAR_BACKEND_ID.to_string(),
            session_time_zone: self.session_time_zone.clone(),
            projection_sql: self.projection_sql.clone(),
            filter_sql: self.filter_sql.clone(),
            projection_identity_hash: self.projection.identity_hash().to_string(),
            filter_identity_hash: self.filter.as_ref().map(|f| f.identity_hash().to_string()),
            input_schema: self.input_schema.clone(),
            output_schema: self.output_schema.clone(),
            input_arrow_schema_ipc,
            output_arrow_schema_ipc,
            output_batches_ipc,
            applied_keys: self
                .applied_keys
                .iter()
                .map(|(k, v)| (k.clone(), *v))
                .collect(),
        };
        let arrow_state = ArrowState::from_serializable(&payload_struct).map_err(|e| {
            velorix_core::standing_program::StandingProgramRuntimeError::ExternalRuntime {
                reason: format!("checkpoint encode failed: {e}"),
            }
        })?;
        let content_hash = stable_bytes_hash(arrow_state.as_bytes());
        Ok(RuntimeCheckpoint {
            identity: self.identity.clone(),
            logical_epoch: self.logical_epoch,
            input_frontiers: self.input_frontiers.clone(),
            input_event_time_frontiers: Vec::new(),
            output_frontiers: vec![ViewFrontier {
                view_id: self.output_schema.relation_id.clone(),
                committed_epoch: self.logical_epoch,
            }],
            checkpoint_codec_identity: DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1.to_string(),
            state_root: DurableStateRoot {
                object_key: format!(
                    "checkpoints/{}/{}/epoch-{}.arrow",
                    self.identity.program_id, self.output_schema.relation_id, self.logical_epoch
                ),
                content_hash,
            },
            state_payload: Some(RuntimeCheckpointStatePayload {
                codec_identity: DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1.to_string(),
                payload: arrow_state,
            }),
            output_manifest_refs: Vec::new(),
            owner_epoch: None,
            input_coverage: None,
            causal_cut: None,
        })
    }

    fn restore(
        checkpoint: velorix_core::standing_program::RuntimeCheckpoint,
    ) -> Result<Self, velorix_core::standing_program::StandingProgramRuntimeError>
    where
        Self: Sized,
    {
        use velorix_core::standing_program::StandingProgramRuntimeError;
        checkpoint.identity.validate()?;
        if checkpoint.checkpoint_codec_identity != DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1 {
            return Err(StandingProgramRuntimeError::CheckpointCodecMismatch {
                expected: DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1.to_string(),
                actual: checkpoint.checkpoint_codec_identity,
            });
        }
        let state_payload = checkpoint.state_payload.ok_or(
            StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "datafusion_scalar_state_payload",
            },
        )?;
        if state_payload.codec_identity != DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1 {
            return Err(StandingProgramRuntimeError::CheckpointCodecMismatch {
                expected: DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1.to_string(),
                actual: state_payload.codec_identity,
            });
        }
        let expected_hash = stable_bytes_hash(state_payload.payload.as_bytes());
        if checkpoint.state_root.content_hash != expected_hash {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "datafusion_scalar_state_hash",
            });
        }
        let decoded: DataFusionScalarCheckpointPayload =
            state_payload.payload.decode().map_err(|e| {
                StandingProgramRuntimeError::ExternalRuntime {
                    reason: format!("checkpoint decode failed: {e}"),
                }
            })?;
        if decoded.schema_version != 1 || decoded.backend_id != DATAFUSION_SCALAR_BACKEND_ID {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "datafusion_scalar_backend_id",
            });
        }
        let (input_arrow_schema, _) = Self::decode_batches_ipc(&decoded.input_arrow_schema_ipc.0)?;
        let (saved_out_schema, output_batches) =
            Self::decode_batches_ipc(&decoded.output_batches_ipc.0)?;
        let (expected_out_schema, _) =
            Self::decode_batches_ipc(&decoded.output_arrow_schema_ipc.0)?;
        if saved_out_schema != expected_out_schema {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "datafusion_scalar_output_schema",
            });
        }

        let identity = checkpoint.identity;
        let input_schema = decoded.input_schema;
        let output_schema = decoded.output_schema;
        let projection_sql = decoded.projection_sql;
        let filter_sql = decoded.filter_sql;
        let mut runtime = Self::compile_sync(Self::new_async(
            identity,
            input_schema,
            output_schema,
            input_arrow_schema,
            projection_sql,
            filter_sql,
            decoded.session_time_zone,
            StatelessExprPolicy::default(),
        ))?;

        if runtime.projection.identity_hash() != decoded.projection_identity_hash
            || runtime
                .filter
                .as_ref()
                .map(|f| f.identity_hash().to_string())
                != decoded.filter_identity_hash
            || runtime.projection.output_schema() != &saved_out_schema
        {
            return Err(StandingProgramRuntimeError::InvalidProgramIdentity {
                field: "datafusion_scalar_expression_identity",
            });
        }

        runtime.logical_epoch = checkpoint.logical_epoch;
        runtime.input_frontiers = checkpoint.input_frontiers;
        runtime.output_batches = output_batches;
        runtime.applied_keys = decoded.applied_keys.into_iter().collect();
        Ok(runtime)
    }
}

/// Output of [`try_plan_datafusion_scalar_view`]: immutable metadata that
/// `velorix-core` can store inside `VelorixLogicalViewExecutionV1::DataFusionScalar`
/// without taking a `datafusion` dependency.
#[derive(Clone, Debug)]
pub struct DataFusionScalarPlannedView {
    pub backend_id: String,
    pub session_time_zone: Option<String>,
    pub projection_sql: String,
    pub filter_sql: Option<String>,
    pub output_schema: velorix_core::view_contract::RelationSchema,
}

fn arrow_data_type_to_sql(
    dt: &arrow::datatypes::DataType,
) -> Option<velorix_core::view_contract::SqlDataType> {
    use arrow::datatypes::DataType;
    use velorix_core::view_contract::SqlDataType;
    Some(match dt {
        DataType::Boolean => SqlDataType::Bool,
        DataType::Int8 => SqlDataType::Int8,
        DataType::Int16 => SqlDataType::Int16,
        DataType::Int32 => SqlDataType::Int32,
        DataType::Int64 => SqlDataType::Int64,
        DataType::UInt8 => SqlDataType::UInt8,
        DataType::UInt16 => SqlDataType::UInt16,
        DataType::UInt32 => SqlDataType::UInt32,
        DataType::UInt64 => SqlDataType::UInt64,
        DataType::Float32 => SqlDataType::Float32,
        DataType::Float64 => SqlDataType::Float64,
        // Physical string encodings (including dictionaries) preserve their
        // exact Arrow types inside `DataFusionStatelessRuntime` checkpoints
        // and render as UTF-8 strings at the REST JSON boundary.
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => SqlDataType::Utf8,
        DataType::Dictionary(_, value_type)
            if matches!(
                value_type.as_ref(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) =>
        {
            SqlDataType::Utf8
        }
        DataType::Decimal128(precision, scale) if *scale >= 0 => SqlDataType::Decimal {
            precision: *precision,
            scale: *scale as u8,
        },
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => SqlDataType::Varbinary,
        DataType::FixedSizeBinary(len) if (1..=MAX_FIXED_BINARY_WIDTH).contains(len) => {
            SqlDataType::Binary {
                length: u32::try_from(*len).ok()?,
            }
        }
        DataType::Date32 | DataType::Date64 => SqlDataType::Date,
        DataType::Time32(_) | DataType::Time64(_) => SqlDataType::Time,
        DataType::Timestamp(_, tz) => SqlDataType::Timestamp {
            timezone: tz.as_ref().map(|s| s.to_string()),
        },
        _ => return None,
    })
}

fn bind_scalar_projection(
    sql: &str,
    catalog: &velorix_core::relation::VelorixRelationCatalogV1,
    list_scan: bool,
) -> Option<(String, Option<String>)> {
    use datafusion::sql::sqlparser::ast::{
        FunctionArguments, GroupByExpr, SelectFlavor, SetExpr, Statement, TableFactor,
    };
    use datafusion::sql::sqlparser::dialect::GenericDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    let stmts = Parser::parse_sql(&GenericDialect {}, sql).ok()?;
    let [Statement::Query(query)] = stmts.as_slice() else {
        return None;
    };
    // Only projection and WHERE are recompiled below. Reject every other
    // clause before extracting them, even if DataFusion would ignore it.
    if query.with.is_some()
        || query.order_by.is_some()
        || query.limit_clause.is_some()
        || query.fetch.is_some()
        || !query.locks.is_empty()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
        || !query.pipe_operators.is_empty()
    {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    if !matches!(select.flavor, SelectFlavor::Standard)
        || select.distinct.is_some()
        || select.top.is_some()
        || select.into.is_some()
        || select.select_modifiers.is_some()
        || select.exclude.is_some()
        || !select.optimizer_hints.is_empty()
        || !select.lateral_views.is_empty()
        || select.prewhere.is_some()
        || !select.connect_by.is_empty()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || !select.named_window.is_empty()
        || select.value_table_mode.is_some()
        || select.having.is_some()
        || select.qualify.is_some()
        || select.projection.is_empty()
        || select.projection.len() > velorix_core::view_contract::MAX_RELATION_COLUMNS
        || (list_scan && select.selection.is_some())
        || select.from.len() != 1
        || !select.from[0].joins.is_empty()
    {
        return None;
    }
    match &select.group_by {
        GroupByExpr::Expressions(exprs, modifiers) if exprs.is_empty() && modifiers.is_empty() => {}
        _ => return None,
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
    } = &select.from[0].relation
    else {
        return None;
    };
    if !with_hints.is_empty() || !partitions.is_empty() || !index_hints.is_empty() {
        return None;
    }
    let [part] = name.0.as_slice() else {
        return None;
    };
    let table = part.as_ident()?;
    let table_name = name.to_string();
    if !table_name.eq_ignore_ascii_case(&catalog.relation_schema.relation_name)
        && !table_name.eq_ignore_ascii_case(&catalog.relation_schema.relation_id)
    {
        return None;
    }

    // Bind the visible qualifier before compiling against the private input
    // table. Never rewrite strings, function names or unknown qualifiers.
    use datafusion::sql::sqlparser::ast::{
        visit_expressions_mut, Expr, Ident, SelectItem, SelectItemQualifiedWildcardKind,
    };
    use std::ops::ControlFlow;
    let visible = match alias {
        Some(a) if a.columns.is_empty() && a.at.is_none() => a.name.clone(),
        Some(_) => return None,
        None => table.clone(),
    };
    let normalized = |id: &Ident| {
        if id.quote_style.is_some() {
            id.value.clone()
        } else {
            id.value.to_ascii_lowercase()
        }
    };
    let visible = normalized(&visible);
    let bind = |expr: &mut Expr| {
        if let Expr::Function(f) = expr {
            if f.filter.is_some()
                || f.over.is_some()
                || f.null_treatment.is_some()
                || !f.within_group.is_empty()
                || !matches!(f.parameters, FunctionArguments::None)
                || f.uses_odbc_syntax
                || matches!(&f.args, FunctionArguments::List(args)
                    if args.duplicate_treatment.is_some() || !args.clauses.is_empty())
            {
                return ControlFlow::Break(());
            }
        }
        if let Expr::CompoundIdentifier(ids) = expr {
            let [qualifier, column] = ids.as_slice() else {
                return ControlFlow::Break(());
            };
            if normalized(qualifier) != visible {
                return ControlFlow::Break(());
            }
            *expr = Expr::Identifier(column.clone());
        }
        ControlFlow::Continue(())
    };
    let mut projection = select.projection.clone();
    // Qualified stars are select items, not CompoundIdentifier expressions.
    // The compiled input schema already omits the private weight column.
    for item in &mut projection {
        // The physical projection is compiled against a private
        // table name. Bind computed names before removing qualifiers so
        // that DataFusion cannot expose that name in an output field.
        if list_scan {
            if let SelectItem::UnnamedExpr(expr) = item {
                if !matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                    *item = SelectItem::ExprWithAlias {
                        alias: datafusion::sql::sqlparser::ast::Ident::with_quote(
                            '"',
                            expr.to_string(),
                        ),
                        expr: expr.clone(),
                    };
                }
            }
        }
        if let SelectItem::QualifiedWildcard(kind, options) = item {
            let SelectItemQualifiedWildcardKind::ObjectName(name) = kind else {
                return None;
            };
            let [part] = name.0.as_slice() else {
                return None;
            };
            if !part.as_ident().is_some_and(|id| normalized(id) == visible) {
                return None;
            }
            *item = SelectItem::Wildcard(options.clone());
        }
        match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }
                if !list_scan
                    || bounded_list_expression(expr, 0)
                    || (catalog.relation_schema.columns.iter().any(|c| {
                        matches!(
                            c.physical_arrow_type,
                            velorix_core::relation::ArrowPhysicalTypeV1::FixedSizeBinary { .. }
                        )
                    }) && bounded_binary_expression(expr)) => {}
            SelectItem::Wildcard(options) if !list_scan && options.to_string().is_empty() => {}
            _ => return None,
        }
    }
    let mut selection = select.selection.clone();
    if visit_expressions_mut(&mut projection, bind).is_break()
        || visit_expressions_mut(&mut selection, bind).is_break()
    {
        return None;
    }
    let projection_sql = projection
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let filter_sql = selection.as_ref().map(ToString::to_string);
    Some((projection_sql, filter_sql))
}

// Binary casts may allocate during constant folding, before the output budget
// is enforced. Only accept literal widths and a non-expanding expression tree.
fn bounded_binary_expression(expr: &datafusion::sql::sqlparser::ast::Expr) -> bool {
    use datafusion::sql::sqlparser::ast::{
        BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Value,
    };
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => true,
        Expr::Value(v) => matches!(v.value, Value::HexStringLiteral(_) | Value::Null),
        Expr::Nested(inner) => bounded_binary_expression(inner),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq | BinaryOperator::NotEq,
            right,
        } => bounded_binary_expression(left) && bounded_binary_expression(right),
        Expr::Function(f) => {
            let ([name], FunctionArguments::List(args)) = (f.name.0.as_slice(), &f.args) else {
                return false;
            };
            let Some(name) = name.as_ident() else {
                return false;
            };
            if f.filter.is_some()
                || f.over.is_some()
                || !f.within_group.is_empty()
                || !matches!(f.parameters, FunctionArguments::None)
                || !args.clauses.is_empty()
                || args.duplicate_treatment.is_some()
            {
                return false;
            }
            match args.args.as_slice() {
                [FunctionArg::Unnamed(FunctionArgExpr::Expr(value))]
                    if name.value.eq_ignore_ascii_case("arrow_typeof") =>
                {
                    bounded_binary_expression(value)
                }
                [FunctionArg::Unnamed(FunctionArgExpr::Expr(value)), FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(target)))]
                    if name.value.eq_ignore_ascii_case("arrow_cast") =>
                {
                    let Value::SingleQuotedString(target) = &target.value else {
                        return false;
                    };
                    (matches!(target.as_str(), "Binary" | "BinaryView")
                        || target
                            .strip_prefix("FixedSizeBinary(")
                            .and_then(|v| v.strip_suffix(')'))
                            .and_then(|v| v.parse::<i32>().ok())
                            .is_some_and(|n| (1..=MAX_FIXED_BINARY_WIDTH).contains(&n)))
                        && bounded_binary_expression(value)
                }
                _ => false,
            }
        }
        _ => false,
    }
}

// Intermediate arrays are allocated before the scalar output byte check.
// Constructors must be literal trees, even under an accessor or parentheses:
// duplicating a list column can otherwise amplify an arbitrary input batch.
fn bounded_list_expression(
    expr: &datafusion::sql::sqlparser::ast::Expr,
    constructor_depth: usize,
) -> bool {
    use datafusion::sql::sqlparser::ast::{
        Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Value,
    };
    use velorix_core::view_contract::MAX_SQL_TYPE_NESTING_DEPTH;

    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => constructor_depth == 0,
        Expr::Nested(inner) => bounded_list_expression(inner, constructor_depth),
        Expr::Array(array) if constructor_depth < MAX_SQL_TYPE_NESTING_DEPTH => array
            .elem
            .iter()
            .all(|item| bounded_list_expression(item, constructor_depth + 1)),
        Expr::Value(value) => !matches!(value.value, Value::Placeholder(_)),
        Expr::Function(function) => {
            let ([part], FunctionArguments::List(args)) =
                (function.name.0.as_slice(), &function.args)
            else {
                return false;
            };
            let Some(id) = part.as_ident() else {
                return false;
            };
            let name = id.value.to_ascii_lowercase();
            let child_depth = match name.split_once('_') {
                Some(("make", "array" | "list"))
                    if constructor_depth < MAX_SQL_TYPE_NESTING_DEPTH =>
                {
                    constructor_depth + 1
                }
                Some((
                    "array" | "list",
                    "has" | "has_all" | "has_any" | "contains" | "position" | "length" | "ndims"
                    | "empty" | "element",
                )) if constructor_depth == 0 => 0,
                _ => return false,
            };
            args.args.iter().all(|arg| {
                matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(child))
                    if bounded_list_expression(child, child_depth))
            })
        }
        _ => false,
    }
}

/// Bind the same SQL at admission and restore. No filter, implicit projection
/// rewrite or optimizer retry is valid for a list-bearing scan.
pub(super) fn bound_list_projection_sql(
    sql: &str,
    catalog: &velorix_core::relation::VelorixRelationCatalogV1,
) -> Option<String> {
    if sql.to_ascii_lowercase().contains("__velorix_") {
        return None;
    }
    if let Some(projection) =
        velorix_core::view_plan::generic_dag::bound_unnest_projection_sql(sql, catalog).ok()?
    {
        return Some(projection);
    }
    let (projection, _) = bind_scalar_projection(sql, catalog, true)?;
    Some(projection)
}

/// Attempts to plan a single-relation `SELECT <projection> FROM <rel> [WHERE <pred>]`
/// through DataFusion's strict stateless admission boundary.
///
/// Returns `Ok(None)` when the SQL shape is outside single-relation stateless
/// `SELECT ... FROM <rel> [WHERE ...]` or when an output Arrow type is not yet
/// representable in `SqlDataType`. Returns `Err(...)` when a matching stateless
/// query violates admission rules (e.g. volatile/stateful/subquery expression).
pub async fn try_plan_datafusion_scalar_view(
    sql: &str,
    catalog: &velorix_core::relation::VelorixRelationCatalogV1,
    view_id: &str,
    session_time_zone: Option<&str>,
    limits: super::RuntimeResourceLimits,
) -> Result<
    Option<DataFusionScalarPlannedView>,
    velorix_core::standing_program::StandingProgramRuntimeError,
> {
    use velorix_core::standing_program::StandingProgramRuntimeError;
    use velorix_core::view_contract::{ColumnSchema, RelationSchema};

    let Some((projection_sql, filter_sql)) = bind_scalar_projection(sql, catalog, false) else {
        return Ok(None);
    };
    let input_relation = velorix_core::view_contract::catalog_input_relation_schema(catalog)
        .map_err(|e| StandingProgramRuntimeError::ExternalRuntime {
            reason: e.to_string(),
        })?;
    let input_arrow_schema = scalar_input_schema(&input_relation, Some(catalog))?;
    let policy = StatelessExprPolicy {
        max_batch_rows: limits.max_expansion_rows.clamp(1, 4_096),
        max_output_bytes: limits.max_expansion_bytes.max(1),
    };

    if let Some(ref fsql) = filter_sql {
        CompiledStatelessFilter::compile_with_zone(
            Arc::clone(&input_arrow_schema),
            fsql,
            policy,
            session_time_zone,
        )
        .await
        .map_err(|e| StandingProgramRuntimeError::ExternalRuntime {
            reason: e.to_string(),
        })?;
    }
    let compiled_proj = CompiledStatelessProjection::compile_with_zone(
        input_arrow_schema,
        &projection_sql,
        policy,
        session_time_zone,
    )
    .await
    .map_err(|e| StandingProgramRuntimeError::ExternalRuntime {
        reason: e.to_string(),
    })?;

    let mut columns = Vec::with_capacity(compiled_proj.output_schema().fields().len());
    for field in compiled_proj.output_schema().fields() {
        let Some(data_type) = arrow_data_type_to_sql(field.data_type()) else {
            return Ok(None);
        };
        columns.push(ColumnSchema {
            name: field.name().clone(),
            data_type,
            nullable: field.is_nullable(),
        });
    }
    let schema_fingerprint = stable_bytes_hash(&serde_json::to_vec(&columns).map_err(|e| {
        StandingProgramRuntimeError::ExternalRuntime {
            reason: e.to_string(),
        }
    })?);
    let output_schema = RelationSchema {
        relation_id: view_id.to_string(),
        relation_name: view_id.to_string(),
        relation_version: "v1".to_string(),
        schema_fingerprint,
        columns,
        primary_key: Vec::new(),
    };

    Ok(Some(DataFusionScalarPlannedView {
        backend_id: DATAFUSION_SCALAR_BACKEND_ID.to_string(),
        session_time_zone: session_time_zone.map(str::to_owned),
        projection_sql,
        filter_sql,
        output_schema,
    }))
}

/// Attempts to plan an arbitrary SQL query (CTEs, derived tables, multi-table
/// equi-joins, stateless expressions, `WHERE`, `GROUP BY`, `HAVING`, `DISTINCT`,
/// `UNION` / `UNION ALL`) through DataFusion's logical planner into a
/// `GenericDagPlanV1` backed by Velorix's incremental `NativeDagRuntime`.
///
/// A terminal sort by projected columns is a read order, not a DAG operator.
/// Returns `Ok(None)` for unsupported shapes or unrepresentable Arrow types.
pub async fn try_plan_datafusion_generic_dag_view(
    sql: &str,
    catalogs: &[velorix_core::relation::VelorixRelationCatalogV1],
    view_id: &str,
    limits: super::RuntimeResourceLimits,
) -> Result<
    Option<velorix_core::view_plan::VelorixLogicalViewPlanV1>,
    velorix_core::standing_program::StandingProgramRuntimeError,
> {
    try_plan_datafusion_generic_dag_view_with_correction_horizon(
        sql, catalogs, view_id, limits, None,
    )
    .await
}

pub async fn try_plan_datafusion_generic_dag_view_with_correction_horizon(
    sql: &str,
    catalogs: &[velorix_core::relation::VelorixRelationCatalogV1],
    view_id: &str,
    limits: super::RuntimeResourceLimits,
    correction_horizon_ns: Option<i64>,
) -> Result<
    Option<velorix_core::view_plan::VelorixLogicalViewPlanV1>,
    velorix_core::standing_program::StandingProgramRuntimeError,
> {
    plan_datafusion_generic_dag(
        sql,
        catalogs,
        view_id,
        limits,
        correction_horizon_ns,
        #[cfg(test)]
        None,
    )
    .await
}

async fn plan_datafusion_generic_dag(
    sql: &str,
    catalogs: &[velorix_core::relation::VelorixRelationCatalogV1],
    view_id: &str,
    limits: super::RuntimeResourceLimits,
    correction_horizon_ns: Option<i64>,
    #[cfg(test)] lowered_nodes: Option<
        &mut Vec<velorix_core::view_plan::generic_dag::GenericDagNodeV1>,
    >,
) -> Result<
    Option<velorix_core::view_plan::VelorixLogicalViewPlanV1>,
    velorix_core::standing_program::StandingProgramRuntimeError,
> {
    use datafusion::common::Column;
    use datafusion::logical_expr::{Distinct, JoinType, LogicalPlan};
    use datafusion::sql::sqlparser;
    use datafusion::sql::unparser::expr_to_sql;
    use std::collections::BTreeMap;
    use velorix_core::relation::VelorixRelationCatalogV1;
    use velorix_core::standing_program::StandingProgramRuntimeError;
    use velorix_core::view_contract::{
        catalog_input_relation_schema, ColumnSchema, RelationSchema, SqlDataType,
    };
    use velorix_core::view_plan::generic_dag::{
        bind_output_order, build_native_dag_logical_plan, supports_left_in_mark_keys,
        GenericDagAggregateOutputV1, GenericDagAggregateV1, GenericDagExprBindingV1,
        GenericDagExprV1, GenericDagFieldIdV1, GenericDagFieldV1, GenericDagJoinKindV1,
        GenericDagNodeKindV1, GenericDagNodeV1, GenericDagPlanV1,
    };
    use velorix_core::view_plan::{
        LogicalPlanRelationRef, RuntimeScalarTypeV1, TypedExprKindV1, TypedExprNodeV1,
        TypedExprProgramV1,
    };

    let list_projection = if catalogs.iter().any(|catalog| {
        catalog.relation_schema.columns.iter().any(|column| {
            matches!(
                column.physical_arrow_type,
                velorix_core::relation::ArrowPhysicalTypeV1::FixedSizeBinary { .. }
            ) || matches!(
                column.logical_type,
                velorix_core::relation::VelorixLogicalTypeV1::Array { .. }
            )
        })
    }) {
        let [catalog] = catalogs else {
            return Ok(None);
        };
        let Some(projection) = bound_list_projection_sql(sql, catalog) else {
            return Ok(None);
        };
        if correction_horizon_ns.is_some() {
            return Ok(None);
        }
        Some(projection)
    } else {
        None
    };

    // The core parser admits closed expressions only. Infer the result using
    // the same physical compiler and private one-row seed used at restore.
    if correction_horizon_ns.is_none() && list_projection.is_none() {
        if let Ok(projection) = velorix_core::view_plan::source_free_df_projection_sql(sql) {
            fn result_type(dt: &arrow::datatypes::DataType, depth: usize) -> Option<SqlDataType> {
                if depth > velorix_core::view_contract::MAX_SQL_TYPE_NESTING_DEPTH {
                    return None;
                }
                match dt {
                    arrow::datatypes::DataType::List(child) => Some(SqlDataType::Array {
                        element_type: Box::new(result_type(child.data_type(), depth + 1)?),
                    }),
                    arrow::datatypes::DataType::Null => Some(SqlDataType::Null),
                    _ => arrow_data_type_to_sql(dt),
                }
            }
            let input = Arc::new(arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new(
                    "__empty_one",
                    arrow::datatypes::DataType::Int64,
                    false,
                ),
            ]));
            let compiled = CompiledStatelessProjection::compile_source_free_async(
                input,
                &projection,
                StatelessExprPolicy {
                    max_batch_rows: 1,
                    max_output_bytes: limits.max_expansion_bytes.max(1),
                },
            )
            .await
            .map_err(|e| StandingProgramRuntimeError::ExternalRuntime {
                reason: e.to_string(),
            })?;
            let mut columns = Vec::new();
            for field in compiled.output_schema().fields() {
                let Some(data_type) = result_type(field.data_type(), 0) else {
                    return Ok(None);
                };
                if super::output::arrow_data_type(&data_type)? != *field.data_type() {
                    return Ok(None);
                }
                columns.push(ColumnSchema {
                    name: field.name().clone(),
                    data_type,
                    nullable: field.is_nullable(),
                });
            }
            let schema_fingerprint =
                stable_bytes_hash(&serde_json::to_vec(&columns).map_err(|e| {
                    StandingProgramRuntimeError::ExternalRuntime {
                        reason: e.to_string(),
                    }
                })?);
            let output = RelationSchema {
                relation_id: view_id.to_owned(),
                relation_name: view_id.to_owned(),
                relation_version: "v1".into(),
                schema_fingerprint,
                columns,
                primary_key: vec![],
            };
            return velorix_core::view_plan::build_source_free_df_projection(sql, &output)
                .map(Some)
                .map_err(|e| StandingProgramRuntimeError::ExternalRuntime {
                    reason: e.to_string(),
                });
        }
    }
    if catalogs.is_empty() || correction_horizon_ns.is_some_and(|h| h <= 0) {
        return Ok(None);
    }

    // P0-10: Reject any raw SQL containing a reserved `__velorix_` identifier
    // before performing any event-time window AST normalization.
    #[derive(Clone)]
    struct WindowSourceSpec {
        real_key: String,
        time_ordinal: usize,
        kind: velorix_core::view_plan::generic_dag::GenericDagWindowKindV1,
        cte_plan: Option<Box<LogicalPlan>>,
    }

    fn contains_reserved_ident(query: &sqlparser::ast::Query) -> bool {
        use sqlparser::ast::{visit_expressions, visit_relations, Ident};
        use std::ops::ControlFlow;
        let bad = |s: &str| s.to_ascii_lowercase().starts_with("__velorix_");
        let mut found = false;
        let _ = visit_relations(query, |name| {
            if name
                .0
                .iter()
                .any(|p| p.as_ident().is_some_and(|i| bad(&i.value)))
            {
                found = true;
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        if found {
            return true;
        }
        let _ = visit_expressions(query, |expr| {
            let hit = match expr {
                sqlparser::ast::Expr::Identifier(Ident { value, .. }) => bad(value),
                sqlparser::ast::Expr::CompoundIdentifier(idents) => {
                    idents.iter().any(|i| bad(&i.value))
                }
                sqlparser::ast::Expr::Function(f) => f
                    .name
                    .0
                    .iter()
                    .any(|p| p.as_ident().is_some_and(|i| bad(&i.value))),
                _ => false,
            };
            if hit {
                found = true;
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        if found {
            return true;
        }
        // Check lowercase SQL token text for reserved alias/CTE identifiers too.
        let sql_lower = query.to_string().to_ascii_lowercase();
        sql_lower.contains("__velorix_")
    }

    fn parse_interval_ns(expr: &sqlparser::ast::Expr) -> Option<i64> {
        use sqlparser::ast::{DateTimeField, Expr, Interval, Value as SqlValue};
        let Expr::Interval(Interval {
            value,
            leading_field,
            ..
        }) = expr
        else {
            return None;
        };
        let raw = match value.as_ref() {
            Expr::Value(v) => match &v.value {
                SqlValue::SingleQuotedString(s) | SqlValue::DoubleQuotedString(s) => s.trim(),
                _ => return None,
            },
            _ => return None,
        };
        let (num_str, unit_str) = if let Some(field) = leading_field {
            let u = match field {
                DateTimeField::Nanosecond => "ns",
                DateTimeField::Microsecond => "us",
                DateTimeField::Millisecond => "ms",
                DateTimeField::Second => "s",
                DateTimeField::Minute => "m",
                DateTimeField::Hour => "h",
                DateTimeField::Day => "d",
                // Reject calendar units (MONTH, YEAR, etc.)
                _ => return None,
            };
            (raw, u)
        } else {
            let mut parts = raw.split_whitespace();
            let n = parts.next()?;
            let u = parts.next()?;
            if parts.next().is_some() {
                return None;
            }
            let unit = match u.to_ascii_lowercase().as_str() {
                "ns" | "nanosecond" | "nanoseconds" => "ns",
                "us" | "microsecond" | "microseconds" => "us",
                "ms" | "millisecond" | "milliseconds" => "ms",
                "s" | "sec" | "secs" | "second" | "seconds" => "s",
                "m" | "min" | "mins" | "minute" | "minutes" => "m",
                "h" | "hr" | "hrs" | "hour" | "hours" => "h",
                "d" | "day" | "days" => "d",
                _ => return None,
            };
            (n, unit)
        };
        let n: i128 = num_str.parse().ok()?;
        if n <= 0 {
            return None;
        }
        let mult: i128 = match unit_str {
            "ns" => 1,
            "us" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            "d" => 86_400_000_000_000,
            _ => return None,
        };
        i64::try_from(n.checked_mul(mult)?).ok()
    }

    fn extract_ident_name(expr: &sqlparser::ast::Expr) -> Option<String> {
        use sqlparser::ast::Expr;
        match expr {
            Expr::Identifier(id) => Some(id.value.to_ascii_lowercase()),
            Expr::CompoundIdentifier(ids) => ids.last().map(|id| id.value.to_ascii_lowercase()),
            _ => None,
        }
    }

    fn try_parse_window_tvf(
        name: &str,
        args: &[sqlparser::ast::FunctionArg],
    ) -> Option<(
        String,
        String,
        velorix_core::view_plan::generic_dag::GenericDagWindowKindV1,
    )> {
        use sqlparser::ast::{FunctionArg, FunctionArgExpr};
        use velorix_core::view_plan::generic_dag::{
            GenericDagWindowKindV1, NATIVE_DAG_MAX_HOP_FANOUT,
        };
        let lower = name.to_ascii_lowercase();
        if lower != "tumble" && lower != "hop" && lower != "cumulate" {
            return None;
        }
        let is_named = args.iter().any(|a| matches!(a, FunctionArg::Named { .. }));
        if is_named {
            let mut data_rel: Option<String> = None;
            let mut time_col: Option<String> = None;
            let mut size_ns: Option<i64> = None;
            let mut slide_ns: Option<i64> = None;
            let mut step_ns: Option<i64> = None;
            for arg in args {
                let FunctionArg::Named { name, arg, .. } = arg else {
                    return None;
                };
                let key = name.value.to_ascii_lowercase();
                let FunctionArgExpr::Expr(e) = arg else {
                    return None;
                };
                match key.as_str() {
                    "data" => match e {
                        sqlparser::ast::Expr::Function(f)
                            if f.name.to_string().eq_ignore_ascii_case("table") =>
                        {
                            let sqlparser::ast::FunctionArguments::List(list) = &f.args else {
                                return None;
                            };
                            let [FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))] =
                                list.args.as_slice()
                            else {
                                return None;
                            };
                            data_rel = extract_ident_name(inner);
                        }
                        _ => data_rel = extract_ident_name(e),
                    },
                    "timecol" => match e {
                        sqlparser::ast::Expr::Function(f)
                            if f.name.to_string().eq_ignore_ascii_case("descriptor") =>
                        {
                            let sqlparser::ast::FunctionArguments::List(list) = &f.args else {
                                return None;
                            };
                            let [FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))] =
                                list.args.as_slice()
                            else {
                                return None;
                            };
                            time_col = extract_ident_name(inner);
                        }
                        _ => time_col = extract_ident_name(e),
                    },
                    "size" => size_ns = parse_interval_ns(e),
                    "slide" => slide_ns = parse_interval_ns(e),
                    "step" => step_ns = parse_interval_ns(e),
                    _ => return None,
                }
            }
            let rel = data_rel?;
            let ts = time_col?;
            let size = size_ns?;
            let kind = if lower == "tumble" {
                GenericDagWindowKindV1::Tumble { size_ns: size }
            } else if lower == "hop" {
                let slide = slide_ns?;
                let fanout = ((i128::from(size) - 1) / i128::from(slide)) + 1;
                if fanout > NATIVE_DAG_MAX_HOP_FANOUT {
                    return None;
                }
                GenericDagWindowKindV1::Hop {
                    slide_ns: slide,
                    size_ns: size,
                }
            } else {
                let step = step_ns?;
                if step <= 0 || size < step {
                    return None;
                }
                let fanout = ((i128::from(size) - 1) / i128::from(step)) + 1;
                if fanout > NATIVE_DAG_MAX_HOP_FANOUT {
                    return None;
                }
                GenericDagWindowKindV1::Cumulate {
                    step_ns: step,
                    size_ns: size,
                }
            };
            Some((rel, ts, kind))
        } else {
            let exprs: Vec<&sqlparser::ast::Expr> = args
                .iter()
                .map(|a| match a {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            if lower == "tumble" {
                let [r_e, t_e, s_e] = exprs.as_slice() else {
                    return None;
                };
                Some((
                    extract_ident_name(r_e)?,
                    extract_ident_name(t_e)?,
                    GenericDagWindowKindV1::Tumble {
                        size_ns: parse_interval_ns(s_e)?,
                    },
                ))
            } else if lower == "hop" {
                let [r_e, t_e, sl_e, sz_e] = exprs.as_slice() else {
                    return None;
                };
                let slide = parse_interval_ns(sl_e)?;
                let size = parse_interval_ns(sz_e)?;
                let fanout = ((i128::from(size) - 1) / i128::from(slide)) + 1;
                if fanout > NATIVE_DAG_MAX_HOP_FANOUT {
                    return None;
                }
                Some((
                    extract_ident_name(r_e)?,
                    extract_ident_name(t_e)?,
                    GenericDagWindowKindV1::Hop {
                        slide_ns: slide,
                        size_ns: size,
                    },
                ))
            } else {
                let [r_e, t_e, st_e, sz_e] = exprs.as_slice() else {
                    return None;
                };
                let step = parse_interval_ns(st_e)?;
                let size = parse_interval_ns(sz_e)?;
                if step <= 0 || size < step {
                    return None;
                }
                let fanout = ((i128::from(size) - 1) / i128::from(step)) + 1;
                if fanout > NATIVE_DAG_MAX_HOP_FANOUT {
                    return None;
                }
                Some((
                    extract_ident_name(r_e)?,
                    extract_ident_name(t_e)?,
                    GenericDagWindowKindV1::Cumulate {
                        step_ns: step,
                        size_ns: size,
                    },
                ))
            }
        }
    }

    fn rewrite_query_window_tvfs(
        query: &mut sqlparser::ast::Query,
        reg_catalogs: &BTreeMap<String, (&VelorixRelationCatalogV1, RelationSchema, SchemaRef)>,
        window_sources: &mut BTreeMap<String, WindowSourceSpec>,
        cte_defs: &mut Vec<(String, String)>,
        next_idx: &mut usize,
    ) -> Result<bool, ()> {
        if let Some(with) = &mut query.with {
            for cte in &mut with.cte_tables {
                if !rewrite_query_window_tvfs(
                    &mut cte.query,
                    reg_catalogs,
                    window_sources,
                    cte_defs,
                    next_idx,
                )? {
                    return Ok(false);
                }
                let cte_name = cte.alias.name.value.to_ascii_lowercase();
                if let Some(slot) = cte_defs.iter_mut().find(|(n, _)| n == &cte_name) {
                    slot.1 = cte.query.to_string();
                } else {
                    cte_defs.push((cte_name, cte.query.to_string()));
                }
            }
        }
        rewrite_set_expr_window_tvfs(
            &mut query.body,
            reg_catalogs,
            window_sources,
            cte_defs,
            next_idx,
        )
    }

    fn rewrite_set_expr_window_tvfs(
        body: &mut sqlparser::ast::SetExpr,
        reg_catalogs: &BTreeMap<String, (&VelorixRelationCatalogV1, RelationSchema, SchemaRef)>,
        window_sources: &mut BTreeMap<String, WindowSourceSpec>,
        cte_defs: &mut Vec<(String, String)>,
        next_idx: &mut usize,
    ) -> Result<bool, ()> {
        use sqlparser::ast::SetExpr;
        match body {
            SetExpr::Select(sel) => {
                for table in &mut sel.from {
                    if !rewrite_table_factor_window_tvfs(
                        &mut table.relation,
                        reg_catalogs,
                        window_sources,
                        cte_defs,
                        next_idx,
                    )? {
                        return Ok(false);
                    }
                    for j in &mut table.joins {
                        if !rewrite_table_factor_window_tvfs(
                            &mut j.relation,
                            reg_catalogs,
                            window_sources,
                            cte_defs,
                            next_idx,
                        )? {
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            }
            SetExpr::SetOperation { left, right, .. } => Ok(rewrite_set_expr_window_tvfs(
                left,
                reg_catalogs,
                window_sources,
                cte_defs,
                next_idx,
            )? && rewrite_set_expr_window_tvfs(
                right,
                reg_catalogs,
                window_sources,
                cte_defs,
                next_idx,
            )?),
            SetExpr::Query(q) => {
                rewrite_query_window_tvfs(q, reg_catalogs, window_sources, cte_defs, next_idx)
            }
            _ => Ok(true),
        }
    }

    fn rewrite_table_factor_window_tvfs(
        tf: &mut sqlparser::ast::TableFactor,
        reg_catalogs: &BTreeMap<String, (&VelorixRelationCatalogV1, RelationSchema, SchemaRef)>,
        window_sources: &mut BTreeMap<String, WindowSourceSpec>,
        cte_defs: &mut Vec<(String, String)>,
        next_idx: &mut usize,
    ) -> Result<bool, ()> {
        use sqlparser::ast::{Ident, ObjectName, ObjectNamePart, TableFactor, TableObject};
        match tf {
            TableFactor::Table {
                name,
                alias,
                args: Some(fn_args),
                ..
            } => {
                let fn_name = name.to_string();
                let fn_lower = fn_name.to_ascii_lowercase();
                if fn_lower == "tumble" || fn_lower == "hop" || fn_lower == "cumulate" {
                    let Some((rel_key, ts_col, kind)) =
                        try_parse_window_tvf(&fn_name, &fn_args.args)
                    else {
                        return Ok(false);
                    };
                    if let Some((cat, input_rel, _)) = reg_catalogs.get(&rel_key) {
                        let Some((time_ordinal, col_schema)) = input_rel
                            .columns
                            .iter()
                            .enumerate()
                            .find(|(_, c)| c.name.eq_ignore_ascii_case(&ts_col))
                        else {
                            return Ok(false);
                        };
                        if !matches!(
                            col_schema.data_type,
                            SqlDataType::Timestamp { timezone: None } | SqlDataType::Int64
                        ) {
                            return Ok(false);
                        }
                        if let Some(declared) = cat.relation_schema.event_time_column_id.as_deref()
                        {
                            let matches_declared = cat
                                .relation_schema
                                .columns
                                .iter()
                                .find(|c| c.column_id == declared)
                                .is_some_and(|c| c.name.eq_ignore_ascii_case(&ts_col));
                            if !matches_declared {
                                return Ok(false);
                            }
                        }
                        let synth = format!("__velorix_win_src_{}", *next_idx);
                        *next_idx += 1;
                        window_sources.insert(
                            synth.clone(),
                            WindowSourceSpec {
                                real_key: rel_key,
                                time_ordinal,
                                kind,
                                cte_plan: None,
                            },
                        );
                        *tf = TableFactor::Table {
                            name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(synth))]),
                            alias: alias.clone(),
                            args: None,
                            with_hints: Vec::new(),
                            version: None,
                            with_ordinality: false,
                            partitions: Vec::new(),
                            json_path: None,
                            sample: None,
                            index_hints: Vec::new(),
                        };
                    } else if cte_defs.iter().any(|(n, _)| n == &rel_key) {
                        let synth = format!("__velorix_win_src_{}", *next_idx);
                        *next_idx += 1;
                        window_sources.insert(
                            synth.clone(),
                            WindowSourceSpec {
                                real_key: format!("__cte__:{rel_key}:{ts_col}"),
                                time_ordinal: 0,
                                kind,
                                cte_plan: None,
                            },
                        );
                        *tf = TableFactor::Table {
                            name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(synth))]),
                            alias: alias.clone(),
                            args: None,
                            with_hints: Vec::new(),
                            version: None,
                            with_ordinality: false,
                            partitions: Vec::new(),
                            json_path: None,
                            sample: None,
                            index_hints: Vec::new(),
                        };
                    } else {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            TableFactor::Derived { subquery, .. } => rewrite_query_window_tvfs(
                subquery,
                reg_catalogs,
                window_sources,
                cte_defs,
                next_idx,
            ),
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                if !rewrite_table_factor_window_tvfs(
                    &mut table_with_joins.relation,
                    reg_catalogs,
                    window_sources,
                    cte_defs,
                    next_idx,
                )? {
                    return Ok(false);
                }
                for j in &mut table_with_joins.joins {
                    if !rewrite_table_factor_window_tvfs(
                        &mut j.relation,
                        reg_catalogs,
                        window_sources,
                        cte_defs,
                        next_idx,
                    )? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            _ => {
                let _ = TableObject::TableName(ObjectName(Vec::new()));
                Ok(true)
            }
        }
    }

    if sql.to_ascii_lowercase().contains("__velorix_") {
        return Ok(None);
    }

    let policy = StatelessExprPolicy {
        max_batch_rows: limits.max_expansion_rows.clamp(1, 4_096),
        max_output_bytes: limits.max_expansion_bytes.max(1),
    };
    let mut bound_project = None;
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false);
    let ctx = SessionContext::new_with_config(config);
    let mut reg_catalogs: BTreeMap<String, (&VelorixRelationCatalogV1, RelationSchema, SchemaRef)> =
        BTreeMap::new();
    let mut ambiguous_inputs = std::collections::BTreeSet::new();
    for cat in catalogs {
        let input_rel = catalog_input_relation_schema(cat).map_err(|e| {
            StandingProgramRuntimeError::ExternalRuntime {
                reason: e.to_string(),
            }
        })?;
        let arrow_schema = if let Some(projection_sql) = list_projection.as_deref() {
            // This shape has exactly one bound scan. Validate its projection on
            // the physical input before generic planning can discard a type
            // error as an unsupported shape. Reuse the result when lowering.
            let schema = list_scan_input_schema(cat, &input_rel)?;
            let compiled = CompiledStatelessProjection::compile_list_async(
                Arc::clone(&schema),
                projection_sql,
                policy,
            )
            .await
            .map_err(|e| StandingProgramRuntimeError::ExternalRuntime {
                reason: e.to_string(),
            })?;
            bound_project = Some(compiled);
            schema
        } else {
            scalar_input_schema(&input_rel, Some(cat))?
        };
        check_binary_schema(&arrow_schema).map_err(|e| {
            StandingProgramRuntimeError::ExternalRuntime {
                reason: e.to_string(),
            }
        })?;
        let table = Arc::new(EmptyTable::new(Arc::clone(&arrow_schema)));
        for reg_name in [
            cat.datafusion_registration.name.as_str(),
            cat.relation_schema.relation_name.as_str(),
            cat.relation_schema.relation_id.as_str(),
        ] {
            let lower = reg_name.to_ascii_lowercase();
            if reg_catalogs.contains_key(&lower) {
                ambiguous_inputs.insert(lower.clone());
            }
            let _ = ctx.register_table(&lower, Arc::clone(&table) as _);
        }
        reg_catalogs.insert(
            cat.datafusion_registration.name.to_ascii_lowercase(),
            (cat, input_rel.clone(), Arc::clone(&arrow_schema)),
        );
        reg_catalogs.insert(
            cat.relation_schema.relation_name.to_ascii_lowercase(),
            (cat, input_rel.clone(), Arc::clone(&arrow_schema)),
        );
        reg_catalogs.insert(
            cat.relation_schema.relation_id.to_ascii_lowercase(),
            (cat, input_rel, arrow_schema),
        );
    }

    let mut window_sources: BTreeMap<String, WindowSourceSpec> = BTreeMap::new();
    let mut planning_sql = sql.to_string();
    let has_window_tvf_kw = {
        let lower = sql.to_ascii_lowercase();
        lower.contains("tumble(")
            || lower.contains("tumble (")
            || lower.contains("hop(")
            || lower.contains("hop (")
            || lower.contains("cumulate(")
            || lower.contains("cumulate (")
    };
    if has_window_tvf_kw {
        use sqlparser::ast::Statement;
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;
        let Ok(mut stmts) = Parser::parse_sql(&GenericDialect {}, sql) else {
            return Ok(None);
        };
        if stmts.len() != 1 {
            return Ok(None);
        }
        let Statement::Query(ref mut query) = stmts[0] else {
            return Ok(None);
        };
        if contains_reserved_ident(query) {
            return Ok(None);
        }
        let mut next_idx = 0usize;
        let mut cte_defs: Vec<(String, String)> = Vec::new();
        if !rewrite_query_window_tvfs(
            query,
            &reg_catalogs,
            &mut window_sources,
            &mut cte_defs,
            &mut next_idx,
        )
        .unwrap_or(false)
        {
            return Ok(None);
        }
        if !window_sources.is_empty() {
            let synth_keys: Vec<String> = window_sources.keys().cloned().collect();
            for synth in synth_keys {
                let real_key = window_sources[&synth].real_key.clone();
                let (base_schema, resolved_time_ord, cte_plan) =
                    if let Some(rest) = real_key.strip_prefix("__cte__:") {
                        let Some((cte_name, ts_col)) = rest.split_once(':') else {
                            return Ok(None);
                        };
                        let Some(pos) = cte_defs.iter().position(|(n, _)| n == cte_name) else {
                            return Ok(None);
                        };
                        let cte_sql = &cte_defs[pos].1;
                        let full_cte_sql = if pos == 0 {
                            cte_sql.clone()
                        } else {
                            let parts: Vec<String> = cte_defs[..pos]
                                .iter()
                                .map(|(n, q)| format!("\"{n}\" AS ({q})"))
                                .collect();
                            format!("WITH {} {cte_sql}", parts.join(", "))
                        };
                        let Ok(plan) = checked_logical_plan(&ctx, &full_cte_sql).await else {
                            return Ok(None);
                        };
                        let arrow_s = Arc::new(plan.schema().as_arrow().clone());
                        let Some((t_ord, field)) = arrow_s
                            .fields()
                            .iter()
                            .enumerate()
                            .find(|(_, f)| f.name().eq_ignore_ascii_case(ts_col))
                        else {
                            return Ok(None);
                        };
                        if !matches!(
                            field.data_type(),
                            arrow::datatypes::DataType::Timestamp(
                                arrow::datatypes::TimeUnit::Nanosecond,
                                None
                            ) | arrow::datatypes::DataType::Int64
                        ) {
                            return Ok(None);
                        }
                        (arrow_s, t_ord, Some(Box::new(plan)))
                    } else {
                        let Some((_, _, base_schema)) = reg_catalogs.get(&real_key) else {
                            return Ok(None);
                        };
                        let ord = window_sources[&synth].time_ordinal;
                        (Arc::clone(base_schema), ord, None)
                    };
                if let Some(spec) = window_sources.get_mut(&synth) {
                    spec.time_ordinal = resolved_time_ord;
                    spec.cte_plan = cte_plan;
                }
                let wt = base_schema.field(resolved_time_ord).data_type().clone();
                let mut fields: Vec<arrow::datatypes::Field> = base_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .map(|(i, f)| {
                        let name_lower = f.name().to_ascii_lowercase();
                        if name_lower == "window_start" || name_lower == "window_end" {
                            f.as_ref()
                                .clone()
                                .with_name(format!("__velorix_shadowed_col_{i}"))
                        } else {
                            f.as_ref().clone()
                        }
                    })
                    .collect();
                fields.push(arrow::datatypes::Field::new(
                    "window_start",
                    wt.clone(),
                    false,
                ));
                fields.push(arrow::datatypes::Field::new("window_end", wt, false));
                let win_schema = Arc::new(arrow::datatypes::Schema::new(fields));
                let _ = ctx.register_table(&synth, Arc::new(EmptyTable::new(win_schema)) as _);
            }
            planning_sql = query.to_string();
        }
    }

    let df_plan = match checked_logical_plan(&ctx, &planning_sql).await {
        Ok(plan) => plan,
        Err(error) if list_projection.is_some() => {
            return Err(StandingProgramRuntimeError::ExternalRuntime {
                reason: error.to_string(),
            });
        }
        Err(_) => return Ok(None),
    };

    // Supplying an unrelated catalog must not route a rejected source-free
    // expression through generic constant folding. Check the resolved plan
    // before either lowering or the optimizer retry, not SQL text or aliases.
    let mut bound_scan = false;
    let mut has_in_subquery = false;
    let mut has_outer_ref = false;
    let mut invalid_in_input = false;
    // Window TVFs replace a referenced CTE with a synthetic scan. Follow
    // those edges too, without counting scans in unrelated, unused CTEs.
    let mut pending = vec![&df_plan];
    let mut visited_windows = std::collections::BTreeSet::new();
    while let Some(plan) = pending.pop() {
        let traversal = plan.apply_with_subqueries(|node| {
            for expr in node.expressions() {
                expr.apply(|e| {
                    match e {
                        Expr::InSubquery(in_sq) => {
                            has_in_subquery = true;
                            has_outer_ref |= !in_sq.subquery.outer_ref_columns.is_empty();
                            invalid_in_input |= !matches!(
                                node,
                                LogicalPlan::Projection(_) | LogicalPlan::Filter(_)
                            );
                        }
                        Expr::OuterReferenceColumn(..) => has_outer_ref = true,
                        // A plain join does not enforce scalar cardinality.
                        Expr::ScalarSubquery(_) | Expr::Exists(_) => invalid_in_input = true,
                        _ => {}
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            if let LogicalPlan::TableScan(scan) = node {
                let key = scan.table_name.table().to_ascii_lowercase();
                let window = window_sources.get(&key);
                let known = reg_catalogs.contains_key(&key) || window.is_some();
                bound_scan |= known;
                invalid_in_input |= !known || ambiguous_inputs.contains(&key);
                if let Some(cte) = window.and_then(|w| w.cte_plan.as_deref()) {
                    if visited_windows.insert(key) {
                        pending.push(cte);
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        });
        if traversal.is_err() {
            return Ok(None);
        }
    }
    if !bound_scan || (has_in_subquery && (has_outer_ref || invalid_in_input)) {
        return Ok(None);
    }

    fn sql_type_to_scalar(dt: &SqlDataType) -> Option<RuntimeScalarTypeV1> {
        Some(match dt {
            SqlDataType::Bool => RuntimeScalarTypeV1::Boolean,
            SqlDataType::Int8 => RuntimeScalarTypeV1::Int8,
            SqlDataType::Int16 => RuntimeScalarTypeV1::Int16,
            SqlDataType::Int32 => RuntimeScalarTypeV1::Int32,
            SqlDataType::Int64 => RuntimeScalarTypeV1::Int64,
            SqlDataType::UInt8 => RuntimeScalarTypeV1::UInt8,
            SqlDataType::UInt16 => RuntimeScalarTypeV1::UInt16,
            SqlDataType::UInt32 => RuntimeScalarTypeV1::UInt32,
            SqlDataType::UInt64 => RuntimeScalarTypeV1::UInt64,
            SqlDataType::Float32 => RuntimeScalarTypeV1::Float32,
            SqlDataType::Float64 => RuntimeScalarTypeV1::Float64,
            SqlDataType::Decimal { precision, scale } => RuntimeScalarTypeV1::Decimal128 {
                precision: *precision,
                scale: *scale as i8,
            },
            SqlDataType::Utf8 => RuntimeScalarTypeV1::Utf8,
            SqlDataType::Date => RuntimeScalarTypeV1::Date32,
            SqlDataType::Timestamp { .. } => RuntimeScalarTypeV1::TimestampNanosecond,
            _ => return None,
        })
    }

    fn col_ref_expr(
        node_id: &str,
        ordinal: usize,
        field: &GenericDagFieldV1,
    ) -> Option<GenericDagExprV1> {
        let rt = sql_type_to_scalar(&field.data_type)?;
        let col_name = format!("col_{ordinal}");
        Some(GenericDagExprV1 {
            program: TypedExprProgramV1 {
                encoding_version: 1,
                root: TypedExprNodeV1 {
                    result_type: rt,
                    nullable: field.nullable,
                    kind: TypedExprKindV1::Column {
                        column_id: col_name.clone(),
                    },
                },
            },
            bindings: vec![GenericDagExprBindingV1 {
                column_id: col_name,
                field: GenericDagFieldIdV1 {
                    node_id: node_id.to_string(),
                    ordinal: u32::try_from(ordinal).ok()?,
                },
            }],
        })
    }

    fn quote_sql_ident(name: &str) -> String {
        format!("\"{}\"", name.replace('"', "\"\""))
    }

    fn subquery_field_name(fields: &[GenericDagFieldV1], mut name: String) -> String {
        while fields.iter().any(|f| f.name.eq_ignore_ascii_case(&name)) {
            name.push('_');
        }
        name
    }

    fn subquery_expr_sql(expr: &Expr) -> Option<String> {
        use sqlparser::ast::{visit_expressions_mut, Expr as AstExpr, UnaryOperator};
        use std::ops::ControlFlow;

        let mut ast = expr_to_sql(expr).ok()?;
        // NOT has lower SQL precedence than IS NULL / IS TRUE. Preserve
        // the expression tree when the stateless backend parses this again.
        let _ = visit_expressions_mut(&mut ast, |e| {
            match e {
                AstExpr::Identifier(id) => id.quote_style = Some('"'),
                AstExpr::UnaryOp {
                    op: UnaryOperator::Not,
                    ..
                } => {
                    *e = AstExpr::Nested(Box::new(e.clone()));
                }
                _ => {}
            }
            ControlFlow::<()>::Continue(())
        });
        Some(ast.to_string())
    }

    fn rewrite_expr_to_node_cols(
        expr: &Expr,
        input_df_schema: &datafusion::common::DFSchema,
        node_fields: &[GenericDagFieldV1],
    ) -> Option<Expr> {
        use datafusion::common::tree_node::Transformed;
        let transformed = expr
            .clone()
            .transform(|e| match e {
                Expr::Column(col) => {
                    let Ok(idx) = input_df_schema.index_of_column(&col) else {
                        return Ok(Transformed::no(Expr::Column(col)));
                    };
                    let Some(field) = node_fields.get(idx) else {
                        return Err(datafusion::common::DataFusionError::Internal(
                            "column index out of bounds".into(),
                        ));
                    };
                    let field_name = &field.name;
                    Ok(Transformed::yes(Expr::Column(Column::new_unqualified(
                        field_name.clone(),
                    ))))
                }
                Expr::Alias(alias) => Ok(Transformed::yes(*alias.expr)),
                other => Ok(Transformed::no(other)),
            })
            .ok()?;
        Some(transformed.data)
    }

    fn physical_arrow_override(
        dt: &arrow::datatypes::DataType,
    ) -> Option<velorix_core::relation::ArrowPhysicalTypeV1> {
        use arrow::datatypes::DataType;
        use velorix_core::relation::ArrowPhysicalTypeV1;
        match dt {
            DataType::LargeUtf8 => Some(ArrowPhysicalTypeV1::LargeUtf8),
            DataType::Utf8View => Some(ArrowPhysicalTypeV1::Utf8View),
            _ => None,
        }
    }

    fn physical_arrow_override_from_catalog(
        pt: &velorix_core::relation::ArrowPhysicalTypeV1,
    ) -> Option<velorix_core::relation::ArrowPhysicalTypeV1> {
        use velorix_core::relation::ArrowPhysicalTypeV1;
        match pt {
            ArrowPhysicalTypeV1::LargeUtf8 => Some(ArrowPhysicalTypeV1::LargeUtf8),
            ArrowPhysicalTypeV1::Utf8View => Some(ArrowPhysicalTypeV1::Utf8View),
            _ => None,
        }
    }

    fn node_arrow_schema(fields: &[GenericDagFieldV1]) -> Option<SchemaRef> {
        use arrow::datatypes::DataType;
        use velorix_core::relation::ArrowPhysicalTypeV1;
        let has_list = fields
            .iter()
            .any(|f| matches!(f.data_type, SqlDataType::Array { .. }));
        let arrow_fields = fields
            .iter()
            .map(|f| {
                let dt = match (&f.data_type, f.physical_arrow_type.as_ref()) {
                    (SqlDataType::Struct { fields }, None) if has_list => {
                        super::native_dag_engine::inactive_struct_type(fields).ok()?
                    }
                    (SqlDataType::Struct { .. }, _)
                    | (_, Some(ArrowPhysicalTypeV1::Struct { .. })) => return None,
                    (_, Some(ArrowPhysicalTypeV1::LargeUtf8)) => DataType::LargeUtf8,
                    (_, Some(ArrowPhysicalTypeV1::Utf8View)) => DataType::Utf8View,
                    _ => sql_to_arrow_data_type(&f.data_type)?,
                };
                Some(arrow::datatypes::Field::new(f.name.clone(), dt, f.nullable))
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Arc::new(arrow::datatypes::Schema::new(arrow_fields)))
    }

    fn sql_to_arrow_data_type(dt: &SqlDataType) -> Option<arrow::datatypes::DataType> {
        use arrow::datatypes::{DataType, TimeUnit};
        Some(match dt {
            SqlDataType::Null => DataType::Null,
            SqlDataType::Array { .. } => super::output::arrow_data_type(dt).ok()?,
            SqlDataType::Bool => DataType::Boolean,
            SqlDataType::Int8 => DataType::Int8,
            SqlDataType::Int16 => DataType::Int16,
            SqlDataType::Int32 => DataType::Int32,
            SqlDataType::Int64 => DataType::Int64,
            SqlDataType::UInt8 => DataType::UInt8,
            SqlDataType::UInt16 => DataType::UInt16,
            SqlDataType::UInt32 => DataType::UInt32,
            SqlDataType::UInt64 => DataType::UInt64,
            SqlDataType::Float32 => DataType::Float32,
            SqlDataType::Float64 => DataType::Float64,
            SqlDataType::Decimal { precision, scale } => {
                DataType::Decimal128(*precision, *scale as i8)
            }
            SqlDataType::Utf8 => DataType::Utf8,
            SqlDataType::Binary { .. } => super::output::arrow_data_type(dt).ok()?,
            SqlDataType::Varbinary => DataType::Binary,
            SqlDataType::Date => DataType::Date32,
            SqlDataType::Time => DataType::Time64(TimeUnit::Nanosecond),
            SqlDataType::Timestamp { timezone } => {
                DataType::Timestamp(TimeUnit::Nanosecond, timezone.clone().map(Into::into))
            }
            _ => return None,
        })
    }

    struct LoweredSubqueries {
        node_id: String,
        fields: Vec<GenericDagFieldV1>,
        input_width: usize,
        expressions: Vec<Expr>,
    }

    struct Builder<'a> {
        has_in_subquery: bool,
        reg_catalogs:
            &'a BTreeMap<String, (&'a VelorixRelationCatalogV1, RelationSchema, SchemaRef)>,
        window_sources: &'a BTreeMap<String, WindowSourceSpec>,
        nodes: Vec<GenericDagNodeV1>,
        next_id: usize,
        policy: StatelessExprPolicy,
        input_relations: Vec<RelationSchema>,
        seen_inputs: std::collections::BTreeSet<String>,
        watermark_sources: std::collections::BTreeSet<String>,
        windowed_nodes: std::collections::BTreeSet<String>,
        ungated_window_nodes: BTreeMap<String, Vec<String>>,
        correction_horizon_ns: Option<i64>,
        emitted_watermark_gate: bool,
    }

    type LowerPlanFuture<'b> = std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        Option<(String, Vec<GenericDagFieldV1>)>,
                        StandingProgramRuntimeError,
                    >,
                > + Send
                + 'b,
        >,
    >;

    impl<'a> Builder<'a> {
        fn new(
            reg_catalogs: &'a BTreeMap<
                String,
                (&'a VelorixRelationCatalogV1, RelationSchema, SchemaRef),
            >,
            window_sources: &'a BTreeMap<String, WindowSourceSpec>,
            policy: StatelessExprPolicy,
            has_in_subquery: bool,
            correction_horizon_ns: Option<i64>,
        ) -> Self {
            Self {
                has_in_subquery,
                reg_catalogs,
                window_sources,
                nodes: Vec::new(),
                next_id: 0,
                policy,
                input_relations: Vec::new(),
                seen_inputs: std::collections::BTreeSet::new(),
                watermark_sources: std::collections::BTreeSet::new(),
                windowed_nodes: std::collections::BTreeSet::new(),
                ungated_window_nodes: BTreeMap::new(),
                correction_horizon_ns,
                emitted_watermark_gate: false,
            }
        }

        fn find_window_end_ordinal(fields: &[GenericDagFieldV1]) -> Option<usize> {
            fields.iter().enumerate().find_map(|(idx, f)| {
                (f.name.eq_ignore_ascii_case("window_end")
                    && matches!(
                        f.data_type,
                        SqlDataType::Timestamp { timezone: None } | SqlDataType::Int64
                    ))
                .then_some(idx)
            })
        }

        fn df_schema_has_window_end(schema: &datafusion::common::DFSchema) -> bool {
            schema.fields().iter().any(|f| {
                f.name().eq_ignore_ascii_case("window_end")
                    && matches!(
                        f.data_type(),
                        arrow::datatypes::DataType::Timestamp(
                            arrow::datatypes::TimeUnit::Nanosecond,
                            None
                        ) | arrow::datatypes::DataType::Int64
                    )
            })
        }

        fn maybe_gate_before_drop(
            &mut self,
            in_id: String,
            in_fields: Vec<GenericDagFieldV1>,
            output_keeps_window_end: bool,
        ) -> (String, Vec<GenericDagFieldV1>) {
            if output_keeps_window_end {
                return (in_id, in_fields);
            }
            let Some(sources) = self.ungated_window_nodes.get(&in_id).cloned() else {
                return (in_id, in_fields);
            };
            let Some(window_end_ordinal) = Self::find_window_end_ordinal(&in_fields) else {
                return (in_id, in_fields);
            };
            let gate_id = self.fresh_id("wm_gate");
            let gate_fields = self.make_unique_fields_with_physical(
                &gate_id,
                in_fields
                    .iter()
                    .map(|f| {
                        (
                            f.name.clone(),
                            f.data_type.clone(),
                            f.nullable,
                            f.physical_arrow_type.clone(),
                        )
                    })
                    .collect(),
            );
            self.nodes.push(GenericDagNodeV1 {
                node_id: gate_id.clone(),
                fields: gate_fields.clone(),
                kind: GenericDagNodeKindV1::WatermarkGate {
                    input: in_id,
                    window_end_ordinal,
                    watermark_sources: sources,
                    lateness_allowance_ns: 0,
                    correction_horizon_ns: self.correction_horizon_ns,
                },
            });
            self.emitted_watermark_gate = true;
            (gate_id, gate_fields)
        }

        fn propagate_ungated(
            &mut self,
            from_id: &str,
            to_id: &str,
            to_fields: &[GenericDagFieldV1],
        ) {
            if let Some(sources) = self.ungated_window_nodes.get(from_id).cloned() {
                if Self::find_window_end_ordinal(to_fields).is_some() {
                    self.ungated_window_nodes.insert(to_id.to_string(), sources);
                }
            }
        }

        fn fresh_id(&mut self, prefix: &str) -> String {
            let id = format!("df_{prefix}_{}", self.next_id);
            self.next_id += 1;
            id
        }

        fn make_unique_fields(
            &self,
            node_id: &str,
            specs: Vec<(String, SqlDataType, bool)>,
        ) -> Vec<GenericDagFieldV1> {
            self.make_unique_fields_with_physical(
                node_id,
                specs
                    .into_iter()
                    .map(|(name, dt, nullable)| (name, dt, nullable, None))
                    .collect(),
            )
        }

        fn make_unique_fields_with_physical(
            &self,
            node_id: &str,
            specs: Vec<(
                String,
                SqlDataType,
                bool,
                Option<velorix_core::relation::ArrowPhysicalTypeV1>,
            )>,
        ) -> Vec<GenericDagFieldV1> {
            let mut seen = std::collections::BTreeSet::new();
            specs
                .into_iter()
                .enumerate()
                .map(
                    |(ord, (base_name, data_type, nullable, physical_arrow_type))| {
                        let mut name = base_name;
                        if !seen.insert(name.to_ascii_lowercase()) {
                            name = format!("{name}_{ord}");
                            while !seen.insert(name.to_ascii_lowercase()) {
                                name.push('_');
                            }
                        }
                        GenericDagFieldV1 {
                            id: GenericDagFieldIdV1 {
                                node_id: node_id.to_string(),
                                ordinal: ord as u32,
                            },
                            name,
                            data_type,
                            nullable,
                            physical_arrow_type,
                        }
                    },
                )
                .collect()
        }

        async fn emit_df_filter(
            &mut self,
            input_id: String,
            input_fields: Vec<GenericDagFieldV1>,
            predicate_sql: String,
        ) -> Result<Option<(String, Vec<GenericDagFieldV1>)>, StandingProgramRuntimeError> {
            let Some(schema) = node_arrow_schema(&input_fields) else {
                return Ok(None);
            };
            CompiledStatelessFilter::compile_async(schema, &predicate_sql, self.policy)
                .await
                .map_err(|e| StandingProgramRuntimeError::ExternalRuntime {
                    reason: e.to_string(),
                })?;
            let node_id = self.fresh_id("filter");
            let fields = self.make_unique_fields_with_physical(
                &node_id,
                input_fields
                    .into_iter()
                    .map(|f| (f.name, f.data_type, f.nullable, f.physical_arrow_type))
                    .collect(),
            );
            self.nodes.push(GenericDagNodeV1 {
                node_id: node_id.clone(),
                fields: fields.clone(),
                kind: GenericDagNodeKindV1::DataFusionFilter {
                    input: input_id,
                    backend_id: DATAFUSION_SCALAR_BACKEND_ID.to_string(),
                    predicate_sql,
                },
            });
            Ok(Some((node_id, fields)))
        }

        async fn emit_df_project(
            &mut self,
            input_id: String,
            input_fields: &[GenericDagFieldV1],
            projection_sql: String,
        ) -> Result<Option<(String, Vec<GenericDagFieldV1>)>, StandingProgramRuntimeError> {
            let Some(schema) = node_arrow_schema(input_fields) else {
                return Ok(None);
            };
            let compiled =
                CompiledStatelessProjection::compile_async(schema, &projection_sql, self.policy)
                    .await
                    .map_err(|e| StandingProgramRuntimeError::ExternalRuntime {
                        reason: e.to_string(),
                    })?;
            Ok(self.emit_compiled_df_project(input_id, projection_sql, &compiled))
        }

        fn emit_compiled_df_project(
            &mut self,
            input_id: String,
            projection_sql: String,
            compiled: &CompiledStatelessProjection,
        ) -> Option<(String, Vec<GenericDagFieldV1>)> {
            let node_id = self.fresh_id("project");
            let mut specs = Vec::with_capacity(compiled.output_schema().fields().len());
            for f in compiled.output_schema().fields() {
                let sql_dt = match f.data_type() {
                    arrow::datatypes::DataType::Null if compiled.expands_rows() => {
                        SqlDataType::Null
                    }
                    ty => arrow_data_type_to_sql(ty)?,
                };
                specs.push((
                    f.name().clone(),
                    sql_dt,
                    f.is_nullable(),
                    physical_arrow_override(f.data_type()),
                ));
            }
            let fields = self.make_unique_fields_with_physical(&node_id, specs);
            self.nodes.push(GenericDagNodeV1 {
                node_id: node_id.clone(),
                fields: fields.clone(),
                kind: GenericDagNodeKindV1::DataFusionProject {
                    input: input_id,
                    backend_id: DATAFUSION_SCALAR_BACKEND_ID.to_string(),
                    projection_sql,
                },
            });
            Some((node_id, fields))
        }

        async fn lower_in_mark(
            &mut self,
            left: (String, Vec<GenericDagFieldV1>),
            right: (String, Vec<GenericDagFieldV1>),
            probe: &Expr,
            input_plan: &LogicalPlan,
            rhs_type: &arrow::datatypes::DataType,
            sq_idx: usize,
        ) -> Result<Option<(String, Vec<GenericDagFieldV1>)>, StandingProgramRuntimeError> {
            use datafusion::logical_expr::ExprSchemable;

            let (mut left_id, mut fields) = left;
            let (right_id, right_fields) = right;
            let [key] = right_fields.as_slice() else {
                return Ok(None);
            };
            let schema = input_plan.schema().as_ref();
            // Do not let the optimizer coerce unlike keys. Also verify the
            // actual lowered layout: e.g. UTF-8 has several Arrow encodings.
            if probe.get_type(schema).as_ref().ok() != Some(rhs_type)
                || !node_arrow_schema(&right_fields)
                    .is_some_and(|s| s.field(0).data_type() == rhs_type)
            {
                return Ok(None);
            }
            let ordinal = if let Expr::Column(col) = probe {
                let Ok(idx) = schema.index_of_column(col) else {
                    return Ok(None);
                };
                idx
            } else {
                // Compute a non-column probe once per left delta. Bind only
                // against the original input, never a preceding helper field.
                let Some(rw) = rewrite_expr_to_node_cols(probe, schema, &fields) else {
                    return Ok(None);
                };
                let Some(sql) = subquery_expr_sql(&rw) else {
                    return Ok(None);
                };
                let idx = fields.len();
                let name = subquery_field_name(&fields, format!("__sq_key_{sq_idx}"));
                let mut items: Vec<_> = fields.iter().map(|f| quote_sql_ident(&f.name)).collect();
                items.push(format!("{sql} AS {}", quote_sql_ident(&name)));
                let Some((id, projected)) = self
                    .emit_df_project(left_id, &fields, items.join(", "))
                    .await?
                else {
                    return Ok(None);
                };
                if projected.len() != idx + 1 {
                    return Ok(None);
                }
                left_id = id;
                fields = projected;
                idx
            };
            if !fields
                .get(ordinal)
                .is_some_and(|f| supports_left_in_mark_keys(f, key))
            {
                return Ok(None);
            }
            let join_id = self.fresh_id("join");
            let mark = subquery_field_name(&fields, format!("__sq_mark_{sq_idx}"));
            for (i, field) in fields.iter_mut().enumerate() {
                field.id = GenericDagFieldIdV1 {
                    node_id: join_id.clone(),
                    ordinal: i as u32,
                };
            }
            fields.push(GenericDagFieldV1 {
                id: GenericDagFieldIdV1 {
                    node_id: join_id.clone(),
                    ordinal: fields.len() as u32,
                },
                name: mark,
                data_type: SqlDataType::Bool,
                nullable: true,
                physical_arrow_type: None,
            });
            self.nodes.push(GenericDagNodeV1 {
                node_id: join_id.clone(),
                fields: fields.clone(),
                kind: GenericDagNodeKindV1::Join {
                    left: left_id,
                    right: right_id,
                    join_kind: GenericDagJoinKindV1::LeftInMark,
                    left_keys: vec![ordinal],
                    right_keys: vec![0],
                    filter_sql: None,
                    filter_backend_id: None,
                },
            });
            Ok(Some((join_id, fields)))
        }

        async fn lower_uncorrelated_scalar_subqueries(
            &mut self,
            exprs: &[Expr],
            input_plan: &LogicalPlan,
        ) -> Result<Option<LoweredSubqueries>, StandingProgramRuntimeError> {
            let mut subqueries = Vec::new();
            let mut unsupported = false;
            for expr in exprs {
                let traversal = expr.apply(|e| match e {
                    _ if guards_computed_in_probe(e) => {
                        unsupported = true;
                        Ok(TreeNodeRecursion::Stop)
                    }
                    Expr::ScalarSubquery(sq) if sq.outer_ref_columns.is_empty() => {
                        subqueries.push((sq.clone(), None));
                        Ok(TreeNodeRecursion::Continue)
                    }
                    Expr::InSubquery(in_sq)
                        if in_sq.subquery.outer_ref_columns.is_empty()
                            && !expr_contains_subquery(&in_sq.expr) =>
                    {
                        subqueries.push((in_sq.subquery.clone(), Some(in_sq.expr.clone())));
                        Ok(TreeNodeRecursion::Continue)
                    }
                    Expr::Column(col) if input_plan.schema().index_of_column(col).is_err() => {
                        unsupported = true;
                        Ok(TreeNodeRecursion::Stop)
                    }
                    Expr::ScalarSubquery(_)
                    | Expr::Exists(_)
                    | Expr::InSubquery(_)
                    | Expr::OuterReferenceColumn(..) => {
                        unsupported = true;
                        Ok(TreeNodeRecursion::Stop)
                    }
                    _ => Ok(TreeNodeRecursion::Continue),
                });
                if traversal.is_err() || unsupported {
                    return Ok(None);
                }
            }
            if subqueries.is_empty() {
                return Ok(None);
            }
            let Some((mut cur_id, mut cur_fields)) = self.lower(input_plan).await? else {
                return Ok(None);
            };
            // An outer SELECT without FROM has no logical columns, but its
            // physical one-row seed must survive WHERE and carry the weight.
            let input_width = cur_fields.len();
            if input_width < input_plan.schema().fields().len() {
                return Ok(None);
            }
            let mut sq_col_names = Vec::with_capacity(subqueries.len());
            for (sq_idx, (sq, probe)) in subqueries.iter().enumerate() {
                if sq.subquery.schema().fields().len() != 1 {
                    return Ok(None);
                }
                let Some((sq_id, sq_fields)) = self.lower(sq.subquery.as_ref()).await? else {
                    return Ok(None);
                };
                if let Some(probe) = probe {
                    let Some((id, fields)) = self
                        .lower_in_mark(
                            (cur_id, cur_fields),
                            (sq_id, sq_fields),
                            probe,
                            input_plan,
                            sq.subquery.schema().field(0).data_type(),
                            sq_idx,
                        )
                        .await?
                    else {
                        return Ok(None);
                    };
                    let Some(mark) = fields.last() else {
                        return Ok(None);
                    };
                    sq_col_names.push(mark.name.clone());
                    cur_id = id;
                    cur_fields = fields;
                    continue;
                }
                if sq_fields.len() != 1 {
                    return Ok(None);
                }
                let lk_ord = cur_fields.len();
                let mut l_items: Vec<String> = cur_fields
                    .iter()
                    .map(|f| quote_sql_ident(&f.name))
                    .collect();
                let lk = subquery_field_name(&cur_fields, format!("__sq_lk_{sq_idx}"));
                l_items.push(format!("CAST(1 AS BIGINT) AS {}", quote_sql_ident(&lk)));
                let Some((lk_id, lk_fields)) = self
                    .emit_df_project(cur_id, &cur_fields, l_items.join(", "))
                    .await?
                else {
                    return Ok(None);
                };
                let val = subquery_field_name(&lk_fields, format!("__sq_val_{sq_idx}"));
                let rk = subquery_field_name(&lk_fields, format!("__sq_rk_{sq_idx}"));
                let r_items = format!(
                    "{} AS {}, CAST(1 AS BIGINT) AS {}",
                    quote_sql_ident(&sq_fields[0].name),
                    quote_sql_ident(&val),
                    quote_sql_ident(&rk),
                );
                let Some((rk_id, rk_fields)) =
                    self.emit_df_project(sq_id, &sq_fields, r_items).await?
                else {
                    return Ok(None);
                };
                let join_id = self.fresh_id("join");
                let specs = lk_fields
                    .iter()
                    .chain(&rk_fields)
                    .enumerate()
                    .map(|(i, f)| {
                        (
                            f.name.clone(),
                            f.data_type.clone(),
                            i >= lk_fields.len() || f.nullable,
                            f.physical_arrow_type.clone(),
                        )
                    })
                    .collect();
                let j_fields = self.make_unique_fields_with_physical(&join_id, specs);
                let sq_val_name = j_fields[lk_fields.len()].name.clone();
                self.nodes.push(GenericDagNodeV1 {
                    node_id: join_id.clone(),
                    fields: j_fields.clone(),
                    kind: GenericDagNodeKindV1::Join {
                        left: lk_id,
                        right: rk_id,
                        join_kind: GenericDagJoinKindV1::Left,
                        left_keys: vec![lk_ord],
                        right_keys: vec![1],
                        filter_sql: None,
                        filter_backend_id: None,
                    },
                });
                sq_col_names.push(sq_val_name);
                cur_id = join_id;
                cur_fields = j_fields;
            }
            let mut names = sq_col_names.into_iter();
            let mut rewritten_exprs = Vec::with_capacity(exprs.len());
            use datafusion::common::tree_node::Transformed;
            for expr in exprs {
                let Ok(rw) = expr.clone().transform(|e| match e {
                    Expr::ScalarSubquery(_) | Expr::InSubquery(_) => {
                        let name = names.next().ok_or_else(|| {
                            datafusion::common::DataFusionError::Internal(
                                "missing lowered subquery field".into(),
                            )
                        })?;
                        let col = Expr::Column(Column::new_unqualified(name));
                        let negated = matches!(e, Expr::InSubquery(in_sq) if in_sq.negated);
                        Ok(Transformed::yes(if negated {
                            Expr::Not(Box::new(col))
                        } else {
                            col
                        }))
                    }
                    Expr::Column(col) => {
                        let idx = input_plan.schema().index_of_column(&col)?;
                        let Some(field) = cur_fields.get(idx) else {
                            return Err(datafusion::common::DataFusionError::Internal(
                                "column index out of bounds".into(),
                            ));
                        };
                        Ok(Transformed::yes(Expr::Column(Column::new_unqualified(
                            field.name.clone(),
                        ))))
                    }
                    Expr::Alias(alias) => Ok(Transformed::yes(*alias.expr)),
                    other => Ok(Transformed::no(other)),
                }) else {
                    return Ok(None);
                };
                rewritten_exprs.push(rw.data);
            }
            if names.next().is_some() {
                return Ok(None);
            }
            Ok(Some(LoweredSubqueries {
                node_id: cur_id,
                fields: cur_fields,
                input_width,
                expressions: rewritten_exprs,
            }))
        }

        #[inline(never)]
        fn lower<'b>(&'b mut self, plan: &'b LogicalPlan) -> LowerPlanFuture<'b> {
            match plan {
                LogicalPlan::SubqueryAlias(alias) => self.lower(&alias.input),
                LogicalPlan::TableScan(scan) => self.lower_table_scan(scan),
                LogicalPlan::Filter(filter) => self.lower_filter(filter),
                LogicalPlan::Projection(proj) => self.lower_projection(proj),
                LogicalPlan::Join(join) => self.lower_join(join),
                LogicalPlan::Aggregate(agg) => self.lower_aggregate(agg),
                LogicalPlan::Distinct(Distinct::All(input)) => self.lower_distinct_all(input),
                LogicalPlan::Union(union) => self.lower_union(union),
                LogicalPlan::Window(window) => self.lower_window(window),
                LogicalPlan::EmptyRelation(empty) => self.lower_empty_relation(empty),
                LogicalPlan::Values(values) => self.lower_values(values),
                LogicalPlan::Distinct(Distinct::On(on)) => self.lower_distinct_on(on),
                LogicalPlan::Limit(limit) => self.lower_limit(limit),
                _ => Box::pin(async { Ok(None) }),
            }
        }

        #[inline(never)]
        fn lower_table_scan<'b>(
            &'b mut self,
            scan: &'b datafusion::logical_expr::TableScan,
        ) -> LowerPlanFuture<'b> {
            Box::pin(async move {
                let key = scan.table_name.table().to_ascii_lowercase();
                let win_spec = self.window_sources.get(&key).cloned();
                let mut assign_sources: Vec<String> = Vec::new();
                let (mut cur_id, mut cur_fields) = if let Some(ref ws) = win_spec {
                    if let Some(ref cte_plan) = ws.cte_plan {
                        let before_scans: std::collections::BTreeSet<String> =
                            self.seen_inputs.clone();
                        let Some((cte_id, cte_fields)) = self.lower(cte_plan).await? else {
                            return Ok(None);
                        };
                        let added: Vec<String> = self
                            .seen_inputs
                            .difference(&before_scans)
                            .cloned()
                            .collect();
                        for rel_id in &added {
                            self.watermark_sources.insert(rel_id.clone());
                        }
                        assign_sources = if !added.is_empty() {
                            added
                        } else {
                            self.watermark_sources.iter().cloned().collect()
                        };
                        (cte_id, cte_fields)
                    } else {
                        let Some((cat, input_rel, _)) = self.reg_catalogs.get(ws.real_key.as_str())
                        else {
                            return Ok(None);
                        };
                        if self
                            .seen_inputs
                            .insert(cat.relation_schema.relation_id.clone())
                        {
                            self.input_relations.push(input_rel.clone());
                        }
                        self.watermark_sources
                            .insert(cat.relation_schema.relation_id.clone());
                        assign_sources = vec![cat.relation_schema.relation_id.clone()];
                        let scan_id = self.fresh_id("scan");
                        let visible_cols: Vec<_> = cat
                            .relation_schema
                            .columns
                            .iter()
                            .filter(|c| c.column_id != cat.relation_schema.weight_column_id)
                            .collect();
                        let source_column_ids: Vec<String> =
                            visible_cols.iter().map(|c| c.column_id.clone()).collect();
                        let specs = input_rel
                            .columns
                            .iter()
                            .zip(&visible_cols)
                            .map(|(c, vc)| {
                                (
                                    c.name.clone(),
                                    c.data_type.clone(),
                                    c.nullable,
                                    physical_arrow_override_from_catalog(&vc.physical_arrow_type),
                                )
                            })
                            .collect();
                        let fields = self.make_unique_fields_with_physical(&scan_id, specs);
                        self.nodes.push(GenericDagNodeV1 {
                            node_id: scan_id.clone(),
                            fields: fields.clone(),
                            kind: GenericDagNodeKindV1::Scan {
                                relation: LogicalPlanRelationRef {
                                    relation_id: cat.relation_schema.relation_id.clone(),
                                    relation_name: cat.relation_schema.relation_name.clone(),
                                    relation_version: cat.relation_schema.relation_version.clone(),
                                    schema_fingerprint: cat.schema_fingerprint.to_string(),
                                },
                                source_column_ids,
                            },
                        });
                        (scan_id, fields)
                    }
                } else {
                    let Some((cat, input_rel, _)) = self.reg_catalogs.get(key.as_str()) else {
                        return Ok(None);
                    };
                    if self
                        .seen_inputs
                        .insert(cat.relation_schema.relation_id.clone())
                    {
                        self.input_relations.push(input_rel.clone());
                    }
                    let scan_id = self.fresh_id("scan");
                    let visible_cols: Vec<_> = cat
                        .relation_schema
                        .columns
                        .iter()
                        .filter(|c| c.column_id != cat.relation_schema.weight_column_id)
                        .collect();
                    let source_column_ids: Vec<String> =
                        visible_cols.iter().map(|c| c.column_id.clone()).collect();
                    let specs = input_rel
                        .columns
                        .iter()
                        .zip(&visible_cols)
                        .map(|(c, vc)| {
                            (
                                c.name.clone(),
                                c.data_type.clone(),
                                c.nullable,
                                physical_arrow_override_from_catalog(&vc.physical_arrow_type),
                            )
                        })
                        .collect();
                    let fields = self.make_unique_fields_with_physical(&scan_id, specs);
                    self.nodes.push(GenericDagNodeV1 {
                        node_id: scan_id.clone(),
                        fields: fields.clone(),
                        kind: GenericDagNodeKindV1::Scan {
                            relation: LogicalPlanRelationRef {
                                relation_id: cat.relation_schema.relation_id.clone(),
                                relation_name: cat.relation_schema.relation_name.clone(),
                                relation_version: cat.relation_schema.relation_version.clone(),
                                schema_fingerprint: cat.schema_fingerprint.to_string(),
                            },
                            source_column_ids,
                        },
                    });
                    (scan_id, fields)
                };
                if let Some(ws) = win_spec {
                    let assign_id = self.fresh_id("win_assign");
                    let wt = cur_fields[ws.time_ordinal].data_type.clone();
                    let mut w_specs: Vec<(String, SqlDataType, bool)> = cur_fields
                        .iter()
                        .enumerate()
                        .map(|(i, f)| {
                            let name_lower = f.name.to_ascii_lowercase();
                            let name = if name_lower == "window_start" || name_lower == "window_end"
                            {
                                format!("__velorix_shadowed_col_{i}")
                            } else {
                                f.name.clone()
                            };
                            (name, f.data_type.clone(), f.nullable)
                        })
                        .collect();
                    w_specs.push(("window_start".to_string(), wt.clone(), false));
                    w_specs.push(("window_end".to_string(), wt, false));
                    let w_fields = self.make_unique_fields(&assign_id, w_specs);
                    self.nodes.push(GenericDagNodeV1 {
                        node_id: assign_id.clone(),
                        fields: w_fields.clone(),
                        kind: GenericDagNodeKindV1::EventTimeWindowAssign {
                            input: cur_id,
                            time_ordinal: ws.time_ordinal,
                            window_kind: ws.kind,
                            lateness_allowance_ns: 0,
                        },
                    });
                    self.windowed_nodes.insert(assign_id.clone());
                    if !assign_sources.is_empty() {
                        assign_sources.sort();
                        assign_sources.dedup();
                        self.ungated_window_nodes
                            .insert(assign_id.clone(), assign_sources);
                    }
                    cur_id = assign_id;
                    cur_fields = w_fields;
                }
                if !scan.filters.is_empty() {
                    let Ok(scan_df_schema) =
                        datafusion::common::DFSchema::try_from(scan.source.schema())
                    else {
                        return Ok(None);
                    };
                    let mut parts = Vec::new();
                    for f in &scan.filters {
                        let Some(rewritten) =
                            rewrite_expr_to_node_cols(f, &scan_df_schema, &cur_fields)
                        else {
                            return Ok(None);
                        };
                        let Ok(ast) = expr_to_sql(&rewritten) else {
                            return Ok(None);
                        };
                        parts.push(format!("({ast})"));
                    }
                    let prev_id = cur_id.clone();
                    let Some((fid, ff)) = self
                        .emit_df_filter(cur_id, cur_fields, parts.join(" AND "))
                        .await?
                    else {
                        return Ok(None);
                    };
                    self.propagate_ungated(&prev_id, &fid, &ff);
                    cur_id = fid;
                    cur_fields = ff;
                }
                if let Some(proj) = &scan.projection {
                    if proj.len() != cur_fields.len()
                        || proj.iter().enumerate().any(|(i, &p)| i != p)
                    {
                        let keeps_window_end = proj.iter().any(|&idx| {
                            cur_fields.get(idx).is_some_and(|f| {
                                f.name.eq_ignore_ascii_case("window_end")
                                    && matches!(
                                        f.data_type,
                                        SqlDataType::Timestamp { timezone: None }
                                            | SqlDataType::Int64
                                    )
                            })
                        });
                        let (gated_id, gated_fields) =
                            self.maybe_gate_before_drop(cur_id, cur_fields, keeps_window_end);
                        cur_id = gated_id;
                        cur_fields = gated_fields;
                        let sql_items: Vec<String> = proj
                            .iter()
                            .map(|&idx| quote_sql_ident(&cur_fields[idx].name))
                            .collect();
                        let prev_id = cur_id.clone();
                        let Some((pid, pf)) = self
                            .emit_df_project(cur_id, &cur_fields, sql_items.join(", "))
                            .await?
                        else {
                            return Ok(None);
                        };
                        self.propagate_ungated(&prev_id, &pid, &pf);
                        cur_id = pid;
                        cur_fields = pf;
                    }
                }
                Ok(Some((cur_id, cur_fields)))
            })
        }

        #[inline(never)]
        fn lower_filter<'b>(
            &'b mut self,
            filter: &'b datafusion::logical_expr::Filter,
        ) -> LowerPlanFuture<'b> {
            Box::pin(async move {
                if expr_contains_subquery(&filter.predicate) {
                    let Some(lowered) = self
                        .lower_uncorrelated_scalar_subqueries(
                            std::slice::from_ref(&filter.predicate),
                            &filter.input,
                        )
                        .await?
                    else {
                        return Ok(None);
                    };
                    let Some(predicate) = lowered.expressions.first().and_then(subquery_expr_sql)
                    else {
                        return Ok(None);
                    };
                    let base_id = lowered.node_id.clone();
                    let Some((fid, ff)) = self
                        .emit_df_filter(lowered.node_id, lowered.fields, predicate)
                        .await?
                    else {
                        return Ok(None);
                    };
                    self.propagate_ungated(&base_id, &fid, &ff);
                    let Some(visible) = ff.get(..lowered.input_width) else {
                        return Ok(None);
                    };
                    let keep_items: Vec<String> =
                        visible.iter().map(|f| quote_sql_ident(&f.name)).collect();
                    let prev_id = fid.clone();
                    let Some((pid, pf)) = self
                        .emit_df_project(fid, &ff, keep_items.join(", "))
                        .await?
                    else {
                        return Ok(None);
                    };
                    self.propagate_ungated(&prev_id, &pid, &pf);
                    return Ok(Some((pid, pf)));
                }
                let Some((in_id, in_fields)) = self.lower(&filter.input).await? else {
                    return Ok(None);
                };
                let Some(rewritten) =
                    rewrite_expr_to_node_cols(&filter.predicate, filter.input.schema(), &in_fields)
                else {
                    return Ok(None);
                };
                let Ok(ast) = expr_to_sql(&rewritten) else {
                    return Ok(None);
                };
                let prev_id = in_id.clone();
                let Some((fid, ff)) = self
                    .emit_df_filter(in_id, in_fields, ast.to_string())
                    .await?
                else {
                    return Ok(None);
                };
                self.propagate_ungated(&prev_id, &fid, &ff);
                Ok(Some((fid, ff)))
            })
        }

        #[inline(never)]
        fn lower_projection<'b>(
            &'b mut self,
            proj: &'b datafusion::logical_expr::Projection,
        ) -> LowerPlanFuture<'b> {
            Box::pin(async move {
                if proj.expr.iter().any(expr_contains_subquery) {
                    let Some(lowered) = self
                        .lower_uncorrelated_scalar_subqueries(&proj.expr, &proj.input)
                        .await?
                    else {
                        return Ok(None);
                    };
                    let mut items = Vec::with_capacity(lowered.expressions.len());
                    for (rw, out_field) in lowered.expressions.iter().zip(proj.schema.fields()) {
                        let Some(sql) = subquery_expr_sql(rw) else {
                            return Ok(None);
                        };
                        items.push(format!("{sql} AS {}", quote_sql_ident(out_field.name())));
                    }
                    return self
                        .emit_df_project(lowered.node_id, &lowered.fields, items.join(", "))
                        .await;
                }
                let Some((in_id, in_fields)) = self.lower(&proj.input).await? else {
                    return Ok(None);
                };
                let keeps_window_end = Self::df_schema_has_window_end(&proj.schema);
                let (in_id, in_fields) =
                    self.maybe_gate_before_drop(in_id, in_fields, keeps_window_end);
                let mut items = Vec::with_capacity(proj.expr.len());
                for (expr, out_field) in proj.expr.iter().zip(proj.schema.fields()) {
                    let Some(rewritten) =
                        rewrite_expr_to_node_cols(expr, proj.input.schema(), &in_fields)
                    else {
                        return Ok(None);
                    };
                    let sql = match &rewritten {
                        Expr::Column(col) if col.relation.is_none() => quote_sql_ident(&col.name),
                        _ => {
                            let Ok(ast) = expr_to_sql(&rewritten) else {
                                return Ok(None);
                            };
                            ast.to_string()
                        }
                    };
                    items.push(format!("{sql} AS {}", quote_sql_ident(out_field.name())));
                }
                let prev_id = in_id.clone();
                let Some((pid, pf)) = self
                    .emit_df_project(in_id, &in_fields, items.join(", "))
                    .await?
                else {
                    return Ok(None);
                };
                self.propagate_ungated(&prev_id, &pid, &pf);
                Ok(Some((pid, pf)))
            })
        }

        #[inline(never)]
        fn lower_join<'b>(
            &'b mut self,
            join: &'b datafusion::logical_expr::Join,
        ) -> LowerPlanFuture<'b> {
            Box::pin(async move {
                let (join_kind, swap_sides) = match join.join_type {
                    JoinType::Inner => (GenericDagJoinKindV1::Inner, false),
                    JoinType::Left => (GenericDagJoinKindV1::Left, false),
                    JoinType::Right => (GenericDagJoinKindV1::Right, false),
                    JoinType::Full => (GenericDagJoinKindV1::Full, false),
                    JoinType::LeftSemi => (GenericDagJoinKindV1::LeftSemi, false),
                    JoinType::LeftAnti => (GenericDagJoinKindV1::LeftAnti, false),
                    JoinType::RightSemi => (GenericDagJoinKindV1::LeftSemi, true),
                    JoinType::RightAnti => (GenericDagJoinKindV1::LeftAnti, true),
                    JoinType::LeftMark => (GenericDagJoinKindV1::LeftMark, false),
                    JoinType::RightMark => (GenericDagJoinKindV1::LeftMark, true),
                };
                let (join_left_plan, join_right_plan) = if swap_sides {
                    (&join.right, &join.left)
                } else {
                    (&join.left, &join.right)
                };
                let mut on_pairs: Vec<(Expr, Expr)> = if swap_sides {
                    join.on
                        .iter()
                        .map(|(l, r)| (r.clone(), l.clone()))
                        .collect()
                } else {
                    join.on.clone()
                };
                let mut residual_parts: Vec<Expr> = Vec::new();
                if let Some(filter_expr) = &join.filter {
                    fn split_conjuncts(e: &Expr, out: &mut Vec<Expr>) {
                        if let Expr::BinaryExpr(b) = e {
                            if b.op == datafusion::logical_expr::Operator::And {
                                split_conjuncts(&b.left, out);
                                split_conjuncts(&b.right, out);
                                return;
                            }
                        }
                        out.push(e.clone());
                    }
                    fn expr_side(
                        e: &Expr,
                        left_schema: &datafusion::common::DFSchema,
                        right_schema: &datafusion::common::DFSchema,
                    ) -> (bool, bool, bool) {
                        let mut has_left = false;
                        let mut has_right = false;
                        let mut unknown = false;
                        let _ = e.apply(|sub| {
                            if let Expr::Column(c) = sub {
                                let in_l = left_schema.index_of_column(c).is_ok();
                                let in_r = right_schema.index_of_column(c).is_ok();
                                if in_l && !in_r {
                                    has_left = true;
                                } else if in_r && !in_l {
                                    has_right = true;
                                } else {
                                    unknown = true;
                                }
                            }
                            Ok(TreeNodeRecursion::Continue)
                        });
                        (has_left, has_right, unknown)
                    }
                    let mut conjuncts = Vec::new();
                    split_conjuncts(filter_expr, &mut conjuncts);
                    for c in conjuncts {
                        if let Expr::BinaryExpr(b) = &c {
                            if b.op == datafusion::logical_expr::Operator::Eq {
                                let (ll, lr, lu) = expr_side(
                                    &b.left,
                                    join_left_plan.schema(),
                                    join_right_plan.schema(),
                                );
                                let (rl, rr, ru) = expr_side(
                                    &b.right,
                                    join_left_plan.schema(),
                                    join_right_plan.schema(),
                                );
                                if !lu && !ru && ll && !lr && !rl && rr {
                                    on_pairs.push((*b.left.clone(), *b.right.clone()));
                                    continue;
                                } else if !lu && !ru && !ll && lr && rl && !rr {
                                    on_pairs.push((*b.right.clone(), *b.left.clone()));
                                    continue;
                                }
                            }
                        }
                        residual_parts.push(c);
                    }
                }
                let has_join_filter =
                    !residual_parts.is_empty() && join_kind != GenericDagJoinKindV1::Inner;
                let Some((mut left_id, mut left_fields)) = self.lower(join_left_plan).await? else {
                    return Ok(None);
                };
                let Some((mut right_id, mut right_fields)) = self.lower(join_right_plan).await?
                else {
                    return Ok(None);
                };
                let join_keeps_window_end = Self::df_schema_has_window_end(&join.schema);
                let (lg_id, lg_fields) =
                    self.maybe_gate_before_drop(left_id, left_fields, join_keeps_window_end);
                left_id = lg_id;
                left_fields = lg_fields;
                let (rg_id, rg_fields) =
                    self.maybe_gate_before_drop(right_id, right_fields, join_keeps_window_end);
                right_id = rg_id;
                right_fields = rg_fields;
                let mut left_keys = Vec::with_capacity(on_pairs.len().max(1));
                let mut right_keys = Vec::with_capacity(on_pairs.len().max(1));
                let mut left_extra = Vec::new();
                let mut right_extra = Vec::new();
                if on_pairs.is_empty() {
                    // Cross join / scalar-subquery inner join via constant synthetic key.
                    left_extra.push("CAST(1 AS BIGINT) AS \"__cj_lk\"".to_string());
                    right_extra.push("CAST(1 AS BIGINT) AS \"__cj_rk\"".to_string());
                    left_keys.push(left_fields.len());
                    right_keys.push(right_fields.len());
                }
                for (idx, (le, re)) in on_pairs.iter().enumerate() {
                    if let Expr::Column(c) = le {
                        if let Ok(ord) = join_left_plan.schema().index_of_column(c) {
                            left_keys.push(ord);
                        } else {
                            return Ok(None);
                        }
                    } else {
                        let Some(rw) =
                            rewrite_expr_to_node_cols(le, join_left_plan.schema(), &left_fields)
                        else {
                            return Ok(None);
                        };
                        let Ok(ast) = expr_to_sql(&rw) else {
                            return Ok(None);
                        };
                        let ord = left_fields.len() + left_extra.len();
                        left_extra.push(format!("{ast} AS \"__join_lk_{idx}\""));
                        left_keys.push(ord);
                    }
                    if let Expr::Column(c) = re {
                        if let Ok(ord) = join_right_plan.schema().index_of_column(c) {
                            right_keys.push(ord);
                        } else {
                            return Ok(None);
                        }
                    } else {
                        let Some(rw) =
                            rewrite_expr_to_node_cols(re, join_right_plan.schema(), &right_fields)
                        else {
                            return Ok(None);
                        };
                        let Ok(ast) = expr_to_sql(&rw) else {
                            return Ok(None);
                        };
                        let ord = right_fields.len() + right_extra.len();
                        right_extra.push(format!("{ast} AS \"__join_rk_{idx}\""));
                        right_keys.push(ord);
                    }
                }
                let orig_left_len = left_fields.len();
                let orig_right_len = right_fields.len();
                if !left_extra.is_empty() {
                    let mut sql_items: Vec<String> = left_fields
                        .iter()
                        .map(|f| quote_sql_ident(&f.name))
                        .collect();
                    sql_items.extend(left_extra);
                    let Some((pid, pf)) = self
                        .emit_df_project(left_id, &left_fields, sql_items.join(", "))
                        .await?
                    else {
                        return Ok(None);
                    };
                    left_id = pid;
                    left_fields = pf;
                }
                if !right_extra.is_empty() {
                    let mut sql_items: Vec<String> = right_fields
                        .iter()
                        .map(|f| quote_sql_ident(&f.name))
                        .collect();
                    sql_items.extend(right_extra);
                    let Some((pid, pf)) = self
                        .emit_df_project(right_id, &right_fields, sql_items.join(", "))
                        .await?
                    else {
                        return Ok(None);
                    };
                    right_id = pid;
                    right_fields = pf;
                }
                if has_join_filter {
                    let l_names: std::collections::BTreeSet<String> = left_fields
                        .iter()
                        .map(|f| f.name.to_ascii_lowercase())
                        .collect();
                    let needs_rename = right_fields
                        .iter()
                        .any(|f| l_names.contains(&f.name.to_ascii_lowercase()));
                    if needs_rename {
                        let rename_items: Vec<String> = right_fields
                            .iter()
                            .enumerate()
                            .map(|(i, f)| {
                                if l_names.contains(&f.name.to_ascii_lowercase()) {
                                    format!(
                                        "{} AS \"__jr_{}_{i}\"",
                                        quote_sql_ident(&f.name),
                                        self.next_id
                                    )
                                } else {
                                    quote_sql_ident(&f.name)
                                }
                            })
                            .collect();
                        let Some((pid, pf)) = self
                            .emit_df_project(right_id, &right_fields, rename_items.join(", "))
                            .await?
                        else {
                            return Ok(None);
                        };
                        right_id = pid;
                        right_fields = pf;
                    }
                }
                let join_id = self.fresh_id("join");
                let specs: Vec<(String, SqlDataType, bool)> = match join_kind {
                    GenericDagJoinKindV1::Inner => left_fields
                        .iter()
                        .chain(&right_fields)
                        .map(|f| (f.name.clone(), f.data_type.clone(), f.nullable))
                        .collect(),
                    GenericDagJoinKindV1::Left => left_fields
                        .iter()
                        .map(|f| (f.name.clone(), f.data_type.clone(), f.nullable))
                        .chain(
                            right_fields
                                .iter()
                                .map(|f| (f.name.clone(), f.data_type.clone(), true)),
                        )
                        .collect(),
                    GenericDagJoinKindV1::Right => left_fields
                        .iter()
                        .map(|f| (f.name.clone(), f.data_type.clone(), true))
                        .chain(
                            right_fields
                                .iter()
                                .map(|f| (f.name.clone(), f.data_type.clone(), f.nullable)),
                        )
                        .collect(),
                    GenericDagJoinKindV1::Full => left_fields
                        .iter()
                        .chain(&right_fields)
                        .map(|f| (f.name.clone(), f.data_type.clone(), true))
                        .collect(),
                    GenericDagJoinKindV1::LeftSemi | GenericDagJoinKindV1::LeftAnti => left_fields
                        .iter()
                        .map(|f| (f.name.clone(), f.data_type.clone(), f.nullable))
                        .collect(),
                    // IN must come from the resolved expression above, never
                    // from a DataFusion mark join with unknown null semantics.
                    GenericDagJoinKindV1::LeftInMark => return Ok(None),
                    GenericDagJoinKindV1::LeftMark => {
                        let mark_name = join
                            .schema
                            .fields()
                            .last()
                            .map(|f| f.name().clone())
                            .unwrap_or_else(|| "mark".to_string());
                        left_fields
                            .iter()
                            .map(|f| (f.name.clone(), f.data_type.clone(), f.nullable))
                            .chain(std::iter::once((mark_name, SqlDataType::Bool, false)))
                            .collect()
                    }
                };
                // Window-to-Window Join guard: when both sides originate from
                // event-time window operators, require equi-join predicates on
                // BOTH window_start AND window_end (fail closed otherwise).
                if !self.window_sources.is_empty() {
                    let is_win = |target: &str,
                                  nodes: &[GenericDagNodeV1],
                                  roots: &std::collections::BTreeSet<String>|
                     -> bool {
                        let mut stack = vec![target];
                        let mut seen = std::collections::BTreeSet::new();
                        while let Some(id) = stack.pop() {
                            if !seen.insert(id) {
                                continue;
                            }
                            if roots.contains(id) {
                                return true;
                            }
                            if let Some(n) = nodes.iter().find(|n| n.node_id == id) {
                                match &n.kind {
                                    GenericDagNodeKindV1::Filter { input, .. }
                                    | GenericDagNodeKindV1::Project { input, .. }
                                    | GenericDagNodeKindV1::DataFusionFilter { input, .. }
                                    | GenericDagNodeKindV1::DataFusionProject { input, .. }
                                    | GenericDagNodeKindV1::Aggregate { input, .. }
                                    | GenericDagNodeKindV1::AnalyticWindow { input, .. }
                                    | GenericDagNodeKindV1::EventTimeWindowAssign {
                                        input, ..
                                    }
                                    | GenericDagNodeKindV1::WatermarkGate { input, .. } => {
                                        stack.push(input.as_str());
                                    }
                                    GenericDagNodeKindV1::Join { left, right, .. } => {
                                        stack.push(left.as_str());
                                        stack.push(right.as_str());
                                    }
                                    GenericDagNodeKindV1::UnionAll { inputs } => {
                                        for i in inputs {
                                            stack.push(i.as_str());
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                        false
                    };
                    if is_win(&left_id, &self.nodes, &self.windowed_nodes)
                        && is_win(&right_id, &self.nodes, &self.windowed_nodes)
                    {
                        let has_start = left_keys.iter().zip(&right_keys).any(|(&lk, &rk)| {
                            left_fields[lk].name.eq_ignore_ascii_case("window_start")
                                && right_fields[rk].name.eq_ignore_ascii_case("window_start")
                        });
                        let has_end = left_keys.iter().zip(&right_keys).any(|(&lk, &rk)| {
                            left_fields[lk].name.eq_ignore_ascii_case("window_end")
                                && right_fields[rk].name.eq_ignore_ascii_case("window_end")
                        });
                        if !has_start || !has_end {
                            return Ok(None);
                        }
                    }
                }
                let (join_filter_sql, join_filter_backend) = if has_join_filter {
                    let mut combined_filter = residual_parts.remove(0);
                    for next_f in residual_parts.drain(..) {
                        combined_filter = combined_filter.and(next_f);
                    }
                    use datafusion::common::tree_node::Transformed;
                    let l_df_schema = join_left_plan.schema();
                    let r_df_schema = join_right_plan.schema();
                    let Ok(rw) = combined_filter.transform(|e| match e {
                        Expr::Column(c) => {
                            if let Ok(idx) = l_df_schema.index_of_column(&c) {
                                return Ok(Transformed::yes(Expr::Column(
                                    Column::new_unqualified(left_fields[idx].name.clone()),
                                )));
                            }
                            if let Ok(idx) = r_df_schema.index_of_column(&c) {
                                return Ok(Transformed::yes(Expr::Column(
                                    Column::new_unqualified(right_fields[idx].name.clone()),
                                )));
                            }
                            Ok(Transformed::no(Expr::Column(c)))
                        }
                        Expr::Alias(a) => Ok(Transformed::yes(*a.expr)),
                        other => Ok(Transformed::no(other)),
                    }) else {
                        return Ok(None);
                    };
                    let Ok(ast) = expr_to_sql(&rw.data) else {
                        return Ok(None);
                    };
                    let pred_sql = ast.to_string();
                    let combined_fields: Vec<GenericDagFieldV1> =
                        left_fields.iter().chain(&right_fields).cloned().collect();
                    let Some(combined_schema) = node_arrow_schema(&combined_fields) else {
                        return Ok(None);
                    };
                    CompiledStatelessFilter::compile_async(combined_schema, &pred_sql, self.policy)
                        .await
                        .map_err(|e| StandingProgramRuntimeError::ExternalRuntime {
                            reason: e.to_string(),
                        })?;
                    (
                        Some(pred_sql),
                        Some(DATAFUSION_SCALAR_BACKEND_ID.to_string()),
                    )
                } else {
                    (None, None)
                };
                let mut cur_id = join_id.clone();
                let mut cur_fields = self.make_unique_fields(&join_id, specs);
                let join_ungated_sources = if join_keeps_window_end {
                    let mut merged = Vec::new();
                    if let Some(s) = self.ungated_window_nodes.get(&left_id) {
                        merged.extend(s.iter().cloned());
                    }
                    if let Some(s) = self.ungated_window_nodes.get(&right_id) {
                        merged.extend(s.iter().cloned());
                    }
                    merged.sort();
                    merged.dedup();
                    (!merged.is_empty()).then_some(merged)
                } else {
                    None
                };
                self.nodes.push(GenericDagNodeV1 {
                    node_id: join_id,
                    fields: cur_fields.clone(),
                    kind: GenericDagNodeKindV1::Join {
                        left: left_id,
                        right: right_id,
                        join_kind,
                        left_keys,
                        right_keys,
                        filter_sql: join_filter_sql,
                        filter_backend_id: join_filter_backend,
                    },
                });
                if let Some(sources) = join_ungated_sources {
                    if Self::find_window_end_ordinal(&cur_fields).is_some() {
                        self.ungated_window_nodes.insert(cur_id.clone(), sources);
                    }
                }
                if !has_join_filter && !residual_parts.is_empty() {
                    let mut combined_filter = residual_parts.remove(0);
                    for next_f in residual_parts {
                        combined_filter = combined_filter.and(next_f);
                    }
                    let logical_fields: Vec<GenericDagFieldV1> = cur_fields[..orig_left_len]
                        .iter()
                        .chain(&cur_fields[left_fields.len()..left_fields.len() + orig_right_len])
                        .cloned()
                        .collect();
                    let Some(rw) = rewrite_expr_to_node_cols(
                        &combined_filter,
                        join.schema.as_ref(),
                        &logical_fields,
                    ) else {
                        return Ok(None);
                    };
                    let Ok(ast) = expr_to_sql(&rw) else {
                        return Ok(None);
                    };
                    let prev_id = cur_id.clone();
                    let Some((fid, ff)) = self
                        .emit_df_filter(cur_id, cur_fields, ast.to_string())
                        .await?
                    else {
                        return Ok(None);
                    };
                    self.propagate_ungated(&prev_id, &fid, &ff);
                    cur_id = fid;
                    cur_fields = ff;
                }
                // Strip temporary join key columns if any were appended
                if cur_fields.len() != join.schema.fields().len() {
                    let mut keep_items = Vec::with_capacity(join.schema.fields().len());
                    for f in &cur_fields[..orig_left_len] {
                        keep_items.push(quote_sql_ident(&f.name));
                    }
                    if matches!(join_kind, GenericDagJoinKindV1::LeftMark) {
                        if let Some(mark_f) = cur_fields.last() {
                            keep_items.push(quote_sql_ident(&mark_f.name));
                        }
                    } else if !matches!(
                        join_kind,
                        GenericDagJoinKindV1::LeftSemi | GenericDagJoinKindV1::LeftAnti
                    ) {
                        let r_start = left_fields.len();
                        for f in &cur_fields[r_start..r_start + orig_right_len] {
                            keep_items.push(quote_sql_ident(&f.name));
                        }
                    }
                    let prev_id = cur_id.clone();
                    let Some((pid, pf)) = self
                        .emit_df_project(cur_id, &cur_fields, keep_items.join(", "))
                        .await?
                    else {
                        return Ok(None);
                    };
                    self.propagate_ungated(&prev_id, &pid, &pf);
                    cur_id = pid;
                    cur_fields = pf;
                }
                Ok(Some((cur_id, cur_fields)))
            })
        }

        #[inline(never)]
        fn lower_aggregate<'b>(
            &'b mut self,
            agg: &'b datafusion::logical_expr::Aggregate,
        ) -> LowerPlanFuture<'b> {
            Box::pin(async move {
                // Expand GROUP BY ROLLUP / CUBE / GROUPING SETS into
                // UnionAll of standard incremental Aggregate branches.
                if agg
                    .group_expr
                    .iter()
                    .any(|e| matches!(e, Expr::GroupingSet(_)))
                {
                    let mut base_exprs: Vec<Expr> = Vec::new();
                    let mut gs_list: Vec<Vec<Vec<Expr>>> = Vec::new();
                    for ge in &agg.group_expr {
                        match ge {
                            Expr::GroupingSet(gs) => {
                                let Some(expanded) = expand_grouping_set(gs) else {
                                    return Ok(None);
                                };
                                gs_list.push(expanded);
                            }
                            other => base_exprs.push(other.clone()),
                        }
                    }
                    let mut combos: Vec<Vec<Expr>> = vec![base_exprs];
                    for branch in gs_list {
                        if combos.len().saturating_mul(branch.len()) > 64 {
                            return Ok(None);
                        }
                        let mut next = Vec::with_capacity(combos.len() * branch.len());
                        for prefix in &combos {
                            for b in &branch {
                                let mut merged = prefix.clone();
                                merged.extend(b.iter().cloned());
                                next.push(merged);
                            }
                        }
                        combos = next;
                    }
                    if combos.is_empty() || combos.len() > 64 {
                        return Ok(None);
                    }
                    // Collect canonical ordered list of all group expressions
                    // matching agg.schema's leading group columns.
                    let mut all_group_exprs: Vec<Expr> = Vec::new();
                    for ge in &agg.group_expr {
                        match ge {
                            Expr::GroupingSet(gs) => {
                                for e in gs.distinct_expr() {
                                    if !all_group_exprs.contains(e) {
                                        all_group_exprs.push(e.clone());
                                    }
                                }
                            }
                            other => {
                                if !all_group_exprs.contains(other) {
                                    all_group_exprs.push(other.clone());
                                }
                            }
                        }
                    }
                    let group_col_count = agg.schema.fields().len() - agg.aggr_expr.len();
                    let has_grouping_id = group_col_count == all_group_exprs.len() + 1;
                    if all_group_exprs.len() != group_col_count && !has_grouping_id {
                        return Ok(None);
                    }
                    let mut branch_outputs = Vec::with_capacity(combos.len());
                    for combo in combos {
                        // Deduplicate within combo preserving order.
                        let mut set_exprs: Vec<Expr> = Vec::new();
                        for e in combo {
                            if !set_exprs.contains(&e) {
                                set_exprs.push(e);
                            }
                        }
                        let Ok(sub_agg) = datafusion::logical_expr::Aggregate::try_new(
                            Arc::clone(&agg.input),
                            set_exprs.clone(),
                            agg.aggr_expr.clone(),
                        ) else {
                            return Ok(None);
                        };
                        let sub_plan = LogicalPlan::Aggregate(sub_agg);
                        let Some((b_id, b_fields)) = self.lower(&sub_plan).await? else {
                            return Ok(None);
                        };
                        // Project into exact agg.schema column order, padding
                        // omitted group columns with typed CAST(NULL AS ...).
                        let mut proj_items = Vec::with_capacity(agg.schema.fields().len());
                        let mut grouping_id_mask: u64 = 0;
                        for (g_idx, g_expr) in all_group_exprs.iter().enumerate() {
                            let out_field = agg.schema.field(g_idx);
                            if let Some(pos) = set_exprs.iter().position(|e| e == g_expr) {
                                proj_items.push(format!(
                                    "{} AS {}",
                                    quote_sql_ident(&b_fields[pos].name),
                                    quote_sql_ident(out_field.name())
                                ));
                            } else {
                                if g_idx < 64 {
                                    let bit = all_group_exprs.len() - 1 - g_idx;
                                    grouping_id_mask |= 1u64 << bit;
                                }
                                let Some(cast_ty) = arrow_type_to_sql_cast(out_field.data_type())
                                else {
                                    return Ok(None);
                                };
                                proj_items.push(format!(
                                    "CAST(NULL AS {cast_ty}) AS {}",
                                    quote_sql_ident(out_field.name())
                                ));
                            }
                        }
                        if has_grouping_id {
                            let out_field = agg.schema.field(all_group_exprs.len());
                            let Some(cast_ty) = arrow_type_to_sql_cast(out_field.data_type())
                            else {
                                return Ok(None);
                            };
                            proj_items.push(format!(
                                "CAST({grouping_id_mask} AS {cast_ty}) AS {}",
                                quote_sql_ident(out_field.name())
                            ));
                        }
                        for a_idx in 0..agg.aggr_expr.len() {
                            let out_idx = group_col_count + a_idx;
                            let src_idx = set_exprs.len() + a_idx;
                            let out_field = agg.schema.field(out_idx);
                            proj_items.push(format!(
                                "{} AS {}",
                                quote_sql_ident(&b_fields[src_idx].name),
                                quote_sql_ident(out_field.name())
                            ));
                        }
                        let Some(projected) = self
                            .emit_df_project(b_id, &b_fields, proj_items.join(", "))
                            .await?
                        else {
                            return Ok(None);
                        };
                        branch_outputs.push(projected);
                    }
                    let (mut cur_id, mut cur_fields) = branch_outputs.remove(0);
                    for (b_id, b_fields) in branch_outputs {
                        let uid = self.fresh_id("union");
                        let specs = cur_fields
                            .iter()
                            .zip(&b_fields)
                            .map(|(l, r)| {
                                (
                                    l.name.clone(),
                                    l.data_type.clone(),
                                    l.nullable || r.nullable,
                                )
                            })
                            .collect();
                        let u_fields = self.make_unique_fields(&uid, specs);
                        self.nodes.push(GenericDagNodeV1 {
                            node_id: uid.clone(),
                            fields: u_fields.clone(),
                            kind: GenericDagNodeKindV1::UnionAll {
                                inputs: vec![cur_id, b_id],
                            },
                        });
                        cur_id = uid;
                        cur_fields = u_fields;
                    }
                    return Ok(Some((cur_id, cur_fields)));
                }
                let Some((in_id, in_fields)) = self.lower(&agg.input).await? else {
                    return Ok(None);
                };
                let keeps_window_end = Self::df_schema_has_window_end(&agg.schema);
                let (mut in_id, mut in_fields) =
                    self.maybe_gate_before_drop(in_id, in_fields, keeps_window_end);
                // Materialize any non-column group/agg expressions via a pre-agg DataFusionProject
                let mut pre_items: Vec<String> =
                    in_fields.iter().map(|f| quote_sql_ident(&f.name)).collect();
                let mut group_ordinals = Vec::with_capacity(agg.group_expr.len());
                for (idx, ge) in agg.group_expr.iter().enumerate() {
                    if let Expr::Column(c) = ge {
                        if let Ok(ord) = agg.input.schema().index_of_column(c) {
                            group_ordinals.push(ord);
                            continue;
                        }
                    }
                    let Some(rw) = rewrite_expr_to_node_cols(ge, agg.input.schema(), &in_fields)
                    else {
                        return Ok(None);
                    };
                    let Ok(ast) = expr_to_sql(&rw) else {
                        return Ok(None);
                    };
                    let ord = pre_items.len();
                    pre_items.push(format!("{ast} AS \"__agg_gk_{idx}\""));
                    group_ordinals.push(ord);
                }
                #[derive(Clone)]
                enum AggKind {
                    CountStar,
                    CountCol(usize, bool),
                    Sum(usize, bool),
                    Min(usize, bool),
                    Max(usize, bool),
                    Avg(usize, bool),
                    Median(usize),
                    PercentileCont(usize, u64, bool),
                    BoolAnd(usize, bool),
                    BoolOr(usize, bool),
                    BitAnd(usize, bool),
                    BitOr(usize, bool),
                    BitXor(usize, bool),
                    VarPop(usize, bool),
                    VarSamp(usize, bool),
                    StddevPop(usize, bool),
                    StddevSamp(usize, bool),
                    StringAgg(usize, String, bool),
                    AnyValue(usize),
                }
                let mut agg_kinds = Vec::with_capacity(agg.aggr_expr.len());
                for (idx, ae) in agg.aggr_expr.iter().enumerate() {
                    let inner_ae = match ae {
                        Expr::Alias(a) => a.expr.as_ref(),
                        other => other,
                    };
                    let Expr::AggregateFunction(af) = inner_ae else {
                        return Ok(None);
                    };
                    let fname = af.func.name().to_ascii_lowercase();
                    if fname == "percentile_cont" {
                        if af.params.distinct || af.params.filter.is_some() {
                            return Ok(None);
                        }
                        let (val_expr, frac_expr, descending) =
                            match (af.params.args.as_slice(), af.params.order_by.as_slice()) {
                                ([f_e], [ob]) => (ob.expr.clone(), f_e, !ob.asc),
                                ([v_e, f_e], []) => (v_e.clone(), f_e, false),
                                ([v_e, f_e], [ob]) => (v_e.clone(), f_e, !ob.asc),
                                _ => return Ok(None),
                            };
                        let p_f64 = match frac_expr {
                            Expr::Literal(datafusion::common::ScalarValue::Float64(Some(v)), _) => {
                                *v
                            }
                            Expr::Literal(datafusion::common::ScalarValue::Float32(Some(v)), _) => {
                                f64::from(*v)
                            }
                            Expr::Literal(datafusion::common::ScalarValue::Int64(Some(v)), _) => {
                                *v as f64
                            }
                            Expr::Literal(datafusion::common::ScalarValue::Int32(Some(v)), _) => {
                                f64::from(*v)
                            }
                            Expr::Literal(
                                datafusion::common::ScalarValue::Decimal128(Some(v), _, s),
                                _,
                            ) => (*v as f64) / 10_f64.powi(i32::from(*s)),
                            _ => return Ok(None),
                        };
                        if !p_f64.is_finite() || !(0.0..=1.0).contains(&p_f64) {
                            return Ok(None);
                        }
                        let arg_ord = if let Expr::Column(c) = &val_expr {
                            let Ok(ord) = agg.input.schema().index_of_column(c) else {
                                return Ok(None);
                            };
                            ord
                        } else {
                            let Some(rw) = rewrite_expr_to_node_cols(
                                &val_expr,
                                agg.input.schema(),
                                &in_fields,
                            ) else {
                                return Ok(None);
                            };
                            let Ok(ast) = expr_to_sql(&rw) else {
                                return Ok(None);
                            };
                            let ord = pre_items.len();
                            pre_items.push(format!("{ast} AS \"__agg_arg_{idx}\""));
                            ord
                        };
                        agg_kinds.push(AggKind::PercentileCont(
                            arg_ord,
                            p_f64.to_bits(),
                            descending,
                        ));
                        continue;
                    }
                    if !af.params.order_by.is_empty()
                        || (af.params.distinct
                            && fname != "string_agg"
                            && af.params.args.len() != 1)
                    {
                        return Ok(None);
                    }
                    let distinct = af.params.distinct;
                    let is_count_star = !distinct
                        && af.params.null_treatment.is_none()
                        && fname == "count"
                        && matches!(
                            af.params.args.as_slice(),
                            [Expr::Literal(
                                datafusion::common::ScalarValue::Int64(Some(1)),
                                _
                            )] | []
                        );
                    if distinct && matches!(fname.as_str(), "median" | "any_value") {
                        return Ok(None);
                    }
                    if fname == "string_agg" {
                        let [val_arg, delim_arg] = af.params.args.as_slice() else {
                            return Ok(None);
                        };
                        let delim = match delim_arg {
                            Expr::Literal(
                                datafusion::common::ScalarValue::Utf8(Some(s))
                                | datafusion::common::ScalarValue::LargeUtf8(Some(s))
                                | datafusion::common::ScalarValue::Utf8View(Some(s)),
                                _,
                            ) => s.clone(),
                            _ => return Ok(None),
                        };
                        let arg_ord = if let Some(filter_expr) = af.params.filter.as_deref() {
                            let Some(rw_filter) = rewrite_expr_to_node_cols(
                                filter_expr,
                                agg.input.schema(),
                                &in_fields,
                            ) else {
                                return Ok(None);
                            };
                            let Ok(filter_sql) = expr_to_sql(&rw_filter) else {
                                return Ok(None);
                            };
                            let Some(rw_arg) =
                                rewrite_expr_to_node_cols(val_arg, agg.input.schema(), &in_fields)
                            else {
                                return Ok(None);
                            };
                            let Ok(arg_sql) = expr_to_sql(&rw_arg) else {
                                return Ok(None);
                            };
                            let ord = pre_items.len();
                            pre_items.push(format!(
                                "CASE WHEN ({filter_sql}) THEN ({arg_sql}) ELSE NULL END AS \"__agg_flt_{idx}\""
                            ));
                            ord
                        } else if let Expr::Column(c) = val_arg {
                            let Ok(ord) = agg.input.schema().index_of_column(c) else {
                                return Ok(None);
                            };
                            ord
                        } else {
                            let Some(rw) =
                                rewrite_expr_to_node_cols(val_arg, agg.input.schema(), &in_fields)
                            else {
                                return Ok(None);
                            };
                            let Ok(ast) = expr_to_sql(&rw) else {
                                return Ok(None);
                            };
                            let ord = pre_items.len();
                            pre_items.push(format!("{ast} AS \"__agg_arg_{idx}\""));
                            ord
                        };
                        agg_kinds.push(AggKind::StringAgg(arg_ord, delim, distinct));
                        continue;
                    }
                    if let Some(filter_expr) = af.params.filter.as_deref() {
                        let Some(rw_filter) =
                            rewrite_expr_to_node_cols(filter_expr, agg.input.schema(), &in_fields)
                        else {
                            return Ok(None);
                        };
                        let Ok(filter_sql) = expr_to_sql(&rw_filter) else {
                            return Ok(None);
                        };
                        let then_sql = if is_count_star {
                            "CAST(1 AS BIGINT)".to_string()
                        } else {
                            let [arg] = af.params.args.as_slice() else {
                                return Ok(None);
                            };
                            let Some(rw_arg) =
                                rewrite_expr_to_node_cols(arg, agg.input.schema(), &in_fields)
                            else {
                                return Ok(None);
                            };
                            let Ok(arg_sql) = expr_to_sql(&rw_arg) else {
                                return Ok(None);
                            };
                            arg_sql.to_string()
                        };
                        let ord = pre_items.len();
                        pre_items.push(format!(
                            "CASE WHEN ({filter_sql}) THEN ({then_sql}) ELSE NULL END AS \"__agg_flt_{idx}\""
                        ));
                        let kind = match fname.as_str() {
                            "count" => AggKind::CountCol(ord, distinct),
                            "sum" => AggKind::Sum(ord, distinct),
                            "min" => AggKind::Min(ord, distinct),
                            "max" => AggKind::Max(ord, distinct),
                            "avg" => AggKind::Avg(ord, distinct),
                            "median" => AggKind::Median(ord),
                            "bool_and" | "every" => AggKind::BoolAnd(ord, distinct),
                            "bool_or" => AggKind::BoolOr(ord, distinct),
                            "bit_and" => AggKind::BitAnd(ord, distinct),
                            "bit_or" => AggKind::BitOr(ord, distinct),
                            "bit_xor" => AggKind::BitXor(ord, distinct),
                            "var_pop" | "var_population" => AggKind::VarPop(ord, distinct),
                            "var_samp" | "var" | "variance" => AggKind::VarSamp(ord, distinct),
                            "stddev_pop" => AggKind::StddevPop(ord, distinct),
                            "stddev_samp" | "stddev" => AggKind::StddevSamp(ord, distinct),
                            "any_value" | "first_value" | "last_value" => AggKind::AnyValue(ord),
                            _ => return Ok(None),
                        };
                        agg_kinds.push(kind);
                        continue;
                    }
                    if is_count_star {
                        agg_kinds.push(AggKind::CountStar);
                        continue;
                    }
                    let [arg] = af.params.args.as_slice() else {
                        return Ok(None);
                    };
                    let arg_ord = if let Expr::Column(c) = arg {
                        let Ok(ord) = agg.input.schema().index_of_column(c) else {
                            return Ok(None);
                        };
                        ord
                    } else {
                        let Some(rw) =
                            rewrite_expr_to_node_cols(arg, agg.input.schema(), &in_fields)
                        else {
                            return Ok(None);
                        };
                        let Ok(ast) = expr_to_sql(&rw) else {
                            return Ok(None);
                        };
                        let ord = pre_items.len();
                        pre_items.push(format!("{ast} AS \"__agg_arg_{idx}\""));
                        ord
                    };
                    let kind = match fname.as_str() {
                        "count" => AggKind::CountCol(arg_ord, distinct),
                        "sum" => AggKind::Sum(arg_ord, distinct),
                        "min" => AggKind::Min(arg_ord, distinct),
                        "max" => AggKind::Max(arg_ord, distinct),
                        "avg" => AggKind::Avg(arg_ord, distinct),
                        "median" => AggKind::Median(arg_ord),
                        "bool_and" | "every" => AggKind::BoolAnd(arg_ord, distinct),
                        "bool_or" => AggKind::BoolOr(arg_ord, distinct),
                        "bit_and" => AggKind::BitAnd(arg_ord, distinct),
                        "bit_or" => AggKind::BitOr(arg_ord, distinct),
                        "bit_xor" => AggKind::BitXor(arg_ord, distinct),
                        "var_pop" | "var_population" => AggKind::VarPop(arg_ord, distinct),
                        "var_samp" | "var" | "variance" => AggKind::VarSamp(arg_ord, distinct),
                        "stddev_pop" => AggKind::StddevPop(arg_ord, distinct),
                        "stddev_samp" | "stddev" => AggKind::StddevSamp(arg_ord, distinct),
                        "any_value" | "first_value" | "last_value" => AggKind::AnyValue(arg_ord),
                        _ => return Ok(None),
                    };
                    agg_kinds.push(kind);
                }
                if pre_items.len() > in_fields.len() {
                    let prev_id = in_id.clone();
                    let Some((pid, pf)) = self
                        .emit_df_project(in_id, &in_fields, pre_items.join(", "))
                        .await?
                    else {
                        return Ok(None);
                    };
                    self.propagate_ungated(&prev_id, &pid, &pf);
                    in_id = pid;
                    in_fields = pf;
                }
                let mut group_keys = Vec::with_capacity(group_ordinals.len());
                for &ord in &group_ordinals {
                    let Some(expr) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                        return Ok(None);
                    };
                    group_keys.push(expr);
                }
                let mut aggregates = Vec::with_capacity(agg_kinds.len());
                for kind in agg_kinds {
                    let agg_node = match kind {
                        AggKind::CountStar => GenericDagAggregateV1::Count {
                            input: None,
                            distinct: false,
                        },
                        AggKind::CountCol(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            GenericDagAggregateV1::Count {
                                input: Some(e),
                                distinct,
                            }
                        }
                        AggKind::Sum(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            if !is_numeric_scalar_type(e.program.root.result_type) {
                                return Ok(None);
                            }
                            GenericDagAggregateV1::Sum { input: e, distinct }
                        }
                        AggKind::Min(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            GenericDagAggregateV1::Min { input: e, distinct }
                        }
                        AggKind::Max(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            GenericDagAggregateV1::Max { input: e, distinct }
                        }
                        AggKind::Avg(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            if !is_numeric_scalar_type(e.program.root.result_type) {
                                return Ok(None);
                            }
                            GenericDagAggregateV1::Avg { input: e, distinct }
                        }
                        AggKind::Median(ord) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            if !matches!(
                                e.program.root.result_type,
                                RuntimeScalarTypeV1::Float32 | RuntimeScalarTypeV1::Float64
                            ) {
                                return Ok(None);
                            }
                            GenericDagAggregateV1::Median { input: e }
                        }
                        AggKind::PercentileCont(ord, percentile_bits, descending) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            let p = f64::from_bits(percentile_bits);
                            if !super::exact_percentile::numeric_type(e.program.root.result_type)
                                || !p.is_finite()
                                || !(0.0..=1.0).contains(&p)
                            {
                                return Ok(None);
                            }
                            GenericDagAggregateV1::PercentileCont {
                                input: e,
                                percentile_bits,
                                descending,
                            }
                        }
                        AggKind::BoolAnd(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            if e.program.root.result_type != RuntimeScalarTypeV1::Boolean {
                                return Ok(None);
                            }
                            GenericDagAggregateV1::BoolAnd { input: e, distinct }
                        }
                        AggKind::BoolOr(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            if e.program.root.result_type != RuntimeScalarTypeV1::Boolean {
                                return Ok(None);
                            }
                            GenericDagAggregateV1::BoolOr { input: e, distinct }
                        }
                        AggKind::BitAnd(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            GenericDagAggregateV1::BitAnd { input: e, distinct }
                        }
                        AggKind::BitOr(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            GenericDagAggregateV1::BitOr { input: e, distinct }
                        }
                        AggKind::BitXor(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            GenericDagAggregateV1::BitXor { input: e, distinct }
                        }
                        AggKind::VarPop(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            if !is_numeric_scalar_type(e.program.root.result_type) {
                                return Ok(None);
                            }
                            GenericDagAggregateV1::VarPop { input: e, distinct }
                        }
                        AggKind::VarSamp(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            if !is_numeric_scalar_type(e.program.root.result_type) {
                                return Ok(None);
                            }
                            GenericDagAggregateV1::VarSamp { input: e, distinct }
                        }
                        AggKind::StddevPop(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            if !is_numeric_scalar_type(e.program.root.result_type) {
                                return Ok(None);
                            }
                            GenericDagAggregateV1::StddevPop { input: e, distinct }
                        }
                        AggKind::StddevSamp(ord, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            if !is_numeric_scalar_type(e.program.root.result_type) {
                                return Ok(None);
                            }
                            GenericDagAggregateV1::StddevSamp { input: e, distinct }
                        }
                        AggKind::StringAgg(ord, delimiter, distinct) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            if e.program.root.result_type != RuntimeScalarTypeV1::Utf8 {
                                return Ok(None);
                            }
                            GenericDagAggregateV1::StringAgg {
                                input: e,
                                delimiter,
                                distinct,
                            }
                        }
                        AggKind::AnyValue(ord) => {
                            let Some(e) = col_ref_expr(&in_id, ord, &in_fields[ord]) else {
                                return Ok(None);
                            };
                            GenericDagAggregateV1::AnyValue { input: e }
                        }
                    };
                    aggregates.push(agg_node);
                }
                let mut outputs = Vec::with_capacity(agg.schema.fields().len());
                let mut specs = Vec::with_capacity(agg.schema.fields().len());
                for (idx, field) in agg.schema.fields().iter().enumerate() {
                    let Some(sql_dt) = arrow_data_type_to_sql(field.data_type()) else {
                        return Ok(None);
                    };
                    specs.push((field.name().clone(), sql_dt, field.is_nullable()));
                    if idx < group_keys.len() {
                        outputs.push(GenericDagAggregateOutputV1::Group { index: idx });
                    } else {
                        outputs.push(GenericDagAggregateOutputV1::Aggregate {
                            index: idx - group_keys.len(),
                        });
                    }
                }
                let agg_id = self.fresh_id("agg");
                let agg_fields = self.make_unique_fields(&agg_id, specs);
                let prev_id = in_id.clone();
                self.nodes.push(GenericDagNodeV1 {
                    node_id: agg_id.clone(),
                    fields: agg_fields.clone(),
                    kind: GenericDagNodeKindV1::Aggregate {
                        input: in_id,
                        group_keys,
                        aggregates,
                        output: outputs,
                    },
                });
                self.propagate_ungated(&prev_id, &agg_id, &agg_fields);
                Ok(Some((agg_id, agg_fields)))
            })
        }

        #[inline(never)]
        fn lower_distinct_all<'b>(&'b mut self, input: &'b LogicalPlan) -> LowerPlanFuture<'b> {
            Box::pin(async move {
                let Some((in_id, in_fields)) = self.lower(input).await? else {
                    return Ok(None);
                };
                let mut group_keys = Vec::with_capacity(in_fields.len());
                let mut outputs = Vec::with_capacity(in_fields.len());
                for (idx, f) in in_fields.iter().enumerate() {
                    let Some(expr) = col_ref_expr(&in_id, idx, f) else {
                        return Ok(None);
                    };
                    group_keys.push(expr);
                    outputs.push(GenericDagAggregateOutputV1::Group { index: idx });
                }
                let dist_id = self.fresh_id("distinct");
                let dist_fields = self.make_unique_fields(
                    &dist_id,
                    in_fields
                        .into_iter()
                        .map(|f| (f.name, f.data_type, f.nullable))
                        .collect(),
                );
                self.nodes.push(GenericDagNodeV1 {
                    node_id: dist_id.clone(),
                    fields: dist_fields.clone(),
                    kind: GenericDagNodeKindV1::Aggregate {
                        input: in_id,
                        group_keys,
                        aggregates: Vec::new(),
                        output: outputs,
                    },
                });
                Ok(Some((dist_id, dist_fields)))
            })
        }

        #[inline(never)]
        fn lower_union<'b>(
            &'b mut self,
            union: &'b datafusion::logical_expr::Union,
        ) -> LowerPlanFuture<'b> {
            Box::pin(async move {
                if union.inputs.len() < 2 {
                    return Ok(None);
                }
                let mut lowered_branches = Vec::with_capacity(union.inputs.len());
                for inp in &union.inputs {
                    let Some(res) = self.lower(inp).await? else {
                        return Ok(None);
                    };
                    lowered_branches.push(res);
                }
                let (mut cur_id, mut cur_fields) = lowered_branches.remove(0);
                for (b_id, b_fields) in lowered_branches {
                    if b_fields.len() != cur_fields.len() {
                        return Ok(None);
                    }
                    let uid = self.fresh_id("union");
                    let specs = cur_fields
                        .iter()
                        .zip(&b_fields)
                        .map(|(l, r)| {
                            (
                                l.name.clone(),
                                l.data_type.clone(),
                                l.nullable || r.nullable,
                            )
                        })
                        .collect();
                    let u_fields = self.make_unique_fields(&uid, specs);
                    self.nodes.push(GenericDagNodeV1 {
                        node_id: uid.clone(),
                        fields: u_fields.clone(),
                        kind: GenericDagNodeKindV1::UnionAll {
                            inputs: vec![cur_id, b_id],
                        },
                    });
                    cur_id = uid;
                    cur_fields = u_fields;
                }
                Ok(Some((cur_id, cur_fields)))
            })
        }

        #[inline(never)]
        fn lower_window<'b>(
            &'b mut self,
            window: &'b datafusion::logical_expr::Window,
        ) -> LowerPlanFuture<'b> {
            Box::pin(async move {
                use datafusion::common::ScalarValue;
                use datafusion::logical_expr::expr::NullTreatment;
                use datafusion::logical_expr::{
                    WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition,
                };
                use velorix_core::view_plan::generic_dag::{
                    GenericDagAnalyticFuncV1, GenericDagOrderSpecV1, GenericDagWindowBoundV1,
                    GenericDagWindowExprV1, GenericDagWindowFrameUnitsV1, GenericDagWindowFrameV1,
                };
                use velorix_core::view_plan::{CanonicalI128V1, ScalarLiteralV1};

                fn scalar_to_literal(sv: &ScalarValue) -> Option<ScalarLiteralV1> {
                    Some(match sv {
                        ScalarValue::Null => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::Int64,
                        },
                        ScalarValue::Boolean(Some(v)) => ScalarLiteralV1::Boolean(*v),
                        ScalarValue::Boolean(None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::Boolean,
                        },
                        ScalarValue::Int8(Some(v)) => ScalarLiteralV1::Int8(*v),
                        ScalarValue::Int8(None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::Int8,
                        },
                        ScalarValue::Int16(Some(v)) => ScalarLiteralV1::Int16(*v),
                        ScalarValue::Int16(None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::Int16,
                        },
                        ScalarValue::Int32(Some(v)) => ScalarLiteralV1::Int32(*v),
                        ScalarValue::Int32(None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::Int32,
                        },
                        ScalarValue::Int64(Some(v)) => ScalarLiteralV1::Int64(*v),
                        ScalarValue::Int64(None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::Int64,
                        },
                        ScalarValue::UInt8(Some(v)) => ScalarLiteralV1::UInt8(*v),
                        ScalarValue::UInt8(None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::UInt8,
                        },
                        ScalarValue::UInt16(Some(v)) => ScalarLiteralV1::UInt16(*v),
                        ScalarValue::UInt16(None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::UInt16,
                        },
                        ScalarValue::UInt32(Some(v)) => ScalarLiteralV1::UInt32(*v),
                        ScalarValue::UInt32(None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::UInt32,
                        },
                        ScalarValue::UInt64(Some(v)) => ScalarLiteralV1::UInt64(*v),
                        ScalarValue::UInt64(None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::UInt64,
                        },
                        ScalarValue::Float32(Some(v)) => ScalarLiteralV1::Float32 {
                            canonical_bits: if *v == 0.0 {
                                0.0_f32.to_bits()
                            } else {
                                v.to_bits()
                            },
                        },
                        ScalarValue::Float32(None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::Float32,
                        },
                        ScalarValue::Float64(Some(v)) => ScalarLiteralV1::Float64 {
                            canonical_bits: if *v == 0.0 {
                                0.0_f64.to_bits()
                            } else {
                                v.to_bits()
                            },
                        },
                        ScalarValue::Float64(None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::Float64,
                        },
                        ScalarValue::Decimal128(Some(v), p, s) => ScalarLiteralV1::Decimal128 {
                            unscaled: CanonicalI128V1::new(*v),
                            precision: *p,
                            scale: *s,
                        },
                        ScalarValue::Decimal128(None, p, s) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::Decimal128 {
                                precision: *p,
                                scale: *s,
                            },
                        },
                        ScalarValue::Utf8(Some(v))
                        | ScalarValue::LargeUtf8(Some(v))
                        | ScalarValue::Utf8View(Some(v)) => {
                            ScalarLiteralV1::Utf8 { value: v.clone() }
                        }
                        ScalarValue::Utf8(None)
                        | ScalarValue::LargeUtf8(None)
                        | ScalarValue::Utf8View(None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::Utf8,
                        },
                        ScalarValue::Date32(Some(v)) => ScalarLiteralV1::Date32(*v),
                        ScalarValue::Date32(None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::Date32,
                        },
                        ScalarValue::TimestampNanosecond(Some(v), None) => {
                            ScalarLiteralV1::TimestampNanosecond(*v)
                        }
                        ScalarValue::TimestampNanosecond(None, None) => ScalarLiteralV1::Null {
                            data_type: RuntimeScalarTypeV1::TimestampNanosecond,
                        },
                        _ => return None,
                    })
                }

                fn bound_to_ir(
                    bound: &WindowFrameBound,
                    units: GenericDagWindowFrameUnitsV1,
                    is_start: bool,
                ) -> Option<GenericDagWindowBoundV1> {
                    fn scalar_to_u64_offset(
                        sv: &ScalarValue,
                        units: GenericDagWindowFrameUnitsV1,
                    ) -> Option<u64> {
                        match sv {
                            ScalarValue::UInt64(Some(v)) => Some(*v),
                            ScalarValue::Int64(Some(v)) if *v >= 0 => Some(*v as u64),
                            ScalarValue::Int32(Some(v)) if *v >= 0 => Some(*v as u64),
                            ScalarValue::Int16(Some(v)) if *v >= 0 => Some(*v as u64),
                            ScalarValue::Int8(Some(v)) if *v >= 0 => Some(*v as u64),
                            ScalarValue::IntervalDayTime(Some(dt))
                                if matches!(units, GenericDagWindowFrameUnitsV1::Range)
                                    && dt.days >= 0
                                    && dt.milliseconds >= 0 =>
                            {
                                let ns = i128::from(dt.days) * 86_400_000_000_000
                                    + i128::from(dt.milliseconds) * 1_000_000;
                                u64::try_from(ns).ok()
                            }
                            ScalarValue::IntervalMonthDayNano(Some(mdn))
                                if matches!(units, GenericDagWindowFrameUnitsV1::Range)
                                    && mdn.months == 0
                                    && mdn.days >= 0
                                    && mdn.nanoseconds >= 0 =>
                            {
                                let ns = i128::from(mdn.days) * 86_400_000_000_000
                                    + i128::from(mdn.nanoseconds);
                                u64::try_from(ns).ok()
                            }
                            _ => None,
                        }
                    }
                    let _ = is_start;
                    match bound {
                        WindowFrameBound::Preceding(sv) if sv.is_null() => {
                            Some(GenericDagWindowBoundV1::UnboundedPreceding)
                        }
                        WindowFrameBound::Following(sv) if sv.is_null() => {
                            Some(GenericDagWindowBoundV1::UnboundedFollowing)
                        }
                        WindowFrameBound::CurrentRow => Some(GenericDagWindowBoundV1::CurrentRow),
                        WindowFrameBound::Preceding(sv) => {
                            let offset = scalar_to_u64_offset(sv, units)?;
                            Some(GenericDagWindowBoundV1::Preceding { offset })
                        }
                        WindowFrameBound::Following(sv) => {
                            let offset = scalar_to_u64_offset(sv, units)?;
                            Some(GenericDagWindowBoundV1::Following { offset })
                        }
                    }
                }

                let Some((mut in_id, mut in_fields)) = self.lower(&window.input).await? else {
                    return Ok(None);
                };
                let orig_input_len = in_fields.len();
                let mut pre_items: Vec<String> =
                    in_fields.iter().map(|f| quote_sql_ident(&f.name)).collect();
                let add_expr_col = |expr: &Expr,
                                    tag: &str,
                                    input_schema: &datafusion::common::DFSchemaRef,
                                    base_fields: &[GenericDagFieldV1],
                                    pre_items: &mut Vec<String>|
                 -> Option<usize> {
                    if let Expr::Column(col) = expr {
                        if let Ok(ord) = input_schema.index_of_column(col) {
                            return Some(ord);
                        }
                    }
                    let rw = rewrite_expr_to_node_cols(expr, input_schema, base_fields)?;
                    let ast = expr_to_sql(&rw).ok()?;
                    let ord = pre_items.len();
                    pre_items.push(format!("{ast} AS \"__win_{tag}_{ord}\""));
                    Some(ord)
                };

                let mut ir_windows = Vec::with_capacity(window.window_expr.len());
                let input_df_schema = window.input.schema();
                let win_out_fields = window.schema.fields();
                if win_out_fields.len() != orig_input_len + window.window_expr.len() {
                    return Ok(None);
                }
                for (w_idx, expr) in window.window_expr.iter().enumerate() {
                    let inner = match expr {
                        Expr::Alias(a) => a.expr.as_ref(),
                        other => other,
                    };
                    let Expr::WindowFunction(wf) = inner else {
                        return Ok(None);
                    };
                    let ignore_nulls =
                        matches!(wf.params.null_treatment, Some(NullTreatment::IgnoreNulls));
                    if wf.params.distinct || wf.params.filter.is_some() {
                        return Ok(None);
                    }
                    let units = match wf.params.window_frame.units {
                        WindowFrameUnits::Rows => GenericDagWindowFrameUnitsV1::Rows,
                        WindowFrameUnits::Range => GenericDagWindowFrameUnitsV1::Range,
                        WindowFrameUnits::Groups => GenericDagWindowFrameUnitsV1::Groups,
                    };
                    let Some(start) = bound_to_ir(&wf.params.window_frame.start_bound, units, true)
                    else {
                        return Ok(None);
                    };
                    let Some(end) = bound_to_ir(&wf.params.window_frame.end_bound, units, false)
                    else {
                        return Ok(None);
                    };
                    let mut partition_by = Vec::with_capacity(wf.params.partition_by.len());
                    for pe in &wf.params.partition_by {
                        let Some(ord) =
                            add_expr_col(pe, "pb", input_df_schema, &in_fields, &mut pre_items)
                        else {
                            return Ok(None);
                        };
                        partition_by.push(ord);
                    }
                    let mut order_by = Vec::with_capacity(wf.params.order_by.len());
                    for oe in &wf.params.order_by {
                        let Some(ord) = add_expr_col(
                            &oe.expr,
                            "ob",
                            input_df_schema,
                            &in_fields,
                            &mut pre_items,
                        ) else {
                            return Ok(None);
                        };
                        order_by.push(GenericDagOrderSpecV1 {
                            ordinal: ord,
                            descending: !oe.asc,
                            nulls_first: oe.nulls_first,
                        });
                    }
                    let fname = match &wf.fun {
                        WindowFunctionDefinition::WindowUDF(w) => w.name().to_ascii_lowercase(),
                        WindowFunctionDefinition::AggregateUDF(a) => a.name().to_ascii_lowercase(),
                    };
                    if ignore_nulls
                        && !matches!(
                            fname.as_str(),
                            "lag" | "lead" | "first_value" | "last_value" | "nth_value"
                        )
                    {
                        return Ok(None);
                    }
                    let args = &wf.params.args;
                    let func = match fname.as_str() {
                        "row_number" => {
                            if !args.is_empty() {
                                return Ok(None);
                            }
                            GenericDagAnalyticFuncV1::RowNumber
                        }
                        "rank" => {
                            if !args.is_empty() {
                                return Ok(None);
                            }
                            GenericDagAnalyticFuncV1::Rank
                        }
                        "dense_rank" => {
                            if !args.is_empty() {
                                return Ok(None);
                            }
                            GenericDagAnalyticFuncV1::DenseRank
                        }
                        "ntile" => {
                            let [first] = args.as_slice() else {
                                return Ok(None);
                            };
                            let buckets = match first {
                                Expr::Literal(ScalarValue::Int64(Some(v)), _) if *v >= 1 => {
                                    *v as u64
                                }
                                Expr::Literal(ScalarValue::UInt64(Some(v)), _) if *v >= 1 => *v,
                                Expr::Literal(ScalarValue::Int32(Some(v)), _) if *v >= 1 => {
                                    *v as u64
                                }
                                _ => return Ok(None),
                            };
                            GenericDagAnalyticFuncV1::Ntile { buckets }
                        }
                        "percent_rank" => {
                            if !args.is_empty() {
                                return Ok(None);
                            }
                            GenericDagAnalyticFuncV1::PercentRank
                        }
                        "cume_dist" => {
                            if !args.is_empty() {
                                return Ok(None);
                            }
                            GenericDagAnalyticFuncV1::CumeDist
                        }
                        "lag" | "lead" => {
                            let Some(first) = args.first() else {
                                return Ok(None);
                            };
                            let Some(inp) = add_expr_col(
                                first,
                                "arg",
                                input_df_schema,
                                &in_fields,
                                &mut pre_items,
                            ) else {
                                return Ok(None);
                            };
                            let offset = match args.get(1) {
                                None => 1,
                                Some(Expr::Literal(ScalarValue::Int64(Some(v)), _)) if *v >= 0 => {
                                    *v as u64
                                }
                                Some(Expr::Literal(ScalarValue::UInt64(Some(v)), _)) => *v,
                                Some(Expr::Literal(ScalarValue::Int32(Some(v)), _)) if *v >= 0 => {
                                    *v as u64
                                }
                                _ => return Ok(None),
                            };
                            let default_value = match args.get(2) {
                                None => None,
                                Some(Expr::Literal(sv, _)) => {
                                    let Some(lit) = scalar_to_literal(sv) else {
                                        return Ok(None);
                                    };
                                    Some(lit)
                                }
                                Some(_) => return Ok(None),
                            };
                            if fname == "lag" {
                                GenericDagAnalyticFuncV1::Lag {
                                    input: inp,
                                    offset,
                                    default_value,
                                    ignore_nulls,
                                }
                            } else {
                                GenericDagAnalyticFuncV1::Lead {
                                    input: inp,
                                    offset,
                                    default_value,
                                    ignore_nulls,
                                }
                            }
                        }
                        "first_value" => {
                            let [first] = args.as_slice() else {
                                return Ok(None);
                            };
                            let Some(inp) = add_expr_col(
                                first,
                                "arg",
                                input_df_schema,
                                &in_fields,
                                &mut pre_items,
                            ) else {
                                return Ok(None);
                            };
                            GenericDagAnalyticFuncV1::FirstValue {
                                input: inp,
                                ignore_nulls,
                            }
                        }
                        "last_value" => {
                            let [first] = args.as_slice() else {
                                return Ok(None);
                            };
                            let Some(inp) = add_expr_col(
                                first,
                                "arg",
                                input_df_schema,
                                &in_fields,
                                &mut pre_items,
                            ) else {
                                return Ok(None);
                            };
                            GenericDagAnalyticFuncV1::LastValue {
                                input: inp,
                                ignore_nulls,
                            }
                        }
                        "nth_value" => {
                            let [first, second] = args.as_slice() else {
                                return Ok(None);
                            };
                            let Some(inp) = add_expr_col(
                                first,
                                "arg",
                                input_df_schema,
                                &in_fields,
                                &mut pre_items,
                            ) else {
                                return Ok(None);
                            };
                            let n = match second {
                                Expr::Literal(ScalarValue::Int64(Some(v)), _) if *v >= 1 => {
                                    *v as u64
                                }
                                Expr::Literal(ScalarValue::UInt64(Some(v)), _) if *v >= 1 => *v,
                                _ => return Ok(None),
                            };
                            GenericDagAnalyticFuncV1::NthValue {
                                input: inp,
                                n,
                                ignore_nulls,
                            }
                        }
                        "count" => {
                            let is_star = matches!(
                                args.as_slice(),
                                [Expr::Literal(ScalarValue::Int64(Some(1)), _)] | []
                            );
                            if is_star {
                                GenericDagAnalyticFuncV1::Count { input: None }
                            } else {
                                let [first] = args.as_slice() else {
                                    return Ok(None);
                                };
                                let Some(inp) = add_expr_col(
                                    first,
                                    "arg",
                                    input_df_schema,
                                    &in_fields,
                                    &mut pre_items,
                                ) else {
                                    return Ok(None);
                                };
                                GenericDagAnalyticFuncV1::Count { input: Some(inp) }
                            }
                        }
                        "sum" | "min" | "max" | "avg" => {
                            let [first] = args.as_slice() else {
                                return Ok(None);
                            };
                            let Some(inp) = add_expr_col(
                                first,
                                "arg",
                                input_df_schema,
                                &in_fields,
                                &mut pre_items,
                            ) else {
                                return Ok(None);
                            };
                            match fname.as_str() {
                                "sum" => GenericDagAnalyticFuncV1::Sum { input: inp },
                                "min" => GenericDagAnalyticFuncV1::Min { input: inp },
                                "max" => GenericDagAnalyticFuncV1::Max { input: inp },
                                "avg" => GenericDagAnalyticFuncV1::Avg { input: inp },
                                _ => unreachable!(),
                            }
                        }
                        _ => return Ok(None),
                    };
                    let out_f = &win_out_fields[orig_input_len + w_idx];
                    let Some(out_dt) = arrow_data_type_to_sql(out_f.data_type()) else {
                        return Ok(None);
                    };
                    ir_windows.push(GenericDagWindowExprV1 {
                        func,
                        partition_by,
                        order_by,
                        frame: GenericDagWindowFrameV1 { units, start, end },
                        output_type: out_dt,
                        nullable: out_f.is_nullable(),
                    });
                }

                let added_pre = pre_items.len() > orig_input_len;
                if added_pre {
                    let Some((proj_id, proj_fields)) = self
                        .emit_df_project(in_id, &in_fields, pre_items.join(", "))
                        .await?
                    else {
                        return Ok(None);
                    };
                    in_id = proj_id;
                    in_fields = proj_fields;
                }
                let mut out_specs: Vec<(String, SqlDataType, bool)> = in_fields
                    .iter()
                    .map(|f| (f.name.clone(), f.data_type.clone(), f.nullable))
                    .collect();
                for (w_idx, w) in ir_windows.iter().enumerate() {
                    out_specs.push((
                        win_out_fields[orig_input_len + w_idx].name().clone(),
                        w.output_type.clone(),
                        w.nullable,
                    ));
                }
                let win_id = self.fresh_id("win");
                let win_fields = self.make_unique_fields(&win_id, out_specs);
                self.nodes.push(GenericDagNodeV1 {
                    node_id: win_id.clone(),
                    fields: win_fields.clone(),
                    kind: GenericDagNodeKindV1::AnalyticWindow {
                        input: in_id,
                        windows: ir_windows,
                    },
                });
                if added_pre {
                    let mut keep_items: Vec<String> = win_fields[..orig_input_len]
                        .iter()
                        .map(|f| quote_sql_ident(&f.name))
                        .collect();
                    for f in &win_fields[win_fields.len() - window.window_expr.len()..] {
                        keep_items.push(quote_sql_ident(&f.name));
                    }
                    self.emit_df_project(win_id, &win_fields, keep_items.join(", "))
                        .await
                } else {
                    Ok(Some((win_id, win_fields)))
                }
            })
        }

        #[inline(never)]
        fn lower_empty_relation<'b>(
            &'b mut self,
            empty: &'b datafusion::logical_expr::EmptyRelation,
        ) -> LowerPlanFuture<'b> {
            Box::pin(async move {
                let vid = self.fresh_id("values");
                if empty.produce_one_row {
                    let specs = vec![("__empty_one".to_string(), SqlDataType::Int64, false)];
                    let fields = self.make_unique_fields(&vid, specs);
                    let one = TypedExprProgramV1 {
                        encoding_version: 1,
                        root: TypedExprNodeV1 {
                            result_type: RuntimeScalarTypeV1::Int64,
                            nullable: false,
                            kind: TypedExprKindV1::Literal {
                                value: velorix_core::view_plan::ScalarLiteralV1::Int64(1),
                            },
                        },
                    };
                    self.nodes.push(GenericDagNodeV1 {
                        node_id: vid.clone(),
                        fields: fields.clone(),
                        kind: GenericDagNodeKindV1::Values {
                            rows: vec![vec![one]],
                        },
                    });
                    Ok(Some((vid, fields)))
                } else {
                    let mut specs = Vec::with_capacity(empty.schema.fields().len());
                    for f in empty.schema.fields() {
                        let Some(sql_dt) = arrow_data_type_to_sql(f.data_type()) else {
                            return Ok(None);
                        };
                        specs.push((f.name().clone(), sql_dt, f.is_nullable()));
                    }
                    if specs.is_empty() {
                        specs.push(("__empty_col".to_string(), SqlDataType::Int64, true));
                    }
                    let fields = self.make_unique_fields(&vid, specs);
                    self.nodes.push(GenericDagNodeV1 {
                        node_id: vid.clone(),
                        fields: fields.clone(),
                        kind: GenericDagNodeKindV1::Values { rows: Vec::new() },
                    });
                    Ok(Some((vid, fields)))
                }
            })
        }

        #[inline(never)]
        fn lower_values<'b>(
            &'b mut self,
            values: &'b datafusion::logical_expr::Values,
        ) -> LowerPlanFuture<'b> {
            Box::pin(async move {
                if values.values.is_empty() {
                    return Ok(None);
                }
                let mut specs = Vec::with_capacity(values.schema.fields().len());
                for f in values.schema.fields() {
                    let Some(sql_dt) = arrow_data_type_to_sql(f.data_type()) else {
                        return Ok(None);
                    };
                    specs.push((f.name().clone(), sql_dt, f.is_nullable()));
                }
                let mut branch_outputs = Vec::with_capacity(values.values.len());
                for row_exprs in &values.values {
                    let dummy_id = self.fresh_id("values");
                    let dummy_fields = self.make_unique_fields(
                        &dummy_id,
                        vec![("__val_one".to_string(), SqlDataType::Int64, false)],
                    );
                    let one = TypedExprProgramV1 {
                        encoding_version: 1,
                        root: TypedExprNodeV1 {
                            result_type: RuntimeScalarTypeV1::Int64,
                            nullable: false,
                            kind: TypedExprKindV1::Literal {
                                value: velorix_core::view_plan::ScalarLiteralV1::Int64(1),
                            },
                        },
                    };
                    self.nodes.push(GenericDagNodeV1 {
                        node_id: dummy_id.clone(),
                        fields: dummy_fields.clone(),
                        kind: GenericDagNodeKindV1::Values {
                            rows: vec![vec![one]],
                        },
                    });
                    let mut proj_items = Vec::with_capacity(row_exprs.len());
                    for (e, (name, _, _)) in row_exprs.iter().zip(&specs) {
                        let Ok(ast) = expr_to_sql(e) else {
                            return Ok(None);
                        };
                        proj_items.push(format!("{ast} AS {}", quote_sql_ident(name)));
                    }
                    let Some(proj) = self
                        .emit_df_project(dummy_id, &dummy_fields, proj_items.join(", "))
                        .await?
                    else {
                        return Ok(None);
                    };
                    branch_outputs.push(proj);
                }
                let (mut cur_id, mut cur_fields) = branch_outputs.remove(0);
                for (b_id, b_fields) in branch_outputs {
                    let uid = self.fresh_id("union");
                    let u_specs = cur_fields
                        .iter()
                        .zip(&b_fields)
                        .map(|(l, r)| {
                            (
                                l.name.clone(),
                                l.data_type.clone(),
                                l.nullable || r.nullable,
                            )
                        })
                        .collect();
                    let u_fields = self.make_unique_fields(&uid, u_specs);
                    self.nodes.push(GenericDagNodeV1 {
                        node_id: uid.clone(),
                        fields: u_fields.clone(),
                        kind: GenericDagNodeKindV1::UnionAll {
                            inputs: vec![cur_id, b_id],
                        },
                    });
                    cur_id = uid;
                    cur_fields = u_fields;
                }
                Ok(Some((cur_id, cur_fields)))
            })
        }

        #[inline(never)]
        fn lower_distinct_on<'b>(
            &'b mut self,
            on: &'b datafusion::logical_expr::DistinctOn,
        ) -> LowerPlanFuture<'b> {
            Box::pin(async move {
                use velorix_core::view_plan::generic_dag::{
                    GenericDagAnalyticFuncV1, GenericDagOrderSpecV1, GenericDagWindowBoundV1,
                    GenericDagWindowExprV1, GenericDagWindowFrameUnitsV1, GenericDagWindowFrameV1,
                };
                let Some((mut in_id, mut in_fields)) = self.lower(&on.input).await? else {
                    return Ok(None);
                };
                let mut pre_items: Vec<String> =
                    in_fields.iter().map(|f| quote_sql_ident(&f.name)).collect();
                let mut add_col = |expr: &Expr, tag: &str| -> Option<usize> {
                    if let Expr::Column(c) = expr {
                        if let Ok(ord) = on.input.schema().index_of_column(c) {
                            return Some(ord);
                        }
                    }
                    let rw = rewrite_expr_to_node_cols(expr, on.input.schema(), &in_fields)?;
                    let ast = expr_to_sql(&rw).ok()?;
                    let ord = pre_items.len();
                    pre_items.push(format!("{ast} AS \"__don_{tag}_{ord}\""));
                    Some(ord)
                };
                let mut partition_by = Vec::with_capacity(on.on_expr.len());
                for e in &on.on_expr {
                    let Some(ord) = add_col(e, "pb") else {
                        return Ok(None);
                    };
                    partition_by.push(ord);
                }
                let sort_exprs = on.sort_expr.as_deref().unwrap_or(&[]);
                let mut order_by = Vec::with_capacity(sort_exprs.len());
                for se in sort_exprs {
                    let Some(ord) = add_col(&se.expr, "ob") else {
                        return Ok(None);
                    };
                    order_by.push(GenericDagOrderSpecV1 {
                        ordinal: ord,
                        descending: !se.asc,
                        nulls_first: se.nulls_first,
                    });
                }
                let mut select_ordinals = Vec::with_capacity(on.select_expr.len());
                for e in &on.select_expr {
                    let Some(ord) = add_col(e, "sel") else {
                        return Ok(None);
                    };
                    select_ordinals.push(ord);
                }
                if pre_items.len() > in_fields.len() {
                    let prev_id = in_id.clone();
                    let Some((pid, pf)) = self
                        .emit_df_project(in_id, &in_fields, pre_items.join(", "))
                        .await?
                    else {
                        return Ok(None);
                    };
                    self.propagate_ungated(&prev_id, &pid, &pf);
                    in_id = pid;
                    in_fields = pf;
                }
                let win_id = self.fresh_id("win");
                let rn_name = format!("__velorix_don_rn_{}", self.next_id);
                let mut w_specs: Vec<(String, SqlDataType, bool)> = in_fields
                    .iter()
                    .map(|f| (f.name.clone(), f.data_type.clone(), f.nullable))
                    .collect();
                w_specs.push((rn_name.clone(), SqlDataType::UInt64, false));
                let w_fields = self.make_unique_fields(&win_id, w_specs);
                self.nodes.push(GenericDagNodeV1 {
                    node_id: win_id.clone(),
                    fields: w_fields.clone(),
                    kind: GenericDagNodeKindV1::AnalyticWindow {
                        input: in_id,
                        windows: vec![GenericDagWindowExprV1 {
                            func: GenericDagAnalyticFuncV1::RowNumber,
                            partition_by,
                            order_by,
                            frame: GenericDagWindowFrameV1 {
                                units: GenericDagWindowFrameUnitsV1::Rows,
                                start: GenericDagWindowBoundV1::UnboundedPreceding,
                                end: GenericDagWindowBoundV1::CurrentRow,
                            },
                            output_type: SqlDataType::UInt64,
                            nullable: false,
                        }],
                    },
                });
                let Some((fid, ff)) = self
                    .emit_df_filter(win_id, w_fields, format!("\"{rn_name}\" = 1"))
                    .await?
                else {
                    return Ok(None);
                };
                let proj_items: Vec<String> = select_ordinals
                    .iter()
                    .zip(on.schema.fields())
                    .map(|(&ord, out_f)| {
                        format!(
                            "{} AS {}",
                            quote_sql_ident(&ff[ord].name),
                            quote_sql_ident(out_f.name())
                        )
                    })
                    .collect();
                self.emit_df_project(fid, &ff, proj_items.join(", ")).await
            })
        }

        #[inline(never)]
        fn lower_limit<'b>(
            &'b mut self,
            limit: &'b datafusion::logical_expr::Limit,
        ) -> LowerPlanFuture<'b> {
            Box::pin(async move {
                use datafusion::common::ScalarValue;
                use velorix_core::view_plan::generic_dag::{
                    GenericDagAnalyticFuncV1, GenericDagOrderSpecV1, GenericDagWindowBoundV1,
                    GenericDagWindowExprV1, GenericDagWindowFrameUnitsV1, GenericDagWindowFrameV1,
                };
                let skip: u64 = match limit.skip.as_deref() {
                    None => 0,
                    Some(Expr::Literal(ScalarValue::Int64(Some(v)), _)) if *v >= 0 => *v as u64,
                    Some(Expr::Literal(ScalarValue::UInt64(Some(v)), _)) => *v,
                    Some(Expr::Literal(ScalarValue::Int32(Some(v)), _)) if *v >= 0 => *v as u64,
                    _ => return Ok(None),
                };
                let fetch: Option<u64> = match limit.fetch.as_deref() {
                    None => None,
                    Some(Expr::Literal(ScalarValue::Int64(Some(v)), _)) if *v >= 0 => {
                        Some(*v as u64)
                    }
                    Some(Expr::Literal(ScalarValue::UInt64(Some(v)), _)) => Some(*v),
                    Some(Expr::Literal(ScalarValue::Int32(Some(v)), _)) if *v >= 0 => {
                        Some(*v as u64)
                    }
                    _ => return Ok(None),
                };
                if fetch == Some(0) {
                    // An empty result does not excuse invalid IN bindings.
                    // Validate in isolation: retaining the input under a
                    // false filter would still evaluate dead probes on ingest.
                    if self.has_in_subquery {
                        let input = match limit.input.as_ref() {
                            LogicalPlan::Sort(sort) if sort.fetch.is_none() => sort.input.as_ref(),
                            input => input,
                        };
                        let mut validation = Self::new(
                            self.reg_catalogs,
                            self.window_sources,
                            self.policy,
                            true,
                            self.correction_horizon_ns,
                        );
                        if validation.lower(input).await?.is_none() {
                            return Ok(None);
                        }
                    }
                    let vid = self.fresh_id("values");
                    let mut specs = Vec::with_capacity(limit.input.schema().fields().len());
                    for f in limit.input.schema().fields() {
                        let Some(sql_dt) = arrow_data_type_to_sql(f.data_type()) else {
                            return Ok(None);
                        };
                        specs.push((f.name().clone(), sql_dt, f.is_nullable()));
                    }
                    let fields = self.make_unique_fields(&vid, specs);
                    self.nodes.push(GenericDagNodeV1 {
                        node_id: vid.clone(),
                        fields: fields.clone(),
                        kind: GenericDagNodeKindV1::Values { rows: Vec::new() },
                    });
                    return Ok(Some((vid, fields)));
                }
                let mut cur_input = limit.input.as_ref();
                while let LogicalPlan::SubqueryAlias(a) = cur_input {
                    cur_input = a.input.as_ref();
                }
                let (mut in_id, mut in_fields, orig_len, order_by) =
                    if let LogicalPlan::Sort(sort) = cur_input {
                        let Some((iid, ifields)) = self.lower(&sort.input).await? else {
                            return Ok(None);
                        };
                        let orig = ifields.len();
                        let mut pre_items: Vec<String> =
                            ifields.iter().map(|f| quote_sql_ident(&f.name)).collect();
                        let mut obs = Vec::with_capacity(sort.expr.len());
                        for se in &sort.expr {
                            let ord = if let Expr::Column(c) = &se.expr {
                                if let Ok(o) = sort.input.schema().index_of_column(c) {
                                    o
                                } else {
                                    return Ok(None);
                                }
                            } else {
                                let Some(rw) = rewrite_expr_to_node_cols(
                                    &se.expr,
                                    sort.input.schema(),
                                    &ifields,
                                ) else {
                                    return Ok(None);
                                };
                                let Ok(ast) = expr_to_sql(&rw) else {
                                    return Ok(None);
                                };
                                let o = pre_items.len();
                                pre_items.push(format!("{ast} AS \"__lim_ob_{o}\""));
                                o
                            };
                            obs.push(GenericDagOrderSpecV1 {
                                ordinal: ord,
                                descending: !se.asc,
                                nulls_first: se.nulls_first,
                            });
                        }
                        let (fid, ffields) = if pre_items.len() > orig {
                            let Some(res) = self
                                .emit_df_project(iid, &ifields, pre_items.join(", "))
                                .await?
                            else {
                                return Ok(None);
                            };
                            res
                        } else {
                            (iid, ifields)
                        };
                        (fid, ffields, orig, obs)
                    } else {
                        let Some((iid, ifields)) = self.lower(cur_input).await? else {
                            return Ok(None);
                        };
                        let orig = ifields.len();
                        let obs: Vec<GenericDagOrderSpecV1> = (0..orig)
                            .map(|o| GenericDagOrderSpecV1 {
                                ordinal: o,
                                descending: false,
                                nulls_first: false,
                            })
                            .collect();
                        (iid, ifields, orig, obs)
                    };
                let win_id = self.fresh_id("win");
                let rn_name = format!("__velorix_lim_rn_{}", self.next_id);
                let mut w_specs: Vec<(String, SqlDataType, bool)> = in_fields
                    .iter()
                    .map(|f| (f.name.clone(), f.data_type.clone(), f.nullable))
                    .collect();
                w_specs.push((rn_name.clone(), SqlDataType::UInt64, false));
                let w_fields = self.make_unique_fields(&win_id, w_specs);
                self.nodes.push(GenericDagNodeV1 {
                    node_id: win_id.clone(),
                    fields: w_fields.clone(),
                    kind: GenericDagNodeKindV1::AnalyticWindow {
                        input: in_id,
                        windows: vec![GenericDagWindowExprV1 {
                            func: GenericDagAnalyticFuncV1::RowNumber,
                            partition_by: Vec::new(),
                            order_by,
                            frame: GenericDagWindowFrameV1 {
                                units: GenericDagWindowFrameUnitsV1::Rows,
                                start: GenericDagWindowBoundV1::UnboundedPreceding,
                                end: GenericDagWindowBoundV1::CurrentRow,
                            },
                            output_type: SqlDataType::UInt64,
                            nullable: false,
                        }],
                    },
                });
                let pred = match fetch {
                    Some(f) => {
                        let end = skip.saturating_add(f);
                        format!("\"{rn_name}\" > {skip} AND \"{rn_name}\" <= {end}")
                    }
                    None => format!("\"{rn_name}\" > {skip}"),
                };
                let Some((fid, ff)) = self.emit_df_filter(win_id, w_fields, pred).await? else {
                    return Ok(None);
                };
                in_id = fid;
                in_fields = ff;
                let keep_items: Vec<String> = in_fields[..orig_len]
                    .iter()
                    .map(|f| quote_sql_ident(&f.name))
                    .collect();
                self.emit_df_project(in_id, &in_fields, keep_items.join(", "))
                    .await
            })
        }
    }

    fn is_numeric_scalar_type(rt: RuntimeScalarTypeV1) -> bool {
        matches!(
            rt,
            RuntimeScalarTypeV1::Int8
                | RuntimeScalarTypeV1::Int16
                | RuntimeScalarTypeV1::Int32
                | RuntimeScalarTypeV1::Int64
                | RuntimeScalarTypeV1::UInt8
                | RuntimeScalarTypeV1::UInt16
                | RuntimeScalarTypeV1::UInt32
                | RuntimeScalarTypeV1::UInt64
                | RuntimeScalarTypeV1::Float32
                | RuntimeScalarTypeV1::Float64
                | RuntimeScalarTypeV1::Decimal128 { .. }
        )
    }

    // The helper projection runs for every left delta. Only a column or
    // literal can be moved out of a lazy branch without evaluating new work.
    // The first WHEN, left Boolean operand and first COALESCE argument are
    // unconditional; do not reject a computed probe merely for having siblings.
    fn guards_computed_in_probe(expr: &Expr) -> bool {
        use datafusion::logical_expr::Operator;

        fn has_computed_probe(branch: &Expr) -> bool {
            let mut found = false;
            let traversal = branch.apply(|e| {
                if matches!(e, Expr::InSubquery(sq)
                    if !matches!(sq.expr.as_ref(), Expr::Column(_) | Expr::Literal(..)))
                {
                    found = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            });
            traversal.is_err() || found
        }

        match expr {
            Expr::Case(case) => {
                case.when_then_expr
                    .iter()
                    .enumerate()
                    .any(|(i, (when, then))| {
                        (i != 0 && has_computed_probe(when)) || has_computed_probe(then)
                    })
                    || case.else_expr.as_deref().is_some_and(has_computed_probe)
            }
            Expr::BinaryExpr(b) if matches!(b.op, Operator::And | Operator::Or) => {
                has_computed_probe(&b.right)
            }
            Expr::ScalarFunction(f) if f.func.short_circuits() => {
                f.args.iter().skip(1).any(has_computed_probe)
            }
            _ => false,
        }
    }

    fn expr_contains_subquery(expr: &Expr) -> bool {
        let mut found = false;
        let _ = expr.apply(|e| {
            if matches!(
                e,
                Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_)
            ) {
                found = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        found
    }

    fn expand_grouping_set(gs: &datafusion::logical_expr::GroupingSet) -> Option<Vec<Vec<Expr>>> {
        use datafusion::logical_expr::GroupingSet;
        match gs {
            GroupingSet::Rollup(exprs) => {
                if exprs.len() > 63 {
                    return None;
                }
                let mut sets = Vec::with_capacity(exprs.len() + 1);
                for k in (0..=exprs.len()).rev() {
                    sets.push(exprs[..k].to_vec());
                }
                Some(sets)
            }
            GroupingSet::Cube(exprs) => {
                if exprs.len() > 6 {
                    return None;
                }
                let total = 1usize << exprs.len();
                let mut sets = Vec::with_capacity(total);
                for mask in (0..total).rev() {
                    let mut set = Vec::new();
                    for (i, e) in exprs.iter().enumerate() {
                        if (mask & (1 << i)) != 0 {
                            set.push(e.clone());
                        }
                    }
                    sets.push(set);
                }
                Some(sets)
            }
            GroupingSet::GroupingSets(sets) => {
                if sets.len() > 64 {
                    return None;
                }
                Some(sets.clone())
            }
        }
    }

    fn arrow_type_to_sql_cast(dt: &arrow::datatypes::DataType) -> Option<String> {
        use arrow::datatypes::{DataType, TimeUnit};
        Some(match dt {
            DataType::Boolean => "BOOLEAN".into(),
            DataType::Int8 => "TINYINT".into(),
            DataType::Int16 => "SMALLINT".into(),
            DataType::Int32 => "INT".into(),
            DataType::Int64 => "BIGINT".into(),
            DataType::UInt8 => "TINYINT UNSIGNED".into(),
            DataType::UInt16 => "SMALLINT UNSIGNED".into(),
            DataType::UInt32 => "INT UNSIGNED".into(),
            DataType::UInt64 => "BIGINT UNSIGNED".into(),
            DataType::Float32 => "FLOAT".into(),
            DataType::Float64 => "DOUBLE".into(),
            DataType::Decimal128(p, s) => format!("DECIMAL({p}, {s})"),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "VARCHAR".into(),
            DataType::Date32 | DataType::Date64 => "DATE".into(),
            DataType::Time32(_) | DataType::Time64(_) => "TIME".into(),
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "BYTEA".into(),
            DataType::Timestamp(
                TimeUnit::Second
                | TimeUnit::Millisecond
                | TimeUnit::Microsecond
                | TimeUnit::Nanosecond,
                None,
            ) => "TIMESTAMP".into(),
            DataType::Timestamp(_, Some(_)) => "TIMESTAMPTZ".into(),
            _ => return None,
        })
    }

    // Only detach a terminal, non-truncating sort. A sort below LIMIT must
    // still drive row-number selection in lower_limit; internal sorts are
    // never silently stripped by the recursive lowering or optimizer retry.
    let (body, output_sort) = match &df_plan {
        LogicalPlan::Sort(sort) if sort.fetch.is_none() => (sort.input.as_ref(), Some(sort)),
        LogicalPlan::Sort(_) => return Ok(None),
        LogicalPlan::Limit(limit) => match limit.input.as_ref() {
            LogicalPlan::Sort(sort) if sort.fetch.is_none() => (&df_plan, Some(sort)),
            LogicalPlan::Sort(_) => return Ok(None),
            _ => (&df_plan, None),
        },
        _ => (&df_plan, None),
    };
    let mut chosen_plan = body.clone();
    let mut builder = Builder::new(
        &reg_catalogs,
        &window_sources,
        policy,
        has_in_subquery,
        correction_horizon_ns,
    );
    let mut lowered = if let Some(projection_sql) = list_projection.as_ref() {
        // Keep the SQL-to-expression binding verifiable without DataFusion's
        // unparser. Only the original, unoptimized direct scan is admissible.
        let LogicalPlan::Projection(project) = &chosen_plan else {
            return Ok(None);
        };
        let Some(compiled) = bound_project else {
            return Ok(None);
        };
        let input = if compiled.expands_rows() {
            // Both the original, guarded SQL and its bound projection must
            // describe one expansion. Do not lower an arbitrary Unnest node.
            let Ok(source) = unnest_source(project.input.as_ref()) else {
                return Ok(None);
            };
            source
        } else {
            project.input.as_ref()
        };
        let source = match input {
            LogicalPlan::SubqueryAlias(alias) => alias.input.as_ref(),
            other => other,
        };
        let LogicalPlan::TableScan(scan) = source else {
            return Ok(None);
        };
        if scan.fetch.is_some() || !scan.filters.is_empty() || scan.projection.is_some() {
            return Ok(None);
        }
        let Some((id, fields)) = builder.lower_table_scan(scan).await? else {
            return Ok(None);
        };
        let Some(schema) = node_arrow_schema(&fields) else {
            return Ok(None);
        };
        if schema.fields() != scan.source.schema().fields()
            || schema.fields() != compiled.input_schema().fields()
        {
            return Ok(None);
        }
        let Some((root, outputs)) =
            builder.emit_compiled_df_project(id, projection_sql.clone(), &compiled)
        else {
            return Ok(None);
        };
        let Some(output_schema) = node_arrow_schema(&outputs) else {
            return Ok(None);
        };
        if output_schema.fields().len() != project.schema.fields().len()
            || output_schema
                .fields()
                .iter()
                .zip(project.schema.fields())
                .any(|(a, b)| {
                    a.data_type() != b.data_type()
                        || (compiled.expands_rows()
                            && (a.name() != b.name() || a.is_nullable() != b.is_nullable()))
                })
        {
            return Ok(None);
        }
        Some((root, outputs))
    } else {
        builder.lower(&chosen_plan).await?
    };
    if lowered.is_none() && list_projection.is_none() && !has_in_subquery {
        // Retry on DataFusion's optimized logical plan to unlock decorrelated
        // subqueries (EXISTS / NOT EXISTS / scalar subqueries),
        // INTERSECT / EXCEPT, and single-distinct aggregates
        // (COUNT/SUM/AVG(DISTINCT x)) through existing incremental operators.
        if let Ok(opt_plan) = ctx.state().optimize(body) {
            let mut opt_builder = Builder::new(
                &reg_catalogs,
                &window_sources,
                policy,
                false,
                correction_horizon_ns,
            );
            if let Some(res) = opt_builder.lower(&opt_plan).await? {
                chosen_plan = opt_plan;
                builder = opt_builder;
                lowered = Some(res);
            }
        }
    }
    let Some((mut root_id, root_fields)) = lowered else {
        return Ok(None);
    };
    if !builder.watermark_sources.is_empty() {
        if builder.ungated_window_nodes.contains_key(&root_id) {
            let Some(window_end_ordinal) = Builder::find_window_end_ordinal(&root_fields) else {
                return Ok(None);
            };
            let gate_id = builder.fresh_id("wm_gate");
            let gate_fields = builder.make_unique_fields_with_physical(
                &gate_id,
                root_fields
                    .iter()
                    .map(|f| {
                        (
                            f.name.clone(),
                            f.data_type.clone(),
                            f.nullable,
                            f.physical_arrow_type.clone(),
                        )
                    })
                    .collect(),
            );
            builder.nodes.push(GenericDagNodeV1 {
                node_id: gate_id.clone(),
                fields: gate_fields,
                kind: GenericDagNodeKindV1::WatermarkGate {
                    input: root_id,
                    window_end_ordinal,
                    watermark_sources: builder.watermark_sources.iter().cloned().collect(),
                    lateness_allowance_ns: 0,
                    correction_horizon_ns,
                },
            });
            builder.emitted_watermark_gate = true;
            root_id = gate_id;
        } else if !builder.emitted_watermark_gate {
            return Ok(None);
        }
        // Fail-closed: verify no EventTimeWindowAssign is reachable from root_id
        // without crossing a WatermarkGate.
        let node_map: BTreeMap<&str, &GenericDagNodeV1> = builder
            .nodes
            .iter()
            .map(|n| (n.node_id.as_str(), n))
            .collect();
        let mut stack: Vec<&str> = vec![root_id.as_str()];
        let mut seen: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
        while let Some(id) = stack.pop() {
            if !seen.insert(id) {
                continue;
            }
            if builder.windowed_nodes.contains(id) {
                return Ok(None);
            }
            let Some(node) = node_map.get(id) else {
                continue;
            };
            match &node.kind {
                GenericDagNodeKindV1::WatermarkGate { .. }
                | GenericDagNodeKindV1::Scan { .. }
                | GenericDagNodeKindV1::Values { .. } => {}
                GenericDagNodeKindV1::Filter { input, .. }
                | GenericDagNodeKindV1::Project { input, .. }
                | GenericDagNodeKindV1::DataFusionFilter { input, .. }
                | GenericDagNodeKindV1::DataFusionProject { input, .. }
                | GenericDagNodeKindV1::Aggregate { input, .. }
                | GenericDagNodeKindV1::AnalyticWindow { input, .. }
                | GenericDagNodeKindV1::EventTimeWindowAssign { input, .. }
                | GenericDagNodeKindV1::Output { input } => stack.push(input.as_str()),
                GenericDagNodeKindV1::Join { left, right, .. } => {
                    stack.push(left.as_str());
                    stack.push(right.as_str());
                }
                GenericDagNodeKindV1::UnionAll { inputs } => {
                    for i in inputs {
                        stack.push(i.as_str());
                    }
                }
            }
        }
    } else if correction_horizon_ns.is_some() {
        return Ok(None);
    }
    let out_id = builder.fresh_id("output");
    let out_columns: Vec<ColumnSchema> = chosen_plan
        .schema()
        .fields()
        .iter()
        .zip(&root_fields)
        .map(|(df_f, node_f)| ColumnSchema {
            name: if list_projection.is_some() {
                node_f.name.clone()
            } else {
                df_f.name().clone()
            },
            data_type: node_f.data_type.clone(),
            nullable: node_f.nullable,
        })
        .collect();
    if out_columns
        .iter()
        .any(|c| c.name.to_ascii_lowercase().starts_with("__velorix_"))
    {
        return Ok(None);
    }
    // Observe lowering separately from core's SQL shape restrictions. No
    // test or production path skips binding the original SQL on admission.
    #[cfg(test)]
    if let Some(nodes) = lowered_nodes {
        nodes.clone_from(&builder.nodes);
    }
    let Ok(output_order) = bind_output_order(sql, &out_columns) else {
        return Ok(None);
    };
    if let Some(sort) = output_sort {
        // Core rebinds these keys from SQL on restore. Require agreement with
        // DF's resolved ordinals, direction and null placement before admission.
        if sort.expr.len() != output_order.len()
            || output_order.is_empty()
            || sort.input.schema().fields().len() != out_columns.len()
        {
            return Ok(None);
        }
        for (expr, key) in sort.expr.iter().zip(&output_order) {
            let Expr::Column(column) = &expr.expr else {
                return Ok(None);
            };
            let Ok(index) = sort.input.schema().index_of_column(column) else {
                return Ok(None);
            };
            if sort.input.schema().field(index).name() != &key.column
                || out_columns[index].name != key.column
                || expr.asc == key.descending
                || expr.nulls_first != key.nulls_first
            {
                return Ok(None);
            }
        }
    }
    let out_fields = builder.make_unique_fields_with_physical(
        &out_id,
        out_columns
            .iter()
            .zip(&root_fields)
            .map(|(c, node_f)| {
                (
                    c.name.clone(),
                    c.data_type.clone(),
                    c.nullable,
                    node_f.physical_arrow_type.clone(),
                )
            })
            .collect(),
    );
    builder.nodes.push(GenericDagNodeV1 {
        node_id: out_id.clone(),
        fields: out_fields,
        kind: GenericDagNodeKindV1::Output { input: root_id },
    });
    let schema_fingerprint = stable_bytes_hash(&serde_json::to_vec(&out_columns).map_err(|e| {
        StandingProgramRuntimeError::ExternalRuntime {
            reason: e.to_string(),
        }
    })?);
    let output_schema = RelationSchema {
        relation_id: view_id.to_string(),
        relation_name: view_id.to_string(),
        relation_version: "v1".to_string(),
        schema_fingerprint,
        columns: out_columns,
        primary_key: Vec::new(),
    };
    let generic = GenericDagPlanV1 {
        schema_version: 1,
        view_sql: sql.to_string(),
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_relations: builder
            .input_relations
            .into_iter()
            .map(|r| LogicalPlanRelationRef {
                relation_id: r.relation_id,
                relation_name: r.relation_name,
                relation_version: r.relation_version,
                schema_fingerprint: r.schema_fingerprint,
            })
            .collect(),
        output_schema,
        output_order,
        output_node_id: out_id,
        nodes: builder.nodes,
    };
    let logical = build_native_dag_logical_plan(generic, catalogs.to_vec()).map_err(|e| {
        StandingProgramRuntimeError::ExternalRuntime {
            reason: e.to_string(),
        }
    })?;
    Ok(Some(logical))
}

impl DataFusionStatelessRuntime {
    /// Converts committed materialized Arrow `RecordBatch` output into a
    /// [`velorix_core::delta::DeltaBatch`] (weight `+1` per row) for REST JSON
    /// serving and checkpoint publication.
    fn delta_from_batches(
        batches: &[RecordBatch],
    ) -> Result<
        velorix_core::delta::DeltaBatch,
        velorix_core::standing_program::StandingProgramRuntimeError,
    > {
        use velorix_core::delta::{DeltaBatch, DeltaKey, DeltaRecord, DeltaValue};

        let mut records = Vec::new();
        for batch in batches {
            let schema = batch.schema();
            for row in 0..batch.num_rows() {
                let mut fields = serde_json::Map::new();
                for (col_idx, field) in schema.fields().iter().enumerate() {
                    let value = arrow_scalar_value_to_json(batch.column(col_idx).as_ref(), row)?;
                    fields.insert(field.name().clone(), value);
                }
                records.push(DeltaRecord {
                    key: DeltaKey::from_json(serde_json::Value::Null),
                    value: DeltaValue::from_json(serde_json::Value::Object(fields)),
                    weight: 1,
                });
            }
        }
        Ok(DeltaBatch::from_records(records))
    }

    pub fn materialized_delta(
        &self,
    ) -> Result<
        velorix_core::delta::DeltaBatch,
        velorix_core::standing_program::StandingProgramRuntimeError,
    > {
        Self::delta_from_batches(&self.output_batches)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Int64Array, ListArray, StringArray, StringViewArray};
    use arrow::datatypes::{DataType, Field, Schema};

    fn projection_catalog(
        name: &str,
        list: bool,
    ) -> velorix_core::relation::VelorixRelationCatalogV1 {
        use velorix_core::relation::*;
        let column = |name: &str, ordinal, semantic_role| RelationColumnV1 {
            column_id: name.into(),
            name: name.into(),
            ordinal,
            logical_type: VelorixLogicalTypeV1::Int64,
            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
            nullable: false,
            semantic_role,
        };
        let mut value = column("items", 0, RelationSemanticRoleV1::Value);
        if list {
            value.logical_type = VelorixLogicalTypeV1::Array {
                element_type: Box::new(VelorixLogicalTypeV1::Int64),
            };
            value.physical_arrow_type = ArrowPhysicalTypeV1::List {
                element_type: Box::new(ArrowPhysicalTypeV1::Int64),
            };
        }
        VelorixRelationCatalogV1::from_relation_schema(
            VelorixRelationSchemaV1 {
                relation_id: name.into(),
                relation_name: name.into(),
                relation_version: "v1".into(),
                columns: vec![value, column("weight", 1, RelationSemanticRoleV1::Weight)],
                primary_key_column_ids: vec![],
                weight_column_id: "weight".into(),
                allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
                event_time_column_id: None,
            },
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn in_subqueries_bind_nullable_marks_without_leaking_or_shadowing_fields() {
        use velorix_core::view_contract::SqlDataType;
        use velorix_core::view_plan::generic_dag::{
            GenericDagJoinKindV1, GenericDagNodeKindV1 as Kind,
        };
        use velorix_core::view_plan::VelorixLogicalViewExecutionV1;

        let catalogs = [
            projection_catalog("src", false),
            projection_catalog("rhs", false),
        ];
        let sql = r#"SELECT l."a""b" AS "kept""name", l.__sq_mark_0,
                     l."a""b" IN (SELECT r.items AS "r""key" FROM rhs r WHERE r.items > 0) AS "Is""In",
                     l.__sq_mark_0 NOT IN (SELECT items FROM rhs) AS absent
                     FROM (SELECT items AS "a""b", items + 1 AS __sq_mark_0 FROM src) l
                     WHERE (l.__sq_mark_0 NOT IN (SELECT items FROM rhs)) IS NULL
                        OR l."a""b" IN (SELECT items FROM rhs)"#;
        let logical =
            try_plan_datafusion_generic_dag_view(sql, &catalogs, "out", Default::default())
                .await
                .unwrap()
                .unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected a native IN-mark DAG");
        };
        assert_eq!(plan.input_relations.len(), 2);
        let columns = &plan.output_schema.columns;
        assert_eq!(
            columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            ["kept\"name", "__sq_mark_0", "Is\"In", "absent"]
        );
        assert_eq!(columns[1].data_type, SqlDataType::Int64);
        assert!(columns[2..]
            .iter()
            .all(|c| c.data_type == SqlDataType::Bool && c.nullable));

        let node = |id: &str| plan.nodes.iter().find(|n| n.node_id == id).unwrap();
        let mut keys = Vec::new();
        let mut marks = Vec::new();
        let mut saw_rhs_filter = false;
        let mut saw_where = false;
        for n in &plan.nodes {
            match &n.kind {
                Kind::Join {
                    left,
                    right,
                    join_kind,
                    left_keys,
                    right_keys,
                    filter_sql,
                    filter_backend_id,
                } => {
                    assert_eq!(*join_kind, GenericDagJoinKindV1::LeftInMark);
                    assert!(filter_sql.is_none() && filter_backend_id.is_none());
                    assert_eq!(left_keys.len(), 1);
                    assert_eq!(right_keys.as_slice(), &[0]);
                    keys.push(left_keys[0]);
                    let (mark, prefix) = n.fields.split_last().unwrap();
                    let input = &node(left).fields;
                    assert_eq!(prefix.len(), input.len());
                    for (a, b) in prefix.iter().zip(input) {
                        assert_eq!(a.name, b.name);
                        assert_eq!(a.data_type, b.data_type);
                        assert_eq!(a.nullable, b.nullable);
                        assert_eq!(a.physical_arrow_type, b.physical_arrow_type);
                        assert!(!a.name.eq_ignore_ascii_case(&mark.name));
                    }
                    assert_eq!(mark.data_type, SqlDataType::Bool);
                    assert!(mark.nullable);
                    marks.push(mark.name.as_str());
                    if let Kind::DataFusionProject { input, .. } = &node(right).kind {
                        saw_rhs_filter |=
                            matches!(&node(input).kind, Kind::DataFusionFilter { .. });
                    }
                }
                Kind::DataFusionFilter { predicate_sql, .. }
                    if predicate_sql.contains("IS NULL") =>
                {
                    assert!(predicate_sql.contains("NOT ") && predicate_sql.contains(" OR "));
                    assert!(marks.iter().all(|name| predicate_sql.contains(*name)));
                    saw_where = true;
                }
                _ => {}
            }
        }
        assert_eq!(keys, [1, 0, 0, 1]);
        assert!(saw_rhs_filter && saw_where);
        let Kind::Output { input } = &node(&plan.output_node_id).kind else {
            panic!("missing output");
        };
        let Kind::DataFusionProject { projection_sql, .. } = &node(input).kind else {
            panic!("missing mark projection");
        };
        assert!(projection_sql.contains(marks[2]));
        assert!(projection_sql.contains("NOT ") && projection_sql.contains(marks[3]));
        assert!(!projection_sql.contains("SELECT"));
    }

    #[tokio::test]
    async fn in_subquery_expression_probe_is_projected_and_stripped_after_where() {
        use velorix_core::view_plan::generic_dag::{
            GenericDagJoinKindV1, GenericDagNodeKindV1 as Kind,
        };
        use velorix_core::view_plan::VelorixLogicalViewExecutionV1;

        let catalogs = [
            projection_catalog("src", false),
            projection_catalog("rhs", false),
        ];
        let sql = "SELECT * FROM (SELECT items AS __sq_key_0 FROM src) l \
                   WHERE NOT (l.__sq_key_0 + 1 IN (SELECT items FROM rhs)) \
                   AND l.__sq_key_0 > 0";
        let logical =
            try_plan_datafusion_generic_dag_view(sql, &catalogs, "out", Default::default())
                .await
                .unwrap()
                .unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected a native IN-mark DAG");
        };
        assert_eq!(plan.output_schema.columns.len(), 1);
        assert_eq!(plan.output_schema.columns[0].name, "__sq_key_0");
        assert!(plan.nodes.iter().any(|n| matches!(
            &n.kind,
            Kind::Join { join_kind: GenericDagJoinKindV1::LeftInMark, left_keys, .. }
                if left_keys.as_slice() == [1] && n.fields.len() == 3
                    && n.fields[1].name != n.fields[0].name
        )));
        assert!(plan.nodes.iter().any(|n| matches!(
            &n.kind, Kind::DataFusionFilter { predicate_sql, .. }
                if predicate_sql.contains("NOT ") && predicate_sql.contains(" AND ")
        )));
    }

    #[tokio::test]
    async fn in_subquery_rejects_scalar_hidden_behind_window_cte() {
        let catalogs = [
            projection_catalog("src", false),
            projection_catalog("rhs", false),
        ];
        for sql in [
            "WITH w AS (SELECT items, (SELECT items FROM rhs) AS v FROM src) \
             SELECT window_end, items IN (SELECT items FROM rhs) AS m \
             FROM TUMBLE(w, items, INTERVAL '1 second')",
            "WITH w AS (SELECT items, items IN (SELECT items FROM rhs) AS m FROM src) \
             SELECT window_end, m, (SELECT items FROM rhs) AS v \
             FROM TUMBLE(w, items, INTERVAL '1 second')",
        ] {
            let result =
                try_plan_datafusion_generic_dag_view(sql, &catalogs, "out", Default::default())
                    .await;
            assert!(
                matches!(result, Ok(None)),
                "expected mixed-subquery rejection: {sql}"
            );
        }
    }

    #[tokio::test]
    async fn in_subquery_does_not_hoist_computed_probes_out_of_lazy_branches() {
        let catalogs = [
            projection_catalog("src", false),
            projection_catalog("rhs", false),
        ];
        let probe = "(10 / items) IN (SELECT items FROM rhs)";
        for sql in [
            format!("SELECT CASE WHEN items = 0 THEN FALSE ELSE {probe} END AS m FROM src"),
            format!("SELECT CASE WHEN items <> 0 THEN {probe} ELSE TRUE END AS m FROM src"),
            format!(
                "SELECT CASE WHEN items = 0 THEN 0 WHEN {probe} THEN 1 ELSE 2 END AS m FROM src"
            ),
            format!("SELECT items FROM src WHERE items <> 0 AND {probe}"),
            format!("SELECT items = 0 OR {probe} AS m FROM src"),
            format!("SELECT COALESCE(items = 0, {probe}) AS m FROM src"),
        ] {
            let result =
                try_plan_datafusion_generic_dag_view(&sql, &catalogs, "out", Default::default())
                    .await;
            assert!(
                matches!(result, Ok(None)),
                "expected guarded-probe rejection: {sql}"
            );
        }
        for sql in [
            "SELECT CASE WHEN (items + 1) IN (SELECT items FROM rhs) THEN 1 ELSE 0 END AS m FROM src",
            "SELECT CASE WHEN items = 0 THEN FALSE ELSE items NOT IN (SELECT items FROM rhs) END AS m FROM src",
            "SELECT COALESCE((items + 1) IN (SELECT items FROM rhs), FALSE) AS m FROM src",
        ] {
            let result = try_plan_datafusion_generic_dag_view(sql, &catalogs, "out", Default::default()).await;
            assert!(result.unwrap().is_some(), "safe probe was rejected: {sql}");
        }
    }

    #[tokio::test]
    async fn in_subquery_validates_nested_keys_before_limit_zero() {
        use velorix_core::view_plan::generic_dag::{
            bind_output_order, GenericDagJoinKindV1, GenericDagNodeKindV1 as Kind,
        };
        use velorix_core::view_plan::VelorixLogicalViewExecutionV1;

        let catalogs = [
            projection_catalog("src", false),
            projection_catalog("rhs", false),
        ];
        let query = |key: &str, limit: &str| {
            format!(
                "SELECT items IN (SELECT r.items FROM rhs r \
                 WHERE r.items IN (SELECT {key} FROM rhs s){limit}) AS m FROM src"
            )
        };
        // Exercise real admission without the independent nested LIMIT
        // restriction. Both IN expressions must be live in this control.
        let live = query("s.items", "");
        let logical =
            try_plan_datafusion_generic_dag_view(&live, &catalogs, "out", Default::default())
                .await
                .unwrap()
                .expect("valid nested IN must be admitted");
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected a native IN-mark DAG");
        };
        let is_mark = |kind: &Kind| {
            matches!(
                kind,
                Kind::Join {
                    join_kind: GenericDagJoinKindV1::LeftInMark,
                    ..
                }
            )
        };
        assert_eq!(plan.nodes.iter().filter(|n| is_mark(&n.kind)).count(), 2);

        // The bad key must fail during lowering, not merely because the
        // subsequent core order binder rejects a nested LIMIT.
        let mut nodes = Vec::new();
        let bad = query("CAST(s.items AS INT)", " LIMIT 0");
        let rejected = plan_datafusion_generic_dag(
            &bad,
            &catalogs,
            "out",
            Default::default(),
            None,
            Some(&mut nodes),
        )
        .await
        .unwrap();
        assert!(rejected.is_none());
        assert!(nodes.is_empty(), "mismatched key reached output binding");

        let good = query("s.items", " LIMIT 0");
        let admitted = plan_datafusion_generic_dag(
            &good,
            &catalogs,
            "out",
            Default::default(),
            None,
            Some(&mut nodes),
        )
        .await
        .unwrap();
        assert_eq!(nodes.iter().filter(|n| is_mark(&n.kind)).count(), 1);
        assert!(nodes.iter().any(|n| matches!(
            &n.kind, Kind::Values { rows } if rows.is_empty()
        )));
        match bind_output_order(&good, &plan.output_schema.columns) {
            Ok(_) => assert!(admitted.is_some(), "valid nested LIMIT was rejected"),
            Err(error) => {
                assert!(
                    error.to_string().contains("nested LIMIT or FETCH"),
                    "{error}"
                );
                assert!(
                    admitted.is_none(),
                    "core's nested LIMIT restriction was bypassed"
                );
            }
        }
    }

    #[tokio::test]
    async fn in_subquery_where_without_from_preserves_only_the_seed() {
        use velorix_core::view_plan::generic_dag::GenericDagNodeKindV1 as Kind;
        use velorix_core::view_plan::VelorixLogicalViewExecutionV1;

        let catalogs = [projection_catalog("rhs", false)];
        let sql = "SELECT 1 AS k WHERE CAST(1 AS BIGINT) IN (SELECT items FROM rhs)";
        let logical =
            try_plan_datafusion_generic_dag_view(sql, &catalogs, "out", Default::default())
                .await
                .unwrap()
                .unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected a native IN-mark DAG");
        };
        assert_eq!(plan.output_schema.columns.len(), 1);
        assert_eq!(plan.output_schema.columns[0].name, "k");
        assert!(plan.nodes.iter().any(|n| matches!(
            &n.kind, Kind::DataFusionProject { projection_sql, .. }
                if projection_sql == "\"__empty_one\"" && n.fields.len() == 1
                    && n.fields[0].name == "__empty_one"
        )));
    }

    #[tokio::test]
    async fn in_subquery_retries_colliding_join_field_suffixes() {
        use velorix_core::view_plan::generic_dag::{
            GenericDagJoinKindV1, GenericDagNodeKindV1 as Kind,
        };
        use velorix_core::view_plan::VelorixLogicalViewExecutionV1;

        let catalogs = [
            projection_catalog("src", false),
            projection_catalog("rhs", false),
        ];
        let sql = "SELECT b.items IN (SELECT items FROM rhs) AS m \
                   FROM (SELECT items, items + 1 AS items_2 FROM src) a \
                   JOIN rhs b ON a.items = b.items";
        let logical =
            try_plan_datafusion_generic_dag_view(sql, &catalogs, "out", Default::default())
                .await
                .unwrap()
                .unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected a native IN-mark DAG");
        };
        assert!(plan.nodes.iter().any(|n| matches!(
            &n.kind,
            Kind::Join { join_kind: GenericDagJoinKindV1::LeftInMark, left_keys, .. }
                if left_keys.as_slice() == [2] && n.fields.len() == 4
                    && n.fields[1].name == "items_2" && n.fields[2].name == "items_2_"
        )));
    }

    #[tokio::test]
    async fn in_subqueries_reject_unsupported_bindings_without_optimizer_retry() {
        let catalogs = [
            projection_catalog("src", false),
            projection_catalog("rhs", false),
        ];
        for sql in [
            "SELECT items FROM src WHERE items IN (SELECT items FROM rhs WHERE rhs.items = src.items)",
            "SELECT items NOT IN (SELECT src.items FROM rhs) AS m FROM src",
            "SELECT items FROM src WHERE items NOT IN (SELECT CAST(items AS INT) FROM rhs)",
            "SELECT CAST(items AS INT) IN (SELECT items FROM rhs) AS m FROM src",
            "SELECT items FROM src WHERE items IN (SELECT items, items + 1 FROM rhs)",
            "SELECT (items, items) IN (SELECT items, items + 1 FROM rhs) AS m FROM src",
            "SELECT items IN (SELECT items FROM missing) AS m FROM src",
            "SELECT items IN (SELECT items FROM rhs) AS m, (SELECT items FROM rhs) AS s FROM src",
            "SELECT items FROM src WHERE items IN (SELECT missing FROM rhs)",
            "SELECT items IN (SELECT items FROM rhs) OR __sq_mark_0 AS m FROM src",
            "SELECT CAST(items AS DOUBLE) IN (SELECT CAST(items AS DOUBLE) FROM rhs) AS m FROM src",
        ] {
            let result = try_plan_datafusion_generic_dag_view(sql, &catalogs, "out", Default::default()).await;
            assert!(!matches!(result, Ok(Some(_))), "unexpected admission: {sql}");
        }
    }

    fn dictionary_catalog(
        key_type: velorix_core::relation::DictionaryKeyTypeV1,
    ) -> velorix_core::relation::VelorixRelationCatalogV1 {
        use velorix_core::relation::*;
        let mut schema = projection_catalog("src", false).relation_schema;
        schema.columns[0].logical_type = VelorixLogicalTypeV1::Utf8;
        schema.columns[0].physical_arrow_type = ArrowPhysicalTypeV1::DictionaryUtf8 {
            key_type,
            ordered: false,
        };
        schema.columns[0].nullable = true;
        VelorixRelationCatalogV1::from_relation_schema(
            schema,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()
    }

    #[test]
    fn scalar_input_preserves_dictionary_keys_without_exposing_weights() {
        use velorix_core::relation::DictionaryKeyTypeV1;
        use velorix_core::view_contract::catalog_input_relation_schema;

        for (key, arrow_key) in [
            (DictionaryKeyTypeV1::Int8, DataType::Int8),
            (DictionaryKeyTypeV1::Int16, DataType::Int16),
            (DictionaryKeyTypeV1::Int32, DataType::Int32),
            (DictionaryKeyTypeV1::Int64, DataType::Int64),
            (DictionaryKeyTypeV1::UInt8, DataType::UInt8),
            (DictionaryKeyTypeV1::UInt16, DataType::UInt16),
            (DictionaryKeyTypeV1::UInt32, DataType::UInt32),
            (DictionaryKeyTypeV1::UInt64, DataType::UInt64),
        ] {
            let catalog = dictionary_catalog(key);
            let logical = catalog_input_relation_schema(&catalog).unwrap();
            let schema = scalar_input_schema(&logical, Some(&catalog)).unwrap();
            let ty = DataType::Dictionary(Box::new(arrow_key), Box::new(DataType::Utf8));
            assert_eq!(schema.fields().len(), 1);
            assert_eq!(schema.field(0), &Field::new("items", ty, true));

            let strings = StringArray::from(vec![Some("a"), Some("b"), None, Some("a")]);
            let dict = arrow::compute::cast(&strings, schema.field(0).data_type()).unwrap();
            for (row, expected) in strings.iter().enumerate() {
                assert_eq!(
                    arrow_scalar_value_to_json(dict.as_ref(), row).unwrap(),
                    serde_json::json!(expected)
                );
            }
        }
    }

    #[tokio::test]
    async fn scalar_dictionary_functions_keep_physical_types_across_restore() {
        use velorix_core::relation::DictionaryKeyTypeV1;
        use velorix_core::standing_program::{
            BuiltinRuntimeIdentity, EpochIdempotencyKey, NativeCodePolicy, RelationInputBatch,
            RelationInputEncodingV1, StandingProgramIdentity, StandingProgramRuntime,
        };
        use velorix_core::view_contract::catalog_input_relation_schema;

        let catalog = dictionary_catalog(DictionaryKeyTypeV1::Int32);
        let input = catalog_input_relation_schema(&catalog).unwrap();
        let sql = "SELECT upper(items) AS u, lower(items) AS l, btrim(items) AS b, \
                   arrow_typeof(upper(items)) AS ut, arrow_typeof(lower(items)) AS lt, \
                   arrow_typeof(btrim(items)) AS bt FROM src";
        let planned =
            try_plan_datafusion_scalar_view(sql, &catalog, "out", None, Default::default())
                .await
                .unwrap()
                .unwrap();
        let identity = StandingProgramIdentity {
            tenant_id: "t1".into(),
            program_id: "dictionary".into(),
            view_ids: vec!["out".into()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: input.schema_fingerprint.clone(),
            output_schema_hash: planned.output_schema.schema_fingerprint.clone(),
            planner_identity: scalar_planner_identity(None),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: "datafusion-stateless-physical-expr".into(),
                version: "56.0.0".into(),
            }],
            runtime_capabilities: Vec::new(),
            runtime_compatibility: "velorix-datafusion-scalar-v1".into(),
            checkpoint_codec_identity: DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1.into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        };
        let mut runtime = DataFusionStatelessRuntime::new_from_plan(
            identity,
            (input.clone(), Some(&catalog)),
            planned.output_schema,
            &planned.backend_id,
            planned.projection_sql,
            planned.filter_sql,
            planned.session_time_zone,
            Default::default(),
        )
        .unwrap();
        let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let changes = |start, value: &str, ty: &DataType| {
            let strings = StringArray::from(vec![Some(value), None, Some(value)]);
            let values = arrow::compute::cast(&strings, ty).unwrap();
            let batch = RecordBatch::try_from_iter([("items", values)]).unwrap();
            vec![RelationInputBatch {
                encoding: RelationInputEncodingV1::SourceRelationV1,
                relation_id: input.relation_id.clone(),
                relation_version: input.relation_version.clone(),
                stream_id: "s0".into(),
                partition_id: 0,
                schema_fingerprint: input.schema_fingerprint.clone(),
                start_offset_inclusive: start,
                end_offset_exclusive: start + 3,
                event_time_watermark: None,
                batches: vec![batch],
            }]
        };
        // Both batches use key 0 for different values. Never persist a
        // particular batch's key-to-value mapping as part of the expression.
        for (epoch, text) in [(1, " Foo "), (2, " Bar ")] {
            let key = EpochIdempotencyKey::new(format!("batch-{epoch}")).unwrap();
            let start = (epoch - 1) * 3;
            let commit = runtime
                .apply_changes(epoch, key, changes(start, text, &dictionary))
                .unwrap();
            let records = commit.output_deltas[0].delta.records();
            assert_eq!(records.len(), 3);
            for (index, record) in records.iter().enumerate() {
                let row = record.value.as_json();
                for name in ["ut", "lt", "bt"] {
                    assert_eq!(row[name], "Dictionary(Int32, Utf8)");
                }
                if index == 1 {
                    assert!(row["u"].is_null() && row["l"].is_null() && row["b"].is_null());
                } else {
                    assert_eq!(row["u"], text.to_uppercase());
                    assert_eq!(row["l"], text.to_lowercase());
                    assert_eq!(row["b"], text.trim());
                }
            }
            let saved = runtime.checkpoint().unwrap();
            let restored = DataFusionStatelessRuntime::restore(saved).unwrap();
            assert_eq!(
                restored.input_arrow_schema.field(0).data_type(),
                &dictionary
            );
            assert_eq!(restored.output_batches, runtime.output_batches);
            for index in 0..3 {
                assert_eq!(
                    restored.output_arrow_schema().field(index).data_type(),
                    &dictionary
                );
            }
            runtime = restored;
        }
        assert!(runtime
            .apply_changes(
                3,
                EpochIdempotencyKey::new("wrong-layout").unwrap(),
                changes(6, "bad", &DataType::Utf8),
            )
            .is_err());
        assert_eq!(runtime.logical_epoch, 2);
    }

    #[tokio::test]
    async fn fixed_binary_bound_project_preserves_datafusion_comparison_errors() {
        use velorix_core::relation::*;
        use velorix_core::standing_program::StandingProgramRuntimeError;

        let mut schema = projection_catalog("src", false).relation_schema;
        schema.columns[0].logical_type = VelorixLogicalTypeV1::Binary { length: 3 };
        schema.columns[0].physical_arrow_type = ArrowPhysicalTypeV1::FixedSizeBinary { length: 3 };
        schema.columns[0].nullable = true;
        let catalogs = [VelorixRelationCatalogV1::from_relation_schema(
            schema,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()];
        let sql = "SELECT items, items = arrow_cast(X'0102', 'FixedSizeBinary(2)') AS cmp FROM src";
        let projection = bound_list_projection_sql(sql, &catalogs[0]).expect("bounded comparison");
        let input = Arc::new(Schema::new(vec![Field::new(
            "items",
            DataType::FixedSizeBinary(3),
            true,
        )]));
        let expected =
            CompiledStatelessProjection::compile_async(input, &projection, Default::default())
                .await
                .unwrap_err();
        assert!(
            matches!(&expected, StatelessExprError::PlanningFailed(message)
            if message.contains("FixedSizeBinary(3) = FixedSizeBinary(2)")),
            "{expected}"
        );
        let error = try_plan_datafusion_generic_dag_view(sql, &catalogs, "out", Default::default())
            .await
            .expect_err("bound planning errors are not unsupported shapes");
        assert!(
            matches!(&error, StandingProgramRuntimeError::ExternalRuntime { reason }
            if *reason == expected.to_string()),
            "{error}"
        );

        let valid =
            "SELECT items, items = arrow_cast(X'010203', 'FixedSizeBinary(3)') AS cmp FROM src";
        assert!(
            try_plan_datafusion_generic_dag_view(valid, &catalogs, "out", Default::default())
                .await
                .unwrap()
                .is_some()
        );
        let unsupported = "SELECT arrow_typeof(items + 1) AS physical FROM src";
        assert!(try_plan_datafusion_generic_dag_view(
            unsupported,
            &catalogs,
            "out",
            Default::default()
        )
        .await
        .unwrap()
        .is_none());
    }

    #[tokio::test]
    async fn source_free_large_list_keeps_physical_expressions_and_restores_canonical_rows() {
        use crate::materialized_view_runtime::{
            create_standing_runtime_with_logical_plan_and_catalogs, restore_standing_runtime,
            CRATE_NAME,
        };
        use velorix_core::standing_program::{
            BuiltinRuntimeIdentity, EpochIdempotencyKey, NativeCodePolicy, ScopedViewId,
            SnapshotPageRequest, StandingProgramIdentity,
        };
        use velorix_core::view_plan::VelorixLogicalViewExecutionV1;

        let sql = "SELECT array_concat([1], arrow_cast([NULL, 3], 'LargeList(Int64)')) AS xs, \
                   arrow_typeof(array_concat([1], arrow_cast([NULL, 3], 'LargeList(Int64)'))) AS ty, \
                   array_pop_back(arrow_cast([1.5], 'LargeList(Float64)')) AS emptied, \
                   arrow_cast(NULL, 'LargeList(Int64)') AS absent, \
                   array_slice(arrow_cast(['h', NULL, 'y'], 'LargeList(Utf8)'), 1, 2) AS letters, \
                   arrow_cast([1, NULL], 'FixedSizeList(2, Int64)') AS pair, \
                   arrow_cast([[1], [2, NULL]], 'LargeList(List(Int64))') AS nested";
        let logical = try_plan_datafusion_generic_dag_view(sql, &[], "result", Default::default())
            .await
            .unwrap()
            .unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected a source-free DAG");
        };
        let outputs = [plan.output_schema.clone()];
        let identity = StandingProgramIdentity {
            tenant_id: "tenant".into(),
            program_id: "large-list".into(),
            view_ids: vec!["result".into()],
            sql_hash: stable_bytes_hash(sql.as_bytes()),
            input_catalog_hash: stable_bytes_hash(b"[]"),
            output_schema_hash: stable_bytes_hash(&serde_json::to_vec(&outputs).unwrap()),
            planner_identity: "velorix-logical-view-planner".into(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: CRATE_NAME.into(),
                version: env!("CARGO_PKG_VERSION").into(),
            }],
            runtime_capabilities: vec!["materialized-view-runtime-v1".into()],
            runtime_compatibility: "velorix-materialized-view-runtime-v1".into(),
            checkpoint_codec_identity: "velorix-materialized-view-state-v1".into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        };
        let mut runtime = create_standing_runtime_with_logical_plan_and_catalogs(
            &identity,
            &[],
            logical,
            &[],
            &outputs,
        )
        .unwrap();
        let commit = runtime
            .apply_changes(1, EpochIdempotencyKey::new("seed").unwrap(), vec![])
            .unwrap();
        let records = commit.output_deltas[0].delta.records();
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0].value.as_json(),
            &serde_json::json!({
                "xs": [1, null, 3], "ty": "LargeList(Int64)", "emptied": [], "absent": null,
                "letters": ["h", null], "pair": [1, null], "nested": [[1], [2, null]]
            })
        );
        let checkpoint = runtime.checkpoint().unwrap();
        let restored = restore_standing_runtime(checkpoint.clone()).unwrap();
        let view = ScopedViewId {
            tenant_id: identity.tenant_id,
            program_id: identity.program_id,
            view_id: "result".into(),
        };
        let page = restored
            .materialized_view_page(view, SnapshotPageRequest::default())
            .unwrap();
        assert_eq!(page.batches.len(), 1);
        assert_eq!(
            page.batches[0].column(0).data_type(),
            &DataType::new_list(DataType::Int64, true)
        );
        assert_eq!(
            page.batches[0].columns(),
            commit.output_batches[0].batches[0].columns()
        );
        let mut mismatched = checkpoint;
        mismatched.identity.output_schema_hash = stable_bytes_hash(b"wrong schema");
        assert!(restore_standing_runtime(mismatched).is_err());
    }

    #[tokio::test]
    async fn source_free_replace_preserves_null_matching_and_counts() {
        let sql = "SELECT array_replace([3, NULL, NULL], NULL, 5) AS first_match, \
                   list_replace_n([1, 1, 1], 1, 2, 2) AS two_matches, \
                   array_replace_all([3, NULL, NULL], NULL, 5) AS all_matches";
        let projection = velorix_core::view_plan::source_free_df_projection_sql(sql).unwrap();
        let compiled = CompiledStatelessProjection::compile_source_free_async(
            sample_schema(),
            &projection,
            StatelessExprPolicy::default(),
        )
        .await
        .unwrap();
        let batch = compiled
            .evaluate_batch(&sample_batch().slice(0, 1))
            .unwrap();
        for (i, expected) in [
            (0, vec![Some(3), Some(5), None]),
            (1, vec![Some(2), Some(2), Some(1)]),
            (2, vec![Some(3), Some(5), Some(5)]),
        ] {
            let values = batch
                .column(i)
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap()
                .value(0);
            assert_eq!(
                values.as_any().downcast_ref::<Int64Array>().unwrap(),
                &Int64Array::from(expected)
            );
        }
    }

    #[test]
    fn source_free_large_list_canonicalization_obeys_nesting_limit() {
        let mut physical = DataType::Utf8View;
        let mut canonical = DataType::Utf8;
        for _ in 0..velorix_core::view_contract::MAX_SQL_TYPE_NESTING_DEPTH {
            physical = DataType::new_large_list(physical, true);
            canonical = DataType::new_list(canonical, true);
        }
        let schema = |ty| Arc::new(Schema::new(vec![Field::new("xs", ty, true)]));
        assert_eq!(
            source_free_output_schema(&schema(physical.clone())).unwrap(),
            schema(canonical)
        );
        assert!(matches!(
            source_free_output_schema(&schema(DataType::new_large_list(physical, true))),
            Err(StatelessExprError::AdmissionRejected(_))
        ));
    }

    #[tokio::test]
    async fn source_free_large_list_respects_output_budget_and_leaves_bound_types_alone() {
        let projection = "arrow_cast([1, NULL, 3], 'LargeList(Int64)') AS xs";
        let policy = StatelessExprPolicy {
            max_batch_rows: 1,
            max_output_bytes: 1,
        };
        let bound = CompiledStatelessProjection::compile_async(sample_schema(), projection, policy)
            .await
            .unwrap();
        assert!(matches!(
            bound.output_schema().field(0).data_type(),
            DataType::LargeList(_)
        ));
        let closed = CompiledStatelessProjection::compile_source_free_async(
            sample_schema(),
            projection,
            policy,
        )
        .await
        .unwrap();
        assert_eq!(
            closed.output_schema().field(0).data_type(),
            &DataType::new_list(DataType::Int64, true)
        );
        assert!(matches!(
            closed.evaluate_batch(&sample_batch().slice(0, 1)),
            Err(StatelessExprError::OutputBytesExceeded { limit: 1, .. })
        ));
    }

    #[tokio::test]
    async fn unrelated_catalog_cannot_bypass_source_free_admission() {
        let catalogs = [projection_catalog("src", false)];
        for sql in [
            "SELECT [replace(replace('a', 'a', 'aa'), 'a', 'aa')] AS a",
            "SELECT array_length(array_repeat(1, 4)) AS n",
            "WITH unused AS (SELECT items FROM src) SELECT repeat('a', 4) AS s",
            "WITH src AS (SELECT 1 AS items) SELECT repeat('a', items) AS s FROM src",
        ] {
            let result =
                try_plan_datafusion_generic_dag_view(sql, &catalogs, "out", Default::default())
                    .await
                    .unwrap();
            assert!(result.is_none(), "{sql}");
        }
    }

    #[tokio::test]
    async fn bound_scalar_cte_and_join_projections_still_plan() {
        let catalogs = [
            projection_catalog("src", false),
            projection_catalog("rhs", false),
        ];
        for (sql, inputs) in [
            ("SELECT abs(items) AS n FROM src", &catalogs[..1]),
            (
                "WITH c AS (SELECT items FROM src) SELECT abs(c.items) AS n FROM c",
                &catalogs[..1],
            ),
            (
                "SELECT abs(a.items) AS n FROM src a JOIN rhs b ON a.items = b.items",
                &catalogs[..],
            ),
        ] {
            let result =
                try_plan_datafusion_generic_dag_view(sql, inputs, "out", Default::default())
                    .await
                    .unwrap();
            assert!(result.is_some(), "{sql}");
        }
    }

    #[test]
    fn bound_list_constructors_accept_only_literal_trees() {
        let catalog = projection_catalog("src", true);
        for expr in [
            "array_length(s.items)",
            "array_position(s.items, 1)",
            "array_has_any(s.items, make_array(1, 2))",
            "array_length([[1], [2, NULL]])",
            "array_length(make_list(make_array(1), [2]))",
        ] {
            let sql = format!("SELECT {expr} AS n FROM src s");
            assert!(bound_list_projection_sql(&sql, &catalog).is_some(), "{sql}");
        }
        for expr in [
            "array_length([items, items])",
            "array_length(ARRAY[(s.items), s.items])",
            "array_length(MAKE_ARRAY(items, items))",
            "array_length(make_list([s.items], [s.items]))",
            "array_length([make_array((s.items))])",
            "array_length([array_element(s.items, 1)])",
            "array_length(make_array(array_length(s.items)))",
            "array_length([repeat('x', 4)])",
            "array_length([[$1]])",
            "array_length(other.items)",
        ] {
            let sql = format!("SELECT {expr} AS n FROM src s");
            assert!(bound_list_projection_sql(&sql, &catalog).is_none(), "{sql}");
        }
        let depth = velorix_core::view_contract::MAX_SQL_TYPE_NESTING_DEPTH;
        let literal = format!("{}1{}", "[".repeat(depth), "]".repeat(depth));
        let sql = format!("SELECT array_length({literal}) FROM src");
        assert!(bound_list_projection_sql(&sql, &catalog).is_some());
        let sql = format!("SELECT array_length(make_list({literal})) FROM src");
        assert!(bound_list_projection_sql(&sql, &catalog).is_none());
    }

    #[tokio::test]
    async fn unnest_preflights_scalar_and_list_literal_bytes_across_all_parents() {
        let copies = 256;
        let text = "x".repeat(4096);
        let batch = RecordBatch::try_new(
            sample_schema(),
            vec![
                Arc::new(Int64Array::from(vec![1; copies])),
                Arc::new(StringArray::from(vec!["a"; copies])),
            ],
        )
        .unwrap();
        for sql in [
            format!("unnest([1]) AS item, '{text}' AS note"),
            format!("unnest(['{text}']) AS note"),
        ] {
            let policy = StatelessExprPolicy {
                max_batch_rows: 2,
                max_output_bytes: 64 * 1024,
            };
            let compiled =
                CompiledStatelessProjection::compile_list_async(batch.schema(), &sql, policy)
                    .await
                    .unwrap();
            // A post-allocation per-slice check would fail near 64 KiB,
            // not report the entire projected payload before broadcasting.
            assert!(matches!(
                compiled.evaluate_batch(&batch),
                Err(StatelessExprError::OutputBytesExceeded { actual, limit })
                    if actual >= text.len() * copies && limit == policy.max_output_bytes
            ));
        }
    }

    #[tokio::test]
    async fn unnest_charges_shared_list_storage_once_and_preserves_parent_order() {
        let count = 512;
        let items = ListArray::from_iter_primitive::<arrow::datatypes::Int64Type, _, _>(
            (0..count).map(|n| Some(vec![Some(n as i64)])),
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("items", items.data_type().clone(), false),
        ]));
        let ids = Int64Array::from_iter_values((0..count).map(|i| 1000 + i as i64));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(ids.clone()), Arc::new(items)])
                .unwrap();
        let sql = "unnest(items) AS item, id, 'ok' AS label";
        let mut compiled = CompiledStatelessProjection::compile_list_async(
            schema,
            sql,
            StatelessExprPolicy {
                max_batch_rows: 1,
                max_output_bytes: 64 * 1024,
            },
        )
        .await
        .unwrap();
        let out = compiled.evaluate_batch(&batch).unwrap();
        assert_eq!(out.num_rows(), count);
        assert_eq!(
            out.column(1).as_any().downcast_ref::<Int64Array>().unwrap(),
            &ids
        );
        assert_eq!(
            out.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(count - 1),
            (count - 1) as i64
        );
        assert_eq!(
            out.column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(count - 1),
            "ok"
        );
        compiled.limit_expansion(count, batch.column(1).get_array_memory_size() - 1);
        assert!(matches!(
            compiled.evaluate_batch(&batch),
            Err(StatelessExprError::OutputBytesExceeded { .. })
        ));
    }

    fn struct_list_catalog() -> velorix_core::relation::VelorixRelationCatalogV1 {
        use velorix_core::relation::*;
        let mut schema = projection_catalog("unnest_table", true).relation_schema;
        let mut weight = schema.columns.pop().unwrap();
        let list = schema.columns.pop().unwrap();
        for ordinal in 0..5 {
            let mut column = list.clone();
            column.ordinal = ordinal;
            column.name = format!("column{}", ordinal + 1);
            column.column_id = column.name.clone();
            column.nullable = true;
            if ordinal == 2 {
                column.logical_type = VelorixLogicalTypeV1::Int64;
                column.physical_arrow_type = ArrowPhysicalTypeV1::Int64;
            } else if ordinal == 4 {
                let labels = [("actual_left", false), ("actual_right", true)];
                column.logical_type = VelorixLogicalTypeV1::Struct {
                    fields: labels
                        .into_iter()
                        .map(|(name, nullable)| VelorixStructFieldV1 {
                            name: name.into(),
                            logical_type: VelorixLogicalTypeV1::Int64,
                            nullable,
                        })
                        .collect(),
                };
                column.physical_arrow_type = ArrowPhysicalTypeV1::Struct {
                    fields: labels
                        .into_iter()
                        .map(|(name, nullable)| ArrowStructFieldV1 {
                            name: name.into(),
                            physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                            nullable,
                        })
                        .collect(),
                };
            }
            schema.columns.push(column);
        }
        weight.ordinal = 5;
        schema.columns.push(weight);
        VelorixRelationCatalogV1::from_relation_schema(
            schema,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn unnest_keeps_the_complete_scan_but_never_exposes_the_struct() {
        use velorix_core::view_contract::{catalog_input_relation_schema, SqlDataType};
        let catalog = struct_list_catalog();
        let input = catalog_input_relation_schema(&catalog).unwrap();
        let sql = "SELECT unnest(column1) FROM unnest_table";
        for query in [
            sql,
            "SELECT unnest(column2) FROM unnest_table",
            "SELECT unnest(column1), column3 FROM unnest_table",
            "SELECT array_length(column1) AS n FROM unnest_table",
        ] {
            let logical = try_plan_datafusion_generic_dag_view(
                query,
                std::slice::from_ref(&catalog),
                "result",
                Default::default(),
            )
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("failed to admit {query}"));
            let velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } =
                &logical.execution
            else {
                panic!("expected list DAG")
            };
            let scan = &plan.nodes[0].fields;
            assert_eq!(scan.len(), 5);
            assert_eq!(scan[4].name, "column5");
            assert!(scan[4].nullable);
            assert_eq!(scan[4].data_type, input.columns[4].data_type);
            if query == sql {
                let [column] = plan.output_schema.columns.as_slice() else {
                    panic!("wrong output width")
                };
                assert_eq!(column.name, "UNNEST(unnest_table.column1)");
                assert_eq!(column.data_type, SqlDataType::Int64);
                assert!(column.nullable);
            }
        }
        let schema = list_scan_input_schema(&catalog, &input).unwrap();
        let DataType::Struct(children) = schema.field(4).data_type() else {
            panic!("missing struct")
        };
        assert_eq!(
            children[0].as_ref(),
            &Field::new("actual_left", DataType::Int64, false)
        );
        assert_eq!(
            children[1].as_ref(),
            &Field::new("actual_right", DataType::Int64, true)
        );
        let parents = arrow::array::StructArray::try_new(
            children.clone(),
            vec![
                Arc::new(Int64Array::from(vec![0, 8])),
                Arc::new(Int64Array::from(vec![Some(1), None])),
            ],
            Some(arrow::buffer::NullBuffer::from(vec![false, true])),
        )
        .unwrap();
        let lists: ArrayRef = Arc::new(ListArray::from_iter_primitive::<
            arrow::datatypes::Int64Type,
            _,
            _,
        >([
            Some(vec![Some(1), Some(2)]),
            Some(vec![Some(3)]),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                lists.clone(),
                lists.clone(),
                Arc::new(Int64Array::from(vec![1, 2])),
                lists,
                Arc::new(parents),
            ],
        )
        .unwrap();
        let projection = bound_list_projection_sql(sql, &catalog).unwrap();
        let compiled = CompiledStatelessProjection::compile_list_async(
            schema.clone(),
            &projection,
            Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(compiled.input_schema(), &schema);
        assert_eq!(
            compiled.output_schema().field(0),
            &Field::new("UNNEST(unnest_table.column1)", DataType::Int64, true)
        );
        let (rows, weights) = compiled
            .evaluate_weighted(&batch, &Int64Array::from(vec![-2, 3]))
            .unwrap();
        assert_eq!(weights, Int64Array::from(vec![-2, -2, 3]));
        assert_eq!(
            rows.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap(),
            &Int64Array::from(vec![1, 2, 3])
        );
    }

    #[tokio::test]
    async fn list_scan_rejects_struct_references_and_mismatched_child_layouts() {
        use velorix_core::view_contract::{catalog_input_relation_schema, SqlDataType};
        let catalog = struct_list_catalog();
        let mut input = catalog_input_relation_schema(&catalog).unwrap();
        let schema = list_scan_input_schema(&catalog, &input).unwrap();
        for expr in [
            "column5",
            "column5.actual_left",
            "column5 IS NULL",
            "unnest(column5)",
            "unnest(column1), column5",
            "struct(1, 2)",
        ] {
            let sql = format!("SELECT {expr} FROM unnest_table");
            assert!(bound_list_projection_sql(&sql, &catalog).is_none(), "{sql}");
            assert!(
                CompiledStatelessProjection::compile_list_async(
                    schema.clone(),
                    expr,
                    Default::default()
                )
                .await
                .is_err(),
                "{expr}"
            );
        }
        let SqlDataType::Struct { fields } = &mut input.columns[4].data_type else {
            panic!("missing struct")
        };
        fields[0].nullable = true;
        assert!(list_scan_input_schema(&catalog, &input).is_err());
        assert!(!valid_scan_struct(
            &vec![Field::new(
                "nested",
                DataType::new_list(DataType::Int64, true),
                true
            )]
            .into()
        ));
    }

    #[tokio::test]
    async fn bound_unnest_preserves_df56_qualified_titles_and_explicit_aliases() {
        use velorix_core::relation::{
            VelorixRelationCatalogV1, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
        };
        let mut schema = projection_catalog("t", true).relation_schema;
        let mut other = schema.columns[0].clone();
        other.column_id = "other_items".into();
        other.name = "other_items".into();
        other.ordinal = 1;
        schema.columns[1].ordinal = 2;
        schema.columns.insert(1, other);
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            schema,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        for (sql, names) in [
            ("SELECT unnest(items) FROM t", vec!["UNNEST(t.items)"]),
            (
                "SELECT unnest(q.items), unnest(other_items) FROM t AS q",
                vec!["UNNEST(q.items)", "UNNEST(q.other_items)"],
            ),
            (
                "SELECT unnest(other_items) AS \"KeepName\", unnest(q.items) FROM t q",
                vec!["KeepName", "UNNEST(q.items)"],
            ),
        ] {
            let logical = try_plan_datafusion_generic_dag_view(
                sql,
                std::slice::from_ref(&catalog),
                "result",
                Default::default(),
            )
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("failed to bind {sql}"));
            let velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } =
                &logical.execution
            else {
                panic!("expected list scan DAG for {sql}")
            };
            assert_eq!(
                plan.output_schema
                    .columns
                    .iter()
                    .map(|c| c.name.as_str())
                    .collect::<Vec<_>>(),
                names,
                "{sql}"
            );
            assert!(plan.output_schema.columns.iter().all(|c| c.nullable));
        }
    }

    #[tokio::test]
    async fn bound_unnest_propagates_signed_parents_across_scalar_slices() {
        let items = ListArray::from_iter_primitive::<arrow::datatypes::Int64Type, _, _>([
            Some(vec![Some(7), None]),
            None,
            Some(vec![]),
            Some(vec![Some(9)]),
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("items", items.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(items),
            ],
        )
        .unwrap();
        let weights = Int64Array::from(vec![-3, 7, 8, 2]);
        let sql = "unnest(items) AS item, id";
        let policy = StatelessExprPolicy {
            max_batch_rows: 1,
            ..Default::default()
        };
        assert!(
            CompiledStatelessProjection::compile_async(schema.clone(), sql, policy)
                .await
                .is_err()
        );
        let mut compiled = CompiledStatelessProjection::compile_list_async(schema, sql, policy)
            .await
            .unwrap();
        assert!(compiled.expands_rows());
        assert_eq!(
            compiled.output_schema().field(0),
            &Field::new("item", DataType::Int64, true)
        );
        assert_eq!(
            compiled.output_schema().field(1),
            &Field::new("id", DataType::Int64, false)
        );
        compiled.limit_expansion(3, 1 << 20);
        let (rows, signed) = compiled.evaluate_weighted(&batch, &weights).unwrap();
        assert_eq!(signed, Int64Array::from(vec![-3, -3, 2]));
        assert_eq!(
            rows.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap(),
            &Int64Array::from(vec![Some(7), None, Some(9)])
        );
        assert_eq!(
            rows.column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap(),
            &Int64Array::from(vec![1, 1, 4])
        );
        assert_eq!(compiled.evaluate_batch(&batch).unwrap(), rows);
        let (empty, signs) = compiled
            .evaluate_weighted(&batch.slice(1, 2), &weights.slice(1, 2))
            .unwrap();
        assert_eq!((empty.num_rows(), signs.len()), (0, 0));
        compiled.limit_expansion(2, 1 << 20);
        assert!(compiled.evaluate_weighted(&batch, &weights).is_err());
        compiled.limit_expansion(3, 1);
        assert!(compiled.evaluate_batch(&batch).is_err());
    }

    #[tokio::test]
    async fn source_free_unnest_uses_original_df_schema_zip_and_binding() {
        let sql = "unnest([1, 2, 3]), 7 AS marker, unnest([4]) AS b";
        let policy = StatelessExprPolicy {
            max_batch_rows: 1,
            ..Default::default()
        };
        let compile = |sql: &'static str| {
            CompiledStatelessProjection::compile_source_free_async(sample_schema(), sql, policy)
        };
        let compiled = compile(sql).await.unwrap();
        let ctx =
            build_stateless_session(sample_schema(), None, ProjectionScope::SourceFree).unwrap();
        let original = checked_logical_plan(&ctx, &format!("SELECT {sql}"))
            .await
            .unwrap();
        assert_eq!(
            compiled.output_schema().as_ref(),
            original.schema().as_arrow()
        );
        assert_eq!(
            compiled.identity_hash(),
            compile(sql).await.unwrap().identity_hash()
        );
        assert_ne!(
            compiled.identity_hash(),
            compile("unnest([1, 2, 3]), 7 AS marker, unnest([5]) AS b")
                .await
                .unwrap()
                .identity_hash()
        );
        let (rows, weights) = compiled
            .evaluate_weighted(&sample_batch().slice(0, 1), &Int64Array::from(vec![-2]))
            .unwrap();
        assert_eq!(weights, Int64Array::from(vec![-2; 3]));
        assert_eq!(
            rows.column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap(),
            &Int64Array::from(vec![7; 3])
        );
        assert_eq!(
            rows.column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap(),
            &Int64Array::from(vec![Some(4), None, None])
        );
        let empty = compile("unnest([])").await.unwrap();
        assert_eq!(
            empty
                .evaluate_batch(&sample_batch().slice(0, 1))
                .unwrap()
                .num_rows(),
            0
        );
        for bad in [
            "unnest([1]) + 1",
            "unnest([1]), random()",
            "unnest([id])",
            "unnest(unnest([[1]]))",
        ] {
            assert!(compile(bad).await.is_err(), "{bad}");
        }
    }

    #[tokio::test]
    async fn bound_unnest_only_lowers_the_guarded_direct_scan() {
        let catalog = projection_catalog("src", true);
        let sql = "SELECT unnest(s.items) AS item FROM src AS s";
        let projection = bound_list_projection_sql(sql, &catalog).unwrap();
        let logical = try_plan_datafusion_generic_dag_view(
            sql,
            std::slice::from_ref(&catalog),
            "result",
            Default::default(),
        )
        .await
        .unwrap()
        .unwrap();
        let velorix_core::view_plan::VelorixLogicalViewExecutionV1::NativeDag { plan, .. } =
            &logical.execution
        else {
            panic!("expected a direct list scan DAG")
        };
        assert_eq!(plan.nodes.len(), 3);
        assert_eq!(plan.output_schema.columns[0].name, "item");
        assert!(plan.output_schema.columns[0].nullable);
        assert!(matches!(
            &plan.nodes[1].kind,
            velorix_core::view_plan::generic_dag::GenericDagNodeKindV1::DataFusionProject { projection_sql, .. }
                if projection_sql == &projection
        ));
        for bad in [
            "SELECT unnest(items) AS item FROM src WHERE false",
            "SELECT unnest(items) + 1 FROM src",
            "SELECT unnest(items), array_length(items) FROM src",
            "SELECT unnest(other.items) FROM src",
        ] {
            assert!(bound_list_projection_sql(bad, &catalog).is_none(), "{bad}");
        }
    }

    fn sample_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("s", DataType::Utf8, true),
        ]))
    }

    fn sample_batch() -> RecordBatch {
        RecordBatch::try_new(
            sample_schema(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("alpha"), None, Some("gamma")])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn fixed_binary_width_is_checked_before_planning_even_for_hidden_null_casts() {
        // Exercise extreme widths only at the AST boundary, never in a kernel.
        for sql in [
            "SELECT arrow_cast(NULL, 'FixedSizeBinary(2147483647)')",
            "SELECT arrow_cast(NULL, 'FixedSizeBinary(4294967297)') FROM src",
            "SELECT arrow_cast(NULL, 'FixedSizeBinary(-1)')",
            "SELECT arrow_cast(NULL, 'FixedSizeBinary(0)')",
            "SELECT arrow_cast(NULL, 'List(FixedSizeBinary(4097))')",
            "SELECT arrow_cast(NULL, 'Dictionary(Int32, FixedSizeBinary(4097))')",
            "SELECT arrow_cast(NULL, 'FixedSizeBinary(' || '4097)')",
            "SELECT CAST(NULL AS BINARY(4097))",
            "SELECT id FROM src WHERE EXISTS (SELECT 1 WHERE ARROW_CAST(NULL, 'FixedSizeBinary(4097)') IS NULL)",
            r#"WITH t AS (SELECT "arrow_cast"(NULL, 'FixedSizeBinary(4097)') AS b) SELECT arrow_typeof(b) FROM t"#,
        ] {
            assert!(
                matches!(checked_statement(sql), Err(StatelessExprError::AdmissionRejected(reason))
                    if reason.contains("FixedSizeBinary")),
                "{sql}"
            );
        }
        for sql in [
            "SELECT arrow_cast(NULL, 'FixedSizeBinary(4096)')",
            "SELECT arrow_cast(X'00', ('FixedSizeBinary(1)'))",
            "SELECT 'FixedSizeBinary(2147483647)' AS text_value",
        ] {
            checked_statement(sql).unwrap();
        }
    }

    #[tokio::test]
    async fn fixed_binary_width_guard_covers_scalar_filter_and_dag_without_fixed_inputs() {
        let cast = "arrow_cast(NULL, 'FixedSizeBinary(4097)')";
        let policy = StatelessExprPolicy::default();
        let projection = format!("arrow_typeof({cast}) AS ty");
        let predicate = format!("id > 0 AND {cast} IS NULL");
        for err in [
            CompiledStatelessProjection::compile_async(sample_schema(), &projection, policy)
                .await
                .unwrap_err(),
            CompiledStatelessProjection::compile_source_free_async(
                sample_schema(),
                &projection,
                policy,
            )
            .await
            .unwrap_err(),
            CompiledStatelessFilter::compile_async(sample_schema(), &predicate, policy)
                .await
                .unwrap_err(),
        ] {
            assert!(matches!(err, StatelessExprError::AdmissionRejected(reason)
                if reason.contains("FixedSizeBinary")));
        }
        let catalog = projection_catalog("src", false);
        let sql = format!("SELECT {projection} FROM src");
        assert!(
            try_plan_datafusion_scalar_view(&sql, &catalog, "out", None, Default::default())
                .await
                .is_err()
        );
        let sql = format!(
            "WITH t AS (SELECT items, {cast} AS b FROM src) SELECT items FROM t WHERE b IS NULL"
        );
        assert!(
            try_plan_datafusion_generic_dag_view(&sql, &[catalog], "out", Default::default())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn bounded_fixed_binary_cast_preserves_bytes_and_rejects_oversized_input_schema() {
        let policy = StatelessExprPolicy::default();
        let projection = CompiledStatelessProjection::compile_async(
            sample_schema(),
            "arrow_cast(X'00ff', 'FixedSizeBinary(2)') AS b",
            policy,
        )
        .await
        .unwrap();
        let batch = projection.evaluate_batch(&sample_batch()).unwrap();
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
            .unwrap();
        assert_eq!(values.len(), 3);
        assert_eq!(values.value(0), &[0, 255]);

        let schema = Arc::new(Schema::new(vec![Field::new(
            "b",
            DataType::FixedSizeBinary(4097),
            true,
        )]));
        assert!(matches!(
            CompiledStatelessProjection::compile_async(schema, "b", policy).await,
            Err(StatelessExprError::AdmissionRejected(_))
        ));
    }

    #[tokio::test]
    async fn evaluates_arrow_types_concat_null_and_arrays_via_datafusion() {
        let proj = CompiledStatelessProjection::compile_async(
            sample_schema(),
            "id, \
             arrow_cast(s, 'LargeUtf8') AS s_large, \
             arrow_cast(s, 'Utf8View') AS s_view, \
             s || ':' || arrow_cast(id, 'Utf8') AS op_concat, \
             concat(s, ':', arrow_cast(id, 'Utf8')) AS fn_concat, \
             make_array(id, id + 10) AS arr",
            StatelessExprPolicy::default(),
        )
        .await
        .expect("projection should compile");

        let out = proj.evaluate_batch(&sample_batch()).unwrap();
        assert_eq!(out.num_rows(), 3);
        assert_eq!(out.schema().field(1).data_type(), &DataType::LargeUtf8);
        assert_eq!(out.schema().field(2).data_type(), &DataType::Utf8View);

        let s_view = out
            .column(2)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(s_view.value(0), "alpha");
        assert!(s_view.is_null(1));
        assert_eq!(s_view.value(2), "gamma");

        let op_concat = out
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(op_concat.value(0), "alpha:1");
        assert!(op_concat.is_null(1), "|| must propagate NULL");
        assert_eq!(op_concat.value(2), "gamma:3");

        let fn_concat = out
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(fn_concat.value(0), "alpha:1");
        assert_eq!(fn_concat.value(1), ":2", "CONCAT must ignore NULL");
        assert_eq!(fn_concat.value(2), "gamma:3");

        let arr = out.column(5).as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(arr.value_length(0), 2);
    }

    #[tokio::test]
    async fn slices_batches_and_enforces_output_memory_cap() {
        let policy = StatelessExprPolicy {
            max_batch_rows: 1,
            max_output_bytes: 64 * 1024,
        };
        let proj = CompiledStatelessProjection::compile_async(
            sample_schema(),
            "id * 2 AS doubled, upper(s) AS up",
            policy,
        )
        .await
        .unwrap();
        let out = proj.evaluate_batch(&sample_batch()).unwrap();
        let doubled = out.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(doubled.values(), &[2, 4, 6]);

        let tight = CompiledStatelessProjection::compile_async(
            sample_schema(),
            "repeat(coalesce(s, 'x'), 100) AS big",
            StatelessExprPolicy {
                max_batch_rows: 4,
                max_output_bytes: 64,
            },
        )
        .await
        .unwrap();
        let err = tight.evaluate_batch(&sample_batch()).unwrap_err();
        assert!(
            matches!(err, StatelessExprError::OutputBytesExceeded { .. }),
            "expected OutputBytesExceeded, got {err:?}"
        );
    }

    #[tokio::test]
    async fn filters_with_sql_null_semantics() {
        let filter = CompiledStatelessFilter::compile_async(
            sample_schema(),
            "id >= 1 AND s <> 'alpha'",
            StatelessExprPolicy::default(),
        )
        .await
        .unwrap();
        let out = filter.filter_batch(&sample_batch()).unwrap();
        assert_eq!(out.num_rows(), 1);
        let ids = out.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ids.values(), &[3]);
    }

    #[tokio::test]
    async fn admission_fails_closed_on_volatile_stateful_and_subqueries() {
        for bad_sql in [
            "random() AS r",
            "now() AS t",
            "count(id) AS c",
            "row_number() OVER (ORDER BY id) AS rn",
            "(SELECT 1) AS sub",
        ] {
            let err = CompiledStatelessProjection::compile_async(
                sample_schema(),
                bad_sql,
                StatelessExprPolicy::default(),
            )
            .await
            .expect_err(&format!("must reject: {bad_sql}"));
            assert!(
                matches!(err, StatelessExprError::AdmissionRejected(_)),
                "{bad_sql}: got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn date_trunc_overflow_returns_clean_error_not_panic() {
        let proj = CompiledStatelessProjection::compile_async(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            "date_trunc('year', arrow_cast(TIMESTAMP '1677-09-22 00:00:00', 'Timestamp(Nanosecond, None)')) AS bad",
            StatelessExprPolicy::default(),
        )
        .await
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::clone(proj.input_schema()),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        let err = proj.evaluate_batch(&batch).unwrap_err();
        assert!(
            matches!(err, StatelessExprError::EvaluationFailed(_)),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn session_zone_binds_expression_identity_even_when_schema_is_unchanged() {
        let policy = StatelessExprPolicy::default();
        let compile = |zone| {
            CompiledStatelessProjection::compile_with_zone(
                sample_schema(),
                "id + 1 AS n",
                policy,
                zone,
            )
        };
        let unset = compile(None).await.unwrap();
        let utc = compile(Some("UTC")).await.unwrap();
        assert_eq!(unset.output_schema(), utc.output_schema());
        assert_ne!(unset.identity_hash(), utc.identity_hash());
        assert!(compile(Some("Not/AZone")).await.is_err());
        let filter = |zone| {
            CompiledStatelessFilter::compile_with_zone(sample_schema(), "id > 0", policy, zone)
        };
        assert_ne!(
            filter(Some("UTC")).await.unwrap().identity_hash(),
            filter(Some("America/Denver"))
                .await
                .unwrap()
                .identity_hash()
        );
    }

    #[tokio::test]
    async fn identity_hash_is_deterministic_and_schema_sensitive() {
        let p1 = CompiledStatelessProjection::compile_async(
            sample_schema(),
            "id + 1 AS next_id",
            StatelessExprPolicy::default(),
        )
        .await
        .unwrap();
        let p2 = CompiledStatelessProjection::compile_async(
            sample_schema(),
            "id + 1 AS next_id",
            StatelessExprPolicy::default(),
        )
        .await
        .unwrap();
        let p3 = CompiledStatelessProjection::compile_async(
            sample_schema(),
            "id + 2 AS next_id",
            StatelessExprPolicy::default(),
        )
        .await
        .unwrap();
        assert!(p1.identity_hash().starts_with("sha256:"));
        assert_eq!(p1.identity_hash(), p2.identity_hash());
        assert_ne!(p1.identity_hash(), p3.identity_hash());
    }

    #[tokio::test]
    async fn standing_runtime_applies_filters_projects_checkpoints_restores_and_rejects_tamper() {
        use velorix_core::standing_program::{
            BuiltinRuntimeIdentity, EpochIdempotencyKey, NativeCodePolicy, RelationInputBatch,
            RelationInputEncodingV1, ScopedViewId, SnapshotPageRequest, StandingProgramIdentity,
            StandingProgramRuntime, StandingProgramRuntimeError,
        };
        use velorix_core::view_contract::{ColumnSchema, RelationSchema, SqlDataType};

        let digest = |s: &[u8]| stable_bytes_hash(s);
        let input_schema = RelationSchema {
            relation_id: "ticks".into(),
            relation_name: "ticks".into(),
            relation_version: "v1".into(),
            schema_fingerprint: digest(b"input"),
            columns: vec![
                ColumnSchema {
                    name: "id".into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
                ColumnSchema {
                    name: "s".into(),
                    data_type: SqlDataType::Utf8,
                    nullable: true,
                },
            ],
            primary_key: vec!["id".into()],
        };
        let output_schema = RelationSchema {
            relation_id: "ticks_df_view".into(),
            relation_name: "ticks_df_view".into(),
            relation_version: "v1".into(),
            schema_fingerprint: digest(b"output"),
            columns: vec![
                ColumnSchema {
                    name: "id".into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
                ColumnSchema {
                    name: "s_large".into(),
                    data_type: SqlDataType::Utf8,
                    nullable: true,
                },
            ],
            primary_key: vec!["id".into()],
        };
        let identity = StandingProgramIdentity {
            tenant_id: "t1".into(),
            program_id: "p1".into(),
            view_ids: vec!["ticks_df_view".into()],
            sql_hash: digest(b"sql"),
            input_catalog_hash: digest(b"cat"),
            output_schema_hash: digest(b"out"),
            planner_identity: DATAFUSION_SCALAR_BACKEND_ID.into(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: "datafusion-stateless-physical-expr".into(),
                version: "56.0.0".into(),
            }],
            runtime_capabilities: Vec::new(),
            runtime_compatibility: "velorix-datafusion-scalar-v1".into(),
            checkpoint_codec_identity: DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1.into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        };

        let mut rt = DataFusionStatelessRuntime::new_async(
            identity.clone(),
            input_schema.clone(),
            output_schema,
            sample_schema(),
            "id, arrow_cast(s, 'LargeUtf8') AS s_large, arrow_cast(s, 'Utf8View') AS s_view, s || ':' || arrow_cast(id, 'Utf8') AS op_concat, concat(s, ':', arrow_cast(id, 'Utf8')) AS fn_concat, make_array(id, id + 10) AS arr".into(),
            Some("id >= 2".into()),
            None,
            StatelessExprPolicy::default(),
        )
        .await
        .unwrap();

        let batch1 = RecordBatch::try_new(
            sample_schema(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("drop"), None])),
            ],
        )
        .unwrap();
        let batch2 = RecordBatch::try_new(
            sample_schema(),
            vec![
                Arc::new(Int64Array::from(vec![3])),
                Arc::new(StringArray::from(vec![Some("keep")])),
            ],
        )
        .unwrap();

        let commit1 = rt
            .apply_changes(
                1,
                EpochIdempotencyKey::new("e1").unwrap(),
                vec![RelationInputBatch {
                    encoding: RelationInputEncodingV1::SourceRelationV1,
                    relation_id: "ticks".into(),
                    relation_version: "v1".into(),
                    stream_id: "s0".into(),
                    partition_id: 0,
                    schema_fingerprint: input_schema.schema_fingerprint.clone(),
                    start_offset_inclusive: 0,
                    end_offset_exclusive: 2,
                    event_time_watermark: None,
                    batches: vec![batch1],
                }],
            )
            .unwrap();
        assert_eq!(commit1.logical_epoch, 1);

        let _ = rt
            .apply_changes(
                2,
                EpochIdempotencyKey::new("e2").unwrap(),
                vec![RelationInputBatch {
                    encoding: RelationInputEncodingV1::SourceRelationV1,
                    relation_id: "ticks".into(),
                    relation_version: "v1".into(),
                    stream_id: "s0".into(),
                    partition_id: 0,
                    schema_fingerprint: input_schema.schema_fingerprint.clone(),
                    start_offset_inclusive: 2,
                    end_offset_exclusive: 3,
                    event_time_watermark: None,
                    batches: vec![batch2],
                }],
            )
            .unwrap();

        // Idempotent replay succeeds without duplicating rows.
        let replay = rt
            .apply_changes(2, EpochIdempotencyKey::new("e2").unwrap(), Vec::new())
            .unwrap();
        assert_eq!(replay.logical_epoch, 2);
        let total_rows: usize = replay.output_batches[0]
            .batches
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(total_rows, 2);

        // Non-monotonic epoch & idempotency conflict fail closed.
        assert!(matches!(
            rt.apply_changes(2, EpochIdempotencyKey::new("e3").unwrap(), Vec::new()),
            Err(StandingProgramRuntimeError::NonMonotonicLogicalEpoch { .. })
        ));
        assert!(matches!(
            rt.apply_changes(3, EpochIdempotencyKey::new("e2").unwrap(), Vec::new()),
            Err(StandingProgramRuntimeError::IdempotencyKeyConflict { .. })
        ));

        let checkpoint = rt.checkpoint().unwrap();
        let restored = DataFusionStatelessRuntime::restore(checkpoint.clone()).unwrap();
        let page = restored
            .materialized_view_page(
                ScopedViewId {
                    tenant_id: "t1".into(),
                    program_id: "p1".into(),
                    view_id: "ticks_df_view".into(),
                },
                SnapshotPageRequest {
                    committed_epoch: Some(2),
                    page_token: None,
                    max_rows: None,
                },
            )
            .unwrap();
        assert_eq!(page.logical_epoch, 2);
        let total_restored: usize = page.batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_restored, 2);
        assert_eq!(
            page.batches[0].schema().field(1).data_type(),
            &DataType::LargeUtf8
        );
        assert_eq!(
            page.batches[0].schema().field(2).data_type(),
            &DataType::Utf8View
        );
        let op0 = page.batches[0]
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(op0.is_null(0), "|| must propagate NULL across restore");
        let fn0 = page.batches[0]
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(fn0.value(0), ":2", "CONCAT must ignore NULL across restore");

        // Tampered content hash fails closed on restore.
        let mut tampered = checkpoint.clone();
        tampered.state_root.content_hash = "sha256:0000".into();
        let err = DataFusionStatelessRuntime::restore(tampered)
            .err()
            .expect("tampered content hash must fail restore");
        assert!(
            err.to_string().contains("content")
                || err.to_string().contains("hash")
                || err.to_string().contains("checkpoint"),
            "unexpected tampered restore error: {err}"
        );

        // Public standing runtime restore factory routes DataFusionScalar codec.
        let via_factory = crate::materialized_view_runtime::restore_standing_runtime_with_limits(
            checkpoint,
            crate::materialized_view_runtime::RuntimeResourceLimits::default(),
        )
        .expect("factory restore should route DataFusionScalar codec");
        assert_eq!(via_factory.logical_epoch(), 2);
        let factory_page = via_factory
            .materialized_view_page(
                ScopedViewId {
                    tenant_id: "t1".into(),
                    program_id: "p1".into(),
                    view_id: "ticks_df_view".into(),
                },
                SnapshotPageRequest {
                    committed_epoch: Some(2),
                    page_token: None,
                    max_rows: None,
                },
            )
            .unwrap();
        assert_eq!(
            factory_page
                .batches
                .iter()
                .map(|b| b.num_rows())
                .sum::<usize>(),
            2
        );
    }

    #[tokio::test]
    async fn dictionary_struct_and_decimal128_serialize_to_delta_json() {
        use velorix_core::standing_program::{
            BuiltinRuntimeIdentity, EpochIdempotencyKey, NativeCodePolicy, RelationInputBatch,
            RelationInputEncodingV1, StandingProgramIdentity, StandingProgramRuntime,
        };
        use velorix_core::view_contract::{ColumnSchema, RelationSchema, SqlDataType};

        let digest = |s: &[u8]| stable_bytes_hash(s);
        let input_schema = RelationSchema {
            relation_id: "ticks".into(),
            relation_name: "ticks".into(),
            relation_version: "v1".into(),
            schema_fingerprint: digest(b"input"),
            columns: vec![
                ColumnSchema {
                    name: "id".into(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                },
                ColumnSchema {
                    name: "s".into(),
                    data_type: SqlDataType::Utf8,
                    nullable: true,
                },
            ],
            primary_key: vec!["id".into()],
        };
        let output_schema = RelationSchema {
            relation_id: "ticks_rich".into(),
            relation_name: "ticks_rich".into(),
            relation_version: "v1".into(),
            schema_fingerprint: digest(b"output-rich"),
            columns: vec![
                ColumnSchema {
                    name: "d".into(),
                    data_type: SqlDataType::Utf8,
                    nullable: true,
                },
                ColumnSchema {
                    name: "st".into(),
                    data_type: SqlDataType::Utf8,
                    nullable: false,
                },
                ColumnSchema {
                    name: "dec".into(),
                    data_type: SqlDataType::Utf8,
                    nullable: true,
                },
            ],
            primary_key: Vec::new(),
        };
        let identity = StandingProgramIdentity {
            tenant_id: "t1".into(),
            program_id: "p-rich".into(),
            view_ids: vec!["ticks_rich".into()],
            sql_hash: digest(b"sql-rich"),
            input_catalog_hash: digest(b"cat-rich"),
            output_schema_hash: digest(b"out-rich"),
            planner_identity: DATAFUSION_SCALAR_BACKEND_ID.into(),
            builtin_runtime_identities: vec![BuiltinRuntimeIdentity {
                name: "datafusion-stateless-physical-expr".into(),
                version: "56.0.0".into(),
            }],
            runtime_capabilities: Vec::new(),
            runtime_compatibility: "velorix-datafusion-scalar-v1".into(),
            checkpoint_codec_identity: DATAFUSION_SCALAR_CHECKPOINT_CODEC_V1.into(),
            native_code_policy: NativeCodePolicy::DisabledNoExternalDependencies,
        };
        let mut rt = DataFusionStatelessRuntime::new_async(
            identity,
            input_schema.clone(),
            output_schema,
            sample_schema(),
            "arrow_cast(s, 'Dictionary(Int32, Utf8)') AS d, \
             named_struct('k', id, 'v', s) AS st, \
             arrow_cast(id * 125, 'Decimal128(10, 2)') AS dec"
                .into(),
            None,
            None,
            StatelessExprPolicy::default(),
        )
        .await
        .unwrap();

        let commit = rt
            .apply_changes(
                1,
                EpochIdempotencyKey::new("rich-1").unwrap(),
                vec![RelationInputBatch {
                    encoding: RelationInputEncodingV1::SourceRelationV1,
                    relation_id: "ticks".into(),
                    relation_version: "v1".into(),
                    stream_id: "s0".into(),
                    partition_id: 0,
                    schema_fingerprint: input_schema.schema_fingerprint.clone(),
                    start_offset_inclusive: 0,
                    end_offset_exclusive: 3,
                    event_time_watermark: None,
                    batches: vec![sample_batch()],
                }],
            )
            .unwrap();
        let records = commit.output_deltas[0].delta.records();
        assert_eq!(records.len(), 3);
        let r0 = records[0].value.as_json();
        assert_eq!(r0["d"], serde_json::json!("alpha"));
        assert_eq!(r0["st"], serde_json::json!({"k": 1, "v": "alpha"}));
        assert_eq!(r0["dec"], serde_json::json!("125.00"));
        let r1 = records[1].value.as_json();
        assert!(r1["d"].is_null());
        assert_eq!(r1["st"], serde_json::json!({"k": 2, "v": null}));
        assert_eq!(r1["dec"], serde_json::json!("250.00"));
    }

    #[tokio::test]
    async fn binary_decimal_and_temporal_units_roundtrip_via_datafusion_scalar() {
        use velorix_core::view_contract::SqlDataType;
        assert_eq!(
            arrow_data_type_to_sql(&DataType::Decimal128(10, 2)),
            Some(SqlDataType::Decimal {
                precision: 10,
                scale: 2
            })
        );
        assert_eq!(
            arrow_data_type_to_sql(&DataType::BinaryView),
            Some(SqlDataType::Varbinary)
        );
        assert_eq!(
            arrow_data_type_to_sql(&DataType::FixedSizeBinary(4)),
            Some(SqlDataType::Binary { length: 4 })
        );
        assert_eq!(
            arrow_data_type_to_sql(&DataType::Time32(arrow::datatypes::TimeUnit::Second)),
            Some(SqlDataType::Time)
        );
        assert_eq!(
            arrow_data_type_to_sql(&DataType::Date64),
            Some(SqlDataType::Date)
        );
        assert_eq!(
            arrow_data_type_to_sql(&DataType::Timestamp(
                arrow::datatypes::TimeUnit::Millisecond,
                Some("UTC".into())
            )),
            Some(SqlDataType::Timestamp {
                timezone: Some("UTC".into())
            })
        );

        let proj = CompiledStatelessProjection::compile_async(
            sample_schema(),
            "arrow_cast(coalesce(s, 'z'), 'Binary') AS bin, \
             arrow_cast(coalesce(s, 'z'), 'LargeBinary') AS lbin, \
             arrow_cast('2020-09-08', 'Date64') AS d64, \
             arrow_cast('2020-09-08T12:00:00', 'Timestamp(ms)') AS ts_ms",
            StatelessExprPolicy::default(),
        )
        .await
        .unwrap();
        let out = proj.evaluate_batch(&sample_batch()).unwrap();
        let bin_hex = arrow_scalar_value_to_json(out.column(0).as_ref(), 0).unwrap();
        assert_eq!(bin_hex, serde_json::json!(hex::encode(b"alpha")));
        let lbin_hex = arrow_scalar_value_to_json(out.column(1).as_ref(), 1).unwrap();
        assert_eq!(lbin_hex, serde_json::json!(hex::encode(b"z")));
        assert!(arrow_scalar_value_to_json(out.column(2).as_ref(), 0)
            .unwrap()
            .is_i64());
        assert!(arrow_scalar_value_to_json(out.column(3).as_ref(), 0)
            .unwrap()
            .is_i64());
    }

    #[tokio::test]
    async fn change_batch_filter_and_project_preserve_signed_weights_for_windows_and_aggs() {
        use super::super::native_dag_engine::ChangeBatch;
        use arrow::array::Int64Array;

        let schema = Arc::new(Schema::new(vec![
            Field::new("ts_ns", DataType::Int64, false),
            Field::new("tag", DataType::Utf8, true),
        ]));
        let rows = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![
                    1_599_566_405_000_000_000i64,
                    1_599_566_415_000_000_000i64,
                    1_599_566_405_000_000_000i64,
                    1_599_566_490_000_000_000i64,
                ])),
                Arc::new(StringArray::from(vec![
                    Some("hot"),
                    None,
                    Some("hot"),
                    Some("cold"),
                ])),
            ],
        )
        .unwrap();
        let weights = Int64Array::from(vec![1, 5, -1, 3]);
        let input = ChangeBatch::new(rows, weights).unwrap();

        let policy = StatelessExprPolicy {
            max_batch_rows: 2,
            max_output_bytes: 64 * 1024,
        };
        // Pre-window/pre-join filter drops NULL tag (weight 5) and keeps signed pairs.
        let filter =
            CompiledStatelessFilter::compile_async(Arc::clone(&schema), "tag <> 'drop'", policy)
                .await
                .unwrap();
        let filtered = filter.filter_change_batch(&input).unwrap();
        assert_eq!(filtered.rows.num_rows(), 3);
        assert_eq!(filtered.weights.values(), &[1, -1, 3]);

        // Pre-window bucket assignment + Utf8View projection keeps weights 1:1.
        let proj = CompiledStatelessProjection::compile_async(
            Arc::clone(&schema),
            "date_bin(interval '60 seconds', to_timestamp_nanos(ts_ns)) AS bucket, \
             arrow_cast(tag, 'Utf8View') AS tag_view",
            policy,
        )
        .await
        .unwrap();
        let projected = proj.evaluate_change_batch(&filtered).unwrap();
        assert_eq!(projected.rows.num_rows(), 3);
        assert_eq!(projected.weights.values(), &[1, -1, 3]);
        assert_eq!(
            projected.rows.schema().field(1).data_type(),
            &DataType::Utf8View
        );
        // The matching insert (+1) and retraction (-1) for bucket 0 cancel cleanly.
        let tag_view = projected
            .rows
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        let hot_net: i64 = (0..projected.rows.num_rows())
            .filter(|&i| tag_view.value(i) == "hot")
            .map(|i| projected.weights.value(i))
            .sum();
        assert_eq!(hot_net, 0);

        // Weight length mismatch fails closed.
        let bad_weights = Int64Array::from(vec![1]);
        assert!(proj
            .evaluate_weighted(&filtered.rows, &bad_weights)
            .unwrap_err()
            .to_string()
            .contains("weight array must match batch row count"));
        assert!(filter
            .filter_weighted(&input.rows, &bad_weights)
            .unwrap_err()
            .to_string()
            .contains("weight array must match batch row count"));
    }
}
