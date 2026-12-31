//! Internal typed relational DAG planning. This module does not admit or execute views.

mod aggregate_projection;
pub(super) use aggregate_projection::grouped_column_name;
mod closed_scalar;
mod unnest;
pub use unnest::bound_unnest_projection_sql;

use super::*;

/// Identity of a field emitted by an internal node; not a relation or SQL name.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GenericDagFieldIdV1 {
    pub node_id: String,
    pub ordinal: u32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GenericDagFieldV1 {
    pub id: GenericDagFieldIdV1,
    pub name: String,
    pub data_type: SqlDataType,
    pub nullable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub physical_arrow_type: Option<crate::relation::ArrowPhysicalTypeV1>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GenericDagExprBindingV1 {
    pub column_id: String,
    pub field: GenericDagFieldIdV1,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GenericDagExprV1 {
    pub program: TypedExprProgramV1,
    pub bindings: Vec<GenericDagExprBindingV1>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum GenericDagAggregateV1 {
    Count {
        input: Option<GenericDagExprV1>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    Sum {
        input: GenericDagExprV1,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    Min {
        input: GenericDagExprV1,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    Max {
        input: GenericDagExprV1,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    Avg {
        input: GenericDagExprV1,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    Median {
        input: GenericDagExprV1,
    },
    PercentileCont {
        input: GenericDagExprV1,
        percentile_bits: u64,
        descending: bool,
    },
    BoolAnd {
        input: GenericDagExprV1,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    BoolOr {
        input: GenericDagExprV1,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    BitAnd {
        input: GenericDagExprV1,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    BitOr {
        input: GenericDagExprV1,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    BitXor {
        input: GenericDagExprV1,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    VarPop {
        input: GenericDagExprV1,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    VarSamp {
        input: GenericDagExprV1,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    StddevPop {
        input: GenericDagExprV1,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    StddevSamp {
        input: GenericDagExprV1,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    StringAgg {
        input: GenericDagExprV1,
        delimiter: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        distinct: bool,
    },
    AnyValue {
        input: GenericDagExprV1,
    },
}

impl GenericDagAggregateV1 {
    pub fn is_distinct(&self) -> bool {
        match self {
            Self::Count { distinct, .. }
            | Self::Sum { distinct, .. }
            | Self::Min { distinct, .. }
            | Self::Max { distinct, .. }
            | Self::Avg { distinct, .. }
            | Self::BoolAnd { distinct, .. }
            | Self::BoolOr { distinct, .. }
            | Self::BitAnd { distinct, .. }
            | Self::BitOr { distinct, .. }
            | Self::BitXor { distinct, .. }
            | Self::VarPop { distinct, .. }
            | Self::VarSamp { distinct, .. }
            | Self::StddevPop { distinct, .. }
            | Self::StddevSamp { distinct, .. }
            | Self::StringAgg { distinct, .. } => *distinct,
            Self::Median { .. } | Self::PercentileCont { .. } | Self::AnyValue { .. } => false,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum GenericDagAggregateOutputV1 {
    Group { index: usize },
    Aggregate { index: usize },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GenericDagJoinKindV1 {
    Inner,
    Left,
    Right,
    Full,
    LeftSemi,
    LeftAnti,
    LeftMark,
    /// Uncorrelated single-column IN. One key ordinal per side, bound to
    /// the producer's field ID; see [`supports_left_in_mark_keys`]. Filter
    /// the RHS upstream: neither join filter field may be set. Preserve the
    /// left names, types, layouts, order and nullability, then append a
    /// distinct, nullable Boolean with no layout override. All output IDs
    /// belong to this join and use zero-based output ordinals.
    ///
    /// A match wins, an empty RHS is false even for a null probe, and
    /// otherwise a null probe or a null RHS key makes the result unknown.
    /// NOT IN negates this mark in a subsequent expression, not in the join.
    LeftInMark,
}

/// IN uses exact stored-key equality, without coercion. Both fields must
/// have the same logical type and layout: Bool, signed/unsigned integers
/// (8/16/32/64 bits), Decimal128 (1 <= precision <= 38, scale <= precision),
/// Date32, timezone-free nanosecond timestamps, or UTF-8 (ordinary,
/// LargeUtf8, or Utf8View). Only the latter two layouts use an override.
/// Floating-point bit patterns are not a SQL equality contract.
/// Null *values* are legal on either side, but an untyped Null key is not.
pub fn supports_left_in_mark_keys(left: &GenericDagFieldV1, right: &GenericDagFieldV1) -> bool {
    if left.data_type != right.data_type || left.physical_arrow_type != right.physical_arrow_type {
        return false;
    }
    match (&left.data_type, &left.physical_arrow_type) {
        (
            SqlDataType::Bool
            | SqlDataType::Int8
            | SqlDataType::Int16
            | SqlDataType::Int32
            | SqlDataType::Int64
            | SqlDataType::UInt8
            | SqlDataType::UInt16
            | SqlDataType::UInt32
            | SqlDataType::UInt64
            | SqlDataType::Date
            | SqlDataType::Timestamp { timezone: None },
            None,
        ) => true,
        (SqlDataType::Decimal { precision, scale }, None) => {
            (1..=38).contains(precision) && scale <= precision
        }
        (
            SqlDataType::Utf8,
            None | Some(ArrowPhysicalTypeV1::LargeUtf8 | ArrowPhysicalTypeV1::Utf8View),
        ) => true,
        _ => false,
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GenericDagOrderSpecV1 {
    pub ordinal: usize,
    pub descending: bool,
    pub nulls_first: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GenericDagWindowFrameUnitsV1 {
    Rows,
    Range,
    Groups,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum GenericDagWindowBoundV1 {
    UnboundedPreceding,
    Preceding { offset: u64 },
    CurrentRow,
    Following { offset: u64 },
    UnboundedFollowing,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GenericDagWindowFrameV1 {
    pub units: GenericDagWindowFrameUnitsV1,
    pub start: GenericDagWindowBoundV1,
    pub end: GenericDagWindowBoundV1,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum GenericDagAnalyticFuncV1 {
    RowNumber,
    Rank,
    DenseRank,
    Ntile {
        buckets: u64,
    },
    PercentRank,
    CumeDist,
    Lag {
        input: usize,
        offset: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        default_value: Option<ScalarLiteralV1>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        ignore_nulls: bool,
    },
    Lead {
        input: usize,
        offset: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        default_value: Option<ScalarLiteralV1>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        ignore_nulls: bool,
    },
    FirstValue {
        input: usize,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        ignore_nulls: bool,
    },
    LastValue {
        input: usize,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        ignore_nulls: bool,
    },
    NthValue {
        input: usize,
        n: u64,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        ignore_nulls: bool,
    },
    Sum {
        input: usize,
    },
    Count {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input: Option<usize>,
    },
    Min {
        input: usize,
    },
    Max {
        input: usize,
    },
    Avg {
        input: usize,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GenericDagWindowExprV1 {
    pub func: GenericDagAnalyticFuncV1,
    pub partition_by: Vec<usize>,
    pub order_by: Vec<GenericDagOrderSpecV1>,
    pub frame: GenericDagWindowFrameV1,
    pub output_type: SqlDataType,
    pub nullable: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum GenericDagWindowKindV1 {
    Tumble { size_ns: i64 },
    Hop { slide_ns: i64, size_ns: i64 },
    Cumulate { step_ns: i64, size_ns: i64 },
}

pub const NATIVE_DAG_MAX_HOP_FANOUT: i128 = 1_024;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum GenericDagNodeKindV1 {
    Values {
        rows: Vec<Vec<TypedExprProgramV1>>,
    },
    Scan {
        relation: LogicalPlanRelationRef,
        source_column_ids: Vec<String>,
    },
    Filter {
        input: String,
        predicate: GenericDagExprV1,
    },
    Project {
        input: String,
        expressions: Vec<GenericDagExprV1>,
    },
    DataFusionFilter {
        input: String,
        backend_id: String,
        predicate_sql: String,
    },
    DataFusionProject {
        input: String,
        backend_id: String,
        projection_sql: String,
    },
    Join {
        left: String,
        right: String,
        join_kind: GenericDagJoinKindV1,
        left_keys: Vec<usize>,
        right_keys: Vec<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter_sql: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter_backend_id: Option<String>,
    },
    UnionAll {
        inputs: Vec<String>,
    },
    Aggregate {
        input: String,
        group_keys: Vec<GenericDagExprV1>,
        aggregates: Vec<GenericDagAggregateV1>,
        output: Vec<GenericDagAggregateOutputV1>,
    },
    AnalyticWindow {
        input: String,
        windows: Vec<GenericDagWindowExprV1>,
    },
    EventTimeWindowAssign {
        input: String,
        time_ordinal: usize,
        window_kind: GenericDagWindowKindV1,
        lateness_allowance_ns: i64,
    },
    WatermarkGate {
        input: String,
        window_end_ordinal: usize,
        watermark_sources: Vec<String>,
        lateness_allowance_ns: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        correction_horizon_ns: Option<i64>,
    },
    Output {
        input: String,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GenericDagNodeV1 {
    pub node_id: String,
    pub fields: Vec<GenericDagFieldV1>,
    pub kind: GenericDagNodeKindV1,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GenericLogicalInputV1 {
    pub port_id: String,
    pub producer_node_id: String,
    pub fields: Vec<GenericDagFieldV1>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GenericDagPlanV1 {
    pub schema_version: u32,
    pub view_sql: String,
    pub sql_hash: String,
    pub input_relations: Vec<LogicalPlanRelationRef>,
    pub output_schema: RelationSchema,
    /// Read-time order of the published bag, never a sort of an internal edge.
    pub output_order: Vec<OutputSortKey>,
    pub nodes: Vec<GenericDagNodeV1>,
    pub output_node_id: String,
}

/// A SQL-visible scope is distinct from the internal identity of its fields.
/// A missing qualifier is intentional for an anonymous derived table.
#[derive(Clone, Debug)]
pub struct GenericDagScopeV1 {
    pub qualifier: Option<Ident>,
    pub fields: Vec<(Ident, GenericDagFieldV1)>,
}

fn canonical_identifier(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

pub(super) fn identifier_matches(reference: &Ident, output: &Ident) -> bool {
    canonical_identifier(reference) == canonical_identifier(output)
}

impl GenericDagScopeV1 {
    pub fn resolve(&self, expr: &Expr) -> Result<&GenericDagFieldV1, ViewPlanError> {
        let name = match expr {
            Expr::Identifier(name) => name,
            Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                let Some(qualifier) = &self.qualifier else {
                    return unsupported("anonymous derived input has no visible qualifier");
                };
                if !identifier_matches(&parts[0], qualifier) {
                    return unsupported("column qualifier does not match its visible source");
                }
                &parts[1]
            }
            _ => return unsupported("expected a column reference"),
        };
        let mut found = self
            .fields
            .iter()
            .filter(|(visible, _)| identifier_matches(name, visible));
        let Some((_, field)) = found.next() else {
            return unsupported("column is not in the visible source");
        };
        if found.next().is_some() {
            return unsupported("column reference is ambiguous");
        }
        Ok(field)
    }
}

struct PlannedSource {
    node_id: String,
    scope: GenericDagScopeV1,
}

struct Planner<'a> {
    catalogs: &'a [VelorixRelationCatalogV1],
    nodes: Vec<GenericDagNodeV1>,
    used_roots: BTreeSet<String>,
    budget: ScalarExpressionBudget,
}

fn scalar_type(data_type: &SqlDataType) -> Result<RuntimeScalarTypeV1, ViewPlanError> {
    Ok(match data_type {
        SqlDataType::Null => RuntimeScalarTypeV1::Null,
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
            scale: i8::try_from(*scale).map_err(|_| ViewPlanError::UnsupportedShape {
                reason: "generic DAG decimal scale exceeds i8".into(),
            })?,
        },
        SqlDataType::Utf8 => RuntimeScalarTypeV1::Utf8,
        SqlDataType::Date => RuntimeScalarTypeV1::Date32,
        SqlDataType::Timestamp { timezone: None } => RuntimeScalarTypeV1::TimestampNanosecond,
        _ => return unsupported("generic DAG input type is outside its typed scalar contract"),
    })
}

// Scans retain the catalog's string layout. Only dictionary keys are decoded
// at the source boundary, leaving ordinary Utf8 values for scalar expressions.
fn scan_layout(physical: &ArrowPhysicalTypeV1) -> Option<&ArrowPhysicalTypeV1> {
    match physical {
        ArrowPhysicalTypeV1::LargeUtf8 | ArrowPhysicalTypeV1::Utf8View => Some(physical),
        _ => None,
    }
}

impl Planner<'_> {
    fn push(
        &mut self,
        kind: GenericDagNodeKindV1,
        columns: Vec<(Ident, SqlDataType, bool)>,
        qualifier: Option<Ident>,
    ) -> Result<PlannedSource, ViewPlanError> {
        self.push_with_layouts(
            kind,
            columns
                .into_iter()
                .map(|(name, ty, nullable)| (name, ty, nullable, None)),
            qualifier,
        )
    }

    fn push_with_layouts<I>(
        &mut self,
        kind: GenericDagNodeKindV1,
        columns: I,
        qualifier: Option<Ident>,
    ) -> Result<PlannedSource, ViewPlanError>
    where
        I: ExactSizeIterator<Item = (Ident, SqlDataType, bool, Option<ArrowPhysicalTypeV1>)>,
    {
        if !(1..=crate::view_contract::MAX_RELATION_COLUMNS).contains(&columns.len()) {
            return unsupported("generic DAG node output width is invalid");
        }
        let node_id = format!("node_{}", self.nodes.len());
        let mut scope_fields = Vec::with_capacity(columns.len());
        for (ordinal, (name, data_type, nullable, physical_arrow_type)) in columns.enumerate() {
            scalar_type(&data_type)?;
            let ordinal = u32::try_from(ordinal).map_err(|_| ViewPlanError::UnsupportedShape {
                reason: "generic DAG output width is invalid".into(),
            })?;
            let field = GenericDagFieldV1 {
                id: GenericDagFieldIdV1 {
                    node_id: node_id.clone(),
                    ordinal,
                },
                name: canonical_identifier(&name),
                data_type,
                nullable,
                physical_arrow_type,
            };
            scope_fields.push((name, field));
        }
        self.nodes.push(GenericDagNodeV1 {
            node_id: node_id.clone(),
            fields: scope_fields
                .iter()
                .map(|(_, field)| field.clone())
                .collect(),
            kind,
        });
        Ok(PlannedSource {
            node_id,
            scope: GenericDagScopeV1 {
                qualifier,
                fields: scope_fields,
            },
        })
    }

    fn compile(
        &mut self,
        expr: &Expr,
        scope: &GenericDagScopeV1,
    ) -> Result<GenericDagExprV1, ViewPlanError> {
        let mut bindings = BTreeMap::new();
        for (_, field) in &scope.fields {
            bindings.insert(format!("field_{}", field.id.ordinal), field.id.clone());
        }
        let resolve = |expr: &Expr| {
            let field = scope.resolve(expr)?;
            Ok(TypedExprNodeV1 {
                result_type: scalar_type(&field.data_type)?,
                nullable: field.nullable,
                kind: TypedExprKindV1::Column {
                    column_id: format!("field_{}", field.id.ordinal),
                },
            })
        };
        let program = compile_typed_scalar_with_resolver(expr, &resolve, &mut self.budget)?;
        let mut referenced = Vec::new();
        collect_typed_expr_column_ids(&program.root, &mut referenced);
        let bindings = referenced
            .into_iter()
            .map(|column_id| {
                bindings
                    .get(&column_id)
                    .cloned()
                    .map(|field| GenericDagExprBindingV1 { column_id, field })
                    .ok_or_else(|| ViewPlanError::UnsupportedShape {
                        reason: "generic DAG expression has an unbound field".into(),
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(GenericDagExprV1 { program, bindings })
    }

    fn query(&mut self, query: &Query, depth: usize) -> Result<PlannedSource, ViewPlanError> {
        if depth > 64 {
            return unsupported("generic DAG nesting limit exceeded");
        }
        validate_query_level_clauses(query, false)?;
        self.set(&query.body, depth)
    }

    fn set(&mut self, body: &SetExpr, depth: usize) -> Result<PlannedSource, ViewPlanError> {
        if depth > 64 {
            return unsupported("generic DAG nesting limit exceeded");
        }
        match body {
            SetExpr::Query(query) => self.query(query, depth + 1),
            SetExpr::Select(select) => self.select(select, depth + 1),
            SetExpr::Values(values) => self.values(values, None),
            SetExpr::SetOperation {
                op: SetOperator::Union,
                set_quantifier: SetQuantifier::All,
                left,
                right,
            } => {
                let left = self.set(left, depth + 1)?;
                let right = self.set(right, depth + 1)?;
                if left.scope.fields.len() != right.scope.fields.len() {
                    return unsupported("UNION ALL input widths differ");
                }
                let mut columns = Vec::new();
                for ((name, a), (_, b)) in left.scope.fields.iter().zip(&right.scope.fields) {
                    if a.data_type != b.data_type {
                        return unsupported("UNION ALL input types differ");
                    }
                    columns.push((name.clone(), a.data_type.clone(), a.nullable || b.nullable));
                }
                self.push(
                    GenericDagNodeKindV1::UnionAll {
                        inputs: vec![left.node_id, right.node_id],
                    },
                    columns,
                    None,
                )
            }
            _ => unsupported("generic DAG supports SELECT and UNION ALL only"),
        }
    }

    fn values(
        &mut self,
        values: &sqlparser::ast::Values,
        alias: Option<&TableAlias>,
    ) -> Result<PlannedSource, ViewPlanError> {
        let plan = constant::compile_values_rows(values, &mut self.budget)?;
        constant::validate_supported_constant_plan(&plan)?;
        // Match the bounded expression surface of the native DAG evaluator.
        // This check applies only to VALUES sources, not the constant runtime.
        for program in plan.rows.iter().flatten() {
            let mut pending = vec![&program.root];
            while let Some(node) = pending.pop() {
                match &node.kind {
                    TypedExprKindV1::UdfCall { .. } => {
                        return unsupported("generic DAG VALUES does not support UDF expressions");
                    }
                    TypedExprKindV1::Call {
                        function:
                            BuiltinScalarFunctionV1::JsonValid
                            | BuiltinScalarFunctionV1::JsonExtractString,
                        ..
                    } => {
                        return unsupported("generic DAG VALUES does not support JSON expressions");
                    }
                    TypedExprKindV1::Call { args, .. } => pending.extend(args),
                    TypedExprKindV1::Literal { .. } => {}
                    TypedExprKindV1::Column { .. } => {
                        return unsupported("generic DAG VALUES cannot reference input columns");
                    }
                }
            }
        }
        if let Some(alias) = alias {
            if alias.at.is_some()
                || (!alias.columns.is_empty()
                    && (alias.columns.len() != plan.output_columns.len()
                        || alias
                            .columns
                            .iter()
                            .any(|column| column.data_type.is_some())))
            {
                return unsupported("derived VALUES column aliases must match output width");
            }
            let mut names = BTreeSet::new();
            if alias
                .columns
                .iter()
                .any(|column| !names.insert(canonical_identifier(&column.name)))
            {
                return unsupported("derived VALUES column aliases must be unique");
            }
        }
        let columns = plan
            .output_columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                let name = alias
                    .and_then(|alias| alias.columns.get(index))
                    .map(|column| column.name.clone())
                    .unwrap_or_else(|| Ident::new(&column.name));
                (name, column.data_type.clone(), column.nullable)
            })
            .collect();
        self.push(
            GenericDagNodeKindV1::Values { rows: plan.rows },
            columns,
            alias.map(|alias| alias.name.clone()),
        )
    }

    fn from(&mut self, factor: &TableFactor, depth: usize) -> Result<PlannedSource, ViewPlanError> {
        match factor {
            TableFactor::Derived {
                lateral,
                subquery,
                alias,
                sample,
            } => {
                if *lateral || sample.is_some() || alias.as_ref().is_some_and(|a| a.at.is_some()) {
                    return unsupported("unsupported generic DAG derived source modifier");
                }
                if let SetExpr::Values(values) = subquery.body.as_ref() {
                    validate_query_level_clauses(subquery, false)?;
                    return self.values(values, alias.as_ref());
                }
                if alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
                    return unsupported("unsupported generic DAG derived source modifier");
                }
                let mut source = self.query(subquery, depth + 1)?;
                source.scope.qualifier = alias.as_ref().map(|a| a.name.clone());
                Ok(source)
            }
            TableFactor::Table { name, alias, .. } => {
                if alias
                    .as_ref()
                    .is_some_and(|a| !a.columns.is_empty() || a.at.is_some())
                {
                    return unsupported("generic DAG does not support source column aliases");
                }
                registered_table_ref(factor, "generic DAG")?;
                let table_ident =
                    name.0
                        .first()
                        .and_then(|part| part.as_ident())
                        .ok_or_else(|| ViewPlanError::UnsupportedShape {
                            reason: "generic DAG source requires an unqualified name".into(),
                        })?;
                let table_name = canonical_identifier(table_ident);
                let matches = self
                    .catalogs
                    .iter()
                    .filter(|catalog| {
                        [
                            catalog.relation_schema.relation_id.as_str(),
                            catalog.relation_schema.relation_name.as_str(),
                            catalog.datafusion_registration.name.as_str(),
                        ]
                        .contains(&table_name.as_str())
                    })
                    .collect::<Vec<_>>();
                let [catalog] = matches.as_slice() else {
                    return unsupported(
                        "generic DAG source must match exactly one registered relation",
                    );
                };
                let input = catalog_input_relation_schema(catalog).map_err(|error| {
                    ViewPlanError::UnsupportedShape {
                        reason: error.to_string(),
                    }
                })?;
                let relation = logical_relation_from_catalog(catalog);
                self.used_roots.insert(relation.relation_id.clone());
                let visible: Vec<_> = catalog
                    .relation_schema
                    .columns
                    .iter()
                    .filter(|column| column.column_id != catalog.relation_schema.weight_column_id)
                    .collect();
                let source_column_ids = visible.iter().map(|col| col.column_id.clone()).collect();
                let columns = input
                    .columns
                    .into_iter()
                    .zip(visible)
                    .map(|(column, source)| {
                        (
                            Ident::with_quote('"', &column.name),
                            column.data_type,
                            column.nullable,
                            scan_layout(&source.physical_arrow_type).cloned(),
                        )
                    });
                let qualifier = alias
                    .as_ref()
                    .map(|a| a.name.clone())
                    .unwrap_or_else(|| table_ident.clone());
                self.push_with_layouts(
                    GenericDagNodeKindV1::Scan {
                        relation,
                        source_column_ids,
                    },
                    columns,
                    Some(qualifier),
                )
            }
            _ => unsupported("generic DAG source must be a real relation or a derived query"),
        }
    }

    fn select(&mut self, select: &Select, depth: usize) -> Result<PlannedSource, ViewPlanError> {
        validate_plain_select_clauses(select)?;
        if select.distinct.is_some()
            || select.exclude.is_some()
            || !select.optimizer_hints.is_empty()
        {
            return unsupported("generic DAG SELECT modifiers are unsupported");
        }
        let has_aggregate = aggregate_projection::has_aggregate(&select.projection);
        let mut source = if let [from] = select.from.as_slice() {
            if !from.joins.is_empty() {
                return unsupported("generic DAG joins are not implemented");
            }
            self.from(&from.relation, depth)?
        } else if select.from.is_empty() {
            if !has_aggregate {
                self.source_free_projection(select)?
            } else {
                let mut source = self.push(
                    GenericDagNodeKindV1::Values {
                        rows: vec![vec![TypedExprProgramV1 {
                            encoding_version: TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1,
                            root: TypedExprNodeV1 {
                                result_type: RuntimeScalarTypeV1::Boolean,
                                nullable: false,
                                kind: TypedExprKindV1::Literal {
                                    value: ScalarLiteralV1::Boolean(true),
                                },
                            },
                        }]],
                    },
                    vec![(
                        Ident::new("__velorix_source_free_row"),
                        SqlDataType::Bool,
                        false,
                    )],
                    None,
                )?;
                source.scope.fields.clear();
                source
            }
        } else {
            return unsupported("generic DAG SELECT supports at most one source");
        };
        if let Some(predicate) = &select.selection {
            let predicate = self.compile(predicate, &source.scope)?;
            if predicate.program.root.result_type != RuntimeScalarTypeV1::Boolean {
                return unsupported("generic DAG WHERE must be Boolean");
            }
            let columns = source.scope.fields.into_iter().map(|(name, field)| {
                (
                    name,
                    field.data_type,
                    field.nullable,
                    field.physical_arrow_type,
                )
            });
            source = self.push_with_layouts(
                GenericDagNodeKindV1::Filter {
                    input: source.node_id,
                    predicate,
                },
                columns,
                source.scope.qualifier,
            )?;
        }
        let groups = match &select.group_by {
            GroupByExpr::Expressions(expressions, modifiers) if modifiers.is_empty() => expressions,
            _ => return unsupported("generic DAG grouping modifiers are unsupported"),
        };
        if has_aggregate || !groups.is_empty() {
            return self.aggregate(select, source, groups);
        }
        let mut expressions = Vec::new();
        let mut columns = Vec::new();
        for item in &select.projection {
            let wildcard = match item {
                SelectItem::Wildcard(options) => Some(options),
                SelectItem::QualifiedWildcard(
                    SelectItemQualifiedWildcardKind::ObjectName(name),
                    options,
                ) if options.opt_except.is_none() => {
                    let [part] = name.0.as_slice() else {
                        return unsupported("expected a single visible wildcard qualifier");
                    };
                    if !part
                        .as_ident()
                        .zip(source.scope.qualifier.as_ref())
                        .is_some_and(|(reference, visible)| identifier_matches(reference, visible))
                    {
                        return unsupported("wildcard qualifier does not match its visible source");
                    }
                    Some(options)
                }
                _ => None,
            };
            if let Some(options) = wildcard {
                if options.opt_ilike.is_some()
                    || options.opt_exclude.is_some()
                    || options.opt_replace.is_some()
                    || options.opt_rename.is_some()
                    || options.opt_alias.is_some()
                {
                    return unsupported("generic DAG wildcard modifiers are unsupported");
                }
                let mut excluded = BTreeSet::new();
                if let Some(except) = &options.opt_except {
                    // Resolve against the single input, never the SELECT aliases.
                    // Track field identity so quoting and case follow normal binding.
                    for name in
                        std::iter::once(&except.first_element).chain(&except.additional_elements)
                    {
                        let field = source.scope.resolve(&Expr::Identifier(name.clone()))?;
                        if !excluded.insert(field.id.ordinal) {
                            return unsupported("duplicate generic DAG wildcard EXCEPT column");
                        }
                    }
                    if excluded.len() == source.scope.fields.len() {
                        return unsupported("generic DAG wildcard EXCEPT excludes every column");
                    }
                }
                for (name, field) in &source.scope.fields {
                    if excluded.contains(&field.id.ordinal) {
                        continue;
                    }
                    let expr = Expr::Identifier(name.clone());
                    expressions.push(self.compile(&expr, &source.scope)?);
                    columns.push((name.clone(), field.data_type.clone(), field.nullable));
                }
                continue;
            }
            let (expr, name) = projection(item)?;
            let expression = self.compile(expr, &source.scope)?;
            columns.push((
                name,
                set_ops::scalar_sql_type(&expression.program.root.result_type)?,
                expression.program.root.nullable,
            ));
            expressions.push(expression);
        }
        // Check the expanded projection, not the source ordinals: selecting
        // the same field twice is legal when the outputs have distinct names.
        let mut positions = BTreeMap::new();
        for (position, (name, _, _)) in columns.iter().enumerate() {
            if let Some(first) = positions.insert(canonical_identifier(name), position) {
                return unsupported(format!(
                    "projection output names must be unique: ambiguous name {name} at positions {first} and {position}"
                ));
            }
        }
        self.push(
            GenericDagNodeKindV1::Project {
                input: source.node_id,
                expressions,
            },
            columns,
            None,
        )
    }

    fn source_free_projection(&mut self, select: &Select) -> Result<PlannedSource, ViewPlanError> {
        if select.selection.is_some() {
            return unsupported("source-free projection WHERE is unsupported");
        }
        let mut row = Vec::with_capacity(select.projection.len());
        let mut columns = Vec::with_capacity(select.projection.len());
        let mut fields = Vec::with_capacity(select.projection.len());
        for item in &select.projection {
            let (expr, name) = projection(item)?;
            if is_untyped_null(expr) {
                return unsupported("source-free SELECT NULL requires an explicit supported type");
            }
            let program = compile_source_free_scalar(expr, &mut self.budget)?;
            let data_type = set_ops::scalar_sql_type(&program.root.result_type)?;
            let nullable = program.root.nullable;
            columns.push(ColumnSchema {
                name: name.value.clone(),
                data_type: data_type.clone(),
                nullable,
            });
            fields.push((name, data_type, nullable));
            row.push(program);
        }
        constant::validate_column_names(&columns)?;
        self.push(
            GenericDagNodeKindV1::Values { rows: vec![row] },
            fields,
            None,
        )
    }

    fn aggregate(
        &mut self,
        select: &Select,
        source: PlannedSource,
        groups: &[Expr],
    ) -> Result<PlannedSource, ViewPlanError> {
        let group_keys = groups
            .iter()
            .map(|expr| self.compile(expr, &source.scope))
            .collect::<Result<Vec<_>, _>>()?;
        if group_keys
            .iter()
            .any(|key| !matches!(&key.program.root.kind, TypedExprKindV1::Column { .. }))
        {
            return unsupported("computed generic DAG grouping keys are unsupported");
        }
        let mut aggregates = Vec::new();
        let mut output = Vec::new();
        let mut columns = Vec::new();
        // from() has already bound this table to exactly one catalog. Do not
        // extend COUNT() to implicit rows, derived inputs or grouped aggregates.
        let registered_global = groups.is_empty()
            && matches!(select.from.as_slice(), [from]
                if matches!(from.relation, TableFactor::Table { .. }));
        let project =
            aggregate_projection::extract(&select.projection, &source.scope, groups, &group_keys)?;
        let items = project.as_ref().map_or(&select.projection, |p| &p.slots);
        for item in items {
            let (expr, mut name) = projection(item)?;
            if let Some(index) = groups.iter().position(|group| group == expr) {
                let group = &group_keys[index];
                columns.push((
                    name,
                    set_ops::scalar_sql_type(&group.program.root.result_type)?,
                    group.program.root.nullable,
                ));
                output.push(GenericDagAggregateOutputV1::Group { index });
                continue;
            }
            let Expr::Function(function) = expr else {
                return unsupported(
                    "generic DAG aggregate output must be a group key or aggregate",
                );
            };
            let FunctionArguments::List(arguments) = &function.args else {
                return unsupported("aggregate requires arguments");
            };
            let [part] = function.name.0.as_slice() else {
                return unsupported("invalid aggregate function");
            };
            let Some(ident) = part.as_ident() else {
                return unsupported("invalid aggregate function");
            };
            let upper = ident.value.to_ascii_uppercase();
            if matches!(upper.as_str(), "PERCENTILE_CONT" | "QUANTILE_CONT") {
                let (aggregate, data_type) =
                    self.percentile_cont(function, arguments, &source.scope)?;
                output.push(GenericDagAggregateOutputV1::Aggregate {
                    index: aggregates.len(),
                });
                aggregates.push(aggregate);
                columns.push((name, data_type, true));
                continue;
            }
            let bitwise = matches!(upper.as_str(), "BIT_AND" | "BIT_OR" | "BIT_XOR");
            if bitwise
                && ident.quote_style.is_some()
                && ident.value.bytes().any(|b| b.is_ascii_uppercase())
            {
                return unsupported("unknown quoted bitwise aggregate name");
            }
            validate_aggregate_modifiers(function, arguments, bitwise)?;
            let plain_count = registered_global && upper == "COUNT" && ident.quote_style.is_none();
            let input = match arguments.args.as_slice() {
                [] if plain_count => None,
                [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)] if upper == "COUNT" => None,
                [FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))] => {
                    let mut input = self.compile(expr, &source.scope)?;
                    // DF56 preserves Null for MEDIAN instead of applying the scalar
                    // Float64 default. An explicit cast still supplies its own type.
                    if upper == "MEDIAN" && is_untyped_null(expr) {
                        input.program.root = untyped_null_literal();
                    }
                    Some(input)
                }
                _ => return unsupported("unsupported aggregate arguments"),
            };
            if plain_count && matches!(item, SelectItem::UnnamedExpr(_)) {
                // DF56 names the literal by its bound type. COUNT() and COUNT(*)
                // share the same accumulator but not the same public field.
                let label = match input.as_ref().map(|expr| &expr.program.root.kind) {
                    None if arguments.args.is_empty() => "count()".to_owned(),
                    None => "count(*)".to_owned(),
                    Some(TypedExprKindV1::Literal {
                        value: ScalarLiteralV1::Int64(n),
                    }) if matches!(
                        arguments.args.as_slice(),
                        [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(_)))]
                    ) =>
                    {
                        format!("count(Int64({n}))")
                    }
                    _ => format!("count{}", function.args),
                };
                name = Ident::with_quote('"', label);
            }
            let (aggregate, data_type, nullable) = match (upper.as_str(), input) {
                ("COUNT", input) => (
                    GenericDagAggregateV1::Count {
                        input,
                        distinct: false,
                    },
                    SqlDataType::Int64,
                    false,
                ),
                (name @ ("BIT_AND" | "BIT_OR" | "BIT_XOR"), Some(input)) => {
                    let input_type = input.program.root.result_type;
                    if !matches!(
                        input_type,
                        RuntimeScalarTypeV1::Int8
                            | RuntimeScalarTypeV1::Int16
                            | RuntimeScalarTypeV1::Int32
                            | RuntimeScalarTypeV1::Int64
                            | RuntimeScalarTypeV1::UInt8
                            | RuntimeScalarTypeV1::UInt16
                            | RuntimeScalarTypeV1::UInt32
                            | RuntimeScalarTypeV1::UInt64
                    ) {
                        return unsupported("generic DAG bitwise aggregates require integer input");
                    }
                    // XOR depends on multiplicity, so DISTINCT must reach the accumulator.
                    let distinct = matches!(
                        arguments.duplicate_treatment,
                        Some(DuplicateTreatment::Distinct)
                    );
                    let aggregate = match name {
                        "BIT_AND" => GenericDagAggregateV1::BitAnd { input, distinct },
                        "BIT_OR" => GenericDagAggregateV1::BitOr { input, distinct },
                        _ => GenericDagAggregateV1::BitXor { input, distinct },
                    };
                    (aggregate, set_ops::scalar_sql_type(&input_type)?, true)
                }
                ("MEDIAN", Some(input)) => {
                    let input_type = input.program.root.result_type;
                    match input_type {
                        // Null has no non-null samples. AnyValue returns the same
                        // typed null even for an empty global group, while keeping
                        // group cardinality and the bound result for arrow_typeof.
                        RuntimeScalarTypeV1::Null => (
                            GenericDagAggregateV1::AnyValue { input },
                            SqlDataType::Null,
                            true,
                        ),
                        RuntimeScalarTypeV1::Float32 | RuntimeScalarTypeV1::Float64 => (
                            GenericDagAggregateV1::Median { input },
                            set_ops::scalar_sql_type(&input_type)?,
                            true,
                        ),
                        RuntimeScalarTypeV1::Int8
                        | RuntimeScalarTypeV1::Int16
                        | RuntimeScalarTypeV1::Int32
                        | RuntimeScalarTypeV1::Int64
                        | RuntimeScalarTypeV1::UInt8
                        | RuntimeScalarTypeV1::UInt16
                        | RuntimeScalarTypeV1::UInt32
                        | RuntimeScalarTypeV1::UInt64 => (
                            GenericDagAggregateV1::PercentileCont {
                                input,
                                percentile_bits: 0.5_f64.to_bits(),
                                descending: false,
                            },
                            SqlDataType::Float64,
                            true,
                        ),
                        _ => return unsupported("generic DAG MEDIAN requires numeric input"),
                    }
                }
                (op @ ("SUM" | "MIN" | "MAX" | "AVG"), Some(input)) => {
                    let input_type = input.program.root.result_type;
                    match input_type {
                        RuntimeScalarTypeV1::Int64 | RuntimeScalarTypeV1::Float64 => {}
                        RuntimeScalarTypeV1::Date32 if matches!(op, "MIN" | "MAX") => {
                            if matches!(item, SelectItem::UnnamedExpr(_)) {
                                let label = aggregate_projection::bound_name(expr, &source.scope)?;
                                name = Ident::with_quote('"', label);
                            }
                        }
                        _ => return unsupported("aggregate input type is unsupported"),
                    }
                    let output_type = if op == "AVG" {
                        SqlDataType::Float64
                    } else {
                        set_ops::scalar_sql_type(&input_type)?
                    };
                    let aggregate = match op {
                        "SUM" => GenericDagAggregateV1::Sum {
                            input,
                            distinct: false,
                        },
                        "MIN" => GenericDagAggregateV1::Min {
                            input,
                            distinct: false,
                        },
                        "MAX" => GenericDagAggregateV1::Max {
                            input,
                            distinct: false,
                        },
                        _ => GenericDagAggregateV1::Avg {
                            input,
                            distinct: false,
                        },
                    };
                    (aggregate, output_type, true)
                }
                _ => return unsupported("unsupported generic DAG aggregate"),
            };
            output.push(GenericDagAggregateOutputV1::Aggregate {
                index: aggregates.len(),
            });
            aggregates.push(aggregate);
            columns.push((name, data_type, nullable));
        }
        let kind = GenericDagNodeKindV1::Aggregate {
            input: source.node_id,
            group_keys,
            aggregates,
            output,
        };
        if let Some(project) = project {
            return project.finish(self, kind, columns, &source.scope);
        }
        Self::validate_aggregate_names(&columns, &source.scope)?;
        self.push(kind, columns, None)
    }

    fn validate_aggregate_names(
        columns: &[(Ident, SqlDataType, bool)],
        scope: &GenericDagScopeV1,
    ) -> Result<(), ViewPlanError> {
        // Register each final name once, not both the SQL spelling and the
        // generated label. Group keys and explicit aliases share this namespace.
        let mut output_names = BTreeSet::new();
        for (name, _, _) in columns {
            if !output_names.insert(canonical_identifier(name)) {
                let context = scope
                    .qualifier
                    .as_ref()
                    .map(|qualifier| format!(" for source {qualifier}"))
                    .unwrap_or_default();
                return unsupported(format!("duplicate aggregate output name {name}{context}"));
            }
        }
        Ok(())
    }

    fn percentile_cont(
        &mut self,
        function: &Function,
        arguments: &FunctionArgumentList,
        scope: &GenericDagScopeV1,
    ) -> Result<(GenericDagAggregateV1, SqlDataType), ViewPlanError> {
        use sqlparser::ast::{FunctionArgumentClause, OrderBySort};
        if arguments.duplicate_treatment.is_some()
            || function.filter.is_some()
            || function.over.is_some()
            || function.null_treatment.is_some()
            || function.uses_odbc_syntax
            || !matches!(function.parameters, FunctionArguments::None)
        {
            return unsupported("generic DAG percentile modifiers are unsupported");
        }
        let inline_order = match arguments.clauses.as_slice() {
            [] => None,
            [FunctionArgumentClause::OrderBy(order)] => Some(order.as_slice()),
            _ => return unsupported("generic DAG percentile argument clauses are unsupported"),
        };
        let order = match (inline_order, function.within_group.as_slice()) {
            (Some(_), [_, ..]) => {
                return unsupported("generic DAG percentile has multiple ORDER BY clauses");
            }
            (Some(order), []) => Some(order),
            (None, []) => None,
            (None, order) => Some(order),
        };
        let (explicit, percentile) = match arguments.args.as_slice() {
            [p] if order.is_some() => (None, percentile_arg_expr(p)?),
            [value, p] if function.within_group.is_empty() => {
                (Some(percentile_arg_expr(value)?), percentile_arg_expr(p)?)
            }
            _ => return unsupported("generic DAG percentile requires a value and percentile"),
        };
        let (input_expr, descending) = match order {
            Some([order]) => {
                // NULL input samples are excluded, so NULLS FIRST/LAST cannot
                // change the ordering of the retained samples.
                if order.with_fill.is_some() {
                    return unsupported("generic DAG percentile ORDER BY options are unsupported");
                }
                let descending = match &order.options.sort {
                    None | Some(OrderBySort::Asc) => false,
                    Some(OrderBySort::Desc) => true,
                    _ => {
                        return unsupported("generic DAG percentile sort direction is unsupported");
                    }
                };
                (&order.expr, descending)
            }
            Some(_) => {
                return unsupported("generic DAG percentile requires one ORDER BY expression");
            }
            None => (
                explicit.ok_or_else(|| ViewPlanError::UnsupportedShape {
                    reason: "generic DAG percentile needs an input".into(),
                })?,
                false,
            ),
        };
        let input = self.compile(input_expr, scope)?;
        if let Some(value) = explicit {
            if order.is_some() && !expressions_equal(&input, &self.compile(value, scope)?) {
                return unsupported("generic DAG percentile value and ORDER BY must match");
            }
        }
        self.budget.charge(percentile)?;
        let mut literal = percentile;
        let mut negative = false;
        loop {
            match literal {
                Expr::Nested(inner)
                | Expr::UnaryOp {
                    op: UnaryOperator::Plus,
                    expr: inner,
                } => literal = inner,
                Expr::UnaryOp {
                    op: UnaryOperator::Minus,
                    expr: inner,
                } => {
                    negative = !negative;
                    literal = inner;
                }
                _ => break,
            }
        }
        let p = match literal {
            Expr::Value(ValueWithSpan {
                value: SqlValue::Number(text, _),
                ..
            }) => text
                .parse::<f64>()
                .ok()
                .map(|value| if negative { -value } else { value }),
            _ => None,
        }
        .filter(|value| value.is_finite() && (0.0..=1.0).contains(value))
        .ok_or_else(|| ViewPlanError::UnsupportedShape {
            reason: "generic DAG percentile must be a finite literal in [0, 1]".into(),
        })?;
        let output = match input.program.root.result_type {
            RuntimeScalarTypeV1::Float32 => SqlDataType::Float32,
            RuntimeScalarTypeV1::Int8
            | RuntimeScalarTypeV1::Int16
            | RuntimeScalarTypeV1::Int32
            | RuntimeScalarTypeV1::Int64
            | RuntimeScalarTypeV1::UInt8
            | RuntimeScalarTypeV1::UInt16
            | RuntimeScalarTypeV1::UInt32
            | RuntimeScalarTypeV1::UInt64
            | RuntimeScalarTypeV1::Float64 => SqlDataType::Float64,
            _ => return unsupported("generic DAG percentile input type is unsupported"),
        };
        Ok((
            GenericDagAggregateV1::PercentileCont {
                input,
                percentile_bits: p.to_bits(),
                descending,
            },
            output,
        ))
    }
}

fn percentile_arg_expr(arg: &FunctionArg) -> Result<&Expr, ViewPlanError> {
    match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Ok(expr),
        _ => unsupported("generic DAG percentile requires scalar arguments"),
    }
}

fn projection(item: &SelectItem) -> Result<(&Expr, Ident), ViewPlanError> {
    match item {
        SelectItem::ExprWithAlias { expr, alias } => Ok((expr, alias.clone())),
        SelectItem::UnnamedExpr(expr @ Expr::Identifier(name)) => Ok((expr, name.clone())),
        SelectItem::UnnamedExpr(expr @ Expr::CompoundIdentifier(parts)) if !parts.is_empty() => {
            Ok((expr, parts.last().expect("checked").clone()))
        }
        SelectItem::UnnamedExpr(expr) => Ok((expr, Ident::with_quote('"', expr.to_string()))),
        _ => unsupported("unsupported generic DAG projection"),
    }
}

/// Bind the original SQL against the final, public projection. Runtime-planned
/// joins and windows must use the same binding as native planning and restore.
/// This only binds the read order: a LIMIT still requires a real rank/filter
/// in the runtime DAG, verified separately at construction and restore.
pub fn bind_output_order(
    sql: &str,
    columns: &[ColumnSchema],
) -> Result<Vec<OutputSortKey>, ViewPlanError> {
    let query = parse_single_query(sql)?;
    runtime_output_order(&query, columns).map(|(order, _)| order)
}

fn runtime_output_order(
    query: &Query,
    columns: &[ColumnSchema],
) -> Result<(Vec<OutputSortKey>, Option<TopKBounds>), ViewPlanError> {
    validate_order_scope(query)?;
    // Unlike a materialized top-k, the runtime also has a literal empty
    // output for LIMIT 0. Do not turn it into an unbounded query.
    let bounds = match (&query.limit_clause, &query.fetch) {
        (
            Some(LimitClause::LimitOffset {
                limit: Some(limit),
                offset,
                limit_by,
            }),
            None,
        ) if limit_by.is_empty() => Some(TopKBounds {
            limit: validate_non_negative_integer_literal(limit, "LIMIT")?,
            offset: offset
                .as_ref()
                .map(|o| validate_non_negative_integer_literal(&o.value, "OFFSET"))
                .transpose()?
                .unwrap_or(0),
        }),
        _ => validate_top_k_limit(query, true)?,
    };
    Ok((query_output_order(query, columns)?, bounds))
}

// Inspect query boundaries, not ORDER BY inside a window or an aggregate.
// Even an unordered root must not hide a sort or a limit in a derived input.
fn validate_order_scope(query: &Query) -> Result<(), ViewPlanError> {
    use sqlparser::ast::{Visit, Visitor};
    use std::ops::ControlFlow;

    struct OrderScope {
        seen_root: bool,
    }
    impl Visitor for OrderScope {
        type Break = &'static str;

        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
            if self.seen_root && query.order_by.is_some() {
                return ControlFlow::Break("generic DAG supports only outermost ORDER BY");
            }
            if self.seen_root && (query.limit_clause.is_some() || query.fetch.is_some()) {
                return ControlFlow::Break("generic DAG does not support nested LIMIT or FETCH");
            }
            if !query.pipe_operators.is_empty() {
                return ControlFlow::Break("generic DAG does not support query pipes");
            }
            self.seen_root = true;
            ControlFlow::Continue(())
        }

        fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Self::Break> {
            if select.top.is_some() {
                return ControlFlow::Break("generic DAG does not support TOP");
            }
            ControlFlow::Continue(())
        }
    }
    if let ControlFlow::Break(reason) = query.visit(&mut OrderScope { seen_root: false }) {
        return unsupported(reason);
    }
    Ok(())
}

pub(super) fn query_output_order(
    query: &Query,
    columns: &[ColumnSchema],
) -> Result<Vec<OutputSortKey>, ViewPlanError> {
    let Some(order) = &query.order_by else {
        return Ok(Vec::new());
    };
    let OrderByKind::Expressions(items) = &order.kind else {
        return unsupported("generic DAG ORDER BY requires explicit output keys");
    };
    if order.interpolate.is_some() || !(1..=64).contains(&items.len()) {
        return unsupported("invalid or excessive generic DAG ORDER BY keys");
    }
    if let Some(select) = query.body.as_select() {
        let explicit = select.projection.iter().all(|item| {
            matches!(
                item,
                SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. }
            )
        });
        if explicit {
            if select.projection.len() != columns.len() {
                return unsupported("generic DAG ORDER BY projection width mismatch");
            }
            for (item, column) in select.projection.iter().zip(columns) {
                let name = match item {
                    SelectItem::ExprWithAlias { alias, .. }
                    | SelectItem::UnnamedExpr(Expr::Identifier(alias)) => Some(alias),
                    SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => parts.last(),
                    _ => None,
                };
                if name.is_some_and(|id| canonical_identifier(id) != column.name) {
                    return unsupported("generic DAG ORDER BY output differs from SQL projection");
                }
            }
        }
    }
    let mut names = BTreeMap::new();
    for column in columns {
        if names.insert(column.name.as_str(), column).is_some() {
            return unsupported("ambiguous generic DAG ORDER BY output name");
        }
    }
    let mut keys = Vec::with_capacity(items.len());
    for item in items {
        if item.with_fill.is_some() {
            return unsupported("generic DAG ORDER BY WITH FILL is unsupported");
        }
        let descending = supported_order_ascending(item)? == Some(false);
        let column = match &item.expr {
            Expr::Value(value) => match &value.value {
                SqlValue::Number(n, false) if n.bytes().all(|b| b.is_ascii_digit()) => n
                    .parse::<usize>()
                    .ok()
                    .and_then(|i| i.checked_sub(1))
                    .and_then(|i| columns.get(i)),
                _ => None,
            },
            Expr::Identifier(id) => match names.get(canonical_identifier(id).as_str()) {
                Some(column) => Some(*column),
                None => projected_order_column(query, &item.expr, columns)?,
            },
            Expr::Cast {
                kind: CastKind::Cast | CastKind::DoubleColon,
                expr,
                data_type: DataType::BigInt(None),
                format: None,
            } => {
                // An exact widening preserves both nulls and peer groups.
                // Do not collapse narrowing, floating-point or text casts.
                match projected_order_column(query, &item.expr, columns)? {
                    Some(col) => Some(col),
                    None => projected_order_column(query, expr, columns)?.filter(|col| {
                        matches!(
                            col.data_type,
                            SqlDataType::Int8
                                | SqlDataType::Int16
                                | SqlDataType::Int32
                                | SqlDataType::Int64
                                | SqlDataType::UInt8
                                | SqlDataType::UInt16
                                | SqlDataType::UInt32
                        )
                    }),
                }
            }
            expr => projected_order_column(query, expr, columns)?,
        };
        let Some(column) = column else {
            return unsupported(
                "generic DAG ORDER BY requires a projected key or positive ordinal",
            );
        };
        let orderable = match &column.data_type {
            SqlDataType::Null => false,
            SqlDataType::Decimal { precision, scale } => {
                (1..=38).contains(precision) && scale <= precision
            }
            ty => scalar_type(ty).is_ok(),
        };
        if !orderable {
            return unsupported("generic DAG ORDER BY requires an orderable scalar output");
        }
        keys.push(OutputSortKey {
            column: column.name.clone(),
            descending,
            nulls_first: item.options.nulls_first.unwrap_or(descending),
        });
    }
    Ok(keys)
}

fn single_order_qualifier(select: &Select) -> Option<&Ident> {
    let [source] = select.from.as_slice() else {
        return None;
    };
    if !source.joins.is_empty() {
        return None;
    }
    match &source.relation {
        TableFactor::Table {
            alias: Some(alias), ..
        }
        | TableFactor::Derived {
            alias: Some(alias), ..
        } => Some(&alias.name),
        TableFactor::Table { name, .. } => name.0.last()?.as_ident(),
        _ => None,
    }
}

// A qualified input or repeated expression must identify a unique SELECT
// slot. Never strip a join qualifier, guess wildcard expansion positions,
// or take an expression from just one arm of a set operation.
fn projected_order_column<'a>(
    query: &Query,
    key: &Expr,
    columns: &'a [ColumnSchema],
) -> Result<Option<&'a ColumnSchema>, ViewPlanError> {
    let Some(select) = query.body.as_select() else {
        return Ok(None);
    };
    let single_column = |parts: &[Ident], id: &Ident| {
        matches!(parts, [qualifier, column]
            if single_order_qualifier(select).is_some_and(|q| identifier_matches(qualifier, q))
                && identifier_matches(column, id))
    };
    if select.projection.len() != columns.len() {
        return Ok(None);
    }
    let mut found = None;
    for (item, column) in select.projection.iter().zip(columns) {
        let (SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }) = item else {
            return Ok(None);
        };
        let matches = match (key, expr) {
            (Expr::Identifier(a), Expr::Identifier(b)) => identifier_matches(a, b),
            (Expr::Identifier(id), Expr::CompoundIdentifier(parts))
            | (Expr::CompoundIdentifier(parts), Expr::Identifier(id)) => single_column(parts, id),
            (Expr::CompoundIdentifier(a), Expr::CompoundIdentifier(b)) => {
                a.len() == b.len() && a.iter().zip(b).all(|(a, b)| identifier_matches(a, b))
            }
            _ => key == expr,
        };
        if matches {
            if found.is_some() {
                // Repeating an identical, deterministic aggregate under
                // distinct aliases still refers to one aggregate result.
                if matches!(key, Expr::Function(f) if f.over.is_none()
                    && ["min","max","sum","count","avg"].iter().any(|name| function_name_eq(&f.name, name)))
                {
                    continue;
                }
                return unsupported("ambiguous generic DAG ORDER BY projection");
            }
            found = Some(column);
        }
    }
    Ok(found)
}

fn prepare_generic_dag<'a>(
    sql: &str,
    catalogs: &'a [VelorixRelationCatalogV1],
) -> Result<(Planner<'a>, PlannedSource, Vec<OutputSortKey>), ViewPlanError> {
    let mut roots = BTreeSet::new();
    for catalog in catalogs {
        catalog.validate()?;
        if !matches!(
            &catalog.relation_source,
            crate::relation::VelorixRelationSourceV1::SourceRelation
                | crate::relation::VelorixRelationSourceV1::PublishedViewOutput { .. }
        ) {
            return unsupported("generic DAG requires source or published view relation catalogs");
        }
        if !roots.insert(catalog.relation_schema.relation_id.clone()) {
            return unsupported("generic DAG root identities must be unique");
        }
    }
    let query = parse_single_query(sql)?;
    validate_order_scope(&query)?;
    let mut planner = Planner {
        catalogs,
        nodes: Vec::new(),
        used_roots: BTreeSet::new(),
        budget: ScalarExpressionBudget::default(),
    };
    let source = planner.query(&query, 0)?;
    if planner.used_roots != roots {
        return unsupported("generic DAG catalogs must match real root relations exactly");
    }
    if !roots.is_empty()
        && planner
            .nodes
            .iter()
            .any(|node| matches!(&node.kind, GenericDagNodeKindV1::Values { .. }))
    {
        return unsupported(
            "mixed registered relations and VALUES require runtime initialization support",
        );
    }
    let order = if query.order_by.is_some() {
        query_output_order(&query, &source_columns(&source))?
    } else {
        Vec::new()
    };
    Ok((planner, source, order))
}

fn source_columns(source: &PlannedSource) -> Vec<ColumnSchema> {
    source
        .scope
        .fields
        .iter()
        .map(|(_, field)| ColumnSchema {
            name: field.name.clone(),
            data_type: field.data_type.clone(),
            nullable: field.nullable,
        })
        .collect()
}

/// Infer the public fields without inventing a relation, key, or schema fingerprint.
pub fn infer_generic_dag_output_columns(
    sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
) -> Result<Vec<ColumnSchema>, ViewPlanError> {
    let (_, source, _) = prepare_generic_dag(sql, catalogs)?;
    Ok(source_columns(&source))
}

/// Plan an internal DAG without admitting it for execution.
pub fn plan_generic_dag(
    sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    output_schema: &RelationSchema,
) -> Result<GenericDagPlanV1, ViewPlanError> {
    let (mut planner, source, output_order) = prepare_generic_dag(sql, catalogs)?;
    let columns = source_columns(&source);
    set_ops::validate_stage_output(output_schema, &columns)?;
    let specs = source
        .scope
        .fields
        .iter()
        .map(|(name, field)| (name.clone(), field.data_type.clone(), field.nullable))
        .collect();
    let output = planner.push(
        GenericDagNodeKindV1::Output {
            input: source.node_id,
        },
        specs,
        None,
    )?;
    Ok(GenericDagPlanV1 {
        schema_version: 1,
        view_sql: sql.to_string(),
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_relations: catalogs.iter().map(logical_relation_from_catalog).collect(),
        output_schema: output_schema.clone(),
        output_order,
        nodes: planner.nodes,
        output_node_id: output.node_id,
    })
}

pub(super) fn logical_plan_from_generic(
    generic: GenericDagPlanV1,
    catalogs: Vec<VelorixRelationCatalogV1>,
) -> Result<VelorixLogicalViewPlanV1, ViewPlanError> {
    let output_relation = logical_relation_from_schema(&generic.output_schema);
    let mut fields = BTreeMap::<String, Vec<GenericDagFieldV1>>::new();
    let mut nodes = Vec::with_capacity(generic.nodes.len());
    let mut state_requirements = Vec::new();
    for node in &generic.nodes {
        if let GenericDagNodeKindV1::Output { input } = &node.kind {
            if !fields.contains_key(input) {
                return invalid_logical_plan("generic DAG output input missing");
            }
            nodes.push(VelorixLogicalViewPlanNodeV1::Output {
                node_id: node.node_id.clone(),
                input: input.clone(),
                relation: output_relation.clone(),
            });
        } else {
            let input_nodes = match &node.kind {
                GenericDagNodeKindV1::Scan { .. } | GenericDagNodeKindV1::Values { .. } => {
                    Vec::new()
                }
                GenericDagNodeKindV1::Filter { input, .. }
                | GenericDagNodeKindV1::Project { input, .. }
                | GenericDagNodeKindV1::DataFusionFilter { input, .. }
                | GenericDagNodeKindV1::DataFusionProject { input, .. }
                | GenericDagNodeKindV1::Aggregate { input, .. }
                | GenericDagNodeKindV1::AnalyticWindow { input, .. }
                | GenericDagNodeKindV1::EventTimeWindowAssign { input, .. }
                | GenericDagNodeKindV1::WatermarkGate { input, .. } => {
                    vec![("input".to_string(), input.clone())]
                }
                GenericDagNodeKindV1::UnionAll { inputs } => inputs
                    .iter()
                    .enumerate()
                    .map(|(index, id)| (format!("input_{index}"), id.clone()))
                    .collect(),
                GenericDagNodeKindV1::Join { left, right, .. } => {
                    vec![
                        ("left".to_string(), left.clone()),
                        ("right".to_string(), right.clone()),
                    ]
                }
                GenericDagNodeKindV1::Output { .. } => unreachable!(),
            };
            let inputs = input_nodes
                .into_iter()
                .map(|(port_id, producer_node_id)| {
                    let fields = fields.get(&producer_node_id).cloned().ok_or_else(|| {
                        ViewPlanError::InvalidLogicalPlan {
                            reason: "generic DAG input missing or not prior".into(),
                        }
                    })?;
                    Ok(GenericLogicalInputV1 {
                        port_id,
                        producer_node_id,
                        fields,
                    })
                })
                .collect::<Result<Vec<_>, ViewPlanError>>()?;
            if let GenericDagNodeKindV1::Join {
                left,
                right,
                left_keys,
                right_keys,
                ..
            } = &node.kind
            {
                let mut key_columns = Vec::with_capacity(left_keys.len() + right_keys.len());
                for &ordinal in left_keys {
                    key_columns.push(LogicalPlanColumnRef {
                        relation_id: left.clone(),
                        input_instance_id: None,
                        column_id: ordinal.to_string(),
                    });
                }
                for &ordinal in right_keys {
                    key_columns.push(LogicalPlanColumnRef {
                        relation_id: right.clone(),
                        input_instance_id: None,
                        column_id: ordinal.to_string(),
                    });
                }
                state_requirements.push(LogicalPlanStateRequirementV1 {
                    node_id: node.node_id.clone(),
                    state_kind: LogicalPlanStateKindV1::JoinIndex,
                    key_columns,
                    codec_version: NATIVE_DAG_STATE_CODEC_V1.to_string(),
                });
            }
            if let GenericDagNodeKindV1::Aggregate { group_keys, .. } = &node.kind {
                let key_columns = group_keys
                    .iter()
                    .map(|key| {
                        let [binding] = key.bindings.as_slice() else {
                            return invalid_logical_plan(
                                "generic DAG grouping key binding is invalid",
                            );
                        };
                        Ok(LogicalPlanColumnRef {
                            relation_id: binding.field.node_id.clone(),
                            input_instance_id: None,
                            column_id: binding.field.ordinal.to_string(),
                        })
                    })
                    .collect::<Result<Vec<_>, ViewPlanError>>()?;
                state_requirements.push(LogicalPlanStateRequirementV1 {
                    node_id: node.node_id.clone(),
                    state_kind: LogicalPlanStateKindV1::Aggregate,
                    key_columns,
                    codec_version: NATIVE_DAG_STATE_CODEC_V1.to_string(),
                });
            }
            if let GenericDagNodeKindV1::AnalyticWindow { input, windows } = &node.kind {
                let mut key_columns = Vec::new();
                for window in windows {
                    for &ordinal in &window.partition_by {
                        key_columns.push(LogicalPlanColumnRef {
                            relation_id: input.clone(),
                            input_instance_id: None,
                            column_id: ordinal.to_string(),
                        });
                    }
                }
                state_requirements.push(LogicalPlanStateRequirementV1 {
                    node_id: node.node_id.clone(),
                    state_kind: LogicalPlanStateKindV1::RowNumber,
                    key_columns,
                    codec_version: NATIVE_DAG_STATE_CODEC_V1.to_string(),
                });
            }
            if let GenericDagNodeKindV1::WatermarkGate {
                input,
                window_end_ordinal,
                ..
            } = &node.kind
            {
                state_requirements.push(LogicalPlanStateRequirementV1 {
                    node_id: node.node_id.clone(),
                    state_kind: LogicalPlanStateKindV1::TumblingWindowAggregate,
                    key_columns: vec![LogicalPlanColumnRef {
                        relation_id: input.clone(),
                        input_instance_id: None,
                        column_id: window_end_ordinal.to_string(),
                    }],
                    codec_version: NATIVE_DAG_STATE_CODEC_V1.to_string(),
                });
            }
            nodes.push(VelorixLogicalViewPlanNodeV1::GenericOperator {
                node: Box::new(node.clone()),
                inputs,
            });
        }
        if fields
            .insert(node.node_id.clone(), node.fields.clone())
            .is_some()
        {
            return invalid_logical_plan("generic DAG duplicate node identity");
        }
    }
    Ok(VelorixLogicalViewPlanV1 {
        plan_version: LOGICAL_VIEW_PLAN_VERSION_V2,
        plan_hash: None,
        view_sql: generic.view_sql.clone(),
        capability_version: LOGICAL_VIEW_PLAN_CAPABILITY_VERSION_V2.to_string(),
        key_semantics_version: INCREMENTAL_KEY_SEMANTICS_VERSION_V1.to_string(),
        bag_semantics_version: INCREMENTAL_BAG_SEMANTICS_VERSION_V1.to_string(),
        input_relations: generic.input_relations.clone(),
        output_relation,
        nodes,
        operator_dag_contract: empty_operator_dag_contract(),
        state_requirements,
        output_codec_version: LOGICAL_VIEW_OUTPUT_CODEC_VERSION_V1.to_string(),
        execution_implementation: None,
        execution: VelorixLogicalViewExecutionV1::NativeDag {
            plan: Box::new(generic),
            catalogs,
        },
    })
}

pub fn lower_native_dag_to_logical_plan(
    sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    output_schema: &RelationSchema,
) -> Result<VelorixLogicalViewPlanV1, ViewPlanError> {
    let generic = plan_generic_dag(sql, catalogs, output_schema)?;
    finalize_logical_plan(logical_plan_from_generic(generic, catalogs.to_vec())?)
}

fn source_free_reserved_name(name: &str) -> bool {
    name.to_ascii_lowercase().starts_with("__velorix_")
}

// Constant folding runs before the runtime can enforce batch limits. Admit
// only constructors and operations bounded by the supplied elements, never
// counts, padding widths or substitutions that can multiply a nested result.
fn bounded_source_free_array_function(name: &str) -> bool {
    if matches!(
        name,
        "make_array" | "make_list" | "string_to_array" | "string_to_list"
    ) {
        return true;
    }
    let Some(("array" | "list", op)) = name.split_once('_') else {
        return false;
    };
    matches!(
        op,
        "append"
            | "prepend"
            | "concat"
            | "length"
            | "dims"
            | "ndims"
            | "empty"
            | "element"
            | "slice"
            | "position"
            | "positions"
            | "has"
            | "contains"
            | "has_all"
            | "has_any"
            | "remove"
            | "remove_all"
            | "distinct"
            | "reverse"
            | "sort"
            | "union"
            | "intersect"
            | "except"
            | "sum"
            | "avg"
            | "product"
            | "min"
            | "max"
            | "add"
            | "subtract"
            | "scale"
            | "normalize"
            | "distance"
            | "compact"
            | "pop_back"
            | "pop_front"
            | "extract"
            | "indexof"
            | "remove_n"
            | "cat"
            | "push_back"
            | "push_front"
    )
}

enum ArrayCastContext {
    Projection,
    Quantifier,
    Replacement,
}

// The target is type syntax interpreted during planning. Match each list
// layer to a literal constructor before DataFusion can fold the cast. This
// does not change the physical types supported by the terminal schema.
fn bounded_source_free_arrow_cast(args: &FunctionArgumentList, context: ArrayCastContext) -> bool {
    use FunctionArg::Unnamed;
    use FunctionArgExpr::Expr as Arg;

    let [Unnamed(Arg(input)), Unnamed(Arg(Expr::Value(target)))] = args.args.as_slice() else {
        return false;
    };
    let SqlValue::SingleQuotedString(target) = &target.value else {
        return false;
    };
    let numeric = |name: &str| {
        matches!(
            name,
            "Int8"
                | "Int16"
                | "Int32"
                | "Int64"
                | "UInt8"
                | "UInt16"
                | "UInt32"
                | "UInt64"
                | "Float32"
                | "Float64"
        )
    };
    if numeric(target) {
        return matches!(context, ArrayCastContext::Projection);
    }
    let mut leaf = target.as_str();
    let mut widths = Vec::new();
    while let Some(inner) = leaf.strip_suffix(')') {
        if widths.len() == crate::view_contract::MAX_SQL_TYPE_NESTING_DEPTH {
            return false;
        }
        if let Some(child) = inner
            .strip_prefix("List(")
            .or_else(|| inner.strip_prefix("LargeList("))
        {
            widths.push(None);
            leaf = child;
        } else if let Some(fixed) = inner.strip_prefix("FixedSizeList(") {
            let Some((size, child)) = fixed.split_once(',') else {
                return false;
            };
            if size.starts_with('0') || !size.bytes().all(|b| b.is_ascii_digit()) {
                return false;
            }
            let Ok(width) = size.parse::<usize>() else {
                return false;
            };
            if width > crate::view_contract::MAX_SQL_TYPE_NODES {
                return false;
            }
            widths.push(Some(width));
            leaf = child.trim_start_matches(' ');
        } else {
            return false;
        }
    }
    if widths.is_empty() {
        return false;
    }
    match context {
        ArrayCastContext::Quantifier if widths != [None] || !numeric(leaf) => return false,
        ArrayCastContext::Replacement if widths.len() != 1 || !numeric(leaf) => return false,
        _ => {}
    }

    fn numeric_literal(expr: &Expr) -> bool {
        match expr {
            Expr::Value(v) => matches!(v.value, SqlValue::Number(..) | SqlValue::Null),
            Expr::Nested(inner)
            | Expr::UnaryOp {
                op: UnaryOperator::Plus | UnaryOperator::Minus,
                expr: inner,
            } => numeric_literal(inner),
            Expr::Cast {
                kind: CastKind::Cast | CastKind::DoubleColon,
                expr,
                data_type: DataType::Double(_) | DataType::DoublePrecision | DataType::Real,
                format: None,
            } => matches!(
                expr.as_ref(),
                Expr::Value(ValueWithSpan {
                    value: SqlValue::SingleQuotedString(_) | SqlValue::Number(..),
                    ..
                })
            ),
            _ => false,
        }
    }

    fn matches_shape(expr: &Expr, widths: &[Option<usize>], literal: fn(&Expr) -> bool) -> bool {
        // NULL and empty variable lists must not conceal a fixed dimension:
        // Arrow can materialize child slots even for a null fixed-size list.
        if is_untyped_null(expr) {
            return widths.iter().all(Option::is_none);
        }
        let Some((width, children)) = widths.split_first() else {
            return literal(expr);
        };
        list_constructor_len(expr, |item| matches_shape(item, children, literal)).is_some_and(
            |len| {
                width.is_none_or(|size| size == len)
                    && (len != 0 || children.iter().all(Option::is_none))
            },
        )
    }

    let literal: fn(&Expr) -> bool = match leaf {
        "Utf8" => {
            |expr| matches!(expr, Expr::Value(v) if matches!(v.value, SqlValue::SingleQuotedString(_)))
        }
        "Boolean" => {
            |expr| matches!(expr, Expr::Value(v) if matches!(v.value, SqlValue::Boolean(_)))
        }
        _ if numeric(leaf) => numeric_literal,
        _ => return false,
    };
    matches_shape(input, &widths, literal)
}

// The shared expression visitor also checks call modifiers and charges
// every supplied item against the projection-wide node and byte budget.
fn list_constructor_len(input: &Expr, literal: impl Fn(&Expr) -> bool) -> Option<usize> {
    use FunctionArg::Unnamed;
    use FunctionArgExpr::Expr as Arg;

    match input {
        Expr::Array(array) => array.elem.iter().all(literal).then_some(array.elem.len()),
        Expr::Function(function) => {
            let ([part], FunctionArguments::List(values)) =
                (function.name.0.as_slice(), &function.args)
            else {
                return None;
            };
            if !matches!(
                canonical_identifier(part.as_ident()?).as_str(),
                "make_array" | "make_list"
            ) {
                return None;
            }
            values
                .args
                .iter()
                .all(|arg| matches!(arg, Unnamed(Arg(value)) if literal(value)))
                .then_some(values.args.len())
        }
        _ => None,
    }
}

fn array_number_or_null(expr: &Expr) -> bool {
    match expr {
        Expr::Value(v) => matches!(v.value, SqlValue::Number(..) | SqlValue::Null),
        Expr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr,
        } => matches!(expr.as_ref(), Expr::Value(v) if matches!(v.value, SqlValue::Number(..))),
        _ => false,
    }
}

// A terminal numeric replacement cannot grow the list or duplicate a
// variable-sized payload. The optional count limits matches, not output size.
fn bounded_numeric_array_replacement(name: &str, args: &FunctionArgumentList) -> bool {
    use FunctionArg::Unnamed;
    use FunctionArgExpr::Expr as Arg;

    fn bounded_count(expr: &Expr) -> bool {
        let magnitude = match expr {
            Expr::UnaryOp {
                op: UnaryOperator::Plus | UnaryOperator::Minus,
                expr,
            } => expr.as_ref(),
            _ => expr,
        };
        match magnitude {
            Expr::Value(ValueWithSpan {
                value: SqlValue::Number(text, false),
                ..
            }) => text
                .parse::<usize>()
                .is_ok_and(|n| n <= crate::view_contract::MAX_SQL_TYPE_NODES),
            _ => is_untyped_null(expr),
        }
    }

    let Some(("array" | "list", op)) = name.split_once('_') else {
        return false;
    };
    let [Unnamed(Arg(input)), Unnamed(Arg(from)), Unnamed(Arg(to)), rest @ ..] =
        args.args.as_slice()
    else {
        return false;
    };
    let valid_count = match (op, rest) {
        ("replace" | "replace_all", []) => true,
        ("replace_n", [Unnamed(Arg(count))]) => bounded_count(count),
        _ => false,
    };
    if !valid_count || !array_number_or_null(from) || !array_number_or_null(to) {
        return false;
    }
    if is_untyped_null(input) || list_constructor_len(input, array_number_or_null).is_some() {
        return true;
    }
    bounded_array_cast_expr(input, ArrayCastContext::Replacement)
}

fn bounded_array_cast_expr(input: &Expr, context: ArrayCastContext) -> bool {
    let Expr::Function(cast) = input else {
        return false;
    };
    let ([part], FunctionArguments::List(args)) = (cast.name.0.as_slice(), &cast.args) else {
        return false;
    };
    part.as_ident()
        .is_some_and(|name| canonical_identifier(name) == "arrow_cast")
        && bounded_source_free_arrow_cast(args, context)
}

// Keep the quantifier intact: empty lists, NULL lists and NULL elements
// have distinct SQL semantics. Never expand the left side per element.
fn bounded_list_comparison(left: &Expr, op: &BinaryOperator, right: &Expr) -> bool {
    use sqlparser::ast::ArrayElemTypeDef;

    fn integer(ty: &DataType) -> bool {
        matches!(
            ty,
            DataType::Int(None) | DataType::Integer(None) | DataType::BigInt(None)
        )
    }

    fn literal(expr: &Expr) -> bool {
        match expr {
            Expr::Cast {
                kind: CastKind::Cast | CastKind::DoubleColon,
                expr,
                data_type,
                format: None,
            } => integer(data_type) && is_untyped_null(expr),
            _ => array_number_or_null(expr),
        }
    }

    if !matches!(
        op,
        BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
    ) || !literal(left)
    {
        return false;
    }
    if list_constructor_len(right, literal).is_some() {
        return true;
    }
    match right {
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr,
            data_type: DataType::Array(ArrayElemTypeDef::SquareBracket(element, None)),
            format: None,
        } => integer(element) && is_untyped_null(expr),
        _ => bounded_array_cast_expr(right, ArrayCastContext::Quantifier),
    }
}

/// The runtime must compile this exact projection against the private one-row
/// seed and check immutability and the physical output schema before execution.
pub fn source_free_df_projection_sql(sql: &str) -> Result<String, ViewPlanError> {
    source_free_projection_sql(sql, None)
}

fn plain_df_projection(query: &Query) -> Result<&Select, ViewPlanError> {
    validate_query_level_clauses(query, false)?;
    let SetExpr::Select(select) = query.body.as_ref() else {
        return unsupported("array projection requires SELECT");
    };
    validate_plain_select_clauses(select)?;
    if query.order_by.is_some()
        || !matches!(select.flavor, sqlparser::ast::SelectFlavor::Standard)
        || select.selection.is_some()
        || select.distinct.is_some()
        || select.exclude.is_some()
        || !select.optimizer_hints.is_empty()
        || !matches!(&select.group_by, GroupByExpr::Expressions(keys, mods) if keys.is_empty() && mods.is_empty())
        || select.projection.is_empty()
        || select.projection.len() > crate::view_contract::MAX_RELATION_COLUMNS
    {
        return unsupported("array projection requires a plain SELECT without clauses");
    }
    Ok(select)
}

fn source_free_projection_sql(
    sql: &str,
    output: Option<&RelationSchema>,
) -> Result<String, ViewPlanError> {
    use sqlparser::ast::visit_expressions;
    use std::ops::ControlFlow;

    let query = parse_single_query(sql)?;
    let select = plain_df_projection(&query)?;
    if !select.from.is_empty() {
        return unsupported("source-free array projection cannot have a FROM clause");
    }
    if unnest::contains(&query) {
        return unnest::bind(select, None, output);
    }
    if output.is_some_and(|s| s.columns.len() != select.projection.len()) {
        return unsupported("source-free projection output width mismatch");
    }
    // Approval is for the complete projection. No individual scalar call
    // can authorize an unrelated sibling or bypass the shared checks.
    let bounded_scalar = closed_scalar::bounded_scalar_projection(select);
    let mut budget = ScalarExpressionBudget::default();
    let mut has_array = false;
    let mut items = Vec::with_capacity(select.projection.len());
    for (index, item) in select.projection.iter().enumerate() {
        let expr = match item {
            SelectItem::UnnamedExpr(expr) => expr,
            SelectItem::ExprWithAlias { expr, alias } => {
                let name = canonical_identifier(alias);
                if source_free_reserved_name(&name) {
                    return unsupported(
                        "source-free projection alias uses reserved __velorix_ prefix",
                    );
                }
                if name.trim().is_empty() || output.is_some_and(|s| s.columns[index].name != name) {
                    return unsupported("source-free projection alias mismatch");
                }
                expr
            }
            _ => return unsupported("source-free projection requires scalar expressions"),
        };
        let mut root = expr;
        while let Expr::Nested(inner) = root {
            root = inner;
        }
        // No SQL identifier, wildcard, placeholder or nested query may bind
        // to the seed once the runtime supplies its private FROM clause.
        let invalid = visit_expressions(expr, |node| {
            match node {
                Expr::Array(_) => has_array = true,
                Expr::AnyOp {
                    left,
                    compare_op,
                    right,
                    is_some: false,
                }
                | Expr::AllOp {
                    left,
                    compare_op,
                    right,
                } if std::ptr::eq(node, root)
                    && bounded_list_comparison(left, compare_op, right)
                    && output.is_none_or(|s| s.columns[index].data_type == SqlDataType::Bool) =>
                {
                    has_array = true;
                }
                Expr::Function(function) => {
                    let [part] = function.name.0.as_slice() else {
                        return ControlFlow::Break(());
                    };
                    let (Some(name), FunctionArguments::List(args)) =
                        (part.as_ident(), &function.args)
                    else {
                        return ControlFlow::Break(());
                    };
                    if validate_aggregate_modifiers(function, args, false).is_err()
                        || !args.args.iter().all(|arg| {
                            matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(_)))
                        })
                    {
                        return ControlFlow::Break(());
                    }
                    if bounded_scalar {
                        return ControlFlow::Continue(());
                    }
                    let name = canonical_identifier(name);
                    // A sibling array must not exempt a scaled TRUNC from
                    // the closed-scalar validator's literal/range checks.
                    if name == "trunc" && args.args.len() != 1 {
                        return ControlFlow::Break(());
                    }
                    if name == "arrow_cast" {
                        if !bounded_source_free_arrow_cast(args, ArrayCastContext::Projection) {
                            return ControlFlow::Break(());
                        }
                    } else if bounded_source_free_array_function(&name)
                        || (std::ptr::eq(node, root)
                            && bounded_numeric_array_replacement(&name, args))
                    {
                        has_array = true;
                    } else if !matches!(
                        name.as_str(),
                        "abs"
                            | "ceil"
                            | "floor"
                            | "round"
                            | "trunc"
                            | "sqrt"
                            | "cbrt"
                            | "signum"
                            | "exp"
                            | "ln"
                            | "log"
                            | "log2"
                            | "log10"
                            | "pow"
                            | "power"
                            | "sin"
                            | "cos"
                            | "tan"
                            | "length"
                            | "arrow_typeof"
                            | "cosine_distance"
                            | "inner_product"
                            | "dot_product"
                            | "cardinality"
                            | "empty"
                            | "flatten"
                            | "arrays_overlap"
                    ) {
                        return ControlFlow::Break(());
                    }
                }
                Expr::Value(value) if !matches!(value.value, SqlValue::Placeholder(_)) => {}
                // Only the complete closed-scalar gate validates time extraction
                // and literal SIMILAR TO. Array evidence must not bypass it.
                Expr::Extract { .. } | Expr::SimilarTo { .. } if bounded_scalar => {}
                Expr::Nested(_)
                | Expr::CompoundFieldAccess { .. }
                | Expr::Cast { .. }
                | Expr::TypedString(_)
                | Expr::Interval(_)
                | Expr::UnaryOp { .. }
                | Expr::BinaryOp { .. }
                | Expr::Case { .. }
                | Expr::IsNull(_)
                | Expr::IsNotNull(_)
                | Expr::Between { .. }
                | Expr::InList { .. } => {}
                _ => return ControlFlow::Break(()),
            }
            ControlFlow::Continue(())
        });
        if invalid.is_break() {
            return unsupported("expected closed scalar expressions in source-free projection");
        }
        budget.charge(expr)?;
        items.push(item.to_string());
    }
    if !has_array && !bounded_scalar {
        return unsupported("source-free projection requires an array constructor or function");
    }
    Ok(items.join(", "))
}

fn source_free_df_dag(
    sql: &str,
    output: &RelationSchema,
) -> Result<GenericDagPlanV1, ViewPlanError> {
    crate::view_contract::validate_relation_schema(output).map_err(|error| {
        ViewPlanError::UnsupportedShape {
            reason: format!("invalid source-free projection output: {error}"),
        }
    })?;
    if !output.primary_key.is_empty() {
        return unsupported("source-free projection requires a keyless output");
    }
    // Schema validation bounded the nesting depth. Arrays are terminal
    // results only, never added to the general expression or key type system.
    for column in &output.columns {
        if source_free_reserved_name(&column.name) {
            return unsupported("source-free projection output uses reserved __velorix_ prefix");
        }
        let mut leaf = &column.data_type;
        while let SqlDataType::Array { element_type } = leaf {
            leaf = element_type;
        }
        scalar_type(leaf)?;
    }
    let projection_sql = source_free_projection_sql(sql, Some(output))?;
    let fields = |id: &str, columns: &[ColumnSchema]| {
        columns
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
            .collect()
    };
    let seed = TypedExprProgramV1 {
        encoding_version: TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1,
        root: TypedExprNodeV1 {
            result_type: RuntimeScalarTypeV1::Int64,
            nullable: false,
            kind: TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Int64(1),
            },
        },
    };
    Ok(GenericDagPlanV1 {
        schema_version: 1,
        view_sql: sql.into(),
        sql_hash: stable_bytes_hash(sql.as_bytes()),
        input_relations: vec![],
        output_schema: output.clone(),
        output_order: Vec::new(),
        output_node_id: "output".into(),
        nodes: vec![
            GenericDagNodeV1 {
                node_id: "values".into(),
                fields: fields(
                    "values",
                    &[ColumnSchema {
                        name: "__empty_one".into(),
                        data_type: SqlDataType::Int64,
                        nullable: false,
                    }],
                ),
                kind: GenericDagNodeKindV1::Values {
                    rows: vec![vec![seed]],
                },
            },
            GenericDagNodeV1 {
                node_id: "project".into(),
                fields: fields("project", &output.columns),
                kind: GenericDagNodeKindV1::DataFusionProject {
                    input: "values".into(),
                    backend_id: "datafusion-56.0.0-stateless-physical-expr-v1".into(),
                    projection_sql,
                },
            },
            GenericDagNodeV1 {
                node_id: "output".into(),
                fields: fields("output", &output.columns),
                kind: GenericDagNodeKindV1::Output {
                    input: "project".into(),
                },
            },
        ],
    })
}

/// Bind a runtime-inferred source-free projection without changing ordinary core
/// inference. Only the runtime can attest physical types and function volatility.
pub fn build_source_free_df_projection(
    sql: &str,
    output: &RelationSchema,
) -> Result<VelorixLogicalViewPlanV1, ViewPlanError> {
    let generic = source_free_df_dag(sql, output)?;
    finalize_logical_plan(logical_plan_from_generic(generic, vec![])?)
}

/// Builds and validates a `VelorixLogicalViewPlanV1` from a runtime-planned
/// `GenericDagPlanV1` (which may contain `DataFusionFilter`, `DataFusionProject`,
/// or `Join` nodes) while keeping `velorix-core` `datafusion`-free.
pub fn build_native_dag_logical_plan(
    generic: GenericDagPlanV1,
    catalogs: Vec<VelorixRelationCatalogV1>,
) -> Result<VelorixLogicalViewPlanV1, ViewPlanError> {
    let sql = generic.view_sql.clone();
    let output_schema = generic.output_schema.clone();
    validate_runtime_generic_dag_structure(&generic, &sql, &catalogs, &output_schema)?;
    finalize_logical_plan(logical_plan_from_generic(generic, catalogs)?)
}

fn generic_dag_uses_runtime_nodes(plan: &GenericDagPlanV1) -> bool {
    plan.nodes.iter().any(|node| match &node.kind {
        GenericDagNodeKindV1::DataFusionFilter { .. }
        | GenericDagNodeKindV1::DataFusionProject { .. }
        | GenericDagNodeKindV1::Join { .. }
        | GenericDagNodeKindV1::AnalyticWindow { .. }
        | GenericDagNodeKindV1::EventTimeWindowAssign { .. }
        | GenericDagNodeKindV1::WatermarkGate { .. } => true,
        GenericDagNodeKindV1::Aggregate { aggregates, .. } => {
            // Core can recompile bitwise DISTINCT from SQL. Keep those plans on
            // the exact binding path, not the runtime-only structural check.
            aggregates.iter().any(|aggregate| {
                aggregate.is_distinct()
                    && !matches!(
                        aggregate,
                        GenericDagAggregateV1::BitAnd { .. }
                            | GenericDagAggregateV1::BitOr { .. }
                            | GenericDagAggregateV1::BitXor { .. }
                    )
            })
        }
        _ => false,
    })
}

fn validate_runtime_output_names<'a>(
    kind: &str,
    names: impl Iterator<Item = &'a str>,
) -> Result<(), ViewPlanError> {
    // Runtime fields already have resolved names, including quoted case.
    let mut seen = BTreeSet::new();
    for name in names {
        if !seen.insert(name) {
            return invalid_logical_plan(format!("duplicate {kind} output name {name}"));
        }
    }
    Ok(())
}

// Native scalar scans expose dictionary values as Utf8, not the batch-local
// key encoding. A physical type observation must use a layout-preserving path.
fn validate_dictionary_expression(sql: &str) -> Result<(), ViewPlanError> {
    use sqlparser::ast::visit_expressions;
    use std::ops::ControlFlow;

    let query = parse_single_query(&format!("SELECT {sql}"))?;
    let observes_layout = visit_expressions(query.as_ref(), |expr| {
        if let Expr::Function(call) = expr {
            if call
                .name
                .0
                .last()
                .and_then(|part| part.as_ident())
                .is_some_and(|name| name.value.eq_ignore_ascii_case("arrow_typeof"))
            {
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    });
    if observes_layout.is_break() {
        return invalid_logical_plan("dictionary type observation requires physical Arrow inputs");
    }
    Ok(())
}

// Only the newly appended rank is a LIMIT marker. A pass-through column,
// an ordinary ROW_NUMBER() or DISTINCT ON's private rank is not one.
fn is_limit_rank(node: &GenericDagNodeV1) -> bool {
    let GenericDagNodeKindV1::AnalyticWindow { windows, .. } = &node.kind else {
        return false;
    };
    let ([window], Some(rank)) = (windows.as_slice(), node.fields.last()) else {
        return false;
    };
    matches!(window.func, GenericDagAnalyticFuncV1::RowNumber)
        && window.partition_by.is_empty()
        && rank
            .name
            .strip_prefix("__velorix_lim_rn_")
            .is_some_and(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()))
}

// The runtime lowers an outer LIMIT into a global row number, a bounds
// predicate and a projection dropping the rank. Output ordering alone
// cannot implement LIMIT, even when all of its keys are projected.
fn validate_ranked_output(
    plan: &GenericDagPlanV1,
    bounds: TopKBounds,
) -> Result<(), ViewPlanError> {
    use GenericDagNodeKindV1 as Kind;

    if bounds.limit == 0 {
        if let [.., empty, output] = plan.nodes.as_slice() {
            if matches!(&empty.kind, Kind::Values { rows } if rows.is_empty())
                && matches!(&output.kind, Kind::Output { input } if input == &empty.node_id)
            {
                return Ok(());
            }
        }
        return invalid_logical_plan("generic DAG LIMIT 0 requires an empty output");
    }
    let [.., rank, filter, project, output] = plan.nodes.as_slice() else {
        return invalid_logical_plan("generic DAG LIMIT requires a ranked output");
    };
    let (
        Kind::AnalyticWindow { windows, .. },
        Kind::DataFusionFilter {
            input: ranked,
            predicate_sql,
            ..
        },
        Kind::DataFusionProject {
            input: filtered,
            projection_sql,
            ..
        },
        Kind::Output { input },
    ) = (&rank.kind, &filter.kind, &project.kind, &output.kind)
    else {
        return invalid_logical_plan("generic DAG LIMIT requires a rank/filter/projection");
    };
    let ([window], Some((rn, payload))) = (windows.as_slice(), rank.fields.split_last()) else {
        return invalid_logical_plan("generic DAG LIMIT requires one rank");
    };
    let columns = &plan.output_schema.columns;
    let offset = bounds.offset;
    let end =
        offset
            .checked_add(bounds.limit)
            .ok_or_else(|| ViewPlanError::InvalidLogicalPlan {
                reason: "generic DAG LIMIT and OFFSET overflow".into(),
            })?;
    let name = &rn.name;
    let predicate = format!("\"{name}\" > {offset} AND \"{name}\" <= {end}");
    let projected = payload
        .iter()
        .map(|field| format!("\"{}\"", field.name))
        .collect::<Vec<_>>()
        .join(", ");
    if ranked != &rank.node_id
        || filtered != &filter.node_id
        || input != &project.node_id
        || !is_limit_rank(rank)
        || payload.len() != columns.len()
        || predicate_sql != &predicate
        || projection_sql != &projected
    {
        return invalid_logical_plan("generic DAG LIMIT differs from its ranked output");
    }
    if !plan.output_order.is_empty()
        && (window.order_by.len() != plan.output_order.len()
            || window
                .order_by
                .iter()
                .zip(&plan.output_order)
                .any(|(spec, key)| {
                    spec.descending != key.descending
                        || spec.nulls_first != key.nulls_first
                        || columns
                            .get(spec.ordinal)
                            .is_none_or(|col| col.name != key.column)
                }))
    {
        return invalid_logical_plan("generic DAG LIMIT rank differs from ORDER BY");
    }
    Ok(())
}

fn validate_runtime_generic_dag_structure(
    plan: &GenericDagPlanV1,
    original_sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    output_schema: &RelationSchema,
) -> Result<(), ViewPlanError> {
    if plan.schema_version != 1
        || plan.view_sql != original_sql
        || plan.sql_hash != stable_bytes_hash(original_sql.as_bytes())
        || &plan.output_schema != output_schema
        || plan.nodes.is_empty()
    {
        return invalid_logical_plan("runtime generic DAG metadata mismatch");
    }
    let query = parse_single_query(original_sql)?;
    let (order, bounds) = runtime_output_order(&query, &output_schema.columns)?;
    if plan.output_order != order {
        return invalid_logical_plan("runtime generic DAG ORDER BY differs from original SQL");
    }
    // A rehashed plan must not retain a hidden truncation after the SQL
    // loses its LIMIT, or introduce an extra one before the validated tail.
    let expected_ranks = usize::from(bounds.as_ref().is_some_and(|b| b.limit != 0));
    if plan.nodes.iter().filter(|node| is_limit_rank(node)).count() != expected_ranks {
        return invalid_logical_plan("generic DAG LIMIT rank count differs from original SQL");
    }
    if let Some(bounds) = bounds {
        validate_ranked_output(plan, bounds)?;
    }
    // A runtime-only, source-free node cannot be trusted on structural
    // validation alone: bind its SQL, backend, seed, fields and every edge
    // before a factory or restore path can compile the projection text.
    if (catalogs.is_empty() || plan.input_relations.is_empty())
        && generic_dag_uses_runtime_nodes(plan)
    {
        if !catalogs.is_empty() || !plan.input_relations.is_empty() {
            return invalid_logical_plan("source-free runtime DAG has unexpected inputs");
        }
        let expected = source_free_df_dag(original_sql, output_schema)?;
        if plan.output_node_id != expected.output_node_id
            || plan.nodes.len() != expected.nodes.len()
            || !plan
                .nodes
                .iter()
                .zip(&expected.nodes)
                .all(|(a, b)| nodes_equal(a, b))
        {
            return invalid_logical_plan("source-free runtime DAG differs from its SQL binding");
        }
        return Ok(());
    }
    for catalog in catalogs {
        catalog.validate()?;
    }
    if catalogs.iter().any(|catalog| {
        catalog.relation_schema.columns.iter().any(|column| {
            matches!(
                column.physical_arrow_type,
                ArrowPhysicalTypeV1::DictionaryUtf8 { .. }
            )
        })
    }) {
        for node in &plan.nodes {
            match &node.kind {
                GenericDagNodeKindV1::DataFusionFilter {
                    predicate_sql: sql, ..
                }
                | GenericDagNodeKindV1::DataFusionProject {
                    projection_sql: sql,
                    ..
                }
                | GenericDagNodeKindV1::Join {
                    filter_sql: Some(sql),
                    ..
                } => {
                    validate_dictionary_expression(sql)?;
                }
                _ => {}
            }
        }
    }
    // Inspect the real catalog, not just the plan: a forged scan could
    // otherwise hide the array by dropping its column and source id.
    let array_input = catalogs.iter().any(|catalog| {
        let schema = &catalog.relation_schema;
        schema.columns.iter().any(|column| {
            column.column_id != schema.weight_column_id
                && matches!(
                    column.physical_arrow_type,
                    ArrowPhysicalTypeV1::List { .. } | ArrowPhysicalTypeV1::FixedSizeBinary { .. }
                )
        })
    });
    let expands = unnest::contains(&query);
    let carries_struct = catalogs.iter().any(unnest::has_struct);
    if (expands || carries_struct) && !array_input {
        return invalid_logical_plan("bound UNNEST or scan-only Struct requires a list scan");
    }
    if array_input {
        validate_bound_array_projection(
            plan,
            catalogs,
            (expands || carries_struct).then_some(query.as_ref()),
        )?;
    }
    if !expands {
        // A rehashed projection cannot introduce expansion absent from the SQL.
        for node in &plan.nodes {
            if let GenericDagNodeKindV1::DataFusionProject { projection_sql, .. } = &node.kind {
                unnest::reject_scalar_projection(projection_sql)?;
            }
        }
    }
    if plan
        .output_schema
        .columns
        .iter()
        .any(|column| !valid_runtime_field(&column.data_type, array_input))
        || plan
            .nodes
            .iter()
            .skip(usize::from(array_input))
            .flat_map(|node| &node.fields)
            .any(|field| !valid_runtime_field(&field.data_type, array_input))
    {
        return invalid_logical_plan("runtime generic DAG contains an unsupported field type");
    }
    // Runtime planners can disambiguate internal fields independently of
    // the published schema. Check both, without folding quoted names again.
    let output_kind = if plan
        .nodes
        .iter()
        .any(|node| matches!(node.kind, GenericDagNodeKindV1::Aggregate { .. }))
    {
        "aggregate"
    } else {
        "projection"
    };
    validate_runtime_output_names(
        output_kind,
        output_schema.columns.iter().map(|c| c.name.as_str()),
    )?;
    let mut node_fields = BTreeMap::<String, Vec<GenericDagFieldV1>>::new();
    for (idx, node) in plan.nodes.iter().enumerate() {
        let is_last = idx + 1 == plan.nodes.len();
        match &node.kind {
            GenericDagNodeKindV1::AnalyticWindow { input, windows } => {
                let Some(in_fields) = node_fields.get(input) else {
                    return invalid_logical_plan(
                        "runtime generic DAG analytic window input missing",
                    );
                };
                if windows.is_empty() {
                    return invalid_logical_plan("runtime generic DAG analytic windows empty");
                }
                if node.fields.len() != in_fields.len() + windows.len() {
                    return invalid_logical_plan(
                        "runtime generic DAG analytic window output arity mismatch",
                    );
                }
                for (w_idx, window) in windows.iter().enumerate() {
                    if window.partition_by.iter().any(|&o| o >= in_fields.len())
                        || window.order_by.iter().any(|o| o.ordinal >= in_fields.len())
                    {
                        return invalid_logical_plan(
                            "runtime generic DAG analytic window ordinal out of bounds",
                        );
                    }
                    let arg_ordinal = match &window.func {
                        GenericDagAnalyticFuncV1::RowNumber
                        | GenericDagAnalyticFuncV1::Rank
                        | GenericDagAnalyticFuncV1::DenseRank
                        | GenericDagAnalyticFuncV1::PercentRank
                        | GenericDagAnalyticFuncV1::CumeDist => None,
                        GenericDagAnalyticFuncV1::Ntile { buckets } => {
                            if *buckets == 0 {
                                return invalid_logical_plan("NTILE buckets must be >= 1");
                            }
                            None
                        }
                        GenericDagAnalyticFuncV1::Lag { input, .. }
                        | GenericDagAnalyticFuncV1::Lead { input, .. }
                        | GenericDagAnalyticFuncV1::FirstValue { input, .. }
                        | GenericDagAnalyticFuncV1::LastValue { input, .. }
                        | GenericDagAnalyticFuncV1::Sum { input }
                        | GenericDagAnalyticFuncV1::Min { input }
                        | GenericDagAnalyticFuncV1::Max { input }
                        | GenericDagAnalyticFuncV1::Avg { input } => Some(*input),
                        GenericDagAnalyticFuncV1::NthValue { input, n, .. } => {
                            if *n == 0 {
                                return invalid_logical_plan("NTH_VALUE argument n must be >= 1");
                            }
                            Some(*input)
                        }
                        GenericDagAnalyticFuncV1::Count { input } => *input,
                    };
                    if arg_ordinal.is_some_and(|o| o >= in_fields.len()) {
                        return invalid_logical_plan(
                            "runtime generic DAG analytic window function input out of bounds",
                        );
                    }
                    let has_range_offset =
                        matches!(window.frame.units, GenericDagWindowFrameUnitsV1::Range)
                            && (matches!(
                                window.frame.start,
                                GenericDagWindowBoundV1::Preceding { .. }
                                    | GenericDagWindowBoundV1::Following { .. }
                            ) || matches!(
                                window.frame.end,
                                GenericDagWindowBoundV1::Preceding { .. }
                                    | GenericDagWindowBoundV1::Following { .. }
                            ));
                    if has_range_offset {
                        let valid_order = window.order_by.len() == 1
                            && matches!(
                                in_fields[window.order_by[0].ordinal].data_type,
                                SqlDataType::Int8
                                    | SqlDataType::Int16
                                    | SqlDataType::Int32
                                    | SqlDataType::Int64
                                    | SqlDataType::UInt8
                                    | SqlDataType::UInt16
                                    | SqlDataType::UInt32
                                    | SqlDataType::UInt64
                                    | SqlDataType::Date
                                    | SqlDataType::Timestamp { timezone: None }
                            );
                        if !valid_order {
                            return invalid_logical_plan(
                                "RANGE frame offset bounds require a single integer, date, or timestamp ORDER BY key",
                            );
                        }
                    }
                    let frame_valid = match (window.frame.start, window.frame.end) {
                        (GenericDagWindowBoundV1::UnboundedFollowing, _)
                        | (_, GenericDagWindowBoundV1::UnboundedPreceding) => false,
                        (
                            GenericDagWindowBoundV1::Preceding { offset: s },
                            GenericDagWindowBoundV1::Preceding { offset: e },
                        ) => s >= e,
                        (
                            GenericDagWindowBoundV1::Following { offset: s },
                            GenericDagWindowBoundV1::Following { offset: e },
                        ) => s <= e,
                        (
                            GenericDagWindowBoundV1::Following { .. },
                            GenericDagWindowBoundV1::Preceding { .. }
                            | GenericDagWindowBoundV1::CurrentRow,
                        )
                        | (
                            GenericDagWindowBoundV1::CurrentRow,
                            GenericDagWindowBoundV1::Preceding { .. },
                        ) => false,
                        _ => true,
                    };
                    if !frame_valid {
                        return invalid_logical_plan("invalid analytic window frame bounds");
                    }
                    let out_field = &node.fields[in_fields.len() + w_idx];
                    if out_field.data_type != window.output_type
                        || out_field.nullable != window.nullable
                    {
                        return invalid_logical_plan(
                            "runtime generic DAG analytic window output type mismatch",
                        );
                    }
                }
            }
            GenericDagNodeKindV1::EventTimeWindowAssign {
                input,
                time_ordinal,
                window_kind: kind,
                lateness_allowance_ns,
            } => {
                let Some(in_fields) = node_fields.get(input) else {
                    return invalid_logical_plan(
                        "runtime generic DAG event-time assign input missing",
                    );
                };
                if *time_ordinal >= in_fields.len()
                    || !matches!(
                        in_fields[*time_ordinal].data_type,
                        SqlDataType::Timestamp { timezone: None } | SqlDataType::Int64
                    )
                {
                    return invalid_logical_plan(
                        "runtime generic DAG event-time column must be timestamp or int64",
                    );
                }
                if *lateness_allowance_ns < 0 {
                    return invalid_logical_plan("lateness_allowance_ns must be non-negative");
                }
                match kind {
                    GenericDagWindowKindV1::Tumble { size_ns } => {
                        if *size_ns <= 0 {
                            return invalid_logical_plan("TUMBLE size must be positive");
                        }
                    }
                    GenericDagWindowKindV1::Hop { slide_ns, size_ns } => {
                        if *slide_ns <= 0 || *size_ns <= 0 {
                            return invalid_logical_plan("HOP slide and size must be positive");
                        }
                        let fanout = ((i128::from(*size_ns) - 1) / i128::from(*slide_ns)) + 1;
                        if fanout > NATIVE_DAG_MAX_HOP_FANOUT {
                            return invalid_logical_plan(
                                "HOP fanout exceeds maximum of 1024 windows per row",
                            );
                        }
                    }
                    GenericDagWindowKindV1::Cumulate { step_ns, size_ns } => {
                        if *step_ns <= 0 || *size_ns <= 0 || *size_ns < *step_ns {
                            return invalid_logical_plan(
                                "CUMULATE requires positive step_ns and size_ns >= step_ns",
                            );
                        }
                        let fanout = ((i128::from(*size_ns) - 1) / i128::from(*step_ns)) + 1;
                        if fanout > NATIVE_DAG_MAX_HOP_FANOUT {
                            return invalid_logical_plan(
                                "CUMULATE fanout exceeds maximum of 1024 windows per row",
                            );
                        }
                    }
                }
                if node.fields.len() != in_fields.len() + 2 {
                    return invalid_logical_plan(
                        "runtime generic DAG event-time assign output arity mismatch",
                    );
                }
                let expected_wt = in_fields[*time_ordinal].data_type.clone();
                for f in &node.fields[in_fields.len()..] {
                    if f.data_type != expected_wt {
                        return invalid_logical_plan(
                            "runtime generic DAG window bound type mismatch",
                        );
                    }
                }
            }
            GenericDagNodeKindV1::WatermarkGate {
                input,
                window_end_ordinal,
                watermark_sources,
                lateness_allowance_ns,
                correction_horizon_ns,
            } => {
                let Some(in_fields) = node_fields.get(input) else {
                    return invalid_logical_plan(
                        "runtime generic DAG watermark gate input missing",
                    );
                };
                if *window_end_ordinal >= in_fields.len()
                    || !matches!(
                        in_fields[*window_end_ordinal].data_type,
                        SqlDataType::Timestamp { timezone: None } | SqlDataType::Int64
                    )
                {
                    return invalid_logical_plan(
                        "runtime generic DAG watermark gate window_end must be timestamp or int64",
                    );
                }
                if node.fields.len() != in_fields.len() {
                    return invalid_logical_plan(
                        "runtime generic DAG watermark gate output arity mismatch",
                    );
                }
                if watermark_sources.is_empty()
                    || watermark_sources
                        .iter()
                        .any(|src| !plan.input_relations.iter().any(|r| &r.relation_id == src))
                {
                    return invalid_logical_plan(
                        "runtime generic DAG watermark_sources must reference declared input relations",
                    );
                }
                if *lateness_allowance_ns < 0 || correction_horizon_ns.is_some_and(|h| h < 0) {
                    return invalid_logical_plan(
                        "watermark gate lateness/correction horizon must be non-negative",
                    );
                }
            }
            GenericDagNodeKindV1::Output { input } => {
                if !is_last || node.node_id != plan.output_node_id {
                    return invalid_logical_plan("runtime generic DAG output must be final node");
                }
                validate_runtime_output_names(
                    output_kind,
                    node.fields.iter().map(|f| f.name.as_str()),
                )?;
                let Some(in_fields) = node_fields.get(input) else {
                    return invalid_logical_plan("runtime generic DAG output input missing");
                };
                if in_fields.len() != output_schema.columns.len()
                    || node.fields.len() != output_schema.columns.len()
                {
                    return invalid_logical_plan("runtime generic DAG output arity mismatch");
                }
                for (f, col) in node.fields.iter().zip(&output_schema.columns) {
                    if f.data_type != col.data_type {
                        return invalid_logical_plan("runtime generic DAG output type mismatch");
                    }
                }
            }
            GenericDagNodeKindV1::Scan {
                relation,
                source_column_ids,
            } => {
                let Some(cat) = catalogs.iter().find(|c| {
                    c.relation_schema.relation_id == relation.relation_id
                        && c.relation_schema.relation_version == relation.relation_version
                        && c.schema_fingerprint.to_string() == relation.schema_fingerprint
                }) else {
                    return invalid_logical_plan("runtime generic DAG scan catalog mismatch");
                };
                let input_rel = catalog_input_relation_schema(cat).map_err(|e| {
                    ViewPlanError::InvalidLogicalPlan {
                        reason: e.to_string(),
                    }
                })?;
                if source_column_ids.len() != node.fields.len()
                    || node.fields.len() != input_rel.columns.len()
                {
                    return invalid_logical_plan("runtime generic DAG scan column count mismatch");
                }
                let visible = cat
                    .relation_schema
                    .columns
                    .iter()
                    .filter(|col| col.column_id != cat.relation_schema.weight_column_id);
                for ((col_id, field), (col, in_col)) in source_column_ids
                    .iter()
                    .zip(&node.fields)
                    .zip(visible.zip(&input_rel.columns))
                {
                    if col_id != &col.column_id
                        || field.name != in_col.name
                        || field.nullable != in_col.nullable
                        || field.data_type != in_col.data_type
                    {
                        return invalid_logical_plan(
                            "runtime generic DAG scan source-column binding mismatch",
                        );
                    }
                    if matches!(
                        col.physical_arrow_type,
                        ArrowPhysicalTypeV1::DictionaryUtf8 { .. }
                    ) && (field.data_type != SqlDataType::Utf8
                        || field.physical_arrow_type.is_some())
                    {
                        return invalid_logical_plan("dictionary scan requires logical Utf8");
                    }
                    if field.physical_arrow_type.as_ref() != scan_layout(&col.physical_arrow_type) {
                        return invalid_logical_plan("scan physical override mismatch");
                    }
                }
            }
            GenericDagNodeKindV1::Values { .. } => {}
            GenericDagNodeKindV1::Filter { input, .. }
            | GenericDagNodeKindV1::DataFusionFilter { input, .. } => {
                let Some(in_fields) = node_fields.get(input) else {
                    return invalid_logical_plan("runtime generic DAG filter input missing");
                };
                if in_fields.len() != node.fields.len() {
                    return invalid_logical_plan("runtime generic DAG filter arity mismatch");
                }
            }
            GenericDagNodeKindV1::Project { input, .. }
            | GenericDagNodeKindV1::DataFusionProject { input, .. } => {
                validate_runtime_output_names(
                    "projection",
                    node.fields.iter().map(|f| f.name.as_str()),
                )?;
                if !node_fields.contains_key(input) {
                    return invalid_logical_plan("runtime generic DAG unary input missing");
                }
            }
            GenericDagNodeKindV1::Aggregate {
                input,
                group_keys,
                aggregates,
                output,
            } => {
                validate_runtime_output_names(
                    "aggregate",
                    node.fields.iter().map(|f| f.name.as_str()),
                )?;
                let Some(in_fields) = node_fields.get(input) else {
                    return invalid_logical_plan("runtime generic DAG unary input missing");
                };
                if output.is_empty() || output.len() != node.fields.len() {
                    return invalid_logical_plan(
                        "runtime generic DAG aggregate output width mismatch",
                    );
                }
                // Group keys need not be projected. Every accumulator needs a
                // slot, even when a later projection folds away its only use.
                if aggregates.len() > output.len() {
                    return invalid_logical_plan(
                        "runtime generic DAG missing aggregate output slot",
                    );
                }
                let mut represented = vec![false; aggregates.len()];
                for slot in output {
                    match slot {
                        GenericDagAggregateOutputV1::Group { index } => {
                            let Some(_) = group_keys.get(*index) else {
                                return invalid_logical_plan(
                                    "runtime generic DAG group output index out of bounds",
                                );
                            };
                        }
                        GenericDagAggregateOutputV1::Aggregate { index } => {
                            let Some(seen) = represented.get_mut(*index) else {
                                return invalid_logical_plan(
                                    "runtime generic DAG aggregate output index out of bounds",
                                );
                            };
                            *seen = true;
                        }
                    }
                }
                if represented.contains(&false) {
                    return invalid_logical_plan(
                        "runtime generic DAG missing aggregate output slot",
                    );
                }
                for key in group_keys {
                    if key
                        .bindings
                        .iter()
                        .any(|b| b.field.ordinal as usize >= in_fields.len())
                    {
                        return invalid_logical_plan(
                            "runtime generic DAG aggregate group key out of bounds",
                        );
                    }
                }
                for agg in aggregates {
                    if matches!(
                        agg,
                        GenericDagAggregateV1::Count {
                            input: None,
                            distinct: true,
                        }
                    ) {
                        return invalid_logical_plan("COUNT(DISTINCT *) is not supported");
                    }
                    let expr = match agg {
                        GenericDagAggregateV1::Count { input, .. } => input.as_ref(),
                        GenericDagAggregateV1::Sum { input, .. }
                        | GenericDagAggregateV1::Min { input, .. }
                        | GenericDagAggregateV1::Max { input, .. }
                        | GenericDagAggregateV1::Avg { input, .. }
                        | GenericDagAggregateV1::Median { input }
                        | GenericDagAggregateV1::PercentileCont { input, .. }
                        | GenericDagAggregateV1::BoolAnd { input, .. }
                        | GenericDagAggregateV1::BoolOr { input, .. }
                        | GenericDagAggregateV1::BitAnd { input, .. }
                        | GenericDagAggregateV1::BitOr { input, .. }
                        | GenericDagAggregateV1::BitXor { input, .. }
                        | GenericDagAggregateV1::VarPop { input, .. }
                        | GenericDagAggregateV1::VarSamp { input, .. }
                        | GenericDagAggregateV1::StddevPop { input, .. }
                        | GenericDagAggregateV1::StddevSamp { input, .. }
                        | GenericDagAggregateV1::StringAgg { input, .. }
                        | GenericDagAggregateV1::AnyValue { input } => Some(input),
                    };
                    if let Some(expr) = expr {
                        if expr
                            .bindings
                            .iter()
                            .any(|b| b.field.ordinal as usize >= in_fields.len())
                        {
                            return invalid_logical_plan(
                                "runtime generic DAG aggregate input out of bounds",
                            );
                        }
                    }
                }
            }
            GenericDagNodeKindV1::UnionAll { inputs } => {
                if inputs.is_empty() {
                    return invalid_logical_plan("runtime generic DAG union inputs empty");
                }
                for input in inputs {
                    let Some(in_fields) = node_fields.get(input) else {
                        return invalid_logical_plan("runtime generic DAG union input missing");
                    };
                    if in_fields.len() != node.fields.len() {
                        return invalid_logical_plan("runtime generic DAG union arity mismatch");
                    }
                }
            }
            GenericDagNodeKindV1::Join {
                left,
                right,
                join_kind,
                left_keys,
                right_keys,
                filter_sql,
                filter_backend_id,
            } => {
                if filter_sql.is_some() != filter_backend_id.is_some() {
                    return invalid_logical_plan(
                        "runtime generic DAG join filter_sql and filter_backend_id must both be set",
                    );
                }
                let (Some(lf), Some(rf)) = (node_fields.get(left), node_fields.get(right)) else {
                    return invalid_logical_plan("runtime generic DAG join input missing");
                };
                if left_keys.is_empty() || left_keys.len() != right_keys.len() {
                    return invalid_logical_plan("runtime generic DAG join keys invalid");
                }
                let in_mark = *join_kind == GenericDagJoinKindV1::LeftInMark;
                if in_mark && (left_keys.len() != 1 || filter_sql.is_some()) {
                    return invalid_logical_plan(
                        "left_in_mark requires one key per side and no residual filter",
                    );
                }
                for (&lk, &rk) in left_keys.iter().zip(right_keys) {
                    let (Some(l_field), Some(r_field)) = (lf.get(lk), rf.get(rk)) else {
                        return invalid_logical_plan("runtime generic DAG join key out of bounds");
                    };
                    if l_field.data_type != r_field.data_type {
                        return invalid_logical_plan("runtime generic DAG join key type mismatch");
                    }
                    if in_mark {
                        if l_field.id.node_id != *left
                            || r_field.id.node_id != *right
                            || l_field.id.ordinal as usize != lk
                            || r_field.id.ordinal as usize != rk
                        {
                            return invalid_logical_plan("left_in_mark key identity mismatch");
                        }
                        if !supports_left_in_mark_keys(l_field, r_field) {
                            return invalid_logical_plan(
                                "unsupported left_in_mark key type or layout",
                            );
                        }
                    }
                }
                let expected_len = match join_kind {
                    GenericDagJoinKindV1::LeftSemi | GenericDagJoinKindV1::LeftAnti => lf.len(),
                    GenericDagJoinKindV1::LeftInMark => {
                        validate_left_in_mark_output(node, lf)?;
                        lf.len() + 1
                    }
                    GenericDagJoinKindV1::LeftMark => {
                        if node
                            .fields
                            .last()
                            .is_none_or(|f| f.data_type != SqlDataType::Bool || f.nullable)
                        {
                            return invalid_logical_plan(
                                "runtime generic DAG left_mark output must end with non-null bool",
                            );
                        }
                        lf.len() + 1
                    }
                    _ => lf.len() + rf.len(),
                };
                if node.fields.len() != expected_len {
                    return invalid_logical_plan("runtime generic DAG join output arity mismatch");
                }
            }
        }
        if node_fields
            .insert(node.node_id.clone(), node.fields.clone())
            .is_some()
        {
            return invalid_logical_plan("runtime generic DAG duplicate node identity");
        }
    }
    Ok(())
}

fn validate_left_in_mark_output(
    node: &GenericDagNodeV1,
    left: &[GenericDagFieldV1],
) -> Result<(), ViewPlanError> {
    let Some((mark, prefix)) = node.fields.split_last() else {
        return invalid_logical_plan("left_in_mark output is missing its mark");
    };
    if mark.data_type != SqlDataType::Bool || !mark.nullable || mark.physical_arrow_type.is_some() {
        return invalid_logical_plan("left_in_mark output must end with a nullable Boolean");
    }
    if prefix.len() != left.len()
        || prefix.iter().zip(left).any(|(output, input)| {
            output.name != input.name
                || output.data_type != input.data_type
                || output.nullable != input.nullable
                || output.physical_arrow_type != input.physical_arrow_type
        })
    {
        return invalid_logical_plan("left_in_mark output must preserve all left fields in order");
    }
    if node.node_id.is_empty()
        || node.fields.iter().enumerate().any(|(ordinal, field)| {
            field.id.node_id != node.node_id
                || field.id.ordinal as usize != ordinal
                || field.name.is_empty()
        })
    {
        return invalid_logical_plan("invalid left_in_mark output field identity");
    }
    validate_runtime_output_names("left_in_mark", node.fields.iter().map(|f| f.name.as_str()))
}

// Fixed binary cells have exact byte identity but no typed scalar ordering.
// The caller must first verify the direct Scan -> DFProject -> Output shape.
fn valid_runtime_field(ty: &SqlDataType, bound: bool) -> bool {
    scalar_type(ty).is_ok()
        || (bound
            && matches!(ty, SqlDataType::Binary {length}
        if *length > 0 && i32::try_from(*length).is_ok()))
}

fn is_array_scan(node: &GenericDagNodeV1) -> bool {
    matches!(node.kind, GenericDagNodeKindV1::Scan { .. })
        && node.fields.iter().any(|field| {
            matches!(
                field.data_type,
                SqlDataType::Array { .. } | SqlDataType::Binary { .. }
            )
        })
}

// Lists and their unused Struct siblings may cross exactly the scan edge.
// Retain them for source replay, never as typed expressions, keys or outputs.
fn validate_bound_array_projection(
    plan: &GenericDagPlanV1,
    catalogs: &[VelorixRelationCatalogV1],
    bound_query: Option<&Query>,
) -> Result<(), ViewPlanError> {
    use GenericDagNodeKindV1 as Kind;
    let ([scan, project, output], [catalog]) = (plan.nodes.as_slice(), catalogs) else {
        return invalid_logical_plan("array scan requires a single bound projection");
    };
    let Kind::Scan {
        relation,
        source_column_ids,
    } = &scan.kind
    else {
        return invalid_logical_plan("array projection requires a scan root");
    };
    let Kind::DataFusionProject {
        input,
        backend_id,
        projection_sql,
    } = &project.kind
    else {
        return invalid_logical_plan("array scan requires a DataFusion projection");
    };
    if !is_array_scan(scan)
        || relation != &logical_relation_from_catalog(catalog)
        || plan.input_relations != std::slice::from_ref(relation)
        || input != &scan.node_id
        || backend_id != "datafusion-56.0.0-stateless-physical-expr-v1"
        || projection_sql.trim().is_empty()
        || !matches!(&output.kind, Kind::Output { input } if input == &project.node_id)
        || !plan.output_schema.primary_key.is_empty()
    {
        return invalid_logical_plan("array scan requires a bound DataFusion projection");
    }
    let schema = &catalog.relation_schema;
    let visible = schema
        .columns
        .iter()
        .filter(|column| column.column_id != schema.weight_column_id);
    if visible.clone().map(|c| &c.column_id).ne(source_column_ids)
        || scan.fields.len() != source_column_ids.len()
    {
        return invalid_logical_plan("array scan source column binding mismatch");
    }
    let input_schema =
        crate::view_contract::catalog_input_relation_schema(catalog).map_err(|error| {
            ViewPlanError::InvalidLogicalPlan {
                reason: format!("invalid array scan catalog: {error}"),
            }
        })?;
    if let Some(query) = bound_query {
        let expected =
            unnest::bind_bound(query, catalog, &input_schema, Some(&plan.output_schema))?;
        if projection_sql != &expected
            || project.fields.iter().map(|f| &f.name).ne(plan
                .output_schema
                .columns
                .iter()
                .map(|c| &c.name))
        {
            return invalid_logical_plan("list projection differs from its SQL binding");
        }
    }
    for ((column, field), declared) in visible.zip(&scan.fields).zip(&input_schema.columns) {
        if field.name != column.name
            || field.nullable != column.nullable
            || field.data_type != declared.data_type
        {
            return invalid_logical_plan("array scan field binding mismatch");
        }
        if matches!(
            field.data_type,
            SqlDataType::Array { .. } | SqlDataType::Binary { .. }
        ) && (schema.primary_key_column_ids.contains(&column.column_id)
            || column.semantic_role == crate::relation::RelationSemanticRoleV1::PrimaryKey
            || schema.event_time_column_id.as_ref() == Some(&column.column_id))
        {
            return invalid_logical_plan("array scan cannot use a list key or event time");
        }
        // The validated catalog fixes the physical type for every scalar
        // except strings. Only top-level string overrides are representable.
        let mut physical = &column.physical_arrow_type;
        let mut logical = &field.data_type;
        while let SqlDataType::Array { element_type } = logical {
            let ArrowPhysicalTypeV1::List {
                element_type: inner,
            } = physical
            else {
                return invalid_logical_plan("array scan list layout mismatch");
            };
            logical = element_type;
            physical = inner;
        }
        if matches!(field.data_type, SqlDataType::Struct { .. }) {
            // bind_bound verified every child against the validated catalog
            // and proved neither the original nor the stored SQL reads it.
            if bound_query.is_none() || field.physical_arrow_type.is_some() {
                return invalid_logical_plan("unattested Struct scan layout");
            }
            continue;
        }
        if let SqlDataType::Binary { length } = &field.data_type {
            if !matches!(physical, ArrowPhysicalTypeV1::FixedSizeBinary { length: actual } if actual == length)
            {
                return invalid_logical_plan("binary scan requires exact physical width");
            }
        } else {
            scalar_type(logical)?;
        }
        let expected_override = match &column.physical_arrow_type {
            kind @ (ArrowPhysicalTypeV1::LargeUtf8 | ArrowPhysicalTypeV1::Utf8View) => Some(kind),
            _ if *logical == SqlDataType::Utf8 && *physical != ArrowPhysicalTypeV1::Utf8 => {
                return invalid_logical_plan("array scan unsupported physical string layout");
            }
            _ => None,
        };
        if field.physical_arrow_type.as_ref() != expected_override {
            return invalid_logical_plan("array scan physical override mismatch");
        }
    }
    crate::view_contract::validate_relation_schema(&plan.output_schema).map_err(|error| {
        ViewPlanError::InvalidLogicalPlan {
            reason: format!("invalid array projection output: {error}"),
        }
    })?;
    for node in &plan.nodes {
        for (ordinal, field) in node.fields.iter().enumerate() {
            if field.id.node_id != node.node_id || field.id.ordinal as usize != ordinal {
                return invalid_logical_plan("array projection field identity mismatch");
            }
        }
    }
    for ((projected, emitted), column) in project
        .fields
        .iter()
        .zip(&output.fields)
        .zip(&plan.output_schema.columns)
    {
        if projected.data_type != emitted.data_type
            || emitted.data_type != column.data_type
            || projected.nullable != emitted.nullable
            || projected.physical_arrow_type != emitted.physical_arrow_type
            || emitted.name != column.name
            || emitted.nullable != column.nullable
            || !matches!(
                (&emitted.data_type, &emitted.physical_arrow_type),
                (_, None)
                    | (
                        SqlDataType::Utf8,
                        Some(ArrowPhysicalTypeV1::LargeUtf8 | ArrowPhysicalTypeV1::Utf8View)
                    )
            )
        {
            return invalid_logical_plan("array projection scalar output mismatch");
        }
    }
    Ok(())
}

/// Classify an already SQL-binding-validated plan; this does not validate it.
pub fn generic_dag_is_source_free(plan: &GenericDagPlanV1) -> bool {
    plan.input_relations.is_empty()
        && plan
            .nodes
            .iter()
            .any(|node| matches!(&node.kind, GenericDagNodeKindV1::Values { .. }))
        && !plan
            .nodes
            .iter()
            .any(|node| matches!(&node.kind, GenericDagNodeKindV1::Scan { .. }))
}

pub(super) fn validate_native_dag_logical_binding(
    logical: &VelorixLogicalViewPlanV1,
) -> Result<(), ViewPlanError> {
    if let VelorixLogicalViewExecutionV1::DataFusionScalar {
        output_schema,
        projection_sql,
        ..
    } = &logical.execution
    {
        if output_schema.columns.iter().any(|c| matches!(c.data_type, SqlDataType::Struct { .. }))
            || logical.nodes.iter().any(|node| matches!(
                node,
                VelorixLogicalViewPlanNodeV1::GenericOperator { node, .. }
                    if node.fields.iter().any(|f| matches!(f.data_type, SqlDataType::Struct { .. }))
            ))
        {
            return invalid_logical_plan("Struct requires an attested list-bearing DAG scan");
        }
        if logical.view_sql.to_ascii_lowercase().contains("unnest") {
            let query = parse_single_query(&logical.view_sql)?;
            if unnest::contains(&query) {
                return invalid_logical_plan("UNNEST cannot use scalar-only execution");
            }
        }
        unnest::reject_scalar_projection(projection_sql)?;
        return validate_runtime_output_names(
            "projection",
            output_schema.columns.iter().map(|c| c.name.as_str()),
        );
    }
    let VelorixLogicalViewExecutionV1::NativeDag { plan, catalogs } = &logical.execution else {
        if logical
            .nodes
            .iter()
            .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::GenericOperator { .. }))
        {
            return invalid_logical_plan("generic operator requires native DAG execution");
        }
        return Ok(());
    };
    validate_generic_dag_binding(plan, &logical.view_sql, catalogs, &plan.output_schema)?;
    // Only the validated scan and its outgoing edge may carry input lists.
    // As for source-free terminal arrays, compare fields and ports exactly.
    let source_free_df = catalogs.is_empty() && generic_dag_uses_runtime_nodes(plan);
    let array_scan_id = plan
        .nodes
        .first()
        .filter(|node| is_array_scan(node))
        .map(|node| &node.node_id);
    let expected = if generic_dag_uses_runtime_nodes(plan) {
        logical_plan_from_generic((**plan).clone(), catalogs.clone())?
    } else {
        let expected_generic = plan_generic_dag(&logical.view_sql, catalogs, &plan.output_schema)?;
        logical_plan_from_generic(expected_generic, catalogs.clone())?
    };
    if logical.input_relations != expected.input_relations
        || logical.output_relation != expected.output_relation
        || logical.state_requirements != expected.state_requirements
        || logical.nodes.len() != expected.nodes.len()
    {
        return invalid_logical_plan("native DAG logical identity mismatch");
    }
    for (actual, expected) in logical.nodes.iter().zip(&expected.nodes) {
        match (actual, expected) {
            (
                VelorixLogicalViewPlanNodeV1::Output {
                    node_id: a,
                    input: ai,
                    relation: ar,
                },
                VelorixLogicalViewPlanNodeV1::Output {
                    node_id: b,
                    input: bi,
                    relation: br,
                },
            ) if a == b && ai == bi && ar == br => {}
            (
                VelorixLogicalViewPlanNodeV1::GenericOperator {
                    node: a,
                    inputs: ai,
                },
                VelorixLogicalViewPlanNodeV1::GenericOperator {
                    node: b,
                    inputs: bi,
                },
            ) => {
                if a.fields.len() != b.fields.len()
                    || ai.len() != bi.len()
                    || (!source_free_df
                        && array_scan_id != Some(&b.node_id)
                        && a.fields.iter().any(|field| {
                            !valid_runtime_field(&field.data_type, array_scan_id.is_some())
                        }))
                    || !nodes_equal(a, b)
                {
                    return invalid_logical_plan("native DAG logical node mismatch");
                }
                for (a, b) in ai.iter().zip(bi) {
                    if a.port_id != b.port_id
                        || a.producer_node_id != b.producer_node_id
                        || a.fields.len() != b.fields.len()
                        || (!source_free_df
                            && array_scan_id != Some(&b.producer_node_id)
                            && a.fields.iter().any(|field| {
                                !valid_runtime_field(&field.data_type, array_scan_id.is_some())
                            }))
                        || a.fields != b.fields
                    {
                        return invalid_logical_plan("native DAG logical edge mismatch");
                    }
                }
            }
            _ => return invalid_logical_plan("native DAG logical node mismatch"),
        }
    }
    Ok(())
}

/// Bind a validated logical DAG to the actual runtime catalogs and output schema.
pub fn validate_native_dag_runtime_binding(
    logical: &VelorixLogicalViewPlanV1,
    catalogs: &[VelorixRelationCatalogV1],
    output_schema: &RelationSchema,
) -> Result<(), ViewPlanError> {
    let VelorixLogicalViewExecutionV1::NativeDag {
        plan,
        catalogs: embedded,
    } = &logical.execution
    else {
        return invalid_logical_plan("expected native DAG execution");
    };
    if embedded.as_slice() != catalogs || &plan.output_schema != output_schema {
        return invalid_logical_plan(
            "native DAG runtime inputs or output differ from admitted bindings",
        );
    }
    validate_logical_view_plan(logical)?;
    Ok(())
}

/// Recompile the original SQL against the real catalogs and compare every field and edge.
pub fn validate_generic_dag_binding(
    plan: &GenericDagPlanV1,
    original_sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    output_schema: &RelationSchema,
) -> Result<(), ViewPlanError> {
    if plan.schema_version != 1 {
        return invalid_logical_plan("unsupported generic DAG schema version");
    }
    if generic_dag_uses_runtime_nodes(plan) {
        return validate_runtime_generic_dag_structure(plan, original_sql, catalogs, output_schema);
    }
    let expected = plan_generic_dag(original_sql, catalogs, output_schema)?;
    if plan.nodes.len() != expected.nodes.len()
        || plan.output_schema.columns.len() != expected.output_schema.columns.len()
        || plan
            .nodes
            .iter()
            .zip(&expected.nodes)
            .any(|(a, b)| a.fields.len() != b.fields.len())
    {
        return invalid_logical_plan("generic DAG shape differs from original SQL");
    }
    if plan
        .output_schema
        .columns
        .iter()
        .any(|column| scalar_type(&column.data_type).is_err())
        || plan
            .nodes
            .iter()
            .flat_map(|node| &node.fields)
            .any(|field| scalar_type(&field.data_type).is_err())
    {
        return invalid_logical_plan("generic DAG contains an unsupported field type");
    }
    if plan.schema_version != expected.schema_version
        || plan.view_sql != expected.view_sql
        || plan.sql_hash != expected.sql_hash
        || plan.input_relations != expected.input_relations
        || plan.output_schema != expected.output_schema
        || plan.output_order != expected.output_order
        || plan.output_node_id != expected.output_node_id
        || plan.nodes.len() != expected.nodes.len()
        || !plan
            .nodes
            .iter()
            .zip(&expected.nodes)
            .all(|(a, b)| nodes_equal(a, b))
    {
        return invalid_logical_plan(
            "generic DAG differs from original SQL or real relation bindings",
        );
    }
    Ok(())
}

fn expressions_equal(a: &GenericDagExprV1, b: &GenericDagExprV1) -> bool {
    a.bindings == b.bindings && programs_equal(&a.program, &b.program)
}

fn programs_equal(a: &TypedExprProgramV1, b: &TypedExprProgramV1) -> bool {
    if a.encoding_version != b.encoding_version {
        return false;
    }
    let mut pending = vec![(&a.root, &b.root)];
    while let Some((a, b)) = pending.pop() {
        if a.result_type != b.result_type || a.nullable != b.nullable {
            return false;
        }
        match (&a.kind, &b.kind) {
            (
                TypedExprKindV1::Column { column_id: a },
                TypedExprKindV1::Column { column_id: b },
            ) if a == b => {}
            (TypedExprKindV1::Literal { value: a }, TypedExprKindV1::Literal { value: b })
                if a == b => {}
            (
                TypedExprKindV1::Call {
                    function: af,
                    args: aa,
                },
                TypedExprKindV1::Call {
                    function: bf,
                    args: ba,
                },
            ) if af == bf && aa.len() == ba.len() => pending.extend(aa.iter().zip(ba)),
            (
                TypedExprKindV1::UdfCall {
                    identity: ai,
                    args: aa,
                },
                TypedExprKindV1::UdfCall {
                    identity: bi,
                    args: ba,
                },
            ) if ai == bi && aa.len() == ba.len() => pending.extend(aa.iter().zip(ba)),
            _ => return false,
        }
    }
    true
}

fn aggregates_equal(a: &GenericDagAggregateV1, b: &GenericDagAggregateV1) -> bool {
    match (a, b) {
        (
            GenericDagAggregateV1::PercentileCont {
                input: a,
                percentile_bits: ap,
                descending: ad,
            },
            GenericDagAggregateV1::PercentileCont {
                input: b,
                percentile_bits: bp,
                descending: bd,
            },
        ) => ap == bp && ad == bd && expressions_equal(a, b),
        (
            GenericDagAggregateV1::Count {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::Count {
                input: b,
                distinct: bd,
            },
        ) => {
            ad == bd
                && match (a, b) {
                    (None, None) => true,
                    (Some(a), Some(b)) => expressions_equal(a, b),
                    _ => false,
                }
        }
        (
            GenericDagAggregateV1::Sum {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::Sum {
                input: b,
                distinct: bd,
            },
        )
        | (
            GenericDagAggregateV1::Min {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::Min {
                input: b,
                distinct: bd,
            },
        )
        | (
            GenericDagAggregateV1::Max {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::Max {
                input: b,
                distinct: bd,
            },
        )
        | (
            GenericDagAggregateV1::Avg {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::Avg {
                input: b,
                distinct: bd,
            },
        ) => ad == bd && expressions_equal(a, b),
        (
            GenericDagAggregateV1::Median { input: a },
            GenericDagAggregateV1::Median { input: b },
        )
        | (
            GenericDagAggregateV1::AnyValue { input: a },
            GenericDagAggregateV1::AnyValue { input: b },
        ) => expressions_equal(a, b),
        (
            GenericDagAggregateV1::BoolAnd {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::BoolAnd {
                input: b,
                distinct: bd,
            },
        )
        | (
            GenericDagAggregateV1::BoolOr {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::BoolOr {
                input: b,
                distinct: bd,
            },
        )
        | (
            GenericDagAggregateV1::BitAnd {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::BitAnd {
                input: b,
                distinct: bd,
            },
        )
        | (
            GenericDagAggregateV1::BitOr {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::BitOr {
                input: b,
                distinct: bd,
            },
        )
        | (
            GenericDagAggregateV1::BitXor {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::BitXor {
                input: b,
                distinct: bd,
            },
        )
        | (
            GenericDagAggregateV1::VarPop {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::VarPop {
                input: b,
                distinct: bd,
            },
        )
        | (
            GenericDagAggregateV1::VarSamp {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::VarSamp {
                input: b,
                distinct: bd,
            },
        )
        | (
            GenericDagAggregateV1::StddevPop {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::StddevPop {
                input: b,
                distinct: bd,
            },
        )
        | (
            GenericDagAggregateV1::StddevSamp {
                input: a,
                distinct: ad,
            },
            GenericDagAggregateV1::StddevSamp {
                input: b,
                distinct: bd,
            },
        ) => ad == bd && expressions_equal(a, b),
        (
            GenericDagAggregateV1::StringAgg {
                input: a,
                delimiter: da,
                distinct: ad,
            },
            GenericDagAggregateV1::StringAgg {
                input: b,
                delimiter: db,
                distinct: bd,
            },
        ) => da == db && ad == bd && expressions_equal(a, b),
        _ => false,
    }
}

fn nodes_equal(a: &GenericDagNodeV1, b: &GenericDagNodeV1) -> bool {
    if a.node_id != b.node_id || a.fields != b.fields {
        return false;
    }
    match (&a.kind, &b.kind) {
        (GenericDagNodeKindV1::Values { rows: a }, GenericDagNodeKindV1::Values { rows: b }) => {
            a.len() == b.len()
                && a.iter().zip(b).all(|(a, b)| {
                    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| programs_equal(a, b))
                })
        }
        (
            GenericDagNodeKindV1::Scan {
                relation: ar,
                source_column_ids: ac,
            },
            GenericDagNodeKindV1::Scan {
                relation: br,
                source_column_ids: bc,
            },
        ) => ar == br && ac == bc,
        (
            GenericDagNodeKindV1::Filter {
                input: ai,
                predicate: ap,
            },
            GenericDagNodeKindV1::Filter {
                input: bi,
                predicate: bp,
            },
        ) => ai == bi && expressions_equal(ap, bp),
        (
            GenericDagNodeKindV1::Project {
                input: ai,
                expressions: ae,
            },
            GenericDagNodeKindV1::Project {
                input: bi,
                expressions: be,
            },
        ) => {
            ai == bi
                && ae.len() == be.len()
                && ae.iter().zip(be).all(|(a, b)| expressions_equal(a, b))
        }
        (
            GenericDagNodeKindV1::DataFusionFilter {
                input: ai,
                backend_id: ab,
                predicate_sql: ap,
            },
            GenericDagNodeKindV1::DataFusionFilter {
                input: bi,
                backend_id: bb,
                predicate_sql: bp,
            },
        ) => ai == bi && ab == bb && ap == bp,
        (
            GenericDagNodeKindV1::DataFusionProject {
                input: ai,
                backend_id: ab,
                projection_sql: ap,
            },
            GenericDagNodeKindV1::DataFusionProject {
                input: bi,
                backend_id: bb,
                projection_sql: bp,
            },
        ) => ai == bi && ab == bb && ap == bp,
        (
            GenericDagNodeKindV1::UnionAll { inputs: a },
            GenericDagNodeKindV1::UnionAll { inputs: b },
        ) => a == b,
        (
            GenericDagNodeKindV1::Join {
                left: al,
                right: ar,
                join_kind: ak,
                left_keys: alk,
                right_keys: ark,
                filter_sql: af,
                filter_backend_id: ab,
            },
            GenericDagNodeKindV1::Join {
                left: bl,
                right: br,
                join_kind: bk,
                left_keys: blk,
                right_keys: brk,
                filter_sql: bf,
                filter_backend_id: bb,
            },
        ) => al == bl && ar == br && ak == bk && alk == blk && ark == brk && af == bf && ab == bb,
        (
            GenericDagNodeKindV1::Aggregate {
                input: ai,
                group_keys: ag,
                aggregates: aa,
                output: ao,
            },
            GenericDagNodeKindV1::Aggregate {
                input: bi,
                group_keys: bg,
                aggregates: ba,
                output: bo,
            },
        ) => {
            ai == bi
                && ao == bo
                && ag.len() == bg.len()
                && aa.len() == ba.len()
                && ag.iter().zip(bg).all(|(a, b)| expressions_equal(a, b))
                && aa.iter().zip(ba).all(|(a, b)| aggregates_equal(a, b))
        }
        (
            GenericDagNodeKindV1::AnalyticWindow {
                input: ai,
                windows: aw,
            },
            GenericDagNodeKindV1::AnalyticWindow {
                input: bi,
                windows: bw,
            },
        ) => ai == bi && aw == bw,
        (
            GenericDagNodeKindV1::EventTimeWindowAssign {
                input: ai,
                time_ordinal: at,
                window_kind: ak,
                lateness_allowance_ns: al,
            },
            GenericDagNodeKindV1::EventTimeWindowAssign {
                input: bi,
                time_ordinal: bt,
                window_kind: bk,
                lateness_allowance_ns: bl,
            },
        ) => ai == bi && at == bt && ak == bk && al == bl,
        (
            GenericDagNodeKindV1::WatermarkGate {
                input: ai,
                window_end_ordinal: aw,
                watermark_sources: asrc,
                lateness_allowance_ns: al,
                correction_horizon_ns: ac,
            },
            GenericDagNodeKindV1::WatermarkGate {
                input: bi,
                window_end_ordinal: bw,
                watermark_sources: bsrc,
                lateness_allowance_ns: bl,
                correction_horizon_ns: bc,
            },
        ) => ai == bi && aw == bw && asrc == bsrc && al == bl && ac == bc,
        (GenericDagNodeKindV1::Output { input: a }, GenericDagNodeKindV1::Output { input: b }) => {
            a == b
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_free_allows_bounded_functions_only_with_array_evidence() {
        for sql in [
            "SELECT ARRAY_APPEND([abs(-1)], 2) AS items",
            "SELECT list_length(make_list(1, 2)) AS n",
            "SELECT array_remove([1], 1), array_position([1, 2], 2)",
            "SELECT make_array(round(sqrt(4)), 3) AS items",
            "select [1,2,3]::int[], [['1']]::int[][], arrow_typeof([]::text[]);",
        ] {
            assert!(source_free_df_projection_sql(sql).is_ok(), "{sql}");
        }
        assert!(source_free_df_projection_sql("SELECT abs(-1)").is_err());
        assert!(source_free_df_projection_sql("SELECT arrow_typeof(1)").is_err());
    }

    #[test]
    fn source_free_allows_bounded_vector_and_list_operations() {
        for sql in [
            "SELECT array_sum([1, 2]), list_avg([2.0]), array_product([3]), array_avg(NULL)",
            "SELECT array_add([1], [2]), list_subtract([1], [2]), array_scale([2.0], 3.0)",
            "SELECT array_normalize([3.0, 4.0]), list_distance([1], [2])",
            "SELECT cosine_distance([1.0], [2.0]), inner_product([1], [2]), dot_product([2], [3])",
            "SELECT array_min([1]), list_max([2]), array_compact([1, NULL])",
            "SELECT array_pop_front([1]), list_pop_back([2]), list_extract([3], 1)",
            "SELECT array_indexof([1], 1), array_remove_n([1, 1], 1, 1), arrays_overlap([1], [1])",
            "SELECT list_cat([1], [2]), list_push_front(0, [1]), array_push_back([1], 2)",
            "SELECT cardinality([[1]]), empty([]), flatten([[1], [2]])",
        ] {
            assert!(source_free_df_projection_sql(sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn source_free_quantified_lists_preserve_native_comparisons() {
        for quantifier in ["ANY", "ALL"] {
            for op in ["=", "<>", "<", "<=", ">", ">="] {
                let sql = format!("SELECT 5 {op} {quantifier}(make_array(3, NULL)) AS result");
                let projection = source_free_df_projection_sql(&sql).unwrap();
                assert!(projection.contains(quantifier), "{projection}");
                assert_eq!(
                    source_free_df_projection_sql(&format!("SELECT {projection}")).unwrap(),
                    projection
                );
            }
        }
        for sql in [
            "SELECT NULL > ANY(make_array())",
            "SELECT NULL = ALL(arrow_cast(make_array(), 'List(Int64)'))",
            "SELECT 5 <> ANY(make_array(NULL::INT, NULL::INT))",
            "SELECT 5 > ALL(NULL::INT[])",
            "SELECT (-2 <= ANY([-1, NULL])), 5 = ALL(ARRAY[5, 5])",
        ] {
            assert!(source_free_df_projection_sql(sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn source_free_quantifiers_reject_open_or_expanding_operands() {
        for sql in [
            "SELECT 1 = ANY(SELECT 1)",
            "SELECT 1 = ANY(1), [1]",
            "SELECT 1 = ALL(arrow_cast(1, 'Int64'))",
            "SELECT 1 = ALL(arrow_cast([1], 'List(List(Int64))'))",
            "SELECT 1 = ANY(array_repeat(1, 1000000000))",
            "SELECT 1 = ANY([[1]])",
            "SELECT [1] = ANY([[1]])",
            "SELECT 1 = ALL(make_array(DISTINCT 1))",
            "SELECT 1 = ALL(make_array(__empty_one))",
            "SELECT 1 = ALL([$1])",
            "SELECT random() > ANY([1])",
            "SELECT 1 = ALL([1]), random()",
            "SELECT 1 = ANY([1]) FROM t",
            "SELECT make_array(1 = ANY([1]))",
        ] {
            assert!(source_free_df_projection_sql(sql).is_err(), "{sql}");
        }
        let half = vec!["1"; crate::view_contract::MAX_SQL_TYPE_NODES / 2].join(",");
        let sql = format!("SELECT 1 = ANY([{half}]), 2 > ALL([{half}])");
        let error = source_free_df_projection_sql(&sql).unwrap_err();
        assert!(error.to_string().contains("node budget"), "{error}");
    }

    #[test]
    fn source_free_quantifiers_require_boolean_output() {
        let sql = "SELECT 5 > ANY(make_array(6, NULL)) AS matched";
        let mut output = RelationSchema {
            relation_id: "out".into(),
            relation_name: "out".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"out"),
            columns: vec![ColumnSchema {
                name: "matched".into(),
                data_type: SqlDataType::Bool,
                nullable: true,
            }],
            primary_key: vec![],
        };
        assert!(source_free_projection_sql(sql, Some(&output)).is_ok());
        output.columns[0].data_type = SqlDataType::Int64;
        assert!(source_free_projection_sql(sql, Some(&output)).is_err());
    }

    #[test]
    fn source_free_numeric_casts_require_literal_targets_and_matching_lists() {
        for sql in [
            "SELECT array_avg(arrow_cast(make_array(), 'List(Float64)'))",
            "SELECT array_sum(arrow_cast([1, -2, NULL], 'LargeList(Int64)'))",
            "SELECT list_min(arrow_cast(make_list(1.0, 'NaN'::double), 'List(Float32)'))",
            "SELECT array_position(arrow_cast([1, 2], 'List(Int32)'), arrow_cast(1, 'Int32'))",
            "SELECT array_length(arrow_cast(NULL, 'List(UInt16)'))",
        ] {
            assert!(source_free_df_projection_sql(sql).is_ok(), "{sql}");
        }
        for target in [
            "FixedSizeList(1000000000, Int64)",
            "List(FixedSizeList(1000000000, Int64))",
            "LargeList(List(Int32))",
            "ListView(Int64)",
            "LargeListView(Utf8)",
            "List(Int64) trailing",
            "List(Int64, Int32)",
            "List()",
            "Dictionary(Int32, Utf8)",
        ] {
            let sql = format!("SELECT array_length(arrow_cast([1], '{target}'))");
            assert!(source_free_df_projection_sql(&sql).is_err(), "{sql}");
        }
        for sql in [
            "SELECT arrow_cast([1], 'List(' || 'Int64)')",
            "SELECT arrow_cast([1], 'List(Int64)', 1)",
            "SELECT arrow_cast([[1]], 'List(Int64)')",
            "SELECT array_sum(arrow_cast(array_repeat(1, 1000000000), 'List(Int64)'))",
            "SELECT [arrow_cast(replace('a', 'a', 'aa'), 'Int64')]",
            "SELECT array_sum(array_replace_all([1], 1, 2))",
            "SELECT array_length(list_resize([1], 1000000000))",
            "SELECT array_to_string([1, 2], 'x')",
            "SELECT array_sum([1]), random()",
        ] {
            assert!(source_free_df_projection_sql(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn source_free_literal_list_casts_preserve_native_layout_and_operations() {
        for sql in [
            "SELECT array_slice(arrow_cast(['h', NULL, 'o'], 'LargeList(Utf8)'), -2, 3)",
            "SELECT list_element(arrow_cast(make_list('x', 'y'), 'FixedSizeList(2, Utf8)'), 1)",
            "SELECT array_pop_back(arrow_cast([[1], NULL, []], 'FixedSizeList(3, List(Int64))'))",
            "SELECT array_length(arrow_cast(make_array([true], [false]), 'LargeList(List(Boolean))'))",
            "SELECT array_position(arrow_cast([[1], [2]], 'LargeList(LargeList(Int64))'), [2])",
            "SELECT array_remove(arrow_cast([[1], [2]], 'FixedSizeList(2, FixedSizeList(1, Int64))'), [1])",
            "SELECT arrow_typeof(arrow_cast([[-1, NULL]], 'List(FixedSizeList(2, Int32))')) AS t",
        ] {
            let projection = source_free_df_projection_sql(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert!(projection.contains("arrow_cast("), "{projection}");
            assert_eq!(
                source_free_df_projection_sql(&format!("SELECT {projection}")).unwrap(),
                projection
            );
        }
    }

    #[test]
    fn source_free_list_casts_reject_hidden_slots_and_untrusted_shapes() {
        for (input, target) in [
            ("NULL", "FixedSizeList(1, Int64)"),
            ("[1]", "FixedSizeList(2, Int64)"),
            ("[1, 2]", "FixedSizeList(1, Int64)"),
            ("[]", "FixedSizeList(0, Int64)"),
            ("[1]", "FixedSizeList(+1, Int64)"),
            ("[1]", "FixedSizeList(18446744073709551616, Int64)"),
            ("[NULL]", "List(FixedSizeList(4096, Int64))"),
            (
                "[]",
                "List(FixedSizeList(4096, FixedSizeList(4096, Int64)))",
            ),
            ("[[1], [1, 2]]", "LargeList(FixedSizeList(1, Int64))"),
            ("[[1]]", "List(List(Int64, field: x))"),
            ("[1]", "LargeList(Utf8)"),
            ("[false]", "FixedSizeList(1, Int64)"),
            ("[__empty_one]", "FixedSizeList(1, Int64)"),
            ("make_array(DISTINCT 1)", "FixedSizeList(1, Int64)"),
            ("[array_repeat(1, 999999999)]", "LargeList(List(Int64))"),
            ("[random()]", "FixedSizeList(1, Float64)"),
        ] {
            let sql = format!("SELECT array_length(arrow_cast({input}, '{target}'))");
            assert!(source_free_df_projection_sql(&sql).is_err(), "{sql}");
        }
        let depth = crate::view_contract::MAX_SQL_TYPE_NESTING_DEPTH + 1;
        let target = format!("{}Int64{}", "List(".repeat(depth), ")".repeat(depth));
        let sql = format!("SELECT array_length(arrow_cast([], '{target}'))");
        assert!(source_free_df_projection_sql(&sql).is_err());
        for sql in [
            "SELECT 1 = ANY(arrow_cast([[1]], 'List(List(Int64))'))",
            "SELECT 1 = ALL(arrow_cast([1], 'FixedSizeList(1, Int64)'))",
            "SELECT array_length(arrow_cast(['a'], 'LargeList(Utf8)')), random()",
        ] {
            assert!(source_free_df_projection_sql(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn source_free_replacement_requires_terminal_fixed_width_values() {
        for sql in [
            "SELECT array_replace([1, 2], 2, -1), list_replace_all(make_array(1, NULL), NULL, 5)",
            "SELECT array_replace_n(arrow_cast([1, 2], 'FixedSizeList(2, Int64)'), 1, 0, 3)",
            "SELECT list_replace(arrow_cast([], 'LargeList(Int64)'), 1, NULL)",
        ] {
            assert!(source_free_df_projection_sql(sql).is_ok(), "{sql}");
        }
        for sql in [
            "SELECT array_replace_all([1], 1, [1, 2])",
            "SELECT list_replace_all(arrow_cast(['a'], 'List(Utf8)'), NULL, NULL)",
            "SELECT array_replace_n([1], 1, 2, random())",
            "SELECT list_replace_n([1], 1, 2, 1000000000)",
            "SELECT list_replace_n([1], 1, 2)",
            "SELECT array_replace([1], 1, 2, 3)",
            "SELECT array_replace(array_repeat(1, 999999999), 1, 2)",
            "SELECT array_replace_all([1], 1, 2) OVER ()",
            "SELECT [list_replace([1], 1, 2)]",
        ] {
            assert!(source_free_df_projection_sql(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn source_free_constructors_share_one_expression_budget() {
        let half = vec!["1"; crate::view_contract::MAX_SQL_TYPE_NODES / 2].join(",");
        let item = format!("array_sum(arrow_cast([{half}], 'List(Int64)'))");
        assert!(source_free_df_projection_sql(&format!("SELECT {item}")).is_ok());
        let sql = format!("SELECT {item} AS a, {item} AS b");
        let error = source_free_df_projection_sql(&sql).unwrap_err();
        assert!(error.to_string().contains("node budget"), "{error}");
    }

    #[test]
    fn closed_scalars_share_projection_guards_without_opening_other_calls() {
        let sql = "SELECT trunc(9, 0) AS n, date_part('year', DATE '2024-01-01'), find_in_set('a', 'b,a')";
        assert!(source_free_df_projection_sql(sql).is_ok());
        for sql in [
            "SELECT find_in_set('a', 'a'), abs(1)",
            "SELECT date_part('year', DATE '2024-01-01') FROM t",
            "SELECT trunc(1.2, 1) WHERE true",
            "SELECT find_in_set(__empty_one, 'a')",
            "SELECT trunc(1.2, 1) AS __VeLoRiX_hidden",
            "SELECT trunc(1.2, 1), random()",
            "SELECT [1], trunc(1.2, 2147483647)",
            "SELECT [1], find_in_set(repeat('a', 1000000000), 'a')",
            "SELECT 1",
            "SELECT 1 + 2",
            "SELECT length('array_length([1])')",
        ] {
            assert!(source_free_df_projection_sql(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn source_free_similar_to_preserves_native_predicates_and_shares_one_limit() {
        let projection = "'a.^$' NOT SIMILAR TO '_.^$' AS a, NULL SIMILAR TO '%' AS b";
        assert_eq!(
            source_free_df_projection_sql(&format!("SELECT {projection}")).unwrap(),
            projection
        );
        let predicates = (0..16)
            .map(|i| format!("'x' SIMILAR TO 'x' AS p{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT trunc(1, 0), {predicates}");
        assert!(source_free_df_projection_sql(&sql).is_ok());
        assert!(
            source_free_df_projection_sql(&format!("{sql}, NULL NOT SIMILAR TO NULL")).is_err()
        );
    }

    #[test]
    fn similar_to_cannot_bypass_the_complete_projection_guard() {
        for sql in [
            "SELECT [1], 'x' SIMILAR TO 'x'",
            "SELECT 'x' NOT SIMILAR TO 'x', array_length([1])",
            "SELECT ['x' SIMILAR TO 'x*']",
            "SELECT [1], ('x' SIMILAR TO 'x') IS NULL",
            "SELECT 'x' SIMILAR TO '%', NULL SIMILAR TO '(a)+'",
            "SELECT trunc(1, 0), 'x' SIMILAR TO 'x' ESCAPE '!'",
            "SELECT 'x' SIMILAR TO 'x', random()",
            "SELECT 'x' SIMILAR TO 'x' FROM t",
            "SELECT 'x' SIMILAR TO 'x' WHERE true",
        ] {
            assert!(source_free_df_projection_sql(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn closed_time_extraction_preserves_precision_and_both_sql_forms() {
        for (clock, target) in [
            ("23:32:50", "Time32(Second)"),
            ("23:32:50.123", "Time32(Millisecond)"),
            ("23:32:50.123456", "Time64(Microsecond)"),
            ("23:32:50.123456789", "Time64(Nanosecond)"),
        ] {
            let input = format!("arrow_cast('{clock}'::time, '{target}')");
            for unit in [
                "hour",
                "minute",
                "second",
                "millisecond",
                "microsecond",
                "nanosecond",
                "epoch",
            ] {
                let sql = format!(
                    "SELECT date_part('{unit}', {input}) AS p, EXTRACT({unit} FROM {input}) AS e"
                );
                let projection = source_free_df_projection_sql(&sql)
                    .unwrap_or_else(|error| panic!("{sql}: {error}"));
                assert_eq!(projection.matches(clock).count(), 2);
                assert_eq!(projection.matches(target).count(), 2);
                assert_eq!(
                    source_free_df_projection_sql(&format!("SELECT {projection}")).unwrap(),
                    projection
                );
            }
        }
    }

    #[test]
    fn extract_us_accepts_only_the_unquoted_microsecond_alias_on_bounded_times() {
        let input = "arrow_cast('23:32:50.123456789'::time, 'Time64(Nanosecond)')";
        for field in ["us", "US"] {
            let sql = format!("SELECT extract({field} from {input})");
            let projection = source_free_df_projection_sql(&sql).unwrap();
            assert_eq!(
                source_free_df_projection_sql(&format!("SELECT {projection}")).unwrap(),
                projection
            );
        }
        for field in [r#""us""#, "us_extra", "unknown"] {
            let sql = format!("SELECT extract({field} from {input})");
            assert!(source_free_df_projection_sql(&sql).is_err(), "{sql}");
        }
        assert!(source_free_df_projection_sql("SELECT extract(us FROM __empty_one)").is_err());
    }

    #[test]
    fn time_extraction_cannot_authorize_an_open_projection_or_array_sibling() {
        let input = "arrow_cast('12:34:56'::time, 'Time32(Second)')";
        let extract = format!("EXTRACT(hour FROM {input})");
        let part = format!("date_part('second', {input})");
        let valid = format!("SELECT {extract}, {part}, trunc(1.2, 1)");
        assert!(source_free_df_projection_sql(&valid).is_ok());
        for sql in [
            format!("SELECT {input}"),
            format!("SELECT {extract}, {input}"),
            format!("SELECT {extract} AS __velorix_private"),
            format!("SELECT {extract} FROM t"),
            format!("SELECT {extract} WHERE true"),
            format!("SELECT {extract}, random()"),
            format!("SELECT [1], {extract}"),
            format!("SELECT {part}, [1]"),
            "SELECT [EXTRACT(hour FROM 1)]".into(),
            format!("SELECT EXTRACT(year FROM {input})"),
            format!("SELECT EXTRACT(timezone FROM {input})"),
            format!("SELECT date_part('timezone', {input})"),
            format!("SELECT date_part('day', {input})"),
            format!("SELECT date_part($1, {input})"),
            format!("SELECT date_part('hour', {input}) OVER ()"),
            "SELECT extract(hour FROM arrow_cast(NULL::time with time zone, 'Time32(Second)'))"
                .into(),
            "SELECT extract(hour FROM arrow_cast(NULL::time(3), 'Time32(Second)'))".into(),
        ] {
            assert!(source_free_df_projection_sql(&sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn source_free_rejects_unbounded_or_unlisted_functions_at_any_depth() {
        for sql in [
            "SELECT [replace(replace('a', 'a', 'aa'), 'a', 'aa')]",
            "SELECT [1], length(REPLACE('a', 'a', 'aa'))",
            "SELECT array_length(list_repeat(1, 1000000000))",
            "SELECT arrow_typeof([replace('a', 'a', 'aa')])",
            "SELECT array_replace_all(['a'], 'a', 'aa')",
            "SELECT array_unknown([1])",
            "SELECT list_unknown([1])",
            "SELECT [random()]",
        ] {
            let error = source_free_df_projection_sql(sql).unwrap_err();
            assert!(
                error.to_string().contains("closed scalar"),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn source_free_reserves_internal_aliases_and_inferred_output_names() {
        for sql in [
            "SELECT [1] AS __velorix_private",
            r#"SELECT [1] AS "__VeLoRiX_private""#,
        ] {
            let error = source_free_df_projection_sql(sql).unwrap_err();
            assert!(error.to_string().contains("reserved __velorix_"), "{error}");
        }
        assert!(source_free_df_projection_sql("SELECT [1] AS user__velorix_items").is_ok());

        let output = RelationSchema {
            relation_id: "out".into(),
            relation_name: "out".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"out"),
            columns: vec![ColumnSchema {
                name: "__VELORIX_private".into(),
                data_type: SqlDataType::Array {
                    element_type: Box::new(SqlDataType::Int64),
                },
                nullable: false,
            }],
            primary_key: vec![],
        };
        let error = source_free_df_dag("SELECT [1]", &output).unwrap_err();
        assert!(error.to_string().contains("reserved __velorix_"), "{error}");
    }

    fn wildcard_catalog() -> VelorixRelationCatalogV1 {
        use crate::relation::{
            RelationOperationV1, RelationSemanticRoleV1, VelorixLogicalTypeV1,
            VelorixRelationSchemaV1, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
        };
        let columns = ["a", "b", "c", "d", "weight"]
            .into_iter()
            .enumerate()
            .map(|(ordinal, name)| RelationColumnV1 {
                column_id: format!("col_{name}"),
                name: name.into(),
                ordinal: ordinal as u32,
                logical_type: VelorixLogicalTypeV1::Int64,
                physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                nullable: name == "b",
                semantic_role: if name == "weight" {
                    RelationSemanticRoleV1::Weight
                } else {
                    RelationSemanticRoleV1::Value
                },
            })
            .collect();
        VelorixRelationCatalogV1::from_relation_schema(
            VelorixRelationSchemaV1 {
                relation_id: "input_id".into(),
                relation_name: "measurements".into(),
                relation_version: "v1".into(),
                columns,
                primary_key_column_ids: vec![],
                weight_column_id: "col_weight".into(),
                allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
                event_time_column_id: None,
            },
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()
    }

    fn inferred_test_schema(sql: &str, catalogs: &[VelorixRelationCatalogV1]) -> RelationSchema {
        let columns = infer_generic_dag_output_columns(sql, catalogs).unwrap();
        RelationSchema {
            relation_id: "output_id".into(),
            relation_name: "result".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(&serde_json::to_vec(&columns).unwrap()),
            columns,
            primary_key: vec![],
        }
    }

    #[test]
    fn source_free_unnest_keeps_zipped_roots_and_rebinds_the_seed_projection() {
        for sql in [
            "SELECT unnest([1,2,3])",
            "SELECT unnest([]) AS item",
            "SELECT unnest([1,NULL]) AS a, unnest(['x']) AS b, -1 AS id",
            "SELECT UNNEST([true,false]) AS flag, NULL AS missing",
        ] {
            let projection = source_free_df_projection_sql(sql).unwrap();
            assert!(projection.to_ascii_lowercase().starts_with("unnest("));
            assert_eq!(
                source_free_df_projection_sql(&format!("SELECT {projection}")).unwrap(),
                projection
            );
        }
        let sql = "SELECT unnest([1, NULL]) AS item";
        let mut output =
            inferred_test_schema("SELECT b AS item FROM measurements", &[wildcard_catalog()]);
        let mut plan = source_free_df_dag(sql, &output).unwrap();
        validate_generic_dag_binding(&plan, sql, &[], &output).unwrap();
        let GenericDagNodeKindV1::DataFusionProject { projection_sql, .. } =
            &mut plan.nodes[1].kind
        else {
            panic!("expected DF projection")
        };
        *projection_sql = "unnest([2]) AS item".into();
        assert!(validate_generic_dag_binding(&plan, sql, &[], &output).is_err());
        output.columns[0].nullable = false;
        assert!(source_free_df_dag(sql, &output).is_err());
        output.columns[0].nullable = true;
        output.columns[0].data_type = SqlDataType::Bool;
        assert!(source_free_df_dag(sql, &output).is_err());
    }

    #[test]
    fn source_free_unnest_rejects_non_root_calls_and_unbounded_siblings() {
        for sql in [
            "SELECT unnest(__empty_one)",
            "SELECT unnest([__empty_one])",
            "SELECT unnest([1]) AS __empty_one",
            "SELECT unnest([1]) AS \"__VeLoRiX_private\"",
            "SELECT unnest([1]) AS item, 1 AS item",
            "SELECT unnest([1]) + 1",
            "SELECT unnest([[1]])",
            "SELECT unnest(unnest([[1]]))",
            "SELECT unnest([1]), unnest([unnest([2])])",
            "SELECT unnest(struct(1,2))",
            "SELECT unnest([1, $1])",
            "SELECT unnest([(SELECT 1)])",
            "SELECT unnest(array_repeat(1, 999999999))",
            "SELECT unnest([1]), array_length([1])",
            "SELECT unnest([1]), [1]",
            "SELECT unnest(DISTINCT [1])",
            "SELECT unnest([1], [2])",
            "SELECT unnest([1]) OVER ()",
            "SELECT * FROM unnest([1])",
            "SELECT unnest([1]) LIMIT 1",
        ] {
            assert!(source_free_df_projection_sql(sql).is_err(), "{sql}");
        }
        let half = vec!["1"; crate::view_contract::MAX_SQL_TYPE_NODES / 2].join(",");
        let sql = format!("SELECT unnest([{half}]) AS a, unnest([{half}]) AS b");
        let error = source_free_df_projection_sql(&sql).unwrap_err();
        assert!(error.to_string().contains("node budget"), "{error}");
    }

    fn unnest_catalog() -> VelorixRelationCatalogV1 {
        use crate::relation::{VelorixLogicalTypeV1, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID};

        let mut source = wildcard_catalog().relation_schema;
        source.relation_name = "t".into();
        source.columns[0].name = "id".into();
        for (column, name) in source.columns[1..3].iter_mut().zip(["items", "more"]) {
            column.name = name.into();
            column.logical_type = VelorixLogicalTypeV1::Array {
                element_type: Box::new(VelorixLogicalTypeV1::Int64),
            };
            column.physical_arrow_type = ArrowPhysicalTypeV1::List {
                element_type: Box::new(ArrowPhysicalTypeV1::Int64),
            };
        }
        VelorixRelationCatalogV1::from_relation_schema(
            source,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()
    }

    #[test]
    fn bound_unnest_dispatches_only_direct_lists_and_scalar_companions() {
        let catalog = unnest_catalog();
        let bind = |sql| bound_unnest_projection_sql(sql, &catalog);
        assert_eq!(
            bind("SELECT array_length(items) AS n FROM t").unwrap(),
            None
        );
        assert_eq!(
            bind("SELECT unnest(items), id FROM t").unwrap().unwrap(),
            r#"unnest(items) AS "UNNEST(t.items)", id"#
        );
        assert_eq!(
            bind("SELECT unnest(s.items) AS x, unnest(s.more) AS y, s.id, 1 AS n FROM t s")
                .unwrap()
                .unwrap(),
            "unnest(items) AS x, unnest(more) AS y, id, 1 AS n"
        );
        for sql in [
            "SELECT unnest(id) FROM t",
            "SELECT unnest(items), items FROM t",
            "SELECT unnest(items), weight FROM t",
            "SELECT unnest(items), * FROM t",
            "SELECT unnest(items), id + 1 FROM t",
            "SELECT unnest(items), array_length(more) FROM t",
            "SELECT unnest(items) AS __velorix_input FROM t",
            "SELECT unnest(other.items) FROM t",
            "SELECT unnest(items) FROM other",
            "SELECT unnest([id]) FROM t",
            "SELECT unnest(items) FROM t WHERE id = 1",
            "SELECT unnest(items) FROM t ORDER BY id",
            "SELECT unnest(items) FROM t JOIN t r ON t.id = r.id",
            "SELECT unnest(items) FROM (SELECT * FROM t) s",
            "SELECT * FROM unnest([1])",
        ] {
            assert!(bind(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn bound_unnest_names_resolved_columns_without_guessing_literal_names() {
        let catalog = unnest_catalog();
        let bind = |sql| bound_unnest_projection_sql(sql, &catalog).unwrap().unwrap();
        assert_eq!(
            bind("SELECT unnest(S.items), unnest(more), S.id FROM t AS S"),
            r#"unnest(items) AS "UNNEST(s.items)", unnest(more) AS "UNNEST(s.more)", id"#
        );
        assert_eq!(
            bind(r#"SELECT unnest(items), unnest(more) AS "Keep" FROM t AS "Src""#),
            r#"unnest(items) AS "UNNEST(Src.items)", unnest(more) AS "Keep""#
        );
        assert_eq!(
            bind("SELECT unnest(items), unnest([1]), 7, 'x' FROM t"),
            r#"unnest(items) AS "UNNEST(t.items)", unnest([1]), 7, 'x'"#
        );
        let sql = "SELECT unnest(items) FROM t";
        let query = parse_single_query(sql).unwrap();
        let input = catalog_input_relation_schema(&catalog).unwrap();
        let mut output = inferred_test_schema(
            r#"SELECT b AS "UNNEST(t.items)" FROM measurements"#,
            &[wildcard_catalog()],
        );
        let rebind =
            |output: &RelationSchema| unnest::bind_bound(&query, &catalog, &input, Some(output));
        assert_eq!(rebind(&output).unwrap(), bind(sql));
        output.columns[0].name = "unnest(items)".into();
        assert!(rebind(&output).is_err());
    }

    fn bound_unnest_test_plan(catalog: &VelorixRelationCatalogV1) -> GenericDagPlanV1 {
        use GenericDagNodeKindV1 as Kind;

        let sql = "SELECT unnest(items) AS item, id FROM t";
        let output = inferred_test_schema(
            "SELECT b AS item, a AS id FROM measurements",
            &[wildcard_catalog()],
        );
        let mut plan = source_free_df_dag("SELECT unnest([1]) AS item, 1 AS id", &output).unwrap();
        let relation = logical_relation_from_catalog(catalog);
        plan.view_sql = sql.into();
        plan.sql_hash = stable_bytes_hash(sql.as_bytes());
        plan.input_relations = vec![relation.clone()];
        let input = catalog_input_relation_schema(catalog).unwrap();
        plan.nodes[0] = GenericDagNodeV1 {
            node_id: "scan".into(),
            fields: input
                .columns
                .into_iter()
                .enumerate()
                .map(|(i, c)| GenericDagFieldV1 {
                    name: c.name,
                    data_type: c.data_type,
                    nullable: c.nullable,
                    ..field("scan", i as u32)
                })
                .collect(),
            kind: Kind::Scan {
                relation,
                source_column_ids: vec![
                    "col_a".into(),
                    "col_b".into(),
                    "col_c".into(),
                    "col_d".into(),
                ],
            },
        };
        plan.nodes[1].kind = Kind::DataFusionProject {
            input: "scan".into(),
            backend_id: "datafusion-56.0.0-stateless-physical-expr-v1".into(),
            projection_sql: bound_unnest_projection_sql(sql, catalog).unwrap().unwrap(),
        };
        plan
    }

    #[test]
    fn bound_unnest_revalidates_catalog_projection_and_cardinality_against_sql() {
        use GenericDagNodeKindV1 as Kind;

        let catalogs = [unnest_catalog()];
        let mut plan = bound_unnest_test_plan(&catalogs[0]);
        let validate = |p: &GenericDagPlanV1| {
            validate_generic_dag_binding(p, &p.view_sql, &catalogs, &p.output_schema)
        };
        validate(&plan).unwrap();
        let logical = build_native_dag_logical_plan(plan.clone(), catalogs.to_vec()).unwrap();
        validate_native_dag_runtime_binding(&logical, &catalogs, &plan.output_schema).unwrap();
        let mut scalar = plan.clone();
        let Kind::DataFusionProject { projection_sql, .. } = &mut scalar.nodes[1].kind else {
            panic!("expected DF projection")
        };
        *projection_sql = "array_length(items) AS item, id".into();
        assert!(validate(&scalar).is_err());
        for changed in [
            "SELECT unnest(more) AS item, id FROM t",
            "SELECT array_length(items) AS item, id FROM t",
            "SELECT unnest(items) AS item, id FROM t LIMIT 0",
        ] {
            let mut forged = plan.clone();
            forged.view_sql = changed.into();
            forged.sql_hash = stable_bytes_hash(changed.as_bytes());
            assert!(validate(&forged).is_err(), "{changed}");
        }
        for node in &mut plan.nodes[1..] {
            node.fields[0].nullable = false;
        }
        plan.output_schema.columns[0].nullable = false;
        assert!(validate(&plan).is_err());
    }

    fn struct_list_catalog(parent_nullable: bool) -> VelorixRelationCatalogV1 {
        use crate::relation::{
            ArrowStructFieldV1, VelorixLogicalTypeV1, VelorixStructFieldV1,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
        };

        let mut schema = unnest_catalog().relation_schema;
        let column = &mut schema.columns[3];
        column.name = "column5".into();
        column.nullable = parent_nullable;
        let children = [("c0", false), ("c1", true)];
        column.logical_type = VelorixLogicalTypeV1::Struct {
            fields: children
                .into_iter()
                .map(|(name, nullable)| VelorixStructFieldV1 {
                    name: name.into(),
                    logical_type: VelorixLogicalTypeV1::Int64,
                    nullable,
                })
                .collect(),
        };
        column.physical_arrow_type = ArrowPhysicalTypeV1::Struct {
            fields: children
                .into_iter()
                .map(|(name, nullable)| ArrowStructFieldV1 {
                    name: name.into(),
                    physical_arrow_type: ArrowPhysicalTypeV1::Int64,
                    nullable,
                })
                .collect(),
        };
        VelorixRelationCatalogV1::from_relation_schema(
            schema,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()
    }

    #[test]
    fn df56_unnest_table_keeps_column5_while_binding_the_list_roots() {
        use crate::relation::CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID;

        let mut schema = struct_list_catalog(true).relation_schema;
        schema.relation_name = "unnest_table".into();
        schema.columns[..3].rotate_left(1);
        let mut fourth = schema.columns[0].clone();
        fourth.column_id = "col_fourth".into();
        schema.columns.insert(3, fourth);
        for (index, column) in schema.columns.iter_mut().enumerate() {
            column.ordinal = index as u32;
            if index < 5 {
                column.name = format!("column{}", index + 1);
            }
        }
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            schema,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        for (root, sibling) in [("column1", ""), ("column2", ""), ("column1", ", column3")] {
            let sql = format!("select unnest({root}){sibling} from unnest_table;");
            assert_eq!(
                bound_unnest_projection_sql(&sql, &catalog)
                    .unwrap()
                    .unwrap(),
                format!(r#"unnest({root}) AS "UNNEST(unnest_table.{root})"{sibling}"#)
            );
        }
    }

    #[test]
    fn list_scan_attests_unused_struct_on_scan_and_edge_only() {
        use GenericDagNodeKindV1 as Kind;

        for nullable in [true, false] {
            let catalogs = [struct_list_catalog(nullable)];
            let plan = bound_unnest_test_plan(&catalogs[0]);
            let validate = |p: &GenericDagPlanV1| {
                validate_generic_dag_binding(p, &p.view_sql, &catalogs, &p.output_schema)
            };
            validate(&plan).unwrap();
            let mut logical =
                build_native_dag_logical_plan(plan.clone(), catalogs.to_vec()).unwrap();
            validate_native_dag_runtime_binding(&logical, &catalogs, &plan.output_schema).unwrap();
            let VelorixLogicalViewPlanNodeV1::GenericOperator { inputs, .. } =
                &mut logical.nodes[1]
            else {
                panic!("expected DF projection")
            };
            let sibling = &mut inputs[0].fields[3];
            assert_eq!(&*sibling, &plan.nodes[0].fields[3]);
            assert_eq!(sibling.nullable, nullable);
            let SqlDataType::Struct { fields } = &mut sibling.data_type else {
                panic!("missing Struct sibling")
            };
            assert!(!fields[0].nullable && fields[1].nullable);
            fields[0].nullable = true;
            logical.plan_hash = Some(logical_view_plan_hash(&logical).unwrap());
            assert!(
                validate_native_dag_runtime_binding(&logical, &catalogs, &plan.output_schema)
                    .is_err()
            );

            for mutation in 0..6 {
                let mut forged = plan.clone();
                let scan = &mut forged.nodes[0];
                match mutation {
                    0 => scan.fields[3].nullable = !nullable,
                    1 => scan.fields[3].physical_arrow_type = Some(ArrowPhysicalTypeV1::Int64),
                    2 => {
                        let Kind::Scan {
                            source_column_ids, ..
                        } = &mut scan.kind
                        else {
                            panic!("expected scan")
                        };
                        source_column_ids.pop();
                        scan.fields.pop();
                    }
                    _ => {
                        let SqlDataType::Struct { fields } = &mut scan.fields[3].data_type else {
                            panic!("missing Struct")
                        };
                        match mutation {
                            3 => fields.swap(0, 1),
                            4 => fields[0].nullable = true,
                            _ => fields[1].data_type = SqlDataType::Bool,
                        }
                    }
                }
                assert!(validate(&forged).is_err(), "mutation {mutation}");
            }
        }
    }

    #[test]
    fn list_scan_rebinds_scalar_projection_and_forbids_struct_observation() {
        let catalogs = [struct_list_catalog(true)];
        let catalog = &catalogs[0];
        let sql = "SELECT array_element(s.items, 1) AS item, s.id FROM t AS s";
        assert_eq!(bound_unnest_projection_sql(sql, catalog).unwrap(), None);
        let mut plan = bound_unnest_test_plan(catalog);
        plan.view_sql = sql.into();
        plan.sql_hash = stable_bytes_hash(sql.as_bytes());
        let GenericDagNodeKindV1::DataFusionProject { projection_sql, .. } =
            &mut plan.nodes[1].kind
        else {
            panic!("expected DF projection")
        };
        *projection_sql = "array_element(items, 1) AS item, id".into();
        let validate = |p: &GenericDagPlanV1| {
            validate_generic_dag_binding(p, &p.view_sql, &catalogs, &p.output_schema)
        };
        validate(&plan).unwrap();
        let mut forged = plan.clone();
        let GenericDagNodeKindV1::DataFusionProject { projection_sql, .. } =
            &mut forged.nodes[1].kind
        else {
            panic!("expected DF projection")
        };
        *projection_sql = "column5.c0 AS item, id".into();
        assert!(validate(&forged).is_err());
        let ty = plan.nodes[0].fields[3].data_type.clone();
        for node in &mut plan.nodes[1..] {
            node.fields[0].data_type = ty.clone();
        }
        plan.output_schema.columns[0].data_type = ty;
        assert!(validate(&plan).is_err());

        for sql in [
            "SELECT unnest(column5) FROM t",
            "SELECT unnest(items), column5 FROM t",
            "SELECT unnest(items), t.column5.c0 FROM t",
            "SELECT column5 FROM t",
            "SELECT column5.c0 FROM t",
            "SELECT array_length(column5) FROM t",
            "SELECT array_has(items, s.column5) FROM t s",
            "SELECT array_element(items, column5['c1']) FROM t",
            "SELECT array_length(items), struct(1, 2) FROM t",
            "SELECT * FROM t",
            "SELECT array_length(items) FROM t WHERE column5 IS NULL",
        ] {
            assert!(bound_unnest_projection_sql(sql, catalog).is_err(), "{sql}");
        }
    }

    #[test]
    fn struct_scan_requires_list_and_bounded_canonical_scalar_children() {
        use crate::relation::{
            VelorixLogicalTypeV1 as Logical, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
        };
        for mutation in 0..6 {
            let mut schema = struct_list_catalog(true).relation_schema;
            let column = &mut schema.columns[3];
            let (
                Logical::Struct { fields: logical },
                ArrowPhysicalTypeV1::Struct { fields: physical },
            ) = (&mut column.logical_type, &mut column.physical_arrow_type)
            else {
                panic!("missing Struct")
            };
            match mutation {
                0 => {
                    logical[0].logical_type = Logical::Array {
                        element_type: Box::new(Logical::Int64),
                    };
                    physical[0].physical_arrow_type = ArrowPhysicalTypeV1::List {
                        element_type: Box::new(ArrowPhysicalTypeV1::Int64),
                    };
                }
                1 => {
                    logical[0].logical_type = Logical::Utf8;
                    physical[0].physical_arrow_type = ArrowPhysicalTypeV1::Utf8View;
                }
                2 => {
                    logical[0].name =
                        "x".repeat(crate::view_contract::MAX_SQL_STRUCT_FIELD_NAME_BYTES + 1);
                    physical[0].name = logical[0].name.clone();
                }
                3 => schema.primary_key_column_ids.push("col_d".into()),
                4 => schema.event_time_column_id = Some("col_d".into()),
                _ => {
                    for c in &mut schema.columns[1..3] {
                        c.logical_type = Logical::Int64;
                        c.physical_arrow_type = ArrowPhysicalTypeV1::Int64;
                    }
                }
            }
            let catalog = VelorixRelationCatalogV1::from_relation_schema(
                schema,
                CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
            )
            .unwrap();
            assert!(
                bound_unnest_projection_sql("SELECT unnest([1]) AS x FROM t", &catalog).is_err(),
                "mutation {mutation}"
            );
        }
    }

    #[test]
    fn runtime_dictionary_scan_binds_visible_ids_and_decoded_fields() {
        use crate::relation::{
            DictionaryKeyTypeV1, VelorixLogicalTypeV1, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
        };
        let mut source = wildcard_catalog().relation_schema;
        source.columns[1].logical_type = VelorixLogicalTypeV1::Utf8;
        source.columns[1].physical_arrow_type = ArrowPhysicalTypeV1::DictionaryUtf8 {
            key_type: DictionaryKeyTypeV1::Int16,
            ordered: false,
        };
        let catalogs = [VelorixRelationCatalogV1::from_relation_schema(
            source,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()];
        let sql = "SELECT b AS label FROM measurements";
        let output = inferred_test_schema(sql, &catalogs);
        let plan = plan_generic_dag(sql, &catalogs, &output).unwrap();
        let validate = |p: &GenericDagPlanV1| {
            validate_runtime_generic_dag_structure(p, sql, &catalogs, &output)
        };
        validate(&plan).unwrap();
        for mutation in 0..5 {
            let mut forged = plan.clone();
            let scan = &mut forged.nodes[0];
            let GenericDagNodeKindV1::Scan {
                source_column_ids, ..
            } = &mut scan.kind
            else {
                panic!("expected scan")
            };
            match mutation {
                0 => source_column_ids.swap(0, 1),
                1 => scan.fields[1].nullable = false,
                2 => scan.fields[1].name = "renamed".into(),
                3 => scan.fields[1].physical_arrow_type = Some(ArrowPhysicalTypeV1::Utf8View),
                _ => {
                    scan.fields.pop();
                    source_column_ids.pop();
                }
            }
            assert!(validate(&forged).is_err());
        }
        assert!(validate_dictionary_expression("upper(b) AS label").is_ok());
        assert!(validate_dictionary_expression("b = 'arrow_typeof'").is_ok());
        assert!(validate_dictionary_expression("arrow_typeof(upper(b)) AS label").is_err());
        assert!(validate_dictionary_expression(r#""ARROW_TYPEOF"(b) = 'Utf8'"#).is_err());
    }

    #[test]
    fn concat_declares_nullable_output_without_changing_inputs_or_string_concat() {
        use crate::relation::{VelorixLogicalTypeV1, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID};

        for nullable_b in [false, true] {
            let mut source = wildcard_catalog().relation_schema;
            for column in &mut source.columns[..2] {
                column.logical_type = VelorixLogicalTypeV1::Utf8;
                column.physical_arrow_type = ArrowPhysicalTypeV1::Utf8;
            }
            source.columns[1].nullable = nullable_b;
            let catalogs = [VelorixRelationCatalogV1::from_relation_schema(
                source,
                CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
            )
            .unwrap()];
            let sql =
                "SELECT concat(a, b) AS joined, a, b, a || b AS strict_pair FROM measurements";
            let mut schema = inferred_test_schema(sql, &catalogs);
            assert_eq!(schema.columns[0].data_type, SqlDataType::Utf8);
            assert_eq!(
                schema
                    .columns
                    .iter()
                    .map(|c| c.nullable)
                    .collect::<Vec<_>>(),
                [true, false, nullable_b, nullable_b]
            );
            let plan = plan_generic_dag(sql, &catalogs, &schema).unwrap();
            validate_generic_dag_binding(&plan, sql, &catalogs, &schema).unwrap();

            // An output declared NOT NULL must not satisfy the SQL binding.
            schema.columns[0].nullable = false;
            schema.schema_fingerprint =
                stable_bytes_hash(&serde_json::to_vec(&schema.columns).unwrap());
            assert!(plan_generic_dag(sql, &catalogs, &schema).is_err());
        }
    }

    #[test]
    fn date_extrema_bind_nullable_date_fields_and_preserve_aliases() {
        use crate::relation::{VelorixLogicalTypeV1, CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID};

        let mut source = wildcard_catalog().relation_schema;
        source.relation_name = "observations".into();
        source.columns[0].name = "day_seen".into();
        source.columns[0].logical_type = VelorixLogicalTypeV1::Date;
        source.columns[0].physical_arrow_type = ArrowPhysicalTypeV1::Date32;
        let catalogs = [VelorixRelationCatalogV1::from_relation_schema(
            source,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()];
        let sql = r#"SELECT MIN(day_seen), MAX(day_seen) AS "LastDay" FROM observations"#;
        let mut schema = inferred_test_schema(sql, &catalogs);
        assert_eq!(schema.columns[0].name, "min(observations.day_seen)");
        assert_eq!(schema.columns[1].name, "LastDay");
        assert!(schema
            .columns
            .iter()
            .all(|col| col.data_type == SqlDataType::Date && col.nullable));
        let logical = lower_supported_sql_to_logical_plan(sql, &catalogs, &schema).unwrap();
        assert!(matches!(
            logical.execution,
            VelorixLogicalViewExecutionV1::NativeDag { .. }
        ));
        schema.columns[0].data_type = SqlDataType::Int32;
        assert!(plan_generic_dag(sql, &catalogs, &schema).is_err());
        for sql in [
            "SELECT SUM(day_seen) FROM observations",
            "SELECT AVG(day_seen) FROM observations",
            "SELECT MIN(day_seen, b) FROM observations",
        ] {
            assert!(
                infer_generic_dag_output_columns(sql, &catalogs).is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn empty_count_is_a_global_row_count_with_its_own_output() {
        let catalogs = [wildcard_catalog()];
        for (projection, expected) in [
            ("count()", &[("count()", None)][..]),
            (
                "count(1), count()",
                &[("count(Int64(1))", Some(1_i64)), ("count()", None)][..],
            ),
            (
                "count(), count(*)",
                &[("count()", None), ("count(*)", None)][..],
            ),
            (
                "COUNT(*), COUNT(), COUNT(1)",
                &[
                    ("count(*)", None),
                    ("count()", None),
                    ("count(Int64(1))", Some(1)),
                ][..],
            ),
            (
                "Count(4294967297), CoUnT()",
                &[
                    ("count(Int64(4294967297))", Some(4294967297)),
                    ("count()", None),
                ][..],
            ),
            (
                r#"COUNT() AS n, count() AS "N""#,
                &[("n", None), ("N", None)][..],
            ),
            (
                r#"COUNT(), COUNT(1) AS "COUNT()""#,
                &[("count()", None), ("COUNT()", Some(1))][..],
            ),
            (
                r#"COUNT() AS "count(1)", COUNT(1)"#,
                &[("count(1)", None), ("count(Int64(1))", Some(1))][..],
            ),
        ] {
            let sql = format!("SELECT {projection} FROM measurements");
            let schema = inferred_test_schema(&sql, &catalogs);
            assert_eq!(schema.columns.len(), expected.len());
            let logical = lower_supported_sql_to_logical_plan(&sql, &catalogs, &schema).unwrap();
            validate_native_dag_runtime_binding(&logical, &catalogs, &schema).unwrap();
            assert_eq!(logical.view_sql, sql);
            let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
                panic!("expected native DAG for {sql}");
            };
            let GenericDagNodeKindV1::Aggregate {
                group_keys,
                aggregates,
                output,
                ..
            } = &plan.nodes[1].kind
            else {
                panic!("expected aggregate over registered scan for {sql}");
            };
            assert!(group_keys.is_empty());
            assert_eq!(aggregates.len(), expected.len());
            assert_eq!(output.len(), expected.len());
            for (index, &(name, literal)) in expected.iter().enumerate() {
                let column = &schema.columns[index];
                assert_eq!(column.name, name, "{sql}");
                assert_eq!(column.data_type, SqlDataType::Int64);
                assert!(!column.nullable);
                assert_eq!(
                    output[index],
                    GenericDagAggregateOutputV1::Aggregate { index }
                );
                let GenericDagAggregateV1::Count {
                    input,
                    distinct: false,
                } = &aggregates[index]
                else {
                    panic!("expected plain count for {sql}");
                };
                assert_eq!(
                    input.as_ref().map(|expr| &expr.program.root.kind),
                    literal
                        .map(|n| TypedExprKindV1::Literal {
                            value: ScalarLiteralV1::Int64(n),
                        })
                        .as_ref(),
                    "{sql}"
                );
            }
        }
    }

    #[test]
    fn global_count_rejects_duplicate_names_before_schema_matching() {
        let catalogs = [wildcard_catalog()];
        let output = inferred_test_schema("SELECT count(), count(*) FROM measurements", &catalogs);
        for projection in [
            "count(), count()",
            "COUNT(), count()",
            "count(), CoUnT()",
            "count(*), COUNT(*)",
            "COUNT(1), count(1)",
            "COUNT() AS n, COUNT(*) AS N",
            r#"count(), COUNT(1) AS "count()""#,
            r#"COUNT() AS "count(Int64(1))", COUNT(1)"#,
            r#"COUNT(*), COUNT() AS "count(*)""#,
        ] {
            let sql = format!("SELECT {projection} FROM measurements");
            for error in [
                infer_generic_dag_output_columns(&sql, &catalogs).unwrap_err(),
                lower_supported_sql_to_logical_plan(&sql, &catalogs, &output).unwrap_err(),
            ] {
                assert!(
                    error
                        .to_string()
                        .contains("duplicate aggregate output name"),
                    "{sql}: {error}"
                );
            }
        }
    }

    #[test]
    fn empty_count_requires_a_plain_global_aggregate_on_a_registered_table() {
        let catalogs = [wildcard_catalog()];
        for sql in ["SELECT COUNT()", "SELECT COUNT() FROM (VALUES (1)) AS t(a)"] {
            assert!(infer_generic_dag_output_columns(sql, &[]).is_err(), "{sql}");
        }
        for sql in [
            "SELECT COUNT() FROM missing",
            "SELECT COUNT() FROM (SELECT a FROM measurements) AS t",
            "SELECT a, COUNT() FROM measurements GROUP BY a",
            "SELECT COUNT() FILTER (WHERE a > 1) FROM measurements",
            "SELECT COUNT() OVER () FROM measurements",
            "SELECT COUNT() WITHIN GROUP (ORDER BY a) FROM measurements",
            "SELECT COUNT(DISTINCT) FROM measurements",
            "SELECT COUNT(ALL) FROM measurements",
            "SELECT DISTINCT COUNT() FROM measurements",
            r#"SELECT "COUNT"() FROM measurements"#,
            "SELECT ns.count() FROM measurements",
            "SELECT COUNT() * COUNT() FROM (SELECT a FROM measurements) AS t",
            "SELECT a, COUNT() * COUNT() FROM measurements GROUP BY a",
            "SELECT SUM() FROM measurements",
        ] {
            assert!(
                infer_generic_dag_output_columns(sql, &catalogs).is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn post_aggregate_count_products_bind_slots_and_df56_names() {
        let catalogs = [wildcard_catalog()];
        for (projection, label, slots) in [
            (
                "count(1), count(2), count(1) * count(2)",
                "count(Int64(1)) * count(Int64(2))",
                2,
            ),
            (
                "count(1), count(*), count(1) * count(*)",
                "count(Int64(1)) * count(*)",
                2,
            ),
            ("count(*), count(*) * count(*)", "count(*) * count(*)", 1),
            (
                "count(1), count(1) * count(1)",
                "count(Int64(1)) * count(Int64(1))",
                1,
            ),
            (
                "count(2), count(2) * count(2)",
                "count(Int64(2)) * count(Int64(2))",
                1,
            ),
            ("COUNT(), COUNT() * COUNT()", "count() * count()", 1),
            ("COUNT(b) * COUNT(*) AS pairs", "pairs", 2),
        ] {
            let sql = format!("SELECT {projection} FROM measurements");
            let schema = inferred_test_schema(&sql, &catalogs);
            assert_eq!(schema.columns.last().unwrap().name, label);
            assert!(schema
                .columns
                .iter()
                .all(|col| col.data_type == SqlDataType::Int64 && !col.nullable));
            let logical = lower_supported_sql_to_logical_plan(&sql, &catalogs, &schema).unwrap();
            validate_native_dag_runtime_binding(&logical, &catalogs, &schema).unwrap();
            let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
                panic!("expected native DAG for {sql}");
            };
            let GenericDagNodeKindV1::Aggregate { aggregates, .. } = &plan.nodes[1].kind else {
                panic!("expected aggregate for {sql}");
            };
            assert_eq!(aggregates.len(), slots, "{sql}");
            let GenericDagNodeKindV1::Project { input, expressions } = &plan.nodes[2].kind else {
                panic!("expected project for {sql}");
            };
            assert_eq!(input, &plan.nodes[1].node_id);
            let product = expressions.last().unwrap();
            assert_eq!(product.bindings.len(), slots);
            assert!(product.bindings.iter().all(|b| &b.field.node_id == input));
            assert!(matches!(
                &product.program.root.kind,
                TypedExprKindV1::Call {
                    function: BuiltinScalarFunctionV1::MultiplyInt64,
                    ..
                }
            ));
        }
    }

    #[test]
    fn post_aggregate_count_column_uses_df56_visible_qualifier() {
        let catalogs = [wildcard_catalog()];
        for (source, name) in [
            ("measurements", "count(measurements.b)"),
            ("measurements AS m", "count(m.b)"),
        ] {
            let sql = format!("SELECT COUNT(b), COUNT(b) * COUNT(*) FROM {source}");
            let schema = inferred_test_schema(&sql, &catalogs);
            assert_eq!(schema.columns[0].name, name);
            assert_eq!(schema.columns[1].name, format!("{name} * count(*)"));
            let plan = plan_generic_dag(&sql, &catalogs, &schema).unwrap();
            validate_generic_dag_binding(&plan, &sql, &catalogs, &schema).unwrap();
        }
    }

    #[test]
    fn post_aggregate_group_keys_and_arguments_ignore_sibling_aliases() {
        let catalogs = [wildcard_catalog()];
        let sql = r#"SELECT m.a AS "Key", COUNT(*) AS b, a + SUM(b) AS total,
                     1 + AVG(m.b) AS average, COUNT(b) * COUNT(*) AS product
                     FROM measurements m WHERE m.a > 0 GROUP BY m.a"#;
        let schema = inferred_test_schema(sql, &catalogs);
        assert_eq!(schema.columns[0].name, "Key");
        assert_eq!(schema.columns[2].data_type, SqlDataType::Int64);
        assert!(schema.columns[2].nullable);
        assert_eq!(schema.columns[3].data_type, SqlDataType::Float64);
        assert!(schema.columns[3].nullable);
        assert!(!schema.columns[4].nullable);
        let plan = plan_generic_dag(sql, &catalogs, &schema).unwrap();
        let GenericDagNodeKindV1::Aggregate {
            group_keys,
            aggregates,
            ..
        } = &plan.nodes[2].kind
        else {
            panic!("expected aggregate over filter");
        };
        assert_eq!(group_keys.len(), 1);
        let GenericDagAggregateV1::Count {
            input: Some(arg), ..
        } = &aggregates[3]
        else {
            panic!("count(b) must bind the nullable source field");
        };
        assert_eq!(arg.bindings[0].field, plan.nodes[1].fields[1].id);
        assert!(arg.program.root.nullable);
        validate_generic_dag_binding(&plan, sql, &catalogs, &schema).unwrap();
    }

    #[test]
    fn median_preserves_untyped_null_in_the_result_and_type_projection() {
        let sql = "select median(NULL), arrow_typeof(median(NULL));";
        let schema = inferred_test_schema(sql, &[]);
        assert_eq!(schema.columns[0].data_type, SqlDataType::Null);
        assert!(schema.columns[0].nullable);
        assert_eq!(schema.columns[1].data_type, SqlDataType::Utf8);
        assert!(schema.columns[1].nullable);
        let plan = plan_generic_dag(sql, &[], &schema).unwrap();
        validate_generic_dag_binding(&plan, sql, &[], &schema).unwrap();
        let GenericDagNodeKindV1::Project { expressions, .. } = &plan.nodes[2].kind else {
            panic!("missing type projection");
        };
        assert_eq!(
            expressions[0].program.root.result_type,
            RuntimeScalarTypeV1::Null
        );
        assert!(matches!(
            &expressions[1].program.root.kind,
            TypedExprKindV1::Literal { value: ScalarLiteralV1::Utf8 { value } }
                if value == "Null"
        ));

        let sql = "SELECT median((NULL)) AS n, median(CAST(NULL AS DOUBLE)) AS d
                   FROM (VALUES (1)) t(x) WHERE false";
        let schema = inferred_test_schema(sql, &[]);
        assert_eq!(schema.columns[0].data_type, SqlDataType::Null);
        assert_eq!(schema.columns[1].data_type, SqlDataType::Float64);
    }

    #[test]
    fn post_aggregate_typeof_folds_bound_width_and_attests_distinct() {
        let sql = "SELECT bit_and(c), arrow_typeof(bit_and(c)), bit_xor(DISTINCT c) AS x,
                   arrow_typeof(bit_xor(DISTINCT c)) AS xt, arrow_typeof(count(c)) AS ct,
                   arrow_typeof(median(f)) AS mt, arrow_typeof(percentile_cont(f, 0.5)) AS pt
                   FROM (VALUES (arrow_cast(7, 'UInt32'), arrow_cast(1.5, 'Float32'))) t(c, f)";
        let schema = inferred_test_schema(sql, &[]);
        assert_eq!(schema.columns[0].name, "bit_and(t.c)");
        assert_eq!(schema.columns[0].data_type, SqlDataType::UInt32);
        assert!(schema.columns[0].nullable);
        let mut plan = plan_generic_dag(sql, &[], &schema).unwrap();
        validate_generic_dag_binding(&plan, sql, &[], &schema).unwrap();
        let GenericDagNodeKindV1::Project { expressions, .. } = &plan.nodes[2].kind else {
            panic!("missing type projection");
        };
        for (index, expected) in [
            (1, "UInt32"),
            (3, "UInt32"),
            (4, "Int64"),
            (5, "Float32"),
            (6, "Float32"),
        ] {
            assert_eq!(schema.columns[index].data_type, SqlDataType::Utf8);
            assert!(schema.columns[index].nullable);
            let expr = &expressions[index];
            assert!(expr.bindings.is_empty());
            assert!(!expr.program.root.nullable);
            assert!(matches!(&expr.program.root.kind, TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Utf8 { value }
            } if value == expected));
        }
        let GenericDagNodeKindV1::Aggregate { aggregates, .. } = &mut plan.nodes[1].kind else {
            panic!("missing aggregate");
        };
        let GenericDagAggregateV1::BitXor { distinct, .. } = &mut aggregates[1] else {
            panic!("missing XOR");
        };
        assert!(*distinct);
        *distinct = false;
        assert!(validate_generic_dag_binding(&plan, sql, &[], &schema).is_err());
    }

    #[test]
    fn post_aggregate_typeof_keeps_nullable_field_for_folded_bit_xor() {
        let catalogs = [wildcard_catalog()];
        let sql = "SELECT bit_xor(b) AS xor_bits, arrow_typeof(bit_xor(b)) AS xor_type,
                          count(*) AS rows_seen FROM measurements";
        let schema = inferred_test_schema(sql, &catalogs);
        assert_eq!(schema.columns[1].name, "xor_type");
        assert_eq!(schema.columns[1].data_type, SqlDataType::Utf8);
        assert!(schema.columns[1].nullable);
        assert!(!schema.columns[2].nullable);
        let mut plan = plan_generic_dag(sql, &catalogs, &schema).unwrap();
        validate_generic_dag_binding(&plan, sql, &catalogs, &schema).unwrap();
        assert!(plan.nodes[2].fields[1].nullable);
        plan.nodes[2].fields[1].nullable = false;
        assert!(validate_generic_dag_binding(&plan, sql, &catalogs, &schema).is_err());
    }

    #[test]
    fn post_aggregate_type_only_keeps_global_aggregate_and_rejects_forged_literal() {
        let catalogs = [wildcard_catalog()];
        let sql = "SELECT arrow_typeof(AVG(b)) AS result_type FROM measurements";
        let schema = inferred_test_schema(sql, &catalogs);
        let mut plan = plan_generic_dag(sql, &catalogs, &schema).unwrap();
        validate_generic_dag_binding(&plan, sql, &catalogs, &schema).unwrap();
        let GenericDagNodeKindV1::Aggregate {
            aggregates,
            group_keys,
            ..
        } = &plan.nodes[1].kind
        else {
            panic!("type inspection still requires aggregate cardinality");
        };
        assert!(group_keys.is_empty());
        assert!(matches!(
            aggregates.as_slice(),
            [GenericDagAggregateV1::Avg { .. }]
        ));
        let GenericDagNodeKindV1::Project { expressions, .. } = &mut plan.nodes[2].kind else {
            panic!("missing type-only projection");
        };
        let TypedExprKindV1::Literal {
            value: ScalarLiteralV1::Utf8 { value },
        } = &mut expressions[0].program.root.kind
        else {
            panic!("expected folded Arrow type");
        };
        assert_eq!(value.as_str(), "Float64");
        *value = "Int64".into();
        assert!(validate_generic_dag_binding(&plan, sql, &catalogs, &schema).is_err());
    }

    #[test]
    fn post_aggregate_repeated_slots_share_one_projection_budget() {
        let projections = (0..crate::view_contract::MAX_RELATION_COLUMNS)
            .map(|i| format!("(COUNT(1) + COUNT(1)) * COUNT(1) AS n{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT {projections} FROM measurements");
        let error = infer_generic_dag_output_columns(&sql, &[wildcard_catalog()]).unwrap_err();
        assert!(error.to_string().contains("budget"), "{error}");
    }

    #[test]
    fn post_aggregate_rejects_capture_nesting_and_modifiers() {
        let catalogs = [wildcard_catalog()];
        for projection in [
            "COUNT(*) AS n, n * COUNT(*)",
            "COUNT(*) + __velorix_aggregate_0",
            "COUNT(*) + m.b",
            "COUNT(*) + SUM(measurements.a)",
            "COUNT(missing) * COUNT(*)",
            "COUNT(*) * COUNT(*) AS n, COUNT(b) AS N",
            r#"COUNT(1) * COUNT(*), COUNT(b) AS "count(Int64(1)) * count(*)""#,
            "SUM(COUNT(b)) + 1",
            "ABS(COUNT(*))",
            "COUNT(*) FILTER (WHERE a > 1) * COUNT(*)",
            "COUNT(*) OVER () + 1",
            "COUNT(DISTINCT b) + 1",
            "arrow_typeof(COUNT(*) + 1)",
            "arrow_typeof(SUM(missing))",
            "arrow_typeof(BIT_AND(b) FILTER (WHERE a > 1))",
            "arrow_typeof(DISTINCT COUNT(*))",
            "arrow_typeof(COUNT(*)) OVER ()",
            "arrow_typeof(COUNT(*), SUM(b))",
        ] {
            let sql = format!("SELECT {projection} FROM measurements AS m");
            assert!(
                infer_generic_dag_output_columns(&sql, &catalogs).is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn aggregate_alias_collision_cannot_bypass_specialized_rejection() {
        let catalogs = [wildcard_catalog()];
        let valid = "SELECT a, SUM(b) AS total FROM measurements GROUP BY a";
        let mut output = inferred_test_schema(valid, &catalogs);
        assert_eq!(output.columns[0].name, "a");
        assert_eq!(output.columns[1].name, "total");
        let logical = lower_native_dag_to_logical_plan(valid, &catalogs, &output).unwrap();
        validate_native_dag_runtime_binding(&logical, &catalogs, &output).unwrap();

        // Supply even the colliding schema that inference previously returned.
        // A schema mismatch alone must not be what prevents fallback.
        let sql = "SELECT a, SUM(b) AS a FROM measurements GROUP BY a";
        output.columns[1].name = "a".into();
        output.schema_fingerprint =
            stable_bytes_hash(&serde_json::to_vec(&output.columns).unwrap());
        for error in [
            infer_generic_dag_output_columns(sql, &catalogs).unwrap_err(),
            lower_native_dag_to_logical_plan(sql, &catalogs, &output).unwrap_err(),
            lower_supported_sql_to_logical_plan(sql, &catalogs, &output).unwrap_err(),
        ] {
            assert!(
                error
                    .to_string()
                    .contains("duplicate aggregate output name a for source measurements"),
                "{error}"
            );
        }
    }

    #[test]
    fn aggregate_output_names_follow_identifier_binding() {
        let catalogs = [wildcard_catalog()];
        for sql in [
            "SELECT m.a, SUM(b) AS A FROM measurements m GROUP BY m.a",
            "SELECT SUM(b) AS x, COUNT(*) AS X FROM measurements",
            "SELECT a AS x, a AS x FROM measurements GROUP BY a",
            r#"SELECT a, SUM(b) AS "a" FROM measurements GROUP BY a"#,
            "SELECT x FROM (SELECT a AS x, SUM(b) AS x FROM measurements GROUP BY a) t",
        ] {
            let error = infer_generic_dag_output_columns(sql, &catalogs).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("duplicate aggregate output name"),
                "{sql}: {error}"
            );
        }
        let sql = r#"SELECT a, SUM(b) AS "A" FROM measurements GROUP BY a"#;
        let columns = infer_generic_dag_output_columns(sql, &catalogs).unwrap();
        assert_eq!(columns[0].name, "a");
        assert_eq!(columns[1].name, "A");
    }

    #[test]
    fn runtime_planned_aggregate_checks_output_slots_before_construction() {
        use GenericDagAggregateOutputV1::{Aggregate, Group};

        let catalogs = vec![wildcard_catalog()];
        // The second group key is intentionally not projected.
        let sql = "SELECT a, COUNT(b) AS n, COUNT(*) AS total FROM measurements GROUP BY a, c";
        let schema = inferred_test_schema(sql, &catalogs);
        let plan = plan_generic_dag(sql, &catalogs, &schema).unwrap();
        build_native_dag_logical_plan(plan.clone(), catalogs.clone()).unwrap();
        let group = Group { index: 0 };
        let first = Aggregate { index: 0 };
        let second = Aggregate { index: 1 };
        for (mapping, reason) in [
            (vec![], "output width mismatch"),
            (vec![first.clone(), second.clone()], "output width mismatch"),
            (
                vec![Group { index: 2 }, first.clone(), second],
                "group output index out of bounds",
            ),
            (
                vec![
                    group.clone(),
                    first.clone(),
                    Aggregate { index: usize::MAX },
                ],
                "aggregate output index out of bounds",
            ),
            (
                vec![group, first.clone(), first],
                "missing aggregate output slot",
            ),
        ] {
            let mut invalid = plan.clone();
            let GenericDagNodeKindV1::Aggregate { output, .. } = &mut invalid.nodes[1].kind else {
                panic!("expected aggregate over scan");
            };
            *output = mapping;
            let error = build_native_dag_logical_plan(invalid, catalogs.clone()).unwrap_err();
            assert!(error.to_string().contains(reason), "{error}");
        }
    }

    #[test]
    fn runtime_planned_aggregate_checks_internal_and_published_names() {
        let catalogs = vec![wildcard_catalog()];
        let sql = "SELECT a, SUM(b) AS total FROM measurements GROUP BY a";
        let output = inferred_test_schema(sql, &catalogs);
        let plan = plan_generic_dag(sql, &catalogs, &output).unwrap();
        let mut published = plan.clone();
        published.output_schema.columns[1].name = "a".into();
        let mut internal = plan;
        let aggregate = internal
            .nodes
            .iter_mut()
            .find(|node| matches!(node.kind, GenericDagNodeKindV1::Aggregate { .. }))
            .unwrap();
        aggregate.fields[1].name = "a".into();
        for invalid in [published, internal] {
            let error = build_native_dag_logical_plan(invalid, catalogs.clone()).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("duplicate aggregate output name a"),
                "{error}"
            );
        }
    }

    #[test]
    fn projection_names_are_unique_after_expansion_and_binding() {
        let catalogs = [wildcard_catalog()];
        for sql in [
            "SELECT *, a FROM measurements",
            "SELECT a, * FROM measurements",
            "SELECT *, * FROM measurements",
            "SELECT t.*, t.a FROM measurements t",
            "SELECT a, t.A FROM measurements t",
            "SELECT a AS x, b AS X FROM measurements",
            "SELECT a, b + 1 AS A FROM measurements",
            r#"SELECT *, b AS "a" FROM measurements"#,
            r#"SELECT "T".*, "T"."a" FROM measurements AS "T""#,
        ] {
            let error = infer_generic_dag_output_columns(sql, &catalogs).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("projection output names must be unique"),
                "{sql}: {error}"
            );
        }
        for (sql, alias) in [
            ("SELECT *, a AS aka FROM measurements", "aka"),
            ("SELECT T.*, t.a AS aka FROM measurements t", "aka"),
            (
                r#"SELECT "T".*, "T".a AS "A" FROM measurements AS "T""#,
                "A",
            ),
        ] {
            let output = inferred_test_schema(sql, &catalogs);
            let logical = lower_native_dag_to_logical_plan(sql, &catalogs, &output).unwrap();
            validate_native_dag_runtime_binding(&logical, &catalogs, &output).unwrap();
            assert_eq!(output.columns.len(), 5);
            assert_eq!(output.columns[0].name, "a");
            assert_eq!(output.columns[4].name, alias);
        }
        for sql in [
            "SELECT measurements.* FROM measurements t",
            r#"SELECT t.* FROM measurements AS "T""#,
            "SELECT t.* FROM (SELECT a FROM measurements)",
        ] {
            let error = infer_generic_dag_output_columns(sql, &catalogs).unwrap_err();
            assert!(
                error.to_string().contains("wildcard qualifier"),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn duplicate_projection_cannot_use_dag_or_stateless_fallback() {
        let catalogs = [wildcard_catalog()];
        let input = catalog_input_relation_schema(&catalogs[0]).unwrap();
        for projection in ["*, a", "a, a"] {
            let sql = format!("SELECT {projection} FROM measurements");
            let valid = format!("SELECT {projection} AS aka FROM measurements");
            let mut output = inferred_test_schema(&valid, &catalogs);
            output.columns.last_mut().unwrap().name = "a".into();
            output.schema_fingerprint =
                stable_bytes_hash(&serde_json::to_vec(&output.columns).unwrap());
            for error in [
                lower_native_dag_to_logical_plan(&sql, &catalogs, &output).unwrap_err(),
                lower_supported_sql_to_logical_plan(&sql, &catalogs, &output).unwrap_err(),
            ] {
                assert!(
                    error
                        .to_string()
                        .contains("projection output names must be unique"),
                    "{sql}: {error}"
                );
            }
            let error = build_datafusion_scalar_logical_plan(
                &sql,
                &input,
                &output,
                "test-backend".into(),
                projection.into(),
                None,
                None,
            )
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("duplicate projection output name a"),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn runtime_projection_cannot_hide_collisions_behind_internal_names() {
        let catalogs = vec![wildcard_catalog()];
        let sql = "SELECT *, a AS aka FROM measurements";
        let output = inferred_test_schema(sql, &catalogs);
        let plan = plan_generic_dag(sql, &catalogs, &output).unwrap();
        let mut published = plan.clone();
        published.output_schema.columns[4].name = "a".into();
        let mut internal = plan;
        let project = internal
            .nodes
            .iter_mut()
            .find(|node| matches!(node.kind, GenericDagNodeKindV1::Project { .. }))
            .unwrap();
        project.fields[4].name = "a".into();
        for invalid in [published, internal] {
            let error = build_native_dag_logical_plan(invalid, catalogs.clone()).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("duplicate projection output name a"),
                "{error}"
            );
        }
    }

    #[test]
    fn wildcard_except_preserves_native_scan_ordinals_and_explicit_aliases() {
        let catalogs = [wildcard_catalog()];
        let sql = "SELECT a AS a1, b AS b1, * EXCEPT(a) FROM measurements";
        let columns = infer_generic_dag_output_columns(sql, &catalogs).unwrap();
        assert_eq!(
            columns
                .iter()
                .map(|c| (c.name.as_str(), c.nullable))
                .collect::<Vec<_>>(),
            [
                ("a1", false),
                ("b1", true),
                ("b", true),
                ("c", false),
                ("d", false)
            ]
        );
        let output = RelationSchema {
            relation_id: "output_id".into(),
            relation_name: "projected".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(&serde_json::to_vec(&columns).unwrap()),
            columns,
            primary_key: vec![],
        };
        let logical = lower_native_dag_to_logical_plan(sql, &catalogs, &output).unwrap();
        validate_native_dag_runtime_binding(&logical, &catalogs, &output).unwrap();
        let VelorixLogicalViewExecutionV1::NativeDag { plan, .. } = &logical.execution else {
            panic!("expected native DAG");
        };
        let [scan, project, sink] = plan.nodes.as_slice() else {
            panic!("expected scan -> project -> output");
        };
        assert!(matches!(scan.kind, GenericDagNodeKindV1::Scan { .. }));
        assert!(matches!(sink.kind, GenericDagNodeKindV1::Output { .. }));
        let GenericDagNodeKindV1::Project { expressions, .. } = &project.kind else {
            panic!("expected typed projection");
        };
        assert_eq!(expressions.len(), 5);
        for (expr, ordinal) in expressions.iter().zip([0, 1, 1, 2, 3]) {
            assert_eq!(expr.bindings.len(), 1);
            assert_eq!(expr.bindings[0].field, scan.fields[ordinal].id);
        }
    }

    #[test]
    fn wildcard_except_resolves_multiple_names_in_input_order() {
        let sql = r#"SELECT * EXCEPT(C, "a"), t.a AS a FROM measurements t WHERE t.a > 0"#;
        let columns = infer_generic_dag_output_columns(sql, &[wildcard_catalog()]).unwrap();
        assert_eq!(
            columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            ["b", "d", "a"]
        );
    }

    #[test]
    fn wildcard_except_rejects_unknown_ambiguous_and_colliding_names() {
        let catalogs = [wildcard_catalog()];
        for (sql, reason) in [
            (
                "SELECT * EXCEPT(a, missing) FROM measurements",
                "not in the visible source",
            ),
            (
                "SELECT * EXCEPT(weight) FROM measurements",
                "not in the visible source",
            ),
            (
                "SELECT a AS alias_only, * EXCEPT(alias_only) FROM measurements",
                "not in the visible source",
            ),
            (
                r#"SELECT * EXCEPT("A") FROM measurements"#,
                "not in the visible source",
            ),
            ("SELECT * EXCEPT(a, A) FROM measurements", "duplicate"),
            (
                "SELECT * EXCEPT(a, b, c, d) FROM measurements",
                "every column",
            ),
            (
                "SELECT * EXCEPT(x) FROM (SELECT a AS x, b AS x, c FROM measurements) t",
                "ambiguous",
            ),
            ("SELECT a AS B, * EXCEPT(a) FROM measurements", "unique"),
            ("SELECT * EXCEPT(a), a AS b FROM measurements", "unique"),
        ] {
            let error = infer_generic_dag_output_columns(sql, &catalogs).unwrap_err();
            assert!(error.to_string().contains(reason), "{sql}: {error}");
        }
    }

    #[test]
    fn wildcard_except_does_not_admit_other_modifiers_or_multiple_sources() {
        let catalogs = [wildcard_catalog()];
        for sql in [
            "SELECT t.* EXCEPT(a) FROM measurements t",
            "SELECT * EXCEPT(t.a) FROM measurements t",
            "SELECT * EXCLUDE(a) FROM measurements",
            "SELECT * REPLACE (a + 1 AS a) FROM measurements",
            "SELECT * RENAME a AS z FROM measurements",
            "SELECT * ILIKE 'a%' FROM measurements",
            "SELECT * EXCEPT(a) REPLACE (b + 1 AS b) FROM measurements",
            "SELECT * EXCEPT(a) FROM measurements x, measurements y",
            "SELECT * EXCEPT(a) FROM measurements x JOIN measurements y ON x.a = y.a",
        ] {
            assert!(
                infer_generic_dag_output_columns(sql, &catalogs).is_err(),
                "{sql}"
            );
        }
    }

    fn field(node: &str, ordinal: u32) -> GenericDagFieldV1 {
        GenericDagFieldV1 {
            id: GenericDagFieldIdV1 {
                node_id: node.into(),
                ordinal,
            },
            name: "a".into(),
            data_type: SqlDataType::Int64,
            nullable: false,
            physical_arrow_type: None,
        }
    }

    #[test]
    fn left_in_mark_keys_require_exact_supported_types_and_layouts() {
        use SqlDataType::*;

        let supported = |data_type, layout| {
            let left = GenericDagFieldV1 {
                data_type,
                physical_arrow_type: layout,
                ..field("left", 0)
            };
            let mut right = left.clone();
            right.nullable = true;
            supports_left_in_mark_keys(&left, &right)
        };
        for ty in [
            Bool,
            Int8,
            Int16,
            Int32,
            Int64,
            UInt8,
            UInt16,
            UInt32,
            UInt64,
            Utf8,
            Date,
            Timestamp { timezone: None },
            Decimal {
                precision: 38,
                scale: 38,
            },
        ] {
            assert!(supported(ty, None));
        }
        for ty in [
            Null,
            Float32,
            Float64,
            Varbinary,
            Timestamp {
                timezone: Some("UTC".into()),
            },
            Decimal {
                precision: 0,
                scale: 0,
            },
            Decimal {
                precision: 39,
                scale: 0,
            },
            Decimal {
                precision: 3,
                scale: 4,
            },
        ] {
            assert!(!supported(ty, None));
        }
        for layout in [
            ArrowPhysicalTypeV1::Utf8View,
            ArrowPhysicalTypeV1::LargeUtf8,
        ] {
            assert!(supported(Utf8, Some(layout.clone())));
            assert!(!supported(Int64, Some(layout.clone())));
            let mut key = field("key", 0);
            key.data_type = Utf8;
            let mut other = key.clone();
            other.physical_arrow_type = Some(layout);
            assert!(!supports_left_in_mark_keys(&key, &other));
        }
        let mut other = field("right", 0);
        other.data_type = UInt64;
        assert!(!supports_left_in_mark_keys(&field("left", 0), &other));
    }

    #[test]
    fn left_in_mark_binds_one_filtered_rhs_key_and_nullable_output() {
        // Build a runtime-style self-IN DAG, sharing the scan with the RHS.
        let catalogs = vec![wildcard_catalog()];
        let rhs = "SELECT b FROM measurements WHERE a > 0";
        let sql = format!("SELECT *, a IN ({rhs}) AS present FROM measurements");
        let rhs_schema = inferred_test_schema(rhs, &catalogs);
        let mut plan = plan_generic_dag(rhs, &catalogs, &rhs_schema).unwrap();
        plan.sql_hash = stable_bytes_hash(sql.as_bytes());
        plan.view_sql = sql;
        let mut output = plan.nodes.pop().unwrap();
        let mut fields = plan.nodes[0].fields.clone();
        for f in &mut fields {
            f.id.node_id = "membership".into();
        }
        fields.push(GenericDagFieldV1 {
            name: "present".into(),
            data_type: SqlDataType::Bool,
            nullable: true,
            ..field("membership", fields.len() as u32)
        });
        output.kind = GenericDagNodeKindV1::Output {
            input: "membership".into(),
        };
        output.fields = fields.clone();
        for f in &mut output.fields {
            f.id.node_id.clone_from(&output.node_id);
        }
        plan.output_schema.columns = fields
            .iter()
            .map(|f| ColumnSchema {
                name: f.name.clone(),
                data_type: f.data_type.clone(),
                nullable: f.nullable,
            })
            .collect();
        plan.output_schema.schema_fingerprint =
            stable_bytes_hash(&serde_json::to_vec(&plan.output_schema.columns).unwrap());
        let join_index = plan.nodes.len();
        plan.nodes.push(GenericDagNodeV1 {
            node_id: "membership".into(),
            fields,
            kind: GenericDagNodeKindV1::Join {
                left: plan.nodes[0].node_id.clone(),
                right: plan.nodes.last().unwrap().node_id.clone(),
                join_kind: GenericDagJoinKindV1::LeftInMark,
                left_keys: vec![0],
                right_keys: vec![0],
                filter_sql: None,
                filter_backend_id: None,
            },
        });
        plan.nodes.push(output);
        let logical = build_native_dag_logical_plan(plan.clone(), catalogs.clone()).unwrap();
        let state = logical.operator_dag_contract.operators[join_index]
            .state
            .as_ref()
            .unwrap();
        assert_eq!(state.boundedness, StateBoundednessV1::Unbounded);
        assert_eq!(state.checkpoint_codec.codec_id, NATIVE_DAG_STATE_CODEC_V1);
        assert_eq!(
            logical.state_requirements[0].state_kind,
            LogicalPlanStateKindV1::JoinIndex
        );
        assert_eq!(logical.state_requirements[0].key_columns.len(), 2);
        let encoded = serde_json::to_string(&logical).unwrap();
        assert!(encoded.contains(r#""join_kind":"left_in_mark""#));
        let restored = serde_json::from_str(&encoded).unwrap();
        validate_native_dag_runtime_binding(&restored, &catalogs, &plan.output_schema).unwrap();

        for mutation in 0..23 {
            let mut forged = plan.clone();
            let (inputs, tail) = forged.nodes.split_at_mut(join_index);
            let join = &mut tail[0];
            let rhs_key = &mut inputs.last_mut().unwrap().fields[0];
            let GenericDagNodeKindV1::Join {
                join_kind,
                left_keys,
                right_keys,
                filter_sql,
                filter_backend_id,
                ..
            } = &mut join.kind
            else {
                unreachable!()
            };
            let mark = join.fields.last_mut().unwrap();
            match mutation {
                0 => left_keys.clear(),
                1 => right_keys.clear(),
                2 => {
                    left_keys.push(1);
                    right_keys.push(0);
                }
                3 => left_keys[0] = usize::MAX,
                4 => right_keys[0] = 1,
                5 => {
                    *filter_sql = Some("true".into());
                    *filter_backend_id = Some("backend".into());
                }
                6 => *filter_backend_id = Some("backend".into()),
                7 => mark.nullable = false,
                8 => mark.data_type = SqlDataType::Int64,
                9 => mark.physical_arrow_type = Some(ArrowPhysicalTypeV1::Utf8View),
                10 => mark.name = "a".into(),
                11 => mark.id.ordinal = 0,
                12 => join.fields[0].id.node_id = "other".into(),
                13 => join.fields[0].nullable = true,
                14 => join.fields[0].data_type = SqlDataType::UInt64,
                15 => join.fields.swap(0, 2),
                16 => join.fields[0].physical_arrow_type = Some(ArrowPhysicalTypeV1::LargeUtf8),
                17 => join.fields.truncate(4),
                18 => {
                    join.fields.remove(0);
                }
                19 => rhs_key.id.ordinal = 1,
                20 => rhs_key.data_type = SqlDataType::UInt64,
                21 => rhs_key.physical_arrow_type = Some(ArrowPhysicalTypeV1::Utf8View),
                _ => *join_kind = GenericDagJoinKindV1::LeftMark,
            }
            assert!(
                validate_generic_dag_binding(
                    &forged,
                    &plan.view_sql,
                    &catalogs,
                    &plan.output_schema
                )
                .is_err(),
                "accepted mutation {mutation}"
            );
        }
    }

    #[test]
    fn anonymous_scope_does_not_expose_internal_or_source_names() {
        let scope = GenericDagScopeV1 {
            qualifier: None,
            fields: vec![(Ident::new("a"), field("scan_0", 0))],
        };
        assert_eq!(
            scope
                .resolve(&Expr::Identifier(Ident::new("a")))
                .unwrap()
                .id
                .node_id,
            "scan_0"
        );
        for qualifier in ["t", "scan_0", "missing"] {
            let expr = Expr::CompoundIdentifier(vec![Ident::new(qualifier), Ident::new("a")]);
            assert!(
                matches!(
                    scope.resolve(&expr),
                    Err(ViewPlanError::UnsupportedShape { .. })
                ),
                "expected unsupported shape for {qualifier}.a"
            );
        }
        let mut alias = scope.clone();
        alias.qualifier = Some(Ident::new("d"));
        assert!(alias
            .resolve(&Expr::CompoundIdentifier(vec![
                Ident::new("d"),
                Ident::new("a")
            ]))
            .is_ok());
        alias.fields.push((Ident::new("a"), field("scan_1", 0)));
        assert!(matches!(
            alias.resolve(&Expr::Identifier(Ident::new("a"))),
            Err(ViewPlanError::UnsupportedShape { .. })
        ));
    }
}
