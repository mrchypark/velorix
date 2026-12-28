//! Internal typed relational DAG planning. This module does not admit or execute views.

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

fn identifier_matches(reference: &Ident, output: &Ident) -> bool {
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

impl Planner<'_> {
    fn push(
        &mut self,
        kind: GenericDagNodeKindV1,
        columns: Vec<(Ident, SqlDataType, bool)>,
        qualifier: Option<Ident>,
    ) -> Result<PlannedSource, ViewPlanError> {
        if columns.is_empty() || columns.len() > crate::view_contract::MAX_RELATION_COLUMNS {
            return unsupported("generic DAG node output width is invalid");
        }
        let node_id = format!("node_{}", self.nodes.len());
        let mut scope_fields = Vec::with_capacity(columns.len());
        for (ordinal, (name, data_type, nullable)) in columns.into_iter().enumerate() {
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
                physical_arrow_type: None,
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
        if query.order_by.is_some() {
            return unsupported("generic DAG does not support ORDER BY");
        }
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
                    if subquery.order_by.is_some() {
                        return unsupported("generic DAG does not support ORDER BY");
                    }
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
                let source_column_ids = catalog
                    .relation_schema
                    .columns
                    .iter()
                    .filter(|column| column.column_id != catalog.relation_schema.weight_column_id)
                    .map(|column| column.column_id.clone())
                    .collect();
                let columns = input
                    .columns
                    .iter()
                    .map(|column| {
                        (
                            Ident::with_quote('"', &column.name),
                            column.data_type.clone(),
                            column.nullable,
                        )
                    })
                    .collect();
                let qualifier = alias
                    .as_ref()
                    .map(|a| a.name.clone())
                    .unwrap_or_else(|| table_ident.clone());
                self.push(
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
        let has_aggregate = select.projection.iter().any(|item| {
            let expr = match item {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
                _ => return false,
            };
            matches!(expr, Expr::Function(function) if single_object_name_identifier(&function.name).is_some_and(|name| ["count", "sum", "min", "max", "avg", "median", "percentile_cont", "quantile_cont"].iter().any(|candidate| identifier_eq(candidate, &name))))
        });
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
            let columns = source
                .scope
                .fields
                .iter()
                .map(|(name, field)| (name.clone(), field.data_type.clone(), field.nullable))
                .collect();
            let qualifier = source.scope.qualifier.clone();
            source = self.push(
                GenericDagNodeKindV1::Filter {
                    input: source.node_id,
                    predicate,
                },
                columns,
                qualifier,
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
            if let SelectItem::Wildcard(options) = item {
                if options.opt_ilike.is_some()
                    || options.opt_exclude.is_some()
                    || options.opt_except.is_some()
                    || options.opt_replace.is_some()
                    || options.opt_rename.is_some()
                    || options.opt_alias.is_some()
                {
                    return unsupported("generic DAG wildcard modifiers are unsupported");
                }
                for (name, field) in &source.scope.fields {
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
        for item in &select.projection {
            let (expr, name) = projection(item)?;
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
            let name_str = single_object_name_identifier(&function.name).ok_or_else(|| {
                ViewPlanError::UnsupportedShape {
                    reason: "invalid aggregate function".into(),
                }
            })?;
            let upper = name_str.to_ascii_uppercase();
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
            validate_published_aggregate_modifiers(function, arguments)?;
            let input = match arguments.args.as_slice() {
                [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)] if upper == "COUNT" => None,
                [FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))] => {
                    Some(self.compile(expr, &source.scope)?)
                }
                _ => return unsupported("unsupported aggregate arguments"),
            };
            let (aggregate, data_type, nullable) = match (upper.as_str(), input) {
                ("COUNT", input) => (
                    GenericDagAggregateV1::Count {
                        input,
                        distinct: false,
                    },
                    SqlDataType::Int64,
                    false,
                ),
                ("MEDIAN", Some(input)) => {
                    let input_type = input.program.root.result_type;
                    match input_type {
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
                (name @ ("SUM" | "MIN" | "MAX" | "AVG"), Some(input)) => {
                    let input_type = input.program.root.result_type;
                    if !matches!(
                        input_type,
                        RuntimeScalarTypeV1::Int64 | RuntimeScalarTypeV1::Float64
                    ) {
                        return unsupported("aggregate input type is unsupported");
                    }
                    let output_type = if name == "AVG" {
                        SqlDataType::Float64
                    } else {
                        set_ops::scalar_sql_type(&input_type)?
                    };
                    let aggregate = match name {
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
        self.push(
            GenericDagNodeKindV1::Aggregate {
                input: source.node_id,
                group_keys,
                aggregates,
                output,
            },
            columns,
            None,
        )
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
                return unsupported("generic DAG percentile has multiple ORDER BY clauses")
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
                        return unsupported("generic DAG percentile sort direction is unsupported")
                    }
                };
                (&order.expr, descending)
            }
            Some(_) => {
                return unsupported("generic DAG percentile requires one ORDER BY expression")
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

fn prepare_generic_dag<'a>(
    sql: &str,
    catalogs: &'a [VelorixRelationCatalogV1],
) -> Result<(Planner<'a>, PlannedSource), ViewPlanError> {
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
    Ok((planner, source))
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
    let (_, source) = prepare_generic_dag(sql, catalogs)?;
    Ok(source_columns(&source))
}

/// Plan an internal DAG without admitting it for execution.
pub fn plan_generic_dag(
    sql: &str,
    catalogs: &[VelorixRelationCatalogV1],
    output_schema: &RelationSchema,
) -> Result<GenericDagPlanV1, ViewPlanError> {
    let (mut planner, source) = prepare_generic_dag(sql, catalogs)?;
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
            aggregates.iter().any(GenericDagAggregateV1::is_distinct)
        }
        _ => false,
    })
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
    for catalog in catalogs {
        catalog.validate()?;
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
        return invalid_logical_plan("runtime generic DAG contains an unsupported field type");
    }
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
                if source_column_ids.len() != node.fields.len() {
                    return invalid_logical_plan("runtime generic DAG scan column count mismatch");
                }
                for (col_id, field) in source_column_ids.iter().zip(&node.fields) {
                    let Some(col) = cat
                        .relation_schema
                        .columns
                        .iter()
                        .find(|c| &c.column_id == col_id)
                    else {
                        return invalid_logical_plan("runtime generic DAG scan column missing");
                    };
                    if col.column_id == cat.relation_schema.weight_column_id {
                        return invalid_logical_plan(
                            "runtime generic DAG cannot scan weight column",
                        );
                    }
                    let Some(in_col) = input_rel.columns.iter().find(|c| c.name == col.name) else {
                        return invalid_logical_plan(
                            "runtime generic DAG scan input column missing",
                        );
                    };
                    if field.data_type != in_col.data_type {
                        return invalid_logical_plan(
                            "runtime generic DAG scan field type mismatch",
                        );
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
                if !node_fields.contains_key(input) {
                    return invalid_logical_plan("runtime generic DAG unary input missing");
                }
            }
            GenericDagNodeKindV1::Aggregate {
                input,
                group_keys,
                aggregates,
                ..
            } => {
                let Some(in_fields) = node_fields.get(input) else {
                    return invalid_logical_plan("runtime generic DAG unary input missing");
                };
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
                for (&lk, &rk) in left_keys.iter().zip(right_keys) {
                    let (Some(l_field), Some(r_field)) = (lf.get(lk), rf.get(rk)) else {
                        return invalid_logical_plan("runtime generic DAG join key out of bounds");
                    };
                    if l_field.data_type != r_field.data_type {
                        return invalid_logical_plan("runtime generic DAG join key type mismatch");
                    }
                }
                let expected_len = match join_kind {
                    GenericDagJoinKindV1::LeftSemi | GenericDagJoinKindV1::LeftAnti => lf.len(),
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
    if matches!(
        &logical.execution,
        VelorixLogicalViewExecutionV1::DataFusionScalar { .. }
    ) {
        return Ok(());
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
                    || a.fields
                        .iter()
                        .any(|field| scalar_type(&field.data_type).is_err())
                    || !nodes_equal(a, b)
                {
                    return invalid_logical_plan("native DAG logical node mismatch");
                }
                for (a, b) in ai.iter().zip(bi) {
                    if a.port_id != b.port_id
                        || a.producer_node_id != b.producer_node_id
                        || a.fields.len() != b.fields.len()
                        || a.fields
                            .iter()
                            .any(|field| scalar_type(&field.data_type).is_err())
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
