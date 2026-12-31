//! Typed scalar map/filter over signed row bags, without an observable key requirement.

use super::*;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputSortKey {
    pub column: String,
    pub descending: bool,
    pub nulls_first: bool,
}

// After a key ties, comparing the same column again cannot break the tie,
// even with different direction or null placement. Keep the attested SQL
// keys intact but concatenate each physical sort column at most once.
fn distinct_order_keys(keys: &[OutputSortKey]) -> impl Iterator<Item = &OutputSortKey> {
    let mut seen = BTreeSet::new();
    keys.iter()
        .filter(move |key| seen.insert(key.column.as_str()))
}

/// Rank only through the requested page, gathering payload columns only
/// for the selected rows. Input batches are in canonical materialized order.
pub fn ordered_output_page(
    batches: &[arrow::record_batch::RecordBatch],
    keys: &[OutputSortKey],
    range: std::ops::Range<usize>,
) -> arrow::error::Result<arrow::record_batch::RecordBatch> {
    use arrow::compute::{
        concat, interleave_record_batch, lexsort_to_indices, take, SortColumn, SortOptions,
    };
    use arrow::error::ArrowError;
    let invalid = || ArrowError::InvalidArgumentError("invalid ordered output page".into());
    let first = batches.first().ok_or_else(invalid)?;
    let schema = first.schema();
    let mut ends = Vec::with_capacity(batches.len());
    let mut total = 0usize;
    for batch in batches {
        if batch.schema() != schema {
            return Err(invalid());
        }
        total = total.checked_add(batch.num_rows()).ok_or_else(invalid)?;
        ends.push(total);
    }
    if keys.is_empty() || range.start > range.end || range.end > total {
        return Err(invalid());
    }
    let len = u32::try_from(total).map_err(|_| invalid())?;
    let mut columns = Vec::with_capacity(keys.len() + 1);
    for key in distinct_order_keys(keys) {
        let index = schema.index_of(&key.column)?;
        let values = if batches.len() == 1 {
            first.column(index).clone()
        } else {
            concat(
                &batches
                    .iter()
                    .map(|batch| batch.column(index).as_ref())
                    .collect::<Vec<_>>(),
            )?
        };
        columns.push(SortColumn {
            values,
            options: Some(SortOptions {
                descending: key.descending,
                nulls_first: key.nulls_first,
            }),
        });
    }
    if range.is_empty() {
        return Ok(arrow::record_batch::RecordBatch::new_empty(schema));
    }
    // Canonical input positions break ties consistently across page requests.
    columns.push(SortColumn {
        values: std::sync::Arc::new(arrow::array::UInt32Array::from_iter_values(0..len)),
        options: None,
    });
    let indices = lexsort_to_indices(&columns, Some(range.end))?.slice(range.start, range.len());
    drop(columns);
    if batches.len() > 1 {
        let positions = indices
            .values()
            .iter()
            .map(|&idx| {
                let row = idx as usize;
                let part = ends.partition_point(|end| *end <= row);
                (part, row - if part == 0 { 0 } else { ends[part - 1] })
            })
            .collect::<Vec<_>>();
        return interleave_record_batch(&batches.iter().collect::<Vec<_>>(), &positions);
    }
    let arrays = first
        .columns()
        .iter()
        .map(|a| take(a, &indices, None))
        .collect::<Result<Vec<_>, _>>()?;
    arrow::record_batch::RecordBatch::try_new(schema, arrays)
}

// A key constrained by an exact equality cannot break a tie. Prove this
// against the bound predicate, not just the spelling of the WHERE clause.
fn fixed_input_key(query: &Query, plan: &SupportedTypedMapPlanV1, id: &Ident) -> bool {
    let Some(select) = query.body.as_select() else {
        return false;
    };
    if query.with.is_some()
        || !matches!(select.from.as_slice(), [source] if matches!(source.relation, TableFactor::Table { .. }) && source.joins.is_empty())
    {
        return false;
    }
    let mut matches = plan
        .input_schema
        .columns
        .iter()
        .enumerate()
        .filter(|(_, c)| {
            if id.quote_style.is_some() {
                c.name == id.value
            } else {
                c.name.eq_ignore_ascii_case(&id.value)
            }
        });
    let Some((index, column)) = matches.next() else {
        return false;
    };
    if matches.next().is_some() {
        return false;
    }
    let key = plan.input_column_ids.get(index).unwrap_or(&column.name);
    fn exact(node: &TypedExprNodeV1, key: &str) -> bool {
        let TypedExprKindV1::Call { function, args } = &node.kind else {
            return false;
        };
        let [a, b] = args.as_slice() else {
            return false;
        };
        if *function == BuiltinScalarFunctionV1::AndBoolean {
            return exact(a, key) || exact(b, key);
        }
        if *function != BuiltinScalarFunctionV1::EqualScalar
            || a.result_type != b.result_type
            || !matches!(
                a.result_type,
                RuntimeScalarTypeV1::Int32
                    | RuntimeScalarTypeV1::Int64
                    | RuntimeScalarTypeV1::Utf8
                    | RuntimeScalarTypeV1::Boolean
            )
        {
            return false;
        }
        let is_key = |arg: &TypedExprNodeV1| {
            let arg = match &arg.kind {
                TypedExprKindV1::Call {
                    function: BuiltinScalarFunctionV1::Int32ToInt64,
                    args,
                } if args.len() == 1 => &args[0],
                _ => arg,
            };
            matches!(&arg.kind,TypedExprKindV1::Column {column_id} if column_id==key)
        };
        (is_key(a) && matches!(b.kind, TypedExprKindV1::Literal { .. }))
            || (is_key(b) && matches!(a.kind, TypedExprKindV1::Literal { .. }))
    }
    plan.predicate.as_ref().is_some_and(|p| exact(&p.root, key))
}

fn output_order(
    query: &Query,
    plan: &SupportedTypedMapPlanV1,
) -> Result<Vec<OutputSortKey>, ViewPlanError> {
    let columns = &plan.output_columns;
    let Some(order) = &query.order_by else {
        return Ok(Vec::new());
    };
    let OrderByKind::Expressions(items) = &order.kind else {
        return unsupported("ORDER BY requires explicit output keys");
    };
    if order.interpolate.is_some() || items.is_empty() || items.len() > 64 {
        return unsupported("invalid or excessive ORDER BY keys");
    }
    let mut keys = Vec::new();
    for item in items {
        if item.with_fill.is_some() {
            return unsupported("ORDER BY WITH FILL is unsupported");
        }
        let descending = supported_order_ascending(item)? == Some(false);
        let column = match &item.expr {
            Expr::Identifier(id) => {
                let mut matches = columns.iter().filter(|c| {
                    if id.quote_style.is_some() {
                        c.name == id.value
                    } else {
                        c.name.eq_ignore_ascii_case(&id.value)
                    }
                });
                let candidate = matches.next();
                if matches.next().is_some() {
                    return unsupported("ambiguous ORDER BY column");
                }
                if candidate.is_none() && fixed_input_key(query, plan, id) {
                    continue;
                }
                candidate
            }
            Expr::Value(v) => match &v.value {
                sqlparser::ast::Value::Number(n, false) => n
                    .parse::<usize>()
                    .ok()
                    .and_then(|i| i.checked_sub(1))
                    .and_then(|i| columns.get(i)),
                _ => None,
            },
            _ => None,
        }
        .ok_or_else(|| map_error("ORDER BY requires a projected name or positive ordinal"))?;
        keys.push(OutputSortKey {
            column: column.name.clone(),
            descending,
            nulls_first: item.options.nulls_first.unwrap_or(descending),
        });
    }
    Ok(keys)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SupportedTypedMapPlanV1 {
    /// Half-open rank interval, after filtering and projection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_slice: Option<(usize, usize)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub output_order: Vec<OutputSortKey>,
    pub schema_version: u32,
    pub input_schema: RelationSchema,
    pub projection: Vec<TypedExprProgramV1>,
    pub output_columns: Vec<ColumnSchema>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predicate: Option<TypedExprProgramV1>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub global_group: bool,
    /// Grouping identity uses relation column IDs and is retained in the
    /// runtime delta key, outside the public output schema. Empty means no
    /// keyed grouping; `global_group` distinguishes GROUP BY () from row-local.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub group_key_column_ids: Vec<String>,
    /// Maps public input-schema column positions to relation column IDs used
    /// in decoded runtime rows and typed expression bindings.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub input_column_ids: Vec<String>,
}

fn is_false(value: &bool) -> bool {
    !value
}

fn output_slice(query: &Query) -> Result<Option<(usize, usize)>, ViewPlanError> {
    let Some(bounds) = validate_top_k_limit(query, true)? else {
        return Ok(None);
    };
    let end = bounds
        .offset
        .checked_add(bounds.limit)
        .ok_or_else(|| map_error("LIMIT plus OFFSET overflows"))?;
    Ok(Some((bounds.offset, end)))
}

pub fn validate_supported_typed_map_sql(
    sql: &str,
    catalog: &VelorixRelationCatalogV1,
) -> Result<SupportedTypedMapPlanV1, ViewPlanError> {
    catalog.validate()?;
    let query = parse_single_query(sql)?;
    if query.with.is_some()
        || matches!(query.body.as_ref(), SetExpr::Select(select) if matches!(select.from.as_slice(), [from] if matches!(&from.relation, TableFactor::Derived { .. })))
    {
        return validate_typed_map_nested_source(&query, catalog);
    }
    validate_query_level_clauses_with_options(&query, false, true)?;
    let SetExpr::Select(select) = query.body.as_ref() else {
        return unsupported("typed map requires a single SELECT");
    };
    validate_plain_select_clauses(select)?;
    if select.distinct.is_some() || select.exclude.is_some() || !select.optimizer_hints.is_empty() {
        return unsupported("typed map supports scalar SELECT, WHERE and simple GROUP BY only");
    }
    let [from] = select.from.as_slice() else {
        return unsupported("typed map requires one registered relation");
    };
    if !from.joins.is_empty() {
        return unsupported("typed map requires a separate join stage");
    }
    if let TableFactor::Table {
        alias: Some(alias), ..
    } = &from.relation
    {
        if !alias.columns.is_empty() || alias.at.is_some() {
            return unsupported("typed map does not support table column aliases");
        }
    }
    let table = registered_table_ref(&from.relation, "typed map")?;
    if table.name != catalog.relation_schema.relation_id {
        return unsupported("typed map source must match its registered relation");
    }
    let input_schema =
        catalog_input_relation_schema(catalog).map_err(|error| map_error(error.to_string()))?;
    let catalog_input_column_ids = catalog
        .relation_schema
        .columns
        .iter()
        .filter(|column| column.column_id != catalog.relation_schema.weight_column_id)
        .map(|column| column.column_id.clone())
        .collect::<Vec<_>>();
    let input_column_ids = if input_schema
        .columns
        .iter()
        .zip(&catalog_input_column_ids)
        .any(|(column, column_id)| column.name != *column_id)
    {
        catalog_input_column_ids
    } else {
        Vec::new()
    };
    let global_group = is_global_group_by(&select.group_by)?;
    let mut plan = SupportedTypedMapPlanV1 {
        output_slice: output_slice(&query)?,
        output_order: Vec::new(),
        schema_version: 1,
        input_schema,
        projection: Vec::new(),
        output_columns: Vec::new(),
        predicate: select
            .selection
            .as_ref()
            .map(|expr| scalar_program(expr, catalog, &table.alias))
            .transpose()?,
        global_group,
        group_key_column_ids: if global_group {
            Vec::new()
        } else {
            typed_map_group_key_ids(&select.group_by, catalog, &table.alias)?
        },
        input_column_ids,
    };
    let grouped = !plan.group_key_column_ids.is_empty();
    let ordered = query.order_by.is_some() && !global_group && !grouped;
    let mut project = |expr: &Expr, name: &str| {
        push_projection(&mut plan, expr, name, catalog, &table.alias, ordered)
    };
    for item in &select.projection {
        match item {
            SelectItem::Wildcard(options)
                if options.opt_ilike.is_none()
                    && options.opt_exclude.is_none()
                    && options.opt_except.is_none()
                    && options.opt_replace.is_none()
                    && options.opt_rename.is_none()
                    && options.opt_alias.is_none() =>
            {
                for column in &catalog.relation_schema.columns {
                    if column.column_id != catalog.relation_schema.weight_column_id {
                        let expr = Expr::Identifier(sqlparser::ast::Ident::new(&column.name));
                        project(&expr, &column.name)?;
                    }
                }
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                project(expr, &alias.value)?;
            }
            SelectItem::UnnamedExpr(expr @ Expr::Identifier(id)) => {
                project(expr, &id.value)?;
            }
            SelectItem::UnnamedExpr(expr @ Expr::CompoundIdentifier(ids)) if !ids.is_empty() => {
                project(expr, &ids.last().unwrap().value)?;
            }
            SelectItem::UnnamedExpr(expr) => {
                let output_name = if !grouped {
                    expr.to_string()
                } else {
                    generic_dag::grouped_column_name(expr, catalog, &table.alias)?
                };
                project(expr, &output_name)?;
            }
            _ => {
                return unsupported(
                    "typed map requires plain * or explicitly named scalar projections",
                )
            }
        }
    }
    plan.output_order = output_order(&query, &plan)?;
    validate_group_projection_columns(&plan)?;
    validate_supported_typed_map_plan(&plan)?;
    Ok(plan)
}

fn is_global_group_by(group_by: &GroupByExpr) -> Result<bool, ViewPlanError> {
    match group_by {
        GroupByExpr::Expressions(expressions, modifiers) => {
            let has_empty_tuple = expressions
                .iter()
                .any(|expr| matches!(expr, Expr::Tuple(items) if items.is_empty()));
            if !has_empty_tuple {
                return Ok(false);
            }
            if expressions.len() == 1 && modifiers.is_empty() {
                return Ok(true);
            }
            unsupported("GROUP BY () must be the only grouping expression")
        }
        GroupByExpr::All(_) => Ok(false),
    }
}

fn typed_map_group_key_ids(
    group_by: &GroupByExpr,
    catalog: &VelorixRelationCatalogV1,
    alias: &str,
) -> Result<Vec<String>, ViewPlanError> {
    let expressions = match group_by {
        GroupByExpr::Expressions(expressions, modifiers) if modifiers.is_empty() => expressions,
        GroupByExpr::Expressions(_, _) => {
            return unsupported("grouped typed map does not support GROUP BY modifiers")
        }
        GroupByExpr::All(_) => {
            return unsupported("grouped typed map requires explicit GROUP BY columns")
        }
    };
    let mut ids = Vec::with_capacity(expressions.len());
    for expr in expressions {
        let node = typed_expr_node_from_expr_in_context(expr, catalog, Some(alias), false)?
            .ok_or_else(|| map_error("GROUP BY requires registered columns"))?;
        let TypedExprKindV1::Column { column_id } = node.kind else {
            return unsupported("GROUP BY requires plain registered columns");
        };
        let column = catalog
            .relation_schema
            .columns
            .iter()
            .find(|column| column.column_id == column_id || column.name == column_id)
            .ok_or_else(|| map_error("GROUP BY references an unregistered column"))?;
        if column.column_id == catalog.relation_schema.weight_column_id {
            return unsupported("GROUP BY must not reference the internal weight column");
        }
        if ids.iter().any(|id: &String| id == &column.column_id) {
            return unsupported("duplicate GROUP BY columns are not supported");
        }
        ids.push(column.column_id.clone());
    }
    Ok(ids)
}

fn validate_group_projection_columns(plan: &SupportedTypedMapPlanV1) -> Result<(), ViewPlanError> {
    if plan.global_group {
        if !plan.group_key_column_ids.is_empty() {
            return unsupported("global GROUP BY plan must not contain keyed grouping columns");
        }
        fn constant_only(node: &TypedExprNodeV1) -> bool {
            match &node.kind {
                TypedExprKindV1::Column { .. } => false,
                TypedExprKindV1::Literal { .. } => true,
                TypedExprKindV1::Call { args, .. } | TypedExprKindV1::UdfCall { args, .. } => {
                    args.iter().all(constant_only)
                }
            }
        }
        if !plan
            .projection
            .iter()
            .all(|program| constant_only(&program.root))
        {
            return unsupported("GROUP BY () projections must be input-independent constants");
        }
        return Ok(());
    }
    if plan.group_key_column_ids.is_empty() {
        return Ok(());
    }
    let keys = plan
        .group_key_column_ids
        .iter()
        .map(|id| id.as_str())
        .collect::<BTreeSet<_>>();
    fn visit(node: &TypedExprNodeV1, keys: &BTreeSet<&str>) -> Result<(), ViewPlanError> {
        match &node.kind {
            TypedExprKindV1::Column { column_id } if !keys.contains(column_id.as_str()) => {
                unsupported("grouped scalar projections may reference GROUP BY columns only")
            }
            TypedExprKindV1::Column { .. } | TypedExprKindV1::Literal { .. } => Ok(()),
            TypedExprKindV1::Call { args, .. } | TypedExprKindV1::UdfCall { args, .. } => {
                for arg in args {
                    visit(arg, keys)?;
                }
                Ok(())
            }
        }
    }
    for program in &plan.projection {
        visit(&program.root, &keys)?;
    }
    Ok(())
}

fn push_projection(
    plan: &mut SupportedTypedMapPlanV1,
    expr: &Expr,
    name: &str,
    catalog: &VelorixRelationCatalogV1,
    alias: &str,
    ordered: bool,
) -> Result<(), ViewPlanError> {
    // Dictionary keys are batch-local. Ordered maps project the decoded
    // logical value, both for sort keys and for payload carried through Top-K.
    // Do not change scalar function or predicate binding for encoded inputs.
    let dictionary = if ordered {
        expression_catalog_column(expr, catalog, Some(alias)).filter(|column| {
            matches!(
                column.physical_arrow_type,
                ArrowPhysicalTypeV1::DictionaryUtf8 { .. }
            )
        })
    } else {
        None
    };
    let program = if let Some(column) = dictionary {
        TypedExprProgramV1 {
            encoding_version: TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1,
            root: TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::Utf8,
                nullable: column.nullable,
                kind: TypedExprKindV1::Column {
                    column_id: column.column_id.clone(),
                },
            },
        }
    } else {
        scalar_program(expr, catalog, alias)?
    };
    plan.output_columns.push(ColumnSchema {
        name: name.into(),
        data_type: scalar_sql_type(program.root.result_type)?,
        nullable: program.root.nullable,
    });
    plan.projection.push(program);
    Ok(())
}

fn scalar_program(
    expr: &Expr,
    catalog: &VelorixRelationCatalogV1,
    alias: &str,
) -> Result<TypedExprProgramV1, ViewPlanError> {
    let root = typed_expr_node_from_expr_in_context(expr, catalog, Some(alias), false)?
        .ok_or_else(|| map_error("typed map expression is outside the scalar contract"))?;
    fn check(
        node: &TypedExprNodeV1,
        catalog: &VelorixRelationCatalogV1,
    ) -> Result<(), ViewPlanError> {
        match &node.kind {
            TypedExprKindV1::Column { column_id } => {
                if column_id == &catalog.relation_schema.weight_column_id {
                    return unsupported(
                        "typed map expressions must not reference the weight column",
                    );
                }
                catalog
                    .relation_schema
                    .columns
                    .iter()
                    .find(|column| column.column_id == *column_id)
                    .ok_or_else(|| map_error("typed map input column is not registered"))?;
            }
            TypedExprKindV1::Call { args, .. } | TypedExprKindV1::UdfCall { args, .. } => {
                for arg in args {
                    check(arg, catalog)?;
                }
            }
            TypedExprKindV1::Literal { .. } => {}
        }
        Ok(())
    }
    check(&root, catalog)?;
    let program = TypedExprProgramV1 {
        encoding_version: TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1,
        root,
    };
    program
        .validate()
        .map_err(|error| map_error(error.to_string()))?;
    Ok(program)
}

fn map_error(reason: impl Into<String>) -> ViewPlanError {
    ViewPlanError::UnsupportedShape {
        reason: reason.into(),
    }
}

fn scalar_sql_type(value: RuntimeScalarTypeV1) -> Result<SqlDataType, ViewPlanError> {
    Ok(match value {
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
        RuntimeScalarTypeV1::Utf8 => SqlDataType::Utf8,
        RuntimeScalarTypeV1::Date32 => SqlDataType::Date,
        RuntimeScalarTypeV1::TimestampNanosecond => SqlDataType::Timestamp { timezone: None },
        RuntimeScalarTypeV1::Decimal128 { precision, scale } => SqlDataType::Decimal {
            precision,
            scale: u8::try_from(scale)
                .map_err(|_| map_error("negative decimal scale is unsupported"))?,
        },
    })
}

pub fn supported_typed_map_output_columns(plan: &SupportedTypedMapPlanV1) -> Vec<ColumnSchema> {
    plan.output_columns.clone()
}

pub fn validate_supported_typed_map_plan(
    plan: &SupportedTypedMapPlanV1,
) -> Result<(), ViewPlanError> {
    if plan.schema_version != 1
        || plan.output_slice.is_some_and(|(start, end)| {
            start >= end
                || plan.output_order.is_empty()
                || plan.global_group
                || !plan.group_key_column_ids.is_empty()
        })
        || plan.output_order.len() > 64
        || plan.output_order.iter().any(|key| {
            !plan
                .output_columns
                .iter()
                .any(|column| column.name == key.column)
        })
        || plan.projection.is_empty()
        || plan.projection.len() != plan.output_columns.len()
        || (!plan.input_column_ids.is_empty()
            && plan.input_column_ids.len() != plan.input_schema.columns.len())
    {
        return unsupported("invalid typed map plan version or projection arity");
    }
    if !plan.input_column_ids.is_empty() {
        let unique = plan.input_column_ids.iter().collect::<BTreeSet<_>>();
        if unique.len() != plan.input_column_ids.len() {
            return unsupported("typed map input column IDs must be unique");
        }
    }
    let mut names = BTreeSet::new();
    for (program, column) in plan.projection.iter().zip(&plan.output_columns) {
        validate_bound_program(program, &plan.input_schema, &plan.input_column_ids)?;
        if column.name.trim().is_empty()
            || !names.insert(column.name.to_ascii_lowercase())
            || column.data_type != scalar_sql_type(program.root.result_type)?
            || column.nullable != program.root.nullable
        {
            return unsupported(
                "typed map output names, types or nullability differ from projections",
            );
        }
    }
    if let Some(predicate) = &plan.predicate {
        validate_bound_program(predicate, &plan.input_schema, &plan.input_column_ids)?;
        if predicate.root.result_type != RuntimeScalarTypeV1::Boolean {
            return unsupported("typed map WHERE must produce Boolean; only TRUE passes");
        }
    }
    if plan.global_group || !plan.group_key_column_ids.is_empty() {
        if plan.global_group && !plan.group_key_column_ids.is_empty() {
            return unsupported("global GROUP BY plan must not contain keyed grouping columns");
        }
        let mut unique = BTreeSet::new();
        for id in &plan.group_key_column_ids {
            let column = plan
                .input_schema
                .columns
                .iter()
                .enumerate()
                .find(|(index, column)| {
                    if plan.input_column_ids.is_empty() {
                        column.name == *id
                    } else {
                        plan.input_column_ids[*index] == *id
                    }
                })
                .map(|(_, column)| column)
                .ok_or_else(|| map_error("GROUP BY key is not in the input schema"))?;
            if !unique.insert(id) {
                return unsupported("invalid or duplicate GROUP BY key");
            }
            let _ = column;
        }
        validate_group_projection_columns(plan)?;
    }
    Ok(())
}

fn validate_bound_program(
    program: &TypedExprProgramV1,
    schema: &RelationSchema,
    input_column_ids: &[String],
) -> Result<(), ViewPlanError> {
    program
        .validate()
        .map_err(|error| map_error(error.to_string()))?;
    fn check(
        node: &TypedExprNodeV1,
        schema: &RelationSchema,
        input_column_ids: &[String],
    ) -> Result<(), ViewPlanError> {
        match &node.kind {
            TypedExprKindV1::Column { column_id } => {
                let column = schema
                    .columns
                    .iter()
                    .enumerate()
                    .find(|(index, column)| {
                        if input_column_ids.is_empty() {
                            column.name == *column_id
                        } else {
                            input_column_ids[*index] == *column_id
                        }
                    })
                    .map(|(_, column)| column)
                    .ok_or_else(|| {
                        map_error("typed map expression references an unbound input column")
                    })?;
                if column.data_type != scalar_sql_type(node.result_type)?
                    || column.nullable != node.nullable
                {
                    return unsupported(
                        "typed map expression column type differs from its input schema",
                    );
                }
            }
            TypedExprKindV1::Call { args, .. } | TypedExprKindV1::UdfCall { args, .. } => {
                for arg in args {
                    check(arg, schema, input_column_ids)?;
                }
            }
            TypedExprKindV1::Literal { .. } => {}
        }
        Ok(())
    }
    check(&program.root, schema, input_column_ids)
}

pub fn lower_supported_typed_map_sql_to_logical_plan(
    sql: &str,
    catalog: &VelorixRelationCatalogV1,
    output_schema: &RelationSchema,
) -> Result<VelorixLogicalViewPlanV1, ViewPlanError> {
    let plan = validate_supported_typed_map_sql(sql, catalog)?;
    finalize_logical_plan(logical_plan(sql, plan, output_schema)?)
}

fn logical_plan(
    sql: &str,
    mut plan: SupportedTypedMapPlanV1,
    output_schema: &RelationSchema,
) -> Result<VelorixLogicalViewPlanV1, ViewPlanError> {
    if output_schema.columns.len() != plan.output_columns.len()
        || !output_schema.primary_key.is_empty()
        || output_schema.relation_id.trim().is_empty()
        || output_schema.relation_name.trim().is_empty()
        || output_schema.relation_version.trim().is_empty()
        || output_schema.schema_fingerprint.trim().is_empty()
    {
        return unsupported(
            "typed map output must match inferred columns with an empty primary key",
        );
    }
    for (inferred, declared) in plan.output_columns.iter_mut().zip(&output_schema.columns) {
        if inferred.data_type != declared.data_type || inferred.nullable != declared.nullable {
            return unsupported("typed map output types differ from inferred projections");
        }
        // DataFusion supplies the public field name. SQL parser rendering can
        // differ for qualified expressions, while the projection stays bound
        // by position in the typed program.
        inferred.name.clone_from(&declared.name);
    }
    validate_supported_typed_map_plan(&plan)?;
    let input_relation = logical_relation_from_schema(&plan.input_schema);
    let output_relation = logical_relation_from_schema(output_schema);
    Ok(VelorixLogicalViewPlanV1 {
        plan_version: LOGICAL_VIEW_PLAN_VERSION_V2,
        plan_hash: None,
        view_sql: sql.into(),
        capability_version: LOGICAL_VIEW_PLAN_CAPABILITY_VERSION_V2.into(),
        key_semantics_version: INCREMENTAL_KEY_SEMANTICS_VERSION_V1.into(),
        bag_semantics_version: INCREMENTAL_BAG_SEMANTICS_VERSION_V1.into(),
        input_relations: vec![input_relation.clone()],
        output_relation: output_relation.clone(),
        nodes: vec![
            VelorixLogicalViewPlanNodeV1::RelationScan {
                node_id: "scan_input".into(),
                relation: input_relation,
            },
            VelorixLogicalViewPlanNodeV1::TypedMap {
                node_id: "typed_map".into(),
                input: "scan_input".into(),
                plan: Box::new(plan.clone()),
                output_schema: output_schema.clone(),
            },
            VelorixLogicalViewPlanNodeV1::Output {
                node_id: "output_materialized_view".into(),
                input: "typed_map".into(),
                relation: output_relation,
            },
        ],
        operator_dag_contract: empty_operator_dag_contract(),
        state_requirements: vec![LogicalPlanStateRequirementV1 {
            node_id: "typed_map".into(),
            state_kind: LogicalPlanStateKindV1::Projection,
            key_columns: Vec::new(),
            codec_version: LOGICAL_VIEW_STATE_CODEC_VERSION_V1.into(),
        }],
        output_codec_version: LOGICAL_VIEW_OUTPUT_CODEC_VERSION_V1.into(),
        execution_implementation: None,
        execution: VelorixLogicalViewExecutionV1::TypedMap {
            plan: Box::new(plan),
        },
    })
}

pub fn validate_typed_map_binding(logical: &VelorixLogicalViewPlanV1) -> Result<(), ViewPlanError> {
    let VelorixLogicalViewExecutionV1::TypedMap { plan } = &logical.execution else {
        if logical
            .nodes
            .iter()
            .any(|node| matches!(node, VelorixLogicalViewPlanNodeV1::TypedMap { .. }))
        {
            return invalid_logical_plan("typed map node requires matching execution");
        }
        return Ok(());
    };
    let output_schema = logical
        .nodes
        .iter()
        .find_map(|node| match node {
            VelorixLogicalViewPlanNodeV1::TypedMap { output_schema, .. } => Some(output_schema),
            _ => None,
        })
        .ok_or_else(|| map_error("typed map execution requires its logical node"))?;
    let query = parse_single_query(&logical.view_sql)?;
    if plan.output_order != output_order(&query, plan)?
        || plan.output_slice != output_slice(&query)?
    {
        return invalid_logical_plan("typed map ordering differs from SQL");
    }
    let expected = logical_plan(&logical.view_sql, *plan.clone(), output_schema)?;
    if logical.nodes != expected.nodes
        || logical.input_relations != expected.input_relations
        || logical.output_relation != expected.output_relation
        || logical.state_requirements != expected.state_requirements
    {
        return invalid_logical_plan("typed map nodes or bindings differ from execution contract");
    }
    Ok(())
}

// A nested source exposes names, but every expression remains bound to the
// original relation so the runtime continues to process a signed row bag.
struct MapSource {
    columns: Vec<(Ident, Expr)>,
    predicate: Option<TypedExprProgramV1>,
}

fn validate_typed_map_nested_source(
    query: &Query,
    catalog: &VelorixRelationCatalogV1,
) -> Result<SupportedTypedMapPlanV1, ViewPlanError> {
    let ctes = match &query.with {
        Some(with) if !with.recursive && !with.cte_tables.is_empty() => &with.cte_tables[..],
        Some(_) => return unsupported("typed map requires non-recursive CTEs"),
        None => &[],
    };
    for (index, cte) in ctes.iter().enumerate() {
        if !cte.alias.columns.is_empty()
            || cte.alias.at.is_some()
            || cte.from.is_some()
            || cte.materialized.is_some()
            || identifier_eq(&cte.alias.name.value, &catalog.relation_schema.relation_id)
            || ctes[..index]
                .iter()
                .any(|other| identifier_eq(&other.alias.name.value, &cte.alias.name.value))
        {
            return unsupported("typed map CTE names must be unique and unadorned");
        }
    }
    let mut used = vec![false; ctes.len()];
    let mut budget = ScalarExpressionBudget::default();
    let (source, output) =
        lower_map_query(query, catalog, ctes, ctes.len(), &mut used, 0, &mut budget)?;
    if used.iter().any(|used| !used) {
        return unsupported("typed map requires every CTE to belong to its single source chain");
    }
    let input_schema =
        catalog_input_relation_schema(catalog).map_err(|error| map_error(error.to_string()))?;
    let ids: Vec<_> = catalog
        .relation_schema
        .columns
        .iter()
        .filter(|column| column.column_id != catalog.relation_schema.weight_column_id)
        .map(|column| column.column_id.clone())
        .collect();
    let input_column_ids = if input_schema
        .columns
        .iter()
        .zip(&ids)
        .any(|(column, id)| column.name != *id)
    {
        ids
    } else {
        Vec::new()
    };
    let mut plan = SupportedTypedMapPlanV1 {
        output_slice: output_slice(query)?,
        output_order: Vec::new(),
        schema_version: 1,
        input_schema,
        projection: Vec::new(),
        output_columns: Vec::new(),
        predicate: source.predicate,
        global_group: false,
        group_key_column_ids: Vec::new(),
        input_column_ids,
    };
    for (name, expr) in output {
        push_projection(
            &mut plan,
            &expr,
            &name.value,
            catalog,
            &catalog.relation_schema.relation_id,
            false,
        )?;
    }
    plan.output_order = output_order(query, &plan)?;
    validate_supported_typed_map_plan(&plan)?;
    Ok(plan)
}

fn lower_map_query(
    query: &Query,
    catalog: &VelorixRelationCatalogV1,
    ctes: &[sqlparser::ast::Cte],
    visible: usize,
    used: &mut [bool],
    depth: usize,
    budget: &mut ScalarExpressionBudget,
) -> Result<(MapSource, Vec<(Ident, Expr)>), ViewPlanError> {
    let outer = depth == 0;
    if depth > 64 {
        return unsupported("typed map source nesting is too deep");
    }
    validate_query_level_clauses_with_options(query, outer, outer)?;
    if !outer && (query.with.is_some() || query.order_by.is_some()) {
        return unsupported("typed map nested source does not support WITH or ORDER BY");
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return unsupported("typed map nested source requires SELECT");
    };
    validate_plain_select_clauses(select)?;
    if select.distinct.is_some()
        || select.exclude.is_some()
        || !select.optimizer_hints.is_empty()
        || !group_by_is_empty(&select.group_by)
    {
        return unsupported("typed map nested source does not support DISTINCT or grouping");
    }
    let [from] = select.from.as_slice() else {
        return unsupported("typed map nested source requires exactly one relation");
    };
    if !from.joins.is_empty() {
        return unsupported("typed map nested source does not support joins");
    }
    let (mut source, alias) = match &from.relation {
        TableFactor::Table { name, alias, .. } => {
            if alias
                .as_ref()
                .is_some_and(|alias| !alias.columns.is_empty() || alias.at.is_some())
            {
                return unsupported("typed map table column aliases are unsupported");
            }
            let table = registered_table_ref(&from.relation, "typed map")?;
            let table_ident = name.0[0]
                .as_ident()
                .expect("registered table has a single identifier");
            let cte_index = ctes
                .iter()
                .position(|cte| map_ident_matches(table_ident, &cte.alias.name));
            let source = if let Some(index) = cte_index {
                if index >= visible || used[index] {
                    return unsupported(
                        "typed map CTE must reference an earlier source exactly once",
                    );
                }
                used[index] = true;
                let (source, columns) = lower_map_query(
                    &ctes[index].query,
                    catalog,
                    ctes,
                    index,
                    used,
                    depth + 1,
                    budget,
                )?;
                MapSource {
                    columns,
                    predicate: source.predicate,
                }
            } else {
                if table.name != catalog.relation_schema.relation_id {
                    return unsupported("typed map source must match its registered relation");
                }
                let input_columns: Vec<_> = catalog
                    .relation_schema
                    .columns
                    .iter()
                    .filter(|column| column.column_id != catalog.relation_schema.weight_column_id)
                    .collect();
                for column in &input_columns {
                    if input_columns
                        .iter()
                        .filter(|other| column_identifier_eq(other, &column.name))
                        .count()
                        != 1
                    {
                        return unsupported("typed map source column name is ambiguous against registered column IDs");
                    }
                }
                let columns = input_columns
                    .into_iter()
                    .map(|column| {
                        (
                            Ident::new(column.name.as_str()),
                            Expr::Identifier(Ident::new(column.name.as_str())),
                        )
                    })
                    .collect();
                MapSource {
                    columns,
                    predicate: None,
                }
            };
            (
                source,
                Some(
                    alias
                        .as_ref()
                        .map(|alias| alias.name.clone())
                        .unwrap_or_else(|| table_ident.clone()),
                ),
            )
        }
        TableFactor::Derived {
            lateral,
            subquery,
            alias,
            sample,
        } => {
            if *lateral
                || sample.is_some()
                || alias
                    .as_ref()
                    .is_some_and(|alias| !alias.columns.is_empty() || alias.at.is_some())
            {
                return unsupported(
                    "typed map derived source does not support lateral, samples or column aliases",
                );
            }
            let (source, columns) =
                lower_map_query(subquery, catalog, ctes, visible, used, depth + 1, budget)?;
            (
                MapSource {
                    columns,
                    predicate: source.predicate,
                },
                alias.as_ref().map(|alias| alias.name.clone()),
            )
        }
        _ => {
            return unsupported(
                "typed map source must be a registered table, CTE or derived SELECT",
            )
        }
    };
    if let Some(selection) = &select.selection {
        let selection = bind_map_expr(selection, &source.columns, alias.as_ref(), budget)?;
        let next = scalar_program(&selection, catalog, &catalog.relation_schema.relation_id)?;
        if next.root.result_type != RuntimeScalarTypeV1::Boolean {
            return unsupported("typed map WHERE must produce Boolean");
        }
        source.predicate = Some(if let Some(previous) = source.predicate.take() {
            let false_node = TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::Boolean,
                nullable: false,
                kind: TypedExprKindV1::Literal {
                    value: ScalarLiteralV1::Boolean(false),
                },
            };
            TypedExprProgramV1 {
                encoding_version: TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1,
                root: typed_stage_call(
                    BuiltinScalarFunctionV1::CaseBoolean,
                    vec![previous.root, next.root, false_node],
                )?,
            }
        } else {
            next
        });
    }
    let mut output = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::Wildcard(options)
                if options.opt_ilike.is_none()
                    && options.opt_exclude.is_none()
                    && options.opt_except.is_none()
                    && options.opt_replace.is_none()
                    && options.opt_rename.is_none()
                    && options.opt_alias.is_none() =>
            {
                for (name, expr) in &source.columns {
                    budget.charge(expr)?;
                    output.push((name.clone(), expr.clone()));
                }
            }
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                let bound = bind_map_expr(expr, &source.columns, alias.as_ref(), budget)?;
                let name = match item {
                    SelectItem::ExprWithAlias { alias, .. } => alias.clone(),
                    SelectItem::UnnamedExpr(Expr::Identifier(name)) => name.clone(),
                    SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts))
                        if !parts.is_empty() =>
                    {
                        parts.last().unwrap().clone()
                    }
                    _ => Ident::new(expr.to_string()),
                };
                output.push((name, bound));
            }
            _ => {
                return unsupported(
                    "typed map nested projection requires plain * or scalar expressions",
                )
            }
        }
    }
    if !outer {
        for (index, (name, expr)) in output.iter().enumerate() {
            if output[..index]
                .iter()
                .any(|(earlier, _)| identifier_eq(&earlier.value, &name.value))
            {
                return unsupported("typed map intermediate projection names must be unique");
            }
            scalar_program(expr, catalog, &catalog.relation_schema.relation_id)?;
        }
    }
    Ok((source, output))
}

fn map_ident_matches(reference: &Ident, output: &Ident) -> bool {
    if reference.quote_style.is_some() {
        reference.value == output.value
    } else if output.quote_style.is_some() {
        reference.value.to_ascii_lowercase() == output.value
    } else {
        identifier_eq(&reference.value, &output.value)
    }
}

pub struct ScalarExpressionBudget {
    typed_nodes: usize,
    nodes: usize,
    bytes: usize,
}

impl Default for ScalarExpressionBudget {
    fn default() -> Self {
        Self {
            nodes: crate::view_contract::MAX_SQL_TYPE_NODES,
            typed_nodes: crate::view_contract::MAX_SQL_TYPE_NODES,
            bytes: crate::resource_policy::QueryExecutionPolicyV1::default()
                .max_sql_bytes
                .unwrap_or(1024 * 1024),
        }
    }
}

impl ScalarExpressionBudget {
    pub(super) fn charge(&mut self, expr: &Expr) -> Result<(), ViewPlanError> {
        self.charge_weighted(expr, 1)
    }

    fn charge_weighted(&mut self, expr: &Expr, weight: usize) -> Result<(), ViewPlanError> {
        use sqlparser::ast::{Visit, Visitor};
        use std::fmt::Write;
        use std::ops::ControlFlow;

        struct Bytes(usize);
        impl std::fmt::Write for Bytes {
            fn write_str(&mut self, value: &str) -> std::fmt::Result {
                self.0 = self.0.checked_sub(value.len()).ok_or(std::fmt::Error)?;
                Ok(())
            }
        }
        struct Count {
            nodes: usize,
            bytes: usize,
            stack: Vec<(usize, Option<*const Expr>)>,
            byte_error: bool,
        }
        impl Visitor for Count {
            type Break = ();
            fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
                let (parent_weight, duplicated) = self.stack.last().copied().unwrap();
                let weight = if duplicated.is_some_and(|value| std::ptr::eq(value, expr)) {
                    let Some(weight) = parent_weight.checked_mul(2) else {
                        return ControlFlow::Break(());
                    };
                    weight
                } else {
                    parent_weight
                };
                let Some(nodes) = self.nodes.checked_sub(weight) else {
                    return ControlFlow::Break(());
                };
                self.nodes = nodes;
                let duplicate = if let Expr::Between { expr: value, .. } = expr {
                    let available = self.bytes / weight;
                    let mut bytes = Bytes(available);
                    if write!(&mut bytes, "{value}").is_err() {
                        self.byte_error = true;
                        return ControlFlow::Break(());
                    }
                    self.bytes -= (available - bytes.0) * weight;
                    Some(value.as_ref() as *const Expr)
                } else {
                    None
                };
                self.stack.push((weight, duplicate));
                ControlFlow::Continue(())
            }
            fn post_visit_expr(&mut self, _: &Expr) -> ControlFlow<()> {
                self.stack.pop();
                ControlFlow::Continue(())
            }
        }
        let available = self.bytes / weight;
        let mut bytes = Bytes(available);
        if write!(&mut bytes, "{expr}").is_err() {
            return unsupported("typed map nested expression byte budget exceeded");
        }
        let mut count = Count {
            nodes: self.nodes,
            bytes: self.bytes - (available - bytes.0) * weight,
            stack: vec![(weight, None)],
            byte_error: false,
        };
        if expr.visit(&mut count).is_break() {
            return unsupported(if count.byte_error {
                "typed map nested expression byte budget exceeded"
            } else {
                "typed map nested expression node budget exceeded"
            });
        }
        self.nodes = count.nodes;
        self.bytes = count.bytes;
        Ok(())
    }

    pub(super) fn charge_typed(&mut self, root: &TypedExprNodeV1) -> Result<(), ViewPlanError> {
        let mut remaining = self.typed_nodes;
        let mut pending = vec![root];
        while let Some(node) = pending.pop() {
            remaining = remaining
                .checked_sub(1)
                .ok_or_else(|| map_error("typed expression node budget exceeded"))?;
            match &node.kind {
                TypedExprKindV1::Call { args, .. } | TypedExprKindV1::UdfCall { args, .. } => {
                    if args.len() > remaining.saturating_sub(pending.len()) {
                        return unsupported("typed expression node budget exceeded");
                    }
                    pending.extend(args.iter().rev());
                }
                _ => {}
            }
        }
        self.typed_nodes = remaining;
        Ok(())
    }
}
fn map_expr_replacement<'a>(
    expr: &Expr,
    columns: &'a [(Ident, Expr)],
    alias: Option<&Ident>,
) -> Result<Option<&'a Expr>, ViewPlanError> {
    let name = match expr {
        Expr::Identifier(name) => name,
        Expr::CompoundIdentifier(parts)
            if parts.len() == 2
                && alias.is_some_and(|alias| map_ident_matches(&parts[0], alias)) =>
        {
            &parts[1]
        }
        Expr::CompoundIdentifier(_) => {
            return unsupported("typed map column qualifier does not match the source alias")
        }
        _ => return Ok(None),
    };
    let mut found = columns
        .iter()
        .filter(|(column, _)| map_ident_matches(name, column));
    let Some((_, replacement)) = found.next() else {
        return unsupported("typed map references a column outside its source projection");
    };
    if found.next().is_some() {
        return unsupported("typed map column reference is ambiguous");
    }
    Ok(Some(replacement))
}

fn bind_map_expr(
    expr: &Expr,
    columns: &[(Ident, Expr)],
    alias: Option<&Ident>,
    budget: &mut ScalarExpressionBudget,
) -> Result<Expr, ViewPlanError> {
    use sqlparser::ast::{Visit, VisitMut, Visitor, VisitorMut};
    use std::ops::ControlFlow;
    struct Preflight<'a> {
        columns: &'a [(Ident, Expr)],
        alias: Option<&'a Ident>,
        budget: &'a mut ScalarExpressionBudget,
        stack: Vec<(usize, Option<*const Expr>)>,
        error: Option<ViewPlanError>,
    }
    impl Visitor for Preflight<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.error = Some(map_error(
                "typed map scalar expressions cannot contain subqueries",
            ));
            ControlFlow::Break(())
        }
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            let (parent_weight, duplicated) = self.stack.last().copied().unwrap();
            let weight = if duplicated.is_some_and(|value| std::ptr::eq(value, expr)) {
                let Some(weight) = parent_weight.checked_mul(2) else {
                    self.error = Some(map_error(
                        "typed map nested expression node budget exceeded",
                    ));
                    return ControlFlow::Break(());
                };
                weight
            } else {
                parent_weight
            };
            let result =
                map_expr_replacement(expr, self.columns, self.alias).and_then(|replacement| {
                    match replacement {
                        Some(replacement) => self.budget.charge_weighted(replacement, weight),
                        None => Ok(()),
                    }
                });
            if let Err(error) = result {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
            let duplicate = match expr {
                Expr::Between { expr: value, .. } => Some(value.as_ref() as *const Expr),
                _ => None,
            };
            self.stack.push((weight, duplicate));
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, _: &Expr) -> ControlFlow<()> {
            self.stack.pop();
            ControlFlow::Continue(())
        }
    }
    struct Binder<'a> {
        columns: &'a [(Ident, Expr)],
        alias: Option<&'a Ident>,
        error: Option<ViewPlanError>,
    }
    impl VisitorMut for Binder<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
            self.error = Some(map_error(
                "typed map scalar expressions cannot contain subqueries",
            ));
            ControlFlow::Break(())
        }
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            match map_expr_replacement(expr, self.columns, self.alias) {
                Ok(Some(replacement)) => *expr = replacement.clone(),
                Ok(None) => {}
                Err(error) => {
                    self.error = Some(error);
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        }
    }
    budget.charge(expr)?;
    let mut preflight = Preflight {
        columns,
        alias,
        budget,
        stack: vec![(1, None)],
        error: None,
    };
    let _ = Visit::visit(expr, &mut preflight);
    if let Some(error) = preflight.error {
        return Err(error);
    }
    let mut result = expr.clone();
    let mut binder = Binder {
        columns,
        alias,
        error: None,
    };
    let _ = VisitMut::visit(&mut result, &mut binder);
    if let Some(error) = binder.error {
        return Err(error);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_order_keys_only_use_the_first_physical_column_comparison() {
        let key = |column: &str, descending| OutputSortKey {
            column: column.into(),
            descending,
            nulls_first: descending,
        };
        let keys = [key("v", true), key("V", false), key("v", false)];
        assert_eq!(
            distinct_order_keys(&keys).collect::<Vec<_>>(),
            [&keys[0], &keys[1]]
        );
    }

    #[test]
    fn shared_column_resolver_uses_existing_scalar_compiler_and_budget() {
        let query = parse_single_query("SELECT id + 1 FROM events").unwrap();
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("SELECT")
        };
        let [SelectItem::UnnamedExpr(expr)] = select.projection.as_slice() else {
            panic!("expression")
        };
        let expected =
            typed_expr_node_from_expr_in_context(expr, &catalog(), Some("events"), false)
                .unwrap()
                .expect("catalog scalar");
        let resolver = |expr: &Expr| match expr {
            Expr::Identifier(id) if id.value == "id" => Ok(TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::Int64,
                nullable: false,
                kind: TypedExprKindV1::Column {
                    column_id: "id".into(),
                },
            }),
            _ => unsupported("unbound test column"),
        };
        let actual = compile_typed_scalar_with_resolver(
            expr,
            &resolver,
            &mut ScalarExpressionBudget::default(),
        )
        .unwrap();
        assert_eq!(actual.root, expected);
        let missing = Expr::Identifier(Ident::new("missing"));
        assert!(matches!(
            compile_typed_scalar_with_resolver(
                &missing,
                &resolver,
                &mut ScalarExpressionBudget::default()
            ),
            Err(ViewPlanError::UnsupportedShape { .. })
        ));
        let mut exhausted = ScalarExpressionBudget {
            nodes: 0,
            typed_nodes: 100,
            bytes: 100,
        };
        assert!(matches!(
            compile_typed_scalar_with_resolver(expr, &resolver, &mut exhausted),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("budget")
        ));
        let non_column = |_: &Expr| {
            Ok(TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::Int64,
                nullable: false,
                kind: TypedExprKindV1::Literal {
                    value: ScalarLiteralV1::Int64(1),
                },
            })
        };
        assert!(matches!(
            compile_typed_scalar_with_resolver(
                &missing,
                &non_column,
                &mut ScalarExpressionBudget::default()
            ),
            Err(ViewPlanError::UnsupportedShape { .. })
        ));
    }

    #[test]
    fn source_free_string_length_has_int32_output() {
        for sql in [
            "SELECT length('')",
            "SELECT char_length('josé')",
            "SELECT character_length('a')",
        ] {
            let plan = validate_supported_constant_sql(sql).unwrap();
            assert_eq!(
                plan.output_columns[0].data_type,
                SqlDataType::Int32,
                "{sql}"
            );
            assert_eq!(
                plan.rows[0][0].root.result_type,
                RuntimeScalarTypeV1::Int32,
                "{sql}"
            );
        }
    }
    use crate::relation::{
        RelationOperationV1, RelationSemanticRoleV1, VelorixLogicalTypeV1, VelorixRelationSchemaV1,
        CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID,
    };

    fn catalog() -> VelorixRelationCatalogV1 {
        let columns = [
            (
                "id",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
            ),
            (
                "epoch_ns",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                true,
            ),
            (
                "metric",
                VelorixLogicalTypeV1::Float64,
                ArrowPhysicalTypeV1::Float64,
                true,
            ),
            (
                "weight",
                VelorixLogicalTypeV1::Int64,
                ArrowPhysicalTypeV1::Int64,
                false,
            ),
        ]
        .into_iter()
        .enumerate()
        .map(
            |(ordinal, (name, logical_type, physical_arrow_type, nullable))| RelationColumnV1 {
                column_id: name.into(),
                name: name.into(),
                ordinal: ordinal as u32,
                logical_type,
                physical_arrow_type,
                nullable,
                semantic_role: match name {
                    "id" => RelationSemanticRoleV1::PrimaryKey,
                    "weight" => RelationSemanticRoleV1::Weight,
                    _ => RelationSemanticRoleV1::Value,
                },
            },
        )
        .collect();
        VelorixRelationCatalogV1::from_relation_schema(
            VelorixRelationSchemaV1 {
                relation_id: "events".into(),
                relation_name: "events".into(),
                relation_version: "v1".into(),
                columns,
                primary_key_column_ids: vec!["id".into()],
                weight_column_id: "weight".into(),
                allowed_operations: vec![RelationOperationV1::Insert, RelationOperationV1::Delete],
                event_time_column_id: Some("epoch_ns".into()),
            },
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap()
    }

    #[test]
    fn nested_sources_bind_aliases_and_keep_original_input_columns() {
        let catalog = catalog();
        let identity = validate_supported_typed_map_sql(
            "WITH e AS (SELECT * FROM events) SELECT metric FROM e",
            &catalog,
        )
        .unwrap();
        let direct_identity =
            validate_supported_typed_map_sql("SELECT metric FROM events", &catalog).unwrap();
        assert_eq!(identity, direct_identity);
        let sql = "WITH a AS (SELECT metric AS m, metric AS again, id FROM events WHERE metric IS NOT NULL), b AS (SELECT m AS n, again FROM a WHERE m > 1.0) SELECT q.n AS value, q.again AS copy FROM (SELECT n, again FROM b WHERE n < 9.0) AS q WHERE q.n > 2.0";
        let plan = validate_supported_typed_map_sql(sql, &catalog).unwrap();
        let direct = validate_supported_typed_map_sql(
            "SELECT metric AS value, metric AS copy FROM events",
            &catalog,
        )
        .unwrap();
        assert_eq!(plan.projection, direct.projection);
        assert_eq!(plan.output_columns, direct.output_columns);
        assert!(matches!(
            &plan.predicate.as_ref().unwrap().root.kind,
            TypedExprKindV1::Call {
                function: BuiltinScalarFunctionV1::CaseBoolean,
                ..
            }
        ));
        validate_supported_typed_map_plan(&plan).unwrap();
    }

    #[test]
    fn nested_source_rejects_unrepresented_clauses_and_ambiguous_names() {
        let catalog = catalog();
        for sql in [
            "WITH c AS (SELECT DISTINCT id FROM events) SELECT id FROM c",
            "WITH c AS (SELECT id FROM events LIMIT 1) SELECT id FROM c",
            "WITH c AS (SELECT id FROM events GROUP BY id) SELECT id FROM c",
            "WITH c AS (SELECT id, unknown_scalar(id) AS unused FROM events) SELECT id FROM c",
            "WITH c AS (SELECT id, SUM(id) AS unused FROM events) SELECT id FROM c",
            "WITH c AS (SELECT id, ROW_NUMBER() OVER () AS unused FROM events) SELECT id FROM c",
            "WITH c AS (SELECT id AS x, epoch_ns AS x FROM events) SELECT x FROM c",
            "WITH c AS (SELECT id FROM events) SELECT epoch_ns FROM c",
            "WITH c AS (SELECT id FROM events) SELECT other.id FROM c",
            "WITH c AS (SELECT id FROM events ORDER BY id) SELECT id FROM c",
            "WITH c AS (SELECT id FROM events) SELECT id FROM c LIMIT 1",
            "WITH c AS (SELECT id FROM events) SELECT (SELECT id FROM events) FROM c",
            "WITH RECURSIVE c AS (SELECT id FROM events) SELECT id FROM c",
            "WITH unused AS (SELECT id FROM events), c AS (SELECT id FROM events) SELECT id FROM c",
            "WITH c AS (SELECT id FROM events JOIN events AS e ON events.id = e.id) SELECT id FROM c",
        ] {
            assert!(
                matches!(
                    validate_supported_typed_map_sql(sql, &catalog),
                    Err(ViewPlanError::UnsupportedShape { .. })
                ),
                "accepted {sql}"
            );
        }
    }

    #[test]
    fn nested_source_preserves_registered_column_ids() {
        let mut schema = catalog().relation_schema;
        schema.primary_key_column_ids.clear();
        schema.columns[0].semantic_role = RelationSemanticRoleV1::Value;
        schema.columns[2].column_id = "metric_internal".into();
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            schema,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        let plan = validate_supported_typed_map_sql(
            "WITH c AS (SELECT metric AS m FROM events) SELECT m FROM c",
            &catalog,
        )
        .unwrap();
        assert!(matches!(
            &plan.projection[0].root.kind,
            TypedExprKindV1::Column { column_id } if column_id == "metric_internal"
        ));
        assert!(plan.output_columns[0].nullable);
        let computed = validate_supported_typed_map_sql(
            "WITH c AS (SELECT metric + 1.0 AS m FROM events) SELECT m FROM c",
            &catalog,
        )
        .unwrap();
        let direct =
            validate_supported_typed_map_sql("SELECT metric + 1.0 AS m FROM events", &catalog)
                .unwrap();
        assert_eq!(computed.projection, direct.projection);
        assert_eq!(computed.input_column_ids, direct.input_column_ids);
        assert!(computed.output_columns[0].nullable);
    }

    #[test]
    fn nested_computed_columns_preserve_binding_and_nullability() {
        let catalog = catalog();
        let formerly_rejected = validate_supported_typed_map_sql(
            "WITH c AS (SELECT id + 1 AS id FROM events) SELECT id FROM c",
            &catalog,
        )
        .unwrap();
        let direct_id =
            validate_supported_typed_map_sql("SELECT id + 1 AS id FROM events", &catalog).unwrap();
        assert_eq!(formerly_rejected.projection, direct_id.projection);
        let nested = validate_supported_typed_map_sql(
            "WITH c AS (SELECT id + 1 AS id, epoch_ns + 1 AS n FROM events), d AS (SELECT id + 2 AS id, n + 2 AS n FROM c) SELECT id, n FROM (SELECT id, n FROM d) AS q",
            &catalog,
        )
        .unwrap();
        let direct = validate_supported_typed_map_sql(
            "SELECT (id + 1) + 2 AS id, (epoch_ns + 1) + 2 AS n FROM events",
            &catalog,
        )
        .unwrap();
        assert_eq!(nested.projection, direct.projection);
        assert_eq!(nested.output_columns, direct.output_columns);
        assert!(!nested.output_columns[0].nullable);
        assert!(nested.output_columns[1].nullable);
        let quoted = validate_supported_typed_map_sql(
            "WITH c AS (SELECT id + 1 AS \"MiX\" FROM events) SELECT \"MiX\" FROM c",
            &catalog,
        )
        .unwrap();
        assert_eq!(quoted.output_columns[0].name, "MiX");
        assert!(matches!(
            validate_supported_typed_map_sql(
                "WITH c AS (SELECT id + 1 AS \"MiX\" FROM events) SELECT mix FROM c",
                &catalog,
            ),
            Err(ViewPlanError::UnsupportedShape { .. })
        ));
    }

    #[test]
    fn scalar_budget_counts_generated_numeric_widening() {
        let query = parse_single_query("SELECT length('abc') + 1").unwrap();
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT")
        };
        let SelectItem::UnnamedExpr(expr) = &select.projection[0] else {
            panic!("expected expression")
        };
        let mut tiny = ScalarExpressionBudget {
            nodes: 100,
            typed_nodes: 4,
            bytes: 1_000_000,
        };
        assert!(compile_source_free_scalar(expr, &mut tiny)
            .unwrap_err()
            .to_string()
            .contains("node budget"));
        let mut exact = ScalarExpressionBudget {
            nodes: 100,
            typed_nodes: 5,
            bytes: 1_000_000,
        };
        let program = compile_source_free_scalar(expr, &mut exact).unwrap();
        assert_eq!(program.root.result_type, RuntimeScalarTypeV1::Int64);
        assert_eq!(exact.typed_nodes, 0);
    }

    #[test]
    fn scalar_budget_counts_udf_argument_widening() {
        let query = parse_single_query("SELECT vx_sign(length('abc'))").unwrap();
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT")
        };
        let SelectItem::UnnamedExpr(expr) = &select.projection[0] else {
            panic!("expected expression")
        };
        let mut tiny = ScalarExpressionBudget {
            nodes: 100,
            typed_nodes: 3,
            bytes: 1_000_000,
        };
        assert!(compile_source_free_scalar(expr, &mut tiny)
            .unwrap_err()
            .to_string()
            .contains("node budget"));
        let mut exact = ScalarExpressionBudget {
            nodes: 100,
            typed_nodes: 4,
            bytes: 1_000_000,
        };
        let result = compile_source_free_scalar(expr, &mut exact).unwrap();
        assert_eq!(result.root.result_type, RuntimeScalarTypeV1::Int64);
        assert_eq!(exact.typed_nodes, 0);
    }

    #[test]
    fn nested_typed_null_casts_bind_relations_and_obey_budget() {
        let sql = "SELECT COALESCE(CAST(epoch_ns AS BIGINT), CAST(NULL AS BIGINT), 1) AS result FROM events";
        let plan = validate_supported_typed_map_sql(sql, &catalog()).unwrap();
        assert_eq!(
            plan.projection[0].root.result_type,
            RuntimeScalarTypeV1::Int64
        );
        assert!(!plan.projection[0].root.nullable);
        plan.projection[0].validate().unwrap();
        let query = parse_single_query("SELECT COALESCE(CAST(NULL AS BIGINT), 1)").unwrap();
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT")
        };
        let SelectItem::UnnamedExpr(expr) = &select.projection[0] else {
            panic!("expected scalar")
        };
        let mut tiny = ScalarExpressionBudget {
            nodes: 100,
            typed_nodes: 2,
            bytes: 1_000_000,
        };
        assert!(compile_source_free_scalar(expr, &mut tiny)
            .unwrap_err()
            .to_string()
            .contains("node budget"));
        let mut exact = ScalarExpressionBudget {
            nodes: 100,
            typed_nodes: 3,
            bytes: 1_000_000,
        };
        assert!(compile_source_free_scalar(expr, &mut exact).is_ok());
        assert_eq!(exact.typed_nodes, 0);
    }

    #[test]
    fn relation_bound_scalar_budget_counts_widened_typed_nodes() {
        fn expression(count: usize) -> Expr {
            let mut layer = vec!["vx_sign(length(CAST(id AS VARCHAR)))".to_string(); count];
            while layer.len() > 1 {
                layer = layer
                    .chunks(8)
                    .map(|group| {
                        if group.len() == 1 {
                            group[0].clone()
                        } else {
                            format!("coalesce({})", group.join(","))
                        }
                    })
                    .collect();
            }
            let query = parse_single_query(&format!("SELECT {} FROM events", layer[0])).unwrap();
            let SetExpr::Select(select) = *query.body else {
                panic!("expected SELECT")
            };
            let SelectItem::UnnamedExpr(expr) = &select.projection[0] else {
                panic!("expected scalar")
            };
            expr.clone()
        }
        let catalog = catalog();
        assert!(
            typed_expr_node_from_expr_in_context(&expression(780), &catalog, None, false)
                .unwrap()
                .is_some()
        );
        let error = typed_expr_node_from_expr_in_context(&expression(800), &catalog, None, false)
            .unwrap_err();
        assert!(error.to_string().contains("node budget"), "{error}");
    }

    #[test]
    fn scalar_budget_counts_generated_truth_nodes_across_programs() {
        let query = parse_single_query("SELECT TRUE IS NOT FALSE").unwrap();
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT")
        };
        let SelectItem::UnnamedExpr(expr) = &select.projection[0] else {
            panic!("expected expression")
        };
        let mut tiny = ScalarExpressionBudget {
            nodes: 2,
            bytes: 1_000_000,
            typed_nodes: 2,
        };
        let error = compile_source_free_scalar(expr, &mut tiny).unwrap_err();
        assert!(error.to_string().contains("node budget"), "{error}");
        let mut budget = ScalarExpressionBudget::default();
        for _ in 0..819 {
            compile_source_free_scalar(expr, &mut budget).unwrap();
        }
        let error = compile_source_free_scalar(expr, &mut budget).unwrap_err();
        assert!(error.to_string().contains("node budget"), "{error}");
    }

    #[test]
    fn scalar_budget_does_not_duplicate_unrelated_literal_bytes() {
        for length in [8, 525_000] {
            let value = "x".repeat(length);
            let sql = format!("SELECT (1 BETWEEN 0 AND 2) AND ('{value}' = 'a')");
            let query = parse_single_query(&sql).unwrap();
            let SetExpr::Select(select) = query.body.as_ref() else {
                panic!("expected SELECT")
            };
            let SelectItem::UnnamedExpr(expr) = &select.projection[0] else {
                panic!("expected expression")
            };
            compile_source_free_scalar(expr, &mut ScalarExpressionBudget::default()).unwrap();
        }
    }

    #[test]
    fn source_free_scalar_uses_typed_compiler_without_column_bindings() {
        let query = parse_single_query("SELECT 7, lower('Ab'), NULL, missing, t.missing, random()")
            .unwrap();
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT");
        };
        let expressions = select
            .projection
            .iter()
            .map(|item| match item {
                SelectItem::UnnamedExpr(expr) => expr,
                _ => panic!("expected scalar expression"),
            })
            .collect::<Vec<_>>();
        let mut budget = ScalarExpressionBudget::default();
        let literal = compile_source_free_scalar(expressions[0], &mut budget).unwrap();
        assert_eq!(literal.root.result_type, RuntimeScalarTypeV1::Int64);
        assert!(!literal.root.nullable);
        let function = compile_source_free_scalar(expressions[1], &mut budget).unwrap();
        assert_eq!(function.root.result_type, RuntimeScalarTypeV1::Utf8);
        assert!(!function.root.nullable);
        let null = compile_source_free_scalar(expressions[2], &mut budget).unwrap();
        assert!(null.root.nullable);
        assert!(matches!(
            null.root.kind,
            TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Null { .. }
            }
        ));
        for expression in &expressions[3..] {
            assert!(matches!(
                compile_source_free_scalar(expression, &mut budget),
                Err(ViewPlanError::UnsupportedShape { .. })
            ));
        }
    }

    #[test]
    fn scalar_expansion_budget_is_cumulative_and_precedes_lowering() {
        let parse_expr = |sql: &str| {
            let query = parse_single_query(sql).unwrap();
            let SetExpr::Select(select) = query.body.as_ref() else {
                panic!("expected SELECT");
            };
            let [SelectItem::UnnamedExpr(expr)] = select.projection.as_slice() else {
                panic!("expected expression");
            };
            expr.clone()
        };
        let integer_case = parse_expr("SELECT CASE WHEN 1 BETWEEN 0 AND 2 THEN 1 ELSE 0 END");
        let error =
            compile_source_free_scalar(&integer_case, &mut ScalarExpressionBudget::default())
                .expect_err("integer-only CASE must remain outside the typed scalar contract");
        assert!(
            matches!(error, ViewPlanError::UnsupportedShape { ref reason } if reason == "expression is outside the typed scalar contract"),
            "unexpected integer CASE rejection: {error}"
        );
        let valid = parse_expr("SELECT CASE WHEN 1 BETWEEN 0 AND 2 THEN 1.0 ELSE 0.0 END");
        let mut budget = ScalarExpressionBudget {
            nodes: 40,
            typed_nodes: 40,
            bytes: 1_000_000,
        };
        compile_source_free_scalar(&valid, &mut budget)
            .expect("Float64 CASE over Int64 BETWEEN should compile within budget");
        let mut count = 1;
        loop {
            match compile_source_free_scalar(&valid, &mut budget) {
                Ok(_) => {
                    count += 1;
                    assert!(count < 40, "budget never exhausted");
                }
                Err(ViewPlanError::UnsupportedShape { reason })
                    if reason.contains("node budget") =>
                {
                    break
                }
                Err(error) => panic!("unexpected compilation failure: {error}"),
            }
        }
        assert!(count > 1);

        let mut expanded = "1".to_string();
        for _ in 0..12 {
            expanded = format!("CASE WHEN ({expanded}) BETWEEN 0 AND 2 THEN 1 ELSE 0 END");
        }
        let error = parse_single_query(&format!("SELECT {expanded}")).unwrap_err();
        assert!(error.to_string().contains("node budget"), "{error}");

        let projections = (0..3000)
            .map(|i| format!("1 + 1 AS c{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let error = parse_single_query(&format!("SELECT {projections}")).unwrap_err();
        assert!(error.to_string().contains("node budget"), "{error}");
        let sql = format!("SELECT {projections} FROM events");
        let error = validate_supported_typed_map_sql(&sql, &catalog()).unwrap_err();
        assert!(error.to_string().contains("node budget"), "{error}");
        let error = validate_supported_filter_project_sql(&sql, &catalog()).unwrap_err();
        assert!(error.to_string().contains("node budget"), "{error}");
        let union = format!("{sql} UNION ALL SELECT 1 FROM events");
        let error = validate_supported_union_all_sql(&union, &[catalog()]).unwrap_err();
        assert!(error.to_string().contains("node budget"), "{error}");
    }

    #[test]
    fn nested_computed_expansion_obeys_node_and_byte_budgets() {
        fn doubling(stages: usize) -> String {
            let mut ctes = vec!["c0 AS (SELECT id AS x FROM events)".to_string()];
            for index in 1..=stages {
                ctes.push(format!(
                    "c{index} AS (SELECT x + x AS x FROM c{})",
                    index - 1
                ));
            }
            format!("WITH {} SELECT x FROM c{stages}", ctes.join(", "))
        }
        let catalog = catalog();
        assert!(validate_supported_typed_map_sql(&doubling(4), &catalog).is_ok());
        let error = validate_supported_typed_map_sql(&doubling(18), &catalog).unwrap_err();
        assert!(error.to_string().contains("budget"), "{error}");

        let literal = "x".repeat(220_000);
        let sql = format!("WITH c0 AS (SELECT '{literal}' AS x FROM events), c1 AS (SELECT x || x AS x FROM c0), c2 AS (SELECT x || x AS x FROM c1) SELECT x FROM c2");
        let error = validate_supported_typed_map_sql(&sql, &catalog).unwrap_err();
        assert!(error.to_string().contains("budget"), "{error}");
    }

    #[test]
    fn between_alias_expansion_is_charged_before_binding() {
        fn projection(sql: &str) -> Expr {
            let query = parse_single_query(sql).unwrap();
            let SetExpr::Select(select) = query.body.as_ref() else {
                panic!("expected SELECT");
            };
            let [SelectItem::UnnamedExpr(expr)] = select.projection.as_slice() else {
                panic!("expected one expression");
            };
            expr.clone()
        }
        fn typed_nodes(node: &TypedExprNodeV1) -> usize {
            1 + match &node.kind {
                TypedExprKindV1::Call { args, .. } | TypedExprKindV1::UdfCall { args, .. } => {
                    args.iter().map(typed_nodes).sum()
                }
                _ => 0,
            }
        }
        let replacement = projection("SELECT metric + 1.0 + 2.0 + 3.0 + 4.0 FROM events");
        let columns = vec![(Ident::new("x"), replacement.clone())];
        let alias = Ident::new("c");
        let mut nested = "x".to_string();
        for _ in 0..4 {
            nested = format!("CASE WHEN ({nested}) BETWEEN 0.0 AND 100.0 THEN 1.0 ELSE 0.0 END");
        }
        let expr = projection(&format!("SELECT {nested} FROM c"));
        let budget = || ScalarExpressionBudget {
            nodes: 100_000,
            typed_nodes: 100_000,
            bytes: 1_000_000,
        };

        let mut one = budget();
        one.charge(&replacement).unwrap();
        let mut eight = budget();
        eight.charge_weighted(&replacement, 8).unwrap();
        assert_eq!(100_000 - eight.nodes, 8 * (100_000 - one.nodes));
        assert_eq!(1_000_000 - eight.bytes, 8 * (1_000_000 - one.bytes));

        let mut weak = budget();
        weak.charge(&expr).unwrap();
        weak.charge(&replacement).unwrap();
        let weak_nodes = 100_000 - weak.nodes;
        let mut generous = budget();
        let bound = bind_map_expr(&expr, &columns, Some(&alias), &mut generous).unwrap();
        let mut full = budget();
        full.charge(&bound).unwrap();
        let bound_nodes = 100_000 - full.nodes;
        assert!(100_000 - generous.nodes >= bound_nodes);
        let program = scalar_program(&bound, &catalog(), "events").unwrap();
        assert_eq!(program.root.result_type, RuntimeScalarTypeV1::Float64);
        assert!(typed_nodes(&program.root) > weak_nodes);

        let mut limited = ScalarExpressionBudget {
            nodes: bound_nodes - 1,
            typed_nodes: bound_nodes - 1,
            bytes: 1_000_000,
        };
        let error = bind_map_expr(&expr, &columns, Some(&alias), &mut limited).unwrap_err();
        assert!(error.to_string().contains("node budget"), "{error}");

        let sql = "WITH c AS (SELECT metric + 1.0 AS x FROM events) SELECT CASE WHEN x BETWEEN 0.0 AND 5.0 THEN 1.0 ELSE 0.0 END AS value FROM c";
        assert!(validate_supported_typed_map_sql(sql, &catalog()).is_ok());
    }

    #[test]
    fn wildcard_where_and_key_free_projection_preserve_declared_types() {
        let catalog = catalog();
        let plan = validate_supported_typed_map_sql(
            "SELECT * FROM events WHERE epoch_ns IS NOT NULL AND metric IS NOT NULL",
            &catalog,
        )
        .unwrap();
        assert_eq!(
            plan.output_columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            ["id", "epoch_ns", "metric"]
        );
        assert_eq!(plan.output_columns[1].data_type, SqlDataType::Int64);
        let plan = validate_supported_typed_map_sql("SELECT to_timestamp(epoch_ns / 1e9) AS instant, metric AS value FROM events WHERE metric > 2.5 OR metric IS NULL", &catalog).unwrap();
        assert_eq!(plan.output_columns.len(), 2);
        assert_eq!(
            plan.predicate.as_ref().unwrap().root.result_type,
            RuntimeScalarTypeV1::Boolean
        );
        assert!(plan.output_columns.iter().all(|column| column.nullable));
        let restored = serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
        assert_eq!(plan, restored);
        validate_supported_typed_map_plan(&restored).unwrap();
    }

    #[test]
    fn ordered_pages_match_stable_oracle_across_empty_and_split_batches() {
        use arrow::{
            array::{Int64Array, StringArray},
            record_batch::RecordBatch,
        };
        let values = (0..2049i64)
            .map(|i| (i % 13 != 0).then_some(i * 37 % 23))
            .collect::<Vec<_>>();
        let labels = (0..values.len())
            .map(|i| format!("item-{i}"))
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_from_iter(vec![
            (
                "metric",
                std::sync::Arc::new(Int64Array::from(values.clone())) as arrow::array::ArrayRef,
            ),
            (
                "label",
                std::sync::Arc::new(StringArray::from_iter_values(&labels))
                    as arrow::array::ArrayRef,
            ),
        ])
        .unwrap();
        let split = [
            batch.slice(0, 0),
            batch.slice(0, 33),
            batch.slice(33, 0),
            batch.slice(33, 2016),
            batch.slice(2049, 0),
        ];
        for descending in [true, false] {
            for nulls_first in [true, false] {
                let keys = [OutputSortKey {
                    column: "metric".into(),
                    descending,
                    nulls_first,
                }];
                let mut oracle = (0..values.len()).collect::<Vec<_>>();
                oracle.sort_by_key(|&i| {
                    let value = values[i].unwrap_or(0);
                    (
                        values[i].is_some() == nulls_first,
                        if descending { -value } else { value },
                    )
                });
                for range in [
                    0..1,
                    1..8,
                    30..55,
                    512..713,
                    2046..2049,
                    2049..2049,
                    0..2049,
                ] {
                    for input in [split.as_slice(), std::slice::from_ref(&batch)] {
                        let page = ordered_output_page(input, &keys, range.clone()).unwrap();
                        let payload = page
                            .column(1)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .unwrap();
                        assert_eq!(page.num_rows(), range.len());
                        for (row, &original) in oracle[range.clone()].iter().enumerate() {
                            assert_eq!(payload.value(row), labels[original]);
                        }
                    }
                }
                assert!(matches!(
                    ordered_output_page(&split, &keys, 2048..2050),
                    Err(arrow::error::ArrowError::InvalidArgumentError(ref msg)) if msg.contains("invalid ordered output page")
                ));
            }
        }
    }

    #[test]
    fn ordered_map_bounds_are_checked_and_bound_to_outer_sql() {
        let sql = "SELECT metric FROM events ORDER BY 1 LIMIT 3 OFFSET 2";
        let plan = validate_supported_typed_map_sql(sql, &catalog()).unwrap();
        assert_eq!(plan.output_slice, Some((2, 5)));
        let output = RelationSchema {
            relation_id: "result".into(),
            relation_name: "result".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"bounded-map"),
            columns: plan.output_columns.clone(),
            primary_key: vec![],
        };
        let mut logical = logical_plan(sql, plan, &output).unwrap();
        validate_typed_map_binding(&logical).unwrap();
        logical.view_sql = sql.replace("OFFSET 2", "OFFSET 3");
        assert!(matches!(
            validate_typed_map_binding(&logical),
            Err(ViewPlanError::InvalidLogicalPlan { .. })
        ));
        let fetch = validate_supported_typed_map_sql(
            "SELECT metric FROM events ORDER BY metric FETCH FIRST 3 ROWS ONLY",
            &catalog(),
        )
        .unwrap();
        assert_eq!(fetch.output_slice, Some((0, 3)));
        for invalid in [
            "SELECT metric FROM events ORDER BY metric LIMIT 18446744073709551615 OFFSET 1",
            "SELECT metric FROM events ORDER BY metric LIMIT -1",
            "SELECT metric FROM events ORDER BY metric FETCH FIRST 2 ROWS WITH TIES",
            "SELECT metric FROM (SELECT metric FROM events ORDER BY metric LIMIT 1) AS t",
        ] {
            assert!(
                matches!(
                    validate_supported_typed_map_sql(invalid, &catalog()),
                    Err(ViewPlanError::UnsupportedShape { .. })
                ),
                "{invalid}"
            );
        }
    }

    #[test]
    fn hidden_order_key_requires_a_bound_single_value() {
        let plan = |sql: &str| validate_supported_typed_map_sql(sql, &catalog());
        assert!(
            plan("SELECT id FROM events WHERE epoch_ns = 2 ORDER BY epoch_ns")
                .unwrap()
                .output_order
                .is_empty()
        );
        let mixed =
            plan("SELECT id FROM events WHERE 2 = epoch_ns AND id > 0 ORDER BY epoch_ns, id DESC")
                .unwrap();
        assert_eq!(mixed.output_order.len(), 1);
        assert!(mixed.output_order[0].descending);
        let shadow =
            plan("SELECT id AS epoch_ns FROM events WHERE epoch_ns = 2 ORDER BY epoch_ns").unwrap();
        assert_eq!(shadow.output_order.len(), 1);
        for predicate in [
            "epoch_ns > 2",
            "epoch_ns = 2 OR id = 3",
            "epoch_ns = id",
            "id = 2",
        ] {
            assert!(matches!(
                plan(&format!(
                    "SELECT id FROM events WHERE {predicate} ORDER BY epoch_ns"
                )),
                Err(ViewPlanError::UnsupportedShape { .. })
            ));
        }
    }

    #[test]
    fn output_order_is_attested_and_independent_of_projection_order() {
        let sql = "SELECT id, metric AS score FROM events ORDER BY score DESC NULLS LAST, 1";
        let plan = validate_supported_typed_map_sql(sql, &catalog()).unwrap();
        assert_eq!(
            plan.output_order,
            vec![
                OutputSortKey {
                    column: "score".into(),
                    descending: true,
                    nulls_first: false
                },
                OutputSortKey {
                    column: "id".into(),
                    descending: false,
                    nulls_first: false
                },
            ]
        );
        let output = RelationSchema {
            relation_id: "result".into(),
            relation_name: "result".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"ordered-map"),
            columns: plan.output_columns.clone(),
            primary_key: vec![],
        };
        let mut logical = logical_plan(sql, plan, &output).unwrap();
        validate_typed_map_binding(&logical).unwrap();
        let VelorixLogicalViewExecutionV1::TypedMap { plan } = &mut logical.execution else {
            unreachable!()
        };
        plan.output_order[0].nulls_first = true;
        assert!(matches!(
            validate_typed_map_binding(&logical),
            Err(ViewPlanError::InvalidLogicalPlan { .. })
        ));
    }

    #[test]
    fn scalar_only_admission_rejects_unimplemented_shapes() {
        for sql in [
            "SELECT SUM(metric) AS total FROM events",
            "SELECT round(metric) OVER () AS total FROM events",
            "SELECT round(DISTINCT metric) AS total FROM events",
            "SELECT metric FROM events WHERE metric",
            "SELECT DISTINCT metric FROM events",
            "SELECT metric FROM events ORDER BY missing",
            "SELECT metric FROM events ORDER BY 0",
            "SELECT metric FROM events ORDER BY 2",
            "SELECT metric FROM events LIMIT 1",
            "SELECT metric FROM events OFFSET 1",
            "SELECT metric FROM events FETCH FIRST 1 ROW ONLY",
            "SELECT metric FROM events FOR UPDATE",
            "SELECT metric FROM events HAVING TRUE",
            "SELECT metric FROM events QUALIFY TRUE",
            "SELECT metric FROM events AS e(x)",
            "WITH e AS (SELECT * FROM events LIMIT 1) SELECT metric FROM e",
            "SELECT a.metric FROM events a JOIN events b ON a.id = b.id",
            "SELECT weight FROM events",
            "SELECT metric AS result, metric AS result FROM events",
        ] {
            assert!(
                validate_supported_typed_map_sql(sql, &catalog()).is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn grouped_scalar_projection_binds_output_to_all_group_keys() {
        let catalog = catalog();
        let sql = "SELECT id + epoch_ns AS combined FROM events GROUP BY id, epoch_ns";
        let plan = validate_supported_typed_map_sql(sql, &catalog).unwrap();
        assert_eq!(plan.group_key_column_ids, ["id", "epoch_ns"]);
        assert_eq!(plan.output_columns.len(), 1);
        assert_eq!(plan.output_columns[0].name, "combined");
        assert_eq!(plan.output_columns[0].data_type, SqlDataType::Int64);
        assert!(plan.output_columns[0].nullable);
        validate_supported_typed_map_plan(&plan).unwrap();

        let not_grouped = "SELECT id + epoch_ns AS combined FROM events GROUP BY id";
        assert!(matches!(
            validate_supported_typed_map_sql(not_grouped, &catalog),
            Err(ViewPlanError::UnsupportedShape { .. })
        ));
    }

    #[test]
    fn global_grouping_is_admitted_as_a_distinct_constant_group() {
        let sql = "SELECT 1 FROM events GROUP BY ()";
        let catalog = catalog();
        let plan = validate_supported_typed_map_sql(sql, &catalog).unwrap();
        assert!(plan.global_group);
        assert!(plan.group_key_column_ids.is_empty());

        let output = RelationSchema {
            relation_id: "global_group_output".into(),
            relation_name: "global_group_output".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"global-group-output"),
            columns: vec![ColumnSchema {
                name: "1".into(),
                data_type: SqlDataType::Int64,
                nullable: false,
            }],
            primary_key: Vec::new(),
        };
        let logical =
            lower_supported_sql_to_logical_plan(sql, std::slice::from_ref(&catalog), &output)
                .unwrap();
        let VelorixLogicalViewExecutionV1::TypedMap { plan } = logical.execution else {
            panic!("GROUP BY () should use the typed-map state path");
        };
        assert!(plan.global_group);
        assert!(matches!(
            validate_supported_typed_map_sql("SELECT id FROM events GROUP BY ()", &catalog),
            Err(ViewPlanError::UnsupportedShape { .. })
        ));
        assert!(matches!(
            validate_supported_typed_map_sql("SELECT 1 FROM events GROUP BY (), id", &catalog),
            Err(ViewPlanError::UnsupportedShape { .. })
        ));
        assert!(matches!(
            lower_supported_sql_to_logical_plan(
                "SELECT COUNT(*) AS total FROM events GROUP BY ()",
                &[catalog],
                &output,
            ),
            Err(ViewPlanError::UnsupportedShape { .. } | ViewPlanError::InvalidLogicalPlan { .. })
        ));
    }

    #[test]
    fn grouped_key_binding_uses_relation_ids_when_names_differ() {
        let mut schema = catalog().relation_schema;
        let ids = ["id_key", "event_clock", "measurement", "diff_weight"];
        for (column, id) in schema.columns.iter_mut().zip(ids) {
            column.column_id = id.into();
        }
        schema.primary_key_column_ids = vec!["id_key".into()];
        schema.weight_column_id = "diff_weight".into();
        schema.event_time_column_id = Some("event_clock".into());
        let catalog = VelorixRelationCatalogV1::from_relation_schema(
            schema,
            CATALOG_GENERIC_INCREMENTAL_ADAPTER_ID.into(),
        )
        .unwrap();
        let plan = validate_supported_typed_map_sql(
            "SELECT id + epoch_ns AS combined FROM events GROUP BY id, epoch_ns",
            &catalog,
        )
        .unwrap();
        assert_eq!(plan.group_key_column_ids, ["id_key", "event_clock"]);
        assert_eq!(
            plan.input_column_ids,
            ["id_key", "event_clock", "measurement"]
        );
        validate_supported_typed_map_plan(&plan).unwrap();
    }

    #[test]
    fn logical_binding_rejects_tampered_bag_schema_and_predicate() {
        let catalog = catalog();
        let sql = "SELECT metric FROM events WHERE metric IS NOT NULL";
        let plan = validate_supported_typed_map_sql(sql, &catalog).unwrap();
        let output = RelationSchema {
            relation_id: "result".into(),
            relation_name: "result".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"typed-map-test"),
            columns: plan.output_columns.clone(),
            primary_key: Vec::new(),
        };
        let logical = logical_plan(sql, plan.clone(), &output).unwrap();
        validate_typed_map_binding(&logical).unwrap();
        let mut keyed = output;
        keyed.primary_key = vec!["metric".into()];
        assert!(matches!(
            logical_plan(sql, plan.clone(), &keyed),
            Err(ViewPlanError::UnsupportedShape { .. } | ViewPlanError::InvalidLogicalPlan { .. })
        ));
        let mut invalid = plan;
        invalid.predicate = Some(invalid.projection[0].clone());
        assert!(matches!(
            validate_supported_typed_map_plan(&invalid),
            Err(ViewPlanError::UnsupportedShape { .. })
        ));
    }

    #[test]
    fn central_validation_rejects_matching_malformed_node_and_execution() {
        let sql = "SELECT metric FROM events WHERE metric IS NOT NULL";
        let supported = validate_supported_typed_map_sql(sql, &catalog()).unwrap();
        let output = RelationSchema {
            relation_id: "result".into(),
            relation_name: "result".into(),
            relation_version: "v1".into(),
            schema_fingerprint: stable_bytes_hash(b"typed-map-test"),
            columns: supported.output_columns.clone(),
            primary_key: Vec::new(),
        };
        let logical = logical_plan(sql, supported.clone(), &output).unwrap();
        for corruption in 0..4 {
            let mut malformed = supported.clone();
            match corruption {
                0 => malformed.schema_version = 99,
                1 => {
                    malformed.projection[0].root.kind = TypedExprKindV1::Column {
                        column_id: "missing".into(),
                    }
                }
                2 => {
                    malformed
                        .input_schema
                        .columns
                        .iter_mut()
                        .find(|column| column.name == "metric")
                        .unwrap()
                        .nullable = false
                }
                _ => malformed.predicate = Some(malformed.projection[0].clone()),
            }
            let mut forged = logical.clone();
            forged.execution = VelorixLogicalViewExecutionV1::TypedMap {
                plan: Box::new(malformed.clone()),
            };
            if let VelorixLogicalViewPlanNodeV1::TypedMap { plan, .. } = &mut forged.nodes[1] {
                **plan = malformed;
            }
            assert!(
                matches!(
                    finalize_logical_plan(forged),
                    Err(ViewPlanError::InvalidLogicalPlan { .. }
                        | ViewPlanError::UnsupportedShape { .. })
                ),
                "corruption {corruption}"
            );
        }
    }
}
