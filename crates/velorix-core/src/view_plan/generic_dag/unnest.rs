//! UNNEST changes cardinality, so it must be admitted for the whole SELECT,
//! never added to a recursive scalar function allowlist. The runtime lowers
//! these roots together (zip with null padding), not as successive flat maps.
use super::*;
use sqlparser::ast::{Visit, Visitor};
use std::ops::ControlFlow;

pub(super) fn contains(query: &Query) -> bool {
    struct Find;
    impl Visitor for Find {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            if let Expr::Function(call) = expr {
                if call
                    .name
                    .0
                    .last()
                    .and_then(|part| part.as_ident())
                    .is_some_and(|id| id.value.eq_ignore_ascii_case("unnest"))
                {
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        }

        fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
            if matches!(factor, TableFactor::UNNEST { .. })
                || matches!(factor, TableFactor::Table { name, args: Some(_), .. }
                    if function_name_eq(name, "unnest"))
            {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    query.visit(&mut Find).is_break()
}

pub(super) fn reject_scalar_projection(sql: &str) -> Result<(), ViewPlanError> {
    // Only reparse candidates. Strings, aliases and column names containing
    // "unnest" are not expansion operators.
    if sql.to_ascii_lowercase().contains("unnest") {
        let query = parse_single_query(&format!("SELECT {sql}"))?;
        if contains(&query) {
            return invalid_logical_plan("UNNEST requires a SQL-bound expanding projection");
        }
    }
    Ok(())
}

/// Bind a list scan before physical compilation. Only Ok(None) permits the
/// ordinary scalar-list binder to try the query. Keep the UNNEST calls intact.
pub fn bound_unnest_projection_sql(
    sql: &str,
    catalog: &VelorixRelationCatalogV1,
) -> Result<Option<String>, ViewPlanError> {
    let carries_struct = has_struct(catalog);
    if !carries_struct && !sql.to_ascii_lowercase().contains("unnest") {
        return Ok(None);
    }
    let query = parse_single_query(sql)?;
    let expands = contains(&query);
    if !expands && !carries_struct {
        return Ok(None);
    }
    let input = catalog_input_relation_schema(catalog).map_err(|error| {
        ViewPlanError::UnsupportedShape {
            reason: format!("invalid list scan input: {error}"),
        }
    })?;
    let projection = bind_bound(&query, catalog, &input, None)?;
    // A scalar list projection must still pass the runtime's scalar binder.
    Ok(expands.then_some(projection))
}

pub(super) fn has_struct(catalog: &VelorixRelationCatalogV1) -> bool {
    catalog.relation_schema.columns.iter().any(|column| {
        matches!(
            column.physical_arrow_type,
            ArrowPhysicalTypeV1::Struct { .. }
        )
    })
}

// catalog_input_relation_schema already validated the logical/physical pairs,
// including ordered child names and nullability. Only canonical scalar layouts
// can be reconstructed here: there is no per-child physical override on a DAG
// field. The parent's nullability is independent of each child's nullability.
fn validate_struct_inputs(
    catalog: &VelorixRelationCatalogV1,
    input: &RelationSchema,
) -> Result<(), ViewPlanError> {
    use crate::relation::RelationSemanticRoleV1 as Role;

    crate::view_contract::validate_relation_schema(input).map_err(|error| {
        ViewPlanError::UnsupportedShape {
            reason: format!("invalid list scan schema: {error}"),
        }
    })?;
    let schema = &catalog.relation_schema;
    for column in &schema.columns {
        let ArrowPhysicalTypeV1::Struct { fields } = &column.physical_arrow_type else {
            continue;
        };
        if column.column_id == schema.weight_column_id
            || schema.primary_key_column_ids.contains(&column.column_id)
            || schema.event_time_column_id.as_ref() == Some(&column.column_id)
            || !matches!(column.semantic_role, Role::Value | Role::Metadata)
        {
            return unsupported("scan-only Struct cannot be a key, weight or event time");
        }
        let Some(ColumnSchema {
            data_type: SqlDataType::Struct { fields: children },
            nullable,
            ..
        }) = input.columns.iter().find(|c| c.name == column.name)
        else {
            return unsupported("missing Struct scan field");
        };
        if *nullable != column.nullable || children.is_empty() || children.len() != fields.len() {
            return unsupported("invalid Struct scan layout");
        }
        for (child, physical) in children.iter().zip(fields) {
            scalar_type(&child.data_type)?;
            if child.data_type == SqlDataType::Null
                || child.name != physical.name
                || child.nullable != physical.nullable
                || (child.data_type == SqlDataType::Utf8
                    && physical.physical_arrow_type != ArrowPhysicalTypeV1::Utf8)
            {
                return unsupported("noncanonical Struct scan child");
            }
        }
    }
    Ok(())
}

fn check_name(name: &str) -> Result<(), ViewPlanError> {
    if name.trim().is_empty()
        || source_free_reserved_name(name)
        || name.eq_ignore_ascii_case("__empty_one")
    {
        return unsupported("list projection cannot use an empty or reserved name");
    }
    Ok(())
}

pub(super) fn bind_bound(
    query: &Query,
    catalog: &VelorixRelationCatalogV1,
    input: &RelationSchema,
    output: Option<&RelationSchema>,
) -> Result<String, ViewPlanError> {
    let select = plain_df_projection(query)?;
    validate_from_relation_after_clause_check(select, catalog)?;
    let TableFactor::Table { name, alias, .. } = &select.from[0].relation else {
        return unsupported("list projection requires one registered table");
    };
    if alias.as_ref().is_some_and(|a| a.at.is_some())
        || !input
            .columns
            .iter()
            .any(|c| matches!(c.data_type, SqlDataType::Array { .. }))
    {
        return unsupported("list projection requires a plain list scan");
    }
    let Some(table) = name.0.first().and_then(|part| part.as_ident()) else {
        return unsupported("list projection requires a table name");
    };
    check_name(&table.value)?;
    if table.quote_style.is_some()
        && ![
            input.relation_name.as_str(),
            input.relation_id.as_str(),
            catalog.datafusion_registration.name.as_str(),
        ]
        .contains(&table.value.as_str())
    {
        return unsupported("quoted list scan table name mismatch");
    }
    let qualifier = alias.as_ref().map_or(table, |a| &a.name);
    check_name(&qualifier.value)?;
    if has_struct(catalog) {
        validate_struct_inputs(catalog, input)?;
        if !contains(query) {
            return bind_list_scalar(select, qualifier, input, output);
        }
    }
    bind(select, Some((qualifier, input)), output)
}

fn bind_column<'a>(
    expr: &mut Expr,
    source: Option<(&Ident, &'a RelationSchema)>,
) -> Result<&'a ColumnSchema, ViewPlanError> {
    let Some((qualifier, input)) = source else {
        return unsupported("source-free UNNEST requires literal inputs");
    };
    if let Expr::CompoundIdentifier(parts) = expr {
        let [prefix, column] = parts.as_slice() else {
            return unsupported("invalid list scan column reference");
        };
        if !identifier_matches(prefix, qualifier) {
            return unsupported("list scan column qualifier mismatch");
        }
        *expr = Expr::Identifier(column.clone());
    }
    let Expr::Identifier(id) = expr else {
        return unsupported("UNNEST requires direct columns or literal values");
    };
    let name = canonical_identifier(id);
    check_name(&name)?;
    let column = input
        .columns
        .iter()
        .find(|c| c.name == name)
        .ok_or_else(|| ViewPlanError::UnsupportedShape {
            reason: format!("unknown list scan column {name}"),
        })?;
    if matches!(column.data_type, SqlDataType::Struct { .. }) {
        return unsupported("Struct columns are scan-only and cannot be referenced");
    }
    Ok(column)
}

fn literal(expr: &Expr) -> bool {
    array_number_or_null(expr)
        || matches!(expr, Expr::Value(v) if matches!(v.value, SqlValue::Boolean(_) | SqlValue::SingleQuotedString(_)))
}

// Recheck unambiguous literal types in Core. Leave numeric widening and
// mixed-type coercions to the same DF compiler used at admission and restore.
fn literal_type(expr: &Expr) -> Option<SqlDataType> {
    match expr {
        Expr::Value(v) => match &v.value {
            SqlValue::Null => Some(SqlDataType::Null),
            SqlValue::Boolean(_) => Some(SqlDataType::Bool),
            SqlValue::SingleQuotedString(_) => Some(SqlDataType::Utf8),
            SqlValue::Number(n, _) if n.parse::<i64>().is_ok() => Some(SqlDataType::Int64),
            _ => None,
        },
        Expr::UnaryOp { expr, .. } => literal_type(expr),
        _ => None,
    }
}

fn element_type(items: &[Expr]) -> Option<SqlDataType> {
    let mut ty = SqlDataType::Null;
    for value in items.iter().filter(|v| !is_untyped_null(v)) {
        let next = literal_type(value)?;
        if ty != SqlDataType::Null && ty != next {
            return None;
        }
        ty = next;
    }
    Some(ty)
}

fn plain_call(call: &mut Function) -> Result<(String, &mut [FunctionArg]), ViewPlanError> {
    let ([part], FunctionArguments::List(args)) = (call.name.0.as_slice(), &call.args) else {
        return unsupported("expected an unqualified list function");
    };
    let Some(name) = part.as_ident() else {
        return unsupported("invalid list function name");
    };
    validate_aggregate_modifiers(call, args, false)?;
    let FunctionArguments::List(args) = &mut call.args else {
        unreachable!()
    };
    Ok((canonical_identifier(name), args.args.as_mut_slice()))
}

fn argument(call: &mut Function) -> Result<&mut Expr, ViewPlanError> {
    let (name, args) = plain_call(call)?;
    if name != "unnest" {
        return unsupported("only unmodified root UNNEST calls are supported");
    }
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] = args else {
        return unsupported("UNNEST requires exactly one positional argument");
    };
    Ok(arg)
}

// The scalar list path also recompiles against a private table. Resolve every
// leaf before stripping its qualifier; a Struct must not be observed even by
// a function returning a scalar, a field access or an optimized-away sibling.
fn bind_scalar_expr(
    expr: &mut Expr,
    source: (&Ident, &RelationSchema),
    depth: usize,
) -> Result<(), ViewPlanError> {
    use crate::view_contract::MAX_SQL_TYPE_NESTING_DEPTH;
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) if depth == 0 => {
            bind_column(expr, Some(source))?;
        }
        Expr::Value(v) if !matches!(v.value, SqlValue::Placeholder(_)) => {}
        Expr::Nested(inner) => bind_scalar_expr(inner, source, depth)?,
        Expr::Array(array) if depth < MAX_SQL_TYPE_NESTING_DEPTH => {
            for item in &mut array.elem {
                bind_scalar_expr(item, source, depth + 1)?;
            }
        }
        Expr::Function(call) => {
            let (name, args) = plain_call(call)?;
            let next = match name.split_once('_') {
                Some(("make", "array" | "list")) if depth < MAX_SQL_TYPE_NESTING_DEPTH => depth + 1,
                Some((
                    "array" | "list",
                    "has" | "has_all" | "has_any" | "contains" | "position" | "length" | "ndims"
                    | "empty" | "element",
                )) if depth == 0 => 0,
                _ => return unsupported("expected a bounded scalar list function"),
            };
            for arg in args {
                let FunctionArg::Unnamed(FunctionArgExpr::Expr(value)) = arg else {
                    return unsupported("expected positional list function arguments");
                };
                bind_scalar_expr(value, source, next)?;
            }
        }
        _ => return unsupported("unsupported list scan expression"),
    }
    Ok(())
}

fn bind_list_scalar(
    select: &Select,
    qualifier: &Ident,
    input: &RelationSchema,
    output: Option<&RelationSchema>,
) -> Result<String, ViewPlanError> {
    if output.is_some_and(|s| s.columns.len() != select.projection.len()) {
        return unsupported("list scan projection width mismatch");
    }
    let mut items = Vec::with_capacity(select.projection.len());
    for (index, item) in select.projection.iter().enumerate() {
        // Same public names as the scalar list binder, before dequalification.
        let (mut expr, alias) = match item {
            SelectItem::ExprWithAlias { expr, alias } => (expr.clone(), Some(alias.clone())),
            SelectItem::UnnamedExpr(expr) => {
                let computed = !matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_));
                (
                    expr.clone(),
                    computed.then(|| Ident::with_quote('"', expr.to_string())),
                )
            }
            _ => return unsupported("scan-only Struct forbids wildcard projections"),
        };
        bind_scalar_expr(&mut expr, (qualifier, input), 0)?;
        let name = match (&alias, &expr) {
            (Some(id), _) | (None, Expr::Identifier(id)) => canonical_identifier(id),
            _ => return unsupported("list scan output has no bound name"),
        };
        check_name(&name)?;
        if output.is_some_and(|s| s.columns[index].name != name) {
            return unsupported("list scan output name mismatch");
        }
        let item = match alias {
            Some(alias) => SelectItem::ExprWithAlias { expr, alias },
            None => SelectItem::UnnamedExpr(expr),
        };
        items.push(item.to_string());
    }
    Ok(items.join(", "))
}

// parse_single_query charged every expression against one shared node and
// byte budget. Only flat literal arrays or a single List field can expand;
// actual list lengths and output bytes must be checked by the runtime.
pub(super) fn bind(
    select: &Select,
    source: Option<(&Ident, &RelationSchema)>,
    output: Option<&RelationSchema>,
) -> Result<String, ViewPlanError> {
    if output.is_some_and(|s| s.columns.len() != select.projection.len()) {
        return unsupported("UNNEST output width mismatch");
    }
    let mut items = Vec::with_capacity(select.projection.len());
    let mut names = BTreeSet::new();
    let mut expands = false;
    for (index, item) in select.projection.iter().enumerate() {
        let (mut expr, mut alias) = match item {
            SelectItem::UnnamedExpr(expr) => (expr.clone(), None),
            SelectItem::ExprWithAlias { expr, alias } => (expr.clone(), Some(alias.clone())),
            _ => return unsupported("UNNEST cannot project wildcards"),
        };
        let column = output.map(|s| &s.columns[index]);
        let (expected_type, nullable) = match &mut expr {
            Expr::Function(call) => {
                expands = true;
                let ty = match argument(call)? {
                    Expr::Array(array) if array.elem.iter().all(literal) => {
                        element_type(&array.elem)
                    }
                    arg => {
                        let input = bind_column(arg, source)?;
                        let SqlDataType::Array { element_type } = &input.data_type else {
                            return unsupported("UNNEST input must be a list");
                        };
                        scalar_type(element_type)?;
                        // DF56 names a resolved column with its visible relation,
                        // even if the SQL omitted the qualifier. Preserve that
                        // name when recompiling against the private scan.
                        if let (None, Some((qualifier, _))) = (&alias, source) {
                            alias = Some(Ident::with_quote(
                                '"',
                                format!(
                                    "UNNEST({}.{})",
                                    canonical_identifier(qualifier),
                                    input.name
                                ),
                            ));
                        }
                        Some(element_type.as_ref().clone())
                    }
                };
                (ty, true)
            }
            value if literal(value) => (literal_type(value), is_untyped_null(value)),
            other => {
                let input = bind_column(other, source)?;
                scalar_type(&input.data_type)?;
                (Some(input.data_type.clone()), input.nullable)
            }
        };
        let name = match (&alias, &expr) {
            (Some(id), _) | (None, Expr::Identifier(id)) => Some(canonical_identifier(id)),
            _ => None, // DF infers literal names from the unchanged expressions.
        };
        if let Some(name) = name {
            check_name(&name)?;
            if column.is_some_and(|c| c.name != name) || !names.insert(name) {
                return unsupported("duplicate or mismatched UNNEST output name");
            }
        }
        if let Some(column) = column {
            check_name(&column.name)?;
            scalar_type(&column.data_type)?;
            if nullable != column.nullable || expected_type.is_some_and(|ty| ty != column.data_type)
            {
                return unsupported("UNNEST output type or nullability mismatch");
            }
        }
        let item = match alias {
            Some(alias) => SelectItem::ExprWithAlias { expr, alias },
            None => SelectItem::UnnamedExpr(expr),
        };
        items.push(item.to_string());
    }
    if !expands {
        return unsupported("UNNEST must be a projection root");
    }
    Ok(items.join(", "))
}
