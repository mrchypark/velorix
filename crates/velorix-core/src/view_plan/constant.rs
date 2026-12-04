//! Source-free constant SQL validation; this does not admit or execute a view.

use super::*;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SupportedConstantPlanV1 {
    pub schema_version: u32,
    pub rows: Vec<Vec<TypedExprProgramV1>>,
    pub output_columns: Vec<ColumnSchema>,
    pub predicate: Option<TypedExprProgramV1>,
}

/// Compile a source-free SELECT or VALUES without evaluating its expressions.
pub fn validate_supported_constant_sql(
    sql: &str,
) -> Result<SupportedConstantPlanV1, ViewPlanError> {
    let query = parse_single_query(sql)?;
    validate_query_level_clauses(&query, false)?;
    if query.order_by.is_some() {
        return unsupported("constant SQL does not support ORDER BY");
    }
    let mut budget = ScalarExpressionBudget::default();
    let mut derived_alias = None;
    let mut derived_predicate = None;
    let body = match query.body.as_ref() {
        SetExpr::Select(select) if !select.from.is_empty() => {
            validate_plain_select_clauses(select)?;
            if select.distinct.is_some()
                || select.exclude.is_some()
                || !select.optimizer_hints.is_empty()
                || !matches!(&select.group_by, GroupByExpr::Expressions(exprs, modifiers) if exprs.is_empty() && modifiers.is_empty())
            {
                return unsupported("derived VALUES requires a plain SELECT");
            }
            let [SelectItem::Wildcard(options)] = select.projection.as_slice() else {
                return unsupported("derived VALUES requires an identity wildcard projection");
            };
            if options.opt_ilike.is_some()
                || options.opt_exclude.is_some()
                || options.opt_except.is_some()
                || options.opt_replace.is_some()
                || options.opt_rename.is_some()
                || options.opt_alias.is_some()
            {
                return unsupported("derived VALUES wildcard modifiers are unsupported");
            }
            let [from] = select.from.as_slice() else {
                return unsupported("derived VALUES requires exactly one source");
            };
            if !from.joins.is_empty() {
                return unsupported("derived VALUES does not support joins");
            }
            let TableFactor::Derived {
                lateral,
                subquery,
                alias,
                sample,
            } = &from.relation
            else {
                return unsupported("constant SELECT cannot read a relation");
            };
            if *lateral || sample.is_some() || alias.as_ref().is_some_and(|a| a.at.is_some()) {
                return unsupported("derived VALUES source modifiers are unsupported");
            }
            validate_query_level_clauses(subquery, false)?;
            if subquery.order_by.is_some() || !matches!(subquery.body.as_ref(), SetExpr::Values(_))
            {
                return unsupported("constant derived source must be plain VALUES");
            }
            derived_alias = alias.as_ref();
            derived_predicate = select.selection.as_ref();
            subquery.body.as_ref()
        }
        body => body,
    };
    let mut plan = match body {
        SetExpr::Select(select) => {
            validate_plain_select_clauses(select)?;
            if !select.from.is_empty()
                || select.distinct.is_some()
                || select.exclude.is_some()
                || !select.optimizer_hints.is_empty()
                || !matches!(&select.group_by, GroupByExpr::Expressions(exprs, modifiers) if exprs.is_empty() && modifiers.is_empty())
            {
                return unsupported("constant SELECT requires no source, DISTINCT, or grouping");
            }
            let mut row = Vec::new();
            let mut columns = Vec::new();
            for item in &select.projection {
                let (expr, name) = match item {
                    SelectItem::UnnamedExpr(expr) => (expr, expr.to_string()),
                    SelectItem::ExprWithAlias { expr, alias } => (expr, alias.value.clone()),
                    _ => return unsupported("constant SELECT requires scalar projections"),
                };
                if is_untyped_null(expr) {
                    return unsupported("constant SELECT NULL requires an explicit supported type");
                }
                let program = compile_constant_scalar(expr, &mut budget)?;
                columns.push(ColumnSchema {
                    name,
                    data_type: set_ops::scalar_sql_type(&program.root.result_type)?,
                    nullable: program.root.nullable,
                });
                row.push(program);
            }
            validate_column_names(&columns)?;
            let predicate = select
                .selection
                .as_ref()
                .map(|expr| compile_constant_scalar(expr, &mut budget))
                .transpose()?;
            if predicate
                .as_ref()
                .is_some_and(|program| program.root.result_type != RuntimeScalarTypeV1::Boolean)
            {
                return unsupported("constant SELECT WHERE requires a Boolean expression");
            }
            Ok(SupportedConstantPlanV1 {
                schema_version: 1,
                rows: vec![row],
                output_columns: columns,
                predicate,
            })
        }
        SetExpr::Values(values) => compile_values_rows(values, &mut budget),
        _ => unsupported("constant SQL requires a source-free SELECT or VALUES"),
    }?;
    if let Some(alias) = derived_alias {
        if !alias.columns.is_empty() {
            if alias.columns.len() != plan.output_columns.len()
                || alias
                    .columns
                    .iter()
                    .any(|column| column.data_type.is_some())
            {
                return unsupported("derived VALUES column aliases must match output width");
            }
            for (column, alias) in plan.output_columns.iter_mut().zip(&alias.columns) {
                column.name = if alias.name.quote_style.is_some() {
                    alias.name.value.clone()
                } else {
                    alias.name.value.to_ascii_lowercase()
                };
            }
        }
    }
    if let Some(expr) = derived_predicate {
        let predicate = compile_constant_scalar(expr, &mut budget)?;
        if predicate.root.result_type != RuntimeScalarTypeV1::Boolean {
            return unsupported("constant SELECT WHERE requires a Boolean expression");
        }
        plan.predicate = Some(predicate);
    }
    validate_supported_constant_plan(&plan)?;
    Ok(plan)
}

/// Validate structural invariants before consuming a constant plan.
pub fn validate_supported_constant_plan(
    plan: &SupportedConstantPlanV1,
) -> Result<(), ViewPlanError> {
    if plan.schema_version != 1 || plan.rows.is_empty() {
        return unsupported("invalid constant plan version or empty rows");
    }
    let width = plan.output_columns.len();
    let limit = crate::view_contract::MAX_SQL_TYPE_NODES;
    if width == 0
        || plan.rows.len() > limit
        || width > limit
        || plan
            .rows
            .len()
            .checked_mul(width)
            .is_none_or(|cells| cells > limit)
    {
        return unsupported("constant plan node budget exceeded");
    }
    if plan.rows.iter().any(|row| row.len() != width) {
        return unsupported("constant plan row width differs from output schema");
    }
    let mut budget = ScalarExpressionBudget::default();
    for row in &plan.rows {
        for program in row {
            budget.charge_typed(&program.root)?;
        }
    }
    if let Some(predicate) = &plan.predicate {
        budget.charge_typed(&predicate.root)?;
    }
    validate_column_names(&plan.output_columns)?;
    for (index, column) in plan.output_columns.iter().enumerate() {
        let mut nullable = false;
        for row in &plan.rows {
            let program = &row[index];
            validate_constant_program(program)?;
            if set_ops::scalar_sql_type(&program.root.result_type)? != column.data_type {
                return unsupported("constant plan output type differs from expression");
            }
            nullable |= program.root.nullable;
        }
        if nullable != column.nullable {
            return unsupported("constant plan output nullability differs from expressions");
        }
    }
    if let Some(predicate) = &plan.predicate {
        validate_constant_program(predicate)?;
        if predicate.root.result_type != RuntimeScalarTypeV1::Boolean {
            return unsupported("constant plan predicate must be Boolean");
        }
    }
    Ok(())
}

/// Require this binding when accepting a persisted or otherwise untrusted plan.
pub fn validate_supported_constant_binding(
    sql: &str,
    plan: &SupportedConstantPlanV1,
) -> Result<(), ViewPlanError> {
    validate_supported_constant_plan(plan)?;
    if &validate_supported_constant_sql(sql)? != plan {
        return unsupported("constant plan differs from the SQL and output metadata");
    }
    Ok(())
}

fn validate_constant_program(program: &TypedExprProgramV1) -> Result<(), ViewPlanError> {
    program
        .validate()
        .map_err(|error| ViewPlanError::UnsupportedShape {
            reason: format!("invalid constant expression: {error}"),
        })?;
    let mut pending = vec![&program.root];
    while let Some(node) = pending.pop() {
        match &node.kind {
            TypedExprKindV1::Column { .. } => {
                return unsupported("constant expression cannot reference a column");
            }
            TypedExprKindV1::Literal { value }
                if node.nullable != matches!(value, ScalarLiteralV1::Null { .. }) =>
            {
                return unsupported("constant literal nullability is invalid");
            }
            TypedExprKindV1::Literal { .. } => {}
            TypedExprKindV1::Call { args, .. } | TypedExprKindV1::UdfCall { args, .. } => {
                pending.extend(args.iter().rev());
            }
        }
    }
    Ok(())
}

fn compile_constant_scalar(
    expr: &Expr,
    budget: &mut ScalarExpressionBudget,
) -> Result<TypedExprProgramV1, ViewPlanError> {
    compile_source_free_scalar(expr, budget)
}

pub(super) fn validate_column_names(columns: &[ColumnSchema]) -> Result<(), ViewPlanError> {
    let mut names = BTreeSet::new();
    if columns.is_empty()
        || columns
            .iter()
            .any(|column| column.name.trim().is_empty() || !names.insert(&column.name))
    {
        return unsupported("constant output requires nonempty unique column names");
    }
    Ok(())
}

// Compile VALUES with the caller’s shared scalar budget.
pub(super) fn compile_values_rows(
    values: &sqlparser::ast::Values,
    budget: &mut ScalarExpressionBudget,
) -> Result<SupportedConstantPlanV1, ViewPlanError> {
    let width = values.rows.first().map_or(0, |row| row.len());
    if width == 0 || values.rows.iter().any(|row| row.len() != width) {
        return unsupported("constant VALUES requires nonempty rectangular rows");
    }
    let limit = crate::view_contract::MAX_SQL_TYPE_NODES;
    if values
        .rows
        .len()
        .checked_mul(width)
        .is_none_or(|cells| cells > limit)
    {
        return unsupported("constant plan node budget exceeded");
    }
    let mut rows = Vec::with_capacity(values.rows.len());
    let mut untyped = Vec::with_capacity(values.rows.len());
    for input_row in &values.rows {
        let mut row = Vec::with_capacity(width);
        let mut nulls = Vec::with_capacity(width);
        for expr in input_row.iter() {
            nulls.push(is_untyped_null(expr));
            row.push(compile_constant_scalar(expr, budget)?);
        }
        rows.push(row);
        untyped.push(nulls);
    }
    let mut columns = Vec::with_capacity(width);
    for column in 0..width {
        let mut common = None;
        for (row, nulls) in rows.iter().zip(&untyped) {
            if !nulls[column] {
                let ty = row[column].root.result_type;
                if common.is_some_and(|previous| previous != ty) {
                    return unsupported(
                        "constant VALUES column types differ; use supported explicit casts",
                    );
                }
                common = Some(ty);
            }
        }
        let Some(ty) = common else {
            return unsupported("constant VALUES cannot infer an all-NULL column type");
        };
        let mut nullable = false;
        for (row, nulls) in rows.iter_mut().zip(&untyped) {
            if nulls[column] {
                row[column].root.result_type = ty;
                row[column].root.kind = TypedExprKindV1::Literal {
                    value: ScalarLiteralV1::Null { data_type: ty },
                };
            }
            nullable |= row[column].root.nullable;
        }
        columns.push(ColumnSchema {
            name: format!("column{}", column + 1),
            data_type: set_ops::scalar_sql_type(&ty)?,
            nullable,
        });
    }
    Ok(SupportedConstantPlanV1 {
        schema_version: 1,
        rows,
        output_columns: columns,
        predicate: None,
    })
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_binding_checks_deep_sql_and_rejects_overbudget_before_comparison() {
        fn dismantle(mut node: TypedExprNodeV1) {
            while let TypedExprKindV1::Call { mut args, .. } = node.kind {
                node = args.remove(0);
            }
        }

        let sql = format!("SELECT 1{} AS n", " + 1".repeat(128));
        let mut plan = validate_supported_constant_sql(&sql).expect("bounded arithmetic SQL");
        validate_supported_constant_binding(&sql, &plan).expect("matching deep binding");
        let mut mismatch = plan.clone();
        let mut node = &mut mismatch.rows[0][0].root;
        loop {
            match &mut node.kind {
                TypedExprKindV1::Call { args, .. } => node = &mut args[0],
                TypedExprKindV1::Literal { value } => {
                    *value = ScalarLiteralV1::Int64(2);
                    break;
                }
                _ => panic!("expected arithmetic literal"),
            }
        }
        assert!(validate_supported_constant_binding(&sql, &mismatch).is_err());
        let placeholder = validate_supported_constant_sql("SELECT 1 AS n")
            .unwrap()
            .rows[0][0]
            .root
            .clone();
        dismantle(std::mem::replace(
            &mut plan.rows[0][0].root,
            placeholder.clone(),
        ));
        dismantle(std::mem::replace(
            &mut mismatch.rows[0][0].root,
            placeholder,
        ));

        let mut forged = validate_supported_constant_sql("SELECT true AS n").unwrap();
        let original = forged.rows[0][0].root.clone();
        let mut deep = original.clone();
        for _ in 0..crate::view_contract::MAX_SQL_TYPE_NODES {
            deep = TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::Boolean,
                nullable: false,
                kind: TypedExprKindV1::Call {
                    function: BuiltinScalarFunctionV1::NotBoolean,
                    args: vec![deep],
                },
            };
        }
        forged.rows[0][0].root = deep;
        let error = validate_supported_constant_binding("SELECT true AS n", &forged).unwrap_err();
        assert!(error.to_string().contains("budget"), "{error}");
        dismantle(std::mem::replace(&mut forged.rows[0][0].root, original));
    }

    #[test]
    fn typed_validation_keeps_parent_first_and_left_to_right_errors() {
        let invalid_column = TypedExprNodeV1 {
            result_type: RuntimeScalarTypeV1::Boolean,
            nullable: false,
            kind: TypedExprKindV1::Column {
                column_id: String::new(),
            },
        };
        let invalid_literal = TypedExprNodeV1 {
            result_type: RuntimeScalarTypeV1::Boolean,
            nullable: false,
            kind: TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Int64(1),
            },
        };
        let mut program = TypedExprProgramV1 {
            encoding_version: TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1,
            root: TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::Boolean,
                nullable: false,
                kind: TypedExprKindV1::Call {
                    function: BuiltinScalarFunctionV1::AndBoolean,
                    args: vec![invalid_column, invalid_literal],
                },
            },
        };
        assert!(program
            .validate()
            .unwrap_err()
            .to_string()
            .contains("column id"));
        let TypedExprKindV1::Call { args, .. } = &mut program.root.kind else {
            unreachable!()
        };
        args.swap(0, 1);
        assert!(program
            .validate()
            .unwrap_err()
            .to_string()
            .contains("literal type"));
        program.root.result_type = RuntimeScalarTypeV1::Int64;
        assert!(program
            .validate()
            .unwrap_err()
            .to_string()
            .contains("result type mismatch"));
    }

    #[test]
    fn constant_plan_deep_nodes_are_counted_and_validated_iteratively() {
        for depth in [2048, crate::view_contract::MAX_SQL_TYPE_NODES] {
            let mut plan = validate_supported_constant_sql("SELECT true AS n").unwrap();
            let original = plan.rows[0][0].root.clone();
            let mut node = original.clone();
            for _ in 0..depth {
                node = TypedExprNodeV1 {
                    result_type: RuntimeScalarTypeV1::Boolean,
                    nullable: false,
                    kind: TypedExprKindV1::Call {
                        function: BuiltinScalarFunctionV1::NotBoolean,
                        args: vec![node],
                    },
                };
            }
            plan.rows[0][0].root = node;
            let result = validate_supported_constant_plan(&plan);
            if depth == 2048 {
                result.expect("bounded deep plan is structurally valid");
            } else {
                let error = result.unwrap_err();
                assert!(error.to_string().contains("budget"), "{error}");
            }
            let mut node = std::mem::replace(&mut plan.rows[0][0].root, original);
            while let TypedExprKindV1::Call { mut args, .. } = node.kind {
                node = args.pop().unwrap();
            }
        }
    }

    #[test]
    fn untrusted_constant_plan_enforces_cumulative_compiler_node_budget() {
        let original = validate_supported_constant_sql("VALUES (1), (1)").unwrap();
        validate_supported_constant_binding("VALUES (1), (1)", &original).unwrap();
        let mut forged = original.clone();
        forged.rows = vec![original.rows[0].clone(); crate::view_contract::MAX_SQL_TYPE_NODES + 1];
        let error = validate_supported_constant_plan(&forged).unwrap_err();
        assert!(error.to_string().contains("budget"), "{error}");
        let error = validate_supported_constant_binding("VALUES (1), (1)", &forged).unwrap_err();
        assert!(error.to_string().contains("budget"), "{error}");
    }

    #[test]
    fn constant_plan_preserves_large_unaliased_literal_binding() {
        let value = "x".repeat(525_000);
        let sql = format!("SELECT '{value}'");
        let plan = validate_supported_constant_sql(&sql).unwrap();
        validate_supported_constant_binding(&sql, &plan).unwrap();
    }

    #[test]
    fn constant_plan_validation_rejects_tampering_and_binds_original_sql() {
        let sql = "SELECT 1 AS n WHERE true";
        let plan = validate_supported_constant_sql(sql).expect("valid constant SQL");
        let json = serde_json::to_string(&plan).unwrap();
        let restored: SupportedConstantPlanV1 = serde_json::from_str(&json).unwrap();
        validate_supported_constant_binding(sql, &restored).expect("valid serialized plan binding");
        assert!(
            validate_supported_constant_binding("SELECT 2 AS n WHERE true", &restored).is_err()
        );

        let mut changed = plan.clone();
        changed.schema_version = 2;
        assert!(validate_supported_constant_plan(&changed).is_err());
        let mut changed = plan.clone();
        changed.rows[0].clear();
        assert!(validate_supported_constant_plan(&changed).is_err());
        let mut changed = plan.clone();
        changed.output_columns[0].data_type = SqlDataType::Utf8;
        assert!(validate_supported_constant_plan(&changed).is_err());
        let mut changed = plan.clone();
        changed.output_columns[0].nullable = true;
        assert!(validate_supported_constant_plan(&changed).is_err());
        let mut changed = plan.clone();
        changed.rows[0][0].root.kind = TypedExprKindV1::Column {
            column_id: "unbound".into(),
        };
        assert!(validate_supported_constant_plan(&changed).is_err());
        let mut changed = plan.clone();
        changed.predicate = Some(changed.rows[0][0].clone());
        assert!(validate_supported_constant_plan(&changed).is_err());
        let mut changed = plan.clone();
        changed.predicate.as_mut().unwrap().root.kind = TypedExprKindV1::Column {
            column_id: "unbound".into(),
        };
        assert!(validate_supported_constant_plan(&changed).is_err());
        let mut changed = validate_supported_constant_sql("SELECT lower('a') AS s").unwrap();
        let TypedExprKindV1::Call { args, .. } = &mut changed.rows[0][0].root.kind else {
            panic!("expected call")
        };
        args[0].kind = TypedExprKindV1::Column {
            column_id: "unbound".into(),
        };
        assert!(validate_supported_constant_plan(&changed).is_err());
        let mut changed = plan.clone();
        changed.rows.clear();
        assert!(validate_supported_constant_plan(&changed).is_err());
        let mut changed = plan.clone();
        changed.output_columns[0].name.clear();
        assert!(validate_supported_constant_plan(&changed).is_err());

        let mut forged_null =
            validate_supported_constant_sql("SELECT CAST(NULL AS BIGINT) AS n").unwrap();
        forged_null.rows[0][0].root.nullable = false;
        forged_null.output_columns[0].nullable = false;
        assert!(validate_supported_constant_plan(&forged_null).is_err());
    }

    #[test]
    fn typed_null_charges_the_cast_tree_once() {
        let parsed = parse_single_query("SELECT CAST(NULL AS BIGINT)").unwrap();
        let SetExpr::Select(select) = parsed.body.as_ref() else {
            panic!("expected SELECT")
        };
        let [SelectItem::UnnamedExpr(expr)] = select.projection.as_slice() else {
            panic!("expected expression")
        };
        let mut actual = ScalarExpressionBudget::default();
        let mut reference = ScalarExpressionBudget::default();
        let program = compile_constant_scalar(expr, &mut actual).expect("typed NULL");
        reference.charge(expr).expect("charge cast once");
        reference
            .charge_typed(&program.root)
            .expect("charge typed node once");
        let literal = parse_single_query("SELECT 1").unwrap();
        let SetExpr::Select(select) = literal.body.as_ref() else {
            panic!("expected SELECT")
        };
        let [SelectItem::UnnamedExpr(expr)] = select.projection.as_slice() else {
            panic!("expected expression")
        };
        let remaining = |budget: &mut ScalarExpressionBudget| {
            let mut count = 0;
            while compile_source_free_scalar(expr, budget).is_ok() {
                count += 1;
            }
            count
        };
        assert_eq!(
            remaining(&mut actual),
            remaining(&mut reference),
            "typed NULL must charge the cast once"
        );
    }

    #[test]
    fn nested_typed_null_casts_use_the_common_scalar_compiler() {
        let plan = validate_supported_constant_sql(
            "SELECT COALESCE(CAST(NULL AS BIGINT), CAST((NULL) AS BIGINT), 1) AS v",
        )
        .unwrap();
        assert_eq!(plan.output_columns[0].data_type, SqlDataType::Int64);
        assert!(!plan.output_columns[0].nullable);
        validate_supported_constant_plan(&plan).unwrap();
        let mixed =
            validate_supported_constant_sql("SELECT COALESCE(CAST(NULL AS DOUBLE), 1) AS v")
                .unwrap();
        assert_eq!(mixed.output_columns[0].data_type, SqlDataType::Float64);
        validate_supported_constant_plan(&mixed).unwrap();
        for (sql, expected) in [
            ("SELECT CAST((NULL) AS BIGINT)", SqlDataType::Int64),
            ("SELECT CAST(NULL AS INT8)", SqlDataType::Int64),
            (
                "SELECT CAST(NULL AS DOUBLE PRECISION)",
                SqlDataType::Float64,
            ),
            ("SELECT CAST(NULL AS VARCHAR)", SqlDataType::Utf8),
        ] {
            let plan = validate_supported_constant_sql(sql).unwrap();
            assert_eq!(plan.output_columns[0].data_type, expected, "{sql}");
            assert!(plan.output_columns[0].nullable, "{sql}");
        }
        assert!(validate_supported_constant_sql("SELECT CAST(NULL AS INTEGER)").is_err());
    }

    #[test]
    fn typed_null_provenance_is_preserved_in_case_and_nullif() {
        for (sql, expected) in [
            (
                "SELECT CASE WHEN true THEN CAST(NULL AS DOUBLE) ELSE CAST(NULL AS DOUBLE) END",
                SqlDataType::Float64,
            ),
            (
                "SELECT CASE WHEN true THEN NULL ELSE false END",
                SqlDataType::Bool,
            ),
            (
                "SELECT NULLIF(CAST(NULL AS BIGINT), NULL)",
                SqlDataType::Int64,
            ),
            (
                "SELECT NULLIF(CAST(NULL AS DOUBLE), NULL)",
                SqlDataType::Float64,
            ),
            (
                "SELECT NULLIF(CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR))",
                SqlDataType::Utf8,
            ),
            ("SELECT NULLIF(NULL, NULL)", SqlDataType::Utf8),
            ("SELECT NULLIF('a', 'b')", SqlDataType::Utf8),
        ] {
            let plan = validate_supported_constant_sql(sql).unwrap();
            assert_eq!(plan.output_columns[0].data_type, expected, "{sql}");
            validate_supported_constant_plan(&plan).unwrap();
        }
        for sql in [
            "SELECT CASE WHEN true THEN CAST(NULL AS VARCHAR) ELSE CAST(NULL AS VARCHAR) END",
            "SELECT CASE WHEN true THEN CAST(NULL AS BIGINT) ELSE NULL END",
            "SELECT NULLIF(CAST(NULL AS BIGINT), CAST(NULL AS VARCHAR))",
            "SELECT CASE WHEN true THEN CAST(NULL AS VARCHAR) ELSE 1.0 END",
        ] {
            assert!(validate_supported_constant_sql(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn bare_null_numeric_arguments_use_numeric_context() {
        for op in ["+", "-", "*", "/", "%"] {
            for (left, right, expected) in [
                ("NULL", "NULL", SqlDataType::Int64),
                ("NULL", "1", SqlDataType::Int64),
                ("CAST(NULL AS DOUBLE)", "NULL", SqlDataType::Float64),
            ] {
                let sql = format!("SELECT {left} {op} {right}");
                let plan = validate_supported_constant_sql(&sql).unwrap();
                assert_eq!(plan.output_columns[0].data_type, expected, "{sql}");
                assert!(plan.output_columns[0].nullable, "{sql}");
                validate_supported_constant_plan(&plan).unwrap();
            }
        }
        assert!(validate_supported_constant_sql("SELECT NULL + 'x'").is_err());
        assert!(validate_supported_constant_sql("SELECT NULLIF('x', 1)").is_err());
    }

    #[test]
    fn source_free_select_compiles_types_aliases_predicate_and_nullable_cast() {
        let plan = validate_supported_constant_sql(
            "SELECT 1, lower('ABC') AS label, TRY_CAST('bad' AS DOUBLE) AS n WHERE true",
        )
        .expect("supported source-free select");
        assert_eq!(plan.rows.len(), 1);
        assert_eq!(
            plan.output_columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            ["1", "label", "n"]
        );
        assert_eq!(plan.output_columns[0].data_type, SqlDataType::Int64);
        assert_eq!(plan.output_columns[1].data_type, SqlDataType::Utf8);
        assert_eq!(plan.output_columns[2].data_type, SqlDataType::Float64);
        assert!(plan.output_columns[2].nullable);
        assert_eq!(
            plan.predicate.unwrap().root.result_type,
            RuntimeScalarTypeV1::Boolean
        );
    }

    #[test]
    fn derived_values_identity_preserves_rows_aliases_and_constant_predicate() {
        let sql =
            "SELECT * FROM (VALUES (1, 'x'), (1, 'x'), (NULL, 'y')) AS v(n, label) WHERE false";
        let plan = validate_supported_constant_sql(sql).expect("derived VALUES is source-free");
        assert_eq!(plan.rows.len(), 3);
        assert_eq!(
            plan.output_columns
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            ["n", "label"]
        );
        assert_eq!(plan.output_columns[0].data_type, SqlDataType::Int64);
        assert!(plan.output_columns[0].nullable);
        assert_eq!(plan.output_columns[1].data_type, SqlDataType::Utf8);
        assert!(plan.predicate.is_some());
        validate_supported_constant_plan(&plan).unwrap();
        for sql in [
            "SELECT * FROM (VALUES (1), (2)) AS v(a, b)",
            "SELECT * FROM (VALUES (1)) AS v(a) WHERE a > 0",
            "SELECT * FROM (VALUES (1)) AS v(a) JOIN absent ON true",
            "SELECT * FROM (SELECT 1) AS v",
            "SELECT DISTINCT * FROM (VALUES (1)) AS v",
        ] {
            assert!(validate_supported_constant_sql(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn source_free_values_preserves_rows_duplicates_and_contextual_null() {
        let plan = validate_supported_constant_sql("VALUES (1, 'a'), (1, 'a'), (NULL, 'b')")
            .expect("supported VALUES");
        assert_eq!(plan.rows.len(), 3);
        assert_eq!(plan.rows[0], plan.rows[1]);
        assert_eq!(plan.output_columns[0].name, "column1");
        assert_eq!(plan.output_columns[0].data_type, SqlDataType::Int64);
        assert!(plan.output_columns[0].nullable);
        assert_eq!(plan.output_columns[1].data_type, SqlDataType::Utf8);
        assert!(!plan.output_columns[1].nullable);
        assert!(matches!(
            plan.rows[2][0].root.kind,
            TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Null {
                    data_type: RuntimeScalarTypeV1::Int64
                }
            }
        ));
        for row in &plan.rows {
            for cell in row {
                cell.validate().expect("normalized program");
            }
        }
        let typed = validate_supported_constant_sql("VALUES (CAST(NULL AS DOUBLE)), (1.0)")
            .expect("supported typed NULL");
        assert!(typed.output_columns[0].nullable);
        assert_eq!(typed.output_columns[0].data_type, SqlDataType::Float64);
        let typed_int = validate_supported_constant_sql("VALUES (CAST(NULL AS BIGINT)), (1)")
            .expect("supported integer typed NULL");
        assert!(typed_int.output_columns[0].nullable);
        assert_eq!(typed_int.output_columns[0].data_type, SqlDataType::Int64);
        typed_int.rows[0][0].validate().expect("typed NULL program");
        let select_null = validate_supported_constant_sql("SELECT CAST(NULL AS BIGINT) AS n")
            .expect("supported typed NULL select");
        assert!(select_null.output_columns[0].nullable);
        assert_eq!(select_null.output_columns[0].data_type, SqlDataType::Int64);
    }

    #[test]
    fn source_free_signed_integer_literals_are_exact_and_bounded() {
        let plan = validate_supported_constant_sql(
            "VALUES (-9007199254740992), (1), (-9223372036854775808), (-0)",
        )
        .unwrap();
        for (row, expected) in plan.rows.iter().zip([-9007199254740992, 1, i64::MIN, 0]) {
            assert_eq!(row[0].root.result_type, RuntimeScalarTypeV1::Int64);
            assert!(!row[0].root.nullable);
            assert!(matches!(&row[0].root.kind,
                TypedExprKindV1::Literal { value: ScalarLiteralV1::Int64(value) } if *value == expected));
        }
        validate_supported_constant_binding(
            "VALUES (-9007199254740992), (1), (-9223372036854775808), (-0)",
            &plan,
        )
        .unwrap();
        assert!(validate_supported_constant_sql("SELECT -1 AS n").is_ok());
        assert!(validate_supported_constant_sql("SELECT -1.0 AS n").is_ok());
        for sql in [
            "VALUES (-9223372036854775809)",
            "VALUES (9223372036854775808)",
            "VALUES (-(1 + 2))",
        ] {
            assert!(validate_supported_constant_sql(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn source_free_validation_rejects_unbound_unsafe_and_unrepresented_shapes() {
        for sql in [
            "SELECT missing",
            "SELECT t.missing",
            "SELECT *",
            "SELECT random()",
            "SELECT sum(1)",
            "SELECT (SELECT 1)",
            "SELECT 1 FROM missing",
            "WITH c AS (SELECT 1) SELECT 1",
            "SELECT DISTINCT 1",
            "SELECT 1 GROUP BY 1",
            "SELECT 1 ORDER BY 1",
            "SELECT 1 LIMIT 1",
            "SELECT 1 WHERE 1",
            "SELECT NULL",
            "VALUES (NULL)",
            "VALUES (1), (1, 2)",
            "VALUES (1), ('a')",
            "VALUES (1), (1.0)",
            "SELECT CASE WHEN 1 BETWEEN 0 AND 2 THEN 1 ELSE 0 END",
        ] {
            assert!(
                validate_supported_constant_sql(sql).is_err(),
                "unexpectedly accepted: {sql}"
            );
        }
    }
}
