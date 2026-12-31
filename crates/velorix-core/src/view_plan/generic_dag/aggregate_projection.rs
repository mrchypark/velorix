//! Bind aggregate leaves against the original source, then compile arithmetic
//! against the aggregate output alone. Neither SELECT aliases nor private slot
//! names are in scope while resolving SQL references.
use super::*;

fn is_aggregate(expr: &Expr) -> bool {
    let Expr::Function(call) = expr else {
        return false;
    };
    single_object_name_identifier(&call.name).is_some_and(|name| {
        matches!(
            name.to_ascii_uppercase().as_str(),
            "COUNT"
                | "SUM"
                | "MIN"
                | "MAX"
                | "AVG"
                | "MEDIAN"
                | "PERCENTILE_CONT"
                | "QUANTILE_CONT"
                | "BIT_AND"
                | "BIT_OR"
                | "BIT_XOR"
        )
    })
}

fn type_argument(expr: &Expr) -> Result<Option<&Expr>, ViewPlanError> {
    let Expr::Function(call) = expr else {
        return Ok(None);
    };
    let [part] = call.name.0.as_slice() else {
        return Ok(None);
    };
    if !part
        .as_ident()
        .is_some_and(|id| canonical_identifier(id) == "arrow_typeof")
    {
        return Ok(None);
    }
    if let FunctionArguments::List(args) = &call.args {
        validate_aggregate_modifiers(call, args, false)?;
        if let [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] = args.args.as_slice() {
            if is_aggregate(arg) {
                return Ok(Some(arg));
            }
        }
    }
    unsupported("post-aggregate arrow_typeof requires exactly one aggregate")
}

pub(super) fn has_aggregate(items: &[SelectItem]) -> bool {
    items.iter().any(|item| {
        let (SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }) = item else {
            return false;
        };
        // Look through arithmetic, not through aggregate arguments, subqueries
        // or arbitrary scalar functions. Do not recurse on long operator chains.
        let mut pending = vec![expr];
        while let Some(expr) = pending.pop() {
            match expr {
                Expr::Nested(inner) | Expr::UnaryOp { expr: inner, .. } => pending.push(inner),
                Expr::BinaryOp { left, right, .. } => {
                    pending.push(left);
                    pending.push(right);
                }
                Expr::Function(_)
                    if is_aggregate(expr) || matches!(type_argument(expr), Ok(Some(_))) =>
                {
                    return true
                }
                _ => {}
            }
        }
        false
    })
}

struct Output {
    name: Ident,
    expr: Expr,
    type_of: bool,
}

#[derive(Default)]
pub(super) struct AggregateProjection {
    pub(super) slots: Vec<SelectItem>,
    outputs: Vec<Output>,
    hidden_key: bool,
}

struct Input<'a> {
    scope: &'a GenericDagScopeV1,
    groups: &'a [Expr],
    keys: &'a [GenericDagExprV1],
}

pub(super) fn extract(
    items: &[SelectItem],
    scope: &GenericDagScopeV1,
    groups: &[Expr],
    keys: &[GenericDagExprV1],
) -> Result<Option<AggregateProjection>, ViewPlanError> {
    if items.iter().all(|item| match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
            is_aggregate(expr) || groups.contains(expr)
        }
        _ => false,
    }) {
        return Ok(None);
    }

    let input = Input {
        scope,
        groups,
        keys,
    };
    let mut project = AggregateProjection::default();
    // parse_single_query already charged the entire original syntax, including
    // repeated calls. Both lowered stages use the same Planner::compile budget.
    for item in items {
        let (original, name) = projection(item)?;
        let inspected = type_argument(original)?;
        let expr = project.rewrite(inspected.unwrap_or(original), &input, 0)?;
        let name = match item {
            SelectItem::UnnamedExpr(Expr::Identifier(_) | Expr::CompoundIdentifier(_))
            | SelectItem::ExprWithAlias { .. } => name,
            _ if !groups.is_empty() => Ident::with_quote(
                '"',
                render_name(original, scope, NameContext::GroupedOutput)?,
            ),
            _ => Ident::with_quote('"', bound_name(original, scope)?),
        };
        project.outputs.push(Output {
            name,
            expr,
            type_of: inspected.is_some(),
        });
    }
    // A constant-only Project still needs one input row per distinct tuple.
    // Keep one private field for the nonempty aggregate schema, not a COUNT:
    // the aggregate retains *all* group keys and Project drops the field.
    if let (true, Some(key)) = (project.slots.is_empty(), groups.first()) {
        project.slot(key)?;
        project.hidden_key = true;
    }
    Ok(Some(project))
}

impl AggregateProjection {
    // First occurrence determines the ordinal, independent of SQL aliases and
    // map iteration order. Compare ASTs, not rendered SQL or accumulator kinds.
    fn slot(&mut self, expr: &Expr) -> Result<Expr, ViewPlanError> {
        for slot in &self.slots {
            if let SelectItem::ExprWithAlias {
                expr: existing,
                alias,
            } = slot
            {
                if existing == expr {
                    return Ok(Expr::Identifier(alias.clone()));
                }
            }
        }
        if self.slots.len() >= crate::view_contract::MAX_RELATION_COLUMNS {
            return unsupported("generic DAG aggregate slot width is invalid");
        }
        let alias = Ident::new(format!("__velorix_aggregate_{}", self.slots.len()));
        self.slots.push(SelectItem::ExprWithAlias {
            expr: expr.clone(),
            alias: alias.clone(),
        });
        Ok(Expr::Identifier(alias))
    }

    fn rewrite(
        &mut self,
        expr: &Expr,
        input: &Input<'_>,
        depth: usize,
    ) -> Result<Expr, ViewPlanError> {
        if depth > 64 {
            return unsupported("generic DAG aggregate projection nesting limit exceeded");
        }
        match expr {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
                let field = input.scope.resolve(expr)?;
                let Some(index) = input.keys.iter().position(
                    |key| matches!(key.bindings.as_slice(), [binding] if binding.field == field.id),
                ) else {
                    return unsupported("aggregate projection column is not a group key");
                };
                self.slot(&input.groups[index])
            }
            Expr::Function(_) if is_aggregate(expr) => self.slot(expr),
            Expr::Value(_) => Ok(expr.clone()),
            Expr::Nested(inner) => self.rewrite(inner, input, depth + 1),
            Expr::UnaryOp {
                op: op @ (UnaryOperator::Minus | UnaryOperator::Plus),
                expr,
            } => Ok(Expr::UnaryOp {
                op: *op,
                expr: Box::new(self.rewrite(expr, input, depth + 1)?),
            }),
            Expr::BinaryOp {
                left,
                op:
                    op @ (BinaryOperator::Plus
                    | BinaryOperator::Minus
                    | BinaryOperator::Multiply
                    | BinaryOperator::Divide
                    | BinaryOperator::Modulo),
                right,
            } => Ok(Expr::BinaryOp {
                left: Box::new(self.rewrite(left, input, depth + 1)?),
                op: op.clone(),
                right: Box::new(self.rewrite(right, input, depth + 1)?),
            }),
            _ => unsupported("unsupported generic DAG post-aggregate expression"),
        }
    }

    pub(super) fn finish(
        self,
        planner: &mut Planner<'_>,
        kind: GenericDagNodeKindV1,
        slots: Vec<(Ident, SqlDataType, bool)>,
        source: &GenericDagScopeV1,
    ) -> Result<PlannedSource, ViewPlanError> {
        let aggregate = planner.push(kind, slots, None)?;
        let mut expressions = Vec::with_capacity(self.outputs.len());
        let mut columns = Vec::with_capacity(self.outputs.len());
        for Output {
            name,
            expr,
            type_of,
        } in self.outputs
        {
            let mut compiled = planner.compile(&expr, &aggregate.scope)?;
            if type_of {
                // Ask the existing Arrow type folder about the bound result,
                // not the input type (AVG and percentiles can change widths).
                compiled.program.root =
                    constant::arrow_type_literal(&expr, Some(compiled.program.root), None)?;
                compiled.bindings.clear();
                planner.budget.charge_typed(&compiled.program.root)?;
            }
            let root = &compiled.program.root;
            if self.hidden_key && root.result_type != RuntimeScalarTypeV1::Int64 {
                return unsupported("constant-only grouped projections require Int64 expressions");
            }
            columns.push((
                name,
                set_ops::scalar_sql_type(&root.result_type)?,
                // DF56 declares arrow_typeof nullable even though the folded
                // type name is a non-null literal.
                type_of || root.nullable,
            ));
            expressions.push(compiled);
        }
        Planner::validate_aggregate_names(&columns, source)?;
        planner.push(
            GenericDagNodeKindV1::Project {
                input: aggregate.node_id,
                expressions,
            },
            columns,
            None,
        )
    }
}

// DF56 names unaliased expressions by the bound arguments, not their SQL
// spelling. This is display metadata only; it is never reparsed for binding.
pub(super) fn bound_name(expr: &Expr, scope: &GenericDagScopeV1) -> Result<String, ViewPlanError> {
    render_name(expr, scope, NameContext::Ungrouped)
}

#[derive(Clone, Copy)]
enum NameContext {
    Ungrouped,
    GroupedOutput,
    GroupedOperand,
}

fn render_name(
    expr: &Expr,
    scope: &GenericDagScopeV1,
    context: NameContext,
) -> Result<String, ViewPlanError> {
    render_with(expr, context, &|column, qualify| {
        let field = scope.resolve(column)?;
        match &scope.qualifier {
            Some(q) if qualify => Ok(format!("{}.{}", canonical_identifier(q), field.name)),
            _ => Ok(field.name.clone()),
        }
    })
}

// A grouped projection may be admitted as either TypedMap or NativeDag.
// Binding is plan-specific; names of equivalent bound expressions are not.
pub(in crate::view_plan) fn grouped_column_name(
    expr: &Expr,
    catalog: &VelorixRelationCatalogV1,
    alias: &str,
) -> Result<String, ViewPlanError> {
    render_with(expr, NameContext::GroupedOutput, &|column, qualify| {
        let Some(field) = expression_catalog_column(column, catalog, Some(alias)) else {
            return unsupported("grouped projection requires registered columns");
        };
        Ok(if qualify {
            format!("{alias}.{}", field.name)
        } else {
            field.name.clone()
        })
    })
}

fn render_with(
    expr: &Expr,
    context: NameContext,
    resolve: &impl Fn(&Expr, bool) -> Result<String, ViewPlanError>,
) -> Result<String, ViewPlanError> {
    let grouped = !matches!(context, NameContext::Ungrouped);
    let child_context = if grouped {
        NameContext::GroupedOperand
    } else {
        NameContext::Ungrouped
    };
    let operand = |child: &Expr| render_with(child, child_context, resolve);
    Ok(match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
            // Unary plus returns the column itself. Only a column embedded in
            // an expression has its qualifier in the public field name.
            resolve(expr, !matches!(context, NameContext::GroupedOutput))?
        }
        Expr::Value(value) => match typed_literal_node(value)?.map(|node| node.kind) {
            Some(TypedExprKindV1::Literal { value }) => match value {
                ScalarLiteralV1::Int64(n) => format!("Int64({n})"),
                ScalarLiteralV1::Float64 { canonical_bits } => {
                    format!("Float64({})", f64::from_bits(canonical_bits))
                }
                ScalarLiteralV1::Boolean(b) => format!("Boolean({b})"),
                ScalarLiteralV1::Utf8 { value } => format!("Utf8(\"{value}\")"),
                _ => expr.to_string(),
            },
            _ => expr.to_string(),
        },
        Expr::BinaryOp { left, op, right } => {
            format!("{} {op} {}", operand(left)?, operand(right)?)
        }
        Expr::Nested(inner) => render_with(inner, context, resolve)?,
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } if grouped => render_with(expr, context, resolve)?,
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } if grouped => {
            // DF folds a direct numeric sign into the literal (including
            // i64::MIN), but displays a Negative node for any other child.
            if let Expr::Value(value) = expr.as_ref() {
                let mut signed = value.clone();
                if let SqlValue::Number(text, _) = &mut signed.value {
                    text.insert(0, '-');
                    return operand(&Expr::Value(signed));
                }
            }
            format!("(- {})", operand(expr)?)
        }
        Expr::UnaryOp { op, expr } => format!("{op}{}", operand(expr)?),
        Expr::Function(call) => {
            let FunctionArguments::List(args) = &call.args else {
                return unsupported("expected aggregate argument list");
            };
            if !args.clauses.is_empty() || !call.within_group.is_empty() {
                return Ok(expr.to_string());
            }
            let mut names = Vec::new();
            for arg in &args.args {
                names.push(match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(arg)) => operand(arg)?,
                    _ => arg.to_string(),
                });
            }
            let distinct = if matches!(args.duplicate_treatment, Some(DuplicateTreatment::Distinct))
            {
                "DISTINCT "
            } else {
                ""
            };
            format!(
                "{}({distinct}{})",
                call.name.to_string().to_ascii_lowercase(),
                names.join(",")
            )
        }
        _ => expr.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grouped_constants_keep_the_full_tuple_but_expose_only_the_projection() {
        let sql = r#"SELECT 15, 35 * 14 AS "Result"
                     FROM (VALUES (1, 2), (1, 2), (1, 3), (NULL, 3)) t(a, b)
                     GROUP BY a, a, b"#;
        let (planner, source, order) = prepare_generic_dag(sql, &[]).unwrap();
        assert!(order.is_empty());
        let [input, aggregate, project] = planner.nodes.as_slice() else {
            panic!("expected VALUES -> Aggregate -> Project");
        };
        let GenericDagNodeKindV1::Aggregate {
            group_keys,
            aggregates,
            output,
            ..
        } = &aggregate.kind
        else {
            panic!("expected grouped state");
        };
        assert!(aggregates.is_empty());
        assert_eq!(group_keys.len(), 3);
        for (key, index) in group_keys.iter().zip([0, 0, 1]) {
            assert_eq!(key.bindings[0].field, input.fields[index].id);
        }
        assert!(matches!(
            output.as_slice(),
            [GenericDagAggregateOutputV1::Group { index: 0 }]
        ));
        assert_eq!(aggregate.fields.len(), 1);
        assert!(aggregate.fields[0].nullable);
        let GenericDagNodeKindV1::Project { input, expressions } = &project.kind else {
            panic!("expected final projection");
        };
        assert_eq!(input, &aggregate.node_id);
        assert!(expressions.iter().all(|expr| expr.bindings.is_empty()));
        let columns = source_columns(&source);
        assert_eq!(columns.len(), 2);
        assert_eq!(columns[0].name, "Int64(15)");
        assert_eq!(columns[1].name, "Result");
        assert!(columns
            .iter()
            .all(|c| c.data_type == SqlDataType::Int64 && !c.nullable));
    }

    #[test]
    fn a_literal_without_grouping_does_not_create_aggregate_state() {
        let (planner, source, order) =
            prepare_generic_dag("SELECT 15 FROM (VALUES (1), (1)) t(k)", &[]).unwrap();
        assert!(order.is_empty());
        assert_eq!(planner.nodes.len(), 2);
        assert!(matches!(
            &planner.nodes[1].kind,
            GenericDagNodeKindV1::Project { .. }
        ));
        assert_eq!(source_columns(&source)[0].name, "15");
    }

    #[test]
    fn grouped_sign_names_distinguish_columns_operands_and_literals() {
        let sql = "SELECT (+t.k), -k, +k + -t.k, -(-k), +87, -9, - -63, -9223372036854775808
                   FROM (VALUES (1)) t(k) GROUP BY t.k";
        let columns = infer_generic_dag_output_columns(sql, &[]).unwrap();
        assert_eq!(
            columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            [
                "k",
                "(- t.k)",
                "t.k + (- t.k)",
                "(- (- t.k))",
                "Int64(87)",
                "Int64(-9)",
                "(- Int64(-63))",
                "Int64(-9223372036854775808)",
            ]
        );
    }

    #[test]
    fn hidden_key_cannot_be_referenced_or_bypass_grouped_projection_checks() {
        for sql in [
            "SELECT 15, __velorix_aggregate_0 FROM (VALUES (1)) t(k) GROUP BY k",
            "SELECT 15, 15 FROM (VALUES (1)) t(k) GROUP BY k",
            "SELECT k, +k FROM (VALUES (1)) t(k) GROUP BY k",
            "SELECT CAST(15 AS BIGINT) FROM (VALUES (1)) t(k) GROUP BY k",
            "SELECT NULL FROM (VALUES (1)) t(k) GROUP BY k",
            "SELECT 15 FROM (VALUES (1)) t(k) GROUP BY k + 1",
        ] {
            assert!(infer_generic_dag_output_columns(sql, &[]).is_err(), "{sql}");
        }
    }
}
