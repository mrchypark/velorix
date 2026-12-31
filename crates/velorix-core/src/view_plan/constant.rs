//! Source-free constant SQL validation; this does not admit or execute a view.

pub fn lower_constant_sql_with_decimal_mode(
    sql: &str,
    output_schema: &RelationSchema,
    parse_float_as_decimal: bool,
) -> Result<VelorixLogicalViewPlanV1, ViewPlanError> {
    lower_constant_sql_with_options(sql, output_schema, parse_float_as_decimal, None)
}

pub fn lower_constant_sql_with_options(
    sql: &str,
    output_schema: &RelationSchema,
    parse_float_as_decimal: bool,
    type_zone: Option<&str>,
) -> Result<VelorixLogicalViewPlanV1, ViewPlanError> {
    let plan = validate_constant_sql_with_options(sql, parse_float_as_decimal, type_zone)?;
    set_ops::validate_stage_output(output_schema, &plan.output_columns)?;
    finalize_logical_plan(set_ops::stage_logical_plan(
        sql,
        output_schema,
        VelorixLogicalViewExecutionV1::Constant {
            plan: Box::new(plan),
        },
    )?)
}

fn decimal_projection(
    expr: &Expr,
    budget: &mut ScalarExpressionBudget,
) -> Result<TypedExprProgramV1, ViewPlanError> {
    let (literal, negative) = match expr {
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => (expr.as_ref(), true),
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } => (expr.as_ref(), false),
        other => (other, false),
    };
    let Expr::Value(ValueWithSpan {
        value: SqlValue::Number(text, _),
        ..
    }) = literal
    else {
        if matches!(expr, Expr::Value(_)) || floating_math(expr, false) {
            return compile_constant_scalar(expr, budget);
        }
        return unsupported("decimal literal mode requires literal projections");
    };
    let digits = text.replace('_', "");
    let signed = if negative {
        format!("-{digits}")
    } else {
        digits
    };
    if signed.parse::<i64>().is_ok() {
        return compile_constant_scalar(expr, budget);
    }
    if signed.parse::<u64>().is_ok() {
        return unsupported("unsigned integer literal exceeds the signed literal range");
    }
    budget.charge(expr)?;
    let decimal =
        signed
            .parse::<bigdecimal::BigDecimal>()
            .map_err(|_| ViewPlanError::UnsupportedShape {
                reason: "invalid decimal literal".into(),
            })?;
    let digits = decimal.digits();
    let (unscaled, scale) = decimal.into_bigint_and_exponent();
    if !(0..=38).contains(&scale) || digits > 38 {
        return unsupported("decimal literal exceeds nonnegative-scale Decimal128");
    }
    let precision = digits.max(scale as u64) as u8;
    let scale = scale as i8;
    let unscaled = i128::try_from(unscaled).map_err(|_| ViewPlanError::UnsupportedShape {
        reason: "decimal literal overflow".into(),
    })?;
    let root = TypedExprNodeV1 {
        result_type: RuntimeScalarTypeV1::Decimal128 { precision, scale },
        nullable: false,
        kind: TypedExprKindV1::Literal {
            value: ScalarLiteralV1::Decimal128 {
                unscaled: unscaled.into(),
                precision,
                scale,
            },
        },
    };
    budget.charge_typed(&root)?;
    let program = TypedExprProgramV1 {
        encoding_version: TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1,
        root,
    };
    validate_constant_program(&program)?;
    Ok(program)
}

use super::*;

// Fixed intervals lower to integer offsets; dividing by a double lowers
// to Float64. Recover SQL provenance only for validated type inspection.
fn interval_expression(expr: &Expr, node: &TypedExprNodeV1) -> Result<bool, ViewPlanError> {
    use sqlparser::ast::BinaryOperator::{Divide, Minus, Plus};
    use RuntimeScalarTypeV1 as T;
    match (expr, &node.kind) {
        (Expr::Interval(_), _) => Ok(true),
        (Expr::Nested(inner), _) => interval_expression(inner, node),
        (
            Expr::BinaryOp {
                left,
                op: op @ (Plus | Minus | Divide),
                right,
            },
            TypedExprKindV1::Call { function, args },
        ) if args.len() == 2 && matches!(node.result_type, T::Int64 | T::Float64) => {
            let l = interval_expression(left, &args[0])?;
            let r = interval_expression(right, &args[1])?;
            if !l && !r {
                return Ok(false);
            }
            if *op == Divide {
                if r || *function != BuiltinScalarFunctionV1::DivideFloat64
                    || args[1].result_type != T::Float64
                {
                    return unsupported("interval division requires a Float64 divisor");
                }
            } else if l != r {
                return unsupported("ambiguous mixed interval type");
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn timestamp_type(
    expr: &Expr,
    zone: Option<&str>,
) -> Result<arrow::datatypes::DataType, ViewPlanError> {
    use arrow::datatypes::{DataType, TimeUnit::*};
    let mut expr = expr;
    loop {
        match expr {
            Expr::Nested(inner) => expr = inner,
            Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("date_trunc") => {
                let FunctionArguments::List(list) = &f.args else {
                    break;
                };
                let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(value))) = list.args.last()
                else {
                    break;
                };
                expr = value;
            }
            Expr::Function(f) => {
                let unit = match f.name.to_string().to_ascii_lowercase().as_str() {
                    "to_timestamp_seconds" => Second,
                    "to_timestamp_millis" => Millisecond,
                    "to_timestamp_micros" => Microsecond,
                    "to_timestamp_nanos" | "to_timestamp" => Nanosecond,
                    _ => break,
                };
                return Ok(DataType::Timestamp(unit, zone.map(Into::into)));
            }
            _ => break,
        }
    }
    if zone.is_some() && uses_session_timestamp(expr)? {
        return unsupported("cannot infer nested session timestamp type");
    }
    Ok(DataType::Timestamp(Nanosecond, None))
}

pub(super) fn arrow_type_literal(
    expr: &Expr,
    input: Option<TypedExprNodeV1>,
    zone: Option<&str>,
) -> Result<TypedExprNodeV1, ViewPlanError> {
    use arrow::datatypes::{DataType as A, TimeUnit};
    use RuntimeScalarTypeV1 as T;
    let physical = if let Some(node) = input {
        // A folded expression disappears from the final program. Validate it
        // first so an invalid nested call cannot evade admission.
        typed_expr::validate_typed_expr_node(&node).map_err(|e| {
            ViewPlanError::UnsupportedShape {
                reason: format!("invalid arrow_typeof argument: {e}"),
            }
        })?;
        match node.result_type {
            T::Null => A::Null,
            T::Boolean => A::Boolean,
            T::Int8 => A::Int8,
            T::Int16 => A::Int16,
            T::Int32 => A::Int32,
            T::Int64 | T::Float64 if interval_expression(expr, &node)? => {
                A::Interval(arrow::datatypes::IntervalUnit::MonthDayNano)
            }
            T::Int64 if matches!(&node.kind, TypedExprKindV1::Call{function:BuiltinScalarFunctionV1::SubtractInt64,args} if args.iter().all(|arg|arg.result_type==T::TimestampNanosecond)) => {
                A::Duration(TimeUnit::Nanosecond)
            }
            T::Int64 => A::Int64,
            T::UInt8 => A::UInt8,
            T::UInt16 => A::UInt16,
            T::UInt32 => A::UInt32,
            T::UInt64 => A::UInt64,
            T::Float32 => A::Float32,
            T::Float64 => A::Float64,
            T::Decimal128 { precision, scale } => A::Decimal128(precision, scale),
            T::Utf8 => A::Utf8,
            T::Date32 => A::Date32,
            T::TimestampNanosecond => timestamp_type(expr, zone)?,
        }
    } else {
        A::Null
    };
    Ok(TypedExprNodeV1 {
        result_type: T::Utf8,
        nullable: false,
        kind: TypedExprKindV1::Literal {
            value: ScalarLiteralV1::Utf8 {
                value: physical.to_string(),
            },
        },
    })
}

/// Fold exact decimal constants without an intermediate floating point value.
pub(super) fn round_decimal_literal(
    args: &[TypedExprNodeV1],
) -> Result<TypedExprNodeV1, ViewPlanError> {
    use ScalarLiteralV1 as L;
    let (input, digits) = match args {
        [arg] => (arg, Some(0)),
        [arg, scale] => (
            arg,
            match &scale.kind {
                TypedExprKindV1::Literal { value: L::Int64(n) } => Some(
                    i32::try_from(*n).map_err(|_| ViewPlanError::UnsupportedShape {
                        reason: "decimal ROUND scale must fit Int32".into(),
                    })?,
                ),
                TypedExprKindV1::Literal {
                    value: L::Null { .. },
                } => None,
                _ => return unsupported("decimal ROUND requires a literal scale"),
            },
        ),
        _ => return unsupported("decimal ROUND requires one or two arguments"),
    };
    let RuntimeScalarTypeV1::Decimal128 { precision, scale } = input.result_type else {
        return unsupported("decimal ROUND requires Decimal128");
    };
    if !(1..=38).contains(&precision) || !(0..=precision as i8).contains(&scale) {
        return unsupported("unsupported decimal ROUND precision or scale");
    }
    let places = digits.unwrap_or(i32::from(scale));
    let out_scale = places.clamp(0, i32::from(scale)) as i8;
    let carry = digits.is_none()
        || (scale == 0 && places < 0 && places.unsigned_abs() <= u32::from(precision));
    let out_precision = (precision + u8::from(carry)).min(38);
    let data_type = RuntimeScalarTypeV1::Decimal128 {
        precision: out_precision,
        scale: out_scale,
    };
    let value = match &input.kind {
        TypedExprKindV1::Literal {
            value: L::Null { .. },
        } => L::Null { data_type },
        TypedExprKindV1::Literal {
            value: L::Decimal128 { .. },
        } if digits.is_none() => L::Null { data_type },
        TypedExprKindV1::Literal {
            value: L::Decimal128 { unscaled, .. },
        } => {
            let removed = i64::from(scale) - i64::from(places);
            let n = unscaled.value();
            let rounded = if removed <= 0 {
                n
            } else if removed > i64::from(precision) {
                0
            } else {
                // Compare the remainder instead of adding half the divisor to
                // the input: a valid 38-digit operand can be near i128::MAX.
                let divisor = 10_i128.pow(removed as u32);
                let bump = if (n % divisor).abs() >= divisor / 2 {
                    n.signum()
                } else {
                    0
                };
                let whole = n / divisor + bump;
                whole
                    .checked_mul(10_i128.pow(places.min(0).unsigned_abs()))
                    .ok_or_else(|| ViewPlanError::UnsupportedShape {
                        reason: "decimal ROUND overflow".into(),
                    })?
            };
            if rounded.unsigned_abs() >= 10_u128.pow(u32::from(out_precision)) {
                return unsupported("decimal ROUND exceeds output precision");
            }
            L::Decimal128 {
                unscaled: rounded.into(),
                precision: out_precision,
                scale: out_scale,
            }
        }
        _ => return unsupported("decimal ROUND currently requires a constant operand"),
    };
    Ok(TypedExprNodeV1 {
        result_type: data_type,
        nullable: matches!(value, L::Null { .. }),
        kind: TypedExprKindV1::Literal { value },
    })
}

pub(super) fn decimal_literal_cast(
    info: &sqlparser::ast::ExactNumberInfo,
    input: TypedExprNodeV1,
) -> Result<TypedExprNodeV1, ViewPlanError> {
    use arrow::array::{Array, ArrayRef, Decimal128Array, Float64Array, Int64Array, StringArray};
    use arrow::compute::{cast_with_options, CastOptions};
    use sqlparser::ast::ExactNumberInfo;
    use ScalarLiteralV1 as L;
    let (precision, scale) = match *info {
        ExactNumberInfo::None => (38, 10),
        ExactNumberInfo::Precision(p) => (p, 0),
        ExactNumberInfo::PrecisionAndScale(p, s) => (p, s),
    };
    if !(1..=38).contains(&precision) || !(0..=precision as i64).contains(&scale) {
        return unsupported("decimal cast requires 1..=38 precision and 0..=precision scale");
    }
    let (precision, scale) = (precision as u8, scale as i8);
    let data_type = RuntimeScalarTypeV1::Decimal128 { precision, scale };
    let TypedExprKindV1::Literal { value } = input.kind else {
        return unsupported("constant decimal cast requires a literal");
    };
    let value = if matches!(value, L::Null { .. }) {
        L::Null { data_type }
    } else {
        let invalid = |_| ViewPlanError::UnsupportedShape {
            reason: "invalid or out-of-range Decimal128 cast".into(),
        };
        let array: ArrayRef = match value {
            L::Int64(n) => std::sync::Arc::new(Int64Array::from(vec![n])),
            L::Float64 { canonical_bits } => {
                std::sync::Arc::new(Float64Array::from(vec![f64::from_bits(canonical_bits)]))
            }
            L::Utf8 { value } => std::sync::Arc::new(StringArray::from(vec![value])),
            L::Decimal128 {
                unscaled,
                precision,
                scale,
            } => std::sync::Arc::new(
                Decimal128Array::from(vec![unscaled.value()])
                    .with_precision_and_scale(precision, scale)
                    .map_err(invalid)?,
            ),
            _ => return unsupported("unsupported decimal literal input type"),
        };
        let converted = cast_with_options(
            &array,
            &arrow::datatypes::DataType::Decimal128(precision, scale),
            &CastOptions {
                safe: false,
                ..Default::default()
            },
        )
        .map_err(invalid)?;
        let Some(values) = converted.as_any().downcast_ref::<Decimal128Array>() else {
            return unsupported("decimal cast did not produce Decimal128");
        };
        if values.is_null(0) {
            return unsupported("decimal cast lost a non-null value");
        }
        L::Decimal128 {
            unscaled: values.value(0).into(),
            precision,
            scale,
        }
    };
    Ok(TypedExprNodeV1 {
        result_type: data_type,
        nullable: matches!(value, L::Null { .. }),
        kind: TypedExprKindV1::Literal { value },
    })
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SupportedConstantPlanV1 {
    pub schema_version: u32,
    pub parse_float_as_decimal: bool,
    /// Session zone for timestamp type inspection and constant expressions.
    pub type_zone: Option<String>,
    pub rows: Vec<Vec<TypedExprProgramV1>>,
    pub output_columns: Vec<ColumnSchema>,
    pub predicate: Option<TypedExprProgramV1>,
}

/// Compile a source-free SELECT or VALUES, folding supported typed literals.
pub fn validate_supported_constant_sql(
    sql: &str,
) -> Result<SupportedConstantPlanV1, ViewPlanError> {
    validate_constant_sql_with_decimal_mode(sql, false)
}

/// Bind the literal parsing policy into the attested constant plan.
pub fn validate_constant_sql_with_decimal_mode(
    sql: &str,
    parse_float_as_decimal: bool,
) -> Result<SupportedConstantPlanV1, ViewPlanError> {
    validate_constant_sql_with_options(sql, parse_float_as_decimal, None)
}

fn validate_constant_options(
    parse_float_as_decimal: bool,
    type_zone: Option<&str>,
) -> Result<(), ViewPlanError> {
    if let Some(zone) = type_zone {
        if zone.len() > 128 || zone.parse::<arrow::array::timezone::Tz>().is_err() {
            return unsupported("invalid session timezone");
        }
        if parse_float_as_decimal {
            return unsupported("combined decimal and timezone mode is not supported");
        }
    }
    Ok(())
}

// The typed IR shares TimestampFromEpochSeconds between to_timestamp and
// naive constructors. Check provenance before walking it: lowering can
// duplicate operands (BETWEEN) or rebalance them (AND/OR).
fn uses_session_timestamp(expr: &Expr) -> Result<bool, ViewPlanError> {
    use std::ops::ControlFlow;
    let mut zoned = false;
    let mut ambiguous = false;
    let _ = sqlparser::ast::visit_expressions(expr, |part| {
        match part {
            Expr::Function(f) => match f.name.to_string().to_ascii_lowercase().as_str() {
                "to_timestamp"
                | "to_timestamp_seconds"
                | "to_timestamp_millis"
                | "to_timestamp_micros"
                | "to_timestamp_nanos" => zoned = true,
                "arrow_cast" | "date_bin" => ambiguous = true,
                _ => {}
            },
            Expr::Cast {
                data_type: sqlparser::ast::DataType::Timestamp(..),
                ..
            } => ambiguous = true,
            Expr::TypedString(s)
                if matches!(s.data_type, sqlparser::ast::DataType::Timestamp(..)) =>
            {
                ambiguous = true;
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
    if zoned && ambiguous {
        return unsupported("mixed session and naive timestamp constructors are unsupported");
    }
    Ok(zoned)
}

// An integer to_timestamp argument is a Unix second, not local calendar
// text. At fixed UTC, dropping the zone preserves its wall time and the
// default nanosecond cast loses no precision. Only prove the whole cast:
// never exempt a subtree from the mixed-constructor check in its parent.
fn utc_epoch_cast(mut expr: &Expr, zone: &str) -> bool {
    if !matches!(zone, "+00:00" | "UTC") {
        return false;
    }
    while let Expr::Nested(inner) = expr {
        expr = inner;
    }
    let Expr::Cast {
        kind: CastKind::Cast | CastKind::DoubleColon,
        expr: input,
        data_type: DataType::Timestamp(None, sqlparser::ast::TimezoneInfo::None),
        format: None,
        ..
    } = expr
    else {
        return false;
    };
    let Expr::Function(call) = input.as_ref() else {
        return false;
    };
    let FunctionArguments::List(list) = &call.args else {
        return false;
    };
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] = list.args.as_slice() else {
        return false;
    };
    let magnitude = match arg {
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => expr.as_ref(),
        other => other,
    };
    matches!(magnitude, Expr::Value(ValueWithSpan {
        value: SqlValue::Number(text, false), ..
    }) if call.name.to_string().eq_ignore_ascii_case("to_timestamp")
        && text.parse::<i64>().ok().and_then(|s| s.checked_mul(1_000_000_000)).is_some())
}

fn compile_session_constant(
    expr: &Expr,
    budget: &mut ScalarExpressionBudget,
    zone: Option<&str>,
) -> Result<TypedExprProgramV1, ViewPlanError> {
    let mut program = compile_constant_with_type_zone(expr, budget, zone)?;
    if let Some(zone) = zone {
        if !utc_epoch_cast(expr, zone) && uses_session_timestamp(expr)? {
            fold_session_timestamps(&mut program.root, zone)?;
        }
    }
    Ok(program)
}

// Fold only after charging and validating the original expression. Operations
// on instants are safe; calendar operations would evaluate in naive UTC.
#[recursive::recursive]
fn fold_session_timestamps(root: &mut TypedExprNodeV1, zone: &str) -> Result<(), ViewPlanError> {
    use BuiltinScalarFunctionV1 as F;
    let (function, args) = match &mut root.kind {
        TypedExprKindV1::Call { function, args } => (Some(*function), args),
        TypedExprKindV1::UdfCall { args, .. } => (None, args),
        _ => return Ok(()),
    };
    for arg in args.iter_mut() {
        fold_session_timestamps(arg, zone)?;
    }
    if function == Some(F::TimestampFromEpochSeconds) {
        return fold_session_timestamp(root, zone);
    }
    let timestamp = RuntimeScalarTypeV1::TimestampNanosecond;
    if root.result_type != timestamp && !args.iter().any(|a| a.result_type == timestamp) {
        return Ok(());
    }
    match function {
        Some(
            F::EqualScalar
            | F::NotEqualScalar
            | F::LessScalar
            | F::LessEqualScalar
            | F::GreaterScalar
            | F::GreaterEqualScalar
            | F::InListScalar
            | F::IsNullScalar
            | F::CaseTimestampNanosecond
            | F::CoalesceTimestampNanosecond
            | F::GreatestTimestampNanosecond
            | F::LeastTimestampNanosecond,
        ) => Ok(()),
        _ => unsupported("unsupported operation on a session timestamp"),
    }
}

// Arrow interprets naive text in the session zone and preserves explicit instants.
fn fold_session_timestamp(root: &mut TypedExprNodeV1, zone: &str) -> Result<(), ViewPlanError> {
    use arrow::array::{Array, StringArray, TimestampNanosecondArray};
    use arrow::compute::{cast_with_options, CastOptions};
    use arrow::datatypes::{DataType, TimeUnit};

    let TypedExprKindV1::Call {
        function: BuiltinScalarFunctionV1::TimestampFromEpochSeconds,
        args,
    } = &root.kind
    else {
        return unsupported("expected a typed to_timestamp call");
    };
    let [TypedExprNodeV1 {
        kind:
            TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Utf8 { value },
            },
        ..
    }] = args.as_slice()
    else {
        return unsupported("session to_timestamp requires a single string literal");
    };
    let converted = cast_with_options(
        &StringArray::from(vec![value.as_str()]),
        &DataType::Timestamp(TimeUnit::Nanosecond, Some(zone.into())),
        &CastOptions {
            safe: false,
            ..Default::default()
        },
    )
    .map_err(|_| ViewPlanError::UnsupportedShape {
        reason: "invalid or out-of-range session timestamp".into(),
    })?;
    let Some(values) = converted
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
    else {
        return unsupported("session timestamp cast did not produce nanoseconds");
    };
    if values.is_null(0) {
        return unsupported("session timestamp cast lost a non-null value");
    }
    root.kind = TypedExprKindV1::Literal {
        value: ScalarLiteralV1::TimestampNanosecond(values.value(0)),
    };
    Ok(())
}

fn constant_output_type(
    root: &TypedExprNodeV1,
    zone: Option<&str>,
) -> Result<SqlDataType, ViewPlanError> {
    // Follow only timestamp-valued branches, never a CASE condition. Naive
    // constructors remain calls; only the session fold emits instant literals.
    if let Some(zone) = zone {
        let mut pending = vec![root];
        while let Some(node) = pending.pop() {
            if node.result_type != RuntimeScalarTypeV1::TimestampNanosecond {
                continue;
            }
            match &node.kind {
                TypedExprKindV1::Literal {
                    value: ScalarLiteralV1::TimestampNanosecond(_),
                } => {
                    return Ok(SqlDataType::Timestamp {
                        timezone: Some(zone.into()),
                    })
                }
                TypedExprKindV1::Call { args, .. } => pending.extend(args),
                _ => {}
            }
        }
    }
    set_ops::scalar_sql_type(&root.result_type)
}

// Only a projection of a plain no-FROM SELECT has the implicit singleton
// required here. This is a global aggregate reduction, not a scalar function:
// its one untyped NULL sample contributes no values, and DF56 preserves the
// Null result type. Never install this fold in WHERE, VALUES or scalar calls.
fn fold_implicit_null_percentile(
    expr: &Expr,
    budget: &mut ScalarExpressionBudget,
    zone: Option<&str>,
) -> Result<Option<TypedExprProgramV1>, ViewPlanError> {
    fn named_call<'a>(
        mut expr: &'a Expr,
        name: &str,
    ) -> Option<(&'a Function, &'a FunctionArgumentList)> {
        while let Expr::Nested(inner) = expr {
            expr = inner;
        }
        let Expr::Function(call) = expr else {
            return None;
        };
        let [part] = call.name.0.as_slice() else {
            return None;
        };
        let ident = part.as_ident()?;
        if ident.quote_style.is_some() || !ident.value.eq_ignore_ascii_case(name) {
            return None;
        }
        let FunctionArguments::List(args) = &call.args else {
            return None;
        };
        Some((call, args))
    }

    let wrapper = named_call(expr, "arrow_typeof");
    let aggregate = if let Some((_, args)) = wrapper {
        let [FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))] = args.args.as_slice() else {
            return Ok(None);
        };
        inner
    } else {
        expr
    };
    let Some((call, args)) = named_call(aggregate, "percentile_cont") else {
        return Ok(None);
    };
    // Charge the original tree, including any type inspection, before erasing it.
    budget.charge(expr)?;
    validate_aggregate_modifiers(call, args, false)?;
    if let Some((outer, arguments)) = wrapper {
        validate_aggregate_modifiers(outer, arguments, false)?;
    }
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(sample)), FunctionArg::Unnamed(FunctionArgExpr::Expr(probability))] =
        args.args.as_slice()
    else {
        return unsupported("implicit percentile_cont requires two positional arguments");
    };
    if !is_untyped_null(sample) {
        return unsupported("implicit percentile fold requires an untyped NULL sample");
    }
    let mut literal = probability;
    while let Expr::Nested(inner)
    | Expr::UnaryOp {
        op: UnaryOperator::Plus,
        expr: inner,
    } = literal
    {
        literal = inner;
    }
    let Expr::Value(ValueWithSpan {
        value: SqlValue::Number(text, false),
        ..
    }) = literal
    else {
        return unsupported("implicit percentile requires a numeric literal");
    };
    if !text
        .parse::<f64>()
        .is_ok_and(|p| p.is_finite() && (0.0..=1.0).contains(&p))
    {
        return unsupported("implicit percentile must be finite and in [0, 1]");
    }
    let null = TypedExprNodeV1 {
        result_type: RuntimeScalarTypeV1::Null,
        nullable: true,
        kind: TypedExprKindV1::Literal {
            value: ScalarLiteralV1::Null {
                data_type: RuntimeScalarTypeV1::Null,
            },
        },
    };
    let root = if wrapper.is_some() {
        arrow_type_literal(aggregate, Some(null), zone)?
    } else {
        null
    };
    budget.charge_typed(&root)?;
    Ok(Some(TypedExprProgramV1 {
        encoding_version: TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1,
        root,
    }))
}

pub fn validate_constant_sql_with_options(
    sql: &str,
    parse_float_as_decimal: bool,
    type_zone: Option<&str>,
) -> Result<SupportedConstantPlanV1, ViewPlanError> {
    validate_constant_options(parse_float_as_decimal, type_zone)?;
    let query = parse_single_query(sql)?;
    validate_query_level_clauses(&query, false)?;
    if type_zone.is_some() && !matches!(query.body.as_ref(),SetExpr::Select(s) if s.from.is_empty())
    {
        return unsupported("session type timezone requires a source-free SELECT");
    }
    if parse_float_as_decimal
        && !matches!(query.body.as_ref(), SetExpr::Select(s) if s.from.is_empty() && s.selection.is_none())
    {
        return unsupported("decimal literal mode requires a source-free projection without WHERE");
    }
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
            let mut implicit_aggregate = false;
            for item in &select.projection {
                let (expr, name) = match item {
                    SelectItem::UnnamedExpr(expr) => (expr, expr.to_string()),
                    SelectItem::ExprWithAlias { expr, alias } => (expr, alias.value.clone()),
                    _ => return unsupported("constant SELECT requires scalar projections"),
                };
                if is_untyped_null(expr) {
                    return unsupported("constant SELECT NULL requires an explicit supported type");
                }
                let program = if parse_float_as_decimal {
                    decimal_projection(expr, &mut budget)?
                } else if let Some(program) =
                    fold_implicit_null_percentile(expr, &mut budget, type_zone)?
                {
                    if select.selection.is_some() {
                        return unsupported("implicit percentile requires an unfiltered singleton");
                    }
                    implicit_aggregate = true;
                    program
                } else {
                    compile_session_constant(expr, &mut budget, type_zone)?
                };
                columns.push(ColumnSchema {
                    name,
                    data_type: constant_output_type(&program.root, type_zone)?,
                    nullable: program.root.nullable,
                });
                row.push(program);
            }
            if implicit_aggregate {
                // Apply SQL identifier folding to the entire aggregate output,
                // including scalar siblings, before checking for collisions.
                for (item, column) in select.projection.iter().zip(&mut columns) {
                    if matches!(item, SelectItem::ExprWithAlias { alias, .. } if alias.quote_style.is_none())
                    {
                        column.name.make_ascii_lowercase();
                    }
                }
            }
            validate_column_names(&columns)?;
            let predicate = select
                .selection
                .as_ref()
                .map(|expr| compile_session_constant(expr, &mut budget, type_zone))
                .transpose()?;
            if predicate
                .as_ref()
                .is_some_and(|program| program.root.result_type != RuntimeScalarTypeV1::Boolean)
            {
                return unsupported("constant SELECT WHERE requires a Boolean expression");
            }
            Ok(SupportedConstantPlanV1 {
                schema_version: 1,
                parse_float_as_decimal,
                type_zone: type_zone.map(str::to_owned),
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
    validate_constant_options(plan.parse_float_as_decimal, plan.type_zone.as_deref())?;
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
            if constant_output_type(&program.root, plan.type_zone.as_deref())? != column.data_type {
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
    if &validate_constant_sql_with_options(
        sql,
        plan.parse_float_as_decimal,
        plan.type_zone.as_deref(),
    )? != plan
    {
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
        parse_float_as_decimal: false,
        type_zone: None,
        rows,
        output_columns: columns,
        predicate: None,
    })
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_decimal_preserves_exact_ties_and_validates_carry() {
        for (expr, want, p, s) in [
            ("'99'::decimal(2,0), -1", 100_i128, 3, 0),
            ("-2.5::decimal(2,1), 0", -3, 2, 0),
            ("'-123.45'::decimal(5,2), 1", -1235, 5, 1),
            (
                "'9007199254740993.005'::decimal(20,3), 2",
                900719925474099301,
                20,
                2,
            ),
            ("'0.0001'::decimal(4,4), 20", 1, 4, 4),
            ("'123.45'::decimal(5,2), -2147483648", 0, 5, 0),
            (
                "'9999999999999999999999999999999999999.9'::decimal(38,1)",
                10_i128.pow(37),
                38,
                0,
            ),
        ] {
            let plan = validate_supported_constant_sql(&format!("select round({expr})")).unwrap();
            let TypedExprKindV1::Literal {
                value:
                    ScalarLiteralV1::Decimal128 {
                        unscaled,
                        precision,
                        scale,
                    },
            } = &plan.rows[0][0].root.kind
            else {
                panic!("{expr}")
            };
            assert_eq!(
                (unscaled.value(), *precision, *scale),
                (want, p, s),
                "{expr}"
            );
        }
        for expr in [
            "'99999999999999999999999999999999999999'::decimal(38,0), -1",
            "'1'::decimal(2,0), 2147483648",
            "'1'::decimal(2,0), 2, 3",
        ] {
            assert!(
                matches!(
                    validate_supported_constant_sql(&format!("select round({expr})")),
                    Err(ViewPlanError::UnsupportedShape { .. })
                ),
                "{expr}"
            );
        }
    }

    #[test]
    fn round_scale_is_checked_before_widening() {
        for scale in ["2::int", "-1::integer", "NULL", "CAST(NULL AS INT)"] {
            validate_supported_constant_sql(&format!("SELECT round(2.345, {scale})")).unwrap();
        }
        for scale in ["309::int", "-309::int", "4294967296::int", "1.2::int"] {
            assert!(matches!(
                validate_supported_constant_sql(&format!("SELECT round(2.345, {scale})")),
                Err(ViewPlanError::UnsupportedShape { .. })
            ));
        }
    }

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
        assert!(matches!(
            validate_supported_constant_binding(&sql, &mismatch),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("differs from the SQL")
        ));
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
        assert!(matches!(
            validate_supported_constant_binding("SELECT 2 AS n WHERE true", &restored),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("differs from the SQL")
        ));

        let mut changed = plan.clone();
        changed.schema_version = 2;
        assert!(matches!(
            validate_supported_constant_plan(&changed),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("version")
        ));
        let mut changed = plan.clone();
        changed.rows[0].clear();
        assert!(matches!(
            validate_supported_constant_plan(&changed),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("row width")
        ));
        let mut changed = plan.clone();
        changed.output_columns[0].data_type = SqlDataType::Utf8;
        assert!(matches!(
            validate_supported_constant_plan(&changed),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("output type")
        ));
        let mut changed = plan.clone();
        changed.output_columns[0].nullable = true;
        assert!(matches!(
            validate_supported_constant_plan(&changed),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("nullability")
        ));
        let mut changed = plan.clone();
        changed.rows[0][0].root.kind = TypedExprKindV1::Column {
            column_id: "unbound".into(),
        };
        assert!(matches!(
            validate_supported_constant_plan(&changed),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("column")
        ));
        let mut changed = plan.clone();
        changed.predicate = Some(changed.rows[0][0].clone());
        assert!(matches!(
            validate_supported_constant_plan(&changed),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("Boolean")
        ));
        let mut changed = plan.clone();
        changed.predicate.as_mut().unwrap().root.kind = TypedExprKindV1::Column {
            column_id: "unbound".into(),
        };
        assert!(matches!(
            validate_supported_constant_plan(&changed),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("column")
        ));
        let mut changed = validate_supported_constant_sql("SELECT lower('a') AS s").unwrap();
        let TypedExprKindV1::Call { args, .. } = &mut changed.rows[0][0].root.kind else {
            panic!("expected call")
        };
        args[0].kind = TypedExprKindV1::Column {
            column_id: "unbound".into(),
        };
        assert!(matches!(
            validate_supported_constant_plan(&changed),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("column")
        ));
        let mut changed = plan.clone();
        changed.rows.clear();
        assert!(matches!(
            validate_supported_constant_plan(&changed),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("empty rows")
        ));
        let mut changed = plan.clone();
        changed.output_columns[0].name.clear();
        assert!(matches!(
            validate_supported_constant_plan(&changed),
            Err(ViewPlanError::UnsupportedShape { .. })
        ));

        let mut forged_null =
            validate_supported_constant_sql("SELECT CAST(NULL AS BIGINT) AS n").unwrap();
        forged_null.rows[0][0].root.nullable = false;
        forged_null.output_columns[0].nullable = false;
        assert!(matches!(
            validate_supported_constant_plan(&forged_null),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("nullability")
        ));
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
        let plan = validate_supported_constant_sql("SELECT CAST(NULL AS INTEGER)").unwrap();
        assert_eq!(plan.output_columns[0].data_type, SqlDataType::Int32);
        assert!(plan.output_columns[0].nullable);
    }

    #[test]
    fn all_null_common_type_preserves_null_and_explicit_type_context() {
        for expr in [
            "coalesce(NULL, NULL)",
            "greatest(NULL, NULL, NULL)",
            "least(NULL, NULL, NULL)",
            "coalesce((NULL), greatest(NULL, least(NULL, NULL)), NULL)",
        ] {
            let sql = format!("SELECT {expr} AS n, arrow_typeof({expr}) AS t");
            let mut plan = validate_supported_constant_sql(&sql).unwrap();
            validate_supported_constant_binding(&sql, &plan).unwrap();
            assert_eq!(plan.output_columns[0].data_type, SqlDataType::Null);
            assert!(plan.output_columns[0].nullable);
            assert_eq!(plan.rows[0][0].root.result_type, RuntimeScalarTypeV1::Null);
            assert!(matches!(
                &plan.rows[0][1].root.kind,
                TypedExprKindV1::Literal { value: ScalarLiteralV1::Utf8 { value } }
                    if value == "Null"
            ));
            plan.rows[0][0].root.nullable = false;
            assert!(plan.rows[0][0].validate().is_err());
        }
        for (expr, expected) in [
            ("coalesce(NULL, NULL::DOUBLE)", SqlDataType::Float64),
            ("greatest(NULL::BIGINT, NULL)", SqlDataType::Int64),
            ("least(NULL, NULL::INTEGER)", SqlDataType::Int32),
            ("coalesce(least(NULL, NULL), 'text')", SqlDataType::Utf8),
            ("greatest(coalesce(NULL, NULL), 1)", SqlDataType::Int64),
        ] {
            let sql = format!("SELECT {expr}");
            let plan = validate_supported_constant_sql(&sql).unwrap();
            assert_eq!(plan.output_columns[0].data_type, expected, "{expr}");
        }
    }

    #[test]
    fn implicit_null_percentile_is_one_native_null_not_a_nullable_float() {
        for p in ["0.0", "0.25", "(0.5)", "7.5e-1", "1.0"] {
            let sql = format!(
                "SELECT (PERCENTILE_CONT((NULL), {p})) AS P, \
                 arrow_typeof((percentile_cont(NULL, {p}))) AS \"P\", 1 AS marker"
            );
            let plan = validate_supported_constant_sql(&sql).unwrap();
            validate_supported_constant_binding(&sql, &plan).unwrap();
            assert_eq!(plan.rows.len(), 1);
            assert!(plan.predicate.is_none());
            assert_eq!(plan.output_columns[0].name, "p");
            assert_eq!(plan.output_columns[0].data_type, SqlDataType::Null);
            assert!(plan.output_columns[0].nullable);
            assert!(matches!(
                &plan.rows[0][0].root.kind,
                TypedExprKindV1::Literal {
                    value: ScalarLiteralV1::Null {
                        data_type: RuntimeScalarTypeV1::Null
                    }
                }
            ));
            assert_eq!(plan.output_columns[1].name, "P");
            assert_eq!(plan.output_columns[1].data_type, SqlDataType::Utf8);
            assert!(!plan.output_columns[1].nullable);
            assert!(matches!(
                &plan.rows[0][1].root.kind,
                TypedExprKindV1::Literal { value: ScalarLiteralV1::Utf8 { value } }
                    if value == "Null"
            ));
            assert_eq!(plan.output_columns[2].data_type, SqlDataType::Int64);
        }
        for sql in [
            "select percentile_cont(null, 0.5);",
            "select arrow_typeof(percentile_cont(null, 0.5));",
            "select percentile_cont(null, 0.5), arrow_typeof(percentile_cont(null, 0.5));",
        ] {
            let plan = validate_supported_constant_sql(sql).unwrap();
            validate_supported_constant_binding(sql, &plan).unwrap();
            assert!(
                validate_supported_constant_binding(&sql.replace("0.5", "1.5"), &plan).is_err()
            );
        }
    }

    #[test]
    fn implicit_null_percentile_checks_arguments_even_under_type_inspection() {
        for expr in [
            "percentile_cont(NULL)",
            "percentile_cont(NULL, 0.5, 1)",
            "percentile_cont(NULL, -0.01)",
            "percentile_cont(NULL, 1.01)",
            "percentile_cont(NULL, 1e999)",
            "percentile_cont(NULL, NULL)",
            "percentile_cont(NULL, '0.5')",
            "percentile_cont(NULL, (1 / 0))",
            "percentile_cont(NULL, percentile_cont(NULL, 0.5))",
            "percentile_cont(percentile_cont(NULL, 0.5), 0.5)",
            "percentile_cont(CAST(NULL AS DOUBLE), 0.5)",
            "percentile_cont(NULL::FLOAT, 0.5)",
            "percentile_cont(42, 0.5)",
            "percentile_cont(DISTINCT NULL, 0.5)",
            "percentile_cont(NULL, 0.5 ORDER BY 1)",
            "percentile_cont(NULL, 0.5) FILTER (WHERE true)",
            "percentile_cont(NULL, 0.5) OVER ()",
            "percentile_cont(0.5) WITHIN GROUP (ORDER BY NULL)",
            "other.percentile_cont(NULL, 0.5)",
            "\"PERCENTILE_CONT\"(NULL, 0.5)",
        ] {
            for sql in [
                format!("SELECT {expr}"),
                format!("SELECT arrow_typeof({expr})"),
            ] {
                assert!(validate_supported_constant_sql(&sql).is_err(), "{sql}");
            }
        }
    }

    #[test]
    fn implicit_null_percentile_is_not_a_general_scalar() {
        for sql in [
            "SELECT percentile_cont(NULL, 0.5) WHERE false",
            "SELECT percentile_cont(NULL, 0.5) FROM t",
            "SELECT percentile_cont(NULL, 0.5) FROM (VALUES (1)) AS t(x)",
            "SELECT percentile_cont(NULL, 0.5) GROUP BY 1",
            "SELECT percentile_cont(NULL, 0.5) HAVING true",
            "SELECT 1 WHERE percentile_cont(NULL, 0.5) IS NULL",
            "VALUES (percentile_cont(NULL, 0.5))",
            "SELECT coalesce(percentile_cont(NULL, 0.5), 1)",
            "SELECT arrow_typeof(DISTINCT percentile_cont(NULL, 0.5))",
            "SELECT arrow_typeof(percentile_cont(NULL, 0.5)) OVER ()",
            "SELECT arrow_typeof(percentile_cont(NULL, 0.5), 1)",
            "SELECT percentile_cont(NULL, 0.5), arrow_typeof(percentile_cont(NULL, 1.1))",
            "SELECT percentile_cont(NULL, 0.5) AS p, percentile_cont(NULL, 0.25) AS p",
            "SELECT percentile_cont(NULL, 0.5) AS P, 1 AS p",
            "SELECT percentile_cont(NULL, 0.5) AS p, 1 AS \"p\"",
            "SELECT percentile_cont(NULL, 0.5), percentile_cont(NULL, 0.5)",
        ] {
            assert!(validate_supported_constant_sql(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn all_null_folding_cannot_bypass_function_validation() {
        for function in ["coalesce", "greatest", "least"] {
            for args in ["", "NULL", "NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL"] {
                let sql = format!("SELECT arrow_typeof({function}({args}))");
                assert!(validate_supported_constant_sql(&sql).is_err(), "{sql}");
            }
        }
    }

    #[test]
    fn log_width_and_arrow_typeof_follow_common_float_coercion() {
        use SqlDataType::{Float32, Float64};
        for (expr, expected, physical, nullable) in [
            ("log(2.5, 10.9::float)", Float64, "Float64", false),
            ("log(4, 100.0::float)", Float64, "Float64", false),
            ("log(2.5::float, 10.9)", Float64, "Float64", false),
            ("log(2.5::float, 10.9::float)", Float32, "Float32", false),
            ("log(10.9::float)", Float32, "Float32", false),
            ("log(4, NULL::float)", Float64, "Float64", true),
            ("log(NULL::float, 10.9::float)", Float32, "Float32", true),
            ("log(NULL::double, 2.0::float)", Float64, "Float64", true),
            ("log(NULL, 2.0::float)", Float32, "Float32", true),
            ("log(2.5::float, NULL)", Float64, "Float64", true),
            ("log(NULL, NULL)", Float64, "Float64", true),
            (
                "log(coalesce(NULL, NULL), 2.0::float)",
                Float32,
                "Float32",
                true,
            ),
            (
                "log(2.5::float, least(NULL, NULL))",
                Float64,
                "Float64",
                true,
            ),
        ] {
            let sql = format!("SELECT {expr} AS v, arrow_typeof({expr}) AS t");
            let plan = validate_supported_constant_sql(&sql).unwrap();
            validate_supported_constant_binding(&sql, &plan).unwrap();
            assert_eq!(plan.output_columns[0].data_type, expected, "{expr}");
            assert_eq!(plan.output_columns[0].nullable, nullable, "{expr}");
            assert!(
                matches!(
                    &plan.rows[0][1].root.kind,
                    TypedExprKindV1::Literal { value: ScalarLiteralV1::Utf8 { value } }
                        if value == physical
                ),
                "{expr}"
            );
        }
    }

    #[test]
    fn session_to_timestamp_binds_the_instant_and_zone_to_the_original_sql() {
        let utc = 1_599_572_549_i64; // 2020-09-08T13:42:29Z
        for (zone, suffix, seconds) in [
            ("America/New_York", "", utc + 4 * 3600),
            ("America/New_York", "Z", utc),
            ("America/New_York", "+05:00", utc - 5 * 3600),
            ("+05:30", "", utc - 19_800),
        ] {
            let sql = format!(
                "SELECT (to_timestamp('2020-09-08T13:42:29{suffix}')) AS zoned, \
                 TIMESTAMP '2020-09-08 13:42:29' AS plain"
            );
            let mut plan = validate_constant_sql_with_options(&sql, false, Some(zone)).unwrap();
            assert_eq!(
                plan.output_columns[0].data_type,
                SqlDataType::Timestamp {
                    timezone: Some(zone.into())
                }
            );
            assert_eq!(
                plan.output_columns[1].data_type,
                SqlDataType::Timestamp { timezone: None }
            );
            assert_eq!(
                plan.rows[0][0].root.kind,
                TypedExprKindV1::Literal {
                    value: ScalarLiteralV1::TimestampNanosecond(seconds * 1_000_000_000),
                }
            );
            validate_supported_constant_binding(&sql, &plan).unwrap();
            plan.output_columns[0].data_type = SqlDataType::Timestamp { timezone: None };
            assert!(validate_supported_constant_plan(&plan).is_err());
            plan.type_zone = None;
            assert!(validate_supported_constant_binding(&sql, &plan).is_err());
        }
        assert!(validate_constant_sql_with_options(
            "SELECT to_timestamp('not a timestamp')",
            false,
            Some("America/New_York"),
        )
        .is_err());
    }

    #[test]
    fn session_instants_bind_inside_projections_and_where() {
        let sql = "SELECT coalesce(NULL, to_timestamp('1970-01-01T00:00:00')) AS local_ts, \
                   to_timestamp('1970-01-01T00:00:00') = to_timestamp('1970-01-01T05:00:00Z') AS eq \
                   WHERE (to_timestamp('1970-01-01T00:00:00') = to_timestamp('1970-01-01T05:00:00Z'))";
        let zone = "America/New_York";
        let mut plan = validate_constant_sql_with_options(sql, false, Some(zone)).unwrap();
        assert_eq!(
            plan.output_columns[0].data_type,
            SqlDataType::Timestamp {
                timezone: Some(zone.into())
            }
        );
        let instant = TypedExprKindV1::Literal {
            value: ScalarLiteralV1::TimestampNanosecond(18_000_000_000_000),
        };
        let TypedExprKindV1::Call { args, .. } = &plan.rows[0][0].root.kind else {
            panic!("expected COALESCE");
        };
        assert_eq!(args[1].kind, instant);
        let predicate = plan.predicate.as_ref().unwrap();
        assert_eq!(predicate, &plan.rows[0][1]);
        let TypedExprKindV1::Call {
            function: BuiltinScalarFunctionV1::EqualScalar,
            args,
        } = &predicate.root.kind
        else {
            panic!("expected equality");
        };
        assert_eq!(args[0].kind, instant);
        assert_eq!(args[1].kind, instant);
        validate_supported_constant_binding(sql, &plan).unwrap();
        plan.type_zone = Some("UTC".into());
        plan.output_columns[0].data_type = SqlDataType::Timestamp {
            timezone: plan.type_zone.clone(),
        };
        assert!(validate_supported_constant_binding(sql, &plan).is_err());
    }

    #[test]
    fn utc_integer_epoch_cast_retains_naive_type_and_session_binding() {
        for (zone, sql) in [
            ("+00:00", "SELECT to_timestamp(1719792000)::timestamp"),
            ("+00:00", "SELECT to_timestamp(0)::timestamp"),
            ("UTC", "SELECT CAST(to_timestamp(-1) AS TIMESTAMP) AS t"),
            ("UTC", "SELECT (TO_TIMESTAMP(9223372036)::TIMESTAMP)"),
        ] {
            let mut plan = validate_constant_sql_with_options(sql, false, Some(zone)).unwrap();
            assert_eq!(plan.type_zone.as_deref(), Some(zone));
            assert_eq!(
                plan.output_columns[0].data_type,
                SqlDataType::Timestamp { timezone: None }
            );
            assert_eq!(
                plan.rows[0][0].root.result_type,
                RuntimeScalarTypeV1::TimestampNanosecond
            );
            validate_supported_constant_binding(sql, &plan).unwrap();
            plan.type_zone = Some("America/New_York".into());
            assert!(validate_supported_constant_binding(sql, &plan).is_err());
        }
    }

    #[test]
    fn epoch_cast_does_not_relax_session_timestamp_guards() {
        for zone in ["+05:30", "America/Denver", "Europe/London"] {
            assert!(validate_constant_sql_with_options(
                "SELECT to_timestamp(1719792000)::timestamp",
                false,
                Some(zone),
            )
            .is_err());
        }
        for sql in [
            "SELECT to_timestamp(0)",
            "SELECT to_timestamp('2024-07-01T00:00:00Z')::timestamp",
            "SELECT to_timestamp(1.25)::timestamp",
            "SELECT to_timestamp(9223372037)::timestamp",
            "SELECT to_timestamp(-9223372037)::timestamp",
            "SELECT to_timestamp_millis(1)::timestamp",
            "SELECT to_timestamp(0)::timestamptz",
            "SELECT to_timestamp(0)::timestamp = to_timestamp('1970-01-01')",
        ] {
            assert!(
                validate_constant_sql_with_options(sql, false, Some("+00:00")).is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn session_timestamp_operations_without_safe_lowering_are_rejected() {
        for sql in [
            "SELECT date_trunc('day', to_timestamp('2024-07-01T12:00:00Z'))",
            "SELECT 1 WHERE to_timestamp('bad') IS NOT NULL",
            "SELECT 1 WHERE to_timestamp('2024-01-01') = TIMESTAMP '2024-01-01'",
            "SELECT to_timestamp('2024-01-01') = '2024-01-01'::timestamp",
            "SELECT to_timestamp_millis(61)",
            "SELECT 1 WHERE to_timestamp_seconds(61) IS NOT NULL",
            "SELECT arrow_typeof(coalesce(NULL, to_timestamp('2024-01-01')))",
        ] {
            assert!(
                validate_constant_sql_with_options(sql, false, Some("+05:30")).is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn timestamp_type_metadata_is_bound_to_the_session() {
        let sql = "SELECT arrow_typeof(date_trunc('minute', to_timestamp_seconds(61))) AS t";
        let mut plan =
            validate_constant_sql_with_options(sql, false, Some("America/New_York")).unwrap();
        let TypedExprKindV1::Literal {
            value: ScalarLiteralV1::Utf8 { value },
        } = &plan.rows[0][0].root.kind
        else {
            panic!("expected a type literal")
        };
        assert_eq!(value, "Timestamp(s, \"America/New_York\")");
        validate_supported_constant_binding(sql, &plan).unwrap();
        plan.type_zone = None;
        assert!(matches!(
            validate_supported_constant_binding(sql, &plan),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("differs from the SQL")
        ));
        assert!(matches!(
            validate_constant_sql_with_options(sql, false, Some("bad/zone")),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("timezone")
        ));
    }

    #[test]
    fn arrow_typeof_preserves_fixed_interval_division() {
        let interval = "Interval(MonthDayNano)";
        for (expr, expected) in [
            ("interval '1 hour' / 1.5", interval),
            ("((interval '1 day' - interval '1 hour') / (1.5))", interval),
            ("(interval '1 hour' / 1.5) + interval '1 minute'", interval),
            ("3600000000000 / 1.5", "Float64"),
            ("12 / 2", "Int64"),
        ] {
            let sql = format!("SELECT arrow_typeof({expr})");
            let plan = validate_supported_constant_sql(&sql).unwrap();
            validate_supported_constant_binding(&sql, &plan).unwrap();
            assert!(
                matches!(
                    &plan.rows[0][0].root.kind,
                    TypedExprKindV1::Literal { value: ScalarLiteralV1::Utf8 { value } }
                        if value == expected
                ),
                "{expr}"
            );
        }
        for expr in [
            "1.5 / interval '1 hour'",
            "interval '1 hour' / interval '1 minute'",
            "interval '1 hour' / (interval '1 minute' / 1.5)",
            "(interval '1 hour' / 1.5) + 1.0",
        ] {
            let sql = format!("SELECT arrow_typeof({expr})");
            assert!(validate_supported_constant_sql(&sql).is_err(), "{expr}");
        }
    }

    #[test]
    fn scalar_type_inspection_cannot_hide_invalid_casts() {
        for sql in [
            "SELECT arrow_typeof()",
            "SELECT arrow_typeof(1, 2)",
            "SELECT arrow_typeof(CAST(NULL AS DECIMAL(0,0)))",
            "SELECT arrow_typeof(CAST(NULL AS DECIMAL(39,1)))",
            "SELECT arrow_typeof(CAST(1 AS DECIMAL(2,3)))",
            "SELECT arrow_typeof(CAST('100' AS DECIMAL(2,0)))",
            "SELECT arrow_typeof(CAST('bad' AS DECIMAL(6,1)))",
            "SELECT arrow_typeof(CAST(2147483648 AS INTEGER))",
        ] {
            assert!(
                matches!(
                    validate_supported_constant_sql(sql),
                    Err(ViewPlanError::UnsupportedShape { .. })
                ),
                "{sql}"
            );
        }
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
            assert!(
                matches!(
                    validate_supported_constant_sql(sql),
                    Err(ViewPlanError::UnsupportedShape { .. })
                ),
                "{sql}"
            );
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
        assert!(matches!(
            validate_supported_constant_sql("SELECT NULL + 'x'"),
            Err(ViewPlanError::UnsupportedShape { .. })
        ));
        assert!(matches!(
            validate_supported_constant_sql("SELECT NULLIF('x', 1)"),
            Err(ViewPlanError::UnsupportedShape { .. })
        ));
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
            assert!(
                matches!(
                    validate_supported_constant_sql(sql),
                    Err(ViewPlanError::UnsupportedShape { .. })
                ),
                "{sql}"
            );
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
        let signed = "VALUES (-(1 + 2))";
        let computed = validate_supported_constant_sql(signed).unwrap();
        assert_eq!(
            computed.rows[0][0].root.result_type,
            RuntimeScalarTypeV1::Int64
        );
        validate_supported_constant_binding(signed, &computed).unwrap();
        for sql in [
            "VALUES (-9223372036854775809)",
            "VALUES (9223372036854775808)",
        ] {
            assert!(
                matches!(
                    validate_supported_constant_sql(sql),
                    Err(ViewPlanError::UnsupportedShape { .. })
                ),
                "{sql}"
            );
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
                matches!(
                    validate_supported_constant_sql(sql),
                    Err(ViewPlanError::UnsupportedShape { .. })
                ),
                "unexpectedly accepted: {sql}"
            );
        }
    }
}

#[cfg(test)]
mod decimal_policy_tests {
    use super::*;

    #[test]
    fn exact_decimal_binding_includes_policy_sign_and_precision() {
        let sql = "SELECT -10000000000000000000.01 AS price, .0 AS zero, 1e-38 AS small";
        let mut plan = validate_constant_sql_with_decimal_mode(sql, true).unwrap();
        let state = crate::arrow_state::to_state(&plan).unwrap();
        assert_eq!(state.decode::<SupportedConstantPlanV1>().unwrap(), plan);
        assert!(!CanonicalI128V1::try_from("01".to_owned())
            .unwrap_err()
            .is_empty());
        validate_supported_constant_binding(sql, &plan).unwrap();
        assert_eq!(
            plan.output_columns[0].data_type,
            SqlDataType::Decimal {
                precision: 22,
                scale: 2
            }
        );
        assert_eq!(
            plan.output_columns[1].data_type,
            SqlDataType::Decimal {
                precision: 1,
                scale: 1
            }
        );
        assert_eq!(
            plan.output_columns[2].data_type,
            SqlDataType::Decimal {
                precision: 38,
                scale: 38
            }
        );
        plan.parse_float_as_decimal = false;
        assert!(matches!(
            validate_supported_constant_binding(sql, &plan),
            Err(ViewPlanError::UnsupportedShape { ref reason }) if reason.contains("differs from the SQL")
        ));
        for invalid in [
            "SELECT 1e-39",
            "SELECT 1.0 + 2.0",
            "SELECT 1.0 FROM t",
            "SELECT 1.0 WHERE TRUE",
        ] {
            assert!(
                matches!(
                    validate_constant_sql_with_decimal_mode(invalid, true),
                    Err(ViewPlanError::UnsupportedShape { .. })
                ),
                "{invalid}"
            );
        }
    }
}

// Only direct inputs to floating-point math can bypass decimal storage.
// Comparisons, arithmetic, predicates and DISTINCT must retain decimal semantics.
fn float_input(expr: &Expr) -> bool {
    let expr = match expr {
        Expr::UnaryOp {
            op: UnaryOperator::Minus | UnaryOperator::Plus,
            expr,
        } => expr.as_ref(),
        other => other,
    };
    let Expr::Value(value) = expr else {
        return false;
    };
    match &value.value {
        SqlValue::Null => true,
        SqlValue::Number(raw, _) => {
            let text = raw.replace('_', "");
            let Ok(number) = text.parse::<bigdecimal::BigDecimal>() else {
                return false;
            };
            let (_, scale) = number.as_bigint_and_exponent();
            number.digits() <= 38
                && (-38..=38).contains(&scale)
                && text.parse::<f64>().is_ok_and(f64::is_finite)
        }
        _ => false,
    }
}

fn floating_math(expr: &Expr, columns: bool) -> bool {
    use BuiltinScalarFunctionV1::*;
    let Expr::Function(call) = expr else {
        return false;
    };
    let FunctionArguments::List(list) = &call.args else {
        return false;
    };
    matches!(
        typed_function_for_name(&call.name.to_string()),
        Some(
            LogFloat64
                | PowerFloat64
                | LnFloat64
                | Log2Float64
                | Log10Float64
                | ExpFloat64
                | SqrtFloat64
                | CbrtFloat64
        )
    ) && call.over.is_none()
        && call.filter.is_none()
        && call.within_group.is_empty()
        && list.duplicate_treatment.is_none()
        && list.clauses.is_empty()
        && list.args.iter().all(|arg| {
            matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
            if float_input(e) || (columns && matches!(e, Expr::Identifier(_))))
        })
}

/// The normal DAG may consume VALUES directly when every use is a float coercion.
/// This check does not replace ordinary DAG admission or type checking.
pub fn decimal_values_feed_only_float_math(sql: &str) -> bool {
    let Ok(query) = parse_single_query(sql) else {
        return false;
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    let [source] = select.from.as_slice() else {
        return false;
    };
    let TableFactor::Derived {
        subquery,
        lateral: false,
        sample: None,
        ..
    } = &source.relation
    else {
        return false;
    };
    let SetExpr::Values(values) = subquery.body.as_ref() else {
        return false;
    };
    validate_query_level_clauses(&query, false).is_ok()
        && query.order_by.is_none()
        && validate_query_level_clauses(subquery, false).is_ok()
        && subquery.order_by.is_none()
        && validate_plain_select_clauses(select).is_ok()
        && select.selection.is_none()
        && select.distinct.is_none()
        && source.joins.is_empty()
        && matches!(&select.group_by, GroupByExpr::Expressions(e,m) if e.is_empty() && m.is_empty())
        && values.rows.iter().all(|row| row.iter().all(float_input))
        && select.projection.iter().all(|item| match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                floating_math(expr, true)
            }
            _ => false,
        })
}

#[test]
fn decimal_math_does_not_widen_unrelated_values() {
    assert!(
        validate_constant_sql_with_decimal_mode("SELECT power(2, -0.5), log(1e4)", true).is_ok()
    );
    assert!(decimal_values_feed_only_float_math(
        "SELECT log(x) FROM (VALUES (1e3),(1e4)) t(x)"
    ));
    for sql in [
        "SELECT x, log(x) FROM (VALUES (1.0)) t(x)",
        "SELECT log(x) FROM (VALUES (1.0)) t(x) WHERE x > 0.1",
        "SELECT log(x) FROM (VALUES (1.0 + 2.0)) t(x)",
    ] {
        assert!(!decimal_values_feed_only_float_math(sql));
    }
}
