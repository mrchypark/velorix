//! Shared deterministic scalar evaluator for `TypedExprProgramV1`.
//!
//! Every operator (filter/project, aggregate, join, window, analytic) that
//! admits typed expressions evaluates them here, so expression semantics
//! live in exactly one place. All functions are pure and deterministic;
//! float arithmetic is finite-only (NaN/Inf inputs or results fail closed).

use std::time::Duration;

use velorix_core::view_plan::{
    BuiltinScalarFunctionV1, BuiltinUdfIdentityV1, RuntimeScalarTypeV1, ScalarLiteralV1,
    TypedExprKindV1, TypedExprNodeV1, TypedExprProgramV1,
};

#[derive(Clone, Debug, PartialEq)]
pub enum RuntimeScalarValue {
    Null(RuntimeScalarTypeV1),
    Boolean(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    Decimal128 { unscaled: i128, scale: i8 },
    Utf8(String),
    Date32(i32),
    TimestampNanosecond(i64),
}

impl RuntimeScalarValue {
    pub fn data_type(&self) -> RuntimeScalarTypeV1 {
        match self {
            RuntimeScalarValue::Null(data_type) => *data_type,
            RuntimeScalarValue::Boolean(_) => RuntimeScalarTypeV1::Boolean,
            RuntimeScalarValue::Int8(_) => RuntimeScalarTypeV1::Int8,
            RuntimeScalarValue::Int16(_) => RuntimeScalarTypeV1::Int16,
            RuntimeScalarValue::Int32(_) => RuntimeScalarTypeV1::Int32,
            RuntimeScalarValue::Int64(_) => RuntimeScalarTypeV1::Int64,
            RuntimeScalarValue::UInt8(_) => RuntimeScalarTypeV1::UInt8,
            RuntimeScalarValue::UInt16(_) => RuntimeScalarTypeV1::UInt16,
            RuntimeScalarValue::UInt32(_) => RuntimeScalarTypeV1::UInt32,
            RuntimeScalarValue::UInt64(_) => RuntimeScalarTypeV1::UInt64,
            RuntimeScalarValue::Float32(_) => RuntimeScalarTypeV1::Float32,
            RuntimeScalarValue::Float64(_) => RuntimeScalarTypeV1::Float64,
            RuntimeScalarValue::Decimal128 { scale, .. } => RuntimeScalarTypeV1::Decimal128 {
                precision: 38,
                scale: *scale,
            },
            RuntimeScalarValue::Utf8(_) => RuntimeScalarTypeV1::Utf8,
            RuntimeScalarValue::Date32(_) => RuntimeScalarTypeV1::Date32,
            RuntimeScalarValue::TimestampNanosecond(_) => RuntimeScalarTypeV1::TimestampNanosecond,
        }
    }
}

#[derive(Debug, Error, Eq, PartialEq)]
pub enum ExpressionEvaluationError {
    #[error("typed expression column `{0}` is missing from the input batch")]
    MissingColumn(String),
    #[error("typed expression evaluated to a non-finite float (NaN or infinity)")]
    NonFiniteFloat,
    #[error("typed expression failed: {0}")]
    Failed(String),
}

use thiserror::Error;

/// Evaluates a typed expression program against a row accessor.
pub fn evaluate_typed_expr(
    program: &TypedExprProgramV1,
    get_column: &dyn Fn(&str) -> Option<RuntimeScalarValue>,
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    crate::compiled_expression::CompiledTypedExpr::compile(program)?.evaluate(get_column)
}

pub fn evaluate_node(
    node: &TypedExprNodeV1,
    get_column: &dyn Fn(&str) -> Option<RuntimeScalarValue>,
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    evaluate_node_inner(node, get_column, None, &mut None)
}

pub(crate) fn evaluate_node_with_string_budget(
    node: &TypedExprNodeV1,
    get_column: &dyn Fn(&str) -> Option<RuntimeScalarValue>,
    column_size: &dyn Fn(&str) -> Option<usize>,
    remaining: &mut usize,
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    let mut budget = Some(*remaining);
    let result = evaluate_node_inner(node, get_column, Some(column_size), &mut budget);
    *remaining = budget.expect("budget present");
    result
}

fn charge_string(
    budget: &mut Option<usize>,
    amount: usize,
) -> Result<(), ExpressionEvaluationError> {
    if let Some(remaining) = budget {
        *remaining = remaining.checked_sub(amount).ok_or_else(|| {
            ExpressionEvaluationError::Failed("typed expression string byte budget exceeded".into())
        })?;
    }
    Ok(())
}

type ColumnStringSize<'a> = &'a dyn Fn(&str) -> Option<usize>;

enum EvaluationTask<'a> {
    Evaluate(&'a TypedExprNodeV1),
    ApplyCall(BuiltinScalarFunctionV1, usize),
    ApplyUdf(&'a BuiltinUdfIdentityV1, usize),
    ResumeCoalesce(
        BuiltinScalarFunctionV1,
        RuntimeScalarTypeV1,
        &'a [TypedExprNodeV1],
        usize,
    ),
    ResumeCase(BuiltinScalarFunctionV1, &'a [TypedExprNodeV1], usize),
    ApplyCase(BuiltinScalarFunctionV1),
}

fn evaluate_node_inner(
    node: &TypedExprNodeV1,
    get_column: &dyn Fn(&str) -> Option<RuntimeScalarValue>,
    column_size: Option<ColumnStringSize<'_>>,
    budget: &mut Option<usize>,
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    use BuiltinScalarFunctionV1 as F;

    let mut tasks = vec![EvaluationTask::Evaluate(node)];
    let mut values = Vec::new();
    while let Some(task) = tasks.pop() {
        match task {
            EvaluationTask::Evaluate(node) => match &node.kind {
                TypedExprKindV1::Column { column_id } => {
                    if let Some(size) = column_size {
                        let len = size(column_id).ok_or_else(|| {
                            ExpressionEvaluationError::MissingColumn(column_id.clone())
                        })?;
                        charge_string(budget, len)?;
                    }
                    values.push(get_column(column_id).ok_or_else(|| {
                        ExpressionEvaluationError::MissingColumn(column_id.clone())
                    })?);
                }
                TypedExprKindV1::Literal { value } => {
                    if let ScalarLiteralV1::Utf8 { value } = value {
                        charge_string(budget, value.len())?;
                    }
                    values.push(literal_value(value));
                }
                TypedExprKindV1::Call { function, args }
                    if matches!(
                        function,
                        F::CoalesceFloat64
                            | F::CoalesceScalar
                            | F::CoalesceInt64
                            | F::CoalesceUtf8
                            | F::CoalesceTimestampNanosecond
                            | F::CoalesceBoolean
                            | F::CoalesceDate32
                    ) =>
                {
                    if let Some(first) = args.first() {
                        tasks.push(EvaluationTask::ResumeCoalesce(
                            *function,
                            node.result_type,
                            args,
                            1,
                        ));
                        tasks.push(EvaluationTask::Evaluate(first));
                    } else {
                        values.push(RuntimeScalarValue::Null(node.result_type));
                    }
                }
                TypedExprKindV1::Call { function, args }
                    if matches!(
                        function,
                        F::CaseFloat64 | F::CaseTimestampNanosecond | F::CaseBoolean
                    ) =>
                {
                    let first = args.first().expect("validated CASE");
                    tasks.push(EvaluationTask::ResumeCase(*function, args, 0));
                    tasks.push(EvaluationTask::Evaluate(first));
                }
                TypedExprKindV1::Call { function, args } => {
                    if budget.is_some() && matches!(function, F::JsonValid | F::JsonExtractString) {
                        return Err(ExpressionEvaluationError::Failed(
                            "JSON evaluation has no bounded allocation contract".into(),
                        ));
                    }
                    tasks.push(EvaluationTask::ApplyCall(*function, args.len()));
                    tasks.extend(args.iter().rev().map(EvaluationTask::Evaluate));
                }
                TypedExprKindV1::UdfCall { identity, args } => {
                    if budget.is_some() {
                        return Err(ExpressionEvaluationError::Failed(
                            "UDF evaluation has no bounded allocation contract".into(),
                        ));
                    }
                    tasks.push(EvaluationTask::ApplyUdf(identity, args.len()));
                    tasks.extend(args.iter().rev().map(EvaluationTask::Evaluate));
                }
            },
            EvaluationTask::ApplyCall(function, count) => {
                let args = values.split_off(values.len() - count);
                let amount = preflight_string_call(function, &args, budget)?;
                values.push(if budget.is_some() {
                    evaluate_call_inner(function, &args, Some(amount))?
                } else {
                    evaluate_call(function, &args)?
                });
            }
            EvaluationTask::ApplyUdf(identity, count) => {
                let args = values.split_off(values.len() - count);
                values.push(evaluate_udf(identity, &args)?);
            }
            EvaluationTask::ResumeCoalesce(function, result_type, args, next) => {
                let value = values.pop().expect("evaluated COALESCE argument");
                if !matches!(value, RuntimeScalarValue::Null(_)) {
                    values.push(if function == F::CoalesceFloat64 {
                        RuntimeScalarValue::Float64(float_operand(&value, function)?)
                    } else {
                        value
                    });
                } else if let Some(arg) = args.get(next) {
                    tasks.push(EvaluationTask::ResumeCoalesce(
                        function,
                        result_type,
                        args,
                        next + 1,
                    ));
                    tasks.push(EvaluationTask::Evaluate(arg));
                } else {
                    values.push(RuntimeScalarValue::Null(result_type));
                }
            }
            EvaluationTask::ResumeCase(function, args, condition) => {
                let matches = matches!(values.pop(), Some(RuntimeScalarValue::Boolean(true)));
                if matches {
                    tasks.push(EvaluationTask::ApplyCase(function));
                    tasks.push(EvaluationTask::Evaluate(&args[condition + 1]));
                } else if condition + 2 < args.len() - 1 {
                    tasks.push(EvaluationTask::ResumeCase(function, args, condition + 2));
                    tasks.push(EvaluationTask::Evaluate(&args[condition + 2]));
                } else {
                    tasks.push(EvaluationTask::ApplyCase(function));
                    tasks.push(EvaluationTask::Evaluate(
                        args.last().expect("validated CASE"),
                    ));
                }
            }
            EvaluationTask::ApplyCase(function) => {
                let value = values.pop().expect("evaluated CASE result");
                values.push(case_result(function, value)?);
            }
        }
    }
    Ok(values.pop().expect("evaluated expression root"))
}

fn preflight_string_call(
    function: BuiltinScalarFunctionV1,
    args: &[RuntimeScalarValue],
    budget: &mut Option<usize>,
) -> Result<usize, ExpressionEvaluationError> {
    use BuiltinScalarFunctionV1 as F;
    use RuntimeScalarValue as V;
    if budget.is_none() {
        return Ok(0);
    }
    let overflow =
        || ExpressionEvaluationError::Failed("typed expression string byte budget exceeded".into());
    let len = |v: &V| if let V::Utf8(s) = v { s.len() } else { 0 };
    let amount = match function {
        F::JsonValid | F::JsonExtractString => {
            return Err(ExpressionEvaluationError::Failed(
                "JSON evaluation has no bounded allocation contract".into(),
            ));
        }
        F::Concat => args
            .iter()
            .take_while(|arg| matches!(arg, V::Utf8(_)))
            .try_fold(0usize, |n, v| n.checked_add(len(v)))
            .ok_or_else(overflow)?,
        F::Upper | F::Lower => match &args[0] {
            V::Utf8(s) if function == F::Upper => s
                .chars()
                .flat_map(char::to_uppercase)
                .try_fold(0usize, |n, c| n.checked_add(c.len_utf8()))
                .ok_or_else(overflow)?,
            V::Utf8(s) => s
                .chars()
                .flat_map(char::to_lowercase)
                .try_fold(0usize, |n, c| n.checked_add(c.len_utf8()))
                .ok_or_else(overflow)?,
            _ => 0,
        },
        F::Substring => match &args[0] {
            V::Utf8(s) => s
                .chars()
                .count()
                .checked_mul(std::mem::size_of::<char>())
                .and_then(|n| n.checked_add(s.len()))
                .ok_or_else(overflow)?,
            _ => 0,
        },
        F::Trim | F::LTrim | F::RTrim => len(&args[0]).checked_mul(2).ok_or_else(overflow)?,
        F::NullIfUtf8 | F::NullIfInt64 => len(&args[0]),
        F::Int64ToUtf8 => {
            let value = match args[0] {
                V::Int32(value) => Some(i64::from(value)),
                V::Int64(value) => Some(value),
                _ => None,
            };
            value.map_or(0, |value| {
                value.unsigned_abs().checked_ilog10().unwrap_or(0) as usize
                    + 1
                    + usize::from(value < 0)
            })
        }
        F::FormatTime => {
            if matches!(args[0], V::TimestampNanosecond(_)) {
                8
            } else {
                0
            }
        }
        F::TryCastBoolean => len(&args[0]),
        _ => 0,
    };
    charge_string(budget, amount)?;
    Ok(amount)
}

fn case_result(
    function: BuiltinScalarFunctionV1,
    value: RuntimeScalarValue,
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    if function == BuiltinScalarFunctionV1::CaseFloat64 {
        if matches!(value, RuntimeScalarValue::Null(_)) {
            return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64));
        }
        Ok(RuntimeScalarValue::Float64(float_operand(
            &value, function,
        )?))
    } else {
        Ok(value)
    }
}

fn literal_value(value: &ScalarLiteralV1) -> RuntimeScalarValue {
    match value {
        ScalarLiteralV1::Null { data_type } => RuntimeScalarValue::Null(*data_type),
        ScalarLiteralV1::Boolean(value) => RuntimeScalarValue::Boolean(*value),
        ScalarLiteralV1::Int64(value) => RuntimeScalarValue::Int64(*value),
        ScalarLiteralV1::Float64 { canonical_bits } => {
            RuntimeScalarValue::Float64(f64::from_bits(*canonical_bits))
        }
        ScalarLiteralV1::Decimal128 {
            unscaled, scale, ..
        } => RuntimeScalarValue::Decimal128 {
            unscaled: unscaled.value(),
            scale: *scale,
        },
        ScalarLiteralV1::Utf8 { value } => RuntimeScalarValue::Utf8(value.clone()),
        ScalarLiteralV1::Date32(value) => RuntimeScalarValue::Date32(*value),
        ScalarLiteralV1::TimestampNanosecond(value) => {
            RuntimeScalarValue::TimestampNanosecond(*value)
        }
    }
}

fn evaluate_call(
    function: BuiltinScalarFunctionV1,
    args: &[RuntimeScalarValue],
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    evaluate_call_inner(function, args, None)
}

fn evaluate_call_inner(
    function: BuiltinScalarFunctionV1,
    args: &[RuntimeScalarValue],
    precharged: Option<usize>,
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    match function {
        BuiltinScalarFunctionV1::CoalesceUtf8
        | BuiltinScalarFunctionV1::CoalesceScalar
        | BuiltinScalarFunctionV1::CoalesceTimestampNanosecond
        | BuiltinScalarFunctionV1::CoalesceBoolean
        | BuiltinScalarFunctionV1::CoalesceDate32 => Err(ExpressionEvaluationError::Failed(
            "COALESCE requires lazy node evaluation".into(),
        )),
        BuiltinScalarFunctionV1::CoalesceInt64 => Ok(args
            .iter()
            .find(|value| !matches!(value, RuntimeScalarValue::Null(_)))
            .cloned()
            .unwrap_or(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64))),
        BuiltinScalarFunctionV1::NullIfInt64 => match (&args[0], &args[1]) {
            (RuntimeScalarValue::Int64(left), RuntimeScalarValue::Int64(right))
                if left == right =>
            {
                Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64))
            }
            _ => Ok(args[0].clone()),
        },
        BuiltinScalarFunctionV1::NullIfUtf8 => match (&args[0], &args[1]) {
            (RuntimeScalarValue::Null(_), _) => {
                Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8))
            }
            (RuntimeScalarValue::Utf8(left), RuntimeScalarValue::Utf8(right)) if left == right => {
                Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8))
            }
            (
                RuntimeScalarValue::Utf8(left),
                RuntimeScalarValue::Utf8(_) | RuntimeScalarValue::Null(_),
            ) => Ok(RuntimeScalarValue::Utf8(left.clone())),
            _ => Err(ExpressionEvaluationError::Failed(
                "NULLIF requires Utf8 operands".into(),
            )),
        },
        BuiltinScalarFunctionV1::AddInt32
        | BuiltinScalarFunctionV1::SubtractInt32
        | BuiltinScalarFunctionV1::MultiplyInt32
        | BuiltinScalarFunctionV1::DivideInt32
        | BuiltinScalarFunctionV1::ModuloInt32 => match (&args[0], &args[1]) {
            (RuntimeScalarValue::Null(_), _) | (_, RuntimeScalarValue::Null(_)) => {
                Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int32))
            }
            (RuntimeScalarValue::Int32(left), RuntimeScalarValue::Int32(right)) => {
                let value = match function {
                    BuiltinScalarFunctionV1::AddInt32 => left.checked_add(*right),
                    BuiltinScalarFunctionV1::SubtractInt32 => left.checked_sub(*right),
                    BuiltinScalarFunctionV1::MultiplyInt32 => left.checked_mul(*right),
                    BuiltinScalarFunctionV1::DivideInt32 => left.checked_div(*right),
                    BuiltinScalarFunctionV1::ModuloInt32 => left.checked_rem(*right),
                    _ => unreachable!(),
                };
                value.map(RuntimeScalarValue::Int32).ok_or_else(|| {
                    ExpressionEvaluationError::Failed(
                        "Int32 arithmetic overflow or division by zero".into(),
                    )
                })
            }
            _ => Err(ExpressionEvaluationError::Failed(
                "Int32 arithmetic requires Int32 operands".into(),
            )),
        },
        BuiltinScalarFunctionV1::MultiplyInt64
        | BuiltinScalarFunctionV1::DivideInt64
        | BuiltinScalarFunctionV1::ModuloInt64 => match (&args[0], &args[1]) {
            (RuntimeScalarValue::Null(_), _) | (_, RuntimeScalarValue::Null(_)) => {
                Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64))
            }
            (RuntimeScalarValue::Int64(left), RuntimeScalarValue::Int64(right)) => {
                let value = match function {
                    BuiltinScalarFunctionV1::MultiplyInt64 => left.checked_mul(*right),
                    BuiltinScalarFunctionV1::DivideInt64 => left.checked_div(*right),
                    BuiltinScalarFunctionV1::ModuloInt64 => left.checked_rem(*right),
                    _ => unreachable!(),
                };
                value.map(RuntimeScalarValue::Int64).ok_or_else(|| {
                    ExpressionEvaluationError::Failed(
                        "Int64 arithmetic overflow or division by zero".into(),
                    )
                })
            }
            _ => Err(ExpressionEvaluationError::Failed(
                "Int64 arithmetic requires Int64 operands".into(),
            )),
        },
        BuiltinScalarFunctionV1::Int32ToInt64 => match args[0] {
            RuntimeScalarValue::Int32(value) => Ok(RuntimeScalarValue::Int64(i64::from(value))),
            RuntimeScalarValue::Null(_) => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64)),
            _ => Err(ExpressionEvaluationError::Failed(
                "integer widening requires Int32".into(),
            )),
        },
        BuiltinScalarFunctionV1::Int64ToUtf8 => match args[0] {
            RuntimeScalarValue::Int32(value) => Ok(RuntimeScalarValue::Utf8(value.to_string())),
            RuntimeScalarValue::Int64(value) => Ok(RuntimeScalarValue::Utf8(value.to_string())),
            _ => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8)),
        },
        BuiltinScalarFunctionV1::CaseFloat64
        | BuiltinScalarFunctionV1::CaseTimestampNanosecond
        | BuiltinScalarFunctionV1::CaseBoolean => Err(ExpressionEvaluationError::Failed(
            "CASE requires lazy node evaluation".into(),
        )),
        BuiltinScalarFunctionV1::TryCastBoolean => {
            let value = match &args[0] {
                RuntimeScalarValue::Boolean(value) => Some(*value),
                RuntimeScalarValue::Int64(value) => Some(*value != 0),
                RuntimeScalarValue::Float64(value) if !value.is_nan() => Some(*value != 0.0),
                RuntimeScalarValue::Utf8(value) => match value.to_ascii_lowercase().as_str() {
                    "true" | "t" | "1" | "yes" | "y" => Some(true),
                    "false" | "f" | "0" | "no" | "n" => Some(false),
                    _ => None,
                },
                _ => None,
            };
            Ok(value
                .map(RuntimeScalarValue::Boolean)
                .unwrap_or(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean)))
        }
        BuiltinScalarFunctionV1::TimestampFromEpochSeconds
        | BuiltinScalarFunctionV1::ScaleIntervalNanoseconds => {
            let timestamp = function == BuiltinScalarFunctionV1::TimestampFromEpochSeconds;
            let result_type = if timestamp {
                RuntimeScalarTypeV1::TimestampNanosecond
            } else {
                RuntimeScalarTypeV1::Int64
            };
            if args
                .iter()
                .any(|arg| matches!(arg, RuntimeScalarValue::Null(_)))
            {
                return Ok(RuntimeScalarValue::Null(result_type));
            }
            // Timestamp/interval SQL conversions resolve to microseconds before storage in nanoseconds.
            let micros = if timestamp {
                (float_operand(&args[0], function)? * 1_000_000.0).round_ties_even()
            } else {
                (float_operand(&args[0], function)? / 1_000.0 * float_operand(&args[1], function)?)
                    .round_ties_even()
            };
            if !micros.is_finite()
                || !(-9_223_372_036_854_775.0..9_223_372_036_854_775.0).contains(&micros)
            {
                return Err(ExpressionEvaluationError::Failed(
                    "temporal conversion overflow".into(),
                ));
            }
            let ns = (micros as i64).checked_mul(1_000).ok_or_else(|| {
                ExpressionEvaluationError::Failed("temporal conversion overflow".into())
            })?;
            Ok(if timestamp {
                RuntimeScalarValue::TimestampNanosecond(ns)
            } else {
                RuntimeScalarValue::Int64(ns)
            })
        }
        BuiltinScalarFunctionV1::TimestampToMicrosecondPrecision => match args[0] {
            RuntimeScalarValue::TimestampNanosecond(value) => Ok(
                RuntimeScalarValue::TimestampNanosecond(value / 1_000 * 1_000),
            ),
            _ => Ok(RuntimeScalarValue::Null(
                RuntimeScalarTypeV1::TimestampNanosecond,
            )),
        },
        BuiltinScalarFunctionV1::SubtractInt64 => match args {
            [RuntimeScalarValue::Int64(left), RuntimeScalarValue::Int64(right)]
            | [RuntimeScalarValue::TimestampNanosecond(left), RuntimeScalarValue::TimestampNanosecond(right)] => {
                left.checked_sub(*right)
                    .map(RuntimeScalarValue::Int64)
                    .ok_or_else(|| {
                        ExpressionEvaluationError::Failed("integer subtraction overflow".into())
                    })
            }
            _ => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64)),
        },
        BuiltinScalarFunctionV1::AddInt64 => match args {
            [RuntimeScalarValue::Int64(left), RuntimeScalarValue::Int64(right)] => left
                .checked_add(*right)
                .map(RuntimeScalarValue::Int64)
                .ok_or_else(|| {
                    ExpressionEvaluationError::Failed("integer addition overflow".into())
                }),
            _ => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64)),
        },
        BuiltinScalarFunctionV1::IsNullScalar => Ok(RuntimeScalarValue::Boolean(matches!(
            args[0],
            RuntimeScalarValue::Null(_)
        ))),
        BuiltinScalarFunctionV1::NotBoolean => match args[0] {
            RuntimeScalarValue::Boolean(value) => Ok(RuntimeScalarValue::Boolean(!value)),
            _ => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean)),
        },
        BuiltinScalarFunctionV1::AndBoolean | BuiltinScalarFunctionV1::OrBoolean => {
            let boolean = |value: &RuntimeScalarValue| match value {
                RuntimeScalarValue::Boolean(value) => Some(*value),
                _ => None,
            };
            let (left, right) = (boolean(&args[0]), boolean(&args[1]));
            let value = if function == BuiltinScalarFunctionV1::AndBoolean {
                if left == Some(false) || right == Some(false) {
                    Some(false)
                } else if left == Some(true) && right == Some(true) {
                    Some(true)
                } else {
                    None
                }
            } else if left == Some(true) || right == Some(true) {
                Some(true)
            } else if left == Some(false) && right == Some(false) {
                Some(false)
            } else {
                None
            };
            Ok(value
                .map(RuntimeScalarValue::Boolean)
                .unwrap_or(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean)))
        }
        BuiltinScalarFunctionV1::LessScalar
        | BuiltinScalarFunctionV1::LessEqualScalar
        | BuiltinScalarFunctionV1::GreaterScalar
        | BuiltinScalarFunctionV1::GreaterEqualScalar
        | BuiltinScalarFunctionV1::EqualScalar
        | BuiltinScalarFunctionV1::NotEqualScalar => {
            use std::cmp::Ordering;
            if args
                .iter()
                .any(|arg| matches!(arg, RuntimeScalarValue::Null(_)))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean));
            }
            let ordering = match args {
                [RuntimeScalarValue::Boolean(left), RuntimeScalarValue::Boolean(right)] => {
                    left.cmp(right)
                }
                [RuntimeScalarValue::Utf8(left), RuntimeScalarValue::Utf8(right)] => {
                    left.cmp(right)
                }
                [RuntimeScalarValue::Int8(left), RuntimeScalarValue::Int8(right)] => {
                    left.cmp(right)
                }
                [RuntimeScalarValue::Int16(left), RuntimeScalarValue::Int16(right)] => {
                    left.cmp(right)
                }
                [RuntimeScalarValue::Int32(left), RuntimeScalarValue::Int32(right)] => {
                    left.cmp(right)
                }
                [RuntimeScalarValue::UInt8(left), RuntimeScalarValue::UInt8(right)] => {
                    left.cmp(right)
                }
                [RuntimeScalarValue::UInt16(left), RuntimeScalarValue::UInt16(right)] => {
                    left.cmp(right)
                }
                [RuntimeScalarValue::UInt32(left), RuntimeScalarValue::UInt32(right)] => {
                    left.cmp(right)
                }
                [RuntimeScalarValue::UInt64(left), RuntimeScalarValue::UInt64(right)] => {
                    left.cmp(right)
                }
                [RuntimeScalarValue::Float32(left), RuntimeScalarValue::Float32(right)] => left
                    .partial_cmp(right)
                    .ok_or(ExpressionEvaluationError::NonFiniteFloat)?,
                [RuntimeScalarValue::Int64(left), RuntimeScalarValue::Int64(right)]
                | [RuntimeScalarValue::TimestampNanosecond(left), RuntimeScalarValue::TimestampNanosecond(right)] => {
                    left.cmp(right)
                }
                [left, right] => float_operand(left, function)?
                    .partial_cmp(&float_operand(right, function)?)
                    .ok_or(ExpressionEvaluationError::NonFiniteFloat)?,
                _ => {
                    return Err(ExpressionEvaluationError::Failed(
                        "comparison requires two scalars".into(),
                    ));
                }
            };
            Ok(RuntimeScalarValue::Boolean(match function {
                BuiltinScalarFunctionV1::LessScalar => ordering == Ordering::Less,
                BuiltinScalarFunctionV1::LessEqualScalar => ordering != Ordering::Greater,
                BuiltinScalarFunctionV1::GreaterScalar => ordering == Ordering::Greater,
                BuiltinScalarFunctionV1::GreaterEqualScalar => ordering != Ordering::Less,
                BuiltinScalarFunctionV1::EqualScalar => ordering == Ordering::Equal,
                _ => ordering != Ordering::Equal,
            }))
        }
        BuiltinScalarFunctionV1::EpochSeconds => match args[0] {
            RuntimeScalarValue::TimestampNanosecond(value) => {
                Ok(RuntimeScalarValue::Float64(value as f64 / 1e9))
            }
            _ => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64)),
        },
        BuiltinScalarFunctionV1::FormatTime => match args[0] {
            RuntimeScalarValue::TimestampNanosecond(value) => {
                let seconds = value.div_euclid(1_000_000_000).rem_euclid(86400);
                Ok(RuntimeScalarValue::Utf8(format!(
                    "{:02}:{:02}:{:02}",
                    seconds / 3600,
                    seconds / 60 % 60,
                    seconds % 60
                )))
            }
            _ => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8)),
        },
        BuiltinScalarFunctionV1::GreatestTimestampNanosecond
        | BuiltinScalarFunctionV1::LeastTimestampNanosecond => {
            let values = args.iter().filter_map(|value| match value {
                RuntimeScalarValue::TimestampNanosecond(value) => Some(*value),
                _ => None,
            });
            let result = if function == BuiltinScalarFunctionV1::GreatestTimestampNanosecond {
                values.max()
            } else {
                values.min()
            };
            Ok(result
                .map(RuntimeScalarValue::TimestampNanosecond)
                .unwrap_or(RuntimeScalarValue::Null(
                    RuntimeScalarTypeV1::TimestampNanosecond,
                )))
        }
        BuiltinScalarFunctionV1::GreatestInt32 | BuiltinScalarFunctionV1::LeastInt32 => {
            let mut result: Option<i32> = None;
            for value in args {
                let RuntimeScalarValue::Int32(value) = value else {
                    if matches!(value, RuntimeScalarValue::Null(_)) {
                        continue;
                    }
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "{function:?} requires Int32 arguments"
                    )));
                };
                result = Some(match result {
                    Some(current) if function == BuiltinScalarFunctionV1::GreatestInt32 => {
                        current.max(*value)
                    }
                    Some(current) => current.min(*value),
                    None => *value,
                });
            }
            Ok(result
                .map(RuntimeScalarValue::Int32)
                .unwrap_or(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int32)))
        }
        BuiltinScalarFunctionV1::GreatestInt64 | BuiltinScalarFunctionV1::LeastInt64 => {
            let mut result: Option<i64> = None;
            for value in args {
                let RuntimeScalarValue::Int64(value) = value else {
                    if matches!(value, RuntimeScalarValue::Null(_)) {
                        continue;
                    }
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "{function:?} requires Int64 arguments"
                    )));
                };
                result = Some(match result {
                    Some(current) if function == BuiltinScalarFunctionV1::GreatestInt64 => {
                        current.max(*value)
                    }
                    Some(current) => current.min(*value),
                    None => *value,
                });
            }
            Ok(result
                .map(RuntimeScalarValue::Int64)
                .unwrap_or(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64)))
        }
        BuiltinScalarFunctionV1::TimeBucketNanoseconds => {
            if args
                .iter()
                .any(|arg| matches!(arg, RuntimeScalarValue::Null(_)))
            {
                return Ok(RuntimeScalarValue::Null(
                    RuntimeScalarTypeV1::TimestampNanosecond,
                ));
            }
            let [RuntimeScalarValue::Int64(width), RuntimeScalarValue::TimestampNanosecond(timestamp), RuntimeScalarValue::Utf8(zone)] =
                args
            else {
                return Err(ExpressionEvaluationError::Failed(
                    "TIME_BUCKET invalid arguments".into(),
                ));
            };
            if *width <= 0 {
                return Err(ExpressionEvaluationError::Failed(
                    "TIME_BUCKET width must be positive".into(),
                ));
            }
            let offset: i128 = match zone.as_str() {
                "UTC" => 0,
                "Asia/Seoul" => 9 * 3_600_000_000_000,
                _ => {
                    return Err(ExpressionEvaluationError::Failed(
                        "TIME_BUCKET unsupported timezone".into(),
                    ));
                }
            };
            let timestamp = i128::from(*timestamp);
            let width = i128::from(*width);
            let bucket = (timestamp + offset).div_euclid(width) * width - offset;
            Ok(RuntimeScalarValue::TimestampNanosecond(
                i64::try_from(bucket).map_err(|_| {
                    ExpressionEvaluationError::Failed("TIME_BUCKET timestamp overflow".into())
                })?,
            ))
        }
        BuiltinScalarFunctionV1::JsonValid => match &args[0] {
            RuntimeScalarValue::Utf8(value) => Ok(RuntimeScalarValue::Boolean(
                serde_json::from_str::<serde_json::Value>(value).is_ok(),
            )),
            RuntimeScalarValue::Null(_) => {
                Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean))
            }
            _ => Err(ExpressionEvaluationError::Failed(
                "JSON_VALID requires utf8".into(),
            )),
        },
        BuiltinScalarFunctionV1::JsonExtractString => {
            let null = RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8);
            let [RuntimeScalarValue::Utf8(json), RuntimeScalarValue::Utf8(path)] = args else {
                return Ok(null);
            };
            let parts = velorix_core::view_plan::bounded_json_path(path)
                .map_err(|error| ExpressionEvaluationError::Failed(error.to_string()))?;
            let Ok(value) = serde_json::from_str::<serde_json::Value>(json) else {
                return Ok(null);
            };
            let mut selected = &value;
            for part in parts {
                let Some(next) = selected.as_object().and_then(|object| object.get(part)) else {
                    return Ok(null);
                };
                selected = next;
            }
            Ok(match selected {
                serde_json::Value::Null => null,
                serde_json::Value::String(value) => RuntimeScalarValue::Utf8(value.clone()),
                value => RuntimeScalarValue::Utf8(value.to_string()),
            })
        }
        BuiltinScalarFunctionV1::TryCastFloat64 => {
            let value = match &args[0] {
                RuntimeScalarValue::Utf8(value) => value.trim().parse::<f64>().ok(),
                RuntimeScalarValue::Int64(value) => Some(*value as f64),
                RuntimeScalarValue::Float64(value) => Some(*value),
                _ => None,
            };
            Ok(match value.filter(|value| value.is_finite()) {
                Some(value) => RuntimeScalarValue::Float64(value),
                None => RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64),
            })
        }
        BuiltinScalarFunctionV1::CoalesceFloat64 => {
            for arg in args {
                if !matches!(arg, RuntimeScalarValue::Null(_)) {
                    return Ok(RuntimeScalarValue::Float64(float_operand(arg, function)?));
                }
            }
            Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64))
        }
        BuiltinScalarFunctionV1::NullIfFloat64 => {
            if matches!(args[0], RuntimeScalarValue::Null(_)) {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64));
            }
            let left = float_operand(&args[0], function)?;
            if !matches!(args[1], RuntimeScalarValue::Null(_))
                && left == float_operand(&args[1], function)?
            {
                Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64))
            } else {
                Ok(RuntimeScalarValue::Float64(left))
            }
        }
        BuiltinScalarFunctionV1::Concat => {
            let mut out = precharged.map_or_else(String::new, String::with_capacity);
            for arg in args {
                match arg {
                    RuntimeScalarValue::Utf8(value) => out.push_str(value),
                    RuntimeScalarValue::Null(_) => {}
                    other => {
                        return Err(ExpressionEvaluationError::Failed(format!(
                            "CONCAT requires utf8 arguments, got {:?}",
                            other.data_type()
                        )));
                    }
                }
            }
            Ok(RuntimeScalarValue::Utf8(out))
        }
        BuiltinScalarFunctionV1::Substring => {
            let (value, start, length) = match args {
                [RuntimeScalarValue::Utf8(value), RuntimeScalarValue::Int64(start)] => {
                    (value, start, None)
                }
                [RuntimeScalarValue::Utf8(value), RuntimeScalarValue::Int64(start), length] => {
                    let length = match length {
                        RuntimeScalarValue::Int64(length) => Some(*length),
                        RuntimeScalarValue::Null(_) => None,
                        other => {
                            return Err(ExpressionEvaluationError::Failed(format!(
                                "SUBSTRING length must be int64 or null, got {:?}",
                                other.data_type()
                            )));
                        }
                    };
                    (value, start, length)
                }
                [RuntimeScalarValue::Null(_), ..] => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
                }
                _ => {
                    return Err(ExpressionEvaluationError::Failed(
                        "SUBSTRING requires (utf8, int64, [int64])".to_string(),
                    ));
                }
            };
            if *start <= 0 {
                return Err(ExpressionEvaluationError::Failed(
                    "SUBSTRING start must be positive (1-based)".to_string(),
                ));
            }
            if let Some(length) = length {
                if length < 0 {
                    return Err(ExpressionEvaluationError::Failed(
                        "SUBSTRING length must be non-negative".to_string(),
                    ));
                }
            }
            let chars = value.chars().collect::<Vec<_>>();
            let from = (*start - 1) as usize;
            let selected = match length {
                Some(length) => {
                    if from >= chars.len() {
                        String::new()
                    } else {
                        let end = from.saturating_add(length as usize).min(chars.len());
                        chars[from..end].iter().collect()
                    }
                }
                None => chars.get(from..).unwrap_or_default().iter().collect(),
            };
            Ok(RuntimeScalarValue::Utf8(selected))
        }
        BuiltinScalarFunctionV1::Upper | BuiltinScalarFunctionV1::Lower => match &args[0] {
            RuntimeScalarValue::Utf8(value) => Ok(RuntimeScalarValue::Utf8(
                if function == BuiltinScalarFunctionV1::Upper {
                    value.to_uppercase()
                } else {
                    value.to_lowercase()
                },
            )),
            RuntimeScalarValue::Null(_) => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8)),
            other => Err(ExpressionEvaluationError::Failed(format!(
                "case conversion requires utf8, got {:?}",
                other.data_type()
            ))),
        },
        BuiltinScalarFunctionV1::Trim
        | BuiltinScalarFunctionV1::LTrim
        | BuiltinScalarFunctionV1::RTrim => {
            let value = match &args[0] {
                RuntimeScalarValue::Utf8(value) => value.clone(),
                RuntimeScalarValue::Null(_) => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
                }
                other => {
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "TRIM requires utf8, got {:?}",
                        other.data_type()
                    )));
                }
            };
            let chars = if args.len() > 1 {
                match &args[1] {
                    RuntimeScalarValue::Utf8(chars) => Some(chars.as_str()),
                    RuntimeScalarValue::Null(_) => {
                        return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
                    }
                    other => {
                        return Err(ExpressionEvaluationError::Failed(format!(
                            "TRIM characters must be utf8, got {:?}",
                            other.data_type()
                        )));
                    }
                }
            } else {
                None
            };
            let trim = |c: char| chars.map_or(c == ' ', |chars| chars.contains(c));
            let trimmed = match function {
                BuiltinScalarFunctionV1::LTrim => value.trim_start_matches(trim).to_string(),
                BuiltinScalarFunctionV1::RTrim => value.trim_end_matches(trim).to_string(),
                _ => value.trim_matches(trim).to_string(),
            };
            Ok(RuntimeScalarValue::Utf8(trimmed))
        }
        BuiltinScalarFunctionV1::Length => match &args[0] {
            RuntimeScalarValue::Utf8(value) => {
                let length = i32::try_from(value.chars().count()).map_err(|_| {
                    ExpressionEvaluationError::Failed("LENGTH exceeds Int32".into())
                })?;
                Ok(RuntimeScalarValue::Int32(length))
            }
            RuntimeScalarValue::Null(_) => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int32)),
            other => Err(ExpressionEvaluationError::Failed(format!(
                "LENGTH requires utf8, got {:?}",
                other.data_type()
            ))),
        },
        BuiltinScalarFunctionV1::ExtractYear
        | BuiltinScalarFunctionV1::ExtractMonth
        | BuiltinScalarFunctionV1::ExtractDay
        | BuiltinScalarFunctionV1::ExtractHour
        | BuiltinScalarFunctionV1::ExtractMinute
        | BuiltinScalarFunctionV1::ExtractSecond => {
            // The function form carries a leading field literal; the
            // timestamp is the trailing argument.
            extract_part(function, args.last().expect("arity checked"))
        }
        BuiltinScalarFunctionV1::DateTruncDay
        | BuiltinScalarFunctionV1::DateTruncHour
        | BuiltinScalarFunctionV1::DateTruncMinute
        | BuiltinScalarFunctionV1::DateTruncSecond => {
            date_trunc(function, args.last().expect("arity checked"))
        }
        BuiltinScalarFunctionV1::TimestampAddNanoseconds
        | BuiltinScalarFunctionV1::TimestampSubtractNanoseconds => {
            timestamp_add_interval(function, &args[0], &args[1])
        }
        BuiltinScalarFunctionV1::DateAddDays => date_add_days(&args[0], &args[1]),
        BuiltinScalarFunctionV1::AbsFloat64 => unary_float(function, &args[0]),
        BuiltinScalarFunctionV1::CeilFloat64 | BuiltinScalarFunctionV1::FloorFloat64 => {
            unary_float(function, &args[0])
        }
        BuiltinScalarFunctionV1::RoundFloat64 => {
            let value = match &args[0] {
                RuntimeScalarValue::Float64(value) => *value,
                RuntimeScalarValue::Null(_) => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64));
                }
                other => {
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "ROUND requires float64, got {:?}",
                        other.data_type()
                    )));
                }
            };
            if value.is_nan() {
                return Err(ExpressionEvaluationError::NonFiniteFloat);
            }
            let digits = match args.get(1) {
                None => 0,
                Some(RuntimeScalarValue::Int64(value)) => *value,
                Some(RuntimeScalarValue::Null(_)) => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64));
                }
                _ => {
                    return Err(ExpressionEvaluationError::Failed(
                        "ROUND digits requires int64".into(),
                    ));
                }
            };
            if !(-308..=308).contains(&digits) {
                return Err(ExpressionEvaluationError::Failed(
                    "ROUND digits must be between -308 and 308".into(),
                ));
            }
            if value.is_infinite() {
                return Ok(RuntimeScalarValue::Float64(value));
            }
            let factor = 10_f64.powi(digits as i32);
            let result = round_half_away(value * factor) / factor;
            if !result.is_finite() {
                return Err(ExpressionEvaluationError::NonFiniteFloat);
            }
            Ok(RuntimeScalarValue::Float64(result))
        }
        BuiltinScalarFunctionV1::AddFloat64
        | BuiltinScalarFunctionV1::SubtractFloat64
        | BuiltinScalarFunctionV1::MultiplyFloat64
        | BuiltinScalarFunctionV1::DivideFloat64
        | BuiltinScalarFunctionV1::ModuloFloat64 => {
            if args
                .iter()
                .any(|arg| matches!(arg, RuntimeScalarValue::Null(_)))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64));
            }
            let left = float_operand(&args[0], function)?;
            let right = float_operand(&args[1], function)?;
            if left.is_nan() || right.is_nan() {
                return Err(ExpressionEvaluationError::NonFiniteFloat);
            }
            let result = match function {
                BuiltinScalarFunctionV1::AddFloat64 => left + right,
                BuiltinScalarFunctionV1::SubtractFloat64 => left - right,
                BuiltinScalarFunctionV1::MultiplyFloat64 => left * right,
                BuiltinScalarFunctionV1::DivideFloat64 => {
                    if right == 0.0 {
                        return Err(ExpressionEvaluationError::Failed(
                            "float division by zero".to_string(),
                        ));
                    }
                    left / right
                }
                BuiltinScalarFunctionV1::ModuloFloat64 => {
                    if right == 0.0 {
                        return Err(ExpressionEvaluationError::Failed(
                            "float modulo by zero".to_string(),
                        ));
                    }
                    left % right
                }
                _ => unreachable!(),
            };
            if result.is_nan()
                || (function == BuiltinScalarFunctionV1::DivideFloat64 && !result.is_finite())
            {
                return Err(ExpressionEvaluationError::NonFiniteFloat);
            }
            Ok(RuntimeScalarValue::Float64(result))
        }
        BuiltinScalarFunctionV1::GreatestFloat64 | BuiltinScalarFunctionV1::LeastFloat64 => {
            let mut best: Option<f64> = None;
            for arg in args {
                match arg {
                    RuntimeScalarValue::Float64(_) | RuntimeScalarValue::Int64(_) => {
                        let value = float_operand(arg, function)?;
                        if value.is_nan() {
                            return Err(ExpressionEvaluationError::NonFiniteFloat);
                        }
                        best = Some(match best {
                            None => value,
                            Some(current) => {
                                if function == BuiltinScalarFunctionV1::GreatestFloat64 {
                                    current.max(value)
                                } else {
                                    current.min(value)
                                }
                            }
                        });
                    }
                    RuntimeScalarValue::Null(_) => {}
                    other => {
                        return Err(ExpressionEvaluationError::Failed(format!(
                            "GREATEST/LEAST requires float64, got {:?}",
                            other.data_type()
                        )));
                    }
                }
            }
            match best {
                Some(value) => Ok(RuntimeScalarValue::Float64(value)),
                None => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64)),
            }
        }
        BuiltinScalarFunctionV1::AgeDays => {
            let ts1 = match &args[0] {
                RuntimeScalarValue::Int64(value) => *value,
                RuntimeScalarValue::TimestampNanosecond(value) => *value,
                RuntimeScalarValue::Null(_) => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64));
                }
                other => {
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "AGE_DAYS requires int64 or timestamp_nanosecond, got {:?}",
                        other.data_type()
                    )));
                }
            };
            let ts2 = match &args[1] {
                RuntimeScalarValue::Int64(value) => *value,
                RuntimeScalarValue::TimestampNanosecond(value) => *value,
                RuntimeScalarValue::Null(_) => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64));
                }
                other => {
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "AGE_DAYS requires int64 or timestamp_nanosecond, got {:?}",
                        other.data_type()
                    )));
                }
            };
            let diff_ns = ts1.saturating_sub(ts2);
            let days = diff_ns / (86_400 * 1_000_000_000);
            Ok(RuntimeScalarValue::Int64(days))
        }
    }
}

fn float_operand(
    arg: &RuntimeScalarValue,
    function: BuiltinScalarFunctionV1,
) -> Result<f64, ExpressionEvaluationError> {
    match arg {
        RuntimeScalarValue::Float64(value) => Ok(*value),
        // Documented exact coercion for |value| < 2^53; the promotion matrix
        // admits Int64 in float arithmetic.
        RuntimeScalarValue::Int64(value) => Ok(*value as f64),
        RuntimeScalarValue::Null(_) => Err(ExpressionEvaluationError::Failed(format!(
            "{function:?} received NULL; null propagation must be handled by the caller"
        ))),
        other => Err(ExpressionEvaluationError::Failed(format!(
            "{function:?} requires float64, got {:?}",
            other.data_type()
        ))),
    }
}

fn unary_float(
    function: BuiltinScalarFunctionV1,
    arg: &RuntimeScalarValue,
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    let value = match arg {
        RuntimeScalarValue::Float64(value) => *value,
        RuntimeScalarValue::Null(_) => {
            return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64));
        }
        other => {
            return Err(ExpressionEvaluationError::Failed(format!(
                "{function:?} requires float64, got {:?}",
                other.data_type()
            )));
        }
    };
    if value.is_nan() {
        return Err(ExpressionEvaluationError::NonFiniteFloat);
    }
    let result = match function {
        BuiltinScalarFunctionV1::AbsFloat64 => value.abs(),
        BuiltinScalarFunctionV1::CeilFloat64 => value.ceil(),
        BuiltinScalarFunctionV1::FloorFloat64 => value.floor(),
        _ => unreachable!("unary_float called for {function:?}"),
    };
    if result.is_nan() {
        return Err(ExpressionEvaluationError::NonFiniteFloat);
    }
    Ok(RuntimeScalarValue::Float64(result))
}

fn round_half_away(value: f64) -> f64 {
    if value >= 0.0 {
        (value + 0.5).floor()
    } else {
        (value - 0.5).ceil()
    }
}

/// UTC Gregorian extraction. Timestamps are nanoseconds since the Unix epoch.
fn extract_part(
    function: BuiltinScalarFunctionV1,
    arg: &RuntimeScalarValue,
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    let ts_ns = match arg {
        RuntimeScalarValue::TimestampNanosecond(ns) => *ns,
        RuntimeScalarValue::Null(_) => {
            return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64));
        }
        other => {
            return Err(ExpressionEvaluationError::Failed(format!(
                "{function:?} requires timestamp_nanosecond, got {:?}",
                other.data_type()
            )));
        }
    };
    let (year, month, day, hour, minute, second) = utc_gregorian(ts_ns)?;
    let value = match function {
        BuiltinScalarFunctionV1::ExtractYear => year,
        BuiltinScalarFunctionV1::ExtractMonth => month,
        BuiltinScalarFunctionV1::ExtractDay => day,
        BuiltinScalarFunctionV1::ExtractHour => hour,
        BuiltinScalarFunctionV1::ExtractMinute => minute,
        BuiltinScalarFunctionV1::ExtractSecond => second,
        _ => unreachable!(),
    };
    Ok(RuntimeScalarValue::Int64(value as i64))
}

/// UTC Gregorian date/time parts from nanoseconds since the Unix epoch using
/// the proleptic Gregorian calendar (civil-from-days algorithm).
fn utc_gregorian(ts_ns: i64) -> Result<(i64, i64, i64, i64, i64, i64), ExpressionEvaluationError> {
    let days = ts_ns.div_euclid(86_400_000_000_000);
    let day_remainder = ts_ns.rem_euclid(86_400_000_000_000);
    let hour = day_remainder / 3_600_000_000_000;
    let minute = (day_remainder % 3_600_000_000_000) / 60_000_000_000;
    let second = (day_remainder % 60_000_000_000) / 1_000_000_000;
    let (year, month, day) = civil_from_days(days)?;
    Ok((year, month, day, hour, minute, second))
}

/// Howard Hinnant's civil_from_days (proleptic Gregorian).
fn civil_from_days(days: i64) -> Result<(i64, i64, i64), ExpressionEvaluationError> {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = year + if month <= 2 { 1 } else { 0 };
    if !(1..=9999).contains(&year) {
        return Err(ExpressionEvaluationError::Failed(format!(
            "timestamp year {year} is outside the supported 1..=9999 range"
        )));
    }
    Ok((year, month, day))
}

fn date_trunc(
    function: BuiltinScalarFunctionV1,
    arg: &RuntimeScalarValue,
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    let ts_ns = match arg {
        RuntimeScalarValue::TimestampNanosecond(ns) => *ns,
        RuntimeScalarValue::Null(_) => {
            return Ok(RuntimeScalarValue::Null(
                RuntimeScalarTypeV1::TimestampNanosecond,
            ));
        }
        other => {
            return Err(ExpressionEvaluationError::Failed(format!(
                "{function:?} requires timestamp_nanosecond, got {:?}",
                other.data_type()
            )));
        }
    };
    let days = ts_ns.div_euclid(86_400_000_000_000);
    let day_remainder = ts_ns.rem_euclid(86_400_000_000_000);
    let truncated = match function {
        BuiltinScalarFunctionV1::DateTruncSecond => ts_ns - day_remainder.rem_euclid(1_000_000_000),
        BuiltinScalarFunctionV1::DateTruncMinute => {
            ts_ns - day_remainder.rem_euclid(60_000_000_000)
        }
        BuiltinScalarFunctionV1::DateTruncHour => {
            ts_ns - day_remainder.rem_euclid(3_600_000_000_000)
        }
        BuiltinScalarFunctionV1::DateTruncDay => days * 86_400_000_000_000,
        _ => unreachable!(),
    };
    Ok(RuntimeScalarValue::TimestampNanosecond(truncated))
}

fn timestamp_add_interval(
    function: BuiltinScalarFunctionV1,
    timestamp: &RuntimeScalarValue,
    interval_ns: &RuntimeScalarValue,
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    let ts = match timestamp {
        RuntimeScalarValue::TimestampNanosecond(ns) => *ns,
        RuntimeScalarValue::Null(_) => {
            return Ok(RuntimeScalarValue::Null(
                RuntimeScalarTypeV1::TimestampNanosecond,
            ));
        }
        other => {
            return Err(ExpressionEvaluationError::Failed(format!(
                "timestamp arithmetic requires timestamp_nanosecond, got {:?}",
                other.data_type()
            )));
        }
    };
    let interval = match interval_ns {
        RuntimeScalarValue::Int64(ns) => *ns,
        RuntimeScalarValue::Null(_) => {
            return Ok(RuntimeScalarValue::Null(
                RuntimeScalarTypeV1::TimestampNanosecond,
            ));
        }
        other => {
            return Err(ExpressionEvaluationError::Failed(format!(
                "timestamp arithmetic requires an int64 nanosecond interval, got {:?}",
                other.data_type()
            )));
        }
    };
    let result = match function {
        BuiltinScalarFunctionV1::TimestampAddNanoseconds => {
            ts.checked_add(interval).ok_or_else(|| {
                ExpressionEvaluationError::Failed("timestamp addition overflow".to_string())
            })?
        }
        BuiltinScalarFunctionV1::TimestampSubtractNanoseconds => {
            ts.checked_sub(interval).ok_or_else(|| {
                ExpressionEvaluationError::Failed("timestamp subtraction overflow".to_string())
            })?
        }
        _ => unreachable!(),
    };
    Ok(RuntimeScalarValue::TimestampNanosecond(result))
}

fn date_add_days(
    date: &RuntimeScalarValue,
    days: &RuntimeScalarValue,
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    let date = match date {
        RuntimeScalarValue::Date32(days_since_epoch) => *days_since_epoch,
        RuntimeScalarValue::Null(_) => {
            return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Date32));
        }
        other => {
            return Err(ExpressionEvaluationError::Failed(format!(
                "DATE + days requires date32, got {:?}",
                other.data_type()
            )));
        }
    };
    let days = match days {
        RuntimeScalarValue::Int64(days) => *days,
        RuntimeScalarValue::Null(_) => {
            return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Date32));
        }
        other => {
            return Err(ExpressionEvaluationError::Failed(format!(
                "DATE + days requires an int64 day count, got {:?}",
                other.data_type()
            )));
        }
    };
    let result =
        i32::try_from(i64::from(date).checked_add(days).ok_or_else(|| {
            ExpressionEvaluationError::Failed("date addition overflow".to_string())
        })?)
        .map_err(|_| ExpressionEvaluationError::Failed("date addition overflow".to_string()))?;
    Ok(RuntimeScalarValue::Date32(result))
}

/// Duration in nanoseconds for a fixed-duration interval literal.
pub fn interval_nanoseconds(millis: i64, seconds: i64, minutes: i64, hours: i64, days: i64) -> i64 {
    let _ = Duration::new(0, 0);
    (days * 86_400_000_000_000_i64)
        .checked_add(hours * 3_600_000_000_000)
        .and_then(|value| value.checked_add(minutes * 60_000_000_000))
        .and_then(|value| value.checked_add(seconds * 1_000_000_000))
        .and_then(|value| value.checked_add(millis * 1_000_000))
        .unwrap_or(i64::MAX)
}

/// Compiled-in UDF implementations (Phase 8.4). The identity must be
/// resolved against the registry before evaluation; an unknown identity or
/// a semantic version / digest mismatch fails closed.
pub fn evaluate_udf(
    identity: &velorix_core::view_plan::BuiltinUdfIdentityV1,
    args: &[RuntimeScalarValue],
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    let registered = velorix_core::view_plan::builtin_udf_identity_for_name(&identity.name)
        .ok_or_else(|| {
            ExpressionEvaluationError::Failed(format!(
                "builtin UDF `{}` is not in the compiled registry",
                identity.name
            ))
        })?;
    if registered != *identity {
        return Err(ExpressionEvaluationError::Failed(format!(
            "builtin UDF identity mismatch for `{}`: expected version {} digest {}",
            identity.name, registered.semantic_version, registered.implementation_digest
        )));
    }
    match identity.name.as_str() {
        "vx_strlen" => {
            let value = match &args[0] {
                RuntimeScalarValue::Utf8(value) => value,
                RuntimeScalarValue::Null(_) => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64));
                }
                other => {
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "vx_strlen requires utf8, got {:?}",
                        other.data_type()
                    )));
                }
            };
            Ok(RuntimeScalarValue::Int64(value.chars().count() as i64))
        }
        "vx_sign" => {
            let value = match &args[0] {
                RuntimeScalarValue::Int64(value) => *value,
                RuntimeScalarValue::Null(_) => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64));
                }
                other => {
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "vx_sign requires int64, got {:?}",
                        other.data_type()
                    )));
                }
            };
            Ok(RuntimeScalarValue::Int64(value.signum()))
        }
        "vx_clamp" => {
            let mut values = Vec::with_capacity(args.len());
            for arg in args {
                match arg {
                    RuntimeScalarValue::Int64(value) => values.push(*value),
                    RuntimeScalarValue::Null(_) => {
                        return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64));
                    }
                    other => {
                        return Err(ExpressionEvaluationError::Failed(format!(
                            "vx_clamp requires int64, got {:?}",
                            other.data_type()
                        )));
                    }
                }
            }
            if values[1] > values[2] {
                return Err(ExpressionEvaluationError::Failed(
                    "vx_clamp: lower bound exceeds upper bound".to_string(),
                ));
            }
            Ok(RuntimeScalarValue::Int64(
                values[0].clamp(values[1], values[2]),
            ))
        }
        other => Err(ExpressionEvaluationError::Failed(format!(
            "builtin UDF `{other}` has no compiled implementation"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn string_budget_limits_nested_concat_and_keeps_coalesce_lazy() {
        let column = || TypedExprNodeV1 {
            result_type: RuntimeScalarTypeV1::Utf8,
            nullable: false,
            kind: TypedExprKindV1::Column {
                column_id: "v".into(),
            },
        };
        let concat = |a, b| TypedExprNodeV1 {
            result_type: RuntimeScalarTypeV1::Utf8,
            nullable: false,
            kind: TypedExprKindV1::Call {
                function: BuiltinScalarFunctionV1::Concat,
                args: vec![a, b],
            },
        };
        let nested = concat(concat(column(), column()), concat(column(), column()));
        let get = |_: &str| Some(RuntimeScalarValue::Utf8("ab".into()));
        let size = |_: &str| Some(2);
        let mut limited = 7;
        assert!(evaluate_node_with_string_budget(&nested, &get, &size, &mut limited).is_err());
        assert_eq!(limited, 3); // Inner CONCAT's four-byte result was never allocated.
        assert_eq!(
            evaluate_node(&nested, &get).unwrap(),
            RuntimeScalarValue::Utf8("abababab".into())
        );
        assert_eq!(
            evaluate_node_with_string_budget(&nested, &get, &size, &mut 24).unwrap(),
            RuntimeScalarValue::Utf8("abababab".into())
        );
        let lazy = TypedExprNodeV1 {
            result_type: RuntimeScalarTypeV1::Utf8,
            nullable: false,
            kind: TypedExprKindV1::Call {
                function: BuiltinScalarFunctionV1::CoalesceUtf8,
                args: vec![column(), nested],
            },
        };
        assert_eq!(
            evaluate_node_with_string_budget(&lazy, &get, &size, &mut 2).unwrap(),
            RuntimeScalarValue::Utf8("ab".into())
        );
    }

    #[test]
    fn concat_ignores_null_arguments_and_returns_empty_for_all_nulls() {
        let evaluate = |values: &[Option<&str>]| {
            let args = values
                .iter()
                .map(|value| TypedExprNodeV1 {
                    result_type: RuntimeScalarTypeV1::Utf8,
                    nullable: value.is_none(),
                    kind: TypedExprKindV1::Literal {
                        value: value.map_or(
                            ScalarLiteralV1::Null {
                                data_type: RuntimeScalarTypeV1::Utf8,
                            },
                            |value| ScalarLiteralV1::Utf8 {
                                value: (*value).into(),
                            },
                        ),
                    },
                })
                .collect();
            let program = TypedExprProgramV1 {
                encoding_version: TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1,
                root: TypedExprNodeV1 {
                    result_type: RuntimeScalarTypeV1::Utf8,
                    nullable: true,
                    kind: TypedExprKindV1::Call {
                        function: BuiltinScalarFunctionV1::Concat,
                        args,
                    },
                },
            };
            evaluate_typed_expr(&program, &|_| None).unwrap()
        };

        for (values, expected) in [
            (
                &[Some("left"), None, Some("right")][..],
                RuntimeScalarValue::Utf8("leftright".into()),
            ),
            (
                &[None, Some("value")][..],
                RuntimeScalarValue::Utf8("value".into()),
            ),
            (
                &[Some("value"), None][..],
                RuntimeScalarValue::Utf8("value".into()),
            ),
            (
                &[None, None, None][..],
                RuntimeScalarValue::Utf8(String::new()),
            ),
            (
                &[Some(""), Some("a"), Some(""), Some("b"), Some("")][..],
                RuntimeScalarValue::Utf8("ab".into()),
            ),
        ] {
            assert_eq!(evaluate(values), expected);
        }
    }

    #[test]
    fn string_budget_rejects_json_before_accessing_arguments() {
        let node = TypedExprNodeV1 {
            result_type: RuntimeScalarTypeV1::Boolean,
            nullable: true,
            kind: TypedExprKindV1::Call {
                function: BuiltinScalarFunctionV1::JsonValid,
                args: vec![TypedExprNodeV1 {
                    result_type: RuntimeScalarTypeV1::Utf8,
                    nullable: false,
                    kind: TypedExprKindV1::Column {
                        column_id: "v".into(),
                    },
                }],
            },
        };
        let get = |_: &str| -> Option<RuntimeScalarValue> { panic!("column accessed") };
        let size = |_: &str| -> Option<usize> { panic!("size accessed") };
        assert!(matches!(
            evaluate_node_with_string_budget(&node, &get, &size, &mut 10),
            Err(ExpressionEvaluationError::Failed(message)) if message.contains("JSON")
        ));
    }

    #[test]
    fn string_budget_precharges_columns_and_is_cumulative() {
        use std::cell::Cell;
        let node = TypedExprNodeV1 {
            result_type: RuntimeScalarTypeV1::Utf8,
            nullable: false,
            kind: TypedExprKindV1::Column {
                column_id: "v".into(),
            },
        };
        let calls = Cell::new(0);
        let get = |_: &str| {
            calls.set(calls.get() + 1);
            Some(RuntimeScalarValue::Utf8("ab".into()))
        };
        let size = |_: &str| Some(2);
        let program = TypedExprProgramV1 {
            encoding_version: 1,
            root: node.clone(),
        };
        let compiled = crate::compiled_expression::CompiledTypedExpr::compile(&program).unwrap();
        let mut remaining = 1;
        assert!(compiled
            .evaluate_with_string_budget(&get, &size, &mut remaining)
            .is_err());
        assert_eq!(calls.get(), 0);
        remaining = 4;
        evaluate_node_with_string_budget(&node, &get, &size, &mut remaining).unwrap();
        evaluate_node_with_string_budget(&node, &get, &size, &mut remaining).unwrap();
        assert_eq!(remaining, 0);
        assert!(evaluate_node_with_string_budget(&node, &get, &size, &mut remaining).is_err());
        remaining = 2;
        assert!(evaluate_node_with_string_budget(&node, &get, &size, &mut remaining).is_ok());
    }

    #[test]
    fn string_budget_cast_unicode_and_lazy_case() {
        let literal = |value: &str| TypedExprNodeV1 {
            result_type: RuntimeScalarTypeV1::Utf8,
            nullable: false,
            kind: TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Utf8 {
                    value: value.into(),
                },
            },
        };
        let call = |function, result_type, args| TypedExprNodeV1 {
            result_type,
            nullable: false,
            kind: TypedExprKindV1::Call { function, args },
        };
        let get = |_: &str| None;
        let size = |_: &str| None;
        for (function, input, expected, bytes) in [
            (BuiltinScalarFunctionV1::Upper, "ß", "SS", 4),
            (BuiltinScalarFunctionV1::Lower, "İ", "i\u{307}", 5),
        ] {
            let node = call(function, RuntimeScalarTypeV1::Utf8, vec![literal(input)]);
            assert!(
                evaluate_node_with_string_budget(&node, &get, &size, &mut (bytes - 1)).is_err()
            );
            let mut exact = bytes;
            assert_eq!(
                evaluate_node_with_string_budget(&node, &get, &size, &mut exact).unwrap(),
                RuntimeScalarValue::Utf8(expected.into())
            );
        }
        let number = TypedExprNodeV1 {
            result_type: RuntimeScalarTypeV1::Int64,
            nullable: false,
            kind: TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Int64(-42),
            },
        };
        let cast = call(
            BuiltinScalarFunctionV1::Int64ToUtf8,
            RuntimeScalarTypeV1::Utf8,
            vec![number],
        );
        assert!(evaluate_node_with_string_budget(&cast, &get, &size, &mut 2).is_err());
        assert_eq!(
            evaluate_node_with_string_budget(&cast, &get, &size, &mut 3).unwrap(),
            RuntimeScalarValue::Utf8("-42".into())
        );
        let boolean = |v| TypedExprNodeV1 {
            result_type: RuntimeScalarTypeV1::Boolean,
            nullable: false,
            kind: TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Boolean(v),
            },
        };
        let unused = call(
            BuiltinScalarFunctionV1::IsNullScalar,
            RuntimeScalarTypeV1::Boolean,
            vec![literal("unaffordable")],
        );
        let case = call(
            BuiltinScalarFunctionV1::CaseBoolean,
            RuntimeScalarTypeV1::Boolean,
            vec![boolean(true), boolean(true), unused],
        );
        assert_eq!(
            evaluate_node_with_string_budget(&case, &get, &size, &mut 0).unwrap(),
            RuntimeScalarValue::Boolean(true)
        );
    }

    #[test]
    fn exact_numeric_comparison_null_and_coalesce() {
        let cases = [
            (
                RuntimeScalarValue::Int8(i8::MIN),
                RuntimeScalarValue::Int8(i8::MAX),
            ),
            (
                RuntimeScalarValue::Int16(i16::MIN),
                RuntimeScalarValue::Int16(i16::MAX),
            ),
            (
                RuntimeScalarValue::Int32(i32::MIN),
                RuntimeScalarValue::Int32(i32::MAX),
            ),
            (
                RuntimeScalarValue::UInt8(0),
                RuntimeScalarValue::UInt8(u8::MAX),
            ),
            (
                RuntimeScalarValue::UInt16(0),
                RuntimeScalarValue::UInt16(u16::MAX),
            ),
            (
                RuntimeScalarValue::UInt32(0),
                RuntimeScalarValue::UInt32(u32::MAX),
            ),
            (
                RuntimeScalarValue::UInt64(u64::MAX - 1),
                RuntimeScalarValue::UInt64(u64::MAX),
            ),
            (
                RuntimeScalarValue::Float32(-f32::MAX),
                RuntimeScalarValue::Float32(f32::MAX),
            ),
        ];
        for (low, high) in cases {
            let ty = low.data_type();
            let col = |id: &str| TypedExprNodeV1 {
                result_type: ty,
                nullable: true,
                kind: TypedExprKindV1::Column {
                    column_id: id.into(),
                },
            };
            let comparison = TypedExprProgramV1 {
                encoding_version: 1,
                root: TypedExprNodeV1 {
                    result_type: RuntimeScalarTypeV1::Boolean,
                    nullable: true,
                    kind: TypedExprKindV1::Call {
                        function: BuiltinScalarFunctionV1::LessScalar,
                        args: vec![col("a"), col("b")],
                    },
                },
            };
            assert_eq!(
                evaluate_typed_expr(&comparison, &|id| Some(if id == "a" {
                    low.clone()
                } else {
                    high.clone()
                }))
                .unwrap(),
                RuntimeScalarValue::Boolean(true)
            );
            assert_eq!(
                evaluate_typed_expr(&comparison, &|_| Some(RuntimeScalarValue::Null(ty))).unwrap(),
                RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean)
            );
            let coalesce = TypedExprProgramV1 {
                encoding_version: 1,
                root: TypedExprNodeV1 {
                    result_type: ty,
                    nullable: true,
                    kind: TypedExprKindV1::Call {
                        function: BuiltinScalarFunctionV1::CoalesceScalar,
                        args: vec![col("a"), col("b")],
                    },
                },
            };
            assert_eq!(
                evaluate_typed_expr(&coalesce, &|id| Some(if id == "a" {
                    RuntimeScalarValue::Null(ty)
                } else {
                    high.clone()
                }))
                .unwrap(),
                high
            );
            let arithmetic = TypedExprProgramV1 {
                encoding_version: 1,
                root: TypedExprNodeV1 {
                    result_type: RuntimeScalarTypeV1::Int64,
                    nullable: true,
                    kind: TypedExprKindV1::Call {
                        function: BuiltinScalarFunctionV1::AddInt64,
                        args: vec![col("a"), col("b")],
                    },
                },
            };
            assert!(arithmetic.validate().is_err());
        }
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::LessScalar,
                &[
                    RuntimeScalarValue::Float32(f32::INFINITY),
                    RuntimeScalarValue::Float32(1.0)
                ]
            )
            .unwrap(),
            RuntimeScalarValue::Boolean(false)
        );
    }

    #[test]
    fn substring_with_omitted_length_runs_validated_program() {
        let program = TypedExprProgramV1 {
            encoding_version: 1,
            root: TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::Utf8,
                nullable: true,
                kind: TypedExprKindV1::Call {
                    function: BuiltinScalarFunctionV1::Substring,
                    args: vec![
                        TypedExprNodeV1 {
                            result_type: RuntimeScalarTypeV1::Utf8,
                            nullable: true,
                            kind: TypedExprKindV1::Column {
                                column_id: "text".into(),
                            },
                        },
                        TypedExprNodeV1 {
                            result_type: RuntimeScalarTypeV1::Int64,
                            nullable: false,
                            kind: TypedExprKindV1::Column {
                                column_id: "start".into(),
                            },
                        },
                    ],
                },
            },
        };
        for (text, start, expected) in [
            (Some("a한🙂z"), 2, Some("한🙂z")),
            (Some("abc"), 4, Some("")),
            (None, 1, None),
        ] {
            let get = |name: &str| match name {
                "text" => Some(
                    text.map_or(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8), |s| {
                        RuntimeScalarValue::Utf8(s.into())
                    }),
                ),
                "start" => Some(RuntimeScalarValue::Int64(start)),
                _ => None,
            };
            let actual = evaluate_typed_expr(&program, &get).unwrap();
            assert_eq!(
                actual,
                expected.map_or(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8), |s| {
                    RuntimeScalarValue::Utf8(s.into())
                })
            );
        }
    }

    #[test]
    fn directional_trim_uses_ascii_spaces_or_an_explicit_character_set() {
        for (function, expected) in [
            (BuiltinScalarFunctionV1::Trim, "\tvalue\t"),
            (BuiltinScalarFunctionV1::LTrim, "\tvalue\t "),
            (BuiltinScalarFunctionV1::RTrim, " \tvalue\t"),
        ] {
            assert_eq!(
                evaluate_call(function, &[RuntimeScalarValue::Utf8(" \tvalue\t ".into())]).unwrap(),
                RuntimeScalarValue::Utf8(expected.into())
            );
        }
        for (function, expected) in [
            (BuiltinScalarFunctionV1::Trim, "value"),
            (BuiltinScalarFunctionV1::LTrim, "valueyxy"),
            (BuiltinScalarFunctionV1::RTrim, "xyxvalue"),
        ] {
            assert_eq!(
                evaluate_call(
                    function,
                    &[
                        RuntimeScalarValue::Utf8("xyxvalueyxy".into()),
                        RuntimeScalarValue::Utf8("xy".into()),
                    ]
                )
                .unwrap(),
                RuntimeScalarValue::Utf8(expected.into())
            );
            assert_eq!(
                evaluate_call(
                    function,
                    &[
                        RuntimeScalarValue::Utf8(" \tvalue\t ".into()),
                        RuntimeScalarValue::Utf8("-".into()),
                    ]
                )
                .unwrap(),
                RuntimeScalarValue::Utf8(" \tvalue\t ".into())
            );
        }
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::LTrim,
                &[
                    RuntimeScalarValue::Utf8("value".into()),
                    RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8),
                ]
            )
            .unwrap(),
            RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8)
        );
    }

    #[test]
    fn json_numeric_string_missing_malformed_and_null() {
        let path = RuntimeScalarValue::Utf8("$.active_p".into());
        for (json, expected) in [
            (r#"{"active_p":" -12.5 "}"#, Some(-12.5)),
            (r#"{"active_p":4}"#, Some(4.0)),
            (r#"{"active_p":null}"#, None),
            (r#"{}"#, None),
            ("broken", None),
            (r#"{"active_p":"NaN"}"#, None),
            (r#"{"active_p":"1e400"}"#, None),
        ] {
            let extracted = evaluate_call(
                BuiltinScalarFunctionV1::JsonExtractString,
                &[RuntimeScalarValue::Utf8(json.into()), path.clone()],
            )
            .unwrap();
            let converted =
                evaluate_call(BuiltinScalarFunctionV1::TryCastFloat64, &[extracted]).unwrap();
            match expected {
                Some(expected) => assert_eq!(converted, RuntimeScalarValue::Float64(expected)),
                None => assert_eq!(
                    converted,
                    RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64)
                ),
            }
        }
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::JsonValid,
                &[RuntimeScalarValue::Utf8("broken".into())]
            )
            .unwrap(),
            RuntimeScalarValue::Boolean(false)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::TryCastFloat64,
                &[RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8)]
            )
            .unwrap(),
            RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64)
        );
    }

    #[test]
    fn float_controls_and_negative_time_bucket() {
        use RuntimeScalarValue::{Float64, Int64, TimestampNanosecond, Utf8};
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::GreatestFloat64,
                &[Float64(-12.5), Int64(0)]
            )
            .unwrap(),
            Float64(0.0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::RoundFloat64,
                &[Float64(-12.345), Int64(2)]
            )
            .unwrap(),
            Float64(-12.35)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::NullIfFloat64,
                &[Float64(0.0), Int64(0)]
            )
            .unwrap(),
            RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::CoalesceFloat64,
                &[
                    RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64),
                    Int64(0)
                ]
            )
            .unwrap(),
            Float64(0.0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::TimeBucketNanoseconds,
                &[
                    Int64(60_000_000_000),
                    TimestampNanosecond(-1),
                    Utf8("Asia/Seoul".into())
                ]
            )
            .unwrap(),
            TimestampNanosecond(-60_000_000_000)
        );
    }

    #[test]
    fn greatest_least_evaluate_integral_values_and_ignore_nulls() {
        use RuntimeScalarValue::{Int32, Int64};

        let int32_args = [
            Int32(-4),
            RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int32),
            Int32(9),
        ];
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::GreatestInt32, &int32_args).unwrap(),
            Int32(9)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::LeastInt32, &int32_args).unwrap(),
            Int32(-4)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::GreatestInt32,
                &[
                    RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int32),
                    RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int32),
                ]
            )
            .unwrap(),
            RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int32)
        );

        let int64_args = [Int64(i64::MIN), Int64(0), Int64(i64::MAX)];
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::GreatestInt64, &int64_args).unwrap(),
            Int64(i64::MAX)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::LeastInt64, &int64_args).unwrap(),
            Int64(i64::MIN)
        );
        assert!(evaluate_call(
            BuiltinScalarFunctionV1::GreatestInt32,
            &[Int64(1), Int32(2)]
        )
        .is_err());
    }

    use velorix_core::view_plan::{
        BuiltinScalarFunctionV1, RuntimeScalarTypeV1, ScalarLiteralV1, TypedExprKindV1,
        TypedExprNodeV1, TypedExprProgramV1, TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1,
    };

    #[test]
    fn trim_with_a_nullable_character_control_propagates_null() {
        let program = TypedExprProgramV1 {
            encoding_version: TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1,
            root: TypedExprNodeV1 {
                result_type: RuntimeScalarTypeV1::Utf8,
                nullable: true,
                kind: TypedExprKindV1::Call {
                    function: BuiltinScalarFunctionV1::Trim,
                    args: vec![
                        TypedExprNodeV1 {
                            result_type: RuntimeScalarTypeV1::Utf8,
                            nullable: false,
                            kind: TypedExprKindV1::Literal {
                                value: ScalarLiteralV1::Utf8 {
                                    value: "xxvaluexx".to_string(),
                                },
                            },
                        },
                        TypedExprNodeV1 {
                            result_type: RuntimeScalarTypeV1::Utf8,
                            nullable: true,
                            kind: TypedExprKindV1::Literal {
                                value: ScalarLiteralV1::Null {
                                    data_type: RuntimeScalarTypeV1::Utf8,
                                },
                            },
                        },
                    ],
                },
            },
        };
        assert_eq!(
            evaluate_typed_expr(&program, &|_| None).unwrap(),
            RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8)
        );
    }

    #[test]
    fn float_infinity_is_consistent_across_scalar_operations() {
        use RuntimeScalarValue::{Float32, Float64};
        let inf = f64::INFINITY;
        let neg_inf = f64::NEG_INFINITY;

        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::AddFloat64,
                &[Float64(neg_inf), Float64(1.0)]
            )
            .unwrap(),
            Float64(neg_inf)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::SubtractFloat64,
                &[Float64(inf), Float64(1.0)]
            )
            .unwrap(),
            Float64(inf)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::MultiplyFloat64,
                &[Float64(neg_inf), Float64(2.0)]
            )
            .unwrap(),
            Float64(neg_inf)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ModuloFloat64,
                &[Float64(1.0), Float64(inf)]
            )
            .unwrap(),
            Float64(1.0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::GreatestFloat64,
                &[Float64(neg_inf), Float64(0.0)]
            )
            .unwrap(),
            Float64(0.0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::LessScalar,
                &[Float64(neg_inf), Float64(1.0)]
            )
            .unwrap(),
            RuntimeScalarValue::Boolean(true)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::LessScalar,
                &[Float32(f32::NEG_INFINITY), Float32(1.0)]
            )
            .unwrap(),
            RuntimeScalarValue::Boolean(true)
        );

        for (function, input, expected) in [
            (BuiltinScalarFunctionV1::AbsFloat64, neg_inf, inf),
            (BuiltinScalarFunctionV1::CeilFloat64, neg_inf, neg_inf),
            (BuiltinScalarFunctionV1::FloorFloat64, inf, inf),
            (BuiltinScalarFunctionV1::RoundFloat64, neg_inf, neg_inf),
        ] {
            assert_eq!(
                evaluate_call(function, &[Float64(input)]).unwrap(),
                Float64(expected)
            );
        }
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::TryCastBoolean, &[Float64(neg_inf)]).unwrap(),
            RuntimeScalarValue::Boolean(true)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::TryCastBoolean,
                &[Float64(f64::NAN)]
            )
            .unwrap(),
            RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::TryCastFloat64, &[Float64(inf)]).unwrap(),
            RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64)
        );

        for (function, args) in [
            (
                BuiltinScalarFunctionV1::AddFloat64,
                [Float64(inf), Float64(neg_inf)],
            ),
            (
                BuiltinScalarFunctionV1::MultiplyFloat64,
                [Float64(0.0), Float64(inf)],
            ),
            (
                BuiltinScalarFunctionV1::ModuloFloat64,
                [Float64(inf), Float64(1.0)],
            ),
        ] {
            assert_eq!(
                evaluate_call(function, &args),
                Err(ExpressionEvaluationError::NonFiniteFloat)
            );
        }
        for function in [
            BuiltinScalarFunctionV1::DivideFloat64,
            BuiltinScalarFunctionV1::ModuloFloat64,
        ] {
            assert!(evaluate_call(function, &[Float64(1.0), Float64(0.0)]).is_err());
        }
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::LessScalar,
                &[Float32(f32::NAN), Float32(1.0)]
            ),
            Err(ExpressionEvaluationError::NonFiniteFloat)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::LessScalar,
                &[Float64(f64::NAN), Float64(1.0)]
            ),
            Err(ExpressionEvaluationError::NonFiniteFloat)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::GreatestFloat64,
                &[Float64(f64::NAN), Float64(0.0)]
            ),
            Err(ExpressionEvaluationError::NonFiniteFloat)
        );
    }
}
