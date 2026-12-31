//! Shared deterministic scalar evaluator for `TypedExprProgramV1`.
//!
//! Every operator (filter/project, aggregate, join, window, analytic) that
//! admits typed expressions evaluates them here, so expression semantics
//! live in exactly one place. All functions are pure and deterministic;
//! float comparisons order signed NaNs, while arithmetic applies per-operator guards.

use std::time::Duration;

use arrow::datatypes::TimeUnit;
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
    #[error("Overflow while rounding {data_type}")]
    IntegerRoundOverflow { data_type: String },
    #[error("integer overflow in ABS for {data_type}")]
    IntegerAbsOverflow { data_type: String },
    #[error("integer arithmetic overflow")]
    IntegerArithmeticOverflow,
    #[error("integer division by zero")]
    IntegerDivisionByZero,
    #[error("zero raised to a negative power is undefined")]
    ZeroToNegativePower,
    #[error("{function} requested length {target} too large for Arrow Utf8")]
    Utf8OffsetOverflow {
        function: &'static str,
        target: usize,
    },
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
    ApplyTimestamp(TimestampProjection<'a>),
    ResumeInList(&'a [TypedExprNodeV1]),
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
                TypedExprKindV1::Call {
                    function: F::InListScalar,
                    args,
                } => {
                    tasks.push(EvaluationTask::ResumeInList(args));
                    tasks.push(EvaluationTask::Evaluate(&args[0]));
                }
                TypedExprKindV1::Call { function, args } => {
                    if is_date_trunc(*function) {
                        if let Some(projection) = TimestampProjection::from_node(node) {
                            charge_string(budget, projection.literal_bytes)?;
                            let input = projection.input;
                            tasks.push(EvaluationTask::ApplyTimestamp(projection));
                            tasks.push(EvaluationTask::Evaluate(input));
                            continue;
                        }
                    }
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
            EvaluationTask::ResumeInList(args) => {
                // NULL IN a nonempty list is unknown regardless of the candidates.
                if matches!(values.last(), Some(RuntimeScalarValue::Null(_))) {
                    values.pop();
                    values.push(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean));
                } else {
                    tasks.push(EvaluationTask::ApplyCall(F::InListScalar, args.len()));
                    tasks.extend(args[1..].iter().rev().map(EvaluationTask::Evaluate));
                }
            }
            EvaluationTask::ApplyTimestamp(projection) => {
                let input = values.pop().expect("evaluated timestamp input");
                let ticks = projection.apply(&input)?;
                values.push(timestamp_as_nanos(ticks, projection.unit())?);
            }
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

// Arrow Utf8 offsets are signed 32-bit byte counts. SQL padding lengths
// count characters, so check full cycles and the trailing prefix separately.
fn pad_bytes(
    function: BuiltinScalarFunctionV1,
    input: &str,
    target: usize,
    fill: &str,
) -> Result<usize, ExpressionEvaluationError> {
    let too_large = || {
        let name = if function == BuiltinScalarFunctionV1::LPad {
            "lpad"
        } else {
            "rpad"
        };
        ExpressionEvaluationError::Utf8OffsetOverflow {
            function: name,
            target,
        }
    };
    if target > i32::MAX as usize {
        return Err(too_large());
    }
    if let Some((end, _)) = input.char_indices().nth(target) {
        return Ok(end);
    }
    if fill.is_empty() {
        return Ok(input.len());
    }
    let needed = target - input.chars().count();
    let width = fill.chars().count();
    let partial = fill
        .char_indices()
        .nth(needed % width)
        .map_or(0, |(offset, _)| offset);
    (needed / width)
        .checked_mul(fill.len())
        .and_then(|bytes| bytes.checked_add(partial))
        .and_then(|bytes| bytes.checked_add(input.len()))
        .filter(|bytes| *bytes <= i32::MAX as usize)
        .ok_or_else(too_large)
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
        F::StringConcat => {
            if args.iter().any(|arg| matches!(arg, V::Null(_))) {
                0
            } else {
                args.iter()
                    .take_while(|arg| matches!(arg, V::Utf8(_)))
                    .try_fold(0usize, |n, v| n.checked_add(len(v)))
                    .ok_or_else(overflow)?
            }
        }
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
        F::Reverse => len(&args[0]),
        F::Chr => 4,
        F::Repeat => match (&args[0], &args[1]) {
            (V::Utf8(s), V::Int64(n)) if *n > 0 => usize::try_from(*n)
                .ok()
                .and_then(|n| s.len().checked_mul(n))
                .ok_or_else(overflow)?,
            _ => 0,
        },
        F::LPad | F::RPad => match (&args[0], &args[1]) {
            (V::Utf8(s), V::Int64(n)) if *n > 0 => {
                let target = usize::try_from(*n).map_err(|_| overflow())?;
                match args.get(2) {
                    None => pad_bytes(function, s, target, " ")?,
                    Some(V::Utf8(fill)) => pad_bytes(function, s, target, fill)?,
                    _ => 0,
                }
            }
            _ => 0,
        },
        F::SplitPart | F::Left | F::Right | F::Translate | F::InitCap => len(&args[0]),
        F::Replace => match (&args[0], &args[1], &args[2]) {
            (V::Utf8(s), V::Utf8(from), V::Utf8(to)) => {
                if from.is_empty() {
                    s.len()
                        .checked_add(
                            to.len()
                                .checked_mul(s.chars().count() + 1)
                                .ok_or_else(overflow)?,
                        )
                        .ok_or_else(overflow)?
                } else {
                    s.len()
                        .checked_add(
                            to.len()
                                .checked_mul(s.len() / from.len() + 1)
                                .ok_or_else(overflow)?,
                        )
                        .ok_or_else(overflow)?
                }
            }
            _ => len(&args[0]),
        },
        F::ToHex => 16,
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
        ScalarLiteralV1::Int8(value) => RuntimeScalarValue::Int8(*value),
        ScalarLiteralV1::Int16(value) => RuntimeScalarValue::Int16(*value),
        ScalarLiteralV1::Int32(value) => RuntimeScalarValue::Int32(*value),
        ScalarLiteralV1::UInt8(value) => RuntimeScalarValue::UInt8(*value),
        ScalarLiteralV1::UInt16(value) => RuntimeScalarValue::UInt16(*value),
        ScalarLiteralV1::UInt32(value) => RuntimeScalarValue::UInt32(*value),
        ScalarLiteralV1::UInt64(value) => RuntimeScalarValue::UInt64(*value),
        ScalarLiteralV1::Float32 { canonical_bits } => {
            RuntimeScalarValue::Float32(f32::from_bits(*canonical_bits))
        }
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

fn edit_distance(left: &str, right: &str) -> Result<i32, ExpressionEvaluationError> {
    let (m, n) = (left.chars().count(), right.chars().count());
    if m < n {
        return edit_distance(right, left);
    }
    let size = i32::try_from(m)
        .map_err(|_| ExpressionEvaluationError::Failed("LEVENSHTEIN exceeds Int32".into()))?;
    if n == 0 {
        return Ok(size);
    }
    if left == right {
        return Ok(0);
    }
    if m.saturating_mul(n) > 16 * 1024 * 1024 {
        return Err(ExpressionEvaluationError::Failed(
            "LEVENSHTEIN exceeds cell budget".into(),
        ));
    }
    let mut row: Vec<_> = (0..=n).collect();
    for (i, a) in left.chars().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, b) in right.chars().enumerate() {
            let above = row[j + 1];
            row[j + 1] = (diagonal + usize::from(a != b)).min(1 + above.min(row[j]));
            diagonal = above;
        }
    }
    Ok(row[n] as i32)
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
                value.map(RuntimeScalarValue::Int32).ok_or(
                    if *right == 0
                        && matches!(
                            function,
                            BuiltinScalarFunctionV1::DivideInt32
                                | BuiltinScalarFunctionV1::ModuloInt32
                        )
                    {
                        ExpressionEvaluationError::IntegerDivisionByZero
                    } else {
                        ExpressionEvaluationError::IntegerArithmeticOverflow
                    },
                )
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
                value.map(RuntimeScalarValue::Int64).ok_or(
                    if *right == 0
                        && matches!(
                            function,
                            BuiltinScalarFunctionV1::DivideInt64
                                | BuiltinScalarFunctionV1::ModuloInt64
                        )
                    {
                        ExpressionEvaluationError::IntegerDivisionByZero
                    } else {
                        ExpressionEvaluationError::IntegerArithmeticOverflow
                    },
                )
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
        BuiltinScalarFunctionV1::TimestampFromEpochSeconds => match &args[0] {
            RuntimeScalarValue::Utf8(text) => {
                parse_to_timestamp_utf8(text).map(RuntimeScalarValue::TimestampNanosecond)
            }
            // DF56 uses Rust's saturating cast after scaling epoch seconds
            // (NaN becomes zero). Explicit-unit constructors use checked ticks.
            arg @ (RuntimeScalarValue::Float32(_) | RuntimeScalarValue::Float64(_)) => {
                let nanos = float_operand(arg, function)? * 1_000_000_000.0;
                Ok(RuntimeScalarValue::TimestampNanosecond(nanos as i64))
            }
            arg => timestamp_as_nanos(timestamp_input(arg)?, TimeUnit::Second),
        },
        BuiltinScalarFunctionV1::ScaleIntervalNanoseconds => {
            if args
                .iter()
                .any(|arg| matches!(arg, RuntimeScalarValue::Null(_)))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64));
            }
            let micros = (float_operand(&args[0], function)? / 1_000.0
                * float_operand(&args[1], function)?)
            .round_ties_even();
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
            Ok(RuntimeScalarValue::Int64(ns))
        }
        // The typed child has already produced checked nanoseconds.
        BuiltinScalarFunctionV1::CastTimestampNanosecond => Ok(args[0].clone()),
        BuiltinScalarFunctionV1::SubtractInt64 => match args {
            [RuntimeScalarValue::Int64(left), RuntimeScalarValue::Int64(right)]
            | [RuntimeScalarValue::TimestampNanosecond(left), RuntimeScalarValue::TimestampNanosecond(right)] => {
                left.checked_sub(*right)
                    .map(RuntimeScalarValue::Int64)
                    .ok_or(ExpressionEvaluationError::IntegerArithmeticOverflow)
            }
            _ => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64)),
        },
        BuiltinScalarFunctionV1::AddInt64 => match args {
            [RuntimeScalarValue::Int64(left), RuntimeScalarValue::Int64(right)] => left
                .checked_add(*right)
                .map(RuntimeScalarValue::Int64)
                .ok_or(ExpressionEvaluationError::IntegerArithmeticOverflow),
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
        BuiltinScalarFunctionV1::InListScalar => {
            let mut unknown = matches!(args[0], RuntimeScalarValue::Null(_));
            for value in &args[1..] {
                if matches!(value, RuntimeScalarValue::Null(_)) {
                    unknown = true;
                } else if match (value, &args[0]) {
                    (RuntimeScalarValue::Float64(a), RuntimeScalarValue::Float64(b)) => {
                        a.total_cmp(b).is_eq()
                    }
                    (RuntimeScalarValue::Float32(a), RuntimeScalarValue::Float32(b)) => {
                        a.total_cmp(b).is_eq()
                    }
                    (a, b) => a == b,
                } {
                    return Ok(RuntimeScalarValue::Boolean(true));
                }
            }
            Ok(if unknown {
                RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean)
            } else {
                RuntimeScalarValue::Boolean(false)
            })
        }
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
                // Preserve -0.0 == +0.0; use Arrow's signed NaN ordering only
                // for pairs that IEEE partial comparison leaves unordered.
                [RuntimeScalarValue::Float32(left), RuntimeScalarValue::Float32(right)] => left
                    .partial_cmp(right)
                    .unwrap_or_else(|| left.total_cmp(right)),
                [RuntimeScalarValue::Int64(left), RuntimeScalarValue::Int64(right)]
                | [RuntimeScalarValue::TimestampNanosecond(left), RuntimeScalarValue::TimestampNanosecond(right)] => {
                    left.cmp(right)
                }
                [left, right] => {
                    let left = float_operand(left, function)?;
                    let right = float_operand(right, function)?;
                    left.partial_cmp(&right)
                        .unwrap_or_else(|| left.total_cmp(&right))
                }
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
            RuntimeScalarValue::Date32(days) => {
                Ok(RuntimeScalarValue::Float64(f64::from(days) * 86_400.0))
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
        BuiltinScalarFunctionV1::StringConcat => {
            if args.len() != 2 {
                return Err(ExpressionEvaluationError::Failed(
                    "|| requires exactly 2 utf8 arguments".into(),
                ));
            }
            let left = match &args[0] {
                RuntimeScalarValue::Utf8(value) => value.as_str(),
                RuntimeScalarValue::Null(_) => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
                }
                other => {
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "|| requires utf8 arguments, got {:?}",
                        other.data_type()
                    )));
                }
            };
            let right = match &args[1] {
                RuntimeScalarValue::Utf8(value) => value.as_str(),
                RuntimeScalarValue::Null(_) => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
                }
                other => {
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "|| requires utf8 arguments, got {:?}",
                        other.data_type()
                    )));
                }
            };
            let mut out = precharged.map_or_else(
                || String::with_capacity(left.len() + right.len()),
                String::with_capacity,
            );
            out.push_str(left);
            out.push_str(right);
            Ok(RuntimeScalarValue::Utf8(out))
        }
        BuiltinScalarFunctionV1::ConcatWs => {
            let sep = match &args[0] {
                RuntimeScalarValue::Utf8(value) => value.as_str(),
                RuntimeScalarValue::Null(_) => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
                }
                other => {
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "CONCAT_WS separator must be utf8, got {:?}",
                        other.data_type()
                    )));
                }
            };
            let mut out = precharged.map_or_else(String::new, String::with_capacity);
            let mut first = true;
            for arg in &args[1..] {
                match arg {
                    RuntimeScalarValue::Utf8(value) => {
                        if !first {
                            out.push_str(sep);
                        }
                        out.push_str(value);
                        first = false;
                    }
                    RuntimeScalarValue::Null(_) => {}
                    other => {
                        return Err(ExpressionEvaluationError::Failed(format!(
                            "CONCAT_WS requires utf8 arguments, got {:?}",
                            other.data_type()
                        )));
                    }
                }
            }
            Ok(RuntimeScalarValue::Utf8(out))
        }
        BuiltinScalarFunctionV1::LogFloat64 => {
            let (base, value) = match args {
                [value] => (None, value),
                [base, value] => (Some(base), value),
                _ => {
                    return Err(ExpressionEvaluationError::Failed(
                        "LOG expects 1 or 2 arguments".into(),
                    ));
                }
            };
            // Match typed inference before propagating NULL: a wider base also
            // widens the result, even when the value is a typed Float32 NULL.
            let is_f32 = args
                .iter()
                .all(|arg| arg.data_type() == RuntimeScalarTypeV1::Float32);
            if args
                .iter()
                .any(|arg| matches!(arg, RuntimeScalarValue::Null(_)))
            {
                return Ok(RuntimeScalarValue::Null(if is_f32 {
                    RuntimeScalarTypeV1::Float32
                } else {
                    RuntimeScalarTypeV1::Float64
                }));
            }
            let base = match base {
                Some(base) => float_operand(base, function)?,
                None => 10.0,
            };
            let value = float_operand(value, function)?;
            if is_f32 {
                Ok(RuntimeScalarValue::Float32((value as f32).log(base as f32)))
            } else {
                Ok(RuntimeScalarValue::Float64(value.log(base)))
            }
        }
        BuiltinScalarFunctionV1::ToTimestampSeconds
        | BuiltinScalarFunctionV1::ToTimestampMillis
        | BuiltinScalarFunctionV1::ToTimestampMicros
        | BuiltinScalarFunctionV1::ToTimestampNanos => {
            let unit = timestamp_unit(function).expect("timestamp constructor");
            timestamp_as_nanos(timestamp_input(&args[0])?, unit)
        }
        BuiltinScalarFunctionV1::Substring => {
            let (value, start, length) = match args {
                [RuntimeScalarValue::Null(_), ..]
                | [_, RuntimeScalarValue::Null(_), ..]
                | [_, _, RuntimeScalarValue::Null(_)] => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
                }
                [RuntimeScalarValue::Utf8(value), RuntimeScalarValue::Int64(start)] => {
                    (value, start, None)
                }
                [RuntimeScalarValue::Utf8(value), RuntimeScalarValue::Int64(start), RuntimeScalarValue::Int64(length)] => {
                    (value, start, Some(*length))
                }
                _ => {
                    return Err(ExpressionEvaluationError::Failed(
                        "SUBSTRING requires (utf8, int64, [int64])".to_string(),
                    ));
                }
            };
            if let Some(length) = length {
                if length < 0 {
                    return Err(ExpressionEvaluationError::Failed(
                        "SUBSTRING length must be non-negative".to_string(),
                    ));
                }
            }
            // Intersect the one-based SQL interval with the string. Widen before
            // subtracting or adding so extreme signed positions cannot wrap.
            let origin = i128::from(*start) - 1;
            let from = origin.max(0);
            let count = length.map_or(usize::MAX, |n| {
                usize::try_from((origin + i128::from(n) - from).max(0)).unwrap_or(usize::MAX)
            });
            let selected = value
                .chars()
                .skip(usize::try_from(from).unwrap_or(usize::MAX))
                .take(count)
                .collect();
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
        BuiltinScalarFunctionV1::BitLength | BuiltinScalarFunctionV1::OctetLength => {
            match &args[0] {
                RuntimeScalarValue::Utf8(value) => {
                    let raw = if function == BuiltinScalarFunctionV1::BitLength {
                        value.len().checked_mul(8).ok_or_else(|| {
                            ExpressionEvaluationError::Failed("BIT_LENGTH exceeds Int32".into())
                        })?
                    } else {
                        value.len()
                    };
                    let length = i32::try_from(raw).map_err(|_| {
                        ExpressionEvaluationError::Failed(format!("{function:?} exceeds Int32"))
                    })?;
                    Ok(RuntimeScalarValue::Int32(length))
                }
                RuntimeScalarValue::Null(_) => {
                    Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int32))
                }
                other => Err(ExpressionEvaluationError::Failed(format!(
                    "{function:?} requires utf8, got {:?}",
                    other.data_type()
                ))),
            }
        }
        BuiltinScalarFunctionV1::IsNan => match &args[0] {
            RuntimeScalarValue::Null(_) => {
                Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean))
            }
            RuntimeScalarValue::Float32(value) => Ok(RuntimeScalarValue::Boolean(value.is_nan())),
            RuntimeScalarValue::Float64(value) => Ok(RuntimeScalarValue::Boolean(value.is_nan())),
            RuntimeScalarValue::Int8(_)
            | RuntimeScalarValue::Int16(_)
            | RuntimeScalarValue::Int32(_)
            | RuntimeScalarValue::Int64(_)
            | RuntimeScalarValue::UInt8(_)
            | RuntimeScalarValue::UInt16(_)
            | RuntimeScalarValue::UInt32(_)
            | RuntimeScalarValue::UInt64(_)
            | RuntimeScalarValue::Decimal128 { .. } => Ok(RuntimeScalarValue::Boolean(false)),
            other => Err(ExpressionEvaluationError::Failed(format!(
                "ISNAN requires numeric input, got {:?}",
                other.data_type()
            ))),
        },
        BuiltinScalarFunctionV1::IsZero => match &args[0] {
            RuntimeScalarValue::Null(_) => {
                Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean))
            }
            RuntimeScalarValue::Float32(value) => Ok(RuntimeScalarValue::Boolean(*value == 0.0)),
            RuntimeScalarValue::Float64(value) => Ok(RuntimeScalarValue::Boolean(*value == 0.0)),
            RuntimeScalarValue::Int8(value) => Ok(RuntimeScalarValue::Boolean(*value == 0)),
            RuntimeScalarValue::Int16(value) => Ok(RuntimeScalarValue::Boolean(*value == 0)),
            RuntimeScalarValue::Int32(value) => Ok(RuntimeScalarValue::Boolean(*value == 0)),
            RuntimeScalarValue::Int64(value) => Ok(RuntimeScalarValue::Boolean(*value == 0)),
            RuntimeScalarValue::UInt8(value) => Ok(RuntimeScalarValue::Boolean(*value == 0)),
            RuntimeScalarValue::UInt16(value) => Ok(RuntimeScalarValue::Boolean(*value == 0)),
            RuntimeScalarValue::UInt32(value) => Ok(RuntimeScalarValue::Boolean(*value == 0)),
            RuntimeScalarValue::UInt64(value) => Ok(RuntimeScalarValue::Boolean(*value == 0)),
            RuntimeScalarValue::Decimal128 { unscaled, .. } => {
                Ok(RuntimeScalarValue::Boolean(*unscaled == 0))
            }
            other => Err(ExpressionEvaluationError::Failed(format!(
                "ISZERO requires numeric input, got {:?}",
                other.data_type()
            ))),
        },
        BuiltinScalarFunctionV1::NanVl => {
            if matches!(args[0], RuntimeScalarValue::Null(_)) {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64));
            }
            let first = float_operand(&args[0], function)?;
            if first.is_nan() {
                if matches!(args[1], RuntimeScalarValue::Null(_)) {
                    Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64))
                } else {
                    Ok(RuntimeScalarValue::Float64(float_operand(
                        &args[1], function,
                    )?))
                }
            } else {
                Ok(RuntimeScalarValue::Float64(first))
            }
        }
        BuiltinScalarFunctionV1::SqrtFloat64
        | BuiltinScalarFunctionV1::CbrtFloat64
        | BuiltinScalarFunctionV1::ExpFloat64
        | BuiltinScalarFunctionV1::LnFloat64
        | BuiltinScalarFunctionV1::Log2Float64
        | BuiltinScalarFunctionV1::Log10Float64
        | BuiltinScalarFunctionV1::TruncFloat64
        | BuiltinScalarFunctionV1::SignumFloat64
        | BuiltinScalarFunctionV1::SinFloat64
        | BuiltinScalarFunctionV1::CosFloat64
        | BuiltinScalarFunctionV1::TanFloat64
        | BuiltinScalarFunctionV1::AsinFloat64
        | BuiltinScalarFunctionV1::AcosFloat64
        | BuiltinScalarFunctionV1::AtanFloat64
        | BuiltinScalarFunctionV1::SinhFloat64
        | BuiltinScalarFunctionV1::CoshFloat64
        | BuiltinScalarFunctionV1::TanhFloat64
        | BuiltinScalarFunctionV1::AsinhFloat64
        | BuiltinScalarFunctionV1::AcoshFloat64
        | BuiltinScalarFunctionV1::AtanhFloat64
        | BuiltinScalarFunctionV1::DegreesFloat64
        | BuiltinScalarFunctionV1::RadiansFloat64 => {
            let is_f32 = matches!(
                args[0],
                RuntimeScalarValue::Float32(_)
                    | RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float32)
            );
            if matches!(args[0], RuntimeScalarValue::Null(_)) {
                return Ok(RuntimeScalarValue::Null(if is_f32 {
                    RuntimeScalarTypeV1::Float32
                } else {
                    RuntimeScalarTypeV1::Float64
                }));
            }
            let value = float_operand(&args[0], function)?;
            let result = match function {
                BuiltinScalarFunctionV1::SqrtFloat64 => {
                    if value < 0.0 {
                        return Err(ExpressionEvaluationError::Failed(
                            "cannot take square root of a negative number".into(),
                        ));
                    }
                    value.sqrt()
                }
                BuiltinScalarFunctionV1::CbrtFloat64 => value.cbrt(),
                BuiltinScalarFunctionV1::ExpFloat64 => value.exp(),
                BuiltinScalarFunctionV1::LnFloat64 => value.ln(),
                BuiltinScalarFunctionV1::Log2Float64 => value.log2(),
                BuiltinScalarFunctionV1::Log10Float64 => value.log10(),
                BuiltinScalarFunctionV1::TruncFloat64 => value.trunc(),
                BuiltinScalarFunctionV1::SinFloat64 => value.sin(),
                BuiltinScalarFunctionV1::CosFloat64 => value.cos(),
                BuiltinScalarFunctionV1::TanFloat64 => value.tan(),
                BuiltinScalarFunctionV1::AsinFloat64 => value.asin(),
                BuiltinScalarFunctionV1::AcosFloat64 => value.acos(),
                BuiltinScalarFunctionV1::AtanFloat64 => value.atan(),
                BuiltinScalarFunctionV1::SinhFloat64 => value.sinh(),
                BuiltinScalarFunctionV1::CoshFloat64 => value.cosh(),
                BuiltinScalarFunctionV1::TanhFloat64 => value.tanh(),
                BuiltinScalarFunctionV1::AsinhFloat64 => value.asinh(),
                BuiltinScalarFunctionV1::AcoshFloat64 => value.acosh(),
                BuiltinScalarFunctionV1::AtanhFloat64 => value.atanh(),
                BuiltinScalarFunctionV1::DegreesFloat64 => value.to_degrees(),
                BuiltinScalarFunctionV1::RadiansFloat64 => value.to_radians(),
                BuiltinScalarFunctionV1::SignumFloat64 => {
                    if value == 0.0 {
                        0.0
                    } else if value.is_nan() {
                        value
                    } else if value > 0.0 {
                        1.0
                    } else {
                        -1.0
                    }
                }
                _ => unreachable!(),
            };
            if is_f32 {
                Ok(RuntimeScalarValue::Float32(result as f32))
            } else {
                Ok(RuntimeScalarValue::Float64(result))
            }
        }
        BuiltinScalarFunctionV1::PowerFloat64 => {
            if matches!(args[0], RuntimeScalarValue::Null(_))
                || matches!(args[1], RuntimeScalarValue::Null(_))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64));
            }
            let base = float_operand(&args[0], function)?;
            let exponent = float_operand(&args[1], function)?;
            if base == 0.0 && exponent < 0.0 {
                return Err(ExpressionEvaluationError::ZeroToNegativePower);
            }
            Ok(RuntimeScalarValue::Float64(base.powf(exponent)))
        }
        BuiltinScalarFunctionV1::Atan2Float64 => {
            let is_f32 = args.iter().all(|arg| {
                matches!(
                    arg,
                    RuntimeScalarValue::Float32(_)
                        | RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float32)
                )
            });
            if matches!(args[0], RuntimeScalarValue::Null(_))
                || matches!(args[1], RuntimeScalarValue::Null(_))
            {
                return Ok(RuntimeScalarValue::Null(if is_f32 {
                    RuntimeScalarTypeV1::Float32
                } else {
                    RuntimeScalarTypeV1::Float64
                }));
            }
            let y = float_operand(&args[0], function)?;
            let x = float_operand(&args[1], function)?;
            let result = y.atan2(x);
            if is_f32 {
                Ok(RuntimeScalarValue::Float32(result as f32))
            } else {
                Ok(RuntimeScalarValue::Float64(result))
            }
        }
        BuiltinScalarFunctionV1::PiFloat64 => Ok(RuntimeScalarValue::Float64(std::f64::consts::PI)),
        BuiltinScalarFunctionV1::GcdInt64 | BuiltinScalarFunctionV1::LcmInt64 => {
            if matches!(args[0], RuntimeScalarValue::Null(_))
                || matches!(args[1], RuntimeScalarValue::Null(_))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64));
            }
            let (RuntimeScalarValue::Int64(a), RuntimeScalarValue::Int64(b)) = (&args[0], &args[1])
            else {
                return Err(ExpressionEvaluationError::Failed(format!(
                    "{function:?} requires Int64 arguments"
                )));
            };
            let (mut x, mut y) = (u128::from(a.unsigned_abs()), u128::from(b.unsigned_abs()));
            while y != 0 {
                let r = x % y;
                x = y;
                y = r;
            }
            let result = if function == BuiltinScalarFunctionV1::GcdInt64 {
                x
            } else if *a == 0 || *b == 0 {
                0
            } else {
                (u128::from(a.unsigned_abs()) / x)
                    .checked_mul(u128::from(b.unsigned_abs()))
                    .ok_or_else(|| ExpressionEvaluationError::Failed("LCM overflow".into()))?
            };
            let result = i64::try_from(result).map_err(|_| {
                ExpressionEvaluationError::Failed(format!("{function:?} overflows Int64"))
            })?;
            Ok(RuntimeScalarValue::Int64(result))
        }
        BuiltinScalarFunctionV1::Repeat => {
            const MAX_REPEATED_STRING_BYTES: usize = 1024 * 1024;
            if matches!(args[0], RuntimeScalarValue::Null(_))
                || matches!(args[1], RuntimeScalarValue::Null(_))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
            }
            let (RuntimeScalarValue::Utf8(s), RuntimeScalarValue::Int64(count)) =
                (&args[0], &args[1])
            else {
                return Err(ExpressionEvaluationError::Failed(
                    "REPEAT requires (utf8, int64)".into(),
                ));
            };
            if *count <= 0 || s.is_empty() {
                return Ok(RuntimeScalarValue::Utf8(String::new()));
            }
            let count = usize::try_from(*count)
                .map_err(|_| ExpressionEvaluationError::Failed("REPEAT count overflow".into()))?;
            let bytes = s
                .len()
                .checked_mul(count)
                .ok_or_else(|| ExpressionEvaluationError::Failed("REPEAT size overflow".into()))?;
            if bytes > MAX_REPEATED_STRING_BYTES {
                return Err(ExpressionEvaluationError::Failed(
                    "REPEAT output exceeds string budget".into(),
                ));
            }
            Ok(RuntimeScalarValue::Utf8(s.repeat(count)))
        }
        BuiltinScalarFunctionV1::LPad | BuiltinScalarFunctionV1::RPad => {
            if args
                .iter()
                .any(|a| matches!(a, RuntimeScalarValue::Null(_)))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
            }
            let (RuntimeScalarValue::Utf8(s), RuntimeScalarValue::Int64(length)) =
                (&args[0], &args[1])
            else {
                return Err(ExpressionEvaluationError::Failed(format!(
                    "{function:?} requires (utf8, int64 [, utf8])"
                )));
            };
            if *length <= 0 {
                return Ok(RuntimeScalarValue::Utf8(String::new()));
            }
            let fill = match args.get(2) {
                None => " ",
                Some(RuntimeScalarValue::Utf8(f)) => f.as_str(),
                Some(_) => {
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "{function:?} fill must be utf8"
                    )));
                }
            };
            let target = usize::try_from(*length)
                .map_err(|_| ExpressionEvaluationError::Failed("pad length overflow".into()))?;
            let bytes = match precharged {
                Some(bytes) => bytes,
                None => pad_bytes(function, s, target, fill)?,
            };
            if bytes <= s.len() {
                return Ok(RuntimeScalarValue::Utf8(s[..bytes].to_owned()));
            }
            let mut result = String::with_capacity(bytes);
            let left = function == BuiltinScalarFunctionV1::LPad;
            if !left {
                result.push_str(s);
            }
            let padding = bytes - s.len();
            for _ in 0..padding / fill.len() {
                result.push_str(fill);
            }
            result.push_str(&fill[..padding % fill.len()]);
            if left {
                result.push_str(s);
            }
            Ok(RuntimeScalarValue::Utf8(result))
        }
        BuiltinScalarFunctionV1::SplitPart => {
            if args
                .iter()
                .any(|a| matches!(a, RuntimeScalarValue::Null(_)))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
            }
            let (
                RuntimeScalarValue::Utf8(s),
                RuntimeScalarValue::Utf8(delim),
                RuntimeScalarValue::Int64(index),
            ) = (&args[0], &args[1], &args[2])
            else {
                return Err(ExpressionEvaluationError::Failed(
                    "SPLIT_PART requires (utf8, utf8, int64)".into(),
                ));
            };
            if *index == 0 {
                return Err(ExpressionEvaluationError::Failed(
                    "field position must not be zero".into(),
                ));
            }
            if delim.is_empty() {
                return Ok(RuntimeScalarValue::Utf8(if *index == 1 || *index == -1 {
                    s.clone()
                } else {
                    String::new()
                }));
            }
            let found = if *index > 0 {
                usize::try_from(*index - 1)
                    .ok()
                    .and_then(|i| s.split(delim.as_str()).nth(i))
            } else {
                usize::try_from((-*index) - 1).ok().and_then(|i| {
                    let parts: Vec<&str> = s.split(delim.as_str()).collect();
                    parts.len().checked_sub(i + 1).map(|idx| parts[idx])
                })
            };
            Ok(RuntimeScalarValue::Utf8(found.unwrap_or("").to_string()))
        }
        BuiltinScalarFunctionV1::Left | BuiltinScalarFunctionV1::Right => {
            if matches!(args[0], RuntimeScalarValue::Null(_))
                || matches!(args[1], RuntimeScalarValue::Null(_))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
            }
            let (RuntimeScalarValue::Utf8(s), RuntimeScalarValue::Int64(n)) = (&args[0], &args[1])
            else {
                return Err(ExpressionEvaluationError::Failed(format!(
                    "{function:?} requires (utf8, int64)"
                )));
            };
            let chars: Vec<char> = s.chars().collect();
            let len = chars.len();
            let take = if *n >= 0 {
                usize::try_from(*n).unwrap_or(len).min(len)
            } else {
                let drop = usize::try_from(n.unsigned_abs()).unwrap_or(len);
                len.saturating_sub(drop)
            };
            let result: String = if function == BuiltinScalarFunctionV1::Left {
                chars[..take].iter().collect()
            } else {
                chars[len - take..].iter().collect()
            };
            Ok(RuntimeScalarValue::Utf8(result))
        }
        BuiltinScalarFunctionV1::StartsWith
        | BuiltinScalarFunctionV1::EndsWith
        | BuiltinScalarFunctionV1::Contains => {
            if matches!(args[0], RuntimeScalarValue::Null(_))
                || matches!(args[1], RuntimeScalarValue::Null(_))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Boolean));
            }
            let (RuntimeScalarValue::Utf8(haystack), RuntimeScalarValue::Utf8(needle)) =
                (&args[0], &args[1])
            else {
                return Err(ExpressionEvaluationError::Failed(format!(
                    "{function:?} requires utf8 arguments"
                )));
            };
            let matched = match function {
                BuiltinScalarFunctionV1::StartsWith => haystack.starts_with(needle.as_str()),
                BuiltinScalarFunctionV1::EndsWith => haystack.ends_with(needle.as_str()),
                _ => haystack.contains(needle.as_str()),
            };
            Ok(RuntimeScalarValue::Boolean(matched))
        }
        BuiltinScalarFunctionV1::Ascii => match &args[0] {
            RuntimeScalarValue::Null(_) => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int32)),
            RuntimeScalarValue::Utf8(s) => Ok(RuntimeScalarValue::Int32(
                s.chars().next().map_or(0, |c| c as i32),
            )),
            other => Err(ExpressionEvaluationError::Failed(format!(
                "ASCII requires utf8, got {:?}",
                other.data_type()
            ))),
        },
        BuiltinScalarFunctionV1::Replace => {
            if args
                .iter()
                .any(|a| matches!(a, RuntimeScalarValue::Null(_)))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
            }
            let (
                RuntimeScalarValue::Utf8(s),
                RuntimeScalarValue::Utf8(from),
                RuntimeScalarValue::Utf8(to),
            ) = (&args[0], &args[1], &args[2])
            else {
                return Err(ExpressionEvaluationError::Failed(
                    "REPLACE requires (utf8, utf8, utf8)".into(),
                ));
            };
            if from.is_empty() {
                Ok(RuntimeScalarValue::Utf8(s.clone()))
            } else {
                Ok(RuntimeScalarValue::Utf8(
                    s.replace(from.as_str(), to.as_str()),
                ))
            }
        }
        BuiltinScalarFunctionV1::Translate => {
            if args
                .iter()
                .any(|a| matches!(a, RuntimeScalarValue::Null(_)))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
            }
            let (
                RuntimeScalarValue::Utf8(s),
                RuntimeScalarValue::Utf8(from),
                RuntimeScalarValue::Utf8(to),
            ) = (&args[0], &args[1], &args[2])
            else {
                return Err(ExpressionEvaluationError::Failed(
                    "TRANSLATE requires (utf8, utf8, utf8)".into(),
                ));
            };
            let from_chars: Vec<char> = from.chars().collect();
            let to_chars: Vec<char> = to.chars().collect();
            let mut out = String::with_capacity(s.len());
            for ch in s.chars() {
                if let Some(pos) = from_chars.iter().position(|c| *c == ch) {
                    if let Some(replacement) = to_chars.get(pos) {
                        out.push(*replacement);
                    }
                } else {
                    out.push(ch);
                }
            }
            Ok(RuntimeScalarValue::Utf8(out))
        }
        BuiltinScalarFunctionV1::InitCap => match &args[0] {
            RuntimeScalarValue::Null(_) => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8)),
            RuntimeScalarValue::Utf8(s) => {
                let mut out = String::with_capacity(s.len());
                let mut new_word = true;
                for ch in s.chars() {
                    if ch.is_alphanumeric() {
                        if new_word {
                            out.extend(ch.to_uppercase());
                            new_word = false;
                        } else {
                            out.extend(ch.to_lowercase());
                        }
                    } else {
                        out.push(ch);
                        new_word = true;
                    }
                }
                Ok(RuntimeScalarValue::Utf8(out))
            }
            other => Err(ExpressionEvaluationError::Failed(format!(
                "INITCAP requires utf8, got {:?}",
                other.data_type()
            ))),
        },
        BuiltinScalarFunctionV1::ToHex => match &args[0] {
            RuntimeScalarValue::Null(_) => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8)),
            RuntimeScalarValue::Int64(value) => {
                Ok(RuntimeScalarValue::Utf8(format!("{:x}", *value as u64)))
            }
            other => Err(ExpressionEvaluationError::Failed(format!(
                "TO_HEX requires Int64, got {:?}",
                other.data_type()
            ))),
        },
        BuiltinScalarFunctionV1::FactorialInt64 => match &args[0] {
            RuntimeScalarValue::Null(_) => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64)),
            RuntimeScalarValue::Int64(n) => {
                if *n < 0 {
                    return Err(ExpressionEvaluationError::Failed(
                        "FACTORIAL is undefined for negative numbers".into(),
                    ));
                }
                if *n > 20 {
                    return Err(ExpressionEvaluationError::Failed(
                        "FACTORIAL overflows Int64".into(),
                    ));
                }
                let mut acc: i64 = 1;
                for i in 2..=*n {
                    acc *= i;
                }
                Ok(RuntimeScalarValue::Int64(acc))
            }
            other => Err(ExpressionEvaluationError::Failed(format!(
                "FACTORIAL requires Int64, got {:?}",
                other.data_type()
            ))),
        },
        BuiltinScalarFunctionV1::Reverse => match &args[0] {
            RuntimeScalarValue::Utf8(value) => {
                Ok(RuntimeScalarValue::Utf8(value.chars().rev().collect()))
            }
            RuntimeScalarValue::Null(_) => Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8)),
            other => Err(ExpressionEvaluationError::Failed(format!(
                "REVERSE requires utf8, got {:?}",
                other.data_type()
            ))),
        },
        BuiltinScalarFunctionV1::Chr => {
            let code = match &args[0] {
                RuntimeScalarValue::Null(_) => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8));
                }
                RuntimeScalarValue::Int8(v) => i64::from(*v),
                RuntimeScalarValue::Int16(v) => i64::from(*v),
                RuntimeScalarValue::Int32(v) => i64::from(*v),
                RuntimeScalarValue::Int64(v) => *v,
                RuntimeScalarValue::UInt8(v) => i64::from(*v),
                RuntimeScalarValue::UInt16(v) => i64::from(*v),
                RuntimeScalarValue::UInt32(v) => i64::from(*v),
                RuntimeScalarValue::UInt64(v) => i64::try_from(*v).map_err(|_| {
                    ExpressionEvaluationError::Failed("CHR code point out of range".into())
                })?,
                other => {
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "CHR requires integer input, got {:?}",
                        other.data_type()
                    )));
                }
            };
            let scalar = u32::try_from(code)
                .ok()
                .and_then(char::from_u32)
                .ok_or_else(|| {
                    ExpressionEvaluationError::Failed("CHR code point is not valid Unicode".into())
                })?;
            Ok(RuntimeScalarValue::Utf8(scalar.to_string()))
        }
        BuiltinScalarFunctionV1::StrPos | BuiltinScalarFunctionV1::Levenshtein => {
            if matches!(args[0], RuntimeScalarValue::Null(_))
                || matches!(args[1], RuntimeScalarValue::Null(_))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int32));
            }
            let (RuntimeScalarValue::Utf8(haystack), RuntimeScalarValue::Utf8(needle)) =
                (&args[0], &args[1])
            else {
                return Err(ExpressionEvaluationError::Failed(format!(
                    "{function:?} requires utf8 arguments"
                )));
            };
            if function == BuiltinScalarFunctionV1::Levenshtein {
                return edit_distance(haystack, needle).map(RuntimeScalarValue::Int32);
            }
            if needle.is_empty() {
                return Ok(RuntimeScalarValue::Int32(1));
            }
            let pos = haystack
                .find(needle.as_str())
                .map(|byte_idx| haystack[..byte_idx].chars().count() + 1)
                .unwrap_or(0);
            let pos = i32::try_from(pos)
                .map_err(|_| ExpressionEvaluationError::Failed("STRPOS exceeds Int32".into()))?;
            Ok(RuntimeScalarValue::Int32(pos))
        }
        BuiltinScalarFunctionV1::ExtractYear
        | BuiltinScalarFunctionV1::ExtractMonth
        | BuiltinScalarFunctionV1::ExtractDay
        | BuiltinScalarFunctionV1::ExtractHour
        | BuiltinScalarFunctionV1::ExtractMinute
        | BuiltinScalarFunctionV1::ExtractSecond
        | BuiltinScalarFunctionV1::ExtractQuarter
        | BuiltinScalarFunctionV1::ExtractDayOfYear
        | BuiltinScalarFunctionV1::ExtractDayOfWeek
        | BuiltinScalarFunctionV1::ExtractMillisecond
        | BuiltinScalarFunctionV1::ExtractMicrosecond
        | BuiltinScalarFunctionV1::ExtractNanosecond
        | BuiltinScalarFunctionV1::ExtractIsoDayOfWeek
        | BuiltinScalarFunctionV1::ExtractWeek
        | BuiltinScalarFunctionV1::ExtractIsoYear => {
            // The function form carries a leading field literal; the
            // timestamp is the trailing argument.
            extract_part(function, args.last().expect("arity checked"))
        }
        BuiltinScalarFunctionV1::DateTruncDay
        | BuiltinScalarFunctionV1::DateTruncHour
        | BuiltinScalarFunctionV1::DateTruncMinute
        | BuiltinScalarFunctionV1::DateTruncSecond
        | BuiltinScalarFunctionV1::DateTruncMillisecond
        | BuiltinScalarFunctionV1::DateTruncMicrosecond
        | BuiltinScalarFunctionV1::DateTruncWeek
        | BuiltinScalarFunctionV1::DateTruncMonth
        | BuiltinScalarFunctionV1::DateTruncQuarter
        | BuiltinScalarFunctionV1::DateTruncYear => {
            date_trunc(function, args.last().expect("arity checked"))
        }
        BuiltinScalarFunctionV1::DateBinNanoseconds => {
            if matches!(args[0], RuntimeScalarValue::Null(_))
                || matches!(args[1], RuntimeScalarValue::Null(_))
                || args
                    .get(2)
                    .is_some_and(|arg| matches!(arg, RuntimeScalarValue::Null(_)))
            {
                return Ok(RuntimeScalarValue::Null(
                    RuntimeScalarTypeV1::TimestampNanosecond,
                ));
            }
            let (RuntimeScalarValue::Int64(stride), RuntimeScalarValue::TimestampNanosecond(ts)) =
                (&args[0], &args[1])
            else {
                return Err(ExpressionEvaluationError::Failed(
                    "DATE_BIN requires (int64 stride, timestamp [, timestamp origin])".into(),
                ));
            };
            if *stride <= 0 {
                return Err(ExpressionEvaluationError::Failed(
                    "DATE_BIN stride must be positive".into(),
                ));
            }
            let origin = match args.get(2) {
                None => 0_i64,
                Some(RuntimeScalarValue::TimestampNanosecond(origin)) => *origin,
                Some(_) => {
                    return Err(ExpressionEvaluationError::Failed(
                        "DATE_BIN origin must be a timestamp".into(),
                    ));
                }
            };
            let diff = i128::from(*ts) - i128::from(origin);
            let stride = i128::from(*stride);
            let binned = i128::from(origin) + diff.div_euclid(stride) * stride;
            let binned = i64::try_from(binned)
                .map_err(|_| ExpressionEvaluationError::Failed("DATE_BIN overflow".into()))?;
            Ok(RuntimeScalarValue::TimestampNanosecond(binned))
        }
        BuiltinScalarFunctionV1::TimestampAddNanoseconds
        | BuiltinScalarFunctionV1::TimestampSubtractNanoseconds => {
            timestamp_add_interval(function, &args[0], &args[1])
        }
        BuiltinScalarFunctionV1::DateAddDays => date_add_days(&args[0], &args[1]),
        BuiltinScalarFunctionV1::MakeDate => {
            if args
                .iter()
                .any(|arg| matches!(arg, RuntimeScalarValue::Null(_)))
            {
                return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Date32));
            }
            let int_arg = |arg: &RuntimeScalarValue| -> Result<i64, ExpressionEvaluationError> {
                match arg {
                    RuntimeScalarValue::Int8(v) => Ok(i64::from(*v)),
                    RuntimeScalarValue::Int16(v) => Ok(i64::from(*v)),
                    RuntimeScalarValue::Int32(v) => Ok(i64::from(*v)),
                    RuntimeScalarValue::Int64(v) => Ok(*v),
                    RuntimeScalarValue::UInt8(v) => Ok(i64::from(*v)),
                    RuntimeScalarValue::UInt16(v) => Ok(i64::from(*v)),
                    RuntimeScalarValue::UInt32(v) => Ok(i64::from(*v)),
                    RuntimeScalarValue::UInt64(v) => i64::try_from(*v).map_err(|_| {
                        ExpressionEvaluationError::Failed("MAKE_DATE integer out of range".into())
                    }),
                    other => Err(ExpressionEvaluationError::Failed(format!(
                        "MAKE_DATE requires integer arguments, got {:?}",
                        other.data_type()
                    ))),
                }
            };
            let year = int_arg(&args[0])?;
            let month = int_arg(&args[1])?;
            let day = int_arg(&args[2])?;
            let days = date_from_ymd(year, month, day, "MAKE_DATE")?;
            Ok(RuntimeScalarValue::Date32(days))
        }
        BuiltinScalarFunctionV1::ToDate => {
            let days = match &args[0] {
                RuntimeScalarValue::Null(_) => {
                    return Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Date32));
                }
                RuntimeScalarValue::Int8(v) => i32::from(*v),
                RuntimeScalarValue::Int16(v) => i32::from(*v),
                RuntimeScalarValue::Int32(v) => *v,
                RuntimeScalarValue::Int64(v) => i32::try_from(*v).map_err(|_| {
                    ExpressionEvaluationError::Failed("TO_DATE integer out of range".into())
                })?,
                RuntimeScalarValue::UInt8(v) => i32::from(*v),
                RuntimeScalarValue::UInt16(v) => i32::from(*v),
                RuntimeScalarValue::UInt32(v) => i32::try_from(*v).map_err(|_| {
                    ExpressionEvaluationError::Failed("TO_DATE integer out of range".into())
                })?,
                RuntimeScalarValue::UInt64(v) => i32::try_from(*v).map_err(|_| {
                    ExpressionEvaluationError::Failed("TO_DATE integer out of range".into())
                })?,
                RuntimeScalarValue::Float32(v) => {
                    if !v.is_finite() {
                        return Err(ExpressionEvaluationError::Failed(
                            "TO_DATE float must be finite".into(),
                        ));
                    }
                    let truncated = v.trunc();
                    if truncated < (i32::MIN as f32) || truncated >= 2_147_483_648.0_f32 {
                        return Err(ExpressionEvaluationError::Failed(
                            "TO_DATE float out of range".into(),
                        ));
                    }
                    truncated as i32
                }
                RuntimeScalarValue::Float64(v) => {
                    if !v.is_finite() {
                        return Err(ExpressionEvaluationError::Failed(
                            "TO_DATE float must be finite".into(),
                        ));
                    }
                    let truncated = v.trunc();
                    if truncated < (i32::MIN as f64) || truncated > (i32::MAX as f64) {
                        return Err(ExpressionEvaluationError::Failed(
                            "TO_DATE float out of range".into(),
                        ));
                    }
                    truncated as i32
                }
                RuntimeScalarValue::Utf8(text) => parse_to_date_utf8(text)?,
                other => {
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "TO_DATE does not support {:?}",
                        other.data_type()
                    )));
                }
            };
            Ok(RuntimeScalarValue::Date32(days))
        }
        BuiltinScalarFunctionV1::RoundInteger => {
            use RuntimeScalarValue as V;
            let digits = match args.get(1) {
                None => 0,
                Some(V::Int64(n)) => *n,
                Some(V::Null(_)) => return Ok(V::Null(args[0].data_type())),
                _ => {
                    return Err(ExpressionEvaluationError::Failed(
                        "ROUND digits requires int64".into(),
                    ))
                }
            };
            // Every supported magnitude fits in 20 decimal digits. Work in
            // i128 so neither signed minima nor UInt64 lose precision.
            let round = |n: i128| {
                if digits >= 0 {
                    return n;
                }
                if digits < -20 {
                    return 0;
                }
                let unit = 10_i128.pow((-digits) as u32);
                ((n + n.signum() * (unit / 2)) / unit) * unit
            };
            let overflow = |_| ExpressionEvaluationError::IntegerRoundOverflow {
                data_type: format!("{:?}", args[0].data_type()),
            };
            Ok(match &args[0] {
                V::Int8(n) => V::Int8(round((*n).into()).try_into().map_err(overflow)?),
                V::Int16(n) => V::Int16(round((*n).into()).try_into().map_err(overflow)?),
                V::Int32(n) => V::Int32(round((*n).into()).try_into().map_err(overflow)?),
                V::Int64(n) => V::Int64(round((*n).into()).try_into().map_err(overflow)?),
                V::UInt8(n) => V::UInt8(round((*n).into()).try_into().map_err(overflow)?),
                V::UInt16(n) => V::UInt16(round((*n).into()).try_into().map_err(overflow)?),
                V::UInt32(n) => V::UInt32(round((*n).into()).try_into().map_err(overflow)?),
                V::UInt64(n) => V::UInt64(round((*n).into()).try_into().map_err(overflow)?),
                V::Null(t) => V::Null(*t),
                _ => {
                    return Err(ExpressionEvaluationError::Failed(
                        "ROUND requires an integer".into(),
                    ))
                }
            })
        }
        BuiltinScalarFunctionV1::NegateInteger => {
            use RuntimeScalarValue as V;
            match &args[0] {
                V::Int32(n) => Ok(V::Int32(n.wrapping_neg())),
                V::Int64(n) => Ok(V::Int64(n.wrapping_neg())),
                v @ V::Null(RuntimeScalarTypeV1::Int32 | RuntimeScalarTypeV1::Int64) => {
                    Ok(v.clone())
                }
                _ => Err(ExpressionEvaluationError::Failed(
                    "integer negation requires Int32 or Int64".into(),
                )),
            }
        }
        BuiltinScalarFunctionV1::AbsInteger => {
            use RuntimeScalarValue as V;
            let overflow = || ExpressionEvaluationError::IntegerAbsOverflow {
                data_type: format!("{:?}", args[0].data_type()),
            };
            match &args[0] {
                V::Int8(n) => n.checked_abs().map(V::Int8).ok_or_else(overflow),
                V::Int16(n) => n.checked_abs().map(V::Int16).ok_or_else(overflow),
                V::Int32(n) => n.checked_abs().map(V::Int32).ok_or_else(overflow),
                V::Int64(n) => n.checked_abs().map(V::Int64).ok_or_else(overflow),
                value @ (V::UInt8(_) | V::UInt16(_) | V::UInt32(_) | V::UInt64(_) | V::Null(_)) => {
                    Ok(value.clone())
                }
                _ => Err(ExpressionEvaluationError::Failed(
                    "ABS requires an integer".into(),
                )),
            }
        }
        BuiltinScalarFunctionV1::AbsFloat64 => unary_float(function, &args[0]),
        BuiltinScalarFunctionV1::CeilFloat64 | BuiltinScalarFunctionV1::FloorFloat64 => {
            unary_float(function, &args[0])
        }
        BuiltinScalarFunctionV1::RoundFloat64 => {
            let is_f32 = matches!(
                args[0],
                RuntimeScalarValue::Float32(_)
                    | RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float32)
            );
            let value = match &args[0] {
                RuntimeScalarValue::Float32(value) => f64::from(*value),
                RuntimeScalarValue::Float64(value) => *value,
                RuntimeScalarValue::Null(_) => {
                    return Ok(RuntimeScalarValue::Null(if is_f32 {
                        RuntimeScalarTypeV1::Float32
                    } else {
                        RuntimeScalarTypeV1::Float64
                    }));
                }
                other => {
                    return Err(ExpressionEvaluationError::Failed(format!(
                        "ROUND requires float32 or float64, got {:?}",
                        other.data_type()
                    )));
                }
            };
            let digits = match args.get(1) {
                None => 0,
                Some(RuntimeScalarValue::Int64(value)) => *value,
                Some(RuntimeScalarValue::Null(_)) => {
                    return Ok(RuntimeScalarValue::Null(if is_f32 {
                        RuntimeScalarTypeV1::Float32
                    } else {
                        RuntimeScalarTypeV1::Float64
                    }));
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
            // Rounding an IEEE special value preserves its width and bits.
            // A NULL scale still takes precedence.
            if !value.is_finite() {
                return Ok(args[0].clone());
            }
            let factor = 10_f64.powi(digits as i32);
            let result = round_half_away(value * factor) / factor;
            if !result.is_finite() {
                return Err(ExpressionEvaluationError::NonFiniteFloat);
            }
            Ok(if is_f32 {
                RuntimeScalarValue::Float32(result as f32)
            } else {
                RuntimeScalarValue::Float64(result)
            })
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
            // DF56 uses IEEE division, including signed zero, overflow and NaN.
            if function == BuiltinScalarFunctionV1::DivideFloat64 {
                return Ok(RuntimeScalarValue::Float64(left / right));
            }
            if left.is_nan() || right.is_nan() {
                return Err(ExpressionEvaluationError::NonFiniteFloat);
            }
            let result = match function {
                BuiltinScalarFunctionV1::AddFloat64 => left + right,
                BuiltinScalarFunctionV1::SubtractFloat64 => left - right,
                BuiltinScalarFunctionV1::MultiplyFloat64 => left * right,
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
            if result.is_nan() {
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
                        best = Some(match best {
                            None => value,
                            // SQL orders NaN above infinity; NULL is skipped separately.
                            Some(current) if current.is_nan() || value.is_nan() => {
                                if function == BuiltinScalarFunctionV1::GreatestFloat64 {
                                    if current.is_nan() {
                                        current
                                    } else {
                                        value
                                    }
                                } else if current.is_nan() {
                                    value
                                } else {
                                    current
                                }
                            }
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
        RuntimeScalarValue::Float32(value) => Ok(f64::from(*value)),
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
    let (days, subsec_ns, year, month, day, hour, minute, second) = match arg {
        RuntimeScalarValue::TimestampNanosecond(ns) => {
            let days = ns.div_euclid(86_400_000_000_000);
            let subsec_ns = ns.rem_euclid(1_000_000_000);
            let (year, month, day, hour, minute, second) = utc_gregorian(*ns)?;
            (days, subsec_ns, year, month, day, hour, minute, second)
        }
        RuntimeScalarValue::Date32(days) => {
            let days = i64::from(*days);
            let (year, month, day) = civil_from_days(days)?;
            (days, 0, year, month, day, 0, 0, 0)
        }
        RuntimeScalarValue::Null(_) => {
            let result_type = if function == BuiltinScalarFunctionV1::ExtractNanosecond {
                RuntimeScalarTypeV1::Int64
            } else {
                RuntimeScalarTypeV1::Int32
            };
            return Ok(RuntimeScalarValue::Null(result_type));
        }
        other => {
            return Err(ExpressionEvaluationError::Failed(format!(
                "{function:?} requires timestamp_nanosecond or date32, got {:?}",
                other.data_type()
            )));
        }
    };
    let value = match function {
        BuiltinScalarFunctionV1::ExtractYear => year,
        BuiltinScalarFunctionV1::ExtractMonth => month,
        BuiltinScalarFunctionV1::ExtractDay => day,
        BuiltinScalarFunctionV1::ExtractHour => hour,
        BuiltinScalarFunctionV1::ExtractMinute => minute,
        BuiltinScalarFunctionV1::ExtractSecond => second,
        BuiltinScalarFunctionV1::ExtractQuarter => (month - 1) / 3 + 1,
        BuiltinScalarFunctionV1::ExtractDayOfWeek => (days + 4).rem_euclid(7),
        BuiltinScalarFunctionV1::ExtractIsoDayOfWeek => (days + 3).rem_euclid(7) + 1,
        BuiltinScalarFunctionV1::ExtractWeek => {
            let thursday = days + (3 - (days + 3).rem_euclid(7));
            let (iso_year, _, _) = civil_from_days(thursday)?;
            (thursday - days_from_civil(iso_year, 1, 1)) / 7 + 1
        }
        BuiltinScalarFunctionV1::ExtractIsoYear => {
            let thursday = days + (3 - (days + 3).rem_euclid(7));
            let (iso_year, _, _) = civil_from_days(thursday)?;
            iso_year
        }
        BuiltinScalarFunctionV1::ExtractDayOfYear => {
            const DAYS_BEFORE_MONTH: [i64; 12] =
                [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
            let is_leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
            DAYS_BEFORE_MONTH[(month - 1) as usize] + day + i64::from(is_leap && month > 2)
        }
        BuiltinScalarFunctionV1::ExtractMillisecond => second * 1_000 + subsec_ns / 1_000_000,
        BuiltinScalarFunctionV1::ExtractMicrosecond => second * 1_000_000 + subsec_ns / 1_000,
        BuiltinScalarFunctionV1::ExtractNanosecond => second * 1_000_000_000 + subsec_ns,
        _ => unreachable!(),
    };
    if function == BuiltinScalarFunctionV1::ExtractNanosecond {
        Ok(RuntimeScalarValue::Int64(value))
    } else {
        i32::try_from(value)
            .map(RuntimeScalarValue::Int32)
            .map_err(|_| {
                ExpressionEvaluationError::Failed(format!(
                    "{function:?} result {value} overflows Int32"
                ))
            })
    }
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

fn timestamp_unit(function: BuiltinScalarFunctionV1) -> Option<TimeUnit> {
    use BuiltinScalarFunctionV1 as F;
    Some(match function {
        F::ToTimestampSeconds => TimeUnit::Second,
        F::ToTimestampMillis => TimeUnit::Millisecond,
        F::ToTimestampMicros => TimeUnit::Microsecond,
        F::ToTimestampNanos => TimeUnit::Nanosecond,
        _ => return None,
    })
}

fn ticks_per_second(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

fn truncate_timestamp_ticks(value: f64) -> Result<i64, ExpressionEvaluationError> {
    // i64::MAX rounds up to 2^63 as f64. Exclude that endpoint, NaN and
    // infinities before Rust's saturating float-to-integer cast.
    let min = i64::MIN as f64;
    if !(min..-min).contains(&value) {
        return Err(ExpressionEvaluationError::Failed(format!(
            "Cast error: Can't cast value {value} to type Int64"
        )));
    }
    Ok(value as i64)
}

fn timestamp_input(arg: &RuntimeScalarValue) -> Result<Option<i64>, ExpressionEvaluationError> {
    let ticks = match arg {
        RuntimeScalarValue::Int8(v) => i64::from(*v),
        RuntimeScalarValue::Int16(v) => i64::from(*v),
        RuntimeScalarValue::Int32(v) => i64::from(*v),
        RuntimeScalarValue::Int64(v) => *v,
        RuntimeScalarValue::UInt8(v) => i64::from(*v),
        RuntimeScalarValue::UInt16(v) => i64::from(*v),
        RuntimeScalarValue::UInt32(v) => i64::from(*v),
        RuntimeScalarValue::UInt64(v) => i64::try_from(*v).map_err(|_| {
            ExpressionEvaluationError::Failed(format!(
                "Cast error: Can't cast value {v} to type Int64"
            ))
        })?,
        RuntimeScalarValue::Float32(v) => truncate_timestamp_ticks(f64::from(*v))?,
        RuntimeScalarValue::Float64(v) => truncate_timestamp_ticks(*v)?,
        RuntimeScalarValue::Null(_) => return Ok(None),
        other => {
            return Err(ExpressionEvaluationError::Failed(format!(
                "timestamp conversion requires numeric input, got {:?}",
                other.data_type()
            )));
        }
    };
    Ok(Some(ticks))
}

fn timestamp_as_nanos(
    ticks: Option<i64>,
    unit: TimeUnit,
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    let Some(ticks) = ticks else {
        return Ok(RuntimeScalarValue::Null(
            RuntimeScalarTypeV1::TimestampNanosecond,
        ));
    };
    ticks
        .checked_mul(1_000_000_000 / ticks_per_second(unit))
        .map(RuntimeScalarValue::TimestampNanosecond)
        .ok_or_else(|| {
            ExpressionEvaluationError::Failed(
                "timestamp conversion overflow: converted value exceeds the representable i64 range"
                    .into(),
            )
        })
}

fn is_date_trunc(function: BuiltinScalarFunctionV1) -> bool {
    use BuiltinScalarFunctionV1 as F;
    matches!(
        function,
        F::DateTruncMicrosecond
            | F::DateTruncMillisecond
            | F::DateTruncSecond
            | F::DateTruncMinute
            | F::DateTruncHour
            | F::DateTruncDay
            | F::DateTruncWeek
            | F::DateTruncMonth
            | F::DateTruncQuarter
            | F::DateTruncYear
    )
}

/// A timestamp constructor or DATE_TRUNC chain returning its original unit.
/// Fine truncation stays in native ticks; calendar boundaries require a
/// representable nanosecond instant even when returning a coarser unit.
pub struct TimestampProjection<'a> {
    input: &'a TypedExprNodeV1,
    unit: TimeUnit,
    truncations: Vec<BuiltinScalarFunctionV1>,
    literal_bytes: usize,
}

impl<'a> TimestampProjection<'a> {
    pub fn compile(
        program: &'a TypedExprProgramV1,
    ) -> Result<Option<Self>, ExpressionEvaluationError> {
        program
            .validate()
            .map_err(|error| ExpressionEvaluationError::Failed(error.to_string()))?;
        Ok(Self::from_node(&program.root))
    }

    fn from_node(mut node: &'a TypedExprNodeV1) -> Option<Self> {
        let mut truncations = Vec::new();
        let mut literal_bytes = 0usize;
        while let TypedExprKindV1::Call { function, args } = &node.kind {
            if let Some(unit) = timestamp_unit(*function) {
                let [input] = args.as_slice() else {
                    return None;
                };
                return Some(Self {
                    input,
                    unit,
                    truncations,
                    literal_bytes,
                });
            }
            if !is_date_trunc(*function) {
                break;
            }
            node = match args.as_slice() {
                [input] => input,
                [field, input] => {
                    let TypedExprKindV1::Literal {
                        value: ScalarLiteralV1::Utf8 { value },
                    } = &field.kind
                    else {
                        return None;
                    };
                    literal_bytes = literal_bytes.checked_add(value.len())?;
                    input
                }
                _ => return None,
            };
            truncations.push(*function);
        }
        // Consume ordinary timestamp/date chains in one pass too, rather than
        // rescanning every suffix of a deeply nested DATE_TRUNC.
        if truncations.is_empty()
            || !matches!(
                node.result_type,
                RuntimeScalarTypeV1::Date32 | RuntimeScalarTypeV1::TimestampNanosecond
            )
        {
            return None;
        }
        Some(Self {
            input: node,
            unit: TimeUnit::Nanosecond,
            truncations,
            literal_bytes,
        })
    }

    pub fn unit(&self) -> TimeUnit {
        self.unit
    }

    pub fn evaluate(
        &self,
        get_column: &dyn Fn(&str) -> Option<RuntimeScalarValue>,
    ) -> Result<Option<i64>, ExpressionEvaluationError> {
        self.apply(&evaluate_node(self.input, get_column)?)
    }

    pub fn evaluate_with_string_budget(
        &self,
        get_column: &dyn Fn(&str) -> Option<RuntimeScalarValue>,
        column_size: &dyn Fn(&str) -> Option<usize>,
        remaining: &mut usize,
    ) -> Result<Option<i64>, ExpressionEvaluationError> {
        let mut budget = Some(*remaining);
        charge_string(&mut budget, self.literal_bytes)?;
        let input = evaluate_node_inner(self.input, get_column, Some(column_size), &mut budget);
        *remaining = budget.expect("budget present");
        self.apply(&input?)
    }

    fn apply(&self, input: &RuntimeScalarValue) -> Result<Option<i64>, ExpressionEvaluationError> {
        let ticks = match self.input.result_type {
            RuntimeScalarTypeV1::Date32 | RuntimeScalarTypeV1::TimestampNanosecond => {
                date_trunc_input(input)?
            }
            _ => timestamp_input(input)?,
        };
        let Some(mut ticks) = ticks else {
            return Ok(None);
        };
        for &function in self.truncations.iter().rev() {
            ticks = truncate_ticks(function, ticks, self.unit)?;
        }
        Ok(Some(ticks))
    }
}

fn date_trunc_input(arg: &RuntimeScalarValue) -> Result<Option<i64>, ExpressionEvaluationError> {
    match arg {
        RuntimeScalarValue::TimestampNanosecond(ns) => Ok(Some(*ns)),
        RuntimeScalarValue::Date32(days) => i64::from(*days)
            .checked_mul(86_400_000_000_000)
            .map(Some)
            .ok_or_else(|| ExpressionEvaluationError::Failed("DATE_TRUNC date32 overflow".into())),
        RuntimeScalarValue::Null(_) => Ok(None),
        other => Err(ExpressionEvaluationError::Failed(format!(
            "DATE_TRUNC requires timestamp_nanosecond or date32, got {:?}",
            other.data_type()
        ))),
    }
}

fn date_trunc(
    function: BuiltinScalarFunctionV1,
    arg: &RuntimeScalarValue,
) -> Result<RuntimeScalarValue, ExpressionEvaluationError> {
    let ns = date_trunc_input(arg)?
        .map(|ns| truncate_ticks(function, ns, TimeUnit::Nanosecond))
        .transpose()?;
    timestamp_as_nanos(ns, TimeUnit::Nanosecond)
}

fn truncate_ticks(
    function: BuiltinScalarFunctionV1,
    ticks: i64,
    unit: TimeUnit,
) -> Result<i64, ExpressionEvaluationError> {
    use BuiltinScalarFunctionV1 as F;
    let second = ticks_per_second(unit);
    let day = 86_400 * second;
    let overflow = || ExpressionEvaluationError::Failed("DATE_TRUNC timestamp overflow".into());
    let width = match function {
        F::DateTruncMicrosecond => (second / 1_000_000).max(1),
        F::DateTruncMillisecond => (second / 1_000).max(1),
        F::DateTruncSecond => second,
        F::DateTruncMinute => 60 * second,
        F::DateTruncHour => 3_600 * second,
        F::DateTruncDay => day,
        F::DateTruncWeek | F::DateTruncMonth | F::DateTruncQuarter | F::DateTruncYear => {
            // DF56 does calendar arithmetic in nanoseconds. Both the input
            // instant and the start of the period must fit before rescaling.
            const NANOS_PER_DAY: i64 = 86_400_000_000_000;
            let scale = 1_000_000_000 / second;
            let nanos = ticks.checked_mul(scale).ok_or_else(overflow)?;
            let days = nanos.div_euclid(NANOS_PER_DAY);
            let (year, month, _) = civil_from_days(days)?;
            let start = match function {
                F::DateTruncWeek => days - (days + 3).rem_euclid(7),
                F::DateTruncMonth => days_from_civil(year, month, 1),
                F::DateTruncQuarter => days_from_civil(year, (month - 1) / 3 * 3 + 1, 1),
                F::DateTruncYear => days_from_civil(year, 1, 1),
                _ => unreachable!(),
            };
            return start
                .checked_mul(NANOS_PER_DAY)
                .map(|ns| ns / scale)
                .ok_or_else(overflow);
        }
        _ => unreachable!(),
    };
    ticks
        .checked_sub(ticks.rem_euclid(width))
        .ok_or_else(overflow)
}

/// Howard Hinnant's days_from_civil (inverse of `civil_from_days`).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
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

fn date_from_ymd(
    year: i64,
    month: i64,
    day: i64,
    fn_name: &str,
) -> Result<i32, ExpressionEvaluationError> {
    if !(1..=12).contains(&month) {
        return Err(ExpressionEvaluationError::Failed(format!(
            "{fn_name} month {month} is out of range (1..=12)"
        )));
    }
    let is_leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap => 29,
        2 => 28,
        _ => unreachable!(),
    };
    if !(1..=max_day).contains(&day) {
        return Err(ExpressionEvaluationError::Failed(format!(
            "{fn_name} day {day} is out of range for {year:04}-{month:02} (1..={max_day})"
        )));
    }
    let days = days_from_civil(year, month, day);
    i32::try_from(days).map_err(|_| {
        ExpressionEvaluationError::Failed(format!("{fn_name} result overflows date32"))
    })
}

fn parse_to_date_utf8(text: &str) -> Result<i32, ExpressionEvaluationError> {
    let bytes = text.as_bytes();
    let (year, month, day) = if bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[0..4].iter().all(u8::is_ascii_digit)
        && bytes[5..7].iter().all(u8::is_ascii_digit)
        && bytes[8..10].iter().all(u8::is_ascii_digit)
    {
        (
            text[0..4].parse::<i64>().unwrap(),
            text[5..7].parse::<i64>().unwrap(),
            text[8..10].parse::<i64>().unwrap(),
        )
    } else if bytes.len() == 8 && bytes.iter().all(u8::is_ascii_digit) {
        (
            text[0..4].parse::<i64>().unwrap(),
            text[4..6].parse::<i64>().unwrap(),
            text[6..8].parse::<i64>().unwrap(),
        )
    } else {
        return Err(ExpressionEvaluationError::Failed(format!(
            "TO_DATE cannot parse date string `{text}`"
        )));
    };
    date_from_ymd(year, month, day, "TO_DATE")
}

fn parse_to_timestamp_utf8(text: &str) -> Result<i64, ExpressionEvaluationError> {
    let invalid = || {
        ExpressionEvaluationError::Failed(format!(
            "TO_TIMESTAMP cannot parse timestamp string `{text}`"
        ))
    };
    let s = text.trim();
    if s.len() < 10 {
        return Err(invalid());
    }
    let bytes = s.as_bytes();
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || !bytes[0..4].iter().all(u8::is_ascii_digit)
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || !bytes[8..10].iter().all(u8::is_ascii_digit)
    {
        return Err(invalid());
    }
    let year = s[0..4].parse::<i64>().map_err(|_| invalid())?;
    let month = s[5..7].parse::<i64>().map_err(|_| invalid())?;
    let day = s[8..10].parse::<i64>().map_err(|_| invalid())?;
    let days = i64::from(date_from_ymd(year, month, day, "TO_TIMESTAMP")?);
    let mut rest = &s[10..];
    let (mut hour, mut min, mut sec, mut nanos) = (0i64, 0i64, 0i64, 0i64);
    let mut tz_offset_secs = 0i64;
    if !rest.is_empty() {
        let sep = rest.as_bytes()[0];
        if sep != b'T' && sep != b't' && sep != b' ' {
            return Err(invalid());
        }
        rest = &rest[1..];
        let tb = rest.as_bytes();
        if tb.len() < 8
            || tb[2] != b':'
            || tb[5] != b':'
            || !tb[0..2].iter().all(u8::is_ascii_digit)
            || !tb[3..5].iter().all(u8::is_ascii_digit)
            || !tb[6..8].iter().all(u8::is_ascii_digit)
        {
            return Err(invalid());
        }
        hour = rest[0..2].parse::<i64>().map_err(|_| invalid())?;
        min = rest[3..5].parse::<i64>().map_err(|_| invalid())?;
        sec = rest[6..8].parse::<i64>().map_err(|_| invalid())?;
        if !(0..=23).contains(&hour) || !(0..=59).contains(&min) || !(0..=59).contains(&sec) {
            return Err(invalid());
        }
        rest = &rest[8..];
        if let Some(frac_rest) = rest.strip_prefix('.') {
            let digits_len = frac_rest.bytes().take_while(u8::is_ascii_digit).count();
            if digits_len == 0 {
                return Err(invalid());
            }
            let frac_str = &frac_rest[..digits_len.min(9)];
            let mut val = frac_str.parse::<i64>().map_err(|_| invalid())?;
            for _ in frac_str.len()..9 {
                val *= 10;
            }
            nanos = val;
            rest = &frac_rest[digits_len..];
        }
        if rest == "Z" || rest == "z" || rest.is_empty() {
            // UTC
        } else if let Some(sign) = rest.bytes().next().filter(|b| *b == b'+' || *b == b'-') {
            let off = &rest[1..];
            let ob = off.as_bytes();
            let (oh, om) = if ob.len() == 5
                && ob[2] == b':'
                && ob[0..2].iter().all(u8::is_ascii_digit)
                && ob[3..5].iter().all(u8::is_ascii_digit)
            {
                (
                    off[0..2].parse::<i64>().map_err(|_| invalid())?,
                    off[3..5].parse::<i64>().map_err(|_| invalid())?,
                )
            } else if ob.len() == 4 && ob.iter().all(u8::is_ascii_digit) {
                (
                    off[0..2].parse::<i64>().map_err(|_| invalid())?,
                    off[2..4].parse::<i64>().map_err(|_| invalid())?,
                )
            } else {
                return Err(invalid());
            };
            if oh > 23 || om > 59 {
                return Err(invalid());
            }
            let mag = oh * 3600 + om * 60;
            tz_offset_secs = if sign == b'+' { mag } else { -mag };
        } else {
            return Err(invalid());
        }
    }
    let total_secs = days
        .checked_mul(86_400)
        .and_then(|d| d.checked_add(hour * 3600 + min * 60 + sec))
        .and_then(|t| t.checked_sub(tz_offset_secs))
        .ok_or_else(|| ExpressionEvaluationError::Failed("temporal conversion overflow".into()))?;
    total_secs
        .checked_mul(1_000_000_000)
        .and_then(|s| s.checked_add(nanos))
        .ok_or_else(|| ExpressionEvaluationError::Failed("temporal conversion overflow".into()))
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
        assert!(matches!(
            evaluate_node_with_string_budget(&nested, &get, &size, &mut limited),
            Err(ExpressionEvaluationError::Failed(ref msg)) if msg.contains("budget")
        ));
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
        assert!(matches!(
            evaluate_node_with_string_budget(&node, &get, &size, &mut remaining),
            Err(ExpressionEvaluationError::Failed(ref msg)) if msg.contains("budget")
        ));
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
        assert!(matches!(
            evaluate_node_with_string_budget(&cast, &get, &size, &mut 2),
            Err(ExpressionEvaluationError::Failed(ref msg)) if msg.contains("budget")
        ));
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
            assert!(matches!(
                arithmetic.validate(),
                Err(velorix_core::view_plan::TypedExprError::Invalid(_))
            ));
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
            (Some("한🙂"), 0, Some("한🙂")),
            (Some("한🙂"), i64::MIN, Some("한🙂")),
            (Some("한🙂"), i64::MAX, Some("")),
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
    fn substring_intersects_signed_positions_with_unicode_characters() {
        use RuntimeScalarValue::{Int64, Utf8};
        let slice = |start, len| {
            evaluate_call(
                BuiltinScalarFunctionV1::Substring,
                &[Utf8("한🙂z".into()), Int64(start), Int64(len)],
            )
        };
        for (start, len, want) in [
            (0, 2, "한"),
            (-1, 4, "한🙂"),
            (i64::MIN, i64::MAX, ""),
            (2, i64::MAX, "🙂z"),
            (i64::MAX, i64::MAX, ""),
        ] {
            assert_eq!(slice(start, len).unwrap(), Utf8(want.into()));
        }
        assert!(matches!(
            slice(0, -1),
            Err(ExpressionEvaluationError::Failed(_))
        ));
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
    fn bit_length_octet_length_isnan_iszero_and_nanvl() {
        use RuntimeScalarValue::{Boolean, Float32, Float64, Int32, Int64, Null, UInt64, Utf8};
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::BitLength, &[Utf8("foo".into())]).unwrap(),
            Int32(24)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::BitLength, &[Utf8("é".into())]).unwrap(),
            Int32(16)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::OctetLength, &[Utf8("é".into())]).unwrap(),
            Int32(2)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::OctetLength,
                &[Null(RuntimeScalarTypeV1::Utf8)]
            )
            .unwrap(),
            Null(RuntimeScalarTypeV1::Int32)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::IsNan, &[Float64(f64::NAN)]).unwrap(),
            Boolean(true)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::IsNan, &[Float32(f32::INFINITY)]).unwrap(),
            Boolean(false)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::IsNan, &[Int64(0)]).unwrap(),
            Boolean(false)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::IsNan,
                &[Null(RuntimeScalarTypeV1::Float64)]
            )
            .unwrap(),
            Null(RuntimeScalarTypeV1::Boolean)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::IsZero, &[Float64(-0.0)]).unwrap(),
            Boolean(true)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::IsZero, &[Float64(f64::NAN)]).unwrap(),
            Boolean(false)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::IsZero, &[UInt64(0)]).unwrap(),
            Boolean(true)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::IsZero, &[Int32(-1)]).unwrap(),
            Boolean(false)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::NanVl,
                &[Float64(f64::NAN), Float64(2.0)]
            )
            .unwrap(),
            Float64(2.0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::NanVl,
                &[Float64(2.0), Null(RuntimeScalarTypeV1::Float64)]
            )
            .unwrap(),
            Float64(2.0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::NanVl,
                &[Null(RuntimeScalarTypeV1::Float64), Float64(64.0)]
            )
            .unwrap(),
            Null(RuntimeScalarTypeV1::Float64)
        );
    }

    #[test]
    fn date_bin_supports_optional_origin_negative_timestamps_and_nulls() {
        use RuntimeScalarValue::{Int64, Null, TimestampNanosecond};
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::DateBinNanoseconds,
                &[
                    Int64(900_000_000_000),
                    TimestampNanosecond(1_000_000_000_000)
                ]
            )
            .unwrap(),
            TimestampNanosecond(900_000_000_000)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::DateBinNanoseconds,
                &[Int64(10), TimestampNanosecond(-1)]
            )
            .unwrap(),
            TimestampNanosecond(-10)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::DateBinNanoseconds,
                &[Int64(10), TimestampNanosecond(17), TimestampNanosecond(3)]
            )
            .unwrap(),
            TimestampNanosecond(13)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::DateBinNanoseconds,
                &[Int64(10), Null(RuntimeScalarTypeV1::TimestampNanosecond)]
            )
            .unwrap(),
            Null(RuntimeScalarTypeV1::TimestampNanosecond)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ExtractYear,
                &[RuntimeScalarValue::Date32(-1)]
            )
            .unwrap(),
            RuntimeScalarValue::Int32(1969)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ExtractMonth,
                &[RuntimeScalarValue::Date32(-1)]
            )
            .unwrap(),
            RuntimeScalarValue::Int32(12)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ExtractDay,
                &[RuntimeScalarValue::Date32(-1)]
            )
            .unwrap(),
            RuntimeScalarValue::Int32(31)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ExtractHour,
                &[RuntimeScalarValue::Date32(0)]
            )
            .unwrap(),
            RuntimeScalarValue::Int32(0)
        );
        assert!(evaluate_call(
            BuiltinScalarFunctionV1::DateBinNanoseconds,
            &[Int64(0), TimestampNanosecond(10)]
        )
        .is_err());
    }

    #[test]
    fn left_right_predicates_ascii_replace_translate_initcap_to_hex_factorial() {
        use RuntimeScalarValue::{Boolean, Int32, Int64, Utf8};
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::Left,
                &[Utf8("abcde".into()), Int64(-2)]
            )
            .unwrap(),
            Utf8("abc".into())
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::Right,
                &[Utf8("abcde".into()), Int64(-2)]
            )
            .unwrap(),
            Utf8("cde".into())
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::StartsWith,
                &[Utf8("velorix".into()), Utf8("velo".into())]
            )
            .unwrap(),
            Boolean(true)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::EndsWith,
                &[Utf8("velorix".into()), Utf8("rix".into())]
            )
            .unwrap(),
            Boolean(true)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::Contains,
                &[Utf8("velorix".into()), Utf8("lor".into())]
            )
            .unwrap(),
            Boolean(true)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::Ascii, &[Utf8("💯a".into())]).unwrap(),
            Int32(128175)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::Ascii, &[Utf8("".into())]).unwrap(),
            Int32(0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::Replace,
                &[Utf8("a-b-c".into()), Utf8("-".into()), Utf8(":".into())]
            )
            .unwrap(),
            Utf8("a:b:c".into())
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::Replace,
                &[Utf8("abc".into()), Utf8("".into()), Utf8("x".into())]
            )
            .unwrap(),
            Utf8("abc".into())
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::Translate,
                &[Utf8("12345".into()), Utf8("143".into()), Utf8("ax".into())]
            )
            .unwrap(),
            Utf8("a2x5".into())
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::InitCap,
                &[Utf8("hi THOMAS".into())]
            )
            .unwrap(),
            Utf8("Hi Thomas".into())
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::ToHex, &[Int64(-1)]).unwrap(),
            Utf8("ffffffffffffffff".into())
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::FactorialInt64, &[Int64(5)]).unwrap(),
            Int64(120)
        );
        assert!(matches!(
            evaluate_call(BuiltinScalarFunctionV1::FactorialInt64, &[Int64(21)]),
            Err(ExpressionEvaluationError::Failed(_))
        ));
    }

    #[test]
    fn round_preserves_nan_but_null_scale_wins() {
        use RuntimeScalarValue as V;
        let round = BuiltinScalarFunctionV1::RoundFloat64;
        for value in [V::Float32(f32::NAN), V::Float64(-f64::NAN)] {
            let actual = evaluate_call(round, &[value.clone(), V::Int64(2)]).unwrap();
            match (&value, actual) {
                (V::Float32(x), V::Float32(y)) => assert_eq!(x.to_bits(), y.to_bits()),
                (V::Float64(x), V::Float64(y)) => assert_eq!(x.to_bits(), y.to_bits()),
                _ => panic!("round changed type"),
            }
            assert_eq!(
                evaluate_call(round, &[value.clone(), V::Null(RuntimeScalarTypeV1::Int64)])
                    .unwrap(),
                V::Null(value.data_type())
            );
        }
    }

    #[test]
    fn integer_round_preserves_precision_and_checks_width() {
        use RuntimeScalarValue::*;
        let round = |v, d| evaluate_call(BuiltinScalarFunctionV1::RoundInteger, &[v, Int64(d)]);
        assert_eq!(round(Int8(-115), -1).unwrap(), Int8(-120));
        assert_eq!(round(UInt16(150), -2).unwrap(), UInt16(200));
        assert_eq!(round(UInt64(u64::MAX), 2).unwrap(), UInt64(u64::MAX));
        assert_eq!(round(Int64(i64::MIN), -308).unwrap(), Int64(0));
        assert_eq!(
            round(Int64(9007199254740995), -1).unwrap(),
            Int64(9007199254741000)
        );
        assert!(matches!(
            round(UInt8(255), -1),
            Err(ExpressionEvaluationError::IntegerRoundOverflow { .. })
        ));
        assert!(matches!(
            round(Int64(i64::MIN), -1),
            Err(ExpressionEvaluationError::IntegerRoundOverflow { .. })
        ));
        assert!(matches!(
            round(UInt64(u64::MAX), -19),
            Err(ExpressionEvaluationError::IntegerRoundOverflow { .. })
        ));
    }

    #[test]
    fn integer_abs_is_checked_and_width_preserving() {
        use RuntimeScalarValue as V;
        let abs = |v| evaluate_call(BuiltinScalarFunctionV1::AbsInteger, &[v]);
        for min in [
            V::Int8(i8::MIN),
            V::Int16(i16::MIN),
            V::Int32(i32::MIN),
            V::Int64(i64::MIN),
        ] {
            let data_type = format!("{:?}", min.data_type());
            assert_eq!(
                abs(min),
                Err(ExpressionEvaluationError::IntegerAbsOverflow { data_type })
            );
        }
        assert_eq!(
            abs(V::Int64(-9007199254740993)).unwrap(),
            V::Int64(9007199254740993)
        );
        for v in [
            V::UInt8(255),
            V::UInt16(u16::MAX),
            V::UInt32(u32::MAX),
            V::UInt64(u64::MAX),
            V::Null(RuntimeScalarTypeV1::Int8),
        ] {
            assert_eq!(abs(v.clone()).unwrap(), v);
        }
    }

    #[test]
    fn padding_checks_arrow_offsets_before_allocation_and_charges_exact_bytes() {
        use RuntimeScalarValue::{Int64, Utf8};
        for (f, expected) in [
            (BuiltinScalarFunctionV1::LPad, "한a한é"),
            (BuiltinScalarFunctionV1::RPad, "é한a한"),
        ] {
            let mut args = [Utf8("é".into()), Int64(4), Utf8("한a".into())];
            let mut budget = Some(expected.len());
            let bytes = preflight_string_call(f, &args, &mut budget).unwrap();
            assert_eq!(budget, Some(0));
            assert_eq!(
                evaluate_call_inner(f, &args, Some(bytes)).unwrap(),
                Utf8(expected.into())
            );
            assert_eq!(evaluate_call(f, &args).unwrap(), Utf8(expected.into()));
            for n in [i64::from(i32::MAX), i64::from(i32::MAX) + 1, i64::MAX] {
                args[1] = Int64(n);
                assert!(evaluate_call(f, &args)
                    .unwrap_err()
                    .to_string()
                    .contains("too large"));
            }
        }
    }

    #[test]
    fn repeat_pad_split_part_gcd_lcm_and_angle_conversions() {
        use RuntimeScalarValue::{Float64, Int64, Null, Utf8};
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::GcdInt64,
                &[Int64(i64::MAX), Int64(i64::MIN)]
            )
            .unwrap(),
            Int64(1)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::GcdInt64, &[Int64(0), Int64(0)]).unwrap(),
            Int64(0)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::LcmInt64, &[Int64(-15), Int64(10)]).unwrap(),
            Int64(30)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::LcmInt64, &[Int64(0), Int64(5)]).unwrap(),
            Int64(0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::DegreesFloat64,
                &[Float64(std::f64::consts::PI)]
            )
            .unwrap(),
            Float64(180.0)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::RadiansFloat64, &[Int64(180)]).unwrap(),
            Float64(std::f64::consts::PI)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::Repeat,
                &[Utf8("ab".into()), Int64(3)]
            )
            .unwrap(),
            Utf8("ababab".into())
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::Repeat,
                &[Utf8("ab".into()), Int64(-1)]
            )
            .unwrap(),
            Utf8("".into())
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::LPad,
                &[Utf8("hi".into()), Int64(5), Utf8("xy".into())]
            )
            .unwrap(),
            Utf8("xyxhi".into())
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::LPad,
                &[Utf8("xyxhi".into()), Int64(3)]
            )
            .unwrap(),
            Utf8("xyx".into())
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::RPad,
                &[Utf8("hi".into()), Int64(5), Utf8("xy".into())]
            )
            .unwrap(),
            Utf8("hixyx".into())
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::SplitPart,
                &[Utf8("a~,~b~,~c".into()), Utf8("~,~".into()), Int64(2)]
            )
            .unwrap(),
            Utf8("b".into())
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::SplitPart,
                &[Utf8("a,b,c".into()), Utf8(",".into()), Int64(-1)]
            )
            .unwrap(),
            Utf8("c".into())
        );
        assert!(evaluate_call(
            BuiltinScalarFunctionV1::SplitPart,
            &[Utf8("a,b".into()), Utf8(",".into()), Int64(0)]
        )
        .is_err());
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::LPad,
                &[Utf8("hi".into()), Int64(5), Null(RuntimeScalarTypeV1::Utf8)]
            )
            .unwrap(),
            Null(RuntimeScalarTypeV1::Utf8)
        );
    }

    #[test]
    fn log_propagates_null_at_the_coerced_width() {
        use RuntimeScalarTypeV1 as T;
        use RuntimeScalarValue::{Float32, Float64, Int64, Null};
        let log = BuiltinScalarFunctionV1::LogFloat64;
        for (args, expected) in [
            ([Int64(4), Null(T::Float32)], T::Float64),
            ([Null(T::Float64), Float32(100.0)], T::Float64),
            ([Null(T::Float32), Float64(100.0)], T::Float64),
            ([Float32(4.0), Null(T::Float32)], T::Float32),
        ] {
            assert_eq!(evaluate_call(log, &args).unwrap(), Null(expected));
        }
    }

    #[tokio::test]
    async fn typed_log_matches_datafusion_for_mixed_and_uniform_widths() {
        use arrow::array::AsArray;
        use arrow::datatypes::{DataType, Float32Type, Float64Type};
        use datafusion::prelude::SessionContext;
        use velorix_core::view_plan::validate_supported_constant_sql;

        let sql = "SELECT log(2.5, 10.9::float) AS wide_base, log(4, 100.0::float) AS int_base, \
                   log(2.5::float, 10.9) AS wide_value, log(2.5::float, 10.9::float) AS narrow, \
                   log(10.9::float) AS unary_log, log(NULL, 2.0::float) AS bare_base, \
                   log(NULL::double, 2.0::float) AS wide_null, log(2.5::float, NULL) AS bare_value, \
                   log(NULL, NULL) AS both_null, log(NULL::float, 2.0::float) AS narrow_null";
        let plan = validate_supported_constant_sql(sql).unwrap();
        let batches = SessionContext::new()
            .sql(sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let [batch] = batches.as_slice() else {
            panic!("expected one constant result batch");
        };
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), plan.rows[0].len());
        for (program, column) in plan.rows[0].iter().zip(batch.columns()) {
            let expected = match column.data_type() {
                DataType::Float32 if column.as_ref().is_null(0) => {
                    RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float32)
                }
                DataType::Float64 if column.as_ref().is_null(0) => {
                    RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64)
                }
                DataType::Float32 => {
                    RuntimeScalarValue::Float32(column.as_primitive::<Float32Type>().value(0))
                }
                DataType::Float64 => {
                    RuntimeScalarValue::Float64(column.as_primitive::<Float64Type>().value(0))
                }
                other => panic!("unexpected LOG result type {other}"),
            };
            assert_eq!(program.root.result_type, expected.data_type());
            assert_eq!(evaluate_typed_expr(program, &|_| None).unwrap(), expected);
        }
    }

    #[test]
    fn log_power_preserves_nan_comparisons_and_signed_infinities() {
        use velorix_core::view_plan::validate_supported_constant_sql;
        use RuntimeScalarValue::{Boolean, Float64};

        let sql = "SELECT power(2.0, log(2.0, -3.0)) = -3.0 AS matches_input, \
                   log(2.0, power(2.0, 2000.0)) AS high, ln(power(2.0, 2000.0)) / ln(2.0) AS high_ln, \
                   log(2.0, power(2.0, -2000.0)) AS low, ln(power(2.0, -2000.0)) / ln(2.0) AS low_ln";
        let plan = validate_supported_constant_sql(sql).unwrap();
        let results = plan.rows[0]
            .iter()
            .map(|program| evaluate_typed_expr(program, &|_| None).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            results,
            [
                Boolean(false),
                Float64(f64::INFINITY),
                Float64(f64::INFINITY),
                Float64(f64::NEG_INFINITY),
                Float64(f64::NEG_INFINITY),
            ]
        );
    }

    #[test]
    fn power_domain_error_distinguishes_signed_zero_null_and_valid_powers() {
        use RuntimeScalarValue::{Float32, Float64, Int64, Null};
        let power = |base, exponent| {
            evaluate_call(BuiltinScalarFunctionV1::PowerFloat64, &[base, exponent])
        };
        for base in [Float64(0.0), Float64(-0.0), Float32(-0.0), Int64(0)] {
            for exponent in [Float64(-0.5), Int64(-1)] {
                assert_eq!(
                    power(base.clone(), exponent),
                    Err(ExpressionEvaluationError::ZeroToNegativePower)
                );
            }
        }
        let null = Null(RuntimeScalarTypeV1::Float64);
        assert_eq!(power(null.clone(), Int64(-1)), Ok(null.clone()));
        assert_eq!(power(Float64(-0.0), null.clone()), Ok(null));
        assert_eq!(power(Float64(0.0), Float64(-0.0)), Ok(Float64(1.0)));
        assert_eq!(power(Float64(-2.0), Int64(-3)), Ok(Float64(-0.125)));
        assert!(matches!(power(Float64(-0.0), Int64(3)),
            Ok(Float64(value)) if value.to_bits() == (-0.0_f64).to_bits()));
    }

    #[test]
    fn math_and_string_scalar_functions_match_sql_semantics() {
        use RuntimeScalarValue::{Float64, Int32, Int64, Null, Utf8};
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::SqrtFloat64, &[Float64(9.0)]).unwrap(),
            Float64(3.0)
        );
        assert!(matches!(
            evaluate_call(BuiltinScalarFunctionV1::SqrtFloat64, &[Float64(-1.0)]),
            Err(ExpressionEvaluationError::NonFiniteFloat | ExpressionEvaluationError::Failed(_))
        ));
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::PowerFloat64,
                &[Float64(0.0), Float64(-0.5)]
            ),
            Err(ExpressionEvaluationError::ZeroToNegativePower)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::CbrtFloat64, &[Float64(27.0)]).unwrap(),
            Float64(3.0)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::ExpFloat64, &[Float64(0.0)]).unwrap(),
            Float64(1.0)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::LnFloat64, &[Float64(1.0)]).unwrap(),
            Float64(0.0)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::Log2Float64, &[Float64(8.0)]).unwrap(),
            Float64(3.0)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::Log10Float64, &[Float64(1000.0)]).unwrap(),
            Float64(3.0)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::LogFloat64, &[Float64(100.0)]).unwrap(),
            Float64(2.0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::LogFloat64,
                &[Float64(2.0), Float64(8.0)]
            )
            .unwrap(),
            Float64(3.0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::LogFloat64,
                &[
                    RuntimeScalarValue::Float32(2.0),
                    RuntimeScalarValue::Float32(8.0)
                ]
            )
            .unwrap(),
            RuntimeScalarValue::Float32(3.0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ConcatWs,
                &[
                    Utf8(",".into()),
                    Utf8("a".into()),
                    Null(RuntimeScalarTypeV1::Utf8),
                    Utf8("b".into()),
                ]
            )
            .unwrap(),
            Utf8("a,b".into())
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ConcatWs,
                &[Null(RuntimeScalarTypeV1::Utf8), Utf8("a".into())]
            )
            .unwrap(),
            Null(RuntimeScalarTypeV1::Utf8)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::ToTimestampSeconds, &[Int64(2)]).unwrap(),
            RuntimeScalarValue::TimestampNanosecond(2_000_000_000)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::ToTimestampMillis, &[Int64(3)]).unwrap(),
            RuntimeScalarValue::TimestampNanosecond(3_000_000)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::ToTimestampMicros, &[Int64(4)]).unwrap(),
            RuntimeScalarValue::TimestampNanosecond(4_000)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::ToTimestampNanos, &[Int64(5)]).unwrap(),
            RuntimeScalarValue::TimestampNanosecond(5)
        );
        // 2020-09-08T12:00:12.123456780Z (Tuesday = 2, Q3, DOY 252 in leap year 2020)
        let ts = RuntimeScalarValue::TimestampNanosecond(1_599_566_412_123_456_780);
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ExtractQuarter,
                std::slice::from_ref(&ts)
            )
            .unwrap(),
            Int32(3)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ExtractDayOfWeek,
                std::slice::from_ref(&ts)
            )
            .unwrap(),
            Int32(2)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ExtractIsoDayOfWeek,
                std::slice::from_ref(&ts)
            )
            .unwrap(),
            Int32(2)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ExtractWeek,
                std::slice::from_ref(&ts)
            )
            .unwrap(),
            Int32(37)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ExtractIsoYear,
                std::slice::from_ref(&ts)
            )
            .unwrap(),
            Int32(2020)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ExtractDayOfYear,
                std::slice::from_ref(&ts)
            )
            .unwrap(),
            Int32(252)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ExtractMillisecond,
                std::slice::from_ref(&ts)
            )
            .unwrap(),
            Int32(12_123)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ExtractMicrosecond,
                std::slice::from_ref(&ts)
            )
            .unwrap(),
            Int32(12_123_456)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ExtractNanosecond,
                std::slice::from_ref(&ts)
            )
            .unwrap(),
            Int64(12_123_456_780)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::MakeDate,
                &[Int64(1970), Int64(1), Int64(1)]
            )
            .unwrap(),
            RuntimeScalarValue::Date32(0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::MakeDate,
                &[Int64(2020), Int64(2), Int64(29)]
            )
            .unwrap(),
            RuntimeScalarValue::Date32(18_321)
        );
        assert!(evaluate_call(
            BuiltinScalarFunctionV1::MakeDate,
            &[Int64(2021), Int64(2), Int64(29)]
        )
        .is_err());
        // 2020-09-08 (Tuesday) -> week 2020-09-07, month 2020-09-01, quarter 2020-07-01, year 2020-01-01
        let day_ns = 86_400_000_000_000_i64;
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::DateTruncWeek,
                std::slice::from_ref(&ts)
            )
            .unwrap(),
            RuntimeScalarValue::TimestampNanosecond(days_from_civil(2020, 9, 7) * day_ns)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::DateTruncMonth,
                std::slice::from_ref(&ts)
            )
            .unwrap(),
            RuntimeScalarValue::TimestampNanosecond(days_from_civil(2020, 9, 1) * day_ns)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::DateTruncQuarter,
                std::slice::from_ref(&ts)
            )
            .unwrap(),
            RuntimeScalarValue::TimestampNanosecond(days_from_civil(2020, 7, 1) * day_ns)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::DateTruncYear,
                std::slice::from_ref(&ts)
            )
            .unwrap(),
            RuntimeScalarValue::TimestampNanosecond(days_from_civil(2020, 1, 1) * day_ns)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::DateTruncMonth,
                &[RuntimeScalarValue::Date32(
                    days_from_civil(2020, 9, 8) as i32
                )]
            )
            .unwrap(),
            RuntimeScalarValue::TimestampNanosecond(days_from_civil(2020, 9, 1) * day_ns)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::TruncFloat64, &[Float64(-3.9)]).unwrap(),
            Float64(-3.0)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::SignumFloat64, &[Int64(0)]).unwrap(),
            Float64(0.0)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::SignumFloat64, &[Float64(-2.5)]).unwrap(),
            Float64(-1.0)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::SignumFloat64, &[Float64(2.5)]).unwrap(),
            Float64(1.0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::PowerFloat64,
                &[Float64(2.5), Int64(2)]
            )
            .unwrap(),
            Float64(6.25)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::PowerFloat64,
                &[Float64(2.0), Null(RuntimeScalarTypeV1::Float64)]
            )
            .unwrap(),
            Null(RuntimeScalarTypeV1::Float64)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::PiFloat64, &[]).unwrap(),
            Float64(std::f64::consts::PI)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::SinFloat64, &[Float64(0.0)]).unwrap(),
            Float64(0.0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::CosFloat64,
                &[RuntimeScalarValue::Float32(0.0)]
            )
            .unwrap(),
            RuntimeScalarValue::Float32(1.0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::RoundFloat64,
                &[RuntimeScalarValue::Float32(1.2345), Int64(2)]
            )
            .unwrap(),
            RuntimeScalarValue::Float32(1.23)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::Atan2Float64,
                &[
                    RuntimeScalarValue::Float32(0.0),
                    RuntimeScalarValue::Float32(1.0)
                ]
            )
            .unwrap(),
            RuntimeScalarValue::Float32(0.0)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::CosFloat64, &[Float64(0.0)]).unwrap(),
            Float64(1.0)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::Atan2Float64,
                &[Float64(0.0), Float64(1.0)]
            )
            .unwrap(),
            Float64(0.0)
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::Reverse, &[Utf8("josé".into())]).unwrap(),
            Utf8("ésoj".into())
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::Chr, &[Int32(65)]).unwrap(),
            Utf8("A".into())
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::Chr, &[Int32(0)]).unwrap(),
            RuntimeScalarValue::Utf8("\0".into())
        );
        assert!(matches!(
            evaluate_call(BuiltinScalarFunctionV1::Chr, &[Int32(-1)]),
            Err(ExpressionEvaluationError::Failed(_))
        ));
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::StrPos,
                &[Utf8("joséésoj".into()), Utf8("so".into())]
            )
            .unwrap(),
            Int32(6)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::StrPos,
                &[Utf8("abc".into()), Utf8("".into())]
            )
            .unwrap(),
            Int32(1)
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::StrPos,
                &[Utf8("abc".into()), Utf8("d".into())]
            )
            .unwrap(),
            Int32(0)
        );
    }

    #[test]
    fn float_extrema_order_nan_above_infinity_without_treating_it_as_null() {
        use RuntimeScalarValue::Float64;
        for pair in [[f64::NAN, f64::INFINITY], [f64::INFINITY, f64::NAN]] {
            let args = pair.map(Float64);
            assert_eq!(
                evaluate_call(BuiltinScalarFunctionV1::LeastFloat64, &args).unwrap(),
                Float64(f64::INFINITY)
            );
            assert!(matches!(
                evaluate_call(BuiltinScalarFunctionV1::GreatestFloat64, &args),
                Ok(Float64(v)) if v.is_nan()
            ));
        }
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
    fn float_comparisons_order_signed_nan_but_not_signed_zero() {
        use BuiltinScalarFunctionV1::{EqualScalar, GreaterScalar, LessScalar, NotEqualScalar};
        use RuntimeScalarValue::{Boolean, Float32, Float64, Null};

        for (negative_nan, positive_nan, negative_zero, positive_zero) in [
            (
                Float32(-f32::NAN),
                Float32(f32::NAN),
                Float32(-0.0),
                Float32(0.0),
            ),
            (
                Float64(-f64::NAN),
                Float64(f64::NAN),
                Float64(-0.0),
                Float64(0.0),
            ),
        ] {
            let zeros = [negative_zero, positive_zero];
            assert_eq!(evaluate_call(EqualScalar, &zeros), Ok(Boolean(true)));
            assert_eq!(evaluate_call(LessScalar, &zeros), Ok(Boolean(false)));
            assert_eq!(evaluate_call(GreaterScalar, &zeros), Ok(Boolean(false)));
            assert_eq!(
                evaluate_call(LessScalar, &[negative_nan.clone(), zeros[0].clone()]),
                Ok(Boolean(true))
            );
            assert_eq!(
                evaluate_call(GreaterScalar, &[positive_nan.clone(), zeros[1].clone()]),
                Ok(Boolean(true))
            );
            let pair = [negative_nan, positive_nan];
            assert_eq!(evaluate_call(LessScalar, &pair), Ok(Boolean(true)));
            assert_eq!(evaluate_call(NotEqualScalar, &pair), Ok(Boolean(true)));
            assert_eq!(
                evaluate_call(EqualScalar, &[pair[1].clone(), pair[1].clone()]),
                Ok(Boolean(true))
            );
            assert_eq!(
                evaluate_call(EqualScalar, &[pair[0].clone(), Null(pair[0].data_type())]),
                Ok(Null(RuntimeScalarTypeV1::Boolean))
            );
        }
    }

    #[test]
    fn float_division_preserves_ieee_signs_and_nonfinite_results() {
        use BuiltinScalarFunctionV1::DivideFloat64;
        use RuntimeScalarValue::{Float32, Float64, Int64, Null};

        for (left, right, expected) in [
            (Float64(1.0), Float64(0.0), f64::INFINITY),
            (Float64(1.0), Float64(-0.0), f64::NEG_INFINITY),
            (Float64(-1.0), Float64(-0.0), f64::INFINITY),
            (Int64(1), Float32(-0.0), f64::NEG_INFINITY),
            (Float64(f64::MAX), Float64(0.5), f64::INFINITY),
            (Float64(f64::NEG_INFINITY), Float64(2.0), f64::NEG_INFINITY),
            (Float64(1.0), Float64(f64::NEG_INFINITY), -0.0),
            (Float64(-0.0), Float64(2.0), -0.0),
            (Float64(3.0), Float64(2.0), 1.5),
        ] {
            let Float64(value) = evaluate_call(DivideFloat64, &[left, right]).unwrap() else {
                panic!("expected Float64 division result");
            };
            assert_eq!(value.to_bits(), expected.to_bits());
        }
        for (left, right) in [
            (0.0, 0.0),
            (0.0, -0.0),
            (f64::INFINITY, f64::INFINITY),
            (f64::NAN, 1.0),
            (1.0, f64::NAN),
        ] {
            assert!(matches!(
                evaluate_call(DivideFloat64, &[Float64(left), Float64(right)]),
                Ok(Float64(value)) if value.is_nan()
            ));
        }
        let null = Null(RuntimeScalarTypeV1::Float64);
        for args in [[null.clone(), Float64(0.0)], [Float64(1.0), null.clone()]] {
            assert_eq!(evaluate_call(DivideFloat64, &args).unwrap(), null);
        }
    }

    #[test]
    fn integer_division_still_checks_zero_and_overflow() {
        use BuiltinScalarFunctionV1::{DivideInt32, DivideInt64, ModuloInt32, ModuloInt64};
        use ExpressionEvaluationError::{IntegerArithmeticOverflow, IntegerDivisionByZero};
        use RuntimeScalarValue::{Int32, Int64};

        for (function, args, expected) in [
            (DivideInt32, [Int32(1), Int32(0)], IntegerDivisionByZero),
            (DivideInt64, [Int64(1), Int64(0)], IntegerDivisionByZero),
            (ModuloInt32, [Int32(1), Int32(0)], IntegerDivisionByZero),
            (ModuloInt64, [Int64(1), Int64(0)], IntegerDivisionByZero),
            (
                DivideInt32,
                [Int32(i32::MIN), Int32(-1)],
                IntegerArithmeticOverflow,
            ),
            (
                DivideInt64,
                [Int64(i64::MIN), Int64(-1)],
                IntegerArithmeticOverflow,
            ),
        ] {
            assert_eq!(evaluate_call(function, &args), Err(expected));
        }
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
        assert!(matches!(
            evaluate_call(
                BuiltinScalarFunctionV1::ModuloFloat64,
                &[Float64(1.0), Float64(0.0)]
            ),
            Err(ExpressionEvaluationError::Failed(_))
        ));
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::LessScalar,
                &[Float32(f32::NAN), Float32(1.0)]
            ),
            Ok(RuntimeScalarValue::Boolean(false))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::LessScalar,
                &[Float64(f64::NAN), Float64(1.0)]
            ),
            Ok(RuntimeScalarValue::Boolean(false))
        );
        assert!(matches!(
            evaluate_call(
                BuiltinScalarFunctionV1::GreatestFloat64,
                &[Float64(f64::NAN), Float64(0.0)]
            ),
            Ok(Float64(value)) if value.is_nan()
        ));
    }

    #[test]
    fn epoch_seconds_supports_timestamp_date32_and_null() {
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::EpochSeconds,
                &[RuntimeScalarValue::TimestampNanosecond(
                    946_684_800_000_000_000
                )]
            ),
            Ok(RuntimeScalarValue::Float64(946_684_800.0))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::EpochSeconds,
                &[RuntimeScalarValue::Date32(0)]
            ),
            Ok(RuntimeScalarValue::Float64(0.0))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::EpochSeconds,
                &[RuntimeScalarValue::Date32(1)]
            ),
            Ok(RuntimeScalarValue::Float64(86_400.0))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::EpochSeconds,
                &[RuntimeScalarValue::Date32(-1)]
            ),
            Ok(RuntimeScalarValue::Float64(-86_400.0))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::EpochSeconds,
                &[RuntimeScalarValue::Null(RuntimeScalarTypeV1::Date32)]
            ),
            Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Float64))
        );
    }

    #[test]
    fn to_date_supports_integers_floats_utf8_and_null() {
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ToDate,
                &[RuntimeScalarValue::Int64(123)]
            ),
            Ok(RuntimeScalarValue::Date32(123))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ToDate,
                &[RuntimeScalarValue::Int32(-1)]
            ),
            Ok(RuntimeScalarValue::Date32(-1))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ToDate,
                &[RuntimeScalarValue::Float64(19260.9)]
            ),
            Ok(RuntimeScalarValue::Date32(19260))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ToDate,
                &[RuntimeScalarValue::Float32(-1.1)]
            ),
            Ok(RuntimeScalarValue::Date32(-1))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ToDate,
                &[RuntimeScalarValue::Utf8("1970-01-02".into())]
            ),
            Ok(RuntimeScalarValue::Date32(1))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ToDate,
                &[RuntimeScalarValue::Utf8("21311111".into())]
            ),
            Ok(RuntimeScalarValue::Date32(
                days_from_civil(2131, 11, 11) as i32
            ))
        );
        assert!(evaluate_call(
            BuiltinScalarFunctionV1::ToDate,
            &[RuntimeScalarValue::Utf8("213111111".into())]
        )
        .is_err());
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::ToDate,
                &[RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8)]
            ),
            Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Date32))
        );
    }

    #[test]
    fn numeric_timestamp_constructors_admit_and_evaluate_native_widths() {
        use velorix_core::view_plan::validate_supported_constant_sql;

        for (name, nanos) in [
            ("to_timestamp", 1_000_000_000),
            ("to_timestamp_seconds", 1_000_000_000),
            ("to_timestamp_millis", 1_000_000),
            ("to_timestamp_micros", 1_000),
            ("to_timestamp_nanos", 1),
        ] {
            for ty in [
                "Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64",
                "Float32", "Float64",
            ] {
                let one = if ty.starts_with("Float") { "1.0" } else { "1" };
                let sql = format!("SELECT {name}(arrow_cast({one}, '{ty}'))");
                let plan =
                    validate_supported_constant_sql(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
                assert_eq!(
                    evaluate_typed_expr(&plan.rows[0][0], &|_| None),
                    Ok(RuntimeScalarValue::TimestampNanosecond(nanos)),
                    "{sql}"
                );
            }
            assert!(validate_supported_constant_sql(&format!("SELECT {name}(TRUE)")).is_err());
        }
    }

    #[test]
    fn numeric_timestamp_scales_epoch_seconds_but_truncates_explicit_ticks() {
        use BuiltinScalarFunctionV1 as F;
        use RuntimeScalarValue::*;

        for (function, input, expected) in [
            (
                F::TimestampFromEpochSeconds,
                Float32(456.789),
                456_789_001_464,
            ),
            (
                F::TimestampFromEpochSeconds,
                Float64(1.23456789),
                1_234_567_890,
            ),
            (F::TimestampFromEpochSeconds, Float64(-0.0000005), -500),
            (F::TimestampFromEpochSeconds, Int8(-1), -1_000_000_000),
            (F::ToTimestampSeconds, Float32(1.9), 1_000_000_000),
            (F::ToTimestampMillis, Float64(-1.9), -1_000_000),
            (F::ToTimestampMicros, Float32(1_000.75), 1_000_000),
            (F::ToTimestampNanos, Float64(-0.9), 0),
            (
                F::ToTimestampNanos,
                UInt64(9_007_199_254_740_993),
                9_007_199_254_740_993,
            ),
        ] {
            assert_eq!(
                evaluate_call(function, &[Null(input.data_type())]),
                Ok(Null(RuntimeScalarTypeV1::TimestampNanosecond))
            );
            assert_eq!(
                evaluate_call(function, &[input]),
                Ok(TimestampNanosecond(expected)),
                "{function:?}"
            );
        }
    }

    #[test]
    fn numeric_timestamp_checks_tick_and_nanosecond_bounds_separately() {
        use BuiltinScalarFunctionV1 as F;
        use RuntimeScalarValue::*;

        for (input, expected) in [
            (UInt64(i64::MAX as u64), i64::MAX),
            (Float64(i64::MIN as f64), i64::MIN),
        ] {
            assert_eq!(
                evaluate_call(F::ToTimestampNanos, &[input]),
                Ok(TimestampNanosecond(expected))
            );
        }
        for function in [
            F::TimestampFromEpochSeconds,
            F::ToTimestampSeconds,
            F::ToTimestampMillis,
            F::ToTimestampMicros,
            F::ToTimestampNanos,
        ] {
            assert!(evaluate_call(function, &[UInt64(1_u64 << 63)]).is_err());
        }
        for sign in [-1_i64, 1] {
            assert_eq!(
                evaluate_call(F::TimestampFromEpochSeconds, &[Int64(sign * 9_223_372_036)]),
                Ok(TimestampNanosecond(sign * 9_223_372_036_000_000_000))
            );
            let overflow = Int64(sign * 9_223_372_037);
            assert!(evaluate_call(F::TimestampFromEpochSeconds, &[overflow]).is_err());
        }
    }

    #[tokio::test]
    async fn numeric_timestamp_float_casts_match_datafusion() {
        use arrow::array::AsArray;
        use arrow::datatypes::TimestampNanosecondType;
        use datafusion::prelude::SessionContext;
        use BuiltinScalarFunctionV1 as F;
        use RuntimeScalarValue::*;

        let ctx = SessionContext::new();
        for (expr, input, expected) in [
            ("CAST('NaN' AS REAL)", Float32(f32::NAN), 0),
            (
                "CAST('Infinity' AS DOUBLE)",
                Float64(f64::INFINITY),
                i64::MAX,
            ),
            (
                "CAST('-Infinity' AS DOUBLE)",
                Float64(f64::NEG_INFINITY),
                i64::MIN,
            ),
            (
                "9223372036854775808.0",
                Float64(-(i64::MIN as f64)),
                i64::MAX,
            ),
            ("-10000000000000000000.0", Float64(-1.0e19), i64::MIN),
            ("0.0000005", Float64(0.0000005), 500),
            ("0.0000015", Float64(0.0000015), 1_500),
        ] {
            let sql = format!("SELECT to_timestamp({expr})");
            let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
            let oracle = batches[0]
                .column(0)
                .as_primitive::<TimestampNanosecondType>();
            assert_eq!(oracle.iter().collect::<Vec<_>>(), [Some(expected)], "{sql}");
            assert_eq!(
                evaluate_call(F::TimestampFromEpochSeconds, &[input]),
                Ok(TimestampNanosecond(expected)),
                "{sql}"
            );
        }
        for input in [
            Float64(-(i64::MIN as f64)),
            Float64(-1.0e19),
            Float32(f32::NAN),
            Float64(f64::INFINITY),
            Float64(f64::NEG_INFINITY),
        ] {
            for function in [
                F::ToTimestampSeconds,
                F::ToTimestampMillis,
                F::ToTimestampMicros,
                F::ToTimestampNanos,
            ] {
                assert!(evaluate_call(function, std::slice::from_ref(&input)).is_err());
            }
        }
    }

    #[tokio::test]
    async fn numeric_timestamp_folded_nulls_match_datafusion() {
        use arrow::datatypes::DataType;
        use datafusion::prelude::SessionContext;
        use velorix_core::view_plan::validate_supported_constant_sql;

        let ctx = SessionContext::new();
        for (name, unit) in [
            ("to_timestamp", TimeUnit::Nanosecond),
            ("to_timestamp_seconds", TimeUnit::Second),
            ("to_timestamp_millis", TimeUnit::Millisecond),
            ("to_timestamp_micros", TimeUnit::Microsecond),
            ("to_timestamp_nanos", TimeUnit::Nanosecond),
        ] {
            let sql = format!("SELECT {name}(COALESCE(NULL, NULL))");
            let plan = validate_supported_constant_sql(&sql).unwrap();
            let program = &plan.rows[0][0];
            let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
            let oracle = batches[0].column(0);
            assert_eq!(
                oracle.data_type(),
                &DataType::Timestamp(unit, None),
                "{sql}"
            );
            assert!(oracle.is_null(0), "{sql}");
            assert_eq!(
                evaluate_typed_expr(program, &|_| None),
                Ok(RuntimeScalarValue::Null(
                    RuntimeScalarTypeV1::TimestampNanosecond
                )),
                "{sql}"
            );
            if name != "to_timestamp" {
                let projection = TimestampProjection::compile(program).unwrap().unwrap();
                assert_eq!(projection.unit(), unit);
                assert_eq!(projection.evaluate(&|_| None), Ok(None));
            }
        }
    }

    #[tokio::test]
    async fn date_trunc_calendar_range_matches_datafusion() {
        use arrow::array::AsArray;
        use arrow::datatypes::TimestampSecondType;
        use datafusion::prelude::SessionContext;
        use velorix_core::view_plan::validate_supported_constant_sql;

        let ctx = SessionContext::new();
        for field in ["week", "month", "quarter", "year"] {
            // The first input overflows when scaled; the second fits, but
            // the start of its calendar period precedes i64::MIN nanos.
            for seconds in [10_000_000_000_i64, -9_223_372_036] {
                let sql = format!("SELECT date_trunc('{field}', to_timestamp_seconds({seconds}))");
                let plan = validate_supported_constant_sql(&sql).unwrap();
                let program = &plan.rows[0][0];
                let projection = TimestampProjection::compile(program).unwrap().unwrap();
                let oracle = async { ctx.sql(&sql).await?.collect().await }
                    .await
                    .unwrap_err();
                assert!(
                    oracle.to_string().contains("out of range"),
                    "{sql}: {oracle}"
                );
                assert!(projection.evaluate(&|_| None).is_err(), "{sql}");
                assert!(evaluate_typed_expr(program, &|_| None).is_err(), "{sql}");
            }
        }
        // UTC day truncation stays in seconds; a valid calendar result must
        // also be returned in the original unit, not in nanoseconds.
        for sql in [
            "SELECT date_trunc('day', to_timestamp_seconds(10000000000))",
            "SELECT date_trunc('year', to_timestamp_seconds(1700000000))",
        ] {
            let plan = validate_supported_constant_sql(sql).unwrap();
            let projection = TimestampProjection::compile(&plan.rows[0][0])
                .unwrap()
                .unwrap();
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            let oracle = batches[0].column(0).as_primitive::<TimestampSecondType>();
            assert_eq!(projection.unit(), TimeUnit::Second);
            assert_eq!(
                projection.evaluate(&|_| None),
                Ok(Some(oracle.value(0))),
                "{sql}"
            );
        }
    }

    #[test]
    fn date_trunc_uses_checked_numeric_ticks_before_narrowing() {
        use velorix_core::view_plan::validate_supported_constant_sql;

        for (sql, unit, ticks) in [
            (
                "SELECT date_trunc('minute', to_timestamp_seconds(arrow_cast(10000000000, 'UInt64')))",
                TimeUnit::Second,
                9_999_999_960,
            ),
            (
                "SELECT date_trunc('second', to_timestamp_millis(-1000.9))",
                TimeUnit::Millisecond,
                -1_000,
            ),
        ] {
            let plan = validate_supported_constant_sql(sql).unwrap();
            let program = &plan.rows[0][0];
            let projection = TimestampProjection::compile(program).unwrap().unwrap();
            assert_eq!(projection.unit(), unit);
            assert_eq!(projection.evaluate(&|_| None), Ok(Some(ticks)));
            assert_eq!(
                evaluate_typed_expr(program, &|_| None),
                timestamp_as_nanos(Some(ticks), unit)
            );
        }
    }

    #[test]
    fn date_trunc_preserves_native_timestamp_units_beyond_nanosecond_range() {
        use arrow::array::{
            ArrayRef, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampSecondArray,
        };
        use std::sync::Arc;
        use velorix_core::view_plan::validate_supported_constant_sql;

        for (sql, unit, expected, rendered) in [
            (
                "SELECT date_trunc('second', to_timestamp_seconds(10000000000))",
                TimeUnit::Second,
                10_000_000_000,
                "2286-11-20T17:46:40",
            ),
            (
                "SELECT date_trunc('minute', to_timestamp_millis(10000000019999))",
                TimeUnit::Millisecond,
                9_999_999_960_000,
                "2286-11-20T17:46:00",
            ),
            (
                "SELECT date_trunc('millisecond', to_timestamp_micros(10000000000123456))",
                TimeUnit::Microsecond,
                10_000_000_000_123_000,
                "2286-11-20T17:46:40.123",
            ),
        ] {
            let plan = validate_supported_constant_sql(sql).unwrap();
            let program = &plan.rows[0][0];
            let projection = TimestampProjection::compile(program).unwrap().unwrap();
            assert_eq!(projection.unit(), unit);
            let ticks = projection.evaluate(&|_| None).unwrap();
            assert_eq!(ticks, Some(expected));
            let array: ArrayRef = match projection.unit() {
                TimeUnit::Second => Arc::new(TimestampSecondArray::from(vec![ticks])),
                TimeUnit::Millisecond => Arc::new(TimestampMillisecondArray::from(vec![ticks])),
                TimeUnit::Microsecond => Arc::new(TimestampMicrosecondArray::from(vec![ticks])),
                TimeUnit::Nanosecond => panic!("unexpected narrowing to nanoseconds"),
            };
            assert_eq!(
                arrow::util::display::array_value_to_string(array.as_ref(), 0).unwrap(),
                rendered
            );
            // A consumer explicitly requesting nanoseconds must not receive
            // seconds, milliseconds or microseconds disguised as nanoseconds.
            assert!(timestamp_as_nanos(ticks, unit).is_err());
        }
    }

    #[test]
    fn date_trunc_column_preserves_seconds_and_charges_unit_literal() {
        use velorix_core::view_plan::validate_supported_constant_sql;

        let mut plan = validate_supported_constant_sql(
            "SELECT date_trunc('second', to_timestamp_seconds(10000000000))",
        )
        .unwrap();
        let program = &mut plan.rows[0][0];
        let TypedExprKindV1::Call { args, .. } = &mut program.root.kind else {
            panic!("expected DATE_TRUNC")
        };
        let TypedExprKindV1::Call { args, .. } = &mut args.last_mut().unwrap().kind else {
            panic!("expected timestamp constructor")
        };
        args[0].kind = TypedExprKindV1::Column {
            column_id: "ts".into(),
        };
        let projection = TimestampProjection::compile(program).unwrap().unwrap();
        assert_eq!(projection.unit(), TimeUnit::Second);
        let get = |id: &str| (id == "ts").then_some(RuntimeScalarValue::Int64(10_000_000_000));
        let size = |id: &str| (id == "ts").then_some(0);
        let mut bytes = "second".len();
        assert_eq!(
            projection.evaluate_with_string_budget(&get, &size, &mut bytes),
            Ok(Some(10_000_000_000))
        );
        assert_eq!(bytes, 0);
        assert!(projection
            .evaluate_with_string_budget(&get, &size, &mut bytes)
            .is_err());
        assert_eq!(
            projection.evaluate(&|_| Some(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Int64))),
            Ok(None)
        );
    }

    #[test]
    fn date_trunc_checks_overflow_after_truncating_in_input_units() {
        use velorix_core::view_plan::validate_supported_constant_sql;
        use BuiltinScalarFunctionV1 as F;

        let plan = validate_supported_constant_sql(
            "SELECT date_trunc('minute', date_trunc('second', to_timestamp_seconds(9223372037)))",
        )
        .unwrap();
        assert_eq!(
            evaluate_typed_expr(&plan.rows[0][0], &|_| None),
            Ok(RuntimeScalarValue::TimestampNanosecond(
                9_223_372_020_000_000_000
            ))
        );
        assert_eq!(
            truncate_ticks(F::DateTruncMillisecond, -1, TimeUnit::Microsecond),
            Ok(-1_000)
        );
        assert_eq!(
            truncate_ticks(F::DateTruncMicrosecond, -1, TimeUnit::Second),
            Ok(-1)
        );
        for unit in [TimeUnit::Nanosecond, TimeUnit::Microsecond] {
            assert!(truncate_ticks(F::DateTruncMinute, i64::MIN, unit).is_err());
            assert!(truncate_ticks(F::DateTruncDay, i64::MIN, unit).is_err());
        }
        assert!(truncate_ticks(F::DateTruncWeek, i64::MAX, TimeUnit::Second).is_err());
    }

    #[test]
    fn date_trunc_millisecond_and_microsecond_truncate_subseconds() {
        let ts = RuntimeScalarValue::TimestampNanosecond(1_234_567_890_123_456_789);
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::DateTruncMillisecond,
                std::slice::from_ref(&ts),
            ),
            Ok(RuntimeScalarValue::TimestampNanosecond(
                1_234_567_890_123_000_000
            ))
        );
        assert_eq!(
            evaluate_call(BuiltinScalarFunctionV1::DateTruncMicrosecond, &[ts]),
            Ok(RuntimeScalarValue::TimestampNanosecond(
                1_234_567_890_123_456_000
            ))
        );
    }

    #[test]
    fn to_timestamp_utf8_parses_rfc3339_offsets_and_subseconds() {
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::TimestampFromEpochSeconds,
                &[RuntimeScalarValue::Utf8("2020-09-08T12:00:00+00:00".into())]
            ),
            Ok(RuntimeScalarValue::TimestampNanosecond(
                1_599_566_400_000_000_000
            ))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::TimestampFromEpochSeconds,
                &[RuntimeScalarValue::Utf8(
                    "2020-09-08T14:00:12.123456+02:00".into()
                )]
            ),
            Ok(RuntimeScalarValue::TimestampNanosecond(
                1_599_566_412_123_456_000
            ))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::TimestampFromEpochSeconds,
                &[RuntimeScalarValue::Utf8("1970-01-01 00:00:01Z".into())]
            ),
            Ok(RuntimeScalarValue::TimestampNanosecond(1_000_000_000))
        );
        assert!(evaluate_call(
            BuiltinScalarFunctionV1::TimestampFromEpochSeconds,
            &[RuntimeScalarValue::Utf8("not-a-timestamp".into())]
        )
        .is_err());
    }

    #[test]
    fn string_concat_propagates_null_while_concat_ignores_null() {
        let null = RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8);
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::StringConcat,
                &[null.clone(), RuntimeScalarValue::Utf8("foo".into())]
            ),
            Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::StringConcat,
                &[RuntimeScalarValue::Utf8("foo".into()), null.clone()]
            ),
            Ok(RuntimeScalarValue::Null(RuntimeScalarTypeV1::Utf8))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::StringConcat,
                &[
                    RuntimeScalarValue::Utf8("foo".into()),
                    RuntimeScalarValue::Utf8("bar".into())
                ]
            ),
            Ok(RuntimeScalarValue::Utf8("foobar".into()))
        );
        assert_eq!(
            evaluate_call(
                BuiltinScalarFunctionV1::Concat,
                &[null, RuntimeScalarValue::Utf8("foo".into())]
            ),
            Ok(RuntimeScalarValue::Utf8("foo".into()))
        );
    }

    #[test]
    fn date_trunc_calendar_units_return_error_on_i64_nanos_overflow() {
        // 1677-09-22T00:00:00Z is representable in i64 nanoseconds, but
        // truncating to year/quarter/month/week overflows i64::MIN.
        let ts = RuntimeScalarValue::TimestampNanosecond(-9_223_356_800_000_000_000);
        for func in [
            BuiltinScalarFunctionV1::DateTruncYear,
            BuiltinScalarFunctionV1::DateTruncQuarter,
            BuiltinScalarFunctionV1::DateTruncMonth,
        ] {
            let err = evaluate_call(func, std::slice::from_ref(&ts)).unwrap_err();
            assert!(
                err.to_string().contains("overflow"),
                "{func:?} should report overflow, got {err}"
            );
        }
    }
}
