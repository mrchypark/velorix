//! Parallel typed expression IR (Phase 6).
//!
//! The legacy `SupportedProjectionExpr` stays frozen for persisted-plan
//! compatibility. New scalar expression families (string, temporal, float)
//! are admitted as a `TypedExprProgramV1`, which is type-checked at
//! admission, evaluated by the shared runtime evaluator, and versioned so
//! checkpoint payloads stay forward-compatible.

use crate::view_contract::stable_bytes_hash;
use serde::{Deserialize, Serialize};

pub const TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1: u16 = 1;

/// Canonical signed 128-bit integer with an explicit decimal-string JSON
/// encoding so persisted values are never at the mercy of JSON number
/// round-tripping.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(into = "String", try_from = "String")]
pub struct CanonicalI128V1(i128);

impl From<CanonicalI128V1> for String {
    fn from(value: CanonicalI128V1) -> Self {
        value.0.to_string()
    }
}

impl TryFrom<String> for CanonicalI128V1 {
    type Error = &'static str;
    fn try_from(text: String) -> Result<Self, Self::Error> {
        let value = text
            .parse::<i128>()
            .map_err(|_| "invalid signed 128-bit integer")?;
        if text != value.to_string() {
            return Err("noncanonical signed 128-bit integer");
        }
        Ok(Self(value))
    }
}
impl CanonicalI128V1 {
    pub fn new(value: i128) -> Self {
        Self(value)
    }

    pub fn value(self) -> i128 {
        self.0
    }
}

impl From<i128> for CanonicalI128V1 {
    fn from(value: i128) -> Self {
        Self(value)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TypedExprProgramV1 {
    pub encoding_version: u16,
    pub root: TypedExprNodeV1,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TypedExprNodeV1 {
    pub result_type: RuntimeScalarTypeV1,
    pub nullable: bool,
    pub kind: TypedExprKindV1,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TypedExprKindV1 {
    Column {
        column_id: String,
    },
    Literal {
        value: ScalarLiteralV1,
    },
    Call {
        function: BuiltinScalarFunctionV1,
        args: Vec<TypedExprNodeV1>,
    },
    /// Phase 8.4: deterministic built-in UDF invocation. The identity
    /// (namespace/name/version/implementation digest) is resolved against
    /// the compiled registry at admission and restore; unknown or
    /// mismatched identities fail closed.
    UdfCall {
        identity: BuiltinUdfIdentityV1,
        args: Vec<TypedExprNodeV1>,
    },
}

/// Identity of a compiled-in deterministic scalar UDF. The
/// `implementation_digest` is computed over the function definition at
/// build time and is part of the program identity, so a behavior change
/// invalidates stored checkpoints instead of silently changing replay.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BuiltinUdfIdentityV1 {
    pub namespace: String,
    pub name: String,
    pub semantic_version: u32,
    pub implementation_digest: String,
}

impl BuiltinUdfIdentityV1 {
    pub fn canonical_key(&self) -> String {
        format!(
            "{}/{}@v{}:{}",
            self.namespace, self.name, self.semantic_version, self.implementation_digest
        )
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeScalarTypeV1 {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    Decimal128 { precision: u8, scale: i8 },
    Utf8,
    Date32,
    TimestampNanosecond,
    Null,
}

impl RuntimeScalarTypeV1 {
    pub fn canonical_tag(&self) -> &'static str {
        match self {
            RuntimeScalarTypeV1::Null => "null",
            RuntimeScalarTypeV1::Boolean => "boolean",
            RuntimeScalarTypeV1::Int8 => "int8",
            RuntimeScalarTypeV1::Int16 => "int16",
            RuntimeScalarTypeV1::Int32 => "int32",
            RuntimeScalarTypeV1::Int64 => "int64",
            RuntimeScalarTypeV1::UInt8 => "uint8",
            RuntimeScalarTypeV1::UInt16 => "uint16",
            RuntimeScalarTypeV1::UInt32 => "uint32",
            RuntimeScalarTypeV1::UInt64 => "uint64",
            RuntimeScalarTypeV1::Float32 => "float32",
            RuntimeScalarTypeV1::Float64 => "float64",
            RuntimeScalarTypeV1::Decimal128 { .. } => "decimal128",
            RuntimeScalarTypeV1::Utf8 => "utf8",
            RuntimeScalarTypeV1::Date32 => "date32",
            RuntimeScalarTypeV1::TimestampNanosecond => "timestamp_nanosecond",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ScalarLiteralV1 {
    Null {
        data_type: RuntimeScalarTypeV1,
    },
    Boolean(bool),
    Int64(i64),
    Float64 {
        canonical_bits: u64,
    },
    Decimal128 {
        unscaled: CanonicalI128V1,
        precision: u8,
        scale: i8,
    },
    Utf8 {
        value: String,
    },
    Date32(i32),
    TimestampNanosecond(i64),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Float32 {
        canonical_bits: u32,
    },
}

/// Built-in deterministic scalar functions. New functions are appended only;
/// the variant order is part of the persisted program identity hash, so
/// reordering or renaming existing variants invalidates stored checkpoints.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BuiltinScalarFunctionV1 {
    /// String family: strict null propagation; LENGTH counts Unicode scalar
    /// values; no collation (binary comparison everywhere).
    Concat,
    Substring,
    Upper,
    Lower,
    Trim,
    Length,
    /// Temporal family (UTC Gregorian only).
    ExtractYear,
    ExtractMonth,
    ExtractDay,
    ExtractHour,
    ExtractMinute,
    ExtractSecond,
    #[serde(rename = "extract_quarter")]
    ExtractQuarter,
    #[serde(rename = "extract_day_of_year")]
    ExtractDayOfYear,
    #[serde(rename = "extract_day_of_week")]
    ExtractDayOfWeek,
    #[serde(rename = "extract_millisecond")]
    ExtractMillisecond,
    #[serde(rename = "extract_microsecond")]
    ExtractMicrosecond,
    #[serde(rename = "extract_nanosecond")]
    ExtractNanosecond,
    #[serde(rename = "extract_iso_day_of_week")]
    ExtractIsoDayOfWeek,
    #[serde(rename = "extract_week")]
    ExtractWeek,
    #[serde(rename = "extract_iso_year")]
    ExtractIsoYear,
    DateTruncDay,
    DateTruncHour,
    DateTruncMinute,
    DateTruncSecond,
    #[serde(rename = "date_trunc_millisecond")]
    DateTruncMillisecond,
    #[serde(rename = "date_trunc_microsecond")]
    DateTruncMicrosecond,
    #[serde(rename = "date_trunc_week")]
    DateTruncWeek,
    #[serde(rename = "date_trunc_month")]
    DateTruncMonth,
    #[serde(rename = "date_trunc_quarter")]
    DateTruncQuarter,
    #[serde(rename = "date_trunc_year")]
    DateTruncYear,
    /// Timestamp + fixed-duration interval (nanoseconds).
    TimestampAddNanoseconds,
    TimestampSubtractNanoseconds,
    /// Date + integer days.
    DateAddDays,
    /// Float family: finite-only arithmetic (NaN/Inf inputs and results
    /// fail closed; -0.0 results canonicalize to +0.0).
    AbsFloat64,
    CeilFloat64,
    FloorFloat64,
    RoundFloat64,
    GreatestFloat64,
    LeastFloat64,
    AddFloat64,
    SubtractFloat64,
    MultiplyFloat64,
    DivideFloat64,
    ModuloFloat64,
    /// Temporal difference in days (Int64). Returns (ts1 - ts2) / 86_400_000_000_000
    /// where ts values are nanoseconds. Avoids month-length complexity.
    AgeDays,
    JsonValid,
    JsonExtractString,
    TryCastFloat64,
    CoalesceFloat64,
    NullIfFloat64,
    NullIfUtf8,
    TimeBucketNanoseconds,
    CaseFloat64,
    CaseTimestampNanosecond,
    LessScalar,
    LessEqualScalar,
    GreaterScalar,
    GreaterEqualScalar,
    EqualScalar,
    NotEqualScalar,
    InListScalar,
    AndBoolean,
    OrBoolean,
    IsNullScalar,
    NotBoolean,
    SubtractInt64,
    EpochSeconds,
    FormatTime,
    GreatestTimestampNanosecond,
    LeastTimestampNanosecond,
    TryCastBoolean,
    /// Numeric epoch seconds (including fractional seconds) or text to nanoseconds.
    TimestampFromEpochSeconds,
    ScaleIntervalNanoseconds,
    /// Default SQL TIMESTAMP cast. Keep the node so a native-unit child
    /// is converted to checked nanoseconds before projection.
    CastTimestampNanosecond,
    CaseBoolean,
    Int32ToInt64,
    AddInt32,
    SubtractInt32,
    MultiplyInt32,
    DivideInt32,
    ModuloInt32,
    MultiplyInt64,
    DivideInt64,
    ModuloInt64,
    Int64ToUtf8,
    NullIfInt64,
    CoalesceInt64,
    CoalesceUtf8,
    CoalesceTimestampNanosecond,
    CoalesceBoolean,
    CoalesceDate32,
    CoalesceScalar,
    AddInt64,
    GreatestInt32,
    LeastInt32,
    GreatestInt64,
    LeastInt64,
    #[serde(rename = "ltrim")]
    LTrim,
    #[serde(rename = "rtrim")]
    RTrim,
    #[serde(rename = "bit_length")]
    BitLength,
    #[serde(rename = "octet_length")]
    OctetLength,
    #[serde(rename = "isnan")]
    IsNan,
    #[serde(rename = "iszero")]
    IsZero,
    #[serde(rename = "nanvl")]
    NanVl,
    #[serde(rename = "sqrt")]
    SqrtFloat64,
    #[serde(rename = "cbrt")]
    CbrtFloat64,
    #[serde(rename = "exp")]
    ExpFloat64,
    #[serde(rename = "ln")]
    LnFloat64,
    #[serde(rename = "log2")]
    Log2Float64,
    #[serde(rename = "log10")]
    Log10Float64,
    #[serde(rename = "trunc")]
    TruncFloat64,
    #[serde(rename = "signum")]
    SignumFloat64,
    #[serde(rename = "power")]
    PowerFloat64,
    #[serde(rename = "reverse")]
    Reverse,
    #[serde(rename = "chr")]
    Chr,
    #[serde(rename = "strpos")]
    StrPos,
    #[serde(rename = "sin")]
    SinFloat64,
    #[serde(rename = "cos")]
    CosFloat64,
    #[serde(rename = "tan")]
    TanFloat64,
    #[serde(rename = "asin")]
    AsinFloat64,
    #[serde(rename = "acos")]
    AcosFloat64,
    #[serde(rename = "atan")]
    AtanFloat64,
    #[serde(rename = "sinh")]
    SinhFloat64,
    #[serde(rename = "cosh")]
    CoshFloat64,
    #[serde(rename = "tanh")]
    TanhFloat64,
    #[serde(rename = "asinh")]
    AsinhFloat64,
    #[serde(rename = "acosh")]
    AcoshFloat64,
    #[serde(rename = "atanh")]
    AtanhFloat64,
    #[serde(rename = "atan2")]
    Atan2Float64,
    #[serde(rename = "pi")]
    PiFloat64,
    #[serde(rename = "degrees")]
    DegreesFloat64,
    #[serde(rename = "radians")]
    RadiansFloat64,
    #[serde(rename = "gcd")]
    GcdInt64,
    #[serde(rename = "lcm")]
    LcmInt64,
    #[serde(rename = "repeat")]
    Repeat,
    #[serde(rename = "lpad")]
    LPad,
    #[serde(rename = "rpad")]
    RPad,
    #[serde(rename = "split_part")]
    SplitPart,
    #[serde(rename = "left")]
    Left,
    #[serde(rename = "right")]
    Right,
    #[serde(rename = "starts_with")]
    StartsWith,
    #[serde(rename = "ends_with")]
    EndsWith,
    #[serde(rename = "contains")]
    Contains,
    #[serde(rename = "ascii")]
    Ascii,
    #[serde(rename = "replace")]
    Replace,
    #[serde(rename = "translate")]
    Translate,
    #[serde(rename = "initcap")]
    InitCap,
    #[serde(rename = "to_hex")]
    ToHex,
    #[serde(rename = "factorial")]
    FactorialInt64,
    #[serde(rename = "date_bin")]
    DateBinNanoseconds,
    #[serde(rename = "concat_ws")]
    ConcatWs,
    #[serde(rename = "log")]
    LogFloat64,
    #[serde(rename = "to_timestamp_seconds")]
    ToTimestampSeconds,
    #[serde(rename = "to_timestamp_millis")]
    ToTimestampMillis,
    #[serde(rename = "to_timestamp_micros")]
    ToTimestampMicros,
    #[serde(rename = "to_timestamp_nanos")]
    ToTimestampNanos,
    #[serde(rename = "make_date")]
    MakeDate,
    ToDate,
    /// SQL `||` string concatenation operator with strict NULL propagation
    /// (unlike `CONCAT(...)`, which ignores NULL arguments).
    #[serde(rename = "string_concat")]
    StringConcat,
    AbsInteger,
    RoundInteger,
    #[serde(rename = "levenshtein")]
    Levenshtein,
    /// DataFusion's width-preserving unary minus, not checked binary 0 - x.
    NegateInteger,
}

impl TypedExprProgramV1 {
    pub fn validate(&self) -> Result<(), TypedExprError> {
        if self.encoding_version != TYPED_EXPR_PROGRAM_SCHEMA_VERSION_V1 {
            return Err(TypedExprError::UnsupportedVersion {
                version: self.encoding_version,
            });
        }
        validate_typed_expr_node(&self.root)
    }

    /// Canonical identity hash over the fully typed program. Included in
    /// plan hashes so expression semantics changes invalidate restore.
    pub fn program_hash(&self) -> Result<String, TypedExprError> {
        self.validate()?;
        let canonical = serde_json::to_vec(self).map_err(|_| {
            TypedExprError::Invalid("typed expression program is not serializable".to_string())
        })?;
        Ok(stable_bytes_hash(&canonical))
    }
}

pub fn validate_typed_expr_node(node: &TypedExprNodeV1) -> Result<(), TypedExprError> {
    let mut pending = Vec::new();
    let mut current = Some(node);
    while let Some(node) = current {
        if node.result_type == RuntimeScalarTypeV1::Null && !node.nullable {
            return Err(TypedExprError::Invalid(
                "Null expressions must be nullable".to_string(),
            ));
        }
        match &node.kind {
            TypedExprKindV1::Column { column_id } => {
                if column_id.trim().is_empty() {
                    return Err(TypedExprError::Invalid(
                        "typed expression column id must be non-empty".to_string(),
                    ));
                }
            }
            TypedExprKindV1::Literal { value } => {
                validate_literal_type(value, node.result_type)?;
            }
            TypedExprKindV1::Call { function, args } => {
                validate_call_arity(*function, args)?;
                validate_call_argument_types(*function, args)?;
                let expected_result = builtin_call_result_type(*function, args);
                if node.result_type != expected_result {
                    return Err(TypedExprError::Invalid(format!(
                    "function {function:?} result type mismatch: expected {expected_result:?}, got {:?}",
                    node.result_type
                )));
                }
                let expected_nullable = match function {
                    BuiltinScalarFunctionV1::JsonExtractString
                    | BuiltinScalarFunctionV1::TryCastFloat64
                    | BuiltinScalarFunctionV1::TryCastBoolean
                    | BuiltinScalarFunctionV1::NullIfFloat64
                    | BuiltinScalarFunctionV1::NullIfInt64
                    | BuiltinScalarFunctionV1::NullIfUtf8 => Some(true),
                    BuiltinScalarFunctionV1::GreatestInt32
                    | BuiltinScalarFunctionV1::LeastInt32
                    | BuiltinScalarFunctionV1::GreatestInt64
                    | BuiltinScalarFunctionV1::LeastInt64 => Some(true),
                    BuiltinScalarFunctionV1::CoalesceFloat64
                    | BuiltinScalarFunctionV1::CoalesceUtf8
                    | BuiltinScalarFunctionV1::CoalesceTimestampNanosecond
                    | BuiltinScalarFunctionV1::CoalesceBoolean
                    | BuiltinScalarFunctionV1::CoalesceDate32
                    | BuiltinScalarFunctionV1::CoalesceScalar
                    | BuiltinScalarFunctionV1::CoalesceInt64 => {
                        Some(args.iter().all(|arg| arg.nullable))
                    }
                    BuiltinScalarFunctionV1::JsonValid
                    | BuiltinScalarFunctionV1::Substring
                    | BuiltinScalarFunctionV1::TimeBucketNanoseconds => {
                        Some(args.iter().any(|arg| arg.nullable))
                    }
                    _ => None,
                };
                if expected_nullable.is_some_and(|nullable| nullable != node.nullable) {
                    return Err(TypedExprError::Invalid(format!(
                        "function {function:?} result nullability mismatch"
                    )));
                }
                pending.push(args.iter());
            }
            TypedExprKindV1::UdfCall { identity, args } => {
                let Some((arity, argument_types, result_type)) = builtin_udf_spec(identity) else {
                    return Err(TypedExprError::Invalid(format!(
                        "unknown builtin UDF identity `{}`",
                        identity.canonical_key()
                    )));
                };
                if args.len() != arity {
                    return Err(TypedExprError::Invalid(format!(
                        "builtin UDF `{}` expects {arity} arguments, got {}",
                        identity.name,
                        args.len()
                    )));
                }
                for (argument, expected) in args.iter().zip(argument_types.iter()) {
                    if argument.result_type != *expected {
                        return Err(TypedExprError::Invalid(format!(
                            "builtin UDF `{}` argument type mismatch: expected {:?}, got {:?}",
                            identity.name, expected, argument.result_type
                        )));
                    }
                }
                if node.result_type != result_type {
                    return Err(TypedExprError::Invalid(format!(
                        "builtin UDF `{}` result type mismatch",
                        identity.name
                    )));
                }
                pending.push(args.iter());
            }
        }
        current = loop {
            match pending.last_mut() {
                Some(args) => match args.next() {
                    Some(next) => break Some(next),
                    None => {
                        pending.pop();
                    }
                },
                None => break None,
            }
        };
    }
    Ok(())
}

/// Compiled-in deterministic UDF registry (Phase 8.4). Each entry maps the
/// SQL name to a pinned identity whose implementation digest is computed
/// over the canonical definition below. New UDFs are appended only.
pub fn builtin_udf_identity_for_name(name: &str) -> Option<BuiltinUdfIdentityV1> {
    let name = name.to_ascii_lowercase();
    let (name, semantic_version, definition) = match name.as_str() {
        "vx_strlen" => (
            "vx_strlen",
            1,
            "fn vx_strlen(s: Utf8) -> Int64 { s.chars().count() as i64 }",
        ),
        "vx_sign" => ("vx_sign", 1, "fn vx_sign(v: Int64) -> Int64 { v.signum() }"),
        "vx_clamp" => (
            "vx_clamp",
            1,
            "fn vx_clamp(v: Int64, lo: Int64, hi: Int64) -> Int64 { v.clamp(lo, hi) }",
        ),
        _ => return None,
    };
    Some(BuiltinUdfIdentityV1 {
        namespace: "velorix".to_string(),
        name: name.to_string(),
        semantic_version,
        implementation_digest: stable_bytes_hash(definition.as_bytes()),
    })
}

/// Type specification for a compiled UDF identity: (arity, argument types,
/// result type). `None` means the identity is not in the compiled registry.
pub fn builtin_udf_spec(
    identity: &BuiltinUdfIdentityV1,
) -> Option<(usize, Vec<RuntimeScalarTypeV1>, RuntimeScalarTypeV1)> {
    let registered = builtin_udf_identity_for_name(&identity.name)?;
    if registered != *identity {
        return None;
    }
    match identity.name.as_str() {
        "vx_strlen" => Some((
            1,
            vec![RuntimeScalarTypeV1::Utf8],
            RuntimeScalarTypeV1::Int64,
        )),
        "vx_sign" => Some((
            1,
            vec![RuntimeScalarTypeV1::Int64],
            RuntimeScalarTypeV1::Int64,
        )),
        "vx_clamp" => Some((
            3,
            vec![
                RuntimeScalarTypeV1::Int64,
                RuntimeScalarTypeV1::Int64,
                RuntimeScalarTypeV1::Int64,
            ],
            RuntimeScalarTypeV1::Int64,
        )),
        _ => None,
    }
}

fn validate_literal_type(
    value: &ScalarLiteralV1,
    declared: RuntimeScalarTypeV1,
) -> Result<(), TypedExprError> {
    let literal_type = match value {
        ScalarLiteralV1::Null { data_type } => *data_type,
        ScalarLiteralV1::Boolean(_) => RuntimeScalarTypeV1::Boolean,
        ScalarLiteralV1::Int64(_) => RuntimeScalarTypeV1::Int64,
        ScalarLiteralV1::Int8(_) => RuntimeScalarTypeV1::Int8,
        ScalarLiteralV1::Int16(_) => RuntimeScalarTypeV1::Int16,
        ScalarLiteralV1::Int32(_) => RuntimeScalarTypeV1::Int32,
        ScalarLiteralV1::UInt8(_) => RuntimeScalarTypeV1::UInt8,
        ScalarLiteralV1::UInt16(_) => RuntimeScalarTypeV1::UInt16,
        ScalarLiteralV1::UInt32(_) => RuntimeScalarTypeV1::UInt32,
        ScalarLiteralV1::UInt64(_) => RuntimeScalarTypeV1::UInt64,
        ScalarLiteralV1::Float32 { .. } => RuntimeScalarTypeV1::Float32,
        ScalarLiteralV1::Float64 { .. } => RuntimeScalarTypeV1::Float64,
        ScalarLiteralV1::Decimal128 {
            precision, scale, ..
        } => RuntimeScalarTypeV1::Decimal128 {
            precision: *precision,
            scale: *scale,
        },
        ScalarLiteralV1::Utf8 { .. } => RuntimeScalarTypeV1::Utf8,
        ScalarLiteralV1::Date32(_) => RuntimeScalarTypeV1::Date32,
        ScalarLiteralV1::TimestampNanosecond(_) => RuntimeScalarTypeV1::TimestampNanosecond,
    };
    if literal_type != declared {
        return Err(TypedExprError::Invalid(format!(
            "typed expression literal type {:?} does not match declared {:?}",
            literal_type, declared
        )));
    }
    if let ScalarLiteralV1::Decimal128 {
        precision, scale, ..
    } = value
    {
        if *precision == 0 || *precision > 38 || *scale > *precision as i8 {
            return Err(TypedExprError::Invalid(
                "decimal literal precision/scale out of range".to_string(),
            ));
        }
    }
    Ok(())
}

pub(super) fn builtin_call_result_type(
    function: BuiltinScalarFunctionV1,
    args: &[TypedExprNodeV1],
) -> RuntimeScalarTypeV1 {
    use RuntimeScalarTypeV1::*;
    match function {
        BuiltinScalarFunctionV1::CoalesceScalar
        | BuiltinScalarFunctionV1::NegateInteger
        | BuiltinScalarFunctionV1::AbsInteger
        | BuiltinScalarFunctionV1::RoundInteger => args[0].result_type,
        BuiltinScalarFunctionV1::CoalesceUtf8 => Utf8,
        BuiltinScalarFunctionV1::CoalesceTimestampNanosecond => TimestampNanosecond,
        BuiltinScalarFunctionV1::CoalesceBoolean => Boolean,
        BuiltinScalarFunctionV1::CoalesceDate32 => Date32,
        BuiltinScalarFunctionV1::Concat
        | BuiltinScalarFunctionV1::StringConcat
        | BuiltinScalarFunctionV1::ConcatWs
        | BuiltinScalarFunctionV1::Int64ToUtf8
        | BuiltinScalarFunctionV1::JsonExtractString
        | BuiltinScalarFunctionV1::FormatTime
        | BuiltinScalarFunctionV1::Substring
        | BuiltinScalarFunctionV1::Upper
        | BuiltinScalarFunctionV1::Lower
        | BuiltinScalarFunctionV1::Trim
        | BuiltinScalarFunctionV1::LTrim
        | BuiltinScalarFunctionV1::RTrim
        | BuiltinScalarFunctionV1::Reverse
        | BuiltinScalarFunctionV1::Chr
        | BuiltinScalarFunctionV1::Repeat
        | BuiltinScalarFunctionV1::LPad
        | BuiltinScalarFunctionV1::RPad
        | BuiltinScalarFunctionV1::SplitPart
        | BuiltinScalarFunctionV1::Left
        | BuiltinScalarFunctionV1::Right
        | BuiltinScalarFunctionV1::Replace
        | BuiltinScalarFunctionV1::Translate
        | BuiltinScalarFunctionV1::InitCap
        | BuiltinScalarFunctionV1::ToHex
        | BuiltinScalarFunctionV1::NullIfUtf8 => Utf8,
        BuiltinScalarFunctionV1::Length
        | BuiltinScalarFunctionV1::BitLength
        | BuiltinScalarFunctionV1::OctetLength
        | BuiltinScalarFunctionV1::StrPos
        | BuiltinScalarFunctionV1::Levenshtein
        | BuiltinScalarFunctionV1::Ascii
        | BuiltinScalarFunctionV1::AddInt32
        | BuiltinScalarFunctionV1::SubtractInt32
        | BuiltinScalarFunctionV1::MultiplyInt32
        | BuiltinScalarFunctionV1::DivideInt32
        | BuiltinScalarFunctionV1::ModuloInt32
        | BuiltinScalarFunctionV1::GreatestInt32
        | BuiltinScalarFunctionV1::LeastInt32 => Int32,
        BuiltinScalarFunctionV1::Int32ToInt64 => Int64,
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
        | BuiltinScalarFunctionV1::ExtractIsoDayOfWeek
        | BuiltinScalarFunctionV1::ExtractWeek
        | BuiltinScalarFunctionV1::ExtractIsoYear => Int32,
        BuiltinScalarFunctionV1::ExtractNanosecond => Int64,
        BuiltinScalarFunctionV1::DateTruncDay
        | BuiltinScalarFunctionV1::TimeBucketNanoseconds
        | BuiltinScalarFunctionV1::DateBinNanoseconds
        | BuiltinScalarFunctionV1::ToTimestampSeconds
        | BuiltinScalarFunctionV1::ToTimestampMillis
        | BuiltinScalarFunctionV1::ToTimestampMicros
        | BuiltinScalarFunctionV1::ToTimestampNanos
        | BuiltinScalarFunctionV1::CaseTimestampNanosecond
        | BuiltinScalarFunctionV1::TimestampFromEpochSeconds
        | BuiltinScalarFunctionV1::CastTimestampNanosecond
        | BuiltinScalarFunctionV1::GreatestTimestampNanosecond
        | BuiltinScalarFunctionV1::LeastTimestampNanosecond
        | BuiltinScalarFunctionV1::DateTruncHour
        | BuiltinScalarFunctionV1::DateTruncMinute
        | BuiltinScalarFunctionV1::DateTruncSecond
        | BuiltinScalarFunctionV1::DateTruncMillisecond
        | BuiltinScalarFunctionV1::DateTruncMicrosecond
        | BuiltinScalarFunctionV1::DateTruncWeek
        | BuiltinScalarFunctionV1::DateTruncMonth
        | BuiltinScalarFunctionV1::DateTruncQuarter
        | BuiltinScalarFunctionV1::DateTruncYear => TimestampNanosecond,
        BuiltinScalarFunctionV1::TimestampAddNanoseconds
        | BuiltinScalarFunctionV1::TimestampSubtractNanoseconds => TimestampNanosecond,
        BuiltinScalarFunctionV1::DateAddDays
        | BuiltinScalarFunctionV1::MakeDate
        | BuiltinScalarFunctionV1::ToDate => Date32,
        BuiltinScalarFunctionV1::AbsFloat64
        | BuiltinScalarFunctionV1::CaseFloat64
        | BuiltinScalarFunctionV1::EpochSeconds
        | BuiltinScalarFunctionV1::TryCastFloat64
        | BuiltinScalarFunctionV1::CoalesceFloat64
        | BuiltinScalarFunctionV1::NullIfFloat64
        | BuiltinScalarFunctionV1::CeilFloat64
        | BuiltinScalarFunctionV1::FloorFloat64
        | BuiltinScalarFunctionV1::GreatestFloat64
        | BuiltinScalarFunctionV1::LeastFloat64
        | BuiltinScalarFunctionV1::NanVl
        | BuiltinScalarFunctionV1::PowerFloat64
        | BuiltinScalarFunctionV1::PiFloat64
        | BuiltinScalarFunctionV1::AddFloat64
        | BuiltinScalarFunctionV1::SubtractFloat64
        | BuiltinScalarFunctionV1::MultiplyFloat64
        | BuiltinScalarFunctionV1::DivideFloat64
        | BuiltinScalarFunctionV1::ModuloFloat64 => Float64,
        BuiltinScalarFunctionV1::RoundFloat64 => {
            if args.first().is_some_and(|arg| arg.result_type == Float32) {
                Float32
            } else {
                Float64
            }
        }
        BuiltinScalarFunctionV1::SqrtFloat64
        | BuiltinScalarFunctionV1::CbrtFloat64
        | BuiltinScalarFunctionV1::ExpFloat64
        | BuiltinScalarFunctionV1::LnFloat64
        | BuiltinScalarFunctionV1::Log2Float64
        | BuiltinScalarFunctionV1::Log10Float64
        | BuiltinScalarFunctionV1::LogFloat64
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
        | BuiltinScalarFunctionV1::Atan2Float64
        | BuiltinScalarFunctionV1::DegreesFloat64
        | BuiltinScalarFunctionV1::RadiansFloat64 => {
            // DataFusion 56 coerces both LOG operands to a common float width.
            if !args.is_empty() && args.iter().all(|arg| arg.result_type == Float32) {
                Float32
            } else {
                Float64
            }
        }
        BuiltinScalarFunctionV1::AgeDays
        | BuiltinScalarFunctionV1::NullIfInt64
        | BuiltinScalarFunctionV1::CoalesceInt64
        | BuiltinScalarFunctionV1::SubtractInt64
        | BuiltinScalarFunctionV1::MultiplyInt64
        | BuiltinScalarFunctionV1::DivideInt64
        | BuiltinScalarFunctionV1::ModuloInt64
        | BuiltinScalarFunctionV1::AddInt64
        | BuiltinScalarFunctionV1::ScaleIntervalNanoseconds
        | BuiltinScalarFunctionV1::GreatestInt64
        | BuiltinScalarFunctionV1::LeastInt64
        | BuiltinScalarFunctionV1::GcdInt64
        | BuiltinScalarFunctionV1::LcmInt64
        | BuiltinScalarFunctionV1::FactorialInt64 => Int64,
        BuiltinScalarFunctionV1::JsonValid
        | BuiltinScalarFunctionV1::TryCastBoolean
        | BuiltinScalarFunctionV1::CaseBoolean
        | BuiltinScalarFunctionV1::LessScalar
        | BuiltinScalarFunctionV1::LessEqualScalar
        | BuiltinScalarFunctionV1::GreaterScalar
        | BuiltinScalarFunctionV1::GreaterEqualScalar
        | BuiltinScalarFunctionV1::EqualScalar
        | BuiltinScalarFunctionV1::InListScalar
        | BuiltinScalarFunctionV1::NotEqualScalar
        | BuiltinScalarFunctionV1::AndBoolean
        | BuiltinScalarFunctionV1::OrBoolean
        | BuiltinScalarFunctionV1::IsNullScalar
        | BuiltinScalarFunctionV1::IsNan
        | BuiltinScalarFunctionV1::IsZero
        | BuiltinScalarFunctionV1::StartsWith
        | BuiltinScalarFunctionV1::EndsWith
        | BuiltinScalarFunctionV1::Contains
        | BuiltinScalarFunctionV1::NotBoolean => Boolean,
    }
}

pub(super) fn allowed_call_argument_types(
    function: BuiltinScalarFunctionV1,
    idx: usize,
    args: &[TypedExprNodeV1],
) -> &'static [RuntimeScalarTypeV1] {
    use RuntimeScalarTypeV1::*;
    match function {
        BuiltinScalarFunctionV1::Int32ToInt64
        | BuiltinScalarFunctionV1::AddInt32
        | BuiltinScalarFunctionV1::SubtractInt32
        | BuiltinScalarFunctionV1::MultiplyInt32
        | BuiltinScalarFunctionV1::DivideInt32
        | BuiltinScalarFunctionV1::ModuloInt32 => &[Int32],
        BuiltinScalarFunctionV1::GreatestInt32 | BuiltinScalarFunctionV1::LeastInt32 => &[Int32],
        BuiltinScalarFunctionV1::GreatestInt64
        | BuiltinScalarFunctionV1::LeastInt64
        | BuiltinScalarFunctionV1::GcdInt64
        | BuiltinScalarFunctionV1::LcmInt64
        | BuiltinScalarFunctionV1::FactorialInt64
        | BuiltinScalarFunctionV1::ToHex => &[Int64],
        BuiltinScalarFunctionV1::Int64ToUtf8 => &[Int32, Int64],
        BuiltinScalarFunctionV1::CaseBoolean => &[Boolean],
        BuiltinScalarFunctionV1::TryCastBoolean => &[Utf8, Boolean, Int64, Float64],
        BuiltinScalarFunctionV1::CastTimestampNanosecond => &[TimestampNanosecond],
        BuiltinScalarFunctionV1::ScaleIntervalNanoseconds => {
            if idx == 0 {
                &[Int64]
            } else {
                &[Int64, Float64]
            }
        }
        BuiltinScalarFunctionV1::CaseFloat64 => {
            if idx < args.len() - 1 && idx.is_multiple_of(2) {
                &[Boolean]
            } else {
                &[Float64, Int64]
            }
        }
        BuiltinScalarFunctionV1::CaseTimestampNanosecond => {
            if idx < args.len() - 1 && idx.is_multiple_of(2) {
                &[Boolean]
            } else {
                &[TimestampNanosecond]
            }
        }
        BuiltinScalarFunctionV1::LessScalar
        | BuiltinScalarFunctionV1::LessEqualScalar
        | BuiltinScalarFunctionV1::GreaterScalar
        | BuiltinScalarFunctionV1::GreaterEqualScalar
        | BuiltinScalarFunctionV1::EqualScalar
        | BuiltinScalarFunctionV1::InListScalar
        | BuiltinScalarFunctionV1::NotEqualScalar => &[
            Boolean,
            Utf8,
            Int8,
            Int16,
            Int32,
            Int64,
            UInt8,
            UInt16,
            UInt32,
            UInt64,
            Float32,
            Float64,
            TimestampNanosecond,
        ],
        BuiltinScalarFunctionV1::AndBoolean
        | BuiltinScalarFunctionV1::OrBoolean
        | BuiltinScalarFunctionV1::NotBoolean => &[Boolean],
        BuiltinScalarFunctionV1::IsNullScalar => &[
            Null,
            Boolean,
            Int8,
            Int16,
            Int32,
            Int64,
            UInt8,
            UInt16,
            UInt32,
            UInt64,
            Float32,
            Float64,
            Utf8,
            TimestampNanosecond,
            Date32,
        ],
        BuiltinScalarFunctionV1::CoalesceScalar => {
            &[Int8, Int16, Int32, UInt8, UInt16, UInt32, UInt64, Float32]
        }
        BuiltinScalarFunctionV1::SubtractInt64 => &[Int64, TimestampNanosecond],
        BuiltinScalarFunctionV1::AddInt64
        | BuiltinScalarFunctionV1::MultiplyInt64
        | BuiltinScalarFunctionV1::DivideInt64
        | BuiltinScalarFunctionV1::ModuloInt64 => &[Int64],
        BuiltinScalarFunctionV1::EpochSeconds => &[TimestampNanosecond, Date32],
        BuiltinScalarFunctionV1::GreatestTimestampNanosecond
        | BuiltinScalarFunctionV1::LeastTimestampNanosecond => &[TimestampNanosecond],
        BuiltinScalarFunctionV1::FormatTime => {
            if idx == 0 {
                &[TimestampNanosecond]
            } else {
                &[Utf8]
            }
        }
        BuiltinScalarFunctionV1::TimeBucketNanoseconds => match idx {
            0 => &[Int64],
            1 => &[TimestampNanosecond],
            _ => &[Utf8],
        },
        BuiltinScalarFunctionV1::DateBinNanoseconds => match idx {
            0 => &[Int64],
            _ => &[TimestampNanosecond],
        },
        BuiltinScalarFunctionV1::JsonValid | BuiltinScalarFunctionV1::JsonExtractString => &[Utf8],
        BuiltinScalarFunctionV1::NullIfInt64 | BuiltinScalarFunctionV1::CoalesceInt64 => &[Int64],
        BuiltinScalarFunctionV1::CoalesceUtf8 | BuiltinScalarFunctionV1::NullIfUtf8 => &[Utf8],
        BuiltinScalarFunctionV1::CoalesceTimestampNanosecond => &[TimestampNanosecond],
        BuiltinScalarFunctionV1::CoalesceBoolean => &[Boolean],
        BuiltinScalarFunctionV1::CoalesceDate32 => &[Date32],
        BuiltinScalarFunctionV1::TryCastFloat64 => &[Utf8, Int64, Float64],
        BuiltinScalarFunctionV1::CoalesceFloat64 | BuiltinScalarFunctionV1::NullIfFloat64 => {
            &[Float64, Int64]
        }
        BuiltinScalarFunctionV1::RoundFloat64 | BuiltinScalarFunctionV1::RoundInteger
            if idx == 1 =>
        {
            &[Int64]
        }
        BuiltinScalarFunctionV1::Concat
        | BuiltinScalarFunctionV1::StringConcat
        | BuiltinScalarFunctionV1::ConcatWs
        | BuiltinScalarFunctionV1::Trim
        | BuiltinScalarFunctionV1::LTrim
        | BuiltinScalarFunctionV1::RTrim => &[Utf8],
        BuiltinScalarFunctionV1::Substring => match idx {
            0 => &[Utf8],
            _ => &[Int64],
        },
        BuiltinScalarFunctionV1::Repeat => match idx {
            0 => &[Utf8],
            _ => &[Int64],
        },
        BuiltinScalarFunctionV1::LPad | BuiltinScalarFunctionV1::RPad => match idx {
            1 => &[Int64],
            _ => &[Utf8],
        },
        BuiltinScalarFunctionV1::SplitPart => match idx {
            2 => &[Int64],
            _ => &[Utf8],
        },
        BuiltinScalarFunctionV1::Upper
        | BuiltinScalarFunctionV1::Lower
        | BuiltinScalarFunctionV1::Length
        | BuiltinScalarFunctionV1::BitLength
        | BuiltinScalarFunctionV1::OctetLength
        | BuiltinScalarFunctionV1::Reverse
        | BuiltinScalarFunctionV1::StrPos
        | BuiltinScalarFunctionV1::Levenshtein
        | BuiltinScalarFunctionV1::StartsWith
        | BuiltinScalarFunctionV1::EndsWith
        | BuiltinScalarFunctionV1::Contains
        | BuiltinScalarFunctionV1::Ascii
        | BuiltinScalarFunctionV1::Replace
        | BuiltinScalarFunctionV1::Translate
        | BuiltinScalarFunctionV1::InitCap => &[Utf8],
        BuiltinScalarFunctionV1::Left | BuiltinScalarFunctionV1::Right => match idx {
            0 => &[Utf8],
            _ => &[Int64],
        },
        BuiltinScalarFunctionV1::Chr | BuiltinScalarFunctionV1::MakeDate => {
            &[Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64]
        }
        BuiltinScalarFunctionV1::ToDate => &[
            Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float32, Float64, Utf8,
        ],
        // An all-NULL expression such as COALESCE(NULL, NULL) folds to Arrow Null.
        BuiltinScalarFunctionV1::TimestampFromEpochSeconds => &[
            Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float32, Float64, Utf8, Null,
        ],
        BuiltinScalarFunctionV1::ToTimestampSeconds
        | BuiltinScalarFunctionV1::ToTimestampMillis
        | BuiltinScalarFunctionV1::ToTimestampMicros
        | BuiltinScalarFunctionV1::ToTimestampNanos => &[
            Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float32, Float64, Null,
        ],
        BuiltinScalarFunctionV1::IsNan | BuiltinScalarFunctionV1::IsZero => &[
            Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float32, Float64,
        ],
        BuiltinScalarFunctionV1::NanVl
        | BuiltinScalarFunctionV1::SqrtFloat64
        | BuiltinScalarFunctionV1::CbrtFloat64
        | BuiltinScalarFunctionV1::ExpFloat64
        | BuiltinScalarFunctionV1::LnFloat64
        | BuiltinScalarFunctionV1::Log2Float64
        | BuiltinScalarFunctionV1::Log10Float64
        | BuiltinScalarFunctionV1::LogFloat64
        | BuiltinScalarFunctionV1::TruncFloat64
        | BuiltinScalarFunctionV1::SignumFloat64
        | BuiltinScalarFunctionV1::PowerFloat64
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
        | BuiltinScalarFunctionV1::Atan2Float64
        | BuiltinScalarFunctionV1::PiFloat64
        | BuiltinScalarFunctionV1::DegreesFloat64
        | BuiltinScalarFunctionV1::RadiansFloat64 => &[Float32, Float64, Int64],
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
            if args.len() == 1 || idx == 1 {
                &[TimestampNanosecond, Date32]
            } else {
                &[Utf8]
            }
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
            if args.len() == 1 || idx == 1 {
                &[TimestampNanosecond, Date32]
            } else {
                &[Utf8]
            }
        }
        BuiltinScalarFunctionV1::TimestampAddNanoseconds
        | BuiltinScalarFunctionV1::TimestampSubtractNanoseconds => match idx {
            0 => &[TimestampNanosecond],
            _ => &[Int64],
        },
        BuiltinScalarFunctionV1::DateAddDays => match idx {
            0 => &[Date32],
            _ => &[Int64],
        },
        BuiltinScalarFunctionV1::AbsFloat64
        | BuiltinScalarFunctionV1::CeilFloat64
        | BuiltinScalarFunctionV1::FloorFloat64
        | BuiltinScalarFunctionV1::GreatestFloat64
        | BuiltinScalarFunctionV1::LeastFloat64 => &[Float64, Int64],
        BuiltinScalarFunctionV1::NegateInteger => &[Int32, Int64],
        BuiltinScalarFunctionV1::AbsInteger | BuiltinScalarFunctionV1::RoundInteger => {
            &[Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64]
        }
        BuiltinScalarFunctionV1::RoundFloat64 => &[Float32, Float64, Int64],
        BuiltinScalarFunctionV1::AddFloat64
        | BuiltinScalarFunctionV1::SubtractFloat64
        | BuiltinScalarFunctionV1::MultiplyFloat64
        | BuiltinScalarFunctionV1::DivideFloat64
        | BuiltinScalarFunctionV1::ModuloFloat64 => &[Float64, Int64],
        BuiltinScalarFunctionV1::AgeDays => &[Int64, TimestampNanosecond],
    }
}

fn validate_call_argument_types(
    function: BuiltinScalarFunctionV1,
    args: &[TypedExprNodeV1],
) -> Result<(), TypedExprError> {
    use RuntimeScalarTypeV1::*;
    for (idx, arg) in args.iter().enumerate() {
        let allowed = allowed_call_argument_types(function, idx, args);
        if !allowed.contains(&arg.result_type) {
            return Err(TypedExprError::Invalid(format!(
                "function {function:?} argument {idx} type mismatch: expected one of {allowed:?}, got {:?}",
                arg.result_type
            )));
        }
    }
    validate_temporal_unit_literal(function, args)?;
    if function == BuiltinScalarFunctionV1::CoalesceScalar
        && args
            .iter()
            .any(|arg| arg.result_type != args[0].result_type)
    {
        return Err(TypedExprError::Invalid(
            "COALESCE requires matching scalar types".into(),
        ));
    }
    if function == BuiltinScalarFunctionV1::SubtractInt64
        && args[0].result_type != args[1].result_type
    {
        return Err(TypedExprError::Invalid(
            "subtraction requires matching integer or timestamp operands".into(),
        ));
    }
    if function == BuiltinScalarFunctionV1::InListScalar
        && args
            .iter()
            .any(|arg| arg.result_type != args[0].result_type)
    {
        return Err(TypedExprError::Invalid(
            "IN list requires matching scalar types".into(),
        ));
    }
    if matches!(
        function,
        BuiltinScalarFunctionV1::LessScalar
            | BuiltinScalarFunctionV1::LessEqualScalar
            | BuiltinScalarFunctionV1::GreaterScalar
            | BuiltinScalarFunctionV1::GreaterEqualScalar
            | BuiltinScalarFunctionV1::EqualScalar
            | BuiltinScalarFunctionV1::NotEqualScalar
    ) && args[0].result_type != args[1].result_type
        && !args
            .iter()
            .all(|arg| matches!(arg.result_type, Int64 | Float64))
    {
        return Err(TypedExprError::Invalid(
            "comparison requires matching scalar types or numeric operands".into(),
        ));
    }
    if matches!(
        function,
        BuiltinScalarFunctionV1::CaseFloat64
            | BuiltinScalarFunctionV1::CaseTimestampNanosecond
            | BuiltinScalarFunctionV1::CaseBoolean
    ) && args.len() % 2 != 1
    {
        return Err(TypedExprError::Invalid(
            "CASE requires condition/result pairs and an ELSE value".into(),
        ));
    }
    if function == BuiltinScalarFunctionV1::FormatTime
        && !matches!(&args[1].kind,TypedExprKindV1::Literal {value:ScalarLiteralV1::Utf8 {value}} if value == "%H:%M:%S")
    {
        return Err(TypedExprError::Invalid(
            "STRFTIME currently supports literal %H:%M:%S only".into(),
        ));
    }
    if function == BuiltinScalarFunctionV1::TimeBucketNanoseconds {
        if !matches!(args[0].kind, TypedExprKindV1::Literal { value: ScalarLiteralV1::Int64(width) } if width > 0)
        {
            return Err(TypedExprError::Invalid(
                "TIME_BUCKET width must be a positive fixed-duration literal".into(),
            ));
        }
        if !matches!(&args[2].kind, TypedExprKindV1::Literal { value: ScalarLiteralV1::Utf8 { value } } if value == "UTC" || value == "Asia/Seoul")
        {
            return Err(TypedExprError::Invalid("TIME_BUCKET supports only literal UTC or Asia/Seoul alignment of naive UTC timestamps".into()));
        }
    }
    if matches!(
        function,
        BuiltinScalarFunctionV1::RoundFloat64 | BuiltinScalarFunctionV1::RoundInteger
    ) && args.len() == 2
        && !(function == BuiltinScalarFunctionV1::RoundInteger
            && matches!(
                args[1].kind,
                TypedExprKindV1::Column { .. }
                    | TypedExprKindV1::Call {
                        function: BuiltinScalarFunctionV1::Int32ToInt64,
                        ..
                    }
            ))
        && !matches!(args[1].kind, TypedExprKindV1::Literal { value: ScalarLiteralV1::Int64(digits) } if (-308..=308).contains(&digits))
        && !matches!(
            args[1].kind,
            TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Null {
                    data_type: RuntimeScalarTypeV1::Int64
                }
            }
        )
    {
        return Err(TypedExprError::Invalid(
            "ROUND digits must be a literal integer between -308 and 308".into(),
        ));
    }
    if function == BuiltinScalarFunctionV1::JsonExtractString {
        let TypedExprKindV1::Literal {
            value: ScalarLiteralV1::Utf8 { value },
        } = &args[1].kind
        else {
            return Err(TypedExprError::Invalid(
                "JSON path must be a literal $.field path".into(),
            ));
        };
        bounded_json_path(value)?;
    }
    Ok(())
}

/// Bounded object-member paths only; arrays, wildcards and recursive descent fail admission.
pub fn bounded_json_path(path: &str) -> Result<Vec<&str>, TypedExprError> {
    let parts: Vec<_> = path.strip_prefix("$.").unwrap_or("").split('.').collect();
    if path.len() > 256
        || parts.len() > 16
        || parts.iter().any(|part| {
            part.is_empty()
                || !part
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        })
    {
        return Err(TypedExprError::Invalid(
            "JSON path requires 1..=16 object fields in $.field notation (maximum 256 bytes)"
                .into(),
        ));
    }
    Ok(parts)
}

fn validate_temporal_unit_literal(
    function: BuiltinScalarFunctionV1,
    args: &[TypedExprNodeV1],
) -> Result<(), TypedExprError> {
    let expected = match function {
        BuiltinScalarFunctionV1::ExtractYear => "year",
        BuiltinScalarFunctionV1::ExtractMonth => "month",
        BuiltinScalarFunctionV1::ExtractDay => "day",
        BuiltinScalarFunctionV1::ExtractHour => "hour",
        BuiltinScalarFunctionV1::ExtractMinute => "minute",
        BuiltinScalarFunctionV1::ExtractSecond => "second",
        BuiltinScalarFunctionV1::ExtractQuarter => "quarter",
        BuiltinScalarFunctionV1::ExtractDayOfYear => "doy",
        BuiltinScalarFunctionV1::ExtractDayOfWeek => "dow",
        BuiltinScalarFunctionV1::ExtractMillisecond => "millisecond",
        BuiltinScalarFunctionV1::ExtractMicrosecond => "microsecond",
        BuiltinScalarFunctionV1::ExtractNanosecond => "nanosecond",
        BuiltinScalarFunctionV1::ExtractIsoDayOfWeek => "isodow",
        BuiltinScalarFunctionV1::ExtractWeek => "week",
        BuiltinScalarFunctionV1::ExtractIsoYear => "isoyear",
        BuiltinScalarFunctionV1::DateTruncDay => "day",
        BuiltinScalarFunctionV1::DateTruncHour => "hour",
        BuiltinScalarFunctionV1::DateTruncMinute => "minute",
        BuiltinScalarFunctionV1::DateTruncSecond => "second",
        BuiltinScalarFunctionV1::DateTruncMillisecond => "millisecond",
        BuiltinScalarFunctionV1::DateTruncMicrosecond => "microsecond",
        BuiltinScalarFunctionV1::DateTruncWeek => "week",
        BuiltinScalarFunctionV1::DateTruncMonth => "month",
        BuiltinScalarFunctionV1::DateTruncQuarter => "quarter",
        BuiltinScalarFunctionV1::DateTruncYear => "year",
        _ => return Ok(()),
    };
    if args.len() == 1 {
        return Ok(());
    }
    let Some(TypedExprNodeV1 {
        kind:
            TypedExprKindV1::Literal {
                value: ScalarLiteralV1::Utf8 { value },
            },
        ..
    }) = args.first()
    else {
        return Err(TypedExprError::Invalid(format!(
            "function {function:?} requires its first two-argument field/unit to be the normalized `{expected}` literal"
        )));
    };
    if !value.eq_ignore_ascii_case(expected) {
        return Err(TypedExprError::Invalid(format!(
            "function {function:?} field/unit literal must name `{expected}`, got `{value}`"
        )));
    }
    Ok(())
}

pub(super) fn validate_call_arity(
    function: BuiltinScalarFunctionV1,
    args: &[TypedExprNodeV1],
) -> Result<(), TypedExprError> {
    let expected = match function {
        BuiltinScalarFunctionV1::InListScalar => 2..=257,
        BuiltinScalarFunctionV1::CaseFloat64
        | BuiltinScalarFunctionV1::CaseTimestampNanosecond
        | BuiltinScalarFunctionV1::CaseBoolean => 3..=17,
        BuiltinScalarFunctionV1::LessScalar
        | BuiltinScalarFunctionV1::LessEqualScalar
        | BuiltinScalarFunctionV1::GreaterScalar
        | BuiltinScalarFunctionV1::GreaterEqualScalar
        | BuiltinScalarFunctionV1::EqualScalar
        | BuiltinScalarFunctionV1::NotEqualScalar
        | BuiltinScalarFunctionV1::AndBoolean
        | BuiltinScalarFunctionV1::OrBoolean
        | BuiltinScalarFunctionV1::SubtractInt64
        | BuiltinScalarFunctionV1::MultiplyInt64
        | BuiltinScalarFunctionV1::DivideInt64
        | BuiltinScalarFunctionV1::ModuloInt64
        | BuiltinScalarFunctionV1::AddInt32
        | BuiltinScalarFunctionV1::SubtractInt32
        | BuiltinScalarFunctionV1::MultiplyInt32
        | BuiltinScalarFunctionV1::DivideInt32
        | BuiltinScalarFunctionV1::ModuloInt32
        | BuiltinScalarFunctionV1::AddInt64
        | BuiltinScalarFunctionV1::FormatTime => 2..=2,
        BuiltinScalarFunctionV1::GreatestInt32
        | BuiltinScalarFunctionV1::LeastInt32
        | BuiltinScalarFunctionV1::GreatestInt64
        | BuiltinScalarFunctionV1::LeastInt64 => 2..=8,
        BuiltinScalarFunctionV1::NullIfInt64 | BuiltinScalarFunctionV1::NullIfUtf8 => 2..=2,
        BuiltinScalarFunctionV1::IsNullScalar
        | BuiltinScalarFunctionV1::Int32ToInt64
        | BuiltinScalarFunctionV1::Int64ToUtf8
        | BuiltinScalarFunctionV1::TryCastBoolean
        | BuiltinScalarFunctionV1::TimestampFromEpochSeconds
        | BuiltinScalarFunctionV1::CastTimestampNanosecond
        | BuiltinScalarFunctionV1::NotBoolean
        | BuiltinScalarFunctionV1::EpochSeconds => 1..=1,
        BuiltinScalarFunctionV1::GreatestTimestampNanosecond
        | BuiltinScalarFunctionV1::LeastTimestampNanosecond => 2..=8,
        BuiltinScalarFunctionV1::TimeBucketNanoseconds | BuiltinScalarFunctionV1::MakeDate => 3..=3,
        BuiltinScalarFunctionV1::DateBinNanoseconds => 2..=3,
        BuiltinScalarFunctionV1::ToTimestampSeconds
        | BuiltinScalarFunctionV1::ToTimestampMillis
        | BuiltinScalarFunctionV1::ToTimestampMicros
        | BuiltinScalarFunctionV1::ToTimestampNanos
        | BuiltinScalarFunctionV1::ToDate => 1..=1,
        BuiltinScalarFunctionV1::JsonValid | BuiltinScalarFunctionV1::TryCastFloat64 => 1..=1,
        BuiltinScalarFunctionV1::JsonExtractString | BuiltinScalarFunctionV1::NullIfFloat64 => {
            2..=2
        }
        BuiltinScalarFunctionV1::CoalesceFloat64
        | BuiltinScalarFunctionV1::CoalesceScalar
        | BuiltinScalarFunctionV1::CoalesceInt64
        | BuiltinScalarFunctionV1::CoalesceUtf8
        | BuiltinScalarFunctionV1::CoalesceTimestampNanosecond
        | BuiltinScalarFunctionV1::CoalesceBoolean
        | BuiltinScalarFunctionV1::CoalesceDate32 => 2..=8,
        BuiltinScalarFunctionV1::RoundFloat64 | BuiltinScalarFunctionV1::RoundInteger => 1..=2,
        BuiltinScalarFunctionV1::Concat => 1..=8,
        BuiltinScalarFunctionV1::StringConcat => 2..=2,
        BuiltinScalarFunctionV1::ConcatWs => 2..=8,
        BuiltinScalarFunctionV1::LogFloat64 => 1..=2,
        BuiltinScalarFunctionV1::Substring => 2..=3,
        BuiltinScalarFunctionV1::Trim
        | BuiltinScalarFunctionV1::LTrim
        | BuiltinScalarFunctionV1::RTrim => 1..=2,
        BuiltinScalarFunctionV1::Upper | BuiltinScalarFunctionV1::Lower => 1..=1,
        BuiltinScalarFunctionV1::Length
        | BuiltinScalarFunctionV1::BitLength
        | BuiltinScalarFunctionV1::OctetLength
        | BuiltinScalarFunctionV1::Reverse
        | BuiltinScalarFunctionV1::Chr
        | BuiltinScalarFunctionV1::IsNan
        | BuiltinScalarFunctionV1::IsZero
        | BuiltinScalarFunctionV1::SqrtFloat64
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
        | BuiltinScalarFunctionV1::RadiansFloat64
        | BuiltinScalarFunctionV1::Ascii
        | BuiltinScalarFunctionV1::InitCap
        | BuiltinScalarFunctionV1::ToHex
        | BuiltinScalarFunctionV1::FactorialInt64 => 1..=1,
        BuiltinScalarFunctionV1::PiFloat64 => 0..=0,
        BuiltinScalarFunctionV1::NanVl
        | BuiltinScalarFunctionV1::PowerFloat64
        | BuiltinScalarFunctionV1::Atan2Float64
        | BuiltinScalarFunctionV1::GcdInt64
        | BuiltinScalarFunctionV1::LcmInt64
        | BuiltinScalarFunctionV1::Repeat
        | BuiltinScalarFunctionV1::Left
        | BuiltinScalarFunctionV1::Right
        | BuiltinScalarFunctionV1::StartsWith
        | BuiltinScalarFunctionV1::EndsWith
        | BuiltinScalarFunctionV1::Contains
        | BuiltinScalarFunctionV1::StrPos
        | BuiltinScalarFunctionV1::Levenshtein => 2..=2,
        BuiltinScalarFunctionV1::LPad | BuiltinScalarFunctionV1::RPad => 2..=3,
        BuiltinScalarFunctionV1::SplitPart
        | BuiltinScalarFunctionV1::Replace
        | BuiltinScalarFunctionV1::Translate => 3..=3,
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
        | BuiltinScalarFunctionV1::ExtractIsoYear
        | BuiltinScalarFunctionV1::DateTruncDay
        | BuiltinScalarFunctionV1::DateTruncHour
        | BuiltinScalarFunctionV1::DateTruncMinute
        | BuiltinScalarFunctionV1::DateTruncSecond
        | BuiltinScalarFunctionV1::DateTruncMillisecond
        | BuiltinScalarFunctionV1::DateTruncMicrosecond
        | BuiltinScalarFunctionV1::DateTruncWeek
        | BuiltinScalarFunctionV1::DateTruncMonth
        | BuiltinScalarFunctionV1::DateTruncQuarter
        | BuiltinScalarFunctionV1::DateTruncYear => 1..=2,
        BuiltinScalarFunctionV1::TimestampAddNanoseconds
        | BuiltinScalarFunctionV1::ScaleIntervalNanoseconds
        | BuiltinScalarFunctionV1::TimestampSubtractNanoseconds => 2..=2,
        BuiltinScalarFunctionV1::DateAddDays => 2..=2,
        BuiltinScalarFunctionV1::AbsInteger
        | BuiltinScalarFunctionV1::NegateInteger
        | BuiltinScalarFunctionV1::AbsFloat64
        | BuiltinScalarFunctionV1::CeilFloat64
        | BuiltinScalarFunctionV1::FloorFloat64 => 1..=1,
        BuiltinScalarFunctionV1::GreatestFloat64 | BuiltinScalarFunctionV1::LeastFloat64 => 2..=8,
        BuiltinScalarFunctionV1::AddFloat64
        | BuiltinScalarFunctionV1::SubtractFloat64
        | BuiltinScalarFunctionV1::MultiplyFloat64
        | BuiltinScalarFunctionV1::DivideFloat64
        | BuiltinScalarFunctionV1::ModuloFloat64 => 2..=2,
        BuiltinScalarFunctionV1::AgeDays => 2..=2,
    };
    if !expected.contains(&args.len()) {
        return Err(TypedExprError::Invalid(format!(
            "function {function:?} expects {expected:?} arguments, got {}",
            args.len()
        )));
    }
    Ok(())
}

#[derive(Debug, Error, Eq, PartialEq)]
pub enum TypedExprError {
    #[error("unsupported typed expression program version {version}")]
    UnsupportedVersion { version: u16 },
    #[error("invalid typed expression program: {0}")]
    Invalid(String),
}

use thiserror::Error;
