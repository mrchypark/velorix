//! Closed, bounded scalar expressions for the source-free DF56 projection.
//! This is a pre-folding syntax gate, not type inference or an evaluator.

use super::{source_free_reserved_name, validate_aggregate_modifiers};
use sqlparser::ast::{
    CastKind, DataType, DateTimeField, Expr, ExtractSyntax, FunctionArg, FunctionArgExpr,
    FunctionArguments, Select, SelectItem, TimezoneInfo, UnaryOperator, Value,
};

// The caller checks query/select clauses, the shared expression budget and
// output binding. Every item must independently match a complete expression: a safe
// sibling must never authorize an arbitrary expression on the private seed.
pub(super) fn bounded_scalar_projection(select: &Select) -> bool {
    // SIMILAR TO and the regexp functions share a single compilation budget.
    const MAX_PATTERNS: usize = 16;
    let mut patterns = 0;
    select.from.is_empty()
        && !select.projection.is_empty()
        && select.projection.len() <= crate::view_contract::MAX_RELATION_COLUMNS
        && select.projection.iter().all(|item| {
            let expr = match item {
                SelectItem::UnnamedExpr(expr) => expr,
                SelectItem::ExprWithAlias { expr, alias }
                    if !alias.value.trim().is_empty()
                        && alias.value.len() <= 256
                        && !source_free_reserved_name(&alias.value) =>
                {
                    expr
                }
                _ => return false,
            };
            let bounded = if let Expr::SimilarTo {
                expr,
                pattern,
                escape_char,
                ..
            } = expr
            {
                patterns += 1;
                escape_char.is_none() && bounded_similar_to(expr, pattern)
            } else {
                bounded_call(expr, &mut patterns)
            };
            bounded && patterns <= MAX_PATTERNS
        })
}

// Do not unwrap casts or skip validation of either operand on NULL. DF56
// handles negation, SQL wildcards and literal . ^ $ without a regex rewrite.
fn bounded_similar_to(subject: &Expr, pattern: &Expr) -> bool {
    let (Expr::Value(subject), Expr::Value(pattern)) = (subject, pattern) else {
        return false;
    };
    let subject_ok = match &subject.value {
        Value::Null => true,
        Value::SingleQuotedString(s) => s.len() <= 4096 && !s.contains('\0'),
        _ => false,
    };
    subject_ok
        && match &pattern.value {
            Value::Null => true,
            Value::SingleQuotedString(s) => {
                s.len() <= 128
                    && !s.contains(['\0', '\\', '(', ')', '[', ']', '{', '}', '*', '+', '?', '|'])
            }
            _ => false,
        }
}

// Check nested calls just as strictly as their enclosing expression.
fn plain_call(expr: &Expr) -> Option<(&str, &[FunctionArg])> {
    let Expr::Function(call) = expr else {
        return None;
    };
    let [part] = call.name.0.as_slice() else {
        return None;
    };
    let (Some(name), FunctionArguments::List(args)) = (part.as_ident(), &call.args) else {
        return None;
    };
    if name.quote_style.is_some() || validate_aggregate_modifiers(call, args, false).is_err() {
        return None;
    }
    Some((&name.value, &args.args))
}

fn binary_args(args: &[FunctionArg]) -> Option<(&Expr, &Expr)> {
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(left)), FunctionArg::Unnamed(FunctionArgExpr::Expr(right))] =
        args
    else {
        return None;
    };
    Some((left, right))
}

fn bounded_call(expr: &Expr, patterns: &mut usize) -> bool {
    if let Expr::Extract {
        field,
        syntax: ExtractSyntax::From,
        expr,
    } = expr
    {
        let allowed = match field {
            DateTimeField::Hour
            | DateTimeField::Minute
            | DateTimeField::Second
            | DateTimeField::Millisecond
            | DateTimeField::Microsecond
            | DateTimeField::Nanosecond
            | DateTimeField::Epoch => true,
            // sqlparser retains DF56's microsecond abbreviation as a custom field.
            DateTimeField::Custom(id) => {
                id.quote_style.is_none() && id.value.eq_ignore_ascii_case("us")
            }
            _ => false,
        };
        return allowed && arrow_time_literal(expr);
    }
    let Some((name, args)) = plain_call(expr) else {
        return false;
    };
    let name = name.to_ascii_lowercase();
    use RegexpArg::*;
    let signature: &[RegexpArg] = match name.as_str() {
        "regexp_count" => &[Subject, Pattern, Position, Flags],
        "regexp_instr" => &[Subject, Pattern, Position, Position, Flags, Subexpression],
        "regexp_like" => &[Subject, Pattern, Flags],
        _ => &[],
    };
    if !signature.is_empty() {
        *patterns += 1;
        return (2..=signature.len()).contains(&args.len())
            && args.iter().zip(signature).all(|(arg, ty)| ty.accepts(arg));
    }
    let Some((left, right)) = binary_args(args) else {
        return false;
    };
    match name.as_str() {
        "find_in_set" => text_literal(left).is_some() && text_literal(right).is_some(),
        "date_part" => matches!(text_literal(left), Some(Value::SingleQuotedString(unit))
            if (date_part_unit(unit) && temporal_literal(right))
                || (time_part_unit(unit) && arrow_time_literal(right))),
        "trunc" => numeric_literal(left) && bounded_scale(right),
        _ => false,
    }
}

enum RegexpArg {
    Subject,
    Pattern,
    Position,
    Flags,
    Subexpression,
}

impl RegexpArg {
    fn accepts(&self, arg: &FunctionArg) -> bool {
        let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg else {
            return false;
        };
        // Bound the magnitude, not the starting index against the subject.
        // DF56 distinguishes past-end, zero and negative positions (and N)
        // from NULL. Keep the signed SQL intact for its one-based diagnostics.
        if let Some(raw) = unsigned_number(expr) {
            let limit = match self {
                Self::Position => 4096,
                Self::Subexpression if matches!(expr, Expr::Value(_)) => 8,
                _ => return false,
            };
            return raw.len() <= 4
                && raw.bytes().all(|b| b.is_ascii_digit())
                && raw.parse::<u16>().is_ok_and(|n| n <= limit);
        }
        let Expr::Value(value) = expr else {
            return false;
        };
        match &value.value {
            // A NULL never exempts any of the other arguments from validation.
            Value::Null => true,
            Value::SingleQuotedString(s) | Value::EscapedStringLiteral(s) => match self {
                // Iterating all matches (including zero-width ones) can rescan
                // the suffix, so use a tighter byte limit than SIMILAR TO.
                Self::Subject => s.len() <= 1024 && !s.contains('\0'),
                Self::Pattern => bounded_regexp_pattern(s),
                // No injected group syntax. DF56 owns the flag semantics,
                // including empty flags, unsupported global and unknown flags.
                Self::Flags => s.len() <= 3 && s.bytes().all(|b| b.is_ascii_alphabetic()),
                _ => false,
            },
            _ => false,
        }
    }
}

// Bound compilation *before* DF56 folds constants. A short pattern alone
// doesn't bound counted repetitions (e.g. a{5}{5}...). Count syntax bytes
// conservatively, even inside escapes/classes. Don't compile or normalize
// here: DF56 distinguishes malformed patterns from NULL short-circuits.
fn bounded_regexp_pattern(pattern: &str) -> bool {
    pattern.len() <= 128
        && !pattern.contains(['\0', '{', '}'])
        && !pattern.contains("(?")
        && pattern.matches('(').count() <= 8
        && pattern.matches(['*', '+', '?']).count() <= 4
        && pattern.matches(['[', '\\', '|']).count() <= 4
}

// Only a single ordinary cast of a literal. No width, format, expression
// cast, nested cast or Arrow type descriptor can reach the optimizer.
fn text_literal(expr: &Expr) -> Option<&Value> {
    let literal = match expr {
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr,
            data_type: DataType::String(None) | DataType::Varchar(None),
            format: None,
        } => expr.as_ref(),
        other => other,
    };
    let Expr::Value(value) = literal else {
        return None;
    };
    match &value.value {
        Value::Null => Some(&value.value),
        Value::SingleQuotedString(s) if s.len() <= 4096 && !s.contains('\0') => Some(&value.value),
        _ => None,
    }
}

fn date_part_unit(unit: &str) -> bool {
    // Calendar and wall-clock fields only. Never infer a session offset.
    const UNITS: &[&str] = &[
        "year",
        "years",
        "y",
        "yr",
        "yrs",
        "yearofweek",
        "quarter",
        "quarters",
        "qtr",
        "month",
        "months",
        "mon",
        "mons",
        "week",
        "weeks",
        "w",
        "day",
        "days",
        "d",
        "dayofweek",
        "dow",
        "dayofweek_iso",
        "dow_iso",
        "doy",
        "dayofyear",
        "hour",
        "hours",
        "h",
        "hr",
        "hrs",
        "minute",
        "minutes",
        "m",
        "min",
        "mins",
        "second",
        "seconds",
        "s",
        "sec",
        "secs",
    ];
    UNITS.iter().any(|name| unit.eq_ignore_ascii_case(name))
}

fn typed_literal(expr: &Expr) -> Option<(&DataType, &Value)> {
    match expr {
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr,
            data_type,
            format: None,
        } => {
            let Expr::Value(value) = expr.as_ref() else {
                return None;
            };
            Some((data_type, &value.value))
        }
        Expr::TypedString(typed) => Some((&typed.data_type, &typed.value.value)),
        _ => None,
    }
}

fn time_part_unit(unit: &str) -> bool {
    matches!(
        unit.to_ascii_lowercase().as_str(),
        "hour" | "minute" | "second" | "millisecond" | "microsecond" | "nanosecond" | "epoch"
    )
}

// Time is an intermediate physical type only. Leave conversion, fractional
// precision and extraction to DataFusion; never expose a standalone time cast.
fn arrow_time_literal(expr: &Expr) -> bool {
    let Some((name, args)) = plain_call(expr) else {
        return false;
    };
    let Some((input, Expr::Value(target))) = binary_args(args) else {
        return false;
    };
    let Value::SingleQuotedString(ty) = &target.value else {
        return false;
    };
    if !name.eq_ignore_ascii_case("arrow_cast")
        || !matches!(
            ty.as_str(),
            "Time32(Second)" | "Time32(Millisecond)" | "Time64(Microsecond)" | "Time64(Nanosecond)"
        )
    {
        return false;
    }
    let Some((DataType::Time(None, TimezoneInfo::None), value)) = typed_literal(input) else {
        return false;
    };
    let Value::SingleQuotedString(text) = value else {
        return matches!(value, Value::Null);
    };
    // Exactly HH:MM:SS[.fffffffff], with 1–9 fractional digits if present.
    let bytes = text.as_bytes();
    let pair = |digits: &[u8], max: &[u8]| digits.iter().all(u8::is_ascii_digit) && digits <= max;
    (8..=18).contains(&bytes.len())
        && bytes[2] == b':'
        && bytes[5] == b':'
        && pair(&bytes[..2], b"23")
        && pair(&bytes[3..5], b"59")
        && pair(&bytes[6..8], b"59")
        && (bytes.len() == 8
            || (bytes.len() >= 10 && bytes[8] == b'.' && bytes[9..].iter().all(u8::is_ascii_digit)))
}

fn temporal_literal(expr: &Expr) -> bool {
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType as ArrowType, TimeUnit};

    let Some((ty, value)) = typed_literal(expr) else {
        return false;
    };
    let target = match ty {
        DataType::Date => ArrowType::Date32,
        DataType::Timestamp(None, TimezoneInfo::None) => {
            ArrowType::Timestamp(TimeUnit::Nanosecond, None)
        }
        _ => return false,
    };
    let Value::SingleQuotedString(text) = value else {
        return matches!(value, Value::Null);
    };
    // A zone-free target alone does not exclude an offset in the source.
    // Check the spelling before Arrow checks the calendar and ns range.
    let bytes = text.as_bytes();
    let pattern = if target == ArrowType::Date32 {
        if bytes.len() != 10 {
            return false;
        }
        "dddd-dd-dd"
    } else {
        if !(19..=29).contains(&bytes.len())
            || !matches!(bytes[10], b' ' | b'T')
            || &bytes[17..19] >= b"60".as_slice()
            || (bytes.len() > 19
                && (bytes.len() == 20
                    || bytes[19] != b'.'
                    || !bytes[20..].iter().all(u8::is_ascii_digit)))
        {
            return false;
        }
        "dddd-dd-dd?dd:dd:dd"
    };
    pattern.bytes().zip(bytes).all(|(p, &b)| match p {
        b'd' => b.is_ascii_digit(),
        b'?' => true,
        _ => b == p,
    }) && arrow::compute::cast(&StringArray::from(vec![text.as_str()]), &target)
        .is_ok_and(|array| array.null_count() == 0)
}

fn unsigned_number(expr: &Expr) -> Option<&str> {
    let literal = match expr {
        Expr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr,
        } => expr.as_ref(),
        other => other,
    };
    let Expr::Value(value) = literal else {
        return None;
    };
    match &value.value {
        Value::Number(raw, false) => Some(raw),
        _ => None,
    }
}

// Restrict both the magnitude and the decimal shift before constant folding.
// Fixed-point spelling excludes exponent overflow, NaN and infinity.
fn numeric_literal(expr: &Expr) -> bool {
    let Some(raw) = unsigned_number(expr) else {
        return false;
    };
    let (whole, fraction) = raw.split_once('.').unwrap_or((raw, ""));
    !whole.is_empty()
        && whole.len() + fraction.len() <= 15
        && whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
}

fn bounded_scale(expr: &Expr) -> bool {
    unsigned_number(expr).is_some_and(|s| s.len() <= 2 && s.parse::<u8>().is_ok_and(|n| n <= 15))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::view_plan::{parse_single_query, source_free_df_projection_sql};
    use sqlparser::ast::SetExpr;

    fn approved(sql: &str) -> bool {
        let query = parse_single_query(sql).expect("test SQL must parse");
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT");
        };
        bounded_scalar_projection(select)
    }

    #[test]
    fn closed_calls_can_share_a_projection() {
        for sql in [
            "SELECT find_in_set('🔥'::string, 'a,🔥,b'::string), FIND_IN_SET(NULL, '') AS n",
            "SELECT find_in_set(CAST('a' AS VARCHAR), NULL::string)",
            "SELECT date_part('DAYOFWEEK_ISO'::string, '2000-01-01'::date)",
            "SELECT date_part('sec'::string, '2000-01-01 12:30:45'::timestamp)",
            "SELECT date_part('year', NULL::timestamp), date_part('day', DATE '2024-02-29')",
            "SELECT date_part('second', TIMESTAMP '2024-01-01 12:30:45.123456789')",
            "SELECT trunc(4.267, 3), trunc(-1.1231, 6), trunc(12345.678, -3)",
            "SELECT trunc(9, 0) AS n, date_part('year', CAST('2024-01-01' AS DATE)), find_in_set('a', 'b,a')",
        ] {
            assert!(approved(sql), "{sql}");
        }
    }

    #[test]
    fn regexp_literals_keep_df56_calls_and_argument_order() {
        for projection in [
            "regexp_count('😀', '', 2), regexp_count('abc', 'x*', 4)",
            "regexp_count('ABCABC', 'Abc', 1, 'i'), regexp_count(NULL, NULL, NULL, NULL)",
            "regexp_instr('abc', ''), regexp_instr('', ''), regexp_instr('abc', '', 4), \
             regexp_instr('abc', '', 5), regexp_instr('😀', '', 1, 2), \
             regexp_instr('abc', 'x*', 4), regexp_instr(NULL, '')",
            "regexp_instr('abc def abc def', '(abc) (def)', 1, 2, 'i', 2) AS pos",
            "regexp_instr('abc', '(b)', 1, 1, '', NULL), regexp_instr(NULL, NULL)",
            "regexp_like('fooBarbeQuebaz', '(bar).*(que)', 'is')",
            "regexp_like('foobarbequebaz', '^.*(barbequ[0-9]*e).*$', 'm')",
            r"regexp_like('aaa-555', '.*-(\d*)'), regexp_like('abc', '', '')",
            "regexp_like(NULL, 'a(b'), regexp_like('abc', NULL), trunc(1, 0)",
        ] {
            let sql = format!("SELECT {projection}");
            assert_eq!(source_free_df_projection_sql(&sql).unwrap(), projection);
        }
        assert!(approved(r"SELECT REGEXP_LIKE(E'a\nb', '^b', 'm')"));
    }

    #[test]
    fn regexp_bounded_errors_are_left_to_the_native_compiler() {
        // Passing the syntax gate is not a successful evaluation. DF56 must
        // see the original arguments to produce its own diagnostics.
        for projection in [
            "regexp_like('abc', 'a(b')",
            "regexp_like('abc', 'a(b', 'm')",
            "regexp_count('abc', 'a', -3)",
            "regexp_instr('abc', 'a', 0)",
            "regexp_instr('abc', 'a', 1, 0)",
            "regexp_count('abc', 'a', 1, 'g')",
            "regexp_instr('abc', 'a', 1, 1, 'z')",
        ] {
            let sql = format!("SELECT {projection}");
            assert_eq!(source_free_df_projection_sql(&sql).unwrap(), projection);
        }
    }

    #[test]
    fn regexp_arguments_are_typed_positional_literals_even_after_null() {
        for sql in [
            "SELECT regexp_like('a')",
            "SELECT regexp_like('a', 'a', 'i', NULL)",
            "SELECT regexp_count('a', 'a', 1, '', 1)",
            "SELECT regexp_instr('a', 'a', 1, 1, '', 1, 1)",
            "SELECT regexp_like(1, 'a')",
            "SELECT regexp_like(NULL, 1)",
            "SELECT regexp_like('a', 'a', 1)",
            "SELECT regexp_count('a', 'a', 'i')",
            "SELECT regexp_count(NULL, NULL, -4097)",
            "SELECT regexp_count('a', 'a', -NULL)",
            "SELECT regexp_count('a', 'a', 1.0)",
            "SELECT regexp_count('a', 'a', 1e9)",
            "SELECT regexp_instr('a', 'a', 1, 4097)",
            "SELECT regexp_instr('a', 'a', 1, 'i')",
            "SELECT regexp_instr('a', 'a', 1, 1, '', -1)",
            "SELECT regexp_instr('a', 'a', 1, 1, '', 9)",
            "SELECT regexp_like('a', 'a', 'i)a')",
            "SELECT regexp_like('a', 'a', 'imsx')",
            "SELECT regexp_count(__empty_one, 'a')",
            "SELECT regexp_like(NULL, $1)",
            "SELECT regexp_count(NULL, 'a', (SELECT 1))",
            "SELECT regexp_instr(NULL, NULL, 1, 1, lower('I'))",
            "SELECT regexp_like('a'::string, 'a')",
            "SELECT regexp_like('a', repeat('x', 1000000000))",
            "SELECT public.regexp_like('a', 'a')",
            r#"SELECT "regexp_like"('a', 'a')"#,
            "SELECT regexp_like(DISTINCT 'a', 'a')",
            "SELECT regexp_count('a', 'a') OVER ()",
            "SELECT regexp_instr('a', 'a') FILTER (WHERE true)",
            "SELECT regexp_like('a', 'a'), random()",
            "SELECT [1], regexp_like('a', 'a')",
            "SELECT regexp_like('a', 'a') FROM t",
        ] {
            assert!(!approved(sql), "{sql}");
            assert!(source_free_df_projection_sql(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn regexp_limits_apply_before_folding_and_across_the_projection() {
        let subject = "é".repeat(512);
        let pattern = "é".repeat(64);
        assert!(approved(&format!(
            "SELECT regexp_count('{subject}', '{pattern}', 4096)"
        )));
        assert!(!approved(&format!(
            "SELECT regexp_like('{subject}x', NULL)"
        )));
        assert!(!approved(&format!(
            "SELECT regexp_instr(NULL, '{pattern}x')"
        )));
        for pattern in [
            "a{5}{5}{5}{5}{5}{5}",
            "a{999999999}",
            "(?i)a",
            "(a)(b)(c)(d)(e)(f)(g)(h)(i)",
            "a*b*c*d*e*",
            r"\w\w\w\w\w",
        ] {
            assert!(!approved(&format!(
                "SELECT regexp_instr(NULL, '{pattern}')"
            )));
        }
        let calls = (0..16)
            .map(|i| format!("regexp_like('x', 'x') AS p{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        assert!(approved(&format!("SELECT {calls}, trunc(1, 0)")));
        assert!(!approved(&format!("SELECT {calls}, regexp_count('', '')")));
        assert!(!approved(&format!("SELECT NULL SIMILAR TO '', {calls}")));
    }

    #[test]
    fn similar_to_accepts_only_plain_text_or_null_on_both_sides() {
        for sql in [
            "SELECT '' SIMILAR TO ''",
            "SELECT 'a.^$' NOT SIMILAR TO '_.^$' AS matched, trunc(1, 0)",
            "SELECT 'a(b)*' SIMILAR TO 'a%', 'a''b' SIMILAR TO 'a''b'",
            "SELECT NULL SIMILAR TO 'x', 'x' NOT SIMILAR TO NULL, NULL SIMILAR TO NULL",
        ] {
            assert!(approved(sql), "{sql}");
        }
        for sql in [
            "SELECT 'x' SIMILAR TO 'x' ESCAPE '!'",
            "SELECT NULL NOT SIMILAR TO NULL ESCAPE '!'",
            "SELECT 'x'::string SIMILAR TO 'x'",
            "SELECT 'x' SIMILAR TO CAST(NULL AS VARCHAR)",
            "SELECT arrow_cast(NULL, 'Utf8') SIMILAR TO NULL",
            "SELECT 1 SIMILAR TO NULL",
            "SELECT NULL SIMILAR TO 1",
            "SELECT __empty_one SIMILAR TO '%'",
            "SELECT 'x' SIMILAR TO $1",
            "SELECT 'x' SIMILAR TO lower('X')",
            "SELECT 'x' SIMILAR TO (SELECT 'x')",
            "SELECT 'x' SIMILAR TO 'x' AS __velorix_private",
        ] {
            assert!(!approved(sql), "{sql}");
        }
        for pattern in [
            "(a)", "a*", "a+", "a?", "a{2}", "[ab]", r"a\%", "a|b", "a)", "a]", "a}",
        ] {
            let sql = format!("SELECT NULL NOT SIMILAR TO '{pattern}'");
            assert!(!approved(&sql), "{sql}");
        }
    }

    #[test]
    fn similar_to_limits_are_in_bytes_even_with_a_null_operand() {
        let subject = "é".repeat(2048);
        let pattern = "é".repeat(64);
        assert!(approved(&format!(
            "SELECT '{subject}' SIMILAR TO '{pattern}'"
        )));
        assert!(!approved(&format!("SELECT '{subject}x' SIMILAR TO NULL")));
        assert!(!approved(&format!("SELECT NULL SIMILAR TO '{pattern}x'")));
    }

    #[test]
    fn clock_literals_require_a_valid_zone_free_time() {
        for clock in ["00:00:00", "01:02:03.4", "23:59:59.999999999"] {
            let sql = format!(
                "SELECT date_part('EPOCH', ARROW_CAST('{clock}'::TIME, 'Time64(Nanosecond)'))"
            );
            assert!(approved(&sql), "{sql}");
        }
        for clock in [
            "",
            "1:00:00",
            "24:00:00",
            "00:60:00",
            "23:59:60",
            "00-00-00",
            "00:00:00.",
            "00:00:00.1234567890",
            "00:00:00.1x",
            "00:00:00Z",
            "00:00:00+01:00",
            "00:00:00.2-01",
            "００:00:00",
            "00:00:00 ",
        ] {
            let sql = format!(
                "SELECT extract(second FROM arrow_cast('{clock}'::time, 'Time64(Nanosecond)'))"
            );
            assert!(!approved(&sql), "{sql}");
        }
        for sql in [
            "SELECT extract(hour FROM arrow_cast(TIME '23:00:00', 'Time32(Second)'))",
            "SELECT date_part('minute', arrow_cast(CAST('12:30:00' AS TIME), 'Time32(Millisecond)'))",
            "SELECT extract(epoch FROM arrow_cast(NULL::time, 'Time64(Microsecond)'))",
        ] {
            assert!(approved(sql), "{sql}");
        }
    }

    #[test]
    fn time_extraction_checks_the_entire_nested_cast() {
        for input in [
            "'12:00:00'::time",
            "arrow_cast('12:00:00', 'Time32(Second)')",
            "arrow_cast(1, 'Time32(Second)')",
            "arrow_cast(__empty_one::time, 'Time32(Second)')",
            "arrow_cast($1::time, 'Time32(Second)')",
            "arrow_cast(now()::time, 'Time32(Second)')",
            "arrow_cast('12:00:00'::string::time, 'Time32(Second)')",
            "arrow_cast(try_cast('12:00:00' AS TIME), 'Time32(Second)')",
            "arrow_cast(NULL::timestamp, 'Time32(Second)')",
            "arrow_cast(NULL::time, 'Time32(Microsecond)')",
            "arrow_cast(NULL::time, 'Time64(Second)')",
            "arrow_cast(NULL::time, 'Time64(Nanosecond) ')",
            "arrow_cast(NULL::time, 'FixedSizeList(999999999, Int32)')",
            "arrow_cast(NULL::time, lower('Time32(Second)'))",
            "arrow_cast(NULL::time, 'Time32(Second)'::string)",
            "arrow_cast(NULL::time, 'Time32(Second)', 1)",
            "arrow_cast(DISTINCT NULL::time, 'Time32(Second)')",
            "arrow_cast(NULL::time, 'Time32(Second)') OVER ()",
            "public.arrow_cast(NULL::time, 'Time32(Second)')",
            r#""arrow_cast"(NULL::time, 'Time32(Second)')"#,
        ] {
            for sql in [
                format!("SELECT date_part('hour', {input})"),
                format!("SELECT extract(hour FROM {input})"),
            ] {
                assert!(!approved(&sql), "{sql}");
            }
        }
    }

    #[test]
    fn rejects_unchecked_siblings_modifiers_and_open_arguments() {
        for sql in [
            "SELECT trunc(1.2, 1), 1",
            "SELECT abs(-1), trunc(1.2, 1)",
            "SELECT trunc(1.2, 1), [1]",
            "SELECT trunc(1.2, 1), *",
            "SELECT trunc(1.2, 1), random()",
            "SELECT trunc(1.2, 1) AS __VELORIX_x",
            "SELECT trunc(1.2, 1) FROM t",
            "SELECT public.trunc(1.2, 1)",
            "SELECT trunc(DISTINCT 1.2, 1)",
            "SELECT trunc(1.2, 1) OVER ()",
            "SELECT trunc(1.2, 1) FILTER (WHERE true)",
            "SELECT find_in_set(__empty_one, 'a')",
            "SELECT find_in_set($1, 'a')",
            "SELECT find_in_set((SELECT 'a'), 'a')",
            "SELECT find_in_set(repeat('a', 1000000000)::string, 'a')",
            "SELECT find_in_set('a'::varchar(999999999), 'a')",
            "SELECT find_in_set(arrow_cast('a', 'Utf8'), 'a')",
            "SELECT find_in_set('a'::string::string, 'a')",
            "SELECT find_in_set('a', 'b', 'c')",
        ] {
            assert!(!approved(sql), "{sql}");
        }
        assert!(!approved(&format!(
            "SELECT find_in_set('a', '{}')",
            "a".repeat(4097)
        )));
    }

    #[test]
    fn rejects_zone_dependent_invalid_and_out_of_range_temporals() {
        for sql in [
            "SELECT date_part('timezone', '2020-01-01'::date)",
            "SELECT date_part('year', '2020-01-01')",
            "SELECT date_part('year', '2020-01-01'::timestamptz)",
            "SELECT date_part('year', NULL::timestamp with time zone)",
            "SELECT date_part('year', '2020-01-01 00:00:00Z'::timestamp)",
            "SELECT date_part('year', '2020-01-01 00:00:00+08:00'::timestamp)",
            "SELECT date_part('year', '2020-01-01 00:00:00'::timestamp AT TIME ZONE 'UTC')",
            "SELECT date_part('year', '2023-02-29'::date)",
            "SELECT date_part('year', '9999-12-31 23:59:59'::timestamp)",
            "SELECT date_part('year', '2000-01-01 00:00:60'::timestamp)",
            "SELECT date_part('year', now()::timestamp)",
            "SELECT date_part('year', try_cast('2024-01-01' AS date))",
        ] {
            assert!(!approved(sql), "{sql}");
        }
    }

    #[test]
    fn trunc_requires_two_bounded_numeric_literals() {
        for sql in [
            "SELECT trunc(1.2)",
            "SELECT trunc(1.2, -16)",
            "SELECT trunc(1.2, 2147483647)",
            "SELECT trunc(1.2, 1.5)",
            "SELECT trunc(1.2, 1+1)",
            "SELECT trunc(1e999, 0)",
            "SELECT trunc('NaN'::double, 0)",
            "SELECT trunc(1234567890123456, 0)",
            "SELECT trunc('2000-01-01'::date, 'YEAR')",
        ] {
            assert!(!approved(sql), "{sql}");
        }
    }
}
