//! Exact dyadic linear interpolation for weighted continuous percentiles.
use super::expression_eval::RuntimeScalarValue as V;
use arrow::array::ArrowNativeTypeOp;
use num_bigint::{BigInt, BigUint, Sign};
use num_traits::{One, ToPrimitive, Zero};
use velorix_core::view_plan::RuntimeScalarTypeV1 as T;

// Precharged before entry: sixteen 4096-bit temporaries, including arithmetic scratch.
pub(super) const SCRATCH_BYTES: usize = 16 * 512;
const MAX_BITS: u64 = 4096;

pub(super) fn numeric_type(ty: T) -> bool {
    matches!(
        ty,
        T::Int8
            | T::Int16
            | T::Int32
            | T::Int64
            | T::UInt8
            | T::UInt16
            | T::UInt32
            | T::UInt64
            | T::Float32
            | T::Float64
    )
}

pub(super) fn value_bits(value: V) -> Result<u64, String> {
    Ok(match value {
        V::Int8(v) => i64::from(v) as u64,
        V::Int16(v) => i64::from(v) as u64,
        V::Int32(v) => i64::from(v) as u64,
        V::Int64(v) => v as u64,
        V::UInt8(v) => u64::from(v),
        V::UInt16(v) => u64::from(v),
        V::UInt32(v) => u64::from(v),
        V::UInt64(v) => v,
        // Preserve NaN sign and payload for Arrow's total order. SQL NULLs
        // are excluded by the accumulator before counting or encoding.
        V::Float32(v) if !v.is_infinite() => u64::from(v.to_bits()),
        V::Float64(v) if !v.is_infinite() => v.to_bits(),
        V::Float32(_) | V::Float64(_) => return Err("non-finite percentile input".into()),
        _ => return Err("invalid percentile input type".into()),
    })
}

fn dyadic_float(bits: u64, fraction_bits: u32, exponent_bits: u32, bias: i32) -> (BigInt, i32) {
    let fraction_mask = (1u64 << fraction_bits) - 1;
    let fraction = bits & fraction_mask;
    let exponent = (bits >> fraction_bits) & ((1u64 << exponent_bits) - 1);
    let significand = if exponent == 0 {
        fraction
    } else {
        fraction | (1u64 << fraction_bits)
    };
    let exp = if exponent == 0 {
        1 - bias - fraction_bits as i32
    } else {
        exponent as i32 - bias - fraction_bits as i32
    };
    let n = BigInt::from(significand);
    (
        if bits >> (fraction_bits + exponent_bits) != 0 {
            -n
        } else {
            n
        },
        exp,
    )
}

fn as_dyadic(bits: u64, ty: T) -> Result<(BigInt, i32), String> {
    Ok(match ty {
        T::Int8 | T::Int16 | T::Int32 | T::Int64 => (BigInt::from(bits as i64), 0),
        T::UInt8 | T::UInt16 | T::UInt32 | T::UInt64 => (BigInt::from(bits), 0),
        T::Float32 => dyadic_float(bits, 23, 8, 127),
        T::Float64 => dyadic_float(bits, 52, 11, 1023),
        _ => return Err("invalid percentile input type".into()),
    })
}

fn round_shift(value: &BigUint, shift: usize) -> BigUint {
    if shift == 0 {
        return value.clone();
    }
    let whole = value >> shift;
    let rem = value - (&whole << shift);
    let half = BigUint::one() << (shift - 1);
    if rem > half || (rem == half && (&whole & BigUint::one()) == BigUint::one()) {
        whole + 1u8
    } else {
        whole
    }
}

fn ieee_bits(
    n: BigInt,
    exp: i32,
    fraction: u32,
    emin: i32,
    emax: i32,
    bias: i32,
) -> Result<u64, String> {
    let sign = n.sign() == Sign::Minus;
    let magnitude = n.magnitude();
    let sign_bit = u64::from(sign) << if fraction == 23 { 31 } else { 63 };
    if magnitude.is_zero() {
        return Ok(0);
    }
    if magnitude.bits() > MAX_BITS {
        return Err("percentile work bit limit".into());
    }
    let mut top = magnitude.bits() as i32 - 1 + exp;
    if top < emin {
        let shift = emin - fraction as i32 - exp;
        let rounded = if shift > 0 {
            round_shift(magnitude, shift as usize)
        } else {
            magnitude << (-shift as usize)
        };
        let bits = rounded.to_u64().ok_or("percentile subnormal overflow")?;
        return Ok(sign_bit | bits);
    }
    let shift = magnitude.bits() as i32 - (fraction as i32 + 1);
    let mut mantissa = if shift > 0 {
        round_shift(magnitude, shift as usize)
    } else {
        magnitude << (-shift as usize)
    };
    if mantissa.bits() > u64::from(fraction + 1) {
        mantissa >>= 1usize;
        top += 1;
    }
    if top > emax {
        return Err("non-finite percentile result".into());
    }
    let m = mantissa.to_u64().ok_or("percentile mantissa overflow")?;
    Ok(sign_bit | (((top + bias) as u64) << fraction) | (m & ((1u64 << fraction) - 1)))
}

pub(super) fn discrete_rank(count: i128, p: f64) -> Option<i128> {
    if count <= 0 || !(0.0..=1.0).contains(&p) {
        return None;
    }
    let (numerator, exponent) = dyadic_float(p.to_bits(), 52, 11, 1023);
    let shift = usize::try_from(-exponent).ok()?;
    // ceil(count * p), without rounding a large count to f64 first.
    let scaled = numerator * count;
    let rank = (scaled + (BigInt::one() << shift) - BigInt::one()) >> shift;
    Some(rank.to_i128()?.max(1))
}

pub(super) fn percentile(
    values: &mut [(u64, i128)],
    count: i128,
    ty: T,
    percentile_bits: u64,
    descending: bool,
) -> Result<V, String> {
    let output = if ty == T::Float32 {
        T::Float32
    } else {
        T::Float64
    };
    let p = f64::from_bits(percentile_bits);
    if !numeric_type(ty) || !p.is_finite() || !(0.0..=1.0).contains(&p) || count < 0 {
        return Err("invalid percentile plan or count".into());
    }
    if count == 0 {
        return Ok(V::Null(output));
    }
    values.sort_unstable_by(|a, b| match ty {
        T::Float32 => f32::from_bits(a.0 as u32).compare(f32::from_bits(b.0 as u32)),
        T::Float64 => f64::from_bits(a.0).compare(f64::from_bits(b.0)),
        T::Int8 | T::Int16 | T::Int32 | T::Int64 => (a.0 as i64).cmp(&(b.0 as i64)),
        _ => a.0.cmp(&b.0),
    });
    let (pn, pe) = dyadic_float(percentile_bits & !(1u64 << 63), 52, 11, 1023);
    let q = usize::try_from(-pe).map_err(|_| "invalid percentile exponent")?;
    let denominator = BigUint::one() << q;
    let mut numerator = pn.to_biguint().ok_or("invalid percentile")?;
    if descending {
        numerator = &denominator - numerator;
    }
    let rank = BigUint::from((count - 1) as u128) * numerator;
    if rank.bits() > MAX_BITS {
        return Err("percentile work bit limit".into());
    }
    let lower = (&rank >> q).to_i128().ok_or("percentile rank overflow")?;
    let rem = &rank - (BigUint::from(lower as u128) << q);
    let upper = lower + if rem.is_zero() { 0 } else { 1 };
    let mut seen = 0i128;
    let mut lo = None;
    let mut hi = None;
    for &(bits, weight) in values.iter() {
        if weight <= 0 {
            return Err("invalid percentile multiplicity".into());
        }
        seen = seen
            .checked_add(weight)
            .ok_or("percentile count overflow")?;
        if lo.is_none() && seen > lower {
            lo = Some(bits);
        }
        if hi.is_none() && seen > upper {
            hi = Some(bits);
        }
    }
    if seen != count {
        return Err("percentile count mismatch".into());
    }
    let lo = lo.ok_or("invalid percentile rank")?;
    let hi = hi.ok_or("invalid percentile rank")?;
    if rem.is_zero() {
        match ty {
            T::Float32 => return Ok(V::Float32(f32::from_bits(lo as u32))),
            T::Float64 => return Ok(V::Float64(f64::from_bits(lo))),
            _ => {}
        }
    }
    // Only the selected ranks contribute. A NaN endpoint propagates through
    // interpolation, but its exponent must never be decoded as a finite dyadic.
    match ty {
        T::Float32 if f32::from_bits(lo as u32).is_nan() || f32::from_bits(hi as u32).is_nan() => {
            return Ok(V::Float32(f32::NAN));
        }
        T::Float64 if f64::from_bits(lo).is_nan() || f64::from_bits(hi).is_nan() => {
            return Ok(V::Float64(f64::NAN));
        }
        _ => {}
    }
    let (a, ae) = as_dyadic(lo, ty)?;
    let (b, be) = as_dyadic(hi, ty)?;
    let exponent = ae.min(be);
    let aligned_a = a << (ae - exponent) as usize;
    let aligned_b = b << (be - exponent) as usize;
    let exact = aligned_a * BigInt::from(&denominator - &rem) + aligned_b * BigInt::from(rem);
    if exact.magnitude().bits() > MAX_BITS {
        return Err("percentile work bit limit".into());
    }
    let exp = exponent - i32::try_from(q).map_err(|_| "percentile exponent overflow")?;
    if output == T::Float32 {
        Ok(V::Float32(f32::from_bits(
            ieee_bits(exact, exp, 23, -126, 127, 127)? as u32,
        )))
    } else {
        Ok(V::Float64(f64::from_bits(ieee_bits(
            exact, exp, 52, -1022, 1023, 1023,
        )?)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_go_exact_percentile_fixture() {
        use std::collections::BTreeSet;

        let fixture = include_str!("../../tests/fixtures/exact_percentile_go.csv");
        let mut lines = fixture.lines();
        assert_eq!(
            lines.next(),
            Some("case,input_type,value_bits,weights,p_f64_bits,descending,output_type,expected_bits")
        );
        let mut names = BTreeSet::new();
        let mut generated = 0;
        for line in lines {
            let fields: Vec<_> = line.split(',').collect();
            assert_eq!(fields.len(), 8, "{line}");
            let [name, input_type, raw_values, raw_weights, probability, direction, output_type, expected] =
                fields.as_slice()
            else {
                unreachable!()
            };
            assert!(names.insert(*name), "duplicate case {name}");
            if name.starts_with("seed229_") {
                generated += 1;
            }
            let ty = match *input_type {
                "i8" => T::Int8,
                "i16" => T::Int16,
                "i32" => T::Int32,
                "i64" => T::Int64,
                "u8" => T::UInt8,
                "u16" => T::UInt16,
                "u32" => T::UInt32,
                "u64" => T::UInt64,
                "f32" => T::Float32,
                "f64" => T::Float64,
                _ => panic!("unknown input type: {line}"),
            };
            let input_values = if raw_values.is_empty() {
                Vec::new()
            } else {
                raw_values.split(';').collect::<Vec<_>>()
            };
            let weights = if raw_weights.is_empty() {
                Vec::new()
            } else {
                raw_weights.split(';').collect::<Vec<_>>()
            };
            assert_eq!(input_values.len(), weights.len(), "{name}");
            let mut count = 0_i128;
            let mut values = Vec::new();
            for (raw, weight) in input_values.into_iter().zip(weights) {
                let weight: i128 = weight.parse().unwrap();
                assert!(weight > 0, "{name}");
                if raw == "NULL" {
                    continue;
                }
                let bits = u64::from_str_radix(raw, 16).unwrap();
                let value = match ty {
                    T::Int8 => V::Int8(u8::try_from(bits).unwrap() as i8),
                    T::Int16 => V::Int16(u16::try_from(bits).unwrap() as i16),
                    T::Int32 => V::Int32(u32::try_from(bits).unwrap() as i32),
                    T::Int64 => V::Int64(bits as i64),
                    T::UInt8 => V::UInt8(u8::try_from(bits).unwrap()),
                    T::UInt16 => V::UInt16(u16::try_from(bits).unwrap()),
                    T::UInt32 => V::UInt32(u32::try_from(bits).unwrap()),
                    T::UInt64 => V::UInt64(bits),
                    T::Float32 => V::Float32(f32::from_bits(u32::try_from(bits).unwrap())),
                    T::Float64 => V::Float64(f64::from_bits(bits)),
                    _ => unreachable!(),
                };
                count = count.checked_add(weight).expect("fixture count overflow");
                values.push((
                    value_bits(value).expect("fixture value must be finite"),
                    weight,
                ));
            }
            let p = u64::from_str_radix(probability, 16).unwrap();
            let descending: bool = direction.parse().unwrap();
            let actual = percentile(&mut values, count, ty, p, descending)
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            match (*output_type, *expected, actual) {
                ("f32", "NULL", V::Null(T::Float32)) | ("f64", "NULL", V::Null(T::Float64)) => {}
                ("f32", expected, V::Float32(actual)) if expected != "NULL" => assert_eq!(
                    actual.to_bits(),
                    u32::from_str_radix(expected, 16).unwrap(),
                    "{name}"
                ),
                ("f64", expected, V::Float64(actual)) if expected != "NULL" => assert_eq!(
                    actual.to_bits(),
                    u64::from_str_radix(expected, 16).unwrap(),
                    "{name}"
                ),
                (_, _, actual) => panic!("{name}: unexpected type or null result {actual:?}"),
            }
        }
        assert_eq!(names.len(), 223);
        assert_eq!(generated, 200);
    }

    #[test]
    fn linear_percentile_respects_exact_binary_rank_and_direction() {
        let mut values = [(1, 1), (2, 1), (3, 1)];
        assert_eq!(
            percentile(&mut values, 3, T::Int64, 0.75f64.to_bits(), false).unwrap(),
            V::Float64(2.5)
        );
        assert_eq!(
            percentile(&mut values, 3, T::Int64, 0.75f64.to_bits(), true).unwrap(),
            V::Float64(1.5)
        );
        assert_eq!(
            percentile(&mut values, 3, T::Int64, 0.0f64.to_bits(), false).unwrap(),
            V::Float64(1.0)
        );
        assert_eq!(
            percentile(&mut values, 3, T::Int64, 1.0f64.to_bits(), false).unwrap(),
            V::Float64(3.0)
        );
        assert_eq!(
            percentile(&mut [], 0, T::Int64, 0.5f64.to_bits(), false).unwrap(),
            V::Null(T::Float64)
        );
    }

    #[test]
    fn integer_interpolation_and_large_weight_do_not_round_early() {
        let mut values = [(9007199254740993, 1), (9007199254740995, 1)];
        assert_eq!(
            percentile(&mut values, 2, T::Int64, 0.5f64.to_bits(), false).unwrap(),
            V::Float64(9007199254740994.0)
        );
        let mut values = [(0, 9007199254740992), (10, 9007199254740993)];
        assert_eq!(
            percentile(
                &mut values,
                18014398509481985,
                T::UInt64,
                0.5f64.to_bits(),
                false
            )
            .unwrap(),
            V::Float64(10.0)
        );
        let mut values = [(u64::MAX - 2, 1), (u64::MAX, 1)];
        assert_eq!(
            percentile(&mut values, 2, T::UInt64, 0.5f64.to_bits(), false).unwrap(),
            V::Float64(18446744073709551616.0)
        );
    }

    #[test]
    fn subnormal_rounds_once_ties_even_and_endpoints_preserve_zero_sign() {
        let mut values = [(1, 1), (2, 1)];
        let V::Float32(value) =
            percentile(&mut values, 2, T::Float32, 0.5f64.to_bits(), false).unwrap()
        else {
            panic!("type")
        };
        assert_eq!(value.to_bits(), 2);
        let mut values = [(1, 1), (2, 1)];
        let V::Float64(value) =
            percentile(&mut values, 2, T::Float64, 0.5f64.to_bits(), false).unwrap()
        else {
            panic!("type")
        };
        assert_eq!(value.to_bits(), 2);
        let mut values = [((-0.0f64).to_bits(), 1), (0.0f64.to_bits(), 1)];
        let V::Float64(value) =
            percentile(&mut values, 2, T::Float64, 0.0f64.to_bits(), false).unwrap()
        else {
            panic!("type")
        };
        assert_eq!(value.to_bits(), (-0.0f64).to_bits());
    }

    #[test]
    fn nan_ranks_are_ordered_samples_not_missing_values() {
        let nan = value_bits(V::Float64(f64::from_bits(0x7ff8_0000_0000_0042))).unwrap();
        // DataFusion 56 aggregate.slt:879: 1.1 and three NaNs.
        let mut majority = [(nan, 3), (1.1_f64.to_bits(), 1)];
        assert!(matches!(
            percentile(&mut majority, 4, T::Float64, 0.5_f64.to_bits(), false),
            Ok(V::Float64(v)) if v.is_nan()
        ));

        let mut values = [(nan, 1), (3.0_f64.to_bits(), 1), (1.0_f64.to_bits(), 1)];
        let mut at =
            |p: f64, desc| percentile(&mut values, 3, T::Float64, p.to_bits(), desc).unwrap();
        assert_eq!(at(0.0, false), V::Float64(1.0));
        assert_eq!(at(0.25, false), V::Float64(2.0));
        assert_eq!(at(0.5, false), V::Float64(3.0));
        assert_eq!(at(0.75, true), V::Float64(2.0));
        assert!(matches!(at(0.75, false), V::Float64(v) if v.is_nan()));
        assert!(matches!(at(0.25, true), V::Float64(v) if v.is_nan()));
        assert!(matches!(at(0.0, true), V::Float64(v) if v.to_bits() == nan));

        for ty in [T::Float32, T::Float64] {
            assert!(value_bits(V::Null(ty)).is_err());
            assert_eq!(
                percentile(&mut [], 0, ty, 0.5_f64.to_bits(), false).unwrap(),
                V::Null(ty)
            );
            assert_eq!(
                percentile(&mut [], 1, ty, 0.5_f64.to_bits(), false).unwrap_err(),
                "percentile count mismatch"
            );
        }
        // A NaN result must not mask corrupt multiplicities or missing samples.
        for weight in [0, 1] {
            assert!(percentile(
                &mut [(nan, weight)],
                2,
                T::Float64,
                0.5_f64.to_bits(),
                false
            )
            .is_err());
        }
    }

    #[test]
    fn float32_signed_nan_endpoints_do_not_enter_dyadic_interpolation() {
        let negative = 0xffc0_0042;
        let positive = 0x7fc0_0021;
        let mut values = [positive, 1.0_f32.to_bits(), negative]
            .map(|bits| (value_bits(V::Float32(f32::from_bits(bits))).unwrap(), 1));
        let mut at = |p: f64| {
            let V::Float32(value) =
                percentile(&mut values, 3, T::Float32, p.to_bits(), false).unwrap()
            else {
                panic!("expected Float32");
            };
            value
        };
        assert_eq!(at(0.0).to_bits(), negative);
        assert!(at(0.25).is_nan());
        assert_eq!(at(0.5), 1.0);
        assert!(at(0.75).is_nan());
        assert_eq!(at(1.0).to_bits(), positive);
    }

    #[test]
    fn invalid_percentile_and_invalid_weights_fail_closed() {
        for p in [f64::NAN, f64::INFINITY, -0.1, 1.1] {
            assert_eq!(
                percentile(&mut [(1, 1)], 1, T::Int64, p.to_bits(), false).unwrap_err(),
                "invalid percentile plan or count"
            );
        }
        assert_eq!(
            percentile(&mut [(1, -1)], 1, T::Int64, 0.5f64.to_bits(), false).unwrap_err(),
            "invalid percentile multiplicity"
        );
        assert_eq!(
            percentile(&mut [(1, 1)], 2, T::Int64, 0.5f64.to_bits(), false).unwrap_err(),
            "percentile count mismatch"
        );
        for input in [
            V::Float32(f32::INFINITY),
            V::Float32(f32::NEG_INFINITY),
            V::Float64(f64::INFINITY),
            V::Float64(f64::NEG_INFINITY),
        ] {
            assert_eq!(
                value_bits(input).unwrap_err(),
                "non-finite percentile input"
            );
        }
    }
}
