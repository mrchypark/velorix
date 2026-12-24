/// Round an exact integer sum divided by a positive count to nearest f64, ties to even.
pub(super) fn exact_integer_avg(sum: i128, count: i128) -> f64 {
    assert!(count > 0);
    if sum == 0 {
        return 0.0;
    }
    let numerator = sum.unsigned_abs();
    let denominator = count as u128;
    let mut exponent =
        (127 - numerator.leading_zeros()) as i32 - (127 - denominator.leading_zeros()) as i32;
    let below = if exponent >= 0 {
        (numerator >> exponent as u32) < denominator
    } else {
        numerator
            .checked_shl((-exponent) as u32)
            .is_some_and(|scaled| scaled < denominator)
    };
    if below {
        exponent -= 1;
    }
    let (scaled, divisor) = if exponent >= 0 {
        (numerator, denominator << exponent as u32)
    } else {
        (numerator << (-exponent) as u32, denominator)
    };
    let mut fraction = scaled / divisor;
    let mut remainder = scaled % divisor;
    for _ in 0..52 {
        fraction <<= 1;
        remainder <<= 1;
        if remainder >= divisor {
            fraction |= 1;
            remainder -= divisor;
        }
    }
    let twice = remainder << 1;
    if twice > divisor || (twice == divisor && fraction & 1 != 0) {
        fraction += 1;
        if fraction == 1_u128 << 53 {
            fraction >>= 1;
            exponent += 1;
        }
    }
    let sign = u64::from(sum < 0) << 63;
    let bits = sign | (((exponent + 1023) as u64) << 52) | (fraction as u64 & ((1_u64 << 52) - 1));
    f64::from_bits(bits)
}

#[cfg(test)]
mod tests {
    use super::exact_integer_avg;

    #[test]
    fn matches_go_big_rat_fixture() {
        let fixture = include_str!("../../tests/fixtures/exact_integer_avg_go.csv");
        let mut count = 0;
        for line in fixture
            .lines()
            .filter(|line| !line.starts_with('#') && !line.is_empty())
        {
            let mut fields = line.split(',');
            let sum: i128 = fields.next().unwrap().parse().unwrap();
            let divisor: i128 = fields.next().unwrap().parse().unwrap();
            let expected = u64::from_str_radix(fields.next().unwrap(), 16).unwrap();
            assert!(fields.next().is_none());
            assert_eq!(
                exact_integer_avg(sum, divisor).to_bits(),
                expected,
                "{sum}/{divisor}"
            );
            count += 1;
        }
        assert_eq!(count, 1190);
    }
}
