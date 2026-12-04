package main

import (
	"encoding/csv"
	"fmt"
	"math"
	"math/big"
	"os"
	"sort"
	"strconv"
	"strings"
)

type value struct {
	bits   uint64
	weight string
	null   bool
}
type testCase struct {
	name, typ string
	values    []value
	p         uint64
	desc      bool
}
type weightedValue struct {
	original value
	exact    *big.Rat
	weight   *big.Int
}

func bitWidth(typ string) (int, bool, bool) {
	switch typ {
	case "i8":
		return 8, true, false
	case "i16":
		return 16, true, false
	case "i32":
		return 32, true, false
	case "i64":
		return 64, true, false
	case "u8":
		return 8, false, false
	case "u16":
		return 16, false, false
	case "u32":
		return 32, false, false
	case "u64":
		return 64, false, false
	case "f32":
		return 32, false, true
	case "f64":
		return 64, false, true
	default:
		return 0, false, false
	}
}

func exactValue(typ string, bits uint64) (*big.Rat, error) {
	width, signed, floating := bitWidth(typ)
	if width == 0 || (width < 64 && bits>>uint(width) != 0) {
		return nil, fmt.Errorf("invalid %s bit pattern %x", typ, bits)
	}
	if floating {
		f := math.Float64frombits(bits)
		if typ == "f32" {
			f = float64(math.Float32frombits(uint32(bits)))
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("non-finite input")
		}
		return new(big.Rat).SetFloat64(f), nil
	}
	if signed {
		n := int64(bits<<uint(64-width)) >> uint(64-width)
		return new(big.Rat).SetInt64(n), nil
	}
	return new(big.Rat).SetInt(new(big.Int).SetUint64(bits)), nil
}

// rank is zero-based and weights remain compressed, even when N exceeds 2^53.
func selectRank(values []weightedValue, rank *big.Int) (weightedValue, error) {
	cumulative := new(big.Int)
	for _, v := range values {
		cumulative.Add(cumulative, v.weight)
		if rank.Cmp(cumulative) < 0 {
			return v, nil
		}
	}
	return weightedValue{}, fmt.Errorf("rank outside population")
}

func percentile(c testCase) (string, string, error) {
	width, _, floating := bitWidth(c.typ)
	if width == 0 {
		return "", "", fmt.Errorf("unknown input type %q", c.typ)
	}
	outType := "f64"
	if c.typ == "f32" {
		outType = "f32"
	}
	p := math.Float64frombits(c.p)
	if math.IsNaN(p) || math.IsInf(p, 0) || p < 0 || p > 1 {
		return "", "", fmt.Errorf("invalid p")
	}
	population := new(big.Int)
	var values []weightedValue
	for _, item := range c.values {
		weight, ok := new(big.Int).SetString(item.weight, 10)
		if !ok || weight.Sign() <= 0 || weight.BitLen() > 127 {
			return "", "", fmt.Errorf("invalid weight %q", item.weight)
		}
		if item.null {
			continue
		}
		exact, err := exactValue(c.typ, item.bits)
		if err != nil {
			return "", "", err
		}
		population.Add(population, weight)
		values = append(values, weightedValue{item, exact, weight})
	}
	if population.BitLen() > 127 {
		return "", "", fmt.Errorf("population exceeds positive i128")
	}
	if population.Sign() == 0 {
		return outType, "NULL", nil
	}
	sort.SliceStable(values, func(i, j int) bool {
		cmp := values[i].exact.Cmp(values[j].exact)
		if c.desc {
			return cmp > 0
		}
		return cmp < 0
	})
	rank := new(big.Rat).Mul(new(big.Rat).SetFloat64(p), new(big.Rat).SetInt(new(big.Int).Sub(population, big.NewInt(1))))
	lo, remainder := new(big.Int), new(big.Int)
	lo.QuoRem(rank.Num(), rank.Denom(), remainder)
	left, err := selectRank(values, lo)
	if err != nil {
		return "", "", err
	}
	// Integer-to-float conversion still rounds once; only float endpoints retain their raw bits.
	if remainder.Sign() == 0 && floating {
		return outType, fmt.Sprintf("%0*x", width/4, left.original.bits), nil
	}
	result := new(big.Rat).Set(left.exact)
	if remainder.Sign() != 0 {
		right, err := selectRank(values, new(big.Int).Add(lo, big.NewInt(1)))
		if err != nil {
			return "", "", err
		}
		fraction := new(big.Rat).SetFrac(remainder, rank.Denom())
		difference := new(big.Rat).Sub(right.exact, left.exact)
		result.Add(result, new(big.Rat).Mul(fraction, difference))
	}
	if c.typ == "f32" {
		f, _ := result.Float32()
		return outType, fmt.Sprintf("%08x", math.Float32bits(f)), nil
	}
	f, _ := result.Float64()
	return outType, fmt.Sprintf("%016x", math.Float64bits(f)), nil
}

func emit(w *csv.Writer, c testCase) error {
	outType, outBits, err := percentile(c)
	if err != nil {
		return fmt.Errorf("case %s: %w", c.name, err)
	}
	width, _, _ := bitWidth(c.typ)
	patterns, weights := make([]string, 0, len(c.values)), make([]string, 0, len(c.values))
	for _, v := range c.values {
		if v.null {
			patterns = append(patterns, "NULL")
		} else {
			patterns = append(patterns, fmt.Sprintf("%0*x", width/4, v.bits))
		}
		weights = append(weights, v.weight)
	}
	return w.Write([]string{c.name, c.typ, strings.Join(patterns, ";"), strings.Join(weights, ";"), fmt.Sprintf("%016x", c.p), strconv.FormatBool(c.desc), outType, outBits})
}

func fixedCases() []testCase {
	p := math.Float64bits
	v := func(bits uint64, weight string) value { return value{bits: bits, weight: weight} }
	null := value{null: true, weight: "3"}
	return []testCase{
		{"empty", "i64", nil, p(.5), false},
		{"all_null", "f64", []value{null}, p(.5), false},
		{"i64_above_2pow53", "i64", []value{v(9007199254740993, "1"), v(9007199254740995, "1")}, p(.5), false},
		{"i64_endpoints", "i64", []value{v(0x8000000000000000, "1"), v(0x7fffffffffffffff, "1")}, p(.5), false},
		{"u64_endpoints", "u64", []value{v(0, "1"), v(^uint64(0), "1")}, p(.5), false},
		{"u64_above_2pow53", "u64", []value{v(9007199254740993, "1"), v(9007199254740997, "1")}, p(.25), true},
		{"huge_weight_rank", "i64", []value{v(1, "9007199254740993"), v(9, "9007199254740995")}, p(.5), false},
		{"max_population", "u64", []value{v(2, "85070591730234615865843651857942052864"), v(3, "85070591730234615865843651857942052863")}, p(.5), false},
		{"p_subnormal", "i64", []value{v(1, "1"), v(7, "1")}, 1, false},
		{"zero_probability_desc", "i64", []value{v(1, "1"), v(7, "1")}, p(0), true},
		{"one_probability_desc", "i64", []value{v(1, "1"), v(7, "1")}, p(1), true},
		{"duplicate_null", "i64", []value{v(4, "2"), null, v(4, "3"), v(10, "1")}, p(.5), false},
		{"f64_negative_zero_endpoint", "f64", []value{v(1<<63, "1"), v(p(1), "1")}, p(0), false},
		{"f32_negative_zero_endpoint", "f32", []value{v(1<<31, "1"), v(uint64(math.Float32bits(1)), "1")}, p(0), false},
		{"f64_opposite_maxima", "f64", []value{v(0xffefffffffffffff, "1"), v(0x7fefffffffffffff, "1")}, p(.5), false},
		{"f32_opposite_maxima", "f32", []value{v(0xff7fffff, "1"), v(0x7f7fffff, "1")}, p(.5), false},
		{"f64_even_lower_tie", "f64", []value{v(0x3ff0000000000000, "1"), v(0x3ff0000000000001, "1")}, p(.5), false},
		{"f64_even_upper_tie", "f64", []value{v(0x3ff0000000000001, "1"), v(0x3ff0000000000002, "1")}, p(.5), false},
		{"f32_even_lower_tie", "f32", []value{v(0x3f800000, "1"), v(0x3f800001, "1")}, p(.5), false},
		{"f32_even_upper_tie", "f32", []value{v(0x3f800001, "1"), v(0x3f800002, "1")}, p(.5), false},
		{"f64_subnormal_tie", "f64", []value{v(0, "1"), v(1, "1")}, p(.5), false},
		{"f32_subnormal_tie", "f32", []value{v(0, "1"), v(1, "1")}, p(.5), false},
		{"f64_negative_subnormal_tie", "f64", []value{v(0x8000000000000001, "1"), v(0, "1")}, p(.5), false},
	}
}

// SplitMix64 is specified here rather than relying on a runtime-dependent random stream.
type stream uint64

func (s *stream) next() uint64 {
	*s += 0x9e3779b97f4a7c15
	z := uint64(*s)
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}
func generatedCases() []testCase {
	rng := stream(229)
	types := []string{"i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64", "f32", "f64"}
	probabilities := []uint64{0, math.Float64bits(.25), math.Float64bits(.5), math.Float64bits(.75), math.Float64bits(1), 1, math.Float64bits(.1)}
	cases := make([]testCase, 0, 200)
	for i := 0; i < 200; i++ {
		typ := types[i%len(types)]
		width, _, floating := bitWidth(typ)
		count := int(rng.next()%5 + 1)
		values := make([]value, count)
		for j := range values {
			bits := rng.next()
			if width < 64 {
				bits &= (uint64(1) << uint(width)) - 1
			}
			if floating && typ == "f32" && bits&0x7f800000 == 0x7f800000 {
				bits ^= 0x00800000
			}
			if floating && typ == "f64" && bits&0x7ff0000000000000 == 0x7ff0000000000000 {
				bits ^= 0x0010000000000000
			}
			if j > 0 && i%7 == 0 {
				bits = values[0].bits
			}
			weight := strconv.FormatUint(rng.next()%7+1, 10)
			if j == 0 && i%13 == 0 {
				weight = "9007199254740993"
			}
			values[j] = value{bits: bits, weight: weight, null: j > 0 && i%11 == 0}
		}
		cases = append(cases, testCase{fmt.Sprintf("seed229_%03d", i), typ, values, probabilities[i%len(probabilities)], (i/len(types))%2 != 0})
	}
	return cases
}

func run() error {
	w := csv.NewWriter(os.Stdout)
	if err := w.Write([]string{"case", "input_type", "value_bits", "weights", "p_f64_bits", "descending", "output_type", "expected_bits"}); err != nil {
		return err
	}
	for _, c := range append(fixedCases(), generatedCases()...) {
		if err := emit(w, c); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
