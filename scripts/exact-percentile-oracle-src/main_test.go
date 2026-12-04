package main

import (
	"math"
	"testing"
)

func TestPercentileExactWeightedAndRounding(t *testing.T) {
	v := func(bits uint64, weight string) value { return value{bits: bits, weight: weight} }
	cases := []struct {
		c         testCase
		typ, bits string
	}{
		{testCase{"empty", "i64", nil, math.Float64bits(.5), false}, "f64", "NULL"},
		{testCase{"all-null", "f32", []value{{null: true, weight: "4"}}, math.Float64bits(.5), false}, "f32", "NULL"},
		{testCase{"third", "i64", []value{v(0, "2"), v(9, "1")}, math.Float64bits(.75), false}, "f64", "4012000000000000"},
		{testCase{"descending", "i64", []value{v(1, "1"), v(7, "1")}, math.Float64bits(0), true}, "f64", "401c000000000000"},
		{testCase{"i64-even", "i64", []value{v(9007199254740993, "1")}, math.Float64bits(0), false}, "f64", "4340000000000000"},
		{testCase{"f64-even-low", "f64", []value{v(0x3ff0000000000000, "1"), v(0x3ff0000000000001, "1")}, math.Float64bits(.5), false}, "f64", "3ff0000000000000"},
		{testCase{"f64-even-high", "f64", []value{v(0x3ff0000000000001, "1"), v(0x3ff0000000000002, "1")}, math.Float64bits(.5), false}, "f64", "3ff0000000000002"},
		{testCase{"f32-even-low", "f32", []value{v(0x3f800000, "1"), v(0x3f800001, "1")}, math.Float64bits(.5), false}, "f32", "3f800000"},
		{testCase{"f32-even-high", "f32", []value{v(0x3f800001, "1"), v(0x3f800002, "1")}, math.Float64bits(.5), false}, "f32", "3f800002"},
		{testCase{"negative-zero-endpoint", "f64", []value{v(1<<63, "1"), v(math.Float64bits(1), "1")}, 0, false}, "f64", "8000000000000000"},
		{testCase{"exact-zero-interpolation", "f64", []value{v(0xffefffffffffffff, "1"), v(0x7fefffffffffffff, "1")}, math.Float64bits(.5), false}, "f64", "0000000000000000"},
		{testCase{"negative-underflow", "f64", []value{v(0x8000000000000001, "1"), v(0, "1")}, math.Float64bits(.5), false}, "f64", "8000000000000000"},
		{testCase{"huge", "i64", []value{v(1, "9007199254740993"), v(9, "9007199254740995")}, math.Float64bits(.5), false}, "f64", "4022000000000000"},
	}
	for _, tt := range cases {
		t.Run(tt.c.name, func(t *testing.T) {
			typ, bits, err := percentile(tt.c)
			if err != nil {
				t.Fatal(err)
			}
			if typ != tt.typ || bits != tt.bits {
				t.Fatalf("got %s/%s, want %s/%s", typ, bits, tt.typ, tt.bits)
			}
		})
	}
}

func TestPercentileRejectsInvalidInputs(t *testing.T) {
	for _, c := range []testCase{
		{name: "infinite-p", typ: "f64", p: math.Float64bits(math.Inf(1))},
		{name: "negative-weight", typ: "i64", values: []value{{weight: "-1"}}},
		{name: "infinite-value", typ: "f64", values: []value{{bits: math.Float64bits(math.Inf(1)), weight: "1"}}},
		{name: "overflow-population", typ: "i64", values: []value{{weight: "170141183460469231731687303715884105728"}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, _, err := percentile(c); err == nil {
				t.Fatal("expected rejection")
			}
		})
	}
}
