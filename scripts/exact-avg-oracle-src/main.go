package main

import (
	"fmt"
	"math"
	"math/big"
	"math/rand"
)

func main() {
	fmt.Println("# sum_i128,count_i128,nearest_even_f64_bits_hex")
	emit := func(n, d *big.Int) {
		f, _ := new(big.Rat).SetFrac(n, d).Float64()
		fmt.Printf("%s,%s,%016x\n", n, d, math.Float64bits(f))
	}
	parse := func(s string) *big.Int {
		n, ok := new(big.Int).SetString(s, 10)
		if !ok {
			panic(s)
		}
		return n
	}
	for _, pair := range [][2]string{
		{"0", "1"}, {"1", "3"}, {"-1", "3"},
		{"9007199254740993", "3"}, {"-9007199254740993", "3"},
		{"9007199254740993", "1"}, {"9007199254740995", "1"},
		{"-170141183460469231731687303715884105728", "1"},
		{"170141183460469231731687303715884105727", "170141183460469231731687303715884105727"},
		{"1", "170141183460469231731687303715884105727"},
	} {
		emit(parse(pair[0]), parse(pair[1]))
	}
	rng := rand.New(rand.NewSource(185))
	limit := new(big.Int).Lsh(big.NewInt(1), 127)
	for i := 0; i < 1024; i++ {
		n := new(big.Int).Rand(rng, limit)
		if i%2 != 0 {
			n.Neg(n)
		}
		d := new(big.Int).Rand(rng, new(big.Int).Sub(limit, big.NewInt(1)))
		d.Add(d, big.NewInt(1))
		emit(n, d)
	}
	for _, nb := range []uint{0, 1, 10, 52, 53, 63, 100, 126} {
		for _, db := range []uint{0, 1, 10, 52, 53, 63, 100, 126} {
			n := new(big.Int).Lsh(big.NewInt(1), nb)
			d := new(big.Int).Lsh(big.NewInt(1), db)
			if nb > 1 {
				n.Add(n, big.NewInt(1))
			}
			if db > 1 {
				d.Add(d, big.NewInt(1))
			}
			emit(n, d)
			emit(new(big.Int).Neg(n), d)
		}
	}
	for _, shift := range []int{-73, -52, -20, 0, 20, 52, 73} {
		for _, offset := range []int64{1, 3} {
			n := new(big.Int).Lsh(big.NewInt(1), 53)
			n.Add(n, big.NewInt(offset))
			d := big.NewInt(1)
			if shift < 0 {
				d.Lsh(d, uint(-shift))
			} else {
				n.Lsh(n, uint(shift))
			}
			emit(n, d)
			emit(new(big.Int).Neg(n), d)
		}
	}
}
