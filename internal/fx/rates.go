package fx

import (
	"errors"
	"fmt"
	"math/big"
	"strings"
)

// Rates are mid-market units per 1 USD.
// ponytail: static, from FX_RATES. Swap in a market-data feed (and keep
// quotes as they are) when rates must move.
type Rates struct {
	PerUSD    map[string]*big.Rat
	SpreadBPS int64 // our margin, taken from the amount the user receives
}

// ParseRates reads "EUR=0.92,KZT=470"; USD=1 is implied.
func ParseRates(spec string, spreadBPS int64) (Rates, error) {
	r := Rates{PerUSD: map[string]*big.Rat{"USD": big.NewRat(1, 1)}, SpreadBPS: spreadBPS}
	for _, part := range strings.Split(spec, ",") {
		if part = strings.TrimSpace(part); part == "" {
			continue
		}
		cur, val, ok := strings.Cut(part, "=")
		v, valid := new(big.Rat).SetString(strings.TrimSpace(val))
		if !ok || !valid || v.Sign() <= 0 {
			return Rates{}, fmt.Errorf("bad FX_RATES entry %q", part)
		}
		r.PerUSD[strings.ToUpper(strings.TrimSpace(cur))] = v
	}
	if spreadBPS < 0 || spreadBPS >= 10_000 {
		return Rates{}, errors.New("spread must be in [0, 10000) bps")
	}
	return r, nil
}

var errUnsupported = errors.New("unsupported currency")

// Convert returns what amountOut of `from` buys in `to` after the spread,
// rounded down (never pay out a fraction of a cent we did not receive), and
// the effective rate.
// ponytail: every currency is treated as having 2 minor-unit digits; JPY
// and friends need a per-currency exponent before they can be listed.
func (r Rates) Convert(from, to string, amountOut int64) (amountIn int64, rate *big.Rat, err error) {
	pf, okF := r.PerUSD[from]
	pt, okT := r.PerUSD[to]
	if !okF || !okT {
		return 0, nil, errUnsupported
	}
	rate = new(big.Rat).Quo(pt, pf)
	rate.Mul(rate, big.NewRat(10_000-r.SpreadBPS, 10_000))
	in := new(big.Rat).Mul(rate, new(big.Rat).SetInt64(amountOut))
	q := new(big.Int).Quo(in.Num(), in.Denom()) // floor for positive values
	if !q.IsInt64() {
		return 0, nil, errors.New("amount too large")
	}
	return q.Int64(), rate, nil
}
