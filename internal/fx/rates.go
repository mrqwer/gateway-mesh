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

// DefaultRates is FX_RATES when unset (fx-service and risk-service).
const DefaultRates = "EUR=0.92,GBP=0.79,KZT=470,RUB=92,JPY=157,KWD=0.307"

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

// minorDigits is the ISO 4217 exponent for currencies that differ from
// the usual 2: amounts everywhere are integers of the minor unit, so 100
// means $1.00 but ¥100 and 0.100 KWD.
var minorDigits = map[string]int64{
	"JPY": 0, "KRW": 0, "VND": 0, "CLP": 0, "ISK": 0, "UGX": 0, "XAF": 0, "XOF": 0,
	"KWD": 3, "BHD": 3, "OMR": 3, "JOD": 3, "TND": 3, "LYD": 3, "IQD": 3,
}

// MinorDigits is the number of minor-unit digits of a currency.
func MinorDigits(cur string) int64 {
	if d, ok := minorDigits[cur]; ok {
		return d
	}
	return 2
}

// Convert returns what amountOut minor units of `from` buy in `to` (minor
// units) after the spread, rounded down (never pay out a fraction of a
// minor unit we did not receive), and the effective rate between major
// units, the number people quote.
func (r Rates) Convert(from, to string, amountOut int64) (amountIn int64, rate *big.Rat, err error) {
	pf, okF := r.PerUSD[from]
	pt, okT := r.PerUSD[to]
	if !okF || !okT {
		return 0, nil, errUnsupported
	}
	rate = new(big.Rat).Quo(pt, pf)
	rate.Mul(rate, big.NewRat(10_000-r.SpreadBPS, 10_000))
	in := new(big.Rat).Mul(rate, new(big.Rat).SetInt64(amountOut))
	in.Mul(in, new(big.Rat).SetFrac(pow10(MinorDigits(to)), pow10(MinorDigits(from))))
	q := new(big.Int).Quo(in.Num(), in.Denom()) // floor for positive values
	if !q.IsInt64() {
		return 0, nil, errors.New("amount too large")
	}
	return q.Int64(), rate, nil
}

func pow10(n int64) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(n), nil) }

// ToUSDCents values an amount (minor units of cur) in USD cents at the mid
// rate, rounded up: limits compare against it, so round towards refusing.
func (r Rates) ToUSDCents(cur string, amount int64) (int64, error) {
	p, ok := r.PerUSD[cur]
	if !ok {
		return 0, errUnsupported
	}
	v := new(big.Rat).SetFrac(new(big.Int).Mul(big.NewInt(amount), big.NewInt(100)), pow10(MinorDigits(cur)))
	v.Quo(v, p)
	q, m := new(big.Int).QuoRem(v.Num(), v.Denom(), new(big.Int))
	if m.Sign() > 0 {
		q.Add(q, big.NewInt(1))
	}
	if !q.IsInt64() {
		return 0, errors.New("amount too large")
	}
	return q.Int64(), nil
}
