package fx

import "testing"

func TestConvert(t *testing.T) {
	r, err := ParseRates("EUR=0.92, KZT=470, JPY=157, KWD=0.307", 50)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		from, to string
		out, in  int64
		rate     string
	}{
		{"USD", "KZT", 10_000, 4_676_500, "467.650000"}, // $100 -> 470 * 0.995
		{"KZT", "USD", 4_700_000, 9_950, "0.002117"},    // round trip loses the spread twice
		{"USD", "EUR", 1, 0, "0.915400"},                // 0.9154 cents floors to 0
		{"EUR", "KZT", 999, 507_806, "508.315217"},      // 507806.9: floor, not round
		{"USD", "JPY", 10_000, 15_621, "156.215000"},    // $100.00 -> ¥15621 (0 digits, not 1562150)
		{"JPY", "USD", 15_700, 9_950, "0.006338"},       // ¥15700 -> $99.50
		{"USD", "KWD", 10_000, 30_546, "0.305465"},      // $100.00 -> 30.546 KWD (3 digits)
		{"KWD", "JPY", 1_000, 508, "508.843648"},        // 1.000 KWD -> ¥508.84, floored to ¥508
	}
	for _, c := range cases {
		in, rate, err := r.Convert(c.from, c.to, c.out)
		if err != nil || in != c.in || rate.FloatString(6) != c.rate {
			t.Errorf("%s->%s %d = %d @ %s, %v; want %d @ %s", c.from, c.to, c.out, in, rate.FloatString(6), err, c.in, c.rate)
		}
	}
	// 10000 minor units each: $100.00, ¥10000 = $63.69..., 10.000 KWD =
	// $32.57..., €100.00 = $108.69...; rounded up.
	for cur, want := range map[string]int64{"USD": 10_000, "JPY": 6_370, "KWD": 3_258, "EUR": 10_870} {
		if got, err := r.ToUSDCents(cur, 10_000); err != nil || got != want {
			t.Errorf("ToUSDCents(%s) = %d, %v; want %d", cur, got, err, want)
		}
	}
	if _, _, err := r.Convert("USD", "XXX", 100); err == nil {
		t.Error("unsupported currency accepted")
	}
	if _, err := ParseRates("EUR=-1", 0); err == nil {
		t.Error("negative rate accepted")
	}
}
