package fx

import "testing"

func TestConvert(t *testing.T) {
	r, err := ParseRates("EUR=0.92, KZT=470", 50)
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
	}
	for _, c := range cases {
		in, rate, err := r.Convert(c.from, c.to, c.out)
		if err != nil || in != c.in || rate.FloatString(6) != c.rate {
			t.Errorf("%s->%s %d = %d @ %s, %v; want %d @ %s", c.from, c.to, c.out, in, rate.FloatString(6), err, c.in, c.rate)
		}
	}
	if _, _, err := r.Convert("USD", "XXX", 100); err == nil {
		t.Error("unsupported currency accepted")
	}
	if _, err := ParseRates("EUR=-1", 0); err == nil {
		t.Error("negative rate accepted")
	}
}
