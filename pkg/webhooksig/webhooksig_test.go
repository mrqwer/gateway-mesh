package webhooksig

import (
	"testing"
	"time"
)

func TestVerify(t *testing.T) {
	secret, body, now := []byte("s3cret"), []byte(`{"reference":"p1","status":"succeeded"}`), time.Unix(1_700_000_000, 0)
	cases := []struct {
		name   string
		header string
		body   []byte
		ok     bool
	}{
		{"valid", Sign(secret, body, now), body, true},
		{"body tampered", Sign(secret, body, now), []byte(`{"reference":"p1","status":"failed"}`), false},
		{"wrong secret", Sign([]byte("other"), body, now), body, false},
		{"replayed after tolerance", Sign(secret, body, now.Add(-6*time.Minute)), body, false},
		{"missing", "", body, false},
	}
	for _, tc := range cases {
		if err := Verify(secret, tc.header, tc.body, now); (err == nil) != tc.ok {
			t.Errorf("%s: err = %v, want ok=%v", tc.name, err, tc.ok)
		}
	}
}
