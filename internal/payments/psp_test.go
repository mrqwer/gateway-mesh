package payments

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"testing"
	"time"
)

func TestVerifySignature(t *testing.T) {
	secret, body, now := []byte("s3cret"), []byte(`{"reference":"p1","status":"succeeded"}`), time.Unix(1_700_000_000, 0)
	sign := func(secret []byte, ts int64, body []byte) string {
		mac := hmac.New(sha256.New, secret)
		_, _ = fmt.Fprintf(mac, "%d.%s", ts, body)
		return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
	}
	cases := []struct {
		name   string
		header string
		body   []byte
		ok     bool
	}{
		{"valid", sign(secret, now.Unix(), body), body, true},
		{"body tampered", sign(secret, now.Unix(), body), []byte(`{"reference":"p1","status":"failed"}`), false},
		{"wrong secret", sign([]byte("other"), now.Unix(), body), body, false},
		{"replayed after tolerance", sign(secret, now.Add(-6*time.Minute).Unix(), body), body, false},
		{"missing", "", body, false},
	}
	for _, tc := range cases {
		if err := verifySignature(secret, tc.header, tc.body, now); (err == nil) != tc.ok {
			t.Errorf("%s: err = %v, want ok=%v", tc.name, err, tc.ok)
		}
	}
}
