// Package webhooksig signs and verifies webhooks between us and external
// processors (PSP, card network) with Stripe's scheme: header
// "t=<unix>,v1=<hex>", HMAC-SHA256 over "<t>.<body>" with a shared secret,
// and a time window so a captured webhook cannot be replayed later.
package webhooksig

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

// Tolerance bounds how old a signed webhook may be (replay window).
const Tolerance = 5 * time.Minute

func mac(secret []byte, ts string, body []byte) []byte {
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(ts + "." + string(body)))
	return m.Sum(nil)
}

// Sign returns the signature header value for body at time now.
func Sign(secret, body []byte, now time.Time) string {
	ts := strconv.FormatInt(now.Unix(), 10)
	return "t=" + ts + ",v1=" + hex.EncodeToString(mac(secret, ts, body))
}

// Verify checks a signature header against body.
func Verify(secret []byte, header string, body []byte, now time.Time) error {
	var ts, sig string
	for _, part := range strings.Split(header, ",") {
		k, v, _ := strings.Cut(strings.TrimSpace(part), "=")
		switch k {
		case "t":
			ts = v
		case "v1":
			sig = v
		}
	}
	unix, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || sig == "" {
		return errors.New("malformed signature header")
	}
	if d := now.Sub(time.Unix(unix, 0)); d > Tolerance || d < -Tolerance {
		return errors.New("signature timestamp outside tolerance")
	}
	got, err := hex.DecodeString(sig)
	if err != nil {
		return errors.New("malformed signature")
	}
	if !hmac.Equal(got, mac(secret, ts, body)) { // constant time
		return errors.New("signature mismatch")
	}
	return nil
}
