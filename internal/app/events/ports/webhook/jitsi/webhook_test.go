package jitsi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSignedEvent(t *testing.T) {
	body := `{"ID":"delivery","Type":"participant.joined","CallID":"one","Room":"demo","Participant":"alice","OccurredAt":"2026-12-10T12:00:00Z"}`
	mac := hmac.New(sha256.New, []byte("secret"))
	mac.Write([]byte(body))
	signature := hex.EncodeToString(mac.Sum(nil))
	for _, sig := range []string{"", signature + "00", signature} {
		r := httptest.NewRequest("POST", "/webhooks/jitsi", strings.NewReader(body))
		r.Header.Set("X-Streamapi-Signature", sig)
		e, err := (Verifier{"secret"}).Verify(r)
		if sig != signature {
			if err == nil {
				t.Fatal("accepted invalid signature")
			}
			continue
		}
		if err != nil || !e.Valid() || e.Source != "jitsi" || e.Participant != "alice" {
			t.Fatal(e, err)
		}
	}
}
