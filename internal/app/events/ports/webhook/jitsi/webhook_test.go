package jitsi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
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
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhooks/jitsi", strings.NewReader(body))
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

func TestJitsiParticipantLifecycle(t *testing.T) {
	for _, kind := range []string{"participant.reconnecting", "participant.reconnected", "participant.kicked", "participant.left"} {
		t.Run(kind, func(t *testing.T) {
			body := `{"ID":"delivery","Type":"` + kind + `","CallID":"one","Room":"demo","Participant":"alice","OccurredAt":"2026-12-10T12:00:00Z"}`
			mac := hmac.New(sha256.New, []byte("secret"))
			mac.Write([]byte(body))
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhooks/jitsi", strings.NewReader(body))
			r.Header.Set("X-Streamapi-Signature", hex.EncodeToString(mac.Sum(nil)))

			event, err := (Verifier{"secret"}).Verify(r)
			if err != nil || !event.Valid() || event.Type != kind || event.Participant != "alice" || event.CallID != "one" {
				t.Fatal(event, err)
			}
		})
	}
}
