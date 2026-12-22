package jitsi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/dwspurpleteam/streamapi/internal/app/events/domain"
	"github.com/dwspurpleteam/streamapi/internal/app/events/ports/webhook"
)

var Types = []string{
	"call.started", "call.ended", "participant.joined", "participant.left",
	"participant.reconnecting", "participant.reconnected", "participant.kicked",
	"track.published", "track.unpublished",
}

type Verifier struct{ Secret string }

func (v Verifier) Verify(r *http.Request) (domain.Event, error) {
	var event domain.Event
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return event, err
	}
	mac := hmac.New(sha256.New, []byte(v.Secret))
	mac.Write(body)
	signature, err := hex.DecodeString(r.Header.Get("X-Streamapi-Signature"))
	if v.Secret == "" || err != nil || !hmac.Equal(signature, mac.Sum(nil)) {
		return event, errors.New("invalid Jitsi signature")
	}
	if err = json.Unmarshal(body, &event); err != nil {
		return event, err
	}
	event.Source = "jitsi"
	for _, name := range Types {
		if event.Type == name {
			return event, nil
		}
	}
	return event, webhook.ErrIgnored
}
