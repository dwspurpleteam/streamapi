package jitsi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/dwspurpleteam/streamapi/internal/app/events/domain"
	"github.com/dwspurpleteam/streamapi/internal/app/events/ports/webhook"
)

var errSignature = errors.New("invalid Jitsi signature")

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
		return event, fmt.Errorf("read Jitsi webhook: %w", err)
	}

	mac := hmac.New(sha256.New, []byte(v.Secret))
	mac.Write(body)

	signature, err := hex.DecodeString(r.Header.Get("X-Streamapi-Signature"))
	if v.Secret == "" || err != nil || !hmac.Equal(signature, mac.Sum(nil)) {
		return event, errSignature
	}

	var payload struct {
		ID          string    `json:"id"`
		Type        string    `json:"type"`
		CallID      string    `json:"callId"`
		Room        string    `json:"room"`
		Participant string    `json:"participant"`
		Track       string    `json:"track"`
		OccurredAt  time.Time `json:"occurredAt"`
	}
	if err = json.Unmarshal(body, &payload); err != nil {
		return event, fmt.Errorf("decode Jitsi webhook: %w", err)
	}

	event = domain.Event{
		ID: payload.ID, Type: payload.Type, Source: "jitsi", CallID: payload.CallID,
		Room: payload.Room, Participant: payload.Participant, Track: payload.Track, OccurredAt: payload.OccurredAt,
	}
	if slices.Contains(Types, event.Type) {
		return event, nil
	}

	return event, webhook.ErrIgnored
}
