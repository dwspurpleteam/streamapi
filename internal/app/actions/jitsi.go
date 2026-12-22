package actions

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	jitsi "github.com/zarazaex69/j"

	pb "github.com/dwspurpleteam/streamapi/internal/pkg/gen/streamapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Jitsi struct {
	pb.UnimplementedActionServiceServer

	url, secret, host string
	client            *http.Client
	permissions       ActionPermissions
}

func NewJitsi(url, secret, host string, permissions ActionPermissions) *Jitsi {
	return &Jitsi{
		url: url, secret: secret, host: host, permissions: permissions,
		client: &http.Client{Timeout: actionTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
}

func (s *Jitsi) SendEvent(ctx context.Context, r *pb.SendEventRequest) (*pb.SendEventResponse, error) {
	if _, err := validateEvent(r); err != nil {
		return nil, err
	}

	if err := s.permissions.Action(ctx, r.GetCallId(), r.GetActivationId(), r.GetEventName()); err != nil {
		return nil, fmt.Errorf("check action permission: %w", err)
	}

	input := struct {
		*pb.SendEventRequest

		Permissions *permissionsPatch `json:"permissions,omitempty"`
	}{SendEventRequest: r}
	if r.GetEventName() == updatePermissionsEvent {
		patch, err := parsePermissionsPatch(r.GetData())
		if err != nil {
			return nil, err
		}

		input.Permissions = &patch
	}

	body, err := json.Marshal(input)
	if err != nil || len(body) > maxEventBytes {
		return nil, status.Error(codes.InvalidArgument, "event too large")
	}

	ctx, cancel := context.WithTimeout(ctx, actionTimeout)
	defer cancel()

	response, err := s.post(ctx, s.url, body)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()

	if response.StatusCode == http.StatusOK && r.GetEventName() == muteMicrophoneEvent {
		const maxRoomResponseBytes = 2048

		var resolved struct {
			Room string `json:"room"`
		}
		if err = json.NewDecoder(io.LimitReader(response.Body, maxRoomResponseBytes)).Decode(&resolved); err != nil || !jitsiRoom.MatchString(resolved.Room) {
			return nil, status.Error(codes.Unavailable, "invalid Jitsi room response")
		}

		if err = s.mute(ctx, resolved.Room, r); err != nil {
			return nil, err
		}

		return &pb.SendEventResponse{}, nil
	}

	switch response.StatusCode {
	case http.StatusNoContent:
		return &pb.SendEventResponse{}, nil
	case http.StatusBadRequest:
		return nil, status.Error(codes.InvalidArgument, "invalid Jitsi action")
	case http.StatusNotFound:
		return nil, status.Error(codes.NotFound, "unknown meeting or endpoint")
	case http.StatusConflict:
		return nil, status.Error(codes.Aborted, "another permissions update is in progress")
	case http.StatusNotImplemented:
		return nil, status.Error(codes.Unimplemented, "action unavailable for Jitsi")
	default:
		return nil, status.Error(codes.Unavailable, "Prosody rejected action")
	}
}

var jitsiRoom = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,199}$`)

func (s *Jitsi) post(ctx context.Context, url string, body []byte) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, status.Error(codes.Internal, "invalid Jitsi action URL")
	}

	request.Header.Set("Authorization", "Bearer "+s.secret)
	request.Header.Set("Content-Type", "application/json")

	response, err := s.client.Do(request)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "Prosody unavailable")
	}

	return response, nil
}

func (s *Jitsi) mute(ctx context.Context, room string, r *pb.SendEventRequest) error {
	session, err := jitsi.Join(ctx, jitsi.Config{Host: s.host, Room: room, Nick: "StreamAPI moderator"})
	if err != nil {
		return status.Error(codes.Unavailable, "moderation session unavailable")
	}
	defer session.Close()

	body, err := json.Marshal(map[string]string{"call_id": r.GetCallId(), "session_jid": session.JID, "nick": session.Conn.Nick()})
	if err != nil {
		return status.Error(codes.Internal, "invalid moderation session")
	}

	response, err := s.post(ctx, strings.TrimSuffix(s.url, "/actions")+"/moderator", body)
	if err != nil {
		return err
	}

	response.Body.Close()

	if response.StatusCode != http.StatusNoContent {
		return status.Error(codes.FailedPrecondition, "moderation session not authorized in this meeting")
	}

	// Encode both addresses as XML attributes. The target endpoint is supplied by the plugin.
	type mute struct {
		XMLName xml.Name `xml:"http://jitsi.org/jitmeet/audio mute"`
		Target  string   `xml:"jid,attr"`
		Value   string   `xml:",chardata"`
	}

	iqID := uuid.NewString()
	iq := struct {
		XMLName xml.Name `xml:"jabber:client iq"`
		To      string   `xml:"to,attr"`
		ID      string   `xml:"id,attr"`
		Type    string   `xml:"type,attr"`
		Mute    mute     `xml:"http://jitsi.org/jitmeet/audio mute"`
	}{To: session.RoomJID + "/focus", ID: iqID, Type: "set", Mute: mute{Target: session.RoomJID + "/" + r.GetParticipantIds()[0], Value: "true"}}

	stanza, err := xml.Marshal(iq)
	if err != nil {
		return status.Error(codes.InvalidArgument, "invalid mute target")
	}

	deadline, _ := ctx.Deadline()

	raw, err := session.Conn.SendIQWait(string(stanza), iqID, time.Until(deadline))
	if err != nil {
		return status.Error(codes.Unavailable, "mute request failed")
	}

	var result struct {
		From string `xml:"from,attr"`
		Type string `xml:"type,attr"`
	}
	if xml.Unmarshal([]byte(raw), &result) != nil || result.From != iq.To || result.Type != "result" {
		return status.Error(codes.FailedPrecondition, "Jicofo rejected mute request")
	}

	return nil
}
