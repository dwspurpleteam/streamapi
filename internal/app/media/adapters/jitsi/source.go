package jitsi

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"sync"
	"time"

	"github.com/dwspurpleteam/streamapi/internal/app/media/domain"
	media "github.com/dwspurpleteam/streamapi/internal/app/media/service"
	"github.com/google/uuid"
	"github.com/pion/webrtc/v4"
	client "github.com/zarazaex69/j"
)

type Source struct {
	Host           string
	RoomURL        string
	Secret         string
	HTTP           *http.Client
	Timeout        time.Duration
	MaxTracks      int
	MaxPacketBytes int
}

var roomName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,199}$`)

func (s Source) preflight(ctx context.Context, call domain.Call) error {
	// The Jingle client asks Jicofo to allocate a focus even for a missing room.
	// Check the trusted room mapping before joining, then recheck over XMPP.
	body, err := json.Marshal(map[string]string{"call_id": call.ID, "room_name": call.Room})
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.RoomURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+s.Secret)
	request.Header.Set("Content-Type", "application/json")
	response, err := s.HTTP.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusNoContent:
		return nil
	case http.StatusNotFound:
		return media.ErrNotFound
	default:
		return fmt.Errorf("Jitsi room lookup returned HTTP %d", response.StatusCode)
	}
}

func verifyCall(s *client.Session, id string, timeout time.Duration) error {
	iqID := uuid.NewString()
	query := fmt.Sprintf("<iq xmlns='jabber:client' type='get' id='%s' to='%s'><query xmlns='http://jabber.org/protocol/disco#info'/></iq>", iqID, s.RoomJID)
	reply, err := s.Conn.SendIQWait(query, iqID, timeout)
	if err != nil {
		return err
	}
	var info struct {
		From   string `xml:"from,attr"`
		Type   string `xml:"type,attr"`
		Fields []struct {
			Name  string `xml:"var,attr"`
			Value string `xml:"value"`
		} `xml:"query>x>field"`
	}
	if xml.Unmarshal([]byte(reply), &info) == nil && info.From == s.RoomJID && info.Type == "result" {
		for _, f := range info.Fields {
			if f.Name == "muc#roominfo_meetingId" && f.Value == id {
				return nil
			}
		}
	}
	return media.ErrNotFound
}

func (s Source) Run(ctx context.Context, call domain.Call, emit func(domain.Frame), wants func(domain.Track) bool, _ <-chan struct{}) (runErr error) {
	defer func() {
		if runErr != nil && ctx.Err() != nil {
			runErr = ctx.Err()
			return
		}
		if runErr != nil && !errors.Is(runErr, media.ErrNotFound) && !errors.Is(runErr, media.ErrInvalid) {
			runErr = fmt.Errorf("%w: %w", media.ErrSource, runErr)
		}
	}()
	if !roomName.MatchString(call.Room) {
		return media.ErrInvalid
	}
	setup, cancel := context.WithTimeout(ctx, s.Timeout)
	defer cancel()
	if err := s.preflight(setup, call); err != nil {
		return err
	}
	session, err := client.Join(setup, client.Config{Host: s.Host, Room: call.Room, Nick: "StreamAPI"})
	if err != nil {
		return err
	}
	defer session.Close()
	if err = verifyCall(session, call.ID, s.Timeout); err != nil {
		return err
	}
	pc, err := webrtc.NewPeerConnection(session.IceConfig())
	if err != nil {
		return err
	}
	var readers sync.WaitGroup
	// Stop RTP reads and wait for callbacks before returning to the manager.
	var mu sync.Mutex
	closed := false
	defer func() {
		mu.Lock()
		closed = true
		mu.Unlock()
		_ = pc.Close()
		readers.Wait()
	}()
	sources := newSources(session.RoomJID+"/focus", s.MaxTracks, emit)
	neg := session.Negotiator()
	var offer announcement
	if xml.Unmarshal([]byte(neg.JingleStanza), &offer) != nil || offer.From != session.RoomJID+"/focus" || offer.Jingle.Action != "session-initiate" || offer.Jingle.SID == "" {
		return errors.New("expected a Jingle offer from the conference focus")
	}
	sources.sid = offer.Jingle.SID
	if err = sources.update(neg.JingleStanza); err != nil {
		return err
	}
	failure := make(chan struct{}, 1)
	fail := func() {
		select {
		case failure <- struct{}{}:
		default:
		}
	}
	neg.PC = pc
	neg.OnIceConnectionStateChange = func(state webrtc.ICEConnectionState) {
		if state == webrtc.ICEConnectionStateFailed || state == webrtc.ICEConnectionStateDisconnected {
			fail()
		}
	}
	neg.OnRemote = func(remote *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		mu.Lock()
		if closed {
			mu.Unlock()
			return
		}
		readers.Add(1)
		mu.Unlock()
		defer readers.Done()
		buf := make([]byte, s.MaxPacketBytes)
		defer sources.end(uint32(remote.SSRC()))
		for {
			n, _, err := remote.Read(buf)
			if err != nil {
				return
			}
			sources.packet(remote, buf[:n], wants)
		}
	}
	if session.ColibriWS == "" {
		if err = session.PrepareBridgeSCTP(pc); err != nil {
			return err
		}
	}
	if err = neg.Accept(setup); err != nil {
		return err
	}
	if session.ColibriWS == "" {
		if err = session.WaitBridgeSCTP(setup); err != nil {
			return err
		}
	}
	if err = session.RequestVideo(setup, 720); err != nil {
		return err
	}
	health := time.NewTicker(s.Timeout)
	defer health.Stop()
	for {
		select {
		case <-health.C:
			if err := verifyCall(session, call.ID, s.Timeout); err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		case <-failure:
			return errors.New("Jitsi ICE disconnected")
		case stanza, ok := <-session.Conn.Stanzas():
			if !ok {
				return errors.New("Jitsi signalling disconnected")
			}
			if err := sources.update(stanza); err != nil {
				return err
			}
		}
	}
}
