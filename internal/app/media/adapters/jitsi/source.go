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

var (
	errSignalling = errors.New("lost Jitsi signalling")
	errICE        = errors.New("lost Jitsi ICE connection")
	errOffer      = errors.New("expected a Jingle offer from the conference focus")
	errRoomLookup = errors.New("room lookup returned HTTP")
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
		return fmt.Errorf("encode room lookup: %w", err)
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.RoomURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create room lookup: %w", err)
	}

	request.Header.Set("Authorization", "Bearer "+s.Secret)
	request.Header.Set("Content-Type", "application/json")

	response, err := s.HTTP.Do(request)
	if err != nil {
		return fmt.Errorf("lookup room: %w", err)
	}
	defer response.Body.Close()

	switch response.StatusCode {
	case http.StatusNoContent:
		return nil
	case http.StatusNotFound:
		return media.ErrNotFound
	default:
		return fmt.Errorf("%w %d", errRoomLookup, response.StatusCode)
	}
}

func verifyCall(s *client.Session, id string, timeout time.Duration) error {
	iqID := uuid.NewString()
	query := fmt.Sprintf("<iq xmlns='jabber:client' type='get' id='%s' to='%s'><query xmlns='http://jabber.org/protocol/disco#info'/></iq>", iqID, s.RoomJID)

	reply, err := s.Conn.SendIQWait(query, iqID, timeout)
	if err != nil {
		return fmt.Errorf("verify meeting: %w", err)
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
		return fmt.Errorf("join meeting: %w", err)
	}
	defer session.Close()

	if err = verifyCall(session, call.ID, s.Timeout); err != nil {
		return err
	}

	return s.runPeer(ctx, setup, call, session, emit, wants)
}

func (s Source) runPeer(ctx, setup context.Context, call domain.Call, session *client.Session, emit func(domain.Frame), wants func(domain.Track) bool) error {
	pc, err := webrtc.NewPeerConnection(session.IceConfig())
	if err != nil {
		return fmt.Errorf("create peer connection: %w", err)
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

	if err = sources.initialize(neg.JingleStanza); err != nil {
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
			n, _, readErr := remote.Read(buf)
			if readErr != nil {
				return
			}

			sources.packet(remote, buf[:n], wants)
		}
	}

	if session.ColibriWS == "" {
		if err = session.PrepareBridgeSCTP(pc); err != nil {
			return fmt.Errorf("prepare bridge SCTP: %w", err)
		}
	}

	if err = neg.Accept(setup); err != nil {
		return fmt.Errorf("accept offer: %w", err)
	}

	if session.ColibriWS == "" {
		if err = session.WaitBridgeSCTP(setup); err != nil {
			return fmt.Errorf("wait for bridge SCTP: %w", err)
		}
	}

	const maxVideoHeight = 720
	if err = session.RequestVideo(setup, maxVideoHeight); err != nil {
		return fmt.Errorf("request video: %w", err)
	}

	return s.monitor(ctx, call, session, sources, failure)
}

func (s Source) monitor(ctx context.Context, call domain.Call, session *client.Session, sources *sources, failure <-chan struct{}) error {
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
			return errICE
		case stanza, ok := <-session.Conn.Stanzas():
			if !ok {
				return errSignalling
			}

			if err := sources.update(stanza); err != nil {
				return err
			}
		}
	}
}

func (s *sources) initialize(stanza string) error {
	var offer announcement
	if xml.Unmarshal([]byte(stanza), &offer) != nil || offer.From != s.focus || offer.Jingle.Action != "session-initiate" || offer.Jingle.SID == "" {
		return errOffer
	}

	s.sid = offer.Jingle.SID

	return s.update(stanza)
}
