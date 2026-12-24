package jitsi

import (
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/dwspurpleteam/streamapi/internal/app/media/domain"
	"github.com/pion/webrtc/v4"
)

var (
	errSourceLimit = errors.New("reached Jitsi source limit")
	errTerminated  = errors.New("conference focus terminated Jitsi session")
)

type signalSource struct {
	SSRC      uint32 `json:"s" xml:"ssrc,attr"`
	Name      string `json:"n" xml:"name,attr"`
	VideoType string `json:"v" xml:"videoType,attr"`
	Info      struct {
		Owner string `xml:"owner,attr"`
	} `json:"-" xml:"ssrc-info"`
}

type announcement struct {
	XMLName xml.Name `xml:""`
	Type    string   `xml:"type,attr"`
	From    string   `xml:"from,attr"`
	Jingle  struct {
		Action  string         `xml:"action,attr"`
		SID     string         `xml:"sid,attr"`
		Sources []signalSource `xml:"content>description>source"`
		JSON    string         `xml:"json-message"`
	} `xml:"urn:xmpp:jingle:1 jingle"`
	JSON string `xml:"json-message"`
}

type sources struct {
	mu         sync.Mutex
	focus, sid string
	limit      int
	next       uint32
	tracks     map[uint32]*domain.Track
	active     map[uint32]*domain.Track
	emit       func(domain.Frame)
}

func newSources(focus string, limit int, emit func(domain.Frame)) *sources {
	return &sources{focus: focus, limit: limit, tracks: make(map[uint32]*domain.Track), active: make(map[uint32]*domain.Track), emit: emit}
}

func (s *sources) update(raw string) error {
	var iq announcement
	if xml.Unmarshal([]byte(raw), &iq) != nil {
		return nil
	}

	if iq.XMLName.Local == "presence" && iq.Type == "unavailable" {
		room, _, _ := strings.Cut(s.focus, "/")
		if participant, ok := strings.CutPrefix(iq.From, room+"/"); ok {
			s.mu.Lock()
			defer s.mu.Unlock()

			for ssrc, track := range s.tracks {
				if track.Participant == participant {
					s.endLocked(ssrc)
					delete(s.tracks, ssrc)
				}
			}
		}

		return nil
	}

	if iq.From != s.focus || iq.Jingle.SID != s.sid || s.sid == "" {
		return nil
	}

	switch iq.Jingle.Action {
	case "session-terminate":
		return errTerminated
	case "session-initiate", "source-add", "source-remove":
	default:
		return nil
	}

	signals, err := iq.signals()
	if err != nil {
		return err
	}

	return s.apply(signals, iq.Jingle.Action == "source-remove")
}

func (s *sources) apply(signals []signalSource, remove bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, src := range signals {
		old := s.tracks[src.SSRC]
		if remove {
			if old != nil && old.Participant == endpointID(src.Info.Owner) {
				s.endLocked(src.SSRC)
				delete(s.tracks, src.SSRC)
			}

			continue
		}

		if src.SSRC == 0 || src.Info.Owner == "" || src.Name == "" || src.Info.Owner == "jvb" {
			continue
		}

		source := uint8(0)
		if src.VideoType == "desktop" || src.VideoType == "d" {
			source = domain.ScreenShare
		}

		if old != nil && old.ID == src.Name && old.Participant == endpointID(src.Info.Owner) && old.Source == source {
			continue
		}

		if old == nil && len(s.tracks) >= s.limit {
			return errSourceLimit
		}

		s.endLocked(src.SSRC)
		s.next++
		s.tracks[src.SSRC] = &domain.Track{Handle: s.next, ID: src.Name, Participant: endpointID(src.Info.Owner), Source: source}
	}

	return nil
}

func endpointID(owner string) string {
	_, resource, full := strings.Cut(owner, "/")
	if full {
		return resource
	}

	return owner
}

func (s *sources) endLocked(ssrc uint32) {
	if t := s.active[ssrc]; t != nil {
		s.emit(domain.Frame{Track: t, Ended: true, ReceivedAt: time.Now()})
		delete(s.active, ssrc)
	}
}

func (s *sources) end(ssrc uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.endLocked(ssrc)
}

func (s *sources) packet(remote *webrtc.TrackRemote, data []byte, wants func(domain.Track) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	ssrc := uint32(remote.SSRC())

	base := s.tracks[ssrc]
	if base == nil {
		return
	}

	track := s.active[ssrc]
	if track == nil {
		track = remoteTrack(*base, remote)
	}

	if !wants(*track) {
		s.endLocked(ssrc)

		return
	}

	s.active[ssrc] = track
	s.emit(domain.Frame{Track: track, Data: append([]byte(nil), data...), ReceivedAt: time.Now()})
}

func (iq *announcement) signals() ([]signalSource, error) {
	signals := iq.Jingle.Sources

	compact := iq.Jingle.JSON
	if compact == "" {
		compact = iq.JSON
	}

	if compact == "" {
		return signals, nil
	}

	var payload struct {
		Sources map[string][]json.RawMessage `json:"sources"`
	}
	if err := json.Unmarshal([]byte(compact), &payload); err != nil {
		return nil, fmt.Errorf("invalid Jitsi sources: %w", err)
	}

	for owner, groups := range payload.Sources {
		// Jicofo sends [video sources, video groups, audio sources, audio groups].
		for index, group := range groups {
			if index != 0 && index != 2 {
				continue
			}

			var entries []signalSource
			if err := json.Unmarshal(group, &entries); err != nil {
				return nil, fmt.Errorf("decode source group: %w", err)
			}

			for _, entry := range entries {
				entry.Info.Owner = owner
				signals = append(signals, entry)
			}
		}
	}

	return signals, nil
}

func remoteTrack(t domain.Track, remote *webrtc.TrackRemote) *domain.Track {
	codec := remote.Codec()
	t.MIME = codec.MimeType
	t.ClockRate = codec.ClockRate
	t.Channels = uint32(codec.Channels)

	t.FMTP = codec.SDPFmtpLine
	if remote.Kind() == webrtc.RTPCodecTypeAudio {
		t.Kind = domain.Audio
		t.Source = domain.Microphone
		t.RequiredSources = 1<<domain.Microphone | 1<<domain.ScreenShareAudio
	} else {
		t.Kind = domain.Video
		if t.Source == 0 {
			t.Source = domain.Camera
		}
	}

	return &t
}
