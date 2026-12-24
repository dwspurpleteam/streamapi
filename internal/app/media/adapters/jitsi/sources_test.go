package jitsi

import (
	"testing"

	"github.com/dwspurpleteam/streamapi/internal/app/media/domain"
)

func TestSourcesFollowFocusAndSession(t *testing.T) {
	var ended []*domain.Track

	s := newSources("room@muc/focus", 1, func(f domain.Frame) {
		if f.Ended {
			ended = append(ended, f.Track)
		}
	})
	s.sid = "meeting"
	stanza := func(from, sid, action, source string) string {
		return "<iq from='" + from + "'><jingle xmlns='urn:xmpp:jingle:1' sid='" + sid + "' action='" + action + "'>" + source + "</jingle></iq>"
	}

	compact := `<json-message xmlns="http://jitsi.org/jitmeet">{"sources":{"alice":[[{"s":10,"n":"alice-v0","v":"d"}],[],[]]}}</json-message>`
	for _, raw := range []string{stanza("room@muc/alice", s.sid, "source-add", compact), stanza(s.focus, "other", "source-add", compact)} {
		if err := s.update(raw); err != nil || len(s.tracks) != 0 {
			t.Fatal("untrusted source accepted", err)
		}
	}

	if err := s.update(stanza(s.focus, s.sid, "source-add", compact)); err != nil {
		t.Fatal(err)
	}

	track := s.tracks[10]
	if track == nil || track.Participant != "alice" || track.Source != domain.ScreenShare {
		t.Fatalf("invalid track: %+v", track)
	}

	s.active[10] = track

	const audio = `<content><description><source ssrc="11" name="bob-a0"><ssrc-info owner="bob"/></source></description></content>`
	if err := s.update(stanza(s.focus, s.sid, "source-add", audio)); err == nil {
		t.Fatal("expected source limit")
	}

	if err := s.update(stanza(s.focus, s.sid, "source-remove", compact)); err != nil || len(s.tracks) != 0 || len(ended) != 1 {
		t.Fatal("expected track end", err)
	}

	if err := s.update(stanza(s.focus, s.sid, "source-add", audio)); err != nil || s.tracks[11].ID != "bob-a0" {
		t.Fatal("XML add failed", err)
	}
}

func TestMixedAudioRequiresBothPermissions(t *testing.T) {
	track := domain.Track{Kind: domain.Audio, Source: domain.Microphone, RequiredSources: 1<<domain.Microphone | 1<<domain.ScreenShareAudio}
	for _, mask := range []uint8{1 << domain.Microphone, 1 << domain.ScreenShareAudio, 1 << domain.Camera} {
		if (domain.Selection{Sources: mask}).Matches(track) {
			t.Fatal("mixed source allowed", mask)
		}
	}

	if !(domain.Selection{Sources: track.RequiredSources}).Matches(track) {
		t.Fatal("mixed source rejected")
	}
}
