package jitsi_test

import (
	"context"
	"os"
	"testing"
	"time"

	pb "github.com/dwspurpleteam/streamapi/internal/pkg/gen/streamapi/v1"
	"github.com/pion/rtp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Run against the local compose stack with a participant publishing both audio and camera.
func TestMeeting(t *testing.T) {
	if os.Getenv("JITSI_SMOKE") != "1" {
		t.Skip("requires a live local meeting")
	}

	call, endpoint := os.Getenv("CALL"), os.Getenv("ENDPOINT")
	if call == "" || endpoint == "" || os.Getenv("TOKEN") == "" {
		t.Fatal("set CALL, ENDPOINT and TOKEN")
	}

	conn, err := grpc.NewClient("127.0.0.1:19090", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
	defer cancel()

	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+os.Getenv("TOKEN"), "x-call-id", call))

	const activation = "00000000-0000-4000-8000-000000000001"

	events, err := pb.NewEventServiceClient(conn).Subscribe(ctx, &pb.SubscribeEventsRequest{CallId: call, ActivationId: activation, EventTypes: []string{"participant.joined"}})
	if err != nil {
		t.Fatal(err)
	}

	if _, err = events.Header(); err != nil {
		t.Fatal(err)
	}

	actions := pb.NewActionServiceClient(conn)

	action := &pb.SendEventRequest{CallId: call, ActivationId: activation, ParticipantIds: []string{endpoint}, EventName: "result.subtitles", Data: "local smoke test"}
	if _, err = actions.SendEvent(ctx, action); err != nil {
		t.Fatal(err)
	}

	action.ParticipantIds = []string{"absent-smoke-endpoint"}
	if _, err = actions.SendEvent(ctx, action); status.Code(err) != codes.NotFound {
		t.Fatal("expected unknown recipient", err)
	}

	media := pb.NewMediaServiceClient(conn)

	checkWrongRoom(t, ctx, media, call, activation)

	stream, err := media.Subscribe(ctx, &pb.SubscribeRequest{CallId: call, RoomName: "demo", ParticipantId: endpoint, ActivationId: "00000000-0000-4000-8000-000000000001"})
	if err != nil {
		t.Fatal(err)
	}

	checkTracks(t, stream, endpoint)

	joined, err := events.Recv()
	if err != nil {
		t.Fatal(err)
	}

	if joined.GetSource() != "jitsi" || joined.GetCallId() != call || joined.GetType() != "participant.joined" || joined.GetParticipantId() == "" {
		t.Fatal("unexpected event", joined)
	}

	t.Logf("received %s for %s", joined.GetType(), joined.GetParticipantId())

	action.ParticipantIds = []string{endpoint}
	if os.Getenv("JITSI_PERMISSIONS") == "1" {
		checkPermissions(t, ctx, actions, action, stream)

		return
	}

	if os.Getenv("JITSI_TEST_MUTE") == "1" {
		action.EventName = "microphone.mute"

		action.Data = ""
		if _, err := actions.SendEvent(ctx, action); err != nil {
			t.Fatal(err)
		}
	}
}

func checkTracks(t *testing.T, stream pb.MediaService_SubscribeClient, endpoint string) {
	t.Helper()

	tracks := make(map[uint32]*pb.TrackInfo)

	seen := make(map[pb.MediaKind]bool)
	for !seen[pb.MediaKind_MEDIA_KIND_AUDIO] || !seen[pb.MediaKind_MEDIA_KIND_VIDEO] {
		msg, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}

		if track := msg.GetTrack(); track != nil {
			if track.GetParticipantId() != endpoint || track.GetTrackId() == "" || track.GetMimeType() == "" {
				t.Fatal("unexpected track", track)
			}

			tracks[track.GetHandle()] = track
		}

		if p := msg.GetPacket(); p != nil {
			tinfo := tracks[p.GetHandle()]
			if tinfo == nil {
				t.Fatal("missing TrackInfo")
			}

			var packet rtp.Packet
			if err = packet.Unmarshal(p.GetRtp()); err != nil || len(packet.Payload) == 0 {
				t.Fatal("invalid RTP", err)
			}

			if !seen[tinfo.GetKind()] {
				t.Logf("%s -> %s (%s)", tinfo.GetParticipantId(), tinfo.GetTrackId(), tinfo.GetMimeType())
			}

			seen[tinfo.GetKind()] = true
		}
	}
}

func checkPermissions(t *testing.T, ctx context.Context, actions pb.ActionServiceClient, action *pb.SendEventRequest, stream pb.MediaService_SubscribeClient) {
	t.Helper()

	action.EventName = "participant.permissions.update"

	action.Data = `{"canPublish":false,"canSubscribe":false,"canPublishData":false,"canUpdateMetadata":false}`
	if _, err := actions.SendEvent(ctx, action); err != nil {
		t.Fatal(err)
	}

	defer func() {
		action.Data = `{"canPublish":true,"canSubscribe":true,"canPublishData":true,"canUpdateMetadata":true}`
		if _, err := actions.SendEvent(ctx, action); err != nil {
			t.Error("restore permissions:", err)
		}
	}()
	// Drain packets already queued before the bridge acknowledged the change.
	deadline := time.Now().Add(700 * time.Millisecond)

	quiet := time.NewTimer(1600 * time.Millisecond)
	defer quiet.Stop()

	received := make(chan error, 1)

	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				received <- err

				return
			}

			if msg.GetPacket() != nil && time.Now().After(deadline) {
				received <- context.Canceled

				return
			}
		}
	}()

	select {
	case err := <-received:
		t.Fatalf("expected a quiet, open stream after revoking publishing: %v", err)
	case <-quiet.C:
		t.Log("RTP stopped on the existing stream after revoking canPublish")
	}
}

func checkWrongRoom(t *testing.T, ctx context.Context, media pb.MediaServiceClient, call, activation string) {
	t.Helper()

	wrongRoom, err := media.Subscribe(ctx, &pb.SubscribeRequest{CallId: call, RoomName: "unrelated-test-room", ActivationId: activation})
	if err != nil {
		t.Fatal(err)
	}

	if _, err = wrongRoom.Recv(); status.Code(err) != codes.NotFound {
		t.Fatal("expected wrong room to be rejected", err)
	}
}
