// Local-only RoutesService for testing a single explicitly selected meeting.
package main

import (
	"context"
	"crypto/subtle"
	"flag"
	"log"
	"net"
	"os"
	"strings"

	routes "github.com/dwspurpleteam/streamapi/internal/pkg/gen/routes/v1"
	"google.golang.org/grpc"
)

type fixture struct {
	routes.UnimplementedRoutesServiceServer

	file, secret string
}
type credential interface {
	GetCallId() string
	GetActivationId() string
	GetActivationSecret() string
}

func (s fixture) allowed(r credential) bool {
	id, err := os.ReadFile(s.file)

	return err == nil && r.GetCallId() != "" && strings.TrimSpace(string(id)) == r.GetCallId() &&
		r.GetActivationId() == "00000000-0000-4000-8000-000000000001" &&
		subtle.ConstantTimeCompare([]byte(s.secret), []byte(r.GetActivationSecret())) == 1
}

func (s fixture) CheckEventPermission(_ context.Context, r *routes.CheckEventPermissionRequest) (*routes.CheckEventPermissionResponse, error) {
	return &routes.CheckEventPermissionResponse{CanSend: s.allowed(r), EventType: r.GetEventType()}, nil
}

func (s fixture) CheckMediaPermission(_ context.Context, r *routes.CheckMediaPermissionRequest) (*routes.CheckMediaPermissionResponse, error) {
	return &routes.CheckMediaPermissionResponse{CanSend: s.allowed(r), MediaType: r.GetMediaType()}, nil
}

func (s fixture) CheckActionPermission(_ context.Context, r *routes.CheckActionPermissionRequest) (*routes.CheckActionPermissionResponse, error) {
	return &routes.CheckActionPermissionResponse{Allowed: s.allowed(r)}, nil
}

func main() {
	file := flag.String("call-file", "/fixture/call-id", "file containing the authorized meeting ID")

	flag.Parse()

	secret := os.Getenv("FIXTURE_SECRET")

	const minSecretLength = 32
	if len(secret) < minSecretLength {
		log.Fatal("FIXTURE_SECRET must be set")
	}

	var listener net.ListenConfig

	l, err := listener.Listen(context.Background(), "tcp", ":9000")
	if err != nil {
		log.Fatal(err)
	}

	server := grpc.NewServer()
	routes.RegisterRoutesServiceServer(server, fixture{file: *file, secret: secret})
	log.Fatal(server.Serve(l))
}
