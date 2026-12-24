package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/dwspurpleteam/streamapi/internal/app/actions"
	natsadapter "github.com/dwspurpleteam/streamapi/internal/app/events/adapters/nats"
	eventsgrpc "github.com/dwspurpleteam/streamapi/internal/app/events/ports/grpc"
	webhookport "github.com/dwspurpleteam/streamapi/internal/app/events/ports/webhook"
	webhookjitsi "github.com/dwspurpleteam/streamapi/internal/app/events/ports/webhook/jitsi"
	webhooklivekit "github.com/dwspurpleteam/streamapi/internal/app/events/ports/webhook/livekit"
	events "github.com/dwspurpleteam/streamapi/internal/app/events/service"
	jitsimedia "github.com/dwspurpleteam/streamapi/internal/app/media/adapters/jitsi"
	livekitadapter "github.com/dwspurpleteam/streamapi/internal/app/media/adapters/livekit"
	mediagrpc "github.com/dwspurpleteam/streamapi/internal/app/media/ports/grpc"
	media "github.com/dwspurpleteam/streamapi/internal/app/media/service"
	"github.com/dwspurpleteam/streamapi/internal/app/permissions"
	routes "github.com/dwspurpleteam/streamapi/internal/pkg/gen/routes/v1"
	pb "github.com/dwspurpleteam/streamapi/internal/pkg/gen/streamapi/v1"
)

var (
	errUnknownPlatform     = errors.New("unknown platform")
	errJitsiConfig         = errors.New("invalid Jitsi configuration")
	errPluginManagerConfig = errors.New("plugin manager address and timeout are required")
)

type app struct {
	media         *media.Manager
	publisher     *natsadapter.Publisher
	events        *events.Receiver
	dispatcher    *events.Dispatcher
	eventStreams  *eventsgrpc.Server
	webhookPath   string
	webhook       *webhookport.Handler
	streams       *mediagrpc.Server
	grpc          *grpc.Server
	http          *http.Server
	pluginManager *grpc.ClientConn
}

func newApp(c *config, logger *slog.Logger) (*app, error) {
	if c.PluginManager.Address == "" || c.PluginManager.Timeout <= 0 {
		return nil, errPluginManagerConfig
	}

	conn, err := grpc.NewClient(c.PluginManager.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("configure plugin manager: %w", err)
	}

	permissionClient := permissions.New(routes.NewRoutesServiceClient(conn), c.PluginManager.Timeout)

	var (
		source      media.Source
		verifier    webhookport.Verifier
		eventTypes  []string
		path        string
		callActions pb.ActionServiceServer
	)

	switch c.Platform {
	case "", "livekit":
		source = livekitadapter.New(c.sourceConfig(), logger)

		verifier = webhooklivekit.NewVerifier(c.LiveKit.APIKey, c.LiveKit.APISecret, c.LiveKit.EventSource, c.LiveKit.EventTypes)
		for _, value := range c.LiveKit.EventTypes {
			eventTypes = append(eventTypes, value)
		}

		path = "/webhooks/livekit"
		callActions = actions.New(lksdk.NewRoomServiceClient(c.LiveKit.URL, c.LiveKit.APIKey, c.LiveKit.APISecret), permissionClient)
	case "jitsi":
		j := c.Jitsi

		if !j.valid() {
			conn.Close()

			return nil, errJitsiConfig
		}

		source = jitsimedia.Source{
			Host: j.Host, Timeout: j.ConnectTimeout, MaxTracks: j.MaxTracks, MaxPacketBytes: j.MaxPacketBytes,
			Secret: j.Secret, RoomURL: strings.TrimSuffix(j.ActionURL, "/actions") + "/room",
			HTTP: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		}
		verifier = webhookjitsi.Verifier{Secret: j.Secret}
		eventTypes = webhookjitsi.Types
		path = "/webhooks/jitsi"
		callActions = actions.NewJitsi(j.ActionURL, j.Secret, j.Host, permissionClient)
	default:
		conn.Close()

		return nil, fmt.Errorf("%w %q", errUnknownPlatform, c.Platform)
	}

	manager := media.New(c.mediaConfig(), source)

	publisher, err := natsadapter.New(c.publisherConfig())
	if err != nil {
		_ = conn.Close()

		return nil, fmt.Errorf("configure event publisher: %w", err)
	}

	receiver := events.New(publisher, c.Events.PublishTimeout)
	hook := webhookport.New(
		verifier,
		receiver,
		c.HTTP.MaxBodyBytes,
		c.HTTP.Concurrency,
	)

	subscriber := natsadapter.NewSubscriber(
		publisher,
		natsadapter.SubscriberConfig{
			BufferEvents:      c.NATS.ConsumerBufferEvents,
			BatchBytes:        c.NATS.ConsumerBatchBytes,
			PullExpiry:        c.NATS.ConsumerPullExpiry,
			InactiveThreshold: c.NATS.ConsumerInactiveThreshold,
		},
		logger,
	)
	dispatcher := events.NewDispatcher(c.deliveryConfig(), subscriber)

	app := &app{
		pluginManager: conn,
		media:         manager,
		publisher:     publisher,
		events:        receiver,
		dispatcher:    dispatcher,
		eventStreams: eventsgrpc.New(
			dispatcher,
			c.Events.Delivery.SendTimeout,
			c.GRPC.LatencyBucketsSeconds,
			logger,
			permissionClient,
			eventTypes,
		),
		webhookPath: path,
		webhook:     hook,
		streams: mediagrpc.New(
			manager,
			c.GRPC.SendTimeout,
			c.GRPC.LatencyBucketsSeconds,
			logger,
			permissionClient,
		),
	}

	app.grpc = newGRPCServer(c.GRPC, app.streams, app.eventStreams, callActions)
	app.http = app.newHTTPServer(c.HTTP)

	return app, nil
}

func newGRPCServer(c grpcConfig, port *mediagrpc.Server, eventPort *eventsgrpc.Server, actionPort pb.ActionServiceServer) *grpc.Server {
	rpc := grpc.NewServer(
		grpc.MaxConcurrentStreams(c.MaxConcurrentStreams),
		grpc.MaxRecvMsgSize(c.MaxMessageBytes),
		grpc.StaticStreamWindowSize(c.StreamWindowBytes),
		grpc.StaticConnWindowSize(c.ConnectionWindowBytes),
		grpc.MaxSendMsgSize(c.MaxMessageBytes),
		grpc.WriteBufferSize(c.WriteBufferBytes),
		grpc.MaxHeaderListSize(c.MaxHeaderBytes),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    c.KeepaliveTime,
			Timeout: c.KeepaliveTimeout,
		}),
	)
	pb.RegisterMediaServiceServer(rpc, port)
	pb.RegisterEventServiceServer(rpc, eventPort)
	pb.RegisterActionServiceServer(rpc, actionPort)

	return rpc
}

func (c *config) deliveryConfig() events.DeliveryConfig {
	return events.DeliveryConfig{
		MaxSubscriptions: c.Events.Delivery.MaxSubscriptions,
		MaxPerCall:       c.Events.Delivery.MaxPerCall,
		MaxFilters:       c.Events.Delivery.MaxFilters,
		QueueEvents:      c.Events.Delivery.QueueEvents,
		QueueBytes:       c.Events.Delivery.QueueBytes,
		QueueAge:         c.Events.Delivery.QueueAge,
		MaxReservedBytes: c.Events.Delivery.MaxReservedBytes,
		RetryInterval:    c.NATS.RecoveryInterval,
	}
}

func (c *config) mediaConfig() media.Config {
	return media.Config{
		MaxSubscriptions: c.Media.MaxSubscriptions,
		MaxPerCall:       c.Media.MaxPerCall,

		QueuePackets: c.Media.QueuePackets,
		QueueBytes:   c.Media.QueueBytes,
		QueueAge:     c.Media.QueueAge,

		MaxReservedBytes:     c.Media.MaxReservedBytes,
		EgressBytesPerSecond: c.Media.EgressBytesPerSecond,
		EgressBurstBytes:     c.Media.EgressBurstBytes,
	}
}

func (c *config) sourceConfig() livekitadapter.Config {
	return livekitadapter.Config{
		Name:      c.Name,
		URL:       c.LiveKit.URL,
		APIKey:    c.LiveKit.APIKey,
		APISecret: c.LiveKit.APISecret,

		ConnectTimeout: c.LiveKit.ConnectTimeout,
		ReadTimeout:    c.LiveKit.ReadTimeout,

		TokenTTL:       c.LiveKit.TokenTTL,
		MaxTracks:      c.LiveKit.MaxTracks,
		MaxPacketBytes: c.LiveKit.MaxPacketBytes,
	}
}

func (c *config) publisherConfig() natsadapter.Config {
	return natsadapter.Config{
		Name:     c.Name,
		URL:      c.NATS.URL,
		Username: c.NATS.Username,
		Password: c.NATS.Password,
		Stream:   c.NATS.Stream,
		Prefix:   c.NATS.Prefix,

		MaxBytes:        c.NATS.MaxBytes,
		MaxMessageBytes: c.NATS.MaxMessageBytes,
		MaxAge:          c.NATS.MaxAge,

		DuplicateWindow: c.NATS.DuplicateWindow,
		Timeout:         c.NATS.Timeout,
		ReconnectWait:   c.NATS.ReconnectWait,
	}
}

func (j jitsiConfig) valid() bool {
	actionURL, urlErr := url.Parse(j.ActionURL)

	return j.Host != "" && len(j.Secret) >= 32 && urlErr == nil && actionURL.Host != "" &&
		(actionURL.Scheme == "http" || actionURL.Scheme == "https") &&
		actionURL.RawQuery == "" && actionURL.Fragment == "" && strings.HasSuffix(j.ActionURL, "/actions") &&
		j.ConnectTimeout > 0 && j.MaxTracks > 0 && j.MaxPacketBytes >= 12
}
