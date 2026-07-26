package engine

import (
	"context"
	"telemetry-engine/internal/config"
	"telemetry-engine/internal/handlers"
	"telemetry-engine/internal/timebuffer"
	"telemetry-engine/internal/transport"

	"github.com/redis/go-redis/v9"
)

type Server struct {
	config *config.Config
	transport *transport.UDPTransport
	redis *redis.Client
}

type ServerDependencies struct {
	Redis *redis.Client
}

func NewServer(cfg *config.Config, Dependencies ServerDependencies) Server {
	return Server{
		config: cfg,
		transport: transport.NewUDPTransport(cfg.AppHost + ":" + cfg.AppPort),
		redis: Dependencies.Redis,
	}
}

func (s *Server) Start(ctx context.Context) error {
	if err := s.transport.Start(ctx); err != nil {
		return err
	}

	packetHandler := handlers.NewPacketHandler(handlers.PacketDependencies{
		Redis: s.redis,
		TimeBuffer: timebuffer.NewTimeBuffer(ctx, s.redis),
	})

	for i := 1; i <= s.config.WorkerPoolSize; i++ {
		go func() {
			for packet := range s.transport.IncomingPackets {
				packetHandler.Handle(ctx, &packet)
			}
		}()
	}

	return nil
}

func (s *Server) Stop() error {
	return s.transport.Stop()
}