package engine

import (
	"context"
	"log"
	"sync"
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

	var wg sync.WaitGroup
	for i := 1; i <= s.config.WorkerPoolSize; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case packet, ok := <- s.transport.IncomingPackets:
					if !ok {
						return
					}
					packetHandler.Handle(ctx, &packet)
				}
			}
		}()
	}

	go func() {
		wg.Wait()
		log.Println("Worker stopped gracefully")
	}()

	return nil
}

func (s *Server) Stop() error {
	return s.transport.Stop()
}