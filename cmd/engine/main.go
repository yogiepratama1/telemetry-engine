package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"telemetry-engine/internal/cache"
	"telemetry-engine/internal/config"
	"telemetry-engine/internal/engine"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	cfg := config.LoadConfig()

	srv := engine.NewServer(cfg, engine.ServerDependencies{
		Redis: cache.NewRedisClient(cfg),
	})

	if err := srv.Start(ctx); err != nil {
		log.Fatalf("Error starting server %v", err.Error())
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGTERM, syscall.SIGINT)

	fmt.Println("UDP server running on " + cfg.AppHost + ":" + cfg.AppPort)
	
	<-sigChan

	fmt.Println("Shutting down server")

	cancel()

	fmt.Println("Server shutted down")
}