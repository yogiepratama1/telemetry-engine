package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"runtime"
	"syscall"

	"telemetry-engine/internal/cache"
	"telemetry-engine/internal/config"
	"telemetry-engine/internal/engine"
)

func main() {
	benchmark := flag.Bool("benchmark", false, "Benchmark the server engine with simulator")
	withoutBufferPool := flag.Bool("without-buffer-pool", false, "Disable the UDP buffer pool")
	flag.Parse()

	ctx, cancel := context.WithCancel(context.Background())
	cfg := config.LoadConfig()

	srv := engine.NewServer(cfg, engine.ServerDependencies{
		Redis:          cache.NewRedisClient(cfg),
		WithBufferPool: !*withoutBufferPool,
	})

	if err := srv.Start(ctx); err != nil {
		log.Fatalf("Error starting server %v", err.Error())
	}

	sigChan := make(chan os.Signal, 1)
	sigBnchChan := make(chan bool, 1)
	benchmarkDone := make(chan struct{})
	signal.Notify(sigChan, syscall.SIGTERM, syscall.SIGINT)

	log.Println("UDP server running on " + cfg.AppHost + ":" + cfg.AppPort)

	if *benchmark == true {
		log.Printf("Starting Benchmark")
		go func() {
			<-sigBnchChan
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			printBenchmarkResult(&m)
			close(benchmarkDone)
		}()
	}

	<-sigChan
	if *benchmark {
		sigBnchChan <- true
		<-benchmarkDone
	}
	srv.Stop()
	log.Println("Shutting down server")

	cancel()

	log.Println("Server has been stopped")
}

func printBenchmarkResult(m *runtime.MemStats) {
	log.Printf("Starting Benchmark")
	log.Printf("=========================================")
	log.Printf("Benchmark Summary")
	log.Printf("Allocated Memory   : %.2f MB", float64(m.Alloc)/1024/1024)
	log.Printf("Total Allocations  : %.2f MB", float64(m.TotalAlloc)/1024/1024)
	log.Printf("=========================================")
}
