# Telemetry UDP Ingress Engine

A high-performance, concurrent UDP ingestion engine written in Go. This service is designed to receive high-frequency, massive-scale telemetry data (e.g., IoT GPS tracking data from fleet vehicles), validate it, and persist it into a fast datastore like Redis.

## Features & Architecture

This project was built with a strong focus on high throughput, zero-allocation network reads, and robust concurrency patterns:

- **Extreme Throughput & Memory Efficiency**: Engineered to comfortably handle **10,000+ Requests Per Second (RPS)** with a minuscule memory footprint. By leveraging bounded channels and a highly optimized object pool, the application caps its UDP buffer memory usage to **~20 MB** even under maximum load, completely eliminating memory leaks and Out-Of-Memory (OOM) risks.
- **Zero-Allocation Network I/O**: Implements a `sync.Pool` with static-sized raw byte pointers to eliminate Garbage Collection (GC) overhead during high-speed network reads.
- **Producer-Consumer Worker Pool**: Separates network ingestion from business logic. The UDP listener (Producer) rapidly places incoming packets into a buffered channel, acting as a shock absorber during burst traffic. A scalable pool of Go workers (Consumers) parses the payload and executes I/O-bound tasks concurrently.
- **State Validation (The "Time Machine" Fix)**: Includes a state-aware time buffer to intelligently reject delayed or out-of-order UDP packets commonly caused by unreliable network conditions, ensuring the downstream datastore always reflects the true latest state.
- **Clean Architecture**: Follows idiomatic Go standard project layout, separating binary entry points (`cmd/`) from protected business logic (`internal/`).
- **Dependency Injection**: Configurations and datastore clients are injected at the server level, making the codebase testable and decoupled.

## Project Structure

```text
├── cmd/
│   ├── engine/       # Main ingress engine application
│   └── simulator/    # Load generator mimicking IoT device traffic
├── internal/
│   ├── cache/        # Redis pipelining and cache implementation
│   ├── config/       # Environment variables loader
│   ├── domain/       # Core business entities (e.g., TelemetryPayload)
│   ├── engine/       # Server lifecycle & worker orchestration
│   ├── handlers/     # Business logic & payload processing
│   ├── timebuffer/   # Concurrency-safe state validation logic
│   └── transport/    # UDP network layer & connection management
```

## Running the Application

1. Make sure you have a local Redis instance running.
2. Clone this repository.
3. Start the ingress engine:
   ```bash
   go run ./cmd/engine/main.go
   ```
4. In a separate terminal, start the load simulator to generate test traffic:
   ```bash
   # Run with default settings
   go run ./cmd/simulator/main.go

   # Or run a targeted load test (e.g., 10,000 RPS for 10 seconds)
   go run ./cmd/simulator/main.go --rps=10000 --duration=10s --delayed-rate=5 --junk-rate=2
   ```

   The simulator features an advanced test harness to stress-test the engine's resilience by intentionally injecting network anomalies:
   - **`--delayed-rate` (Out-of-Order Packets)**: Simulates unreliable networks (like a truck driving through a tunnel) by sending telemetry data with stale timestamps from the past. The engine intelligently rejects these to ensure time always moves forward.
   - **`--junk-rate` (Malformed Payloads)**: Injects corrupted JSON or random raw bytes to test the engine's error-handling and ensure it doesn't crash or leak memory when parsing bad data.
   
   Upon completion, the simulator provides a detailed final report showing actual RPS achieved, total packets sent, memory allocations, and CPU usage.

## Tech Stack
- Go (Golang)
- UDP (User Datagram Protocol)
- Redis (`go-redis/v9`)

## Motivation
This engine was designed as a core infrastructural component to solve the challenge of dropping packets during extreme traffic spikes in IoT telemetry systems, providing a resilient and blazingly fast ingress layer.
