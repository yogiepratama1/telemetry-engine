package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// TelemetryPayload defines the data contract sent by each IoT truck device.
type TelemetryPayload struct {
	DeviceID   string  `json:"device_id"`
	Timestamp  int64   `json:"timestamp"`
	Lat        float64 `json:"lat"`
	Long       float64 `json:"long"`
	Speed      float64 `json:"speed"`
	EngineTemp int     `json:"engine_temp"`
}

// TruckState tracks the continuous real-time movement and state of a simulated vehicle.
type TruckState struct {
	ID         string
	Lat        float64
	Long       float64
	Speed      float64 // in km/h
	Heading    float64 // angle in radians (0 to 2*PI)
	EngineTemp int     // in °C
}

func main() {
	targetHost := flag.String("target", "127.0.0.1:8080", "Target UDP server address")
	numTrucks := flag.Int("trucks", 10000, "Number of trucks to simulate")
	sendInterval := flag.Duration("interval", 100*time.Millisecond, "Interval between batch sends")
	outOfOrderRate := flag.Int("out-of-order-rate", 5, "Percentage (0-100) of out-of-order timestamp packets")
	junkRate := flag.Int("junk-rate", 2, "Percentage (0-100) of corrupted/junk packets")
	flag.Parse()

	log.Printf("=========================================================")
	log.Printf("🚚 Dynamic Fleet Telemetry Load Generator Starting")
	log.Printf("Target Server    : %s", *targetHost)
	log.Printf("Fleet Size       : %d trucks", *numTrucks)
	log.Printf("Send Interval    : %v", *sendInterval)
	log.Printf("Out-Of-Order Rate: %d%% | Junk Data Rate: %d%%", *outOfOrderRate, *junkRate)
	log.Printf("=========================================================")

	targetAddr, err := net.ResolveUDPAddr("udp", *targetHost)
	if err != nil {
		log.Fatalf("Failed to resolve UDP address: %v", err)
	}

	conn, err := net.DialUDP("udp", nil, targetAddr)
	if err != nil {
		log.Fatalf("Failed to dial UDP target %s: %v", *targetHost, err)
	}
	defer conn.Close()

	// Base starting coordinates (Jakarta area)
	baseLat := -6.200000
	baseLong := 106.816666

	// Initialize fleet with random initial positions, headings, and speeds
	trucks := make([]*TruckState, *numTrucks)
	for i := 0; i < *numTrucks; i++ {
		trucks[i] = &TruckState{
			ID:         fmt.Sprintf("TRUCK-%04d", i+1),
			Lat:        baseLat + (rand.Float64()-0.5)*0.2, // ~20km spread
			Long:       baseLong + (rand.Float64()-0.5)*0.2,
			Speed:      40.0 + rand.Float64()*40.0, // 40 - 80 km/h initial speed
			Heading:    rand.Float64() * 2 * math.Pi,
			EngineTemp: 80 + rand.Intn(15),
		}
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	ticker := time.NewTicker(*sendInterval)
	defer ticker.Stop()

	statsTicker := time.NewTicker(2 * time.Second)
	defer statsTicker.Stop()

	var (
		totalSent     uint64
		outOfOrderCnt uint64
		junkCnt       uint64
		bytesSent     uint64
	)

	log.Println("Simulator sending moving fleet UDP telemetry... Press Ctrl+C to stop.")

	dtSeconds := sendInterval.Seconds()

	for {
		select {
		case <-sigChan:
			log.Println("\nStopping simulator gracefully...")
			log.Printf("Summary: Total Sent: %d | Out-Of-Order: %d | Junk Data: %d | Total Bytes: %d",
				totalSent, outOfOrderCnt, junkCnt, bytesSent)
			return

		case <-statsTicker.C:
			// Print stats along with sample position of TRUCK-0001 to show real movement
			sampleTruck := trucks[0]
			log.Printf("[STATS] Sent: %d pkts | OOO: %d | Junk: %d | Sample (%s): Lat=%.6f, Long=%.6f, Speed=%.1f km/h",
				totalSent, outOfOrderCnt, junkCnt, sampleTruck.ID, sampleTruck.Lat, sampleTruck.Long, sampleTruck.Speed)

		case <-ticker.C:
			for _, truck := range trucks {
				// Update truck movement continuously:
				// 1 deg latitude  ≈ 111.0 km
				// 1 deg longitude ≈ 111.0 * cos(lat) ≈ 110.35 km around Jakarta
				distKm := (truck.Speed / 3600.0) * dtSeconds
				dLat := (distKm / 111.0) * math.Cos(truck.Heading)
				dLong := (distKm / 110.35) * math.Sin(truck.Heading)

				truck.Lat += dLat
				truck.Long += dLong

				// Speed variation (small acceleration/deceleration)
				truck.Speed += (rand.Float64() - 0.5) * 2.0
				if truck.Speed < 20.0 {
					truck.Speed = 20.0
				} else if truck.Speed > 100.0 {
					truck.Speed = 100.0
				}

				// Occasional slight turn (5% chance per interval)
				if rand.Float64() < 0.05 {
					truck.Heading += (rand.Float64() - 0.5) * 0.4
				}

				// Temperature varies with speed
				truck.EngineTemp = int(75.0 + (truck.Speed/100.0)*25.0 + (rand.Float64()-0.5)*3.0)

				var data []byte

				// 1. Junk Data Simulation
				if rand.Intn(100) < *junkRate {
					junkCnt++
					if rand.Intn(2) == 0 {
						data = []byte(fmt.Sprintf(`{"device_id": "%s", "bad_data": []}`, truck.ID))
					} else {
						data = []byte("corrupt_raw_junk_bytes_asdfghjkl!")
					}
				} else {
					nowMs := time.Now().UnixMilli()

					// 2. Out-Of-Order Timestamp Simulation
					if rand.Intn(100) < *outOfOrderRate {
						outOfOrderCnt++
						// Timestamp set 3 to 10 seconds in the past
						staleOffset := int64(3000 + rand.Intn(7000))
						nowMs -= staleOffset
					}

					payload := TelemetryPayload{
						DeviceID:   truck.ID,
						Timestamp:  nowMs,
						Lat:        truck.Lat,
						Long:       truck.Long,
						Speed:      truck.Speed,
						EngineTemp: truck.EngineTemp,
					}

					var err error
					data, err = json.Marshal(payload)
					if err != nil {
						log.Printf("Error marshaling JSON payload: %v", err)
						continue
					}
				}

				n, err := conn.Write(data)
				if err != nil {
					log.Printf("UDP Write error: %v", err)
					continue
				}

				totalSent++
				bytesSent += uint64(n)
			}
		}
	}
}
