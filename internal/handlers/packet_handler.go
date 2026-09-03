package handlers

import (
	"context"
	"encoding/json"
	"log"
	"telemetry-engine/internal/domain"
	"telemetry-engine/internal/timebuffer"
	"telemetry-engine/internal/transport"

	"github.com/redis/go-redis/v9"
)

type PacketHandler struct {
	redis      *redis.Client
	timeBuffer *timebuffer.TimeBuffer
}

type PacketDependencies struct {
	Redis      *redis.Client
	TimeBuffer *timebuffer.TimeBuffer
}

func NewPacketHandler(Dependencies PacketDependencies) *PacketHandler {
	return &PacketHandler{
		redis:      Dependencies.Redis,
		timeBuffer: Dependencies.TimeBuffer,
	}
}

func (h *PacketHandler) Handle(ctx context.Context, packet *transport.Packet) {
	defer transport.BufferPool.Put(packet.DataBuffer)

	var telemetryPayload domain.TelemetryPayload

	err := json.Unmarshal(packet.Data, &telemetryPayload)
	if err != nil {
		log.Println("Error decoding JSON", err)
		return
	}

	if h.timeBuffer.IsValid(telemetryPayload.DeviceID, telemetryPayload.Timestamp) {
		h.updateAndPushState(ctx, telemetryPayload, packet)
	}
}

func (h *PacketHandler) updateAndPushState(ctx context.Context, telemetryPayload domain.TelemetryPayload, packetJson *transport.Packet) {
	pipe := h.redis.Pipeline()
	pipe.HSet(ctx, "fleet:latest_states", telemetryPayload.DeviceID, packetJson.Data)
	pipe.Publish(ctx, "fleet:telemetry_events", packetJson.Data)
	_, err := pipe.Exec(ctx)
	if err != nil {
		log.Printf("error executing pipeline: %s", err.Error())
	}
}
