package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"telemetry-engine/internal/timebuffer"
	"telemetry-engine/internal/transport"

	"github.com/redis/go-redis/v9"
)

type PacketPayload struct {
	DeviceID   string  `json:"device_id"`
	Timestamp  int64   `json:"timestamp"`
	Lat        float64 `json:"lat"`
	Long       float64 `json:"long"`
	Speed      float64 `json:"speed"`
	EngineTemp int     `json:"engine_temp"`
}

type PacketHandler struct {
	redis *redis.Client
	timeBuffer *timebuffer.TimeBuffer
}

type PacketDependencies struct {
	Redis *redis.Client
	TimeBuffer *timebuffer.TimeBuffer
}

func NewPacketHandler(Dependencies PacketDependencies) *PacketHandler {
	return &PacketHandler{
		redis: Dependencies.Redis,
		timeBuffer: Dependencies.TimeBuffer,
	}
}

func (h *PacketHandler) Handle(ctx context.Context, packet *transport.Packet) {
	defer transport.BufferPool.Put(packet.DataBuffer)

	var packetPayload PacketPayload

	err := json.Unmarshal(packet.Data, &packetPayload)
	if err != nil {
		fmt.Println("Error decoding JSON", err)
		return
	}

	if h.timeBuffer.IsValid(packetPayload.DeviceID, packetPayload.Timestamp) {
		h.updateRedisCache(ctx, packetPayload, packet)
	}
}

func (h *PacketHandler) updateRedisCache(ctx context.Context, packetPayload PacketPayload, packetJson *transport.Packet) {
	h.redis.HSet(ctx, "fleet:latest_states", packetPayload.DeviceID, packetJson.Data)
}