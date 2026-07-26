package timebuffer

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type TimeBuffer struct {
	redis *redis.Client
	mu sync.RWMutex
	lastSeenMap map[string]int64
	offlineMargin int64
	purgeDelay int64
}

const OFFLINE_MARGIN = 15 * time.Minute
const PURGE_DELAY = 5 * time.Minute

func NewTimeBuffer(ctx context.Context, r *redis.Client) *TimeBuffer {
	b := &TimeBuffer{
		redis: r,
		lastSeenMap: make(map[string]int64),
		offlineMargin: OFFLINE_MARGIN.Milliseconds(),
		purgeDelay: PURGE_DELAY.Milliseconds(),
	}
	b.purgeInactiveDevices(ctx)
	
	return b
}

func (b *TimeBuffer) IsValid(deviceId string, incomingTimestamp int64) bool {
	b.mu.RLock()	
	lastTimestamp, exists := b.lastSeenMap[deviceId]

	if exists && incomingTimestamp < lastTimestamp {
		b.mu.RUnlock()
		return false
	}

	b.mu.RUnlock()

	b.mu.Lock()
	b.lastSeenMap[deviceId] = incomingTimestamp
	b.mu.Unlock()

	return true
}

func (b *TimeBuffer) purgeInactiveDevices(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(time.Duration(b.purgeDelay))
		defer ticker.Stop()

		for range ticker.C {
			select {
			case <-ctx.Done():
				return
			default:
				b.mu.Lock()
				now := time.Now().UnixMilli()
				marginMs := b.offlineMargin
				deletedCount := 0
	
				for deviceId, lastTimestamp := range b.lastSeenMap {
					if (now - lastTimestamp) > marginMs {
						delete(b.lastSeenMap, deviceId)
						b.redis.HDel(ctx, "fleet:latest_states", deviceId)
						deletedCount++
					}
				}
				b.mu.Unlock()
	
				if deletedCount > 0 {
					fmt.Printf("Purged %d inactive devices from time buffer\n", deletedCount)
				}
			}
		}
	}()
}