package timebuffer

import (
	"fmt"
	"sync"
	"time"
)

type TimeBuffer struct {
	mu sync.RWMutex
	lastSeenMap map[string]int64
	offlineMargin int64
	purgeDelay int64
}

const OFFLINE_MARGIN = 15 * time.Minute
const PURGE_DELAY = 5 * time.Minute

func NewTimeBuffer() *TimeBuffer {
	b := &TimeBuffer{
		lastSeenMap: make(map[string]int64),
		offlineMargin: OFFLINE_MARGIN.Milliseconds(),
		purgeDelay: PURGE_DELAY.Milliseconds(),
	}
	b.purgeInactiveDevices()
	
	return b
}

func (b *TimeBuffer) IsValid(deviceId string, incomingTimestamp int64) bool {
	b.mu.RLock()	
	lastTimestamp, exists := b.lastSeenMap[deviceId]
	b.mu.RUnlock()

	if exists && incomingTimestamp < lastTimestamp {
		return false
	}

	b.mu.Lock()
	b.lastSeenMap[deviceId] = incomingTimestamp
	b.mu.Unlock()

	return true
}

func (b *TimeBuffer) purgeInactiveDevices() {
	go func() {
		ticker := time.NewTicker(time.Duration(b.purgeDelay))
		defer ticker.Stop()

		for range ticker.C {
			b.mu.Lock()
			now := time.Now().UnixMilli()
			marginMs := b.offlineMargin
			deletedCount := 0

			for deviceId, lastTimestamp := range b.lastSeenMap {
				if (now - lastTimestamp) > marginMs {
					delete(b.lastSeenMap, deviceId)
					deletedCount++
				}
			}
			b.mu.Unlock()

			if deletedCount > 0 {
				fmt.Printf("Purged %d inactive devices from time buffer\n", deletedCount)
			}
		}
	}()
}