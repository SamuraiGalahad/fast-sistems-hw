package main

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
)

const localTTL = 250 * time.Millisecond
const invalidateChannel = "pulse:invalidate"

var forecastReads = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "pulse_forecast_reads_total", Help: "Successful forecast reads by source.",
}, []string{"source"})

// One immutable JSON snapshot per replica for the single input stream.
// A fill is valid only if no invalidation or reconnect intervened.
type localCache struct {
	mu         sync.Mutex
	generation uint64
	connected  bool
	body       []byte
	until      time.Time
}

func (c *localCache) lookup(now time.Time) ([]byte, uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.connected && now.Before(c.until) {
		return c.body, c.generation
	}
	return nil, c.generation
}

func (c *localCache) put(generation uint64, started time.Time, body []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Start the TTL before the remote read. A delayed response cannot renew it.
	if c.connected && c.generation == generation && time.Since(started) < localTTL {
		c.body = body
		c.until = started.Add(localTTL)
	}
}

func (c *localCache) invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	c.body = nil
}

func (c *localCache) setConnected(ready bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	c.body = nil
	c.connected = ready
}

// Reads bypass L1 until Redis confirms the subscription. Clear it also when
// the connection fails, as Pub/Sub has no replay. Expiry bounds silent loss.
func (s *service) listen(ctx context.Context) {
	for ctx.Err() == nil {
		sub := s.db.Subscribe(ctx, invalidateChannel)
		stop := context.AfterFunc(ctx, func() { _ = sub.Close() })
		for ctx.Err() == nil {
			msg, err := sub.Receive(ctx)
			if err != nil {
				break
			}
			switch v := msg.(type) {
			case *redis.Subscription:
				s.local.setConnected(v.Kind == "subscribe" && v.Channel == invalidateChannel)
			case *redis.Message:
				s.local.invalidate()
			}
		}
		s.local.setConnected(false)
		if stop() {
			_ = sub.Close()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}
