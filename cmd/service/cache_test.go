package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestLocalCacheLifecycle(t *testing.T) {
	var c localCache
	start := time.Now()
	c.setConnected(true)
	_, g := c.lookup(start)
	c.put(g, start, []byte("v1"))
	if b, _ := c.lookup(start); string(b) != "v1" {
		t.Fatal("not cached")
	}
	if b, _ := c.lookup(start.Add(localTTL)); b != nil {
		t.Fatal("expired hit")
	}
	c.invalidate()
	c.put(g, time.Now(), []byte("late"))
	if b, _ := c.lookup(time.Now()); b != nil {
		t.Fatal("late fill after invalidation")
	}
	_, g = c.lookup(time.Now())
	c.put(g, time.Now().Add(-2*localTTL), []byte("old"))
	if b, _ := c.lookup(time.Now()); b != nil {
		t.Fatal("slow fill restarted TTL")
	}
	c.put(g, time.Now(), []byte("v2"))
	c.setConnected(false)
	_, during := c.lookup(time.Now())
	c.put(during, time.Now(), []byte("offline"))
	c.setConnected(true)
	c.put(during, time.Now(), []byte("before reconnect"))
	if b, _ := c.lookup(time.Now()); b != nil {
		t.Fatal("hit after reconnect")
	}
}

func TestRedisInvalidatesOtherReplica(t *testing.T) {
	addr := os.Getenv("PULSE_TEST_REDIS")
	if addr == "" {
		t.Skip("run scripts/integration.sh")
	}
	ctx, cancel := context.WithCancel(context.Background())
	db := redis.NewClient(&redis.Options{Addr: addr, DB: 12})
	defer db.Close()
	defer cancel()
	if n, err := db.DBSize(ctx).Result(); err != nil || n != 0 {
		t.Fatal("requires an empty test database")
	}
	writer := &service{db: db}
	reader := &service{db: db}
	if err := db.LPush(ctx, history, 500).Err(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); reader.listen(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("subscriber did not stop")
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		reader.local.mu.Lock()
		ok := reader.local.connected
		reader.local.mu.Unlock()
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("subscription timeout")
		}
		time.Sleep(time.Millisecond)
	}
	get := func(mode, source string, want float64) {
		t.Helper()
		w := httptest.NewRecorder()
		reader.forecast(w, httptest.NewRequest("GET", "/analyze"+mode, nil))
		var r Result
		if err := json.Unmarshal(w.Body.Bytes(), &r); err != nil || w.Code != 200 || w.Header().Get("X-Cache-Source") != source || r.Forecast != want {
			t.Fatalf("want %s %v; got %d %v %s", source, want, w.Code, w.Header(), w.Body.String())
		}
	}
	get("", "compute", 500)
	get("", "go", 500)
	get("?cache=redis", "redis", 500)
	get("?cache=off", "bypass", 500)
	_, before := reader.local.lookup(time.Now())
	cpu, x := 20., 700.
	if _, err := writer.process(ctx, Metric{Timestamp: time.Now(), CPU: &cpu, RPS: &x}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for {
		b, g := reader.local.lookup(time.Now())
		if g != before && b == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no invalidation received")
		}
		time.Sleep(time.Millisecond)
	}
	get("", "compute", 600)
	get("", "go", 600)
	time.Sleep(localTTL + time.Millisecond)
	get("", "redis", 600)
	get("", "go", 600)
	t.Log("Redis Pub/Sub invalidated the peer, forecast 500 -> 600; local expiry reloaded from Redis")
}
