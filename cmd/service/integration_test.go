package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/redis/go-redis/v9"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
)

// The runner supplies a disposable, isolated Redis. Never touch the live stream.
func TestSharedWindow(t *testing.T) {
	addr := os.Getenv("PULSE_TEST_REDIS")
	if addr == "" {
		t.Skip("run scripts/integration.sh")
	}
	db := redis.NewClient(&redis.Options{Addr: addr, DB: 14})
	defer db.Close()
	ctx := context.Background()
	if n, err := db.DBSize(ctx).Result(); err != nil || n != 0 {
		t.Fatal("requires an empty test database")
	}
	var replicas []*service
	for i := 0; i < 2; i++ {
		s := &service{db: db, jobs: make(chan job, 256)}
		replicas = append(replicas, s)
		for j := 0; j < 4; j++ {
			go s.worker()
		}
		defer close(s.jobs)
	}
	post := func(i int, x int) Result {
		body := fmt.Sprintf(`{"timestamp":"2026-12-27T10:00:00Z","cpu":25,"rps":%d}`, x)
		w := httptest.NewRecorder()
		replicas[i%2].ingest(w, httptest.NewRequest("POST", "/analyze", strings.NewReader(body)))
		var r Result
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &r) != nil {
			t.Errorf("status %d", w.Code)
		}
		return r
	}
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if post(i, 500).Ready {
				t.Error("early alert")
			}
		}()
	}
	wg.Wait()
	read := func(i int, cache string, want float64) {
		w := httptest.NewRecorder()
		replicas[i].forecast(w, httptest.NewRequest("GET", "/analyze", nil))
		var r Result
		if w.Code != 200 || w.Header().Get("X-Cache") != cache || json.Unmarshal(w.Body.Bytes(), &r) != nil || r.Forecast != want {
			t.Fatalf("expected %s %f, received %s %s", cache, want, w.Header().Get("X-Cache"), w.Body.String())
		}
	}
	read(0, "MISS", 500)
	read(1, "HIT", 500)
	spike := post(1, 700)
	if !spike.Anomaly || spike.Forecast != 500 || spike.Samples != 50 {
		t.Fatal(spike)
	}
	read(0, "MISS", 504)
	if db.LLen(ctx, history).Val() != 50 {
		t.Fatal("history is unbounded")
	}
	t.Log("2 replicas, 50 concurrent events, spike=700, forecast 500 -> 504, MISS/HIT/MISS")
}

// BenchmarkForecast isolates the HTTP handler and a real Redis round trip.
// It does not include a TCP connection to the HTTP server or the Ingress.
func BenchmarkForecast(b *testing.B) {
	addr := os.Getenv("PULSE_TEST_REDIS")
	if addr == "" {
		b.Skip("run scripts/benchmark.sh")
	}
	db := redis.NewClient(&redis.Options{Addr: addr, DB: 13})
	defer db.Close()
	ctx := context.Background()
	if n, err := db.DBSize(ctx).Result(); err != nil || n != 0 {
		b.Fatal("requires an empty test database")
	}
	s := &service{db: db}
	s.local.setConnected(true) // isolated microbenchmark without concurrent writes
	for i := 0; i < 50; i++ {
		if err := db.LPush(ctx, history, 480+i).Err(); err != nil {
			b.Fatal(err)
		}
	}
	for _, mode := range []string{"off", "redis", "on"} {
		b.Run(mode, func(b *testing.B) {
			req := httptest.NewRequest("GET", "/analyze?cache="+mode, nil)
			s.forecast(httptest.NewRecorder(), req)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				w := httptest.NewRecorder()
				s.forecast(w, req)
				if w.Code != 200 || (mode == "on" && w.Header().Get("X-Cache") != "HIT") {
					b.Fatal("unexpected response")
				}
			}
		})
	}
}
